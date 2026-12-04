//! App lifecycle and presentation spans. Only bounded stage names and
//! diagnostics are recorded. Package names, paths, URLs and credentials are excluded.
use crate::scenario::{Boundary, Correlation, Observation, Outcome, Scenario};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    io,
    time::{Duration, Instant},
};

pub struct AppTrace {
    observation: Observation,
}

impl AppTrace {
    pub fn start(phase: &'static str) -> Self {
        Self::linked(phase, &Correlation::capture(), &[])
    }

    pub fn linked(phase: &'static str, parent: &Correlation, links: &[Correlation]) -> Self {
        let observation = Observation::start(Scenario::App, Boundary::AppStage, parent, links);
        observation.annotate("app.stage", phase);
        Self { observation }
    }

    pub fn correlation(&self) -> Correlation {
        self.observation.correlation()
    }

    pub fn is_recording(&self) -> bool {
        self.observation.is_recording()
    }

    pub fn stage(&self, phase: &'static str) -> Self {
        Self::linked(phase, &self.correlation(), &[])
    }

    pub fn detail(&mut self, detail: &'static str) {
        self.observation.annotate("app.detail", detail);
    }

    /// Attach the opaque, Gateway-generated execution ID to a failed span.
    pub fn execution_id(&self, id: &str) {
        self.observation
            .attribute("app.execution_id", id.to_owned());
    }

    pub fn count(&self, key: &'static str, value: u32) {
        self.observation.attribute(key, i64::from(value));
    }

    pub fn probe(&self, number: u32, result: &'static str, status: Option<u16>, elapsed: Duration) {
        if !self.observation.is_recording() {
            return;
        }
        let mut attributes = vec![
            opentelemetry::KeyValue::new("app.probe.number", i64::from(number)),
            opentelemetry::KeyValue::new("app.probe.result", result),
            opentelemetry::KeyValue::new("app.probe.elapsed_ms", elapsed.as_secs_f64() * 1000.0),
        ];
        if let Some(status) = status {
            attributes.push(opentelemetry::KeyValue::new(
                "http.response.status_code",
                i64::from(status),
            ));
        }
        self.observation.event("app.readiness.probe", attributes);
    }

    pub fn checkpoint(
        &self,
        source: &'static str,
        operation: &'static str,
        index: Option<u64>,
        bytes: Option<u64>,
    ) {
        if !self.observation.is_recording() {
            return;
        }
        let mut fields = vec![
            opentelemetry::KeyValue::new("app.checkpoint.source", source),
            opentelemetry::KeyValue::new("app.checkpoint.operation", operation),
        ];
        if let Some(index) = index.and_then(|index| i64::try_from(index).ok()) {
            fields.push(opentelemetry::KeyValue::new("app.checkpoint.index", index));
        }
        if let Some(bytes) = bytes.and_then(|bytes| i64::try_from(bytes).ok()) {
            fields.push(opentelemetry::KeyValue::new("app.checkpoint.bytes", bytes));
        }
        self.observation.event("app.checkpoint", fields);
    }

    pub fn result<T, E>(mut self, result: &Result<T, E>) {
        self.finish(if result.is_ok() {
            Outcome::Confirmed
        } else {
            Outcome::Failed
        });
    }

    pub fn finish(&mut self, outcome: Outcome) {
        self.observation.finish(outcome);
    }
}

#[derive(Default)]
struct Work {
    calls: u64,
    bytes: u64,
    elapsed: Duration,
    own: Duration,
}

#[derive(Default)]
struct Profile {
    work: BTreeMap<&'static str, Work>,
    children: Vec<Duration>,
    covered: Duration,
}

thread_local! {
    static PROFILE: RefCell<Option<Profile>> = const { RefCell::new(None) };
}

/// Collect bounded aggregates on a synchronous worker. A nested timer reports
/// both wall time and time excluding its instrumented children.
pub fn profile<T>(
    phase: &'static str,
    operation: impl FnOnce() -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let trace = AppTrace::start(phase);
    if !trace.is_recording() {
        let result = trace.correlation().run(operation);
        trace.result(&result);
        return result;
    }
    struct Restore(Option<Profile>);
    impl Drop for Restore {
        fn drop(&mut self) {
            PROFILE.with_borrow_mut(|current| *current = self.0.take());
        }
    }
    let restore = Restore(PROFILE.with_borrow_mut(|current| current.replace(Profile::default())));
    let started = Instant::now();
    let result = trace.correlation().run(operation);
    let elapsed = started.elapsed();
    if let Some(profile) = PROFILE.with_borrow_mut(Option::take) {
        trace.observation.attribute(
            "app.operation.uninstrumented_ms",
            elapsed.saturating_sub(profile.covered).as_secs_f64() * 1000.0,
        );
        for (operation, work) in profile.work {
            let elapsed_ms = work.elapsed.as_secs_f64() * 1000.0;
            let self_ms = work.own.as_secs_f64() * 1000.0;
            trace.observation.event(
                "app.operation",
                vec![
                    opentelemetry::KeyValue::new("app.operation.name", operation),
                    opentelemetry::KeyValue::new("app.operation.calls", work.calls as i64),
                    opentelemetry::KeyValue::new("app.operation.bytes", work.bytes as i64),
                    opentelemetry::KeyValue::new("app.operation.elapsed_ms", elapsed_ms),
                    opentelemetry::KeyValue::new("app.operation.self_ms", self_ms),
                ],
            );
        }
    }
    drop(restore);
    trace.result(&result);
    result
}

pub fn measure<T>(operation: &'static str, work: impl FnOnce() -> T) -> T {
    measure_with_bytes(operation, work, |_| 0)
}

fn measure_with_bytes<T>(
    operation: &'static str,
    work: impl FnOnce() -> T,
    bytes: impl FnOnce(&T) -> u64,
) -> T {
    if !PROFILE.with_borrow_mut(|profile| {
        if let Some(profile) = profile {
            profile.children.push(Duration::ZERO);
            true
        } else {
            false
        }
    }) {
        return work();
    }
    let start = Instant::now();
    let result = work();
    let elapsed = start.elapsed();
    PROFILE.with_borrow_mut(|profile| {
        let profile = profile.as_mut().expect("active operation profile");
        let children = profile.children.pop().expect("active operation");
        if let Some(parent) = profile.children.last_mut() {
            *parent += elapsed;
        } else {
            profile.covered += elapsed;
        }
        let aggregate = profile.work.entry(operation).or_default();
        aggregate.calls += 1;
        aggregate.bytes += bytes(&result);
        aggregate.elapsed += elapsed;
        aggregate.own += elapsed.saturating_sub(children);
    });
    result
}

pub fn measure_bytes<T>(operation: &'static str, bytes: usize, work: impl FnOnce() -> T) -> T {
    measure_with_bytes(operation, work, |_| bytes as u64)
}

pub struct TimedIo<T>(pub T, pub &'static str);

impl<T: io::Read> io::Read for TimedIo<T> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        measure_with_bytes(
            self.1,
            || self.0.read(buf),
            |result| result.as_ref().map_or(0, |n| *n as u64),
        )
    }
}

impl<T: io::Write> io::Write for TimedIo<T> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        measure_with_bytes(
            self.1,
            || self.0.write(buf),
            |result| result.as_ref().map_or(0, |n| *n as u64),
        )
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_operations_count_each_interval_once_in_self_time() {
        PROFILE.with_borrow_mut(|profile| *profile = Some(Profile::default()));
        let result = measure("outer", || {
            measure_bytes("inner", 24, || 11) + measure_bytes("inner", 8, || 31)
        });
        let profile = PROFILE.with_borrow_mut(Option::take).unwrap();
        let outer = &profile.work["outer"];
        let inner = &profile.work["inner"];
        assert_eq!(result, 42);
        assert_eq!(inner.calls, 2);
        assert_eq!(inner.bytes, 32);
        assert_eq!(profile.covered, outer.elapsed);
        assert_eq!(outer.own + inner.own, outer.elapsed);
    }
}
