//! Observe one durable run. The caller owns this future and can drop it
//! without changing the run, the worker or another observer.
use super::*;
use crate::contract::InvalidArguments;
use anyhow::Context;
use pioneer_crud::{TASK_RUN_HEARTBEAT_SIGNAL, WORKFLOW_SIGNAL};
use std::time::Duration;
use tokio::time::Instant;

// Coalesce rapid checkpoints well inside the DynamicToolCall idle horizon.
// This interval never schedules a wake or a database read.
const MIN_ACTIVITY_SPACING: Duration = Duration::from_secs(15);

struct Wait {
    after: Option<i64>,
    deadline: Option<Instant>,
}

impl Wait {
    fn from_args(args: &Value) -> Result<Self> {
        let after = if matches!(
            args["mode"].as_str(),
            Some("progress" | "events" | "stream")
        ) {
            Some(args["afterSequence"].as_i64().ok_or_else(|| {
                InvalidArguments("progress and events require afterSequence".into())
            })?)
        } else {
            None
        };
        let deadline = args["timeoutMs"]
            .as_u64()
            .map(|ms| {
                Instant::now()
                    .checked_add(Duration::from_millis(ms))
                    .ok_or_else(|| InvalidArguments("timeoutMs is out of range".into()))
            })
            .transpose()?;
        Ok(Self { after, deadline })
    }

    fn pending(&self, status: Status, sequence: i64) -> bool {
        status.active() && self.after.is_none_or(|after| sequence <= after)
    }
}

impl WorkflowService {
    pub(super) async fn wait_for_run(
        &self,
        scope: &Scope,
        id: &str,
        args: &Value,
        activity: Option<&(dyn Fn() + Sync)>,
    ) -> Result<(Run, Record, Value)> {
        let wait = Wait::from_args(args)?;
        let stream = if args["mode"] == "stream" {
            Some(self.host.live_stream().context("stream_unavailable")?)
        } else {
            None
        };
        let db = self.store.database_connection();
        let mut changes = db.work_signal(WORKFLOW_SIGNAL).subscribe();
        let mut heartbeats = db.work_signal(TASK_RUN_HEARTBEAT_SIGNAL).subscribe();
        // Subscribe before the initial read. A commit during discovery stays
        // pending, including a pause or cancellation from another client.
        changes.begin_pass(&db).await?;
        heartbeats.begin_pass(&db).await?;
        let mut sequence = None;
        let mut last_activity = Instant::now();
        let mut expired = false;
        let timeout = async {
            match wait.deadline {
                Some(end) => tokio::time::sleep_until(end).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(timeout);
        loop {
            let row = service::load(&self.store, scope, id, "run").await?;
            let run: Run = serde_json::from_str(&row.body)?;
            let mut live = Value::Null;
            let mut changes_live = stream
                .as_ref()
                .map(|s| s.page(id, &run, args, &mut live))
                .transpose()?;
            let pending = if stream.is_some() {
                !run.status.terminal()
                    && wait.after == Some(row.version)
                    && live["streamResetRequired"] != true
                    && live["parts"].as_array().is_some_and(Vec::is_empty)
            } else if args["mode"] == "events" {
                // A connected observer can stay attached through user input
                // or an operator pause. A future cursor requests a reset.
                !run.status.terminal() && wait.after == Some(row.version)
            } else {
                wait.pending(run.status, row.version)
            };
            if !pending || expired || wait.deadline.is_some_and(|end| Instant::now() >= end) {
                let mut view = run.view(&row);
                if let Value::Object(fields) = live {
                    view.as_object_mut().unwrap().extend(fields);
                }
                view["waitTimedOut"] = json!(pending);
                return Ok((run, row, view));
            }

            let advanced = sequence
                .replace(row.version)
                .is_some_and(|old| old < row.version);
            let task_runs = run
                .all_open_bindings()
                .filter_map(|(_, b)| b.run.clone())
                .collect::<BTreeSet<_>>();
            // Never keep an entire run (including launch tickets) across a long wait.
            drop(run);
            drop(row);
            let mut confirmed = advanced;
            loop {
                // Collapse bursts of step transitions. A timer alone must never
                // extend a durable wait or generate a visible working item.
                if confirmed
                    && last_activity.elapsed() >= MIN_ACTIVITY_SPACING
                    && let Some(observer) = activity
                {
                    observer();
                    last_activity = Instant::now();
                }
                tokio::select! {
                    biased;
                    _ = &mut timeout => {
                        // Give a concurrently committed result priority over timeout.
                        expired = true;
                        changes.begin_pass(&db).await?;
                        break;
                    }
                    _ = async { if let Some(rx)=changes_live.as_mut(){let _=rx.changed().await;} }, if changes_live.is_some() => {
                        break;
                    }
                    _ = changes.changed() => {
                        let keys = changes.begin_keyed_pass(&db).await?;
                        if keys.is_none_or(|keys| keys.iter().any(|key| key == id)) {
                            break;
                        }
                        confirmed = false;
                    }
                    _ = heartbeats.changed(), if activity.is_some() && !task_runs.is_empty() => {
                        confirmed = match heartbeats.begin_keyed_pass(&db).await? {
                            Some(keys) => keys.iter().any(|key| task_runs.contains(key)),
                            // Overflow is not proof. Check the bound execution only
                            // when the signal can no longer identify its targets.
                            None => {
                                let now = (execution::now_ms() / 1000) as i64;
                                let frontier = now.saturating_sub(last_activity.elapsed().as_secs() as i64);
                                let mut active = false;
                                for target in &task_runs {
                                    if self.store.load_execution_for_run(target).await?.is_some_and(|task| {
                                        !task.status.is_terminal()
                                            && task.lease_until.is_some_and(|end| end > now)
                                            && task.heartbeat_at.is_some_and(|at| at > frontier)
                                    }) {
                                        active = true;
                                        break;
                                    }
                                }
                                active
                            }
                        };
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_implicit_deadline_and_no_cap_on_requested_hours() {
        let completion = Wait::from_args(&json!({"runId":"r"})).unwrap();
        assert!(completion.deadline.is_none());
        let progress = Wait::from_args(&json!({"mode":"progress","afterSequence":9})).unwrap();
        assert!(progress.deadline.is_none());
        for status in [
            Status::Queued,
            Status::Running,
            Status::Pausing,
            Status::Cancelling,
        ] {
            assert!(completion.pending(status, 10));
            assert!(progress.pending(status, 9));
            assert!(!progress.pending(status, 10));
        }
        for status in [
            Status::Paused,
            Status::Suspended,
            Status::Blocked,
            Status::Cancelled,
            Status::Declined,
            Status::Failed,
            Status::TimedOut,
            Status::Tripwire,
            Status::Succeeded,
        ] {
            assert!(!completion.pending(status, 9));
            assert!(!progress.pending(status, 9));
        }
        let start = Instant::now();
        let bounded = Wait::from_args(&json!({"timeoutMs":7_200_000})).unwrap();
        assert!(bounded.deadline.unwrap() >= start + Duration::from_secs(7200));
    }
}
