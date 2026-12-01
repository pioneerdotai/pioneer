use anyhow::{Context, bail};
use chrono::{Datelike, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use pioneer_protocol::{
    TaskTrigger, TaskTriggerCatchUpMode, TaskTriggerCatchUpPolicy, TaskTriggerSpec,
};
use std::str::FromStr;

use crate::TaskRuntimeResult;

const DEFAULT_RUN_ALL_MISSED_MAX_COUNT: u32 = 32;
const CRON_SEARCH_SECONDS: i64 = 366 * 24 * 60 * 60;
const MAX_TASK_DEPENDENCIES: usize = 128;
const MIN_TASK_INTERVAL_SECONDS: i64 = 10;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskTriggerCatchUpPlan {
    pub fire_times: Vec<i64>,
    pub last_fire_at: Option<i64>,
    pub next_fire_at: Option<i64>,
    pub exhausted: bool,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct TaskTriggerCalculator;

impl TaskTriggerCalculator {
    pub fn validate(spec: &TaskTriggerSpec) -> TaskRuntimeResult<()> {
        match spec {
            TaskTriggerSpec::Immediate => Ok(()),
            TaskTriggerSpec::ScheduledAt {
                scheduled_at,
                timezone,
                catch_up_policy,
            } => {
                if *scheduled_at <= 0 {
                    bail!("scheduled_at must be a positive unix timestamp");
                }
                if let Some(timezone) = timezone {
                    validate_timezone(timezone)?;
                }
                validate_catch_up_policy(catch_up_policy.as_ref())?;
                Ok(())
            }
            TaskTriggerSpec::Interval {
                interval_seconds,
                interval_anchor_at,
                catch_up_policy,
            } => {
                if *interval_seconds < MIN_TASK_INTERVAL_SECONDS {
                    bail!("interval_seconds must be at least {MIN_TASK_INTERVAL_SECONDS} seconds");
                }
                if interval_anchor_at.is_some_and(|value| value <= 0) {
                    bail!("interval_anchor_at must be positive when present");
                }
                validate_catch_up_policy(catch_up_policy.as_ref())?;
                Ok(())
            }
            TaskTriggerSpec::Dependency { policy } => {
                if policy.depends_on_task_ids.len() > MAX_TASK_DEPENDENCIES {
                    bail!(
                        "dependency trigger has {} dependencies; maximum is {MAX_TASK_DEPENDENCIES}",
                        policy.depends_on_task_ids.len()
                    );
                }
                if spec.subscription().is_some() {
                    let sources: std::collections::HashSet<_> =
                        policy.depends_on_task_ids.iter().collect();
                    let events: std::collections::HashSet<_> = policy.events.iter().collect();
                    if sources.is_empty()
                        || sources.len() != policy.depends_on_task_ids.len()
                        || sources.iter().any(|id| id.trim().is_empty())
                        || events.is_empty()
                        || events.len() != policy.events.len()
                    {
                        bail!("task event trigger requires distinct source task IDs and events");
                    }
                    if let Some(schedule) = &policy.schedule {
                        Self::validate(&schedule.into())?;
                    }
                } else if !policy.events.is_empty() || policy.schedule.is_some() {
                    bail!("events and schedule require dependency mode task_events");
                }
                Ok(())
            }
            TaskTriggerSpec::Cron {
                cron_expr,
                timezone,
                catch_up_policy,
            } => {
                let tz = validate_timezone(timezone)?;
                CronSpec::parse(cron_expr)?;
                validate_catch_up_policy(catch_up_policy.as_ref())?;
                let _ = tz;
                Ok(())
            }
            TaskTriggerSpec::External {
                source,
                event_type,
                filter,
            } if source == "webhook" && (event_type.is_some() || filter.is_some()) => {
                bail!("webhook triggers do not accept eventType or filters")
            }
            TaskTriggerSpec::Manual { .. } | TaskTriggerSpec::External { .. } => Ok(()),
        }
    }

    pub fn initial_next_fire_at(
        spec: &TaskTriggerSpec,
        now: i64,
    ) -> TaskRuntimeResult<Option<i64>> {
        Self::validate(spec)?;
        let schedule = subscription_schedule(spec);
        match schedule.as_ref().unwrap_or(spec) {
            TaskTriggerSpec::Immediate => Ok(Some(now)),
            TaskTriggerSpec::ScheduledAt { scheduled_at, .. } => Ok(Some(*scheduled_at)),
            TaskTriggerSpec::Interval {
                interval_seconds,
                interval_anchor_at,
                ..
            } => Ok(Some(next_interval_fire(
                interval_anchor_at.unwrap_or(now),
                *interval_seconds,
                now,
            ))),
            TaskTriggerSpec::Cron {
                cron_expr,
                timezone,
                ..
            } => next_cron_fire(cron_expr, timezone, now).map(Some),
            TaskTriggerSpec::Manual { .. }
            | TaskTriggerSpec::External { .. }
            | TaskTriggerSpec::Dependency { .. } => Ok(None),
        }
    }

    pub fn next_after_fire(trigger: &TaskTrigger, fired_at: i64) -> TaskRuntimeResult<Option<i64>> {
        match subscription_schedule(&trigger.spec)
            .as_ref()
            .unwrap_or(&trigger.spec)
        {
            TaskTriggerSpec::Interval {
                interval_seconds,
                interval_anchor_at,
                ..
            } => Ok(Some(next_interval_fire(
                interval_anchor_at.unwrap_or(fired_at),
                *interval_seconds,
                fired_at,
            ))),
            TaskTriggerSpec::Cron {
                cron_expr,
                timezone,
                ..
            } => next_cron_fire(cron_expr, timezone, fired_at).map(Some),
            _ => Ok(None),
        }
    }

    /// Plan a scheduler observation, separating an armed occurrence from recovery.
    /// `armed` means the scheduler observed this schedule while it was still
    /// in the future. Tick latency alone does not make that occurrence missed.
    /// Once a subsequent recurring fire is due, use the catch-up policy for the
    /// backlog instead. A cold observation exactly at the deadline is also due.
    pub fn due_plan(
        trigger: &TaskTrigger,
        now: i64,
        armed: bool,
    ) -> TaskRuntimeResult<TaskTriggerCatchUpPlan> {
        Self::validate(&trigger.spec)?;
        if let Some(first_due_at) = trigger.next_fire_at
            && first_due_at <= now
            && (armed || first_due_at == now)
        {
            let next_fire_at = Self::next_after_fire(trigger, first_due_at)?;
            if next_fire_at.is_none_or(|next| next > now) {
                return Ok(TaskTriggerCatchUpPlan {
                    fire_times: vec![first_due_at],
                    last_fire_at: Some(first_due_at),
                    next_fire_at,
                    exhausted: !is_recurring_trigger(trigger),
                });
            }
        }
        Self::catch_up_plan(trigger, now)
    }

    /// Recover occurrences already missed when the schedule was observed.
    /// `last_fire_at` is a consumed schedule cursor, including skipped fires;
    /// only `fire_times` requests creation of Runs.
    pub fn catch_up_plan(
        trigger: &TaskTrigger,
        now: i64,
    ) -> TaskRuntimeResult<TaskTriggerCatchUpPlan> {
        let Some(first_due_at) = trigger.next_fire_at else {
            return Ok(TaskTriggerCatchUpPlan {
                fire_times: Vec::new(),
                last_fire_at: trigger.last_fire_at,
                next_fire_at: None,
                exhausted: false,
            });
        };
        if first_due_at > now {
            return Ok(TaskTriggerCatchUpPlan {
                fire_times: Vec::new(),
                last_fire_at: trigger.last_fire_at,
                next_fire_at: Some(first_due_at),
                exhausted: false,
            });
        }

        let policy = catch_up_policy_for_trigger(trigger);
        let missed = missed_fire_times(trigger, first_due_at, now, missed_scan_limit(policy))?;
        let Some(latest_missed) = missed.last().copied() else {
            return Ok(TaskTriggerCatchUpPlan {
                fire_times: Vec::new(),
                last_fire_at: trigger.last_fire_at,
                next_fire_at: trigger.next_fire_at,
                exhausted: false,
            });
        };

        match policy.mode {
            TaskTriggerCatchUpMode::SkipMissed => Ok(TaskTriggerCatchUpPlan {
                fire_times: Vec::new(),
                last_fire_at: Some(latest_missed),
                next_fire_at: next_after_missed(trigger, latest_missed)?,
                exhausted: !is_recurring_trigger(trigger),
            }),
            TaskTriggerCatchUpMode::RunOnceForLatestMissed => Ok(TaskTriggerCatchUpPlan {
                fire_times: vec![latest_missed],
                last_fire_at: Some(latest_missed),
                next_fire_at: next_after_missed(trigger, latest_missed)?,
                exhausted: !is_recurring_trigger(trigger),
            }),
            TaskTriggerCatchUpMode::RunAllMissed => {
                let max_count = policy
                    .max_count
                    .unwrap_or(DEFAULT_RUN_ALL_MISSED_MAX_COUNT)
                    .max(1) as usize;
                let fire_times = missed.into_iter().take(max_count).collect::<Vec<_>>();
                let last_emitted = fire_times
                    .last()
                    .copied()
                    .expect("missed fire list should not be empty");
                Ok(TaskTriggerCatchUpPlan {
                    fire_times,
                    last_fire_at: Some(last_emitted),
                    next_fire_at: next_after_missed(trigger, last_emitted)?,
                    exhausted: !is_recurring_trigger(trigger),
                })
            }
        }
    }
}

fn validate_catch_up_policy(policy: Option<&TaskTriggerCatchUpPolicy>) -> TaskRuntimeResult<()> {
    let Some(policy) = policy else {
        return Ok(());
    };
    if matches!(policy.mode, TaskTriggerCatchUpMode::RunAllMissed)
        && policy.max_count.is_some_and(|count| count == 0)
    {
        bail!("catch_up_policy.max_count must be positive for run_all_missed");
    }
    Ok(())
}

fn catch_up_policy_for_trigger(trigger: &TaskTrigger) -> TaskTriggerCatchUpPolicy {
    match subscription_schedule(&trigger.spec)
        .as_ref()
        .unwrap_or(&trigger.spec)
    {
        TaskTriggerSpec::ScheduledAt {
            catch_up_policy, ..
        }
        | TaskTriggerSpec::Interval {
            catch_up_policy, ..
        }
        | TaskTriggerSpec::Cron {
            catch_up_policy, ..
        } => catch_up_policy.unwrap_or_else(TaskTriggerCatchUpPolicy::run_once_for_latest_missed),
        _ => TaskTriggerCatchUpPolicy::run_once_for_latest_missed(),
    }
}

fn missed_scan_limit(policy: TaskTriggerCatchUpPolicy) -> usize {
    match policy.mode {
        TaskTriggerCatchUpMode::RunAllMissed => policy
            .max_count
            .unwrap_or(DEFAULT_RUN_ALL_MISSED_MAX_COUNT)
            .max(1) as usize,
        TaskTriggerCatchUpMode::RunOnceForLatestMissed | TaskTriggerCatchUpMode::SkipMissed => 1,
    }
}

fn missed_fire_times(
    trigger: &TaskTrigger,
    first_due_at: i64,
    now: i64,
    limit: usize,
) -> TaskRuntimeResult<Vec<i64>> {
    if !is_recurring_trigger(trigger) {
        return Ok((first_due_at <= now)
            .then_some(first_due_at)
            .into_iter()
            .collect());
    }
    let schedule = subscription_schedule(&trigger.spec);
    let spec = schedule.as_ref().unwrap_or(&trigger.spec);
    if let TaskTriggerSpec::Interval {
        interval_seconds, ..
    } = spec
    {
        let interval_seconds = *interval_seconds;
        if interval_seconds <= 0 {
            bail!("interval_seconds must be positive");
        }
        let policy = catch_up_policy_for_trigger(trigger);
        return match policy.mode {
            TaskTriggerCatchUpMode::RunAllMissed => {
                let mut fire_times = Vec::new();
                let mut current = first_due_at;
                while current <= now && fire_times.len() < limit {
                    fire_times.push(current);
                    current = current.saturating_add(interval_seconds);
                }
                Ok(fire_times)
            }
            TaskTriggerCatchUpMode::RunOnceForLatestMissed | TaskTriggerCatchUpMode::SkipMissed => {
                let missed_intervals = now.saturating_sub(first_due_at) / interval_seconds;
                Ok(vec![first_due_at.saturating_add(
                    missed_intervals.saturating_mul(interval_seconds),
                )])
            }
        };
    }

    if let TaskTriggerSpec::Cron {
        cron_expr,
        timezone,
        ..
    } = spec
        && matches!(
            catch_up_policy_for_trigger(trigger).mode,
            TaskTriggerCatchUpMode::RunOnceForLatestMissed | TaskTriggerCatchUpMode::SkipMissed
        )
    {
        // Seek from now instead of enumerating the entire missed history.
        // Walk UTC minutes so both occurrences of a repeated local time are
        // ordered correctly, and nonexistent local times are never emitted.
        return latest_cron_fire(cron_expr, timezone, first_due_at, now).map(|latest| vec![latest]);
    }

    let mut fire_times = Vec::new();
    let mut current = first_due_at;
    while current <= now && fire_times.len() < limit {
        fire_times.push(current);
        let Some(next) = TaskTriggerCalculator::next_after_fire(trigger, current)? else {
            break;
        };
        if next <= current {
            bail!("trigger `{}` did not advance after fire", trigger.id);
        }
        current = next;
    }
    Ok(fire_times)
}

fn next_after_missed(trigger: &TaskTrigger, missed_at: i64) -> TaskRuntimeResult<Option<i64>> {
    if is_recurring_trigger(trigger) {
        TaskTriggerCalculator::next_after_fire(trigger, missed_at)
    } else {
        Ok(None)
    }
}

fn is_recurring_trigger(trigger: &TaskTrigger) -> bool {
    trigger.spec.is_recurring()
}

fn subscription_schedule(spec: &TaskTriggerSpec) -> Option<TaskTriggerSpec> {
    spec.subscription()?.schedule.as_ref().map(Into::into)
}

/// Calendar identity for an already allocated deadline. Subscription edits
/// still use the full trigger configuration in the write-side CAS.
pub(crate) fn same_timer_schedule(left: &TaskTriggerSpec, right: &TaskTriggerSpec) -> bool {
    match (left.subscription(), right.subscription()) {
        (Some(left), Some(right)) => left.schedule == right.schedule,
        (Some(_), None) => subscription_schedule(left).as_ref() == Some(right),
        (None, Some(_)) => subscription_schedule(right).as_ref() == Some(left),
        (None, None) => left == right,
    }
}

fn validate_timezone(timezone: &str) -> TaskRuntimeResult<Tz> {
    Tz::from_str(timezone).with_context(|| format!("invalid timezone `{timezone}`"))
}

fn next_interval_fire(anchor: i64, interval_seconds: i64, now: i64) -> i64 {
    if anchor > now {
        return anchor;
    }
    let elapsed = now.saturating_sub(anchor);
    let intervals = elapsed / interval_seconds + 1;
    anchor.saturating_add(intervals.saturating_mul(interval_seconds))
}

fn next_cron_fire(expr: &str, timezone: &str, now: i64) -> TaskRuntimeResult<i64> {
    let spec = CronSpec::parse(expr)?;
    let tz = validate_timezone(timezone)?;
    let mut candidate = now.saturating_add(60 - now.rem_euclid(60));
    let limit = now.saturating_add(CRON_SEARCH_SECONDS);
    while candidate <= limit {
        let utc = Utc
            .timestamp_opt(candidate, 0)
            .single()
            .context("failed to build UTC timestamp")?;
        let local = utc.with_timezone(&tz);
        if spec.matches(
            i64::from(local.minute()),
            i64::from(local.hour()),
            i64::from(local.day()),
            i64::from(local.month()),
            i64::from(local.weekday().num_days_from_sunday()),
        ) {
            return Ok(candidate);
        }
        candidate = candidate.saturating_add(60);
    }
    bail!("cron expression did not produce a fire time within one year")
}

fn latest_cron_fire(
    expr: &str,
    timezone: &str,
    first_due_at: i64,
    now: i64,
) -> TaskRuntimeResult<i64> {
    let spec = CronSpec::parse(expr)?;
    let tz = validate_timezone(timezone)?;
    let mut candidate = now.saturating_sub(now.rem_euclid(60));
    // Keep the existing one-year cron search horizon. Its cost is bounded
    // independently of downtime and does not hold any database resource.
    let limit = first_due_at.max(now.saturating_sub(CRON_SEARCH_SECONDS));
    while candidate >= limit {
        let utc = Utc
            .timestamp_opt(candidate, 0)
            .single()
            .context("failed to build UTC timestamp")?;
        let local = utc.with_timezone(&tz);
        if spec.matches(
            i64::from(local.minute()),
            i64::from(local.hour()),
            i64::from(local.day()),
            i64::from(local.month()),
            i64::from(local.weekday().num_days_from_sunday()),
        ) {
            return Ok(candidate);
        }
        candidate = candidate.saturating_sub(60);
    }
    bail!("cron expression did not produce a missed fire time within one year")
}

#[derive(Debug, Clone)]
struct CronSpec {
    minute: CronField,
    hour: CronField,
    day: CronField,
    month: CronField,
    weekday: CronField,
}

impl CronSpec {
    fn parse(expr: &str) -> TaskRuntimeResult<Self> {
        let parts = expr.split_whitespace().collect::<Vec<_>>();
        if parts.len() != 5 {
            bail!("cron expression must have five fields");
        }
        Ok(Self {
            minute: CronField::parse(parts[0], 0, 59)?,
            hour: CronField::parse(parts[1], 0, 23)?,
            day: CronField::parse(parts[2], 1, 31)?,
            month: CronField::parse(parts[3], 1, 12)?,
            weekday: CronField::parse(parts[4], 0, 7)?,
        })
    }

    fn matches(&self, minute: i64, hour: i64, day: i64, month: i64, weekday: i64) -> bool {
        self.minute.matches(minute)
            && self.hour.matches(hour)
            && self.day.matches(day)
            && self.month.matches(month)
            && self.weekday.matches(if weekday == 0 { 7 } else { weekday })
    }
}

#[derive(Debug, Clone)]
struct CronField {
    values: Vec<i64>,
}

impl CronField {
    fn parse(input: &str, min: i64, max: i64) -> TaskRuntimeResult<Self> {
        let mut values = Vec::new();
        for part in input.split(',') {
            parse_cron_part(part, min, max, &mut values)?;
        }
        values.sort_unstable();
        values.dedup();
        if values.is_empty() {
            bail!("cron field `{input}` has no values");
        }
        Ok(Self { values })
    }

    fn matches(&self, value: i64) -> bool {
        self.values.binary_search(&value).is_ok()
    }
}

fn parse_cron_part(part: &str, min: i64, max: i64, values: &mut Vec<i64>) -> TaskRuntimeResult<()> {
    let (range, step) = match part.split_once('/') {
        Some((range, step)) => {
            let step = step
                .parse::<i64>()
                .with_context(|| format!("invalid cron step `{step}`"))?;
            if step <= 0 {
                bail!("cron step must be positive");
            }
            (range, step)
        }
        None => (part, 1),
    };

    let (start, end) = if range == "*" {
        (min, max)
    } else if let Some((start, end)) = range.split_once('-') {
        (
            parse_cron_value(start, min, max)?,
            parse_cron_value(end, min, max)?,
        )
    } else {
        let value = parse_cron_value(range, min, max)?;
        (value, value)
    };
    if start > end {
        bail!("cron range start must not exceed end");
    }
    let mut value = start;
    while value <= end {
        values.push(if max == 7 && value == 0 { 7 } else { value });
        value = value.saturating_add(step);
    }
    Ok(())
}

fn parse_cron_value(value: &str, min: i64, max: i64) -> TaskRuntimeResult<i64> {
    let parsed = value
        .parse::<i64>()
        .with_context(|| format!("invalid cron value `{value}`"))?;
    if parsed < min || parsed > max {
        bail!("cron value `{parsed}` is outside {min}..={max}");
    }
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_protocol::TaskTriggerStatus;

    fn cron_trigger(
        expr: &str,
        timezone: &str,
        first_due_at: i64,
        catch_up_policy: Option<TaskTriggerCatchUpPolicy>,
    ) -> TaskTrigger {
        TaskTrigger {
            webhook_secret_ref: None,
            id: "cron_test".to_owned(),
            task_id: "task_test".to_owned(),
            status: TaskTriggerStatus::Active,
            spec: TaskTriggerSpec::Cron {
                cron_expr: expr.to_owned(),
                timezone: timezone.to_owned(),
                catch_up_policy,
            },
            next_fire_at: Some(first_due_at),
            last_fire_at: None,
            created_at: first_due_at,
            updated_at: first_due_at,
        }
    }

    fn utc(year: i32, month: u32, day: u32, hour: u32, minute: u32) -> i64 {
        Utc.with_ymd_and_hms(year, month, day, hour, minute, 0)
            .single()
            .unwrap()
            .timestamp()
    }

    #[test]
    fn due_plan_distinguishes_live_deadlines_from_recovery_without_time_tolerance() {
        let first = utc(2026, 10, 20, 7, 0);
        for policy in [
            TaskTriggerCatchUpPolicy::skip_missed(),
            TaskTriggerCatchUpPolicy::run_once_for_latest_missed(),
            TaskTriggerCatchUpPolicy::run_all_missed(2),
        ] {
            for spec in [
                TaskTriggerSpec::Interval {
                    interval_seconds: 60,
                    interval_anchor_at: Some(first),
                    catch_up_policy: Some(policy),
                },
                TaskTriggerSpec::Cron {
                    cron_expr: "* * * * *".to_owned(),
                    timezone: "UTC".to_owned(),
                    catch_up_policy: Some(policy),
                },
                TaskTriggerSpec::ScheduledAt {
                    scheduled_at: first,
                    timezone: None,
                    catch_up_policy: Some(policy),
                },
            ] {
                let mut trigger = cron_trigger("* * * * *", "UTC", first, Some(policy));
                trigger.spec = spec;
                let recurring = is_recurring_trigger(&trigger);
                let next = recurring.then_some(first + 60);
                let before = TaskTriggerCalculator::due_plan(&trigger, first - 1, true).unwrap();
                assert!(before.fire_times.is_empty());
                assert_eq!(before.next_fire_at, Some(first));
                for (now, armed) in [
                    (first, false),
                    (first, true),
                    (first + 1, true),
                    (first + 59, true),
                ] {
                    let plan = TaskTriggerCalculator::due_plan(&trigger, now, armed).unwrap();
                    assert_eq!(plan.fire_times, vec![first], "{policy:?} {now} {armed}");
                    assert_eq!(plan.last_fire_at, Some(first));
                    assert_eq!(plan.next_fire_at, next);
                    assert_eq!(plan.exhausted, !recurring);
                    let mut consumed = trigger.clone();
                    consumed.last_fire_at = plan.last_fire_at;
                    consumed.next_fire_at = plan.next_fire_at;
                    assert!(
                        TaskTriggerCalculator::due_plan(&consumed, now, false)
                            .unwrap()
                            .fire_times
                            .is_empty()
                    );
                }
                // A cold overdue observation remains recovery, even with only
                // one elapsed deadline. No invented grace period is involved.
                let cold = TaskTriggerCalculator::due_plan(&trigger, first + 1, false).unwrap();
                assert_eq!(
                    cold.fire_times,
                    if policy.mode == TaskTriggerCatchUpMode::SkipMissed {
                        vec![]
                    } else {
                        vec![first]
                    }
                );
                if recurring {
                    // Reaching the next schedule boundary makes a backlog,
                    // even in a live scheduler that had armed the first fire.
                    for armed in [false, true] {
                        let boundary =
                            TaskTriggerCalculator::due_plan(&trigger, first + 60, armed).unwrap();
                        assert_eq!(
                            boundary.fire_times,
                            match policy.mode {
                                TaskTriggerCatchUpMode::SkipMissed => vec![],
                                TaskTriggerCatchUpMode::RunOnceForLatestMissed => vec![first + 60],
                                TaskTriggerCatchUpMode::RunAllMissed => vec![first, first + 60],
                            }
                        );
                        let plan =
                            TaskTriggerCalculator::due_plan(&trigger, first + 180, armed).unwrap();
                        let (fires, last) = match policy.mode {
                            TaskTriggerCatchUpMode::SkipMissed => (vec![], first + 180),
                            TaskTriggerCatchUpMode::RunOnceForLatestMissed => {
                                (vec![first + 180], first + 180)
                            }
                            TaskTriggerCatchUpMode::RunAllMissed => {
                                (vec![first, first + 60], first + 60)
                            }
                        };
                        assert_eq!(plan.fire_times, fires);
                        assert_eq!(plan.last_fire_at, Some(last));
                        assert_eq!(plan.next_fire_at, Some(last + 60));
                    }
                }
            }
        }
    }

    #[test]
    fn cron_latest_and_skip_recover_at_scan_boundary_and_after_years() {
        let first = utc(2020, 1, 1, 0, 0);
        let latest_fires = [
            first + (10_000 - 1) * 60,
            first + (10_001 - 1) * 60,
            first + (100_000 - 1) * 60,
            utc(2026, 10, 2, 12, 34),
        ];
        for policy in [None, Some(TaskTriggerCatchUpPolicy::skip_missed())] {
            let trigger = cron_trigger("* * * * *", "UTC", first, policy);
            for latest in latest_fires {
                for now in [latest, latest + 59] {
                    let plan = TaskTriggerCalculator::catch_up_plan(&trigger, now).unwrap();
                    assert_eq!(plan.last_fire_at, Some(latest));
                    assert_eq!(plan.next_fire_at, Some(latest + 60));
                    assert_eq!(
                        plan.fire_times,
                        if policy.is_some() {
                            vec![]
                        } else {
                            vec![latest]
                        }
                    );
                    assert!(!plan.exhausted);
                }
            }
        }
    }

    #[test]
    fn cron_run_all_keeps_oldest_first_and_bounded_resume_cursor() {
        let first = utc(2020, 1, 1, 0, 0);
        let mut trigger = cron_trigger(
            "* * * * *",
            "UTC",
            first,
            Some(TaskTriggerCatchUpPolicy::run_all_missed(4)),
        );
        let now = first + 20_000 * 60;
        let plan = TaskTriggerCalculator::catch_up_plan(&trigger, now).unwrap();
        assert_eq!(
            plan.fire_times,
            vec![first, first + 60, first + 120, first + 180]
        );
        trigger.next_fire_at = plan.next_fire_at;
        trigger.last_fire_at = plan.last_fire_at;
        let resumed = TaskTriggerCalculator::catch_up_plan(&trigger, now).unwrap();
        assert_eq!(
            resumed.fire_times,
            vec![first + 240, first + 300, first + 360, first + 420]
        );
    }

    #[test]
    fn cron_latest_preserves_both_occurrences_during_dst_fallback() {
        let first = utc(2024, 11, 3, 5, 30);
        let second = utc(2024, 11, 3, 6, 30);
        let trigger = cron_trigger("30 1 * * *", "America/New_York", first, None);
        let between = TaskTriggerCalculator::catch_up_plan(&trigger, second - 15 * 60).unwrap();
        assert_eq!(between.fire_times, vec![first]);
        assert_eq!(between.next_fire_at, Some(second));
        let after = TaskTriggerCalculator::catch_up_plan(&trigger, second + 15 * 60).unwrap();
        assert_eq!(after.fire_times, vec![second]);
        assert_eq!(after.next_fire_at, Some(utc(2024, 11, 4, 6, 30)));
    }

    #[test]
    fn cron_latest_does_not_invent_a_fire_during_dst_spring_forward() {
        let first = utc(2024, 3, 9, 7, 30);
        let trigger = cron_trigger("30 2 * * *", "America/New_York", first, None);
        let plan = TaskTriggerCalculator::catch_up_plan(&trigger, utc(2024, 3, 10, 8, 0)).unwrap();
        assert_eq!(plan.fire_times, vec![first]);
        assert_eq!(plan.next_fire_at, Some(utc(2024, 3, 11, 6, 30)));
    }

    #[test]
    fn cron_latest_does_not_replay_before_its_due_timestamp() {
        let first = utc(2026, 10, 2, 12, 34);
        let trigger = cron_trigger("* * * * *", "UTC", first, None);
        let before = TaskTriggerCalculator::catch_up_plan(&trigger, first - 1).unwrap();
        assert!(before.fire_times.is_empty());
        assert_eq!(before.next_fire_at, Some(first));
        let due = TaskTriggerCalculator::catch_up_plan(&trigger, first).unwrap();
        assert_eq!(due.fire_times, vec![first]);
    }

    #[test]
    fn cron_latest_and_skip_match_forward_schedule_for_representative_specs() {
        let cases = [
            ("*/17 * * * *", "UTC", utc(2024, 2, 29, 12, 0)),
            ("0 */6 * * *", "Europe/Moscow", utc(2026, 1, 1, 0, 0)),
            ("0 7 * * 1-5", "America/New_York", utc(2024, 11, 3, 6, 45)),
            ("0 0 1 * *", "UTC", utc(2026, 1, 1, 0, 0)),
            // Lord Howe changes its UTC offset by thirty minutes.
            ("45 1 * * *", "Australia/Lord_Howe", utc(2024, 4, 6, 15, 30)),
            ("15 2 * * *", "Australia/Lord_Howe", utc(2024, 10, 5, 16, 0)),
        ];
        for (expr, timezone, now) in cases {
            let now = now + 37;
            let first = next_cron_fire(expr, timezone, now - 3 * 24 * 60 * 60).unwrap();
            assert!(first <= now, "{expr} {timezone} must have a missed firing");
            let mut latest = first;
            let mut next = first;
            while next <= now {
                latest = next;
                next = next_cron_fire(expr, timezone, latest).unwrap();
            }
            for policy in [None, Some(TaskTriggerCatchUpPolicy::skip_missed())] {
                let trigger = cron_trigger(expr, timezone, first, policy);
                let plan = TaskTriggerCalculator::catch_up_plan(&trigger, now).unwrap();
                assert_eq!(plan.last_fire_at, Some(latest), "{expr} {timezone} {now}");
                assert_eq!(plan.next_fire_at, Some(next), "{expr} {timezone} {now}");
                assert_eq!(
                    plan.fire_times,
                    if policy.is_some() {
                        vec![]
                    } else {
                        vec![latest]
                    }
                );
            }
        }
    }

    #[test]
    fn cron_sparse_annual_schedule_recovers_after_years() {
        let first = utc(2020, 1, 1, 0, 0);
        let latest = utc(2026, 1, 1, 0, 0);
        let now = utc(2026, 10, 2, 12, 34);
        let trigger = cron_trigger("0 0 1 1 *", "UTC", first, None);
        let plan = TaskTriggerCalculator::catch_up_plan(&trigger, now).unwrap();
        assert_eq!(plan.fire_times, vec![latest]);
        assert_eq!(plan.last_fire_at, Some(latest));
        assert_eq!(plan.next_fire_at, Some(utc(2027, 1, 1, 0, 0)));
    }
}
