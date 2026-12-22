//! Format only patterns whose meaning is unambiguous. Keep other cron expressions intact.
use super::{details::duration, *};
use pioneer_client::workflows::{WorkflowOverlapPolicy as Policy, WorkflowTimer};

pub(super) fn describe(timer: &WorkflowTimer) -> (String, Option<String>, Option<String>) {
    let (schedule, zone, overlap) = match timer {
        WorkflowTimer::ScheduledAt { at, timezone } => {
            let zone = timezone
                .as_deref()
                .and_then(|s| s.parse::<chrono_tz::Tz>().ok())
                .unwrap_or(chrono_tz::Tz::UTC);
            let date = chrono::DateTime::from_timestamp(*at, 0)
                .map(|d| {
                    d.with_timezone(&zone)
                        .format("%d.%m.%Y · %H:%M:%S")
                        .to_string()
                })
                .unwrap_or_else(|| at.to_string());
            (date, Some(zone.to_string()), None)
        }
        WorkflowTimer::Interval { seconds, overlap } => (every(*seconds), None, Some(overlap)),
        WorkflowTimer::Cron {
            expression,
            timezone,
            overlap,
        } => (
            cron(expression).unwrap_or_else(|| expression.clone()),
            Some(timezone.clone()),
            Some(overlap),
        ),
    };
    (
        schedule,
        zone,
        overlap.map(|policy| match policy {
            Policy::Allow => t!("workflow.allow_parallel").to_string(),
            Policy::Skip => t!("workflow.skip_overlapping").to_string(),
            Policy::QueueLatest => t!("workflow.queue_latest").to_string(),
        }),
    )
}

fn every(seconds: i64) -> String {
    if seconds == 1800 {
        return t!("workflow.half_hour").to_string();
    }
    let duration = duration(&serde_json::json!(seconds.saturating_mul(1000)));
    t!("workflow.every", duration = duration).to_string()
}

fn cron(expr: &str) -> Option<String> {
    let fields = expr.split_whitespace().collect::<Vec<_>>();
    match fields.as_slice() {
        ["*", "*", "*", "*", "*"] => Some(every(60)),
        [minutes, "*", "*", "*", "*"] => {
            let step = minutes.strip_prefix("*/")?.parse::<i64>().ok()?;
            // */7 starts again at minute 0, not seven minutes after :56.
            (step > 0 && 60 % step == 0).then(|| every(step * 60))
        }
        [mm, hh, "*", "*", "*"] => {
            let time = format!(
                "{:02}:{:02}",
                hh.parse::<u8>().ok()?,
                mm.parse::<u8>().ok()?
            );
            Some(t!("workflow.daily_at", time = time).to_string())
        }
        ["0", hours, "*", "*", "1-5"] => {
            let (first, last) = hours.split_once('-')?;
            let start = format!("{:02}:00", first.parse::<u8>().ok()?);
            let end = format!("{:02}:00", last.parse::<u8>().ok()?);
            Some(t!("workflow.weekday_hours", start = start, end = end).to_string())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_describes_equivalent_schedules() {
        assert_eq!(cron("*/30 * * * *"), Some(every(1800)));
        assert!(cron("*/7 * * * *").is_none());
        assert!(cron("30 9 * * 1-5").is_none());
        assert!(cron("0 9-18 * * 1-5").is_some());
        assert!(cron("0 2 * * *").unwrap().contains("02:00"));
        let (at, zone, policy) = describe(&WorkflowTimer::ScheduledAt {
            at: 1_800_000_000,
            timezone: Some("Europe/Moscow".into()),
        });
        assert!(at.contains("11:00:00"));
        assert_eq!(zone.as_deref(), Some("Europe/Moscow"));
        assert!(policy.is_none());
    }
}
