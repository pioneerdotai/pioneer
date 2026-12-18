//! Observation is a read of a single version plus its immutable journal.
//! A cursor always advances in the root sequence space, even for a child.
use super::*;
use anyhow::{Context, ensure};

pub(super) fn page_size(args: &Value) -> usize {
    if args["mode"] == "stream" {
        return args["pageSize"].as_u64().unwrap_or(32).min(64) as usize;
    }
    args["pageSize"]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(usize::MAX)
}

pub(super) fn step_window(args: &Value, sequence: i64, view: &mut Value) -> Result<(usize, usize)> {
    let mut offset = 0;
    if let Some(cursor) = args["cursor"].as_str() {
        let (version, index) = cursor.split_once(':').context("invalid_cursor")?;
        let index = index.parse::<usize>().ok().context("invalid_cursor")?;
        if version.parse::<i64>().ok().context("invalid_cursor")? == sequence {
            offset = index;
        } else {
            view["resetRequired"] = json!(true);
        }
    }
    Ok((offset, page_size(args)))
}

impl Run {
    pub(super) fn diagnostic_summary(&self) -> Value {
        json!({"stepCount":self.ids.len(),"checkpointId":self.outputs.len(),
            "openTasks":self.all_open_bindings().count(),
            "pendingCalls":self.all_runs().map(|r|r.programs.len()).sum::<usize>(),
            "childCount":self.batch.frames.len(),"retryAtMs":self.all_runs().filter_map(Run::retry_deadline).min(),
            "awaitingReconciliation":self.all_runs().any(|r|r.reconcile_to.is_some()||!r.blocked_bindings.is_empty()),
            "stateChanges":self.data.changes.len(),"waitingForInput":self.all_runs().flat_map(|r|&r.waits).filter(|w|w.pending()).count()})
    }
}
impl WorkflowService {
    pub(super) async fn require_read(&self, scope: &Scope, name: &str) -> Result<()> {
        ensure!(
            self.allowed.iter().any(|n| n == name)
                && self.host.authorize(&self.origin, name).await? == *scope,
            "access_denied"
        );
        Ok(())
    }

    pub(super) async fn event_page(
        &self,
        scope: &Scope,
        row: &Record,
        root: &Run,
        requested: &str,
        args: &Value,
        view: &mut Value,
    ) -> Result<()> {
        let after = match args["cursor"].as_str() {
            Some(c) => c
                .parse::<i64>()
                .ok()
                .filter(|n| *n >= 0)
                .context("invalid_cursor")?,
            None => args["afterSequence"].as_i64().unwrap_or(0),
        };
        let oldest = if let Some(first) = root.events.first() {
            first["sequence"].as_i64().context("invalid_event")?
        } else {
            self.store
                .workflow_oldest_event_sequence(scope, &row.id)
                .await?
                .unwrap_or_else(|| row.version.saturating_add(1))
        };
        ensure!(
            oldest >= 1 && oldest.saturating_sub(1) <= row.version,
            "invalid_event"
        );
        let mut gap = after < oldest - 1 || after > row.version;
        let mut through = after.clamp(oldest - 1, row.version);
        let end = through
            .saturating_add(i64::try_from(page_size(args)).unwrap_or(i64::MAX))
            .min(row.version);
        let mut events = Vec::new();
        // Older versions kept history inline. The first separate row follows
        // the final inline event, with no new sequence space at upgrade.
        for event in &root.events {
            let n = event["sequence"].as_i64().context("invalid_event")?;
            if n > through && n <= end {
                gap |= n != through + 1;
                through = n;
                events.push(event.clone());
            }
        }
        while through < end
            && !(gap
                && (matches!(args["mode"].as_str(), Some("events" | "stream"))
                    || args.get("pageSize").is_some()))
        {
            let rows = self
                .store
                .workflow_events(scope, &row.id, through, end)
                .await?;
            if rows.is_empty() {
                gap = true;
                break;
            }
            for record in rows {
                let event: Value = serde_json::from_str(&record.body)?;
                ensure!(
                    record.version > through
                        && record.version <= end
                        && event["sequence"] == record.version,
                    "invalid_event"
                );
                gap |= record.version != through + 1;
                through = record.version;
                events.push(event);
            }
        }
        if gap {
            // The view already contains the consistent replacement snapshot.
            // Never invite a reader to apply a partial delta to stale state.
            through = row.version;
            if matches!(args["mode"].as_str(), Some("events" | "stream"))
                || args.get("pageSize").is_some()
            {
                events.clear();
            }
        }
        if requested != row.id {
            events = events
                .into_iter()
                .filter_map(|mut e| {
                    (e["child"]["childRunId"] == requested).then(|| e["child"].take())
                })
                .collect();
        }
        view["events"] = Value::Array(events);
        view["throughSequence"] = json!(through);
        view["oldestSequence"] = json!(oldest);
        view["nextCursor"] = json!((through < row.version).then(|| through.to_string()));
        view["historyTruncated"] = json!(gap);
        view["resetRequired"] = json!(gap);
        Ok(())
    }
}
