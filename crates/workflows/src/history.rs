//! Scope is fixed by the authenticated command. Cursors are exclusive IDs in
//! the same descending order as the repository history index.
use super::*;
use anyhow::{Context, ensure};
use pioneer_crud::WORKFLOW_PAGE;

pub(super) fn created_at(id: &str) -> Option<u64> {
    Some(
        id.strip_prefix("run_")?
            .split_once('_')?
            .0
            .parse::<u64>()
            .ok()?
            / 1000,
    )
}
fn matches_filter(item: &Value, args: &Value) -> bool {
    ["status", "resourceId"]
        .iter()
        .all(|&k| args.get(k).is_none_or(|v| item[k] == *v))
        && args["fromDate"]
            .as_u64()
            .is_none_or(|lo| item["createdAt"].as_u64().is_some_and(|t| t >= lo))
        && args["toDate"]
            .as_u64()
            .is_none_or(|hi| item["createdAt"].as_u64().is_some_and(|t| t <= hi))
}
#[derive(Deserialize)]
struct RunHeader {
    status: Status,
    resource_id: Option<String>,
    fork: Option<Link>,
}
#[derive(Deserialize)]
struct Link {
    source_run_id: String,
}

pub(super) fn header_only(args: &Value) -> bool {
    args["fields"].as_array().is_some_and(|fields| {
        fields.iter().all(|f| {
            matches!(
                f.as_str(),
                Some("runId" | "workflowId" | "status" | "sequence" | "createdAt" | "resourceId")
            )
        })
    })
}

pub(super) fn header(row: &Record) -> Result<Value> {
    let run: RunHeader = serde_json::from_str(&row.body)?;
    Ok(
        json!({"runId":row.id,"workflowId":row.workflow_id,"sequence":row.version,
        "status":run.status,"resourceId":run.resource_id,"createdAt":created_at(&row.id)}),
    )
}

impl WorkflowService {
    /// A recovery request re-arms the original root atomically with its
    /// journal and command receipt. Never reset an in-flight effect, deadline,
    /// approval or the parent cursor. Only the normal worker may advance it.
    pub(super) async fn recover(
        &self,
        scope: &Scope,
        args: &Value,
        writes: &mut Vec<(Record, Option<i64>)>,
    ) -> Result<Value> {
        let mut next = None;
        let (workflow, rows) = if let Some(id) = args["runId"].as_str() {
            let row = service::load(&self.store, scope, id, "run").await?;
            ensure!(
                args["expectedSequence"]
                    .as_i64()
                    .is_none_or(|n| n == row.version),
                "sequence_conflict"
            );
            (row.workflow_id.clone(), vec![row])
        } else {
            let wf = service::string(args, "workflowId")?;
            service::load(&self.store, scope, wf, "workflow").await?;
            let rows = self
                .store
                .workflow_history(
                    scope,
                    "run",
                    Some(wf),
                    args["cursor"].as_str().unwrap_or_default(),
                )
                .await?;
            if rows.len() == WORKFLOW_PAGE as usize {
                next = rows.last().map(|row| row.id.clone());
            }
            (wf.to_owned(), rows)
        };
        let mut items = vec![];
        for mut row in rows {
            let header: RunHeader = serde_json::from_str(&row.body)?;
            let eligible = header.status.active();
            let sequence = if eligible {
                row.version.checked_add(1).context("sequence_conflict")?
            } else {
                row.version
            };
            items.push(json!({"runId":row.id,"sequence":sequence,"status":header.status,"recoveryRequested":eligible}));
            if eligible {
                let previous = row.version;
                row.version = sequence;
                row.active = true;
                let journal = json!({"kind":"recoveryRequested","sequence":row.version,"runId":row.id,
                    "status":header.status,"timestamp":execution::now_ms()});
                writes.push((
                    record(
                        scope,
                        "event",
                        &format!("event_{}_{:020}", row.id, row.version),
                        &row.id,
                        row.version,
                        journal.to_string(),
                        false,
                    ),
                    None,
                ));
                writes.push((row, Some(previous)));
            }
        }
        Ok(json!({"workflowId":workflow,"items":items,"nextCursor":next}))
    }
    pub(super) async fn history(&self, scope: &Scope, args: &Value) -> Result<Value> {
        let wf = args["workflowId"].as_str();
        let stats = args["view"] == "stats";
        let runs = wf.is_some()
            || args["status"]
                .as_str()
                .is_some_and(|v| !matches!(v, "active" | "archived"))
            || ["view", "fromDate", "toDate", "resourceId"]
                .iter()
                .any(|k| args.get(*k).is_some());
        let mut cursor = args["cursor"].as_str().unwrap_or_default().to_owned();
        let limit = args["pageSize"].as_u64().unwrap_or(50) as usize;
        let mut items = vec![];
        let mut counts = BTreeMap::<String, u64>::new();
        let mut last = None;
        loop {
            let rows = self
                .store
                .workflow_history(scope, if runs { "run" } else { "workflow" }, wf, &cursor)
                .await?;
            let mut latest = BTreeMap::new();
            if !runs && !rows.is_empty() {
                let ids = rows.iter().map(|r| r.id.clone()).collect::<Vec<_>>();
                for row in self.store.workflow_latest_runs(scope, &ids).await? {
                    latest.insert(
                        row.workflow_id.clone(),
                        serde_json::from_str::<Run>(&row.body)?.view(&row),
                    );
                }
            }
            for row in &rows {
                let mut item = if runs {
                    header(row)?
                } else {
                    let mut head = serde_json::from_str::<Head>(&row.body)?.view(row);
                    head["lastRun"] = latest.remove(&row.id).unwrap_or(Value::Null);
                    head["status"] = json!(if head["archived"] == true {
                        "archived"
                    } else {
                        "active"
                    });
                    head
                };
                if !matches_filter(&item, args) {
                    continue;
                }
                if stats {
                    *counts
                        .entry(service::string(&item, "status")?.to_owned())
                        .or_default() += 1;
                    continue;
                }
                if items.len() == limit {
                    return Ok(json!({"items":items,"nextCursor":last}));
                }
                if runs && !header_only(args) {
                    item = serde_json::from_str::<Run>(&row.body)?.view(row);
                }
                if let Some(fields) = args["fields"].as_array() {
                    item.as_object_mut()
                        .context("invalid history item")?
                        .retain(|k, _| {
                            matches!(k.as_str(), "runId" | "workflowId")
                                || fields.iter().any(|f| f == k.as_str())
                        });
                }
                last = Some(row.id.clone());
                items.push(item);
            }
            if rows.len() < WORKFLOW_PAGE as usize {
                break;
            }
            cursor = rows.last().context("empty batch")?.id.clone();
        }
        if stats {
            return Ok(json!({"total":counts.values().sum::<u64>(),"byStatus":counts}));
        }
        Ok(json!({"items":items,"nextCursor":null}))
    }

    // Explicit retention sweep. Keep direct sources (also covers pre-link
    // snapshots). A new fork racing this scan is fenced in Repository::apply.
    pub(super) async fn prune(
        &self,
        scope: &Scope,
        wf: &str,
        args: &Value,
        writes: &mut Vec<(Record, Option<i64>)>,
    ) -> Result<Value> {
        self.require_read(scope, "workflow_run_cancel").await?;
        self.require_read(scope, "workflow_run_result").await?;
        let head = service::load(&self.store, scope, wf, "workflow").await?;
        ensure!(
            Some(head.version) == args["expectedRevision"].as_i64(),
            "revision_conflict"
        );
        let target = args["deleteRunId"].as_str();
        let before = args["pruneBefore"].as_u64();
        let mut cursor = String::new();
        let mut pinned = BTreeMap::<String, BTreeSet<String>>::new();
        let mut candidates = Vec::new();
        let mut found = false;
        loop {
            let rows = self
                .store
                .workflow_history(scope, "run", Some(wf), &cursor)
                .await?;
            for row in &rows {
                let run: RunHeader = serde_json::from_str(&row.body)?;
                if let Some(fork) = &run.fork {
                    pinned
                        .entry(fork.source_run_id.clone())
                        .or_default()
                        .insert(row.id.clone());
                }
                if target == Some(row.id.as_str())
                    || before.is_some_and(|cut| created_at(&row.id).is_some_and(|t| t < cut))
                {
                    found = true;
                    if !run.status.terminal() || row.active || row.pending_card {
                        ensure!(target.is_none(), "history_not_ready");
                    } else {
                        candidates.push((row.id.clone(), row.version));
                    }
                }
            }
            if rows.len() < WORKFLOW_PAGE as usize {
                break;
            }
            cursor = rows.last().context("empty batch")?.id.clone();
        }
        ensure!(found || target.is_none(), "not_found");
        let mut deleted = vec![];
        let mut more = false;
        let mut retained = Vec::new();
        for (id, version) in candidates {
            if let Some(children) = pinned.get(&id) {
                ensure!(target.is_none(), "history_in_use");
                retained.push(children);
                continue;
            }
            if deleted.len() == WORKFLOW_PAGE as usize {
                more = true;
                break;
            }
            let row = service::load(&self.store, scope, &id, "run").await?;
            ensure!(row.version == version, "revision_conflict");
            let tree: Run = serde_json::from_str(&row.body)?;
            self.authorize_tree(&tree).await?;
            writes.push((
                record(scope, "purge", &id, wf, version, String::new(), false),
                Some(version),
            ));
            deleted.push(id);
        }
        more |= retained
            .iter()
            .any(|children| children.iter().all(|id| deleted.contains(id)));
        Ok(
            json!({"workflowId":wf,"deletedRunIds":deleted,"hasMore":more,"retainedSources":retained.len()}),
        )
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn epoch_millis_and_closed_history_range() {
        assert_eq!(
            created_at("run_00001797608414247374_suffix"),
            Some(1797608414247)
        );
        let row = json!({"status":"paused","resourceId":"demo","createdAt":123});
        assert!(matches_filter(
            &row,
            &json!({"fromDate":123,"toDate":123,"resourceId":"demo"})
        ));
        for filter in [
            json!({"fromDate":124}),
            json!({"toDate":122}),
            json!({"status":"running"}),
            json!({"resourceId":"other"}),
        ] {
            assert!(!matches_filter(&row, &filter))
        }
    }
}
