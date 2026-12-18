//! Usage for the authorized run tree. Only the latest revision of each
//! operation at the selected frontier reaches this projection.
use super::{MessageProcessor, Summary};
use pioneer_entity::execution_observation::Model as Observation;
use serde_json::{Value, json};
use std::collections::BTreeMap;

struct WorkflowTotals {
    summary: Summary,
    tokens: Option<u64>,
    unfinished: u64,
}
impl Default for WorkflowTotals {
    fn default() -> Self {
        Self {
            summary: Summary::default(),
            tokens: Some(0),
            unfinished: 0,
        }
    }
}
impl WorkflowTotals {
    fn observe(&mut self, row: &Observation, facts: &Value) {
        self.summary.observe_usage(row, facts);
        if row.kind != "provider_attempt" {
            return;
        }
        if matches!(row.status.as_str(), "started" | "running") {
            self.unfinished += 1;
        }
        let usage = &facts["usage"];
        let amount = usage["reported_total_tokens"].as_u64().or_else(|| {
            usage["input_tokens"]
                .as_u64()?
                .checked_add(usage["output_tokens"].as_u64()?)
        });
        self.tokens = self.tokens.zip(amount).and_then(|(a, b)| a.checked_add(b));
    }
    fn value(self) -> Value {
        let count = self.summary.attempts;
        let external = self.summary.external_snapshots;
        json!({
            "attempts":count, "unfinishedAttempts":self.unfinished, "externalSnapshots":external,
            "totalTokens":self.tokens.filter(|_|count>0 && external==0),
            "tokens":self.summary.token_quantities(), "costs":self.summary.own_amounts(),
            "coverage":self.summary.financial_coverage(), "unknownCosts":self.summary.unknown,
            "partialCosts":self.summary.partial
        })
    }
}

#[derive(Default)]
struct Breakdown {
    total: WorkflowTotals,
    by_purpose: BTreeMap<String, WorkflowTotals>,
}

impl Breakdown {
    fn observe(&mut self, row: &Observation, facts: &Value) {
        self.total.observe(row, facts);
        if row.kind == "provider_attempt" {
            self.by_purpose
                .entry(row.purpose.clone())
                .or_default()
                .observe(row, facts);
        }
    }

    fn value(self) -> Value {
        let mut value = self.total.value();
        value["byPurpose"] = Value::Array(
            self.by_purpose
                .into_iter()
                .map(|(purpose, totals)| {
                    let mut entry = totals.value();
                    entry["purpose"] = purpose.into();
                    entry
                })
                .collect(),
        );
        value
    }
}

const MAX_EXTERNAL_SAMPLES: usize = 32;

// External counters can cover a whole session, including earlier turns.
// Project only normalized counters and labels, never native payloads or IDs.
fn label(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| {
        !s.is_empty()
            && s.len() <= 128
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
    })
}

fn external_sample(row: &Observation, usage: &Value, run: &str, step: &str) -> Value {
    let cost = usage["cost_usd"]
        .as_number()
        .or_else(|| usage["total_cost_usd"].as_number())
        .filter(|n| n.as_f64().is_some_and(|v| v.is_finite() && v >= 0.0));
    json!({
        "runId":run, "stepPath":step, "recordedAtMs":row.recorded_at_ms,
        "runtime":label(&usage["runtime"]).or(row.provider.as_deref()),
        "scope":label(&usage["scope"]).unwrap_or("unknown"),
        "baseline":label(&usage["baseline"]).unwrap_or("unknown"),
        "inputTokens":usage["input_tokens"].as_u64(),
        "outputTokens":usage["output_tokens"].as_u64(),
        "totalTokens":usage["total_tokens"].as_u64().or_else(|| usage["reported_total_tokens"].as_u64()),
        "cacheReadInputTokens":usage["cache_read_input_tokens"].as_u64(),
        "cacheWriteInputTokens":usage["cache_write_input_tokens"].as_u64()
            .or_else(|| usage["cache_creation_input_tokens"].as_u64()),
        "reasoningTokens":usage["reasoning_tokens"].as_u64(),
        "costUsd":cost, "costScope":label(&usage["cost_scope"]), "costBasis":label(&usage["cost_basis"])
    })
}

#[derive(Default)]
struct Report {
    run: Breakdown,
    steps: BTreeMap<(String, String), Breakdown>,
    samples: BTreeMap<(i64, i64), Value>,
}

impl Report {
    fn observe(&mut self, key: (String, String), row: &Observation, facts: &Value) {
        if row.kind == "external_usage_snapshot" {
            // Threads are scanned separately. Retain the newest samples across all steps.
            self.samples.insert(
                (row.recorded_at_ms, row.sequence),
                external_sample(row, &facts["usage"], &key.0, &key.1),
            );
            if self.samples.len() > MAX_EXTERNAL_SAMPLES {
                self.samples.pop_first();
            }
        }
        self.run.observe(row, facts);
        self.steps.entry(key).or_default().observe(row, facts);
    }

    fn value(self, read_at_ms: i64) -> Value {
        let external = self.run.total.summary.external_snapshots;
        let mut usage = self.run.value();
        // Background operations can arrive even after the last known attempt finished.
        usage["readAtMs"] = read_at_ms.into();
        usage["mayChange"] = true.into();
        usage["externalUsage"] = json!({
            "additive":false, "omitted":external.saturating_sub(self.samples.len() as u64),
            "samples":self.samples.into_values().collect::<Vec<_>>()
        });
        usage["byStep"] = Value::Array(
            self.steps
                .into_iter()
                .map(|((run, path), totals)| {
                    let mut v = totals.value();
                    v["runId"] = run.into();
                    v["stepPath"] = path.into();
                    v
                })
                .collect(),
        );
        usage
    }
}

impl MessageProcessor {
    /// Same immutable attempt frontier, decimal accounting and cost basis
    /// selection as execution observability. Never add cumulative CLI snapshots.
    pub(crate) async fn workflow_usage(
        &self,
        scope: &pioneer_crud::WorkflowScope,
        mut query: pioneer_workflows::UsageScope,
    ) -> anyhow::Result<Value> {
        let workspace = &scope.workspace;
        let read_at_ms = chrono::Utc::now().timestamp_millis();
        let mut report = Report::default();
        if query.has_decisions {
            query.turns.entry(scope.root.clone()).or_default();
        }
        let frontier = self
            .crud_store
            .execution_workspace_frontier(workspace)
            .await?;
        for (thread, turns) in query.turns {
            let mut after = 0;
            while after < frontier {
                let rows = self
                    .crud_store
                    .execution_observation_page(workspace, &thread, after, frontier, 100, true)
                    .await?;
                let Some(last) = rows.last() else { break };
                after = last.sequence;
                let rows = rows
                    .into_iter()
                    .filter(|row| {
                        matches!(
                            row.kind.as_str(),
                            "provider_attempt" | "external_usage_snapshot"
                        ) && (row.purpose == "decision"
                            || row
                                .turn_id
                                .as_ref()
                                .is_some_and(|id| turns.contains_key(id)))
                    })
                    .collect();
                for (row, facts) in self.observation_facts(workspace, &thread, rows).await? {
                    let key = if row.purpose == "decision" {
                        let call = &facts["context_manifest"]["workflow"];
                        let Some(id) = call["runId"].as_str().filter(|id| query.runs.contains(*id))
                        else {
                            continue;
                        };
                        (
                            id.to_owned(),
                            call["stepPath"].as_str().unwrap_or_default().to_owned(),
                        )
                    } else {
                        let Some(key) = row.turn_id.as_ref().and_then(|id| turns.get(id)) else {
                            continue;
                        };
                        key.clone()
                    };
                    report.observe(key, &row, &facts);
                }
            }
        }
        Ok(report.value(read_at_ms))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn observation(kind: &str, purpose: &str) -> Observation {
        serde_json::from_value(json!({
            "sequence":1,"workspace_id":"ws","operation_id":"call","revision":1,"source_revision":1,
            "resolution_origin":"test","owner_kind":"thread","owner_id":"owner","kind":kind,
            "purpose":purpose,"status":"completed","recorded_at_ms":1,"facts_json":"{}"
        }))
        .unwrap()
    }

    #[test]
    fn charge_one_basis_per_attempt_and_never_add_external_snapshots() {
        let mut row = observation("provider_attempt", "decision");
        let facts = json!({"usage":{"input_tokens":10,"output_tokens":3,"reasoning_tokens":2,
            "accounting":{"reported_cost":{"amount":0.25,"amount_decimal":"0.25","currency":"USD"},
            "estimated_cost":{"amount_decimal":"0.19","currency":"USD"}}}});
        let mut total = WorkflowTotals::default();
        total.observe(&row, &facts);
        let result = total.value();
        assert_eq!(result["totalTokens"], 13);
        assert_eq!(result["costs"].as_array().unwrap().len(), 1);
        assert_eq!(result["costs"][0]["amount_decimal"], "0.25");
        assert_eq!(result["costs"][0]["basis"], "provider_reported");
        let mut partial = Report::default();
        partial.observe(("run".into(), "classify".into()), &row, &facts);
        row.kind = "external_usage_snapshot".into();
        row.purpose = "external_runtime".into();
        row.sequence = 2;
        partial.observe(("run".into(), "write".into()), &row, &facts);
        let result = partial.value(10);
        assert_eq!(result["byPurpose"].as_array().unwrap().len(), 1);
        assert_eq!(result["byPurpose"][0]["totalTokens"], 13);
        assert_eq!(result["byStep"][0]["totalTokens"], 13);
        assert!(result["byStep"][1]["totalTokens"].is_null());
        assert_eq!(result["costs"][0]["amount_decimal"], "0.25");
        assert_eq!(result["externalUsage"]["samples"][0]["inputTokens"], 10);
        assert_eq!(result["attempts"], 1);
        assert_eq!(result["externalSnapshots"], 1);
        assert!(result["totalTokens"].is_null());
        assert_eq!(result["coverage"], "partial");
    }

    #[test]
    fn late_memory_cost_has_its_own_purpose_and_keeps_the_step_total() {
        let mut report = Report::default();
        let step = (String::from("run"), String::from("explain"));
        let main = observation("provider_attempt", "main");
        let mut memory = observation("provider_attempt", "memory_extraction");
        memory.sequence = 2;
        memory.operation_id = "memory".into();
        let response = json!({"usage":{
            "input_tokens":7624,"output_tokens":271,"reported_total_tokens":7895,
            "accounting":{"estimated_cost":{"amount_decimal":"0.00371785"}}
        }});
        let mut initial = Report::default();
        initial.observe(step.clone(), &main, &response);
        let early = initial.value(100);
        assert_eq!(early["mayChange"], true);
        assert_eq!(early["unfinishedAttempts"], 0);
        assert_eq!(early["totalTokens"], 7895);
        assert_eq!(early["coverage"], "complete");

        memory.recorded_at_ms = 200;
        report.observe(step.clone(), &main, &response);
        report.observe(
            step,
            &memory,
            &json!({"usage":{
                "input_tokens":3668,"output_tokens":24,
                "accounting":{"estimated_cost":{"amount_decimal":"0.00162745"}}
            }}),
        );
        let v = report.value(345);
        assert_eq!(v["mayChange"], true);
        assert_eq!(v["readAtMs"], 345);
        assert_eq!(v["unfinishedAttempts"], 0);
        assert_eq!(v["coverage"], "complete");
        assert_eq!(v["totalTokens"], 11587);
        assert_eq!(v["costs"][0]["amount_decimal"], "0.0053453");
        assert_eq!(v["byPurpose"][0]["purpose"], "main");
        assert_eq!(v["byPurpose"][0]["totalTokens"], 7895);
        assert_eq!(v["byPurpose"][1]["purpose"], "memory_extraction");
        assert_eq!(v["byPurpose"][1]["totalTokens"], 3692);
        assert_eq!(
            v["byPurpose"][1]["costs"][0]["amount_decimal"],
            "0.00162745"
        );
        assert_eq!(v["byPurpose"][0], early["byPurpose"][0]);
        assert_eq!(v["byStep"][0]["byPurpose"], v["byPurpose"]);
        assert_eq!(v["byStep"][0]["costs"], v["costs"]);
    }

    #[test]
    fn external_counters_stay_scoped_and_never_become_a_step_charge() {
        let mut report = Report::default();
        let row = observation("external_usage_snapshot", "external_runtime");
        report.observe(("child".into(), "explain".into()), &row, &json!({"usage":{
            "runtime":"executor","scope":"session_snapshot","input_tokens":13498,
            "output_tokens":109,"total_tokens":13607,"reasoning_tokens":0,
            "total_cost_usd":0.2,"cost_scope":"session_snapshot_including_subagents",
            "cost_basis":"sdk_estimate","native_thread_id":"SECRET","native_usage":{"key":"SECRET"},
            "cache_read_input_tokens":"SECRET","baseline":{"text":"SECRET"}
        }}));
        let v = report.value(10);
        let sample = &v["externalUsage"]["samples"][0];
        assert_eq!(sample["runId"], "child");
        assert_eq!(sample["stepPath"], "explain");
        assert_eq!(sample["runtime"], "executor");
        assert_eq!(sample["scope"], "session_snapshot");
        assert_eq!(sample["baseline"], "unknown");
        assert_eq!(sample["inputTokens"], 13498);
        assert_eq!(sample["outputTokens"], 109);
        assert_eq!(sample["totalTokens"], 13607);
        assert_eq!(sample["reasoningTokens"], 0);
        assert_eq!(sample["costUsd"], 0.2);
        assert_eq!(sample["costScope"], "session_snapshot_including_subagents");
        assert!(!v.to_string().contains("SECRET"));
        assert_eq!(v["externalUsage"]["additive"], false);
        for totals in [&v, &v["byStep"][0]] {
            assert_eq!(totals["attempts"], 0);
            assert_eq!(totals["externalSnapshots"], 1);
            assert_eq!(totals["coverage"], "partial");
            assert!(totals["totalTokens"].is_null());
            assert_eq!(totals["tokens"], json!([]));
            assert_eq!(totals["costs"], json!([]));
            assert_eq!(totals["byPurpose"], json!([]));
        }
    }

    #[test]
    fn newest_samples_survive_out_of_order_threads_and_pending_attempts() {
        let mut report = Report::default();
        let mut row = observation("external_usage_snapshot", "external_runtime");
        for seq in (1..=MAX_EXTERNAL_SAMPLES as i64 + 1).rev() {
            row.sequence = seq;
            report.observe(
                ("child".into(), "write".into()),
                &row,
                &json!({"usage":{"input_tokens":seq}}),
            );
        }
        let mut pending = observation("provider_attempt", "decision");
        pending.status = "started".into();
        report.observe(("root".into(), "classify".into()), &pending, &json!({}));
        let v = report.value(20);
        assert_eq!(v["externalUsage"]["omitted"], 1);
        assert_eq!(v["externalUsage"]["samples"][0]["inputTokens"], 2);
        assert_eq!(
            v["externalUsage"]["samples"].as_array().unwrap().len(),
            MAX_EXTERNAL_SAMPLES
        );
        assert_eq!(v["unfinishedAttempts"], 1);
        assert_eq!(v["byPurpose"][0]["purpose"], "decision");
        assert_eq!(v["byPurpose"][0]["unfinishedAttempts"], 1);
        assert_eq!(v["byStep"][0]["unfinishedAttempts"], 0);
        assert_eq!(v["byStep"][1]["externalSnapshots"], 0);
        assert!(v["totalTokens"].is_null());
    }
}
