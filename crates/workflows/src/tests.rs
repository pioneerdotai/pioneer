use super::*;
use pioneer_crud::CrudStore;
use pioneer_protocol::TaskRunStatus;
use std::sync::{Arc, Mutex};

fn review() -> Value {
    parse_json(include_bytes!("../examples/review.json")).unwrap()
}

#[test]
fn long_utf8_agent_instructions_do_not_overflow_the_task_title() {
    let instructions = "Проверь выбранные ошибки и составь план. ".repeat(12);
    let params = task::template(&instructions, "plan", &json!({}), "nonce", 0).unwrap();
    assert_eq!(params["agentRole"], instructions);
    assert_eq!(params["title"], "Workflow · plan");
    assert!(!task::oversized_title(&json!({"params":params})));
    let short = task::template("reviewer", "check", &json!({}), "nonce", 0).unwrap();
    assert_eq!(short["title"], "reviewer · check");
    assert!(task::step_title(&"界".repeat(300)).len() <= pioneer_tasks::MAX_TASK_TITLE_BYTES);
    assert!(task::oversized_title(
        &json!({"params":{"title":"я".repeat(257)}})
    ));
    assert!(!task::oversized_title(
        &json!({"params":{"title":"я".repeat(256)}})
    ));
}

#[test]
fn task_prompt_shows_the_complete_response_for_each_catalog_check() {
    let product = parse_json(include_bytes!("../examples/product.json")).unwrap();
    let checks = product["graph"]
        .as_array()
        .unwrap()
        .iter()
        .find(|step| step["id"] == "checks")
        .unwrap();
    for (step, field) in [("demand", "value"), ("delivery", "feasibility")] {
        let branch = checks["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|step_def| step_def["id"] == step)
            .unwrap();
        let schema = &branch["outputSchema"];
        let params = task::template("reviewer", step, schema, "nonce", 0).unwrap();
        let instructions = params["outputInstructions"].as_str().unwrap();
        assert!(instructions.contains(&schema.to_string()));
        let response: Value = serde_json::from_str(instructions.lines().last().unwrap()).unwrap();
        assert_eq!(response, json!({"data":{"value":{(field):"<string>"}}}));
    }
}

#[test]
fn response_examples_preserve_nested_types_and_skip_invalid_samples() {
    let schema = json!({
        "type":"object",
        "properties":{
            "items":{"type":"array","items":{"type":"object","properties":{
                "cost":{"type":"number"}, "approved":{"type":"boolean"},
                "notes":{"type":"null"}, "tier":{"enum":["basic","pro"]}
            }}},
            "label":{"type":["null","string"]}
        }
    });
    assert_eq!(
        schema::output_example(&schema),
        Some(json!({
            "items":[{"cost":0,"approved":false,"notes":null,"tier":"basic"}],
            "label":"<string>"
        }))
    );
    for schema in [
        json!({"type":"integer","minimum":5}),
        json!({"type":"array","minItems":2,"items":{"type":"number"}}),
        json!({"type":"object","properties":{"id":{"type":"string","pattern":"^[0-9]+$"}},"required":["id"]}),
        json!({"oneOf":[{"type":"string"},{"type":"boolean"}]}),
    ] {
        assert!(schema::output_example(&schema).is_none());
        let params = task::template("analyst", "review", &schema, "nonce", 0).unwrap();
        let instructions = params["outputInstructions"].as_str().unwrap();
        assert!(instructions.contains("data.value"));
        assert!(instructions.ends_with(&schema.to_string()));
    }
}

#[test]
fn explicit_input_schema_requires_a_bridge_and_checks_closed_outputs() {
    let mut doc = review();
    let plan = Plan::parse(doc.clone()).unwrap();
    assert_eq!(plan.summary()["agents"], 2);
    let Op::Agent { schema, .. } = &plan.steps[1].op else {
        panic!()
    };
    assert!(schema.check(&json!({"risk":"a","area":"b"})).is_ok());
    for bad in [
        json!({"risk":"a","area":"b","extra":1}),
        json!({"risk":"a"}),
        json!({"risk":"a","area":2}),
        json!({"fallbackUsed":true,"schemaValid":false}),
    ] {
        assert!(schema.check(&bad).is_err());
    }
    doc["graph"].as_array_mut().unwrap().remove(2);
    // Without an explicit constraint, the next agent accepts the full object.
    assert!(Plan::parse(doc.clone()).is_ok());
    doc["graph"][2]["inputSchema"] = json!({"type":"object","required":["prompt"],"properties":{"prompt":{"type":"string"}},"additionalProperties":false});
    let error = Plan::parse(doc).unwrap_err();
    let issue = serde_json::to_value(error.downcast_ref::<Issue>().unwrap()).unwrap();
    assert_eq!(issue["code"], "incompatible-schema");
    assert_eq!(issue["stepId"], "check");
    assert_eq!(issue["path"], "graph.2");
    assert_eq!(issue["expected"], json!(["prompt"]));
    assert_eq!(issue["actual"], json!(["risk", "area"]));
}

#[test]
fn reject_future_steps_recursive_interpolation_and_duplicate_keys() {
    let mut doc = review();
    doc["graph"][0]["mapConfig"]["prompt"] = json!({"step":"check","path":"text"});
    assert!(Plan::parse(doc).is_err());
    let mut doc = review();
    doc["graph"][1]["id"] = json!("prepare");
    assert!(Plan::parse(doc).is_err());
    assert!(parse_json(br#"{"a":{"b":0,"b":1}}"#).is_err());
    let mut doc = review();
    doc["graph"][0]["mapConfig"] = json!(doc["graph"][0]["mapConfig"].to_string());
    let plan = Plan::parse(doc).unwrap();
    let Op::Map(fields) = &plan.steps[0].op else {
        panic!()
    };
    let result =
        graph::mapping(fields, &json!({"brief":"${stepResults.analyze.area}"}), &[]).unwrap();
    assert!(
        result["prompt"]
            .as_str()
            .unwrap()
            .ends_with("${stepResults.analyze.area}")
    );
}

#[derive(Default)]
struct Fake {
    stream: Arc<LiveStream>,
    decisions: Mutex<Vec<Value>>,
    code_enabled: bool,
    sandbox: Option<Arc<TestSandbox>>,
    patch: Option<Arc<TestPatch>>,
    route_gate: Option<Arc<tokio::sync::Notify>>,
    prompts: Mutex<Vec<String>>,
    pending: Mutex<BTreeSet<String>>,
    replies: Mutex<BTreeMap<String, Value>>,
    observations: Mutex<std::collections::VecDeque<Observation>>,
    cancelled: Mutex<Vec<String>>,
    artifact: Option<Vec<u8>>,
    missing_artifact: bool,
    selections: Mutex<Vec<(String, Option<pioneer_protocol::AgentToolLaunchSelection>)>>,
    lose_reply: bool,
    fallback: bool,
    legacy: bool,
    deny_second: bool,
    hide_analyst: bool,
    hide_tasks: bool,
    hidden_task: Option<String>,
    cards: Mutex<std::collections::BTreeMap<String, Value>>,
}
#[async_trait]
impl Host for Fake {
    fn live_stream(&self) -> Option<Arc<LiveStream>> {
        Some(self.stream.clone())
    }
    async fn decision_profile(
        &self,
        _: &Origin,
        _: Option<&Value>,
        config: &Value,
    ) -> Result<Value> {
        Ok(
            json!({"provider":"test","nativeProtocol":"system_one","model":config["model"]["model"].as_str().unwrap_or("triage"),"runtime":"api","source":"explicit"}),
        )
    }
    async fn decide(&self, call: DecisionCall) -> Result<Value> {
        let mut calls = self.decisions.lock().unwrap();
        calls.push(json!({"native":call.request.native,"input":call.request.input,"model":call.request.model,"coordinates":call.coordinates}));
        if call.request.input["attempt"] == 1 {
            anyhow::bail!("temporarily_unavailable")
        }
        Ok(
            json!({"answers":{"component":{"type":"choice","choice":"network"},"severity":{"type":"score","score":1.5},"dataLoss":{"type":"refusal"}},"usage":{"inputTokens":30,"outputTokens":12,"totalTokens":42}}),
        )
    }
    async fn check_trigger(
        &self,
        _: &Scope,
        _: &Value,
        _: bool,
        _: Option<&pioneer_protocol::TaskDependencyTriggerPolicy>,
    ) -> Result<bool> {
        Ok(!self.hide_tasks)
    }
    async fn webhook_endpoint(&self, id: &str, _: &str, _: bool) -> Result<(String, String)> {
        Ok((
            format!("https://example.invalid/webhooks/workflows/{id}/private-test-key"),
            "loopback".into(),
        ))
    }
    async fn catalog(&self, _: &Origin) -> Result<Vec<ProgramTool>> {
        if self.route_gate.is_some() {
            return Ok(["contrast-test","restore-test"].into_iter().map(|id| ProgramTool {
                id:id.into(),version:"1".into(),input_schema:json!({"type":"object"}),
                output_schema:json!({"type":"object","properties":{"test":{"type":"string"}},"required":["test"]}),
                effect:"read".into()
            }).collect());
        }
        if self.patch.is_none() {
            return Ok(vec![]);
        }
        Ok(vec![ProgramTool {
            id: "apply_patch".into(),
            version: "1".into(),
            input_schema: json!({"type":"object"}),
            output_schema: json!(true),
            effect: "filesystem_write".into(),
        }])
    }
    async fn pin_patch(&self, _: &Scope, _: &Origin, _: &Value, text: &str) -> Result<String> {
        let patch = self.patch.as_ref().unwrap();
        Ok(format!("{}@{}", text, patch.base.lock().unwrap()))
    }
    async fn invoke(&self, call: Invocation) -> Result<Value> {
        if let Some(gate) = &self.route_gate {
            if call.tool.id == "contrast-test" && call.arguments["prefs"] == false {
                gate.notified().await;
            }
            return Ok(json!({"test":call.tool.id}));
        }
        assert!(call.approved());
        let patch = self.patch.as_ref().unwrap();
        patch.writes.lock().unwrap().push(call.call_id);
        patch.committed.notify_one();
        anyhow::bail!("outcome_unknown")
    }
    async fn applied_patch(&self, _: &Origin, call_id: &str) -> Result<Option<Value>> {
        Ok(self
            .patch
            .as_ref()
            .unwrap()
            .writes
            .lock()
            .unwrap()
            .iter()
            .any(|id| id == call_id)
            .then(|| json!({"applied":true,"callId":call_id})))
    }
    async fn execute_code(&self, call: CodeInvocation) -> Result<Value> {
        let sandbox = self.sandbox.as_ref().unwrap();
        assert_eq!(call.language, "node");
        assert_eq!(call.input, json!({"item":1}));
        assert_eq!(call.secrets, BTreeSet::from(["KEY".to_string()]));
        sandbox.started.notify_one();
        call.cancellation.cancelled().await;
        sandbox.cleaning.notify_one();
        sandbox.release.notified().await;
        anyhow::bail!("cancelled")
    }
    fn code_available(&self) -> bool {
        self.code_enabled
    }
    async fn authorize(&self, _: &Origin, _: &str) -> Result<Scope> {
        Ok(Scope {
            workspace: "ws".into(),
            root: "thread".into(),
            owner: "owner".into(),
        })
    }
    fn role_available(&self, role: &str) -> bool {
        !(self.hide_analyst && role == "analyst")
    }
    async fn authorize_binding(&self, _: &Origin, binding: &Binding, _: &str) -> Result<()> {
        anyhow::ensure!(
            !self.hide_tasks && self.hidden_task.as_deref() != Some(binding.task.as_str()),
            "access_denied"
        );
        Ok(())
    }
    async fn artifact(&self, _: &Origin, _: &str, _: &str) -> Result<Vec<u8>> {
        anyhow::ensure!(!self.missing_artifact, "not_found");
        Ok(self
            .artifact
            .clone()
            .unwrap_or(serde_json::to_vec(&review())?))
    }
    async fn prepare(
        &self,
        _: &Origin,
        _: &str,
        step: &str,
        _: Value,
        launch: Option<&pioneer_protocol::AgentToolLaunchSelection>,
        _: &str,
    ) -> Result<(Value, Option<pioneer_crud::AgentCommitInput>)> {
        self.selections
            .lock()
            .unwrap()
            .push((step.to_owned(), launch.cloned()));
        Ok((json!(step), None))
    }
    async fn launch(&self, _: &Scope, ticket: &Value, prompt: &str, _: &str) -> Result<Binding> {
        self.prompts.lock().unwrap().push(prompt.to_owned());
        if self.lose_reply {
            anyhow::bail!("ambiguous write")
        }
        if self.deny_second && ticket == "check" {
            return Err(LaunchDenied.into());
        }
        Ok(Binding {
            task: ticket.as_str().unwrap().into(),
            run: Some("first".into()),
        })
    }
    async fn observe(
        &self,
        _: &CrudStore,
        _: &Scope,
        _: &Origin,
        b: &Binding,
    ) -> Result<Observation> {
        if let Some(next) = self.observations.lock().unwrap().pop_front() {
            return Ok(next);
        }
        if self.pending.lock().unwrap().contains(&b.task) {
            return Ok(Observation::Pending);
        }
        let data = if let Some(value) = self.replies.lock().unwrap().get(&b.task).cloned() {
            json!({"value":value})
        } else if self.fallback {
            json!({"risk":"cache","area":"private field","fallbackUsed":true,"schemaValid":false})
        } else if b.task == "analyze" {
            json!({"value":{"risk":"cache","area":"private field"}})
        } else {
            json!({"value":{"text":"test reload"}})
        };
        let data = if self.legacy {
            data["value"].clone()
        } else {
            data
        };
        Ok(Observation::Finished(TaskRunStatus::Succeeded, Some(data)))
    }
    async fn cancel(&self, _: &Scope, binding: &Binding) -> Result<()> {
        self.cancelled.lock().unwrap().push(binding.task.clone());
        Ok(())
    }
    async fn publish(&self, _: &Origin, _: &str, id: &str, v: Value, _: bool) -> Result<()> {
        self.cards.lock().unwrap().insert(id.into(), v);
        Ok(())
    }
}
fn commands() -> Vec<String> {
    specs().into_iter().map(|s| s.spec.name).collect()
}
fn origin() -> Origin {
    Origin {
        thread: "thread".into(),
        turn: Some("turn".into()),
    }
}

#[tokio::test]
async fn launch_choices_survive_round_trip_and_stay_local_to_each_step() {
    let mut doc = review();
    doc["graph"][1]["launch"] = json!({
        "profile":{"kind":"model","providerId":"cli_runtime:codex","modelId":"model-a"},
        "reasoning":{"effort":"high"}
    });
    let host = Fake::default();
    let plan = Plan::parse(doc.clone()).unwrap();
    assert_eq!(serde_json::to_value(&plan.doc).unwrap(), doc);
    plan.prepare(
        &host,
        &origin(),
        1,
        "review".into(),
        json!({"brief":"change"}),
        &mut vec![],
    )
    .await
    .unwrap();
    doc["graph"][3]["launch"] = json!({
        "identity":{"kind":"exact","id":"abcdefghijklmnopqrstu"},
        "profile":{"kind":"model","providerId":"api","modelId":"model-b"},
        "useDefaultReasoning":true
    });
    let updated = Plan::parse(doc.clone()).unwrap();
    updated
        .prepare(
            &host,
            &origin(),
            2,
            "review".into(),
            json!({"brief":"another"}),
            &mut vec![],
        )
        .await
        .unwrap();
    let choices = host.selections.lock().unwrap();
    let analyst: pioneer_protocol::AgentToolLaunchSelection =
        serde_json::from_value(doc["graph"][1]["launch"].clone()).unwrap();
    let reviewer: pioneer_protocol::AgentToolLaunchSelection =
        serde_json::from_value(doc["graph"][3]["launch"].clone()).unwrap();
    assert_eq!(
        choices.as_slice(),
        &[
            ("analyze".to_owned(), Some(analyst.clone())),
            ("check".to_owned(), None),
            ("analyze".to_owned(), Some(analyst)),
            ("check".to_owned(), Some(reviewer)),
        ]
    );
}

#[test]
fn rejects_incompatible_or_malformed_launch_fields_before_dispatch() {
    for launch in [
        json!({"reasoning":{"effort":"high"},"useDefaultReasoning":true}),
        json!({"profile":{"kind":"model","modelId":" "}}),
        json!({"profile":{"kind":"model","modelId":"x","providerId":""}}),
        json!({"identity":{"kind":"exact","id":"invalid"}}),
        json!({"reasoning":{"effort":""}}),
        json!({"model":"unknown"}),
    ] {
        let mut doc = review();
        doc["graph"][3]["launch"] = launch;
        let error = Plan::parse(doc).unwrap_err();
        let issue = error.downcast_ref::<Issue>().unwrap();
        assert_eq!(issue.path, "graph.3.launch");
        assert_eq!(issue.step_id.as_deref(), Some("check"));
    }
    let mut doc = review();
    doc["graph"][0]["launch"] = json!({});
    assert!(Plan::parse(doc).is_err());
}

#[tokio::test]
async fn a_definitive_task_rejection_releases_a_cancelled_dispatch() {
    for cancel in [false, true] {
        let mut run = Plan::parse(review())
            .unwrap()
            .prepare(
                &Fake::default(),
                &origin(),
                1,
                "review".into(),
                json!({"brief":"abc"}),
                &mut vec![],
            )
            .await
            .unwrap();
        run.checkpoint(json!({"prompt":"abc"}));
        run.start_step("analyze");
        run.dispatching = true;
        run.sending = Some("analyze".into());
        run.reconcile_to = Some(Status::Running);
        run.status = Status::Blocked;
        run.error = Some("outcome_unknown".into());
        if cancel {
            run.control("workflow_run_cancel", None).unwrap();
        }
        run.reject_dispatch("analyze", Status::Failed, "task_title_too_long");
        assert!(!run.accepted());
        assert_eq!(run.dispatch_id(), None);
        assert!(run.reconcile_to.is_none());
        assert_eq!(
            run.status,
            if cancel {
                Status::Cancelled
            } else {
                Status::Failed
            }
        );
        assert_eq!(
            run.error.as_deref(),
            (!cancel).then_some("task_title_too_long")
        );
    }
}

#[tokio::test]
async fn pause_only_after_accepted_work_and_cancel_is_terminal() {
    let mut run = Plan::parse(review())
        .unwrap()
        .prepare(
            &Fake::default(),
            &origin(),
            1,
            "review".into(),
            json!({"brief":"abc"}),
            &mut vec![],
        )
        .await
        .unwrap();
    run.control("workflow_run_pause", None).unwrap();
    assert_eq!(run.status, Status::Paused);
    run.control("workflow_run_resume", None).unwrap();
    run.checkpoint(json!({"prompt":"abc"}));
    run.dispatching = true;
    run.control("workflow_run_pause", None).unwrap();
    assert_eq!(run.status, Status::Pausing);
    run.dispatching = false;
    run.checkpoint(json!({"risk":"r","area":"a"}));
    assert_eq!(run.status, Status::Paused);
    assert_eq!(run.current(), Some("handoff"));
    run.control("workflow_run_cancel", None).unwrap();
    assert_eq!(run.status, Status::Cancelled);
    assert!(run.control("workflow_run_resume", None).is_err());
}

async fn fixture_store() -> Arc<CrudStore> {
    use sea_orm::ConnectionTrait;
    let fixture = pioneer_postgres_test::scoped_database().await.unwrap();
    let db = pioneer_postgres_pools::PostgresDatabase::new(
        fixture.connect_read_only().await.unwrap(),
        fixture.connection().clone(),
    );
    db.execute_unprepared(
        "INSERT INTO workspace(id,name,is_active,is_current) VALUES ('ws','fixture',TRUE,FALSE)",
    )
    .await
    .unwrap();
    db.execute_unprepared("INSERT INTO thread(id,workspace_id,preview,mode,model,model_provider,status,origin_kind,access_class,created_at,updated_at) VALUES ('thread','ws','','agent','m','p','active','user','workspace',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)").await.unwrap();
    Arc::new(CrudStore::new(db))
}

#[pioneer_postgres_test::postgres_test]
async fn identical_creates_have_independent_revisions_and_runs_but_retries_replay() {
    let store = fixture_store().await;
    let user = client(&store, Fake::default());
    let mut create = json!({
        "formatVersion": 1,
        "definition": review(),
        "start": {"inputData": {"brief": "same input"}},
        "requestId": "first"
    });
    let first = user.command("workflow_create", &create).await.unwrap();
    create["requestId"] = json!("second");
    let second = user.command("workflow_create", &create).await.unwrap();
    assert_ne!(first["workflowId"], second["workflowId"]);
    assert_ne!(first["runId"], second["runId"]);
    assert_eq!(
        user.command("workflow_create", &create).await.unwrap(),
        second
    );

    let workflows = user.command("workflow_list", &json!({})).await.unwrap();
    assert_eq!(workflows["items"].as_array().unwrap().len(), 2);
    for copy in [&first, &second] {
        assert_eq!(copy["revision"], 1);
        let query = json!({"workflowId": copy["workflowId"]});
        let runs = user.command("workflow_list", &query).await.unwrap();
        assert_eq!(runs["items"].as_array().unwrap().len(), 1);
        assert_eq!(runs["items"][0]["runId"], copy["runId"]);
    }

    let edit = json!({
        "workflowId": first["workflowId"], "expectedRevision": 1,
        "archived": true, "requestId": "archive-first"
    });
    let archived = user.command("workflow_update", &edit).await.unwrap();
    assert_eq!(archived["revision"], 2);
    let query = json!({"workflowId": second["workflowId"]});
    let unchanged = user.command("workflow_get", &query).await.unwrap();
    assert_eq!(unchanged["revision"], 1);
    assert_eq!(unchanged["archived"], false);
    assert_eq!(unchanged["definition"], create["definition"]);
}

#[pioneer_postgres_test::postgres_test]
async fn pinned_review_survives_worker_restart_and_command_replay() {
    let store = fixture_store().await;

    let host = Arc::new(Fake::default());
    let h = WorkflowService {
        allowed: commands(),
        store: store.clone(),
        host: host.clone(),
        origin: origin(),
    };
    let mut args = json!({"formatVersion":1,"definitionRef":{"artifactId":"a","versionId":"v"},"start":{"inputData":{}},"requestId":"start"});
    assert!(h.command("workflow_create", &args).await.is_err());
    assert!(store.workflow_frontier().await.unwrap().is_none());
    args["start"]["inputData"] = json!({"brief":"new feature"});
    let first = h.command("workflow_create", &args).await.unwrap();
    assert_eq!(first, h.command("workflow_create", &args).await.unwrap());
    args["start"]["inputData"] = json!({"brief":"different"});
    assert_eq!(
        h.command("workflow_create", &args)
            .await
            .unwrap_err()
            .to_string(),
        "request_conflict"
    );
    let mut update = json!({"workflowId":first["workflowId"],"expectedRevision":1,"archived":true,"requestId":"archive"});
    h.command("workflow_update", &update).await.unwrap();
    update["requestId"] = json!("stale");
    assert!(h.command("workflow_update", &update).await.is_err());
    assert!(h.command("workflow_run",&json!({"workflowId":first["workflowId"],"revision":1,"inputData":{"brief":"another"},"requestId":"new"})).await.is_err());
    for _ in 0..16 {
        let Some(through) = store.workflow_frontier().await.unwrap() else {
            break;
        };
        let batch = store.workflow_ready("", &through).await.unwrap();
        if batch.is_empty() {
            break;
        }
        // A fresh runner with no process-local cursor for every transition.
        let runner = Worker::new(&store, host.clone());
        for row in batch {
            runner.process(row).await.unwrap();
        }
    }
    let read = json!({"runId":first["runId"]});
    let result = h.command("workflow_run_result", &read).await.unwrap();
    assert_eq!(result["revision"], 1);
    assert_eq!(
        result["result"],
        json!({"risk":"cache","test":"test reload"})
    );
    let scope = Scope {
        owner: "other".into(),
        ..host.authorize(&origin(), "workflow_get").await.unwrap()
    };
    assert!(
        store
            .workflow_record(&scope, first["runId"].as_str().unwrap())
            .await
            .unwrap()
            .is_none()
    );
    assert!(store.workflow_frontier().await.unwrap().is_none());
    let query = json!({"runId":first["runId"],"view":"steps"});
    let steps = h.command("workflow_run_get", &query).await.unwrap();
    assert_eq!(steps["completed"], 2);
    assert_eq!(steps["total"], 2);
    assert_eq!(steps["steps"].as_array().unwrap().len(), 5);
    for step in steps["steps"].as_array().unwrap() {
        assert_eq!(step["status"], "succeeded");
        assert_eq!(step["attemptNo"], 1);
        assert!(step["startedAt"].is_number() && step["finishedAt"].is_number());
        assert!(step["finishedAt"].as_u64() >= step["startedAt"].as_u64());
    }
    let restricted = client(
        &store,
        Fake {
            hide_tasks: true,
            ..Default::default()
        },
    );
    let redacted = restricted
        .command("workflow_run_get", &query)
        .await
        .unwrap();
    let agent = &redacted["steps"][1];
    assert_eq!(agent["status"], "succeeded");
    assert_eq!(agent["bindingRestricted"], true);
    assert!(
        !redacted["availableActions"]
            .as_array()
            .unwrap()
            .contains(&json!("result"))
    );
    for key in ["binding", "taskId", "taskRunId", "taskStatus"] {
        assert!(agent.get(key).is_none());
    }
    assert!(
        restricted
            .command("workflow_run_result", &read)
            .await
            .is_err()
    );
    let prompts = host.prompts.lock().unwrap();
    assert_eq!(prompts.len(), 2);
    assert!(prompts[1].contains("cache"));
    assert!(!prompts[1].contains("private field"));
    let cards = host.cards.lock().unwrap();
    assert_eq!(cards.len(), 2);
    assert!(!json!(*cards).to_string().contains("private field"));
}

async fn exercise_failure(host: Fake, expected: &str, launches: usize) {
    let store = fixture_store().await;
    let host = Arc::new(host);
    let h = WorkflowService {
        store: store.clone(),
        host: host.clone(),
        allowed: commands(),
        origin: origin(),
    };
    let created=h.command("workflow_create",&json!({"formatVersion":1,"definition":review(),"start":{"inputData":{"brief":"change"}},"requestId":"start"})).await.unwrap();
    for _ in 0..12 {
        let Some(through) = store.workflow_frontier().await.unwrap() else {
            break;
        };
        let worker = Worker::new(&store, host.clone());
        for row in store.workflow_ready("", &through).await.unwrap() {
            worker.process(row).await.unwrap();
        }
    }
    let read = json!({"runId":created["runId"]});
    let status = h.command("workflow_run_get", &read).await.unwrap();
    assert_eq!(status["error"], expected);
    let details = h
        .command(
            "workflow_run_get",
            &json!({"runId":created["runId"],"view":"steps"}),
        )
        .await
        .unwrap();
    let index: usize = if host.deny_second { 3 } else { 1 };
    let failed = &details["steps"][index];
    assert_eq!(failed["error"]["code"], expected);
    assert_eq!(failed["stepPath"], details["errorStepPath"]);
    assert_eq!(failed["attemptNo"], 1);
    assert!(failed["startedAt"].is_number());
    assert_eq!(details["steps"][index + 1]["status"], "not_started");
    if host.fallback {
        assert_eq!(failed["status"], "failed");
        assert_eq!(failed["taskStatus"], "succeeded");
        assert!(failed["finishedAt"].is_number());
        assert_eq!(failed["taskRunId"], "first");
        assert!(details["stepId"].is_null());
        assert_eq!(failed["stepPath"], "analyze");
    }
    assert_eq!(host.prompts.lock().unwrap().len(), launches);
    assert!(
        h.command("workflow_run_result", &read)
            .await
            .unwrap()
            .get("result")
            .is_none()
    );
    if host.lose_reply {
        let pending = h
            .command(
                "workflow_run_cancel",
                &json!({"runId":created["runId"],"requestId":"cancel"}),
            )
            .await
            .unwrap();
        assert_eq!(pending["status"], "blocked");
        assert_eq!(pending["cancelRequested"], true);
        let scope = host.authorize(&origin(), "workflow_run_get").await.unwrap();
        let row = store
            .workflow_record(&scope, created["runId"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        let mut recovered: Run = serde_json::from_str(&row.body).unwrap();
        recovered.bind(
            "analyze",
            Binding {
                task: "late".into(),
                run: None,
            },
        );
        assert_eq!(recovered.status, Status::Cancelling);
    }
}

#[pioneer_postgres_test::postgres_test]
async fn ambiguous_launch_is_never_repeated() {
    exercise_failure(
        Fake {
            lose_reply: true,
            ..Default::default()
        },
        "outcome_unknown",
        1,
    )
    .await;
}

#[pioneer_postgres_test::postgres_test]
async fn invalid_task_fallback_closes_the_path_to_the_reviewer() {
    exercise_failure(
        Fake {
            fallback: true,
            ..Default::default()
        },
        "output_schema_failed",
        1,
    )
    .await;
}

#[pioneer_postgres_test::postgres_test]
async fn withdrawn_access_blocks_the_next_task() {
    exercise_failure(
        Fake {
            deny_second: true,
            ..Default::default()
        },
        "access_denied",
        2,
    )
    .await;
}

#[test]
fn published_commands_and_examples_describe_the_same_language() {
    let specs = specs();
    assert_eq!(specs.len(), 17);
    let commands = specs
        .iter()
        .map(|spec| spec.spec.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(commands.len(), specs.len());
    assert!(commands.contains("workflow_run_cancel"));
    assert!(commands.contains("workflow_run_fork"));
    assert!(commands.contains("workflow_schedule_set"));
    assert!(commands.contains("workflow_message_update"));
    assert!(commands.contains("workflow_schedule_list"));
    let wait = &specs
        .iter()
        .find(|s| s.spec.name == "workflow_run_wait")
        .unwrap()
        .spec;
    assert_eq!(
        wait.turn_item_execution_class,
        pioneer_protocol::TurnItemExecutionClass::DurableWait
    );
    assert_eq!(wait.recovery.max_wall_clock_secs, None);
    assert_eq!(wait.parameters["required"], json!(["runId"]));
    assert_eq!(
        wait.parameters["properties"]["mode"]["default"],
        "completion"
    );
    for invalid in [
        json!({"runId":"r","mode":"progress"}),
        json!({"runId":"r","mode":"events"}),
        json!({"runId":"r","mode":"events","afterSequence":0,"pageSize":0}),
        json!({"runId":"r","mode":"other"}),
        json!({"runId":"r","timeoutMs":-1}),
    ] {
        assert!(contract::validate("workflow_run_wait", &invalid).is_err());
    }
    let mut open = review();
    open["inputSchema"]["additionalProperties"] = json!(true);
    assert!(Plan::parse(open).is_ok());
    let mut unsupported = review();
    unsupported["graph"][0]["type"] = json!("unknown");
    assert!(
        Plan::parse(unsupported)
            .unwrap_err()
            .to_string()
            .contains("unsupported_feature")
    );
}

#[pioneer_postgres_test::postgres_test]
async fn workflow_wait_distinguishes_progress_from_completion_and_survives_pause() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let first = h
        .command(
            "workflow_create",
            &json!({
                "formatVersion":1, "requestId":"create", "definition":review(),
                "start":{"inputData":{"brief":"original"}}
            }),
        )
        .await
        .unwrap();
    let id = first["runId"].as_str().unwrap();
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_wait")
        .await
        .unwrap();
    let worker = Worker::new(&store, h.host.clone());
    let advance = || async {
        let row = service::load(&store, &scope, id, "run").await.unwrap();
        worker.process(row).await.unwrap();
    };
    let complete = json!({"runId":id});
    let progress = json!({"runId":id,"mode":"progress","afterSequence":first["sequence"]});
    let drive = async {
        advance().await;
        let next = h.command("workflow_run_wait", &progress).await.unwrap();
        assert_eq!(next["status"], "running");
        assert_eq!(next["waitTimedOut"], false);
        assert_ne!(next["sequence"], first["sequence"]);
        let poll = h
            .command(
                "workflow_run_wait",
                &json!({
                    "runId":id,"mode":"completion","timeoutMs":0
                }),
            )
            .await
            .unwrap();
        assert_eq!(poll["waitTimedOut"], true);
        h.command(
            "workflow_run_pause",
            &json!({"runId":id,"requestId":"pause"}),
        )
        .await
        .unwrap();
    };
    let (waiting, ()) = tokio::join!(h.command("workflow_run_wait", &complete), drive);
    let paused = waiting.unwrap();
    assert_eq!(paused["status"], "paused");
    assert_eq!(paused["waitTimedOut"], false);
    h.command(
        "workflow_run_resume",
        &json!({"runId":id,"requestId":"resume"}),
    )
    .await
    .unwrap();
    let finish = async {
        for _ in 0..12 {
            if !service::load(&store, &scope, id, "run")
                .await
                .unwrap()
                .active
            {
                return;
            }
            advance().await;
        }
        panic!("workflow did not finish");
    };
    let (waiting, ()) = tokio::join!(h.command("workflow_run_wait", &complete), finish);
    let done = waiting.unwrap();
    assert_eq!(done["status"], "succeeded");
    assert_eq!(done["waitTimedOut"], false);
    assert_eq!(done["completed"], 2);
}

#[pioneer_postgres_test::postgres_test]
async fn new_revision_and_cancellation_leave_the_paused_run_intact() {
    let store = fixture_store().await;
    let host = Arc::new(Fake::default());
    let h = WorkflowService {
        store: store.clone(),
        host: host.clone(),
        origin: origin(),
        allowed: commands(),
    };
    let create = json!({
        "formatVersion":1, "requestId":"one", "definition":review(),
        "start":{"inputData":{"brief":"original"}}
    });
    let first = h.command("workflow_create", &create).await.unwrap();
    // Stop the original client after the first Task. The next worker pass
    // would execute handoff, so a pause here leaves a clean checkpoint.
    let scope = host.authorize(&origin(), "workflow_run_get").await.unwrap();
    let run_id = first["runId"].as_str().unwrap();
    for _ in 0..8 {
        let row = store
            .workflow_record(&scope, run_id)
            .await
            .unwrap()
            .unwrap();
        let run: Run = serde_json::from_str(&row.body).unwrap();
        if run.current() == Some("handoff") {
            break;
        }
        Worker::new(&store, host.clone())
            .process(row)
            .await
            .unwrap();
    }
    let pause = json!({"runId":first["runId"],"requestId":"pause"});
    let paused = h.command("workflow_run_pause", &pause).await.unwrap();
    assert_eq!(paused["status"], "paused");

    let mut changed = review();
    changed["graph"][0]["mapConfig"]["prompt"] = json!({"value":"new instructions"});
    let update = json!({
        "workflowId":first["workflowId"],"expectedRevision":1,
        "formatVersion":1, "requestId":"replace","definition":changed
    });
    let head = h.command("workflow_update", &update).await.unwrap();
    assert_eq!(head["revision"], 2);
    let other = client(&store, Fake::default());
    let reopened = other
        .command("workflow_run_get", &json!({"runId":run_id,"view":"steps"}))
        .await
        .unwrap();
    assert_eq!(reopened["stepId"], "handoff");
    assert_eq!(reopened["completed"], 1);
    assert_eq!(reopened["status"], "paused");
    assert!(
        reopened["availableActions"]
            .as_array()
            .unwrap()
            .contains(&json!("resume"))
    );
    assert_eq!(reopened["steps"][1]["status"], "succeeded");
    assert_eq!(reopened["steps"][1]["taskId"], "analyze");
    assert_eq!(reopened["steps"][1]["taskRunId"], "first");
    assert_eq!(reopened["steps"][2]["status"], "not_started");
    let pinned = other
        .command(
            "workflow_get",
            &json!({"workflowId":reopened["workflowId"],"revision":reopened["revision"]}),
        )
        .await
        .unwrap();
    assert_eq!(pinned["headRevision"], 2);
    assert_eq!(pinned["revision"], 1);
    assert_eq!(pinned["definition"], review());
    let start = json!({
        "requestId":"two","workflowId":first["workflowId"],"revision":2,
        "inputData":{"brief":"another change"}
    });
    let second = h.command("workflow_run", &start).await.unwrap();
    assert_ne!(first["runId"], second["runId"]);
    let wait = json!({"runId":second["runId"],"timeoutMs":0});
    let waiting = h.command("workflow_run_wait", &wait).await.unwrap();
    assert_eq!(waiting["waitTimedOut"], true);
    assert_eq!(waiting["status"], "queued");
    let cancel = json!({"runId":second["runId"],"requestId":"cancel"});
    let cancelled = h.command("workflow_run_cancel", &cancel).await.unwrap();
    assert_eq!(cancelled["status"], "cancelled");
    let finished = h.command("workflow_run_wait", &wait).await.unwrap();
    assert_eq!(finished["waitTimedOut"], false);
    assert_eq!(finished["status"], "cancelled");
    let resume = json!({"runId":first["runId"],"requestId":"continue"});
    let running = h.command("workflow_run_resume", &resume).await.unwrap();
    assert_eq!(running["revision"], 1);
    for _ in 0..16 {
        let Some(through) = store.workflow_frontier().await.unwrap() else {
            break;
        };
        let worker = Worker::new(&store, host.clone());
        for row in store.workflow_ready("", &through).await.unwrap() {
            worker.process(row).await.unwrap();
        }
    }
    let get = json!({"runId":first["runId"]});
    let result = h.command("workflow_run_result", &get).await.unwrap();
    assert_eq!(result["status"], "succeeded");
    assert_eq!(result["revision"], 1);
    assert_eq!(h.command("workflow_create", &create).await.unwrap(), first);
    let prompts = host.prompts.lock().unwrap();
    assert_eq!(prompts.len(), 2);
    assert!(prompts[0].contains("original"));
    assert!(!prompts[0].contains("new instructions"));
}

// Trusted second client, authenticated in the same capsule without a model turn.
fn client(store: &Arc<CrudStore>, host: Fake) -> WorkflowService {
    WorkflowService {
        store: store.clone(),
        origin: Origin {
            thread: "thread".into(),
            turn: None,
        },
        host: Arc::new(host),
        allowed: commands(),
    }
}

fn connection<'a>(summary: &'a Value, id: &str, path: &str) -> &'a Value {
    summary["connections"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["target"]["stepId"] == id && c["target"]["path"] == path)
        .unwrap()
}

#[test]
fn connections_distinguish_order_named_and_relative_sources() {
    let mut doc = review();
    doc["graph"][2]["mapConfig"]["prompt"]["template"] =
        json!("${inputData.risk} ${initData.brief} ${stepResults.analyze.area} ${inputData.risk}");
    let plan = Plan::parse(doc.clone()).unwrap().summary();
    assert_eq!(
        plan["steps"],
        json!(["prepare", "analyze", "handoff", "check", "report"])
    );
    let sources = &connection(&plan, "handoff", "prompt")["sources"];
    assert_eq!(sources.as_array().unwrap().len(), 4);
    assert_eq!(sources[0]["via"], "inputData");
    assert_eq!(sources[0]["stepId"], "analyze");
    assert_eq!(sources[1]["kind"], "input");
    assert_eq!(sources[1]["path"], "brief");
    assert_eq!(sources[2]["via"], "stepResults");
    assert_eq!(sources[2]["path"], "area");
    assert_eq!(sources[3], sources[0]);
    assert_eq!(
        connection(&plan, "check", "prompt")["sources"][0]["stepId"],
        "handoff"
    );
    assert_eq!(
        connection(&plan, "report", "test")["sources"][0]["stepId"],
        "check"
    );
    assert_eq!(
        connection(&plan, "report", "risk")["sources"][0]["stepId"],
        "analyze"
    );
    doc["graph"].as_array_mut().unwrap().insert(
        2,
        json!({
            "type":"mapping","id":"new-input","mapConfig":{"risk":{"value":"unchanged"}}
        }),
    );
    let moved = Plan::parse(doc).unwrap().summary();
    let sources = &connection(&moved, "handoff", "prompt")["sources"];
    assert_eq!(sources[0]["stepId"], "new-input");
    assert_eq!(sources[2]["stepId"], "analyze");
    assert_eq!(connection(&moved, "new-input", "risk")["kind"], "value");
}

#[pioneer_postgres_test::postgres_test]
async fn edit_one_mapping_across_clients_without_losing_an_old_revision() {
    let store = fixture_store().await;
    let agent = WorkflowService {
        store: store.clone(),
        allowed: commands(),
        origin: origin(),
        host: Arc::new(Fake::default()),
    };
    let user = client(&store, Fake::default());
    let mut doc = review();
    let mut encoded = doc.clone();
    for node in encoded["graph"].as_array_mut().unwrap() {
        if let Some(map) = node.get_mut("mapConfig") {
            *map = json!(map.to_string());
        }
    }
    let head = agent
        .command(
            "workflow_create",
            &json!({"requestId":"create","formatVersion":1,"definition":encoded}),
        )
        .await
        .unwrap();
    let get = json!({"workflowId":head["workflowId"]});
    let original = user.command("workflow_get", &get).await.unwrap();
    assert_eq!(original["definition"], doc);
    assert_eq!(original["hash"], head["hash"]);
    assert_eq!(original["readOnly"], false);
    let mut reader = client(&store, Fake::default());
    reader.allowed.retain(|op| op == "workflow_get");
    let restricted = reader.command("workflow_get", &get).await.unwrap();
    assert_eq!(restricted["readOnly"], true);
    assert_eq!(restricted["availableActions"], json!(["get"]));
    assert_eq!(restricted["definition"], doc);
    let valid = user
        .command(
            "workflow_validate",
            &json!({"formatVersion":1,"definition":original["definition"]}),
        )
        .await
        .unwrap();
    assert_eq!(valid["valid"], true);
    assert_eq!(valid["plan"]["connections"], original["connections"]);
    let mut edit = json!({"formatVersion":1,"workflowId":head["workflowId"],"expectedRevision":1,"requestId":"noop","definition":doc});
    let same = user.command("workflow_update", &edit).await.unwrap();
    assert_eq!(same["revision"], 1);
    assert_eq!(same["hash"], original["hash"]);
    let template = &mut doc["graph"][2]["mapConfig"]["prompt"]["template"];
    *template = json!(
        template
            .as_str()
            .unwrap()
            .replace("analyze.risk", "analyze.area")
    );
    edit["definition"] = doc.clone();
    edit["requestId"] = json!("edit");
    let saved = user.command("workflow_update", &edit).await.unwrap();
    assert_eq!(saved["revision"], 2);
    let mut scope = user
        .host
        .authorize(&user.origin, "workflow_get")
        .await
        .unwrap();
    let workflow_id = head["workflowId"].as_str().unwrap();
    let snapshot = workflow_snapshot(&store, &scope, workflow_id, 1)
        .await
        .unwrap();
    assert_eq!((snapshot.revision, snapshot.head_revision), (1, 2));
    assert_eq!(snapshot.definition, original["definition"]);
    assert_eq!(json!(snapshot.connections), original["connections"]);
    assert!(
        workflow_snapshot(&store, &scope, workflow_id, 3)
            .await
            .is_err()
    );
    scope.owner = "other".into();
    assert!(
        workflow_snapshot(&store, &scope, workflow_id, 1)
            .await
            .is_err()
    );
    assert_eq!(user.command("workflow_update", &edit).await.unwrap(), saved);
    edit["requestId"] = json!("stale");
    assert_eq!(
        agent
            .command("workflow_update", &edit)
            .await
            .unwrap_err()
            .to_string(),
        "revision_conflict"
    );
    let updated = agent.command("workflow_get", &get).await.unwrap();
    assert_eq!(updated["definition"], doc);
    assert_ne!(updated["hash"], original["hash"]);
    assert_eq!(
        connection(&updated, "handoff", "prompt")["sources"][0]["path"],
        "area"
    );
    assert_eq!(
        connection(&updated, "report", "risk")["sources"][0]["path"],
        "risk"
    );
    let old = user
        .command(
            "workflow_get",
            &json!({"workflowId":head["workflowId"],"revision":1}),
        )
        .await
        .unwrap();
    assert_eq!(old["headRevision"], 2);
    assert_eq!(old["definition"], review());
    assert_eq!(old["hash"], original["hash"]);

    let limited = client(
        &store,
        Fake {
            hide_analyst: true,
            ..Default::default()
        },
    );
    let saved = limited.command("workflow_get", &get).await.unwrap();
    assert_eq!(saved["definition"], doc);
    assert_eq!(saved["issues"][0]["code"], "missing-reference");
    assert_eq!(saved["issues"][0]["stepId"], "analyze");
    assert!(
        !saved["availableActions"]
            .as_array()
            .unwrap()
            .contains(&json!("run"))
    );
    let run = json!({"requestId":"run","workflowId":head["workflowId"],"revision":1,"inputData":{"brief":"abc"}});
    assert!(limited.command("workflow_run", &run).await.is_err());
    let history = user.command("workflow_list", &get).await.unwrap();
    assert_eq!(history["items"], json!([]));
}

#[pioneer_postgres_test::postgres_test]
async fn diagnostics_follow_the_draft_and_do_not_publish_it() {
    let store = fixture_store().await;
    let user = client(&store, Fake::default());
    let mut args = json!({"formatVersion":1,"definition":review()});
    args["definition"]["graph"][2]["mapConfig"]["prompt"]["template"] =
        json!("private text ${stepResults.analyze.unknown}");
    let invalid = user.command("workflow_validate", &args).await.unwrap();
    assert_eq!(invalid["valid"], false);
    let issue = &invalid["issues"][0];
    assert_eq!(issue["path"], "graph.2.mapConfig.prompt");
    assert_eq!(issue["stepId"], "handoff");
    assert_eq!(issue["reference"], "stepResults.analyze.unknown");
    assert_eq!(issue["code"], "invalid-map-reference");
    assert!(!invalid.to_string().contains("private text"));
    let mut create = args.clone();
    create["requestId"] = json!("invalid");
    let err = user.command("workflow_create", &create).await.unwrap_err();
    assert_eq!(
        serde_json::to_value(err.downcast_ref::<Issue>().unwrap()).unwrap(),
        *issue
    );
    args["definition"] = review();
    args["definition"]["graph"][2]["id"] = json!("analyze");
    let duplicate = user.command("workflow_validate", &args).await.unwrap();
    assert_ne!(duplicate["draftHash"], invalid["draftHash"]);
    assert_eq!(duplicate["issues"][0]["code"], "duplicate-step-id");
    assert_eq!(duplicate["issues"][0]["path"], "graph.2.id");
    assert!(duplicate["issues"][0].get("stepId").is_none());
    assert!(store.workflow_frontier().await.unwrap().is_none());
    assert_eq!(
        user.command("workflow_list", &json!({})).await.unwrap()["items"],
        json!([])
    );
}

#[pioneer_postgres_test::postgres_test]
async fn unsupported_head_can_be_read_but_never_replaced_by_an_older_client() {
    let store = fixture_store().await;
    let user = client(&store, Fake::default());
    let scope = user
        .host
        .authorize(&user.origin, "workflow_get")
        .await
        .unwrap();
    let id = "wf_future";
    let raw = json!({"id":"review-change","graph":[{"type":"future","id":"opaque","config":{"flag":false}}]});
    let document = raw.to_string();
    let digest = hash(&[&document]);
    let head = Head {
        origin: user.origin.clone(),
        key: "review-change".into(),
        title: "future".into(),
        archived: false,
        agents: 0,
        digest: digest.clone(),
    };
    let h = record(
        &scope,
        "workflow",
        id,
        id,
        1,
        serde_json::to_string(&head).unwrap(),
        false,
    );
    let revision = json!({"formatVersion":2,"compiler":"unsupported","author":"owner","digest":digest,"createdAt":0,"document":document});
    let v = record(
        &scope,
        "revision",
        &revision_key(id, 1),
        id,
        1,
        revision.to_string(),
        false,
    );
    assert!(
        store
            .workflow_commit(&scope, None, vec![(h, None), (v, None)])
            .await
            .unwrap()
    );
    let get = json!({"workflowId":id});
    let saved = user.command("workflow_get", &get).await.unwrap();
    assert_eq!(saved["definition"], raw);
    assert_eq!(saved["readOnly"], true);
    assert_eq!(saved["formatVersion"], 2);
    assert_eq!(saved["availableActions"], json!(["get"]));
    assert_eq!(saved["issues"][0]["code"], "unsupported_feature");
    let update = json!({"workflowId":id,"expectedRevision":1,"formatVersion":1,"definition":review(),"requestId":"edit"});
    let start =
        json!({"workflowId":id,"revision":1,"inputData":{"brief":"abc"},"requestId":"start"});
    for (op, args) in [("workflow_update", update), ("workflow_run", start)] {
        let err = user.command(op, &args).await.unwrap_err();
        assert_eq!(
            err.downcast_ref::<Issue>().unwrap().code,
            "unsupported_feature"
        );
    }
    assert_eq!(user.command("workflow_get", &get).await.unwrap(), saved);
    assert_eq!(
        user.command("workflow_list", &get).await.unwrap()["items"],
        json!([])
    );
}

#[pioneer_postgres_test::postgres_test]
async fn a_truncated_event_window_preserves_step_outcomes_and_marks_the_gap() {
    let store = fixture_store().await;
    let user = client(&store, Fake::default());
    let scope = user
        .host
        .authorize(&user.origin, "workflow_run_get")
        .await
        .unwrap();
    let mut run = Plan::parse(review())
        .unwrap()
        .prepare(
            &*user.host,
            &user.origin,
            1,
            "review".into(),
            json!({"brief":"private"}),
            &mut vec![],
        )
        .await
        .unwrap();
    run.start_step("prepare");
    run.checkpoint(json!({"prompt":"private"}));
    let first = run.event(1);
    run.events.push(first);
    for seq in 2..=130 {
        run.control(
            if seq % 2 == 0 {
                "workflow_run_pause"
            } else {
                "workflow_run_resume"
            },
            None,
        )
        .unwrap();
        let event = run.event(seq);
        run.events.push(event);
    }
    run.control("workflow_run_cancel", Some("private".into()))
        .unwrap();
    run.events.drain(..3); // Simulate an older snapshot missing its prefix.
    let (row, event) = run
        .snapshot(&scope, "run_history", "wf_history", 131)
        .unwrap();
    assert!(
        store
            .workflow_commit(&scope, None, vec![(row, None), (event, None)])
            .await
            .unwrap()
    );
    let mut get = json!({"runId":"run_history","view":"events","afterSequence":0});
    let page = user.command("workflow_run_get", &get).await.unwrap();
    assert_eq!(page["oldestSequence"], 4);
    assert_eq!(page["historyTruncated"], true);
    let reset = user
        .command(
            "workflow_run_wait",
            &json!({"runId":"run_history","mode":"events","afterSequence":0,"pageSize":4}),
        )
        .await
        .unwrap();
    assert_eq!(reset["resetRequired"], true);
    assert_eq!(reset["throughSequence"], 131);
    assert_eq!(reset["events"], json!([]));
    assert_eq!(page["sequence"], 131);
    assert_eq!(page["events"][0]["sequence"], 4);
    assert!(page["nextCursor"].is_null());
    assert_eq!(
        page["events"].as_array().unwrap().last().unwrap()["sequence"],
        131
    );
    assert!(!page.to_string().contains("private"));
    get["cursor"] = json!("35");
    let next = user.command("workflow_run_get", &get).await.unwrap();
    assert_eq!(next["historyTruncated"], false);
    assert_eq!(next["events"][0]["sequence"], 36);
    let details = user
        .command(
            "workflow_run_get",
            &json!({"runId":"run_history","view":"steps"}),
        )
        .await
        .unwrap();
    assert_eq!(details["sequence"], page["sequence"]);
    assert_eq!(details["status"], "cancelled");
    assert!(details["stepId"].is_null());
    assert_eq!(details["stopReason"], "cancelled_by_request");
    assert_eq!(details["steps"][0]["status"], "succeeded");
    assert_eq!(details["steps"][0]["checkpoint"], 1);
    assert!(details["steps"][0]["startedAt"].is_number());
    assert!(details["steps"][0]["finishedAt"].is_number());
    assert_eq!(details["steps"][1]["status"], "not_started");
    let mut legacy = serde_json::to_value(&run).unwrap();
    legacy.as_object_mut().unwrap().remove("executions");
    let old: Run = serde_json::from_value(legacy).unwrap();
    let (steps, _) = old
        .step_page(&*user.host, &user.origin, 0, usize::MAX)
        .await;
    assert_eq!(steps[0]["status"], "succeeded");
    assert!(steps[0]["startedAt"].is_null());
    assert!(steps[0]["finishedAt"].is_null());
    assert_eq!(steps[1]["status"], "not_started");
}

fn branches() -> Value {
    parse_json(include_bytes!("../examples/branches.json")).unwrap()
}

#[tokio::test]
async fn step_page_is_send_and_preserves_branch_order_across_a_local_mapping() {
    fn require_send<T: Send>(value: T) -> T {
        value
    }

    let host = Fake::default();
    let reader = origin();
    let run = Plan::parse(branches())
        .unwrap()
        .prepare(
            &host,
            &reader,
            1,
            "review".into(),
            json!({"issues":[{"title":"one"}]}),
            &mut vec![],
        )
        .await
        .unwrap();
    let (first, more) = require_send(run.step_page(&host, &reader, 0, 2)).await;
    assert!(more);
    assert_eq!(first[0]["id"], "review");
    assert_eq!(first[1]["id"], "first issue");
    assert_eq!(first[1]["branchId"], "risk");
    let (rest, more) = run.step_page(&host, &reader, first.len(), 3).await;
    assert!(!more);
    assert_eq!(rest[0]["id"], "risk");
    assert_eq!(rest[0]["blockId"], "review");
    assert_eq!(rest[1]["id"], "overview");
    assert_eq!(rest[2]["id"], "report");
    assert_eq!(rest[2]["beforeCheckpointId"], 1);
}

#[test]
fn parallel_symbols_are_published_at_join_and_local_inputs_are_isolated() {
    for (bytes, count) in [
        (include_bytes!("../examples/theme.json").as_slice(), 3),
        (include_bytes!("../examples/product.json").as_slice(), 8),
        (include_bytes!("../examples/branches.json").as_slice(), 2),
    ] {
        let doc = parse_json(bytes).unwrap();
        let plan = Plan::parse(doc.clone()).unwrap();
        assert_eq!(plan.agent_count(), count);
        assert_eq!(serde_json::to_value(&plan.doc).unwrap(), doc);
    }
    let mut doc = branches();
    let block = &mut doc["graph"][0]["steps"];
    block[1]["inputMapping"] =
        json!({"type":"mapping","id":"leak","source":{"step":"risk","path":""}});
    assert!(
        Plan::parse(doc)
            .unwrap_err()
            .to_string()
            .contains("invalid-map-reference")
    );
    let mut doc = branches();
    doc["graph"][0]["steps"][1]["id"] = json!("first issue");
    assert!(
        Plan::parse(doc)
            .unwrap_err()
            .to_string()
            .contains("duplicate-step-id")
    );
    let mut doc = branches();
    doc["graph"][0]["steps"][0]["inputSchema"] = json!({"type":"array"});
    assert!(
        Plan::parse(doc)
            .unwrap_err()
            .to_string()
            .contains("incompatible-schema")
    );
}

#[test]
fn mapping_preserves_json_types_and_arbitrary_keys() {
    let data = json!({"x.y":{"": [null,9007199254740993_u64]}, "schemaValid":false,"fallbackUsed":true,"artifacts":[]});
    let doc = json!({"id":"данные / без модели","inputSchema":true,"outputSchema":true,
    "graph":[{"id":"выбор","type":"mapping","mapConfig":{
        "число":{"initData":true,"path":["x.y","",1]},
        "nullable":{"inputData":true,"path":"/x.y//0"},
        "всё":{"inputData":true,"path":""},
        "literal":{"value":null}
    }}]});
    let plan = Plan::parse(doc).unwrap();
    let Op::Map(map) = &plan.steps[0].op else {
        panic!()
    };
    let out = graph::mapping(map, &data, &[]).unwrap();
    assert_eq!(
        out,
        json!({"число":9007199254740993_u64,"nullable":null,"всё":data,"literal":null})
    );
    assert!(plan.check_input(&json!({})).is_err());
    let args = json!({"workflowId":"w","revision":1,"inputData":null,"requestId":"r"});
    assert!(contract::validate("workflow_run", &args).is_ok());
    assert!(
        contract::validate(
            "workflow_run",
            &json!({"workflowId":"w","revision":1,"requestId":"r"})
        )
        .is_err()
    );
}

async fn setup_run(
    doc: Value,
    input: Value,
    pending: &[&str],
) -> (WorkflowService, Arc<Fake>, String) {
    let store = fixture_store().await;
    let host = Arc::new(Fake::default());
    host.pending
        .lock()
        .unwrap()
        .extend(pending.iter().map(|s| s.to_string()));
    let h = WorkflowService {
        store,
        host: host.clone(),
        allowed: commands(),
        origin: origin(),
    };
    let result=h.command("workflow_create",&json!({"definition":doc,"formatVersion":1,"requestId":"create","start":{"inputData":input}})).await.unwrap();
    (h, host, result["runId"].as_str().unwrap().to_owned())
}

// Recreate the dispatcher on each transition and stop on a real park.
async fn drive_until_parked(h: &WorkflowService, id: &str) -> Value {
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    loop {
        let row = service::load(&h.store, &scope, id, "run").await.unwrap();
        let version = row.version;
        Worker::new(&h.store, h.host.clone())
            .process(row)
            .await
            .unwrap();
        let view = h
            .command("workflow_run_get", &json!({"runId":id,"view":"steps"}))
            .await
            .unwrap();
        if view["sequence"] == version {
            return view;
        }
    }
}

#[pioneer_postgres_test::postgres_test]
async fn reverse_completion_persists_each_branch_and_joins_once() {
    let input = json!({"issues":[{"title":"one","label":null},{"title":"two"}]});
    let (h, host, id) = setup_run(branches(), input.clone(), &["risk", "overview"]).await;
    let active = drive_until_parked(&h, &id).await;
    assert_eq!(active["activeStepIds"], json!(["risk", "overview"]));
    assert_eq!(active["parallel"]["total"], 2);
    assert_eq!(active["steps"][1]["blockId"], "review");
    assert_eq!(active["steps"][1]["stepPath"], "first issue");
    let prompts = host.prompts.lock().unwrap().clone();
    assert_eq!(
        serde_json::from_str::<Value>(&prompts[0]).unwrap(),
        input["issues"][0]
    );
    assert_eq!(serde_json::from_str::<Value>(&prompts[1]).unwrap(), input);
    host.pending.lock().unwrap().remove("overview");
    let middle = drive_until_parked(&h, &id).await;
    assert_eq!(middle["parallel"]["completed"], 1);
    assert_eq!(middle["activeStepIds"], json!(["risk"]));
    let part = h
        .command(
            "workflow_run_result",
            &json!({"runId":id,"stepPath":"overview"}),
        )
        .await
        .unwrap();
    assert_eq!(part["result"], json!({"text":"test reload"}));
    host.replies
        .lock()
        .unwrap()
        .insert("risk".into(), Value::Null);
    host.pending.lock().unwrap().clear();
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let stale = service::load(&h.store, &scope, &id, "run").await.unwrap();
    let done = drive_until_parked(&h, &id).await;
    Worker::new(&h.store, host.clone())
        .process(stale)
        .await
        .unwrap();
    let report = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(done["sequence"], report["sequence"]);
    let restricted = client(
        &h.store,
        Fake {
            hidden_task: Some("risk".into()),
            ..Default::default()
        },
    );
    assert!(
        restricted
            .command("workflow_run_result", &json!({"runId":id}))
            .await
            .is_err()
    );
    assert!(
        restricted
            .command(
                "workflow_run_result",
                &json!({"runId":id,"stepPath":"risk"})
            )
            .await
            .is_err()
    );
    let visible = restricted
        .command(
            "workflow_run_result",
            &json!({"runId":id,"stepPath":"overview"}),
        )
        .await
        .unwrap();
    assert_eq!(visible["result"], part["result"]);
    assert_eq!(
        report["result"],
        json!({"risk":null,"summary":"test reload"})
    );
    assert_eq!(host.prompts.lock().unwrap().len(), 2);
    assert_eq!(host.cards.lock().unwrap().len(), 2);
}

#[pioneer_postgres_test::postgres_test]
async fn failure_drains_accepted_siblings_without_publishing_a_join() {
    let (h, host, id) = setup_run(
        branches(),
        json!({"issues":[{"title":"test"}]}),
        &["risk", "overview"],
    )
    .await;
    drive_until_parked(&h, &id).await;
    host.pending.lock().unwrap().remove("risk");
    let failed = drive_until_parked(&h, &id).await;
    assert_eq!(failed["errorStepPath"], "risk");
    assert_eq!(failed["status"], "running");
    assert_eq!(failed["error"], "output_schema_failed");
    host.pending.lock().unwrap().clear();
    let done = drive_until_parked(&h, &id).await;
    assert_eq!(done["status"], "failed");
    assert_eq!(done["steps"][0]["status"], "failed");
    assert_eq!(done["steps"][4]["status"], "not_started");
    let output = h
        .command(
            "workflow_run_result",
            &json!({"runId":id,"stepPath":"overview"}),
        )
        .await
        .unwrap();
    assert_eq!(output["result"]["text"], "test reload");
    assert!(
        h.command(
            "workflow_run_result",
            &json!({"runId":id,"stepPath":"review"})
        )
        .await
        .unwrap()
        .get("result")
        .is_none()
    );
}

#[pioneer_postgres_test::postgres_test]
async fn pause_then_resume_skips_done_work_and_cancel_covers_all_active_tasks() {
    let (h, host, id) = setup_run(
        branches(),
        json!({"issues":[{"title":"test"}]}),
        &["risk", "overview"],
    )
    .await;
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let worker = Worker::new(&h.store, host.clone());
    for _ in 0..2 {
        worker
            .process(service::load(&h.store, &scope, &id, "run").await.unwrap())
            .await
            .unwrap();
    }
    let pause = h
        .command(
            "workflow_run_pause",
            &json!({"runId":id,"requestId":"pause"}),
        )
        .await
        .unwrap();
    assert_eq!(pause["status"], "pausing");
    host.replies
        .lock()
        .unwrap()
        .insert("risk".into(), json!("risk"));
    host.pending.lock().unwrap().remove("risk");
    assert_eq!(drive_until_parked(&h, &id).await["status"], "paused");
    assert_eq!(host.prompts.lock().unwrap().len(), 1);
    h.command(
        "workflow_run_resume",
        &json!({"runId":id,"requestId":"resume"}),
    )
    .await
    .unwrap();
    assert_eq!(
        drive_until_parked(&h, &id).await["activeStepIds"],
        json!(["overview"])
    );
    assert_eq!(host.prompts.lock().unwrap().len(), 2);
    let next=h.command("workflow_run",&json!({"workflowId":pause["workflowId"],"revision":1,"inputData":{"issues":[{"title":"next"}]},"requestId":"again"})).await.unwrap();
    let next_id = next["runId"].as_str().unwrap();
    host.pending.lock().unwrap().insert("risk".into());
    drive_until_parked(&h, next_id).await;
    let reason = "cancel ".repeat(600);
    h.command(
        "workflow_run_cancel",
        &json!({"runId":next_id,"requestId":"cancel","reason":reason}),
    )
    .await
    .unwrap();
    let pending = drive_until_parked(&h, next_id).await;
    assert_eq!(pending["cancelReason"], reason);
    assert_eq!(pending["status"], "cancelling");
    assert_eq!(*host.cancelled.lock().unwrap(), ["risk", "overview"]);
    host.pending.lock().unwrap().clear();
    assert_eq!(drive_until_parked(&h, next_id).await["status"], "cancelled");
    assert_eq!(drive_until_parked(&h, &id).await["status"], "succeeded");
}

#[pioneer_postgres_test::postgres_test]
async fn two_blocks_keep_both_checkpoints_and_launch_each_agent_once() {
    let doc = parse_json(include_bytes!("../examples/product.json")).unwrap();
    let (h, host, id) = setup_run(
        doc,
        json!({"idea":"shared list"}),
        &["technical", "delivery"],
    )
    .await;
    for (agent, key) in [
        ("business", "market"),
        ("technical", "implementation"),
        ("ux", "experience"),
        ("demand", "value"),
        ("delivery", "feasibility"),
    ] {
        host.replies
            .lock()
            .unwrap()
            .insert(agent.to_owned(), json!({(key):agent}));
    }
    let first = drive_until_parked(&h, &id).await;
    assert_eq!(first["parallel"]["id"], "options");
    assert_eq!(first["parallel"]["completed"], 2);
    assert_eq!(host.prompts.lock().unwrap().len(), 4);
    host.pending.lock().unwrap().remove("technical");
    let second = drive_until_parked(&h, &id).await;
    assert_eq!(second["parallel"]["id"], "checks");
    assert_eq!(second["completed"], 6);
    let previous = h
        .command(
            "workflow_run_result",
            &json!({"runId":id,"stepPath":"technical"}),
        )
        .await
        .unwrap();
    assert_eq!(previous["result"]["implementation"], "technical");
    host.pending.lock().unwrap().clear();
    let args = json!({"runId":id});
    let (wait, done) = tokio::join!(
        h.command("workflow_run_wait", &args),
        drive_until_parked(&h, &id)
    );
    assert_eq!(wait.unwrap()["status"], "succeeded");
    assert_eq!(done["completed"], 8);
    assert_eq!(host.prompts.lock().unwrap().len(), 8);
    assert_eq!(host.cards.lock().unwrap().len(), 2);
}

#[pioneer_postgres_test::postgres_test]
async fn mapping_only_round_trip_and_history_have_no_workflow_page_boundary() {
    let key = "длинное имя.".repeat(50);
    let data = json!([null, {}, false, 9007199254740993_u64, "X".repeat(70000)]);
    let graph=(0..132).map(|i|json!({"type":"mapping","id":format!("{key}{i}"),"source":{"inputData":true,"path":""}})).collect::<Vec<_>>();
    let doc = json!({"id":key,"description":"a".repeat(270000),"inputSchema":true,"outputSchema":true,"graph":graph});
    let store = fixture_store().await;
    let h = client(
        &store,
        Fake {
            artifact: Some(serde_json::to_vec(&doc).unwrap()),
            ..Default::default()
        },
    );
    let inline = h
        .command(
            "workflow_validate",
            &json!({"formatVersion":1,"definition":doc}),
        )
        .await
        .unwrap();
    let artifact = h
        .command(
            "workflow_validate",
            &json!({"formatVersion":1,"definitionRef":{"artifactId":"a","versionId":"v"}}),
        )
        .await
        .unwrap();
    assert_eq!(inline["valid"], true);
    assert_eq!(inline["plan"], artifact["plan"]);
    assert_eq!(inline["plan"]["agents"], 0);
    // Keep the long history fixture small enough to isolate event persistence.
    let mut short = doc;
    short["description"] = json!("identity");
    let (h, host, id) = setup_run(short, Value::Null, &[]).await;
    let done = drive_until_parked(&h, &id).await;
    assert_eq!(done["completed"], 132);
    assert_eq!(done["total"], 132);
    assert!(host.prompts.lock().unwrap().is_empty());
    let history = h
        .command("workflow_run_get", &json!({"runId":id,"view":"events"}))
        .await
        .unwrap();
    assert_eq!(history["events"].as_array().unwrap().len(), 133);
    assert_eq!(history["events"][0]["sequence"], 1);
    assert_eq!(history["events"][132]["sequence"], 133);
    let after = h
        .command(
            "workflow_run_get",
            &json!({"runId":id,"view":"events","afterSequence":131}),
        )
        .await
        .unwrap();
    assert_eq!(after["events"].as_array().unwrap().len(), 2);
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(result.get("result"), Some(&Value::Null));
    let identity = json!({"id":"identity","inputSchema":true,"outputSchema":true,"graph":[{"id":"copy","type":"mapping","source":{"inputData":true,"path":""}}]});
    let (h, _, id) = setup_run(identity, data.clone(), &[]).await;
    drive_until_parked(&h, &id).await;
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(result["result"], data);
    assert!(result.get("jsonChunk").is_none());
}

#[pioneer_postgres_test::postgres_test]
async fn arbitrary_specializations_and_task_metadata_keys_remain_user_data() {
    let value = json!({"schemaValid":false,"fallbackUsed":true,"artifacts":[1,null]});
    let steps=(0..18).map(|i|json!({"id":format!("step {i}"),"type":"agent","agentId":"设计师".repeat(300),"outputSchema":true})).collect::<Vec<_>>();
    let doc = json!({"id":"many","inputSchema":true,"outputSchema":true,"graph":[{"type":"parallel","id":"batch","steps":steps}]});
    let (h, host, id) = setup_run(doc, json!({"prompt":"describe"}), &[]).await;
    host.replies
        .lock()
        .unwrap()
        .insert("step 1".into(), value.clone());
    let done = drive_until_parked(&h, &id).await;
    assert_eq!(done["completed"], 18);
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(result["result"]["step 1"], value);
}

#[pioneer_postgres_test::postgres_test]
async fn prior_sequential_run_resumes_an_existing_unwrapped_task() {
    let store = fixture_store().await;
    let host = Arc::new(Fake {
        legacy: true,
        ..Default::default()
    });
    let h = WorkflowService {
        store: store.clone(),
        host: host.clone(),
        origin: origin(),
        allowed: commands(),
    };
    let head = h
        .command(
            "workflow_create",
            &json!({"formatVersion":1,"requestId":"save","definition":review()}),
        )
        .await
        .unwrap();
    let scope = host.authorize(&origin(), "workflow_run_get").await.unwrap();
    let old = json!({
        "origin":origin(),"revision":1,"title":"review","status":"running","input":{"brief":"change"},
        "ids":["prepare","analyze","handoff","check","report"],
        "launches":[{"step":"analyze","ticket":"analyze","nonce":"a"},{"step":"check","ticket":"check","nonce":"b"}],
        "outputs":[{"prompt":"original"}],"bindings":{"analyze":{"task":"analyze","run":"first"}},
        "dispatching":false,"cancel_sent":false,"error":null,"reason":null,"events":[{"sequence":1,"status":"running"}]
    });
    let row = record(
        &scope,
        "run",
        "run_old",
        head["workflowId"].as_str().unwrap(),
        1,
        old.to_string(),
        true,
    );
    assert!(
        store
            .workflow_commit(&scope, None, vec![(row, None)])
            .await
            .unwrap()
    );
    let done = drive_until_parked(&h, "run_old").await;
    assert_eq!(done["status"], "succeeded");
    assert_eq!(host.prompts.lock().unwrap().len(), 1);
    let output = h
        .command("workflow_run_result", &json!({"runId":"run_old"}))
        .await
        .unwrap();
    assert_eq!(
        output["result"],
        json!({"risk":"cache","test":"test reload"})
    );
}

#[pioneer_postgres_test::postgres_test]
async fn list_and_revision_history_cross_internal_batch_boundaries() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let mut doc = json!({"id":"identity","inputSchema":true,"outputSchema":true,"graph":[{"id":"pass","type":"mapping","source":{"inputData":true,"path":""}}]});
    let mut head = Value::Null;
    for i in 0..15 {
        doc["id"] = json!(format!("identity {i}"));
        head = h
            .command(
                "workflow_create",
                &json!({"formatVersion":1,"definition":doc,"requestId":format!("save{i}")}),
            )
            .await
            .unwrap();
    }
    let all = h.command("workflow_list", &json!({})).await.unwrap();
    assert_eq!(all["items"].as_array().unwrap().len(), 15);
    let resumed = h
        .command(
            "workflow_list",
            &json!({"cursor":all["items"][11]["workflowId"]}),
        )
        .await
        .unwrap();
    assert_eq!(resumed["items"].as_array().unwrap().len(), 3);
    for i in 1..=22 {
        doc["description"] = json!(format!("edit {i}"));
        h.command("workflow_update",&json!({"workflowId":head["workflowId"],"expectedRevision":i,"definition":doc,"formatVersion":1,"requestId":format!("edit{i}")})).await.unwrap();
    }
    let history = h
        .command(
            "workflow_get",
            &json!({"workflowId":head["workflowId"],"view":"history"}),
        )
        .await
        .unwrap();
    assert_eq!(history["revisions"].as_array().unwrap().len(), 23);
    assert_eq!(history["revisions"][22], 1);
}

#[test]
fn conditional_selects_all_matches_before_starting_siblings() {
    let doc = parse_json(include_bytes!("../examples/manifest.json")).unwrap();
    let plan = Plan::compile(doc.clone(), vec![]).unwrap();
    assert_eq!(plan.agent_count(), 0);
    assert!(
        plan.leaves()
            .any(|s| matches!(&s.op, Op::Code { language, .. } if language == "node"))
    );
    assert!(
        plan.check_input(&json!({"document":{},"schema":{}}))
            .is_ok()
    );
    assert!(plan.check_input(&json!({"schema":{}})).is_err());
    for (ok, paths, skipped) in [
        (true, json!([]), vec!["problems"]),
        (false, json!([]), vec!["accepted", "problems"]),
        (true, json!(["/name"]), vec![]),
        (false, json!(["/name"]), vec!["accepted"]),
    ] {
        let outputs = [json!({}), json!({"ok":ok,"paths":paths})];
        assert_eq!(
            plan.skipped(&plan.steps[2], &Value::Null, &outputs),
            skipped
                .into_iter()
                .map(String::from)
                .collect::<BTreeSet<_>>()
        );
    }
    let mut invalid = doc.clone();
    invalid["graph"][2]["predicates"][0]["value"]["path"] = json!("stepResults.problems");
    assert_eq!(
        Issue::from_error(&Plan::compile(invalid, vec![]).unwrap_err()).code,
        "invalid-predicate"
    );
    let mut bad = doc;
    bad["graph"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"mapping","id":"last","source":{"step":"accepted","path":""}}));
    assert_eq!(
        Issue::from_error(&Plan::compile(bad, vec![]).unwrap_err()).code,
        "optional-branch"
    );
}

#[test]
fn bundled_scripts_are_valid_graphs_without_inherited_agent_tasks() {
    for (bytes, agents) in [
        (
            include_bytes!("../examples/group-issues.json").as_slice(),
            0,
        ),
        (include_bytes!("../examples/github.json").as_slice(), 2),
        (include_bytes!("../examples/recheck.json").as_slice(), 0),
        (include_bytes!("../examples/timers.json").as_slice(), 0),
    ] {
        let doc = parse_json(bytes).unwrap();
        let plan = Plan::compile(doc, vec![]).unwrap();
        assert_eq!(plan.agent_count(), agents);
    }
}

#[test]
fn predicate_paths_distinguish_null_missing_and_empty_arrays() {
    let initial = json!({"value":null,"empty":[],"count":0,"flag":false});
    let null = Value::Null;
    let ctx = predicate::Context {
        extra: None,
        initial: &initial,
        current: &initial,
        results: BTreeMap::from([("done", &null)]),
    };
    for p in [
        json!({"op":"exists","path":"inputData.value"}),
        json!({"op":"notExists","path":"stepResults.done"}),
        json!({"op":"truthy","value":{"path":"initData.empty"}}),
        json!({"op":"falsy","value":{"path":"inputData.flag"}}),
        json!({"op":"notIn","value":{"path":"inputData.unknown"},"set":[false]}),
        json!({"op":"in","value":{"path":"inputData.count"},"set":[0]}),
        json!({"op":"not","arg":{"op":"ne","left":{"path":"inputData.unknown"},"right":{"literal":0}}}),
        json!({"op":"and","args":[{"op":"lte","left":{"literal":0},"right":{"literal":0}},{"op":"gte","left":{"literal":2},"right":{"literal":1}}]}),
        json!({"op":"or","args":[{"op":"lt","left":{"literal":2},"right":{"literal":1}},{"op":"eq","left":{"literal":1},"right":{"literal":1.0}}]}),
    ] {
        assert!(predicate::valid(&p, &|id| id == "done"));
        assert!(ctx.matches(&p), "{p}");
    }
}

#[pioneer_postgres_test::postgres_test]
async fn unavailable_sandbox_rejects_code_before_publication_and_run() {
    let store = fixture_store().await;
    let unsupported = client(&store, Fake::default());
    let catalog = unsupported
        .command("workflow_catalog", &json!({"kind":"code"}))
        .await
        .unwrap();
    assert_eq!(catalog["code"]["available"], false);
    assert!(
        !catalog["steps"]
            .as_array()
            .unwrap()
            .contains(&json!("code"))
    );
    let definition = parse_json(include_bytes!("../examples/manifest.json")).unwrap();
    let mut args = json!({"formatVersion":1,"definition":definition});
    let invalid = unsupported
        .command("workflow_validate", &args)
        .await
        .unwrap();
    assert_eq!(invalid["issues"][0]["code"], "code-unavailable");
    args["requestId"] = json!("publish");
    let err = unsupported
        .command("workflow_create", &args)
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<Issue>().unwrap().code,
        "code-unavailable"
    );
    let supported = client(
        &store,
        Fake {
            code_enabled: true,
            ..Default::default()
        },
    );
    let head = supported.command("workflow_create", &args).await.unwrap();
    let run = json!({"requestId":"run","workflowId":head["workflowId"],"revision":1,"inputData":{"document":{},"schema":{}}});
    let err = unsupported.command("workflow_run", &run).await.unwrap_err();
    assert_eq!(
        err.downcast_ref::<Issue>().unwrap().code,
        "code-unavailable"
    );
}

#[tokio::test]
async fn preflight_covers_both_languages_and_scopes_dynamic_secrets() {
    let host = Fake {
        code_enabled: true,
        ..Default::default()
    };
    for bytes in [
        include_bytes!("../examples/manifest.json").as_slice(),
        include_bytes!("../examples/group-issues.json").as_slice(),
        include_bytes!("../examples/github.json").as_slice(),
    ] {
        let doc = parse_json(bytes).unwrap();
        let plan = Plan::compile(doc, vec![]).unwrap();
        let report = plan.preflight(&host, &origin()).await.unwrap();
        if plan.doc.id.contains("github") {
            assert_eq!(report["secrets"]["missing"], json!(["GITHUB_TOKEN"]));
        }
    }
    let mut doc = parse_json(include_bytes!("../examples/manifest.json")).unwrap();
    doc["graph"][0]["source"] = json!("return secret_urls[input_data.key];");
    doc["graph"][0]["secrets"] = json!(["KEY"]);
    let plan = Plan::compile(doc, vec![]).unwrap();
    let report = plan.preflight(&host, &origin()).await.unwrap();
    assert_eq!(report["secrets"]["missing"], json!(["KEY"]));
    assert_eq!(report["secrets"]["dynamic"][0]["line"], 1);
}

#[derive(Default)]
struct TestSandbox {
    started: tokio::sync::Notify,
    cleaning: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[pioneer_postgres_test::postgres_test]
async fn cancellation_waits_for_sandbox_teardown() {
    let store = fixture_store().await;
    let sandbox = Arc::new(TestSandbox::default());
    let service = client(
        &store,
        Fake {
            code_enabled: true,
            sandbox: Some(sandbox.clone()),
            ..Default::default()
        },
    );
    let doc = json!({
        "id":"stop-code","inputSchema":{"type":"object"},"outputSchema":true,
        "graph":[{"type":"code","id":"long","language":"node",
            "inputSchema":{"type":"object"},"outputSchema":true,
            "source":"return await fetch(secret_urls.KEY);"}]
    });
    let head = service.command("workflow_create",&json!({
        "definition":doc,"formatVersion":1,"requestId":"publish","start":{"inputData":{"item":1}}
    })).await.unwrap();
    let run = head["runId"].as_str().unwrap();
    let scope = service
        .host
        .authorize(&service.origin, "workflow_run_get")
        .await
        .unwrap();
    let worker = Worker::new(&store, service.host.clone());
    let advance = || async {
        let row = service::load(&store, &scope, run, "run").await.unwrap();
        worker.process(row).await.unwrap();
        service
            .command("workflow_run_get", &json!({"runId":run}))
            .await
            .unwrap()
    };
    advance().await;
    sandbox.started.notified().await;
    service
        .command(
            "workflow_run_cancel",
            &json!({"runId":run,"requestId":"stop"}),
        )
        .await
        .unwrap();
    assert_eq!(advance().await["status"], "cancelling");
    sandbox.cleaning.notified().await;
    assert_eq!(advance().await["status"], "cancelling");
    sandbox.release.notify_one();
    tokio::task::yield_now().await;
    assert_eq!(advance().await["status"], "cancelled");
}

#[pioneer_postgres_test::postgres_test]
async fn one_card_survives_reopen_reverse_answers_and_retries() {
    let doc = parse_json(include_bytes!("../examples/input.json")).unwrap();
    let (h, _, id) = setup_run(doc, json!({}), &[]).await;
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let load_run = || async {
        let row = service::load(&h.store, &scope, &id, "run").await.unwrap();
        serde_json::from_str::<Run>(&row.body).unwrap()
    };
    let first = service::load(&h.store, &scope, &id, "run").await.unwrap();
    Worker::new(&h.store, h.host.clone())
        .process(first)
        .await
        .unwrap();
    let first_form = load_run().await.forms(2).pop().unwrap();
    assert_eq!(first_form.questions.len(), 1);
    let waiting = drive_until_parked(&h, &id).await;
    assert_eq!(waiting["status"], "suspended");
    assert_eq!(waiting["suspensions"].as_array().unwrap().len(), 3);
    let restored = load_run().await;
    let forms = restored.forms(5);
    assert_eq!(forms.len(), 1);
    let form = &forms[0];
    assert_eq!(form.request_id, first_form.request_id);
    assert_eq!(form.questions[0], first_form.questions[0]);
    assert_eq!(form.questions[1]["control"], "textarea");
    let theme = &form.questions[0]["id"];
    let notes = &form.questions[1]["id"];
    let title = &form.questions[2]["id"];
    let answer = json!({"suspensionId":notes,"decision":"answer","text":"One\nTwo"});
    for (thread, turn, request) in [
        ("another", "turn", form.request_id.as_str()),
        ("thread", "other", form.request_id.as_str()),
        ("thread", "turn", "another"),
    ] {
        assert!(
            respond_to_questionnaire(&h.store, &scope, &id, thread, turn, request, &answer)
                .await
                .is_err()
        );
    }
    let resume = |key: &str, suspension: &Value, data: Value| json!({"runId":id,"requestId":key,"suspensionId":suspension,"resumeData":data});
    assert!(
        h.command("workflow_run_resume", &resume("bad", theme, json!("light")))
            .await
            .is_err()
    );
    respond_to_questionnaire(
        &h.store,
        &scope,
        &id,
        "thread",
        "turn",
        &form.request_id,
        &answer,
    )
    .await
    .unwrap();
    assert!(
        respond_to_questionnaire(
            &h.store,
            &scope,
            &id,
            "thread",
            "turn",
            &form.request_id,
            &answer
        )
        .await
        .is_err()
    );
    let middle = drive_until_parked(&h, &id).await;
    assert_eq!(middle["status"], "suspended");
    assert_eq!(middle["suspensions"].as_array().unwrap().len(), 2);
    let remaining = load_run().await.forms(8).pop().unwrap();
    assert_eq!(remaining.request_id, first_form.request_id);
    assert_eq!(remaining.questions[0]["id"], *theme);
    assert_eq!(remaining.questions[1]["id"], *title);
    let cmd = resume("title", title, json!("Demo"));
    let receipt = h.command("workflow_run_resume", &cmd).await.unwrap();
    assert_eq!(
        h.command("workflow_run_resume", &cmd).await.unwrap(),
        receipt
    );
    assert!(
        h.command(
            "workflow_run_resume",
            &resume("duplicate", title, json!("Other"))
        )
        .await
        .is_err()
    );
    respond_to_questionnaire(
        &h.store,
        &scope,
        &id,
        "thread",
        "turn",
        &form.request_id,
        &json!({"suspensionId":theme,"decision":"choose","optionIndex":1}),
    )
    .await
    .unwrap();
    assert_eq!(drive_until_parked(&h, &id).await["status"], "succeeded");
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(
        result["result"],
        json!({"notes":"One\nTwo","theme":"system","title":"Demo"})
    );
}

async fn decline_first_question(h: &WorkflowService, scope: &Scope, id: &str) -> Questionnaire {
    let row = service::load(&h.store, scope, id, "run").await.unwrap();
    let saved: Run = serde_json::from_str(&row.body).unwrap();
    let form = saved.forms(row.version).pop().unwrap();
    respond_to_questionnaire(
        &h.store,
        scope,
        id,
        "thread",
        "turn",
        &form.request_id,
        &json!({"suspensionId":form.questions[0]["id"],"decision":"decline"}),
    )
    .await
    .unwrap();
    form
}

#[pioneer_postgres_test::postgres_test]
async fn declining_one_question_keeps_the_other_answerable_and_preserves_its_result() {
    let doc = json!({
        "id":"review", "inputSchema":{"type":"object"}, "outputSchema":true,
        "graph":[{"type":"parallel", "id":"brief", "steps":[
            {"type":"input","id":"left","question":"First?"},
            {"type":"input","id":"right","question":"Second?"}
        ]}]
    });
    let (h, host, id) = setup_run(doc, json!({}), &[]).await;
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let waiting = drive_until_parked(&h, &id).await;
    assert_eq!(waiting["status"], "suspended");
    let form = decline_first_question(&h, &scope, &id).await;

    let middle = drive_until_parked(&h, &id).await;
    assert_eq!(middle["status"], "suspended");
    assert!(middle["error"].is_null());
    assert_eq!(middle["suspensions"].as_array().unwrap().len(), 1);
    assert_eq!(middle["suspensions"][0]["stepPath"], "right");
    assert_eq!(middle["steps"][1]["status"], "declined");
    respond_to_questionnaire(
        &h.store,
        &scope,
        &id,
        "thread",
        "turn",
        &form.request_id,
        &json!({"suspensionId":form.questions[1]["id"],"decision":"answer","text":"ok"}),
    )
    .await
    .unwrap();

    let done = drive_until_parked(&h, &id).await;
    assert_eq!(done["status"], "declined");
    assert_eq!(done["stopReason"], "declined");
    assert_eq!(host.cards.lock().unwrap()[&id]["status"], "declined");
    assert_eq!(done["suspensions"], json!([]));
    assert!(done["error"].is_null());
    assert!(done["errorStepPath"].is_null());
    assert_eq!(done["steps"][0]["status"], "declined");
    assert_eq!(done["steps"][1]["resolution"], "declined");
    assert_eq!(done["steps"][2]["status"], "succeeded");
    let right = h
        .command(
            "workflow_run_result",
            &json!({"runId":id,"stepPath":"right"}),
        )
        .await
        .unwrap();
    assert_eq!(right["result"], "ok");
}

#[pioneer_postgres_test::postgres_test]
async fn a_decline_does_not_hide_a_failure_in_an_already_running_branch() {
    let doc = json!({
        "id":"review", "inputSchema":true, "outputSchema":true,
        "graph":[{"type":"parallel", "id":"brief", "steps":[
            {"type":"input","id":"notes","question":"Any notes?"},
            {"type":"agent","id":"risk","agentId":"Assess risk","outputSchema":{"type":"string"}}
        ]}]
    });
    let (h, host, id) = setup_run(doc, json!({}), &["risk"]).await;
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let waiting = drive_until_parked(&h, &id).await;
    assert_eq!(waiting["activeStepIds"], json!(["risk"]));
    decline_first_question(&h, &scope, &id).await;
    let draining = drive_until_parked(&h, &id).await;
    assert_eq!(draining["status"], "running");
    assert_eq!(draining["steps"][1]["status"], "declined");
    assert!(draining["error"].is_null());

    // The pending agent returns an object where the branch requires a string.
    host.pending.lock().unwrap().clear();
    let done = drive_until_parked(&h, &id).await;
    assert_eq!(done["status"], "failed");
    assert_eq!(done["errorStepPath"], "risk");
    assert_eq!(done["error"], "output_schema_failed");
    assert_eq!(done["steps"][1]["status"], "declined");
    assert!(done["steps"][1]["error"].is_null());
    assert_eq!(done["steps"][2]["status"], "failed");
}

#[pioneer_postgres_test::postgres_test]
async fn operator_resume_does_not_answer_or_replace_a_question() {
    let doc = json!({"id":"variant","inputSchema":true,"outputSchema":{"type":"object","properties":{"theme":{"type":"string","enum":["dark","system"]}},"required":["theme"]},"graph":[{"id":"pick","type":"tool","toolId":"choose-variant"}]});
    let (h, _, id) = setup_run(doc, json!({}), &[]).await;
    let waiting = drive_until_parked(&h, &id).await;
    let question = &waiting["suspensions"][0];
    h.command(
        "workflow_run_pause",
        &json!({"runId":id,"requestId":"hold"}),
    )
    .await
    .unwrap();
    h.command("workflow_run_resume", &json!({"runId":id,"requestId":"go"}))
        .await
        .unwrap();
    assert_eq!(
        drive_until_parked(&h, &id).await["suspensions"],
        waiting["suspensions"]
    );
    h.command(
        "workflow_run_pause",
        &json!({"runId":id,"requestId":"hold2"}),
    )
    .await
    .unwrap();
    let answered=h.command("workflow_run_resume",&json!({"runId":id,"requestId":"answer","suspensionId":question["suspensionId"],"resumeData":{"theme":"dark"}})).await.unwrap();
    assert_eq!(answered["status"], "paused");
    h.command(
        "workflow_run_resume",
        &json!({"runId":id,"requestId":"go2"}),
    )
    .await
    .unwrap();
    assert_eq!(drive_until_parked(&h, &id).await["status"], "succeeded");
}

#[tokio::test]
async fn approval_requires_a_matching_human_response_and_expires_independently() {
    use suspension::{Approval, Prompt, Reply};
    let plan = Plan::parse(parse_json(include_bytes!("../examples/input.json")).unwrap()).unwrap();
    let mut run = plan
        .prepare(
            &Fake::default(),
            &origin(),
            1,
            "Approval".into(),
            json!({}),
            &mut vec![],
        )
        .await
        .unwrap();
    for (step, expires_at) in [("theme", None), ("notes", Some(1)), ("title", None)] {
        run.suspend(
            step,
            Prompt::for_action(&Approval {
                question: "Apply?".into(),
                description: None,
                expires_at,
            }),
            Some(json!({"stepPath":step,"arguments":{"patch":"x"}})),
        );
    }
    let form = run.forms(1).pop().unwrap();
    let id = form.questions[0]["id"].as_str().unwrap();
    let hash = form.questions[0]["actionHash"].as_str().unwrap();
    assert!(run.answer(id, Reply::Data(json!(true)), None).is_err());
    assert!(
        run.answer(
            id,
            Reply::Message {
                version: None,
                action: Some("approve".into()),
                text: String::new(),
                attachments: vec![]
            },
            Some(&form.request_id)
        )
        .is_err()
    );
    assert!(run.answer(id, Reply::Approve(hash.into()), None).is_err());
    assert!(
        run.answer(id, Reply::Approve("stale".into()), Some(&form.request_id))
            .is_err()
    );
    assert!(
        run.answer(
            form.questions[1]["id"].as_str().unwrap(),
            Reply::Decline,
            Some(&form.request_id)
        )
        .is_err()
    );
    assert!(run.expire(2));
    run.answer(id, Reply::Approve(hash.into()), Some(&form.request_id))
        .unwrap();
    assert!(matches!(run.take_reply("theme"), Some(Reply::Approve(_))));
    assert!(run.take_reply("theme").is_none());
    assert!(run.waiting("title"));
    run.answer(
        form.questions[2]["id"].as_str().unwrap(),
        Reply::Decline,
        Some(&form.request_id),
    )
    .unwrap();
    assert!(matches!(run.take_reply("title"), Some(Reply::Decline)));
}

#[derive(Default)]
struct TestPatch {
    base: Mutex<u32>,
    writes: Mutex<Vec<String>>,
    committed: tokio::sync::Notify,
}

#[pioneer_postgres_test::postgres_test]
async fn patch_rechecks_the_base_and_recovers_a_lost_result_without_reapplying() {
    let store = fixture_store().await;
    let patch = Arc::new(TestPatch::default());
    let mut h = client(
        &store,
        Fake {
            patch: Some(patch.clone()),
            ..Default::default()
        },
    );
    h.origin = origin();
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let doc = json!({"id":"change","inputSchema":{"type":"object"},"outputSchema":true,
        "graph":[{"type":"tool","toolId":"apply_patch","id":"apply"}]});
    for decision in ["decline", "stale", "approve"] {
        let created=h.command("workflow_create",&json!({"requestId":decision,"definition":doc,"formatVersion":1,"start":{"inputData":{"patch":"change"}}})).await.unwrap();
        let run = created["runId"].as_str().unwrap();
        assert_eq!(drive_until_parked(&h, run).await["status"], "suspended");
        let row = service::load(&h.store, &scope, run, "run").await.unwrap();
        let saved: Run = serde_json::from_str(&row.body).unwrap();
        let form = saved.forms(row.version).pop().unwrap();
        let q = &form.questions[0];
        assert_eq!(q["kind"], "approval");
        assert!(h.command("workflow_run_resume",&json!({"requestId":format!("fake-{decision}"),"runId":run,"suspensionId":q["id"],"resumeData":true})).await.is_err());
        if decision == "stale" {
            *patch.base.lock().unwrap() += 1;
        }
        let answer = json!({"decision":if decision=="decline"{"decline"}else{"approve"},"suspensionId":q["id"],"actionHash":q["actionHash"]});
        respond_to_questionnaire(
            &h.store,
            &scope,
            run,
            "thread",
            "turn",
            &form.request_id,
            &answer,
        )
        .await
        .unwrap();
        assert!(
            respond_to_questionnaire(
                &h.store,
                &scope,
                run,
                "thread",
                "turn",
                &form.request_id,
                &answer
            )
            .await
            .is_err()
        );
        if decision == "approve" {
            let worker = Worker::new(&store, h.host.clone());
            worker
                .process(service::load(&h.store, &scope, run, "run").await.unwrap())
                .await
                .unwrap();
            patch.committed.notified().await;
            drop(worker);
            assert_eq!(drive_until_parked(&h, run).await["status"], "succeeded");
            assert_eq!(patch.writes.lock().unwrap().len(), 1);
            let mut args = json!({"sourceRunId":run,"targetPath":"apply","checkpointId":0,"revision":1,"preview":true});
            let preview = h.command("workflow_run_fork", &args).await.unwrap();
            assert_eq!(preview["approvals"], json!(["apply"]));
            args["overrides"] = json!({"resumeData": true});
            assert_eq!(
                h.command("workflow_run_fork", &args).await.unwrap()["valid"],
                false
            );
            args.as_object_mut().unwrap().remove("overrides");
            args["preview"] = json!(false);
            args["requestId"] = json!("new-patch");
            let fork = h.command("workflow_run_fork", &args).await.unwrap();
            let second = fork["runId"].as_str().unwrap();
            assert_eq!(drive_until_parked(&h, second).await["status"], "suspended");
            let saved = service::load(&h.store, &scope, second, "run")
                .await
                .unwrap();
            let run: Run = serde_json::from_str(&saved.body).unwrap();
            let next = run.forms(saved.version).pop().unwrap();
            assert_ne!(next.request_id, form.request_id);
            assert_ne!(next.questions[0]["id"], q["id"]);
            assert_eq!(patch.writes.lock().unwrap().len(), 1);
        } else {
            let view = drive_until_parked(&h, run).await;
            if decision == "stale" {
                assert_eq!(view["status"], "failed");
                assert_eq!(view["error"], "base_changed");
            } else {
                assert_eq!(view["status"], "declined");
                assert_eq!(view["stopReason"], "declined");
                assert!(view["error"].is_null());
                assert!(view["errorStepPath"].is_null());
                let step = &view["steps"][0];
                assert_eq!(step["status"], "declined");
                assert_eq!(step["resolution"], "declined");
                assert!(step["finishedAt"].is_number());
                assert!(step["error"].is_null());
                let wait = h
                    .command("workflow_run_wait", &json!({"runId":run,"timeoutMs":0}))
                    .await
                    .unwrap();
                assert_eq!(wait["status"], "declined");
                assert_eq!(wait["waitTimedOut"], false);
            }
            assert!(patch.writes.lock().unwrap().is_empty());
        }
    }
}

fn chain(count: usize) -> Value {
    let graph = (1..=count).map(|n|json!({"type":"agent","id":format!("s{n}"),"agentId":"reviewer","outputSchema":true})).collect::<Vec<_>>();
    json!({"id":"review","inputSchema":true,"outputSchema":true,"graph":graph})
}

#[pioneer_postgres_test::postgres_test]
async fn fork_reuses_two_steps_without_mutating_the_source_or_copying_results() {
    let mut doc = chain(6);
    let (h, host, id) = setup_run(doc.clone(), json!("original"), &[]).await;
    host.replies
        .lock()
        .unwrap()
        .insert("s1".into(), json!("private first result"));
    let prior = drive_until_parked(&h, &id).await;
    assert_eq!(prior["status"], "succeeded");
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let original = service::load(&h.store, &scope, &id, "run").await.unwrap();
    doc["graph"][2]["agentId"] = json!("Check the corrected instructions");
    h.command(
        "workflow_update",
        &json!({"workflowId":prior["workflowId"],"expectedRevision":1,
        "formatVersion":1,"requestId":"edit","definition":doc}),
    )
    .await
    .unwrap();
    let mut args = json!({"preview":true,"sourceRunId":id,"checkpointId":prior["steps"][2]["beforeCheckpointId"],
        "targetPath":"s3","revision":2,"overrides":{"inputData":{"prompt":"revised input"}}});
    let preview = h.command("workflow_run_fork", &args).await.unwrap();
    assert_eq!(preview["reusedSteps"], json!(["s1", "s2"]));
    assert_eq!(preview["repeatedSteps"], json!(["s3", "s4", "s5", "s6"]));
    assert!(!preview.to_string().contains("private first result"));
    assert_eq!(host.prompts.lock().unwrap().len(), 6);
    let runs = h
        .command("workflow_list", &json!({"workflowId":prior["workflowId"]}))
        .await
        .unwrap();
    assert_eq!(runs["items"].as_array().unwrap().len(), 1);
    let mut incompatible = args.clone();
    incompatible["overrides"]["initData"] = json!("changed");
    let issue = h.command("workflow_run_fork", &incompatible).await.unwrap();
    assert_eq!(issue["issues"][0]["suggestedCheckpointId"], 0);
    incompatible = args.clone();
    incompatible["targetPath"] = json!("s4");
    incompatible["checkpointId"] = json!(3);
    let issue = h.command("workflow_run_fork", &incompatible).await.unwrap();
    assert_eq!(issue["issues"][0]["suggestedTargetPath"], "s3");
    args["preview"] = json!(false);
    args["requestId"] = json!("fork");
    args["previewHash"] = preview["previewHash"].clone();
    let mut changed = args.clone();
    changed["overrides"]["inputData"] = Value::Null;
    assert!(h.command("workflow_run_fork", &changed).await.is_err());
    let child = h.command("workflow_run_fork", &args).await.unwrap();
    assert_eq!(h.command("workflow_run_fork", &args).await.unwrap(), child);
    assert_eq!(child["fork"]["sourceRunId"], id);
    assert_eq!(child["workflowId"], prior["workflowId"]);
    assert_ne!(child["runId"], id);
    let next = child["runId"].as_str().unwrap();
    let done = drive_until_parked(&h, next).await;
    assert_eq!(done["status"], "succeeded");
    assert_eq!(done["steps"][1]["inheritedFrom"]["runId"], id);
    assert_eq!(done["steps"][1]["attemptNo"], 0);
    assert!(done["steps"][2].get("inheritedFrom").is_none());
    assert_eq!(host.prompts.lock().unwrap().len(), 10);
    assert_eq!(host.prompts.lock().unwrap()[6], "revised input");
    assert_eq!(
        host.cards.lock().unwrap()[next]["fork"]["sourceItemId"],
        format!("workflow:{id}")
    );
    let row = service::load(&h.store, &scope, next, "run").await.unwrap();
    assert!(!row.body.contains("private first result"));
    let grandchild = h
        .command(
            "workflow_run_fork",
            &json!({"sourceRunId":next,"revision":2,
        "checkpointId":3,"targetPath":"s4","requestId":"again"}),
        )
        .await
        .unwrap();
    let value = h
        .command(
            "workflow_run_result",
            &json!({"runId":grandchild["runId"],"stepPath":"s1"}),
        )
        .await
        .unwrap();
    assert_eq!(value["result"], "private first result");
    assert_eq!(value["inheritedFrom"]["runId"], next);
    assert_eq!(value["inheritedFrom"]["producerRunId"], id);
    let source = service::load(&h.store, &scope, &id, "run").await.unwrap();
    assert_eq!(source.version, original.version);
    assert_eq!(source.body, original.body);
    let blocked=h.command("workflow_update",&json!({"workflowId":prior["workflowId"],"expectedRevision":2,"requestId":"delete-linked","deleteRunId":id})).await.unwrap_err();
    assert_eq!(blocked.to_string(), "history_in_use");
}

#[pioneer_postgres_test::postgres_test]
async fn fork_keeps_a_completed_sibling_across_a_failed_join_and_rechecks_result_rights() {
    let (h, host, id) =
        setup_run(branches(), json!({"issues":[{"title":"first"}]}), &["risk"]).await;
    let middle = drive_until_parked(&h, &id).await;
    assert_eq!(middle["parallel"]["completed"], 1);
    host.pending.lock().unwrap().clear();
    // Fake's usual object violates the risk branch's string-or-null schema.
    assert_eq!(drive_until_parked(&h, &id).await["status"], "failed");
    let mut args =
        json!({"sourceRunId":id,"preview":true,"targetPath":"risk","checkpointId":0,"revision":1});
    let preview = h.command("workflow_run_fork", &args).await.unwrap();
    assert_eq!(preview["reusedSteps"], json!(["overview"]));
    assert_eq!(
        preview["repeatedSteps"],
        json!(["first issue", "risk", "report"])
    );
    args["preview"] = json!(false);
    args["requestId"] = json!("recover");
    args["previewHash"] = preview["previewHash"].clone();
    let mut restricted = client(
        &h.store,
        Fake {
            hidden_task: Some("overview".into()),
            ..Default::default()
        },
    );
    restricted.origin = origin();
    let error = restricted
        .command("workflow_run_fork", &args)
        .await
        .unwrap_err();
    assert_eq!(Issue::from_error(&error).code, "access_denied");
    host.replies
        .lock()
        .unwrap()
        .insert("risk".into(), Value::Null);
    let fork = h.command("workflow_run_fork", &args).await.unwrap();
    let second = fork["runId"].as_str().unwrap();
    assert_eq!(drive_until_parked(&h, second).await["status"], "succeeded");
    assert_eq!(host.prompts.lock().unwrap().len(), 3);
    let output = h
        .command("workflow_run_result", &json!({"runId":second}))
        .await
        .unwrap();
    assert_eq!(
        output["result"],
        json!({"risk":null,"summary":"test reload"})
    );
    assert!(
        restricted
            .command("workflow_run_result", &json!({"runId":second}))
            .await
            .is_err()
    );
    let again = h
        .command(
            "workflow_run_fork",
            &json!({"sourceRunId":second,"requestId":"join",
        "targetPath":"report","checkpointId":1,"revision":1}),
        )
        .await
        .unwrap();
    let done = drive_until_parked(&h, again["runId"].as_str().unwrap()).await;
    assert_eq!(done["status"], "succeeded");
    assert_eq!(host.prompts.lock().unwrap().len(), 3);
}

#[pioneer_postgres_test::postgres_test]
async fn fork_rechecks_exact_artifact_versions_after_preview() {
    let (h, host, id) = setup_run(chain(2), json!(null), &[]).await;
    host.replies.lock().unwrap().insert(
        "s1".into(),
        json!({"report":{"artifactId":"report","versionId":"v1"}}),
    );
    drive_until_parked(&h, &id).await;
    let mut args =
        json!({"sourceRunId":id,"targetPath":"s2","revision":1,"preview":true,"checkpointId":1});
    let preview = h.command("workflow_run_fork", &args).await.unwrap();
    assert_eq!(preview["valid"], true);
    let mut removed = client(
        &h.store,
        Fake {
            missing_artifact: true,
            ..Default::default()
        },
    );
    removed.origin = origin();
    args["requestId"] = json!("missing");
    args["preview"] = json!(false);
    args["previewHash"] = preview["previewHash"].clone();
    let error = removed
        .command("workflow_run_fork", &args)
        .await
        .unwrap_err();
    assert_eq!(Issue::from_error(&error).code, "checkpoint_unavailable");
    assert_eq!(host.prompts.lock().unwrap().len(), 2);
}

#[pioneer_postgres_test::postgres_test]
async fn fork_answers_only_the_addressed_input_and_leaves_the_original_question_open() {
    let doc = json!({"id":"ask","inputSchema":true,"outputSchema":true,
        "graph":[{"type":"input","id":"brief","question":"Describe the change","control":"textarea"}]});
    let (h, _, id) = setup_run(doc, json!({}), &[]).await;
    assert_eq!(drive_until_parked(&h, &id).await["status"], "suspended");
    let fork = h
        .command(
            "workflow_run_fork",
            &json!({"sourceRunId":id,"requestId":"answer",
        "revision":1,"targetPath":"brief","checkpointId":0,"overrides":{"resumeData":"a\nb"}}),
        )
        .await
        .unwrap();
    let second = fork["runId"].as_str().unwrap();
    assert_eq!(drive_until_parked(&h, second).await["status"], "succeeded");
    let data = h
        .command("workflow_run_result", &json!({"runId":second}))
        .await
        .unwrap();
    assert_eq!(data["result"], "a\nb");
    assert_eq!(drive_until_parked(&h, &id).await["status"], "suspended");
}

#[pioneer_postgres_test::postgres_test]
async fn fork_review_edits_the_handoff_and_preserves_the_named_analysis() {
    let mut doc = review();
    let (h, host, id) = setup_run(doc.clone(), json!({"brief":"original"}), &[]).await;
    let prior = drive_until_parked(&h, &id).await;
    assert_eq!(prior["status"], "succeeded");
    doc["graph"][2]["mapConfig"]["prompt"] = json!({"template":"Check ${inputData.risk} / ${stepResults.analyze.risk} / ${initData.brief}"});
    h.command(
        "workflow_update",
        &json!({"workflowId":prior["workflowId"],"expectedRevision":1,
        "formatVersion":1,"requestId":"edit","definition":doc}),
    )
    .await
    .unwrap();
    let mut args = json!({"sourceRunId":id,"checkpointId":2,"targetPath":"handoff","revision":2,"preview":true,
        "overrides":{"inputData":{"risk":"revised"}}});
    let preview = h.command("workflow_run_fork", &args).await.unwrap();
    assert_eq!(preview["reusedSteps"], json!(["prepare", "analyze"]));
    assert_eq!(
        preview["repeatedSteps"],
        json!(["handoff", "check", "report"])
    );
    args["preview"] = json!(false);
    args["requestId"] = json!("handoff");
    args["previewHash"] = preview["previewHash"].clone();
    let fork = h.command("workflow_run_fork", &args).await.unwrap();
    let run = fork["runId"].as_str().unwrap();
    assert_eq!(drive_until_parked(&h, run).await["status"], "succeeded");
    assert_eq!(host.prompts.lock().unwrap().len(), 3);
    assert_eq!(
        host.prompts.lock().unwrap()[2],
        "Check revised / cache / original"
    );
    let events = h
        .command("workflow_run_get", &json!({"runId":run,"view":"events"}))
        .await
        .unwrap();
    assert_eq!(events["events"][0]["fork"]["sourceRunId"], id);
    let value = h
        .command("workflow_run_result", &json!({"runId":run}))
        .await
        .unwrap();
    assert_eq!(value["result"]["risk"], "cache");
}

#[pioneer_postgres_test::postgres_test]
async fn fork_preserves_only_compatible_siblings_and_rejects_an_outdated_preview() {
    let mut doc = json!({"id":"triage","inputSchema":true,"outputSchema":true,"graph":[
        {"type":"parallel","id":"batch","steps":[
            {"type":"agent","id":"left","agentId":"summarize"},
            {"type":"agent","id":"right","agentId":"analyze"},
            {"type":"agent","id":"other","agentId":"review"}
        ]},
        {"type":"agent","id":"report","agentId":"report"}
    ]});
    let (h, host, id) = setup_run(doc.clone(), json!({}), &["right"]).await;
    let first = drive_until_parked(&h, &id).await;
    assert_eq!(first["parallel"]["completed"], 2);
    doc["graph"][0]["steps"][0]["agentId"] = json!("summarize the latest changes");
    h.command(
        "workflow_update",
        &json!({"workflowId":first["workflowId"],"definition":doc,
        "expectedRevision":1,"formatVersion":1,"requestId":"triage-update"}),
    )
    .await
    .unwrap();
    let mut args =
        json!({"sourceRunId":id,"revision":2,"checkpointId":0,"targetPath":"left","preview":true});
    let preview = h.command("workflow_run_fork", &args).await.unwrap();
    assert_eq!(preview["reusedSteps"], json!(["other"]));
    host.pending.lock().unwrap().clear();
    assert_eq!(drive_until_parked(&h, &id).await["status"], "succeeded");
    let current = h.command("workflow_run_fork", &args).await.unwrap();
    assert_eq!(current["reusedSteps"], json!(["right", "other"]));
    assert_eq!(current["repeatedSteps"], json!(["left", "report"]));
    args["requestId"] = json!("new-triage");
    args["preview"] = json!(false);
    args["previewHash"] = preview["previewHash"].clone();
    let error = h.command("workflow_run_fork", &args).await.unwrap_err();
    assert_eq!(Issue::from_error(&error).code, "preview_changed");
    args["previewHash"] = current["previewHash"].clone();
    let next = h.command("workflow_run_fork", &args).await.unwrap();
    let done = drive_until_parked(&h, next["runId"].as_str().unwrap()).await;
    assert_eq!(done["completed"], 4);
    assert_eq!(host.prompts.lock().unwrap().len(), 6);
}

fn recheck_agent() -> Value {
    let mut doc = parse_json(include_bytes!("../examples/recheck.json")).unwrap();
    let body = &mut doc["graph"][0]["step"];
    body.as_object_mut().unwrap().remove("language");
    body.as_object_mut().unwrap().remove("source");
    body["type"] = json!("agent");
    body["agentId"] = json!("developer");
    doc
}

fn check_result(count: u64, pass_at: u64) -> Observation {
    Observation::Finished(
        TaskRunStatus::Succeeded,
        Some(json!({"value":{"count":count,"passAt":pass_at,"ready":count>=pass_at}})),
    )
}

#[test]
fn loop_contract_validates_feedback_scope_and_retry_overrides() {
    let mut doc = recheck_agent();
    doc["retryConfig"] = json!({"attempts":4,"delay":25,"backoff":"exponential"});
    doc["graph"][0]["retries"] = json!(2);
    let plan = Plan::parse(doc.clone()).unwrap();
    assert_eq!(plan.steps[0].retry.attempts, Some(2));
    assert_eq!(serde_json::to_value(plan.doc).unwrap(), doc);
    doc["graph"][0]["step"]["retries"] = json!(0);
    let plan = Plan::parse(doc.clone()).unwrap();
    assert_eq!(plan.steps[0].retry.attempts, Some(0));
    assert_eq!(plan.summary()["loops"][0]["loop"]["bodyId"], "probe");
    for (key, value) in [
        ("loopType", json!("while")),
        ("retries", json!(-1)),
        (
            "predicate",
            json!({"op":"exists","path":"stepResults.future"}),
        ),
    ] {
        let mut bad = doc.clone();
        bad["graph"][0][key] = value;
        assert!(Plan::parse(bad).is_err());
    }
    doc["graph"][0]["step"]["outputSchema"] = json!({"type":"string"});
    assert_eq!(
        Issue::from_error(&Plan::parse(doc).unwrap_err()).code,
        "incompatible-schema"
    );
    assert!(program::uses_tools(
        &json!([{"type":"parallel","steps":[{"type":"loop","step":{"type":"tool"}}]}])
    ));
}

#[pioneer_postgres_test::postgres_test]
async fn loop_restores_each_decision_and_retries_only_the_failed_invocation() {
    let mut doc = recheck_agent();
    doc["retryConfig"] = json!({"attempts":1});
    let (h, host, id) = setup_run(doc, json!({"count":0,"passAt":4}), &[]).await;
    host.observations.lock().unwrap().extend([
        check_result(1, 4),
        Observation::Finished(TaskRunStatus::TimedOut, None),
        check_result(2, 4),
        check_result(3, 4),
    ]);
    // A new worker reads the durable run on every transition, including
    // after the timeout and after completing the second check.
    let done = drive_until_parked(&h, &id).await;
    assert_eq!(done["status"], "succeeded");
    assert_eq!(done["completed"], 1);
    assert_eq!(done["total"], 1);
    let progress = &done["steps"][0]["repetition"];
    assert_eq!(progress["address"], json!(["repeat", 3, "probe"]));
    assert_eq!(progress["attemptNo"], 1);
    assert_eq!(progress["exitReason"], "author_condition");
    assert_eq!(progress["matchedConditions"], json!([1]));
    assert_eq!(progress["checkPassed"], false);
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(
        result["result"],
        json!({"count":3,"passAt":4,"ready":false})
    );
    let prompts = host.prompts.lock().unwrap().clone();
    assert_eq!(
        prompts
            .iter()
            .map(|s| serde_json::from_str::<Value>(s).unwrap()["count"]
                .as_u64()
                .unwrap())
            .collect::<Vec<_>>(),
        [0, 1, 1, 2]
    );
    let events = h
        .command("workflow_run_get", &json!({"runId":id,"view":"events"}))
        .await
        .unwrap();
    let rows = events["events"].as_array().unwrap();
    let decisions = rows
        .iter()
        .filter(|e| e["stepStatus"] == "succeeded")
        .map(|e| {
            let r = &e["repetition"];
            (
                r["iteration"].as_u64().unwrap(),
                e["attemptNo"].as_u64().unwrap(),
                r["predicateResult"].as_bool().unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(decisions, [(1, 1, false), (2, 2, false), (3, 1, true)]);
    assert!(rows.iter().any(|e| e["repetition"]["iteration"] == 2
        && e["attemptNo"] == 1
        && e["repetition"]["retryAt"].is_number()
        && e["stepError"] == "task_timed_out"));
    assert_eq!(
        host.cards.lock().unwrap()[&id]["repetitions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[pioneer_postgres_test::postgres_test]
async fn dowhile_checks_after_the_body_and_supports_an_independent_exit_rule() {
    let mut doc = recheck_agent();
    doc["graph"][0]["loopType"] = json!("dowhile");
    doc["graph"][0]["predicate"] = json!({"op":"lt","left":{"path":"stepResults.probe.count"},"right":{"path":"initData.passAt"}});
    let (h, host, id) = setup_run(doc, json!({"count":0,"passAt":4}), &[]).await;
    host.observations
        .lock()
        .unwrap()
        .extend((1..=4).map(|n| check_result(n, 4)));
    let done = drive_until_parked(&h, &id).await;
    assert_eq!(done["status"], "succeeded");
    assert_eq!(done["repetitions"][0]["iteration"], 4);
    assert_eq!(done["repetitions"][0]["predicateResult"], false);
    assert_eq!(host.prompts.lock().unwrap().len(), 4);
}

#[pioneer_postgres_test::postgres_test]
async fn first_and_second_pass_and_no_implicit_retry() {
    let (h, host, id) = setup_run(recheck_agent(), json!({"count":0,"passAt":1}), &[]).await;
    host.observations
        .lock()
        .unwrap()
        .push_back(check_result(1, 1));
    let first = drive_until_parked(&h, &id).await;
    assert_eq!(first["repetitions"][0]["iteration"], 1);
    assert_eq!(first["repetitions"][0]["checkPassed"], true);
    let second=h.command("workflow_run",&json!({"workflowId":first["workflowId"],"revision":1,"requestId":"second","inputData":{"count":0,"passAt":2}})).await.unwrap();
    host.observations
        .lock()
        .unwrap()
        .extend([check_result(1, 2), check_result(2, 2)]);
    let done = drive_until_parked(&h, second["runId"].as_str().unwrap()).await;
    assert_eq!(done["repetitions"][0]["iteration"], 2);
    assert_eq!(done["repetitions"][0]["checkPassed"], true);
    let third=h.command("workflow_run",&json!({"workflowId":first["workflowId"],"revision":1,"requestId":"third","inputData":{"count":0,"passAt":2}})).await.unwrap();
    host.observations
        .lock()
        .unwrap()
        .push_back(Observation::Finished(TaskRunStatus::TimedOut, None));
    let failed = drive_until_parked(&h, third["runId"].as_str().unwrap()).await;
    assert_eq!(failed["status"], "timed_out");
    assert_eq!(host.prompts.lock().unwrap().len(), 4);
}

#[pioneer_postgres_test::postgres_test]
async fn cancellation_during_retry_delay_never_relaunches_a_task() {
    let mut doc = recheck_agent();
    doc["retryConfig"] = json!({"attempts":2,"delay":60000,"backoff":"exponential"});
    let (h, host, id) = setup_run(doc, json!({"count":0,"passAt":1}), &[]).await;
    host.observations
        .lock()
        .unwrap()
        .push_back(Observation::Finished(TaskRunStatus::TimedOut, None));
    let parked = drive_until_parked(&h, &id).await;
    assert_eq!(parked["status"], "running");
    assert!(parked["repetitions"][0]["retryAt"].is_number());
    assert_eq!(parked["completed"], 0);
    h.command(
        "workflow_run_cancel",
        &json!({"requestId":"cancel","runId":id}),
    )
    .await
    .unwrap();
    let cancelled = drive_until_parked(&h, &id).await;
    assert_eq!(cancelled["status"], "cancelled");
    assert!(cancelled["repetitions"][0].get("retryAt").is_none());
    assert_eq!(host.prompts.lock().unwrap().len(), 1);
}

#[pioneer_postgres_test::postgres_test]
async fn loop_questions_get_fresh_suspensions_and_join_once_with_a_sibling() {
    let doc = json!({"id":"review","inputSchema":true,"outputSchema":true,"graph":[
        {"type":"parallel","id":"both","steps":[
            {"type":"loop","id":"edits","loopType":"dountil",
             "step":{"type":"input","id":"comment","control":"textarea","question":"Any more changes?"},
             "predicate":{"op":"eq","left":{"path":"inputData"},"right":{"literal":"done"}}},
            {"type":"agent","id":"independent","agentId":"reviewer","outputSchema":true}
        ]}
    ]});
    let (h, host, id) = setup_run(doc, json!({}), &[]).await;
    let mut prior = Value::Null;
    for (i, answer) in ["one more", "done"].iter().enumerate() {
        let view = drive_until_parked(&h, &id).await;
        assert_eq!(view["status"], "suspended");
        assert_eq!(view["completed"], 1);
        assert_eq!(view["repetitions"][0]["iteration"], i + 1);
        let suspension = &view["suspensions"][0]["suspensionId"];
        assert_ne!(suspension, &prior);
        prior = suspension.clone();
        h.command("workflow_run_resume",&json!({"runId":id,"requestId":format!("answer-{i}"),"suspensionId":suspension,"resumeData":answer})).await.unwrap();
    }
    let done = drive_until_parked(&h, &id).await;
    assert_eq!(done["completed"], 2);
    assert_eq!(done["status"], "succeeded");
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(result["result"]["edits"], "done");
    assert_eq!(host.prompts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn only_explicit_transient_failures_use_backoff_and_distinct_invocation_ids() {
    let mut doc = parse_json(include_bytes!("../examples/recheck.json")).unwrap();
    doc["retryConfig"] = json!({"attempts":2,"delay":1000,"backoff":"exponential"});
    let plan = Plan::parse(doc).unwrap();
    let step = &plan.steps[0];
    let input = json!({"count":0,"passAt":2});
    let mut run = plan
        .prepare(
            &Fake {
                code_enabled: true,
                ..Default::default()
            },
            &origin(),
            1,
            "checks".into(),
            input.clone(),
            &mut vec![],
        )
        .await
        .unwrap();
    run.status = Status::Running;
    run.begin_invocation(step);
    run.start_step(&step.id);
    let mut calls = BTreeSet::new();
    for delay in [1000, 2000] {
        assert!(calls.insert(run.invocation_id("run", &step.id)));
        let start = execution::now_ms();
        run.failed_invocation(step, Status::Failed, "temporarily_unavailable");
        let at = run.retry_deadline().unwrap();
        assert!(at >= start + delay);
        assert_eq!(run.admission_order(&step.id, at - 1), None);
        let snapshot = run.stored_body().unwrap();
        run = serde_json::from_str(&snapshot).unwrap();
        assert_eq!(run.retry_deadline(), Some(at));
        assert!(run.admission_order(&step.id, at).is_some());
        run.begin_invocation(step);
        run.start_step(&step.id);
        assert_eq!(run.step_argument(step), &input);
    }
    assert!(calls.insert(run.invocation_id("run", &step.id)));
    run.failed_invocation(step, Status::Failed, "temporarily_unavailable");
    assert_eq!(run.retry_deadline(), None);
    assert_eq!(run.status, Status::Failed);
    for reason in [
        "access_denied",
        "outcome_unknown",
        "cancelled",
        "output_schema_failed",
        "code_execution_failed",
        "quota_exhausted",
    ] {
        let mut run = plan
            .prepare(
                &Fake {
                    code_enabled: true,
                    ..Default::default()
                },
                &origin(),
                1,
                "checks".into(),
                input.clone(),
                &mut vec![],
            )
            .await
            .unwrap();
        run.status = Status::Running;
        run.begin_invocation(step);
        run.start_step(&step.id);
        run.failed_invocation(step, Status::Failed, reason);
        run.stop_repetitions();
        assert_eq!(run.retry_deadline(), None);
        assert_eq!(run.error.as_deref(), Some(reason));
        assert_eq!(
            run.repetitions[&step.id].view(&step.id)["exitReason"],
            reason
        );
    }
}

#[tokio::test]
async fn identical_patch_arguments_cannot_reuse_an_earlier_approval() {
    let host = Fake {
        patch: Some(Default::default()),
        ..Default::default()
    };
    let doc = json!({"id":"approval","inputSchema":{"type":"object"},"outputSchema":true,
        "graph":[{"type":"loop","id":"review","loopType":"dountil","predicate":{"op":"exists","path":"inputData.done"},
        "step":{"id":"apply","type":"tool","toolId":"apply_patch","retries":1}}]});
    let plan = Plan::compile(doc, host.catalog(&origin()).await.unwrap()).unwrap();
    let args = json!({"patch":"change"});
    let mut run = plan
        .prepare(
            &host,
            &origin(),
            1,
            "review".into(),
            args.clone(),
            &mut vec![],
        )
        .await
        .unwrap();
    let step = &plan.steps[0];
    let Op::Tool(tool) = &step.op else { panic!() };
    let action = |run: &Run| {
        program::approval_action(
            "run",
            1,
            &step.id,
            tool,
            &args,
            &run.invocation_id("run", &step.id),
        )
    };
    run.begin_invocation(step);
    run.start_step(&step.id);
    let first = action(&run);
    run.failed_invocation(step, Status::Failed, "temporarily_unavailable");
    run.begin_invocation(step);
    run.start_step(&step.id);
    let retry = action(&run);
    assert_ne!(first["callId"], retry["callId"]);
    assert!(run.continue_loop(&plan, step, &args));
    run.begin_invocation(step);
    let second = action(&run);
    assert_ne!(first["callId"], second["callId"]);
    assert_ne!(retry["callId"], second["callId"]);
    assert!(
        program::approval_action(
            "run",
            1,
            &step.id,
            tool,
            &args,
            &program::call_id("run", &step.id)
        )
        .get("callId")
        .is_none()
    );
}

fn batch_example() -> Value {
    parse_json(include_bytes!("../examples/batch.json")).unwrap()
}
fn foreach_doc(body: Value, concurrency: u64) -> Value {
    json!({"id":"list","inputSchema":{"type":"array"},"outputSchema":{"type":"array"},
        "graph":[{"id":"each","type":"foreach","opts":{"concurrency":concurrency},"step":body}]})
}

#[test]
fn foreach_compiles_inline_executables_and_checks_the_collection_boundary() {
    for body in [
        json!({"type":"agent","id":"classify","agentId":"analyst"}),
        json!({"type":"input","id":"answer","question":"Why?","control":"textarea"}),
        json!({"type":"code","id":"check","language":"node","inputSchema":true,"outputSchema":true,"source":"return input_data;"}),
        json!({"type":"code","id":"check","language":"python","inputSchema":true,"outputSchema":true,"source":"input_data"}),
    ] {
        let mut doc = foreach_doc(body, 5);
        let plan = Plan::parse(doc.clone()).unwrap();
        assert_eq!(plan.summary()["foreach"][0]["concurrency"], 5);
        assert!(plan.check_input(&json!([1, null, {}])).is_ok());
        assert!(plan.check_input(&json!(1)).is_err());
        doc["graph"][0]["opts"] = json!({});
        assert_eq!(
            Plan::parse(doc.clone()).unwrap().summary()["foreach"][0]["concurrency"],
            1
        );
        doc["graph"][0]["opts"]["concurrency"] = json!(0);
        assert_eq!(
            Issue::from_error(&Plan::parse(doc).unwrap_err()).code,
            "invalid-concurrency"
        );
    }
}

#[pioneer_postgres_test::postgres_test]
async fn bundle_publish_replays_atomically_and_new_child_heads_do_not_retarget_old_runs() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let sample = h
        .command(
            "workflow_catalog",
            &json!({"kind":"example","query":"batch"}),
        )
        .await
        .unwrap();
    let mut args = sample["example"].clone();
    args["requestId"] = json!("batch");
    args["start"]["inputData"] = json!((1..=20).collect::<Vec<_>>());
    let saved = h.command("workflow_create", &args).await.unwrap();
    assert_eq!(saved, h.command("workflow_create", &args).await.unwrap());
    let catalog = h
        .command(
            "workflow_catalog",
            &json!({"kind":"workflows","ids":["label-request"]}),
        )
        .await
        .unwrap();
    let child = &catalog["workflows"][0]["workflowId"];
    assert_eq!(child, &saved["bundle"][0]["workflowId"]);
    let mut change = args["bundle"]["workflows"][0].clone();
    change["graph"][1]["mapConfig"]["label"] = json!({"value":"new"});
    let update = json!({"workflowId":child,"expectedRevision":1,"formatVersion":1,"requestId":"child","definition":change});
    h.command("workflow_update", &update).await.unwrap();
    let mut edit = args["bundle"]["root"].clone();
    edit["description"] = json!("Revised title");
    let mut draft = json!({"workflowId":saved["workflowId"],"expectedRevision":1,"formatVersion":1,"definition":edit});
    let validation = h.command("workflow_validate", &draft).await.unwrap();
    assert_eq!(validation["plan"]["dependencies"][0]["revision"], 1);
    draft["requestId"] = json!("title");
    assert_eq!(
        h.command("workflow_update", &draft).await.unwrap()["revision"],
        2
    );
    let parent = h
        .command("workflow_get", &json!({"workflowId":saved["workflowId"]}))
        .await
        .unwrap();
    assert_eq!(parent["dependencies"][0]["revision"], 1);
    let id = saved["runId"].as_str().unwrap();
    let done = drive_until_parked(&h, id).await;
    assert_eq!(done["status"], "succeeded");
    assert_eq!(done["calls"][0]["completed"], 20);
    let items = &done["steps"][0]["call"]["items"];
    assert_ne!(items[0]["childRunId"], items[1]["childRunId"]);
    for i in 0..20usize {
        assert_eq!(items[i]["index"], i);
        assert_eq!(items[i]["address"]["workflowId"], *child);
        assert_eq!(items[i]["address"]["revision"], 1);
    }
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(
        result["result"],
        json!(
            (1..=20)
                .map(|n| json!({"label":format!("Request #{n}")}))
                .collect::<Vec<_>>()
        )
    );
    let one = h
        .command(
            "workflow_run_result",
            &json!({"runId":items[3]["childRunId"],"stepPath":"read"}),
        )
        .await
        .unwrap();
    assert_eq!(one["result"], json!({"number":4}));
    let empty=h.command("workflow_run",&json!({"requestId":"empty","workflowId":saved["workflowId"],"revision":1,"inputData":[]})).await.unwrap();
    let empty_id = empty["runId"].as_str().unwrap();
    assert_eq!(
        drive_until_parked(&h, empty_id).await["status"],
        "succeeded"
    );
    assert_eq!(
        h.command("workflow_run_result", &json!({"runId":empty_id}))
            .await
            .unwrap()["result"],
        json!([])
    );
}

#[pioneer_postgres_test::postgres_test]
async fn bundle_cycle_missing_target_and_invalid_sibling_leave_no_partial_publication() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let mut cycle = batch_example();
    cycle["workflows"][0]["graph"] = json!([{"type":"workflow","id":"call","workflowId":"batch"}]);
    let mut missing = batch_example();
    missing["root"]["graph"][0]["step"]["workflowId"] = json!("absent");
    let mut bad = batch_example();
    bad["workflows"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"invalid","inputSchema":true,"outputSchema":true,"graph":[]}));
    for package in [cycle, missing, bad] {
        let mut args = json!({"bundle":package,"formatVersion":1});
        assert_eq!(
            h.command("workflow_validate", &args).await.unwrap()["valid"],
            false
        );
        args["requestId"] = json!("publish");
        assert!(h.command("workflow_create", &args).await.is_err());
        assert_eq!(
            h.command("workflow_list", &json!({})).await.unwrap()["items"],
            json!([])
        );
    }
    let head = h
        .command(
            "workflow_create",
            &json!({"requestId":"publish","formatVersion":1,"bundle":batch_example()}),
        )
        .await
        .unwrap();
    let mut edit = batch_example();
    edit["workflows"][0] = json!({"workflowId":head["bundle"][0]["workflowId"],"expectedRevision":1,"definition":batch_example()["workflows"][0]});
    let args = json!({"workflowId":head["workflowId"],"expectedRevision":1,"formatVersion":1,"requestId":"replace","bundle":edit});
    let updated = h.command("workflow_update", &args).await.unwrap();
    assert_eq!(updated["revision"], 2);
    assert_eq!(updated["bundle"][0]["revision"], 2);
    let saved = h
        .command("workflow_get", &json!({"workflowId":head["workflowId"]}))
        .await
        .unwrap();
    assert_eq!(saved["dependencies"][0]["revision"], 2);
}

#[pioneer_postgres_test::postgres_test]
async fn foreach_reverse_answers_share_one_form_and_an_index_fork_reuses_finished_siblings() {
    let doc = foreach_doc(
        json!({"type":"input","id":"explain","question":"Explain","control":"textarea"}),
        2,
    );
    let (h, _, id) = setup_run(doc, json!(["A", "B", "C"]), &[]).await;
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let mut view = drive_until_parked(&h, &id).await;
    assert_eq!(view["status"], "suspended");
    assert_eq!(view["calls"][0]["active"], 2);
    assert_eq!(
        view["steps"][0]["call"]["items"][2]["status"],
        "not_started"
    );
    let row = service::load(&h.store, &scope, &id, "run").await.unwrap();
    let run: Run = serde_json::from_str(&row.body).unwrap();
    let forms = run.forms(row.version);
    assert_eq!(forms.len(), 1);
    assert_eq!(forms[0].questions.len(), 2);
    for i in [1usize, 2, 0] {
        let question = view["suspensions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|q| q["address"]["index"] == i)
            .unwrap();
        let reply = json!({"decision":"answer","suspensionId":question["suspensionId"],"text":format!("reply {i}")});
        respond_to_questionnaire(
            &h.store,
            &scope,
            &id,
            "thread",
            "turn",
            &forms[0].request_id,
            &reply,
        )
        .await
        .unwrap();
        view = drive_until_parked(&h, &id).await;
    }
    assert_eq!(view["status"], "succeeded");
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(result["result"], json!(["reply 0", "reply 1", "reply 2"]));
    let mut args = json!({"sourceRunId":id,"targetPath":"each","itemIndex":1,"checkpointId":0,"revision":1,"preview":true});
    let preview = h.command("workflow_run_fork", &args).await.unwrap();
    assert_eq!(preview["repeatedItems"], json!([1]));
    assert_eq!(preview["reusedItems"].as_array().unwrap().len(), 2);
    args["requestId"] = json!("repeat-1");
    args["preview"] = json!(false);
    args["previewHash"] = preview["previewHash"].clone();
    let fork = h.command("workflow_run_fork", &args).await.unwrap();
    let new_id = fork["runId"].as_str().unwrap();
    let parked = drive_until_parked(&h, new_id).await;
    assert_eq!(parked["suspensions"].as_array().unwrap().len(), 1);
    assert_eq!(parked["suspensions"][0]["address"]["index"], 1);
    h.command("workflow_run_resume",&json!({"runId":new_id,"requestId":"reply","suspensionId":parked["suspensions"][0]["suspensionId"],"resumeData":"edited"})).await.unwrap();
    assert_eq!(drive_until_parked(&h, new_id).await["status"], "succeeded");
    assert_eq!(
        h.command("workflow_run_result", &json!({"runId":new_id}))
            .await
            .unwrap()["result"],
        json!(["reply 0", "edited", "reply 2"])
    );
    assert_eq!(
        h.command("workflow_run_result", &json!({"runId":id}))
            .await
            .unwrap()["result"],
        result["result"]
    );
}

#[pioneer_postgres_test::postgres_test]
async fn parent_cancellation_drains_admitted_items_without_starting_the_rest() {
    let doc = foreach_doc(json!({"type":"agent","id":"check","agentId":"reviewer"}), 2);
    let (h, host, id) = setup_run(doc, json!([1, 2, 3, 4]), &["check"]).await;
    let view = drive_until_parked(&h, &id).await;
    assert_eq!(view["calls"][0]["active"], 2);
    assert_eq!(host.prompts.lock().unwrap().len(), 2);
    h.command(
        "workflow_run_cancel",
        &json!({"requestId":"stop","runId":id}),
    )
    .await
    .unwrap();
    drive_until_parked(&h, &id).await;
    assert_eq!(host.cancelled.lock().unwrap().len(), 2);
    host.pending.lock().unwrap().clear();
    let done = drive_until_parked(&h, &id).await;
    assert_eq!(done["status"], "cancelled");
    assert_eq!(host.prompts.lock().unwrap().len(), 2);
}

#[pioneer_postgres_test::postgres_test]
async fn failed_item_restarts_from_its_own_input_and_retains_successful_siblings() {
    let doc = foreach_doc(json!({"type":"agent","id":"check","agentId":"reviewer"}), 1);
    let (h, host, id) = setup_run(doc, json!([10, 20, 30]), &[]).await;
    host.observations.lock().unwrap().extend([
        Observation::Finished(
            TaskRunStatus::Succeeded,
            Some(json!({"value":{"text":"first"}})),
        ),
        Observation::Finished(TaskRunStatus::Failed, None),
    ]);
    let failed = drive_until_parked(&h, &id).await;
    assert_eq!(failed["status"], "failed");
    assert_eq!(failed["calls"][0]["failedIndices"], json!([1]));
    assert_eq!(
        failed["steps"][0]["call"]["items"][2]["status"],
        "not_started"
    );
    let mut args = json!({"sourceRunId":id,"checkpointId":0,"revision":1,"targetPath":"each","itemIndex":1,"preview":true});
    let preview = h.command("workflow_run_fork", &args).await.unwrap();
    assert_eq!(preview["repeatedItems"], json!([1, 2]));
    assert_eq!(preview["reusedItems"][0]["index"], 0);
    args["preview"] = json!(false);
    args["requestId"] = json!("recover");
    args["previewHash"] = preview["previewHash"].clone();
    let next = h.command("workflow_run_fork", &args).await.unwrap();
    let result = drive_until_parked(&h, next["runId"].as_str().unwrap()).await;
    assert_eq!(result["status"], "succeeded");
    assert_eq!(
        host.prompts.lock().unwrap().as_slice(),
        ["10", "20", "20", "30"]
    );
    assert_eq!(
        result["steps"][0]["call"]["items"][0]["childRunId"],
        failed["steps"][0]["call"]["items"][0]["childRunId"]
    );
    assert_eq!(
        h.command("workflow_run_get", &json!({"runId":id}))
            .await
            .unwrap()["status"],
        "failed"
    );
}

#[pioneer_postgres_test::postgres_test]
async fn multistep_calls_in_a_loop_and_a_parallel_branch_keep_independent_frames() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let bundle = json!({
        "root":{"id":"parent","inputSchema":true,"outputSchema":true,"graph":[
            {"id":"both","type":"parallel","steps":[
                {"id":"first","type":"workflow","workflowId":"child"},
                {"id":"loop","type":"loop","loopType":"dountil",
                 "step":{"id":"again","type":"workflow","workflowId":"child"},
                 "predicate":{"op":"eq","left":{"path":"inputData"},"right":{"literal":"done"}}}
            ]}
        ]},
        "workflows":[
            {"id":"child","inputSchema":true,"outputSchema":true,"graph":[
                {"id":"prepare","type":"mapping","source":{"inputData":true,"path":""}},
                {"id":"ask","type":"workflow","workflowId":"leaf"}
            ]},
            {"id":"leaf","inputSchema":true,"outputSchema":true,"graph":[
                {"id":"reply","type":"input","question":"Result?"}
            ]}
        ]
    });
    let saved = h.command("workflow_create",&json!({"formatVersion":1,"bundle":bundle,"requestId":"nest","start":{"inputData":"initial"}})).await.unwrap();
    let id = saved["runId"].as_str().unwrap();
    let mut view = drive_until_parked(&h, id).await;
    assert_eq!(view["suspensions"].as_array().unwrap().len(), 2);
    for (i, (branch, text)) in [("loop", "again"), ("first", "one"), ("loop", "done")]
        .into_iter()
        .enumerate()
    {
        let q = view["suspensions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["question"].as_str().unwrap().starts_with(branch))
            .unwrap();
        h.command("workflow_run_resume",&json!({"runId":id,"suspensionId":q["suspensionId"],"resumeData":text,"requestId":format!("nested-{i}")})).await.unwrap();
        view = drive_until_parked(&h, id).await;
    }
    assert_eq!(view["status"], "succeeded");
    assert_eq!(view["repetitions"][0]["iteration"], 2);
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(result["result"], json!({"first":"one","loop":"done"}));
}

#[tokio::test]
async fn inline_tool_approval_is_kept_on_each_item() {
    let host = Fake {
        patch: Some(Arc::new(TestPatch::default())),
        ..Default::default()
    };
    let doc = foreach_doc(
        json!({"id":"write","type":"tool","toolId":"apply_patch"}),
        3,
    );
    let plan = Plan::compile(doc, host.catalog(&origin()).await.unwrap()).unwrap();
    assert!(plan.steps[0].executable().approval.is_some());
    assert!(
        plan.check_input(&json!([{"patch":"first"},{"patch":"second"}]))
            .is_ok()
    );
    assert!(plan.check_input(&json!([{"patch":"first"},1])).is_err());
}

#[pioneer_postgres_test::postgres_test]
async fn batch_routes_twenty_changes_and_joins_out_of_order_tool_results_by_index() {
    let store = fixture_store().await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let h = client(
        &store,
        Fake {
            route_gate: Some(gate.clone()),
            ..Default::default()
        },
    );
    let item = json!({"type":"object","properties":{"ui":{"type":"boolean"},"prefs":{"type":"boolean"}},
        "required":["ui","prefs"],"additionalProperties":false});
    let bundle = json!({
        "root":{"id":"batch-checks","inputSchema":{"type":"array","items":item},
            "outputSchema":{"type":"array","items":{"type":"object"}},
            "graph":[{"type":"foreach","id":"batch","opts":{"concurrency":2},
                "step":{"type":"workflow","id":"per-change","workflowId":"select-checks"}}]},
        "workflows":[{"id":"select-checks","inputSchema":item,"outputSchema":{"type":"object"},
            "graph":[{"type":"conditional","id":"select","steps":[
                {"type":"tool","id":"contrast","toolId":"contrast-test"},
                {"type":"tool","id":"restore","toolId":"restore-test"}
            ],"predicates":[
                {"op":"eq","left":{"path":"inputData.ui"},"right":{"literal":true}},
                {"op":"eq","left":{"path":"inputData.prefs"},"right":{"literal":true}}
            ]}]}]
    });
    let input = (0..20)
        .map(|i| json!({"ui": i==0 || i%4==3,"prefs":i%2==1}))
        .collect::<Vec<_>>();
    let saved = h
        .command(
            "workflow_create",
            &json!({
                "formatVersion":1,"requestId":"route","bundle":bundle,"start":{"inputData":input}
            }),
        )
        .await
        .unwrap();
    let id = saved["runId"].as_str().unwrap();
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let worker = Worker::new(&store, h.host.clone());
    let mut released = false;
    let mut ids = BTreeSet::new();
    loop {
        let row = service::load(&store, &scope, id, "run").await.unwrap();
        let run: Run = serde_json::from_str(&row.body).unwrap();
        if let Some(group) = run.batch.groups.get("batch") {
            let frames = group
                .items
                .iter()
                .flatten()
                .map(|k| &run.batch.frames[k])
                .collect::<Vec<_>>();
            assert!(frames.iter().filter(|r| !r.status.terminal()).count() <= 2);
            if !released && frames.get(1).is_some_and(|r| r.status == Status::Succeeded) {
                assert!(!frames[0].status.terminal());
                gate.notify_one();
                released = true;
            }
            if run.status.terminal() {
                assert_eq!(run.status, Status::Succeeded);
                for (index, rid) in group.items.iter().enumerate() {
                    let rid = rid.as_ref().unwrap();
                    let address = run.batch.frames[rid].batch.address.as_ref().unwrap();
                    assert_eq!(address.index, Some(index));
                    assert_eq!(address.revision, 1);
                    assert!(ids.insert(rid.clone()));
                }
                break;
            }
        }
        assert!(run.status.active());
        worker.process(row).await.unwrap();
        tokio::task::yield_now().await;
    }
    assert!(released);
    assert_eq!(ids.len(), 20);
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    for (index, change) in input.iter().enumerate() {
        let output = &result["result"][index];
        assert_eq!(output.get("contrast").is_some(), change["ui"] == true);
        assert_eq!(output.get("restore").is_some(), change["prefs"] == true);
    }
}

#[pioneer_postgres_test::postgres_test]
async fn deep_package_validation_walks_references_and_detects_indirect_cycles() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let mut definitions = (0..=128)
        .map(|i| {
            let step = if i == 128 {
                json!({"id":"end","type":"mapping","source":{"inputData":true,"path":""}})
            } else {
                json!({"id":"call","type":"workflow","workflowId":format!("level-{}",i+1)})
            };
            json!({"id":format!("level-{i}"),"inputSchema":true,"outputSchema":true,"graph":[step]})
        })
        .collect::<Vec<_>>();
    let root = definitions.remove(0);
    let mut args = json!({"formatVersion":1, "bundle":{"root":root,"workflows":definitions}});
    let valid = h.command("workflow_validate", &args).await.unwrap();
    assert_eq!(valid["valid"], true);
    args["bundle"]["workflows"][127]["graph"][0] =
        json!({"id":"cycle","type":"workflow","workflowId":"level-1"});
    let invalid = h.command("workflow_validate", &args).await.unwrap();
    assert_eq!(invalid["issues"][0]["code"], "workflow-cycle");
    assert_eq!(
        h.command("workflow_list", &json!({})).await.unwrap()["items"],
        json!([])
    );
}

async fn timer_workflow(h: &WorkflowService, key: &str, step: Value) -> String {
    let created=h.command("workflow_create",&json!({"formatVersion":1,"requestId":key,
        "definition":{"id":key,"inputSchema":{"type":"object"},"outputSchema":{"type":"object"},"graph":[step]}})).await.unwrap();
    created["workflowId"].as_str().unwrap().into()
}

#[pioneer_postgres_test::postgres_test]
async fn webhook_deliveries_keep_the_original_body_and_do_not_share_a_run_or_publish_a_secret() {
    use pioneer_protocol::{WebhookEncoding, WebhookInput};
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let wf = timer_workflow(
        &h,
        "echo",
        json!({"id":"echo","type":"sleepUntil","date":"2000-01-01T10:00:00+03:00"}),
    )
    .await;
    let args = json!({"action":"create","workflowId":wf,"revision":1,"requestId":"bind",
        "inputData":{"repo":"example"},"trigger":{"kind":"external","source":"webhook"}});
    let binding = h.command("workflow_schedule_set", &args).await.unwrap();
    assert_eq!(
        h.command("workflow_schedule_set", &args).await.unwrap(),
        binding
    );
    let id = binding["scheduleId"].as_str().unwrap();
    assert!(
        binding["webhookUrl"]
            .as_str()
            .unwrap()
            .ends_with("/private-test-key")
    );
    let key = webhook_binding(&store, id).await.unwrap().unwrap();
    let input = WebhookInput {
        content_type: Some("application/json".into()),
        encoding: WebhookEncoding::Utf8,
        body: " {\"n\":42}\n".into(),
    };
    assert!(
        accept_webhook(&store, &*h.host, id, "wrong", &input)
            .await
            .is_err()
    );
    let (a, b) = tokio::join!(
        accept_webhook(&store, &*h.host, id, &key, &input),
        accept_webhook(&store, &*h.host, id, &key, &input)
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_ne!(a, b);
    let view = drive_until_parked(&h, &a).await;
    assert_eq!(view["status"], "succeeded");
    assert_eq!(view["trigger"]["scheduleId"], id);
    let result = h
        .command("workflow_run_result", &json!({"runId":a}))
        .await
        .unwrap();
    assert_eq!(result["result"]["repo"], "example");
    assert_eq!(result["result"]["webhook"]["body"], input.body);
    assert_eq!(result["result"]["webhook"]["json"]["n"], 42);
    let empty = WebhookInput {
        body: String::new(),
        content_type: None,
        encoding: WebhookEncoding::Utf8,
    };
    let third = accept_webhook(&store, &*h.host, id, &key, &empty)
        .await
        .unwrap();
    drive_until_parked(&h, &third).await;
    let result = h
        .command("workflow_run_result", &json!({"runId":third}))
        .await
        .unwrap();
    assert_eq!(result["result"]["webhook"]["body"], "");
    assert!(result["result"]["webhook"].get("json").is_none());
    let history = h
        .command(
            "workflow_schedule_list",
            &json!({"scheduleId":id,"view":"history"}),
        )
        .await
        .unwrap();
    assert_eq!(history["items"].as_array().unwrap().len(), 3);
    assert!(!history.to_string().contains("private-test-key"));
    assert!(!history.to_string().contains("body"));
    let list = h
        .command("workflow_schedule_list", &json!({"workflowId":wf}))
        .await
        .unwrap();
    assert_eq!(list["items"][0]["runCount"], 3);
    assert!(!list.to_string().contains("private-test-key"));
    let scope = h
        .host
        .authorize(&h.origin, "workflow_schedule_list")
        .await
        .unwrap();
    for kind in ["receipt", "trigger"] {
        for row in store
            .workflow_history(&scope, kind, Some(&wf), "")
            .await
            .unwrap()
        {
            assert!(!row.body.contains("private-test-key"));
        }
    }
    for (i, action) in ["pause", "resume", "delete"].iter().enumerate() {
        let reply = h
            .command(
                "workflow_schedule_set",
                &json!({"action":action,"workflowId":wf,
            "scheduleId":id,"expectedGeneration":i+1,"requestId":action}),
            )
            .await
            .unwrap();
        if *action == "resume" {
            assert_eq!(reply["webhookUrl"], binding["webhookUrl"]);
        } else {
            assert!(
                accept_webhook(&store, &*h.host, id, &key, &empty)
                    .await
                    .is_err()
            );
        }
    }
    assert!(webhook_binding(&store, id).await.unwrap().is_none());
}

#[pioneer_postgres_test::postgres_test]
async fn viewer_only_shows_calendar_details_for_the_requested_revision() {
    use pioneer_protocol::{WorkflowOverlapPolicy as Policy, WorkflowTimer};
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let step = json!({"type":"sleep","id":"wait","duration":0});
    let wf = timer_workflow(&h, "calendar-view", step).await;
    let scope = h
        .host
        .authorize(&h.origin, "workflow_schedule_set")
        .await
        .unwrap();
    let mut args = json!({"workflowId":wf, "revision":1, "requestId":"every", "action":"create",
        "trigger":{"kind":"interval","intervalSeconds":1800},
        "inputData":{"private":"hidden-input"}, "metadata":{"title":"Scan","note":"hidden-note"}});
    let first = h.command("workflow_schedule_set", &args).await.unwrap();
    args["requestId"] = json!("daily");
    args["trigger"] = json!({"kind":"cron","cronExpr":"0 2 * * *","timezone":"Europe/Moscow"});
    args["overlapPolicy"] = json!("queue_latest");
    args["metadata"] = json!({});
    h.command("workflow_schedule_set", &args).await.unwrap();
    h.command("workflow_update",&json!({"workflowId":wf,"formatVersion":1,"requestId":"edit","expectedRevision":1,
        "definition":{"id":"calendar-view","inputSchema":{"type":"object"},"outputSchema":{"type":"object"},
        "graph":[{"type":"sleep","id":"wait","duration":100}]}})).await.unwrap();
    let latest = service::workflow_snapshot(&store, &scope, &wf, 2)
        .await
        .unwrap();
    assert!(latest.schedules.is_empty());
    let old = service::workflow_snapshot(&store, &scope, &wf, 1)
        .await
        .unwrap();
    assert_eq!(old.schedules.len(), 2);
    assert!(!serde_json::to_string(&old).unwrap().contains("hidden-"));
    assert!(
        old.schedules
            .iter()
            .any(|s| s.title.as_deref() == Some("Scan")
                && matches!(
                    &s.timer,
                    WorkflowTimer::Interval {
                        seconds: 1800,
                        overlap: Policy::Skip
                    }
                ))
    );
    assert!(old.schedules.iter().any(|s| matches!(&s.timer, WorkflowTimer::Cron{
        expression,timezone,overlap:Policy::QueueLatest} if timezone=="Europe/Moscow" && expression=="0 2 * * *")));
    h.command(
        "workflow_schedule_set",
        &json!({"action":"delete","requestId":"remove",
        "workflowId":wf,"scheduleId":first["scheduleId"],"expectedGeneration":1}),
    )
    .await
    .unwrap();
    let remaining = triggers::viewer_schedules(&store, &scope, &wf, 1)
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert!(remaining[0].title.is_none());
}

#[pioneer_postgres_test::postgres_test]
async fn schedule_cas_survives_restart_and_keeps_the_pinned_revision_and_absolute_deadline() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let wf = timer_workflow(
        &h,
        "delayed",
        json!({"id":"pause","type":"sleep","duration":300000}),
    )
    .await;
    let binding = h
        .command(
            "workflow_schedule_set",
            &json!({"action":"create","workflowId":wf,"revision":1,
        "requestId":"once","trigger":{"kind":"scheduled_at","scheduledAt":1}}),
        )
        .await
        .unwrap();
    let id = binding["scheduleId"].as_str().unwrap();
    let scope = h
        .host
        .authorize(&h.origin, "workflow_schedule_set")
        .await
        .unwrap();
    let snapshot = service::load(&store, &scope, id, "trigger").await.unwrap();
    h.command("workflow_update",&json!({"workflowId":wf,"formatVersion":1,"requestId":"edit","expectedRevision":1,
         "definition":{"id":"delayed","inputSchema":{"type":"object"},"outputSchema":{"type":"object"},
         "graph":[{"id":"pause","type":"sleep","duration":0}]}})).await.unwrap();
    for _ in 0..2 {
        Worker::new(&store, h.host.clone())
            .process(snapshot.clone())
            .await
            .unwrap();
    }
    let query = json!({"scheduleId":id,"view":"history"});
    let history = h.command("workflow_schedule_list", &query).await.unwrap();
    assert_eq!(history["items"].as_array().unwrap().len(), 1);
    let run = history["items"][0]["runId"].as_str().unwrap();
    let current = drive_until_parked(&h, run).await;
    assert_eq!(current["revision"], 1);
    assert_eq!(current["status"], "running");
    assert!(current["wakeAtMs"].as_u64().unwrap() > execution::now_ms());
    let replayed = drive_until_parked(&h, run).await;
    assert_eq!(replayed["wakeAtMs"], current["wakeAtMs"]);
    assert_eq!(replayed["sequence"], current["sequence"]);
    assert_eq!(
        h.command("workflow_schedule_list", &json!({"scheduleId":id}))
            .await
            .unwrap()["state"],
        "finished"
    );
    h.command(
        "workflow_run_cancel",
        &json!({"runId":run,"requestId":"cancel"}),
    )
    .await
    .unwrap();
    let cancelled = drive_until_parked(&h, run).await;
    assert_eq!(cancelled["status"], "cancelled");
    assert!(cancelled.get("wakeAtMs").is_none());
    assert_eq!(
        h.command("workflow_schedule_list", &query).await.unwrap()["items"][0]["runStatus"],
        "cancelled"
    );
}

#[pioneer_postgres_test::postgres_test]
async fn workflow_subscription_reads_each_source_once_and_stops_feedback() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let step = json!({"id":"echo","type":"sleep","duration":0});
    let a = timer_workflow(&h, "source-a", step.clone()).await;
    let b = timer_workflow(&h, "source-b", step.clone()).await;
    let target = timer_workflow(&h, "target", step).await;
    let scope = h
        .host
        .authorize(&h.origin, "workflow_schedule_set")
        .await
        .unwrap();
    let sub=h.command("workflow_schedule_set",&json!({"workflowId":target,"revision":1,"requestId":"follow",
        "action":"create","trigger":{"kind":"workflow_events","workflowIds":[a,b,target],"events":["succeeded"]}})).await.unwrap();
    let sid = sub["scheduleId"].as_str().unwrap();
    for wf in [&a, &b] {
        let run = h
            .command(
                "workflow_run",
                &json!({"workflowId":wf,"revision":1,"requestId":wf,"inputData":{}}),
            )
            .await
            .unwrap();
        assert_eq!(
            drive_until_parked(&h, run["runId"].as_str().unwrap()).await["status"],
            "succeeded"
        );
    }
    let worker = Worker::new(&store, h.host.clone());
    let snapshot = service::load(&store, &scope, sid, "trigger").await.unwrap();
    worker.process(snapshot.clone()).await.unwrap();
    worker.process(snapshot).await.unwrap();
    let query = json!({"scheduleId":sid,"view":"history"});
    let history = h.command("workflow_schedule_list", &query).await.unwrap();
    let events = history["items"].as_array().unwrap();
    assert_eq!(events.len(), 2);
    assert_ne!(events[0]["sourceWorkflowId"], events[1]["sourceWorkflowId"]);
    for event in events {
        let run = event["runId"].as_str().unwrap();
        drive_until_parked(&h, run).await;
        let value = h
            .command("workflow_run_result", &json!({"runId":run}))
            .await
            .unwrap();
        assert_eq!(
            value["result"]["event"]["workflowId"],
            event["sourceWorkflowId"]
        );
    }
    for _ in 0..3 {
        worker
            .process(service::load(&store, &scope, sid, "trigger").await.unwrap())
            .await
            .unwrap();
    }
    let list = h.command("workflow_schedule_list", &query).await.unwrap();
    assert_eq!(list["items"].as_array().unwrap().len(), 4);
    assert_eq!(list["items"][0]["reason"], "event_feedback");
    assert_eq!(
        h.command("workflow_schedule_list", &json!({"scheduleId":sid}))
            .await
            .unwrap()["runCount"],
        2
    );
}

#[pioneer_postgres_test::postgres_test]
async fn independent_triggers_keep_their_deadlines_and_recheck_permission_before_publication() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let wf = timer_workflow(
        &h,
        "monitor",
        json!({"id":"ready","type":"sleep","duration":0}),
    )
    .await;
    let scope = h
        .host
        .authorize(&h.origin, "workflow_schedule_set")
        .await
        .unwrap();
    let upcoming = execution::now_ms() / 1000 + 3600;
    let interval = h
        .command(
            "workflow_schedule_set",
            &json!({"workflowId":wf,"revision":1,"action":"create","requestId":"clock",
        "trigger":{"kind":"interval","intervalSeconds":60,"intervalAnchorAt":upcoming}}),
        )
        .await
        .unwrap();
    let once = h
        .command(
            "workflow_schedule_set",
            &json!({"workflowId":wf,"revision":1,"action":"create","requestId":"once",
        "trigger":{"kind":"scheduled_at","scheduledAt":1}}),
        )
        .await
        .unwrap();
    assert_ne!(interval["scheduleId"], once["scheduleId"]);
    let update = json!({"workflowId":wf,"action":"update","requestId":"new-input","expectedGeneration":1,
        "scheduleId":interval["scheduleId"],"inputData":{"check":2}});
    let edited = h.command("workflow_schedule_set", &update).await.unwrap();
    assert_eq!(edited["nextFireAt"], upcoming);
    let paused = h
        .command(
            "workflow_schedule_set",
            &json!({"workflowId":wf,"action":"pause","requestId":"stop-clock",
        "scheduleId":interval["scheduleId"],"expectedGeneration":2}),
        )
        .await
        .unwrap();
    assert!(paused["nextFireAt"].is_null());
    let denied = client(
        &store,
        Fake {
            hide_tasks: true,
            ..Default::default()
        },
    );
    let id = once["scheduleId"].as_str().unwrap();
    Worker::new(&store, denied.host.clone())
        .process(service::load(&store, &scope, id, "trigger").await.unwrap())
        .await
        .unwrap();
    let history = h
        .command(
            "workflow_schedule_list",
            &json!({"scheduleId":id,"view":"history"}),
        )
        .await
        .unwrap();
    assert_eq!(history["items"][0]["outcome"], "access_denied");
    assert!(history["items"][0]["runId"].is_null());
    let view = h
        .command("workflow_get", &json!({"workflowId":wf,"view":"summary"}))
        .await
        .unwrap();
    assert_eq!(view["schedules"]["items"].as_array().unwrap().len(), 2);
    assert!(
        h.command("workflow_list", &json!({"workflowId":wf}))
            .await
            .unwrap()["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn context_is_data_and_only_explicit_mappings_cross_the_step_boundary() {
    let plan =
        Plan::parse(parse_json(include_bytes!("../examples/classify.json")).unwrap()).unwrap();
    let mut data = context::RunData::new("triage");
    assert!(
        data.configure(&plan, &json!({"requestContext":{},"initialState":{}}), None)
            .is_err()
    );
    assert!(
        data.configure(
            &plan,
            &json!({"requestContext":{"project":"P"},"initialState":{"reviews":false}}),
            None
        )
        .is_err()
    );
    data.configure(&plan,&json!({"requestContext":{"project":"P","systemContext":{"trigger":{"kind":"fake"}},"private":"hidden"},"initialState":{"reviews":[]}}),None).unwrap();
    data.base = json!({"trigger":{"kind":"manual"}});
    let context = data.lookup("triage-report");
    let Op::Map(map) = &plan.steps[0].local.as_ref().unwrap().op else {
        panic!()
    };
    let selected = graph::map_context(
        map,
        &json!({"message":"offline","extra":5}),
        &[],
        None,
        Some(&context),
    )
    .unwrap();
    assert_eq!(selected, json!({"message":"offline","project":"P"}));
    assert_eq!(context["systemContext"]["trigger"]["kind"], "manual");
    let pred = json!({"op":"eq","left":{"requestContextPath":"project"},"right":{"literal":"P"}});
    let mut ctx = plan.predicate_context(&selected, &[], None);
    ctx.extra = Some(&context);
    assert!(ctx.matches(&pred));
    assert!(!plan.summary().to_string().contains("hidden"));
}

#[pioneer_postgres_test::postgres_test]
async fn classifier_retries_with_fresh_attempt_input_and_records_one_state_change() {
    let store = fixture_store().await;
    let host = Arc::new(Fake::default());
    let h = WorkflowService {
        store: store.clone(),
        host: host.clone(),
        allowed: commands(),
        origin: origin(),
    };
    let mut doc = parse_json(include_bytes!("../examples/classify.json")).unwrap();
    doc["graph"][0]["retries"] = json!(1);
    doc["graph"][0]["inputMapping"]["mapConfig"]["attempt"] =
        json!({"systemContextPath":"step.attempt"});
    let command = json!({"requestId":"classify","formatVersion":1,"definition":doc,"start":{"inputData":{"message":"offline"},"requestContext":{"project":"P","hidden":true},"initialState":{"reviews":[]}}});
    let first = h.command("workflow_create", &command).await.unwrap();
    let rid = first["runId"].as_str().unwrap();
    let scope = host.authorize(&h.origin, "workflow_run_get").await.unwrap();
    let worker = Worker::new(&store, host.clone());
    for _ in 0..40 {
        let row = service::load(&store, &scope, rid, "run").await.unwrap();
        if !row.active {
            break;
        }
        worker.process(row).await.unwrap();
        tokio::task::yield_now().await;
    }
    let result = h
        .command("workflow_run_result", &json!({"runId":rid}))
        .await
        .unwrap();
    assert_eq!(result["result"]["trigger"], "manual");
    let reviews = result["result"]["reviews"].as_array().unwrap();
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0]["answers"]["severity"]["score"], 1.5);
    assert_eq!(reviews[0]["answers"]["dataLoss"], json!({"type":"refusal"}));
    assert_eq!(reviews[0]["usage"]["totalTokens"], 42);
    assert_eq!(
        h.command("workflow_create", &command).await.unwrap()["runId"],
        rid
    );
    assert!(host.prompts.lock().unwrap().is_empty());
    let calls = host.decisions.lock().unwrap();
    assert_eq!(calls.len(), 2);
    for (i, call) in calls.iter().enumerate() {
        assert_eq!(call["native"], "system_one");
        assert_eq!(call["coordinates"]["attempt"], i + 1);
        assert_eq!(
            call["input"],
            json!({"project":"P","message":"offline","attempt":i+1})
        );
    }
}

#[pioneer_postgres_test::postgres_test]
async fn parallel_state_is_merged_by_declaration_and_fork_reuses_one_sibling_once() {
    let doc = json!({"id":"state-join","inputSchema":true,"outputSchema":true,"graph":[
        {"id":"both","type":"parallel","steps":[
            {"id":"left","type":"state","action":"append","path":"seen","inputMapping":{"id":"mapLeft","type":"mapping","source":{"value":"A"}}},
            {"id":"right","type":"state","action":"append","path":"seen","inputMapping":{"id":"mapRight","type":"mapping","source":{"value":"B"}}}
        ]},{"id":"result","type":"mapping","source":{"statePath":"seen"}}
    ]});
    let (h, _, rid) = setup_run(doc, json!({}), &[]).await;
    assert_eq!(drive_until_parked(&h, &rid).await["status"], "succeeded");
    let result = h
        .command("workflow_run_result", &json!({"runId":rid}))
        .await
        .unwrap();
    assert_eq!(result["result"], json!(["A", "B"]));
    let mut args = json!({"sourceRunId":rid,"checkpointId":0,"targetPath":"left","revision":1,"preview":true,"overrides":{"inputData":"C"}});
    let preview = h.command("workflow_run_fork", &args).await.unwrap();
    args.as_object_mut().unwrap().remove("preview");
    args["previewHash"] = preview["previewHash"].clone();
    args["requestId"] = json!("fork");
    let fork = h.command("workflow_run_fork", &args).await.unwrap();
    let id = fork["runId"].as_str().unwrap();
    assert_eq!(drive_until_parked(&h, id).await["status"], "succeeded");
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(result["result"], json!(["C", "B"]));
}

#[pioneer_postgres_test::postgres_test]
async fn shared_classifier_pins_questions_without_executing_an_extra_workflow() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let sample = parse_json(include_bytes!("../examples/classify.json")).unwrap();
    let mut resource = json!({"id":"shared","inputSchema":true,"outputSchema":true,
        "graph":[{"type":"classifier","id":"evaluate","questions":sample["graph"][0]["questions"]}]});
    let saved = h
        .command(
            "workflow_create",
            &json!({"formatVersion":1,"definition":resource,"requestId":"save-resource"}),
        )
        .await
        .unwrap();
    let key = &saved["workflowId"];
    let catalog = h
        .command(
            "workflow_catalog",
            &json!({"kind":"classifiers","ids":[key]}),
        )
        .await
        .unwrap();
    assert_eq!(&catalog["classifiers"][0]["classifierId"], key);
    let parent = json!({"id":"consumer","inputSchema":true,"outputSchema":true,
        "graph":[{"type":"classifier","id":"review","classifierId":key,"revision":1}]});
    let head = h
        .command(
            "workflow_create",
            &json!({"formatVersion":1,"definition":parent,"requestId":"save-consumer"}),
        )
        .await
        .unwrap();
    resource["graph"][0]["questions"]["component"]["instructions"] = json!("New question");
    h.command(
        "workflow_update",
        &json!({"formatVersion":1,"workflowId":key,"expectedRevision":1,
        "definition":resource,"requestId":"update-resource"}),
    )
    .await
    .unwrap();
    let scope = h.host.authorize(&h.origin, "workflow_get").await.unwrap();
    let plan = service::definition(&store, &scope, head["workflowId"].as_str().unwrap(), 1)
        .await
        .unwrap();
    let Op::Classifier(config) = &plan.steps[0].op else {
        panic!()
    };
    assert_eq!(config["revision"], 1);
    assert_eq!(config["questions"], sample["graph"][0]["questions"]);
    assert!(plan.invoked_slots(None).is_empty());
}

#[pioneer_postgres_test::postgres_test]
async fn named_foreach_maps_each_input_before_context_and_merges_in_index_order() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let bundle = json!({
        "root":{"id":"reports","inputSchema":{"type":"array","items":{"type":"string"}},"outputSchema":true,"graph":[
            {"id":"items","type":"foreach","opts":{"concurrency":2},"step":{
                "id":"process","type":"workflow","workflowId":"child",
                "inputMapping":{"id":"item","type":"mapping","mapConfig":{
                    "message":{"inputData":true,"path":""},"index":{"systemContextPath":"step.itemIndex"},
                    "project":{"requestContextPath":"project"}
                }},
                "requestContext":{"inputData":true,"path":"project"},
                "initialState":{"value":{"seen":[]}}
            }},
            {"id":"result","type":"mapping","source":{"statePath":"seen"}}
        ]},
        "workflows":[{"id":"child","inputSchema":{"type":"object"},"outputSchema":true,
            "requestContextSchema":{"type":"string"},"graph":[
                {"id":"record","type":"state","action":"append","path":"seen",
                "inputMapping":{"id":"select","type":"mapping","mapConfig":{
                    "index":{"inputData":true,"path":"index"},"message":{"inputData":true,"path":"message"},
                    "context":{"requestContextPath":""},"trigger":{"systemContextPath":"trigger.kind"}
                }}}
            ]}]
    });
    let saved=h.command("workflow_create",&json!({"formatVersion":1,"bundle":bundle,"requestId":"nested-context",
        "start":{"inputData":["B","A"],"requestContext":{"project":"P","unrelated":true},"initialState":{"seen":[]}}})).await.unwrap();
    let id = saved["runId"].as_str().unwrap();
    assert_eq!(drive_until_parked(&h, id).await["status"], "succeeded");
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(
        result["result"],
        json!([
            {"index":0,"message":"B","context":"P","trigger":"manual"},
            {"index":1,"message":"A","context":"P","trigger":"manual"}
        ])
    );
}

#[pioneer_postgres_test::postgres_test]
async fn event_stream_reconnects_at_the_last_delivered_event_and_detects_stale_pages() {
    let doc = json!({"id":"pages","inputSchema":true,"outputSchema":true,
        "graph":(0..16).map(|i|json!({"type":"mapping","id":format!("copy{i}"),"source":{"inputData":true,"path":""}})).collect::<Vec<_>>()});
    let (h, _, id) = setup_run(doc, json!("private payload"), &[]).await;
    let before = h
        .command(
            "workflow_run_get",
            &json!({"runId":id,"view":"steps","pageSize":2}),
        )
        .await
        .unwrap();
    assert_eq!(before["steps"].as_array().unwrap().len(), 2);
    let done = drive_until_parked(&h, &id).await;
    let mut cursor = 0;
    let mut seen = vec![];
    loop {
        let page = h
            .command(
                "workflow_run_wait",
                &json!({"runId":id,"mode":"events","afterSequence":cursor,"pageSize":13}),
            )
            .await
            .unwrap();
        assert_eq!(page["resetRequired"], false);
        assert_eq!(page["sequence"], done["sequence"]);
        assert!(!page.to_string().contains("private payload"));
        for e in page["events"].as_array().unwrap() {
            assert_eq!(e["runId"], id);
            assert!(e["kind"].is_string());
            seen.push(e["sequence"].as_i64().unwrap());
        }
        cursor = page["throughSequence"].as_i64().unwrap();
        if page["nextCursor"].is_null() {
            break;
        }
        assert_eq!(page["nextCursor"], cursor.to_string());
    }
    assert_eq!(seen, (1..=17).collect::<Vec<_>>());
    let reset = h
        .command(
            "workflow_run_get",
            &json!({"runId":id,"view":"diagnostics","cursor":before["nextCursor"],"pageSize":2}),
        )
        .await
        .unwrap();
    assert_eq!(reset["resetRequired"], true);
    assert_eq!(reset["steps"][0]["id"], "copy0");
    assert_eq!(reset["diagnostics"]["checkpointId"], 16);
    let gap = h
        .command(
            "workflow_run_wait",
            &json!({"runId":id,"mode":"events","afterSequence":999}),
        )
        .await
        .unwrap();
    assert_eq!(gap["resetRequired"], true);
    assert_eq!(gap["throughSequence"], done["sequence"]);
    assert_eq!(gap["events"], json!([]));
}

#[pioneer_postgres_test::postgres_test]
async fn one_resume_wins_a_step_boundary_and_a_stale_worker_cannot_replace_it() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let doc = json!({"id":"debug","inputSchema":true,"outputSchema":true,
        "graph":[{"type":"mapping","id":"one","source":{"inputData":true,"path":""}},
        {"type":"mapping","id":"two","source":{"inputData":true,"path":""}},
        {"type":"mapping","id":"three","source":{"inputData":true,"path":""}}]});
    let first=h.command("workflow_create",&json!({"requestId":"debug","formatVersion":1,"definition":doc,"start":{"perStep":true,"inputData":12}})).await.unwrap();
    let id = first["runId"].as_str().unwrap();
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let stale = service::load(&store, &scope, id, "run").await.unwrap();
    let paused = drive_until_parked(&h, id).await;
    assert_eq!(paused["stopReason"], "per_step");
    assert_eq!(paused["checkpointId"], 1);
    let req = |key: &str| json!({"runId":id,"requestId":key,"expectedSequence":paused["sequence"],"perStep":true});
    let a = req("first");
    let b = req("second");
    let (left, right) = tokio::join!(
        h.command("workflow_run_resume", &a),
        h.command("workflow_run_resume", &b)
    );
    let (winner, loser, key) = match (left, right) {
        (Ok(v), Err(e)) => (v, e, a),
        (Err(e), Ok(v)) => (v, e, b),
        _ => panic!("expected one successful compare-and-swap"),
    };
    assert_eq!(loser.to_string(), "sequence_conflict");
    assert_eq!(
        winner,
        h.command("workflow_run_resume", &key).await.unwrap()
    );
    Worker::new(&store, h.host.clone())
        .process(stale)
        .await
        .unwrap();
    let next = drive_until_parked(&h, id).await;
    assert_eq!(next["status"], "paused");
    assert_eq!(next["checkpointId"], 2);
    assert_eq!(next["sequence"], winner["sequence"].as_i64().unwrap() + 1);
    h.command("workflow_run_resume",&json!({"runId":id,"requestId":"finish","perStep":false,"expectedSequence":next["sequence"]})).await.unwrap();
    assert_eq!(drive_until_parked(&h, id).await["status"], "succeeded");
}

#[pioneer_postgres_test::postgres_test]
async fn guards_stop_before_side_effects_and_bail_returns_the_checked_input() {
    for (kind, hit, expected) in [
        ("bail", true, "succeeded"),
        ("tripwire", true, "tripwire"),
        ("tripwire", false, "suspended"),
    ] {
        let doc = json!({"id":"guard","inputSchema":true,"outputSchema":true,"graph":[
            {"type":kind,"id":"stop","predicate":{"op":"truthy","value":{"path":"inputData.stop"}}},
            {"type":"input","id":"ask","question":"Continue?"}]});
        let (h, _, id) = setup_run(doc, json!({"stop":hit}), &[]).await;
        let view = drive_until_parked(&h, &id).await;
        assert_eq!(view["status"], expected);
        if hit {
            assert_eq!(view["stopReason"], kind);
            assert!(view["suspensions"].as_array().unwrap().is_empty());
        }
        if kind == "bail" {
            assert_eq!(view["steps"][1]["status"], "skipped");
            let result = h
                .command("workflow_run_result", &json!({"runId":id}))
                .await
                .unwrap();
            assert_eq!(result["result"], json!({"stop":true}));
        }
    }
}

#[pioneer_postgres_test::postgres_test]
async fn clone_rebinds_pinned_children_and_exports_a_validatable_package() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let bundle = json!({"root":{"id":"flow","inputSchema":true,"outputSchema":true,"graph":[
        {"id":"call","type":"workflow","workflowId":"helper"}]},
        "workflows":[{"id":"helper","inputSchema":true,"outputSchema":true,"graph":[
        {"id":"copy","type":"mapping","source":{"inputData":true,"path":""}}]}]});
    let saved = h
        .command(
            "workflow_create",
            &json!({"formatVersion":1,"requestId":"source","bundle":bundle}),
        )
        .await
        .unwrap();
    let id = &saved["workflowId"];
    let export = h
        .command(
            "workflow_get",
            &json!({"workflowId":id,"view":"export","revision":1}),
        )
        .await
        .unwrap();
    assert_eq!(export["bundle"], bundle);
    let check = h
        .command(
            "workflow_validate",
            &json!({"formatVersion":1,"bundle":export["bundle"]}),
        )
        .await
        .unwrap();
    assert_eq!(check["valid"], true);
    let args =
        json!({"formatVersion":1,"cloneFrom":{"workflowId":id,"revision":1},"requestId":"clone"});
    let copy = h.command("workflow_create", &args).await.unwrap();
    assert_eq!(copy, h.command("workflow_create", &args).await.unwrap());
    assert_ne!(copy["workflowId"], *id);
    assert_ne!(
        copy["bundle"][0]["workflowId"],
        saved["bundle"][0]["workflowId"]
    );
    let mut changed = bundle["root"].clone();
    changed["description"] = json!("updated");
    h.command("workflow_update",&json!({"workflowId":id,"formatVersion":1,"requestId":"edit","expectedRevision":1,"definition":changed})).await.unwrap();
    let diff = h
        .command(
            "workflow_get",
            &json!({"workflowId":id,"view":"compare","revision":1,"otherRevision":2}),
        )
        .await
        .unwrap();
    assert_eq!(diff["comparison"]["changedPaths"], json!(["/description"]));
    assert_eq!(diff["comparison"]["changedDependencies"], json!([]));
}

#[pioneer_postgres_test::postgres_test]
async fn nested_replay_preserves_a_completed_item_and_replaces_only_the_selected_wait() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let bundle = json!({
        "root":foreach_doc(json!({"type":"workflow","id":"collect","workflowId":"child"}),2),
        "workflows":[{"id":"child","inputSchema":true,"outputSchema":true,"graph":[
            {"type":"input","id":"prefix","question":"Name?"},
            {"type":"workflow","id":"call","workflowId":"leaf"}]},
            {"id":"leaf","inputSchema":true,"outputSchema":true,"graph":[
            {"type":"input","id":"answer","question":"Confirm name?"}]}]
    });
    let first=h.command("workflow_create",&json!({"formatVersion":1,"requestId":"nested","bundle":bundle,"start":{"inputData":[1,2]}})).await.unwrap();
    let id = first["runId"].as_str().unwrap();
    let mut v = drive_until_parked(&h, id).await;

    let disconnected = v["sequence"].as_i64().unwrap();
    for (i, answer) in ["a", "b", "kept"].iter().enumerate() {
        let q = v["suspensions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|q| {
                if i < 2 {
                    q["address"]["index"] == i
                } else {
                    q["address"]["parentRunId"] == v["steps"][0]["call"]["items"][0]["childRunId"]
                }
            })
            .unwrap();
        h.command("workflow_run_resume",&json!({"runId":id,"requestId":format!("fill{i}"),"suspensionId":q["suspensionId"],"resumeData":answer})).await.unwrap();
        v = drive_until_parked(&h, id).await;
    }
    assert_eq!(v["suspensions"].as_array().unwrap().len(), 1);
    let leaf = &v["suspensions"][0]["childRunId"];
    let resumed = h
        .command(
            "workflow_run_wait",
            &json!({
                "runId":id,"mode":"events","afterSequence":disconnected,"timeoutMs":0
            }),
        )
        .await
        .unwrap();
    assert_eq!(resumed["throughSequence"], v["sequence"]);
    assert_eq!(resumed["events"][0]["sequence"], disconnected + 1);
    assert_eq!(resumed["suspensions"], v["suspensions"]);
    let child_events = h
        .command(
            "workflow_run_get",
            &json!({
                "runId":leaf,"view":"events","afterSequence":disconnected
            }),
        )
        .await
        .unwrap();
    assert_eq!(child_events["throughSequence"], v["sequence"]);
    assert!(
        child_events["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| &e["childRunId"] == leaf)
    );
    let mut args = json!({"sourceRunId":id,"childRunId":leaf,"revision":1,"targetPath":"answer","checkpointId":0,"overrides":{"resumeData":"revised"},"preview":true});
    let p = h.command("workflow_run_fork", &args).await.unwrap();
    assert_eq!(p["valid"], true);
    assert_eq!(p["nested"][0]["reusedSteps"], json!(["prefix"]));
    assert_eq!(p["reusedItems"][0]["index"], 0);
    args["requestId"] = json!("replay");
    args["preview"] = json!(false);
    args["previewHash"] = p["previewHash"].clone();
    let replay = h.command("workflow_run_fork", &args).await.unwrap();
    let new_id = replay["runId"].as_str().unwrap();
    let done = drive_until_parked(&h, new_id).await;
    assert_eq!(done["status"], "succeeded");
    assert_eq!(
        done["steps"][0]["call"]["items"][0]["childRunId"],
        v["steps"][0]["call"]["items"][0]["childRunId"]
    );
    let value = h
        .command("workflow_run_result", &json!({"runId":new_id}))
        .await
        .unwrap();
    assert_eq!(value["result"], json!(["kept", "revised"]));
    let child = &done["steps"][0]["call"]["items"][1]["childRunId"];
    let inherited = h
        .command(
            "workflow_run_result",
            &json!({"runId":child,"stepPath":"prefix"}),
        )
        .await
        .unwrap();
    assert_eq!(inherited["result"], "b");
    let unchanged = h
        .command("workflow_run_get", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(unchanged["sequence"], v["sequence"]);
    assert_eq!(unchanged["suspensions"], v["suspensions"]);
}

#[test]
fn ordered_mapping_selects_a_whole_branch_before_reading_the_path() {
    let mut doc = json!({"id":"first","metadata":{"team":"ops"},"inputSchema":true,"outputSchema":true,"graph":[
        {"id":"gate","type":"conditional","steps":[
            {"id":"a","type":"sleep","duration":0},{"id":"b","type":"sleep","duration":0}
        ],"predicates":[{"op":"exists","path":"inputData.a"},{"op":"exists","path":"inputData.b"}]},
        {"id":"read","type":"mapping","metadata":{"v":1},"mapConfig":{
            "pick":{"step":["b","a"],"path":""},"text":{"template":"A${initData.note}B"}}}
    ]});
    let plan = Plan::parse(doc.clone()).unwrap();
    assert_eq!(serde_json::to_value(&plan.doc).unwrap(), doc);
    assert_eq!(plan.summary()["metadata"]["team"], "ops");
    assert_eq!(plan.summary()["stepMetadata"]["read"]["v"], 1);
    assert_eq!(
        plan.summary()["finalOutput"],
        plan.summary()["stepOutputs"]["read"]
    );
    let Op::Map(map) = &plan.steps[1].op else {
        panic!()
    };
    for v in [json!(false), json!(0), json!(""), json!({})] {
        let value = graph::mapping(map, &json!({"note":null}), &[json!({"a":42,"b":v})]).unwrap();
        assert_eq!(value, json!({"pick":v,"text":"AB"}));
    }
    for joined in [json!({"a":1}), json!({"a":1,"b":null})] {
        assert_eq!(
            graph::mapping(map, &json!({"note":null}), &[joined]).unwrap()["pick"],
            1
        );
    }
    assert!(graph::mapping(map, &json!({"note":null}), &[json!({})]).is_err());
    doc["graph"][1]["mapConfig"]["pick"]["path"] = json!("key");
    let plan = Plan::parse(doc.clone()).unwrap();
    let Op::Map(map) = &plan.steps[1].op else {
        panic!()
    };
    assert!(
        graph::mapping(
            map,
            &json!({"note":null}),
            &[json!({"a":{"key":42},"b":{}})]
        )
        .is_err()
    );
    for invalid in [json!([]), json!(["b", "later"]), json!("b")] {
        doc["graph"][1]["mapConfig"]["pick"]["step"] = invalid;
        assert!(Plan::parse(doc.clone()).is_err());
    }
}

#[pioneer_postgres_test::postgres_test]
async fn draft_reports_independent_issues_without_echoing_template_text() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let result = h
        .command(
            "workflow_validate",
            &json!({"formatVersion":1,"definition":{
            "id":"invalid","inputSchema":true,"outputSchema":true,"graph":[
              {"id":"bad","type":"mapping","source":{"template":"private {{inputData.note}}"}},
              {"id":"later","type":"input","question":"Answer","resumeLabel":"  "}
            ]}}),
        )
        .await
        .unwrap();
    assert_eq!(result["valid"], false);
    assert_eq!(result["issues"][0]["code"], "invalid-template");
    assert!(result["issues"][0]["suggestion"].is_string());
    assert_eq!(result["issues"][1]["path"], "graph.1.resumeLabel");
    assert!(!result.to_string().contains("private"));
    assert!(store.workflow_frontier().await.unwrap().is_none());
}

#[pioneer_postgres_test::postgres_test]
async fn labeled_resume_preserves_committed_state_and_tripwire_details() {
    let doc = json!({"id":"gate","inputSchema":true,"outputSchema":true,"graph":[
        {"type":"state","id":"save","action":"set","path":"saved"},
        {"type":"input","id":"confirm","question":"Stop?","resumeLabel":"decision","resumeSchema":{"type":"boolean"}},
        {"type":"tripwire","id":"stop","reason":"limit","processorId":"guard","retry":true,"metadata":{"n":2},
            "predicate":{"op":"truthy","value":{"path":"inputData"}}},
        {"type":"input","id":"never","question":"Should not run"}
    ]});
    let (h, _, id) = setup_run(doc, json!(42), &[]).await;
    let parked = drive_until_parked(&h, &id).await;
    assert_eq!(parked["suspensions"][0]["resumeLabel"], "decision");
    assert!(parked.get("state").is_none());
    let read = json!({"runId":id,"includeState":true});
    assert_eq!(
        h.command("workflow_run_get", &read).await.unwrap()["state"]["saved"],
        42
    );
    let mut limited = client(&h.store, Fake::default());
    limited.allowed.retain(|op| op != "workflow_run_result");
    assert!(limited.command("workflow_run_get", &read).await.is_err());
    let args =
        json!({"runId":id,"requestId":"decision","resumeLabel":"decision","resumeData":true});
    let mut both = args.clone();
    both["suspensionId"] = parked["suspensions"][0]["suspensionId"].clone();
    assert!(h.command("workflow_run_resume", &both).await.is_err());
    h.command("workflow_run_resume", &args).await.unwrap();
    let done = drive_until_parked(&h, &id).await;
    assert_eq!(done["status"], "tripwire");
    assert_eq!(
        done["tripwire"],
        json!({"reason":"limit","stepId":"stop","processorId":"guard","retry":true,"metadata":{"n":2}})
    );
    assert_eq!(done["steps"][2]["tripwire"], done["tripwire"]);
    assert!(done["suspensions"].as_array().unwrap().is_empty());
    let result = h.command("workflow_run_result", &read).await.unwrap();
    assert_eq!(result["state"], json!({"saved":42}));
    assert_eq!(result["tripwire"], done["tripwire"]);
}

#[pioneer_postgres_test::postgres_test]
async fn shared_labels_across_items_require_an_exact_suspension() {
    let doc = foreach_doc(
        json!({"type":"input","id":"answer","question":"Answer","resumeLabel":"same"}),
        2,
    );
    let (h, _, id) = setup_run(doc, json!(["x", "y"]), &[]).await;
    let before = drive_until_parked(&h, &id).await;
    let reply = json!({"runId":id,"requestId":"ambiguous","resumeLabel":"same","resumeData":"ok"});
    assert_eq!(
        h.command("workflow_run_resume", &reply)
            .await
            .unwrap_err()
            .to_string(),
        "ambiguous_resume_label"
    );
    let after = h
        .command("workflow_run_get", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(after["sequence"], before["sequence"]);
    assert_eq!(after["suspensions"].as_array().unwrap().len(), 2);
}

#[pioneer_postgres_test::postgres_test]
async fn run_now_is_idempotent_and_never_consumes_a_scheduled_slot() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let wf = timer_workflow(
        &h,
        "manual-timer",
        json!({"type":"sleep","id":"copy","duration":0}),
    )
    .await;
    let at = execution::now_ms() / 1000 + 3600;
    let create = json!({"workflowId":wf,"revision":1,"action":"create","requestId":"timer","metadata":{"tag":"demo"},"inputData":{"v":1},
        "trigger":{"kind":"interval","intervalSeconds":60,"intervalAnchorAt":at,"endAt":at}});
    let scheduled = h.command("workflow_schedule_set", &create).await.unwrap();
    assert_eq!(scheduled["nextFireAt"], at);
    let sid = &scheduled["scheduleId"];
    let cmd = json!({"workflowId":wf,"scheduleId":sid,"action":"run_now","requestId":"fire","expectedGeneration":1});
    let a = h.command("workflow_schedule_set", &cmd).await.unwrap();
    assert_eq!(a, h.command("workflow_schedule_set", &cmd).await.unwrap());
    assert_eq!(a["generation"], 1);
    assert_eq!(a["nextFireAt"], at);
    assert_eq!(a["metadata"], create["metadata"]);
    let run = drive_until_parked(&h, a["runId"].as_str().unwrap()).await;
    assert_eq!(run["status"], "succeeded");
    assert_eq!(run["trigger"]["kind"], "manual");
    let history = h
        .command(
            "workflow_schedule_list",
            &json!({"scheduleId":sid,"view":"history"}),
        )
        .await
        .unwrap();
    assert_eq!(history["items"].as_array().unwrap().len(), 1);
    assert_eq!(history["items"][0]["runId"], a["runId"]);
    let mut update = json!({"action":"update","workflowId":wf,"scheduleId":sid,"requestId":"end","trigger":create["trigger"]});
    update["trigger"]["endAt"] = json!(at - 1);
    let finished = h.command("workflow_schedule_set", &update).await.unwrap();
    assert_eq!(finished["state"], "finished");
    assert!(finished["nextFireAt"].is_null());
    assert!(
        h.command(
            "workflow_schedule_set",
            &json!({"action":"run_now","workflowId":wf,"scheduleId":sid,"requestId":"late"})
        )
        .await
        .is_err()
    );
}

#[test]
fn classifier_inspection_describes_canonical_scores_and_nullable_usage() {
    let doc = json!({"id":"classify","inputSchema":true,"outputSchema":true,"graph":[
    {"id":"ask","type":"classifier","questions":{
        "ok":{"type":"boolean","criteria":{"true":"yes","false":null}},
        "risk":{"type":"score","criteria":[null,"high"]},"area":{"type":"choice","criteria":{"other":null}}
    }}]});
    let summary = Plan::parse(doc).unwrap().summary();
    assert_eq!(summary["scorers"][0]["stepId"], "ask");
    assert_eq!(summary["scorers"][0]["question"], "risk");
    let schema = jsonschema::validator_for(&summary["finalOutput"]).unwrap();
    let mut data = json!({"usage":null,"answers":{"ok":{"type":"boolean","probability":0.9},
        "risk":{"type":"score","score":0.75,"probabilities":{"0":0.25,"1":0.75}},"area":{"type":"refusal"}}});
    assert!(schema.is_valid(&data));
    data["answers"]["risk"]
        .as_object_mut()
        .unwrap()
        .remove("score");
    assert!(!schema.is_valid(&data));
}

#[pioneer_postgres_test::postgres_test]
async fn nested_guard_preserves_the_cause_in_the_parent_and_its_history() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let bundle = json!({
        "root":{"id":"outer","inputSchema":true,"outputSchema":true,"graph":[
            {"type":"workflow","id":"call","workflowId":"inner"},
            {"type":"input","id":"later","question":"Must stay closed"}
        ]},
        "workflows":[{"id":"inner","inputSchema":true,"outputSchema":true,"graph":[
            {"type":"tripwire","id":"guard","reason":"stop here","metadata":{"rule":"demo"},
             "predicate":{"op":"truthy","value":{"path":"inputData.stop"}}}
        ]}]
    });
    let saved=h.command("workflow_create",&json!({"formatVersion":1,"requestId":"nested","bundle":bundle,"start":{"inputData":{"stop":true}}})).await.unwrap();
    let id = saved["runId"].as_str().unwrap();
    let done = drive_until_parked(&h, id).await;
    assert_eq!(done["status"], "tripwire");
    assert_eq!(done["tripwire"]["stepId"], "guard");
    assert_eq!(done["tripwire"]["metadata"]["rule"], "demo");
    assert_eq!(done["calls"][0]["tripwires"], 1);
    assert_eq!(done["calls"][0]["failed"], 0);
    assert!(done["suspensions"].as_array().unwrap().is_empty());
    let journal = h
        .command("workflow_run_get", &json!({"runId":id,"view":"events"}))
        .await
        .unwrap();
    assert!(
        journal["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["status"] == "tripwire" && event["tripwire"] == done["tripwire"])
    );
}

#[pioneer_postgres_test::postgres_test]
async fn run_history_filters_before_pagination_and_cleanup_is_replay_safe() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let doc = json!({"id":"history","inputSchema":true,"outputSchema":true,"graph":[{"id":"pass","type":"mapping","source":{"inputData":true,"path":""}}]});
    let first=h.command("workflow_create",&json!({"formatVersion":1,"requestId":"first","definition":doc,"start":{"inputData":false,"resourceId":"tag"}})).await.unwrap();
    let wf = &first["workflowId"];
    let id = first["runId"].as_str().unwrap();
    let delete =
        json!({"workflowId":wf,"expectedRevision":1,"requestId":"delete","deleteRunId":id});
    assert_eq!(
        h.command("workflow_update", &delete)
            .await
            .unwrap_err()
            .to_string(),
        "history_not_ready"
    );
    let done = drive_until_parked(&h, id).await;
    assert!(done["steps"][0]["durationMs"].is_u64());
    let detail = h
        .command(
            "workflow_run_result",
            &json!({"runId":id,"stepPath":"pass","includeInput":true,"includeUsage":true}),
        )
        .await
        .unwrap();
    assert_eq!(detail["inputData"], false);
    assert_eq!(detail["result"], false);
    assert!(detail["usage"]["totalTokens"].is_null());
    for i in 0..14 {
        let r=h.command("workflow_run",&json!({"workflowId":wf,"revision":1,"inputData":i,"resourceId":if i==13{"tag"}else{"other"},"requestId":format!("extra{i}")})).await.unwrap();
        if i == 13 {
            drive_until_parked(&h, r["runId"].as_str().unwrap()).await;
        }
    }
    let stats = h
        .command(
            "workflow_list",
            &json!({"view":"stats","resourceId":"tag","fromDate":first["createdAt"]}),
        )
        .await
        .unwrap();
    assert_eq!(stats["total"], 2);
    assert_eq!(stats["byStatus"]["succeeded"], 2);
    let mut args = json!({"workflowId":wf,"pageSize":1,"resourceId":"tag","status":"succeeded","fields":["status"]});
    let a = h.command("workflow_list", &args).await.unwrap();
    assert!(a["items"][0].get("title").is_none());
    args["cursor"] = a["nextCursor"].clone();
    let b = h.command("workflow_list", &args).await.unwrap();
    assert_eq!(b["items"][0]["runId"], id);
    assert!(b["nextCursor"].is_null());
    let deleted = h.command("workflow_update", &delete).await.unwrap();
    assert_eq!(deleted["deletedRunIds"], json!([id]));
    assert_eq!(
        h.command("workflow_update", &delete).await.unwrap(),
        deleted
    );
    assert!(
        h.command("workflow_run_get", &json!({"runId":id}))
            .await
            .is_err()
    );
    let sweep=h.command("workflow_update",&json!({"workflowId":wf,"expectedRevision":1,"requestId":"sweep","pruneBefore":execution::now_ms()+1})).await.unwrap();
    assert_eq!(sweep["deletedRunIds"].as_array().unwrap().len(), 1);
    let stats = h
        .command("workflow_list", &json!({"view":"stats","workflowId":wf}))
        .await
        .unwrap();
    assert_eq!(stats["total"], 13);
}

#[pioneer_postgres_test::postgres_test]
async fn live_parts_reconnect_without_advancing_checkpoints_or_bypassing_permissions() {
    let (h, host, id) = setup_run(chain(1), json!("start"), &[]).await;
    let done = drive_until_parked(&h, &id).await;
    let stream = &host.stream;
    stream.emit(&id, "s1", 1, 1, json!({"progress":1}));
    stream.emit(&id, "s1", 1, 1, json!({"progress":2}));
    let mut args = json!({"runId":id,"afterSequence":done["sequence"],"mode":"stream","pageSize":1,"timeoutMs":0});
    let a = h.command("workflow_run_wait", &args).await.unwrap();
    assert_eq!(a["parts"][0]["data"]["value"]["progress"], 1);
    assert_eq!(a["moreParts"], true);
    assert_eq!(a["sequence"], done["sequence"]);
    args["streamCursor"] = a["streamCursor"].clone();
    let b = h.command("workflow_run_wait", &args).await.unwrap();
    assert_eq!(b["parts"][0]["data"]["value"]["progress"], 2);
    assert_eq!(b["moreParts"], false);
    assert!(b.get("result").is_some());
    let mut denied = client(
        &h.store,
        Fake {
            hide_tasks: true,
            stream: host.stream.clone(),
            ..Default::default()
        },
    );
    denied.origin = h.origin.clone();
    assert_eq!(
        denied
            .command("workflow_run_wait", &args)
            .await
            .unwrap_err()
            .to_string(),
        "access_denied"
    );
    for i in 0..130 {
        stream.emit(&id, "s1", 1, 1, json!(i));
    }
    let lost = h.command("workflow_run_wait", &args).await.unwrap();
    assert_eq!(lost["streamResetRequired"], true);
    assert_eq!(lost["throughSequence"], done["sequence"]);
    assert!(lost["events"].as_array().unwrap().is_empty());
}

#[test]
fn reject_ambiguous_history_edits_and_invalid_observation_windows() {
    for bad in [
        json!({"view":"stats","cursor":"x"}),
        json!({"pageSize":101}),
        json!({"fromDate":2,"toDate":1}),
        json!({"resourceId":" "}),
    ] {
        assert!(contract::validate("workflow_list", &bad).is_err());
    }
    assert!(contract::validate("workflow_update",&json!({"requestId":"x","workflowId":"w","expectedRevision":1,"archived":true,"deleteRunId":"r"})).is_err());
    assert!(
        contract::validate("workflow_run_wait", &json!({"runId":"r","mode":"stream"})).is_err()
    );
}

#[test]
fn recovery_and_projection_require_explicit_unambiguous_selectors() {
    for args in [
        json!({"requestId":"a"}),
        json!({"requestId":"a","runId":"r","workflowId":"wf","recover":true}),
        json!({"requestId":"a","workflowId":"wf"}),
        json!({"requestId":"a","runId":"r","recover":true,"resumeData":1,"resumeLabel":"x"}),
        json!({"requestId":"a","workflowId":"wf","recover":true,"expectedSequence":3}),
    ] {
        assert!(contract::validate("workflow_run_resume", &args).is_err());
    }
    assert!(
        contract::validate("workflow_run_get", &json!({"runId":"r","stateKeys":["x"]})).is_err()
    );
    let invalid = json!({"id":"bad","inputSchema":true,"outputSchema":true,"graph":[
        {"type":"input","id":"ask","question":"Proceed?","suspendSchema":{"type":"object"},"suspendData":false}]});
    let err = Plan::parse(invalid).unwrap_err();
    assert_eq!(Issue::from_error(&err).code, "invalid-suspend-data");
}

#[pioneer_postgres_test::postgres_test]
async fn recovery_preserves_identity_and_fences_duplicate_commands_and_pauses() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let wf = timer_workflow(
        &h,
        "recover",
        json!({"type":"sleep","id":"timer","duration":{"requestContextPath":"ms"}}),
    )
    .await;
    let start = |key: &str, paused: bool| {
        json!({"requestId":key,"workflowId":wf,"revision":1,
        "startPaused":paused,"inputData":{"n":1},"requestContext":{"ms":0}})
    };
    let a = h
        .command("workflow_run", &start("one", true))
        .await
        .unwrap();
    let b = h
        .command("workflow_run", &start("two", false))
        .await
        .unwrap();
    let paused = a["runId"].as_str().unwrap();
    let active = b["runId"].as_str().unwrap();
    assert_eq!(a["status"], "paused");
    let bulk = json!({"workflowId":wf,"requestId":"recover-all","recover":true});
    let first = h.command("workflow_run_resume", &bulk).await.unwrap();
    assert_eq!(
        first,
        h.command("workflow_run_resume", &bulk).await.unwrap()
    );
    let items = first["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert!(
        items
            .iter()
            .any(|i| i["runId"] == paused && i["recoveryRequested"] == false)
    );
    assert!(
        items
            .iter()
            .any(|i| i["runId"] == active && i["recoveryRequested"] == true)
    );
    let slim = h
        .command(
            "workflow_run_get",
            &json!({"runId":active,"fields":["status"]}),
        )
        .await
        .unwrap();
    assert!(slim.get("suspensions").is_none());
    assert_eq!(slim["sequence"], 2);
    let stale = json!({"requestId":"stale","runId":active,"expectedSequence":1,"recover":true});
    assert!(h.command("workflow_run_resume", &stale).await.is_err());
    let cmd = json!({"requestId":"single","runId":active,"expectedSequence":2,"recover":true});
    let (x, y) = tokio::join!(
        h.command("workflow_run_resume", &cmd),
        h.command("workflow_run_resume", &cmd)
    );
    assert_eq!(x.unwrap(), y.unwrap());
    assert_eq!(drive_until_parked(&h, active).await["status"], "succeeded");
    assert_eq!(drive_until_parked(&h, paused).await["sequence"], 1);
    let events = h
        .command(
            "workflow_run_get",
            &json!({"runId":active,"view":"events","afterSequence":0}),
        )
        .await
        .unwrap();
    assert_eq!(
        events["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["kind"] == "recoveryRequested")
            .count(),
        2
    );
    let mut limited = client(&store, Fake::default());
    limited.allowed.retain(|op| op != "workflow_list");
    assert!(limited.command("workflow_run_resume", &bulk).await.is_err());
}

#[pioneer_postgres_test::postgres_test]
async fn nested_boundary_pauses_parent_and_resumes_the_same_frame() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let mut bundle = parse_json(include_bytes!("../examples/batch.json")).unwrap();
    bundle["root"]["graph"][0]["opts"]["concurrency"] = json!({"requestContextPath":"width"});
    let created = h
        .command(
            "workflow_create",
            &json!({"requestId":"batch","formatVersion":1,"bundle":bundle,
        "start":{"inputData":[42],"requestContext":{"width":1},"perStep":true,"startPaused":true}}),
        )
        .await
        .unwrap();
    let id = created["runId"].as_str().unwrap();
    let resume = |key: &str, seq: &Value, mode: bool| json!({"runId":id,"requestId":key,"expectedSequence":seq,"perStep":mode});
    h.command(
        "workflow_run_resume",
        &resume("begin", &created["sequence"], true),
    )
    .await
    .unwrap();
    let pause = drive_until_parked(&h, id).await;
    assert_eq!(pause["stopReason"], "per_step");
    let query = json!({"runId":id,"withNestedWorkflows":true,"fields":["nestedWorkflows"]});
    let before = h.command("workflow_run_get", &query).await.unwrap();
    let frame = &before["nestedWorkflows"][0];
    assert_eq!(frame["checkpointId"], 1);
    assert_eq!(frame["status"], "paused");
    h.command(
        "workflow_run_resume",
        &resume("finish", &pause["sequence"], false),
    )
    .await
    .unwrap();
    assert_eq!(drive_until_parked(&h, id).await["status"], "succeeded");
    let after = h.command("workflow_run_get", &query).await.unwrap();
    assert_eq!(after["nestedWorkflows"][0]["runId"], frame["runId"]);
    assert_eq!(after["nestedWorkflows"][0]["status"], "succeeded");
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(result["result"], json!([{"label":"Request #42"}]));
}

#[pioneer_postgres_test::postgres_test]
async fn suspended_payload_is_separate_from_the_answer_and_exit_value() {
    let doc = json!({"id":"question","inputSchema":true,"outputSchema":true,"graph":[
        {"type":"state","id":"store","action":"set","path":"n"},
        {"type":"input","id":"ask","question":"Continue?","resumeLabel":"ok","resumeSchema":{"type":"boolean"},
          "stateSchema":{"required":["n"]},"suspendData":{"tag":"demo"},"suspendSchema":{"required":["tag"]}},
        {"type":"bail","id":"done","predicate":{"op":"truthy","value":{"path":"inputData"}},"output":{"statePath":"n"}},
        {"type":"input","id":"never","question":"Again?"}
    ]});
    let (h, _, id) = setup_run(doc, json!(42), &[]).await;
    let wait = drive_until_parked(&h, &id).await;
    assert_eq!(wait["suspensions"][0]["suspendData"], json!({"tag":"demo"}));
    let answer = json!({"runId":id,"resumeLabel":"ok","resumeData":true,"requestId":"reply"});
    let (a, b) = tokio::join!(
        h.command("workflow_run_resume", &answer),
        h.command("workflow_run_resume", &answer)
    );
    assert_eq!(a.unwrap(), b.unwrap());
    let done = drive_until_parked(&h, &id).await;
    assert_eq!(done["stopReason"], "bail");
    let result = h
        .command(
            "workflow_run_result",
            &json!({"runId":id,"includeState":true,"stateKeys":["missing"]}),
        )
        .await
        .unwrap();
    assert_eq!(result["state"], json!({}));
    assert_eq!(result["result"], 42);
}

#[pioneer_postgres_test::postgres_test]
async fn invalid_runtime_settings_stop_before_opening_a_timer_or_batch() {
    for (step, input, code) in [
        (
            json!({"type":"sleepUntil","id":"wait","date":{"requestContextPath":"missing"}}),
            json!({}),
            "invalid_timer",
        ),
        (
            json!({"type":"sleep","id":"wait","duration":0,"requestContextSchema":{"required":["required"]}}),
            json!({}),
            "step_context_failed",
        ),
        (
            json!({"type":"foreach","id":"batch","opts":{"concurrency":{"requestContextPath":"missing"}},
            "step":{"type":"input","id":"ask","question":"Continue?"}}),
            json!([1]),
            "invalid_batch_input",
        ),
    ] {
        let (h, _, id) = setup_run(
            json!({"id":"invalid","inputSchema":true,"outputSchema":true,"graph":[step]}),
            input,
            &[],
        )
        .await;
        let view = drive_until_parked(&h, &id).await;
        assert_eq!(view["status"], "failed");
        assert_eq!(view["error"], code);
        assert_eq!(view["suspensions"], json!([]));
    }
}

#[pioneer_postgres_test::postgres_test]
async fn schedule_keys_are_insert_only_within_the_selected_workflow() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let step = json!({"type":"sleep","id":"copy","duration":0});
    let first = timer_workflow(&h, "first", step.clone()).await;
    let other = timer_workflow(&h, "other", step).await;
    let create = |wf: &str, req: &str| {
        json!({"workflowId":wf,"requestId":req,"revision":1,
        "action":"create","scheduleKey":"weekday","inputData":{},
        "trigger":{"kind":"cron","cronExpr":"0 9 * * MON-FRI","timezone":"UTC"}})
    };
    let a = h
        .command("workflow_schedule_set", &create(&first, "one"))
        .await
        .unwrap();
    assert_eq!(
        a,
        h.command("workflow_schedule_set", &create(&first, "one"))
            .await
            .unwrap()
    );
    assert!(
        h.command("workflow_schedule_set", &create(&first, "two"))
            .await
            .is_err()
    );
    let b = h
        .command("workflow_schedule_set", &create(&other, "three"))
        .await
        .unwrap();
    assert_ne!(a["scheduleId"], b["scheduleId"]);
}

// Use the real dispatcher and durable snapshots with a fresh clock on every
// observation, so an overnight review needs neither wall-clock sleeps nor a
// long-lived worker.
async fn calendar_tick(h: &WorkflowService, scope: &Scope, sid: &str, at: i64) -> Value {
    let row = service::load(&h.store, scope, sid, "trigger")
        .await
        .unwrap();
    triggers::advance_at(&h.store, &*h.host, &row, &Default::default(), &mut None, at)
        .await
        .unwrap();
    h.command("workflow_schedule_list", &json!({"scheduleId":sid}))
        .await
        .unwrap()
}

#[pioneer_postgres_test::postgres_test]
async fn overnight_review_keeps_one_durable_slot_and_releases_it_once_after_the_reply() {
    let store = fixture_store().await;
    let mut h = client(&store, Fake::default());
    h.origin = origin();
    let scope = h
        .host
        .authorize(&h.origin, "workflow_schedule_set")
        .await
        .unwrap();
    let wf = timer_workflow(
        &h,
        "triage",
        json!({
            "type":"input","control":"message","id":"review","question":"Which issues should I fix?"
        }),
    )
    .await;
    let start = (execution::now_ms() / 1000) as i64 + 3600;
    let end = start + 16 * 1800;
    let args = json!({"workflowId":wf,"requestId":"night","revision":1,"action":"create",
        "overlapPolicy":"queue_latest","trigger":{"kind":"interval","intervalSeconds":1800,
        "intervalAnchorAt":start,"endAt":end}});
    let schedule = h.command("workflow_schedule_set", &args).await.unwrap();
    let sid = schedule["scheduleId"].as_str().unwrap();
    let initial = calendar_tick(&h, &scope, sid, start).await;
    let id = initial["lastOccurrence"]["runId"].as_str().unwrap();
    let parked = drive_until_parked(&h, id).await;
    assert_eq!(parked["status"], "suspended");
    assert_eq!(parked["suspensions"][0]["kind"], "message");
    for i in 1..=16 {
        let at = start + i * 1800;
        let view = calendar_tick(&h, &scope, sid, at).await;
        assert_eq!(view["runCount"], 1);
        assert_eq!(view["queuedAt"], at);
        assert_eq!(view["lastOccurrence"]["outcome"], "queued");
        assert_eq!(view["lastOccurrence"]["blockingRunId"], id);
        if i > 1 {
            assert_eq!(view["lastOccurrence"]["replacesScheduledAt"], at - 1800);
        }
    }
    let pending = service::load(&store, &scope, sid, "trigger").await.unwrap();
    assert!(pending.active);
    let waiting = calendar_tick(&h, &scope, sid, end + 1).await;
    assert!(waiting["nextFireAt"].is_null());
    assert_eq!(
        service::load(&store, &scope, sid, "trigger")
            .await
            .unwrap()
            .version,
        pending.version
    );

    let row = service::load(&store, &scope, id, "run").await.unwrap();
    let form = serde_json::from_str::<Run>(&row.body)
        .unwrap()
        .forms(row.version)
        .pop()
        .unwrap();
    let reply = json!({"decision":"message", "suspensionId":form.questions[0]["id"],
        "text":"Fix issue 3","attachments":[]});
    respond_to_questionnaire(
        &store,
        &scope,
        id,
        "thread",
        "turn",
        &form.request_id,
        &reply,
    )
    .await
    .unwrap();
    // Answering resumes the first run. Its work must finish before release.
    assert_eq!(calendar_tick(&h, &scope, sid, end + 2).await["runCount"], 1);
    assert_eq!(drive_until_parked(&h, id).await["status"], "succeeded");
    let released = calendar_tick(&h, &scope, sid, end + 2).await;
    assert_eq!(released["runCount"], 2);
    assert_eq!(released["state"], "finished");
    assert!(released["queuedAt"].is_null());
    assert_eq!(released["lastOccurrence"]["scheduledAt"], end);
    assert_eq!(released["lastOccurrence"]["fromQueue"], true);
    assert_ne!(released["lastOccurrence"]["runId"], id);
    // A second dispatcher using the stale pending snapshot loses the CAS.
    triggers::advance_at(
        &store,
        &*h.host,
        &pending,
        &Default::default(),
        &mut None,
        end + 3,
    )
    .await
    .unwrap();
    assert_eq!(
        store
            .workflow_history(&scope, "run", Some(&wf), "")
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(calendar_tick(&h, &scope, sid, end + 4).await, released);
}

#[pioneer_postgres_test::postgres_test]
async fn calendar_overlap_is_per_schedule_and_allow_to_skip_inherits_older_runs() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let scope = h
        .host
        .authorize(&h.origin, "workflow_schedule_set")
        .await
        .unwrap();
    let wf = timer_workflow(
        &h,
        "overlap",
        json!({"type":"sleep","id":"wait","duration":0}),
    )
    .await;
    let start = (execution::now_ms() / 1000) as i64 + 3600;
    let mut args = json!({"workflowId":wf,"revision":1,"requestId":"default","action":"create",
        "trigger":{"kind":"interval","intervalSeconds":60,"intervalAnchorAt":start,
            "catchUpPolicy":{"mode":"run_all_missed"}}});
    let guarded = h.command("workflow_schedule_set", &args).await.unwrap();
    let sid = guarded["scheduleId"].as_str().unwrap();
    assert_eq!(guarded["overlapPolicy"], "skip");
    let skipped = calendar_tick(&h, &scope, sid, start + 120).await;
    assert_eq!(skipped["runCount"], 1);
    assert_eq!(skipped["lastOccurrence"]["outcome"], "skipped");
    assert_eq!(skipped["lastOccurrence"]["reason"], "overlap");
    assert!(skipped["queuedAt"].is_null());
    assert_eq!(skipped["nextFireAt"], start + 180);
    let first = skipped["lastOccurrence"]["blockingRunId"].as_str().unwrap();
    let manual = h
        .command(
            "workflow_schedule_set",
            &json!({"action":"run_now","workflowId":wf,
        "scheduleId":sid,"requestId":"extra"}),
        )
        .await
        .unwrap();
    assert_ne!(manual["runId"], first);
    assert_eq!(
        calendar_tick(&h, &scope, sid, start + 180).await["lastOccurrence"]["blockingRunId"],
        first
    );
    assert_eq!(drive_until_parked(&h, first).await["status"], "succeeded");
    assert_eq!(
        calendar_tick(&h, &scope, sid, start + 181).await["runCount"],
        2
    );
    assert_eq!(
        calendar_tick(&h, &scope, sid, start + 240).await["runCount"],
        3
    );

    args["requestId"] = json!("concurrent");
    args["overlapPolicy"] = json!("allow");
    let concurrent = h.command("workflow_schedule_set", &args).await.unwrap();
    let other = concurrent["scheduleId"].as_str().unwrap();
    assert_eq!(concurrent["overlapPolicy"], "allow");
    // Process a snapshot written before the overlap field existed.
    let mut legacy = service::load(&store, &scope, other, "trigger")
        .await
        .unwrap();
    let mut body: Value = serde_json::from_str(&legacy.body).unwrap();
    body.as_object_mut()
        .unwrap()
        .remove("overlap_policy")
        .unwrap();
    legacy.body = body.to_string();
    triggers::advance_at(
        &store,
        &*h.host,
        &legacy,
        &Default::default(),
        &mut None,
        start + 60,
    )
    .await
    .unwrap();
    let two = h
        .command("workflow_schedule_list", &json!({"scheduleId":other}))
        .await
        .unwrap();
    assert_eq!(two["overlapPolicy"], "allow");
    assert_eq!(two["runCount"], 2);
    let latest = two["lastOccurrence"]["runId"].as_str().unwrap();
    assert_eq!(drive_until_parked(&h, latest).await["status"], "succeeded");
    let edited = h
        .command(
            "workflow_schedule_set",
            &json!({"action":"update","requestId":"restrict",
        "workflowId":wf,"scheduleId":other,"overlapPolicy":"skip"}),
        )
        .await
        .unwrap();
    assert_eq!(edited["nextFireAt"], start + 120);
    let waiting = calendar_tick(&h, &scope, other, start + 120).await;
    assert_eq!(waiting["runCount"], 2);
    let older = waiting["lastOccurrence"]["blockingRunId"].as_str().unwrap();
    assert_ne!(older, latest);
    assert_eq!(drive_until_parked(&h, older).await["status"], "succeeded");
    assert_eq!(
        calendar_tick(&h, &scope, other, start + 180).await["runCount"],
        3
    );
}

#[pioneer_postgres_test::postgres_test]
async fn paused_calendar_keeps_the_latest_tick_and_rechecks_authority_before_release() {
    let store = fixture_store().await;
    let h = client(&store, Fake::default());
    let scope = h
        .host
        .authorize(&h.origin, "workflow_schedule_set")
        .await
        .unwrap();
    let wf = timer_workflow(
        &h,
        "weekly",
        json!({"type":"sleep","id":"copy","duration":0}),
    )
    .await;
    let args = json!({"workflowId":wf,"revision":1,"requestId":"schedule-weekly","action":"create",
        "overlapPolicy":"queue_latest","trigger":{"kind":"cron","cronExpr":"0 9 * * MON","timezone":"UTC"}});
    let schedule = h.command("workflow_schedule_set", &args).await.unwrap();
    let sid = schedule["scheduleId"].as_str().unwrap();
    let start = schedule["nextFireAt"].as_i64().unwrap();
    let next = start + 7 * 86400;
    let admitted = calendar_tick(&h, &scope, sid, start).await;
    assert_eq!(calendar_tick(&h, &scope, sid, next).await["queuedAt"], next);
    let command =
        |action: &str| json!({"workflowId":wf,"scheduleId":sid,"action":action,"requestId":action});
    let paused = h
        .command("workflow_schedule_set", &command("pause"))
        .await
        .unwrap();
    let run = admitted["lastOccurrence"]["runId"].as_str().unwrap();
    assert_eq!(drive_until_parked(&h, run).await["status"], "succeeded");
    assert_eq!(calendar_tick(&h, &scope, sid, next + 1).await, paused);
    let resumed = h
        .command("workflow_schedule_set", &command("resume"))
        .await
        .unwrap();
    assert_eq!(resumed["queuedAt"], next);
    let denied = client(
        &store,
        Fake {
            hide_tasks: true,
            ..Default::default()
        },
    );
    let view = calendar_tick(&denied, &scope, sid, next + 1).await;
    assert_eq!(view["runCount"], 1);
    assert!(view["queuedAt"].is_null());
    assert_eq!(view["lastOccurrence"]["outcome"], "access_denied");
}

#[test]
fn overlap_policy_is_a_schedule_setting() {
    let mut args = json!({"workflowId":"w","scheduleId":"s","action":"update",
        "requestId":"edit","overlapPolicy":"queue_latest"});
    assert!(contract::validate("workflow_schedule_set", &args).is_ok());
    args["overlapPolicy"] = json!("queue_all");
    assert!(contract::validate("workflow_schedule_set", &args).is_err());
    args["overlapPolicy"] = json!("skip");
    args["action"] = json!("run_now");
    assert!(contract::validate("workflow_schedule_set", &args).is_err());
}

#[test]
fn message_controls_have_an_unambiguous_fixed_reply_contract() {
    let source = parse_json(include_bytes!("../examples/message.json")).unwrap();
    Plan::parse(source.clone()).unwrap();
    for (field, value) in [
        (
            "actions",
            json!([{"id":"a","label":"A"},{"id":"a","label":"B"}]),
        ),
        ("actions", json!([{"id":"a","label":" "} ])),
        ("messagePath", json!("text")),
        ("control", json!("textarea")),
        ("resumeSchema", json!({"type":"string"})),
    ] {
        let mut bad = source.clone();
        bad["graph"][0][field] = value;
        assert!(Plan::parse(bad).is_err(), "{field}");
    }
}

#[pioneer_postgres_test::postgres_test]
async fn timeline_feedback_is_private_durable_and_requires_a_fresh_human_reply() {
    let mut doc = parse_json(include_bytes!("../examples/message.json")).unwrap();
    doc["graph"].as_array_mut().unwrap().push(json!({
        "type":"input","control":"message","id":"second","question":"Private second review",
        "actions":[{"id":"fix","label":"Fix everything"}]
    }));
    let report = format!(
        "# private report\n\n{}End of report",
        "## Crash\n\nDetails\n\n".repeat(4096)
    );
    let (h, host, id) = setup_run(doc, json!({"text":report}), &[]).await;
    host.stream
        .emit(&id, "review", 1, 1, json!({"data":"private live content"}));
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let load = || async {
        let row = service::load(&h.store, &scope, &id, "run").await.unwrap();
        serde_json::from_str::<Run>(&row.body).unwrap()
    };
    let view = drive_until_parked(&h, &id).await;
    assert_eq!(view["status"], "suspended");
    assert_eq!(view["suspensions"][0]["kind"], "message");
    assert!(!view.to_string().contains("private report"));
    assert!(!view.to_string().contains("Fix all"));
    let first = load().await.forms(2).pop().unwrap();
    let q = &first.questions[0];
    assert_eq!(q["description"].as_str(), Some(report.as_str()));
    assert!(q.get("messageVersion").is_none());
    let locked = json!({"runId":id,"suspensionId":q["id"],"expectedVersion":1,"markdown":"changed","requestId":"locked"});
    assert_eq!(
        h.command("workflow_message_update", &locked)
            .await
            .unwrap_err()
            .to_string(),
        "message_locked"
    );
    let error = h
        .command(
            "workflow_run_resume",
            &json!({
                "runId":id,"requestId":"bypass","suspensionId":q["id"],
                "resumeData":{"kind":"action","action":"fix","text":"Fix all","attachments":[]}
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(public_failure(&error.to_string()), "human_reply_required");
    for bad in [
        json!({"decision":"approve","actionHash":"x"}),
        json!({"decision":"message","action":"unknown","text":"","attachments":[]}),
        json!({"decision":"message","text":"  ","attachments":[]}),
        json!({"decision":"message","text":"also change this","action":"fix","attachments":[]}),
    ] {
        let mut data = bad;
        data["suspensionId"] = q["id"].clone();
        assert!(
            respond_to_questionnaire(
                &h.store,
                &scope,
                &id,
                "thread",
                "turn",
                &first.request_id,
                &data
            )
            .await
            .is_err()
        );
    }
    let reply = json!({"suspensionId":q["id"],"decision":"message","text":"private instructions",
        "attachments":[{"artifactId":"file","versionId":"private-version","displayName":"issue.png"}]});
    respond_to_questionnaire(
        &h.store,
        &scope,
        &id,
        "thread",
        "turn",
        &first.request_id,
        &reply,
    )
    .await
    .unwrap();
    let saved = load().await;
    let closed = saved.forms(3).pop().unwrap();
    assert!(closed.questions.is_empty());
    assert_eq!(closed.answer.unwrap()["attachments"], reply["attachments"]);
    let second_view = drive_until_parked(&h, &id).await;
    assert_eq!(second_view["status"], "suspended");
    let second = load().await.forms(4).pop().unwrap();
    assert_ne!(first.request_id, second.request_id);
    assert!(
        respond_to_questionnaire(
            &h.store,
            &scope,
            &id,
            "thread",
            "turn",
            &first.request_id,
            &reply
        )
        .await
        .is_err()
    );
    let action = json!({"suspensionId":second.questions[0]["id"],"decision":"message","action":"fix","text":"","attachments":[]});
    respond_to_questionnaire(
        &h.store,
        &scope,
        &id,
        "thread",
        "turn",
        &second.request_id,
        &action,
    )
    .await
    .unwrap();
    assert_eq!(drive_until_parked(&h, &id).await["status"], "succeeded");
    let streamed = h
        .command(
            "workflow_run_wait",
            &json!({"runId":id,"mode":"stream","afterSequence":0}),
        )
        .await
        .unwrap();
    assert!(streamed.get("result").is_none());
    for view in [second_view, streamed] {
        for marker in [
            "private-version",
            "private live content",
            "private instructions",
            "private report",
            "Private second review",
            "Fix everything",
        ] {
            assert!(!view.to_string().contains(marker), "{marker}");
        }
    }
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(
        result["result"],
        json!({"kind":"action","action":"fix","text":"Fix everything","attachments":[]})
    );
}

#[pioneer_postgres_test::postgres_test]
async fn message_and_form_can_wait_in_parallel_without_cross_delivery() {
    let mut doc = parse_json(include_bytes!("../examples/input.json")).unwrap();
    doc["outputSchema"] = json!(true);
    doc["graph"][0]["steps"][1]["control"] = json!("message");
    doc["graph"][0]["steps"][1]
        .as_object_mut()
        .unwrap()
        .remove("resumeSchema");
    let (h, _, id) = setup_run(doc, json!({}), &[]).await;
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    assert_eq!(drive_until_parked(&h, &id).await["status"], "suspended");
    let row = service::load(&h.store, &scope, &id, "run").await.unwrap();
    let run: Run = serde_json::from_str(&row.body).unwrap();
    let forms = run.forms(row.version);
    assert_eq!(forms.len(), 2);
    assert_eq!(forms[0].questions.len(), 2);
    assert_eq!(forms[1].questions[0]["control"], "message");
    let response = json!({"suspensionId":forms[1].questions[0]["id"],"decision":"message","text":"notes","attachments":[]});
    assert!(
        respond_to_questionnaire(
            &h.store,
            &scope,
            &id,
            "thread",
            "turn",
            &forms[0].request_id,
            &response
        )
        .await
        .is_err()
    );
    respond_to_questionnaire(
        &h.store,
        &scope,
        &id,
        "thread",
        "turn",
        &forms[1].request_id,
        &response,
    )
    .await
    .unwrap();
    assert_eq!(
        drive_until_parked(&h, &id).await["suspensions"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

fn live_review() -> Value {
    parse_json(include_bytes!("../examples/live-review.json")).unwrap()
}

#[test]
fn message_sources_keep_their_pointers_and_never_infer_a_static_dependency() {
    let mut doc = live_review();
    let mut input = doc["graph"][0].clone();
    input.as_object_mut().unwrap().remove("notifyOnUpdate");
    input["notifyPath"] = json!("/urgent");
    doc["graph"] =
        json!([{"id":"scan","type":"mapping","source":{"initData":true,"path":""}},input]);
    let plan = Plan::parse(doc).unwrap();
    let links: Vec<_> = plan
        .connections
        .iter()
        .filter(|c| c["target"]["stepId"] == "review")
        .collect();
    assert_eq!(links.len(), 2);
    for (field, pointer) in [("messagePath", "/report"), ("notifyPath", "/urgent")] {
        assert!(links.iter().any(|c| c["target"]["path"] == field
            && c["sources"][0]["stepId"] == "scan"
            && c["sources"][0]["path"] == pointer));
    }
    let mut doc = live_review();
    doc["graph"][0]
        .as_object_mut()
        .unwrap()
        .remove("messagePath");
    doc["graph"][0]["description"] = json!("Static report");
    let plan = Plan::parse(doc).unwrap();
    assert!(
        plan.connections
            .iter()
            .all(|c| c["target"]["stepId"] != "review")
    );
}

#[test]
fn editable_reports_are_opt_in_and_keys_are_unambiguous() {
    Plan::parse(live_review()).unwrap();
    for (field, invalid) in [
        ("messageKey", json!(" ")),
        ("updatePolicy", json!("invalid")),
        ("updatePolicy", json!("locked")),
        ("notifyPath", json!("/urgent")),
        ("control", json!("textarea")),
    ] {
        let mut doc = live_review();
        doc["graph"][0][field] = invalid;
        assert!(Plan::parse(doc).is_err(), "{field}");
    }
    let mut doc = live_review();
    let mut duplicate = doc["graph"][0].clone();
    duplicate["id"] = json!("duplicate");
    doc["graph"].as_array_mut().unwrap().push(duplicate);
    assert!(Plan::parse(doc).is_err());
    let mut bad = live_review();
    bad["graph"][0] = json!({"type":"input","control":"input","id":"review","question":"Name?","updatePolicy":"append"});
    assert!(Plan::parse(bad).is_err());
    let mut read = live_review();
    read["graph"].as_array_mut().unwrap().insert(
        0,
        json!({"type":"readMessage","id":"read","messageKey":"different"}),
    );
    assert!(Plan::parse(read).is_err());
    for args in [
        json!({"runId":"r","view":"message"}),
        json!({"runId":"r","messageVersion":1}),
        json!({"runId":"r","view":"message","messageVersion":0,"suspensionId":"id"}),
    ] {
        assert!(contract::validate("workflow_run_get", &args).is_err());
    }
}

#[pioneer_postgres_test::postgres_test]
async fn recurring_review_has_one_owner_and_only_a_current_human_decision_continues() {
    let mut doc = live_review();
    let graph = doc["graph"].as_array_mut().unwrap();
    graph[0].as_object_mut().unwrap().remove("notifyOnUpdate");
    graph[0]["notifyPath"] = json!("/urgent");
    graph.insert(
        0,
        json!({"type":"readMessage","id":"previous","messageKey":"sentry-review"}),
    );
    graph.insert(
        1,
        json!({"type":"mapping","id":"scan","source":{"initData":true,"path":""}}),
    );
    // A producer must never continue into a second question.
    graph.push(json!({"type":"input","id":"after","question":"Next?","control":"input","resumeSchema":{"type":"object"}}));
    let (h, _, id) = setup_run(doc, json!({"report":"private one","urgent":false}), &[]).await;
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let first = drive_until_parked(&h, &id).await;
    assert_eq!(first["status"], "suspended");
    let row = service::load(&h.store, &scope, &id, "run").await.unwrap();
    let owner: Run = serde_json::from_str(&row.body).unwrap();
    let form = owner.forms(row.version).pop().unwrap();
    let sid = &form.questions[0]["id"];
    assert_eq!(form.questions[0]["messageVersion"], 1);
    assert_eq!(owner.outputs[0]["open"], false);
    let start = |key: &str, text: &str| {
        json!({"workflowId":row.workflow_id,"revision":1,"requestId":key,
        "inputData":{"report":text,"urgent":true}})
    };
    for key in ["second", "repeat"] {
        let next = h
            .command("workflow_run", &start(key, "private two"))
            .await
            .unwrap();
        let other = next["runId"].as_str().unwrap();
        let done = drive_until_parked(&h, other).await;
        assert_eq!(done["status"], "succeeded");
        let result = h
            .command("workflow_run_result", &json!({"runId":other}))
            .await
            .unwrap();
        assert_eq!(result["result"], json!({"kind":"message_updated"}));
        let stored = service::load(&h.store, &scope, other, "run").await.unwrap();
        let producer: Run = serde_json::from_str(&stored.body).unwrap();
        assert_eq!(
            producer.outputs[0]["markdown"],
            if key == "second" {
                "private one"
            } else {
                "private two"
            }
        );
        let current = drive_until_parked(&h, &id).await;
        assert_eq!(current["suspensions"][0]["messageVersion"], 2);
        assert!(!current.to_string().contains("private"));
    }
    let row2 = service::load(&h.store, &scope, &id, "run").await.unwrap();
    let current: Run = serde_json::from_str(&row2.body).unwrap();
    let updated = current.forms(row2.version).pop().unwrap();
    assert_eq!(updated.request_id, form.request_id);
    assert_eq!(updated.questions[0]["id"], *sid);
    assert_eq!(updated.questions[0]["notify"], true);
    assert!(updated.questions[0]["updatedAtMs"].is_number());
    for version in [Value::Null, json!(1), json!(2)] {
        let click = json!({"suspensionId":sid,"decision":"message","messageVersion":version,
            "action":"fix","text":"","attachments":[]});
        let answer = respond_to_questionnaire(
            &h.store,
            &scope,
            &id,
            "thread",
            "turn",
            &form.request_id,
            &click,
        )
        .await;
        if version == 2 {
            answer.unwrap()
        } else {
            assert_eq!(answer.unwrap_err().to_string(), "message_version_conflict");
        }
    }
    // The worker clears the pending answer after publishing the closed form.
    let pending = service::load(&h.store, &scope, &id, "run").await.unwrap();
    let answered: Run = serde_json::from_str(&pending.body).unwrap();
    let closed = answered
        .forms(pending.version)
        .into_iter()
        .find(|item| item.request_id == form.request_id)
        .expect("the answered report must be ready for publication");
    assert!(closed.questions.is_empty());
    let answer = closed.answer.expect("missing timeline answer");
    assert_eq!(answer["kind"], "action");
    assert_eq!(answer["action"], "fix");
    assert!(answer.get("reviewedMessage").is_none());
    let after = drive_until_parked(&h, &id).await;
    assert_eq!(after["suspensions"][0]["kind"], "input");
    let saved = service::load(&h.store, &scope, &id, "run").await.unwrap();
    let run: Run = serde_json::from_str(&saved.body).unwrap();
    assert_eq!(run.outputs[2]["reviewedMessage"]["markdown"], "private two");
    assert_eq!(run.outputs[2]["reviewedMessage"]["version"], 2);
    assert!(!run.message_answers.contains_key(&form.request_id));
    let edit = json!({"runId":id,"suspensionId":sid,"requestId":"late","expectedVersion":2,"markdown":"too late"});
    assert_eq!(
        h.command("workflow_message_update", &edit)
            .await
            .unwrap_err()
            .to_string(),
        "message_closed"
    );
    let next = h
        .command("workflow_run", &start("third", "next batch"))
        .await
        .unwrap();
    let fresh = drive_until_parked(&h, next["runId"].as_str().unwrap()).await;
    assert_eq!(fresh["suspensions"][0]["messageVersion"], 1);
    assert_ne!(&fresh["suspensions"][0]["suspensionId"], sid);
}

#[pioneer_postgres_test::postgres_test]
async fn append_is_idempotent_versioned_and_private() {
    let mut doc = live_review();
    doc["graph"][0]["updatePolicy"] = json!("append");
    let (h, _, id) = setup_run(doc, json!({"report":"private original"}), &[]).await;
    let view = drive_until_parked(&h, &id).await;
    let sid = &view["suspensions"][0]["suspensionId"];
    let mut edit = json!({"runId":id,"suspensionId":sid,"expectedVersion":1,"markdown":"private extra","requestId":"append"});
    let receipt = h.command("workflow_message_update", &edit).await.unwrap();
    assert_eq!(receipt["messageVersion"], 2);
    assert_eq!(
        h.command("workflow_message_update", &edit).await.unwrap(),
        receipt
    );
    edit["requestId"] = json!("different");
    assert_eq!(
        h.command("workflow_message_update", &edit)
            .await
            .unwrap_err()
            .to_string(),
        "message_version_conflict"
    );
    for (v, body) in [
        (1, "private original"),
        (2, "private original\n\nprivate extra"),
    ] {
        let read = json!({"runId":id,"suspensionId":sid,"view":"message","messageVersion":v});
        let snapshot = h.command("workflow_run_get", &read).await.unwrap();
        assert_eq!(snapshot["message"]["markdown"], body);
    }
    for mode in ["steps", "events", "diagnostics"] {
        let v = h
            .command("workflow_run_get", &json!({"runId":id,"view":mode}))
            .await
            .unwrap();
        assert!(
            !v.to_string().contains("private original") && !v.to_string().contains("private extra")
        );
    }
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    let row = service::load(&h.store, &scope, &id, "run").await.unwrap();
    let form = serde_json::from_str::<Run>(&row.body)
        .unwrap()
        .forms(row.version)
        .pop()
        .unwrap();
    assert_eq!(form.questions[0]["notify"], false);
    let mut reply = json!({"decision":"message","suspensionId":sid,"messageVersion":1,"text":"private reply",
        "attachments":[{"artifactId":"file","versionId":"v1","displayName":"evidence.png"}]});
    assert!(
        respond_to_questionnaire(
            &h.store,
            &scope,
            &id,
            "thread",
            "turn",
            &form.request_id,
            &reply
        )
        .await
        .is_err()
    );
    reply["messageVersion"] = json!(2);
    respond_to_questionnaire(
        &h.store,
        &scope,
        &id,
        "thread",
        "turn",
        &form.request_id,
        &reply,
    )
    .await
    .unwrap();
    let done = drive_until_parked(&h, &id).await;
    assert_eq!(done["status"], "succeeded");
    assert!(!done.to_string().contains("private reply"));
    let result = h
        .command("workflow_run_result", &json!({"runId":id}))
        .await
        .unwrap();
    assert_eq!(result["result"]["attachments"], reply["attachments"]);
    assert_eq!(result["result"]["reviewedMessage"]["version"], 2);
}

#[pioneer_postgres_test::postgres_test]
async fn a_reply_and_an_edit_cannot_both_win_the_same_version() {
    let (h, _, id) = setup_run(live_review(), json!({"report":"one"}), &[]).await;
    let scope = h
        .host
        .authorize(&h.origin, "workflow_run_get")
        .await
        .unwrap();
    drive_until_parked(&h, &id).await;
    let row = service::load(&h.store, &scope, &id, "run").await.unwrap();
    let form = serde_json::from_str::<Run>(&row.body)
        .unwrap()
        .forms(row.version)
        .pop()
        .unwrap();
    let sid = &form.questions[0]["id"];
    let edit = json!({"runId":id,"suspensionId":sid,"expectedVersion":1,"markdown":"two","requestId":"race"});
    let click = json!({"suspensionId":sid,"decision":"message","messageVersion":1,"action":"fix","text":"","attachments":[]});
    let (write, answer) = tokio::join!(
        h.command("workflow_message_update", &edit),
        respond_to_questionnaire(
            &h.store,
            &scope,
            &id,
            "thread",
            "turn",
            &form.request_id,
            &click
        )
    );
    assert_ne!(write.is_ok(), answer.is_ok());
    let current = drive_until_parked(&h, &id).await;
    if write.is_ok() {
        assert_eq!(current["suspensions"][0]["messageVersion"], 2);
        assert_eq!(current["status"], "suspended");
    } else {
        assert_eq!(current["status"], "succeeded");
        let result = h
            .command("workflow_run_result", &json!({"runId":id}))
            .await
            .unwrap();
        assert_eq!(result["result"]["reviewedMessage"]["markdown"], "one");
        assert_eq!(result["result"]["reviewedMessage"]["version"], 1);
    }
}
