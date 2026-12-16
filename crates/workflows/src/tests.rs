use super::*;
use pioneer_crud::CrudStore;
use pioneer_protocol::TaskRunStatus;
use std::sync::{Arc, Mutex};

fn review() -> Value {
    parse_json(include_bytes!("../examples/review.json")).unwrap()
}

#[test]
fn review_requires_the_explicit_bridge_and_checks_closed_outputs() {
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
    prompts: Mutex<Vec<String>>,
    selections: Mutex<Vec<(String, Option<pioneer_protocol::AgentToolLaunchSelection>)>>,
    lose_reply: bool,
    fallback: bool,
    deny_second: bool,
    hide_analyst: bool,
    hide_tasks: bool,
    cards: Mutex<std::collections::BTreeMap<String, Value>>,
}
#[async_trait]
impl Host for Fake {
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
    async fn authorize_binding(&self, _: &Origin, _: &Binding, _: &str) -> Result<()> {
        anyhow::ensure!(!self.hide_tasks, "access_denied");
        Ok(())
    }
    async fn artifact(&self, _: &Origin, _: &str, _: &str) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&review())?)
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
    async fn launch(&self, _: &Scope, ticket: &Value, prompt: &str) -> Result<Binding> {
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
        let data = if self.fallback {
            json!({"risk":"cache","area":"private field","fallbackUsed":true,"schemaValid":false})
        } else if b.task == "analyze" {
            json!({"risk":"cache","area":"private field"})
        } else {
            json!({"text":"test reload"})
        };
        Ok(Observation::Finished(TaskRunStatus::Succeeded, Some(data)))
    }
    async fn cancel(&self, _: &Scope, _: &Binding) -> Result<()> {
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
    assert_eq!(specs.len(), 13);
    let commands = specs
        .iter()
        .map(|spec| spec.spec.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(commands.len(), specs.len());
    assert!(commands.contains("workflow_run_cancel"));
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
        json!({"runId":"r","mode":"other"}),
        json!({"runId":"r","timeoutMs":-1}),
    ] {
        assert!(contract::validate("workflow_run_wait", &invalid).is_err());
    }
    let mut open = review();
    open["inputSchema"]["additionalProperties"] = json!(true);
    assert!(Plan::parse(open).is_err());
    let mut unsupported = review();
    unsupported["graph"][0]["type"] = json!("tool");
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
    run.push_event(1);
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
        run.push_event(seq);
    }
    run.control("workflow_run_cancel", Some("private".into()))
        .unwrap();
    let row = run
        .snapshot(&scope, "run_history", "wf_history", 131)
        .unwrap();
    assert!(
        store
            .workflow_commit(&scope, None, vec![(row, None)])
            .await
            .unwrap()
    );
    let mut get = json!({"runId":"run_history","view":"events","afterSequence":0});
    let page = user.command("workflow_run_get", &get).await.unwrap();
    assert_eq!(page["oldestSequence"], 4);
    assert_eq!(page["historyTruncated"], true);
    assert_eq!(page["sequence"], 131);
    assert_eq!(page["events"][0]["sequence"], 4);
    assert_eq!(page["nextCursor"], "35");
    assert!(!page.to_string().contains("private"));
    get["cursor"] = page["nextCursor"].clone();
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
    let steps = old.step_views(&*user.host, &user.origin).await;
    assert_eq!(steps[0]["status"], "succeeded");
    assert!(steps[0]["startedAt"].is_null());
    assert!(steps[0]["finishedAt"].is_null());
    assert_eq!(steps[1]["status"], "not_started");
}
