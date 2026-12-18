//! Shared request contract for every authenticated client.
use serde_json::{Value, json};

pub(crate) fn operation(name: &str) -> (&'static str, &'static str, &'static str) {
    match name {
        "workflow_catalog" => (
            "Use kind=decisions with provider for supported Decision models or kind=classifiers for shared resources. Discover roles, tools, questions, mappings and predicates. Use kind=triggers for schedules, webhooks and event subscriptions. Use kind=code for Python and Node.js availability, inputs and outputs. Use kind=tools for authorized tool schemas. Use kind=schema for the JSON schema or kind=example with query timers, input, product, manifest, classify, recheck, batch, group-issues or github for a sample graph.",
            "",
            "kind query ids cursor provider",
        ),
        "workflow_validate" => (
            "Validate without saving. Returns the draft hash, structured issues and resolved field connections. Provide definition, immutable definitionRef or a bundle.",
            "formatVersion",
            "definition definitionRef bundle inputData workflowId expectedRevision requestContext initialState",
        ),
        "workflow_create" => (
            "Save a new workflow from definition, definitionRef or an atomic bundle. A fresh requestId creates an independent workflow even for an identical definition. Optionally include start.inputData to start atomically.",
            "formatVersion requestId",
            "definition definitionRef bundle start",
        ),
        "workflow_get" => (
            "Read a saved graph, field connections, resource issues, summary or revision history.",
            "workflowId",
            "revision view cursor",
        ),
        "workflow_list" => (
            "List accessible workflows, or runs for one workflow.",
            "",
            "workflowId status cursor",
        ),
        "workflow_update" => (
            "Publish a complete new definition with its formatVersion, or set archived. Current runs keep their revisions.",
            "workflowId expectedRevision requestId",
            "formatVersion definition definitionRef bundle archived",
        ),
        "workflow_run" => (
            "Start a fresh run of a pinned workflow revision.",
            "workflowId revision inputData requestId",
            "requestContext initialState",
        ),
        "workflow_schedule_list" => (
            "List triggers, optionally by workflowId. Pass scheduleId for detail including a private webhook URL when authorized. With scheduleId and view=history read paginated occurrences. Published means admitted, inspect runId for final status.",
            "",
            "workflowId scheduleId view cursor",
        ),
        "workflow_schedule_set" => (
            "Manage one independent trigger. Create with workflowId, revision, trigger and optional inputData. Other actions require scheduleId. Update preserves omitted fields and pins the selected revision. Pause/finish/delete leave admitted runs intact. Times are Unix seconds. See workflow_catalog kind=triggers.",
            "workflowId action requestId",
            "revision trigger inputData scheduleId expectedGeneration requestContext initialState",
        ),
        "workflow_run_fork" => (
            "Continue from a step on the same or a compatible revision. Get beforeCheckpointId from workflow_run_get view=steps and pass it as checkpointId. For a foreach target, pass itemIndex to retain other completed items. Preview first with preview=true (no writes). Review reusedSteps, repeatedSteps, approvals and issues. Omit preview and send requestId and the returned previewHash to create a linked run.",
            "sourceRunId checkpointId targetPath revision requestId",
            "preview previewHash overrides itemIndex",
        ),
        "workflow_run_get" => (
            "Read status, progress and available actions. Use view=steps for execution outcomes and checkpoints or view=events for the complete history or changes after a sequence.",
            "runId",
            "view afterSequence cursor",
        ),
        "workflow_run_wait" => (
            "Call once with runId to wait until the run finishes, suspends for input, pauses or becomes blocked. No default timeout. For the next change only, set mode=progress and pass afterSequence. An explicit timeoutMs ends only this wait.",
            "runId",
            "mode afterSequence timeoutMs",
        ),
        "workflow_run_result" => (
            "Read the run result or one completed step or branch by ID.",
            "runId",
            "stepPath cursor",
        ),
        "workflow_run_pause" => (
            "Stop before dispatching the next step. Already accepted work can finish.",
            "runId requestId",
            "",
        ),
        "workflow_run_resume" => (
            "Resume an operator pause with runId and requestId only. To answer one data question add suspensionId and resumeData matching its schema. Only the user can approve a protected action.",
            "runId requestId",
            "suspensionId resumeData",
        ),
        "workflow_run_cancel" => (
            "Cancel one run and ask Tasks to cancel all its active Tasks. External effects are not rolled back.",
            "runId requestId",
            "reason",
        ),
        _ => unreachable!("unregistered workflow tool"),
    }
}
pub(crate) fn schema(name: &str) -> Value {
    let (_, required, optional) = operation(name);
    let mut fields = json!({});
    for key in required
        .split_whitespace()
        .chain(optional.split_whitespace())
    {
        fields[key] = match key {
            "archived" | "preview" => json!({"type":"boolean"}),
            "itemIndex" => {
                json!({"type":"integer","minimum":0,"description":"Zero-based foreach element to rerun. Keep the other compatible completed items."})
            }
            "checkpointId" => {
                json!({"type":"integer","minimum":0,"description":"Number of completed top-level steps before the target. Zero starts at the beginning."})
            }
            "overrides" => json!({"type":"object","properties":{
                "requestContext":{},"initialState":{},
                "initData":{"description":"Replacement initial workflow input."},
                "inputData":{"description":"Replacement input for the selected step only."},
                "resumeData":{"description":"Data answer for a selected input step. Cannot grant approval."}
            },"additionalProperties":false}),
            "formatVersion" => json!({"type":"integer","enum":[1]}),
            "trigger" => {
                json!({"type":"object","required":["kind"],"description":"Use a scheduled_at, interval, cron, external webhook, dependency task_events or workflow_events trigger. See workflow_catalog kind=triggers.","properties":{
                "kind":{"enum":["scheduled_at","interval","cron","external","dependency","workflow_events"]},
                "scheduledAt":{"type":"integer"},"intervalSeconds":{"type":"integer"},"intervalAnchorAt":{"type":"integer"},"timezone":{"type":"string"},"cronExpr":{"type":"string"},
                "catchUpPolicy":{"type":"object","properties":{"mode":{"enum":["skip_missed","run_once_for_latest_missed","run_all_missed"]},"maxCount":{"type":"integer"}}},
                "source":{"const":"webhook"},"policy":{"type":"object","description":"mode=task_events, dependsOnTaskIds, events and optional schedule"},
                "workflowIds":{"type":"array","items":{"type":"string"}},"events":{"type":"array","items":{"type":"string"}},"schedule":{"type":"object"}
            },"additionalProperties":false})
            }
            "action" => {
                json!({"type":"string","enum":["create","update","pause","resume","finish","delete"]})
            }
            "expectedGeneration" | "expectedRevision" | "revision" => {
                json!({"type":"integer","minimum":1})
            }
            "mode" => {
                json!({"type":"string","enum":["completion","progress"],"default":"completion"})
            }
            "afterSequence" => json!({"type":"integer","minimum":0}),
            "timeoutMs" => {
                json!({"type":"integer","minimum":0,"description":"Optional observation window in milliseconds. Omit to keep waiting. Zero returns immediately."})
            }
            "definition" => {
                json!({"type":"object","description":"Mastra id, inputSchema, outputSchema and graph of sleep, sleepUntil, input, agent, classifier, state, mapping, tool, Python or Node.js code, parallel, conditional, loop, foreach and pinned workflow steps with optional retryConfig. See workflow_catalog."})
            }
            "bundle" => {
                json!({"type":"object","required":["root","workflows"],"additionalProperties":false,"properties":{
                    "root":{"type":"object","description":"Root workflow definition. Use local keys in workflowId or classifierId."},
                    "workflows":{"type":"array","items":{"type":"object"},"description":"Child definitions. To revise an existing child on workflow_update, use {workflowId,expectedRevision,definition}."}
                }})
            }
            "definitionRef" => {
                json!({"type":"object","properties":{"artifactId":{"type":"string"},"versionId":{"type":"string"}},"required":["artifactId","versionId"],"additionalProperties":false})
            }
            "inputData" | "resumeData" | "requestContext" | "initialState" => json!({}),
            "start" => {
                json!({"type":"object","properties":{"inputData":{},"initialState":{},"requestContext":{}},"required":["inputData"],"additionalProperties":false})
            }
            "ids" => json!({"type":"array","items":{"type":"string"}}),
            "requestId" => {
                json!({"type":"string","description":"Unique per logical command. Reuse only for an identical retry."})
            }
            _ => json!({"type":"string"}),
        };
    }
    let mut shape = json!({"type":"object","properties":fields,"required":required.split_whitespace().collect::<Vec<_>>(),"additionalProperties":false});
    if name == "workflow_run_fork" {
        // Preview is a read and needs no command receipt.
        shape["required"] = json!(["sourceRunId", "checkpointId", "targetPath", "revision"]);
    }
    if name == "workflow_validate" {
        shape["dependentRequired"] =
            json!({"workflowId":["expectedRevision"],"expectedRevision":["workflowId"]});
    }
    if name == "workflow_run_resume" {
        shape["dependentRequired"] =
            json!({"suspensionId":["resumeData"],"resumeData":["suspensionId"]});
    }
    shape
}

#[derive(Debug)]
pub(crate) struct InvalidArguments(pub String);
impl std::fmt::Display for InvalidArguments {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for InvalidArguments {}

pub fn validate(name: &str, args: &Value) -> Result<(), InvalidArguments> {
    let invalid = |message: &str| InvalidArguments(message.into());
    let shape = schema(name);
    let args = args.as_object().ok_or_else(|| invalid("expected object"))?;

    for (k, v) in args {
        let accepted = (matches!(
            k.as_str(),
            "inputData" | "resumeData" | "requestContext" | "initialState"
        ) && shape["properties"].get(k).is_some())
            || match shape["properties"][k]["type"].as_str() {
                Some("object") => v.is_object(),
                Some("integer") => v
                    .as_i64()
                    .is_some_and(|n| n >= shape["properties"][k]["minimum"].as_i64().unwrap_or(0)),
                Some("array") => v.as_array().is_some_and(|a| a.iter().all(Value::is_string)),
                Some("boolean") => v.is_boolean(),
                Some("string") => v.is_string(),
                _ => false,
            };
        if !accepted {
            return Err(InvalidArguments(format!("invalid parameter {k}")));
        }
    }
    for key in operation(name).1.split_whitespace() {
        if name == "workflow_run_fork"
            && key == "requestId"
            && args.get("preview") == Some(&Value::Bool(true))
        {
            continue;
        }
        if args.get(key).is_none() {
            return Err(InvalidArguments(format!("missing {key}")));
        }
    }
    if name == "workflow_validate"
        && args.contains_key("workflowId") != args.contains_key("expectedRevision")
    {
        return Err(invalid(
            "provide both workflowId and expectedRevision for an edit",
        ));
    }
    if name == "workflow_run_resume"
        && args.contains_key("suspensionId") != args.contains_key("resumeData")
    {
        return Err(invalid("provide both suspensionId and resumeData"));
    }
    if name == "workflow_run_fork"
        && let Some(Value::Object(overrides)) = args.get("overrides")
        && overrides.keys().any(|k| {
            !matches!(
                k.as_str(),
                "initData" | "inputData" | "resumeData" | "requestContext" | "initialState"
            )
        })
    {
        return Err(invalid("unknown fork override"));
    }
    if name == "workflow_schedule_set" {
        match args.get("action").and_then(Value::as_str) {
            Some("create")
                if args.contains_key("revision")
                    && args.contains_key("trigger")
                    && !args.contains_key("scheduleId")
                    && !args.contains_key("expectedGeneration") => {}
            Some("create") => {
                return Err(invalid(
                    "create requires revision and trigger and assigns its own scheduleId",
                ));
            }
            Some("update" | "pause" | "resume" | "finish" | "delete")
                if args.contains_key("scheduleId") => {}
            _ => return Err(invalid("specify a supported action and scheduleId")),
        }
    }
    if name == "workflow_schedule_list"
        && args
            .get("view")
            .is_some_and(|v| v != "history" && v != "detail")
    {
        return Err(invalid("use detail or history"));
    }
    if name == "workflow_run_wait" {
        match args.get("mode").and_then(Value::as_str) {
            None | Some("completion") => {}
            Some("progress") if args.contains_key("afterSequence") => {}
            Some("progress") => return Err(invalid("progress requires afterSequence")),
            _ => return Err(invalid("mode must be completion or progress")),
        }
    }
    if let Some(bundle) = args.get("bundle")
        && (bundle.as_object().map(|o| o.len()) != Some(2)
            || !bundle["root"].is_object()
            || !bundle["workflows"].is_array())
    {
        return Err(invalid("bundle requires root and workflows"));
    }
    if let Some(start) = args.get("start")
        && (!start.as_object().is_some_and(|o| {
            o.keys()
                .all(|k| matches!(k.as_str(), "inputData" | "requestContext" | "initialState"))
        }) || start.get("inputData").is_none())
    {
        return Err(invalid("start requires inputData"));
    }
    if let Some(reference) = args.get("definitionRef")
        && (reference.as_object().map(|o| o.len()) != Some(2)
            || !reference["artifactId"].is_string()
            || !reference["versionId"].is_string())
    {
        return Err(invalid("definitionRef requires artifactId and versionId"));
    }

    Ok(())
}
