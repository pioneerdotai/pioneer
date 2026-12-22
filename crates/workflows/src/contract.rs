//! Shared request contract for every authenticated client.
use serde_json::{Value, json};

pub(crate) fn operation(name: &str) -> (&'static str, &'static str, &'static str) {
    match name {
        "workflow_catalog" => (
            "Use kind=decisions with provider for supported Decision models or kind=classifiers for shared resources. Discover roles, tools, questions, mappings and predicates. Use kind=example with query=input for a form or query=message for Markdown review, quick replies and files. Use query=live-review for an editable message shared across runs. Use kind=triggers for schedules, webhooks and event subscriptions. Use kind=code for Python and Node.js availability, inputs and outputs. Use kind=tools for authorized tool schemas. Use kind=schema for the JSON schema. Other examples include timers, product, manifest, classify, recheck, batch, group-issues and github.",
            "",
            "kind query ids cursor provider",
        ),
        "workflow_validate" => (
            "Validate without saving. Returns the draft hash, structured issues and resolved field connections. Provide definition, immutable definitionRef or a bundle.",
            "formatVersion",
            "definition definitionRef bundle inputData workflowId expectedRevision requestContext initialState",
        ),
        "workflow_create" => (
            "Save a new workflow from definition, definitionRef or an atomic bundle. A fresh requestId creates an independent workflow even for an identical definition. Or use cloneFrom {workflowId,revision} for a deep copy. Optional start accepts inputData, requestContext, initialState, resourceId, startPaused and perStep.",
            "formatVersion requestId",
            "definition definitionRef bundle start cloneFrom",
        ),
        "workflow_get" => (
            "Read a graph, summary or history. Use view=compare with revision and otherRevision or view=export to obtain a portable bundle. Validate that bundle before importing with workflow_create.",
            "workflowId",
            "revision view cursor otherRevision",
        ),
        "workflow_list" => (
            "List workflows, or select workflowId or view=runs for runs. view=stats counts matching runs by status. Use fromDate/toDate (inclusive Unix milliseconds), resourceId, status, pageSize (1..100), cursor and optional fields.",
            "",
            "workflowId status cursor view fromDate toDate resourceId pageSize fields",
        ),
        "workflow_update" => (
            "Publish a complete new definition with its formatVersion, or set archived. Current runs keep their revisions. For explicit history cleanup pass only deleteRunId or pruneBefore (Unix ms, up to 12 terminal runs per command).",
            "workflowId expectedRevision requestId",
            "formatVersion definition definitionRef bundle archived deleteRunId pruneBefore",
        ),
        "workflow_run" => (
            "Start a pinned revision. Optional resourceId groups runs for history. startPaused=true prepares a run without dispatch. perStep=true pauses at stage boundaries including nested workflows.",
            "workflowId revision inputData requestId",
            "requestContext initialState perStep resourceId startPaused",
        ),
        "workflow_schedule_list" => (
            "List triggers, optionally by workflowId. Pass scheduleId for detail including a private webhook URL when authorized. With scheduleId and view=history read paginated occurrences. Check queuedAt for the single pending calendar slot. Published means admitted, inspect runId for final status.",
            "",
            "workflowId scheduleId view cursor",
        ),
        "workflow_schedule_set" => (
            "Manage one independent trigger. Create with workflowId, revision, trigger and optional inputData and stable scheduleKey. Other actions require scheduleId. Update preserves omitted fields and pins the selected revision. Set overlapPolicy for recurring timers. run_now bypasses overlap checks without changing nextFireAt. Pause/finish/delete leave admitted runs intact. Times are Unix seconds. See workflow_catalog kind=triggers.",
            "workflowId action requestId",
            "revision trigger inputData scheduleId scheduleKey expectedGeneration requestContext initialState metadata overlapPolicy",
        ),
        "workflow_run_fork" => (
            "Continue from a step on the same or a compatible revision. Get beforeCheckpointId from workflow_run_get view=steps and pass it as checkpointId. For nested replay supply childRunId, its local targetPath and checkpointId, and the source root revision. For a foreach target, pass itemIndex to retain other completed items. Preview first with preview=true (no writes). Review reusedSteps, repeatedSteps, approvals and issues. Omit preview and send requestId and the returned previewHash to create a linked run.",
            "sourceRunId checkpointId targetPath revision requestId",
            "preview previewHash overrides itemIndex childRunId perStep",
        ),
        "workflow_run_get" => (
            "Read status, progress and available actions. Use view=steps for execution outcomes and checkpoints or view=events for changes after a sequence. Both accept pageSize and nextCursor as cursor. Use view=diagnostics for timing and errors. includeUsage adds provider totals. fields selects response keys, withNestedWorkflows adds child summaries, stateKeys filters included state. To read one private review revision explicitly use view=message, suspensionId and messageVersion.",
            "runId",
            "view afterSequence cursor pageSize includeState includeUsage fields stateKeys withNestedWorkflows suspensionId messageVersion",
        ),
        "workflow_run_wait" => (
            "Call once with runId to wait for completion, suspension, pause or a blocked run. On suspension inspect kind. Messages await the user in the timeline. No default timeout. For the next change only, set mode=progress and pass afterSequence. For live parts use mode=stream with afterSequence and continue with throughSequence and streamCursor. Runs with messages omit live text, custom parts and the final result from the stream. For durable events use mode=events with afterSequence, then continue from throughSequence. timeoutMs ends only this wait.",
            "runId",
            "mode afterSequence timeoutMs pageSize streamCursor includeUsage",
        ),
        "workflow_run_result" => (
            "Read the run result or one completed step or branch by ID. includeState returns committed state. includeInput adds run or step input, includeUsage adds provider totals.",
            "runId",
            "stepPath cursor includeState includeInput includeUsage stateKeys",
        ),
        "workflow_run_pause" => (
            "Stop before dispatching the next step. Already accepted work can finish.",
            "runId requestId",
            "",
        ),
        "workflow_message_update" => (
            "Update the Markdown of a pending editable workflow message at expectedVersion. For append send only new text. For replace send the entire revised report. Set notify=true for urgent updates. Returns the new version. Never submits a reply.",
            "runId suspensionId expectedVersion markdown requestId",
            "notify",
        ),
        "workflow_run_resume" => (
            "Resume a pause by runId. To recheck active work without replay use recover=true with runId or a workflowId and optional cursor. Pass expectedSequence for conditional resume, required in per-step mode. With expectedSequence, perStep=true advances one stage and pauses again, false continues automatically. Only for a form (kind=input), relay the user's answer with suspensionId or a unique resumeLabel and schema-valid resumeData. Messages require a human reply in the timeline. Protected actions require human approval.",
            "requestId",
            "runId suspensionId resumeLabel resumeData expectedSequence perStep recover workflowId cursor",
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
            "cloneFrom" => {
                json!({"type":"object","required":["workflowId","revision"],"properties":{"workflowId":{"type":"string"},"revision":{"type":"integer","minimum":1}},"additionalProperties":false})
            }
            "pageSize" if name == "workflow_list" => {
                json!({"type":"integer","minimum":1,"maximum":100,"default":50})
            }
            "view" if name == "workflow_list" => json!({"type":"string","enum":["runs","stats"]}),
            "pageSize" | "otherRevision" | "expectedSequence" | "messageVersion"
            | "expectedVersion" => {
                json!({"type":"integer","minimum":1})
            }
            "includeUsage" => {
                json!({"type":"boolean","description":"Read current provider totals by step and purpose. Background work can add charges after completion. Report externalUsage.samples separately as non-additive CLI counters."})
            }
            "notify"
            | "recover"
            | "withNestedWorkflows"
            | "startPaused"
            | "includeInput"
            | "includeState"
            | "perStep"
            | "archived"
            | "preview" => {
                json!({"type":"boolean"})
            }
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
                "resumeData":{"description":"User-supplied form answer only. Cannot answer a timeline message or grant approval."}
            },"additionalProperties":false}),
            "formatVersion" => json!({"type":"integer","enum":[1]}),
            "trigger" => {
                json!({"type":"object","required":["kind"],"description":"Use a scheduled_at, interval, cron, external webhook, dependency task_events or workflow_events trigger. See workflow_catalog kind=triggers.","properties":{
                "kind":{"enum":["scheduled_at","interval","cron","external","dependency","workflow_events"]},
                "endAt":{"type":"integer","minimum":0,"description":"Inclusive Unix seconds for interval and cron."},"scheduledAt":{"type":"integer"},"intervalSeconds":{"type":"integer"},"intervalAnchorAt":{"type":"integer"},"timezone":{"type":"string"},"cronExpr":{"type":"string"},
                "catchUpPolicy":{"type":"object","properties":{"mode":{"enum":["skip_missed","run_once_for_latest_missed","run_all_missed"]},"maxCount":{"type":"integer"}}},
                "source":{"const":"webhook"},"policy":{"type":"object","description":"mode=task_events, dependsOnTaskIds, events and optional schedule"},
                "workflowIds":{"type":"array","items":{"type":"string"}},"events":{"type":"array","items":{"type":"string"}},"schedule":{"type":"object"}
            },"additionalProperties":false})
            }
            "overlapPolicy" => json!({"type":"string","enum":["allow","skip","queue_latest"],
                "description":"Recurring timers only. With a previous scheduled run unfinished (including waiting for input), skip drops ticks (default for new timers), queue_latest keeps just the newest tick until completion, allow starts each tick independently."}),
            "metadata" => json!({"type":"object"}),
            "action" => {
                json!({"type":"string","enum":["create","update","pause","resume","finish","delete","run_now"]})
            }
            "expectedGeneration" | "expectedRevision" | "revision" => {
                json!({"type":"integer","minimum":1})
            }
            "mode" => {
                json!({"type":"string","enum":["completion","progress","events","stream"],"default":"completion"})
            }
            "fromDate" | "toDate" | "pruneBefore" | "afterSequence" => {
                json!({"type":"integer","minimum":0})
            }
            "timeoutMs" => {
                json!({"type":"integer","minimum":0,"description":"Optional observation window in milliseconds. Omit to keep waiting. Zero returns immediately."})
            }
            "definition" => {
                json!({"type":"object","description":"Mastra id, inputSchema, outputSchema and graph of bail, tripwire, sleep, sleepUntil, input, readMessage, agent, classifier, state, mapping, tool, Python or Node.js code, parallel, conditional, loop, foreach and pinned workflow steps with optional retryConfig. See workflow_catalog."})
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
                json!({"type":"object","properties":{"resourceId":{"type":"string"},"perStep":{"type":"boolean"},"startPaused":{"type":"boolean"},"inputData":{},"initialState":{},"requestContext":{}},"required":["inputData"],"additionalProperties":false})
            }
            "fields" | "stateKeys" | "ids" => json!({"type":"array","items":{"type":"string"}}),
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
    if matches!(name, "workflow_run_get" | "workflow_run_result") {
        shape["if"] = json!({"required":["stateKeys"]});
        shape["then"] =
            json!({"required":["includeState"],"properties":{"includeState":{"const":true}}});
    }
    if name == "workflow_run_get" {
        shape["allOf"] = json!([{
            "if":{"anyOf":[{"required":["suspensionId"]},{"required":["messageVersion"]},
                {"required":["view"],"properties":{"view":{"const":"message"}}}]},
            "then":{"required":["view","suspensionId","messageVersion"],"properties":{"view":{"const":"message"}},"maxProperties":4}
        }]);
    }
    if name == "workflow_run_resume" {
        shape["dependentRequired"] = json!({"suspensionId":["resumeData"],"resumeLabel":["resumeData"],"perStep":["expectedSequence"]});
        shape["oneOf"] = json!([
            {"required":["runId"],"not":{"anyOf":[{"required":["workflowId"]},{"required":["cursor"]},{"required":["recover"]}]},"oneOf":[{"not":{"required":["resumeData"]}},{"required":["suspensionId"],"not":{"required":["perStep"]}},{"required":["resumeLabel"],"not":{"required":["perStep"]}}]},
            {"required":["recover"],"properties":{"recover":{"const":true}},"not":{"anyOf":[{"required":["resumeData"]},{"required":["perStep"]}]},"oneOf":[{"required":["workflowId"],"not":{"required":["expectedSequence"]}},{"required":["runId"],"not":{"required":["cursor"]}}]}
        ]);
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
    if name == "workflow_run_get" {
        let message = args.get("view").and_then(Value::as_str) == Some("message");
        if (message || args.contains_key("messageVersion") || args.contains_key("suspensionId"))
            && !(message
                && args.contains_key("messageVersion")
                && args.contains_key("suspensionId")
                && args.len() == 4)
        {
            return Err(invalid(
                "Use runId, view=message, suspensionId and messageVersion together",
            ));
        }
    }
    if name == "workflow_run_resume" {
        let bulk = args.contains_key("workflowId");
        if bulk == args.contains_key("runId")
            || (args.contains_key("cursor") && !bulk)
            || (bulk && args.contains_key("expectedSequence"))
            || ((bulk || args.contains_key("recover"))
                && (args.get("recover") != Some(&Value::Bool(true))
                    || args.contains_key("resumeData")
                    || args.contains_key("perStep")))
        {
            return Err(invalid(
                "resume requires runId. For recovery use recover=true and either runId or workflowId",
            ));
        }
    }
    if args.contains_key("stateKeys") && args.get("includeState") != Some(&Value::Bool(true)) {
        return Err(invalid("stateKeys requires includeState=true"));
    }
    if args.contains_key("scheduleKey")
        && (args.get("action").and_then(Value::as_str) != Some("create")
            || !args["scheduleKey"].as_str().is_some_and(|s| {
                !s.trim().is_empty() && s.len() <= 256 && !s.chars().any(char::is_control)
            }))
    {
        return Err(invalid("scheduleKey is a nonempty create-only identifier"));
    }
    if name == "workflow_validate"
        && args.contains_key("workflowId") != args.contains_key("expectedRevision")
    {
        return Err(invalid(
            "provide both workflowId and expectedRevision for an edit",
        ));
    }
    if name == "workflow_run_resume"
        && usize::from(args.contains_key("suspensionId"))
            + usize::from(args.contains_key("resumeLabel"))
            != usize::from(args.contains_key("resumeData"))
    {
        return Err(invalid(
            "provide resumeData with exactly one suspensionId or resumeLabel",
        ));
    }
    if name == "workflow_run_resume"
        && args.contains_key("perStep")
        && (!args.contains_key("expectedSequence") || args.contains_key("resumeData"))
    {
        return Err(invalid(
            "perStep requires expectedSequence and an operator pause",
        ));
    }
    if name == "workflow_get"
        && args.get("view").is_some_and(|v| v == "compare")
        && !args.contains_key("otherRevision")
    {
        return Err(invalid("compare requires otherRevision"));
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
        if !matches!(
            args.get("action").and_then(Value::as_str),
            Some("create" | "update")
        ) && [
            "trigger",
            "inputData",
            "requestContext",
            "initialState",
            "revision",
            "metadata",
            "overlapPolicy",
        ]
        .iter()
        .any(|k| args.contains_key(*k))
        {
            return Err(invalid(
                "only create and update accept schedule configuration",
            ));
        }
        if let Some(policy) = args.get("overlapPolicy")
            && !matches!(policy.as_str(), Some("allow" | "skip" | "queue_latest"))
        {
            return Err(invalid("overlapPolicy must be allow, skip or queue_latest"));
        }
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
            Some("update" | "pause" | "resume" | "finish" | "delete" | "run_now")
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
            Some("progress" | "events" | "stream") if args.contains_key("afterSequence") => {}
            Some("progress" | "events" | "stream") => {
                return Err(invalid("progress, events and stream require afterSequence"));
            }
            _ => {
                return Err(invalid(
                    "mode must be completion, progress, events or stream",
                ));
            }
        }
    }
    if let Some(clone) = args.get("cloneFrom")
        && (clone.as_object().map(|o| o.len()) != Some(2)
            || !clone["workflowId"].is_string()
            || !clone["revision"].as_i64().is_some_and(|n| n > 0)
            || ["definition", "definitionRef", "bundle"]
                .iter()
                .any(|k| args.contains_key(*k)))
    {
        return Err(invalid(
            "use cloneFrom with workflowId and revision as the only definition source",
        ));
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
            o.keys().all(|k| {
                matches!(
                    k.as_str(),
                    "inputData"
                        | "requestContext"
                        | "initialState"
                        | "perStep"
                        | "resourceId"
                        | "startPaused"
                )
            })
        }) || start.get("perStep").is_some_and(|v| !v.is_boolean())
            || start.get("startPaused").is_some_and(|v| !v.is_boolean())
            || start.get("inputData").is_none())
    {
        return Err(invalid("start requires inputData"));
    }
    if let Some(tag) = args
        .get("resourceId")
        .or_else(|| args.get("start")?.get("resourceId"))
        && !tag.as_str().is_some_and(|t| {
            !t.trim().is_empty() && t.len() <= 256 && !t.chars().any(char::is_control)
        })
    {
        return Err(invalid("invalid resourceId"));
    }
    if name == "workflow_update"
        && (args.contains_key("deleteRunId") || args.contains_key("pruneBefore"))
        && args.len() != 4
    {
        return Err(invalid(
            "history cleanup requires exactly one selection and no edits",
        ));
    }
    if name == "workflow_list"
        && (args
            .get("view")
            .is_some_and(|v| v != "runs" && v != "stats")
            || args
                .get("pageSize")
                .and_then(Value::as_u64)
                .is_some_and(|n| n > 100)
            || args.get("fromDate").and_then(Value::as_u64).unwrap_or(0)
                > args
                    .get("toDate")
                    .and_then(Value::as_u64)
                    .unwrap_or(u64::MAX)
            || (args.get("view").is_some_and(|v| v == "stats")
                && ["fields", "cursor", "pageSize"]
                    .iter()
                    .any(|k| args.contains_key(*k))))
    {
        return Err(invalid("invalid history window or view"));
    }
    if name == "workflow_run_wait"
        && args.contains_key("streamCursor")
        && !args.get("mode").is_some_and(|v| v == "stream")
    {
        return Err(invalid("streamCursor requires mode=stream"));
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
