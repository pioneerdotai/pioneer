use super::*;
use anyhow::{Context, bail, ensure};
use pioneer_crud::CrudStore;
use std::sync::Arc;

pub(super) fn string<'a>(v: &'a Value, key: &str) -> Result<&'a str> {
    v[key]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .with_context(|| format!("invalid {key}"))
}

pub(crate) async fn load(store: &CrudStore, scope: &Scope, id: &str, kind: &str) -> Result<Record> {
    Ok(store
        .workflow_record(scope, id)
        .await?
        .filter(|r| r.kind == kind)
        .context("not_found")?)
}

// Pin execution semantics independently of the document format.
const COMPILER_VERSION: &str = "1";

/// Keep the authoring document separate from the mutable head.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Revision {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pins: bundle::Pins,
    #[serde(default)]
    tools: Vec<ProgramTool>,
    format_version: u32,
    compiler: String,
    created_at: u64,
    author: String,
    digest: String,
    document: String,
}
impl Revision {
    pub(super) fn digest(document: &str, pins: &bundle::Pins) -> Result<String> {
        if pins.is_empty() {
            return Ok(hash(&[document]));
        }
        Ok(hash(&[document, &serde_json::to_string(pins)?]))
    }
    pub(super) fn encode(
        scope: &Scope,
        document: String,
        tools: &[ProgramTool],
        pins: &bundle::Pins,
    ) -> Result<String> {
        Ok(serde_json::to_string(&Self {
            pins: pins.clone(),
            tools: tools.to_vec(),
            format_version: 1,
            compiler: COMPILER_VERSION.into(),
            author: scope.owner.clone(),
            created_at: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs(),
            digest: Self::digest(&document, pins)?,
            document,
        })?)
    }
    pub(super) fn decode(row: &Record) -> Result<Self> {
        let mut rev: Self = serde_json::from_str(&row.body)?;
        ensure!(
            rev.digest == Self::digest(&rev.document, &rev.pins)?,
            "revision_corrupt"
        );
        // Older snapshots prefixed the compiler version. Normalize the known
        // version on read and preserve unknown identifiers for inspection.
        if rev.compiler.strip_prefix('r') == Some(COMPILER_VERSION) {
            rev.compiler = COMPILER_VERSION.into();
        }
        Ok(rev)
    }

    pub(super) fn compile(&self) -> Result<Plan> {
        ensure!(
            self.format_version == 1 && self.compiler == COMPILER_VERSION,
            Issue::new(
                "unsupported_feature",
                "formatVersion",
                "This revision requires another compiler."
            )
        );
        Plan::compile_pinned(
            serde_json::from_str(&self.document)?,
            self.tools.clone(),
            self.pins.clone(),
        )
    }

    // Return the saved bytes as JSON even when the currently installed compiler
    // cannot describe them. Never serialize an incomplete subset over a revision.
    async fn describe(
        &self,
        view: &mut Value,
        host: &dyn Host,
        store: &CrudStore,
        scope: &Scope,
        id: &str,
    ) -> Result<()> {
        let raw: Value = serde_json::from_str(&self.document)?;
        view["hash"] = json!(self.digest);
        view["createdAt"] = json!(self.created_at);
        view["author"] = json!(self.author);
        view["compiler"] = json!(self.compiler);
        view["formatVersion"] = json!(self.format_version);
        view["title"] = json!(raw["description"].as_str().or_else(|| raw["id"].as_str()));
        view["agentCount"] = Value::Null;
        let mut issues = Vec::new();
        match self.compile() {
            Ok(mut plan) => {
                if let Err(error) =
                    bundle::link(store, scope, &mut plan, Some(id), Default::default()).await
                {
                    issues.push(Issue::from_error(&error));
                }
                issues.extend(plan.resource_issues(host));
                let mut summary = plan.summary();
                view["dependencies"] = summary["dependencies"].take();
                view["connections"] = summary["connections"].take();
                for key in [
                    "metadata",
                    "stepMetadata",
                    "stepOutputs",
                    "finalOutput",
                    "parallel",
                    "branches",
                    "nodes",
                    "loops",
                    "retryPolicies",
                    "foreach",
                ] {
                    view[key] = summary[key].take();
                }
                view["agentCount"] = summary["agents"].take();
                view["readOnly"] = json!(false);
            }
            Err(err) => {
                issues.extend(Issue::from_error(&err).all());
                view["readOnly"] = json!(true);
                view["availableActions"] = json!(["get"]);
            }
        }
        if !issues.is_empty()
            && let Some(actions) = view["availableActions"].as_array_mut()
        {
            actions.retain(|a| a != "run");
        }
        view["issues"] = json!(issues);
        view["definition"] = raw;
        Ok(())
    }
}

/// Read a pinned revision in a server-authorized scope. No live agent, tool
/// resolution or invocation is required to inspect a saved document.
pub async fn workflow_snapshot(
    store: &CrudStore,
    scope: &Scope,
    id: &str,
    revision: i64,
) -> Result<pioneer_protocol::WorkflowGetResponse> {
    let head = load(store, scope, id, "workflow").await?;
    ensure!((1..=head.version).contains(&revision), "not_found");
    let row = load(store, scope, &revision_key(id, revision), "revision").await?;
    let saved = Revision::decode(&row)?;
    let plan = saved.compile()?;
    Ok(pioneer_protocol::WorkflowGetResponse {
        workflow_id: id.to_owned(),
        head_revision: head.version,
        revision,
        definition: serde_json::from_str(&saved.document)?,
        pinned_revisions: plan
            .pins
            .iter()
            .map(|(id, pin)| (id.clone(), pin.revision))
            .collect(),
        tool_effects: plan
            .executables()
            .filter_map(|step| match &step.op {
                Op::Tool(spec) => {
                    let id = step
                        .repeat
                        .as_ref()
                        .map_or(&step.id, |repeat| &repeat.body_id);
                    Some((id.clone(), spec.effect.clone()))
                }
                _ => None,
            })
            .collect(),
        connections: plan.connections,
        step_outputs: plan.outputs,
        schedules: triggers::viewer_schedules(store, scope, id, revision).await?,
    })
}

pub(crate) async fn definition(
    store: &CrudStore,
    scope: &Scope,
    id: &str,
    rev: i64,
) -> Result<Plan> {
    let row = load(store, scope, &revision_key(id, rev), "revision").await?;
    let mut plan = Revision::decode(&row)?.compile()?;
    bundle::link(store, scope, &mut plan, Some(id), Default::default()).await?;
    Ok(plan)
}

/// Created by a trusted adapter, never deserialized from request arguments.
/// The host resolves the authenticated scope on every call, including replay.
pub struct WorkflowService {
    pub host: Arc<dyn Host>,
    pub store: Arc<CrudStore>,
    pub origin: Origin,
    pub allowed: Vec<String>,
}

impl WorkflowService {
    // The advertised command set follows this client. Never filter user-defined
    // JSON in a result or a saved definition.
    fn project(&self, value: &mut Value) {
        if value.get("availableActions").is_some() {
            let prefix = if value.get("runId").is_some() {
                "workflow_run_"
            } else {
                "workflow_"
            };
            if let Some(items) = value["availableActions"].as_array_mut() {
                items.retain(|item| {
                    item.as_str()
                        .is_some_and(|name| self.allowed.contains(&format!("{prefix}{name}")))
                });
            }
            if value.get("readOnly").is_some() {
                let editable = value["availableActions"]
                    .as_array()
                    .is_some_and(|items| items.iter().any(|item| item == "update"));
                value["readOnly"] = json!(!editable);
            }
        }
        if let Some(last) = value.get_mut("lastRun") {
            self.project(last)
        }
        if let Some(items) = value.get_mut("items").and_then(Value::as_array_mut) {
            for item in items {
                self.project(item)
            }
        }
        if let Some(commands) = value.get_mut("commands") {
            *commands = json!(self.allowed);
        }
    }

    pub async fn command(&self, name: &str, args: &Value) -> Result<Value> {
        self.command_with_activity(name, args, None).await
    }

    pub(crate) async fn command_with_activity(
        &self,
        name: &str,
        args: &Value,
        activity: Option<&(dyn Fn() + Sync)>,
    ) -> Result<Value> {
        ensure!(
            pioneer_tools::WORKFLOW_DOMAIN_TOOL_NAMES.contains(&name)
                && pioneer_tools::launch_catalog_original(name).is_none()
                && self.allowed.iter().any(|op| op == name),
            "access_denied"
        );
        contract::validate(name, args)?;
        let mut response = if name == "workflow_run_wait" {
            let scope = self.host.authorize(&self.origin, name).await?;
            let id = string(args, "runId")?;
            if matches!(args["mode"].as_str(), Some("events" | "stream")) {
                self.require_read(&scope, "workflow_run_get").await?;
            }
            if args["mode"] == "stream" || args["includeUsage"] == true {
                self.require_read(&scope, "workflow_run_result").await?;
            }
            let (run, row, mut view) = self.wait_for_run(&scope, id, args, activity).await?;
            ensure!(
                self.host.authorize(&self.origin, name).await? == scope,
                "access_denied"
            );
            if matches!(args["mode"].as_str(), Some("events" | "stream")) {
                self.require_read(&scope, "workflow_run_get").await?;
                self.event_page(&scope, &row, &run, id, args, &mut view)
                    .await?;
            }
            if args["mode"] == "stream" || args["includeUsage"] == true {
                self.require_read(&scope, "workflow_run_result").await?;
                if args["includeUsage"] == true {
                    view["usage"] = self.usage(&scope, &run, id, id).await?;
                } else {
                    self.authorize_tree(&run).await?;
                }
                // Streaming is an observation channel. Raw outputs of a human
                // conversation require an explicit, authorized result read.
                if args["mode"] == "stream"
                    && run.status == Status::Succeeded
                    && !run.message_workflow
                {
                    let mut hydrated = run.clone();
                    hydrated
                        .hydrate(&self.store, &scope, &row.workflow_id)
                        .await?;
                    view["result"] = hydrated.outputs.last().context("missing output")?.clone();
                }
            }
            self.filter_task_actions(&run, &mut view).await;
            view
        } else {
            self.authorized_command(name, args).await?
        };
        if matches!(
            name,
            "workflow_create" | "workflow_run" | "workflow_run_resume" | "workflow_run_fork"
        ) && response["runId"].is_string()
            && args["recover"] != true
            && response["status"] != "paused"
            && args["preview"] != true
            && [
                "workflow_run_wait",
                "workflow_run_get",
                "workflow_run_result",
            ]
            .iter()
            .all(|op| self.allowed.iter().any(|a| a.as_str() == *op))
            && self.host.live_stream().is_some()
        {
            response["stream"] =
                json!({"runId":response["runId"],"mode":"stream","afterSequence":0});
        }
        self.project(&mut response);
        if name == "workflow_run_get"
            && let Some(fields) = args["fields"].as_array()
        {
            response
                .as_object_mut()
                .context("invalid run view")?
                .retain(|k, _| {
                    matches!(
                        k.as_str(),
                        "runId"
                            | "rootRunId"
                            | "workflowId"
                            | "sequence"
                            | "nextCursor"
                            | "resetRequired"
                            | "throughSequence"
                    ) || fields.iter().any(|field| field == k.as_str())
                });
        }
        Ok(response)
    }

    async fn parse(
        &self,
        scope: &Scope,
        args: &Value,
        previous: Option<&Plan>,
        writes: &mut Vec<(Record, Option<i64>)>,
    ) -> Result<Plan> {
        ensure!(
            args["formatVersion"].as_i64() == Some(1),
            Issue::new(
                "unsupported_feature",
                "formatVersion",
                "This compiler supports formatVersion 1."
            )
        );
        let package = args.get("bundle");
        ensure!(
            package.is_none()
                || (args.get("definition").is_none() && args.get("definitionRef").is_none()),
            "ambiguous_update"
        );
        let raw = match (
            package
                .map(|p| &p["root"])
                .or_else(|| args.get("definition")),
            args.get("definitionRef"),
        ) {
            (Some(raw), None) => raw.clone(),
            (None, Some(r)) => {
                let b = self
                    .host
                    .artifact(
                        &self.origin,
                        string(r, "artifactId")?,
                        string(r, "versionId")?,
                    )
                    .await
                    .map_err(|_| {
                        Issue::new(
                            "artifact_unavailable",
                            "definitionRef",
                            "The requested artifact version is unavailable.",
                        )
                    })?;
                graph::parse_json(&b).map_err(|_| {
                    Issue::new(
                        "invalid_definition",
                        "definitionRef",
                        "Expected JSON with unique object keys.",
                    )
                })?
            }
            _ => {
                return Err(Issue::new(
                    "invalid_definition",
                    "definition",
                    "Provide exactly one definition or definitionRef.",
                )
                .into());
            }
        };
        if let Some(base) = previous {
            ensure!(raw["id"] == base.doc.id, "immutable_key");
        }
        let prior = previous.map(|p| p.pins.clone()).unwrap_or_default();
        self.compile_bundle(scope, raw, args, prior, writes).await
    }

    pub(super) async fn receipt(
        &self,
        scope: &Scope,
        key: &str,
        signature: &str,
    ) -> Result<Option<Value>> {
        let Some(row) = self.store.workflow_record(scope, key).await? else {
            return Ok(None);
        };
        let data: Value = serde_json::from_str(&row.body)?;
        ensure!(
            row.kind == "receipt" && data["signature"] == signature,
            "request_conflict"
        );
        Ok(Some(data["result"].clone()))
    }

    async fn authorized_command(&self, name: &str, args: &Value) -> Result<Value> {
        let scope = self.host.authorize(&self.origin, name).await?;
        if name == "workflow_run_resume" && args["recover"] == true {
            self.require_read(&scope, "workflow_run_get").await?;
            if args.get("workflowId").is_some() {
                self.require_read(&scope, "workflow_list").await?;
            }
        }
        // Only unaddressed controls can rebase. An answer must never be
        // retargeted to a subsequent invocation sharing the same label.
        let control = matches!(
            name,
            "workflow_run_pause" | "workflow_run_cancel" | "workflow_run_resume"
        );
        let rebase =
            control && args.get("resumeData").is_none() && args.get("expectedSequence").is_none();
        let mut retries_left = 2;
        loop {
            match self.execute(name, args, scope.clone()).await {
                Err(err)
                    if rebase && retries_left > 0 && err.to_string() == "revision_conflict" =>
                {
                    retries_left -= 1;
                    tokio::task::yield_now().await
                }
                Err(err) if control => {
                    // A winner may commit after the first receipt lookup but
                    // before validation of the now closed suspension.
                    let (key, signature) = request_identity(&scope, name, args)?;
                    return self.receipt(&scope, &key, &signature).await?.ok_or(err);
                }
                result => return result,
            }
        }
    }

    async fn execute(&self, name: &str, args: &Value, scope: Scope) -> Result<Value> {
        match name {
            "workflow_message_update" => return self.update_message(&scope, args).await,
            "workflow_run_get" if args["view"] == "message" => {
                return self.message_version(&scope, args).await;
            }
            "workflow_schedule_list" => return self.schedules(&scope, args).await,
            "workflow_schedule_set" => return self.set_schedule(&scope, args).await,
            "workflow_catalog" => {
                if args["kind"] == "decisions" {
                    return Ok(
                        json!({"models":self.host.decision_models(&self.origin,args["provider"].as_str().unwrap_or("")).await?}),
                    );
                }
                if args["kind"] == "classifiers" {
                    let mut models = vec![];
                    for mut item in self
                        .catalog_workflows(&scope, args)
                        .await?
                        .as_array()
                        .into_iter()
                        .flatten()
                        .cloned()
                    {
                        let Some(wf) = item["workflowId"].as_str() else {
                            continue;
                        };
                        let Some(rev) = item["revision"].as_i64() else {
                            continue;
                        };
                        let row =
                            load(&self.store, &scope, &revision_key(wf, rev), "revision").await?;
                        let doc = Revision::decode(&row)?.compile()?.doc;
                        if let [node] = doc.graph.as_slice()
                            && node["type"] == "classifier"
                            && node.get("questions").is_some()
                        {
                            item["classifierId"] = item["workflowId"].clone();
                            item["questions"] = node["questions"].clone();
                            models.push(item);
                        }
                    }
                    return Ok(json!({"classifiers":models}));
                }
                let mut out = catalog(args, &*self.host)?;
                if matches!(args["kind"].as_str(), Some("workflows" | "workflow")) {
                    out["workflows"] = self.catalog_workflows(&scope, args).await?;
                }
                if matches!(
                    args["kind"].as_str(),
                    None | Some("tools" | "tool" | "summary")
                ) {
                    let mut tools = self.host.catalog(&self.origin).await?;
                    tools.retain(|t| {
                        args["ids"]
                            .as_array()
                            .is_none_or(|a| a.iter().any(|s| s == &t.id))
                            && t.id.to_lowercase().contains(
                                &args["query"].as_str().unwrap_or_default().to_lowercase(),
                            )
                    });
                    out["tools"] = json!(tools);
                }
                return Ok(out);
            }
            "workflow_validate" => {
                // Bind even failed validation to the submitted draft. Immutable
                // artifact versions and optional input participate in this hash.
                let mut draft = args.clone();
                draft.sort_all_objects();
                let draft_hash = hash(&[&serde_json::to_string(&draft)?]);
                let validation: Result<_> = async {
                    let previous = if let Some(id) = args["workflowId"].as_str() {
                        let expected = args["expectedRevision"]
                            .as_i64()
                            .context("expectedRevision required")?;
                        let head = load(&self.store, &scope, id, "workflow").await?;
                        ensure!(head.version == expected, "revision_conflict");
                        let row =
                            load(&self.store, &scope, &revision_key(id, expected), "revision")
                                .await?;
                        Some(Revision::decode(&row)?.compile()?)
                    } else {
                        None
                    };
                    let p = self
                        .parse(&scope, args, previous.as_ref(), &mut vec![])
                        .await?;
                    let analysis = p.preflight(&*self.host, &self.origin).await?;
                    if let Some(input) = args.get("inputData") {
                        p.check_input(input)?;
                    }
                    if ["inputData", "requestContext", "initialState"]
                        .iter()
                        .any(|key| args.get(*key).is_some())
                    {
                        context::RunData::default().configure(&p, args, None)?;
                    }
                    for plan in std::iter::once(&p).chain(p.children.values()) {
                        plan.decision_profiles(&*self.host, &self.origin, None)
                            .await?;
                    }
                    Ok((p.summary(), analysis))
                }
                .await;
                let mut result = json!({"draftHash":draft_hash,"valid":validation.is_ok(),
                    "issues":[],"warnings":[],"limits":limits()});
                match validation {
                    Ok((plan, analysis)) => {
                        result["plan"] = plan;
                        program::report(&mut result, analysis);
                    }
                    Err(e) => result["issues"] = json!(Issue::from_error(&e).all()),
                }
                return Ok(result);
            }
            "workflow_list" => return self.history(&scope, args).await,
            "workflow_get" => {
                let id = string(args, "workflowId")?;
                let row = load(&self.store, &scope, id, "workflow").await?;
                let head: Head = serde_json::from_str(&row.body)?;
                let mut v = head.view(&row);
                let summary = triggers::summary(&self.store, &scope, id).await?;
                if !summary.is_null() {
                    v["schedules"] = summary;
                }
                match args["view"].as_str().unwrap_or("definition") {
                    "definition" => {
                        let rev = args["revision"].as_i64().unwrap_or(row.version);
                        let doc =
                            load(&self.store, &scope, &revision_key(id, rev), "revision").await?;
                        v["headRevision"] = row.version.into();
                        v["revision"] = rev.into();
                        let saved = Revision::decode(&doc)?;
                        saved
                            .describe(&mut v, &*self.host, &self.store, &scope, id)
                            .await?;
                    }
                    "export" | "compare" => {
                        let rev = args["revision"].as_i64().unwrap_or(row.version);
                        v["headRevision"] = json!(row.version);
                        v["revision"] = json!(rev);
                        let saved = Revision::decode(
                            &load(&self.store, &scope, &revision_key(id, rev), "revision").await?,
                        )?;
                        v["hash"] = json!(saved.digest);
                        if args["view"] == "export" {
                            v["formatVersion"] = json!(saved.format_version);
                            v["bundle"] = self.export_bundle(&scope, id, rev).await?;
                        } else {
                            let other = args["otherRevision"]
                                .as_i64()
                                .context("invalid otherRevision")?;
                            let right = Revision::decode(
                                &load(&self.store, &scope, &revision_key(id, other), "revision")
                                    .await?,
                            )?;
                            v["otherRevision"] = json!(other);
                            v["otherHash"] = json!(right.digest);
                            v["comparison"] = transfer::compare(
                                &serde_json::from_str::<Value>(&saved.document)?,
                                &serde_json::from_str::<Value>(&right.document)?,
                                &saved.pins,
                                &right.pins,
                            );
                        }
                    }
                    "history" => {
                        let before = args["cursor"]
                            .as_str()
                            .and_then(|s| s.parse::<i64>().ok())
                            .unwrap_or(row.version)
                            .min(row.version);
                        let first = 1;
                        v["revisions"] = json!((first..=before).rev().collect::<Vec<_>>());
                        v["nextCursor"] = Value::Null;
                    }
                    "summary" => {}
                    _ => bail!("unsupported_view"),
                }
                return Ok(v);
            }
            "workflow_run_get" | "workflow_run_result" => {
                return self.read_run(name, args, &scope).await;
            }
            _ => {}
        }
        if name == "workflow_run_fork" && args["preview"] == true {
            // No run, action commits, receipts or notifications on a preview.
            return match Box::pin(self.prepare_fork(&scope, args, &mut vec![])).await {
                Ok(prepared) => Ok(prepared.preview),
                Err(error) if error.is::<Issue>() => Ok(json!({"preview":true,"valid":false,
                    "issues":[Issue::from_error(&error)]})),
                Err(error) => Err(error),
            };
        }
        let (key, signature) = request_identity(&scope, name, args)?;
        if let Some(result) = self.receipt(&scope, &key, &signature).await? {
            return Ok(result);
        }
        // The receipt is keyed by the submitted command, never by allocated
        // dependency ids. Expansion and validation precede atomic publication.
        let mut expanded;
        let args = if let Some(source) = args.get("cloneFrom") {
            self.require_read(&scope, "workflow_get").await?;
            expanded = args.clone();
            expanded["bundle"] = self
                .export_bundle(
                    &scope,
                    string(source, "workflowId")?,
                    source["revision"].as_i64().context("invalid revision")?,
                )
                .await?;
            &expanded
        } else {
            args
        };
        let mut writes = vec![];
        let fork_workflow;
        let mut guard = None;
        let mut actions = vec![];
        let mut preflight = None;
        let mut result = match name {
            "workflow_create" => {
                let plan = self.parse(&scope, args, None, &mut writes).await?;
                if args.get("bundle").is_some() {
                    for dep in std::iter::once(&plan).chain(plan.children.values()) {
                        dep.decision_profiles(&*self.host, &self.origin, None)
                            .await?;
                    }
                }
                preflight = Some(plan.preflight(&*self.host, &self.origin).await?);
                // Each create owns its revision history, even for identical definitions.
                // The request receipt handles retries of the same create.
                let id = format!("wf_{}", uuid::Uuid::new_v4().simple());
                let root_position = writes.len();
                let tools = &plan.tools;
                let body = serde_json::to_string(&plan.doc)?;
                let head = Head {
                    origin: self.origin.clone(),
                    key: plan.doc.id.clone(),
                    title: plan
                        .doc
                        .description
                        .clone()
                        .unwrap_or_else(|| plan.doc.id.clone()),
                    archived: false,
                    agents: plan.agent_count(),
                    digest: Revision::digest(&body, &plan.pins)?,
                };
                writes.push((
                    record(
                        &scope,
                        "workflow",
                        &id,
                        &id,
                        1,
                        serde_json::to_string(&head)?,
                        false,
                    ),
                    None,
                ));
                writes.push((
                    record(
                        &scope,
                        "revision",
                        &revision_key(&id, 1),
                        &id,
                        1,
                        Revision::encode(&scope, body, tools, &plan.pins)?,
                        false,
                    ),
                    None,
                ));
                if let Some(start) = args.get("start") {
                    let mut run = plan
                        .prepare(
                            &*self.host,
                            &self.origin,
                            1,
                            head.title,
                            start["inputData"].clone(),
                            &mut actions,
                        )
                        .await?;
                    run.resource_id = start["resourceId"].as_str().map(str::to_owned);
                    run.per_step = start["perStep"] == true;
                    if start["startPaused"] == true {
                        run.status = Status::Paused;
                    }
                    run.data.configure(&plan, start, None)?;
                    add_run(&scope, &id, run, &mut writes)?
                } else {
                    head.view(&writes[root_position].0)
                }
            }
            "workflow_update"
                if args.get("deleteRunId").is_some() || args.get("pruneBefore").is_some() =>
            {
                let wf = string(args, "workflowId")?;
                guard = Some((
                    wf,
                    args["expectedRevision"]
                        .as_i64()
                        .context("revision_conflict")?,
                ));
                self.prune(&scope, wf, args, &mut writes).await?
            }
            "workflow_update" => {
                let id = string(args, "workflowId")?;
                let row = load(&self.store, &scope, id, "workflow").await?;
                ensure!(
                    Some(row.version) == args["expectedRevision"].as_i64(),
                    "revision_conflict"
                );
                let mut head: Head = serde_json::from_str(&row.body)?;
                let was_archived = head.archived;
                let next = row.version + 1;
                let base = Revision::decode(
                    &load(
                        &self.store,
                        &scope,
                        &revision_key(id, row.version),
                        "revision",
                    )
                    .await?,
                )?;
                // Check the head as well as the proposed replacement. An older
                // client cannot discard an unfamiliar node by omitting it.
                let base_plan = base.compile()?;
                let mut pins = base.pins;
                let mut tools = base.tools;
                let body = if let Some(flag) = args.get("archived") {
                    ensure!(
                        args.get("definition").is_none()
                            && args.get("definitionRef").is_none()
                            && args.get("bundle").is_none(),
                        "ambiguous_update"
                    );
                    head.archived = flag.as_bool().context("invalid archived")?;
                    if was_archived && !head.archived {
                        base_plan.require_resources(&*self.host)?;
                    }
                    base.document
                } else {
                    let plan = self
                        .parse(&scope, args, Some(&base_plan), &mut writes)
                        .await?;
                    preflight = Some(plan.preflight(&*self.host, &self.origin).await?);
                    pins = plan.pins.clone();
                    tools = plan.tools.clone();
                    ensure!(head.key == plan.doc.id, "immutable_key");
                    head.title = plan
                        .doc
                        .description
                        .clone()
                        .unwrap_or_else(|| head.key.clone());
                    head.agents = plan.agent_count();
                    // Older serializers ordered step fields differently. A
                    // no-op edit must preserve the original revision and hash.
                    if serde_json::to_value(&base_plan.doc)? == serde_json::to_value(&plan.doc)? {
                        base.document
                    } else {
                        serde_json::to_string(&plan.doc)?
                    }
                };
                let digest = Revision::digest(&body, &pins)?;
                if head.archived == was_archived
                    && head.digest == digest
                    && pins == base_plan.pins
                    && tools == base_plan.tools
                {
                    guard = Some((id, row.version));
                    head.view(&row)
                } else {
                    head.digest = digest;
                    let updated = record(
                        &scope,
                        "workflow",
                        id,
                        id,
                        next,
                        serde_json::to_string(&head)?,
                        false,
                    );
                    let view = head.view(&updated);
                    writes.push((updated, Some(row.version)));
                    writes.push((
                        record(
                            &scope,
                            "revision",
                            &revision_key(id, next),
                            id,
                            next,
                            Revision::encode(&scope, body, &tools, &pins)?,
                            false,
                        ),
                        None,
                    ));
                    view
                }
            }
            "workflow_run_fork" => {
                // Source outputs are immutable once checkpointed. Re-read
                // permissions, dependencies and exact versions on admission.
                // The existing head guard fences archive and revision races.
                let prepared = Box::pin(self.prepare_fork(&scope, args, &mut actions)).await?;
                fork_workflow = prepared.workflow;
                guard = Some((fork_workflow.as_str(), prepared.head_version));
                let source = string(args, "sourceRunId")?;
                writes.push((
                    record(
                        &scope,
                        "link",
                        &format!("link_{}", prepared.run_id),
                        source,
                        1,
                        String::new(),
                        false,
                    ),
                    None,
                ));
                let mut view = publish_run(
                    &scope,
                    &fork_workflow,
                    prepared.run,
                    &mut writes,
                    prepared.run_id,
                )?;
                view["previewHash"] = prepared.preview["previewHash"].clone();
                view
            }
            "workflow_run" => {
                let id = string(args, "workflowId")?;
                let row = load(&self.store, &scope, id, "workflow").await?;
                let head: Head = serde_json::from_str(&row.body)?;
                ensure!(!head.archived, "archived");
                let rev = args["revision"].as_i64().context("revision required")?;
                let plan = definition(&self.store, &scope, id, rev).await?;
                plan.require_resources(&*self.host)?;
                let title = plan.doc.description.clone().unwrap_or(plan.doc.id.clone());
                let mut run = plan
                    .prepare(
                        &*self.host,
                        &self.origin,
                        rev,
                        title,
                        args["inputData"].clone(),
                        &mut actions,
                    )
                    .await?;
                guard = Some((id, row.version));
                run.resource_id = args["resourceId"].as_str().map(str::to_owned);
                run.per_step = args["perStep"] == true;
                if args["startPaused"] == true {
                    run.status = Status::Paused;
                }
                run.data.configure(&plan, args, None)?;
                add_run(&scope, id, run, &mut writes)?
            }
            "workflow_run_resume" if args["recover"] == true => {
                self.recover(&scope, args, &mut writes).await?
            }
            "workflow_run_pause" | "workflow_run_resume" | "workflow_run_cancel" => {
                let row = load(&self.store, &scope, string(args, "runId")?, "run").await?;
                let mut run: Run = serde_json::from_str(&row.body)?;
                if let Some(expected) = args["expectedSequence"].as_i64()
                    && row.version != expected
                {
                    // An identical concurrent submission can have committed
                    // between the initial receipt lookup and this snapshot.
                    return self
                        .receipt(&scope, &key, &signature)
                        .await?
                        .context("sequence_conflict");
                }
                if name == "workflow_run_resume" && run.per_step && args.get("resumeData").is_none()
                {
                    ensure!(args.get("expectedSequence").is_some(), "sequence_conflict");
                }
                if let Some(mode) = args["perStep"].as_bool() {
                    ensure!(
                        run.status == Status::Paused
                            && args.get("resumeData").is_none()
                            && args.get("expectedSequence").is_some(),
                        "invalid_transition"
                    );
                    run.per_step = mode;
                }
                let addressed = name == "workflow_run_resume" && args.get("resumeData").is_some();
                let already_requested = matches!(
                    (name, run.status),
                    ("workflow_run_pause", Status::Paused | Status::Pausing)
                        | ("workflow_run_cancel", Status::Cancelling)
                        | ("workflow_run_resume", Status::Running)
                );
                if !addressed
                    && (run.status.terminal()
                        || already_requested
                        || (name == "workflow_run_cancel" && run.cancel_requested))
                {
                    guard = Some((string(args, "runId")?, row.version));
                    run.view(&row)
                } else {
                    if name == "workflow_run_cancel" {
                        for (_, binding) in run.all_open_bindings() {
                            self.host
                                .authorize_binding(&self.origin, binding, name)
                                .await?;
                        }
                    }
                    if addressed {
                        let target = match args["resumeLabel"].as_str() {
                            Some(label) => run.suspension_by_label(label)?,
                            None => string(args, "suspensionId")?.to_owned(),
                        };
                        run.answer(
                            &target,
                            suspension::Reply::Data(args["resumeData"].clone()),
                            None,
                        )?;
                    } else {
                        run.tree_control(name, args["reason"].as_str().map(str::to_owned))?;
                    }
                    let (updated, event) =
                        run.snapshot(&scope, &row.id, &row.workflow_id, row.version + 1)?;
                    let view = run.view(&updated);
                    writes.extend(triggers::transition(updated, event)?);
                    view
                }
            }
            _ => bail!("unknown_operation"),
        };
        if args.get("bundle").is_some() {
            result["bundle"] = Value::Array(
                writes
                    .iter()
                    .filter(|(r, _)| r.kind == "workflow")
                    .map(|(r, _)| {
                        let h: Head = serde_json::from_str(&r.body)?;
                        Ok(json!({"key":h.key,"workflowId":r.id,"revision":r.version}))
                    })
                    .collect::<Result<Vec<_>>>()?,
            );
        }
        if let Some(analysis) = preflight {
            program::report(&mut result, analysis);
        }
        let wf = string(&result, "workflowId")?;
        writes.push((
            record(
                &scope,
                "receipt",
                &key,
                wf,
                1,
                json!({"signature":signature,"result":result}).to_string(),
                false,
            ),
            None,
        ));
        if !self
            .store
            .publish_workflow(&scope, guard, writes, &actions)
            .await?
        {
            let receipt = self.receipt(&scope, &key, &signature).await?;
            // A competing resume can advance the run after the initial read.
            // Report the same conflict as a stale sequence at read time.
            let conflict = if args.get("expectedSequence").is_some() {
                "sequence_conflict"
            } else {
                "revision_conflict"
            };
            return receipt.context(conflict);
        }
        if let Some(ids) = result["deletedRunIds"].as_array()
            && let Some(stream) = self.host.live_stream()
        {
            for id in ids.iter().filter_map(Value::as_str) {
                stream.forget(id);
            }
        }
        Ok(result)
    }

    async fn authorize_inputs(&self, run: &Run, id: &str) -> Result<()> {
        for stage in &run.ids {
            if stage == id
                || run
                    .blocks
                    .get(stage)
                    .is_some_and(|b| b.iter().any(|c| c.id == id))
            {
                break;
            }
            if let Some(branches) = run.blocks.get(stage) {
                for branch in branches {
                    for binding in run.result_bindings(&branch.id) {
                        self.host
                            .authorize_binding(&self.origin, binding, "workflow_run_result")
                            .await?;
                    }
                }
            } else {
                for binding in run.result_bindings(stage) {
                    self.host
                        .authorize_binding(&self.origin, binding, "workflow_run_result")
                        .await?;
                }
            }
        }
        Ok(())
    }
    pub(super) async fn authorize_result(&self, run: &Run, path: Option<&str>) -> Result<()> {
        // A branch can depend on all earlier blocks but cannot have read its
        // siblings or later steps. A joined result requires the whole block.
        for stage in &run.ids {
            if let Some(children) = run.blocks.get(stage) {
                if let Some(target) = children.iter().find(|b| {
                    Some(b.id.as_str()) == path || (path.is_some() && b.mapping.as_deref() == path)
                }) {
                    if Some(target.id.as_str()) == path {
                        for binding in run.result_bindings(&target.id) {
                            self.host
                                .authorize_binding(&self.origin, binding, "workflow_run_result")
                                .await?;
                        }
                    }
                    break;
                }
                for branch in children {
                    for binding in run.result_bindings(&branch.id) {
                        self.host
                            .authorize_binding(&self.origin, binding, "workflow_run_result")
                            .await?;
                    }
                }
            } else {
                for binding in run.result_bindings(stage) {
                    self.host
                        .authorize_binding(&self.origin, binding, "workflow_run_result")
                        .await?;
                }
            }
            if Some(stage.as_str()) == path {
                break;
            }
        }
        Ok(())
    }

    // An action on a linked Task can be unavailable even when the workflow
    // itself is readable. Compute these hints for the current reader only.
    async fn filter_task_actions(&self, run: &Run, view: &mut Value) {
        let Some(actions) = view["availableActions"].as_array_mut() else {
            return;
        };
        if self
            .allowed
            .iter()
            .any(|name| name == "workflow_run_result")
            && self.authorize_result(run, None).await.is_err()
        {
            actions.retain(|a| a != "result");
        }
        for (_, binding) in run.all_open_bindings() {
            if actions.iter().any(|a| a == "cancel")
                && self
                    .allowed
                    .iter()
                    .any(|name| name == "workflow_run_cancel")
                && self
                    .host
                    .authorize_binding(&self.origin, binding, "workflow_run_cancel")
                    .await
                    .is_err()
            {
                actions.retain(|a| a != "cancel");
                break;
            }
        }
    }

    async fn read_run(&self, name: &str, args: &Value, scope: &Scope) -> Result<Value> {
        let requested = string(args, "runId")?;
        let id = requested
            .split_once(':')
            .map_or(requested, |(root, _)| root);
        let row = load(&self.store, scope, id, "run").await?;
        if name == "workflow_run_get"
            && requested == id
            && args.get("view").is_none()
            && args["includeState"] != true
            && args["includeUsage"] != true
            && args["withNestedWorkflows"] != true
            && history::header_only(args)
        {
            return history::header(&row);
        }
        let mut tree: Run = serde_json::from_str(&row.body)?;
        if name == "workflow_run_result" && requested == id {
            tree.hydrate_result(&self.store, scope, &row.workflow_id, args)
                .await?;
        }
        if name == "workflow_run_result" && requested != id {
            let child = tree.batch.frames.get_mut(requested).context("not_found")?;
            let wf = child
                .batch
                .address
                .as_ref()
                .context("not_found")?
                .workflow_id
                .clone();
            child.hydrate_result(&self.store, scope, &wf, args).await?;
        }
        let run = if requested == id {
            &tree
        } else {
            tree.batch.frames.get(requested).context("not_found")?
        };
        let mut v = run.view(&row);
        if requested != id {
            run.batch.project(&mut v, &tree.batch);
            let addr = run.batch.address.as_ref().context("not_found")?;
            for question in v["suspensions"].as_array_mut().into_iter().flatten() {
                question["childRunId"] = json!(requested);
            }
            v["runId"] = json!(requested);
            v["rootRunId"] = json!(id);
            v["workflowId"] = json!(addr.workflow_id);
        }

        let full_access_required = args["includeState"] == true
            || args["includeUsage"] == true
            || args["includeInput"] == true;
        if full_access_required && name != "workflow_run_result" {
            self.require_read(scope, "workflow_run_result").await?;
        }
        if name == "workflow_run_result" || full_access_required {
            if requested != id {
                // A descendant may consume earlier Task results through any
                // ancestor's input. Recheck that chain for this reader.
                let mut current = run;
                while let Some(a) = &current.batch.address {
                    let parent = if a.parent_run_id == id {
                        &tree
                    } else {
                        tree.batch
                            .frames
                            .get(&a.parent_run_id)
                            .context("not_found")?
                    };
                    self.authorize_inputs(parent, &a.step_id).await?;
                    // Later iterations may consume a previous child's Task result.
                    if let Some(iteration) = a.iteration.filter(|n| *n > 1) {
                        for earlier in tree.batch.frames.values().filter(|r| {
                            r.batch.address.as_ref().is_some_and(|at| {
                                at.parent_run_id == a.parent_run_id
                                    && at.step_id == a.step_id
                                    && at.iteration.is_some_and(|n| n < iteration)
                            })
                        }) {
                            self.authorize_result(earlier, None).await?;
                        }
                    }
                    current = parent;
                }
            }
            self.authorize_result(
                run,
                if full_access_required {
                    None
                } else {
                    args["stepPath"].as_str()
                },
            )
            .await?;
            if args["includeInput"] == true {
                v["inputData"] = match args["stepPath"].as_str() {
                    None => run.input.clone(),
                    Some(path) => run.saved_input(path).context("input_unavailable")?.clone(),
                };
            }
            if args["includeUsage"] == true {
                v["usage"] = self.usage(scope, &tree, id, requested).await?;
            }
            if args["includeState"] == true {
                v["state"] = if let Some(keys) = args["stateKeys"].as_array() {
                    let mut selected = json!({});
                    for key in keys.iter().filter_map(Value::as_str) {
                        if let Some(value) = run.data.state.get(key) {
                            selected[key] = value.clone();
                        }
                    }
                    selected
                } else {
                    run.data.state.clone()
                };
            }
        }
        if name == "workflow_run_result" {
            if let Some(path) = args["stepPath"].as_str() {
                if let Some(origin) = run.inherited_from(path) {
                    v["inheritedFrom"] = origin;
                }
                if run.skipped(path) {
                    v["stepStatus"] = json!("skipped");
                } else if let Some(value) = run.result(path)? {
                    result_page(&mut v, value, args)?;
                }
            } else if run.status == Status::Succeeded {
                result_page(&mut v, run.outputs.last().context("missing output")?, args)?;
            }
        }
        if name == "workflow_run_get" {
            self.filter_task_actions(run, &mut v).await;
            if args["withNestedWorkflows"] == true {
                v["nestedWorkflows"] = tree.batch.children_of(requested);
            }
        }
        if name == "workflow_run_get" && args["view"] == "events" {
            self.event_page(scope, &row, &tree, requested, args, &mut v)
                .await?;
            return Ok(v);
        }
        if name == "workflow_run_get"
            && matches!(args["view"].as_str(), Some("steps" | "diagnostics"))
        {
            let (offset, limit) = journal::step_window(args, row.version, &mut v)?;
            let (mut steps, more) = run
                .step_page(&*self.host, &self.origin, offset, limit)
                .await;
            v["nextCursor"] = if more {
                json!(format!("{}:{}", row.version, offset + steps.len()))
            } else {
                Value::Null
            };
            if args["view"] == "diagnostics" {
                v["diagnostics"] = run.diagnostic_summary();
                v["diagnostics"]["trace"] = json!({"rootRunId":id,"runId":requested,"address":run.batch.address,"sequence":row.version,
                    "failedStep":run.failure_path(),"error":run.error});
            }
            for s in &mut steps {
                if let Some(group) = s["id"]
                    .as_str()
                    .and_then(|id| run.describe_items(&tree, id))
                {
                    s["call"] = group;
                }
            }
            v["steps"] = Value::Array(steps);
            v["cancelReason"] = json!(run.reason);
        }
        Ok(v)
    }
}
pub(super) fn request_identity(
    scope: &Scope,
    name: &str,
    args: &Value,
) -> Result<(String, String)> {
    let request = string(args, "requestId")?;
    let key = format!(
        "req_{}",
        hash(&[&scope.workspace, &scope.root, &scope.owner, request])
    );
    let mut canonical = args.clone();
    canonical.sort_all_objects();
    let signature = hash(&[name, &serde_json::to_string(&canonical)?]);
    Ok((key, signature))
}

pub(super) fn add_run(
    scope: &Scope,
    id: &str,
    run: Run,
    writes: &mut Vec<(Record, Option<i64>)>,
) -> Result<Value> {
    publish_run(scope, id, run, writes, new_run_id()?)
}
pub(super) fn new_run_id() -> Result<String> {
    let micros = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_micros();
    Ok(format!(
        "run_{micros:020}_{}",
        uuid::Uuid::new_v4().simple()
    ))
}
fn publish_run(
    scope: &Scope,
    id: &str,
    mut run: Run,
    writes: &mut Vec<(Record, Option<i64>)>,
    rid: String,
) -> Result<Value> {
    if run.fork.is_none() {
        run.start_context(scope, id, &rid, None);
    }
    let (row, event) = run.snapshot(scope, &rid, id, 1)?;
    let result = run.view(&row);
    writes.push((row, None));
    writes.push((event, None));
    Ok(result)
}

fn result_page(view: &mut Value, result: &Value, args: &Value) -> Result<()> {
    if args.get("cursor").is_none() {
        view["result"] = result.clone();
        return Ok(());
    }
    let bytes = serde_json::to_string(result)?;
    let start = args["cursor"]
        .as_str()
        .unwrap_or("0")
        .parse::<usize>()
        .context("invalid_cursor")?;
    ensure!(
        start < bytes.len() && bytes.is_char_boundary(start),
        "invalid_cursor"
    );
    view["jsonChunk"] = json!(&bytes[start..]);
    view["nextCursor"] = Value::Null;
    Ok(())
}

fn limits() -> Value {
    json!({"minSteps":1})
}

// Agents receive a standalone schema. Bundle the shared Task launch contract
// so its local references resolve without filesystem or network access.
fn definition_schema() -> Result<Value> {
    let mut schema = parse_json(include_bytes!("../definition.schema.json"))?;
    let mut launch = parse_json(include_bytes!(
        "../../../schemas/agent_tool_launch_selection.json"
    ))?;
    let defs = schema["$defs"]
        .as_object_mut()
        .context("missing workflow schema definitions")?;
    let nested = launch["$defs"].take();
    for (name, def) in nested
        .as_object()
        .context("missing launch schema definitions")?
    {
        ensure!(
            defs.insert(name.clone(), def.clone()).is_none(),
            "duplicate schema definition"
        );
    }
    let root = launch.as_object_mut().context("invalid launch schema")?;
    root.remove("$defs");
    root.remove("$schema");
    defs.insert("AgentToolLaunchSelection".into(), launch);
    schema["$defs"]["agent"]["properties"]["launch"]["$ref"] =
        json!("#/$defs/AgentToolLaunchSelection");
    Ok(schema)
}

#[test]
fn catalog_schema_resolves_launch_references_locally() {
    let schema = definition_schema().unwrap();
    let launch = &schema["$defs"]["agent"]["properties"]["launch"];
    let target = schema
        .pointer(launch["$ref"].as_str().unwrap().strip_prefix('#').unwrap())
        .unwrap();
    for field in ["identity", "profile"] {
        let reference = target["properties"][field]["$ref"].as_str().unwrap();
        assert!(
            schema
                .pointer(reference.strip_prefix('#').unwrap())
                .is_some()
        );
    }
    assert!(target["properties"]["reasoning"].is_object());
}

fn catalog(args: &Value, host: &dyn Host) -> Result<Value> {
    let kind = args["kind"].as_str().unwrap_or("summary");
    let query = args["query"].as_str().unwrap_or("").to_ascii_lowercase();
    let ids = args["ids"].as_array();
    let agents = graph::AGENTS
        .iter()
        .copied()
        .filter(|id| {
            host.role_available(id)
                && id.contains(&query)
                && ids.is_none_or(|items| items.iter().any(|i| i.as_str() == Some(*id)))
        })
        .map(|id| {
            let description = match id {
                "analyst" => "Analyze the supplied material",
                "reviewer" => "Review and verify",
                "developer" => "Implement the requested change",
                _ => "Follow the step prompt",
            };
            json!({"id":id,"version":1,"effect":"task","description":description,
                "input":"JSON","defaultOutput":{"text":"string"}})
        })
        .collect::<Vec<_>>();
    let mut out = json!({"formatVersion":1,"steps":["bail","tripwire","agent","classifier","state","mapping","parallel","tool","code","conditional","input","loop","workflow","foreach","sleep","sleepUntil"],
        "guards":"Top-level bail and tripwire steps take id and predicate. On true bail returns the optional output mapping source or inputData, checked against outputSchema, tripwire returns status tripwire with reason, retry hint, processorId and metadata. Otherwise input passes through.",
        "observation":"Use workflow_list view=runs or stats with optional status, resourceId, fromDate/toDate in Unix milliseconds. Use workflow_run_wait mode=stream with afterSequence=0, then throughSequence and streamCursor. Read includeUsage or workflow_run_result includeInput for authorized details.",
        "inspection":"Workflow and step metadata accept objects. Validate to inspect stepOutputs and finalOutput. Pass includeState=true to workflow_run_result or workflow_run_get for committed state. Use fields and withNestedWorkflows on workflow_run_get. stateKeys selects included state keys. For forms (kind=input) only, relay the user's answer with resumeData and a unique resumeLabel or suspensionId. Messages and approvals wait for the user.",
        "progress":"Use startPaused=true for deferred dispatch. perStep=true pauses at root and nested boundaries. workflow_run_resume recover=true rechecks active work by runId or by workflowId with cursor. Resume with expectedSequence and optional perStep. Use workflow_run_wait mode=events with afterSequence, advance from throughSequence. On resetRequired replace local state with this snapshot. Step cursors are snapshot-specific.",
        "versions":"Use workflow_get view=compare with revision and otherRevision, or view=export to get a bundle. Run workflow_validate in the destination before workflow_create. cloneFrom copies the entire pinned graph without schedules or runs.",
        "timers":"sleep uses duration in milliseconds. sleepUntil uses date as RFC 3339. Both accept mapping paths and persist the resolved absolute deadline. Both return the incoming value.",
        "triggers":"Use workflow_schedule_set and workflow_schedule_list. See kind=triggers.",
        "workflow":"Use workflowId and revision from kind=workflows or a local key from bundle.workflows. Supply bundle {root, workflows} instead of definition for atomic publication.",
        "foreach":"Receives an array. Set step to an agent, input, code, tool or workflow. opts.concurrency is a positive integer or mapping path, default 1. Results follow input order. See example batch.",
        "loop":"Run step once, then evaluate predicate against the body result (inputData). dountil exits on true, dowhile on false. A continuation feeds the result back into the same step. Use the outer id downstream. See example recheck.",
        "retry":"Defaults to zero. retryConfig.attempts sets extra attempts for transient failures, delay is milliseconds and backoff is fixed or exponential. A step's retries overrides its loop and workflow, including zero.",
        "fork":"Pass sourceRunId, targetPath, its beforeCheckpointId as checkpointId, revision and preview=true to workflow_run_fork. Check reusedSteps, repeatedSteps, conditionalSteps and approvals. Execute with a fresh requestId and previewHash. The source run is unchanged.",
        "message":"For Markdown review, quick replies or files use type=input, control=message with a short question. Use description for static text or messagePath (JSON pointer, e.g. /text) for a generated report. Optional actions:[{id,label}] add shortcuts. Omit resumeSchema. Pioneer adds Answer automatically. Only the user can reply in the timeline. See example message. updatePolicy defaults to locked. With append (delta) or replace (full report), use workflow_message_update with expectedVersion. Use a messageKey on an ordered root step to share a pending review across runs. Use readMessage with the same key before generating a revised report. notifyPath can select a boolean from the step input for urgent updates. See live-review. Only the waiting run consumes the answer with reviewedMessage, other producers finish with kind=message_updated. Output {kind:action|reply, action:button ID or empty string, text:label or human text, attachments:[{artifactId,versionId,displayName}]}. Use artifact_read on exact versions. Branch on kind and action. Ask again after revisions. This never approves a tool. Never copy a private report or answer into a thread summary.",
        "input":"For a form use type=input with question, optional description and control=input for one line, textarea for notes or select with resumeSchema.enum for a fixed choice. The answer matches resumeSchema (default string). Group independent fields in parallel. Optional expiresAt uses Unix milliseconds. Form steps may set resumeLabel, public suspendData and suspendSchema. Use approval on a tool for a human decision on the exact arguments. See example input. apply_patch always requires confirmation.","predicates":predicate::OPS,"agentIds":"Examples only. Describe any specialization. Permissions are resolved through launch and Tasks.","agents":agents,
        "launch":"Each agent step accepts an optional Task launch. Omit to inherit the launch settings at run start. Use workflow_start_options and workflow_identity_models_list for identity, provider, model and reasoning choices. Running requires permission to create and schedule Tasks. Steps start without parent chat history. Include instructions and required data in the JSON input or prompt object. Each parallel branch receives the same input and can apply its own inputMapping. Join by branch ID.",
        "limits":limits(),
        "schema":"Use JSON Schema, including arrays, nested values, optional fields and null. Use kind=schema for the full document and kind=example for a graph.",
        "classifier":"Use questions keyed by name. Each question has optional instructions and type choice (criteria object), score (zero-based array), or boolean (optional true/false criteria). Criteria descriptions may be null. Optional model {provider,model}. Or use classifierId and revision of a saved single-classifier workflow. Use kind=decisions with provider to inspect native, nativeProtocol and question types per model. Use kind=classifiers for saved classifiers. Output {answers,usage}, including per-question refusal. Usage may be null.",
        "state":"Pass requestContext and initialState when starting. Optional requestContextSchema and stateSchema on the workflow and individual steps. State step {type:state,id,action,path} uses its mapped input for set, merge, append or increment. Joins apply changes in graph/item order. Nested workflow fields requestContext and initialState take mapping sources.",
        "context":"Use requestContextPath, systemContextPath or statePath. System fields workspace, conversation, workflow, run, trigger, step, execution, time are read-only. Select only fields needed by each step. Use inputMapping on agent, classifier, code, tool, workflow and state steps.",
        "mapping":["requestContextPath","systemContextPath","statePath","value","initData + path","inputData + path","step + path","An ordered step array selects the first non-null completed output before applying path. In templates null becomes empty text. Use dollar braces.","Use source for a whole value. Paths accept JSON Pointer, dot notation or an array of exact keys. Empty path selects the root.","template: ${initData.field}, ${inputData.field}, ${stepResults.id.field}"],
        "examples":["product","group-issues","manifest","github","input","message","live-review","classify","recheck","batch"],"commands":pioneer_tools::WORKFLOW_DOMAIN_TOOL_NAMES,"nextCursor":null});
    let available = host.code_available();
    out["code"] = json!({"available":available,"runtime":"microsandbox","languages":["python","node"],"cpus":1,"memoryMiB":512,"input":"input_data","events":"Use emit(JSON value) in steps without secrets. Read via workflow_run_wait mode=stream.","output":"Python last expression or Node.js async function body with return","secrets":"Use secret_urls[NAME] as the base URL. Declare computed names in secrets."});
    if !available {
        out["steps"].as_array_mut().unwrap().retain(|v| v != "code");
        out["code"]["reason"] = json!(program::UNAVAILABLE);
    }
    match kind {
        "triggers" => {
            out["triggers"] = json!({
               "examples":[{"kind":"scheduled_at","scheduledAt":1893456000},{"kind":"interval","intervalSeconds":900},{"kind":"cron","cronExpr":"0 9 * * 1-5","timezone":"Europe/Moscow"},
                  {"kind":"external","source":"webhook"},
                  {"kind":"dependency","policy":{"mode":"task_events","dependsOnTaskIds":["TASK_ID"],"events":["review_required","run_succeeded","run_failed","run_blocked","run_cancelled"],"schedule":{"kind":"interval","intervalSeconds":900}}},
                  {"kind":"workflow_events","workflowIds":["WORKFLOW_ID"],"events":["succeeded","failed","cancelled","blocked","declined","timed_out","tripwire"]}],
               "input":"Scheduled runs receive inputData. Event runs add event (IDs and status). HTTP POST adds webhook {body, encoding, contentType?, json?}. Non-object defaults are wrapped as inputData. Use the trigger field in run views to identify provenance.",
               "delivery":"Every accepted POST starts a separate run. Empty bodies are allowed. Protect webhookUrl as a credential. Event subscriptions start from activation, including after a resume.",
               "scheduleKey":"Optional stable key on create, scoped to this workflow. Use the resulting scheduleId for edits.",
               "time":"Cron supports named months and weekdays, @hourly, @daily, @weekly, @monthly and @yearly. Unix seconds for scheduledAt, intervalAnchorAt and inclusive endAt on interval/cron. Recurring interval (at least 10 seconds, as in Tasks) or five-field cron in an IANA timezone. Optional catchUpPolicy.mode: skip_missed, run_once_for_latest_missed (default), run_all_missed. Optional schedule on either event subscription.",
               "overlapPolicy":"Set beside trigger on create or update for recurring timers. While an earlier calendar run of this schedule is unfinished (including suspended, paused or blocked), skip drops ticks, queue_latest runs only the latest pending tick after completion, allow starts each independently. Use allow with messageKey to keep updating a pending report. New timers default to skip. Legacy timers retain allow until changed. catchUpPolicy selects missed ticks first. Manual, event and webhook deliveries are independent. Check queuedAt in schedule detail and reason=overlap in history.",
               "manual":"Use run_now on an active timer with a fresh requestId only for an intentional extra run. It bypasses overlapPolicy and preserves nextFireAt, the pending slot and generation. Optional schedule metadata is descriptive.",
               "actions":["create","update","pause","resume","finish","delete","run_now"]
            });
        }
        "example" if query == "batch" => {
            out["example"] = json!({"formatVersion":1,"bundle":parse_json(include_bytes!("../examples/batch.json"))?,"requestId":"replace-with-unique-command-id","start":{"inputData":[1,2,3,4]}})
        }
        "example" => {
            let (source, input): (&[u8], Value) = match query.as_str() {
                "timers" => (
                    include_bytes!("../examples/timers.json"),
                    json!({"message":"ready"}),
                ),
                "input" => (include_bytes!("../examples/input.json"), json!({})),
                "live-review" => (
                    include_bytes!("../examples/live-review.json"),
                    json!({"report":"## Desktop crash\nThree occurrences since midnight."}),
                ),
                "message" => (
                    include_bytes!("../examples/message.json"),
                    json!({"text":"## 1. Desktop\nReproduce the crash when opening a thread.\n\n## 2. Gateway\nInvestigate reconnect delays."}),
                ),
                "classify" => (
                    include_bytes!("../examples/classify.json"),
                    json!({"message":"Cannot save changes while offline"}),
                ),
                "recheck" => (
                    include_bytes!("../examples/recheck.json"),
                    json!({"count":0,"passAt":2}),
                ),
                "manifest" => (
                    include_bytes!("../examples/manifest.json"),
                    json!({"schema":{"type":"object","required":["name"]},"document":{}}),
                ),
                "group-issues" => (
                    include_bytes!("../examples/group-issues.json"),
                    json!({"issues":[{"number":17,"labels":["critical"]}]}),
                ),
                "github" => (include_bytes!("../examples/github.json"), json!({})),
                _ => (
                    include_bytes!("../examples/product.json"),
                    json!({"idea":"A shared grocery list for families"}),
                ),
            };
            out["example"] = json!({"formatVersion":1,"definition":parse_json(source)?,
            "requestId":"replace-with-unique-command-id","start":{"inputData":input}});
            if query == "classify" {
                out["example"]["start"]["requestContext"] = json!({"project":"Pioneer"});
                out["example"]["start"]["initialState"] = json!({"reviews":[]});
            }
        }
        "schema" => out["definitionSchema"] = definition_schema()?,
        "agent" | "agents" | "summary" | "steps" | "tool" | "tools" | "code" | "conditional"
        | "input" | "classifier" | "state" | "loop" | "foreach" | "workflows" | "workflow" => {}
        _ => bail!("unsupported_catalog"),
    }
    Ok(out)
}
