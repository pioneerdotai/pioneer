use super::*;
use anyhow::{Context, bail, ensure};
use pioneer_crud::{CrudStore, WORKFLOW_PAGE};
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
struct Revision {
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
    fn encode(scope: &Scope, document: String, tools: &[ProgramTool]) -> Result<String> {
        Ok(serde_json::to_string(&Self {
            tools: tools.to_vec(),
            format_version: 1,
            compiler: COMPILER_VERSION.into(),
            author: scope.owner.clone(),
            created_at: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs(),
            digest: hash(&[&document]),
            document,
        })?)
    }
    fn decode(row: &Record) -> Result<Self> {
        let mut rev: Self = serde_json::from_str(&row.body)?;
        ensure!(rev.digest == hash(&[&rev.document]), "revision_corrupt");
        // Older snapshots prefixed the compiler version. Normalize the known
        // version on read and preserve unknown identifiers for inspection.
        if rev.compiler.strip_prefix('r') == Some(COMPILER_VERSION) {
            rev.compiler = COMPILER_VERSION.into();
        }
        Ok(rev)
    }

    fn compile(&self) -> Result<Plan> {
        ensure!(
            self.format_version == 1 && self.compiler == COMPILER_VERSION,
            Issue::new(
                "unsupported_feature",
                "formatVersion",
                "This revision requires another compiler."
            )
        );
        Plan::compile(serde_json::from_str(&self.document)?, self.tools.clone())
    }

    // Return the saved bytes as JSON even when the currently installed compiler
    // cannot describe them. Never serialize an incomplete subset over a revision.
    fn describe(&self, view: &mut Value, host: &dyn Host) -> Result<()> {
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
            Ok(plan) => {
                issues = plan.resource_issues(host);
                let mut summary = plan.summary();
                view["dependencies"] = summary["dependencies"].take();
                view["connections"] = summary["connections"].take();
                for key in ["parallel", "branches", "nodes", "loops", "retryPolicies"] {
                    view[key] = summary[key].take();
                }
                view["agentCount"] = summary["agents"].take();
                view["readOnly"] = json!(false);
            }
            Err(err) => {
                issues.push(Issue::from_error(&err));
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

pub(crate) async fn definition(
    store: &CrudStore,
    scope: &Scope,
    id: &str,
    rev: i64,
) -> Result<Plan> {
    let row = load(store, scope, &revision_key(id, rev), "revision").await?;
    Revision::decode(&row)?.compile()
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
            let (run, mut view) = self.wait_for_run(&scope, id, args, activity).await?;
            ensure!(
                self.host.authorize(&self.origin, name).await? == scope,
                "access_denied"
            );
            self.filter_task_actions(&run, &mut view).await;
            view
        } else {
            self.authorized_command(name, args).await?
        };
        self.project(&mut response);
        Ok(response)
    }

    async fn parse(&self, args: &Value) -> Result<Plan> {
        ensure!(
            args["formatVersion"].as_i64() == Some(1),
            Issue::new(
                "unsupported_feature",
                "formatVersion",
                "This compiler supports formatVersion 1."
            )
        );
        let raw = match (args.get("definition"), args.get("definitionRef")) {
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
        let tools = if program::uses_tools(&raw["graph"]) {
            self.host.catalog(&self.origin).await?
        } else {
            vec![]
        };
        let plan = Plan::compile(raw, tools)?;
        plan.require_resources(&*self.host)?;
        Ok(plan)
    }

    async fn receipt(&self, scope: &Scope, key: &str, signature: &str) -> Result<Option<Value>> {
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
        // A command can race the worker between observing a step and saving its
        // pause/cancel request. Re-read the durable receipt before retrying.
        if matches!(
            name,
            "workflow_run_pause" | "workflow_run_cancel" | "workflow_run_resume"
        ) {
            loop {
                match self.execute(name, args, scope.clone()).await {
                    Err(err) if err.to_string() == "revision_conflict" => {
                        tokio::task::yield_now().await
                    }
                    result => return result,
                }
            }
        }
        self.execute(name, args, scope).await
    }

    async fn execute(&self, name: &str, args: &Value, scope: Scope) -> Result<Value> {
        match name {
            "workflow_catalog" => {
                let mut out = catalog(args, &*self.host)?;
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
                    let p = self.parse(args).await?;
                    let analysis = p.preflight(&*self.host, &self.origin).await?;
                    if let Some(input) = args.get("inputData") {
                        p.check_input(input)?;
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
                    Err(e) => result["issues"] = json!([Issue::from_error(&e)]),
                }
                return Ok(result);
            }
            "workflow_list" => {
                let wf = args.get("workflowId").and_then(Value::as_str);
                let mut cursor = args["cursor"].as_str().unwrap_or("").to_owned();
                let mut items = Vec::new();
                loop {
                    let rows = self
                        .store
                        .workflow_history(
                            &scope,
                            if wf.is_some() { "run" } else { "workflow" },
                            wf,
                            &cursor,
                        )
                        .await?;
                    let mut latest = std::collections::BTreeMap::new();
                    if wf.is_none() {
                        let ids = rows.iter().map(|r| r.id.clone()).collect::<Vec<_>>();
                        for row in self.store.workflow_latest_runs(&scope, &ids).await? {
                            latest.insert(
                                row.workflow_id.clone(),
                                serde_json::from_str::<Run>(&row.body)?.view(&row),
                            );
                        }
                    }
                    for row in &rows {
                        let item = if wf.is_some() {
                            serde_json::from_str::<Run>(&row.body)?.view(row)
                        } else {
                            let mut head = serde_json::from_str::<Head>(&row.body)?.view(row);
                            head["lastRun"] = latest.remove(&row.id).unwrap_or(Value::Null);
                            head["status"] = if head["archived"] == true {
                                "archived"
                            } else {
                                "active"
                            }
                            .into();
                            head
                        };
                        if args
                            .get("status")
                            .is_none_or(|status| item["status"] == *status)
                        {
                            items.push(item)
                        }
                    }
                    if rows.len() < WORKFLOW_PAGE as usize {
                        break;
                    }
                    cursor = rows.last().context("empty batch")?.id.clone();
                }
                return Ok(json!({"items":items,"nextCursor":null}));
            }
            "workflow_get" => {
                let id = string(args, "workflowId")?;
                let row = load(&self.store, &scope, id, "workflow").await?;
                let head: Head = serde_json::from_str(&row.body)?;
                let mut v = head.view(&row);
                match args["view"].as_str().unwrap_or("definition") {
                    "definition" => {
                        let rev = args["revision"].as_i64().unwrap_or(row.version);
                        let doc =
                            load(&self.store, &scope, &revision_key(id, rev), "revision").await?;
                        v["headRevision"] = row.version.into();
                        v["revision"] = rev.into();
                        let saved = Revision::decode(&doc)?;
                        saved.describe(&mut v, &*self.host)?;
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
            return match self.prepare_fork(&scope, args, &mut vec![]).await {
                Ok(prepared) => Ok(prepared.preview),
                Err(error) if error.is::<Issue>() => Ok(json!({"preview":true,"valid":false,
                    "issues":[Issue::from_error(&error)]})),
                Err(error) => Err(error),
            };
        }
        let request = string(args, "requestId")?;
        let key = format!(
            "req_{}",
            hash(&[&scope.workspace, &scope.root, &scope.owner, request])
        );
        let mut canonical = args.clone();
        canonical.sort_all_objects();
        let signature = hash(&[name, &serde_json::to_string(&canonical)?]);
        if let Some(result) = self.receipt(&scope, &key, &signature).await? {
            return Ok(result);
        }
        let mut writes = vec![];
        let fork_workflow;
        let mut guard = None;
        let mut actions = vec![];
        let mut preflight = None;
        let mut result = match name {
            "workflow_create" => {
                let plan = self.parse(args).await?;
                preflight = Some(plan.preflight(&*self.host, &self.origin).await?);
                // Each create owns its revision history, even for identical definitions.
                // The request receipt handles retries of the same create.
                let id = format!("wf_{}", uuid::Uuid::new_v4().simple());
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
                    digest: hash(&[&body]),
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
                        Revision::encode(&scope, body, tools)?,
                        false,
                    ),
                    None,
                ));
                if let Some(start) = args.get("start") {
                    let run = plan
                        .prepare(
                            &*self.host,
                            &self.origin,
                            1,
                            head.title,
                            start["inputData"].clone(),
                            &mut actions,
                        )
                        .await?;
                    add_run(&scope, &id, run, &mut writes)?
                } else {
                    head.view(&writes[0].0)
                }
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
                let mut tools = base.tools;
                let body = if let Some(flag) = args.get("archived") {
                    ensure!(
                        args.get("definition").is_none() && args.get("definitionRef").is_none(),
                        "ambiguous_update"
                    );
                    head.archived = flag.as_bool().context("invalid archived")?;
                    if was_archived && !head.archived {
                        base_plan.require_resources(&*self.host)?;
                    }
                    base.document
                } else {
                    let plan = self.parse(args).await?;
                    preflight = Some(plan.preflight(&*self.host, &self.origin).await?);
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
                let digest = hash(&[&body]);
                if head.archived == was_archived
                    && head.digest == digest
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
                            Revision::encode(&scope, body, &tools)?,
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
                let prepared = self.prepare_fork(&scope, args, &mut actions).await?;
                fork_workflow = prepared.workflow;
                guard = Some((fork_workflow.as_str(), prepared.head_version));
                let mut view = add_run(&scope, &fork_workflow, prepared.run, &mut writes)?;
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
                let run = plan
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
                add_run(&scope, id, run, &mut writes)?
            }
            "workflow_run_pause" | "workflow_run_resume" | "workflow_run_cancel" => {
                let row = load(&self.store, &scope, string(args, "runId")?, "run").await?;
                let mut run: Run = serde_json::from_str(&row.body)?;
                let addressed = name == "workflow_run_resume" && args.get("suspensionId").is_some();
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
                        for (_, binding) in run.open_bindings() {
                            self.host
                                .authorize_binding(&self.origin, binding, name)
                                .await?;
                        }
                    }
                    if addressed {
                        run.answer(
                            string(args, "suspensionId")?,
                            suspension::Reply::Data(args["resumeData"].clone()),
                            None,
                        )?;
                    } else {
                        run.control(name, args["reason"].as_str().map(str::to_owned))?;
                    }
                    let (updated, event) =
                        run.snapshot(&scope, &row.id, &row.workflow_id, row.version + 1)?;
                    let view = run.view(&updated);
                    writes.push((updated, Some(row.version)));
                    writes.push((event, None));
                    view
                }
            }
            _ => bail!("unknown_operation"),
        };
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
            return self
                .receipt(&scope, &key, &signature)
                .await?
                .context("revision_conflict");
        }
        Ok(result)
    }

    async fn authorize_result(&self, run: &Run, path: Option<&str>) -> Result<()> {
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
        for (_, binding) in run.open_bindings() {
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
        let id = string(args, "runId")?;
        let row = load(&self.store, scope, id, "run").await?;
        let mut run: Run = serde_json::from_str(&row.body)?;
        let mut v = run.view(&row);
        let after = args["afterSequence"].as_i64().unwrap_or(0);
        if name == "workflow_run_result" {
            self.authorize_result(&run, args["stepPath"].as_str())
                .await?;
            run.hydrate(&self.store, scope, &row.workflow_id).await?;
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
            self.filter_task_actions(&run, &mut v).await;
        }
        if name == "workflow_run_get" && args["view"] == "events" {
            let cursor = args["cursor"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(after);
            // Legacy rows may contain a shortened prefix. New transitions live
            // in immutable rows and are read only on explicit history requests.
            let oldest = run
                .events
                .first()
                .and_then(|e| e["sequence"].as_i64())
                .unwrap_or(1);
            let mut events = run
                .events
                .into_iter()
                .filter(|e| e["sequence"].as_i64().is_some_and(|n| n > cursor))
                .collect::<Vec<_>>();
            let mut recent = Vec::new();
            let mut before = format!("event_{id}_{:020}", row.version.saturating_add(1));
            if cursor < row.version {
                // Freeze the high-water mark at the snapshot we just read.
                // Never fetch a transition from a newer version of this run.
                'pages: loop {
                    let rows = self
                        .store
                        .workflow_history(scope, "event", Some(id), &before)
                        .await?;
                    let full = rows.len() == WORKFLOW_PAGE as usize;
                    for event in rows {
                        if event.version <= cursor {
                            break 'pages;
                        }
                        before = event.id;
                        recent.push(serde_json::from_str::<Value>(&event.body)?);
                        if event.version == cursor + 1 {
                            break 'pages;
                        }
                    }
                    if !full {
                        break;
                    }
                }
            }
            events.extend(recent.into_iter().rev());
            v["nextCursor"] = Value::Null;
            v["oldestSequence"] = json!(oldest);
            v["historyTruncated"] = json!(cursor < oldest - 1);
            v["events"] = Value::Array(events);
            return Ok(v);
        }
        if name == "workflow_run_get" && args["view"] == "steps" {
            v["steps"] = Value::Array(run.step_views(&*self.host, &self.origin).await);
            v["cancelReason"] = json!(run.reason);
        }
        Ok(v)
    }
}
fn add_run(
    scope: &Scope,
    id: &str,
    mut run: Run,
    writes: &mut Vec<(Record, Option<i64>)>,
) -> Result<Value> {
    let micros = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_micros();
    let rid = format!("run_{micros:020}_{}", uuid::Uuid::new_v4().simple());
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
    let mut out = json!({"formatVersion":1,"steps":["agent","mapping","parallel","tool","code","conditional","input","loop"],
        "loop":"Run step once, then evaluate predicate against the body result (inputData). dountil exits on true, dowhile on false. A continuation feeds the result back into the same step. Use the outer id downstream. See example recheck.",
        "retry":"Defaults to zero. retryConfig.attempts sets extra attempts for transient failures, delay is milliseconds and backoff is fixed or exponential. A step's retries overrides its loop and workflow, including zero.",
        "fork":"Pass sourceRunId, targetPath, its beforeCheckpointId as checkpointId, revision and preview=true to workflow_run_fork. Check reusedSteps, repeatedSteps, conditionalSteps and approvals. Execute with a fresh requestId and previewHash. The source run is unchanged.",
        "input":"Use type=input with question, optional description, control (input, textarea or select), resumeSchema (default string, enum for choices) and optional expiresAt in Unix milliseconds. Each answer becomes that step output. Use approval on a tool for a human decision on the exact arguments. See example input. apply_patch always requires confirmation.","predicates":predicate::OPS,"agentIds":"Examples only. Describe any specialization. Permissions are resolved through launch and Tasks.","agents":agents,
        "launch":"Each agent step accepts an optional Task launch. Omit to inherit the launch settings at run start. Use workflow_start_options and workflow_identity_models_list for identity, provider, model and reasoning choices. Running requires permission to create and schedule Tasks. Steps start without parent chat history. Include instructions and required data in the JSON input or prompt object. Each parallel branch receives the same input and can apply its own inputMapping. Join by branch ID.",
        "limits":limits(),
        "schema":"Use JSON Schema, including arrays, nested values, optional fields and null. Use kind=schema for the full document and kind=example for a graph.",
        "mapping":["value","initData + path","inputData + path","step + path","Use source for a whole value. Paths accept JSON Pointer, dot notation or an array of exact keys. Empty path selects the root.","template: ${initData.field}, ${inputData.field}, ${stepResults.id.field}"],
        "examples":["product","group-issues","manifest","github","input","recheck"],"commands":pioneer_tools::WORKFLOW_DOMAIN_TOOL_NAMES,"nextCursor":null});
    let available = host.code_available();
    out["code"] = json!({"available":available,"runtime":"microsandbox","languages":["python","node"],"cpus":1,"memoryMiB":512,"input":"input_data","output":"Python last expression or Node.js async function body with return","secrets":"Use secret_urls[NAME] as the base URL. Declare computed names in secrets."});
    if !available {
        out["steps"].as_array_mut().unwrap().retain(|v| v != "code");
        out["code"]["reason"] = json!(program::UNAVAILABLE);
    }
    match kind {
        "example" => {
            let (source, input): (&[u8], Value) = match query.as_str() {
                "input" => (include_bytes!("../examples/input.json"), json!({})),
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
            "requestId":"replace-with-unique-command-id","start":{"inputData":input}})
        }
        "schema" => out["definitionSchema"] = definition_schema()?,
        "agent" | "agents" | "summary" | "steps" | "tool" | "tools" | "code" | "conditional"
        | "input" | "loop" => {}
        _ => bail!("unsupported_catalog"),
    }
    Ok(out)
}
