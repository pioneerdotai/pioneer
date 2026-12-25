//! Bind registered tools to a live turn or to an admitted workflow run.
mod workflow_patch;
use super::MessageProcessor;
use crate::authorization::{
    ExecutionAuthorizationContext, ResourceAction, RevalidatedExecutionAuthorization,
};
use crate::task_tools::workflows::action;
use anyhow::{Context, ensure};
use async_trait::async_trait;
use pioneer_agent::TurnToolContext;
use pioneer_artifacts::{ARTIFACT_CREATE_TOOL, ARTIFACT_READ_TOOL, ArtifactToolContext};
use pioneer_keystore::UserSecretMeta;
use pioneer_protocol::{SecretField, TurnExecutionSecuritySnapshot};
use pioneer_tools::{
    ConfiguredToolSpec, ExecutionClass, FunctionToolOutput, PayloadKind,
    PermissionApprovalResolution, PermissionEvaluationContext, ProgramTool, RawToolCall,
    ToolCallRuntime, ToolError, ToolEventTrace, ToolExtensionBundle, ToolHandler, ToolInvocation,
    ToolOutput, ToolOutputProjectionKind, ToolPayload, ToolSpec, dynamic_unknown_output_policy,
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};
use url::Url;

fn planning(name: &str, description: &str, parameters: Value) -> ConfiguredToolSpec {
    ConfiguredToolSpec::with_output_projection(
        ToolSpec::new(name, description, parameters, PayloadKind::Function).with_recovery(
            pioneer_tools::ToolRecoveryMetadata {
                retry_class: pioneer_tools::ToolRetryClass::Never,
                max_attempts: 1,
                ..Default::default()
            },
        ),
        ExecutionClass::Shared,
        dynamic_unknown_output_policy(),
        ToolOutputProjectionKind::DynamicGeneric,
    )
}

pub(crate) fn specs() -> Vec<ConfiguredToolSpec> {
    let mut fields = json!({"name":{"type":"string"},"description":{"type":"string"},"origin":{"type":"string","description":"Exact HTTPS origin authorized by the user for authenticated requests, e.g. https://api.github.com"},"account":{"type":"string"},"environment":{"type":"string"}});
    let mut filters = fields.clone();
    fields["question"] = json!({"type":"string","description":"Ask which credential to use in the user's language. This is the title above the private input."});
    fields["description"] = json!({"type":"string","description":"Explain briefly what the credential is needed for. Shown under the question and saved as its purpose."});
    fields["method"] = json!({"type":"string","description":"Optional exact HTTP method for the user to authorize."});
    fields["path"] =
        json!({"type":"string","description":"Optional exact URL path without query or fragment."});
    fields["header"] = json!({"type":"string","description":"Optional HTTP header name, e.g. Authorization for bearer tokens."});
    filters["query"] = json!({"type":"string"});
    let mut specs=vec![
        planning("secrets_list","Search accessible user secret metadata before requesting credentials. Returns names and descriptions only, never values.",json!({"type":"object","properties":filters,"additionalProperties":false})),
        planning("secrets_request","Collect missing credentials together in a private form. Supply a name, question and description per credential. Include the HTTPS origin for HTTP use. Never ask for values in chat.",json!({"type":"object","properties":{"secrets":{"type":"array","minItems":1,"items":{"type":"object","properties":fields,"required":["name","question","description"],"additionalProperties":false}}},"required":["secrets"],"additionalProperties":false}))
            .with_turn_item_execution_class(pioneer_protocol::TurnItemExecutionClass::DurableWait)
    ];
    specs.extend(
        pioneer_artifacts::artifact_tool_specs()
            .into_iter()
            .filter(|s| s.program.is_some()),
    );
    specs
}

fn granted(auth: &ExecutionAuthorizationContext, name: &str) -> bool {
    auth.grants_action(action(name))
        && (name != ARTIFACT_CREATE_TOOL || auth.grants_action(ResourceAction::ArtifactBindThread))
}
fn workflow_specs() -> Vec<ConfiguredToolSpec> {
    let mut tools = specs();
    if let Some(patch) = pioneer_tools::builtin_tool_specs()
        .into_iter()
        .find(|s| s.spec.name == "apply_patch")
    {
        tools.push(patch.with_program("filesystem_write",json!({"type":"object","required":["applied","callId"],"properties":{"applied":{"type":"boolean"},"callId":{"type":"string"}}})));
    }
    tools
}
pub(crate) fn catalog(auth: &ExecutionAuthorizationContext) -> Vec<ProgramTool> {
    workflow_specs()
        .into_iter()
        .filter(|s| granted(auth, &s.spec.name))
        .filter_map(|s| s.program)
        .collect()
}

pub(super) struct WorkflowStepAccess<'a> {
    turn: &'a str,
    pub(super) admission: ExecutionAuthorizationContext,
    pub(super) current: RevalidatedExecutionAuthorization,
    snapshot: TurnExecutionSecuritySnapshot,
}

pub(super) struct Names {
    store: Arc<crate::secrets::GatewaySecrets>,
    workspace: String,
    owner: String,
}
impl Names {
    pub(super) async fn list(&self) -> Result<Vec<UserSecretMeta>, ToolError> {
        let (store, workspace, owner) = (
            self.store.clone(),
            self.workspace.clone(),
            self.owner.clone(),
        );
        tokio::task::spawn_blocking(move || store.user_secrets(&workspace, &owner))
            .await
            .ok()
            .and_then(Result::ok)
            .ok_or_else(|| ToolError::execution_failed("keystore_unavailable"))
    }
}
pub(super) fn valid_method(method: &str) -> bool {
    reqwest::Method::from_bytes(method.as_bytes()).is_ok() && !matches!(method, "TRACE" | "CONNECT")
}
pub(super) fn header_name(key: &str) -> Result<String, ToolError> {
    let name = reqwest::header::HeaderName::from_bytes(key.as_bytes())
        .map_err(|_| ToolError::invalid_arguments("invalid header"))?;
    if matches!(
        name.as_str(),
        "host"
            | "connection"
            | "proxy-authorization"
            | "proxy-connection"
            | "content-length"
            | "transfer-encoding"
            | "upgrade"
            | "te"
            | "trailer"
    ) {
        return Err(ToolError::invalid_arguments("reserved transport header"));
    }
    Ok(name.to_string())
}
impl Names {
    pub(super) async fn resolve(
        &self,
        name: &str,
        url: &Url,
        method: &str,
        header: &str,
    ) -> Result<zeroize::Zeroizing<String>, ToolError> {
        let (store, workspace, owner) = (
            self.store.clone(),
            self.workspace.clone(),
            self.owner.clone(),
        );
        let target = (url.clone(), method.to_owned(), header.to_owned());
        let name = name.to_owned();
        tokio::task::spawn_blocking(move || {
            store
                .user_secret_for_request(&workspace, &owner, &name, &target.0, &target.1, &target.2)
        })
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or_else(|| ToolError::execution_failed("secret_unavailable"))
    }
}
fn normalize(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}
fn search(mut entries: Vec<UserSecretMeta>, filters: &Value) -> Vec<UserSecretMeta> {
    let query = |k: &str| filters[k].as_str().unwrap_or("").trim();
    let name = query("name");
    let rank = |m: &UserSecretMeta| {
        let mut score = 0;
        for (field, value, weight) in [
            ("origin", m.origin.as_deref(), 8),
            ("account", m.account.as_deref(), 4),
            ("environment", m.environment.as_deref(), 2),
        ] {
            if !query(field).is_empty()
                && value.is_some_and(|v| normalize(v) == normalize(query(field)))
            {
                score += weight;
            }
        }
        if !name.is_empty() {
            if name == m.name {
                score += 64
            } else if normalize(name) == normalize(&m.name) {
                score += 32
            }
        }
        if !query("description").is_empty()
            && normalize(&m.description).contains(&normalize(query("description")))
        {
            score += 1
        }
        let text = normalize(&format!(
            "{} {} {} {} {}",
            m.name,
            m.description,
            m.origin.as_deref().unwrap_or(""),
            m.account.as_deref().unwrap_or(""),
            m.environment.as_deref().unwrap_or("")
        ));
        if !query("query").is_empty() && text.contains(&normalize(query("query"))) {
            score += 16
        }
        score
    };
    if filters.as_object().is_some_and(|o| {
        o.values()
            .any(|v| v.as_str().is_some_and(|s| !s.trim().is_empty()))
    }) {
        entries.retain(|m| rank(m) > 0);
    }
    entries.sort_by_key(|m| (std::cmp::Reverse(rank(m)), m.name.clone()));
    entries
}
fn candidate(m: &UserSecretMeta, f: &UserSecretMeta) -> bool {
    let compatible =
        |a: Option<&str>, b: Option<&str>| a.zip(b).is_none_or(|(a, b)| a.eq_ignore_ascii_case(b));
    (normalize(&m.name) == normalize(&f.name)
        || m.origin.is_some() && m.origin == f.origin
        || normalize(&m.description) == normalize(&f.description))
        && compatible(m.account.as_deref(), f.account.as_deref())
        && compatible(m.environment.as_deref(), f.environment.as_deref())
        && compatible(m.origin.as_deref(), f.origin.as_deref())
        && compatible(m.header.as_deref(), f.header.as_deref())
        && compatible(m.method.as_deref(), f.method.as_deref())
        && m.path
            .as_deref()
            .zip(f.path.as_deref())
            .is_none_or(|(a, b)| a == b)
}
fn parse_fields(a: &Value, names: &Names) -> Result<Vec<(String, UserSecretMeta)>, ToolError> {
    let values = a["secrets"]
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| ToolError::invalid_arguments("secrets must contain at least one entry"))?;
    let mut fields = Vec::with_capacity(values.len());
    let mut seen = BTreeSet::new();
    for (index, value) in values.iter().enumerate() {
        let invalid = |field: &str, reason: &str| {
            ToolError::invalid_arguments(format!("secrets[{index}].{field} {reason}"))
        };
        for key in ["name", "question", "description"] {
            if value[key].as_str().is_none_or(|v| v.trim().is_empty()) {
                return Err(invalid(key, "must be a nonempty string"));
            }
        }
        for key in [
            "origin",
            "account",
            "environment",
            "method",
            "path",
            "header",
        ] {
            if value.get(key).is_some_and(|v| !v.is_string()) {
                return Err(invalid(key, "must be a string when supplied"));
            }
        }
        // Keep request copy out of the keystore and metadata search.
        let mut metadata = value.clone();
        let Some(Value::String(question)) =
            metadata.as_object_mut().and_then(|m| m.remove("question"))
        else {
            return Err(invalid("question", "must be a nonempty string"));
        };
        let mut f: UserSecretMeta = serde_json::from_value(metadata).map_err(|_| {
            ToolError::invalid_arguments(format!(
                "secrets[{index}] must contain only credential metadata"
            ))
        })?;
        if f.name.trim() != f.name
            || f.name.chars().any(char::is_control)
            || pioneer_keystore::SecretId::user_secret(&names.workspace, &names.owner, &f.name)
                .is_err()
        {
            return Err(invalid(
                "name",
                "must be a valid secret name without surrounding whitespace or control characters",
            ));
        }
        if !seen.insert(f.name.clone()) {
            return Err(invalid("name", "duplicates an earlier entry"));
        }
        let bad_origin = || {
            invalid(
                "origin",
                "must be an HTTPS origin without a path, user information, query or fragment",
            )
        };
        if let Some(raw) = &mut f.origin {
            let url = Url::parse(raw).map_err(|_| bad_origin())?;
            if url.scheme() != "https"
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.path() != "/"
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err(bad_origin());
            }
            if let Some(path) = &f.path {
                if !path.starts_with('/')
                    || path.contains(['?', '#'])
                    || path.chars().any(char::is_control)
                {
                    return Err(invalid(
                        "path",
                        "must start with / and omit the query and fragment",
                    ));
                }
                let mut target = url.clone();
                target.set_path(path);
                if target.path() != path {
                    return Err(invalid("path", "must be a normalized URL path"));
                }
            }
            if let Some(method) = &mut f.method {
                method.make_ascii_uppercase();
                if !valid_method(method) {
                    return Err(invalid("method", "must be a supported HTTP method"));
                }
            }
            if let Some(header) = &mut f.header {
                *header = header_name(header)
                    .map_err(|_| invalid("header", "must be a supported HTTP header name"))?;
            }
            *raw = url.origin().ascii_serialization();
        } else if f.method.is_some() || f.path.is_some() || f.header.is_some() {
            return Err(invalid(
                "origin",
                "is required when specifying an HTTP method, path or header",
            ));
        }
        fields.push((question.trim().to_owned(), f));
    }
    Ok(fields)
}

struct Live {
    processor: Arc<MessageProcessor>,
    ctx: TurnToolContext,
}
impl Live {
    async fn request(
        &self,
        invocation: &ToolInvocation,
        fields: Vec<(String, UserSecretMeta)>,
        existing: &[UserSecretMeta],
    ) -> Result<Value, ToolError> {
        let mut results = vec![];
        let mut missing = vec![];
        for (question, field) in fields {
            if let Some(m) = existing.iter().find(|m| m.name == field.name) {
                results.push(json!({"name":field.name,"status":"already_exists","matches":[m]}));
                continue;
            }
            let matches = existing
                .iter()
                .filter(|m| candidate(m, &field))
                .collect::<Vec<_>>();
            if !matches.is_empty() {
                results.push(
                    json!({"name":field.name,"status":"matching_secrets_found","matches":matches}),
                );
                continue;
            }
            missing.push(SecretField {
                question,
                method: field.method,
                path: field.path,
                header: field.header,
                name: field.name,
                description: field.description,
                origin: field.origin,
                account: field.account,
                environment: field.environment,
            });
        }
        if !missing.is_empty() {
            let snapshot = invocation
                .execution_security_snapshot
                .as_ref()
                .ok_or_else(|| ToolError::execution_failed("permission context unavailable"))?;
            let request_id = uuid::Uuid::new_v4().to_string();
            let (respond_to, rx) = tokio::sync::oneshot::channel();
            use sha2::{Digest, Sha256};
            let hash = hex::encode(Sha256::digest(json!(&missing).to_string().as_bytes()));
            let request = crate::permissions::GatewayPermissionApprovalRequest {
                resuming: false,
                request_id: request_id.clone(),
                workspace_id: Some(self.ctx.workspace_id.clone()),
                thread_id: Some(self.ctx.thread_id.clone()),
                turn_id: Some(self.ctx.turn_id.clone()),
                tool_name: invocation.tool_name.clone(),
                key: pioneer_tools::PermissionRequestKey {
                    profile_mode: snapshot.permission_profile.mode,
                    tool_name: invocation.tool_name.clone(),
                    action: pioneer_protocol::TurnPermissionActionKind::Internal,
                    normalized_scope_hash: hash,
                    turn_id: self.ctx.turn_id.clone(),
                },
                reason: pioneer_tools::PermissionDecisionReason::PolicyRequiresApproval,
                summary: Some("Save credentials privately in Pioneer. Each listed origin may receive authenticated HTTPS requests.".into()),
                details: vec![],
                respond_to,
            };
            let processor = self.processor.clone();
            let token = invocation.cancellation.child_token();
            let _guard = token.clone().drop_guard();
            let form = missing.clone();
            let (receipt_tx, receipt_rx) = tokio::sync::oneshot::channel();
            // If the provider drops the future, close the same pending request.
            let decision = tokio::spawn(async move {
                processor.open_native_form(request, form, Some(receipt_tx)).await;
                tokio::select! {
                    decision = rx => decision.unwrap_or(PermissionApprovalResolution::Cancelled),
                    _ = token.cancelled() => {
                        processor.cancel_native_permission_request(&request_id).await;
                        PermissionApprovalResolution::Cancelled
                    }
                    _ = tokio::time::sleep(crate::human_interaction::HUMAN_INTERACTION_RESPONSE_TIMEOUT) => {
                        processor.expire_native_permission_request(&request_id).await;
                        PermissionApprovalResolution::Expired
                    }
                }
            }).await.map_err(|_| ToolError::execution_failed("secret request interrupted"))?;
            if matches!(decision, PermissionApprovalResolution::AllowOnce) {
                results.extend(
                    receipt_rx
                        .await
                        .map_err(|_| ToolError::execution_failed("save_failed"))?,
                );
            } else {
                for field in missing {
                    results.push(json!({"name":field.name,"status":"cancelled"}));
                }
            }
        }
        Ok(
            json!({"status":if results.len()==1{results[0]["status"].clone()}else{json!("batch")},"results":results,"usage":"Use secret_urls[NAME] as the base URL in workflow code. Append the approved path and query. Pioneer supplies the HTTPS credential."}),
        )
    }
}
#[async_trait]
impl ToolHandler for Live {
    async fn handle(
        &self,
        invocation: ToolInvocation,
        _trace: ToolEventTrace,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let authority = self
            .processor
            .revalidate_execution_authorization_for_turn(
                &self.ctx.workspace_id,
                &self.ctx.thread_id,
                &self.ctx.turn_id,
                action(&invocation.tool_name),
            )
            .await
            .map_err(|_| ToolError::execution_failed("access_denied"))?;
        let names = self.processor.names(&authority);
        let ToolPayload::Function { arguments } = &invocation.payload else {
            return Err(ToolError::invalid_arguments("invalid secret request"));
        };
        let entries = names.list().await?;
        let data = match invocation.tool_name.as_str() {
            "secrets_list" => json!({"secrets":search(entries,arguments)}),
            "secrets_request" => {
                self.request(&invocation, parse_fields(arguments, &names)?, &entries)
                    .await?
            }
            _ => return Err(ToolError::execution_failed("access_denied")),
        };
        Ok(Box::new(FunctionToolOutput::with_payload(
            data.to_string(),
            true,
            data,
        )))
    }
}

impl MessageProcessor {
    fn names(&self, auth: &ExecutionAuthorizationContext) -> Names {
        Names {
            store: self.gateway_secrets.clone(),
            workspace: auth.workspace_id().to_owned(),
            owner: auth.initiating_principal_id().to_string(),
        }
    }
    pub(crate) async fn secret_names(
        &self,
        auth: &ExecutionAuthorizationContext,
    ) -> anyhow::Result<BTreeSet<String>> {
        ensure!(
            auth.grants_action(ResourceAction::AgentRequestObserve),
            "access_denied"
        );
        Ok(self
            .names(auth)
            .list()
            .await?
            .into_iter()
            .map(|m| m.name)
            .collect())
    }
    pub(crate) async fn shared_tools(
        self: &Arc<Self>,
        ctx: TurnToolContext,
        include_artifacts: bool,
    ) -> ToolExtensionBundle {
        let mut bundle = ToolExtensionBundle::default();
        let Ok(auth) = self
            .load_turn_execution_authorization_context(&ctx.turn_id)
            .await
        else {
            return bundle;
        };
        let live = Arc::new(Live {
            processor: self.clone(),
            ctx: ctx.clone(),
        });
        for spec in specs() {
            let name = spec.spec.name.clone();
            if !granted(&auth, &name) {
                continue;
            }
            let handler: Arc<dyn ToolHandler> = match name.as_str() {
                ARTIFACT_READ_TOOL | ARTIFACT_CREATE_TOOL if !include_artifacts => continue,
                ARTIFACT_READ_TOOL | ARTIFACT_CREATE_TOOL => self.shared_artifact_handler(
                    ArtifactToolContext {
                        workspace_id: ctx.workspace_id.clone(),
                        thread_id: ctx.thread_id.clone(),
                        turn_id: ctx.turn_id.clone(),
                    },
                    false,
                ),
                _ => live.clone(),
            };
            bundle.specs.push(spec);
            bundle.handlers.push((name, handler));
        }
        bundle
    }

    pub(crate) fn workflow_code_available() -> bool {
        super::apps::architecture().is_ok()
    }

    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    pub(crate) fn workflow_code_image(language: &str) -> Option<String> {
        use pioneer_apps::runtime::Environment;
        let environment = match language {
            "python" => Environment::Python,
            "node" => Environment::Node,
            _ => return None,
        };
        super::apps::provision::image(environment).ok()
    }

    pub(super) async fn revalidate_workflow_step<'a>(
        &self,
        scope: &pioneer_crud::WorkflowScope,
        origin: &'a pioneer_workflows::Origin,
        authority: &Value,
        tool: Option<&str>,
    ) -> anyhow::Result<WorkflowStepAccess<'a>> {
        let turn = origin.turn.as_deref().context("access_denied")?;
        let admission = ExecutionAuthorizationContext::from_persisted_json(
            authority.as_str().context("access_denied")?,
        )?;
        ensure!(
            admission.workspace_id() == scope.workspace
                && admission.root_thread_id() == scope.root
                && admission.initiating_principal_id().as_str() == scope.owner
                && tool.is_none_or(|name| granted(&admission, name)),
            "access_denied"
        );
        admission.verify_current_provider_authority(self.provider_registry.as_ref())?;
        let generation = self.current_authorization_revision().await?;
        // A workflow can outlive the originating turn. Verify the exact turn
        // and its lineage, then compare the current proof with the run's root.
        let mut current = self
            .execution_leases
            .revalidate_post_turn(
                &self.crud_store,
                &admission,
                &scope.workspace,
                &origin.thread,
                turn,
                ResourceAction::TaskScheduleManage,
                generation,
            )
            .await
            .context("access_denied")?;
        if let Some(name) = tool {
            current = self
                .execution_leases
                .revalidate_context(&self.crud_store, &admission, action(name), generation)
                .await?;
        }
        ensure!(
            current.authorization()?.workspace_id() == scope.workspace
                && current.authorization()?.thread_id() == scope.root,
            "access_denied"
        );
        let mut snapshot = self
            .crud_store
            .get_turn_execution_security_snapshot(turn)
            .await?
            .context("access_denied")?
            .snapshot;
        snapshot.permission_profile = pioneer_protocol::intersect_turn_permission_profiles(
            &snapshot.permission_profile,
            current.effective_permission_profile(),
            pioneer_protocol::TurnPermissionProfileSource::TaskPermissionCap,
        );
        Ok(WorkflowStepAccess {
            turn,
            admission,
            current,
            snapshot,
        })
    }

    pub(crate) async fn execute_workflow_code(
        &self,
        call: pioneer_workflows::CodeInvocation,
    ) -> anyhow::Result<Value> {
        ensure!(Self::workflow_code_available(), "code_unavailable");
        #[cfg(all(target_os = "macos", target_arch = "x86_64"))]
        {
            let _ = call;
            anyhow::bail!("code_unavailable")
        }
        #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
        {
            let WorkflowStepAccess {
                admission,
                current,
                mut snapshot,
                ..
            } = self
                .revalidate_workflow_step(&call.scope, &call.origin, &call.authority, None)
                .await?;
            let policy = &snapshot.permission_profile.effective_policy;
            if policy.network != pioneer_protocol::PermissionBehavior::Allow
                || !admission.grants_action(ResourceAction::McpUse)
            {
                snapshot.network = pioneer_protocol::TurnNetworkPolicySnapshot::disabled();
            }
            if !call.secrets.is_empty() {
                ensure!(
                    snapshot.network.mode != pioneer_protocol::TurnNetworkMode::Disabled
                        && pioneer_tools::policy_denies_tool_name(policy, "secrets_list").is_none(),
                    "access_denied"
                );
                for action in [ResourceAction::AgentRequestObserve, ResourceAction::McpUse] {
                    self.execution_leases
                        .revalidate_context(
                            &self.crud_store,
                            &admission,
                            action,
                            current.validated_policy_generation(),
                        )
                        .await?;
                }
            }
            self.run_workflow_sandbox(call, snapshot, self.names(&admission))
                .await
        }
    }

    pub(crate) async fn invoke_workflow(
        self: &Arc<Self>,
        call: pioneer_workflows::Invocation,
    ) -> anyhow::Result<Value> {
        let name = &call.tool.id;
        let WorkflowStepAccess {
            turn,
            admission,
            current,
            snapshot,
        } = self
            .revalidate_workflow_step(&call.scope, &call.origin, &call.authority, Some(name))
            .await?;
        let spec = workflow_specs()
            .into_iter()
            .find(|s| s.program.as_ref() == Some(&call.tool))
            .context("tool_changed")?;
        if name == "apply_patch" {
            return self.apply_workflow_patch(&call, turn, &snapshot).await;
        }
        let handler: Arc<dyn ToolHandler> = match name.as_str() {
            ARTIFACT_READ_TOOL | ARTIFACT_CREATE_TOOL => {
                if name == ARTIFACT_READ_TOOL {
                    let id = call.arguments["artifactId"]
                        .as_str()
                        .context("missing artifactId")?;
                    let gate = crate::authorization::AuthorizationService::new().authorize_action(
                        current.principal()?.kind,
                        current.principal()?.role_key.as_ref(),
                        ResourceAction::ArtifactRead,
                    );
                    let proof = crate::authorization::AuthorizationResolver::new(
                        self.crud_store.as_ref().clone(),
                    )
                    .authorize_artifact(
                        current.principal()?,
                        &gate,
                        ResourceAction::ArtifactRead,
                        id,
                        Some(current.authorization()?.workspace_id()),
                        Some(current.authorization()?.thread_id()),
                    )
                    .await?;
                    ensure!(
                        matches!(proof, crate::authorization::ProofResolution::Authorized(_)),
                        "access_denied"
                    );
                } else {
                    self.execution_leases
                        .revalidate_context(
                            &self.crud_store,
                            &admission,
                            ResourceAction::ArtifactBindThread,
                            current.validated_policy_generation(),
                        )
                        .await?;
                }
                self.shared_artifact_handler(
                    ArtifactToolContext {
                        workspace_id: call.scope.workspace.clone(),
                        thread_id: call.origin.thread.clone(),
                        turn_id: turn.to_owned(),
                    },
                    true,
                )
            }
            _ => anyhow::bail!("tool_changed"),
        };
        let context = PermissionEvaluationContext {
            pending_approvals: Default::default(),
            workspace_id: Some(call.scope.workspace),
            thread_id: Some(call.origin.thread),
            turn_id: None,
            permission_profile: snapshot.permission_profile.clone(),
        };
        let bundle = ToolExtensionBundle {
            specs: vec![spec],
            handlers: vec![(name.clone(), handler)],
        };
        let raw = RawToolCall {
            call_id: format!(
                "workflow/{}/{}/{}/{}/{}",
                call.run_id, call.revision, call.step, call.attempt_no, call.call_id
            ),
            tool_name: name.clone(),
            arguments: serde_json::to_string(&call.arguments)?,
        };
        Ok(ToolCallRuntime::execute_program(
            bundle,
            &call.tool,
            context,
            snapshot,
            raw,
            call.cancellation,
        )
        .await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names() -> Names {
        Names {
            store: Arc::new(crate::secrets::GatewaySecrets::new(Arc::new(
                pioneer_keystore::MemorySecretStore::new(),
            ))),
            workspace: "ws".into(),
            owner: "alice".into(),
        }
    }

    #[test]
    fn validation_identifies_the_missing_metadata_before_opening_a_form() {
        let fields = json!({"secrets":[{"name":"A","question":"Which token?","description":"Read reports"},{"name":"B","question":"Which key?"}]});
        let error = parse_fields(&fields, &names()).unwrap_err();
        assert!(error.to_string().contains("secrets[1].description"));
    }

    #[test]
    fn only_compatible_tools_reach_the_program_catalog() {
        let tools = workflow_specs()
            .into_iter()
            .filter_map(|s| s.program)
            .map(|s| s.id)
            .collect::<BTreeSet<_>>();
        for name in ["artifact_read", "artifact_create", "apply_patch"] {
            assert!(tools.contains(name))
        }
        for name in [
            "secrets_list",
            "secrets_request",
            "artifact_prepare",
            "artifact_register",
        ] {
            assert!(!tools.contains(name))
        }
    }

    #[tokio::test]
    async fn metadata_search_is_scoped_and_never_replaces_a_user_key() {
        let names = names();
        let mut fields = parse_fields(
            &json!({"secrets":[{
                "name":"GH_ACME","question":"Which GitHub token?","description":"Read issues","origin":"https://API.github.com:443/",
                "account":"acme","method":"get","path":"/issues","header":"Authorization"
            }]}),
            &names,
        )
        .unwrap();
        let (question, field) = fields.pop().unwrap();
        assert_eq!(question, "Which GitHub token?");
        assert_eq!(field.origin.as_deref(), Some("https://api.github.com"));
        assert!(
            names
                .store
                .create_user_secret("ws", "alice", field.clone(), "first-value")
                .unwrap()
        );
        assert!(
            !names
                .store
                .create_user_secret("ws", "alice", field.clone(), "replacement")
                .unwrap()
        );
        assert!(names.store.user_secrets("ws", "bob").unwrap().is_empty());
        assert!(
            names
                .store
                .user_secrets("other", "alice")
                .unwrap()
                .is_empty()
        );
        let list = search(names.list().await.unwrap(), &json!({"query":"gh-acme"}));
        assert_eq!(list.len(), 1);
        assert!(!json!(list).to_string().contains("first-value"));
        let mut proposed = field.clone();
        proposed.name = "GITHUB_TOKEN".into();
        assert!(candidate(&list[0], &proposed));
        proposed.path = Some("/pulls".into());
        assert!(!candidate(&list[0], &proposed));
        proposed.path = field.path.clone();
        proposed.account = Some("other".into());
        assert!(!candidate(&list[0], &proposed));
        let url = Url::parse("https://api.github.com/issues?page=1").unwrap();
        assert_eq!(
            names
                .resolve("GH_ACME", &url, "GET", "authorization")
                .await
                .unwrap()
                .as_str(),
            "first-value"
        );
        for (url, method, header) in [
            (
                "https://api.github.com.example.org/issues",
                "GET",
                "authorization",
            ),
            ("https://api.github.com/issues", "POST", "authorization"),
            ("https://api.github.com/other", "GET", "authorization"),
            ("https://api.github.com/issues", "GET", "other"),
        ] {
            assert!(
                names
                    .resolve("GH_ACME", &Url::parse(url).unwrap(), method, header)
                    .await
                    .is_err()
            );
        }
    }
}
