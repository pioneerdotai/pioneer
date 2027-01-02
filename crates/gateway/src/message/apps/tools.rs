//! Workspace Apps inventory, projects, package delivery and installation for the explicitly selected skill.
//! The turn supplies the actor and workspace. No App MCP selection is involved.
macro_rules! operations {
    ($($variant:ident, $name:literal, $help:literal;)*)=>{
        #[derive(Debug)]
        pub(super) enum Request { $($variant(args::$variant),)* }
        impl Request {
            pub(super) fn parse(name:&str,value:Value)->Result<Self,ToolError>{
                if value.is_object() && !value.as_object().unwrap().values().any(Value::is_null) {
                    match name {
                        $($name=> if let Ok(args)=serde_json::from_value(value) {return Ok(Self::$variant(args));},)*
                        _=>{}
                    }
                }
                Err(ToolError::invalid_arguments("Use the Apps operation schema. Omit unused fields."))
            }
        }

        pub(super) fn specs()->Vec<ConfiguredToolSpec>{
            vec![$({
                let mut schema=json!(schemars::schema_for!(args::$variant));
                let obj=schema.as_object_mut().unwrap();
                obj.remove("$schema");
                obj.remove("title");
                for property in obj.get_mut("properties").unwrap().as_object_mut().unwrap().values_mut() {
                    if let Some(types)=property["type"].as_array() && types.len()==2 && types[1]=="null" {
                        property["type"]=types[0].clone();
                    }
                }
                ConfiguredToolSpec::new(ToolSpec::new($name,$help,schema,PayloadKind::Function),
                    if pioneer_tools::apps_mutation($name){ExecutionClass::Exclusive}else{ExecutionClass::Shared},
                    pioneer_protocol::ToolOutputPolicySnapshot::for_tool_name($name))
            }),*]
        }
    }
}

mod delivery;
mod development;
pub(super) mod environment;
mod testing;
pub(in crate::message) use delivery::UploadGrant;
mod projects;
mod releases;
mod sources;
use super::MessageProcessor;
use crate::{auth::AuthenticatedSessionPrincipal, authorization::ResourceAction};
use anyhow::{Result, ensure};
use async_trait::async_trait;
use pioneer_agent::TurnToolContext;
use pioneer_protocol::{AppItem, PackageKind, PrincipalKind, TurnSkillBinding};
use pioneer_tools::{
    APPS_DOMAIN_TOOL_NAMES, ConfiguredToolSpec, ExecutionClass, FunctionToolOutput, PayloadKind,
    ToolError, ToolExtensionBundle, ToolHandler, ToolInvocation, ToolOutput, ToolPayload, ToolSpec,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

pub(crate) const SKILL_ID: &str = "ApPs4mQ8xN3bV7kL9sT2w";
pub(crate) const SKILL_VERSION: &str = "1.8.0";
const PAGE_SIZE: usize = 20;

pub(crate) fn selected(bindings: &[TurnSkillBinding]) -> bool {
    bindings.iter().any(|b| {
        b.skill_id.as_str() == SKILL_ID
            && b.skill_version.as_deref() == Some(SKILL_VERSION)
            && b.skill_owner.as_deref() == Some("pioneer")
            && b.skill_slug == "apps"
            && b.source_kind == pioneer_skills::SkillSourceKind::System.as_db_value()
            && b.resolved_reason
                == pioneer_skills::SkillResolvedReason::ExplicitCapability.as_db_value()
    })
}

pub(in crate::message) async fn agent_allowed(
    binding: &crate::message::agent_action_tools::AgentActionRuntimeBinding,
) -> bool {
    let facts = binding.adapter.lock().await.persistence_facts();
    let registry = crate::authorization::RoleDefinitionRegistry::new();
    [
        ResourceAction::SkillUse,
        ResourceAction::SkillDiscover,
        ResourceAction::McpDiscover,
    ]
    .into_iter()
    .all(|action| {
        registry.agent_policy_allows(&facts.agent_authorization_role_key, action)
            && facts
                .agent_authorization_allowed_actions
                .iter()
                .any(|granted| granted == action.safe_name())
    })
}

// A turn grants use of the explicitly selected system skill. App installation
// also requires its own agent grant and the user's live package permissions.
// Do not add global SkillManage/McpManage privileges to execution leases.
pub(in crate::message) async fn agent_can_install(
    binding: &crate::message::agent_action_tools::AgentActionRuntimeBinding,
) -> bool {
    let facts = binding.adapter.lock().await.persistence_facts();
    let action = ResourceAction::AppInstall;
    crate::authorization::RoleDefinitionRegistry::new()
        .agent_policy_allows(&facts.agent_authorization_role_key, action)
        && facts
            .agent_authorization_allowed_actions
            .iter()
            .any(|a| a == action.safe_name())
}

pub(crate) fn specs() -> Vec<ConfiguredToolSpec> {
    let id = json!({
        "type": "string", "minLength": 1,
        "description": "Exact installation id returned by apps_list."
    });
    let definitions = [
        (
            "apps_capabilities",
            "Read this Gateway's App package limits, managed runtime targets, resources, Host API, project access and permitted operations. No installation required.",
            json!({"topic":{"type":"string","description":"Optional bundled reference page to read.",
                "enum":crate::system_skills::apps_reference_pages().map(|(name,_)|name).collect::<Vec<_>>()}}),
            vec![],
        ),
        (
            "apps_list",
            "List Apps in the current workspace by installation id, including disabled Apps. Pass next_after as after until null. Names may repeat.",
            json!({"after":{"type":"string","minLength":1}}),
            vec![],
        ),
        (
            "apps_get",
            "Read one App's revision, active release, permitted source references, visible components and diagnostics. Optional resource measurements require administrative visibility.",
            json!({"app_id":id,"include_resource_usage":{"type":"boolean","default":false}}),
            vec!["app_id"],
        ),
        (
            "apps_runtime_info",
            "Read the current App execution state and diagnostic code without starting it or fetching logs.",
            json!({"app_id":id}),
            vec!["app_id"],
        ),
    ];
    definitions.into_iter().map(|(name, description, properties, required)| {
        let schema = json!({
            "type":"object", "properties":properties, "required":required, "additionalProperties":false
        });
        ConfiguredToolSpec::new(
            ToolSpec::new(name, description, schema, PayloadKind::Function),
            ExecutionClass::Shared,
            pioneer_protocol::ToolOutputPolicySnapshot::for_tool_name(name),
        )
    }).chain(projects::specs()).chain(delivery::specs()).chain(development::specs()).chain(environment::specs()).chain(testing::specs()).collect()
}

#[derive(Deserialize, Debug)]
#[serde(tag = "tool", content = "arguments", deny_unknown_fields)]
enum Operation {
    #[serde(skip)]
    Project(projects::Request),
    #[serde(skip)]
    Delivery(delivery::Request),
    #[serde(skip)]
    Development(development::Request),
    #[serde(skip)]
    Test(testing::Request),
    #[serde(skip)]
    Environment(environment::Request),
    #[serde(rename = "apps_capabilities")]
    Capabilities { topic: Option<String> },
    #[serde(rename = "apps_list")]
    List {
        #[serde(default)]
        after: Option<String>,
    },
    #[serde(rename = "apps_get")]
    Get {
        app_id: String,
        #[serde(default)]
        include_resource_usage: bool,
    },
    #[serde(rename = "apps_runtime_info")]
    RuntimeInfo { app_id: String },
}

impl Operation {
    fn parse(name: &str, arguments: Value) -> Result<Self, ToolError> {
        if name.starts_with("apps_package_")
            || matches!(
                name,
                "apps_preview"
                    | "apps_install"
                    | "apps_update"
                    | "apps_updates_list"
                    | "apps_update_get"
                    | "apps_update_resume"
                    | "apps_update_cancel"
                    | "apps_start"
                    | "apps_open"
                    | "apps_releases_list"
                    | "apps_release_get"
            )
        {
            return delivery::Request::parse(name, arguments).map(Self::Delivery);
        }
        if name.starts_with("apps_env_") {
            return environment::Request::parse(name, arguments).map(Self::Environment);
        }
        if name.starts_with("apps_test_") {
            return testing::Request::parse(name, arguments).map(Self::Test);
        }
        if name.starts_with("apps_dev_") {
            return development::Request::parse(name, arguments).map(Self::Development);
        }
        if name.starts_with("apps_project") {
            return projects::Request::parse(name, arguments).map(Self::Project);
        }
        let invalid = || {
            ToolError::invalid_arguments(
                "Invalid Apps arguments. Use the selected tool's schema and exact installation id.",
            )
        };
        if !arguments.is_object()
            || arguments.get("after").is_some_and(Value::is_null)
            || arguments.get("topic").is_some_and(|value| {
                !crate::system_skills::apps_reference_pages()
                    .any(|(name, _)| Some(name) == value.as_str())
            })
        {
            return Err(invalid());
        }
        let read: Self = serde_json::from_value(json!({"tool":name,"arguments":arguments}))
            .map_err(|_| invalid())?;
        let id = match &read {
            Self::Capabilities { .. }
            | Self::Project(_)
            | Self::Delivery(_)
            | Self::Environment(_)
            | Self::Test(_)
            | Self::Development(_) => None,
            Self::List { after } => after.as_ref(),
            Self::Get { app_id, .. } | Self::RuntimeInfo { app_id } => Some(app_id),
        };
        if id.is_some_and(|id| id.trim().is_empty() || id.trim() != id) {
            return Err(invalid());
        }
        Ok(read)
    }
}

struct Access {
    local: bool,
    principal: AuthenticatedSessionPrincipal,
    operations: Vec<&'static str>,
}

// Installation and launch return the same metadata as the read tools.
// Check their availability before initiating any side effects, including
// when a resumed CLI turn has a narrower catalog.
fn retain_permitted_results(operations: &mut Vec<&'static str>) {
    let details = operations.contains(&"apps_get");
    let update = operations.contains(&"apps_update");
    let runtime = operations.contains(&"apps_runtime_info");
    let dev_status = operations.contains(&"apps_dev_status");
    let can_open = operations.contains(&"apps_open");
    let can_replace =
        operations.contains(&"apps_dev_start") && operations.contains(&"apps_dev_stop");
    let test_read = operations.contains(&"apps_test_get");
    let test_remove = operations.contains(&"apps_test_remove");
    let env_read =
        operations.contains(&"apps_env_get") && operations.contains(&"apps_project_read");
    let env_write = env_read
        && operations.contains(&"apps_project_edit")
        && operations.contains(&"apps_env_stop");
    let control = env_write
        && operations.contains(&"apps_env_process_stop")
        && operations.contains(&"apps_env_process_get");
    operations.retain(|op| match *op {
        "apps_env_exec" | "apps_env_process_input" => control,
        "apps_env_get"
        | "apps_env_list"
        | "apps_env_process_get"
        | "apps_env_process_output"
        | "apps_env_processes" => env_read,
        op if op.starts_with("apps_env_") => env_write,
        "apps_test_create" => test_read && test_remove,
        "apps_test_update"
        | "apps_test_reset"
        | "apps_test_restart"
        | "apps_test_component"
        | "apps_test_request" => test_read,
        "apps_test_open" => test_read && can_open && details,
        "apps_install" | "apps_update" => details && runtime,
        "apps_update_resume" => update && details && runtime,
        "apps_update_get" | "apps_updates_list" => details,
        "apps_dev_status" => details && runtime,
        "apps_dev_open" => details && runtime && can_open,
        "apps_dev_restart" => details && runtime && dev_status && can_replace,
        "apps_dev_add" | "apps_dev_start" => details && runtime && dev_status,
        "apps_start" => runtime,
        "apps_open" | "apps_releases_list" | "apps_release_get" => details,
        _ => true,
    });
}

impl MessageProcessor {
    async fn apps_access(&self, context: &TurnToolContext, post_turn: bool) -> Result<Access> {
        let agent_manage = if let Some(binding) = self.agent_action_binding(&context.turn_id).await
        {
            ensure!(agent_allowed(&binding).await, "apps.unavailable");
            agent_can_install(&binding).await
        } else {
            true
        };
        if post_turn {
            // A finished native or CLI turn may have dropped its live adapter.
            // Check its immutable launch ceiling against today's role registry.
            let db = self.crud_store.database_connection();
            if let Some(response) =
                pioneer_crud::load_agent_turn_response(&db, &context.turn_id).await?
            {
                let grant = pioneer_crud::load_agent_execution_grant(&db, &response.execution_id)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("apps.unavailable"))?;
                let grant: Value = serde_json::from_str(&grant.grant_json)?;
                let role = grant["role_key"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("apps.unavailable"))?;
                let registry = crate::authorization::RoleDefinitionRegistry::new();
                for action in [
                    ResourceAction::SkillUse,
                    ResourceAction::SkillDiscover,
                    ResourceAction::McpDiscover,
                    ResourceAction::AppInstall,
                ] {
                    ensure!(
                        registry.agent_policy_allows(role, action)
                            && grant["allowed_actions"]
                                .as_array()
                                .is_some_and(|allowed| allowed
                                    .iter()
                                    .any(|value| value.as_str() == Some(action.safe_name()))),
                        "apps.unavailable"
                    );
                }
            }
        }
        let auth = if post_turn {
            self.revalidate_post_turn_execution_authorization(
                &context.workspace_id,
                &context.thread_id,
                &context.turn_id,
                None,
                ResourceAction::SkillUse,
            )
            .await?
        } else {
            self.revalidate_tool_execution_authorization(
                &context.workspace_id,
                &context.thread_id,
                &context.turn_id,
                None,
                ResourceAction::SkillUse,
            )
            .await?
        };
        crate::authorization::record_tool_decision(
            ResourceAction::SkillUse,
            "workspace_apps",
            auth.authorization()?.decision(),
        );
        let principal = auth.initiating_principal(&self.crud_store).await?;
        self.admit_package_discovery(&principal, &context.workspace_id)
            .await?;
        let policy = &auth.effective_permission_profile().effective_policy;
        let local_access = principal.kind == PrincipalKind::Superuser
            && auth.principal()?.principal_id == principal.principal_id
            && auth.effective_permission_profile().mode
                == pioneer_protocol::TurnPermissionMode::FullAccess
            && policy.shell_command == pioneer_protocol::PermissionBehavior::Allow
            && policy.file_write == pioneer_protocol::PermissionBehavior::Allow
            && policy.file_read == pioneer_protocol::PermissionBehavior::Allow
            && ["read_file", "apply_patch", "exec_command"]
                .into_iter()
                .all(|name| pioneer_tools::policy_denies_tool_name(policy, name).is_none())
            && !policy.allowed_paths_restricted
            && policy.allowed_paths.is_empty()
            && self
                .crud_store
                .get_turn_execution_security_snapshot(&context.turn_id)
                .await?
                .is_some_and(|r| {
                    r.snapshot.sandbox.filesystem.kind
                        == pioneer_protocol::TurnFilesystemSandboxKind::Unrestricted
                });
        let local = cfg!(unix) && local_access;
        let manage = agent_manage
            && auth.principal()?.principal_id == principal.principal_id
            && self
                .admit_app_management(&principal, &context.workspace_id)
                .await
                .is_ok();
        let operations = APPS_DOMAIN_TOOL_NAMES
            .iter()
            .copied()
            .filter(|name| {
                !(name.starts_with("apps_dev_")
                    || name.starts_with("apps_env_")
                    || name.starts_with("apps_test_"))
                    || (local_access && manage)
            })
            .filter(|name| {
                manage
                    || !matches!(
                        *name,
                        "apps_install" | "apps_update" | "apps_update_resume" | "apps_start"
                    )
            })
            .filter(|name| pioneer_tools::policy_denies_tool_name(policy, name).is_none())
            .collect();
        Ok(Access {
            local,
            principal,
            operations,
        })
    }

    pub(crate) async fn apps_tools(
        self: &Arc<Self>,
        context: TurnToolContext,
    ) -> Option<ToolExtensionBundle> {
        let access = self.apps_access(&context, false).await.ok()?;
        self.apps_bundle(context, access.operations)
    }

    /// A resumed external turn may have a narrower frozen tool catalog.
    /// Report only the intersection with that catalog to the caller.
    pub(crate) async fn cli_apps_tools(
        self: &Arc<Self>,
        context: TurnToolContext,
    ) -> Option<ToolExtensionBundle> {
        let mut access = self.apps_access(&context, false).await.ok()?;
        let bindings = self
            .crud_store
            .list_turn_mcp_bindings(&context.turn_id)
            .await
            .ok()?;
        let family = crate::turn_mcp::native_tools::NativeToolFamily::Apps;
        access.operations.retain(|name| {
            bindings.iter().any(|binding| {
                binding.server_installation_id == family.server_id()
                    && binding.server_name == family.server_name()
                    && binding.raw_tool_name == *name
                    && binding.canonical_callable_name == *name
            })
        });
        self.apps_bundle(context, access.operations)
    }

    fn apps_bundle(
        self: &Arc<Self>,
        context: TurnToolContext,
        mut operations: Vec<&'static str>,
    ) -> Option<ToolExtensionBundle> {
        retain_permitted_results(&mut operations);
        let specs = specs()
            .into_iter()
            .filter(|spec| operations.contains(&spec.spec.name.as_str()))
            .collect::<Vec<_>>();
        let handler: Arc<dyn ToolHandler> = Arc::new(AppsHandler {
            processor: self.clone(),
            context,
            bound: operations,
            post_turn: false,
        });
        let handlers = specs
            .iter()
            .map(|spec| (spec.spec.name.clone(), handler.clone()))
            .collect();
        (!specs.is_empty()).then_some(ToolExtensionBundle { specs, handlers })
    }

    async fn apps_capabilities(&self, access: &Access, topic: Option<String>) -> Value {
        let target = super::architecture().ok();
        let delivery = self
            .package_delivery_context()
            .for_package(PackageKind::App);
        let limits = delivery.limits_for_package(PackageKind::App);
        let recovery = if target.is_some() {
            self.app_runtime.recovery_state().await
        } else {
            "unsupported"
        };
        let endpoint_configured = self
            .gateway_listen_addr
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .is_some();
        use pioneer_protocol::{
            AppsCapabilities, AppsDevelopment, AppsHostApi, AppsManagedRuntime, AppsPackageLimits,
        };
        json!(AppsCapabilities {
            gateway_version: env!("CARGO_PKG_VERSION").into(),
            skill_version: SKILL_VERSION.into(),
            reference: "references/v1/index.md".into(),
            topics: crate::system_skills::apps_reference_pages()
                .map(|(name, _)| name.to_owned())
                .collect(),
            guide: crate::system_skills::apps_reference_pages()
                .find(|(name, _)| Some(*name) == topic.as_deref())
                .map(|(name, body)| pioneer_protocol::AppsReferencePage {
                    topic: name.into(),
                    markdown: body.into(),
                }),
            operations: access.operations.iter().map(|s| (*s).to_owned()).collect(),
            environments: Some(environment::capabilities(self, access)),
            managed_runtime: AppsManagedRuntime {
                supported: target.is_some(),
                installed: if target.is_some() {
                    self.app_runtime.runtime_installed().await
                } else {
                    Some(false)
                },
                target: target.map(str::to_owned),
                recovery: recovery.into(),
                environments: environments(target)
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                diagnostic: target
                    .is_none()
                    .then(|| pioneer_protocol::APPS_UNSUPPORTED_HOST_PLATFORM.into()),
            },
            resources: self.app_resources.capabilities().await,
            host_api: AppsHostApi {
                endpoint_configured,
                capabilities: super::HOST_CAPABILITIES
                    .iter()
                    .map(|s| (*s).to_owned())
                    .collect(),
            },
            projects: projects::capabilities(access),
            local_package_prepare: access.local
                && access.operations.contains(&"apps_package_prepare"),
            package_ttl_seconds: delivery.upload_ttl_secs,
            selected_apps: Vec::new(),
            deferred_updates: access.operations.contains(&"apps_update")
                && access.operations.contains(&"apps_update_get"),
            updates: access.operations.contains(&"apps_update"),
            activation_recovery: true,
            release_history: access.operations.contains(&"apps_releases_list")
                && access.operations.contains(&"apps_release_get"),
            test_installations: target.is_some()
                && endpoint_configured
                && recovery == "recovered"
                && access.operations.contains(&"apps_test_create"),
            development: AppsDevelopment {
                local_dev_app: endpoint_configured && access.operations.contains(&"apps_dev_add"),
                managed_dev_server: endpoint_configured
                    && access.operations.contains(&"apps_dev_start"),
                desktop_open_request: endpoint_configured
                    && access.operations.contains(&"apps_dev_open"),
                local_project_copy: access.local
                    && access.operations.contains(&"apps_dev_add")
                    && access.operations.contains(&"apps_project_read")
                    && access.operations.contains(&"apps_project_edit"),
                requires_gateway_loopback: true,
            },
            package_limits: AppsPackageLimits {
                archive_bytes: delivery.max_upload_compressed_bytes,
                expanded_bytes: limits.expanded_bytes,
                entry_bytes: limits.entry_bytes,
                entries: limits.entries,
                depth: limits.depth,
                components: limits.components,
                upload_chunk_bytes: delivery.upload_max_chunk_size_bytes,
            },
        })
    }
}

#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
fn environments(target: Option<&str>) -> Vec<&'static str> {
    use pioneer_apps::runtime::Environment;
    [
        Environment::Node,
        Environment::Python,
        Environment::Native,
        Environment::Wasm,
    ]
    .into_iter()
    .filter(|&env| target.is_some() && super::provision::image(env).is_ok())
    .map(Environment::name)
    .collect()
}

#[cfg(all(target_os = "macos", target_arch = "x86_64"))]
fn environments(_: Option<&str>) -> Vec<&'static str> {
    Vec::new()
}

// Project only the inventory already filtered by the package service. Raw
// component diagnostics, image references, URLs and source metadata stay local.
fn summary(app: &AppItem) -> Value {
    json!({"id":app.id,"slug":app.slug,"name":app.name,"version":app.version,
        "description":app.description,
        "enabled":app.enabled,"revision":app.revision,"state":app.state,"status":app.status,
        "runtime_status":app.runtime_status,
        "components":app.components.iter().map(|c| json!({
            "kind":c.kind, "member_key":c.member_key, "status":c.status,
            "runtime_status":c.runtime_status, "skill_id":c.skill_id,
            "mcp_installation_id":c.mcp_installation_id
        })).collect::<Vec<_>>()})
}

pub(in crate::message) fn details(app: AppItem, origin: &str, measure: bool) -> Value {
    let mut result = summary(&app);
    let metadata = &app.metadata;
    result["origin"] = json!(origin);
    result["configuration_required"] = json!(app.components.iter().any(|component| matches!(
        component.runtime_status.as_deref(),
        Some("authrequired" | "auth_required" | "insufficientscope")
    )));
    result["metadata"] = json!({
        "display_name":metadata.display_name, "developer_name":metadata.developer_name,
        "short_description":metadata.short_description, "description":metadata.description,
        "long_description":metadata.long_description, "category":metadata.category,
        "keywords":metadata.keywords, "license":metadata.license,
        "app":metadata.app.as_ref().map(|a| json!({
            "has_ui":a.has_ui, "categories":a.categories,
            "default_locale":a.default_locale, "localizations":a.localizations,
            "registry_managed":a.registry_managed
        }))
    });
    for (i, component) in app.components.iter().enumerate() {
        if let Some(code) = &component.diagnostic {
            result["components"][i]["diagnostic"] = notice(code);
        }
    }
    result["diagnostics"] = json!(
        app.diagnostics
            .iter()
            .map(|d| notice(&d.code))
            .collect::<Vec<_>>()
    );
    result["auto_unload"] = json!(app.auto_unload);
    result["allow_implicit_invocation"] = json!(app.allow_implicit_invocation);
    if measure {
        result["resource_usage"] = json!(app.resource_usage);
    }
    result
}

fn page(apps: Vec<AppItem>, mut more: bool) -> Value {
    // Leave room for the envelope and the serialized text copy in CLI results.
    let mut remaining = pioneer_protocol::TOOL_RESPONSE_MAX_BYTES / 3;
    let mut items = Vec::new();
    let mut last = None;
    for app in &apps {
        let item = summary(app);
        let bytes = item.to_string().len();
        if bytes > remaining && !items.is_empty() {
            more = true;
            break;
        }
        remaining = remaining.saturating_sub(bytes);
        items.push(item);
        last = Some(&app.id);
    }
    json!({"apps":items, "next_after":last.filter(|_| more)})
}

// A failure can contain local paths, command lines or backend output.
// Even for administrators only repeat recognized codes and fixed explanations.
fn notice(raw: &str) -> Value {
    let code = raw.split_once(':').map_or(raw, |(code, _)| code);
    let message = match code {
        "apps.activation_failed" | "apps.activation_interrupted" => {
            "The candidate could not be activated."
        }
        "apps.recovery_requires_manager" | "apps.rollback_failed" | "apps.recovery_failed" => {
            "Recovery needs an authorized retry."
        }
        "apps.data_checkpoint_failed" => "The managed data checkpoint is unavailable.",
        "apps.stop_failed" => "Previous execution did not stop cleanly.",
        "apps.session_changed" => "The active session changed during shutdown.",
        "apps.switch_failed" => "Release files could not be switched.",
        "apps.components_failed" => "The updated components could not be applied.",
        "plugins.package_changed" => "The installed package changed during activation.",
        "apps.mcp_probe_failed" => "An updated MCP component failed its readiness check.",
        "plugins.interrupted" => "Retry the original operation to recover the interrupted release.",
        "plugins.component_install_failed" => "A component could not be installed.",
        "components_unavailable" => "Some components are unavailable.",
        "registry_cleanup_pending" => "The release is active. Retired resources await cleanup.",
        "app_package_unavailable" | "apps.package_changed" | "fresh_package_required" => {
            "Installed files could not be verified. A fresh package may be required."
        }
        "operation_interrupted" | "reapply_native_change" => {
            "The package operation was interrupted."
        }
        "app_rollback_then_remove" => "Rollback is pending before removal.",
        "app_rollback_pending" => "The previous release has not yet been restored.",
        "app_update_failure" => "The release update failed.",
        "app_recovery_failure" => "Recovery of the previous release failed.",
        "app_previous_version" => "The previous version is recorded in the update history.",
        "app_target_version" => "The target version is recorded in the update history.",
        "apps.state_unavailable" => "The Gateway could not read the current App state.",
        "apps.execution_unavailable" => "No active execution is available.",
        "apps.invalid_execution_root" | "apps.invalid_path" => "An App runtime path was rejected.",
        "app_update_pending" => "An update is pending.",
        "app_in_use" => "Agent work is still running.",
        "apps.storage_recovering" => "Storage recovery is in progress.",
        "apps.disk_capacity" => "There is insufficient disk space.",
        "apps.disk_capacity_unknown" => "Free disk space could not be determined.",
        "apps.startup_timeout" => "The App did not become ready before the startup deadline.",
        "apps.execution_failed" => "The App process failed.",
        "apps.crash_budget_exhausted" => "The App exceeded its restart limit.",
        "apps.execution_bootstrap_recovery_failed" => "Runtime recovery failed.",
        "apps.runtime_cleanup_not_confirmed" => "Previous runtime cleanup could not be confirmed.",
        "apps.waiting_for_memory" => "Waiting for host memory.",
        "apps.waiting_for_launch" => "Waiting for a runtime launch slot.",
        "apps.unsupported_host_platform" => "This Gateway host cannot run managed Apps.",
        "apps.virtualization_unavailable" => "Host virtualization is unavailable.",
        "apps.runtime_missing" | "apps.runtime_unavailable" | "apps.runtime_probe_failed" => {
            "The required runtime could not be reached."
        }
        "apps.gateway_endpoint_unavailable" => "The App cannot reach the Gateway endpoint.",
        "apps.dev_component_failed" => "A development component failed.",
        "apps.dev_watch_failed" => "The development file watcher failed.",
        "apps.dev_server_unavailable" => "The development server is unavailable.",
        "apps.bundled_postgres_required" => "The requested database requires bundled PostgreSQL.",
        "apps.connection_capacity" => "Database connection capacity is exhausted.",
        "apps.kividb_lua_required" => "The requested operation needs KiviDB Lua support.",
        "apps.kividb_unavailable" | "apps.kividb_start_failed" => "KiviDB is unavailable.",
        "apps.resources_unavailable" => "Managed resources are unavailable.",
        "apps.invalid_manifest" => "The App manifest is invalid.",
        "apps.cancelled" => "The operation was cancelled.",
        _ => {
            return json!({"code":"apps.diagnostic_unavailable","message":"Additional details are unavailable through Apps discovery."});
        }
    };
    json!({"code":code,"message":message})
}

#[derive(Clone)]
pub(in crate::message) struct AppsHandler {
    processor: Arc<MessageProcessor>,
    context: TurnToolContext,
    bound: Vec<&'static str>,
    post_turn: bool,
}

impl AppsHandler {
    pub(in crate::message) async fn admit_dev(
        &self,
        operation: &str,
        workspace: &str,
        principal: &AuthenticatedSessionPrincipal,
    ) -> Result<()> {
        let current = self.authorize(operation).await?;
        ensure!(
            workspace == self.context.workspace_id
                && current.principal.principal_id == principal.principal_id
                && current.principal.session_id == principal.session_id,
            "apps.unavailable"
        );
        Ok(())
    }

    pub(in crate::message) fn deferred_grant(&self, confirm_changes: bool) -> Option<(&str, bool)> {
        self.post_turn
            .then_some((self.context.turn_id.as_str(), confirm_changes))
    }

    pub(in crate::message) async fn admit_update(
        &self,
        workspace: &str,
        principal: &AuthenticatedSessionPrincipal,
    ) -> Result<()> {
        let access = self.authorize("apps_update").await?;
        ensure!(
            workspace == self.context.workspace_id
                && principal.principal_id == access.principal.principal_id,
            "apps.unavailable"
        );
        Ok(())
    }

    pub(in crate::message) async fn admit_install(
        &self,
        workspace: &str,
        principal: &AuthenticatedSessionPrincipal,
    ) -> Result<()> {
        let access = self.authorize("apps_install").await?;
        ensure!(
            workspace == self.context.workspace_id
                && principal.principal_id == access.principal.principal_id,
            "apps.unavailable"
        );
        Ok(())
    }
    async fn app_details(&self, access: &Access, app_id: &str, measure: bool) -> Result<Value> {
        let workspace = &self.context.workspace_id;
        let (item, origin) = self
            .processor
            .package_details_for(
                &access.principal,
                workspace,
                PackageKind::App,
                app_id,
                measure,
            )
            .await?;
        let revision = item.revision;
        let mut value = details(AppItem::from_package(item), origin, measure);
        let (parent, latest) = self.release_status(app_id).await?;
        ensure!(parent.revision == revision, "plugins.stale");
        let store = &self.processor.crud_store;
        let active = if parent.execution_committed() {
            store
                .app_release(workspace, &parent.source_upload_id)
                .await?
                .filter(|r| releases::current(&parent, r))
        } else {
            None
        };
        let current = self.authorize("apps_get").await?;
        ensure!(
            current.principal.principal_id == access.principal.principal_id,
            "apps.unavailable"
        );
        if let Some(r) = active {
            value["release"] = releases::project(&current, &parent, &r);
        }
        value["update"] = releases::status(&parent, latest.as_ref());
        if current.operations.contains(&"apps_updates_list") {
            let queued = store
                .app_updates()
                .list(
                    workspace,
                    access.principal.principal_id.as_str(),
                    Some(app_id),
                    None,
                )
                .await?;
            value["update"]["pending_updates"]=json!(queued.iter().take(PAGE_SIZE).map(|q|json!({"update_id":q.id,"state":q.state,"expected_revision":q.expected_revision})).collect::<Vec<_>>());
            value["update"]["has_more"] = json!(queued.len() > PAGE_SIZE);
        }
        Ok(value)
    }

    async fn authorize(&self, name: &str) -> Result<Access> {
        let processor = &self.processor;
        let context = &self.context;
        // Native materialization precedes persistence. Every invocation, including
        // a restored CLI binding, must match the authoritative, current projection.
        ensure!(!self.post_turn || name == "apps_update", "apps.unavailable");
        let bindings = processor
            .validated_skill_projection(&context.thread_id, &context.turn_id, self.post_turn)
            .await?;
        ensure!(selected(&bindings), "apps.unavailable");
        let mut access = processor.apps_access(context, self.post_turn).await?;
        access.operations.retain(|op| self.bound.contains(op));
        retain_permitted_results(&mut access.operations);
        ensure!(access.operations.contains(&name), "apps.unavailable");
        Ok(access)
    }

    async fn execute(&self, name: &str, request: Operation) -> Result<Value> {
        let processor = &self.processor;
        let workspace = &self.context.workspace_id;
        let access = self.authorize(name).await?;
        Ok(match request {
            Operation::Environment(request) => {
                return Box::pin(environment::run(self, name, access, request)).await;
            }
            Operation::Test(request) => {
                return Box::pin(testing::run(self, name, access, request)).await;
            }
            Operation::Development(request) => {
                return Box::pin(development::run(self, name, access, request)).await;
            }
            Operation::Delivery(request) => {
                return Box::pin(delivery::run(self, name, access, request)).await;
            }
            Operation::Project(request) => {
                return Box::pin(projects::run(self, name, access, request)).await;
            }
            Operation::Capabilities { topic } => {
                let mut caps = processor.apps_capabilities(&access, topic).await;

                if access.operations.contains(&"apps_get")
                    && let Some(selection) = processor
                        .crud_store
                        .get_plugin_selection(&self.context.turn_id)
                        .await?
                        .filter(|s| s.phase == "ready")
                {
                    caps["selected_apps"] = json!(
                        selection
                            .parents
                            .into_iter()
                            .filter(|p| p.kind == PackageKind::App)
                            .map(|p| pioneer_protocol::SelectedApp {
                                app_id: p.id,
                                revision: p.revision
                            })
                            .collect::<Vec<_>>()
                    );
                }
                caps
            }
            Operation::List { after } => {
                let mut parents = processor
                    .crud_store
                    .list_package_installations_page(
                        workspace,
                        PackageKind::App,
                        after.as_deref(),
                        (PAGE_SIZE + 1) as u64,
                    )
                    .await?;
                let more = parents.len() > PAGE_SIZE;
                parents.truncate(PAGE_SIZE);
                let list = processor
                    .package_list_for(&access.principal, parents)
                    .await?;
                page(
                    list.plugins
                        .into_iter()
                        .map(AppItem::from_package)
                        .collect(),
                    more,
                )
            }
            Operation::Get {
                app_id,
                include_resource_usage,
            } => {
                self.app_details(&access, &app_id, include_resource_usage)
                    .await?
            }
            Operation::RuntimeInfo { app_id } => {
                let info = processor
                    .app_runtime_info_for(workspace, &app_id, false)
                    .await?;
                let mut value = json!({"app_id":app_id,"state":info.state,"execution_id":info.execution_id,
                    "diagnostic":info.diagnostic.as_deref().map(notice)});
                if access.operations.contains(&"apps_get") {
                    let (parent, latest) = self.release_status(&app_id).await?;
                    self.authorize("apps_get").await?;
                    value["update"] = releases::status(&parent, latest.as_ref());
                }
                self.authorize("apps_runtime_info").await?;
                value
            }
        })
    }
}

#[async_trait]
impl ToolHandler for AppsHandler {
    async fn handle(
        &self,
        invocation: ToolInvocation,
        _: pioneer_tools::ToolEventTrace,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let name = &invocation.tool_name;
        let ToolPayload::Function { arguments } = invocation.payload else {
            return Err(ToolError::invalid_arguments("expected function arguments"));
        };
        // Only canonical operation names and bounded outcomes enter the audit.
        // Never record arguments, returned metadata or internal error chains.
        let operation = APPS_DOMAIN_TOOL_NAMES
            .iter()
            .copied()
            .find(|op| *op == name.as_str())
            .ok_or_else(|| ToolError::NotFound("Unknown Apps operation".into()))?;
        let read = Operation::parse(name, arguments).inspect_err(|_| {
            tracing::info!(target:"pioneer::authorization", operation, outcome="invalid_arguments", "Apps operation");
        })?;
        let value = self.execute(name, read).await.map_err(|error| {
            tracing::info!(target:"pioneer::authorization", operation, outcome="unavailable", "Apps operation");
            match error.to_string().as_str() {
                "plugins.inventory_failed" | "packages.stale" => ToolError::execution_failed("App inventory changed or could not be loaded. Refresh the list and retry."),
                code if projects::diagnostic(code).is_some()=> ToolError::execution_failed(format!("{code}: {}",projects::diagnostic(code).unwrap())),
                _ => ToolError::NotFound("Apps operation or installation unavailable".into()),
            }
        })?;
        let outcome = if value.get("ok") == Some(&Value::Bool(false)) {
            "rejected"
        } else if value.get("code").and_then(Value::as_str) == Some("apps.head_conflict") {
            "conflict"
        } else {
            "success"
        };
        tracing::info!(target:"pioneer::authorization", operation, outcome, "Apps operation");
        let text = serde_json::to_string(&value)
            .map_err(|_| ToolError::execution_failed("Apps response encoding failed"))?;
        Ok(Box::new(FunctionToolOutput::with_payload(
            text, true, value,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_explicit_bundled_skill_selects_apps() {
        let mut binding = TurnSkillBinding {
            skill_id: pioneer_protocol::SkillId::new(SKILL_ID).unwrap(),
            skill_owner: Some("pioneer".into()),
            skill_slug: "apps".into(),
            skill_version: Some(SKILL_VERSION.into()),
            fingerprint: "bound".into(),
            source_kind: "system".into(),
            resolved_reason: "explicit_composer_capability".into(),
        };
        assert!(!selected(&[]));
        assert!(selected(std::slice::from_ref(&binding)));
        binding.skill_version = None;
        assert!(!selected(std::slice::from_ref(&binding)));
        binding.skill_version = Some("0.9.0".into());
        assert!(!selected(std::slice::from_ref(&binding)));
        binding.skill_version = Some(SKILL_VERSION.into());
        binding.resolved_reason = "implicit".into();
        assert!(!selected(std::slice::from_ref(&binding)));
        binding.resolved_reason = "explicit_composer_capability".into();
        binding.source_kind = "user".into();
        assert!(!selected(std::slice::from_ref(&binding)));
        binding.source_kind = "system".into();
        binding.skill_id = pioneer_protocol::SkillId::new("A".repeat(21)).unwrap();
        assert!(!selected(&[binding]));
    }

    #[test]
    fn partial_catalog_cannot_authorize_mutations_with_hidden_results() {
        let mut ops = vec![
            "apps_get",
            "apps_open",
            "apps_install",
            "apps_update",
            "apps_start",
            "apps_releases_list",
            "apps_release_get",
        ];
        retain_permitted_results(&mut ops);
        assert_eq!(
            ops,
            [
                "apps_get",
                "apps_open",
                "apps_releases_list",
                "apps_release_get"
            ]
        );
        let mut ops = vec![
            "apps_runtime_info",
            "apps_open",
            "apps_update",
            "apps_releases_list",
            "apps_release_get",
            "apps_install",
            "apps_start",
        ];
        retain_permitted_results(&mut ops);
        assert_eq!(ops, ["apps_runtime_info", "apps_start"]);
    }

    #[test]
    fn development_respects_partial_catalogs() {
        let mut ops = vec![
            "apps_dev_status",
            "apps_dev_restart",
            "apps_dev_start",
            "apps_dev_open",
            "apps_get",
            "apps_runtime_info",
        ];
        retain_permitted_results(&mut ops);
        assert!(ops.contains(&"apps_dev_start"));
        assert!(!ops.contains(&"apps_dev_restart"));
        assert!(!ops.contains(&"apps_dev_open"));
        ops.retain(|op| *op != "apps_get");
        retain_permitted_results(&mut ops);
        assert_eq!(ops, ["apps_runtime_info"]);
    }

    #[test]
    fn apps_have_strict_workspace_bound_operations() {
        let definitions = specs();
        assert_eq!(
            definitions
                .iter()
                .map(|d| d.spec.name.as_str())
                .collect::<Vec<_>>(),
            APPS_DOMAIN_TOOL_NAMES
        );
        for spec in definitions {
            let name = &spec.spec.name;
            assert_eq!(spec.spec.parameters["additionalProperties"], false);
            let mut args = match name.as_str() {
                "apps_capabilities" | "apps_list" => json!({}),
                "apps_updates_list" => json!({}),
                "apps_update_get" | "apps_update_cancel" => json!({"update_id":"id"}),
                "apps_update_resume" => {
                    json!({"update_id":"id","app_id":"id","expected_revision":1,"expected_fingerprint":"hash"})
                }
                "apps_update" => {
                    json!({"app_id":"id","expected_revision":1,"package_id":"pkg","expected_fingerprint":"hash"})
                }
                "apps_release_get" => json!({"app_id":"id","release_id":"pkg"}),
                "apps_releases_list" => json!({"app_id":"id"}),
                "apps_install" => json!({"package_id":"id","expected_fingerprint":"expected"}),
                "apps_start" | "apps_open" | "apps_get" | "apps_runtime_info" => {
                    json!({"app_id":"id"})
                }
                "apps_package_prepare" => json!({"request_id":"r","source_path":"/path"}),
                "apps_package_upload_start" => {
                    json!({"request_id":"r","compressed_size_bytes":1,"sha256":"a".repeat(64),"proof_sha256":"b".repeat(64)})
                }
                "apps_preview"
                | "apps_package_get"
                | "apps_package_discard"
                | "apps_package_upload_finish" => json!({"package_id":"id"}),
                _ if name.starts_with("apps_test_") => testing::sample(name),
                _ if name.starts_with("apps_env_") => environment::sample(name),
                _ if name.starts_with("apps_dev_") => development::sample(name),
                _ => projects::sample(name),
            };
            assert!(Operation::parse(name, args.clone()).is_ok());
            args["workspace_id"] = json!("foreign");
            assert!(Operation::parse(name, args).is_err());
        }
        assert!(Operation::parse("apps_capabilities", json!({"topic":"manifest"})).is_ok());
        for bad in [
            json!(null),
            json!("../../config"),
            json!("SKILL.md"),
            json!(""),
        ] {
            assert!(Operation::parse("apps_capabilities", json!({"topic":bad})).is_err());
        }
        assert!(Operation::parse("apps_install", json!({})).is_err());
        assert!(
            Operation::parse("apps_runtime_info", json!({"app_id":"id", "logs":true})).is_err()
        );
        assert!(Operation::parse("apps_get", json!({"app_id":" "})).is_err());
        assert!(
            Operation::parse(
                "apps_get",
                json!({"app_id":"id","include_resource_usage":true})
            )
            .is_ok()
        );
        assert!(Operation::parse("apps_list", json!({"after":null})).is_err());
        assert!(Operation::parse("apps_capabilities", json!([])).is_err());
    }

    #[test]
    fn inventory_pages_keep_distinct_installations_with_identical_names() {
        let mut apps = (0..=PAGE_SIZE)
            .map(|i| AppItem {
                id: format!("{i:03}"),
                name: "Example".into(),
                slug: format!("example-{i}"),
                version: Some("1.0.0".into()),
                description: None,
                metadata: Default::default(),
                enabled: i != 0,
                allow_implicit_invocation: false,
                auto_unload: None,
                resource_usage: None,
                state: "installed".into(),
                revision: 1,
                status: "installed".into(),
                runtime_status: None,
                components: Vec::new(),
                diagnostics: Vec::new(),
            })
            .collect::<Vec<_>>();
        let rest = apps.split_off(PAGE_SIZE);
        let first = page(apps, true);
        assert_eq!(first["apps"].as_array().unwrap().len(), PAGE_SIZE);
        assert_eq!(first["apps"][0]["enabled"], false);
        assert_eq!(first["apps"][0]["id"], "000");
        assert_eq!(first["next_after"], format!("{:03}", PAGE_SIZE - 1));
        let second = page(rest, false);
        assert_eq!(second["apps"][0]["id"], format!("{PAGE_SIZE:03}"));
        assert!(second["next_after"].is_null());
        assert_eq!(
            page(Vec::new(), false),
            json!({"apps":[],"next_after":null})
        );
    }

    #[test]
    fn unsupported_host_and_private_runtime_errors_are_bounded() {
        assert!(environments(None).is_empty());
        assert_eq!(
            notice("apps.startup_timeout")["code"],
            "apps.startup_timeout"
        );
        let dev = notice("apps.dev_component_failed: /private/credentials");
        assert_eq!(dev["code"], "apps.dev_component_failed");
        assert!(!dev.to_string().contains("private"));
        for private in [
            "apps.failed: /private/path",
            "host error",
            "apps.invalid\ncredential",
        ] {
            assert_eq!(notice(private)["code"], "apps.diagnostic_unavailable");
        }
    }
}
