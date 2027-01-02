//! Bounded package delivery and sequential calls to the native installers.
use super::apps::storage::{AppInstallAdmission, AppStorage};
use super::package_delivery::upload::MaterializedSkillSource;
use super::*;
use anyhow::Context;
use pioneer_observability::app_startup::AppTrace;
use pioneer_observability::app_startup::{TimedIo, measure, profile};
use pioneer_observability::scenario::Outcome as AppTraceOutcome;
mod lifecycle;
pub(crate) use lifecycle::app_oauth_activation_pending;
pub(in crate::message) use lifecycle::recovery::copy_tree as copy_app_test_data;
pub(super) use lifecycle::retained_app;
pub(super) use lifecycle::validating_app_update;
#[cfg(test)]
pub(in crate::message) use lifecycle::{PAUSE_APP_ACTIVATION, REJECT_APP_ACTIVATION};
pub(super) use lifecycle::{dev_purge_pending, dev_update_wait_reason};
use pioneer_crud::PluginOwnershipWrite;
use pioneer_packages::{ComponentPlan, Entry, Snapshot};
pub(super) mod package_plan;
use package_plan::{PackagePlan, prepare_package_plan};
use pioneer_protocol::constants::methods;
use pioneer_protocol::*;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::path::Path;

// The upload owner drops this tree on abort or expiration. A paused preview
// holds scratch and a bounded cache slot, without holding installation admission.
pub(super) struct PreparedAppUpload {
    source: MaterializedSkillSource,
    snapshot: Snapshot,
    plan: PackagePlan,
    _slot: tokio::sync::OwnedSemaphorePermit,
}

// Request-local native disclosure/status projection. List and detail share the
// same projector; a list prepares each native inventory at most once.
#[derive(Default)]
struct PluginNativeInventory {
    metadata: Option<std::collections::HashMap<String, (i64, PluginMetadata)>>,
    links: Option<std::collections::HashMap<String, Vec<pioneer_entity::package_component::Model>>>,
    skills: Option<std::collections::HashMap<String, (bool, String)>>,
    mcp: Option<std::collections::HashMap<String, (bool, Option<String>, String)>>,
}

const APP_INSTALL_MARKER: &str = ".app-installing";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PendingInstall {
    children: Vec<ReservedChild>,
    target_fingerprint: String,
}
#[derive(Serialize, Deserialize, Clone)]
struct ReservedChild {
    kind: String,
    key: String,
    id: String,
}

pub(super) fn plugin_error(id: &RequestId, message: &str) -> JsonRpcErrorResponse {
    JsonRpcErrorResponse::new(Some(id.clone()), INVALID_REQUEST_CODE, message)
}
fn validate_registry_package(
    id: &RequestId,
    slug: &str,
    release: &AppRegistryRelease,
    source: &MaterializedSkillSource,
    plan: &PackagePlan,
) -> Result<(), JsonRpcErrorResponse> {
    if plan.kind != PackageKind::App
        || plan.presentation.name != slug
        || plan.presentation.version.as_deref() != Some(&release.version)
        || source.upload.sha256 != release.sha256
    {
        return Err(plugin_error(id, "apps.registry_verification_failed"));
    }
    Ok(())
}

fn package_parse_error(id: &RequestId, error: anyhow::Error) -> JsonRpcErrorResponse {
    if let Some(code) = AppStorage::disk_error(&error) {
        return plugin_error(id, code);
    }
    if let Some(detail) = error.downcast_ref::<pioneer_apps::ManifestError>() {
        let mut response = plugin_error(id, "apps.package_rejected");
        response.error.data = Some(json!({"code":detail.code,"field":detail.field}));
        return response;
    }
    plugin_error(id, "plugins.package_rejected")
}
fn upload_preview_response(plan: &PackagePlan) -> PluginsPreviewResponse {
    PluginsPreviewResponse {
        name: plan
            .presentation
            .metadata
            .display_name
            .clone()
            .filter(|_| plan.kind == PackageKind::App)
            .unwrap_or_else(|| plan.presentation.name.clone()),
        version: plan.presentation.version.clone(),
        description: public_description(plan),
        fingerprint: plan.tree_digest.clone(),
        components: plan.components.iter().map(component_preview).collect(),
        diagnostics: public_diagnostics(plan),
    }
}

fn public_diagnostics(plan: &PackagePlan) -> Vec<PluginDiagnostic> {
    let mut diagnostics: Vec<_> = plan
        .diagnostics
        .iter()
        .take(256)
        .map(|d| PluginDiagnostic {
            code: d.code.clone(),
            path: d.pointer.clone(),
            message: d.message.clone(),
        })
        .collect();
    if plan.diagnostics.len() > 256 {
        diagnostics.push(PluginDiagnostic {
            code: "additional_package_diagnostics".into(),
            path: String::new(),
            message: "Additional package paths need attention".into(),
        });
    }
    diagnostics
}
// Description is authored public text, not arbitrary metadata. Keep the same
// bound for installed inventory, preview and vendor-adapted manifests.
fn public_description(plan: &PackagePlan) -> Option<String> {
    plan.presentation
        .description
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(|text| {
            text.chars()
                .filter(|c| !c.is_control() || *c == '\n' || *c == '\t')
                .take(2048)
                .collect::<String>()
        })
        .filter(|text| !text.trim().is_empty())
}
pub(super) fn diagnostic_affects_status(diagnostic: &PluginDiagnostic) -> bool {
    !matches!(
        diagnostic.code.as_str(),
        "unknown_manifest_field"
            | "invalid_extensions_container"
            | "vendor_subset_import"
            | "ignored_vendor_manifest"
            | "ignored_vendor_feature"
            | "registry_cleanup_pending"
    )
}

/// Resolve authored package paths into the same authenticated storage namespace as avatars.
pub(super) fn plugin_icon_links(
    metadata: &mut PluginMetadata,
    parent: &pioneer_crud::PackageRecord,
) {
    if let Some(app) = &mut metadata.app {
        for theme in [
            &mut app.icon,
            &mut app.composer_icon,
            &mut app.developer_logo,
        ]
        .into_iter()
        .flatten()
        {
            for icon in [&mut theme.light, &mut theme.dark] {
                *icon = ImageReference::app_icon(
                    &parent.workspace_id,
                    &parent.id,
                    icon.revision.clone(),
                );
            }
        }
    }
    for icon in [&mut metadata.logo, &mut metadata.composer_icon]
        .into_iter()
        .flatten()
    {
        *icon = match parent.kind {
            PackageKind::Plugin => {
                ImageReference::plugin_icon(&parent.workspace_id, &parent.id, icon.revision.clone())
            }
            PackageKind::App => {
                ImageReference::app_icon(&parent.workspace_id, &parent.id, icon.revision.clone())
            }
        };
    }
}

impl MessageProcessor {
    pub(super) async fn package_presentation_item(
        &self,
        parent: &pioneer_crud::PackageRecord,
    ) -> anyhow::Result<PluginMetadata> {
        let stored = parent.clone();
        let limits = self
            .package_delivery_context()
            .limits_for_package(parent.kind);
        let mut metadata = super::package_delivery::prepare_cancellable(move |cancellation| {
            let (_, plan) = lifecycle::verified_package(&stored, cancellation, limits)?;
            Ok(plan.presentation.metadata)
        })
        .await?;
        plugin_icon_links(&mut metadata, parent);
        Ok(metadata)
    }

    pub(in crate::message) async fn admit_plugin_image(
        &self,
        context: &crate::request_context::AuthenticatedRequestContext,
        workspace: &str,
    ) -> anyhow::Result<()> {
        self.admit_package_discovery(context.principal(), workspace)
            .await
    }

    pub(super) async fn admit_package_discovery(
        &self,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        workspace: &str,
    ) -> anyhow::Result<()> {
        use crate::authorization::{
            AuthorizationResolver, AuthorizationService, ProofResolution, ResourceAction,
        };
        let resolver = AuthorizationResolver::new((*self.crud_store).clone());
        for action in [ResourceAction::SkillDiscover, ResourceAction::McpDiscover] {
            let gate = AuthorizationService::new().authorize_action(
                principal.kind,
                principal.role_key.as_ref(),
                action,
            );
            anyhow::ensure!(
                matches!(
                    resolver
                        .authorize_workspace(principal, &gate, action, workspace)
                        .await?,
                    ProofResolution::Authorized(_)
                ),
                "plugins.not_found"
            );
        }
        Ok(())
    }

    pub(super) async fn admit_app_management(
        &self,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        workspace: &str,
    ) -> anyhow::Result<()> {
        use crate::authorization::{
            AuthorizationResolver, AuthorizationService, ResolvedResourceAccess, ResourceAction,
        };
        let service = AuthorizationService::new();
        let workspace = AuthorizationResolver::new((*self.crud_store).clone())
            .capability_workspace_facts(principal, workspace)
            .await?
            .context("apps.unavailable")?;
        anyhow::ensure!(workspace.workspace_active, "apps.unavailable");
        for action in [ResourceAction::SkillManage, ResourceAction::McpManage] {
            let gate =
                service.authorize_action(principal.kind, principal.role_key.as_ref(), action);
            let decision = service.authorize_resource(
                &gate,
                action,
                ResolvedResourceAccess::Capability {
                    workspace,
                    enabled: true,
                },
            );
            crate::authorization::record_tool_decision(action, "workspace_apps", &decision);
            anyhow::ensure!(decision.is_allowed(), "apps.unavailable");
        }
        Ok(())
    }

    pub(crate) async fn plugin_icon_snapshot(
        &self,
        context: &crate::request_context::AuthenticatedRequestContext,
        workspace: &str,
        plugin_id: &str,
        revision: &str,
    ) -> anyhow::Result<crate::images::PreparedImage> {
        self.package_icon_snapshot(context, workspace, plugin_id, revision, PackageKind::Plugin)
            .await
    }
    pub(crate) async fn app_icon_snapshot(
        &self,
        context: &crate::request_context::AuthenticatedRequestContext,
        workspace: &str,
        app_id: &str,
        revision: &str,
    ) -> anyhow::Result<crate::images::PreparedImage> {
        self.package_icon_snapshot(context, workspace, app_id, revision, PackageKind::App)
            .await
    }
    async fn package_icon_snapshot(
        &self,
        context: &crate::request_context::AuthenticatedRequestContext,
        workspace: &str,
        plugin_id: &str,
        revision: &str,
        kind: PackageKind,
    ) -> anyhow::Result<crate::images::PreparedImage> {
        use sha2::{Digest, Sha256};
        self.admit_plugin_image(context, workspace).await?;
        let parent = self
            .crud_store
            .find_package_installation(plugin_id)
            .await?
            .filter(|parent| parent.kind == kind && parent.workspace_id == workspace)
            .context("plugins.not_found")?;
        let guard = self
            .acquire_plugin_mutation(workspace, plugin_id, parent.revision)
            .await?;
        anyhow::ensure!(guard.parent.execution_committed(), "plugins.not_found");
        let revision = revision.to_owned();
        let limits = guard.limits;
        let result = guard
            .fs_prepare(move |parent, cancellation| {
                let (snapshot, plan) = lifecycle::verified_package(parent, cancellation, limits)?;
                let icon = if let Some(app) = plan.app {
                    app.images
                        .into_values()
                        .find(|icon| icon.revision == revision)
                } else {
                    plan.presentation
                        .metadata
                        .logo
                        .into_iter()
                        .chain(plan.presentation.metadata.composer_icon)
                        .find(|icon| icon.revision == revision)
                }
                .context("plugins.not_found")?;
                let bytes = snapshot.file(&icon.path).context("plugins.not_found")?;
                anyhow::ensure!(
                    hex::encode(Sha256::digest(bytes)) == icon.revision,
                    "plugins.package_changed"
                );
                let media_type = if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
                    ImageMediaType::Png
                } else if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
                    ImageMediaType::Jpeg
                } else {
                    ImageMediaType::Webp
                };
                crate::images::prepare_image(media_type, bytes.to_vec())
                    .map_err(|_| anyhow::anyhow!("plugins.invalid_icon"))
            })
            .await?;
        // Authorization can change while filesystem work is running.
        self.admit_plugin_image(context, workspace).await?;
        Ok(result)
    }
}

fn component_preview(component: &ComponentPlan) -> PluginComponentItem {
    let (kind, key) = match component {
        ComponentPlan::Skill { member_key, .. } => ("skill", member_key),
        ComponentPlan::Mcp { member_key, .. } => ("mcp", member_key),
    };
    PluginComponentItem {
        kind: kind.into(),
        member_key: key.clone(),
        status: "discovered".into(),
        diagnostic: None,
        skill_id: None,
        mcp_installation_id: None,
        runtime_status: None,
    }
}

fn capture_package(
    root: &Path,
    limits: pioneer_packages::Limits,
    kind: PackageKind,
    cancelled: impl Fn() -> bool,
) -> anyhow::Result<Snapshot> {
    if kind == PackageKind::App {
        pioneer_apps::capture_release(root, limits, cancelled)
    } else {
        Snapshot::capture(root, limits, cancelled)
    }
}

#[derive(Clone, Copy)]
enum PackageUploadMode {
    Preview,
    Install,
    RegistryInstall,
}

async fn load_uploaded_plugin(
    kind: PackageKind,
    phase: &'static str,
    mut source: MaterializedSkillSource,
    registry: bool,
) -> anyhow::Result<(MaterializedSkillSource, Snapshot, PackagePlan)> {
    let parent = pioneer_observability::scenario::Correlation::capture();
    super::package_delivery::prepare_cancellable(move |cancellation| {
        let load = || {
            anyhow::ensure!(
                source.upload.purpose == kind.as_str(),
                "plugins.upload_purpose_mismatch"
            );
            let snapshot = match source.archive_snapshot.take() {
                Some(snapshot) => {
                    if kind == PackageKind::App {
                        pioneer_apps::validate_indexed_release_metadata(&snapshot)?;
                    }
                    snapshot
                }
                None => capture_package(&source.source_dir, source.package_limits, kind, || {
                    cancellation.is_cancelled()
                })?,
            };
            super::package_delivery::check_preparation(cancellation)?;
            anyhow::ensure!(
                !snapshot
                    .entries()
                    .values()
                    .any(|entry| matches!(entry, Entry::Denied)),
                "plugins.package_rejected"
            );
            let original_entries = snapshot.entries().len();
            let cancelled = || cancellation.is_cancelled();
            let (snapshot, plan) = if registry {
                anyhow::ensure!(kind == PackageKind::App, "plugins.upload_purpose_mismatch");
                let architecture = super::apps::architecture()?;
                let (selected, app) =
                    pioneer_apps::select_registry_release(snapshot, architecture, cancelled)?;
                (selected, package_plan::source_app_plan(app)?)
            } else {
                prepare_package_plan(snapshot, kind, cancelled)?
            };
            // Renaming the extracted tree is only valid if projection kept every entry.
            source.indexed_archive &= snapshot.entries().len() == original_entries;
            Ok((source, snapshot, plan))
        };
        if kind == PackageKind::App {
            parent.run(|| profile(phase, load))
        } else {
            load()
        }
    })
    .await
}

pub(super) fn retained_native_root(package: &Path) -> PathBuf {
    package.with_file_name("package-retained-native")
}

/// Flush the journal directory and its entry in the App root before native
/// state can depend on a file written into it.
pub(in crate::message) fn sync_app_native_journal_dir(root: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(root)?.sync_all()?;
        std::fs::File::open(root.parent().context("missing App package directory")?)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = root;
    Ok(())
}

// Publish the validated regular-file snapshot without changing bytes or modes.
pub(in crate::message) fn publish_package(snapshot: &Snapshot, root: &Path) -> anyhow::Result<()> {
    publish_package_cancellable(snapshot, root, &tokio_util::sync::CancellationToken::new())
}
fn publish_package_cancellable(
    snapshot: &Snapshot,
    root: &Path,
    cancellation: &tokio_util::sync::CancellationToken,
) -> anyhow::Result<()> {
    super::package_delivery::check_preparation(cancellation)?;
    anyhow::ensure!(
        !snapshot
            .entries()
            .values()
            .any(|entry| matches!(entry, Entry::Denied)),
        "plugins.package_rejected"
    );
    std::fs::create_dir(root)?;
    let result = (|| {
        for (key, entry) in snapshot.entries() {
            super::package_delivery::check_preparation(cancellation)?;
            let path = root.join(key);
            match entry {
                Entry::Directory { .. } => {
                    std::fs::create_dir_all(&path)?;
                }
                Entry::File { .. } => {
                    let output = TimedIo(
                        measure("publish.create_file", || std::fs::File::create(&path))?,
                        "publish.write_file",
                    );
                    snapshot.write_file(key, output, || cancellation.is_cancelled())?;
                }
                Entry::Denied => unreachable!("validated package"),
            }
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for (key, entry) in snapshot.entries().iter().rev() {
                super::package_delivery::check_preparation(cancellation)?;
                let mode = match entry {
                    Entry::Directory { mode } | Entry::File { mode, .. } => *mode,
                    Entry::Denied => unreachable!("validated package"),
                };
                std::fs::set_permissions(
                    root.join(key),
                    std::fs::Permissions::from_mode(mode & 0o777),
                )?;
            }
            std::fs::set_permissions(root, std::fs::Permissions::from_mode(snapshot.root_mode()))?;
        }
        #[cfg(not(unix))]
        {
            for (key, entry) in snapshot.entries().iter().rev() {
                super::package_delivery::check_preparation(cancellation)?;
                let mode = match entry {
                    Entry::Directory { mode } | Entry::File { mode, .. } => *mode,
                    Entry::Denied => unreachable!("validated package"),
                };
                let path = root.join(key);
                let mut permissions = std::fs::metadata(&path)?.permissions();
                permissions.set_readonly(mode & 0o222 == 0);
                std::fs::set_permissions(path, permissions)?;
            }
            let mut permissions = std::fs::metadata(root)?.permissions();
            permissions.set_readonly(snapshot.root_mode() & 0o222 == 0);
            std::fs::set_permissions(root, permissions)?;
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = super::package_delivery::remove_owned_package_tree(root);
    }
    result
}

impl MessageProcessor {
    pub(super) async fn package_list_for(
        &self,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        parents: Vec<pioneer_crud::PackageRecord>,
    ) -> anyhow::Result<PluginsListResponse> {
        let mut plugins = Vec::with_capacity(parents.len());
        let ids = parents.iter().map(|p| p.id.clone()).collect::<Vec<_>>();
        let mut links = std::collections::HashMap::<String, Vec<_>>::new();
        for link in self.crud_store.plugin_components_inventory(&ids).await? {
            links.entry(link.package_id.clone()).or_default().push(link);
        }
        let mut inventory = PluginNativeInventory {
            metadata: Some(self.crud_store.plugin_metadata_inventory(&ids).await?),
            links: Some(links),
            ..Default::default()
        };
        for parent in parents {
            plugins.push(
                self.plugin_item_with_inventory(Some(principal), &parent, &mut inventory)
                    .await?,
            );
        }
        Ok(PluginsListResponse { plugins })
    }

    pub(super) async fn package_details_for(
        &self,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        workspace: &str,
        kind: PackageKind,
        plugin_id: &str,
        measure: bool,
    ) -> anyhow::Result<(PluginItem, &'static str)> {
        let parent = self
            .crud_store
            .find_package_installation(plugin_id)
            .await?
            .filter(|p| p.workspace_id == workspace && p.kind == kind)
            .context("plugins.not_found")?;
        let mut item = self
            .plugin_item_with_inventory(
                Some(principal),
                &parent,
                &mut PluginNativeInventory::default(),
            )
            .await?;
        if kind == PackageKind::App
            && (parent.execution_committed()
                || item
                    .diagnostics
                    .iter()
                    .any(|d| d.code == "app_update_pending"))
            && crate::authorization::AuthorizationService::new()
                .role_disclosure_policy(principal.kind, principal.role_key.as_ref())
                == Some(crate::authorization::RoleDisclosurePolicy::Administrative)
        {
            if measure && item.resource_usage.is_some() {
                item.resource_usage = self.app_resources.usage(&parent).await;
            }
            if self
                .crud_store
                .app_has_active_agents(workspace, &parent.id)
                .await
                .context("plugins.inventory_failed")?
            {
                item.diagnostics.push(PluginDiagnostic {
                    code: "app_in_use".into(),
                    path: String::new(),
                    message: "Agent work is still running".into(),
                });
            }
        }
        // Derive the origin from this same revision. Upload IDs, registry
        // records and development paths stay inside the package service.
        let origin = if super::apps::dev::is_dev(&parent) {
            "development"
        } else if parent.app_registry_origin_json.is_some() {
            "registry"
        } else {
            "package"
        };
        Ok((item, origin))
    }

    pub(super) async fn plugin_admit(
        &self,
        context: &RequestContext,
        id: &RequestId,
        workspace: &str,
        management: bool,
    ) -> Result<(), JsonRpcErrorResponse> {
        // The same authorization registry and resource resolver used by native
        // RPCs check both domains. No plugin-specific role/permission engine.
        for method in if management {
            [methods::SKILLS_INSTALL, methods::MCP_INSTALL]
        } else {
            [methods::SKILLS_LIST, methods::MCP_LIST]
        } {
            let request = JsonRpcRequest {
                jsonrpc: "2.0".into(),
                id: id.clone(),
                method: method.into(),
                params: Some(json!({"workspace_id": workspace})),
            };
            self.authorize_normal_request(context, &request).await?;
        }
        Ok(())
    }

    pub(super) async fn plugins_request(&self, context: &RequestContext, request: JsonRpcRequest) {
        self.packages_request(context, request, PackageKind::Plugin)
            .await;
    }
    pub(super) async fn packages_request(
        &self,
        context: &RequestContext,
        request: JsonRpcRequest,
        kind: PackageKind,
    ) {
        let id = request.id.clone();
        let method = request.method.clone();
        let trace = (kind == PackageKind::App
            && matches!(
                method.as_str(),
                methods::PLUGINS_PREVIEW | methods::PLUGINS_INSTALL | methods::PLUGINS_SET_ENABLED
            ))
        .then(|| AppTrace::start("gateway.package_operation"));
        let operation = self.packages_request_result(context, request, kind);
        let result = match &trace {
            Some(trace) => trace.correlation().scope(operation).await,
            None => operation.await,
        }
        .and_then(|value| {
            if kind == PackageKind::App {
                super::apps::app_response(&method, value)
                    .map_err(|_| plugin_error(&id, "apps.response_failed"))
            } else {
                Ok(value)
            }
        });
        let response_trace = trace
            .as_ref()
            .map(|trace| trace.stage("gateway.package_response"));
        if let Some(trace) = trace {
            trace.result(&result);
        }
        match result {
            Ok(value) => {
                let response = JsonRpcResponse::from_result(id.clone(), &value);
                match response {
                    Ok(response) => {
                        let result = self.send_json(context.connection_id(), &response).await;
                        if let Some(trace) = response_trace {
                            trace.result(&result);
                        }
                    }
                    Err(_) => {
                        self.send_error(
                            context.connection_id(),
                            plugin_error(&id, "plugins.response_failed"),
                        )
                        .await
                    }
                }
            }
            Err(error) => self.send_error(context.connection_id(), error).await,
        }
    }
    async fn packages_request_result(
        &self,
        context: &RequestContext,
        request: JsonRpcRequest,
        kind: PackageKind,
    ) -> Result<serde_json::Value, JsonRpcErrorResponse> {
        let id = &request.id;
        let params = request.params.unwrap_or_else(|| json!({}));
        let invalid = || plugin_error(id, "plugins.invalid_request");
        let workspace = params
            .get("workspace_id")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(invalid)?;
        let management = matches!(
            request.method.as_str(),
            methods::PLUGINS_PREVIEW
                | methods::PLUGINS_INSTALL
                | methods::PLUGINS_SET_ENABLED
                | methods::PLUGINS_UPDATE
                | methods::PLUGINS_REMOVE
                | methods::PLUGINS_RETRY
                | methods::PLUGINS_CONTINUE
        );
        self.plugin_admit(context, id, workspace, management)
            .await?;
        let workspace = self
            .workspace_manager
            .validate_workspace_id(workspace)
            .await
            .map_err(|_| invalid())?;
        // Public Plugin facade cannot address an App, even though mechanics use
        // the common package parent internally. Kind is immutable across this read.
        if let Some(parent_id) = params
            .get("plugin_id")
            .and_then(serde_json::Value::as_str)
            .or_else(|| {
                params
                    .get("target")
                    .and_then(|v| v.get("plugin_id"))
                    .and_then(serde_json::Value::as_str)
            })
        {
            if self
                .crud_store
                .find_package_installation(parent_id)
                .await
                .map_err(|_| invalid())?
                .is_some_and(|parent| parent.kind != kind || parent.workspace_id != workspace)
            {
                return Err(invalid());
            }
        }
        match request.method.as_str() {
            methods::PLUGINS_LIST => {
                let _: PluginsListParams =
                    serde_json::from_value(params.clone()).map_err(|_| invalid())?;
                let parents = self
                    .crud_store
                    .list_package_installations(&workspace, kind)
                    .await
                    .map_err(|_| plugin_error(id, "plugins.inventory_failed"))?;
                self.package_list_for(context.principal(), parents)
                    .await
                    .map(|list| json!(list))
                    .map_err(|_| plugin_error(id, "plugins.inventory_failed"))
            }
            methods::PLUGINS_DETAILS => {
                // App-only options were typed by apps_request. Keep the public
                // Plugin decoder strict and normal status reads free of metrics.
                let mut params = params;
                let measure = kind == PackageKind::App
                    && params
                        .as_object_mut()
                        .and_then(|p| p.remove("include_resource_usage"))
                        .is_some_and(|v| v.as_bool() == Some(true));
                let params: PluginsDetailsParams =
                    serde_json::from_value(params).map_err(|_| invalid())?;
                self.package_details_for(
                    context.principal(),
                    &workspace,
                    kind,
                    &params.plugin_id,
                    measure,
                )
                .await
                .map(|(item, _)| json!(item))
                .map_err(|error| match error.to_string().as_str() {
                    "plugins.inventory_failed" => plugin_error(id, "plugins.inventory_failed"),
                    _ => invalid(),
                })
            }
            methods::PLUGINS_SET_ENABLED => {
                let params: PluginsSetEnabledParams =
                    serde_json::from_value(params).map_err(|_| invalid())?;
                self.set_plugin_enabled(context, id, params)
                    .await
                    .map(|item| json!(item))
            }
            methods::PLUGINS_UPDATE
            | methods::PLUGINS_REMOVE
            | methods::PLUGINS_RETRY
            | methods::PLUGINS_CONTINUE => {
                let params = match request.method.as_str() {
                    methods::PLUGINS_UPDATE => {
                        let p: PluginsUpdateParams =
                            serde_json::from_value(params).map_err(|_| invalid())?;
                        PluginsMutateParams {
                            workspace_id: p.workspace_id,
                            plugin_id: p.plugin_id,
                            expected_revision: p.expected_revision,
                            intent: PluginManagementIntent::Update {
                                upload_id: p.upload_id,
                                expected_fingerprint: p.expected_fingerprint,
                                confirm_changes: p.confirm_changes,
                            },
                        }
                    }
                    methods::PLUGINS_REMOVE => {
                        let p: PluginsRemoveParams =
                            serde_json::from_value(params).map_err(|_| invalid())?;
                        PluginsMutateParams {
                            workspace_id: p.workspace_id,
                            plugin_id: p.plugin_id,
                            expected_revision: p.expected_revision,
                            intent: PluginManagementIntent::Remove {
                                purge_data: p.purge_data,
                            },
                        }
                    }
                    methods::PLUGINS_RETRY => {
                        let p: PluginsRetryParams =
                            serde_json::from_value(params).map_err(|_| invalid())?;
                        PluginsMutateParams {
                            workspace_id: p.workspace_id,
                            plugin_id: p.plugin_id,
                            expected_revision: p.expected_revision,
                            intent: PluginManagementIntent::Retry {
                                components: p.components.unwrap_or_default(),
                                restore_removed: p.restore_removed,
                            },
                        }
                    }
                    _ => {
                        let p: PluginsContinueParams =
                            serde_json::from_value(params).map_err(|_| invalid())?;
                        PluginsMutateParams {
                            workspace_id: p.workspace_id,
                            plugin_id: p.plugin_id,
                            expected_revision: p.expected_revision,
                            intent: if p.cancel_update {
                                PluginManagementIntent::CancelUpdate
                            } else {
                                PluginManagementIntent::Continue
                            },
                        }
                    }
                };
                self.mutate_plugin(context, id, params)
                    .await
                    .map(|result| json!(result))
            }
            methods::PLUGINS_PREVIEW | methods::PLUGINS_INSTALL => {
                let (upload_id, expected) = if request.method == methods::PLUGINS_INSTALL {
                    let params: PluginsInstallParams =
                        serde_json::from_value(params).map_err(|_| invalid())?;
                    (params.upload_id, Some(params.expected_fingerprint))
                } else {
                    let params: PluginsSourceParams =
                        serde_json::from_value(params).map_err(|_| invalid())?;
                    if let Some(target) = params.target {
                        return self
                            .preview_plugin_update(
                                context,
                                id,
                                PluginsUpdatePreviewParams {
                                    workspace_id: params.workspace_id,
                                    upload_id: params.upload_id,
                                    plugin_id: target.plugin_id,
                                    expected_revision: target.expected_revision,
                                },
                            )
                            .await
                            .map(|preview| json!(preview));
                    }
                    (params.upload_id, None)
                };
                let owner = AuthenticatedTransferOwner::from_request_context(context);
                // Serialize Preview and Install for one authenticated App upload.
                // Each request still checks the durable finalized/consumed state.
                let mut preview_slot = if kind == PackageKind::App {
                    self.app_upload_preview_slot(&upload_id, &owner).await
                } else {
                    None
                };
                if expected.is_some()
                    && let Some(parent) = self
                        .crud_store
                        .find_plugin_by_upload(&upload_id)
                        .await
                        .map_err(|_| invalid())?
                {
                    if parent.kind != kind
                        || parent.workspace_id != workspace
                        || expected.as_deref() != Some(&parent.package_fingerprint)
                    {
                        return Err(invalid());
                    }
                    return Ok(json!(
                        self.plugin_item(context, &parent)
                            .await
                            .map_err(|_| invalid())?
                    ));
                }
                {
                    let _upload_guard = self.acquire_skill_upload_lock(&upload_id).await;
                    self.revalidate_package_upload(&owner, &workspace, &upload_id, id, kind)
                        .await?;
                    if expected.is_none()
                        && let Some(cached) = preview_slot.as_ref().and_then(|slot| slot.as_ref())
                    {
                        return Ok(json!(upload_preview_response(&cached.plan)));
                    }
                }
                let (source, snapshot, plan) =
                    if let Some(cached) = preview_slot.as_mut().and_then(|slot| slot.as_mut()) {
                        if expected.as_deref() != Some(cached.plan.tree_digest.as_str()) {
                            return Err(plugin_error(id, "plugins.fingerprint_changed"));
                        }
                        let PreparedAppUpload {
                            source,
                            snapshot,
                            plan,
                            ..
                        } = preview_slot
                            .as_mut()
                            .and_then(|slot| slot.take())
                            .expect("locked prepared preview");
                        (source, snapshot, plan)
                    } else {
                        self.prepare_uploaded_package(
                            &owner,
                            &workspace,
                            &upload_id,
                            id,
                            kind,
                            if expected.is_some() {
                                PackageUploadMode::Install
                            } else {
                                PackageUploadMode::Preview
                            },
                        )
                        .await?
                    };
                if let Some(expected) = expected {
                    if expected != plan.tree_digest {
                        return Err(plugin_error(id, "plugins.fingerprint_changed"));
                    }
                    let _upload_guard = self.acquire_skill_upload_lock(&upload_id).await;
                    let outcome = if let Some(parent) = self
                        .crud_store
                        .find_plugin_by_upload(&upload_id)
                        .await
                        .map_err(|_| invalid())?
                    {
                        if parent.kind != kind
                            || parent.workspace_id != workspace
                            || parent.package_fingerprint != expected
                        {
                            Err(invalid())
                        } else {
                            self.plugin_item(context, &parent)
                                .await
                                .map_err(|_| invalid())
                        }
                    } else {
                        let storage_root = self.package_storage_root(&workspace, kind);
                        self.install_plugin(
                            context,
                            id,
                            &workspace,
                            Some(&source),
                            None,
                            None,
                            None,
                            &storage_root,
                            snapshot,
                            plan,
                        )
                        .await
                    };
                    if self
                        .crud_store
                        .find_plugin_by_upload(&upload_id)
                        .await
                        .ok()
                        .flatten()
                        .is_some()
                    {
                        let payload = source.upload.clone();
                        let _ = super::package_delivery::prepare(move || {
                            super::package_delivery::upload::cleanup_consumed_payload(&payload)
                        })
                        .await; // Best-effort cleanup cannot replace the committed result.
                    }
                    drop(_upload_guard);
                    if kind == PackageKind::App
                        && outcome
                            .as_ref()
                            .is_err_and(|error| error.error.message == "apps.disk_capacity")
                    {
                        self.abort_invalid_materialized_upload(&owner, &source, id)
                            .await;
                    }
                    outcome.map(|item| json!(item))
                } else {
                    // Revalidate after preparation too: a concurrent abort/consume
                    // must not return a preview for a no-longer-owned transfer.
                    let _upload_guard = self.acquire_skill_upload_lock(&upload_id).await;
                    self.revalidate_package_upload(&owner, &workspace, &upload_id, id, kind)
                        .await?;
                    let response = json!(upload_preview_response(&plan));
                    if let Some(slot) = preview_slot.as_mut()
                        && let Ok(permit) =
                            self.app_upload_preview_slots.clone().try_acquire_owned()
                    {
                        **slot = Some(PreparedAppUpload {
                            source,
                            snapshot,
                            plan,
                            _slot: permit,
                        });
                    }
                    Ok(response)
                }
            }
            _ => Err(invalid()),
        }
    }

    pub(super) async fn install_registry_upload(
        &self,
        context: &RequestContext,
        id: &RequestId,
        workspace: &str,
        upload: &pioneer_crud::SkillUploadSessionRecord,
        slug: &str,
        release: &AppRegistryRelease,
        target: Option<AppPreviewTarget>,
        confirm_changes: bool,
        admission: Arc<AppInstallAdmission>,
    ) -> Result<PluginItem, JsonRpcErrorResponse> {
        if let Some(target) = target {
            return self
                .update_from_registry(
                    context,
                    id,
                    workspace,
                    &upload.upload_id,
                    slug,
                    release,
                    target,
                    confirm_changes,
                    admission,
                )
                .await;
        }
        let owner = AuthenticatedTransferOwner::from_request_context(context);
        let (source, snapshot, plan) = self
            .prepare_uploaded_package(
                &owner,
                workspace,
                &upload.upload_id,
                id,
                PackageKind::App,
                PackageUploadMode::RegistryInstall,
            )
            .await?;
        validate_registry_package(id, slug, release, &source, &plan)?;
        let _upload_lock = self.acquire_skill_upload_lock(&upload.upload_id).await;
        let root = self.package_storage_root(workspace, PackageKind::App);
        let result = self
            .install_plugin(
                context,
                id,
                workspace,
                Some(&source),
                None,
                Some(&release.identity),
                Some(admission),
                &root,
                snapshot,
                plan,
            )
            .await;
        if self
            .crud_store
            .find_plugin_by_upload(&upload.upload_id)
            .await
            .ok()
            .flatten()
            .is_some()
        {
            let _ = self.cleanup_upload_artifacts(upload).await;
        }
        result
    }

    async fn prepare_uploaded_package(
        &self,
        owner: &AuthenticatedTransferOwner,
        workspace: &str,
        upload_id: &str,
        id: &RequestId,
        kind: PackageKind,
        mode: PackageUploadMode,
    ) -> Result<(MaterializedSkillSource, Snapshot, PackagePlan), JsonRpcErrorResponse> {
        let install = !matches!(mode, PackageUploadMode::Preview);
        let registry = matches!(mode, PackageUploadMode::RegistryInstall);
        let runtime = self.package_delivery_context();
        let storage_root = self.package_storage_root(workspace, kind);
        // Generated App IDs are 21 bytes. Reserve the same path prefix as
        // the eventual package even before a fresh installation has its ID.
        let publication = if kind == PackageKind::App {
            storage_root.join("0".repeat(21)).join("package")
        } else {
            storage_root
        };
        let trace = (kind == PackageKind::App).then(|| {
            AppTrace::start(if install {
                "install.archive_extract"
            } else {
                "preview.archive_extract"
            })
        });
        let materialize = self.materialize_uploaded_archive_source(
            owner,
            workspace,
            upload_id,
            &runtime,
            id,
            kind.as_str(),
            Some(&publication),
        );
        let source = match &trace {
            Some(trace) => trace.correlation().scope(materialize).await,
            None => materialize.await,
        };
        if let Some(trace) = trace {
            trace.result(&source);
        }
        let source = source.map_err(|error| match error.error.message.as_str() {
            "package_delivery.busy" => plugin_error(id, "plugins.busy"),
            "apps.disk_capacity"
            | "apps.disk_capacity_unavailable"
            | "apps.storage_recovering"
            | "apps.install_busy"
            | "apps.package_root_too_long" => error,
            _ => plugin_error(id, "plugins.upload_unavailable_or_invalid_archive"),
        })?;
        let (validation, phase) = if install {
            ("install.package_validate", "install.verification_work")
        } else {
            ("preview.package_validate", "preview.verification_work")
        };
        let loaded = if kind == PackageKind::App {
            let trace = AppTrace::start(validation);
            let loaded = trace
                .correlation()
                .scope(load_uploaded_plugin(kind, phase, source, registry))
                .await;
            trace.result(&loaded);
            loaded
        } else {
            load_uploaded_plugin(kind, phase, source, registry).await
        };
        loaded.map_err(|error| package_parse_error(id, error))
    }

    pub(in crate::message) async fn install_plugin(
        &self,
        context: &RequestContext,
        request_id: &RequestId,
        workspace: &str,
        uploaded: Option<&MaterializedSkillSource>,
        dev: Option<super::apps::dev::DevInstall>,
        registry_origin: Option<&AppRegistryIdentity>,
        app_install: Option<Arc<AppInstallAdmission>>,
        runtime_root: &Path,
        snapshot: Snapshot,
        plan: PackagePlan,
    ) -> Result<PluginItem, JsonRpcErrorResponse> {
        self.install_package_for(
            Some(context),
            None,
            context.principal(),
            request_id,
            workspace,
            uploaded,
            dev,
            registry_origin,
            app_install,
            runtime_root,
            snapshot,
            plan,
        )
        .await
    }
    async fn install_package_for(
        &self,
        context: Option<&RequestContext>,
        agent: Option<&super::apps::tools::AppsHandler>,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        request_id: &RequestId,
        workspace: &str,
        uploaded: Option<&MaterializedSkillSource>,
        dev: Option<super::apps::dev::DevInstall>,
        registry_origin: Option<&AppRegistryIdentity>,
        mut app_install: Option<Arc<AppInstallAdmission>>,
        runtime_root: &Path,
        snapshot: Snapshot,
        plan: PackagePlan,
    ) -> Result<PluginItem, JsonRpcErrorResponse> {
        let (upload, source_cleanup, staged_source) = match uploaded {
            Some(source) => (
                Some(&source.upload),
                Some(source.cleanup.clone()),
                source.indexed_archive.then(|| source.source_dir.clone()),
            ),
            None => (None, None, None),
        };
        let error = || plugin_error(request_id, "plugins.install_failed");
        let plugin_id = pioneer_protocol::generate_id(21);
        let root = runtime_root.join(&plugin_id);
        let package = root.join("package");
        let data = root.join("data");
        let new_root = root.clone();
        let dev_agent = dev.as_ref().and_then(|source| source.agent.clone());
        let source_id = match (upload, dev.as_ref()) {
            (Some(upload), None) => upload.upload_id.clone(),
            (None, Some(source)) if plan.kind == PackageKind::App => source.identity(workspace),
            _ => return Err(plugin_error(request_id, "plugins.invalid_prepared_source")),
        };
        if plan.kind == PackageKind::App && app_install.is_none() {
            // An untrusted upload has no App identity until its manifest is
            // validated. Preparation uses an isolated, disk-budgeted scratch tree.
            let key = if dev.is_some() {
                &source_id
            } else {
                &plan.presentation.name
            };
            app_install = Some(
                self.try_app_install(workspace, key)
                    .await
                    .map_err(|error| plugin_error(request_id, AppStorage::error_code(&error)))?,
            );
        }
        let adopt = plan.kind == PackageKind::App
            && staged_source.is_some()
            && plan.app.as_ref().is_some_and(|app| {
                app.manifest.runtime().is_some_and(|runtime| {
                    runtime.environment == pioneer_apps::runtime::Environment::Node
                        && runtime.artifacts.is_empty()
                })
            })
            // A native MCP process can run as the Gateway's host user. Only
            // reuse the release identity when its MCP entry points stay in the VM.
            && plan.components.iter().all(|component| match component {
                ComponentPlan::Mcp { server, .. } => {
                    server.config()["type"].as_str() == Some("pioneer")
                }
                ComponentPlan::Skill { .. } => true,
            });
        let stage_admission = app_install.clone();
        let publication =
            (plan.kind == PackageKind::App).then(|| AppTrace::start("install.package_publish"));
        let publish_parent = publication.as_ref().map(AppTrace::correlation);
        let (mut staging, plan, pending) = super::package_delivery::prepare_cancellable(
            move |cancellation| -> anyhow::Result<_> {
                let _app_install = stage_admission;
                let _source_cleanup = source_cleanup;
                let mut staging = super::package_delivery::TemporaryDirectory::new()?;
                std::fs::create_dir_all(new_root.parent().context("plugins.root_invalid")?)?;
                let mut dir = std::fs::DirBuilder::new();
                #[cfg(unix)]
                if adopt {
                    use std::os::unix::fs::DirBuilderExt;
                    dir.mode(0o700);
                }
                dir.create(&new_root)?;
                if plan.kind == PackageKind::App {
                    staging.own_app_install(new_root.clone());
                    // Startup can distinguish an unpublished attempt from
                    // unrelated or pre-existing directories in managed storage.
                    std::fs::File::create_new(new_root.join(APP_INSTALL_MARKER))?;
                } else {
                    staging.remove_on_drop(new_root.clone());
                }
                let package = new_root.join("package");
                let publish = || {
                    super::package_delivery::check_preparation(cancellation)?;
                    if let Some(source) = staged_source.as_deref().filter(|_| adopt) {
                        match std::fs::rename(source, &package) {
                            Ok(()) => return Ok(()),
                            Err(error) if error.kind() == std::io::ErrorKind::CrossesDevices => {}
                            Err(error) => return Err(error.into()),
                        }
                    }
                    publish_package_cancellable(&snapshot, &package, cancellation)
                };
                if let Some(parent) = publish_parent {
                    parent.run(|| profile("install.publication_work", publish))?;
                } else {
                    publish()?;
                }
                if adopt {
                    super::apps::release::PublishedRelease::write(
                        &package,
                        &plan.tree_digest,
                        &plan.presentation.metadata,
                    )?;
                }
                let data = new_root.join("data");
                std::fs::create_dir(&data)?;
                if let Some(dev) = &dev {
                    // Local Add requires credentials in its response. Stage
                    // them before a durable parent or any native child exists.
                    dev.prepare(&new_root, &data)?;
                }
                let pending = PendingInstall {
                    children: plan
                        .components
                        .iter()
                        .map(|c| {
                            let item = component_preview(c);
                            ReservedChild {
                                kind: item.kind,
                                key: item.member_key,
                                id: pioneer_protocol::generate_id(21),
                            }
                        })
                        .collect(),
                    target_fingerprint: plan.tree_digest.clone(),
                };
                Ok((staging, plan, pending))
            },
        )
        .await
        .map_err(|error| {
            plugin_error(
                request_id,
                AppStorage::disk_error(&error).unwrap_or("plugins.install_failed"),
            )
        })?;
        if let Some(mut trace) = publication {
            trace.finish(AppTraceOutcome::Confirmed);
        }
        let pending_json = serde_json::to_string(&pending).map_err(|_| error())?;
        if pending_json.len() > 65536 {
            return Err(error());
        }
        let now = chrono::Utc::now().fixed_offset();
        let _parent_guard = self
            .plugin_mutation_lock(&plugin_id)
            .await
            .try_lock_owned()
            .map_err(|_| error())?;
        let parent = pioneer_crud::PackageRecord {
            kind: plan.kind,
            app_registry_origin_json: registry_origin
                .map(serde_json::to_string)
                .transpose()
                .map_err(|_| error())?,
            app_manifest_json: plan
                .app
                .as_ref()
                .map(|app| app.manifest.document().to_string()),
            app_localizations_json: plan
                .app
                .as_ref()
                .map(|app| serde_json::to_string(&app.localizations))
                .transpose()
                .map_err(|_| error())?,
            operation_error_json: None,
            id: plugin_id.clone(),
            workspace_id: workspace.into(),
            name: plan.presentation.name.clone(),
            version: plan.presentation.version.clone(),
            source_upload_id: source_id.clone(),
            package_path: package.to_string_lossy().into(),
            data_path: data.to_string_lossy().into(),
            package_fingerprint: plan.tree_digest.clone(),
            enabled: true,
            allow_implicit_invocation: false,
            state: "installing".into(),
            revision: 1,
            display_name: plan.presentation.metadata.display_name.clone(),
            short_description: plan.presentation.metadata.short_description.clone(),
            description: plan.presentation.metadata.description.clone(),
            long_description: plan.presentation.metadata.long_description.clone(),
            developer_name: plan.presentation.metadata.developer_name.clone(),
            author_name: plan.presentation.metadata.author.name.clone(),
            author_email: plan.presentation.metadata.author.email.clone(),
            author_url: plan.presentation.metadata.author.url.clone(),
            homepage: plan.presentation.metadata.homepage.clone(),
            repository: plan.presentation.metadata.repository.clone(),
            documentation_url: plan.presentation.metadata.documentation_url.clone(),
            support_url: plan.presentation.metadata.support_url.clone(),
            privacy_policy_url: plan.presentation.metadata.privacy_policy_url.clone(),
            terms_of_service_url: plan.presentation.metadata.terms_of_service_url.clone(),
            license: plan.presentation.metadata.license.clone(),
            category: plan.presentation.metadata.category.clone(),
            brand_color: plan.presentation.metadata.brand_color.clone(),
            logo_path: plan
                .presentation
                .metadata
                .logo
                .as_ref()
                .map(|icon| icon.path.clone()),
            logo_revision: plan
                .presentation
                .metadata
                .logo
                .as_ref()
                .map(|icon| icon.revision.clone()),
            composer_icon_path: plan
                .presentation
                .metadata
                .composer_icon
                .as_ref()
                .map(|icon| icon.path.clone()),
            composer_icon_revision: plan
                .presentation
                .metadata
                .composer_icon
                .as_ref()
                .map(|icon| icon.revision.clone()),
            pending_json: Some(pending_json),
            last_error: None,
            created_at: now,
            updated_at: now,
        };
        if let Some(agent) = dev_agent {
            agent
                .admit_dev("apps_dev_add", workspace, principal)
                .await
                .map_err(|_| plugin_error(request_id, "apps.unavailable"))?;
        }
        // Authentication ownership (not just connection ID) is rechecked through
        // the existing upload contract immediately before the atomic DB reserve.
        if let Some(agent) = agent {
            agent
                .admit_install(workspace, principal)
                .await
                .map_err(|_| plugin_error(request_id, "apps.unavailable"))?;
            if !matches!(upload.map(|u|&u.owner),Some(pioneer_crud::PackageUploadOwner::Agent{principal_id,..}) if principal_id==principal.principal_id.as_str())
                || plan.kind != PackageKind::App
            {
                return Err(error());
            }
        } else if upload.is_some() {
            let context = context.ok_or_else(error)?;
            let owner = AuthenticatedTransferOwner::from_request_context(context);
            self.revalidate_package_upload(&owner, workspace, &source_id, request_id, plan.kind)
                .await?;
        }
        // From dispatch onward cancellation/returned Err cannot establish rollback.
        staging.preserve();
        let reserve_trace =
            (plan.kind == PackageKind::App).then(|| AppTrace::start("install.reserve"));
        let reserve = if let (Some(_), Some(upload)) = (agent, upload) {
            self.crud_store
                .reserve_agent_app(&parent, &upload.owner, super::now_timestamp_secs(), None)
                .await
        } else if upload.is_some() {
            let context = context.ok_or_else(error)?;
            self.crud_store
                .reserve_package_installation_with_metadata(
                    &parent,
                    context.connection_id(),
                    now.timestamp(),
                    (plan.kind == PackageKind::Plugin).then_some(&plan.presentation.metadata),
                )
                .await
        } else {
            self.crud_store.insert_package_installation(&parent).await
        };
        if let Some(trace) = reserve_trace {
            trace.result(&reserve);
        }
        if let Err(reserve_error) = reserve {
            // The generated ID is the only parent that can own this root.
            // Failed or timed out settlement leaves the staging marker intact.
            if matches!(
                self.package_after_writer_settles(&parent.id).await,
                Ok(None)
            ) {
                if plan.kind == PackageKind::App {
                    staging.own_app_install(root.clone());
                } else {
                    staging.remove_on_drop(root.clone());
                }
            }
            return Err(if reserve_error.to_string() == "apps.slug_conflict" {
                plugin_error(request_id, "apps.slug_conflict")
            } else {
                error()
            });
        }
        // The durable parent now owns package/data. Release the unused cleanup
        // reservation before native member staging needs its own scratch owner.
        drop(staging);
        let parent_guard = PluginMutationGuard {
            parent: parent.clone(),
            limits: self
                .package_delivery_context()
                .limits_for_package(parent.kind),
            _lock: Arc::new(_parent_guard),
        };
        if plan.kind == PackageKind::App {
            let _ = parent_guard
                .fs(|parent| {
                    let package = Path::new(&parent.package_path);
                    let root = package.parent().context("apps.invalid_path")?;
                    std::fs::remove_file(root.join(APP_INSTALL_MARKER))?;
                    Ok(())
                })
                .await;
        }
        if plan.kind == PackageKind::App
            && let Some(upload) = upload
        {
            let payload = upload.clone();
            let _ = parent_guard
                .fs(move |_| super::package_delivery::upload::cleanup_consumed_payload(&payload))
                .await;
        }
        self.skill_upload_owners.lock().await.remove(&source_id);

        Box::pin(self.complete_fresh_install(
            context,
            principal,
            request_id,
            parent_guard,
            app_install,
            plan,
            pending,
            false,
        ))
        .await
    }

    /// Re-enter only the original pending first installation. Updates, removals
    /// and later technical revisions belong to their own lifecycle operations.
    pub(in crate::message) async fn resume_agent_install(
        &self,
        agent: &super::apps::tools::AppsHandler,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        workspace: &str,
        id: &str,
        package_id: &str,
        fingerprint: &str,
    ) -> anyhow::Result<()> {
        let mut guard = self.acquire_plugin_mutation(workspace, id, 1).await?;
        let parent = &guard.parent;
        anyhow::ensure!(
            parent.kind == PackageKind::App
                && parent.source_upload_id == package_id
                && parent.package_fingerprint == fingerprint,
            "plugins.stale"
        );
        if parent.execution_committed() {
            return Ok(());
        }
        anyhow::ensure!(
            matches!(
                parent.state.as_str(),
                "installing" | "installed" | "interrupted"
            ),
            "plugins.stale"
        );
        let raw = parent.pending_json.as_deref().context("plugins.stale")?;
        let pending: PendingInstall = serde_json::from_str(raw)?;
        anyhow::ensure!(pending.target_fingerprint == fingerprint, "plugins.stale");
        let admission = self
            .try_app_install(workspace, app_install_key(parent))
            .await?;
        let limits = guard.limits;
        let plan = guard
            .fs_prepare(move |parent, cancel| {
                lifecycle::verified_package(parent, cancel, limits).map(|(_, plan)| plan)
            })
            .await?;
        anyhow::ensure!(
            pending.children.len() == plan.components.len()
                && pending
                    .children
                    .iter()
                    .zip(&plan.components)
                    .all(|(child, component)| {
                        let key = component_preview(component);
                        child.kind == key.kind && child.key == key.member_key
                    }),
            "plugins.package_changed"
        );
        agent.admit_install(workspace, principal).await?;
        // A cancellation can occur after the reload checkpoint but before
        // activation. Return to the ordinary interrupted state before continuing.
        if guard.parent.state == "installed" {
            self.crud_store
                .finish_plugin_mutation(id, 1, "interrupted", Some("plugins.interrupted".into()))
                .await?;
            guard.parent = self
                .crud_store
                .find_package_installation(id)
                .await?
                .context("plugins.not_found")?;
        }
        let request =
            RequestId::new(pioneer_protocol::generate_id(21)).expect("generated request identity");
        Box::pin(self.complete_fresh_install(
            None,
            principal,
            &request,
            guard,
            Some(admission),
            plan,
            pending,
            true,
        ))
        .await
        .map_err(|e| anyhow::anyhow!("{}", e.error.message))?;
        Ok(())
    }

    async fn complete_fresh_install(
        &self,
        context: Option<&RequestContext>,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        request_id: &RequestId,
        mut parent_guard: PluginMutationGuard,
        app_install: Option<Arc<AppInstallAdmission>>,
        plan: PackagePlan,
        pending: PendingInstall,
        resuming: bool,
    ) -> Result<PluginItem, JsonRpcErrorResponse> {
        let error = || plugin_error(request_id, "plugins.install_failed");
        let parent = parent_guard.parent.clone();
        let workspace = parent.workspace_id.as_str();
        let plugin_id = parent.id.clone();
        let package = Path::new(&parent.package_path);
        let data = Path::new(&parent.data_path);
        let completed = if resuming {
            self.crud_store
                .list_plugin_components(&plugin_id)
                .await
                .map_err(|_| error())?
        } else {
            Vec::new()
        };
        // A failed component can have a link without a native row. Every
        // existing native row must still match the journal's reserved ID.
        for link in &completed {
            let Some(child) = pending
                .children
                .iter()
                .find(|child| child.kind == link.kind && child.key == link.member_key)
            else {
                return Err(plugin_error(request_id, "plugins.stale"));
            };
            let native = match link.kind.as_str() {
                "skill" if link.mcp_installation_id.is_none() => link.skill_id.as_deref(),
                "mcp" if link.skill_id.is_none() => link.mcp_installation_id.as_deref(),
                _ => return Err(plugin_error(request_id, "plugins.stale")),
            };
            if native != Some(child.id.as_str()) && !(native.is_none() && link.status == "failed") {
                return Err(plugin_error(request_id, "plugins.stale"));
            }
        }
        if let Err(failure) = self
            .prepare_fresh_app_storage(&parent, &pending.children)
            .await
        {
            if let Some(code) = super::apps::storage::AppStorage::disk_error(&failure) {
                self.purge_failed_app_install(context, request_id, parent_guard)
                    .await;
                return Err(plugin_error(request_id, code));
            }
            return Err(error());
        }

        let mut components =
            (plan.kind == PackageKind::App).then(|| AppTrace::start("install.components"));
        if let Some(trace) = &components {
            trace.count("app.components", plan.components.len() as u32);
        }
        for (component, reserved) in plan.components.iter().zip(&pending.children) {
            // Each native installation and its ownership link commit together.
            // Preserve both successful and already recorded partial outcomes.
            if completed
                .iter()
                .any(|link| link.kind == reserved.kind && link.member_key == reserved.key)
            {
                continue;
            }
            let member = components.as_ref().map(|trace| {
                trace.stage(match component {
                    ComponentPlan::Skill { .. } => "install.component.skill",
                    ComponentPlan::Mcp { .. } => "install.component.mcp",
                })
            });
            let mut ownership = PluginOwnershipWrite {
                kind: parent.kind,
                plugin_id: plugin_id.clone(),
                expected_revision: 1,
                member_key: reserved.key.clone(),
                member_path: None,
                package_fingerprint: plan.tree_digest.clone(),
                child_id: reserved.id.clone(),
            };
            let result = match component {
                ComponentPlan::Skill {
                    member_path,
                    tree_digest,
                    ..
                } => {
                    ownership.member_path = Some(member_path.clone());
                    ownership.package_fingerprint = tree_digest.clone();
                    self.install_skill_source(
                        context,
                        request_id.clone(),
                        workspace.into(),
                        "user".into(),
                        skills::SkillInstallSource::PackageMember(
                            ownership.clone(),
                            parent_guard._lock.clone(),
                            app_install.clone(),
                        ),
                    )
                    .await
                    .map(|_| ())
                }
                ComponentPlan::Mcp { server, .. } => {
                    match mcp::package::package_install_plan_mode(
                        server,
                        &package,
                        &data,
                        workspace,
                        &ownership,
                        super::apps::dev::is_dev(&parent),
                    ) {
                        Ok(native) => self
                            .install_package_mcp_plan(
                                context,
                                request_id.clone(),
                                workspace,
                                native,
                                &ownership,
                                None,
                                true,
                                mcp::PackageMcpOAuth::Immediate,
                                None,
                            )
                            .await
                            .and_then(|response| {
                                if response.servers.iter().all(|s| {
                                    matches!(
                                        s.status,
                                        McpInstallResultStatus::Installed
                                            | McpInstallResultStatus::Updated
                                    )
                                }) && response.servers.len() == 1
                                {
                                    Ok(())
                                } else {
                                    Err(error())
                                }
                            }),
                        Err(_) => Err(error()),
                    }
                }
            };
            if let Some(trace) = member {
                trace.result(&result);
            }
            if let Err(error) = &result
                && let Some(code) =
                    super::apps::storage::AppStorage::capacity_error(&error.error.message)
            {
                // The new parent has never been active. Reuse durable removal
                // to clean its native children and files, preserving this error.
                self.purge_failed_app_install(context, request_id, parent_guard)
                    .await;
                return Err(plugin_error(request_id, code));
            }
            if result.is_err() {
                // An operation can fail after its native commit (for example a
                // reload error). Retain that real link and mark the component failed.
                self.crud_store
                    .record_plugin_component_failure(
                        &ownership,
                        &reserved.kind,
                        "component_install_failed",
                    )
                    .await
                    .map_err(|_| error())?;
            }
        }
        if let Some(trace) = &mut components {
            trace.finish(AppTraceOutcome::Returned);
        }
        let diagnostics = serde_json::to_string(&public_diagnostics(&plan)).map_err(|_| error())?;
        let mut reload_trace =
            (plan.kind == PackageKind::App).then(|| AppTrace::start("install.mcp_reload"));
        self.crud_store
            .prepare_plugin_reload(&plugin_id, 1)
            .await
            .map_err(|_| error())?;
        if let Err(reload_error) = self
            .mcp_service
            .reload_after_plugin_change(&parent_guard)
            .await
        {
            if let Some(trace) = reload_trace.as_mut() {
                trace.finish(AppTraceOutcome::Failed);
            }
            if plan.kind == PackageKind::App
                && let Some(code) = AppStorage::disk_error(&reload_error)
            {
                self.purge_failed_app_install(context, request_id, parent_guard)
                    .await;
                return Err(plugin_error(request_id, code));
            }
            self.crud_store
                .finish_plugin_mutation(
                    &plugin_id,
                    1,
                    "interrupted",
                    Some("plugins.reload_unconfirmed".into()),
                )
                .await
                .map_err(|_| error())?;
        } else {
            if let Some(trace) = reload_trace.as_mut() {
                trace.finish(AppTraceOutcome::Confirmed);
            }
            let commit = (plan.kind == PackageKind::App).then(|| AppTrace::start("install.commit"));
            if plan.kind == PackageKind::App
                && plan
                    .app
                    .as_ref()
                    .is_some_and(|app| app.manifest.runtime().is_some())
            {
                self.app_storage.trace_startup(&plugin_id, 1);
            }
            let result = self
                .crud_store
                .finish_plugin_mutation(&plugin_id, 1, "installed", Some(diagnostics))
                .await;
            if let Some(trace) = commit {
                trace.result(&result);
            }
            result.map_err(|_| error())?;
        }
        let parent = self
            .crud_store
            .find_package_installation(&plugin_id)
            .await
            .map_err(|_| error())?
            .ok_or_else(error)?;
        let notification = PluginsChangedNotification {
            workspace_id: workspace.into(),
            plugin_id,
            revision: 1,
        };
        if parent.kind == PackageKind::App {
            self.send_plugin_changed_notification(&notification, parent.kind)
                .await;
            parent_guard.parent = parent.clone();
            self.start_committed_app(&parent_guard).await;
            let catalog = AppTrace::start("install.response_catalog");
            let item = catalog
                .correlation()
                .scope(self.plugin_item_with_inventory(
                    Some(principal),
                    &parent,
                    &mut PluginNativeInventory::default(),
                ))
                .await;
            catalog.result(&item);
            item.map_err(|_| error())
        } else {
            let item = self
                .plugin_item_with_inventory(
                    Some(principal),
                    &parent,
                    &mut PluginNativeInventory::default(),
                )
                .await
                .map_err(|_| error())?;
            self.send_plugin_changed_notification(&notification, parent.kind)
                .await;
            Ok(item)
        }
    }

    pub(super) async fn plugin_item(
        &self,
        context: &RequestContext,
        parent: &pioneer_crud::PackageRecord,
    ) -> anyhow::Result<PluginItem> {
        self.plugin_item_with_inventory(
            Some(context.principal()),
            parent,
            &mut PluginNativeInventory::default(),
        )
        .await
    }

    pub(super) async fn resource_packages(
        &self,
        workspace: &str,
        kind: PackageKind,
        options: Option<&AgentToolOptionsProjection>,
    ) -> anyhow::Result<Vec<pioneer_protocol::linked_tasks::ResourceRow>> {
        let mut inventory = PluginNativeInventory::default();
        let mut rows = Vec::new();
        for parent in self
            .crud_store
            .list_package_installations(workspace, kind)
            .await?
        {
            if !parent.enabled || !parent.execution_committed() || super::apps::dev::is_dev(&parent)
            {
                continue;
            }
            let mut item = self
                .plugin_item_with_inventory(None, &parent, &mut inventory)
                .await?;
            // Local delegation is bounded by the caller's existing launch options.
            // Match native component identities before stripping them from the reply.
            if let Some(options) = options
                && !item
                    .components
                    .iter()
                    .all(|child| match child.kind.as_str() {
                        "skill" => child
                            .skill_id
                            .as_ref()
                            .is_some_and(|id| options.allowed_skill_ids.contains(id)),
                        "mcp" => child
                            .mcp_installation_id
                            .as_ref()
                            .and_then(|id| inventory.mcp.as_ref()?.get(id))
                            .is_some_and(|(_, _, key)| {
                                options.allowed_mcp_server_ids.contains(key)
                            }),
                        _ => true,
                    })
            {
                continue;
            }
            item.diagnostics.clear();
            item.auto_unload = None;
            item.runtime_status = None;
            item.resource_usage = None;
            for component in &mut item.components {
                component.diagnostic = None;
                component.skill_id = None;
                component.mcp_installation_id = None;
                component.member_key.clear();
                component.runtime_status = None;
            }
            let meta = item.metadata;
            let app = meta.app.map(|mut a| {
                a.icon = None;
                a.composer_icon = None;
                a.developer_logo = None;
                a.developer_url = None;
                a
            });
            item.metadata = PluginMetadata {
                display_name: meta.display_name,
                description: meta.description,
                short_description: meta.short_description,
                app,
                ..Default::default()
            };
            rows.push(pioneer_protocol::linked_tasks::ResourceRow::Package(
                Box::new(item),
            ));
        }
        Ok(rows)
    }
    async fn plugin_item_with_inventory(
        &self,
        principal: Option<&crate::auth::AuthenticatedSessionPrincipal>,
        parent: &pioneer_crud::PackageRecord,
        inventory: &mut PluginNativeInventory,
    ) -> anyhow::Result<PluginItem> {
        let links = match inventory.links.as_mut() {
            Some(links) => links.remove(&parent.id).unwrap_or_default(),
            None => self.crud_store.list_plugin_components(&parent.id).await?,
        };
        let member = principal.is_none_or(|principal| {
            crate::authorization::AuthorizationService::new()
                .role_disclosure_policy(principal.kind, principal.role_key.as_ref())
                != Some(crate::authorization::RoleDisclosurePolicy::Administrative)
        });
        if inventory.skills.is_none() && links.iter().any(|l| l.kind == "skill") {
            let mut skills = std::collections::HashMap::new();
            let runtime = self.skills_runtime_context(&parent.workspace_id)?;
            let catalog = self
                .load_skills_catalog(&parent.workspace_id, &runtime)
                .await?;
            let policies = self
                .crud_store
                .list_workspace_skill_policies(&parent.workspace_id)
                .await?;
            let policies = self.build_policy_set(&catalog.skills, &policies, &runtime);
            let installations = self.crud_store.list_skill_installations().await?;
            let refs = catalog
                .skills
                .iter()
                .map(|s| pioneer_skills::SkillExplicitRef {
                    skill_id: s.identity.skill_id.clone(),
                    label: None,
                })
                .collect::<Vec<_>>();
            let resolution = pioneer_skills::resolve_skills(pioneer_skills::SkillResolutionInput {
                explicit_refs: &refs,
                touched_paths: &[],
                catalog: &catalog,
                policy_set: &policies,
                validation_policy: runtime.validation_policy,
                dependency_input: &pioneer_skills::DependencyCheckInput::baseline(),
            });
            for skill in &catalog.skills {
                let policy = pioneer_skills::effective_policy_for_skill(skill, &policies);
                let installed = installations.iter().any(|i| {
                    i.scope_key == parent.workspace_id && i.skill_id == skill.identity.skill_id
                });
                let visible = principal.map_or_else(
                    || {
                        super::skills::member_skill_is_operationally_visible(
                            skill, &policy, installed,
                        )
                    },
                    |principal| {
                        super::skills::skill_is_disclosed(principal, skill, &policy, installed)
                    },
                );
                let status = if !skill.is_available() {
                    "unavailable"
                } else if !policy.enabled {
                    "disabled"
                } else if resolution
                    .active
                    .iter()
                    .any(|a| a.skill_id == skill.identity.skill_id)
                {
                    "active"
                } else {
                    "blocked"
                };
                skills.insert(
                    skill.identity.skill_id.to_string(),
                    (visible, status.to_owned()),
                );
            }
            inventory.skills = Some(skills);
        }
        let empty_skills = std::collections::HashMap::new();
        let skills = inventory.skills.as_ref().unwrap_or(&empty_skills);
        if inventory.mcp.is_none() {
            let mcp = self
                .crud_store
                .list_mcp_server_installations("workspace", &parent.workspace_id)
                .await?;
            let runtime = self
                .mcp_service
                .runtime_snapshot("workspace", &parent.workspace_id)
                .await;
            let projection = mcp
                .into_iter()
                .filter_map(|row| {
                    let id = row.id.as_ref()?;
                    let visible = principal.map_or(row.enabled, |principal| {
                        super::mcp::mcp_installation_is_disclosed(principal, id, row.enabled)
                    });
                    let status = if !row.enabled {
                        Some("disabled".into())
                    } else {
                        runtime
                            .get(id)
                            .map(|state| format!("{:?}", state.state).to_ascii_lowercase())
                    };
                    let capability = mcp_server_capability_key(McpScopeKind::Workspace, &row.name);
                    Some((id.clone(), (visible, status, capability)))
                })
                .collect();
            inventory.mcp = Some(projection);
        }
        let mcp = inventory.mcp.as_ref().expect("native inventory prepared");
        let mut components = Vec::with_capacity(links.len());
        let mut hidden = false;
        for link in links {
            if link.diagnostic.as_deref() == Some(lifecycle::REGISTRY_RETIRED_COMPONENT) {
                continue;
            }
            let visible = match link.kind.as_str() {
                "skill" => link
                    .skill_id
                    .as_ref()
                    .and_then(|id| skills.get(id))
                    .map(|s| s.0)
                    .unwrap_or(!member),
                "mcp" => link
                    .mcp_installation_id
                    .as_ref()
                    .and_then(|id| mcp.get(id))
                    .map(|row| row.0)
                    .unwrap_or(!member),
                _ => !member,
            };
            if !visible {
                hidden = true;
                continue;
            }
            let runtime_status = if let Some(id) = &link.mcp_installation_id {
                mcp.get(id).and_then(|row| row.1.clone())
            } else {
                link.skill_id
                    .as_ref()
                    .and_then(|id| skills.get(id))
                    .map(|s| s.1.clone())
            };
            components.push(PluginComponentItem {
                kind: link.kind,
                member_key: link.member_key,
                status: link.status,
                diagnostic: if member { None } else { link.diagnostic },
                skill_id: link.skill_id.map(SkillId::new).transpose()?,
                mcp_installation_id: link.mcp_installation_id,
                runtime_status,
            });
        }
        let storage_error = if parent.kind == PackageKind::App && parent.state == "interrupted" {
            parent
                .last_error
                .as_deref()
                .and_then(AppStorage::capacity_error)
        } else {
            None
        };
        let mut diagnostics: Vec<PluginDiagnostic> = parent
            .last_error
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_else(|| {
                if let Some(code) = storage_error {
                    let message = match code {
                        "apps.disk_capacity" => {
                            "Insufficient disk space to continue the App operation"
                        }
                        "apps.storage_recovering" => "App storage recovery is still in progress",
                        _ => "App disk capacity could not be determined",
                    };
                    vec![PluginDiagnostic {
                        code: code.into(),
                        path: String::new(),
                        message: message.into(),
                    }]
                } else if parent.state == "interrupted" {
                    vec![PluginDiagnostic {
                        code: match parent.last_error.as_deref() {
                            Some("plugins.reapply_native_change") => "reapply_native_change",
                            Some(
                                "plugins.fresh_package_required"
                                | "plugins.package_unavailable"
                                | "plugins.package_changed"
                                | "plugins.package_rejected"
                                | "plugins.package_repair_required",
                            ) => "fresh_package_required",
                            _ => "operation_interrupted",
                        }
                        .into(),
                        path: String::new(),
                        message: "Operation was interrupted; continue or remove the plugin".into(),
                    }]
                } else {
                    Vec::new()
                }
            });
        if !member && parent.kind == PackageKind::App {
            lifecycle::recovery::add_recovery_diagnostics(parent, &mut diagnostics);
        }
        // Package pointers can name a hidden child even when its ID is removed.
        // Members receive only a neutral parent notice; management retains the
        // complete authored inventory and package diagnostics. Storage
        // errors describe the whole operation and contain no child details.
        if member && storage_error.is_none() {
            let unavailable = hidden || diagnostics.iter().any(diagnostic_affects_status);
            diagnostics.clear();
            if unavailable {
                diagnostics.push(PluginDiagnostic {
                    code: "components_unavailable".into(),
                    path: String::new(),
                    message: "Some components are unavailable".into(),
                });
            }
        }
        let registry_cleanup = parent.registry_cleanup_pending();
        if registry_cleanup {
            diagnostics.push(PluginDiagnostic {
                code: "registry_cleanup_pending".into(),
                path: String::new(),
                message: "The active release is ready. Continue to remove retired resources."
                    .into(),
            });
        }
        let app_manifest = if parent.kind == PackageKind::App {
            Some(pioneer_apps::AppManifest::parse(
                parent
                    .app_manifest_json
                    .as_deref()
                    .context("App manifest missing")?
                    .as_bytes(),
            )?)
        } else {
            None
        };
        let app_version = app_manifest
            .as_ref()
            .and_then(|manifest| manifest.document()["version"].as_str().map(str::to_owned));
        let mut metadata = if let Some(manifest) = &app_manifest {
            let saved_metadata = package_plan::app_metadata(
                manifest,
                &Default::default(),
                &manifest.validate_localizations_json(
                    parent
                        .app_localizations_json
                        .as_deref()
                        .context("App localizations missing")?
                        .as_bytes(),
                )?,
            );
            if parent.execution_committed() {
                let stored = parent.clone();
                let limits = self
                    .package_delivery_context()
                    .limits_for_package(parent.kind);
                // Only package preparation failures are degradable presentation.
                // Keep cancellation/join failures outside the inner result, and
                // DB/stale failures below outside the fallback entirely.
                let correlation = pioneer_observability::scenario::Correlation::capture();
                let prepared = super::package_delivery::prepare_cancellable(move |cancellation| {
                    Ok(correlation.run(|| {
                        profile("catalog.verification_work", || {
                            if let Some(prepared) =
                                super::apps::release::PublishedRelease::read(&stored)
                            {
                                let mut reuse = AppTrace::start("catalog.published_release");
                                reuse.finish(AppTraceOutcome::Confirmed);
                                return Ok(prepared.metadata);
                            }
                            lifecycle::verified_package(&stored, cancellation, limits)
                                .map(|(_, plan)| plan.presentation.metadata)
                        })
                    }))
                })
                .await?;
                anyhow::ensure!(
                    self.crud_store
                        .find_package_installation(&parent.id)
                        .await?
                        .is_some_and(|current| current.kind == parent.kind
                            && current.workspace_id == parent.workspace_id
                            && current.revision == parent.revision
                            && current.package_fingerprint == parent.package_fingerprint
                            && current.enabled == parent.enabled
                            && current.execution_committed()),
                    "packages.stale"
                );
                match prepared {
                    Ok(metadata) => metadata,
                    Err(_) => {
                        diagnostics.push(PluginDiagnostic {
                            code: "app_package_unavailable".into(),
                            path: String::new(),
                            message: "Installed App files could not be verified".into(),
                        });
                        // Stored text/localizations remain valid. No image refs
                        // are published without successful file verification.
                        saved_metadata
                    }
                }
            } else {
                saved_metadata
            }
        } else {
            let metadata: PluginMetadata =
                if parent.state == "installed" && parent.pending_json.is_none() {
                    match &inventory.metadata {
                        Some(metadata) => metadata
                            .get(&parent.id)
                            .filter(|(revision, _)| *revision == parent.revision)
                            .map(|(_, metadata)| metadata.clone())
                            .unwrap_or_default(),
                        None => self
                            .crud_store
                            .plugin_metadata(parent)
                            .await?
                            .unwrap_or_default(),
                    }
                } else {
                    Default::default()
                };
            metadata
        };
        let partial = diagnostics.iter().any(diagnostic_affects_status)
            || components.iter().any(|c| c.status != "installed");
        if let Some(app) = &mut metadata.app {
            app.registry_managed = parent.app_registry_origin_json.is_some();
        }
        if super::apps::dev::is_dev(parent) {
            if let Some(name) = &mut metadata.display_name {
                name.push_str(" (dev)");
            }
            if let Some(app) = &mut metadata.app {
                for locale in app.localizations.values_mut() {
                    if let Some(name) = &mut locale.name {
                        name.push_str(" (dev)");
                    }
                }
            }
        }
        plugin_icon_links(&mut metadata, parent);
        let has_managed_runtime = !super::apps::dev::is_dev(parent)
            && app_manifest
                .as_ref()
                .is_some_and(|manifest| manifest.runtime().is_some());
        let runtime_status = if has_managed_runtime && parent.enabled && parent.state == "installed"
        {
            Some(self.app_runtime.status(&parent.id).await.state)
        } else {
            None
        };
        let resource_usage = if !member
            && has_managed_runtime
            && let Some(manifest) = app_manifest.as_ref()
            && !manifest.resources().empty()
        {
            // The catalog signals availability without contacting any service.
            Some(pioneer_protocol::AppResourceUsage::default())
        } else {
            None
        };
        Ok(PluginItem {
            resource_usage,
            id: parent.id.clone(),
            name: parent.name.clone(),
            version: app_version.or_else(|| parent.version.clone()),
            description: metadata.description.clone(),
            metadata,
            enabled: parent.enabled,
            allow_implicit_invocation: parent.allow_implicit_invocation,
            auto_unload: (has_managed_runtime && super::apps::architecture().is_ok())
                .then(|| self.app_auto_unload_enabled(&parent.workspace_id, &parent.id)),
            state: if parent.last_error.as_deref() == Some("plugins.data_retained") {
                "retained".into()
            } else if parent.pending_json.is_some()
                && parent.state == "installed"
                && !registry_cleanup
            {
                "updating".into()
            } else {
                parent.state.clone()
            },
            revision: parent.revision,
            status: if parent.last_error.as_deref() == Some("plugins.data_retained") {
                "retained".into()
            } else if parent.state == "installed"
                && parent.pending_json.is_some()
                && !registry_cleanup
            {
                "updating".into()
            } else if parent.state != "installed" {
                parent.state.clone()
            } else if partial {
                "partial".into()
            } else {
                "installed".into()
            },
            runtime_status,
            components,
            diagnostics,
        })
    }
}

/// Request-owned parent admission. Internal native calls borrow this typed
/// context instead of reacquiring the parent before their native lifecycle lock.
pub(crate) struct PluginMutationGuard {
    pub(super) parent: pioneer_crud::PackageRecord,
    limits: pioneer_packages::Limits,
    _lock: Arc<tokio::sync::OwnedMutexGuard<()>>,
}

impl PluginMutationGuard {
    /// Read-only preparation can stop cooperatively; the captured admission
    /// still outlives the waiter until the worker leaves its last checkpoint.
    pub(super) async fn fs_prepare<T: Send + 'static>(
        &self,
        work: impl FnOnce(
            &pioneer_crud::PackageRecord,
            &tokio_util::sync::CancellationToken,
        ) -> anyhow::Result<T>
        + Send
        + 'static,
    ) -> anyhow::Result<T> {
        let hold = self._lock.clone();
        let parent = self.parent.clone();
        super::package_delivery::prepare_cancellable(move |cancellation| {
            let _hold = hold;
            work(&parent, cancellation)
        })
        .await
    }
    /// A blocking FS phase retains this exact parent admission even if its
    /// request waiter is dropped. Only FS work runs here; DB/native publication
    /// remains in the async request and its durable pending plan.
    pub(super) async fn fs<T: Send + 'static>(
        &self,
        work: impl FnOnce(&pioneer_crud::PackageRecord) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let hold = self._lock.clone();
        let parent = self.parent.clone();
        super::package_delivery::prepare(move || {
            let _hold = hold;
            work(&parent)
        })
        .await?
    }
    pub(crate) fn parent(&self) -> &pioneer_crud::PackageRecord {
        &self.parent
    }
}

pub(super) fn app_install_key(parent: &pioneer_crud::PackageRecord) -> &str {
    if super::apps::dev::is_dev(parent) || super::apps::testing::is_test(parent) {
        &parent.source_upload_id
    } else {
        &parent.name
    }
}

impl MessageProcessor {
    pub(in crate::message) async fn plugin_mutation_lock(
        &self,
        id: &str,
    ) -> Arc<tokio::sync::Mutex<()>> {
        super::mutation_mutex(&self.plugin_mutation_locks, id).await
    }

    pub(super) async fn app_install_lock(
        &self,
        workspace: &str,
        key: &str,
    ) -> Arc<tokio::sync::Mutex<()>> {
        // App slugs cannot contain colons. Dev sources have their own
        // identities and can coexist with a packaged App of the same slug.
        self.plugin_mutation_lock(&format!("app-install:{workspace}:{key}"))
            .await
    }

    pub(super) async fn try_app_install(
        &self,
        workspace: &str,
        key: &str,
    ) -> anyhow::Result<Arc<AppInstallAdmission>> {
        // Some callers already own the package ID lock. Never wait here:
        // a catalog update can acquire its slug before checking the ID.
        Ok(Arc::new(
            self.app_install_lock(workspace, key)
                .await
                .try_lock_owned()
                .context("apps.install_busy")?,
        ))
    }

    pub(super) async fn acquire_plugin_mutation(
        &self,
        workspace: &str,
        id: &str,
        revision: i64,
    ) -> anyhow::Result<PluginMutationGuard> {
        // Scope is checked before busy disclosure, then revalidated after
        // acquiring the same parent mutex as native launch/recovery.
        anyhow::ensure!(
            self.crud_store
                .find_package_installation(id)
                .await?
                .is_some_and(|parent| parent.workspace_id == workspace),
            "plugins.not_found"
        );
        let lock = self
            .plugin_mutation_lock(id)
            .await
            .try_lock_owned()
            .map_err(|_| anyhow::anyhow!("plugins.busy"))?;
        let parent = self
            .crud_store
            .find_package_installation(id)
            .await?
            .filter(|parent| parent.workspace_id == workspace)
            .ok_or_else(|| anyhow::anyhow!("plugins.not_found"))?;
        anyhow::ensure!(parent.revision == revision, "plugins.stale");
        let limits = self
            .package_delivery_context()
            .limits_for_package(parent.kind);
        Ok(PluginMutationGuard {
            parent,
            limits,
            _lock: Arc::new(lock),
        })
    }

    /// Final Gateway start seam shares the mutation mutex. The immutable
    /// trusted Turn snapshot is revalidated while these guards remain owned
    /// through native enqueue/publication ACK. Sorted acquisition prevents
    /// cycles for a request selecting several parents; no launch lease is added.
    pub(super) async fn acquire_plugin_launch_guards(
        &self,
        workspace: &str,
        turn: &str,
    ) -> anyhow::Result<Vec<tokio::sync::OwnedMutexGuard<()>>> {
        acquire_plugin_launch_admission(
            &self.crud_store,
            &self.plugin_mutation_locks,
            workspace,
            turn,
        )
        .await
    }

    pub(super) async fn acquire_task_plugin_launch_guards(
        &self,
        task: &pioneer_protocol::Task,
        turn: &str,
    ) -> anyhow::Result<Vec<tokio::sync::OwnedMutexGuard<()>>> {
        if let Some(snapshot) = self.crud_store.get_plugin_selection(turn).await? {
            let guards = lock_plugin_selection(
                &self.crud_store,
                &self.plugin_mutation_locks,
                &task.workspace_id,
                &snapshot,
                PluginAdmission::Task,
            )
            .await?;
            anyhow::ensure!(
                self.crud_store.get_plugin_selection(turn).await?.as_ref() == Some(&snapshot),
                "plugins.selection_changed"
            );
            return Ok(guards);
        }
        let Some(launch) = self
            .crud_store
            .get_task_actor_contract(&task.id)
            .await?
            .and_then(|contract| contract.launch)
        else {
            return Ok(Vec::new());
        };
        let normalized = self
            .normalize_task_launch_capabilities(&task.workspace_id, &launch.execution)
            .await?;
        let Some(snapshot) = normalized.plugin_selection else {
            return Ok(Vec::new());
        };
        let guards = lock_plugin_selection(
            self.crud_store.as_ref(),
            &self.plugin_mutation_locks,
            &task.workspace_id,
            &snapshot,
            PluginAdmission::Task,
        )
        .await?;
        self.crud_store
            .prepare_plugin_selection(turn, &snapshot)
            .await?;
        Ok(guards)
    }

    pub(super) async fn acquire_cli_instance_plugin_guards(
        &self,
        instance: &crate::cli_runtime::session_instance::CliSessionInstanceId,
    ) -> anyhow::Result<Vec<tokio::sync::OwnedMutexGuard<()>>> {
        let manager = self
            .cli_runtime_manager
            .as_ref()
            .context("CLI manager unavailable")?;
        let snapshot = manager.plugin_selection_for_instance(instance)?;
        let guards = match snapshot {
            Some(snapshot) => {
                anyhow::ensure!(snapshot.phase == "ready", "plugins.selection_not_ready");
                acquire_plugin_selection_admission(
                    self.crud_store.as_ref(),
                    &self.plugin_mutation_locks,
                    &instance.key().workspace_id,
                    &snapshot,
                )
                .await?
            }
            None => Vec::new(),
        };
        anyhow::ensure!(
            manager.is_current_instance(instance).await,
            "CLI instance changed before continuation"
        );
        Ok(guards)
    }
}

impl MessageProcessor {
    pub(in crate::message) async fn ensure_app_update_idle(
        &self,
        request: &RequestId,
        parent: &pioneer_crud::PackageRecord,
    ) -> Result<(), JsonRpcErrorResponse> {
        let in_use = self
            .crud_store
            .app_has_active_agents(&parent.workspace_id, &parent.id)
            .await
            .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?;
        if in_use {
            return Err(plugin_error(request, "apps.in_use"));
        }
        Ok(())
    }

    pub(super) async fn stop_plugin_execution(
        &self,
        guard: &PluginMutationGuard,
        deadline: tokio::time::Instant,
    ) -> anyhow::Result<()> {
        let parent = &guard.parent;
        if parent.kind == PackageKind::App {
            if parent.state == "removing" && super::apps::dev::is_dev(parent) {
                self.dev_apps.servers.forget(&parent.id).await;
            }
            self.stop_app_runtime(&parent.id).await?;
        }
        let cli_owners = self
            .cli_runtime_manager
            .as_ref()
            .map(|manager| manager.plugin_stop_inventory(&parent.workspace_id, &parent.id))
            .unwrap_or_default();
        // Actual native inventory supplies candidate IDs. DB status is never
        // used to infer quiescence, and stale historical rows are not scanned.
        let ids = self.agent_manager.native_stop_thread_ids().await?;
        let threads = self
            .crud_store
            .plugin_workspace_native_threads(&parent.workspace_id, &ids)
            .await?;
        let candidates = self
            .agent_manager
            .native_stop_turn_candidates(&threads)
            .await?;
        let mut candidates: std::collections::BTreeSet<_> = candidates.into_iter().collect();
        candidates.extend(
            self.crud_store
                .plugin_graph_stop_candidates(&parent.workspace_id, &parent.id)
                .await?,
        );
        for (thread, turn) in candidates {
            let Some(selection) = self.crud_store.get_plugin_selection(&turn).await? else {
                continue;
            };
            if !selection
                .parents
                .iter()
                .any(|selected| selected.id == parent.id)
            {
                continue;
            }
            let (_, row) = self
                .crud_store
                .get_turn(&thread, &turn)
                .await?
                .ok_or_else(|| anyhow::anyhow!("plugins.execution_owner_unknown"))?;
            self.cancel_root_agent_work_graph_for_turn_and_wait(
                &thread,
                &row,
                "plugin configuration changed",
                deadline,
            )
            .await?;
        }
        if let Some(manager) = &self.cli_runtime_manager {
            for owner in &cli_owners {
                manager.stop_and_wait(owner, deadline).await?;
            }
            anyhow::ensure!(
                manager
                    .plugin_stop_inventory(&parent.workspace_id, &parent.id)
                    .is_empty(),
                "plugins.execution_publication_changed"
            );
        }
        // Graph/fallback stop drains model tool work. The same installation
        // lifecycle then acknowledges MCP invocation/session/process shutdown.
        for child in self.crud_store.list_plugin_components(&parent.id).await? {
            let Some(id) = child.mcp_installation_id else {
                continue;
            };
            let installation = self
                .crud_store
                .find_mcp_server_installation_by_id("workspace", &parent.workspace_id, &id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("plugins.component_owner_changed"))?;
            let _native = self
                .mcp_service
                .installation_lifecycle_guard("workspace", &parent.workspace_id, &installation.name)
                .await;
            let row = self
                .crud_store
                .find_mcp_server_installation("workspace", &parent.workspace_id, &installation.name)
                .await?
                .filter(|row| row.id.as_deref() == Some(id.as_str()))
                .ok_or_else(|| anyhow::anyhow!("plugins.component_owner_changed"))?;
            let owner = self
                .crud_store
                .find_mcp_plugin_owner(&id)
                .await?
                .filter(|owner| {
                    owner.package_id == parent.id && owner.member_key == child.member_key
                })
                .ok_or_else(|| anyhow::anyhow!("plugins.component_owner_changed"))?;
            let _ = owner;
            tokio::time::timeout_at(deadline, self.mcp_service.stop_admitted_installation(&row))
                .await
                .map_err(|_| anyhow::anyhow!("plugins.stop_timeout"))??;
        }
        Ok(())
    }

    async fn plugin_notification_recipients(
        &self,
        workspace: &str,
        candidates: Vec<crate::session::ConnectionId>,
    ) -> Vec<crate::session::ConnectionId> {
        let candidates = self
            .authorized_workspace_notification_recipients(workspace, candidates)
            .await;
        let mut recipients = Vec::new();
        for connection_id in candidates {
            let Ok(connection) = self.session_manager.connection_context(connection_id).await
            else {
                continue;
            };
            let context = RequestContext::new(
                &connection,
                None,
                crate::request_context::CanonicalMethod::rpc(methods::PLUGINS_LIST),
            );
            let request = RequestId::new(pioneer_protocol::generate_id(21))
                .expect("generated request identity");
            if self
                .plugin_admit(&context, &request, workspace, false)
                .await
                .is_ok()
            {
                recipients.push(connection_id);
            }
        }
        recipients
    }

    async fn send_plugin_changed_notification(
        &self,
        notification: &PluginsChangedNotification,
        kind: PackageKind,
    ) {
        // Only the invalidation locator is sent. Administrative inventory and
        // diagnostics still require a newly authorized read with role disclosure.
        let candidates = self.session_manager.connection_ids().await;
        let recipients = self
            .plugin_notification_recipients(&notification.workspace_id, candidates)
            .await;
        if recipients.is_empty() {
            return;
        }
        let recipients = self
            .plugin_notification_recipients(&notification.workspace_id, recipients)
            .await;
        if recipients.is_empty() {
            return;
        }
        let method = match kind {
            PackageKind::Plugin => methods::PLUGINS_CHANGED,
            PackageKind::App => methods::APPS_CHANGED,
        };
        let serialized = match kind {
            PackageKind::Plugin => self.serialize_notification(method, notification),
            PackageKind::App => self.serialize_notification(
                method,
                &AppsChangedNotification {
                    runtime_only: false,
                    execution_id: None,
                    workspace_id: notification.workspace_id.clone(),
                    app_id: notification.plugin_id.clone(),
                    revision: notification.revision,
                },
            ),
        };
        let Some(serialized) = serialized else {
            return;
        };
        let recipients = self
            .plugin_notification_recipients(&notification.workspace_id, recipients)
            .await;
        self.send_serialized_notification_to_connections(method, &serialized, recipients)
            .await;
    }

    /// Native configuration/policy publication also invalidates member parent
    /// inventories. Only locators cross the role boundary; reads reauthorize.
    pub(crate) async fn notify_plugin_mcp_runtime_changed(
        &self,
        workspace: &str,
        installation: &str,
    ) {
        let maintenance = self.scoped_with_database_class(PostgresWriteClass::Maintenance);
        let store = &maintenance.crud_store;
        let Ok(Some(owner)) = store.find_mcp_plugin_owner(installation).await else {
            return;
        };
        let Ok(Some(parent)) = store.find_package_installation(&owner.package_id).await else {
            return;
        };
        if parent.workspace_id == workspace {
            maintenance.publish_plugin_changed(&parent).await;
        }
    }

    pub(super) async fn notify_plugin_native_changed(&self, workspace: &str) {
        for kind in [PackageKind::Plugin, PackageKind::App] {
            if let Ok(parents) = self
                .crud_store
                .list_package_installations(workspace, kind)
                .await
            {
                for parent in parents {
                    self.publish_plugin_changed(&parent).await;
                }
            }
        }
    }

    pub(in crate::message) async fn publish_plugin_changed(
        &self,
        parent: &pioneer_crud::PackageRecord,
    ) {
        // This record is published after its durable transition. Fence live
        // Host API authority before any notification or VM-cleanup wait.
        if parent.kind == PackageKind::App && (!parent.enabled || parent.state != "installed") {
            self.host_api.fence_app(&parent.id);
        }
        self.send_plugin_changed_notification(
            &PluginsChangedNotification {
                workspace_id: parent.workspace_id.clone(),
                plugin_id: parent.id.clone(),
                revision: parent.revision,
            },
            parent.kind,
        )
        .await;
    }

    pub(super) async fn app_set_auto_unload(
        &self,
        context: &RequestContext,
        id: RequestId,
        params: serde_json::Value,
    ) {
        let invalid = || plugin_error(&id, "apps.invalid_request");
        let result: Result<AppItem, JsonRpcErrorResponse> = async {
            let params: AppsSetEnabledParams =
                serde_json::from_value(params).map_err(|_| invalid())?;
            self.plugin_admit(context, &id, &params.workspace_id, true)
                .await?;
            let workspace = self
                .workspace_manager
                .validate_workspace_id(&params.workspace_id)
                .await
                .map_err(|_| invalid())?;
            let update = async {
                let enabled = params.auto_unload.context("apps.invalid_request")?;
                anyhow::ensure!(
                    params.allow_implicit_invocation.is_none(),
                    "apps.invalid_request"
                );
                let guard = self
                    .acquire_plugin_mutation(&workspace, &params.app_id, params.expected_revision)
                    .await?;
                let parent = guard.parent();
                anyhow::ensure!(
                    parent.kind == PackageKind::App
                        && parent.state == "installed"
                        && parent.pending_json.is_none()
                        && parent.enabled == params.enabled
                        && !super::apps::dev::is_dev(parent)
                        && parent
                            .app_manifest_json
                            .as_deref()
                            .and_then(|json| pioneer_apps::AppManifest::parse(json.as_bytes()).ok())
                            .is_some_and(|manifest| manifest.runtime().is_some()),
                    "apps.unavailable"
                );
                let before = self.app_auto_unload_enabled(&workspace, &params.app_id);
                let save = if before != enabled {
                    self.persist_app_auto_unload(&workspace, &params.app_id, enabled)
                        .await
                } else {
                    Ok(())
                };
                let actual = self.app_auto_unload_enabled(&workspace, &params.app_id);
                if !actual && (save.is_ok() || before != actual) {
                    self.start_committed_app(&guard).await;
                }
                if before != actual {
                    self.publish_plugin_changed(parent).await;
                }
                if let Err(error) = save {
                    tracing::warn!(error = %format!("{error:#}"), "failed to save App idle policy");
                    return Err(error);
                }
                Ok::<_, anyhow::Error>(AppItem::from_package(
                    self.plugin_item(context, parent).await?,
                ))
            }
            .await;
            update.map_err(|error| {
                plugin_error(
                    &id,
                    match error.to_string().as_str() {
                        "plugins.busy" => "plugins.busy",
                        "plugins.stale" => "plugins.stale",
                        _ => "apps.unavailable",
                    },
                )
            })
        }
        .await;
        match result {
            Ok(app) => {
                if let Ok(response) = JsonRpcResponse::from_result(id.clone(), &app) {
                    let _ = self.send_json(context.connection_id(), &response).await;
                }
            }
            Err(error) => self.send_error(context.connection_id(), error).await,
        }
    }

    pub(super) async fn set_plugin_enabled(
        &self,
        context: &RequestContext,
        request: &RequestId,
        params: PluginsSetEnabledParams,
    ) -> Result<PluginItem, JsonRpcErrorResponse> {
        let mut guard = self
            .acquire_plugin_mutation(
                &params.workspace_id,
                &params.plugin_id,
                params.expected_revision,
            )
            .await
            .map_err(|error| {
                plugin_error(
                    request,
                    match error.to_string().as_str() {
                        "plugins.busy" => "plugins.busy",
                        "plugins.stale" => "plugins.stale",
                        _ => "plugins.not_found",
                    },
                )
            })?;
        if guard.parent.state != "installed" || guard.parent.pending_json.is_some() {
            return Err(plugin_error(request, "plugins.interrupted"));
        }
        if guard.parent.enabled == params.enabled
            && params
                .allow_implicit_invocation
                .is_none_or(|implicit| implicit == guard.parent.allow_implicit_invocation)
        {
            return self
                .plugin_item(context, &guard.parent)
                .await
                .map_err(|_| plugin_error(request, "plugins.inventory_failed"));
        }
        let mut mutation = (guard.parent.kind == PackageKind::App)
            .then(|| AppTrace::start(if params.enabled { "enable" } else { "disable" }));
        let pending = serde_json::to_string(
            &json!({"kind": "set_enabled", "enabled": params.enabled, "children": []}),
        )
        .map_err(|_| plugin_error(request, "plugins.invalid_request"))?;
        let transition = mutation
            .as_ref()
            .map(|trace| trace.stage("toggle.begin_mutation"));
        let updating = self
            .crud_store
            .begin_plugin_mutation_with_policy(
                &params.workspace_id,
                &params.plugin_id,
                params.expected_revision,
                "updating",
                params.enabled,
                &pending,
                params.allow_implicit_invocation,
            )
            .await;
        if let Some(trace) = transition {
            trace.result(&updating);
        }
        guard.parent = updating.map_err(|_| plugin_error(request, "plugins.stale"))?;
        self.publish_plugin_changed(&guard.parent).await;
        // Stop uses the native control budget; reload uses its own native lifecycle.
        // Cancellation leaves this durable closed plan available for Continue.
        let deadline = self.agent_manager.control_operation_deadline();
        let work = async {
            let stop = mutation
                .as_ref()
                .map(|trace| trace.stage("toggle.stop_execution"));
            let operation = self.stop_plugin_execution(&guard, deadline);
            let result = match &stop {
                Some(trace) => trace.correlation().scope(operation).await,
                None => operation.await,
            };
            if let Some(trace) = stop {
                trace.result(&result);
            }
            result?;
            let reload = mutation
                .as_ref()
                .map(|trace| trace.stage("toggle.mcp_reload"));
            let result = async {
                self.crud_store
                    .prepare_plugin_reload(&guard.parent.id, guard.parent.revision)
                    .await?;
                self.mcp_service.reload_after_plugin_change(&guard).await?;
                Ok::<_, anyhow::Error>(())
            }
            .await;
            if let Some(trace) = reload {
                trace.result(&result);
            }
            result?;
            let commit = mutation.as_ref().map(|trace| trace.stage("toggle.commit"));
            if params.enabled
                && guard.parent.kind == PackageKind::App
                && guard
                    .parent
                    .app_manifest_json
                    .as_deref()
                    .and_then(|manifest| pioneer_apps::AppManifest::parse(manifest.as_bytes()).ok())
                    .is_some_and(|manifest| manifest.runtime().is_some())
            {
                if let Some(trace) = &mutation {
                    trace.correlation().run(|| {
                        self.app_storage
                            .trace_startup(&guard.parent.id, guard.parent.revision)
                    });
                }
            }
            let result = self
                .crud_store
                .finish_plugin_mutation(&guard.parent.id, guard.parent.revision, "installed", None)
                .await;
            if let Some(trace) = commit {
                trace.result(&result);
            }
            result?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if let Some(trace) = mutation.take() {
            trace.result(&work);
        }
        if !matches!(work, Ok(())) {
            // A cancelled acknowledgement may follow a committed final writer.
            // Re-read it instead of reopening a completed action with stale data.
            if let Some(current) = self
                .crud_store
                .find_package_installation(&guard.parent.id)
                .await
                .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?
            {
                if current.pending_json.is_some() {
                    self.crud_store
                        .finish_plugin_mutation(
                            &current.id,
                            current.revision,
                            "interrupted",
                            Some("plugins.stop_or_reload_unconfirmed".into()),
                        )
                        .await
                        .map_err(|_| plugin_error(request, "plugins.interrupted"))?;
                }
            }
        }
        let parent = self
            .crud_store
            .find_package_installation(&guard.parent.id)
            .await
            .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?
            .ok_or_else(|| plugin_error(request, "plugins.not_found"))?;
        self.publish_plugin_changed(&parent).await;
        if parent.kind == PackageKind::App {
            if params.enabled {
                guard.parent = parent.clone();
                self.start_committed_app(&guard).await;
            }
            let catalog = AppTrace::start("toggle.response_catalog");
            let result = catalog
                .correlation()
                .scope(self.plugin_item(context, &parent))
                .await;
            catalog.result(&result);
            return result.map_err(|_| plugin_error(request, "plugins.inventory_failed"));
        }
        self.plugin_item(context, &parent)
            .await
            .map_err(|_| plugin_error(request, "plugins.inventory_failed"))
    }
}

/// A native controller owns the same parent admission before its native lock.
/// Internal package operations already own PluginMutationGuard and never call
/// this acquisition path recursively.
pub(super) struct NativePluginMutation {
    pub(super) guard: PluginMutationGuard,
    pub(super) write: pioneer_crud::PluginNativeWrite,
}
impl MessageProcessor {
    pub(super) async fn begin_native_plugin_change(
        &self,
        context: &RequestContext,
        request: &RequestId,
        workspace: &str,
        kind: &str,
        child: &str,
        action: &str,
        fields: &[&str],
        deadline: tokio::time::Instant,
    ) -> anyhow::Result<Option<NativePluginMutation>> {
        let link = match kind {
            "mcp" => self.crud_store.find_mcp_plugin_owner(child).await?,
            "skill" => {
                self.crud_store
                    .find_skill_plugin_owner(&SkillId::new(child)?)
                    .await?
            }
            _ => anyhow::bail!("plugins.invalid_request"),
        };
        let Some(link) = link else {
            return Ok(None);
        };
        self.plugin_admit(context, request, workspace, true)
            .await
            .map_err(|_| anyhow::anyhow!("plugins.management_denied"))?;
        let parent = self
            .crud_store
            .find_package_installation(&link.package_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("plugins.not_found"))?;
        let mut guard = self
            .acquire_plugin_mutation(workspace, &parent.id, parent.revision)
            .await?;
        let interrupted = guard.parent.pending_json.clone();
        if let Some(pending) = interrupted.as_deref() {
            let value: serde_json::Value = serde_json::from_str(pending)?;
            anyhow::ensure!(
                value.get("kind").and_then(serde_json::Value::as_str) == Some("native")
                    && value.get("action").and_then(serde_json::Value::as_str) == Some(action)
                    && value
                        .get("native_committed")
                        .and_then(serde_json::Value::as_bool)
                        == Some(false)
                    && value
                        .pointer("/children/0/id")
                        .and_then(serde_json::Value::as_str)
                        == Some(child),
                "plugins.interrupted"
            );
            // Clean the previous uncertain fresh refs before replacing its plan.
            // A successful native writer would have atomically changed the marker.
            self.stop_plugin_execution(&guard, deadline).await?;
            self.cleanup_pending_refs(&guard).await?;
        } else {
            anyhow::ensure!(guard.parent.state == "installed", "plugins.interrupted");
        }
        // The first ownership read precedes parent admission. Reload under the
        // mutex so a completed competing edit cannot lose its override fields.
        let current = match kind {
            "mcp" => self.crud_store.find_mcp_plugin_owner(child).await?,
            _ => {
                self.crud_store
                    .find_skill_plugin_owner(&SkillId::new(child)?)
                    .await?
            }
        };
        let link = current
            .filter(|current| {
                current.package_id == guard.parent.id && current.member_key == link.member_key
            })
            .ok_or_else(|| anyhow::anyhow!("plugins.stale"))?;
        let mut overrides: std::collections::BTreeSet<String> =
            serde_json::from_str(&link.override_fields_json)?;
        overrides.extend(fields.iter().map(|field| field.to_string()));
        let mut pending = json!({"kind":"native", "action":action,
            "children":[{"kind":kind,"key":link.member_key,"id":child}],
            "native_committed":false});
        let before = serde_json::to_string(&pending)?;
        guard.parent = if let Some(previous) = interrupted.as_deref() {
            self.crud_store
                .resume_plugin_mutation(
                    workspace,
                    &parent.id,
                    parent.revision,
                    previous,
                    &before,
                    "updating",
                )
                .await?
        } else {
            self.crud_store
                .begin_plugin_mutation(
                    workspace,
                    &parent.id,
                    parent.revision,
                    "updating",
                    parent.enabled,
                    &before,
                )
                .await?
        };
        self.publish_plugin_changed(&guard.parent).await;
        if !matches!(
            tokio::time::timeout_at(deadline, self.stop_plugin_execution(&guard, deadline)).await,
            Ok(Ok(()))
        ) {
            self.crud_store
                .interrupt_plugin_mutation(
                    &parent.id,
                    guard.parent.revision,
                    &before,
                    "plugins.stop_unconfirmed",
                )
                .await?;
            self.publish_plugin_changed(&guard.parent).await;
            anyhow::bail!("plugins.stop_unconfirmed");
        }
        pending["native_committed"] = json!(true);
        let write = pioneer_crud::PluginNativeWrite {
            kind: guard.parent.kind,
            plugin_id: guard.parent.id.clone(),
            expected_revision: guard.parent.revision,
            member_key: link.member_key,
            child_id: child.into(),
            override_fields_json: serde_json::to_string(&overrides)?,
            pending_after: serde_json::to_string(&pending)?,
        };
        Ok(Some(NativePluginMutation { guard, write }))
    }
    pub(super) async fn finish_native_plugin_change(
        &self,
        change: NativePluginMutation,
    ) -> anyhow::Result<()> {
        let parent = &change.guard.parent;
        let result = async {
            self.cleanup_pending_refs(&change.guard).await?;
            self.crud_store
                .prepare_plugin_reload(&parent.id, parent.revision)
                .await?;
            self.mcp_service
                .reload_after_plugin_change(&change.guard)
                .await?;
            self.crud_store
                .finish_plugin_mutation(&parent.id, parent.revision, "installed", None)
                .await
        }
        .await;
        if !matches!(result, Ok(())) {
            // Read the current DB outcome, including its atomic native commit
            // marker. Do not replace it with pre-commit pending after a failed effect.
            let current = self
                .crud_store
                .find_package_installation(&parent.id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("plugins.not_found"))?;
            if current.revision == parent.revision
                && current.state == "installed"
                && current.pending_json.is_none()
            {
                // Reconcile an acknowledgement lost after the final DB commit.
                // That commit follows confirmed reload under this same guard.
                self.publish_plugin_changed(&current).await;
                return Ok(());
            }
            let pending = current
                .pending_json
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("plugins.outcome_unconfirmed"))?;
            let _ = pending;
            self.crud_store
                .finish_plugin_mutation(
                    &parent.id,
                    parent.revision,
                    "interrupted",
                    Some("plugins.reload_unconfirmed".into()),
                )
                .await?;
            self.publish_plugin_changed(&current).await;
            anyhow::bail!("plugins.interrupted");
        }
        self.publish_plugin_changed(parent).await;
        Ok(())
    }
}

pub(super) fn native_plugin_error_code(error: &anyhow::Error) -> &'static str {
    match error.to_string().as_str() {
        "plugins.busy" => "plugins.busy",
        "plugins.stale" => "plugins.stale",
        "plugins.not_found" => "plugins.not_found",
        "plugins.interrupted" => "plugins.interrupted",
        "plugins.stop_unconfirmed" => "plugins.stop_unconfirmed",
        _ => "plugins.component_change_failed",
    }
}
impl MessageProcessor {
    pub(super) async fn interrupt_native_plugin_change(
        &self,
        change: &NativePluginMutation,
        code: &str,
    ) -> anyhow::Result<()> {
        let parent = self
            .crud_store
            .find_package_installation(&change.guard.parent.id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("plugins.not_found"))?;
        if let Some(pending) = &parent.pending_json {
            let _ = pending;
            self.crud_store
                .finish_plugin_mutation(
                    &parent.id,
                    change.write.expected_revision,
                    "interrupted",
                    Some(code.into()),
                )
                .await?;
            self.publish_plugin_changed(&parent).await;
        }
        Ok(())
    }
}

impl MessageProcessor {
    pub(super) async fn acquire_plugin_child_admission(
        &self,
        workspace: &str,
        kind: &str,
        child: &str,
    ) -> anyhow::Result<Option<PluginMutationGuard>> {
        let link = match kind {
            "mcp" => self.crud_store.find_mcp_plugin_owner(child).await?,
            "skill" => {
                self.crud_store
                    .find_skill_plugin_owner(&SkillId::new(child)?)
                    .await?
            }
            _ => anyhow::bail!("plugins.invalid_request"),
        };
        let Some(link) = link else {
            return Ok(None);
        };
        let parent = self
            .crud_store
            .find_package_installation(&link.package_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("plugins.not_found"))?;
        let guard = self
            .acquire_plugin_mutation(workspace, &parent.id, parent.revision)
            .await?;
        anyhow::ensure!(
            guard.parent.state == "installed" && guard.parent.pending_json.is_none(),
            "plugins.interrupted"
        );
        let current = match kind {
            "mcp" => self.crud_store.find_mcp_plugin_owner(child).await?,
            _ => {
                self.crud_store
                    .find_skill_plugin_owner(&SkillId::new(child)?)
                    .await?
            }
        };
        anyhow::ensure!(
            current.is_some_and(|current| current.package_id == guard.parent.id
                && current.member_key == link.member_key),
            "plugins.stale"
        );
        Ok(Some(guard))
    }
}

pub(crate) type PluginMutationLocks = super::MutationLocks;

/// Shared Gateway admission seam for ordinary API starts and native recovery.
/// Callers retain the returned mutex guards through actual publication ACK.
/// No database permit is retained; recovery passes its Maintenance store.
pub(crate) async fn acquire_plugin_launch_admission(
    store: &pioneer_crud::CrudStore,
    gates: &PluginMutationLocks,
    workspace: &str,
    turn: &str,
) -> anyhow::Result<Vec<tokio::sync::OwnedMutexGuard<()>>> {
    let Some(snapshot) = store.get_plugin_selection(turn).await? else {
        return Ok(Vec::new());
    };
    let guards = acquire_plugin_selection_admission(store, gates, workspace, &snapshot).await?;
    anyhow::ensure!(
        store.get_plugin_selection(turn).await?.as_ref() == Some(&snapshot),
        "plugins.selection_changed"
    );
    Ok(guards)
}

/// The same parent locks also cover CLI preparation before its Turn exists.
/// The snapshot is built by the Gateway normalizer, never by public input.
pub(super) async fn acquire_plugin_selection_admission(
    store: &pioneer_crud::CrudStore,
    gates: &PluginMutationLocks,
    workspace: &str,
    snapshot: &pioneer_protocol::PluginSelectionSnapshot,
) -> anyhow::Result<Vec<tokio::sync::OwnedMutexGuard<()>>> {
    lock_plugin_selection(
        store,
        gates,
        workspace,
        snapshot,
        PluginAdmission::Immediate,
    )
    .await
}

#[derive(Clone, Copy)]
pub(super) enum PluginAdmission {
    Immediate,
    Task,
}

pub(super) async fn lock_plugin_selection(
    store: &pioneer_crud::CrudStore,
    gates: &PluginMutationLocks,
    workspace: &str,
    snapshot: &pioneer_protocol::PluginSelectionSnapshot,
    admission: PluginAdmission,
) -> anyhow::Result<Vec<tokio::sync::OwnedMutexGuard<()>>> {
    // An accepted Task cannot ask the caller to retry a transient collision.
    // Queue in a single order, then check the pinned revisions under the locks.
    let mut parents = snapshot.parents.iter().collect::<Vec<_>>();
    parents.sort_by(|a, b| a.id.cmp(&b.id));
    anyhow::ensure!(
        parents.windows(2).all(|pair| pair[0].id != pair[1].id),
        "plugins.duplicate_parent"
    );
    let mut guards = Vec::with_capacity(parents.len());
    for selected in parents {
        let gate = super::mutation_mutex(gates, &selected.id).await;
        let guard = match admission {
            PluginAdmission::Immediate => gate
                .try_lock_owned()
                .map_err(|_| anyhow::anyhow!("plugins.busy"))?,
            PluginAdmission::Task => gate.lock_owned().await,
        };
        let parent = store
            .find_package_installation(&selected.id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("plugins.not_found"))?;
        anyhow::ensure!(
            parent.kind == selected.kind
                && parent.workspace_id == workspace
                && parent.enabled
                && parent.execution_committed()
                && parent.revision == selected.revision,
            "plugins.stale_or_disabled"
        );
        guards.push(guard);
    }
    Ok(guards)
}

/// Validate the existing committed snapshot and late native admission, without
/// resolving a historical parent into a silently newer revision.
pub(super) async fn validate_cli_plugin_selection(
    store: &pioneer_crud::CrudStore,
    workspace: &str,
    turn: &str,
) -> anyhow::Result<Option<pioneer_protocol::PluginSelectionSnapshot>> {
    let Some(snapshot) = store.get_plugin_selection(turn).await? else {
        // Missing metadata is not standalone authority for frozen owned leaves
        // (including a crash before prepared publication).
        for binding in store.list_turn_skill_bindings(turn).await? {
            anyhow::ensure!(
                store
                    .find_skill_plugin_owner(&binding.skill_id)
                    .await?
                    .is_none(),
                "plugins.selection_missing_for_owned_skill"
            );
        }
        let installations = store
            .list_turn_mcp_bindings(turn)
            .await?
            .into_iter()
            .map(|binding| binding.server_installation_id)
            .collect::<std::collections::BTreeSet<_>>();
        for id in installations {
            anyhow::ensure!(
                store.find_mcp_plugin_owner(&id).await?.is_none(),
                "plugins.selection_missing_for_owned_mcp"
            );
        }
        return Ok(None);
    };
    anyhow::ensure!(snapshot.phase == "ready", "plugins.selection_not_ready");
    for selected in &snapshot.parents {
        let parent = store
            .find_package_installation(&selected.id)
            .await?
            .context("plugin parent missing")?;
        anyhow::ensure!(
            parent.kind == selected.kind
                && parent.workspace_id == workspace
                && parent.revision == selected.revision
                && parent.enabled
                && parent.execution_committed(),
            "plugins.stale_or_disabled"
        );
    }
    for child in &snapshot.children {
        anyhow::ensure!(
            store
                .plugin_turn_child_available(turn, &child.kind, &child.id, workspace)
                .await?,
            "plugins.child_unavailable"
        );
    }
    // The frozen native projection may not introduce an owned component that
    // is absent from this ready selection, including after interrupted writes.
    for binding in store.list_turn_skill_bindings(turn).await? {
        if store
            .find_skill_plugin_owner(&binding.skill_id)
            .await?
            .is_some()
        {
            anyhow::ensure!(
                snapshot
                    .children
                    .iter()
                    .any(|child| child.kind == "skill" && child.id == binding.skill_id.as_str()),
                "plugins.owned_skill_outside_selection"
            );
        }
    }
    for binding in store.list_turn_mcp_bindings(turn).await? {
        if store
            .find_mcp_plugin_owner(&binding.server_installation_id)
            .await?
            .is_some()
        {
            anyhow::ensure!(
                snapshot
                    .children
                    .iter()
                    .any(|child| child.kind == "mcp" && child.id == binding.server_installation_id),
                "plugins.owned_mcp_outside_selection"
            );
        }
    }
    Ok(Some(snapshot))
}

impl MessageProcessor {
    pub(in crate::message) async fn publish_app_runtime_changed(
        &self,
        parent: &pioneer_crud::PackageRecord,
        execution_id: Option<String>,
    ) {
        if super::apps::testing::is_test(parent) {
            // Private tests must not trigger a workspace-wide catalog refresh.
            return;
        }
        let candidates = self.session_manager.connection_ids().await;
        let recipients = self
            .plugin_notification_recipients(&parent.workspace_id, candidates)
            .await;
        if let Some(serialized) = self.serialize_notification(
            methods::APPS_CHANGED,
            &AppsChangedNotification {
                workspace_id: parent.workspace_id.clone(),
                app_id: parent.id.clone(),
                revision: parent.revision,
                runtime_only: true,
                execution_id,
            },
        ) {
            self.send_serialized_notification_to_connections(
                methods::APPS_CHANGED,
                &serialized,
                recipients,
            )
            .await;
        }
    }
}

// The caller holds the delivery lock and has authenticated the persistent owner.
// Never take a client upload lease or cache a scratch tree for an agent.
impl MessageProcessor {
    pub(in crate::message) async fn install_agent_package(
        &self,
        agent: &super::apps::tools::AppsHandler,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        upload: pioneer_crud::SkillUploadSessionRecord,
        expected: &str,
    ) -> Result<PluginItem, JsonRpcErrorResponse> {
        let request =
            RequestId::new(pioneer_protocol::generate_id(21)).expect("generated request identity");
        super::apps::architecture().map_err(|_| {
            plugin_error(&request, pioneer_protocol::APPS_UNSUPPORTED_HOST_PLATFORM)
        })?;
        let workspace = upload.workspace_id.clone();
        let root = self.package_storage_root(&workspace, PackageKind::App);
        let publication = root.join("0".repeat(21)).join("package");
        let source = self
            .materialize_verified_archive(
                None,
                upload,
                &self.package_delivery_context(),
                &request,
                Some(&publication),
            )
            .await
            .map_err(|e| match e.error.message.as_str() {
                "apps.disk_capacity"
                | "apps.disk_capacity_unavailable"
                | "apps.package_root_too_long"
                | "package_delivery.busy" => e,
                _ => plugin_error(&request, "apps.invalid_archive"),
            })?;
        let (source, candidate, plan) =
            load_uploaded_plugin(PackageKind::App, "install.verification_work", source, false)
                .await
                .map_err(|e| package_parse_error(&request, e))?;

        if plan.tree_digest != expected {
            return Err(plugin_error(&request, "apps.fingerprint_mismatch"));
        }
        self.install_package_for(
            None,
            Some(agent),
            principal,
            &request,
            &workspace,
            Some(&source),
            None,
            None,
            None,
            &root,
            candidate,
            plan,
        )
        .await
    }
    /// The upload stays finalized. Use the exact release projection and
    /// publication path used by normal Apps, without consuming the artifact.
    pub(in crate::message) async fn stage_test_package(
        &self,
        upload: pioneer_crud::SkillUploadSessionRecord,
        path: std::path::PathBuf,
        expected: &str,
    ) -> anyhow::Result<()> {
        let id = RequestId::new(pioneer_protocol::generate_id(21))?;
        let source = self
            .materialize_verified_archive(
                None,
                upload,
                &self.package_delivery_context(),
                &id,
                Some(&path),
            )
            .await
            .map_err(|_| anyhow::anyhow!("apps.invalid_archive"))?;
        let (source, snapshot, plan) =
            load_uploaded_plugin(PackageKind::App, "preview.verification_work", source, false)
                .await?;
        anyhow::ensure!(plan.tree_digest == expected, "apps.package_changed");
        super::package_delivery::prepare_cancellable(move |cancel| {
            let _keep_archive = source;
            publish_package_cancellable(&snapshot, &path, cancel)
        })
        .await
    }

    pub(in crate::message) async fn preview_agent_package(
        &self,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        upload: pioneer_crud::SkillUploadSessionRecord,
        target: Option<(&str, i64)>,
    ) -> Result<serde_json::Value, JsonRpcErrorResponse> {
        let request =
            RequestId::new(pioneer_protocol::generate_id(21)).expect("generated request identity");
        let workspace = &upload.workspace_id;
        let guard = if let Some((id, revision)) = target {
            let guard = self
                .acquire_plugin_mutation(workspace, id, revision)
                .await
                .map_err(|e| plugin_error(&request, native_plugin_error_code(&e)))?;
            if guard.parent.kind != PackageKind::App {
                return Err(plugin_error(&request, "plugins.not_found"));
            }
            Self::check_update_preview(&request, &guard)?;
            Some(guard)
        } else {
            None
        };
        let publication = match &guard {
            Some(guard) => Path::new(&guard.parent.package_path).with_file_name("package-next"),
            None => self
                .package_storage_root(workspace, PackageKind::App)
                .join("0".repeat(21))
                .join("package"),
        };
        let source = self
            .materialize_verified_archive(
                None,
                upload,
                &self.package_delivery_context(),
                &request,
                Some(&publication),
            )
            .await
            .map_err(|e| match e.error.message.as_str() {
                "apps.disk_capacity"
                | "apps.disk_capacity_unavailable"
                | "apps.package_root_too_long"
                | "package_delivery.busy" => e,
                _ => plugin_error(&request, "apps.invalid_archive"),
            })?;
        let (_source, candidate, plan) =
            load_uploaded_plugin(PackageKind::App, "preview.verification_work", source, false)
                .await
                .map_err(|e| package_parse_error(&request, e))?;
        if let Some(parent) = &guard
            && plan.presentation.name != parent.parent.name
        {
            return Err(plugin_error(&request, "apps.slug_immutable"));
        }
        let slug = plan.presentation.name.clone();
        let mut result = if let Some(guard) = guard {
            let current = guard
                .parent
                .app_manifest_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                .unwrap_or_default();
            let target = plan
                .app
                .as_ref()
                .map(|app| app.manifest.document())
                .ok_or_else(|| plugin_error(&request, "apps.invalid_manifest"))?;
            let changes = json!({
                "resources_changed":current["resources"]!=target["resources"],
                "previous_resources":current["resources"], "requested_resources":target["resources"],
                "runtime_changed":current["runtime"]!=target["runtime"],
                "unchanged":guard.parent.package_fingerprint==plan.tree_digest
            });
            let preview = self
                .compare_package_update(principal, &request, &guard, candidate, plan)
                .await?;
            let mut result = json!(preview);
            result["mode"] = json!("update");
            let access_changed = changes["resources_changed"] == true
                || preview.added.iter().any(|key| key.kind == "mcp");
            result["changes"] = changes;
            result["confirm_changes_required"] = json!(
                access_changed
                    || !preview.removed.is_empty()
                    || !preview.identity_resets.is_empty()
                    || !preview.authorization_changes.is_empty()
            );
            result["app_id"] = json!(guard.parent.id);
            result["expected_revision"] = json!(guard.parent.revision);
            result
        } else {
            json!({"mode":"install","package":upload_preview_response(&plan)})
        };
        result["slug"] = json!(slug);
        Ok(result)
    }
}
