use super::*;
use crate::message::apps::storage::{AppInstallAdmission, AppStorage};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{Read as _, Write as _};

#[derive(Clone, Serialize, Deserialize, Default)]
struct PackageAction {
    #[serde(default)]
    kind: String,
    children: Vec<ReservedChild>,
    #[serde(default)]
    target_fingerprint: String,
    #[serde(default)]
    restore_removed: bool,
    #[serde(default)]
    purge_data: bool,
    #[serde(default)]
    cleanup_refs: Vec<String>,
    #[serde(default)]
    source_upload_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    registry_origin: Option<AppRegistryIdentity>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    from_retained: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    retained_mcp: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    registry_previous: Option<RegistryPrevious>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    registry_secret_snapshot: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    activation_committed: bool,
}

#[derive(Clone, Serialize, Deserialize)]
struct RegistryPrevious {
    fingerprint: String,
    upload_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    components: Vec<pioneer_entity::package_component::Model>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    links_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    secrets_saved: bool,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(transparent)]
struct RegistrySecretSnapshot(BTreeMap<String, BTreeMap<String, Option<String>>>);

impl Drop for RegistrySecretSnapshot {
    fn drop(&mut self) {
        use zeroize::Zeroize as _;
        for value in self.0.values_mut().flat_map(BTreeMap::values_mut).flatten() {
            value.zeroize();
        }
    }
}

const REGISTRY_LINKS_FILE: &str = "registry-previous-components.json";
const MAX_REGISTRY_LINKS_BYTES: usize = 1024 * 1024;
pub(super) use pioneer_crud::REGISTRY_RETIRED_COMPONENT;

impl PackageAction {
    fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            matches!(
                self.kind.as_str(),
                "" | "install"
                    | "update"
                    | "retry"
                    | "remove"
                    | "retained"
                    | "rollback_registry"
                    | "registry_cleanup"
            ),
            "plugins.pending_invalid"
        );
        let mut keys = std::collections::BTreeSet::new();
        for child in &self.children {
            anyhow::ensure!(
                matches!(child.kind.as_str(), "skill" | "mcp")
                    && !child.key.is_empty()
                    && keys.insert((&child.kind, &child.key))
                    && (self.kind == "remove" || !child.id.is_empty()),
                "plugins.pending_invalid"
            );
        }
        Ok(())
    }
}
pub(in crate::message) fn retained_app(parent: &pioneer_crud::PackageRecord) -> bool {
    parent.kind == PackageKind::App
        && parent.state == "interrupted"
        && parent.pending_json.as_deref().is_some_and(|pending| {
            serde_json::from_str::<PackageAction>(pending)
                .is_ok_and(|action| action.kind == "retained" && action.validate().is_ok())
        })
}

fn mcp_config_fingerprint(server: &pioneer_packages::PackageMcpServer) -> String {
    // Match the previously verified authored connection before reusing a user's
    // native overrides. Presentation, timing and policy do not identify it.
    let mut config = server.config().clone();
    if let Some(fields) = config.as_object_mut() {
        for name in [
            "disabled",
            "enabled",
            "allow_implicit_invocation",
            "required",
            "startup_timeout_sec",
            "tool_timeout_sec",
        ] {
            fields.remove(name);
        }
    }
    hex::encode(Sha256::digest(
        serde_json::to_vec(&config).expect("JSON value"),
    ))
}

fn persist_registry_links(package: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    let dir = package.parent().context("plugins.package_unavailable")?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    file.persist(dir.join(REGISTRY_LINKS_FILE))?;
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

fn read_registry_links(
    package: &Path,
    expected: &str,
) -> anyhow::Result<Vec<pioneer_entity::package_component::Model>> {
    let file = std::fs::File::open(package.with_file_name(REGISTRY_LINKS_FILE))?;
    let mut bytes = Vec::new();
    file.take((MAX_REGISTRY_LINKS_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    anyhow::ensure!(
        bytes.len() <= MAX_REGISTRY_LINKS_BYTES,
        "plugins.pending_invalid"
    );
    verify_package_digest(&hex::encode(Sha256::digest(&bytes)), expected)?;
    Ok(serde_json::from_slice(&bytes)?)
}

fn key(component: &ComponentPlan) -> PluginComponentKey {
    let component = component_preview(component);
    PluginComponentKey {
        kind: component.kind,
        member_key: component.member_key,
    }
}
fn matches_key(component: &PluginComponentKey, kind: &str, member: &str) -> bool {
    component.kind == kind && component.member_key == member
}
fn installed_app_plan(
    snapshot: &Snapshot,
    architecture: &str,
    cancelled: impl Fn() -> bool,
) -> anyhow::Result<PackagePlan> {
    // Release staging prunes unused payloads. An installed tree is already
    // selected and its entire contents must match the persisted fingerprint.
    let app = pioneer_apps::load_for_architecture_cancellable(snapshot, architecture, cancelled)
        .map_err(|error| {
            if error.code == "unselected_entry" {
                anyhow::anyhow!("plugins.package_changed")
            } else {
                error.into()
            }
        })?;
    super::package_plan::source_app_plan(app)
}
pub(super) fn verified_package(
    parent: &pioneer_crud::PackageRecord,
    cancellation: &tokio_util::sync::CancellationToken,
    limits: pioneer_packages::Limits,
) -> anyhow::Result<(Snapshot, PackagePlan)> {
    installed_package(parent, cancellation, limits, &parent.package_fingerprint)
}

fn installed_package(
    parent: &pioneer_crud::PackageRecord,
    cancellation: &tokio_util::sync::CancellationToken,
    limits: pioneer_packages::Limits,
    expected: &str,
) -> anyhow::Result<(Snapshot, PackagePlan)> {
    let package = Path::new(&parent.package_path);
    let cancelled = || cancellation.is_cancelled();
    let (snapshot, plan) = if super::super::apps::dev::is_dev(parent) {
        let snapshot = Snapshot::capture(package, pioneer_apps::SOURCE_LIMITS, cancelled)?;
        let plan = super::package_plan::source_app_plan(pioneer_apps::load_source(&snapshot)?)?;
        (snapshot, plan)
    } else {
        let snapshot = capture_package(package, limits, parent.kind, cancelled)
            .map_err(|_| anyhow::anyhow!("plugins.package_unavailable"))?;
        let plan = if parent.kind == PackageKind::App {
            installed_app_plan(
                &snapshot,
                super::super::apps::architecture().unwrap_or("unsupported"),
                cancelled,
            )?
        } else {
            pioneer_plugins::load(&snapshot)
                .map_err(|_| anyhow::anyhow!("plugins.package_rejected"))?
                .into()
        };
        (snapshot, plan)
    };
    verify_package_digest(&plan.tree_digest, expected)?;
    Ok((snapshot, plan))
}

pub(in crate::message) fn dev_update_wait_reason(
    parent: &pioneer_crud::PackageRecord,
) -> Option<&str> {
    let code = parent.last_error.as_deref()?;
    if !super::super::apps::dev::is_dev(parent)
        || !parent.enabled
        || parent.state != "interrupted"
        || !AppStorage::install_should_retry(code)
    {
        return None;
    }
    let action: PackageAction = serde_json::from_str(parent.pending_json.as_deref()?).ok()?;
    (action.kind == "update" && action.source_upload_id.is_none()).then_some(code)
}

impl MessageProcessor {
    pub(in crate::message) async fn refresh_dev_app(
        &self,
        context: &RequestContext,
        parent: &pioneer_crud::PackageRecord,
        source: pioneer_apps::PreparedAppSource,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(super::super::apps::dev::is_dev(parent), "apps.not_dev");
        let guard = self
            .acquire_plugin_mutation(&parent.workspace_id, &parent.id, parent.revision)
            .await?;
        anyhow::ensure!(
            guard.parent.pending_json.is_none(),
            "apps.dev_mutation_pending"
        );
        anyhow::ensure!(
            source.package.manifest.slug() == parent.name,
            "apps.dev_slug_changed_remove_and_add"
        );
        let links = self.crud_store.list_plugin_components(&parent.id).await?;
        let children = source
            .package
            .components
            .iter()
            .map(|component| {
                let component = key(component);
                let id = links
                    .iter()
                    .find(|l| l.kind == component.kind && l.member_key == component.member_key)
                    .and_then(|l| l.skill_id.clone().or(l.mcp_installation_id.clone()))
                    .unwrap_or_else(|| pioneer_protocol::generate_id(21));
                ReservedChild {
                    kind: component.kind,
                    key: component.member_key,
                    id,
                }
            })
            .collect();
        let action = PackageAction {
            kind: "update".into(),
            children,
            target_fingerprint: source.package.tree_digest.clone(),
            ..Default::default()
        };
        let next = Path::new(&parent.package_path).with_file_name("package-next");
        let admission = self
            .try_app_install(&parent.workspace_id, app_install_key(parent))
            .await?;
        let writes = self
            .app_storage
            .reserve_package(
                None,
                &next,
                pioneer_apps::SOURCE_LIMITS,
                self.agent_manager.control_operation_deadline(),
            )
            .await?;
        let publication_space = writes.publication;
        let stage_admission = admission.clone();
        guard
            .fs(move |_| {
                let _admission = stage_admission;
                let _publication_space = publication_space;
                if next.exists() {
                    std::fs::remove_dir_all(&next)?;
                }
                publish_package(&source.snapshot, &next)?;
                Ok(())
            })
            .await?;
        let updated = self
            .crud_store
            .begin_plugin_mutation(
                &parent.workspace_id,
                &parent.id,
                parent.revision,
                "updating",
                parent.enabled,
                &serde_json::to_string(&action)?,
            )
            .await?;
        drop(guard);
        self.continue_dev_update(context, &updated, Some(admission))
            .await
    }

    pub(in crate::message) async fn continue_dev_update(
        &self,
        context: &RequestContext,
        parent: &pioneer_crud::PackageRecord,
        admission: Option<Arc<AppInstallAdmission>>,
    ) -> anyhow::Result<()> {
        let request = RequestId::new(pioneer_protocol::generate_id(21))?;
        let response = self
            .mutate_plugin_admitted(
                context,
                &request,
                PluginsMutateParams {
                    workspace_id: parent.workspace_id.clone(),
                    plugin_id: parent.id.clone(),
                    expected_revision: parent.revision,
                    intent: PluginManagementIntent::Continue,
                },
                admission,
                None,
            )
            .await
            .map_err(|e| anyhow::anyhow!("{}", e.error.message))?;
        let item = response.plugin.context("apps.dev_removed")?;
        if item.state == "interrupted"
            && let Some(code) = item
                .diagnostics
                .iter()
                .find_map(|diagnostic| AppStorage::capacity_error(&diagnostic.code))
        {
            anyhow::bail!(code);
        }
        anyhow::ensure!(item.state == "installed", "apps.dev_mutation_pending");
        Ok(())
    }

    pub(super) async fn preview_plugin_update(
        &self,
        context: &RequestContext,
        request: &RequestId,
        params: PluginsUpdatePreviewParams,
    ) -> Result<PluginsUpdatePreviewResponse, JsonRpcErrorResponse> {
        let guard = self
            .acquire_plugin_mutation(
                &params.workspace_id,
                &params.plugin_id,
                params.expected_revision,
            )
            .await
            .map_err(|error| plugin_error(request, native_plugin_error_code(&error)))?;
        if guard.parent.app_registry_origin_json.is_some() {
            return Err(plugin_error(request, "apps.registry_update_required"));
        }
        let retained = retained_app(&guard.parent);
        if (guard.parent.pending_json.is_some() && !retained) || guard.parent.state == "removing" {
            return Err(plugin_error(request, "plugins.use_continue_or_remove"));
        }
        let owner = AuthenticatedTransferOwner::from_request_context(context);
        {
            let _upload_lock = self.acquire_skill_upload_lock(&params.upload_id).await;
            self.revalidate_package_upload(
                &owner,
                &params.workspace_id,
                &params.upload_id,
                request,
                guard.parent.kind,
            )
            .await?;
        }
        let runtime = self.package_delivery_context();
        let source = self
            .materialize_uploaded_archive_source(
                &owner,
                &params.workspace_id,
                &params.upload_id,
                &runtime,
                request,
                guard.parent.kind.as_str(),
                Some(&Path::new(&guard.parent.package_path).with_file_name("package-next")),
                context.app_catalog_install_deadline(),
            )
            .await?;
        let (_source, candidate, plan) = load_uploaded_plugin(
            guard.parent.kind,
            "update_preview.verification_work",
            source,
            false,
        )
        .await
        .map_err(|error| package_parse_error(request, error))?;
        if retained {
            if plan.tree_digest != guard.parent.package_fingerprint {
                return Err(plugin_error(request, "plugins.fingerprint_changed"));
            }
            return Ok(PluginsUpdatePreviewResponse {
                package: upload_preview_response(&plan),
                supporting_files_changed: false,
                added: Vec::new(),
                updated: Vec::new(),
                removed: Vec::new(),
                identity_resets: Vec::new(),
                authorization_changes: Vec::new(),
            });
        }
        let (mut removed, mut authorization_changes, current_content) = self
            .plugin_update_changes(&guard, &plan)
            .await
            .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?;
        let disclosed = self
            .plugin_item(context, &guard.parent)
            .await
            .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?;
        removed.retain(|key| {
            disclosed
                .components
                .iter()
                .any(|component| matches_key(key, &component.kind, &component.member_key))
        });
        authorization_changes.retain(|key| {
            disclosed
                .components
                .iter()
                .any(|component| matches_key(key, &component.kind, &component.member_key))
        });
        let existing = self
            .crud_store
            .list_plugin_components(&guard.parent.id)
            .await
            .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?;
        let target = plan.components.iter().map(key).collect::<Vec<_>>();
        let added = target
            .into_iter()
            .filter(|key| {
                !existing
                    .iter()
                    .any(|link| matches_key(key, &link.kind, &link.member_key))
            })
            .collect();
        let candidate_plan = plan.clone();
        let (updated, supporting_files_changed) = guard
            .fs_prepare(move |_parent, _cancellation| {
                let (current, previous) = current_content;
                let (updated, supporting) =
                    package_content_changes(&current, &previous, &candidate, &candidate_plan);
                Ok((updated, supporting))
            })
            .await
            .map_err(|_| plugin_error(request, "plugins.package_changed"))?;
        let mut preview = PluginsUpdatePreviewResponse {
            supporting_files_changed,
            identity_resets: existing
                .iter()
                .filter(|link| {
                    link.diagnostic.as_deref() == Some("component_removed_for_update")
                        && plan.components.iter().any(|component| {
                            matches_key(&key(component), &link.kind, &link.member_key)
                        })
                })
                .map(|link| PluginComponentKey {
                    kind: link.kind.clone(),
                    member_key: link.member_key.clone(),
                })
                .collect(),
            added,
            updated,
            package: upload_preview_response(&plan),
            removed,
            authorization_changes,
        };
        let administrative =
            crate::authorization::AuthorizationService::new().role_disclosure_policy(
                context.principal().kind,
                context.principal().role_key.as_ref(),
            ) == Some(crate::authorization::RoleDisclosurePolicy::Administrative);
        let existing = existing
            .iter()
            .map(|link| PluginComponentKey {
                kind: link.kind.clone(),
                member_key: link.member_key.clone(),
            })
            .collect::<Vec<_>>();
        let visible = disclosed
            .components
            .iter()
            .map(|component| PluginComponentKey {
                kind: component.kind.clone(),
                member_key: component.member_key.clone(),
            })
            .collect::<Vec<_>>();
        disclose_update_preview(&mut preview, &existing, &visible, administrative);
        let _upload_lock = self.acquire_skill_upload_lock(&params.upload_id).await;
        self.revalidate_package_upload(
            &owner,
            &params.workspace_id,
            &params.upload_id,
            request,
            guard.parent.kind,
        )
        .await?;
        Ok(preview)
    }
    async fn plugin_update_changes(
        &self,
        guard: &PluginMutationGuard,
        plan: &PackagePlan,
    ) -> anyhow::Result<(
        Vec<PluginComponentKey>,
        Vec<PluginComponentKey>,
        (Snapshot, PackagePlan),
    )> {
        anyhow::ensure!(
            plan.kind == guard.parent.kind
                && (plan.kind != PackageKind::App || plan.presentation.name == guard.parent.name),
            "apps.slug_immutable"
        );
        let links = self
            .crud_store
            .list_plugin_components(&guard.parent.id)
            .await?;
        let target = plan.components.iter().map(key).collect::<Vec<_>>();
        let removed = links
            .iter()
            .filter(|link| {
                !target
                    .iter()
                    .any(|key| matches_key(key, &link.kind, &link.member_key))
            })
            .map(|link| PluginComponentKey {
                kind: link.kind.clone(),
                member_key: link.member_key.clone(),
            })
            .collect();
        let limits = guard.limits;
        let (snapshot, previous) = guard
            .fs_prepare(move |parent, cancellation| verified_package(parent, cancellation, limits))
            .await?;
        let mut authorization_changes = Vec::new();
        for component in &plan.components {
            if let ComponentPlan::Mcp { member_key, server } = component {
                if previous
                    .components
                    .iter()
                    .find_map(|previous| match previous {
                        ComponentPlan::Mcp {
                            member_key: old,
                            server,
                        } if old == member_key => Some(server),
                        _ => None,
                    })
                    .is_some_and(|old| {
                        serde_json::to_value(old).ok() != serde_json::to_value(server).ok()
                    })
                {
                    authorization_changes.push(key(component));
                }
            }
        }
        Ok((removed, authorization_changes, (snapshot, previous)))
    }
    pub(in crate::message) async fn mutate_plugin(
        &self,
        context: &RequestContext,
        request: &RequestId,
        params: PluginsMutateParams,
    ) -> Result<PluginsMutationResponse, JsonRpcErrorResponse> {
        self.mutate_plugin_admitted(context, request, params, None, None)
            .await
    }

    pub(super) async fn update_from_registry(
        &self,
        context: &RequestContext,
        request: &RequestId,
        workspace: &str,
        upload_id: &str,
        slug: &str,
        release: &AppRegistryRelease,
        target: AppPreviewTarget,
        confirm_changes: bool,
        admission: Arc<AppInstallAdmission>,
    ) -> Result<PluginItem, JsonRpcErrorResponse> {
        let response = self
            .mutate_plugin_admitted(
                context,
                request,
                PluginsMutateParams {
                    workspace_id: workspace.into(),
                    plugin_id: target.app_id,
                    expected_revision: target.expected_revision,
                    intent: PluginManagementIntent::Update {
                        upload_id: upload_id.into(),
                        expected_fingerprint: String::new(),
                        confirm_changes,
                    },
                },
                Some(admission),
                Some((slug, release)),
            )
            .await?;
        response
            .plugin
            .ok_or_else(|| plugin_error(request, "apps.registry_installation_changed"))
    }

    fn mutate_plugin_admitted<'a>(
        &'a self,
        context: &'a RequestContext,
        request: &'a RequestId,
        params: PluginsMutateParams,
        app_install: Option<Arc<AppInstallAdmission>>,
        registry_release: Option<(&'a str, &'a AppRegistryRelease)>,
    ) -> futures_util::future::BoxFuture<'a, Result<PluginsMutationResponse, JsonRpcErrorResponse>>
    {
        // Keep package staging and native lifecycle state out of the enclosing
        // RPC futures, including their debug-build poll and construction frames.
        Box::pin(self.run_plugin_mutation(context, request, params, app_install, registry_release))
    }

    async fn run_plugin_mutation(
        &self,
        context: &RequestContext,
        request: &RequestId,
        params: PluginsMutateParams,
        mut app_install: Option<Arc<AppInstallAdmission>>,
        registry_release: Option<(&str, &AppRegistryRelease)>,
    ) -> Result<PluginsMutationResponse, JsonRpcErrorResponse> {
        let current = self
            .crud_store
            .find_package_installation(&params.plugin_id)
            .await
            .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?;
        if current
            .as_ref()
            .is_none_or(|parent| parent.workspace_id != params.workspace_id)
            && matches!(&params.intent, PluginManagementIntent::Remove { .. })
        {
            return Ok(PluginsMutationResponse {
                plugin: None,
                removed: true,
            });
        }
        if let (
            Some(parent),
            PluginManagementIntent::Update {
                upload_id,
                expected_fingerprint,
                ..
            },
        ) = (&current, &params.intent)
        {
            if parent.workspace_id == params.workspace_id
                && params.expected_revision > 0
                && params.expected_revision <= parent.revision
            {
                let pending: Option<serde_json::Value> = parent
                    .pending_json
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()
                    .map_err(|_| plugin_error(request, "plugins.pending_invalid"))?;
                let same_pending = pending.as_ref().is_some_and(|pending| {
                    pending.get("kind").and_then(serde_json::Value::as_str) == Some("update")
                        && pending
                            .get("source_upload_id")
                            .and_then(serde_json::Value::as_str)
                            == Some(upload_id.as_str())
                        && pending
                            .get("target_fingerprint")
                            .and_then(serde_json::Value::as_str)
                            == Some(expected_fingerprint.as_str())
                });
                if same_pending
                    || (parent.source_upload_id == *upload_id
                        && parent.package_fingerprint == *expected_fingerprint
                        && parent.pending_json.is_none())
                {
                    return Ok(PluginsMutationResponse {
                        plugin: Some(
                            self.plugin_item(context, parent)
                                .await
                                .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?,
                        ),
                        removed: false,
                    });
                }
            }
        }
        let mut guard = self
            .acquire_plugin_mutation(
                &params.workspace_id,
                &params.plugin_id,
                params.expected_revision,
            )
            .await
            .map_err(|error| plugin_error(request, native_plugin_error_code(&error)))?;
        if guard.parent.kind == PackageKind::App
            && app_install.is_none()
            && matches!(
                &params.intent,
                PluginManagementIntent::Update { .. }
                    | PluginManagementIntent::Continue
                    | PluginManagementIntent::Retry { .. }
            )
        {
            app_install = Some(
                self.try_app_install(&guard.parent.workspace_id, app_install_key(&guard.parent))
                    .await
                    .map_err(|error| plugin_error(request, AppStorage::error_code(&error)))?,
            );
        }
        let before = guard.parent.pending_json.clone();
        let mut action = match params.intent {
            PluginManagementIntent::Update {
                upload_id,
                expected_fingerprint,
                confirm_changes,
            } => {
                let retained = retained_app(&guard.parent);
                if (before.is_some() && !retained) || guard.parent.state == "removing" {
                    return Err(plugin_error(request, "plugins.use_continue_or_remove"));
                }
                if super::super::apps::dev::is_dev(&guard.parent) {
                    return Err(plugin_error(request, "apps.dev_use_source"));
                }
                if let Some((slug, release)) = registry_release {
                    let same_origin =
                        guard
                            .parent
                            .app_registry_origin_json
                            .as_deref()
                            .map(|value| {
                                serde_json::from_str::<AppRegistryIdentity>(value)
                                    .is_ok_and(|origin| origin == release.identity)
                            });
                    if guard.parent.kind != PackageKind::App
                        || guard.parent.name != slug
                        || same_origin == Some(false)
                        || (same_origin.is_none() && !confirm_changes)
                    {
                        return Err(plugin_error(request, "apps.registry_installation_changed"));
                    }
                } else if guard.parent.app_registry_origin_json.is_some() {
                    return Err(plugin_error(request, "apps.registry_update_required"));
                }
                let owner = AuthenticatedTransferOwner::from_request_context(context);
                {
                    let _upload_lock = self.acquire_skill_upload_lock(&upload_id).await;
                    self.revalidate_package_upload(
                        &owner,
                        &params.workspace_id,
                        &upload_id,
                        request,
                        guard.parent.kind,
                    )
                    .await?;
                }
                let runtime = self.package_delivery_context();
                let source = self
                    .materialize_uploaded_archive_source(
                        &owner,
                        &params.workspace_id,
                        &upload_id,
                        &runtime,
                        request,
                        guard.parent.kind.as_str(),
                        Some(&Path::new(&guard.parent.package_path).with_file_name("package-next")),
                        context.app_catalog_install_deadline(),
                    )
                    .await?;
                let (mut source, snapshot, plan) = load_uploaded_plugin(
                    guard.parent.kind,
                    "update.verification_work",
                    source,
                    registry_release.is_some(),
                )
                .await
                .map_err(|error| package_parse_error(request, error))?;
                if let Some((slug, release)) = registry_release {
                    validate_registry_package(request, slug, release, &source, &plan)?;
                } else if plan.tree_digest != expected_fingerprint
                    || (retained && plan.tree_digest != guard.parent.package_fingerprint)
                {
                    return Err(plugin_error(request, "plugins.fingerprint_changed"));
                }
                let (removed, auth) = if retained {
                    (Vec::new(), Vec::new())
                } else {
                    let (removed, auth, _) = self
                        .plugin_update_changes(&guard, &plan)
                        .await
                        .map_err(|_| plugin_error(request, "plugins.package_changed"))?;
                    (removed, auth)
                };
                let links = self
                    .crud_store
                    .list_plugin_components(&guard.parent.id)
                    .await
                    .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?;
                let identity_resets = links.iter().any(|link| {
                    link.diagnostic.as_deref() == Some("component_removed_for_update")
                        && plan.components.iter().any(|component| {
                            matches_key(&key(component), &link.kind, &link.member_key)
                        })
                });
                if !confirm_changes
                    && !retained
                    && (!removed.is_empty() || !auth.is_empty() || identity_resets)
                {
                    return Err(plugin_error(request, "plugins.confirm_changes"));
                }
                let retained_mcp = before
                    .as_deref()
                    .and_then(|pending| serde_json::from_str::<PackageAction>(pending).ok())
                    .map(|action| action.retained_mcp)
                    .unwrap_or_default();
                // Matching app ID/workspace alone does not grant a newly
                // adopted publisher the previous native connection.
                let same_publisher =
                    registry_release.is_none() || guard.parent.app_registry_origin_json.is_some();
                let children = plan
                    .components
                    .iter()
                    .map(|component| {
                        let reuse = match component {
                            ComponentPlan::Mcp { member_key, server } if retained => {
                                same_publisher
                                    && retained_mcp.get(member_key).is_some_and(|previous| {
                                        *previous == mcp_config_fingerprint(server)
                                    })
                            }
                            _ => true,
                        };
                        let component = key(component);
                        let id = links
                            .iter()
                            .find(|link| {
                                reuse && matches_key(&component, &link.kind, &link.member_key)
                            })
                            .and_then(|link| {
                                link.skill_id
                                    .clone()
                                    .or_else(|| link.mcp_installation_id.clone())
                            })
                            .unwrap_or_else(|| pioneer_protocol::generate_id(21));
                        ReservedChild {
                            kind: component.kind,
                            key: component.member_key,
                            id,
                        }
                    })
                    .collect();
                let mut registry_previous = None;
                let registry_links = if registry_release.is_some() && !retained {
                    let bytes = serde_json::to_vec(&links)
                        .map_err(|_| plugin_error(request, "plugins.plan_too_large"))?;
                    if bytes.len() > MAX_REGISTRY_LINKS_BYTES {
                        return Err(plugin_error(request, "plugins.plan_too_large"));
                    }
                    registry_previous = Some(RegistryPrevious {
                        fingerprint: guard.parent.package_fingerprint.clone(),
                        upload_id: guard.parent.source_upload_id.clone(),
                        components: Vec::new(),
                        links_sha256: Some(hex::encode(Sha256::digest(&bytes))),
                        secrets_saved: false,
                    });
                    Some(bytes)
                } else {
                    None
                };
                let package = Path::new(&guard.parent.package_path);
                let next = package.with_file_name("package-next");
                let staged = next.clone();
                let limits = snapshot.limits();
                let expected = plan.tree_digest.clone();
                let kind = guard.parent.kind;
                let stage_admission = app_install.clone();
                let publication_space = source.publication_space.take();
                let source_cleanup = source.cleanup.clone();
                guard
                    .fs(move |_| {
                        let _app_install = stage_admission;
                        let _publication_space = publication_space;
                        let _source_cleanup = source_cleanup;
                        if staged.exists() {
                            std::fs::remove_dir_all(&staged)?;
                        }
                        let backup = staged.with_file_name("package-backup");
                        if backup.exists() {
                            std::fs::remove_dir_all(backup)?;
                        }
                        publish_package(&snapshot, &staged)?;
                        let copy = if kind == PackageKind::App {
                            Snapshot::capture_file_backed(&staged, limits, |_| false, || false)?
                        } else {
                            Snapshot::capture(&staged, limits, || false)?
                        };
                        verify_package_digest(&copy.checked_tree_digest()?, &expected)?;
                        if let Some(bytes) = registry_links {
                            persist_registry_links(&staged, &bytes)?;
                        }
                        Ok(())
                    })
                    .await
                    .map_err(|_| plugin_error(request, "plugins.staging_failed"))?;
                let action = PackageAction {
                    kind: "update".into(),
                    source_upload_id: Some(upload_id.clone()),
                    registry_origin: registry_release.map(|(_, release)| release.identity.clone()),
                    from_retained: retained,
                    registry_secret_snapshot: registry_previous
                        .as_ref()
                        .map(|_| format!("plugin_secret_{}", pioneer_protocol::generate_id(21))),
                    registry_previous,
                    children,
                    target_fingerprint: plan.tree_digest.clone(),
                    ..Default::default()
                };
                let pending = serde_json::to_string(&action)
                    .map_err(|_| plugin_error(request, "plugins.plan_too_large"))?;
                let _upload_lock = self.acquire_skill_upload_lock(&upload_id).await;
                self.revalidate_package_upload(
                    &owner,
                    &params.workspace_id,
                    &upload_id,
                    request,
                    guard.parent.kind,
                )
                .await?;
                let begin = self
                    .crud_store
                    .begin_plugin_package_update(
                        &params.workspace_id,
                        &params.plugin_id,
                        params.expected_revision,
                        &pending,
                        &upload_id,
                        context.connection_id(),
                        now_timestamp_secs(),
                        before.as_deref(),
                    )
                    .await;
                match begin {
                    Ok(parent) => {
                        guard.parent = parent;
                        let payload = source.upload.clone();
                        let _ = guard
                            .fs(move |_| {
                                super::super::package_delivery::upload::cleanup_consumed_payload(
                                    &payload,
                                )
                            })
                            .await;
                    }
                    Err(_) => {
                        // The writer may have committed before cancellation. Retain
                        // staged files unless a reread proves that no plan owns them.
                        if self
                            .crud_store
                            .find_package_installation(&params.plugin_id)
                            .await
                            .ok()
                            .flatten()
                            .is_some_and(|parent| parent.pending_json.is_none())
                        {
                            let abandoned = next.clone();
                            let _ = guard
                                .fs(move |_| {
                                    let _ = std::fs::remove_dir_all(abandoned);
                                    Ok(())
                                })
                                .await;
                        }
                        return Err(plugin_error(request, "plugins.stale_or_upload_unavailable"));
                    }
                }
                action
            }
            PluginManagementIntent::Retry {
                mut components,
                restore_removed,
            } => {
                if before.is_some() {
                    return Err(plugin_error(request, "plugins.use_continue"));
                }
                let links = self
                    .crud_store
                    .list_plugin_components(&guard.parent.id)
                    .await
                    .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?;
                if components.is_empty() {
                    if restore_removed {
                        return Err(plugin_error(request, "plugins.explicit_restore_required"));
                    }
                    components = links
                        .iter()
                        .filter(|link| link.status == "failed")
                        .map(|link| PluginComponentKey {
                            kind: link.kind.clone(),
                            member_key: link.member_key.clone(),
                        })
                        .collect();
                    if components.is_empty() {
                        let parent = guard.parent();
                        if parent.kind == PackageKind::App
                            && parent.enabled
                            && parent.state == "installed"
                            && self.app_has_suspended_revision(parent).await
                            && !self
                                .mcp_service
                                .app_initial_catalogs_available(&self.crud_store, parent)
                                .await
                                .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?
                        {
                            // Explicit recovery for an App whose MCP catalogue
                            // never became available before its idle unload.
                            self.start_committed_app(&guard).await;
                            return Ok(PluginsMutationResponse {
                                plugin: Some(self.plugin_item(context, parent).await.map_err(
                                    |_| plugin_error(request, "plugins.inventory_failed"),
                                )?),
                                removed: false,
                            });
                        }
                        return Err(plugin_error(request, "plugins.no_failed_components"));
                    }
                }
                let mut unique = std::collections::BTreeSet::new();
                let mut children = Vec::new();
                for component in components {
                    if !unique.insert((component.kind.clone(), component.member_key.clone())) {
                        return Err(plugin_error(request, "plugins.invalid_request"));
                    }
                    let link = links
                        .iter()
                        .find(|link| matches_key(&component, &link.kind, &link.member_key))
                        .filter(|link| {
                            link.status == "failed"
                                || (restore_removed && link.status == "removed_by_user")
                        })
                        .ok_or_else(|| plugin_error(request, "plugins.component_not_retryable"))?;
                    children.push(ReservedChild {
                        kind: component.kind,
                        key: component.member_key,
                        id: link
                            .skill_id
                            .clone()
                            .or(link.mcp_installation_id.clone())
                            .unwrap_or_else(|| pioneer_protocol::generate_id(21)),
                    });
                }
                let limits = guard.limits;
                guard
                    .fs_prepare(move |parent, cancellation| {
                        verified_package(parent, cancellation, limits)
                    })
                    .await
                    .map_err(|_| plugin_error(request, "plugins.package_changed"))?;
                let action = PackageAction {
                    kind: "retry".into(),
                    children,
                    target_fingerprint: guard.parent.package_fingerprint.clone(),
                    restore_removed,
                    ..Default::default()
                };
                let pending = serde_json::to_string(&action)
                    .map_err(|_| plugin_error(request, "plugins.plan_too_large"))?;
                guard.parent = self
                    .crud_store
                    .begin_plugin_mutation(
                        &params.workspace_id,
                        &params.plugin_id,
                        params.expected_revision,
                        "updating",
                        guard.parent.enabled,
                        &pending,
                    )
                    .await
                    .map_err(|_| plugin_error(request, "plugins.stale"))?;
                action
            }
            PluginManagementIntent::Continue => {
                let pending = before
                    .as_deref()
                    .ok_or_else(|| plugin_error(request, "plugins.no_pending_action"))?;
                let value: serde_json::Value = serde_json::from_str(pending)
                    .map_err(|_| plugin_error(request, "plugins.pending_invalid"))?;
                if matches!(
                    value.get("kind").and_then(serde_json::Value::as_str),
                    Some("native" | "set_enabled")
                ) {
                    return self
                        .continue_native_plugin_action(context, request, guard, value)
                        .await;
                }
                let mut action: PackageAction = serde_json::from_str(pending)
                    .map_err(|_| plugin_error(request, "plugins.pending_invalid"))?;
                if action.kind == "retained" {
                    if guard.parent.state != "removing" {
                        return Err(plugin_error(request, "plugins.fresh_package_required"));
                    }
                    // Compatibility with a removal interrupted before the
                    // retained plan and state were published together.
                    action.kind = "remove".into();
                }
                if action.kind.is_empty() {
                    action.kind = "install".into();
                    action.target_fingerprint = guard.parent.package_fingerprint.clone();
                }
                action
                    .validate()
                    .map_err(|_| plugin_error(request, "plugins.pending_invalid"))?;
                if !guard.parent.registry_cleanup_pending() {
                    guard.parent = self
                        .crud_store
                        .resume_plugin_mutation(
                            &params.workspace_id,
                            &params.plugin_id,
                            params.expected_revision,
                            pending,
                            &serde_json::to_string(&action).unwrap(),
                            if action.kind == "remove" {
                                "removing"
                            } else {
                                "updating"
                            },
                        )
                        .await
                        .map_err(|_| plugin_error(request, "plugins.stale"))?;
                }
                action
            }
            PluginManagementIntent::Remove { purge_data } => {
                let purge_data = purge_data || super::super::apps::dev::is_dev(&guard.parent);
                let retained_mcp = if guard.parent.kind != PackageKind::App || purge_data {
                    BTreeMap::new()
                } else if let Some(pending) = before.as_deref()
                    && !guard.parent.registry_cleanup_pending()
                {
                    serde_json::from_str::<PackageAction>(pending)
                        .ok()
                        .filter(|action| matches!(action.kind.as_str(), "remove" | "retained"))
                        .map(|action| action.retained_mcp)
                        .unwrap_or_default()
                } else {
                    let limits = guard.limits;
                    guard
                        .fs_prepare(move |parent, cancellation| {
                            let (_, plan) = verified_package(parent, cancellation, limits)?;
                            Ok(plan
                                .components
                                .iter()
                                .filter_map(|component| match component {
                                    ComponentPlan::Mcp { member_key, server } => {
                                        Some((member_key.clone(), mcp_config_fingerprint(server)))
                                    }
                                    _ => None,
                                })
                                .collect())
                        })
                        .await
                        .unwrap_or_default()
                };
                let action = PackageAction {
                    kind: "remove".into(),
                    purge_data,
                    retained_mcp,
                    ..Default::default()
                };
                let mut value = serde_json::to_value(&action).unwrap();
                if let Some(before) = before.as_deref() {
                    let old: serde_json::Value = serde_json::from_str(before)
                        .map_err(|_| plugin_error(request, "plugins.pending_invalid"))?;
                    // Retain uncertain credential cleanup when converting an
                    // interrupted edit to Remove. Never keep previous plans.
                    let mut refs = old
                        .get("cleanup_refs")
                        .and_then(serde_json::Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    refs.extend(old.get("registry_secret_snapshot").cloned());
                    value["cleanup_refs"] = json!(refs);
                    let pending = serde_json::to_string(&value).unwrap();
                    guard.parent = self
                        .crud_store
                        .resume_plugin_mutation(
                            &params.workspace_id,
                            &params.plugin_id,
                            params.expected_revision,
                            before,
                            &pending,
                            "removing",
                        )
                        .await
                        .map_err(|_| plugin_error(request, "plugins.stale"))?;
                } else {
                    guard.parent = self
                        .crud_store
                        .begin_plugin_mutation(
                            &params.workspace_id,
                            &params.plugin_id,
                            params.expected_revision,
                            "removing",
                            guard.parent.enabled,
                            &serde_json::to_string(&value).unwrap(),
                        )
                        .await
                        .map_err(|_| plugin_error(request, "plugins.stale"))?;
                }
                action
            }
        };
        action
            .validate()
            .map_err(|_| plugin_error(request, "plugins.pending_invalid"))?;
        self.publish_plugin_changed(&guard.parent).await;
        let deadline = self.agent_manager.control_operation_deadline();
        // Forward activation and recovery can both await the full native
        // installer. Keep those large states off the request's poll stack.
        let result = Box::pin(async {
            if !guard.parent.registry_cleanup_pending() {
                self.stop_plugin_execution(&guard, deadline).await?;
            }
            self.cleanup_pending_refs(&guard).await?;
            self.stage_registry_secrets(&guard, &mut action).await?;
            if action.kind == "rollback_registry" {
                Box::pin(self.restore_registry_package(
                    context,
                    request,
                    &guard,
                    &action,
                    &app_install,
                ))
                .await?;
                return Ok(false);
            }
            if action.kind == "remove" {
                let purge_native = action.purge_data || guard.parent.kind != PackageKind::App;
                let links = self
                    .crud_store
                    .list_plugin_components(&guard.parent.id)
                    .await?;
                for link in links {
                    let retired = link.diagnostic.as_deref() == Some(REGISTRY_RETIRED_COMPONENT);
                    if purge_native || retired {
                        self.remove_plugin_component(context, request, &guard, &link)
                            .await?;
                    }
                    if retired {
                        self.crud_store
                            .forget_plugin_component(
                                &guard.parent.id,
                                guard.parent.revision,
                                &link.kind,
                                &link.member_key,
                            )
                            .await?;
                    }
                }
                // Only Gateway-owned package/staging paths are removed. Data is
                // retained by default and only this parent's host data is purged.
                let purge_data = action.purge_data;
                guard
                    .fs(move |parent| {
                        let package = Path::new(&parent.package_path);
                        for path in [
                            package.to_path_buf(),
                            package.with_file_name("package-next"),
                            package.with_file_name("package-backup"),
                        ] {
                            if path.exists() {
                                std::fs::remove_dir_all(path)?;
                            }
                        }
                        let journal = package.with_file_name(REGISTRY_LINKS_FILE);
                        if journal.exists() {
                            std::fs::remove_file(journal)?;
                        }
                        if purge_data && Path::new(&parent.data_path).exists() {
                            std::fs::remove_dir_all(&parent.data_path)?;
                        }
                        if purge_data && super::super::apps::dev::is_dev(parent) {
                            let root = package.parent().context("apps.dev_invalid_storage")?;
                            match std::fs::remove_file(root.join("dev.json")) {
                                Ok(()) => {}
                                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                                Err(error) => return Err(error.into()),
                            }
                            // Known resources only; never follow the source project.
                            match std::fs::remove_dir(root) {
                                Ok(()) => {}
                                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                                Err(error) => return Err(error.into()),
                            }
                        }
                        Ok(())
                    })
                    .await?;
                if action.purge_data {
                    self.crud_store
                        .delete_plugin_parent(&guard.parent.id, guard.parent.revision)
                        .await?;
                    if guard.parent.kind == PackageKind::App
                        && !self
                            .app_auto_unload_enabled(&guard.parent.workspace_id, &guard.parent.id)
                        && self
                            .persist_app_auto_unload(
                                &guard.parent.workspace_id,
                                &guard.parent.id,
                                true,
                            )
                            .await
                            .is_err()
                    {
                        tracing::warn!("Failed to remove a deleted App's idle policy");
                    }
                } else {
                    // Keep an addressable, execution-fenced owner for data. A
                    // fresh package update on this exact ID restores it; Remove
                    // with purge explicitly deletes it. Never match by name.
                    let retained = PackageAction {
                        kind: "retained".into(),
                        retained_mcp: action.retained_mcp.clone(),
                        ..Default::default()
                    };
                    self.crud_store
                        .interrupt_plugin_mutation(
                            &guard.parent.id,
                            guard.parent.revision,
                            &serde_json::to_string(&retained)?,
                            "plugins.data_retained",
                        )
                        .await?;
                }
                self.mcp_service
                    .reload_workspace(&guard.parent.workspace_id)
                    .await?;
                return Ok::<_, anyhow::Error>(true);
            }
            let fs_action = action.clone();
            let limits = guard.limits;
            let fs_admission = app_install.clone();
            let plan = guard
                .fs(move |parent| {
                    let _app_install = fs_admission;
                    let package = Path::new(&parent.package_path);
                    if fs_action.kind == "update" {
                        if fs_action.from_retained
                            && !package.exists()
                            && package.with_file_name("package-next").exists()
                        {
                            std::fs::rename(package.with_file_name("package-next"), package)?;
                        } else {
                            swap_package_after_stop(package)?;
                        }
                    }
                    let (_, plan) = installed_package(
                        parent,
                        &tokio_util::sync::CancellationToken::new(),
                        limits,
                        &fs_action.target_fingerprint,
                    )?;
                    Ok(plan)
                })
                .await?;
            let mut needs_cleanup = action.kind == "registry_cleanup";
            if action.kind == "update" {
                let links = self
                    .crud_store
                    .list_plugin_components(&guard.parent.id)
                    .await?;
                let mut obsolete: Vec<_> = links
                    .into_iter()
                    .filter(|link| {
                        let child = action
                            .children
                            .iter()
                            .find(|child| child.kind == link.kind && child.key == link.member_key);
                        child.is_none_or(|child| {
                            action.from_retained
                                && link
                                    .mcp_installation_id
                                    .as_ref()
                                    .is_some_and(|id| id != &child.id)
                        })
                    })
                    .collect();
                if action.registry_previous.is_some() {
                    // The previous native objects remain owned and fenced
                    // until successful activation reaches the cleanup checkpoint.
                    needs_cleanup =
                        !obsolete.is_empty() || action.registry_secret_snapshot.is_some();
                    for link in &mut obsolete {
                        link.status = "invalid".into();
                        link.diagnostic = Some(REGISTRY_RETIRED_COMPONENT.into());
                    }
                    self.crud_store
                        .reconcile_app_components(
                            &guard.parent.id,
                            guard.parent.revision,
                            &obsolete,
                        )
                        .await?;
                } else {
                    for link in obsolete {
                        self.remove_plugin_component(context, request, &guard, &link)
                            .await?;
                        self.crud_store
                            .forget_plugin_component(
                                &guard.parent.id,
                                guard.parent.revision,
                                &link.kind,
                                &link.member_key,
                            )
                            .await?;
                    }
                }
                if let Some(app) = &plan.app {
                    let metadata = pioneer_crud::PreparedAppMetadata::from_package(app)?;
                    self.crud_store
                        .publish_app_package(
                            &guard.parent.id,
                            guard.parent.revision,
                            action.source_upload_id.as_deref(),
                            &metadata,
                        )
                        .await?;
                } else {
                    self.crud_store
                        .publish_plugin_package_with_metadata(
                            &guard.parent.id,
                            guard.parent.revision,
                            &plan.presentation.name,
                            plan.presentation.version.as_deref(),
                            &action.target_fingerprint,
                            action.source_upload_id.as_deref(),
                            Some(&plan.presentation.metadata),
                        )
                        .await?;
                }
            }
            if action.kind != "registry_cleanup" {
                Box::pin(self.apply_plugin_components(
                    context,
                    request,
                    &guard,
                    &action,
                    &plan,
                    &app_install,
                ))
                .await?;
                self.crud_store
                    .prepare_plugin_reload(&guard.parent.id, guard.parent.revision)
                    .await?;
                self.mcp_service.reload_after_plugin_change(&guard).await?;
            }
            if needs_cleanup {
                if !guard.parent.registry_cleanup_pending() {
                    let current = self
                        .crud_store
                        .find_package_installation(&guard.parent.id)
                        .await?
                        .context("plugins.not_found")?;
                    // Legacy cleanup plans have already passed the first reload.
                    if current.state != "installed" {
                        self.crud_store
                            .prepare_plugin_reload(&current.id, current.revision)
                            .await?;
                    }
                    let cleanup = PackageAction {
                        kind: "registry_cleanup".into(),
                        registry_previous: None,
                        activation_committed: true,
                        ..action.clone()
                    };
                    // Publish the new origin and active revision together with
                    // the remaining retirement work, before removing any native
                    // object which is still needed for rollback.
                    self.crud_store
                        .commit_registry_activation(
                            &current.id,
                            current.revision,
                            current
                                .pending_json
                                .as_deref()
                                .context("plugins.pending_missing")?,
                            &serde_json::to_string(&cleanup)?,
                            serde_json::to_string(&public_diagnostics(&plan))?,
                            action
                                .registry_origin
                                .as_ref()
                                .context("plugins.pending_invalid")?,
                        )
                        .await?;
                    guard.parent = self
                        .crud_store
                        .find_package_installation(&current.id)
                        .await?
                        .context("plugins.not_found")?;
                }
                self.cleanup_registry_secrets(&guard, &action).await?;
                for link in self
                    .crud_store
                    .list_plugin_components(&guard.parent.id)
                    .await?
                {
                    if link.diagnostic.as_deref() != Some(REGISTRY_RETIRED_COMPONENT) {
                        continue;
                    }
                    self.remove_plugin_component(context, request, &guard, &link)
                        .await?;
                    self.crud_store
                        .forget_plugin_component(
                            &guard.parent.id,
                            guard.parent.revision,
                            &link.kind,
                            &link.member_key,
                        )
                        .await?;
                }
            }
            self.crud_store
                .finish_plugin_mutation_with_origin(
                    &guard.parent.id,
                    guard.parent.revision,
                    "installed",
                    Some(serde_json::to_string(&public_diagnostics(&plan))?),
                    action.registry_origin.as_ref(),
                )
                .await?;
            self.discard_registry_secret_snapshot(&action);
            let cleanup_admission = app_install.clone();
            let _ = guard
                .fs(move |parent| {
                    let _app_install = cleanup_admission;
                    let next = Path::new(&parent.package_path).with_file_name("package-next");
                    if next.exists() {
                        std::fs::remove_dir_all(next)?;
                    }
                    let backup = Path::new(&parent.package_path).with_file_name("package-backup");
                    if backup.exists() {
                        std::fs::remove_dir_all(backup)?;
                    }
                    let journal =
                        Path::new(&parent.package_path).with_file_name(REGISTRY_LINKS_FILE);
                    if journal.exists() {
                        std::fs::remove_file(journal)?;
                    }
                    Ok(())
                })
                .await;
            Ok(false)
        })
        .await;
        if let Err(activation) = &result
            && action.kind == "update"
            && action.registry_previous.is_some()
            && let Ok(Some(current)) = self
                .crud_store
                .find_package_installation(&guard.parent.id)
                .await
            && let Some(pending) = current.pending_json.as_deref()
            && let Ok(mut rollback) = serde_json::from_str::<PackageAction>(pending)
            && rollback.kind == "update"
        {
            // A failed final write can already have committed. Only replace the
            // still-pending revision, and persist rollback before touching files.
            rollback.kind = "rollback_registry".into();
            rollback.registry_origin = None;
            if let Ok(parent) = self
                .crud_store
                .resume_plugin_mutation(
                    &current.workspace_id,
                    &current.id,
                    guard.parent.revision,
                    pending,
                    &serde_json::to_string(&rollback).expect("serializable recovery plan"),
                    "updating",
                )
                .await
            {
                guard.parent = parent;
                let deadline = self.agent_manager.control_operation_deadline();
                if Box::pin(self.stop_plugin_execution(&guard, deadline))
                    .await
                    .is_ok()
                    && Box::pin(self.restore_registry_package(
                        context,
                        request,
                        &guard,
                        &rollback,
                        &app_install,
                    ))
                    .await
                    .is_ok()
                {
                    if let Ok(Some(parent)) = self
                        .crud_store
                        .find_package_installation(&guard.parent.id)
                        .await
                    {
                        self.publish_plugin_changed(&parent).await;
                    }
                    let code = if activation.to_string() == "apps.registry_oauth_identity_change" {
                        "apps.registry_oauth_identity_change"
                    } else {
                        "apps.registry_previous_restored"
                    };
                    return Err(plugin_error(request, code));
                }
            }
        }
        if result.is_err() {
            if let Some(current) = self
                .crud_store
                .find_package_installation(&guard.parent.id)
                .await
                .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?
            {
                if current.pending_json.is_some() && !current.registry_cleanup_pending() {
                    self.crud_store
                        .finish_plugin_mutation(
                            &current.id,
                            current.revision,
                            "interrupted",
                            Some(
                                match &result {
                                    Err(error) => match error.to_string().as_str() {
                                        "plugins.package_unavailable" => {
                                            "plugins.package_unavailable"
                                        }
                                        "plugins.package_changed" => "plugins.package_changed",
                                        "plugins.package_rejected" => "plugins.package_rejected",
                                        "plugins.fresh_package_required" => {
                                            "plugins.fresh_package_required"
                                        }
                                        "plugins.package_repair_required" => {
                                            "plugins.package_repair_required"
                                        }
                                        code => AppStorage::capacity_error(code)
                                            .unwrap_or("plugins.repair_required"),
                                    },
                                    _ => "plugins.stop_or_reload_unconfirmed",
                                }
                                .into(),
                            ),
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
            .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?;
        self.publish_plugin_changed(parent.as_ref().unwrap_or(&guard.parent))
            .await;
        match parent {
            Some(parent) => Ok(PluginsMutationResponse {
                plugin: Some(
                    self.plugin_item(context, &parent)
                        .await
                        .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?,
                ),
                removed: false,
            }),
            None => Ok(PluginsMutationResponse {
                plugin: None,
                removed: true,
            }),
        }
    }
    async fn stage_registry_secrets(
        &self,
        guard: &PluginMutationGuard,
        action: &mut PackageAction,
    ) -> anyhow::Result<()> {
        let (Some(snapshot_id), Some(previous)) = (
            action.registry_secret_snapshot.as_deref(),
            action.registry_previous.as_ref(),
        ) else {
            return Ok(());
        };
        if action.kind != "update" || previous.secrets_saved {
            return Ok(());
        }
        let parent = &guard.parent;
        let mut snapshot = RegistrySecretSnapshot::default();
        for link in self.crud_store.list_plugin_components(&parent.id).await? {
            let Some(id) = link.mcp_installation_id else {
                continue;
            };
            let row = self
                .crud_store
                .find_mcp_server_installation_by_id("workspace", &parent.workspace_id, &id)
                .await?
                .context("plugins.component_owner_changed")?;
            let refs: Vec<pioneer_mcp::McpSecretRef> = serde_json::from_str(&row.secret_refs_json)?;
            if !refs.is_empty() {
                let secrets = snapshot.0.entry(id.to_owned()).or_default();
                for reference in refs {
                    let value = self.gateway_secrets.get_mcp_secret(&reference.ref_id)?;
                    secrets.insert(reference.ref_id, value);
                }
            }
        }
        // The pending plan already keeps the opaque snapshot ID live for GC.
        // No native write is admitted until the sealed values and the durable
        // acknowledgement exist. Continue can safely repeat staging before it.
        let mut json = zeroize::Zeroizing::new(serde_json::to_vec(&snapshot)?);
        self.gateway_secrets
            .put_registry_mcp_snapshot(snapshot_id, &mut json)?;
        action
            .registry_previous
            .as_mut()
            .expect("snapshot plan")
            .secrets_saved = true;
        self.crud_store
            .replace_plugin_pending(&parent.id, parent.revision, &serde_json::to_string(action)?)
            .await?;
        Ok(())
    }

    fn read_registry_secret_snapshot(
        &self,
        action: &PackageAction,
    ) -> anyhow::Result<RegistrySecretSnapshot> {
        let id = action
            .registry_secret_snapshot
            .as_deref()
            .context("plugins.pending_invalid")?;
        let json = self.gateway_secrets.read_registry_mcp_snapshot(id)?;
        Ok(serde_json::from_slice(&json)?)
    }

    fn restore_registry_secrets(&self, snapshot: &RegistrySecretSnapshot) -> anyhow::Result<()> {
        for (reference, previous) in snapshot.0.values().flatten() {
            let current = self
                .gateway_secrets
                .get_mcp_secret(reference)?
                .map(zeroize::Zeroizing::new);
            if current.as_deref() == previous.as_ref() {
                continue;
            }
            match previous {
                Some(value) => self
                    .gateway_secrets
                    .put_mcp_secret(reference, value, None)?,
                None => {
                    self.gateway_secrets.delete_mcp_secret(reference)?;
                }
            }
        }
        Ok(())
    }

    async fn cleanup_registry_secrets(
        &self,
        guard: &PluginMutationGuard,
        action: &PackageAction,
    ) -> anyhow::Result<()> {
        if action.registry_secret_snapshot.is_none() {
            return Ok(());
        }
        let snapshot = self.read_registry_secret_snapshot(action)?;
        if snapshot.0.is_empty() {
            return Ok(());
        }
        let parent = &guard.parent;
        for link in self.crud_store.list_plugin_components(&parent.id).await? {
            if link.diagnostic.as_deref() == Some(REGISTRY_RETIRED_COMPONENT) {
                continue; // Native uninstall owns these secrets.
            }
            let Some(id) = link.mcp_installation_id.as_deref() else {
                continue;
            };
            let Some(previous) = snapshot.0.get(id) else {
                continue;
            };
            // Only clean up still-owned native IDs under the package lock. A
            // name already released by a prior pass may have a different owner.
            let row = self
                .crud_store
                .find_mcp_server_installation_by_id("workspace", &parent.workspace_id, id)
                .await?
                .context("plugins.component_owner_changed")?;
            let refs: Vec<pioneer_mcp::McpSecretRef> = serde_json::from_str(&row.secret_refs_json)?;
            let current = refs
                .into_iter()
                .map(|r| r.ref_id)
                .collect::<std::collections::BTreeSet<_>>();
            let cleanup = self.gateway_secrets.delete_mcp_secrets(
                previous
                    .keys()
                    .filter(|id| !current.contains(*id))
                    .map(String::as_str),
            );
            anyhow::ensure!(
                cleanup.failed.is_empty(),
                "plugins.credential_cleanup_failed"
            );
        }
        Ok(())
    }

    fn discard_registry_secret_snapshot(&self, action: &PackageAction) {
        if let Some(id) = &action.registry_secret_snapshot
            && self.gateway_secrets.delete_mcp_secret(id).is_err()
        {
            tracing::warn!("App update snapshot remains for MCP secret garbage collection");
        }
    }

    async fn restore_registry_package(
        &self,
        context: &RequestContext,
        request: &RequestId,
        guard: &PluginMutationGuard,
        action: &PackageAction,
        app_install: &Option<Arc<AppInstallAdmission>>,
    ) -> anyhow::Result<()> {
        let previous = action
            .registry_previous
            .as_ref()
            .context("plugins.pending_invalid")?;
        let expected = previous.fingerprint.clone();
        let limits = guard.limits;
        let admission = app_install.clone();
        let links_sha256 = previous.links_sha256.clone();
        let fallback = previous.components.clone();
        let (plan, previous_links) = guard
            .fs(move |parent| {
                let _admission = admission;
                let package = Path::new(&parent.package_path);
                let previous_links = match links_sha256 {
                    Some(digest) => read_registry_links(package, &digest)?,
                    None => fallback,
                };
                let backup = package.with_file_name("package-backup");
                if backup.exists() {
                    if package.exists() {
                        let staged = package.with_file_name("package-next");
                        anyhow::ensure!(!staged.exists(), "plugins.package_repair_required");
                        std::fs::rename(package, staged)?;
                    }
                    std::fs::rename(backup, package)?;
                }
                let (_, plan) = installed_package(
                    parent,
                    &tokio_util::sync::CancellationToken::new(),
                    limits,
                    &expected,
                )?;
                Ok((plan, previous_links))
            })
            .await?;
        let same_member = |a: &pioneer_entity::package_component::Model,
                           b: &pioneer_entity::package_component::Model| {
            a.kind == b.kind && a.member_key == b.member_key
        };
        for link in self
            .crud_store
            .list_plugin_components(&guard.parent.id)
            .await?
        {
            let old = previous_links.iter().find(|old| same_member(old, &link));
            if old.is_none_or(|old| {
                old.skill_id != link.skill_id || old.mcp_installation_id != link.mcp_installation_id
            }) {
                self.remove_plugin_component(context, request, guard, &link)
                    .await?;
                self.crud_store
                    .forget_plugin_component(
                        &guard.parent.id,
                        guard.parent.revision,
                        &link.kind,
                        &link.member_key,
                    )
                    .await?;
            }
        }
        let metadata = pioneer_crud::PreparedAppMetadata::from_package(
            plan.app.as_ref().context("plugins.package_changed")?,
        )?;
        self.crud_store
            .publish_app_package(
                &guard.parent.id,
                guard.parent.revision,
                Some(&previous.upload_id),
                &metadata,
            )
            .await?;
        let current = self
            .crud_store
            .list_plugin_components(&guard.parent.id)
            .await?;
        let restore = PackageAction {
            kind: "rollback_registry".into(),
            target_fingerprint: previous.fingerprint.clone(),
            children: previous_links
                .iter()
                .filter_map(|link| {
                    if link.diagnostic.as_deref() == Some(REGISTRY_RETIRED_COMPONENT)
                        || current.contains(link)
                    {
                        return None;
                    }
                    Some(ReservedChild {
                        kind: link.kind.clone(),
                        key: link.member_key.clone(),
                        id: link
                            .skill_id
                            .clone()
                            .or_else(|| link.mcp_installation_id.clone())?,
                    })
                })
                .collect(),
            ..Default::default()
        };
        let secrets = if previous.secrets_saved {
            self.read_registry_secret_snapshot(action)?
        } else {
            RegistrySecretSnapshot::default()
        };
        self.restore_registry_secrets(&secrets)?;
        Box::pin(self.apply_plugin_components(
            context,
            request,
            guard,
            &restore,
            &plan,
            app_install,
        ))
        .await?;
        self.restore_registry_secrets(&secrets)?;
        self.crud_store
            .reconcile_app_components(&guard.parent.id, guard.parent.revision, &previous_links)
            .await?;
        self.crud_store
            .prepare_plugin_reload(&guard.parent.id, guard.parent.revision)
            .await?;
        // The rejected execution has stopped and the original native
        // definitions are back. A workspace-wide reload can still fail on an
        // unrelated server. Keep view admission for the restored App usable.
        if self
            .mcp_service
            .reload_after_plugin_change(guard)
            .await
            .is_err()
        {
            tracing::warn!("Failed to reload MCP workspace after restoring App package");
        }
        self.crud_store
            .finish_plugin_mutation(
                &guard.parent.id,
                guard.parent.revision,
                "installed",
                Some(serde_json::to_string(&public_diagnostics(&plan))?),
            )
            .await?;
        self.discard_registry_secret_snapshot(action);
        let _ = guard
            .fs(|parent| {
                let staged = Path::new(&parent.package_path).with_file_name("package-next");
                if staged.exists() {
                    std::fs::remove_dir_all(staged)?;
                }
                let journal = Path::new(&parent.package_path).with_file_name(REGISTRY_LINKS_FILE);
                if journal.exists() {
                    std::fs::remove_file(journal)?;
                }
                Ok(())
            })
            .await;
        Ok(())
    }

    async fn native_write_for_link(
        &self,
        guard: &PluginMutationGuard,
        link: &pioneer_entity::package_component::Model,
    ) -> anyhow::Result<pioneer_crud::PluginNativeWrite> {
        let parent = self
            .crud_store
            .find_package_installation(&guard.parent.id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("plugins.not_found"))?;
        anyhow::ensure!(parent.revision == guard.parent.revision, "plugins.stale");
        Ok(pioneer_crud::PluginNativeWrite {
            kind: parent.kind,
            plugin_id: parent.id,
            expected_revision: parent.revision,
            member_key: link.member_key.clone(),
            child_id: link
                .skill_id
                .clone()
                .or(link.mcp_installation_id.clone())
                .ok_or_else(|| anyhow::anyhow!("plugins.child_missing"))?,
            override_fields_json: link.override_fields_json.clone(),
            pending_after: parent
                .pending_json
                .ok_or_else(|| anyhow::anyhow!("plugins.pending_missing"))?,
        })
    }
    async fn remove_plugin_component(
        &self,
        context: &RequestContext,
        request: &RequestId,
        guard: &PluginMutationGuard,
        link: &pioneer_entity::package_component::Model,
    ) -> anyhow::Result<()> {
        if link.skill_id.is_none() && link.mcp_installation_id.is_none() {
            return Ok(());
        }
        let write = self.native_write_for_link(guard, link).await?;
        if let Some(id) = &link.skill_id {
            self.uninstall_skill_with_plugin_change(
                context,
                request.clone(),
                SkillsUninstallParams {
                    workspace_id: guard.parent.workspace_id.clone(),
                    skill_id: SkillId::new(id.clone())?,
                },
                Some(&write),
                guard.parent.state == "removing",
            )
            .await
            .map_err(|error| {
                anyhow::anyhow!(
                    AppStorage::capacity_error(&error.error.message)
                        .unwrap_or("plugins.component_remove_failed")
                )
            })?;
        } else {
            let installation = self
                .crud_store
                .find_mcp_server_installation_by_id(
                    "workspace",
                    &guard.parent.workspace_id,
                    link.mcp_installation_id
                        .as_deref()
                        .context("plugins.child_missing")?,
                )
                .await?
                .context("plugins.component_owner_changed")?;
            self.uninstall_mcp_with_plugin_change(
                context,
                request.clone(),
                McpUninstallParams {
                    workspace_id: guard.parent.workspace_id.clone(),
                    name: installation.name,
                    scope_kind: pioneer_protocol::McpScopeKind::Workspace,
                },
                Some(&write),
            )
            .await
            .map_err(|_| anyhow::anyhow!("plugins.component_remove_failed"))?;
        }
        Ok(())
    }
    async fn apply_plugin_components(
        &self,
        context: &RequestContext,
        request: &RequestId,
        guard: &PluginMutationGuard,
        action: &PackageAction,
        plan: &PackagePlan,
        app_install: &Option<Arc<AppInstallAdmission>>,
    ) -> anyhow::Result<()> {
        for reserved in &action.children {
            let component = plan
                .components
                .iter()
                .find(|component| matches_key(&key(component), &reserved.kind, &reserved.key))
                .ok_or_else(|| anyhow::anyhow!("plugins.fresh_package_required"))?;
            let links = self
                .crud_store
                .list_plugin_components(&guard.parent.id)
                .await?;
            let current = links
                .iter()
                .find(|link| link.kind == reserved.kind && link.member_key == reserved.key);
            if current.is_some_and(|link| link.status == "removed_by_user") {
                if !action.restore_removed {
                    continue;
                }
                self.crud_store
                    .forget_plugin_component(
                        &guard.parent.id,
                        guard.parent.revision,
                        &reserved.kind,
                        &reserved.key,
                    )
                    .await?;
            }
            if current.is_some_and(|link| {
                link.diagnostic.as_deref() == Some("component_removed_for_update")
            }) {
                self.crud_store
                    .forget_plugin_component(
                        &guard.parent.id,
                        guard.parent.revision,
                        &reserved.kind,
                        &reserved.key,
                    )
                    .await?;
            }
            let mut ownership = PluginOwnershipWrite {
                kind: guard.parent.kind,
                plugin_id: guard.parent.id.clone(),
                expected_revision: guard.parent.revision,
                member_key: reserved.key.clone(),
                member_path: None,
                package_fingerprint: action.target_fingerprint.clone(),
                child_id: reserved.id.clone(),
            };
            if let ComponentPlan::Skill {
                member_path,
                tree_digest,
                ..
            } = component
            {
                ownership.member_path = Some(member_path.clone());
                ownership.package_fingerprint = tree_digest.clone();
            }
            let masks: std::collections::BTreeSet<String> = current
                .filter(|link| link.skill_id.is_some() || link.mcp_installation_id.is_some())
                .map(|link| serde_json::from_str(&link.override_fields_json))
                .transpose()?
                .unwrap_or_default();
            if current.is_some_and(|link| {
                link.status == "installed"
                    && link.package_fingerprint.as_deref() == Some(&ownership.package_fingerprint)
            }) {
                continue; // Includes a previous native commit after interruption.
            }
            // A compatible native source override remains authoritative. Update
            // still validates/discovers the target package; it never overwrites
            // the user's installed source or trust settings with bundled files.
            if reserved.kind == "skill"
                && masks.contains("skill_source")
                && let Some(link) = current.filter(|link| link.skill_id.is_some())
            {
                if link.diagnostic.as_deref() == Some(REGISTRY_RETIRED_COMPONENT) {
                    let mut link = link.clone();
                    link.status = "installed".into();
                    link.diagnostic = None;
                    self.crud_store
                        .reconcile_app_components(&guard.parent.id, guard.parent.revision, &[link])
                        .await?;
                }
                continue;
            }
            let result = match component {
                ComponentPlan::Skill { .. } => {
                    if current.is_some_and(|link| link.skill_id.is_some()) {
                        self.update_skill_source(
                            context,
                            request.clone(),
                            skills::SkillUpdateInput {
                                workspace_id: guard.parent.workspace_id.clone(),
                                skill_id: SkillId::new(reserved.id.clone())?,
                                expected_previous_fingerprint: None,
                            },
                            skills::SkillInstallSource::PackageMember(
                                ownership.clone(),
                                guard._lock.clone(),
                                app_install.clone(),
                            ),
                        )
                        .await
                        .map(|_| ())
                    } else {
                        self.install_skill_source(
                            context,
                            request.clone(),
                            guard.parent.workspace_id.clone(),
                            "user".into(),
                            skills::SkillInstallSource::PackageMember(
                                ownership.clone(),
                                guard._lock.clone(),
                                app_install.clone(),
                            ),
                        )
                        .await
                        .map(|_| ())
                    }
                }
                ComponentPlan::Mcp { server, .. } => {
                    let plan = mcp::package::package_install_plan_mode(
                        server,
                        Path::new(&guard.parent.package_path),
                        Path::new(&guard.parent.data_path),
                        &guard.parent.workspace_id,
                        &ownership,
                        super::super::apps::dev::is_dev(&guard.parent),
                    )?;
                    self.install_package_mcp_plan(
                        context,
                        request.clone(),
                        &guard.parent.workspace_id,
                        plan,
                        &ownership,
                        None,
                        true,
                        action.registry_previous.is_some(),
                    )
                    .await
                    .and_then(|response| {
                        if response.servers.len() == 1
                            && response.servers.iter().all(|server| {
                                matches!(
                                    server.status,
                                    McpInstallResultStatus::Installed
                                        | McpInstallResultStatus::Updated
                                )
                            })
                        {
                            Ok(())
                        } else {
                            Err(plugin_error(request, "plugins.component_install_failed"))
                        }
                    })
                }
            };
            if let Err(error) = &result
                && let Some(code) = AppStorage::capacity_error(&error.error.message)
            {
                anyhow::bail!(code);
            }
            if let Err(error) = result {
                if action.registry_origin.is_some() || action.kind == "rollback_registry" {
                    let code = if error.error.message == "apps.registry_oauth_identity_change" {
                        "apps.registry_oauth_identity_change"
                    } else {
                        "plugins.component_install_failed"
                    };
                    anyhow::bail!(code);
                }
                self.crud_store
                    .record_plugin_component_failure(
                        &ownership,
                        &reserved.kind,
                        "component_install_failed",
                    )
                    .await?;
            }
        }
        Ok(())
    }
    pub(super) async fn cleanup_pending_refs(
        &self,
        guard: &PluginMutationGuard,
    ) -> anyhow::Result<()> {
        let parent = self
            .crud_store
            .find_package_installation(&guard.parent.id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("plugins.not_found"))?;
        let value: serde_json::Value = serde_json::from_str(
            parent
                .pending_json
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("plugins.pending_missing"))?,
        )?;
        let refs = value
            .get("cleanup_refs")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| anyhow::anyhow!("plugins.pending_invalid"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        if refs.is_empty() {
            return Ok(());
        }
        let mut active = std::collections::BTreeSet::new();
        for (kind, _, payload) in self.crud_store.plugin_credential_retention().await? {
            if kind == "native" {
                let refs: Vec<pioneer_mcp::McpSecretRef> = serde_json::from_str(&payload)?;
                active.extend(refs.into_iter().map(|reference| reference.ref_id));
            }
        }
        anyhow::ensure!(
            !refs.iter().any(|reference| active.contains(reference)),
            "plugins.cleanup_owner_changed"
        );
        let cleanup = self
            .gateway_secrets
            .delete_mcp_secrets(refs.iter().map(String::as_str));
        anyhow::ensure!(
            cleanup.failed.is_empty(),
            "plugins.credential_cleanup_failed"
        );
        Ok(())
    }
    async fn continue_native_plugin_action(
        &self,
        context: &RequestContext,
        request: &RequestId,
        mut guard: PluginMutationGuard,
        value: serde_json::Value,
    ) -> Result<PluginsMutationResponse, JsonRpcErrorResponse> {
        let before = guard.parent.pending_json.clone().unwrap();
        guard.parent = self
            .crud_store
            .resume_plugin_mutation(
                &guard.parent.workspace_id,
                &guard.parent.id,
                guard.parent.revision,
                &before,
                &before,
                "updating",
            )
            .await
            .map_err(|_| plugin_error(request, "plugins.stale"))?;
        let deadline = self.agent_manager.control_operation_deadline();
        let result = async {
            self.stop_plugin_execution(&guard, deadline).await?;
            self.cleanup_pending_refs(&guard).await?;
            let kind = value.get("kind").and_then(serde_json::Value::as_str);
            if kind == Some("native")
                && value
                    .get("native_committed")
                    .and_then(serde_json::Value::as_bool)
                    != Some(true)
            {
                let action = value.get("action").and_then(serde_json::Value::as_str);
                if action == Some("remove") {
                    let children = value
                        .get("children")
                        .and_then(serde_json::Value::as_array)
                        .ok_or_else(|| anyhow::anyhow!("plugins.pending_invalid"))?;
                    anyhow::ensure!(children.len() == 1, "plugins.pending_invalid");
                    let links = self
                        .crud_store
                        .list_plugin_components(&guard.parent.id)
                        .await?;
                    let key = children[0]
                        .get("key")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("");
                    let kind = children[0]
                        .get("kind")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("");
                    let link = links
                        .iter()
                        .find(|link| link.kind == kind && link.member_key == key)
                        .ok_or_else(|| anyhow::anyhow!("plugins.child_missing"))?;
                    self.remove_plugin_component(context, request, &guard, link)
                        .await?;
                } else if action == Some("oauth_disconnect") {
                    let id = value
                        .pointer("/children/0/id")
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| anyhow::anyhow!("plugins.pending_invalid"))?;
                    let link = self
                        .crud_store
                        .find_mcp_plugin_owner(id)
                        .await?
                        .filter(|link| link.package_id == guard.parent.id)
                        .ok_or_else(|| anyhow::anyhow!("plugins.component_owner_changed"))?;
                    let installation = self
                        .crud_store
                        .find_mcp_server_installation_by_id(
                            "workspace",
                            &guard.parent.workspace_id,
                            id,
                        )
                        .await?
                        .context("plugins.component_owner_changed")?;
                    let _native = self
                        .mcp_service
                        .installation_lifecycle_guard(
                            "workspace",
                            &guard.parent.workspace_id,
                            &installation.name,
                        )
                        .await;
                    self.mcp_service
                        .oauth()
                        .disconnect(id)
                        .await
                        .map_err(|_| anyhow::anyhow!("plugins.oauth_cleanup_failed"))?;
                    let mut write = self.native_write_for_link(&guard, &link).await?;
                    let mut outcome: serde_json::Value =
                        serde_json::from_str(&write.pending_after)?;
                    outcome["native_committed"] = json!(true);
                    write.pending_after = serde_json::to_string(&outcome)?;
                    self.crud_store
                        .complete_plugin_native_effect(&write, &guard.parent.workspace_id, "mcp")
                        .await?;
                } else {
                    anyhow::bail!("plugins.reapply_native_change");
                }
            }
            self.crud_store
                .prepare_plugin_reload(&guard.parent.id, guard.parent.revision)
                .await?;
            self.mcp_service.reload_after_plugin_change(&guard).await?;
            self.crud_store
                .finish_plugin_mutation(&guard.parent.id, guard.parent.revision, "installed", None)
                .await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if !matches!(result, Ok(())) {
            let current = self
                .crud_store
                .find_package_installation(&guard.parent.id)
                .await
                .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?
                .ok_or_else(|| plugin_error(request, "plugins.not_found"))?;
            if current.pending_json.is_some() {
                let code = if matches!(&result,Err(error) if error.to_string()=="plugins.reapply_native_change")
                {
                    "plugins.reapply_native_change"
                } else {
                    "plugins.stop_or_reload_unconfirmed"
                };
                self.crud_store
                    .finish_plugin_mutation(
                        &current.id,
                        current.revision,
                        "interrupted",
                        Some(code.into()),
                    )
                    .await
                    .map_err(|_| plugin_error(request, "plugins.interrupted"))?;
            }
        }
        let parent = self
            .crud_store
            .find_package_installation(&guard.parent.id)
            .await
            .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?
            .ok_or_else(|| plugin_error(request, "plugins.not_found"))?;
        self.publish_plugin_changed(&parent).await;
        Ok(PluginsMutationResponse {
            plugin: Some(
                self.plugin_item(context, &parent)
                    .await
                    .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?,
            ),
            removed: false,
        })
    }
}

/// Caller has a confirmed execution stop and owns the parent mutex. The three
/// fixed host paths plus target digest identify crash boundaries; no file in the
/// used package is replaced before that ACK, including assets-only updates.
fn swap_package_after_stop(package: &Path) -> anyhow::Result<()> {
    let next = package.with_file_name("package-next");
    let backup = package.with_file_name("package-backup");
    match (package.exists(), next.exists(), backup.exists()) {
        (true, true, false) => {
            std::fs::rename(package, &backup)?;
            std::fs::rename(&next, package)?;
        }
        (false, true, true) => {
            std::fs::rename(&next, package)?;
        }
        (true, false, true) | (true, false, false) => {}
        _ => anyhow::bail!("plugins.package_repair_required"),
    }
    Ok(())
}

fn verify_package_digest(actual: &str, expected: &str) -> anyhow::Result<()> {
    anyhow::ensure!(actual == expected, "plugins.package_changed");
    Ok(())
}

/// Compare immutable loader facts. Skill member digests include bytes and modes;
/// MCP equality compares parsed config semantics, not JSON formatting. No config
/// values, host paths or secret material cross the public summary boundary.
fn package_content_changes(
    current: &Snapshot,
    previous: &PackagePlan,
    candidate: &Snapshot,
    next: &PackagePlan,
) -> (Vec<PluginComponentKey>, bool) {
    let updated = next
        .components
        .iter()
        .filter(|component| {
            previous
                .components
                .iter()
                .find(|old| key(old) == key(component))
                .is_some_and(|old| match (old, *component) {
                    (
                        ComponentPlan::Skill { tree_digest: a, .. },
                        ComponentPlan::Skill { tree_digest: b, .. },
                    ) => a != b,
                    (
                        ComponentPlan::Mcp { server: a, .. },
                        ComponentPlan::Mcp { server: b, .. },
                    ) => a != b,
                    _ => true,
                })
        })
        .map(key)
        .collect();
    // Shared files and metadata have package meaning even with no member diff.
    // Exclude member directories and MCP bytes, whose semantic changes are
    // already represented above. Retain root and MCP document modes separately.
    fn supporting<'a>(
        snapshot: &'a Snapshot,
        plan: &PackagePlan,
    ) -> std::collections::BTreeMap<&'a str, (Option<u32>, Option<[u8; 32]>)> {
        snapshot
            .entries()
            .iter()
            .filter(|(path, _)| {
                !matches!(path.as_str(), "mcp.json" | ".mcp.json")
                    && !plan.components.iter().any(|component| match component {
                        ComponentPlan::Skill { member_path, .. } => {
                            *path == member_path || path.starts_with(&format!("{member_path}/"))
                        }
                        _ => false,
                    })
            })
            .map(|(path, entry)| {
                let signature = match entry {
                    Entry::Directory { mode } => (Some(*mode), None),
                    Entry::File { mode, .. } => (Some(*mode), snapshot.file_digest(path)),
                    Entry::Denied => (None, None),
                };
                (path.as_str(), signature)
            })
            .collect()
    }
    let mcp_document_modes = |snapshot: &Snapshot| {
        ["mcp.json", ".mcp.json"].map(|path| match snapshot.entries().get(path) {
            Some(
                pioneer_packages::Entry::Directory { mode }
                | pioneer_packages::Entry::File { mode, .. },
            ) => Some(*mode),
            _ => None,
        })
    };
    (
        updated,
        current.root_mode() != candidate.root_mode()
            || mcp_document_modes(current) != mcp_document_modes(candidate)
            || supporting(current, previous) != supporting(candidate, next),
    )
}
fn disclose_update_preview(
    preview: &mut PluginsUpdatePreviewResponse,
    existing: &[PluginComponentKey],
    visible: &[PluginComponentKey],
    administrative: bool,
) {
    if administrative {
        return;
    }
    let hidden = existing
        .iter()
        .filter(|key| !visible.contains(key))
        .collect::<Vec<_>>();
    let allowed = |key: &PluginComponentKey| !hidden.contains(&key);
    preview.added.retain(allowed);
    preview.updated.retain(allowed);
    preview.identity_resets.retain(allowed);
    preview.removed.retain(allowed);
    preview.authorization_changes.retain(allowed);
    preview.package.components.retain(|component| {
        !hidden
            .iter()
            .any(|key| matches_key(key, &component.kind, &component.member_key))
    });
    if !hidden.is_empty() && !preview.package.diagnostics.is_empty() {
        preview.package.diagnostics = vec![PluginDiagnostic {
            code: "components_unavailable".into(),
            path: String::new(),
            message: "Some components are unavailable".into(),
        }];
    }
}

#[cfg(test)]
mod tests {
    // Regression sources only: NOT_RUN / NOT_COMPILED.
    use super::*;
    fn snapshot_limits() -> pioneer_packages::Limits {
        pioneer_packages::Limits {
            expanded_bytes: 50 * 1024 * 1024,
            entry_bytes: 1024 * 1024,
            entries: 2048,
            depth: 2048,
            components: 2048,
        }
    }
    #[test]
    fn assets_only_swap_resumes_a_crash_after_first_rename_and_checks_target() {
        let root = tempfile::tempdir().unwrap();
        let package = root.path().join("package");
        let next = root.path().join("package-next");
        for path in [&package, &next] {
            std::fs::create_dir(path).unwrap();
            std::fs::write(path.join("SKILL.md"), "unchanged markdown").unwrap();
        }
        std::fs::write(package.join("asset"), "before").unwrap();
        std::fs::write(next.join("asset"), "after").unwrap();
        let target = Snapshot::capture(&next, snapshot_limits(), || false)
            .unwrap()
            .tree_digest();
        std::fs::rename(&package, root.path().join("package-backup")).unwrap();
        swap_package_after_stop(&package).unwrap();
        assert_eq!(
            std::fs::read_to_string(package.join("SKILL.md")).unwrap(),
            "unchanged markdown"
        );
        assert_eq!(
            std::fs::read_to_string(package.join("asset")).unwrap(),
            "after"
        );
        assert_eq!(
            std::fs::read_to_string(root.path().join("package-backup/asset")).unwrap(),
            "before"
        );
        swap_package_after_stop(&package).unwrap(); // Already swapped, no second rename.
        let recovered = Snapshot::capture(&package, snapshot_limits(), || false)
            .unwrap()
            .tree_digest();
        verify_package_digest(&recovered, &target).unwrap();
        assert!(verify_package_digest(&recovered, "wrong-target").is_err());
    }

    #[test]
    fn installed_app_update_rejects_an_added_excluded_architecture_after_swap() {
        let root = tempfile::tempdir().unwrap();
        let package = root.path().join("package");
        let next = root.path().join("package-next");
        std::fs::create_dir(&package).unwrap();
        std::fs::create_dir_all(next.join("payloads/arm64")).unwrap();
        std::fs::create_dir(next.join("src")).unwrap();
        std::fs::write(next.join("payloads/arm64/payload"), b"data").unwrap();
        let limits = pioneer_apps::PACKAGE_LIMITS;
        let digest = Snapshot::capture(&next, limits, || false)
            .unwrap()
            .checked_member_digest("payloads/arm64")
            .unwrap();
        let manifest = json!({
            "slug": "example-app", "name": "Example", "version": "1.2.3",
            "shortDescription": "Example App", "developer": {"name": "Author"},
            "icon": {"light": "icon.png", "dark": "icon.png"},
            "runtime": {
                "environment": "node", "cwd": "src", "command": ["node", "server.js"],
                "port": 8000, "readiness": {"path": "/ready"},
                "artifacts": {
                    "linux/arm64": {"path": "payloads/arm64", "sha256": digest},
                    "linux/amd64": {"path": "payloads/amd64", "sha256": "0".repeat(64)}
                }
            }
        });
        std::fs::write(next.join("app.json"), manifest.to_string()).unwrap();
        let mut icon = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgba8(1, 1)
            .write_to(&mut icon, image::ImageFormat::Png)
            .unwrap();
        std::fs::write(next.join("icon.png"), icon.into_inner()).unwrap();
        let staged = pioneer_apps::capture_release(&next, limits, || false).unwrap();
        let target = staged.checked_tree_digest().unwrap();
        swap_package_after_stop(&package).unwrap();
        let published = pioneer_apps::capture_release(&package, limits, || false).unwrap();
        let plan = installed_app_plan(&published, "linux/arm64", || false).unwrap();
        verify_package_digest(&plan.tree_digest, &target).unwrap();

        std::fs::create_dir(package.join("payloads/amd64")).unwrap();
        std::fs::write(package.join("payloads/amd64/extra"), b"added after swap").unwrap();
        swap_package_after_stop(&package).unwrap(); // Continue after the earlier swap.
        let changed = pioneer_apps::capture_release(&package, limits, || false).unwrap();
        assert_ne!(changed.checked_tree_digest().unwrap(), target);
        let (_, selected) =
            pioneer_apps::select_release(&changed, "linux/arm64", || false).unwrap();
        assert_eq!(selected.tree_digest, target);
        let error = installed_app_plan(&changed, "linux/arm64", || false)
            .err()
            .unwrap();
        assert_eq!(error.to_string(), "plugins.package_changed");
    }

    #[test]
    fn update_preview_does_not_disclose_hidden_old_members_or_diagnostic_pointers() {
        let hidden = PluginComponentKey {
            kind: "skill".into(),
            member_key: "private-member".into(),
        };
        let visible = PluginComponentKey {
            kind: "mcp".into(),
            member_key: "public-member".into(),
        };
        let mut preview = PluginsUpdatePreviewResponse {
            supporting_files_changed: false,
            package: PluginsPreviewResponse {
                name: "fixture.tools".into(),
                version: None,
                description: None,
                fingerprint: "tree".into(),
                components: vec![PluginComponentItem {
                    kind: hidden.kind.clone(),
                    member_key: hidden.member_key.clone(),
                    status: "discovered".into(),
                    diagnostic: None,
                    skill_id: None,
                    mcp_installation_id: None,
                    runtime_status: None,
                }],
                diagnostics: vec![PluginDiagnostic {
                    code: "path_denied".into(),
                    path: "skills/private-member/asset".into(),
                    message: "private-member".into(),
                }],
            },
            added: vec![],
            identity_resets: vec![],
            updated: vec![hidden.clone()],
            removed: vec![hidden.clone()],
            authorization_changes: vec![],
        };
        let mut admin = preview.clone();
        disclose_update_preview(
            &mut preview,
            &[hidden.clone(), visible.clone()],
            &[visible.clone()],
            false,
        );
        assert!(
            !serde_json::to_string(&preview)
                .unwrap()
                .contains("private-member")
        );
        disclose_update_preview(&mut admin, &[hidden, visible.clone()], &[visible], true);
        assert!(
            serde_json::to_string(&admin)
                .unwrap()
                .contains("private-member")
        );
    }
    #[test]
    fn preview_compares_member_content_separately_from_shared_assets_and_metadata() {
        use pioneer_packages::Entry;
        let package = |asset: &str, skill: &str, config: &str, metadata: serde_json::Value| {
            let mut entries = std::collections::BTreeMap::new();
            for path in ["skills", "skills/one", "assets"] {
                entries.insert(path.into(), Entry::Directory { mode: 0o755 });
            }
            for (path, bytes) in [
                ("plugin.json", serde_json::to_vec(&metadata).unwrap()),
                (
                    "skills/one/SKILL.md",
                    format!("---\nname: one\ndescription: Read data.\n---\n{skill}").into_bytes(),
                ),
                ("assets/guide.txt", asset.as_bytes().to_vec()),
                ("mcp.json", config.as_bytes().to_vec()),
            ] {
                entries.insert(path.into(), Entry::File { bytes, mode: 0o644 });
            }
            let snapshot = Snapshot::from_entries(entries, snapshot_limits()).unwrap();
            let plan = prepare_package_plan(snapshot.clone(), PackageKind::Plugin, || false)
                .unwrap()
                .1;
            assert_eq!(plan.components.len(), 2);
            (snapshot, plan)
        };
        let manifest = json!({"$schema":pioneer_plugins::PLUGIN_SCHEMA,"name":"preview.tools","description":" Read shared data. "});
        let config = format!(
            r#"{{"$schema":"{}","mcpServers":{{"bridge":{{"type":"stdio","command":"node","args":["one.js"]}}}}}}"#,
            pioneer_plugins::MCP_SCHEMA
        );
        let (current, previous) = package("old", "Read assets.", &config, manifest.clone());
        let (candidate, next) = package("new", "Read assets.", &config, manifest.clone());
        let (changed, supporting) = package_content_changes(&current, &previous, &candidate, &next);
        assert!(
            changed.is_empty(),
            "assets alone must not report all children as changed"
        );
        assert!(supporting);
        assert_eq!(
            public_description(&next).as_deref(),
            Some("Read shared data.")
        );
        let (candidate, next) = package("old", "Changed instructions.", &config, manifest.clone());
        let (changed, supporting) = package_content_changes(&current, &previous, &candidate, &next);
        assert_eq!(
            changed,
            vec![PluginComponentKey {
                kind: "skill".into(),
                member_key: "one".into()
            }]
        );
        assert!(!supporting);
        let reformatted = serde_json::to_string_pretty(
            &serde_json::from_str::<serde_json::Value>(&config).unwrap(),
        )
        .unwrap();
        let (candidate, next) = package("old", "Read assets.", &reformatted, manifest.clone());
        assert_eq!(
            package_content_changes(&current, &previous, &candidate, &next),
            (vec![], false)
        );
        let (candidate, next) = package(
            "old",
            "Read assets.",
            &config.replace("one.js", "two.js"),
            manifest.clone(),
        );
        assert_eq!(
            package_content_changes(&current, &previous, &candidate, &next),
            (
                vec![PluginComponentKey {
                    kind: "mcp".into(),
                    member_key: "bridge".into()
                }],
                false
            )
        );
        let (_, next) = package(
            "old",
            "Read assets.",
            &config,
            json!({"$schema":pioneer_plugins::PLUGIN_SCHEMA,"name":"preview.tools"}),
        );
        assert!(public_description(&next).is_none());
        let (_, next) = package(
            "old",
            "Read assets.",
            &config,
            json!({"$schema":pioneer_plugins::PLUGIN_SCHEMA,"name":"preview.tools","description":"x".repeat(4096)}),
        );
        assert_eq!(public_description(&next).unwrap().chars().count(), 2048);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            let directory = tempfile::tempdir().unwrap();
            let root = directory.path();
            std::fs::create_dir_all(root.join("skills/one")).unwrap();
            std::fs::create_dir(root.join("assets")).unwrap();
            for (path, bytes) in [
                ("plugin.json", serde_json::to_vec(&manifest).unwrap()),
                (
                    "skills/one/SKILL.md",
                    b"---\nname: one\ndescription: Read data.\n---\nRead assets.".to_vec(),
                ),
                ("assets/guide.txt", b"old".to_vec()),
                ("mcp.json", config.as_bytes().to_vec()),
                (".mcp.json", config.as_bytes().to_vec()),
            ] {
                std::fs::write(root.join(path), bytes).unwrap();
            }
            std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o755)).unwrap();
            for path in ["mcp.json", ".mcp.json"] {
                std::fs::set_permissions(root.join(path), std::fs::Permissions::from_mode(0o644))
                    .unwrap();
            }
            let capture = || {
                let snapshot = Snapshot::capture(root, snapshot_limits(), || false).unwrap();
                let plan = prepare_package_plan(snapshot.clone(), PackageKind::Plugin, || false)
                    .unwrap()
                    .1;
                assert_eq!(plan.components.len(), 2);
                (snapshot, plan)
            };
            let (current, previous) = capture();
            std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o750)).unwrap();
            let (candidate, next) = capture();
            assert_ne!(current.tree_digest(), candidate.tree_digest());
            assert_eq!(
                package_content_changes(&current, &previous, &candidate, &next),
                (vec![], true),
                "retained root permissions are a supporting package change"
            );
            std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o755)).unwrap();
            for path in ["mcp.json", ".mcp.json"] {
                std::fs::set_permissions(root.join(path), std::fs::Permissions::from_mode(0o640))
                    .unwrap();
                let (candidate, next) = capture();
                assert_ne!(current.tree_digest(), candidate.tree_digest());
                assert_eq!(
                    package_content_changes(&current, &previous, &candidate, &next),
                    (vec![], true),
                    "retained {path} permissions must not disappear behind config semantics"
                );
                std::fs::set_permissions(root.join(path), std::fs::Permissions::from_mode(0o644))
                    .unwrap();
                let (restored, plan) = capture();
                assert_eq!(
                    package_content_changes(&current, &previous, &restored, &plan),
                    (vec![], false),
                    "restoring permissions must clear the supporting change"
                );
            }
        }
    }
}
