pub(in crate::message) mod recovery;
use super::super::package_delivery::{remove_owned_package_tree, remove_unpublished_app_root};
use super::*;
use crate::message::apps::storage::{AppInstallAdmission, AppStorage};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{Read as _, Write as _};

// Agent calls have no client connection. The delivery session holds the
// upload mutex through reservation. A retry only carries the durable receipt.
#[derive(Clone, Copy)]
enum MutationCaller<'a> {
    Client(&'a RequestContext),
    Agent {
        handler: &'a crate::message::apps::tools::AppsHandler,
        principal: &'a crate::auth::AuthenticatedSessionPrincipal,
        args: &'a pioneer_protocol::app_packages::Update,
        upload: Option<&'a pioneer_crud::SkillUploadSessionRecord>,
    },
}

#[cfg(test)]
tokio::task_local! {
    // If true, also fail the first automatic restoration attempt.
    pub(in crate::message) static REJECT_APP_ACTIVATION: bool;
    pub(in crate::message) static PAUSE_APP_ACTIVATION: Arc<tokio::sync::Notify>;
}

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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    replaced_mcp_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    retain_after_rollback: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    failed_fresh_install: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    update_phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    previous_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    update_failure: Option<String>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    journal_bytes: Option<usize>,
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

#[derive(Serialize, Deserialize)]
struct PreviousAppJournal {
    links: Vec<pioneer_entity::package_component::Model>,
    retained_metadata: Option<(String, String)>,
}

// Native installation IDs are 21 characters. This bucket only owns new
// refs and never restores a value on rollback.
const ATTEMPT_MCP_REFS: &str = "attempt";
const REGISTRY_LINKS_FILE: &str = "registry-previous-components.json";
const MAX_REGISTRY_LINKS_BYTES: usize = 1024 * 1024;
pub(super) use pioneer_crud::REGISTRY_RETIRED_COMPONENT;

impl PackageAction {
    fn mcp_oauth_mode(&self) -> mcp::PackageMcpOAuth {
        use mcp::PackageMcpOAuth::{Deferred, Immediate, Preserve};
        match self.kind.as_str() {
            "rollback_registry" => Deferred,
            "update" if self.registry_previous.is_some() => {
                if self.registry_origin.is_some() {
                    Preserve
                } else {
                    Deferred
                }
            }
            _ => Immediate,
        }
    }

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
        anyhow::ensure!(
            !self.retain_after_rollback
                || (self.kind == "rollback_registry" && self.registry_previous.is_some()),
            "plugins.pending_invalid"
        );
        anyhow::ensure!(
            !self.failed_fresh_install || (self.kind == "remove" && self.purge_data),
            "plugins.pending_invalid"
        );
        if let Some(phase) = self.update_phase.as_deref() {
            anyhow::ensure!(
                matches!(
                    phase,
                    "prepared" | "switching" | "components" | "validating"
                ) && ((matches!(self.kind.as_str(), "update" | "rollback_registry")
                    && self.registry_previous.is_some()
                    && !self.purge_data)
                    || self.kind == "registry_cleanup" && self.activation_committed),
                "plugins.pending_invalid"
            );
        }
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
pub(in crate::message) fn dev_purge_pending(parent: &pioneer_crud::PackageRecord) -> bool {
    super::super::apps::dev::is_dev(parent)
        && matches!(parent.state.as_str(), "removing" | "interrupted")
        && parent.pending_json.as_deref().is_some_and(|pending| {
            serde_json::from_str::<PackageAction>(pending).is_ok_and(|action| {
                action.kind == "remove" && action.purge_data && action.validate().is_ok()
            })
        })
}

/// Host bootstrap alone needs the candidate during authenticated readiness.
pub(in crate::message) fn validating_app_update(parent: &pioneer_crud::PackageRecord) -> bool {
    parent.kind == PackageKind::App
        && matches!(parent.state.as_str(), "updating" | "installed")
        && parent.pending_json.as_deref().is_some_and(|pending| {
            serde_json::from_str::<PackageAction>(pending).is_ok_and(|action| {
                action.kind == "update"
                    && action.update_phase.as_deref() == Some("validating")
                    && action.target_fingerprint == parent.package_fingerprint
                    && action.registry_previous.is_some()
            })
        })
}

pub(crate) fn app_oauth_activation_pending(parent: &pioneer_crud::PackageRecord) -> bool {
    parent.kind == PackageKind::App
        && parent.pending_json.as_deref().is_some_and(|pending| {
            serde_json::from_str::<PackageAction>(pending)
                .is_ok_and(|plan| plan.mcp_oauth_mode() == mcp::PackageMcpOAuth::Deferred)
        })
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

fn retained_mcp_fingerprints(plan: &PackagePlan) -> BTreeMap<String, String> {
    plan.components
        .iter()
        .filter_map(|component| match component {
            ComponentPlan::Mcp { member_key, server } => {
                Some((member_key.clone(), mcp_config_fingerprint(server)))
            }
            _ => None,
        })
        .collect()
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

fn prepare_app_rollback(
    parent: &pioneer_crud::PackageRecord,
    links: Vec<pioneer_entity::package_component::Model>,
    retained: bool,
) -> anyhow::Result<(RegistryPrevious, Vec<u8>)> {
    let links = serde_json::to_vec(&links)?;
    anyhow::ensure!(
        links.len() <= MAX_REGISTRY_LINKS_BYTES,
        "plugins.plan_too_large"
    );
    let (bytes, journal_bytes) = if retained {
        // Retained Apps have no previous package to reconstruct metadata from.
        let previous = PreviousAppJournal {
            links: serde_json::from_slice(&links)?,
            retained_metadata: Some((
                parent
                    .app_manifest_json
                    .clone()
                    .context("plugins.pending_invalid")?,
                parent
                    .app_localizations_json
                    .clone()
                    .context("plugins.pending_invalid")?,
            )),
        };
        let bytes = serde_json::to_vec(&previous)?;
        let len = bytes.len();
        (bytes, Some(len))
    } else {
        (links, None)
    };
    Ok((
        RegistryPrevious {
            fingerprint: parent.package_fingerprint.clone(),
            upload_id: parent.source_upload_id.clone(),
            components: Vec::new(),
            links_sha256: Some(hex::encode(Sha256::digest(&bytes))),
            secrets_saved: false,
            journal_bytes,
        },
        bytes,
    ))
}

fn read_registry_links(
    package: &Path,
    previous: &RegistryPrevious,
) -> anyhow::Result<PreviousAppJournal> {
    let Some(expected) = &previous.links_sha256 else {
        return Ok(PreviousAppJournal {
            links: previous.components.clone(),
            retained_metadata: None,
        });
    };
    let file = std::fs::File::open(package.with_file_name(REGISTRY_LINKS_FILE))?;
    let limit = previous.journal_bytes.unwrap_or(MAX_REGISTRY_LINKS_BYTES);
    let mut bytes = Vec::new();
    file.take((limit as u64).saturating_add(1))
        .read_to_end(&mut bytes)?;
    anyhow::ensure!(bytes.len() <= limit, "plugins.pending_invalid");
    verify_package_digest(&hex::encode(Sha256::digest(&bytes)), expected)?;
    if previous.journal_bytes.is_some() {
        return Ok(serde_json::from_slice(&bytes)?);
    }
    Ok(PreviousAppJournal {
        links: serde_json::from_slice(&bytes)?,
        retained_metadata: None,
    })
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
    (matches!(action.kind.as_str(), "update" | "rollback_registry")
        && action.source_upload_id.is_none())
    .then_some(code)
}

async fn observe_settled_package<T>(
    settle: impl std::future::Future<Output = anyhow::Result<()>>,
    observe: impl std::future::Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    settle.await?;
    observe.await
}

fn same_package_revision(
    previous: &pioneer_crud::PackageRecord,
    current: &pioneer_crud::PackageRecord,
) -> bool {
    previous.id == current.id
        && previous.workspace_id == current.workspace_id
        && previous.revision == current.revision
        && previous.pending_json == current.pending_json
}

impl MessageProcessor {
    pub(super) async fn package_after_writer_settles(
        &self,
        id: &str,
    ) -> anyhow::Result<Option<pioneer_crud::PackageRecord>> {
        tokio::time::timeout_at(
            self.agent_manager.control_operation_deadline(),
            observe_settled_package(
                async {
                    Ok(self
                        .crud_store
                        .database_connection()
                        .settle_dispatched_writes()
                        .await?)
                },
                self.crud_store.find_package_installation(id),
            ),
        )
        .await?
    }

    async fn recheck_update_staging(
        &self,
        parent: &pioneer_crud::PackageRecord,
    ) -> anyhow::Result<()> {
        let path = Path::new(&parent.package_path);
        if path.with_file_name("package-next").try_exists()?
            || path.with_file_name(REGISTRY_LINKS_FILE).try_exists()?
        {
            // A cancelled earlier request releases the App gate while its
            // initial transaction may still own the staged package.
            let current = self
                .package_after_writer_settles(&parent.id)
                .await?
                .context("plugins.not_found")?;
            anyhow::ensure!(same_package_revision(parent, &current), "plugins.stale");
        }
        Ok(())
    }

    async fn settle_package_writes_at_startup(&self) -> anyhow::Result<()> {
        tokio::time::timeout_at(
            self.agent_manager.control_operation_deadline(),
            self.crud_store
                .database_connection()
                .settle_dispatched_writes(),
        )
        .await??;
        Ok(())
    }
}

impl MessageProcessor {
    /// Reclaim only marked, unpublished fresh attempts before serving mutations.
    pub(crate) async fn recover_unpublished_apps(&self) -> anyhow::Result<()> {
        let owner = self.scoped_with_database_class(PostgresWriteClass::Maintenance);
        owner.settle_package_writes_at_startup().await?;
        let apps_root = self.artifact_runtime_home.join("apps");
        match tokio::fs::symlink_metadata(&apps_root).await {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        }
        let mut workspaces = tokio::fs::read_dir(apps_root).await?;
        while let Some(workspace) = workspaces.next_entry().await? {
            if !workspace.file_name().to_str().is_some_and(|key| {
                key.len() == 64 && key.bytes().all(|byte| byte.is_ascii_hexdigit())
            }) || !workspace.file_type().await?.is_dir()
            {
                continue;
            }
            let mut apps = tokio::fs::read_dir(workspace.path()).await?;
            while let Some(entry) = apps.next_entry().await? {
                let name = entry.file_name();
                let Some(id) = name.to_str().filter(|id| valid_app_storage_id(id)) else {
                    continue;
                };
                if !entry.file_type().await?.is_dir() {
                    continue;
                }
                let marker = entry.path().join(APP_INSTALL_MARKER);
                match tokio::fs::symlink_metadata(&marker).await {
                    Ok(metadata) if metadata.is_file() => {}
                    Ok(_) => continue,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error.into()),
                }
                let cleanup = match owner.crud_store.find_package_installation(id).await? {
                    None => {
                        let root = entry.path();
                        super::super::package_delivery::prepare(move || {
                            remove_unpublished_app_root(&root)
                        })
                        .await?
                    }
                    Some(parent)
                        if Path::new(&parent.package_path)
                            == entry.path().join("package").as_path() =>
                    {
                        tokio::fs::remove_file(&marker).await
                    }
                    Some(_) => continue,
                };
                if cleanup.is_err_and(|error| error.kind() != std::io::ErrorKind::NotFound) {
                    tracing::warn!("Failed to clean an unpublished App installation at startup");
                }
            }
        }
        Ok(())
    }

    /// Run before serving mutations. A persisted plan still owns its staging
    /// and journal; only a settled revision can have abandoned siblings.
    pub(crate) async fn recover_app_update_staging(&self) -> anyhow::Result<()> {
        let owner = self.scoped_with_database_class(PostgresWriteClass::Maintenance);
        owner.settle_package_writes_at_startup().await?;
        let Some(frontier) = owner.crud_store.app_runtime_frontier().await? else {
            return Ok(());
        };
        let mut after = String::new();
        loop {
            let page = owner.crud_store.app_runtime_page(&after, &frontier).await?;
            if page.is_empty() {
                return Ok(());
            }
            for (id, parent) in page {
                after = id;
                let Some(parent) = parent else {
                    continue;
                };
                let package = PathBuf::from(&parent.package_path);
                let root = self
                    .package_storage_root(&parent.workspace_id, PackageKind::App)
                    .join(&parent.id);
                if !valid_app_storage_id(&parent.id)
                    || package != root.join("package")
                    || Path::new(&parent.data_path) != root.join("data").as_path()
                {
                    continue; // Only the managed layout is owned by this cleanup.
                }
                let parent = match owner.recover_app_skill_locks(&parent).await {
                    Ok(Some(settled)) => settled,
                    Ok(None) => parent,
                    Err(_) => {
                        tracing::warn!("App Skill lock recovery remains pending");
                        continue;
                    }
                };
                // No RPC context at boot. Only settle revisions that provably
                // never changed a native object. Keep all other actions resumable.
                if let Some(action) = recovery::pre_component_action(&parent) {
                    let result = async {
                        let guard = owner
                            .acquire_plugin_mutation(
                                &parent.workspace_id,
                                &parent.id,
                                parent.revision,
                            )
                            .await?;
                        anyhow::ensure!(
                            same_package_revision(&parent, &guard.parent),
                            "plugins.stale"
                        );
                        owner.abort_prepared_app(&guard, &action).await
                    }
                    .await;
                    if result.is_err() {
                        tracing::warn!("App preparation could not be reconciled at startup");
                    }
                    continue;
                }
                if !((parent.state == "installed" && parent.pending_json.is_none())
                    || retained_app(&parent))
                {
                    continue;
                }
                let installed = parent.state == "installed";
                let result = super::super::package_delivery::prepare(move || {
                    if !root.symlink_metadata()?.file_type().is_dir()
                        || !root
                            .parent()
                            .context("apps.invalid_path")?
                            .symlink_metadata()?
                            .file_type()
                            .is_dir()
                        || !root
                            .parent()
                            .and_then(Path::parent)
                            .context("apps.invalid_path")?
                            .symlink_metadata()?
                            .file_type()
                            .is_dir()
                        || (installed && !package.symlink_metadata()?.file_type().is_dir())
                    {
                        return Ok(());
                    }
                    cleanup_data_staging(&package)?;
                    cleanup_update_files(&package)
                })
                .await
                .and_then(|result| result);
                if let Err(error) = result
                    && error
                        .downcast_ref::<std::io::Error>()
                        .is_none_or(|error| error.kind() != std::io::ErrorKind::NotFound)
                {
                    tracing::warn!("Failed to clean abandoned App update staging at startup");
                }
            }
        }
    }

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
        let (previous, journal) = prepare_app_rollback(parent, links, false)?;
        let action = PackageAction {
            kind: "update".into(),
            children,
            target_fingerprint: source.package.tree_digest.clone(),
            registry_previous: Some(previous),
            registry_secret_snapshot: Some(format!(
                "plugin_secret_{}",
                pioneer_protocol::generate_id(21)
            )),
            ..Default::default()
        };
        self.recheck_update_staging(&guard.parent).await?;
        let next = Path::new(&parent.package_path).with_file_name("package-next");
        let admission = self
            .try_app_install(&parent.workspace_id, app_install_key(parent))
            .await?;
        let stage_admission = admission.clone();
        let parent_lock = guard._lock.clone();
        let expected = action.target_fingerprint.clone();
        let mut staging = guard
            .fs(move |_| {
                let _admission = stage_admission;
                prepare_update_files(
                    &source.snapshot,
                    &next,
                    PackageKind::App,
                    Some(journal),
                    parent_lock,
                    &expected,
                )
            })
            .await
            .map_err(|error| {
                AppStorage::disk_error(&error).map_or(error, |code| anyhow::anyhow!(code))
            })?;
        let pending = serde_json::to_string(&action)?;
        staging.preserve();
        let updated = self
            .crud_store
            .begin_plugin_mutation(
                &parent.workspace_id,
                &parent.id,
                parent.revision,
                "updating",
                parent.enabled,
                &pending,
            )
            .await;
        if updated.is_err()
            && let Ok(Some(current)) = self.package_after_writer_settles(&parent.id).await
            && same_package_revision(&guard.parent, &current)
        {
            let _ = guard.fs(|parent| cleanup_managed_update(parent)).await;
        }
        let updated = updated?;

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

    pub(in crate::message) fn check_update_preview(
        request: &RequestId,
        guard: &PluginMutationGuard,
    ) -> Result<(), JsonRpcErrorResponse> {
        if guard.parent.app_registry_origin_json.is_some() {
            return Err(plugin_error(request, "apps.registry_update_required"));
        }
        let retained = retained_app(&guard.parent);
        if (guard.parent.pending_json.is_some() && !retained) || guard.parent.state == "removing" {
            return Err(plugin_error(request, "plugins.use_continue_or_remove"));
        }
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
        Self::check_update_preview(request, &guard)?;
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
        let preview = self
            .compare_package_update(context.principal(), request, &guard, candidate, plan)
            .await?;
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

    pub(in crate::message) async fn compare_package_update(
        &self,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        request: &RequestId,
        guard: &PluginMutationGuard,
        candidate: Snapshot,
        plan: PackagePlan,
    ) -> Result<PluginsUpdatePreviewResponse, JsonRpcErrorResponse> {
        if retained_app(&guard.parent) {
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
            .plugin_update_changes(guard, &plan)
            .await
            .map_err(|_| plugin_error(request, "plugins.inventory_failed"))?;
        let disclosed = self
            .plugin_item_with_inventory(
                Some(principal),
                &guard.parent,
                &mut PluginNativeInventory::default(),
            )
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
        let administrative = crate::authorization::AuthorizationService::new()
            .role_disclosure_policy(principal.kind, principal.role_key.as_ref())
            == Some(crate::authorization::RoleDisclosurePolicy::Administrative);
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

    pub(super) async fn prepare_fresh_app_storage(
        &self,
        parent: &pioneer_crud::PackageRecord,
        children: &[ReservedChild],
    ) -> anyhow::Result<()> {
        if parent.kind == PackageKind::App {
            self.app_resources.prepare(parent).await?;
            let oauth = self.gateway_secrets.mcp_oauth_persistence();
            for child in children.iter().filter(|child| child.kind == "mcp") {
                if let Err(error @ pioneer_keystore::KeystoreError::StorageFull) =
                    oauth.prepare_installation_storage(&child.id).await
                {
                    return Err(error.into());
                }
            }
        }
        Ok(())
    }

    pub(super) async fn purge_failed_app_install(
        &self,
        context: Option<&RequestContext>,
        request: &RequestId,
        mut guard: PluginMutationGuard,
    ) {
        let cleaned = async {
            let parent = &guard.parent;
            let pending = parent
                .pending_json
                .as_deref()
                .context("plugins.pending_missing")?;
            let old: PackageAction = serde_json::from_str(pending)?;
            anyhow::ensure!(
                parent.kind == PackageKind::App && matches!(old.kind.as_str(), "" | "install"),
                "plugins.pending_invalid"
            );
            let removal = PackageAction {
                kind: "remove".into(),
                purge_data: true,
                failed_fresh_install: true,
                ..Default::default()
            };
            guard.parent = self
                .crud_store
                .resume_plugin_mutation(
                    &parent.workspace_id,
                    &parent.id,
                    parent.revision,
                    pending,
                    &serde_json::to_string(&removal)?,
                    "removing",
                )
                .await?;
            self.publish_plugin_changed(&guard.parent).await;
            self.stop_plugin_execution(&guard, self.agent_manager.control_operation_deadline())
                .await?;
            self.remove_package_for_action(context, request, &guard, &removal)
                .await?;
            self.publish_plugin_changed(&guard.parent).await;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if cleaned.is_err() {
            tracing::warn!("Incomplete cleanup of an App installation after a write failure");
        }
    }

    pub(super) fn mutate_plugin_admitted<'a>(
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
        Box::pin(self.run_plugin_mutation(
            MutationCaller::Client(context),
            request,
            params,
            app_install,
            registry_release,
        ))
    }

    pub(in crate::message) async fn update_agent_app(
        &self,
        handler: &crate::message::apps::tools::AppsHandler,
        principal: &crate::auth::AuthenticatedSessionPrincipal,
        workspace: &str,
        args: &pioneer_protocol::app_packages::Update,
        upload: Option<&pioneer_crud::SkillUploadSessionRecord>,
        revision: i64,
    ) -> Result<(), JsonRpcErrorResponse> {
        let request =
            RequestId::new(pioneer_protocol::generate_id(21)).expect("generated request identity");
        let intent = if upload.is_some() {
            PluginManagementIntent::Update {
                upload_id: args.package_id.clone(),
                expected_fingerprint: args.expected_fingerprint.clone(),
                confirm_changes: args.confirm_changes,
            }
        } else {
            PluginManagementIntent::Continue
        };
        let params = PluginsMutateParams {
            workspace_id: workspace.into(),
            plugin_id: args.app_id.clone(),
            expected_revision: revision,
            intent,
        };
        Box::pin(self.run_plugin_mutation(
            MutationCaller::Agent {
                handler,
                principal,
                args,
                upload,
            },
            &request,
            params,
            None,
            None,
        ))
        .await
        .map(|_| ())
    }

    async fn run_plugin_mutation(
        &self,
        caller: MutationCaller<'_>,
        request: &RequestId,
        params: PluginsMutateParams,
        mut app_install: Option<Arc<AppInstallAdmission>>,
        registry_release: Option<(&str, &AppRegistryRelease)>,
    ) -> Result<PluginsMutationResponse, JsonRpcErrorResponse> {
        let (context, principal) = match caller {
            MutationCaller::Client(ctx) => (Some(ctx), ctx.principal()),
            MutationCaller::Agent { principal, .. } => (None, principal),
        };
        let client = || context.ok_or_else(|| plugin_error(request, "apps.unavailable"));
        let started = tokio::time::Instant::now();
        let activation_limit = || {
            context.map_or_else(
                || started + pioneer_protocol::APPS_CATALOG_INSTALL_TIMEOUT,
                |ctx| ctx.deadline_after(pioneer_protocol::APPS_CATALOG_INSTALL_TIMEOUT),
            )
        };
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
        if context.is_some()
            && let (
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
                            self.plugin_item_with_inventory(
                                Some(principal),
                                parent,
                                &mut PluginNativeInventory::default(),
                            )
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
                    | PluginManagementIntent::CancelUpdate
                    | PluginManagementIntent::Retry { .. }
            )
        {
            app_install = Some(
                self.try_app_install(&guard.parent.workspace_id, app_install_key(&guard.parent))
                    .await
                    .map_err(|error| plugin_error(request, AppStorage::error_code(&error)))?,
            );
        }
        if guard.parent.kind == PackageKind::App
            && let Some(settled) = self
                .recover_app_skill_locks(&guard.parent)
                .await
                .map_err(|_| plugin_error(request, "plugins.interrupted"))?
        {
            guard.parent = settled;
        }
        if let MutationCaller::Agent {
            handler,
            args,
            upload,
            ..
        } = caller
        {
            let parent = &guard.parent;
            if parent.kind != PackageKind::App
                || parent.app_registry_origin_json.is_some()
                || super::super::apps::dev::is_dev(parent)
                || retained_app(parent)
            {
                return Err(plugin_error(request, "apps.update_unavailable"));
            }
            if upload.is_none() {
                let pending = parent
                    .pending_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<PackageAction>(raw).ok());
                if !pending.is_some_and(|action| {
                    matches!(
                        action.kind.as_str(),
                        "update" | "rollback_registry" | "registry_cleanup"
                    ) && action.source_upload_id.as_deref() == Some(args.package_id.as_str())
                        && action.target_fingerprint == args.expected_fingerprint
                }) {
                    return Err(plugin_error(request, "plugins.stale"));
                }
            } else if !parent.execution_committed() || parent.pending_json.is_some() {
                return Err(plugin_error(request, "plugins.use_continue_or_remove"));
            }
            handler
                .admit_update(&parent.workspace_id, principal)
                .await
                .map_err(|_| plugin_error(request, "apps.unavailable"))?;
        }
        let before = guard.parent.pending_json.clone();
        let retain_rollback = match (&params.intent, before.as_deref()) {
            (PluginManagementIntent::Remove { purge_data: false }, Some(pending))
                if guard.parent.kind == PackageKind::App
                    && !super::super::apps::dev::is_dev(&guard.parent) =>
            {
                serde_json::from_str::<PackageAction>(pending)
                    .ok()
                    .filter(|action| {
                        action.registry_previous.is_some()
                            && matches!(action.kind.as_str(), "update" | "rollback_registry")
                    })
                    .map(|action| (pending, action))
            }
            _ => None,
        };
        let mut action = match params.intent {
            PluginManagementIntent::Remove { .. } if retain_rollback.is_some() => {
                let (pending, mut rollback) = retain_rollback
                    .ok_or_else(|| plugin_error(request, "plugins.pending_invalid"))?;
                // A failed activation can leave its native writes installed
                // while the candidate lock patch was rejected. Restore the
                // owned native state before discarding the update journal.
                rollback.kind = "rollback_registry".into();
                rollback.registry_origin = None;
                rollback.retain_after_rollback = true;
                let repair = serde_json::to_string(&rollback)
                    .map_err(|_| plugin_error(request, "plugins.pending_invalid"))?;
                guard.parent = self
                    .crud_store
                    .resume_plugin_mutation(
                        &params.workspace_id,
                        &params.plugin_id,
                        guard.parent.revision,
                        pending,
                        &repair,
                        "updating",
                    )
                    .await
                    .map_err(|_| plugin_error(request, "plugins.stale"))?;
                rollback
            }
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
                let owner = context.map(AuthenticatedTransferOwner::from_request_context);
                let source = if let Some(owner) = owner.as_ref() {
                    {
                        let _upload_lock = self.acquire_skill_upload_lock(&upload_id).await;
                        self.revalidate_package_upload(
                            owner,
                            &params.workspace_id,
                            &upload_id,
                            request,
                            guard.parent.kind,
                        )
                        .await?;
                    }
                    let runtime = self.package_delivery_context();
                    self.materialize_uploaded_archive_source(
                        owner,
                        &params.workspace_id,
                        &upload_id,
                        &runtime,
                        request,
                        guard.parent.kind.as_str(),
                        Some(&Path::new(&guard.parent.package_path).with_file_name("package-next")),
                    )
                    .await?
                } else if let MutationCaller::Agent {
                    upload: Some(upload),
                    ..
                } = caller
                {
                    let path = Path::new(&guard.parent.package_path).with_file_name("package-next");
                    self.materialize_verified_archive(
                        None,
                        upload.clone(),
                        &self.package_delivery_context(),
                        request,
                        Some(&path),
                    )
                    .await?
                } else {
                    return Err(plugin_error(request, "apps.package_unavailable"));
                };
                let (source, snapshot, plan) = load_uploaded_plugin(
                    guard.parent.kind,
                    "update.verification_work",
                    source,
                    registry_release.is_some(),
                )
                .await
                .map_err(|error| package_parse_error(request, error))?;
                if context.is_none() && plan.presentation.name != guard.parent.name {
                    return Err(plugin_error(request, "apps.slug_immutable"));
                }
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
                if context.is_none() && plan.tree_digest == guard.parent.package_fingerprint {
                    return Err(plugin_error(request, "apps.unchanged"));
                }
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
                let mut access_changed = false;
                if context.is_none()
                    && let Some(app) = &plan.app
                {
                    let old = guard
                        .parent
                        .app_manifest_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                        .unwrap_or_default();
                    access_changed = old["resources"] != app.manifest.document()["resources"]
                        || plan.components.iter().any(|c| {
                            matches!(c, ComponentPlan::Mcp { .. })
                                && !links
                                    .iter()
                                    .any(|link| matches_key(&key(c), &link.kind, &link.member_key))
                        });
                }
                if !confirm_changes
                    && !retained
                    && (access_changed
                        || !removed.is_empty()
                        || !auth.is_empty()
                        || identity_resets)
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
                let (registry_previous, journal) = if guard.parent.kind == PackageKind::App {
                    // Parent admission is held through staging and the revision CAS.
                    // Recheck even when the Store did an early check before downloading.
                    self.ensure_app_update_idle(request, &guard.parent).await?;
                    let (previous, journal) = prepare_app_rollback(&guard.parent, links, retained)
                        .map_err(|_| plugin_error(request, "plugins.plan_too_large"))?;
                    (Some(previous), Some(journal))
                } else {
                    (None, None)
                };
                self.recheck_update_staging(&guard.parent)
                    .await
                    .map_err(|_| plugin_error(request, "plugins.stale_or_upload_unavailable"))?;
                let package = Path::new(&guard.parent.package_path);
                let next = package.with_file_name("package-next");
                let staged = next.clone();
                let kind = guard.parent.kind;
                let stage_admission = app_install.clone();
                let parent_lock = guard._lock.clone();
                let expected = plan.tree_digest.clone();
                let source_cleanup = source.cleanup.clone();
                let staging = guard
                    .fs(move |_| {
                        let _app_install = stage_admission;
                        let _source_cleanup = source_cleanup;
                        prepare_update_files(
                            &snapshot,
                            &staged,
                            kind,
                            journal,
                            parent_lock,
                            &expected,
                        )
                    })
                    .await;
                let mut staging = match staging {
                    Ok(staging) => staging,
                    Err(error) => {
                        let disk = AppStorage::disk_error(&error);
                        if disk.is_some()
                            && guard.parent.kind == PackageKind::App
                            && registry_release.is_none()
                            && let Some(owner) = owner.as_ref()
                        {
                            self.abort_invalid_materialized_upload(owner, &source, request)
                                .await;
                        }
                        return Err(plugin_error(
                            request,
                            disk.unwrap_or("plugins.staging_failed"),
                        ));
                    }
                };
                let action = PackageAction {
                    kind: "update".into(),
                    update_phase: registry_previous.as_ref().map(|_| "prepared".to_owned()),
                    previous_version: guard
                        .parent
                        .app_manifest_json
                        .as_deref()
                        .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                        .and_then(|m| m["version"].as_str().map(str::to_owned)),
                    target_version: registry_previous
                        .as_ref()
                        .and_then(|_| plan.presentation.version.clone()),
                    source_upload_id: Some(upload_id.clone()),
                    registry_origin: registry_release.map(|(_, release)| release.identity.clone()),
                    from_retained: retained,
                    retained_mcp,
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
                if kind == PackageKind::App {
                    self.ensure_app_update_idle(request, &guard.parent).await?;
                }
                let _upload_lock;
                let begin = match caller {
                    MutationCaller::Client(ctx) => {
                        _upload_lock = self.acquire_skill_upload_lock(&upload_id).await;
                        self.revalidate_package_upload(
                            &AuthenticatedTransferOwner::from_request_context(ctx),
                            &params.workspace_id,
                            &upload_id,
                            request,
                            guard.parent.kind,
                        )
                        .await?;
                        // A dispatched writer may commit after cancellation.
                        staging.preserve();
                        self.crud_store
                            .begin_plugin_package_update(
                                &params.workspace_id,
                                &params.plugin_id,
                                params.expected_revision,
                                &pending,
                                &upload_id,
                                ctx.connection_id(),
                                now_timestamp_secs(),
                                before.as_deref(),
                            )
                            .await
                    }
                    MutationCaller::Agent {
                        handler,
                        upload: Some(upload),
                        ..
                    } => {
                        handler
                            .admit_update(&params.workspace_id, principal)
                            .await
                            .map_err(|_| plugin_error(request, "apps.unavailable"))?;
                        staging.preserve();
                        self.crud_store
                            .begin_agent_app_update(
                                &params.workspace_id,
                                &params.plugin_id,
                                params.expected_revision,
                                &pending,
                                &upload_id,
                                &upload.owner,
                                now_timestamp_secs(),
                                handler.deferred_grant(confirm_changes),
                            )
                            .await
                    }
                    _ => return Err(plugin_error(request, "apps.package_unavailable")),
                };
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
                    Err(error) => {
                        // The previous retained or active revision alone
                        // proves nothing until the dispatched writer settles.
                        if let Ok(Some(parent)) =
                            self.package_after_writer_settles(&params.plugin_id).await
                            && same_package_revision(&guard.parent, &parent)
                        {
                            let _ = guard.fs(move |_| cleanup_update_files(&next)).await;
                        }
                        let code = match error.to_string().as_str() {
                            "apps.in_use" => "apps.in_use",
                            "apps.thread_removed" => "apps.thread_removed",
                            "plugins.stale" => "plugins.stale",
                            _ => "plugins.stale_or_upload_unavailable",
                        };
                        return Err(plugin_error(request, code));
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
                                plugin: Some(
                                    self.plugin_item_with_inventory(
                                        Some(principal),
                                        parent,
                                        &mut PluginNativeInventory::default(),
                                    )
                                    .await
                                    .map_err(|_| {
                                        plugin_error(request, "plugins.inventory_failed")
                                    })?,
                                ),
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
            PluginManagementIntent::CancelUpdate => {
                let pending = before
                    .as_deref()
                    .ok_or_else(|| plugin_error(request, "plugins.no_pending_action"))?;
                let mut action: PackageAction = serde_json::from_str(pending)
                    .map_err(|_| plugin_error(request, "plugins.pending_invalid"))?;
                if guard.parent.kind != PackageKind::App
                    || action.kind != "update"
                    || action.registry_previous.is_none()
                    || action.activation_committed
                    || action.retain_after_rollback
                    || super::super::apps::dev::is_dev(&guard.parent)
                {
                    return Err(plugin_error(request, "plugins.no_pending_action"));
                }
                action.kind = "rollback_registry".into();
                action.registry_origin = None;
                action
                    .validate()
                    .map_err(|_| plugin_error(request, "plugins.pending_invalid"))?;
                guard.parent = self
                    .crud_store
                    .resume_plugin_mutation(
                        &params.workspace_id,
                        &params.plugin_id,
                        params.expected_revision,
                        pending,
                        &serde_json::to_string(&action)
                            .map_err(|_| plugin_error(request, "plugins.pending_invalid"))?,
                        "updating",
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
                        .continue_native_plugin_action(client()?, request, guard, value)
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
                if guard.parent.kind == PackageKind::App
                    && action.kind == "update"
                    && !super::super::apps::dev::is_dev(&guard.parent)
                {
                    self.ensure_app_update_idle(request, &guard.parent).await?;
                }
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
                if guard.parent.registry_cleanup_pending() {
                    let cleanup: PackageAction =
                        serde_json::from_str(before.as_deref().unwrap_or(""))
                            .map_err(|_| plugin_error(request, "plugins.pending_invalid"))?;
                    self.cleanup_replaced_mcp(&guard, &cleanup)
                        .await
                        .map_err(|_| plugin_error(request, "plugins.credential_cleanup_failed"))?;
                }
                let failed_fresh_install = before.as_deref().is_some_and(|pending| {
                    serde_json::from_str::<PackageAction>(pending)
                        .is_ok_and(|plan| plan.kind == "remove" && plan.failed_fresh_install)
                });
                let purge_data = purge_data
                    || failed_fresh_install
                    || super::super::apps::dev::is_dev(&guard.parent);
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
                            Ok(retained_mcp_fingerprints(&plan))
                        })
                        .await
                        .unwrap_or_default()
                };
                let action = PackageAction {
                    kind: "remove".into(),
                    purge_data,
                    retained_mcp,
                    failed_fresh_install,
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
            if action.kind == "rollback_registry"
                && recovery::pre_component_action(&guard.parent).is_some()
                && self.abort_prepared_app(&guard, &action).await?
            {
                self.mcp_service
                    .reload_after_plugin_change(&guard)
                    .await
                    .ok();
                return Ok(false);
            }
            if !guard.parent.registry_cleanup_pending() {
                self.stop_plugin_execution(&guard, deadline).await?;
            }
            self.cleanup_pending_refs(&guard).await?;
            self.stage_registry_secrets(&guard, &mut action).await?;
            if action.kind == "rollback_registry" {
                let removal = Box::pin(self.restore_registry_package(
                    Some((context, request)),
                    &guard,
                    &action,
                    &app_install,
                ))
                .await?;
                let Some((parent, removal)) = removal else {
                    return Ok(false);
                };
                guard.parent = parent;
                action = removal;
            }
            if action.kind == "remove" {
                self.remove_package_for_action(context, request, &guard, &action)
                    .await?;
                return Ok::<_, anyhow::Error>(true);
            }
            if action.kind == "install" {
                self.prepare_fresh_app_storage(&guard.parent, &action.children)
                    .await?;
            }
            if action.kind == "update" && action.update_phase.as_deref() == Some("prepared") {
                // No candidate code (including stdio MCPs) has touched data yet.
                let data = self.managed_update_data(&guard.parent)?;
                guard
                    .fs_prepare(move |_, cancel| recovery::checkpoint_data(&data, cancel))
                    .await?;
                self.app_resources
                    .checkpoint(&guard.parent, &action.target_fingerprint)
                    .await?;
                self.save_update_phase(&guard, &mut action, "switching")
                    .await?;
            } else if action.kind == "update" && action.update_phase.is_some() {
                self.app_resources
                    .require_checkpoint(&guard.parent, &action.target_fingerprint)
                    .await?;
            }
            // Permission can be withdrawn while managed storage is checkpointed.
            // Recovery is internal and must still complete after revocation.
            if action.kind == "update"
                && let MutationCaller::Agent { handler, .. } = caller
            {
                handler
                    .admit_update(&guard.parent.workspace_id, principal)
                    .await?;
            }
            // A resumed activation must never launch the candidate without its
            // original pre-migration copy. Only "prepared" can make that copy.
            let required_backup = (action.kind == "update" && action.update_phase.is_some())
                .then(|| self.managed_update_data(&guard.parent))
                .transpose()?;
            let fs_action = action.clone();
            let limits = guard.limits;
            let fs_admission = app_install.clone();
            let plan = guard
                .fs(move |parent| {
                    let _app_install = fs_admission;
                    let package = Path::new(&parent.package_path);
                    if let Some(data) = required_backup {
                        recovery::require_checkpoint(&data)?;
                    }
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
            if action.kind == "update" && action.update_phase.as_deref() == Some("switching") {
                self.save_update_phase(&guard, &mut action, "components")
                    .await?;
            }
            let defer_oauth = action.mcp_oauth_mode() == mcp::PackageMcpOAuth::Deferred;
            let mut needs_cleanup = action.kind == "registry_cleanup";
            let mut replacements = Vec::new();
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
                    needs_cleanup = true;
                    if action.from_retained {
                        replacements = self
                            .prepare_retained_mcp_replacements(&guard, &action, &plan, &obsolete)
                            .await?;
                    }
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
                let mut activation = action.clone();
                activation.children.retain(|child| {
                    !replacements
                        .iter()
                        .any(|replacement| replacement.ownership.child_id == child.id)
                });
                Box::pin(self.apply_plugin_components(
                    context,
                    request,
                    &guard,
                    &activation,
                    &plan,
                    &app_install,
                ))
                .await?;
                if action.kind == "update" && action.update_phase.is_some() {
                    self.save_update_phase(&guard, &mut action, "validating")
                        .await?;
                    let current = self
                        .crud_store
                        .find_package_installation(&guard.parent.id)
                        .await?
                        .context("plugins.not_found")?;
                    anyhow::ensure!(
                        current.revision == guard.parent.revision
                            && current.package_fingerprint == action.target_fingerprint,
                        "plugins.stale"
                    );
                    #[cfg(test)]
                    anyhow::ensure!(
                        REJECT_APP_ACTIVATION.try_with(|_| ()).is_err(),
                        "apps.runtime_probe_failed"
                    );
                    self.app_resources.prepare(&current).await?;
                    if self.app_update_needs_probe(&current)? {
                        let deadline = activation_limit();
                        self.probe_app_update(
                            &current,
                            app_install.clone().context("apps.install_busy")?,
                            deadline,
                        )
                        .await?;
                    }
                }
                self.crud_store
                    .prepare_plugin_reload(&guard.parent.id, guard.parent.revision)
                    .await?;
                if !defer_oauth {
                    self.mcp_service.reload_after_plugin_change(&guard).await?;
                }
                if action.kind == "update" && action.update_phase.is_some() && guard.parent.enabled
                {
                    self.mcp_service
                        .verify_app_update_mcp(&guard, defer_oauth, activation_limit())
                        .await?;
                }
            }
            if needs_cleanup {
                let mut cleanup = action.clone();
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
                    cleanup.kind = "registry_cleanup".into();
                    cleanup.registry_previous = None;
                    cleanup.children.retain(|child| {
                        replacements
                            .iter()
                            .any(|replacement| replacement.ownership.child_id == child.id)
                    });
                    cleanup.retained_mcp.clear();
                    cleanup.activation_committed = true;
                    cleanup.replaced_mcp_ids = replacements
                        .iter()
                        .map(|replacement| replacement.previous_id.clone())
                        .collect();
                    // Publish the new origin and active revision together with
                    // the remaining retirement work, before removing any native
                    // object which is still needed for rollback.
                    if action.kind == "update"
                        && let MutationCaller::Agent { handler, .. } = caller
                    {
                        handler
                            .admit_update(&guard.parent.workspace_id, principal)
                            .await?;
                    }
                    let cleanup_json = serde_json::to_string(&cleanup)?;
                    let diagnostics = serde_json::to_string(&public_diagnostics(&plan))?;
                    let activation_deadline = activation_limit();
                    anyhow::ensure!(
                        tokio::time::Instant::now() < activation_deadline,
                        "plugins.app_skill_commit_unsettled"
                    );
                    let commit = async {
                        // Synchronous publication may have used the last of
                        // the budget. Do not start a commit after expiry.
                        anyhow::ensure!(
                            tokio::time::Instant::now() < activation_deadline,
                            "plugins.app_skill_commit_unsettled"
                        );
                        #[cfg(test)]
                        if PAUSE_APP_ACTIVATION
                            .try_with(|entered| entered.notify_one())
                            .is_ok()
                        {
                            std::future::pending::<()>().await;
                        }
                        self.crud_store
                            .commit_registry_activation(
                                &current.id,
                                current.revision,
                                current
                                    .pending_json
                                    .as_deref()
                                    .context("plugins.pending_missing")?,
                                &cleanup_json,
                                diagnostics,
                                action.registry_origin.as_ref(),
                                &replacements,
                            )
                            .await
                    };
                    // Cancellation releases the Skills gate. The unpublished
                    // lock draft and exact checkpoint remain for recovery.
                    let staged_skills = action
                        .children
                        .iter()
                        .filter(|child| child.kind == "skill")
                        .map(|child| child.id.as_str())
                        .collect::<Vec<_>>();
                    tokio::time::timeout_at(
                        activation_deadline,
                        self.commit_with_app_skill_locks(
                            &current,
                            &cleanup_json,
                            &staged_skills,
                            commit,
                        ),
                    )
                    .await
                    .context("plugins.app_skill_commit_unsettled")??;
                    guard.parent = self
                        .crud_store
                        .find_package_installation(&current.id)
                        .await?
                        .context("plugins.not_found")?;
                }
                self.recover_app_skill_locks(&guard.parent).await?;
                if cleanup.registry_origin.is_none() || !cleanup.replaced_mcp_ids.is_empty() {
                    self.mcp_service.reload_after_plugin_change(&guard).await?;
                }
                if !cleanup.replaced_mcp_ids.is_empty() {
                    self.notify_mcp_changed(
                        &guard.parent.workspace_id,
                        cleanup
                            .children
                            .iter()
                            .map(|child| McpChangedItem {
                                name: child.key.clone(),
                                source_kind: McpSourceKind::Config,
                                action: McpChangedAction::Update,
                            })
                            .collect(),
                        now_timestamp_secs(),
                    )
                    .await;
                    self.cleanup_replaced_mcp(&guard, &cleanup).await?;
                }
                self.discard_app_skill_backups(&guard).await?;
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
                    cleanup_managed_update(parent)
                })
                .await;
            Ok(false)
        })
        .await;
        if let Err(error) = &result
            && error.to_string() == "plugins.app_skill_commit_unsettled"
        {
            return Err(plugin_error(
                request,
                AppStorage::disk_error(error).unwrap_or("plugins.interrupted"),
            ));
        }
        let mut rollback_failure = None;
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
            let from_registry = rollback.registry_origin.is_some();
            rollback.kind = "rollback_registry".into();
            rollback.registry_origin = None;
            rollback.update_failure =
                Some(recovery::failure_code(activation, rollback.update_phase.as_deref()).into());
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
                let restored = Box::pin(async {
                    #[cfg(test)]
                    anyhow::ensure!(
                        !REJECT_APP_ACTIVATION
                            .try_with(|fail_restore| *fail_restore)
                            .unwrap_or(false),
                        "apps.rollback_failed"
                    );
                    if recovery::pre_component_action(&guard.parent).is_some()
                        && self.abort_prepared_app(&guard, &rollback).await?
                    {
                        self.mcp_service
                            .reload_after_plugin_change(&guard)
                            .await
                            .ok();
                        return Ok(());
                    }
                    self.stop_plugin_execution(&guard, deadline).await?;
                    self.restore_registry_package(
                        Some((context, request)),
                        &guard,
                        &rollback,
                        &app_install,
                    )
                    .await?;
                    Ok::<_, anyhow::Error>(())
                })
                .await;
                if let Err(error) = restored {
                    rollback_failure = Some(recovery::failure_code(&error, Some("rollback")));
                    tracing::warn!(
                        phase = rollback.update_phase.as_deref().unwrap_or("legacy"),
                        activation = rollback.update_failure.as_deref().unwrap_or("unknown"),
                        rollback = rollback_failure,
                        "App activation and rollback failed"
                    );
                } else {
                    if let Ok(Some(parent)) = self
                        .crud_store
                        .find_package_installation(&guard.parent.id)
                        .await
                    {
                        self.publish_plugin_changed(&parent).await;
                    }
                    let reason = activation.to_string();
                    let code = AppStorage::disk_error(activation)
                        .or_else(|| AppStorage::capacity_error(&reason))
                        .unwrap_or(match reason.as_str() {
                            "apps.registry_oauth_identity_change" => {
                                "apps.registry_oauth_identity_change"
                            }
                            _ if from_registry => "apps.registry_previous_restored",
                            _ => "apps.previous_restored",
                        });
                    return Err(plugin_error(request, code));
                }
            }
        }
        let disk_failure = result.as_ref().err().and_then(|error| {
            AppStorage::disk_error(error).or_else(|| {
                (error.to_string() == "apps.disk_capacity").then_some("apps.disk_capacity")
            })
        });
        if let Some(code) = disk_failure
            && action.kind == "install"
            && guard.parent.kind == PackageKind::App
        {
            self.purge_failed_app_install(context, request, guard).await;
            return Err(plugin_error(request, code));
        }
        if let Err(error) = &result {
            if let Some(current) = self
                .crud_store
                .find_package_installation(&guard.parent.id)
                .await
                .map_err(|_| {
                    plugin_error(request, disk_failure.unwrap_or("plugins.inventory_failed"))
                })?
            {
                if current.pending_json.is_some() && !current.registry_cleanup_pending() {
                    let interrupted = self
                        .crud_store
                        .finish_plugin_mutation(
                            &current.id,
                            current.revision,
                            "interrupted",
                            Some(
                                rollback_failure
                                    .or(disk_failure)
                                    .or_else(|| {
                                        (action.kind == "rollback_registry").then(|| {
                                            recovery::failure_code(error, Some("rollback"))
                                        })
                                    })
                                    .unwrap_or_else(|| match error.to_string().as_str() {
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
                                    })
                                    .into(),
                            ),
                        )
                        .await;
                    if disk_failure.is_none() {
                        interrupted.map_err(|_| plugin_error(request, "plugins.interrupted"))?;
                    }
                }
            }
        }
        let parent = self
            .crud_store
            .find_package_installation(&guard.parent.id)
            .await
            .map_err(|_| {
                plugin_error(request, disk_failure.unwrap_or("plugins.inventory_failed"))
            })?;
        if let Some(code) = disk_failure
            && !parent
                .as_ref()
                .is_some_and(|parent| parent.registry_cleanup_pending())
        {
            self.publish_plugin_changed(&guard.parent).await;
            return Err(plugin_error(request, code));
        }
        self.publish_plugin_changed(parent.as_ref().unwrap_or(&guard.parent))
            .await;
        match parent {
            Some(parent) => Ok(PluginsMutationResponse {
                plugin: Some(
                    self.plugin_item_with_inventory(
                        Some(principal),
                        &parent,
                        &mut PluginNativeInventory::default(),
                    )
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
    async fn remove_package_for_action(
        &self,
        context: Option<&RequestContext>,
        request: &RequestId,
        guard: &PluginMutationGuard,
        action: &PackageAction,
    ) -> anyhow::Result<()> {
        if guard.parent.kind == PackageKind::App {
            if action.purge_data {
                self.app_resources
                    .purge(&guard.parent, action.failed_fresh_install)
                    .await?;
            } else {
                self.app_resources
                    .checkpoint(&guard.parent, "retained")
                    .await?;
            }
        }
        if action.failed_fresh_install {
            // This durable Remove owns a never-activated package. Reclaim its
            // files before a native uninstall needs room for a shared TOML.
            self.remove_package_files(guard, action).await?;
        } else if guard.parent.kind == PackageKind::App {
            self.discard_app_skill_backups(guard).await?;
        }
        let purge_native = action.purge_data || guard.parent.kind != PackageKind::App;
        let links = self
            .crud_store
            .list_plugin_components(&guard.parent.id)
            .await?;
        for link in links {
            let retired = link.diagnostic.as_deref() == Some(REGISTRY_RETIRED_COMPONENT);
            if purge_native || retired {
                self.remove_plugin_component(context, request, guard, &link)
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
        if !action.failed_fresh_install {
            self.remove_package_files(guard, action).await?;
        }
        if action.purge_data {
            if super::super::apps::dev::is_dev(&guard.parent) {
                // Dev List still reads this registration when a native
                // removal fails and the durable Remove is resumed later.
                guard
                    .fs(|parent| {
                        let root = Path::new(&parent.package_path)
                            .parent()
                            .context("apps.dev_invalid_storage")?;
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
                        Ok(())
                    })
                    .await?;
            }
            self.crud_store
                .delete_plugin_parent(&guard.parent.id, guard.parent.revision)
                .await?;
            if guard.parent.kind == PackageKind::App
                && !self.app_auto_unload_enabled(&guard.parent.workspace_id, &guard.parent.id)
                && self
                    .persist_app_auto_unload(&guard.parent.workspace_id, &guard.parent.id, true)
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
        Ok(())
    }

    async fn remove_package_files(
        &self,
        guard: &PluginMutationGuard,
        action: &PackageAction,
    ) -> anyhow::Result<()> {
        // Only Gateway-owned package/staging paths are removed. Data is
        // retained by default and only this parent's host data is purged.
        let purge_data = action.purge_data;
        let failed_fresh_install = action.failed_fresh_install;
        if failed_fresh_install {
            let parent = &guard.parent;
            let root = self
                .package_storage_root(&parent.workspace_id, PackageKind::App)
                .join(&parent.id);
            anyhow::ensure!(
                parent.kind == PackageKind::App
                    && parent.state == "removing"
                    && purge_data
                    && valid_app_storage_id(&parent.id)
                    && Path::new(&parent.package_path) == root.join("package")
                    && Path::new(&parent.data_path) == root.join("data"),
                "apps.invalid_path"
            );
        }
        guard
            .fs(move |parent| {
                let package = Path::new(&parent.package_path);
                if failed_fresh_install {
                    let root = package.parent().context("apps.invalid_path")?;
                    for dir in root.ancestors().take(3) {
                        match dir.symlink_metadata() {
                            Ok(meta) if meta.is_dir() => {}
                            Ok(_) => anyhow::bail!("apps.invalid_path"),
                            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                                return Ok(());
                            }
                            Err(error) => return Err(error.into()),
                        }
                    }
                    match std::fs::remove_file(root.join(APP_INSTALL_MARKER)) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                if package.exists() {
                    remove_owned_package_tree(package)?;
                }
                cleanup_managed_update(parent)?;
                if purge_data && Path::new(&parent.data_path).exists() {
                    std::fs::remove_dir_all(&parent.data_path)?;
                }
                Ok(())
            })
            .await
    }

    async fn prepare_retained_mcp_replacements(
        &self,
        guard: &PluginMutationGuard,
        action: &PackageAction,
        plan: &PackagePlan,
        obsolete: &[pioneer_entity::package_component::Model],
    ) -> anyhow::Result<Vec<pioneer_crud::RetainedMcpReplacement>> {
        let parent = &guard.parent;
        let oauth = self.gateway_secrets.mcp_oauth_persistence();
        let mut replacements = Vec::new();
        let mut writes = Vec::new();
        for link in obsolete {
            let Some(previous_id) = &link.mcp_installation_id else {
                continue;
            };
            let Some(child) = action.children.iter().find(|child| {
                child.kind == "mcp" && child.key == link.member_key && child.id != *previous_id
            }) else {
                continue;
            };
            let server = plan
                .components
                .iter()
                .find_map(|component| match component {
                    ComponentPlan::Mcp { member_key, server } if member_key == &child.key => {
                        Some(server)
                    }
                    _ => None,
                })
                .context("plugins.pending_invalid")?;
            let ownership = PluginOwnershipWrite {
                kind: parent.kind,
                plugin_id: parent.id.clone(),
                expected_revision: parent.revision,
                member_key: child.key.clone(),
                member_path: None,
                package_fingerprint: action.target_fingerprint.clone(),
                child_id: child.id.clone(),
            };
            let mut candidate = mcp::package::package_install_plan_mode(
                server,
                Path::new(&parent.package_path),
                Path::new(&parent.data_path),
                &parent.workspace_id,
                &ownership,
                false,
            )?;
            let mut item = candidate
                .items
                .pop()
                .filter(|item| item.is_valid())
                .context("plugins.component_install_failed")?;
            let mut installation = item
                .installation
                .take()
                .context("plugins.component_install_failed")?;
            let mut remap = BTreeMap::new();
            for (index, secret) in item.secrets.iter_mut().enumerate() {
                // GC reserves this namespace from the pending child ID.
                let fresh = format!("plugin_secret_{}_{index}", child.id);
                remap.insert(std::mem::replace(&mut secret.ref_id, fresh.clone()), fresh);
            }
            mcp::remap_owned_secret_refs(&mut installation, &remap);
            oauth.prepare_installation_storage(&child.id).await?;
            let mut record = mcp::installation_record_from_domain(&installation)?;
            record.id = Some(child.id.clone());
            replacements.push(pioneer_crud::RetainedMcpReplacement {
                previous_id: previous_id.clone(),
                ownership,
                installation: record,
            });
            writes.push((child.id.clone(), item.secrets));
        }
        if !writes.is_empty() {
            let mut snapshot = self.read_registry_secret_snapshot(action)?;
            let refs = snapshot.0.entry(ATTEMPT_MCP_REFS.into()).or_default();
            for (_, secrets) in &writes {
                refs.extend(secrets.iter().map(|secret| (secret.ref_id.clone(), None)));
            }
            // Record the attempt's refs before writing any of them. Continue
            // can repeat the same preparation, and rollback reclaims these refs.
            let mut json = zeroize::Zeroizing::new(serde_json::to_vec(&snapshot)?);
            self.gateway_secrets.put_registry_mcp_snapshot(
                action
                    .registry_secret_snapshot
                    .as_deref()
                    .context("plugins.pending_invalid")?,
                &mut json,
            )?;
            for (_, secrets) in writes {
                for secret in secrets {
                    self.gateway_secrets
                        .put_mcp_secret(&secret.ref_id, &secret.value, None)?;
                }
            }
        }
        Ok(replacements)
    }

    async fn cleanup_replaced_mcp(
        &self,
        guard: &PluginMutationGuard,
        action: &PackageAction,
    ) -> anyhow::Result<()> {
        if action.replaced_mcp_ids.is_empty() {
            return Ok(());
        }
        let snapshot = self.read_registry_secret_snapshot(action)?;
        for id in &action.replaced_mcp_ids {
            anyhow::ensure!(
                self.crud_store.find_mcp_server_installation_by_id(
                    "workspace", &guard.parent.workspace_id, id,
                ).await?.is_none(),
                "plugins.component_owner_changed"
            );
            self.mcp_service
                .oauth()
                .disconnect(id)
                .await
                .map_err(|_| anyhow::anyhow!("plugins.credential_cleanup_failed"))?;
        }
        let refs: std::collections::BTreeSet<_> = action
            .replaced_mcp_ids
            .iter()
            .filter_map(|id| snapshot.0.get(id))
            .flat_map(|refs| refs.keys().map(String::as_str))
            .collect();
        // Another installed native record may still own a deterministic ref.
        let mut unowned = refs;
        for (kind, _, payload) in self.crud_store.plugin_credential_retention().await? {
            if kind == "native" {
                for reference in serde_json::from_str::<Vec<pioneer_mcp::McpSecretRef>>(&payload)? {
                    unowned.remove(reference.ref_id.as_str());
                }
            }
        }
        let cleanup = self.gateway_secrets.delete_mcp_secrets(unowned);
        anyhow::ensure!(
            cleanup.failed.is_empty(),
            "plugins.credential_cleanup_failed"
        );
        Ok(())
    }

    async fn stage_registry_secrets(
        &self,
        guard: &PluginMutationGuard,
        action: &mut PackageAction,
    ) -> anyhow::Result<()> {
        let Some(previous) = action.registry_previous.as_ref() else {
            return Ok(());
        };
        if action.kind != "update" || previous.secrets_saved {
            return Ok(());
        }
        let snapshot_id = action
            .registry_secret_snapshot
            .get_or_insert_with(|| format!("plugin_secret_{}", pioneer_protocol::generate_id(21)));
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

    pub(in crate::message) fn stage_app_mcp_secret_refs(
        &self,
        id: &str,
        snapshot_id: &str,
        previous: Option<&pioneer_mcp::McpServerInstallation>,
        installation: &mut pioneer_mcp::McpServerInstallation,
        secrets: &mut Vec<pioneer_mcp::McpSecretMaterialization>,
    ) -> anyhow::Result<()> {
        let mut remap = BTreeMap::new();
        for mut secret in std::mem::take(secrets) {
            let reference = installation
                .secret_refs
                .iter()
                .find(|reference| reference.ref_id == secret.ref_id)
                .context("plugins.component_owner_changed")?;
            let old = previous.and_then(|previous| {
                previous
                    .secret_refs
                    .iter()
                    .find(|old| old.source == reference.source && old.name == reference.name)
            });
            if let Some(old) = old {
                let value = self
                    .gateway_secrets
                    .get_mcp_secret(&old.ref_id)?
                    .map(zeroize::Zeroizing::new);
                if value.as_deref() == Some(&secret.value) {
                    remap.insert(secret.ref_id, old.ref_id.clone());
                    continue;
                }
            }
            let fresh = format!("plugin_secret_{id}_{}", pioneer_protocol::generate_id(21));
            remap.insert(secret.ref_id.clone(), fresh.clone());
            secret.ref_id = fresh;
            secrets.push(secret);
        }
        mcp::remap_owned_secret_refs(installation, &remap);
        if !secrets.is_empty() {
            let mut snapshot: RegistrySecretSnapshot = serde_json::from_slice(
                &self
                    .gateway_secrets
                    .read_registry_mcp_snapshot(snapshot_id)?,
            )?;
            let refs = snapshot.0.entry(ATTEMPT_MCP_REFS.into()).or_default();
            refs.extend(secrets.iter().map(|secret| (secret.ref_id.clone(), None)));
            let mut json = zeroize::Zeroizing::new(serde_json::to_vec(&snapshot)?);
            self.gateway_secrets
                .put_registry_mcp_snapshot(snapshot_id, &mut json)?;
        }
        Ok(())
    }

    async fn cleanup_mcp_attempt_refs(
        &self,
        snapshot: &RegistrySecretSnapshot,
    ) -> anyhow::Result<()> {
        let Some(refs) = snapshot.0.get(ATTEMPT_MCP_REFS) else {
            return Ok(());
        };
        self.delete_unowned_app_mcp_refs(refs.keys().map(String::as_str).collect())
            .await
    }

    async fn delete_unowned_app_mcp_refs(
        &self,
        mut unowned: std::collections::BTreeSet<&str>,
    ) -> anyhow::Result<()> {
        if unowned.is_empty() {
            return Ok(());
        }
        for (kind, _, payload) in self.crud_store.plugin_credential_retention().await? {
            if kind == "native" {
                for reference in serde_json::from_str::<Vec<pioneer_mcp::McpSecretRef>>(&payload)? {
                    unowned.remove(reference.ref_id.as_str());
                }
            }
        }
        let cleanup = self.gateway_secrets.delete_mcp_secrets(unowned);
        anyhow::ensure!(
            cleanup.failed.is_empty(),
            "plugins.credential_cleanup_failed"
        );
        Ok(())
    }

    fn restore_registry_secrets(&self, snapshot: &RegistrySecretSnapshot) -> anyhow::Result<()> {
        for (reference, previous) in snapshot
            .0
            .iter()
            .filter(|(id, _)| id.as_str() != ATTEMPT_MCP_REFS)
            .flat_map(|(_, refs)| refs)
        {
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
        let mut refs_to_clean = std::collections::BTreeSet::new();
        if let Some(attempt) = snapshot.0.get(ATTEMPT_MCP_REFS) {
            refs_to_clean.extend(attempt.keys().map(String::as_str));
        }
        let parent = &guard.parent;
        for link in self.crud_store.list_plugin_components(&parent.id).await? {
            if link.diagnostic.as_deref() == Some(REGISTRY_RETIRED_COMPONENT) {
                continue; // Native uninstall owns these secrets.
            }
            let Some(id) = link.mcp_installation_id.as_deref() else {
                continue;
            };
            // Look up only the native ID still linked to this App. An
            // earlier retirement may already have released a different ID.
            let row = self
                .crud_store
                .find_mcp_server_installation_by_id("workspace", &parent.workspace_id, id)
                .await?
                .context("plugins.component_owner_changed")?;
            if action.registry_origin.is_none() {
                let installation = crate::mcp_service::installation_from_record(&row)?;
                self.mcp_service
                    .oauth()
                    .finish_app_replacement(id, &installation)
                    .await
                    .map_err(|_| anyhow::anyhow!("plugins.credential_cleanup_failed"))?;
            }
            let Some(previous) = snapshot.0.get(id) else {
                continue;
            };
            let refs: Vec<pioneer_mcp::McpSecretRef> = serde_json::from_str(&row.secret_refs_json)?;
            let current = refs
                .into_iter()
                .map(|r| r.ref_id)
                .collect::<std::collections::BTreeSet<_>>();
            refs_to_clean.extend(
                previous
                    .keys()
                    .filter(|id| !current.contains(*id))
                    .map(String::as_str),
            );
        }
        self.delete_unowned_app_mcp_refs(refs_to_clean).await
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
        caller: Option<(Option<&RequestContext>, &RequestId)>,
        guard: &PluginMutationGuard,
        action: &PackageAction,
        app_install: &Option<Arc<AppInstallAdmission>>,
    ) -> anyhow::Result<Option<(pioneer_crud::PackageRecord, PackageAction)>> {
        self.recover_app_skill_locks(&guard.parent).await?;
        let previous = action
            .registry_previous
            .as_ref()
            .context("plugins.pending_invalid")?;
        let expected = previous.fingerprint.clone();
        let limits = guard.limits;
        let admission = app_install.clone();
        let previous_state = previous.clone();
        let retained = action.from_retained;
        let checkpoint_required = matches!(
            action.update_phase.as_deref(),
            Some("components" | "validating")
        );
        let data = action
            .update_phase
            .as_ref()
            .map(|_| self.managed_update_data(&guard.parent))
            .transpose()?;
        if checkpoint_required {
            let rollback_data = data.clone().context("apps.data_checkpoint_failed")?;
            let prior = previous_state.clone();
            guard
                .fs_prepare(move |parent, _| {
                    read_registry_links(Path::new(&parent.package_path), &prior)?;
                    recovery::check_restore_data(&rollback_data, true)?;
                    Ok(())
                })
                .await?;
            self.app_resources
                .restore(&guard.parent, &action.target_fingerprint)
                .await?;
        }
        let (plan, journal) = guard
            .fs(move |parent| {
                let _admission = admission;
                let package = Path::new(&parent.package_path);
                let journal = read_registry_links(package, &previous_state)?;
                if let Some(data) = data {
                    recovery::restore_data(&data, checkpoint_required)?;
                }
                restore_update_files(package, retained)?;
                let plan = if retained {
                    None
                } else {
                    Some(
                        installed_package(
                            parent,
                            &tokio_util::sync::CancellationToken::new(),
                            limits,
                            &expected,
                        )?
                        .1,
                    )
                };
                Ok((plan, journal))
            })
            .await?;
        let PreviousAppJournal {
            links: previous_links,
            retained_metadata,
        } = journal;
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
                let (context, request) = caller.context("apps.recovery_requires_manager")?;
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
        let metadata = match retained_metadata {
            Some((manifest_json, localizations_json)) => pioneer_crud::PreparedAppMetadata {
                slug: guard.parent.name.clone(),
                manifest_json,
                localizations_json,
                fingerprint: previous.fingerprint.clone(),
            },
            None => pioneer_crud::PreparedAppMetadata::from_package(
                plan.as_ref()
                    .and_then(|plan| plan.app.as_ref())
                    .context("plugins.package_changed")?,
            )?,
        };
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
        let secrets = if previous.secrets_saved {
            self.read_registry_secret_snapshot(action)?
        } else {
            RegistrySecretSnapshot::default()
        };
        self.restore_registry_secrets(&secrets)?;
        let restored_members = self
            .restore_app_native_components(guard, &previous_links, &current)
            .await?;
        let restore = PackageAction {
            kind: "rollback_registry".into(),
            target_fingerprint: previous.fingerprint.clone(),
            children: previous_links
                .iter()
                .filter_map(|link| {
                    if link.diagnostic.as_deref() == Some(REGISTRY_RETIRED_COMPONENT)
                        || current.contains(link)
                        || link
                            .skill_id
                            .as_ref()
                            .or(link.mcp_installation_id.as_ref())
                            .is_some_and(|id| restored_members.contains(id))
                        // Retirement changes the link only. The previous
                        // native object and its credentials are still intact.
                        || ((link.skill_id.is_some() || link.mcp_installation_id.is_some())
                            && current.iter().any(|retired| {
                                same_member(retired, link)
                                    && retired.skill_id == link.skill_id
                                    && retired.mcp_installation_id == link.mcp_installation_id
                                    && retired.diagnostic.as_deref()
                                        == Some(REGISTRY_RETIRED_COMPONENT)
                            }))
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
        if let Some(plan) = &plan {
            if !restore.children.is_empty() {
                let (context, request) = caller.context("apps.recovery_requires_manager")?;
                Box::pin(self.apply_plugin_components(
                    context,
                    request,
                    guard,
                    &restore,
                    plan,
                    app_install,
                ))
                .await?;
            }
            self.restore_registry_secrets(&secrets)?;
        }
        self.crud_store
            .reconcile_app_components(&guard.parent.id, guard.parent.revision, &previous_links)
            .await?;
        let removal = if action.retain_after_rollback {
            let removal = PackageAction {
                kind: "remove".into(),
                retained_mcp: plan
                    .as_ref()
                    .map_or_else(|| action.retained_mcp.clone(), retained_mcp_fingerprints),
                cleanup_refs: action.registry_secret_snapshot.iter().cloned().collect(),
                ..Default::default()
            };
            // Publish a resumable Remove only after the previous links,
            // files and native records agree with their Skill provenance.
            let parent = self
                .crud_store
                .resume_plugin_mutation(
                    &guard.parent.workspace_id,
                    &guard.parent.id,
                    guard.parent.revision,
                    guard
                        .parent
                        .pending_json
                        .as_deref()
                        .context("plugins.pending_missing")?,
                    &serde_json::to_string(&removal)?,
                    "removing",
                )
                .await?;
            Some((parent, removal))
        } else if let Some(plan) = &plan {
            self.crud_store
                .prepare_plugin_reload(&guard.parent.id, guard.parent.revision)
                .await?;
            self.crud_store
                .finish_plugin_mutation(
                    &guard.parent.id,
                    guard.parent.revision,
                    "installed",
                    Some(serde_json::to_string(&public_diagnostics(plan))?),
                )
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
            None
        } else {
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
            None
        };
        let oauth = self.gateway_secrets.mcp_oauth_persistence();
        for id in previous_links
            .iter()
            .filter_map(|link| link.mcp_installation_id.as_deref())
        {
            if oauth.discard_app_replacement(id).await.is_err() {
                tracing::warn!("App rollback could not reclaim an OAuth replacement marker");
            }
        }
        if self.cleanup_mcp_attempt_refs(&secrets).await.is_err() {
            tracing::warn!("App rollback left attempt secrets for garbage collection");
        }
        self.discard_registry_secret_snapshot(action);
        if removal.is_none() {
            let _ = guard.fs(|parent| cleanup_managed_update(parent)).await;
        }
        Ok(removal)
    }

    async fn discard_app_skill_backups(&self, guard: &PluginMutationGuard) -> anyhow::Result<()> {
        let root = retained_native_root(Path::new(&guard.parent.package_path));
        if !root.try_exists()? {
            return Ok(());
        }
        for link in self
            .crud_store
            .list_plugin_components(&guard.parent.id)
            .await?
        {
            if let Some(id) = link.skill_id {
                self.discard_app_skill_backup(&root, &guard.parent, &SkillId::new(id)?)
                    .await?;
            }
        }
        Ok(())
    }

    async fn restore_app_native_components(
        &self,
        guard: &PluginMutationGuard,
        previous: &[pioneer_entity::package_component::Model],
        current: &[pioneer_entity::package_component::Model],
    ) -> anyhow::Result<std::collections::BTreeSet<String>> {
        let root = retained_native_root(Path::new(&guard.parent.package_path));
        let mut restored_members = std::collections::BTreeSet::new();
        for old in previous {
            let Some(link) = current.iter().find(|link| {
                link.kind == old.kind
                    && link.member_key == old.member_key
                    && link.skill_id == old.skill_id
                    && link.mcp_installation_id == old.mcp_installation_id
            }) else {
                continue;
            };
            let Some(id) = link.skill_id.as_ref().or(link.mcp_installation_id.as_ref()) else {
                continue;
            };
            let ownership = PluginOwnershipWrite {
                kind: guard.parent.kind,
                plugin_id: guard.parent.id.clone(),
                expected_revision: guard.parent.revision,
                member_key: old.member_key.clone(),
                member_path: old.member_path.clone(),
                package_fingerprint: old.package_fingerprint.clone().unwrap_or_default(),
                child_id: id.clone(),
            };
            if link.skill_id.is_some() {
                if self.restore_app_skill(&root, &ownership).await? {
                    restored_members.insert(id.clone());
                }
                continue;
            }
            let file = match std::fs::File::open(app_mcp_journal_path(&root, id)) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            let previous: pioneer_crud::McpServerInstallationRecord =
                serde_json::from_reader(file)?;
            let current = self
                .crud_store
                .find_mcp_server_installation_by_id("workspace", &guard.parent.workspace_id, id)
                .await?
                .context("plugins.component_owner_changed")?;
            anyhow::ensure!(
                previous.id.as_ref() == Some(id)
                    && previous.scope_kind == current.scope_kind
                    && previous.scope_key == current.scope_key
                    && previous.name == current.name,
                "plugins.component_owner_changed"
            );
            if previous != current {
                let restored_id = self
                    .crud_store
                    .upsert_mcp_server_installation_with_plugin_native_change(
                        &previous,
                        &pioneer_crud::McpAuditEventRecord {
                            turn_id: None,
                            server_installation_id: Some(id.clone()),
                            server_name: previous.name.clone(),
                            raw_tool_name: None,
                            callable_name: None,
                            catalog_version: None,
                            action: "update".into(),
                            decision: "allowed".into(),
                            reason_code: Some("app_update_rollback".into()),
                            details_json: "{}".into(),
                            created_at_unix: now_timestamp_secs(),
                        },
                        Some(&ownership),
                        None,
                        previous.updated_at_unix,
                    )
                    .await?;
                anyhow::ensure!(restored_id == *id, "plugins.component_owner_changed");
            }
            restored_members.insert(id.clone());
        }
        Ok(restored_members)
    }

    async fn preserve_app_mcp(&self, guard: &PluginMutationGuard, id: &str) -> anyhow::Result<()> {
        let root = retained_native_root(Path::new(&guard.parent.package_path));
        let path = app_mcp_journal_path(&root, id);
        if path.exists() {
            return guard.fs(move |_| sync_app_native_journal_dir(&root)).await;
        }
        let previous = self
            .crud_store
            .find_mcp_server_installation_by_id("workspace", &guard.parent.workspace_id, id)
            .await?
            .context("plugins.component_owner_changed")?;
        guard
            .fs(move |_| {
                std::fs::create_dir_all(&root)?;
                let mut file = tempfile::NamedTempFile::new_in(&root)?;
                file.write_all(&serde_json::to_vec(&previous)?)?;
                file.as_file().sync_all()?;
                file.persist(path)?;
                sync_app_native_journal_dir(&root)
            })
            .await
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
        context: Option<&RequestContext>,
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
        context: Option<&RequestContext>,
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
                    if action.kind == "update"
                        && action.registry_previous.is_some()
                        && current.and_then(|link| link.mcp_installation_id.as_deref())
                            == Some(reserved.id.as_str())
                    {
                        self.preserve_app_mcp(guard, &reserved.id).await?;
                    }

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
                        action.mcp_oauth_mode(),
                        action.registry_secret_snapshot.as_deref(),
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
                if action.registry_origin.is_some()
                    || (action.kind == "update" && action.update_phase.is_some())
                    || action.kind == "rollback_registry"
                    || action.from_retained
                {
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
                    self.remove_plugin_component(Some(context), request, &guard, link)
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

fn restore_update_files(package: &Path, retained: bool) -> anyhow::Result<()> {
    let backup = package.with_file_name("package-backup");
    let staged = package.with_file_name("package-next");
    // When the backup exists, the live name (if present) holds the failed
    // candidate. A retained App had no live package before this attempt.
    if (retained || backup.exists()) && package.exists() {
        anyhow::ensure!(!staged.exists(), "plugins.package_repair_required");
        std::fs::rename(package, &staged)?;
    }
    // Free candidate blocks before restoring the live directory entry or any
    // native files. The journal and the previous package survive every step.
    remove_owned_package_tree(&staged)?;
    if !retained && backup.exists() {
        std::fs::rename(backup, package)?;
    }
    Ok(())
}

fn valid_app_storage_id(id: &str) -> bool {
    id.len() == 21
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn app_mcp_journal_path(root: &Path, id: &str) -> PathBuf {
    root.join(format!("mcp-{}.json", hex::encode(Sha256::digest(id))))
}

fn cleanup_data_staging(package: &Path) -> anyhow::Result<()> {
    for name in ["data-before-update", "data-copying", "data-rejected"] {
        remove_owned_package_tree(&package.with_file_name(name))?;
    }
    Ok(())
}

fn cleanup_managed_update(parent: &pioneer_crud::PackageRecord) -> anyhow::Result<()> {
    let package = Path::new(&parent.package_path);
    if parent.kind == PackageKind::App && !super::super::apps::dev::is_dev(parent) {
        cleanup_data_staging(package)?;
    }
    cleanup_update_files(package)
}

fn cleanup_update_files(package: &Path) -> anyhow::Result<()> {
    for name in ["package-next", "package-backup", "package-retained-native"] {
        remove_owned_package_tree(&package.with_file_name(name))?;
    }
    match std::fs::remove_file(package.with_file_name(REGISTRY_LINKS_FILE)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn prepare_update_files(
    snapshot: &Snapshot,
    staged: &Path,
    kind: PackageKind,
    journal: Option<Vec<u8>>,
    parent_lock: Arc<tokio::sync::OwnedMutexGuard<()>>,
    expected: &str,
) -> anyhow::Result<super::super::package_delivery::TemporaryDirectory> {
    let mut cleanup = super::super::package_delivery::TemporaryDirectory::new()?;
    // The parent mutex and absence of an active update protect these paths.
    for path in [
        staged.to_owned(),
        staged.with_file_name("package-backup"),
        retained_native_root(staged),
    ] {
        remove_owned_package_tree(&path)?;
    }
    if kind == PackageKind::App {
        cleanup_data_staging(staged)?;
    }
    publish_package(snapshot, staged)?;
    cleanup.own_package_update(
        staged.to_owned(),
        journal
            .as_ref()
            .map(|_| staged.with_file_name(REGISTRY_LINKS_FILE)),
        parent_lock,
    );
    let copy = if kind == PackageKind::App {
        Snapshot::capture_file_backed(staged, snapshot.limits(), |_| false, || false)?
    } else {
        Snapshot::capture(staged, snapshot.limits(), || false)?
    };
    verify_package_digest(&copy.checked_tree_digest()?, expected)?;
    if let Some(bytes) = journal {
        persist_registry_links(staged, &bytes)?;
    }
    Ok(cleanup)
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

    #[tokio::test]
    async fn begin_and_reserve_cleanup_uses_only_the_settled_package_state() {
        use std::cell::Cell;
        for previous in [None, Some((4, None)), Some((4, Some("retained")))] {
            let root = tempfile::tempdir().unwrap();
            let staging = root.path().join(if previous.is_some() {
                "package-next"
            } else {
                "package"
            });
            let journal = root.path().join(REGISTRY_LINKS_FILE);
            std::fs::create_dir(&staging).unwrap();
            std::fs::write(&journal, "previous plan").unwrap();
            let parent = Cell::new(previous);
            let committed = Some((
                previous.map_or(1, |(revision, _)| revision + 1),
                Some("update"),
            ));

            // A read before the writer fence can say the old revision is
            // still active, or that a fresh parent does not exist at all.
            assert_eq!(parent.get(), previous);
            let observed = observe_settled_package(
                async {
                    tokio::task::yield_now().await;
                    parent.set(committed);
                    Ok(())
                },
                async { Ok(parent.get()) },
            )
            .await
            .unwrap();
            if observed == previous {
                std::fs::remove_dir_all(&staging).unwrap();
                std::fs::remove_file(&journal).unwrap();
            }
            assert_eq!(observed, committed);
            assert!(staging.is_dir() && journal.is_file());

            let attempted_read = Cell::new(false);
            tokio::select! {
                biased;
                _ = observe_settled_package(std::future::pending(), async {
                    attempted_read.set(true);
                    Ok(previous)
                }) => panic!("unsettled write was observed"),
                _ = std::future::ready(()) => {}
            }
            assert!(!attempted_read.get());
            assert!(staging.is_dir() && journal.is_file());

            let unknown =
                observe_settled_package(async { anyhow::bail!("writer unavailable") }, async {
                    attempted_read.set(true);
                    Ok(previous)
                })
                .await;
            assert!(unknown.is_err());
            assert!(!attempted_read.get());
            assert!(staging.is_dir() && journal.is_file());

            // A settled rollback still permits reclaiming this exact attempt.
            parent.set(previous);
            let unchanged = observe_settled_package(async { Ok(()) }, async { Ok(parent.get()) })
                .await
                .unwrap();
            assert_eq!(unchanged, previous);
            if previous.is_some() {
                cleanup_update_files(&staging).unwrap();
            } else {
                std::fs::remove_dir_all(&staging).unwrap();
            }
            assert!(!staging.exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn rollback_discards_readonly_dev_snapshot_and_restores_the_live_package() {
        use std::fs;
        use std::os::unix::fs::{PermissionsExt, symlink};

        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        fs::create_dir_all(source.join("assets")).unwrap();
        fs::write(source.join("assets/candidate"), "new").unwrap();
        for path in [source.join("assets"), source.clone()] {
            fs::set_permissions(path, fs::Permissions::from_mode(0o555)).unwrap();
        }
        let snapshot = Snapshot::capture(&source, pioneer_apps::SOURCE_LIMITS, || false).unwrap();
        let package = root.path().join("package");
        let staged = package.with_file_name("package-next");
        fs::create_dir(&package).unwrap();
        fs::write(package.join("previous"), "old").unwrap();
        publish_package(&snapshot, &staged).unwrap();
        assert_eq!(
            fs::metadata(staged.join("assets"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o555
        );
        swap_package_after_stop(&package).unwrap();

        // Simulate an interrupted candidate after activation began. Even if
        // a native process left a link here, cleanup must not chmod its target.
        fs::set_permissions(&package, fs::Permissions::from_mode(0o755)).unwrap();
        symlink(&source, package.join("outside")).unwrap();
        fs::set_permissions(&package, fs::Permissions::from_mode(0o555)).unwrap();
        restore_update_files(&package, false).unwrap();
        restore_update_files(&package, false).unwrap();

        assert_eq!(fs::read_to_string(package.join("previous")).unwrap(), "old");
        assert!(!staged.exists());
        assert!(!package.with_file_name("package-backup").exists());
        for path in [source.join("assets"), source.clone()] {
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o555
            );
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        assert_eq!(
            fs::read_to_string(source.join("assets/candidate")).unwrap(),
            "new"
        );
    }

    #[test]
    fn reversible_local_updates_defer_oauth_until_the_cleanup_checkpoint() {
        use mcp::PackageMcpOAuth::{Deferred, Immediate, Preserve};

        let mut action = PackageAction {
            kind: "update".into(),
            registry_previous: Some(RegistryPrevious {
                upload_id: String::new(),
                fingerprint: String::new(),
                components: Vec::new(),
                links_sha256: None,
                secrets_saved: false,
                journal_bytes: None,
            }),
            ..Default::default()
        };
        assert!(action.mcp_oauth_mode() == Deferred);

        action.registry_origin = Some(AppRegistryIdentity {
            registry: "https://registry.example".into(),
            app_id: "sheets".into(),
            developer_id: "fixture-developer".into(),
        });
        assert!(action.mcp_oauth_mode() == Preserve);
        action.kind = "rollback_registry".into();
        assert!(action.mcp_oauth_mode() == Deferred);
        action.kind = "registry_cleanup".into();
        assert!(action.mcp_oauth_mode() == Immediate);
    }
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
    fn rollback_resumes_after_the_first_rename_without_touching_data() {
        let root = tempfile::tempdir().unwrap();
        let package = root.path().join("package");
        let next = root.path().join("package-next");
        let backup = root.path().join("package-backup");
        std::fs::create_dir(&backup).unwrap();
        std::fs::write(backup.join("content"), "previous").unwrap();
        std::fs::create_dir(&next).unwrap();
        std::fs::write(next.join("content"), "candidate").unwrap();
        std::fs::write(root.path().join("data"), "unchanged").unwrap();

        restore_update_files(&package, false).unwrap();
        restore_update_files(&package, false).unwrap();
        assert_eq!(
            std::fs::read_to_string(package.join("content")).unwrap(),
            "previous"
        );
        assert_eq!(
            std::fs::read_to_string(root.path().join("data")).unwrap(),
            "unchanged"
        );
        assert!(!next.exists());
        assert!(!backup.exists());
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
