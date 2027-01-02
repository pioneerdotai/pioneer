//! Update checkpoints live in the existing revision-owned package journal.
//! Only the installed package and committed component links authorize abandoning
//! a prepared update. Never infer success from a missing temporary directory.
use super::*;
use std::fs;

pub(super) fn pre_component_action(parent: &pioneer_crud::PackageRecord) -> Option<PackageAction> {
    let action: PackageAction = serde_json::from_str(parent.pending_json.as_deref()?).ok()?;
    action.validate().ok()?;
    let previous = action.registry_previous.as_ref()?;
    (parent.kind == PackageKind::App
        && !crate::message::apps::dev::is_dev(parent)
        && matches!(parent.state.as_str(), "updating" | "interrupted")
        && matches!(action.kind.as_str(), "update" | "rollback_registry")
        && !action.from_retained
        && !action.retain_after_rollback
        && !action.activation_committed
        && action.cleanup_refs.is_empty()
        && !action.purge_data
        && (matches!(
            action.update_phase.as_deref(),
            Some("prepared" | "switching")
        ) || (action.update_phase.is_none() && !previous.secrets_saved))
        && previous.fingerprint == parent.package_fingerprint
        && previous.upload_id == parent.source_upload_id
        && previous.links_sha256.is_some())
    .then_some(action)
}

pub(super) fn failure_code(error: &anyhow::Error, phase: Option<&str>) -> &'static str {
    if let Some(code) =
        AppStorage::disk_error(error).or_else(|| AppStorage::capacity_error(&error.to_string()))
    {
        return code;
    }
    match error.to_string().as_str() {
        "plugins.component_install_failed" => "plugins.component_install_failed",
        "apps.registry_oauth_identity_change" => "apps.registry_oauth_identity_change",
        "apps.recovery_requires_manager" => "apps.recovery_requires_manager",
        "apps.mcp_probe_failed" => "apps.mcp_probe_failed",
        "apps.runtime_probe_failed" => "apps.runtime_probe_failed",
        "apps.data_checkpoint_failed" => "apps.data_checkpoint_failed",
        "plugins.package_changed" => "plugins.package_changed",
        "CLI graph publication changed during stop; retry required"
        | "CLI fallback publication changed during stop" => "apps.session_changed",
        _ => match phase {
            Some("prepared") => "apps.stop_failed",
            Some("switching") => "apps.switch_failed",
            Some("components") => "apps.components_failed",
            Some("validating") => "apps.activation_failed",
            Some("rollback") => "apps.rollback_failed",
            _ => "plugins.repair_required",
        },
    }
}

pub(in crate::message::packages) fn add_recovery_diagnostics(
    parent: &pioneer_crud::PackageRecord,
    diagnostics: &mut Vec<PluginDiagnostic>,
) {
    let Some(action) = parent
        .pending_json
        .as_deref()
        .and_then(|s| serde_json::from_str::<PackageAction>(s).ok())
    else {
        return;
    };
    if action.registry_previous.is_none()
        || !matches!(action.kind.as_str(), "update" | "rollback_registry")
        || action.activation_committed
        || crate::message::apps::dev::is_dev(parent)
    {
        return;
    }
    let code = if action.retain_after_rollback {
        "app_rollback_then_remove"
    } else if action.kind == "update" {
        "app_update_pending"
    } else {
        "app_rollback_pending"
    };
    diagnostics.push(PluginDiagnostic {
        code: code.into(),
        path: String::new(),
        message: action
            .update_phase
            .as_deref()
            .unwrap_or("legacy")
            .to_owned(),
    });
    for (key, text) in [
        ("app_previous_version", action.previous_version.as_deref()),
        ("app_target_version", action.target_version.as_deref()),
        ("app_update_failure", action.update_failure.as_deref()),
        (
            "app_recovery_failure",
            parent
                .last_error
                .as_deref()
                .filter(|s| s.starts_with("apps.") || s.starts_with("plugins.")),
        ),
    ] {
        if let Some(text) = text.filter(|s| s.len() <= 128 && !s.chars().any(char::is_control)) {
            diagnostics.push(PluginDiagnostic {
                code: key.into(),
                path: String::new(),
                message: text.to_owned(),
            });
        }
    }
}

impl MessageProcessor {
    /// First reconciliation pass, after the runtime owner fenced every old VM.
    /// Only roll back a crashed reversible attempt. Never invent an RPC principal
    /// for native installs/uninstalls or reinterpret a pending removal.
    pub(in crate::message) async fn recover_crashed_activation(
        &self,
        observed: &pioneer_crud::PackageRecord,
    ) -> anyhow::Result<()> {
        if observed.state != "interrupted" || crate::message::apps::dev::is_dev(observed) {
            return Ok(());
        }
        let Some(pending) = observed.pending_json.as_deref() else {
            return Ok(());
        };
        let Ok(mut action) = serde_json::from_str::<PackageAction>(pending) else {
            return Ok(());
        };
        if !matches!(action.kind.as_str(), "update" | "rollback_registry")
            || action.activation_committed
            || action.purge_data
            || action.retain_after_rollback
            || !action.cleanup_refs.is_empty()
            || action.registry_previous.is_none()
            || !matches!(
                action.update_phase.as_deref(),
                Some("components" | "validating")
            )
            || action.validate().is_err()
        {
            return Ok(());
        }
        let mut guard = self
            .acquire_plugin_mutation(&observed.workspace_id, &observed.id, observed.revision)
            .await?;
        if !same_package_revision(observed, &guard.parent)
            || guard.parent.state != "interrupted"
            || guard.parent.last_error.as_deref() != Some("plugins.interrupted")
        {
            return Ok(());
        }
        self.managed_update_data(&guard.parent)?;
        let admission = Some(
            self.try_app_install(&observed.workspace_id, app_install_key(observed))
                .await?,
        );
        let previous = action
            .registry_previous
            .clone()
            .context("plugins.pending_invalid")?;
        let links = self.crud_store.list_plugin_components(&observed.id).await?;
        let can_recover = guard
            .fs_prepare(move |parent, _| {
                let package = Path::new(&parent.package_path);
                for dir in package.ancestors().skip(1).take(3) {
                    anyhow::ensure!(dir.symlink_metadata()?.is_dir(), "apps.invalid_path");
                }
                let journal = read_registry_links(package, &previous)?;
                Ok(links.iter().all(|current| {
                    journal.links.iter().any(|old| {
                        current.kind == old.kind
                            && current.member_key == old.member_key
                            && current.mcp_installation_id == old.mcp_installation_id
                            && current.skill_id == old.skill_id
                    })
                }))
            })
            .await?;
        if !can_recover
            || self
                .crud_store
                .app_has_active_agents(&observed.workspace_id, &observed.id)
                .await?
        {
            return Ok(());
        }
        action.kind = "rollback_registry".into();
        action.registry_origin = None;
        action
            .update_failure
            .get_or_insert_with(|| "plugins.interrupted".into());
        guard.parent = self
            .crud_store
            .resume_plugin_mutation(
                &observed.workspace_id,
                &observed.id,
                observed.revision,
                pending,
                &serde_json::to_string(&action)?,
                "updating",
            )
            .await?;
        let result = Box::pin(async {
            self.stop_plugin_execution(&guard, self.agent_manager.control_operation_deadline())
                .await?;
            self.restore_registry_package(None, &guard, &action, &admission)
                .await?;
            Ok::<_, anyhow::Error>(())
        })
        .await;
        if let Err(error) = &result {
            self.crud_store
                .finish_plugin_mutation(
                    &guard.parent.id,
                    guard.parent.revision,
                    "interrupted",
                    Some(failure_code(error, Some("rollback")).into()),
                )
                .await?;
        }
        self.publish_plugin_changed(&guard.parent).await;
        result
    }

    pub(super) async fn save_update_phase(
        &self,
        guard: &PluginMutationGuard,
        action: &mut PackageAction,
        phase: &str,
    ) -> anyhow::Result<()> {
        action.update_phase = Some(phase.into());
        self.crud_store
            .replace_plugin_pending(
                &guard.parent.id,
                guard.parent.revision,
                &serde_json::to_string(action)?,
            )
            .await
    }

    pub(super) async fn abort_prepared_app(
        &self,
        guard: &PluginMutationGuard,
        action: &PackageAction,
    ) -> anyhow::Result<bool> {
        let Some(previous) = action.registry_previous.clone() else {
            return Ok(false);
        };
        let links = self
            .crud_store
            .list_plugin_components(&guard.parent.id)
            .await?;
        let limits = guard.limits;
        let switching = action.update_phase.as_deref() == Some("switching");
        let valid = guard
            .fs_prepare(move |parent, cancel| {
                let package = Path::new(&parent.package_path);
                for dir in package.ancestors().skip(1).take(3) {
                    anyhow::ensure!(dir.symlink_metadata()?.is_dir(), "apps.invalid_path");
                }
                let backup = package.with_file_name("package-backup");
                if (backup.try_exists()? && !switching)
                    || package.with_file_name("data-rejected").try_exists()?
                    || (package.with_file_name("data-before-update").try_exists()?
                        && !Path::new(&parent.data_path).symlink_metadata()?.is_dir())
                {
                    return Ok(None);
                }
                let old = read_registry_links(package, &previous)?;
                if old.links != links || old.retained_metadata.is_some() {
                    return Ok(None);
                }
                // A crash can occur between the two renames. No native mutation
                // is admitted until "components" is durable. Verify the old tree
                // under its actual name before discarding any candidate files.
                if backup.try_exists()? {
                    anyhow::ensure!(backup.symlink_metadata()?.is_dir(), "apps.invalid_path");
                    let mut original = parent.clone();
                    original.package_path =
                        backup.to_str().context("apps.invalid_path")?.to_owned();
                    verified_package(&original, cancel, limits)?;
                    restore_update_files(package, false)?;
                }
                anyhow::ensure!(package.symlink_metadata()?.is_dir(), "apps.invalid_path");
                let (_, plan) = verified_package(parent, cancel, limits)?;
                Ok(Some(serde_json::to_string(&public_diagnostics(&plan))?))
            })
            .await?;
        let Some(diagnostics) = valid else {
            return Ok(false);
        };
        // The mutex spans verification, commit and cleanup. Startup uses the
        // same lock and a maintenance-scoped store after settling old writers.
        self.crud_store
            .finish_plugin_mutation(
                &guard.parent.id,
                guard.parent.revision,
                "installed",
                Some(diagnostics),
            )
            .await?;
        self.discard_registry_secret_snapshot(action);
        if guard
            .fs(|parent| cleanup_managed_update(parent))
            .await
            .is_err()
        {
            tracing::warn!("App update staging cleanup deferred to startup");
        }
        Ok(true)
    }

    pub(super) fn managed_update_data(
        &self,
        parent: &pioneer_crud::PackageRecord,
    ) -> anyhow::Result<PathBuf> {
        let root = self
            .package_storage_root(&parent.workspace_id, PackageKind::App)
            .join(&parent.id);
        anyhow::ensure!(
            parent.kind == PackageKind::App
                && valid_app_storage_id(&parent.id)
                && !crate::message::apps::dev::is_dev(parent)
                && Path::new(&parent.package_path) == root.join("package")
                && Path::new(&parent.data_path) == root.join("data"),
            "apps.invalid_path"
        );
        Ok(root.join("data"))
    }

    pub(super) fn app_update_needs_probe(
        &self,
        parent: &pioneer_crud::PackageRecord,
    ) -> anyhow::Result<bool> {
        Ok(parent.enabled
            && !crate::message::apps::dev::is_dev(parent)
            && pioneer_apps::AppManifest::parse(
                parent
                    .app_manifest_json
                    .as_deref()
                    .context("apps.invalid_manifest")?
                    .as_bytes(),
            )?
            .runtime()
            .is_some())
    }
}

// No guest is running while this snapshot is made. Never follow guest links,
// hard-link mutable files, or publish a partial copy as a rollback source.
pub(in crate::message) fn copy_tree(
    from: &Path,
    to: &Path,
    depth: usize,
    cancel: &tokio_util::sync::CancellationToken,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        depth < 128 && from.symlink_metadata()?.is_dir(),
        "apps.data_checkpoint_failed"
    );
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(to)?;
    for entry in fs::read_dir(from)? {
        anyhow::ensure!(!cancel.is_cancelled(), "apps.cancelled");
        let entry = entry?;
        let ty = entry.file_type()?;
        let target = to.join(entry.file_name());
        if ty.is_dir() {
            copy_tree(&entry.path(), &target, depth + 1, cancel)?;
        } else {
            anyhow::ensure!(ty.is_file(), "apps.data_checkpoint_failed");
            fs::copy(entry.path(), &target)?;
            fs::File::open(&target)?.sync_all()?;
        }
    }
    sync_dir(to)?;
    fs::set_permissions(to, from.metadata()?.permissions())?;
    Ok(())
}
fn sync_dir(dir: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    fs::File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

fn verify_data_root(data: &Path) -> anyhow::Result<()> {
    for dir in data.ancestors().skip(1).take(3) {
        anyhow::ensure!(dir.symlink_metadata()?.is_dir(), "apps.invalid_path");
    }
    Ok(())
}

pub(super) fn require_checkpoint(data: &Path) -> anyhow::Result<()> {
    verify_data_root(data)?;
    anyhow::ensure!(
        data.with_file_name("data-before-update")
            .symlink_metadata()
            .is_ok_and(|m| m.is_dir())
            && !data.with_file_name("data-rejected").try_exists()?,
        "apps.data_checkpoint_failed"
    );
    Ok(())
}

pub(super) fn checkpoint_data(
    data: &Path,
    cancel: &tokio_util::sync::CancellationToken,
) -> anyhow::Result<()> {
    verify_data_root(data)?;
    let backup = data.with_file_name("data-before-update");
    if backup.try_exists()? {
        anyhow::ensure!(
            backup.symlink_metadata()?.is_dir(),
            "apps.data_checkpoint_failed"
        );
        return Ok(());
    }
    let temp = data.with_file_name("data-copying");
    remove_owned_package_tree(&temp)?;
    copy_tree(data, &temp, 0, cancel).context("apps.data_checkpoint_failed")?;
    fs::rename(temp, backup)?;
    sync_dir(data.parent().context("apps.invalid_path")?)
}

pub(super) fn check_restore_data(data: &Path, checkpoint_required: bool) -> anyhow::Result<bool> {
    verify_data_root(data)?;
    let backup = data.with_file_name("data-before-update");
    let rejected = data.with_file_name("data-rejected");
    if !backup.try_exists()? {
        anyhow::ensure!(
            if rejected.try_exists()? {
                rejected.symlink_metadata()?.is_dir() && data.symlink_metadata()?.is_dir()
            } else {
                !checkpoint_required
            },
            "apps.data_checkpoint_failed"
        );
        return Ok(false);
    }
    anyhow::ensure!(
        backup.symlink_metadata()?.is_dir(),
        "apps.data_checkpoint_failed"
    );
    if data.try_exists()? {
        anyhow::ensure!(
            !rejected.try_exists()? && data.symlink_metadata()?.is_dir(),
            "apps.data_checkpoint_failed"
        );
    }
    Ok(true)
}

pub(super) fn restore_data(data: &Path, checkpoint_required: bool) -> anyhow::Result<()> {
    if !check_restore_data(data, checkpoint_required)? {
        return Ok(());
    }
    let backup = data.with_file_name("data-before-update");
    let rejected = data.with_file_name("data-rejected");
    let root = data.parent().context("apps.invalid_path")?;
    if data.try_exists()? {
        fs::rename(data, &rejected)?;
        sync_dir(root)?;
    }
    fs::rename(&backup, data)?;
    sync_dir(root)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_rollback_resumes_between_directory_renames() {
        for interrupted in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let data = root.path().join("data");
            fs::create_dir_all(data.join("database")).unwrap();
            let file = data.join("database/document");
            fs::write(&file, "original").unwrap();
            assert!(require_checkpoint(&data).is_err());
            checkpoint_data(&data, &Default::default()).unwrap();
            require_checkpoint(&data).unwrap();
            fs::write(&file, "candidate").unwrap();
            checkpoint_data(&data, &Default::default()).unwrap();
            if interrupted {
                fs::rename(&data, root.path().join("data-rejected")).unwrap();
            }
            restore_data(&data, true).unwrap();
            restore_data(&data, true).unwrap();
            assert!(require_checkpoint(&data).is_err());
            assert_eq!(fs::read_to_string(&file).unwrap(), "original");
            assert_eq!(
                fs::read_to_string(root.path().join("data-rejected/database/document")).unwrap(),
                "candidate"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn failed_snapshot_never_publishes_a_partial_backup_or_follows_links() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        fs::create_dir(&data).unwrap();
        fs::write(data.join("original"), "safe").unwrap();
        std::os::unix::fs::symlink(root.path(), data.join("outside")).unwrap();
        assert!(checkpoint_data(&data, &Default::default()).is_err());
        assert!(!root.path().join("data-before-update").exists());
        assert!(restore_data(&data, true).is_err());
        restore_data(&data, false).unwrap();
        assert_eq!(fs::read_to_string(data.join("original")).unwrap(), "safe");
    }
}
