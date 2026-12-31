use super::*;
use anyhow::Context as _;
use pioneer_crud::PluginOwnershipWrite;

impl MessageProcessor {
    pub(crate) async fn skills_update(
        &self,
        request_context: &RequestContext,
        request_id: RequestId,
        params: SkillsUpdateParams,
    ) {
        let deadline = self.agent_manager.control_operation_deadline();
        let native = match self
            .begin_native_plugin_change(
                request_context,
                &request_id,
                &params.workspace_id,
                "skill",
                params.skill_id.as_str(),
                "update",
                &["skill_source"],
                deadline,
            )
            .await
        {
            Ok(native) => native,
            Err(error) => {
                self.send_error(
                    request_context.connection_id(),
                    skills_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        SKILLS_ERROR_INVALID_REQUEST,
                        super::super::super::packages::native_plugin_error_code(&error),
                        json!({}),
                    ),
                )
                .await;
                return;
            }
        };
        let source = match &native {
            Some(change) => {
                SkillInstallSource::OwnedUpload(params.source.clone(), change.write.clone())
            }
            None => SkillInstallSource::UploadedSkill(params.source.clone()),
        };
        let work = self.update_skill_source_deferred(
            Some(request_context),
            request_id.clone(),
            SkillUpdateInput {
                workspace_id: params.workspace_id,
                skill_id: params.skill_id,
                expected_previous_fingerprint: params.expected_previous_fingerprint,
            },
            source,
        );
        let result = work.await;
        let result = match (result, native) {
            (Ok(payload), Some(change)) => self
                .finish_native_plugin_change(change)
                .await
                .map(|_| payload)
                .map_err(|error| {
                    skills_error(
                        Some(request_id.clone()),
                        INVALID_REQUEST_CODE,
                        SKILLS_ERROR_INTERNAL,
                        super::super::super::packages::native_plugin_error_code(&error),
                        json!({}),
                    )
                }),
            (Err(_), Some(change)) => {
                let _ = self
                    .interrupt_native_plugin_change(&change, "plugins.component_update_failed")
                    .await;
                Err(skills_error(
                    Some(request_id.clone()),
                    INVALID_REQUEST_CODE,
                    SKILLS_ERROR_INTERNAL,
                    "plugin component update requires repair",
                    json!({}),
                ))
            }
            (result, None) => result,
        };
        match result {
            Ok((payload, publication)) => {
                match JsonRpcResponse::from_result(request_id, &payload) {
                    Ok(response) => {
                        if let Err(error) = self
                            .send_json(request_context.connection_id(), &response)
                            .await
                        {
                            warn!(error = %error, "failed to send skills/update response");
                        }
                    }
                    Err(error) => {
                        self.send_error(
                            request_context.connection_id(),
                            skills_error(
                                None,
                                INVALID_REQUEST_CODE,
                                SKILLS_ERROR_INTERNAL,
                                "failed to encode skills/update response",
                                json!({"error": format!("{error:#}")}),
                            ),
                        )
                        .await
                    }
                }
                if let Some(publication) = publication {
                    self.publish_skill_change(publication).await;
                }
            }
            Err(error) => {
                self.send_error(request_context.connection_id(), error)
                    .await
            }
        }
    }

    pub(crate) async fn update_skill_source(
        &self,
        request_context: Option<&RequestContext>,
        request_id: RequestId,
        params: SkillUpdateInput,
        source: SkillInstallSource,
    ) -> std::result::Result<SkillsUpdateResponse, JsonRpcErrorResponse> {
        let (response, publication) = self
            .update_skill_source_deferred(request_context, request_id, params, source)
            .await?;
        if let Some(publication) = publication {
            self.publish_skill_change(publication).await;
        }
        Ok(response)
    }

    async fn update_skill_source_deferred(
        &self,
        request_context: Option<&RequestContext>,
        request_id: RequestId,
        params: SkillUpdateInput,
        source: SkillInstallSource,
    ) -> std::result::Result<
        (SkillsUpdateResponse, Option<SkillChangePublication>),
        JsonRpcErrorResponse,
    > {
        let authenticated_owner =
            request_context.map(AuthenticatedTransferOwner::from_request_context);
        let workspace_id = if let Some(ctx) = request_context {
            self.validate_skills_workspace(
                ctx.connection_id(),
                request_id.clone(),
                params.workspace_id,
                methods::SKILLS_UPDATE,
            )
            .await?
        } else if matches!(&source,SkillInstallSource::PackageMember(owner,..) if owner.kind==pioneer_protocol::PackageKind::App)
        {
            params.workspace_id
        } else {
            return Err(crate::message::packages::plugin_error(
                &request_id,
                "apps.invalid_component",
            ));
        };
        let context = match self.skills_runtime_context(workspace_id.as_str()) {
            Ok(context) => context,
            Err(error) => {
                return Err(skills_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    SKILLS_ERROR_INTERNAL,
                    "failed to resolve skills runtime context",
                    json!({"error": format!("{error:#}")}),
                ));
            }
        };
        let existing = match self
            .crud_store
            .find_skill_installation(&params.skill_id)
            .await
        {
            Ok(Some(existing))
                if existing.scope_key == workspace_id
                    && matches!(existing.source_kind.as_str(), "user" | "registry") =>
            {
                existing
            }
            Ok(_) => {
                return Err(skills_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    SKILLS_ERROR_NOT_FOUND,
                    "skill installation was not found",
                    json!({"skill_id": params.skill_id}),
                ));
            }
            Err(error) => {
                return Err(skills_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    SKILLS_ERROR_INTERNAL,
                    "failed to read existing installation",
                    json!({"error": format!("{error:#}")}),
                ));
            }
        };
        let (source_kind, location) = match install_location_for_stored_source_kind(
            &context,
            existing.source_kind.as_str(),
        ) {
            Ok(value) => value,
            Err(error) => {
                return Err(skills_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    SKILLS_ERROR_INTERNAL,
                    "stored skill installation has an invalid lifecycle source",
                    json!({"error": format!("{error:#}")}),
                ));
            }
        };
        let materialized = self
            .materialize_install_source(
                request_context,
                &workspace_id,
                source,
                &context,
                source_kind,
                &request_id,
            )
            .await?;
        let source_ref = materialized.source_ref();
        let tree_changed = if let Some(owner) = materialized.ownership() {
            if owner.child_id != params.skill_id.as_str() {
                return Err(skills_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    SKILLS_ERROR_INVALID_REQUEST,
                    "package update identity mismatch",
                    json!({}),
                ));
            }
            let link = self
                .crud_store
                .find_skill_plugin_owner(&params.skill_id)
                .await
                .map_err(|_| {
                    skills_error(
                        Some(request_id.clone()),
                        INVALID_REQUEST_CODE,
                        SKILLS_ERROR_INTERNAL,
                        "failed to read skill ownership",
                        json!({}),
                    )
                })?;
            let Some(link) = link.filter(|link| {
                link.package_id == owner.plugin_id && link.member_key == owner.member_key
            }) else {
                return Err(skills_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    SKILLS_ERROR_INVALID_REQUEST,
                    "package update ownership mismatch",
                    json!({}),
                ));
            };
            link.status != "installed"
                || link.package_fingerprint.as_deref() != Some(owner.package_fingerprint.as_str())
        } else {
            materialized.native_write().is_some()
        };
        let prepare_request = pioneer_skills::PrepareMaterializedSkillRequest {
            skill_id: params.skill_id.clone(),
            source_kind,
            source_ref: source_ref.clone(),
            materialized_source_path: materialized.source_dir().to_path_buf(),
            policy: installer_policy(&context),
        };
        let (materialized, prepared) =
            materialized
                .prepare(prepare_request)
                .await
                .map_err(|error| {
                    skills_error(
                        Some(request_id.clone()),
                        INVALID_REQUEST_CODE,
                        SKILLS_ERROR_INTERNAL,
                        "package preparation unavailable",
                        json!({"error":format!("{error:#}")}),
                    )
                })?;
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                let mapped = map_lifecycle_error(&error, methods::SKILLS_UPDATE);
                let (message, details) =
                    lifecycle_error_payload(&error, &mapped, None, &context.validation_policy);

                return Err(skills_error(
                    Some(request_id),
                    mapped.jsonrpc_code,
                    mapped.code,
                    message,
                    details,
                ));
            }
        };
        let (update_result, write_guard, upload_guard, now, retained_backup, candidate_lock) = {
            let upload_guard = match materialized.upload_id() {
                Some(id) => Some(self.acquire_skill_upload_lock(id).await),
                None => None,
            };
            let write_guard = self.acquire_skills_write_lock().await;
            if let Some(id) = materialized.upload_id() {
                if let Err(error) = self
                    .revalidate_finalized_upload_locked(
                        authenticated_owner.as_ref().ok_or_else(|| {
                            crate::message::packages::plugin_error(
                                &request_id,
                                "apps.invalid_component",
                            )
                        })?,
                        &workspace_id,
                        id,
                        &request_id,
                    )
                    .await
                {
                    drop(write_guard);
                    drop(upload_guard);
                    return Err(error);
                }
            }
            if let Err(error) = self
                .ensure_skills_lock_v2_locked(
                    location.lock_path.as_path(),
                    source_kind,
                    workspace_id.as_str(),
                )
                .await
            {
                if materialized.is_app_member()
                    && let Some(response) =
                        super::source::app_skill_capacity_error(&request_id, &error)
                {
                    return Err(response);
                }
                return Err(skills_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    SKILLS_ERROR_INTERNAL,
                    "failed to convert skills lock",
                    json!({"error": format!("{error:#}")}),
                ));
            }
            let row_unchanged = self
                .crud_store
                .find_skill_installation(&params.skill_id)
                .await
                .ok()
                .flatten()
                .is_some_and(|current| current == existing);
            if !row_unchanged {
                return Err(skills_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    SKILLS_ERROR_UPDATE_CONFLICT_FINGERPRINT,
                    "skill installation changed while update was prepared",
                    json!({"skill_id": params.skill_id}),
                ));
            }
            let previous_managed_install_path =
                pioneer_owned_install_path(&location, existing.install_path.as_str());
            if let Some(expected) = params.expected_previous_fingerprint.as_deref()
                && expected != existing.fingerprint
            {
                let error = anyhow::anyhow!(
                    "update blocked: expected previous fingerprint `{expected}`, found `{}`",
                    existing.fingerprint
                );
                let mapped = map_lifecycle_error(&error, methods::SKILLS_UPDATE);
                let (message, details) =
                    lifecycle_error_payload(&error, &mapped, None, &context.validation_policy);

                return Err(skills_error(
                    Some(request_id),
                    mapped.jsonrpc_code,
                    mapped.code,
                    message,
                    details,
                ));
            }
            let now = now_timestamp_secs();
            if !tree_changed
                && prepared.definition.identity.fingerprint == existing.fingerprint
                && stored_skill_revision_is_available(
                    &existing,
                    source_kind,
                    previous_managed_install_path.as_deref(),
                    context.security_policy.max_install_file_bytes,
                )
            {
                if let Some(id) = materialized.upload_id() {
                    if let Err(error) = self.mark_upload_consumed(id, now).await {
                        return Err(skills_error(
                            Some(request_id),
                            INVALID_REQUEST_CODE,
                            SKILLS_ERROR_INTERNAL,
                            "failed to mark skill upload consumed",
                            json!({"error": format!("{error:#}")}),
                        ));
                    }
                }
                if let Some(upload) = materialized.uploaded() {
                    let _ = self.cleanup_upload_artifacts(&upload.upload).await;
                }
                let payload = SkillsUpdateResponse {
                    status: "already_up_to_date".to_owned(),
                    skill: SkillLifecycleResultSkill {
                        skill_id: existing.skill_id,
                        owner: existing.owner,
                        slug: existing.slug,
                        source_kind: existing.source_kind,
                        version: existing.version,
                        fingerprint: existing.fingerprint,
                        trust_level: existing.trust_level,
                        install_path: existing.install_path,
                    },
                    audit: SkillLifecycleAuditSummary { events_written: 0 },
                };
                return Ok((payload, None));
            }

            let (retained_backup, candidate_lock) = async {
                let Some(root) = self.app_skill_update_root(materialized.ownership()).await? else {
                    return Ok((None, location.lock_path.clone()));
                };
                let backup = preserve_retained_skill(
                    &root,
                    &location,
                    &existing,
                    &prepared.definition.identity.slug,
                )?;
                let candidate = pending_skill_lock(&root, &location.lock_path, &existing.skill_id)?;
                Ok::<_, anyhow::Error>((backup, candidate))
            }
            .await
            .map_err(|error| {
                super::source::app_skill_capacity_error(&request_id, &error).unwrap_or_else(|| {
                    super::super::super::packages::plugin_error(
                        &request_id,
                        "plugins.staging_failed",
                    )
                })
            })?;

            let commit = pioneer_skills::CommitPreparedSkillRequest {
                operation: pioneer_skills::InstallOperation::Update,
                prepared: prepared.clone(),
                install_root: location.install_root.clone(),
                lock_path: candidate_lock.clone(),
                previous: Some(pioneer_skills::PreviousSkillInstallation {
                    managed_install_path: previous_managed_install_path,
                    fingerprint: existing.fingerprint.clone(),
                }),
                expected_previous_fingerprint: params.expected_previous_fingerprint.clone(),
                now_unix: now,
                policy: installer_policy(&context),
            };
            let committed = if let Some(backup) = retained_backup.as_deref() {
                pioneer_skills::commit_prepared_skill_retained(commit, backup)
            } else if materialized.is_app_member() {
                pioneer_skills::commit_prepared_skill_admitted(commit, |_, _| Ok(()))
            } else {
                pioneer_skills::commit_prepared_skill(commit)
            };
            let update_result = match committed {
                Ok(result) => result,
                Err(error) => {
                    if materialized.is_app_member()
                        && let Some(response) =
                            super::source::app_skill_capacity_error(&request_id, &error)
                    {
                        return Err(response);
                    }
                    let mapped = map_lifecycle_error(&error, methods::SKILLS_UPDATE);
                    let (message, details) =
                        lifecycle_error_payload(&error, &mapped, None, &context.validation_policy);

                    return Err(skills_error(
                        Some(request_id),
                        mapped.jsonrpc_code,
                        mapped.code,
                        message,
                        details,
                    ));
                }
            };
            if candidate_lock != location.lock_path
                && let Err(error) = sync_app_skill_candidate(&candidate_lock)
            {
                if retained_backup.is_none()
                    && let Err(cleanup) = pioneer_skills::rollback_prepared_skill_commit(
                        &update_result,
                        &candidate_lock,
                    )
                {
                    warn!(error = %cleanup, "failed to roll back an unsynced App Skill update");
                }
                return Err(super::source::app_skill_capacity_error(&request_id, &error)
                    .unwrap_or_else(|| {
                        super::super::super::packages::plugin_error(
                            &request_id,
                            "plugins.staging_failed",
                        )
                    }));
            }
            (
                update_result,
                write_guard,
                upload_guard,
                now,
                retained_backup,
                candidate_lock,
            )
        };
        let install_path = update_result.install_path.display().to_string();
        // The native row is authoritative for trust. A same-key package update
        // replaces bundled files without relaxing or resetting this restriction.
        let updated_trust = if materialized.ownership().is_some() {
            existing.trust_level.clone()
        } else {
            trust_level_as_str(&update_result.definition.runtime.trust_level).to_owned()
        };
        let patch = SkillInstallationPatch {
            owner: Some(update_result.definition.identity.owner.clone()),
            slug: Some(update_result.definition.identity.slug.clone()),
            version: Some(update_result.definition.identity.version_hint.clone()),
            source_ref: Some(source_ref),
            install_path: Some(install_path.clone()),
            trust_level: Some(updated_trust.clone()),
            fingerprint: Some(update_result.definition.identity.fingerprint.clone()),
            ..SkillInstallationPatch::default()
        };
        let audit_records = skill_audit_records(update_result.audit_events.as_slice());
        let persisted = self
            .crud_store
            .update_skill_lifecycle_with_plugin_change(
                &params.skill_id,
                &patch,
                audit_records.as_slice(),
                materialized.upload_id(),
                materialized.ownership(),
                materialized.native_write(),
                now,
            )
            .await;
        if !matches!(persisted, Ok(true)) {
            if retained_backup.is_none()
                && let Err(error) =
                    pioneer_skills::rollback_prepared_skill_commit(&update_result, &candidate_lock)
            {
                warn!(
                    skill_id = %params.skill_id,
                    error = %format!("{error:#}"),
                    "failed to roll back updated skill after lifecycle transaction error"
                );
            }

            let error = match persisted {
                Ok(false) => anyhow::anyhow!(
                    "upload `{}` changed state before skill update publication",
                    materialized.source_ref()
                ),
                Err(error) => error,
                Ok(true) => unreachable!(),
            };
            return Err(skills_error(
                Some(request_id),
                INVALID_REQUEST_CODE,
                SKILLS_ERROR_INTERNAL,
                "failed to persist updated skill and consume upload",
                json!({"error": format!("{error:#}")}),
            ));
        }
        pioneer_skills::finalize_prepared_skill_commit(&update_result);
        if let Some(upload) = materialized.uploaded() {
            let _ = self.cleanup_upload_artifacts(&upload.upload).await;
        }
        drop(write_guard);
        drop(upload_guard);
        let updated_owner = update_result.definition.identity.owner;
        let updated_slug = update_result.definition.identity.slug;
        let updated_fingerprint = update_result.definition.identity.fingerprint;
        let payload = SkillsUpdateResponse {
            status: "updated".to_owned(),
            skill: SkillLifecycleResultSkill {
                skill_id: params.skill_id.clone(),
                owner: updated_owner.clone(),
                slug: updated_slug.clone(),
                source_kind: existing.source_kind.clone(),
                version: update_result.definition.identity.version_hint,
                fingerprint: updated_fingerprint.clone(),
                trust_level: updated_trust,
                install_path,
            },
            audit: SkillLifecycleAuditSummary {
                events_written: audit_records.len(),
            },
        };
        Ok((
            payload,
            Some(SkillChangePublication {
                workspace_id,
                reason: "updated",
                changes: vec![SkillChangedItem {
                    skill_id: params.skill_id,
                    owner: updated_owner,
                    slug: updated_slug,
                    source_kind: existing.source_kind,
                    change_type: "update".to_owned(),
                    fingerprint_before: Some(existing.fingerprint),
                    fingerprint_after: Some(updated_fingerprint),
                }],
                pack_changes: Vec::new(),
                created_at: now,
            }),
        ))
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct RetainedSkillJournal {
    previous: SkillInstallationRecord,
    previous_lock_entry: Option<pioneer_skills::SkillLockEntry>,
    candidate_slug: String,
    had_files: bool,
}

fn retained_skill_journal_path(root: &Path, id: &SkillId) -> PathBuf {
    use sha2::{Digest, Sha256};
    root.join(format!(
        "skill-{}",
        hex::encode(Sha256::digest(id.as_str()))
    ))
}

fn managed_retained_skill_path(
    location: &SkillInstallLocation,
    skill: &SkillInstallationRecord,
) -> anyhow::Result<PathBuf> {
    let path = pioneer_skills::canonical_skill_install_path(
        &location.install_root,
        &skill.skill_id,
        &skill.slug,
    )?;
    anyhow::ensure!(
        pioneer_owned_install_path(location, &skill.install_path).as_ref() == Some(&path),
        "plugins.component_owner_changed"
    );
    pioneer_skills::ensure_managed_skill_slot(&location.install_root, &skill.skill_id, &path)?;
    Ok(path)
}

fn read_retained_skill_journal(
    root: &Path,
    id: &SkillId,
) -> anyhow::Result<Option<RetainedSkillJournal>> {
    match std::fs::File::open(retained_skill_journal_path(root, id)) {
        Ok(file) => Ok(Some(serde_json::from_reader(file)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn retained_skill_backup(
    location: &SkillInstallLocation,
    saved: &RetainedSkillJournal,
) -> anyhow::Result<PathBuf> {
    let old = managed_retained_skill_path(location, &saved.previous)?;
    let backup = old.with_file_name(".retained-app-update");
    anyhow::ensure!(
        !pioneer_skills::ensure_install_path_contained(&location.install_root, &backup)
            .has_blocking_findings(),
        "plugins.component_owner_changed"
    );
    Ok(backup)
}

fn preserve_retained_skill(
    root: &Path,
    location: &SkillInstallLocation,
    previous: &SkillInstallationRecord,
    candidate_slug: &str,
) -> anyhow::Result<Option<PathBuf>> {
    use std::io::Write as _;
    if let Some(saved) = read_retained_skill_journal(root, &previous.skill_id)? {
        anyhow::ensure!(
            saved.previous.skill_id == previous.skill_id
                && saved.previous.source_kind == previous.source_kind
                && saved.previous.scope_key == previous.scope_key
                && saved.candidate_slug == candidate_slug,
            "plugins.component_owner_changed"
        );
        // The first attempt owns the backup, including after a cancelled
        // native write whose database acknowledgement never arrived.
        super::super::super::packages::sync_app_native_journal_dir(root)?;
        return saved
            .had_files
            .then(|| retained_skill_backup(location, &saved))
            .transpose();
    }
    let old = managed_retained_skill_path(location, previous)?;
    let had_files = match old.symlink_metadata() {
        Ok(meta) if meta.is_dir() => true,
        Ok(_) => anyhow::bail!("plugins.component_owner_changed"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(error.into()),
    };
    if !had_files {
        let candidate = pioneer_skills::canonical_skill_install_path(
            &location.install_root,
            &previous.skill_id,
            candidate_slug,
        )?;
        anyhow::ensure!(!candidate.try_exists()?, "plugins.component_owner_changed");
    }
    let lock = pioneer_skills::read_skills_lock(&location.lock_path)?;
    let record = RetainedSkillJournal {
        previous: previous.clone(),
        previous_lock_entry: pioneer_skills::find_lock_entry(&lock, &previous.skill_id).cloned(),
        candidate_slug: candidate_slug.to_owned(),
        had_files,
    };
    let backup = had_files
        .then(|| retained_skill_backup(location, &record))
        .transpose()?;
    if let Some(path) = &backup {
        anyhow::ensure!(!path.try_exists()?, "plugins.component_owner_changed");
    }
    std::fs::create_dir_all(root)?;
    let mut entry = tempfile::NamedTempFile::new_in(root)?;
    entry.write_all(&serde_json::to_vec(&record)?)?;
    entry.as_file().sync_all()?;
    entry.persist(retained_skill_journal_path(root, &previous.skill_id))?;
    super::super::super::packages::sync_app_native_journal_dir(root)?;
    Ok(backup)
}

fn pending_skill_lock_path(root: &Path, id: &SkillId) -> PathBuf {
    retained_skill_journal_path(root, id).with_extension("lock.toml")
}

pub(super) fn pending_skill_lock(
    root: &Path,
    shared: &Path,
    id: &SkillId,
) -> anyhow::Result<PathBuf> {
    let candidate = pending_skill_lock_path(root, id);
    if !candidate.try_exists()? {
        let lock = pioneer_skills::read_skills_lock(shared)?;
        if let Some(entry) = pioneer_skills::find_lock_entry(&lock, id) {
            let mut initial = pioneer_skills::SkillsLock::default();
            pioneer_skills::upsert_lock_entry(&mut initial, entry.clone());
            pioneer_skills::write_skills_lock_atomic(&candidate, &initial)?;
        }
    }
    Ok(candidate)
}

pub(super) fn sync_app_skill_candidate(candidate: &Path) -> anyhow::Result<()> {
    std::fs::OpenOptions::new()
        .write(true)
        .open(candidate)?
        .sync_all()?;
    super::super::super::packages::sync_app_native_journal_dir(
        candidate
            .parent()
            .context("missing App Skill lock journal directory")?,
    )
}

fn native_skill_matches_lock(
    entry: &pioneer_skills::SkillLockEntry,
    native: &SkillInstallationRecord,
) -> bool {
    entry.source_kind == native.source_kind
        && entry.install_path == native.install_path
        && entry.fingerprint == native.fingerprint
        && entry.source_ref == native.source_ref
}

fn finish_app_lock_file(
    path: &Path,
    app_id: &str,
    revision: i64,
    committed: bool,
    fold: impl FnOnce(&Path, &pioneer_skills::SkillsLock) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    if pioneer_skills::settle_app_skill_lock_patch(path, app_id, revision, committed)? {
        // The committed patch already participates in every lock read.
        // Folding only tidies the base file and may be skipped on ENOSPC.
        let result = pioneer_skills::read_skills_lock(path).and_then(|lock| fold(path, &lock));
        if result.is_err() {
            tracing::debug!("Committed App Skill lock patch remains unfolded");
        }
    }
    Ok(())
}

#[derive(serde::Serialize, serde::Deserialize)]
struct AppSkillLockCheckpoint {
    revision: i64,
    forward_sha256: String,
    cleanup_sha256: String,
    user: Vec<SkillId>,
    registry: Vec<SkillId>,
}

fn app_skill_lock_checkpoint_path(parent: &pioneer_crud::PackageRecord) -> PathBuf {
    super::super::super::packages::retained_native_root(Path::new(&parent.package_path))
        .join("skill-lock-checkpoint.json")
}

fn app_skill_checkpoint_hash(pending: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(pending.as_bytes()))
}

impl AppSkillLockCheckpoint {
    fn new(
        parent: &pioneer_crud::PackageRecord,
        cleanup: &str,
        changes: &[AppSkillLockChange],
    ) -> anyhow::Result<Self> {
        let mut checkpoint = Self {
            revision: parent.revision,
            forward_sha256: app_skill_checkpoint_hash(
                parent
                    .pending_json
                    .as_deref()
                    .context("plugins.pending_missing")?,
            ),
            cleanup_sha256: app_skill_checkpoint_hash(cleanup),
            user: Vec::new(),
            registry: Vec::new(),
        };
        for change in changes {
            match change.source {
                SkillSourceKind::User => checkpoint.user.push(change.id.clone()),
                SkillSourceKind::Registry => checkpoint.registry.push(change.id.clone()),
                SkillSourceKind::System => anyhow::bail!("plugins.component_owner_changed"),
            }
        }
        Ok(checkpoint)
    }

    fn decision(&self, revision: i64, pending: Option<&str>, committed: bool) -> Option<bool> {
        if revision != self.revision {
            return None;
        }
        let hash = app_skill_checkpoint_hash(pending?);
        if committed && hash == self.cleanup_sha256 {
            Some(true)
        } else if !committed && hash == self.forward_sha256 {
            Some(false)
        } else {
            None
        }
    }

    fn persist(&self, parent: &pioneer_crud::PackageRecord) -> anyhow::Result<()> {
        use std::io::Write as _;
        let path = app_skill_lock_checkpoint_path(parent);
        let root = path
            .parent()
            .context("missing App Skill lock journal directory")?;
        std::fs::create_dir_all(root)?;
        let mut entry = tempfile::NamedTempFile::new_in(root)?;
        entry.write_all(&serde_json::to_vec(self)?)?;
        entry.as_file().sync_all()?;
        entry.persist_noclobber(&path)?;
        super::super::super::packages::sync_app_native_journal_dir(root)
    }
}

async fn inspect_settled_app_checkpoint<T>(
    settle: impl std::future::Future<Output = anyhow::Result<()>>,
    observe: impl std::future::Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    settle.await?;
    observe.await
}

struct AppSkillLockChange {
    source: SkillSourceKind,
    path: PathBuf,
    id: SkillId,
    entry: Option<pioneer_skills::SkillLockEntry>,
}

impl MessageProcessor {
    fn app_skill_lock_path(&self, workspace: &str, source: SkillSourceKind) -> Option<PathBuf> {
        let config = &self.tool_loop_config.skills;
        let roots = match source {
            SkillSourceKind::User => &config.user_roots,
            SkillSourceKind::Registry => &config.registry_roots,
            SkillSourceKind::System => return None,
        };
        roots
            .first()
            .map(|root| resolve_root_path(root, workspace).join("skills-lock.toml"))
    }

    fn finish_app_skill_locks(
        &self,
        parent: &pioneer_crud::PackageRecord,
        committed: bool,
        checkpoint: &AppSkillLockCheckpoint,
    ) -> anyhow::Result<()> {
        let user = self.app_skill_lock_path(&parent.workspace_id, SkillSourceKind::User);
        let registry = self.app_skill_lock_path(&parent.workspace_id, SkillSourceKind::Registry);
        let paths = [
            (user.as_deref(), !checkpoint.user.is_empty()),
            (registry.as_deref(), !checkpoint.registry.is_empty()),
        ];
        let paths = paths
            .into_iter()
            .filter_map(|(path, touched)| path.filter(|_| touched))
            .collect::<std::collections::BTreeSet<_>>();
        for path in paths {
            finish_app_lock_file(
                path,
                &parent.id,
                checkpoint.revision,
                committed,
                pioneer_skills::write_skills_lock_atomic,
            )?;
        }
        let path = app_skill_lock_checkpoint_path(parent);
        std::fs::remove_file(&path)?;
        #[cfg(unix)]
        std::fs::File::open(
            path.parent()
                .context("missing App Skill lock journal directory")?,
        )?
        .sync_all()?;
        Ok(())
    }

    async fn settled_app_skill_checkpoint(
        &self,
        id: &str,
        checkpoint: &AppSkillLockCheckpoint,
    ) -> anyhow::Result<(pioneer_crud::PackageRecord, bool)> {
        let recovery = self.scoped_for_background_reconciliation();
        let db = recovery.crud_store.database_connection();
        tokio::time::timeout_at(
            self.agent_manager.control_operation_deadline(),
            inspect_settled_app_checkpoint(
                async { Ok(db.settle_dispatched_writes().await?) },
                async {
                    let current = recovery
                        .crud_store
                        .find_package_installation(id)
                        .await?
                        .context("plugins.not_found")?;
                    let committed = checkpoint
                        .decision(
                            current.revision,
                            current.pending_json.as_deref(),
                            current.registry_cleanup_pending(),
                        )
                        .context("plugins.app_skill_commit_unsettled")?;
                    Ok((current, committed))
                },
            ),
        )
        .await?
    }

    pub(in crate::message) async fn recover_app_skill_locks(
        &self,
        parent: &pioneer_crud::PackageRecord,
    ) -> anyhow::Result<Option<pioneer_crud::PackageRecord>> {
        let file = match std::fs::File::open(app_skill_lock_checkpoint_path(parent)) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let checkpoint = serde_json::from_reader(file)?;
        // Settle outside the shared Skills gate. Only changing the visibility
        // of this revision's patch needs the gate.
        let (current, committed) = self
            .settled_app_skill_checkpoint(&parent.id, &checkpoint)
            .await?;
        let _lock = self.acquire_skills_write_lock().await;
        self.finish_app_skill_locks(&current, committed, &checkpoint)?;
        Ok(Some(current))
    }

    async fn app_skill_lock_changes(
        &self,
        parent: &pioneer_crud::PackageRecord,
        staged_skills: &[&str],
    ) -> anyhow::Result<Vec<AppSkillLockChange>> {
        let root =
            super::super::super::packages::retained_native_root(Path::new(&parent.package_path));
        let mut changes = Vec::new();
        for link in self.crud_store.list_plugin_components(&parent.id).await? {
            let Some(id) = link.skill_id else {
                continue;
            };
            let id = SkillId::new(id)?;
            let retired =
                link.diagnostic.as_deref() == Some(pioneer_crud::REGISTRY_RETIRED_COMPONENT);
            let candidate = pending_skill_lock_path(&root, &id);
            let staged = candidate.try_exists()?;
            if !retired {
                if link.status != "installed" || (!staged && !staged_skills.contains(&id.as_str()))
                {
                    continue;
                }
                let overrides: std::collections::BTreeSet<String> =
                    serde_json::from_str(&link.override_fields_json)?;
                if overrides.contains("skill_source") {
                    continue;
                }
            }
            let native = self
                .crud_store
                .find_skill_installation(&id)
                .await?
                .context("plugins.component_owner_changed")?;
            anyhow::ensure!(
                native.scope_key == parent.workspace_id && native.pack_id.is_none(),
                "plugins.component_owner_changed"
            );
            let source = parse_installable_source_kind(&native.source_kind)
                .context("plugins.component_owner_changed")?;
            let path = self
                .app_skill_lock_path(&parent.workspace_id, source)
                .context("plugins.component_owner_changed")?;
            let entry = if retired {
                None
            } else {
                let candidate = pioneer_skills::read_skills_lock(&candidate)?;
                match pioneer_skills::find_lock_entry(&candidate, &id) {
                    Some(entry) if native_skill_matches_lock(entry, &native) => Some(entry.clone()),
                    _ => self.recover_app_skill_lock_entry(&native, source, &path)?,
                }
            };
            if !retired && entry.is_none() {
                continue;
            }
            changes.push(AppSkillLockChange {
                source,
                path,
                id,
                entry,
            });
        }
        Ok(changes)
    }

    /// Replay from an owned native row when an older interrupted update
    /// lacks its draft. The component link and the installed Skill agree
    /// before it can contribute a replacement lock entry.
    fn recover_app_skill_lock_entry(
        &self,
        native: &SkillInstallationRecord,
        source: SkillSourceKind,
        shared: &Path,
    ) -> anyhow::Result<Option<pioneer_skills::SkillLockEntry>> {
        let lock = pioneer_skills::read_skills_lock(shared)?;
        let previous = pioneer_skills::find_lock_entry(&lock, &native.skill_id);
        if previous.is_some_and(|entry| native_skill_matches_lock(entry, native)) {
            return Ok(None);
        }
        let context = self.skills_runtime_context(&native.scope_key)?;
        let (_, location) = install_location_for_stored_source_kind(&context, &native.source_kind)?;
        let installed = managed_retained_skill_path(&location, native)?;
        anyhow::ensure!(
            stored_skill_revision_is_available(
                native,
                source,
                Some(installed.as_path()),
                context.security_policy.max_install_file_bytes,
            ),
            "plugins.component_owner_changed"
        );
        Ok(Some(pioneer_skills::SkillLockEntry {
            skill_id: native.skill_id.clone(),
            owner: native.owner.clone(),
            slug: native.slug.clone(),
            source_kind: native.source_kind.clone(),
            source_ref: native.source_ref.clone(),
            install_path: native.install_path.clone(),
            version: native.version.clone(),
            trust_level: parse_persisted_trust_level(&native.trust_level)?,
            fingerprint: native.fingerprint.clone(),
            installed_at: previous.map_or(native.updated_at_unix, |entry| entry.installed_at),
        }))
    }

    async fn stage_app_skill_locks(
        &self,
        parent: &pioneer_crud::PackageRecord,
        changes: Vec<AppSkillLockChange>,
    ) -> anyhow::Result<bool> {
        use std::collections::{BTreeMap, btree_map::Entry};
        let mut locks = BTreeMap::new();
        for change in changes {
            let (current, upserts, removals) = match locks.entry(change.path.clone()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let lock = match pioneer_skills::read_skills_lock(&change.path) {
                        Ok(lock) => lock,
                        Err(_) => {
                            self.ensure_skills_lock_v2_locked(
                                &change.path,
                                change.source,
                                &parent.workspace_id,
                            )
                            .await?
                        }
                    };
                    entry.insert((lock, Vec::new(), Vec::new()))
                }
            };
            let previous = pioneer_skills::find_lock_entry(current, &change.id);
            if previous == change.entry.as_ref() {
                continue;
            }
            if let Some(entry) = change.entry {
                upserts.push(entry);
            } else {
                removals.push(change.id);
            }
        }
        let mut staged = false;
        for (path, (_, upserts, removals)) in locks {
            if !upserts.is_empty() || !removals.is_empty() {
                pioneer_skills::stage_app_skill_lock_patch(
                    &path,
                    &parent.id,
                    parent.revision,
                    upserts,
                    removals,
                )?;
                staged = true;
            }
        }
        Ok(staged)
    }

    pub(in crate::message) async fn commit_with_app_skill_locks(
        &self,
        parent: &pioneer_crud::PackageRecord,
        cleanup: &str,
        staged_skills: &[&str],
        commit: impl std::future::Future<Output = anyhow::Result<()>>,
    ) -> anyhow::Result<()> {
        let changes = self.app_skill_lock_changes(parent, staged_skills).await?;
        if changes.is_empty() {
            return commit.await;
        }
        let lock = self.acquire_skills_write_lock().await;
        let checkpoint = AppSkillLockCheckpoint::new(parent, cleanup, &changes)?;
        if let Err(error) = checkpoint.persist(parent) {
            if app_skill_lock_checkpoint_path(parent).exists() {
                return Err(error).context("plugins.app_skill_commit_unsettled");
            }
            return Err(error);
        }
        match self.stage_app_skill_locks(parent, changes).await {
            Ok(true) => {}
            Ok(false) => {
                self.finish_app_skill_locks(parent, false, &checkpoint)
                    .context("plugins.app_skill_commit_unsettled")?;
                drop(lock);
                return commit.await;
            }
            Err(error) => {
                if self
                    .finish_app_skill_locks(parent, false, &checkpoint)
                    .is_err()
                {
                    return Err(error).context("plugins.app_skill_commit_unsettled");
                }
                return Err(error);
            }
        }
        if let Err(error) = commit.await {
            // Settlement may await the entire writer pool. The durable
            // checkpoint protects this App while unrelated Skills proceed.
            drop(lock);
            let Ok(Some(current)) = self.recover_app_skill_locks(parent).await else {
                return Err(error).context("plugins.app_skill_commit_unsettled");
            };
            return if current.registry_cleanup_pending() {
                Ok(())
            } else {
                Err(error)
            };
        }
        // Exact COMMIT confirmed. Expose the prepared patch before native
        // retirement, even when the shared lock cannot be folded.
        self.finish_app_skill_locks(parent, true, &checkpoint)
    }
}

impl MessageProcessor {
    pub(super) async fn app_skill_update_root(
        &self,
        ownership: Option<&PluginOwnershipWrite>,
    ) -> anyhow::Result<Option<PathBuf>> {
        let Some(owner) =
            ownership.filter(|owner| owner.kind == pioneer_protocol::PackageKind::App)
        else {
            return Ok(None);
        };
        let parent = self
            .crud_store
            .find_package_installation(&owner.plugin_id)
            .await?
            .context("plugins.not_found")?;
        anyhow::ensure!(parent.revision == owner.expected_revision, "plugins.stale");
        Ok(parent
            .pending_json
            .as_deref()
            .is_some_and(|pending| {
                serde_json::from_str::<serde_json::Value>(pending).is_ok_and(|plan| {
                    plan["kind"] == "update" && plan["registry_previous"].is_object()
                })
            })
            .then(|| {
                super::super::super::packages::retained_native_root(Path::new(&parent.package_path))
            }))
    }

    pub(in crate::message) async fn discard_app_skill_backup(
        &self,
        root: &Path,
        parent: &pioneer_crud::PackageRecord,
        id: &SkillId,
    ) -> anyhow::Result<()> {
        let Some(saved) = read_retained_skill_journal(root, id)? else {
            return Ok(());
        };
        if !saved.had_files {
            return Ok(());
        }
        let _lock = self.acquire_skills_write_lock().await;
        let link = self
            .crud_store
            .find_skill_plugin_owner(id)
            .await?
            .context("plugins.component_owner_changed")?;
        anyhow::ensure!(
            link.package_id == parent.id
                && &saved.previous.skill_id == id
                && saved.previous.scope_key == parent.workspace_id,
            "plugins.component_owner_changed"
        );
        let (_, location) = install_location_for_stored_source_kind(
            &self.skills_runtime_context(&parent.workspace_id)?,
            &saved.previous.source_kind,
        )?;
        let backup = retained_skill_backup(&location, &saved)?;
        pioneer_skills::remove_owned_package_tree(&backup)?;
        Ok(())
    }

    pub(in crate::message) async fn restore_app_skill(
        &self,
        root: &Path,
        ownership: &PluginOwnershipWrite,
    ) -> anyhow::Result<bool> {
        let id = SkillId::new(ownership.child_id.clone())?;
        let Some(saved) = read_retained_skill_journal(root, &id)? else {
            return Ok(false);
        };
        let _lock = self.acquire_skills_write_lock().await;
        let current = self
            .crud_store
            .find_skill_installation(&id)
            .await?
            .context("plugins.component_owner_changed")?;
        let link = self
            .crud_store
            .find_skill_plugin_owner(&id)
            .await?
            .context("plugins.component_owner_changed")?;
        let previous = saved.previous.clone();
        anyhow::ensure!(
            link.package_id == ownership.plugin_id
                && link.member_key == ownership.member_key
                && previous.skill_id == id
                && previous.scope_key == current.scope_key
                && previous.source_kind == current.source_kind
                && previous.pack_id.is_none()
                && current.pack_id.is_none()
                && saved
                    .previous_lock_entry
                    .as_ref()
                    .is_none_or(|entry| entry.skill_id == id),
            "plugins.component_owner_changed"
        );
        let (_, location) = install_location_for_stored_source_kind(
            &self.skills_runtime_context(&previous.scope_key)?,
            &previous.source_kind,
        )?;
        let original = managed_retained_skill_path(&location, &previous)?;
        let candidate = pioneer_skills::canonical_skill_install_path(
            &location.install_root,
            &id,
            &saved.candidate_slug,
        )?;
        anyhow::ensure!(
            pioneer_owned_install_path(
                &location,
                candidate.to_str().context("plugins.invalid_path")?
            )
            .is_some()
                && [original.as_path(), candidate.as_path()]
                    .contains(&managed_retained_skill_path(&location, &current)?.as_path()),
            "plugins.component_owner_changed"
        );
        let backup = retained_skill_backup(&location, &saved)?;
        if backup.try_exists()? {
            pioneer_skills::remove_owned_package_tree(&candidate)?;
            if candidate != original {
                pioneer_skills::remove_owned_package_tree(&original)?;
            }
            std::fs::rename(backup, &original)?;
        } else if saved.had_files {
            // The first publication did not move the old directory, or an
            // earlier rollback already moved it back before its DB write.
            anyhow::ensure!(original.is_dir(), "plugins.package_repair_required");
        } else {
            pioneer_skills::remove_owned_package_tree(&candidate)?;
        }
        let mut lock = pioneer_skills::read_skills_lock(&location.lock_path)?;
        if pioneer_skills::find_lock_entry(&lock, &id) != saved.previous_lock_entry.as_ref() {
            if let Some(entry) = saved.previous_lock_entry {
                pioneer_skills::upsert_lock_entry(&mut lock, entry);
            } else {
                pioneer_skills::remove_lock_entry(&mut lock, &id);
            }
            pioneer_skills::write_skills_lock_atomic(&location.lock_path, &lock)?;
        }
        if current == previous {
            return Ok(true);
        }
        let now = now_timestamp_secs();
        let patch = SkillInstallationPatch {
            owner: Some(previous.owner.clone()),
            slug: Some(previous.slug.clone()),
            version: Some(previous.version),
            source_ref: Some(previous.source_ref),
            install_path: Some(previous.install_path),
            trust_level: Some(previous.trust_level),
            fingerprint: Some(previous.fingerprint),
            ..Default::default()
        };
        anyhow::ensure!(
            self.crud_store
                .update_skill_lifecycle_with_plugin_change(
                    &id,
                    &patch,
                    &[pioneer_crud::SkillAuditEventRecord {
                        turn_id: None,
                        skill_id: id.clone(),
                        skill_owner: previous.owner,
                        skill_slug: previous.slug,
                        source_kind: previous.source_kind,
                        action: "update".into(),
                        decision: "allowed".into(),
                        reason_code: Some("app_update_rollback".into()),
                        details_json: "{}".into(),
                        created_at_unix: now,
                    }],
                    None,
                    Some(ownership),
                    None,
                    previous.updated_at_unix,
                )
                .await?,
            "plugins.component_owner_changed"
        );
        Ok(true)
    }
}

fn stored_skill_revision_is_available(
    existing: &SkillInstallationRecord,
    source_kind: SkillSourceKind,
    managed_install_path: Option<&Path>,
    max_skill_file_bytes: usize,
) -> bool {
    if existing
        .source_ref
        .strip_prefix("import-path:")
        .is_some_and(|source_path| existing.install_path == source_path)
    {
        return false;
    }
    let Some(install_path) = managed_install_path else {
        return false;
    };
    if !install_path.is_dir() || !install_path.join("SKILL.md").is_file() {
        return false;
    }
    let source_root = install_path
        .parent()
        .and_then(Path::parent)
        .unwrap_or(install_path);
    pioneer_skills::parse_skill_from_file(
        existing.skill_id.clone(),
        install_path.join("SKILL.md").as_path(),
        source_kind,
        source_root,
        max_skill_file_bytes.max(1),
    )
    .is_ok_and(|definition| definition.identity.fingerprint == existing.fingerprint)
}

#[cfg(test)]
mod app_lock_tests {
    use super::*;
    use std::{cell::Cell, io};

    fn skill(index: u8, slug: &str, fingerprint: &str) -> pioneer_skills::SkillLockEntry {
        pioneer_skills::SkillLockEntry {
            skill_id: SkillId::new(format!("{index:021}")).unwrap(),
            owner: None,
            slug: slug.into(),
            source_kind: "user".into(),
            source_ref: "fixture".into(),
            install_path: slug.into(),
            version: None,
            trust_level: pioneer_skills::SkillTrustLevel::Community,
            fingerprint: fingerprint.into(),
            installed_at: 1,
        }
    }

    fn checkpoint(id: SkillId, forward: &str, cleanup: &str) -> AppSkillLockCheckpoint {
        AppSkillLockCheckpoint {
            revision: 3,
            forward_sha256: app_skill_checkpoint_hash(forward),
            cleanup_sha256: app_skill_checkpoint_hash(cleanup),
            user: vec![id],
            registry: Vec::new(),
        }
    }

    #[tokio::test]
    async fn lost_commit_ack_settles_writer_before_adopting_the_exact_checkpoint() {
        let volume = tempfile::tempdir().unwrap();
        let shared = volume.path().join("skills-lock.toml");
        let retired = skill(1, "retired", "old");
        let updated = skill(2, "same-key", "new");
        let mut before = pioneer_skills::SkillsLock::default();
        pioneer_skills::upsert_lock_entry(&mut before, retired.clone());
        pioneer_skills::upsert_lock_entry(&mut before, skill(2, "same-key", "old"));
        pioneer_skills::write_skills_lock_atomic(&shared, &before).unwrap();

        let forward = r#"{"kind":"update"}"#;
        let cleanup = r#"{"kind":"registry_cleanup","activation_committed":true}"#;
        let checkpoint = checkpoint(updated.skill_id.clone(), forward, cleanup);
        pioneer_skills::stage_app_skill_lock_patch(
            &shared,
            "app",
            checkpoint.revision,
            vec![updated.clone()],
            vec![retired.skill_id.clone()],
        )
        .unwrap();
        assert_eq!(pioneer_skills::read_skills_lock(&shared).unwrap(), before);

        let writer_committed = Cell::new(false);
        let mut concurrent = before.clone();
        let standalone = skill(3, "standalone", "concurrent");
        pioneer_skills::upsert_lock_entry(&mut concurrent, standalone.clone());
        let committed = inspect_settled_app_checkpoint(
            async {
                tokio::task::yield_now().await;
                pioneer_skills::write_skills_lock_atomic(&shared, &concurrent)?;
                writer_committed.set(true);
                Ok(())
            },
            async {
                let committed = writer_committed.get();
                Ok(checkpoint.decision(
                    3,
                    Some(if committed { cleanup } else { forward }),
                    committed,
                ))
            },
        )
        .await
        .unwrap();
        assert_eq!(committed, Some(true));
        assert_eq!(checkpoint.decision(4, Some(cleanup), true), None);

        let raw = std::fs::read(&shared).unwrap();
        let fold_attempted = Cell::new(false);
        finish_app_lock_file(
            &shared,
            "app",
            checkpoint.revision,
            committed.unwrap(),
            |_, lock| {
                fold_attempted.set(true);
                // This was formerly a required merge into the shared file.
                assert_eq!(
                    pioneer_skills::find_lock_entry(lock, &updated.skill_id),
                    Some(&updated)
                );
                assert_eq!(
                    pioneer_skills::find_lock_entry(lock, &standalone.skill_id),
                    Some(&standalone)
                );
                assert!(pioneer_skills::find_lock_entry(lock, &retired.skill_id).is_none());
                Err(io::Error::from(io::ErrorKind::StorageFull).into())
            },
        )
        .unwrap();
        assert!(fold_attempted.get());
        assert_eq!(std::fs::read(&shared).unwrap(), raw);

        let mut effective = pioneer_skills::read_skills_lock(&shared).unwrap();
        assert_eq!(effective.entries, vec![updated.clone(), standalone.clone()]);
        let patch_dir = shared.with_extension("app-patches");
        let patch = std::fs::read_dir(&patch_dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let patch_bytes = std::fs::read(&patch).unwrap();
        pioneer_skills::remove_lock_entry(&mut effective, &updated.skill_id);
        pioneer_skills::write_skills_lock_atomic(&shared, &effective).unwrap();
        assert_eq!(std::fs::read_dir(&patch_dir).unwrap().count(), 0);

        // Model a crash after the base replacement and before patch cleanup.
        // The persisted receipt prevents replay over the later removal.
        std::fs::write(&patch, patch_bytes).unwrap();
        let effective = pioneer_skills::read_skills_lock(&shared).unwrap();
        assert_eq!(effective.entries, vec![standalone]);
        pioneer_skills::write_skills_lock_atomic(&shared, &effective).unwrap();
        assert_eq!(std::fs::read_dir(&patch_dir).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn rolled_back_app_lock_preserves_concurrent_standalone_write_under_enospc() {
        let volume = tempfile::tempdir().unwrap();
        let shared = volume.path().join("skills-lock.toml");
        let later = volume.path().join("registry-lock.toml");
        let retired = skill(1, "retired", "old");
        let original = skill(2, "same-key", "old");
        let unrelated = skill(3, "standalone", "old");
        let mut previous = pioneer_skills::SkillsLock::default();
        for entry in [&retired, &original, &unrelated] {
            pioneer_skills::upsert_lock_entry(&mut previous, entry.clone());
        }
        let forward = r#"{"kind":"update"}"#;
        let checkpoint = checkpoint(
            retired.skill_id.clone(),
            forward,
            r#"{"kind":"registry_cleanup"}"#,
        );
        for path in [&shared, &later] {
            pioneer_skills::write_skills_lock_atomic(path, &previous).unwrap();
            pioneer_skills::stage_app_skill_lock_patch(
                path,
                "app",
                checkpoint.revision,
                vec![skill(2, "same-key", "new")],
                vec![retired.skill_id.clone()],
            )
            .unwrap();
            assert_eq!(pioneer_skills::read_skills_lock(path).unwrap(), previous);
        }
        let mut concurrent = previous.clone();
        pioneer_skills::upsert_lock_entry(&mut concurrent, skill(3, "standalone", "concurrent"));
        let decision = inspect_settled_app_checkpoint(
            async {
                tokio::task::yield_now().await;
                pioneer_skills::write_skills_lock_atomic(&shared, &concurrent)
            },
            async { Ok(checkpoint.decision(3, Some(forward), false)) },
        )
        .await
        .unwrap();
        assert_eq!(decision, Some(false));

        let write_attempts = Cell::new(0);
        for path in [&shared, &later] {
            finish_app_lock_file(
                path,
                "app",
                checkpoint.revision,
                decision.unwrap(),
                |_, _| {
                    write_attempts.set(write_attempts.get() + 1);
                    Err(io::Error::from(io::ErrorKind::StorageFull).into())
                },
            )
            .unwrap();
            assert_eq!(
                std::fs::read_dir(path.with_extension("app-patches"))
                    .unwrap()
                    .count(),
                0
            );
        }
        assert_eq!(write_attempts.get(), 0);
        assert_eq!(
            pioneer_skills::read_skills_lock(&shared).unwrap(),
            concurrent
        );
        assert_eq!(pioneer_skills::read_skills_lock(&later).unwrap(), previous);
    }
}
