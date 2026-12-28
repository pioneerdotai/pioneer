use crate::audit::{SkillAuditAction, SkillAuditDecision, SkillAuditEvent};
use crate::contract::SkillSourceKind;
use crate::dependencies::{
    DependencyCheckInput, DependencyCheckResult, evaluate_skill_dependencies,
};
use crate::file_metadata::remove_owned_package_tree;
use crate::provenance::{
    SkillLockConversionCandidate, SkillLockEntry, SkillsLock, encode_skills_lock, find_lock_entry,
    read_skills_lock, read_skills_lock_for_write, remove_lock_entry, upsert_lock_entry,
    write_encoded_skills_lock_atomic, write_skills_lock_atomic,
};
use crate::security::{SkillSecurityPolicy, ensure_install_path_contained};
use anyhow::{Context, Result, bail};
use pioneer_protocol::SkillId;
use std::collections::VecDeque;
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone)]
pub struct SkillInstallerPolicy {
    pub security: SkillSecurityPolicy,
    pub dependency_input: DependencyCheckInput,
    pub block_on_dependency_failures: bool,
    pub block_on_fingerprint_mismatch: bool,
}

impl Default for SkillInstallerPolicy {
    fn default() -> Self {
        Self {
            security: SkillSecurityPolicy::default(),
            dependency_input: DependencyCheckInput::baseline(),
            block_on_dependency_failures: true,
            block_on_fingerprint_mismatch: true,
        }
    }
}

#[derive(Debug, Clone)]
pub struct InstallSkillRequest {
    pub skill_id: SkillId,
    pub source_kind: SkillSourceKind,
    pub source_ref: String,
    pub source_path: PathBuf,
    pub install_root: PathBuf,
    pub lock_path: PathBuf,
    pub now_unix: i64,
    pub policy: SkillInstallerPolicy,
}

#[derive(Debug, Clone)]
pub struct UpdateSkillRequest {
    pub skill_id: SkillId,
    pub source_kind: SkillSourceKind,
    pub source_ref: String,
    pub source_path: PathBuf,
    pub install_root: PathBuf,
    pub lock_path: PathBuf,
    pub previous: PreviousSkillInstallation,
    pub expected_previous_fingerprint: Option<String>,
    pub now_unix: i64,
    pub policy: SkillInstallerPolicy,
}

#[derive(Debug, Clone)]
pub struct PreviousSkillInstallation {
    pub managed_install_path: Option<PathBuf>,
    pub fingerprint: String,
}

#[derive(Debug, Clone)]
pub struct PrepareMaterializedSkillRequest {
    pub skill_id: SkillId,
    pub source_kind: SkillSourceKind,
    pub source_ref: String,
    pub materialized_source_path: PathBuf,
    pub policy: SkillInstallerPolicy,
}

#[derive(Debug, Clone)]
pub struct PreparedMaterializedSkill {
    pub input_revision: crate::contract::SkillInputRevision,
    pub definition: crate::compile::SkillDefinition,
    pub source_kind: SkillSourceKind,
    pub source_ref: String,
    pub source_path: PathBuf,
    pub dependency_report: DependencyCheckResult,
    pub security_report: crate::security::SecurityScanReport,
}

#[derive(Debug, Clone)]
pub struct CommitPreparedSkillRequest {
    pub operation: InstallOperation,
    pub prepared: PreparedMaterializedSkill,
    pub install_root: PathBuf,
    pub lock_path: PathBuf,
    pub previous: Option<PreviousSkillInstallation>,
    pub expected_previous_fingerprint: Option<String>,
    pub now_unix: i64,
    pub policy: SkillInstallerPolicy,
}

#[derive(Debug, Clone)]
pub struct UninstallSkillRequest {
    pub skill_id: SkillId,
    pub owner: Option<String>,
    pub slug: String,
    pub source_kind: String,
    pub install_path: PathBuf,
    pub remove_install_path: bool,
    pub install_root: PathBuf,
    pub lock_path: PathBuf,
    pub now_unix: i64,
    pub policy: SkillInstallerPolicy,
}

#[derive(Debug, Clone)]
pub struct InstallSkillResult {
    pub definition: crate::compile::SkillDefinition,
    pub install_path: PathBuf,
    pub dependency_report: DependencyCheckResult,
    pub security_report: crate::security::SecurityScanReport,
    pub lock_entry: SkillLockEntry,
    pub audit_events: Vec<SkillAuditEvent>,
    prepared_commit_rollback: Option<PreparedCommitRollback>,
}

#[derive(Debug, Clone)]
struct PreparedCommitRollback {
    previous_path: Option<PathBuf>,
    backup_path: Option<PathBuf>,
    keep_backup: bool,
    app_owned: bool,
    previous_lock_entry: Option<SkillLockEntry>,
}

#[derive(Debug, Clone)]
pub struct UninstallSkillResult {
    pub removed_path: Option<PathBuf>,
    pub removed_lock_entry: Option<SkillLockEntry>,
    pub audit_events: Vec<SkillAuditEvent>,
}

#[derive(Debug, Clone)]
pub struct ReversibleSkillRemovalTarget {
    pub skill_id: SkillId,
    pub slug: String,
    pub managed_install_path: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct StageReversibleSkillRemovalsRequest {
    pub targets: Vec<ReversibleSkillRemovalTarget>,
    pub install_root: PathBuf,
    pub lock_path: PathBuf,
}

#[derive(Debug, Clone)]
pub struct ReversibleSkillRemoval {
    pub skill_id: SkillId,
    pub original_path: Option<PathBuf>,
    pub was_present_on_disk: bool,
    pub removed_lock_entry: Option<SkillLockEntry>,
    staged_path: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct ReversibleSkillRemovalBatch {
    pub removals: Vec<ReversibleSkillRemoval>,
    install_root: PathBuf,
    lock_path: PathBuf,
    staging_session_dir: PathBuf,
    previous_lock: SkillsLock,
}

pub fn install_skill(request: InstallSkillRequest) -> Result<InstallSkillResult> {
    let staged = stage_source(&request)?;
    commit_staged_skill(
        InstallOperation::Install,
        &request,
        staged.source_dir().to_owned(),
        None,
        None,
    )
}

pub fn update_skill(request: UpdateSkillRequest) -> Result<InstallSkillResult> {
    let install_request = InstallSkillRequest {
        skill_id: request.skill_id,
        source_kind: request.source_kind.clone(),
        source_ref: request.source_ref.clone(),
        source_path: request.source_path.clone(),
        install_root: request.install_root.clone(),
        lock_path: request.lock_path.clone(),
        now_unix: request.now_unix,
        policy: request.policy.clone(),
    };

    let staged = stage_source(&install_request)?;
    commit_staged_skill(
        InstallOperation::Update,
        &install_request,
        staged.source_dir().to_owned(),
        Some(request.previous),
        request.expected_previous_fingerprint.clone(),
    )
}

pub fn uninstall_skill(request: UninstallSkillRequest) -> Result<UninstallSkillResult> {
    uninstall_skill_inner(
        request,
        None::<fn(&Path, usize) -> Result<()>>,
        None,
        false,
        false,
    )
}

/// Keep the App's lockfile reservation through native publication.
pub fn uninstall_skill_admitted<T>(
    request: UninstallSkillRequest,
    candidates: &[SkillLockConversionCandidate],
    reserve: impl FnOnce(&Path, usize) -> Result<T>,
) -> Result<UninstallSkillResult> {
    uninstall_skill_inner(request, Some(reserve), Some(candidates), false, false)
}

/// Finish a durable App removal. The caller holds the package and Skill
/// write admissions and has verified that the package still owns this Skill.
pub fn uninstall_skill_reclaiming<T>(
    request: UninstallSkillRequest,
    candidates: &[SkillLockConversionCandidate],
    reserve: impl FnOnce(&Path, usize) -> Result<T>,
) -> Result<UninstallSkillResult> {
    uninstall_skill_inner(request, Some(reserve), Some(candidates), true, false)
}

/// Remove a retired App Skill whose lock entry was removed before activation.
pub fn uninstall_skill_with_prepared_lock(
    request: UninstallSkillRequest,
) -> Result<UninstallSkillResult> {
    uninstall_skill_inner(
        request,
        None::<fn(&Path, usize) -> Result<()>>,
        None,
        false,
        true,
    )
}

fn uninstall_skill_inner<T>(
    request: UninstallSkillRequest,
    reserve: Option<impl FnOnce(&Path, usize) -> Result<T>>,
    candidates: Option<&[SkillLockConversionCandidate]>,
    reclaim: bool,
    lock_prepared: bool,
) -> Result<UninstallSkillResult> {
    let mut lock = match candidates {
        Some(candidates) => read_skills_lock_for_write(&request.lock_path, candidates)?.0,
        None => read_skills_lock(&request.lock_path)?,
    };
    let removed_lock = remove_lock_entry(&mut lock, &request.skill_id);
    anyhow::ensure!(
        !lock_prepared || removed_lock.is_none(),
        "retired Skill still has a lock entry"
    );

    // A full volume may need the bytes from this Skill before the temporary
    // lockfile fits. Only the canonical App-owned slot can be removed early.
    let app_owned_slot = (candidates.is_some() || lock_prepared)
        && request.remove_install_path
        && request.install_path
            == canonical_skill_install_path(
                &request.install_root,
                &request.skill_id,
                &request.slug,
            )?;
    let reclaim_first = reclaim && app_owned_slot;
    let removed_path = if reclaim_first {
        remove_skill_install_path(&request, true)?
    } else {
        None
    };
    let admitted = if let Some(reserve) = reserve {
        let payload = encode_skills_lock(&lock)?;
        let space = reserve(&request.lock_path, payload.len())?;
        Some((payload, space))
    } else {
        None
    };

    let removed_path = if reclaim_first {
        removed_path
    } else {
        remove_skill_install_path(&request, app_owned_slot)?
    };

    match admitted {
        Some((payload, _space)) => {
            write_encoded_skills_lock_atomic(&request.lock_path, &payload, &lock, |_| {})?;
        }
        None if !lock_prepared => write_skills_lock_atomic(&request.lock_path, &lock)?,
        None => {}
    }

    let audit_event = SkillAuditEvent::uninstall(
        request.skill_id,
        request.owner,
        request.slug,
        request.source_kind,
        serde_json::json!({
            "install_path": request.install_path.display().to_string(),
            "was_present_on_disk": removed_path.is_some(),
            "had_lock_entry": removed_lock.is_some(),
            "managed_path_removed": request.remove_install_path,
        }),
        request.now_unix,
    );

    Ok(UninstallSkillResult {
        removed_path,
        removed_lock_entry: removed_lock,
        audit_events: vec![audit_event],
    })
}

fn remove_skill_install_path(
    request: &UninstallSkillRequest,
    app_owned_slot: bool,
) -> Result<Option<PathBuf>> {
    if !request.remove_install_path {
        return Ok(None);
    }
    let containment = ensure_install_path_contained(&request.install_root, &request.install_path);
    anyhow::ensure!(
        !containment.has_blocking_findings(),
        "uninstall blocked by containment policy"
    );
    if app_owned_slot {
        ensure_managed_skill_slot(
            &request.install_root,
            &request.skill_id,
            &request.install_path,
        )?;
    }
    Ok(
        remove_path_if_present(&request.install_path, app_owned_slot)?
            .then(|| request.install_path.clone()),
    )
}

#[derive(Debug, Clone, Copy)]
pub enum InstallOperation {
    Install,
    Update,
}

pub fn canonical_skill_install_path(
    install_root: &Path,
    skill_id: &SkillId,
    slug: &str,
) -> Result<PathBuf> {
    let mut components = Path::new(slug).components();
    let is_single_leaf = matches!(components.next(), Some(Component::Normal(_)))
        && components.next().is_none()
        && slug != "."
        && slug != "..";
    if !is_single_leaf {
        bail!("skill slug must be one relative path component");
    }
    Ok(install_root.join(skill_id.as_str()).join(slug))
}

/// Check the identity directory before deleting an App's native Skill.
pub fn ensure_managed_skill_slot(install_root: &Path, id: &SkillId, path: &Path) -> Result<()> {
    let slot = path.parent().context("missing Skill install parent")?;
    anyhow::ensure!(
        slot.canonicalize()? == install_root.canonicalize()?.join(id.as_str()),
        "invalid managed Skill slot"
    );
    Ok(())
}

pub fn finalize_prepared_skill_commit(result: &InstallSkillResult) {
    if let Some(rollback) = &result.prepared_commit_rollback
        && !rollback.keep_backup
        && let Some(path) = &rollback.backup_path
    {
        let _ = remove_path_if_present(path, rollback.app_owned);
    }
}

pub fn rollback_prepared_skill_commit(result: &InstallSkillResult, lock_path: &Path) -> Result<()> {
    let Some(rollback) = &result.prepared_commit_rollback else {
        return Ok(());
    };
    remove_path_if_present(result.install_path.as_path(), rollback.app_owned).with_context(
        || {
            format!(
                "failed to remove published package `{}`",
                result.install_path.display()
            )
        },
    )?;
    if let (Some(backup_path), Some(previous_path)) =
        (&rollback.backup_path, &rollback.previous_path)
    {
        fs::rename(backup_path, previous_path).with_context(|| {
            format!(
                "failed to restore previous package `{}`",
                previous_path.display()
            )
        })?;
    }
    let mut lock = read_skills_lock(lock_path)?;
    if let Some(previous) = &rollback.previous_lock_entry {
        upsert_lock_entry(&mut lock, previous.clone());
    } else {
        remove_lock_entry(&mut lock, &result.definition.identity.skill_id);
    }
    write_skills_lock_atomic(lock_path, &lock)
}

pub fn stage_reversible_skill_removals(
    mut request: StageReversibleSkillRemovalsRequest,
) -> Result<ReversibleSkillRemovalBatch> {
    request
        .targets
        .sort_by(|left, right| left.skill_id.cmp(&right.skill_id));
    if request
        .targets
        .windows(2)
        .any(|pair| pair[0].skill_id == pair[1].skill_id)
    {
        bail!("reversible removal targets must have unique SkillId values");
    }

    for target in &request.targets {
        if let Some(path) = target.managed_install_path.as_ref() {
            let containment =
                ensure_install_path_contained(request.install_root.as_path(), path.as_path());
            if containment.has_blocking_findings() {
                bail!(
                    "reversible removal blocked by containment policy for skill `{}`",
                    target.skill_id
                );
            }
        }
    }
    for (index, left) in request.targets.iter().enumerate() {
        let Some(left_path) = left.managed_install_path.as_ref() else {
            continue;
        };
        for right in request.targets.iter().skip(index + 1) {
            let Some(right_path) = right.managed_install_path.as_ref() else {
                continue;
            };
            if left_path == right_path
                || left_path.starts_with(right_path)
                || right_path.starts_with(left_path)
            {
                bail!("reversible removal paths must be distinct and non-overlapping");
            }
        }
    }
    for target in &request.targets {
        let Some(path) = target.managed_install_path.as_ref() else {
            continue;
        };
        let expected = canonical_skill_install_path(
            request.install_root.as_path(),
            &target.skill_id,
            target.slug.as_str(),
        )?;
        if path != &expected {
            bail!(
                "reversible removal path `{}` is not the canonical path `{}` for skill `{}`",
                path.display(),
                expected.display(),
                target.skill_id
            );
        }
    }

    let previous_lock = read_skills_lock(request.lock_path.as_path())?;
    let staging_root = request.install_root.join(".staging");
    fs::create_dir_all(staging_root.as_path())
        .with_context(|| format!("failed to create staging root `{}`", staging_root.display()))?;
    let staging_session_dir = staging_root.join(format!("removal-{}", unique_suffix()));
    fs::create_dir_all(staging_session_dir.as_path()).with_context(|| {
        format!(
            "failed to create removal staging directory `{}`",
            staging_session_dir.display()
        )
    })?;

    let mut removals: Vec<ReversibleSkillRemoval> = Vec::with_capacity(request.targets.len());
    for (index, target) in request.targets.into_iter().enumerate() {
        let original_path = target.managed_install_path;
        let was_present_on_disk = original_path.as_ref().is_some_and(|path| path.exists());
        let staged_path =
            was_present_on_disk.then(|| staging_session_dir.join(target.skill_id.as_str()));
        if let (Some(original_path), Some(staged_path)) = (&original_path, &staged_path) {
            let stage_result = ensure_reversible_removal_path_contained(
                request.install_root.as_path(),
                staged_path.as_path(),
                "staging",
            )
            .and_then(|()| removal_failpoint("stage_move", index))
            .and_then(|()| {
                fs::rename(original_path.as_path(), staged_path.as_path()).with_context(|| {
                    format!(
                        "failed to stage removal of skill `{}` from `{}`",
                        target.skill_id,
                        original_path.display()
                    )
                })
            });
            if let Err(error) = stage_result {
                let rollback_errors =
                    restore_staged_removal_paths(&removals, request.install_root.as_path());
                if rollback_errors.is_empty() {
                    let _ = remove_empty_staging_session(staging_session_dir.as_path());
                }
                return Err(with_rollback_errors(error, rollback_errors));
            }
        }
        let removed_lock_entry = find_lock_entry(&previous_lock, &target.skill_id).cloned();
        removals.push(ReversibleSkillRemoval {
            skill_id: target.skill_id,
            original_path,
            was_present_on_disk,
            removed_lock_entry,
            staged_path,
        });
    }

    let mut updated_lock = previous_lock.clone();
    for removal in &removals {
        remove_lock_entry(&mut updated_lock, &removal.skill_id);
    }
    if let Err(error) = removal_failpoint("lock_write", 0).and_then(|()| {
        write_skills_lock_atomic(request.lock_path.as_path(), &updated_lock)
            .context("failed to write lock after staging reversible removals")
    }) {
        let rollback_errors =
            restore_staged_removal_paths(&removals, request.install_root.as_path());
        if rollback_errors.is_empty() {
            let _ = remove_empty_staging_session(staging_session_dir.as_path());
        }
        return Err(with_rollback_errors(error, rollback_errors));
    }

    Ok(ReversibleSkillRemovalBatch {
        removals,
        install_root: request.install_root,
        lock_path: request.lock_path,
        staging_session_dir,
        previous_lock,
    })
}

pub fn rollback_reversible_skill_removals(batch: &ReversibleSkillRemovalBatch) -> Result<()> {
    let mut errors = restore_staged_removal_paths(&batch.removals, batch.install_root.as_path());
    if let Err(error) = removal_failpoint("rollback_lock", 0).and_then(|()| {
        write_skills_lock_atomic(batch.lock_path.as_path(), &batch.previous_lock)
            .context("failed to restore skills lock after reversible removals")
    }) {
        errors.push(error);
    }
    if let Err(error) = remove_empty_staging_session(batch.staging_session_dir.as_path()) {
        errors.push(error);
    }
    finish_collected_errors("failed to roll back reversible skill removals", errors)
}

pub fn finalize_reversible_skill_removals(batch: &ReversibleSkillRemovalBatch) -> Result<()> {
    let mut errors = Vec::new();
    for (index, removal) in batch.removals.iter().enumerate() {
        let Some(staged_path) = removal.staged_path.as_ref() else {
            continue;
        };
        let finalize_result = ensure_reversible_removal_path_contained(
            batch.install_root.as_path(),
            staged_path.as_path(),
            "staged removal",
        )
        .and_then(|()| removal_failpoint("finalize_remove", index))
        .and_then(|()| {
            remove_path_if_present(staged_path.as_path(), false)
                .with_context(|| format!("failed to finalize removal of `{}`", removal.skill_id))
                .map(|_| ())
        });
        if let Err(error) = finalize_result {
            errors.push(error);
        }
    }
    if let Err(error) = remove_empty_staging_session(batch.staging_session_dir.as_path()) {
        errors.push(error);
    }
    finish_collected_errors("failed to finalize reversible skill removals", errors)
}

fn restore_staged_removal_paths(
    removals: &[ReversibleSkillRemoval],
    install_root: &Path,
) -> Vec<anyhow::Error> {
    let mut errors = Vec::new();
    for (index, removal) in removals.iter().enumerate().rev() {
        let (Some(original_path), Some(staged_path)) =
            (removal.original_path.as_ref(), removal.staged_path.as_ref())
        else {
            continue;
        };
        if !staged_path.exists() {
            if !original_path.exists() {
                errors.push(anyhow::anyhow!(
                    "neither staged nor original path exists for skill `{}`",
                    removal.skill_id
                ));
            }
            continue;
        }
        if original_path.exists() {
            errors.push(anyhow::anyhow!(
                "cannot restore skill `{}` because `{}` already exists",
                removal.skill_id,
                original_path.display()
            ));
            continue;
        }
        let restore_result = ensure_reversible_removal_path_contained(
            install_root,
            staged_path.as_path(),
            "staged removal",
        )
        .and_then(|()| {
            ensure_reversible_removal_path_contained(
                install_root,
                original_path.as_path(),
                "original removal",
            )
        })
        .and_then(|()| removal_failpoint("rollback_move", index))
        .and_then(|()| {
            fs::rename(staged_path.as_path(), original_path.as_path()).with_context(|| {
                format!(
                    "failed to restore skill `{}` to `{}`",
                    removal.skill_id,
                    original_path.display()
                )
            })
        });
        if let Err(error) = restore_result {
            errors.push(error);
        }
    }
    errors
}

fn ensure_reversible_removal_path_contained(
    install_root: &Path,
    path: &Path,
    label: &str,
) -> Result<()> {
    let containment = ensure_install_path_contained(install_root, path);
    if containment.has_blocking_findings() {
        bail!(
            "{label} path `{}` is outside managed install root",
            path.display()
        );
    }
    Ok(())
}

fn remove_empty_staging_session(path: &Path) -> Result<()> {
    if !path.exists() {
        return Ok(());
    }
    match fs::remove_dir(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::DirectoryNotEmpty => Ok(()),
        Err(error) => Err(error)
            .with_context(|| format!("failed to remove staging directory `{}`", path.display())),
    }
}

fn with_rollback_errors(
    primary: anyhow::Error,
    rollback_errors: Vec<anyhow::Error>,
) -> anyhow::Error {
    if rollback_errors.is_empty() {
        return primary;
    }
    anyhow::anyhow!(
        "{primary:#}; rollback also failed: {}",
        rollback_errors
            .iter()
            .map(|error| format!("{error:#}"))
            .collect::<Vec<_>>()
            .join("; ")
    )
}

fn finish_collected_errors(context: &str, errors: Vec<anyhow::Error>) -> Result<()> {
    if errors.is_empty() {
        return Ok(());
    }
    bail!(
        "{context}: {}",
        errors
            .iter()
            .map(|error| format!("{error:#}"))
            .collect::<Vec<_>>()
            .join("; ")
    )
}

#[cfg(not(test))]
fn removal_failpoint(_name: &str, _index: usize) -> Result<()> {
    Ok(())
}

#[cfg(test)]
thread_local! {
    static REMOVAL_FAILPOINTS: std::cell::RefCell<Vec<(&'static str, usize)>> = const {
        std::cell::RefCell::new(Vec::new())
    };
}

#[cfg(test)]
fn removal_failpoint(name: &str, index: usize) -> Result<()> {
    REMOVAL_FAILPOINTS.with(|failpoints| {
        if failpoints
            .borrow()
            .iter()
            .any(|(candidate, candidate_index)| *candidate == name && *candidate_index == index)
        {
            bail!("injected reversible removal failure at {name}[{index}]");
        }
        Ok(())
    })
}

pub fn prepare_materialized_skill(
    request: PrepareMaterializedSkillRequest,
) -> Result<PreparedMaterializedSkill> {
    let mut preparation = MaterializedSkillPreparation::new(request);
    loop {
        if let Some(prepared) = preparation.step(64)? {
            return Ok(prepared);
        }
    }
}

/// Owned preparation for the native watcher. The request and its security scan
/// stay together so a caller cannot substitute a report from another package.
pub struct MaterializedSkillPreparation {
    request: Option<PrepareMaterializedSkillRequest>,
    scan: Option<crate::security::SkillDirectoryScan>,
    input: Option<crate::contract::SkillFileInputRead>,
    report: Option<crate::security::SecurityScanReport>,
    largest_file_bytes: u64,
    watcher: bool,
}

impl MaterializedSkillPreparation {
    pub fn new(request: PrepareMaterializedSkillRequest) -> Self {
        let source_root = request
            .materialized_source_path
            .parent()
            .unwrap_or(&request.materialized_source_path);
        let scan = crate::security::SkillDirectoryScan::new(
            source_root,
            &request.materialized_source_path,
            request.policy.security.max_install_file_bytes.max(1),
        );
        Self {
            request: Some(request),
            scan: Some(scan),
            input: None,
            report: None,
            largest_file_bytes: 0,
            watcher: false,
        }
    }
    /// The watcher never traverses input symlinks; foreground preparation keeps
    /// its existing security-scan policy for contained links.
    pub fn new_for_watcher(request: PrepareMaterializedSkillRequest) -> Self {
        let mut preparation = Self::new(request);
        preparation.watcher = true;
        preparation
    }

    pub fn step(&mut self, entries_budget: usize) -> Result<Option<PreparedMaterializedSkill>> {
        let request = self
            .request
            .as_ref()
            .context("skill preparation completed")?
            .clone();
        self.step_facts(entries_budget)?
            .map(|facts| facts.prepare(request))
            .transpose()
    }

    /// Physical directory security facts and source bytes, independently of a
    /// Workspace ID or policy decision. Never reusable for another source path.
    pub fn step_facts(&mut self, entries_budget: usize) -> Result<Option<MaterializedSkillFacts>> {
        if let Some(scan) = self.scan.as_mut() {
            if !scan.step(entries_budget.min(64)) {
                return Ok(None);
            }
            let scan = self.scan.take().expect("scan exists");
            self.largest_file_bytes = scan.largest_file_bytes;
            let report = scan.report();
            if report.decision == crate::security::SecurityDecision::Block {
                bail!("install blocked by security scan findings");
            }
            let request = self
                .request
                .as_ref()
                .context("skill preparation completed")?;
            let path = &request.materialized_source_path;
            self.input = Some(crate::contract::SkillFileInputRead::new(
                request.skill_id.clone(),
                &path.join("SKILL.md"),
                request.source_kind,
                path.parent().unwrap_or(path),
                request.policy.security.max_install_file_bytes.max(1),
            ));
            self.input
                .as_mut()
                .expect("input reader exists")
                .follow_links = !self.watcher;
            self.report = Some(report);
            return Ok(None);
        }
        // One read quantum, then a cancellation checkpoint in the owning worker.
        // Parsing remains one domain-bounded unit per input (not incremental).
        if !self
            .input
            .as_mut()
            .context("skill preparation completed")?
            .step(256 * 1024)?
        {
            return Ok(None);
        }
        let input = self.input.take().expect("input exists").finish()?;
        let request = self.request.take().expect("request exists");
        Ok(Some(MaterializedSkillFacts {
            largest_file_bytes: self.largest_file_bytes.max(input.len() as u64),
            source_path: request.materialized_source_path,
            input,
            security_report: self.report.take().expect("security report exists"),
        }))
    }
}

/// Owned facts of one source directory, retained only by a root round. Security
/// thresholds, trust, dependency policy and source-kind parsing remain per scope.
#[derive(Debug)]
pub struct MaterializedSkillFacts {
    source_path: PathBuf,
    input: crate::contract::SkillFileInput,
    largest_file_bytes: u64,
    security_report: crate::security::SecurityScanReport,
}
impl MaterializedSkillFacts {
    /// Bytes actually read to prepare the two metadata inputs, excluding later
    /// destination copies and publication freshness checks.
    pub fn input_bytes_read(&self) -> usize {
        self.input.input_bytes_read
    }
    pub fn input_revision(&self) -> crate::contract::SkillInputRevision {
        self.input.revision().clone()
    }
    pub fn definition_for(
        &self,
        request: &PrepareMaterializedSkillRequest,
    ) -> Result<crate::compile::SkillDefinition> {
        self.scoped_definition(request)
            .map(|(definition, _)| definition)
    }
    fn scoped_definition(
        &self,
        request: &PrepareMaterializedSkillRequest,
    ) -> Result<(crate::compile::SkillDefinition, DependencyCheckResult)> {
        if request.materialized_source_path != self.source_path {
            bail!("materialized source facts cannot change path");
        }
        if self.largest_file_bytes > request.policy.security.max_install_file_bytes.max(1) as u64 {
            bail!("install blocked by file size policy");
        }
        let definition = self
            .input
            .parse(request.skill_id.clone(), request.source_kind)?;
        if !request.policy.security.allow_untrusted_install
            && matches!(
                definition.runtime.trust_level,
                crate::contract::SkillTrustLevel::Untrusted
            )
        {
            bail!("untrusted skill is blocked by policy");
        }
        let dependency_report =
            evaluate_skill_dependencies(&definition, &request.policy.dependency_input);
        if request.policy.block_on_dependency_failures && dependency_report.has_failures() {
            bail!("install blocked by dependency failures");
        }
        Ok((definition, dependency_report))
    }
    pub fn prepare(
        self,
        request: PrepareMaterializedSkillRequest,
    ) -> Result<PreparedMaterializedSkill> {
        let (definition, dependency_report) = self.scoped_definition(&request)?;
        Ok(PreparedMaterializedSkill {
            input_revision: self.input.revision().clone(),
            definition,
            dependency_report,
            source_kind: request.source_kind,
            source_ref: request.source_ref,
            source_path: self.source_path,
            security_report: self.security_report,
        })
    }
}

pub fn commit_prepared_skill(request: CommitPreparedSkillRequest) -> Result<InstallSkillResult> {
    commit_prepared_skill_inner(request, None::<fn(&Path, usize) -> Result<()>>, None)
}

/// Let an App package owner account for the atomic lockfile replacement and its
/// rollback before the native installation moves any files.
pub fn commit_prepared_skill_admitted(
    request: CommitPreparedSkillRequest,
    reserve_lock_write: impl FnOnce(&Path, usize) -> Result<()>,
) -> Result<InstallSkillResult> {
    commit_prepared_skill_inner(request, Some(reserve_lock_write), None)
}

/// Keep the first native directory for the enclosing retained-App update.
pub fn commit_prepared_skill_retained(
    request: CommitPreparedSkillRequest,
    backup_path: &Path,
) -> Result<InstallSkillResult> {
    commit_prepared_skill_inner(
        request,
        Some(|_: &Path, _: usize| Ok(())),
        Some(backup_path),
    )
}

fn publish_staged_skill(source: &Path, target: &Path, app_owned: bool) -> std::io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if app_owned {
        use rustix::fs::{Mode, OFlags, fchmod, fstat, open};

        let directory = open(
            source,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        let original_mode = Mode::from_raw_mode(fstat(&directory)?.st_mode);
        if !original_mode.contains(Mode::WUSR) {
            // Moving to a different parent needs write access to change '..'.
            // Only the owned staging root needs to be writable during rename.
            fchmod(&directory, original_mode | Mode::WUSR)?;
            if let Err(error) = fs::rename(source, target) {
                let _ = fchmod(&directory, original_mode);
                return Err(error);
            }
            if let Err(error) = fchmod(&directory, original_mode) {
                // Return the unpublished tree to its staging owner when possible.
                // Otherwise discard only this candidate before update restores
                // the previous directory. Preserve the metadata error either way.
                if fs::rename(target, source).is_err() {
                    let _ = remove_owned_package_tree(target);
                }
                return Err(error.into());
            }
            return Ok(());
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let _ = app_owned;
    fs::rename(source, target)
}

fn commit_prepared_skill_inner(
    request: CommitPreparedSkillRequest,
    reserve_lock_write: Option<impl FnOnce(&Path, usize) -> Result<()>>,
    retained_backup: Option<&Path>,
) -> Result<InstallSkillResult> {
    let app_owned = reserve_lock_write.is_some();
    let prepared = request.prepared;
    let definition = prepared.definition.clone();
    let target_path = canonical_skill_install_path(
        request.install_root.as_path(),
        &definition.identity.skill_id,
        definition.identity.slug.as_str(),
    )?;

    let mut lock = read_skills_lock(request.lock_path.as_path())?;

    let source_kind = prepared.source_kind.as_db_value().to_owned();

    let previous_lock_entry = find_lock_entry(&lock, &definition.identity.skill_id).cloned();

    let previous_installation = match request.operation {
        InstallOperation::Install => {
            if request.previous.is_some() {
                bail!("install must not include previous installation state");
            }
            None
        }
        InstallOperation::Update => Some(request.previous.as_ref().with_context(|| {
            format!(
                "cannot update skill `{}` without authoritative previous installation state",
                definition.identity.skill_id
            )
        })?),
    };

    if let Some(expected) = request.expected_previous_fingerprint.as_deref()
        && let Some(previous) = previous_installation
        && previous.fingerprint != expected
    {
        if request.policy.block_on_fingerprint_mismatch {
            bail!(
                "update blocked: expected previous fingerprint `{expected}`, found `{}`",
                previous.fingerprint
            );
        }
    }

    let previous_lock_bytes = if reserve_lock_write.is_some() {
        encode_skills_lock(&lock)?.len()
    } else {
        0
    };
    let lock_entry = SkillLockEntry {
        skill_id: definition.identity.skill_id.clone(),
        owner: definition.identity.owner.clone(),
        slug: definition.identity.slug.clone(),
        source_kind: source_kind.clone(),
        source_ref: prepared.source_ref.clone(),
        install_path: target_path.display().to_string(),
        version: definition.identity.version_hint.clone(),
        trust_level: definition.runtime.trust_level.clone(),
        fingerprint: definition.identity.fingerprint.clone(),
        installed_at: previous_lock_entry
            .as_ref()
            .map(|entry| entry.installed_at)
            .unwrap_or(request.now_unix),
    };
    upsert_lock_entry(&mut lock, lock_entry.clone());
    let admitted_payload = if let Some(reserve_lock_write) = reserve_lock_write {
        let payload = encode_skills_lock(&lock)?;
        reserve_lock_write(&request.lock_path, payload.len().max(previous_lock_bytes))?;
        Some(payload)
    } else {
        None
    };

    fs::create_dir_all(request.install_root.as_path()).with_context(|| {
        format!(
            "failed to create install root `{}`",
            request.install_root.display()
        )
    })?;

    if let Some(parent) = target_path.parent() {
        fs::create_dir_all(parent).with_context(|| {
            format!(
                "failed to create install parent directory `{}`",
                parent.display()
            )
        })?;
    }

    let containment =
        ensure_install_path_contained(request.install_root.as_path(), target_path.as_path());

    if containment.has_blocking_findings() {
        bail!(
            "target install path `{}` is outside install root",
            target_path.display()
        );
    }

    if app_owned {
        ensure_managed_skill_slot(
            &request.install_root,
            &definition.identity.skill_id,
            &target_path,
        )?;
    }
    let mut update_backup = None;
    match request.operation {
        InstallOperation::Install => {
            if previous_lock_entry.is_some() {
                bail!(
                    "skill `{}` is already installed",
                    definition.identity.skill_id
                );
            }
            if target_path.exists() {
                bail!(
                    "skill `{}` already installed at `{}`",
                    definition.identity.slug,
                    target_path.display()
                );
            }
            publish_staged_skill(&prepared.source_path, &target_path, app_owned).with_context(
                || {
                    format!(
                        "failed to move staged skill into `{}`",
                        target_path.display()
                    )
                },
            )?;
        }
        InstallOperation::Update => {
            let previous = previous_installation.with_context(|| {
                format!(
                    "cannot update skill `{}` without authoritative previous installation state",
                    definition.identity.skill_id
                )
            })?;
            if let Some(previous_path) = previous.managed_install_path.as_ref() {
                let previous_containment = ensure_install_path_contained(
                    request.install_root.as_path(),
                    previous_path.as_path(),
                );
                if previous_containment.has_blocking_findings() {
                    bail!("update blocked by containment policy for previous installation");
                }
                if previous_path.exists() {
                    let backup_path = if let Some(path) = retained_backup
                        && !path.try_exists()?
                    {
                        anyhow::ensure!(
                            path != previous_path.as_path()
                                && path != target_path.as_path()
                                && path.parent() == previous_path.parent()
                                && !ensure_install_path_contained(&request.install_root, path)
                                    .has_blocking_findings(),
                            "invalid retained Skill backup path"
                        );
                        path.to_owned()
                    } else {
                        request
                            .install_root
                            .join(definition.identity.skill_id.as_str())
                            .join(format!(
                                ".backup-{}-{}",
                                definition.identity.slug,
                                unique_suffix()
                            ))
                    };
                    if target_path != *previous_path {
                        remove_path_if_present(target_path.as_path(), app_owned).with_context(
                            || {
                                format!(
                                    "failed to replace stale update target `{}`",
                                    target_path.display()
                                )
                            },
                        )?;
                    }
                    fs::rename(previous_path.as_path(), backup_path.as_path()).with_context(
                        || {
                            format!(
                                "failed to create rollback copy for `{}` before update",
                                previous_path.display()
                            )
                        },
                    )?;
                    update_backup = Some((backup_path, previous_path.clone()));
                } else {
                    remove_path_if_present(target_path.as_path(), app_owned).with_context(
                        || {
                            format!(
                                "failed to replace stale update target `{}`",
                                target_path.display()
                            )
                        },
                    )?;
                }
            } else {
                remove_path_if_present(target_path.as_path(), app_owned).with_context(|| {
                    format!(
                        "failed to replace stale update target `{}`",
                        target_path.display()
                    )
                })?;
            }

            if let Err(error) = publish_staged_skill(&prepared.source_path, &target_path, app_owned)
            {
                if let Some((backup_path, previous_path)) = &update_backup {
                    let _ = fs::rename(backup_path.as_path(), previous_path.as_path());
                }
                return Err(error).with_context(|| {
                    format!(
                        "failed to move staged update into `{}`",
                        target_path.display()
                    )
                });
            }
        }
    }

    let written = match admitted_payload {
        Some(payload) => {
            write_encoded_skills_lock_atomic(&request.lock_path, &payload, &lock, |_| {})
        }
        None => write_skills_lock_atomic(&request.lock_path, &lock),
    };
    if let Err(error) = written {
        let _ = remove_path_if_present(target_path.as_path(), app_owned);
        if let Some((backup_path, previous_path)) = &update_backup {
            let _ = fs::rename(backup_path.as_path(), previous_path.as_path());
        }
        return Err(error).context("failed to commit skills lock; package publication rolled back");
    }
    let prepared_commit_rollback = Some(PreparedCommitRollback {
        app_owned,
        keep_backup: update_backup
            .as_ref()
            .is_some_and(|(path, _)| retained_backup == Some(path.as_path())),
        previous_path: update_backup
            .as_ref()
            .map(|(_, previous_path)| previous_path.clone()),
        backup_path: update_backup
            .as_ref()
            .map(|(backup_path, _)| backup_path.clone()),
        previous_lock_entry: previous_lock_entry.clone(),
    });

    let mut audit_events = Vec::new();

    match request.operation {
        InstallOperation::Install => audit_events.push(SkillAuditEvent::install(
            definition.identity.skill_id.clone(),
            definition.identity.owner.clone(),
            definition.identity.slug.clone(),
            source_kind.clone(),
            serde_json::json!({
                "fingerprint": definition.identity.fingerprint,
                "source_ref": prepared.source_ref,
                "install_path": target_path.display().to_string(),
                "dependency_failures": prepared.dependency_report.failing_diagnostics(),
                "security_decision": prepared.security_report.decision,
            }),
            request.now_unix,
        )),
        InstallOperation::Update => audit_events.push(SkillAuditEvent::update(
            definition.identity.skill_id.clone(),
            definition.identity.owner.clone(),
            definition.identity.slug.clone(),
            source_kind.clone(),
            serde_json::json!({
                "updated_from": previous_installation.map(|previous| previous.fingerprint.clone()),
                "updated_to": definition.identity.fingerprint,
                "source_ref": prepared.source_ref,
                "install_path": target_path.display().to_string(),
                "dependency_failures": prepared.dependency_report.failing_diagnostics(),
                "security_decision": prepared.security_report.decision,
            }),
            request.now_unix,
        )),
    }

    if let Some(expected) = request.expected_previous_fingerprint.as_deref()
        && let Some(previous) = previous_installation
        && previous.fingerprint != expected
        && !request.policy.block_on_fingerprint_mismatch
    {
        audit_events.push(SkillAuditEvent::new(
            definition.identity.skill_id.clone(),
            definition.identity.owner.clone(),
            definition.identity.slug.clone(),
            source_kind,
            SkillAuditAction::SecurityWarn,
            SkillAuditDecision::Warning,
            Some("provenance.fingerprint_mismatch".to_owned()),
            serde_json::json!({
                "expected": expected,
                "actual": previous.fingerprint,
            }),
            request.now_unix,
        ));
    }

    Ok(InstallSkillResult {
        definition,
        install_path: target_path,
        dependency_report: prepared.dependency_report,
        security_report: prepared.security_report,
        lock_entry,
        audit_events,
        prepared_commit_rollback,
    })
}

fn commit_staged_skill(
    operation: InstallOperation,
    request: &InstallSkillRequest,
    staging_dir: PathBuf,
    previous: Option<PreviousSkillInstallation>,
    expected_previous_fingerprint: Option<String>,
) -> Result<InstallSkillResult> {
    let prepared = prepare_materialized_skill(PrepareMaterializedSkillRequest {
        skill_id: request.skill_id.clone(),
        source_kind: request.source_kind.clone(),
        source_ref: request.source_ref.clone(),
        materialized_source_path: staging_dir,
        policy: request.policy.clone(),
    })?;
    let mut result = commit_prepared_skill(CommitPreparedSkillRequest {
        operation,
        prepared,
        install_root: request.install_root.clone(),
        lock_path: request.lock_path.clone(),
        previous,
        expected_previous_fingerprint,
        now_unix: request.now_unix,
        policy: request.policy.clone(),
    })?;
    finalize_prepared_skill_commit(&result);
    result.prepared_commit_rollback = None;
    Ok(result)
}

const SKILL_COPY_PREFIX: &str = "owned-copy-";
const APP_SKILL_COPY_PREFIX: &str = "owned-app-copy-";
const SKILL_COPY_SUFFIX_BYTES: usize = 12;
const SKILL_COPY_LOCK: &str = ".copy-owners.lock";

#[derive(Debug)]
pub struct StagedSkillFolder {
    source_dir: PathBuf,
    app_owned: bool,
    // Clean the copy before releasing its shared lock.
    _directory: tempfile::TempDir,
    _lease: fs::File,
}

impl StagedSkillFolder {
    pub fn source_dir(&self) -> &Path {
        &self.source_dir
    }
}

impl Drop for StagedSkillFolder {
    fn drop(&mut self) {
        if self.app_owned {
            let _ = remove_owned_package_tree(self._directory.path());
        }
    }
}

fn open_skill_copy_lock(staging_root: &Path, create: bool) -> std::io::Result<fs::File> {
    let path = staging_root.join(SKILL_COPY_LOCK);
    let mut options = fs::OpenOptions::new();
    options.read(true).write(true).create(create);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("invalid Skill staging lock file"));
    }
    Ok(file)
}

/// Recover only copies created under the shared staging lease. If another
/// process still has a copy, leave this root for a later recovery.
pub fn recover_abandoned_skill_copies(install_root: &Path) -> Result<()> {
    let staging_root = install_root.join(".staging");
    match fs::symlink_metadata(&staging_root) {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    }
    let lease = match open_skill_copy_lock(&staging_root, false) {
        Ok(lease) => lease,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    match lease.try_lock() {
        Ok(()) => {}
        Err(fs::TryLockError::WouldBlock) => return Ok(()),
        Err(fs::TryLockError::Error(error)) => return Err(error.into()),
    }

    for entry in fs::read_dir(staging_root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let (suffix, app_owned) = if let Some(suffix) = name.strip_prefix(APP_SKILL_COPY_PREFIX) {
            (suffix, true)
        } else if let Some(suffix) = name.strip_prefix(SKILL_COPY_PREFIX) {
            (suffix, false)
        } else {
            continue;
        };
        if suffix.len() == SKILL_COPY_SUFFIX_BYTES
            && suffix.bytes().all(|byte| byte.is_ascii_alphanumeric())
            && entry.file_type()?.is_dir()
        {
            if app_owned {
                remove_owned_package_tree(&entry.path())?;
            } else {
                fs::remove_dir_all(entry.path())?;
            }
        }
    }
    Ok(())
}

fn stage_source(request: &InstallSkillRequest) -> Result<StagedSkillFolder> {
    stage_skill_folder(
        &request.source_path,
        &request.install_root,
        &request.policy,
        false,
    )
}

/// The native folder staging operation, also used by host-managed package
/// members before the same prepare/security/commit path. Never moves the source.
pub fn stage_skill_folder(
    source_path: &Path,
    install_root: &Path,
    policy: &SkillInstallerPolicy,
    preserve_directory_modes: bool,
) -> Result<StagedSkillFolder> {
    stage_skill_folder_inner(
        source_path,
        install_root,
        policy,
        preserve_directory_modes,
        None,
    )
}

/// Stage an existing App member with the same native Skill byte limits and
/// the caller's independently reserved package entry limit.
pub fn stage_app_skill_folder(
    source_path: &Path,
    install_root: &Path,
    policy: &SkillInstallerPolicy,
    max_bytes: usize,
    max_entries: usize,
    cancelled: impl Fn() -> bool,
) -> Result<StagedSkillFolder> {
    stage_skill_folder_inner(
        source_path,
        install_root,
        policy,
        true,
        Some((max_bytes, max_entries, &cancelled)),
    )
}

fn stage_skill_folder_inner(
    source_path: &Path,
    install_root: &Path,
    policy: &SkillInstallerPolicy,
    preserve_directory_modes: bool,
    app_limit: Option<(usize, usize, &dyn Fn() -> bool)>,
) -> Result<StagedSkillFolder> {
    let source_root = fs::canonicalize(source_path).with_context(|| {
        format!(
            "failed to canonicalize source path `{}`",
            source_path.display()
        )
    })?;
    if !source_root.is_dir() {
        bail!(
            "skill source path `{}` must be a directory",
            source_root.display()
        );
    }

    let staging_root = install_root.join(".staging");
    fs::create_dir_all(staging_root.as_path())
        .with_context(|| format!("failed to create staging root `{}`", staging_root.display()))?;
    anyhow::ensure!(
        fs::symlink_metadata(&staging_root)?.is_dir(),
        "invalid Skill staging directory"
    );
    let lease = open_skill_copy_lock(&staging_root, true)?;
    lease.lock_shared()?;
    let app_owned = app_limit.is_some();
    let prefix = if app_owned {
        APP_SKILL_COPY_PREFIX
    } else {
        SKILL_COPY_PREFIX
    };
    let staging = tempfile::Builder::new()
        .prefix(prefix)
        .rand_bytes(SKILL_COPY_SUFFIX_BYTES)
        .tempdir_in(&staging_root)
        .with_context(|| {
            format!(
                "failed to create staging directory in `{}`",
                staging_root.display()
            )
        })?;
    let source_dir_name = source_root
        .file_name()
        .and_then(|value| value.to_str())
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("skill");
    let staged = StagedSkillFolder {
        source_dir: staging.path().join(source_dir_name),
        app_owned,
        _directory: staging,
        _lease: lease,
    };
    let staged_skill_dir = staged.source_dir();
    fs::create_dir(staged_skill_dir).with_context(|| {
        format!(
            "failed to create staged skill directory `{}`",
            staged_skill_dir.display()
        )
    })?;

    copy_tree_secure(
        source_root.as_path(),
        staged_skill_dir,
        policy.security.max_install_file_bytes.max(1),
        policy
            .security
            .max_install_archive_bytes
            .max(1)
            .min(app_limit.map_or(usize::MAX, |(bytes, _, _)| bytes)),
        preserve_directory_modes,
        app_limit,
    )?;

    if preserve_directory_modes {
        fs::set_permissions(staged_skill_dir, fs::metadata(&source_root)?.permissions())?;
    }
    Ok(staged)
}

fn copy_tree_secure(
    source_root: &Path,
    target_root: &Path,
    max_file_bytes: usize,
    max_total_bytes: usize,
    preserve_directory_modes: bool,
    app_limit: Option<(usize, usize, &dyn Fn() -> bool)>,
) -> Result<()> {
    let mut queue = VecDeque::new();
    queue.push_back(PathBuf::new());
    let mut total_copied = 0usize;
    let mut entries_copied = 0usize;
    let mut directory_modes = Vec::new();

    while let Some(relative) = queue.pop_front() {
        let source_dir = source_root.join(relative.as_path());
        let entries = fs::read_dir(source_dir.as_path()).with_context(|| {
            format!("failed to read source directory `{}`", source_dir.display())
        })?;

        for entry in entries.flatten() {
            if let Some((_, limit, cancelled)) = app_limit {
                entries_copied += 1;
                anyhow::ensure!(!cancelled(), "cancelled");
                anyhow::ensure!(entries_copied <= limit, "entry_limit");
            }
            let source_path = entry.path();
            let metadata = fs::symlink_metadata(source_path.as_path()).with_context(|| {
                format!("failed to read metadata for `{}`", source_path.display())
            })?;
            let name = entry.file_name();
            let rel_path = relative.join(name);
            reject_non_contained_relative_path(rel_path.as_path())?;
            let target_path = target_root.join(rel_path.as_path());

            if metadata.file_type().is_symlink() {
                bail!(
                    "installer blocked symlink `{}`; source archives must not contain symlinks",
                    source_path.display()
                );
            }

            if metadata.is_dir() {
                fs::create_dir_all(target_path.as_path()).with_context(|| {
                    format!(
                        "failed to create target directory `{}`",
                        target_path.display()
                    )
                })?;
                if preserve_directory_modes {
                    directory_modes.push((target_path, metadata.permissions()));
                }
                queue.push_back(rel_path);
                continue;
            }

            if metadata.is_file() {
                let file_size = usize::try_from(metadata.len()).unwrap_or(usize::MAX);
                if file_size > max_file_bytes {
                    bail!(
                        "installer blocked `{}`: file size {} exceeds limit {}",
                        source_path.display(),
                        file_size,
                        max_file_bytes
                    );
                }
                total_copied = total_copied.saturating_add(file_size);
                if total_copied > max_total_bytes {
                    bail!(
                        "installer blocked source copy: total size {} exceeds limit {}",
                        total_copied,
                        max_total_bytes
                    );
                }

                if let Some(parent) = target_path.parent() {
                    fs::create_dir_all(parent).with_context(|| {
                        format!("failed to create parent directory `{}`", parent.display())
                    })?;
                }
                let copied = if let Some((_, _, cancelled)) = app_limit {
                    copy_app_skill_file(&source_path, &target_path, file_size, cancelled)
                } else {
                    fs::copy(&source_path, &target_path)
                        .map(|_| ())
                        .map_err(Into::into)
                };
                copied.with_context(|| {
                    format!(
                        "failed to copy `{}` to `{}`",
                        source_path.display(),
                        target_path.display()
                    )
                })?;
            }
        }
    }

    // Apply modes after copy so read-only source directories do not prevent
    // copying their contents. Legacy standalone staging retains its old modes.
    for (path, mode) in directory_modes.into_iter().rev() {
        fs::set_permissions(path, mode)?;
    }
    Ok(())
}

fn copy_app_skill_file(
    source: &Path,
    target: &Path,
    size: usize,
    cancelled: &dyn Fn() -> bool,
) -> Result<()> {
    use std::io::{Read, Write};

    let mut input = fs::File::open(source)?;
    let mut output = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target)?;
    let mut remaining = size;
    let mut chunk = [0; 64 * 1024];
    while remaining != 0 {
        anyhow::ensure!(!cancelled(), "cancelled");
        let wanted = remaining.min(chunk.len());
        let read = input.read(&mut chunk[..wanted])?;
        anyhow::ensure!(read != 0, "source_changed");
        output.write_all(&chunk[..read])?;
        remaining -= read;
    }
    anyhow::ensure!(!cancelled(), "cancelled");
    anyhow::ensure!(input.read(&mut chunk[..1])? == 0, "source_changed");
    output.set_permissions(input.metadata()?.permissions())?;
    Ok(())
}

fn reject_non_contained_relative_path(path: &Path) -> Result<()> {
    if path.is_absolute() {
        bail!("installer blocked absolute path entry `{}`", path.display());
    }
    if path
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        bail!("installer blocked traversal entry `{}`", path.display());
    }
    Ok(())
}

fn remove_path_if_present(path: &Path, app_owned: bool) -> Result<bool> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to inspect path `{}`", path.display()));
        }
    };
    if metadata.is_dir() && !metadata.file_type().is_symlink() {
        let removed = if app_owned {
            remove_owned_package_tree(path)
        } else {
            fs::remove_dir_all(path)
        };
        removed.with_context(|| format!("failed to remove directory `{}`", path.display()))?;
    } else {
        fs::remove_file(path)
            .with_context(|| format!("failed to remove path `{}`", path.display()))?;
    }
    Ok(true)
}

fn unique_suffix() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_nanos())
        .unwrap_or_default();
    format!("stage-{nanos}")
}

#[cfg(test)]
mod tests {
    use super::{
        CommitPreparedSkillRequest, InstallOperation, InstallSkillRequest,
        PrepareMaterializedSkillRequest, PreviousSkillInstallation, REMOVAL_FAILPOINTS,
        ReversibleSkillRemovalTarget, SkillInstallerPolicy, StageReversibleSkillRemovalsRequest,
        UninstallSkillRequest, UpdateSkillRequest, commit_prepared_skill,
        finalize_reversible_skill_removals, install_skill, prepare_materialized_skill,
        rollback_prepared_skill_commit, rollback_reversible_skill_removals,
        stage_reversible_skill_removals, uninstall_skill, update_skill,
    };
    use crate::contract::SkillSourceKind;
    use crate::provenance::{find_lock_entry, read_skills_lock};
    use pioneer_protocol::SkillId;
    use std::fs;
    use std::path::{Path, PathBuf};

    // Stage A coverage. NOT_RUN; no test compilation has been authorized.
    #[test]
    fn package_folder_staging_and_assets_only_commit_preserve_source_and_identity() {
        let root = temp_case("package-assets-only");
        let source = root.join("source");
        write_skill(&source, "Asset Skill", "assets update");
        fs::create_dir_all(source.join("assets")).unwrap();
        fs::write(source.join("assets/data"), "before").unwrap();
        let skill_id = SkillId::new("A".repeat(21)).unwrap();
        let install_root = root.join("installed");
        let lock_path = install_root.join("skills-lock.toml");
        let installed = super::install_skill(super::InstallSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::User,
            source_ref: "original".into(),
            source_path: source.clone(),
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            now_unix: 1,
            policy: Default::default(),
        })
        .unwrap();
        fs::write(source.join("assets/data"), "after").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(
                source.join("assets/data"),
                fs::Permissions::from_mode(0o755),
            )
            .unwrap();
        }
        let staged =
            super::stage_skill_folder(&source, &install_root, &Default::default(), true).unwrap();
        let prepared = super::prepare_materialized_skill(super::PrepareMaterializedSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::User,
            source_ref: "plugin:parent:member".into(),
            materialized_source_path: staged.source_dir().to_owned(),
            policy: Default::default(),
        })
        .unwrap();
        assert_eq!(
            prepared.definition.identity.fingerprint,
            installed.definition.identity.fingerprint
        );
        let updated = super::commit_prepared_skill(super::CommitPreparedSkillRequest {
            operation: super::InstallOperation::Update,
            prepared,
            install_root,
            lock_path,
            previous: Some(super::PreviousSkillInstallation {
                managed_install_path: Some(installed.install_path),
                fingerprint: installed.definition.identity.fingerprint,
            }),
            expected_previous_fingerprint: None,
            now_unix: 2,
            policy: Default::default(),
        })
        .unwrap();
        assert_eq!(updated.definition.identity.skill_id, skill_id);
        assert_eq!(
            fs::read_to_string(updated.install_path.join("assets/data")).unwrap(),
            "after"
        );
        assert!(source.join("SKILL.md").is_file());
        assert_eq!(
            fs::read_to_string(source.join("assets/data")).unwrap(),
            "after"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(updated.install_path.join("assets/data"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o755
            );
        }
        super::finalize_prepared_skill_commit(&updated);
        let _ = fs::remove_dir_all(root);
    }

    fn temp_case(name: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("unix timestamp")
            .as_nanos();
        let path = std::env::temp_dir().join(format!("pioneer-skills-installer-{name}-{nanos}"));
        fs::create_dir_all(&path).expect("create temp dir");
        path
    }

    fn write_skill(dir: &std::path::Path, name: &str, description: &str) {
        let slug = name
            .chars()
            .map(|ch| {
                if ch.is_ascii_alphanumeric() {
                    ch.to_ascii_lowercase()
                } else {
                    '-'
                }
            })
            .collect::<String>()
            .split('-')
            .filter(|segment| !segment.is_empty())
            .collect::<Vec<_>>()
            .join("-");
        fs::create_dir_all(dir).expect("create skill dir");
        fs::write(
            dir.join("SKILL.md"),
            format!("---\nname: {name}\nslug: {slug}\ndescription: {description}\n---\nBody"),
        )
        .expect("write skill");
    }

    fn id(value: &str) -> SkillId {
        SkillId::new(value).unwrap()
    }

    struct RemovalFailpointGuard;

    impl Drop for RemovalFailpointGuard {
        fn drop(&mut self) {
            REMOVAL_FAILPOINTS.with(|failpoints| failpoints.borrow_mut().clear());
        }
    }

    fn removal_failpoints(points: Vec<(&'static str, usize)>) -> RemovalFailpointGuard {
        REMOVAL_FAILPOINTS.with(|failpoints| *failpoints.borrow_mut() = points);
        RemovalFailpointGuard
    }

    #[test]
    fn install_update_uninstall_roundtrip_is_deterministic() {
        let root = temp_case("roundtrip");
        let source = root.join("source");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        write_skill(source.as_path(), "Agent Browser", "v1");
        let skill_id = id("AAAAAAAAAAAAAAAAAAAAA");

        let install = install_skill(InstallSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::Registry,
            source_ref: "github.com/example/agent-browser".to_owned(),
            source_path: source.clone(),
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            now_unix: 1_700_000_000,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("install");
        assert!(install.install_path.exists());
        assert!(
            install
                .install_path
                .ends_with("AAAAAAAAAAAAAAAAAAAAA/agent-browser"),
            "install path must be skill-id/slug, got {}",
            install.install_path.display()
        );
        assert_eq!(install.audit_events.len(), 1);

        write_skill(source.as_path(), "Agent Browser", "v2");
        let update = update_skill(UpdateSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::Registry,
            source_ref: "github.com/example/agent-browser".to_owned(),
            source_path: source.clone(),
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            previous: PreviousSkillInstallation {
                managed_install_path: Some(install.install_path.clone()),
                fingerprint: install.lock_entry.fingerprint.clone(),
            },
            expected_previous_fingerprint: Some(install.lock_entry.fingerprint.clone()),
            now_unix: 1_700_000_100,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("update");
        assert!(update.install_path.exists());
        assert_ne!(
            install.lock_entry.fingerprint,
            update.lock_entry.fingerprint
        );

        let uninstall = uninstall_skill(UninstallSkillRequest {
            skill_id,
            owner: update.definition.identity.owner.clone(),
            slug: update.definition.identity.slug.clone(),
            source_kind: "registry".to_owned(),
            install_path: update.install_path.clone(),
            remove_install_path: true,
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            now_unix: 1_700_000_200,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("uninstall");
        assert!(uninstall.removed_path.is_some());
        assert!(!update.install_path.exists());
        assert_eq!(uninstall.audit_events.len(), 1);

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn staging_recovery_requires_all_copy_owners_to_be_gone() {
        let root = tempfile::tempdir().unwrap();
        let install_root = root.path().join("managed");
        let source = root.path().join("source");
        fs::create_dir(&source).unwrap();
        write_skill(&source, "Concurrent Skill", "prepared separately");

        let first =
            super::stage_skill_folder(&source, &install_root, &Default::default(), true).unwrap();
        let second =
            super::stage_skill_folder(&source, &install_root, &Default::default(), true).unwrap();
        let staging = install_root.join(".staging");
        // Model a copy left behind by a terminated process.
        let abandoned = tempfile::Builder::new()
            .prefix(super::SKILL_COPY_PREFIX)
            .rand_bytes(super::SKILL_COPY_SUFFIX_BYTES)
            .tempdir_in(&staging)
            .unwrap()
            .keep();
        fs::write(abandoned.join("payload"), "abandoned copy").unwrap();
        let reversible = staging.join("removal-stage-1");
        let legacy = staging.join("stage-1");
        for directory in [&reversible, &legacy] {
            fs::create_dir(directory).unwrap();
            fs::write(directory.join("payload"), "retained until safe").unwrap();
        }

        super::recover_abandoned_skill_copies(&install_root).unwrap();
        assert!(abandoned.exists());
        assert!(first.source_dir().join("SKILL.md").is_file());
        assert!(second.source_dir().join("SKILL.md").is_file());

        let first_path = first.source_dir().to_owned();
        drop(first);
        assert!(!first_path.exists());
        super::recover_abandoned_skill_copies(&install_root).unwrap();
        assert!(abandoned.exists());

        drop(second);
        super::recover_abandoned_skill_copies(&install_root).unwrap();
        assert!(!abandoned.exists());
        assert!(reversible.join("payload").is_file());
        assert!(legacy.join("payload").is_file());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn publishing_readonly_app_skill_across_directories_preserves_mode() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let staging = root.path().join("staging");
        let source = staging.join("skill");
        let target = root.path().join("published");
        fs::create_dir_all(&source).unwrap();
        write_skill(&source, "Dev Skill", "readonly source");
        fs::set_permissions(&source, fs::Permissions::from_mode(0o555)).unwrap();
        super::publish_staged_skill(&source, &target, true).unwrap();
        assert_eq!(
            fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o555
        );
        assert!(target.join("SKILL.md").is_file());
        super::remove_owned_package_tree(&target).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn readonly_app_copies_are_cleaned_on_drop_and_recovery() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let install_root = root.path().join("managed");
        let source = root.path().join("source");
        fs::create_dir(&source).unwrap();
        write_skill(&source, "Dev Skill", "readonly source");
        fs::set_permissions(&source, fs::Permissions::from_mode(0o555)).unwrap();

        let staged = super::stage_app_skill_folder(
            &source,
            &install_root,
            &Default::default(),
            8 * 1024,
            20,
            || false,
        )
        .unwrap();
        let staged_root = staged.source_dir().parent().unwrap().to_owned();
        assert_eq!(
            fs::metadata(staged.source_dir())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o555
        );

        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let target = install_root.join("missing-slot").join("skill");
            let error =
                super::publish_staged_skill(staged.source_dir(), &target, true).unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
            assert!(staged.source_dir().join("SKILL.md").is_file());
            assert_eq!(
                fs::metadata(staged.source_dir())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o555
            );
        }

        let abandoned = tempfile::Builder::new()
            .prefix(super::APP_SKILL_COPY_PREFIX)
            .rand_bytes(super::SKILL_COPY_SUFFIX_BYTES)
            .tempdir_in(install_root.join(".staging"))
            .unwrap()
            .keep();
        let copied = abandoned.join("skill");
        fs::create_dir(&copied).unwrap();
        fs::copy(source.join("SKILL.md"), copied.join("SKILL.md")).unwrap();
        fs::set_permissions(&copied, fs::Permissions::from_mode(0o555)).unwrap();

        super::recover_abandoned_skill_copies(&install_root).unwrap();
        assert!(copied.exists(), "a live shared lease fences recovery");

        drop(staged);
        assert!(!staged_root.exists());
        super::recover_abandoned_skill_copies(&install_root).unwrap();
        assert!(!abandoned.exists());
        assert_eq!(
            fs::metadata(&source).unwrap().permissions().mode() & 0o777,
            0o555
        );
        assert!(source.join("SKILL.md").is_file());
        fs::set_permissions(source, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn uninstall_keeps_another_skills_prepared_directory() {
        let root = temp_case("uninstall-keeps-other-staging");
        let install_root = root.join("managed");
        let lock_path = install_root.join("skills-lock.toml");
        let source = root.join("source");
        fs::create_dir_all(&source).unwrap();
        write_skill(&source, "Concurrent Skill", "prepared separately");
        let staged =
            super::stage_skill_folder(&source, &install_root, &Default::default(), true).unwrap();
        let skill_id = id("AAAAAAAAAAAAAAAAAAAAA");
        let install_path =
            super::canonical_skill_install_path(&install_root, &skill_id, "removed").unwrap();
        let request = UninstallSkillRequest {
            skill_id,
            owner: None,
            slug: "removed".into(),
            source_kind: "user".into(),
            install_path: install_path.clone(),
            remove_install_path: true,
            install_root,
            lock_path,
            now_unix: 2,
            policy: Default::default(),
        };

        fs::create_dir_all(&install_path).unwrap();
        let pending = super::uninstall_skill_admitted(request.clone(), &[], |_, _| {
            Err::<(), _>(anyhow::anyhow!("apps.install_busy"))
        });
        assert!(pending.is_err());
        assert!(install_path.is_dir());
        super::uninstall_skill_admitted(request.clone(), &[], |_, _| Ok(())).unwrap();
        assert!(!install_path.exists());
        assert!(staged.source_dir().join("SKILL.md").is_file());

        fs::create_dir_all(&install_path).unwrap();
        super::uninstall_skill(request).unwrap();
        assert!(!install_path.exists());
        assert!(staged.source_dir().join("SKILL.md").is_file());
        drop(staged);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn app_removal_reclaims_the_owned_slot_before_replacing_a_legacy_lock() {
        let root = temp_case("app-reclaim-legacy-lock");
        let install_root = root.join("managed");
        let lock_path = install_root.join("skills-lock.toml");
        let skill_id = id("AAAAAAAAAAAAAAAAAAAAA");
        let install_path =
            super::canonical_skill_install_path(&install_root, &skill_id, "owned").unwrap();
        let sibling = install_root.join("other-skill");
        fs::create_dir_all(&install_path).unwrap();
        fs::write(install_path.join("payload"), b"reclaimable bytes").unwrap();
        fs::create_dir_all(&sibling).unwrap();
        let legacy = "version=1
[[entries]]
owner='registry'
slug='owned'
source_kind='registry'
source_ref='old'
install_path='/old/owned'
trust_level='verified'
fingerprint='old-fp'
installed_at=1
";
        fs::write(&lock_path, legacy).unwrap();
        let candidates = [crate::SkillLockConversionCandidate {
            skill_id: skill_id.clone(),
            owner: Some("registry".into()),
            slug: "owned".into(),
            source_kind: "registry".into(),
            source_ref: "upload:owned".into(),
            install_path: install_path.to_string_lossy().into_owned(),
            version: None,
            trust_level: crate::SkillTrustLevel::Verified,
            fingerprint: "fp".into(),
        }];
        let request = UninstallSkillRequest {
            skill_id,
            owner: Some("registry".into()),
            slug: "owned".into(),
            source_kind: "registry".into(),
            install_path: install_path.clone(),
            remove_install_path: true,
            install_root,
            lock_path: lock_path.clone(),
            now_unix: 2,
            policy: Default::default(),
        };

        let first = super::uninstall_skill_reclaiming(
            request.clone(),
            &candidates,
            |path, _| -> anyhow::Result<()> {
                assert_eq!(path, lock_path.as_path());
                assert!(!install_path.exists());
                assert_eq!(fs::read_to_string(path)?, legacy);
                anyhow::bail!("apps.disk_capacity");
            },
        );
        assert_eq!(first.err().unwrap().to_string(), "apps.disk_capacity");
        let resumed =
            super::uninstall_skill_reclaiming(request, &candidates, |_, _| Ok(())).unwrap();
        assert!(resumed.removed_path.is_none());
        assert!(resumed.removed_lock_entry.is_some());
        assert!(read_skills_lock(&lock_path).unwrap().entries.is_empty());
        assert!(sibling.is_dir());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn installer_fails_atomically_when_file_exceeds_limit() {
        let root = temp_case("atomicity");
        let source = root.join("source");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        write_skill(source.as_path(), "Too Big", "desc");
        fs::write(source.join("huge.bin"), vec![0u8; 1024]).expect("write large file");

        let mut policy = SkillInstallerPolicy::default();
        policy.security.max_install_file_bytes = 64;

        let result = install_skill(InstallSkillRequest {
            skill_id: id("BBBBBBBBBBBBBBBBBBBBB"),
            source_kind: SkillSourceKind::Registry,
            source_ref: "github.com/example/big".to_owned(),
            source_path: source.clone(),
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            now_unix: 1_700_000_000,
            policy,
        });

        assert!(result.is_err());
        assert!(!lock_path.exists());
        let entries = |path: &Path| {
            fs::read_dir(path)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect::<Vec<_>>()
        };
        let staging = std::ffi::OsString::from(".staging");
        let lease = std::ffi::OsString::from(super::SKILL_COPY_LOCK);
        assert_eq!(entries(&install_root.join(&staging)), [lease]);
        assert_eq!(entries(&install_root), [staging]);

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn update_blocks_on_fingerprint_mismatch_by_default() {
        let root = temp_case("fingerprint");
        let source = root.join("source");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        write_skill(source.as_path(), "Skill", "v1");
        let skill_id = id("CCCCCCCCCCCCCCCCCCCCC");

        let install = install_skill(InstallSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::Registry,
            source_ref: "github.com/example/skill".to_owned(),
            source_path: source.clone(),
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            now_unix: 1_700_000_000,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("install");

        write_skill(source.as_path(), "Skill", "v2");
        let result = update_skill(UpdateSkillRequest {
            skill_id,
            source_kind: SkillSourceKind::Registry,
            source_ref: "github.com/example/skill".to_owned(),
            source_path: source.clone(),
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            previous: PreviousSkillInstallation {
                managed_install_path: Some(install.install_path.clone()),
                fingerprint: install.lock_entry.fingerprint.clone(),
            },
            expected_previous_fingerprint: Some("wrong-fingerprint".to_owned()),
            now_unix: 1_700_000_100,
            policy: SkillInstallerPolicy::default(),
        });
        assert!(result.is_err());
        assert!(install.install_path.exists());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn update_restores_missing_managed_package_without_lock_entry() {
        let root = temp_case("restore-missing");
        let source = root.join("source");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        let skill_id = id("JJJJJJJJJJJJJJJJJJJJJ");
        write_skill(source.as_path(), "Restorable", "same revision");
        let install = install_skill(InstallSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::User,
            source_ref: "source".to_owned(),
            source_path: source.clone(),
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            now_unix: 1,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("install package");
        fs::remove_dir_all(install.install_path.as_path()).expect("remove installed package");
        fs::remove_file(lock_path.as_path()).expect("remove lock entry with lock file");

        let restored = update_skill(UpdateSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::User,
            source_ref: "source".to_owned(),
            source_path: source,
            install_root,
            lock_path: lock_path.clone(),
            previous: PreviousSkillInstallation {
                managed_install_path: Some(install.install_path.clone()),
                fingerprint: install.lock_entry.fingerprint.clone(),
            },
            expected_previous_fingerprint: Some(install.lock_entry.fingerprint),
            now_unix: 2,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("restore missing package with same SkillId");

        assert_eq!(restored.definition.identity.skill_id, skill_id);
        assert!(restored.install_path.is_dir());
        let lock = read_skills_lock(lock_path.as_path()).expect("read recreated lock");
        assert!(find_lock_entry(&lock, &skill_id).is_some());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn update_and_uninstall_never_delete_external_import_source() {
        let root = temp_case("external-source");
        let external = root.join("external");
        let install_root = root.join("managed");
        let lock_path = install_root.join("skills-lock.toml");
        let skill_id = id("KKKKKKKKKKKKKKKKKKKKK");
        write_skill(external.as_path(), "External", "revision");

        let update = update_skill(UpdateSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::Registry,
            source_ref: "upload:new".to_owned(),
            source_path: external.clone(),
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            previous: PreviousSkillInstallation {
                managed_install_path: None,
                fingerprint: "pending".to_owned(),
            },
            expected_previous_fingerprint: Some("pending".to_owned()),
            now_unix: 2,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("update external import into managed storage");
        assert!(external.join("SKILL.md").is_file());
        assert!(update.install_path.is_dir());

        let pending_id = id("LLLLLLLLLLLLLLLLLLLLL");
        let uninstall = uninstall_skill(UninstallSkillRequest {
            skill_id: pending_id,
            owner: None,
            slug: "external".to_owned(),
            source_kind: "registry".to_owned(),
            install_path: external.clone(),
            remove_install_path: false,
            install_root,
            lock_path,
            now_unix: 3,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("uninstall pending external identity");
        assert!(uninstall.removed_path.is_none());
        assert!(external.join("SKILL.md").is_file());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn install_blocks_on_dependency_failures_by_default() {
        let root = temp_case("dependency");
        let source = root.join("source");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        fs::create_dir_all(source.as_path()).expect("create source skill dir");
        fs::write(
            source.join("SKILL.md"),
            r#"---
name: Skill
slug: skill
description: dependency check
dependencies:
  commands: ["definitely-missing-installer-phase4-bin"]
---
Body"#,
        )
        .expect("write skill");

        let result = install_skill(InstallSkillRequest {
            skill_id: id("DDDDDDDDDDDDDDDDDDDDD"),
            source_kind: SkillSourceKind::Registry,
            source_ref: "github.com/example/skill".to_owned(),
            source_path: source.clone(),
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            now_unix: 1_700_000_000,
            policy: SkillInstallerPolicy::default(),
        });

        assert!(result.is_err());
        assert!(
            !install_root
                .join("DDDDDDDDDDDDDDDDDDDDD")
                .join("skill")
                .exists()
        );
        assert!(!lock_path.exists());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn duplicate_labels_have_isolated_id_paths_and_exact_uninstall() {
        let root = temp_case("duplicates");
        let source = root.join("source");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        write_skill(source.as_path(), "Duplicate", "same package");
        let first_id = id("EEEEEEEEEEEEEEEEEEEEE");
        let second_id = id("FFFFFFFFFFFFFFFFFFFFF");

        let first = install_skill(InstallSkillRequest {
            skill_id: first_id.clone(),
            source_kind: SkillSourceKind::User,
            source_ref: "first".to_owned(),
            source_path: source.clone(),
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            now_unix: 1,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("first install");
        let second = install_skill(InstallSkillRequest {
            skill_id: second_id.clone(),
            source_kind: SkillSourceKind::User,
            source_ref: "second".to_owned(),
            source_path: source.clone(),
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            now_unix: 2,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("second install");

        assert_ne!(first.install_path, second.install_path);
        assert!(first.install_path.exists());
        assert!(second.install_path.exists());
        uninstall_skill(UninstallSkillRequest {
            skill_id: first_id,
            owner: first.definition.identity.owner.clone(),
            slug: first.definition.identity.slug.clone(),
            source_kind: "user".to_owned(),
            install_path: first.install_path.clone(),
            remove_install_path: true,
            install_root: install_root.clone(),
            lock_path,
            now_unix: 3,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("exact uninstall");
        assert!(!first.install_path.exists());
        assert!(second.install_path.exists());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn update_preserves_id_changes_leaf_and_preserves_package_bytes() {
        let root = temp_case("slug-change");
        let source = root.join("source");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        let skill_id = id("GGGGGGGGGGGGGGGGGGGGG");
        write_skill(source.as_path(), "Old Name", "v1");
        let original_asset = [0_u8, 1, 2, 3, 254, 255];
        fs::create_dir_all(source.join("assets")).unwrap();
        fs::write(source.join("assets/payload.bin"), original_asset).unwrap();

        let install = install_skill(InstallSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::Registry,
            source_ref: "source".to_owned(),
            source_path: source.clone(),
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            now_unix: 1,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("install old leaf");
        write_skill(source.as_path(), "New Name", "v2");

        let update = update_skill(UpdateSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::Registry,
            source_ref: "source".to_owned(),
            source_path: source.clone(),
            install_root: install_root.clone(),
            lock_path,
            previous: PreviousSkillInstallation {
                managed_install_path: Some(install.install_path.clone()),
                fingerprint: install.lock_entry.fingerprint.clone(),
            },
            expected_previous_fingerprint: Some(install.lock_entry.fingerprint),
            now_unix: 2,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("update renamed leaf");

        assert_eq!(update.definition.identity.skill_id, skill_id);
        assert!(
            update
                .install_path
                .ends_with("GGGGGGGGGGGGGGGGGGGGG/new-name")
        );
        assert!(!install.install_path.exists());
        assert_eq!(
            fs::read(update.install_path.join("assets/payload.bin")).unwrap(),
            original_asset
        );

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn prepared_update_can_rollback_package_and_lock_after_database_failure() {
        let root = temp_case("prepared-db-rollback");
        let source = root.join("source");
        let materialized = root.join("materialized");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        let skill_id = id("HHHHHHHHHHHHHHHHHHHHH");
        write_skill(source.as_path(), "Old Name", "v1");
        let install = install_skill(InstallSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::Registry,
            source_ref: "source-v1".to_owned(),
            source_path: source,
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            now_unix: 1,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("install old package");

        write_skill(materialized.as_path(), "New Name", "v2");
        let prepared = prepare_materialized_skill(PrepareMaterializedSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::Registry,
            source_ref: "source-v2".to_owned(),
            materialized_source_path: materialized,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("prepare update");
        let update = commit_prepared_skill(CommitPreparedSkillRequest {
            operation: InstallOperation::Update,
            prepared,
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
            previous: Some(PreviousSkillInstallation {
                managed_install_path: Some(install.install_path.clone()),
                fingerprint: install.lock_entry.fingerprint.clone(),
            }),
            expected_previous_fingerprint: Some(install.lock_entry.fingerprint.clone()),
            now_unix: 2,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("publish prepared update");
        assert!(!install.install_path.exists());
        assert!(update.install_path.exists());

        rollback_prepared_skill_commit(&update, lock_path.as_path())
            .expect("roll back prepared update");
        assert!(install.install_path.exists());
        assert!(!update.install_path.exists());
        let lock = read_skills_lock(lock_path.as_path()).expect("read restored lock");
        let restored = find_lock_entry(&lock, &skill_id).expect("restored lock entry");
        assert_eq!(restored.install_path, install.lock_entry.install_path);
        assert_eq!(restored.fingerprint, install.lock_entry.fingerprint);

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn prepared_install_can_rollback_package_and_lock_after_database_failure() {
        let root = temp_case("prepared-install-db-rollback");
        let materialized = root.join("materialized");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        let skill_id = id("IIIIIIIIIIIIIIIIIIIII");
        write_skill(materialized.as_path(), "New Skill", "v1");
        let prepared = prepare_materialized_skill(PrepareMaterializedSkillRequest {
            skill_id: skill_id.clone(),
            source_kind: SkillSourceKind::User,
            source_ref: "upload:test".to_owned(),
            materialized_source_path: materialized,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("prepare install");
        let install = commit_prepared_skill(CommitPreparedSkillRequest {
            operation: InstallOperation::Install,
            prepared,
            install_root,
            lock_path: lock_path.clone(),
            previous: None,
            expected_previous_fingerprint: None,
            now_unix: 1,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("publish prepared install");
        assert!(install.install_path.exists());

        rollback_prepared_skill_commit(&install, lock_path.as_path())
            .expect("roll back prepared install");
        assert!(!install.install_path.exists());
        let lock = read_skills_lock(lock_path.as_path()).expect("read rolled-back lock");
        assert!(find_lock_entry(&lock, &skill_id).is_none());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn reversible_batch_removal_stages_in_order_and_restores_paths_and_lock() {
        let root = temp_case("reversible-removal-rollback");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        let first = install_for_removal(
            root.as_path(),
            install_root.as_path(),
            lock_path.as_path(),
            "AAAAAAAAAAAAAAAAAAAAA",
            "First Skill",
        );
        let second = install_for_removal(
            root.as_path(),
            install_root.as_path(),
            lock_path.as_path(),
            "BBBBBBBBBBBBBBBBBBBBB",
            "Second Skill",
        );

        let batch = stage_reversible_skill_removals(StageReversibleSkillRemovalsRequest {
            targets: vec![
                ReversibleSkillRemovalTarget {
                    skill_id: second.definition.identity.skill_id.clone(),
                    slug: second.definition.identity.slug.clone(),
                    managed_install_path: Some(second.install_path.clone()),
                },
                ReversibleSkillRemovalTarget {
                    skill_id: first.definition.identity.skill_id.clone(),
                    slug: first.definition.identity.slug.clone(),
                    managed_install_path: Some(first.install_path.clone()),
                },
            ],
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
        })
        .expect("stage removals");

        assert_eq!(batch.removals[0].skill_id.as_str(), "AAAAAAAAAAAAAAAAAAAAA");
        assert_eq!(batch.removals[1].skill_id.as_str(), "BBBBBBBBBBBBBBBBBBBBB");
        assert!(!first.install_path.exists());
        assert!(!second.install_path.exists());
        let staged_lock = read_skills_lock(lock_path.as_path()).expect("read staged lock");
        assert!(find_lock_entry(&staged_lock, &first.definition.identity.skill_id).is_none());
        assert!(find_lock_entry(&staged_lock, &second.definition.identity.skill_id).is_none());

        rollback_reversible_skill_removals(&batch).expect("roll back removals");

        assert!(first.install_path.exists());
        assert!(second.install_path.exists());
        let restored_lock = read_skills_lock(lock_path.as_path()).expect("read restored lock");
        assert!(find_lock_entry(&restored_lock, &first.definition.identity.skill_id).is_some());
        assert!(find_lock_entry(&restored_lock, &second.definition.identity.skill_id).is_some());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn reversible_batch_removal_finalize_deletes_only_staged_paths() {
        let root = temp_case("reversible-removal-finalize");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        let installed = install_for_removal(
            root.as_path(),
            install_root.as_path(),
            lock_path.as_path(),
            "CCCCCCCCCCCCCCCCCCCCC",
            "Removed Skill",
        );
        let unrelated = install_root.join("unrelated.txt");
        fs::write(unrelated.as_path(), b"keep").expect("write unrelated file");
        let batch = stage_reversible_skill_removals(StageReversibleSkillRemovalsRequest {
            targets: vec![ReversibleSkillRemovalTarget {
                skill_id: installed.definition.identity.skill_id.clone(),
                slug: installed.definition.identity.slug.clone(),
                managed_install_path: Some(installed.install_path.clone()),
            }],
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
        })
        .expect("stage removal");

        finalize_reversible_skill_removals(&batch).expect("finalize removal");

        assert!(!installed.install_path.exists());
        assert!(unrelated.exists());
        assert!(batch.removals.iter().all(|removal| {
            removal
                .staged_path
                .as_ref()
                .is_none_or(|path| !path.exists())
        }));
        assert!(
            find_lock_entry(
                &read_skills_lock(lock_path.as_path()).expect("read final lock"),
                &installed.definition.identity.skill_id,
            )
            .is_none()
        );

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn reversible_batch_removal_missing_optional_path_preserves_uninstall_semantics() {
        let root = temp_case("reversible-removal-missing");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        let installed = install_for_removal(
            root.as_path(),
            install_root.as_path(),
            lock_path.as_path(),
            "DDDDDDDDDDDDDDDDDDDDD",
            "Missing Skill",
        );
        fs::remove_dir_all(installed.install_path.as_path()).expect("remove managed path first");

        let batch = stage_reversible_skill_removals(StageReversibleSkillRemovalsRequest {
            targets: vec![ReversibleSkillRemovalTarget {
                skill_id: installed.definition.identity.skill_id.clone(),
                slug: installed.definition.identity.slug.clone(),
                managed_install_path: Some(installed.install_path.clone()),
            }],
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
        })
        .expect("stage missing path");

        assert!(!batch.removals[0].was_present_on_disk);
        assert!(batch.removals[0].staged_path.is_none());
        rollback_reversible_skill_removals(&batch).expect("restore lock for missing path");
        assert!(
            find_lock_entry(
                &read_skills_lock(lock_path.as_path()).expect("read restored lock"),
                &installed.definition.identity.skill_id,
            )
            .is_some()
        );

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn reversible_batch_removal_rejects_outside_noncanonical_and_overlapping_paths_before_moves() {
        let root = temp_case("reversible-removal-containment");
        let install_root = root.join("install");
        fs::create_dir_all(install_root.as_path()).expect("create install root");
        let outside = root.join("outside");
        fs::create_dir_all(outside.as_path()).expect("create outside path");
        let error = stage_reversible_skill_removals(StageReversibleSkillRemovalsRequest {
            targets: vec![ReversibleSkillRemovalTarget {
                skill_id: id("EEEEEEEEEEEEEEEEEEEEE"),
                slug: "outside".to_owned(),
                managed_install_path: Some(outside.clone()),
            }],
            install_root: install_root.clone(),
            lock_path: install_root.join("skills-lock.toml"),
        })
        .expect_err("outside path should fail")
        .to_string();
        assert!(error.contains("containment"));
        assert!(outside.exists());

        let wrong_canonical_path = install_root
            .join("EEEEEEEEEEEEEEEEEEEEE")
            .join("wrong-slug");
        fs::create_dir_all(wrong_canonical_path.as_path())
            .expect("create noncanonical managed path");
        let error = stage_reversible_skill_removals(StageReversibleSkillRemovalsRequest {
            targets: vec![ReversibleSkillRemovalTarget {
                skill_id: id("EEEEEEEEEEEEEEEEEEEEE"),
                slug: "expected-slug".to_owned(),
                managed_install_path: Some(wrong_canonical_path.clone()),
            }],
            install_root: install_root.clone(),
            lock_path: install_root.join("skills-lock.toml"),
        })
        .expect_err("noncanonical managed path should fail")
        .to_string();
        assert!(error.contains("is not the canonical path"));
        assert!(wrong_canonical_path.exists());

        let parent = install_root.join("parent");
        let child = parent.join("child");
        fs::create_dir_all(child.as_path()).expect("create overlapping paths");
        let error = stage_reversible_skill_removals(StageReversibleSkillRemovalsRequest {
            targets: vec![
                ReversibleSkillRemovalTarget {
                    skill_id: id("FFFFFFFFFFFFFFFFFFFFF"),
                    slug: "parent".to_owned(),
                    managed_install_path: Some(parent.clone()),
                },
                ReversibleSkillRemovalTarget {
                    skill_id: id("GGGGGGGGGGGGGGGGGGGGG"),
                    slug: "child".to_owned(),
                    managed_install_path: Some(child),
                },
            ],
            install_root,
            lock_path: root.join("lock.toml"),
        })
        .expect_err("overlapping paths should fail")
        .to_string();
        assert!(error.contains("non-overlapping"));
        assert!(parent.exists());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn reversible_batch_removal_move_and_lock_faults_restore_prior_state() {
        for (case_name, failpoints) in [
            ("move", vec![("stage_move", 1)]),
            ("lock", vec![("lock_write", 0)]),
        ] {
            let root = temp_case(case_name);
            let install_root = root.join("install");
            let lock_path = install_root.join("skills-lock.toml");
            let first = install_for_removal(
                root.as_path(),
                install_root.as_path(),
                lock_path.as_path(),
                "HHHHHHHHHHHHHHHHHHHHH",
                "First Fault Skill",
            );
            let second = install_for_removal(
                root.as_path(),
                install_root.as_path(),
                lock_path.as_path(),
                "IIIIIIIIIIIIIIIIIIIII",
                "Second Fault Skill",
            );
            let _guard = removal_failpoints(failpoints);

            let error = stage_reversible_skill_removals(StageReversibleSkillRemovalsRequest {
                targets: vec![
                    ReversibleSkillRemovalTarget {
                        skill_id: first.definition.identity.skill_id.clone(),
                        slug: first.definition.identity.slug.clone(),
                        managed_install_path: Some(first.install_path.clone()),
                    },
                    ReversibleSkillRemovalTarget {
                        skill_id: second.definition.identity.skill_id.clone(),
                        slug: second.definition.identity.slug.clone(),
                        managed_install_path: Some(second.install_path.clone()),
                    },
                ],
                install_root: install_root.clone(),
                lock_path: lock_path.clone(),
            })
            .expect_err("injected stage failure should fail")
            .to_string();

            assert!(error.contains("injected reversible removal failure"));
            assert!(first.install_path.exists());
            assert!(second.install_path.exists());
            let lock = read_skills_lock(lock_path.as_path()).expect("read unchanged lock");
            assert!(find_lock_entry(&lock, &first.definition.identity.skill_id).is_some());
            assert!(find_lock_entry(&lock, &second.definition.identity.skill_id).is_some());

            let _ = fs::remove_dir_all(root);
        }
    }

    #[test]
    fn reversible_batch_removal_surfaces_rollback_finalize_and_compound_failures() {
        let root = temp_case("reversible-removal-fallible-cleanup");
        let install_root = root.join("install");
        let lock_path = install_root.join("skills-lock.toml");
        let installed = install_for_removal(
            root.as_path(),
            install_root.as_path(),
            lock_path.as_path(),
            "JJJJJJJJJJJJJJJJJJJJJ",
            "Fallible Skill",
        );
        let batch = stage_reversible_skill_removals(StageReversibleSkillRemovalsRequest {
            targets: vec![ReversibleSkillRemovalTarget {
                skill_id: installed.definition.identity.skill_id.clone(),
                slug: installed.definition.identity.slug.clone(),
                managed_install_path: Some(installed.install_path.clone()),
            }],
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
        })
        .expect("stage removal");
        {
            let _guard = removal_failpoints(vec![("rollback_move", 0)]);
            let error = rollback_reversible_skill_removals(&batch)
                .expect_err("rollback fault should surface")
                .to_string();
            assert!(error.contains("rollback_move"));
        }
        rollback_reversible_skill_removals(&batch).expect("retry rollback");
        assert!(installed.install_path.exists());

        let finalize_batch = stage_reversible_skill_removals(StageReversibleSkillRemovalsRequest {
            targets: vec![ReversibleSkillRemovalTarget {
                skill_id: installed.definition.identity.skill_id.clone(),
                slug: installed.definition.identity.slug.clone(),
                managed_install_path: Some(installed.install_path.clone()),
            }],
            install_root: install_root.clone(),
            lock_path: lock_path.clone(),
        })
        .expect("stage finalize removal");
        {
            let _guard = removal_failpoints(vec![("finalize_remove", 0)]);
            let error = finalize_reversible_skill_removals(&finalize_batch)
                .expect_err("finalize fault should surface")
                .to_string();
            assert!(error.contains("finalize_remove"));
        }
        finalize_reversible_skill_removals(&finalize_batch).expect("retry finalize");

        let _ = fs::remove_dir_all(root);

        let compound_root = temp_case("reversible-removal-compound");
        let compound_install = compound_root.join("install");
        let compound_lock = compound_install.join("skills-lock.toml");
        let first = install_for_removal(
            compound_root.as_path(),
            compound_install.as_path(),
            compound_lock.as_path(),
            "KKKKKKKKKKKKKKKKKKKKK",
            "Compound First",
        );
        let second = install_for_removal(
            compound_root.as_path(),
            compound_install.as_path(),
            compound_lock.as_path(),
            "LLLLLLLLLLLLLLLLLLLLL",
            "Compound Second",
        );
        let _guard = removal_failpoints(vec![("stage_move", 1), ("rollback_move", 0)]);
        let error = stage_reversible_skill_removals(StageReversibleSkillRemovalsRequest {
            targets: vec![
                ReversibleSkillRemovalTarget {
                    skill_id: first.definition.identity.skill_id.clone(),
                    slug: first.definition.identity.slug.clone(),
                    managed_install_path: Some(first.install_path.clone()),
                },
                ReversibleSkillRemovalTarget {
                    skill_id: second.definition.identity.skill_id.clone(),
                    slug: second.definition.identity.slug.clone(),
                    managed_install_path: Some(second.install_path.clone()),
                },
            ],
            install_root: compound_install,
            lock_path: compound_lock,
        })
        .expect_err("stage and rollback failures should be combined")
        .to_string();
        assert!(error.contains("stage_move"));
        assert!(error.contains("rollback also failed"));
        assert!(error.contains("rollback_move"));
        assert!(!first.install_path.exists());
        assert!(second.install_path.exists());
        let _ = fs::remove_dir_all(compound_root);
    }

    fn install_for_removal(
        case_root: &std::path::Path,
        install_root: &std::path::Path,
        lock_path: &std::path::Path,
        skill_id: &str,
        name: &str,
    ) -> super::InstallSkillResult {
        let source = case_root.join(format!("source-{skill_id}"));
        write_skill(source.as_path(), name, "removal test");
        install_skill(InstallSkillRequest {
            skill_id: id(skill_id),
            source_kind: SkillSourceKind::User,
            source_ref: format!("upload:{skill_id}"),
            source_path: source,
            install_root: install_root.to_path_buf(),
            lock_path: lock_path.to_path_buf(),
            now_unix: 1,
            policy: SkillInstallerPolicy::default(),
        })
        .expect("install removal fixture")
    }
}

#[cfg(test)]
mod bounded_watcher_preparation_tests {
    use super::*;

    #[test]
    fn an_input_growing_after_scan_and_first_read_never_becomes_publishable_facts() {
        for sidecar in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("package");
            fs::create_dir(&path).unwrap();
            let skill = path.join("SKILL.md");
            fs::write(
                &skill,
                if sidecar {
                    "---\nname: Test\n---\nBody".to_owned()
                } else {
                    format!("---\nname: Test\n---\n{}", "x".repeat(300 * 1024))
                },
            )
            .unwrap();
            if sidecar {
                fs::write(
                    path.join("_meta.json"),
                    format!("{{\"displayName\":\"{}\"}}", "x".repeat(300 * 1024)),
                )
                .unwrap();
            }
            let mut policy = SkillInstallerPolicy::default();
            policy.security.max_install_file_bytes = 400 * 1024;
            let mut preparation =
                MaterializedSkillPreparation::new_for_watcher(PrepareMaterializedSkillRequest {
                    skill_id: SkillId::new("R".repeat(21)).unwrap(),
                    source_kind: SkillSourceKind::User,
                    source_ref: "test-growth".into(),
                    materialized_source_path: path.clone(),
                    policy,
                });
            while preparation.scan.is_some() {
                assert!(preparation.step_facts(64).unwrap().is_none());
            }
            assert!(
                preparation.step_facts(64).unwrap().is_none(),
                "read must yield before parsing a large input"
            );
            fs::write(
                if sidecar {
                    path.join("_meta.json")
                } else {
                    skill
                },
                vec![b'x'; 800 * 1024],
            )
            .unwrap();
            assert!(
                preparation.step_facts(64).is_err(),
                "oversized input cannot produce metadata for publication"
            );
        }
    }
}
