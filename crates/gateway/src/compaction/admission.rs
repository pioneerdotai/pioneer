//! Admission/resume uses bounded metadata and source reads; model projection
//! runs only after each database read has released its capacity.
use super::*;
use pioneer_agent::compaction::history::NativeHistoryLayout;
use pioneer_compaction::frozen::{FrozenHistoryRef, FrozenReplayEdge};
use pioneer_compaction::{
    CompactionPlan, CompactionSettings, ModelBudget, ModelSelection, SourceRef,
    coverage_domain_for, effective_selection,
};
use pioneer_crud::compaction::{ManifestEntry, SOURCE_PAGE_BYTES};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

#[cfg(test)]
pub(super) use super::model_history::history_manifest;

/// Limit only aliases that would be published by this checkpoint. Frozen
/// histories can combine independently accepted branches with many more exact
/// aliases; retained and reference-only sources do not enter checkpoint edges.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn fit_checkpoint_replay_aliases(
    store: &CrudStore,
    workspace: &str,
    execution_thread: &str,
    execution_turn: &str,
    descriptor: Option<&FrozenHistoryRef>,
    layout: &NativeHistoryLayout,
    plan: &mut CompactionPlan,
    budget: &ModelBudget,
    reserve: u64,
    fixed_input: u64,
    summary_goal: u64,
    recovery: bool,
    required_checkpoint: Option<&str>,
) -> Result<()> {
    let Some(descriptor) = descriptor else {
        return Ok(());
    };
    // The child plans its own checkpoint, but the accepted references can
    // still live in its parent's immutable TaskRun manifest.
    let owner_thread = store
        .compaction_replay_projection_owner(workspace, execution_thread, execution_turn, descriptor)
        .await?
        .ok_or_else(|| anyhow::anyhow!("compaction source projection owner changed"))?;
    let mut edges_by_source =
        std::collections::BTreeMap::<SourceRef, BTreeSet<FrozenReplayEdge>>::new();
    let mut ordinal = 0_u64;
    while ordinal < descriptor.messages {
        let page = store
            .compaction_frozen_history_page(
                workspace,
                &owner_thread,
                &descriptor.manifest_id,
                ordinal,
            )
            .await?;
        ensure!(
            !page.is_empty(),
            "compaction source projection lost a reference page"
        );
        for reference in page {
            reference.validate()?;
            for source in &reference.sources {
                if layout.source_threads.get(source).map(String::as_str)
                    != Some(reference.source_thread.as_str())
                {
                    continue;
                }
                edges_by_source
                    .entry(source.clone())
                    .or_default()
                    .extend(reference.publication_edges_for(source));
            }
            ordinal = ordinal
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("frozen ordinal overflow"))?;
            ensure!(
                ordinal <= descriptor.messages,
                "compaction source projection count mismatch"
            );
        }
    }
    let selected_edges = |compact: &[usize]| {
        compact
            .iter()
            .flat_map(|index| &layout.units[*index].sources)
            .filter_map(|source| edges_by_source.get(source))
            .flat_map(BTreeSet::iter)
            .collect::<BTreeSet<_>>()
            .len()
    };
    while selected_edges(&plan.compact) > pioneer_compaction::REPLAY_ALIAS_LIMIT {
        let mut choice = None;
        for index in plan.compact.iter().copied() {
            let unit = &layout.units[index];
            if unit.sources.iter().any(|source| {
                source.scope.starts_with("checkpoint:")
                    && required_checkpoint == Some(source.id.as_str())
            }) {
                continue;
            }
            let remaining = plan
                .compact
                .iter()
                .copied()
                .filter(|other| *other != index)
                .collect::<Vec<_>>();
            let remaining_aliases = selected_edges(&remaining);
            if remaining_aliases >= selected_edges(&plan.compact) || remaining.is_empty() {
                continue;
            }
            let retained_tokens = plan.retain.iter().chain(std::iter::once(&index)).fold(
                fixed_input.saturating_add(summary_goal),
                |total, retained| total.saturating_add(layout.units[*retained].tokens),
            );
            if budget.fits(retained_tokens, reserve, recovery) {
                let candidate = (remaining_aliases, unit.tokens, index);
                if choice.is_none_or(|best| candidate < best) {
                    choice = Some(candidate);
                }
            }
        }
        let (_, _, index) = choice.ok_or_else(|| {
            anyhow::anyhow!("no fitting whole-round plan within checkpoint replay alias limit")
        })?;
        plan.compact.retain(|selected| *selected != index);
        plan.retain.push(index);
        plan.retain.sort_unstable();
    }
    plan.coverage_domain = coverage_domain_for(&layout.units, &plan.compact);
    plan.coverage = plan
        .compact
        .iter()
        .flat_map(|index| layout.units[*index].sources.clone())
        .collect();
    Ok(())
}

#[derive(Clone)]
pub(crate) struct PreparedOperation {
    pub owner: String,
    pub execution_turn: String,
    /// Set by foreground turn preparation, never by completed-history polling.
    pub user_initiated: bool,
    pub source_projection: Option<pioneer_compaction::frozen::FrozenHistoryRef>,
    pub expected_checkpoint: Option<String>,
    /// Published checkpoint selected as the atomic previous-summary input.
    /// Historical leaf edits do not make this basis stale.
    pub summary_basis: Option<String>,
    pub operation_deadline_ms: Option<u64>,
    pub projection_version: u64,
    pub source_epochs: std::collections::BTreeMap<String, u64>,
    pub plan: CompactionPlan,
    pub manifest: Vec<ManifestEntry>,
    /// Includes the main model, instructions/tools/media/output budget and access
    /// scope. A changed target may retry a previously ineffective source plan.
    pub target_identity: String,
    pub target_tokens: u64,
}

/// The caller owns this future, including cancellation during admission. A crash
/// leaves an incomplete manifest resumable, never eligible for provider calls.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(crate) async fn admit_operation(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    settings: &CompactionSettings,
    current: &ModelSelection,
    cli_override: Option<&ModelSelection>,
    summarizer: &dyn Summarizer,
    prepared: PreparedOperation,
    now_ms: u64,
) -> Result<OperationSnapshot> {
    admit_operation_for_check(
        store,
        workspace,
        thread,
        settings,
        current,
        cli_override,
        summarizer,
        prepared,
        now_ms,
        None,
        &mut model_history::PreparedHistory::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn admit_operation_for_check(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    settings: &CompactionSettings,
    current: &ModelSelection,
    cli_override: Option<&ModelSelection>,
    summarizer: &dyn Summarizer,
    mut prepared: PreparedOperation,
    now_ms: u64,
    root_check_revision: Option<i64>,
    history: &mut model_history::PreparedHistory,
) -> Result<OperationSnapshot> {
    let causal_parent = pioneer_provider::usage::current_causal_parent();
    let preparation_prefix = format!("item:{}:", prepared.execution_turn);
    let preparation = causal_parent
        .as_deref()
        .filter(|_| prepared.user_initiated)
        .and_then(|parent| parent.strip_prefix(&preparation_prefix));
    // A changed identity must fail visibly instead of creating a fresh operation
    // over history that already has saved progress. This lookup is bounded to one
    // stopped operation and is never used to transplant its plan or cursor.
    let stopped_progress = store
        .compaction_invalid_completion_progress(workspace, thread, &prepared.owner)
        .await?;
    // Filter the canonical manifest before fingerprinting, budgeting or
    // publishing an operation. Older cached classifications can still name a
    // source whose current typed model projection is empty.
    use pioneer_compaction::runner::{InputRendering, InputRenderings};
    let mut input_renderings = InputRenderings::new();
    let mut manifest = Vec::with_capacity(prepared.manifest.len());
    for mut entry in prepared.manifest {
        if entry.source.scope.starts_with("event:") || entry.source.scope.starts_with("item:") {
            let payload = store
                .compaction_reference_payload(workspace, &entry.thread_id, &entry.source)
                .await?
                .ok_or_else(|| {
                    anyhow::anyhow!(if stopped_progress.is_some() {
                        "compaction resume sources changed"
                    } else {
                        "compaction source unavailable during admission"
                    })
                })?;
            let event = model_history::observation_event(
                workspace,
                &entry.thread_id,
                &entry.source,
                &payload,
            )?;
            if pioneer_crud::canonical_event_model_projection(&event).is_omitted() {
                continue;
            }
            if history.suppress_copy(&entry.source, &event)? {
                input_renderings.insert(manifest.len() as u64, InputRendering::SuppressCopyMedia);
            }
            history.page.verify(&entry, event, payload.len())?;
        }
        entry.ordinal = manifest.len() as u64;
        manifest.push(entry);
    }
    // A cumulative cut re-numbers entries. Only suppress a represented
    // input if the same unit still contains its authenticated projection.
    if history.has_projections() {
        let mut checked = BTreeSet::new();
        let mut projections = BTreeSet::new();
        for entry in &manifest {
            if entry.source.scope.starts_with("context:") {
                projections.insert((
                    entry.thread_id.as_str(),
                    entry.unit,
                    entry.reference_only,
                    &entry.source,
                ));
            }
        }
        for entry in &manifest {
            if let Some(context) = history.represented(&entry.source) {
                ensure!(
                    projections.contains(&(
                        entry.thread_id.as_str(),
                        entry.unit,
                        entry.reference_only,
                        context
                    )),
                    "prepared input lost its projection"
                );
                if checked.insert(context) {
                    let turn = entry
                        .source
                        .scope
                        .strip_prefix("input:")
                        .expect("input source");
                    let saved = model_history::saved_input_projection(
                        store,
                        workspace,
                        &entry.thread_id,
                        turn,
                    )
                    .await?;
                    ensure!(saved.as_ref() == Some(context), "input projection changed");
                }
                input_renderings.insert(entry.ordinal, InputRendering::CoveredByProjection);
            }
        }
    }
    prepared.manifest = manifest;
    let selection = effective_selection(current, settings.selection.as_ref(), cli_override);
    let budget = summarizer.model_budget();
    // Fresh captures of the same accepted history have different storage IDs.
    // Retry identity is its immutable content and import proof, never that ID
    // or a newly computed wall-clock deadline.
    let projection_identity = if let Some(projection) = &prepared.source_projection {
        let owner = store
            .compaction_frozen_history_owner(workspace, projection)
            .await
            .map_err(|error| {
                if stopped_progress.is_some() && error.downcast_ref::<sea_orm::DbErr>().is_none() {
                    error.context("compaction resume snapshot is unavailable")
                } else {
                    error
                }
            })?
            .ok_or_else(|| anyhow::anyhow!("source projection is unavailable"))?;
        let imports = store
            .compaction_frozen_import_state(workspace, &owner, &projection.manifest_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("source projection import proof is unavailable"))?;
        Some((
            owner,
            projection.format,
            projection.identity_sha256.clone(),
            projection.messages,
            imports,
        ))
    } else {
        None
    };
    let mut identity = Sha256::new();
    identity.update(serde_json::to_vec(&(
        &prepared.owner,
        &prepared.expected_checkpoint,
        &prepared.summary_basis,
        prepared.projection_version,
        &prepared.source_epochs,
        &projection_identity,
        &prepared.plan.fingerprint,
        &prepared.target_identity,
        pioneer_protocol::HISTORICAL_COMMAND_LLM_PROJECTION_VERSION,
        selection,
        &budget,
        prepared.target_tokens,
    ))?);
    let mut seen = BTreeSet::new();
    let mut selected = 0_u64;
    for (ordinal, entry) in prepared.manifest.iter().enumerate() {
        ensure!(entry.ordinal == ordinal as u64, "non-contiguous manifest");
        ensure!(
            seen.insert(entry.source.clone()),
            "duplicate manifest source"
        );
        selected += u64::from(!entry.reference_only);
        identity.update(serde_json::to_vec(&(
            entry.ordinal,
            entry.unit,
            entry.reference_only,
            &entry.thread_id,
            &entry.source,
        ))?);
    }
    ensure!(selected > 0, "no selected compaction material");
    let mut fingerprint = hex::encode(identity.finalize());
    let mut existing = store
        .compaction_operation_for_plan(workspace, thread, &prepared.owner, &fingerprint)
        .await?;
    if prepared.user_initiated
        && existing
            .as_ref()
            .is_some_and(|record| record.stopped_for_no_progress())
    {
        // Keep the retired operation and its evidence immutable. The canonical
        // Blocked receipt distinguishes successive explicit resumes of this Turn.
        let blocked_sequence = store
            .compaction_latest_blocked_sequence(&prepared.execution_turn)
            .await?;
        fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&(
            &fingerprint,
            &prepared.execution_turn,
            blocked_sequence,
        ))?));
        existing = store
            .compaction_operation_for_plan(workspace, thread, &prepared.owner, &fingerprint)
            .await?;
    }
    // A competing or orphaned execution owns its runner generation and
    // deadline even when its plan is byte-identical. Share proven provider
    // results, never bind a new Turn to that runner. Keep this identity
    // stable across restart and preserve explicit blocked/resume handling.
    if existing.as_ref().is_some_and(|row| {
        matches!(row.status.as_str(), "running" | "cancelled")
            && !row.stopped_for_no_progress()
            && row
                .execution_turn
                .as_deref()
                .is_some_and(|turn| turn != prepared.execution_turn.as_str())
    }) {
        fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&(
            "concurrent-execution-v1",
            &fingerprint,
            &prepared.execution_turn,
        ))?));
        existing = store
            .compaction_operation_for_plan(workspace, thread, &prepared.owner, &fingerprint)
            .await?;
    }
    if root_check_revision.is_some() {
        // A crash during manifest registration can leave an expired admission
        // without any runner to resume. Never fork a plan that made a call.
        // Derive the replacement from its predecessor so a restart rediscovers
        // the same operation. Bound the chain independently of the queue.
        for _ in 0..3 {
            let Some(old) = &existing else { break };
            if old.status != "failed"
                || old.outcome.as_deref() != Some("deadline")
                || old.execution_turn.as_deref() != Some(prepared.execution_turn.as_str())
                || old.attempts != 0
                || old.next_portion != 0
                || store.compaction_runner_state(&old.id).await?.is_some()
            {
                break;
            }
            fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&(
                "incomplete-history-admission-v1",
                &fingerprint,
                &old.id,
            ))?));
            existing = store
                .compaction_operation_for_plan(workspace, thread, &prepared.owner, &fingerprint)
                .await?;
        }
    }
    let mut record = if let Some(record) = existing {
        record
    } else {
        if let Some(saved) = &stopped_progress {
            store
                .compaction_bound_source_projection(&saved.id)
                .await
                .map_err(|error| error.context("compaction resume snapshot is unavailable"))?;
            ensure!(
                store.compaction_manifest_sources_current(&saved.id).await?,
                "compaction resume sources changed"
            );
            anyhow::bail!("compaction resume plan changed");
        }
        let mut admission = settings.admit(current, cli_override, now_ms)?;
        if let Some(deadline) = prepared.operation_deadline_ms {
            admission.deadline_ms = admission.deadline_ms.min(deadline);
        }
        ensure!(
            admission.deadline_ms > now_ms,
            "context recovery deadline exceeded before admission"
        );
        // Frozen admission stores a descriptor and binds its manifest below.
        // Raw admission retains its original assertions: an empty plan without
        // a binding denotes lost evidence to checkpoint proof validation.
        let mut plan = prepared.plan;
        if prepared.source_projection.is_some() {
            plan.compact.clear();
            plan.retain.clear();
            plan.coverage.clear();
        }
        plan.fingerprint = fingerprint;
        let snapshot = OperationSnapshot {
            id: uuid::Uuid::new_v4().to_string(),
            owner: prepared.owner,
            expected_checkpoint: prepared.expected_checkpoint,
            projection_version: prepared.projection_version,
            source_epochs: prepared.source_epochs,
            admission,
            plan,
        };
        store
            .compaction_admit_for_turn_with_preparation(
                workspace,
                thread,
                &snapshot,
                Some(&prepared.execution_turn),
                preparation,
            )
            .await?
    };
    // Only a later admission can resume an expired operation. The root
    // scheduler must prove ownership of its new budget in the resume CAS.
    if record.status == "failed" && record.outcome.as_deref() == Some("deadline") {
        store.compaction_reconcile_runner_state(&record.id).await?;
        let deadline = settings
            .admit(current, cli_override, now_ms)?
            .deadline_ms
            .min(prepared.operation_deadline_ms.unwrap_or(u64::MAX));
        if deadline > now_ms {
            if let Some(revision) = root_check_revision {
                ensure!(
                    store
                        .compaction_resume_background_deadline(
                            &record.id,
                            &prepared.execution_turn,
                            deadline,
                            revision,
                        )
                        .await?,
                    "compaction resume state or execution fence changed"
                );
            } else {
                store
                    .compaction_resume_for_preparation(
                        &record.id,
                        &prepared.execution_turn,
                        deadline,
                        false,
                        preparation,
                    )
                    .await?;
            }
            record = store
                .compaction_operation(&record.id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("operation missing"))?;
        }
    }
    if record.status == "failed" && prepared.user_initiated {
        let state = store.compaction_runner_state(&record.id).await?;
        if state.as_ref().is_some_and(|state| {
            matches!(
                state.phase,
                RunnerPhase::Failed {
                    kind: FailureKind::InvalidCompletion
                }
            ) && state.cursor > pioneer_compaction::runner::SourceCursor::default()
        }) {
            let deadline = settings
                .admit(current, cli_override, now_ms)?
                .deadline_ms
                .min(prepared.operation_deadline_ms.unwrap_or(u64::MAX));
            ensure!(
                deadline > now_ms,
                "compaction resume request deadline expired"
            );
            ensure!(
                store
                    .compaction_resume_for_preparation(
                        &record.id,
                        &prepared.execution_turn,
                        deadline,
                        true,
                        preparation,
                    )
                    .await?,
                "compaction resume state or execution fence changed"
            );
            record = store
                .compaction_operation(&record.id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("operation missing"))?;
        }
    }
    let snapshot: OperationSnapshot = serde_json::from_str(&record.snapshot)?;
    if let Some(item) = preparation {
        store
            .validate_context_preparation(&prepared.execution_turn, item)
            .await?;
    }
    if record.status != "running" || snapshot.admission.deadline_ms <= now_ms {
        return Ok(snapshot);
    }
    store
        .compaction_bind_execution_turn(&snapshot.id, &prepared.execution_turn)
        .await?;
    if let Some(projection) = &prepared.source_projection {
        let bound = store
            .compaction_bound_source_projection(&snapshot.id)
            .await?;
        if let Some(bound) = &bound {
            ensure!(
                bound.format == projection.format
                    && bound.messages == projection.messages
                    && bound.identity_sha256 == projection.identity_sha256,
                "resumed operation source projection changed"
            );
        }
        store
            .compaction_bind_source_projection(&snapshot.id, bound.as_ref().unwrap_or(projection))
            .await?;
    }
    store
        .compaction_prepare_runner(
            &snapshot.id,
            &budget,
            selected,
            prepared.manifest.len() as u64 - selected,
        )
        .await?;
    if store
        .compaction_runner_plan(&snapshot.id)
        .await?
        .is_some_and(|p| p.ready)
    {
        return Ok(snapshot);
    }
    // Split on both bounds. All transformation and serialization occurs after
    // the previous batch released its writer reservation.
    let mut start = 0;
    while start < prepared.manifest.len() {
        let mut end = start;
        let mut bytes = 0;
        while let Some(entry) = prepared.manifest.get(end) {
            let size = entry.thread_id.len()
                + entry.source.scope.len()
                + entry.source.id.len()
                + entry.source.version.len();
            ensure!(size <= SOURCE_PAGE_BYTES, "oversized manifest reference");
            if end - start >= SOURCE_PAGE_ROWS as usize || bytes + size > SOURCE_PAGE_BYTES {
                break;
            }
            bytes += size;
            end += 1;
        }
        store
            .compaction_append_manifest(&snapshot.id, &prepared.manifest[start..end])
            .await?;
        if snapshot.plan.mode == pioneer_compaction::CompactionMode::Normal {
            let keys = shared::page_boundaries(
                workspace,
                &snapshot,
                &prepared.manifest[start..end],
                prepared.manifest.get(end),
            )?;
            if !keys.is_empty() {
                store.compaction_note_boundaries(&keys).await?;
            }
        }
        start = end;
    }
    if !store
        .compaction_manifest_sources_current(&snapshot.id)
        .await?
    {
        store
            .compaction_finish(&snapshot.id, "failed", "invalid_source_manifest")
            .await?;
        anyhow::bail!(
            "compaction source revisions or accepted imports do not match the admitted manifest"
        );
    }
    let mut initial = RunnerState::new(
        snapshot.admission.deadline_ms,
        &budget,
        prepared.target_tokens,
        prepared.summary_basis,
    )?;
    ensure!(
        initial.source_text_projection_version
            == pioneer_compaction::runner::COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION,
        "runner and commentary source projections disagree"
    );
    if snapshot.plan.mode == pioneer_compaction::CompactionMode::Normal {
        let basis_in_manifest = prepared
            .manifest
            .iter()
            .find(|e| !e.reference_only)
            .is_some_and(|e| {
                e.source.scope.starts_with("checkpoint:")
                    && Some(&e.source.id) == initial.previous_checkpoint.as_ref()
            });
        initial.reduction = Some(pioneer_compaction::runner::Reduction {
            proofs: vec![
                None;
                usize::from(initial.previous_checkpoint.is_some() && !basis_in_manifest)
            ],
            pending: initial
                .previous_checkpoint
                .clone()
                .filter(|_| !basis_in_manifest)
                .into_iter()
                .collect(),
            ..Default::default()
        });
    }
    initial.source_text_projection_version = MODEL_HISTORY_SOURCE_TEXT_PROJECTION_VERSION;
    initial.input_renderings = input_renderings;
    store
        .compaction_activate_runner(&snapshot.id, &initial)
        .await?;
    Ok(snapshot)
}
