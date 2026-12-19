//! Prepare completed native or completed history for later Pioneer continuations.
//! Every actual native model call independently budgets its complete request.
mod cumulative;

use super::*;
use pioneer_agent::compaction::{history::NativeHistoryLayout, request::NativeRequestProjection};
use pioneer_compaction::{
    CompactionMode, CompactionSettings, CoverageDomain, ModelBudget, ModelSelection, Transport,
    coverage_domain_for, effective_selection, plan_compaction,
};
use pioneer_crud::compaction::{HistoryCheckDiagnostic, HistoryCheckOutcome};
use pioneer_provider::{ChatRequest, ReasoningConfig, ReasoningEffort};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

pub(super) fn completed_history_request_projection(
    request: ChatRequest,
    media: Vec<pioneer_provider::attachments::MediaInputEstimate>,
    budget: ModelBudget,
) -> Result<pioneer_agent::compaction::request::EvaluatedRequest> {
    NativeRequestProjection::full(request, media, budget, false)
}

#[cfg(test)]
#[derive(Clone)]
pub(crate) struct CompletedHistoryPreflightSnapshot {
    pub request: ChatRequest,
    pub estimated_input_tokens: u64,
    pub fixed_input_tokens: u64,
    pub output_reserve: u64,
    pub fits: bool,
}

#[cfg(test)]
static COMPLETED_HISTORY_PREFLIGHT_OBSERVERS: std::sync::LazyLock<
    std::sync::Mutex<
        std::collections::HashMap<
            (usize, String, String, String),
            std::sync::Weak<std::sync::Mutex<Option<CompletedHistoryPreflightSnapshot>>>,
        >,
    >,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
pub(crate) struct CompletedHistoryPreflightObserver {
    key: (usize, String, String, String),
    state: Arc<std::sync::Mutex<Option<CompletedHistoryPreflightSnapshot>>>,
}

#[cfg(test)]
impl CompletedHistoryPreflightObserver {
    pub(crate) fn snapshot(&self) -> Option<CompletedHistoryPreflightSnapshot> {
        self.state.lock().unwrap().clone()
    }
}

#[cfg(test)]
impl Drop for CompletedHistoryPreflightObserver {
    fn drop(&mut self) {
        COMPLETED_HISTORY_PREFLIGHT_OBSERVERS
            .lock()
            .unwrap()
            .remove(&self.key);
    }
}

#[cfg(test)]
pub(crate) fn observe_completed_history_preflight(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
) -> CompletedHistoryPreflightObserver {
    let key = (
        store.database_connection().runtime_identity(),
        workspace.to_owned(),
        thread.to_owned(),
        turn.to_owned(),
    );
    let state = Arc::new(std::sync::Mutex::new(None));
    assert!(
        COMPLETED_HISTORY_PREFLIGHT_OBSERVERS
            .lock()
            .unwrap()
            .insert(key.clone(), Arc::downgrade(&state))
            .is_none()
    );
    CompletedHistoryPreflightObserver { key, state }
}

#[cfg(test)]
fn observe_completed_history_request(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    snapshot: CompletedHistoryPreflightSnapshot,
) {
    let key = (
        store.database_connection().runtime_identity(),
        workspace.to_owned(),
        thread.to_owned(),
        turn.to_owned(),
    );
    let observer = COMPLETED_HISTORY_PREFLIGHT_OBSERVERS
        .lock()
        .unwrap()
        .get(&key)
        .and_then(std::sync::Weak::upgrade);
    if let Some(observer) = observer {
        *observer.lock().unwrap() = Some(snapshot);
    }
}
#[derive(Debug)]
pub(crate) struct HistoryCheckDeadline;
impl std::fmt::Display for HistoryCheckDeadline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("history check preparation deadline")
    }
}
impl std::error::Error for HistoryCheckDeadline {}

/// The completed-turn owner supplies a captured whole selection. Changes to
/// General/instance settings apply only to later jobs. The owner must retain
/// and cancel/join this future at explicit Stop and shutdown boundaries.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(crate) async fn prepare_completed_history(
    processor: &crate::message::MessageProcessor,
    workspace: &str,
    thread: &str,
    turn: &str,
    current: &ModelSelection,
    settings: &CompactionSettings,
    cli_override: Option<&ModelSelection>,
    observer: Arc<dyn CompactionObserver>,
    cancellation: CancellationToken,
) -> Result<Option<String>> {
    super::history::prepare_history(
        &processor.crud_store.with_maintenance_access(),
        workspace,
        thread,
    )
    .await?;
    let mut diagnostic = HistoryCheckDiagnostic::default();
    let result = prepare_completed_history_owned(
        processor,
        &processor.crud_store.with_maintenance_access(),
        workspace,
        thread,
        turn,
        current,
        settings,
        cli_override,
        observer,
        cancellation,
        super::ContextWorkPriority::Background,
        None,
        None,
        0,
        None,
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        None,
        None,
        None,
        &mut diagnostic,
    )
    .await?;
    Ok(if result == HistoryCheckOutcome::Compacted {
        diagnostic.checkpoint
    } else {
        None
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn prepare_completed_history_owned(
    processor: &crate::message::MessageProcessor,
    scoped_store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    current: &ModelSelection,
    settings: &CompactionSettings,
    cli_override: Option<&ModelSelection>,
    observer: Arc<dyn CompactionObserver>,
    cancellation: CancellationToken,
    priority: super::ContextWorkPriority,
    original_deadline: Option<u64>,
    target_output_cap: Option<u32>,
    fixed_input_tokens: u64,
    codex_history_budget: Option<crate::cli_runtime::context::CodexTransferHistoryBudget>,
    suspending: Arc<std::sync::atomic::AtomicBool>,
    accepted_projection: Option<super::frozen::PreparedHistory>,
    cli_cwd: Option<&str>,
    root_check_revision: Option<i64>,
    diagnostic: &mut HistoryCheckDiagnostic,
) -> Result<HistoryCheckOutcome> {
    let (mut current, mut settings, mut cli_override) =
        (current.clone(), settings.clone(), cli_override.cloned());
    super::isolate_cli_summary_service_modes(&mut current, &mut settings, &mut cli_override);
    let (current, settings, cli_override) = (&current, &settings, cli_override.as_ref());
    // The owner chooses the database class: foreground transfer is part of
    // turn startup; the completed-turn worker passes a maintenance handle.
    let store = scoped_store.clone();
    let clock: Arc<dyn CompactionClock> = if root_check_revision.is_some() {
        processor.compaction_clock.clone()
    } else {
        Arc::new(SystemCompactionClock::default())
    };
    let deadline = clock
        .now_ms()
        .saturating_add(pioneer_compaction::OPERATION_MILLIS)
        .min(original_deadline.unwrap_or(u64::MAX));
    diagnostic.stage = "executor".into();
    let acquire = async {
        let reader = if priority == ContextWorkPriority::Foreground {
            processor
                .acquire_composer_history_priority(&store, workspace, thread, turn, &cancellation)
                .await?
        } else {
            None
        };
        let lease = processor
            .compaction_coordinator
            .acquire(workspace, thread, priority, &cancellation)
            .await?;
        Ok::<_, anyhow::Error>((reader, lease))
    };
    let (_conversation_lease, lease) = tokio::select! { biased;
        _ = cancellation.cancelled() => return Ok(HistoryCheckOutcome::Cancelled),
        _ = clock.sleep_until(deadline) => return Err(HistoryCheckDeadline.into()),
        result = acquire => result?,
    };
    let Some(lease) = lease else {
        diagnostic.code = "executor_busy".into();
        return Ok(HistoryCheckOutcome::WaitingExecutor);
    };
    let cancellation = lease.cancellation();
    if let Some(revision) = root_check_revision {
        let admission = async {
            if !store
                .compaction_history_check_revision_is_current(turn, revision)
                .await?
            {
                return Ok(Some(HistoryCheckOutcome::Cancelled));
            }
            processor
                .root_history_check_admission(workspace, thread, turn, clock.now_ms())
                .await
        };
        let outcome = tokio::select! { biased;
            _ = cancellation.cancelled() => return Ok(HistoryCheckOutcome::Cancelled),
            _ = clock.sleep_until(deadline) => return Err(HistoryCheckDeadline.into()),
            result = admission => result?,
        };
        if let Some(outcome) = outcome {
            return Ok(outcome);
        }
    }
    diagnostic.stage = "catalog".into();
    if pioneer_provider::catalog::model_catalog().is_err() {
        diagnostic.code = "catalog_unavailable".into();
        return Ok(HistoryCheckOutcome::WaitingCatalog);
    }
    let mut authorization_revision = None;
    let prepare = async {
        authorization_revision = if root_check_revision.is_some() {
            Some(processor.initialize_authorization_generation().await?)
        } else {
            None
        };
        if accepted_projection.is_none() && root_check_revision.is_none() {
            ensure!(
                store
                    .compaction_turn_is_completed(workspace, thread, turn)
                    .await?,
                "completed history preparation requires a completed scoped turn"
            );
        }
        diagnostic.stage = "history_capture".into();
        let owner = super::native::native_owner(workspace, thread);
        let prepared = match accepted_projection {
            Some(prepared) => prepared,
            None => {
                processor
                    .capture_current_context_basis_prepared(&store, workspace, thread, turn, None)
                    .await?
            }
        };
        let super::frozen::PreparedHistory {
            frozen_hold: _frozen_hold,
            descriptor,
            mut messages,
            accepted_scopes: allowed,
            source_epochs,
            expected_checkpoint: mut head,
            checkpoint: projection_checkpoint,
            mut checkpoint_graphs,
            ..
        } = prepared;
        let version = *source_epochs
            .get(thread)
            .ok_or_else(|| anyhow::anyhow!("prepared history lost its owner epoch"))?;
        let mut basis = if let Some(checkpoint) = &projection_checkpoint {
            store
                .compaction_checkpoint_source(workspace, thread, checkpoint)
                .await?
                .map(|_| checkpoint.clone())
        } else {
            None
        };
        if let Some(basis) = &basis {
            super::checkpoint::project_checkpoint_with_resolver(
                &store,
                super::checkpoint::ProjectionContext {
                    workspace,
                    context_thread: thread,
                    source_thread: thread,
                    owner: &owner,
                    allowed: &allowed,
                    allow_historical_gaps: true,
                },
                basis,
                &mut messages,
                &mut checkpoint_graphs,
            )
            .await?;
        }
        super::checkpoint::project_accepted_checkpoints_with_resolver(
            &store,
            workspace,
            thread,
            &allowed,
            &mut messages,
            &mut checkpoint_graphs,
        )
        .await?;
        super::history::normalize_task_input_copies(&store, workspace, &mut messages).await?;
        super::origins::validate_message_origins(&store, workspace, &messages).await?;
        super::frozen::order_conversation_history(&store, workspace, &mut messages).await?;
        diagnostic.stage = "target_configuration".into();
        // A CLI transfer can have taken its snapshot before entering the
        // physical foreground lease. Check the publication gap on overflow
        // only. Reproject against the original accepted sources, never live
        // history from a later Turn or a different TaskRun.
        if priority == ContextWorkPriority::Foreground {
            let latest = store.compaction_head(&owner).await?;
            if latest != head {
                let id = latest
                    .ok_or_else(|| anyhow::anyhow!("CLI checkpoint disappeared before transfer"))?;
                checkpoint::adopt_publication(
                    &store,
                    workspace,
                    thread,
                    &allowed,
                    &id,
                    &mut messages,
                    &mut checkpoint_graphs,
                )
                .await?;
                basis = Some(id.clone());
                head = Some(id);
            }
        }
        let mut retry = lease.overlapped_batch().then(|| messages.clone());
        loop {
            let catalog = match current.transport {
                Transport::Codex => "openai-codex".to_owned(),
                Transport::Claude => "anthropic".to_owned(),
                Transport::Acp => "acp".to_owned(),
                Transport::OpenCode => current
                    .model
                    .split_once('/')
                    .map(|(provider, _)| provider)
                    .unwrap_or("opencode")
                    .to_owned(),
                Transport::Api => processor
                    .provider_registry()
                    .get_or_create_for_workspace(workspace, &current.instance)?
                    .name()
                    .to_owned(),
            };
            let catalog_model = if current.transport == Transport::OpenCode {
                current
                    .model
                    .split_once('/')
                    .map(|(_, model)| model)
                    .unwrap_or(&current.model)
            } else {
                &current.model
            };
            let limits = if current.transport == Transport::Api {
                processor
                    .provider_registry()
                    .get_or_create_for_workspace(workspace, &current.instance)?
                    .model_limits(catalog_model)
                    .await?
            } else {
                pioneer_provider::catalog::model_catalog()?.limits(&catalog, catalog_model)
            };
            let saved = if current.transport == Transport::Api {
                let mut record = store.get_turn_execution_security_snapshot(turn).await?;
                if record.as_ref().is_some_and(|record| {
                    record
                        .snapshot
                        .native_context
                        .as_ref()
                        .is_none_or(|budget| budget.service_mode.is_none())
                }) {
                    let provider = processor
                        .provider_registry()
                        .get_or_create_for_workspace(workspace, &current.instance)?;
                    // Legacy launches had no user-authorized expansion. Pin Auto once,
                    // before building any runner identity or reusing a fits proof.
                    let budget = if let Some(budget) = record
                        .as_ref()
                        .and_then(|record| record.snapshot.native_context.clone())
                    {
                        budget
                    } else {
                        super::native_budget::capture(
                            provider.as_ref(),
                            &current.instance,
                            catalog_model,
                            None,
                        )
                        .await?
                    };
                    let summary = if record
                        .as_ref()
                        .is_some_and(|record| record.snapshot.native_context.is_some())
                    {
                        record
                            .as_ref()
                            .and_then(|record| record.snapshot.native_summary.clone())
                    } else {
                        super::native_budget::capture_summary_legacy(processor, workspace, &budget)
                            .await?
                    };
                    let (budget, summary) =
                        super::native_budget::legacy_modes(processor, workspace, budget, summary)
                            .await?;
                    store
                        .pin_turn_native_context(workspace, turn, &budget, summary.as_ref())
                        .await?;
                    record = store.get_turn_execution_security_snapshot(turn).await?;
                    anyhow::ensure!(
                        record
                            .as_ref()
                            .is_some_and(|record| record.snapshot.native_context.is_some()),
                        "Native execution context could not be pinned"
                    );
                }
                record.map(|record| record.snapshot)
            } else {
                None
            };
            let saved_context = saved
                .as_ref()
                .and_then(|saved| saved.native_context.as_ref());
            let saved_summary = saved
                .as_ref()
                .and_then(|saved| saved.native_summary.as_ref());
            let budget = if current.transport == Transport::Api {
                let provider = processor
                    .provider_registry()
                    .get_or_create_for_workspace(workspace, &current.instance)?;
                super::native_budget::effective(
                    provider.as_ref(),
                    &current.instance,
                    catalog_model,
                    saved_context,
                    current.context_window,
                )
                .await?
            } else {
                ModelBudget::new(
                    Some(limits.context_window),
                    limits.max_input,
                    limits.max_output,
                )
            };
            // This estimates only the retained Pioneer history. It makes no claim
            // about hidden CLI instructions/tokens and never controls its context.
            // Every later native call still budgets its own complete request.
            let reasoning = if current.transport == Transport::Api {
                current
                    .effort
                    .as_deref()
                    .map(|effort| {
                        let effort = ReasoningEffort::from_str(effort).ok_or_else(|| {
                            anyhow::anyhow!("unsupported native reasoning effort")
                        })?;
                        Ok::<_, anyhow::Error>(if effort == ReasoningEffort::None {
                            ReasoningConfig::Disabled
                        } else {
                            ReasoningConfig::Effort(effort)
                        })
                    })
                    .transpose()?
            } else {
                // CLI efforts are metadata-defined; their runtimes own the hidden
                // context, and this request only estimates Pioneer history.
                None
            };
            let request = ChatRequest {
                tool_declarations: None,
                service_mode: if current.transport == Transport::Api {
                    saved_context.and_then(|saved| saved.service_mode.clone())
                } else {
                    None
                },
                model: current.model.clone(),
                messages,
                temperature: None,
                max_tokens: target_output_cap,
                tools: None,
                tool_choice: None,
                parallel_tool_calls: None,
                reasoning,
                compiled_prompt: None,
            };
            let request = if current.transport == Transport::Api {
                pioneer_provider::history::project_request_for_provider(&catalog, request)?
            } else {
                ChatRequest {
                    tool_declarations: None,
                    messages: request
                        .messages
                        .iter()
                        .map(pioneer_provider::history::portable_history_message)
                        .collect(),
                    ..request
                }
            };
            diagnostic.stage = "media_materialization".into();
            let mut request = request;
            request.messages = processor
                .materialize_historical_artifacts(workspace, request.messages)
                .await?;
            let cli = match current.transport {
                Transport::Api => None,
                Transport::Codex => Some(pioneer_protocol::CLIAgentRuntimeKind::Codex),
                Transport::Claude => Some(pioneer_protocol::CLIAgentRuntimeKind::Claude),
                Transport::OpenCode => Some(pioneer_protocol::CLIAgentRuntimeKind::OpenCode),
                Transport::Acp => Some(pioneer_protocol::CLIAgentRuntimeKind::Acp),
            };
            let cwd = if let Some(cwd) = cli_cwd {
                Some(cwd.to_owned())
            } else if cli.is_some() {
                store
                    .get_cli_runtime_thread_binding(thread)
                    .await?
                    .and_then(|binding| binding.native_cwd)
            } else {
                None
            };
            let (request, media) = if let Some(runtime) = cli {
                let (_, _, media) = crate::cli_runtime::context::completed_cli_history_budget(
                    &request.messages,
                    workspace,
                    cwd.as_deref(),
                    runtime,
                )?;
                (request, media)
            } else {
                let provider = processor
                    .provider_registry()
                    .get_or_create_for_workspace(workspace, &current.instance)?;
                let prepared = provider.prepare_input_budget(request).await?;
                (prepared.request, prepared.media)
            };
            diagnostic.stage = "budget".into();
            let mut full =
                completed_history_request_projection(request, media.clone(), budget.clone())?;
            if let Some(runtime) = cli {
                apply_cli_budget(&mut full, workspace, cwd.as_deref(), runtime, &budget)?;
            }
            let fixed_input_tokens = if current.transport == Transport::Codex {
                codex_history_budget
                    .as_ref()
                    .map_or(fixed_input_tokens, |transfer| {
                        transfer.fixed_input_tokens(
                            &budget,
                            full.estimated_input_tokens,
                            full.output_reserve,
                        )
                    })
            } else {
                fixed_input_tokens
            };
            diagnostic.estimated_input_tokens = Some(
                full.estimated_input_tokens
                    .saturating_add(fixed_input_tokens),
            );
            diagnostic.padded_input_tokens = diagnostic
                .estimated_input_tokens
                .map(pioneer_compaction::padded_input);
            diagnostic.context_tokens = Some(budget.context);
            diagnostic.input_limit = budget.input_limit;
            diagnostic.output_reserve = Some(full.output_reserve);
            let fits = budget.fits(
                full.estimated_input_tokens
                    .saturating_add(fixed_input_tokens),
                full.output_reserve,
                false,
            );
            #[cfg(test)]
            observe_completed_history_request(
                &store,
                workspace,
                thread,
                turn,
                CompletedHistoryPreflightSnapshot {
                    request: full.request.clone(),
                    estimated_input_tokens: full.estimated_input_tokens,
                    fixed_input_tokens,
                    output_reserve: full.output_reserve,
                    fits,
                },
            );
            if fits {
                diagnostic.code = "history_fits".into();
                return Ok(None);
            }
            let selection = saved_summary
                .as_ref()
                .map(|saved| super::native_budget::summary_selection(saved, current.effort.clone()))
                .unwrap_or_else(|| {
                    effective_selection(current, settings.selection.as_ref(), cli_override).clone()
                });
            let native_summary_settings =
                (current.transport == Transport::Api).then(|| CompactionSettings {
                    selection: Some(selection.clone()),
                });
            diagnostic.stage = "summary_configuration".into();
            if let Some(revision) = authorization_revision {
                if processor.initialize_authorization_generation().await? != revision {
                    return Ok(Some(Err(HistoryCheckOutcome::Preparing)));
                }
            }
            if let Some(revision) = root_check_revision {
                if !store
                    .compaction_history_check_revision_is_current(turn, revision)
                    .await?
                {
                    return Ok(Some(Err(HistoryCheckOutcome::Cancelled)));
                }
                if let Some(outcome) = processor
                    .root_history_check_admission(workspace, thread, turn, clock.now_ms())
                    .await?
                {
                    return Ok(Some(Err(outcome)));
                }
            }
            let summarizer = super::service::make_summarizer(
                processor.provider_registry().as_ref(),
                &store,
                Some(processor),
                workspace,
                thread,
                selection,
                current.transport == Transport::Api,
                saved_summary
                    .as_ref()
                    .map(|saved| &saved.budget)
                    .or_else(|| {
                        if settings.selection.is_none() {
                            saved_context
                        } else {
                            None
                        }
                    }),
            )
            .await?;
            diagnostic.stage = "planning".into();
            let layout = NativeHistoryLayout::from_messages(
                workspace,
                thread,
                &full.request.messages,
                &full.message_input_tokens,
            )?;
            let message_total: u64 = full
                .message_input_tokens
                .iter()
                .copied()
                .fold(0_u64, u64::saturating_add);
            let fixed = full
                .estimated_input_tokens
                .saturating_sub(message_total)
                .saturating_add(fixed_input_tokens);
            // The replacement summary shares the estimated-input allowance with
            // fixed framing. Raw context room omits padding and input-only limits.
            let available =
                estimated_input_capacity(&budget, full.output_reserve, false).saturating_sub(fixed);
            let available = if current.transport == Transport::Codex {
                codex_history_budget.as_ref().map_or(available, |transfer| {
                    transfer.available_input_tokens(&budget, full.output_reserve, fixed)
                })
            } else {
                available
            };
            let goal = summarizer
                .model_budget()
                .summarizer_cap(u64::MAX)?
                .min(available / 2)
                .max(1);
            let mut plan = plan_compaction(
                &layout.units,
                &budget,
                full.output_reserve,
                fixed,
                goal,
                CompactionMode::Normal,
                CoverageDomain::WorkingContext,
                false,
                &format!("{owner}:{version}:{head:?}"),
            )
            .or_else(|_| {
                plan_compaction(
                    &layout.units,
                    &budget,
                    full.output_reserve,
                    fixed,
                    goal,
                    CompactionMode::Emergency,
                    CoverageDomain::WorkingContext,
                    false,
                    &format!("{owner}:{version}:{head:?}"),
                )
            })
            .map_err(|error| {
                anyhow::anyhow!("completed history has no fitting whole-unit plan: {error:?}")
            })?;
            for (index, unit) in layout.units.iter().enumerate() {
                if unit.sources.iter().any(|source| {
                    source.scope == format!("checkpoint:{owner}")
                        && basis.as_ref() == Some(&source.id)
                }) {
                    if !plan.compact.contains(&index) {
                        plan.compact.push(index);
                    }
                    plan.retain.retain(|other| *other != index);
                }
            }
            plan.compact.sort_unstable();
            plan.coverage_domain = coverage_domain_for(&layout.units, &plan.compact);
            plan.coverage = plan
                .compact
                .iter()
                .flat_map(|index| layout.units[*index].sources.clone())
                .collect();
            super::admission::fit_checkpoint_replay_aliases(
                &store,
                workspace,
                thread,
                turn,
                Some(&descriptor),
                &layout,
                &mut plan,
                &budget,
                full.output_reserve,
                fixed,
                goal,
                false,
                basis.as_deref(),
            )
            .await?;
            let indexes: BTreeSet<_> = plan
                .compact
                .iter()
                .flat_map(|index| layout.message_indexes[*index].iter().copied())
                .collect();
            ensure!(
                !indexes.is_empty(),
                "completed history compaction selected no complete work"
            );
            let target_identity = hex::encode(Sha256::digest(serde_json::to_vec(&(
                current,
                &budget,
                full.output_reserve,
                fixed_input_tokens,
                &full.request.messages,
            ))?));
            let (manifest, prepared_history) =
                super::model_history::prepare_manifest(&full.request.messages, &layout, &plan)?;
            if priority == ContextWorkPriority::Foreground {
                lease
                    .before_write(coordination::Work {
                        head: head.as_deref(),
                        basis: basis.as_deref(),
                        selection: effective_selection(
                            current,
                            native_summary_settings
                                .as_ref()
                                .unwrap_or(settings)
                                .selection
                                .as_ref(),
                            cli_override,
                        ),
                        mode: plan.mode,
                        manifest: &manifest,
                    })
                    .await?;
                if let Some(mut accepted) = retry.take() {
                    let latest = store.compaction_head(&owner).await?;
                    if latest != head {
                        let id = latest.ok_or_else(|| {
                            anyhow::anyhow!("CLI checkpoint disappeared during transfer")
                        })?;
                        checkpoint::adopt_publication(
                            &store,
                            workspace,
                            thread,
                            &allowed,
                            &id,
                            &mut accepted,
                            &mut checkpoint_graphs,
                        )
                        .await?;
                        messages = accepted;
                        basis = Some(id.clone());
                        head = Some(id);
                        continue;
                    }
                }
            }
            // Foreground transfers must still fit the entire immediate request.
            // Only the completed conversation worker can expose a shorter prefix
            // while the remainder is still waiting for its own checkpoint.
            let cuts = if priority == ContextWorkPriority::Background {
                let capacity = estimated_input_capacity(&summarizer.model_budget(), goal, false)
                    .saturating_sub(goal)
                    .max(1);
                cumulative::cuts(
                    &full.request.messages,
                    &layout,
                    &plan,
                    &manifest,
                    basis.as_deref(),
                    capacity,
                )
            } else {
                Vec::new()
            };
            let native_projection =
                NativeRequestProjection::new(full.request, indexes, media, budget.clone(), false)?;
            let native_projection = if cuts.is_empty() {
                native_projection
            } else {
                native_projection.into_reusable_summary_frame()
            };
            // Retained CLI history/media and their indices are immutable for this
            // operation. Prepare the empty-summary frame once; correction candidates
            // scan only their new summary, not all retained history or local images.
            let cli_input = if let Some(runtime) = cli {
                let base = native_projection.evaluate("")?;
                let (tokens, _, _) = crate::cli_runtime::context::completed_cli_history_budget(
                    &base.request.messages,
                    workspace,
                    cwd.as_deref(),
                    runtime,
                )?;
                Some((tokens, base.output_reserve))
            } else {
                None
            };
            let projection = BackgroundHistoryTarget {
                projection: native_projection,
                cli_input,
                budget,
                fixed_input_tokens,
            };
            let portions = cumulative::Portions::new(
                PreparedOperation {
                    owner,
                    execution_turn: turn.into(),
                    user_initiated: priority == super::ContextWorkPriority::Foreground,
                    source_projection: Some(descriptor),
                    expected_checkpoint: head,
                    summary_basis: basis,
                    operation_deadline_ms: Some(deadline),
                    projection_version: version,
                    source_epochs,
                    plan,
                    manifest,
                    target_identity,
                    target_tokens: goal,
                },
                cuts,
            );
            // Hold one immutable capture through every publication. The hold is
            // a lifetime pin only, never a transaction or a pool reservation.
            break Ok::<_, anyhow::Error>(Some(Ok((
                portions,
                summarizer,
                projection,
                native_summary_settings,
                _frozen_hold,
                prepared_history,
            ))));
        }
    };
    let operation = tokio::select! { biased;
        _ = cancellation.cancelled() => return Ok(HistoryCheckOutcome::Cancelled),
        _ = clock.sleep_until(deadline) => return Err(HistoryCheckDeadline.into()),
        result = prepare => result?,
    };
    let Some(operation) = operation else {
        return Ok(HistoryCheckOutcome::Fits);
    };
    let (mut portions, summarizer, projection, native_settings, _frozen_hold, mut prepared_history) =
        match operation {
            Ok(operation) => operation,
            Err(outcome) => return Ok(outcome),
        };
    // This budget describes the final summary plus the retained tail. A
    // prefix publication establishes coverage only for its own manifest.
    // Only the last publication can finish this check. A new foreground
    // request always budgets the actual head and all still-visible messages.
    let target = Arc::new(projection);
    let mut published: Option<String> = None;
    loop {
        // Never start from a candidate, even one whose provider call succeeded.
        // An interrupted admission leaves the previous checkpoint usable.
        diagnostic.stage = "admission".into();
        diagnostic.operation = None;
        let prepared = portions.next(published.as_deref())?;
        let batch = if priority == ContextWorkPriority::Background {
            // Revalidate the check before each new admission. Once the service
            // has started, a newer check can only retire the next batch.
            if let Some(revision) = root_check_revision {
                let current = tokio::select! { biased;
                    _ = cancellation.cancelled() => return Ok(HistoryCheckOutcome::Cancelled),
                    _ = clock.sleep_until(deadline) => return Err(HistoryCheckDeadline.into()),
                    current = store.compaction_history_check_revision_is_current(turn, revision) => current?,
                };
                if !current {
                    return Ok(HistoryCheckOutcome::Cancelled);
                }
            }
            let Some(batch) = lease.announce(coordination::Work {
                head: prepared.expected_checkpoint.as_deref(),
                basis: prepared.summary_basis.as_deref(),
                selection: effective_selection(
                    current,
                    native_settings
                        .as_ref()
                        .unwrap_or(settings)
                        .selection
                        .as_ref(),
                    cli_override,
                ),
                mode: prepared.plan.mode,
                manifest: &prepared.manifest,
            })?
            else {
                diagnostic.code = "foreground_reading".into();
                return Ok(HistoryCheckOutcome::WaitingExecutor);
            };
            Some(batch)
        } else {
            None
        };
        let snapshot = tokio::select! { biased;
            _ = cancellation.cancelled() => return Ok(HistoryCheckOutcome::Cancelled),
            _ = clock.sleep_until(deadline) => return Err(HistoryCheckDeadline.into()),
            result = admission::admit_operation_for_check(
                &store, workspace, thread, native_settings.as_ref().unwrap_or(settings),
                current, cli_override, summarizer.as_ref(), prepared, clock.now_ms(), root_check_revision, &mut prepared_history,
            ) => result?,
        };
        diagnostic.stage = "summarization".into();
        diagnostic.operation = Some(snapshot.id.clone());
        let runner = CompactionRunner::new(
            store.clone(),
            workspace.into(),
            thread.into(),
            snapshot,
            summarizer.clone(),
            target.clone(),
            observer.clone(),
            clock.clone(),
        )
        .with_prepared_page(prepared_history.page.take_verified())
        .with_execution_turn(turn.into());
        let result = run_completed_portion(
            processor,
            &runner,
            batch.as_ref().map(coordination::BatchGuard::publication),
            workspace,
            thread,
            turn,
            root_check_revision,
            authorization_revision,
            deadline,
            cancellation.clone(),
            &suspending,
            diagnostic,
        )
        .await?;
        drop(batch);
        let checkpoint = match result {
            PortionExit::Stopped(outcome) => return Ok(outcome),
            PortionExit::Published(checkpoint) => checkpoint,
        };
        diagnostic.checkpoint = Some(checkpoint.clone());
        if portions.finished() {
            diagnostic.code = "summary_applied".into();
            return Ok(HistoryCheckOutcome::Compacted);
        }
        published = Some(checkpoint);
        // Yield only after a successful durable advance. Do not start a
        // new operation with less than one attempt left in the check budget.
        // Pending work uses the existing owner and re-captures the new head.
        if root_check_revision.is_some()
            && deadline.saturating_sub(clock.now_ms()) < pioneer_compaction::ATTEMPT_MILLIS
        {
            diagnostic.code = "history_prefix_applied".into();
            diagnostic.explanation =
                "Checkpoint published. Remaining history will resume from the new head".into();
            return Ok(HistoryCheckOutcome::Advanced);
        }
        tokio::task::yield_now().await;
    }
}

// Only a managed background CLI may retry an unclassified process exit.
// The runner still owns both retry counters and the provider's Retry-After.
pub(super) fn cli_retry_delay(retries: u8, retry_after_ms: Option<u64>) -> u64 {
    let delay = if retries == 0 { 60_000 } else { 300_000 };
    delay.max(retry_after_ms.unwrap_or_default())
}

enum PortionExit {
    Published(String),
    Stopped(HistoryCheckOutcome),
}

#[allow(clippy::too_many_arguments)]
async fn run_completed_portion(
    processor: &crate::message::MessageProcessor,
    runner: &CompactionRunner,
    publication: Option<Arc<coordination::Publication>>,
    workspace: &str,
    thread: &str,
    turn: &str,
    root_check_revision: Option<i64>,
    authorization_revision: Option<u64>,
    deadline: u64,
    cancellation: CancellationToken,
    suspending: &std::sync::atomic::AtomicBool,
    diagnostic: &mut HistoryCheckDiagnostic,
) -> Result<PortionExit> {
    let clock = &runner.clock;
    let operation_deadline = deadline.min(runner.snapshot.admission.deadline_ms);
    if let Some(revision) = root_check_revision {
        // Admission may span several bounded metadata quanta. Recheck at the
        // service boundary, with the same cancellation and operation deadline.
        let admission = async {
            let authority_changed = if let Some(revision) = authorization_revision {
                processor.initialize_authorization_generation().await? != revision
            } else {
                false
            };
            if authority_changed
                || !runner
                    .store
                    .compaction_history_check_revision_is_current(turn, revision)
                    .await?
            {
                Ok(Some(HistoryCheckOutcome::Cancelled))
            } else {
                processor
                    .root_history_check_admission(workspace, thread, turn, clock.now_ms())
                    .await
            }
        };
        let (outcome, reason) = tokio::select! { biased;
            _ = cancellation.cancelled() => (Some(HistoryCheckOutcome::Cancelled), FailureKind::Cancelled),
            _ = clock.sleep_until(operation_deadline) => (Some(HistoryCheckOutcome::Failed), FailureKind::Deadline),
            result = admission => (result?, FailureKind::Cancelled),
        };
        if let Some(outcome) = outcome {
            // The context became busy during admission. No service is
            // running. Leave its exact plan claimable on the next wake.
            if outcome == HistoryCheckOutcome::WaitingExecutor {
                return Ok(PortionExit::Stopped(outcome));
            }
            let exit = runner.reconcile(reason).await?;
            if let CompactionExit::Applied(head) = exit {
                return Ok(PortionExit::Published(head));
            }
            if outcome == HistoryCheckOutcome::Failed
                && matches!(exit, CompactionExit::Failed(FailureKind::Deadline))
            {
                diagnostic.code = "operation_deadline".into();
                return Ok(PortionExit::Stopped(if diagnostic.checkpoint.is_some() {
                    HistoryCheckOutcome::Advanced
                } else {
                    HistoryCheckOutcome::Retryable
                }));
            }
            return Ok(PortionExit::Stopped(outcome));
        }
    }
    let initial_cursor = std::sync::OnceLock::new();
    let exit = tokio::select! { biased;
        _ = clock.sleep_until(operation_deadline) => CompactionExit::Reconcile(FailureKind::Deadline),
        result = pioneer_provider::usage::scope_causal_parent(
            pioneer_provider::usage::current_causal_parent().unwrap_or_else(||format!("turn:{turn}")),
            runner.run_coordinated(cancellation, publication.map(|gate| BackgroundPublication {
                gate, processor, authorization: authorization_revision, check_cursor: root_check_revision.map(|_| &initial_cursor),
            })),
        ) => result?,
    };
    if suspending.load(std::sync::atomic::Ordering::Acquire)
        && matches!(exit, CompactionExit::Reconcile(FailureKind::Cancelled))
    {
        // run has joined service cleanup. Keep the persisted attempt and the
        // original deadline; startup will recover it using a fresh CLI context.
        anyhow::bail!("completed history preparation suspended for shutdown");
    }
    let exit = match exit {
        CompactionExit::Reconcile(reason) => runner.reconcile(reason).await?,
        exit => exit,
    };
    match exit {
        CompactionExit::Applied(checkpoint) => Ok(PortionExit::Published(checkpoint)),
        CompactionExit::Deferred {
            due,
            diagnostic: failure,
        } => {
            if let Some(failure) = failure {
                diagnostic.stage = failure.stage;
                diagnostic.code = failure.code;
                diagnostic.explanation = failure.explanation;
            }
            Ok(PortionExit::Stopped(HistoryCheckOutcome::RunnerBackoff(
                i64::try_from(due).unwrap_or(i64::MAX),
            )))
        }
        CompactionExit::Failed(reason) | CompactionExit::Reconcile(reason) => {
            diagnostic.code = match reason {
                FailureKind::Transient => "provider_retries_exhausted",
                FailureKind::Permanent => "compaction_permanent_failure",
                FailureKind::InputOverflow => "input_overflow",
                FailureKind::InvalidCompletion => "invalid_completion",
                FailureKind::InsufficientEffect => "insufficient_effect",
                FailureKind::Deadline => "operation_deadline",
                FailureKind::Cancelled => "cancelled",
            }
            .into();
            let state = runner
                .store
                .compaction_runner_state(&runner.snapshot.id)
                .await?;
            if root_check_revision.is_some() && reason == FailureKind::Deadline {
                // A saved candidate is never a published checkpoint. Admission
                // must still prove the same plan, sources, head and Stop fence.
                let advanced = diagnostic.checkpoint.is_some()
                    || state.as_ref().is_some_and(|s| {
                        initial_cursor
                            .get()
                            .is_some_and(|before| s.cursor > *before)
                    });
                diagnostic.explanation = if advanced {
                    "Background deadline reached after durable progress. The next check will verify the saved position"
                } else {
                    "Background deadline reached without new coverage"
                }.into();
                return Ok(PortionExit::Stopped(if advanced {
                    HistoryCheckOutcome::Advanced
                } else {
                    HistoryCheckOutcome::Retryable
                }));
            }
            if let Some(state) = state
                && let Some(failure) = state.diagnostic
            {
                diagnostic.stage = failure.stage;
                diagnostic.code = failure.code;
                diagnostic.explanation = failure.explanation;
            }
            if reason == FailureKind::Transient {
                if diagnostic.explanation.is_empty() {
                    diagnostic.explanation = "Automatic provider retry limit reached".into();
                } else {
                    diagnostic
                        .explanation
                        .push_str(". Automatic provider retry limit reached");
                }
            }
            Ok(PortionExit::Stopped(if reason == FailureKind::Cancelled {
                HistoryCheckOutcome::Cancelled
            } else {
                HistoryCheckOutcome::Failed
            }))
        }
    }
}

fn apply_cli_budget(
    evaluated: &mut pioneer_agent::compaction::request::EvaluatedRequest,
    workspace: &str,
    cwd: Option<&str>,
    runtime: pioneer_protocol::CLIAgentRuntimeKind,
    budget: &ModelBudget,
) -> Result<()> {
    let (total, messages, _) = crate::cli_runtime::context::completed_cli_history_budget(
        &evaluated.request.messages,
        workspace,
        cwd,
        runtime,
    )?;
    evaluated.estimated_input_tokens = total;
    evaluated.message_input_tokens = messages;
    evaluated.fixed_input_tokens = 0;
    evaluated.fits = budget.fits(total, evaluated.output_reserve, false);
    Ok(())
}

struct BackgroundHistoryTarget {
    projection: NativeRequestProjection,
    cli_input: Option<(u64, u64)>,
    budget: ModelBudget,
    fixed_input_tokens: u64,
}
#[async_trait::async_trait]
impl CompactionTarget for BackgroundHistoryTarget {
    async fn fits(&self, summary: &str) -> Result<bool> {
        if let Some((base, output_reserve)) = self.cli_input {
            // Summary appears in portable-message JSON inside a CLI text JSON
            // field. Exclude its two escaped quotes: the base already has them.
            let added = super::summary_component_units(&summary)?.saturating_sub(4);
            let input = super::PortionSizing::new(base).with(added);
            return Ok(self.budget.fits(
                input.saturating_add(self.fixed_input_tokens),
                output_reserve,
                false,
            ));
        }
        let evaluated = self.projection.evaluate(summary)?;
        Ok(self.budget.fits(
            evaluated
                .estimated_input_tokens
                .saturating_add(self.fixed_input_tokens),
            evaluated.output_reserve,
            false,
        ))
    }
}
