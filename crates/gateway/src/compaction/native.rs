//! Native request preparation. This function owns admission and the service
//! operation; callers retain the turn control scope through reconciliation.
use super::*;
use anyhow::Context as _;
use pioneer_agent::compaction::{
    controller::{
        NativeContext, NativeHistoryCheckMetadata, NativeInputReceipt, NativePreparedRequest,
        NativeUsageMeasurement,
    },
    history::NativeHistoryLayout,
    request::NativeRequestProjection,
    thread_pages,
};
use pioneer_compaction::{
    CompactionMode, CompactionSettings, CoverageDomain, ModelSelection, Transport,
    coverage_domain_for, effective_selection, plan_compaction,
};
use pioneer_provider::{ChatRequest, MessageProvenance, MessageSourceRef, ProviderRegistry};
use std::collections::BTreeSet;

fn history_check_metadata(
    prepared: &pioneer_agent::compaction::request::EvaluatedRequest,
) -> Result<NativeHistoryCheckMetadata> {
    Ok(NativeHistoryCheckMetadata {
        target_output_cap: u32::try_from(prepared.output_reserve)?,
        fixed_input_tokens: prepared.fixed_input_tokens,
    })
}

pub(crate) use pioneer_crud::compaction::native_owner;
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(super) async fn prepare_native_projection(
    store: &CrudStore,
    providers: &ProviderRegistry,
    settings: &CompactionSettings,
    context: &NativeContext,
    request: ChatRequest,
    measured: Option<NativeUsageMeasurement>,
    recovery: bool,
    observer: Arc<dyn CompactionObserver>,
    clock: Arc<dyn CompactionClock>,
    accepted_projection: Option<pioneer_compaction::frozen::FrozenHistoryRef>,
    processor: Option<&crate::message::MessageProcessor>,
) -> Result<NativePreparedRequest> {
    prepare_native_projection_with_prepared(
        store,
        providers,
        settings,
        context,
        request,
        measured,
        recovery,
        observer,
        clock,
        accepted_projection.map(AcceptedProjection::Descriptor),
        processor,
        None,
    )
    .await
}

struct PreparedProjection {
    frozen_hold: Option<pioneer_crud::FrozenReadHold>,
    descriptor: pioneer_compaction::frozen::FrozenHistoryRef,
    accepted_scopes: BTreeSet<String>,
    source_epochs: std::collections::BTreeMap<String, u64>,
    expected_checkpoint: Option<String>,
    checkpoint: Option<String>,
    checkpoint_graphs: super::coverage::CheckpointGraphResolver,
}

#[cfg(test)]
#[derive(Default)]
struct PreparedTransferState {
    refreshed: Option<(String, Vec<pioneer_provider::ChatMessage>)>,
    refreshed_graph_units: Option<usize>,
    refreshed_graph_identity: Option<usize>,
    refreshed_work: Option<super::coverage::PreparationWorkSnapshot>,
    reused_work: Option<super::coverage::PreparationWorkSnapshot>,
    consumptions: usize,
    matches: usize,
    graph_matches: usize,
}

#[cfg(test)]
static PREPARED_TRANSFERS: std::sync::LazyLock<
    std::sync::Mutex<
        std::collections::HashMap<
            (usize, String, String),
            std::sync::Weak<std::sync::Mutex<PreparedTransferState>>,
        >,
    >,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
pub(crate) struct PreparedTransferObserver {
    key: (usize, String, String),
    state: Arc<std::sync::Mutex<PreparedTransferState>>,
}

#[cfg(test)]
impl PreparedTransferObserver {
    pub(crate) fn consumptions(&self) -> usize {
        self.state.lock().unwrap().consumptions
    }

    pub(crate) fn matches(&self) -> usize {
        self.state.lock().unwrap().matches
    }

    pub(crate) fn graph_matches(&self) -> usize {
        self.state.lock().unwrap().graph_matches
    }

    pub(crate) fn reused_work(&self) -> Option<super::coverage::PreparationWorkSnapshot> {
        self.state.lock().unwrap().reused_work
    }
}

#[cfg(test)]
impl Drop for PreparedTransferObserver {
    fn drop(&mut self) {
        PREPARED_TRANSFERS.lock().unwrap().remove(&self.key);
    }
}

#[cfg(test)]
pub(crate) fn observe_prepared_transfers(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
) -> PreparedTransferObserver {
    let key = (
        store.database_connection().runtime_identity(),
        workspace.to_owned(),
        thread.to_owned(),
    );
    let state = Arc::new(std::sync::Mutex::new(PreparedTransferState::default()));
    let previous = PREPARED_TRANSFERS
        .lock()
        .unwrap()
        .insert(key.clone(), Arc::downgrade(&state));
    assert!(
        previous.is_none(),
        "prepared transfer observer already installed"
    );
    PreparedTransferObserver { key, state }
}

#[cfg(test)]
fn observe_refreshed_projection(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    request: &ChatRequest,
    projection: &PreparedProjection,
) -> Result<()> {
    if let Some(state) = PREPARED_TRANSFERS
        .lock()
        .unwrap()
        .get(&(
            store.database_connection().runtime_identity(),
            workspace.to_owned(),
            thread.to_owned(),
        ))
        .and_then(std::sync::Weak::upgrade)
    {
        let mut state = state.lock().unwrap();
        state.refreshed = Some((
            serde_json::to_string(&projection.descriptor)?,
            request.messages.clone(),
        ));
        state.refreshed_graph_units = Some(projection.checkpoint_graphs.cached_graph_units());
        state.refreshed_graph_identity = Some(projection.checkpoint_graphs.test_identity());
        state.refreshed_work = super::coverage::preparation_work_snapshot(store, workspace);
    }
    Ok(())
}

#[cfg(test)]
fn observe_reused_projection(store: &CrudStore, workspace: &str, thread: &str) {
    let state = PREPARED_TRANSFERS
        .lock()
        .unwrap()
        .get(&(
            store.database_connection().runtime_identity(),
            workspace.to_owned(),
            thread.to_owned(),
        ))
        .and_then(std::sync::Weak::upgrade);
    let Some(state) = state else {
        return;
    };
    let current = super::coverage::preparation_work_snapshot(store, workspace);
    let mut state = state.lock().unwrap();
    state.reused_work = state.refreshed_work.zip(current).map(|(before, after)| {
        super::coverage::PreparationWorkSnapshot {
            edge_loads: after.edge_loads.saturating_sub(before.edge_loads),
            body_loads: after.body_loads.saturating_sub(before.body_loads),
            closure_builds: after.closure_builds.saturating_sub(before.closure_builds),
        }
    });
}

#[cfg(not(test))]
fn observe_reused_projection(_store: &CrudStore, _workspace: &str, _thread: &str) {}

#[cfg(not(test))]
fn observe_refreshed_projection(
    _store: &CrudStore,
    _workspace: &str,
    _thread: &str,
    _request: &ChatRequest,
    _projection: &PreparedProjection,
) -> Result<()> {
    Ok(())
}

#[cfg(test)]
fn observe_consumed_projection(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    request: &ChatRequest,
    projection: &PreparedProjection,
) -> Result<()> {
    if let Some(state) = PREPARED_TRANSFERS
        .lock()
        .unwrap()
        .get(&(
            store.database_connection().runtime_identity(),
            workspace.to_owned(),
            thread.to_owned(),
        ))
        .and_then(std::sync::Weak::upgrade)
    {
        let consumed = (
            serde_json::to_string(&projection.descriptor)?,
            request.messages.clone(),
        );
        let mut state = state.lock().unwrap();
        state.consumptions += 1;
        if state.refreshed.as_ref() == Some(&consumed) {
            state.matches += 1;
        }
        if state.refreshed_graph_identity == Some(projection.checkpoint_graphs.test_identity())
            && state.refreshed_graph_units
                == Some(projection.checkpoint_graphs.cached_graph_units())
            && state.refreshed_graph_units.is_some_and(|units| units > 0)
        {
            state.graph_matches += 1;
        }
    }
    Ok(())
}

#[cfg(not(test))]
fn observe_consumed_projection(
    _store: &CrudStore,
    _workspace: &str,
    _thread: &str,
    _request: &ChatRequest,
    _projection: &PreparedProjection,
) -> Result<()> {
    Ok(())
}

enum AcceptedProjection {
    #[cfg(test)]
    Descriptor(pioneer_compaction::frozen::FrozenHistoryRef),
    Prepared(PreparedProjection),
}

impl AcceptedProjection {
    fn descriptor(&self) -> &pioneer_compaction::frozen::FrozenHistoryRef {
        match self {
            #[cfg(test)]
            Self::Descriptor(descriptor) => descriptor,
            Self::Prepared(prepared) => &prepared.descriptor,
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn prepare_native_projection_with_prepared(
    store: &CrudStore,
    providers: &ProviderRegistry,
    settings: &CompactionSettings,
    context: &NativeContext,
    mut request: ChatRequest,
    measured: Option<NativeUsageMeasurement>,
    recovery: bool,
    observer: Arc<dyn CompactionObserver>,
    clock: Arc<dyn CompactionClock>,
    mut accepted_projection: Option<AcceptedProjection>,
    processor: Option<&crate::message::MessageProcessor>,
    foreground: Option<&ContextCompactionLease>,
) -> Result<NativePreparedRequest> {
    let workspace = context.workspace_id.as_str();
    let thread = context.thread_id.as_str();
    let owner = native_owner(workspace, thread);
    let now = clock.now_ms();
    let operation_deadline = context.recovery_deadline_ms;
    let preparation_deadline = now
        .saturating_add(pioneer_compaction::OPERATION_MILLIS)
        .min(operation_deadline.unwrap_or(u64::MAX));
    // Cover direct native media preparation through pinning, with the same
    // absolute deadline/cancellation as the rest of this operation.
    let _preview_activity = match processor {
        Some(processor) => Some(tokio::select! { biased;
            _ = context.cancellation.cancelled() => anyhow::bail!("native media preparation cancelled"),
            _ = clock.sleep_until(preparation_deadline) => anyhow::bail!("native media preparation deadline exceeded"),
            guard = processor.artifact_service.html_preview_activity_signaled() => guard,
        }),
        None => None,
    };
    if let Some(AcceptedProjection::Prepared(projection)) = &accepted_projection {
        observe_consumed_projection(store, workspace, thread, &request, projection)?;
    }
    // This deadline includes reader/writer queues and admission, not just LLM time.
    let prepared = async {
        let version = store
            .compaction_projection_version(workspace, thread)
            .await?;
        let (mut head, projection_checkpoint) = match &accepted_projection {
            Some(AcceptedProjection::Prepared(prepared)) => (
                prepared.expected_checkpoint.clone(),
                prepared.checkpoint.clone(),
            ),
            _ => {
                let head = store.compaction_head(&owner).await?;
                (head.clone(), head)
            }
        };
        let mut basis = if let Some(checkpoint) = &projection_checkpoint {
            store
                .compaction_checkpoint_source(workspace, thread, checkpoint)
                .await?
                .map(|_| checkpoint.clone())
        } else {
            None
        };
        let mut authorized = if accepted_projection.is_some() {
            let mut allowed = BTreeSet::from([thread.to_owned()]);
            allowed.extend(context.conversation_thread_id.iter().cloned());
            allowed
        } else {
            super::frozen::execution_history_scopes(
                &store,
                workspace,
                thread,
                &context.turn_id,
                context.conversation_thread_id.as_deref(),
            )
            .await?
        };
        if let Some(projection) = &accepted_projection {
            match projection {
                AcceptedProjection::Prepared(prepared) => {
                    authorized.extend(prepared.accepted_scopes.iter().cloned());
                }
                #[cfg(test)]
                AcceptedProjection::Descriptor(descriptor) => {
                    authorized.extend(
                        super::frozen::accepted_history_scopes(
                            &store,
                            workspace,
                            thread,
                            &serde_json::to_string(descriptor)?,
                        )
                        .await?,
                    );
                }
            }
        }
        let source_projection = if accepted_projection.is_some() {
            accepted_projection
                .as_ref()
                .map(|projection| projection.descriptor().clone())
        } else {
            store
                .compaction_task_basis_snapshot(workspace, thread, &context.turn_id)
                .await?
                .filter(|basis| !basis.history_json.trim_start().starts_with('['))
                .map(|basis| serde_json::from_str(&basis.history_json))
                .transpose()?
        };
        let source_epochs =
            if let Some(AcceptedProjection::Prepared(prepared)) = &accepted_projection {
                ensure!(
                    prepared
                        .source_epochs
                        .keys()
                        .eq(prepared.accepted_scopes.iter()),
                    "prepared projection scopes lost their captured epochs"
                );
                prepared.source_epochs.clone()
            } else {
                let mut source_epochs =
                    std::collections::BTreeMap::from([(thread.to_owned(), version)]);
                // The parent scope comes from the Gateway's accepted execution snapshot,
                // not model-provided text or an arbitrary source reference.
                for parent in authorized.iter().filter(|parent| parent.as_str() != thread) {
                    let parent_epoch = store
                        .compaction_projection_version(workspace, parent)
                        .await?;
                    source_epochs.insert(parent.clone(), parent_epoch);
                }
                source_epochs
            };
        let mut checkpoint_graphs = match &mut accepted_projection {
            Some(AcceptedProjection::Prepared(prepared)) => {
                std::mem::take(&mut prepared.checkpoint_graphs)
            }
            _ => super::coverage::CheckpointGraphResolver::default(),
        };
        super::origins::resolve_message_origin_locators(
            &store,
            workspace,
            thread,
            &context.turn_id,
            &authorized,
            &mut request.messages,
        )
        .await?;
        if let Some(basis) = &basis {
            let prepared_projection =
                matches!(&accepted_projection, Some(AcceptedProjection::Prepared(_)));
            super::checkpoint::project_checkpoint_with_resolver(
                &store,
                super::checkpoint::ProjectionContext {
                    workspace,
                    context_thread: thread,
                    source_thread: thread,
                    owner: &owner,
                    allowed: &authorized,
                    allow_historical_gaps: prepared_projection,
                },
                basis,
                &mut request.messages,
                &mut checkpoint_graphs,
            )
            .await?;
        }
        super::checkpoint::project_accepted_checkpoints_with_resolver(
            &store,
            workspace,
            thread,
            &authorized,
            &mut request.messages,
            &mut checkpoint_graphs,
        )
        .await?;
        super::history::normalize_task_input_copies_with_resolver(
            &store,
            workspace,
            &mut request.messages,
            &mut checkpoint_graphs,
        )
        .await?;
        super::origins::validate_message_origins(&store, workspace, &request.messages).await?;
        // Attached Task hooks have no conversation_thread_id either. Classify
        // this native execution by its durable Task turn, without opening input.
        // Completed-history preparation uses the separate conversation path.
        if matches!(&accepted_projection, Some(AcceptedProjection::Prepared(_)))
            && store
                .get_task_run_turn_by_turn(thread, &context.turn_id)
                .await?
                .is_none()
        {
            super::frozen::order_conversation_history(&store, workspace, &mut request.messages)
                .await?;
        } else {
            super::frozen::order_history_by_creation(&store, workspace, &mut request.messages)
                .await?;
        }
        // A foreground lease defers any new batch. Only a batch which was
        // already live can advance this head. Retain the pre-adapter input
        // for one re-budget in that case, before resolving media or tools.
        let mut retry = foreground
            .filter(|lease| lease.overlapped_batch())
            .map(|_| request.clone());
        loop {
            if request.messages.iter().any(|message| {
                message.content_parts.iter().any(|part| match part {
                    pioneer_provider::MessageContentPart::File { file } => {
                        file.artifact.is_some() || matches!(&file.source, pioneer_provider::AttachmentDataSource::Reference { reference } if reference.starts_with("pioneer-artifact:"))
                    }
                    pioneer_provider::MessageContentPart::Image { image } => {
                        image.artifact.is_some() || matches!(&image.source, pioneer_provider::AttachmentDataSource::Reference { reference } if reference.starts_with("pioneer-artifact:"))
                    }
                    pioneer_provider::MessageContentPart::Text { .. }
                    | pioneer_provider::MessageContentPart::Audio { .. }
                    | pioneer_provider::MessageContentPart::Video { .. } => false,
                })
            }) {
                let processor = processor.context(
                    "native historical artifacts require the authoritative Gateway resolver",
                )?;
                request.messages = processor
                    .materialize_historical_artifacts(workspace, request.messages)
                    .await?;
            }
            if matches!(&accepted_projection, Some(AcceptedProjection::Prepared(_))) {
                observe_reused_projection(store, workspace, thread);
            }
            request.service_mode = match context
                .context_budget
                .as_ref()
                .and_then(|budget| budget.service_mode.clone())
            {
                Some(plan) => Some(plan),
                None => Some(
                    pioneer_provider::catalog::service::capture_plan(
                        context.provider.as_ref(),
                        &request.model,
                        None,
                    )
                    .await?,
                ),
            };
            let budget = super::native_budget::effective(
                context.provider.as_ref(),
                &context.provider_instance,
                &request.model,
                context.context_budget.as_ref(),
                None,
            )
            .await?;
            let api_identity = format!(
                "{}:{}",
                context.provider.name(),
                context
                    .provider
                    .authority_fingerprint()
                    .unwrap_or("unbound")
            );
            // Freeze the adapter's media bytes and message positions once. The
            // text-only alternatives keep the same media estimates and authority.
            let mut candidates = Vec::new();
            for message in &mut request.messages {
                let Some((reference, check_dispatch)) =
                    thread_pages::take_fresh_reference(message)?
                else {
                    continue;
                };
                ensure!(
                    reference.workspace_id == workspace
                        && reference.thread_id == thread
                        && reference.turn_id == context.turn_id,
                    "thread page presentation crosses its execution scope"
                );
                if check_dispatch
                    && !super::thread_pages::recheck_pending_page(store, &reference, message)
                        .await?
                {
                    continue;
                }
                candidates.push((message.clone(), reference));
            }
            let confirmed_declarations = request.tool_declarations.clone();
            let materialized = context.provider.prepare_input_budget(request).await?;
            let media = materialized.media;
            let mut prepared = materialized.request;
            let uses_declarations = prepared.tool_declarations.is_some();
            let mut replacements = Vec::new();
            for (candidate, reference) in candidates {
                let Some((index, message)) = prepared
                    .messages
                    .iter()
                    .enumerate()
                    .find(|(_, message)| thread_pages::same_result(message, &candidate))
                else {
                    continue;
                };
                // Preview follow-ups may have moved this result. Only its text
                // changes, so every materialized media index remains valid.
                let pointer = thread_pages::pointer_content(&reference);
                let size =
                    pioneer_compaction::estimator::json_string_content_size(&message.content)
                        .utf16_units;
                let pointer_size =
                    pioneer_compaction::estimator::json_string_content_size(&pointer).utf16_units;
                if size > pointer_size {
                    replacements.push((size - pointer_size, index, pointer, reference));
                }
            }
            let mut selected = Vec::new();
            let (full, mut receipt, input) = loop {
                let full = NativeRequestProjection::full(
                    prepared,
                    media.clone(),
                    budget.clone(),
                    recovery,
                )?;
                let receipt = NativeInputReceipt::for_request(
                    &full.request,
                    &context.provider_instance,
                    &api_identity,
                    version,
                    basis.clone(),
                )?;
                let input = receipt.calibrated_estimate(
                    full.estimated_input_tokens,
                    &full.message_input_tokens,
                    measured.as_ref(),
                )?;
                if budget.fits_estimate(input, full.output_reserve, recovery) {
                    break (full, receipt, input);
                }
                let result_reader = "threads_tools_result_read";
                let can_read = match full.request.tool_choice.as_ref() {
                    Some(pioneer_provider::ToolChoice::None) => false,
                    Some(pioneer_provider::ToolChoice::Tool { name }) => name == result_reader,
                    _ => full
                        .request
                        .tools
                        .iter()
                        .flatten()
                        .any(|tool| tool.name == result_reader),
                };
                if !can_read {
                    break (full, receipt, input);
                }
                let measured_prefix = measured
                    .as_ref()
                    .and_then(|measurement| receipt.measured_prefix_len(measurement));
                let Some((position, _)) = replacements
                    .iter()
                    .enumerate()
                    .filter_map(|(position, (units, index, ..))| {
                        let saving =
                            full.text_replacement_saving(*index, *units, measured_prefix)?;
                        Some((position, (saving, std::cmp::Reverse(*index))))
                    })
                    .max_by_key(|(_, priority)| *priority)
                else {
                    break (full, receipt, input);
                };
                let (_, index, pointer, reference) = replacements.swap_remove(position);
                prepared = full.request;
                prepared.messages[index].content = pointer;
                if uses_declarations {
                    // The adapter already selected positional declarations. Only
                    // rebind their suffix; ordinary authority/schema fallback stays
                    // at the adapter and an invalid confirmed prefix still resets.
                    prepared.tool_declarations = Some(
                        pioneer_provider::tool_declarations::ToolDeclarations::reconcile(
                            confirmed_declarations.clone(),
                            &prepared.messages,
                            prepared.tools.as_deref().unwrap_or_default(),
                        )?,
                    );
                }
                selected.push(reference);
            };
            let message_tokens = &full.message_input_tokens;
            let input_capacity = estimated_input_capacity(&budget, full.output_reserve, false);
            receipt.remaining_input_tokens = Some(input_capacity.saturating_sub(input.total()));
            // Canonical tool results have already been bounded at their owner (or
            // rebuilt from the same durable source on restore). Preserve those
            // representations under pressure and let whole-round compaction fit
            // the history.
            let history_check = history_check_metadata(&full)?;
            if !recovery && budget.fits_estimate(input, full.output_reserve, false) {
                return Ok::<_, anyhow::Error>((
                    full.request,
                    receipt,
                    history_check,
                    None,
                    selected,
                ));
            }
            let _startup_compaction = pioneer_observability::turn_startup::current_stage(
                pioneer_observability::turn_startup::Stage::CompactionWork,
            );
            let effort = match full.request.reasoning {
                Some(pioneer_provider::ReasoningConfig::Effort(effort)) => {
                    Some(effort.as_str().to_owned())
                }
                Some(pioneer_provider::ReasoningConfig::Disabled) => Some("none".into()),
                None => None,
            };
            let current = ModelSelection {
                service_mode: context
                    .context_budget
                    .as_ref()
                    .and_then(|saved| saved.service_choice()),
                context_authority: context.context_budget.as_ref().and_then(|saved| {
                    saved.authority.as_deref().map(|authority| {
                        pioneer_provider::catalog::context_choice_authority(authority, &saved.model)
                    })
                }),
                context_window: context
                    .context_budget
                    .as_ref()
                    .map(|saved| saved.context_window),
                transport: Transport::Api,
                instance: context.provider_instance.clone(),
                model: full.request.model.clone(),
                effort,
            };
            let selection = context
                .summary_context
                .as_ref()
                .map(|saved| super::native_budget::summary_selection(saved, current.effort.clone()))
                .unwrap_or_else(|| {
                    effective_selection(&current, settings.selection.as_ref(), None).clone()
                });
            // Admission and the service must consume the same durable choice.
            let summary_settings = CompactionSettings {
                selection: Some(selection.clone()),
            };
            let summarizer = super::service::make_summarizer(
                providers,
                store,
                processor,
                workspace,
                thread,
                selection,
                None,
                context
                    .summary_context
                    .as_ref()
                    .map(|saved| &saved.budget)
                    .or_else(|| {
                        if settings.selection.is_none() {
                            context.context_budget.as_ref()
                        } else {
                            None
                        }
                    }),
            )
            .await?;
            let layout = NativeHistoryLayout::for_working_context(
                workspace,
                thread,
                &context.turn_id,
                &full.request.messages,
                message_tokens,
            )?;
            // Compaction changes the measured prefix; its replacement candidates
            // must use their local fixed framing, not reuse an old provider anchor.
            let fixed = full.fixed_input_tokens;
            let available = estimated_input_capacity(&budget, full.output_reserve, recovery)
                .saturating_sub(fixed);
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
                recovery,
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
                    recovery,
                    &format!("{owner}:{version}:{head:?}"),
                )
            })
            .map_err(|e| {
                anyhow::anyhow!("context has no fitting whole-round compaction plan: {e:?}")
            })?;
            // A new summary incorporates the old basis. Remove its old prompt slot
            // as part of the same replacement, even if the tail planner retained it.
            for (index, unit) in layout.units.iter().enumerate() {
                if unit.sources.iter().any(|s| {
                    s.scope == format!("checkpoint:{owner}") && basis.as_ref() == Some(&s.id)
                }) {
                    if !plan.compact.contains(&index) {
                        plan.compact.push(index);
                    }
                    plan.retain.retain(|i| *i != index);
                }
            }
            plan.compact.sort_unstable();
            plan.coverage_domain = coverage_domain_for(&layout.units, &plan.compact);
            plan.coverage = plan
                .compact
                .iter()
                .flat_map(|i| layout.units[*i].sources.clone())
                .collect();
            super::admission::fit_checkpoint_replay_aliases(
                &store,
                workspace,
                thread,
                &context.turn_id,
                source_projection.as_ref(),
                &layout,
                &mut plan,
                &budget,
                full.output_reserve,
                fixed,
                goal,
                recovery,
                basis.as_deref(),
            )
            .await?;
            let indexes: BTreeSet<_> = plan
                .compact
                .iter()
                .flat_map(|i| layout.message_indexes[*i].iter().copied())
                .collect();
            let first = *indexes
                .first()
                .ok_or_else(|| anyhow::anyhow!("empty native compaction plan"))?;
            let (manifest, mut prepared_history) =
                super::model_history::prepare_manifest(&full.request.messages, &layout, &plan)?;
            if let Some(lease) = foreground.filter(|_| retry.is_some()) {
                lease
                    .before_write(coordination::Work {
                        head: head.as_deref(),
                        basis: basis.as_deref(),
                        selection: effective_selection(
                            &current,
                            summary_settings.selection.as_ref(),
                            None,
                        ),
                        mode: plan.mode,
                        manifest: &manifest,
                    })
                    .await?;
                let latest = store.compaction_head(&owner).await?;
                if latest != head {
                    request = retry
                        .take()
                        .context("native checkpoint advanced outside the coordinated batch")?;
                    let id = latest.context("native checkpoint disappeared during preparation")?;
                    super::checkpoint::adopt_publication(
                        store,
                        workspace,
                        thread,
                        &authorized,
                        &id,
                        &mut request.messages,
                        &mut checkpoint_graphs,
                    )
                    .await?;
                    basis = Some(id.clone());
                    head = Some(id);
                    continue;
                }
            }
            drop(retry);
            let projection = NativeRequestProjection::new(
                full.request.clone(),
                indexes,
                media,
                budget,
                recovery,
            )?;
            let snapshot = admission::admit_operation_for_check(
                &store,
                workspace,
                thread,
                &summary_settings,
                &current,
                None,
                summarizer.as_ref(),
                PreparedOperation {
                    owner: owner.clone(),
                    execution_turn: context.turn_id.clone(),
                    user_initiated: true,
                    source_projection,
                    expected_checkpoint: head,
                    summary_basis: basis,
                    operation_deadline_ms: operation_deadline,
                    projection_version: version,
                    source_epochs,
                    plan,
                    manifest,
                    target_identity: receipt.target_fingerprint()?,
                    target_tokens: goal,
                },
                clock.now_ms(),
                None,
                &mut prepared_history,
            )
            .await?;
            break Ok((
                full.request,
                receipt,
                history_check,
                Some((
                    snapshot,
                    summarizer,
                    projection,
                    first,
                    input_capacity,
                    prepared_history.page.take_verified(),
                )),
                selected,
            ));
        }
    };
    let (request, receipt, history_check, operation, selected) = tokio::select! { biased;
        _ = context.cancellation.cancelled() => anyhow::bail!("native context preparation cancelled"),
        _ = clock.sleep_until(preparation_deadline) => anyhow::bail!("native context preparation deadline exceeded"),
        prepared = prepared => prepared?,
    };
    // Admission has transferred the hold to the durable running operation.
    // No frozen byte read follows for the saved request; provider await must
    // not keep a temporary pin alive.
    if let Some(AcceptedProjection::Prepared(projection)) = &mut accepted_projection {
        drop(projection.frozen_hold.take());
    }
    let persist_presentations = |request: &ChatRequest| {
        // Only commit pointers that survived preparation. The compacted
        // round's complete source remains available to history and readers.
        let references = selected
            .iter()
            .filter(|reference| {
                let pointer = thread_pages::pointer_content(reference);
                request.messages.iter().any(|message| {
                    thread_pages::is_thread_reader(message) && message.content == pointer
                })
            })
            .collect::<Vec<_>>();
        async move {
            for reference in references {
                thread_pages::persist_presentation(context, reference).await?;
            }
            Ok::<_, anyhow::Error>(())
        }
    };
    let Some((snapshot, summarizer, projection, summary_index, input_capacity, page)) = operation
    else {
        tokio::select! { biased;
            _ = context.cancellation.cancelled() => anyhow::bail!("thread page presentation cancelled"),
            _ = clock.sleep_until(preparation_deadline) => anyhow::bail!("thread page presentation deadline exceeded"),
            result = persist_presentations(&request) => result?,
        }
        return Ok(NativePreparedRequest {
            request,
            receipt,
            history_check,
        });
    };
    let checkpoint_is_working_context =
        snapshot.plan.coverage_domain == CoverageDomain::WorkingContext;
    let request_deadline = preparation_deadline.min(snapshot.admission.deadline_ms);
    let runner = CompactionRunner::new(
        store.clone(),
        workspace.into(),
        thread.into(),
        snapshot,
        summarizer,
        Arc::new(NativeRequestTarget(projection.clone())),
        observer,
        clock.clone(),
    )
    .with_prepared_page(page)
    .with_execution_turn(context.turn_id.clone());
    let execution = tokio::select! { biased;
        _ = clock.sleep_until(request_deadline) => CompactionExit::Reconcile(FailureKind::Deadline),
        result = runner.run(context.cancellation.clone()) => result?,
    };
    let outcome = match execution {
        CompactionExit::Reconcile(reason) => runner.reconcile(reason).await?,
        outcome => outcome,
    };
    let CompactionExit::Applied(id) = outcome else {
        anyhow::bail!("native context compaction did not apply: {outcome:?}");
    };
    // Publishing the checkpoint does not grant a new budget to re-read and
    // materialize the main request. A late Stop/deadline keeps the checkpoint
    // durable, but prevents a new provider call.
    let materialize = async {
        let checkpoint = store
            .compaction_checkpoint(&id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("applied summary missing"))?;
        let source = store
            .compaction_checkpoint_source(workspace, thread, &id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("applied summary was invalidated"))?;
        let mut evaluated = projection.evaluate(&checkpoint.summary)?;
        ensure!(
            evaluated.fits,
            "applied summary no longer fits complete native request"
        );
        evaluated.request.messages[summary_index].provenance = Some(MessageProvenance {
            logical_turn_id: None,
            workspace_id: workspace.into(),
            thread_id: thread.into(),
            context_thread: None,
            unit_id: format!("checkpoint:{owner}:{id}"),
            sources: vec![MessageSourceRef {
                scope: source.scope,
                id: source.id,
                version: source.version,
            }],
            source_aliases: vec![],
            ambiguous_input_aliases: vec![],
            complete: true,
            protected_input: false,
            inherited: checkpoint_is_working_context,
        });
        let mut receipt = NativeInputReceipt::for_request(
            &evaluated.request,
            &context.provider_instance,
            &receipt.identity.api_format,
            checkpoint.projection_version,
            Some(id),
        )?;
        receipt.remaining_input_tokens =
            Some(input_capacity.saturating_sub(evaluated.estimated_input_tokens));
        let history_check = history_check_metadata(&evaluated)?;
        persist_presentations(&evaluated.request).await?;
        Ok(NativePreparedRequest {
            request: evaluated.request,
            receipt,
            history_check,
        })
    };
    tokio::select! { biased;
        _ = context.cancellation.cancelled() => anyhow::bail!("native context preparation cancelled after checkpoint"),
        _ = clock.sleep_until(request_deadline) => anyhow::bail!("native context preparation deadline exceeded after checkpoint"),
        result = materialize => result,
    }
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare_native_projection_from_history(
    store: &CrudStore,
    providers: &ProviderRegistry,
    settings: &CompactionSettings,
    context: &NativeContext,
    request: ChatRequest,
    prepared: super::frozen::PreparedHistory,
    observer: Arc<dyn CompactionObserver>,
    clock: Arc<dyn CompactionClock>,
) -> Result<NativePreparedRequest> {
    let super::frozen::PreparedHistory {
        frozen_hold,
        descriptor,
        messages: _,
        accepted_scopes,
        source_epochs,
        expected_checkpoint,
        checkpoint,
        checkpoint_graphs,
        ..
    } = prepared;
    prepare_native_projection_with_prepared(
        store,
        providers,
        settings,
        context,
        request,
        None,
        false,
        observer,
        clock,
        Some(AcceptedProjection::Prepared(PreparedProjection {
            frozen_hold,
            descriptor,
            accepted_scopes,
            source_epochs,
            expected_checkpoint,
            checkpoint,
            checkpoint_graphs,
        })),
        None,
        None,
    )
    .await
}

/// Gateway owns settings, durable source projection and service transports.
/// The agent loop owns this controller's per-turn/background future.
pub(crate) struct GatewayNativeContextController {
    processor: std::sync::Weak<crate::message::MessageProcessor>,
}
impl GatewayNativeContextController {
    pub(crate) fn new(processor: std::sync::Weak<crate::message::MessageProcessor>) -> Self {
        Self { processor }
    }
    fn observer(
        &self,
        context: &NativeContext,
        lifecycle_store: &CrudStore,
    ) -> Arc<dyn CompactionObserver> {
        Arc::new(HubCompactionObserver {
            processor: self.processor.clone(),
            hub: context.events.clone(),
            lifecycle_store: lifecycle_store.clone(),
            workspace: context.workspace_id.clone(),
            thread: context.thread_id.clone(),
            turn: context.turn_id.clone(),
        })
    }
}
#[async_trait]
impl pioneer_agent::compaction::controller::NativeContextController
    for GatewayNativeContextController
{
    async fn stop(&self, context: &NativeContext) -> Result<()> {
        let processor = self
            .processor
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("context owner stopped"))?;
        processor
            .crud_store
            .compaction_stop_execution(
                &context.workspace_id,
                &context.thread_id,
                &native_owner(&context.workspace_id, &context.thread_id),
                &context.turn_id,
            )
            .await?;
        processor
            .stop_completed_history_check(
                &context.workspace_id,
                &context.thread_id,
                &context.turn_id,
            )
            .await;
        Ok(())
    }

    async fn prepare(
        &self,
        context: &NativeContext,
        request: ChatRequest,
        measurement: Option<NativeUsageMeasurement>,
        recovery: bool,
    ) -> Result<NativePreparedRequest> {
        let processor = self
            .processor
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("context owner stopped"))?;
        let history_store = crate::message::ordinary_history_store(processor.crud_store.as_ref());
        let clock = processor.compaction_clock.clone();
        let deadline = clock
            .now_ms()
            .saturating_add(pioneer_compaction::OPERATION_MILLIS)
            .min(context.recovery_deadline_ms.unwrap_or(u64::MAX));
        let startup_wait = pioneer_observability::turn_startup::stage(
            &context.turn_id,
            pioneer_observability::turn_startup::Stage::CompactionWait,
        );
        let _conversation_lease = tokio::select! { biased;
            _ = context.cancellation.cancelled() => anyhow::bail!("native context preparation cancelled"),
            _ = clock.sleep_until(deadline) => anyhow::bail!("native context preparation deadline exceeded"),
            result = processor.acquire_composer_history_priority(&history_store, &context.workspace_id, &context.thread_id, &context.turn_id, &context.cancellation) => result?,
        };
        let lease = tokio::select! { biased;
            _ = context.cancellation.cancelled() => anyhow::bail!("native context preparation cancelled"),
            _ = clock.sleep_until(deadline) => anyhow::bail!("native context preparation deadline exceeded"),
            result = processor.compaction_coordinator.acquire(
                &context.workspace_id, &context.thread_id,
                super::ContextWorkPriority::Foreground, &context.cancellation,
            ) => result?.ok_or_else(|| anyhow::anyhow!("native context owner unavailable"))?,
        };
        drop(startup_wait);
        let refresh = refresh_native_history(&processor, &history_store, context, request);
        let (request, projection) = tokio::select! { biased;
            _ = context.cancellation.cancelled() => anyhow::bail!("native context preparation cancelled"),
            _ = clock.sleep_until(deadline) => anyhow::bail!("native context preparation deadline exceeded"),
            result = refresh => result?,
        };
        #[cfg(test)]
        processor
            .wait_at_completed_history_preparation_barrier("__native_history_captured__")
            .await;
        let mut context = context.clone();
        if context
            .context_budget
            .as_ref()
            .is_none_or(|budget| budget.service_mode.is_none())
        {
            let saved = processor
                .crud_store
                .get_turn_execution_security_snapshot(&context.turn_id)
                .await?;
            if let Some(record) = saved {
                if record
                    .snapshot
                    .native_context
                    .as_ref()
                    .is_none_or(|budget| budget.service_mode.is_none())
                {
                    let budget = if let Some(budget) = record.snapshot.native_context.clone() {
                        budget
                    } else {
                        super::native_budget::capture(
                            context.provider.as_ref(),
                            &context.provider_instance,
                            &request.model,
                            None,
                        )
                        .await?
                    };
                    let summary = if record.snapshot.native_context.is_some() {
                        record.snapshot.native_summary.clone()
                    } else {
                        super::native_budget::capture_summary_legacy(
                            &processor,
                            &context.workspace_id,
                            &budget,
                        )
                        .await?
                    };
                    let (budget, summary) = super::native_budget::legacy_modes(
                        &processor,
                        &context.workspace_id,
                        budget,
                        summary,
                    )
                    .await?;
                    processor
                        .crud_store
                        .pin_turn_native_context(
                            &context.workspace_id,
                            &context.turn_id,
                            &budget,
                            summary.as_ref(),
                        )
                        .await?;
                }
                let saved = processor
                    .crud_store
                    .get_turn_execution_security_snapshot(&context.turn_id)
                    .await?
                    .context("Native execution context snapshot disappeared")?
                    .snapshot;
                context.context_budget = saved.native_context;
                context.summary_context = saved.native_summary;
                ensure!(
                    context.context_budget.is_some(),
                    "Native execution context could not be pinned"
                );
            }
        }
        context.recovery_deadline_ms = Some(deadline);
        context.cancellation = lease.cancellation();
        let settings = processor.compaction_settings_for_workspace(&context.workspace_id)?;
        let prepared = prepare_native_projection_with_prepared(
            &history_store,
            processor.provider_registry().as_ref(),
            &settings,
            &context,
            request,
            measurement,
            recovery,
            self.observer(&context, &history_store),
            clock,
            Some(AcceptedProjection::Prepared(projection)),
            Some(&processor),
            Some(&lease),
        )
        .await?;
        // Registration is part of foreground preparation: a provider call can
        // only begin after this durable, idempotent intent exists. The worker
        // still gates execution on the turn's durable completed status.
        processor
            .enqueue_native_history_check(&context, &prepared, settings, deadline)
            .await?;
        Ok(prepared)
    }
}

/// Refresh completed history while retaining the current execution's exact
/// input and unfinished tool rounds. Published checkpoints remain atomic while
/// their saved coverage identifies current-turn units already summarized.
async fn refresh_native_history(
    processor: &crate::message::MessageProcessor,
    store: &CrudStore,
    context: &NativeContext,
    mut request: ChatRequest,
) -> Result<(ChatRequest, PreparedProjection)> {
    let prepared = processor
        .capture_running_context_basis_prepared(
            store,
            &context.workspace_id,
            &context.thread_id,
            &context.turn_id,
            Some(&context.turn_id),
        )
        .await?;
    let super::frozen::PreparedHistory {
        frozen_hold,
        descriptor,
        messages: mut history,
        linked_context,
        accepted_scopes: allowed,
        source_epochs,
        expected_checkpoint,
        checkpoint,
        mut checkpoint_graphs,
        ..
    } = prepared;
    let is_current = |thread: &str, scope: &str| {
        thread == context.thread_id
            && scope.split_once(':').is_some_and(|(kind, turn)| {
                turn == context.turn_id
                    && matches!(
                        kind,
                        "input"
                            | "event"
                            | "context"
                            | "item"
                            | "pending-input"
                            | "pending-turn-input-projection"
                            | "pending-runtime-context"
                            | "pending-assistant"
                            | "pending-tool"
                            | "pending-item"
                    )
            })
    };
    for message in request.messages {
        let Some(origin) = &message.provenance else {
            // Current runtime instructions without canonical history provenance
            // remain protected by the request planner.
            history.push(message);
            continue;
        };
        let checkpoint = origin
            .sources
            .iter()
            .find(|source| source.scope.starts_with("checkpoint:"));
        if let Some(checkpoint) = checkpoint {
            let source = SourceRef {
                scope: checkpoint.scope.clone(),
                id: checkpoint.id.clone(),
                version: checkpoint.version.clone(),
            };
            let leaves = checkpoint_graphs
                .resolve(&store, &context.workspace_id, Some(&allowed), &source)
                .await?
                .ok_or_else(|| anyhow::anyhow!("checkpoint root is unavailable"))?
                .leaves
                .clone();
            if leaves
                .iter()
                .any(|leaf| is_current(&leaf.thread, &leaf.source.scope))
            {
                let already_present = history.iter().any(|existing| {
                    existing.provenance.as_ref().is_some_and(|origin| {
                        origin.sources.iter().any(|candidate| {
                            candidate.scope == checkpoint.scope
                                && candidate.id == checkpoint.id
                                && candidate.version == checkpoint.version
                        })
                    })
                });
                if !already_present {
                    history.push(message);
                }
            }
            continue;
        }
        let mut message = message;
        let origin = message
            .provenance
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("current history lost provenance"))?;
        if origin
            .sources
            .iter()
            .any(|source| is_current(&origin.thread_id, &source.scope))
        {
            ensure!(
                origin
                    .sources
                    .iter()
                    .all(|source| is_current(&origin.thread_id, &source.scope)),
                "history unit crosses the current execution boundary"
            );
            if origin.sources.iter().any(|source| {
                source.scope.starts_with("input:")
                    || source.scope.starts_with("pending-input:")
                    || source.scope.starts_with("pending-turn-input-projection:")
            }) {
                origin.protected_input = true;
            }
            history.push(message);
        }
    }
    if let Some(reference) = linked_context {
        history.insert(0, reference);
    }
    request.messages = history;
    let projection = PreparedProjection {
        frozen_hold,
        descriptor,
        accepted_scopes: allowed,
        source_epochs,
        expected_checkpoint,
        checkpoint,
        checkpoint_graphs,
    };
    observe_refreshed_projection(
        store,
        &context.workspace_id,
        &context.thread_id,
        &request,
        &projection,
    )?;
    Ok((request, projection))
}

/// Completed canonical history replaces conversational messages, while the
/// target request retains its system instructions and all non-message fields.
#[cfg(test)]
fn replace_completed_history(
    request: &mut ChatRequest,
    messages: Vec<pioneer_provider::ChatMessage>,
) {
    request
        .messages
        .retain(|message| message.role == pioneer_provider::Role::System);
    request.messages.extend(messages);
}

#[cfg(test)]
mod completed_request_tests {
    use super::*;
    use pioneer_compaction::ModelBudget;
    use pioneer_provider::ChatMessage;

    #[test]
    fn completed_history_keeps_system_instructions_in_full_request_budget() {
        let instructions = "Required runtime instruction. ".repeat(500);
        let mut request = ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "fixture".into(),
            messages: vec![
                ChatMessage::system(instructions.clone()),
                ChatMessage::user("pending input"),
            ],
            temperature: None,
            max_tokens: Some(512),
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        };
        replace_completed_history(
            &mut request,
            vec![
                ChatMessage::user("accepted input"),
                ChatMessage::assistant("completed answer"),
            ],
        );
        assert_eq!(request.messages.len(), 3);
        assert_eq!(request.messages[0].content, instructions);
        assert_eq!(request.messages[1].content, "accepted input");
        let budget = ModelBudget::new(Some(2048), None, Some(512));
        let complete =
            NativeRequestProjection::full(request.clone(), vec![], budget.clone(), false).unwrap();
        assert!(
            !complete.fits,
            "system instructions must participate in the post-turn budget"
        );
        request.messages.remove(0);
        assert!(
            NativeRequestProjection::full(request, vec![], budget, false)
                .unwrap()
                .fits
        );
    }
}
