//! Bounded service execution for a previously admitted working-context operation.
//! The native/CLI request preparers own selection and target materialization.
mod admission;
mod background_history;
mod checkpoint;
mod compatible;
mod coordination;
pub(crate) use coordination::{
    ContextCompactionCoordinator, ContextCompactionLease, ContextWorkPriority,
};
mod coverage;
#[cfg(test)]
pub(crate) use coverage::{CheckpointGraphResolver, observe_preparation_work};
mod delivered;
pub(crate) mod frozen;
mod history;
#[cfg(test)]
pub(crate) use history::load_exact_line_history;
#[cfg(test)]
pub(crate) use history::pause_selected_turn_load;
pub(crate) use history::provider_round_aliases;
pub(crate) mod legacy_task_notices;
mod native;
pub(crate) mod native_budget;
mod origins;
pub(crate) mod thread_pages;
#[cfg(test)]
pub(crate) use origins::resolve_message_origins;
mod service;
pub(crate) use service::apply_cli_usage;
#[cfg(test)]
pub(crate) use service::finish_cli_summary;
mod shared;
#[cfg(test)]
pub(crate) mod test_support;
mod tool_outcomes;
mod transfer;
mod working_items;
pub(crate) use admission::{PreparedOperation, admit_operation};
pub(crate) use background_history::{HistoryCheckDeadline, prepare_completed_history_owned};
#[cfg(test)]
pub(crate) use background_history::{
    observe_completed_history_preflight, prepare_completed_history,
};
#[cfg(test)]
pub(crate) use history::{event_message, load_line_history, load_task_line_history};
use pioneer_compaction::runner::{
    TRANSFER_SOURCE_TEXT_PROJECTION_VERSION, WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION,
};
#[cfg(test)]
pub(crate) fn legacy_event_message(
    event: pioneer_crud::CanonicalTurnEventPayload,
) -> anyhow::Result<Option<pioneer_provider::ChatMessage>> {
    history::legacy_event_message(event)
}
#[cfg(test)]
pub(crate) use native::observe_prepared_transfers;
pub(crate) use native::{GatewayNativeContextController, native_owner};
pub(crate) use tool_outcomes::{
    recover_undelivered_shell_outcome, retained_shell_outcome, retained_tool_policy,
};

use anyhow::{Result, ensure};
use async_trait::async_trait;
use pioneer_compaction::runner::{
    AttemptPurpose, COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION, FailureDiagnostic, FailureKind,
    PORTABLE_CONTEXT_SOURCE_TEXT_PROJECTION_VERSION,
    PORTABLE_TASK_BASIS_SOURCE_TEXT_PROJECTION_VERSION, RunnerAction, RunnerPhase, RunnerState,
    SourceCursor,
};
use pioneer_compaction::summary::{
    ReferenceMaterial, Summarizer, SummaryInput, SummaryPart, SummaryRequest,
    validate_summary_classified,
};
use pioneer_compaction::{Checkpoint, OperationSnapshot, SourceRef};
use pioneer_crud::{
    CrudStore,
    compaction::{CHECKPOINT_SOURCE_LIMIT, CanonicalFragment, CommitOutcome, SOURCE_PAGE_ROWS},
};
use pioneer_protocol::{
    AgentDurableEvent, ItemCompletedNotification, ItemStartedNotification, SystemEventLevel,
    TurnItemType,
};
use pioneer_runtime_events::ExecutionEventHub;
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio_util::sync::CancellationToken;

/// Shared settings can carry a Native service choice. CLI-owned compaction,
/// including its API summarizer, retains its previous selection/wire identity.
pub(crate) fn isolate_cli_summary_service_modes(
    current: &mut pioneer_compaction::ModelSelection,
    settings: &mut pioneer_compaction::CompactionSettings,
    cli_override: &mut Option<pioneer_compaction::ModelSelection>,
) {
    if current.transport != pioneer_compaction::Transport::Api {
        current.service_mode = None;
        for selection in settings.selection.iter_mut().chain(cli_override.iter_mut()) {
            selection.service_mode = None;
        }
    }
}

#[async_trait]
pub(crate) trait CompactionClock: Send + Sync {
    fn now_ms(&self) -> u64;
    async fn sleep_until(&self, deadline_ms: u64);
}
pub(crate) struct SystemCompactionClock {
    epoch: u64,
    start: tokio::time::Instant,
}
impl Default for SystemCompactionClock {
    fn default() -> Self {
        Self {
            epoch: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .min(u64::MAX as u128) as u64,
            start: tokio::time::Instant::now(),
        }
    }
}
#[async_trait]
impl CompactionClock for SystemCompactionClock {
    fn now_ms(&self) -> u64 {
        self.epoch
            .saturating_add(self.start.elapsed().as_millis().min(u64::MAX as u128) as u64)
    }
    async fn sleep_until(&self, deadline_ms: u64) {
        tokio::time::sleep(Duration::from_millis(
            deadline_ms.saturating_sub(self.now_ms()),
        ))
        .await;
    }
}

/// Must rematerialize the complete target request with the proposed summary.
/// A valid summary alone cannot approve the working-context switch.
#[async_trait]
pub(crate) trait CompactionTarget: Send + Sync {
    async fn fits(&self, summary: &str) -> Result<bool>;
}
pub(crate) struct NativeRequestTarget(
    pub pioneer_agent::compaction::request::NativeRequestProjection,
);
#[async_trait]
impl CompactionTarget for NativeRequestTarget {
    async fn fits(&self, summary: &str) -> Result<bool> {
        Ok(self.0.evaluate(summary)?.fits)
    }
}

#[async_trait]
pub(crate) trait CompactionObserver: Send + Sync {
    async fn started(&self, operation: &str, state: &RunnerState) -> Result<()>;
    fn heartbeat(&self, operation: &str);
    async fn terminal(&self, operation: &str, state: &RunnerState) -> Result<()>;
}

/// Reuses the existing context-compaction timeline item for all portions/retries.
pub(crate) struct HubCompactionObserver {
    pub hub: Arc<ExecutionEventHub>,
    pub processor: std::sync::Weak<crate::message::MessageProcessor>,
    pub lifecycle_store: CrudStore,
    pub workspace: String,
    pub thread: String,
    pub turn: String,
}
impl HubCompactionObserver {
    pub(crate) fn item(
        operation: &str,
        state: &RunnerState,
        terminal: bool,
    ) -> pioneer_protocol::TurnItem {
        let completed = matches!(state.phase, RunnerPhase::Applied { .. });
        let (status, message, level) = if !terminal {
            (
                "started",
                "Context compaction started",
                SystemEventLevel::Info,
            )
        } else if completed {
            (
                "completed",
                "Context compaction completed",
                SystemEventLevel::Info,
            )
        } else if matches!(
            state.phase,
            RunnerPhase::Failed {
                kind: FailureKind::Cancelled
            }
        ) {
            (
                "cancelled",
                "Context compaction cancelled",
                SystemEventLevel::Info,
            )
        } else {
            (
                "failed",
                "Context compaction failed",
                SystemEventLevel::Error,
            )
        };
        crate::cli_runtime::projector::context_compaction_item(
            &format!("compaction:{operation}"),
            level,
            message,
            status,
            Some(
                &serde_json::json!({"operationId":operation,"attempts":state.attempts,"retries":state.retries,"corrections":state.corrections,"diagnostic":state.diagnostic}),
            ),
        )
    }
}
#[async_trait]
impl CompactionObserver for HubCompactionObserver {
    async fn started(&self, operation: &str, state: &RunnerState) -> Result<()> {
        self.processor
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("compaction lifecycle owner stopped"))?
            .publish_compaction_lifecycle(
                &self.lifecycle_store,
                operation,
                state.generation,
                AgentDurableEvent::ItemStarted {
                    notification: ItemStartedNotification {
                        workspace_id: self.workspace.clone(),
                        thread_id: self.thread.clone(),
                        turn_id: self.turn.clone(),
                        item: Self::item(operation, state, false),
                    },
                },
            )
            .await?;
        Ok(())
    }
    fn heartbeat(&self, operation: &str) {
        self.hub.publish_heartbeat(
            self.workspace.clone(),
            self.thread.clone(),
            self.turn.clone(),
            format!("compaction:{operation}"),
            TurnItemType::SystemEvent,
        );
    }
    async fn terminal(&self, operation: &str, state: &RunnerState) -> Result<()> {
        self.processor
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("compaction lifecycle owner stopped"))?
            .publish_compaction_lifecycle(
                &self.lifecycle_store,
                operation,
                state.generation,
                AgentDurableEvent::ItemCompleted {
                    notification: ItemCompletedNotification {
                        workspace_id: self.workspace.clone(),
                        thread_id: self.thread.clone(),
                        turn_id: self.turn.clone(),
                        item: Self::item(operation, state, true),
                    },
                },
            )
            .await?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CompactionExit {
    Applied(String),
    /// The durable runner owns the next call. Release the background batch
    /// and return its wake time to the root history scheduler.
    Deferred {
        due: u64,
        diagnostic: Option<FailureDiagnostic>,
    },
    Failed(FailureKind),
    /// A deadline/Stop raced work. The owner must inspect durable operation/head
    /// state before reporting a commit outcome or attempting any continuation.
    Reconcile(FailureKind),
}
struct Portion {
    request: SummaryRequest,
    cursor: SourceCursor,
    source_text_projection_version: u32,
    completed: Vec<SourceRef>,
    final_portion: bool,
}

const RUNNER_FRAGMENT_CHARACTERS: u64 = 16_384;
const RUNNER_INDEX_STRIDE: u64 = 1_024;

fn historical_source_model_payload(
    source: &SourceRef,
    payload: String,
    projection_version: u32,
) -> Result<String> {
    if projection_version == 0 {
        return Ok(payload);
    }
    if projection_version >= PORTABLE_CONTEXT_SOURCE_TEXT_PROJECTION_VERSION
        && source.scope.starts_with("context:")
    {
        return Ok(pioneer_provider::history::portable_history_payload(
            &payload,
        ));
    }
    if projection_version >= PORTABLE_TASK_BASIS_SOURCE_TEXT_PROJECTION_VERSION
        && source.scope.starts_with("task-basis:")
    {
        return pioneer_provider::history::portable_task_basis_payload(&payload);
    }
    ensure!(
        projection_version == pioneer_protocol::HISTORICAL_COMMAND_LLM_PROJECTION_VERSION
            || projection_version == PORTABLE_CONTEXT_SOURCE_TEXT_PROJECTION_VERSION
            || projection_version == PORTABLE_TASK_BASIS_SOURCE_TEXT_PROJECTION_VERSION
            || projection_version == COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION
            || projection_version == TRANSFER_SOURCE_TEXT_PROJECTION_VERSION
            || projection_version == WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION,
        "unsupported historical source text projection"
    );
    if source.scope.starts_with("item:") {
        let Ok(item) = serde_json::from_str::<pioneer_protocol::TurnItem>(&payload) else {
            return Ok(payload);
        };
        return Ok(working_items::command_json(&item)?.unwrap_or(payload));
    }
    if source.scope.starts_with("event:") {
        let Ok(event) = serde_json::from_str::<pioneer_crud::CanonicalTurnEventPayload>(&payload)
        else {
            return Ok(payload);
        };
        return Ok(history::historical_command_event_json(&event)?.unwrap_or(payload));
    }
    Ok(payload)
}

fn source_text_projection_for_cursor(state: &RunnerState, _source: &SourceRef) -> u32 {
    if state.cursor.character > 0 {
        state.source_text_projection_version
    } else {
        projection_for_next_source(state)
    }
}

// Resuming a pre-v6 operation must preserve its text, including at a unit
// boundary where the character offset alone would not distinguish versions.
fn projection_for_next_source(state: &RunnerState) -> u32 {
    if state.source_text_projection_version >= WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION {
        state.source_text_projection_version
    } else if state.reduction.is_some() {
        TRANSFER_SOURCE_TEXT_PROJECTION_VERSION
    } else {
        COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION
    }
}

struct IndexedPayload {
    text: String,
    characters: u64,
    checkpoints: Vec<(u64, usize)>,
}

impl IndexedPayload {
    fn new(text: String) -> Self {
        let mut checkpoints = vec![(0, 0)];
        let mut characters = 0_u64;
        for (byte, _) in text.char_indices() {
            if characters > 0 && characters.is_multiple_of(RUNNER_INDEX_STRIDE) {
                checkpoints.push((characters, byte));
            }
            characters += 1;
        }
        Self {
            text,
            characters,
            checkpoints,
        }
    }

    fn fragment(&self, source: &SourceRef, character_offset: u64) -> Result<CanonicalFragment> {
        ensure!(
            character_offset <= self.characters,
            "source offset is past end"
        );
        let checkpoint = self
            .checkpoints
            .partition_point(|(character, _)| *character <= character_offset)
            .saturating_sub(1);
        let (mut character, base_byte) = self.checkpoints[checkpoint];
        let mut start_byte = base_byte;
        for (relative, value) in self.text[base_byte..].char_indices() {
            if character == character_offset {
                start_byte = base_byte + relative;
                break;
            }
            character += 1;
            start_byte = base_byte + relative + value.len_utf8();
        }
        let mut end_byte = start_byte;
        let mut taken = 0_u64;
        for (relative, value) in self.text[start_byte..].char_indices() {
            if taken == RUNNER_FRAGMENT_CHARACTERS {
                break;
            }
            end_byte = start_byte + relative + value.len_utf8();
            taken += 1;
        }
        let end = character_offset.saturating_add(taken);
        Ok(CanonicalFragment {
            reference: source.clone(),
            text: self.text[start_byte..end_byte].to_owned(),
            next_character: (end < self.characters).then_some(end),
        })
    }
}

struct ActivePayload {
    thread: String,
    source: SourceRef,
    projection_version: u32,
    payload: Arc<IndexedPayload>,
}

#[derive(Clone)]
struct ReferenceExcerpt {
    thread: String,
    source: SourceRef,
    text: String,
    summary_units: u64,
}

struct BackgroundPublication<'a> {
    gate: Arc<coordination::Publication>,
    processor: &'a crate::message::MessageProcessor,
    authorization: Option<u64>,
    check_cursor: Option<&'a std::sync::OnceLock<SourceCursor>>,
}

impl BackgroundPublication<'_> {
    async fn current(&self) -> Result<bool> {
        if self.gate.displaced() {
            return Ok(false);
        }
        match self.authorization {
            Some(revision) => {
                Ok(self.processor.initialize_authorization_generation().await? == revision)
            }
            None => Ok(true),
        }
    }
}

pub(crate) struct CompactionRunner {
    store: CrudStore,
    workspace: String,
    snapshot: OperationSnapshot,
    execution_turn: Option<String>,
    summarizer: Arc<dyn Summarizer>,
    target: Arc<dyn CompactionTarget>,
    observer: Arc<dyn CompactionObserver>,
    clock: Arc<dyn CompactionClock>,
    // Operation-local and revision-keyed. Only the active full object is kept;
    // reference-only material is retained as bounded excerpts.
    summary_lease: tokio::sync::Mutex<Option<pioneer_crud::compaction::SummaryTicket>>,
    active_payload: tokio::sync::Mutex<Option<ActivePayload>>,
    reference_excerpts: tokio::sync::OnceCell<Vec<ReferenceExcerpt>>,
    #[cfg(test)]
    active_payload_loads: std::sync::atomic::AtomicUsize,
}
impl CompactionRunner {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        store: CrudStore,
        workspace: String,
        _thread: String,
        snapshot: OperationSnapshot,
        summarizer: Arc<dyn Summarizer>,
        target: Arc<dyn CompactionTarget>,
        observer: Arc<dyn CompactionObserver>,
        clock: Arc<dyn CompactionClock>,
    ) -> Self {
        Self {
            store,
            workspace,
            snapshot,
            execution_turn: None,
            summarizer,
            target,
            observer,
            clock,
            summary_lease: tokio::sync::Mutex::new(None),
            active_payload: tokio::sync::Mutex::new(None),
            reference_excerpts: tokio::sync::OnceCell::new(),
            #[cfg(test)]
            active_payload_loads: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    pub fn with_execution_turn(mut self, turn: String) -> Self {
        self.execution_turn = Some(turn);
        self
    }

    fn ensure_execution(&self, record: &pioneer_crud::compaction::OperationRecord) -> Result<()> {
        ensure!(
            record.deadline_ms == i64::try_from(self.snapshot.admission.deadline_ms)?
                && self
                    .execution_turn
                    .as_ref()
                    .is_none_or(|turn| record.execution_turn.as_ref() == Some(turn)),
            "compaction execution superseded"
        );
        Ok(())
    }

    #[cfg(test)]
    async fn active_payload_fragment(
        &self,
        thread: &str,
        source: &SourceRef,
        character_offset: u64,
    ) -> Result<CanonicalFragment> {
        self.active_payload_fragment_with_projection(
            thread,
            source,
            character_offset,
            pioneer_protocol::HISTORICAL_COMMAND_LLM_PROJECTION_VERSION,
        )
        .await
    }

    #[cfg(test)]
    async fn active_payload_fragment_with_projection(
        &self,
        thread: &str,
        source: &SourceRef,
        character_offset: u64,
        projection_version: u32,
    ) -> Result<CanonicalFragment> {
        self.active_payload_window(
            thread,
            source,
            character_offset,
            projection_version,
            &[],
            SourceCursor::default(),
        )
        .await
    }

    /// Rebuild one source at a time. The owner is the manifest entry's
    /// thread, even when a descendant is driving this operation.
    async fn summary_source(
        &self,
        thread: &str,
        source: &SourceRef,
        version: u32,
        window: Option<(&[pioneer_crud::compaction::ManifestEntry], SourceCursor)>,
    ) -> Result<String> {
        ensure!(
            version <= WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION,
            "unsupported source projection"
        );
        let current = version == WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION;
        let payload = if current && let Some(turn) = source.scope.strip_prefix("context:") {
            let (body, item) = self
                .store
                .compaction_context_payload(&self.workspace, thread, source)
                .await?
                .ok_or_else(|| anyhow::anyhow!("context source unavailable or stale"))?;
            if let Some(item) = item {
                let locator = working_items::result_reference(&self.workspace, thread, turn, &item);
                return working_items::summary_result(body, &locator);
            }
            body
        } else {
            self.store
                .compaction_reference_payload(&self.workspace, thread, source)
                .await?
                .ok_or_else(|| anyhow::anyhow!("source unavailable or stale"))?
        };
        // All decoding and rendering happens after the scoped read completes.
        let missing = || anyhow::anyhow!("compaction manifest contains non-model source");
        let (text, typed_event) = if current && source.scope.starts_with("event:") {
            // Inspect the envelope once. The projected text of a user or assistant
            // message may itself be valid event JSON, but it is never a tool call.
            let event = serde_json::from_str(&payload)?;
            let projection =
                pioneer_crud::canonical_event_model_projection_before_service_filter(&event);
            if !matches!(
                &projection,
                pioneer_crud::CanonicalEventModelProjection::Default
            ) || !working_items::is_tool_event(&event)
            {
                return event_model_payload(&event, projection, payload, version)?
                    .ok_or_else(missing);
            }
            (
                working_items::historical_command_event_json(&event)?.unwrap_or(payload),
                true,
            )
        } else {
            let typed = version == TRANSFER_SOURCE_TEXT_PROJECTION_VERSION
                && transfer::typed(source, &payload);
            let text =
                accepted_manifest_source_payload(source, payload, version)?.ok_or_else(missing)?;
            if current && source.scope.starts_with("item:") {
                return Ok(text);
            }
            (
                historical_source_model_payload(source, text, version)?,
                typed,
            )
        };
        if typed_event {
            let text = if let Some((neighbors, cur)) = window {
                transfer::render(self, thread, source, text, neighbors, cur).await?
            } else {
                text
            };
            return if current {
                working_items::summary_observation(text, true)
            } else {
                transfer::fold(text)
            };
        }
        Ok(text)
    }

    async fn active_payload_window(
        &self,
        thread: &str,
        source: &SourceRef,
        character_offset: u64,
        projection_version: u32,
        neighbors: &[pioneer_crud::compaction::ManifestEntry],
        cur: SourceCursor,
    ) -> Result<CanonicalFragment> {
        let cached = {
            let mut cache = self.active_payload.lock().await;
            if let Some(active) = cache.as_ref()
                && active.thread == thread
                && active.source == *source
                && active.projection_version == projection_version
            {
                Some(active.payload.clone())
            } else {
                // Release the previous decompressed object before the next DB
                // read can materialize another one.
                *cache = None;
                None
            }
        };
        let payload = match cached {
            Some(payload) => {
                ensure!(
                    self.store
                        .compaction_references_current(
                            &self.workspace,
                            thread,
                            std::slice::from_ref(source),
                        )
                        .await?,
                    "source unavailable or stale"
                );
                payload
            }
            None => {
                let text = self
                    .summary_source(thread, source, projection_version, Some((neighbors, cur)))
                    .await?;
                #[cfg(test)]
                self.active_payload_loads
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let payload = Arc::new(IndexedPayload::new(text));
                *self.active_payload.lock().await = Some(ActivePayload {
                    thread: thread.to_owned(),
                    source: source.clone(),
                    projection_version,
                    payload: payload.clone(),
                });
                payload
            }
        };
        payload.fragment(source, character_offset)
    }

    #[cfg(test)]
    async fn reference_excerpts(&self) -> Result<&Vec<ReferenceExcerpt>> {
        self.reference_excerpts_for(COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION)
            .await
    }

    async fn reference_excerpts_for(&self, version: u32) -> Result<&Vec<ReferenceExcerpt>> {
        // Legacy references used commentary v4 even for v5 transfer runs.
        let version = if version >= WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION {
            version
        } else {
            COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION
        };
        self.reference_excerpts
            .get_or_try_init(|| async {
                let entries = self
                    .store
                    .compaction_manifest_page(&self.snapshot.id, true, 0, 0)
                    .await?;
                let mut excerpts = Vec::with_capacity(entries.len());
                for entry in entries {
                    let payload = self
                        .summary_source(&entry.thread_id, &entry.source, version, None)
                        .await?;
                    let mut characters = payload.chars();
                    let excerpt = characters
                        .by_ref()
                        .take(usize::try_from(RUNNER_FRAGMENT_CHARACTERS)?)
                        .collect::<String>();
                    let text = if characters.next().is_some() {
                        format!(
                            "{excerpt}\n[Reference-only excerpt; remaining source not included.]"
                        )
                    } else {
                        excerpt
                    };
                    let material = ReferenceMaterial {
                        source: entry.source,
                        text,
                    };
                    let summary_units = summary_component_units(&material)?;
                    excerpts.push(ReferenceExcerpt {
                        thread: entry.thread_id,
                        source: material.source,
                        text: material.text,
                        summary_units,
                    });
                    // `payload` is dropped here before the next reference is read.
                }
                Ok(excerpts)
            })
            .await
    }
    /// No provider, observer or source transformation runs while DB capacity is held.
    /// Dropping drive cancels queued DB work and the owned summarizer transport.
    pub async fn run(&self, cancel: CancellationToken) -> Result<CompactionExit> {
        self.run_coordinated(cancel, None).await
    }

    async fn run_coordinated(
        &self,
        cancel: CancellationToken,
        background: Option<BackgroundPublication<'_>>,
    ) -> Result<CompactionExit> {
        let result = {
            let work = self.drive(background);
            tokio::pin!(work);
            let mut heartbeat = tokio::time::interval(Duration::from_secs(5));
            loop {
                tokio::select! { biased;
                    _ = cancel.cancelled() => break Ok(CompactionExit::Reconcile(FailureKind::Cancelled)),
                    _ = self.clock.sleep_until(self.snapshot.admission.deadline_ms) => break Ok(CompactionExit::Reconcile(FailureKind::Deadline)),
                    result = &mut work => break result,
                    _ = heartbeat.tick() => self.observer.heartbeat(&self.snapshot.id),
                }
            }
        };
        // Drop drive (and its attempt future) before taking the adapter's
        // cleanup ownership. Joining is outside every database scope.
        let cleanup = self.summarizer.cleanup().await;
        self.release_summary(None).await;
        cleanup?;
        result
    }
    /// Read durable truth after an interrupted service future. This is an owned
    /// control-plane reconciliation, never a new service attempt or deadline.
    /// Completed operations can therefore be recovered after their 15 minutes.
    pub async fn reconcile(&self, reason: FailureKind) -> Result<CompactionExit> {
        ensure!(
            matches!(reason, FailureKind::Cancelled | FailureKind::Deadline),
            "invalid reconciliation reason"
        );
        let reason = if self
            .store
            .compaction_execution_cancelled(&self.snapshot.id)
            .await?
        {
            FailureKind::Cancelled
        } else {
            reason
        };
        let (status, outcome) = if reason == FailureKind::Cancelled {
            ("cancelled", "cancelled")
        } else {
            ("failed", "deadline")
        };
        self.store
            .compaction_finish_execution(
                &self.snapshot.id,
                self.execution_turn.as_deref(),
                self.snapshot.admission.deadline_ms,
                status,
                outcome,
            )
            .await?;
        // The caller may have dropped run itself on its enclosing deadline.
        // Settle its ticket even if the transport cleanup reports an error.
        let cleanup = self.summarizer.cleanup().await;
        self.release_summary(None).await;
        cleanup?;
        let durable = self
            .store
            .compaction_operation(&self.snapshot.id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("operation missing during reconciliation"))?;
        self.ensure_execution(&durable)?;
        let state = self
            .store
            .compaction_reconcile_runner_state(&self.snapshot.id)
            .await?;
        if durable.status == "completed" {
            let state = state.ok_or_else(|| anyhow::anyhow!("completed state missing"))?;
            let RunnerPhase::Applied { checkpoint } = &state.phase else {
                anyhow::bail!("completed operation has no applied checkpoint")
            };
            if self
                .observer
                .terminal(&self.snapshot.id, &state)
                .await
                .is_err()
            {
                tracing::warn!("compaction terminal observer unavailable");
            }
            return Ok(CompactionExit::Applied(checkpoint.clone()));
        }
        let kind = if durable.status == "cancelled" {
            FailureKind::Cancelled
        } else if durable.outcome.as_deref() == Some("deadline") {
            FailureKind::Deadline
        } else if let Some(RunnerState {
            phase: RunnerPhase::Failed { kind },
            ..
        }) = &state
        {
            kind.clone()
        } else {
            FailureKind::Permanent
        };
        if let Some(state) = state {
            if self
                .observer
                .terminal(&self.snapshot.id, &state)
                .await
                .is_err()
            {
                tracing::warn!("compaction terminal observer unavailable");
            }
        }
        Ok(CompactionExit::Failed(kind))
    }

    async fn drive(&self, background: Option<BackgroundPublication<'_>>) -> Result<CompactionExit> {
        let operation = &self.snapshot.id;
        let durable = self
            .store
            .compaction_operation(operation)
            .await?
            .ok_or_else(|| anyhow::anyhow!("compaction operation missing"))?;
        self.ensure_execution(&durable)?;
        let plan = self
            .store
            .compaction_runner_plan(operation)
            .await?
            .ok_or_else(|| anyhow::anyhow!("runner plan missing"))?;
        ensure!(
            plan.ready && plan.budget == self.summarizer.model_budget(),
            "runner model budget changed after admission"
        );
        let mut state = self
            .store
            .compaction_runner_state(operation)
            .await?
            .ok_or_else(|| anyhow::anyhow!("runner state missing"))?;
        let check_cursor = background.as_ref().and_then(|b| b.check_cursor);
        if let Some(cursor) = check_cursor {
            let _ = cursor.set(state.cursor);
        }
        let background_cli = check_cursor.is_some()
            && self.snapshot.admission.selection.transport != pioneer_compaction::Transport::Api;
        let transport_failure = |state: &RunnerState, retry_after_ms| {
            if background_cli {
                state.background_transport_failure(
                    self.clock.now_ms(),
                    background_history::cli_retry_delay(state.retries, retry_after_ms),
                )
            } else {
                self.attempt_failed(state, FailureKind::Transient, retry_after_ms)
            }
        };
        if !matches!(state.action(self.clock.now_ms()), RunnerAction::Terminal) {
            if self.observer.started(operation, &state).await.is_err() {
                tracing::warn!("compaction observer unavailable");
            }
        }
        loop {
            let durable = self
                .store
                .compaction_operation(operation)
                .await?
                .ok_or_else(|| anyhow::anyhow!("compaction operation missing"))?;
            self.ensure_execution(&durable)?;
            if durable.status == "completed" {
                if let Some(batch) = &background {
                    batch.gate.settled();
                }
                let applied = self
                    .store
                    .compaction_runner_state(operation)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("completed runner state missing"))?;
                let RunnerPhase::Applied { checkpoint } = &applied.phase else {
                    anyhow::bail!("completed operation has no applied runner checkpoint")
                };
                if self.observer.terminal(operation, &applied).await.is_err() {
                    tracing::warn!("compaction terminal observer unavailable");
                }
                return Ok(CompactionExit::Applied(checkpoint.clone()));
            }
            if durable.status != "running" {
                return self
                    .reconcile(if durable.status == "cancelled" {
                        FailureKind::Cancelled
                    } else {
                        FailureKind::Deadline
                    })
                    .await;
            }
            if self.store.compaction_execution_cancelled(operation).await? {
                state = self
                    .persist(&state, state.terminate(FailureKind::Cancelled)?, None)
                    .await?;
            }
            match state.action(self.clock.now_ms()) {
                RunnerAction::Expired => {
                    return Ok(CompactionExit::Reconcile(FailureKind::Deadline));
                }
                RunnerAction::Terminal => {
                    if self.observer.terminal(operation, &state).await.is_err() {
                        tracing::warn!("compaction terminal observer unavailable");
                    }
                    return Ok(match &state.phase {
                        RunnerPhase::Applied { checkpoint } => {
                            CompactionExit::Applied(checkpoint.clone())
                        }
                        RunnerPhase::Failed { kind } => CompactionExit::Failed(kind.clone()),
                        _ => unreachable!(),
                    });
                }
                RunnerAction::WaitUntil(deadline) => {
                    // A foreground request that needs this prefix must not
                    // queue behind a sleeping CLI. The runner's persisted
                    // Backoff phase is authoritative even after a crash.
                    if background_cli
                        && state.observation.as_ref().is_some_and(|observation| {
                            observation.failure == Some(FailureKind::Transient)
                        })
                    {
                        return Ok(CompactionExit::Deferred {
                            due: deadline,
                            diagnostic: state.diagnostic,
                        });
                    }
                    if let Some(batch) = &background {
                        tokio::select! { biased;
                            _ = batch.gate.displaced_signal() => return Ok(CompactionExit::Reconcile(FailureKind::Cancelled)),
                            _ = self.clock.sleep_until(deadline) => {}
                        }
                    } else {
                        self.clock.sleep_until(deadline).await;
                    }
                }
                RunnerAction::RecoverInterruptedAttempt => {
                    let next = transport_failure(&state, None)?;
                    state = self.persist(&state, next, None).await?;
                }
                RunnerAction::Prepare(purpose) => {
                    // A conflicting writer never interrupts an issued provider
                    // call. Persist its neutral result first, then yield before
                    // any additional work, including corrections or retries.
                    if let Some(batch) = &background
                        && !batch.current().await?
                    {
                        return Ok(CompactionExit::Reconcile(FailureKind::Cancelled));
                    }
                    // Corrections consume only the saved summary. Raw source
                    // freshness matters when preparing another raw portion.
                    if purpose == AttemptPurpose::Portion
                        && !self
                            .store
                            .compaction_manifest_sources_current(operation)
                            .await?
                    {
                        state = self
                            .persist(
                                &state,
                                Self::diagnose(
                                    state.terminate(FailureKind::Permanent)?,
                                    FailureDiagnostic::new(
                                        "source_validation",
                                        "source_revision_changed",
                                        "History projection changed after admission",
                                    ),
                                ),
                                None,
                            )
                            .await?;
                        continue;
                    }
                    let mut portion = match self.portion(&state, purpose).await {
                        Ok(portion) => portion,
                        Err(error) => {
                            let capacity = error.downcast_ref::<SummaryInputCapacity>().is_some();
                            let (kind, code, explanation) = if capacity {
                                (
                                    FailureKind::InputOverflow,
                                    "summary_input_capacity",
                                    "Summary input cannot be reduced further while retaining checkpoint and source progress",
                                )
                            } else {
                                (
                                    FailureKind::Permanent,
                                    "source_preparation_failed",
                                    "Could not prepare the next portion from admitted source revisions",
                                )
                            };
                            state = self
                                .persist(
                                    &state,
                                    Self::diagnose(
                                        state.terminate(kind)?,
                                        FailureDiagnostic::new(
                                            "portion_preparation",
                                            code,
                                            explanation,
                                        ),
                                    ),
                                    None,
                                )
                                .await?;
                            continue;
                        }
                    };
                    // Pick the portion using the original framing. The retry
                    // instructions fit inside that framing and leave the input intact.
                    portion.request.retry_feedback = state.retry_feedback;
                    let prepared = self
                        .prepare_shared(&state, purpose, &mut portion, plan.reference_count)
                        .await?;
                    if let Some(batch) = &background
                        && !batch.current().await?
                    {
                        return Ok(CompactionExit::Reconcile(FailureKind::Cancelled));
                    }
                    let mut claimed = state.claim(self.clock.now_ms())?;
                    claimed.observation = Some(pioneer_compaction::runner::AttemptObservation {
                        number: claimed.attempts,
                        started_ms: self.clock.now_ms(),
                        finished_ms: None,
                        estimated_input_tokens: self.summarizer.input_tokens(&portion.request)?,
                        output_cap: portion.request.output_cap,
                        input_tokens: None,
                        output_tokens: None,
                        completion: None,
                        failure: None,
                        diagnostic: None,
                    });
                    state = self.persist(&state, claimed, None).await?;
                    let RunnerPhase::Attempt { deadline_ms, .. } = state.phase else {
                        unreachable!()
                    };
                    let mut result = if let Some(completion) = prepared.reuse {
                        Some(Ok(completion))
                    } else {
                        let remaining = {
                            let ticket = self.summary_lease.lock().await;
                            ticket.as_ref().map(|t| {
                                t.until_ms
                                    .saturating_sub(chrono::Utc::now().timestamp_millis())
                                    .saturating_sub(10_000)
                                    .max(0) as u64
                            })
                        };
                        tokio::select! { biased;
                            _=tokio::time::sleep(Duration::from_millis(remaining.unwrap_or(pioneer_compaction::ATTEMPT_MILLIS))), if remaining.is_some()=>None,
                            _=self.clock.sleep_until(deadline_ms)=>None,
                            result=self.summarizer.summarize(portion.request.clone())=>Some(result),
                        }
                    };
                    // No validation/publication/retry can get ahead of the
                    // previous service process and transport being released.
                    if let Err(failure) = self.summarizer.cleanup().await {
                        // Preserve the original failure when cleanup also fails.
                        if !matches!(result, Some(Err(_))) {
                            result = Some(Err(failure));
                        }
                    }
                    if !matches!(result, Some(Ok(_))) {
                        self.release_summary(None).await;
                    }
                    match result {
                        None => {
                            state = self
                                .persist(
                                    &state,
                                    Self::diagnose(
                                        transport_failure(&state, None)?,
                                        FailureDiagnostic::new(
                                            "summarization",
                                            "attempt_deadline",
                                            "Summary attempt exceeded its deadline",
                                        ),
                                    ),
                                    None,
                                )
                                .await?;
                        }
                        Some(Err(failure)) => {
                            let next = if failure.kind == FailureKind::Transient
                                || (background_cli && failure.code == service::CLI_INTERRUPTED)
                            {
                                transport_failure(&state, failure.retry_after_ms)?
                            } else {
                                self.attempt_failed(&state, failure.kind, failure.retry_after_ms)?
                            };
                            state = self
                                .persist(
                                    &state,
                                    Self::diagnose(
                                        next,
                                        failure.diagnostic.unwrap_or_else(|| {
                                            FailureDiagnostic::new(
                                                "summarization",
                                                failure.code,
                                                "Summarizer rejected the request",
                                            )
                                        }),
                                    ),
                                    None,
                                )
                                .await?;
                        }
                        Some(Ok(completion)) => {
                            if let Some(observation) = &mut state.observation {
                                observation.finished_ms = Some(self.clock.now_ms());
                                observation.completion = Some(completion.kind);
                                observation.input_tokens = completion.input_tokens;
                                observation.output_tokens = completion.output_tokens;
                            }
                            let summary = match validate_summary_classified(
                                &completion,
                                portion.request.output_cap,
                            ) {
                                Ok(text) => text,
                                Err(reason) => {
                                    let mut next = Self::diagnose(
                                        self.attempt_failed(
                                            &state,
                                            FailureKind::InvalidCompletion,
                                            None,
                                        )?,
                                        FailureDiagnostic::new(
                                            "summary_validation",
                                            "invalid_completion",
                                            &reason.diagnostic_explanation(),
                                        ),
                                    );
                                    self.release_summary(None).await;
                                    next.retry_feedback = reason.retry_feedback();
                                    state = self.persist(&state, next, None).await?;
                                    continue;
                                }
                            };
                            let checkpoint = Checkpoint {
                                id: format!("{}:summary:{}", operation, state.attempts),
                                operation_id: operation.clone(),
                                owner: self.snapshot.owner.clone(),
                                previous: state.previous_checkpoint.clone(),
                                coverage: portion.completed,
                                summary,
                                selection: self.snapshot.admission.selection.clone(),
                                projection_version: self.snapshot.projection_version,
                                format_version: 1,
                            };
                            let mut next = state.candidate(
                                state.attempts,
                                checkpoint.id.clone(),
                                portion.cursor,
                                portion.final_portion,
                                self.clock.now_ms(),
                            )?;
                            // No digest or intermediate ID needs to survive a final
                            // candidate. Corrections only read that candidate's text.
                            next.reduction = if portion.final_portion {
                                None
                            } else {
                                prepared.reduction
                            };
                            next.source_text_projection_version =
                                portion.source_text_projection_version;
                            state = self.persist(&state, next, Some(&checkpoint)).await?;
                            self.release_summary(Some(&checkpoint)).await;
                        }
                    }
                }
                RunnerAction::ValidateCandidate {
                    checkpoint,
                    final_portion,
                } => {
                    let candidate = self
                        .store
                        .compaction_checkpoint(&checkpoint)
                        .await?
                        .ok_or_else(|| anyhow::anyhow!("candidate missing"))?;
                    let fits = final_portion && self.target.fits(&candidate.summary).await?;
                    state = self
                        .persist(&state, state.candidate_checked(fits)?, None)
                        .await?;
                }
                RunnerAction::Commit(checkpoint) => {
                    // Serialize only the final CAS against a conflicting
                    // foreground admission. No provider work or observer awaits
                    // run inside this boundary.
                    let publishing = if let Some(batch) = &background {
                        if !batch.current().await? {
                            return Ok(CompactionExit::Reconcile(FailureKind::Cancelled));
                        }
                        let Some(guard) = batch.gate.enter().await else {
                            return Ok(CompactionExit::Reconcile(FailureKind::Cancelled));
                        };
                        Some(guard)
                    } else {
                        None
                    };
                    let committed = self
                        .store
                        .compaction_apply_runner(
                            operation,
                            &state,
                            self.snapshot.expected_checkpoint.as_deref(),
                        )
                        .await?;
                    drop(publishing);
                    match committed {
                        CommitOutcome::Applied | CommitOutcome::AlreadyApplied => {
                            if let Some(batch) = &background {
                                // The CAS is durable. A matching reader need not
                                // wait for terminal events or service cleanup.
                                batch.gate.settled();
                            }
                            let applied = state.applied(&checkpoint)?;
                            // Observer failures cannot roll back or regenerate a committed summary.
                            if self.observer.terminal(operation, &applied).await.is_err() {
                                tracing::warn!("compaction terminal observer unavailable");
                            }
                            return Ok(CompactionExit::Applied(checkpoint));
                        }
                        CommitOutcome::Cancelled => {
                            return Ok(CompactionExit::Reconcile(FailureKind::Cancelled));
                        }
                        CommitOutcome::Stale => {
                            state = self
                                .persist(&state, Self::diagnose(state.terminate(FailureKind::Permanent)?,
                                    FailureDiagnostic::new("checkpoint_commit", "checkpoint_stale", "Checkpoint was not applied: saved candidate, coverage, runner generation or context head no longer matches")), None)
                                .await?;
                        }
                    }
                }
            }
        }
    }
    fn attempt_failed(
        &self,
        state: &RunnerState,
        kind: FailureKind,
        retry_after_ms: Option<u64>,
    ) -> Result<RunnerState> {
        // Stable per-operation jitter follows the project's recovery pattern.
        // The resulting not_before time is persisted, so restart cannot redraw
        // a shorter wait or reset Retry-After and the operation deadline.
        let delay = if kind == FailureKind::Transient && state.retries < 2 {
            let base = [2_000_u64, 8_000][state.retries as usize];
            let hash = self
                .snapshot
                .id
                .bytes()
                .fold(state.retries as u64, |acc, byte| {
                    acc.wrapping_mul(131).wrapping_add(byte as u64)
                });
            Some((base + hash % (base / 8 + 1)).max(retry_after_ms.unwrap_or(0)))
        } else {
            retry_after_ms
        };
        state.attempt_failed(kind, self.clock.now_ms(), delay)
    }

    fn diagnose(mut state: RunnerState, diagnostic: FailureDiagnostic) -> RunnerState {
        // Post-summary validation failures belong to the operation, not to the
        // successful provider attempt. Failed calls retain their own diagnostic.
        if let Some(observation) = &mut state.observation
            && observation.failure.is_some()
        {
            observation.diagnostic = Some(diagnostic.clone());
        }
        state.diagnostic = Some(diagnostic);
        state
    }

    async fn persist(
        &self,
        previous: &RunnerState,
        next: RunnerState,
        candidate: Option<&Checkpoint>,
    ) -> Result<RunnerState> {
        ensure!(
            self.store
                .compaction_runner_transition(
                    &self.snapshot.id,
                    previous.generation,
                    &next,
                    candidate
                )
                .await?,
            "runner transition superseded or cancelled"
        );
        Ok(next)
    }
    fn request(&self, state: &RunnerState, previous_summary: String) -> SummaryRequest {
        SummaryRequest {
            selection: self.snapshot.admission.selection.clone(),
            output_cap: state.target_tokens,
            retry_feedback: None,
            input: SummaryInput {
                mode: self.snapshot.plan.mode,
                coverage_domain: self.snapshot.plan.coverage_domain,
                previous_summary,
                compact_units: vec![],
                reference_only: vec![],
                target_tokens: state.target_tokens,
            },
        }
    }
    fn portion_fits(&self, state: &RunnerState, tokens: u64, output: u64) -> bool {
        state
            .input_ceiling()
            .is_none_or(|ceiling| tokens <= ceiling)
            && self.summarizer.model_budget().fits(tokens, output, false)
    }
    async fn portion(&self, state: &RunnerState, purpose: AttemptPurpose) -> Result<Portion> {
        let neutral = state.reduction.is_some() && purpose == AttemptPurpose::Portion;
        if neutral && state.reduction.as_ref().is_some_and(|r| r.join) {
            return self.join_summaries(state).await;
        }
        let previous = if neutral && !state.reduction.as_ref().unwrap().continuing {
            String::new()
        } else if let Some(id) = &state.previous_checkpoint {
            self.store
                .compaction_checkpoint(id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("previous summary missing"))?
                .summary
        } else {
            String::new()
        };
        let mut request = self.request(state, previous);
        if purpose == AttemptPurpose::Correction {
            ensure!(
                self.portion_fits(
                    state,
                    self.summarizer.input_tokens(&request)?,
                    request.output_cap
                ),
                SummaryInputCapacity
            );
            return Ok(Portion {
                request,
                cursor: state.cursor,
                source_text_projection_version: state.source_text_projection_version,
                completed: vec![],
                final_portion: true,
            });
        }
        // Build bounded reference-only excerpts before materializing the active
        // full payload. They are reused across portions and retries.
        // Reference-only excerpts carry no cursor or coverage, so they can use
        // current portable-text rules while retaining accepted service bodies.
        let reference_excerpts = if neutral {
            request.input.coverage_domain = pioneer_compaction::CoverageDomain::WorkingContext;
            &[][..]
        } else {
            self.reference_excerpts_for(state.source_text_projection_version)
                .await?
                .as_slice()
        };
        let mut reference_scopes = BTreeMap::<&str, Vec<SourceRef>>::new();
        for excerpt in reference_excerpts {
            reference_scopes
                .entry(&excerpt.thread)
                .or_default()
                .push(excerpt.source.clone());
        }
        for (thread, references) in reference_scopes {
            ensure!(
                self.store
                    .compaction_references_current(&self.workspace, thread, &references)
                    .await?,
                "reference source unavailable or stale"
            );
        }
        let first = self
            .store
            .compaction_manifest_page(
                &self.snapshot.id,
                false,
                state.cursor.unit,
                state.cursor.source,
            )
            .await?;
        let mut window = first;
        let first = window
            .first()
            .ok_or_else(|| anyhow::anyhow!("no source progress available"))?;
        let mut source_text_projection_version =
            source_text_projection_for_cursor(state, &first.source);
        if first.source.scope.starts_with("checkpoint:")
            && Some(first.source.id.as_str()) == self.snapshot.expected_checkpoint.as_deref()
            && state.previous_checkpoint == self.snapshot.expected_checkpoint
        {
            request.input.previous_summary.clear();
        }
        // Reference-only bodies are optional context. They never acquire coverage.
        // Reserve a source fragment before adding them, so they cannot starve work.
        let initial = self
            .active_payload_window(
                &first.thread_id,
                &first.source,
                state.cursor.character,
                source_text_projection_version,
                &window,
                state.cursor,
            )
            .await?;
        let reserve_part = SummaryPart {
            sources: vec![first.source.clone()],
            unit: if neutral { 0 } else { first.unit },
            part: state.cursor.character,
            last_part: false,
            text: initial.text,
        };
        // Both native and CLI transports carry SummaryInput JSON in one JSON
        // string. Prepare fixed framing once, then add escaped component units
        // before rounding. No candidate serializes the accumulated prefix.
        let mut sizing = PortionSizing::new(self.summarizer.input_tokens(&request)?);
        let reserve_units = summary_component_units(&reserve_part)?;
        for excerpt in reference_excerpts {
            let units = excerpt
                .summary_units
                .saturating_add(u64::from(!request.input.reference_only.is_empty()));
            if self.portion_fits(
                state,
                sizing.with(units.saturating_add(reserve_units)),
                request.output_cap,
            ) {
                sizing.add(units);
                request.input.reference_only.push(ReferenceMaterial {
                    source: excerpt.source.clone(),
                    text: excerpt.text.clone(),
                });
            }
        }
        let mut cursor = state.cursor;
        let mut completed = Vec::new();
        // Save only positions at complete unit boundaries, not a full request
        // clone each time a unit finishes. Truncate once if the next unit fails.
        let mut boundary: Option<(usize, SourceCursor, u32, usize, bool)> = None;
        let origin = first.thread_id.clone();
        let base = if neutral { first.unit } else { 0 };
        let isolate_first = neutral && shared::isolate_first(&window);
        let mut pos = 0usize;
        for _ in 0..SOURCE_PAGE_ROWS {
            if pos + 1 >= window.len() && window.len() as u64 == SOURCE_PAGE_ROWS {
                window = self
                    .store
                    .compaction_manifest_page(&self.snapshot.id, false, cursor.unit, cursor.source)
                    .await?;
                pos = 0;
            }
            let page = &window[pos..];
            let Some(entry) = page.first() else { break };
            // Separate actor-local history at complete unit boundaries. A checkpoint
            // can be preceded or followed by different material in each actor.
            if neutral
                && boundary.is_some()
                && cursor.source == 0
                && cursor.character == 0
                && (entry.thread_id != origin
                    || isolate_first
                    || entry.source.scope.starts_with("checkpoint:"))
            {
                break;
            }
            let fragment = self
                .active_payload_window(
                    &entry.thread_id,
                    &entry.source,
                    cursor.character,
                    source_text_projection_version,
                    page,
                    cursor,
                )
                .await?;
            let next = page.get(1);
            let source_index = if entry.unit == cursor.unit {
                cursor.source
            } else {
                0
            };
            let finishes_unit = fragment.next_character.is_none()
                && next.is_none_or(|next| next.unit != entry.unit);
            let part = SummaryPart {
                sources: vec![entry.source.clone()],
                unit: entry.unit - base,
                part: cursor.character,
                last_part: finishes_unit,
                text: fragment.text,
            };
            let separator = u64::from(!request.input.compact_units.is_empty());
            let units = summary_component_units(&part)?.saturating_add(separator);
            if !self.portion_fits(state, sizing.with(units), request.output_cap) {
                if let Some((parts, saved_cursor, projection, covered, final_portion)) = boundary {
                    request.input.compact_units.truncate(parts);
                    completed.truncate(covered);
                    return Ok(Portion {
                        request,
                        cursor: saved_cursor,
                        source_text_projection_version: projection,
                        completed,
                        final_portion,
                    });
                }
                if !request.input.compact_units.is_empty() {
                    return Ok(Portion {
                        request,
                        cursor,
                        source_text_projection_version,
                        completed,
                        final_portion: false,
                    });
                }
                // A bounded source fragment can exceed the remaining capacity.
                // Its fixed metadata is prepared once and its text visited once;
                // double JSON escaping is accounted for without allocating
                // candidate strings or rescanning prefixes in a binary search.
                let mut partial = SummaryPart {
                    sources: part.sources.clone(),
                    unit: part.unit,
                    part: part.part,
                    text: String::new(),
                    last_part: false,
                };
                let fixed = summary_component_units(&partial)?.saturating_add(separator);
                let mut text_units = 0u64;
                let mut best = 0;
                let mut characters = 0u64;
                for (offset, ch) in part.text.char_indices() {
                    let candidate = text_units.saturating_add(summary_character_units(ch));
                    if !self.portion_fits(
                        state,
                        sizing.with(fixed.saturating_add(candidate)),
                        request.output_cap,
                    ) {
                        break;
                    }
                    text_units = candidate;
                    best = offset + ch.len_utf8();
                    characters += 1;
                }
                ensure!(best > 0, SummaryInputCapacity);
                partial.text = part.text[..best].to_owned();
                request.input.compact_units.push(partial);
                let character = cursor
                    .character
                    .checked_add(characters)
                    .ok_or_else(|| anyhow::anyhow!("source cursor overflow"))?;
                return Ok(Portion {
                    request,
                    cursor: SourceCursor {
                        unit: entry.unit,
                        source: source_index,
                        character,
                    },
                    source_text_projection_version,
                    completed,
                    final_portion: false,
                });
            }
            sizing.add(units);
            request.input.compact_units.push(part);
            if let Some(character) = fragment.next_character {
                cursor = SourceCursor {
                    unit: entry.unit,
                    source: source_index,
                    character,
                };
            } else {
                pos += 1;
                completed.push(entry.source.clone());
                ensure!(
                    completed.len() <= CHECKPOINT_SOURCE_LIMIT,
                    "portion coverage exceeds quantum"
                );
                cursor = match next {
                    Some(next) if next.unit == entry.unit => SourceCursor {
                        unit: entry.unit,
                        source: source_index
                            .checked_add(1)
                            .ok_or_else(|| anyhow::anyhow!("source index overflow"))?,
                        character: 0,
                    },
                    Some(next) => SourceCursor {
                        unit: next.unit,
                        source: 0,
                        character: 0,
                    },
                    None => SourceCursor {
                        unit: entry
                            .unit
                            .checked_add(1)
                            .ok_or_else(|| anyhow::anyhow!("unit cursor overflow"))?,
                        source: 0,
                        character: 0,
                    },
                };
                if next.is_some() {
                    source_text_projection_version = projection_for_next_source(state);
                }
                if finishes_unit {
                    boundary = Some((
                        request.input.compact_units.len(),
                        cursor,
                        source_text_projection_version,
                        completed.len(),
                        next.is_none(),
                    ));
                }
                if next.is_none() {
                    return Ok(Portion {
                        request,
                        cursor,
                        source_text_projection_version,
                        completed,
                        final_portion: true,
                    });
                }
            }
        }
        if let Some((parts, cursor, projection, covered, final_portion)) = boundary {
            request.input.compact_units.truncate(parts);
            completed.truncate(covered);
            return Ok(Portion {
                request,
                cursor,
                source_text_projection_version: projection,
                completed,
                final_portion,
            });
        }
        ensure!(
            !request.input.compact_units.is_empty(),
            "portion made no progress"
        );
        Ok(Portion {
            request,
            cursor,
            source_text_projection_version,
            completed,
            final_portion: false,
        })
    }
}

/// Largest local estimate admitted by the shared budget policy. Bounded numeric
/// inversion avoids a second copy of estimate-error/headroom/output rules.
pub(crate) fn estimated_input_capacity(
    budget: &pioneer_compaction::ModelBudget,
    output_reserve: u64,
    recovery: bool,
) -> u64 {
    let mut low = 0u64;
    let mut high = budget.context;
    while low < high {
        let middle = low + (high - low).div_ceil(2);
        if budget.fits(middle, output_reserve, recovery) {
            low = middle;
        } else {
            high = middle - 1;
        }
    }
    low
}

#[derive(Debug)]
struct SummaryInputCapacity;
impl std::fmt::Display for SummaryInputCapacity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("summary framing leaves no source capacity")
    }
}
impl std::error::Error for SummaryInputCapacity {}

/// The fixed frame is rounded once by the transport. Round the combined added
/// units upwards, so composing with that rounded base never undercounts its
/// full-frame estimate. The difference is at most one estimated token.
struct PortionSizing {
    fixed_tokens: u64,
    added_units: u64,
}
impl PortionSizing {
    fn new(fixed_tokens: u64) -> Self {
        Self {
            fixed_tokens,
            added_units: 0,
        }
    }
    fn with(&self, units: u64) -> u64 {
        let units = self.added_units.saturating_add(units);
        self.fixed_tokens.saturating_add(
            pioneer_compaction::estimator::tokens_from_utf16(units)
                .saturating_add(u64::from(units % 4 == 1)),
        )
    }
    fn add(&mut self, units: u64) {
        self.added_units = self.added_units.saturating_add(units);
    }
}
fn summary_component_units(value: &impl serde::Serialize) -> Result<u64> {
    Ok(
        pioneer_compaction::estimator::json_string_content_size(&serde_json::to_string(value)?)
            .utf16_units,
    )
}
/// One source character inside SummaryInput JSON inside the transport's JSON
/// string. This is JSON framing arithmetic, not a second token estimator.
fn summary_character_units(ch: char) -> u64 {
    match ch {
        '"' | '\\' => 4,
        '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 3,
        '\u{0}'..='\u{1f}' => 7,
        _ => ch.len_utf16() as u64,
    }
}

fn model_source_payload(source: &SourceRef, payload: String) -> Result<Option<String>> {
    model_source_payload_for_version(source, payload, COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION)
}

fn model_source_payload_for_version(
    source: &SourceRef,
    payload: String,
    projection_version: u32,
) -> Result<Option<String>> {
    source_model_payload(source, payload, projection_version, false)
}

// Membership was admitted before this runner started. Preserve the historical
// service-event representation (including character offsets) for that accepted
// work only. Payload/version authentication still precedes this transformation.
// New manifests and execution history continue to use the current filter.
fn accepted_manifest_source_payload(
    source: &SourceRef,
    payload: String,
    projection_version: u32,
) -> Result<Option<String>> {
    source_model_payload(source, payload, projection_version, true)
}

fn source_model_payload(
    source: &SourceRef,
    payload: String,
    projection_version: u32,
    accepted_manifest: bool,
) -> Result<Option<String>> {
    use pioneer_crud::CanonicalEventModelProjection as Projection;
    if source.scope.starts_with("event:") {
        let event: pioneer_crud::CanonicalTurnEventPayload = serde_json::from_str(&payload)?;
        let projection = if accepted_manifest {
            pioneer_crud::canonical_event_model_projection_before_service_filter(&event)
        } else {
            pioneer_crud::canonical_event_model_projection(&event)
        };
        return event_model_payload(&event, projection, payload, projection_version);
    }
    if source.scope.starts_with("item:") {
        let item: pioneer_protocol::TurnItem = serde_json::from_str(&payload)?;
        let projection = if accepted_manifest {
            pioneer_crud::canonical_item_model_projection_before_service_filter(&item)
        } else {
            pioneer_crud::canonical_item_model_projection(&item)
        };
        return Ok(match projection {
            Projection::Omit => None,
            Projection::Assistant(text) | Projection::User(text) => Some(text),
            Projection::Commentary(text) => Some(
                if projection_version >= COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION {
                    pioneer_crud::portable_commentary_text(&text)
                } else {
                    text
                },
            ),
            Projection::Input => anyhow::bail!("invalid item input model projection"),
            Projection::Default
                if accepted_manifest
                    && projection_version == WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION
                    && matches!(
                        &item,
                        pioneer_protocol::TurnItem::CommandExecution { .. }
                            | pioneer_protocol::TurnItem::DynamicToolCall { .. }
                    ) =>
            {
                let text = working_items::command_json(&item)?.unwrap_or(payload);
                Some(working_items::summary_observation(text, false)?)
            }
            Projection::Default => Some(payload),
        });
    }
    Ok(Some(payload))
}

fn event_model_payload(
    event: &pioneer_crud::CanonicalTurnEventPayload,
    projection: pioneer_crud::CanonicalEventModelProjection,
    payload: String,
    projection_version: u32,
) -> Result<Option<String>> {
    use pioneer_crud::CanonicalEventModelProjection as Projection;
    Ok(match projection {
        Projection::Omit => None,
        Projection::Assistant(text) | Projection::User(text) => Some(text),
        Projection::Commentary(text) => Some(
            if projection_version >= COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION {
                pioneer_crud::portable_commentary_text(&text)
            } else {
                text
            },
        ),
        Projection::Input => Some(match event {
            pioneer_crud::CanonicalTurnEventPayload::TurnStarted(value) => {
                model_input_payload(&value.input)?
            }
            pioneer_crud::CanonicalTurnEventPayload::TurnMessageEdited(value) => {
                model_input_payload(&value.input)?
            }
            _ => anyhow::bail!("invalid input event model projection"),
        }),
        Projection::Default => Some(payload),
    })
}

fn model_input_payload(inputs: &[pioneer_protocol::UserInput]) -> Result<String> {
    let message = history::input_message(inputs)?;
    if message.content_parts.is_empty() {
        return Ok(message.content);
    }
    // SummaryInput is text-only, so serialize only the model-visible input
    // body. Its typed attachment references and text share one representation
    // for compact, reference_only, fragmentation and their token estimates.
    Ok(serde_json::to_string(&serde_json::json!({
        "content": message.content,
        "content_parts": message.content_parts,
    }))?)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) fn load_test_catalog() {
    static READY: std::sync::Once = std::sync::Once::new();
    READY.call_once(|| {
        let directory = tempfile::tempdir().unwrap();
        // The Pi comparison fixture retains legacy negative router prices.
        // Restore a catalog generated from native source evidence instead.
        let source: pioneer_provider::catalog::generator::SourceSnapshot =
            serde_json::from_str(include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../provider/tests/fixtures/catalog/sources.json"
            )))
            .unwrap();
        let catalog = pioneer_provider::catalog::generator::generate(&source, true).unwrap();
        let saved = serde_json::json!({
            "version": 1,
            "updated_at": source.captured_at,
            "catalog": catalog,
        });
        std::fs::write(
            directory.path().join("catalog.json"),
            serde_json::to_vec(&saved).unwrap(),
        )
        .unwrap();
        pioneer_provider::catalog::runtime::restore_cached_catalog(directory.path()).unwrap();
    });
}
