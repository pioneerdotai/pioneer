//! Source-aware canonical line loading. All database reads release Maintenance
//! capacity before decoding. A shared fence can freeze several related lines.
use super::*;
use anyhow::Context;
use pioneer_observability::turn_startup::{Stage, Work, record_work, scope_current_stage};

use pioneer_agent::compaction::composition::{ExactInputClaims, ScopedHistorySource};
use pioneer_crud::{
    CanonicalTurnEventPayload as Event,
    compaction::{HistoryReadFence, PagedSource, SourceRecord},
};
use pioneer_provider::history::portable_history_message;
use pioneer_provider::{
    AttachmentArtifactContext, AttachmentDataSource, CanonicalProviderRoundEnvelope, ChatMessage,
    MessageAttachment, MessageContentPart, MessageProvenance, MessageSourceAlias, MessageSourceRef,
    Role,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[cfg(test)]
#[derive(Default)]
struct PayloadBatchStats {
    calls: std::sync::atomic::AtomicUsize,
    line_history_loads: std::sync::atomic::AtomicUsize,
    max_rows: std::sync::atomic::AtomicUsize,
    max_returned_raw_bytes: std::sync::atomic::AtomicUsize,
    current_raw_bytes: std::sync::atomic::AtomicUsize,
    peak_concurrent_raw_bytes: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct PayloadBatchStatsSnapshot {
    pub(crate) calls: usize,
    pub(crate) line_history_loads: usize,
    pub(crate) max_rows: usize,
    pub(crate) max_returned_raw_bytes: usize,
    pub(crate) current_raw_bytes: usize,
    pub(crate) peak_concurrent_raw_bytes: usize,
}

#[cfg(test)]
pub(super) struct RawPayloadLease {
    stats: Option<std::sync::Arc<PayloadBatchStats>>,
    bytes: usize,
}

#[cfg(test)]
impl Drop for RawPayloadLease {
    fn drop(&mut self) {
        if let Some(stats) = &self.stats {
            use std::sync::atomic::Ordering;
            stats
                .current_raw_bytes
                .fetch_sub(self.bytes, Ordering::SeqCst);
        }
    }
}

#[cfg(test)]
tokio::task_local! {
    static PAYLOAD_BATCH_STATS: std::sync::Arc<PayloadBatchStats>;
}

#[cfg(test)]
pub(super) async fn with_payload_batch_stats<F: std::future::Future>(
    future: F,
) -> (F::Output, PayloadBatchStatsSnapshot) {
    use std::sync::atomic::Ordering;
    let stats = std::sync::Arc::new(PayloadBatchStats::default());
    let output = PAYLOAD_BATCH_STATS.scope(stats.clone(), future).await;
    let snapshot = PayloadBatchStatsSnapshot {
        calls: stats.calls.load(Ordering::SeqCst),
        line_history_loads: stats.line_history_loads.load(Ordering::SeqCst),
        max_rows: stats.max_rows.load(Ordering::SeqCst),
        max_returned_raw_bytes: stats.max_returned_raw_bytes.load(Ordering::SeqCst),
        current_raw_bytes: stats.current_raw_bytes.load(Ordering::SeqCst),
        peak_concurrent_raw_bytes: stats.peak_concurrent_raw_bytes.load(Ordering::SeqCst),
    };
    (output, snapshot)
}

#[cfg(test)]
#[derive(Default)]
struct SelectedTurnLoadPauseState {
    selected: std::sync::Mutex<BTreeSet<String>>,
    payload_stats: std::sync::Mutex<Option<PayloadBatchStatsSnapshot>>,
    reached: std::sync::atomic::AtomicBool,
    released: std::sync::atomic::AtomicBool,
    reached_notify: tokio::sync::Notify,
    release_notify: tokio::sync::Notify,
}

#[cfg(test)]
type SelectedTurnLoadKey = (usize, String, String);

#[cfg(test)]
static SELECTED_TURN_LOAD_PAUSES: std::sync::LazyLock<
    std::sync::Mutex<
        std::collections::HashMap<SelectedTurnLoadKey, std::sync::Weak<SelectedTurnLoadPauseState>>,
    >,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
pub(crate) struct SelectedTurnLoadPause {
    key: SelectedTurnLoadKey,
    state: std::sync::Arc<SelectedTurnLoadPauseState>,
}

#[cfg(test)]
impl SelectedTurnLoadPause {
    pub(crate) async fn reached(&self) {
        loop {
            let notified = self.state.reached_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.reached_now() {
                return;
            }
            notified.await;
        }
    }

    pub(crate) fn reached_now(&self) -> bool {
        self.state.reached.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn selected(&self) -> BTreeSet<String> {
        self.state.selected.lock().unwrap().clone()
    }

    pub(crate) fn payload_stats(&self) -> Option<PayloadBatchStatsSnapshot> {
        *self.state.payload_stats.lock().unwrap()
    }

    pub(crate) fn release(&self) {
        self.state
            .released
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.state.release_notify.notify_waiters();
    }
}

#[cfg(test)]
impl Drop for SelectedTurnLoadPause {
    fn drop(&mut self) {
        self.release();
        SELECTED_TURN_LOAD_PAUSES.lock().unwrap().remove(&self.key);
    }
}

#[cfg(test)]
pub(crate) fn pause_selected_turn_load(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
) -> SelectedTurnLoadPause {
    let key = (
        store.database_connection().runtime_identity(),
        workspace.to_owned(),
        thread.to_owned(),
    );
    let state = std::sync::Arc::new(SelectedTurnLoadPauseState::default());
    assert!(
        SELECTED_TURN_LOAD_PAUSES
            .lock()
            .unwrap()
            .insert(key.clone(), std::sync::Arc::downgrade(&state))
            .is_none(),
        "selected-turn loader pause already installed"
    );
    SelectedTurnLoadPause { key, state }
}

#[cfg(test)]
async fn wait_if_selected_turn_load_paused(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turns: &BTreeSet<String>,
) -> Option<std::sync::Arc<SelectedTurnLoadPauseState>> {
    let key = (
        store.database_connection().runtime_identity(),
        workspace.to_owned(),
        thread.to_owned(),
    );
    let state = SELECTED_TURN_LOAD_PAUSES
        .lock()
        .unwrap()
        .get(&key)
        .and_then(std::sync::Weak::upgrade);
    if let Some(state) = state {
        *state.selected.lock().unwrap() = turns.clone();
        state
            .reached
            .store(true, std::sync::atomic::Ordering::SeqCst);
        state.reached_notify.notify_waiters();
        loop {
            let notified = state.release_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if state.released.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            notified.await;
        }
        return Some(state);
    }
    None
}

#[cfg(test)]
pub(super) fn observe_payload_batch(payloads: &[String]) -> RawPayloadLease {
    let bytes = payloads.iter().map(String::len).sum();
    let stats = PAYLOAD_BATCH_STATS
        .try_with(|stats| {
            use std::sync::atomic::Ordering;
            stats.calls.fetch_add(1, Ordering::SeqCst);
            stats.max_rows.fetch_max(payloads.len(), Ordering::SeqCst);
            stats
                .max_returned_raw_bytes
                .fetch_max(bytes, Ordering::SeqCst);
            let current = stats.current_raw_bytes.fetch_add(bytes, Ordering::SeqCst) + bytes;
            stats
                .peak_concurrent_raw_bytes
                .fetch_max(current, Ordering::SeqCst);
            stats.clone()
        })
        .ok();
    RawPayloadLease { stats, bytes }
}

pub(super) struct SourcePayloadBatch {
    entries: std::vec::IntoIter<(SourceRecord, String)>,
    #[cfg(test)]
    _raw_payloads: RawPayloadLease,
}

impl Iterator for SourcePayloadBatch {
    type Item = (SourceRecord, String);

    fn next(&mut self) -> Option<Self::Item> {
        self.entries.next()
    }
}

/// Revisions are maintained on writes. Pin the history fence after verifying
/// that the thread belongs to the requested workspace.
pub(crate) async fn prepare_history(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
) -> Result<()> {
    scope_current_stage(
        Stage::HistoryMetadata,
        store.compaction_assert_history_scope(workspace, thread),
    )
    .await
}

pub(crate) async fn source_payload(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    source: &mut SourceRecord,
) -> Result<String> {
    if let Some(payload) = source.payload.take() {
        #[cfg(test)]
        let _raw_payloads = observe_payload_batch(std::slice::from_ref(&payload));
        return Ok(payload);
    }
    let payload = reference_payload(store, workspace, thread, &source.reference).await?;
    #[cfg(test)]
    let _raw_payloads = observe_payload_batch(std::slice::from_ref(&payload));
    Ok(payload)
}

pub(super) async fn take_source_payload_batch(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    records: &mut VecDeque<SourceRecord>,
) -> Result<SourcePayloadBatch> {
    let Some(first) = records.front_mut() else {
        return Ok(SourcePayloadBatch {
            entries: Vec::new().into_iter(),
            #[cfg(test)]
            _raw_payloads: RawPayloadLease {
                stats: None,
                bytes: 0,
            },
        });
    };
    if let Some(payload) = first.payload.take() {
        let record = records.pop_front().expect("front record disappeared");
        #[cfg(test)]
        let _raw_payloads = observe_payload_batch(std::slice::from_ref(&payload));
        let entries = vec![(record, payload)];
        return Ok(SourcePayloadBatch {
            entries: entries.into_iter(),
            #[cfg(test)]
            _raw_payloads,
        });
    }
    let references = records
        .iter()
        .take(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize)
        .take_while(|record| record.payload.is_none())
        .map(|record| record.reference.clone())
        .collect::<Vec<_>>();
    let (consumed, payloads) = store
        .compaction_reference_payload_batch(workspace, thread, &references)
        .await?;
    record_work(Work::Pages, 1);
    ensure!(
        consumed > 0 && consumed == payloads.len(),
        "history payload batch made no progress"
    );
    #[cfg(test)]
    let _raw_payloads = observe_payload_batch(&payloads);
    let mut ready = Vec::with_capacity(consumed);
    for payload in payloads {
        let mut record = records.pop_front().expect("payload record disappeared");
        record.incomplete = false;
        ready.push((record, payload));
    }
    Ok(SourcePayloadBatch {
        entries: ready.into_iter(),
        #[cfg(test)]
        _raw_payloads,
    })
}

pub(crate) async fn reference_payload(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    reference: &SourceRef,
) -> Result<String> {
    store
        .compaction_reference_payload(workspace, thread, reference)
        .await?
        .ok_or_else(|| anyhow::anyhow!("selected history source disappeared"))
}

/// Resolve retained exact event relationship metadata in bounded batches without
/// touching raw payloads or requiring the covered event to remain live.
pub(crate) async fn historical_event_projections(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    references: impl IntoIterator<Item = SourceRef>,
) -> Result<Vec<pioneer_crud::compaction::HistoricalEventProjection>> {
    let references = references
        .into_iter()
        .filter(|source| source.scope.starts_with("event:"))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let mut projections = Vec::new();
    let mut start = 0;
    while start < references.len() {
        let mut end = start;
        let mut bytes = 2_usize;
        while end < references.len()
            && end - start < pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize
        {
            let encoded = serde_json::to_vec(&references[end])?;
            let separator = usize::from(end > start);
            ensure!(
                encoded.len().saturating_add(2) <= pioneer_crud::compaction::SOURCE_PAGE_BYTES,
                "historical event projection reference exceeds metadata bound"
            );
            if end > start
                && bytes
                    .saturating_add(separator)
                    .saturating_add(encoded.len())
                    > pioneer_crud::compaction::SOURCE_PAGE_BYTES
            {
                break;
            }
            bytes = bytes
                .saturating_add(separator)
                .saturating_add(encoded.len());
            end += 1;
        }
        projections.extend(
            store
                .compaction_historical_event_projections(workspace, thread, &references[start..end])
                .await?,
        );
        start = end;
    }
    Ok(projections)
}

pub(super) fn covered_input_event_turns<'a>(
    thread: &str,
    evidence: &'a BTreeMap<ScopedHistorySource, String>,
) -> BTreeSet<&'a str> {
    evidence
        .iter()
        .filter(|(source, role)| {
            source.thread == thread && matches!(role.as_str(), "authoritative" | "deleted")
        })
        .filter_map(|(source, _)| source_turn(&source.source))
        .collect()
}

fn source_turn(source: &SourceRef) -> Option<&str> {
    source.scope.split_once(':').map(|(_, turn)| turn)
}

struct TurnOriginals {
    turn: pioneer_crud::compaction::HistoryTurnBoundary,
    events: Vec<SourceRecord>,
    alias_events: Vec<SourceRecord>,
    inputs: Vec<SourceRecord>,
    contexts: Vec<SourceRecord>,
    aliases: BTreeSet<String>,
    presentations: BTreeMap<String, SourceRef>,
    replays: BTreeMap<String, SourceRef>,
    has_input_projection: bool,
    use_input_rows: bool,
    has_authoritative_event_input: bool,
}

struct TurnEvents {
    turn: pioneer_crud::compaction::HistoryTurnBoundary,
    ordered: Vec<(i64, Vec<ChatMessage>)>,
    selected_events: Vec<SourceRecord>,
    authoritative_input: bool,
    failure_sequences: BTreeSet<i64>,
    delivery_outcome_sequences: BTreeSet<i64>,
}

/// The projection consumes exactly the references selected for this phase, in
/// turn order. Only one byte-limited page of originals is retained at a time.
struct SelectedOriginals {
    references: std::vec::IntoIter<SourceRef>,
    payloads: std::vec::IntoIter<String>,
    #[cfg(test)]
    lease: Option<RawPayloadLease>,
}

impl SelectedOriginals {
    fn from_rows<'a>(rows: impl Iterator<Item = &'a SourceRecord>) -> Self {
        Self {
            references: rows
                .map(|row| row.reference.clone())
                .collect::<Vec<_>>()
                .into_iter(),
            payloads: Vec::new().into_iter(),
            #[cfg(test)]
            lease: None,
        }
    }

    async fn take(
        &mut self,
        store: &CrudStore,
        workspace: &str,
        thread: &str,
        row: &SourceRecord,
    ) -> Result<String> {
        ensure!(
            self.references.as_slice().first() == Some(&row.reference),
            "history original order changed"
        );
        if self.payloads.len() == 0 {
            #[cfg(test)]
            {
                self.lease = None;
            }
            let first = self.references.as_slice();
            let (count, values) = store
                .compaction_reference_payload_batch(workspace, thread, first)
                .await?;
            ensure!(
                count > 0 && count == values.len() && count <= first.len(),
                "invalid history payload page"
            );
            record_work(Work::Pages, 1);
            #[cfg(test)]
            {
                self.lease = Some(observe_payload_batch(&values));
            }
            self.payloads = values.into_iter();
        }
        self.references.next();
        Ok(self.payloads.next().expect("checked nonempty payload page"))
    }
}

async fn turn_source_metadata(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turns: &[pioneer_crud::compaction::HistoryTurnBoundary],
    kind: PagedSource,
    fence: &HistoryReadFence,
) -> Result<BTreeMap<String, Vec<SourceRecord>>> {
    let mut result = BTreeMap::<String, Vec<SourceRecord>>::new();
    for chunk in turns.chunks(64) {
        let bounds = chunk
            .iter()
            .filter_map(|turn| {
                let bound = match kind {
                    PagedSource::Input => turn.input_high_water,
                    PagedSource::Event => turn.event_high_water,
                    PagedSource::ProviderContext => turn.context_high_water,
                };
                (bound > 0).then_some((turn.id.as_str(), bound))
            })
            .collect::<BTreeMap<_, _>>();
        if bounds.is_empty() {
            continue;
        }
        let ids = bounds.keys().copied().collect::<Vec<_>>();
        let mut missing = bounds.clone();
        let mut cursor = (String::new(), 0);
        loop {
            let page = store
                .compaction_source_turn_metadata(
                    workspace, thread, &ids, kind, &cursor.0, cursor.1, fence,
                )
                .await?;
            record_work(Work::Pages, 1);
            let Some(last) = page.entries.last() else {
                break;
            };
            let full_page =
                page.entries.len() == pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize;
            let next = (
                source_turn(&last.reference)
                    .context("invalid history turn reference")?
                    .to_owned(),
                last.sequence,
            );
            ensure!(next != cursor, "history source page made no progress");
            cursor = next;
            for row in page.entries {
                let id = source_turn(&row.reference).context("invalid history turn reference")?;
                if row.sequence >= bounds[id] {
                    missing.remove(id);
                }
                if row.sequence > 0
                    && row.sequence <= bounds[id]
                    && (!matches!(kind, PagedSource::ProviderContext)
                        || pioneer_crud::compaction::model_history_context_source(&row.source_type))
                {
                    result.entry(id.to_owned()).or_default().push(row);
                }
            }
            if !full_page {
                break;
            }
        }
        ensure!(
            missing.is_empty(),
            pioneer_crud::compaction::HistoryPreparationChanged(
                "source metadata no longer reaches its captured boundary"
            )
        );
    }
    Ok(result)
}

/// Exact UI copies for one durable final envelope. Event identity/version is
/// captured through the repository's released, bounded metadata pages.
pub(crate) struct FinalResponseAliasEvidence {
    pub(crate) aliases: Vec<MessageSourceAlias>,
    pub(crate) ready: bool,
}

pub(crate) async fn final_response_aliases(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    represented: &SourceRef,
    final_id: &str,
    reasoning_id: Option<&str>,
) -> Result<FinalResponseAliasEvidence> {
    let fence = store.compaction_history_read_fence().await?;
    let mut events = Vec::new();
    let mut after = 0;
    loop {
        let page = store
            .compaction_source_metadata_page_at_fence(
                workspace,
                thread,
                turn,
                PagedSource::Event,
                after,
                fence.event_order,
            )
            .await?;
        record_work(Work::Pages, 1);
        events.extend(page.entries.into_iter().filter(|event| {
            event
                .item_id
                .as_deref()
                .is_some_and(|id| id == final_id || Some(id) == reasoning_id)
        }));
        if page.next_sequence <= after {
            break;
        }
        after = page.next_sequence;
    }
    final_response_evidence_at_fence(
        store,
        workspace,
        thread,
        turn,
        represented,
        final_id,
        reasoning_id,
        &events,
    )
    .await
}

/// Explicit producer-owned copies use exact completed event revisions. None
/// retains historical alias rules; Some([]) deliberately requires no UI item.
pub(crate) async fn provider_round_aliases(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    represented: &SourceRef,
    envelope: &CanonicalProviderRoundEnvelope,
    reasoning_id: Option<&str>,
) -> Result<FinalResponseAliasEvidence> {
    let Some(copies) = envelope.ui_copies.as_deref() else {
        return if envelope.calls.is_empty() {
            final_response_aliases(
                store,
                workspace,
                thread,
                turn,
                represented,
                &envelope.round_id,
                reasoning_id,
            )
            .await
        } else {
            Ok(FinalResponseAliasEvidence {
                aliases: vec![],
                ready: true,
            })
        };
    };
    ensure!(
        represented.scope == format!("context:{turn}") && !represented.version.is_empty(),
        "provider copy source authority mismatch"
    );
    if copies.is_empty() {
        return Ok(FinalResponseAliasEvidence {
            aliases: vec![],
            ready: true,
        });
    }
    let fence = store.compaction_history_read_fence().await?;
    let mut after = 0;
    let mut aliases = Vec::new();
    let mut seen = BTreeSet::new();
    loop {
        let page = store
            .compaction_source_metadata_page_at_fence(
                workspace,
                thread,
                turn,
                PagedSource::Event,
                after,
                fence.event_order,
            )
            .await?;
        record_work(Work::Pages, 1);
        let evidence = ui_copy_evidence_at_fence(
            store,
            workspace,
            thread,
            turn,
            represented,
            copies,
            &page.entries,
        )
        .await?;
        aliases.extend(evidence.0);
        seen.extend(evidence.1);
        if page.next_sequence <= after {
            break;
        }
        after = page.next_sequence;
    }
    Ok(FinalResponseAliasEvidence {
        aliases,
        ready: seen.len() == copies.len(),
    })
}

async fn ui_copy_evidence_at_fence(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    represented: &SourceRef,
    copies: &[pioneer_provider::ProviderRoundUiCopy],
    events: &[SourceRecord],
) -> Result<(Vec<MessageSourceAlias>, BTreeSet<String>)> {
    ensure!(
        represented.scope == format!("context:{turn}") && !represented.version.is_empty(),
        "provider copy source authority mismatch"
    );
    ensure!(copies.len() <= 130, "provider UI copy count limit");
    let mut ids = BTreeSet::new();
    ensure!(
        copies.iter().all(|copy| !copy.turn_item_id.is_empty()
            && copy.turn_item_id.len() <= 256
            && copy.content_sha256.len() == 64
            && copy.content_sha256.bytes().all(|b| b.is_ascii_hexdigit())
            && ids.insert(copy.turn_item_id.as_str())),
        "invalid provider UI copy relations"
    );
    let mut aliases = Vec::new();
    let mut seen = BTreeSet::new();
    for row in events {
        if row.source_type != pioneer_protocol::constants::events::ITEM_COMPLETED
            || row.reference.scope != format!("event:{turn}")
            || row.reference.version.is_empty()
        {
            continue;
        }
        let Some(copy) = copies
            .iter()
            .find(|copy| row.item_id.as_deref() == Some(copy.turn_item_id.as_str()))
        else {
            continue;
        };
        let payload = reference_payload(store, workspace, thread, &row.reference).await?;
        let event: Event = serde_json::from_str(&payload)?;
        ensure!(
            event.workspace_id() == workspace
                && event.thread_id() == thread
                && event.turn_id() == turn,
            "provider UI copy scope mismatch"
        );
        let Event::ItemCompleted(completed) = &event else {
            continue;
        };
        if !copy.matches(&completed.item) {
            continue;
        }
        seen.insert(copy.turn_item_id.clone());
        if !pioneer_crud::canonical_event_model_projection(&event).is_omitted() {
            aliases.push(MessageSourceAlias {
                represented_thread_id: thread.into(),
                represented_source: runtime_source_ref(represented),
                thread_id: thread.into(),
                source: runtime_source_ref(&row.reference),
            });
        }
    }
    Ok((aliases, seen))
}

async fn provider_round_evidence_at_fence(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    represented: &SourceRef,
    envelope: &CanonicalProviderRoundEnvelope,
    reasoning_id: Option<&str>,
    events: &[SourceRecord],
) -> Result<FinalResponseAliasEvidence> {
    if let Some(copies) = &envelope.ui_copies {
        let (aliases, seen) =
            ui_copy_evidence_at_fence(store, workspace, thread, turn, represented, copies, events)
                .await?;
        Ok(FinalResponseAliasEvidence {
            aliases,
            ready: seen.len() == copies.len(),
        })
    } else if envelope.calls.is_empty() {
        final_response_evidence_at_fence(
            store,
            workspace,
            thread,
            turn,
            represented,
            &envelope.round_id,
            reasoning_id,
            events,
        )
        .await
    } else {
        Ok(FinalResponseAliasEvidence {
            aliases: vec![],
            ready: true,
        })
    }
}

/// Completion and model projection are separate facts. In particular, an empty
/// completed Reasoning/AgentMessage is omitted, but still completes its exact UI
/// identity. Read only matching completed revisions; never infer completion from
/// a technical classification or a started/updated item. The caller's captured
/// metadata fence selects revisions, and the repository authenticates each read.
#[allow(clippy::too_many_arguments)]
async fn final_response_evidence_at_fence(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    represented: &SourceRef,
    final_id: &str,
    reasoning_id: Option<&str>,
    events: &[SourceRecord],
) -> Result<FinalResponseAliasEvidence> {
    ensure!(
        represented.scope == format!("context:{turn}") && !represented.version.is_empty(),
        "final response source authority mismatch"
    );
    let mut aliases = Vec::new();
    let mut final_seen = false;
    let mut reasoning_seen = reasoning_id.is_none();
    for row in events {
        if row.source_type != pioneer_protocol::constants::events::ITEM_COMPLETED
            || row.reference.scope != format!("event:{turn}")
            || row.reference.version.is_empty()
            || !row
                .item_id
                .as_deref()
                .is_some_and(|id| id == final_id || Some(id) == reasoning_id)
        {
            continue;
        }
        // Released exact repository read, then typed decoding outside DB access.
        // This also works with legacy cached `technical` or missing metadata.
        let payload = reference_payload(store, workspace, thread, &row.reference).await?;
        let event: Event = serde_json::from_str(&payload)?;
        ensure!(
            event.workspace_id() == workspace
                && event.thread_id() == thread
                && event.turn_id() == turn,
            "final UI completion scope mismatch"
        );
        let Event::ItemCompleted(completed) = &event else {
            continue;
        };
        let item = &completed.item;
        if row.item_id.as_deref() != Some(item.item_id()) {
            continue;
        }
        let is_final = matches!(item, pioneer_protocol::TurnItem::AgentMessage {id, phase: pioneer_protocol::AgentMessagePhase::FinalAnswer, ..} if id == final_id);
        let is_reasoning = matches!(item, pioneer_protocol::TurnItem::Reasoning {id, ..} if Some(id.as_str()) == reasoning_id);
        if !is_final && !is_reasoning {
            continue;
        }
        final_seen |= is_final;
        reasoning_seen |= is_reasoning;
        // Omitted UI copies need no model-facing suppression edge. Visible
        // copies retain exact source/version aliases for checkpoint publication.
        if !pioneer_crud::canonical_event_model_projection(&event).is_omitted() {
            aliases.push(MessageSourceAlias {
                represented_thread_id: thread.into(),
                represented_source: runtime_source_ref(represented),
                thread_id: thread.into(),
                source: runtime_source_ref(&row.reference),
            });
        }
    }
    Ok(FinalResponseAliasEvidence {
        aliases,
        ready: final_seen && reasoning_seen,
    })
}

fn origin(
    workspace: &str,
    thread: &str,
    turn: &str,
    unit: &str,
    sources: Vec<SourceRef>,
) -> MessageProvenance {
    MessageProvenance {
        logical_turn_id: None,
        workspace_id: workspace.into(),
        thread_id: thread.into(),
        context_thread: None,
        unit_id: format!("{turn}:{unit}"),
        sources: sources
            .into_iter()
            .map(|source| MessageSourceRef {
                scope: source.scope,
                id: source.id,
                version: source.version,
            })
            .collect(),
        source_aliases: vec![],
        ambiguous_input_aliases: vec![],
        complete: true,
        protected_input: false,
        inherited: false,
    }
}
pub(crate) fn input_message(inputs: &[pioneer_protocol::UserInput]) -> Result<ChatMessage> {
    let mut text = Vec::new();
    let mut parts = Vec::new();
    for input in inputs {
        match input {
            pioneer_protocol::UserInput::Text { text: value, .. } => text.push(value.clone()),
            pioneer_protocol::UserInput::Image { url } => parts.push(MessageContentPart::image(
                historical_url_attachment(url, "image/*"),
            )),
            pioneer_protocol::UserInput::LocalImage { path } => parts.push(
                MessageContentPart::image(historical_path_attachment(path, "image/*")),
            ),
            pioneer_protocol::UserInput::File { url } => parts.push(MessageContentPart::file(
                historical_url_attachment(url, "application/octet-stream"),
            )),
            pioneer_protocol::UserInput::LocalFile { path } => {
                parts.push(MessageContentPart::file(historical_path_attachment(
                    path,
                    "application/octet-stream",
                )))
            }
            pioneer_protocol::UserInput::Audio { url } => parts.push(MessageContentPart::audio(
                historical_url_attachment(url, "audio/*"),
            )),
            pioneer_protocol::UserInput::LocalAudio { path } => parts.push(
                MessageContentPart::audio(historical_path_attachment(path, "audio/*")),
            ),
            pioneer_protocol::UserInput::Video { url } => parts.push(MessageContentPart::video(
                historical_url_attachment(url, "video/*"),
            )),
            pioneer_protocol::UserInput::LocalVideo { path } => parts.push(
                MessageContentPart::video(historical_path_attachment(path, "video/*")),
            ),
            // Exact artifact kind and version are captured by the durable
            // UserMessage attachment event, not inferred from this launch ID.
            pioneer_protocol::UserInput::SpeechVoice { .. } => {}
            pioneer_protocol::UserInput::AppContext { attachment } => {
                parts.push(MessageContentPart::text(attachment.user_content()));
            }
            reference @ (pioneer_protocol::UserInput::Artifact { .. }
            | pioneer_protocol::UserInput::Mention { .. }) => text.push(format!(
                "Historical input reference: {}",
                serde_json::to_string(reference)?
            )),
        }
    }
    let mut message = ChatMessage::user(text.join("\n"));
    message.content_parts = parts;
    Ok(message)
}

/// Wire-compatible renderer for reference-based manifests captured before
/// historical media became typed content parts. Frozen restore uses this only
/// as a digest-checked compatibility candidate; execution projection continues
/// to use [`input_message`] and therefore never derives attachment authority
/// from this display text.
pub(crate) fn legacy_input_message(inputs: &[pioneer_protocol::UserInput]) -> Result<ChatMessage> {
    let mut text = Vec::new();
    for input in inputs {
        match input {
            pioneer_protocol::UserInput::Text { text: value, .. } => text.push(value.clone()),
            reference => text.push(format!(
                "Historical input reference: {}",
                serde_json::to_string(reference)?
            )),
        }
    }
    Ok(ChatMessage::user(text.join("\n")))
}

fn historical_url_attachment(url: &str, mime_type: &str) -> MessageAttachment {
    MessageAttachment::from_url(url.to_owned(), historical_media_mime(url, mime_type))
}

fn historical_path_attachment(path: &str, mime_type: &str) -> MessageAttachment {
    MessageAttachment::from_path(path.to_owned(), historical_media_mime(path, mime_type))
}

fn historical_media_mime(location: &str, fallback: &str) -> String {
    if let Some(data_mime) = location
        .strip_prefix("data:")
        .and_then(|value| value.split_once(';').map(|(mime, _)| mime))
        .filter(|mime| !mime.trim().is_empty())
    {
        return data_mime.to_owned();
    }
    let kind = match fallback {
        "image/*" => pioneer_provider::InputContentType::Image,
        "audio/*" => pioneer_provider::InputContentType::Audio,
        "video/*" => pioneer_provider::InputContentType::Video,
        _ => pioneer_provider::InputContentType::File,
    };
    pioneer_provider::infer_mime_from_reference(location, kind)
}

fn historical_user_attachment_part(
    attachment: pioneer_protocol::UserMessageAttachment,
) -> Option<MessageContentPart> {
    use pioneer_protocol::UserMessageAttachment as Attachment;
    Some(match attachment {
        Attachment::Image { url } => {
            MessageContentPart::image(historical_url_attachment(url.as_str(), "image/*"))
        }
        Attachment::LocalImage { path } => {
            MessageContentPart::image(historical_path_attachment(path.as_str(), "image/*"))
        }
        Attachment::File { url } => MessageContentPart::file(historical_url_attachment(
            url.as_str(),
            "application/octet-stream",
        )),
        Attachment::LocalFile { path } => MessageContentPart::file(historical_path_attachment(
            path.as_str(),
            "application/octet-stream",
        )),
        Attachment::Audio { url } => {
            MessageContentPart::audio(historical_url_attachment(url.as_str(), "audio/*"))
        }
        Attachment::LocalAudio { path } => {
            MessageContentPart::audio(historical_path_attachment(path.as_str(), "audio/*"))
        }
        Attachment::Video { url } => {
            MessageContentPart::video(historical_url_attachment(url.as_str(), "video/*"))
        }
        Attachment::LocalVideo { path } => {
            MessageContentPart::video(historical_path_attachment(path.as_str(), "video/*"))
        }
        Attachment::Artifact { artifact } => historical_artifact_part(artifact),
        Attachment::AppContext { attachment } => {
            MessageContentPart::text(attachment.user_content())
        }
        Attachment::App { .. }
        | Attachment::Plugin { .. }
        | Attachment::Skill { .. }
        | Attachment::SkillPack { .. }
        | Attachment::McpServer { .. }
        | Attachment::McpTool { .. } => return None,
    })
}

fn immutable_artifact_reference(
    artifact_id: &str,
    version_id: Option<&str>,
    name: Option<String>,
    mime_type: Option<String>,
    workspace_id: Option<&str>,
) -> MessageAttachment {
    MessageAttachment {
        mime_type: mime_type.unwrap_or_else(|| "application/octet-stream".to_owned()),
        name,
        size_bytes: None,
        sha256: None,
        source: AttachmentDataSource::Reference {
            reference: format!("pioneer-artifact:{artifact_id}"),
        },
        artifact: Some(AttachmentArtifactContext {
            workspace_id: workspace_id.unwrap_or_default().to_owned(),
            artifact_id: artifact_id.to_owned(),
            artifact_version_id: version_id.map(str::to_owned),
        }),
    }
}

fn historical_artifact_part(artifact: pioneer_protocol::ArtifactRef) -> MessageContentPart {
    let is_image = matches!(
        artifact.kind,
        pioneer_protocol::ArtifactKind::Image
            | pioneer_protocol::ArtifactKind::GeneratedImage
            | pioneer_protocol::ArtifactKind::Screenshot
    );
    let mut attachment = immutable_artifact_reference(
        artifact.artifact_id.as_str(),
        artifact.version_id.as_deref(),
        Some(artifact.display_name),
        artifact.mime_type,
        None,
    );
    attachment.size_bytes = artifact.size_bytes;
    attachment.sha256 = artifact.sha256;
    if is_image {
        MessageContentPart::Image { image: attachment }
    } else {
        MessageContentPart::File { file: attachment }
    }
}
fn runtime_source_ref(source: &SourceRef) -> MessageSourceRef {
    MessageSourceRef {
        scope: source.scope.clone(),
        id: source.id.clone(),
        version: source.version.clone(),
    }
}

struct Round {
    sequence: i64,
    envelope: CanonicalProviderRoundEnvelope,
    assistant_source: SourceRef,
    response_aliases: Vec<MessageSourceAlias>,
    response_copies_ready: bool,
    results: BTreeMap<String, (SourceRef, ChatMessage)>,
}
fn finish_round(
    workspace: &str,
    thread: &str,
    turn: &str,
    round: Round,
    active: bool,
    output: &mut Vec<(i64, Vec<ChatMessage>)>,
) -> Result<()> {
    if round
        .envelope
        .message
        .tool_calls
        .as_ref()
        .is_none_or(|calls| calls.is_empty())
    {
        ensure!(
            round.envelope.version == 1
                && !round.envelope.round_id.trim().is_empty()
                && round.envelope.message.role == Role::Assistant
                && round.envelope.termination == pioneer_provider::ProviderTermination::Complete
                && round.envelope.calls.is_empty()
                && round.results.is_empty(),
            "invalid canonical assistant response"
        );
        let mut message = round.envelope.message;
        message.provenance = Some(origin(
            workspace,
            thread,
            turn,
            &round.envelope.round_id,
            vec![round.assistant_source],
        ));
        let origin = message.provenance.as_mut().expect("canonical origin");
        origin.source_aliases = round.response_aliases;
        // The ACK precedes UI append. A concurrent capture must not publish a
        // checkpoint before exact copy revisions exist; later reads retry it.
        origin.complete &= round.response_copies_ready;
        output.push((round.sequence, vec![message]));
        return Ok(());
    }
    let calls = round
        .envelope
        .message
        .tool_calls
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("canonical round has no calls"))?;
    ensure!(
        round.envelope.version == 1
            && !round.envelope.round_id.trim().is_empty()
            && round.envelope.message.role == Role::Assistant
            && round.envelope.termination == pioneer_provider::ProviderTermination::ToolCalls
            && !calls.is_empty()
            && calls.len() == round.envelope.calls.len(),
        "invalid canonical provider round"
    );
    let mut ids = BTreeSet::new();
    let mut items = BTreeSet::new();
    for (ordinal, (call, identity)) in calls.iter().zip(&round.envelope.calls).enumerate() {
        ensure!(
            identity.ordinal as usize == ordinal
                && !call.id.trim().is_empty()
                && !call.name.trim().is_empty()
                && !identity.turn_item_id.trim().is_empty()
                && serde_json::from_str::<serde_json::Value>(&call.arguments).is_ok()
                && identity.provider_call_id == call.id
                && ids.insert(call.id.clone())
                && items.insert(identity.turn_item_id.clone()),
            "ambiguous canonical call identity"
        );
    }
    ensure!(
        round.results.keys().all(|item| items.contains(item)),
        "foreign result in canonical round"
    );
    let complete = items.iter().all(|item| round.results.contains_key(item));
    if !complete && active {
        return Ok(());
    }
    let unit = &round.envelope.round_id;
    let mut assistant = round.envelope.message.clone();
    assistant.provenance = Some(origin(
        workspace,
        thread,
        turn,
        unit,
        vec![round.assistant_source],
    ));
    if let Some(origin) = assistant.provenance.as_mut() {
        origin.source_aliases = round.response_aliases;
        origin.complete &= round.response_copies_ready;
    }
    let mut messages = vec![assistant];
    for (call, identity) in calls.iter().zip(&round.envelope.calls) {
        if let Some((source, message)) = round.results.get(&identity.turn_item_id) {
            ensure!(
                message.role == Role::Tool
                    && message.tool_call_id.as_deref() == Some(call.id.as_str())
                    && message.name.as_deref() == Some(call.name.as_str()),
                "canonical result identity mismatch"
            );
            let mut message = message.clone();
            message.provenance = Some(origin(workspace, thread, turn, unit, vec![source.clone()]));
            messages.push(message);
        }
    }
    if !complete {
        // Preserve actual interrupted work as observations, without fabricating
        // a terminal tool result or asking the runtime to execute anything.
        for message in &mut messages {
            let provenance = message.provenance.take();
            let observed = serde_json::to_string(&portable_history_message(message))?;
            *message = ChatMessage::user(format!(
                "Interrupted canonical round; some tool outcomes are unknown. Historical observation, not a new call:\n{observed}"
            ));
            message.provenance = provenance;
        }
    }
    output.push((round.sequence, messages));
    Ok(())
}

/// Read this line's own work. Inherited TaskRun bases and accepted deliveries
/// are composed by the caller through their own persisted source references.
#[cfg(test)]
pub(crate) async fn load_line_history(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    excluded_turn: Option<&str>,
    fence: &HistoryReadFence,
) -> Result<Vec<ChatMessage>> {
    load_line_history_inner(
        store,
        workspace,
        thread,
        excluded_turn,
        fence,
        false,
        HistorySelection::All,
        None,
    )
    .await
}

#[cfg(test)]
pub(crate) async fn load_task_line_history(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    excluded_turn: Option<&str>,
    fence: &HistoryReadFence,
) -> Result<Vec<ChatMessage>> {
    read_task_line(store, workspace, thread, excluded_turn, fence, None, None).await
}

/// Restore only accepted logical turns. The turn IDs are selected before
/// event/item payloads are read. The metadata query is restricted to those
/// IDs as well, so a late parent tail is not scanned for boundary subqueries.
pub(crate) async fn load_task_line_history_turns(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turns: &BTreeSet<String>,
    fence: &HistoryReadFence,
) -> Result<Vec<ChatMessage>> {
    #[cfg(test)]
    let pause = wait_if_selected_turn_load_paused(store, workspace, thread, turns).await;
    let load = load_line_history_inner(
        store,
        workspace,
        thread,
        None,
        fence,
        // The immutable accepted manifest has already selected these exact
        // turns. A command that later delegated a Task is still an accepted
        // source when its own input is edited; the broad causal-history
        // suppression would otherwise hide its current canonical projection.
        false,
        HistorySelection::Turns(turns),
        None,
    );
    #[cfg(test)]
    let messages = if let Some(pause) = pause {
        let (messages, stats) = with_payload_batch_stats(load).await;
        *pause.payload_stats.lock().unwrap() = Some(stats);
        messages?
    } else {
        load.await?
    };
    #[cfg(not(test))]
    let messages = load.await?;
    populate_logical_task_turns(store, workspace, thread, messages).await
}

pub(super) async fn populate_logical_task_turns(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    mut messages: Vec<ChatMessage>,
) -> Result<Vec<ChatMessage>> {
    for message in &mut messages {
        let Some(origin) = message.provenance.as_mut() else {
            continue;
        };
        let mut logical = None;
        for reference in &origin.sources {
            if let Some(command) = store
                .compaction_task_delivery_command(
                    workspace,
                    thread,
                    &SourceRef {
                        scope: reference.scope.clone(),
                        id: reference.id.clone(),
                        version: reference.version.clone(),
                    },
                )
                .await?
            {
                ensure!(
                    logical.as_ref().is_none_or(|previous| previous == &command),
                    "canonical message spans different Task command outcomes"
                );
                logical = Some(command);
            }
        }
        origin.logical_turn_id = logical;
    }
    Ok(messages)
}

/// Load current canonical history while omitting stable source identities that
/// are already represented by a published checkpoint. Filtering happens on
/// metadata before payload reads, so editing a covered source neither reloads
/// its new body nor turns it into a new tail entry.
pub(crate) struct HistoryCoverageSelection<'a> {
    pub(crate) sources: &'a BTreeSet<ScopedHistorySource>,
    pub(crate) exact_replay_aliases: &'a BTreeSet<ScopedHistorySource>,
    pub(crate) item_aliases: &'a BTreeSet<(String, String, String)>,
    pub(crate) event_input_evidence: &'a BTreeMap<ScopedHistorySource, String>,
}

#[cfg(test)]
pub(crate) async fn load_task_line_history_excluding(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    excluded_turn: Option<&str>,
    fence: &HistoryReadFence,
    coverage: HistoryCoverageSelection<'_>,
) -> Result<Vec<ChatMessage>> {
    read_task_line(
        store,
        workspace,
        thread,
        excluded_turn,
        fence,
        Some(coverage),
        None,
    )
    .await
}

pub(super) async fn read_task_line(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    excluded_turn: Option<&str>,
    fence: &HistoryReadFence,
    coverage: Option<HistoryCoverageSelection<'_>>,
    observed_turns: Option<&mut serde_json::Map<String, serde_json::Value>>,
) -> Result<Vec<ChatMessage>> {
    let selection = match coverage {
        Some(coverage) => HistorySelection::AllExcept {
            covered: coverage.sources,
            exact_replay_aliases: coverage.exact_replay_aliases,
            covered_item_aliases: coverage.item_aliases,
            covered_event_input_evidence: coverage.event_input_evidence,
        },
        None => HistorySelection::All,
    };
    let messages = load_line_history_inner(
        store,
        workspace,
        thread,
        excluded_turn,
        fence,
        true,
        selection,
        observed_turns,
    )
    .await?;
    populate_logical_task_turns(store, workspace, thread, messages).await
}

/// Collapse only exact Task-launch copies of canonical user inputs. The
/// durable run/snapshot/lineage relationship narrows candidate pairs; equal
/// payload then identifies the copied input inside those two concrete turns.
/// Alias source refs remain attached to the one wire representation so frozen
/// replay and later checkpoints can suppress the copy without loading it.
pub(crate) async fn normalize_task_input_copies(
    store: &CrudStore,
    workspace: &str,
    messages: &mut Vec<ChatMessage>,
) -> Result<()> {
    let mut graphs = super::coverage::CheckpointGraphResolver::default();
    normalize_task_input_copies_with_resolver(store, workspace, messages, &mut graphs).await
}

pub(crate) async fn normalize_task_input_copies_with_resolver(
    store: &CrudStore,
    workspace: &str,
    messages: &mut Vec<ChatMessage>,
    graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<()> {
    task_input_copy_evidence_with_resolver(store, workspace, messages, graphs, false).await
}

/// Enrich the assembled boundary before checkpoint projection without removing
/// copies: policy may later select a copy while excluding its representative.
pub(super) async fn prepare_task_input_copy_evidence_with_resolver(
    store: &CrudStore,
    workspace: &str,
    messages: &mut Vec<ChatMessage>,
    graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<()> {
    task_input_copy_evidence_with_resolver(store, workspace, messages, graphs, true).await
}

// Classify only canonical prepared input, never arbitrary mixed provenance.
// The context is a dependency; only input leaves participate in copy identity.
async fn copy_input_sources(
    store: &CrudStore,
    workspace: &str,
    message: &ChatMessage,
) -> Result<Option<Vec<MessageSourceRef>>> {
    let Some(origin) = &message.provenance else {
        return Ok(None);
    };
    if message.role != Role::User || origin.sources.is_empty() {
        return Ok(None);
    }
    if origin
        .sources
        .iter()
        .all(|source| source.scope.starts_with("input:"))
    {
        return Ok(Some(origin.sources.clone()));
    }
    let contexts = origin
        .sources
        .iter()
        .filter(|source| source.scope.starts_with("context:"))
        .collect::<Vec<_>>();
    let [context] = contexts.as_slice() else {
        return Ok(None);
    };
    let turn = context
        .scope
        .strip_prefix("context:")
        .expect("context scope");
    let inputs = origin
        .sources
        .iter()
        .filter(|source| source.scope == format!("input:{turn}"))
        .cloned()
        .collect::<Vec<_>>();
    if !origin.complete
        || origin.workspace_id != workspace
        || inputs.is_empty()
        || inputs.len() + 1 != origin.sources.len()
        || message
            .application_context
            .as_ref()
            .and_then(|m| m.get("kind"))
            .and_then(serde_json::Value::as_str)
            != Some("turn_input")
    {
        return Ok(None);
    }
    let expected = store
        .compaction_context_reference_for_item(
            workspace,
            &origin.thread_id,
            turn,
            "turn-input-projection",
            "turn_input_projection_v1",
        )
        .await?;
    let reference = SourceRef {
        scope: context.scope.clone(),
        id: context.id.clone(),
        version: context.version.clone(),
    };
    let sources = origin
        .sources
        .iter()
        .map(|s| SourceRef {
            scope: s.scope.clone(),
            id: s.id.clone(),
            version: s.version.clone(),
        })
        .collect::<Vec<_>>();
    if expected.as_ref() != Some(&reference) {
        return Ok(None);
    }
    for page in sources.chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize) {
        if !store
            .compaction_references_current(workspace, &origin.thread_id, page)
            .await?
        {
            return Ok(None);
        }
    }
    let mut remaining = inputs
        .iter()
        .map(|s| SourceRef {
            scope: s.scope.clone(),
            id: s.id.clone(),
            version: s.version.clone(),
        })
        .collect::<BTreeSet<_>>();
    if remaining.len() != inputs.len() {
        return Ok(None);
    }
    let mut after = 0;
    loop {
        let page = store
            .compaction_source_metadata_page(
                workspace,
                &origin.thread_id,
                turn,
                PagedSource::Input,
                after,
            )
            .await?;
        if page.next_sequence <= after {
            break;
        }
        after = page.next_sequence;
        for row in page.entries {
            if !remaining.remove(&row.reference) {
                return Ok(None);
            }
        }
    }
    if !remaining.is_empty() {
        return Ok(None);
    }
    let payload = reference_payload(store, workspace, &origin.thread_id, &reference).await?;
    let view: pioneer_tools::ToolResultView = serde_json::from_str(&payload)?;
    let pioneer_tools::ToolResultView::Json {
        value,
        truncated: false,
    } = view
    else {
        return Ok(None);
    };
    // Provenance is wire-excluded; compare all durable model-facing bytes and
    // application metadata while retaining the enriched provenance unchanged.
    if serde_json::to_value(message)? != value {
        return Ok(None);
    }
    Ok(Some(inputs))
}

/// A Composer launch's canonical UserMessage also carries capability chips.
/// Once all of that launch's exact input leaves are represented by a saved
/// prepared input, its UI copy must not introduce another model-facing input.
/// Other UserMessage items and attachments absent from the saved input stay intact.
async fn suppress_prepared_input_copy_events(
    store: &CrudStore,
    workspace: &str,
    messages: &mut Vec<ChatMessage>,
    ambiguous: &BTreeSet<(String, MessageSourceRef)>,
) -> Result<()> {
    let candidates = messages
        .iter()
        .filter_map(|message| {
            let origin = message.provenance.as_ref()?;
            let [source] = origin.sources.as_slice() else {
                return None;
            };
            if message.role != Role::User
                || !origin.complete
                || origin.workspace_id != workspace
                || origin.protected_input
            {
                return None;
            }
            let turn = source.scope.strip_prefix("event:")?;
            Some((origin.thread_id.clone(), format!("input:{turn}")))
        })
        .collect::<BTreeSet<_>>();
    if candidates.is_empty() {
        return Ok(());
    }
    let mut covered =
        BTreeMap::<(String, String), Vec<(BTreeSet<SourceRef>, Vec<MessageContentPart>)>>::new();
    for message in messages.iter() {
        if message
            .provenance
            .as_ref()
            .is_none_or(|origin| origin.source_aliases.is_empty())
        {
            continue;
        }
        let Some(inputs) = copy_input_sources(store, workspace, message).await? else {
            continue;
        };
        let origin = message.provenance.as_ref().expect("classified input");
        if inputs.len() == origin.sources.len() {
            continue;
        }
        let mut aliases = BTreeMap::<(String, String), BTreeSet<SourceRef>>::new();
        for alias in &origin.source_aliases {
            if inputs.contains(&alias.represented_source)
                && alias.represented_thread_id == origin.thread_id
                && !ambiguous.contains(&(alias.thread_id.clone(), alias.source.clone()))
                && !ambiguous.contains(&(
                    alias.represented_thread_id.clone(),
                    alias.represented_source.clone(),
                ))
                && alias.source.scope.starts_with("input:")
            {
                aliases
                    .entry((alias.thread_id.clone(), alias.source.scope.clone()))
                    .or_default()
                    .insert(SourceRef {
                        scope: alias.source.scope.clone(),
                        id: alias.source.id.clone(),
                        version: alias.source.version.clone(),
                    });
            }
        }
        for (key, sources) in aliases {
            if candidates.contains(&key) {
                covered
                    .entry(key)
                    .or_default()
                    .push((sources, message.content_parts.clone()));
            }
        }
    }
    let mut complete = BTreeMap::new();
    for ((thread, scope), claims) in covered {
        let turn = scope.strip_prefix("input:").expect("input scope");
        // A protected/current input is never suppressed through a UI event.
        if messages.iter().any(|message| {
            message.provenance.as_ref().is_some_and(|origin| {
                origin.thread_id == thread
                    && origin.protected_input
                    && origin.sources.iter().any(|source| source.scope == scope)
            })
        }) {
            continue;
        }
        let mut sources = BTreeSet::new();
        let mut after = 0;
        loop {
            let page = store
                .compaction_source_metadata_page(
                    workspace,
                    &thread,
                    turn,
                    PagedSource::Input,
                    after,
                )
                .await?;
            if page.next_sequence <= after {
                break;
            }
            after = page.next_sequence;
            sources.extend(page.entries.into_iter().map(|row| row.reference));
            if !claims.iter().any(|(claim, _)| sources.is_subset(claim)) {
                break;
            }
        }
        if !sources.is_empty() && claims.iter().any(|(claim, _)| sources.is_subset(claim)) {
            complete.insert(
                (thread, turn.to_owned()),
                claims
                    .into_iter()
                    .filter(|(claim, _)| sources.is_subset(claim))
                    .map(|(_, parts)| parts)
                    .collect::<Vec<_>>(),
            );
        }
    }
    let mut dropped = BTreeSet::new();
    for (index, message) in messages.iter().enumerate() {
        let Some(origin) = &message.provenance else {
            continue;
        };
        let [source] = origin.sources.as_slice() else {
            continue;
        };
        let Some(turn) = source.scope.strip_prefix("event:") else {
            continue;
        };
        if message.role != Role::User
            || !origin.complete
            || origin.workspace_id != workspace
            || origin.protected_input
            || !complete
                .get(&(origin.thread_id.clone(), turn.to_owned()))
                .is_some_and(|copies| {
                    copies.iter().any(|parts| {
                        message.content_parts.iter().all(|part| {
                            parts.iter().any(|prepared| {
                                if prepared == part {
                                    return true;
                                }
                                // The UI stores an immutable artifact reference; the
                                // exact saved input can already contain resolved bytes.
                                let attachments = match (part, prepared) {
                                    (
                                        MessageContentPart::Image { image: original },
                                        MessageContentPart::Image { image: saved },
                                    )
                                    | (
                                        MessageContentPart::File { file: original },
                                        MessageContentPart::File { file: saved },
                                    ) => Some((original, saved)),
                                    _ => None,
                                };
                                attachments.is_some_and(|(original, saved)| {
                                    original.artifact.as_ref().is_some_and(|artifact| {
                                        (artifact.workspace_id.is_empty()
                                            || artifact.workspace_id == workspace)
                                            && artifact.artifact_version_id.is_some()
                                            && saved.artifact.as_ref().is_some_and(|accepted| {
                                                accepted.workspace_id == workspace
                                                    && accepted.artifact_id == artifact.artifact_id
                                                    && accepted.artifact_version_id
                                                        == artifact.artifact_version_id
                                            })
                                    })
                                })
                            })
                        })
                    })
                })
        {
            continue;
        }
        let reference = SourceRef {
            scope: source.scope.clone(),
            id: source.id.clone(),
            version: source.version.clone(),
        };
        let metadata = store
            .compaction_historical_event_projections(
                workspace,
                &origin.thread_id,
                std::slice::from_ref(&reference),
            )
            .await?;
        if !metadata.iter().any(|row| {
            row.projection_kind == "input_copy"
                && row.item_id.as_deref() == Some(format!("user_{turn}").as_str())
        }) || !store
            .compaction_references_current(
                workspace,
                &origin.thread_id,
                std::slice::from_ref(&reference),
            )
            .await?
        {
            continue;
        }
        let event: Event = serde_json::from_str(
            &reference_payload(store, workspace, &origin.thread_id, &reference).await?,
        )?;
        if event.workspace_id() != workspace
            || event.thread_id() != origin.thread_id
            || event.turn_id() != turn
        {
            continue;
        }
        let Event::ItemCompleted(notification) = &event else {
            continue;
        };
        if !matches!(
            &notification.item,
            pioneer_protocol::TurnItem::UserMessage { .. }
        ) {
            continue;
        }
        if let Some(projected) = event_message_suppressing_input_copy_media(event)?
            && serde_json::to_value(projected)? == serde_json::to_value(message)?
        {
            dropped.insert(index);
        }
    }
    let mut index = 0;
    messages.retain(|_| {
        let keep = !dropped.contains(&index);
        index += 1;
        keep
    });
    Ok(())
}

async fn task_input_copy_evidence_with_resolver(
    store: &CrudStore,
    workspace: &str,
    messages: &mut Vec<ChatMessage>,
    graphs: &mut super::coverage::CheckpointGraphResolver,
    retain_copies: bool,
) -> Result<()> {
    // A raw representative may already have been replaced by a published
    // summary. Its exact input-leaf proof is carried by the summary's frozen
    // provenance, not by the checkpoint source itself. Validate that leaf
    // against the published graph before suppressing a visible copy.
    let mut checkpoint_evidence = ExactInputClaims::default();
    for message in messages.iter() {
        let Some(origin) = &message.provenance else {
            continue;
        };
        checkpoint_evidence.ambiguous.extend(
            origin
                .ambiguous_input_aliases
                .iter()
                .map(|alias| (alias.thread_id.clone(), alias.source.clone())),
        );
        if origin.sources.len() != 1 {
            continue;
        }
        let checkpoint = &origin.sources[0];
        if !checkpoint.scope.starts_with("checkpoint:") {
            continue;
        }
        let root = SourceRef {
            scope: checkpoint.scope.clone(),
            id: checkpoint.id.clone(),
            version: checkpoint.version.clone(),
        };
        ensure!(
            store
                .compaction_checkpoint_source(workspace, &origin.thread_id, &root.id)
                .await?
                .as_ref()
                == Some(&root),
            "checkpoint alias carrier is not a published exact source"
        );
        let graph = graphs
            .resolve(store, workspace, None, &root)
            .await?
            .ok_or_else(|| anyhow::anyhow!("checkpoint alias carrier is unavailable"))?;
        let mut graph_aliases = Vec::new();
        let mut graph_conflicts = Vec::new();
        super::checkpoint::append_graph_input_evidence(
            &graph,
            &mut graph_aliases,
            &mut graph_conflicts,
        );
        checkpoint_evidence.ambiguous.extend(
            graph_conflicts
                .into_iter()
                .map(|conflict| (conflict.thread_id, conflict.source)),
        );
        for alias in graph_aliases {
            if alias.source.scope.starts_with("input:")
                && alias.represented_source.scope.starts_with("input:")
            {
                checkpoint_evidence.add_alias(&alias);
            }
        }
        for alias in &origin.source_aliases {
            let represented = (
                alias.represented_thread_id.clone(),
                alias.represented_source.clone(),
            );
            ensure!(
                graph.leaves.contains(
                    &pioneer_agent::compaction::composition::ScopedHistorySource {
                        thread: represented.0.clone(),
                        source: SourceRef {
                            scope: represented.1.scope.clone(),
                            id: represented.1.id.clone(),
                            version: represented.1.version.clone(),
                        },
                    }
                ) && ((represented.1.scope.starts_with("input:")
                    && alias.source.scope.starts_with("input:"))
                    || alias.is_response_copy()),
                "checkpoint input alias is outside its exact leaf closure"
            );
            checkpoint_evidence.add_alias(alias);
        }
    }
    for message in messages.iter() {
        let Some(origin) = &message.provenance else {
            continue;
        };
        if origin.source_aliases.is_empty() {
            continue;
        }
        if let Some(inputs) = copy_input_sources(store, workspace, message).await? {
            for alias in &origin.source_aliases {
                if alias.represented_thread_id == origin.thread_id
                    && inputs.contains(&alias.represented_source)
                    && alias.source.scope.starts_with("input:")
                {
                    if checkpoint_evidence
                        .owners
                        .contains_key(&(alias.thread_id.clone(), alias.source.clone()))
                    {
                        checkpoint_evidence.add_alias(alias);
                    }
                }
            }
        }
    }
    // A conflict is sticky for this selected view. Do not let a later raw
    // alias or live launch lookup turn one of the competing claims back into
    // a unique suppression proof after checkpoint projection has finished.
    checkpoint_evidence.mark_competing_owners();
    checkpoint_evidence
        .owners
        .retain(|copy, _| !checkpoint_evidence.ambiguous.contains(copy));
    if !retain_copies && !checkpoint_evidence.owners.is_empty() {
        messages.retain(|message| {
            let Some(origin) = &message.provenance else {
                return true;
            };
            if message.role != Role::User
                || origin.protected_input
                || !origin.complete
                || origin.sources.len() != 1
                || !origin.source_aliases.is_empty()
                || !origin.sources[0].scope.starts_with("input:")
                || !message.content_parts.is_empty()
                || message.reasoning_content.is_some()
                || message.tool_call_id.is_some()
                || message.name.is_some()
                || message.tool_calls.is_some()
                || message.provider_replay_state.is_some()
            {
                return true;
            }
            checkpoint_evidence
                .owners
                .get(&(origin.thread_id.clone(), origin.sources[0].clone()))
                .is_none_or(|claims| claims.len() != 1)
        });
    }
    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
    struct ExactInput {
        thread: String,
        source: MessageSourceRef,
    }

    #[derive(Clone)]
    struct RepresentedInput {
        message: usize,
        protected: bool,
        splittable: bool,
        prepared: bool,
    }

    fn alias_key(alias: &MessageSourceAlias) -> (ExactInput, ExactInput) {
        (
            ExactInput {
                thread: alias.represented_thread_id.clone(),
                source: alias.represented_source.clone(),
            },
            ExactInput {
                thread: alias.thread_id.clone(),
                source: alias.source.clone(),
            },
        )
    }

    fn alias(represented: &ExactInput, source: &ExactInput) -> MessageSourceAlias {
        MessageSourceAlias {
            represented_thread_id: represented.thread.clone(),
            represented_source: represented.source.clone(),
            thread_id: source.thread.clone(),
            source: source.source.clone(),
        }
    }

    let mut represented = BTreeMap::<ExactInput, RepresentedInput>::new();
    let mut aliases_by_represented = BTreeMap::<ExactInput, BTreeSet<ExactInput>>::new();
    let mut alias_claims = BTreeMap::<ExactInput, BTreeSet<ExactInput>>::new();
    for (message_index, message) in messages.iter().enumerate() {
        let Some(origin) = &message.provenance else {
            continue;
        };
        let Some(inputs) = copy_input_sources(store, workspace, message).await? else {
            continue;
        };
        let prepared = inputs.len() != origin.sources.len();
        for reference in &inputs {
            let identity = ExactInput {
                thread: origin.thread_id.clone(),
                source: reference.clone(),
            };
            ensure!(
                represented
                    .insert(
                        identity,
                        RepresentedInput {
                            message: message_index,
                            protected: origin.protected_input,
                            splittable: origin.sources.len() == 1,
                            prepared,
                        },
                    )
                    .is_none(),
                "canonical input occurs in multiple messages"
            );
        }
        for existing in &origin.source_aliases {
            let (represented_source, alias_source) = alias_key(existing);
            ensure!(
                represented_source.thread == origin.thread_id
                    && inputs.contains(&represented_source.source),
                "input alias does not identify a source represented by its message"
            );
            if represented_source != alias_source {
                aliases_by_represented
                    .entry(represented_source.clone())
                    .or_default()
                    .insert(alias_source.clone());
                alias_claims
                    .entry(alias_source)
                    .or_default()
                    .insert(represented_source);
            }
        }
    }
    let input_ids = represented
        .keys()
        .map(|input| input.source.id.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let mut candidates = Vec::new();
    for page in input_ids.chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize) {
        candidates.extend(
            store
                .compaction_task_input_copy_aliases(workspace, page)
                .await?,
        );
    }
    let mut originals_by_copy = BTreeMap::<ExactInput, BTreeSet<ExactInput>>::new();
    for candidate in candidates {
        let original = ExactInput {
            thread: candidate.original_thread_id,
            source: MessageSourceRef {
                scope: format!("input:{}", candidate.original_turn_id),
                id: candidate.original_id,
                version: format!("input-revision:{}", candidate.original_revision),
            },
        };
        let copy = ExactInput {
            thread: candidate.copy_thread_id,
            source: MessageSourceRef {
                scope: format!("input:{}", candidate.copy_turn_id),
                id: candidate.copy_id,
                version: format!("input-revision:{}", candidate.copy_revision),
            },
        };
        originals_by_copy.entry(copy).or_default().insert(original);
    }
    originals_by_copy.retain(|copy, originals| {
        !checkpoint_evidence
            .ambiguous
            .contains(&(copy.thread.clone(), copy.source.clone()))
            && originals.iter().all(|original| {
                !checkpoint_evidence
                    .ambiguous
                    .contains(&(original.thread.clone(), original.source.clone()))
            })
    });
    for (alias_source, claims) in &alias_claims {
        if checkpoint_evidence
            .ambiguous
            .contains(&(alias_source.thread.clone(), alias_source.source.clone()))
            || claims.iter().any(|claim| {
                checkpoint_evidence
                    .ambiguous
                    .contains(&(claim.thread.clone(), claim.source.clone()))
            })
        {
            continue;
        }
        if claims.len() == 1 {
            let represented_source = claims.iter().next().expect("one alias owner");
            // A saved exact alias is already the durable proof. Prefer it over
            // a later live lookup (which may no longer have either payload).
            originals_by_copy.insert(
                alias_source.clone(),
                BTreeSet::from([represented_source.clone()]),
            );
        } else {
            // Conflicting saved owners are not repaired from a live payload
            // comparison: preserving both representations is the safe result.
            originals_by_copy.remove(alias_source);
        }
    }

    let mut parent = represented
        .keys()
        .map(|id| (id.clone(), id.clone()))
        .collect::<BTreeMap<_, _>>();
    fn root(parent: &mut BTreeMap<ExactInput, ExactInput>, id: &ExactInput) -> ExactInput {
        let mut current = id.clone();
        while parent[&current] != current {
            current = parent[&current].clone();
        }
        let root = current.clone();
        let mut current = id.clone();
        while parent[&current] != current {
            let next = parent[&current].clone();
            parent.insert(current.clone(), root.clone());
            current = next;
        }
        root
    }
    for (copy, originals) in originals_by_copy {
        if originals.len() != 1 || !represented.contains_key(&copy) {
            continue;
        }
        let original = originals.into_iter().next().expect("one original");
        if !represented.contains_key(&original) {
            continue;
        }
        let left = root(&mut parent, &original);
        let right = root(&mut parent, &copy);
        if left != right {
            parent.insert(right, left);
        }
    }
    let mut groups = BTreeMap::<ExactInput, Vec<ExactInput>>::new();
    for id in represented.keys() {
        let root = root(&mut parent, id);
        groups.entry(root).or_default().push(id.clone());
    }
    let groups = groups
        .into_values()
        .filter(|group| group.len() > 1)
        .collect::<Vec<_>>();
    let mut representative = BTreeMap::<ExactInput, ExactInput>::new();
    let mut prepared_cover = BTreeMap::<ExactInput, ExactInput>::new();
    let mut replay_aliases = alias_claims
        .values()
        .filter(|claims| claims.len() == 1)
        .count();
    // An accepted history may already contain more aliases than one future
    // checkpoint can cover. Preserve those exact proofs and simply decline
    // additional copy elimination in this view.
    for mut group in groups {
        group.sort_by_key(|id| represented[id].message);
        let protected = group
            .iter()
            .filter(|id| represented[*id].protected)
            .cloned()
            .collect::<Vec<_>>();
        // Never remove more than one protected/current input. If several are
        // protected, their relationship is not safe to normalize in this view.
        if protected.len() > 1 {
            continue;
        }
        let keep = protected
            .first()
            .cloned()
            .or_else(|| group.iter().find(|id| represented[*id].prepared).cloned())
            .unwrap_or_else(|| group[0].clone());
        if represented[&keep].prepared {
            for id in &group {
                prepared_cover.insert(id.clone(), keep.clone());
            }
        }
        let eligible = group
            .into_iter()
            .filter(|id| id == &keep || represented[id].splittable)
            .collect::<Vec<_>>();
        let additional_aliases = eligible
            .iter()
            .filter(|id| {
                *id != &keep && alias_claims.get(*id).is_none_or(|claims| claims.len() != 1)
            })
            .count();
        if additional_aliases > 0
            && replay_aliases.saturating_add(additional_aliases)
                > pioneer_compaction::REPLAY_ALIAS_LIMIT
        {
            // Keep every payload in this group when its exact replay proof
            // would exceed the checkpoint/frozen-history quantum.
            continue;
        }
        replay_aliases += additional_aliases;
        for id in eligible {
            if id == keep || represented[&id].splittable {
                representative.insert(id, keep.clone());
            }
        }
    }
    // A raw composite is indivisible. Leaf groups only propose coverage; commit
    // its removal and every reverse alias together after checking the whole
    // message against one retained canonical prepared payload and one budget.
    let mut composites = BTreeMap::<usize, Vec<ExactInput>>::new();
    for (id, input) in &represented {
        if !input.prepared && !input.splittable {
            composites
                .entry(input.message)
                .or_default()
                .push(id.clone());
        }
    }
    for (message_index, inputs) in composites {
        let origin = messages[message_index]
            .provenance
            .as_ref()
            .expect("represented input");
        if !origin.complete
            || origin.workspace_id != workspace
            || origin.protected_input
            || inputs.len() != origin.sources.len()
            || inputs.iter().any(|id| {
                id.source.scope != inputs[0].source.scope
                    || alias_claims.get(id).is_some_and(|claims| claims.len() != 1)
            })
        {
            continue;
        }
        let Some(keepers) = inputs
            .iter()
            .map(|id| prepared_cover.get(id))
            .collect::<Option<Vec<_>>>()
        else {
            continue;
        };
        let target = represented[keepers[0]].message;
        if keepers.iter().any(|keep| {
            represented[*keep].message != target
                || alias_claims
                    .get(*keep)
                    .is_some_and(|claims| claims.len() != 1)
        }) {
            continue;
        }
        let additional_aliases = inputs
            .iter()
            .filter(|id| alias_claims.get(*id).is_none_or(|claims| claims.len() != 1))
            .count();
        if additional_aliases > 0
            && replay_aliases.saturating_add(additional_aliases)
                > pioneer_compaction::REPLAY_ALIAS_LIMIT
        {
            continue;
        }
        replay_aliases += additional_aliases;
        for (id, keep) in inputs.iter().zip(keepers) {
            representative.insert(id.clone(), keep.clone());
        }
    }
    let mut aliases = BTreeMap::<ExactInput, BTreeSet<ExactInput>>::new();
    let mut dropped_messages = BTreeSet::new();
    for (id, keep) in &representative {
        if id != keep {
            dropped_messages.insert(represented[id].message);
            aliases.entry(keep.clone()).or_default().insert(id.clone());
            if !retain_copies && let Some(previous) = aliases_by_represented.get(id) {
                for previous in previous {
                    if alias_claims
                        .get(previous)
                        .is_some_and(|claims| claims.len() == 1)
                    {
                        aliases
                            .entry(keep.clone())
                            .or_default()
                            .insert(previous.clone());
                    }
                }
            }
        }
    }
    let mut normalized = Vec::with_capacity(messages.len());
    for (message_index, message) in messages.iter().enumerate() {
        if !retain_copies && dropped_messages.contains(&message_index) {
            continue;
        }
        let mut message = message.clone();
        if let Some(origin) = message.provenance.as_mut()
            && message.role == Role::User
        {
            let represented_sources = represented
                .iter()
                .filter(|(_, input)| input.message == message_index)
                .map(|(identity, _)| identity.clone())
                .collect::<BTreeSet<_>>();
            if represented_sources.is_empty() {
                normalized.push(message);
                continue;
            }
            let mut normalized_aliases = BTreeSet::<(ExactInput, ExactInput)>::new();
            for existing in &origin.source_aliases {
                let pair = alias_key(existing);
                if represented_sources.contains(&pair.0)
                    && pair.0 != pair.1
                    && (retain_copies
                        || alias_claims
                            .get(&pair.1)
                            .is_none_or(|claims| claims.len() == 1))
                {
                    normalized_aliases.insert(pair);
                }
            }
            for represented_source in &represented_sources {
                for alias_source in aliases.remove(represented_source).unwrap_or_default() {
                    if represented_source != &alias_source {
                        normalized_aliases.insert((represented_source.clone(), alias_source));
                    }
                }
            }
            origin.source_aliases = normalized_aliases
                .into_iter()
                .map(|(represented, source)| alias(&represented, &source))
                .collect();
        }
        normalized.push(message);
    }
    if !retain_copies {
        suppress_prepared_input_copy_events(
            store,
            workspace,
            &mut normalized,
            &checkpoint_evidence.ambiguous,
        )
        .await?;
    }
    *messages = normalized;
    Ok(())
}

/// Reconstruct only the supplied exact canonical leaves. Later unrelated rows
/// may contribute metadata to discovery, but their payloads are never decoded.
pub(crate) async fn load_exact_line_history(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    fence: &HistoryReadFence,
    selected: &BTreeSet<SourceRef>,
) -> Result<Vec<ChatMessage>> {
    load_line_history_inner(
        store,
        workspace,
        thread,
        None,
        fence,
        false,
        HistorySelection::Sources(selected),
        None,
    )
    .await
}

/// Freeze only work physically produced by this child through the completed
/// result turn. Later turns are filtered before any payload is loaded. Inherited
/// TaskRun context is deliberately not a delivered contribution.
pub(crate) async fn load_task_output_history(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    through_turn: &str,
    fence: &HistoryReadFence,
) -> Result<Vec<ChatMessage>> {
    load_line_history_inner(
        store,
        workspace,
        thread,
        None,
        fence,
        false,
        HistorySelection::ThroughTurn(through_turn),
        None,
    )
    .await
}

enum HistorySelection<'a> {
    All,
    Turns(&'a BTreeSet<String>),
    AllExcept {
        covered: &'a BTreeSet<ScopedHistorySource>,
        exact_replay_aliases: &'a BTreeSet<ScopedHistorySource>,
        covered_item_aliases: &'a BTreeSet<(String, String, String)>,
        covered_event_input_evidence: &'a BTreeMap<ScopedHistorySource, String>,
    },
    Sources(&'a BTreeSet<SourceRef>),
    ThroughTurn(&'a str),
}

async fn load_line_history_inner(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    excluded_turn: Option<&str>,
    fence: &HistoryReadFence,
    causal_task_context: bool,
    selection: HistorySelection<'_>,
    observed_turns: Option<&mut serde_json::Map<String, serde_json::Value>>,
) -> Result<Vec<ChatMessage>> {
    #[cfg(test)]
    let _ = PAYLOAD_BATCH_STATS.try_with(|stats| {
        stats
            .line_history_loads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });
    scope_current_stage(Stage::HistoryLoad, async {
        let (
            selected,
            selected_turns,
            covered,
            exact_replay_aliases,
            covered_item_aliases,
            covered_event_input_evidence,
            through_turn,
        ) = match selection {
            HistorySelection::All => (None, None, None, None, None, None, None),
            HistorySelection::Turns(turns) => (None, Some(turns), None, None, None, None, None),
            HistorySelection::AllExcept {
                covered,
                exact_replay_aliases,
                covered_item_aliases,
                covered_event_input_evidence,
            } => (
                None,
                None,
                Some(covered),
                Some(exact_replay_aliases),
                Some(covered_item_aliases),
                Some(covered_event_input_evidence),
                None,
            ),
            HistorySelection::Sources(sources) => (Some(sources), None, None, None, None, None, None),
            HistorySelection::ThroughTurn(turn) => (None, None, None, None, None, None, Some(turn)),
        };
        let source_turns = selected.map(|sources| {
            sources.iter().filter_map(source_turn).map(str::to_owned).collect::<BTreeSet<_>>()
        });
        let selected_turns = selected_turns.or(source_turns.as_ref());
        let covered_identities = covered.map(|covered| {
            covered
                .iter()
                .filter(|source| source.thread == thread)
                .map(|source| (source.source.scope.clone(), source.source.id.clone()))
                .collect::<BTreeSet<_>>()
        });
        let covered_item_alias_index = covered_item_aliases.map(|aliases| {
            let mut index = BTreeMap::<&str, BTreeMap<&str, BTreeSet<&str>>>::new();
            for (source_thread, source_turn, item) in aliases {
                index
                    .entry(source_thread)
                    .or_default()
                    .entry(source_turn)
                    .or_default()
                    .insert(item);
            }
            index
        });
        let is_covered = |source: &SourceRef| {
            covered_identities
                .as_ref()
                .is_some_and(|covered| covered.contains(&(source.scope.clone(), source.id.clone())))
                || exact_replay_aliases.is_some_and(|aliases| {
                    aliases.contains(&ScopedHistorySource {
                        thread: thread.to_owned(),
                        source: source.clone(),
                    })
                })
        };
        // A checkpoint may replace an event-input while leaving its UI copy in the
        // uncovered tail. Preserve the exact, captured relationship before raw
        // filtering. The revision table retains the last decoded exact revision
        // after the covered event body is physically removed.
        let covered_event_projections = if let Some(covered) = covered {
            historical_event_projections(
                store,
                workspace,
                thread,
                covered
                    .iter()
                    .filter(|source| source.thread == thread)
                    .map(|source| source.source.clone()),
            )
            .await?
        } else {
            Vec::new()
        };
        let mut covered_event_input_turns = covered_event_input_evidence
            .map(|evidence| covered_input_event_turns(thread, evidence))
            .unwrap_or_default();
        covered_event_input_turns.extend(
            covered_event_projections
                .iter()
                .filter(|projection| {
                    matches!(
                        projection.projection_kind.as_str(),
                        "input" | "input_revision" | "input_deleted"
                    )
                })
                .filter_map(|projection| source_turn(&projection.reference)),
        );
        let mut covered_authoritative_event_input_turns = covered_event_input_evidence
            .into_iter()
            .flat_map(|evidence| evidence.iter())
            .filter(|(source, role)| source.thread == thread && role.as_str() == "authoritative")
            .filter_map(|(source, _)| source_turn(&source.source).map(str::to_owned))
            .collect::<BTreeSet<_>>();
        covered_authoritative_event_input_turns.extend(
            covered_event_projections
                .iter()
                .filter(|projection| {
                    matches!(
                        projection.projection_kind.as_str(),
                        "input" | "input_revision"
                    )
                })
                .filter_map(|projection| source_turn(&projection.reference).map(str::to_owned))
                .collect::<BTreeSet<_>>(),
        );
        let mut turns = Vec::new();
        if let Some(selected) = selected_turns {
            let mut batch = Vec::new();
            let mut bytes = 0_usize;
            for id in selected {
                ensure!(
                    id.len() <= pioneer_crud::compaction::SOURCE_PAGE_BYTES,
                    "selected history turn ID exceeds metadata page bound"
                );
                if !batch.is_empty()
                    && (batch.len() == 64
                        || bytes.saturating_add(id.len()) > pioneer_crud::compaction::SOURCE_PAGE_BYTES)
                {
                    turns.extend(
                        store
                            .compaction_history_selected_turn_page(workspace, thread, &batch, fence)
                            .await?,
                    );
                    record_work(Work::Pages, 1);
                    batch.clear();
                    bytes = 0;
                }
                bytes += id.len();
                batch.push(id.clone());
            }
            if !batch.is_empty() {
                turns.extend(
                    store
                        .compaction_history_selected_turn_page(workspace, thread, &batch, fence)
                        .await?,
                );
                record_work(Work::Pages, 1);
            }
            turns.retain(|turn| Some(turn.id.as_str()) != excluded_turn);
        } else {
            let mut after = String::new();
            loop {
                let page = store
                    .compaction_history_turn_page(workspace, thread, &after, fence)
                    .await?;
                record_work(Work::Pages, 1);
                let Some(last) = page.last() else { break };
                ensure!(last.id > after, "history turn page made no progress");
                after = last.id.clone();
                turns.extend(
                    page.into_iter()
                        .filter(|turn| Some(turn.id.as_str()) != excluded_turn),
                );
            }
        }
        // IDs do not encode chronology. In particular, a detached Task answer may
        // share its parent's creation second and sort before its source request.
        turns.sort_by(|a, b| {
            (
                &a.created_at,
                a.creation_order,
                a.legacy_creation_order,
                &a.id,
            )
                .cmp(&(
                    &b.created_at,
                    b.creation_order,
                    b.legacy_creation_order,
                    &b.id,
                ))
        });
        if let Some(through_turn) = through_turn {
            let end = turns
                .iter()
                .position(|turn| turn.id == through_turn)
                .ok_or_else(|| anyhow::anyhow!("completed output turn is outside its history fence"))?;
            ensure!(
                turns[end].status == "completed",
                "output turn is not completed"
            );
            turns.truncate(end + 1);
        }
        // Refresh relationship metadata before deciding whether earlier Task
        // commands are closed by later occurrence/delivery turns. A cold cache
        // must not drop a command merely because its outcome sorts after it.
        if let Some(observed) = observed_turns {
            for turn in &turns {
                observed.insert(format!("t:{}", turn.id), serde_json::json!([
                    turn.created_at.timestamp_micros(),turn.turn_kind,
                    matches!(turn.send_mode.as_deref(),Some("agent"|"chat")),
                    fence.before.is_some() && turn.message_revision>0,
                ]));
            }
        }
        // Independent, bounded metadata reads share the same history fence.
        let (mut event_rows, mut context_rows, mut input_rows) = tokio::try_join!(
            turn_source_metadata(store, workspace, thread, &turns, PagedSource::Event, fence),
            turn_source_metadata(store, workspace, thread, &turns, PagedSource::ProviderContext, fence),
            turn_source_metadata(store, workspace, thread, &turns, PagedSource::Input, fence)
        )?;
        let mut events_by_turn = Vec::with_capacity(turns.len());
        for turn in &turns {
            let covered_turn_items = covered_item_alias_index
                .as_ref()
                .and_then(|threads| threads.get(thread))
                .and_then(|turns| turns.get(turn.id.as_str()));
            let mut events = event_rows.remove(&turn.id).unwrap_or_default();
            let has_event_input = covered_event_input_turns.contains(turn.id.as_str())
                || events.iter().any(|row| {
                    matches!(
                        row.projection_kind.as_deref(),
                        Some("input" | "input_revision" | "input_deleted")
                    )
                });
            let has_authoritative_event_input = covered_authoritative_event_input_turns
                .contains(&turn.id)
                || events.iter().any(|row| {
                    matches!(
                        row.projection_kind.as_deref(),
                        Some("input" | "input_revision")
                    )
                });
            // Exact relationship discovery may use all captured metadata, even
            // when the selected view excludes the UI copy's payload.
            let alias_events = events.clone();
            events.retain(|event| {
                !is_covered(&event.reference)
                    && !event.item_id.as_ref().is_some_and(|item| {
                        covered_turn_items.is_some_and(|items| items.contains(item.as_str()))
                    })
                    && selected.is_none_or(|sources| sources.contains(&event.reference))
            });
            events_by_turn.push((
                events,
                alias_events,
                has_event_input,
                has_authoritative_event_input,
            ));
        }
        // Classify cold metadata across turn boundaries. The repository limits each
        // read by both row count and payload bytes, including single large originals.
        let mut cold = events_by_turn.iter_mut().flat_map(|(events, ..)| events.iter_mut()).filter(|event| {
            use pioneer_protocol::constants::events as kinds;
            let structural = match event.source_type.as_str() {
                kinds::TURN_STARTED => Some("input"),
                kinds::TURN_MESSAGE_EDITED => Some("input_revision"),
                kinds::TURN_MESSAGE_DELETED => Some("input_deleted"),
                _ => None,
            };
            event.projection_kind.is_none()
                || structural.is_some_and(|kind| event.projection_kind.as_deref() != Some(kind))
        });
        loop {
            let mut page = cold.by_ref().take(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize)
                .collect::<Vec<_>>();
            if page.is_empty() { break; }
            while !page.is_empty() {
                let references = page.iter().map(|row| row.reference.clone()).collect::<Vec<_>>();
                let (count, payloads) = store.compaction_reference_payload_batch(workspace, thread, &references).await?;
                ensure!(count > 0 && count <= page.len() && count == payloads.len(), "invalid cold event batch");
                #[cfg(test)]
                let _raw_payloads = observe_payload_batch(&payloads);
                for (event, payload) in page.drain(..count).zip(payloads) {
                    let parsed: Event = serde_json::from_str(&payload)?;
                    ensure!(store.compaction_record_event_projection(workspace, thread, &event.reference, &parsed).await?,
                        pioneer_crud::compaction::HistoryPreparationChanged("event changed during metadata refresh"));
                    let (item, kind) = pioneer_crud::compaction::event_projection_metadata(&parsed);
                    event.item_id = item;
                    event.projection_kind = Some(kind.into());
                }
            }
        }
        for (events, alias_events, has_event_input, has_authoritative_event_input) in &mut events_by_turn {
            *has_event_input |= events.iter().any(|row| {
                matches!(
                    row.projection_kind.as_deref(),
                    Some("input" | "input_revision" | "input_deleted")
                )
            });
            *has_authoritative_event_input |= events.iter().any(|row| {
                matches!(
                    row.projection_kind.as_deref(),
                    Some("input" | "input_revision")
                )
            });
            let refreshed: BTreeMap<_, _> = events
                .iter()
                .map(|event| (event.reference.clone(), event))
                .collect();
            for original in alias_events {
                if let Some(event) = refreshed.get(&original.reference) {
                    original.item_id = event.item_id.clone();
                    original.projection_kind = event.projection_kind.clone();
                }
            }
        }
        let mut history = Vec::new();
        let mut causal = BTreeMap::new();
        if causal_task_context {
            for page in turns.chunks(64) {
                let ids = page.iter().map(|turn| turn.id.as_str()).collect::<Vec<_>>();
                for boundary in store.compaction_history_causal_boundaries(workspace, thread, &ids, fence).await? {
                    causal.insert(boundary.turn_id.clone(), boundary);
                }
            }
        }
        let mut remaining_turns = turns.into_iter().zip(events_by_turn);
        loop {
            let mut plans = Vec::new();
            for (turn, (events, alias_events, has_event_input, has_authoritative_event_input)) in
                remaining_turns.by_ref().take(64)
            {
                let mut contexts = context_rows.remove(&turn.id).unwrap_or_default();
                // Dispatch markers are local recovery metadata and never model messages.
                contexts.retain(|row| {
                    row.source_type != "runtime_context_v1"
                        || row
                            .item_id
                            .as_deref()
                            .and_then(pioneer_agent::compaction::thread_pages::dispatch_target)
                            .is_none()
                });
                let has_input_projection = contexts
                    .iter()
                    .any(|row| row.source_type == "turn_input_projection_v1");
                let presentations = contexts
                    .iter()
                    .filter_map(|row| {
                        let item = super::thread_pages::presentation_target(
                            &row.source_type,
                            row.item_id.as_deref(),
                        )?;
                        Some((item.to_owned(), row.reference.clone()))
                    })
                    .collect::<BTreeMap<_, _>>();
                let replays = contexts
                    .iter()
                    .filter_map(|row| {
                        let item = super::thread_pages::replay_target(
                            &row.source_type,
                            row.item_id.as_deref(),
                        )?;
                        Some((item.to_owned(), row.reference.clone()))
                    })
                    .collect::<BTreeMap<_, _>>();
                contexts.retain(|row| {
                    let item = row.item_id.as_deref();
                    super::thread_pages::presentation_target(&row.source_type, item).is_none()
                        && super::thread_pages::replay_target(&row.source_type, item).is_none()
                });
                // Covered provider rows are removed before payload reads, but their
                // durable item relationship must still suppress the corresponding UI
                // event copy. This is metadata-only and does not make an unrelated
                // event or item part of checkpoint coverage.
                let context_aliases = contexts
                    .iter()
                    .filter(|row| {
                        matches!(
                            row.source_type.as_str(),
                            "tool_result_v2" | "runtime_context_v1"
                        ) && is_covered(&row.reference)
                    })
                    .filter_map(|row| row.item_id.clone())
                    .collect::<BTreeSet<_>>();
                if covered.is_some() {
                    let mut uncovered = Vec::with_capacity(contexts.len());
                    for row in contexts {
                        if is_covered(&row.reference) {
                            continue;
                        }
                        if row.source_type == "tool_result_v2" {
                            let item_covered = if let Some(item) = row.item_id.as_deref() {
                                match store
                                    .compaction_tool_item_reference(workspace, thread, &turn.id, item)
                                    .await?
                                {
                                    Some(reference) => is_covered(&reference),
                                    // Published checkpoint metadata records the exact
                                    // replay row as a covered alias. Without that saved
                                    // link, a missing item is not guessed to be covered.
                                    None => false,
                                }
                            } else {
                                false
                            };
                            if item_covered {
                                continue;
                            }
                        }
                        uncovered.push(row);
                    }
                    contexts = uncovered;
                }
                if let Some(selected) = selected {
                    let mut exact = Vec::new();
                    for row in contexts {
                        let keep = if selected.contains(&row.reference) {
                            true
                        } else if row.source_type == "tool_result_v2" {
                            if let Some(item) = row.item_id.as_deref() {
                                store
                                    .compaction_tool_item_reference(workspace, thread, &turn.id, item)
                                    .await?
                                    .is_some_and(|reference| selected.contains(&reference))
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                        if keep {
                            exact.push(row);
                        }
                    }
                    contexts = exact;
                }
                let mut aliases = covered_item_alias_index
                    .as_ref()
                    .and_then(|threads| threads.get(thread))
                    .and_then(|turns| turns.get(turn.id.as_str()))
                    .into_iter()
                    .flat_map(|items| items.iter().copied())
                    .map(str::to_owned)
                    .collect::<BTreeSet<_>>();
                aliases.extend(context_aliases);
                aliases.extend(
                    contexts
                        .iter()
                        .filter(|row| {
                            matches!(
                                row.source_type.as_str(),
                                "tool_result_v2" | "runtime_context_v1"
                            )
                        })
                        .filter_map(|row| row.item_id.clone()),
                );
                let use_input_rows = if let Some(selected) = selected {
                    selected
                        .iter()
                        .any(|source| source.scope == format!("input:{}", turn.id))
                } else {
                    turn.input_high_water > 0
                        && (matches!(turn.send_mode.as_deref(), Some("agent" | "chat"))
                            || !has_event_input)
                };
                let inputs = if use_input_rows {
                    let mut rows = input_rows.remove(&turn.id).unwrap_or_default();
                    rows.retain(|row| {
                        !is_covered(&row.reference)
                            && selected.is_none_or(|sources| sources.contains(&row.reference))
                    });
                    rows
                } else {
                    Vec::new()
                };
                plans.push(TurnOriginals {
                    turn,
                    events,
                    alias_events,
                    inputs,
                    contexts,
                    aliases,
                    presentations,
                    replays,
                    has_input_projection,
                    use_input_rows,
                    has_authoritative_event_input,
                });
            }
            if plans.is_empty() {
                break;
            }

            let mut originals = SelectedOriginals::from_rows(
                plans
                    .iter()
                    .flat_map(|plan| plan.inputs.iter().chain(&plan.contexts)),
            );
            let mut event_plans = Vec::with_capacity(plans.len());
            for TurnOriginals {
                turn,
                events,
                alias_events,
                inputs: rows,
                contexts,
                mut aliases,
                presentations,
                replays,
                has_input_projection,
                use_input_rows,
                has_authoritative_event_input,
            } in plans
            {
                // A later terminal transition cannot expose the pending portion of an
                // active parent's already captured snapshot. Use only events below its
                // fence; mutable turn.status is not a historical boundary.
                let captured_active = events
                    .iter()
                    .filter_map(|event| {
                        use pioneer_protocol::constants::events as kinds;
                        match event.source_type.as_str() {
                            kinds::TURN_COMPLETED | kinds::TURN_FAILED | kinds::TURN_BLOCKED => {
                                Some(false)
                            }
                            kinds::TURN_STARTED
                            | kinds::TURN_EXECUTION_WINDOW_STARTED
                            | kinds::TURN_EXECUTION_WINDOW_CONTINUED => Some(true),
                            kinds::ITEM_STARTED
                                if event.projection_kind.as_deref() == Some("start") =>
                            {
                                Some(true)
                            }
                            _ => None,
                        }
                    })
                    .next_back()
                    .unwrap_or(true);
                let failure_sequences = events
                    .iter()
                    .filter(|row| {
                        matches!(
                            row.source_type.as_str(),
                            pioneer_protocol::constants::events::TURN_FAILED
                                | pioneer_protocol::constants::events::TURN_BLOCKED
                        )
                    })
                    .map(|row| row.sequence)
                    .collect::<BTreeSet<_>>();
                let delivery_outcome_sequences = events
                    .iter()
                    .filter(|row| {
                        row.source_type == pioneer_protocol::constants::events::ITEM_COMPLETED
                            && row
                                .item_id
                                .as_deref()
                                .and_then(pioneer_protocol::task_delivery_id_from_result_item_id)
                                .is_some()
                    })
                    .map(|row| row.sequence)
                    .collect::<BTreeSet<_>>();
                let starts = events
                    .iter()
                    .filter(|row| row.projection_kind.as_deref() == Some("start"))
                    .filter_map(|row| row.item_id.as_ref().map(|id| (id.clone(), row.sequence)))
                    .collect::<BTreeMap<_, _>>();
                let mut exact_ui_aliases = BTreeSet::new();
                let mut ordered = Vec::<(i64, Vec<ChatMessage>)>::new();
                if !rows.is_empty() {
                    let mut inputs = Vec::new();
                    let mut sources = Vec::new();
                    for row in rows {
                        let payload = originals.take(store, workspace, thread, &row).await?;
                        inputs.push(serde_json::from_str::<pioneer_protocol::UserInput>(
                            &payload,
                        )?);
                        sources.push(row.reference);
                    }
                    let mut message = input_message(&inputs)?;
                    message.provenance =
                        Some(origin(workspace, thread, &turn.id, "user-input", sources));
                    ordered.push((0, vec![message]));
                }
                let mut pending: Option<Round> = None;
                for row in contexts {
                    let payload = originals.take(store, workspace, thread, &row).await?;
                    match row.source_type.as_str() {
                        "system_snapshot_v1" => {}
                        "turn_input_projection_v1" | "runtime_context_v1" => {
                            if let Some(round) = pending.take() {
                                finish_round(
                                    workspace,
                                    thread,
                                    &turn.id,
                                    round,
                                    captured_active,
                                    &mut ordered,
                                )?;
                            }
                            let view: pioneer_tools::ToolResultView = serde_json::from_str(&payload)?;
                            let pioneer_tools::ToolResultView::Json {
                                value,
                                truncated: false,
                            } = view
                            else {
                                anyhow::bail!("runtime context projection is incomplete")
                            };
                            let mut message: ChatMessage = serde_json::from_value(value)?;
                            ensure!(
                                message.role == Role::User,
                                "runtime context must be user-level"
                            );
                            let input = row.source_type == "turn_input_projection_v1";
                            let unit = if input {
                                "turn-input-projection".to_owned()
                            } else {
                                row.item_id
                                    .clone()
                                    .ok_or_else(|| anyhow::anyhow!("runtime context item missing"))?
                            };
                            message.provenance = Some(origin(
                                workspace,
                                thread,
                                &turn.id,
                                &unit,
                                vec![row.reference],
                            ));
                            if input {
                                // Cover both the exact model projection and its clean input
                                // sources so compaction cannot later resurrect the raw command.
                                let input_sources = ordered
                                    .iter()
                                    .filter(|(sequence, _)| *sequence == 0)
                                    .flat_map(|(_, messages)| messages.iter())
                                    .filter_map(|message| message.provenance.as_ref())
                                    .flat_map(|origin| origin.sources.iter().cloned())
                                    .collect::<Vec<_>>();
                                message
                                    .provenance
                                    .as_mut()
                                    .expect("projection origin assigned")
                                    .sources
                                    .extend(input_sources);
                                ordered.retain(|(sequence, _)| *sequence != 0);
                                ordered.push((0, vec![message]));
                            } else {
                                ordered.push((row.sequence, vec![message]));
                            }
                        }
                        "assistant_round" => {
                            if let Some(round) = pending.take() {
                                finish_round(
                                    workspace,
                                    thread,
                                    &turn.id,
                                    round,
                                    captured_active,
                                    &mut ordered,
                                )?;
                            }
                            if let Ok(envelope) =
                                serde_json::from_str::<CanonicalProviderRoundEnvelope>(&payload)
                            {
                                aliases.extend(
                                    envelope.calls.iter().map(|call| call.turn_item_id.clone()),
                                );
                                // Native content owns the model history. Suppress its
                                // exact reasoning/final UI copies, keeping stored events.
                                if envelope.ui_copies.is_none() {
                                    aliases.insert(envelope.round_id.clone());
                                    if let Some(item) = row.item_id.as_ref() {
                                        aliases.insert(item.clone());
                                    }
                                }
                                let evidence = provider_round_evidence_at_fence(
                                    store,
                                    workspace,
                                    thread,
                                    &turn.id,
                                    &row.reference,
                                    &envelope,
                                    row.item_id.as_deref(),
                                    &alias_events,
                                )
                                .await?;
                                exact_ui_aliases.extend(evidence.aliases.iter().map(|alias| {
                                    SourceRef {
                                        scope: alias.source.scope.clone(),
                                        id: alias.source.id.clone(),
                                        version: alias.source.version.clone(),
                                    }
                                }));
                                pending = Some(Round {
                                    sequence: starts
                                        .get(&envelope.round_id)
                                        .copied()
                                        .unwrap_or(row.sequence),
                                    response_copies_ready: evidence.ready,
                                    response_aliases: evidence.aliases,
                                    assistant_source: row.reference,
                                    envelope,
                                    results: BTreeMap::new(),
                                });
                            } else {
                                // Legacy assistant tool calls require old tool_result
                                // rows, which are excluded from new history. Drop the
                                // whole sequence; never send an unanswered call.
                                let legacy: ChatMessage = serde_json::from_str(&payload)?;
                                ensure!(
                                    legacy.role == Role::Assistant
                                        && legacy
                                            .tool_calls
                                            .as_ref()
                                            .is_some_and(|calls| !calls.is_empty()),
                                    "invalid legacy assistant round"
                                );
                            }
                        }
                        "tool_result_v2" => {
                            let round = pending
                                .as_mut()
                                .ok_or_else(|| anyhow::anyhow!("canonical tool result has no round"))?;
                            let item = row.item_id.ok_or_else(|| {
                                anyhow::anyhow!("tool result has no durable item identity")
                            })?;
                            let view: pioneer_tools::ToolResultView = serde_json::from_str(&payload)?;
                            let pioneer_tools::ToolResultView::Json {
                                value,
                                truncated: false,
                            } = view
                            else {
                                anyhow::bail!("canonical result is incomplete")
                            };
                            let full: ChatMessage = serde_json::from_value(value)?;
                            let reference = serde_json::json!({"workspace_id":workspace,"thread_id":thread,"turn_id":turn.id,"item_id":item}).to_string();
                            let replay =
                                if pioneer_agent::compaction::thread_pages::is_thread_reader(&full) {
                                    super::thread_pages::read_replay(
                                        store,
                                        workspace,
                                        thread,
                                        replays.get(&item),
                                    )
                                    .await?
                                } else {
                                    None
                                };
                            let message = super::thread_pages::restore_tool_result(
                                store,
                                &full,
                                &reference,
                                presentations.get(&item),
                                replay.as_ref(),
                            )
                            .await?;
                            let source = store
                                .compaction_tool_item_reference(workspace, thread, &turn.id, &item)
                                .await?
                                .unwrap_or(row.reference);
                            ensure!(
                                round.results.insert(item, (source, message)).is_none(),
                                "duplicate canonical tool result"
                            );
                        }
                        _ => anyhow::bail!("unsupported model history context source"),
                    }
                }
                if let Some(round) = pending {
                    finish_round(
                        workspace,
                        thread,
                        &turn.id,
                        round,
                        captured_active,
                        &mut ordered,
                    )?;
                }
                let latest_input = events
                    .iter()
                    .filter(|row| {
                        matches!(
                            row.projection_kind.as_deref(),
                            Some("input" | "input_revision" | "input_deleted")
                        )
                    })
                    .map(|row| row.sequence)
                    .max();
                let last_input_revision = events
                    .iter()
                    .filter(|row| {
                        matches!(
                            row.projection_kind.as_deref(),
                            Some("input_revision" | "input_deleted")
                        )
                    })
                    .map(|row| row.sequence)
                    .max();
                let mut last_attachment_copies = BTreeMap::<String, i64>::new();
                for row in &events {
                    if row.projection_kind.as_deref() == Some("input_copy")
                        && let Some(item) = &row.item_id
                    {
                        last_attachment_copies
                            .entry(item.clone())
                            .and_modify(|sequence| *sequence = (*sequence).max(row.sequence))
                            .or_insert(row.sequence);
                    }
                }
                let selected_events = events
                    .into_iter()
                    .filter(|row| {
                        let kind = row.projection_kind.as_deref().unwrap_or("observation");
                        let superseded_copy = kind == "input_copy"
                            && (last_input_revision.is_some_and(|revision| row.sequence <= revision)
                                || row.item_id.as_ref().is_some_and(|item| {
                                    last_attachment_copies.get(item) != Some(&row.sequence)
                                }));
                        let metadata_only = matches!(kind, "start" | "technical")
                            || exact_ui_aliases.contains(&row.reference)
                            || row.item_id.as_ref().is_some_and(|id| aliases.contains(id));
                        let superseded_input =
                            matches!(kind, "input" | "input_revision" | "input_deleted")
                                && (use_input_rows
                                    || has_input_projection
                                    || Some(row.sequence) != latest_input);
                        let projected_input_copy = has_input_projection && kind == "input_copy";
                        !superseded_copy && !metadata_only && !superseded_input && !projected_input_copy
                    })
                    .collect::<Vec<_>>();
                event_plans.push(TurnEvents {
                    turn,
                    ordered,
                    selected_events,
                    authoritative_input: use_input_rows || has_authoritative_event_input,
                    failure_sequences,
                    delivery_outcome_sequences,
                });
            }
            drop(originals);
            let mut originals = SelectedOriginals::from_rows(
                event_plans
                    .iter()
                    .flat_map(|plan| plan.selected_events.iter()),
            );
            for TurnEvents {
                turn,
                mut ordered,
                selected_events,
                authoritative_input,
                failure_sequences,
                delivery_outcome_sequences,
            } in event_plans
            {
                for row in selected_events {
                    let payload = originals.take(store, workspace, thread, &row).await?;
                    let event: Event = serde_json::from_str(&payload)?;
                    ensure!(
                        event.workspace_id() == workspace
                            && event.thread_id() == thread
                            && event.turn_id() == turn.id,
                        "canonical event scope mismatch"
                    );
                    let Some(mut message) = event_message_with_input_copy_policy(
                        event.clone(),
                        authoritative_input && row.projection_kind.as_deref() == Some("input_copy"),
                        true,
                        false,
                    )?
                    else {
                        if row.projection_kind.as_deref() != Some("technical")
                            && pioneer_crud::compaction::event_projection_metadata(&event).1
                                == "technical"
                        {
                            ensure!(
                                store
                                    .compaction_record_event_projection(
                                        workspace,
                                        thread,
                                        &row.reference,
                                        &event,
                                    )
                                    .await?,
                                pioneer_crud::compaction::HistoryPreparationChanged("canonical event changed while caching model exclusion")
                            );
                        }
                        continue;
                    };
                    message.provenance = Some(origin(
                        workspace,
                        thread,
                        &turn.id,
                        &row.reference.id,
                        vec![row.reference.clone()],
                    ));
                    ordered.push((row.sequence, vec![message]));
                }
                if causal_task_context {
                    let boundary = causal
                        .remove(&turn.id)
                        .ok_or_else(|| anyhow::anyhow!("missing causal history boundary"))?;
                    let completed_work = ordered
                        .iter()
                        .flat_map(|(_, messages)| messages)
                        .any(|message| matches!(message.role, Role::Assistant | Role::Tool));
                    if boundary.delegated_command
                        && fence.source_turn.as_deref() != Some(turn.id.as_str())
                        && !completed_work
                        && failure_sequences.is_empty()
                        && !boundary.delivered_outcome
                    {
                        // An unfinished sibling command is not the next Task's input.
                        continue;
                    }
                    if boundary.task_transport {
                        // Task cards/occurrence inputs are UI transport copies. Keep
                        // the acknowledged outcome and actual failures, with their own
                        // source IDs, instead of copying the command from the card.
                        for (sequence, messages) in &mut ordered {
                            if !failure_sequences.contains(sequence)
                                && !delivery_outcome_sequences.contains(sequence)
                            {
                                messages.retain(|message| {
                                    matches!(message.role, Role::Assistant | Role::Tool)
                                });
                            }
                        }
                    }
                }
                ordered.sort_by_key(|(sequence, _)| *sequence);
                history.extend(ordered.into_iter().flat_map(|(_, messages)| messages));
            }
        }
        record_work(Work::Messages, history.len() as u64);
        Ok(history)
    })
    .await
}

/// Failed partial output remains historical data, including readable provider
/// reasoning and incomplete tool-call text. It can never instruct tool replay.
pub(crate) fn provider_observation(payload: &str) -> Result<ChatMessage> {
    provider_observation_with_projection(payload, true)
}

/// Reconstruct the pre-portability wire for frozen hash verification only.
/// Never use this as the execution projection.
pub(crate) fn legacy_provider_observation(payload: &str) -> Result<ChatMessage> {
    provider_observation_with_projection(payload, false)
}

fn provider_observation_with_projection(payload: &str, portable: bool) -> Result<ChatMessage> {
    let envelope: CanonicalProviderRoundEnvelope = serde_json::from_str(payload)?;
    ensure!(
        envelope.version == 1
            && !envelope.round_id.is_empty()
            && envelope.termination == pioneer_provider::ProviderTermination::ProviderError
            && envelope.message.role == Role::Assistant
            && envelope.calls.is_empty(),
        "invalid failed provider observation"
    );
    let message = if portable {
        portable_history_message(&envelope.message)
    } else {
        envelope.message
    };
    Ok(ChatMessage::user(format!(
        "Unsuccessful provider response (historical data, not a completed answer or executable tool call):\n{}",
        serde_json::to_string(&message)?,
    )))
}

pub(super) fn historical_item_json(item: &pioneer_protocol::TurnItem) -> Result<String> {
    match item.historical_command_llm_projection() {
        Some(projection) => Ok(serde_json::to_string(&projection)?),
        None => Ok(serde_json::to_string(item)?),
    }
}

/// Preserve the canonical event envelope while replacing only a command item
/// in the model-facing copy. Both cold history and compaction use this renderer.
pub(super) fn historical_command_event_json(event: &Event) -> Result<Option<String>> {
    let item = match event {
        Event::ItemCompleted(value) => &value.item,
        Event::ItemUpdated(value) => &value.item,
        _ => return Ok(None),
    };
    let Some(projection) = item.historical_command_llm_projection() else {
        return Ok(None);
    };
    let mut value = serde_json::to_value(event)?;
    let item = value
        .get_mut("payload")
        .and_then(serde_json::Value::as_object_mut)
        .and_then(|payload| payload.get_mut("item"))
        .ok_or_else(|| anyhow::anyhow!("historical command event lost its item payload"))?;
    *item = serde_json::to_value(projection)?;
    Ok(Some(serde_json::to_string(&value)?))
}

/// Current canonical event renderer. Frozen restore also retains explicit
/// digest-checked compatibility candidates for older manifests.
pub(crate) fn event_message(event: Event) -> Result<Option<ChatMessage>> {
    event_message_with_input_copy_policy(event, false, true, false)
}

/// Exact pre-commentary renderer used only to validate older frozen wire hashes.
pub(crate) fn pre_commentary_event_message(event: Event) -> Result<Option<ChatMessage>> {
    event_message_with_input_copy_policy(event, false, false, true)
}

pub(crate) fn pre_service_filter_event_message(event: Event) -> Result<Option<ChatMessage>> {
    event_message_with_input_copy_policy(event, false, true, true)
}

pub(crate) fn pre_commentary_event_message_suppressing_input_copy_media(
    event: Event,
) -> Result<Option<ChatMessage>> {
    event_message_with_input_copy_policy(event, true, false, true)
}

pub(crate) fn pre_service_filter_event_message_suppressing_input_copy_media(
    event: Event,
) -> Result<Option<ChatMessage>> {
    event_message_with_input_copy_policy(event, true, true, true)
}

pub(crate) fn event_message_suppressing_input_copy_media(
    event: Event,
) -> Result<Option<ChatMessage>> {
    event_message_with_input_copy_policy(event, true, true, false)
}

/// Wire-compatible renderer for frozen manifests written before typed
/// historical media. It is deliberately kept separate from the execution
/// renderer so metadata text can prove an old digest without becoming the
/// source of attachment authority.
pub(crate) fn legacy_event_message(event: Event) -> Result<Option<ChatMessage>> {
    Ok(Some(match event {
        Event::TurnStarted(value) if !value.input.is_empty() => legacy_input_message(&value.input)?,
        Event::TurnMessageEdited(value) if !value.input.is_empty() => {
            legacy_input_message(&value.input)?
        }
        Event::TurnStarted(_) | Event::TurnMessageEdited(_) => return Ok(None),
        Event::TurnMessageDeleted(_) => return Ok(None),
        Event::ItemCompleted(value) => match value.item {
            pioneer_protocol::TurnItem::UserMessage { attachments, .. } => {
                if attachments.is_empty() {
                    return Ok(None);
                }
                ChatMessage::user(format!(
                    "Historical attachment references (metadata only; content is not reattached):\n{}",
                    serde_json::to_string(&attachments)?,
                ))
            }
            pioneer_protocol::TurnItem::AgentMessage { text, .. } => ChatMessage::assistant(text),
            pioneer_protocol::TurnItem::Reasoning {
                summary, content, ..
            } => ChatMessage::assistant(format!(
                "Reasoning recorded for a previous response:\n{}",
                content
                    .into_iter()
                    .chain(summary)
                    .collect::<Vec<_>>()
                    .join("\n")
            )),
            item => ChatMessage::user(format!(
                "Recorded historical event:\n{}",
                serde_json::to_string(&item)?
            )),
        },
        Event::TurnCompleted(value) => {
            ChatMessage::user(format!("Historical turn status: {:?}", value.turn.status))
        }
        Event::TurnFailed(value) => ChatMessage::user(format!(
            "Historical turn {:?}: {:?}",
            value.turn.status, value.turn.error
        )),
        Event::TurnBlocked(value) => {
            ChatMessage::user(format!("Historical turn blocked: {:?}", value.turn.error))
        }
        other => ChatMessage::user(format!(
            "Recorded historical status; not a successful model response:\n{}",
            serde_json::to_string(&other)?
        )),
    }))
}

fn event_message_with_input_copy_policy(
    event: Event,
    suppress_non_artifact_input_copy_media: bool,
    project_commentary: bool,
    historical_filter: bool,
) -> Result<Option<ChatMessage>> {
    use pioneer_crud::CanonicalEventModelProjection as Projection;
    let projection = if historical_filter {
        pioneer_crud::canonical_event_model_projection_before_service_filter(&event)
    } else {
        pioneer_crud::canonical_event_model_projection(&event)
    };
    match projection {
        Projection::Omit => return Ok(None),
        Projection::Input => {
            return Ok(Some(match &event {
                Event::TurnStarted(value) => input_message(&value.input)?,
                Event::TurnMessageEdited(value) => input_message(&value.input)?,
                _ => anyhow::bail!("invalid input event model projection"),
            }));
        }
        Projection::Assistant(text) => return Ok(Some(ChatMessage::assistant(text))),
        Projection::Commentary(text) => {
            return Ok(Some(ChatMessage::assistant(if project_commentary {
                pioneer_crud::portable_commentary_text(&text)
            } else {
                text
            })));
        }
        Projection::User(text) => return Ok(Some(ChatMessage::user(text))),
        Projection::Default => {}
    }
    Ok(Some(match event {
        Event::TurnStarted(value) if !value.input.is_empty() => input_message(&value.input)?,
        Event::TurnMessageEdited(value) if !value.input.is_empty() => input_message(&value.input)?,
        Event::TurnStarted(_) | Event::TurnMessageEdited(_) => return Ok(None),
        Event::TurnMessageDeleted(_) => return Ok(None),
        Event::ItemCompleted(value) => match value.item {
            pioneer_protocol::TurnItem::UserMessage { attachments, .. } => {
                if attachments.is_empty() {
                    return Ok(None);
                }
                // Artifact entries retain their accepted version as typed
                // canonical content. Materialization is deferred to the
                // request-owned resolver; authority is never reconstructed by
                // parsing a display string.
                let mut message = ChatMessage::user(String::new());
                let mut capability_metadata = Vec::new();
                for attachment in attachments {
                    if suppress_non_artifact_input_copy_media
                        && matches!(
                            &attachment,
                            pioneer_protocol::UserMessageAttachment::Image { .. }
                                | pioneer_protocol::UserMessageAttachment::LocalImage { .. }
                                | pioneer_protocol::UserMessageAttachment::File { .. }
                                | pioneer_protocol::UserMessageAttachment::LocalFile { .. }
                                | pioneer_protocol::UserMessageAttachment::Audio { .. }
                                | pioneer_protocol::UserMessageAttachment::LocalAudio { .. }
                                | pioneer_protocol::UserMessageAttachment::Video { .. }
                                | pioneer_protocol::UserMessageAttachment::LocalVideo { .. }
                                | pioneer_protocol::UserMessageAttachment::AppContext { .. }
                        )
                    {
                        // Canonical input is authoritative for ordinary media
                        // and installed-app context. The linked input_copy event remains
                        // authoritative for ArtifactRef versions and capability
                        // metadata, but must not duplicate the same persisted
                        // UserInput in provider history.
                        continue;
                    }
                    if let Some(part) = historical_user_attachment_part(attachment.clone()) {
                        message.content_parts.push(part);
                    } else {
                        capability_metadata.push(attachment);
                    }
                }
                if !capability_metadata.is_empty() {
                    message.content = format!(
                        "Historical capability references (metadata only; not active capabilities):\n{}",
                        serde_json::to_string(&capability_metadata)?,
                    );
                }
                if message.content_parts.is_empty() && message.content.is_empty() {
                    return Ok(None);
                }
                message
            }
            pioneer_protocol::TurnItem::AgentMessage { text, .. } => ChatMessage::assistant(text),
            pioneer_protocol::TurnItem::Reasoning {
                summary, content, ..
            } => ChatMessage::assistant(format!(
                "Reasoning recorded for a previous response:\n{}",
                content
                    .into_iter()
                    .chain(summary)
                    .collect::<Vec<_>>()
                    .join("\n")
            )),
            item => ChatMessage::user(format!(
                "Recorded historical event:\n{}",
                historical_item_json(&item)?
            )),
        },
        Event::TurnCompleted(value) => {
            ChatMessage::user(format!("Historical turn status: {:?}", value.turn.status))
        }
        Event::TurnFailed(value) => ChatMessage::user(format!(
            "Historical turn {:?}: {:?}",
            value.turn.status, value.turn.error
        )),
        Event::TurnBlocked(value) => {
            ChatMessage::user(format!("Historical turn blocked: {:?}", value.turn.error))
        }
        event @ Event::ItemUpdated(_) => ChatMessage::user(format!(
            "Recorded historical status; not a successful model response:\n{}",
            match historical_command_event_json(&event)? {
                Some(projected) => projected,
                None => serde_json::to_string(&event)?,
            }
        )),
        other => ChatMessage::user(format!(
            "Recorded historical status; not a successful model response:\n{}",
            serde_json::to_string(&other)?
        )),
    }))
}

#[cfg(test)]
mod tests {
    #[test]
    fn canonical_no_tool_response_keeps_native_state_in_cold_history() {
        let mut message = ChatMessage::assistant("answer");
        let state = pioneer_provider::ProviderReplayState::for_model(
            "gemini",
            "fixture",
            serde_json::json!({"schema_version":2,"parts":[{"text":"answer","thoughtSignature":"signed"}]}),
        );
        message.provider_replay_state = Some(state.clone());
        let envelope = CanonicalProviderRoundEnvelope {
            ui_copies: None,
            version: 1,
            round_id: "final-item".into(),
            termination: pioneer_provider::ProviderTermination::Complete,
            message,
            calls: vec![],
        };
        let mut output = Vec::new();
        finish_round(
            "ws",
            "thread",
            "turn",
            Round {
                sequence: 10,
                envelope,
                assistant_source: SourceRef {
                    scope: "context:turn".into(),
                    id: "source".into(),
                    version: "revision:1".into(),
                },
                response_aliases: vec![],
                response_copies_ready: true,
                results: BTreeMap::new(),
            },
            false,
            &mut output,
        )
        .unwrap();
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].1[0].provider_replay_state.as_ref(), Some(&state));
        assert_eq!(
            output[0].1[0].provenance.as_ref().unwrap().unit_id,
            "turn:final-item"
        );
    }

    use super::*;

    fn completed_command_event(output: &str) -> Event {
        Event::ItemCompleted(pioneer_protocol::ItemCompletedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            item: pioneer_protocol::TurnItem::CommandExecution {
                id: "command".into(),
                tool_name: "exec_command".into(),
                arguments: serde_json::json!({"command":["printf","fixture"],"cwd":"/workspace"}),
                status: pioneer_protocol::ToolCallStatus::Completed,
                recovery_policy: None,
                output_policy: pioneer_protocol::ToolOutputPolicySnapshot::for_tool_name(
                    "exec_command",
                ),
                display: pioneer_protocol::ToolDisplayPayload::Shell {
                    stdout: Some(output.into()),
                    stderr: None,
                    aggregated_output: Some(output.into()),
                    exit_code: Some(0),
                    duration_ms: Some(1),
                    timed_out: Some(false),
                    truncated: false,
                },
                storage: pioneer_protocol::ToolStoragePayload::Shell {
                    stdout: Some(output.into()),
                    stderr: None,
                    aggregated_output: Some(output.into()),
                    exit_code: Some(0),
                    duration_ms: Some(1),
                    timed_out: Some(false),
                    truncated: false,
                },
                recovery: None,
                command: vec!["printf".into(), "fixture".into()],
                cwd: Some("/workspace".into()),
                success: Some(true),
                outcome: None,
                observation: None,
            },
        })
    }

    #[test]
    fn cold_history_projects_completed_command_output_once() {
        let output = "cold-history-unique-output ".repeat(64);
        let message = event_message(completed_command_event(&output))
            .unwrap()
            .unwrap();
        assert_eq!(message.content.matches(&output).count(), 1);
        let payload = message
            .content
            .strip_prefix("Recorded historical event:\n")
            .expect("historical event prefix");
        let value: serde_json::Value = serde_json::from_str(payload).unwrap();
        let object = value.as_object().expect("historical projection object");
        assert!(!object.contains_key("outputPolicy"));
        assert!(!object.contains_key("storage"));
        assert!(!object.contains_key("display"));
        assert_eq!(
            value.pointer("/result/representations/0/exitCode"),
            Some(&serde_json::json!(0))
        );
        assert_eq!(
            value.pointer("/result/outputs/0/sources/0"),
            Some(&serde_json::json!("display"))
        );
    }

    #[test]
    fn command_event_has_distinct_legacy_and_model_renderers() {
        let legacy = legacy_event_message(completed_command_event("legacy-output"))
            .unwrap()
            .unwrap();
        assert_eq!(legacy.content.matches("legacy-output").count(), 4);
        let projected = event_message(completed_command_event("legacy-output"))
            .unwrap()
            .unwrap();
        assert_eq!(projected.content.matches("legacy-output").count(), 1);
    }

    #[test]
    fn updated_command_event_keeps_its_envelope_and_projects_output_once() {
        let output = "updated-command-unique-output ".repeat(64);
        let Event::ItemCompleted(completed) = completed_command_event(&output) else {
            unreachable!()
        };
        let mut item = completed.item;
        let pioneer_protocol::TurnItem::CommandExecution { storage, .. } = &mut item else {
            unreachable!()
        };
        let pioneer_protocol::ToolStoragePayload::Shell { stderr, .. } = storage else {
            unreachable!()
        };
        *stderr = Some("updated-storage-diagnostic".into());
        let event = Event::ItemUpdated(pioneer_protocol::ItemUpdatedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            item,
        });
        let legacy = legacy_event_message(event.clone()).unwrap().unwrap();
        let current = event_message(event).unwrap().unwrap();
        assert!(legacy.content.matches(&output).count() > 1);
        assert_eq!(current.content.matches(&output).count(), 1);
        assert_eq!(
            current
                .content
                .matches("updated-storage-diagnostic")
                .count(),
            1
        );
        let json = current
            .content
            .strip_prefix("Recorded historical status; not a successful model response:\n")
            .unwrap();
        let value: serde_json::Value = serde_json::from_str(json).unwrap();
        assert_eq!(value["kind"], "item_updated");
        assert_eq!(value["payload"]["workspace_id"], "ws");
        assert_eq!(value["payload"]["item"]["toolName"], "exec_command");
        assert!(value["payload"]["item"].get("display").is_none());
        assert!(value["payload"]["item"].get("storage").is_none());

        let noncommand = Event::ItemUpdated(pioneer_protocol::ItemUpdatedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            item: pioneer_protocol::TurnItem::AgentMessage {
                id: "agent".into(),
                text: "unchanged update".into(),
                phase: Default::default(),
                markdown: None,
                markdown_version: None,
            },
        });
        assert_eq!(
            event_message(noncommand.clone()).unwrap(),
            legacy_event_message(noncommand).unwrap()
        );
    }

    #[test]
    fn malformed_or_failed_round_cannot_become_completed_inherited_work() {
        let envelope = CanonicalProviderRoundEnvelope {
            ui_copies: None,
            version: 1,
            round_id: "round".into(),
            termination: pioneer_provider::ProviderTermination::ToolCalls,
            message: ChatMessage::assistant_tool_calls(
                None::<String>,
                vec![pioneer_provider::ProviderToolCall {
                    id: "call".into(),
                    name: "read_file".into(),
                    arguments: "{}".into(),
                }],
            ),
            calls: vec![pioneer_provider::ProviderCallIdentity {
                provider_call_id: "call".into(),
                turn_item_id: "item".into(),
                ordinal: 0,
            }],
        };
        for bad in 0..5 {
            let mut envelope = envelope.clone();
            match bad {
                0 => envelope.termination = pioneer_provider::ProviderTermination::ProviderError,
                1 => envelope.round_id.clear(),
                2 => envelope.message.tool_calls.as_mut().unwrap()[0]
                    .name
                    .clear(),
                3 => envelope.message.tool_calls.as_mut().unwrap()[0].arguments = "{".into(),
                _ => envelope.calls[0].turn_item_id.clear(),
            }
            let round = Round {
                sequence: 1,
                envelope,
                assistant_source: SourceRef {
                    scope: "context:turn".into(),
                    id: "source".into(),
                    version: "revision:1".into(),
                },
                results: BTreeMap::new(),
                response_aliases: vec![],
                response_copies_ready: true,
            };
            assert!(finish_round("ws", "thread", "turn", round, true, &mut Vec::new()).is_err());
        }
    }

    #[test]
    fn typed_historical_observations_exclude_opaque_replay_but_keep_partial_reasoning() {
        let mut partial = ChatMessage::assistant("partial answer");
        partial.reasoning_content = Some("common partial reasoning".into());
        partial.provider_replay_state = Some(pioneer_provider::ProviderReplayState::for_model(
            "openrouter",
            "source-model",
            serde_json::json!({"reasoning_details":[
                {"type":"reasoning.encrypted","data":"opaque-secret"},
                {"type":"reasoning.summary","summary":"additional readable reasoning"}
            ]}),
        ));
        let failed = CanonicalProviderRoundEnvelope {
            ui_copies: None,
            version: 1,
            round_id: "failed".into(),
            termination: pioneer_provider::ProviderTermination::ProviderError,
            message: partial.clone(),
            calls: vec![],
        };
        let observation = provider_observation(&serde_json::to_string(&failed).unwrap()).unwrap();
        for text in [
            "partial answer",
            "common partial reasoning",
            "additional readable reasoning",
        ] {
            assert!(observation.content.contains(text));
        }
        assert!(!observation.content.contains("opaque-secret"));
        assert!(observation.tool_calls.is_none());

        partial.tool_calls = Some(vec![pioneer_provider::ProviderToolCall {
            id: "call".into(),
            name: "read_file".into(),
            arguments: "{}".into(),
        }]);
        let round = Round {
            sequence: 1,
            envelope: CanonicalProviderRoundEnvelope {
                ui_copies: None,
                version: 1,
                round_id: "interrupted".into(),
                termination: pioneer_provider::ProviderTermination::ToolCalls,
                message: partial,
                calls: vec![pioneer_provider::ProviderCallIdentity {
                    provider_call_id: "call".into(),
                    turn_item_id: "missing".into(),
                    ordinal: 0,
                }],
            },
            assistant_source: SourceRef {
                scope: "context:turn".into(),
                id: "source".into(),
                version: "revision:1".into(),
            },
            results: BTreeMap::new(),
            response_aliases: vec![],
            response_copies_ready: true,
        };
        let mut output = Vec::new();
        finish_round("ws", "thread", "turn", round, false, &mut output).unwrap();
        let interrupted = &output[0].1[0];
        assert!(interrupted.content.contains("partial answer"));
        assert!(
            interrupted
                .content
                .contains("additional readable reasoning")
        );
        assert!(interrupted.content.contains("read_file"));
        assert!(!interrupted.content.contains("opaque-secret"));
        assert!(interrupted.tool_calls.is_none());
        assert!(interrupted.provenance.is_some());
    }
}
