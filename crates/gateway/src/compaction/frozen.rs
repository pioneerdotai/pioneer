//! Reference-only TaskRun context snapshots. Serialization never saves message
//! bodies; restoration verifies each referenced revision and its rendered hash.
use super::delivered::VerifiedOutputReferences;
use super::*;
use anyhow::Context;
use pioneer_agent::compaction::composition::ScopedHistorySource;
use pioneer_compaction::frozen::{
    FrozenHistoryRef, FrozenInputAliasConflict, FrozenMessageRef, FrozenSourceAlias,
};
use pioneer_crud::compaction::{DeliveryCheckpointImportSource, PreparedFrozenImport};
use pioneer_observability::turn_startup::{Stage, Work, record_work, scope_current_stage};
use pioneer_provider::{
    CanonicalProviderRoundEnvelope, ChatMessage, MessageProvenance, MessageSourceAlias,
    MessageSourceIdentity, MessageSourceRef,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
static STORE_RESTORE_CALLS: std::sync::LazyLock<
    std::sync::Mutex<
        std::collections::HashMap<(usize, String), std::sync::Weak<StoreRestoreState>>,
    >,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
type ContinuitySourceLookupRegistry = std::sync::Mutex<
    std::collections::HashMap<(usize, String), std::sync::Weak<std::sync::atomic::AtomicUsize>>,
>;

#[cfg(test)]
static CONTINUITY_SOURCE_LOOKUPS: std::sync::LazyLock<ContinuitySourceLookupRegistry> =
    std::sync::LazyLock::new(Default::default);

#[cfg(test)]
pub(crate) struct ContinuitySourceLookupObserver {
    key: (usize, String),
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[cfg(test)]
impl ContinuitySourceLookupObserver {
    pub(crate) fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(test)]
impl Drop for ContinuitySourceLookupObserver {
    fn drop(&mut self) {
        CONTINUITY_SOURCE_LOOKUPS.lock().unwrap().remove(&self.key);
    }
}

#[cfg(test)]
pub(crate) fn observe_continuity_source_lookups(
    store: &CrudStore,
    workspace: &str,
) -> ContinuitySourceLookupObserver {
    let key = (
        store.database_connection().runtime_identity(),
        workspace.to_owned(),
    );
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let previous = CONTINUITY_SOURCE_LOOKUPS
        .lock()
        .unwrap()
        .insert(key.clone(), std::sync::Arc::downgrade(&calls));
    assert!(
        previous.is_none(),
        "continuity lookup observer already installed"
    );
    ContinuitySourceLookupObserver { key, calls }
}

#[cfg(test)]
#[derive(Default)]
struct StoreRestoreState {
    descriptors: std::sync::Mutex<Vec<FrozenHistoryRef>>,
    literal_pages: std::sync::atomic::AtomicUsize,
    execution_pages: std::sync::atomic::AtomicUsize,
    execution_pause: std::sync::Mutex<
        Option<(
            std::sync::Arc<tokio::sync::Notify>,
            std::sync::Arc<tokio::sync::Notify>,
        )>,
    >,
}

#[cfg(test)]
pub(crate) struct StoreRestoreObserver {
    key: (usize, String),
    state: std::sync::Arc<StoreRestoreState>,
}

#[cfg(test)]
impl StoreRestoreObserver {
    pub(crate) fn page_calls(&self) -> (usize, usize) {
        use std::sync::atomic::Ordering;
        (
            self.state.literal_pages.load(Ordering::SeqCst),
            self.state.execution_pages.load(Ordering::SeqCst),
        )
    }

    pub(crate) fn pause_next_execution_page(
        &self,
    ) -> (
        std::sync::Arc<tokio::sync::Notify>,
        std::sync::Arc<tokio::sync::Notify>,
    ) {
        let reached = std::sync::Arc::new(tokio::sync::Notify::new());
        let resume = std::sync::Arc::new(tokio::sync::Notify::new());
        let previous = self
            .state
            .execution_pause
            .lock()
            .unwrap()
            .replace((reached.clone(), resume.clone()));
        assert!(previous.is_none(), "execution pause already installed");
        (reached, resume)
    }

    pub(crate) fn calls(&self) -> usize {
        self.state.descriptors.lock().unwrap().len()
    }

    pub(crate) fn calls_for(&self, descriptor: &FrozenHistoryRef) -> usize {
        self.state
            .descriptors
            .lock()
            .unwrap()
            .iter()
            .filter(|restored| *restored == descriptor)
            .count()
    }
}

#[cfg(test)]
impl Drop for StoreRestoreObserver {
    fn drop(&mut self) {
        STORE_RESTORE_CALLS.lock().unwrap().remove(&self.key);
    }
}

#[cfg(test)]
pub(crate) fn observe_store_restores(store: &CrudStore, workspace: &str) -> StoreRestoreObserver {
    let key = (
        store.database_connection().runtime_identity(),
        workspace.to_owned(),
    );
    let state = std::sync::Arc::new(StoreRestoreState::default());
    let previous = STORE_RESTORE_CALLS
        .lock()
        .unwrap()
        .insert(key.clone(), std::sync::Arc::downgrade(&state));
    assert!(
        previous.is_none(),
        "store restore observer already installed"
    );
    StoreRestoreObserver { key, state }
}

// Observe the page wrappers so both capture and descriptor restoration count.
// The optional pause owns no database capacity and is scoped to this observer.
#[cfg(test)]
async fn observe_restore_page(store: &CrudStore, workspace: &str, execution: bool) {
    let state = STORE_RESTORE_CALLS
        .lock()
        .unwrap()
        .get(&(
            store.database_connection().runtime_identity(),
            workspace.to_owned(),
        ))
        .and_then(std::sync::Weak::upgrade);
    if let Some(state) = state {
        use std::sync::atomic::Ordering;
        if execution {
            state.execution_pages.fetch_add(1, Ordering::SeqCst);
            let pause = state.execution_pause.lock().unwrap().take();
            if let Some((reached, resume)) = pause {
                reached.notify_one();
                resume.notified().await;
            }
        } else {
            state.literal_pages.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Extend trusted execution scope by the TaskRun's durably accepted parent
/// basis. This does not change hook routing or admit arbitrary sibling history.
pub(crate) async fn execution_history_scopes(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    conversation_thread: Option<&str>,
) -> Result<BTreeSet<String>> {
    let mut allowed = BTreeSet::from([thread.to_owned()]);
    allowed.extend(conversation_thread.map(str::to_owned));
    let basis = store
        .compaction_task_basis_snapshot(workspace, thread, turn)
        .await?;
    if let Some(basis) = basis {
        allowed.extend(
            accepted_history_scopes(store, workspace, &basis.parent_thread, &basis.history_json)
                .await?,
        );
    }
    Ok(allowed)
}

/// Only call after the TaskRun/runtime snapshot's destination identity has
/// been checked. The immutable, published manifest is the accepted grant; no
/// live ancestor traversal or grant from a model-provided source is involved.
pub(crate) async fn accepted_history_scopes(
    store: &CrudStore,
    workspace: &str,
    accepted_parent: &str,
    history_json: &str,
) -> Result<BTreeSet<String>> {
    Ok(
        accepted_history_scopes_prepared(store, workspace, accepted_parent, history_json, 0)
            .await?
            .0,
    )
}

pub(super) async fn accepted_history_scopes_prepared(
    store: &CrudStore,
    workspace: &str,
    accepted_parent: &str,
    history_json: &str,
    remaining_bytes: usize,
) -> Result<(BTreeSet<String>, Option<Vec<FrozenMessageRef>>, usize)> {
    let mut allowed = BTreeSet::from([accepted_parent.to_owned()]);
    if history_json.trim_start().starts_with('[') {
        return Ok((allowed, None, 0));
    }
    let descriptor: FrozenHistoryRef = serde_json::from_str(history_json)?;
    let _frozen_hold = store
        .compaction_acquire_frozen_history(workspace, &descriptor)
        .await?;
    ensure!(
        store
            .compaction_frozen_history_owner(workspace, &descriptor)
            .await?
            .as_deref()
            == Some(accepted_parent),
        "accepted Task manifest owner does not match its destination"
    );
    let mut references = (remaining_bytes > 0).then(Vec::new);
    let mut bytes = 0usize;
    let mut ordinal = 0_u64;
    let mut digest = Sha256::new();
    while ordinal < descriptor.messages {
        let page = store
            .compaction_frozen_history_page(
                workspace,
                accepted_parent,
                &descriptor.manifest_id,
                ordinal,
            )
            .await?;
        record_work(Work::Pages, 1);
        ensure!(
            !page.is_empty(),
            "accepted Task manifest lost its reference page"
        );
        for reference in page {
            reference.validate()?;
            let encoded = digest_entry(&mut digest, &reference)?;
            allowed.insert(reference.source_thread.clone());
            allowed.extend(reference.context_thread.iter().cloned());
            bytes = bytes.saturating_add(encoded);
            if bytes > remaining_bytes {
                references = None;
            }
            if let Some(saved) = &mut references {
                saved.push(reference);
            }
            ordinal = ordinal
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("accepted manifest ordinal overflow"))?;
            ensure!(
                ordinal <= descriptor.messages,
                "accepted manifest count mismatch"
            );
        }
    }
    ensure!(
        hex::encode(digest.finalize()) == descriptor.identity_sha256,
        "accepted Task manifest digest mismatch"
    );
    let used = if references.is_some() { bytes } else { 0 };
    Ok((allowed, references, used))
}

/// Hydrate only the explicit own imports admitted with this Task basis. The
/// caller binds the new execution ID through Task admission/lineage; model or
/// client references cannot select it. H retains its original context owner.
pub(crate) async fn hydrate_accepted_own(
    store: &CrudStore,
    workspace: &str,
    parent: &str,
    history_json: &str,
    execution_thread: &str,
    messages: &mut [ChatMessage],
) -> Result<()> {
    hydrate_accepted_own_view(
        store,
        workspace,
        parent,
        history_json,
        execution_thread,
        messages,
        AcceptedHydrationView::Execution,
    )
    .await
}

/// The insert-if-absent loser restores the accepted manifest literally. Its
/// message positions are manifest ordinals, including model-invisible entries.
pub(crate) async fn hydrate_accepted_own_literal(
    store: &CrudStore,
    workspace: &str,
    parent: &str,
    history_json: &str,
    execution_thread: &str,
    messages: &mut [ChatMessage],
) -> Result<()> {
    hydrate_accepted_own_view(
        store,
        workspace,
        parent,
        history_json,
        execution_thread,
        messages,
        AcceptedHydrationView::Literal,
    )
    .await
}

#[derive(Clone, Copy)]
enum AcceptedHydrationView {
    Literal,
    Execution,
}

async fn hydrate_accepted_own_view(
    store: &CrudStore,
    workspace: &str,
    parent: &str,
    history_json: &str,
    execution_thread: &str,
    messages: &mut [ChatMessage],
    view: AcceptedHydrationView,
) -> Result<()> {
    scope_current_stage(Stage::HistoryBasisHydrate, async {
        if history_json.trim_start().starts_with('[') {
            return Ok(());
        }
        ensure!(
            !execution_thread.is_empty(),
            "missing accepted execution context"
        );
        let descriptor: FrozenHistoryRef = serde_json::from_str(history_json)?;
        let frozen_hold = store
            .compaction_acquire_frozen_history(workspace, &descriptor)
            .await?;
        let (_, references) =
            frozen_manifest_references(store, workspace, Some(parent), &descriptor, None).await?;
        let mut checkpoint_graphs = super::coverage::CheckpointGraphResolver::default();
        let accepted = read_accepted_imports(
            &frozen_hold,
            store,
            workspace,
            parent,
            &descriptor,
            &references,
            Some(execution_thread),
            &mut checkpoint_graphs,
        )
        .await?;
        if accepted.is_empty() {
            return Ok(());
        }

        if matches!(view, AcceptedHydrationView::Literal) {
            ensure!(
                messages.len() == references.len(),
                "accepted Task basis identity mismatch"
            );
            return hydrate_visible_messages(
                messages,
                &references,
                &(0..references.len()).collect::<Vec<_>>(),
                &accepted,
                execution_thread,
            );
        }

        // Provenance is not a per-message key: legacy task-basis arrays assign
        // the same source/unit identity to every message. Reconstruct the visible
        // ordinal sequence once, preserving gaps left by today's typed policy,
        // then pair that sequence positionally with the already restored history.
        // This is linear, accepts duplicate identities, and never guesses which
        // duplicate an accepted import belongs to.
        let mut allowed = BTreeSet::from([parent.to_owned()]);
        for reference in &references {
            allowed.insert(reference.source_thread.clone());
            allowed.extend(reference.context_thread.clone());
        }
        let mut visible_ordinals = Vec::with_capacity(messages.len());
        let mut restore_state = FrozenExecutionRestoreState::from_references(
            store,
            workspace,
            &allowed,
            &references,
            &mut checkpoint_graphs,
        )
        .await?;
        for (page_index, page) in references
            .chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize)
            .enumerate()
        {
            let restored = restore_execution_entries_page(
                store,
                workspace,
                &allowed,
                page,
                &mut checkpoint_graphs,
                &mut restore_state,
            )
            .await?;
            ensure!(
                restored.len() == page.len(),
                "frozen history count mismatch"
            );
            let page_start = page_index * pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize;
            visible_ordinals.extend(
                restored
                    .into_iter()
                    .enumerate()
                    .filter_map(|(page_ordinal, entry)| entry.map(|_| page_start + page_ordinal)),
            );
        }
        ensure!(
            messages.len() == visible_ordinals.len(),
            "accepted Task basis identity mismatch"
        );
        hydrate_visible_messages(
            messages,
            &references,
            &visible_ordinals,
            &accepted,
            execution_thread,
        )
    })
    .await
}

fn hydrate_visible_messages(
    messages: &mut [ChatMessage],
    references: &[FrozenMessageRef],
    visible_ordinals: &[usize],
    accepted: &BTreeMap<usize, AcceptedMessageImports>,
    execution_thread: &str,
) -> Result<()> {
    ensure!(
        messages.len() == visible_ordinals.len(),
        "accepted Task basis identity mismatch"
    );
    for (message, ordinal) in messages.iter_mut().zip(visible_ordinals.iter().copied()) {
        let origin = message
            .provenance
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("accepted Task basis message has no provenance"))?;
        ensure!(
            message_origin_identity(origin) == frozen_reference_identity(&references[ordinal]),
            "accepted Task basis identity mismatch"
        );
        if accepted.contains_key(&ordinal) {
            origin.context_thread = Some(execution_thread.into());
            origin.inherited = false;
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct FrozenProvenanceIdentity {
    logical_turn_id: Option<String>,
    source_thread: String,
    unit_id: String,
    sources: Vec<SourceRef>,
    complete: bool,
    protected_input: bool,
}

fn frozen_reference_identity(reference: &FrozenMessageRef) -> FrozenProvenanceIdentity {
    FrozenProvenanceIdentity {
        logical_turn_id: reference.logical_turn_id.clone(),
        source_thread: reference.source_thread.clone(),
        unit_id: reference.unit_id.clone(),
        sources: reference.sources.clone(),
        complete: reference.complete,
        protected_input: reference.protected_input,
    }
}

fn message_origin_identity(origin: &MessageProvenance) -> FrozenProvenanceIdentity {
    FrozenProvenanceIdentity {
        logical_turn_id: origin.logical_turn_id.clone(),
        source_thread: origin.thread_id.clone(),
        unit_id: origin.unit_id.clone(),
        sources: origin.sources.iter().map(source).collect(),
        complete: origin.complete,
        protected_input: origin.protected_input,
    }
}

async fn read_accepted_imports(
    held: &pioneer_crud::FrozenReadHold,
    store: &CrudStore,
    workspace: &str,
    parent: &str,
    descriptor: &FrozenHistoryRef,
    references: &[FrozenMessageRef],
    execution_thread: Option<&str>,
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<BTreeMap<usize, AcceptedMessageImports>> {
    ensure!(
        held.manifest_id() == descriptor.manifest_id,
        "accepted Task import hold mismatch"
    );
    ensure!(
        store
            .compaction_frozen_history_owner(workspace, descriptor)
            .await?
            .as_deref()
            == Some(parent)
            && references.len() as u64 == descriptor.messages,
        "accepted Task basis identity mismatch"
    );
    let (count, expected) = store
        .compaction_frozen_import_state(workspace, parent, &descriptor.manifest_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("accepted Task import metadata is incomplete"))?;
    let mut digest = Sha256::new();
    let mut ordinal = 0;
    let mut accepted = BTreeMap::<usize, AcceptedMessageImports>::new();
    while ordinal < count {
        let page = store
            .compaction_frozen_import_page(workspace, parent, &descriptor.manifest_id, ordinal)
            .await?;
        record_work(Work::Pages, 1);
        ensure!(!page.is_empty(), "accepted Task import metadata has a gap");
        for record in page {
            let bytes = serde_json::to_vec(&record)?;
            digest.update((bytes.len() as u64).to_le_bytes());
            digest.update(bytes);
            let index = usize::try_from(record.message_ordinal)?;
            let origin = references
                .get(index)
                .ok_or_else(|| anyhow::anyhow!("accepted own import has no canonical message"))?;
            record
                .validate_preview_archive(&store.database_connection(), workspace)
                .await?;
            let direct_source = record.matches_render_target(origin);
            let checkpoint_target = match origin.sources.as_slice() {
                [source] if source.scope.starts_with("checkpoint:") => Some(ScopedHistorySource {
                    thread: origin.source_thread.clone(),
                    source: source.clone(),
                }),
                _ => None,
            };
            ensure!(
                (direct_source || checkpoint_target.is_some())
                    && !origin.inherited
                    && origin.complete
                    && !origin.protected_input
                    && matches!(origin.context_thread.as_deref().unwrap_or(&origin.source_thread), owner if owner == parent || Some(owner) == execution_thread),
                "accepted own import no longer matches its frozen message"
            );
            let entry = accepted.entry(index).or_default();
            if let Some(target) = checkpoint_target {
                if let Some(existing) = &entry.checkpoint_target {
                    ensure!(
                        existing == &target,
                        "accepted checkpoint imports disagree on their target"
                    );
                } else {
                    entry.checkpoint_target = Some(target);
                }
            }
            entry.sources.insert(ScopedHistorySource {
                thread: record.source_thread.clone(),
                source: record.render_source().clone(),
            });
            entry.import_ordinals.push(ordinal);
            ordinal += 1;
            ensure!(ordinal <= count, "accepted Task import count mismatch");
        }
    }
    ensure!(
        hex::encode(digest.finalize()) == expected,
        "accepted Task import digest mismatch"
    );
    for (index, imports) in &accepted {
        let reference = &references[*index];
        let direct_sources = reference
            .sources
            .iter()
            .map(|source| ScopedHistorySource {
                thread: reference.source_thread.clone(),
                source: source.clone(),
            })
            .collect::<BTreeSet<_>>();
        if imports.sources == direct_sources {
            continue;
        }
        let [checkpoint] = reference.sources.as_slice() else {
            anyhow::bail!("mixed H and accepted own input requires a compatible projection");
        };
        ensure!(
            checkpoint.scope.starts_with("checkpoint:"),
            "accepted own import no longer matches its frozen message"
        );
        ensure!(
            checkpoint_graphs
                .authorized_by_historical_inputs(store, workspace, checkpoint, &imports.sources)
                .await?,
            "accepted checkpoint replacement exceeds its immutable grants"
        );
    }
    Ok(accepted)
}

#[derive(Default)]
struct AcceptedMessageImports {
    sources: BTreeSet<ScopedHistorySource>,
    import_ordinals: Vec<u64>,
    checkpoint_target: Option<ScopedHistorySource>,
}

fn wire_digest(message: &ChatMessage) -> Result<String> {
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(message)?)))
}

#[derive(Clone)]
struct FrozenModelCandidate {
    wire: ChatMessage,
    model: ChatMessage,
}

impl FrozenModelCandidate {
    fn exact(message: ChatMessage) -> Self {
        Self {
            wire: message.clone(),
            model: message,
        }
    }

    fn upgraded(wire: ChatMessage, model: ChatMessage) -> Self {
        Self { wire, model }
    }
}

fn verified_model_candidate(
    wire_sha256: &str,
    candidates: Vec<FrozenModelCandidate>,
) -> Result<FrozenModelCandidate> {
    candidates
        .into_iter()
        .find_map(|candidate| match wire_digest(&candidate.wire) {
            Ok(hash) if hash == wire_sha256 => Some(candidate),
            _ => None,
        })
        .ok_or_else(|| {
            anyhow::anyhow!("frozen source no longer renders the captured model message")
        })
}
fn source(reference: &MessageSourceRef) -> SourceRef {
    SourceRef {
        scope: reference.scope.clone(),
        id: reference.id.clone(),
        version: reference.version.clone(),
    }
}
fn digest_entry(digest: &mut Sha256, reference: &FrozenMessageRef) -> Result<usize> {
    let bytes = serde_json::to_vec(reference)?;
    digest.update((bytes.len() as u64).to_be_bytes());
    digest.update(&bytes);
    Ok(bytes.len())
}

/// JSON-array batches are bounded before the repository serializes them for
/// exact scoped metadata validation. The brackets and commas count as bytes.
fn bounded_context_source_pages(sources: &[SourceRef]) -> Result<Vec<&[SourceRef]>> {
    let mut pages = Vec::new();
    let mut start = 0;
    let mut bytes = 2;
    for (index, source) in sources.iter().enumerate() {
        let source_bytes = serde_json::to_vec(source)?.len();
        ensure!(
            source_bytes + 2 <= pioneer_crud::compaction::SOURCE_PAGE_BYTES,
            "single context source exceeds validation quantum"
        );
        let separator = usize::from(index > start);
        if index - start >= pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize
            || bytes + separator + source_bytes > pioneer_crud::compaction::SOURCE_PAGE_BYTES
        {
            pages.push(&sources[start..index]);
            start = index;
            bytes = 2;
        }
        bytes += usize::from(index > start) + source_bytes;
    }
    if start < sources.len() {
        pages.push(&sources[start..]);
    }
    Ok(pages)
}

#[cfg(test)]
#[test]
fn context_source_validation_pages_obey_row_and_serialized_byte_bounds() {
    let rows = (0..=pioneer_crud::compaction::SOURCE_PAGE_ROWS)
        .map(|index| SourceRef {
            scope: "context:turn".into(),
            id: format!("source-{index}"),
            version: "revision:1".into(),
        })
        .collect::<Vec<_>>();
    let pages = bounded_context_source_pages(&rows).unwrap();
    assert_eq!(pages.len(), 2);
    assert_eq!(
        pages.iter().map(|page| page.len()).sum::<usize>(),
        rows.len()
    );
    assert!(
        pages
            .iter()
            .all(|page| page.len() <= pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize)
    );

    let wide = (0..3)
        .map(|index| SourceRef {
            scope: "context:turn".into(),
            id: format!(
                "{index}-{}",
                "x".repeat(pioneer_crud::compaction::SOURCE_PAGE_BYTES / 2)
            ),
            version: "revision:1".into(),
        })
        .collect::<Vec<_>>();
    let pages = bounded_context_source_pages(&wide).unwrap();
    assert!(pages.len() > 1);
    assert!(
        pages
            .iter()
            .all(|page| serde_json::to_vec(page).unwrap().len()
                <= pioneer_crud::compaction::SOURCE_PAGE_BYTES)
    );
    assert_eq!(
        pages.iter().map(|page| page.len()).sum::<usize>(),
        wide.len()
    );
}
fn authorize(
    workspace: &str,
    allowed: &BTreeSet<String>,
    origin: &MessageProvenance,
) -> Result<()> {
    ensure!(
        origin.workspace_id == workspace
            && allowed.contains(&origin.thread_id)
            && origin
                .context_thread
                .as_ref()
                .is_none_or(|owner| allowed.contains(owner)),
        "frozen history source is outside the accepted context"
    );
    Ok(())
}

#[derive(Debug)]
pub(crate) struct TaskOutputHistoryChanged;

impl std::fmt::Display for TaskOutputHistoryChanged {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("child history changed while freezing its completed output")
    }
}

impl std::error::Error for TaskOutputHistoryChanged {}

async fn existing_task_output(
    store: &CrudStore,
    workspace: &str,
    turn: &pioneer_protocol::TaskRunTurn,
) -> Result<Option<pioneer_crud::compaction::TaskOutputSnapshot>> {
    let snapshot = store.compaction_task_output(workspace, &turn.id).await?;
    if let Some(snapshot) = &snapshot {
        ensure!(
            snapshot.task_id == turn.task_id
                && snapshot.run_id == turn.run_id
                && snapshot.source_thread == turn.thread_id
                && snapshot.source_turn == turn.turn_id,
            "Task output snapshot execution identity changed"
        );
    }
    Ok(snapshot)
}

/// Capture a completed result-producing turn before publishing its candidate.
/// An accepted review or delayed delivery subsequently refers to this exact
/// work. Retries reuse the original manifest and never read newer child turns.
pub(crate) async fn capture_task_output(
    store: &CrudStore,
    workspace: &str,
    turn: &pioneer_protocol::TaskRunTurn,
) -> Result<pioneer_crud::compaction::TaskOutputSnapshot> {
    // Preserve the caller's scope: live completion is request work, while
    // recovery callers already carry maintenance reads/critical writes.
    if let Some(snapshot) = existing_task_output(store, workspace, turn).await? {
        return Ok(snapshot);
    }
    let started = std::time::Instant::now();
    // A delivered output is the child's own work, not another copy of its
    // accepted input context. H remains in the immutable TaskRun conversation
    // snapshot and in the recipient's context; C composes H + own A + own B.
    // In particular, do not hydrate/revalidate all of H's imported sources or
    // project a compaction checkpoint on the terminal delivery path.
    super::history::prepare_history(store, workspace, &turn.thread_id).await?;
    let epoch = store
        .compaction_projection_version(workspace, &turn.thread_id)
        .await?;
    let fence = store.compaction_history_read_fence().await?;
    let messages = super::history::load_task_output_history(
        store,
        workspace,
        &turn.thread_id,
        &turn.turn_id,
        &fence,
    )
    .await?;
    let prepared = capture_with_imports_prepared(
        store,
        workspace,
        &turn.thread_id,
        &BTreeSet::from([turn.thread_id.clone()]),
        &messages,
        &BTreeMap::new(),
        super::coverage::CheckpointGraphResolver::default(),
    )
    .await?;
    let history = &prepared.descriptor;
    if store
        .compaction_projection_version(workspace, &turn.thread_id)
        .await?
        != epoch
    {
        return existing_task_output(store, workspace, turn)
            .await?
            .ok_or_else(|| TaskOutputHistoryChanged.into());
    }
    let output = store
        .compaction_record_task_output(workspace, &turn.id, &history)
        .await?;
    tracing::info!(
        elapsed_ms = started.elapsed().as_millis() as u64,
        message_count = history.messages,
        "completed Task output captured"
    );
    Ok(output)
}

/// `basis_turn` identifies the accepted parent execution independently of the
/// Composer-only exclusion. Ordinary Tasks include completed creator rounds.
#[cfg(test)]
pub(crate) async fn capture_execution_basis_json(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    basis_turn: Option<&str>,
    excluded_turn: Option<&str>,
    policy: Option<&pioneer_protocol::TaskAgentContextPolicy>,
) -> Result<String> {
    let prepared = capture_execution_basis_prepared_with_outputs(
        store,
        workspace,
        thread,
        basis_turn,
        excluded_turn,
        policy,
        None,
    )
    .await?;
    Ok(serde_json::to_string(&prepared.descriptor)?)
}

#[cfg(test)]
pub(super) async fn capture_execution_basis_with_outputs(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    basis_turn: Option<&str>,
    excluded_turn: Option<&str>,
    policy: Option<&pioneer_protocol::TaskAgentContextPolicy>,
    outputs: Option<&super::delivered::AuthorizedOutputSet>,
) -> Result<String> {
    let prepared = capture_execution_basis_prepared_with_outputs(
        store,
        workspace,
        thread,
        basis_turn,
        excluded_turn,
        policy,
        outputs,
    )
    .await?;
    Ok(serde_json::to_string(&prepared.descriptor)?)
}

/// Outer reader/handoff boundary for existing JSON-bearing consumers.
/// Inline legacy history has no frozen physical dependency.
pub(crate) async fn acquire_history_json(
    store: &CrudStore,
    workspace: &str,
    json: &str,
) -> Result<Option<pioneer_crud::FrozenReadHold>> {
    if json.trim_start().starts_with('[') {
        return Ok(None);
    }
    let descriptor: FrozenHistoryRef = serde_json::from_str(json)?;
    Ok(Some(
        store
            .compaction_acquire_frozen_history(workspace, &descriptor)
            .await?,
    ))
}

pub(crate) struct PreparedHistory {
    /// Reference text from the peer's immutable admission. It has no local
    /// source IDs and must never enter this Gateway's checkpoint manifest.
    pub(crate) linked_context: Option<ChatMessage>,
    pub(crate) publication: pioneer_crud::compaction::HistoryPublication,
    pub(crate) frozen_hold: Option<pioneer_crud::FrozenReadHold>,
    pub(crate) descriptor: FrozenHistoryRef,
    pub(crate) messages: Vec<ChatMessage>,
    /// Scopes admitted while the messages and descriptor were prepared. This
    /// is request-owned context, not a permission token for another request.
    pub(crate) accepted_scopes: BTreeSet<String>,
    /// Projection epochs checked at the end of capture and retained as the
    /// accepted scope binding. Publication rechecks direct raw references;
    /// checkpoint-only history does not inherit old leaf epochs.
    pub(crate) source_epochs: BTreeMap<String, u64>,
    /// Actual native head captured before the accepted history fence. This is
    /// the publication CAS target even when projection must use an ancestor.
    pub(crate) expected_checkpoint: Option<String>,
    /// Published checkpoint compatible with this accepted history, possibly an
    /// ancestor of the captured head. `None` means no summary fits this exact
    /// boundary. This is the projection basis, not the publication CAS target.
    pub(crate) checkpoint: Option<String>,
    /// Historical coverage metadata cached only for this preparation. Reuse
    /// rechecks the published root and accepted scopes, never canonical leaves.
    pub(crate) checkpoint_graphs: super::coverage::CheckpointGraphResolver,
}

impl PreparedHistory {
    pub(crate) async fn freeze_cli_projection(
        &mut self,
        store: &CrudStore,
        workspace: &str,
        thread: &str,
        turn: &str,
    ) -> Result<()> {
        let (owner, refs) = frozen_manifest_references(
            store,
            workspace,
            None,
            &self.descriptor,
            Some(&self.accepted_scopes),
        )
        .await?;
        if same_manifest_messages(
            store,
            &owner,
            &self.descriptor,
            thread,
            &mut self.checkpoint_graphs,
            &refs,
            &self.messages,
            workspace,
        )
        .await?
        {
            return Ok(());
        }
        let projected = capture_task_runtime_prepared(
            store,
            workspace,
            thread,
            turn,
            &self.accepted_scopes,
            &self.messages,
        )
        .await?;
        self.descriptor = projected.descriptor;
        self.frozen_hold = projected.frozen_hold;
        Ok(())
    }

    pub(crate) async fn project_accepted_checkpoints(
        &mut self,
        store: &CrudStore,
        workspace: &str,
        thread: &str,
    ) -> Result<()> {
        // A transfer may have just published this execution's own working-
        // context checkpoint. Reuse it against the accepted current projection,
        // including canonical revisions restored from the immutable Task basis.
        if let Some(head) = &self.expected_checkpoint {
            self.checkpoint = super::checkpoint::project_compatible_checkpoint_with_resolver(
                store,
                super::checkpoint::ProjectionContext {
                    workspace,
                    context_thread: thread,
                    source_thread: thread,
                    owner: &super::native::native_owner(workspace, thread),
                    allowed: &self.accepted_scopes,
                    allow_historical_gaps: false,
                },
                head,
                &mut self.messages,
                &mut self.checkpoint_graphs,
            )
            .await?;
        }
        super::checkpoint::project_accepted_checkpoints_with_resolver(
            store,
            workspace,
            thread,
            &self.accepted_scopes,
            &mut self.messages,
            &mut self.checkpoint_graphs,
        )
        .await
    }
}

pub(crate) async fn capture_execution_basis_prepared(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    basis_turn: Option<&str>,
    excluded_turn: Option<&str>,
    policy: Option<&pioneer_protocol::TaskAgentContextPolicy>,
) -> Result<PreparedHistory> {
    capture_execution_basis_prepared_with_outputs(
        store,
        workspace,
        thread,
        basis_turn,
        excluded_turn,
        policy,
        None,
    )
    .await
}

/// Test fixtures that exercise literal Task grants must use the accepted input,
/// independently of the ordinary conversation reader. Re-freeze that verified
/// execution projection only to exercise existing import/publication APIs.
#[cfg(test)]
pub(crate) async fn prepare_exact_task_fixture(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    policy: Option<&pioneer_protocol::TaskAgentContextPolicy>,
) -> Result<PreparedHistory> {
    prepare_accepted_task_basis_prepared(store, workspace, thread, turn, policy).await
}

/// Project only the exact accepted Task basis and forward its verified OWN
/// grants. The immutable Task/run snapshot is never replaced by this projection.
async fn prepare_accepted_task_basis_prepared(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    policy: Option<&pioneer_protocol::TaskAgentContextPolicy>,
) -> Result<PreparedHistory> {
    prepare_accepted_task_basis_prepared_seeded(
        store,
        workspace,
        thread,
        turn,
        policy,
        Default::default(),
    )
    .await
}

pub(crate) async fn prepare_accepted_task_basis_prepared_seeded(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    policy: Option<&pioneer_protocol::TaskAgentContextPolicy>,
    mut graphs: super::coverage::CheckpointGraphResolver,
) -> Result<PreparedHistory> {
    let basis = store
        .compaction_task_basis_snapshot(workspace, thread, turn)
        .await?
        .ok_or_else(|| anyhow::anyhow!("execution has no exact Task basis"))?;
    let _hold = acquire_history_json(store, workspace, &basis.history_json).await?;
    let mut allowed =
        accepted_history_scopes(store, workspace, &basis.parent_thread, &basis.history_json)
            .await?;
    allowed.insert(thread.to_owned());
    let mut epochs = BTreeMap::new();
    for scope in &allowed {
        epochs.insert(
            scope.clone(),
            store
                .compaction_projection_version(workspace, scope)
                .await?,
        );
    }
    let head = store
        .compaction_head(&super::native::native_owner(workspace, thread))
        .await?;
    if basis.history_json.trim_start().starts_with('[') {
        let reference = store
            .compaction_legacy_task_basis_source(workspace, &basis.parent_thread, &basis.run_id)
            .await?
            .context("accepted legacy Task basis disappeared")?;
        let body =
            super::history::reference_payload(store, workspace, &basis.parent_thread, &reference)
                .await?;
        ensure!(
            body == basis.history_json,
            "accepted legacy Task basis changed during capture"
        );
        let mut messages: Vec<ChatMessage> = serde_json::from_str(&body)?;
        // Preserve the existing opaque legacy unit. Its array does not grant
        // permission to discover any additional parent turns.
        for message in &mut messages {
            message.provenance = Some(MessageProvenance {
                logical_turn_id: None,
                workspace_id: workspace.into(),
                thread_id: basis.parent_thread.clone(),
                context_thread: None,
                unit_id: format!("legacy-task-basis:{}", basis.run_id),
                sources: vec![runtime_source(&reference)],
                source_aliases: vec![],
                ambiguous_input_aliases: vec![],
                complete: true,
                protected_input: false,
                inherited: true,
            });
        }
        if let Some(policy) = policy {
            select_task_history(&mut messages, policy)?;
        }
        let mut prepared = capture_prepared(store, workspace, thread, &allowed, &messages).await?;
        for (scope, expected) in &epochs {
            ensure!(
                store
                    .compaction_projection_version(workspace, scope)
                    .await?
                    == *expected,
                "accepted Task history changed during preparation"
            );
        }
        prepared.source_epochs = prepared_source_epochs(&prepared.accepted_scopes, &epochs)?;
        prepared.expected_checkpoint = head;
        return Ok(prepared);
    }
    let descriptor: FrozenHistoryRef = serde_json::from_str(&basis.history_json)?;

    let mut restored = restore_accepted_execution_basis_prepared(
        store,
        workspace,
        &basis.parent_thread,
        thread,
        &allowed,
        &descriptor,
        &BTreeSet::new(),
        None,
        None,
        policy,
        &[],
        None,
        &BTreeSet::new(),
        &mut graphs,
    )
    .await?
    .messages;
    order_history_by_creation(store, workspace, &mut restored).await?;
    if let Some(policy) = policy {
        select_task_history(&mut restored, policy)?;
    }
    super::history::normalize_task_input_copies_with_resolver(
        store,
        workspace,
        &mut restored,
        &mut graphs,
    )
    .await?;
    // The accepted snapshot belongs to the parent. Persist the same inherited
    // role that NativeHistoryLayout uses in this execution's context. Accepted
    // own imports already have execution_thread as their context owner.
    for message in &mut restored {
        let origin = message
            .provenance
            .as_mut()
            .context("accepted Task projection lost provenance")?;
        origin.inherited |= origin
            .context_thread
            .as_deref()
            .unwrap_or(&origin.thread_id)
            != thread;
    }
    let imports = prepare_accepted_task_imports(
        store,
        workspace,
        thread,
        turn,
        &basis.parent_thread,
        &descriptor,
        &allowed,
        &restored,
        &mut graphs,
    )
    .await?;
    let mut prepared = capture_with_imports_prepared(
        store, workspace, thread, &allowed, &restored, &imports, graphs,
    )
    .await?;
    for (scope, expected) in &epochs {
        ensure!(
            store
                .compaction_projection_version(workspace, scope)
                .await?
                == *expected,
            "accepted Task history changed during preparation"
        );
    }
    prepared.source_epochs = prepared_source_epochs(&prepared.accepted_scopes, &epochs)?;
    prepared.expected_checkpoint = head;
    Ok(prepared)
}

#[allow(clippy::too_many_arguments)]
async fn prepare_accepted_task_imports(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    parent_thread: &str,
    descriptor: &FrozenHistoryRef,
    allowed: &BTreeSet<String>,
    messages: &[ChatMessage],
    graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<BTreeMap<ScopedHistorySource, Vec<PreparedFrozenImport>>> {
    let mut records = Vec::new();
    loop {
        let page = store
            .compaction_frozen_import_page(
                workspace,
                parent_thread,
                &descriptor.manifest_id,
                records.len() as u64,
            )
            .await?;
        if page.is_empty() {
            break;
        }
        records.extend(page);
    }
    let mut pending = Vec::new();
    let mut imports = BTreeMap::<ScopedHistorySource, Vec<PreparedFrozenImport>>::new();
    for message in messages {
        let origin = message
            .provenance
            .as_ref()
            .context("accepted Task projection lost provenance")?;
        if origin.inherited {
            continue;
        }
        for reference in &origin.sources {
            let key = ScopedHistorySource {
                thread: origin.thread_id.clone(),
                source: source(reference),
            };
            if key.source.scope.starts_with("checkpoint:") {
                let graph = graphs
                    .resolve(store, workspace, Some(allowed), &key.source)
                    .await?
                    .context("accepted Task checkpoint disappeared")?;
                let mut ordinals = Vec::new();
                for (ordinal, record) in records.iter().enumerate() {
                    let leaf = ScopedHistorySource {
                        thread: record.source_thread.clone(),
                        source: record.render_source().clone(),
                    };
                    // An immutable grant can name an atomic checkpoint, not
                    // just a raw leaf. Keep that identity and its import ordinal.
                    let checkpoint_member = graph.checkpoints.contains(record.render_source())
                        && store
                            .compaction_checkpoint_source(
                                workspace,
                                &record.source_thread,
                                &record.render_source().id,
                            )
                            .await?
                            .as_ref()
                            == Some(record.render_source());
                    if graph.leaves.contains(&leaf) || checkpoint_member {
                        ordinals.push(ordinal as u64);
                    }
                }
                if !ordinals.is_empty() {
                    imports.insert(
                        key.clone(),
                        store
                            .compaction_prepare_accepted_checkpoint_imports(
                                workspace,
                                thread,
                                turn,
                                &ordinals,
                                &key.thread,
                                &key.source,
                            )
                            .await?,
                    );
                }
            } else {
                for (ordinal, record) in records.iter().enumerate() {
                    if record.source_thread == key.thread && record.render_source() == &key.source {
                        pending.push((key.clone(), ordinal as u64));
                    }
                }
            }
        }
    }
    if !pending.is_empty() {
        let ids = pending.iter().map(|(_, i)| *i).collect::<Vec<_>>();
        let grants = store
            .compaction_prepare_accepted_imports(workspace, thread, turn, &ids)
            .await?;
        ensure!(grants.len() == ids.len(), "missing grant in batch");
        for ((key, _), v) in pending.into_iter().zip(grants) {
            ensure!(
                v.source_thread() == key.thread && v.source() == &key.source,
                "changed accepted import"
            );
            imports.entry(key).or_default().push(v);
        }
    }
    Ok(imports)
}

/// One entry in the existing history reader's working-context traversal.
/// `before` is the exclusive end of the next child's saved start second.
pub(crate) struct ConversationHistoryLine {
    pub(crate) thread: String,
    pub(crate) before: Option<chrono::DateTime<chrono::FixedOffset>>,
    pub(crate) excluded_turn: Option<String>,
    pub(crate) source_turn: Option<String>,
    pub(crate) policy: Option<pioneer_protocol::TaskAgentContextPolicy>,
}

pub(crate) fn policy_omits_history(
    policy: Option<&pioneer_protocol::TaskAgentContextPolicy>,
) -> bool {
    policy.is_some_and(|policy| {
        matches!(
            policy.mode,
            pioneer_protocol::TaskAgentContextMode::Empty
                | pioneer_protocol::TaskAgentContextMode::Custom
        ) || (policy.mode == pioneer_protocol::TaskAgentContextMode::SummaryOnly
            && !policy.include_parent_summary)
    })
}

pub(crate) async fn conversation_history_lines(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    excluded_turn: Option<&str>,
    policy: Option<&pioneer_protocol::TaskAgentContextPolicy>,
    access: Option<(
        &crate::authorization::AuthorizationResolver,
        &crate::auth::AuthenticatedSessionPrincipal,
    )>,
) -> Result<Vec<ConversationHistoryLine>> {
    let mut lines = vec![ConversationHistoryLine {
        thread: thread.into(),
        before: None,
        excluded_turn: excluded_turn.map(str::to_owned),
        source_turn: None,
        policy: policy.cloned(),
    }];
    let mut seen = BTreeSet::from([thread.to_owned()]);
    let mut root = None;
    loop {
        let current = lines.last().expect("destination line");
        if policy_omits_history(current.policy.as_ref()) {
            break;
        }
        if let Some((resolver, principal)) = access {
            ensure!(
                super::delivered::can_read_originals(
                    resolver,
                    principal,
                    workspace,
                    &current.thread
                )
                .await?,
                "ancestor history is unavailable or access is denied"
            );
        }
        let Some(parent) = store
            .compaction_child_history_parent(workspace, &current.thread)
            .await?
        else {
            break;
        };
        ensure!(
            seen.insert(parent.parent_thread.clone()),
            "cyclic child history lineage"
        );
        ensure!(
            lines.len() < 65_536,
            "child history lineage exceeds supported quantum"
        );
        ensure!(
            root.as_ref().is_none_or(|root| root == &parent.root_thread),
            "child history lineage root changed"
        );
        root = Some(parent.root_thread.clone());
        let metadata = parent
            .task_metadata_json
            .as_deref()
            .map(serde_json::from_str::<pioneer_protocol::TaskMetadata>)
            .transpose()?;
        let composer = metadata
            .as_ref()
            .and_then(|metadata| metadata.composer_work.as_ref());
        if let Some(composer) = composer {
            ensure!(
                composer.version == pioneer_protocol::TASK_COMPOSER_WORK_VERSION,
                "unsupported Composer history version"
            );
            ensure!(
                parent
                    .source_turn
                    .as_deref()
                    .is_none_or(|turn| turn == composer.launch.turn_id),
                "Composer source turn changed"
            );
        }
        let source_turn = composer
            .map(|work| work.launch.turn_id.as_str())
            .or(parent.parent_occurrence.as_deref())
            .or(parent.source_turn.as_deref())
            .or(parent.task_source_turn.as_deref());
        if let Some(source_turn) = source_turn {
            ensure!(
                store
                    .get_turn_location(source_turn)
                    .await?
                    .is_some_and(
                        |(owner, scope)| scope == workspace && owner == parent.parent_thread
                    ),
                "child source turn left its parent"
            );
        }
        let inheritance_policy = if composer.is_some() {
            None
        } else {
            Some(
                parent
                    .context_policy_json
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()?
                    .unwrap_or_else(default_task_context_policy),
            )
        };
        if policy_omits_history(inheritance_policy.as_ref()) {
            break;
        }
        let before = chrono::DateTime::from_timestamp(
            parent
                .started_at
                .timestamp()
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("child start boundary overflow"))?,
            0,
        )
        .ok_or_else(|| anyhow::anyhow!("child start boundary is out of range"))?
        .fixed_offset();
        lines.push(ConversationHistoryLine {
            thread: parent.parent_thread,
            before: Some(before),
            excluded_turn: composer.map(|work| work.launch.turn_id.clone()),
            source_turn: source_turn.map(str::to_owned),
            policy: inheritance_policy,
        });
    }
    lines.reverse();
    Ok(lines)
}

/// Restore the accepted working context of this running turn, rather than
/// recapturing a prior Task input or traversing today's ancestor transcript.
pub(crate) async fn prepare_runtime_history_for_execution(
    store: &CrudStore,
    snapshot: &pioneer_crud::TurnRuntimeSnapshotRecord,
) -> Result<PreparedHistory> {
    let workspace = snapshot.workspace_id.as_str();
    let thread = snapshot.thread_id.as_str();
    // Canonical runtime snapshots are rooted while the execution is live.
    // The outer pin spans scope verification, projection and handoff.
    let frozen_hold = acquire_history_json(store, workspace, &snapshot.history_json).await?;
    let allowed =
        crate::turn_runtime_snapshot::accepted_history_scopes_from_snapshot(store, snapshot)
            .await?;
    let mut epochs = BTreeMap::new();
    for source_thread in &allowed {
        epochs.insert(
            source_thread.clone(),
            store
                .compaction_projection_version(workspace, source_thread)
                .await?,
        );
    }
    let head = store
        .compaction_head(&super::native::native_owner(workspace, thread))
        .await?;
    // Legacy inline runtime history already lives in the running request. It
    // has no canonical source grant and remains protected by that request; an
    // empty canonical projection avoids inventing provenance or copying it into
    // another permanent snapshot.
    if snapshot.history_json.trim_start().starts_with('[') {
        let mut prepared = capture_prepared(store, workspace, thread, &allowed, &[]).await?;
        prepared.source_epochs = prepared_source_epochs(&prepared.accepted_scopes, &epochs)?;
        prepared.expected_checkpoint = head;
        return Ok(prepared);
    }
    let (_, restored) =
        crate::turn_runtime_snapshot::restored_conversation_scope_projection_from_snapshot(
            store, snapshot,
        )
        .await?;
    let mut prepared = PreparedHistory {
        linked_context: None,
        publication: Default::default(),
        frozen_hold,
        descriptor: serde_json::from_str(&snapshot.history_json)?,
        messages: restored.messages,
        accepted_scopes: allowed.clone(),
        source_epochs: BTreeMap::new(),
        expected_checkpoint: None,
        checkpoint: None,
        checkpoint_graphs: super::coverage::CheckpointGraphResolver::default(),
    };
    prepared.expected_checkpoint = head.clone();
    if let Some(head) = head {
        prepared.checkpoint = super::checkpoint::project_compatible_checkpoint_with_resolver(
            store,
            super::checkpoint::ProjectionContext {
                workspace,
                context_thread: thread,
                source_thread: thread,
                owner: &super::native::native_owner(workspace, thread),
                allowed: &allowed,
                allow_historical_gaps: false,
            },
            &head,
            &mut prepared.messages,
            &mut prepared.checkpoint_graphs,
        )
        .await?;
    }
    for (source_thread, expected) in &epochs {
        ensure!(
            store
                .compaction_projection_version(workspace, source_thread)
                .await?
                == *expected,
            "runtime history changed during preparation"
        );
    }
    prepared.source_epochs = prepared_source_epochs(&prepared.accepted_scopes, &epochs)?;
    Ok(prepared)
}

async fn same_manifest_messages(
    store: &CrudStore,
    owner: &str,
    descriptor: &FrozenHistoryRef,
    execution_thread: &str,
    graphs: &mut super::coverage::CheckpointGraphResolver,
    refs: &[FrozenMessageRef],
    messages: &[ChatMessage],
    workspace: &str,
) -> Result<bool> {
    if refs.len() != messages.len() {
        return Ok(false);
    }
    let parent_owned = owner != execution_thread;
    let imports = if parent_owned {
        let frozen_hold = store
            .compaction_acquire_frozen_history(workspace, descriptor)
            .await?;
        read_accepted_imports(
            &frozen_hold,
            store,
            workspace,
            owner,
            descriptor,
            refs,
            Some(execution_thread),
            graphs,
        )
        .await?
    } else {
        BTreeMap::new()
    };
    for (ordinal, (reference, message)) in refs.iter().zip(messages).enumerate() {
        let (context, inherited) = if parent_owned && imports.contains_key(&ordinal) {
            (Some(execution_thread), false)
        } else {
            let context = reference.context_thread.as_deref();
            (
                context,
                reference.inherited
                    || (parent_owned
                        && context.unwrap_or(&reference.source_thread) != execution_thread),
            )
        };
        if !message.provenance.as_ref().is_some_and(|origin| {
            origin.context_thread.as_deref() == context
                && origin.inherited == inherited
                && origin.workspace_id == workspace
                && message_origin_identity(origin) == frozen_reference_identity(reference)
                && reference
                    .source_aliases
                    .iter()
                    .map(runtime_alias)
                    .eq(origin.source_aliases.iter().cloned())
                && reference
                    .ambiguous_input_aliases
                    .iter()
                    .map(runtime_conflict)
                    .eq(origin.ambiguous_input_aliases.iter().cloned())
        }) || wire_digest(message)? != reference.wire_sha256
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Reuse only the winning Task descriptor for this admitted child. The accepted
/// manifest authenticates its OWN imports. The parent publisher has already
/// hydrated these exact ordinals for the child.
pub(crate) async fn reuse_task_preparation(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    run: &str,
    messages: &[ChatMessage],
    mut prepared: PreparedHistory,
) -> Result<Option<PreparedHistory>> {
    let Some(basis) = store
        .compaction_task_basis_snapshot(workspace, thread, turn)
        .await?
    else {
        return Ok(None);
    };
    if basis.run_id != run
        || basis.history_json.trim_start().starts_with('[')
        || serde_json::from_str::<FrozenHistoryRef>(&basis.history_json)? != prepared.descriptor
    {
        return Ok(None);
    }
    let (_, refs) = frozen_manifest_references(
        store,
        workspace,
        Some(&basis.parent_thread),
        &prepared.descriptor,
        Some(&prepared.accepted_scopes),
    )
    .await?;
    if !same_manifest_messages(
        store,
        &basis.parent_thread,
        &prepared.descriptor,
        thread,
        &mut prepared.checkpoint_graphs,
        &refs,
        messages,
        workspace,
    )
    .await?
    {
        return Ok(None);
    }
    for scope in &prepared.accepted_scopes {
        if prepared.source_epochs.get(scope).copied()
            != Some(
                store
                    .compaction_projection_version(workspace, scope)
                    .await?,
            )
        {
            return Ok(None);
        }
        if let Some(head) = store
            .compaction_head(&super::native::native_owner(workspace, scope))
            .await?
            && !refs.iter().any(|r| {
                &r.source_thread == scope
                    && r.sources
                        .iter()
                        .any(|s| s.scope.starts_with("checkpoint:") && s.id == head)
            })
        {
            return Ok(None);
        }
    }
    // Child order and transport-copy normalization can differ from the parent.
    let mut child = messages.to_vec();
    order_history_by_creation(store, workspace, &mut child).await?;
    super::history::normalize_task_input_copies_with_resolver(
        store,
        workspace,
        &mut child,
        &mut prepared.checkpoint_graphs,
    )
    .await?;
    if child != messages
        || store
            .compaction_head(&super::native::native_owner(workspace, thread))
            .await?
            .is_some()
    {
        return Ok(None);
    }
    prepared.messages = child;
    prepared.accepted_scopes.insert(thread.to_owned());
    prepared.source_epochs.insert(
        thread.to_owned(),
        store
            .compaction_projection_version(workspace, thread)
            .await?,
    );
    // Subsequent publication attaches an already accepted, immutable Task root.
    prepared.publication = Default::default();
    prepared.expected_checkpoint = None;
    prepared.checkpoint = None;
    Ok(Some(prepared))
}

pub(crate) async fn prepare_task_history_for_execution(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
) -> Result<Option<PreparedHistory>> {
    if store
        .get_task_run_turn_by_turn(thread, turn)
        .await?
        .is_none()
    {
        return Ok(None);
    }
    Ok(Some(
        prepare_accepted_task_basis_prepared(store, workspace, thread, turn, None).await?,
    ))
}

pub(crate) async fn capture_execution_basis_prepared_with_outputs(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    basis_turn: Option<&str>,
    excluded_turn: Option<&str>,
    policy: Option<&pioneer_protocol::TaskAgentContextPolicy>,
    outputs: Option<&super::delivered::AuthorizedOutputSet>,
) -> Result<PreparedHistory> {
    // This operation builds a NEW conversation context. Exact accepted Task
    // retry/replay goes through restore_accepted_history_for_execution instead.
    let mut lines =
        conversation_history_lines(store, workspace, thread, excluded_turn, policy, None).await?;
    lines.last_mut().expect("destination line").source_turn = basis_turn.map(str::to_owned);
    let selected = lines
        .iter()
        .map(|line| (line.thread == thread).then_some(outputs).flatten())
        .collect::<Vec<_>>();
    capture_conversation_lines_prepared(store, workspace, &lines, &selected, None).await
}

pub(crate) async fn capture_conversation_lines_prepared(
    store: &CrudStore,
    workspace: &str,
    lines: &[ConversationHistoryLine],
    outputs: &[Option<&super::delivered::AuthorizedOutputSet>],
    mut prefix: Option<super::delivered::PrefixProbe>,
) -> Result<PreparedHistory> {
    ensure!(
        !lines.is_empty()
            && lines.len() == outputs.len()
            && (lines.len() == 1
                || matches!(
                    prefix,
                    None | Some(super::delivered::PrefixProbe::Resume {
                        local_graph: false,
                        ..
                    })
                )),
        "invalid conversation history selection"
    );
    // Keep the previous pin until the next descriptor has acquired its own
    // hold. Each handoff retains the accepted references without keeping a
    // complete transcript copy for every ancestor. No DB capacity spans it.
    let mut prepared = None;
    for (index, (line, outputs)) in lines.iter().zip(outputs).enumerate() {
        let next = capture_history_line_prepared(
            store,
            workspace,
            line,
            lines,
            prepared.as_ref(),
            *outputs,
            if index + 1 == lines.len() {
                prefix.take()
            } else {
                None
            },
        )
        .await?;
        prepared = Some(next);
    }
    Ok(prepared.expect("destination history"))
}

/// Prove that every remaining prefix event either renders nothing, is a transport
/// card, or is replaced by its exact authorized delivery. A visible original
/// anywhere in the prefix sends the caller back to the ordinary history reader.
async fn prefix_events_are_represented(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    outputs: &super::delivered::AuthorizedOutputSet,
    candidates: &[pioneer_crud::compaction::CheckpointPrefixEvent],
    modes: &mut serde_json::Value,
) -> Result<bool> {
    let receipts = outputs
        .branches
        .iter()
        .flat_map(|branch| &branch.acknowledgements)
        .collect::<BTreeSet<_>>();
    let deliveries = outputs
        .selection
        .as_object()
        .context("missing captured delivery selection")?
        .values()
        .filter_map(|row| row["turn"].as_str())
        .collect::<BTreeSet<_>>();
    let mut required_runs = BTreeSet::new();
    for page in candidates.chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize) {
        let pending: Vec<_> = page
            .iter()
            .filter(|event| !receipts.contains(&event.source))
            .collect();
        let sources: Vec<_> = pending.iter().map(|event| event.source.clone()).collect();
        let mut offset = 0;
        while offset < sources.len() {
            let Ok((count, payloads)) = store
                .compaction_reference_payload_batch(workspace, thread, &sources[offset..])
                .await
            else {
                return Ok(false);
            };
            ensure!(
                count > 0 && count <= sources.len() - offset && count == payloads.len(),
                "invalid prefix event page"
            );
            for (candidate, payload) in pending[offset..offset + count]
                .iter()
                .copied()
                .zip(payloads)
            {
                let turn = candidate
                    .source
                    .scope
                    .strip_prefix("event:")
                    .context("invalid prefix event scope")?;
                let event: pioneer_crud::CanonicalTurnEventPayload =
                    serde_json::from_str(&payload)?;
                ensure!(
                    event.workspace_id() == workspace
                        && event.thread_id() == thread
                        && event.turn_id() == turn,
                    "prefix event scope mismatch"
                );
                let Some(message) = super::history::event_message(event)? else {
                    continue;
                };
                if !candidate.transport_filter || message.role != pioneer_provider::Role::User {
                    return Ok(false);
                }
                if candidate.has_run {
                    required_runs.insert((turn, candidate.agent_mode));
                } else if !deliveries.contains(turn) {
                    return Ok(false);
                }
            }
            offset += count;
        }
    }
    let modes = modes
        .as_array_mut()
        .context("invalid checkpoint prefix modes")?;
    modes.extend(
        required_runs
            .into_iter()
            .map(|(turn, mode)| serde_json::json!([turn, mode, true])),
    );
    Ok(true)
}

async fn capture_history_line_prepared(
    store: &CrudStore,
    workspace: &str,
    line: &ConversationHistoryLine,
    lines: &[ConversationHistoryLine],
    inherited: Option<&PreparedHistory>,
    outputs: Option<&super::delivered::AuthorizedOutputSet>,
    prefix: Option<super::delivered::PrefixProbe>,
) -> Result<PreparedHistory> {
    let thread = line.thread.as_str();
    let excluded_turn = line.excluded_turn.as_deref();
    let policy = line.policy.as_ref();
    scope_current_stage(Stage::HistoryCapture, async {
        use super::delivered::PrefixProbe;
        let resume = match &prefix {
            Some(PrefixProbe::Resume {
                working,
                local_graph: true,
                links,
            }) => Some((*working, links.clone())),
            _ => None,
        };
        let (mut checkpoint_graphs, may_restore_prefix) = match prefix {
            Some(PrefixProbe::Candidate(graph)) => (*graph, true),
            Some(PrefixProbe::NoBoundary | PrefixProbe::Resume { .. }) => {
                (Default::default(), false)
            }
            None => (Default::default(), true),
        };
        if let Some(outputs) = outputs {
            ensure!(
                outputs.workspace == workspace && outputs.destination == thread,
                "accepted outputs belong to another context"
            );
        }
        let omits_history = policy.is_some_and(|policy| {
            matches!(
                policy.mode,
                pioneer_protocol::TaskAgentContextMode::Empty
                    | pioneer_protocol::TaskAgentContextMode::Custom
            ) || (policy.mode == pioneer_protocol::TaskAgentContextMode::SummaryOnly
                && !policy.include_parent_summary)
        });
        let includes_parent_summary = policy.is_none_or(|policy| {
            policy.include_parent_summary
                && !matches!(
                    policy.mode,
                    pioneer_protocol::TaskAgentContextMode::Empty
                        | pioneer_protocol::TaskAgentContextMode::Custom
                )
        });
        if !omits_history && outputs.is_none() {
            super::history::prepare_history(&store, workspace, thread).await?;
        }
        let epoch = match outputs {
            Some(outputs) => *outputs
                .source_epochs
                .get(thread)
                .ok_or_else(|| anyhow::anyhow!("accepted outputs lost their destination epoch"))?,
            None => {
                store
                    .compaction_projection_version(workspace, thread)
                    .await?
            }
        };
        let owner = super::native::native_owner(workspace, thread);
        let captured_head = if !omits_history && includes_parent_summary {
            Some(match outputs {
                Some(outputs) => outputs.checkpoint.clone(),
                None => store.compaction_head(&owner).await?,
            })
        } else {
            None
        };
        // Capture the head before the raw append fence. A checkpoint published
        // after this point cannot be substituted into this preparation; appends
        // between these reads remain ordinary uncovered tail history.
        let mut fence = match outputs {
            Some(outputs) => outputs.fence.clone(),
            None => store.compaction_history_read_fence().await?,
        };
        fence.before = line.before;
        fence.source_turn = line.source_turn.clone();
        let mut projection_head = if let Some((working, links)) = resume {
            let head = captured_head
                .as_ref()
                .and_then(Option::as_ref)
                .ok_or(super::delivered::FullDeliveryHistory)?;
            let turns = fence
                .resume_turns
                .as_deref()
                .ok_or(super::delivered::FullDeliveryHistory)?;
            checkpoint_graphs
                .prepare_resume(store, workspace, thread, head, turns, working, &links)
                .await?;
            captured_head.clone()
        } else if let Some(Some(head)) = captured_head.as_ref() {
            Some(
                select_captured_head_for_history_lines(
                    store,
                    workspace,
                    thread,
                    &owner,
                    head,
                    lines,
                    line,
                    &mut checkpoint_graphs,
                )
                .await?,
            )
        } else {
            captured_head.clone()
        };
        // A cut only proves omissions for its exact head. Linked and inherited
        // histories still use the ordinary graph and temporal checks above.
        if fence.resume_turns.is_some()
            && (projection_head != captured_head || !matches!(projection_head, Some(Some(_))))
        {
            return Err(super::delivered::FullDeliveryHistory.into());
        }
        // Whole-round compatibility may select an earlier temporal candidate.
        // Re-read its uncovered tail under the SAME fence instead of losing
        // rows omitted for the rejected candidate's larger coverage.
        let mut tried_heads = BTreeSet::new();
        loop {
            ensure!(
                tried_heads.insert(projection_head.clone()),
                "checkpoint projection made no progress"
            );
            fence.checkpoint_tail_from = None;
            let mut retained_prefix = Vec::new();
            let mut prefix_modes = serde_json::json!([]);
            let mut covered_history = BTreeSet::new();
            let mut primary_covered_history = BTreeSet::new();
            let mut exact_replay_aliases = BTreeSet::new();
            let mut covered_item_aliases = BTreeSet::new();
            let mut covered_event_input_evidence = BTreeMap::new();
            if let Some(Some(head)) = &projection_head
                && let Some(root) = store
                    .compaction_checkpoint_source(workspace, thread, head)
                    .await?
                && let Some(graph) = checkpoint_graphs
                    .resolve(&store, workspace, None, &root)
                    .await?
            {
                primary_covered_history.extend(graph.leaves.iter().cloned());
                covered_history.extend(graph.leaves.iter().cloned());
                covered_history.extend(
                    graph
                        .replay_aliases
                        .keys()
                        .filter(|replay| !graph.input_replay_aliases.contains(*replay))
                        .cloned(),
                );
                covered_item_aliases.extend(graph.replay_aliases.iter().filter_map(
                    |(replay, covered_source)| {
                        let turn = covered_source.source.scope.strip_prefix("item:")?;
                        (replay.thread == covered_source.thread).then(|| {
                            (
                                covered_source.thread.clone(),
                                turn.to_owned(),
                                covered_source.source.id.clone(),
                            )
                        })
                    },
                ));
                covered_item_aliases.extend(graph.replay_item_aliases.iter().cloned());
                covered_event_input_evidence.extend(
                    graph
                        .event_input_evidence
                        .iter()
                        .map(|(source, role)| (source.clone(), role.clone())),
                );
                exact_replay_aliases.extend(
                    graph
                        .replay_aliases
                        .keys()
                        .filter(|alias| {
                            alias.thread == thread && !graph.input_replay_aliases.contains(*alias)
                        })
                        .cloned(),
                );
                if let Some(current) = excluded_turn
                    && may_restore_prefix
                    && projection_head == captured_head
                    && outputs.is_some()
                    && line.before.is_none()
                {
                    // The ordinary reader suppresses primary sources by stable identity
                    // and replay aliases only at their exact revision.
                    let covered = primary_covered_history
                        .iter()
                        .filter(|leaf| leaf.thread == thread)
                        .map(|leaf| SourceRef {
                            version: String::new(),
                            ..leaf.source.clone()
                        })
                        .chain(
                            exact_replay_aliases
                                .iter()
                                .map(|alias| alias.source.clone()),
                        )
                        .collect::<Vec<_>>();
                    if let Some(mut tail) = store
                        .checkpoint_history_tail(
                            workspace,
                            thread,
                            &root,
                            &covered,
                            &covered_item_aliases,
                            &super::history::covered_input_event_turns(
                                thread,
                                &covered_event_input_evidence,
                            ),
                            current,
                            pioneer_agent::compaction::thread_pages::DISPATCH_ITEM_PREFIX,
                            inherited.is_none(),
                        )
                        .await?
                        && (tail.events.is_empty()
                            || (inherited.is_none()
                                && prefix_events_are_represented(
                                    store,
                                    workspace,
                                    thread,
                                    outputs.expect("outputs checked"),
                                    &tail.events,
                                    &mut tail.modes,
                                )
                                .await?))
                    {
                        let selected = tail.early.into_iter().collect::<BTreeSet<_>>();
                        if !selected.is_empty() {
                            let originals = super::history::load_exact_line_history(
                                store, workspace, thread, &fence, &selected,
                            )
                            .await?;
                            retained_prefix = super::history::populate_logical_task_turns(
                                store, workspace, thread, originals,
                            )
                            .await?;
                        }
                        let restored = retained_prefix
                            .iter()
                            .filter_map(|m| m.provenance.as_ref())
                            .flat_map(|origin| origin.sources.iter().map(source))
                            .collect::<BTreeSet<_>>();
                        if restored == selected {
                            fence.checkpoint_tail_from = Some(tail.first);
                            prefix_modes = tail.modes;
                        } else {
                            retained_prefix.clear();
                        }
                    }
                }
            }
            // A different temporal head or an unverified prefix can expose a
            // previously covered acknowledgement. Re-select all its bindings.
            if fence.delivery_checkpoint.is_some()
                && (fence.checkpoint_tail_from.is_none() || projection_head != captured_head)
            {
                return Err(super::delivered::FullDeliveryHistory.into());
            }
            let mut turn_selection = if outputs.is_some() && !omits_history {
                Some(
                    store
                        .history_lane_selection(workspace, thread, excluded_turn, &fence, false)
                        .await?,
                )
            } else {
                None
            };
            let mut messages = if omits_history {
                Vec::new()
            } else {
                let has_coverage = covered_history.iter().any(|leaf| leaf.thread == thread)
                    || !exact_replay_aliases.is_empty();
                let coverage = has_coverage.then_some(super::history::HistoryCoverageSelection {
                    sources: &primary_covered_history,
                    exact_replay_aliases: &exact_replay_aliases,
                    item_aliases: &covered_item_aliases,
                    event_input_evidence: &covered_event_input_evidence,
                });
                // Keep the entire causal and authorization witness, including
                // the original lane fence. Only the renderer can omit proven
                // copies. Never reuse the parent's current head across a fork.
                let mut render_fence = fence.clone();
                if (line.before.is_some() || fence.resume_turns.is_some())
                    && let (Some(outputs), Some(keys)) = (
                        outputs,
                        turn_selection
                            .as_ref()
                            .and_then(serde_json::Value::as_object),
                    )
                {
                    let units = keys
                        .keys()
                        .filter_map(|k| k.strip_prefix("t:"))
                        .collect::<BTreeSet<_>>();
                    let mut proofs = BTreeMap::<&str, Vec<&SourceRef>>::new();
                    for reference in primary_covered_history
                        .iter()
                        .filter(|leaf| leaf.thread == thread && line.before.is_some())
                        .map(|leaf| &leaf.source)
                        .chain(
                            outputs
                                .branches
                                .iter()
                                .flat_map(|branch| &branch.acknowledgements),
                        )
                    {
                        if let Some(id) = reference
                            .scope
                            .strip_prefix("input:")
                            .or_else(|| reference.scope.strip_prefix("event:"))
                            && units.contains(id)
                            && fence.source_turn.as_deref() != Some(id)
                        {
                            proofs.entry(id).or_default().push(reference);
                        }
                    }
                    if !proofs.is_empty() {
                        let omit = store
                            .represented_history_turns(workspace, thread, &fence, &proofs)
                            .await?;
                        if !omit.is_empty() {
                            render_fence.resume_turns = Some(
                                units
                                    .into_iter()
                                    .filter(|id| !omit.contains(*id))
                                    .map(str::to_owned)
                                    .collect(),
                            );
                        }
                    }
                }
                super::history::read_task_line(
                    store,
                    workspace,
                    thread,
                    excluded_turn,
                    &render_fence,
                    coverage,
                    turn_selection
                        .as_mut()
                        .and_then(serde_json::Value::as_object_mut),
                )
                .await?
            };
            retained_prefix.append(&mut messages);
            let mut messages = retained_prefix;
            let mut allowed = BTreeSet::from([thread.to_owned()]);
            let mut epochs = outputs
                .map(|outputs| outputs.source_epochs.clone())
                .unwrap_or_else(|| BTreeMap::from([(thread.to_owned(), epoch)]));
            let mut imports = BTreeMap::<ScopedHistorySource, Vec<PreparedFrozenImport>>::new();
            if !omits_history && let Some(inherited) = inherited {
                allowed.extend(inherited.accepted_scopes.iter().cloned());
                epochs.extend(
                    inherited
                        .source_epochs
                        .iter()
                        .map(|(thread, epoch)| (thread.clone(), *epoch)),
                );
                let mut inherited_messages = inherited.messages.clone();
                for message in &mut inherited_messages {
                    let origin = message.provenance.as_mut().ok_or_else(|| {
                        anyhow::anyhow!("inherited history has no source identity")
                    })?;
                    origin.inherited = true;
                    origin.context_thread = Some(thread.to_owned());
                }
                // A same-second parent acknowledgement may already expose a
                // fragment of this child's own round. Prefer the complete
                // canonical child unit before composing the two lines; a raw
                // output fragment cannot be split out of that round safely.
                let own_layout =
                    pioneer_agent::compaction::history::NativeHistoryLayout::from_messages(
                        workspace,
                        thread,
                        &messages,
                        &vec![0; messages.len()],
                    )?;
                let own_sources = own_layout
                    .units
                    .iter()
                    .filter(|unit| unit.complete)
                    .flat_map(|unit| &unit.sources)
                    .filter(|source| own_layout.source_threads[*source] == thread)
                    .cloned()
                    .collect::<BTreeSet<_>>();
                let inherited_layout =
                    pioneer_agent::compaction::history::NativeHistoryLayout::from_messages(
                        workspace,
                        thread,
                        &inherited_messages,
                        &vec![0; inherited_messages.len()],
                    )?;
                let duplicate_indexes = inherited_layout
                    .units
                    .iter()
                    .zip(&inherited_layout.message_indexes)
                    .filter(|(unit, _)| {
                        unit.complete
                            && !unit.sources.is_empty()
                            && unit.sources.iter().all(|source| {
                                !source.scope.starts_with("checkpoint:")
                                    && inherited_layout.source_threads[source] == thread
                                    && own_sources.contains(source)
                            })
                    })
                    .flat_map(|(_, indexes)| indexes.iter().copied())
                    .collect::<BTreeSet<_>>();
                inherited_messages = inherited_messages
                    .into_iter()
                    .enumerate()
                    .filter_map(|(index, message)| {
                        (!duplicate_indexes.contains(&index)).then_some(message)
                    })
                    .collect();
                messages = compose_frozen_basis_with_resolver(
                    store,
                    workspace,
                    thread,
                    &allowed,
                    &inherited_messages,
                    &messages,
                    &mut checkpoint_graphs,
                )
                .await?;
            }
            let mut own_outputs = BTreeMap::<ScopedHistorySource, (usize, u64)>::new();
            // Only roots produced while projecting a delivered output may consume its
            // delivery grants. Parent summaries and accepted-basis checkpoints have
            // independent provenance, even when their historical leaves overlap.
            let mut delivery_replacements = BTreeMap::<
                ScopedHistorySource,
                BTreeMap<usize, Vec<DeliveryCheckpointImportSource>>,
            >::new();
            if !omits_history && let Some(outputs) = outputs {
                messages = scope_current_stage(Stage::HistoryOutputsRestore, async {
                    record_work(Work::Branches, outputs.branches.len() as u64);
                    verify_output_acknowledgements(&store, workspace, thread, &outputs.branches)
                        .await?;
                    for (branch_index, branch) in outputs.branches.iter().enumerate() {
                        allowed.extend(branch.source_threads.iter().cloned());
                        let RestoredFrozenSelection {
                            messages: mut imported,
                            original_ordinals,
                            boundary_messages,
                            boundary_original_ordinals,
                            model_ordinals,
                        } = restore_authorized_output_branch(
                            &store,
                            workspace,
                            thread,
                            &allowed,
                            branch,
                            FrozenCoverageSelection {
                                sources: &covered_history,
                                event_input_evidence: &covered_event_input_evidence,
                            },
                            &mut checkpoint_graphs,
                        )
                        .await?;
                        ensure!(
                            imported.len() == original_ordinals.len(),
                            "filtered Task output lost its immutable ordinals"
                        );
                        ensure!(
                            boundary_messages.len() == boundary_original_ordinals.len(),
                            "Task output boundary lost its immutable ordinals"
                        );
                        let layout =
                            pioneer_agent::compaction::history::NativeHistoryLayout::from_messages(
                                workspace,
                                thread,
                                &boundary_messages,
                                &vec![0; boundary_messages.len()],
                            )?;
                        for (unit, indexes) in layout.units.iter().zip(&layout.message_indexes) {
                            if unit.role != pioneer_compaction::SourceRole::Own
                                || !unit.complete
                                || unit.protected_input
                            {
                                continue;
                            }
                            for index in indexes {
                                let origin = boundary_messages[*index]
                                    .provenance
                                    .as_ref()
                                    .ok_or_else(|| anyhow::anyhow!("output origin is missing"))?;
                                for reference in &origin.sources {
                                    let reference = source(reference);
                                    let key = ScopedHistorySource {
                                        thread: origin.thread_id.clone(),
                                        source: reference,
                                    };
                                    own_outputs.entry(key.clone()).or_insert((
                                        branch_index,
                                        boundary_original_ordinals[*index],
                                    ));
                                }
                            }
                        }
                        let mut projected_replacements = BTreeMap::new();
                        super::checkpoint::project_accepted_checkpoints_with_boundary_evidence(
                            &store,
                            workspace,
                            thread,
                            &allowed,
                            &mut imported,
                            Some(super::checkpoint::ProjectionBoundaryEvidence {
                                messages: &boundary_messages,
                                model_ordinals: &model_ordinals,
                            }),
                            Some(&mut projected_replacements),
                            &mut checkpoint_graphs,
                        )
                        .await?;
                        for (root, selected) in projected_replacements {
                            let mut grants = BTreeSet::new();
                            for index in selected {
                                let origin = boundary_messages[index]
                                    .provenance
                                    .as_ref()
                                    .ok_or_else(|| {
                                        anyhow::anyhow!("projected output lost its source origin")
                                    })?;
                                for reference in &origin.sources {
                                    grants.insert((
                                        boundary_original_ordinals[index],
                                        origin.thread_id.clone(),
                                        source(reference),
                                    ));
                                }
                            }
                            delivery_replacements.entry(root).or_default().insert(
                                branch_index,
                                grants
                                    .into_iter()
                                    .map(|(output_ordinal, source_thread, source)| {
                                        DeliveryCheckpointImportSource {
                                            output_ordinal,
                                            source_thread,
                                            source,
                                        }
                                    })
                                    .collect(),
                            );
                        }
                        // The delivered text is the transport copy of this exact output.
                        // Denied branches never reach here and retain that disclosed text.
                        messages = remove_delivered_projection_with_resolver(
                            &store,
                            workspace,
                            thread,
                            &allowed,
                            messages,
                            &branch.acknowledgements,
                            &mut checkpoint_graphs,
                        )
                        .await?;
                        messages = compose_frozen_basis_with_resolver(
                            &store,
                            workspace,
                            thread,
                            &allowed,
                            &messages,
                            &imported,
                            &mut checkpoint_graphs,
                        )
                        .await?;
                    }
                    Ok::<_, anyhow::Error>(messages)
                })
                .await?;
            }
            if includes_parent_summary
                && let Some(head) = projection_head.as_ref().and_then(|head| head.clone())
            {
                let selected_head = super::checkpoint::project_compatible_checkpoint_with_resolver(
                    &store,
                    super::checkpoint::ProjectionContext {
                        workspace,
                        context_thread: thread,
                        source_thread: thread,
                        owner: &owner,
                        allowed: &allowed,
                        allow_historical_gaps: projection_head.is_some(),
                    },
                    head.as_str(),
                    &mut messages,
                    &mut checkpoint_graphs,
                )
                .await?;
                if selected_head.as_deref() != Some(head.as_str()) {
                    if fence.resume_turns.is_some() {
                        return Err(super::delivered::FullDeliveryHistory.into());
                    }
                    projection_head = Some(match selected_head {
                        Some(head) => {
                            select_captured_head_for_history_lines(
                                store,
                                workspace,
                                thread,
                                &owner,
                                &head,
                                lines,
                                line,
                                &mut checkpoint_graphs,
                            )
                            .await?
                        }
                        None => None,
                    });
                    continue;
                }
            }
            // The complete authorized composition is the first boundary that
            // can admit a mixed foreign WorkingContext head. Preserve all raw
            // copies until policy has selected its window.
            if includes_parent_summary {
                super::history::prepare_task_input_copy_evidence_with_resolver(
                    store,
                    workspace,
                    &mut messages,
                    &mut checkpoint_graphs,
                )
                .await?;
                super::checkpoint::project_accepted_working_context_checkpoints_with_resolver(
                    store,
                    workspace,
                    thread,
                    &allowed,
                    &mut messages,
                    &mut checkpoint_graphs,
                )
                .await?;
            }
            order_conversation_history(store, workspace, &mut messages).await?;
            if let Some(policy) = policy {
                select_task_history(&mut messages, policy)?;
            }
            // Selection defines the available context. Normalize only inside that
            // boundary so an older representation cannot consume the sole selected
            // copy and then be discarded by the policy.
            super::history::normalize_task_input_copies_with_resolver(
                store,
                workspace,
                &mut messages,
                &mut checkpoint_graphs,
            )
            .await?;
            if let Some(outputs) = outputs {
                let mut requests = BTreeMap::<
                    usize,
                    Vec<pioneer_crud::compaction::DeliveryCheckpointImportSource>,
                >::new();
                for message in &messages {
                    let origin = message.provenance.as_ref().ok_or_else(|| {
                        anyhow::anyhow!("accepted history lost its source origin")
                    })?;
                    if origin.inherited {
                        continue;
                    }
                    for reference in &origin.sources {
                        let key = ScopedHistorySource {
                            thread: origin.thread_id.clone(),
                            source: source(reference),
                        };
                        if let Some(grant) = own_outputs.get(&key) {
                            let (branch_index, ordinal) = *grant;
                            requests.entry(branch_index).or_default().push(
                                pioneer_crud::compaction::DeliveryCheckpointImportSource {
                                    output_ordinal: ordinal,
                                    source_thread: key.thread,
                                    source: key.source,
                                },
                            );
                        } else if let Some(branches) = delivery_replacements.get(&key)
                            && !imports.contains_key(&key)
                        {
                            let graph = checkpoint_graphs
                                .resolve(&store, workspace, Some(&allowed), &key.source)
                                .await?
                                .ok_or_else(|| anyhow::anyhow!("checkpoint root is unavailable"))?;
                            ensure!(
                                !graph.leaves.is_empty(),
                                "checkpoint replacement has no delivered output leaves"
                            );
                            let mut selected_branch = None;
                            for (branch_index, sources) in branches {
                                let mut represented = BTreeSet::new();
                                for grant in sources {
                                    let scoped = ScopedHistorySource {
                                        thread: grant.source_thread.clone(),
                                        source: grant.source.clone(),
                                    };
                                    if grant.source.scope.starts_with("checkpoint:") {
                                        let granted_graph = checkpoint_graphs
                                            .resolve(
                                                &store,
                                                workspace,
                                                Some(&allowed),
                                                &grant.source,
                                            )
                                            .await?
                                            .ok_or_else(|| {
                                                anyhow::anyhow!("granted checkpoint is unavailable")
                                            })?;
                                        represented.extend(granted_graph.leaves.iter().cloned());
                                    } else {
                                        represented.insert(scoped);
                                    }
                                }
                                if represented == graph.leaves {
                                    selected_branch = Some((*branch_index, sources));
                                    break;
                                }
                            }
                            let (branch_index, sources) = selected_branch.ok_or_else(|| {
                                anyhow::anyhow!(
                                    "checkpoint replacement exceeds each accepted Task delivery"
                                )
                            })?;
                            let branch = &outputs.branches[branch_index];
                            let prepared = store
                                .compaction_prepare_delivery_checkpoint_imports(
                                    workspace,
                                    thread,
                                    &branch.snapshot.delivery_id,
                                    &branch.acknowledgement,
                                    sources,
                                    &key.thread,
                                    &key.source,
                                )
                                .await?;
                            imports.entry(key).or_default().extend(prepared);
                        }
                    }
                }
                use futures_util::StreamExt as _;
                // Preserve branch order and bound concurrent validation on the request pool.
                const MAX_BRANCH_READS: usize = 3;
                let read_store = &store;
                let validations = requests
                    .into_iter()
                    .map(|(index, sources)| {
                        let branch = &outputs.branches[index];
                        async move {
                            read_store
                                .compaction_prepare_frozen_imports(
                                    workspace,
                                    thread,
                                    &branch.snapshot.delivery_id,
                                    &branch.acknowledgement,
                                    &sources,
                                )
                                .await
                        }
                    })
                    .collect::<Vec<_>>();
                let mut ordered =
                    futures_util::stream::iter(validations).buffered(MAX_BRANCH_READS);
                while let Some(validated) = ordered.next().await {
                    for grant in validated? {
                        imports
                            .entry(ScopedHistorySource {
                                thread: grant.source_thread().to_owned(),
                                source: grant.source().clone(),
                            })
                            .or_default()
                            .push(grant);
                    }
                }
            }
            // Freeze the selected checkpoint message with its current provenance,
            // just like every other message in the newly accepted history.
            let mut prepared = capture_with_imports_prepared(
                store,
                workspace,
                thread,
                &allowed,
                &messages,
                &imports,
                checkpoint_graphs,
            )
            .await?;

            for (source_thread, expected) in &epochs {
                ensure!(
                    store
                        .compaction_projection_version(workspace, source_thread)
                        .await?
                        == *expected,
                    pioneer_crud::compaction::HistoryPreparationChanged(
                        "parent history changed while freezing the accepted context"
                    )
                );
            }
            if let Some(output) = outputs.filter(|_| !omits_history) {
                if let Some(parent) = inherited {
                    prepared
                        .publication
                        .lanes
                        .clone_from(&parent.publication.lanes);
                }
                prepared
                    .publication
                    .lanes
                    .push(pioneer_crud::compaction::LaneHistoryRead {
                        thread: thread.into(),
                        excluded: excluded_turn.map(str::to_owned),
                        fence: fence.clone(),
                        head: captured_head.clone(),
                        selection: output.selection.clone(),
                        turns: turn_selection,
                        prefix_modes,
                    });
            }
            prepared.source_epochs = prepared_source_epochs(&prepared.accepted_scopes, &epochs)?;
            prepared.expected_checkpoint = captured_head.flatten();
            prepared.checkpoint = projection_head.flatten();
            return Ok(prepared);
        }
    })
    .await
}

/// Select a whole captured checkpoint whose graph fits every lineage cutoff
/// and excluded source turn. Historical proof checks precede payload loading;
/// the current append fence alone does not define the past branch boundary.
async fn select_captured_head_for_history_lines(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    owner: &str,
    head: &str,
    lines: &[ConversationHistoryLine],
    line: &ConversationHistoryLine,
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<Option<String>> {
    let mut candidate = Some(head.to_owned());
    let mut seen = BTreeSet::new();
    while let Some(id) = candidate {
        ensure!(seen.insert(id.clone()), "cyclic checkpoint ancestry");
        ensure!(
            seen.len() <= 65_536,
            "checkpoint ancestry exceeds supported quantum"
        );
        let edges = checkpoint_graphs
            .ancestry_edges(store, workspace, &id)
            .await?;
        ensure!(
            edges.owner == owner && edges.thread_id == thread,
            "checkpoint belongs to another context"
        );
        let next = edges.previous.clone();
        let Some(root) = store
            .compaction_checkpoint_source(workspace, thread, &id)
            .await?
        else {
            candidate = next;
            continue;
        };
        let graph = match checkpoint_graphs
            .resolve(store, workspace, None, &root)
            .await
        {
            Err(error)
                if id != head
                    && error
                        .downcast_ref::<super::coverage::EmptyCheckpointCoverage>()
                        .is_some() =>
            {
                candidate = next;
                continue;
            }
            result => result?,
        }
        .ok_or_else(|| anyhow::anyhow!("checkpoint root is unavailable"))?;
        if checkpoint_fits_history_lines(store, workspace, &graph, lines, line, checkpoint_graphs)
            .await?
        {
            return Ok(Some(id));
        }
        candidate = next;
    }
    Ok(None)
}

/// Validate the whole historical graph before omitting covered canonical rows.
/// A saved pre-cutoff checkpoint can prove deleted leaves without reopening their
/// bodies. A later checkpoint needs dated metadata (or a bounded predecessor)
/// for every constrained leaf; its summary is never textually truncated.
async fn checkpoint_fits_history_lines(
    store: &CrudStore,
    workspace: &str,
    graph: &super::coverage::ResolvedCheckpointGraph,
    lines: &[ConversationHistoryLine],
    line: &ConversationHistoryLine,
    resolver: &mut super::coverage::CheckpointGraphResolver,
) -> Result<bool> {
    let mut dated_checkpoints = BTreeMap::new();
    let mut constrained = Vec::new();
    for leaf in &graph.leaves {
        let constraint = lines
            .iter()
            .find(|line| line.thread == leaf.thread)
            .unwrap_or(line);
        if constraint.excluded_turn.as_deref().is_some_and(|excluded| {
            leaf.source
                .scope
                .split_once(':')
                .is_some_and(|(_, turn)| turn == excluded)
        }) {
            return Ok(false);
        }
        let Some(before) = constraint.before else {
            continue;
        };
        constrained.push((leaf, before));
    }
    for page in constrained.chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize) {
        let sources = page
            .iter()
            .map(|(leaf, _)| (leaf.thread.as_str(), &leaf.source))
            .collect::<Vec<_>>();
        let dates = store
            .compaction_history_source_dates(workspace, &sources)
            .await?;
        for (&(leaf, before), date) in page.iter().zip(dates) {
            if let Some(created_at) = date {
                if created_at >= before {
                    return Ok(false);
                }
                continue;
            }
            let mut bounded = false;
            for checkpoint in &graph.checkpoints {
                if !dated_checkpoints.contains_key(checkpoint) {
                    let metadata = store
                        .compaction_checkpoint_metadata(&checkpoint.id)
                        .await?
                        .ok_or_else(|| {
                            anyhow::anyhow!("checkpoint boundary metadata disappeared")
                        })?;
                    let operation = store
                        .compaction_operation(&metadata.operation_id)
                        .await?
                        .ok_or_else(|| anyhow::anyhow!("checkpoint operation disappeared"))?;
                    let snapshot: serde_json::Value = serde_json::from_str(&operation.snapshot)?;
                    ensure!(
                        snapshot.is_object()
                            && snapshot
                                .get("owner")
                                .is_none_or(|owner| owner.as_str() == Some(metadata.owner.as_str()))
                            && snapshot
                                .get("id")
                                .is_none_or(|id| id.as_str() == Some(operation.id.as_str())),
                        "checkpoint boundary operation identity mismatch"
                    );
                    let admitted_at = snapshot
                        .get("admission")
                        .and_then(|admission| admission.get("admitted_at_ms"))
                        .and_then(serde_json::Value::as_u64);
                    dated_checkpoints.insert(checkpoint.clone(), admitted_at);
                }
                if dated_checkpoints[checkpoint].is_some_and(|admitted_at| {
                    admitted_at < before.timestamp_millis().max(0) as u64
                }) {
                    let covered = resolver
                        .resolve(store, workspace, None, checkpoint)
                        .await?
                        .ok_or_else(|| anyhow::anyhow!("checkpoint predecessor disappeared"))?;
                    if covered.leaves.contains(leaf) {
                        bounded = true;
                        break;
                    }
                }
            }
            if !bounded {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(super) fn prepared_source_epochs(
    accepted_scopes: &BTreeSet<String>,
    captured_epochs: &BTreeMap<String, u64>,
) -> Result<BTreeMap<String, u64>> {
    accepted_scopes
        .iter()
        .map(|source_thread| {
            captured_epochs
                .get(source_thread)
                .copied()
                .map(|epoch| (source_thread.clone(), epoch))
                .ok_or_else(|| anyhow::anyhow!("prepared manifest scope lost its source epoch"))
        })
        .collect()
}

/// Remove only identified raw transport copies. A summary is atomic: text that
/// already summarizes a delivery is retained and is never rematerialized.
#[cfg(test)]
pub(super) async fn remove_delivered_projection(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    allowed: &BTreeSet<String>,
    messages: Vec<ChatMessage>,
    acknowledgements: &[SourceRef],
) -> Result<Vec<ChatMessage>> {
    let mut checkpoint_graphs = super::coverage::CheckpointGraphResolver::default();
    remove_delivered_projection_with_resolver(
        store,
        workspace,
        thread,
        allowed,
        messages,
        acknowledgements,
        &mut checkpoint_graphs,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn remove_delivered_projection_with_resolver(
    _store: &CrudStore,
    _workspace: &str,
    thread: &str,
    _allowed: &BTreeSet<String>,
    messages: Vec<ChatMessage>,
    acknowledgements: &[SourceRef],
    _checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<Vec<ChatMessage>> {
    let copies = acknowledgements.iter().cloned().collect::<BTreeSet<_>>();
    for message in &messages {
        let origin = message
            .provenance
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("history has no source identity"))?;
        if origin
            .sources
            .iter()
            .any(|reference| copies.contains(&source(reference)))
        {
            ensure!(
                origin.thread_id == thread && origin.sources.len() == 1,
                "delivery copy spans another canonical source"
            );
        }
    }
    Ok(messages
        .into_iter()
        .filter(|message| {
            !message
                .provenance
                .as_ref()
                .unwrap()
                .sources
                .iter()
                .any(|reference| copies.contains(&source(reference)))
        })
        .collect())
}

/// Both planning and rendering recheck the current workspace, thread and
/// revision. Only the primary acknowledgement supplies the logical turn.
async fn verify_output_acknowledgements(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    branches: &[super::delivered::AuthorizedOutputBranch],
) -> Result<()> {
    for chunk in branches.chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize) {
        let acks = chunk
            .iter()
            .map(|b| b.acknowledgement.clone())
            .collect::<Vec<_>>();
        for page in bounded_context_source_pages(&acks)? {
            ensure!(
                store
                    .compaction_references_current(workspace, thread, page)
                    .await?,
                "accepted delivery acknowledgement changed"
            );
        }
    }
    Ok(())
}

/// Both the payload-free policy plan and execution must observe the same
/// authorized output body, logical turn and acknowledgement identity.
async fn restore_authorized_output_branch(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    allowed: &BTreeSet<String>,
    branch: &super::delivered::AuthorizedOutputBranch,
    coverage: FrozenCoverageSelection<'_>,
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<RestoredFrozenSelection> {
    let mut restored = restore_frozen_excluding_coverage(
        store,
        workspace,
        &branch.snapshot.output.source_thread,
        allowed,
        &branch.snapshot.output.history,
        branch.verified_references.as_ref(),
        coverage,
        checkpoint_graphs,
    )
    .await?;
    ensure!(
        restored.messages.len() == restored.original_ordinals.len(),
        "filtered Task output lost its immutable ordinals"
    );
    // The command only projects provenance onto retained messages.
    if restored.messages.is_empty() && restored.boundary_messages.is_empty() {
        return Ok(restored);
    }
    let logical = store
        .compaction_task_delivery_command(workspace, thread, &branch.acknowledgement)
        .await?;
    for message in restored
        .messages
        .iter_mut()
        .chain(restored.boundary_messages.iter_mut())
    {
        let origin = message
            .provenance
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("accepted Task output has no source identity"))?;
        origin.context_thread = Some(thread.into());
        if !origin.inherited && logical.is_some() {
            origin.logical_turn_id = logical.clone();
        }
    }
    Ok(restored)
}

#[cfg(test)]
pub(super) async fn compose_frozen_basis(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    allowed: &BTreeSet<String>,
    inherited: &[ChatMessage],
    own: &[ChatMessage],
) -> Result<Vec<ChatMessage>> {
    let mut checkpoint_graphs = super::coverage::CheckpointGraphResolver::default();
    compose_frozen_basis_with_resolver(
        store,
        workspace,
        thread,
        allowed,
        inherited,
        own,
        &mut checkpoint_graphs,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn compose_frozen_basis_with_resolver(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    allowed: &BTreeSet<String>,
    inherited: &[ChatMessage],
    own: &[ChatMessage],
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<Vec<ChatMessage>> {
    scope_current_stage(Stage::HistoryCompose, async {
        use pioneer_agent::compaction::composition::{
            AcceptedContextBranch, ScopedHistorySource, compose_context,
        };
        let mut checkpoints = BTreeMap::new();
        let mut checkpoint_domains = BTreeMap::new();
        let mut checkpoint_evidence = BTreeMap::new();
        for message in inherited.iter().chain(own) {
            let origin = message.provenance.as_ref().ok_or_else(|| {
                anyhow::anyhow!("accepted Task basis has no canonical source identity")
            })?;
            for reference in &origin.sources {
                if reference.scope.starts_with("checkpoint:") {
                    let source = source(reference);
                    let key = ScopedHistorySource {
                        thread: origin.thread_id.clone(),
                        source: source.clone(),
                    };
                    if !checkpoints.contains_key(&key) {
                        let graph = checkpoint_graphs
                            .resolve(store, workspace, Some(allowed), &source)
                            .await?
                            .ok_or_else(|| anyhow::anyhow!("checkpoint root is unavailable"))?;
                        let metadata = checkpoint_graphs
                            .projection_metadata(store, workspace, &graph)
                            .await?;
                        checkpoint_domains.insert(key.clone(), metadata.coverage_domain);
                        checkpoints.insert(key.clone(), graph.leaves.clone());
                        checkpoint_evidence.insert(key, graph);
                    }
                }
            }
        }
        let mut inherited = inherited.to_vec();
        let mut own = own.to_vec();
        for message in inherited.iter_mut().chain(own.iter_mut()) {
            let origin = message.provenance.as_mut().expect("accepted origin");
            let [source] = origin.sources.as_slice() else {
                continue;
            };
            if !source.scope.starts_with("checkpoint:") {
                continue;
            }
            let key = ScopedHistorySource {
                thread: origin.thread_id.clone(),
                source: self::source(source),
            };
            let graph = checkpoint_evidence
                .get(&key)
                .ok_or_else(|| anyhow::anyhow!("checkpoint graph evidence disappeared"))?;
            super::checkpoint::merge_graph_input_evidence(origin, graph);
        }
        loop {
            let result = compose_context(
                workspace,
                thread,
                &[
                    AcceptedContextBranch {
                        thread,
                        messages: &inherited,
                        checkpoints: &checkpoints,
                        checkpoint_domains: &checkpoint_domains,
                    },
                    AcceptedContextBranch {
                        thread,
                        messages: &own,
                        checkpoints: &checkpoints,
                        checkpoint_domains: &checkpoint_domains,
                    },
                ],
            );
            let Err(error) = result else {
                return result;
            };
            let Some(overlap) = error
                .downcast_ref::<pioneer_agent::compaction::composition::SplitRawInputsRequired>()
            else {
                return Err(error);
            };
            let split_inherited = super::compatible::split_raw_overlap(
                store,
                workspace,
                allowed,
                &inherited,
                &overlap.affected,
            )
            .await?;
            let split_own = super::compatible::split_raw_overlap(
                store,
                workspace,
                allowed,
                &own,
                &overlap.affected,
            )
            .await?;
            ensure!(
                split_inherited != inherited || split_own != own,
                "overlapping raw units cannot be normalized as canonical inputs"
            );
            inherited = split_inherited;
            own = split_own;
        }
    })
    .await
}

/// Admission bounds which ancestor sources are available; it does not grant
/// permission to move them ahead of earlier child messages. Use original
/// source dates across both lines, just as accepted Task execution does.
pub(super) async fn order_conversation_history(
    store: &CrudStore,
    workspace: &str,
    messages: &mut Vec<ChatMessage>,
) -> Result<()> {
    order_history_by_creation(store, workspace, messages).await
}

/// Order messages by the creation time of their original rows.
/// A missing original (including an old checkpoint's removed leaves) keeps
/// its recorded place; delivery and checkpoint publication times are not
/// substitutes for source creation time.
pub(super) async fn order_history_by_creation(
    store: &CrudStore,
    workspace: &str,
    messages: &mut Vec<ChatMessage>,
) -> Result<()> {
    use pioneer_crud::compaction::PagedSource;

    if messages.len() < 2 {
        return Ok(());
    }
    let mut wanted = BTreeMap::<(String, String, &'static str), BTreeSet<String>>::new();
    for message in messages.iter() {
        let Some(origin) = message.provenance.as_ref() else {
            continue;
        };
        for source in &origin.sources {
            let Some((kind, turn)) = source.scope.split_once(':') else {
                continue;
            };
            let kind = match kind {
                "input" => "input",
                "event" => "event",
                "context" => "context",
                _ => continue,
            };
            wanted
                .entry((origin.thread_id.clone(), turn.to_owned(), kind))
                .or_default()
                .insert(source.id.clone());
        }
    }
    let mut created = BTreeMap::new();
    let mut deliveries = BTreeMap::new();
    for ((thread, turn, kind), mut ids) in wanted {
        let kind = match kind {
            "input" => PagedSource::Input,
            "event" => PagedSource::Event,
            "context" => PagedSource::ProviderContext,
            _ => unreachable!(),
        };
        let mut after = 0;
        while !ids.is_empty() {
            let page = store
                .compaction_source_metadata_page(workspace, &thread, &turn, kind, after)
                .await?;
            if page.next_sequence <= after {
                break;
            }
            after = page.next_sequence;
            for row in page.entries {
                // An unprojected event cannot yet be distinguished from a
                // delivery copy without reading its body. Keep its old place.
                // input_copy can retain authoritative attachment metadata;
                // its classification alone does not make its date unusable.
                if ids.remove(&row.reference.id)
                    && (!matches!(kind, PagedSource::Event) || row.projection_kind.is_some())
                {
                    let key = (thread.clone(), row.reference.scope, row.reference.id);
                    if row
                        .item_id
                        .as_deref()
                        .and_then(pioneer_protocol::task_delivery_id_from_result_item_id)
                        .is_some()
                    {
                        // Imported output keeps its original dates. For a linked
                        // result the delivery itself is the only local source.
                        deliveries.insert(key, row.created_at);
                    } else {
                        created.insert(key, row.created_at);
                    }
                }
            }
        }
    }
    let missing_items = messages
        .iter()
        .filter_map(|message| message.provenance.as_ref())
        .filter(|origin| {
            !origin.sources.iter().any(|source| {
                created.contains_key(&(
                    origin.thread_id.clone(),
                    source.scope.clone(),
                    source.id.clone(),
                ))
            })
        })
        .flat_map(|origin| {
            origin.sources.iter().filter_map(|source| {
                source
                    .scope
                    .strip_prefix("item:")
                    .map(|turn| (origin.thread_id.clone(), turn.to_owned(), source.id.clone()))
            })
        })
        .collect::<BTreeSet<_>>();
    for (thread, turn, id) in missing_items {
        if let Some(time) = store
            .compaction_item_created_at(workspace, &thread, &turn, &id)
            .await?
        {
            created.insert((thread, format!("item:{turn}"), id), time);
        }
    }
    if created.is_empty() && deliveries.is_empty() {
        return Ok(());
    }
    let created_at = |message: &ChatMessage| {
        message.provenance.as_ref().and_then(|origin| {
            origin
                .sources
                .iter()
                .filter_map(|source| {
                    created.get(&(
                        origin.thread_id.clone(),
                        source.scope.clone(),
                        source.id.clone(),
                    ))
                })
                .min()
                .cloned()
        })
    };
    let mut calls = BTreeMap::new();
    for message in messages.iter() {
        if let (Some(origin), Some(time)) = (&message.provenance, created_at(message)) {
            for call in message.tool_calls.iter().flatten() {
                calls.insert(
                    (
                        origin.thread_id.clone(),
                        origin.unit_id.clone(),
                        call.id.clone(),
                    ),
                    time,
                );
            }
        }
    }
    let call_time = |message: &ChatMessage| {
        let origin = message.provenance.as_ref()?;
        calls
            .get(&(
                origin.thread_id.clone(),
                origin.unit_id.clone(),
                message.tool_call_id.clone()?,
            ))
            .copied()
    };
    // A standalone result is an assistant message. A delivery received
    // mid-round must follow all of that round's tool outcomes, even when
    // replaying a snapshot that put it between the call and its results.
    let mut release = deliveries
        .values()
        .map(|&at| (at, at))
        .collect::<BTreeMap<_, _>>();
    if !release.is_empty() {
        for message in messages
            .iter()
            .filter(|m| m.role == pioneer_provider::Role::Tool)
        {
            if let (Some(start), Some(end)) = (call_time(message), created_at(message))
                && start <= end
            {
                for (_, at) in release.range_mut(start..=end) {
                    *at = (*at).max(end);
                }
            }
        }
    }
    let ordering_time = |message: &ChatMessage| {
        let Some(time) = created_at(message) else {
            let origin = message.provenance.as_ref()?;
            let [source] = origin.sources.as_slice() else {
                return None;
            };
            let at = deliveries.get(&(
                origin.thread_id.clone(),
                source.scope.clone(),
                source.id.clone(),
            ))?;
            return Some((release[at], 2u8, *at));
        };
        // Item events have whole-second dates, while provider rounds retain
        // fractions. That rounding cannot put an outcome before its own call.
        if message.role == pioneer_provider::Role::Tool
            && time.timestamp_subsec_nanos() == 0
            && let Some(call) = call_time(message)
            && time.timestamp() == call.timestamp()
        {
            return Some((time.max(call), u8::from(time < call), time.max(call)));
        }
        Some((time, 0, time))
    };
    // Unknown originals keep their slots, but are not chronological barriers.
    // Sort only dated messages, then put them back into the dated slots. The
    // stable sort preserves the recorded order of equal source timestamps.
    let mut dated = messages
        .iter()
        .filter(|message| ordering_time(message).is_some())
        .cloned()
        .collect::<Vec<_>>();
    dated.sort_by_cached_key(&ordering_time);
    let mut dated = dated.into_iter();
    for message in messages.iter_mut() {
        if ordering_time(message).is_some() {
            *message = dated.next().expect("one message per dated slot");
        }
    }
    Ok(())
}

pub(crate) fn default_task_context_policy() -> pioneer_protocol::TaskAgentContextPolicy {
    pioneer_protocol::TaskAgentContextPolicy {
        mode: pioneer_protocol::TaskAgentContextMode::LastNTurns,
        max_turns: Some(6),
        include_parent_summary: true,
        include_artifacts: false,
        custom_context: None,
    }
}

pub(super) fn select_task_history(
    messages: &mut Vec<ChatMessage>,
    policy: &pioneer_protocol::TaskAgentContextPolicy,
) -> Result<()> {
    use pioneer_protocol::TaskAgentContextMode as Mode;
    if matches!(policy.mode, Mode::Empty | Mode::Custom) {
        messages.clear();
        return Ok(());
    }
    let mut keys = Vec::with_capacity(messages.len());
    let mut last_occurrence = BTreeMap::new();
    let mut delivered = messages
        .iter()
        .filter_map(|m| m.provenance.as_ref()?.logical_turn_id.as_deref())
        .collect::<BTreeSet<_>>();
    let mut siblings = BTreeMap::<&str, Vec<String>>::new();
    for (index, message) in messages.iter().enumerate() {
        let origin = message.provenance.as_ref().ok_or_else(|| {
            anyhow::anyhow!("Task context selection requires canonical source identities")
        })?;
        ensure!(
            !origin.sources.is_empty(),
            "Task context message has no canonical sources"
        );
        let summary = origin
            .sources
            .iter()
            .all(|source| source.scope.starts_with("checkpoint:"));
        if summary {
            keys.push(None);
            continue;
        }
        let mut turns = origin
            .sources
            .iter()
            .map(|source| {
                source
                    .scope
                    .split_once(':')
                    .map(|(_, turn)| turn.to_owned())
                    .ok_or_else(|| anyhow::anyhow!("Task source has no canonical turn scope"))
            })
            .collect::<Result<BTreeSet<_>>>()?;
        ensure!(
            turns.len() == 1,
            "Task message spans unrelated canonical turns"
        );
        let physical = turns.pop_first().expect("one source turn");
        if origin.logical_turn_id.is_none() && delivered.remove(physical.as_str()) {
            siblings
                .entry(&origin.thread_id)
                .or_default()
                .push(physical.clone());
        }
        let key = origin.logical_turn_id.clone().unwrap_or(physical);
        last_occurrence.insert(key.clone(), index);
        keys.push(Some(key));
    }
    // A late outcome keeps its exchange recent relative to unrelated work.
    // Among sibling Tasks, spend those same history slots in command order:
    // a slower first worker must not displace the newer command. Only selection
    // changes, never the order of messages or their frozen source identities.
    for commands in siblings.into_values().filter(|group| group.len() > 1) {
        let mut slots = commands
            .iter()
            .map(|id| last_occurrence[id])
            .collect::<Vec<_>>();
        slots.sort_unstable();
        last_occurrence.extend(commands.into_iter().zip(slots));
    }
    let selected = selected_task_turns(last_occurrence, policy);
    let mut index = 0;
    messages.retain(|_| {
        let keep = match &keys[index] {
            None => policy.include_parent_summary,
            Some(turn) => selected.contains(turn),
        };
        index += 1;
        keep
    });
    Ok(())
}

fn selected_task_turns(
    last_occurrence: BTreeMap<String, usize>,
    policy: &pioneer_protocol::TaskAgentContextPolicy,
) -> BTreeSet<String> {
    use pioneer_protocol::TaskAgentContextMode as Mode;
    let max_turns = match policy.mode {
        Mode::SummaryOnly => 0,
        Mode::InheritParent => policy.max_turns.unwrap_or(12).max(1) as usize,
        Mode::LastNTurns => policy.max_turns.unwrap_or(6).max(1) as usize,
        Mode::Empty | Mode::Custom => 0,
    };
    let mut turns = last_occurrence.into_iter().collect::<Vec<_>>();
    turns.sort_by_key(|(_, index)| *index);
    turns
        .into_iter()
        .rev()
        .take(max_turns)
        .map(|(turn, _)| turn)
        .collect()
}

struct TaskPolicyMetadataSelection {
    selected_sources: BTreeSet<ScopedHistorySource>,
    excluded_sources: BTreeSet<ScopedHistorySource>,
    selected_summary_leaves: BTreeSet<ScopedHistorySource>,
}

/// Run the same source composition and checkpoint projection as execution on
/// payload-free provenance. A frozen input whose body has been deleted can
/// still participate in turn ordering without being hydrated. If canonical
/// raw inputs require splitting, no pre-hydration policy exclusion is safe.
async fn select_task_metadata_after_composition(
    store: &CrudStore,
    workspace: &str,
    execution_thread: &str,
    allowed: &BTreeSet<String>,
    inherited: &[ChatMessage],
    following: &[ChatMessage],
    outputs: Option<&super::delivered::AuthorizedOutputSet>,
    covered_history: &BTreeSet<ScopedHistorySource>,
    covered_event_input_evidence: &BTreeMap<ScopedHistorySource, String>,
    external_head: Option<&str>,
    policy: &pioneer_protocol::TaskAgentContextPolicy,
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<Option<TaskPolicyMetadataSelection>> {
    use pioneer_agent::compaction::composition::{AcceptedContextBranch, compose_context};
    // A mixed frozen wire message cannot be partially hydrated without also
    // reading a possibly deleted input copy. Keep the conservative path for
    // that shape; ordinary event/context messages are hydrated separately.
    if external_head.is_some()
        && inherited.iter().any(|message| {
            message.provenance.as_ref().is_some_and(|origin| {
                origin
                    .sources
                    .iter()
                    .any(|source| source.scope.starts_with("input:"))
                    && origin.sources.iter().any(|source| {
                        !source.scope.starts_with("input:")
                            && !source.scope.starts_with("checkpoint:")
                    })
            })
        })
    {
        return Ok(None);
    }
    async fn compose_metadata(
        store: &CrudStore,
        workspace: &str,
        execution_thread: &str,
        allowed: &BTreeSet<String>,
        inherited: &[ChatMessage],
        following: &[ChatMessage],
        checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
    ) -> Result<Option<Vec<ChatMessage>>> {
        let mut checkpoints = BTreeMap::new();
        let mut checkpoint_domains = BTreeMap::new();
        for message in inherited.iter().chain(following) {
            let origin = message
                .provenance
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("Task metadata has no canonical source"))?;
            for source in &origin.sources {
                if !source.scope.starts_with("checkpoint:") {
                    continue;
                }
                let source = self::source(source);
                let key = ScopedHistorySource {
                    thread: origin.thread_id.clone(),
                    source: source.clone(),
                };
                if checkpoints.contains_key(&key) {
                    continue;
                }
                let graph = checkpoint_graphs
                    .resolve(store, workspace, Some(allowed), &source)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("checkpoint source disappeared"))?;
                let metadata = checkpoint_graphs
                    .projection_metadata(store, workspace, &graph)
                    .await?;
                checkpoint_domains.insert(key.clone(), metadata.coverage_domain);
                checkpoints.insert(key, graph.leaves.clone());
            }
        }
        match compose_context(
            workspace,
            execution_thread,
            &[
                AcceptedContextBranch {
                    thread: execution_thread,
                    messages: inherited,
                    checkpoints: &checkpoints,
                    checkpoint_domains: &checkpoint_domains,
                },
                AcceptedContextBranch {
                    thread: execution_thread,
                    messages: following,
                    checkpoints: &checkpoints,
                    checkpoint_domains: &checkpoint_domains,
                },
            ],
        ) {
            Ok(messages) => Ok(Some(messages)),
            Err(error)
                if error
                    .downcast_ref::<pioneer_agent::compaction::composition::SplitRawInputsRequired>(
                    )
                    .is_some() =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }
    let Some(mut composed) = compose_metadata(
        store,
        workspace,
        execution_thread,
        allowed,
        inherited,
        following,
        checkpoint_graphs,
    )
    .await?
    else {
        return Ok(None);
    };
    let mut output_allowed = allowed.clone();
    if let Some(outputs) = outputs {
        verify_output_acknowledgements(store, workspace, execution_thread, &outputs.branches)
            .await?;
        for branch in &outputs.branches {
            output_allowed.extend(branch.source_threads.iter().cloned());
            let imported = restore_authorized_output_branch(
                store,
                workspace,
                execution_thread,
                &output_allowed,
                branch,
                FrozenCoverageSelection {
                    sources: covered_history,
                    event_input_evidence: covered_event_input_evidence,
                },
                checkpoint_graphs,
            )
            .await?
            .messages;
            composed = remove_delivered_projection_with_resolver(
                store,
                workspace,
                execution_thread,
                &output_allowed,
                composed,
                &branch.acknowledgements,
                checkpoint_graphs,
            )
            .await?;
            let Some(next) = compose_metadata(
                store,
                workspace,
                execution_thread,
                &output_allowed,
                &composed,
                &imported,
                checkpoint_graphs,
            )
            .await?
            else {
                return Ok(None);
            };
            composed = next;
        }
    }
    if let Some(head) = external_head {
        let owner = super::native::native_owner(workspace, execution_thread);
        super::checkpoint::project_compatible_checkpoint_with_resolver(
            store,
            super::checkpoint::ProjectionContext {
                workspace,
                context_thread: execution_thread,
                source_thread: execution_thread,
                owner: &owner,
                allowed: &output_allowed,
                allow_historical_gaps: true,
            },
            head,
            &mut composed,
            checkpoint_graphs,
        )
        .await?;
    }
    let sources = |messages: &[ChatMessage]| {
        messages
            .iter()
            .filter_map(|message| message.provenance.as_ref())
            .flat_map(|origin| {
                origin.sources.iter().map(|source| ScopedHistorySource {
                    thread: origin.thread_id.clone(),
                    source: self::source(source),
                })
            })
            .collect::<BTreeSet<_>>()
    };
    order_history_by_creation(store, workspace, &mut composed).await?;
    let all_sources = sources(&composed);
    select_task_history(&mut composed, policy)?;
    let selected_sources = sources(&composed);
    let mut selected_summary_leaves = BTreeSet::new();
    for message in &composed {
        let origin = message.provenance.as_ref().expect("composed source");
        if !origin
            .sources
            .iter()
            .all(|source| source.scope.starts_with("checkpoint:"))
        {
            continue;
        }
        for source in &origin.sources {
            let graph = checkpoint_graphs
                .resolve(
                    store,
                    workspace,
                    Some(&output_allowed),
                    &self::source(source),
                )
                .await?
                .ok_or_else(|| anyhow::anyhow!("selected checkpoint disappeared"))?;
            selected_summary_leaves.extend(graph.leaves.iter().cloned());
        }
    }
    Ok(Some(TaskPolicyMetadataSelection {
        excluded_sources: all_sources.difference(&selected_sources).cloned().collect(),
        selected_sources,
        selected_summary_leaves,
    }))
}

#[cfg(test)]
pub(crate) async fn capture(
    store: &CrudStore,
    workspace: &str,
    owner_thread: &str,
    allowed_threads: &BTreeSet<String>,
    messages: &[ChatMessage],
) -> Result<FrozenHistoryRef> {
    Ok(
        capture_prepared(store, workspace, owner_thread, allowed_threads, messages)
            .await?
            .descriptor,
    )
}

pub(crate) async fn capture_prepared(
    store: &CrudStore,
    workspace: &str,
    owner_thread: &str,
    allowed_threads: &BTreeSet<String>,
    messages: &[ChatMessage],
) -> Result<PreparedHistory> {
    capture_with_imports_prepared(
        store,
        workspace,
        owner_thread,
        allowed_threads,
        messages,
        &BTreeMap::new(),
        super::coverage::CheckpointGraphResolver::default(),
    )
    .await
}

/// Freeze the exact Task history supplied to the runtime and carry forward
/// only the import grants verified against that execution's accepted basis.
pub(crate) async fn capture_task_runtime_prepared(
    store: &CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
    allowed: &BTreeSet<String>,
    messages: &[ChatMessage],
) -> Result<PreparedHistory> {
    if messages.iter().any(|message| {
        message
            .provenance
            .as_ref()
            .is_some_and(|origin| !origin.inherited && origin.thread_id != thread)
    }) && let Some(basis) = store
        .compaction_task_basis_snapshot(workspace, thread, turn)
        .await?
        && !basis.history_json.trim_start().starts_with('[')
    {
        let descriptor = serde_json::from_str(&basis.history_json)?;
        let _hold = acquire_history_json(store, workspace, &basis.history_json).await?;
        let mut graphs = super::coverage::CheckpointGraphResolver::default();
        let imports = prepare_accepted_task_imports(
            store,
            workspace,
            thread,
            turn,
            &basis.parent_thread,
            &descriptor,
            allowed,
            messages,
            &mut graphs,
        )
        .await?;
        return capture_with_imports_prepared(
            store, workspace, thread, allowed, messages, &imports, graphs,
        )
        .await;
    }
    capture_prepared(store, workspace, thread, allowed, messages).await
}

struct CaptureRenderer {
    event_input_roles: bool,
    checkpoint_graphs: super::coverage::CheckpointGraphResolver,
}

/// Build the exact reference identity used before frozen manifests recorded
/// event-input roles. Upgrade tests use this to exercise an installed manifest
/// rather than a current manifest whose optional role merely happens to be
/// absent.
#[cfg(test)]
pub(crate) async fn capture_legacy_event_references(
    store: &CrudStore,
    workspace: &str,
    owner_thread: &str,
    allowed_threads: &BTreeSet<String>,
    messages: &[ChatMessage],
) -> Result<FrozenHistoryRef> {
    Ok(capture_with_imports_prepared_using_renderer(
        store,
        workspace,
        owner_thread,
        allowed_threads,
        messages,
        &BTreeMap::new(),
        CaptureRenderer {
            event_input_roles: false,
            checkpoint_graphs: super::coverage::CheckpointGraphResolver::default(),
        },
    )
    .await?
    .descriptor)
}

pub(super) async fn capture_with_imports_prepared(
    store: &CrudStore,
    workspace: &str,
    owner_thread: &str,
    allowed_threads: &BTreeSet<String>,
    messages: &[ChatMessage],
    imports: &BTreeMap<ScopedHistorySource, Vec<PreparedFrozenImport>>,
    checkpoint_graphs: super::coverage::CheckpointGraphResolver,
) -> Result<PreparedHistory> {
    capture_with_imports_prepared_using_renderer(
        store,
        workspace,
        owner_thread,
        allowed_threads,
        messages,
        imports,
        CaptureRenderer {
            event_input_roles: true,
            checkpoint_graphs,
        },
    )
    .await
}

async fn capture_with_imports_prepared_using_renderer(
    store: &CrudStore,
    workspace: &str,
    owner_thread: &str,
    allowed_threads: &BTreeSet<String>,
    messages: &[ChatMessage],
    imports: &BTreeMap<ScopedHistorySource, Vec<PreparedFrozenImport>>,
    renderer: CaptureRenderer,
) -> Result<PreparedHistory> {
    scope_current_stage(Stage::HistoryFreeze, async {
        record_work(Work::Messages, messages.len() as u64);
        let mut checkpoint_graphs = renderer.checkpoint_graphs;
        ensure!(
            allowed_threads.contains(owner_thread),
            "frozen history owner is not authorized"
        );
        for message in messages {
            let origin = message.provenance.as_ref().ok_or_else(|| {
                anyhow::anyhow!("new frozen history requires canonical source identities")
            })?;
            authorize(workspace, allowed_threads, origin)?;
        }
        let (references, digest) = scope_current_stage(Stage::HistoryFreezeBuild, async {
            let mut references = Vec::with_capacity(messages.len());
            let mut digest = Sha256::new();
            for message in messages {
                let origin = message.provenance.as_ref().ok_or_else(|| {
                    anyhow::anyhow!("new frozen history requires canonical source identities")
                })?;
                let wire_sha256 = wire_digest(message)?;
                let mut reference = FrozenMessageRef {
                    logical_turn_id: origin.logical_turn_id.clone(),
                    source_thread: origin.thread_id.clone(),
                    context_thread: origin.context_thread.clone(),
                    unit_id: origin.unit_id.clone(),
                    sources: origin.sources.iter().map(source).collect(),
                    event_input_role: None,
                    source_aliases: origin
                        .source_aliases
                        .iter()
                        .map(|alias| FrozenSourceAlias {
                            represented_thread: alias.represented_thread_id.clone(),
                            represented_source: source(&alias.represented_source),
                            source_thread: alias.thread_id.clone(),
                            source: source(&alias.source),
                        })
                        .collect(),
                    ambiguous_input_aliases: origin
                        .ambiguous_input_aliases
                        .iter()
                        .map(|alias| FrozenInputAliasConflict {
                            source_thread: alias.thread_id.clone(),
                            source: source(&alias.source),
                        })
                        .collect(),
                    publication_aliases: None,
                    inherited: origin.inherited,
                    complete: origin.complete,
                    protected_input: origin.protected_input,
                    wire_sha256,
                    replay_source: None,
                    tool_item_id: None,
                    tool_call_id: message.tool_call_id.clone(),
                    tool_name: message.name.clone(),
                };
                if let [checkpoint] = reference.sources.as_slice()
                    && checkpoint.scope.starts_with("checkpoint:")
                {
                    let graph = checkpoint_graphs
                        .resolve(store, workspace, Some(allowed_threads), checkpoint)
                        .await?
                        .ok_or_else(|| anyhow::anyhow!("frozen checkpoint graph is unavailable"))?;
                    reference.publication_aliases =
                        Some(pioneer_compaction::frozen::FrozenPublicationAliases {
                            source_aliases: reference
                                .source_aliases
                                .iter()
                                .filter(|alias| {
                                    let copy = ScopedHistorySource {
                                        thread: alias.source_thread.clone(),
                                        source: alias.source.clone(),
                                    };
                                    let represented = ScopedHistorySource {
                                        thread: alias.represented_thread.clone(),
                                        source: alias.represented_source.clone(),
                                    };
                                    graph.replay_aliases.get(&copy) != Some(&represented)
                                })
                                .cloned()
                                .collect(),
                            ambiguous_input_aliases: reference
                                .ambiguous_input_aliases
                                .iter()
                                .filter(|marker| {
                                    !graph
                                        .ambiguous_input_aliases
                                        .contains(&ScopedHistorySource {
                                            thread: marker.source_thread.clone(),
                                            source: marker.source.clone(),
                                        })
                                })
                                .cloned()
                                .collect(),
                        });
                }
                reference.validate()?;
                if let [full_source] = reference.sources.as_slice()
                    && let Some(turn) = full_source.scope.strip_prefix("item:")
                {
                    let payload = super::history::reference_payload(
                        &store,
                        workspace,
                        &reference.source_thread,
                        full_source,
                    )
                    .await?;
                    let item: pioneer_protocol::TurnItem = serde_json::from_str(&payload)?;
                    reference.tool_item_id = Some(item.item_id().to_owned());
                    reference.replay_source = store
                        .compaction_context_reference_for_item(
                            workspace,
                            &reference.source_thread,
                            turn,
                            item.item_id(),
                            "tool_result_v2",
                        )
                        .await?;
                }
                references.push(reference);
            }
            if renderer.event_input_roles {
                let mut event_projections = BTreeMap::new();
                let mut event_sources = BTreeMap::<String, BTreeSet<SourceRef>>::new();
                for reference in &references {
                    if let [source] = reference.sources.as_slice()
                        && source.scope.starts_with("event:")
                    {
                        event_sources
                            .entry(reference.source_thread.clone())
                            .or_default()
                            .insert(source.clone());
                    }
                }
                for (thread, sources) in event_sources {
                    for projection in super::history::historical_event_projections(
                        store, workspace, &thread, sources,
                    )
                    .await?
                    {
                        let role = match projection.projection_kind.as_str() {
                            "input" | "input_revision" => {
                                pioneer_compaction::frozen::FrozenEventInputRole::Authoritative
                            }
                            "input_deleted" => {
                                pioneer_compaction::frozen::FrozenEventInputRole::Deleted
                            }
                            "input_copy" => {
                                pioneer_compaction::frozen::FrozenEventInputRole::InputCopy
                            }
                            _ => continue,
                        };
                        event_projections.insert((thread.clone(), projection.reference), role);
                    }
                }
                for reference in &mut references {
                    if let [source] = reference.sources.as_slice() {
                        reference.event_input_role = event_projections
                            .get(&(reference.source_thread.clone(), source.clone()))
                            .copied();
                    }
                }
            }
            // Validate both render and replay dependencies before restore reads any
            // context payload, and before a manifest can be created. Existing frozen
            // histories retain their independent legacy restore rules.
            let mut context_sources = BTreeMap::<String, BTreeSet<SourceRef>>::new();
            for reference in &references {
                for source in reference
                    .sources
                    .iter()
                    .chain(reference.replay_source.iter())
                {
                    if source.scope.starts_with("context:") {
                        context_sources
                            .entry(reference.source_thread.clone())
                            .or_default()
                            .insert(source.clone());
                    }
                }
            }
            for (thread, sources) in context_sources {
                let sources = sources.into_iter().collect::<Vec<_>>();
                for page in bounded_context_source_pages(&sources)? {
                    ensure!(
                        store
                            .compaction_model_context_sources_current(workspace, &thread, page)
                            .await?,
                        "new frozen history contains an inadmissible context source"
                    );
                }
            }
            for reference in &references {
                reference.validate()?;
                digest_entry(&mut digest, reference)?;
            }
            Ok::<_, anyhow::Error>((references, digest))
        })
        .await?;
        // Identity and ordered imports depend only on the built references and
        // prepared grants, not on payload projection. Select before verifying so
        // a hit authenticates the stored manifest and restores its payloads once.
        let mut accepted = Vec::new();
        for (ordinal, reference) in references.iter().enumerate() {
            for source in &reference.sources {
                if let Some(prepared) = imports.get(&ScopedHistorySource {
                    thread: reference.source_thread.clone(),
                    source: source.clone(),
                }) {
                    accepted.extend(
                        prepared
                            .iter()
                            .cloned()
                            .map(|prepared| (ordinal as u64, prepared)),
                    );
                }
            }
        }
        let import_digest = pioneer_crud::compaction::frozen_import_identity(&accepted)?;
        let identity_sha256 = hex::encode(digest.finalize());
        let descriptor = FrozenHistoryRef {
            format: 1,
            manifest_id: format!("fh_{}", uuid::Uuid::new_v4().simple()),
            messages: references.len() as u64,
            identity_sha256,
        };
        let existing = scope_current_stage(Stage::HistoryFreezePersist, async {
            store
                .compaction_equivalent_frozen_history(
                    workspace,
                    owner_thread,
                    &descriptor,
                    accepted.len() as u64,
                    &import_digest,
                )
                .await
        })
        .await?;
        let (descriptor, references, frozen_hold, verified_messages, accepted_scopes) =
            scope_current_stage(Stage::HistoryFreezeVerify, async {
                let (descriptor, references, frozen_hold) = if let Some(existing) = existing {
                    // Keep this outer hold through verification and the handoff.
                    // Lookup/acquire races fail closed, without recapture or retry.
                    let frozen_hold = store
                        .compaction_acquire_frozen_history(workspace, &existing)
                        .await?;
                    let (_, references) = frozen_manifest_references(
                        store,
                        workspace,
                        Some(owner_thread),
                        &existing,
                        Some(allowed_threads),
                    )
                    .await?;
                    let _ = read_accepted_imports(
                        &frozen_hold,
                        store,
                        workspace,
                        owner_thread,
                        &existing,
                        &references,
                        None,
                        &mut checkpoint_graphs,
                    )
                    .await?;
                    (existing, references, Some(frozen_hold))
                } else {
                    (descriptor, references, None)
                };
                let mut verified_messages = Vec::with_capacity(references.len());
                let mut restore_state = FrozenExecutionRestoreState::from_references(
                    store,
                    workspace,
                    allowed_threads,
                    &references,
                    &mut checkpoint_graphs,
                )
                .await?;
                for page in references.chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize) {
                    record_work(Work::Pages, 1);
                    // Execution restoration verifies the original frozen wire digest
                    // before selecting the current model projection.
                    let restored = restore_execution_entries_page(
                        store,
                        workspace,
                        allowed_threads,
                        page,
                        &mut checkpoint_graphs,
                        &mut restore_state,
                    )
                    .await?;
                    ensure!(
                        restored.len() == page.len() && restored.iter().all(Option::is_some),
                        "new frozen history contains a missing or non-model event"
                    );
                    verified_messages.extend(restored.into_iter().flatten());
                }
                let accepted_scopes = prepared_manifest_scopes(
                    store,
                    workspace,
                    owner_thread,
                    &references,
                    &mut checkpoint_graphs,
                )
                .await?;
                Ok::<_, anyhow::Error>((
                    descriptor,
                    references,
                    frozen_hold,
                    verified_messages,
                    accepted_scopes,
                ))
            })
            .await?;
        scope_current_stage(Stage::HistoryFreezePersist, async {
            let frozen_hold = match frozen_hold {
                Some(held) => Some(held),
                None => {
                    store
                        .compaction_publish_frozen_suffix(
                            workspace,
                            owner_thread,
                            &descriptor,
                            &references,
                            &accepted,
                            &import_digest,
                        )
                        .await?
                }
            };
            if let Some(frozen_hold) = frozen_hold {
                return Ok(PreparedHistory {
                    linked_context: None,
                    publication: Default::default(),
                    frozen_hold: Some(frozen_hold),
                    descriptor,
                    messages: verified_messages,
                    accepted_scopes,
                    source_epochs: BTreeMap::new(),
                    expected_checkpoint: None,
                    checkpoint: None,
                    checkpoint_graphs,
                });
            }
            store
                .compaction_begin_frozen_history_with_imports(
                    workspace,
                    owner_thread,
                    &descriptor,
                    accepted.len() as u64,
                    &import_digest,
                )
                .await?;
            let message_prefix = store
                .compaction_share_message_prefix(
                    workspace,
                    owner_thread,
                    &descriptor.manifest_id,
                    &references,
                )
                .await?;
            let mut start = usize::try_from(message_prefix)?;
            while start < references.len() {
                let mut end = start;
                let mut bytes = 0;
                while end < references.len()
                    && end - start < pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize
                {
                    let size = serde_json::to_vec(&references[end])?.len();
                    ensure!(
                        size <= pioneer_crud::compaction::SOURCE_PAGE_BYTES,
                        "single frozen message reference exceeds storage quantum"
                    );
                    if bytes + size > pioneer_crud::compaction::SOURCE_PAGE_BYTES {
                        break;
                    }
                    bytes += size;
                    end += 1;
                }
                store
                    .compaction_append_frozen_history(
                        workspace,
                        owner_thread,
                        &descriptor.manifest_id,
                        start as u64,
                        &references[start..end],
                    )
                    .await?;
                record_work(Work::Pages, 1);
                start = end;
            }
            // Proofs bind their target references. Compare them once every target
            // can be read, including targets beyond the shared message prefix.
            let import_prefix = store
                .compaction_share_import_prefix(
                    workspace,
                    owner_thread,
                    &descriptor.manifest_id,
                    &accepted,
                )
                .await?;
            let mut start = usize::try_from(import_prefix)?;
            while start < accepted.len() {
                let mut end = start;
                let mut bytes = 0;
                while end < accepted.len()
                    && end - start < pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize
                {
                    let (ordinal, prepared) = &accepted[end];
                    let size = prepared.estimated_write_bytes(&references[*ordinal as usize])?;
                    ensure!(
                        size <= pioneer_crud::compaction::FROZEN_IMPORT_PAGE_BYTES,
                        "single import proof exceeds its metadata quantum"
                    );
                    if bytes + size > pioneer_crud::compaction::FROZEN_IMPORT_PAGE_BYTES {
                        break;
                    }
                    bytes += size;
                    end += 1;
                }
                store
                    .compaction_append_frozen_imports(
                        workspace,
                        owner_thread,
                        &descriptor.manifest_id,
                        start as u64,
                        &accepted[start..end],
                    )
                    .await?;
                record_work(Work::Pages, 1);
                start = end;
            }
            let frozen_hold = store
                .compaction_finish_frozen_history_held(workspace, owner_thread, &descriptor)
                .await?;
            Ok(PreparedHistory {
                linked_context: None,
                publication: Default::default(),
                frozen_hold: Some(frozen_hold),
                descriptor,
                messages: verified_messages,
                accepted_scopes,
                source_epochs: BTreeMap::new(),
                expected_checkpoint: None,
                checkpoint: None,
                checkpoint_graphs,
            })
        })
        .await
    })
    .await
}

async fn prepared_manifest_scopes(
    _store: &CrudStore,
    _workspace: &str,
    owner_thread: &str,
    references: &[FrozenMessageRef],
    _checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<BTreeSet<String>> {
    let mut scopes = BTreeSet::from([owner_thread.to_owned()]);
    for reference in references {
        scopes.insert(reference.source_thread.clone());
        scopes.extend(reference.context_thread.iter().cloned());
    }
    Ok(scopes)
}

pub(crate) async fn restore(
    store: &CrudStore,
    workspace: &str,
    allowed_threads: &BTreeSet<String>,
    descriptor: &FrozenHistoryRef,
) -> Result<Vec<ChatMessage>> {
    let _frozen_hold = store
        .compaction_acquire_frozen_history(workspace, descriptor)
        .await?;
    let mut checkpoint_graphs = super::coverage::CheckpointGraphResolver::default();
    restore_with_resolver(
        store,
        workspace,
        allowed_threads,
        descriptor,
        &mut checkpoint_graphs,
    )
    .await
}

/// Read and verify only an immutable frozen manifest. Payload restoration is a
/// separate step so execution preparation can replace covered entries before
/// touching their canonical bodies.
async fn frozen_manifest_references(
    store: &CrudStore,
    workspace: &str,
    expected_owner: Option<&str>,
    descriptor: &FrozenHistoryRef,
    allowed_threads: Option<&BTreeSet<String>>,
) -> Result<(String, Vec<FrozenMessageRef>)> {
    let _frozen_hold = store
        .compaction_acquire_frozen_history(workspace, descriptor)
        .await?;
    let owner = store
        .compaction_frozen_history_owner(workspace, descriptor)
        .await?
        .ok_or_else(|| anyhow::anyhow!("frozen history manifest is unavailable or incomplete"))?;
    ensure!(
        expected_owner.is_none_or(|expected| owner == expected),
        "frozen history manifest owner changed"
    );
    if let Some(allowed) = allowed_threads {
        ensure!(
            allowed.contains(&owner),
            "frozen history owner is outside the accepted context"
        );
    }
    let mut references = Vec::new();
    let mut digest = Sha256::new();
    while (references.len() as u64) < descriptor.messages {
        let page = store
            .compaction_frozen_history_page(
                workspace,
                &owner,
                &descriptor.manifest_id,
                references.len() as u64,
            )
            .await?;
        record_work(Work::Pages, 1);
        ensure!(
            !page.is_empty(),
            "frozen history lost an immutable reference page"
        );
        for reference in &page {
            reference.validate()?;
            if let Some(allowed) = allowed_threads {
                ensure!(
                    allowed.contains(&reference.source_thread)
                        && reference
                            .context_thread
                            .as_ref()
                            .is_none_or(|owner| allowed.contains(owner)),
                    "frozen history source is outside the accepted context"
                );
            }
            digest_entry(&mut digest, reference)?;
        }
        references.extend(page);
        ensure!(
            references.len() as u64 <= descriptor.messages,
            "frozen history manifest count mismatch"
        );
    }
    ensure!(
        references.len() as u64 == descriptor.messages
            && hex::encode(digest.finalize()) == descriptor.identity_sha256,
        "frozen history manifest digest mismatch"
    );
    Ok((owner, references))
}

/// Validate that a provider continuity receipt still names the exact directly
/// consumed canonical sources, without materializing their payloads. A
/// checkpoint is checked as the independently published source in the frozen
/// manifest; covered raw leaves are intentionally not revalidated here.
#[cfg(test)]
pub(crate) async fn validate_frozen_history_current(
    store: &CrudStore,
    workspace: &str,
    owner: &str,
    history_json: &str,
) -> Result<bool> {
    if history_json.trim_start().starts_with('[') {
        anyhow::bail!("legacy inline history cannot prove provider continuity");
    }
    let descriptor: FrozenHistoryRef = serde_json::from_str(history_json)?;
    let _frozen_hold = store
        .compaction_acquire_frozen_history(workspace, &descriptor)
        .await?;
    // The immutable accepted manifest is both the authority grant and the
    // source-version proof. Verify it once, then reuse its references for the
    // exact-current check below; do not re-read the manifest merely to derive
    // the same accepted scopes.
    let (_, references) =
        frozen_manifest_references(store, workspace, Some(owner), &descriptor, None).await?;
    let mut direct_sources = BTreeMap::<String, BTreeSet<pioneer_compaction::SourceRef>>::new();
    for reference in references {
        let mut sources = reference.sources;
        if let Some(replay_source) = reference.replay_source {
            sources.push(replay_source);
        }
        direct_sources
            .entry(reference.source_thread)
            .or_default()
            .extend(sources);
    }
    validate_direct_source_groups_current(store, workspace, direct_sources).await
}

/// Validate the immutable snapshot boundary and its accepted import grants
/// without treating every raw source named by that boundary as provider-visible.
/// Exact-current validation belongs to the execution projection's direct
/// sources, because a published summary may have replaced covered raw entries.
pub(crate) async fn validate_frozen_history_authority(
    store: &CrudStore,
    workspace: &str,
    owner: &str,
    history_json: &str,
) -> Result<bool> {
    if history_json.trim_start().starts_with('[') {
        anyhow::bail!("legacy inline history cannot prove provider continuity");
    }
    let descriptor: FrozenHistoryRef = serde_json::from_str(history_json)?;
    let frozen_hold = store
        .compaction_acquire_frozen_history(workspace, &descriptor)
        .await?;
    let (_, references) =
        frozen_manifest_references(store, workspace, Some(owner), &descriptor, None).await?;
    let mut checkpoint_graphs = super::coverage::CheckpointGraphResolver::default();
    let _ = read_accepted_imports(
        &frozen_hold,
        store,
        workspace,
        owner,
        &descriptor,
        &references,
        None,
        &mut checkpoint_graphs,
    )
    .await?;
    Ok(true)
}

pub(crate) async fn validate_direct_history_sources_current(
    store: &CrudStore,
    workspace: &str,
    sources: &[(String, pioneer_compaction::SourceRef)],
) -> Result<bool> {
    let mut direct_sources = BTreeMap::<String, BTreeSet<pioneer_compaction::SourceRef>>::new();
    for (source_thread, source) in sources {
        direct_sources
            .entry(source_thread.clone())
            .or_default()
            .insert(source.clone());
    }
    validate_direct_source_groups_current(store, workspace, direct_sources).await
}

/// Conservative turn identities represented by an already sent projection.
/// A checkpoint is atomic for current-source validation, but its historical
/// coverage still prevents claiming that a covered Message was never sent.
/// Read metadata for these exact roots only, without restoring any payload.
pub(crate) async fn provider_history_source_turns(
    store: &CrudStore,
    workspace: &str,
    sources: &[(String, pioneer_compaction::SourceRef)],
) -> Result<Option<BTreeSet<(String, String)>>> {
    let mut turns = BTreeSet::new();
    let mut checkpoints = super::coverage::CheckpointGraphResolver::default();
    for (thread, source) in sources {
        if source.scope.starts_with("checkpoint:") {
            let Some(graph) = checkpoints.resolve(store, workspace, None, source).await? else {
                return Ok(None);
            };
            for covered in graph
                .leaves
                .iter()
                .chain(graph.replay_aliases.keys())
                .chain(graph.replay_aliases.values())
                .chain(graph.ambiguous_input_aliases.iter())
            {
                let Some(turn) =
                    accepted_source_turn(std::iter::once(covered.source.scope.as_str()))
                else {
                    return Ok(None);
                };
                turns.insert((covered.thread.clone(), turn));
            }
        } else {
            let Some(turn) = accepted_source_turn(std::iter::once(source.scope.as_str())) else {
                return Ok(None);
            };
            turns.insert((thread.clone(), turn));
        }
    }
    Ok(Some(turns))
}

async fn validate_direct_source_groups_current(
    store: &CrudStore,
    workspace: &str,
    direct_sources: BTreeMap<String, BTreeSet<pioneer_compaction::SourceRef>>,
) -> Result<bool> {
    for (source_thread, sources) in direct_source_batches(direct_sources)? {
        if !source_batch_is_current(store, workspace, &source_thread, &sources).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Both the ordinary continuity guard and accepted-history refresh use these
/// same row/byte quanta. The latter refines only failed quanta to identify the
/// exact accepted turns that must be projected at current revisions.
fn direct_source_batches(
    direct_sources: BTreeMap<String, BTreeSet<pioneer_compaction::SourceRef>>,
) -> Result<Vec<(String, Vec<pioneer_compaction::SourceRef>)>> {
    let mut batches = Vec::new();
    for (source_thread, sources) in direct_sources {
        let sources = sources.into_iter().collect::<Vec<_>>();
        let mut start = 0;
        while start < sources.len() {
            let mut end = start;
            let mut bytes = 2_usize;
            while end < sources.len()
                && end - start < pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize
            {
                let encoded = serde_json::to_vec(&sources[end])?;
                let separator = usize::from(end > start);
                if end > start
                    && bytes
                        .saturating_add(separator)
                        .saturating_add(encoded.len())
                        > pioneer_crud::compaction::SOURCE_PAGE_BYTES
                {
                    break;
                }
                ensure!(
                    encoded.len().saturating_add(2) <= pioneer_crud::compaction::SOURCE_PAGE_BYTES,
                    "provider continuity source reference exceeds validation bound"
                );
                bytes = bytes
                    .saturating_add(separator)
                    .saturating_add(encoded.len());
                end += 1;
            }
            batches.push((source_thread.clone(), sources[start..end].to_vec()));
            start = end;
        }
    }
    Ok(batches)
}

async fn source_batch_is_current(
    store: &CrudStore,
    workspace: &str,
    source_thread: &str,
    sources: &[pioneer_compaction::SourceRef],
) -> Result<bool> {
    let current = store
        .compaction_sources_current(workspace, source_thread, sources)
        .await?;
    #[cfg(test)]
    if let Some(calls) = CONTINUITY_SOURCE_LOOKUPS
        .lock()
        .unwrap()
        .get(&(
            store.database_connection().runtime_identity(),
            workspace.to_owned(),
        ))
        .and_then(std::sync::Weak::upgrade)
    {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    Ok(current)
}

pub(super) async fn stale_direct_sources(
    store: &CrudStore,
    workspace: &str,
    direct_sources: BTreeMap<String, BTreeSet<pioneer_compaction::SourceRef>>,
) -> Result<BTreeSet<(String, pioneer_compaction::SourceRef)>> {
    let mut stale = BTreeSet::new();
    for (thread, batch) in direct_source_batches(direct_sources)? {
        let mut pending = vec![batch];
        while let Some(sources) = pending.pop() {
            if source_batch_is_current(store, workspace, &thread, &sources).await? {
                continue;
            }
            if sources.len() == 1 {
                stale.insert((thread.clone(), sources.into_iter().next().unwrap()));
                continue;
            }
            let middle = sources.len() / 2;
            pending.push(sources[middle..].to_vec());
            pending.push(sources[..middle].to_vec());
        }
    }
    Ok(stale)
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct HistoricalFrozenIdentity {
    thread: String,
    scope: String,
    id: String,
}

/// Version-free only for selecting whole messages after exact historical
/// membership has admitted a checkpoint. It is never the snapshot-boundary
/// comparison used to decide whether a later checkpoint is compatible.
fn historical_frozen_identity(
    source: &pioneer_agent::compaction::composition::ScopedHistorySource,
) -> HistoricalFrozenIdentity {
    HistoricalFrozenIdentity {
        thread: source.thread.clone(),
        scope: source.source.scope.clone(),
        id: source.source.id.clone(),
    }
}

async fn frozen_reference_leaves(
    store: &CrudStore,
    workspace: &str,
    allowed: &BTreeSet<String>,
    reference: &FrozenMessageRef,
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<BTreeSet<ScopedHistorySource>> {
    let mut leaves = BTreeSet::new();
    for source in &reference.sources {
        if source.scope.starts_with("checkpoint:") {
            let graph = checkpoint_graphs
                .resolve(store, workspace, Some(allowed), source)
                .await?
                .ok_or_else(|| anyhow::anyhow!("checkpoint root is unavailable"))?;
            leaves.extend(graph.leaves.iter().cloned());
        } else {
            leaves.insert(ScopedHistorySource {
                thread: reference.source_thread.clone(),
                source: source.clone(),
            });
        }
    }
    Ok(leaves)
}

#[derive(Default)]
struct RestoredFrozenSelection {
    messages: Vec<ChatMessage>,
    original_ordinals: Vec<u64>,
    boundary_messages: Vec<ChatMessage>,
    boundary_original_ordinals: Vec<u64>,
    model_ordinals: Vec<usize>,
}

struct FrozenCoverageSelection<'a> {
    sources: &'a BTreeSet<ScopedHistorySource>,
    event_input_evidence: &'a BTreeMap<ScopedHistorySource, String>,
}

fn check_output_scopes(
    allowed: &BTreeSet<String>,
    owner: &str,
    descriptor: &FrozenHistoryRef,
    saved: &[FrozenMessageRef],
) -> Result<()> {
    ensure!(
        allowed.contains(owner)
            && saved.len() as u64 == descriptor.messages
            && saved.iter().all(|r| allowed.contains(&r.source_thread)
                && r.context_thread
                    .as_ref()
                    .is_none_or(|thread| allowed.contains(thread))),
        "prepared output manifest no longer matches its owner and scope"
    );
    Ok(())
}

/// Verify an immutable manifest and its import proofs at original ordinals,
/// then restore only messages not wholly represented by an already accepted
/// checkpoint. This is an execution-preparation projection; literal restore
/// keeps its exact count/order behavior.
async fn restore_frozen_excluding_coverage(
    store: &CrudStore,
    workspace: &str,
    owner: &str,
    allowed: &BTreeSet<String>,
    descriptor: &FrozenHistoryRef,
    verified_references: Option<&VerifiedOutputReferences>,
    coverage: FrozenCoverageSelection<'_>,
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<RestoredFrozenSelection> {
    // A held output includes a verified empty import stream. Other layouts
    // require a fresh hold and the full accepted-import validation.
    let frozen_hold;
    let references = if let Some(VerifiedOutputReferences::Held(held)) = verified_references {
        let saved = held.references(workspace, owner, descriptor)?;
        check_output_scopes(allowed, owner, descriptor, saved)?;
        saved.to_vec()
    } else {
        frozen_hold = store
            .compaction_acquire_frozen_history(workspace, descriptor)
            .await?;
        let references = if let Some(VerifiedOutputReferences::Paged(saved)) = verified_references {
            ensure!(
                store
                    .compaction_frozen_history_owner(workspace, descriptor)
                    .await?
                    .as_deref()
                    == Some(owner),
                "prepared output manifest no longer matches its owner and scope"
            );
            check_output_scopes(allowed, owner, descriptor, saved)?;
            saved.clone()
        } else {
            frozen_manifest_references(store, workspace, Some(owner), descriptor, Some(allowed))
                .await?
                .1
        };
        read_accepted_imports(
            &frozen_hold,
            store,
            workspace,
            owner,
            descriptor,
            &references,
            None,
            checkpoint_graphs,
        )
        .await?;
        references
    };
    let mut selected = BTreeSet::new();
    if !coverage.sources.is_empty() {
        for (ordinal, reference) in references.iter().enumerate() {
            let leaves =
                frozen_reference_leaves(store, workspace, allowed, reference, checkpoint_graphs)
                    .await?;
            if !leaves.is_empty() && leaves.is_subset(coverage.sources) {
                selected.insert(ordinal);
            }
        }
        // Import proofs and the complete immutable manifest have already
        // been verified. No message from a wholly covered unit is rendered.
        if selected.len() == references.len() {
            return Ok(RestoredFrozenSelection::default());
        }
        let mut units = BTreeMap::<(String, String), Vec<usize>>::new();
        for (ordinal, reference) in references.iter().enumerate() {
            units
                .entry((reference.source_thread.clone(), reference.unit_id.clone()))
                .or_default()
                .push(ordinal);
        }
        for unit in units.values() {
            if unit.iter().any(|ordinal| selected.contains(ordinal))
                && !unit.iter().all(|ordinal| selected.contains(ordinal))
            {
                for ordinal in unit {
                    selected.remove(ordinal);
                }
            }
        }
    }
    let mut restore_state = FrozenExecutionRestoreState::from_references(
        store,
        workspace,
        allowed,
        &references,
        checkpoint_graphs,
    )
    .await?;
    restore_state.extend_input_coverage(coverage.sources.iter());
    restore_state.extend_event_input_evidence(coverage.event_input_evidence);
    let retained = references
        .into_iter()
        .enumerate()
        .filter_map(|(ordinal, reference)| {
            (!selected.contains(&ordinal)).then_some((ordinal as u64, reference))
        })
        .collect::<Vec<_>>();
    let mut messages = Vec::with_capacity(retained.len());
    let mut original_ordinals = Vec::with_capacity(retained.len());
    let mut boundary_messages = Vec::with_capacity(retained.len());
    let mut boundary_original_ordinals = Vec::with_capacity(retained.len());
    let mut model_ordinals = Vec::with_capacity(retained.len());
    for page in retained.chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize) {
        let references = page
            .iter()
            .map(|(_, reference)| reference.clone())
            .collect::<Vec<_>>();
        let restored = restore_execution_entries_page(
            store,
            workspace,
            allowed,
            &references,
            checkpoint_graphs,
            &mut restore_state,
        )
        .await?;
        // Both projections attach the same reference provenance. A page whose
        // execution wires match every frozen digest is already the literal page.
        let mut literal = Vec::with_capacity(references.len());
        for (reference, message) in references.iter().zip(&restored) {
            let Some(message) = message else { break };
            if wire_digest(message)? != reference.wire_sha256 {
                break;
            }
            literal.push(message.clone());
        }
        if literal.len() != references.len() {
            literal =
                restore_entries_page(store, workspace, allowed, &references, checkpoint_graphs)
                    .await?;
        }
        ensure!(
            literal.len() == page.len() && restored.len() == page.len(),
            "frozen history count mismatch after checkpoint projection"
        );
        for (((ordinal, _), message), authenticated) in page.iter().zip(restored).zip(literal) {
            let boundary_ordinal = boundary_messages.len();
            boundary_original_ordinals.push(*ordinal);
            boundary_messages.push(authenticated);
            if let Some(message) = message {
                model_ordinals.push(boundary_ordinal);
                original_ordinals.push(*ordinal);
                messages.push(message);
            }
        }
    }
    Ok(RestoredFrozenSelection {
        original_ordinals,
        messages,
        boundary_messages,
        boundary_original_ordinals,
        model_ordinals,
    })
}

/// Restore an accepted execution basis with compatible published summaries
/// applied before raw payload access. The immutable manifest and import grants
/// are verified at their original ordinals; the stored snapshot is not
/// rewritten and literal `restore` retains its original contract.
struct RestoredExecutionBasis {
    messages: Vec<ChatMessage>,
    // Source accounting is inspected by restoration regression tests only.
    #[cfg(test)]
    direct_sources: Vec<ScopedHistorySource>,
}

fn runtime_source(source: &SourceRef) -> MessageSourceRef {
    MessageSourceRef {
        scope: source.scope.clone(),
        id: source.id.clone(),
        version: source.version.clone(),
    }
}

fn runtime_alias(alias: &FrozenSourceAlias) -> MessageSourceAlias {
    MessageSourceAlias {
        represented_thread_id: alias.represented_thread.clone(),
        represented_source: runtime_source(&alias.represented_source),
        thread_id: alias.source_thread.clone(),
        source: runtime_source(&alias.source),
    }
}

fn runtime_conflict(alias: &FrozenInputAliasConflict) -> MessageSourceIdentity {
    MessageSourceIdentity {
        thread_id: alias.source_thread.clone(),
        source: runtime_source(&alias.source),
    }
}

/// Metadata planning intentionally omits evidence and payload. Hydration adds
/// the full immutable evidence only after the selected window is established.
fn reference_metadata_provenance(
    workspace: &str,
    reference: &FrozenMessageRef,
) -> MessageProvenance {
    MessageProvenance {
        logical_turn_id: reference.logical_turn_id.clone(),
        workspace_id: workspace.into(),
        thread_id: reference.source_thread.clone(),
        context_thread: reference.context_thread.clone(),
        unit_id: reference.unit_id.clone(),
        sources: reference.sources.iter().map(runtime_source).collect(),
        source_aliases: Vec::new(),
        ambiguous_input_aliases: Vec::new(),
        complete: reference.complete,
        protected_input: reference.protected_input,
        inherited: reference.inherited,
    }
}

fn append_reference_input_evidence(
    reference: &FrozenMessageRef,
    aliases: &mut Vec<MessageSourceAlias>,
    ambiguous: &mut Vec<MessageSourceIdentity>,
) {
    aliases.extend(reference.source_aliases.iter().map(runtime_alias));
    ambiguous.extend(
        reference
            .ambiguous_input_aliases
            .iter()
            .map(runtime_conflict),
    );
}

fn accepted_source_turn<'a>(scopes: impl Iterator<Item = &'a str>) -> Option<String> {
    let mut turns = scopes.filter_map(|scope| {
        ["input:", "event:", "context:", "item:"]
            .iter()
            .find_map(|prefix| scope.strip_prefix(prefix))
    });
    let turn = turns.next()?;
    turns.all(|other| other == turn).then(|| turn.to_owned())
}

fn accepted_reference_source_turn(reference: &FrozenMessageRef) -> Option<String> {
    accepted_source_turn(reference.sources.iter().map(|source| source.scope.as_str()))
}

pub(crate) fn accepted_provenance_source_turn(origin: &MessageProvenance) -> Option<String> {
    accepted_source_turn(origin.sources.iter().map(|source| source.scope.as_str()))
}

async fn restore_accepted_execution_basis_prepared(
    store: &CrudStore,
    workspace: &str,
    parent: &str,
    execution_thread: &str,
    allowed: &BTreeSet<String>,
    descriptor: &FrozenHistoryRef,
    externally_covered: &BTreeSet<ScopedHistorySource>,
    external_graph: Option<&super::coverage::ResolvedCheckpointGraph>,
    external_head: Option<&str>,
    selection_policy: Option<&pioneer_protocol::TaskAgentContextPolicy>,
    following_messages: &[ChatMessage],
    outputs: Option<&super::delivered::AuthorizedOutputSet>,
    covered_history: &BTreeSet<ScopedHistorySource>,
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<RestoredExecutionBasis> {
    let frozen_hold = store
        .compaction_acquire_frozen_history(workspace, descriptor)
        .await?;
    struct ExecutionProjection {
        anchor: usize,
        source_thread: String,
        owner: String,
        checkpoint: String,
        checkpoint_source: SourceRef,
        checkpoints: BTreeSet<SourceRef>,
        selected: BTreeSet<usize>,
        coverage: BTreeSet<ScopedHistorySource>,
        event_input_evidence: BTreeMap<ScopedHistorySource, String>,
        inherited: bool,
    }

    let (_, references) =
        frozen_manifest_references(store, workspace, Some(parent), descriptor, Some(allowed))
            .await?;
    let accepted = read_accepted_imports(
        &frozen_hold,
        store,
        workspace,
        parent,
        descriptor,
        &references,
        Some(execution_thread),
        checkpoint_graphs,
    )
    .await?;
    let effective = |ordinal: usize, reference: &FrozenMessageRef| {
        if accepted.contains_key(&ordinal) {
            (false, execution_thread.to_owned())
        } else {
            let context_owner = reference
                .context_thread
                .as_deref()
                .unwrap_or(&reference.source_thread);
            // Parent-owned raw rows become H in this execution before head
            // discovery/selection, just as in the final prepared capture.
            (
                reference.inherited || context_owner != execution_thread,
                context_owner.to_owned(),
            )
        }
    };
    let mut source_threads = references
        .iter()
        .enumerate()
        .filter_map(|(ordinal, reference)| {
            let (inherited, context_owner) = effective(ordinal, reference);
            (reference.source_thread != execution_thread
                && (inherited || context_owner == execution_thread))
                .then(|| reference.source_thread.clone())
        })
        .collect::<BTreeSet<_>>();
    // A restart may happen after this execution published a working-context
    // checkpoint over its accepted basis. It is safe to consider that head:
    // the exact historical-membership test below rejects any later work that
    // was not represented by the immutable manifest.
    source_threads.insert(execution_thread.to_owned());
    // A newly discovered summary must not consume the only selected raw input
    // when the consumer explicitly excludes summaries. Existing literal refs
    // are still restored and selected according to the same policy below.
    if selection_policy
        .is_some_and(|policy| !policy.include_parent_summary || policy_omits_history(Some(policy)))
    {
        source_threads.clear();
    }
    let mut boundary_claims = pioneer_agent::compaction::composition::ExactInputClaims::default();
    for reference in &references {
        if !reference.source_aliases.is_empty() {
            let leaves =
                frozen_reference_leaves(store, workspace, allowed, reference, checkpoint_graphs)
                    .await?;
            for alias in &reference.source_aliases {
                let represented = ScopedHistorySource {
                    thread: alias.represented_thread.clone(),
                    source: alias.represented_source.clone(),
                };
                if leaves.contains(&represented) {
                    boundary_claims.add_alias(&runtime_alias(alias));
                } else {
                    boundary_claims
                        .ambiguous
                        .insert((alias.source_thread.clone(), runtime_source(&alias.source)));
                }
            }
        }
        boundary_claims.ambiguous.extend(
            reference
                .ambiguous_input_aliases
                .iter()
                .map(runtime_conflict)
                .map(|marker| (marker.thread_id, marker.source)),
        );
        for source in &reference.sources {
            if source.scope.starts_with("checkpoint:") {
                let graph = checkpoint_graphs
                    .resolve(store, workspace, Some(allowed), source)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("accepted checkpoint graph disappeared"))?;
                super::checkpoint::add_graph_input_claims(&mut boundary_claims, &graph);
            }
        }
    }
    // Compare each candidate against the same exact input claims. A later
    // owner's checkpoint may supply a competing alias even when its frozen
    // reference did not carry that alias at capture time.
    let mut candidate_heads = BTreeMap::new();
    for source_thread in &source_threads {
        ensure!(
            allowed.contains(source_thread),
            "checkpoint source scope is not accepted"
        );
        let owner = super::native::native_owner(workspace, source_thread);
        let head = store.compaction_head(&owner).await?;
        if let Some(head) = &head
            && let Some(root) = store
                .compaction_checkpoint_source(workspace, source_thread, head)
                .await?
        {
            let graph = checkpoint_graphs
                .resolve(store, workspace, Some(allowed), &root)
                .await?
                .ok_or_else(|| anyhow::anyhow!("checkpoint input evidence is unavailable"))?;
            super::checkpoint::add_graph_input_claims(&mut boundary_claims, &graph);
        }
        candidate_heads.insert(source_thread.clone(), head);
    }
    boundary_claims.mark_competing_owners();
    let mut omitted = BTreeSet::new();
    if !externally_covered.is_empty() {
        let mut externally_selected = BTreeSet::new();
        for (ordinal, reference) in references.iter().enumerate() {
            let leaves =
                frozen_reference_leaves(store, workspace, allowed, reference, checkpoint_graphs)
                    .await?;
            if !leaves.is_empty() && leaves.is_subset(externally_covered) {
                externally_selected.insert(ordinal);
            }
        }
        let mut units = BTreeMap::<(String, String), Vec<usize>>::new();
        for (ordinal, reference) in references.iter().enumerate() {
            units
                .entry((reference.source_thread.clone(), reference.unit_id.clone()))
                .or_default()
                .push(ordinal);
        }
        for unit in units.values() {
            if unit
                .iter()
                .any(|ordinal| externally_selected.contains(ordinal))
                && unit
                    .iter()
                    .all(|ordinal| externally_selected.contains(ordinal))
            {
                omitted.extend(unit.iter().copied());
            }
        }
    }
    let mut projections = Vec::<ExecutionProjection>::new();
    for source_thread in source_threads {
        ensure!(
            allowed.contains(&source_thread),
            "checkpoint source scope is not accepted"
        );
        let owner = super::native::native_owner(workspace, &source_thread);
        let mut candidate = candidate_heads.remove(&source_thread).flatten();
        let head = candidate.clone();
        let mut seen = BTreeSet::new();
        while let Some(id) = candidate {
            ensure!(seen.insert(id.clone()), "cyclic checkpoint ancestry");
            ensure!(
                seen.len() <= 65_536,
                "checkpoint ancestry exceeds supported quantum"
            );
            let edges = checkpoint_graphs
                .ancestry_edges(store, workspace, &id)
                .await?;
            ensure!(
                edges.owner == owner && edges.thread_id == source_thread,
                "checkpoint belongs to another context"
            );
            let next = edges.previous.clone();
            let Some(root) = store
                .compaction_checkpoint_source(workspace, &source_thread, &id)
                .await?
            else {
                candidate = next;
                continue;
            };
            let graph = match checkpoint_graphs
                .resolve(store, workspace, Some(allowed), &root)
                .await
            {
                Err(error)
                    if head.as_deref() != Some(id.as_str())
                        && error
                            .downcast_ref::<super::coverage::EmptyCheckpointCoverage>()
                            .is_some() =>
                {
                    candidate = next;
                    continue;
                }
                result => result?,
            }
            .ok_or_else(|| anyhow::anyhow!("checkpoint root is unavailable"))?;
            let mut candidate_claims = boundary_claims.clone();
            super::checkpoint::add_graph_input_claims(&mut candidate_claims, &graph);
            candidate_claims.mark_competing_owners();
            let metadata = checkpoint_graphs
                .projection_metadata(store, workspace, &graph)
                .await?;
            let required = graph.leaves.clone();
            let covered = graph
                .leaves
                .iter()
                .map(historical_frozen_identity)
                .collect::<BTreeSet<_>>();
            let exact_replay_aliases = graph
                .replay_aliases
                .keys()
                .filter(|replay| !graph.input_replay_aliases.contains(*replay))
                .cloned()
                .collect::<BTreeSet<_>>();
            let emergency = metadata
                .emergency_inputs
                .iter()
                .map(historical_frozen_identity)
                .collect::<BTreeSet<_>>();
            let mut represented = BTreeSet::new();
            let mut input_alias_represented = BTreeSet::new();
            let mut leaves_by_ordinal = BTreeMap::new();
            let mut cross_domain_summaries = BTreeSet::new();
            let mut input_replacements = BTreeMap::new();
            for (ordinal, reference) in references.iter().enumerate() {
                if omitted.contains(&ordinal) {
                    continue;
                }
                let (inherited, context_owner) = effective(ordinal, reference);
                let replaceable = match metadata.coverage_domain {
                    pioneer_compaction::CoverageDomain::OwnContribution => {
                        !inherited && context_owner == execution_thread
                    }
                    pioneer_compaction::CoverageDomain::WorkingContext => {
                        allowed.contains(&reference.source_thread)
                            && (inherited || context_owner == execution_thread)
                    }
                };
                if !replaceable {
                    continue;
                }
                let same_domain = if reference
                    .sources
                    .iter()
                    .any(|source| source.scope.starts_with("checkpoint:"))
                {
                    let [source] = reference.sources.as_slice() else {
                        continue;
                    };
                    let referenced = checkpoint_graphs
                        .resolve(store, workspace, Some(allowed), source)
                        .await?
                        .ok_or_else(|| anyhow::anyhow!("accepted checkpoint graph disappeared"))?;
                    let same_domain = checkpoint_graphs
                        .projection_metadata(store, workspace, &referenced)
                        .await?
                        .coverage_domain
                        == metadata.coverage_domain;
                    // A saved checkpoint can cross domains only when this
                    // candidate contains that exact published source. A
                    // WorkingContext replacement remains inherited; the old
                    // OWN grant never authorizes a new OWN replacement here.
                    if !same_domain
                        && (!graph.checkpoints.contains(source)
                            || (accepted.contains_key(&ordinal)
                                && metadata.coverage_domain
                                    != pioneer_compaction::CoverageDomain::WorkingContext))
                    {
                        continue;
                    }
                    same_domain
                } else {
                    true
                };
                let leaves = frozen_reference_leaves(
                    store,
                    workspace,
                    allowed,
                    reference,
                    checkpoint_graphs,
                )
                .await?;
                // input:* references are typed user inputs. Use exactly the
                // materialized predicate over their immutable saved evidence.
                let mut origin = reference_metadata_provenance(workspace, reference);
                append_reference_input_evidence(
                    reference,
                    &mut origin.source_aliases,
                    &mut origin.ambiguous_input_aliases,
                );
                if let Some((_, replacement)) = super::checkpoint::input_representative_replacement(
                    workspace,
                    allowed,
                    &required,
                    &origin,
                    &candidate_claims,
                ) {
                    input_replacements.insert(ordinal, replacement);
                }
                if same_domain {
                    input_alias_represented.extend(leaves.iter().cloned());
                } else {
                    cross_domain_summaries.insert(ordinal);
                }
                represented.extend(leaves.iter().cloned());
                leaves_by_ordinal.insert(ordinal, leaves);
            }
            let mut represented_coverage = represented.clone();
            for replacement in input_replacements.values() {
                represented_coverage.insert(ScopedHistorySource {
                    thread: replacement.represented_thread_id.clone(),
                    source: source(&replacement.represented_source),
                });
            }
            for (replay, covered_source) in &graph.replay_aliases {
                if represented.contains(replay)
                    && (!graph.input_replay_aliases.contains(replay)
                        || input_alias_represented.contains(replay))
                {
                    represented_coverage.insert(covered_source.clone());
                }
            }
            let mut compatible_summaries = BTreeSet::new();
            for (ordinal, leaves) in &leaves_by_ordinal {
                let [source] = references[*ordinal].sources.as_slice() else {
                    continue;
                };
                if !source.scope.starts_with("checkpoint:") {
                    continue;
                }
                compatible_summaries.insert(*ordinal);
                if !cross_domain_summaries.contains(ordinal) {
                    let comparable =
                        pioneer_agent::compaction::composition::summary_comparison_leaves(
                            leaves,
                            &candidate_claims,
                        );
                    represented_coverage.extend(required.intersection(&comparable).cloned());
                }
            }
            if required.difference(&represented_coverage).next().is_some() {
                candidate = next;
                continue;
            }
            let mut selected = BTreeSet::new();
            for (ordinal, leaves) in &leaves_by_ordinal {
                if references[*ordinal]
                    .sources
                    .iter()
                    .any(|source| source.scope.starts_with("checkpoint:"))
                    && !compatible_summaries.contains(ordinal)
                {
                    continue;
                }
                let covered_leaf = |leaf: &ScopedHistorySource| {
                    covered.contains(&historical_frozen_identity(leaf))
                        || exact_replay_aliases.contains(leaf)
                        || input_replacements.contains_key(ordinal)
                };
                let covered_summary = compatible_summaries.contains(ordinal)
                    && (if cross_domain_summaries.contains(ordinal) {
                        leaves.is_subset(&required)
                    } else {
                        pioneer_agent::compaction::composition::summary_covers(
                            &required,
                            leaves,
                            &candidate_claims,
                        )
                    });
                if !covered_summary
                    && (!leaves.iter().any(|leaf| covered_leaf(leaf))
                        || !leaves.iter().all(|leaf| covered_leaf(leaf)))
                {
                    continue;
                }
                let reference = &references[*ordinal];
                ensure!(
                    reference.complete
                        && (!reference.protected_input
                            || leaves
                                .iter()
                                .map(historical_frozen_identity)
                                .all(|leaf| emergency.contains(&leaf))),
                    "checkpoint cannot replace pending or protected input"
                );
                selected.insert(*ordinal);
            }
            let mut units = BTreeMap::<(String, String), Vec<usize>>::new();
            for (ordinal, reference) in references.iter().enumerate() {
                if leaves_by_ordinal.contains_key(&ordinal) {
                    units
                        .entry((reference.source_thread.clone(), reference.unit_id.clone()))
                        .or_default()
                        .push(ordinal);
                }
            }
            let splits_unit = units.values().any(|unit| {
                unit.iter().any(|ordinal| selected.contains(ordinal))
                    && !unit.iter().all(|ordinal| selected.contains(ordinal))
            });
            if splits_unit {
                candidate = next;
                continue;
            }
            let Some(anchor) = selected.first().copied() else {
                candidate = next;
                continue;
            };
            let import_ordinals = if metadata.coverage_domain
                == pioneer_compaction::CoverageDomain::OwnContribution
            {
                selected
                    .iter()
                    .filter_map(|ordinal| accepted.get(ordinal))
                    .flat_map(|imports| imports.import_ordinals.iter().copied())
                    .collect::<Vec<_>>()
            } else {
                // Working-context projections remain inherited. Their access
                // comes from the accepted basis boundary, never from OWN
                // imports attached to an inherited target.
                Vec::new()
            };
            if metadata.coverage_domain == pioneer_compaction::CoverageDomain::OwnContribution
                && source_thread != execution_thread
                && (selected
                    .iter()
                    .any(|ordinal| !accepted.contains_key(ordinal))
                    || import_ordinals.is_empty())
            {
                candidate = next;
                continue;
            }
            projections.push(ExecutionProjection {
                anchor,
                source_thread: source_thread.clone(),
                owner,
                checkpoint: id,
                checkpoint_source: root,
                checkpoints: graph.checkpoints.clone(),
                selected,
                coverage: graph.leaves.clone(),
                event_input_evidence: graph.event_input_evidence.clone(),
                inherited: metadata.coverage_domain
                    == pioneer_compaction::CoverageDomain::WorkingContext,
            });
            break;
        }
    }

    // Admission above has checked scope, exact boundary, whole units and
    // imports. Preserve evidence from every admitted candidate even when a
    // larger selected checkpoint replaces its model representation below.
    let admitted_candidates = projections
        .iter()
        .map(|projection| projection.checkpoint_source.clone())
        .collect::<Vec<_>>();
    let mut summary_claims = boundary_claims;
    for projection in &projections {
        let graph = checkpoint_graphs
            .resolve(
                store,
                workspace,
                Some(allowed),
                &projection.checkpoint_source,
            )
            .await?
            .ok_or_else(|| anyhow::anyhow!("selected checkpoint graph disappeared"))?;
        super::checkpoint::add_graph_input_claims(&mut summary_claims, &graph);
    }
    summary_claims.mark_competing_owners();
    let mut keep = vec![true; projections.len()];
    let mut absorbed_by = vec![None; projections.len()];
    for left in 0..projections.len() {
        if !keep[left] {
            continue;
        }
        for right in left + 1..projections.len() {
            if !keep[right] {
                continue;
            }
            if projections[left].checkpoint == projections[right].checkpoint {
                keep[right] = false;
                absorbed_by[right] = Some(left);
                continue;
            }
            if projections[left].inherited != projections[right].inherited {
                continue;
            }
            let right_covers_left = pioneer_agent::compaction::composition::summary_covers(
                &projections[right].coverage,
                &projections[left].coverage,
                &summary_claims,
            );
            let left_covers_right = pioneer_agent::compaction::composition::summary_covers(
                &projections[left].coverage,
                &projections[right].coverage,
                &summary_claims,
            );
            let prefer_right = pioneer_agent::compaction::composition::summary_copy_preference(
                &projections[right].coverage,
                &summary_claims,
            ) > pioneer_agent::compaction::composition::summary_copy_preference(
                &projections[left].coverage,
                &summary_claims,
            );
            let right_contains_left = projections[right]
                .checkpoints
                .contains(&projections[left].checkpoint_source);
            if right_covers_left
                && (projections[right].inherited
                    || projections[left]
                        .selected
                        .is_subset(&projections[right].selected))
                && (right_contains_left || !left_covers_right || prefer_right)
            {
                let selected = projections[left].selected.clone();
                projections[right].selected.extend(selected);
                keep[left] = false;
                absorbed_by[left] = Some(right);
                break;
            }
            if left_covers_right
                && !right_contains_left
                && (projections[left].inherited
                    || projections[right]
                        .selected
                        .is_subset(&projections[left].selected))
            {
                let selected = projections[right].selected.clone();
                projections[left].selected.extend(selected);
                keep[right] = false;
                absorbed_by[right] = Some(left);
            }
        }
    }
    let mut absorbed_candidates = Vec::new();
    for (index, projection) in projections.iter().enumerate() {
        if keep[index] {
            continue;
        }
        let mut survivor = absorbed_by[index].expect("absorbed checkpoint has a recipient");
        while let Some(next) = absorbed_by[survivor] {
            survivor = next;
        }
        absorbed_candidates.push((
            projection.coverage.clone(),
            projection.checkpoint_source.clone(),
            projections[survivor].checkpoint_source.clone(),
        ));
    }
    projections = projections
        .into_iter()
        .zip(keep)
        .filter_map(|(projection, keep)| keep.then_some(projection))
        .collect();
    let externally_omitted = omitted.clone();
    let projected_ordinals = projections
        .iter()
        .flat_map(|projection| projection.selected.iter().copied())
        .collect::<BTreeSet<_>>();
    // Compose payload-free frozen provenance with already loaded own messages
    // before choosing the policy window. Exact duplicates keep their first
    // position, and checkpoint replacement follows production composition.
    // A selected alias copy can therefore occupy its real turn position even
    // when its canonical payload is deleted and must never be hydrated.
    let mut hydrated_policy_roles = BTreeMap::new();
    let policy_selection = if let Some(policy) = selection_policy.filter(|policy| {
        matches!(
            policy.mode,
            pioneer_protocol::TaskAgentContextMode::LastNTurns
                | pioneer_protocol::TaskAgentContextMode::InheritParent
        )
    }) {
        let mut retained_metadata = Vec::new();
        for (ordinal, reference) in references.iter().enumerate() {
            if omitted.contains(&ordinal) || projected_ordinals.contains(&ordinal) {
                continue;
            }
            let (inherited, context_owner) = effective(ordinal, reference);
            let mut message = ChatMessage::user("");
            let mut provenance = reference_metadata_provenance(workspace, reference);
            provenance.context_thread = Some(context_owner);
            provenance.inherited = inherited;
            message.provenance = Some(provenance);
            retained_metadata.push((ordinal, message));
        }
        let mut replacement_metadata = Vec::new();
        for projection in &projections {
            let mut message = ChatMessage::user("");
            message.provenance = Some(MessageProvenance {
                logical_turn_id: None,
                workspace_id: workspace.into(),
                thread_id: projection.source_thread.clone(),
                context_thread: Some(execution_thread.into()),
                unit_id: format!("checkpoint:{}", projection.checkpoint),
                sources: vec![MessageSourceRef {
                    scope: projection.checkpoint_source.scope.clone(),
                    id: projection.checkpoint_source.id.clone(),
                    version: projection.checkpoint_source.version.clone(),
                }],
                source_aliases: Vec::new(),
                ambiguous_input_aliases: Vec::new(),
                complete: true,
                protected_input: false,
                inherited: projection.inherited,
            });
            replacement_metadata.push((projection.anchor, projection.checkpoint.clone(), message));
        }
        let ordered_metadata =
            order_execution_projection_entries(retained_metadata, replacement_metadata);
        // Source metadata does not encode the wire role. Hydrate only the
        // unrelated non-input rows before projection; an exact input alias
        // stays payload-free until the selected representative is known.
        let mut metadata = ordered_metadata
            .iter()
            .map(|(_, message)| message.clone())
            .collect::<Vec<_>>();
        let hydrate = ordered_metadata
            .iter()
            .enumerate()
            .filter_map(|(index, (ordinal, message))| {
                let ordinal = (*ordinal)?;
                let origin = message.provenance.as_ref()?;
                (origin
                    .sources
                    .iter()
                    .all(|source| !source.scope.starts_with("input:"))
                    && origin
                        .sources
                        .iter()
                        .any(|source| !source.scope.starts_with("checkpoint:")))
                .then_some((index, ordinal))
            })
            .collect::<Vec<_>>();
        let mut hidden_metadata = BTreeSet::new();
        let mut metadata_restore_state = FrozenExecutionRestoreState::from_references(
            store,
            workspace,
            allowed,
            &references,
            checkpoint_graphs,
        )
        .await?;
        for projection in &projections {
            metadata_restore_state.extend_input_coverage(projection.coverage.iter());
            metadata_restore_state.extend_event_input_evidence(&projection.event_input_evidence);
        }
        metadata_restore_state.extend_input_coverage(externally_covered.iter());
        if let Some(graph) = external_graph {
            metadata_restore_state.extend_event_input_evidence(&graph.event_input_evidence);
        }
        for page in hydrate.chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize) {
            let page_references = page
                .iter()
                .map(|(_, ordinal)| {
                    references
                        .get(*ordinal)
                        .cloned()
                        .ok_or_else(|| anyhow::anyhow!("Task metadata ordinal disappeared"))
                })
                .collect::<Result<Vec<_>>>()?;
            let hydrated = restore_execution_entries_page(
                store,
                workspace,
                allowed,
                &page_references,
                checkpoint_graphs,
                &mut metadata_restore_state,
            )
            .await?;
            for ((index, _), message) in page.iter().zip(hydrated) {
                let Some(mut message) = message else {
                    hidden_metadata.insert(*index);
                    continue;
                };
                let ordinal = ordered_metadata[*index]
                    .0
                    .expect("hydrated metadata has a frozen ordinal");
                hydrated_policy_roles.insert(ordinal, message.role.clone());
                let effective = metadata[*index]
                    .provenance
                    .as_ref()
                    .expect("metadata source");
                let origin = message
                    .provenance
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("hydrated Task metadata has no source"))?;
                origin.context_thread = effective.context_thread.clone();
                origin.inherited = effective.inherited;
                metadata[*index] = message;
            }
        }
        let metadata = metadata
            .into_iter()
            .enumerate()
            .filter_map(|(index, message)| (!hidden_metadata.contains(&index)).then_some(message))
            .collect::<Vec<_>>();
        select_task_metadata_after_composition(
            store,
            workspace,
            execution_thread,
            allowed,
            &metadata,
            following_messages,
            outputs,
            covered_history,
            &external_graph
                .map(|graph| graph.event_input_evidence.clone())
                .unwrap_or_default(),
            external_head,
            policy,
            checkpoint_graphs,
        )
        .await?
    } else {
        None
    };
    let policy_excluded = |messages: &[ChatMessage]| {
        let Some(selection) = policy_selection.as_ref() else {
            return BTreeSet::new();
        };
        let mut units = BTreeMap::<(String, String), Vec<usize>>::new();
        for (index, message) in messages.iter().enumerate() {
            let origin = message.provenance.as_ref().expect("policy source");
            units
                .entry((origin.thread_id.clone(), origin.unit_id.clone()))
                .or_default()
                .push(index);
        }
        units
            .into_values()
            .filter(|unit| {
                unit.iter().all(|index| {
                    let message = &messages[*index];
                    let origin = message.provenance.as_ref().expect("policy source");
                    origin.complete
                        && !origin.protected_input
                        && message.role != pioneer_provider::Role::System
                        && origin.sources.iter().all(|source| {
                            selection.excluded_sources.contains(&ScopedHistorySource {
                                thread: origin.thread_id.clone(),
                                source: self::source(source),
                            })
                        })
                        && origin
                            .sources
                            .iter()
                            .any(|source| !source.scope.starts_with("checkpoint:"))
                })
            })
            .flatten()
            .collect::<BTreeSet<_>>()
    };
    let mut frozen_policy_messages = Vec::with_capacity(references.len());
    for (ordinal, reference) in references.iter().enumerate() {
        let mut message = ChatMessage::user("");
        if let Some(role) = hydrated_policy_roles.get(&ordinal) {
            message.role = role.clone();
        }
        message.provenance = Some(reference_metadata_provenance(workspace, reference));
        frozen_policy_messages.push(message);
    }
    let excluded_frozen = policy_excluded(&frozen_policy_messages);
    let mut represented_after_projection = projections
        .iter()
        .flat_map(|projection| projection.coverage.iter().cloned())
        .collect::<BTreeSet<_>>();
    if let Some(graph) = external_graph {
        represented_after_projection.extend(graph.leaves.iter().cloned());
    }
    for (ordinal, reference) in references.iter().enumerate() {
        if !externally_omitted.contains(&ordinal) && !projected_ordinals.contains(&ordinal) {
            represented_after_projection.extend(
                frozen_reference_leaves(store, workspace, allowed, reference, checkpoint_graphs)
                    .await?,
            );
        }
    }
    // The authorized output will replace its delivery acknowledgement after
    // this restore. Read only its immutable reference metadata now, so its
    // checkpoint aliases can conflict with inherited proofs before an input
    // payload is omitted. The output's sources are representation, not grants
    // or primary checkpoint coverage.
    let mut output_aliases = Vec::<(ScopedHistorySource, ScopedHistorySource)>::new();
    let mut output_ambiguous = Vec::<ScopedHistorySource>::new();
    if let Some(outputs) = outputs {
        let mut output_allowed = allowed.clone();
        for branch in &outputs.branches {
            output_allowed.extend(branch.source_threads.iter().cloned());
            let output = &branch.snapshot.output;
            let loaded;
            let output_references = if let Some(VerifiedOutputReferences::Held(held)) =
                &branch.verified_references
            {
                let saved = held.references(workspace, &output.source_thread, &output.history)?;
                check_output_scopes(
                    &output_allowed,
                    &output.source_thread,
                    &output.history,
                    saved,
                )?;
                saved
            } else {
                loaded = frozen_manifest_references(
                    store,
                    workspace,
                    Some(&output.source_thread),
                    &output.history,
                    Some(&output_allowed),
                )
                .await?
                .1;
                loaded.as_slice()
            };
            for reference in output_references {
                let leaves = frozen_reference_leaves(
                    store,
                    workspace,
                    &output_allowed,
                    reference,
                    checkpoint_graphs,
                )
                .await?;
                represented_after_projection.extend(leaves.iter().cloned());
                for source in &reference.sources {
                    if !source.scope.starts_with("checkpoint:") {
                        continue;
                    }
                    let graph = checkpoint_graphs
                        .resolve(store, workspace, Some(&output_allowed), source)
                        .await?
                        .ok_or_else(|| {
                            anyhow::anyhow!("authorized output checkpoint disappeared")
                        })?;
                    output_aliases.extend(graph.replay_aliases.iter().filter_map(
                        |(copy, represented)| {
                            (graph.input_replay_aliases.contains(copy)
                                || copy.source.scope.starts_with("event:"))
                            .then(|| (copy.clone(), represented.clone()))
                        },
                    ));
                    output_ambiguous.extend(graph.ambiguous_input_aliases.iter().cloned());
                }
                for alias in &reference.source_aliases {
                    let represented = ScopedHistorySource {
                        thread: alias.represented_thread.clone(),
                        source: alias.represented_source.clone(),
                    };
                    ensure!(
                        leaves.contains(&represented),
                        "authorized output alias is outside its exact source closure"
                    );
                    output_aliases.push((
                        ScopedHistorySource {
                            thread: alias.source_thread.clone(),
                            source: alias.source.clone(),
                        },
                        represented,
                    ));
                }
                output_ambiguous.extend(reference.ambiguous_input_aliases.iter().map(|marker| {
                    ScopedHistorySource {
                        thread: marker.source_thread.clone(),
                        source: marker.source.clone(),
                    }
                }));
            }
        }
    }
    // Decide exact input-copy omission from the entire selected boundary,
    // before restore_entries_page can attempt to read a deleted copy payload.
    // This does not relax literal restore or the immutable manifest check.
    let mut alias_graph = pioneer_compaction::frozen::ReplayAliasGraph::default();
    let mut add_alias = |copy_thread: &str,
                         copy: &SourceRef,
                         represented_thread: &str,
                         represented: &SourceRef|
     -> Result<()> {
        let input_copy =
            copy.scope.starts_with("input:") && represented.scope.starts_with("input:");
        let response_copy = copy_thread == represented_thread
            && represented
                .scope
                .strip_prefix("context:")
                .is_some_and(|turn| copy.scope.strip_prefix("event:") == Some(turn));
        if !input_copy && !response_copy {
            return Ok(());
        }
        let copy = pioneer_compaction::frozen::ScopedReplaySource {
            thread: copy_thread.into(),
            source: copy.clone(),
        };
        let represented = pioneer_compaction::frozen::ScopedReplaySource {
            thread: represented_thread.into(),
            source: represented.clone(),
        };
        if represented_after_projection.contains(&ScopedHistorySource {
            thread: represented.thread.clone(),
            source: represented.source.clone(),
        }) {
            alias_graph.insert(copy, represented, None)?;
        } else if input_copy {
            alias_graph.insert(copy.clone(), copy, None)?;
        }
        Ok(())
    };
    if let Some(graph) = external_graph {
        for (copy, represented) in &graph.replay_aliases {
            if graph.input_replay_aliases.contains(copy) || copy.source.scope.starts_with("event:")
            {
                add_alias(
                    &copy.thread,
                    &copy.source,
                    &represented.thread,
                    &represented.source,
                )?;
            }
        }
        for copy in &graph.ambiguous_input_aliases {
            add_alias(&copy.thread, &copy.source, &copy.thread, &copy.source)?;
        }
    }
    for (copy, represented) in output_aliases {
        add_alias(
            &copy.thread,
            &copy.source,
            &represented.thread,
            &represented.source,
        )?;
    }
    for copy in output_ambiguous {
        add_alias(&copy.thread, &copy.source, &copy.thread, &copy.source)?;
    }
    for candidate in &admitted_candidates {
        let graph = checkpoint_graphs
            .resolve(store, workspace, Some(allowed), candidate)
            .await?
            .ok_or_else(|| anyhow::anyhow!("selected checkpoint graph disappeared"))?;
        for (copy, represented) in &graph.replay_aliases {
            if graph.input_replay_aliases.contains(copy) || copy.source.scope.starts_with("event:")
            {
                add_alias(
                    &copy.thread,
                    &copy.source,
                    &represented.thread,
                    &represented.source,
                )?;
            }
        }
        for copy in &graph.ambiguous_input_aliases {
            add_alias(&copy.thread, &copy.source, &copy.thread, &copy.source)?;
        }
    }
    for reference in &references {
        // An externally replaced reference still supplied evidence in the
        // accepted boundary. Its payload is omitted, not its exact claims.
        let reference_leaves =
            frozen_reference_leaves(store, workspace, allowed, reference, checkpoint_graphs)
                .await?;
        for source in &reference.sources {
            if source.scope.starts_with("checkpoint:") {
                let graph = checkpoint_graphs
                    .resolve(store, workspace, Some(allowed), source)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("checkpoint source disappeared"))?;
                for (copy, represented) in &graph.replay_aliases {
                    if graph.input_replay_aliases.contains(copy)
                        || copy.source.scope.starts_with("event:")
                    {
                        add_alias(
                            &copy.thread,
                            &copy.source,
                            &represented.thread,
                            &represented.source,
                        )?;
                    }
                }
                for copy in &graph.ambiguous_input_aliases {
                    add_alias(&copy.thread, &copy.source, &copy.thread, &copy.source)?;
                }
            }
        }
        for alias in &reference.source_aliases {
            let represented = ScopedHistorySource {
                thread: alias.represented_thread.clone(),
                source: alias.represented_source.clone(),
            };
            ensure!(
                reference_leaves.contains(&represented),
                "frozen input alias is outside its exact source closure"
            );
            add_alias(
                &alias.source_thread,
                &alias.source,
                &alias.represented_thread,
                &alias.represented_source,
            )?;
        }
        for marker in &reference.ambiguous_input_aliases {
            add_alias(
                &marker.source_thread,
                &marker.source,
                &marker.source_thread,
                &marker.source,
            )?;
        }
    }
    let (resolved_aliases, ambiguous_aliases, _) = alias_graph.into_parts();
    let mut unit_sizes = BTreeMap::<(String, String), usize>::new();
    for (ordinal, reference) in references.iter().enumerate() {
        if !externally_omitted.contains(&ordinal) && !projected_ordinals.contains(&ordinal) {
            *unit_sizes
                .entry((reference.source_thread.clone(), reference.unit_id.clone()))
                .or_default() += 1;
        }
    }
    for projection in &projections {
        omitted.extend(projection.selected.iter().copied());
    }
    let turn_limited_policy = selection_policy.is_some_and(|policy| {
        matches!(
            policy.mode,
            pioneer_protocol::TaskAgentContextMode::LastNTurns
                | pioneer_protocol::TaskAgentContextMode::InheritParent
        )
    });
    for (ordinal, reference) in references.iter().enumerate() {
        let [source] = reference.sources.as_slice() else {
            continue;
        };
        let copy = pioneer_compaction::frozen::ScopedReplaySource {
            thread: reference.source_thread.clone(),
            source: source.clone(),
        };
        if !omitted.contains(&ordinal)
            && !accepted.contains_key(&ordinal)
            && (source.scope.starts_with("input:") || source.scope.starts_with("event:"))
            && reference.complete
            && !reference.protected_input
            && reference.source_aliases.is_empty()
            && reference.ambiguous_input_aliases.is_empty()
            && unit_sizes.get(&(reference.source_thread.clone(), reference.unit_id.clone()))
                == Some(&1)
            && !ambiguous_aliases.contains(&copy)
            && resolved_aliases.get(&copy).is_some_and(|represented| {
                !turn_limited_policy
                    || policy_selection.as_ref().is_some_and(|selection| {
                        selection.selected_sources.contains(&ScopedHistorySource {
                            thread: copy.thread.clone(),
                            source: copy.source.clone(),
                        }) && selection
                            .selected_summary_leaves
                            .contains(&ScopedHistorySource {
                                thread: represented.thread.clone(),
                                source: represented.source.clone(),
                            })
                    })
            })
        {
            omitted.insert(ordinal);
        }
    }
    omitted.extend(excluded_frozen);
    let retained = references
        .iter()
        .enumerate()
        .filter(|(ordinal, _)| !omitted.contains(ordinal))
        .collect::<Vec<_>>();
    // An accepted inherited turn can have been edited after this immutable
    // manifest was published. Its old revision is neither a current provider
    // receipt nor necessarily still materializable. Replace only that turn's
    // accepted whole-message group with its current canonical group. The
    // manifest still determines membership and order; later parent turns are
    // never discovered as members of this execution.
    let mut inherited_sources = BTreeMap::<String, BTreeSet<pioneer_compaction::SourceRef>>::new();
    let mut source_references =
        BTreeMap::<(String, pioneer_compaction::SourceRef), Vec<usize>>::new();
    for (ordinal, reference) in &retained {
        // The accepted manifest may have been captured while this was an OWN
        // message of its parent. Ownership is relative to the execution, not
        // to the source manifest's original capture.
        if reference.source_thread == execution_thread {
            continue;
        }
        for source in &reference.sources {
            inherited_sources
                .entry(reference.source_thread.clone())
                .or_default()
                .insert(source.clone());
            source_references
                .entry((reference.source_thread.clone(), source.clone()))
                .or_default()
                .push(*ordinal);
        }
    }
    let mut revised_turns = BTreeSet::<(String, String)>::new();
    for source in stale_direct_sources(store, workspace, inherited_sources).await? {
        for ordinal in source_references.get(&source).into_iter().flatten() {
            let reference = &references[*ordinal];
            let turn = accepted_reference_source_turn(reference)
                .ok_or_else(|| anyhow::anyhow!("changed accepted source has no single turn"))?;
            revised_turns.insert((reference.source_thread.clone(), turn));
        }
    }
    let mut revised_messages = BTreeMap::<(String, String), Vec<ChatMessage>>::new();
    for source_thread in revised_turns
        .iter()
        .map(|(thread, _)| thread.clone())
        .collect::<BTreeSet<_>>()
    {
        let selected_turns = revised_turns
            .iter()
            .filter(|(thread, _)| thread == &source_thread)
            .map(|(_, turn)| turn.clone())
            .collect::<BTreeSet<_>>();
        let fence = store.compaction_history_read_fence().await?;
        for mut message in super::history::load_task_line_history_turns(
            store,
            workspace,
            &source_thread,
            &selected_turns,
            &fence,
        )
        .await?
        {
            let Some(origin) = message.provenance.as_ref() else {
                continue;
            };
            let Some(turn) = accepted_provenance_source_turn(origin) else {
                continue;
            };
            let key = (source_thread.clone(), turn);
            if revised_turns.contains(&key) {
                // This is a parent-owned canonical turn, admitted as inherited
                // work by the immutable child manifest. Keep its real source
                // identity and new revision while expressing that execution
                // relationship to the checkpoint projector.
                if let Some(origin) = message.provenance.as_mut() {
                    origin.inherited = true;
                    origin.context_thread = Some(execution_thread.to_owned());
                }
                revised_messages.entry(key).or_default().push(message);
            }
        }
    }
    let mut revised_anchors = BTreeMap::<(String, String), usize>::new();
    for (ordinal, reference) in &retained {
        let Some(turn) = accepted_reference_source_turn(reference) else {
            continue;
        };
        let key = (reference.source_thread.clone(), turn);
        if revised_turns.contains(&key) {
            ensure!(
                reference.source_thread != execution_thread
                    && reference.complete
                    && !reference.protected_input,
                "changed accepted source cannot replace a partial or protected round"
            );
            ensure!(
                !accepted.contains_key(ordinal),
                "changed accepted source cannot replace an imported output grant"
            );
            revised_anchors.entry(key).or_insert(*ordinal);
        }
    }
    for (source_thread, turn) in &revised_turns {
        let (_, current) = store
            .get_turn(source_thread, turn)
            .await?
            .ok_or_else(|| anyhow::anyhow!("changed accepted source turn disappeared"))?;
        ensure!(
            current.message_deleted
                || revised_messages
                    .get(&(source_thread.clone(), turn.clone()))
                    .is_some_and(|messages| !messages.is_empty()),
            "changed accepted source has no complete current projection"
        );
    }
    #[cfg(test)]
    let mut direct_sources = projections
        .iter()
        .map(|projection| ScopedHistorySource {
            thread: projection.source_thread.clone(),
            source: projection.checkpoint_source.clone(),
        })
        .collect::<BTreeSet<_>>();
    let mut messages = Vec::with_capacity(retained.len().saturating_add(projections.len()));
    let mut original_ordinals = Vec::with_capacity(retained.len());
    let proof_references = references
        .iter()
        .filter(|reference| {
            accepted_reference_source_turn(reference).is_none_or(|turn| {
                !revised_turns.contains(&(reference.source_thread.clone(), turn))
            })
        })
        .cloned()
        .collect::<Vec<_>>();
    let mut restore_state = FrozenExecutionRestoreState::from_references(
        store,
        workspace,
        allowed,
        &proof_references,
        checkpoint_graphs,
    )
    .await?;
    for projection in &projections {
        restore_state.extend_input_coverage(projection.coverage.iter());
        restore_state.extend_event_input_evidence(&projection.event_input_evidence);
    }
    restore_state.extend_input_coverage(externally_covered.iter());
    let retained = retained
        .into_iter()
        .filter(|(_, reference)| {
            accepted_reference_source_turn(reference).is_none_or(|turn| {
                !revised_turns.contains(&(reference.source_thread.clone(), turn))
            })
        })
        .collect::<Vec<_>>();
    for page in retained.chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize) {
        let page_references = page
            .iter()
            .map(|(_, reference)| (*reference).clone())
            .collect::<Vec<_>>();
        let restored = restore_execution_entries_page(
            store,
            workspace,
            allowed,
            &page_references,
            checkpoint_graphs,
            &mut restore_state,
        )
        .await?;
        ensure!(
            restored.len() == page.len(),
            "frozen history count mismatch"
        );
        for ((ordinal, _reference), message) in page.iter().zip(restored) {
            let Some(message) = message else {
                continue;
            };
            #[cfg(test)]
            direct_sources.extend(_reference.sources.iter().cloned().map(|source| {
                ScopedHistorySource {
                    thread: _reference.source_thread.clone(),
                    source,
                }
            }));
            #[cfg(test)]
            direct_sources.extend(_reference.replay_source.iter().cloned().map(|source| {
                ScopedHistorySource {
                    thread: _reference.source_thread.clone(),
                    source,
                }
            }));
            messages.push(message);
            original_ordinals.push(*ordinal);
        }
    }
    for (index, ordinal) in original_ordinals.iter().copied().enumerate() {
        enrich_accepted_checkpoint_evidence(
            store,
            workspace,
            allowed,
            &references[ordinal],
            &mut messages[index],
            checkpoint_graphs,
        )
        .await?;
        if let Some(origin) = messages[index].provenance.as_mut() {
            for source in &origin.sources {
                if source.scope.starts_with("input:")
                    && ambiguous_aliases.contains(&pioneer_compaction::frozen::ScopedReplaySource {
                        thread: origin.thread_id.clone(),
                        source: self::source(source),
                    })
                {
                    origin.ambiguous_input_aliases.push(MessageSourceIdentity {
                        thread_id: origin.thread_id.clone(),
                        source: source.clone(),
                    });
                }
            }
            origin.ambiguous_input_aliases.sort();
            origin.ambiguous_input_aliases.dedup();
        }
        if accepted.contains_key(&ordinal) {
            let origin = messages[index]
                .provenance
                .as_mut()
                .ok_or_else(|| anyhow::anyhow!("accepted own import has no canonical message"))?;
            origin.context_thread = Some(execution_thread.into());
            origin.inherited = false;
        }
    }
    let retained = original_ordinals
        .into_iter()
        .zip(messages)
        .chain(revised_anchors.into_iter().flat_map(|(key, anchor)| {
            revised_messages
                .remove(&key)
                .unwrap_or_default()
                .into_iter()
                .map(move |message| (anchor, message))
        }))
        .collect::<Vec<_>>();
    #[cfg(test)]
    for (_, message) in &retained {
        if let Some(origin) = message.provenance.as_ref() {
            direct_sources.extend(origin.sources.iter().cloned().map(|source| {
                ScopedHistorySource {
                    thread: origin.thread_id.clone(),
                    source: SourceRef {
                        scope: source.scope,
                        id: source.id,
                        version: source.version,
                    },
                }
            }));
        }
    }
    let mut replacements = Vec::with_capacity(projections.len());
    for projection in projections {
        let mut message = super::checkpoint::checkpoint_message_with_resolver(
            store,
            super::checkpoint::ProjectionContext {
                workspace,
                context_thread: execution_thread,
                source_thread: &projection.source_thread,
                owner: &projection.owner,
                allowed,
                allow_historical_gaps: true,
            },
            &projection.checkpoint,
            checkpoint_graphs,
        )
        .await?;
        let mut aliases = Vec::new();
        let mut ambiguous = Vec::new();
        let mut replaced_alias_sources = BTreeSet::new();
        let mut alias_replaced = BTreeSet::new();
        for ordinal in &projection.selected {
            if references[*ordinal]
                .sources
                .iter()
                .any(|source| source.scope.starts_with("checkpoint:"))
            {
                let leaves = frozen_reference_leaves(
                    store,
                    workspace,
                    allowed,
                    &references[*ordinal],
                    checkpoint_graphs,
                )
                .await?;
                if !leaves.is_subset(&projection.coverage) {
                    alias_replaced.insert(*ordinal);
                }
            }
        }
        for ordinal in &projection.selected {
            let mut from_reference = Vec::new();
            append_reference_input_evidence(
                &references[*ordinal],
                &mut from_reference,
                &mut ambiguous,
            );
            // Re-evaluate against the surviving projection after absorption:
            // its published input leaf can differ from an absorbed candidate's.
            let mut origin = reference_metadata_provenance(workspace, &references[*ordinal]);
            origin.source_aliases = from_reference.clone();
            if let Some((_, replacement)) = super::checkpoint::input_representative_replacement(
                workspace,
                allowed,
                &projection.coverage,
                &origin,
                &summary_claims,
            ) {
                super::checkpoint::rebase_input_evidence(&mut from_reference, &replacement);
            }
            replaced_alias_sources.extend(
                from_reference
                    .iter()
                    .map(|alias| (alias.thread_id.clone(), alias.source.clone())),
            );
            if alias_replaced.contains(ordinal) {
                from_reference.retain(|alias| {
                    projection.coverage.contains(&ScopedHistorySource {
                        thread: alias.represented_thread_id.clone(),
                        source: SourceRef {
                            scope: alias.represented_source.scope.clone(),
                            id: alias.represented_source.id.clone(),
                            version: alias.represented_source.version.clone(),
                        },
                    })
                });
            }
            aliases.extend(from_reference);
        }
        // A selected checkpoint reference may have been frozen before graph
        // replay evidence was copied into message provenance. Read its durable
        // graph before discarding the reference, so replacement cannot turn
        // two competing claims into an apparently unique one.
        for ordinal in &projection.selected {
            for source in &references[*ordinal].sources {
                if !source.scope.starts_with("checkpoint:") {
                    continue;
                }
                let graph = checkpoint_graphs
                    .resolve(store, workspace, Some(allowed), source)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("selected checkpoint graph disappeared"))?;
                let mut from_graph = Vec::new();
                super::checkpoint::append_graph_input_evidence(
                    &graph,
                    &mut from_graph,
                    &mut ambiguous,
                );
                replaced_alias_sources.extend(
                    from_graph
                        .iter()
                        .map(|alias| (alias.thread_id.clone(), alias.source.clone())),
                );
                if alias_replaced.contains(ordinal) {
                    from_graph.retain(|alias| {
                        projection.coverage.contains(&ScopedHistorySource {
                            thread: alias.represented_thread_id.clone(),
                            source: SourceRef {
                                scope: alias.represented_source.scope.clone(),
                                id: alias.represented_source.id.clone(),
                                version: alias.represented_source.version.clone(),
                            },
                        })
                    });
                }
                aliases.extend(from_graph);
            }
        }
        // The model keeps only the maximal projection, but its exact leaf
        // closure also represents any admitted candidate it absorbed. Carry
        // those candidates' graph claims (including conflicts) without adding
        // their checkpoint payloads, coverage or imports.
        for (coverage, source, survivor) in &absorbed_candidates {
            if survivor != &projection.checkpoint_source
                || !pioneer_agent::compaction::composition::summary_covers(
                    &projection.coverage,
                    coverage,
                    &summary_claims,
                )
            {
                continue;
            }
            let graph = checkpoint_graphs
                .resolve(store, workspace, Some(allowed), source)
                .await?
                .ok_or_else(|| anyhow::anyhow!("absorbed checkpoint graph disappeared"))?;
            let mut from_graph = Vec::new();
            super::checkpoint::append_graph_input_evidence(&graph, &mut from_graph, &mut ambiguous);
            replaced_alias_sources.extend(
                from_graph
                    .iter()
                    .map(|alias| (alias.thread_id.clone(), alias.source.clone())),
            );
            aliases.extend(from_graph.into_iter().filter(|alias| {
                projection.coverage.contains(&ScopedHistorySource {
                    thread: alias.represented_thread_id.clone(),
                    source: SourceRef {
                        scope: alias.represented_source.scope.clone(),
                        id: alias.represented_source.id.clone(),
                        version: alias.represented_source.version.clone(),
                    },
                })
            }));
        }
        let origin = message.provenance.as_ref().expect("checkpoint origin");
        aliases.extend(origin.source_aliases.iter().cloned());
        ambiguous.extend(origin.ambiguous_input_aliases.iter().cloned());
        ambiguous.extend(summary_claims.conflicts().into_iter().filter(|marker| {
            replaced_alias_sources.contains(&(marker.thread_id.clone(), marker.source.clone()))
                || projection.coverage.contains(&ScopedHistorySource {
                    thread: marker.thread_id.clone(),
                    source: SourceRef {
                        scope: marker.source.scope.clone(),
                        id: marker.source.id.clone(),
                        version: marker.source.version.clone(),
                    },
                })
        }));
        let evidence = super::checkpoint::transferred_input_evidence(
            &projection.coverage,
            &aliases,
            &ambiguous,
        );
        let origin = message.provenance.as_mut().expect("checkpoint origin");
        origin.source_aliases = evidence.aliases;
        origin.ambiguous_input_aliases = evidence.ambiguous;
        replacements.push((projection.anchor, projection.checkpoint, message));
    }
    Ok(RestoredExecutionBasis {
        messages: order_execution_projection(retained, replacements),
        #[cfg(test)]
        direct_sources: direct_sources.into_iter().collect(),
    })
}

fn order_execution_projection(
    retained: Vec<(usize, ChatMessage)>,
    replacements: Vec<(usize, String, ChatMessage)>,
) -> Vec<ChatMessage> {
    order_execution_projection_entries(retained, replacements)
        .into_iter()
        .map(|(_, message)| message)
        .collect()
}

fn order_execution_projection_entries(
    retained: Vec<(usize, ChatMessage)>,
    replacements: Vec<(usize, String, ChatMessage)>,
) -> Vec<(Option<usize>, ChatMessage)> {
    let mut ordered = retained
        .into_iter()
        .map(|(ordinal, message)| (ordinal, 1_u8, String::new(), Some(ordinal), message))
        .collect::<Vec<_>>();
    ordered.extend(
        replacements
            .into_iter()
            .map(|(anchor, checkpoint, message)| (anchor, 0_u8, checkpoint, None, message)),
    );
    ordered.sort_by(|left, right| (&left.0, &left.1, &left.2).cmp(&(&right.0, &right.1, &right.2)));
    ordered
        .into_iter()
        .map(|(_, _, _, ordinal, message)| (ordinal, message))
        .collect()
}

/// Prepare an already accepted execution snapshot without changing literal
/// frozen-history restoration for verification and concurrent-winner callers.
/// If the manifest belongs to the accepted parent or the execution itself,
/// compatible published checkpoints are selected from immutable metadata
/// before raw payload reads.
pub(crate) struct RestoredAcceptedHistory {
    pub(crate) messages: Vec<ChatMessage>,
    /// Manifest ownership exposed for restoration assertions.
    #[cfg(test)]
    pub(crate) manifest_owner: Option<String>,
    /// Exact canonical sources visible to this execution projection. This is
    /// deliberately distinct from the immutable accepted boundary: a later
    /// compatible checkpoint can replace covered raw entries without changing
    /// the TaskRun/runtime snapshot that granted access to them.
    #[cfg(test)]
    pub(crate) direct_sources: Vec<ScopedHistorySource>,
}

pub(crate) async fn restore_accepted_history_for_execution(
    store: &CrudStore,
    workspace: &str,
    parent: Option<&str>,
    execution_thread: &str,
    allowed: &BTreeSet<String>,
    history_json: &str,
) -> Result<RestoredAcceptedHistory> {
    restore_accepted_history_for_execution_with_order(
        store,
        workspace,
        parent,
        execution_thread,
        allowed,
        history_json,
        false,
    )
    .await
}

pub(crate) async fn restore_accepted_history_for_execution_with_order(
    store: &CrudStore,
    workspace: &str,
    parent: Option<&str>,
    execution_thread: &str,
    allowed: &BTreeSet<String>,
    history_json: &str,
    preserve_manifest_order: bool,
) -> Result<RestoredAcceptedHistory> {
    if history_json.trim_start().starts_with('[') {
        let mut messages =
            serde_json::from_str(history_json).context("invalid legacy conversation history")?;
        if !preserve_manifest_order {
            order_history_by_creation(store, workspace, &mut messages).await?;
        }
        return Ok(RestoredAcceptedHistory {
            messages,
            // Legacy arrays have no immutable direct-reference proof and are
            // therefore never eligible for a provider continuity receipt.
            #[cfg(test)]
            direct_sources: Vec::new(),
            #[cfg(test)]
            manifest_owner: None,
        });
    }
    let descriptor: FrozenHistoryRef = serde_json::from_str(history_json)?;
    let _frozen_hold = store
        .compaction_acquire_frozen_history(workspace, &descriptor)
        .await?;
    let owner = store
        .compaction_frozen_history_owner(workspace, &descriptor)
        .await?;
    if let Some(owner) = owner.as_deref()
        && (owner == execution_thread || parent == Some(owner))
    {
        let mut accepted = allowed.clone();
        accepted.insert(execution_thread.to_owned());
        let mut checkpoint_graphs = super::coverage::CheckpointGraphResolver::default();
        let mut restored = restore_accepted_execution_basis_prepared(
            store,
            workspace,
            owner,
            execution_thread,
            &accepted,
            &descriptor,
            &BTreeSet::new(),
            None,
            None,
            None,
            &[],
            None,
            &BTreeSet::new(),
            &mut checkpoint_graphs,
        )
        .await?;
        super::history::normalize_task_input_copies_with_resolver(
            store,
            workspace,
            &mut restored.messages,
            &mut checkpoint_graphs,
        )
        .await?;
        if preserve_manifest_order && owner != execution_thread {
            for message in &mut restored.messages {
                if let Some(origin) = &mut message.provenance {
                    origin.inherited |= origin
                        .context_thread
                        .as_deref()
                        .unwrap_or(&origin.thread_id)
                        != execution_thread;
                }
            }
        }
        if !preserve_manifest_order {
            order_history_by_creation(store, workspace, &mut restored.messages).await?;
        }
        return Ok(RestoredAcceptedHistory {
            messages: restored.messages,
            #[cfg(test)]
            direct_sources: restored.direct_sources,
            #[cfg(test)]
            manifest_owner: Some(owner.to_owned()),
        });
    }
    if let Some(owner) = owner.as_deref() {
        restore_accepted_execution_projection_without_checkpoint(
            store,
            workspace,
            owner,
            allowed,
            &descriptor,
            None,
            preserve_manifest_order,
        )
        .await
    } else {
        // Preserve the established missing-manifest diagnostic. There is no
        // owner to substitute with the execution thread or to authorize a
        // typed execution projection.
        let messages = restore(store, workspace, allowed, &descriptor).await?;
        Ok(RestoredAcceptedHistory {
            messages,
            #[cfg(test)]
            direct_sources: Vec::new(),
            #[cfg(test)]
            manifest_owner: None,
        })
    }
}

/// Project the exact snapshot won by insert-if-absent for execution. The
/// caller verifies its literal wire first; this path does not discover a newer
/// checkpoint or reuse messages from the losing capture.
pub(crate) async fn restore_accepted_snapshot_for_execution_without_checkpoint(
    store: &CrudStore,
    workspace: &str,
    parent: &str,
    execution_thread: &str,
    history_json: &str,
) -> Result<Vec<ChatMessage>> {
    if history_json.trim_start().starts_with('[') {
        let mut messages =
            serde_json::from_str(history_json).context("invalid legacy conversation history")?;
        order_history_by_creation(store, workspace, &mut messages).await?;
        return Ok(messages);
    }
    let descriptor: FrozenHistoryRef = serde_json::from_str(history_json)?;
    let _frozen_hold = store
        .compaction_acquire_frozen_history(workspace, &descriptor)
        .await?;
    let mut allowed = accepted_history_scopes(store, workspace, parent, history_json).await?;
    allowed.insert(execution_thread.to_owned());
    let restored = restore_accepted_execution_projection_without_checkpoint(
        store,
        workspace,
        parent,
        &allowed,
        &descriptor,
        Some(execution_thread),
        false,
    )
    .await?;
    Ok(restored.messages)
}

async fn restore_accepted_execution_projection_without_checkpoint(
    store: &CrudStore,
    workspace: &str,
    owner: &str,
    allowed: &BTreeSet<String>,
    descriptor: &FrozenHistoryRef,
    execution_thread: Option<&str>,
    preserve_manifest_order: bool,
) -> Result<RestoredAcceptedHistory> {
    let frozen_hold = store
        .compaction_acquire_frozen_history(workspace, descriptor)
        .await?;
    let (_, references) =
        frozen_manifest_references(store, workspace, Some(owner), descriptor, Some(allowed))
            .await?;
    let mut checkpoint_graphs = super::coverage::CheckpointGraphResolver::default();
    let accepted = read_accepted_imports(
        &frozen_hold,
        store,
        workspace,
        owner,
        descriptor,
        &references,
        execution_thread,
        &mut checkpoint_graphs,
    )
    .await?;
    let mut state = FrozenExecutionRestoreState::from_references(
        store,
        workspace,
        allowed,
        &references,
        &mut checkpoint_graphs,
    )
    .await?;
    let mut messages = Vec::with_capacity(references.len());
    #[cfg(test)]
    let mut direct_sources = BTreeSet::new();
    for (page_index, page) in references
        .chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize)
        .enumerate()
    {
        let restored = restore_execution_entries_page(
            store,
            workspace,
            allowed,
            page,
            &mut checkpoint_graphs,
            &mut state,
        )
        .await?;
        ensure!(
            restored.len() == page.len(),
            "frozen history count mismatch"
        );
        let page_start = page_index * pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize;
        for (page_ordinal, (_reference, message)) in page.iter().zip(restored).enumerate() {
            let Some(mut message) = message else {
                continue;
            };
            if let Some(execution_thread) = execution_thread {
                hydrate_visible_messages(
                    std::slice::from_mut(&mut message),
                    &references,
                    &[page_start + page_ordinal],
                    &accepted,
                    execution_thread,
                )?;
            }
            #[cfg(test)]
            direct_sources.extend(_reference.sources.iter().cloned().map(|source| {
                ScopedHistorySource {
                    thread: _reference.source_thread.clone(),
                    source,
                }
            }));
            #[cfg(test)]
            direct_sources.extend(_reference.replay_source.iter().cloned().map(|source| {
                ScopedHistorySource {
                    thread: _reference.source_thread.clone(),
                    source,
                }
            }));
            messages.push(message);
        }
    }
    if !preserve_manifest_order {
        order_history_by_creation(store, workspace, &mut messages).await?;
    }
    Ok(RestoredAcceptedHistory {
        messages,
        #[cfg(test)]
        direct_sources: direct_sources.into_iter().collect(),
        #[cfg(test)]
        manifest_owner: Some(owner.to_owned()),
    })
}

pub(crate) async fn frozen_history_direct_sources(
    store: &CrudStore,
    workspace: &str,
    descriptor: &FrozenHistoryRef,
) -> Result<Vec<ScopedHistorySource>> {
    let _frozen_hold = store
        .compaction_acquire_frozen_history(workspace, descriptor)
        .await?;
    frozen_history_projection_sources(store, workspace, descriptor, None).await
}

/// Keep the immutable manifest as authority, but guard the representation
/// actually sent: published summaries replace covered raw source guards.
pub(crate) async fn frozen_history_projection_sources(
    store: &CrudStore,
    workspace: &str,
    descriptor: &FrozenHistoryRef,
    messages: Option<&[ChatMessage]>,
) -> Result<Vec<ScopedHistorySource>> {
    let _frozen_hold = store
        .compaction_acquire_frozen_history(workspace, descriptor)
        .await?;
    let projected = messages.map(|messages| {
        messages
            .iter()
            .flat_map(|message| {
                message.provenance.iter().flat_map(|origin| {
                    origin.sources.iter().map(|reference| ScopedHistorySource {
                        thread: origin.thread_id.clone(),
                        source: source(reference),
                    })
                })
            })
            .collect::<BTreeSet<_>>()
    });
    let (_, references) =
        frozen_manifest_references(store, workspace, None, descriptor, None).await?;
    let mut sources = projected.clone().unwrap_or_default();
    for reference in references {
        if projected.as_ref().is_some_and(|sources| {
            !reference.sources.iter().all(|source| {
                sources.contains(&ScopedHistorySource {
                    thread: reference.source_thread.clone(),
                    source: source.clone(),
                })
            })
        }) {
            continue;
        }
        sources.extend(
            reference
                .sources
                .into_iter()
                .map(|source| ScopedHistorySource {
                    thread: reference.source_thread.clone(),
                    source,
                }),
        );
        sources.extend(
            reference
                .replay_source
                .into_iter()
                .map(|source| ScopedHistorySource {
                    thread: reference.source_thread.clone(),
                    source,
                }),
        );
    }
    Ok(sources.into_iter().collect())
}

async fn restore_with_resolver(
    store: &CrudStore,
    workspace: &str,
    allowed_threads: &BTreeSet<String>,
    descriptor: &FrozenHistoryRef,
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<Vec<ChatMessage>> {
    let frozen_hold = store
        .compaction_acquire_frozen_history(workspace, descriptor)
        .await?;
    scope_current_stage(Stage::HistoryRestore, async {
        #[cfg(test)]
        if let Some(state) = STORE_RESTORE_CALLS
            .lock()
            .unwrap()
            .get(&(
                store.database_connection().runtime_identity(),
                workspace.to_owned(),
            ))
            .and_then(std::sync::Weak::upgrade)
        {
            state.descriptors.lock().unwrap().push(descriptor.clone());
        }
        let (owner, references) =
            frozen_manifest_references(store, workspace, None, descriptor, Some(allowed_threads))
                .await?;
        let mut restored = Vec::with_capacity(references.len());
        for page in references.chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize) {
            restored.extend(
                restore_entries_page(store, workspace, allowed_threads, &page, checkpoint_graphs)
                    .await?,
            );
        }
        ensure!(
            restored.len() == references.len(),
            "frozen history count mismatch"
        );
        let _ = read_accepted_imports(
            &frozen_hold,
            &store,
            workspace,
            &owner,
            descriptor,
            &references,
            None,
            checkpoint_graphs,
        )
        .await?;
        Ok(restored)
    })
    .await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FrozenRestoreProjection {
    Literal,
    Execution,
}

#[derive(Default)]
struct FrozenExecutionRestoreState {
    authoritative_inputs: BTreeSet<(String, String)>,
}

impl FrozenExecutionRestoreState {
    async fn from_references(
        store: &CrudStore,
        workspace: &str,
        allowed: &BTreeSet<String>,
        references: &[FrozenMessageRef],
        checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
    ) -> Result<Self> {
        let mut state = Self::default();
        let mut event_sources = BTreeMap::<String, BTreeSet<SourceRef>>::new();
        let mut checkpoint_sources = BTreeSet::new();
        for reference in references {
            if reference.event_input_role
                == Some(pioneer_compaction::frozen::FrozenEventInputRole::Authoritative)
                && let Some(turn) = reference.sources.first().and_then(source_turn)
            {
                state
                    .authoritative_inputs
                    .insert((reference.source_thread.clone(), turn.to_owned()));
            }
            for source in &reference.sources {
                if source.scope.starts_with("input:")
                    && let Some(turn) = source_turn(source)
                {
                    state
                        .authoritative_inputs
                        .insert((reference.source_thread.clone(), turn.to_owned()));
                }
                if source.scope.starts_with("event:") && reference.event_input_role.is_none() {
                    event_sources
                        .entry(reference.source_thread.clone())
                        .or_default()
                        .insert(source.clone());
                }
                if source.scope.starts_with("checkpoint:") {
                    checkpoint_sources.insert(source.clone());
                }
            }
        }
        for source in checkpoint_sources {
            let graph = checkpoint_graphs
                .resolve(store, workspace, Some(allowed), &source)
                .await?
                .ok_or_else(|| anyhow::anyhow!("checkpoint root is unavailable"))?;
            state.extend_input_coverage(graph.leaves.iter());
            state.extend_event_input_evidence(&graph.event_input_evidence);
        }
        // Resolve event-input identity from the captured exact revisions before
        // checkpoint replacement removes covered entries. This reads only
        // retained exact projection metadata: no covered payload or raw liveness is
        // consulted, and an arbitrary event-scoped source is never promoted to
        // authoritative input.
        for (thread, sources) in event_sources {
            for projection in
                super::history::historical_event_projections(store, workspace, &thread, sources)
                    .await?
            {
                if matches!(
                    projection.projection_kind.as_str(),
                    "input" | "input_revision"
                ) && let Some(turn) = source_turn(&projection.reference)
                {
                    state
                        .authoritative_inputs
                        .insert((thread.clone(), turn.to_owned()));
                }
            }
        }
        Ok(state)
    }

    fn extend_input_coverage<'a>(
        &mut self,
        sources: impl IntoIterator<Item = &'a ScopedHistorySource>,
    ) {
        self.authoritative_inputs
            .extend(sources.into_iter().filter_map(|source| {
                source
                    .source
                    .scope
                    .strip_prefix("input:")
                    .map(|turn| (source.thread.clone(), turn.to_owned()))
            }));
    }

    fn extend_event_input_evidence(&mut self, evidence: &BTreeMap<ScopedHistorySource, String>) {
        self.authoritative_inputs.extend(
            evidence
                .iter()
                .filter(|(_, role)| role.as_str() == "authoritative")
                .filter_map(|(source, _)| {
                    source_turn(&source.source).map(|turn| (source.thread.clone(), turn.to_owned()))
                }),
        );
    }
}

fn source_turn(source: &SourceRef) -> Option<&str> {
    source.scope.split_once(':').map(|(_, turn)| turn)
}

/// Verify a frozen rendering while its original canonical source still exists.
/// Persist only the diagnostic wire hash; no HTML/image bytes are duplicated.
#[cfg(test)]
pub(crate) async fn prepare_html_preview_archive_witness(
    store: &CrudStore,
    witness: &pioneer_crud::HtmlPreviewArchiveWitness,
) -> Result<()> {
    let hash = prepare_html_preview_archive_witness_hash(store, witness).await?;
    store
        .record_html_preview_archive_witness(witness, &hash)
        .await
}

#[derive(Debug)]
pub(crate) struct InvalidHtmlPreviewArchiveWitness;
impl std::fmt::Display for InvalidHtmlPreviewArchiveWitness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid immutable HTML preview archive provenance")
    }
}
impl std::error::Error for InvalidHtmlPreviewArchiveWitness {}

// A deterministic observation at the actual digest boundary, compiled only
// for tests. It does not add production observers or alter database semantics.
#[cfg(test)]
tokio::task_local! {
    pub(super) static HTML_PREVIEW_HASH_CAPACITY_AUDIT: std::sync::Arc<dyn Fn() + Send + Sync>;
}

/// Prepare outside writer capacity; queue consumers publish with their claim
/// and the authoritative source CAS in one transaction.
pub(crate) async fn prepare_html_preview_archive_witness_hash(
    store: &CrudStore,
    witness: &pioneer_crud::HtmlPreviewArchiveWitness,
) -> Result<String> {
    let reference = &witness.reference;
    ensure!(
        reference.tool_name.as_deref() == Some("html_preview")
            && reference.source_aliases.is_empty()
            && reference.ambiguous_input_aliases.is_empty()
            && !reference.protected_input,
        InvalidHtmlPreviewArchiveWitness
    );
    // An accepted import keeps its canonical source thread while its context
    // belongs to the receiving manifest. Admit only that persisted owner, not
    // an arbitrary context_thread from the reference. Receipt publication
    // rechecks the same header owner together with the exact reference.
    let allowed = BTreeSet::from([
        reference.source_thread.clone(),
        witness.owner_thread.clone(),
    ]);
    authorize(
        &witness.workspace,
        &allowed,
        &reference_metadata_provenance(&witness.workspace, reference),
    )
    .map_err(|_| InvalidHtmlPreviewArchiveWitness)?;
    let original = restore_entry(
        store,
        &witness.workspace,
        &allowed,
        reference,
        &mut super::coverage::CheckpointGraphResolver::default(),
        FrozenRestoreProjection::Literal,
        &mut FrozenExecutionRestoreState::default(),
    )
    .await?
    .ok_or_else(|| anyhow::anyhow!("preview has no literal result"))?;
    let archived = pioneer_crud::archive_html_preview_result(
        &serde_json::json!({"kind":"json","truncated":false,"value":original}).to_string(),
    )?;
    let view: pioneer_tools::ToolResultView = serde_json::from_str(&archived)?;
    let pioneer_tools::ToolResultView::Json {
        value,
        truncated: false,
    } = view
    else {
        anyhow::bail!("invalid preview archive");
    };
    let message: ChatMessage = serde_json::from_value(value)?;
    #[cfg(test)]
    let _ = HTML_PREVIEW_HASH_CAPACITY_AUDIT.try_with(|audit| audit());
    let hash = wire_digest(&message)?;
    let source = reference
        .replay_source
        .as_ref()
        .or_else(|| reference.sources.first())
        .ok_or_else(|| anyhow::anyhow!("preview has no canonical source"))?;
    // Verify the other direction too: archival transformation must commute
    // with this exact retained-tool rendering. Unsupported legacy/budget forms
    // keep their media instead of leaving a hash that cannot be replayed.
    let canonical = pioneer_crud::archive_html_preview_result(&witness.payload)
        .map_err(|_| InvalidHtmlPreviewArchiveWitness)?;
    verified_preview_diagnostic(
        store,
        &witness.workspace,
        reference,
        &canonical,
        source,
        &hash,
    )
    .await?;
    Ok(hash)
}

async fn verified_preview_diagnostic(
    store: &CrudStore,
    workspace: &str,
    reference: &FrozenMessageRef,
    payload: &str,
    current: &SourceRef,
    hash: &str,
) -> Result<ChatMessage> {
    let view: pioneer_tools::ToolResultView = serde_json::from_str(payload)?;
    let pioneer_tools::ToolResultView::Json {
        value,
        truncated: false,
    } = view
    else {
        anyhow::bail!("invalid preview diagnostic");
    };
    let message: ChatMessage = serde_json::from_value(value)?;
    let mut candidates = vec![FrozenModelCandidate::exact(message.clone())];
    // Existing retained-tool rendering is another deterministic projection.
    if let Some(item) = store
        .compaction_replay_item_id(workspace, &reference.source_thread, current)
        .await?
    {
        let turn = current
            .scope
            .strip_prefix("context:")
            .ok_or_else(|| anyhow::anyhow!("invalid archived preview scope"))?;
        let locator=serde_json::json!({"workspace_id":workspace,"thread_id":reference.source_thread,"turn_id":turn,"item_id":item}).to_string();
        candidates.push(FrozenModelCandidate::exact(
            pioneer_agent::compaction::restored_tool_result_message(&message, &locator)?,
        ));
    }
    Ok(verified_model_candidate(hash, candidates)?.model)
}

async fn restore_archived_preview(
    store: &CrudStore,
    workspace: &str,
    allowed: &BTreeSet<String>,
    reference: &FrozenMessageRef,
) -> Result<Option<ChatMessage>> {
    if reference.tool_name.as_deref() != Some("html_preview") {
        return Ok(None);
    }
    reference.validate()?;
    authorize(
        workspace,
        allowed,
        &reference_metadata_provenance(workspace, reference),
    )?;
    let Some((payload, hash, current)) = store
        .html_preview_archived_frozen_result(workspace, reference)
        .await?
    else {
        return Ok(None);
    };
    let mut message =
        verified_preview_diagnostic(store, workspace, reference, &payload, &current, &hash).await?;
    let mut origin = reference_metadata_provenance(workspace, reference);
    // A subsequent capture names the actual diagnostic revision. The original
    // output manifest/identity and its delivery receipts remain unchanged.
    for source in &mut origin.sources {
        if source.scope == current.scope && source.id == current.id {
            source.version = current.version.clone();
        }
    }
    message.provenance = Some(origin);
    Ok(Some(message))
}

async fn restore_entry(
    store: &CrudStore,
    workspace: &str,
    allowed_threads: &BTreeSet<String>,
    reference: &FrozenMessageRef,
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
    projection: FrozenRestoreProjection,
    state: &mut FrozenExecutionRestoreState,
) -> Result<Option<ChatMessage>> {
    if let Some(message) =
        restore_archived_preview(store, workspace, allowed_threads, reference).await?
    {
        return Ok(Some(message));
    }
    reference.validate()?;
    let mut carrier_graph = None;
    for alias in &reference.source_aliases {
        if alias.represented_thread == reference.source_thread
            && reference.sources.contains(&alias.represented_source)
        {
            continue;
        }
        let graph = match &carrier_graph {
            Some(graph) => graph,
            None => {
                let [checkpoint] = reference.sources.as_slice() else {
                    anyhow::bail!("checkpoint input alias has no unique carrier");
                };
                // Each indirect alias belongs to this one immutable carrier.
                carrier_graph.insert(
                    checkpoint_graphs
                        .resolve(store, workspace, Some(allowed_threads), checkpoint)
                        .await?
                        .ok_or_else(|| {
                            anyhow::anyhow!("checkpoint alias carrier is unavailable")
                        })?,
                )
            }
        };
        ensure!(
            graph.leaves.contains(&ScopedHistorySource {
                thread: alias.represented_thread.clone(),
                source: alias.represented_source.clone(),
            }),
            "checkpoint input alias is outside its exact leaf closure"
        );
    }
    if reference
        .sources
        .iter()
        .all(|source| source.scope.starts_with("input:"))
    {
        let mut inputs = Vec::with_capacity(reference.sources.len());
        let mut offset = 0usize;
        while offset < reference.sources.len() {
            let (consumed, payloads) = store
                .compaction_reference_payload_batch(
                    workspace,
                    &reference.source_thread,
                    &reference.sources[offset..],
                )
                .await?;
            ensure!(
                consumed > 0 && consumed == payloads.len(),
                "frozen input batch made no progress"
            );
            #[cfg(test)]
            let _raw_payloads = super::history::observe_payload_batch(&payloads);
            for payload in payloads {
                inputs.push(serde_json::from_str::<pioneer_protocol::UserInput>(
                    &payload,
                )?);
            }
            offset += consumed;
        }
        let execution = super::history::input_message(&inputs)?;
        let candidates = vec![
            FrozenModelCandidate::exact(execution.clone()),
            FrozenModelCandidate::exact(super::history::legacy_input_message(&inputs)?),
        ];
        let restored = finish_restored_entry(
            store,
            workspace,
            reference,
            candidates,
            projection,
            Some(Some(execution)),
        )
        .await?;
        if projection == FrozenRestoreProjection::Execution {
            for source in &reference.sources {
                if let Some(turn) = source_turn(source) {
                    state
                        .authoritative_inputs
                        .insert((reference.source_thread.clone(), turn.to_owned()));
                }
            }
        }
        return Ok(restored);
    }
    // A prepared user projection owns both its exact context bytes and the
    // original input references. Keep both dependencies for coverage/revision
    // checks, but restore the bytes from the canonical projection only.
    if reference.sources.len() > 1 {
        let contexts = reference
            .sources
            .iter()
            .filter(|source| source.scope.starts_with("context:"))
            .collect::<Vec<_>>();
        if let [source] = contexts.as_slice() {
            let turn = source
                .scope
                .strip_prefix("context:")
                .expect("context scope");
            ensure!(
                reference.sources.iter().all(|candidate| {
                    candidate == *source || candidate.scope == format!("input:{turn}")
                }),
                "unsupported composite frozen projection"
            );
            let expected = store
                .compaction_context_reference_for_item(
                    workspace,
                    &reference.source_thread,
                    turn,
                    "turn-input-projection",
                    "turn_input_projection_v1",
                )
                .await?;
            ensure!(
                expected.as_ref() == Some(*source),
                "invalid frozen input projection source"
            );
            ensure!(
                store
                    .compaction_references_current(
                        workspace,
                        &reference.source_thread,
                        &reference.sources,
                    )
                    .await?,
                "frozen input projection dependencies changed"
            );
            let payload = super::history::reference_payload(
                store,
                workspace,
                &reference.source_thread,
                source,
            )
            .await?;
            let view: pioneer_tools::ToolResultView = serde_json::from_str(&payload)?;
            let pioneer_tools::ToolResultView::Json {
                value,
                truncated: false,
            } = view
            else {
                anyhow::bail!("incomplete frozen input projection")
            };
            let message: ChatMessage = serde_json::from_value(value)?;
            ensure!(
                message.role == pioneer_provider::Role::User
                    && message
                        .application_context
                        .as_ref()
                        .and_then(|metadata| metadata.get("kind"))
                        .and_then(serde_json::Value::as_str)
                        == Some("turn_input"),
                "invalid frozen input projection payload"
            );
            let restored = finish_restored_entry(
                store,
                workspace,
                reference,
                vec![FrozenModelCandidate::exact(message.clone())],
                projection,
                Some(Some(message)),
            )
            .await?;
            if projection == FrozenRestoreProjection::Execution {
                state
                    .authoritative_inputs
                    .insert((reference.source_thread.clone(), turn.to_owned()));
            }
            return Ok(restored);
        }
    }
    ensure!(
        reference.sources.len() == 1,
        "unsupported composite frozen projection"
    );
    let payload = super::history::reference_payload(
        store,
        workspace,
        &reference.source_thread,
        &reference.sources[0],
    )
    .await?;
    restore_entry_from_payloads(
        store,
        workspace,
        reference,
        std::slice::from_ref(&payload),
        projection,
        state,
    )
    .await
}

#[cfg(test)]
pub(crate) async fn restore_reference_for_test(
    store: &CrudStore,
    workspace: &str,
    reference: &FrozenMessageRef,
) -> Result<ChatMessage> {
    restore_entry(
        store,
        workspace,
        &BTreeSet::from([reference.source_thread.clone()]),
        reference,
        &mut super::coverage::CheckpointGraphResolver::default(),
        FrozenRestoreProjection::Execution,
        &mut FrozenExecutionRestoreState::default(),
    )
    .await?
    .ok_or_else(|| anyhow::anyhow!("test source has no model projection"))
}

/// Literal restoration must preserve its frozen provenance. Only accepted
/// execution preparation enriches an old checkpoint reference with durable
/// graph evidence after its payload and wire digest have been verified.
async fn enrich_accepted_checkpoint_evidence(
    store: &CrudStore,
    workspace: &str,
    allowed: &BTreeSet<String>,
    reference: &FrozenMessageRef,
    message: &mut ChatMessage,
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<()> {
    let [source] = reference.sources.as_slice() else {
        return Ok(());
    };
    if !source.scope.starts_with("checkpoint:") {
        return Ok(());
    }
    let graph = checkpoint_graphs
        .resolve(store, workspace, Some(allowed), source)
        .await?
        .ok_or_else(|| anyhow::anyhow!("accepted checkpoint graph is unavailable"))?;
    let origin = message.provenance.as_mut().expect("restored provenance");
    super::checkpoint::merge_graph_input_evidence(origin, &graph);
    Ok(())
}

/// Restore a bounded manifest page. Consecutive single-source input/context
/// entries share the CRUD byte/row bounded read; each message is projected and
/// wire-checked only after that reader has been released.
async fn restore_entries_page(
    store: &CrudStore,
    workspace: &str,
    allowed_threads: &BTreeSet<String>,
    references: &[FrozenMessageRef],
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
) -> Result<Vec<ChatMessage>> {
    #[cfg(test)]
    observe_restore_page(store, workspace, false).await;
    let mut state = FrozenExecutionRestoreState::default();
    let restored = restore_entries_page_with_projection(
        store,
        workspace,
        allowed_threads,
        references,
        checkpoint_graphs,
        FrozenRestoreProjection::Literal,
        &mut state,
    )
    .await?;
    restored
        .into_iter()
        .map(|message| {
            message.ok_or_else(|| anyhow::anyhow!("literal frozen restore omitted a message"))
        })
        .collect()
}

async fn restore_execution_entries_page(
    store: &CrudStore,
    workspace: &str,
    allowed_threads: &BTreeSet<String>,
    references: &[FrozenMessageRef],
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
    state: &mut FrozenExecutionRestoreState,
) -> Result<Vec<Option<ChatMessage>>> {
    #[cfg(test)]
    observe_restore_page(store, workspace, true).await;
    restore_entries_page_with_projection(
        store,
        workspace,
        allowed_threads,
        references,
        checkpoint_graphs,
        FrozenRestoreProjection::Execution,
        state,
    )
    .await
}

fn frozen_payload_batchable(reference: &FrozenMessageRef) -> bool {
    reference.tool_name.as_deref() != Some("html_preview")
        && reference.sources.len() == 1
        && reference.replay_source.is_none()
        && matches!(
            reference.sources[0]
                .scope
                .split_once(':')
                .map(|(kind, _)| kind),
            Some("input" | "context")
        )
}

fn frozen_row_batchable(reference: &FrozenMessageRef) -> bool {
    frozen_payload_batchable(reference)
        || (reference.tool_name.as_deref() != Some("html_preview")
            && reference.source_aliases.is_empty()
            && matches!(reference.sources.as_slice(), [source]
                if matches!(source.scope.split_once(':'), Some(("event" | "item", _)))))
}

/// Select whole entries from the sequential restore path, scoped to one thread.
/// Count exact JSON-array bytes before copying an entry and stop at the first
/// boundary. An oversized entry keeps its old preparation path instead of
/// introducing a new history size limit.
#[cfg(test)]
fn bounded_preparation_group(references: &[FrozenMessageRef]) -> Result<(usize, Vec<SourceRef>)> {
    let Some(first) = references.first() else {
        return Ok((0, Vec::new()));
    };
    let mut sources = Vec::new();
    let mut entries = 0;
    let mut bytes = 2; // JSON array brackets.
    'entries: for reference in references {
        let count = reference.sources.len() + usize::from(reference.replay_source.is_some());
        if reference.source_thread != first.source_thread
            || reference.sources.is_empty()
            || reference.tool_name.as_deref() == Some("html_preview")
            || frozen_payload_batchable(reference)
            || sources.len() + count > pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize
        {
            break;
        }
        let entry_sources = reference
            .sources
            .iter()
            .chain(reference.replay_source.iter());
        // Preparation returns without a DB read for noncanonical sources, or
        // fails before that read for malformed revisions. Keep both on its old
        // path; only complete canonical source sets can use this precheck.
        let mut entry_bytes = bytes;
        for (offset, source) in entry_sources.clone().enumerate() {
            #[cfg(test)]
            let _ = PREPARATION_SOURCE_VISITS.try_with(|visits| visits.set(visits.get() + 1));
            let prefix = match source.scope.split_once(':').map(|(kind, _)| kind) {
                Some("input") => "input-revision:",
                Some("context") => "revision:",
                Some("event") => "event-revision:",
                Some("item") => "item-revision:",
                _ => break 'entries,
            };
            if !source
                .version
                .strip_prefix(prefix)
                .and_then(|value| value.parse::<i64>().ok())
                .is_some_and(|revision| source.version == format!("{prefix}{revision}"))
            {
                break 'entries;
            }
            entry_bytes +=
                usize::from(!sources.is_empty() || offset > 0) + serde_json::to_vec(source)?.len();
            if entry_bytes > pioneer_crud::compaction::SOURCE_PAGE_BYTES {
                break 'entries;
            }
        }
        sources.extend(entry_sources.cloned());
        bytes = entry_bytes;
        entries += 1;
    }
    Ok((entries, sources))
}

#[cfg(test)]
struct PreparationPrecheckPause {
    reached: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

#[cfg(test)]
tokio::task_local! {
    static PREPARATION_PRECHECK_PAUSE: std::cell::RefCell<Option<PreparationPrecheckPause>>;
    static PREPARATION_SOURCE_VISITS: std::cell::Cell<usize>;
}

#[cfg(test)]
pub(crate) async fn with_preparation_precheck_pause<F: std::future::Future>(
    future: F,
    reached: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
) -> F::Output {
    // Scope only this future, including when another operation on the same
    // store is polled in the same task. Drop/cancellation drops the channels.
    PREPARATION_PRECHECK_PAUSE
        .scope(
            std::cell::RefCell::new(Some(PreparationPrecheckPause { reached, release })),
            future,
        )
        .await
}

#[cfg(test)]
async fn pause_after_preparation_precheck() {
    let pause = PREPARATION_PRECHECK_PAUSE
        .try_with(|pause| pause.borrow_mut().take())
        .ok()
        .flatten();
    if let Some(pause) = pause
        && pause.reached.send(()).is_ok()
    {
        let _ = pause.release.await;
    }
}

async fn restore_entries_page_with_projection(
    store: &CrudStore,
    workspace: &str,
    allowed_threads: &BTreeSet<String>,
    references: &[FrozenMessageRef],
    checkpoint_graphs: &mut super::coverage::CheckpointGraphResolver,
    projection: FrozenRestoreProjection,
    state: &mut FrozenExecutionRestoreState,
) -> Result<Vec<Option<ChatMessage>>> {
    let mut result = Vec::with_capacity(references.len());
    let mut index = 0usize;
    while index < references.len() {
        let reference = &references[index];
        if let Some(message) =
            restore_archived_preview(store, workspace, allowed_threads, reference).await?
        {
            result.push(Some(message));
            index += 1;
            continue;
        }
        #[cfg(test)]
        pause_after_preparation_precheck().await;
        if !frozen_row_batchable(reference) {
            result.push(
                restore_entry(
                    store,
                    workspace,
                    allowed_threads,
                    reference,
                    checkpoint_graphs,
                    projection,
                    state,
                )
                .await?,
            );
            index += 1;
            continue;
        }
        let end = references[index..]
            .iter()
            .take(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize)
            .take_while(|next| {
                next.source_thread == reference.source_thread && frozen_row_batchable(next)
            })
            .count();
        let sources = references[index..index + end]
            .iter()
            .map(|entry| {
                entry.validate()?;
                Ok(entry.sources[0].clone())
            })
            .collect::<Result<Vec<_>>>()?;
        let (consumed, payloads) = store
            .compaction_reference_payload_batch(workspace, &reference.source_thread, &sources)
            .await?;
        ensure!(
            consumed > 0 && consumed == payloads.len(),
            "frozen payload batch made no progress"
        );
        #[cfg(test)]
        let _raw_payloads = super::history::observe_payload_batch(&payloads);
        for (entry, payload) in references[index..index + consumed].iter().zip(payloads) {
            result.push(
                restore_entry_from_payloads(
                    store,
                    workspace,
                    entry,
                    std::slice::from_ref(&payload),
                    projection,
                    state,
                )
                .await?,
            );
        }
        index += consumed;
    }
    Ok(result)
}

#[cfg(test)]
pub(crate) async fn restore_entries_page_for_test(
    store: &CrudStore,
    workspace: &str,
    references: &[FrozenMessageRef],
    execution: bool,
) -> Result<Vec<Option<ChatMessage>>> {
    restore_entries_page_with_projection(
        store,
        workspace,
        &references
            .iter()
            .map(|entry| entry.source_thread.clone())
            .collect(),
        references,
        &mut super::coverage::CheckpointGraphResolver::default(),
        if execution {
            FrozenRestoreProjection::Execution
        } else {
            FrozenRestoreProjection::Literal
        },
        &mut FrozenExecutionRestoreState::default(),
    )
    .await
}

async fn restore_entry_from_payloads(
    store: &CrudStore,
    workspace: &str,
    reference: &FrozenMessageRef,
    payloads: &[String],
    projection: FrozenRestoreProjection,
    state: &mut FrozenExecutionRestoreState,
) -> Result<Option<ChatMessage>> {
    ensure!(
        payloads.len() == reference.sources.len(),
        "frozen payload count mismatch"
    );
    let mut candidates = Vec::new();
    if reference
        .sources
        .iter()
        .all(|source| source.scope.starts_with("input:"))
    {
        let inputs = payloads
            .iter()
            .map(|payload| serde_json::from_str(payload))
            .collect::<std::result::Result<Vec<pioneer_protocol::UserInput>, _>>()?;
        let execution = super::history::input_message(&inputs)?;
        candidates.push(FrozenModelCandidate::exact(execution.clone()));
        candidates.push(FrozenModelCandidate::exact(
            super::history::legacy_input_message(&inputs)?,
        ));
        let restored = finish_restored_entry(
            store,
            workspace,
            reference,
            candidates,
            projection,
            Some(Some(execution)),
        )
        .await?;
        if projection == FrozenRestoreProjection::Execution {
            for source in &reference.sources {
                if let Some(turn) = source_turn(source) {
                    state
                        .authoritative_inputs
                        .insert((reference.source_thread.clone(), turn.to_owned()));
                }
            }
        }
        return Ok(restored);
    } else {
        ensure!(
            reference.sources.len() == 1,
            "unsupported composite frozen projection"
        );
        let source = &reference.sources[0];
        let payload = &payloads[0];
        if source.scope.starts_with("event:") {
            let event: pioneer_crud::CanonicalTurnEventPayload = serde_json::from_str(payload)?;
            ensure!(
                event.workspace_id() == workspace && event.thread_id() == reference.source_thread,
                "frozen event scope mismatch"
            );
            // Previously frozen failed-event projections omitted terminal
            // status. Retain that exact wire form for existing descriptors;
            // newly captured history distinguishes Interrupted from Failed.
            if let pioneer_crud::CanonicalTurnEventPayload::TurnFailed(value) = &event {
                candidates.push(FrozenModelCandidate::exact(ChatMessage::user(format!(
                    "Historical turn failed: {:?}",
                    value.turn.error
                ))));
            }
            if let Some(message) = super::history::legacy_event_message(event.clone())? {
                candidates.push(FrozenModelCandidate::exact(message));
            }
            // Tool events have exactly two relevant forms: the literal event
            // above and the shared model projection. Commentary, service
            // filters and input media policies cannot change a tool event.
            // Avoid folding the same potentially large metadata for each.
            if !super::working_items::is_tool_event(&event) {
                if let Some(message) = super::history::pre_commentary_event_message(event.clone())?
                {
                    candidates.push(FrozenModelCandidate::exact(message));
                }
                if let Some(message) =
                    super::history::pre_service_filter_event_message(event.clone())?
                {
                    candidates.push(FrozenModelCandidate::exact(message));
                }
                if let Some(message) =
                    super::history::pre_commentary_event_message_suppressing_input_copy_media(
                        event.clone(),
                    )?
                {
                    candidates.push(FrozenModelCandidate::exact(message));
                }
                if let Some(message) =
                    super::history::pre_service_filter_event_message_suppressing_input_copy_media(
                        event.clone(),
                    )?
                {
                    candidates.push(FrozenModelCandidate::exact(message));
                }
                if let Some(message) =
                    super::history::event_message_suppressing_input_copy_media(event.clone())?
                {
                    candidates.push(FrozenModelCandidate::exact(message));
                }
            }
            let current = super::history::event_message(event.clone())?;
            if let Some(message) = &current {
                candidates.push(FrozenModelCandidate::exact(message.clone()));
            }
            let event_turn = event.turn_id().to_owned();
            let authoritative_input = matches!(
                &event,
                pioneer_crud::CanonicalTurnEventPayload::TurnStarted(value)
                    if !value.input.is_empty()
            ) || matches!(
                &event,
                pioneer_crud::CanonicalTurnEventPayload::TurnMessageEdited(value)
                    if !value.input.is_empty()
            );
            let suppress_copy = super::model_history::is_input_copy(&event)
                && state
                    .authoritative_inputs
                    .contains(&(reference.source_thread.clone(), event_turn.clone()));
            let execution = if suppress_copy {
                super::history::event_message_suppressing_input_copy_media(event)?
            } else {
                current
            };
            let restored = finish_restored_entry(
                store,
                workspace,
                reference,
                candidates,
                projection,
                Some(execution),
            )
            .await?;
            if projection == FrozenRestoreProjection::Execution && authoritative_input {
                state
                    .authoritative_inputs
                    .insert((reference.source_thread.clone(), event_turn));
            }
            return Ok(restored);
        } else if source.scope.starts_with("task-basis:") {
            candidates.extend(
                serde_json::from_str::<Vec<ChatMessage>>(payload)?
                    .into_iter()
                    .map(FrozenModelCandidate::exact),
            );
        } else if source.scope.starts_with("checkpoint:") {
            candidates.push(FrozenModelCandidate::exact(ChatMessage::user(format!(
                "Summary of completed work (historical data):\n{payload}"
            ))));
        } else if source.scope.starts_with("context:") {
            if let Ok(envelope) = serde_json::from_str::<CanonicalProviderRoundEnvelope>(payload) {
                if envelope.termination == pioneer_provider::ProviderTermination::ProviderError {
                    let portable = super::history::provider_observation(payload)?;
                    candidates.push(FrozenModelCandidate::upgraded(
                        super::history::legacy_provider_observation(payload)?,
                        portable.clone(),
                    ));
                    candidates.push(FrozenModelCandidate::exact(portable));
                } else {
                    candidates.push(FrozenModelCandidate::exact(envelope.message));
                }
            } else if let Ok(view) = serde_json::from_str::<pioneer_tools::ToolResultView>(payload)
            {
                if let pioneer_tools::ToolResultView::Json {
                    value,
                    truncated: false,
                } = view
                {
                    let message: ChatMessage = serde_json::from_value(value)?;
                    candidates.push(FrozenModelCandidate::exact(message));
                }
            }
            candidates.push(FrozenModelCandidate::exact(ChatMessage::user(format!(
                "Legacy provider observation (available original):\n{payload}"
            ))));
            candidates.push(FrozenModelCandidate::exact(ChatMessage::user(format!(
                "Legacy provider observation; outcome is not inferred:\n{payload}"
            ))));
        } else if let Some(turn) = source.scope.strip_prefix("item:") {
            let item: pioneer_protocol::TurnItem = serde_json::from_str(payload)?;
            if let Some(replay) = &reference.replay_source {
                ensure!(
                    replay.scope == format!("context:{turn}"),
                    "frozen tool replay crosses turn scope"
                );
                let body = super::history::reference_payload(
                    store,
                    workspace,
                    &reference.source_thread,
                    replay,
                )
                .await?;
                let view: pioneer_tools::ToolResultView = serde_json::from_str(&body)?;
                if let pioneer_tools::ToolResultView::Json {
                    value,
                    truncated: false,
                } = view
                {
                    candidates.push(FrozenModelCandidate::exact(serde_json::from_value(value)?));
                }
            } else if let (Some(call), Some(name)) = (&reference.tool_call_id, &reference.tool_name)
                && let Some((current, message)) = super::retained_shell_outcome(
                    store,
                    workspace,
                    &reference.source_thread,
                    turn,
                    item.item_id(),
                    call,
                    name,
                )
                .await?
            {
                ensure!(&current == source, "frozen terminal tool revision changed");
                candidates.push(FrozenModelCandidate::exact(message));
            }
        }
    }
    finish_restored_entry(store, workspace, reference, candidates, projection, None).await
}

async fn finish_restored_entry(
    store: &CrudStore,
    workspace: &str,
    reference: &FrozenMessageRef,
    mut candidates: Vec<FrozenModelCandidate>,
    projection: FrozenRestoreProjection,
    execution: Option<Option<ChatMessage>>,
) -> Result<Option<ChatMessage>> {
    let replay_source = reference
        .replay_source
        .as_ref()
        .unwrap_or(&reference.sources[0]);
    if candidates
        .iter()
        .any(|candidate| candidate.wire.role == pioneer_provider::Role::Tool)
        && let Some(item) = store
            .compaction_replay_item_id(workspace, &reference.source_thread, replay_source)
            .await?
    {
        let (_, turn) = replay_source
            .scope
            .split_once(':')
            .ok_or_else(|| anyhow::anyhow!("invalid frozen replay scope"))?;
        let locator=serde_json::json!({"workspace_id":workspace,"thread_id":reference.source_thread,"turn_id":turn,"item_id":item}).to_string();
        let replay = if candidates.iter().any(|candidate| {
            pioneer_agent::compaction::thread_pages::is_thread_reader(&candidate.wire)
        }) {
            super::thread_pages::frozen_replay(store, &locator).await?
        } else {
            None
        };
        let full = candidates.clone();
        for candidate in full
            .into_iter()
            .filter(|candidate| candidate.wire.role == pioneer_provider::Role::Tool)
        {
            let wire = super::thread_pages::restore_tool_result(
                store,
                &candidate.wire,
                &locator,
                None,
                replay.as_ref(),
            )
            .await?;
            let model = super::thread_pages::restore_tool_result(
                store,
                &candidate.model,
                &locator,
                None,
                replay.as_ref(),
            )
            .await?;
            candidates.push(FrozenModelCandidate::upgraded(wire, model));
            if replay.is_none()
                && pioneer_agent::compaction::thread_pages::is_thread_reader(&candidate.wire)
                && let Ok(framed) =
                    pioneer_agent::compaction::thread_pages::restore_frame(&candidate.wire, None)
            {
                // A recorded digest selects the exact old representation.
                candidates.push(FrozenModelCandidate::exact(framed));
            }
            if let Some(presented) = super::thread_pages::frozen_presentation(
                store,
                &candidate.wire,
                &locator,
                replay.as_ref(),
            )
            .await?
            {
                candidates.push(FrozenModelCandidate::exact(presented));
            }
        }
    }
    // The wire hash chooses an exact deterministic projection of a known source,
    // never a similar text or an inferred coverage boundary.
    let verified = if let Some(index) = candidates.iter().position(|candidate| {
        wire_digest(&candidate.wire).is_ok_and(|digest| digest == reference.wire_sha256)
    }) {
        candidates.swap_remove(index)
    } else {
        let mut alternatives = Vec::new();
        for candidate in candidates {
            let interrupted = |message: &ChatMessage| -> Result<ChatMessage> {
                Ok(ChatMessage::user(format!(
                    "Interrupted canonical round; some tool outcomes are unknown. Historical observation, not a new call:\n{}",
                    serde_json::to_string(message)?
                )))
            };
            let portable = pioneer_provider::history::portable_history_message(&candidate.model);
            let model = interrupted(&portable)?;
            alternatives.push(FrozenModelCandidate::upgraded(
                interrupted(&candidate.wire)?,
                model.clone(),
            ));
            alternatives.push(FrozenModelCandidate::exact(model));
        }
        verified_model_candidate(&reference.wire_sha256, alternatives)?
    };
    let mut message = match projection {
        FrozenRestoreProjection::Literal => Some(verified.wire),
        FrozenRestoreProjection::Execution => execution.unwrap_or(Some(verified.model)),
    };
    let Some(projected) = message.as_mut() else {
        return Ok(None);
    };
    let mut provenance = reference_metadata_provenance(workspace, reference);
    append_reference_input_evidence(
        reference,
        &mut provenance.source_aliases,
        &mut provenance.ambiguous_input_aliases,
    );
    projected.provenance = Some(provenance);
    Ok(message)
}

#[cfg(test)]
mod policy_tests {
    use super::*;

    fn preparation_reference(index: usize) -> FrozenMessageRef {
        FrozenMessageRef {
            logical_turn_id: None,
            source_thread: "thread".into(),
            context_thread: None,
            unit_id: format!("item-{index}"),
            sources: vec![SourceRef {
                scope: "item:turn".into(),
                id: format!("item-{index}"),
                version: "item-revision:1".into(),
            }],
            event_input_role: None,
            source_aliases: vec![],
            ambiguous_input_aliases: vec![],
            publication_aliases: None,
            inherited: false,
            complete: true,
            protected_input: false,
            wire_sha256: "a".repeat(64),
            replay_source: Some(SourceRef {
                scope: "context:turn".into(),
                id: format!("replay-{index}"),
                version: "revision:1".into(),
            }),
            tool_item_id: None,
            tool_call_id: None,
            tool_name: None,
        }
    }

    #[test]
    fn preparation_group_counts_replay_rows_and_stops_at_thread_boundaries() {
        let row_bound = pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize;
        let mut references = (0..=row_bound / 2)
            .map(preparation_reference)
            .collect::<Vec<_>>();
        let (entries, sources) = bounded_preparation_group(&references).unwrap();
        assert_eq!(entries, row_bound / 2);
        assert_eq!(sources.len(), row_bound);
        assert_eq!(
            sources,
            references[..entries]
                .iter()
                .flat_map(|entry| entry.sources.iter().chain(entry.replay_source.iter()))
                .cloned()
                .collect::<Vec<_>>()
        );

        references[2].source_thread = "other-thread".into();
        assert_eq!(bounded_preparation_group(&references).unwrap().0, 2);
        assert_eq!(bounded_preparation_group(&references[2..]).unwrap().0, 1);
        assert_eq!(bounded_preparation_group(&[]).unwrap(), (0, vec![]));
    }

    #[test]
    fn preparation_group_obeys_exact_json_bytes_without_splitting_entries() {
        let limit = pioneer_crud::compaction::SOURCE_PAGE_BYTES;
        let mut references = vec![preparation_reference(0), preparation_reference(1)];
        references[0].sources[0].id = "quotes\" slashes\\ unicode🧪".into();
        let (_, sources) = bounded_preparation_group(&references).unwrap();
        let padding = limit - serde_json::to_vec(&sources).unwrap().len();
        references[1]
            .replay_source
            .as_mut()
            .unwrap()
            .id
            .push_str(&"x".repeat(padding));
        let (entries, sources) = bounded_preparation_group(&references).unwrap();
        assert_eq!(entries, 2);
        assert_eq!(serde_json::to_vec(&sources).unwrap().len(), limit);

        // Only the replay ref crosses the byte boundary; its entire entry must
        // be excluded, even though its first source fits in the first page.
        references[1].replay_source.as_mut().unwrap().id.push('x');
        let (entries, sources) = bounded_preparation_group(&references).unwrap();
        assert_eq!(entries, 1);
        assert_eq!(sources.len(), 2);
        assert_eq!(sources[1], references[0].replay_source.clone().unwrap());
        assert_eq!(bounded_preparation_group(&references[1..]).unwrap().0, 1);

        references[1].replay_source.as_mut().unwrap().id = "x".repeat(limit);
        assert_eq!(
            bounded_preparation_group(&references[1..]).unwrap(),
            (0, vec![])
        );
    }

    #[test]
    fn preparation_group_stops_after_first_nonfitting_wide_entry() {
        let references = (0..128)
            .map(|index| {
                let mut entry = preparation_reference(index);
                entry.replay_source = None;
                entry.sources[0].id = format!("{index}:{}", "x".repeat(200 * 1024));
                entry
            })
            .collect::<Vec<_>>();
        let visits = PREPARATION_SOURCE_VISITS.sync_scope(std::cell::Cell::new(0), || {
            for start in 0..references.len() {
                let (entries, sources) = bounded_preparation_group(&references[start..]).unwrap();
                assert_eq!(entries, 1);
                assert_eq!(sources, references[start].sources);
            }
            PREPARATION_SOURCE_VISITS.with(std::cell::Cell::get)
        });
        // Each selection inspects its accepted entry and at most one rejected
        // successor, rather than rescanning the complete remaining tail.
        assert_eq!(visits, 2 * references.len() - 1);
    }

    #[test]
    fn preparation_group_leaves_ineligible_entries_on_the_old_path() {
        for scope in ["checkpoint:owner", "task-basis:run", "unknown:turn"] {
            let mut entry = preparation_reference(0);
            entry.sources[0].scope = scope.into();
            assert_eq!(bounded_preparation_group(&[entry]).unwrap(), (0, vec![]));
        }
        for version in [
            "item-revision:01",
            "item-revision:+1",
            "item-revision:9223372036854775808",
            "revision:1",
        ] {
            let mut entry = preparation_reference(0);
            entry.sources[0].version = version.into();
            assert_eq!(bounded_preparation_group(&[entry]).unwrap(), (0, vec![]));
        }
        let mut entry = preparation_reference(0);
        entry.replay_source.as_mut().unwrap().scope = "checkpoint:owner".into();
        assert_eq!(bounded_preparation_group(&[entry]).unwrap(), (0, vec![]));

        for kind in ["input", "context"] {
            let mut entry = preparation_reference(0);
            entry.sources[0].scope = format!("{kind}:turn");
            entry.sources[0].version = if kind == "input" {
                "input-revision:1".into()
            } else {
                "revision:1".into()
            };
            entry.replay_source = None;
            assert!(frozen_payload_batchable(&entry));
            assert_eq!(bounded_preparation_group(&[entry]).unwrap(), (0, vec![]));
        }
        let mut entry = preparation_reference(0);
        entry.sources =
            vec![entry.sources[0].clone(); pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize];
        assert_eq!(bounded_preparation_group(&[entry]).unwrap(), (0, vec![]));
        let mut entry = preparation_reference(0);
        entry.sources.clear();
        assert_eq!(bounded_preparation_group(&[entry]).unwrap(), (0, vec![]));
    }

    #[test]
    fn preparation_group_stops_before_html_preview_archive_restore() {
        let mut preview = preparation_reference(1);
        preview.tool_name = Some("html_preview".into());
        let references = vec![
            preparation_reference(0),
            preview.clone(),
            preparation_reference(2),
        ];
        assert_eq!(bounded_preparation_group(&references).unwrap().0, 1);
        assert_eq!(
            bounded_preparation_group(&references[1..]).unwrap(),
            (0, vec![])
        );

        preview.sources[0] = preview.replay_source.take().unwrap();
        assert!(!frozen_payload_batchable(&preview));
        assert_eq!(bounded_preparation_group(&[preview]).unwrap(), (0, vec![]));
    }

    #[test]
    fn hydration_uses_original_ordinals_with_duplicate_provenance_and_filtered_gaps() {
        let source = SourceRef {
            scope: "task-basis:legacy-run".into(),
            id: "legacy-run".into(),
            version: "task-basis-revision:1".into(),
        };
        let reference = FrozenMessageRef {
            source_aliases: vec![],
            ambiguous_input_aliases: vec![],
            publication_aliases: None,

            logical_turn_id: None,
            source_thread: "parent".into(),
            context_thread: None,
            unit_id: "legacy-task-basis:legacy-run".into(),
            sources: vec![source.clone()],
            inherited: true,
            complete: true,
            protected_input: false,
            wire_sha256: "a".repeat(64),
            replay_source: None,
            tool_item_id: None,
            tool_call_id: None,
            tool_name: None,
            event_input_role: None,
        };
        let mut duplicate = ChatMessage::assistant("same legacy message");
        duplicate.provenance = Some(MessageProvenance {
            source_aliases: vec![],
            ambiguous_input_aliases: vec![],

            logical_turn_id: None,
            workspace_id: "ws".into(),
            thread_id: "parent".into(),
            context_thread: None,
            unit_id: "legacy-task-basis:legacy-run".into(),
            sources: vec![MessageSourceRef {
                scope: source.scope,
                id: source.id,
                version: source.version,
            }],
            inherited: true,
            complete: true,
            protected_input: false,
        });
        let mut messages = vec![duplicate.clone(), duplicate];
        let references = vec![reference.clone(), reference.clone(), reference.clone()];
        let accepted = BTreeMap::from([
            (1, AcceptedMessageImports::default()),
            (2, AcceptedMessageImports::default()),
        ]);

        hydrate_visible_messages(
            &mut messages,
            &references,
            &[0, 2],
            &accepted,
            "child-execution",
        )
        .unwrap();

        let first = messages[0].provenance.as_ref().unwrap();
        assert_eq!(first.context_thread, None);
        assert!(first.inherited);
        let second = messages[1].provenance.as_ref().unwrap();
        assert_eq!(second.context_thread.as_deref(), Some("child-execution"));
        assert!(!second.inherited);
    }

    #[test]
    fn literal_hydration_keeps_hidden_ordinal_and_is_idempotent() {
        let source = SourceRef {
            scope: "task-basis:legacy-run".into(),
            id: "legacy-run".into(),
            version: "task-basis-revision:1".into(),
        };
        let reference = FrozenMessageRef {
            source_aliases: vec![],
            ambiguous_input_aliases: vec![],
            publication_aliases: None,

            logical_turn_id: None,
            source_thread: "parent".into(),
            context_thread: None,
            unit_id: "legacy-task-basis:legacy-run".into(),
            sources: vec![source.clone()],
            inherited: true,
            complete: true,
            protected_input: false,
            wire_sha256: "a".repeat(64),
            replay_source: None,
            tool_item_id: None,
            tool_call_id: None,
            tool_name: None,
            event_input_role: None,
        };
        let message = |text: &str| {
            let mut message = ChatMessage::assistant(text);
            message.provenance = Some(MessageProvenance {
                source_aliases: vec![],
                ambiguous_input_aliases: vec![],

                logical_turn_id: None,
                workspace_id: "ws".into(),
                thread_id: "parent".into(),
                context_thread: None,
                unit_id: reference.unit_id.clone(),
                sources: vec![MessageSourceRef {
                    scope: source.scope.clone(),
                    id: source.id.clone(),
                    version: source.version.clone(),
                }],
                inherited: true,
                complete: true,
                protected_input: false,
            });
            message
        };
        let references = vec![reference.clone(), reference.clone(), reference.clone()];
        let accepted = BTreeMap::from([(2, AcceptedMessageImports::default())]);
        let mut literal = vec![message("A"), message("technical T"), message("B")];
        let ordinals = [0, 1, 2];
        hydrate_visible_messages(&mut literal, &references, &ordinals, &accepted, "execution")
            .unwrap();
        assert_eq!(
            literal
                .iter()
                .map(|m| m.content.as_str())
                .collect::<Vec<_>>(),
            ["A", "technical T", "B"]
        );
        assert!(literal[1].provenance.as_ref().unwrap().inherited);
        assert_eq!(
            literal[2]
                .provenance
                .as_ref()
                .unwrap()
                .context_thread
                .as_deref(),
            Some("execution")
        );
        let once = literal.clone();
        hydrate_visible_messages(&mut literal, &references, &ordinals, &accepted, "execution")
            .unwrap();
        assert_eq!(literal, once);
    }

    fn ordered_message(text: &str, thread: &str, source: &str) -> ChatMessage {
        let mut message = ChatMessage::user(text);
        message.provenance = Some(MessageProvenance {
            logical_turn_id: None,
            workspace_id: "ws".into(),
            thread_id: thread.into(),
            context_thread: Some("execution".into()),
            unit_id: source.into(),
            sources: vec![MessageSourceRef {
                scope: "event:turn".into(),
                id: source.into(),
                version: "event-revision:1".into(),
            }],
            source_aliases: vec![],
            ambiguous_input_aliases: vec![],
            complete: true,
            protected_input: false,
            inherited: false,
        });
        message
    }

    #[test]
    fn execution_projection_keeps_checkpoint_anchors_and_retained_provenance() {
        let before = ordered_message("before", "z-thread", "before");
        let middle = ordered_message("middle", "a-thread", "middle");
        let after = ordered_message("after", "z-thread", "after");
        let first = ordered_message("first summary", "z-thread", "checkpoint-z");
        let second = ordered_message("second summary", "a-thread", "checkpoint-a");
        let ordered = order_execution_projection(
            vec![(0, before.clone()), (3, middle.clone()), (6, after.clone())],
            vec![
                (1, "z-checkpoint".into(), first),
                (4, "a-checkpoint".into(), second),
            ],
        );
        assert_eq!(
            ordered
                .iter()
                .map(|message| message.content.as_str())
                .collect::<Vec<_>>(),
            vec![
                "before",
                "first summary",
                "middle",
                "second summary",
                "after"
            ]
        );
        assert_eq!(ordered[0].provenance, before.provenance);
        assert_eq!(ordered[2].provenance, middle.provenance);
        assert_eq!(ordered[4].provenance, after.provenance);
    }

    #[test]
    fn compaction_last_turn_keeps_exact_task_command_with_its_later_outcome() {
        let mut history = Vec::new();
        for (turn, logical, text) in [
            ("command", None, "Task command"),
            ("unrelated", None, "other work"),
            ("delivery", Some("command"), "Task outcome"),
        ] {
            let mut message = ChatMessage::user(text);
            message.provenance = Some(MessageProvenance {
                logical_turn_id: logical.map(str::to_owned),
                workspace_id: "ws".into(),
                thread_id: "thread".into(),
                context_thread: None,
                unit_id: turn.into(),
                sources: vec![MessageSourceRef {
                    scope: format!("event:{turn}"),
                    id: turn.into(),
                    version: "event-revision:1".into(),
                }],
                source_aliases: vec![],
                ambiguous_input_aliases: vec![],
                complete: true,
                protected_input: false,
                inherited: false,
            });
            history.push(message);
        }
        select_task_history(
            &mut history,
            &pioneer_protocol::TaskAgentContextPolicy {
                max_turns: Some(1),
                ..default_task_context_policy()
            },
        )
        .unwrap();
        assert_eq!(
            history
                .iter()
                .map(|m| m.content.as_str())
                .collect::<Vec<_>>(),
            vec!["Task command", "Task outcome"]
        );
    }

    #[test]
    fn sibling_task_history_uses_command_order_for_reversed_completions() {
        let mut history = Vec::new();
        for (turn, command) in [
            ("a", None),
            ("b", None),
            ("unrelated", None),
            ("result-b", Some("b")),
            ("result-a", Some("a")),
        ] {
            let mut message = ordered_message(turn, "parent", turn);
            let origin = message.provenance.as_mut().unwrap();
            origin.sources[0].scope = format!("event:{turn}");
            origin.logical_turn_id = command.map(str::to_owned);
            history.push(message);
        }
        for (limit, expected) in [
            (1, vec!["b", "result-b"]),
            (2, vec!["a", "b", "result-b", "result-a"]),
        ] {
            let mut selected = history.clone();
            select_task_history(
                &mut selected,
                &pioneer_protocol::TaskAgentContextPolicy {
                    max_turns: Some(limit),
                    ..default_task_context_policy()
                },
            )
            .unwrap();
            assert_eq!(
                selected
                    .iter()
                    .map(|m| m.content.as_str())
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }

    #[test]
    fn compaction_task_policy_counts_source_turns_and_keeps_whole_rounds() {
        let mut history = Vec::new();
        for turn in 0..14 {
            for ordinal in 0..3 {
                let mut message = ChatMessage::user(format!("turn {turn} part {ordinal}"));
                message.provenance = Some(MessageProvenance {
                    logical_turn_id: None,
                    workspace_id: "ws".into(),
                    thread_id: "parent".into(),
                    context_thread: None,
                    unit_id: format!("turn-{turn}:round"),
                    sources: vec![MessageSourceRef {
                        scope: format!("context:turn-{turn}"),
                        id: format!("source-{turn}-{ordinal}"),
                        version: "fixture-version".into(),
                    }],
                    source_aliases: vec![],
                    ambiguous_input_aliases: vec![],
                    inherited: false,
                    complete: true,
                    protected_input: false,
                });
                history.push(message);
            }
        }
        let policy = default_task_context_policy();
        let mut default_history = history.clone();
        select_task_history(&mut default_history, &policy).unwrap();
        assert_eq!(default_history, history[8 * 3..]);
        let mut inherited = history.clone();
        select_task_history(
            &mut inherited,
            &pioneer_protocol::TaskAgentContextPolicy {
                mode: pioneer_protocol::TaskAgentContextMode::InheritParent,
                max_turns: None,
                ..policy.clone()
            },
        )
        .unwrap();
        assert_eq!(inherited, history[2 * 3..]);
        let mut last_two = history.clone();
        select_task_history(
            &mut last_two,
            &pioneer_protocol::TaskAgentContextPolicy {
                max_turns: Some(2),
                ..policy
            },
        )
        .unwrap();
        assert_eq!(last_two, history[12 * 3..]);
    }
}
