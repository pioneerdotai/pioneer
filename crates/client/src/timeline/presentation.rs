//! Immutable, revision-scoped timeline output. Only the thread registry accepts projections.

use super::{
    rows::{TimelineRow, TimelineRowKind},
    semantic::{SemanticTimelineRowId, SemanticTimelineRowKind, SemanticTimelineRows},
    semantic_render::render_semantic_timeline_rows,
};
use crate::threads::registry::ThreadDomainSnapshot;
use crate::{
    cli_runtime::approvals::{CLIRuntimePendingRequestEntry, PendingRequest},
    conversation::{ConversationViewState, ItemView},
};
use pioneer_protocol::TurnWorkState;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RowId(String);
impl RowId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimelinePendingRequestRow {
    #[serde(skip)]
    #[cfg_attr(any(feature = "schema", test), schemars(skip))]
    pub markdown: Option<Arc<super::markdown::MarkdownPresentation>>,
    pub key: String,
    pub request: PendingRequest,
    pub author: Option<pioneer_protocol::TurnAuthorSnapshot>,
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TimelineRenderRow {
    Timeline(TimelineRow),
    PendingRequest(TimelinePendingRequestRow),
}
impl TimelineRenderRow {
    pub fn key(&self) -> &str {
        match self {
            Self::Timeline(row) => &row.key,
            Self::PendingRequest(row) => &row.key,
        }
    }
}

/// A self-contained row. Positional indexes in the value are local to this row.
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimelineRowSnapshot {
    id: RowId,
    revision: u64,
    content_revision: u64,
    metadata_revision: u64,
    value: TimelineRenderRow,
    // Live turn metadata can arrive before the corresponding user message.
    #[serde(skip)]
    #[cfg_attr(any(feature = "schema", test), schemars(skip))]
    running_media: Option<pioneer_protocol::ThreadMode>,
    item: Option<ItemView>,
    content: Option<super::item_presentation::TimelineItemPresentation>,
    turn_id: Option<String>,
    anchor_item_id: Option<String>,
    semantic_id: Option<SemanticTimelineRowId>,
}
impl TimelineRowSnapshot {
    pub fn id(&self) -> &RowId {
        &self.id
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub fn metadata_revision(&self) -> u64 {
        self.metadata_revision
    }
    pub fn content_revision(&self) -> u64 {
        self.content_revision
    }
    pub fn is_running_media(&self) -> bool {
        self.running_media.is_some()
    }
    pub fn is_running_speech(&self) -> bool {
        self.running_media == Some(pioneer_protocol::ThreadMode::Speech)
    }
    pub fn value(&self) -> &TimelineRenderRow {
        &self.value
    }
    pub fn content(&self) -> Option<&super::item_presentation::TimelineItemPresentation> {
        self.content.as_ref()
    }
    pub fn item(&self) -> Option<&ItemView> {
        self.item.as_ref()
    }
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimelineGroup {
    pub id: String,
    pub first_row: usize,
    pub last_row: usize,
    pub user_message: bool,
    pub current_principal: bool,
    pub author: Option<pioneer_protocol::TurnAuthorSnapshot>,
    pub has_running: bool,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Serialize)]
pub struct TimelineSnapshot {
    thread_id: String,
    generation: u64,
    source_revision: u64,
    revision: u64,
    rows: Arc<Vec<Arc<TimelineRowSnapshot>>>,
    groups: Arc<Vec<TimelineGroup>>,
    page: super::semantic::TimelineLoadedRange,
    has_loaded_page: bool,
    status: super::semantic::TimelineRequestStatus,
    #[serde(skip)]
    task_run_thread: bool,
    // Existing native rendering uses these immutable typed lookup tables.
    #[serde(skip)]
    projection: Arc<ConversationViewState>,
    #[serde(skip)]
    render_rows: Arc<Vec<TimelineRenderRow>>,
    #[serde(skip)]
    semantic_rows: Arc<SemanticTimelineRows>,
    #[serde(skip)]
    semantic_row_ids: Arc<HashMap<String, SemanticTimelineRowId>>,
    #[serde(skip)]
    row_revisions: Arc<HashMap<String, u64>>,
}
impl TimelineSnapshot {
    /// Incremental publications serialize only revision metadata; row values travel in the change set.
    pub fn serialized_header(&self) -> serde_json::Value {
        serde_json::json!({ "thread_id": self.thread_id, "generation": self.generation, "source_revision": self.source_revision, "revision": self.revision, "groups": self.groups, "page": self.page, "status": self.status, "has_loaded_page": self.has_loaded_page })
    }

    pub(crate) fn presented_boundary_allows(
        &self,
        key: &super::semantic::SemanticTimelineRequestKey,
        visible: &[usize],
        threshold: usize,
    ) -> bool {
        use super::semantic::SemanticTimelineRequestKey as K;
        let Some(first) = visible.iter().min() else {
            return false;
        };
        let last = *visible.iter().max().unwrap();
        match key {
            K::ThreadBefore { .. } => *first <= threshold,
            K::ThreadAfter { .. } => {
                last >= self.rows.len().saturating_sub(1).saturating_sub(threshold)
            }
            K::TurnWorkBefore { turn_id, .. } | K::TurnWorkAfter { turn_id, .. } => {
                let span = self
                    .rows
                    .iter()
                    .enumerate()
                    .filter(|(_, row)| {
                        row.item.is_some()
                            && row.turn_id.as_ref() == Some(turn_id)
                            && matches!(
                                row.semantic_id,
                                Some(SemanticTimelineRowId::TurnWorkItem { .. })
                            )
                    })
                    .map(|(ix, _)| ix)
                    .collect::<Vec<_>>();
                let shown = span
                    .iter()
                    .filter(|ix| visible.contains(ix))
                    .copied()
                    .collect::<Vec<_>>();
                let (Some(start), Some(end), Some(shown_start), Some(shown_end)) =
                    (span.first(), span.last(), shown.first(), shown.last())
                else {
                    return false;
                };
                if matches!(key, K::TurnWorkBefore { .. }) {
                    *shown_start <= start.saturating_add(threshold)
                } else {
                    *shown_end >= end.saturating_sub(threshold)
                }
            }
            _ => true,
        }
    }
    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }
    pub fn is_task_run_thread(&self) -> bool {
        self.task_run_thread
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn source_revision(&self) -> u64 {
        self.source_revision
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub fn groups(&self) -> Arc<Vec<TimelineGroup>> {
        self.groups.clone()
    }
    pub fn rows(&self) -> &[Arc<TimelineRowSnapshot>] {
        &self.rows
    }
    pub fn projection(&self) -> Arc<ConversationViewState> {
        self.projection.clone()
    }
    pub fn render_rows(&self) -> Arc<Vec<TimelineRenderRow>> {
        self.render_rows.clone()
    }
    pub fn semantic_rows(&self) -> Arc<SemanticTimelineRows> {
        self.semantic_rows.clone()
    }
    pub fn semantic_row_ids(&self) -> Arc<HashMap<String, SemanticTimelineRowId>> {
        self.semantic_row_ids.clone()
    }
    pub fn row_revisions(&self) -> Arc<HashMap<String, u64>> {
        self.row_revisions.clone()
    }
}

#[derive(Clone, Serialize)]
pub struct ThreadPresentationSnapshot {
    thread_id: String,
    timeline: Arc<TimelineSnapshot>,
}
impl ThreadPresentationSnapshot {
    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }
    pub fn timeline(&self) -> Arc<TimelineSnapshot> {
        self.timeline.clone()
    }
    pub(crate) fn new(timeline: Arc<TimelineSnapshot>) -> Self {
        Self {
            thread_id: timeline.thread_id.clone(),
            timeline,
        }
    }
}

/// Apply removals first, then replacements/insertions, then the complete new order.
/// Replacements keep their identity. An absent order means membership/order is unchanged.
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TimelineChangeSet {
    pub thread_id: String,
    pub generation: u64,
    pub from_revision: u64,
    pub to_revision: u64,
    pub inserted: Vec<Arc<TimelineRowSnapshot>>,
    pub removed: Vec<RowId>,
    pub replaced: Vec<Arc<TimelineRowSnapshot>>,
    pub order: Option<Vec<RowId>>,
}

pub(crate) fn project(
    id: &str,
    generation: u64,
    source: &ThreadDomainSnapshot,
    previous: Option<&TimelineSnapshot>,
    revision: u64,
    now_ms: i64,
) -> (Arc<TimelineSnapshot>, TimelineChangeSet) {
    let coordinator = source.coordinator();
    let mut projection = ConversationViewState {
        turns: coordinator.conversation.projection().turns.clone(),
        ..Default::default()
    };
    if let Some(thread) = coordinator.thread() {
        for turn in &thread.turns {
            projection.upsert_turn_snapshot_metadata(turn);
        }
    }
    let semantic = source.semantic();
    // Use the input of this exact turn, even if the composer has since changed.
    // A replayed page may contain only the input and work, without a live turn.
    let turn_mode = |turn_id: &str| {
        semantic
            .thread(id)
            .and_then(|thread| thread.live_turn_mode(turn_id))
            .or_else(|| {
                coordinator
                    .thread()?
                    .turns
                    .iter()
                    .rev()
                    .find(|turn| turn.id == turn_id)
                    .map(|turn| turn.mode)
            })
            .or_else(|| {
                semantic
                    .thread(id)?
                    .top_level
                    .ordered_blocks()
                    .find_map(|block| match &block.kind {
                        pioneer_protocol::TimelineBlockKind::UserMessage { mode, .. }
                            if block.turn_id.as_deref().unwrap_or(&block.block_id) == turn_id =>
                        {
                            Some(*mode)
                        }
                        _ => None,
                    })
            })
    };
    let mut semantic_rows = super::semantic::flatten_semantic_timeline(&semantic, id)
        .unwrap_or_else(|| SemanticTimelineRows {
            thread_id: id.to_owned(),
            ..Default::default()
        });
    // Media execution starts its output message before the provider returns.
    // Work already represents the pending turn. Publish the answer row only
    // once it has content, leaving the original event in the semantic cache.
    semantic_rows.rows.retain(|row| {
        let SemanticTimelineRowKind::AssistantMessage { block } = &row.kind else {
            return true;
        };
        !matches!(&block.kind,
            pioneer_protocol::TimelineBlockKind::AssistantMessage {
                status: pioneer_protocol::TurnWorkItemStatus::Running,
                text, outputs, html_publications, markdown, ..
            } if text.is_empty() && outputs.is_empty() && html_publications.is_empty()
                && markdown.as_ref().is_none_or(|document| document.blocks.is_empty())
                && block.turn_id.as_deref().and_then(&turn_mode).is_some_and(|mode| mode.is_media())
        )
    });
    let mut model = render_semantic_timeline_rows(&semantic_rows.rows, projection);
    let mut projection = model.projection;
    projection.revision = revision;
    let mut render_rows: Vec<_> = model
        .rows
        .into_iter()
        .map(TimelineRenderRow::Timeline)
        .collect();
    let previous_by_id: HashMap<_, _> = previous
        .into_iter()
        .flat_map(|p| p.rows.iter())
        .map(|row| (row.id.as_str(), row))
        .collect();
    for row in &mut render_rows {
        if let TimelineRenderRow::Timeline(TimelineRow {
            kind: TimelineRowKind::RunningTurn(running),
            key,
            ..
        }) = row
        {
            if running.started_at_unix_ms.is_none() {
                running.started_at_unix_ms = previous_by_id
                    .get(key.as_str())
                    .and_then(|row| match &row.value {
                        TimelineRenderRow::Timeline(TimelineRow {
                            kind: TimelineRowKind::RunningTurn(old),
                            ..
                        }) => old.started_at_unix_ms,
                        _ => None,
                    })
                    .or(Some(now_ms));
            }
        }
    }
    let semantic_pending = semantic_rows.rows.iter().filter_map(|row| {
        let SemanticTimelineRowKind::PendingRequest { block } = &row.kind else {
            return None;
        };
        let pioneer_protocol::TimelineBlockKind::PendingRequest {
            runtime_id,
            request_id,
            status,
            item_id,
            request,
            ..
        } = &block.kind
        else {
            return None;
        };
        (status.is_open()
            || (runtime_id == pioneer_protocol::constants::runtime_ids::WORKFLOW
                && request
                    .payload
                    .as_ref()
                    .is_some_and(|p| p["questions"][0]["control"] == "message")))
        .then(|| {
            (
                CLIRuntimePendingRequestEntry {
                    workspace_id: block.workspace_id.clone(),
                    runtime_id: runtime_id.clone(),
                    request_id: request_id.clone(),
                    thread_id: Some(block.thread_id.clone()),
                    turn_id: block.turn_id.clone(),
                    item_id: item_id.clone(),
                    visible_thread_ids: Vec::new(),
                    request: request.clone(),
                }
                .into_pending_request(),
                row.author.clone(),
                Some((block, &row.id)),
            )
        })
    });
    let pending = semantic_pending.chain(
        source
            .pending()
            .iter()
            .cloned()
            .map(|request| (request, None, None)),
    );
    let mut seen = HashSet::new();
    // A report follows its last text update even before the semantic page
    // catches up. Ordinary approvals keep their composer-adjacent placement.
    let mut positioned = Vec::new();
    let mut floating = Vec::new();
    let mut questionnaires = Vec::new();
    for (mut request, author, position_source) in pending {
        // The text, time and buttons must all belong to the same revision.
        if position_source.is_some()
            && let Some(message) = request.workflow_message()
            && !message["answer"].is_object()
            && request
                .workflow_form()
                .is_some_and(|form| form["closed"] != true)
            && let Some(live) = source
                .pending()
                .iter()
                .find(|p| p.request_id == request.request_id)
            && let Some(newer) = live.workflow_message()
            && newer["messageVersion"].as_u64() > message["messageVersion"].as_u64()
        {
            request = live.clone();
        }
        let message = request.workflow_message();
        let suffix = if message.is_some_and(|q| q["answer"].is_object()) {
            ":answer"
        } else {
            ""
        };
        let key = format!("timeline-pending-request::{}{suffix}", request.request_id);
        if !seen.insert(key.clone()) {
            continue;
        }
        let position = message.map(|question| {
            let block = position_source.map(|(block, semantic_id)| {
                model
                    .semantic_row_ids
                    .insert(key.clone(), semantic_id.clone());
                block
            });
            let original = block.and_then(|b| model.pending_positions.get(&b.block_id).copied());
            let created = request
                .workflow_form()
                .and_then(|data| data["postedAtMs"].as_i64())
                .or_else(|| block.and_then(|b| b.started_at_unix_ms));
            let at = if question["answer"].is_object() {
                block.and_then(|b| b.started_at_unix_ms)
            } else {
                question["updatedAtMs"].as_i64().max(created)
            };
            let index = match at {
                Some(ms) => {
                    let boundaries = &model.block_positions;
                    let next = boundaries.partition_point(|(time, _)| *time <= ms);
                    boundaries.get(next).map(|(_, index)| *index)
                }
                None => original,
            }
            .unwrap_or(render_rows.len());
            (index, at)
        });
        let markdown = message.and_then(|_| {
            let data = request.workflow_form()?.get("markdown")?;
            let old = previous_by_id
                .get(key.as_str())
                .and_then(|old| match &old.value {
                    TimelineRenderRow::PendingRequest(row)
                        if row.request.workflow_message()?["messageVersion"]
                            == request.workflow_message()?["messageVersion"] =>
                    {
                        row.markdown.as_ref()
                    }
                    _ => None,
                });
            // A revision changes the Markdown, never the identity of the row.
            if let Some(old) = old {
                return Some(old.clone());
            }
            let doc = serde_json::from_value(data.clone()).ok()?;
            Some(Arc::new(super::markdown::MarkdownPresentation::project(
                &format!("{}:{}:{}", id.len(), id, key),
                &doc,
                None,
                revision,
            )))
        });
        let questionnaire = message.is_none() && request.workflow_form().is_some();
        let row = TimelineRenderRow::PendingRequest(TimelinePendingRequestRow {
            key,
            request,
            author,
            markdown,
        });
        if let Some(index) = position {
            positioned.push((index, row));
        } else if questionnaire {
            questionnaires.push(row);
        } else {
            floating.push(row);
        }
    }
    if !positioned.is_empty() {
        positioned.sort_by_key(|(position, _)| *position);
        let mut merged = Vec::with_capacity(render_rows.len() + positioned.len());
        let mut rows = render_rows.into_iter();
        let mut previous = 0;
        for ((index, _), row) in positioned {
            merged.extend(rows.by_ref().take(index - previous));
            previous = index;
            merged.push(row);
        }
        merged.extend(rows);
        render_rows = merged;
    }
    let running_ix = render_rows
        .iter()
        .position(|row| {
            matches!(
                row,
                TimelineRenderRow::Timeline(TimelineRow {
                    kind: TimelineRowKind::RunningTurn(_),
                    ..
                })
            )
        })
        .unwrap_or(render_rows.len());
    render_rows.splice(running_ix..running_ix, floating);
    render_rows.extend(questionnaires);

    let mut inserted = Vec::new();
    let mut replaced = Vec::new();
    let mut row_revisions = HashMap::new();
    let rows = render_rows
        .iter()
        .map(|render_row| {
            let mut value = render_row.clone();
            let item = match &mut value {
                TimelineRenderRow::Timeline(TimelineRow {
                    kind:
                        TimelineRowKind::Item { timeline_index }
                        | TimelineRowKind::UserMessage { timeline_index, .. },
                    ..
                }) => {
                    let item = projection
                        .timeline
                        .get(*timeline_index)
                        .and_then(|entry| projection.item_for_timeline_entry(entry))
                        .cloned();
                    *timeline_index = 0;
                    item
                }
                _ => None,
            };
            let markdown_scope = format!("{}:{}:{}", id.len(), id, value.key());
            let id = RowId(value.key().to_owned());
            let old = previous_by_id.get(id.as_str());
            let turn_id = item
                .as_ref()
                .map(|item| item.turn_id.clone())
                .or_else(|| match &value {
                    TimelineRenderRow::Timeline(TimelineRow {
                        kind: TimelineRowKind::TurnWorkToggle(group),
                        ..
                    }) => toggle_turn_id(&group.toggle_key),
                    TimelineRenderRow::Timeline(TimelineRow {
                        kind: TimelineRowKind::CoalescedTools(group),
                        ..
                    }) => toggle_turn_id(&group.toggle_key),
                    TimelineRenderRow::Timeline(TimelineRow {
                        kind: TimelineRowKind::RunningTurn(running),
                        ..
                    }) => Some(running.turn_id.clone()),
                    TimelineRenderRow::PendingRequest(pending) => pending.request.turn_id.clone(),
                    _ => None,
                });
            let anchor_item_id = match &value {
                TimelineRenderRow::Timeline(TimelineRow {
                    kind: TimelineRowKind::TurnWorkToggle(group),
                    ..
                }) => projection
                    .timeline
                    .iter()
                    .find(|entry| {
                        entry.id == group.anchor_entry_id || entry.item_id == group.anchor_entry_id
                    })
                    .map(|entry| entry.item_id.clone()),
                _ => None,
            };
            let mut content = item.as_ref().map(super::item_presentation::project_item);
            if let (
                Some(content),
                TimelineRenderRow::Timeline(TimelineRow {
                    kind: TimelineRowKind::UserMessage { presentation, .. },
                    ..
                }),
            ) = (&mut content, &value)
            {
                content.attachments = presentation
                    .attachments
                    .iter()
                    .map(super::item_presentation::project_attachment)
                    .collect();
            }
            if let Some(content) = &mut content {
                if let Some(document) = &content.markdown {
                    content.markdown_presentation =
                        Some(super::markdown::MarkdownPresentation::project(
                            &markdown_scope,
                            document,
                            old.and_then(|row| row.content.as_ref())
                                .and_then(|content| content.markdown_presentation.as_ref()),
                            revision,
                        ));
                }
            }
            // The first assistant item can collapse the work group while the
            // provider is still generating media. Trust the work state in both rows.
            let work_state = match &value {
                TimelineRenderRow::Timeline(TimelineRow {
                    kind: TimelineRowKind::RunningTurn(turn),
                    ..
                }) => turn.state,
                TimelineRenderRow::Timeline(TimelineRow {
                    kind: TimelineRowKind::TurnWorkToggle(group),
                    ..
                }) => group.state,
                _ => None,
            };
            let running_media = turn_id.as_deref().and_then(&turn_mode).filter(|mode| {
                mode.is_media()
                    && matches!(
                        work_state,
                        Some(TurnWorkState::Starting | TurnWorkState::Running)
                    )
            });
            let mut row = TimelineRowSnapshot {
                running_media,
                content,
                turn_id,
                anchor_item_id,
                semantic_id: model.semantic_row_ids.get(id.as_str()).cloned(),
                id,
                // A reinserted identity must not alias an older subscriber or measurement cache.
                revision: old.map_or(revision, |r| r.revision),
                content_revision: old.map_or(revision, |r| r.content_revision),
                metadata_revision: old.map_or(revision, |r| r.metadata_revision),
                value,
                item,
            };
            let row = if let Some(old) = old.filter(|old| old.as_ref() == &row) {
                (*old).clone()
            } else {
                if let Some(old) = old {
                    row.revision = old.revision + 1;
                    row.content_revision = old.content_revision
                        + u64::from(
                            old.item != row.item
                                || old.content != row.content
                                || old.running_media != row.running_media
                                || !same_row_body(&old.value, &row.value),
                        );
                    row.metadata_revision = old.metadata_revision
                        + u64::from(
                            row_author(&old.value) != row_author(&row.value)
                                || old.turn_id != row.turn_id
                                || old.anchor_item_id != row.anchor_item_id
                                || old.semantic_id != row.semantic_id,
                        );
                }
                let row = Arc::new(row);
                if old.is_some() {
                    replaced.push(row.clone());
                } else {
                    inserted.push(row.clone());
                }
                row
            };
            row_revisions.insert(row.id.0.clone(), row.revision);
            row
        })
        .collect::<Vec<_>>();
    let order: Vec<_> = rows.iter().map(|row| row.id.clone()).collect();
    let old_order: Vec<_> = previous
        .into_iter()
        .flat_map(|p| p.rows.iter())
        .map(|row| row.id.clone())
        .collect();
    let ids: HashSet<_> = order.iter().collect();
    let changes = TimelineChangeSet {
        thread_id: id.to_owned(),
        generation,
        from_revision: revision - 1,
        to_revision: revision,
        removed: old_order
            .iter()
            .filter(|id| !ids.contains(id))
            .cloned()
            .collect(),
        inserted,
        replaced,
        order: (order != old_order).then_some(order),
    };
    let groups = project_timeline_groups(&render_rows, &projection, source.current_principal_id());
    let top_level = semantic.thread(id).map(|thread| &thread.top_level);
    let page = top_level
        .map(|cache| cache.loaded_range.clone())
        .unwrap_or_default();
    let mut status = top_level
        .map(|cache| cache.request_status.clone())
        .unwrap_or_default();
    // An expanded work group's initial failure uses the existing timeline Retry.
    if matches!(
        status,
        super::semantic::TimelineRequestStatus::Idle
            | super::semantic::TimelineRequestStatus::Ready
    ) && let Some(thread) = semantic.thread(id)
        && let Some(failure) = semantic_rows.rows.iter().find_map(|row| {
            let SemanticTimelineRowKind::WorkHeader {
                work,
                expanded: true,
                ..
            } = &row.kind
            else {
                return None;
            };
            let range = thread.work_range(&work.turn_id)?;
            (!range.has_loaded_page
                && matches!(
                    range.initial_request_status,
                    super::semantic::TimelineRequestStatus::Failed { .. }
                ))
            .then(|| range.initial_request_status.clone())
        })
    {
        status = failure;
    }
    (
        Arc::new(TimelineSnapshot {
            task_run_thread: coordinator.thread().is_some_and(|thread| {
                thread.origin_kind == pioneer_protocol::ThreadOriginKind::TaskRun
            }),
            has_loaded_page: top_level.is_some_and(|cache| cache.has_loaded_page),
            groups: Arc::new(groups),
            page,
            status,
            thread_id: id.to_owned(),
            generation,
            source_revision: source.timeline_revision(),
            revision,
            rows: Arc::new(rows),
            projection: Arc::new(projection),
            render_rows: Arc::new(render_rows),
            semantic_rows: Arc::new(semantic_rows),
            semantic_row_ids: Arc::new(model.semantic_row_ids),
            row_revisions: Arc::new(row_revisions),
        }),
        changes,
    )
}

/// Semantic groups use domain authorship and Turn identity; shells resolve only avatar/layout presentation.
pub fn project_timeline_groups(
    rows: &[TimelineRenderRow],
    projection: &ConversationViewState,
    current_principal_id: Option<&str>,
) -> Vec<TimelineGroup> {
    let mut groups: Vec<TimelineGroup> = Vec::new();
    let mut previous_cluster = None;
    for (ix, row) in rows.iter().enumerate() {
        let (author, user_message, current_principal, has_running, turn_id) = match row {
            TimelineRenderRow::Timeline(value) => {
                let item = match value.kind {
                    TimelineRowKind::Item { timeline_index }
                    | TimelineRowKind::UserMessage { timeline_index, .. } => projection
                        .timeline
                        .get(timeline_index)
                        .and_then(|entry| projection.item_for_timeline_entry(entry)),
                    _ => None,
                };
                let implicit = value.author.is_none()
                    && match &value.kind {
                        TimelineRowKind::Item { .. } => item.is_some_and(|item| {
                            matches!(item.item, pioneer_protocol::TurnItem::UserMessage { .. })
                        }),
                        TimelineRowKind::UserMessage { presentation, .. } => {
                            presentation.item_id == format!("user_{}", presentation.turn_id)
                                || presentation.item_id
                                    == format!("turn:{}:user", presentation.turn_id)
                                || presentation.block_id
                                    == format!("turn:{}:user", presentation.turn_id)
                        }
                        _ => false,
                    };
                let turn_id = match &value.kind {
                    TimelineRowKind::Item { timeline_index }
                    | TimelineRowKind::UserMessage { timeline_index, .. } => projection
                        .timeline
                        .get(*timeline_index)
                        .map(|entry| entry.turn_id.clone()),
                    _ => None,
                }
                .or_else(|| match &value.kind {
                    TimelineRowKind::RunningTurn(running) => Some(running.turn_id.clone()),
                    TimelineRowKind::TurnWorkToggle(group) => projection
                        .timeline
                        .iter()
                        .find(|entry| {
                            entry.id == group.anchor_entry_id
                                || entry.item_id == group.anchor_entry_id
                        })
                        .map(|entry| entry.turn_id.clone())
                        .or_else(|| toggle_turn_id(&group.toggle_key)),
                    TimelineRowKind::CoalescedTools(group) => toggle_turn_id(&group.toggle_key),
                    _ => None,
                });
                (value.author.clone(), implicit || matches!(value.kind, TimelineRowKind::UserMessage { .. }), implicit || matches!(value.kind, TimelineRowKind::UserMessage { .. }) && value.author.as_ref().is_some_and(|author| matches!(&author.actor, pioneer_protocol::PersistedActorRef::Principal(principal) if Some(principal.as_str()) == current_principal_id)), matches!(value.kind, TimelineRowKind::RunningTurn(_)), turn_id)
            }
            TimelineRenderRow::PendingRequest(value)
                if value
                    .request
                    .workflow_message()
                    .is_some_and(|q| q["answer"].is_object()) =>
            {
                let mine = value
                    .request
                    .workflow_form()
                    .and_then(|data| data["owner"].as_str())
                    .is_some_and(|owner| Some(owner) == current_principal_id);
                (None, true, mine, false, None)
            }
            TimelineRenderRow::PendingRequest(value) => (
                value.author.clone(),
                false,
                false,
                false,
                value.request.turn_id.clone(),
            ),
        };
        let cluster = if current_principal {
            "current-user".to_owned()
        } else if user_message {
            format!(
                "user:{}",
                author
                    .as_ref()
                    .map(|author| serde_json::to_string(&author.actor).expect("actor serializes"))
                    .unwrap_or_else(|| row.key().to_owned())
            )
        } else {
            format!(
                "agent:{}",
                turn_id.unwrap_or_else(|| format!("standalone::{}", row.key()))
            )
        };
        if previous_cluster.as_ref() == Some(&cluster) {
            let group = groups.last_mut().expect("existing cluster");
            group.last_row = ix;
            group.has_running |= has_running;
        } else {
            let author = if user_message {
                author
            } else {
                author.filter(|author| {
                    matches!(
                        author.actor,
                        pioneer_protocol::PersistedActorRef::AgentExecution(_)
                    ) || super::semantic::timeline_cli_runtime_execution_author(Some(author))
                        .is_some()
                })
            };
            groups.push(TimelineGroup {
                id: row.key().to_owned(),
                first_row: ix,
                last_row: ix,
                user_message,
                current_principal,
                author,
                has_running,
            });
            previous_cluster = Some(cluster);
        }
    }
    groups
}

fn toggle_turn_id(key: &str) -> Option<String> {
    key.strip_prefix(super::semantic_render::SEMANTIC_TURN_WORK_GROUP_PREFIX)
        .or_else(|| key.strip_prefix("turn-work-group::"))
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

fn row_author(row: &TimelineRenderRow) -> &Option<pioneer_protocol::TurnAuthorSnapshot> {
    match row {
        TimelineRenderRow::Timeline(row) => &row.author,
        TimelineRenderRow::PendingRequest(row) => &row.author,
    }
}
fn same_row_body(a: &TimelineRenderRow, b: &TimelineRenderRow) -> bool {
    match (a, b) {
        (TimelineRenderRow::Timeline(a), TimelineRenderRow::Timeline(b)) => {
            let mut a = a.kind.clone();
            let mut b = b.kind.clone();
            if let TimelineRowKind::UserMessage { presentation, .. } = &mut a {
                presentation.author = None;
            }
            if let TimelineRowKind::UserMessage { presentation, .. } = &mut b {
                presentation.author = None;
            }
            a == b
        }
        (TimelineRenderRow::PendingRequest(a), TimelineRenderRow::PendingRequest(b)) => {
            a.request == b.request
        }
        _ => false,
    }
}
