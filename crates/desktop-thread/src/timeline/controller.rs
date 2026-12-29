use super::{
    TimelineRenderRow,
    model::{TimelineRow, TimelineRowKind},
};
use crate::screen::TimelineView;
use gpui_kit::{prelude::*, *};
use pioneer_client::timeline::controller::{TimelineDemand, TimelineIntent};

/// Routes commands to the retained viewport and the process-local Client policy.
pub(crate) struct DesktopTimelineController;

#[derive(Clone, PartialEq, Action)]
#[action(namespace = thread_timeline, no_json)]
pub(crate) enum TimelineAction {
    Expand { entry_id: String },
}

impl DesktopTimelineController {
    pub(crate) fn reconcile_publication(
        view: &mut TimelineView,
        window: &mut Window,
        cx: &mut Context<TimelineView>,
    ) -> bool {
        if view.timeline_access_revoked {
            return false;
        }
        let Some(model) = view.thread_bindings.timeline_model(Some(&view.thread_id)) else {
            let changed = view.thread_timeline_view_state.prepared.is_some()
                || view.measurement_coordinator.draw.is_some();
            view.retire_timeline_rows(cx);
            return changed;
        };
        if (view.thread_timeline_view_state.prepared.is_some()
            || view.measurement_coordinator.draw.is_some())
            && view.thread_timeline_view_state.model.revision == model.revision
        {
            return false;
        }
        let mut applied = pioneer_observability::updates::StageObservation::start(
            pioneer_observability::updates::Stage::NativeApply,
        );
        if model.update.is_pending() {
            let expected = model
                .update
                .authorization_generation()
                .unwrap_or_else(|| view.client.authorization_connection_generation());
            let client = std::sync::Arc::downgrade(&view.client);
            model.update.require_validity(move || {
                client
                    .upgrade()
                    .is_some_and(|client| client.authorization_connection_generation() == expected)
            });
        }
        view.thread_timeline_view_state.model = model;
        applied.finish(pioneer_observability::updates::Fact::Accepted);
        view.reconcile_timeline(window, cx);
        Self::schedule(view, cx);
        true
    }
    pub(crate) fn dispatch(
        view: &mut TimelineView,
        action: &TimelineAction,
        window: &mut Window,
        cx: &mut Context<TimelineView>,
    ) {
        match action {
            TimelineAction::Expand { entry_id } => Self::expand(view, entry_id, window, cx),
        }
    }
    pub(crate) fn expand(
        view: &mut TimelineView,
        entry_id: &str,
        window: &mut Window,
        cx: &mut Context<TimelineView>,
    ) {
        if let Some(detail) = view
            .thread_timeline_view_state
            .model
            .snapshot
            .as_ref()
            .and_then(|snapshot| {
                snapshot
                    .rows()
                    .iter()
                    .find(|row| row.id().as_str() == entry_id)
            })
            .and_then(|row| row.item())
            .and_then(|i| i.work_detail())
        {
            if detail != "loading" {
                view.client
                    .set_work_item_expanded(&view.thread_id, entry_id, detail != "open");
            }
            return;
        }
        let expanded = &mut view.thread_timeline_view_state.expanded;
        if !expanded.remove(entry_id) {
            expanded.insert(entry_id.to_owned());
        }
        view.reconcile_timeline(window, cx);
        Self::schedule(view, cx);
    }

    /// The pane canvas reports geometry after the scroller has laid out its rows.
    pub(crate) fn schedule(view: &mut TimelineView, cx: &mut Context<TimelineView>) {
        view.thread_timeline_view_state.reconciliation_pending = true;
        cx.notify();
    }

    pub(crate) fn reconcile(
        view: &mut TimelineView,
        window: &mut Window,
        cx: &mut Context<TimelineView>,
    ) {
        if view.timeline_access_revoked {
            return;
        }
        if let Some(model) = view.thread_bindings.timeline_model(Some(&view.thread_id)) {
            view.thread_timeline_view_state.model = model;
        }
        view.reconcile_timeline(window, cx);
        Self::schedule(view, cx);
    }

    pub(crate) fn viewport(
        view: &mut TimelineView,
        bounds: Bounds<Pixels>,
        window: &mut Window,
        cx: &mut Context<TimelineView>,
    ) {
        let available = view.thread_timeline_view_state.visible
            && window.is_window_active()
            && view.connection_state == crate::screen::GatewayConnectionState::Connected
            && view
                .identity_input
                .as_ref()
                .is_some_and(|input| input.current_auth.is_some());
        if !available {
            view.set_row_activities_visible(&std::collections::HashSet::new(), cx);
            view.avatar_activities.borrow_mut().set_active(false, cx);
            Self::exit(view);
        } else {
            view.avatar_activities.borrow_mut().set_active(true, cx);
        }
        let state = &mut view.thread_timeline_view_state;
        state.reconciliation_pending = false;
        let bounds_changed = state.viewport != bounds;
        let width_changed = state.viewport.size.width != bounds.size.width;
        let rem_changed = state.layout_rem != window.rem_size();
        state.viewport = bounds;
        state.layout_rem = window.rem_size();
        if width_changed || rem_changed {
            view.layout_store.context_changed();
            view.reconcile_timeline(window, cx);
            Self::schedule(view, cx);
            return;
        }
        if view.measurement_coordinator.draw.is_some() {
            return;
        }
        let Some(prepared) = view.thread_timeline_view_state.prepared.clone() else {
            return;
        };
        let state = &mut view.thread_timeline_view_state;
        let scroller = state.scroller.read(cx);
        let top = scroller.logical_scroll_top();
        let following = scroller.is_following_tail();
        if top != state.viewport_top && !following {
            state.prefetch_scroll_generation = state.prefetch_scroll_generation.saturating_add(1);
        }
        state.viewport_top = top;
        let offset = prepared
            .layout_index
            .viewport_origin(top, bounds.size.height);
        let range = prepared
            .layout_index
            .visible_range(offset, bounds.size.height);
        let range_changed = range != view.thread_timeline_view_state.visible_range;
        view.thread_timeline_view_state.visible_range = range.clone();
        if bounds_changed || range_changed {
            view.thread_timeline_view_state.viewport_revision += 1;
        }
        if available {
            view.prepare_timeline_avatars(prepared.layout_index.clone(), cx);
        }
        let ids = prepared.model.rows[range]
            .iter()
            .map(|row| row.key().to_owned())
            .collect::<Vec<_>>();
        // Terminal content stays readable when the window loses focus or the
        // connection changes. Its lifetime follows the viewport, not animation availability.
        let terminal_rows = if view.thread_timeline_view_state.visible {
            ids.iter().cloned().collect()
        } else {
            std::collections::HashSet::new()
        };
        view.set_row_terminals_visible(&terminal_rows, cx);
        // Update visibility is independent of focus/animation availability.
        for &index in &prepared.update_rows {
            let slot = &prepared.slots[index];
            if let Some(row) = &slot.view {
                let top = view.layout_store.index.borrow().origin(index);
                let intersects = top.is_some_and(|top| {
                    top < offset + bounds.size.height
                        && top + prepared.item_sizes[index].height > offset
                });
                let shown = view.thread_timeline_view_state.visible
                    && window.is_visible()
                    && bounds.size.width > px(0.)
                    && bounds.size.height > px(0.)
                    && intersects
                    && terminal_rows.contains(slot.snapshot().id().as_str());
                row.update(cx, |row, _| row.set_update_visible(shown));
            }
        }
        // Keep HTML prepared one viewport ahead/behind; native clipping still uses
        // the exact list viewport. Other row viewability policies stay unchanged.
        let nearby = prepared.layout_index.visible_range(
            (offset - bounds.size.height).max(px(0.)),
            bounds.size.height * 3. - (bounds.size.height - offset).max(px(0.)),
        );
        let html_rows = if view.thread_timeline_view_state.visible
            && window.is_visible()
            && bounds.size.height > px(0.)
        {
            prepared.model.rows[nearby.clone()]
                .iter()
                .map(|row| row.key().to_owned())
                .collect()
        } else {
            std::collections::HashSet::new()
        };
        view.set_row_html_visible(&html_rows, cx);
        for ix in nearby {
            let id = prepared.model.rows[ix].key();
            let top = view
                .layout_store
                .index
                .borrow()
                .origin(ix)
                .unwrap_or(px(0.));
            let on_screen =
                top < offset + bounds.size.height && top + prepared.item_sizes[ix].height > offset;
            if html_rows.contains(id)
                && !on_screen
                && let Some(row) = view
                    .row_registry
                    .get(prepared.slots[ix].snapshot().id())
                    .and_then(|slot| slot.view.clone())
            {
                let row_origin = bounds.origin + point(px(0.), top - offset);
                row.update(cx, |row, cx| {
                    row.prepare_nearby_html(row_origin, bounds, window, cx)
                });
            }
        }
        let visible_rows = if available {
            ids.iter().cloned().collect()
        } else {
            std::collections::HashSet::new()
        };
        view.set_row_activities_visible(&visible_rows, cx);
        let mut activities = std::collections::HashSet::new();
        for row in prepared
            .model
            .rows
            .iter()
            .filter(|row| ids.iter().any(|id| id == row.key()))
        {
            let id = match row {
                TimelineRenderRow::Timeline(TimelineRow {
                    kind: TimelineRowKind::RunningTurn(turn),
                    ..
                }) => Some(format!("turn:{}", turn.turn_id)),
                TimelineRenderRow::Timeline(TimelineRow {
                    kind: TimelineRowKind::Item { timeline_index },
                    ..
                }) => prepared
                    .model
                    .projection
                    .timeline
                    .get(*timeline_index)
                    .and_then(|entry| prepared.model.projection.item_for_timeline_entry(entry))
                    .and_then(|item| match &item.item {
                        pioneer_client::timeline::types::TurnItem::Task { item } => {
                            Some(format!("task:{}", item.id))
                        }
                        _ => None,
                    }),
                _ => None,
            };
            if let Some(id) = id {
                activities.insert(format!("content:{id}"));
                activities.insert(id);
            }
        }
        for group in prepared.layout_index.grouping().avatar_groups() {
            if prepared
                .layout_index
                .avatar_group_bounds(group)
                .is_some_and(|(top, bottom)| top < offset + bounds.size.height && bottom > offset)
            {
                activities.insert(group.activity_id.clone());
            }
        }
        view.avatar_activities
            .borrow_mut()
            .set_visible_activities(&activities, cx);
        if available && let Some(workspace) = view.thread_workspace_id(&view.thread_id) {
            for row in prepared
                .model
                .rows
                .iter()
                .filter(|row| ids.iter().any(|id| id == row.key()))
            {
                let entry = match row {
                    TimelineRenderRow::Timeline(TimelineRow {
                        kind:
                            TimelineRowKind::UserMessage { timeline_index, .. }
                            | TimelineRowKind::Item { timeline_index },
                        ..
                    }) => prepared.model.projection.timeline.get(*timeline_index),
                    _ => None,
                };
                if let Some(item) =
                    entry.and_then(|entry| prepared.model.projection.item_for_timeline_entry(entry))
                    && let Some(content) = prepared
                        .model
                        .item_presentations
                        .get(&item.id)
                        .and_then(|row| row.content())
                {
                    for artifact in content
                        .attachments
                        .iter()
                        .filter_map(|a| a.artifact.as_ref())
                    {
                        view.request_thread_artifact_preview_load(&workspace, artifact, cx);
                    }
                }
            }
        }
        if !available {
            Self::exit(view);
        } else {
            let latest = prepared.model.rows.iter().rev().find_map(|row| match row {
                TimelineRenderRow::Timeline(TimelineRow {
                    kind: TimelineRowKind::UserMessage { presentation, .. },
                    ..
                }) => Some(presentation.turn_id.clone()),
                _ => None,
            });
            let scrollable = view
                .layout_store
                .index
                .borrow()
                .origin(prepared.item_sizes.len())
                .unwrap_or_default()
                > bounds.size.height;
            let demand = TimelineDemand {
                thread_id: view.thread_id.clone(),
                consumer_id: format!("desktop:{}", view.mount),
                generation: view.thread_timeline_view_state.demand_generation,
                source_revision: prepared.model.source_revision,
                viewed_row_ids: ids.clone(),
                viewed_through_block: None,
                row_ids: ids,
                threshold: pioneer_client::timeline::semantic::DEFAULT_PREFETCH_THRESHOLD_ROWS,
                before: scrollable && offset <= px(24.),
                after: scrollable && following,
                work: scrollable,
                presented_rows: false,
                scroll_generation: view.thread_timeline_view_state.prefetch_scroll_generation,
                viewed_through_turn_id: if following { latest.clone() } else { None },
                latest_user_turn_id: latest,
                read_requires_unread: false,
                prefetch_on_visibility: true,
                boundary_request_limit: 1,
            };
            view.thread_timeline_view_state.demand_active = true;
            view.client
                .timeline_intent(TimelineIntent::Update { demand });
        }
        if bounds_changed || range_changed {
            cx.notify();
        }
    }

    pub(crate) fn exit(view: &mut TimelineView) {
        if !view.thread_timeline_view_state.demand_active {
            return;
        }
        view.thread_timeline_view_state.demand_active = false;
        view.client.timeline_intent(TimelineIntent::Exit {
            thread_id: view.thread_id.clone(),
            consumer_id: format!("desktop:{}", view.mount),
            generation: view.thread_timeline_view_state.demand_generation,
        });
        view.thread_timeline_view_state.demand_generation += 1;
    }
}
