use super::layout_store::RowMeasurementKey;
use crate::screen::TimelineView;
use gpui_kit::component::message_scroller::MessageScrollerState;
use gpui_kit::{App, Context, ListOffset, Pixels, Size};
use pioneer_client::timeline::presentation::RowId;
use std::rc::Rc;

impl TimelineView {
    pub(crate) fn reading_position(&self, cx: &App) -> crate::ThreadReadingPosition {
        let state = &self.thread_timeline_view_state;
        let scroller = state.scroller.read(cx);
        // A tail reader should see any replies that arrived in the meantime.
        let anchor = if scroller.is_following_tail() {
            None
        } else {
            let top = scroller.logical_scroll_top();
            self.layout_store
                .order()
                .get(top.item_ix)
                .map(|id| (id.clone(), top.offset_in_item))
        };
        crate::ThreadReadingPosition {
            thread_id: self.thread_id.clone(),
            authorization: self.client.authorization_connection_generation(),
            anchor,
            expanded: state.expanded.clone(),
        }
    }

    /// Only an accepted measurement may change the scroller's row membership.
    /// A hidden thread keeps its committed order even when its render slots are released.
    pub(super) fn commit_message_rows(
        &mut self,
        order: Vec<RowId>,
        measured: Vec<(RowMeasurementKey, Pixels)>,
        cx: &mut Context<Self>,
    ) -> Rc<Vec<Size<Pixels>>> {
        let previous = self.layout_store.order();
        if previous != order.as_slice() || !measured.is_empty() {
            // A one-message thread may remeasure every row on each token.
            // Reserve proportional repositioning for global layout changes.
            let previous_input = self
                .thread_timeline_view_state
                .prepared
                .as_ref()
                .and_then(|layout| layout.row_inputs.first());
            let layout_changed =
                previous_input
                    .zip(measured.first())
                    .is_some_and(|((old, _), (new, _))| {
                        old.content_width != new.content_width
                            || old.rem != new.rem
                            || old.text_style != new.text_style
                            || old.theme_revision != new.theme_revision
                            || old.locale != new.locale
                    });
            self.thread_timeline_view_state
                .scroller
                .update(cx, |state, cx| {
                    sync_order(state, previous, &order, cx);
                    if measured.is_empty() || previous.is_empty() {
                        return;
                    }
                    if layout_changed {
                        state.remeasure(cx);
                        return;
                    }

                    // Measurements are emitted in row order. Invalidate only the
                    // contiguous runs that changed, including streamed content.
                    let mut changed = measured.iter().map(|(key, _)| &key.id).peekable();
                    let mut start = None;
                    for (ix, id) in order.iter().enumerate() {
                        if changed.next_if_eq(&id).is_some() {
                            start.get_or_insert(ix);
                        } else if let Some(first) = start.take() {
                            state.remeasure_items(first..ix, cx);
                        }
                    }
                    if let Some(first) = start {
                        state.remeasure_items(first..order.len(), cx);
                    }
                });
        }
        let sizes = self.layout_store.commit(order, measured);
        // Resolve against the first committed, nonempty order. A history prepend
        // can move the same message to a different index while the child is open.
        let state = &mut self.thread_timeline_view_state;
        if !sizes.is_empty()
            && let Some((id, offset_in_item)) = state.return_anchor.take()
            && let Some(item_ix) = self.layout_store.index.borrow().rank(&id)
        {
            state.scroller.update(cx, |scroller, cx| {
                scroller.scroll_to_offset(
                    ListOffset {
                        item_ix,
                        offset_in_item,
                    },
                    cx,
                );
            });
        }
        sizes
    }

    pub(crate) fn jump_to_latest(&mut self, cx: &mut Context<Self>) {
        self.thread_timeline_view_state.return_anchor = None;
        self.thread_timeline_view_state
            .scroller
            .update(cx, |state, cx| {
                if !state.is_following_tail() {
                    state.scroll_to_end(cx);
                }
            });
    }

    pub(super) fn consume_all_semantic_prefetch_scroll_intents(&self) {
        self.client.timeline_intent(
            pioneer_client::timeline::controller::TimelineIntent::ConsumeScroll {
                thread_id: self.thread_id.clone(),
                consumer_id: format!("desktop:{}", self.mount),
                generation: self.thread_timeline_view_state.demand_generation,
                scroll_generation: self.thread_timeline_view_state.prefetch_scroll_generation,
            },
        );
    }
}

/// Give GPUI structural edits by stable row identity. In a combined history
/// load and live update, keep the visible row out of both replacements so
/// GPUI can carry its intra-row reading position through the splices.
fn sync_order(
    state: &mut MessageScrollerState,
    old: &[RowId],
    new: &[RowId],
    cx: &mut Context<MessageScrollerState>,
) {
    debug_assert_eq!(state.item_count(), old.len());
    if old == new {
        return;
    }
    if new.is_empty() || old.is_empty() {
        state.reset(new.len(), cx);
        return;
    }
    if new.starts_with(old) {
        state.append(new.len() - old.len(), cx);
        return;
    }
    if new.ends_with(old) {
        state.prepend(new.len() - old.len(), cx);
        return;
    }
    let first = old.iter().zip(new).take_while(|(a, b)| a == b).count();
    let suffix = old[first..]
        .iter()
        .rev()
        .zip(new[first..].iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let old_end = old.len() - suffix;
    let new_end = new.len() - suffix;
    let top = state.logical_scroll_top().item_ix;
    if !state.is_following_tail()
        && (first..old_end).contains(&top)
        && let Some(before) = new[first..new_end].iter().position(|id| id == &old[top])
    {
        state.splice(top + 1..old_end, new_end - first - before - 1, cx);
        state.splice(first..top, before, cx);
    } else {
        state.splice(first..old_end, new_end - first, cx);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gpui_kit::{AppContext, ListOffset, TestAppContext, px};

    fn rows(ids: &[&str]) -> Vec<RowId> {
        serde_json::from_value(serde_json::json!(ids)).unwrap()
    }

    #[gpui_kit::test]
    fn history_and_live_edits_keep_the_same_visible_message(cx: &mut TestAppContext) {
        let scroller = cx.new(|cx| MessageScrollerState::new(0, cx));
        let initial = rows(&["a", "reading", "b"]);
        scroller.update(cx, |state, cx| {
            sync_order(state, &[], &initial, cx);
            assert!(state.is_following_tail());
            assert!(state.scroll_to_offset(
                ListOffset {
                    item_ix: 1,
                    offset_in_item: px(17.)
                },
                cx
            ));
            let mut previous = initial;
            for next in [
                rows(&["older", "a", "reading", "b"]),
                rows(&["older", "a", "reading", "b", "new"]),
                rows(&["oldest", "older", "a", "reading", "reply"]),
                rows(&["oldest", "reading", "reply"]),
            ] {
                sync_order(state, &previous, &next, cx);
                let top = state.logical_scroll_top();
                assert_eq!(next[top.item_ix].as_str(), "reading");
                assert_eq!(top.offset_in_item, px(17.));
                assert_eq!(state.item_count(), next.len());
                assert!(!state.is_following_tail());
                previous = next;
            }
            sync_order(state, &previous, &[], cx);
            assert_eq!(state.item_count(), 0);
            assert!(state.is_following_tail());
        });
    }
}
