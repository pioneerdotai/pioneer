use crate::screen::TimelineView;
use gpui_kit::component::message_scroller::MessageScrollerState;
use gpui_kit::{AppContext, Bounds, Context, Entity, ListOffset, Pixels, TextStyle, px};
use pioneer_client::timeline::presentation::RowId;
use std::collections::HashSet;

/// Window-local state for a trip into a task thread. No mounted views or
/// message content need to survive the trip.
pub struct ThreadReadingPosition {
    pub(crate) thread_id: String,
    pub(crate) authorization: u64,
    pub(crate) anchor: Option<(RowId, Pixels)>,
    pub(crate) expanded: HashSet<String>,
}

pub(crate) struct TimelineViewState {
    pub(crate) scroller: Entity<MessageScrollerState>,
    pub(crate) return_anchor: Option<(RowId, Pixels)>,
    pub(crate) expanded: HashSet<String>,
    // Used only by the client's page admission policy.
    pub(crate) prefetch_scroll_generation: u64,
    pub(crate) model: super::TimelineRenderModel,
    pub(crate) prepared: Option<super::view::PreparedTimeline>,
    pub(crate) viewport: Bounds<Pixels>,
    pub(crate) viewport_top: ListOffset,
    pub(crate) visible_range: std::ops::Range<usize>,
    pub(crate) viewport_revision: u64,
    pub(crate) layout_rem: Pixels,
    pub(crate) layout_text_style: TextStyle,
    pub(crate) layout_locale: String,
    pub(crate) visible: bool,
    pub(crate) demand_generation: u64,
    pub(crate) demand_active: bool,
    pub(crate) reconciliation_pending: bool,
}
impl TimelineViewState {
    pub(crate) fn new(cx: &mut Context<TimelineView>) -> Self {
        let scroller = cx.new(|cx| MessageScrollerState::new(0, cx));
        cx.observe(&scroller, |view, _, cx| {
            super::controller::DesktopTimelineController::schedule(view, cx);
        })
        .detach();
        Self {
            scroller,
            return_anchor: None,
            prefetch_scroll_generation: 0,
            expanded: Default::default(),
            model: super::TimelineRenderModel::empty(),
            prepared: None,
            viewport: Default::default(),
            viewport_top: Default::default(),
            visible_range: 0..0,
            viewport_revision: 0,
            layout_rem: px(0.),
            layout_text_style: TextStyle::default(),
            layout_locale: rust_i18n::locale().to_string(),
            visible: true,
            demand_generation: 1,
            demand_active: false,
            reconciliation_pending: false,
        }
    }
}
