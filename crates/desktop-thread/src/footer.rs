use crate::panel_layout::{ThreadPanelControlsView, ThreadPanelLayoutStore};
use gpui_kit::{
    AnyView, AppContext, Context, Entity, IntoElement, ParentElement, Render, Styled, Window,
    component::{ActiveTheme, h_flex},
    prelude::FluentBuilder,
};

pub(crate) struct ThreadFooterView {
    controls: Entity<ThreadPanelControlsView>,
    start: Option<AnyView>,
}
impl ThreadFooterView {
    pub(crate) fn new(
        layout: Entity<ThreadPanelLayoutStore>,
        start: Option<AnyView>,
        cx: &mut Context<Self>,
    ) -> Self {
        let controls = cx.new(|cx| ThreadPanelControlsView::new(layout, cx));
        Self { controls, start }
    }
}
impl Render for ThreadFooterView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        h_flex()
            .w_full()
            .h_8()
            .flex_none()
            .px_2()
            .border_t_1()
            .border_color(cx.theme().border)
            .items_center()
            .map(|bar| match &self.start {
                Some(start) => bar.justify_between().child(start.clone()),
                None => bar.justify_end(),
            })
            .gap_1()
            .child(self.controls.clone())
    }
}
