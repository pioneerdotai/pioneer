use crate::*;
use gpui_kit::component::{
    Icon, IconName, StyledExt, h_flex, spinner::Spinner, theme::ActiveTheme, v_flex,
};
use gpui_kit::{prelude::*, *};
actions!(desktop_update, [ApplyUpdate]);

pub struct DesktopUpdateConfig {
    ready: SharedString,
    downloading: SharedString,
    leaf: SharedString,
    apply_error: fn(String, &mut Window, &mut App),
}
impl DesktopUpdateConfig {
    pub fn new(
        ready: SharedString,
        downloading: SharedString,
        leaf: SharedString,
        apply_error: fn(String, &mut Window, &mut App),
    ) -> Self {
        Self {
            ready,
            downloading,
            leaf,
            apply_error,
        }
    }
}
pub struct DesktopUpdateView {
    runtime: Entity<DesktopUpdateRuntime>,
    config: DesktopUpdateConfig,
    _observe_runtime: Subscription,
    focus: FocusHandle,
    manual_only: bool,
}
impl DesktopUpdateView {
    pub fn new(
        runtime: Entity<DesktopUpdateRuntime>,
        config: DesktopUpdateConfig,
        cx: &mut Context<Self>,
    ) -> Self {
        let observe_runtime = cx.observe(&runtime, |_, _, cx| cx.notify());
        Self {
            runtime,
            config,
            _observe_runtime: observe_runtime,
            focus: cx.focus_handle(),
            manual_only: false,
        }
    }
    /// Place the existing banner outside the sidebar only for an explicit check
    /// in this window (e.g. an expanded app or a floating chat).
    pub fn manual_fallback(mut self) -> Self {
        self.manual_only = true;
        self
    }
    fn apply(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let feedback = (window.window_handle(), self.config.apply_error);
        self.runtime
            .update(cx, |runtime, cx| runtime.apply(feedback, cx));
    }
}
impl Render for DesktopUpdateView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let runtime = self.runtime.read(cx);
        if self.manual_only && !runtime.manual_banner_requested_in(window.window_handle()) {
            return div().hidden().into_any_element();
        }
        let snapshot = runtime.snapshot();
        let panel = match snapshot.as_ref() {
            DesktopUpdateSnapshot::Ready { version, .. } => {
                let hover_bg = cx.theme().sidebar_accent;
                let version_label = if version.starts_with('v') {
                    version.clone()
                } else {
                    format!("v{version}")
                };
                h_flex()
                    .id("desktop-update-sidebar-ready")
                    .debug_selector(|| "desktop-update-sidebar-ready".into())
                    .w_full()
                    .items_center()
                    .gap_4()
                    .px_3()
                    .py_2()
                    .rounded_xl()
                    .border_1()
                    .border_color(cx.theme().border)
                    .bg(cx.theme().muted.opacity(0.35))
                    .cursor_pointer()
                    .hover(move |this| this.bg(hover_bg))
                    .child(Icon::empty().path(self.config.leaf.clone()).size_5())
                    .child(
                        v_flex()
                            .min_w_0()
                            .flex_1()
                            .child(
                                div()
                                    .text_sm()
                                    .font_semibold()
                                    .child(self.config.ready.clone()),
                            )
                            .child(div().text_xs().opacity(0.6).child(version_label)),
                    )
                    .child(Icon::new(IconName::ArrowRight).size_5().opacity(0.6))
                    .on_click(cx.listener(|view, _, window, cx| view.apply(window, cx)))
                    .into_any_element()
            }
            DesktopUpdateSnapshot::Downloading { .. } => h_flex()
                .id("desktop-update-sidebar-downloading")
                .debug_selector(|| "desktop-update-sidebar-downloading".into())
                .w_full()
                .items_center()
                .gap_2()
                .px_3()
                .py_2()
                .rounded_xl()
                .border_1()
                .border_color(cx.theme().border)
                .bg(cx.theme().muted.opacity(0.35))
                .child(
                    div().size_5().flex().items_center().justify_center().child(
                        Spinner::new()
                            .icon(IconName::Loader)
                            .color(cx.theme().foreground.opacity(0.6)),
                    ),
                )
                .child(
                    div()
                        .min_w_0()
                        .flex_1()
                        .text_sm()
                        .opacity(0.6)
                        .child(self.config.downloading.clone()),
                )
                .into_any_element(),
            _ => return div().hidden().into_any_element(),
        };
        div()
            .track_focus(&self.focus)
            .flex_none()
            .px_2()
            .pb_2()
            .child(panel)
            .on_action(cx.listener(|view, _: &ApplyUpdate, window, cx| view.apply(window, cx)))
            .into_any_element()
    }
}
