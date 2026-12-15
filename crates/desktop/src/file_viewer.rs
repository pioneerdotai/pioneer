//! A temporary, window-local screen. The originating view stays mounted.
use gpui_kit::{
    component::{
        IconName,
        button::{Button, ButtonVariants},
        theme::ActiveTheme,
    },
    prelude::*,
    *,
};

pub(crate) struct FileViewer {
    content: AnyView,
    focus: FocusHandle,
    previous_focus: Option<FocusHandle>,
}

impl FileViewer {
    pub(crate) fn new(content: AnyView, window: &mut Window, cx: &mut App) -> Self {
        let previous_focus = window.focused(cx);
        let focus = cx.focus_handle();
        window.focus(&focus, cx);
        Self {
            content,
            focus,
            previous_focus,
        }
    }

    pub(crate) fn restore_focus(self, window: &mut Window, cx: &mut App) {
        if let Some(previous) = self.previous_focus {
            window.focus(&previous, cx);
        }
    }

    pub(crate) fn render<T: 'static>(
        &self,
        close: fn(&mut T, &mut Window, &mut Context<T>),
        cx: &mut Context<T>,
    ) -> AnyElement {
        let label = t!("file_viewer.close").to_string();
        div()
            .id("file-viewer")
            .debug_selector(|| "file-viewer".into())
            .relative()
            .size_full()
            .min_w_0()
            .min_h_0()
            .overflow_hidden()
            .bg(cx.theme().background)
            .track_focus(&self.focus)
            .on_key_down(cx.listener(move |owner, event: &KeyDownEvent, window, cx| {
                if event.keystroke.key == "escape" {
                    window.prevent_default();
                    cx.stop_propagation();
                    close(owner, window, cx);
                }
            }))
            .child(self.content.clone())
            .child(
                div()
                    .absolute()
                    .top_4()
                    .right_4()
                    .rounded_full()
                    .shadow_md()
                    .child(
                        Button::new("file-viewer-close")
                            .debug_selector(|| "file-viewer-close".into())
                            .icon(IconName::Close)
                            .primary()
                            .rounded_full()
                            .bg(cx.theme().foreground)
                            .text_color(cx.theme().background)
                            .tooltip(label.clone())
                            .accessibility_label(label)
                            .on_click(cx.listener(move |owner, _, window, cx| {
                                cx.stop_propagation();
                                close(owner, window, cx);
                            })),
                    ),
            )
            .into_any_element()
    }
}
