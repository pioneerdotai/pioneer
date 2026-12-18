//! A temporary, window-local screen. The originating view stays mounted.
use gpui_kit::{
    component::{IconName, button::Button, theme::ActiveTheme},
    prelude::*,
    *,
};
use pioneer_desktop_thread::{CloseFileViewer, FileViewerControls, media_icon_button};

pub(crate) struct FileViewer {
    controls: Entity<FileViewerControls>,
    _close_request: Subscription,
    content: AnyView,
    focus: FocusHandle,
    previous_focus: Option<FocusHandle>,
}

impl FileViewer {
    pub(crate) fn new<T: 'static>(
        content: AnyView,
        controls: Entity<FileViewerControls>,
        close: fn(&mut T, &mut Window, &mut Context<T>),
        window: &mut Window,
        cx: &mut Context<T>,
    ) -> Self {
        let close_request = cx.subscribe_in(&controls, window, move |owner, _, _, window, cx| {
            close(owner, window, cx);
        });
        let previous_focus = window.focused(cx);
        let focus = cx.focus_handle();
        window.focus(&focus, cx);
        Self {
            controls,
            _close_request: close_request,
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

    pub(crate) fn render(&self, cx: &mut App) -> AnyElement {
        let label = t!("file_viewer.close").to_string();
        if self.controls.read(cx).close_label != label {
            self.controls
                .update(cx, |controls, _| controls.close_label = label.clone());
        }
        let escape = self.controls.clone();
        let button = self.controls.clone();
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
            .on_key_down(move |event: &KeyDownEvent, window, cx| {
                if event.keystroke.key == "escape" {
                    window.prevent_default();
                    cx.stop_propagation();
                    escape.update(cx, |_, cx| cx.emit(CloseFileViewer));
                }
            })
            .child(self.content.clone())
            .when(!self.controls.read(cx).embedded_close, |viewer| {
                viewer.child(
                    media_icon_button(
                        Button::new("file-viewer-close")
                            .debug_selector(|| "file-viewer-close".into())
                            .icon(IconName::Close)
                            .tooltip(label.clone())
                            .accessibility_label(label)
                            .on_click(move |_, _, cx| {
                                cx.stop_propagation();
                                button.update(cx, |_, cx| cx.emit(CloseFileViewer));
                            }),
                        cx,
                    )
                    .absolute()
                    .top_4()
                    .right_4(),
                )
            })
            .into_any_element()
    }
}
