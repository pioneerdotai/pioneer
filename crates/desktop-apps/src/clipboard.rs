//! Clipboard bytes stay in the system WebView. Only a decision about one native
//! read request crosses into GPUI. WKWebView already owns its Paste prompt.
#[cfg(any(target_os = "linux", target_os = "windows"))]
use gpui_kit::{App, Context, PromptButton, PromptLevel, Task, Window};
use std::{
    cell::{Cell, RefCell},
    rc::{Rc, Weak},
};

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "windows")]
mod windows;

#[derive(Default)]
pub(super) struct Session {
    pub(super) gate: Rc<Gate>,
    #[cfg(any(target_os = "linux", target_os = "windows"))]
    _listener: Option<Task<()>>,
}

impl Session {
    pub(super) fn set_visible(&self, visible: bool) {
        self.gate.visible.set(visible);
        if !visible {
            self.gate.cancel();
        }
    }

    #[cfg(any(target_os = "linux", target_os = "windows"))]
    pub(super) fn install(
        &mut self,
        view: &wry::WebView,
        origin: url::Origin,
        window: &Window,
        cx: &Context<super::AppView>,
    ) -> wry::Result<()> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let gate = self.gate.clone();
        let site = origin.ascii_serialization();
        let ask = move |uri: &str, answer: Answer| {
            if let Some(request) = gate.request(&origin, uri, answer) {
                // Never enter GPUI from a browser callback, or queue a second prompt.
                let _ = tx.try_send(request);
            }
        };
        #[cfg(target_os = "linux")]
        linux::install(view, ask);
        #[cfg(target_os = "windows")]
        windows::install(view, ask)?;

        self._listener = Some(cx.spawn_in(window, async move |owner, cx| {
            while let Some(request) = rx.recv().await {
                let prompt = owner.update_in(cx, |app, window, cx| {
                    if !request.pending() || window.has_active_prompt() {
                        return None;
                    }
                    let source = app.paste_source(window, cx)?;
                    let detail = format!("{site}\n{}", source.attachment.app_name);
                    Some(window.prompt(
                        PromptLevel::Info,
                        &t!("apps.clipboard_question").to_string(),
                        Some(&detail),
                        &[
                            PromptButton::cancel(t!("apps.clipboard_cancel").to_string()),
                            PromptButton::new(t!("apps.clipboard_once").to_string()),
                        ],
                        cx,
                    ))
                });
                if let Ok(Some(prompt)) = prompt
                    && matches!(prompt.await, Ok(1))
                    && owner
                        .update_in(cx, |app, window, cx| app.paste_source(window, cx).is_some())
                        .unwrap_or(false)
                {
                    request.resolve(true);
                }
                // Cancellation, prompt failure and a disappearing window all deny on drop.
            }
        }));
        Ok(())
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.set_visible(false);
    }
}

#[cfg(any(target_os = "linux", target_os = "windows"))]
impl super::AppView {
    fn paste_source(&self, window: &Window, cx: &App) -> Option<super::AppViewContextSource> {
        if !self.visible
            || !self.page_ready
            || !window.is_visible()
            || !window.is_window_active()
            || !self.webview.as_ref()?.read(cx).visible()
        {
            return None;
        }
        self.client.app_view_context_source(self.ticket)
    }
}

// One gate per retained WebView. Never carry consent across even a same-origin
// navigation, a hide/show cycle, or a native view replacement.
#[derive(Default)]
pub(super) struct Gate {
    visible: Cell<bool>,
    loaded: Cell<bool>,
    pending: RefCell<Weak<Request>>,
}

impl Gate {
    pub(super) fn set_loaded(&self, loaded: bool) {
        self.loaded.set(loaded);
        if !loaded {
            self.cancel();
        }
    }

    fn cancel(&self) {
        let request = self.pending.borrow().upgrade();
        if let Some(request) = request {
            request.resolve(false);
        }
    }

    #[cfg(any(target_os = "linux", target_os = "windows", test))]
    fn request(&self, origin: &url::Origin, uri: &str, answer: Answer) -> Option<Rc<Request>> {
        let request = Rc::new(Request(RefCell::new(Some(answer))));
        if !self.visible.get() || !self.loaded.get() || self.pending.borrow().upgrade().is_some() {
            return None;
        }
        let url = url::Url::parse(uri).ok()?;
        if !matches!(url.scheme(), "https" | "http")
            || url.origin() != *origin
            || !url.username().is_empty()
            || url.password().is_some()
            || url
                .path()
                .starts_with(pioneer_client::apps::APP_VIEW_BOOTSTRAP_PATH)
        {
            return None;
        }
        self.pending.replace(Rc::downgrade(&request));
        Some(request)
    }
}

type Answer = Box<dyn FnOnce(bool)>;
struct Request(RefCell<Option<Answer>>);

impl Request {
    #[cfg(any(target_os = "linux", target_os = "windows", test))]
    fn pending(&self) -> bool {
        self.0.borrow().is_some()
    }

    fn resolve(&self, allow: bool) {
        let answer = self.0.borrow_mut().take();
        if let Some(answer) = answer {
            answer(allow);
        }
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        self.resolve(false);
    }
}

// Keep WebView2's other shortcuts. Ctrl+Shift+R and Ctrl+Shift+C would
// otherwise reload the App or open the browser inspector.
#[cfg(any(target_os = "windows", test))]
fn app_shortcut(key: u32, ctrl: bool, shift: bool, alt: bool) -> bool {
    ctrl && shift && !alt && (key == u32::from(b'R') || key == u32::from(b'C'))
}

#[cfg(test)]
mod tests;
