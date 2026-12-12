use super::Answer;
use gtk::prelude::{ObjectExt, WidgetExt};
use webkit2gtk::{PermissionRequestExt, WebViewExt};
use wry::WebViewExtUnix;

pub(super) fn install(view: &wry::WebView, ask: impl Fn(&str, Answer) + 'static) {
    view.webview()
        .connect_permission_request(move |page, request| {
            // The bindings stop at WebKitGTK 2.40. The 2.42 clipboard request
            // appears as PermissionKind::Other in Wry, along with unrelated permissions.
            if request.type_().name() != "WebKitClipboardPermissionRequest" {
                return false;
            }
            if !page.is_mapped() || !page.has_focus() {
                request.deny();
                return true;
            }
            let request = request.clone();
            ask(
                page.uri().as_deref().unwrap_or_default(),
                Box::new(move |allow| {
                    if allow {
                        request.allow();
                    } else {
                        request.deny();
                    }
                }),
            );
            true
        });
}
