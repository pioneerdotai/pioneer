//! Local playback for a single authorized artifact. Unlike the WebRTC call
//! surface this needs a demuxer, synchronized audio and seekable playback.
use gpui_kit::{component::theme::ActiveTheme, prelude::*, *};
use gpui_webview::WebView;
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    sync::{Arc, Mutex},
};
use wry::http::{Request, Response};

const PLAYER_URL: &str = "pioneervideo://localhost/";
const PAGE: &[u8] = include_bytes!("../assets/video-player/index.html");
const VIDEO_JS: &[u8] = include_bytes!("../assets/video-player/vendor/video.min.js");
const VIEWER_SCRIPT: &str = include_str!("../assets/video-player/viewer.js");
const PLAYER_CSP: &str = "default-src 'none'; script-src 'self' pioneervideo:; media-src 'self' pioneervideo:; style-src 'unsafe-inline'";

fn is_player_page(url: &str) -> bool {
    // WebView2 maps the custom protocol onto a localhost origin.
    matches!(
        url,
        PLAYER_URL | "http://pioneervideo.localhost/" | "https://pioneervideo.localhost/"
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PlayerEvent {
    Ready,
    Close,
}

fn player_event(request: &Request<String>) -> Option<PlayerEvent> {
    if !is_player_page(&request.uri().to_string()) {
        return None;
    }
    match request.body().as_str() {
        "ready" => Some(PlayerEvent::Ready),
        "close" => Some(PlayerEvent::Close),
        _ => None,
    }
}

pub(crate) struct VideoPlayer {
    webview: Entity<WebView>,
    appearance: serde_json::Value,
}

impl VideoPlayer {
    pub(crate) fn new(
        file: File,
        mime: &'static str,
        label: &str,
        window: &mut Window,
        cx: &mut App,
    ) -> wry::Result<(Self, tokio::sync::mpsc::Receiver<PlayerEvent>)> {
        let executor = cx.background_executor().clone();
        let file = Arc::new(Mutex::new(file));
        let (sender, receiver) = tokio::sync::mpsc::channel(2);
        let appearance = Self::appearance(label, cx);
        let script = VIEWER_SCRIPT.replace("__INITIAL_THEME__", &appearance.to_string());
        let builder = wry::WebViewBuilder::new()
            .with_visible(false)
            .with_focused(false)
            .with_incognito(true)
            .with_devtools(false)
            .with_clipboard(false)
            .with_navigation_handler(|url| url == "about:blank" || is_player_page(&url))
            .with_new_window_req_handler(|_, _| wry::NewWindowResponse::Deny)
            .with_initialization_script(script)
            .with_ipc_handler(move |request| {
                if let Some(event) = player_event(&request) {
                    let _ = sender.try_send(event);
                }
            })
            .with_asynchronous_custom_protocol(
                "pioneervideo".into(),
                move |_, request, responder| {
                    let file = file.clone();
                    executor
                        .spawn(async move {
                            let response =
                                serve(&file, mime, request).unwrap_or_else(|_| error_response(500));
                            responder.respond(response);
                        })
                        .detach();
                },
            )
            .with_url(PLAYER_URL);
        let view = WebView::build(builder, window, cx)?;
        view.set_visible(false)?;
        Ok((
            Self {
                webview: cx.new(|_| view),
                appearance,
            },
            receiver,
        ))
    }

    fn appearance(label: &str, cx: &App) -> serde_json::Value {
        let css = |color: Hsla| {
            let color = color.to_rgb();
            format!(
                "rgb({},{},{})",
                color.r * 255.,
                color.g * 255.,
                color.b * 255.
            )
        };
        let locale = rust_i18n::locale();
        serde_json::json!({
            "locale": if &*locale == "jp" { "ja" } else { &*locale },
            "background": css(cx.theme().background),
            "foreground": css(cx.theme().foreground),
            "close": label,
        })
    }

    pub(crate) fn surface(&mut self, label: &str, cx: &App) -> wry::Result<Entity<WebView>> {
        let appearance = Self::appearance(label, cx);
        let webview = self.webview.read(cx);
        if self.appearance != appearance {
            webview.evaluate_script(&format!(
                "window.dispatchEvent(new CustomEvent('pioneer-theme', {{detail:{appearance}}}));"
            ))?;
            self.appearance = appearance;
        }
        if !webview.visible() {
            webview.set_visible(true)?;
        }
        Ok(self.webview.clone())
    }
}

fn error_response(status: u16) -> Response<Vec<u8>> {
    Response::builder().status(status).body(Vec::new()).unwrap()
}

// Return inclusive offsets. WebKit probes bytes=0-1 before it requests media.
fn byte_range(header: &str, length: u64) -> Option<(u64, u64)> {
    let (start, end) = header.strip_prefix("bytes=")?.split_once('-')?;
    let last = length.checked_sub(1)?;
    if start.is_empty() {
        let suffix = end.parse::<u64>().ok()?;
        return (suffix > 0).then_some((length.saturating_sub(suffix), last));
    }
    let start = start.parse::<u64>().ok()?;
    let end = if end.is_empty() {
        last
    } else {
        end.parse::<u64>().ok()?.min(last)
    };
    (start <= end).then_some((start, end))
}

// The player and its dependencies are part of the binary. Only /clip
// needs access to the authorized artifact or the file's seek lock.
fn player_asset(request: &Request<Vec<u8>>) -> Option<Response<Vec<u8>>> {
    let (content_type, bytes) = match request.uri().path() {
        "/" | "" => ("text/html; charset=utf-8", PAGE),
        "/video.js" => ("text/javascript; charset=utf-8", VIDEO_JS),
        _ => return None,
    };
    Some(
        Response::builder()
            .header("Content-Type", content_type)
            .header("Content-Security-Policy", PLAYER_CSP)
            .header("X-Content-Type-Options", "nosniff")
            .header("Content-Length", bytes.len().to_string())
            .body(if request.method() == "HEAD" {
                Vec::new()
            } else {
                bytes.to_vec()
            })
            .unwrap(),
    )
}

fn serve(
    file: &Mutex<File>,
    mime: &str,
    request: Request<Vec<u8>>,
) -> std::io::Result<Response<Vec<u8>>> {
    if !matches!(request.method().as_str(), "HEAD" | "GET") {
        return Ok(error_response(405));
    }
    if let Some(response) = player_asset(&request) {
        return Ok(response);
    }
    if request.uri().path() != "/clip" {
        return Ok(error_response(404));
    }
    let mut file = file
        .lock()
        .map_err(|_| std::io::Error::other("Video closed"))?;
    let length = file.metadata()?.len();
    if !(1..=128 * 1024 * 1024).contains(&length) {
        return Ok(error_response(413));
    }
    let mut response = Response::builder()
        .header("Content-Type", mime)
        .header("Cache-Control", "no-store")
        .header("Accept-Ranges", "bytes");
    let (start, end) = if let Some(header) = request.headers().get("range") {
        let Some((start, end)) = header.to_str().ok().and_then(|v| byte_range(v, length)) else {
            return Ok(response
                .status(416)
                .header("Content-Range", format!("bytes */{length}"))
                .body(vec![])
                .unwrap());
        };
        let end = end.min(start + 2 * 1024 * 1024 - 1);
        response = response
            .status(206)
            .header("Content-Range", format!("bytes {start}-{end}/{length}"));
        (start, end)
    } else {
        (0, length - 1)
    };
    let size = end - start + 1;
    let mut bytes = Vec::new();
    if request.method() == "GET" {
        file.seek(SeekFrom::Start(start))?;
        bytes.resize(size as usize, 0);
        file.read_exact(&mut bytes)?;
    }
    Ok(response
        .header("Content-Length", size.to_string())
        .body(bytes)
        .unwrap())
}

#[cfg(test)]
mod tests {
    use super::{
        PLAYER_URL, PlayerEvent, Request, VIDEO_JS, byte_range, player_asset, player_event,
    };

    #[test]
    fn local_videojs_asset_handles_head_and_get_without_accessing_the_clip() {
        let request = |path: &str, method: &str| {
            Request::builder()
                .uri(path)
                .method(method)
                .body(Vec::new())
                .unwrap()
        };
        let html = player_asset(&request("/", "GET")).unwrap();
        let html = std::str::from_utf8(html.body()).unwrap();
        assert!(html.contains(r#"src="/video.js""#));
        assert!(html.contains("<video-skin>"));
        assert!(!html.contains("https://"));
        let head = player_asset(&request("/video.js", "HEAD")).unwrap();
        assert!(head.body().is_empty());
        assert_eq!(
            head.headers()["Content-Length"].to_str().unwrap(),
            VIDEO_JS.len().to_string()
        );
        let js = player_asset(&request("/video.js", "GET")).unwrap();
        assert_eq!(
            js.headers()["Content-Type"],
            "text/javascript; charset=utf-8"
        );
        assert_eq!(js.body().as_slice(), VIDEO_JS);
        assert!(player_asset(&request("/clip", "GET")).is_none());
        assert!(player_asset(&request("/unknown", "GET")).is_none());
    }

    #[test]
    fn accepts_only_player_controls_from_the_viewer_document() {
        let event = |url: &str, body: &str| {
            player_event(&Request::builder().uri(url).body(body.to_owned()).unwrap())
        };
        for url in [
            PLAYER_URL,
            "http://pioneervideo.localhost/",
            "https://pioneervideo.localhost/",
        ] {
            assert_eq!(event(url, "ready"), Some(PlayerEvent::Ready));
            assert_eq!(event(url, "close"), Some(PlayerEvent::Close));
            assert_eq!(event(url, "close-other"), None);
        }
        for url in [
            "about:blank",
            "pioneervideo://localhost/clip",
            "https://example.org/",
            "other://pioneervideo.localhost/",
        ] {
            assert_eq!(event(url, "close"), None);
        }
    }

    #[test]
    fn handles_probes_seeks_and_invalid_ranges() {
        assert_eq!(byte_range("bytes=0-1", 100), Some((0, 1)));
        assert_eq!(byte_range("bytes=21-", 100), Some((21, 99)));
        assert_eq!(byte_range("bytes=-4", 100), Some((96, 99)));
        for header in ["bytes=100-", "bytes=2-1", "bytes=-0", "bytes=1-2,3-4"] {
            assert_eq!(byte_range(header, 100), None);
        }
    }
}
