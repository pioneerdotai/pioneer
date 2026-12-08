//! Desktop App presentation. The retained WebView moves; execution belongs to Gateway.
#[macro_use]
extern crate rust_i18n;
rust_i18n::i18n!("locales", fallback = "en");
use gpui_kit::component::{theme::ActiveTheme, *};
use gpui_kit::{prelude::*, *};
use gpui_webview::WebView;
use pioneer_client::{apps::AppViewContextSource, core::ClientCore};
use pioneer_observability::{app_startup::AppTrace, scenario::Outcome};
use std::{sync::Arc, time::Duration};
mod view_bridge;
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum AppPlacement {
    Bottom,
    Right,
    Expanded,
}
pub enum AppViewEvent {
    Placement,
    Close,
}
/// A validated WebView request and the source view's current placement.
pub struct AppThreadRequest {
    pub source: AppViewContextSource,
    pub thread_id: Option<String>,
    pub authorization: u64,
    pub exact_read: bool,
    pub view_id: EntityId,
    pub placement: AppPlacement,
}

type AppThreadOpen = Task<Result<(), &'static str>>;
type AppThreadOpener =
    Box<dyn Fn(AppThreadRequest, &mut Window, &mut App) -> Result<AppThreadOpen, &'static str>>;

pub struct AppView {
    open_thread: AppThreadOpener,
    client: Arc<ClientCore>,
    ticket: u64,
    placement: AppPlacement,
    publication: Option<pioneer_client::apps::AppViewPublication>,
    webview: Option<Entity<WebView>>,
    context: Option<wry::WebContext>,
    _storage: tempfile::TempDir,
    visible: bool,
    focus: FocusHandle,
    theme_snapshot: serde_json::Value,
    locale_lang: String,
    _theme: Subscription,
    document_loaded: Arc<std::sync::atomic::AtomicBool>,
    document_binding: Arc<std::sync::Mutex<view_bridge::DocumentBinding>>,
    page_ready: bool,
    host_requests: Option<Task<()>>,
    pending_thread_lookups: usize,
    _poll: Option<Task<()>>,
    failed: bool,
    opening: Option<AppTrace>,
    publication_wait: Option<AppTrace>,
    render_wait: Option<AppTrace>,
}
impl EventEmitter<AppViewEvent> for AppView {}
impl Drop for AppView {
    fn drop(&mut self) {
        for mut wait in [self.publication_wait.take(), self.render_wait.take()]
            .into_iter()
            .flatten()
        {
            wait.finish(Outcome::CancelledWaiter);
        }
        if let Some(mut trace) = self.opening.take() {
            trace.finish(Outcome::CancelledWaiter);
        }
        self.client.close_app_view(self.ticket);
    }
}
impl AppView {
    pub fn new(
        client: Arc<ClientCore>,
        workspace: String,
        app: String,
        open_thread: AppThreadOpener,
        window: &mut Window,
        cx: &mut App,
    ) -> anyhow::Result<Entity<Self>> {
        let mut opening = AppTrace::start("desktop.open_app");
        let setup = opening.stage("desktop.open_app_setup");
        let result = setup.correlation().run(|| {
            let storage = tempfile::tempdir()?;
            let ticket = client.begin_app_view_with_origins(
                workspace,
                app,
                local_origin_supported(),
                true,
            )?;
            Ok::<_, anyhow::Error>((storage, ticket))
        });
        setup.result(&result);
        if result.is_err() {
            opening.finish(Outcome::Failed);
        }
        let (storage, ticket) = result?;
        let mut updates = client.app_view_updates(ticket);
        Ok(cx.new(|cx: &mut Context<Self>| {
            let poll = cx.spawn_in(window, async move |owner, cx| {
                loop {
                    let timer = cx.background_executor().timer(Duration::from_millis(500));
                    if let Some(receiver) = &mut updates {
                        tokio::select! {
                            _ = timer => {},
                            result = receiver.changed() => {
                                if result.is_err() {
                                    updates = None;
                                }
                            }
                        }
                    } else {
                        timer.await;
                    }
                    if owner
                        .update_in(cx, |view, window, cx| view.refresh(window, cx))
                        .is_err()
                    {
                        break;
                    }
                }
            });
            let theme_subscription =
                cx.observe_global_in::<gpui_kit::component::Theme>(window, |view, _, cx| {
                    view.theme_snapshot = theme_snapshot(cx);
                    view.apply_theme(cx);
                    cx.notify();
                });
            Self {
                open_thread,
                client,
                ticket,
                placement: AppPlacement::Expanded,
                publication: None,
                webview: None,
                context: None,
                _storage: storage,
                visible: true,
                focus: cx.focus_handle(),
                theme_snapshot: theme_snapshot(cx),
                locale_lang: rust_i18n::locale().to_string(),
                _theme: theme_subscription,
                document_loaded: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                document_binding: Default::default(),
                page_ready: false,
                host_requests: None,
                pending_thread_lookups: 0,
                _poll: Some(poll),
                failed: false,
                publication_wait: Some(opening.stage("desktop.wait_for_publication")),
                render_wait: None,
                opening: Some(opening),
            }
        }))
    }
    pub fn placement(&self) -> AppPlacement {
        self.placement
    }
    pub fn set_visible(&mut self, visible: bool, cx: &mut Context<Self>) {
        if self.visible == visible {
            return;
        }
        self.visible = visible;
        self.sync_webview_visibility(cx);
        cx.notify();
    }
    fn sync_webview_visibility(&self, cx: &mut App) {
        let visible = self.visible && self.page_ready;
        if let Some(view) = &self.webview
            && view.read(cx).visible() != visible
        {
            view.update(cx, |view, cx| {
                let _ = view.set_visible(visible);
                // Showing a retained native view must run geometry prepaint.
                cx.notify();
            });
        }
    }
    pub fn hide(&self, cx: &App) {
        if let Some(view) = &self.webview {
            let _ = view.read(cx).set_visible(false);
        }
    }
    fn close(&mut self, cx: &mut Context<Self>) {
        self.hide(cx);
        self.visible = false;
        self.host_requests.take();
        cx.emit(AppViewEvent::Close);
    }
    fn place(&mut self, placement: AppPlacement, cx: &mut Context<Self>) {
        if self.placement == placement {
            return;
        }
        self.placement = placement;
        if let Some(view) = &self.webview {
            // Reuse the loaded page, but remeasure it in the new panel.
            view.update(cx, |_, cx| cx.notify());
        }
        cx.emit(AppViewEvent::Placement);
        cx.notify();
    }
    // Native IPC wakes this task immediately; view commands never wait for
    // the publication/theme refresh timer. Dropping the view cancels reception.
    fn lookup_floating_thread(
        &self,
        request: &view_bridge::Request,
        cx: &App,
    ) -> Option<(u64, Result<Task<Result<(), &'static str>>, &'static str>)> {
        let view_bridge::Command::OpenFloatingThread(Ok((Some(thread), _))) = request.command()
        else {
            return None;
        };
        let authorization = self.client.authorization_connection_generation();
        let workspace = self
            .client
            .app_view_context_source(self.ticket)
            .filter(|_| self.visible)?
            .workspace_id;
        if self
            .client
            .workspace_tree(&workspace)
            .is_some_and(|tree| tree.snapshot().threads_by_id.contains_key(thread))
        {
            return None;
        }
        if self.pending_thread_lookups >= 16 {
            return Some((authorization, Err("host.floating_thread_unavailable")));
        }
        let client = self.client.clone();
        let thread = thread.clone();
        let ticket = self.ticket;
        let lookup =
            cx.background_spawn(
                async move { client.read_app_view_thread(ticket, &workspace, &thread) },
            );
        Some((authorization, Ok(lookup)))
    }

    fn handle_view_request(
        &mut self,
        request: view_bridge::Request,
        lookup: Option<(u64, Result<(), &'static str>)>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.webview.is_none()
            || !request.is_current(&self.document_binding.lock().unwrap())
            || self.client.app_view_context_source(self.ticket).is_none()
        {
            return;
        }
        let lookup = if lookup.is_none()
            && let Some((authorization, task)) = self.lookup_floating_thread(&request, cx)
        {
            match task {
                Ok(task) => {
                    self.pending_thread_lookups += 1;
                    cx.spawn_in(window, async move |owner, cx| {
                        let result = task.await;
                        let _ = owner.update_in(cx, |view, window, cx| {
                            view.pending_thread_lookups -= 1;
                            view.handle_view_request(
                                request,
                                Some((authorization, result)),
                                window,
                                cx,
                            );
                        });
                    })
                    .detach();
                    return;
                }
                Err(error) => Some((authorization, Err(error))),
            }
        } else {
            lookup
        };
        match request.command() {
            view_bridge::Command::OpenFloatingThread(options) => {
                let result = (|| {
                    let (thread, context) = options.as_ref().map_err(|_| "host.invalid_context")?;
                    let authorization = self.client.authorization_connection_generation();
                    if let Some((expected, result)) = lookup {
                        if expected != authorization {
                            return Err("host.app_view_unavailable");
                        }
                        result?;
                    }
                    let mut source = self
                        .client
                        .app_view_context_source(self.ticket)
                        .filter(|_| self.visible)
                        .ok_or("host.app_view_unavailable")?;
                    source.attachment.context = context.clone();
                    if !source.attachment.is_valid() {
                        return Err("host.invalid_context");
                    }
                    (self.open_thread)(
                        AppThreadRequest {
                            source,
                            thread_id: thread.clone(),
                            authorization,
                            exact_read: lookup.is_some(),
                            view_id: cx.entity_id(),
                            placement: self.placement,
                        },
                        window,
                        cx,
                    )
                })();
                let opening = result.unwrap_or_else(|error| Task::ready(Err(error)));
                cx.spawn(async move |owner, cx| {
                    let result = opening.await;
                    let _ = owner.update(cx, |view, cx| {
                        if request.is_current(&view.document_binding.lock().unwrap())
                            && let (Some(webview), Some(publication)) =
                                (&view.webview, &view.publication)
                        {
                            let response =
                                request.floating_thread_response(publication.direct(), result);
                            let _ = webview.read(cx).evaluate_script(&response);
                        }
                    });
                })
                .detach();
                return;
            }
            view_bridge::Command::SetPlacement(placement) => self.place(*placement, cx),
            view_bridge::Command::Close => {
                self.close(cx);
                return;
            }
        }
        if let Some(view) = &self.webview {
            let direct = self
                .publication
                .as_ref()
                .expect("ready publication")
                .direct();
            if let Some(response) = request.response(direct) {
                let _ = view.read(cx).evaluate_script(&response);
            }
        }
    }
    fn apply_theme(&self, cx: &App) {
        if let Some(view) = &self.webview {
            let view = view.read(cx);
            apply_native_theme(view, cx);
            let publication = self.publication.as_ref().expect("ready publication");
            let script = if publication.direct() {
                direct_theme_script(
                    &self.theme_snapshot,
                    publication.url.as_ref().expect("ready URL").expose_secret(),
                )
            } else {
                theme_script(&self.theme_snapshot)
            };
            let _ = view.evaluate_script(&script);
        }
    }
    fn apply_locale(&self, cx: &App) {
        if let Some(view) = &self.webview {
            let publication = self.publication.as_ref().expect("ready publication");
            let direct_origin = publication.direct().then(|| {
                url::Url::parse(publication.url.as_ref().expect("ready URL").expose_secret())
                    .expect("valid direct App View URL")
                    .origin()
                    .ascii_serialization()
            });
            let _ = view
                .read(cx)
                .evaluate_script(&locale_script(&self.locale_lang, direct_origin.as_deref()));
        }
    }
    fn refresh(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let next = self.client.app_view_publication(self.ticket);
        let changed = self
            .publication
            .as_ref()
            .map(|p| (&p.state, &p.title, &p.url, &p.base_url))
            != next
                .as_ref()
                .map(|p| (&p.state, &p.title, &p.url, &p.base_url));
        self.publication = next;
        if let Some(publication) = &self.publication
            && publication.state != "loading"
            && let Some(mut wait) = self.publication_wait.take()
        {
            wait.finish(if publication.state == "ready" {
                Outcome::Confirmed
            } else {
                Outcome::Failed
            });
        }
        if self.publication.as_ref().is_none_or(|p| p.state != "ready") {
            self.hide(cx);
            if self.webview.take().is_some() {
                self.document_binding.lock().unwrap().invalidate();
            }
            self.page_ready = false;
            if let Some(mut wait) = self.render_wait.take() {
                wait.finish(Outcome::Failed);
            }
            self.host_requests.take();
            if changed {
                cx.notify();
            }
            return;
        }
        let lang = rust_i18n::locale();
        let locale_changed = self.locale_lang != &*lang;
        if locale_changed {
            self.locale_lang = lang.to_string();
        }
        let mut mounted = false;
        if self.webview.is_none() && !self.failed {
            let url = self
                .publication
                .as_ref()
                .and_then(|p| p.url.as_ref())
                .map(|u| u.expose_secret().to_owned());
            if let Some(url) = url {
                self.document_loaded = Arc::new(std::sync::atomic::AtomicBool::new(false));
                self.theme_snapshot = theme_snapshot(cx);
                let publication = self.publication.as_ref().expect("ready publication");
                let build = self
                    .opening
                    .as_ref()
                    .map(|trace| trace.stage("desktop.webview_build"));
                let page_trace = build
                    .as_ref()
                    .map(|trace| trace.stage("desktop.prepare_document"));
                let page = app_page(
                    &url,
                    publication.base_url.as_ref().map(|u| u.expose_secret()),
                    publication.direct(),
                    &t!("apps.view_title").to_string(),
                    &self.theme_snapshot,
                );
                if let Some(trace) = page_trace {
                    trace.result(&page);
                }
                let result = page.and_then(|page| {
                    let mut context_trace = build
                        .as_ref()
                        .map(|trace| trace.stage("desktop.web_context"));
                    let context = self
                        .context
                        .insert(wry::WebContext::new(Some(self._storage.path().to_owned())));
                    if let Some(trace) = &mut context_trace {
                        trace.finish(Outcome::Confirmed);
                    }
                    let document_loaded = self.document_loaded.clone();
                    let document_binding = self.document_binding.clone();
                    let builder = page
                        .configure(
                            wry::WebViewBuilder::new_with_web_context(context),
                            publication.development,
                        )
                        .with_background_color(native_background(cx))
                        .with_on_page_load_handler(move |event, _| match event {
                            wry::PageLoadEvent::Started => {
                                document_binding.lock().unwrap().begin_document();
                                document_loaded.store(false, std::sync::atomic::Ordering::Release);
                            }
                            wry::PageLoadEvent::Finished => {
                                document_loaded.store(true, std::sync::atomic::Ordering::Release);
                            }
                        });
                    let bridge_trace = build
                        .as_ref()
                        .map(|trace| trace.stage("desktop.webview_bridge"));
                    let bridge = view_bridge::install(
                        builder,
                        publication.direct(),
                        &url,
                        self.document_binding.clone(),
                    );
                    if let Some(trace) = bridge_trace {
                        trace.result(&bridge);
                    }
                    let (builder, requests) = bridge?;
                    let native_trace = build
                        .as_ref()
                        .map(|trace| trace.stage("desktop.webview_native_create"));
                    let native = WebView::build(builder, window, cx);
                    if let Some(trace) = native_trace {
                        trace.result(&native);
                    }
                    Ok((native, requests))
                });
                if let Some(mut trace) = build {
                    trace.finish(if matches!(&result, Ok((Ok(_), _))) {
                        Outcome::Confirmed
                    } else {
                        Outcome::Failed
                    });
                }
                match result {
                    Ok((Ok(view), mut host_requests)) => {
                        let mut mount = self
                            .opening
                            .as_ref()
                            .map(|trace| trace.stage("desktop.mount_webview"));
                        apply_native_theme(&view, cx);
                        self.webview = Some(cx.new(|_| view));
                        self.host_requests = Some(cx.spawn_in(window, async move |owner, cx| {
                            while let Some(request) = host_requests.recv().await {
                                if owner
                                    .update_in(cx, |view, window, cx| {
                                        view.handle_view_request(request, None, window, cx);
                                    })
                                    .is_err()
                                {
                                    break;
                                }
                            }
                        }));
                        if let Some(trace) = &mut mount {
                            trace.finish(Outcome::Confirmed);
                        }
                        self.render_wait = self
                            .opening
                            .as_ref()
                            .map(|trace| trace.stage("desktop.wait_for_webview_render"));
                        mounted = true;
                    }
                    _ => self.failed = true,
                }
            }
        }
        let loaded = self
            .document_loaded
            .swap(false, std::sync::atomic::Ordering::AcqRel);
        if let Some(view) = &self.webview
            && self
                .publication
                .as_ref()
                .is_some_and(|publication| publication.direct())
        {
            let script = self.document_binding.lock().unwrap().challenge_script();
            if let Some(script) = script {
                let _ = view.read(cx).evaluate_script(&script);
            }
        }
        if loaded {
            self.page_ready = true;
            self.apply_theme(cx);
        }
        if loaded || locale_changed {
            self.apply_locale(cx);
        }
        self.sync_webview_visibility(cx);
        if changed || mounted || loaded || self.failed {
            cx.notify();
        }
    }
}
impl Render for AppView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if let Some(opening) = self.opening.as_mut() {
            if self.webview.is_some() && self.page_ready {
                if let Some(mut wait) = self.render_wait.take() {
                    wait.finish(Outcome::Confirmed);
                }
                opening.finish(Outcome::Confirmed);
                self.opening.take();
            } else if self.failed
                || self
                    .publication
                    .as_ref()
                    .is_some_and(|p| !matches!(p.state.as_str(), "loading" | "ready"))
            {
                let reason = match self.publication.as_ref().map(|view| view.state.as_str()) {
                    Some("offline") => "offline",
                    Some("denied") => "denied",
                    Some("unavailable") => "unavailable",
                    _ if self.failed => "webview_failed",
                    _ => "client_open_failed",
                };
                opening.detail(reason);
                opening.finish(Outcome::Failed);
                self.opening.take();
            }
        }
        let expanded = self.placement == AppPlacement::Expanded;
        let content = if let Some(view) = &self.webview
            && self.page_ready
        {
            view.clone().into_any_element()
        } else {
            let state = self
                .publication
                .as_ref()
                .map(|p| p.state.as_str())
                .unwrap_or("loading");
            let dark = cx.theme().mode.is_dark();
            let splash = div().size_full().flex().items_center().justify_center();
            if (state == "loading" || self.webview.is_some()) && !self.failed {
                splash
                    .child(
                        Icon::default()
                            .path("icons/layout-grid-circles.svg")
                            .size(px(32.))
                            .text_color(rgba(if dark { 0xffffff66 } else { 0x00000066 })),
                    )
                    .into_any_element()
            } else {
                splash
                    .p_4()
                    .child(
                        div()
                            .w_full()
                            .max_w(px(360.))
                            .text_center()
                            .text_size(px(14.))
                            .text_color(rgba(if dark { 0xffffff99 } else { 0x00000099 }))
                            .child(
                                t!(match state {
                                    "offline" => "apps.offline",
                                    "denied" => "apps.denied",
                                    "unavailable" => "apps.unavailable",
                                    _ => "apps.failed",
                                })
                                .to_string(),
                            ),
                    )
                    .into_any_element()
            }
        };
        let content_region = div().flex_1().min_h_0().child(content);
        v_flex()
            .track_focus(&self.focus)
            .size_full()
            .min_h_0()
            .min_w_0()
            .overflow_hidden()
            .bg(cx.theme().background)
            // The resizable owns the one-pixel seam. Reserve its width without
            // painting a second translucent line over it. Native WebViews must
            // stay inside this inset, including beside a bottom-docked App.
            .when(!expanded, |panel| panel.pl(px(1.)))
            .when(self.placement == AppPlacement::Bottom, |panel| {
                panel.pt(px(1.))
            })
            .child(content_region)
    }
}

impl Focusable for AppView {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus.clone()
    }
}

fn apply_native_theme(view: &WebView, cx: &App) {
    let _ = view.set_theme(if cx.theme().mode.is_dark() {
        wry::Theme::Dark
    } else {
        wry::Theme::Light
    });
    let _ = view.set_background_color(native_background(cx));
}

fn native_background(cx: &App) -> wry::RGBA {
    let color = cx.theme().background.to_rgb();
    let byte = |component: f32| (component.clamp(0., 1.) * 255.).round() as u8;
    (byte(color.r), byte(color.g), byte(color.b), byte(color.a))
}

// Serialize the complete native theme instead of maintaining a second list of
// colors. New Theme fields, configs and nested tokens cross the bridge intact.
fn theme_snapshot(cx: &App) -> serde_json::Value {
    let mut snapshot = serde_json::to_value(cx.theme()).expect("theme serialization");
    snapshot["semantic_tokens"] =
        serde_json::to_value(cx.theme().semantic_tokens()).expect("semantic theme serialization");
    snapshot
}

fn local_origin_supported() -> bool {
    #[cfg(target_os = "macos")]
    {
        // macOS resolves *.localhost to loopback starting in Tahoe.
        sysinfo::System::os_version()
            .and_then(|version| version.split('.').next()?.parse::<u32>().ok())
            .is_some_and(|major| major >= 26)
    }
    #[cfg(not(target_os = "macos"))]
    {
        true
    }
}

enum AppDocument {
    Url(String),
    Html(String),
}

struct AppPage {
    document: AppDocument,
    navigate: Box<dyn Fn(String) -> bool>,
    theme_script: String,
    locale_script: String,
    surface_script: String,
}

impl AppPage {
    fn configure<'a>(
        self,
        builder: wry::WebViewBuilder<'a>,
        development: bool,
    ) -> wry::WebViewBuilder<'a> {
        let builder = builder
            .with_incognito(true)
            .with_devtools(development)
            .with_clipboard(false)
            .with_visible(false)
            .with_download_started_handler(|_, _| false)
            .with_new_window_req_handler(|_, _| wry::NewWindowResponse::Deny)
            .with_navigation_handler(self.navigate)
            .with_initialization_script_for_main_only(self.surface_script, false)
            .with_initialization_script(self.theme_script)
            .with_initialization_script(self.locale_script);
        match self.document {
            AppDocument::Url(url) => builder.with_url(url),
            AppDocument::Html(html) => builder.with_html(html),
        }
    }
}

fn app_page(
    url: &str,
    prefix: Option<&str>,
    direct: bool,
    title: &str,
    palette: &serde_json::Value,
) -> anyhow::Result<AppPage> {
    let (document, navigate, theme_script): (_, Box<dyn Fn(String) -> bool>, _) = if direct {
        let parsed = url::Url::parse(url)?;
        anyhow::ensure!(
            matches!(parsed.scheme(), "http" | "https") && parsed.host().is_some(),
            "invalid direct App View URL"
        );
        let origin = parsed.origin();
        let initial_url = parsed.clone();
        let managed = parsed
            .path()
            .starts_with(pioneer_client::apps::APP_VIEW_BOOTSTRAP_PATH);
        // Top-level navigation stays on this origin. Subresources, fetch and
        // WebSockets use the browser's ordinary policies, without interception.
        let navigate = Box::new(move |candidate: String| {
            url::Url::parse(&candidate).is_ok_and(|next| {
                next.origin() == origin
                    && next.username().is_empty()
                    && next.password().is_none()
                    && (!managed
                        || !next
                            .path()
                            .starts_with(pioneer_client::apps::APP_VIEW_BOOTSTRAP_PATH)
                        || next == initial_url)
            })
        });
        let base = prefix.ok_or_else(|| anyhow::anyhow!("missing App view prefix"))?;
        let origin = serde_json::to_string(&parsed.origin().ascii_serialization())?;
        let base = serde_json::to_string(base)?;
        let script = format!(
            r#"if(window.top===window&&location.origin==={origin})Object.defineProperty(window,"__pioneerAppBaseUrl",{{value:{base}}});{}"#,
            direct_theme_script(palette, url)
        );
        (AppDocument::Url(url.to_owned()), navigate, script)
    } else {
        let prefix = prefix
            .ok_or_else(|| anyhow::anyhow!("missing App view prefix"))?
            .to_owned();
        let navigate =
            Box::new(move |url: String| url == "about:blank" || url.starts_with(&prefix));
        (
            AppDocument::Html(isolated_document(url, title, palette)),
            navigate,
            theme_script(palette),
        )
    };
    // Seed exact host surface colors before either the dev page or the
    // sandboxed installed App can paint its SSR/loading surface.
    let origin = url::Url::parse(url)?.origin().ascii_serialization();
    let locale_script = locale_script(&rust_i18n::locale(), direct.then_some(origin.as_str()));
    let surface_script = include_str!("theme_surface.js")
        .replace("__PIONEER_ORIGIN__", &serde_json::to_string(&origin)?)
        .replace("__PIONEER_THEME__", &palette.to_string());
    Ok(AppPage {
        document,
        navigate,
        theme_script,
        locale_script,
        surface_script,
    })
}

fn locale_script(lang: &str, dev_origin: Option<&str>) -> String {
    let lang = if lang == "jp" { "ja" } else { lang };
    let message = serde_json::json!({"type": "pioneer.locale", "locale": {"lang": lang}});
    let origin = serde_json::to_string(&dev_origin).expect("locale origin JSON");
    include_str!("locale_bridge.js")
        .replace("__LOCALE_ORIGIN__", &origin)
        .replace("__LOCALE_MESSAGE__", &message.to_string())
}

fn direct_theme_script(palette: &serde_json::Value, url: &str) -> String {
    let origin = serde_json::to_string(
        &url::Url::parse(url)
            .expect("validated direct App View URL")
            .origin()
            .ascii_serialization(),
    )
    .expect("origin JSON");
    // Wry on Windows injects initialization scripts into subframes too. Guard
    // both origin and top frame. This carries theme data only, no RPC bridge.
    // Leave the application's DOM intact so SSR hydration sees its own markup.
    format!(
        r#"(()=>{{if(window.top!==window||location.origin!=={origin})return;const p={palette};const send=()=>window.postMessage({{type:'pioneer.theme',theme:p}},location.origin);send();document.addEventListener('DOMContentLoaded',send,{{once:true}})}})();"#
    )
}
fn isolated_document(url: &str, title: &str, palette: &serde_json::Value) -> String {
    let escape = |v: &str| {
        v.replace('&', "&amp;")
            .replace('"', "&quot;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    };
    // The first parsed frame already has the host colors, before initialization
    // scripts or the iframe document load. Theme updates reuse the same variables.
    let appearance = palette["mode"].as_str().expect("theme appearance");
    let background = palette["colors"]["background"]
        .as_str()
        .expect("theme background");
    let foreground = palette["colors"]["foreground"]
        .as_str()
        .expect("theme foreground");
    // Hide the child's initial unstyled canvas until its load event. Visibility
    // preserves its viewport size, unlike removing it from layout. The inline
    // handler also covers a cached load preceding theme-script initialization.
    format!(
        r#"<!doctype html><html style="color-scheme:{};--pioneer-background:{};--pioneer-foreground:{}"><head><meta name="viewport" content="width=device-width,initial-scale=1"><style>html,body,iframe{{margin:0;width:100%;height:100%;border:0;overflow:hidden;background:var(--pioneer-background);color:var(--pioneer-foreground)}}iframe{{display:block}}</style></head><body><iframe style="visibility:hidden" onload="this.style.visibility='visible'" title="{}" src="{}" sandbox="allow-scripts allow-forms" referrerpolicy="no-referrer"></iframe></body></html>"#,
        escape(appearance),
        escape(background),
        escape(foreground),
        escape(title),
        escape(url)
    )
}
fn theme_script(palette: &serde_json::Value) -> String {
    // Only the Pioneer wrapper owns these styles. Wry on Windows can also run
    // initialization scripts inside the application's iframe.
    format!(
        r#"(()=>{{if(window.top!==window)return;const p={palette};const apply=()=>{{const r=document.documentElement;if(!r)return;r.style.colorScheme=p.mode;for(const k of ['background','foreground'])r.style.setProperty('--pioneer-'+k,p.colors[k]);const f=document.querySelector('iframe');if(f){{const send=()=>f.contentWindow.postMessage({{type:'pioneer.theme',theme:p}},'*');f.onload=()=>{{send();f.style.visibility='visible'}};send()}}}};apply();document.addEventListener('DOMContentLoaded',apply,{{once:true}})}})();"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn palette() -> serde_json::Value {
        let theme = gpui_kit::component::Theme::default();
        let mut snapshot = serde_json::to_value(&theme).unwrap();
        snapshot["semantic_tokens"] = serde_json::to_value(theme.semantic_tokens()).unwrap();
        snapshot
    }

    #[::core::prelude::v1::test]
    fn dev_panel_passes_the_url_to_wry_with_only_the_presentation_bridge() {
        // Verify the document, scripts, and policy applied by the Wry builder.
        let prefix = "http://localhost:17878/storage/app-views/dev-grant/";
        let page = app_page(
            "http://localhost:3000",
            Some(prefix),
            true,
            "App",
            &palette(),
        )
        .unwrap();
        assert!(page.theme_script.contains("__pioneerAppBaseUrl"));
        assert!(page.theme_script.contains(prefix));
        assert!(
            matches!(page.document, AppDocument::Url(ref url) if url == "http://localhost:3000")
        );
        let navigate = page.navigate;
        for url in [
            "http://localhost:3000/",
            "http://localhost:3000/home?tab=1#details",
            "http://localhost:3000/deep/path",
        ] {
            assert!(navigate(url.into()), "{url}");
        }
        for url in [
            "http://localhost:30001/",
            "http://localhost:3000.evil.test/",
            "http://localhost:17878/storage/app-views/x/",
            "http://127.0.0.1:3000/",
            "http://localhost:3000@evil.test/",
            "https://localhost:3000/",
            "file:///tmp/index.html",
            "pioneer://internal",
            "about:blank",
        ] {
            assert!(!navigate(url.into()), "{url}");
        }
    }

    #[::core::prelude::v1::test]
    fn managed_origin_uses_direct_navigation_and_limits_the_bootstrap_url() {
        let base = "https://app-a.apps.example/";
        let entry = format!(
            "https://app-a.apps.example{}{}",
            pioneer_client::apps::APP_VIEW_BOOTSTRAP_PATH,
            "A".repeat(43)
        );
        let page = app_page(&entry, Some(base), true, "App", &palette()).unwrap();
        assert!(matches!(page.document, AppDocument::Url(url) if url == entry));
        assert!(page.theme_script.contains(base));
        assert!((page.navigate)(entry.clone()));
        assert!((page.navigate)(format!("{base}settings")));
        assert!(!(page.navigate)(
            entry.replace(&"A".repeat(43), &"B".repeat(43))
        ));
        assert!(!(page.navigate)(
            "https://app-b.apps.example/settings".into()
        ));
        assert!(!(page.navigate)("about:blank".into()));
    }

    #[::core::prelude::v1::test]
    fn installed_panel_keeps_its_sandboxed_document() {
        let prefix = "http://localhost:17878/storage/app-views/release-grant/";
        let page = app_page(
            &format!("{prefix}index.html"),
            Some(prefix),
            false,
            "App",
            &palette(),
        )
        .unwrap();
        let AppDocument::Html(html) = page.document else {
            panic!("installed app must use a sandboxed document");
        };
        assert!(html.contains("sandbox=\"allow-scripts allow-forms\""));
        assert!(html.contains(&format!("src=\"{prefix}index.html\"")));
        let navigate = page.navigate;
        assert!(navigate("about:blank".into()));
        assert!(navigate(format!("{prefix}next")));
        assert!(!navigate("http://localhost:3000/".into()));
    }
}
