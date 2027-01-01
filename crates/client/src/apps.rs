//! App catalog reads and revision-bound presentation shared by native shells.
use crate::composer::capabilities::{ComposerCapability, ComposerCapabilityKind};
use pioneer_observability::{app_startup::AppTrace, scenario::Outcome};
use pioneer_protocol::PluginsListResponse;
pub use pioneer_protocol::{APP_VIEW_BOOTSTRAP_PATH, AppContextAttachment, AppContextData};

impl crate::core::ClientCore {
    /// A request is ephemeral. Never replay an old navigation on reconnect.
    pub fn dev_open_requests(
        &self,
    ) -> tokio::sync::broadcast::Receiver<(u64, pioneer_protocol::app_development::OpenRequested)>
    {
        self.dev_open_requests.subscribe()
    }
    pub fn accept_dev_open(
        &self,
        generation: u64,
        target: &pioneer_protocol::app_development::OpenRequested,
    ) -> bool {
        let route = self.navigation_snapshot();
        self.authorization_connection_generation() == generation
            && self
                .active_gateway_endpoint()
                .is_some_and(|ep| ep.kind == crate::gateway::types::GatewayEndpointKind::Local)
            && route.workspace_id() == Some(target.workspace_id.as_str())
            && route.active_thread_id() == Some(target.thread_id.as_str())
            && !target.app_id.is_empty()
    }

    pub fn read_apps(&self, workspace: &str) -> anyhow::Result<PluginsListResponse> {
        let epoch = self.provider_runtime_epoch();
        let bound = self
            .transport_runtime()
            .ws_command_sender()
            .requests_for_connection(
                epoch
                    .2
                    .ok_or_else(|| anyhow::anyhow!("gateway_not_connected"))?,
            );
        let result = crate::transport::ws::command_sender::packages_list(
            &bound,
            pioneer_protocol::PackageKind::App,
            pioneer_protocol::PluginsListParams {
                workspace_id: workspace.into(),
            },
        )?;
        anyhow::ensure!(self.provider_runtime_epoch() == epoch, "app_catalog_stale");
        Ok(result)
    }
}

impl crate::core::ClientCore {
    /// Catalog text is usable only at the selected revision. Refresh never
    /// silently upgrades a pinned chip's presentation or execution identity.
    pub fn composer_capability_label(
        &self,
        thread: &str,
        capability: &ComposerCapability,
        locale: &str,
    ) -> String {
        if let ComposerCapabilityKind::App {
            app_id,
            expected_revision,
            ..
        } = &capability.kind
        {
            if let Some(parent) = self.composer_catalog_snapshot(thread).and_then(|p| {
                p.apps
                    .iter()
                    .find(|p| &p.id == app_id && p.revision == *expected_revision)
                    .cloned()
            }) {
                return parent.metadata.name_for_locale(&parent.name, locale);
            }
        }
        capability.label.clone()
    }
}

use std::{collections::BTreeMap, sync::Arc};

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, serde::Serialize)]
pub struct AppViewPublication {
    pub testing: bool,
    pub development: bool,
    pub state: String,
    pub url: Option<pioneer_protocol::AuthSecretString>,
    pub base_url: Option<pioneer_protocol::AuthSecretString>,
    pub title: String,
    pub expires_at: Option<u64>,
}

impl AppViewPublication {
    /// Direct transport includes a nonce-free root on its own origin.
    pub fn direct(&self) -> bool {
        self.development
            || self.base_url.as_ref().is_some_and(|base| {
                url::Url::parse(base.expose_secret()).is_ok_and(|base| base.path() == "/")
            })
    }
}

pub struct AppViewContextSource {
    pub workspace_id: String,
    pub package_revision: i64,
    pub attachment: AppContextAttachment,
}

struct ViewEntry {
    stop: Option<std::sync::mpsc::SyncSender<()>>,
    updates: tokio::sync::watch::Sender<()>,
    opener: Option<std::thread::Thread>,
    package_revision: Option<i64>,
    execution_id: Option<String>,
    observed_revision: Option<i64>,
    observed_execution: Option<Option<String>>,
    closed: bool,
    workspace: String,
    app: String,
    epoch: (u64, u64, Option<u64>),
    publication: AppViewPublication,
}
impl ViewEntry {
    fn can_publish(
        &self,
        epoch: (u64, u64, Option<u64>),
        bootstrap: &pioneer_protocol::AppViewBootstrap,
    ) -> bool {
        !self.closed
            && self.epoch == epoch
            && (!bootstrap.development
                || (self
                    .observed_revision
                    .is_none_or(|revision| revision == bootstrap.package_revision)
                    && self.observed_execution.as_ref().is_none_or(|execution| {
                        execution.as_deref() == Some(bootstrap.execution_id.as_str())
                    })))
    }
}
#[derive(Default)]
pub(crate) struct AppViews {
    next: u64,
    entries: BTreeMap<u64, ViewEntry>,
}
impl crate::core::ClientCore {
    pub(crate) fn retire_app_views(&self) {
        for entry in self.app_views.lock().unwrap().entries.values_mut() {
            entry.closed = true;
            entry.stop.take();
            entry.publication.url = None;
            entry.publication.base_url = None;
        }
    }
    /// Both shells use this bounded asynchronous native operation. No network
    /// request runs on a GPUI render callback or the React Native JS thread.
    pub fn begin_app_view(self: &Arc<Self>, workspace: String, app: String) -> anyhow::Result<u64> {
        self.begin_app_view_with_origins(workspace, app, true, true)
    }

    /// The shell advertises dedicated origins only where their WebViews can
    /// isolate app storage and reach the corresponding Gateway origin.
    pub fn begin_app_view_with_origins(
        self: &Arc<Self>,
        workspace: String,
        app: String,
        local_origin_supported: bool,
        remote_origin_supported: bool,
    ) -> anyhow::Result<u64> {
        self.begin_app_view_for_shell(
            workspace,
            app,
            (local_origin_supported, remote_origin_supported),
            false,
        )
    }

    /// The desktop shell can only host installed apps on a dedicated origin.
    pub fn begin_desktop_app_view(
        self: &Arc<Self>,
        workspace: String,
        app: String,
    ) -> anyhow::Result<u64> {
        self.begin_app_view_for_shell(workspace, app, (true, true), true)
    }

    fn begin_app_view_for_shell(
        self: &Arc<Self>,
        workspace: String,
        app: String,
        origins: (bool, bool),
        require_origin: bool,
    ) -> anyhow::Result<u64> {
        let epoch = self.provider_runtime_epoch();
        anyhow::ensure!(epoch.2.is_some(), "gateway_not_connected");
        let mut views = self.app_views.lock().unwrap();
        anyhow::ensure!(views.entries.len() < 16, "app_view_capacity");
        views.next = views
            .next
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("app_view_capacity"))?;
        let ticket = views.next;
        let (stop, stopped) = std::sync::mpsc::sync_channel(1);
        views.entries.insert(
            ticket,
            ViewEntry {
                stop: Some(stop),
                updates: tokio::sync::watch::channel(()).0,
                opener: None,
                package_revision: None,
                execution_id: None,
                observed_revision: None,
                observed_execution: None,
                closed: false,
                workspace: workspace.clone(),
                app: app.clone(),
                epoch,
                publication: AppViewPublication {
                    testing: false,
                    development: false,
                    state: "loading".into(),
                    url: None,
                    base_url: None,
                    title: String::new(),
                    expires_at: None,
                },
            },
        );
        drop(views);
        let trace = AppTrace::start("client.open_view");
        let owner = Arc::downgrade(self);
        let worker = std::thread::Builder::new()
            .name("client-app-view".into())
            .spawn(move || {
                let Some(core) = owner.upgrade() else {
                    return;
                };
                if let Some(entry) = core.app_views.lock().unwrap().entries.get_mut(&ticket) {
                    entry.opener = Some(std::thread::current());
                }
                let result = core.open_app_view(
                    ticket, &workspace, &app, origins, require_origin, &trace,
                );
                let mut publish = trace.stage("client.open_view_publish");
                let mut published = false;
                let current_epoch = core.provider_runtime_epoch();
                let lease = {
                    let mut views = core.app_views.lock().unwrap();
                    let lease = match result {
                        Ok((publication, bootstrap)) => {
                            if let Some(entry) = views
                                .entries
                                .get_mut(&ticket)
                                .filter(|e| e.can_publish(current_epoch, &bootstrap))
                            {
                                entry.package_revision = Some(bootstrap.package_revision);
                                entry.execution_id = Some(bootstrap.execution_id.clone());
                                entry.publication = publication;
                                published = true;
                            } else {
                                if let Some(entry) = views.entries.get_mut(&ticket) {
                                    entry.stop.take();
                                    entry.publication.state = "offline".into();
                                }
                            }
                            // Even a view closed during minting must release its new lease.
                            Some((bootstrap.relative_url, bootstrap.expires_at))
                        }
                        Err(error) => {
                            tracing::warn!(app_id = %app, error = %error, "App view opening failed");
                            if let Some(entry) = views.entries.get_mut(&ticket) {
                                entry.publication.state = if entry.epoch != current_epoch {
                                    "offline"
                                } else if crate::rpc::json_rpc_authorization_failure(&error)
                                    .is_some()
                                {
                                    "denied"
                                } else if error.to_string() == "apps.origin_required" {
                                    "origin_required"
                                } else {
                                    "failed"
                                }
                                .into();
                            }
                            None
                        }
                    };
                    if let Some(entry) = views.entries.get_mut(&ticket) {
                        entry.opener = None;
                        entry.updates.send_replace(());
                    }
                    lease
                };
                publish.finish(if published { Outcome::Confirmed } else { Outcome::Failed });
                let mut trace = trace;
                trace.finish(if published { Outcome::Confirmed } else { Outcome::Failed });
                if let Some((relative, expiry)) = lease {
                    core.hold_app_view(ticket, relative, expiry, epoch, stopped);
                }
                let mut views = core.app_views.lock().unwrap();
                if views.entries.get(&ticket).is_some_and(|entry| entry.closed) {
                    views.entries.remove(&ticket);
                }
            });
        if worker.is_err() {
            self.app_views.lock().unwrap().entries.remove(&ticket);
            anyhow::bail!("app_view_capacity");
        }
        Ok(ticket)
    }
    pub fn app_view_publication(&self, ticket: u64) -> Option<AppViewPublication> {
        let epoch = self.provider_runtime_epoch();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|t| t.as_secs())
            .unwrap_or(u64::MAX);
        let mut views = self.app_views.lock().unwrap();
        let entry = views.entries.get_mut(&ticket)?;
        if entry.closed {
            return None;
        }
        if entry.epoch != epoch
            || entry
                .publication
                .expires_at
                .is_some_and(|expiry| expiry <= now)
        {
            entry.stop.take();
            entry.publication.url = None;
            entry.publication.base_url = None;
            entry.publication.state = "offline".into();
        }
        Some(entry.publication.clone())
    }
    pub fn app_view_context_source(&self, ticket: u64) -> Option<AppViewContextSource> {
        let epoch = self.provider_runtime_epoch();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()?
            .as_secs();
        let views = self.app_views.lock().unwrap();
        let entry = views.entries.get(&ticket)?;
        if entry.closed
            || entry.epoch != epoch
            || entry.publication.state != "ready"
            || entry
                .publication
                .expires_at
                .is_none_or(|expiry| expiry <= now)
        {
            return None;
        }
        let mut app_name: String = entry
            .publication
            .title
            .trim()
            .chars()
            .filter(|ch| !ch.is_control())
            .take(160)
            .collect();
        if app_name.is_empty() {
            app_name.clone_from(&entry.app);
        }
        Some(AppViewContextSource {
            workspace_id: entry.workspace.clone(),
            package_revision: entry.package_revision?,
            attachment: AppContextAttachment {
                app_id: entry.app.clone(),
                app_name,
                context: None,
            },
        })
    }

    /// Read an explicit app target independently of the bounded navigation tree.
    pub fn read_app_view_thread(
        &self,
        ticket: u64,
        workspace: &str,
        thread: &str,
    ) -> Result<(), &'static str> {
        let epoch = self.provider_runtime_epoch();
        let Some(connection) = epoch.2 else {
            return Err("host.app_view_unavailable");
        };
        if !self
            .app_view_context_source(ticket)
            .is_some_and(|source| source.workspace_id == workspace)
        {
            return Err("host.app_view_unavailable");
        }
        let sender = self
            .transport_runtime()
            .ws_command_sender()
            .requests_for_connection(connection);
        let budget = crate::rpc::RequestBudget::new(
            std::time::Instant::now() + std::time::Duration::from_secs(4),
        );
        let result = crate::transport::ws::command_sender::thread_get(
            &budget.bind(sender),
            pioneer_protocol::ThreadGetParams {
                thread_id: thread.into(),
            },
        );
        if self.provider_runtime_epoch() != epoch
            || !self
                .app_view_context_source(ticket)
                .is_some_and(|source| source.workspace_id == workspace)
        {
            return Err("host.app_view_unavailable");
        }
        match result {
            Ok(response)
                if response.thread.id == thread && response.thread.workspace_id == workspace =>
            {
                Ok(())
            }
            _ => Err("host.thread_unavailable"),
        }
    }

    pub fn app_view_updates(&self, ticket: u64) -> Option<tokio::sync::watch::Receiver<()>> {
        let views = self.app_views.lock().unwrap();
        let mut updates = views.entries.get(&ticket)?.updates.subscribe();
        // The opening worker can already have published before the shell subscribes.
        updates.mark_changed();
        Some(updates)
    }

    pub fn close_app_view(&self, ticket: u64) {
        let mut views = self.app_views.lock().unwrap();
        if let Some(entry) = views.entries.get_mut(&ticket) {
            entry.closed = true;
            if let Some(opener) = &entry.opener {
                opener.unpark();
            }
            entry.publication.url = None;
            entry.publication.base_url = None;
            entry.stop.take();
            if matches!(entry.publication.state.as_str(), "loading" | "ready") {
                return;
            }
        }
        views.entries.remove(&ticket);
    }
    pub(crate) fn invalidate_app_views(&self, event: &pioneer_protocol::AppsChangedNotification) {
        for entry in self
            .app_views
            .lock()
            .unwrap()
            .entries
            .values_mut()
            .filter(|e| e.workspace == event.workspace_id && e.app == event.app_id)
        {
            // Opening can overlap a mutation or runtime revocation before its
            // bootstrap arrives. Direct dev pages cannot rely on the release
            // proxy to fence that stale response, so retain both event identities.
            if let Some(opener) = &entry.opener {
                opener.unpark();
            }
            if event.runtime_only {
                entry.observed_execution = Some(event.execution_id.clone());
            } else {
                entry.observed_revision = Some(event.revision);
            }
            let changed = if event.runtime_only {
                entry
                    .execution_id
                    .as_ref()
                    .is_some_and(|id| Some(id) != event.execution_id.as_ref())
            } else {
                entry
                    .package_revision
                    .is_some_and(|revision| revision != event.revision)
            };
            if changed {
                entry.stop.take();
                entry.publication.url = None;
                entry.publication.base_url = None;
                entry.publication.state = "unavailable".into();
                entry.updates.send_replace(());
            }
        }
    }
    fn hold_app_view(
        &self,
        ticket: u64,
        relative: pioneer_protocol::AuthSecretString,
        mut expiry: u64,
        epoch: (u64, u64, Option<u64>),
        stopped: std::sync::mpsc::Receiver<()>,
    ) {
        let Some(connection) = epoch.2 else {
            return;
        };
        let sender = self.transport_runtime().ws_command_sender();
        let bound = sender.requests_for_connection(connection);
        loop {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|t| t.as_secs())
                .unwrap_or(u64::MAX);
            let delay = std::time::Duration::from_secs(
                expiry.saturating_sub(now.saturating_add(45)).max(1),
            );
            if !matches!(
                stopped.recv_timeout(delay),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            ) {
                break;
            }
            if self.provider_runtime_epoch() != epoch {
                break;
            }
            let result: anyhow::Result<pioneer_protocol::AppViewLeaseResponse> =
                crate::rpc::send_json_rpc_request_typed(
                    &bound,
                    pioneer_protocol::constants::methods::APPS_RENEW_VIEW,
                    &pioneer_protocol::AppViewLeaseParams {
                        relative_url: relative.clone(),
                    },
                    crate::rpc::RPC_REQUEST_TIMEOUT,
                );
            match result {
                Ok(value) if self.provider_runtime_epoch() == epoch => {
                    expiry = value.expires_at;
                    if let Some(entry) = self.app_views.lock().unwrap().entries.get_mut(&ticket) {
                        entry.publication.expires_at = Some(expiry);
                    }
                }
                _ => {
                    if let Some(entry) = self.app_views.lock().unwrap().entries.get_mut(&ticket) {
                        entry.publication.url = None;
                        entry.publication.base_url = None;
                        entry.publication.state = "offline".into();
                    }
                    break;
                }
            }
        }
        if self.provider_runtime_epoch() == epoch {
            let _: anyhow::Result<pioneer_protocol::AppViewLeaseResponse> =
                crate::rpc::send_json_rpc_request_typed(
                    &bound,
                    pioneer_protocol::constants::methods::APPS_CLOSE_VIEW,
                    &pioneer_protocol::AppViewLeaseParams {
                        relative_url: relative,
                    },
                    std::time::Duration::from_secs(5),
                );
        }
    }
    fn open_app_view(
        &self,
        ticket: u64,
        workspace: &str,
        app: &str,
        (local_origin_supported, remote_origin_supported): (bool, bool),
        require_origin: bool,
        trace: &AppTrace,
    ) -> anyhow::Result<(AppViewPublication, pioneer_protocol::AppViewBootstrap)> {
        let epoch = self.provider_runtime_epoch();
        let sender = self.transport_runtime().ws_command_sender();
        let bound = sender.requests_for_connection(
            epoch
                .2
                .ok_or_else(|| anyhow::anyhow!("gateway_not_connected"))?,
        );
        let params = pioneer_protocol::AppViewParams {
            workspace_id: workspace.into(),
            app_id: app.into(),
            opening_id: None,
            local_origin: None,
            relay_origin: None,
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(180);
        let mut wait = trace.stage("client.open_view_wait");
        let mut last_state = None;
        let mut polls = 0;
        let endpoint = self.active_gateway_endpoint();
        let local = endpoint.as_ref().is_some_and(|endpoint| {
            endpoint.kind == crate::gateway::types::GatewayEndpointKind::Local
        });
        let relay = !local
            && remote_origin_supported
            && endpoint
                .and_then(|endpoint| url::Url::parse(endpoint.gateway_base_url.as_str()).ok())
                .is_some_and(|url| pioneer_protocol::relay_app_view_gateway_label(&url).is_some());
        let mut open_params = pioneer_protocol::AppViewParams {
            opening_id: Some(ticket),
            local_origin: (if local {
                local_origin_supported
            } else {
                remote_origin_supported && !relay
            })
            .then_some(local),
            relay_origin: relay.then_some(true),
            ..params.clone()
        };
        let remaining = || deadline.saturating_duration_since(std::time::Instant::now());
        let rpc_timeout = || crate::rpc::RPC_REQUEST_TIMEOUT.min(remaining());
        let mut open = true;
        let bootstrap: pioneer_protocol::AppViewBootstrap = loop {
            anyhow::ensure!(
                self.provider_runtime_epoch() == epoch
                    && self
                        .app_views
                        .lock()
                        .unwrap()
                        .entries
                        .get(&ticket)
                        .is_some_and(|e| !e.closed),
                "app_view_retired"
            );
            if remaining().is_zero() {
                wait.count("app.open_view.polls", polls);
                wait.finish(Outcome::DeadlineExceeded);
                anyhow::bail!("app_not_ready");
            }
            if open {
                let request = trace.stage("client.open_view_rpc");
                let result = request.correlation().run(|| {
                    crate::rpc::send_json_rpc_request_typed(
                        &bound,
                        pioneer_protocol::constants::methods::APPS_OPEN_VIEW,
                        &open_params,
                        rpc_timeout(),
                    )
                });
                request.result(&result);
                match result {
                    Ok(view) => {
                        wait.count("app.open_view.polls", polls);
                        wait.finish(Outcome::Confirmed);
                        break view;
                    }
                    Err(error)
                        if crate::rpc::json_rpc_response_error(&error)
                            .and_then(|response| response.machine_code())
                            == Some(pioneer_protocol::APPS_OPEN_ADMISSION_BUSY) =>
                    {
                        // This ticket has not entered admission. Retry the same
                        // opening instead of interpreting stale runtime state.
                        std::thread::park_timeout(
                            std::time::Duration::from_millis(100).min(remaining()),
                        );
                        continue;
                    }
                    Err(error)
                        if crate::rpc::json_rpc_response_error(&error)
                            .and_then(|response| response.machine_code())
                            == Some("apps.not_ready") => {}
                    Err(error)
                        if (open_params.local_origin.is_some()
                            || open_params.relay_origin.is_some())
                            && matches!(
                                crate::rpc::json_rpc_response_error(&error),
                                Some(crate::rpc::JsonRpcResponseError::Server {
                                    code: Some(pioneer_protocol::INVALID_REQUEST_CODE),
                                    message,
                                    machine_code: None,
                                }) if message == "apps.view_unavailable"
                            ) =>
                    {
                        // Relay can still retry a separately configured HTTPS app origin.
                        anyhow::ensure!(
                            !require_origin || open_params.relay_origin == Some(true),
                            "apps.origin_required"
                        );
                        retry_without_app_origin_field(&mut open_params);
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            }
            let info: pioneer_protocol::AppRuntimeInfo = crate::rpc::send_json_rpc_request_typed(
                &bound,
                pioneer_protocol::constants::methods::APPS_RUNTIME_INFO,
                &params,
                rpc_timeout(),
            )?;
            polls += 1;
            // Try again when ready, or when recovery/idle cleanup left the
            // owner stopped between admission and the passive observation.
            let cleanup_pending =
                info.diagnostic.as_deref() == Some("apps.runtime_cleanup_not_confirmed");
            open = cleanup_pending || matches!(info.state.as_str(), "ready" | "stopped");
            let state = match info.state.as_str() {
                "ready" => "ready",
                "stopped" => "stopped",
                "preparing" => "preparing",
                "waiting" => "waiting",
                "starting" => "starting",
                "backoff" => "backoff",
                _ => "unavailable",
            };
            if last_state != Some(state) {
                last_state = Some(state);
                wait.detail(state);
            }
            if (!cleanup_pending
                && !matches!(
                    info.state.as_str(),
                    "ready" | "stopped" | "preparing" | "waiting" | "starting" | "backoff"
                ))
                || std::time::Instant::now() >= deadline
            {
                wait.count("app.open_view.polls", polls);
                wait.finish(if std::time::Instant::now() >= deadline {
                    Outcome::DeadlineExceeded
                } else {
                    Outcome::Failed
                });
                // Gateway supplies a bounded, credential-redacted output tail
                // only to superusers. Preserve it when opening the view fails.
                tracing::warn!(
                    app_id = app,
                    runtime_state = %info.state,
                    diagnostic = ?info.diagnostic,
                    runtime_logs = ?info.logs,
                    "App runtime did not become ready"
                );
                if info.state == "waiting"
                    && let Some(reason) = info.diagnostic
                {
                    anyhow::bail!("{reason}");
                }
                anyhow::bail!("app_not_ready");
            }
            std::thread::park_timeout(std::time::Duration::from_millis(500).min(remaining()));
        };
        let presentation = trace.stage("client.open_view_prepare_publication");
        let publication = (|| {
            let access = sender
                .current_gateway_http_access()
                .map_err(|_| anyhow::anyhow!("gateway_not_connected"))?;
            anyhow::ensure!(self.provider_runtime_epoch() == epoch, "app_view_stale");
            let local = self.active_gateway_endpoint().is_some_and(|endpoint| {
                endpoint.kind == crate::gateway::types::GatewayEndpointKind::Local
                    && endpoint.gateway_base_url == access.gateway_base_url
            });
            anyhow::ensure!(
                !require_origin || bootstrap.development || bootstrap.origin_url.is_some(),
                "apps.origin_required"
            );
            view_publication(
                &access.gateway_base_url,
                local,
                open_params.local_origin,
                open_params.relay_origin == Some(true),
                app,
                &bootstrap,
            )
        })();
        presentation.result(&publication);
        match publication {
            Ok(publication) => Ok((publication, bootstrap)),
            Err(error) => {
                // Validation/topology rejection happens after minting. Release
                // the lease even though it will never be published to a shell.
                let _: anyhow::Result<pioneer_protocol::AppViewLeaseResponse> =
                    crate::rpc::send_json_rpc_request_typed(
                        &bound,
                        pioneer_protocol::constants::methods::APPS_CLOSE_VIEW,
                        &pioneer_protocol::AppViewLeaseParams {
                            relative_url: bootstrap.relative_url,
                        },
                        std::time::Duration::from_secs(5),
                    );
                Err(error)
            }
        }
    }
}

fn retry_without_app_origin_field(params: &mut pioneer_protocol::AppViewParams) {
    // Relay requests omit local_origin so #343 rejects the unknown Relay
    // field before minting. Retry its existing HTTPS request before the iframe.
    params.local_origin = (params.relay_origin.take() == Some(true)).then_some(false);
}

fn view_publication(
    gateway: &crate::gateway::endpoint::GatewayBaseUrl,
    local_gateway: bool,
    local_origin_requested: Option<bool>,
    relay_origin_requested: bool,
    app: &str,
    bootstrap: &pioneer_protocol::AppViewBootstrap,
) -> anyhow::Result<AppViewPublication> {
    use crate::transport::http::BrowserViewUrl;
    // Validate the entry and the grant root before publishing either URL.
    let proxied = BrowserViewUrl::resolve_app(gateway, bootstrap.relative_url.expose_secret())
        .map_err(|_| anyhow::anyhow!("app_view_invalid_url"))?;
    let token = bootstrap
        .relative_url
        .expose_secret()
        .strip_prefix("/storage/app-views/")
        .and_then(|tail| tail.split_once('/'))
        .map(|(token, _)| token)
        .ok_or_else(|| anyhow::anyhow!("app_view_invalid_url"))?;
    let base_url = BrowserViewUrl::resolve_app(gateway, &format!("/storage/app-views/{token}/"))
        .map_err(|_| anyhow::anyhow!("app_view_invalid_url"))?;
    let gateway_url = url::Url::parse(gateway.as_str())?;
    let loopback = |url: &url::Url| match url.host() {
        Some(url::Host::Domain("localhost")) => true,
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    if let Some(origin_url) = &bootstrap.origin_url {
        let url = url::Url::parse(origin_url.expose_secret())?;
        let relay_host = url
            .host_str()
            .and_then(pioneer_protocol::relay_app_view_host_parts)
            .is_some();
        let valid_host = if relay_host {
            relay_origin_requested
                && !local_gateway
                && url.scheme() == "https"
                && url.port().is_none()
                && pioneer_protocol::relay_app_view_host(&gateway_url, app)
                    .is_some_and(|host| url.host_str() == Some(host.as_str()))
        } else {
            (local_origin_requested == Some(local_gateway)
                || (relay_origin_requested && !local_gateway))
                && matches!(url.host(), Some(url::Host::Domain(host)) if host.split_once('.')
                .is_some_and(|(first, suffix)| {
                    pioneer_protocol::app_view_host_label(app).as_deref() == Some(first)
                        && if local_gateway {
                            suffix == "localhost" && url.scheme() == "http" && loopback(&gateway_url)
                                && url.port_or_known_default() == gateway_url.port_or_known_default()
                        } else {
                            suffix.contains('.') && !suffix.ends_with(".localhost")
                                && url.scheme() == "https" && url.port().is_none()
                                && url.origin() != gateway_url.origin()
                        }
                }))
        };
        anyhow::ensure!(
            bootstrap.dev_url.is_none()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && url
                    .path()
                    .strip_prefix(pioneer_protocol::APP_VIEW_BOOTSTRAP_PATH)
                    == Some(token)
                && valid_host,
            "app_view_invalid_url"
        );
        let root = format!("{}/", url.origin().ascii_serialization());
        return Ok(AppViewPublication {
            testing: bootstrap.testing,
            development: bootstrap.development,
            state: "ready".into(),
            url: Some(origin_url.clone()),
            base_url: Some(pioneer_protocol::AuthSecretString::new(root)),
            title: bootstrap.title.clone(),
            expires_at: Some(bootstrap.expires_at),
        });
    }
    let url = if bootstrap.development {
        let dev = url::Url::parse(
            bootstrap
                .dev_url
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("app_view_invalid_url"))?,
        )?;
        anyhow::ensure!(
            local_gateway && loopback(&gateway_url),
            "apps.dev_requires_local_desktop_gateway"
        );
        anyhow::ensure!(
            dev.scheme() == "http" && loopback(&dev)
                && dev.username().is_empty() && dev.password().is_none()
                && dev.path() == "/" && dev.query().is_none() && dev.fragment().is_none()
                && dev.port_or_known_default().is_some_and(|port| port != 0)
                // Loopback aliases must not admit the Gateway's own listener.
                && dev.port_or_known_default() != gateway_url.port_or_known_default(),
            "app_view_invalid_url"
        );
        bootstrap.dev_url.clone().expect("validated dev URL")
    } else {
        anyhow::ensure!(bootstrap.dev_url.is_none(), "app_view_invalid_url");
        proxied.expose_url().to_owned()
    };
    Ok(AppViewPublication {
        testing: bootstrap.testing,
        development: bootstrap.development,
        state: "ready".into(),
        url: Some(pioneer_protocol::AuthSecretString::new(url)),
        base_url: Some(pioneer_protocol::AuthSecretString::new(
            base_url.expose_url(),
        )),
        title: bootstrap.title.clone(),
        expires_at: Some(bootstrap.expires_at),
    })
}

pub(crate) fn app_label(parent: &pioneer_protocol::PluginItem) -> String {
    parent
        .metadata
        .display_name
        .clone()
        .unwrap_or_else(|| parent.name.clone())
}
pub(crate) fn app_capability(p: &pioneer_protocol::PluginItem) -> Option<ComposerCapability> {
    (p.enabled && p.state == "installed").then(|| ComposerCapability {
        id: pioneer_protocol::app_capability_key(&p.id),
        label: p
            .metadata
            .display_name
            .clone()
            .unwrap_or_else(|| p.name.clone()),
        kind: ComposerCapabilityKind::App {
            app_id: p.id.clone(),
            expected_revision: p.revision,
            dark_icon: p
                .metadata
                .app
                .as_ref()
                .and_then(|a| a.composer_icon.as_ref())
                .map(|i| i.dark.clone()),
            icon: p
                .metadata
                .composer_icon
                .clone()
                .or_else(|| p.metadata.logo.clone()),
        },
    })
}
pub(crate) fn app_target_supported(
    parent: &pioneer_protocol::PluginItem,
    target: crate::composer::capabilities::ComposerCapabilityTarget,
) -> bool {
    let policy = target.policy();
    parent.components.iter().all(|c| match c.kind.as_str() {
        "skill" => policy.supports_skills,
        "mcp" => policy.supports_mcp_tools,
        _ => false,
    })
}

#[cfg(test)]
mod view_tests {
    use super::*;

    fn bootstrap() -> pioneer_protocol::AppViewBootstrap {
        pioneer_protocol::AppViewBootstrap {
            testing: false,
            development: true,
            dev_url: Some("http://localhost:3000".into()),
            origin_url: None,
            package_revision: 7,
            relative_url: pioneer_protocol::AuthSecretString::new(format!(
                "/storage/app-views/{}/ignored-release-entry",
                "A".repeat(43)
            )),
            expires_at: u64::MAX,
            execution_id: "dev-execution".into(),
            title: "Example (dev)".into(),
        }
    }

    #[test]
    fn guest_dev_uses_the_bound_origin_and_never_an_ambiguous_local_url() {
        let gateway =
            crate::gateway::endpoint::GatewayBaseUrl::parse_presentation("https://gateway.example")
                .unwrap();
        let mut response = bootstrap();
        response.origin_url = Some(pioneer_protocol::AuthSecretString::new(format!(
            "https://app.apps.example{}{}",
            pioneer_protocol::APP_VIEW_BOOTSTRAP_PATH,
            "A".repeat(43)
        )));
        assert!(view_publication(&gateway, false, Some(false), false, "app", &response).is_err());
        response.dev_url = None;
        let p = view_publication(&gateway, false, Some(false), false, "app", &response).unwrap();
        assert!(p.direct() && p.development);
        assert!(view_publication(&gateway, false, Some(false), false, "other", &response).is_err());
        response.origin_url = None;
        assert!(view_publication(&gateway, false, Some(false), false, "app", &response).is_err());
    }

    #[test]
    fn managed_view_publishes_only_the_bound_bootstrap_and_nonce_free_root() {
        let gateway =
            crate::gateway::endpoint::GatewayBaseUrl::parse_presentation("https://gateway.example")
                .unwrap();
        let mut response = bootstrap();
        response.development = false;
        response.dev_url = None;
        response.origin_url = Some(pioneer_protocol::AuthSecretString::new(format!(
            "https://app.apps.example{}{}",
            pioneer_protocol::APP_VIEW_BOOTSTRAP_PATH,
            "A".repeat(43),
        )));
        let publication =
            view_publication(&gateway, false, Some(false), false, "app", &response).unwrap();
        assert!(publication.direct());
        assert_eq!(
            publication.base_url.unwrap().expose_secret(),
            "https://app.apps.example/"
        );
        assert!(view_publication(&gateway, false, Some(false), false, "other", &response).is_err());
        assert!(view_publication(&gateway, true, Some(true), false, "app", &response).is_err());
    }

    #[test]
    fn relay_request_preserves_configured_https_and_retries_the_old_rpc_shape() {
        let gateway = crate::gateway::endpoint::GatewayBaseUrl::parse_presentation(
            "https://my-relay.getpioneer.dev",
        )
        .unwrap();
        let mut params = pioneer_protocol::AppViewParams {
            workspace_id: "ws".into(),
            app_id: "app".into(),
            opening_id: Some(19),
            local_origin: None,
            relay_origin: Some(true),
        };
        let request = serde_json::to_value(&params).unwrap();
        assert_eq!(request["relay_origin"], true);
        assert!(request.get("local_origin").is_none());

        let mut response = bootstrap();
        response.development = false;
        response.dev_url = None;
        response.testing = true;
        for host in ["app.apps.getpioneer.dev", "app.legacy.apps.getpioneer.dev"] {
            response.origin_url = Some(pioneer_protocol::AuthSecretString::new(format!(
                "https://{host}{}{}",
                pioneer_protocol::APP_VIEW_BOOTSTRAP_PATH,
                "A".repeat(43),
            )));
            assert!(
                view_publication(&gateway, false, None, true, "app", &response)
                    .unwrap()
                    .testing
            );
            assert!(
                view_publication(&gateway, false, None, true, "app", &response)
                    .unwrap()
                    .direct()
            );
            assert!(
                view_publication(&gateway, false, Some(false), false, "app", &response)
                    .unwrap()
                    .direct()
            );
            assert!(view_publication(&gateway, false, None, false, "app", &response).is_err());
        }
        retry_without_app_origin_field(&mut params);
        let request = serde_json::to_value(&params).unwrap();
        assert_eq!(request["local_origin"], false);
        assert!(request.get("relay_origin").is_none());
        assert_eq!(params.opening_id, Some(19));
        retry_without_app_origin_field(&mut params);
        assert!(params.local_origin.is_none());
        assert!(params.relay_origin.is_none());
    }

    #[test]
    fn relay_publication_is_bound_to_the_gateway_and_installation() {
        let gateway = crate::gateway::endpoint::GatewayBaseUrl::parse_presentation(
            "https://my-relay.getpioneer.dev",
        )
        .unwrap();
        let other = crate::gateway::endpoint::GatewayBaseUrl::parse_presentation(
            "https://other.getpioneer.dev",
        )
        .unwrap();
        let mut response = bootstrap();
        response.development = false;
        response.dev_url = None;
        let host = pioneer_protocol::relay_app_view_host(
            &url::Url::parse(gateway.as_str()).unwrap(),
            "App",
        )
        .unwrap();
        response.origin_url = Some(pioneer_protocol::AuthSecretString::new(format!(
            "https://{host}{}{}",
            pioneer_protocol::APP_VIEW_BOOTSTRAP_PATH,
            "A".repeat(43),
        )));
        let direct = view_publication(&gateway, false, None, true, "App", &response).unwrap();
        assert_eq!(
            direct.base_url.unwrap().expose_secret(),
            format!("https://{host}/")
        );
        assert!(view_publication(&gateway, false, None, true, "app", &response).is_err());
        assert!(view_publication(&other, false, None, true, "App", &response).is_err());
        assert!(view_publication(&gateway, false, Some(false), false, "App", &response).is_err());
        response.origin_url = None;
        let fallback = view_publication(&gateway, false, None, true, "App", &response).unwrap();
        assert!(!fallback.direct());
        assert!(
            fallback
                .base_url
                .unwrap()
                .expose_secret()
                .starts_with("https://my-relay.getpioneer.dev/storage/app-views/",)
        );
    }

    #[test]
    fn dev_browser_location_is_the_registered_url_and_never_contains_its_lease() {
        let gateway =
            crate::gateway::endpoint::GatewayBaseUrl::parse_presentation("http://127.0.0.1:17878")
                .unwrap();
        let mut bootstrap = bootstrap();
        let first = view_publication(&gateway, true, Some(true), false, "app", &bootstrap).unwrap();
        assert_eq!(
            first.url.as_ref().unwrap().expose_secret(),
            "http://localhost:3000"
        );
        let base = first.base_url.as_ref().unwrap().expose_secret();
        assert!(base.starts_with("http://127.0.0.1:17878/storage/app-views/"));
        assert!(base.ends_with('/'));
        bootstrap.relative_url = pioneer_protocol::AuthSecretString::new(format!(
            "/storage/app-views/{}/",
            "B".repeat(43)
        ));
        let second =
            view_publication(&gateway, true, Some(true), false, "app", &bootstrap).unwrap();
        assert_eq!(first.url, second.url);
        assert_ne!(first.base_url, second.base_url);
        // Installed Apps continue using the Gateway capability, including its
        // base prefix, even when the Gateway registry entry is remote.
        bootstrap.development = false;
        bootstrap.dev_url = None;
        let release =
            view_publication(&gateway, false, Some(false), false, "app", &bootstrap).unwrap();
        assert!(
            release
                .url
                .unwrap()
                .expose_secret()
                .starts_with("http://127.0.0.1:17878/storage/app-views/")
        );
        assert!(release.base_url.is_some());
    }

    #[test]
    fn dev_opening_rejects_remote_topology_and_internal_or_unregistered_locations() {
        let local =
            crate::gateway::endpoint::GatewayBaseUrl::parse_presentation("http://127.0.0.1:17878")
                .unwrap();
        let remote =
            crate::gateway::endpoint::GatewayBaseUrl::parse_presentation("https://gateway.example")
                .unwrap();
        assert!(view_publication(&local, false, Some(false), false, "app", &bootstrap()).is_err());
        assert!(view_publication(&remote, true, Some(true), false, "app", &bootstrap()).is_err());
        for url in [
            None,
            Some("http://localhost:17878"),
            Some("http://localhost:17878/storage/app-views/x"),
            Some("http://remote.example:3000"),
            Some("http://user:secret@localhost:3000"),
            Some("file:///tmp/index.html"),
        ] {
            let mut bootstrap = bootstrap();
            bootstrap.dev_url = url.map(str::to_owned);
            assert!(view_publication(&local, true, Some(true), false, "app", &bootstrap).is_err());
        }
    }

    #[test]
    fn direct_views_retire_through_the_existing_revision_and_session_lifecycle() {
        let core = crate::core::ClientCore::new();
        let gateway =
            crate::gateway::endpoint::GatewayBaseUrl::parse_presentation("http://127.0.0.1:17878")
                .unwrap();
        for runtime_only in [false, true] {
            let (stop, stopped) = std::sync::mpsc::sync_channel(1);
            core.app_views.lock().unwrap().entries.insert(
                1,
                ViewEntry {
                    stop: Some(stop),
                    updates: tokio::sync::watch::channel(()).0,
                    opener: None,
                    package_revision: Some(7),
                    execution_id: Some("dev-execution".into()),
                    observed_revision: None,
                    observed_execution: None,
                    closed: false,
                    workspace: "workspace".into(),
                    app: "dev-app".into(),
                    epoch: core.provider_runtime_epoch(),
                    publication: view_publication(
                        &gateway,
                        true,
                        Some(true),
                        false,
                        "app",
                        &bootstrap(),
                    )
                    .unwrap(),
                },
            );
            let mut event = pioneer_protocol::AppsChangedNotification {
                workspace_id: "other-workspace".into(),
                app_id: "dev-app".into(),
                revision: 8,
                runtime_only,
                execution_id: None,
            };
            core.invalidate_app_views(&event);
            assert!(core.app_view_publication(1).unwrap().url.is_some());
            event.workspace_id = "workspace".into();
            core.invalidate_app_views(&event);
            let retired = core.app_view_publication(1).unwrap();
            assert_eq!(retired.state, "unavailable");
            assert!(retired.url.is_none());
            assert!(retired.base_url.is_none());
            assert!(matches!(
                stopped.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Disconnected)
            ));
            // Repeat the event before the RPC response identifies the opening
            // view. A direct dev page must not publish that stale bootstrap.
            let epoch = core.provider_runtime_epoch();
            {
                let mut views = core.app_views.lock().unwrap();
                let opening = views.entries.get_mut(&1).unwrap();
                opening.package_revision = None;
                opening.execution_id = None;
                opening.observed_revision = None;
                opening.observed_execution = None;
                opening.publication.state = "loading".into();
                assert!(opening.can_publish(epoch, &bootstrap()));
            }
            core.invalidate_app_views(&event);
            let views = core.app_views.lock().unwrap();
            let opening = views.entries.get(&1).unwrap();
            assert!(!opening.can_publish(epoch, &bootstrap()));
            let mut release = bootstrap();
            release.development = false;
            release.dev_url = None;
            assert!(opening.can_publish(epoch, &release));
        }
        core.retire_app_views();
        assert!(core.app_view_publication(1).is_none());
    }
}

impl crate::core::ClientCore {
    fn managed_app_details(
        &self,
        origin: &crate::packages::runtime::PluginCommandOrigin,
        workspace: &str,
        target: &pioneer_protocol::AppPreviewTarget,
        include_resource_usage: bool,
    ) -> anyhow::Result<pioneer_protocol::AppItem> {
        anyhow::ensure!(
            self.plugins_management_allowed(workspace),
            "permission_denied"
        );
        let item: pioneer_protocol::AppItem = self.app_catalog_rpc(
            origin,
            pioneer_protocol::constants::methods::APPS_DETAILS,
            &pioneer_protocol::AppsDetailsParams {
                workspace_id: workspace.into(),
                app_id: target.app_id.clone(),
                include_resource_usage: include_resource_usage.then_some(true),
            },
            crate::rpc::RPC_REQUEST_TIMEOUT,
        )?;
        anyhow::ensure!(
            item.id == target.app_id
                && item.revision == target.expected_revision
                && (item.state == "installed"
                    || item
                        .diagnostics
                        .iter()
                        .any(|d| d.code == "app_update_pending")),
            "app_catalog_stale"
        );
        Ok(item)
    }

    /// Read only. The mutation repeats this check under package admission.
    pub fn app_has_active_agents(
        &self,
        origin: &crate::packages::runtime::PluginCommandOrigin,
        workspace: &str,
        target: &pioneer_protocol::AppPreviewTarget,
    ) -> anyhow::Result<bool> {
        let item = self.managed_app_details(origin, workspace, target, false)?;
        Ok(item.diagnostics.iter().any(|d| d.code == "app_in_use"))
    }

    pub fn app_resource_usage(
        &self,
        origin: &crate::packages::runtime::PluginCommandOrigin,
        workspace: &str,
        target: &pioneer_protocol::AppPreviewTarget,
    ) -> anyhow::Result<Option<pioneer_protocol::AppResourceUsage>> {
        Ok(self
            .managed_app_details(origin, workspace, target, true)?
            .resource_usage)
    }

    pub fn app_catalog_page(
        &self,
        origin: &crate::packages::runtime::PluginCommandOrigin,
        params: &pioneer_protocol::AppsCatalogParams,
    ) -> anyhow::Result<pioneer_protocol::AppsCatalogPage> {
        self.app_catalog_rpc(
            origin,
            pioneer_protocol::constants::methods::APPS_CATALOG,
            params,
            crate::rpc::RPC_REQUEST_TIMEOUT,
        )
    }

    pub fn install_app_from_catalog(
        &self,
        origin: &crate::packages::runtime::PluginCommandOrigin,
        params: &pioneer_protocol::AppsCatalogInstallParams,
    ) -> anyhow::Result<pioneer_protocol::AppItem> {
        anyhow::ensure!(
            self.plugins_management_allowed(&params.workspace_id),
            "permission_denied"
        );
        self.app_catalog_rpc(
            origin,
            pioneer_protocol::constants::methods::APPS_CATALOG_INSTALL,
            params,
            pioneer_protocol::APPS_CATALOG_INSTALL_TIMEOUT,
        )
    }

    /// The shell supplies a timer on its own executor.
    pub async fn install_app_from_catalog_async<F: std::future::Future<Output = ()>>(
        &self,
        origin: &crate::packages::runtime::PluginCommandOrigin,
        params: &pioneer_protocol::AppsCatalogInstallParams,
        timer: impl FnOnce(std::time::Duration) -> F,
    ) -> anyhow::Result<pioneer_protocol::AppItem> {
        anyhow::ensure!(&self.plugin_command_origin() == origin, "app_catalog_stale");
        anyhow::ensure!(
            self.plugins_management_allowed(&params.workspace_id),
            "permission_denied"
        );
        let connection = origin
            .connection_id
            .ok_or_else(|| anyhow::anyhow!("gateway_not_connected"))?;
        let sender = self.transport_runtime().ws_command_sender();
        let bound = sender.requests_for_connection(connection);
        let timeout = pioneer_protocol::APPS_CATALOG_INSTALL_TIMEOUT;
        let result = crate::rpc::request::send_json_rpc_request_async(
            &bound,
            pioneer_protocol::constants::methods::APPS_CATALOG_INSTALL,
            params,
            std::time::Instant::now() + timeout,
            timer(timeout),
        )
        .await?;
        anyhow::ensure!(&self.plugin_command_origin() == origin, "app_catalog_stale");
        Ok(result)
    }

    fn app_catalog_rpc<T: serde::de::DeserializeOwned>(
        &self,
        origin: &crate::packages::runtime::PluginCommandOrigin,
        method: &str,
        params: &impl serde::Serialize,
        timeout: std::time::Duration,
    ) -> anyhow::Result<T> {
        anyhow::ensure!(&self.plugin_command_origin() == origin, "app_catalog_stale");
        let connection = origin
            .connection_id
            .ok_or_else(|| anyhow::anyhow!("gateway_not_connected"))?;
        let sender = self.transport_runtime().ws_command_sender();
        let bound = sender.requests_for_connection(connection);
        let result = crate::rpc::send_json_rpc_request_typed(&bound, method, params, timeout)?;
        anyhow::ensure!(&self.plugin_command_origin() == origin, "app_catalog_stale");
        Ok(result)
    }
}

/// A message carries only a navigation hint. Never accept a bootstrap URL
/// or an access token from Markdown. The shell obtains a fresh view on click.
pub fn split_message_action(text: &str) -> (&str, Option<(&str, &str)>) {
    let trimmed = text.trim_end();
    let (body, line) = trimmed.rsplit_once('\n').unwrap_or(("", trimmed));
    let Some((workspace, app)) = line
        .strip_prefix("[[pioneer-app:")
        .and_then(|s| s.strip_suffix("]]"))
        .and_then(|s| s.split_once(':'))
    else {
        return (text, None);
    };
    let valid = |id: &str| {
        !id.is_empty()
            && id.len() <= 128
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    };
    if !valid(workspace) || !valid(app) {
        return (text, None);
    }
    (body.trim_end(), Some((workspace, app)))
}

#[test]
fn only_standalone_final_app_references_are_actions() {
    assert_eq!(
        split_message_action("Ready\n\n[[pioneer-app:w_1:x-y]]\n"),
        ("Ready", Some(("w_1", "x-y")))
    );
    for text in [
        "[[pioneer-app:w:../x]]",
        "[[pioneer-app:w:app?token=q]]",
        "Example [[pioneer-app:w:a]]",
        "[[pioneer-app:w:a]]\nmore",
        "[[pioneer-app:w:]]",
    ] {
        assert_eq!(split_message_action(text), (text, None));
    }
}
