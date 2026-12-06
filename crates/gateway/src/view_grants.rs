use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};

use async_trait::async_trait;
use base64::Engine as _;
use hmac::{Hmac, KeyInit, Mac};
use pioneer_config::GatewayArtifactsConfig;
use pioneer_protocol::{ArtifactProjectionKind, AuthSessionId, GatewayId, PrincipalId};
use rand::fill;
use sha2::Sha256;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use zeroize::Zeroize;

use crate::auth::AuthSessionDisconnectHook;
use crate::helpers::unix_timestamp_secs;

const VIEW_GRANT_HASH_DOMAIN: &[u8] = b"pioneer:view-grant:v1\0";
const VIEW_GRANT_SECRET_BYTES: usize = 32;
const VIEW_GRANT_SECRET_ENCODED_BYTES: usize = 43;
const VIEW_GRANT_TTL_MIN_SECS: u64 = 2 * 60;
const VIEW_GRANT_TTL_MAX_SECS: u64 = 5 * 60;
const MAX_SCOPE_ID_BYTES: usize = 128;

pub(crate) type ViewGrantHash = [u8; 32];

pub(crate) trait ViewGrantClock: Send + Sync {
    fn now_unix(&self) -> Result<u64, ViewGrantError>;
}

#[derive(Debug)]
struct SystemViewGrantClock;

impl ViewGrantClock for SystemViewGrantClock {
    fn now_unix(&self) -> Result<u64, ViewGrantError> {
        unix_timestamp_secs().map_err(|_| ViewGrantError::Clock)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ViewGrantDisposition {
    Inline,
    Attachment,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ViewGrantScope {
    pub(crate) gateway_id: GatewayId,
    pub(crate) principal_id: PrincipalId,
    pub(crate) auth_session_id: AuthSessionId,
    pub(crate) disposition: ViewGrantDisposition,
    pub(crate) subject: ViewGrantSubject,
}

impl ViewGrantScope {
    fn validate(&self) -> Result<(), ViewGrantError> {
        self.subject.validate()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ViewGrantSubject {
    Artifact(ArtifactViewGrantScope),
    ThreadFile(ThreadFileViewGrantScope),
    App(AppViewGrantScope),
}

impl ViewGrantSubject {
    fn validate(&self) -> Result<(), ViewGrantError> {
        match self {
            Self::Artifact(scope) => scope.validate(),
            Self::ThreadFile(scope) => scope.validate(),
            Self::App(scope) => validate_scope_ids([
                scope.workspace_id.as_str(),
                scope.app_id.as_str(),
                scope.execution_id.as_str(),
            ]),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ArtifactViewGrantScope {
    pub(crate) workspace_id: String,
    pub(crate) artifact_id: String,
    pub(crate) version_id: String,
    pub(crate) artifact_sha256: [u8; 32],
    pub(crate) projection_kind: Option<ArtifactProjectionKind>,
}

impl ArtifactViewGrantScope {
    fn validate(&self) -> Result<(), ViewGrantError> {
        validate_scope_ids([
            self.workspace_id.as_str(),
            self.artifact_id.as_str(),
            self.version_id.as_str(),
        ])
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AppViewGrantScope {
    pub(crate) workspace_id: String,
    pub(crate) app_id: String,
    pub(crate) execution_id: String,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct ThreadFileViewGrantScope {
    pub(crate) workspace_id: String,
    pub(crate) thread_id: String,
    pub(crate) turn_id: String,
    pub(crate) item_id: String,
    pub(crate) canonical_root: PathBuf,
    pub(crate) canonical_path: PathBuf,
    pub(crate) file_name: String,
    pub(crate) content_type: String,
    pub(crate) size_bytes: u64,
    pub(crate) line: Option<u32>,
    pub(crate) column: Option<u32>,
}

impl fmt::Debug for ThreadFileViewGrantScope {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ThreadFileViewGrantScope")
            .field("workspace_id", &self.workspace_id)
            .field("thread_id", &self.thread_id)
            .field("turn_id", &self.turn_id)
            .field("item_id", &self.item_id)
            .field("canonical_root", &"[REDACTED]")
            .field("canonical_path", &"[REDACTED]")
            .field("file_name", &self.file_name)
            .field("content_type", &self.content_type)
            .field("size_bytes", &self.size_bytes)
            .field("line", &self.line)
            .field("column", &self.column)
            .finish()
    }
}

impl ThreadFileViewGrantScope {
    fn validate(&self) -> Result<(), ViewGrantError> {
        validate_scope_ids([
            self.workspace_id.as_str(),
            self.thread_id.as_str(),
            self.turn_id.as_str(),
            self.item_id.as_str(),
        ])?;
        if !self.canonical_root.is_absolute()
            || !self.canonical_path.is_absolute()
            || !self.canonical_path.starts_with(&self.canonical_root)
            || self.file_name.is_empty()
            || self.file_name.len() > 255
            || self.file_name.chars().any(char::is_control)
            || self.content_type.is_empty()
            || self.content_type.len() > 255
            || self.content_type.chars().any(char::is_control)
            || self.size_bytes > pioneer_protocol::THREAD_FILE_VIEW_MAX_BYTES
            || self.line == Some(0)
            || self.column == Some(0)
        {
            return Err(ViewGrantError::InvalidScope);
        }
        Ok(())
    }
}

fn validate_scope_ids<'a>(values: impl IntoIterator<Item = &'a str>) -> Result<(), ViewGrantError> {
    for value in values {
        if value.is_empty()
            || value.len() > MAX_SCOPE_ID_BYTES
            || value.trim() != value
            || value.chars().any(char::is_control)
        {
            return Err(ViewGrantError::InvalidScope);
        }
    }
    Ok(())
}

pub(crate) struct OpaqueViewGrantSecret {
    value: Option<String>,
}

impl OpaqueViewGrantSecret {
    pub(crate) fn into_relative_url(mut self) -> String {
        let mut secret = self
            .value
            .take()
            .expect("view-grant secret may be returned only once");
        let relative_url = format!("/storage/views/{secret}");
        secret.zeroize();
        relative_url
    }
}

impl fmt::Debug for OpaqueViewGrantSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("OpaqueViewGrantSecret([REDACTED])")
    }
}

impl Drop for OpaqueViewGrantSecret {
    fn drop(&mut self) {
        if let Some(value) = self.value.as_mut() {
            value.zeroize();
        }
    }
}

pub(crate) struct IssuedViewGrant {
    pub(crate) secret: OpaqueViewGrantSecret,
    pub(crate) expires_at_unix: u64,
}

impl fmt::Debug for IssuedViewGrant {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IssuedViewGrant")
            .field("secret", &"[REDACTED]")
            .field("expires_at_unix", &self.expires_at_unix)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedViewGrant {
    pub(crate) scope: ViewGrantScope,
    pub(crate) protocol_version: u16,
    pub(crate) issued_at_unix: u64,
    pub(crate) expires_at_unix: u64,
}

pub(crate) struct ViewGrantLease {
    pub(crate) key: ViewGrantHash,
    pub(crate) grant: ResolvedViewGrant,
    cancellation: CancellationToken,
    cancellation_wait: Pin<Box<dyn Future<Output = ()> + Send>>,
    _permit: OwnedSemaphorePermit,
}

impl fmt::Debug for ViewGrantLease {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ViewGrantLease")
            .field("grant", &self.grant)
            .field("concurrency_permit", &"held")
            .field("invalidated", &self.cancellation.is_cancelled())
            .finish()
    }
}

impl ViewGrantLease {
    pub(crate) fn invalidated(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    pub(crate) fn poll_invalidated(&mut self, context: &mut Context<'_>) -> Poll<()> {
        self.cancellation_wait.as_mut().poll(context)
    }

    pub(crate) fn cancellation_token(&self) -> CancellationToken {
        self.cancellation.clone()
    }
}

struct AppGrantActivity {
    connection: crate::session::ConnectionId,
    _hold: crate::message::AppActivityHold,
}

pub(crate) struct AppBrowserView {
    pub(crate) origin: String,
    pub(crate) entry_path: String,
}

struct AppBrowserGrant {
    view: AppBrowserView,
    redeem_until: u64,
    session: Option<ViewGrantHash>,
}

#[derive(Clone, Copy)]
pub(crate) enum AppViewCredential<'a> {
    Legacy(&'a str),
    Bootstrap { secret: &'a str, origin: &'a str },
    Session { secret: &'a str, origin: &'a str },
}

struct StoredViewGrant {
    browser: Option<AppBrowserGrant>,
    app_activity: Option<AppGrantActivity>,
    scope: ViewGrantScope,
    protocol_version: u16,
    issued_at_unix: u64,
    expires_at_unix: u64,
    concurrency: Arc<Semaphore>,
    cancellation: CancellationToken,
}

impl fmt::Debug for StoredViewGrant {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StoredViewGrant")
            .field("scope", &self.scope)
            .field("protocol_version", &self.protocol_version)
            .field("issued_at_unix", &self.issued_at_unix)
            .field("expires_at_unix", &self.expires_at_unix)
            .field(
                "available_concurrency",
                &self.concurrency.available_permits(),
            )
            .finish()
    }
}

// A pending open still needs an execution after its first RPC has returned.
const APP_OPEN_DEADLINE: std::time::Duration = std::time::Duration::from_secs(180);
type PendingAppKey = (crate::session::ConnectionId, String, Option<u64>);

struct PendingAppOpen {
    session: AuthSessionId,
    _hold: crate::message::AppActivityHold,
    _cancel_expiry: tokio_util::sync::DropGuard,
}

struct ViewGrantState {
    pending_apps: HashMap<PendingAppKey, PendingAppOpen>,
    latest_app_openings: HashMap<(crate::session::ConnectionId, String), (AuthSessionId, u64)>,
    accepting: bool,
    grants: HashMap<ViewGrantHash, StoredViewGrant>,
    by_session: HashMap<AuthSessionId, HashSet<ViewGrantHash>>,
}

impl Default for ViewGrantState {
    fn default() -> Self {
        Self {
            latest_app_openings: HashMap::new(),
            accepting: true,
            pending_apps: HashMap::new(),
            grants: HashMap::new(),
            by_session: HashMap::new(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ViewGrantLimits {
    ttl_secs: u64,
    global: usize,
    per_session: usize,
    streams_per_grant: usize,
}

impl ViewGrantLimits {
    fn from_config(config: &GatewayArtifactsConfig) -> Result<Self, ViewGrantError> {
        if !(VIEW_GRANT_TTL_MIN_SECS..=VIEW_GRANT_TTL_MAX_SECS)
            .contains(&config.view_grant_ttl_secs)
            || config.view_grants_global == 0
            || config.view_grants_per_session == 0
            || config.view_grants_per_session > config.view_grants_global
            || config.view_grant_streams == 0
            || config.view_grant_streams > Semaphore::MAX_PERMITS
        {
            return Err(ViewGrantError::InvalidConfig);
        }
        Ok(Self {
            ttl_secs: config.view_grant_ttl_secs,
            global: config.view_grants_global,
            per_session: config.view_grants_per_session,
            streams_per_grant: config.view_grant_streams,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ViewGrantError {
    InvalidConfig,
    InvalidScope,
    Clock,
    Capacity,
    UnknownOrExpired,
    Concurrency,
    ShuttingDown,
}

pub(crate) struct ViewGrantService {
    hash_key: [u8; 32],
    pub(crate) app_origins: crate::app_view_origin::AppViewOrigins,
    limits: ViewGrantLimits,
    clock: Arc<dyn ViewGrantClock>,
    state: Mutex<ViewGrantState>,
}

impl fmt::Debug for ViewGrantService {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ViewGrantService")
            .field("hash_key", &"[REDACTED]")
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl Drop for ViewGrantService {
    fn drop(&mut self) {
        self.hash_key.zeroize();
    }
}

impl ViewGrantService {
    #[cfg(test)]
    pub(crate) fn new(config: &GatewayArtifactsConfig) -> Result<Arc<Self>, ViewGrantError> {
        Self::new_with_app_origins(config, None, None, None)
    }

    pub(crate) fn new_with_app_origins(
        config: &GatewayArtifactsConfig,
        domain: Option<&str>,
        port: Option<u16>,
        relay_peer: Option<std::net::IpAddr>,
    ) -> Result<Arc<Self>, ViewGrantError> {
        let app_origins = crate::app_view_origin::AppViewOrigins::new(domain, port, relay_peer)
            .map_err(|_| ViewGrantError::InvalidConfig)?;
        let mut hash_key = [0_u8; 32];
        fill(&mut hash_key);
        Self::configured(
            config,
            Arc::new(SystemViewGrantClock),
            hash_key,
            app_origins,
        )
    }

    #[cfg(test)]
    fn with_clock_and_key(
        config: &GatewayArtifactsConfig,
        clock: Arc<dyn ViewGrantClock>,
        hash_key: [u8; 32],
    ) -> Result<Arc<Self>, ViewGrantError> {
        Self::configured(
            config,
            clock,
            hash_key,
            crate::app_view_origin::AppViewOrigins::new(None, None, None).unwrap(),
        )
    }

    fn configured(
        config: &GatewayArtifactsConfig,
        clock: Arc<dyn ViewGrantClock>,
        mut hash_key: [u8; 32],
        app_origins: crate::app_view_origin::AppViewOrigins,
    ) -> Result<Arc<Self>, ViewGrantError> {
        let limits = match ViewGrantLimits::from_config(config) {
            Ok(limits) => limits,
            Err(error) => {
                hash_key.zeroize();
                return Err(error);
            }
        };
        Ok(Arc::new(Self {
            hash_key,
            app_origins,
            limits,
            clock,
            state: Mutex::new(ViewGrantState::default()),
        }))
    }

    pub(crate) fn mint(&self, scope: ViewGrantScope) -> Result<IssuedViewGrant, ViewGrantError> {
        self.mint_with_activity(scope, None, None)
            .map(|(issued, _, _)| issued)
    }

    pub(crate) fn retain_pending_app(
        self: &Arc<Self>,
        connection: crate::session::ConnectionId,
        app: &str,
        opening_id: Option<u64>,
        session: &AuthSessionId,
        hold: crate::message::AppActivityHold,
    ) -> Result<(), ViewGrantError> {
        let key = (connection, app.to_owned(), opening_id);
        let mut state = self.lock_state();
        if !state.accepting {
            return Err(ViewGrantError::ShuttingDown);
        }
        if let Some(pending) = state.pending_apps.get_mut(&key) {
            // A retry can acquire the replacement execution while releasing
            // the old one. Keep the original deadline for this opening.
            if &pending.session != session {
                return Err(ViewGrantError::InvalidScope);
            }
            pending._hold = hold;
            return Ok(());
        }
        if state.pending_apps.len() >= self.limits.global
            || state
                .pending_apps
                .values()
                .filter(|open| &open.session == session)
                .count()
                >= self.limits.per_session
        {
            return Err(ViewGrantError::Capacity);
        }
        let cancellation = CancellationToken::new();
        state.pending_apps.insert(
            key.clone(),
            PendingAppOpen {
                session: session.clone(),
                _hold: hold,
                _cancel_expiry: cancellation.clone().drop_guard(),
            },
        );
        let expiry = tokio::time::Instant::now() + APP_OPEN_DEADLINE;
        let owner = Arc::downgrade(self);
        tokio::spawn(async move {
            tokio::select! {
                _ = cancellation.cancelled() => {},
                _ = tokio::time::sleep_until(expiry) => {
                    if let Some(owner) = owner.upgrade() {
                        let mut state = owner.lock_state();
                        if !cancellation.is_cancelled() {
                            state.pending_apps.remove(&key);
                        }
                    }
                }
            }
        });
        Ok(())
    }

    /// Clients allocate increasing tickets on a connection. Keep a single
    /// watermark per App independently of pending holds and their expiry.
    pub(crate) fn claim_app_opening(
        &self,
        connection: crate::session::ConnectionId,
        app: &str,
        session: &AuthSessionId,
        opening_id: Option<u64>,
    ) -> Result<bool, ViewGrantError> {
        let mut state = self.lock_state();
        if !state.accepting {
            return Err(ViewGrantError::ShuttingDown);
        }
        let Some(ticket) = opening_id else {
            return Ok(false);
        };
        use std::collections::hash_map::Entry;
        match state
            .latest_app_openings
            .entry((connection, app.to_owned()))
        {
            Entry::Vacant(record) => {
                record.insert((session.clone(), ticket));
                Ok(true)
            }
            Entry::Occupied(mut record) => {
                let (owner, latest) = record.get_mut();
                if &*owner != session {
                    return Err(ViewGrantError::InvalidScope);
                }
                if ticket <= *latest {
                    return Ok(false);
                }
                *latest = ticket;
                Ok(true)
            }
        }
    }

    pub(crate) fn finish_pending_app(
        &self,
        connection: crate::session::ConnectionId,
        app: &str,
        opening_id: Option<u64>,
    ) {
        self.lock_state()
            .pending_apps
            .remove(&(connection, app.to_owned(), opening_id));
    }

    pub(crate) fn mint_app(
        self: &Arc<Self>,
        scope: ViewGrantScope,
        connection: crate::session::ConnectionId,
        hold: crate::message::AppActivityHold,
        attempt: &CancellationToken,
        browser: Option<AppBrowserView>,
    ) -> Result<IssuedViewGrant, ViewGrantError> {
        let (issued, hash, cancellation) = self.mint_with_activity(
            scope,
            Some((
                AppGrantActivity {
                    connection,
                    _hold: hold,
                },
                attempt,
            )),
            browser,
        )?;
        let owner = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                let delay = {
                    let Some(owner) = owner.upgrade() else {
                        return;
                    };
                    let mut state = owner.lock_state();
                    let Some(grant) = state.grants.get(&hash) else {
                        return;
                    };
                    match owner.clock.now_unix() {
                        Ok(now) if grant.expires_at_unix > now => {
                            std::time::Duration::from_secs(grant.expires_at_unix - now)
                        }
                        now => {
                            if now.is_ok() {
                                record_view_grant_event("expired", "ttl_elapsed");
                            }
                            Self::remove_grant_locked(&mut state, &hash);
                            return;
                        }
                    }
                };
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = tokio::time::sleep(delay) => {},
                }
            }
        });
        Ok(issued)
    }

    fn mint_with_activity(
        &self,
        scope: ViewGrantScope,
        app_activity: Option<(AppGrantActivity, &CancellationToken)>,
        browser: Option<AppBrowserView>,
    ) -> Result<(IssuedViewGrant, ViewGrantHash, CancellationToken), ViewGrantError> {
        if let Err(error) = scope.validate() {
            record_view_grant_event("rejected", "invalid_scope");
            return Err(error);
        }
        let issued_at_unix = self.clock.now_unix().map_err(|error| {
            record_view_grant_event("rejected", "clock");
            error
        })?;
        let expires_at_unix = issued_at_unix
            .checked_add(self.limits.ttl_secs)
            .ok_or_else(|| {
                record_view_grant_event("rejected", "clock");
                ViewGrantError::Clock
            })?;
        let mut state = self.lock_state();
        // Runtime cleanup cancels the attempt before taking this same grant
        // lock to invalidate its grants. A late mint cannot escape that fence.
        if app_activity
            .as_ref()
            .is_some_and(|(_, attempt)| attempt.is_cancelled())
        {
            return Err(ViewGrantError::UnknownOrExpired);
        }
        if !state.accepting {
            record_view_grant_event("rejected", "shutting_down");
            return Err(ViewGrantError::ShuttingDown);
        }
        self.prune_expired_locked(&mut state, issued_at_unix);

        let session_count = state
            .by_session
            .get(&scope.auth_session_id)
            .map_or(0, HashSet::len);
        if state.grants.len() >= self.limits.global || session_count >= self.limits.per_session {
            record_view_grant_event("rejected", "capacity");
            return Err(ViewGrantError::Capacity);
        }

        let (secret, hash) = loop {
            let mut secret = generate_secret();
            let hash = self.hash_secret(secret.as_str());
            if !state.grants.contains_key(&hash) {
                break (secret, hash);
            }
            secret.zeroize();
        };
        state
            .by_session
            .entry(scope.auth_session_id.clone())
            .or_default()
            .insert(hash);
        let cancellation = CancellationToken::new();
        state.grants.insert(
            hash,
            StoredViewGrant {
                browser: browser.map(|view| AppBrowserGrant {
                    view,
                    redeem_until: issued_at_unix.saturating_add(60),
                    session: None,
                }),
                app_activity: app_activity.map(|(activity, _)| activity),
                scope,
                protocol_version: pioneer_protocol::PIONEER_PROTOCOL_VERSION_NUMBER,
                issued_at_unix,
                expires_at_unix,
                concurrency: Arc::new(Semaphore::new(self.limits.streams_per_grant)),
                cancellation: cancellation.clone(),
            },
        );
        record_view_grant_event("minted", "created");

        Ok((
            IssuedViewGrant {
                secret: OpaqueViewGrantSecret {
                    value: Some(secret),
                },
                expires_at_unix,
            },
            hash,
            cancellation,
        ))
    }

    fn resolve_entry(
        &self,
        key: ViewGrantHash,
        credential: Option<AppViewCredential<'_>>,
    ) -> Result<(ResolvedViewGrant, Arc<Semaphore>, CancellationToken), ViewGrantError> {
        let now_unix = self.clock.now_unix().map_err(|error| {
            record_view_grant_event("rejected", "clock");
            error
        })?;
        let mut state = self.lock_state();
        if !state.accepting {
            record_view_grant_event("rejected", "shutting_down");
            return Err(ViewGrantError::ShuttingDown);
        }
        self.prune_expired_locked(&mut state, now_unix);
        let Some(stored) = state.grants.get(&key) else {
            record_view_grant_event("rejected", "unknown_or_expired");
            return Err(ViewGrantError::UnknownOrExpired);
        };
        match (credential, &stored.browser) {
            (None | Some(AppViewCredential::Legacy(_)), None) => {}
            (Some(AppViewCredential::Bootstrap { origin, .. }), Some(browser))
                if origin == browser.view.origin
                    && browser.session.is_none()
                    && now_unix < browser.redeem_until => {}
            (Some(AppViewCredential::Session { secret, origin }), Some(browser))
                if origin == browser.view.origin
                    && browser.session.is_some_and(|expected| {
                        secret.split_once('.').is_some_and(|(_, token)| {
                            valid_presented_secret(token)
                                && self.session_mac(token).verify_slice(&expected).is_ok()
                        })
                    }) => {}
            _ => return Err(ViewGrantError::UnknownOrExpired),
        }
        let grant = ResolvedViewGrant {
            scope: stored.scope.clone(),
            protocol_version: stored.protocol_version,
            issued_at_unix: stored.issued_at_unix,
            expires_at_unix: stored.expires_at_unix,
        };
        Ok((
            grant,
            stored.concurrency.clone(),
            stored.cancellation.clone(),
        ))
    }

    fn session_mac(&self, token: &str) -> Hmac<Sha256> {
        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(&self.hash_key)
            .expect("HMAC-SHA256 accepts a 32-byte key");
        mac.update(b"pioneer:app-view-session:v1\0");
        mac.update(token.as_bytes());
        mac
    }

    pub(crate) fn exchange_app_bootstrap(
        &self,
        key: ViewGrantHash,
        origin: &str,
    ) -> Result<(String, String), ViewGrantError> {
        let now = self.clock.now_unix()?;
        let mut state = self.lock_state();
        if !state.accepting {
            return Err(ViewGrantError::ShuttingDown);
        }
        self.prune_expired_locked(&mut state, now);
        let browser = state
            .grants
            .get_mut(&key)
            .and_then(|grant| grant.browser.as_mut())
            .filter(|browser| {
                browser.view.origin == origin
                    && browser.session.is_none()
                    && browser.redeem_until > now
            })
            .ok_or(ViewGrantError::UnknownOrExpired)?;
        let mut token = generate_secret();
        browser.session = Some(self.session_mac(&token).finalize().into_bytes().into());
        let index = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key);
        let cookie = format!("{index}.{token}");
        token.zeroize();
        Ok((cookie, browser.view.entry_path.clone()))
    }

    fn presented_key(&self, presented: &str) -> Result<ViewGrantHash, ViewGrantError> {
        if !valid_presented_secret(presented) {
            record_view_grant_event("rejected", "invalid_secret_format");
            return Err(ViewGrantError::UnknownOrExpired);
        }
        Ok(self.hash_secret(presented))
    }

    fn app_key(&self, credential: AppViewCredential<'_>) -> Result<ViewGrantHash, ViewGrantError> {
        match credential {
            AppViewCredential::Legacy(secret) | AppViewCredential::Bootstrap { secret, .. } => {
                self.presented_key(secret)
            }
            AppViewCredential::Session { secret, .. } => {
                let (index, _) = secret
                    .split_once('.')
                    .filter(|(index, token)| {
                        valid_presented_secret(index) && valid_presented_secret(token)
                    })
                    .ok_or(ViewGrantError::UnknownOrExpired)?;
                base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(index)
                    .ok()
                    .and_then(|bytes| bytes.try_into().ok())
                    .ok_or(ViewGrantError::UnknownOrExpired)
            }
        }
    }

    pub(crate) fn resolve(&self, presented: &str) -> Result<ViewGrantLease, ViewGrantError> {
        let key = self.presented_key(presented)?;
        let (grant, concurrency, cancellation) = self.resolve_entry(key, None)?;
        let permit = concurrency.try_acquire_owned().map_err(|_| {
            record_view_grant_event("rejected", "concurrency");
            ViewGrantError::Concurrency
        })?;
        Ok(ViewGrantLease {
            key,
            grant,
            cancellation: cancellation.clone(),
            cancellation_wait: Box::pin(cancellation.cancelled_owned()),
            _permit: permit,
        })
    }
    /// App documents share one grant across assets and long-lived streams. A
    /// short cancellable wait preserves the configured stream bound without
    /// failing ordinary browser asset bursts at four concurrent requests.
    pub(crate) async fn resolve_app(
        &self,
        credential: AppViewCredential<'_>,
    ) -> Result<ViewGrantLease, ViewGrantError> {
        let key = self.app_key(credential)?;
        let (grant, concurrency, cancellation) = self.resolve_entry(key, Some(credential))?;
        if !matches!(&grant.scope.subject, ViewGrantSubject::App(_)) {
            return Err(ViewGrantError::InvalidScope);
        }
        let permit = tokio::select! {
            _ = cancellation.cancelled() => return Err(ViewGrantError::UnknownOrExpired),
            result = tokio::time::timeout(std::time::Duration::from_secs(10), concurrency.acquire_owned()) => result.map_err(|_| ViewGrantError::Concurrency)?.map_err(|_| ViewGrantError::UnknownOrExpired)?,
        };
        // A queued browser request must not become authorized by a permit
        // released after expiry. Read the current lease (renewal may extend it).
        let (current, _, _) = self.resolve_entry(key, Some(credential))?;
        if current.scope != grant.scope || cancellation.is_cancelled() {
            return Err(ViewGrantError::UnknownOrExpired);
        }
        Ok(ViewGrantLease {
            key,
            grant,
            cancellation: cancellation.clone(),
            cancellation_wait: Box::pin(cancellation.cancelled_owned()),
            _permit: permit,
        })
    }

    /// Read scope for native lease control without consuming a resource-stream slot.
    pub(crate) fn app_scope(&self, presented: &str) -> Result<ViewGrantScope, ViewGrantError> {
        if !valid_presented_secret(presented) {
            return Err(ViewGrantError::UnknownOrExpired);
        }
        let now = self.clock.now_unix()?;
        let mut state = self.lock_state();
        if !state.accepting {
            return Err(ViewGrantError::ShuttingDown);
        }
        self.prune_expired_locked(&mut state, now);
        let grant = state
            .grants
            .get(&self.hash_secret(presented))
            .ok_or(ViewGrantError::UnknownOrExpired)?;
        if !matches!(&grant.scope.subject, ViewGrantSubject::App(_)) {
            return Err(ViewGrantError::InvalidScope);
        }
        Ok(grant.scope.clone())
    }
    /// Native renewal keeps one App origin/base path stable. Neither an expired
    /// grant nor another principal/session can be adopted by this operation.
    pub(crate) fn renew_app(
        &self,
        presented: &str,
        scope: &ViewGrantScope,
    ) -> Result<u64, ViewGrantError> {
        let now = self.clock.now_unix()?;
        let hash = self.hash_secret(presented);
        let mut state = self.lock_state();
        self.prune_expired_locked(&mut state, now);
        if !state.accepting {
            return Err(ViewGrantError::ShuttingDown);
        }
        let grant = state
            .grants
            .get_mut(&hash)
            .ok_or(ViewGrantError::UnknownOrExpired)?;
        if &grant.scope != scope || !matches!(&scope.subject, ViewGrantSubject::App(_)) {
            return Err(ViewGrantError::InvalidScope);
        }
        grant.expires_at_unix = now
            .checked_add(self.limits.ttl_secs)
            .ok_or(ViewGrantError::Clock)?;
        Ok(grant.expires_at_unix)
    }
    pub(crate) fn close_app(
        &self,
        presented: &str,
        scope: &ViewGrantScope,
    ) -> Result<(), ViewGrantError> {
        let hash = self.hash_secret(presented);
        let mut state = self.lock_state();
        let Some(grant) = state.grants.get(&hash) else {
            return Ok(());
        };
        if &grant.scope != scope || !matches!(&scope.subject, ViewGrantSubject::App(_)) {
            return Err(ViewGrantError::InvalidScope);
        }
        Self::remove_grant_locked(&mut state, &hash);
        Ok(())
    }
    pub(crate) async fn wait_app_expiry(&self, key: ViewGrantHash) {
        loop {
            let now = match self.clock.now_unix() {
                Ok(now) => now,
                Err(_) => return,
            };
            let expiry = self
                .lock_state()
                .grants
                .get(&key)
                .map(|g| g.expires_at_unix);
            let Some(expiry) = expiry.filter(|expiry| *expiry > now) else {
                return;
            };
            tokio::time::sleep(std::time::Duration::from_secs(expiry - now)).await;
        }
    }
    pub(crate) fn invalidate_session(&self, session_id: &AuthSessionId) -> usize {
        let mut state = self.lock_state();
        state
            .pending_apps
            .retain(|_, pending| &pending.session != session_id);
        state
            .latest_app_openings
            .retain(|_, (owner, _)| owner != session_id);
        let Some(hashes) = state.by_session.remove(session_id) else {
            return 0;
        };
        let count = hashes.len();
        for hash in hashes {
            if let Some(grant) = state.grants.remove(&hash) {
                grant.cancellation.cancel();
            }
        }
        count
    }

    pub(crate) fn invalidate_app_views(
        &self,
        workspace: &str,
        app: Option<&str>,
        principal: Option<&PrincipalId>,
    ) {
        let mut state = self.lock_state();
        let revoked: Vec<_> = state
            .grants
            .iter()
            .filter_map(|(hash, grant)| match &grant.scope.subject {
                ViewGrantSubject::App(scope)
                    if scope.workspace_id == workspace
                        && app.is_none_or(|id| id == scope.app_id)
                        && principal.is_none_or(|p| p == &grant.scope.principal_id) =>
                {
                    Some(*hash)
                }
                _ => None,
            })
            .collect();
        for hash in revoked {
            if let Some(grant) = state.grants.remove(&hash) {
                grant.cancellation.cancel();
                if let Some(hashes) = state.by_session.get_mut(&grant.scope.auth_session_id) {
                    hashes.remove(&hash);
                }
            }
        }
        state.by_session.retain(|_, hashes| !hashes.is_empty());
    }
    pub(crate) fn begin_shutdown(&self) -> usize {
        let mut state = self.lock_state();
        state.accepting = false;
        state.pending_apps.clear();
        state.latest_app_openings.clear();
        let grants = std::mem::take(&mut state.grants);
        state.by_session.clear();
        let count = grants.len();
        for grant in grants.into_values() {
            grant.cancellation.cancel();
        }
        count
    }

    pub(crate) fn invalidate_app_connection(&self, connection: crate::session::ConnectionId) {
        let mut state = self.lock_state();
        state
            .pending_apps
            .retain(|(owner, _, _), _| *owner != connection);
        state
            .latest_app_openings
            .retain(|(owner, _), _| *owner != connection);
        let closed: Vec<_> = state
            .grants
            .iter()
            .filter_map(|(hash, grant)| {
                grant
                    .app_activity
                    .as_ref()
                    .is_some_and(|activity| activity.connection == connection)
                    .then_some(*hash)
            })
            .collect();
        for hash in closed {
            Self::remove_grant_locked(&mut state, &hash);
        }
    }

    fn remove_grant_locked(state: &mut ViewGrantState, hash: &ViewGrantHash) {
        if let Some(grant) = state.grants.remove(hash) {
            grant.cancellation.cancel();
            if let Some(session_grants) = state.by_session.get_mut(&grant.scope.auth_session_id) {
                session_grants.remove(hash);
                if session_grants.is_empty() {
                    state.by_session.remove(&grant.scope.auth_session_id);
                }
            }
        }
    }

    fn prune_expired_locked(&self, state: &mut ViewGrantState, now_unix: u64) {
        let expired = state
            .grants
            .iter()
            .filter_map(|(hash, grant)| (grant.expires_at_unix <= now_unix).then_some(*hash))
            .collect::<Vec<_>>();
        for hash in expired {
            record_view_grant_event("expired", "ttl_elapsed");
            Self::remove_grant_locked(state, &hash);
        }
    }

    fn hash_secret(&self, secret: &str) -> ViewGrantHash {
        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(&self.hash_key)
            .expect("HMAC-SHA256 accepts a 32-byte key");
        mac.update(VIEW_GRANT_HASH_DOMAIN);
        mac.update(secret.as_bytes());
        mac.finalize().into_bytes().into()
    }

    fn lock_state(&self) -> MutexGuard<'_, ViewGrantState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn record_view_grant_event(outcome: &'static str, reason_code: &'static str) {
    tracing::debug!(event = "view_grant_lifecycle", outcome, reason_code,);
}

#[async_trait]
impl AuthSessionDisconnectHook for ViewGrantService {
    async fn disconnect_session(
        &self,
        session_id: &AuthSessionId,
        _reason: pioneer_protocol::AuthSessionTerminationReason,
    ) {
        self.invalidate_session(session_id);
    }
}

fn generate_secret() -> String {
    let mut bytes = [0_u8; VIEW_GRANT_SECRET_BYTES];
    fill(&mut bytes);
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    bytes.zeroize();
    encoded
}

fn valid_presented_secret(value: &str) -> bool {
    value.len() == VIEW_GRANT_SECRET_ENCODED_BYTES
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    #[derive(Debug)]
    struct TestClock(AtomicU64);

    impl TestClock {
        const fn new(now_unix: u64) -> Self {
            Self(AtomicU64::new(now_unix))
        }

        fn advance(&self, seconds: u64) {
            self.0.fetch_add(seconds, Ordering::SeqCst);
        }
    }

    impl ViewGrantClock for TestClock {
        fn now_unix(&self) -> Result<u64, ViewGrantError> {
            Ok(self.0.load(Ordering::SeqCst))
        }
    }

    fn config() -> GatewayArtifactsConfig {
        GatewayArtifactsConfig::default()
    }

    fn scope(session_suffix: &str) -> ViewGrantScope {
        ViewGrantScope {
            gateway_id: GatewayId::new("G00000000000000000001").unwrap(),
            principal_id: PrincipalId::new("P00000000000000000001").unwrap(),
            auth_session_id: AuthSessionId::new(format!("S{session_suffix:0>20}")).unwrap(),
            disposition: ViewGrantDisposition::Inline,
            subject: ViewGrantSubject::Artifact(ArtifactViewGrantScope {
                workspace_id: "workspace-1".to_owned(),
                artifact_id: "artifact-1".to_owned(),
                version_id: "version-1".to_owned(),
                artifact_sha256: [0xAB; 32],
                projection_kind: None,
            }),
        }
    }

    fn service(
        config: &GatewayArtifactsConfig,
        clock: Arc<TestClock>,
        key_byte: u8,
    ) -> Arc<ViewGrantService> {
        ViewGrantService::with_clock_and_key(config, clock, [key_byte; 32]).unwrap()
    }

    fn extract_secret(issued: IssuedViewGrant) -> String {
        issued
            .secret
            .into_relative_url()
            .strip_prefix("/storage/views/")
            .unwrap()
            .to_owned()
    }

    #[test]
    fn opening_ticket_survives_releasing_pending_activity() {
        let service = service(&config(), Arc::new(TestClock::new(1_000)), 7);
        let session = scope("1").auth_session_id;
        assert!(
            service
                .claim_app_opening(1, "app-a", &session, Some(4))
                .unwrap()
        );
        service.finish_pending_app(1, "app-a", Some(4));
        assert!(
            !service
                .claim_app_opening(1, "app-a", &session, Some(4))
                .unwrap()
        );
        assert!(
            !service
                .claim_app_opening(1, "app-a", &session, None)
                .unwrap()
        );
        assert!(
            service
                .claim_app_opening(1, "app-b", &session, Some(3))
                .unwrap()
        );
        assert!(
            service
                .claim_app_opening(1, "app-a", &session, Some(5))
                .unwrap()
        );
        assert!(
            !service
                .claim_app_opening(1, "app-a", &session, Some(4))
                .unwrap()
        );
        service.invalidate_app_connection(1);
        assert!(
            service
                .claim_app_opening(1, "app-a", &session, Some(4))
                .unwrap()
        );
    }

    #[test]
    fn generated_secret_is_url_safe_high_entropy_and_stored_only_as_hash() {
        let clock = Arc::new(TestClock::new(1_000));
        let service = service(&config(), clock, 7);
        let issued = service.mint(scope("1")).unwrap();
        let secret = extract_secret(issued);

        assert!(valid_presented_secret(secret.as_str()));
        assert_eq!(secret.len(), VIEW_GRANT_SECRET_ENCODED_BYTES);
        let state_debug = format!("{:?}", service.lock_state().grants);
        assert!(!state_debug.contains(secret.as_str()));
        assert!(service.resolve(secret.as_str()).is_ok());
    }

    #[test]
    fn raw_secret_and_service_debug_are_redacted() {
        let clock = Arc::new(TestClock::new(1_000));
        let service = service(&config(), clock, 7);
        let issued = service.mint(scope("1")).unwrap();
        let debug = format!("{issued:?} {service:?}");

        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains("/storage/views/"));
    }

    #[test]
    fn grant_is_multi_use_until_exact_expiry_and_prunes_afterwards() {
        let clock = Arc::new(TestClock::new(1_000));
        let service = service(&config(), clock.clone(), 7);
        let issued = service.mint(scope("1")).unwrap();
        assert_eq!(issued.expires_at_unix, 1_180);
        let secret = extract_secret(issued);

        drop(service.resolve(secret.as_str()).unwrap());
        drop(service.resolve(secret.as_str()).unwrap());
        clock.advance(179);
        drop(service.resolve(secret.as_str()).unwrap());
        clock.advance(1);
        assert!(matches!(
            service.resolve(secret.as_str()),
            Err(ViewGrantError::UnknownOrExpired)
        ));
        assert!(service.lock_state().grants.is_empty());
        assert!(service.lock_state().by_session.is_empty());
    }

    #[test]
    fn per_grant_concurrency_is_bounded_and_released_by_drop() {
        let mut config = config();
        config.view_grant_streams = 1;
        let clock = Arc::new(TestClock::new(1_000));
        let service = service(&config, clock, 7);
        let secret = extract_secret(service.mint(scope("1")).unwrap());
        let first = service.resolve(secret.as_str()).unwrap();

        assert!(matches!(
            service.resolve(secret.as_str()),
            Err(ViewGrantError::Concurrency)
        ));
        drop(first);
        assert!(service.resolve(secret.as_str()).is_ok());
    }

    #[test]
    fn global_and_per_session_capacity_are_bounded_and_expiry_frees_capacity() {
        let mut config = config();
        config.view_grants_global = 2;
        config.view_grants_per_session = 1;
        let clock = Arc::new(TestClock::new(1_000));
        let service = service(&config, clock.clone(), 7);

        service.mint(scope("1")).unwrap();
        assert!(matches!(
            service.mint(scope("1")),
            Err(ViewGrantError::Capacity)
        ));
        service.mint(scope("2")).unwrap();
        assert!(matches!(
            service.mint(scope("3")),
            Err(ViewGrantError::Capacity)
        ));

        clock.advance(180);
        assert!(service.mint(scope("3")).is_ok());
    }

    #[test]
    fn session_invalidation_removes_only_its_grants() {
        let clock = Arc::new(TestClock::new(1_000));
        let service = service(&config(), clock, 7);
        let first_scope = scope("1");
        let first_session = first_scope.auth_session_id.clone();
        let first = extract_secret(service.mint(first_scope).unwrap());
        let second = extract_secret(service.mint(scope("2")).unwrap());
        let active_lease = service.resolve(first.as_str()).unwrap();

        assert_eq!(service.invalidate_session(&first_session), 1);
        assert!(active_lease.invalidated());
        assert!(matches!(
            service.resolve(first.as_str()),
            Err(ViewGrantError::UnknownOrExpired)
        ));
        assert!(service.resolve(second.as_str()).is_ok());
    }

    #[test]
    fn restart_invalidates_grants_by_empty_store_and_rotated_hash_key() {
        let clock = Arc::new(TestClock::new(1_000));
        let first_service = service(&config(), clock.clone(), 7);
        let secret = extract_secret(first_service.mint(scope("1")).unwrap());
        assert!(first_service.resolve(secret.as_str()).is_ok());

        let restarted_service = service(&config(), clock, 8);
        assert!(matches!(
            restarted_service.resolve(secret.as_str()),
            Err(ViewGrantError::UnknownOrExpired)
        ));
    }

    #[test]
    fn ttl_and_limit_configuration_rejects_out_of_contract_values() {
        let clock = Arc::new(TestClock::new(1_000));
        for ttl in [119, 301] {
            let mut invalid = config();
            invalid.view_grant_ttl_secs = ttl;
            assert!(matches!(
                ViewGrantService::with_clock_and_key(&invalid, clock.clone(), [7; 32]),
                Err(ViewGrantError::InvalidConfig)
            ));
        }

        let mut invalid = config();
        invalid.view_grants_per_session = invalid.view_grants_global + 1;
        assert!(matches!(
            ViewGrantService::with_clock_and_key(&invalid, clock, [7; 32]),
            Err(ViewGrantError::InvalidConfig)
        ));
    }

    #[test]
    fn scope_is_exact_and_bounded() {
        let clock = Arc::new(TestClock::new(1_000));
        let service = service(&config(), clock, 7);
        let expected = scope("1");
        let secret = extract_secret(service.mint(expected.clone()).unwrap());
        let resolved = service.resolve(secret.as_str()).unwrap();

        assert_eq!(resolved.grant.scope, expected);
        assert_eq!(
            resolved.grant.protocol_version,
            pioneer_protocol::PIONEER_PROTOCOL_VERSION_NUMBER
        );

        let mut invalid = scope("2");
        let ViewGrantSubject::Artifact(artifact) = &mut invalid.subject else {
            unreachable!();
        };
        artifact.version_id = "x".repeat(MAX_SCOPE_ID_BYTES + 1);
        assert!(matches!(
            service.mint(invalid),
            Err(ViewGrantError::InvalidScope)
        ));
    }

    #[test]
    fn shutdown_invalidates_existing_grants_and_rejects_new_work() {
        let clock = Arc::new(TestClock::new(1_000));
        let service = service(&config(), clock, 9);
        let secret = extract_secret(service.mint(scope("1")).unwrap());
        let lease = service.resolve(secret.as_str()).unwrap();

        assert_eq!(service.begin_shutdown(), 1);
        assert!(lease.invalidated());
        assert!(matches!(
            service.resolve(secret.as_str()),
            Err(ViewGrantError::ShuttingDown)
        ));
        assert!(matches!(
            service.mint(scope("2")),
            Err(ViewGrantError::ShuttingDown)
        ));
    }

    fn app_scope(session: &str, app: &str, execution: &str) -> ViewGrantScope {
        let mut scoped = scope(session);
        scoped.subject = ViewGrantSubject::App(AppViewGrantScope {
            workspace_id: "ws".into(),
            app_id: app.into(),
            execution_id: execution.into(),
        });
        scoped
    }
    #[test]
    fn app_renewal_keeps_resource_slots_free_and_revocation_cancels_only_its_execution() {
        let mut config = config();
        config.view_grant_ttl_secs = 120;
        config.view_grant_streams = 1;
        let clock = Arc::new(TestClock::new(1000));
        let service = service(&config, clock.clone(), 31);
        let first_scope = app_scope("1", "app-a", "execution-a");
        let first = extract_secret(service.mint(first_scope.clone()).unwrap());
        let second_scope = app_scope("1", "app-b", "execution-b");
        let second = extract_secret(service.mint(second_scope.clone()).unwrap());
        let lease = service.resolve(first.as_str()).unwrap();
        let mut foreign = first_scope.clone();
        foreign.subject = ViewGrantSubject::App(AppViewGrantScope {
            workspace_id: "ws".into(),
            app_id: "app-b".into(),
            execution_id: "execution-b".into(),
        });
        assert_eq!(
            service.renew_app(first.as_str(), &foreign),
            Err(ViewGrantError::InvalidScope)
        );
        assert_eq!(
            service.close_app(first.as_str(), &foreign),
            Err(ViewGrantError::InvalidScope)
        );
        let mut execution_scope = first_scope.clone();
        execution_scope.subject = ViewGrantSubject::App(AppViewGrantScope {
            workspace_id: "ws".into(),
            app_id: "app-a".into(),
            execution_id: "execution-b".into(),
        });
        let mut principal_scope = first_scope.clone();
        principal_scope.principal_id = PrincipalId::new(format!("Q{}", "0".repeat(20))).unwrap();
        let mut session_scope = first_scope.clone();
        session_scope.auth_session_id = AuthSessionId::new(format!("T{}", "0".repeat(20))).unwrap();
        for invalid in [execution_scope, principal_scope, session_scope] {
            assert_eq!(
                service.renew_app(first.as_str(), &invalid),
                Err(ViewGrantError::InvalidScope)
            );
            assert_eq!(
                service.close_app(first.as_str(), &invalid),
                Err(ViewGrantError::InvalidScope)
            );
        }
        clock.advance(60);
        assert_eq!(service.app_scope(first.as_str()).unwrap(), first_scope);
        assert_eq!(
            service.renew_app(first.as_str(), &first_scope).unwrap(),
            1180
        );
        service.renew_app(second.as_str(), &second_scope).unwrap();
        clock.advance(61);
        assert!(service.app_scope(first.as_str()).is_ok());
        service.invalidate_app_views("ws", Some("app-a"), None);
        assert!(lease.invalidated());
        assert!(service.app_scope(first.as_str()).is_err());
        assert!(service.app_scope(second.as_str()).is_ok());
        clock.advance(60);
        assert_eq!(
            service.renew_app(second.as_str(), &second_scope),
            Err(ViewGrantError::UnknownOrExpired)
        );
    }
    #[tokio::test]
    async fn dedicated_browser_exchanges_once_and_keeps_native_revocation() {
        let clock = Arc::new(TestClock::new(1_000));
        let service = service(&config(), clock.clone(), 42);
        let scope = app_scope("1", "app-a", "execution-a");
        let origin = "https://app-a.apps.example.test";
        let mint = || {
            extract_secret(
                service
                    .mint_with_activity(
                        scope.clone(),
                        None,
                        Some(AppBrowserView {
                            origin: origin.to_owned(),
                            entry_path: "/ui/pages/".to_owned(),
                        }),
                    )
                    .unwrap()
                    .0,
            )
        };
        let secret = mint();
        let credential = AppViewCredential::Bootstrap {
            secret: &secret,
            origin,
        };
        assert!(
            service
                .resolve_app(AppViewCredential::Legacy(&secret))
                .await
                .is_err()
        );
        assert!(
            service
                .resolve_app(AppViewCredential::Bootstrap {
                    secret: &secret,
                    origin: "https://app-b.apps.example.test",
                })
                .await
                .is_err()
        );
        let bootstrap = service.resolve_app(credential).await.unwrap();
        let (cookie, entry) = service
            .exchange_app_bootstrap(bootstrap.key, origin)
            .unwrap();
        assert_eq!(entry, "/ui/pages/");
        assert!(
            service
                .exchange_app_bootstrap(bootstrap.key, origin)
                .is_err()
        );
        drop(bootstrap);
        assert!(service.resolve_app(credential).await.is_err());
        let session = AppViewCredential::Session {
            secret: &cookie,
            origin,
        };
        assert!(
            service
                .resolve_app(AppViewCredential::Session {
                    secret: &cookie,
                    origin: "https://app-b.apps.example.test",
                })
                .await
                .is_err()
        );
        assert!(
            service
                .resolve_app(AppViewCredential::Session {
                    secret: &secret,
                    origin,
                })
                .await
                .is_err()
        );
        let active = service.resolve_app(session).await.unwrap();
        clock.advance(60);
        service.renew_app(&secret, &scope).unwrap();
        service.close_app(&secret, &scope).unwrap();
        assert!(active.invalidated());
        assert!(service.resolve_app(session).await.is_err());

        let expired = mint();
        // Renewing the native lease cannot extend the URL redemption window.
        clock.advance(59);
        service.renew_app(&expired, &scope).unwrap();
        clock.advance(1);
        assert!(
            service
                .resolve_app(AppViewCredential::Bootstrap {
                    secret: &expired,
                    origin,
                })
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn app_asset_bursts_wait_for_capacity_and_queued_resources_are_revoked() {
        use futures_util::FutureExt;
        let mut config = config();
        config.view_grant_streams = 1;
        let clock = Arc::new(TestClock::new(1000));
        let service = service(&config, clock.clone(), 32);
        let scope = app_scope("1", "app-a", "execution-a");
        let issued = extract_secret(service.mint(scope.clone()).unwrap());
        let active = service
            .resolve_app(AppViewCredential::Legacy(issued.as_str()))
            .await
            .unwrap();
        let mut waiting = Box::pin(service.resolve_app(AppViewCredential::Legacy(issued.as_str())));
        assert!(waiting.as_mut().now_or_never().is_none());
        drop(active);
        let active = tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap();
        let mut revoked = Box::pin(service.resolve_app(AppViewCredential::Legacy(issued.as_str())));
        assert!(revoked.as_mut().now_or_never().is_none());
        service.close_app(issued.as_str(), &scope).unwrap();
        assert!(active.invalidated());
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), revoked)
                .await
                .unwrap()
                .is_err()
        );
        let expires = extract_secret(service.mint(scope).unwrap());
        let held = service
            .resolve_app(AppViewCredential::Legacy(expires.as_str()))
            .await
            .unwrap();
        let mut waiting =
            Box::pin(service.resolve_app(AppViewCredential::Legacy(expires.as_str())));
        assert!(waiting.as_mut().now_or_never().is_none());
        clock.advance(config.view_grant_ttl_secs + 1);
        drop(held);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
                .await
                .unwrap()
                .is_err()
        );
        let artifact = extract_secret(service.mint(super::tests::scope("2")).unwrap());
        assert!(matches!(
            service
                .resolve_app(AppViewCredential::Legacy(artifact.as_str()))
                .await,
            Err(ViewGrantError::InvalidScope)
        ));
    }
}
