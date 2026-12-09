//! Resource transport for exactly one authorized App execution. No HTML/JS rewriting.
use super::{GatewayHttpState, auth::new_request_id, errors::HttpError, views::admit_view_grant};
use crate::{
    app_view_origin::{AppHost, AppOrigin},
    view_grants::{AppViewCredential, ViewGrantSubject},
};
use axum::{
    body::Body,
    extract::{
        ConnectInfo, FromRequestParts, OriginalUri, Path, State,
        ws::{Message, WebSocketUpgrade},
    },
    http::{HeaderMap, HeaderValue, Method, Request, Uri, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use futures_util::{SinkExt, StreamExt};
use std::{net::SocketAddr, time::Duration};

/// Select the dedicated origin before any Gateway path can be matched.
pub(super) async fn route_origin(
    State(state): State<GatewayHttpState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let Some(ConnectInfo(peer)) = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .copied()
    else {
        return next.run(request).await;
    };
    let bootstrap = request
        .uri()
        .path()
        .starts_with(pioneer_protocol::APP_VIEW_BOOTSTRAP_PATH);
    let result = match state.view_grants.app_origins.classify(
        peer,
        &state.config.gateway.trusted_proxy_peers,
        request.uri(),
        request.headers(),
        || state.message_processor.relay_app_view_base_url(),
    ) {
        AppHost::Gateway => return next.run(request).await,
        AppHost::Rejected => Err(HttpError::not_found(new_request_id())),
        AppHost::App(origin) if super::header_policy::headers_within_limit(request.headers()) => {
            serve_origin(&state, peer, &origin, request).await
        }
        AppHost::App(_) => Err(HttpError::bad_request(new_request_id())),
    };
    let referrer_policy = app_referrer_policy(bootstrap || result.is_err());
    let mut response = result.into_response();
    response
        .headers_mut()
        .insert(header::REFERRER_POLICY, referrer_policy);
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn app_referrer_policy(protect_grant: bool) -> HeaderValue {
    if protect_grant {
        HeaderValue::from_static("no-referrer")
    } else {
        HeaderValue::from_static("same-origin")
    }
}

async fn serve_origin(
    state: &GatewayHttpState,
    peer: SocketAddr,
    origin: &AppOrigin,
    request: Request<Body>,
) -> Result<Response, HttpError> {
    let id = new_request_id();
    if !origin_allows(origin, &request) {
        return Err(HttpError::not_found(id));
    }
    let path = request.uri().path().to_owned();
    if let Some(secret) = path.strip_prefix(pioneer_protocol::APP_VIEW_BOOTSTRAP_PATH) {
        if request.method() != Method::GET
            || request.uri().query().is_some()
            || request.headers().contains_key(header::UPGRADE)
        {
            return Err(HttpError::not_found(id));
        }
        let (context, lease) = admit_view_grant(
            state,
            peer,
            request.headers(),
            state
                .view_grants
                .resolve_app(AppViewCredential::Bootstrap {
                    secret,
                    origin: &origin.origin,
                })
                .await,
            id.clone(),
        )
        .await?;
        let ViewGrantSubject::App(scope) = &lease.grant.scope.subject else {
            return Err(HttpError::not_found(id));
        };
        if scope.app_id != origin.app_id {
            return Err(HttpError::not_found(id));
        }
        let (_, _, execution, dev_origin) = state
            .message_processor
            .app_ui_endpoint(&context, scope)
            .await
            .map_err(|_| HttpError::not_found(id.clone()))?;
        if execution.is_cancelled() || lease.invalidated() || dev_origin.is_some() {
            return Err(HttpError::not_found(id));
        }
        let (cookie, entry) = state
            .view_grants
            .exchange_app_bootstrap(lease.key, &origin.origin)
            .map_err(|_| HttpError::not_found(id.clone()))?;
        let mut url = url::Url::parse(&origin.origin)
            .map_err(|_| HttpError::service_unavailable(id.clone()))?;
        url.set_path(&entry);
        let secure = if origin.local { "" } else { "; Secure" };
        return Response::builder()
            .status(axum::http::StatusCode::SEE_OTHER)
            .header(header::LOCATION, url.path())
            .header(
                header::SET_COOKIE,
                format!(
                    "{}={cookie}; Path=/; HttpOnly; SameSite=Strict{secure}",
                    origin.cookie_name(),
                ),
            )
            .body(Body::empty())
            .map_err(|_| HttpError::service_unavailable(id));
    }
    let path = path
        .strip_prefix('/')
        .ok_or_else(|| HttpError::bad_request(id.clone()))?;
    let session = app_session_cookie(request.headers(), origin.cookie_name())
        .ok_or_else(|| HttpError::not_found(id.clone()))?
        .to_owned();
    let uri = request.uri().clone();
    proxy(
        state,
        peer,
        uri,
        path,
        AppViewCredential::Session {
            secret: &session,
            origin: &origin.origin,
        },
        Some(origin),
        request,
    )
    .await
}

fn origin_allows(origin: &AppOrigin, request: &Request<Body>) -> bool {
    let headers = request.headers();
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let supplied = origins.next();
    if origins.next().is_some()
        || supplied.is_some_and(|value| value.as_bytes() != origin.origin.as_bytes())
    {
        return false;
    }
    if headers
        .get_all("sec-fetch-site")
        .iter()
        .any(|value| !matches!(value.as_bytes(), b"same-origin" | b"none"))
        || headers.get_all(header::REFERER).iter().any(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| url::Url::parse(value).ok())
                .is_none_or(|url| url.origin().ascii_serialization() != origin.origin)
        })
    {
        return false;
    }
    supplied.is_some()
        || (!headers.contains_key(header::UPGRADE)
            && matches!(*request.method(), Method::GET | Method::HEAD))
}

fn app_session_cookie<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut found = None;
    for header in headers.get_all(header::COOKIE) {
        for (key, value) in header
            .to_str()
            .ok()?
            .split(';')
            .filter_map(|pair| pair.trim().split_once('='))
        {
            if key == name && found.replace(value).is_some() {
                return None;
            }
        }
    }
    found
}

fn reserved_cookie(name: &str) -> bool {
    name.eq_ignore_ascii_case("pioneer_app_view")
        || name.eq_ignore_ascii_case("__Host-pioneer-app-view")
}

fn upstream_app_cookies(headers: &HeaderMap) -> Option<HeaderValue> {
    let cookies = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|header| header.to_str().ok())
        .flat_map(|header| header.split(';'))
        .map(str::trim)
        .filter(|pair| {
            pair.split_once('=')
                .is_some_and(|(key, _)| protocol_token(key) && !reserved_cookie(key))
        })
        .collect::<Vec<_>>();
    if cookies.is_empty() {
        return None;
    }
    HeaderValue::from_str(&cookies.join("; ")).ok()
}

fn valid_app_set_cookie(cookie: &HeaderValue) -> bool {
    let Ok(cookie) = cookie.to_str() else {
        return false;
    };
    let mut parts = cookie.split(';');
    parts
        .next()
        .and_then(|part| part.split_once('='))
        .is_some_and(|(key, _)| protocol_token(key) && !reserved_cookie(key))
        && parts.all(|attribute| {
            let name = attribute
                .split_once('=')
                .map_or(attribute, |(name, _)| name);
            !name.trim().eq_ignore_ascii_case("domain")
        })
}

pub(super) async fn app_view(
    State(state): State<GatewayHttpState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    OriginalUri(uri): OriginalUri,
    Path((grant, path)): Path<(String, String)>,
    request: Request<Body>,
) -> Result<Response, HttpError> {
    proxy(
        &state,
        peer,
        uri,
        &path,
        AppViewCredential::Legacy(&grant),
        None,
        request,
    )
    .await
}

async fn proxy(
    state: &GatewayHttpState,
    peer: SocketAddr,
    uri: Uri,
    path: &str,
    credential: AppViewCredential<'_>,
    app_origin: Option<&AppOrigin>,
    request: Request<Body>,
) -> Result<Response, HttpError> {
    let id = new_request_id();
    if path.len() > 4096
        || path.contains(['\\', '\0'])
        || path.split('/').any(|v| matches!(v, "." | ".."))
        || uri.query().is_some_and(|q| q.len() > 4096)
    {
        return Err(HttpError::bad_request(id));
    }
    let (mut parts, body) = request.into_parts();
    let (context, lease) = admit_view_grant(
        state,
        peer,
        &parts.headers,
        state.view_grants.resolve_app(credential).await,
        id.clone(),
    )
    .await?;
    let ViewGrantSubject::App(scope) = &lease.grant.scope.subject else {
        return Err(HttpError::not_found(id));
    };
    let lease_key = lease.key;
    if app_origin.is_some_and(|origin| origin.app_id != scope.app_id) {
        return Err(HttpError::not_found(id));
    }
    // Stable across this user's login sessions/devices. App backends can keep
    // personal state alongside installation-wide data without receiving tokens.
    // Construct it from admitted authority; never forward a caller's header.
    let app_user = HeaderValue::from_str(context.principal().principal_id.as_str())
        .map_err(|_| HttpError::service_unavailable(id.clone()))?;
    let content_security_policy = if let Some(origin) = app_origin {
        let socket = if origin.local { "ws" } else { "wss" };
        let (_, authority) = origin
            .origin
            .split_once("://")
            .expect("validated app origin");
        format!(
            "default-src 'self' data: blob:; script-src 'self' 'unsafe-inline' 'wasm-unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; connect-src 'self' {socket}://{authority}; frame-src 'none'; frame-ancestors 'none'; object-src 'none'; worker-src 'none'; base-uri 'self'; form-action 'self'"
        )
    } else {
        app_content_security_policy(
            &parts.headers,
            &parts.uri,
            state
                .config
                .gateway
                .trusted_proxy_peers
                .contains(&peer.ip()),
        )
        .map_err(|_| HttpError::bad_request(id.clone()))?
    };
    let (address, proxy_credential, execution, dev_origin) = state
        .message_processor
        .app_ui_endpoint(&context, scope)
        .await
        .map_err(|_| HttpError::not_found(id.clone()))?;
    let development = dev_origin.is_some();
    let origin = parts.headers.get("origin");
    let allowed_origin = if let Some(app_origin) = app_origin {
        if development {
            return Err(HttpError::not_found(id));
        }
        HeaderValue::from_str(&app_origin.origin).map_err(|_| HttpError::not_found(id.clone()))?
    } else if let Some(dev_origin) = dev_origin {
        let network = crate::transport::network::resolve_request_network(
            peer,
            &parts.headers,
            &state.config.gateway.trusted_proxy_peers,
        );
        if !matches!(
            network,
            crate::request_context::RequestNetworkContext::DirectPeer(peer)
                if peer.ip().is_loopback()
        ) {
            return Err(HttpError::not_found(id));
        }
        let expected = dev_origin.ascii_serialization();
        // The page and HMR stay on the registered local origin. Only SDK
        // fetches and sockets use this scoped grant across origins.
        let supplied = origin.filter(|origin| origin.as_bytes() == expected.as_bytes());
        supplied
            .cloned()
            .ok_or_else(|| HttpError::not_found(id.clone()))?
    } else {
        if origin.is_some_and(|value| value.as_bytes() != b"null") {
            return Err(HttpError::not_found(id));
        }
        HeaderValue::from_static("null")
    };
    let mut target = url::Url::parse(&format!("http://{address}/"))
        .map_err(|_| HttpError::service_unavailable(id.clone()))?;
    target.set_path(&format!("/{path}"));
    target.set_query(uri.query());
    let stream_lease = state
        .http_streams
        .acquire_app(
            &context.principal().session_id,
            context.principal().principal_id.as_str(),
            &scope.workspace_id,
        )
        .map_err(|e| super::content::map_stream_admission(e, id.clone()))?;
    let stream_cancel = stream_lease.cancellation_token();
    let upstream_origin = if let Some(origin) = app_origin {
        let (scheme, authority) = origin
            .origin
            .split_once("://")
            .expect("validated app origin");
        let value = HeaderValue::from_str(authority)
            .map_err(|_| HttpError::service_unavailable(id.clone()))?;
        Some((scheme, value))
    } else {
        None
    };
    let app_cookies = app_origin.and_then(|_| upstream_app_cookies(&parts.headers));
    // A relative reference survives a reverse proxy or client Gateway base prefix.
    // Resolve it against the browser request URL to obtain this grant root.
    let depth = path
        .split('/')
        .filter(|part| !part.is_empty())
        .count()
        .saturating_sub(usize::from(!path.ends_with('/')));
    let base = if app_origin.is_some() {
        "/".to_owned()
    } else if depth == 0 {
        "./".to_owned()
    } else {
        "../".repeat(depth)
    };
    if app_origin.is_none() && parts.method == Method::OPTIONS {
        let mut response = Response::builder().status(204);
        if development {
            response = response.header("vary", "origin");
        }
        return response
            .header("access-control-allow-origin", allowed_origin)
            .header(
                "access-control-allow-methods",
                "GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS",
            )
            .header(
                "access-control-allow-headers",
                "content-type, range, if-range, if-none-match, if-modified-since",
            )
            .header("cache-control", "no-store")
            .body(Body::empty())
            .map_err(|_| HttpError::service_unavailable(id));
    }
    // Host-owned resources use the existing App view identity and origin policy.
    if path == "_pioneer/profiles" || path.starts_with("_pioneer/profiles/") {
        use axum::response::IntoResponse as _;

        let revoked = lease.cancellation_token();
        let mut response = tokio::select! {
            biased;
            _ = execution.cancelled() => return Err(HttpError::not_found(id)),
            _ = revoked.cancelled() => return Err(HttpError::not_found(id)),
            _ = stream_cancel.cancelled() => return Err(HttpError::not_found(id)),
            _ = state.view_grants.wait_app_expiry(lease_key) => return Err(HttpError::not_found(id)),
            result = tokio::time::timeout(Duration::from_secs(10), super::app_profiles::request(
                state, context.principal(), &scope.workspace_id, path,
                &parts.method, &parts.headers, body, &id,
            )) => match result {
                Ok(Ok(response)) => response,
                Ok(Err(error)) => error.into_response(),
                Err(_) => HttpError::service_unavailable(id.clone()).into_response(),
            },
        };
        let headers = response.headers_mut();
        headers.insert("access-control-allow-origin", allowed_origin);
        headers.insert(
            "cross-origin-resource-policy",
            HeaderValue::from_static("cross-origin"),
        );
        headers.insert("cache-control", HeaderValue::from_static("no-store"));
        if development {
            headers.insert("vary", HeaderValue::from_static("origin"));
        }
        return Ok(response);
    }
    if parts
        .headers
        .get("upgrade")
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
    {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        target
            .set_scheme("ws")
            .map_err(|_| HttpError::bad_request(id.clone()))?;
        let mut upstream_request = target
            .as_str()
            .into_client_request()
            .map_err(|_| HttpError::bad_request(id.clone()))?;
        upstream_request.headers_mut().insert(
            "pioneer-app-execution-credential",
            HeaderValue::from_str(proxy_credential.expose_secret())
                .map_err(|_| HttpError::service_unavailable(id.clone()))?,
        );
        upstream_request
            .headers_mut()
            .insert("pioneer-app-user-id", app_user);
        upstream_request.headers_mut().insert(
            "pioneer-app-base-path",
            HeaderValue::from_str(&base).map_err(|_| HttpError::bad_request(id.clone()))?,
        );
        if let Some((scheme, authority)) = &upstream_origin {
            let headers = upstream_request.headers_mut();
            headers.insert(header::HOST, authority.clone());
            headers.insert("x-forwarded-host", authority.clone());
            headers.insert(
                "x-forwarded-proto",
                HeaderValue::from_str(scheme)
                    .map_err(|_| HttpError::service_unavailable(id.clone()))?,
            );
            headers.insert(header::ORIGIN, allowed_origin.clone());
            if let Some(cookies) = app_cookies {
                headers.insert(header::COOKIE, cookies);
            }
        }
        let offers =
            websocket_offers(&parts.headers).map_err(|_| HttpError::bad_request(id.clone()))?;
        let revoked = lease.cancellation_token();
        let (upstream, selected) = tokio::select! {
            biased;
            _ = execution.cancelled() => return Err(HttpError::not_found(id)),
            _ = revoked.cancelled() => return Err(HttpError::not_found(id)),
            _ = stream_cancel.cancelled() => return Err(HttpError::not_found(id)),
            _ = state.view_grants.wait_app_expiry(lease_key) => return Err(HttpError::not_found(id)),
            result = connect_upstream(upstream_request, &offers) => result
                .map_err(|_| HttpError::service_unavailable(id.clone()))?,
        };
        let upgrade = WebSocketUpgrade::from_request_parts(&mut parts, state)
            .await
            .map_err(|_| HttpError::bad_request(id))?;
        let expiry_service = state.view_grants.clone();
        return Ok(upgrade
            .protocols(selected)
            .max_frame_size(1024 * 1024)
            .max_message_size(1024 * 1024)
            .on_upgrade(move |browser| async move {
                use tokio_tungstenite::tungstenite::Message as UpstreamMessage;

                let _stream_lease = stream_lease;
                let _grant_lease = lease;
                let (mut browser_send, mut browser_receive) = browser.split();
                let (mut app_send, mut app_receive) = upstream.split();
                let forward = async {
                    while let Some(Ok(message)) = browser_receive.next().await {
                        let message = match message {
                            Message::Text(value) => UpstreamMessage::Text(value.to_string().into()),
                            Message::Binary(value) => UpstreamMessage::Binary(value),
                            Message::Ping(value) => UpstreamMessage::Ping(value),
                            Message::Pong(value) => UpstreamMessage::Pong(value),
                            Message::Close(_) => break,
                        };
                        if app_send.send(message).await.is_err() {
                            break;
                        }
                    }
                };
                let reverse = async {
                    while let Some(Ok(message)) = app_receive.next().await {
                        let message = match message {
                            UpstreamMessage::Text(value) => Message::Text(value.to_string().into()),
                            UpstreamMessage::Binary(value) => Message::Binary(value),
                            UpstreamMessage::Ping(value) => Message::Ping(value),
                            UpstreamMessage::Pong(value) => Message::Pong(value),
                            _ => break,
                        };
                        if browser_send.send(message).await.is_err() {
                            break;
                        }
                    }
                };
                tokio::select! {
                    biased;
                    _ = execution.cancelled() => {},
                    _ = stream_cancel.cancelled() => {},
                    _ = revoked.cancelled() => {},
                    _ = expiry_service.wait_app_expiry(lease_key) => {},
                    _ = forward => {},
                    _ = reverse => {},
                }
            }));
    }
    let revoked = lease.cancellation_token();
    let body = tokio::select! {
        biased;
        _ = stream_cancel.cancelled() => return Err(HttpError::not_found(id)),
        _ = execution.cancelled() => return Err(HttpError::not_found(id)),
        _ = revoked.cancelled() => return Err(HttpError::not_found(id)),
        result = tokio::time::timeout(Duration::from_secs(30), axum::body::to_bytes(body, 8*1024*1024)) => result.map_err(|_| HttpError::bad_request(id.clone()))?.map_err(|_| HttpError::bad_request(id.clone()))?,
    };
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(10));
    let client = client
        .no_proxy()
        .build()
        .map_err(|_| HttpError::service_unavailable(id.clone()))?;
    let mut request = client
        .request(parts.method, target)
        .header("pioneer-app-base-path", base)
        .header(
            "pioneer-app-execution-credential",
            proxy_credential.expose_secret(),
        )
        .header("pioneer-app-user-id", app_user)
        .body(body);
    if let Some((scheme, authority)) = upstream_origin {
        request = request
            .header(header::HOST, authority.clone())
            .header("x-forwarded-host", authority)
            .header("x-forwarded-proto", scheme);
        if parts.headers.contains_key(header::ORIGIN) {
            request = request.header(header::ORIGIN, &allowed_origin);
        }
        if let Some(cookies) = app_cookies {
            request = request.header(header::COOKIE, cookies);
        }
    }
    // Only selected content headers and app-owned cookies reach the app.
    for name in [
        "content-type",
        "accept",
        "accept-language",
        "range",
        "if-range",
        "if-none-match",
        "if-modified-since",
    ] {
        if let Some(value) = parts.headers.get(name) {
            request = request.header(name, value);
        }
    }
    let upstream = tokio::select! {
        biased;
        _ = stream_cancel.cancelled() => return Err(HttpError::not_found(id)),
        _ = revoked.cancelled() => return Err(HttpError::not_found(id)),
        _ = execution.cancelled() => return Err(HttpError::not_found(id)),
        result = tokio::time::timeout(Duration::from_secs(30), request.send()) => result.map_err(|_| HttpError::service_unavailable(id.clone()))?.map_err(|_| HttpError::service_unavailable(id.clone()))?,
    };
    let mut response = Response::builder().status(upstream.status());
    if development {
        response = response.header("vary", "origin");
    }
    for name in [
        "content-type",
        "content-length",
        "content-encoding",
        "etag",
        "last-modified",
        "content-range",
        "accept-ranges",
        "location",
    ] {
        if let Some(value) = upstream.headers().get(name) {
            if name == "location"
                && let Some(origin) = app_origin
                && !value.to_str().ok().is_some_and(|location| {
                    let base = format!("{}{}", origin.origin, uri.path());
                    url::Url::parse(&base)
                        .and_then(|base| base.join(location))
                        .is_ok_and(|target| {
                            target.origin().ascii_serialization() == origin.origin
                                && target.username().is_empty()
                                && target.password().is_none()
                                && !target
                                    .path()
                                    .starts_with(pioneer_protocol::APP_VIEW_BOOTSTRAP_PATH)
                        })
                })
            {
                return Err(HttpError::bad_request(id));
            }
            response = response.header(name, value);
        }
    }
    if app_origin.is_some() {
        if upstream.status().is_success()
            && let Some(disposition) = upstream.headers().get(header::CONTENT_DISPOSITION)
        {
            response = response.header(header::CONTENT_DISPOSITION, disposition);
        }
        for cookie in upstream.headers().get_all(header::SET_COOKIE) {
            if valid_app_set_cookie(cookie) {
                response = response.header(header::SET_COOKIE, cookie);
            }
        }
    }
    let grants = state.view_grants.clone();
    let expiry = Box::pin(async move { grants.wait_app_expiry(lease_key).await });
    let stream = futures_util::stream::unfold(
        (
            upstream.bytes_stream(),
            lease,
            stream_lease,
            execution,
            revoked,
            stream_cancel,
            expiry,
        ),
        move |(
            mut upstream,
            lease,
            mut capacity,
            execution,
            revoked,
            stream_cancel,
            mut expiry,
        )| async move {
            use super::streams::StreamOutcome;
            let next = tokio::select! {
                _ = execution.cancelled() => { capacity.set_outcome(StreamOutcome::Cancelled); None },
                _ = revoked.cancelled() => { capacity.set_outcome(StreamOutcome::Cancelled); None },
                _ = stream_cancel.cancelled() => { capacity.set_outcome(StreamOutcome::Cancelled); None },
                _ = &mut expiry => { capacity.set_outcome(StreamOutcome::Cancelled); None },
                result = tokio::time::timeout(Duration::from_secs(30), upstream.next()) => match result {
                    Ok(None) => { capacity.set_outcome(StreamOutcome::Completed); None },
                    Ok(Some(Ok(bytes))) => { capacity.record_bytes(bytes.len()); Some(Ok(bytes)) },
                    Ok(Some(Err(error))) => { capacity.set_outcome(StreamOutcome::Failed); Some(Err(error)) },
                    Err(_) => { capacity.set_outcome(StreamOutcome::IdleTimeout); None },
                },
            };
            next.map(|chunk| {
                (
                    chunk,
                    (
                        upstream,
                        lease,
                        capacity,
                        execution,
                        revoked,
                        stream_cancel,
                        expiry,
                    ),
                )
            })
        },
    );
    // App interfaces may compile WebAssembly without enabling JavaScript eval.
    response
        .header("cache-control", "no-store")
        .header("referrer-policy", "no-referrer")
        .header("x-content-type-options", "nosniff")
        .header(
            "cross-origin-resource-policy",
            if app_origin.is_some() {
                "same-origin"
            } else {
                "cross-origin"
            },
        )
        .header("access-control-allow-origin", allowed_origin)
        .header(
            "access-control-expose-headers",
            "content-range, accept-ranges, etag, last-modified",
        )
        .header("content-security-policy", content_security_policy)
        .body(Body::from_stream(stream))
        .map_err(|_| HttpError::service_unavailable(id))
}

pub(super) async fn app_view_root(
    State(state): State<GatewayHttpState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    OriginalUri(uri): OriginalUri,
    Path(grant): Path<String>,
    request: Request<Body>,
) -> Result<Response, HttpError> {
    app_view(
        State(state),
        ConnectInfo(peer),
        OriginalUri(uri),
        Path((grant, String::new())),
        request,
    )
    .await
}

fn app_content_security_policy(
    headers: &axum::http::HeaderMap,
    uri: &axum::http::Uri,
    trusted_proxy: bool,
) -> anyhow::Result<String> {
    let forwarded = if trusted_proxy {
        let mut values = headers.get_all("x-forwarded-host").iter();
        let value = values.next();
        anyhow::ensure!(values.next().is_none(), "apps.invalid_public_authority");
        value.map(|value| value.to_str()).transpose()?
    } else {
        None
    };
    let authority = forwarded
        .or_else(|| uri.authority().map(|value| value.as_str()))
        .or_else(|| headers.get("host").and_then(|value| value.to_str().ok()))
        .ok_or_else(|| anyhow::anyhow!("apps.invalid_public_authority"))?;
    // Accept only a concrete DNS/IP authority and port, never CSP syntax,
    // wildcards, user information or a forwarded multi-host list.
    anyhow::ensure!(
        authority.len() <= 320
            && authority
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b".-:[]".contains(&byte)),
        "apps.invalid_public_authority"
    );
    let endpoint = url::Url::parse(&format!("http://{authority}/"))?;
    anyhow::ensure!(
        endpoint.host_str().is_some(),
        "apps.invalid_public_authority"
    );
    // Sandboxed WebKit documents can reject connect-src 'self'. Explicit
    // sources preserve the same Gateway authority for fetch and WebSocket.
    Ok(format!(
        "default-src 'self' data: blob:; script-src 'self' 'unsafe-inline' 'wasm-unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob: http://{authority} https://{authority}; connect-src 'self' http://{authority} https://{authority} ws://{authority} wss://{authority}; frame-src 'none'; object-src 'none'; worker-src 'none'; base-uri 'self'; form-action 'self'"
    ))
}

fn protocol_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}
fn websocket_offers(headers: &axum::http::HeaderMap) -> anyhow::Result<Vec<String>> {
    let mut offers = Vec::new();
    let mut bytes = 0usize;
    for header in headers.get_all("sec-websocket-protocol") {
        bytes += header.as_bytes().len();
        anyhow::ensure!(bytes <= 2048, "apps.invalid_websocket_protocol");
        for value in header.to_str()?.split(',').map(str::trim) {
            anyhow::ensure!(
                protocol_token(value) && offers.len() < 16 && !offers.iter().any(|v| v == value),
                "apps.invalid_websocket_protocol"
            );
            offers.push(value.to_owned());
        }
    }
    Ok(offers)
}
async fn connect_upstream(
    mut request: tokio_tungstenite::tungstenite::handshake::client::Request,
    offers: &[String],
) -> anyhow::Result<(
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    Option<String>,
)> {
    if !offers.is_empty() {
        request.headers_mut().insert(
            "sec-websocket-protocol",
            HeaderValue::from_str(&offers.join(", "))?,
        );
    }
    let (socket, response) = tokio::time::timeout(
        Duration::from_secs(10),
        tokio_tungstenite::connect_async_with_config(
            request,
            Some(
                tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
                    .max_message_size(Some(1024 * 1024))
                    .max_frame_size(Some(1024 * 1024)),
            ),
            true, // TCP_NODELAY for interactive App WebSocket traffic.
        ),
    )
    .await??;
    anyhow::ensure!(
        !response.headers().contains_key("sec-websocket-extensions"),
        "apps.unrequested_websocket_extensions"
    );
    let values = response.headers().get_all("sec-websocket-protocol");
    anyhow::ensure!(
        values.iter().count() <= 1,
        "apps.invalid_websocket_protocol"
    );
    let selected = values
        .iter()
        .next()
        .map(|value| value.to_str().map(str::to_owned))
        .transpose()?;
    if let Some(protocol) = &selected {
        anyhow::ensure!(
            protocol_token(protocol) && offers.contains(protocol),
            "apps.invalid_websocket_protocol"
        );
    }
    Ok((socket, selected))
}

#[cfg(test)]
mod websocket_negotiation_regressions {
    use super::*;
    use tokio_tungstenite::tungstenite::{
        client::IntoClientRequest,
        handshake::server::{Request, Response},
    };
    #[tokio::test]
    async fn upstream_handshake_preserves_offers_and_rejects_invalid_selection() {
        for (offer, selection, succeeds) in [
            (Some("chat, events"), Some("events"), true),
            (None, None, true),
            (Some("chat"), Some("other"), false),
            (Some("chat"), Some("bad protocol"), false),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let socket = tokio_tungstenite::accept_hdr_async(
                    stream,
                    move |request: &Request, mut response: Response| {
                        assert_eq!(
                            request
                                .headers()
                                .get("sec-websocket-protocol")
                                .map(|v| v.to_str().unwrap()),
                            offer
                        );
                        if let Some(protocol) = selection {
                            response.headers_mut().insert(
                                "sec-websocket-protocol",
                                HeaderValue::from_str(protocol).unwrap(),
                            );
                        }
                        Ok(response)
                    },
                )
                .await;
                if let Ok(mut socket) = socket {
                    let _ = socket
                        .send(tokio_tungstenite::tungstenite::Message::Text(
                            "ready".into(),
                        ))
                        .await;
                }
            });
            let mut headers = axum::http::HeaderMap::new();
            if let Some(offer) = offer {
                headers.insert(
                    "sec-websocket-protocol",
                    HeaderValue::from_str(offer).unwrap(),
                );
            }
            let offers = websocket_offers(&headers).unwrap();
            let request = format!("ws://{address}/ui/socket")
                .into_client_request()
                .unwrap();
            let result = connect_upstream(request, &offers).await;
            assert_eq!(result.is_ok(), succeeds);
            if succeeds {
                let (mut socket, selected) = result.unwrap();
                assert_eq!(selected.as_deref(), selection);
                assert_eq!(
                    socket.next().await.unwrap().unwrap().into_text().unwrap(),
                    "ready"
                );
            }
            server.await.unwrap();
        }
    }
    #[test]
    fn browser_protocol_offers_are_bounded_http_tokens() {
        for invalid in [
            "",
            "chat,,events",
            "bad protocol",
            "chat, chat",
            "chat;parameter",
        ] {
            let mut headers = axum::http::HeaderMap::new();
            headers.insert(
                "sec-websocket-protocol",
                HeaderValue::from_str(invalid).unwrap(),
            );
            assert!(websocket_offers(&headers).is_err());
        }
    }
}

#[cfg(test)]
mod origin_regressions {
    use super::*;

    #[test]
    fn only_same_origin_can_use_unsafe_methods_or_upgrade_sockets() {
        let app = AppOrigin {
            app_id: "abc".into(),
            origin: "https://abc.apps.example.test".into(),
            local: false,
        };
        let allowed = |method, origin: Option<&str>, site: Option<&str>, upgrade| {
            let mut request = Request::builder().method(method).uri("/socket");
            if let Some(origin) = origin {
                request = request.header(header::ORIGIN, origin);
            }
            if let Some(site) = site {
                request = request.header("sec-fetch-site", site);
            }
            if upgrade {
                request = request.header(header::UPGRADE, "websocket");
            }
            origin_allows(&app, &request.body(Body::empty()).unwrap())
        };
        assert!(allowed(Method::GET, None, Some("none"), false));
        assert!(allowed(
            Method::POST,
            Some(&app.origin),
            Some("same-origin"),
            false
        ));
        assert!(allowed(Method::GET, Some(&app.origin), None, true));
        assert!(!allowed(Method::GET, None, Some("same-site"), false));
        assert!(!allowed(Method::POST, None, None, false));
        assert!(!allowed(Method::GET, None, None, true));
        assert!(!allowed(Method::GET, Some("null"), None, true));
        assert!(!allowed(
            Method::POST,
            Some("https://def.apps.example.test"),
            None,
            false
        ));
    }

    #[test]
    fn clean_documents_preserve_origin_on_form_posts_and_bootstrap_hides_referrer() {
        let origin = AppOrigin {
            app_id: "abc".into(),
            origin: "https://abc.apps.example.test".into(),
            local: false,
        };
        assert_eq!(app_referrer_policy(true), "no-referrer");
        assert_eq!(app_referrer_policy(false), "same-origin");

        let form = |sender| {
            Request::post("/settings")
                .header(header::ORIGIN, sender)
                .header(header::REFERER, "https://abc.apps.example.test/settings")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .header("sec-fetch-site", "same-origin")
                .header("sec-fetch-mode", "navigate")
                .body(Body::from("display=compact"))
                .unwrap()
        };
        assert!(origin_allows(&origin, &form(origin.origin.as_str())));
        assert!(!origin_allows(
            &origin,
            &form("https://def.apps.example.test")
        ));
        assert!(!origin_allows(&origin, &form("null")));
    }

    #[test]
    fn proxy_preserves_app_cookies_and_rejects_reserved_or_domain_cookies() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::COOKIE,
            HeaderValue::from_static(
                "theme=dark; __Host-pioneer-app-view=remote; pioneer_app_view=local",
            ),
        );
        assert_eq!(upstream_app_cookies(&headers).unwrap(), "theme=dark");
        assert_eq!(
            app_session_cookie(&headers, "__Host-pioneer-app-view"),
            Some("remote")
        );
        headers.append(
            header::COOKIE,
            HeaderValue::from_static("__Host-pioneer-app-view=second"),
        );
        assert!(app_session_cookie(&headers, "__Host-pioneer-app-view").is_none());
        for value in [
            "theme=dark; Domain=apps.example.test",
            "pioneer_app_view=app",
        ] {
            assert!(!valid_app_set_cookie(
                &HeaderValue::from_str(value).unwrap()
            ));
        }
        assert!(valid_app_set_cookie(&HeaderValue::from_static(
            "theme=dark; Path=/"
        )));
    }
}

#[cfg(test)]
mod content_security_policy_regressions {
    use super::*;

    #[test]
    fn opaque_app_connections_name_only_the_requested_gateway() {
        for (host, forwarded, trusted, expected) in [
            ("127.0.0.1:18778", None, false, "127.0.0.1:18778"),
            ("[::1]:18778", None, false, "[::1]:18778"),
            (
                "internal:18778",
                Some("gateway.example:8443"),
                true,
                "gateway.example:8443",
            ),
            (
                "gateway.example",
                Some("attacker.example"),
                false,
                "gateway.example",
            ),
        ] {
            let mut headers = axum::http::HeaderMap::new();
            headers.insert("host", host.parse().unwrap());
            if let Some(forwarded) = forwarded {
                headers.insert("x-forwarded-host", forwarded.parse().unwrap());
            }
            let policy =
                app_content_security_policy(&headers, &"/".parse().unwrap(), trusted).unwrap();
            let connect = policy
                .split(';')
                .map(str::trim)
                .find(|directive| directive.starts_with("connect-src "))
                .unwrap();
            assert_eq!(
                connect,
                format!(
                    "connect-src 'self' http://{expected} https://{expected} ws://{expected} wss://{expected}"
                )
            );
            assert!(policy.contains("'wasm-unsafe-eval'"));
            assert!(!policy.contains("'unsafe-eval'"));
        }
    }

    #[test]
    fn public_authority_cannot_inject_or_broaden_the_policy() {
        for host in [
            "*.example.com",
            "gateway.example; connect-src *",
            "gateway.example,attacker.example",
            "user@gateway.example",
            "gateway.example/path",
            "gateway.example:99999",
        ] {
            let mut headers = axum::http::HeaderMap::new();
            headers.insert("host", "internal:18778".parse().unwrap());
            headers.insert("x-forwarded-host", host.parse().unwrap());
            assert!(app_content_security_policy(&headers, &"/".parse().unwrap(), true).is_err());
        }
        let mut headers = axum::http::HeaderMap::new();
        headers.append("x-forwarded-host", "gateway.example".parse().unwrap());
        headers.append("x-forwarded-host", "attacker.example".parse().unwrap());
        assert!(app_content_security_policy(&headers, &"/".parse().unwrap(), true).is_err());
        assert!(
            app_content_security_policy(&Default::default(), &"/".parse().unwrap(), false).is_err()
        );
    }
}
