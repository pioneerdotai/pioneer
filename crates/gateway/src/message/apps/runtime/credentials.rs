//! Bind each approved origin to a short-lived, unguessable URL. Only the
//! running step has a route to this listener. Dropping serve() closes every
//! connection, including requests waiting for an upstream response.
use crate::message::program_tools::{Names, header_name, valid_method};
use anyhow::{Context, Result, ensure};
use axum::{
    body::Body,
    http::{HeaderValue, Request, Response, StatusCode},
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use pioneer_keystore::UserSecretMeta;
use pioneer_protocol::TurnExecutionSecuritySnapshot;
use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
};
use tokio::net::TcpListener;
use url::Url;
use zeroize::Zeroizing;

pub(super) struct Credentials {
    listener: TcpListener,
    names: Names,
    routes: BTreeMap<String, (UserSecretMeta, reqwest::Client)>,
    pub(super) urls: BTreeMap<String, String>,
    pub(super) port: u16,
}

impl Credentials {
    pub(super) async fn bind(
        names: Names,
        requested: &BTreeSet<String>,
        policy: &TurnExecutionSecuritySnapshot,
    ) -> Result<Option<Self>> {
        if requested.is_empty() {
            return Ok(None);
        }
        let entries = names.list().await?;
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let port = listener.local_addr()?.port();
        let mut routes = BTreeMap::new();
        let mut urls = BTreeMap::new();
        for name in requested {
            let entry = entries
                .iter()
                .find(|m| m.name == *name)
                .context("secret_unavailable")?;
            let origin = Url::parse(entry.origin.as_deref().context("secret_unavailable")?)?;
            let client = pioneer_tools::handlers::credential_http_client(policy, &origin)?;
            let key = hex::encode(rand::random::<[u8; 32]>());
            urls.insert(
                name.clone(),
                format!("http://host.microsandbox.internal:{port}/{key}"),
            );
            routes.insert(key, (entry.clone(), client));
        }
        Ok(Some(Self {
            names,
            listener,
            routes,
            urls,
            port,
        }))
    }

    pub(super) async fn serve(&self) -> Result<()> {
        let mut connections = FuturesUnordered::new();
        loop {
            tokio::select! {
                accepted = self.listener.accept() => {
                    let (stream, _) = accepted?;
                    connections.push(http1::Builder::new().serve_connection(
                        TokioIo::new(stream),
                        service_fn(|request| async move {
                            let response = self.forward(request).await.unwrap_or_else(|_| {
                                let mut denied = Response::new(Body::empty());
                                *denied.status_mut() = StatusCode::FORBIDDEN;
                                denied
                            });
                            Ok::<_, Infallible>(response)
                        }),
                    ));
                },
                _ = connections.next(), if !connections.is_empty() => {}
            }
        }
    }

    async fn forward(&self, request: Request<Incoming>) -> Result<Response<Body>> {
        let (parts, body) = request.into_parts();
        let path = parts
            .uri
            .path()
            .strip_prefix('/')
            .context("missing route")?;
        let (key, suffix) = path.split_once('/').unwrap_or((path, ""));
        let (meta, client) = self.routes.get(key).context("invalid route")?;
        let method = parts.method.as_str();
        ensure!(valid_method(method), "invalid method");
        let header = header_name(meta.header.as_deref().unwrap_or("authorization"))?;
        // set_path cannot replace the origin even for a leading double slash.
        let mut url = Url::parse(meta.origin.as_deref().context("missing origin")?)?;
        url.set_path(&format!("/{suffix}"));
        url.set_query(parts.uri.query());
        let secret = self
            .names
            .resolve(&meta.name, &url, method, &header)
            .await?;
        ensure!(!secret.is_empty(), "empty credential");
        let mut value = if header == "authorization" {
            HeaderValue::from_str(&Zeroizing::new(format!("Bearer {}", secret.as_str())))?
        } else {
            HeaderValue::from_str(&secret)?
        };
        value.set_sensitive(true);
        let mut outgoing = client.request(parts.method, url);
        for (key, value) in parts.headers.iter() {
            // Do not let a guest change the authorized verb or path through
            // routing headers understood by an upstream reverse proxy.
            if header_name(key.as_str()).is_ok()
                && key.as_str() != header
                && !matches!(
                    key.as_str(),
                    "authorization"
                        | "cookie"
                        | "accept-encoding"
                        | "expect"
                        | "forwarded"
                        | "x-http-method"
                        | "x-http-method-override"
                        | "x-method-override"
                        | "x-original-url"
                        | "x-rewrite-url"
                        | "x-original-uri"
                )
                && !key.as_str().starts_with("x-forwarded-")
            {
                outgoing = outgoing.header(key, value);
            }
        }
        let upstream = outgoing
            .header("accept-encoding", "identity")
            .header(header, value)
            .body(reqwest::Body::wrap(body))
            .send()
            .await?;
        let mut response = Response::builder().status(upstream.status());
        for (name, value) in upstream.headers() {
            if header_name(name.as_str()).is_ok()
                && !matches!(name.as_str(), "set-cookie" | "location" | "authorization")
                && !value
                    .as_bytes()
                    .windows(secret.len())
                    .any(|w| w == secret.as_bytes())
            {
                response = response.header(name, value);
            }
        }
        // Retain an overlap so a reflected credential spanning two network
        // frames cannot reach the guest, even with chunked transfer encoding.
        let mut stream = upstream.bytes_stream();
        let sanitized = async_stream::try_stream! {
            let mut buffer = Vec::new();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|_| std::io::Error::other("upstream closed"))?;
                buffer.extend_from_slice(&chunk);
                let n = redact(&mut buffer, secret.as_bytes());
                if n != 0 { yield buffer.drain(..n).collect::<Vec<_>>(); }
            }
            if !buffer.is_empty() { yield buffer; }
        };
        Ok(response.body(Body::from_stream(
            sanitized.map(|v: std::io::Result<Vec<u8>>| v),
        ))?)
    }
}

fn redact(buffer: &mut [u8], key: &[u8]) -> usize {
    let mut offset = 0;
    while offset + key.len() <= buffer.len() {
        if buffer[offset..].starts_with(key) {
            buffer[offset..offset + key.len()].fill(b'*');
            offset += key.len();
        } else {
            offset += 1;
        }
    }
    offset
}

#[cfg(test)]
mod tests {
    #[test]
    fn reflected_token_is_masked_across_frames() {
        let mut pending = b"a tok".to_vec();
        let n = super::redact(&mut pending, b"token");
        let mut result: Vec<_> = pending.drain(..n).collect();
        pending.extend_from_slice(b"en and token");
        super::redact(&mut pending, b"token");
        result.extend(pending);
        assert_eq!(result, b"a ***** and *****");
    }
}
