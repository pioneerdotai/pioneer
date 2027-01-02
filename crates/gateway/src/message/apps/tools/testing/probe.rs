//! The caller selects a path. Only App Runtime can supply the destination,
//! execution credential and cancellation token.
use super::*;
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::{
    Message, client::IntoClientRequest, protocol::WebSocketConfig,
};

const LIMIT: usize = 64 * 1024;

fn valid_path(path: &str) -> bool {
    path.starts_with('/')
        && !path.starts_with("//")
        && !path.contains(['\\', '#'])
        && path.len() <= 4096
        && path.bytes().all(|c| c.is_ascii_graphic())
}

pub(super) async fn send(s: &Session, p: &PackageRecord, a: args::Probe) -> Result<Value> {
    ensure!(
        valid_path(&a.path)
            && a.body.as_ref().is_none_or(|b| b.len() <= LIMIT)
            && matches!(
                a.method.as_str(),
                "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "WS"
            )
            && a.content_type
                .as_ref()
                .is_none_or(|v| v.len() <= 128 && a.method != "WS"),
        "apps.invalid_request"
    );
    s.ready(p).await?;
    let mp = s.mp();
    let _hold = mp
        .admit_app_use_locked(p, false)
        .await?
        .context("apps.runtime_unavailable")?;
    let (addr, key, cancel) = mp
        .app_runtime
        .upstream(&p.id, None)
        .await
        .context("apps.runtime_unavailable")?;
    ensure!(addr.ip().is_loopback(), "apps.runtime_unavailable");
    s.check().await?;
    let operation = async {
        let mut headers = axum::http::HeaderMap::new();
        let mut secret = axum::http::HeaderValue::from_str(key.expose_secret())?;
        secret.set_sensitive(true);
        headers.insert("pioneer-app-execution-credential", secret);
        headers.insert(
            "pioneer-app-base-path",
            axum::http::HeaderValue::from_static("/"),
        );
        headers.insert(
            "pioneer-app-user-id",
            axum::http::HeaderValue::from_str(s.owner())?,
        );
        let (status, text) = if a.method == "WS" {
            let mut request = format!("ws://{addr}{}", a.path).into_client_request()?;
            request.headers_mut().extend(headers);
            let config = WebSocketConfig::default()
                .max_frame_size(Some(LIMIT))
                .max_message_size(Some(LIMIT));
            let (mut socket, response) =
                tokio_tungstenite::connect_async_with_config(request, Some(config), true).await?;
            if let Some(body) = a.body {
                socket.send(Message::Text(body.into())).await?;
            }
            let text = loop {
                match socket.next().await.context("closed")?? {
                    Message::Text(v) => break v.to_string(),
                    Message::Pong(_) | Message::Ping(_) => continue,
                    _ => bail!("apps.test_request_failed"),
                }
            };
            let _ = socket.close(None).await;
            (response.status().as_u16(), text)
        } else {
            if let Some(value) = a.content_type {
                headers.insert("content-type", axum::http::HeaderValue::from_str(&value)?);
            }
            let mut response = reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()?
                .request(a.method.parse()?, format!("http://{addr}{}", a.path))
                .headers(headers)
                .body(a.body.unwrap_or_default())
                .send()
                .await?;
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await? {
                ensure!(
                    body.len() + chunk.len() <= LIMIT,
                    "apps.test_request_failed"
                );
                body.extend_from_slice(&chunk);
            }
            (response.status().as_u16(), String::from_utf8(body)?)
        };
        Ok::<_, anyhow::Error>(
            json!({"status":status,"body":text.replace(key.expose_secret(),"[redacted]")}),
        )
    };
    tokio::select! {
        biased;
        _=cancel.cancelled()=>bail!("apps.test_request_failed"),
        result=tokio::time::timeout(Duration::from_secs(15),operation)=>result.context("apps.test_request_failed")?.map_err(|_|anyhow::anyhow!("apps.test_request_failed")),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn probes_only_take_paths() {
        assert!(super::valid_path("/ready?check=1"));
        for path in [
            "//external",
            "https://external",
            "/\\external",
            "/a#fragment",
            "/a\r\nheader: value",
        ] {
            assert!(!super::valid_path(path));
        }
    }
}
