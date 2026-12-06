//! Dedicated managed App View authority shared by opening and HTTP admission.

use axum::http::{HeaderMap, Uri, uri::Authority};
use pioneer_protocol::{GatewayBaseUrl, app_view_host_label};
use std::net::{IpAddr, SocketAddr};

#[derive(Clone, Debug)]
pub(crate) struct AppViewOrigins {
    domain: Option<String>,
    local_port: Option<u16>,
    relay_peer: Option<IpAddr>,
}

impl AppViewOrigins {
    pub(crate) fn new(
        domain: Option<&str>,
        local_port: Option<u16>,
        relay_peer: Option<IpAddr>,
    ) -> anyhow::Result<Self> {
        if let Some(domain) = domain {
            anyhow::ensure!(
                domain.len() <= 189
                    && domain.contains('.')
                    && !in_zone(domain, "localhost")
                    && domain.split('.').all(valid_label)
                    && matches!(url::Host::parse(domain), Ok(url::Host::Domain(host)) if host == domain),
                "apps.invalid_view_domain"
            );
        }
        Ok(Self {
            domain: domain.map(str::to_owned),
            local_port,
            relay_peer,
        })
    }

    pub(crate) fn origin(&self, app_id: &str, local: bool) -> Option<String> {
        let label = app_view_host_label(app_id)?;
        if local {
            let port = self.local_port?;
            Some(if port == 80 {
                format!("http://{label}.localhost")
            } else {
                format!("http://{label}.localhost:{port}")
            })
        } else {
            let host = format!("{label}.{}", self.domain.as_ref()?);
            pioneer_protocol::relay_app_view_host_parts(&host)
                .is_none()
                .then(|| format!("https://{host}"))
        }
    }

    pub(crate) fn relay_origin(&self, gateway: &GatewayBaseUrl, app_id: &str) -> Option<String> {
        self.relay_peer?;
        let base = url::Url::parse(gateway.as_str()).ok()?;
        let host = pioneer_protocol::relay_app_view_host(&base, app_id)?;
        Some(format!("https://{host}"))
    }

    /// Ordinary Gateway routes must be unreachable on a reserved app host,
    /// including when the app authority or reverse proxy metadata is invalid.
    pub(crate) fn classify(
        &self,
        peer: SocketAddr,
        trusted_proxies: &[IpAddr],
        uri: &Uri,
        headers: &HeaderMap,
        relay_base: impl FnOnce() -> Option<GatewayBaseUrl>,
    ) -> AppHost {
        let trusted = trusted_proxies.contains(&peer.ip());
        let host = uri.authority().map(Authority::as_str);
        let direct = host.or_else(|| single(headers, "host"));
        let forwarded = trusted
            .then(|| single(headers, "x-forwarded-host"))
            .flatten();
        let authority = forwarded.or(direct);
        let hostname = |raw: &str| {
            raw.split(':')
                .next()
                .unwrap_or("")
                .trim_end_matches('.')
                .to_ascii_lowercase()
        };
        let is_reserved = |raw: &str| {
            let hostname = hostname(raw);
            (hostname != "localhost" && in_zone(&hostname, "localhost"))
                || self
                    .domain
                    .as_deref()
                    .is_some_and(|zone| hostname != zone && in_zone(&hostname, zone))
        };
        let is_relay_host =
            |raw: &str| pioneer_protocol::relay_app_view_host_parts(&hostname(raw)).is_some();
        let carries_relay_host = |name| {
            headers.get_all(name).iter().any(|value| {
                value
                    .to_str()
                    .ok()
                    .is_some_and(|value| value.split(',').any(|part| is_relay_host(part.trim())))
            })
        };
        let direct_is_consistent = headers.get_all("host").iter().count() <= 1
            && (host.is_none() || single(headers, "host").is_none_or(|value| Some(value) == host));
        // Reserve Relay App View hostnames even when rollout is disabled or the tunnel is down.
        // On this path the TLS edge preserves Host. Forwarded host has no routing role.
        if direct.is_some_and(is_relay_host)
            || carries_relay_host("host")
            || (trusted && carries_relay_host("x-forwarded-host"))
        {
            let app = (|| {
                if self.relay_peer != Some(peer.ip())
                    || !direct_is_consistent
                    || !trusted
                    || headers.contains_key("x-forwarded-host")
                    || single(headers, "x-forwarded-proto") != Some("https")
                    || headers.contains_key("forwarded")
                    || single(headers, "x-forwarded-for")
                        .and_then(|value| value.parse::<IpAddr>().ok())
                        .is_none()
                {
                    return None;
                }
                let authority: Authority = direct?.parse().ok()?;
                if authority.as_str() != authority.host() && authority.port_u16() != Some(443) {
                    return None;
                }
                let gateway = relay_base()?;
                let base = url::Url::parse(gateway.as_str()).ok()?;
                let app_id =
                    pioneer_protocol::relay_app_view_installation_id(&base, authority.host())?;
                Some(AppOrigin {
                    origin: format!("https://{}", authority.host()),
                    app_id,
                    local: false,
                })
            })();
            return app.map_or(AppHost::Rejected, AppHost::App);
        }
        let reserved = direct.is_some_and(is_reserved)
            || (trusted
                && headers.get_all("x-forwarded-host").iter().any(|v| {
                    v.to_str()
                        .ok()
                        .is_some_and(|value| value.split(',').any(|part| is_reserved(part.trim())))
                }))
            || headers
                .get_all("host")
                .iter()
                .any(|v| v.to_str().ok().is_some_and(is_reserved));
        if !reserved {
            return AppHost::Gateway;
        }
        let admitted = (|| {
            if !direct_is_consistent
                || (trusted && headers.get_all("x-forwarded-host").iter().count() > 1)
            {
                return None;
            }
            let authority: Authority = authority?.parse().ok()?;
            let hostname = authority.host();
            if authority.as_str() != hostname && authority.port_u16().is_none() {
                return None;
            }
            let (zone, local) = if in_zone(hostname, "localhost") {
                if !peer.ip().is_loopback()
                    || headers.contains_key("x-forwarded-host")
                    || headers.contains_key("x-forwarded-proto")
                    || headers.contains_key("forwarded")
                    || headers.contains_key("x-forwarded-for")
                    || authority.port_u16().unwrap_or(80) != self.local_port?
                {
                    return None;
                }
                ("localhost", true)
            } else {
                let zone = self.domain.as_deref()?;
                if !trusted
                    || forwarded.is_none()
                    || single(headers, "x-forwarded-proto") != Some("https")
                    || authority.port_u16().unwrap_or(443) != 443
                {
                    return None;
                }
                (zone, false)
            };
            let label = hostname.strip_suffix(zone)?.strip_suffix('.')?;
            let app_id = installation_id(label)?;
            let origin = self.origin(&app_id, local)?;
            Some(AppOrigin {
                app_id,
                origin,
                local,
            })
        })();
        admitted.map_or(AppHost::Rejected, AppHost::App)
    }
}

pub(crate) enum AppHost {
    Gateway,
    Rejected,
    App(AppOrigin),
}

pub(crate) struct AppOrigin {
    pub(crate) app_id: String,
    pub(crate) origin: String,
    pub(crate) local: bool,
}

impl AppOrigin {
    pub(crate) fn cookie_name(&self) -> &'static str {
        if self.local {
            "pioneer_app_view"
        } else {
            "__Host-pioneer-app-view"
        }
    }
}

fn single<'a>(headers: &'a HeaderMap, name: &'static str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn in_zone(hostname: &str, zone: &str) -> bool {
    hostname == zone
        || hostname
            .strip_suffix(zone)
            .is_some_and(|name| name.ends_with('.'))
}

fn valid_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 63
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn installation_id(label: &str) -> Option<String> {
    let id = match label.strip_prefix("0-") {
        Some(encoded) => String::from_utf8(hex::decode(encoded).ok()?).ok()?,
        None => label.to_owned(),
    };
    (app_view_host_label(&id).as_deref() == Some(label)).then_some(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_app_zone_is_reserved_and_bound_to_the_connected_tunnel() {
        let peer: SocketAddr = "127.0.0.1:56000".parse().unwrap();
        let origins = AppViewOrigins::new(None, None, Some(peer.ip())).unwrap();
        let disabled = AppViewOrigins::new(None, None, None).unwrap();
        let gateway =
            GatewayBaseUrl::parse_presentation("https://my-relay.getpioneer.dev").unwrap();
        let other = GatewayBaseUrl::parse_presentation("https://other.getpioneer.dev").unwrap();
        let app_url = origins.relay_origin(&gateway, "Ab").unwrap();
        assert_eq!(app_url, "https://my-relay--ifra.apps.getpioneer.dev");
        let proxy = [peer.ip()];
        let uri = "/health".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            "host",
            app_url.strip_prefix("https://").unwrap().parse().unwrap(),
        );
        headers.insert("x-forwarded-proto", "https".parse().unwrap());
        headers.insert("x-forwarded-for", "192.0.2.1".parse().unwrap());
        assert!(matches!(
            origins.classify(peer, &proxy, &uri, &headers, || Some(gateway.clone())),
            AppHost::App(app) if app.app_id == "Ab" && app.origin == app_url
        ));
        assert!(matches!(
            origins.classify(peer, &proxy, &uri, &headers, || Some(other)),
            AppHost::Rejected
        ));
        assert!(matches!(
            origins.classify(peer, &proxy, &uri, &headers, || None),
            AppHost::Rejected
        ));
        assert!(matches!(
            origins.classify(peer, &[], &uri, &headers, || Some(gateway.clone())),
            AppHost::Rejected
        ));
        assert!(matches!(
            disabled.classify(peer, &proxy, &uri, &headers, || Some(gateway.clone())),
            AppHost::Rejected
        ));
        headers.insert(
            "x-forwarded-host",
            "my-relay.getpioneer.dev".parse().unwrap(),
        );
        assert!(matches!(
            origins.classify(peer, &proxy, &uri, &headers, || Some(gateway)),
            AppHost::Rejected
        ));
        headers.insert("host", "my-relay.getpioneer.dev".parse().unwrap());
        headers.remove("x-forwarded-host");
        assert!(matches!(
            origins.classify(peer, &proxy, &uri, &headers, || panic!("ordinary route")),
            AppHost::Gateway
        ));
    }

    #[test]
    fn relay_namespace_preserves_control_apex_and_self_hosted_https() {
        let peer: SocketAddr = "127.0.0.1:56000".parse().unwrap();
        let proxy = [peer.ip()];
        let uri = "/health".parse().unwrap();
        for relay_peer in [None, Some(peer.ip())] {
            for zone in ["apps.getpioneer.dev", "legacy.apps.getpioneer.dev"] {
                let origins = AppViewOrigins::new(Some(zone), None, relay_peer).unwrap();
                let mut headers = HeaderMap::new();
                headers.insert("host", "apps.getpioneer.dev".parse().unwrap());
                assert!(matches!(
                    origins.classify(peer, &proxy, &uri, &headers, || panic!("control route")),
                    AppHost::Gateway
                ));
                let host = format!("app.{zone}");
                headers.insert("host", host.parse().unwrap());
                headers.insert("x-forwarded-host", host.parse().unwrap());
                headers.insert("x-forwarded-proto", "https".parse().unwrap());
                let expected = format!("https://{host}");
                assert_eq!(
                    origins.origin("app", false).as_deref(),
                    Some(expected.as_str())
                );
                assert!(matches!(
                    origins.classify(peer, &proxy, &uri, &headers, || panic!("self-hosted route")),
                    AppHost::App(app) if app.app_id == "app" && app.origin == expected
                ));
                headers.insert(
                    "x-forwarded-host",
                    "other--ifra.apps.getpioneer.dev".parse().unwrap(),
                );
                assert!(matches!(
                    origins.classify(peer, &proxy, &uri, &headers, || panic!(
                        "reject forwarded Relay authority"
                    )),
                    AppHost::Rejected
                ));
            }
        }
    }

    #[test]
    fn only_a_trusted_https_proxy_or_direct_loopback_can_route_an_app() {
        let origins = AppViewOrigins::new(Some("apps.example.net"), Some(37400), None).unwrap();
        assert_ne!(origins.origin("Ab", true), origins.origin("ab", true));
        let local: SocketAddr = "127.0.0.1:56000".parse().unwrap();
        let remote: SocketAddr = "192.0.2.1:56000".parse().unwrap();
        let proxy = [local.ip()];
        let uri = "/health".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("host", "0-4162.localhost:37400".parse().unwrap());
        assert!(
            matches!(origins.classify(local, &proxy, &uri, &headers, || None), AppHost::App(app) if app.app_id == "Ab")
        );
        assert!(matches!(
            origins.classify(remote, &proxy, &uri, &headers, || None),
            AppHost::Rejected
        ));
        headers.insert("host", "0-4162.apps.example.net".parse().unwrap());
        assert!(matches!(
            origins.classify(remote, &proxy, &uri, &headers, || None),
            AppHost::Rejected
        ));
        headers.insert(
            "x-forwarded-host",
            "0-4162.apps.example.net".parse().unwrap(),
        );
        headers.insert("x-forwarded-proto", "https".parse().unwrap());
        assert!(
            matches!(origins.classify(local, &proxy, &uri, &headers, || None), AppHost::App(app) if app.origin == "https://0-4162.apps.example.net")
        );
        headers.append("x-forwarded-host", "gateway.example.net".parse().unwrap());
        assert!(matches!(
            origins.classify(local, &proxy, &uri, &headers, || None),
            AppHost::Rejected
        ));
    }
}
