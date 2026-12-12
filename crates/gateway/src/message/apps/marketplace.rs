//! Marketplace requests use the configured Registry as the publisher authority.
//! The PAS signature binds the developer slug and exact archive bytes.
use super::*;
use anyhow::{Context, Result, ensure};
use semver::Version;
use serde::Deserialize;
use url::Url;

const REGISTRY_BASE: &str = "https://registry.getpioneer.dev/apps/";
const PAGE_SIZE: usize = 50;
const MAX_REGISTRY_METADATA_JSON: usize = 512 * 1024;
// Registry sends the full listing for every entry, including 16,000 characters
// each for the long description and release notes. Budget for up to six JSON
// bytes per text character, plus the other bounded fields, URLs and categories.
const MAX_REGISTRY_LISTING_JSON: usize = 256 * 1024;
const MAX_REGISTRY_PAGE_JSON: usize = PAGE_SIZE * MAX_REGISTRY_LISTING_JSON + 1024;

pub(in crate::message) struct Registry {
    base: Url,
    client: reqwest::Client,
}

#[derive(Deserialize)]
struct Listing {
    id: String,
    slug: String,
    name: String,
    description: String,
    icon_url: Option<String>,
    icon_dark_url: Option<String>,
    developer: Developer,
    release: Release,
}

#[derive(Deserialize)]
struct Developer {
    id: String,
    slug: String,
    name: String,
}

#[derive(Deserialize)]
struct Release {
    version: String,
    sha256: String,
    archive_bytes: u64,
    min_gateway_version: Option<String>,
}

#[derive(Deserialize)]
struct RegistryPage {
    apps: Vec<Listing>,
    next_after: Option<String>,
}

#[derive(Deserialize)]
struct Signature {
    scheme: String,
    public_key: String,
    signature: String,
}

fn valid_slug(value: &str) -> bool {
    value.len() <= 96
        && value.split('-').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        })
}

impl Listing {
    fn release(&self, registry: &Registry) -> Result<AppRegistryRelease> {
        ensure!(valid_slug(&self.slug) && valid_slug(&self.developer.slug));
        ensure!(self.release.version.len() <= 128);
        Version::parse(&self.release.version)?;
        ensure!(
            self.release.sha256.len() == 64
                && self
                    .release
                    .sha256
                    .bytes()
                    .all(|b| { b.is_ascii_digit() || (b'a'..=b'f').contains(&b) })
        );
        for id in [&self.id, &self.developer.id] {
            uuid::Uuid::parse_str(id)?;
        }
        Ok(AppRegistryRelease {
            identity: AppRegistryIdentity {
                registry: registry.base.to_string(),
                app_id: self.id.clone(),
                developer_id: self.developer.id.clone(),
            },
            version: self.release.version.clone(),
            sha256: self.release.sha256.clone(),
        })
    }

    fn compatible(&self) -> bool {
        self.release
            .min_gateway_version
            .as_deref()
            .is_none_or(|minimum| {
                Version::parse(minimum).is_ok_and(|minimum| {
                    Version::parse(env!("CARGO_PKG_VERSION"))
                        .is_ok_and(|current| current.cmp_precedence(&minimum).is_ge())
                })
            })
    }
}

const REGISTRY_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(90);

impl Registry {
    fn configured() -> Result<Self> {
        let base =
            std::env::var("PIONEER_APPS_REGISTRY_URL").unwrap_or_else(|_| REGISTRY_BASE.into());
        Self::from_base(&base)
    }

    pub(in crate::message) fn from_base(base: &str) -> Result<Self> {
        let base = Url::parse(&format!("{}/", base.trim_end_matches('/')))?;
        let loopback = match base.host() {
            Some(url::Host::Ipv4(address)) => address.is_loopback(),
            Some(url::Host::Ipv6(address)) => address.is_loopback(),
            _ => false,
        };
        ensure!(base.scheme() == "https" || (base.scheme() == "http" && loopback));
        ensure!(base.host().is_some() && base.username().is_empty() && base.password().is_none());
        ensure!(base.query().is_none() && base.fragment().is_none());
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(std::time::Duration::from_secs(10))
            .timeout(REGISTRY_REQUEST_TIMEOUT)
            .no_gzip()
            .build()?;
        Ok(Self { base, client })
    }

    fn endpoint(&self, segments: &[&str]) -> Result<Url> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid Registry base"))?
            .pop_if_empty()
            .extend(segments);
        Ok(url)
    }

    async fn get(&self, url: Url) -> Result<reqwest::Response> {
        let response = self.client.get(url).send().await?;
        ensure!(response.status() == reqwest::StatusCode::OK);
        Ok(response)
    }

    async fn json<T: serde::de::DeserializeOwned>(&self, url: Url, limit: usize) -> Result<T> {
        let mut response = self.get(url).await?;
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            ensure!(chunk.len() <= limit - body.len());
            body.extend_from_slice(&chunk);
        }
        Ok(serde_json::from_slice(&body)?)
    }

    fn icon(&self, listing: &Listing, dark: bool) -> Option<String> {
        let (slot, url) = if dark {
            ("icon-dark", listing.icon_dark_url.as_deref()?)
        } else {
            ("icon-light", listing.icon_url.as_deref()?)
        };
        // Only render Registry-hosted artwork. A catalog entry must not cause
        // the desktop to contact a host selected by an app publisher.
        let base = self
            .endpoint(&[
                "v1",
                "apps",
                &listing.slug,
                "releases",
                &listing.release.version,
                "media",
                slot,
            ])
            .ok()?;
        let url = self.base.join(url).ok()?;
        (url == base).then(|| url.into())
    }

    async fn archive(
        &self,
        listing: &Listing,
    ) -> Result<(reqwest::Response, tokio::time::Instant)> {
        let Release {
            version,
            sha256,
            archive_bytes,
            ..
        } = &listing.release;
        let route = ["v1", "apps", &listing.slug, "releases", version];
        let signature: Signature = self
            .json(
                self.endpoint(&[&route[..], &["signature"]].concat())?,
                MAX_REGISTRY_METADATA_JSON,
            )
            .await?;
        ensure!(signature.scheme == "pas-release-v1");
        let proof = format!(
            "pas-release-v1\n{}\n{sha256}\n{archive_bytes}",
            listing.developer.slug
        );
        ring::signature::UnparsedPublicKey::new(
            &ring::signature::ED25519,
            hex::decode(signature.public_key)?,
        )
        .verify(proof.as_bytes(), &hex::decode(signature.signature)?)
        .map_err(|_| anyhow::anyhow!("invalid Registry release signature"))?;
        let url = self.endpoint(&[&route[..], &["archive"]].concat())?;
        let deadline = tokio::time::Instant::now() + REGISTRY_REQUEST_TIMEOUT;
        let response = tokio::time::timeout_at(deadline, async {
            loop {
                let mut response = self.client.get(url.clone()).send().await?;
                if response.status() == reqwest::StatusCode::OK {
                    return Ok::<_, anyhow::Error>(response);
                }
                ensure!(response.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE);
                let mut headers = response
                    .headers()
                    .get_all(reqwest::header::RETRY_AFTER)
                    .iter();
                let delay = headers
                    .next()
                    .context("missing Registry Retry-After")?
                    .to_str()?
                    .parse::<u64>()?;
                ensure!(delay > 0 && headers.next().is_none());
                let mut body = Vec::new();
                while let Some(chunk) = response.chunk().await? {
                    ensure!(chunk.len() <= 1024 - body.len());
                    body.extend_from_slice(&chunk);
                }
                let body: serde_json::Value = serde_json::from_slice(&body)?;
                ensure!(body.get("error").and_then(|code| code.as_str()) == Some("downloads_busy"));
                let delay = std::time::Duration::from_secs(delay);
                ensure!(delay < deadline.saturating_duration_since(tokio::time::Instant::now()));
                tokio::time::sleep(delay).await;
            }
        })
        .await??;
        Ok((response, deadline))
    }
}

fn installation(
    listing: &Listing,
    identity: &AppRegistryIdentity,
    parents: &[pioneer_crud::PackageRecord],
    incomplete_components: &std::collections::BTreeSet<String>,
) -> AppCatalogInstallation {
    let mut matching = parents
        .iter()
        .filter(|parent| parent.name == listing.slug && !super::dev::is_dev(parent));
    let Some(parent) = matching.next() else {
        return AppCatalogInstallation::Available;
    };
    if matching.next().is_some() {
        return AppCatalogInstallation::Unavailable;
    }
    let origin = parent.app_registry_origin_json.as_deref();
    let bound = origin.is_some_and(|value| {
        serde_json::from_str::<AppRegistryIdentity>(value)
            .is_ok_and(|recorded| recorded == *identity)
    });
    let target = AppPreviewTarget {
        app_id: parent.id.clone(),
        expected_revision: parent.revision,
    };
    let manual = origin.is_none()
        && (!(matches!(listing.slug.as_str(), "terminal" | "sheets" | "design"))
            || listing.developer.slug == "pioneer");
    let retained = crate::message::packages::retained_app(parent);
    if !retained && !parent.execution_committed() {
        return AppCatalogInstallation::Unavailable;
    }
    let version = parent
        .app_manifest_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .and_then(|manifest| manifest["version"].as_str().map(str::to_owned));
    let compare = version.as_deref().and_then(|current| {
        Some(
            Version::parse(&listing.release.version)
                .ok()?
                .cmp_precedence(&Version::parse(current).ok()?),
        )
    });
    if retained {
        return if bound {
            AppCatalogInstallation::Retained { target }
        } else if manual {
            AppCatalogInstallation::RetainedManual {
                target,
                version,
                downgrade: compare.is_some_and(|order| order.is_lt()),
            }
        } else {
            AppCatalogInstallation::Unavailable
        };
    }
    if bound {
        return AppCatalogInstallation::Installed {
            target,
            version,
            update_available: parent.pending_json.is_none()
                && compare.is_some_and(|order| order.is_gt()),
            partial: incomplete_components.contains(&parent.id)
                || parent
                    .last_error
                    .as_deref()
                    .and_then(|error| serde_json::from_str::<Vec<PluginDiagnostic>>(error).ok())
                    .is_some_and(|diagnostics| {
                        diagnostics
                            .iter()
                            .any(crate::message::packages::diagnostic_affects_status)
                    }),
        };
    }
    if !manual {
        return AppCatalogInstallation::Unavailable;
    }
    AppCatalogInstallation::Manual {
        target,
        version,
        downgrade: compare.is_some_and(|order| order.is_lt()),
    }
}

impl MessageProcessor {
    pub(super) async fn app_marketplace_request(
        &self,
        context: &RequestContext,
        request: JsonRpcRequest,
    ) {
        let result = match Registry::configured() {
            Ok(registry) => {
                self.app_marketplace_result(context, &request, &registry)
                    .await
            }
            Err(_) => Err(plugin_error(&request.id, "apps.registry_unavailable")),
        };
        match result {
            Ok(value) => {
                if let Ok(response) = JsonRpcResponse::from_result(request.id.clone(), &value) {
                    let _ = self.send_json(context.connection_id(), &response).await;
                }
            }
            Err(error) => self.send_error(context.connection_id(), error).await,
        }
    }

    pub(in crate::message) async fn app_marketplace_result(
        &self,
        context: &RequestContext,
        request: &JsonRpcRequest,
        registry: &Registry,
    ) -> std::result::Result<serde_json::Value, JsonRpcErrorResponse> {
        let id = &request.id;
        let fail = |code| plugin_error(id, code);
        let invalid = || fail("apps.invalid_request");
        let params = request.params.clone().ok_or_else(invalid)?;
        let workspace = params
            .get("workspace_id")
            .and_then(|v| v.as_str())
            .ok_or_else(invalid)?;
        let write = request.method == methods::APPS_CATALOG_INSTALL;
        self.plugin_admit(context, id, workspace, write).await?;
        let workspace = self
            .workspace_manager
            .validate_workspace_id(workspace)
            .await
            .map_err(|_| invalid())?;

        if !write {
            let params: AppsCatalogParams =
                serde_json::from_value(params).map_err(|_| invalid())?;
            let mut url = registry.endpoint(&["v1", "apps"]).map_err(|_| invalid())?;
            url.query_pairs_mut()
                .append_pair("limit", &PAGE_SIZE.to_string());
            if let Some(after) = params.after.as_deref() {
                if !valid_slug(after) {
                    return Err(invalid());
                }
                url.query_pairs_mut().append_pair("after", after);
            }
            let page: RegistryPage = registry
                .json(url, MAX_REGISTRY_PAGE_JSON)
                .await
                .map_err(|_| fail("apps.registry_unavailable"))?;
            let parents = self
                .crud_store
                .list_package_installations(&workspace, PackageKind::App)
                .await
                .map_err(|_| fail("plugins.inventory_failed"))?;
            if page.apps.len() > PAGE_SIZE
                || page.next_after.as_ref().is_some_and(|after| {
                    !valid_slug(after)
                        || params.after.as_ref() == Some(after)
                        || page
                            .apps
                            .last()
                            .is_none_or(|listing| &listing.slug != after)
                })
            {
                return Err(fail("apps.registry_unavailable"));
            }
            let slugs: std::collections::BTreeSet<_> =
                page.apps.iter().map(|listing| &listing.slug).collect();
            let ids: Vec<_> = parents
                .iter()
                .filter(|parent| parent.execution_committed() && slugs.contains(&parent.name))
                .map(|parent| parent.id.clone())
                .collect();
            let incomplete_components = self
                .crud_store
                .plugin_components_inventory(&ids)
                .await
                .map_err(|_| fail("plugins.inventory_failed"))?
                .into_iter()
                .filter(|link| {
                    link.status != "installed"
                        && link.diagnostic.as_deref()
                            != Some(pioneer_crud::REGISTRY_RETIRED_COMPONENT)
                })
                .map(|link| link.package_id)
                .collect();
            let mut apps = Vec::with_capacity(page.apps.len());
            for listing in page.apps {
                let release = listing
                    .release(registry)
                    .map_err(|_| fail("apps.registry_unavailable"))?;
                let compatible = architecture().is_ok() && listing.compatible();
                let installation = installation(
                    &listing,
                    &release.identity,
                    &parents,
                    &incomplete_components,
                );
                let icon_url = registry.icon(&listing, false);
                let icon_dark_url = registry.icon(&listing, true);
                apps.push(AppCatalogEntry {
                    slug: listing.slug,
                    name: listing.name,
                    description: listing.description,
                    developer: format!("{} (@{})", listing.developer.name, listing.developer.slug),
                    icon_url,
                    icon_dark_url,
                    release,
                    compatible,
                    installation,
                });
            }
            return Ok(json!(AppsCatalogPage {
                apps,
                next_after: page.next_after
            }));
        }

        let params: AppsCatalogInstallParams =
            serde_json::from_value(params).map_err(|_| invalid())?;
        let slug = &params.slug;
        let version = &params.release.version;
        if !valid_slug(slug) || version.len() > 128 || Version::parse(version).is_err() {
            return Err(invalid());
        }
        if architecture().is_err() {
            return Err(fail(APPS_UNSUPPORTED_HOST_PLATFORM));
        }
        let admission = self
            .try_app_install(&workspace, slug)
            .await
            .map_err(|_| fail("apps.install_busy"))?;
        let listing: Listing = registry
            .json(
                registry
                    .endpoint(&["v1", "apps", slug, "releases", version])
                    .map_err(|_| invalid())?,
                MAX_REGISTRY_METADATA_JSON,
            )
            .await
            .map_err(|_| fail("apps.registry_unavailable"))?;
        if listing.slug != *slug || listing.release(registry).ok().as_ref() != Some(&params.release)
        {
            return Err(fail("apps.registry_release_changed"));
        }
        if !listing.compatible() {
            return Err(fail("apps.registry_incompatible"));
        }
        let runtime = self
            .package_delivery_context()
            .for_package(PackageKind::App);
        if listing.release.archive_bytes == 0
            || listing.release.archive_bytes > runtime.max_upload_compressed_bytes as u64
        {
            return Err(fail("apps.registry_size_limit"));
        }
        let parents = self
            .crud_store
            .list_package_installations(&workspace, PackageKind::App)
            .await
            .map_err(|_| fail("plugins.inventory_failed"))?;
        let target = match installation(
            &listing,
            &params.release.identity,
            &parents,
            &Default::default(),
        ) {
            AppCatalogInstallation::Available if params.target.is_none() => None,
            AppCatalogInstallation::Manual { target, .. }
            | AppCatalogInstallation::RetainedManual { target, .. }
                if params.target.as_ref() == Some(&target) && params.confirm_component_changes =>
            {
                Some(target)
            }
            AppCatalogInstallation::Installed {
                target,
                update_available: true,
                ..
            }
            | AppCatalogInstallation::Retained { target }
                if params.target.as_ref() == Some(&target) =>
            {
                Some(target)
            }
            AppCatalogInstallation::Installed {
                target,
                version: Some(current),
                ..
            } if params.target.as_ref() == Some(&target) && current == *version => {
                let parent = parents
                    .iter()
                    .find(|p| p.id == target.app_id)
                    .ok_or_else(invalid)?;
                return Ok(json!(AppItem::from_package(
                    self.plugin_item(context, parent)
                        .await
                        .map_err(|_| fail("plugins.inventory_failed"))?
                )));
            }
            _ => return Err(fail("apps.registry_installation_changed")),
        };
        if let Some(target) = &target {
            let parent = parents
                .iter()
                .find(|p| p.id == target.app_id)
                .ok_or_else(invalid)?;
            self.ensure_app_update_idle(id, parent).await?;
        }
        self.check_registry_archive_space(&workspace, listing.release.archive_bytes)
            .await
            .map_err(|error| fail(super::storage::AppStorage::error_code(&error)))?;
        let (archive, deadline) = registry
            .archive(&listing)
            .await
            .map_err(|_| fail("apps.registry_verification_failed"))?;
        let deadline = context
            .app_catalog_install_deadline()
            .map_or(deadline, |request_deadline| deadline.min(request_deadline));
        let upload = self
            .stage_registry_upload(
                context,
                id,
                &workspace,
                archive,
                deadline,
                listing.release.archive_bytes,
                &params.release.sha256,
            )
            .await?;
        let result = async {
            self.plugin_admit(context, id, &workspace, true).await?;
            Box::pin(self.install_registry_upload(
                context,
                id,
                &workspace,
                &upload,
                slug,
                &params.release,
                target,
                params.confirm_component_changes,
                admission.clone(),
            ))
            .await
        }
        .await;
        self.discard_registry_upload(&upload).await;
        result.map(|app| json!(AppItem::from_package(app)))
    }
}
