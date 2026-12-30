use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, bail};
use fs4::FileExt as Fs4FileExt;
use pioneer_keystore::{
    DbKeyStore, DbKeyStoreConfig, SecretEntryMeta, SecretFilter, SecretId, SecretKind, SecretMeta,
    SecretStore, ensure_private_file,
};
use zeroize::{Zeroize, Zeroizing};

use crate::helpers::{decode_hex, encode_hex, unix_timestamp_secs};

pub(crate) struct GatewayLinkVault(pub Arc<GatewaySecrets>, pub SecretId);

impl pioneer_gateway_links::Vault for GatewayLinkVault {
    fn load(&self) -> pioneer_gateway_links::Result<Option<String>> {
        self.0
            .store
            .get_string(&self.1)
            .map_err(|_| pioneer_protocol::gateway_links::Problem::Storage)
    }

    fn save(&self, json: &str) -> pioneer_gateway_links::Result<()> {
        let now = crate::helpers::unix_timestamp_secs()
            .map_err(|_| pioneer_protocol::gateway_links::Problem::Storage)?;
        self.0
            .store
            .put_string(
                &self.1,
                json,
                SecretMeta::new(SecretKind::GatewayLinks, None, now as i64),
            )
            .map_err(|_| pioneer_protocol::gateway_links::Problem::Storage)
    }
}

const WORKSPACE_PROVIDER_API_KEY_PREFIX: &str = "workspace:";
const AUTH_KEY_INITIALIZATION_LOCK_FILE_NAME: &str = ".gateway-auth-key-init.lock";
const RETIRED_SUPERUSER_JWT_TOKEN_SERVICE: &str = "pioneer.gateway.superuser_jwt_token";

#[derive(Clone)]
pub(crate) struct GatewaySecrets {
    store: Arc<dyn SecretStore>,
    auth_key_initialization_lock_path: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct McpSecretDeleteReport {
    pub attempted: usize,
    pub deleted: usize,
    pub missing: usize,
    pub failed: Vec<McpSecretDeleteFailure>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct McpSecretDeleteFailure {
    pub ref_id: String,
    pub error: String,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct AuthKeyMaterial(Vec<u8>);

impl AuthKeyMaterial {
    pub(crate) fn as_bytes(&self) -> &[u8] {
        self.0.as_slice()
    }

    #[cfg(test)]
    pub(crate) fn from_test_bytes(value: impl Into<Vec<u8>>) -> Self {
        Self(value.into())
    }
}

impl std::fmt::Debug for AuthKeyMaterial {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("AuthKeyMaterial([redacted])")
    }
}

impl Drop for AuthKeyMaterial {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProviderSecretWorkspaceMigrationReport {
    pub workspace_id: String,
    pub legacy_keys: usize,
    pub copied: usize,
    pub skipped_existing: usize,
    pub deleted_legacy: usize,
}

impl GatewaySecrets {
    pub(crate) fn push_store(&self) -> Arc<dyn SecretStore> {
        self.store.clone()
    }
    pub(crate) fn mcp_oauth_persistence(&self) -> pioneer_mcp_oauth::OAuthPersistence {
        pioneer_mcp_oauth::OAuthPersistence::new(
            self.store.clone(),
            self.auth_key_initialization_lock_path
                .as_ref()
                .and_then(|p| p.parent())
                .map(|p| p.join("mcp-oauth-locks")),
        )
    }

    pub(crate) fn open(runtime_home: &Path) -> Result<Self> {
        let store = DbKeyStore::open(DbKeyStoreConfig::for_runtime_home(runtime_home))
            .context("failed to open gateway keystore")?;
        Ok(Self {
            store: Arc::new(store),
            auth_key_initialization_lock_path: Some(
                runtime_home.join(AUTH_KEY_INITIALIZATION_LOCK_FILE_NAME),
            ),
        })
    }

    #[cfg(test)]
    pub(crate) fn new(store: Arc<dyn SecretStore>) -> Self {
        Self {
            store,
            auth_key_initialization_lock_path: None,
        }
    }

    pub(crate) fn normalize_provider_name(&self, provider: &str) -> Result<String> {
        let normalized = SecretId::provider_api_key(provider)
            .context("invalid provider name")?
            .user()
            .to_owned();
        Ok(pioneer_provider::provider_definition(&normalized)
            .map_or(normalized.clone(), |definition| definition.name.to_owned()))
    }

    pub(crate) fn get_provider_api_key(&self, provider: &str) -> Result<Option<String>> {
        let id = SecretId::provider_api_key(provider).context("invalid provider name")?;
        self.store
            .get_string(&id)
            .context("failed to read provider api key from keystore")
    }

    pub(crate) fn get_workspace_provider_api_key(
        &self,
        workspace_id: &str,
        provider: &str,
    ) -> Result<Option<String>> {
        let id = SecretId::workspace_provider_api_key(
            workspace_id,
            self.normalize_provider_name(provider)?.as_str(),
        )
        .context("invalid workspace provider api key id")?;
        self.get_workspace_provider_value(workspace_id, provider, SecretKind::ProviderApiKey, &id)
    }

    fn get_workspace_provider_value(
        &self,
        workspace_id: &str,
        provider: &str,
        kind: SecretKind,
        id: &SecretId,
    ) -> Result<Option<String>> {
        let value = self
            .store
            .get_string(&id)
            .context("failed to read workspace provider secret from keystore")?;
        if value.is_some() {
            return Ok(value);
        }
        for legacy_id in self.legacy_workspace_provider_ids(workspace_id, provider, kind)? {
            if let Some(value) = self
                .store
                .get_string(&legacy_id)
                .context("failed to read legacy workspace provider secret from keystore")?
            {
                return Ok(Some(value));
            }
        }
        Ok(None)
    }

    pub(crate) fn get_workspace_provider_proxy(
        &self,
        workspace_id: &str,
        provider: &str,
    ) -> Result<Option<String>> {
        let id = SecretId::workspace_provider_proxy(
            workspace_id,
            self.normalize_provider_name(provider)?.as_str(),
        )
        .context("invalid workspace provider proxy id")?;
        self.get_workspace_provider_value(workspace_id, provider, SecretKind::ProviderProxy, &id)
    }

    pub(crate) fn get_workspace_provider_base_url(
        &self,
        workspace_id: &str,
        provider: &str,
    ) -> Result<Option<String>> {
        let id = SecretId::workspace_provider_base_url(
            workspace_id,
            self.normalize_provider_name(provider)?.as_str(),
        )
        .context("invalid workspace provider base url id")?;
        self.get_workspace_provider_value(workspace_id, provider, SecretKind::ProviderBaseUrl, &id)
    }

    pub(crate) fn get_workspace_cli_runtime_proxy(
        &self,
        workspace_id: &str,
        runtime_id: &str,
    ) -> Result<Option<String>> {
        let id = SecretId::workspace_cli_runtime_proxy(workspace_id, runtime_id)
            .context("invalid workspace CLI runtime proxy id")?;
        self.store
            .get_string(&id)
            .context("failed to read workspace CLI runtime proxy from keystore")
    }

    pub(crate) fn get_model_catalog_proxy(&self) -> Result<Option<String>> {
        self.store
            .get_string(&SecretId::model_catalog_proxy())
            .context("failed to read model catalog proxy from keystore")
    }

    pub(crate) fn set_model_catalog_proxy(&self, proxy_url: &str) -> Result<()> {
        if proxy_url.trim().is_empty() {
            bail!("model catalog proxy URL must not be empty");
        }
        let id = SecretId::model_catalog_proxy();
        let now = current_unix_i64()?;
        let created_at = self
            .store
            .list(SecretFilter::Kind(SecretKind::ModelCatalogProxy))?
            .into_iter()
            .find(|entry| entry.id == id)
            .and_then(|entry| entry.created_at_unix)
            .unwrap_or(now);
        self.store
            .put_string(
                &id,
                proxy_url.trim(),
                SecretMeta {
                    user_secret: None,
                    kind: SecretKind::ModelCatalogProxy,
                    label: Some("model catalog proxy".to_owned()),
                    created_at_unix: created_at,
                    updated_at_unix: now,
                },
            )
            .context("failed to write model catalog proxy to keystore")
    }

    pub(crate) fn delete_model_catalog_proxy(&self) -> Result<bool> {
        self.store
            .delete(&SecretId::model_catalog_proxy())
            .context("failed to delete model catalog proxy from keystore")
    }

    #[allow(dead_code)]
    pub(crate) fn set_provider_api_key(&self, provider: &str, api_key: &str) -> Result<String> {
        if api_key.trim().is_empty() {
            bail!("provider api key must not be empty");
        }

        let id = SecretId::provider_api_key(provider).context("invalid provider name")?;
        let normalized_provider = id.user().to_owned();
        let now = current_unix_i64()?;
        let created_at = self
            .existing_provider_secret_meta(&id)?
            .and_then(|entry| entry.created_at_unix)
            .unwrap_or(now);

        self.store
            .put_string(
                &id,
                api_key,
                SecretMeta {
                    user_secret: None,
                    kind: SecretKind::ProviderApiKey,
                    label: Some(normalized_provider.clone()),
                    created_at_unix: created_at,
                    updated_at_unix: now,
                },
            )
            .context("failed to write provider api key to keystore")?;

        Ok(normalized_provider)
    }

    pub(crate) fn set_workspace_provider_api_key(
        &self,
        workspace_id: &str,
        provider: &str,
        api_key: &str,
    ) -> Result<String> {
        if api_key.trim().is_empty() {
            bail!("provider api key must not be empty");
        }

        let id = SecretId::workspace_provider_api_key(
            workspace_id,
            self.normalize_provider_name(provider)?.as_str(),
        )
        .context("invalid workspace provider api key id")?;
        let normalized_provider = Self::provider_name_from_workspace_provider_id(&id)
            .unwrap_or_else(|| provider.trim().to_ascii_lowercase());
        let now = current_unix_i64()?;
        let created_at = self
            .existing_provider_secret_meta(&id)?
            .and_then(|entry| entry.created_at_unix)
            .unwrap_or(now);

        self.store
            .put_string(
                &id,
                api_key,
                SecretMeta {
                    user_secret: None,
                    kind: SecretKind::ProviderApiKey,
                    label: Some(normalized_provider.clone()),
                    created_at_unix: created_at,
                    updated_at_unix: now,
                },
            )
            .context("failed to write workspace provider api key to keystore")?;

        Ok(normalized_provider)
    }

    pub(crate) fn set_workspace_provider_proxy(
        &self,
        workspace_id: &str,
        provider: &str,
        proxy_url: &str,
    ) -> Result<String> {
        if proxy_url.trim().is_empty() {
            bail!("provider proxy URL must not be empty");
        }

        let id = SecretId::workspace_provider_proxy(
            workspace_id,
            self.normalize_provider_name(provider)?.as_str(),
        )
        .context("invalid workspace provider proxy id")?;
        let normalized_provider = Self::provider_name_from_workspace_provider_id(&id)
            .unwrap_or_else(|| provider.trim().to_ascii_lowercase());
        let now = current_unix_i64()?;
        let created_at = self
            .existing_provider_proxy_meta(&id)?
            .and_then(|entry| entry.created_at_unix)
            .unwrap_or(now);

        self.store
            .put_string(
                &id,
                proxy_url.trim(),
                SecretMeta {
                    user_secret: None,
                    kind: SecretKind::ProviderProxy,
                    label: Some(normalized_provider.clone()),
                    created_at_unix: created_at,
                    updated_at_unix: now,
                },
            )
            .context("failed to write workspace provider proxy to keystore")?;

        Ok(normalized_provider)
    }

    pub(crate) fn set_workspace_provider_base_url(
        &self,
        workspace_id: &str,
        provider: &str,
        base_url: &str,
    ) -> Result<String> {
        if base_url.trim().is_empty() {
            bail!("provider base URL must not be empty");
        }

        let id = SecretId::workspace_provider_base_url(
            workspace_id,
            self.normalize_provider_name(provider)?.as_str(),
        )
        .context("invalid workspace provider base url id")?;
        let normalized_provider = Self::provider_name_from_workspace_provider_id(&id)
            .unwrap_or_else(|| provider.trim().to_ascii_lowercase());
        let now = current_unix_i64()?;
        let created_at = self
            .existing_provider_base_url_meta(&id)?
            .and_then(|entry| entry.created_at_unix)
            .unwrap_or(now);

        self.store
            .put_string(
                &id,
                base_url.trim(),
                SecretMeta {
                    user_secret: None,
                    kind: SecretKind::ProviderBaseUrl,
                    label: Some(normalized_provider.clone()),
                    created_at_unix: created_at,
                    updated_at_unix: now,
                },
            )
            .context("failed to write workspace provider base url to keystore")?;

        Ok(normalized_provider)
    }

    pub(crate) fn set_workspace_cli_runtime_proxy(
        &self,
        workspace_id: &str,
        runtime_id: &str,
        proxy_url: &str,
    ) -> Result<String> {
        if proxy_url.trim().is_empty() {
            bail!("CLI runtime proxy URL must not be empty");
        }

        let id = SecretId::workspace_cli_runtime_proxy(workspace_id, runtime_id)
            .context("invalid workspace CLI runtime proxy id")?;
        let normalized_runtime = Self::runtime_id_from_workspace_cli_runtime_proxy_id(&id)
            .unwrap_or_else(|| runtime_id.trim().to_owned());
        let now = current_unix_i64()?;
        let created_at = self
            .existing_cli_runtime_proxy_meta(&id)?
            .and_then(|entry| entry.created_at_unix)
            .unwrap_or(now);

        self.store
            .put_string(
                &id,
                proxy_url.trim(),
                SecretMeta {
                    user_secret: None,
                    kind: SecretKind::CliRuntimeProxy,
                    label: Some(normalized_runtime.clone()),
                    created_at_unix: created_at,
                    updated_at_unix: now,
                },
            )
            .context("failed to write workspace CLI runtime proxy to keystore")?;

        Ok(normalized_runtime)
    }

    #[allow(dead_code)]
    pub(crate) fn delete_provider_api_key(&self, provider: &str) -> Result<(String, bool)> {
        let id = SecretId::provider_api_key(provider).context("invalid provider name")?;
        let normalized_provider = id.user().to_owned();
        let deleted = self
            .store
            .delete(&id)
            .context("failed to delete provider api key from keystore")?;
        Ok((normalized_provider, deleted))
    }

    pub(crate) fn delete_workspace_provider_api_key(
        &self,
        workspace_id: &str,
        provider: &str,
    ) -> Result<(String, bool)> {
        let id = SecretId::workspace_provider_api_key(
            workspace_id,
            self.normalize_provider_name(provider)?.as_str(),
        )
        .context("invalid workspace provider api key id")?;
        let normalized_provider = Self::provider_name_from_workspace_provider_id(&id)
            .unwrap_or_else(|| provider.trim().to_ascii_lowercase());
        let deleted = self
            .delete_workspace_provider_secret_and_aliases(
                workspace_id,
                provider,
                SecretKind::ProviderApiKey,
                &id,
            )
            .context("failed to delete workspace provider api key from keystore")?;
        Ok((normalized_provider, deleted))
    }

    pub(crate) fn delete_workspace_provider_proxy(
        &self,
        workspace_id: &str,
        provider: &str,
    ) -> Result<(String, bool)> {
        let id = SecretId::workspace_provider_proxy(
            workspace_id,
            self.normalize_provider_name(provider)?.as_str(),
        )
        .context("invalid workspace provider proxy id")?;
        let normalized_provider = Self::provider_name_from_workspace_provider_id(&id)
            .unwrap_or_else(|| provider.trim().to_ascii_lowercase());
        let deleted = self
            .delete_workspace_provider_secret_and_aliases(
                workspace_id,
                provider,
                SecretKind::ProviderProxy,
                &id,
            )
            .context("failed to delete workspace provider proxy from keystore")?;
        Ok((normalized_provider, deleted))
    }

    pub(crate) fn delete_workspace_provider_base_url(
        &self,
        workspace_id: &str,
        provider: &str,
    ) -> Result<(String, bool)> {
        let id = SecretId::workspace_provider_base_url(
            workspace_id,
            self.normalize_provider_name(provider)?.as_str(),
        )
        .context("invalid workspace provider base url id")?;
        let normalized_provider = Self::provider_name_from_workspace_provider_id(&id)
            .unwrap_or_else(|| provider.trim().to_ascii_lowercase());
        let deleted = self
            .delete_workspace_provider_secret_and_aliases(
                workspace_id,
                provider,
                SecretKind::ProviderBaseUrl,
                &id,
            )
            .context("failed to delete workspace provider base url from keystore")?;
        Ok((normalized_provider, deleted))
    }

    pub(crate) fn delete_workspace_cli_runtime_proxy(
        &self,
        workspace_id: &str,
        runtime_id: &str,
    ) -> Result<(String, bool)> {
        let id = SecretId::workspace_cli_runtime_proxy(workspace_id, runtime_id)
            .context("invalid workspace CLI runtime proxy id")?;
        let normalized_runtime = Self::runtime_id_from_workspace_cli_runtime_proxy_id(&id)
            .unwrap_or_else(|| runtime_id.trim().to_owned());
        let deleted = self
            .store
            .delete(&id)
            .context("failed to delete workspace CLI runtime proxy from keystore")?;
        Ok((normalized_runtime, deleted))
    }

    #[allow(dead_code)]
    pub(crate) fn list_configured_provider_names(&self) -> Result<Vec<String>> {
        let entries = self
            .store
            .list(SecretFilter::Kind(SecretKind::ProviderApiKey))
            .context("failed to list provider api keys from keystore")?;

        let mut names = BTreeSet::new();
        for entry in entries {
            names.insert(entry.label.unwrap_or_else(|| entry.id.user().to_owned()));
        }

        Ok(names.into_iter().collect())
    }

    pub(crate) fn list_configured_workspace_provider_names(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<String>> {
        let prefix = Self::workspace_provider_secret_user_prefix(workspace_id)?;
        let entries = self
            .store
            .list(SecretFilter::Kind(SecretKind::ProviderApiKey))
            .context("failed to list provider api keys from keystore")?;

        let mut names = BTreeSet::new();
        for entry in entries {
            if !entry.id.user().starts_with(prefix.as_str()) {
                continue;
            }

            let name = Self::provider_name_from_workspace_provider_id(&entry.id)
                .unwrap_or_else(|| entry.label.unwrap_or_else(|| entry.id.user().to_owned()));
            names.insert(self.normalize_provider_name(&name)?);
        }

        Ok(names.into_iter().collect())
    }

    pub(crate) fn list_workspace_provider_proxies(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<(String, String)>> {
        let prefix = Self::workspace_provider_proxy_user_prefix(workspace_id)?;
        let entries = self
            .store
            .list(SecretFilter::Kind(SecretKind::ProviderProxy))
            .context("failed to list provider proxies from keystore")?;

        let mut proxies = BTreeMap::new();
        for entry in entries {
            if !entry.id.user().starts_with(prefix.as_str()) {
                continue;
            }
            let Some(proxy_url) = self
                .store
                .get_string(&entry.id)
                .context("failed to read provider proxy from keystore")?
            else {
                continue;
            };
            let stored_name = Self::provider_name_from_workspace_provider_id(&entry.id)
                .unwrap_or_else(|| entry.label.unwrap_or_else(|| entry.id.user().to_owned()));
            let provider_name = self.normalize_provider_name(&stored_name)?;
            if stored_name == provider_name || !proxies.contains_key(&provider_name) {
                proxies.insert(provider_name, proxy_url);
            }
        }
        Ok(proxies.into_iter().collect())
    }

    pub(crate) fn list_workspace_provider_base_urls(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<(String, String)>> {
        let prefix = Self::workspace_provider_base_url_user_prefix(workspace_id)?;
        let entries = self
            .store
            .list(SecretFilter::Kind(SecretKind::ProviderBaseUrl))
            .context("failed to list provider base urls from keystore")?;

        let mut base_urls = BTreeMap::new();
        for entry in entries {
            if !entry.id.user().starts_with(prefix.as_str()) {
                continue;
            }
            let Some(base_url) = self
                .store
                .get_string(&entry.id)
                .context("failed to read provider base url from keystore")?
            else {
                continue;
            };
            let stored_name = Self::provider_name_from_workspace_provider_id(&entry.id)
                .unwrap_or_else(|| entry.label.unwrap_or_else(|| entry.id.user().to_owned()));
            let provider_name = self.normalize_provider_name(&stored_name)?;
            if stored_name == provider_name || !base_urls.contains_key(&provider_name) {
                base_urls.insert(provider_name, base_url);
            }
        }
        Ok(base_urls.into_iter().collect())
    }

    // TODO: Remove sometime
    pub(crate) fn migrate_legacy_provider_api_keys_to_workspace(
        &self,
        workspace_id: &str,
    ) -> Result<ProviderSecretWorkspaceMigrationReport> {
        let workspace_id = workspace_id.trim().to_owned();
        SecretId::workspace_provider_api_key(workspace_id.as_str(), "validation")
            .context("invalid provider key migration workspace id")?;

        let entries = self
            .store
            .list(SecretFilter::Kind(SecretKind::ProviderApiKey))
            .context("failed to list provider api keys for workspace migration")?;
        let now = current_unix_i64()?;
        let mut report = ProviderSecretWorkspaceMigrationReport {
            workspace_id: workspace_id.clone(),
            legacy_keys: 0,
            copied: 0,
            skipped_existing: 0,
            deleted_legacy: 0,
        };

        for entry in entries {
            if Self::provider_name_from_workspace_provider_id(&entry.id).is_some() {
                continue;
            }

            let provider_id = SecretId::provider_api_key(entry.id.user())
                .with_context(|| format!("invalid legacy provider key `{}`", entry.id.user()))?;
            let provider_name = self.normalize_provider_name(provider_id.user())?;
            let target_id =
                SecretId::workspace_provider_api_key(workspace_id.as_str(), provider_name.as_str())
                    .context("invalid workspace provider key id")?;

            report.legacy_keys = report.legacy_keys.saturating_add(1);
            if self
                .store
                .exists(&target_id)
                .context("failed to check workspace provider api key during migration")?
            {
                report.skipped_existing = report.skipped_existing.saturating_add(1);
                if self
                    .store
                    .delete(&entry.id)
                    .context("failed to delete migrated legacy provider api key")?
                {
                    report.deleted_legacy = report.deleted_legacy.saturating_add(1);
                }
                continue;
            }

            let Some(api_key) = self
                .store
                .get_string(&entry.id)
                .context("failed to read legacy provider api key during migration")?
            else {
                if self
                    .store
                    .delete(&entry.id)
                    .context("failed to delete empty legacy provider api key")?
                {
                    report.deleted_legacy = report.deleted_legacy.saturating_add(1);
                }
                continue;
            };

            self.store
                .put_string(
                    &target_id,
                    api_key.as_str(),
                    SecretMeta {
                        user_secret: None,
                        kind: SecretKind::ProviderApiKey,
                        label: Some(provider_name),
                        created_at_unix: entry.created_at_unix.unwrap_or(now),
                        updated_at_unix: entry.updated_at_unix.unwrap_or(now),
                    },
                )
                .context("failed to write migrated workspace provider api key")?;
            report.copied = report.copied.saturating_add(1);
            if self
                .store
                .delete(&entry.id)
                .context("failed to delete migrated legacy provider api key")?
            {
                report.deleted_legacy = report.deleted_legacy.saturating_add(1);
            }
        }

        Ok(report)
    }

    fn workspace_provider_secret_user_prefix(workspace_id: &str) -> Result<String> {
        const SENTINEL_PROVIDER: &str = "validation";

        let id = SecretId::workspace_provider_api_key(workspace_id, SENTINEL_PROVIDER)
            .context("invalid provider workspace id")?;
        Ok(id
            .user()
            .strip_suffix(SENTINEL_PROVIDER)
            .unwrap_or(id.user())
            .to_owned())
    }

    fn workspace_provider_proxy_user_prefix(workspace_id: &str) -> Result<String> {
        const SENTINEL_PROVIDER: &str = "validation";

        let id = SecretId::workspace_provider_proxy(workspace_id, SENTINEL_PROVIDER)
            .context("invalid provider proxy workspace id")?;
        Ok(id
            .user()
            .strip_suffix(SENTINEL_PROVIDER)
            .unwrap_or(id.user())
            .to_owned())
    }

    fn workspace_provider_base_url_user_prefix(workspace_id: &str) -> Result<String> {
        const SENTINEL_PROVIDER: &str = "validation";

        let id = SecretId::workspace_provider_base_url(workspace_id, SENTINEL_PROVIDER)
            .context("invalid provider base url workspace id")?;
        Ok(id
            .user()
            .strip_suffix(SENTINEL_PROVIDER)
            .unwrap_or(id.user())
            .to_owned())
    }

    // Credentials saved before canonical provider IDs were enforced remain
    // readable only from their original workspace. New writes use canonical IDs.
    fn legacy_workspace_provider_ids(
        &self,
        workspace_id: &str,
        provider: &str,
        kind: SecretKind,
    ) -> Result<Vec<SecretId>> {
        let canonical = self.normalize_provider_name(provider)?;
        let prefix = match kind {
            SecretKind::ProviderApiKey => {
                Self::workspace_provider_secret_user_prefix(workspace_id)?
            }
            SecretKind::ProviderProxy => Self::workspace_provider_proxy_user_prefix(workspace_id)?,
            SecretKind::ProviderBaseUrl => {
                Self::workspace_provider_base_url_user_prefix(workspace_id)?
            }
            _ => bail!("unsupported provider secret kind"),
        };
        let mut ids = self
            .store
            .list(SecretFilter::Kind(kind))?
            .into_iter()
            .filter(|entry| entry.id.user().starts_with(&prefix))
            .filter(|entry| {
                Self::provider_name_from_workspace_provider_id(&entry.id).is_some_and(|name| {
                    name != canonical
                        && self
                            .normalize_provider_name(&name)
                            .is_ok_and(|resolved| resolved == canonical)
                })
            })
            .map(|entry| entry.id)
            .collect::<Vec<_>>();
        ids.sort();
        Ok(ids)
    }

    fn delete_workspace_provider_secret_and_aliases(
        &self,
        workspace_id: &str,
        provider: &str,
        kind: SecretKind,
        id: &SecretId,
    ) -> Result<bool> {
        let legacy_ids = self.legacy_workspace_provider_ids(workspace_id, provider, kind)?;
        let mut deleted = self.store.delete(id)?;
        for legacy_id in legacy_ids {
            deleted |= self.store.delete(&legacy_id)?;
        }
        Ok(deleted)
    }

    fn provider_name_from_workspace_provider_id(id: &SecretId) -> Option<String> {
        id.user()
            .strip_prefix(WORKSPACE_PROVIDER_API_KEY_PREFIX)
            .and_then(|value| value.split_once(":provider:"))
            .map(|(_, provider)| provider.to_owned())
    }

    fn runtime_id_from_workspace_cli_runtime_proxy_id(id: &SecretId) -> Option<String> {
        id.user()
            .strip_prefix(WORKSPACE_PROVIDER_API_KEY_PREFIX)
            .and_then(|value| value.split_once(":runtime:"))
            .map(|(_, runtime_id)| runtime_id.to_owned())
    }

    pub(crate) fn kividb_admin_key(&self) -> Result<Zeroizing<Vec<u8>>> {
        let key = self.load_or_create_auth_key(
            SecretId::kividb_admin(),
            SecretKind::KiviDbAdmin,
            "KiviDB administrator",
            32,
        )?;
        Ok(Zeroizing::new(key.as_bytes().to_vec()))
    }

    pub(crate) fn load_or_create_access_jwt_signing_key(
        &self,
        size_bytes: usize,
    ) -> Result<AuthKeyMaterial> {
        self.load_or_create_auth_key(
            SecretId::gateway_access_jwt_signing_key(),
            SecretKind::GatewayAccessJwtSigningKey,
            "Gateway access JWT signing key",
            size_bytes,
        )
    }

    pub(crate) fn load_or_create_auth_credential_hmac_key(
        &self,
        size_bytes: usize,
    ) -> Result<AuthKeyMaterial> {
        self.load_or_create_auth_key(
            SecretId::gateway_auth_credential_hmac_key(),
            SecretKind::GatewayAuthCredentialHmacKey,
            "Gateway auth credential HMAC key",
            size_bytes,
        )
    }

    pub(crate) fn purge_retired_superuser_jwt_tokens(&self) -> Result<usize> {
        let entries = self
            .store
            .list(SecretFilter::Service(
                RETIRED_SUPERUSER_JWT_TOKEN_SERVICE.to_owned(),
            ))
            .context("failed to list retired Superuser JWT credentials")?;
        let mut deleted = 0usize;
        for entry in entries {
            if self
                .store
                .delete(&entry.id)
                .context("failed to delete retired Superuser JWT credential")?
            {
                deleted = deleted.saturating_add(1);
            }
        }
        Ok(deleted)
    }

    fn load_or_create_auth_key(
        &self,
        id: SecretId,
        kind: SecretKind,
        label: &str,
        size_bytes: usize,
    ) -> Result<AuthKeyMaterial> {
        if size_bytes < 32 {
            bail!("Gateway auth key material must be at least 32 bytes");
        }
        // The Gateway service and `pioneer device create` can legitimately access
        // the same runtime concurrently. Serialize the read-or-create section
        // across processes so they can never generate and retain different
        // keys for the same stable SecretId on a fresh installation.
        let _initialization_lock = self.acquire_auth_key_initialization_lock()?;
        if let Some(stored_hex) = self
            .store
            .get_string(&id)
            .context("failed to read Gateway auth key material from keystore")?
        {
            let stored_hex = Zeroizing::new(stored_hex);
            let material = decode_hex(stored_hex.trim())
                .context("failed to decode Gateway auth key material from keystore")?;
            ensure_jwt_material_len(material.as_slice())?;
            return Ok(AuthKeyMaterial(material));
        }

        let mut material = AuthKeyMaterial(vec![0u8; size_bytes]);
        rand::fill(material.0.as_mut_slice());
        let now = current_unix_i64()?;
        let encoded = Zeroizing::new(encode_hex(material.as_bytes()));
        self.store
            .put_string(
                &id,
                encoded.as_str(),
                SecretMeta::new(kind, Some(label.to_owned()), now),
            )
            .context("failed to persist Gateway auth key material")?;
        Ok(material)
    }

    fn acquire_auth_key_initialization_lock(&self) -> Result<Option<AuthKeyInitializationLock>> {
        let Some(lock_path) = self.auth_key_initialization_lock_path.as_deref() else {
            return Ok(None);
        };
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(lock_path)
            .with_context(|| {
                format!(
                    "failed to open Gateway auth key initialization lock `{}`",
                    lock_path.display()
                )
            })?;
        ensure_private_file(lock_path).with_context(|| {
            format!(
                "failed to secure Gateway auth key initialization lock `{}`",
                lock_path.display()
            )
        })?;
        Fs4FileExt::lock(&file).with_context(|| {
            format!(
                "failed to acquire Gateway auth key initialization lock `{}`",
                lock_path.display()
            )
        })?;
        Ok(Some(AuthKeyInitializationLock { file }))
    }

    pub(crate) fn user_secrets(
        &self,
        workspace: &str,
        owner: &str,
    ) -> Result<Vec<pioneer_keystore::UserSecretMeta>> {
        let mut entries = vec![];
        for entry in self
            .store
            .list(SecretFilter::Kind(SecretKind::UserSecret))?
        {
            if let Some(meta) = entry.user_secret
                && SecretId::user_secret(workspace, owner, &meta.name)
                    .is_ok_and(|id| id == entry.id)
            {
                entries.push(meta);
            }
        }
        Ok(entries)
    }
    pub(crate) fn create_user_secret(
        &self,
        workspace: &str,
        owner: &str,
        fields: pioneer_keystore::UserSecretMeta,
        value: &str,
    ) -> Result<bool> {
        anyhow::ensure!(
            !fields.description.trim().is_empty() && !value.is_empty(),
            "invalid user secret"
        );
        let id = SecretId::user_secret(workspace, owner, &fields.name)?;
        // Serialize create-if-absent across Gateway processes and in-memory stores.
        static CREATE: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _local = CREATE
            .lock()
            .map_err(|_| anyhow::anyhow!("keystore unavailable"))?;
        let _guard = self.acquire_auth_key_initialization_lock()?;
        if self.store.exists(&id)? {
            return Ok(false);
        }
        let mut meta = SecretMeta::new(
            SecretKind::UserSecret,
            Some(fields.name.clone()),
            current_unix_i64()?,
        );
        meta.user_secret = Some(fields);
        if let Err(e) = self.store.put_string(&id, value, meta) {
            // Some backends set the password before updating its metadata.
            let _ = self.store.delete(&id);
            return Err(e.into());
        }
        Ok(true)
    }
    pub(crate) fn user_secret_for_request(
        &self,
        workspace: &str,
        owner: &str,
        name: &str,
        url: &url::Url,
        method: &str,
        header: &str,
    ) -> Result<Zeroizing<String>> {
        let origin = url.origin().ascii_serialization();
        let id = SecretId::user_secret(workspace, owner, name)?;
        let valid = self.store.user_secret_meta(&id)?.is_some_and(|m| {
            m.name == name
                && url.scheme() == "https"
                && m.origin.as_deref() == Some(origin.as_str())
                && m.method.as_deref().is_none_or(|s| s == method)
                && m.path.as_deref().is_none_or(|s| s == url.path())
                && m.header
                    .as_deref()
                    .is_none_or(|s| s.eq_ignore_ascii_case(header))
        });
        anyhow::ensure!(valid, "secret_unavailable");
        Ok(Zeroizing::new(
            self.store.get_string(&id)?.context("secret_unavailable")?,
        ))
    }
    pub(crate) fn list_secret_entries(&self) -> Result<Vec<SecretEntryMeta>> {
        self.store
            .list(SecretFilter::All)
            .context("failed to list secrets from keystore")
    }

    /// Reuses the auth-key initialization lock to make retries and concurrent
    /// Gateway processes converge on one secret for the stable creation ref.
    /// This happens before the task write transaction; a failed task creation
    /// leaves reusable keystore material rather than rotating the endpoint.
    // The keystore service ID predates Workflow triggers. Keep it stable so
    // installed Task URLs stay valid. Callers domain-separate the key references.
    pub(crate) fn ensure_webhook_secret(&self, secret_ref: &str) -> Result<()> {
        self.load_or_create_auth_key(
            SecretId::task_webhook_secret(secret_ref)?,
            SecretKind::TaskWebhookSecret,
            "Webhook secret",
            32,
        )?;
        Ok(())
    }

    pub(crate) fn get_webhook_secret(&self, secret_ref: &str) -> Result<Option<String>> {
        self.store
            .get_string(&SecretId::task_webhook_secret(secret_ref)?)
            .context("failed to read webhook secret")
    }

    pub(crate) fn get_remote_access_secret(&self, ref_id: &str) -> Result<Option<String>> {
        let id = SecretId::gateway_remote_access_secret(ref_id)
            .context("invalid gateway remote access secret ref id")?;
        self.store
            .get_string(&id)
            .context("failed to read gateway remote access secret from keystore")
    }

    pub(crate) fn has_remote_access_secret(&self, ref_id: &str) -> Result<bool> {
        let id = SecretId::gateway_remote_access_secret(ref_id)
            .context("invalid gateway remote access secret ref id")?;
        self.store
            .exists(&id)
            .context("failed to check gateway remote access secret in keystore")
    }

    pub(crate) fn put_remote_access_secret(
        &self,
        ref_id: &str,
        value: &str,
        label: Option<String>,
    ) -> Result<()> {
        let value = value.trim();
        if value.is_empty() {
            bail!("gateway remote access secret value must not be empty");
        }

        let id = SecretId::gateway_remote_access_secret(ref_id)
            .context("invalid gateway remote access secret ref id")?;
        let now = current_unix_i64()?;
        let created_at = self
            .existing_remote_access_secret_meta(&id)?
            .and_then(|entry| entry.created_at_unix)
            .unwrap_or(now);
        let label = label
            .and_then(|label| {
                let trimmed = label.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_owned())
            })
            .unwrap_or_else(|| id.user().to_owned());

        self.store
            .put_string(
                &id,
                value,
                SecretMeta {
                    user_secret: None,
                    kind: SecretKind::GatewayRemoteAccessSecret,
                    label: Some(label),
                    created_at_unix: created_at,
                    updated_at_unix: now.max(created_at),
                },
            )
            .context("failed to write gateway remote access secret to keystore")
    }

    pub(crate) fn delete_remote_access_secret(&self, ref_id: &str) -> Result<bool> {
        let id = SecretId::gateway_remote_access_secret(ref_id)
            .context("invalid gateway remote access secret ref id")?;
        self.store
            .delete(&id)
            .context("failed to delete gateway remote access secret from keystore")
    }

    fn registry_snapshot_key(&self) -> Result<ring::aead::LessSafeKey> {
        let material = self.load_or_create_auth_credential_hmac_key(32)?;
        let root = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, material.as_bytes());
        let derived = ring::hmac::sign(&root, b"pioneer/registry-mcp-snapshot/v1");
        let key = ring::aead::UnboundKey::new(&ring::aead::AES_256_GCM, derived.as_ref())
            .map_err(|_| anyhow::anyhow!("failed to derive Registry snapshot key"))?;
        Ok(ring::aead::LessSafeKey::new(key))
    }

    pub(crate) fn put_registry_mcp_snapshot(&self, id: &str, json: &mut Vec<u8>) -> Result<()> {
        use ring::rand::SecureRandom as _;
        let mut nonce = [0; ring::aead::NONCE_LEN];
        ring::rand::SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| anyhow::anyhow!("failed to generate Registry snapshot nonce"))?;
        self.registry_snapshot_key()?
            .seal_in_place_append_tag(
                ring::aead::Nonce::assume_unique_for_key(nonce),
                ring::aead::Aad::from(id),
                json,
            )
            .map_err(|_| anyhow::anyhow!("failed to seal Registry snapshot"))?;
        let envelope = format!("{}{}", hex::encode(nonce), hex::encode(json));
        self.put_mcp_secret(id, &envelope, Some("App update recovery".into()))
    }

    pub(crate) fn read_registry_mcp_snapshot(&self, id: &str) -> Result<Zeroizing<Vec<u8>>> {
        let envelope = self
            .get_mcp_secret(id)?
            .context("Registry snapshot missing")?;
        let mut bytes = Zeroizing::new(hex::decode(envelope)?);
        let nonce: [u8; ring::aead::NONCE_LEN] = bytes
            .get(..ring::aead::NONCE_LEN)
            .context("invalid Registry snapshot")?
            .try_into()?;
        let size = self
            .registry_snapshot_key()?
            .open_in_place(
                ring::aead::Nonce::assume_unique_for_key(nonce),
                ring::aead::Aad::from(id),
                &mut bytes[ring::aead::NONCE_LEN..],
            )
            .map_err(|_| anyhow::anyhow!("failed to open Registry snapshot"))?
            .len();
        bytes.drain(..ring::aead::NONCE_LEN);
        bytes.truncate(size);
        Ok(bytes)
    }

    pub(crate) fn get_mcp_secret(&self, ref_id: &str) -> Result<Option<String>> {
        let id = SecretId::mcp_secret(ref_id).context("invalid MCP secret ref id")?;
        self.store
            .get_string(&id)
            .context("failed to read MCP secret from keystore")
    }

    pub(crate) fn put_mcp_secret(
        &self,
        ref_id: &str,
        value: &str,
        label: Option<String>,
    ) -> Result<()> {
        if value.is_empty() {
            bail!("MCP secret value must not be empty");
        }

        let id = SecretId::mcp_secret(ref_id).context("invalid MCP secret ref id")?;
        let now = current_unix_i64()?;
        let created_at = self
            .existing_mcp_secret_meta(&id)?
            .and_then(|entry| entry.created_at_unix)
            .unwrap_or(now);
        let label = label
            .and_then(|label| {
                let trimmed = label.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_owned())
            })
            .unwrap_or_else(|| id.user().to_owned());

        self.store
            .put_string(
                &id,
                value,
                SecretMeta {
                    user_secret: None,
                    kind: SecretKind::McpSecret,
                    label: Some(label),
                    created_at_unix: created_at,
                    updated_at_unix: now,
                },
            )
            .context("failed to write MCP secret to keystore")
    }

    pub(crate) fn delete_mcp_secret(&self, ref_id: &str) -> Result<bool> {
        let id = SecretId::mcp_secret(ref_id).context("invalid MCP secret ref id")?;
        self.store
            .delete(&id)
            .context("failed to delete MCP secret from keystore")
    }

    pub(crate) fn delete_mcp_secrets<'a>(
        &self,
        ref_ids: impl IntoIterator<Item = &'a str>,
    ) -> McpSecretDeleteReport {
        let mut report = McpSecretDeleteReport {
            attempted: 0,
            deleted: 0,
            missing: 0,
            failed: Vec::new(),
        };
        let mut seen = BTreeSet::new();

        for ref_id in ref_ids {
            if !seen.insert(ref_id.to_owned()) {
                continue;
            }
            report.attempted = report.attempted.saturating_add(1);
            match self.delete_mcp_secret(ref_id) {
                Ok(true) => report.deleted = report.deleted.saturating_add(1),
                Ok(false) => report.missing = report.missing.saturating_add(1),
                Err(error) => report.failed.push(McpSecretDeleteFailure {
                    ref_id: ref_id.to_owned(),
                    error: format!("{error:#}"),
                }),
            }
        }

        report
    }

    pub(crate) fn list_mcp_secret_refs(&self) -> Result<Vec<String>> {
        let entries = self
            .store
            .list(SecretFilter::Kind(SecretKind::McpSecret))
            .context("failed to list MCP secrets from keystore")?;

        let mut refs = entries
            .into_iter()
            .map(|entry| entry.id.user().to_owned())
            .collect::<Vec<_>>();
        refs.sort();
        refs.dedup();
        Ok(refs)
    }

    fn existing_provider_secret_meta(&self, id: &SecretId) -> Result<Option<SecretEntryMeta>> {
        let entries = self
            .store
            .list(SecretFilter::Kind(SecretKind::ProviderApiKey))
            .context("failed to read provider api key metadata from keystore")?;
        Ok(entries.into_iter().find(|entry| entry.id == *id))
    }

    fn existing_provider_proxy_meta(&self, id: &SecretId) -> Result<Option<SecretEntryMeta>> {
        let entries = self
            .store
            .list(SecretFilter::Kind(SecretKind::ProviderProxy))
            .context("failed to read provider proxy metadata from keystore")?;
        Ok(entries.into_iter().find(|entry| entry.id == *id))
    }

    fn existing_provider_base_url_meta(&self, id: &SecretId) -> Result<Option<SecretEntryMeta>> {
        let entries = self
            .store
            .list(SecretFilter::Kind(SecretKind::ProviderBaseUrl))
            .context("failed to read provider base url metadata from keystore")?;
        Ok(entries.into_iter().find(|entry| entry.id == *id))
    }

    fn existing_cli_runtime_proxy_meta(&self, id: &SecretId) -> Result<Option<SecretEntryMeta>> {
        let entries = self
            .store
            .list(SecretFilter::Kind(SecretKind::CliRuntimeProxy))
            .context("failed to read CLI runtime proxy metadata from keystore")?;
        Ok(entries.into_iter().find(|entry| entry.id == *id))
    }

    fn existing_mcp_secret_meta(&self, id: &SecretId) -> Result<Option<SecretEntryMeta>> {
        let entries = self
            .store
            .list(SecretFilter::Kind(SecretKind::McpSecret))
            .context("failed to read MCP secret metadata from keystore")?;
        Ok(entries.into_iter().find(|entry| entry.id == *id))
    }

    fn existing_remote_access_secret_meta(&self, id: &SecretId) -> Result<Option<SecretEntryMeta>> {
        let entries = self
            .store
            .list(SecretFilter::Kind(SecretKind::GatewayRemoteAccessSecret))
            .context("failed to read gateway remote access secret metadata from keystore")?;
        Ok(entries.into_iter().find(|entry| entry.id == *id))
    }
}

struct AuthKeyInitializationLock {
    file: File,
}

impl Drop for AuthKeyInitializationLock {
    fn drop(&mut self) {
        let _ = Fs4FileExt::unlock(&self.file);
    }
}

pub(crate) fn ensure_jwt_material_len(jwt_material: &[u8]) -> Result<()> {
    if jwt_material.len() < 32 {
        bail!("jwt material is too short");
    }

    Ok(())
}

fn current_unix_i64() -> Result<i64> {
    i64::try_from(unix_timestamp_secs()?).context("current unix timestamp does not fit into i64")
}

pub(crate) fn is_local_provider(provider_name: &str) -> bool {
    matches!(
        provider_name,
        "local" | "ollama" | "lmstudio" | "llamacpp" | "sglang" | "vllm" | "osaurus" | "litellm"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_keystore::{
        KeystoreError, MemorySecretStore, Result as KeystoreResult, SecretEntryMeta,
    };
    use std::{
        sync::{Arc, Barrier},
        thread,
    };

    #[test]
    fn kividb_admin_key_survives_gateway_restart_and_is_separate_from_auth() {
        let store = Arc::new(MemorySecretStore::new());
        let first = GatewaySecrets::new(store.clone());
        let key = first.kividb_admin_key().unwrap();
        let auth = first.load_or_create_auth_credential_hmac_key(32).unwrap();
        assert_eq!(key.len(), 32);
        assert!(key.as_slice() != auth.as_bytes());
        let reopened = GatewaySecrets::new(store);
        assert!(key.as_slice() == reopened.kividb_admin_key().unwrap().as_slice());
    }

    #[test]
    fn task_webhook_secret_survives_failed_creation_retries_and_keystore_reopen() {
        let home = tempfile::tempdir().unwrap();
        let secrets = GatewaySecrets::open(home.path()).unwrap();
        let secret_ref = "stable-webhook-creation-ref";
        assert!(secrets.get_webhook_secret(secret_ref).unwrap().is_none());
        secrets.ensure_webhook_secret(secret_ref).unwrap();
        let original = secrets.get_webhook_secret(secret_ref).unwrap().unwrap();
        // A task DB failure does not rotate the already provisioned credential.
        secrets.ensure_webhook_secret(secret_ref).unwrap();
        drop(secrets);
        let reopened = GatewaySecrets::open(home.path()).unwrap();
        reopened.ensure_webhook_secret(secret_ref).unwrap();
        assert_eq!(
            reopened.get_webhook_secret(secret_ref).unwrap().as_deref(),
            Some(original.as_str())
        );
        assert_eq!(original.len(), 64);
        reopened
            .ensure_webhook_secret("another-trigger-ref")
            .unwrap();
        assert_ne!(
            reopened
                .get_webhook_secret("another-trigger-ref")
                .unwrap()
                .as_deref(),
            Some(original.as_str())
        );
        assert_eq!(
            reopened
                .store
                .list(SecretFilter::Kind(SecretKind::TaskWebhookSecret))
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn auth_key_domains_are_distinct_redacted_and_restart_stable() {
        let store = Arc::new(MemorySecretStore::new());
        let secrets = GatewaySecrets::new(store.clone());
        let access = secrets
            .load_or_create_access_jwt_signing_key(64)
            .expect("access key");
        let hmac = secrets
            .load_or_create_auth_credential_hmac_key(64)
            .expect("HMAC key");

        assert_ne!(access.as_bytes(), hmac.as_bytes());
        assert_eq!(format!("{access:?}"), "AuthKeyMaterial([redacted])");

        let restarted = GatewaySecrets::new(store);
        assert_eq!(
            restarted.load_or_create_access_jwt_signing_key(64).unwrap(),
            access
        );
        assert_eq!(
            restarted
                .load_or_create_auth_credential_hmac_key(64)
                .unwrap(),
            hmac
        );
        assert_eq!(
            restarted.load_or_create_access_jwt_signing_key(64).unwrap(),
            access
        );
        assert_eq!(
            restarted
                .load_or_create_auth_credential_hmac_key(64)
                .unwrap(),
            hmac
        );
    }

    #[test]
    fn concurrent_runtime_openers_share_the_same_auth_keys() {
        const WORKERS: usize = 12;

        let runtime_home = tempfile::tempdir().expect("runtime home");
        GatewaySecrets::open(runtime_home.path()).expect("initialize shared keystore");

        let barrier = Arc::new(Barrier::new(WORKERS));
        let handles = (0..WORKERS)
            .map(|_| {
                let runtime_home = runtime_home.path().to_path_buf();
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    let secrets =
                        GatewaySecrets::open(&runtime_home).expect("open shared Gateway secrets");
                    barrier.wait();
                    let access = secrets
                        .load_or_create_access_jwt_signing_key(64)
                        .expect("load or create access key");
                    let hmac = secrets
                        .load_or_create_auth_credential_hmac_key(64)
                        .expect("load or create HMAC key");
                    (access.as_bytes().to_vec(), hmac.as_bytes().to_vec())
                })
            })
            .collect::<Vec<_>>();

        let results = handles
            .into_iter()
            .map(|handle| handle.join().expect("auth key worker"))
            .collect::<Vec<_>>();
        let (expected_access, expected_hmac) = results.first().expect("worker result");

        assert_ne!(expected_access, expected_hmac);
        assert!(results.iter().all(|(access, _)| access == expected_access));
        assert!(results.iter().all(|(_, hmac)| hmac == expected_hmac));
        assert!(
            runtime_home
                .path()
                .join(AUTH_KEY_INITIALIZATION_LOCK_FILE_NAME)
                .is_file()
        );
    }

    #[test]
    fn provider_methods_write_list_read_and_delete_key() {
        let secrets = GatewaySecrets::new(Arc::new(MemorySecretStore::new()));

        let normalized = secrets
            .set_provider_api_key("  OpenRouter  ", "sk-test")
            .expect("set provider key");
        assert_eq!(normalized, "openrouter");

        assert_eq!(
            secrets
                .get_provider_api_key("openrouter")
                .expect("read key"),
            Some("sk-test".to_owned())
        );
        assert_eq!(
            secrets
                .list_configured_provider_names()
                .expect("list providers"),
            vec!["openrouter".to_owned()]
        );

        let (normalized, deleted) = secrets
            .delete_provider_api_key("OpenRouter")
            .expect("delete provider key");
        assert_eq!(normalized, "openrouter");
        assert!(deleted);
        assert_eq!(
            secrets
                .get_provider_api_key("openrouter")
                .expect("read deleted key"),
            None
        );
    }

    #[test]
    fn provider_proxy_methods_write_list_read_resolve_and_delete() {
        let secrets = GatewaySecrets::new(Arc::new(MemorySecretStore::new()));

        let normalized = secrets
            .set_workspace_provider_proxy(
                "ws_default",
                "  OpenRouter  ",
                "socks5://user:pass@127.0.0.1:1080",
            )
            .expect("set provider proxy");
        assert_eq!(normalized, "openrouter");

        assert_eq!(
            secrets
                .get_workspace_provider_proxy("ws_default", "openrouter")
                .expect("read proxy"),
            Some("socks5://user:pass@127.0.0.1:1080".to_owned())
        );
        assert_eq!(
            secrets
                .list_workspace_provider_proxies("ws_default")
                .expect("list provider proxies"),
            vec![(
                "openrouter".to_owned(),
                "socks5://user:pass@127.0.0.1:1080".to_owned()
            )]
        );

        let (normalized, deleted) = secrets
            .delete_workspace_provider_proxy("ws_default", "OpenRouter")
            .expect("delete provider proxy");
        assert_eq!(normalized, "openrouter");
        assert!(deleted);
        assert_eq!(
            secrets
                .get_workspace_provider_proxy("ws_default", "openrouter")
                .expect("read deleted proxy"),
            None
        );
    }

    #[test]
    fn provider_base_url_methods_write_list_read_resolve_and_delete() {
        let secrets = GatewaySecrets::new(Arc::new(MemorySecretStore::new()));

        let normalized = secrets
            .set_workspace_provider_base_url(
                "ws_default",
                "  OpenAI  ",
                "https://api.example.com/v1",
            )
            .expect("set provider base url");
        assert_eq!(normalized, "openai");

        assert_eq!(
            secrets
                .get_workspace_provider_base_url("ws_default", "openai")
                .expect("read base url"),
            Some("https://api.example.com/v1".to_owned())
        );
        assert_eq!(
            secrets
                .list_workspace_provider_base_urls("ws_default")
                .expect("list provider base urls"),
            vec![("openai".to_owned(), "https://api.example.com/v1".to_owned())]
        );

        let (normalized, deleted) = secrets
            .delete_workspace_provider_base_url("ws_default", "OpenAI")
            .expect("delete provider base url");
        assert_eq!(normalized, "openai");
        assert!(deleted);
        assert_eq!(
            secrets
                .get_workspace_provider_base_url("ws_default", "openai")
                .expect("read deleted base url"),
            None
        );
    }

    #[test]
    fn provider_base_url_override_survives_reopen_and_reset_is_workspace_local() {
        let home = tempfile::tempdir().unwrap();
        {
            let secrets = GatewaySecrets::open(home.path()).unwrap();
            secrets
                .set_workspace_provider_base_url("a", "openai", "http://127.0.0.1:11001/v1")
                .unwrap();
            secrets
                .set_workspace_provider_base_url("b", "openai", "http://127.0.0.1:11002/v1")
                .unwrap();
        }
        {
            let reopened = GatewaySecrets::open(home.path()).unwrap();
            assert_eq!(
                reopened
                    .get_workspace_provider_base_url("a", "openai")
                    .unwrap()
                    .as_deref(),
                Some("http://127.0.0.1:11001/v1")
            );
            assert_eq!(
                reopened
                    .get_workspace_provider_base_url("b", "openai")
                    .unwrap()
                    .as_deref(),
                Some("http://127.0.0.1:11002/v1")
            );
            reopened
                .delete_workspace_provider_base_url("a", "openai")
                .unwrap();
            assert!(
                reopened
                    .get_workspace_provider_base_url("a", "openai")
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                reopened
                    .get_workspace_provider_base_url("b", "openai")
                    .unwrap()
                    .as_deref(),
                Some("http://127.0.0.1:11002/v1")
            );
        }
        let reopened = GatewaySecrets::open(home.path()).unwrap();
        assert!(
            reopened
                .get_workspace_provider_base_url("a", "openai")
                .unwrap()
                .is_none()
        );
        assert_eq!(
            reopened
                .get_workspace_provider_base_url("b", "openai")
                .unwrap()
                .as_deref(),
            Some("http://127.0.0.1:11002/v1")
        );
    }

    #[test]
    fn legacy_alias_secrets_resolve_and_clear_only_within_their_workspace() {
        let store = Arc::new(MemorySecretStore::new());
        let secrets = GatewaySecrets::new(store.clone());
        for (id, kind, value) in [
            (
                SecretId::workspace_provider_api_key("a", "grok").unwrap(),
                SecretKind::ProviderApiKey,
                "legacy-key",
            ),
            (
                SecretId::workspace_provider_proxy("a", "grok").unwrap(),
                SecretKind::ProviderProxy,
                "http://127.0.0.1:11111",
            ),
        ] {
            store
                .put_string(
                    &id,
                    value,
                    SecretMeta {
                        user_secret: None,
                        kind,
                        label: Some("grok".into()),
                        created_at_unix: 1,
                        updated_at_unix: 1,
                    },
                )
                .unwrap();
        }
        let legacy_a = SecretId::workspace_provider_base_url("a", "grok").unwrap();
        let legacy_b = SecretId::workspace_provider_base_url("b", "grok").unwrap();
        for (id, value) in [
            (&legacy_a, "http://127.0.0.1:11001/v1"),
            (&legacy_b, "http://127.0.0.1:11002/v1"),
        ] {
            store
                .put_string(
                    id,
                    value,
                    SecretMeta {
                        user_secret: None,
                        kind: SecretKind::ProviderBaseUrl,
                        label: Some("grok".into()),
                        created_at_unix: 1,
                        updated_at_unix: 1,
                    },
                )
                .unwrap();
        }
        assert_eq!(
            secrets.list_workspace_provider_base_urls("a").unwrap(),
            vec![("xai".into(), "http://127.0.0.1:11001/v1".into())]
        );
        assert_eq!(
            secrets
                .list_configured_workspace_provider_names("a")
                .unwrap(),
            vec!["xai"]
        );
        assert_eq!(
            secrets
                .get_workspace_provider_api_key("a", "xai")
                .unwrap()
                .as_deref(),
            Some("legacy-key")
        );
        assert_eq!(
            secrets.list_workspace_provider_proxies("a").unwrap(),
            vec![("xai".into(), "http://127.0.0.1:11111".into())]
        );
        assert_eq!(
            secrets
                .get_workspace_provider_proxy("a", "xai")
                .unwrap()
                .as_deref(),
            Some("http://127.0.0.1:11111")
        );
        assert_eq!(
            secrets
                .get_workspace_provider_base_url("a", "xai")
                .unwrap()
                .as_deref(),
            Some("http://127.0.0.1:11001/v1")
        );
        assert_eq!(
            secrets
                .delete_workspace_provider_base_url("a", "xai")
                .unwrap(),
            ("xai".into(), true)
        );
        assert_eq!(
            secrets.get_workspace_provider_base_url("a", "xai").unwrap(),
            None
        );
        secrets
            .delete_workspace_provider_api_key("a", "xai")
            .unwrap();
        secrets.delete_workspace_provider_proxy("a", "xai").unwrap();
        assert_eq!(
            secrets.get_workspace_provider_api_key("a", "xai").unwrap(),
            None
        );
        assert_eq!(
            secrets.get_workspace_provider_proxy("a", "xai").unwrap(),
            None
        );
        assert_eq!(
            secrets
                .get_workspace_provider_base_url("b", "xai")
                .unwrap()
                .as_deref(),
            Some("http://127.0.0.1:11002/v1")
        );
    }

    #[test]
    fn model_catalog_proxy_is_gateway_global_and_keystore_backed() {
        let secrets = GatewaySecrets::new(Arc::new(MemorySecretStore::new()));
        secrets
            .set_model_catalog_proxy("socks5://user:pass@127.0.0.1:1080")
            .expect("set catalog proxy");
        assert_eq!(
            secrets
                .get_model_catalog_proxy()
                .expect("read catalog proxy"),
            Some("socks5://user:pass@127.0.0.1:1080".to_owned())
        );
        assert!(
            secrets
                .delete_model_catalog_proxy()
                .expect("delete catalog proxy")
        );
        assert_eq!(secrets.get_model_catalog_proxy().unwrap(), None);
    }

    #[test]
    fn cli_runtime_proxy_methods_write_read_resolve_and_delete() {
        let secrets = GatewaySecrets::new(Arc::new(MemorySecretStore::new()));

        let normalized = secrets
            .set_workspace_cli_runtime_proxy("ws_default", "codex_work", "http://127.0.0.1:8080")
            .expect("set CLI runtime proxy");
        assert_eq!(normalized, "codex_work");

        assert_eq!(
            secrets
                .get_workspace_cli_runtime_proxy("ws_default", "codex_work")
                .expect("read runtime proxy"),
            Some("http://127.0.0.1:8080".to_owned())
        );
        let (normalized, deleted) = secrets
            .delete_workspace_cli_runtime_proxy("ws_default", "codex_work")
            .expect("delete runtime proxy");
        assert_eq!(normalized, "codex_work");
        assert!(deleted);
        assert_eq!(
            secrets
                .get_workspace_cli_runtime_proxy("ws_default", "codex_work")
                .expect("read deleted runtime proxy"),
            None
        );
    }

    #[test]
    fn provider_overwrite_preserves_created_at() {
        let store = Arc::new(MemorySecretStore::new());
        let secrets = GatewaySecrets::new(store.clone());

        secrets
            .set_provider_api_key("openrouter", "first")
            .expect("set first");
        let first = store
            .list(SecretFilter::Kind(SecretKind::ProviderApiKey))
            .expect("list first")
            .pop()
            .expect("first meta");

        secrets
            .set_provider_api_key("openrouter", "second")
            .expect("set second");
        let second = store
            .list(SecretFilter::Kind(SecretKind::ProviderApiKey))
            .expect("list second")
            .pop()
            .expect("second meta");

        assert_eq!(first.created_at_unix, second.created_at_unix);
        assert_eq!(
            store
                .get_string(&SecretId::provider_api_key("openrouter").expect("id"))
                .expect("read second"),
            Some("second".to_owned())
        );
    }

    #[test]
    fn legacy_provider_keys_are_moved_to_workspace_scope() {
        let secrets = GatewaySecrets::new(Arc::new(MemorySecretStore::new()));

        secrets
            .set_provider_api_key("OpenRouter", "sk-legacy")
            .expect("set legacy provider key");

        let report = secrets
            .migrate_legacy_provider_api_keys_to_workspace("ws_default")
            .expect("migrate provider keys");
        assert_eq!(
            report,
            ProviderSecretWorkspaceMigrationReport {
                workspace_id: "ws_default".to_owned(),
                legacy_keys: 1,
                copied: 1,
                skipped_existing: 0,
                deleted_legacy: 1,
            }
        );
        assert_eq!(
            secrets
                .get_workspace_provider_api_key("ws_default", "openrouter")
                .expect("read migrated key"),
            Some("sk-legacy".to_owned())
        );
        assert_eq!(
            secrets
                .get_provider_api_key("openrouter")
                .expect("legacy key removed"),
            None
        );
        assert_eq!(
            secrets
                .list_configured_workspace_provider_names("ws_default")
                .expect("list migrated workspace providers"),
            vec!["openrouter".to_owned()]
        );
        assert!(
            secrets
                .list_configured_workspace_provider_names("ws_other")
                .expect("list other workspace providers")
                .is_empty()
        );

        let second_report = secrets
            .migrate_legacy_provider_api_keys_to_workspace("ws_default")
            .expect("rerun migration");
        assert_eq!(second_report.legacy_keys, 0);
        assert_eq!(second_report.copied, 0);
        assert_eq!(second_report.skipped_existing, 0);
        assert_eq!(second_report.deleted_legacy, 0);
    }

    #[test]
    fn legacy_provider_migration_does_not_overwrite_scoped_key() {
        let secrets = GatewaySecrets::new(Arc::new(MemorySecretStore::new()));

        secrets
            .set_provider_api_key("openrouter", "sk-legacy")
            .expect("set legacy provider key");
        secrets
            .set_workspace_provider_api_key("ws_default", "openrouter", "sk-scoped")
            .expect("set scoped provider key");

        let report = secrets
            .migrate_legacy_provider_api_keys_to_workspace("ws_default")
            .expect("migrate provider keys");

        assert_eq!(report.legacy_keys, 1);
        assert_eq!(report.copied, 0);
        assert_eq!(report.skipped_existing, 1);
        assert_eq!(report.deleted_legacy, 1);
        assert_eq!(
            secrets
                .get_workspace_provider_api_key("ws_default", "openrouter")
                .expect("read scoped key"),
            Some("sk-scoped".to_owned())
        );
        assert_eq!(
            secrets
                .get_provider_api_key("openrouter")
                .expect("legacy key removed"),
            None
        );
    }

    #[test]
    fn mcp_methods_write_list_read_and_delete_secret() {
        let store = Arc::new(MemorySecretStore::new());
        let secrets = GatewaySecrets::new(store.clone());
        let ref_id = "gateway_settings:mcp:workspace:ws:resend:env:RESEND_API_KEY";

        secrets
            .put_mcp_secret(
                ref_id,
                "re_secret",
                Some("resend:env:RESEND_API_KEY".to_owned()),
            )
            .expect("put MCP secret");

        assert_eq!(
            store
                .get_string(&SecretId::mcp_secret(ref_id).expect("mcp id"))
                .expect("raw read"),
            Some("re_secret".to_owned())
        );
        assert_eq!(
            secrets.get_mcp_secret(ref_id).expect("read MCP secret"),
            Some("re_secret".to_owned())
        );
        assert_eq!(
            secrets.list_mcp_secret_refs().expect("list MCP refs"),
            vec![ref_id.to_owned()]
        );

        assert!(secrets.delete_mcp_secret(ref_id).expect("delete existing"));
        assert_eq!(
            secrets
                .get_mcp_secret(ref_id)
                .expect("read deleted MCP secret"),
            None
        );
        assert!(!secrets.delete_mcp_secret(ref_id).expect("delete missing"));
    }

    #[test]
    fn mcp_overwrite_preserves_created_at_and_updates_metadata() {
        let store = Arc::new(MemorySecretStore::new());
        let secrets = GatewaySecrets::new(store.clone());
        let ref_id = "gateway_settings:mcp:workspace:ws:resend:header:authorization";
        let id = SecretId::mcp_secret(ref_id).expect("mcp id");

        store
            .put_string(
                &id,
                "old",
                SecretMeta {
                    user_secret: None,
                    kind: SecretKind::McpSecret,
                    label: Some("old label".to_owned()),
                    created_at_unix: 123,
                    updated_at_unix: 456,
                },
            )
            .expect("seed MCP secret");

        secrets
            .put_mcp_secret(
                ref_id,
                "new",
                Some("resend:header:authorization".to_owned()),
            )
            .expect("overwrite MCP secret");

        let entry = store
            .list(SecretFilter::Kind(SecretKind::McpSecret))
            .expect("list metadata")
            .pop()
            .expect("metadata entry");
        assert_eq!(entry.created_at_unix, Some(123));
        assert!(
            entry.updated_at_unix.unwrap_or_default() >= 456,
            "updated_at should be refreshed"
        );
        assert_eq!(
            store.get_string(&id).expect("read overwritten secret"),
            Some("new".to_owned())
        );
    }

    #[test]
    fn mcp_bulk_delete_reports_deleted_missing_and_failed_refs() {
        let store = Arc::new(MemorySecretStore::new());
        let secrets = GatewaySecrets::new(store);

        secrets
            .put_mcp_secret("ref_existing", "secret", None)
            .expect("put existing");
        let report = secrets.delete_mcp_secrets(["ref_existing", "ref_existing", "ref_missing"]);

        assert_eq!(report.attempted, 2);
        assert_eq!(report.deleted, 1);
        assert_eq!(report.missing, 1);
        assert!(report.failed.is_empty());

        let failing = GatewaySecrets::new(Arc::new(FailingSecretStore));
        let report = failing.delete_mcp_secrets(["ref_failed"]);
        assert_eq!(report.attempted, 1);
        assert_eq!(report.deleted, 0);
        assert_eq!(report.missing, 0);
        assert_eq!(report.failed.len(), 1);
        assert_eq!(report.failed[0].ref_id, "ref_failed");
    }

    #[test]
    fn mcp_list_returns_refs_without_values() {
        let store = Arc::new(MemorySecretStore::new());
        let secrets = GatewaySecrets::new(store);

        secrets
            .put_mcp_secret("ref_alpha", "secret-alpha", Some("alpha".to_owned()))
            .expect("put alpha");
        secrets
            .put_mcp_secret("ref_beta", "secret-beta", Some("beta".to_owned()))
            .expect("put beta");
        secrets
            .set_provider_api_key("openrouter", "sk-provider")
            .expect("put provider");

        let refs = secrets.list_mcp_secret_refs().expect("list MCP refs");
        assert_eq!(refs, vec!["ref_alpha".to_owned(), "ref_beta".to_owned()]);
        assert!(!format!("{refs:?}").contains("secret-alpha"));
        assert!(!format!("{refs:?}").contains("secret-beta"));
        assert!(!format!("{refs:?}").contains("sk-provider"));
    }

    struct FailingSecretStore;

    impl SecretStore for FailingSecretStore {
        fn get_string(&self, _id: &SecretId) -> KeystoreResult<Option<String>> {
            Err(KeystoreError::ReadFailed("should not read".to_owned()))
        }

        fn put_string(
            &self,
            _id: &SecretId,
            _value: &str,
            _meta: SecretMeta,
        ) -> KeystoreResult<()> {
            Err(KeystoreError::WriteFailed("should not write".to_owned()))
        }

        fn delete(&self, _id: &SecretId) -> KeystoreResult<bool> {
            Err(KeystoreError::DeleteFailed("should not delete".to_owned()))
        }

        fn exists(&self, _id: &SecretId) -> KeystoreResult<bool> {
            Err(KeystoreError::ReadFailed(
                "should not check exists".to_owned(),
            ))
        }

        fn list(&self, _filter: SecretFilter) -> KeystoreResult<Vec<SecretEntryMeta>> {
            Err(KeystoreError::ListFailed("should not list".to_owned()))
        }
    }
}
