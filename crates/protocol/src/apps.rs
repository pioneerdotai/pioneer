//! Installed Apps are a product domain distinct from provider-facing RuntimeAppInfo.
/// The open request has not acquired the package lock and can be retried.
pub const APPS_OPEN_ADMISSION_BUSY: &str = "apps.open_admission_busy";
/// Stable Apps admission failure for an unsupported Gateway host.
pub const APPS_UNSUPPORTED_HOST_PLATFORM: &str = "apps.unsupported_host_platform";
/// End-to-end request budget shared by the catalog client and Gateway admission.
pub const APPS_CATALOG_INSTALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(180);

use crate::{
    PluginComponentItem, PluginComponentKey, PluginDiagnostic, PluginItem, PluginMetadata,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Workspace-scoped discovery contract. The caller supplies no host or identity.
#[derive(Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsCapabilities {
    #[serde(default)]
    pub updates: bool,
    #[serde(default)]
    pub deferred_updates: bool,
    #[serde(default)]
    pub selected_apps: Vec<SelectedApp>,
    #[serde(default)]
    pub activation_recovery: bool,
    #[serde(default)]
    pub release_history: bool,
    pub gateway_version: String,
    pub skill_version: String,
    pub reference: String,
    pub topics: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub guide: Option<AppsReferencePage>,
    pub operations: Vec<String>,
    pub managed_runtime: AppsManagedRuntime,
    /// Gateway Linux development resources, scoped to the authorized operation set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environments: Option<serde_json::Value>,
    pub resources: AppsManagedResources,
    pub host_api: AppsHostApi,
    #[serde(default)]
    pub test_installations: bool,
    pub development: AppsDevelopment,
    pub projects: AppProjectCapabilities,
    #[serde(default)]
    pub local_package_prepare: bool,
    #[serde(default)]
    pub package_ttl_seconds: u64,
    pub package_limits: AppsPackageLimits,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsReferencePage {
    pub topic: String,
    pub markdown: String,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsManagedRuntime {
    pub supported: bool,
    pub installed: Option<bool>,
    pub target: Option<String>,
    pub recovery: String,
    pub environments: Vec<String>,
    pub diagnostic: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsHostApi {
    pub endpoint_configured: bool,
    pub capabilities: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsDevelopment {
    pub local_dev_app: bool,
    pub requires_gateway_loopback: bool,
    #[serde(default)]
    pub managed_dev_server: bool,
    #[serde(default)]
    pub desktop_open_request: bool,
    #[serde(default)]
    pub local_project_copy: bool,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsPackageLimits {
    pub archive_bytes: usize,
    pub expanded_bytes: usize,
    pub entry_bytes: usize,
    pub entries: usize,
    pub depth: usize,
    pub components: usize,
    pub upload_chunk_bytes: usize,
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsManagedResources {
    pub postgres: AppsPostgres,
    pub kividb: AppsKiviDb,
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsPostgres {
    pub configured: bool,
    pub state: AppServiceState,
    pub extensions: Vec<String>,
    pub supported_extensions: Vec<String>,
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsKiviDb {
    pub configured: bool,
    pub state: AppServiceState,
    pub lua_opt_in: bool,
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AppServiceState {
    #[default]
    NotConfigured,
    Ready,
    OnDemand,
    Unavailable,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppsSourceParams {
    pub workspace_id: String,
    pub upload_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<AppPreviewTarget>,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppPreviewTarget {
    pub app_id: String,
    pub expected_revision: i64,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppsInstallParams {
    pub workspace_id: String,
    pub upload_id: String,
    pub expected_fingerprint: String,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppsListParams {
    pub workspace_id: String,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppsDetailsParams {
    pub workspace_id: String,
    pub app_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include_resource_usage: Option<bool>,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppsSetEnabledParams {
    pub workspace_id: String,
    pub app_id: String,
    pub expected_revision: i64,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_implicit_invocation: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_unload: Option<bool>,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppsUpdateParams {
    pub workspace_id: String,
    pub app_id: String,
    pub expected_revision: i64,
    pub upload_id: String,
    pub expected_fingerprint: String,
    pub confirm_changes: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppsRemoveParams {
    pub workspace_id: String,
    pub app_id: String,
    pub expected_revision: i64,
    pub purge_data: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppsRetryParams {
    pub workspace_id: String,
    pub app_id: String,
    pub expected_revision: i64,
    pub components: Option<Vec<PluginComponentKey>>,
    #[serde(default)]
    pub restore_removed: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppsContinueParams {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cancel_update: bool,
    pub workspace_id: String,
    pub app_id: String,
    pub expected_revision: i64,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsPreviewResponse {
    pub name: String,
    pub version: Option<String>,
    /// Authored package description, bounded by the Gateway; absent for old peers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 2048))]
    pub description: Option<String>,
    pub fingerprint: String,
    pub components: Vec<PluginComponentItem>,
    pub diagnostics: Vec<PluginDiagnostic>,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsUpdatePreviewResponse {
    pub package: AppsPreviewResponse,
    /// Package bytes changed outside a changed member (for example shared assets).
    #[serde(default)]
    pub supporting_files_changed: bool,
    pub added: Vec<PluginComponentKey>,
    pub updated: Vec<PluginComponentKey>,
    pub identity_resets: Vec<PluginComponentKey>,
    pub removed: Vec<PluginComponentKey>,
    /// Conservative disclosure of changed MCP configurations that may need sign-in.
    pub authorization_changes: Vec<PluginComponentKey>,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppItem {
    pub id: String,
    pub slug: String,
    pub name: String,
    pub version: Option<String>,
    /// Authored package description, bounded by the Gateway; absent for old peers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 2048))]
    pub description: Option<String>,
    #[serde(default)]
    pub metadata: PluginMetadata,
    pub enabled: bool,
    #[serde(default)]
    pub allow_implicit_invocation: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_unload: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_usage: Option<crate::AppResourceUsage>,
    pub state: String,
    pub revision: i64,
    pub status: String,
    /// Live VM state for managed Apps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_status: Option<String>,
    pub components: Vec<PluginComponentItem>,
    pub diagnostics: Vec<PluginDiagnostic>,
}

impl AppItem {
    pub fn from_package(summary: PluginItem) -> Self {
        Self {
            slug: summary.name.clone(),
            name: summary
                .metadata
                .display_name
                .clone()
                .unwrap_or_else(|| summary.name.clone()),
            id: summary.id,
            version: summary.version,
            description: summary.description,
            metadata: summary.metadata,
            enabled: summary.enabled,
            allow_implicit_invocation: summary.allow_implicit_invocation,
            auto_unload: summary.auto_unload,
            resource_usage: summary.resource_usage,
            state: summary.state,
            revision: summary.revision,
            status: summary.status,
            runtime_status: summary.runtime_status,
            components: summary.components,
            diagnostics: summary.diagnostics,
        }
    }
    pub fn into_package(self) -> PluginItem {
        PluginItem {
            id: self.id,
            name: self.slug,
            version: self.version,
            description: self.description,
            metadata: self.metadata,
            enabled: self.enabled,
            allow_implicit_invocation: self.allow_implicit_invocation,
            auto_unload: self.auto_unload,
            resource_usage: self.resource_usage,
            state: self.state,
            revision: self.revision,
            status: self.status,
            runtime_status: self.runtime_status,
            components: self.components,
            diagnostics: self.diagnostics,
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsListResponse {
    pub apps: Vec<AppItem>,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsMutationResponse {
    pub app: Option<AppItem>,
    pub removed: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsChangedNotification {
    #[serde(default)]
    pub runtime_only: bool,
    #[serde(default)]
    pub execution_id: Option<String>,
    pub workspace_id: String,
    pub app_id: String,
    pub revision: i64,
}

impl AppsPreviewResponse {
    pub fn into_package(self) -> crate::PluginsPreviewResponse {
        crate::PluginsPreviewResponse {
            name: self.name,
            version: self.version,
            description: self.description,
            fingerprint: self.fingerprint,
            components: self.components,
            diagnostics: self.diagnostics,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppThemedIcon {
    pub light: crate::ImageReference,
    pub dark: crate::ImageReference,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AppLocalization {
    pub name: Option<String>,
    pub short_description: Option<String>,
    pub long_description: Option<String>,
}
/// Verified presentation snapshot only; native authority remains in components.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppMetadata {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub registry_managed: bool,
    #[serde(default)]
    pub has_ui: bool,
    #[serde(default)]
    pub icon: Option<AppThemedIcon>,
    pub composer_icon: Option<AppThemedIcon>,
    pub developer_logo: Option<AppThemedIcon>,
    pub developer_url: Option<String>,
    pub categories: Vec<String>,
    pub default_locale: Option<String>,
    pub localizations: std::collections::BTreeMap<String, AppLocalization>,
}
impl AppMetadata {
    pub fn localized(
        &self,
        locale: &str,
        field: fn(&AppLocalization) -> Option<&str>,
    ) -> Option<String> {
        let exact = canonical_app_locale(locale).ok();
        let base = exact.as_deref().and_then(|s| s.split('-').next());
        let default = self
            .default_locale
            .as_deref()
            .and_then(|s| canonical_app_locale(s).ok());
        exact
            .as_deref()
            .into_iter()
            .chain(base)
            .chain(default.as_deref())
            .find_map(|key| self.localizations.get(key).and_then(field))
            .map(str::to_owned)
    }
}

#[cfg(test)]
mod tests {
    // NOT_RUN / NOT_COMPILED. Parent-only public wire authority.
    #[test]
    fn app_identity_rejects_children_and_wrong_canonical_key() {
        let id = "A".repeat(21);
        let cap = crate::package_capability(crate::PackageKind::App, &id, 3);
        let value = serde_json::to_value(&cap).unwrap();
        assert_eq!(value["id"], format!("app:{id}"));
        assert_eq!(
            serde_json::from_value::<crate::TurnCapability>(value.clone()).unwrap(),
            cap
        );
        let mut injected = value.clone();
        injected["kind"]["children"] = serde_json::json!([]);
        assert!(serde_json::from_value::<crate::TurnCapability>(injected).is_err());
        let mut wrong = value;
        wrong["id"] = format!("plugin:{id}").into();
        assert!(serde_json::from_value::<crate::TurnCapability>(wrong).is_err());
    }
    #[test]
    fn app_receipts_cannot_be_reinterpreted_as_legacy_plugin_owner() {
        let app = crate::PackageIdentity {
            kind: crate::PackageKind::App,
            id: "A".repeat(21),
        };
        assert_eq!(
            crate::PackageIdentity::resolve(Some(&app), None).unwrap(),
            Some(app.clone())
        );
        assert!(crate::PackageIdentity::resolve(Some(&app), Some(&app.id)).is_err());
        assert_eq!(
            crate::PackageIdentity::resolve(None, Some(&app.id))
                .unwrap()
                .unwrap()
                .kind,
            crate::PackageKind::Plugin
        );
    }
}

/// One locale parser for App manifests, stored snapshots and client presentation.
pub use pioneer_app_contract::canonical_app_locale;

/// Encode the case-sensitive installation ID as a single DNS label.
pub fn app_view_host_label(id: &str) -> Option<String> {
    if id.is_empty() || id.len() > 63 || !id.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return None;
    }
    if id.bytes().any(|b| b.is_ascii_uppercase()) {
        // '-' is absent from stored installation IDs. The escape marker keeps
        // encoded mixed-case IDs distinct from every lower-case ID.
        (id.len() <= 30).then(|| format!("0-{}", hex::encode(id)))
    } else {
        Some(id.to_owned())
    }
}

pub const RELAY_APP_VIEW_DOMAIN: &str = "apps.getpioneer.dev";

/// The public Relay control URL identifies the tunnel. Keep its separator
/// unambiguous and leave room for every 21-byte installation ID (34 base32 characters).
pub fn relay_app_view_gateway_label(url: &url::Url) -> Option<&str> {
    let label = url.host_str()?.strip_suffix(".getpioneer.dev")?;
    (url.scheme() == "https" && url.port().is_none() && valid_relay_gateway_label(label))
        .then_some(label)
}

fn valid_relay_gateway_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 27
        && !label.starts_with('-')
        && !label.ends_with('-')
        && !label.contains("--")
        && label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// The namespace reserved for Relay App View authorities.
pub fn relay_app_view_host_parts(host: &str) -> Option<(&str, &str)> {
    let label = host
        .strip_suffix(RELAY_APP_VIEW_DOMAIN)?
        .strip_suffix('.')?;
    let (gateway, installation) = label.split_once("--")?;
    (label.len() <= 63
        && valid_relay_gateway_label(gateway)
        && installation.len() >= 2
        && installation
            .bytes()
            .all(|b| b.is_ascii_lowercase() || (b'2'..=b'7').contains(&b)))
    .then_some((gateway, installation))
}

/// Build the app authority from the verified control URL and full installation ID.
/// DNS case folding applies to the encoding, never to the ID itself.
pub fn relay_app_view_host(gateway: &url::Url, app_id: &str) -> Option<String> {
    let gateway_label = relay_app_view_gateway_label(gateway)?;
    let installation_label = relay_installation_label(app_id)?;
    (gateway_label.len() + 2 + installation_label.len() <= 63)
        .then(|| format!("{gateway_label}--{installation_label}.{RELAY_APP_VIEW_DOMAIN}"))
}

pub fn relay_app_view_installation_id(gateway: &url::Url, host: &str) -> Option<String> {
    let (gateway_label, installation_label) = relay_app_view_host_parts(host)?;
    if gateway_label != relay_app_view_gateway_label(gateway)? {
        return None;
    }
    let bytes = data_encoding::BASE32_NOPAD
        .decode(installation_label.to_ascii_uppercase().as_bytes())
        .ok()?;
    let id = String::from_utf8(bytes).ok()?;
    (relay_installation_label(&id).as_deref() == Some(installation_label)).then_some(id)
}

fn relay_installation_label(id: &str) -> Option<String> {
    (!id.is_empty()
        && id.len() <= 37
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')))
    .then(|| {
        data_encoding::BASE32_NOPAD
            .encode(id.as_bytes())
            .to_ascii_lowercase()
    })
}

/// The Gateway-owned entry point on a dedicated app origin.
pub const APP_VIEW_BOOTSTRAP_PATH: &str = "/_pioneer/view-bootstrap/";

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppViewParams {
    pub workspace_id: String,
    pub app_id: String,
    /// Connection-local identity for retries of a single AppView opening.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opening_id: Option<u64>,
    /// False requests the configured HTTPS apps zone. True requests loopback HTTP.
    /// Omit for clients that only support the legacy path-based view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_origin: Option<bool>,
    /// Prefer the dedicated Relay origin, with the configured HTTPS origin as fallback.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_origin: Option<bool>,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppViewBootstrap {
    #[serde(default)]
    pub testing: bool,
    #[serde(default)]
    pub development: bool,
    /// Verified local authoring URL. The relative URL remains a native-only
    /// lease handle for dev views and must never be loaded into their browser.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dev_url: Option<String>,
    /// One-time browser entry on a dedicated app origin. With this field set,
    /// relative_url is a native lease handle and cannot serve browser requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_url: Option<crate::AuthSecretString>,
    pub package_revision: i64,
    pub relative_url: crate::AuthSecretString,
    pub expires_at: u64,
    pub execution_id: String,
    pub title: String,
}

/// Installation/component state remains on AppItem. This is live execution state.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppRuntimeInfo {
    pub state: String,
    pub execution_id: Option<String>,
    pub diagnostic: Option<String>,
    pub logs: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppViewLeaseParams {
    pub relative_url: crate::AuthSecretString,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppViewLeaseResponse {
    pub expires_at: u64,
}

/// Local authoring connection. The Gateway reads project files on its host.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AppsDevAddParams {
    pub workspace_id: String,
    pub project: String,
    pub url: String,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AppsDevRemoveParams {
    pub workspace_id: String,
    pub app_id: String,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct AppDevConnection {
    pub id: String,
    pub name: String,
    pub project: String,
    pub url: String,
    pub state: String,
    pub diagnostic: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "action", content = "params", rename_all = "snake_case")]
pub enum DevAppOperation {
    Add(AppsDevAddParams),
    List(AppsListParams),
    Remove(AppsDevRemoveParams),
}

/// Identity attested by the configured Registry. Signing keys can rotate
/// independently of either of these identifiers.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppRegistryIdentity {
    pub registry: String,
    pub app_id: String,
    pub developer_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppsCatalogParams {
    pub workspace_id: String,
    pub after: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppsCatalogPage {
    pub apps: Vec<AppCatalogEntry>,
    pub next_after: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppCatalogEntry {
    pub slug: String,
    pub name: String,
    pub description: String,
    pub developer: String,
    pub icon_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon_dark_url: Option<String>,
    pub release: AppRegistryRelease,
    pub compatible: bool,
    pub installation: AppCatalogInstallation,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppRegistryRelease {
    pub identity: AppRegistryIdentity,
    pub version: String,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum AppCatalogInstallation {
    Available,
    Manual {
        target: AppPreviewTarget,
        version: Option<String>,
        downgrade: bool,
    },
    Installed {
        target: AppPreviewTarget,
        version: Option<String>,
        update_available: bool,
        #[serde(default)]
        partial: bool,
    },
    Retained {
        target: AppPreviewTarget,
    },
    RetainedManual {
        target: AppPreviewTarget,
        version: Option<String>,
        downgrade: bool,
    },
    Unavailable,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AppsCatalogInstallParams {
    pub workspace_id: String,
    pub slug: String,
    pub release: AppRegistryRelease,
    /// For updates, reinstalls and explicit adoption. Revision binds the
    /// confirmation to the installation that was shown in the catalog.
    pub target: Option<AppPreviewTarget>,
    #[serde(default)]
    pub confirm_component_changes: bool,
}

#[cfg(test)]
mod relay_app_view_tests {
    use super::*;

    #[test]
    fn relay_host_round_trips_case_and_components_within_one_dns_label() {
        let gateway =
            url::Url::parse(&format!("https://{}.getpioneer.dev", "g".repeat(27))).unwrap();
        let other_gateway = url::Url::parse("https://other.getpioneer.dev").unwrap();
        let id = "Ab12z-Cd_34EfGh56IjKl";
        assert_eq!(id.len(), 21);
        let host = relay_app_view_host(&gateway, id).unwrap();
        assert_eq!(host.split('.').next().unwrap().len(), 63);
        assert_eq!(
            relay_app_view_installation_id(&gateway, &host).as_deref(),
            Some(id)
        );
        assert_ne!(
            relay_app_view_host(&gateway, &id.to_ascii_lowercase()).as_deref(),
            Some(host.as_str())
        );
        assert!(relay_app_view_installation_id(&other_gateway, &host).is_none());
        assert!(relay_app_view_installation_id(&gateway, &host.to_ascii_uppercase()).is_none());
        assert!(relay_app_view_host(&gateway, &format!("{id}a")).is_none());
        for control in [
            "https://a--b.getpioneer.dev",
            "https://a.b.getpioneer.dev",
            "https://a.getpioneer.dev:8443",
            "https://a.getpioneer.dev.example",
            "http://a.getpioneer.dev",
        ] {
            assert!(relay_app_view_host(&url::Url::parse(control).unwrap(), id).is_none());
        }
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppResourceUsage {
    pub postgres_bytes: Option<i64>,
    pub postgres_connections: Option<i64>,
    pub kividb_bytes: Option<i64>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppProjectCapabilities {
    pub operations: Vec<String>,
    pub access_modes: Vec<String>,
    pub sources: Vec<String>,
    pub max_files: usize,
    pub max_file_bytes: usize,
    pub storage: String,
    pub max_open_copies: u64,
    pub diagnostic: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct SelectedApp {
    pub app_id: String,
    pub revision: i64,
}
