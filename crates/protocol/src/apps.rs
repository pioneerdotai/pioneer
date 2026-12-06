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
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AppViewBootstrap {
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
    Remove(AppsDetailsParams),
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
