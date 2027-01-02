//! Intel macOS has no local Microsandbox backend. Never start a worker or SDK setup.
use super::super::MessageProcessor;
use pioneer_protocol::{APPS_UNSUPPORTED_HOST_PLATFORM, AuthSecretString};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default, serde::Serialize)]
pub(crate) struct RuntimeStatus {
    pub state: String,
    pub failure: Option<String>,
    pub execution_id: Option<String>,
}

#[derive(Default)]
pub(crate) struct AppRuntime;

impl AppRuntime {
    pub(super) async fn runtime_installed(&self) -> Option<bool> {
        Some(false)
    }

    pub(super) async fn recovery_state(&self) -> &'static str {
        "unsupported"
    }

    pub(super) async fn startup_correlation(
        &self,
        _: &str,
        _: i64,
    ) -> Option<pioneer_observability::scenario::Correlation> {
        None
    }

    pub(super) async fn is_cleaning_up(&self, _: &str) -> bool {
        false
    }

    pub(crate) async fn status(&self, _: &str) -> RuntimeStatus {
        RuntimeStatus {
            state: "unavailable".into(),
            failure: Some(APPS_UNSUPPORTED_HOST_PLATFORM.into()),
            execution_id: None,
        }
    }

    pub(crate) async fn logs(&self, _: &str) -> Vec<String> {
        Vec::new()
    }

    pub(crate) async fn upstream(
        &self,
        _: &str,
        _: Option<&str>,
    ) -> Option<(std::net::SocketAddr, AuthSecretString, CancellationToken)> {
        None
    }
}

impl MessageProcessor {
    pub(crate) fn app_runtime_changes(&self) -> tokio::sync::watch::Receiver<()> {
        tokio::sync::watch::channel(()).1
    }
    pub(in crate::message) async fn app_has_suspended_revision(
        &self,
        _: &pioneer_crud::PackageRecord,
    ) -> bool {
        false
    }
    pub(super) async fn admit_app_use_locked(
        &self,
        _: &pioneer_crud::PackageRecord,
        _: bool,
    ) -> anyhow::Result<Option<super::idle::AppActivityHold>> {
        anyhow::bail!(APPS_UNSUPPORTED_HOST_PLATFORM)
    }

    pub(crate) async fn start_app_runtimes(&self) {}
    pub(crate) async fn shutdown_app_runtimes(&self) {}
    pub(in crate::message) async fn start_committed_app(
        &self,
        _: &super::super::packages::PluginMutationGuard,
    ) {
    }

    pub(in crate::message) async fn probe_app_update(
        &self,
        _: &pioneer_crud::PackageRecord,
        _: std::sync::Arc<super::storage::AppInstallAdmission>,
        _: tokio::time::Instant,
    ) -> anyhow::Result<()> {
        anyhow::bail!(APPS_UNSUPPORTED_HOST_PLATFORM)
    }
    pub(in crate::message) async fn stop_app_runtime(&self, app: &str) -> anyhow::Result<bool> {
        self.stop_dev_view(app).await;
        self.host_api.fence_app(app);
        Ok(false)
    }
}
