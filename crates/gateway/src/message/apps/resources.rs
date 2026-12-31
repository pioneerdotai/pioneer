//! Translate managed package records at the Gateway boundary. Package mutation
//! admission and the existing action journal own ordering and retries.
use anyhow::{Context, Result};
use pioneer_app_contract::resources::Resources;
use pioneer_app_resources::{Installation, Manager};
use pioneer_crud::PackageRecord;
use std::sync::Arc;

#[derive(Clone, Default)]
pub(crate) struct AppResources(Option<Arc<Manager>>);

fn installation(parent: &PackageRecord) -> Installation {
    if super::testing::is_test(parent) {
        Installation::new(&parent.workspace_id, &parent.source_upload_id)
    } else {
        Installation::new(&parent.workspace_id, &parent.id)
    }
}

fn request(parent: &PackageRecord) -> Result<Resources> {
    let Some(raw) = parent.app_manifest_json.as_deref() else {
        return Ok(Resources::default());
    };
    Ok(pioneer_apps::AppManifest::parse(raw.as_bytes())?
        .resources()
        .clone())
}

impl AppResources {
    pub(super) async fn clone_test(
        &self,
        source: &PackageRecord,
        target: &PackageRecord,
    ) -> Result<()> {
        anyhow::ensure!(super::testing::is_test(target), "apps.invalid_test");
        let resources = request(source)?;
        if let Some(manager) = &self.0 {
            manager
                .clone_for_test(&installation(source), &installation(target), &resources)
                .await?;
        } else {
            anyhow::ensure!(resources.empty(), "apps.resources_unavailable");
        }
        Ok(())
    }

    pub(super) async fn purge_test(&self, workspace: &str, tenant: &str) -> Result<()> {
        if let Some(manager) = &self.0 {
            manager
                .purge(&Installation::new(workspace, tenant), &Resources::default())
                .await?;
        }
        Ok(())
    }

    /// Discovery never starts services. A timeout is inconclusive, and a
    /// missing resource manager is distinct from a failed service probe.
    pub(super) async fn capabilities(&self) -> pioneer_protocol::AppsManagedResources {
        use pioneer_protocol::{AppServiceState as State, AppsManagedResources};
        use tokio::time::{Duration, timeout};
        let mut result = AppsManagedResources::default();
        result.postgres.supported_extensions =
            pioneer_app_contract::resources::SUPPORTED_POSTGRES_EXTENSIONS
                .iter()
                .map(|s| (*s).to_owned())
                .collect();
        result.kividb.lua_opt_in = true;
        let Some(manager) = &self.0 else {
            return result;
        };
        let budget = Duration::from_secs(2);
        let (pg, kivi) = tokio::join!(
            timeout(budget, manager.postgres_extensions()),
            timeout(budget, manager.kividb_running())
        );
        if manager.postgres_configured() {
            result.postgres.configured = true;
            result.postgres.state = match pg {
                Ok(Ok(extensions)) => {
                    result.postgres.extensions = extensions;
                    State::Ready
                }
                Ok(Err(_)) => State::Unavailable,
                Err(_) => State::Unknown,
            };
        }
        result.kividb.configured = true;
        result.kividb.state = match kivi {
            Ok(Ok(true)) => State::Ready,
            Ok(Ok(false)) => State::OnDemand,
            Ok(Err(_)) => State::Unavailable,
            Err(_) => State::Unknown,
        };
        result
    }

    pub(in crate::message) fn new(manager: Arc<Manager>) -> Self {
        Self(Some(manager))
    }

    pub(in crate::message) async fn prepare(&self, parent: &PackageRecord) -> Result<()> {
        if super::dev::is_dev(parent) {
            return Ok(());
        }
        let request = request(parent)?;
        if request.empty() {
            return Ok(());
        }
        self.0
            .as_ref()
            .context("apps.resources_unavailable")?
            .prepare(&installation(parent), &request)
            .await
    }

    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    pub(super) fn execution(&self, parent: &PackageRecord) -> Option<pioneer_app_resources::Lease> {
        if super::dev::is_dev(parent) {
            return None;
        }
        self.0
            .as_ref()
            .map(|manager| manager.lease(installation(parent)))
    }

    pub(in crate::message) async fn usage(
        &self,
        parent: &PackageRecord,
    ) -> Option<pioneer_protocol::AppResourceUsage> {
        let request = request(parent).ok()?;
        let usage = self
            .0
            .as_ref()?
            .usage(&installation(parent), &request)
            .await;
        Some(pioneer_protocol::AppResourceUsage {
            postgres_bytes: usage.postgres_bytes,
            postgres_connections: usage.postgres_connections,
            kividb_bytes: usage.kividb_bytes,
        })
    }

    pub(in crate::message) async fn purge(
        &self,
        parent: &PackageRecord,
        failed_fresh_install: bool,
    ) -> Result<()> {
        if !super::dev::is_dev(parent)
            && let Some(manager) = &self.0
        {
            // The first allocation always publishes intent before creating a tenant.
            // A rejected manifest alone cannot imply ownership of a service.
            let fallback = if failed_fresh_install {
                Resources::default()
            } else {
                request(parent)?
            };
            manager.purge(&installation(parent), &fallback).await?;
        }
        Ok(())
    }

    pub(in crate::message) async fn checkpoint(
        &self,
        parent: &PackageRecord,
        target: &str,
    ) -> Result<()> {
        if !super::dev::is_dev(parent)
            && let Some(manager) = &self.0
        {
            manager
                .checkpoint(&installation(parent), &request(parent)?, target)
                .await?;
        }
        Ok(())
    }

    pub(in crate::message) async fn require_checkpoint(
        &self,
        parent: &PackageRecord,
        target: &str,
    ) -> Result<()> {
        if !super::dev::is_dev(parent)
            && let Some(manager) = &self.0
        {
            manager
                .require_checkpoint(&installation(parent), target)
                .await?;
        }
        Ok(())
    }

    pub(in crate::message) async fn restore(
        &self,
        parent: &PackageRecord,
        target: &str,
    ) -> Result<()> {
        if !super::dev::is_dev(parent)
            && let Some(manager) = &self.0
        {
            manager.restore(&installation(parent), target).await?;
        }
        Ok(())
    }
}
