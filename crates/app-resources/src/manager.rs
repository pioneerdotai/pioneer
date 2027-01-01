use crate::{Installation, inventory::Inventory};
use anyhow::{Context, Result, ensure};
use pioneer_kividb::Service;
use pioneer_postgres::apps::AppDatabases;
use std::path::PathBuf;
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

pub struct Manager {
    pub(crate) postgres: Option<AppDatabases>,
    pub(crate) kivi: Service,
    installations: PathBuf,
    closed: CancellationToken,
}

impl Manager {
    /// Configuration only. Discovering Apps must not provision a tenant.
    pub fn postgres_configured(&self) -> bool {
        self.postgres.is_some()
    }

    pub async fn postgres_extensions(&self) -> Result<Vec<String>> {
        self.ensure_open()?;
        self.pg()?.available_extensions().await
    }

    pub async fn kividb_running(&self) -> Result<bool> {
        self.ensure_open()?;
        self.kivi.probe().await
    }

    pub fn new(
        home: PathBuf,
        postgres: Option<AppDatabases>,
        admin: impl Fn() -> Result<Zeroizing<Vec<u8>>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            postgres,
            kivi: Service::new(home.join("kividb"), admin),
            installations: home.join("installations"),
            closed: CancellationToken::new(),
        }
    }

    pub fn system(
        home: PathBuf,
        postgres: AppDatabases,
        port: u16,
        password: Zeroizing<String>,
    ) -> Self {
        Self {
            postgres: Some(postgres),
            kivi: Service::system(port, password),
            installations: home.join("installations"),
            closed: CancellationToken::new(),
        }
    }

    pub async fn recover_postgres(&self) -> Result<()> {
        if let Some(pg) = &self.postgres {
            pg.recover().await?;
        }
        Ok(())
    }

    pub async fn recover_kividb(&mut self) -> Result<()> {
        self.kivi.recover().await
    }

    pub async fn stop(&self) {
        self.closed.cancel();
        self.kivi.stop().await;
    }

    pub(crate) fn ensure_open(&self) -> Result<()> {
        ensure!(!self.closed.is_cancelled(), "apps.resources_unavailable");
        Ok(())
    }
    pub(crate) fn pg(&self) -> Result<&AppDatabases> {
        self.postgres
            .as_ref()
            .context("apps.bundled_postgres_required")
    }
    pub(crate) fn dir(&self, installation: &Installation) -> PathBuf {
        self.installations.join(installation.key())
    }
    pub(crate) async fn inventory(&self, installation: &Installation) -> Result<Option<Inventory>> {
        Inventory::read(&self.dir(installation)).await
    }
}
