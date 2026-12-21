use crate::{Installation, Manager};
use anyhow::{Result, ensure};
use pioneer_app_contract::resources::Resources;
use tokio::fs;

impl Manager {
    /// Called only by the durable install/update journal, while the installation
    /// is stopped. A previously allocated database must still exist.
    pub async fn prepare(&self, app: &Installation, request: &Resources) -> Result<()> {
        if request.empty() {
            return Ok(());
        }
        self.ensure_open()?;
        let id = app.key();
        let mut state = self.inventory(app).await?.unwrap_or_default();
        if request.postgres.is_some() {
            let pg = self.pg()?;
            ensure!(
                state.postgres || !pg.owns_resources(id).await?,
                "apps.resource_inventory_missing"
            );
        }
        if request.kividb.is_some() {
            ensure!(
                !state.kividb || self.kivi.has_storage().await?,
                "apps.kividb_storage_missing"
            );
            self.kivi.ensure_running().await?;
        }
        state.include(request);
        let dir = self.dir(app);
        state.save(&dir).await?;
        if let Some(kv) = &request.kividb {
            self.kivi.prepare(id, kv.lua).await?;
        }
        if let Some(db) = &request.postgres {
            if state.provisioning {
                self.pg()?.provision(id, &db.extensions).await?;
                state.provisioning = false;
                state.save(&dir).await?;
            } else {
                self.pg()?.upgrade(id, &db.extensions).await?;
            }
        }
        Ok(())
    }

    /// Keep ownership until both deletions are confirmed. If the inventory
    /// disappeared, use the installed manifest and the stable physical identity.
    pub async fn purge(&self, app: &Installation, request: &Resources) -> Result<()> {
        let id = app.key();
        let state = match self.inventory(app).await? {
            Some(state) => state,
            None => {
                let lost = fs::try_exists(self.dir(app)).await?;
                if !lost && request.empty() {
                    return Ok(());
                }
                let mut state = crate::inventory::Inventory::default();
                state.include(request);
                if lost {
                    if let Some(pg) = &self.postgres {
                        state.postgres |= pg.owns_resources(id).await?;
                    }
                    state.kividb |= self.kivi.has_storage().await?;
                }
                state
            }
        };
        if state.postgres {
            self.pg()?.purge(id).await?;
        }
        if state.kividb {
            self.kivi.purge(id).await?;
        }
        match fs::remove_dir_all(self.dir(app)).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}
