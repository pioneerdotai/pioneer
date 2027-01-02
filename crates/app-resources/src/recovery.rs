//! Package admission keeps the installation stopped until the file and service
//! checkpoints have both been restored. The existing update phase owns retries.
use crate::{
    Installation, Manager,
    inventory::{Inventory, publish},
};
use anyhow::{Context, Result, ensure};
use pioneer_app_contract::resources::Resources;
use pioneer_kividb::VerifiedSnapshot;
use serde::{Deserialize, Serialize};
use tokio::fs;

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    before: Inventory,
    target: String,
    #[serde(default)]
    queue_checksum: Option<String>,
}

struct VerifiedCheckpoint {
    before: Inventory,
    current: Inventory,
    queue: Option<VerifiedSnapshot>,
}

impl Manager {
    /// Copy a stopped installation into an unleased, independent tenant.
    /// Never overwrite the source's existing recovery checkpoint.
    pub async fn clone_for_test(
        &self,
        source: &Installation,
        target: &Installation,
        request: &Resources,
    ) -> Result<()> {
        self.ensure_open()?;
        ensure!(
            source.key() != target.key() && self.inventory(target).await?.is_none(),
            "invalid clone target"
        );
        let before = self.inventory(source).await?.unwrap_or_default();
        before.require(request)?;
        if !before.postgres && !before.kividb {
            return Ok(());
        }
        let dir = self.dir(target);
        before.save(&dir).await?;
        if before.postgres {
            let pg = self.pg()?;
            pg.provision(target.key(), &[]).await?;
            pg.clone_for_test(source.key(), target.key()).await?;
        }
        if before.kividb {
            ensure!(
                self.kivi.has_storage().await?,
                "apps.kividb_storage_missing"
            );
            let tmp = tempfile::NamedTempFile::new_in(&dir)?.into_temp_path();
            let digest = self.kivi.checkpoint(source.key(), &tmp).await?;
            let queue = VerifiedSnapshot::open(source.key(), &tmp, &digest).await?;
            self.kivi.restore(queue.for_test(target.key())?).await?;
        }
        Ok(())
    }

    pub async fn checkpoint(
        &self,
        app: &Installation,
        request: &Resources,
        target: &str,
    ) -> Result<()> {
        self.ensure_open()?;
        let before = self.inventory(app).await?.unwrap_or_default();
        before.require(request)?;
        let dir = self.dir(app);
        let id = app.key();
        if target == "retained" && !before.postgres && !before.kividb {
            return Ok(());
        }
        // Even an empty set must be recorded before an update can add services.
        // Leave the marker unpublished until both service snapshots are complete.
        before.save(&dir).await?;
        let queue_checksum = if before.kividb {
            ensure!(
                self.kivi.has_storage().await?,
                "apps.kividb_storage_missing"
            );
            let tmp = tempfile::NamedTempFile::new_in(&dir)?.into_temp_path();
            let digest = self.kivi.checkpoint(id, &tmp).await?;
            tmp.persist(dir.join("queue.snapshot"))?;
            Some(digest)
        } else {
            None
        };
        if before.postgres {
            self.pg()?.checkpoint(id).await?;
        }
        publish(
            &dir.join("checkpoint.json"),
            &Checkpoint {
                before,
                target: target.to_owned(),
                queue_checksum,
            },
        )
        .await
    }

    /// Resuming after a crash must not run a candidate against an incomplete backup.
    pub async fn require_checkpoint(&self, app: &Installation, target: &str) -> Result<()> {
        self.verified_checkpoint(app, target).await.map(drop)
    }

    async fn verified_checkpoint(
        &self,
        app: &Installation,
        target: &str,
    ) -> Result<VerifiedCheckpoint> {
        self.ensure_open()?;
        let id = app.key();
        let dir = self.dir(app);
        let checkpoint: Checkpoint =
            serde_json::from_slice(&fs::read(dir.join("checkpoint.json")).await?)?;
        ensure!(checkpoint.target == target, "resource checkpoint mismatch");
        let before = checkpoint.before;
        let current = self
            .inventory(app)
            .await?
            .context("apps.resource_inventory_missing")?;
        ensure!(
            !before.provisioning
                && (!before.postgres || current.postgres)
                && (!before.kividb || current.kividb),
            "inconsistent resource checkpoint"
        );
        // Preflight both inputs before applying either. A failed operation never
        // advances the package journal and the original snapshots remain retryable.
        let queue = if before.kividb {
            let digest = checkpoint
                .queue_checksum
                .as_deref()
                .context("missing queue checksum")?;
            Some(VerifiedSnapshot::open(id, &dir.join("queue.snapshot"), digest).await?)
        } else {
            None
        };
        if before.postgres {
            self.pg()?.verify_snapshot(id).await?;
        }
        Ok(VerifiedCheckpoint {
            before,
            current,
            queue,
        })
    }

    pub async fn restore(&self, app: &Installation, target: &str) -> Result<()> {
        let VerifiedCheckpoint {
            before,
            current,
            queue,
        } = self.verified_checkpoint(app, target).await?;
        let id = app.key();
        if let Some(snapshot) = queue {
            self.kivi.restore(snapshot).await?;
        } else if current.kividb {
            self.kivi.purge(id).await?;
        }
        if before.postgres {
            self.pg()?.restore(id).await?;
        } else if current.postgres {
            self.pg()?.purge(id).await?;
        }
        before.save(&self.dir(app)).await
    }
}
