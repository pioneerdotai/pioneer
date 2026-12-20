//! Shared services for installed Apps. The package mutation journal owns retries.
//! The private inventory records resources *before* allocation, including ones
//! omitted by a later version, so a failed install or purge can always resume.
mod kivi;
mod wire;
use anyhow::{Context, Result, ensure};
use kivi::Kivi;
use pioneer_app_contract::resources::Resources;
use pioneer_crud::PackageRecord;
use pioneer_postgres::apps::{APP_CONNECTIONS, AppDatabases};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{fs, io::AsyncWriteExt, sync::Mutex};

#[derive(Default)]
pub(crate) struct Manager {
    pg: Option<AppDatabases>,
    home: PathBuf,
    bin: PathBuf,
    state: Mutex<State>,
}
#[derive(Default)]
struct State {
    kivi: Option<Kivi>,
    closed: bool,
}
#[derive(Default, Serialize, Deserialize, Clone, Copy)]
struct Inventory {
    postgres: bool,
    kividb: bool,
}
#[derive(Serialize, Deserialize)]
struct Checkpoint {
    before: Inventory,
    target: String,
}
#[derive(Default)]
pub(in crate::message) struct Grant {
    pub ports: Vec<u16>,
    pub secrets: Vec<String>,
    pub service_exit: tokio_util::sync::CancellationToken,
}

fn identity(workspace: &str, installation: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"pioneer.apps.v1\0");
    hash.update((workspace.len() as u64).to_be_bytes());
    hash.update(workspace.as_bytes());
    hash.update(installation.as_bytes());
    format!("pa_{}", hex::encode(&hash.finalize()[..16]))
}
fn id(parent: &PackageRecord) -> String {
    identity(&parent.workspace_id, &parent.id)
}
fn secret() -> String {
    hex::encode(rand::random::<[u8; 32]>())
}
async fn publish(path: &Path, data: &[u8]) -> Result<()> {
    let dir = path.parent().context("missing resource directory")?;
    fs::create_dir_all(dir).await?;
    let temp = tempfile::NamedTempFile::new_in(dir)?;
    let (file, name) = temp.into_parts();
    let mut out = fs::File::from_std(file);
    out.write_all(data).await?;
    out.flush().await?;
    out.sync_all().await?;
    drop(out);
    name.persist(path)?;
    #[cfg(unix)]
    fs::File::open(dir).await?.sync_all().await?;
    Ok(())
}

impl super::super::MessageProcessor {
    pub(crate) async fn configure_app_resources(
        &mut self,
        postgres: Option<&pioneer_postgres::BundledPostgres>,
        capacity: u32,
    ) -> Result<()> {
        let home = self.artifact_runtime_home.join("app-services");
        let pg = postgres.map(|p| p.app_databases(capacity));
        if let Some(pg) = &pg {
            pg.recover().await?;
        }
        let bin = match postgres {
            Some(p) => p.companion_bin(),
            None => pioneer_postgres::app_companion_bin().unwrap_or_default(),
        };
        // Retire stale ACLs even if no KiviDB consumer starts on this boot.
        if Kivi::retire(&home.join("kividb")).await.is_err() {
            // The first KiviDB request retries recovery before it can start a
            // replacement. Independent Gateway functions must remain usable.
            tracing::warn!("KiviDB recovery pending");
        }
        self.app_resources = Arc::new(Manager {
            pg,
            bin,
            home,
            ..Default::default()
        });
        Ok(())
    }
    pub(crate) async fn stop_app_resources(&self) {
        let mut state = self.app_resources.state.lock().await;
        state.closed = true;
        if let Some(server) = state.kivi.take() {
            server.stop().await;
        }
    }
}

impl Manager {
    fn pg(&self) -> Result<&AppDatabases> {
        self.pg.as_ref().context("apps.bundled_postgres_required")
    }
    fn dir(&self, key: &str) -> PathBuf {
        self.home.join("installations").join(key)
    }
    async fn inventory(&self, key: &str) -> Result<Inventory> {
        if self.home.as_os_str().is_empty() {
            return Ok(Inventory::default());
        }
        match fs::read(self.dir(key).join("inventory.json")).await {
            Ok(data) => Ok(serde_json::from_slice(&data)?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Inventory::default()),
            Err(e) => Err(e.into()),
        }
    }
    async fn save(&self, key: &str, item: Inventory) -> Result<()> {
        publish(
            &self.dir(key).join("inventory.json"),
            &serde_json::to_vec(&item)?,
        )
        .await
    }
    async fn server<'a>(&self, state: &'a mut State) -> Result<&'a Kivi> {
        ensure!(
            !state.closed && !self.bin.as_os_str().is_empty(),
            "apps.kividb_unavailable"
        );
        if let Some(server) = state.kivi.as_mut()
            && server.exited.is_cancelled()
        {
            state.kivi = None;
        }
        if state.kivi.is_none() {
            state.kivi = Some(Kivi::start(&self.bin, &self.home.join("kividb")).await?);
        }
        Ok(state.kivi.as_ref().expect("started"))
    }
    async fn allocate(&self, state: &mut State, key: &str, request: &Resources) -> Result<()> {
        ensure!(
            !state.closed && !self.home.as_os_str().is_empty(),
            "apps.resources_unavailable"
        );
        if request.postgres.is_some() {
            self.pg()?;
        }
        // A missing service binary must not make an otherwise empty
        // installation impossible to purge. Start it before recording intent.
        if request.kividb.is_some() {
            self.server(state).await?;
        }
        let mut owned = self.inventory(key).await?;
        if (request.postgres.is_some() && !owned.postgres)
            || (request.kividb.is_some() && !owned.kividb)
        {
            owned.postgres |= request.postgres.is_some();
            owned.kividb |= request.kividb.is_some();
            self.save(key, owned).await?;
        }
        if let Some(db) = &request.postgres {
            self.pg()?.prepare(key, &db.extensions).await?;
        }
        Ok(())
    }
    pub(in crate::message) async fn prepare(&self, parent: &PackageRecord) -> Result<()> {
        if super::dev::is_dev(parent) {
            return Ok(());
        }
        let Some(raw) = parent.app_manifest_json.as_deref() else {
            return Ok(());
        };
        let manifest = pioneer_apps::AppManifest::parse(raw.as_bytes())?;
        if manifest.resources().empty() {
            return Ok(());
        }
        let mut state = self.state.lock().await;
        let key = id(parent);
        self.allocate(&mut state, &key, manifest.resources())
            .await?;
        if let Some(kv) = &manifest.resources().kividb {
            // Validate the requested ACL before marking the install complete.
            // There is no password or connection until an execution starts.
            self.server(&mut state)
                .await?
                .set_user(&key, None, kv.lua)
                .await?;
        }
        Ok(())
    }

    pub(in crate::message) async fn grant(
        &self,
        parent: &PackageRecord,
        request: &Resources,
        root: &Path,
    ) -> Result<Grant> {
        let mut grant = Grant::default();
        if request.empty() {
            return Ok(grant);
        }
        ensure!(
            !super::dev::is_dev(parent),
            "apps.dev_resources_not_managed"
        );
        let key = id(parent);
        let mut state = self.state.lock().await;
        self.allocate(&mut state, &key, request).await?;
        let mut doc = json!({"version":1,"installationId":key});
        let host = "host.microsandbox.internal";
        if request.postgres.is_some() {
            let password = secret();
            let pg = self.pg()?;
            pg.login(&key, &password).await?;
            let port = pg.port();
            grant.ports.push(port);
            doc["postgres"] = json!({
                "url":format!("postgresql://{key}:{password}@{host}:{port}/{key}"),
                "maxConnections":APP_CONNECTIONS,
                "poolSize":APP_CONNECTIONS/2
            });
            grant.secrets.push(password);
        }
        if let Some(kv) = &request.kividb {
            let password = secret();
            let server = self.server(&mut state).await?;
            server.set_user(&key, Some(&password), kv.lua).await?;
            let port = server.port;
            grant.service_exit = server.exited.clone();
            grant.ports.push(port);
            doc["kividb"] = json!({
                "url":format!("redis://{key}:{password}@{host}:{port}/0"),
                "prefix":format!("app:{key}"),
                "lua":kv.lua
            });
            grant.secrets.push(password);
        }
        publish(&root.join("resources.json"), &serde_json::to_vec(&doc)?).await?;
        Ok(grant)
    }

    pub(in crate::message) async fn revoke(&self, parent: &PackageRecord) -> Result<()> {
        if self.home.as_os_str().is_empty() {
            return Ok(());
        }
        let key = id(parent);
        let item = self.inventory(&key).await?;
        if !item.postgres && !item.kividb {
            return Ok(());
        }
        let state = self.state.lock().await;
        let db = if item.postgres {
            self.pg()?.revoke(&key).await
        } else {
            Ok(())
        };
        if item.kividb
            && let Some(server) = &state.kivi
            && !server.exited.is_cancelled()
        {
            server
                .admin()
                .await?
                .command(&["ACL", "DELUSER", &key])
                .await?;
        }
        db
    }

    // Inventory reads never start services, wait for a migration, or fail the
    // package list. A missing measurement is different from zero usage.
    pub(in crate::message) async fn usage(
        &self,
        parent: &PackageRecord,
        request: &Resources,
    ) -> pioneer_protocol::AppResourceUsage {
        let mut usage = pioneer_protocol::AppResourceUsage::default();
        let key = id(parent);
        let Ok(state) = self.state.try_lock() else {
            return usage;
        };
        if let Some(pg) = &self.pg
            && request.postgres.is_some()
            && let Ok(Ok((bytes, connections))) =
                tokio::time::timeout(Duration::from_millis(150), pg.usage(&key)).await
        {
            usage.postgres_bytes = Some(bytes);
            usage.postgres_connections = Some(connections);
        }
        if let Some(server) = &state.kivi
            && request.kividb.is_some()
            && let Ok(Ok(bytes)) = tokio::time::timeout(Duration::from_millis(150), async {
                server.admin().await?.usage(&key).await
            })
            .await
        {
            usage.kividb_bytes = Some(bytes);
        }
        usage
    }

    // Package mutation admission already excludes another execution of
    // this installation. Do not retain the shared service mutex while copying
    // one tenant's data or waiting for the PostgreSQL postmaster to clone it.
    async fn kivi_admin(&self) -> Result<wire::Admin> {
        let mut state = self.state.lock().await;
        self.server(&mut state).await?.admin().await
    }

    pub(in crate::message) async fn purge(&self, parent: &PackageRecord) -> Result<()> {
        let key = id(parent);
        let item = self.inventory(&key).await?;
        if item.postgres {
            self.pg()?.purge(&key).await?;
        }
        if item.kividb {
            self.kivi_admin().await?.clear(&key).await?;
        }
        if !self.home.as_os_str().is_empty() {
            match fs::remove_dir_all(self.dir(&key)).await {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    // Called after stopping the App and before the durable switching phase.
    // The marker is published last. A prepared retry may replace an incomplete
    // snapshot because no candidate execution is admitted in that phase.
    pub(in crate::message) async fn checkpoint(
        &self,
        parent: &PackageRecord,
        target: &str,
    ) -> Result<()> {
        if self.home.as_os_str().is_empty() || super::dev::is_dev(parent) {
            return Ok(());
        }
        let key = id(parent);
        let before = self.inventory(&key).await?;
        let dir = self.dir(&key);
        if target == "retained" && !before.postgres && !before.kividb {
            return Ok(());
        }
        if before.postgres {
            ensure!(self.pg()?.checkpoint(&key).await?, "missing app database");
        }
        if before.kividb {
            let tmp = tempfile::NamedTempFile::new_in(&dir)?.into_temp_path();
            self.kivi_admin().await?.snapshot(&key, &tmp).await?;
            tmp.persist(dir.join("queue.snapshot"))?;
        }
        publish(
            &dir.join("checkpoint.json"),
            &serde_json::to_vec(&Checkpoint {
                before,
                target: target.into(),
            })?,
        )
        .await
    }

    pub(in crate::message) async fn restore(
        &self,
        parent: &PackageRecord,
        target: &str,
    ) -> Result<()> {
        let key = id(parent);
        let item = self.inventory(&key).await?;
        if !item.postgres && !item.kividb {
            return Ok(());
        }
        let dir = self.dir(&key);
        let before = match fs::read(dir.join("checkpoint.json")).await {
            Ok(raw) => {
                let checkpoint: Checkpoint = serde_json::from_slice(&raw)?;
                ensure!(checkpoint.target == target, "resource checkpoint mismatch");
                checkpoint.before
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                anyhow::bail!("missing resource checkpoint")
            }
            Err(e) => return Err(e.into()),
        };
        if before.postgres {
            self.pg()?.restore(&key).await?;
        } else if item.postgres {
            self.pg()?.purge(&key).await?;
        }
        if item.kividb {
            let mut admin = self.kivi_admin().await?;
            if before.kividb {
                admin.restore(&key, &dir.join("queue.snapshot")).await?;
            } else {
                admin.clear(&key).await?;
            }
        }
        self.save(&key, before).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn identity_is_stable_and_scoped() {
        let key = identity("ab", "c");
        assert_eq!(key, identity("ab", "c"));
        assert_ne!(key, identity("a", "bc"));
        assert_ne!(key, identity("other", "c"));
        assert_ne!(key, identity("ab", "other"));
        assert_eq!(key.len(), 35);
    }
}
