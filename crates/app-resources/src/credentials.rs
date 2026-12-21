use crate::{Installation, Manager};
use anyhow::{Context, Result, ensure};
use pioneer_app_contract::resources::Resources;
use pioneer_postgres::apps::APP_CONNECTIONS;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

/// Owned by one execution supervisor, outside the cancellable launch future.
/// A flag is set *before* dispatch, including when a server reply can be lost.
#[derive(Clone)]
pub struct Lease(Arc<Mutex<Grants>>);

struct Grants {
    manager: Arc<Manager>,
    app: Installation,
    postgres: bool,
    kividb: bool,
}

pub struct PostgresAccess {
    pub port: u16,
    pub password: Zeroizing<String>,
    pub max_connections: u32,
    pub pool_size: u32,
}

pub struct KiviAccess {
    pub port: u16,
    pub password: Zeroizing<String>,
    pub prefix: String,
    pub lua: bool,
    pub exited: CancellationToken,
}

/// No Debug or Serialize. Only the sandbox adapter builds the execution document.
pub struct Access {
    pub installation_id: String,
    pub postgres: Option<PostgresAccess>,
    pub kividb: Option<KiviAccess>,
}

fn password() -> Zeroizing<String> {
    Zeroizing::new(hex::encode(rand::random::<[u8; 32]>()))
}

impl Manager {
    pub fn lease(self: &Arc<Self>, app: Installation) -> Lease {
        Lease(Arc::new(Mutex::new(Grants {
            manager: Arc::clone(self),
            app,
            postgres: false,
            kividb: false,
        })))
    }
}

impl Lease {
    /// Used by the supervisor after cancellation or failure. A grant in
    /// flight cannot yet be ruled out, even before the server replies.
    pub fn needs_revoke(&self) -> bool {
        self.0.try_lock().map_or(true, |g| g.postgres || g.kividb)
    }

    pub async fn grant(&self, request: &Resources) -> Result<Access> {
        self.0.lock().await.grant(request).await
    }

    pub async fn revoke(&self) -> Result<()> {
        self.0.lock().await.revoke().await
    }
}

impl Grants {
    async fn grant(&mut self, request: &Resources) -> Result<Access> {
        ensure!(
            !self.postgres && !self.kividb,
            "apps.resource_cleanup_pending"
        );
        self.manager.ensure_open()?;
        self.manager
            .inventory(&self.app)
            .await?
            .context("apps.resource_inventory_missing")?
            .require(request)?;
        let result = self.issue(request).await;
        if result.is_err() {
            // The supervisor retries unconfirmed cleanup after any failure.
            self.revoke().await?;
        }
        result
    }

    async fn issue(&mut self, request: &Resources) -> Result<Access> {
        let id = self.app.key();
        let mut access = Access {
            installation_id: id.to_owned(),
            postgres: None,
            kividb: None,
        };
        if let Some(kv) = &request.kividb {
            ensure!(
                self.manager.kivi.has_storage().await?,
                "apps.kividb_storage_missing"
            );
            let password = password();
            self.kividb = true;
            let grant = self.manager.kivi.grant(id, &password, kv.lua).await?;
            access.kividb = Some(KiviAccess {
                port: grant.port,
                password,
                prefix: grant.prefix,
                lua: kv.lua,
                exited: grant.exited,
            });
        }
        if request.postgres.is_some() {
            let password = password();
            let pg = self.manager.pg()?;
            self.postgres = true;
            pg.login(id, &password).await?;
            access.postgres = Some(PostgresAccess {
                port: pg.port(),
                password,
                max_connections: APP_CONNECTIONS,
                pool_size: APP_CONNECTIONS / 2,
            });
        }
        Ok(access)
    }

    /// Never depend on an inventory read to revoke an already issued credential.
    async fn revoke(&mut self) -> Result<()> {
        let id = self.app.key();
        let pg = async {
            if self.postgres {
                self.manager.pg()?.revoke(id).await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        let kv = async {
            if self.kividb {
                self.manager.kivi.revoke(id).await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        let (pg, kv) = tokio::join!(pg, kv);
        self.postgres = pg.is_err();
        self.kividb = kv.is_err();
        pg.and(kv)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stop_retains_only_unconfirmed_grants_after_interruption() -> Result<()> {
        let home = tempfile::tempdir()?;
        let manager = Arc::new(Manager::new(home.path().to_owned(), None, || {
            panic!("idle service")
        }));
        let execution = manager.lease(Installation::new("workspace", "id"));
        let stop = execution.clone();
        assert!(!stop.needs_revoke());
        {
            let mut in_flight = execution.0.lock().await;
            assert!(stop.needs_revoke());
            // Model cancellation after dispatch and before either reply.
            in_flight.postgres = true;
            in_flight.kividb = true;
        }
        drop(execution);
        assert!(stop.revoke().await.is_err());
        assert!(stop.needs_revoke());
        let pending = stop.0.lock().await;
        assert!(pending.postgres);
        assert!(!pending.kividb);
        Ok(())
    }
}
