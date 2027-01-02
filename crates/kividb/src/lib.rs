//! A single lazy KiviDB process. Only this crate knows the ACL vocabulary,
//! process ownership protocol, key layout and queue snapshot format.
mod acl;
mod client;
mod config;
mod server;
mod snapshots;
#[cfg(test)]
mod tests;
mod usage;

use anyhow::{Result, ensure};
use server::Server;
pub use snapshots::VerifiedSnapshot;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

enum Backend {
    Owned {
        root: PathBuf,
        credential: Arc<dyn Fn() -> Result<Zeroizing<Vec<u8>>> + Send + Sync>,
    },
    System {
        port: u16,
        password: Zeroizing<String>,
    },
}

pub struct Service {
    backend: Backend,
    process: Mutex<Option<Arc<Server>>>,
    closed: CancellationToken,
}

pub struct Access {
    pub port: u16,
    pub prefix: String,
    pub exited: CancellationToken,
}

fn validate(id: &str) -> Result<()> {
    ensure!(
        id.len() == 35
            && id.starts_with("pa_")
            && id[3..]
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
        "invalid KiviDB namespace"
    );
    Ok(())
}

impl Service {
    pub fn new(
        root: PathBuf,
        credential: impl Fn() -> Result<Zeroizing<Vec<u8>>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            backend: Backend::Owned {
                root,
                credential: Arc::new(credential),
            },
            process: Mutex::default(),
            closed: CancellationToken::new(),
        }
    }

    pub fn system(port: u16, password: Zeroizing<String>) -> Self {
        Self {
            backend: Backend::System { port, password },
            process: Mutex::default(),
            closed: CancellationToken::new(),
        }
    }

    async fn admin_key(&self) -> Result<Zeroizing<Vec<u8>>> {
        let Backend::Owned { credential, .. } = &self.backend else {
            anyhow::bail!("system KiviDB has no process key")
        };
        let read = Arc::clone(credential);
        tokio::task::spawn_blocking(move || read()).await?
    }

    pub async fn has_storage(&self) -> Result<bool> {
        match &self.backend {
            Backend::Owned { root, .. } => Ok(tokio::fs::try_exists(root.join("users.acl")).await?),
            Backend::System { .. } => {
                self.ensure_running().await?;
                Ok(true)
            }
        }
    }

    pub async fn recover(&mut self) -> Result<()> {
        let Backend::Owned { root, .. } = &self.backend else {
            return self.server().await?.admin().await?.retire_leases().await;
        };
        if tokio::fs::try_exists(root.join("owner.json")).await? {
            let key = self.admin_key().await?;
            Server::retire(root, &key).await?;
        }
        Ok(())
    }

    // Only process creation is serialized. No namespace operation runs under this lock.
    async fn server(&self) -> Result<Arc<Server>> {
        let mut slot = self.process.lock().await;
        ensure!(!self.closed.is_cancelled(), "apps.kividb_unavailable");
        if let Some(server) = slot.as_ref().filter(|s| !s.exited.is_cancelled()) {
            return Ok(Arc::clone(server));
        }
        let server = Arc::new(match &self.backend {
            Backend::Owned { root, .. } => {
                let key = self.admin_key().await?;
                Server::start(&std::env::current_exe()?, root, &key).await?
            }
            Backend::System { port, password } => Server::attach(*port, password.clone()).await?,
        });
        *slot = Some(Arc::clone(&server));
        Ok(server)
    }

    pub async fn stop(&self) {
        self.closed.cancel();
        let server = self.process.lock().await.take();
        if let Some(server) = server {
            server.stop().await;
        }
    }

    /// True for a responding process, false for a packaged, idle service.
    /// Never load or create an admin key, start a process or allocate storage.
    pub async fn probe(&self) -> Result<bool> {
        ensure!(!self.closed.is_cancelled(), "apps.kividb_unavailable");
        let current = self.process.lock().await.clone();
        if let Some(server) = current {
            ensure!(!server.exited.is_cancelled(), "apps.kividb_unavailable");
            let pong = server.admin().await?.command(&["PING"]).await?;
            ensure!(
                pong.as_deref() == Some(b"PONG".as_slice()),
                "apps.kividb_unavailable"
            );
            Ok(true)
        } else {
            Server::check_companion().await?;
            Ok(false)
        }
    }

    pub async fn ensure_running(&self) -> Result<()> {
        self.server().await?;
        Ok(())
    }

    pub async fn prepare(&self, id: &str, lua: bool) -> Result<()> {
        validate(id)?;
        self.server().await?.set_user(id, None, lua).await
    }

    pub async fn grant(&self, id: &str, password: &str, lua: bool) -> Result<Access> {
        validate(id)?;
        let server = self.server().await?;
        server.set_user(id, Some(password), lua).await?;
        Ok(Access {
            port: server.port,
            prefix: format!("app:{id}"),
            exited: server.exited.clone(),
        })
    }

    pub async fn revoke(&self, id: &str) -> Result<()> {
        validate(id)?;
        // Losing our monitor is not proof that an OS service or its ACLs
        // disappeared. Reconnect and require acknowledgement of the revoke.
        if matches!(&self.backend, Backend::System { .. }) {
            return self.server().await?.revoke(id).await;
        }
        let current = self.process.lock().await.clone();
        if let Some(server) = current.filter(|s| !s.exited.is_cancelled()) {
            server.revoke(id).await?;
        }
        Ok(())
    }

    pub async fn usage(&self, id: &str) -> Result<Option<i64>> {
        validate(id)?;
        let Some(server) = self
            .process
            .try_lock()
            .ok()
            .and_then(|s| s.clone())
            .filter(|s| !s.exited.is_cancelled())
        else {
            return Ok(None);
        };
        Ok(Some(server.admin().await?.usage(id).await?))
    }

    pub async fn purge(&self, id: &str) -> Result<()> {
        validate(id)?;
        // users.acl is regenerated at process startup. Losing that file says
        // nothing about the persisted keys, so check the data directory itself.
        if let Backend::Owned { root, .. } = &self.backend
            && !tokio::fs::try_exists(root).await?
        {
            return Ok(());
        }
        self.server().await?.admin().await?.clear(id).await
    }

    pub async fn checkpoint(&self, id: &str, path: &Path) -> Result<String> {
        validate(id)?;
        self.server().await?.admin().await?.snapshot(id, path).await
    }

    pub async fn restore(&self, snapshot: VerifiedSnapshot) -> Result<()> {
        self.server().await?.admin().await?.restore(snapshot).await
    }
}
