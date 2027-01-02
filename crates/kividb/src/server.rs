use crate::{client::Admin, config};
use anyhow::{Context, Result, ensure};
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};
use std::{
    net::Ipv4Addr,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    fs,
    io::AsyncWriteExt,
    time::{sleep, timeout},
};
use zeroize::Zeroizing;

#[derive(serde::Serialize, serde::Deserialize)]
struct Owner {
    port: u16,
    pid: u32,
    nonce: [u8; 32],
}

// A stale loopback endpoint must never receive the long-lived keystore key
// or a password that a replacement process will accept.
pub(super) fn process_password(key: &[u8], nonce: &[u8; 32]) -> Zeroizing<String> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts arbitrary key lengths");
    mac.update(b"pioneer.kividb.admin.v1\0");
    mac.update(nonce);
    Zeroizing::new(hex::encode(mac.finalize().into_bytes()))
}

async fn publish_owner(path: &Path, owner: Owner) -> Result<()> {
    let dir = path.parent().context("missing service root")?;
    let (file, name) = tempfile::NamedTempFile::new_in(dir)?.into_parts();
    let mut out = fs::File::from_std(file);
    out.write_all(&serde_json::to_vec(&owner)?).await?;
    out.flush().await?;
    out.sync_all().await?;
    drop(out);
    name.persist(path)?;
    #[cfg(unix)]
    fs::File::open(dir).await?.sync_all().await?;
    Ok(())
}

pub(super) struct Server {
    pub port: u16,
    password: Zeroizing<String>,
    pub exited: tokio_util::sync::CancellationToken,
    owner: tokio::task::JoinHandle<()>,
    owner_path: Option<std::path::PathBuf>,
}

impl Server {
    pub async fn retire(root: &Path, admin_key: &[u8]) -> Result<()> {
        let owner = root.join("owner.json");
        // A killed Gateway may have left a live child. Only an authenticated
        // server from this runtime can be retired. Never signal a recycled PID.
        match fs::read(&owner).await {
            Ok(raw) => {
                // Accept the original owner tuple for one recovery pass only.
                let (port, key, pid) = match serde_json::from_slice::<Owner>(&raw) {
                    Ok(owner) => (
                        owner.port,
                        process_password(admin_key, &owner.nonce),
                        owner.pid,
                    ),
                    Err(_) => {
                        let (port, key, pid): (u16, String, u32) = serde_json::from_slice(&raw)?;
                        (port, Zeroizing::new(key), pid)
                    }
                };
                if tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port))
                    .await
                    .is_ok()
                {
                    let mut old = Admin::open(port, &key).await?;
                    let info = old
                        .command(&["INFO", "server"])
                        .await?
                        .context("missing service identity")?;
                    let expected = format!("process_id:{pid}");
                    ensure!(
                        std::str::from_utf8(&info)?
                            .lines()
                            .any(|line| line == expected),
                        "stale service identity"
                    );
                    let _ = old.command(&["SHUTDOWN"]).await;
                    timeout(Duration::from_secs(15), async {
                        while tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port))
                            .await
                            .is_ok()
                        {
                            sleep(Duration::from_millis(100)).await
                        }
                    })
                    .await?;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        }
        fs::remove_file(owner).await?;
        Ok(())
    }
    pub async fn start(gateway: &Path, root: &Path, admin_key: &[u8]) -> Result<Self> {
        Self::launch(&Self::runtime(gateway)?, root, admin_key).await
    }

    fn runtime(gateway: &Path) -> Result<PathBuf> {
        Ok(pioneer_runtime_layout::companion_dir(gateway)?.join("kividb"))
    }

    fn program(runtime: &Path) -> PathBuf {
        runtime.join(format!("kividb{}", std::env::consts::EXE_SUFFIX))
    }

    pub(super) async fn check_companion() -> Result<()> {
        let runtime = Self::runtime(&std::env::current_exe()?)?;
        let file = fs::metadata(Self::program(&runtime)).await?;
        ensure!(file.is_file(), "apps.kividb_unavailable");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            ensure!(
                file.permissions().mode() & 0o111 != 0,
                "apps.kividb_unavailable"
            );
        }
        Ok(())
    }

    pub(super) async fn launch(runtime: &Path, root: &Path, admin_key: &[u8]) -> Result<Self> {
        let program = Self::program(runtime);
        ensure!(program.is_file(), "apps.kividb_unavailable");
        fs::create_dir_all(root).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(root, std::fs::Permissions::from_mode(0o700)).await?;
        }
        Self::retire(root, admin_key).await?;
        let nonce = rand::random();
        let password = process_password(admin_key, &nonce);
        let owner = root.join("owner.json");
        let port = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?
            .local_addr()?
            .port();
        // The ACL file contains the verifier. Gateway owns the administrator secret.
        let digest = hex::encode(Sha256::digest(password.as_bytes()));
        fs::write(
            root.join("users.acl"),
            format!("user default on #{digest} ~* &* +@all\n"),
        )
        .await?;
        let mut cmd = config::command(&program, root, port);
        let mut child = cmd.spawn().context("apps.kividb_unavailable")?;
        let pid = child.id().context("missing KiviDB process id")?;
        publish_owner(&owner, Owner { port, pid, nonce }).await?;
        timeout(Duration::from_secs(40), async {
            loop {
                ensure!(child.try_wait()?.is_none(), "apps.kividb_start_failed");
                if let Ok(mut admin) = Admin::open(port, &password).await {
                    ensure!(
                        admin.command(&["EVAL", "return 1", "0"]).await?.as_deref()
                            == Some(&b"1"[..]),
                        "apps.kividb_lua_required"
                    );
                    return Ok::<(), anyhow::Error>(());
                }
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await??;
        let exited = tokio_util::sync::CancellationToken::new();
        let signal = exited.clone().drop_guard();
        let task = tokio::spawn(async move {
            let _signal = signal;
            let _ = child.wait().await;
        });
        Ok(Self {
            port,
            password,
            exited,
            owner: task,
            owner_path: Some(owner),
        })
    }
    pub async fn attach(port: u16, password: Zeroizing<String>) -> Result<Self> {
        let mut admin = Admin::open(port, &password).await?;
        ensure!(
            admin.command(&["EVAL", "return 1", "0"]).await?.as_deref() == Some(&b"1"[..]),
            "apps.kividb_lua_required"
        );
        let exited = tokio_util::sync::CancellationToken::new();
        let signal = exited.clone().drop_guard();
        let owner = tokio::spawn(async move {
            let _signal = signal;
            admin.wait_closed().await;
        });
        Ok(Self {
            port,
            password,
            exited,
            owner,
            owner_path: None,
        })
    }
    pub async fn admin(&self) -> Result<Admin> {
        Admin::open(self.port, &self.password).await
    }
    pub async fn stop(&self) {
        let Some(owner_path) = &self.owner_path else {
            self.owner.abort();
            self.exited.cancel();
            return;
        };
        if let Ok(mut admin) = self.admin().await {
            let _ = admin.command(&["SHUTDOWN"]).await;
        }
        if timeout(Duration::from_secs(15), self.exited.cancelled())
            .await
            .is_err()
        {
            self.owner.abort();
            self.exited.cancelled().await;
        }
        let _ = fs::remove_file(owner_path).await;
    }
}
// No detached server on early Gateway teardown. The owner holds a kill-on-drop child.
impl Drop for Server {
    fn drop(&mut self) {
        self.owner.abort();
    }
}
