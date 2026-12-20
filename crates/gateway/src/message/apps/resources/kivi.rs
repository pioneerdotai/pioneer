use super::{secret, wire::Admin};
use anyhow::{Context, Result, bail, ensure};
use sha2::{Digest, Sha256};
use std::{net::Ipv4Addr, path::Path, process::Stdio, time::Duration};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    time::{sleep, timeout},
};

pub(super) struct Kivi {
    pub port: u16,
    password: String,
    pub exited: tokio_util::sync::CancellationToken,
    owner: tokio::task::JoinHandle<()>,
    owner_path: std::path::PathBuf,
}

impl Kivi {
    pub async fn retire(root: &Path) -> Result<()> {
        let owner = root.join("owner.json");
        // A killed Gateway may have left a live child. Only an authenticated
        // server from this runtime can be retired. Never signal a recycled PID.
        match fs::read(&owner).await {
            Ok(raw) => {
                let (port, key, pid): (u16, String, u32) = serde_json::from_slice(&raw)?;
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
    pub async fn start(gateway: &Path, root: &Path) -> Result<Self> {
        let runtime = pioneer_runtime_layout::companion_dir(gateway)?.join("kividb");
        Self::launch(&runtime, root).await
    }

    async fn launch(runtime: &Path, root: &Path) -> Result<Self> {
        let program = runtime.join(format!("kividb{}", std::env::consts::EXE_SUFFIX));
        ensure!(program.is_file(), "apps.kividb_unavailable");
        fs::create_dir_all(root).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(root, std::fs::Permissions::from_mode(0o700)).await?;
        }
        Self::retire(root).await?;
        let owner = root.join("owner.json");
        let port = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?
            .local_addr()?
            .port();
        let password = secret();
        // Persist only the administrator. Every App lease is deliberately volatile.
        let digest = hex::encode(Sha256::digest(password.as_bytes()));
        fs::write(
            root.join("users.acl"),
            format!("user default on #{digest} ~* &* +@all\n"),
        )
        .await?;
        let mut cmd = Command::new(program);
        cmd.current_dir(root)
            .env_clear()
            .args([
                "--bind",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--threads",
                "2",
                "--dir",
                ".",
                "--aclfile",
                "users.acl",
                "--aof",
                "--maxmemory",
                "256mb",
                "--maxmemory-policy",
                "noeviction",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        #[cfg(windows)]
        if let Some(systemroot) = std::env::var_os("SystemRoot") {
            cmd.env("SystemRoot", systemroot);
        }
        let mut child = cmd.spawn().context("apps.kividb_unavailable")?;
        let pid = child.id().context("missing KiviDB process id")?;
        super::publish(&owner, &serde_json::to_vec(&(port, &password, pid))?).await?;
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
            owner_path: owner,
        })
    }
    pub async fn admin(&self) -> Result<Admin> {
        Admin::open(self.port, &self.password).await
    }
    pub async fn stop(mut self) {
        if let Ok(mut admin) = self.admin().await {
            let _ = admin.command(&["SHUTDOWN"]).await;
        }
        if timeout(Duration::from_secs(15), &mut self.owner)
            .await
            .is_err()
        {
            self.owner.abort();
            let _ = (&mut self.owner).await;
        }
        let _ = fs::remove_file(&self.owner_path).await;
    }
    pub async fn set_user(&self, id: &str, pass: Option<&str>, lua: bool) -> Result<()> {
        let mut admin = self.admin().await?;
        // DELUSER also disconnects clients authenticated with a previous lease.
        admin.command(&["ACL", "DELUSER", id]).await?;
        let key = format!("~app:{id}:*");
        let channel = format!("&app:{id}:*");
        let password =
            pass.map(|pass| format!("#{}", hex::encode(Sha256::digest(pass.as_bytes()))));
        let mut rules = vec![
            "ACL",
            "SETUSER",
            id,
            "reset",
            if password.is_some() { "on" } else { "off" },
            &key,
            &channel,
            "+@read",
            "+@write",
            "+@transaction",
            "+@pubsub",
            "+@blocking",
            "-@dangerous",
            "-@admin",
            "-@scripting",
            "-keys",
            "-scan",
            "-randomkey",
            "-pubsub",
            "-dbsize",
            "-select",
            "-move",
            "-copy",
            "-sort",
            "-sort_ro",
            "+ping",
            "+echo",
            "+hello",
            "+info",
            "+client|setname",
            "+client|setinfo",
        ];
        if let Some(hash) = &password {
            rules.push(hash.as_str());
        }
        if lua {
            rules.extend(["+eval", "+evalsha", "+script|load", "+script|exists"]);
        }
        admin.command(&rules).await?;
        Ok(())
    }
}

fn now_ms() -> Result<u64> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as u64)
}

impl Admin {
    pub async fn usage(&mut self, id: &str) -> Result<i64> {
        let mut cursor = 0;
        let mut bytes = 0i64;
        let mut seen = std::collections::HashSet::new();
        loop {
            let (next, keys) = self.scan(cursor, &format!("app:{id}")).await?;
            for key in keys {
                if seen.insert(Sha256::digest(&key))
                    && let Some(size) = self.binary(&[b"MEMORY", b"USAGE", &key]).await?
                {
                    bytes = bytes.saturating_add(String::from_utf8(size)?.parse()?);
                }
            }
            if next == 0 {
                return Ok(bytes);
            }
            cursor = next;
        }
    }

    pub async fn clear(&mut self, id: &str) -> Result<()> {
        self.command(&["ACL", "DELUSER", id]).await?;
        // Repeat until a full scan saw no keys. The stopped tenant has no writer.
        loop {
            let mut cursor = 0;
            let mut removed = false;
            loop {
                let (next, keys) = self.scan(cursor, &format!("app:{id}")).await?;
                for key in keys {
                    self.binary(&[b"DEL", &key]).await?;
                    removed = true;
                }
                if next == 0 {
                    break;
                }
                cursor = next;
            }
            if !removed {
                return Ok(());
            }
        }
    }

    pub async fn snapshot(&mut self, id: &str, path: &Path) -> Result<()> {
        self.command(&["ACL", "DELUSER", id]).await?;
        let mut out = fs::File::create(path).await?;
        out.write_all(b"PKV1").await?;
        let mut cursor = 0;
        loop {
            let (next, keys) = self.scan(cursor, &format!("app:{id}")).await?;
            for key in keys {
                let Some(payload) = self.binary(&[b"DUMP", &key]).await? else {
                    continue;
                };
                let start = now_ms()?;
                let ttl = String::from_utf8(
                    self.binary(&[b"PTTL", &key])
                        .await?
                        .context("missing ttl")?,
                )?
                .parse::<i64>()?;
                if ttl == -2 {
                    continue;
                }
                let expiry = if ttl < 0 {
                    0
                } else {
                    start.saturating_add(ttl as u64)
                };
                out.write_u32(key.len() as u32).await?;
                out.write_u32(payload.len() as u32).await?;
                out.write_u64(expiry).await?;
                out.write_all(&key).await?;
                out.write_all(&payload).await?;
            }
            if next == 0 {
                break;
            }
            cursor = next;
        }
        out.write_u32(0).await?;
        out.flush().await?;
        out.sync_all().await?;
        Ok(())
    }

    pub async fn restore(&mut self, id: &str, path: &Path) -> Result<()> {
        let mut file = fs::File::open(path).await?;
        let mut header = [0; 4];
        file.read_exact(&mut header).await?;
        ensure!(&header == b"PKV1", "invalid queue checkpoint");
        self.clear(id).await?;
        loop {
            let n = file.read_u32().await? as usize;
            if n == 0 {
                return Ok(());
            }
            let size = file.read_u32().await? as usize;
            ensure!(
                n <= 64 * 1024 * 1024 && size <= 64 * 1024 * 1024,
                "oversized queue checkpoint entry"
            );
            let expiry = file.read_u64().await?;
            let mut key = vec![0; n];
            let mut payload = vec![0; size];
            file.read_exact(&mut key).await?;
            file.read_exact(&mut payload).await?;
            if !key.starts_with(format!("app:{id}:").as_bytes()) {
                bail!("invalid queue namespace")
            }
            let now = now_ms()?;
            if expiry != 0 && expiry <= now {
                continue;
            }
            self.binary(&[
                b"RESTORE",
                &key,
                expiry.saturating_sub(now).to_string().as_bytes(),
                &payload,
                b"REPLACE",
            ])
            .await?;
        }
    }
}

// No detached server on early Gateway teardown. The owner holds a kill-on-drop child.
impl Drop for Kivi {
    fn drop(&mut self) {
        self.owner.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    #[ignore = "requires PIONEER_TEST_KIVIDB_RUNTIME pointing at the KiviDB runtime directory"]
    async fn two_installations_survive_queue_rollback_and_revoke() -> Result<()> {
        let root = tempfile::tempdir()?;
        let runtime =
            std::env::var_os("PIONEER_TEST_KIVIDB_RUNTIME").context("missing KiviDB runtime")?;
        let server = Kivi::launch(Path::new(&runtime), root.path()).await?;
        let a = "pa_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let b = "pa_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let pass = secret();
        server.set_user(a, Some(&pass), true).await?;
        server.set_user(b, Some(&secret()), false).await?;
        let mut user = server.admin().await?;
        user.command(&["AUTH", a, &pass]).await?;
        let key = format!("app:{a}:jobs");
        let other = format!("app:{b}:jobs");
        user.command(&["SET", &key, "ok"]).await?;
        assert!(user.command(&["GET", &other]).await.is_err());
        assert!(user.command(&["PUBLISH", &other, "event"]).await.is_err());
        assert!(user.command(&["FLUSHDB"]).await.is_err());
        assert!(user.command(&["ACL", "LIST"]).await.is_err());
        let mut admin = server.admin().await?;
        admin.command(&["SET", &other, "untouched"]).await?;
        let backup = root.path().join("checkpoint");
        admin.snapshot(a, &backup).await?;
        assert!(user.command(&["GET", &key]).await.is_err());
        admin.command(&["SET", &key, "changed"]).await?;
        admin.restore(a, &backup).await?;
        admin.restore(a, &backup).await?;
        assert_eq!(admin.command(&["GET", &key]).await?, Some(b"ok".to_vec()));
        admin.clear(a).await?;
        assert_eq!(admin.command(&["GET", &key]).await?, None);
        assert_eq!(
            admin.command(&["GET", &other]).await?,
            Some(b"untouched".to_vec())
        );
        server.stop().await;
        Ok(())
    }
}
