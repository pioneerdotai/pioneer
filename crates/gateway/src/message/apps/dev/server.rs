//! Gateway-local Dev App processes. Only an owned child handle can be
//! terminated. A registration, PID or listening socket is never ownership.
use anyhow::{Context, Result, ensure};
use pioneer_protocol::app_development::Start;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io::Write,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    sync::Mutex,
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

const RECORD_BYTES: usize = 2048;
const RECORDS: usize = 128;
const PAGE: usize = 8;

#[derive(Default)]
struct Output {
    next: u64,
    lines: VecDeque<(u64, &'static str, String)>,
    exit: Option<(&'static str, Option<i32>)>,
}
type Shared = Arc<StdMutex<Output>>;

impl Output {
    fn push(&mut self, channel: &'static str, bytes: &[u8]) {
        for chunk in bytes.chunks(RECORD_BYTES) {
            if self.lines.len() == RECORDS {
                self.lines.pop_front();
            }
            self.next += 1;
            self.lines.push_back((
                self.next,
                channel,
                String::from_utf8_lossy(chunk).into_owned(),
            ));
        }
    }
    fn page(&self, after: u64) -> Value {
        let lines = self
            .lines
            .iter()
            .filter(|entry| entry.0 > after)
            .take(PAGE)
            .collect::<Vec<_>>();
        let next = lines.last().map_or(after, |entry| entry.0);
        json!({"entries":lines.iter().map(|(cursor,stream,text)|json!({"cursor":cursor,"stream":stream,"text":text})).collect::<Vec<_>>(),
        "next_after":next,"more":next<self.next,"truncated":self.lines.front().is_some_and(|v|v.0>after.saturating_add(1))})
    }
}

// Keep a possible prefix between reads, including reads split in the middle
// of a credential. Never put raw credentials in the shared scrollback.
pub(in crate::message::apps) fn redact(
    pending: &mut Vec<u8>,
    secrets: &[String],
    eof: bool,
) -> Vec<u8> {
    let mut clean = Vec::new();
    let mut at = 0;
    while at < pending.len() {
        let tail = &pending[at..];
        if let Some(secret) = secrets.iter().find(|s| tail.starts_with(s.as_bytes())) {
            clean.extend_from_slice(b"[redacted]");
            at += secret.len();
        } else if secrets.iter().any(|s| s.as_bytes().starts_with(tail)) {
            if eof {
                clean.extend_from_slice(b"[redacted]");
                at = pending.len();
            }
            break;
        } else {
            clean.push(pending[at]);
            at += 1;
        }
    }
    pending.drain(..at);
    clean
}

async fn capture(
    mut pipe: impl AsyncRead + Unpin,
    channel: &'static str,
    out: Shared,
    secrets: &[String],
) {
    let mut buffer = [0; 4096];
    let mut pending = Vec::new();
    loop {
        let n = pipe.read(&mut buffer).await.unwrap_or_default();
        pending.extend_from_slice(&buffer[..n]);
        let safe = redact(&mut pending, secrets, n == 0);
        out.lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(channel, &safe);
        if n == 0 {
            break;
        }
    }
}

struct Run {
    guest: Option<(String, String)>,
    id: String,
    request: String,
    digest: String,
    address: SocketAddr,
    cancel: CancellationToken,
    task: JoinHandle<()>,
    output: Shared,
}
impl Run {
    fn status(&self) -> Value {
        let out = self.output.lock().unwrap_or_else(|p| p.into_inner());
        let (state, code) = out.exit.unwrap_or(if self.task.is_finished() {
            ("failed", None)
        } else {
            ("running", None)
        });
        json!({"managed":true,"run_id":self.id,"state":state,"exit_code":code,"last_cursor":out.next})
    }
    async fn stop(&mut self) {
        if !self.task.is_finished() {
            self.cancel.cancel();
            if tokio::time::timeout(
                Duration::from_secs(if self.guest.is_some() { 12 } else { 5 }),
                &mut self.task,
            )
            .await
            .is_err()
            {
                // KillOnDrop and the group/job wrapper still own the child.
                self.task.abort();
                let _ = (&mut self.task).await;
            }
        }
    }
}
impl Drop for Run {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[derive(Default)]
pub(in crate::message) struct Servers {
    handles: Mutex<BTreeMap<String, Arc<Mutex<Run>>>>,
}

// Revocation also runs on task abort and failed process setup.
struct ExitGuard(Option<Box<dyn FnOnce() + Send + Sync>>);
impl Drop for ExitGuard {
    fn drop(&mut self) {
        if let Some(callback) = self.0.take() {
            callback();
        }
    }
}

pub(in crate::message::apps) struct Launch<'a> {
    pub handler: Option<&'a crate::message::apps::tools::AppsHandler>,
    pub source: &'a super::DevSource,
    pub data: &'a Path,
    pub args: &'a Start,
    pub previous: Option<&'a str>,
    pub bootstrap: Value,
    pub admission: std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>>,
    pub on_start: Box<dyn FnOnce(&str) + Send + Sync>,
    pub on_exit: Box<dyn FnOnce() + Send + Sync>,
}

fn command(root: &Path, a: &Start) -> Result<Command> {
    ensure!(
        !a.request_id.trim().is_empty()
            && a.request_id.len() <= 128
            && !a.program.trim().is_empty()
            && a.args.len() <= 512
            && a.env.len() <= 128
            && serde_json::to_vec(a)?.len() <= 65536,
        "apps.dev_invalid_command"
    );
    let relative = Path::new(a.cwd.as_deref().unwrap_or("."));
    ensure!(!relative.is_absolute(), "apps.dev_invalid_cwd");
    let cwd = root
        .join(relative)
        .canonicalize()
        .context("apps.dev_invalid_cwd")?;
    ensure!(
        cwd.starts_with(root) && cwd.is_dir(),
        "apps.dev_invalid_cwd"
    );
    let mut cmd = Command::new(&a.program);
    cmd.current_dir(cwd)
        .args(&a.args)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // Do not inherit Gateway service tokens, database URLs or provider keys.
    for name in [
        "PATH",
        "HOME",
        "USER",
        "LANG",
        "LC_ALL",
        "TMPDIR",
        "TMP",
        "TEMP",
        "USERPROFILE",
        "SystemRoot",
        "COMSPEC",
        "PATHEXT",
        "APPDATA",
        "LOCALAPPDATA",
    ] {
        if let Some(value) = std::env::var_os(name) {
            cmd.env(name, value);
        }
    }
    let mut seen = BTreeSet::new();
    for var in &a.env {
        let key = var.name.to_ascii_uppercase();
        ensure!(
            !key.is_empty()
                && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                && !key.starts_with("PIONEER_")
                && key != "APP_DATA"
                && seen.insert(key),
            "apps.dev_invalid_env"
        );
        cmd.env(&var.name, &var.value);
    }
    Ok(cmd)
}

impl Servers {
    pub(super) async fn guest_credentials(
        &self,
        id: &str,
    ) -> Option<(String, String, String, std::net::SocketAddr)> {
        let handle = self.handle(id).await?;
        let run = handle.lock().await;
        if run.task.is_finished() {
            None
        } else {
            run.guest
                .clone()
                .map(|(host, proxy)| (host, proxy, run.id.clone(), run.address))
        }
    }
    async fn handle(&self, id: &str) -> Option<Arc<Mutex<Run>>> {
        self.handles.lock().await.get(id).cloned()
    }
    pub(super) async fn inactive(&self, id: &str) -> bool {
        let Some(handle) = self.handle(id).await else {
            return false;
        };
        let run = handle.lock().await;
        run.cancel.is_cancelled() || run.task.is_finished()
    }
    pub(in crate::message::apps) async fn status(&self, id: &str) -> Value {
        if let Some(handle) = self.handle(id).await {
            return handle.lock().await.status();
        }
        json!({"managed":false,"state":"unmanaged"})
    }
    pub(in crate::message::apps) async fn logs(
        &self,
        id: &str,
        run_id: &str,
        after: u64,
    ) -> Result<Value> {
        let handle = self.handle(id).await.context("apps.dev_not_managed")?;
        let run = handle.lock().await;
        ensure!(run.id == run_id, "apps.dev_run_changed");
        let mut page = run
            .output
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .page(after);
        page["process"] = run.status();
        page["app_id"] = json!(id);
        Ok(page)
    }
    pub(in crate::message::apps) async fn stop(&self, id: &str, run_id: &str) -> Result<Value> {
        let handle = self.handle(id).await.context("apps.dev_not_managed")?;
        let mut run = handle.lock().await;
        ensure!(run.id == run_id, "apps.dev_run_changed");
        run.stop().await;
        Ok(run.status())
    }
    pub(in crate::message) async fn forget(&self, id: &str) {
        let previous = self.handles.lock().await.remove(id);
        if let Some(handle) = previous {
            handle.lock().await.stop().await;
        }
    }
    pub(super) async fn ids(&self) -> Vec<String> {
        self.handles.lock().await.keys().cloned().collect()
    }
    pub(super) async fn reconcile(&self, observed: Vec<String>, seen: &BTreeSet<String>) {
        for id in observed {
            if !seen.contains(&id) {
                self.forget(&id).await;
            }
        }
    }
    // Caller holds both the per-registration mutation lock and the origin
    // lock. No database transaction or global process map guard spans a wait.
    pub(in crate::message::apps) async fn launch(&self, input: Launch<'_>) -> Result<Value> {
        let Launch {
            source,
            handler,
            data,
            args,
            previous,
            bootstrap,
            admission,
            on_start,
            on_exit,
        } = input;
        let id = &args.app_id;
        let addr = source.address()?;
        let digest = hex::encode(Sha256::digest(serde_json::to_vec(&(args, previous))?));
        let cmd = if source.managed() {
            None
        } else {
            Some(command(&source.project, args)?)
        };
        let old = self.handle(id).await;
        if let Some(handle) = &old {
            let mut run = handle.lock().await;
            if run.request == args.request_id {
                ensure!(run.digest == digest, "apps.request_conflict");
                return Ok(run.status());
            }
            if let Some(previous) = previous {
                ensure!(run.id == previous, "apps.dev_run_changed");
                run.stop().await;
            } else {
                ensure!(run.task.is_finished(), "apps.dev_already_running");
            }
        } else {
            ensure!(previous.is_none(), "apps.dev_not_managed");
        }
        if !source.managed() {
            let handles = self
                .handles
                .lock()
                .await
                .values()
                .cloned()
                .collect::<Vec<_>>();
            for handle in handles {
                let run = handle.lock().await;
                ensure!(
                    run.address != addr || run.task.is_finished(),
                    "apps.dev_port_in_use"
                );
            }
            // Never attach ownership to an existing listener.
            drop(
                tokio::net::TcpListener::bind(addr)
                    .await
                    .context("apps.dev_port_in_use")?,
            );
        }
        let secrets = ["host_api", "ui_proxy"]
            .iter()
            .map(|key| {
                bootstrap[*key]["credential"]
                    .as_str()
                    .filter(|s| s.len() == 64)
                    .map(str::to_owned)
                    .context("apps.dev_credentials_missing")
            })
            .collect::<Result<Vec<_>>>()?;
        if source.managed() {
            #[cfg(all(target_os = "macos", target_arch = "x86_64"))]
            anyhow::bail!("apps.unavailable");
            #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
            {
                admission.await?;
                let cancel = CancellationToken::new();
                let output = Shared::default();
                let out = output.clone();
                let guard = ExitGuard(Some(on_exit));
                on_start(&secrets[0]);
                let run_id = bootstrap["execution_id"]
                    .as_str()
                    .context("apps.dev_unavailable")?
                    .to_owned();
                let guest = Some((secrets[0].clone(), secrets[1].clone()));
                let mut pending = [Vec::new(), Vec::new()];
                let listener =
                    tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
                let addr = listener.local_addr()?;
                let task = crate::message::apps::tools::environment::launch_dev(
                    listener,
                    handler.context("apps.unavailable")?,
                    source,
                    args,
                    bootstrap,
                    cancel.clone(),
                    move |channel, bytes| {
                        let buf = &mut pending[usize::from(channel == "stderr")];
                        buf.extend_from_slice(bytes);
                        let safe = redact(buf, &secrets, bytes.is_empty());
                        out.lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .push(channel, &safe);
                    },
                    {
                        let out = output.clone();
                        move |state, code| {
                            drop(guard);
                            out.lock().unwrap_or_else(|p| p.into_inner()).exit =
                                Some((state, code));
                        }
                    },
                )
                .await?;
                let run = Run {
                    guest,
                    id: run_id,
                    request: args.request_id.clone(),
                    digest,
                    address: addr,
                    cancel,
                    task,
                    output,
                };
                let status = run.status();
                self.handles
                    .lock()
                    .await
                    .insert(id.clone(), Arc::new(Mutex::new(run)));
                return Ok(status);
            }
        }
        let mut cmd = cmd.context("apps.dev_invalid_command")?;
        let data = PathBuf::from(data);
        let (file, state) = tokio::task::spawn_blocking(move || -> Result<_> {
            let state = data.join("dev-state");
            std::fs::create_dir_all(&state)?;
            ensure!(
                state.symlink_metadata()?.is_dir(),
                "apps.dev_invalid_storage"
            );
            let mut file = tempfile::Builder::new()
                .prefix(".dev-bootstrap-")
                .tempfile_in(&data)?;
            file.write_all(&serde_json::to_vec(&bootstrap)?)?;
            file.flush()?;
            Ok((file, state))
        })
        .await?
        .context("apps.dev_invalid_storage")?;
        cmd.env("PIONEER_BOOTSTRAP", file.path())
            .env("APP_DATA", state)
            .env("PIONEER_DEV_URL", &source.url)
            .env("PIONEER_DEV_PORT", addr.port().to_string());
        // A completed run revokes its Host API scope. Restore it only
        // after a previous child has shut down and before the next exec.
        admission.await?;
        let revocation = ExitGuard(Some(on_exit));
        on_start(&secrets[0]);
        let mut child = crate::owned_process::owned_process(cmd)
            .spawn()
            .context("apps.dev_spawn_failed")?;
        let stdout = child.stdout().take().context("apps.dev_spawn_failed")?;
        let stderr = child.stderr().take().context("apps.dev_spawn_failed")?;
        let mut observation = pioneer_observability::resources::ChildRegistration::register(
            child.id(),
            pioneer_observability::resources::ChildRole::Shell,
            None,
        );
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let output = Shared::default();
        let out = output.clone();
        let task = tokio::spawn(async move {
            let _bootstrap = file;
            let capture_both = async {
                tokio::join!(
                    capture(stdout, "stdout", out.clone(), &secrets),
                    capture(stderr, "stderr", out.clone(), &secrets)
                );
            };
            tokio::pin!(capture_both);
            let mut drained = false;
            let status = loop {
                tokio::select! {
                    _=stop.cancelled()=>{
                        let _=child.start_kill();
                        break child.wait().await;
                    }
                    status=child.wait()=>break status,
                    _=&mut capture_both,if !drained=>drained=true,
                }
            };
            if !drained {
                let _ = tokio::time::timeout(Duration::from_secs(1), capture_both).await;
            }
            let success = status.as_ref().is_ok_and(|s| s.success());
            observation.exited(success);
            drop(revocation);
            let state = if stop.is_cancelled() {
                "stopped"
            } else if success {
                "exited"
            } else {
                "failed"
            };
            out.lock().unwrap_or_else(|p| p.into_inner()).exit =
                Some((state, status.ok().and_then(|s| s.code())));
        });
        let run = Run {
            guest: None,
            id: pioneer_protocol::generate_id(21),
            request: args.request_id.clone(),
            digest,
            address: addr,
            cancel,
            task,
            output,
        };
        let status = run.status();
        self.handles
            .lock()
            .await
            .insert(id.clone(), Arc::new(Mutex::new(run)));
        Ok(status)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redaction_survives_every_read_boundary_and_bounds_history() {
        let secret = "ab".repeat(32);
        let keys = std::slice::from_ref(&secret);
        for cut in 0..=secret.len() {
            let mut pending = format!("before{}", &secret[..cut]).into_bytes();
            let mut bytes = redact(&mut pending, keys, false);
            pending.extend_from_slice(secret[cut..].as_bytes());
            pending.extend_from_slice(b" after!");
            bytes.extend(redact(&mut pending, keys, true));
            assert_eq!(bytes, b"before[redacted] after!");
            assert!(pending.is_empty());
        }
        let mut output = Output::default();
        output.push("stderr", &vec![b'x'; (RECORDS + 1) * RECORD_BYTES]);
        let first = output.page(0);
        assert_eq!(first["truncated"], true);
        assert_eq!(first["entries"][0]["cursor"], 2);
        assert_eq!(first["entries"].as_array().unwrap().len(), PAGE);
        let next = output.page(first["next_after"].as_u64().unwrap());
        assert_eq!(next["entries"][0]["cursor"], PAGE + 2);
        assert_eq!(next["truncated"], false);
    }

    #[test]
    fn rejects_bootstrap_overrides_and_cwd_escape() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        for name in [
            "pioneer_bootstrap",
            "PIONEER_DEV_URL",
            "app_data",
            "B=A",
            "",
        ] {
            let args: Start = serde_json::from_value(
                json!({"program":"server","request_id":"a","app_id":"app","env":[{"name":name,"value":"x"}]}),
            )?;
            assert!(command(&root, &args).is_err());
        }
        let args: Start = serde_json::from_value(
            json!({"program":"server","request_id":"a","app_id":"app","cwd":".."}),
        )?;
        assert!(command(&root, &args).is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn only_owned_runs_can_stop_and_restart_and_credentials_stay_private() -> Result<()> {
        use pioneer_protocol::{AuthSessionId, DeviceId, GatewayId, PrincipalId};
        let servers = Servers::default();
        let data = tempfile::tempdir()?;
        let project = tempfile::tempdir()?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let source = super::super::DevSource {
            project: project.path().canonicalize()?,
            url: format!("http://{}", listener.local_addr()?),
            copy: None,
            gateway: GatewayId::new("G00000000000000000000")?,
            principal: PrincipalId::new("P00000000000000000000")?,
            device: DeviceId::new("D00000000000000000000")?,
            session: AuthSessionId::new("S00000000000000000000")?,
        };
        let secret = "a".repeat(64);
        let input = |args, previous| Launch {
            source: &source,
            handler: None,
            data: data.path(),
            args,
            previous,
            bootstrap: json!({"host_api":{"credential":secret},"ui_proxy":{"credential":"b".repeat(64)}}),
            admission: Box::pin(async { Ok(()) }),
            on_start: Box::new(|_| {}),
            on_exit: Box::new(|| {}),
        };
        let start: Start = serde_json::from_value(
            json!({"app_id":"app","request_id":"one","program":"/bin/sh","args":["-c",r#"cat "$PIONEER_BOOTSTRAP"; echo message >&2; exec sleep 30"#]}),
        )?;
        let next: Start = serde_json::from_value(
            json!({"app_id":"app","request_id":"two","program":"/bin/sh","args":["-c","exit 17"]}),
        )?;
        let failure = servers.launch(input(&start, None)).await.unwrap_err();
        assert_eq!(failure.to_string(), "apps.dev_port_in_use");
        assert!(servers.stop("app", "unknown").await.is_err());
        servers.forget("app").await;
        assert!(listener.local_addr().is_ok());
        drop(listener);
        let first = servers.launch(input(&start, None)).await?;
        let run = first["run_id"].as_str().unwrap();
        assert_eq!(servers.launch(input(&start, None)).await?["run_id"], run);
        assert!(servers.stop("app", "stale").await.is_err());
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let logs = servers.logs("app", run, 0).await.unwrap().to_string();
                assert!(!logs.contains(&secret));
                if logs.contains("[redacted]") && logs.contains("message") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        let replaced = servers.launch(input(&next, Some(run))).await?;
        assert_ne!(replaced["run_id"], run);
        assert!(servers.stop("app", run).await.is_err());
        tokio::time::timeout(Duration::from_secs(10), async {
            while !servers.inactive("app").await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        let state = servers.status("app").await;
        assert_eq!(state["state"], "failed");
        assert_eq!(state["exit_code"], 17);
        assert_eq!(
            servers.launch(input(&next, Some(run))).await?["run_id"],
            replaced["run_id"]
        );
        servers.forget("app").await;
        assert!(servers.ids().await.is_empty());
        assert_eq!(std::fs::read_dir(data.path())?.count(), 1);
        assert_eq!(std::fs::read_dir(project.path())?.count(), 0);
        Ok(())
    }
}
