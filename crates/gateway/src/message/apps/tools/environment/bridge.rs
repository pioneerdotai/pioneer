//! One authenticated Host API ingress per VM. UI traffic goes the other way,
//! over a private exec stream. No guest port is published to the LAN.
use super::*;
use crate::message::apps::dev::{DevCopy, DevSource};
use microsandbox::ExecEvent;
use std::{path::Path, sync::Mutex as Sync};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
#[derive(Default)]
pub(super) struct Routes(Sync<BTreeMap<String, (u16, CancellationToken, String)>>);

struct Route(Arc<Machine>, String);
impl Drop for Route {
    fn drop(&mut self) {
        if let Some((_, stop, _)) = self
            .0
            .routes
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.1)
        {
            stop.cancel();
        }
    }
}
impl Routes {
    pub(super) fn secrets(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .flat_map(|(key, (_, _, proxy))| [key.clone(), proxy.clone()])
            .collect()
    }
    pub(super) fn active(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .any(|(_, stop, _)| !stop.is_cancelled())
    }
}
async fn headers(socket: &mut TcpStream) -> Result<(String, Vec<u8>)> {
    let mut b = Vec::new();
    loop {
        ensure!(b.len() < 32768, "apps.project_limit");
        let n = socket.read_buf(&mut b).await?;
        ensure!(n > 0, "apps.dev_unavailable");
        if let Some(end) = b.windows(4).position(|w| w == b"\r\n\r\n") {
            return Ok((
                std::str::from_utf8(&b[..end])?.into(),
                b[end + 4..].to_vec(),
            ));
        }
    }
}
fn field<'a>(request: &'a str, key: &str) -> Option<&'a str> {
    request
        .lines()
        .skip(1)
        .filter_map(|l| l.split_once(':'))
        .find_map(|(k, v)| k.eq_ignore_ascii_case(key).then(|| v.trim()))
}
async fn host(m: Arc<Machine>, mut peer: TcpStream) -> Result<()> {
    let (head, body) = tokio::time::timeout(Duration::from_secs(5), headers(&mut peer)).await??;
    let key = field(&head, "authorization")
        .and_then(|s| s.strip_prefix("Bearer "))
        .context("apps.unavailable")?;
    let (port, stop, _) = m
        .routes
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(key)
        .cloned()
        .context("apps.unavailable")?;
    ensure!(
        !stop.is_cancelled() && field(&head, "origin").is_none(),
        "apps.unavailable"
    );
    let mut upstream = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)).await?;
    let common = format!("Host: 127.0.0.1:{port}\r\nAuthorization: Bearer {key}\r\n");
    let transfer = async {
        match head.lines().next() {
            Some("GET /apps/host HTTP/1.1") => {
                let ws = field(&head, "sec-websocket-key").context("apps.unavailable")?;
                ensure!(
                    ws.len() == 24
                        && ws
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"+/=".contains(&b)),
                    "apps.unavailable"
                );
                upstream.write_all(format!("GET /apps/host HTTP/1.1\r\n{common}Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {ws}\r\n\r\n").as_bytes()).await?;
                let (response, first) = headers(&mut upstream).await?;
                ensure!(response.starts_with("HTTP/1.1 101 "), "apps.unavailable");
                peer.write_all(format!("{response}\r\n\r\n").as_bytes())
                    .await?;
                peer.write_all(&first).await?;
                upstream.write_all(&body).await?;
                tokio::io::copy_bidirectional(&mut peer, &mut upstream).await?;
            }
            Some("POST /apps/host/render HTTP/1.1") => {
                let n = field(&head, "content-length")
                    .context("apps.unavailable")?
                    .parse::<u64>()?;
                ensure!(
                    n <= 64 * 1024 * 1024 && body.len() as u64 <= n,
                    "apps.project_limit"
                );
                upstream.write_all(format!("POST /apps/host/render HTTP/1.1\r\n{common}Content-Type: application/json\r\nConnection: close\r\nContent-Length: {n}\r\n\r\n").as_bytes()).await?;
                upstream.write_all(&body).await?;
                tokio::io::copy(&mut (&mut peer).take(n - body.len() as u64), &mut upstream)
                    .await?;
                tokio::io::copy(&mut upstream, &mut peer).await?;
            }
            _ => bail!("apps.unavailable"),
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {_=stop.cancelled()=>Ok(()),_=m.cancel.cancelled()=>Ok(()),result=transfer=>result}
}
pub(super) fn serve(m: &Arc<Machine>, listener: TcpListener) -> tokio::task::JoinHandle<()> {
    let m = m.clone();
    tokio::spawn(async move {
        let permits = Arc::new(tokio::sync::Semaphore::new(16));
        loop {
            let accepted = tokio::select! {_=m.cancel.cancelled()=>break,r=listener.accept()=>r};
            let Ok((socket, _)) = accepted else { break };
            let Ok(permit) = permits.clone().try_acquire_owned() else {
                continue;
            };
            let m = m.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let _ = host(m, socket).await;
            });
        }
    })
}
async fn proxy(m: Arc<Machine>, mut socket: TcpStream, port: u16, token: &str) -> Result<()> {
    let (head, first) =
        tokio::time::timeout(Duration::from_secs(5), headers(&mut socket)).await??;
    ensure!(
        field(&head, "pioneer-app-execution-credential") == Some(token),
        "apps.unavailable"
    );
    ensure!(!m.cancel.is_cancelled(), "apps.env_stopped");
    let mut exec =
        m.vm.exec_stream_with("/bin/bash", |e| {
            e.user(USER)
                .timeout(Duration::from_secs(86400))
                .stdin_pipe()
                .args([
                    "-c",
                    r#"exec 3<>"/dev/tcp/127.0.0.1/$1" || exit 1
 exec 4<&0
 cat <&4 >&3 & writer=$!
 cat <&3 & reader=$!
 wait -n
 kill "$writer" "$reader" 2>/dev/null || true"#,
                    "connect",
                    &port.to_string(),
                ])
        })
        .await?;
    let sink = exec.take_stdin().context("apps.dev_unavailable")?;
    sink.write(format!("{head}\r\n\r\n").as_bytes()).await?;
    if !first.is_empty() {
        sink.write(first).await?;
    }
    let (mut read, mut write) = socket.split();
    let upload = async {
        let mut buf = [0; 16384];
        loop {
            let n = read.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            sink.write(&buf[..n]).await?;
        }
        sink.close().await?;
        Ok::<_, anyhow::Error>(())
    };
    let download = async {
        while let Some(event) = exec.recv().await {
            match event {
                ExecEvent::Stdout(data) => write.write_all(&data).await?,
                ExecEvent::Exited { .. } | ExecEvent::Failed(_) => break,
                _ => {}
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {r=upload=>r,r=download=>r}
}
async fn project(m: &Machine, path: &Path) -> Result<Vec<String>> {
    let manifest = files::shell(
        &m.vm,
        "cd /workspace/project; cat app.json",
        vec![],
        vec![],
        false,
        1048576,
    )
    .await?;
    let plan =
        pioneer_apps::SelectionPlan::for_source(&pioneer_apps::AppManifest::parse(&manifest)?)?;
    let mut keys = Vec::<String>::new();
    for key in plan.entries().keys() {
        pioneer_apps::project::validate_path(key)?;
        if !keys
            .iter()
            .any(|parent| key.starts_with(&format!("{parent}/")))
        {
            keys.push(key.clone())
        }
    }
    let max = pioneer_apps::SOURCE_LIMITS.expanded_bytes;
    let mut names = keys.join("\0").into_bytes();
    names.push(0);
    let payload = files::shell(
        &m.vm,
        "cd /workspace/project; tar -cf - --null -T -",
        vec![],
        names,
        false,
        max + 8 * 1024 * 1024,
    )
    .await?;
    let target = path.to_owned();
    let allowed = keys.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        let mut archive = tar::Archive::new(payload.as_slice());
        let mut seen = std::collections::BTreeSet::new();
        let mut total = 0usize;
        std::fs::create_dir_all(&target)?;
        ensure!(target.symlink_metadata()?.is_dir(), "apps.invalid_path");
        let staging = tempfile::tempdir_in(target.parent().context("apps.invalid_path")?)?;
        for item in archive.entries()? {
            let mut e = item?;
            let key = std::str::from_utf8(&e.path_bytes())?
                .trim_end_matches('/')
                .to_owned();
            pioneer_apps::project::validate_path(&key)?;
            ensure!(
                allowed.iter().any(|name| &key == name
                    || key
                        .strip_prefix(name.as_str())
                        .is_some_and(|suffix| suffix.starts_with('/'))),
                "apps.invalid_path"
            );
            ensure!(
                seen.insert(key.to_lowercase())
                    && seen.len() <= pioneer_apps::SOURCE_LIMITS.entries,
                "apps.project_limit"
            );
            let dest = staging.path().join(&key);
            if e.header().entry_type().is_dir() {
                std::fs::create_dir_all(&dest)?;
                continue;
            }
            ensure!(
                e.header().entry_type().is_file()
                    && e.size() <= pioneer_apps::SOURCE_LIMITS.entry_bytes as u64,
                "apps.invalid_path"
            );
            total += e.size() as usize;
            ensure!(total <= max, "apps.project_limit");
            std::fs::create_dir_all(dest.parent().context("apps.invalid_path")?)?;
            let mut f = std::fs::File::create_new(dest)?;
            std::io::copy(&mut e, &mut f)?;
        }
        let prepared = pioneer_apps::PreparedAppSource::capture(
            staging.path(),
            pioneer_apps::SOURCE_LIMITS,
            || false,
        )?;
        crate::message::apps::dev::validate_guest_source(&prepared)?;
        ensure!(
            prepared.snapshot.file("app.json") == Some(manifest.as_slice()),
            "apps.source_changed"
        );
        if let Ok(previous) =
            pioneer_apps::PreparedAppSource::capture(&target, pioneer_apps::SOURCE_LIMITS, || false)
            && previous.package.tree_digest == prepared.package.tree_digest
        {
            return Ok(());
        }
        for entry in std::fs::read_dir(&target)? {
            let e = entry?;
            if e.file_type()?.is_dir() {
                std::fs::remove_dir_all(e.path())?;
            } else {
                std::fs::remove_file(e.path())?;
            }
        }
        for entry in std::fs::read_dir(staging.path())? {
            let e = entry?;
            std::fs::rename(e.path(), target.join(e.file_name()))?;
        }
        Ok(())
    })
    .await??;
    Ok(keys)
}
pub(in crate::message::apps) async fn project_dev(
    h: &AppsHandler,
    a: &Access,
    link: &DevCopy,
    id: &str,
) -> Result<PathBuf> {
    h.authorize("apps_env_exec").await?;
    let repo = owner(h, a);
    let (r, s) = lookup(&repo, id).await?;
    ensure!(
        r.copy_id == link.copy_id && r.project_id == link.project_id,
        "apps.invalid_copy"
    );
    let c = repo
        .copy(&r.project_id, &r.copy_id)
        .await?
        .context("apps.copy_unavailable")?;
    ensure!(
        c.mode == "managed" && c.state == "open",
        "apps.copy_unavailable"
    );
    let m = machine(h, &s).await?;
    let path = root(h).join(&r.copy_id);
    if !m.routes.active() {
        project(&m, &path).await?;
    }
    h.authorize("apps_env_exec").await?;
    Ok(tokio::fs::canonicalize(path).await?)
}
async fn watch(m: &Machine, path: &Path) -> Result<()> {
    loop {
        ensure!(!m.cancel.is_cancelled(), "apps.env_stopped");
        let keys = project(m, path).await?;
        let mut event =
            m.vm.exec_stream_with("/bin/bash", |e| {
                e.user(USER)
                    .timeout(Duration::from_secs(66))
                    .args([
                        "-c",
                        r#"cd /workspace/project
 signature(){ find "$@" -printf '%p %T@ %s\n' 2>/dev/null | LC_ALL=C sort | sha256sum; }
 before=$(signature "$@")
 if command -v inotifywait >/dev/null; then
   inotifywait -q -r -t 55 -e close_write,create,delete,move,attrib -- "$@" >/dev/null || sleep 1
 else
   for ((i=0;i<55;i++)); do sleep 1; [[ "$(signature "$@")" = "$before" ]] || exit 0; done
 fi"#,
                        "watch",
                    ])
                    .args(keys.into_iter().map(|k| format!("./{k}")))
            })
            .await?;
        ensure!(event.wait().await?.success, "apps.dev_unavailable");
    }
}
pub(in crate::message::apps) async fn launch_dev(
    listener: TcpListener,
    h: &AppsHandler,
    source: &DevSource,
    args: &pioneer_protocol::app_development::Start,
    mut bootstrap: Value,
    cancel: CancellationToken,
    mut output: impl FnMut(&'static str, &[u8]) + Send + 'static,
    exit: impl FnOnce(&'static str, Option<i32>) + Send + 'static,
) -> Result<tokio::task::JoinHandle<()>> {
    let access = h.authorize("apps_env_exec").await?;
    let id = source
        .copy
        .as_ref()
        .and_then(|c| c.env_id.as_deref())
        .context("apps.invalid_copy")?;
    let (_, s) = lookup(&owner(h, &access), id).await?;
    let m = machine(h, &s).await?;
    ensure!(
        args.program.len() <= 4096 && !args.program.is_empty() && !args.program.starts_with('-'),
        "apps.dev_invalid_command"
    );
    let port = s.host_port.context("apps.env_network_changed")?;
    let gateway = url::Url::parse(
        bootstrap["host_api"]["endpoint"]
            .as_str()
            .context("apps.unavailable")?,
    )?
    .port_or_known_default()
    .context("apps.unavailable")?;
    let key = bootstrap["host_api"]["credential"]
        .as_str()
        .context("apps.unavailable")?
        .to_owned();
    let proxy_key = bootstrap["ui_proxy"]["credential"]
        .as_str()
        .context("apps.unavailable")?
        .to_owned();
    bootstrap["host_api"]["endpoint"] =
        json!(format!("ws://host.microsandbox.internal:{port}/apps/host"));
    let addr = source.address()?;
    ensure!(
        addr.port() >= 1024
            && s.dev_ports
                .as_ref()
                .is_none_or(|ports| ports.contains(&addr.port())),
        "apps.env_ports"
    );

    ensure!(
        args.env
            .iter()
            .all(|v| !v.name.starts_with("PIONEER_") && v.name != "APP_DATA")
            && serde_json::to_vec(args)?.len() <= 65536,
        "apps.dev_invalid_env"
    );
    ensure!(
        !m.jobs.lock().await.values().any(|j| j.admin && !j.done()),
        "apps.project_busy"
    );
    let data = format!(
        "/home/dev/.pioneer-{}",
        sources::hash(args.app_id.as_bytes())
    );
    let file = format!("/tmp/{}", nonce());
    files::shell(
        &m.vm,
        r#"umask 077; mkdir -p -- "$1"; cat > "$2""#,
        vec![data.clone(), file.clone()],
        serde_json::to_vec(&bootstrap)?,
        false,
        0,
    )
    .await?;
    let pg = format!("/tmp/{}", nonce());
    let argv = process::group(&pg, &args.program, &args.args);
    let dir = process::cwd(args.cwd.as_deref())?;
    h.authorize("apps_env_exec").await?;
    ensure!(!m.cancel.is_cancelled(), "apps.env_stopped");
    m.routes
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(key.clone(), (gateway, cancel.clone(), proxy_key.clone()));
    let route = Route(m.clone(), key);
    let mut exec =
        m.vm.exec_stream_with("/usr/bin/setsid", |e| {
            let mut e = e
                .user(USER)
                .rlimit(microsandbox::sandbox::RlimitResource::Nofile, 65535)
                .rlimit(microsandbox::sandbox::RlimitResource::Nproc, 2048)
                .args(argv)
                .cwd(dir)
                .env("HOME", "/home/dev")
                .env("APP_DATA", data)
                .env("PIONEER_BOOTSTRAP", file.clone())
                .env("PIONEER_DEV_URL", source.url.clone())
                .env("PIONEER_DEV_PORT", addr.port().to_string());
            for var in &args.env {
                e = e.env(&var.name, &var.value);
            }
            e
        })
        .await?;
    let path = source.project.clone();
    Ok(tokio::spawn(async move {
        let _route = route;
        let lease = tokio::time::sleep(Duration::from_secs(86400));
        tokio::pin!(lease);
        let mut clients = tokio::task::JoinSet::new();
        let control = exec.control();
        let watch = async {
            let mut reported = false;
            loop {
                if watch(&m, &path).await.is_err() {
                    if !reported {
                        tracing::warn!("Dev App component projection interrupted, retrying");
                        reported = true;
                    }
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
            }
        };
        tokio::pin!(watch);

        let code = loop {
            tokio::select! {
            _=&mut lease=>break None,
            _=cancel.cancelled()=>break None,
            _=m.cancel.cancelled()=>break None,
            _=&mut watch=>break None,
            accepted=listener.accept(),if clients.len()<64=>{
            let Ok((socket,_))=accepted else{break None};let machine=m.clone();let token=proxy_key.clone();
            clients.spawn(async move{let _=proxy(machine,socket,addr.port(),&token).await;});
            },
            _=clients.join_next(),if !clients.is_empty()=>{},
            event=exec.recv()=>match event{
            Some(ExecEvent::Stdout(b))=>output("stdout",&b),Some(ExecEvent::Stderr(b))=>output("stderr",&b),
            Some(ExecEvent::Exited{code})=>break Some(code),None|Some(ExecEvent::Failed(_))=>break None,_=>{}
            }
            }
        };
        let state = if cancel.is_cancelled() || m.cancel.is_cancelled() {
            "stopped"
        } else if code == Some(0) {
            "exited"
        } else {
            "failed"
        };
        cancel.cancel();
        clients.abort_all();
        drop(_route);
        if !m.cancel.is_cancelled() {
            if code.is_none() && !process::terminate(&m.vm, &pg, &control).await {
                m.cancel.cancel();
            }
            let _ = files::shell(&m.vm, r#"rm -f -- "$1""#, vec![file], vec![], false, 0).await;
        }
        output("stdout", &[]);
        output("stderr", &[]);
        exit(state, code);
    }))
}
