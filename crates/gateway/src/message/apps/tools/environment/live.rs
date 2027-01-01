use super::super::{projects, sources};
use super::*;
use crate::message::apps::{
    provision,
    runtime::{GuestReservation, workflow},
    storage::AppStorage,
};
use anyhow::{Context, bail};
use microsandbox::{
    Context as _, LocalContext, MicrosandboxError, Sandbox, sandbox::SandboxStatus,
};
use pioneer_crud::app_projects::AppProjects;
use pioneer_entity::{app_environment::Model as Row, app_project_copy::Model as CopyRow};
use pioneer_protocol::{TurnNetworkMode, TurnNetworkPolicySnapshot};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::{sync::Mutex, time::Instant};
use tokio_util::sync::CancellationToken;
#[path = "bridge.rs"]
mod bridge;
#[path = "files.rs"]
mod files;
#[path = "process.rs"]
mod process;
pub(in crate::message::apps) use bridge::{launch_dev, project_dev};
pub(in crate::message::apps) use files::{before_close, capture, discard, edit, package, read};

const IMAGE: &str = "docker.io/library/buildpack-deps@sha256:0ef1f7985094f84de459839374fcab108f9d03dd4b324b68bdc6daf7a7905f4c";
const ROOT: &str = "/workspace/project";
const USER: &str = "1000:1000";
fn nonce() -> String {
    hex::encode(rand::random::<[u8; 32]>())
}
fn digest(v: &impl serde::Serialize) -> Result<String> {
    Ok(sources::hash(&serde_json::to_vec(v)?))
}
fn request(k: &str) -> Result<()> {
    ensure!(!k.trim().is_empty() && k.len() <= 128, "apps.invalid_copy");
    Ok(())
}
fn root(h: &AppsHandler) -> PathBuf {
    h.processor
        .artifact_runtime_home
        .join("app-projects")
        .join(sources::hash(h.context.workspace_id.as_bytes()))
}
fn registry(p: &MessageProcessor) -> &Registry {
    &p.app_runtime.environments
}
fn context(p: &MessageProcessor) -> Result<Arc<LocalContext>> {
    p.app_runtime
        .backend
        .get()
        .cloned()
        .context("apps.unavailable")
}
fn owner(h: &AppsHandler, a: &Access) -> AppProjects {
    h.processor
        .crud_store
        .app_projects(&h.context.workspace_id, a.principal.principal_id.as_str())
}
async fn network(h: &AppsHandler) -> Result<TurnNetworkPolicySnapshot> {
    Ok(h.processor
        .crud_store
        .get_turn_execution_security_snapshot(&h.context.turn_id)
        .await?
        .context("apps.unavailable")?
        .snapshot
        .network)
}
pub(super) fn readiness(p: &MessageProcessor) -> Value {
    json!({"image":IMAGE,"engine_ready":context(p).is_ok_and(|b|provision::ready(&b)),"recovered":registry(p).ready.load(Ordering::Acquire),"image_cached":registry(p).cached.load(Ordering::Acquire).then_some(true),"project_root":ROOT,"idle_seconds":900,"dev_view":"gateway_origin","persistent":true})
}
#[derive(Default)]
pub(in crate::message::apps) struct Registry {
    hook: std::sync::OnceLock<()>,
    image: Mutex<()>,
    transitions: tokio_util::task::TaskTracker,
    machines: Mutex<BTreeMap<String, Arc<Machine>>>,
    ready: AtomicBool,
    cached: AtomicBool,
}
struct Revocation(std::sync::Weak<crate::message::apps::runtime::AppRuntime>);

#[async_trait::async_trait]
impl crate::auth::AuthSessionDisconnectHook for Revocation {
    async fn disconnect_session(
        &self,
        id: &pioneer_protocol::AuthSessionId,
        _: pioneer_protocol::AuthSessionTerminationReason,
    ) {
        if let Some(runtime) = self.0.upgrade() {
            for m in runtime.environments.machines.lock().await.values() {
                if &m.session == id {
                    m.cancel.cancel();
                }
            }
        }
    }
}
impl MessageProcessor {
    pub(in crate::message) async fn cancel_app_environments(
        &self,
        workspace: &str,
        principal: Option<&pioneer_protocol::PrincipalId>,
    ) {
        for machine in registry(self).machines.lock().await.values() {
            if machine.workspace == workspace
                && principal.is_none_or(|owner| owner == &machine.owner)
            {
                machine.cancel.cancel();
            }
        }
    }
}
struct Machine {
    workspace: String,
    owner: pioneer_protocol::PrincipalId,
    session: pioneer_protocol::AuthSessionId,
    vm: Sandbox,
    boot: String,
    id: String,
    project: String,
    capacity: std::sync::Mutex<Option<GuestReservation>>,
    cancel: CancellationToken,
    touched: Mutex<Instant>,
    jobs: Mutex<BTreeMap<String, Arc<process::Job>>>,
    ingress: Mutex<Option<tokio::task::JoinHandle<()>>>,
    routes: bridge::Routes,
}
impl Drop for Machine {
    fn drop(&mut self) {
        self.cancel.cancel()
    }
}
#[derive(serde::Serialize, Deserialize)]
struct Spec {
    id: String,
    name: String,
    disk: String,
    image: String,
    create_key: String,
    create_hash: String,
    cpus: u8,
    memory: u32,
    root_mib: u32,
    project_mib: u32,
    network: TurnNetworkPolicySnapshot,
    #[serde(default)]
    allow_admin: bool,
    dev_ports: Option<Vec<u16>>,
    host_port: Option<u16>,
    sdk: Option<String>,
    volume: Option<String>,
    seeded: bool,
    state: String,
    last: Option<(String, String)>,
}
impl Spec {
    fn parse(r: &Row) -> Result<Self> {
        let s: Self = serde_json::from_str(&r.metadata_json)?;
        ensure!(
            s.id.starts_with(&format!("{}.", r.copy_id))
                && s.name == format!("pioneer-env-{}", sources::hash(s.id.as_bytes()))
                && s.disk == disk(&r.copy_id),
            "apps.invalid_copy"
        );
        Ok(s)
    }
    async fn put(&self, repo: &AppProjects, c: &CopyRow, v: i64) -> Result<Row> {
        repo.put_environment(c, v, serde_json::to_string(self)?)
            .await
    }
    async fn status(&self, p: &MessageProcessor, r: &Row) -> Value {
        let machine = registry(p).machines.lock().await.get(&self.id).cloned();
        if let Some(m) = machine.as_ref()
            && self.state == "running"
            && matches!(
                m.vm.status().await,
                Ok(SandboxStatus::Stopped | SandboxStatus::Crashed)
            )
        {
            m.cancel.cancel();
        }
        let boot = machine
            .as_ref()
            .filter(|m| !m.cancel.is_cancelled() && self.state == "running")
            .map(|m| m.boot.clone());
        let (jobs, idle, dev) = if let Some(m) = machine {
            let jobs = m.jobs.lock().await.values().filter(|j| !j.done()).count();
            let dev = m.routes.active();
            let idle = if dev || jobs > 0 {
                None
            } else {
                Some(900u64.saturating_sub(m.touched.lock().await.elapsed().as_secs()))
            };
            (jobs, idle, dev)
        } else {
            (0, None, false)
        };
        let state = if self.state == "running" && boot.is_none() {
            "interrupted"
        } else {
            &self.state
        };
        json!({"allow_admin":self.allow_admin,"possibly_modified":self.seeded,"env_id":self.id,"project_id":r.project_id,"copy_id":r.copy_id,"state":state,"boot_id":boot,"version":r.version,"image":self.image,"network":self.network.mode,"cpus":self.cpus,"memory_mib":self.memory,"root_mib":self.root_mib,"project_mib":self.project_mib,"cwd":ROOT,"usage":"unknown","process_count":jobs,"dev_active":dev,"idle_remaining_seconds":idle,"dev_ports":self.dev_ports,"system_disk_deleted":self.state=="removed","removal_effect":"Removes installed tools and home. Retains the project volume."})
    }
}
fn disk(copy: &str) -> String {
    format!("pioneer-copy-{}", sources::hash(copy.as_bytes()))
}
async fn lookup(repo: &AppProjects, id: &str) -> Result<(Row, Spec)> {
    let key = id.split_once('.').context("apps.copy_unavailable")?.0;
    let row = repo
        .environment(key)
        .await?
        .context("apps.copy_unavailable")?;
    let s = Spec::parse(&row)?;
    ensure!(s.id == id, "apps.copy_changed");
    Ok((row, s))
}
async fn check_network(h: &AppsHandler, s: &Spec) -> Result<()> {
    if s.network.mode != TurnNetworkMode::Disabled {
        if network(h).await? != s.network {
            if let Some(m) = registry(&h.processor).machines.lock().await.get(&s.id) {
                m.cancel.cancel();
            }
            bail!("apps.env_network_changed")
        }
    }
    Ok(())
}
async fn machine(h: &AppsHandler, s: &Spec) -> Result<Arc<Machine>> {
    ensure!(s.state == "running", "apps.env_stopped");
    check_network(h, s).await?;
    let m = registry(&h.processor)
        .machines
        .lock()
        .await
        .get(&s.id)
        .cloned()
        .context("apps.env_stopped")?;
    ensure!(
        !m.cancel.is_cancelled() && matches!(m.vm.status().await?, SandboxStatus::Running),
        "apps.env_stopped"
    );
    Ok(m)
}
async fn prepare(p: &MessageProcessor, b: &LocalContext) -> Result<()> {
    ensure!(
        p.app_runtime.recovered.load(Ordering::Acquire)
            && registry(p).ready.load(Ordering::Acquire),
        "apps.unavailable"
    );
    let _setup = p.app_runtime.setup.lock().await;
    provision::prepare(b, &CancellationToken::new())
        .await
        .map_err(|e| anyhow::anyhow!(provision::disk_error(&e).unwrap_or("apps.env_engine")))
}
async fn image(
    p: &MessageProcessor,
    b: &Arc<LocalContext>,
) -> Result<microsandbox_image::GlobalCache> {
    let cache = crate::message::apps::prefetch::prepare_reference(
        b.clone(),
        IMAGE.to_owned(),
        true,
        &CancellationToken::new(),
    )
    .await
    .map_err(|e| anyhow::anyhow!(provision::disk_error(&e).unwrap_or("apps.env_image")))?;
    registry(p).cached.store(true, Ordering::Release);
    Ok(cache)
}
async fn mounted(b: &LocalContext, s: &Spec) -> Result<Option<Sandbox>> {
    match b.sandboxes().get(&s.name).await {
        Ok(vm) => {
            let microsandbox::sandbox::SandboxInspectedSettings::Local(config) =
                vm.config().await?.settings
            else {
                bail!("apps.invalid_copy")
            };
            ensure!(
                config.labels.get("pioneer.environment") == Some(&s.id),
                "apps.invalid_copy"
            );
            if let Some(id) = &s.sdk {
                ensure!(id == vm.id().as_str(), "apps.invalid_copy")
            }
            Ok(Some(vm))
        }
        Err(MicrosandboxError::SandboxNotFound(_)) => Ok(None),
        Err(e) => Err(e.into()),
    }
}
async fn halt(p: &MessageProcessor, s: &Spec, destroy: bool) -> Result<()> {
    let b = context(p)?;
    let active = registry(p).machines.lock().await.get(&s.id).cloned();
    if let Some(m) = &active {
        m.cancel.cancel();
        if let Some(task) = m.ingress.lock().await.take() {
            let _ = task.await;
        }
    }
    if let Some(vm) = mounted(&b, s).await? {
        if destroy {
            vm.destroy_with(microsandbox::sandbox::DestroyOptions {
                force: true,
                timeout: provision::CLEANUP_BUDGET,
            })
            .await?;
        } else if !matches!(
            vm.status().await?,
            SandboxStatus::Stopped | SandboxStatus::Crashed | SandboxStatus::Created
        ) {
            if vm.stop().await.is_err() {
                vm.kill().await?;
            }
            ensure!(
                matches!(
                    vm.status().await?,
                    SandboxStatus::Stopped | SandboxStatus::Crashed
                ),
                "apps.stop_failed"
            );
        }
    }
    if let Some(m) = registry(p).machines.lock().await.remove(&s.id) {
        m.capacity.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
    Ok(())
}
async fn remove_disk(b: &LocalContext, s: &Spec) -> Result<()> {
    match b.volumes().get(&s.disk).await {
        Ok(v) => {
            ensure!(
                v.labels()
                    .await?
                    .iter()
                    .any(|(k, v)| k == "pioneer.copy" && v == &s.disk),
                "apps.invalid_copy"
            );
            if let Some(id) = &s.volume {
                ensure!(v.id().to_string() == *id, "apps.invalid_copy");
            }
            v.destroy().await?;
        }
        Err(MicrosandboxError::VolumeNotFound(_)) => {}
        Err(e) => return Err(e.into()),
    }
    Ok(())
}
async fn reconcile(p: &MessageProcessor, orphan_only: bool) -> Result<()> {
    let maintenance = p.crud_store.with_maintenance_access();
    let all = maintenance.app_projects("", "");
    let mut after = None;
    loop {
        let rows = all
            .environment_page(after.as_deref(), true, orphan_only)
            .await?;
        if rows.is_empty() {
            break;
        }
        for r in rows {
            after = Some(r.copy_id.clone());
            if orphan_only && r.workspace_id.is_some() {
                continue;
            }
            let _guard = projects::project_guard(&r.project_id).await;
            let mut s = Spec::parse(&r)?;
            if let Some(w) = &r.workspace_id {
                let repo = maintenance.app_projects(w, &r.principal_id);
                let c = repo
                    .copy(&r.project_id, &r.copy_id)
                    .await?
                    .context("apps.copy_unavailable")?;
                let removing =
                    matches!(s.state.as_str(), "deleting" | "removed" | "cleanup_pending");
                halt(p, &s, removing).await?;
                if c.state == "discarding" || c.state == "discarded" {
                    remove_disk(context(p)?.as_ref(), &s).await?;
                    repo.forget_environment(&r).await?;
                } else {
                    let next = if removing { "removed" } else { "stopped" };
                    if s.state != next {
                        s.state = next.into();
                        s.put(&repo, &c, r.version).await?;
                    }
                }
            } else {
                halt(p, &s, true).await?;
                remove_disk(context(p)?.as_ref(), &s).await?;
                all.forget_environment(&r).await?;
            }
        }
        tokio::task::yield_now().await;
    }
    Ok(())
}
pub(in crate::message::apps) async fn recover(p: &MessageProcessor) {
    if let Some(auth) = &p.auth_service {
        registry(p).hook.get_or_init(|| {
            auth.add_disconnect_hook(Arc::new(Revocation(Arc::downgrade(&p.app_runtime))))
        });
    }
    let ok = reconcile(p, false).await.is_ok();
    registry(p).ready.store(ok, Ordering::Release);
    if !ok {
        tracing::warn!("Managed App environment recovery pending");
    }
}
pub(in crate::message::apps) async fn orphan_cleanup(p: &MessageProcessor) -> Result<()> {
    if registry(p).ready.load(Ordering::Acquire) {
        reconcile(p, true).await
    } else {
        reconcile(p, false).await?;
        registry(p).ready.store(true, Ordering::Release);
        Ok(())
    }
}
pub(in crate::message::apps) async fn shutdown(p: &MessageProcessor) {
    let reg = registry(p);
    reg.ready.store(false, Ordering::Release);
    reg.transitions.close();
    reg.transitions.wait().await;
    let machines = std::mem::take(&mut *reg.machines.lock().await);
    for (_, m) in machines {
        m.cancel.cancel();
        if m.vm.stop().await.is_err() {
            let _ = m.vm.kill().await;
        }
    }
}
#[test]
fn guest_port_declarations_are_bounded_and_unique() {
    assert!(ports(&[1024, 5173, 65535]).is_ok());
    assert!(ports(&[80]).is_err());
    assert!(ports(&[5173, 5173]).is_err());
    assert!(ports(&(1024..1041).collect::<Vec<u16>>()).is_err());
}
fn ports(ports: &[u16]) -> Result<()> {
    ensure!(
        ports.len() <= 16
            && ports.iter().all(|n| *n >= 1024)
            && ports
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                == ports.len(),
        "apps.env_ports"
    );
    Ok(())
}
async fn allocate(h: &AppsHandler, a: &Access, req: args::Create) -> Result<Value> {
    let p = &h.processor;
    let repo = owner(h, a);
    request(&req.request_id)?;
    let hash = digest(&req)?;
    ports(req.dev_ports.as_deref().unwrap_or_default())?;
    ensure!(
        req.cpus.is_none_or(|n| (1..=64).contains(&n))
            && req.memory_mib.is_none_or(|n| (512..=65536).contains(&n))
            && [req.root_mib, req.project_mib]
                .into_iter()
                .flatten()
                .all(|n| (512..=262144).contains(&n)),
        "apps.project_limit"
    );
    let _guard = projects::project_guard(&req.project_id).await;
    let mut c = repo
        .copy(&req.project_id, &req.copy_id)
        .await?
        .context("apps.copy_unavailable")?;
    ensure!(
        c.generation == req.generation && c.state == "open",
        "apps.copy_changed"
    );
    ensure!(
        c.mode != "managed" || req.import_files.is_none(),
        "apps.invalid_copy"
    );
    if c.mode != "managed" {
        h.authorize("apps_project_open").await?;
        let parent = repo.get(&req.project_id).await?;
        let id = format!("copy_{}", digest(&(&c.id, &req.request_id, "managed"))?);
        if let Some(old) = repo.copy(&req.project_id, &id).await? {
            ensure!(old.request_hash == hash, "apps.request_conflict");
            c = old;
        } else {
            if c.mode == "local" {
                ensure!(a.local, "apps.local_unavailable");
                let files = req.import_files.context("apps.selection_required")?;
                let path = root(h).join(&c.id);
                let mut store = sources::Store::new(&root(h), &c.project_id);
                store.lock().await?;
                c.tree_oid = store
                    .run(move |r| {
                        let tree = sources::capture(r, &path, &files, true)?;
                        sources::stage(r, sources::write_tree(r, &tree)?)
                    })
                    .await?;
            } else {
                ensure!(
                    c.mode == "portable" && req.import_files.is_none(),
                    "apps.invalid_copy"
                );
            }
            c.id = id;
            c.mode = "managed".into();
            c.request_hash = hash.clone();
            c.generation = 0;
            c.last_edit_hash = None;
            c.created_at = chrono::Utc::now().timestamp_micros();
            c.updated_at = c.created_at;
            h.authorize("apps_env_create").await?;
            c = repo.open(&parent, c).await?;
        }
    }
    ensure!(
        c.mode == "managed" && c.state == "open",
        "apps.copy_unavailable"
    );
    let key = digest(&req.request_id)?;
    let old = repo.environment(&c.id).await?;
    let mut version = 0;
    let mut seeded = false;
    let mut volume = None;
    let mut size = req.project_mib.unwrap_or(8192);
    if let Some(r) = old {
        let s = Spec::parse(&r)?;
        if s.create_key == key {
            ensure!(s.create_hash == hash, "apps.request_conflict");
            let mut out = s.status(p, &r).await;
            out["generation"] = json!(c.generation);
            return Ok(out);
        }
        ensure!(s.state == "removed", "apps.env_exists");
        version = r.version;
        seeded = s.seeded;
        volume = s.volume;
        ensure!(
            req.project_mib.is_none_or(|n| n == s.project_mib),
            "apps.copy_changed"
        );
        size = s.project_mib;
    }
    let id = format!("{}.{}", c.id, nonce());
    let net = if req.network == Some(false) {
        TurnNetworkPolicySnapshot::disabled()
    } else {
        network(h).await?
    };
    ensure!(
        !net.allowed_domains
            .iter()
            .any(|v| v.starts_with('=') && v.contains("://")),
        "apps.env_network_changed"
    );
    let spec = Spec {
        name: format!("pioneer-env-{}", sources::hash(id.as_bytes())),
        id,
        disk: disk(&c.id),
        image: IMAGE.into(),
        create_key: key,
        create_hash: hash,
        cpus: req.cpus.unwrap_or_else(|| {
            std::thread::available_parallelism().map_or(1, |n| n.get().min(2) as u8)
        }),
        memory: req.memory_mib.unwrap_or(2048),
        root_mib: req.root_mib.unwrap_or(8192),
        project_mib: size,
        network: net,
        allow_admin: req.allow_admin.unwrap_or(true),
        dev_ports: req.dev_ports,
        host_port: None,
        sdk: None,
        volume,
        seeded,
        state: "stopped".into(),
        last: None,
    };
    h.authorize("apps_env_create").await?;
    let r = spec.put(&repo, &c, version).await?;
    let mut out = spec.status(p, &r).await;
    out["generation"] = json!(c.generation);
    Ok(out)
}

async fn boot(
    h: &AppsHandler,
    c: &CopyRow,
    s: &mut Spec,
    op: &str,
    repo: &AppProjects,
    pending: &mut Row,
) -> Result<()> {
    let p = &h.processor;
    check_network(h, s).await?;
    let b = context(p)?;
    prepare(p, &b).await?;
    let capacity = p.reserve_guest(&s.name, s.memory, s.cpus).await?;
    let listener = if s.network.mode != TurnNetworkMode::Disabled {
        let server = tokio::net::TcpListener::bind((
            std::net::Ipv4Addr::LOCALHOST,
            s.host_port.unwrap_or(0),
        ))
        .await?;
        s.host_port = Some(server.local_addr()?.port());
        Some(server)
    } else {
        None
    };
    let policy = workflow::network(&s.network, s.host_port)?;
    let existing = mounted(&b, s).await?;
    ensure!(
        existing.is_some() || s.sdk.is_none(),
        "apps.source_unavailable"
    );
    let volume = match b.volumes().get(&s.disk).await {
        Ok(v) => v,
        Err(MicrosandboxError::VolumeNotFound(_)) if s.volume.is_none() && !s.seeded => {
            AppStorage::check_archive_space(
                b.config().home(),
                u64::from(s.project_mib + s.root_mib) * 1048576,
            )?;
            h.authorize(op).await?;
            b.volumes()
                .builder(s.disk.clone())
                .label("pioneer.copy", s.disk.clone())
                .disk()
                .size(s.project_mib)
                .create()
                .await?
        }
        Err(e) => return Err(e.into()),
    };
    ensure!(
        volume
            .labels()
            .await?
            .iter()
            .any(|(k, v)| k == "pioneer.copy" && v == &s.disk),
        "apps.invalid_copy"
    );
    let id = volume.id().to_string();
    ensure!(
        s.volume.as_ref().is_none_or(|v| v == &id),
        "apps.invalid_copy"
    );
    ensure!(
        volume
            .capacity_bytes()
            .await?
            .is_none_or(|bytes| bytes == u64::from(s.project_mib) * 1048576),
        "apps.invalid_copy"
    );
    s.volume = Some(id);
    h.authorize(op).await?;
    *pending = s.put(repo, c, pending.version).await?;
    let vm = if existing.is_some() {
        b.sandboxes().start(&s.name).await?
    } else {
        AppStorage::check_archive_space(b.config().home(), u64::from(s.root_mib) * 1048576)?;
        ensure!(s.image == IMAGE, "apps.env_image");
        let _lock = registry(p).image.lock().await;
        let _pin = image(p, &b).await?;
        h.authorize(op).await?;
        b.sandboxes()
            .builder(s.name.clone())
            .pull_policy(microsandbox::sandbox::PullPolicy::Never)
            .image(s.image.as_str())
            .root_disk(s.root_mib)
            .cpus(s.cpus)
            .max_cpus(s.cpus)
            .memory(s.memory)
            .max_memory(s.memory)
            .ephemeral(false)
            .detached(false)
            .label("pioneer.environment", s.id.clone())
            .volume("/workspace", |m| m.named(s.disk.clone()))
            .network(|n| match policy {
                Some(pol) => n.enabled(true).policy(pol),
                None => n.enabled(false),
            })
            .user("0:0")
            .workdir("/")
            .entrypoint(["/bin/sleep"])
            .cmd(["infinity"])
            .create()
            .await?
    };
    s.sdk = Some(vm.id().as_str().into());
    files::seed(h, c, &vm, s.seeded).await?;
    s.seeded = true;
    let actor = h.authorize(op).await?.principal;
    let m = Arc::new(Machine {
        workspace: h.context.workspace_id.clone(),
        owner: actor.principal_id,
        session: actor.session_id,
        vm,
        boot: nonce(),
        id: s.id.clone(),
        project: c.project_id.clone(),
        capacity: std::sync::Mutex::new(Some(capacity)),
        cancel: CancellationToken::new(),
        touched: Mutex::new(Instant::now()),
        jobs: Mutex::default(),
        ingress: Mutex::default(),
        routes: bridge::Routes::default(),
    });
    let mut map = registry(p).machines.lock().await;
    ensure!(
        registry(p).ready.load(Ordering::Acquire),
        "apps.unavailable"
    );
    map.insert(s.id.clone(), m.clone());
    drop(map);
    if let Some(listener) = listener {
        *m.ingress.lock().await = Some(bridge::serve(&m, listener));
    }
    let server = p.scoped_with_crud_store(Arc::new(p.crud_store.with_maintenance_access()));
    let repo = p.crud_store.with_maintenance_access().app_projects(
        &h.context.workspace_id,
        h.authorize(op).await?.principal.principal_id.as_str(),
    );
    let weak = Arc::downgrade(&m);
    tokio::spawn(async move {
        loop {
            let Some(m) = weak.upgrade() else { break };
            let until = *m.touched.lock().await + Duration::from_secs(900);
            tokio::select! {_=m.cancel.cancelled()=>{},_=tokio::time::sleep_until(until)=>{}}

            let _guard = projects::project_guard(&m.project).await;
            if !registry(&server)
                .machines
                .lock()
                .await
                .get(&m.id)
                .is_some_and(|v| Arc::ptr_eq(v, &m))
            {
                break;
            }
            if !m.cancel.is_cancelled() {
                let mut last = m.touched.lock().await;
                if last.elapsed() < Duration::from_secs(900) {
                    continue;
                }
                if m.routes.active() || m.jobs.lock().await.values().any(|j| !j.done()) {
                    *last = Instant::now();
                    continue;
                }
            }
            let stop = async {
                let (row, mut spec) = lookup(&repo, &m.id).await?;
                if spec.state != "running" {
                    return Ok(());
                }
                let copy = repo
                    .copy(&row.project_id, &row.copy_id)
                    .await?
                    .context("apps.copy_unavailable")?;
                halt(&server, &spec, false).await?;
                spec.state = "stopped".into();
                spec.put(&repo, &copy, row.version).await?;
                Ok::<_, anyhow::Error>(())
            }
            .await;
            drop(_guard);
            if stop.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    });
    Ok(())
}
async fn transition(h: &AppsHandler, name: &str, a: &Access, req: args::Start) -> Result<Value> {
    let repo = owner(h, a);
    request(&req.request_id)?;
    let (row, _) = lookup(&repo, &req.env_id).await?;
    let _guard = projects::project_guard(&row.project_id).await;
    let (r, mut s) = lookup(&repo, &req.env_id).await?;
    let key = digest(&req.request_id)?;
    let hash = digest(&(name, &req))?;
    if let Some((k, v)) = &s.last
        && k == &key
    {
        ensure!(*v == hash, "apps.request_conflict");
        return Ok(s.status(&h.processor, &r).await);
    }
    ensure!(r.version == req.expected_version, "apps.copy_changed");
    let c = repo
        .copy(&r.project_id, &r.copy_id)
        .await?
        .context("apps.copy_unavailable")?;
    ensure!(
        !matches!(s.state.as_str(), "starting" | "stopping" | "deleting"),
        "apps.project_busy"
    );
    if let Some(list) = &req.dev_ports {
        ensure!(name == "apps_env_restart", "apps.env_ports");
        ports(list)?;
        s.dev_ports = Some(list.clone());
    }
    let removing = name == "apps_env_remove";
    let starting = matches!(name, "apps_env_start" | "apps_env_restart");
    ensure!(
        s.state != "removed"
            && (removing || !matches!(s.state.as_str(), "deleting" | "cleanup_pending")),
        "apps.copy_unavailable"
    );
    if removing {
        let identity = crate::message::apps::dev::source_identity(
            &h.context.workspace_id,
            &root(h).canonicalize()?.join(&c.id),
        );
        ensure!(
            h.processor
                .crud_store
                .find_plugin_by_upload(&identity)
                .await?
                .is_none(),
            "apps.dev_copy_registered"
        );
    }
    if starting {
        ensure!(c.state == "open", "apps.copy_unavailable");
        check_network(h, &s).await?;
    }
    if name == "apps_env_start" && s.state == "running" && machine(h, &s).await.is_ok() {
        return Ok(s.status(&h.processor, &r).await);
    }
    h.authorize(name).await?;
    s.state = if removing {
        "deleting"
    } else if starting {
        "starting"
    } else {
        "stopping"
    }
    .into();
    let mut pending = s.put(&repo, &c, r.version).await?;
    // The durable intent excludes conflicting transitions. Do not hold the
    // project stripe across SDK, network, provisioning or shutdown waits.
    drop(_guard);
    let result = async {
        halt(&h.processor, &s, removing).await?;
        if starting {
            boot(h, &c, &mut s, name, &repo, &mut pending).await?;
        }
        h.authorize(name).await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if let Err(e) = result {
        let _ = halt(&h.processor, &s, removing).await;
        s.state = if removing {
            "cleanup_pending"
        } else {
            "interrupted"
        }
        .into();
        let failed = s.put(&repo, &c, pending.version).await?;
        if removing {
            let server = h
                .processor
                .scoped_with_crud_store(Arc::new(h.processor.crud_store.with_maintenance_access()));
            tokio::spawn(async move {
                let mut delay = 10;
                loop {
                    tokio::time::sleep(Duration::from_secs(delay)).await;
                    delay = (delay * 2).min(300);
                    if !registry(&server).ready.load(Ordering::Acquire) {
                        break;
                    }
                    let _guard = projects::project_guard(&failed.project_id).await;
                    let Some(workspace) = failed.workspace_id.as_deref() else {
                        break;
                    };
                    let repo = server
                        .crud_store
                        .app_projects(workspace, &failed.principal_id);
                    match repo.environment(&failed.copy_id).await {
                        Ok(Some(row))
                            if row.version == failed.version
                                && row.metadata_json == failed.metadata_json => {}
                        Err(_) => continue,
                        _ => break,
                    }
                    if halt(&server, &s, true).await.is_err() {
                        continue;
                    }
                    s.state = "removed".into();
                    if s.put(&repo, &c, failed.version).await.is_ok() {
                        break;
                    }
                }
            });
        }
        if let Some(code) = provision::disk_error(&e) {
            bail!(code)
        }
        if e.downcast_ref::<MicrosandboxError>().is_some() {
            bail!("apps.env_boot")
        }
        return Err(e);
    }
    s.state = if removing {
        "removed"
    } else if starting {
        "running"
    } else {
        "stopped"
    }
    .into();
    s.last = Some((key, hash));
    let next = match s.put(&repo, &c, pending.version).await {
        Ok(row) => row,
        Err(e) => {
            let _ = halt(&h.processor, &s, false).await;
            return Err(e);
        }
    };
    Ok(s.status(&h.processor, &next).await)
}
pub(in crate::message::apps::tools) async fn run(
    h: &AppsHandler,
    name: &str,
    a: Access,
    req: Request,
) -> Result<Value> {
    let repo = owner(h, &a);
    let p = &h.processor;
    ensure!(
        registry(p).ready.load(Ordering::Acquire),
        "apps.unavailable"
    );
    let out = match req {
        Request::Create(r) => allocate(h, &a, r).await?,
        Request::List(r) => {
            let rows = repo
                .environment_page(r.after.as_deref(), false, false)
                .await?;
            let mut page = vec![];
            for row in &rows {
                let s = Spec::parse(row)?;
                if s.state != "removed" {
                    page.push(s.status(p, row).await)
                }
            }
            json!({"environments":page,"next_after":rows.last().filter(|_|rows.len()==PAGE_SIZE).map(|r|&r.copy_id)})
        }
        Request::Get(r) => {
            let (row, s) = lookup(&repo, &r.env_id).await?;
            s.status(p, &row).await
        }
        Request::Start(r) | Request::Stop(r) | Request::Restart(r) | Request::Remove(r) => {
            // Keep ownership until the SDK transition has settled even if a CLI
            // connection closes before receiving its result.
            let handler = (*h).clone();
            let op = name.to_owned();
            let access = Access {
                principal: a.principal.clone(),
                local: a.local,
                operations: a.operations.clone(),
            };
            registry(p)
                .transitions
                .spawn(async move { transition(&handler, &op, &access, r).await })
                .await??
        }
        other => process::run(h, name, &repo, other).await?,
    };
    let current = h.authorize(name).await?;
    ensure!(
        current.principal.principal_id == a.principal.principal_id
            && current.principal.session_id == a.principal.session_id,
        "apps.unavailable"
    );
    Ok(out)
}
