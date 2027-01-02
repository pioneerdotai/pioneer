//! App execution ownership, reconciliation and VM admission.
use super::super::packages::app_install_key;
use super::super::*;
use super::host_capacity::{
    MEMORY_HIERARCHY_UNAVAILABLE, MemoryCharge, SandboxLimits, admit_for_memory,
};
use super::idle::{AppActivity, AppActivityHold};
use super::prefetch::ImagePrefetch;
use super::provision;
use super::storage::AppInstallAdmission;
use anyhow::{Context, Result, bail};
use microsandbox::Context as _;
use pioneer_observability::{
    app_startup::AppTrace,
    scenario::{Correlation, Outcome},
};
use sha2::Digest;
use std::collections::BTreeMap;
use tokio_util::sync::CancellationToken;

mod credentials;
mod guest;
mod resources;
pub(super) mod workflow;

const ROOT_DISK_MIB: u32 = 1024;

#[derive(Clone, Default, serde::Serialize)]
pub(crate) struct RuntimeStatus {
    pub state: String,
    pub failure: Option<String>,
    pub execution_id: Option<String>,
}
struct SdkCreation {
    task: JoinHandle<Result<OwnedSandbox>>,
    stop: CancellationToken,
}

async fn finish_sdk_creation<T>(
    mut task: JoinHandle<microsandbox::MicrosandboxResult<T>>,
    stop: CancellationToken,
) -> Result<T> {
    tokio::select! {
        biased;
        result = &mut task => Ok(result??),
        _ = stop.cancelled() => {
            task.abort();
            let _ = task.await;
            bail!("apps.cancelled");
        }
    }
}

struct OwnedSandbox {
    sandbox: microsandbox::Sandbox,
    // The returned SDK agent connection is bound to this runtime.
    worker: Option<tokio::runtime::Runtime>,
}

impl std::ops::Deref for OwnedSandbox {
    type Target = microsandbox::Sandbox;

    fn deref(&self) -> &Self::Target {
        &self.sandbox
    }
}

impl Drop for OwnedSandbox {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            // Successful creation has already settled; the VM owner has
            // finished using the agent connection before dropping this handle.
            worker.shutdown_background();
        }
    }
}

#[derive(Clone)]
struct AppUpstream {
    execution_id: String,
    address: std::net::SocketAddr,
    credential: pioneer_protocol::AuthSecretString,
    cancellation: CancellationToken,
}

struct Execution {
    test_installation: bool,
    services: Option<pioneer_app_resources::Lease>,
    activity: Arc<AppActivity>,
    reservation: Arc<Mutex<Option<VmReservation>>>,
    vm_pending: Arc<AtomicBool>,
    sandbox: Arc<RwLock<Option<Arc<OwnedSandbox>>>>,
    creation: Arc<Mutex<Option<SdkCreation>>>,
    logs: Arc<std::sync::Mutex<std::collections::VecDeque<String>>>,
    revision: i64,
    startup: Correlation,
    cancel: CancellationToken,
    task: Arc<Mutex<Option<JoinHandle<()>>>>,
    status: Arc<RwLock<RuntimeStatus>>,
    upstream: Arc<RwLock<Option<AppUpstream>>>,
}

impl Execution {
    fn cleanup_pending(&self) -> bool {
        self.vm_pending.load(Ordering::Acquire)
            || self
                .services
                .as_ref()
                .is_some_and(|lease| lease.needs_revoke())
    }
}

struct VmReservation {
    bytes: u64,
}

#[derive(Default)]
pub(crate) struct AppRuntime {
    #[cfg(test)]
    pub(in crate::message) update_probe:
        std::sync::Mutex<Option<fn(&std::path::Path) -> Result<()>>>,
    executions: Mutex<BTreeMap<String, Execution>>,
    failures: Mutex<BTreeMap<String, RuntimeStatus>>,
    // Keep the suspended revision until a package transition. During wake its
    // last verified MCP catalogue remains usable while the session reconnects.
    suspended: Mutex<BTreeMap<String, i64>>,
    changed: tokio::sync::watch::Sender<()>,
    worker: Mutex<Option<(CancellationToken, JoinHandle<()>)>>,
    launch: Mutex<()>,
    image_prefetch: ImagePrefetch,
    pub(super) setup: Mutex<()>,
    pub(super) environments: super::tools::environment::Registry,
    additional: std::sync::Mutex<BTreeMap<String, u64>>,
    pub(super) backend: tokio::sync::OnceCell<Arc<microsandbox::LocalContext>>,
    bootstrap_failure: RwLock<Option<String>>,
    pub(super) recovered: AtomicBool,
    workflow_jobs: tokio_util::task::TaskTracker,
    test_jobs: tokio_util::task::TaskTracker,
}
impl AppRuntime {
    #[cfg(test)]
    pub(in crate::message) fn set_test_recovery(&self, ready: bool) -> bool {
        self.recovered.swap(ready, Ordering::AcqRel)
    }
    pub(super) async fn admit_test_job(
        &self,
    ) -> Result<tokio_util::task::task_tracker::TaskTrackerToken> {
        let worker = self.worker.lock().await;
        #[cfg(not(test))]
        anyhow::ensure!(worker.is_some(), "apps.runtime_unavailable");
        let token = self.test_jobs.token();
        drop(worker);
        Ok(token)
    }

    /// Inspect the existing backend only. Setup and image pulls belong to
    /// launch, and the status is unknown before backend initialization.
    pub(super) async fn runtime_installed(&self) -> Option<bool> {
        let backend = self.backend.get()?.clone();
        tokio::task::spawn_blocking(move || provision::ready(&backend))
            .await
            .ok()
    }

    pub(super) async fn recovery_state(&self) -> &'static str {
        if self.recovered.load(Ordering::Acquire) {
            "recovered"
        } else if self.bootstrap_failure.read().await.is_some() {
            "failed"
        } else {
            "pending"
        }
    }

    #[cfg(test)]
    pub(in crate::message) async fn seed_ready_for_app_test(
        &self,
        parent: &pioneer_crud::PackageRecord,
        upstream: Option<std::net::SocketAddr>,
    ) -> (String, CancellationToken) {
        let execution_id = pioneer_protocol::generate_id(21);
        let cancel = CancellationToken::new();
        let upstream = upstream.map(|address| AppUpstream {
            execution_id: execution_id.clone(),
            address,
            credential: pioneer_protocol::AuthSecretString::new("test-upstream"),
            cancellation: cancel.child_token(),
        });
        self.executions.lock().await.insert(
            parent.id.clone(),
            Execution {
                test_installation: super::testing::is_test(parent),
                services: None,
                activity: Arc::new(AppActivity::default()),
                reservation: Arc::new(Mutex::new(None)),
                vm_pending: Arc::new(AtomicBool::new(false)),
                sandbox: Arc::new(RwLock::new(None)),
                creation: Arc::new(Mutex::new(None)),
                logs: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
                startup: Correlation::default(),
                revision: parent.revision,
                cancel: cancel.clone(),
                task: Arc::new(Mutex::new(None)),
                status: Arc::new(RwLock::new(RuntimeStatus {
                    state: "ready".into(),
                    execution_id: Some(execution_id.clone()),
                    failure: None,
                })),
                upstream: Arc::new(RwLock::new(upstream)),
            },
        );
        (execution_id, cancel)
    }

    pub(super) async fn startup_correlation(
        &self,
        app: &str,
        revision: i64,
    ) -> Option<Correlation> {
        self.executions
            .lock()
            .await
            .get(app)
            .filter(|execution| execution.revision == revision && !execution.cancel.is_cancelled())
            .map(|execution| execution.startup.clone())
    }

    pub(super) async fn is_cleaning_up(&self, app: &str) -> bool {
        let execution = self.executions.lock().await.get(app).map(|execution| {
            (
                execution.cancel.is_cancelled(),
                execution.status.clone(),
                execution.cleanup_pending(),
            )
        });
        if let Some((stopping, status, pending)) = execution {
            return stopping || (status.read().await.state == "failed" && pending);
        }
        false
    }

    pub(crate) async fn status(&self, app: &str) -> RuntimeStatus {
        let status = self
            .executions
            .lock()
            .await
            .get(app)
            .map(|e| e.status.clone());
        if let Some(status) = status {
            return status.read().await.clone();
        }
        if let Some(status) = self.failures.lock().await.get(app).cloned() {
            return status;
        }
        let failure = self.bootstrap_failure.read().await.clone();
        RuntimeStatus {
            state: if failure.is_some() {
                "failed"
            } else {
                "stopped"
            }
            .into(),
            failure,
            execution_id: None,
        }
    }
    pub(crate) async fn logs(&self, app: &str) -> Vec<String> {
        let logs = self
            .executions
            .lock()
            .await
            .get(app)
            .map(|e| e.logs.clone());
        logs.map(|logs| {
            logs.lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .cloned()
                .collect()
        })
        .unwrap_or_default()
    }
    pub(crate) async fn upstream(
        &self,
        app: &str,
        execution_id: Option<&str>,
    ) -> Option<(
        std::net::SocketAddr,
        pioneer_protocol::AuthSecretString,
        CancellationToken,
    )> {
        let (upstream, cancel) = self
            .executions
            .lock()
            .await
            .get(app)
            .map(|e| (e.upstream.clone(), e.cancel.clone()))?;
        let upstream = upstream.read().await.clone()?;
        (!cancel.is_cancelled()
            && !upstream.cancellation.is_cancelled()
            && execution_id.is_none_or(|id| upstream.execution_id == id))
        .then_some((upstream.address, upstream.credential, upstream.cancellation))
    }

    async fn hold(&self, parent: &pioneer_crud::PackageRecord) -> Option<AppActivityHold> {
        self.executions
            .lock()
            .await
            .get(&parent.id)
            .filter(|execution| {
                execution.revision == parent.revision && !execution.cancel.is_cancelled()
            })
            .map(|execution| execution.activity.hold())
    }
}
impl MessageProcessor {
    pub(crate) fn app_runtime_changes(&self) -> tokio::sync::watch::Receiver<()> {
        self.app_runtime.changed.subscribe()
    }

    pub(in crate::message) async fn app_has_suspended_revision(
        &self,
        parent: &pioneer_crud::PackageRecord,
    ) -> bool {
        self.app_runtime.suspended.lock().await.get(&parent.id) == Some(&parent.revision)
    }

    // The package lock is shared with idle expiry and all foreground mutation.
    // Only this admission point can add new holds to a hosted execution.
    pub(super) async fn admit_app_use_locked(
        &self,
        parent: &pioneer_crud::PackageRecord,
        retry_failed: bool,
    ) -> Result<Option<AppActivityHold>> {
        anyhow::ensure!(parent.execution_committed(), "apps.unavailable");
        if super::dev::is_dev(parent) {
            return Ok(None);
        }
        super::architecture()?;
        let retry_failed =
            retry_failed && self.app_runtime.status(&parent.id).await.state == "failed";
        if !retry_failed && let Some(hold) = self.app_runtime.hold(parent).await {
            return Ok(Some(hold));
        }
        if self.app_runtime.recovered.load(Ordering::Acquire) {
            let token = self
                .app_runtime
                .worker
                .lock()
                .await
                .as_ref()
                .map(|(token, _)| token.clone());
            if let Some(token) = token {
                self.scoped_with_database_class(PostgresWriteClass::Maintenance)
                    .reconcile_app_with_parent_guard(
                        parent.clone(),
                        &token,
                        true,
                        retry_failed,
                        None,
                    )
                    .await?;
            }
        }
        Ok(self.app_runtime.hold(parent).await)
    }

    async fn wait_until_app_idle(
        &self,
        parent: &pioneer_crud::PackageRecord,
        cancel: &CancellationToken,
        activity: &AppActivity,
    ) {
        let mut policy = self.app_idle_settings.subscribe();
        let mut catalogs = self.mcp_service.subscribe_catalog_publication();
        // Short idle policies still give the hosted MCP actor two minutes
        // after VM readiness to collect and durably publish its first catalogue.
        let catalog_deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        let deadline = |policy: &super::idle::AppIdleSettings| {
            policy
                .timeout(&parent.workspace_id, &parent.id)
                .zip(activity.idle_since())
                .map(|(timeout, since)| since + timeout)
        };
        loop {
            let due = deadline(&policy.borrow_and_update());
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = policy.changed() => continue,
                _ = activity.changed.notified() => continue,
                _ = async {
                    match due {
                        Some(due) => tokio::time::sleep_until(due).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {}
            }

            let mutation = self.plugin_mutation_lock(&parent.id).await;
            let _guard = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                guard = mutation.lock_owned() => guard,
            };
            // A use or settings change may have landed while this task waited.
            let due = deadline(&policy.borrow());
            if due.is_some_and(|due| due <= tokio::time::Instant::now()) {
                // Subscribe before reading so publication between the read
                // and the wait cannot leave an eligible App running forever.
                if !super::testing::is_test(parent)
                    && tokio::time::Instant::now() < catalog_deadline
                {
                    drop(catalogs.borrow_and_update());
                    let available = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return,
                        _ = tokio::time::sleep_until(catalog_deadline) => Ok(true),
                        result = self.mcp_service.app_initial_catalogs_available(&self.crud_store, parent) => result,
                    };
                    if !matches!(available, Ok(true)) {
                        drop(_guard);
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return,
                            _ = policy.changed() => {},
                            _ = activity.changed.notified() => {},
                            _ = catalogs.changed() => {},
                            _ = tokio::time::sleep_until(catalog_deadline) => {},
                            _ = tokio::time::sleep(Duration::from_secs(1)), if available.is_err() => {},
                        }
                        continue;
                    }
                }
                // An activity release or policy update can move the deadline
                // while the catalogue check is in flight.
                if !deadline(&policy.borrow()).is_some_and(|due| due <= tokio::time::Instant::now())
                {
                    continue;
                }
                self.app_runtime
                    .suspended
                    .lock()
                    .await
                    .insert(parent.id.clone(), parent.revision);
                cancel.cancel();
                return;
            }
        }
    }

    /// Returns whether a previously unconfirmed VM cleanup was completed.
    pub(in crate::message) async fn stop_app_runtime(&self, app: &str) -> Result<bool> {
        self.stop_dev_view(app).await;
        self.host_api.fence_app(app);
        let execution = self.app_runtime.executions.lock().await.get(app).map(|e| {
            (
                e.cancel.clone(),
                e.vm_pending.clone(),
                e.task.clone(),
                e.status.clone(),
                e.services.clone(),
            )
        });
        let Some((cancel, pending, task, status, services)) = execution else {
            self.app_runtime.failures.lock().await.remove(app);
            return Ok(false);
        };
        cancel.cancel();
        // Independent callers share the same stop barrier; none can publish
        // removal or replacement while another caller still awaits this VM.
        let mut join = AppTrace::start("stop.join_execution");
        let mut joining = task.lock().await;
        if let Some(handle) = joining.as_mut() {
            let _ = handle.await;
            joining.take();
        }
        join.finish(Outcome::Returned);
        let retried_cleanup = pending.load(Ordering::Acquire);
        let trace = AppTrace::start("stop.cleanup_execution");
        let cleanup = self.cleanup_execution(app, &pending, &services).await;
        trace.result(&cleanup);
        if cleanup.is_err() {
            *status.write().await = RuntimeStatus {
                state: "failed".into(),
                failure: Some("apps.runtime_cleanup_not_confirmed".into()),
                execution_id: None,
            };
            bail!("apps.runtime_cleanup_not_confirmed");
        }
        let mut executions = self.app_runtime.executions.lock().await;
        if executions
            .get(app)
            .is_some_and(|e| Arc::ptr_eq(&e.task, &task))
        {
            executions.remove(app);
        }
        drop(executions);
        drop(joining);
        self.app_runtime.failures.lock().await.remove(app);
        Ok(retried_cleanup)
    }

    pub(crate) async fn microsandbox_backend(&self) -> Result<Arc<microsandbox::LocalContext>> {
        let backend = self
            .app_runtime
            .backend
            .get_or_try_init(|| async {
                provision::backend(&self.artifact_runtime_home.join("apps-runtime"))
            })
            .await?;
        Ok(backend.clone())
    }

    pub(crate) async fn start_app_runtimes(&self) {
        let mut worker = self.app_runtime.worker.lock().await;
        if worker.is_some() {
            return;
        }
        if let Err(error) = super::architecture() {
            *self.app_runtime.bootstrap_failure.write().await = Some(error.to_string());
            return;
        }
        let cancel = CancellationToken::new();
        let child = cancel.clone();
        let owner = self.scoped_with_database_class(PostgresWriteClass::Maintenance);
        let task = tokio::spawn(async move {
            loop {
                if child.is_cancelled() {
                    return;
                }
                let recovery = async {
                    let backend = owner.microsandbox_backend().await?;
                    provision::recover(backend, &child).await
                }
                .await;
                if recovery.is_ok() {
                    break;
                }
                tracing::warn!("App SDK recovery cleanup was not confirmed; retrying");
                *owner.app_runtime.bootstrap_failure.write().await =
                    Some("apps.runtime_cleanup_not_confirmed".into());
                tokio::select! {
                    _ = child.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(10)) => {},
                }
            }
            *owner.app_runtime.bootstrap_failure.write().await = None;
            // No execution survives the private-home VM fence above. Stale
            // bootstrap directories contain only revoked execution credentials.
            loop {
                let stale_root = owner.artifact_runtime_home.join("app-executions");
                let cleanup = super::super::package_delivery::prepare_cancellable(move |cancel| {
                    if !stale_root.exists() {
                        return Ok(());
                    }
                    let metadata = std::fs::symlink_metadata(&stale_root)?;
                    anyhow::ensure!(
                        metadata.is_dir() && !metadata.file_type().is_symlink(),
                        "apps.invalid_execution_root"
                    );
                    for entry in std::fs::read_dir(&stale_root)? {
                        super::super::package_delivery::check_preparation(&cancel)?;
                        let entry = entry?;
                        let name = entry.file_name();
                        let Some(name) = name.to_str().filter(|name| {
                            name.len() == 21
                                && name
                                    .bytes()
                                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                        }) else {
                            continue;
                        };
                        let path = stale_root.join(name);
                        if entry.file_type()?.is_dir() {
                            std::fs::remove_dir_all(path)?;
                        }
                    }
                    Ok(())
                });
                if tokio::select! { _ = child.cancelled() => return, result = cleanup => result }
                    .is_ok()
                {
                    break;
                }
                *owner.app_runtime.bootstrap_failure.write().await =
                    Some("apps.execution_bootstrap_recovery_failed".into());
                tracing::warn!("App execution bootstrap recovery failed; retrying");
                tokio::select! {
                    _ = child.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(10)) => {},
                }
            }
            *owner.app_runtime.bootstrap_failure.write().await = None;
            super::tools::environment::recover(&owner).await;
            owner.app_runtime.recovered.store(true, Ordering::Release);
            owner.app_runtime.changed.send_replace(());
            let database = owner.crud_store.database_connection();
            let mut changes = database.work_signal("apps.lifecycle").subscribe();
            let mut prefetch = tokio::task::JoinSet::new();
            let mut prefetch_started = false;
            loop {
                if child.is_cancelled() {
                    break;
                }
                let admitted = tokio::select! { _ = child.cancelled() => break, result = changes.begin_pass(&database) => result };
                if admitted.is_err() {
                    tokio::select! { _ = child.cancelled() => break, _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
                    continue;
                }
                let pending_environment = super::tools::environment::orphan_cleanup(&owner)
                    .await
                    .is_err();
                if pending_environment {
                    tracing::warn!("Pending App environment cleanup");
                }
                let through = match owner.crud_store.app_runtime_frontier().await {
                    Ok(frontier) => frontier.unwrap_or_default(),
                    Err(_) => {
                        tokio::select! { _ = child.cancelled() => break, _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
                        continue;
                    }
                };
                let mut after = String::new();
                let mut seen = HashSet::new();
                let mut complete = true;
                let mut preferred = Vec::new();
                loop {
                    let page = match owner.crud_store.app_runtime_page(&after, &through).await {
                        Ok(p) => p,
                        Err(_) => {
                            complete = false;
                            break;
                        }
                    };
                    if page.is_empty() {
                        break;
                    }
                    for (id, parent) in page {
                        after = id.clone();
                        seen.insert(id.clone());
                        if child.is_cancelled() {
                            complete = false;
                            break;
                        }
                        if let Some(parent) = parent {
                            if !prefetch_started
                                && parent.state == "interrupted"
                                && Box::pin(owner.recover_crashed_activation(&parent))
                                    .await
                                    .is_err()
                            {
                                tracing::warn!("Interrupted App activation still needs recovery");
                            }
                            if !prefetch_started
                                && parent.state == "installed"
                                && !super::dev::is_dev(&parent)
                                && let Some(environment) = parent
                                    .app_manifest_json
                                    .as_deref()
                                    .and_then(|json| {
                                        pioneer_apps::AppManifest::parse(json.as_bytes()).ok()
                                    })
                                    .and_then(|manifest| {
                                        manifest.runtime().map(|runtime| runtime.environment)
                                    })
                                && !preferred.contains(&environment)
                            {
                                preferred.push(environment);
                            }
                            if owner.reconcile_app(parent, &child).await.is_err() {
                                complete = false;
                                break;
                            }
                        } else {
                            let _ = owner.stop_app_runtime(&id).await;
                        }
                    }
                    tokio::task::yield_now().await;
                }
                if !complete {
                    tokio::select! { _ = child.cancelled() => break, _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
                    continue;
                }
                if !prefetch_started && let Some(backend) = owner.app_runtime.backend.get().cloned()
                {
                    prefetch_started = true;
                    let runtime = owner.app_runtime.clone();
                    let cancel = child.clone();
                    prefetch.spawn(async move {
                        runtime.image_prefetch.run(backend, preferred, cancel).await;
                    });
                }
                let test_deadline = owner.sweep_app_tests().await;
                let absent: Vec<_> = owner
                    .app_runtime
                    .executions
                    .lock()
                    .await
                    .iter()
                    .filter(|(id, e)| !e.test_installation && !seen.contains(*id))
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in absent {
                    let _ = owner.stop_app_runtime(&id).await;
                }
                owner
                    .app_runtime
                    .suspended
                    .lock()
                    .await
                    .retain(|id, _| seen.contains(id));
                let has_pending_stop = owner
                    .app_runtime
                    .executions
                    .lock()
                    .await
                    .values()
                    .any(|e| e.cancel.is_cancelled() && e.cleanup_pending());
                tokio::select! {
                    _ = child.cancelled() => break,
                    _ = changes.changed() => {},
                    _ = tokio::time::sleep(test_deadline.min(Duration::from_secs(60))) => {},
                    // Retry while a VM or resource grant remains unconfirmed.
                    _ = tokio::time::sleep(Duration::from_secs(10)), if has_pending_stop || pending_environment => {}
                }
            }
            // The child token stops new prefetch work. Join any dispatched
            // pull so detached SDK layer writes settle before its admission drops.
            while prefetch.join_next().await.is_some() {}
        });
        *worker = Some((cancel, task));
    }
    pub(crate) async fn shutdown_app_runtimes(&self) {
        let worker = self.app_runtime.worker.lock().await.take();
        if let Some((cancel, task)) = worker {
            cancel.cancel();
            let _ = task.await;
        }
        super::tools::environment::shutdown(self).await;
        self.app_runtime.test_jobs.close();
        self.app_runtime.test_jobs.wait().await;
        self.app_runtime.workflow_jobs.close();
        self.app_runtime.workflow_jobs.wait().await;
        self.app_runtime.recovered.store(false, Ordering::Release);
        let ids: Vec<_> = self
            .app_runtime
            .executions
            .lock()
            .await
            .keys()
            .cloned()
            .collect();
        for id in ids {
            if self.stop_app_runtime(&id).await.is_err() {
                tracing::error!("App VM cleanup was not confirmed during shutdown");
            }
        }
    }
    async fn reconcile_app(
        &self,
        parent: pioneer_crud::PackageRecord,
        shutdown: &CancellationToken,
    ) -> Result<()> {
        if super::dev::is_dev(&parent) {
            return Ok(());
        }
        let mutation = self.plugin_mutation_lock(&parent.id).await;
        let _guard = tokio::select! { _ = shutdown.cancelled() => return Ok(()), guard = mutation.lock_owned() => guard };
        let current = self
            .crud_store
            .find_package_installation(&parent.id)
            .await?;
        if let Some(current) =
            current.filter(|record| record.kind == pioneer_protocol::PackageKind::App)
        {
            self.reconcile_app_with_parent_guard(current, shutdown, false, false, None)
                .await
        } else {
            let _ = self.stop_app_runtime(&parent.id).await;
            Ok(())
        }
    }

    pub(in crate::message) async fn start_committed_app(
        &self,
        guard: &super::super::packages::PluginMutationGuard,
    ) {
        let parent = guard.parent();
        if parent.kind != pioneer_protocol::PackageKind::App
            || !parent.enabled
            || parent.state != "installed"
            || super::dev::is_dev(parent)
            || !self.app_runtime.recovered.load(Ordering::Acquire)
        {
            return;
        }
        let token = self
            .app_runtime
            .worker
            .lock()
            .await
            .as_ref()
            .map(|(token, _)| token.clone());
        if let Some(token) = token {
            // The request still owns parent admission. Reuse reconciliation
            // so package verification can start alongside the RPC projection.
            let launch = AppTrace::start("startup.committed_handoff");
            let runtime = self.scoped_with_database_class(PostgresWriteClass::Maintenance);
            let result = launch
                .correlation()
                .scope(runtime.reconcile_app_with_parent_guard(
                    parent.clone(),
                    &token,
                    true,
                    false,
                    None,
                ))
                .await;
            launch.result(&result);
        }
    }

    /// Launch the exact candidate under the mutation guard. The database
    /// continues to reject view, Turn and MCP admission until activation.
    pub(in crate::message) async fn probe_app_update(
        &self,
        parent: &pioneer_crud::PackageRecord,
        admission: Arc<AppInstallAdmission>,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        let worker = self
            .app_runtime
            .worker
            .lock()
            .await
            .as_ref()
            .map(|(token, _)| token.clone());
        #[cfg(test)]
        if let Some(probe) = *self.app_runtime.update_probe.lock().unwrap() {
            return probe(std::path::Path::new(&parent.data_path));
        }
        let worker = worker.context("apps.runtime_probe_failed")?;
        let mut changes = self.app_runtime_changes();
        let probe = async {
            self.reconcile_app_with_parent_guard(
                parent.clone(),
                &worker,
                true,
                false,
                Some(admission),
            )
            .await?;
            let cancel = self
                .app_runtime
                .executions
                .lock()
                .await
                .get(&parent.id)
                .filter(|e| e.revision == parent.revision)
                .map(|e| e.cancel.clone())
                .context("apps.runtime_probe_failed")?;
            let abort = cancel.clone().drop_guard();
            loop {
                let status = self.app_runtime.status(&parent.id).await;
                match status.state.as_str() {
                    "ready" if !cancel.is_cancelled() && status.execution_id.is_some() => {
                        let _ = abort.disarm();
                        return Ok(());
                    }
                    "failed" | "stopped" => bail!("apps.runtime_probe_failed"),
                    _ => {}
                }
                tokio::select! {
                    _ = worker.cancelled() => bail!("apps.runtime_probe_failed"),
                    _ = cancel.cancelled() => bail!("apps.runtime_probe_failed"),
                    result = changes.changed() => {result.context("apps.runtime_probe_failed")?;}
                }
            }
        };
        tokio::time::timeout_at(deadline, probe)
            .await
            .context("apps.runtime_probe_failed")?
    }

    async fn reconcile_app_with_parent_guard(
        &self,
        parent: pioneer_crud::PackageRecord,
        shutdown: &CancellationToken,
        demand: bool,
        retry_failed: bool,
        validation: Option<Arc<AppInstallAdmission>>,
    ) -> Result<()> {
        if shutdown.is_cancelled() {
            return Ok(());
        }
        let workspace = pioneer_crud::resolve_workspace_authorization_scope(
            &self.crud_store.database_connection(),
            &parent.workspace_id,
        )
        .await?;
        let active = parent.enabled
            && (parent.execution_committed() || validation.is_some())
            && workspace.is_some_and(|scope| scope.is_active);
        if active && parent.registry_cleanup_pending() {
            self.recover_app_skill_locks(&parent).await?;
        }
        let manifest = parent
            .app_manifest_json
            .as_deref()
            .and_then(|v| pioneer_apps::AppManifest::parse(v.as_bytes()).ok());
        if active && manifest.is_none() {
            if self.stop_app_runtime(&parent.id).await.is_ok() {
                self.app_runtime.failures.lock().await.insert(
                    parent.id,
                    RuntimeStatus {
                        state: "failed".into(),
                        failure: Some("apps.invalid_manifest".into()),
                        execution_id: None,
                    },
                );
            }
            return Ok(());
        }
        let active = active && manifest.as_ref().is_some_and(|m| m.runtime().is_some());
        let trigger = self
            .app_storage
            .take_startup_trace(&parent.id, parent.revision);
        let same = self
            .app_runtime
            .executions
            .lock()
            .await
            .get(&parent.id)
            .filter(|e| e.revision == parent.revision && !e.cancel.is_cancelled())
            .map(|e| (e.status.clone(), e.cleanup_pending()));
        if active
            && let Some((status, pending)) = same
            && (!retry_failed || status.read().await.state != "failed" || pending)
        {
            return Ok(());
        }
        let Ok(retried_cleanup) = self.stop_app_runtime(&parent.id).await else {
            return Ok(());
        };
        let suspended = {
            let mut suspended = self.app_runtime.suspended.lock().await;
            if !active || suspended.get(&parent.id) != Some(&parent.revision) {
                suspended.remove(&parent.id);
                false
            } else {
                true
            }
        };
        if !active {
            return Ok(());
        }
        if suspended && !demand && self.app_auto_unload_enabled(&parent.workspace_id, &parent.id) {
            if retried_cleanup {
                self.publish_app_runtime_changed(&parent, None).await;
            }
            return Ok(());
        }
        let mut startup = if let Some(mut trigger) = trigger {
            trigger.finish(Outcome::Confirmed);
            trigger.stage("startup")
        } else {
            AppTrace::start("startup")
        };
        let startup_correlation = startup.correlation();
        let reservation = Arc::new(Mutex::new(None));
        let vm_pending = Arc::new(AtomicBool::new(false));
        let sandbox = Arc::new(RwLock::new(None));
        let creation = Arc::new(Mutex::new(None));
        let logs = Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new()));
        let cancel = shutdown.child_token();
        let status = Arc::new(RwLock::new(RuntimeStatus {
            state: "preparing".into(),
            ..Default::default()
        }));
        let upstream = Arc::new(RwLock::new(None));
        let activity = Arc::new(AppActivity::default());
        let execution_activity = activity.clone();
        let owner = self.clone();
        let record = parent.clone();
        let token = cancel.clone();
        let progress = status.clone();
        let endpoint = upstream.clone();
        let vm_reservation = reservation.clone();
        let pending = vm_pending.clone();
        let sandbox_handle = sandbox.clone();
        let creation_handle = creation.clone();
        let output = logs.clone();
        let lease = self.app_resources.execution(&record);
        let services = lease.clone();
        // Publish the execution before its spawned owner can inspect the
        // catalog or run cleanup after a failed creation.
        let mut executions = self.app_runtime.executions.lock().await;
        if shutdown.is_cancelled() {
            return Ok(());
        }
        let task = tokio::spawn(async move {
            let app_id = record.id.clone();
            let workspace_id = record.workspace_id.clone();
            let result = std::panic::AssertUnwindSafe(owner.run_app(
                record.clone(),
                &services,
                validation,
                &token,
                &progress,
                &endpoint,
                &execution_activity,
                &pending,
                &sandbox_handle,
                &creation_handle,
                &vm_reservation,
                &output,
                &mut startup,
            ))
            .catch_unwind()
            .await;
            // Covers failed bootstrap, panic, cancellation and the final idle stop.
            let mut cleanup = owner.cleanup_execution(&app_id, &pending, &services).await;
            startup.finish(if token.is_cancelled() {
                Outcome::CancelledWaiter
            } else {
                Outcome::Failed
            });
            if !pending.load(Ordering::Acquire) {
                vm_reservation.lock().await.take();
            }
            *endpoint.write().await = None;
            owner.app_runtime.changed.send_replace(());
            if let Some(views) = owner.view_grant_service() {
                views.invalidate_app_views(&workspace_id, Some(&app_id), None);
            }
            let mut state = progress.write().await;
            state.state = if token.is_cancelled() && cleanup.is_ok() {
                "stopped"
            } else {
                "failed"
            }
            .into();
            if let Ok(Err(error)) = &result
                && let Some(code) = provision::disk_error(error)
            {
                state.failure = Some(code.into());
            } else if cleanup.is_err() {
                state.failure = Some("apps.runtime_cleanup_not_confirmed".into());
            } else if !token.is_cancelled() {
                state.failure = Some(
                    match &result {
                        Ok(Err(error)) => match error.to_string().as_str() {
                            "apps.unsupported_host_platform" => "apps.unsupported_host_platform",
                            "apps.virtualization_unavailable" => "apps.virtualization_unavailable",
                            "apps.crash_budget_exhausted" => "apps.crash_budget_exhausted",
                            "apps.startup_timeout" => "apps.startup_timeout",
                            "apps.connection_capacity" => "apps.connection_capacity",
                            "apps.bundled_postgres_required" => "apps.bundled_postgres_required",
                            "apps.kividb_start_failed"
                            | "apps.kividb_unavailable"
                            | "apps.kividb_lua_required" => "apps.kividb_unavailable",
                            MEMORY_HIERARCHY_UNAVAILABLE => MEMORY_HIERARCHY_UNAVAILABLE,
                            _ => "apps.execution_failed",
                        },
                        _ => "apps.execution_failed",
                    }
                    .into(),
                );
            }
            drop(state);
            owner.app_runtime.changed.send_replace(());
            owner.publish_app_runtime_changed(&record, None).await;
            // The stop barrier inherits any unconfirmed grants and VM cleanup.
            while cleanup.is_err() {
                tokio::select! {
                    biased;
                    _ = token.cancelled() => break,
                    _ = tokio::time::sleep(provision::CLEANUP_RETRY) => {},
                }
                cleanup = owner.cleanup_execution(&app_id, &pending, &services).await;
            }
            owner
                .crud_store
                .database_connection()
                .work_signal("apps.lifecycle")
                .notify();
        });
        let test_installation = super::testing::is_test(&parent);
        executions.insert(
            parent.id,
            Execution {
                test_installation,
                services: lease,
                activity,
                reservation,
                vm_pending,
                sandbox,
                creation,
                logs,
                revision: parent.revision,
                startup: startup_correlation,
                cancel,
                task: Arc::new(Mutex::new(Some(task))),
                status,
                upstream,
            },
        );
        Ok(())
    }
    async fn cleanup_execution(
        &self,
        app: &str,
        pending: &AtomicBool,
        services: &Option<pioneer_app_resources::Lease>,
    ) -> Result<()> {
        let revoked = resources::revoke(services).await;
        if pending.load(Ordering::Acquire) {
            self.cleanup_app_vm(app).await?;
            pending.store(false, Ordering::Release);
        }
        revoked
    }

    async fn cleanup_app_vm(&self, app: &str) -> Result<()> {
        let execution = self
            .app_runtime
            .executions
            .lock()
            .await
            .get(app)
            .map(|e| (e.sandbox.clone(), e.creation.clone(), e.reservation.clone()));
        let (slot, creation, reservation) = match execution {
            Some((slot, creation, reservation)) => (Some(slot), Some(creation), Some(reservation)),
            None => (None, None, None),
        };
        if let Some(creation) = creation {
            let mut creating = creation.lock().await;
            if let Some(creation) = creating.as_mut() {
                creation.stop.cancel();
                if let Ok(Ok(sandbox)) = (&mut creation.task).await {
                    if let Some(slot) = &slot {
                        *slot.write().await = Some(Arc::new(sandbox));
                    }
                }
                creating.take();
            }
        }
        let deadline = tokio::time::Instant::now() + provision::CLEANUP_BUDGET;
        let retained = match &slot {
            Some(slot) => slot.read().await.clone(),
            None => None,
        };
        if let Some(sandbox) = retained {
            provision::cleanup_before(deadline, async {
                sandbox
                    .destroy_with(microsandbox::sandbox::DestroyOptions {
                        force: true,
                        timeout: provision::CLEANUP_BUDGET,
                    })
                    .await?;
                Ok(())
            })
            .await?;
        } else {
            // Interrupted creation may have published its SDK catalog record
            // before returning a handle. Recover that same named local resource.
            let backend = self
                .app_runtime
                .backend
                .get()
                .context("apps.runtime_unavailable")?
                .clone();
            let name = format!(
                "pioneer-app-{}",
                hex::encode(sha2::Sha256::digest(app.as_bytes()))
            );
            provision::remove(backend, &name, deadline).await?;
        }
        if let Some(slot) = slot {
            slot.write().await.take();
        }
        if let Some(reservation) = reservation {
            reservation.lock().await.take();
        }
        Ok(())
    }

    async fn wait_for_launch<F>(
        &self,
        parent: &pioneer_crud::PackageRecord,
        reservation: &Mutex<Option<VmReservation>>,
        cancel: &CancellationToken,
        status: &RwLock<RuntimeStatus>,
        trace: &AppTrace,
        validation: Option<&Arc<AppInstallAdmission>>,
        check_memory: impl Fn() -> F,
    ) -> Result<(Arc<AppInstallAdmission>, SandboxLimits)>
    where
        F: std::future::Future<Output = Result<Result<SandboxLimits, &'static str>>>,
    {
        let app_lock = self
            .app_install_lock(&parent.workspace_id, app_install_key(parent))
            .await;
        let mut reason = "apps.waiting_for_launch";
        let mut wait = trace.stage("startup.admission_wait");
        wait.detail(reason);
        loop {
            let changed = {
                let mut status = status.write().await;
                let changed =
                    status.state != "waiting" || status.failure.as_deref() != Some(reason);
                if changed {
                    *status = RuntimeStatus {
                        state: "waiting".into(),
                        failure: Some(reason.into()),
                        execution_id: None,
                    };
                }
                changed
            };
            if changed {
                self.publish_app_runtime_changed(parent, None).await;
            }
            // A validation launch already owns the very same slug lock.
            let app_install = match validation {
                Some(admission) => admission.clone(),
                None => tokio::select! {
                    biased;
                    _ = cancel.cancelled() => bail!("apps.cancelled"),
                    guard = app_lock.clone().lock_owned() => Arc::new(guard),
                },
            };
            let launch = tokio::select! {
                biased;
                _ = cancel.cancelled() => bail!("apps.cancelled"),
                lock = self.app_runtime.launch.lock() => lock,
            };
            let admission = tokio::select! {
                biased;
                _ = cancel.cancelled() => bail!("apps.cancelled"),
                result = check_memory() => result?,
            };
            match admission {
                Ok(limits) => {
                    *reservation.lock().await = Some(VmReservation {
                        bytes: limits.launch_memory(),
                    });
                    wait.finish(Outcome::Confirmed);
                    return Ok((app_install, limits));
                }
                Err(MEMORY_HIERARCHY_UNAVAILABLE) => {
                    wait.detail(MEMORY_HIERARCHY_UNAVAILABLE);
                    wait.finish(Outcome::Failed);
                    bail!(MEMORY_HIERARCHY_UNAVAILABLE);
                }
                Err(waiting) if waiting != reason => {
                    wait.finish(Outcome::Returned);
                    reason = waiting;
                    wait = trace.stage("startup.admission_wait");
                    wait.detail(reason);
                }
                Err(_) => {}
            }
            // A package mutation must be able to acquire this App and stop
            // the waiting execution while capacity is unavailable.
            drop(launch);
            drop(app_install);
            tokio::select! {
                biased;
                _ = cancel.cancelled() => bail!("apps.cancelled"),
                _ = tokio::time::sleep(Duration::from_secs(1)) => {},
            }
        }
    }

    async fn check_launch(
        &self,
        parent: &pioneer_crud::PackageRecord,
        backend: &microsandbox::LocalContext,
    ) -> Result<Result<SandboxLimits, &'static str>> {
        self.check_vm_budget(Some(&parent.id), backend, None).await
    }
    pub(in crate::message::apps) async fn reserve_guest(
        &self,
        name: &str,
        memory_mib: u32,
        cpus: u8,
    ) -> Result<GuestReservation> {
        let runtime = &self.app_runtime;
        let _guard = runtime.launch.lock().await;
        let backend = runtime.backend.get().context("apps.unavailable")?;
        let limits = self
            .check_vm_budget(None, backend, Some(SandboxLimits { memory_mib, cpus }))
            .await?
            .map_err(anyhow::Error::msg)?;
        let mut extra = runtime.additional.lock().unwrap_or_else(|e| e.into_inner());
        anyhow::ensure!(!extra.contains_key(name), "apps.project_busy");
        extra.insert(name.into(), limits.launch_memory());
        Ok(GuestReservation(Arc::downgrade(runtime), name.into()))
    }
    async fn check_vm_budget(
        &self,
        skip: Option<&String>,
        backend: &microsandbox::LocalContext,
        requested: Option<SandboxLimits>,
    ) -> Result<Result<SandboxLimits, &'static str>> {
        let executions: Vec<_> = self
            .app_runtime
            .executions
            .lock()
            .await
            .iter()
            .filter(|(id, _)| Some(*id) != skip)
            .map(|(_, e)| (e.reservation.clone(), e.sandbox.clone(), e.status.clone()))
            .collect();
        let mut charges = Vec::new();
        for (reservation, sandbox, status) in executions {
            let Some(bytes) = reservation.lock().await.as_ref().map(|r| r.bytes) else {
                continue;
            };
            let ready = match status.read().await.state.as_str() {
                "ready" => sandbox.read().await.as_ref().and_then(|sandbox| {
                    let id = sandbox.id().as_str().strip_prefix("local:")?.parse().ok()?;
                    Some((sandbox.name().to_string(), id))
                }),
                _ => None,
            };
            charges.push(MemoryCharge { bytes, ready });
        }
        let registry = backend.config().metrics_registry_shm_name();
        charges.extend(
            self.app_runtime
                .additional
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .map(|&bytes| MemoryCharge { bytes, ready: None }),
        );
        super::super::package_delivery::prepare(move || match requested {
            None => admit_for_memory(&registry, &charges),
            some => super::host_capacity::admit_limits(&registry, &charges, some),
        })
        .await
    }

    async fn verify_app_package(
        &self,
        parent: &pioneer_crud::PackageRecord,
        cancel: &CancellationToken,
        trace: &AppTrace,
    ) -> Result<pioneer_apps::AppManifest> {
        let root = PathBuf::from(&parent.package_path);
        let expected = parent.package_fingerprint.clone();
        let limits = self
            .package_delivery_context()
            .limits_for_package(parent.kind);
        let preparing = async {
            let validation = trace.stage("startup.package_validation");
            let validation_parent = validation.correlation();
            let result = super::super::package_delivery::prepare_cancellable(move |cancellation| {
                validation_parent.run(|| {
                    pioneer_observability::app_startup::profile("startup.verification_work", || {
                        let snapshot = pioneer_apps::capture_release(&root, limits, || {
                            cancellation.is_cancelled()
                        })?;
                        let package = pioneer_apps::load_for_architecture_cancellable(
                            &snapshot,
                            super::architecture()?,
                            || cancellation.is_cancelled(),
                        )?;
                        anyhow::ensure!(package.tree_digest == expected, "apps.package_changed");
                        Ok(package.manifest)
                    })
                })
            })
            .await;
            validation.result(&result);
            result
        };
        tokio::select! { _ = cancel.cancelled() => bail!("apps.cancelled"), result = preparing => result }
    }

    async fn run_app(
        &self,
        parent: pioneer_crud::PackageRecord,
        services: &Option<pioneer_app_resources::Lease>,
        mut validation: Option<Arc<AppInstallAdmission>>,
        cancel: &CancellationToken,
        status: &Arc<RwLock<RuntimeStatus>>,
        upstream: &Arc<RwLock<Option<AppUpstream>>>,
        activity: &AppActivity,
        pending: &Arc<AtomicBool>,
        sandbox_slot: &Arc<RwLock<Option<Arc<OwnedSandbox>>>>,
        creation_slot: &Arc<Mutex<Option<SdkCreation>>>,
        reservation: &Mutex<Option<VmReservation>>,
        logs: &Arc<std::sync::Mutex<std::collections::VecDeque<String>>>,
        trace: &mut AppTrace,
    ) -> Result<()> {
        let stored = parent.clone();
        let release = super::super::package_delivery::prepare(move || {
            super::release::PublishedRelease::read(&stored).is_some()
        })
        .await?;
        let package = if release {
            pioneer_apps::AppManifest::parse(
                parent
                    .app_manifest_json
                    .as_deref()
                    .context("apps.invalid_manifest")?
                    .as_bytes(),
            )?
        } else {
            self.verify_app_package(&parent, cancel, trace).await?
        };
        let runtime = package.runtime().context("apps.runtime_missing")?;
        let architecture = super::architecture()?;
        let artifact = runtime.artifact(architecture)?;
        let image = provision::image(runtime.environment)?;
        let backend = self
            .app_runtime
            .backend
            .get()
            .context("apps.runtime_unavailable")?
            .clone();
        let name = format!(
            "pioneer-app-{}",
            hex::encode(sha2::Sha256::digest(parent.id.as_bytes()))
        );
        let package_root = tokio::fs::canonicalize(&parent.package_path).await?;
        let data_root = tokio::fs::canonicalize(&parent.data_path).await?;
        let cwd = pioneer_apps::canonical_package_path(&runtime.cwd, "runtime/cwd")?;
        let mut attempts = 0u32;
        while attempts < 5 && !cancel.is_cancelled() {
            if attempts == 0 && !provision::ready(&backend) {
                let (_, preparation_failures) = prepare_with_recovery(cancel, status, || async {
                    let _setup = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => bail!("apps.cancelled"),
                        lock = self.app_runtime.setup.lock() => lock,
                    };
                    if provision::ready(&backend) {
                        return Ok(());
                    }
                    let setup = trace.stage("startup.runtime_setup");
                    let result = provision::prepare(&backend, cancel).await;
                    startup_result(setup, "startup.runtime_setup", None, result)
                })
                .await?;
                attempts += preparation_failures;
            }
            // Admission returns the App guard only after atomically charging
            // memory. The image gate is entered with that guard already held.
            let (app_install, limits) = self
                .wait_for_launch(
                    &parent,
                    reservation,
                    cancel,
                    status,
                    trace,
                    validation.as_ref(),
                    || self.check_launch(&parent, &backend),
                )
                .await?;
            let image_wait = trace.stage("startup.wait_for_image_prefetch");
            let result = tokio::select! {
                biased;
                _ = cancel.cancelled() => Err(anyhow::anyhow!("apps.cancelled")),
                guard = self.app_runtime.image_prefetch.for_launch(runtime.environment) => Ok(guard),
            };
            image_wait.result(&result);
            let (foreground, image_guard) = result?;
            let pull = trace.stage("startup.prepare_image");
            let result =
                super::prefetch::prepare_image(backend.clone(), runtime.environment, true, cancel)
                    .await;
            let image_cache = match startup_result(pull, "startup.prepare_image", None, result) {
                Ok(cache) => cache,
                Err(error) => {
                    reservation.lock().await.take();
                    drop(app_install);
                    drop(image_guard);
                    drop(foreground);
                    if cancel.is_cancelled() {
                        return Ok(());
                    }
                    attempts += 1;
                    if provision::retryable(&error) && attempts < 5 {
                        status.write().await.state = "backoff".into();
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Ok(()),
                            _ = tokio::time::sleep(Duration::from_secs(1u64 << (attempts - 1))) => {},
                        }
                        continue;
                    }
                    return Err(error);
                }
            };
            if cancel.is_cancelled() {
                return Ok(());
            }
            let attempt = attempts;
            attempts += 1;
            let mut attempt_trace = trace.stage("startup.attempt");
            attempt_trace.count("app.attempt", attempt + 1);
            let bootstrap_trace = attempt_trace.stage("startup.bootstrap");
            let execution_id = pioneer_protocol::generate_id(21);
            *status.write().await = RuntimeStatus {
                state: "starting".into(),
                failure: None,
                execution_id: Some(execution_id.clone()),
            };
            self.publish_app_runtime_changed(&parent, None).await;
            let bootstrap_result = async {
                let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
                let address = listener.local_addr()?;
                drop(listener);
                let mut bootstrap_cleanup = super::super::package_delivery::TemporaryDirectory::new()?;
                let bootstrap_root = self
                    .artifact_runtime_home
                    .join("app-executions")
                    .join(&execution_id);
                tokio::fs::create_dir_all(bootstrap_root.parent().context("apps.invalid_path")?)
                    .await?;
                tokio::fs::create_dir(&bootstrap_root).await?;
                bootstrap_cleanup.remove_on_drop(bootstrap_root.clone());
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    tokio::fs::set_permissions(&bootstrap_root, std::fs::Permissions::from_mode(0o700))
                        .await?;
                }
                let port = self
                    .gateway_listen_addr
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_ref()
                    .context("apps.gateway_endpoint_unavailable")?
                    .port();
                let test = super::testing::is_test(&parent);
                let (credential, authority) = self.host_api.issue(
                    parent.id.clone(),
                    parent.workspace_id.clone(),
                    execution_id.clone(),
                    cancel.child_token(),
                );
                authority.test_installation.store(test, Ordering::Release);
                let capabilities: &[&str] = if test { &["host.render"] } else {super::HOST_CAPABILITIES};
                let lease = HostLease {
                    api: self.host_api.clone(),
                    execution: execution_id.clone(),
                };
                let grant = resources::grant(services, package.resources(), &bootstrap_root)
                    .await?;
                let secret = credential.clone();
                let host = serde_json::json!({"endpoint":format!("ws://host.microsandbox.internal:{port}/apps/host"),"credential":credential,"capabilities":capabilities});
                let proxy_credential =
                    pioneer_protocol::AuthSecretString::new(hex::encode(rand::random::<[u8; 32]>()));
                let bootstrap = serde_json::json!({"execution_id":execution_id,"host_api":host,"ui_base_path":"/","ui_proxy":{"credential":proxy_credential}});
                let bootstrap_path = bootstrap_root.join("bootstrap.json");
                let mut options = tokio::fs::OpenOptions::new();
                options.write(true).create_new(true);
                #[cfg(unix)]
                {
                    options.mode(0o600);
                }
                use tokio::io::AsyncWriteExt;
                let mut file = options.open(&bootstrap_path).await?;
                file.write_all(&serde_json::to_vec(&bootstrap)?).await?;
                file.sync_all().await?;
                drop(file);
                let mut policy =
                    microsandbox::NetworkPolicy::from_profiles([microsandbox::NetworkProfile::Public]);
                if test {
                    // Keep only the gateway DNS rule. Explicit host ports below
                    // are the only other egress admitted for a test execution.
                    policy.rules=vec![microsandbox::NetworkRule::allow_dns()];
                }
                let mut host_policy = microsandbox::NetworkPolicy::builder()
                    .egress(|rule| rule.tcp().port(port).allow_host())
                    .build()?;
                host_policy.rules.extend(policy.rules);
                policy.rules = host_policy.rules;
                for service in &grant.ports {
                    let mut allow = microsandbox::NetworkPolicy::builder()
                        .egress(|rule| rule.tcp().port(*service).allow_host())
                        .build()?;
                    allow.rules.extend(policy.rules);
                    policy.rules = allow.rules;
                }
                let mut builder = backend.sandboxes().builder(&name)
                    .image(image.as_str())
                    .pull_policy(microsandbox::sandbox::PullPolicy::Never)
                    .memory(limits.memory_mib)
                    .cpus(limits.cpus)
                    .max_cpus(limits.cpus)
                    .root_disk(ROOT_DISK_MIB)
                    .metrics_sample_interval(Duration::from_secs(1))
                    .user("65532:65532")
                    .label("pioneer.apps", "true")
                    .workdir(format!("/app/{cwd}"))
                    .entrypoint(runtime.command.clone())
                    .cmd(Vec::<String>::new())
                    .volume("/data", |m| m.bind(&data_root).owner(65532, 65532))
                    .volume("/pioneer", |m| {
                        m.bind(&bootstrap_root).readonly().owner(65532, 65532)
                    })
                    .env("PIONEER_BOOTSTRAP", "/pioneer/bootstrap.json")
                    .env("APP_ROOT", "/app")
                    .env("APP_DATA", "/data")
                    .network(|network| network.enabled(true).policy(policy))
                    .port_bind(
                        std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                        address.port(),
                        runtime.port,
                    );
                if !grant.ports.is_empty() {
                    builder = builder.env("PIONEER_RESOURCES", "/pioneer/resources.json");
                }
                builder = builder.volume("/app", |m| {
                    m.bind(&package_root).readonly().owner(65532, 65532)
                });
                if let Some(artifact) = artifact {
                    let path = pioneer_packages::containment::resolve_contained(
                        &package_root,
                        &package_root.join(&artifact.path),
                    )?;
                    builder =
                        builder.volume("/payload", |m| m.bind(path).readonly().owner(65532, 65532));
                }
                Ok::<_, anyhow::Error>((
                    address,
                    builder,
                    bootstrap_cleanup,
                    lease,
                    secret,
                    grant.service_exit,
                    grant.secrets,
                    proxy_credential,
                ))
            }
            .await;
            let (
                address,
                builder,
                _bootstrap_cleanup,
                lease,
                secret,
                service_exit,
                mut secrets,
                proxy_credential,
            ) = startup_result(
                bootstrap_trace,
                "startup.bootstrap",
                Some(&execution_id),
                bootstrap_result,
            )?;
            if cancel.is_cancelled() {
                return Ok(());
            }
            let creation_trace = attempt_trace.stage("startup.sandbox_create");
            // Own the SDK async jobs and blocking filesystem jobs together.
            // A cancellation can abort transition-lock admission immediately;
            // the isolated runtime then drains blocking writes before release.
            let mut creating = creation_slot.lock().await;
            let stop = cancel.child_token();
            let stop_job = stop.clone();
            let (send_progress, recv_progress) = tokio::sync::oneshot::channel();
            let task = tokio::task::spawn_blocking(move || {
                let _admission = (app_install, image_cache);
                let worker = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .enable_all()
                    .build()?;
                let result = worker.block_on(async move {
                    anyhow::ensure!(!stop_job.is_cancelled(), "apps.cancelled");
                    let (progress, task) = builder.create_with_progress()?;
                    let _ = send_progress.send(progress);
                    finish_sdk_creation(task, stop_job).await
                });
                match result {
                    Ok(sandbox) => Ok(OwnedSandbox {
                        sandbox,
                        worker: Some(worker),
                    }),
                    Err(error) => {
                        // Synchronous runtime shutdown is safe here and joins
                        // started blocking writes even after the SDK job aborted.
                        drop(worker);
                        Err(error)
                    }
                }
            });
            *creating = Some(SdkCreation { task, stop });
            pending.store(true, Ordering::Release);
            let progress_trace = creation_trace.correlation();
            let record_progress = creation_trace.is_recording();
            let progress_task = tokio::spawn(async move {
                let mut progress = recv_progress.await.ok()?;
                if !record_progress {
                    while progress.recv().await.is_some() {}
                    return None;
                }
                let mut image = Some(AppTrace::linked(
                    "startup.image_prepare",
                    &progress_trace,
                    &[],
                ));
                let mut sdk = AppTrace::linked("startup.sdk_progress", &progress_trace, &[]);
                let mut downloading = std::collections::BTreeSet::new();
                let mut activation: Option<AppTrace> = None;
                let mut phase = None;
                while let Some(event) = progress.recv().await {
                    if let microsandbox::CreationProgress::Pull(pull) = &event {
                        use microsandbox_image::PullProgress::*;
                        let mark = match pull {
                            Resolving { .. } => Some(("resolve_start", None, None)),
                            Resolved {
                                layer_count,
                                total_download_bytes,
                                ..
                            } => Some(("resolve_end", Some(*layer_count), *total_download_bytes)),
                            LayerDownloadVerifying { layer_index, .. } => {
                                Some(("layer_verify_start", Some(*layer_index), None))
                            }
                            LayerDownloadComplete {
                                layer_index,
                                downloaded_bytes,
                                ..
                            } => Some((
                                "layer_download_end",
                                Some(*layer_index),
                                Some(*downloaded_bytes),
                            )),
                            LayerMaterializeStarted { layer_index, .. } => {
                                Some(("layer_unpack_start", Some(*layer_index), None))
                            }
                            LayerMaterializeWriting { layer_index } => {
                                Some(("layer_write_start", Some(*layer_index), None))
                            }
                            LayerMaterializeComplete { layer_index, .. } => {
                                Some(("layer_write_end", Some(*layer_index), None))
                            }
                            StitchMergingTrees { layer_count } => {
                                Some(("merge_trees_start", Some(*layer_count), None))
                            }
                            StitchWritingFsmeta => Some(("write_fsmeta_start", None, None)),
                            StitchWritingVmdk => Some(("write_vmdk_start", None, None)),
                            StitchComplete => Some(("stitch_end", None, None)),
                            Complete { .. } => Some(("image_ready", None, None)),
                            LayerDownloadProgress {
                                layer_index,
                                downloaded_bytes,
                                ..
                            } if downloading.insert(*layer_index) => Some((
                                "layer_download_first_progress",
                                Some(*layer_index),
                                Some(*downloaded_bytes),
                            )),
                            LayerDownloadProgress { .. } | LayerMaterializeProgress { .. } => None,
                        };
                        if let Some((name, layer, bytes)) = mark {
                            sdk.checkpoint("microsandbox", name, layer.map(|n| n as u64), bytes);
                        }
                    }
                    match event {
                        microsandbox::CreationProgress::Pull(
                            microsandbox_image::PullProgress::Complete { .. },
                        ) => {
                            if let Some(mut stage) = image.take() {
                                stage.finish(Outcome::Confirmed);
                            }
                        }
                        microsandbox::CreationProgress::Pull(
                            microsandbox_image::PullProgress::LayerDownloadComplete { .. },
                        ) => {
                            if let Some(stage) = image.as_mut() {
                                stage.detail("downloaded_layers");
                            }
                        }
                        microsandbox::CreationProgress::Startup(progress)
                            if phase != Some(progress.phase) =>
                        {
                            if let Some(mut stage) = activation.take() {
                                stage.finish(Outcome::Returned);
                            }
                            phase = Some(progress.phase);
                            sdk.checkpoint(
                                "microsandbox",
                                progress.phase.as_str(),
                                None,
                                progress.total_bytes,
                            );
                            let mut stage =
                                AppTrace::linked("startup.vm_phase", &progress_trace, &[]);
                            stage.detail(progress.phase.as_str());
                            activation = Some(stage);
                        }
                        _ => {}
                    }
                }
                sdk.finish(Outcome::Returned);
                activation
            });
            let creation = creating.as_mut().expect("owned SDK creation job");
            let (settled, interrupted) = tokio::select! {
                biased;
                result = &mut creation.task => (result, None),
                _ = cancel.cancelled() => {
                    creation.stop.cancel();
                    ((&mut creation.task).await, Some("apps.cancelled"))
                },
                _ = tokio::time::sleep(Duration::from_secs(180)) => {
                    creation.stop.cancel();
                    ((&mut creation.task).await, Some("apps.startup_timeout"))
                },
            };
            creating.take();
            drop(creating);
            let activation = progress_task.await.ok().flatten();
            let created: Result<OwnedSandbox> = match (settled, interrupted) {
                (result, Some(reason)) => {
                    if let Ok(Ok(sandbox)) = result {
                        // This VM must be destroyed even if it became ready
                        // after the caller cancelled or the deadline passed.
                        *sandbox_slot.write().await = Some(Arc::new(sandbox));
                    }
                    Err(anyhow::anyhow!(reason))
                }
                (Ok(result), None) => result,
                (Err(error), None) => Err(error.into()),
            };
            if let Some(trace) = activation {
                trace.result(&created);
            }
            let created = startup_result(
                creation_trace,
                "startup.sandbox_create",
                Some(&execution_id),
                created,
            );
            drop(image_guard);
            let sandbox = match created {
                Ok(sandbox) => Arc::new(sandbox),
                Err(error) => {
                    if self.cleanup_app_vm(&parent.id).await.is_ok() {
                        pending.store(false, Ordering::Release);
                    } else {
                        tracing::warn!("Failed to clean up App VM after creation failed");
                        return Err(error);
                    }
                    drop(foreground);
                    if cancel.is_cancelled() {
                        return Ok(());
                    }
                    resources::revoke(services).await?;
                    attempt_trace.detail("sandbox_create_failed");
                    attempt_trace.finish(Outcome::Failed);
                    if provision::retryable(&error) && attempt < 4 {
                        status.write().await.state = "backoff".into();
                        let mut backoff = trace.stage("startup.retry_backoff");
                        tokio::select! { _ = cancel.cancelled() => return Ok(()), _ = tokio::time::sleep(Duration::from_secs(1u64 << attempt)) => {} }
                        backoff.finish(Outcome::Confirmed);
                        continue;
                    }
                    return Err(error);
                }
            };
            *sandbox_slot.write().await = Some(sandbox.clone());
            if cancel.is_cancelled() {
                self.cleanup_app_vm(&parent.id).await?;
                pending.store(false, Ordering::Release);
                return Ok(());
            }
            let client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(2))
                .build()?;
            // Opening the stream includes sending ExecRequest, which can
            // stall after connection. Share the readiness deadline with it.
            // The execution owns the VM until the outer cleanup confirms stop.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
            let opening =
                sandbox.exec_default_stream_with(|options| options.stdin_null().tty(false));
            let exec_trace = attempt_trace.stage("startup.process_open");
            let process = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                result = tokio::time::timeout_at(deadline, opening) => {
                    result.context("apps.startup_timeout").and_then(|result| result.map_err(Into::into))
                }
            };
            exec_trace.result(&process);
            let mut process = process?;
            secrets.extend([secret, proxy_credential.expose_secret().to_owned()]);
            let output_logs = logs.clone();
            let (exited_tx, mut exited) = tokio::sync::oneshot::channel();
            let mut started = Some(attempt_trace.stage("startup.process_started"));
            let output = tokio::spawn(async move {
                let mut stdout = (Vec::new(), false);
                let mut stderr = (Vec::new(), false);
                while let Some(event) = process.recv().await {
                    match event {
                        microsandbox::ExecEvent::Stdout(bytes) => {
                            log_chunk(&bytes, &mut stdout, &output_logs, &secrets)
                        }
                        microsandbox::ExecEvent::Stderr(bytes) => {
                            log_chunk(&bytes, &mut stderr, &output_logs, &secrets)
                        }
                        microsandbox::ExecEvent::Started { .. } => {
                            if let Some(mut trace) = started.take() {
                                trace.finish(Outcome::Confirmed);
                            }
                        }
                        microsandbox::ExecEvent::Exited { .. }
                        | microsandbox::ExecEvent::Failed(_) => break,
                        _ => {}
                    }
                }
                let _ = exited_tx.send(());
            });
            let mut readiness = attempt_trace.stage("startup.http_readiness");
            let mut probes = 0u32;
            let mut poll_delay = Duration::from_millis(25);
            let max_poll_delay = Duration::from_millis(250);
            let mut last_failure = "no_response";
            let ready = async {
                loop {
                    probes += 1;
                    let request_started = std::time::Instant::now();
                    match client
                        .get(format!("http://{address}{}", runtime.readiness.path))
                        .header(
                            "pioneer-app-execution-credential",
                            proxy_credential.expose_secret(),
                        )
                        .send()
                        .await
                    {
                        Ok(response) if response.status().is_success() => {
                            readiness.probe(
                                probes,
                                "authenticated_success",
                                Some(response.status().as_u16()),
                                request_started.elapsed(),
                            );
                            let unauthorized_started = std::time::Instant::now();
                            let unauthenticated = client
                                .get(format!("http://{address}{}", runtime.readiness.path))
                                .send()
                                .await
                                .map_err(|_| {
                                    readiness.probe(
                                        probes,
                                        "unauthenticated_probe_transport",
                                        None,
                                        unauthorized_started.elapsed(),
                                    );
                                    "unauthenticated_probe_transport"
                                })?;
                            readiness.probe(
                                probes,
                                "unauthenticated_status",
                                Some(unauthenticated.status().as_u16()),
                                unauthorized_started.elapsed(),
                            );
                            if !matches!(
                                unauthenticated.status(),
                                reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
                            ) {
                                return Err("unauthenticated_probe_status");
                            }
                            return Ok(());
                        }
                        Ok(response) => {
                            last_failure = if response.status().is_server_error() {
                                "authenticated_probe_5xx"
                            } else {
                                "authenticated_probe_non_success"
                            };
                            readiness.probe(
                                probes,
                                last_failure,
                                Some(response.status().as_u16()),
                                request_started.elapsed(),
                            );
                        }
                        Err(error) => {
                            last_failure = if error.is_timeout() {
                                "authenticated_probe_timeout"
                            } else if error.is_connect() {
                                "authenticated_probe_connect"
                            } else {
                                "authenticated_probe_transport"
                            };
                            readiness.probe(probes, last_failure, None, request_started.elapsed());
                        }
                    }
                    tokio::time::sleep(poll_delay).await;
                    poll_delay = (poll_delay * 2).min(max_poll_delay);
                }
            };
            let result = tokio::select! {
                biased;
                _ = cancel.cancelled() => Err("cancelled"),
                _ = service_exit.cancelled() => Err("service_exited"),
                _ = &mut exited => Err("process_exited"),
                result = tokio::time::timeout_at(deadline, ready) => {
                    result.unwrap_or(Err("deadline"))
                }
            };
            readiness.count("app.readiness.probes", probes);
            if let Err(reason) = result {
                readiness.detail(if reason == "deadline" {
                    last_failure
                } else {
                    reason
                });
            }
            readiness.finish(match result {
                Ok(()) => Outcome::Confirmed,
                Err("cancelled") => Outcome::CancelledWaiter,
                Err("deadline") => Outcome::DeadlineExceeded,
                Err(_) => Outcome::Failed,
            });
            drop(foreground);
            let ready = result.is_ok();
            let attempt_token = cancel.child_token();
            let _cancel_attempt = attempt_token.clone().drop_guard();
            if ready {
                drop(validation.take());
                activity.became_ready();
                *upstream.write().await = Some(AppUpstream {
                    execution_id: execution_id.clone(),
                    address,
                    credential: proxy_credential.clone(),
                    cancellation: attempt_token.clone(),
                });
                status.write().await.state = "ready".into();
                self.app_runtime.changed.send_replace(());
                attempt_trace.finish(Outcome::Confirmed);
                trace.finish(Outcome::Confirmed);
                self.publish_app_runtime_changed(&parent, Some(execution_id.clone()))
                    .await;
                tokio::select! {
                    _ = self.wait_until_app_idle(&parent, cancel, activity) => {},
                    // Restart dependents through normal App supervision. The next
                    // attempt gets the new port, ACL and read-only resource file.
                    _ = service_exit.cancelled() => {},
                    _ = &mut exited => {},
                    _ = sandbox.wait() => {},
                }
            }
            attempt_token.cancel();
            *upstream.write().await = None;
            self.app_runtime.changed.send_replace(());
            drop(lease);
            resources::revoke(services).await?;
            if let Some(views) = self.view_grant_service() {
                views.invalidate_app_views(&parent.workspace_id, Some(&parent.id), None);
            }
            let cleanup_trace = attempt_trace.stage("stop.sandbox_destroy");
            let cleanup = self.cleanup_app_vm(&parent.id).await;
            cleanup_trace.result(&cleanup);
            output.abort();
            let _ = output.await;
            cleanup?;
            pending.store(false, Ordering::Release);
            if cancel.is_cancelled() {
                return Ok(());
            }
            attempt_trace.finish(Outcome::Failed);
            status.write().await.state = "backoff".into();
            self.publish_app_runtime_changed(&parent, None).await;
            let mut backoff = trace.stage("startup.retry_backoff");
            tokio::select! { _ = cancel.cancelled() => return Ok(()), _ = tokio::time::sleep(Duration::from_secs(1u64 << attempt)) => {} }
            backoff.finish(Outcome::Confirmed);
        }
        bail!("apps.crash_budget_exhausted")
    }
}
fn startup_result<T>(
    mut trace: AppTrace,
    stage: &'static str,
    execution_id: Option<&str>,
    result: Result<T>,
) -> Result<T> {
    if let Err(error) = &result {
        let detail = provision::failure_detail(error);
        trace.detail(detail);
        if detail == "apps.cancelled" {
            trace.finish(Outcome::CancelledWaiter);
            return result;
        }
        if let Some(execution_id) = execution_id {
            trace.execution_id(execution_id);
        }
        tracing::warn!(stage, detail, execution_id, "App startup stage failed");
    }
    trace.result(&result);
    result
}

// Preparation failures consume the same finite execution-attempt budget as VM
// failures. Retained failed entries are deliberately not restarted by self-wakes.
async fn prepare_with_recovery<T, F, Fut>(
    cancel: &CancellationToken,
    status: &Arc<RwLock<RuntimeStatus>>,
    mut prepare: F,
) -> Result<(T, u32)>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    for attempt in 0..5u32 {
        *status.write().await = RuntimeStatus {
            state: "preparing".into(),
            ..Default::default()
        };
        if cancel.is_cancelled() {
            bail!("apps.cancelled");
        }
        // Preparation owns cancellation and must finish its cleanup before the
        // retry owner advances; dropping it here could release admission before SDK setup settles.
        let result = prepare().await;
        if cancel.is_cancelled() {
            bail!("apps.cancelled");
        }
        match result {
            Ok(value) => return Ok((value, attempt)),
            Err(error) if provision::retryable(&error) && attempt < 4 => {
                status.write().await.state = "backoff".into();
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => bail!("apps.cancelled"),
                    _ = tokio::time::sleep(Duration::from_secs(1u64 << attempt)) => {},
                }
            }
            Err(error) => return Err(error),
        }
    }
    unreachable!("finite preparation budget")
}

fn log_chunk(
    bytes: &[u8],
    line: &mut (Vec<u8>, bool),
    logs: &Arc<std::sync::Mutex<std::collections::VecDeque<String>>>,
    secrets: &[String],
) {
    for byte in bytes {
        if *byte == b'\n' {
            if !line.1 {
                let mut text = String::from_utf8_lossy(&line.0).into_owned();
                for secret in secrets {
                    if !secret.is_empty() {
                        text = text.replace(secret, "[REDACTED]");
                    }
                }
                let text: String = text
                    .chars()
                    .filter(|c| !c.is_control() || *c == '\t')
                    .take(1024)
                    .collect();
                let mut tail = logs.lock().unwrap_or_else(|e| e.into_inner());
                if tail.len() == 64 {
                    tail.pop_front();
                }
                tail.push_back(text);
            }
            line.0.clear();
            line.1 = false;
        } else if !line.1 {
            if line.0.len() == 8192 {
                line.1 = true;
                line.0.clear();
            } else {
                line.0.push(*byte);
            }
        }
    }
}

struct HostLease {
    api: Arc<crate::host_api::HostApi>,
    execution: String,
}
impl Drop for HostLease {
    fn drop(&mut self) {
        self.api.revoke_execution(&self.execution);
    }
}

#[cfg(test)]
mod preparation_recovery_regressions {
    use super::*;

    #[tokio::test]
    async fn cancellation_aborts_sdk_transition_wait_while_owner_is_still_held() {
        let transition = Arc::new(Mutex::new(()));
        let owner = transition.clone().lock_owned().await;
        let (entering, entered) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            entering.send(()).unwrap();
            let _guard = transition.lock().await;
            Ok::<_, microsandbox::MicrosandboxError>(())
        });
        entered.await.unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        let result = tokio::time::timeout(Duration::from_secs(2), finish_sdk_creation(task, stop))
            .await
            .expect("cancellation must not wait for the transition owner");
        assert_eq!(result.unwrap_err().to_string(), "apps.cancelled");
        drop(owner);
    }

    #[tokio::test(start_paused = true)]
    async fn preparation_recovery_is_finite_and_invalid_setup_failure_is_terminal() {
        for (failures, invalid_setup, expected_calls, succeeds) in [
            (1, false, 2, true),
            (9, false, 5, false),
            (1, true, 1, false),
        ] {
            let cancel = CancellationToken::new();
            let status = Arc::new(RwLock::new(RuntimeStatus::default()));
            let mut calls = 0;
            let started = tokio::time::Instant::now();
            let result = prepare_with_recovery(&cancel, &status, || {
                calls += 1;
                std::future::ready(if calls <= failures {
                    if invalid_setup {
                        Err(microsandbox::MicrosandboxError::RuntimeIncomplete(
                            "partial installation".into(),
                        )
                        .into())
                    } else {
                        Err(microsandbox::MicrosandboxError::Io(std::io::Error::from(
                            std::io::ErrorKind::TimedOut,
                        ))
                        .into())
                    }
                } else {
                    Ok("prepared")
                })
            })
            .await;
            assert_eq!(calls, expected_calls);
            assert_eq!(
                started.elapsed(),
                Duration::from_secs(if invalid_setup {
                    0
                } else if succeeds {
                    1
                } else {
                    15
                })
            );
            assert_eq!(result.is_ok(), succeeds);
            if succeeds {
                assert_eq!(result.unwrap(), ("prepared", 1));
            }
        }
    }
    #[tokio::test(start_paused = true)]
    async fn cancellation_during_preparation_backoff_does_not_attempt_again() {
        let cancel = CancellationToken::new();
        let status = Arc::new(RwLock::new(RuntimeStatus::default()));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let task = {
            let cancel = cancel.clone();
            let status = status.clone();
            let calls = calls.clone();
            tokio::spawn(async move {
                prepare_with_recovery(&cancel, &status, || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    std::future::ready(Err::<(), _>(
                        microsandbox::MicrosandboxError::Io(std::io::Error::from(
                            std::io::ErrorKind::TimedOut,
                        ))
                        .into(),
                    ))
                })
                .await
            })
        };
        while status.read().await.state != "backoff" {
            tokio::task::yield_now().await;
        }
        cancel.cancel();
        assert_eq!(
            task.await.unwrap().unwrap_err().to_string(),
            "apps.cancelled"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[cfg(test)]
mod owned_sdk_operation_tests {
    use super::*;
    #[tokio::test]
    async fn cancellation_waits_for_owned_setup_to_settle() {
        let cancel = CancellationToken::new();
        let status = Arc::new(RwLock::new(RuntimeStatus::default()));
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let settled = Arc::new(AtomicBool::new(false));
        let task = {
            let cancel = cancel.clone();
            let started = started.clone();
            let release = release.clone();
            let settled = settled.clone();
            tokio::spawn(async move {
                prepare_with_recovery(&cancel, &status, || async {
                    started.notify_one();
                    release.notified().await;
                    settled.store(true, Ordering::Release);
                    Ok(())
                })
                .await
            })
        };
        started.notified().await;
        cancel.cancel();
        tokio::task::yield_now().await;
        assert!(
            !task.is_finished(),
            "cancellation must not drop an owned setup future"
        );
        release.notify_one();
        assert_eq!(
            task.await.unwrap().unwrap_err().to_string(),
            "apps.cancelled"
        );
        assert!(settled.load(Ordering::Acquire));
    }
}

#[cfg(test)]
mod backend_execution_access_tests {
    use super::*;
    fn app(id: &str, workspace: &str) -> pioneer_crud::PackageRecord {
        pioneer_crud::PackageRecord {
        kind: pioneer_protocol::PackageKind::App,
        app_registry_origin_json: None,
        app_manifest_json: Some(serde_json::json!({"slug":"example-app", "name":"Example", "version":"1.0.0", "shortDescription":"Example", "developer":{"name":"Author"}, "icon":{"light":"./icon.png", "dark":"./icon.png"}}).to_string()),
        app_localizations_json: Some("{}".into()),
        operation_error_json: None,
        id: id.into(),
        workspace_id: workspace.into(),
        name: "example-app".into(),
        version: None,
        source_upload_id: format!("upload-{id}"),
        package_path: format!("/managed/apps/{id}/package"),
        data_path: format!("/managed/apps/{id}/data"),
        package_fingerprint: "tree".into(),
        enabled: true,
        allow_implicit_invocation: false,
        state: "installing".into(),
        revision: 1,
        display_name: None,
        short_description: None,
        description: None,
        long_description: None,
        developer_name: None,
        author_name: None,
        author_email: None,
        author_url: None,
        homepage: None,
        repository: None,
        documentation_url: None,
        support_url: None,
        privacy_policy_url: None,
        terms_of_service_url: None,
        license: None,
        category: None,
        brand_color: None,
        logo_path: None,
        logo_revision: None,
        composer_icon_path: None,
        composer_icon_revision: None,
        pending_json: None,
        last_error: None,
        created_at: chrono::DateTime::from_timestamp(1, 0).unwrap().fixed_offset(),
        updated_at: chrono::DateTime::from_timestamp(1, 0).unwrap().fixed_offset(),
    }
    }
    #[pioneer_postgres_test::postgres_test]
    async fn a_package_mutation_can_stop_the_same_app_waiting_for_memory() {
        let (processor, _, _, _receiver, _, workspace) =
            crate::message::tests::setup_workspace_message_processor().await;
        let id = pioneer_protocol::generate_id(21);
        let mut parent = app(&id, &workspace);
        parent.state = "installed".into();
        let (_, cancel) = processor
            .app_runtime
            .seed_ready_for_app_test(&parent, None)
            .await;
        let (status, reservation, task) = {
            let executions = processor.app_runtime.executions.lock().await;
            let execution = &executions[&id];
            (
                execution.status.clone(),
                execution.reservation.clone(),
                execution.task.clone(),
            )
        };
        let checked = Arc::new(tokio::sync::Notify::new());
        let (completed, outcome) = tokio::sync::oneshot::channel();
        *task.lock().await = Some(tokio::spawn({
            let processor = processor.clone();
            let cancel = cancel.clone();
            let checked = checked.clone();
            let parent = parent.clone();
            let reservation = reservation.clone();
            async move {
                let trace = AppTrace::start("startup");
                let result = processor
                    .wait_for_launch(
                        &parent,
                        &reservation,
                        &cancel,
                        &status,
                        &trace,
                        None,
                        || {
                            checked.notify_one();
                            std::future::ready(Ok(Err("apps.waiting_for_memory")))
                        },
                    )
                    .await;
                let _ = completed.send(result.map(|_| ()));
            }
        }));
        tokio::time::timeout(Duration::from_secs(5), checked.notified())
            .await
            .expect("the launch must check host memory");

        let admission = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                // Use the same nonblocking admission as Store and package Update.
                if let Ok(admission) = processor
                    .try_app_install(&workspace, app_install_key(&parent))
                    .await
                {
                    break admission;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the memory wait must release this App's install mutex");
        assert!(reservation.lock().await.is_none());
        assert!(processor.app_runtime.launch.try_lock().is_ok());
        assert!(!cancel.is_cancelled());
        tokio::time::timeout(Duration::from_secs(2), processor.stop_app_runtime(&id))
            .await
            .expect("the waiter must stop while the mutation owns the App mutex")
            .unwrap();
        assert_eq!(
            outcome.await.unwrap().unwrap_err().to_string(),
            "apps.cancelled"
        );
        assert!(cancel.is_cancelled());
        assert!(
            !processor
                .app_runtime
                .executions
                .lock()
                .await
                .contains_key(&id)
        );
        drop(admission);
    }

    #[pioneer_postgres_test::postgres_test]
    async fn current_app_execution_authenticates_without_consent_and_stop_retires_it() {
        let (processor, _, _, _, _, workspace) =
            crate::message::tests::setup_workspace_message_processor().await;
        let home = tempfile::tempdir().unwrap();
        let processor = processor.with_runtime_home_for_tests(home.path().to_owned());
        let id = pioneer_protocol::generate_id(21);
        processor
            .crud_store
            .insert_package_installation(&app(&id, &workspace))
            .await
            .unwrap();
        processor
            .crud_store
            .settle_plugin_installation(&id, 1, "installed", None)
            .await
            .unwrap();
        let installed = processor
            .crud_store
            .find_package_installation(&id)
            .await
            .unwrap()
            .unwrap();
        let (execution_id, cancel) = processor
            .app_runtime
            .seed_ready_for_app_test(&installed, None)
            .await;
        let (_, current) = processor.host_api.issue(
            id.clone(),
            workspace.clone(),
            execution_id,
            cancel.child_token(),
        );
        processor.validate_host_execution(&current).await.unwrap();
        let status = processor.app_runtime.executions.lock().await[&id]
            .status
            .clone();
        status.write().await.state = "failed".into();
        assert!(
            processor.validate_host_execution(&current).await.is_err(),
            "a retained execution ID alone is not live authority"
        );
        status.write().await.state = "ready".into();

        let (_, foreign) = processor.host_api.issue(
            id.clone(),
            workspace,
            pioneer_protocol::generate_id(21),
            CancellationToken::new(),
        );
        assert!(processor.validate_host_execution(&foreign).await.is_err());
        processor.stop_app_runtime(&id).await.unwrap();
        assert!(processor.validate_host_execution(&current).await.is_err());
        assert!(
            !processor
                .app_runtime
                .executions
                .lock()
                .await
                .contains_key(&id)
        );
    }
}

pub(super) struct GuestReservation(std::sync::Weak<AppRuntime>, String);
impl Drop for GuestReservation {
    fn drop(&mut self) {
        if let Some(rt) = self.0.upgrade() {
            rt.additional
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.1);
            rt.changed.send_replace(());
        }
    }
}
