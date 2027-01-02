//! Gateway-owned authoring connections. Source files are never platform resources.
use super::super::packages::{dev_purge_pending, dev_update_wait_reason};
use super::super::*;
use super::storage::AppStorage;
use anyhow::{Context, Result, ensure};
use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use pioneer_protocol::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    path::{Path, PathBuf},
};
use tokio_util::sync::CancellationToken;

mod server;
pub(super) use server::{Launch, redact};

pub(super) fn validate_guest_source(input: &pioneer_apps::PreparedAppSource) -> Result<()> {
    for component in &input.package.components {
        if let pioneer_packages::ComponentPlan::Mcp { server, .. } = component {
            ensure!(
                server.config().get("command").is_none()
                    && server
                        .config()
                        .get("url")
                        .and_then(|v| v.as_str())
                        .is_some(),
                "apps.dev_guest_stdio"
            );
        }
    }
    Ok(())
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct DevCopy {
    pub project_id: String,
    pub copy_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_id: Option<String>,
}

pub(in crate::message) fn is_dev(parent: &pioneer_crud::PackageRecord) -> bool {
    parent.kind == PackageKind::App && parent.source_upload_id.starts_with("dev:")
}
#[derive(Clone, Serialize, Deserialize)]
pub(in crate::message) struct DevSource {
    pub(super) project: PathBuf,
    pub(super) url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) copy: Option<DevCopy>,
    gateway: GatewayId,
    pub(super) principal: PrincipalId,
    device: DeviceId,
    session: AuthSessionId,
}
pub(super) fn source_identity(workspace: &str, project: &Path) -> String {
    let mut hash = Sha256::new();
    hash.update(workspace.as_bytes());
    hash.update([0]);
    hash.update(project.to_string_lossy().as_bytes());
    format!("dev:{}", hex::encode(hash.finalize()))
}
impl DevSource {
    pub(super) fn managed(&self) -> bool {
        self.copy.as_ref().is_some_and(|c| c.env_id.is_some())
    }
    pub(in crate::message) fn identity(&self, workspace: &str) -> String {
        source_identity(workspace, &self.project)
    }
    pub(super) fn address(&self) -> Result<SocketAddr> {
        address(&self.url)
    }
    fn context(&self) -> RequestContext {
        // Durable local management authority, never an access credential. Only
        // a Superuser can create this record; no authored metadata sets it.
        let principal = Arc::new(crate::auth::AuthenticatedSessionPrincipal {
            gateway_id: self.gateway.clone(),
            principal_id: self.principal.clone(),
            device_id: self.device.clone(),
            session_id: self.session.clone(),
            kind: PrincipalKind::Superuser,
            role_key: None,
            access_jti: "non-bearer-dev-app-owner".into(),
            access_expires_at_unix: 0,
        });
        let connection = crate::request_context::ConnectionContext::new(0, principal);
        RequestContext::new(
            &connection,
            None,
            crate::request_context::CanonicalMethod::rpc(constants::methods::APPS_DEV_ADD),
        )
    }
}
pub(super) fn address(value: &str) -> Result<SocketAddr> {
    let url = url::Url::parse(value)?;
    ensure!(
        value.trim() == value
            && url.scheme() == "http"
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none(),
        "apps.dev_requires_local_http_origin"
    );
    let host = match url.host().context("apps.dev_invalid_url")? {
        url::Host::Domain("localhost") => std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        url::Host::Ipv4(ip) if ip.is_loopback() => ip.into(),
        url::Host::Ipv6(ip) if ip.is_loopback() => ip.into(),
        _ => anyhow::bail!("apps.dev_remote_server_unsupported"),
    };
    let port = url
        .port_or_known_default()
        .context("apps.dev_invalid_port")?;
    ensure!(port != 0, "apps.dev_invalid_port");
    Ok(SocketAddr::new(host, port))
}
pub(super) fn read_source(parent: &pioneer_crud::PackageRecord) -> Result<DevSource> {
    ensure!(is_dev(parent), "apps.not_dev");
    let path = Path::new(&parent.package_path)
        .parent()
        .context("apps.dev_invalid_storage")?
        .join("dev.json");
    use std::io::Read;
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(32769)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= 32768, "apps.dev_invalid_source");
    let source: DevSource = serde_json::from_slice(&bytes)?;
    ensure!(
        source.identity(&parent.workspace_id) == parent.source_upload_id,
        "apps.dev_invalid_identity"
    );
    source.address()?;
    Ok(source)
}
pub(super) fn view_url(parent: &pioneer_crud::PackageRecord) -> Result<String> {
    // Read the durable, identity-checked registration, never App metadata or
    // client-supplied view params. read_source revalidates the local URL.
    Ok(read_source(parent)?.url)
}
struct ViewState {
    workspace: String,
    execution: String,
    diagnostic: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct DevCredentials {
    host: AuthSecretString,
    proxy: AuthSecretString,
}

const DEV_CREDENTIALS_FILE: &str = "dev-credentials.json";

impl DevCredentials {
    fn read(path: &Path) -> Result<Option<Self>> {
        use std::io::Read;
        let file = match std::fs::File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let mut bytes = Vec::new();
        file.take(1025).read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 1024, "apps.dev_invalid_credentials");
        let credentials: Self = serde_json::from_slice(&bytes)
            .map_err(|_| anyhow::anyhow!("apps.dev_invalid_credentials"))?;
        for key in [&credentials.host, &credentials.proxy] {
            ensure!(
                key.expose_secret().len() == 64
                    && key
                        .expose_secret()
                        .bytes()
                        .all(|byte| { byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte) }),
                "apps.dev_invalid_credentials"
            );
        }
        Ok(Some(credentials))
    }
}

pub(super) struct DevUpstream {
    pub(super) host_connected: bool,
    pub(super) origin: url::Origin,
    pub(super) address: SocketAddr,
    pub(super) credential: AuthSecretString,
    pub(super) cancellation: CancellationToken,
}

#[derive(Default)]
pub(in crate::message) struct DevApps {
    pub(in crate::message) servers: server::Servers,
    views: Mutex<BTreeMap<String, ViewState>>,
    worker: Mutex<Option<(CancellationToken, JoinHandle<()>)>>,
    probe: std::sync::OnceLock<reqwest::Client>,
    #[cfg(test)]
    pub(in crate::message) fail_credentials_write: std::sync::atomic::AtomicBool,
}
impl DevApps {
    fn load_credentials(&self, data: &Path, create: bool) -> Result<Option<DevCredentials>> {
        use std::io::Write;
        let path = data.join(DEV_CREDENTIALS_FILE);
        let existing = DevCredentials::read(&path)?;
        if existing.is_some() || !create {
            return Ok(existing);
        }
        let credentials = DevCredentials {
            host: AuthSecretString::new(hex::encode(rand::random::<[u8; 32]>())),
            proxy: AuthSecretString::new(hex::encode(rand::random::<[u8; 32]>())),
        };
        let mut file = tempfile::NamedTempFile::new_in(data)?;
        #[cfg(test)]
        if self
            .fail_credentials_write
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(std::io::Error::from(std::io::ErrorKind::StorageFull).into());
        }
        file.write_all(&serde_json::to_vec(&credentials)?)?;
        file.flush()?;
        file.as_file().sync_all()?;
        file.persist_noclobber(path).map_err(|error| error.error)?;
        #[cfg(unix)]
        std::fs::File::open(data)?.sync_all()?;
        Ok(Some(credentials))
    }
}

pub(in crate::message) struct DevInstall {
    pub(in crate::message) agent: Option<super::tools::AppsHandler>,
    source: DevSource,
    credentials: Option<Arc<DevApps>>,
}

impl DevInstall {
    pub(in crate::message) fn identity(&self, workspace: &str) -> String {
        self.source.identity(workspace)
    }

    pub(in crate::message) fn prepare(&self, root: &Path, data: &Path) -> Result<()> {
        std::fs::write(root.join("dev.json"), serde_json::to_vec(&self.source)?)?;
        if let Some(dev_apps) = &self.credentials {
            dev_apps.load_credentials(data, true)?;
        }
        Ok(())
    }
}

impl MessageProcessor {
    pub(super) async fn dev_apps_request(&self, context: &RequestContext, request: JsonRpcRequest) {
        let id = request.id.clone();
        let result = self
            .execute_dev_apps(
                context,
                &request.method,
                &id,
                request.params.unwrap_or(serde_json::Value::Null),
                false,
                None,
                None,
            )
            .await;
        match result {
            Ok(value) => {
                if let Ok(response) = JsonRpcResponse::from_result(id.clone(), &value) {
                    let _ = self.send_json(context.connection_id(), &response).await;
                }
            }
            Err(error) => {
                self.send_error(
                    context.connection_id(),
                    super::super::packages::plugin_error(&id, &error.to_string()),
                )
                .await;
            }
        }
    }
    pub(super) async fn execute_dev_apps(
        &self,
        context: &RequestContext,
        method: &str,
        id: &RequestId,
        params: serde_json::Value,
        issue_credentials: bool,
        copy: Option<DevCopy>,
        agent: Option<&super::tools::AppsHandler>,
    ) -> Result<serde_json::Value> {
        async {
            ensure!(
                context.principal().kind == PrincipalKind::Superuser,
                "apps.dev_requires_superuser"
            );

            let workspace = params["workspace_id"]
                .as_str()
                .context("apps.invalid_workspace")?
                .to_owned();
            self.workspace_manager
                .validate_workspace_id(&workspace)
                .await?;
            match method {
                constants::methods::APPS_DEV_ADD => {
                    let params: AppsDevAddParams = serde_json::from_value(params)?;
                    address(&params.url)?;
                    let path = PathBuf::from(&params.project);
                    ensure!(
                        path.is_absolute(),
                        "apps.dev_requires_absolute_project_on_gateway"
                    );
                    let prepared =
                        super::super::package_delivery::prepare_cancellable(move |cancel| {
                            pioneer_apps::PreparedAppSource::capture(
                                &path,
                                pioneer_apps::SOURCE_LIMITS,
                                || cancel.is_cancelled(),
                            )
                        })
                        .await?;
                    let principal = context.principal();
                    let source = DevSource {
                        project: prepared.project.clone(),
                        copy,
                        url: params.url,
                        gateway: principal.gateway_id.clone(),
                        principal: principal.principal_id.clone(),
                        device: principal.device_id.clone(),
                        session: principal.session_id.clone(),
                    };
                    if source.managed(){validate_guest_source(&prepared)?;}
                    let identity = source.identity(&workspace);
                    let lock = self.plugin_mutation_lock(&identity).await;
                    let _guard = lock.lock().await;
                    if let Some(parent) = self.crud_store.find_plugin_by_upload(&identity).await? {
                        ensure!(
                            parent.state == "installed" && parent.pending_json.is_none(),
                            "apps.dev_operation_pending: {}; continue or remove the existing connection",
                            parent.state
                        );
                        let old = read_source(&parent)?;
                        if source.copy.is_some() {
                            ensure!(old.copy == source.copy && old.principal == source.principal, "apps.dev_copy_conflict");
                        }
                        ensure!(
                            old.url == source.url,
                            "apps.dev_already_added_with_other_url_remove_first"
                        );
                        return Ok(serde_json::json!({"id":parent.id}));
                    }
                    let plan =
                        super::super::packages::package_plan::source_app_plan(prepared.package)?;
                    let item = self
                        .install_plugin(
                            context,
                            &id,
                            &workspace,
                            None,
                            Some(DevInstall {
                                agent: agent.cloned(),
                                credentials: (issue_credentials && !source.managed()).then(|| self.dev_apps.clone()),
                                source,
                            }),
                            None,
                            None,
                            &self.package_storage_root(&workspace, PackageKind::App),
                            prepared.snapshot,
                            plan,
                        )
                        .await
                        .map_err(|e| anyhow::anyhow!("{}", e.error.message))?;
                    Ok(serde_json::json!({"id":item.id}))
                }
                constants::methods::APPS_DEV_LIST => {
                    let _: AppsListParams = serde_json::from_value(params)?;
                    let mut items = Vec::new();
                    for parent in self
                        .crud_store
                        .list_package_installations(&workspace, PackageKind::App)
                        .await?
                    {
                        if !is_dev(&parent) {
                            continue;
                        }
                        let source = match read_source(&parent) {
                            Ok(source) => source,
                            Err(error) if error.downcast_ref::<std::io::Error>().is_some_and(
                                |io| io.kind() == std::io::ErrorKind::NotFound
                            ) => {
                                // The list snapshot can predate the final FS step of
                                // Remove. Check the current durable plan before hiding it.
                                let current = self.crud_store.find_package_installation(&parent.id).await?;
                                if current.as_ref().is_none_or(dev_purge_pending) {
                                    continue;
                                }
                                return Err(error);
                            }
                            Err(error) => return Err(error),
                        };
                        let manifest = pioneer_apps::AppManifest::parse(
                            parent
                                .app_manifest_json
                                .as_deref()
                                .context("apps.invalid_manifest")?
                                .as_bytes(),
                        )?;
                        let reachable = self.probe_dev_server(&parent, &source, &manifest).await?;
                        let (state,diagnostic) = self.dev_connection_state(&parent,reachable).await;
                        items.push(AppDevConnection {
                            id: parent.id,
                            name: manifest.presentation("", &Default::default()).name,
                            project: source.project.to_string_lossy().into(),
                            url: source.url,
                            state,
                            diagnostic,
                        });
                    }
                    Ok(serde_json::to_value(items)?)
                }
                constants::methods::APPS_DEV_REMOVE => {
                    let params: AppsDevRemoveParams = serde_json::from_value(params)?;
                    let Some(parent) = self
                        .crud_store
                        .find_package_installation(&params.app_id)
                        .await?
                    else {
                        return Ok(serde_json::json!({"removed":true}));
                    };
                    ensure!(
                        parent.workspace_id == workspace && is_dev(&parent),
                        "apps.not_dev"
                    );
                    if let Some(agent) = agent {
                        agent.admit_dev("apps_dev_remove",&workspace,context.principal()).await?;
                    }
                    let result = self
                        .mutate_plugin(
                            context,
                            &id,
                            PluginsMutateParams {
                                workspace_id: workspace,
                                plugin_id: parent.id,
                                expected_revision: parent.revision,
                                intent: PluginManagementIntent::Remove { purge_data: true },
                            },
                        )
                        .await
                        .map_err(|e| anyhow::anyhow!("{}", e.error.message))?;
                    Ok(serde_json::to_value(result)?)
                }
                _ => anyhow::bail!("apps.invalid_request"),
            }
        }
        .await
    }
    pub(crate) async fn local_dev_app(
        &self,
        identity: &crate::identity::IdentityBootstrapSnapshot,
        operation: DevAppOperation,
    ) -> Result<serde_json::Value> {
        let (method, params) = match operation {
            DevAppOperation::Add(params) => (
                constants::methods::APPS_DEV_ADD,
                serde_json::to_value(params)?,
            ),
            DevAppOperation::List(params) => (
                constants::methods::APPS_DEV_LIST,
                serde_json::to_value(params)?,
            ),
            DevAppOperation::Remove(params) => (
                constants::methods::APPS_DEV_REMOVE,
                serde_json::to_value(params)?,
            ),
        };
        let source = DevSource {
            project: PathBuf::new(),
            copy: None,
            url: String::new(),
            gateway: identity.gateway.id.clone(),
            principal: identity.superuser.id.clone(),
            device: DeviceId::new("D00000000000000000000")?,
            session: AuthSessionId::new("S00000000000000000000")?,
        };
        let result = self
            .execute_dev_apps(
                &source.context(),
                method,
                &RequestId::new(generate_id(21))?,
                params,
                true,
                None,
                None,
            )
            .await?;
        if method != constants::methods::APPS_DEV_ADD {
            return Ok(result);
        }
        let id = result["id"].as_str().context("apps.dev_invalid_id")?;
        self.dev_bootstrap(id).await
    }

    pub(super) async fn dev_bootstrap(&self, id: &str) -> Result<serde_json::Value> {
        let address = self
            .gateway_listen_addr
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .context("apps.gateway_endpoint_unavailable")?;
        let mut endpoint =
            GatewayBaseUrl::from_local_listen_addr(&address.to_string())?.websocket_url();
        endpoint.set_path("/apps/host");
        let credentials = self
            .dev_host_credentials(id, true)
            .await?
            .context("apps.dev_unavailable")?;
        Ok(serde_json::json!({
            "id": id,
            "execution_id": id,
            "ui_base_path": "/",
            "ui_proxy": { "credential": credentials.proxy },
            "host_api": {
                "endpoint": endpoint.as_str(),
                "credential": credentials.host,
                "capabilities": super::HOST_CAPABILITIES
            }
        }))
    }

    async fn dev_host_credentials(&self, id: &str, create: bool) -> Result<Option<DevCredentials>> {
        let lock = self.plugin_mutation_lock(id).await;
        let guard = Arc::new(lock.lock_owned().await);
        let Some(parent) = self.crud_store.find_package_installation(id).await? else {
            return Ok(None);
        };
        if !is_dev(&parent)
            || !parent.enabled
            || parent.state != "installed"
            || parent.pending_json.is_some()
        {
            return Ok(None);
        }
        if read_source(&parent)?.managed() {
            return Ok(None);
        }
        if !pioneer_crud::resolve_workspace_authorization_scope(
            &self.crud_store.database_connection(),
            &parent.workspace_id,
        )
        .await?
        .is_some_and(|scope| scope.is_active)
        {
            return Ok(None);
        }
        let data = PathBuf::from(parent.data_path);
        let hold = guard.clone();
        let dev_apps = self.dev_apps.clone();
        let credentials = tokio::task::spawn_blocking(move || {
            let _hold = hold;
            dev_apps.load_credentials(&data, create)
        })
        .await?
        .map_err(|error| match AppStorage::disk_error(&error) {
            Some(code) => anyhow::anyhow!(code),
            None => error,
        })?;
        if let Some(credentials) = &credentials {
            // Dev servers share the durable registration ID across view reloads.
            self.host_api.register(
                credentials.host.expose_secret(),
                parent.id.clone(),
                parent.workspace_id,
                parent.id,
                CancellationToken::new(),
            );
        }
        Ok(credentials)
    }
    pub(super) async fn dev_upstream(
        &self,
        parent: &pioneer_crud::PackageRecord,
    ) -> Result<DevUpstream> {
        ensure!(
            is_dev(parent)
                && parent.enabled
                && parent.state == "installed"
                && parent.pending_json.is_none(),
            "apps.dev_unavailable"
        );
        let source = read_source(parent)?;
        let mut address = source.address()?;
        ensure!(
            !self.dev_apps.servers.inactive(&parent.id).await,
            "apps.dev_server_unavailable"
        );
        let origin = url::Url::parse(&source.url)?.origin();
        let data = PathBuf::from(&parent.data_path);
        let mut execution = parent.id.clone();
        let credentials = if source.managed() {
            let (host, proxy, run, endpoint) = self
                .dev_apps
                .servers
                .guest_credentials(&parent.id)
                .await
                .context("apps.dev_unavailable")?;
            execution = run;
            address = endpoint;
            DevCredentials {
                host: AuthSecretString::new(host),
                proxy: AuthSecretString::new(proxy),
            }
        } else {
            tokio::task::spawn_blocking(move || {
                DevCredentials::read(&data.join(DEV_CREDENTIALS_FILE))
            })
            .await??
            .context("apps.dev_credentials_missing")?
        };
        let authority = self
            .host_api
            .admit(credentials.host.expose_secret())
            .filter(|scope| {
                scope.app_id == parent.id
                    && scope.execution_id == execution
                    && scope.workspace_id == parent.workspace_id
                    && !scope.cancel.is_cancelled()
            })
            .context("apps.dev_unavailable")?;
        Ok(DevUpstream {
            host_connected: authority.has_connection(),
            address,
            origin,
            credential: credentials.proxy,
            cancellation: authority.cancel.clone(),
        })
    }

    pub(super) async fn dev_server_ready(
        &self,
        parent: &pioneer_crud::PackageRecord,
    ) -> Result<bool> {
        let source = read_source(parent)?;
        let manifest = pioneer_apps::AppManifest::parse(
            parent
                .app_manifest_json
                .as_deref()
                .context("apps.invalid_manifest")?
                .as_bytes(),
        )?;
        self.probe_dev_server(parent, &source, &manifest).await
    }

    async fn probe_dev_server(
        &self,
        parent: &pioneer_crud::PackageRecord,
        source: &DevSource,
        manifest: &pioneer_apps::AppManifest,
    ) -> Result<bool> {
        let upstream = self.dev_upstream(parent).await.ok();
        let address = match &upstream {
            Some(u) => u.address,
            None if source.managed() => return Ok(false),
            None => source.address()?,
        };
        if self.dev_apps.servers.inactive(&parent.id).await {
            return Ok(false);
        }
        let path = manifest
            .runtime()
            .map(|runtime| runtime.readiness.path.as_str())
            .or_else(|| manifest.ui().map(|ui| ui.path.as_str()));
        let Some(path) = path else {
            return Ok(tokio::time::timeout(
                Duration::from_secs(1),
                tokio::net::TcpStream::connect(address),
            )
            .await
            .is_ok_and(|result| result.is_ok()));
        };
        let client = if let Some(client) = self.dev_apps.probe.get() {
            client
        } else {
            let client = reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(1))
                .build()?;
            self.dev_apps.probe.get_or_init(|| client)
        };
        let mut request = client.get(format!("http://{address}{path}"));
        if let Some(upstream) = upstream {
            request = request.header(
                "pioneer-app-execution-credential",
                upstream.credential.expose_secret(),
            );
        }
        Ok(request
            .send()
            .await
            .is_ok_and(|response| response.status().is_success()))
    }

    pub(super) async fn dev_view_execution(&self, app: &str) -> Option<String> {
        self.dev_apps
            .views
            .lock()
            .await
            .get(app)
            .map(|view| view.execution.clone())
    }

    pub(in crate::message) async fn stop_dev_view(&self, app: &str) {
        if let Some((_, _, run, _)) = self.dev_apps.servers.guest_credentials(app).await {
            self.host_api.revoke_execution(&run);
        }
        self.host_api.revoke_execution(app);
        self.invalidate_dev_view(app).await;
    }

    pub(super) async fn dev_connection_state(
        &self,
        parent: &pioneer_crud::PackageRecord,
        reachable: bool,
    ) -> (String, Option<String>) {
        let views = self.dev_apps.views.lock().await;
        let mut diagnostic = views.get(&parent.id).and_then(|v| v.diagnostic.clone());
        if diagnostic.is_none() && parent.state == "interrupted" {
            diagnostic = Some(
                dev_update_wait_reason(parent)
                    .unwrap_or(
                        "apps.dev_operation_interrupted; source or component change not applied",
                    )
                    .into(),
            );
        }
        let state = if diagnostic
            .as_deref()
            .is_some_and(|error| error.starts_with("apps.dev_component_failed"))
        {
            "component_error"
        } else if diagnostic.is_some() {
            "change_not_applied"
        } else if parent.state != "installed" {
            &parent.state
        } else {
            "connected"
        }
        .to_owned();
        drop(views);
        if !reachable && diagnostic.is_none() {
            ("server_unavailable".into(), None)
        } else {
            (state, diagnostic)
        }
    }

    pub(super) fn invalidate_dev_leases(&self, workspace: &str, id: &str) {
        if let Some(grants) = self.view_grant_service() {
            grants.invalidate_app_views(workspace, Some(id), None);
        }
    }

    async fn invalidate_dev_view(&self, app: &str) {
        if let Some(view) = self.dev_apps.views.lock().await.remove(app) {
            if let Some(grants) = self.view_grant_service() {
                grants.invalidate_app_views(&view.workspace, Some(app), None);
            }
        }
    }
    pub(in crate::message) async fn app_view_status(
        &self,
        app: &str,
    ) -> super::runtime::RuntimeStatus {
        match self.crud_store.find_package_installation(app).await {
            Ok(Some(parent)) if is_dev(&parent) => {
                if !parent.enabled {
                    return super::runtime::RuntimeStatus {
                        state: "stopped".into(),
                        failure: None,
                        execution_id: None,
                    };
                }
                let view = self
                    .dev_apps
                    .views
                    .lock()
                    .await
                    .get(app)
                    .map(|view| (view.execution.clone(), view.diagnostic.clone()));
                if let Some((execution, diagnostic)) = view {
                    let (ready, failure) = match self.dev_server_ready(&parent).await {
                        Ok(true) => (true, diagnostic),
                        Ok(false) => (
                            false,
                            diagnostic.or_else(|| Some("apps.dev_server_unavailable".into())),
                        ),
                        Err(error) => (false, diagnostic.or_else(|| Some(error.to_string()))),
                    };
                    let ready = ready
                        && self.dev_view_execution(app).await.as_deref()
                            == Some(execution.as_str());
                    return super::runtime::RuntimeStatus {
                        state: if ready { "ready" } else { "starting" }.into(),
                        failure,
                        execution_id: ready.then_some(execution),
                    };
                }
                return super::runtime::RuntimeStatus {
                    state: "preparing".into(),
                    failure: None,
                    execution_id: None,
                };
            }
            Err(_) => {
                return super::runtime::RuntimeStatus {
                    state: "failed".into(),
                    failure: Some("apps.state_unavailable".into()),
                    execution_id: None,
                };
            }
            _ => {}
        }
        self.app_runtime.status(app).await
    }
    pub(crate) async fn start_dev_apps(&self) {
        let mut slot = self.dev_apps.worker.lock().await;
        if slot.is_some() {
            return;
        }
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let owner = self
            .scoped_with_database_class(pioneer_postgres_pools::PostgresWriteClass::Maintenance);
        let task = tokio::spawn(async move {
            let database = owner.crud_store.database_connection();
            let mut changes = database.work_signal("apps.lifecycle").subscribe();
            let mut workers = BTreeMap::<
                String,
                (
                    CancellationToken,
                    JoinHandle<()>,
                    Arc<tokio::sync::Notify>,
                    i64,
                    String,
                ),
            >::new();
            loop {
                if stop.is_cancelled() {
                    break;
                }
                if tokio::select! { _ = stop.cancelled() => break, result = changes.begin_pass(&database) => result }.is_err() {
                    tokio::select! { _ = stop.cancelled() => break, _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
                    continue;
                }
                let observed = owner.dev_apps.servers.ids().await;
                let discovery: Result<Vec<pioneer_crud::PackageRecord>> = async {
                    let through = owner
                        .crud_store
                        .app_runtime_frontier()
                        .await?
                        .unwrap_or_default();
                    let mut after = String::new();
                    let mut found = Vec::new();
                    loop {
                        let page = owner.crud_store.dev_app_page(&after, &through).await?;
                        if page.is_empty() {
                            break;
                        }
                        for (id, parent) in page {
                            after = id;
                            if let Some(parent) = parent {
                                if is_dev(&parent)
                                    && parent.enabled
                                    && parent.state != "removing"
                                    && pioneer_crud::resolve_workspace_authorization_scope(
                                        &database,
                                        &parent.workspace_id,
                                    )
                                    .await?
                                    .is_some_and(|scope| scope.is_active)
                                {
                                    found.push(parent);
                                }
                            }
                        }
                        tokio::task::yield_now().await;
                    }
                    Ok(found)
                }
                .await;
                if let Ok(parents) = discovery {
                    let seen: BTreeSet<_> = parents.iter().map(|p| p.id.clone()).collect();
                    owner.dev_apps.servers.reconcile(observed, &seen).await;
                    let removed: Vec<_> = workers
                        .keys()
                        .filter(|id| !seen.contains(*id))
                        .cloned()
                        .collect();
                    for id in removed {
                        if let Some((cancel, task, _, _, _)) = workers.remove(&id) {
                            cancel.cancel();
                            let _ = task.await;
                        }
                        owner.stop_dev_view(&id).await;
                    }
                    for parent in parents {
                        if let Some((_, task, wake, revision, state)) = workers.get_mut(&parent.id)
                        {
                            if !task.is_finished() {
                                if *revision != parent.revision || *state != parent.state {
                                    *revision = parent.revision;
                                    *state = parent.state.clone();
                                    wake.notify_one();
                                }
                                continue;
                            }
                        }
                        let token = stop.child_token();
                        let child = token.clone();
                        let this = owner.clone();
                        let id = parent.id.clone();
                        let wake = Arc::new(tokio::sync::Notify::new());
                        let signal = wake.clone();
                        let revision = parent.revision;
                        let state = parent.state.clone();
                        workers.insert(
                            id,
                            (
                                token,
                                tokio::spawn(async move {
                                    this.watch_dev_app(parent, child, signal).await;
                                }),
                                wake,
                                revision,
                                state,
                            ),
                        );
                    }
                } else {
                    tokio::select! { _ = stop.cancelled() => break, _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
                    continue;
                }
                tokio::select! { _ = stop.cancelled() => break, _ = changes.changed() => {} }
            }
            owner
                .dev_apps
                .servers
                .reconcile(owner.dev_apps.servers.ids().await, &BTreeSet::new())
                .await;
            for (id, (cancel, task, _, _, _)) in workers {
                cancel.cancel();
                let _ = task.await;
                owner.stop_dev_view(&id).await;
            }
        });
        *slot = Some((cancel, task));
    }
    pub(crate) async fn shutdown_dev_apps(&self) {
        if let Some((cancel, task)) = self.dev_apps.worker.lock().await.take() {
            cancel.cancel();
            let _ = task.await;
        }
        let servers = &self.dev_apps.servers;
        servers
            .reconcile(servers.ids().await, &BTreeSet::new())
            .await;
    }
    async fn watch_dev_app(
        &self,
        mut parent: pioneer_crud::PackageRecord,
        stop: CancellationToken,
        wake: Arc<tokio::sync::Notify>,
    ) {
        self.invalidate_dev_view(&parent.id).await;
        let source = match read_source(&parent) {
            Ok(source) => source,
            Err(error) => {
                self.dev_apps.views.lock().await.insert(
                    parent.id.clone(),
                    ViewState {
                        workspace: parent.workspace_id.clone(),
                        execution: generate_id(21),
                        diagnostic: Some(error.to_string()),
                    },
                );
                return;
            }
        };
        let signal = wake.clone();
        let interests = Arc::new(std::sync::RwLock::new(BTreeSet::from([source
            .project
            .join("app.json")])));
        let event_error = Arc::new(std::sync::Mutex::new(None::<String>));
        let mut watcher = loop {
            let filter = interests.clone();
            let failures = event_error.clone();
            let signal = signal.clone();
            match RecommendedWatcher::new(
                move |event: notify::Result<notify::Event>| match event {
                    Err(error) => {
                        *failures.lock().unwrap_or_else(|p| p.into_inner()) =
                            Some(error.to_string());
                        signal.notify_one();
                    }
                    Ok(event) if !matches!(event.kind, EventKind::Access(_)) => {
                        let selected = filter.read().unwrap_or_else(|p| p.into_inner());
                        if event.need_rescan()
                            || event.paths.iter().any(|path| {
                                selected.iter().any(|input| {
                                    path == input
                                        || input.starts_with(path)
                                        || path.starts_with(input)
                                })
                            })
                        {
                            signal.notify_one();
                        }
                    }
                    _ => {}
                },
                notify::Config::default().with_follow_symlinks(false),
            ) {
                Ok(watcher) => break watcher,
                Err(error) => {
                    let mut views = self.dev_apps.views.lock().await;
                    let view = views.entry(parent.id.clone()).or_insert_with(|| ViewState {
                        workspace: parent.workspace_id.clone(),
                        execution: generate_id(21),
                        diagnostic: None,
                    });
                    view.diagnostic = Some(format!("apps.dev_watch_failed: {error}"));
                    drop(views);
                    tokio::select! { _ = stop.cancelled() => return, _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
                }
            }
        };
        let mut watched = BTreeSet::new();
        // No recursive project watch: only selected directories and their
        // ancestors, including the parent anchor for source deletion/recreation.
        let mut selected = BTreeSet::from([source.project.join("app.json")]);
        loop {
            if stop.is_cancelled() {
                break;
            }
            let mut targets = BTreeSet::new();
            for path in &selected {
                let mut path = if path.is_dir() {
                    path.as_path()
                } else {
                    path.parent().unwrap_or(&source.project)
                };
                loop {
                    if path.is_dir() {
                        targets.insert(path.to_path_buf());
                    }
                    if path != source.project && source.project.starts_with(path) && path.is_dir() {
                        break;
                    }
                    let Some(next) = path.parent() else {
                        break;
                    };
                    path = next;
                }
            }
            let mut watch_error = event_error.lock().unwrap_or_else(|p| p.into_inner()).take();
            let additions: Vec<_> = targets.difference(&watched).cloned().collect();
            for path in additions {
                match watcher.watch(&path, RecursiveMode::NonRecursive) {
                    Ok(()) => {
                        watched.insert(path);
                    }
                    Err(error) => {
                        watch_error = Some(error.to_string());
                    }
                }
            }
            for path in watched.difference(&targets) {
                let _ = watcher.unwatch(path);
            }
            watched.retain(|path| targets.contains(path));
            let path = source.project.clone();
            let cancellation = stop.clone();
            let filter = interests.clone();
            let planned = super::super::package_delivery::prepare_cancellable({
                let path = path.clone();
                let discovery_stop = stop.clone();
                move |cancel| {
                    let snapshot = pioneer_packages::Snapshot::capture_selected(
                        &path,
                        pioneer_packages::Limits {
                            entry_bytes: 1024 * 1024,
                            expanded_bytes: 1024 * 1024,
                            ..pioneer_apps::SOURCE_LIMITS
                        },
                        &BTreeMap::from([(
                            "app.json".into(),
                            pioneer_packages::SelectionKind::File,
                        )]),
                        &|| cancel.is_cancelled(),
                    )?;
                    let manifest = pioneer_apps::AppManifest::parse(
                        snapshot.file("app.json").context("apps.invalid_manifest")?,
                    )?;
                    let plan = pioneer_apps::SelectionPlan::for_source(&manifest)?;
                    let inputs: BTreeSet<_> =
                        plan.entries().keys().map(|key| path.join(key)).collect();
                    let mut paths = inputs.clone();
                    // Structural capture uses the package walker (limits and
                    // symlink fences), before image/locale/Skill/MCP semantics.
                    // Invalid component content must not hide its directories.
                    if let Ok(snapshot) = pioneer_packages::Snapshot::capture_selected(
                        &path,
                        pioneer_apps::SOURCE_LIMITS,
                        plan.entries(),
                        &|| cancel.is_cancelled() || discovery_stop.is_cancelled(),
                    ) {
                        paths.extend(snapshot.entries().keys().map(|key| path.join(key)));
                    }
                    Ok((inputs, paths))
                }
            })
            .await;
            if let Ok((inputs, paths)) = planned {
                selected.extend(paths);
                filter
                    .write()
                    .unwrap_or_else(|p| p.into_inner())
                    .extend(inputs);
            }
            if stop.is_cancelled() {
                break;
            }
            let retry_watch = watch_error.is_some();
            let outcome: Result<()> = async {
                let current = self
                    .crud_store
                    .find_package_installation(&parent.id)
                    .await?
                    .context("apps.dev_removed")?;
                ensure!(
                    current.enabled && current.state != "removing",
                    "apps.dev_unavailable"
                );
                if let Some(reason) = dev_update_wait_reason(&current) {
                    // Continue the staged update even if its fingerprint was
                    // published or the live project has changed again.
                    let resumed = self
                        .continue_dev_update(&source.context(), &current, None)
                        .await;
                    if let Err(error) = &resumed
                        && matches!(error.to_string().as_str(), "plugins.busy" | "plugins.stale")
                    {
                        anyhow::bail!("{reason}");
                    }
                    resumed?;
                    wake.notify_one();
                    return Ok(());
                }
                ensure!(current.pending_json.is_none(), "apps.dev_mutation_pending");
                if let Some(error) = watch_error {
                    anyhow::bail!("apps.dev_watch_failed: {error}");
                }
                let captured = super::super::package_delivery::prepare_cancellable(move |cancel| {
                    pioneer_apps::PreparedAppSource::capture(
                        &path,
                        pioneer_apps::SOURCE_LIMITS,
                        || cancel.is_cancelled() || cancellation.is_cancelled(),
                    )
                })
                .await?;
                ensure!(!stop.is_cancelled(), "apps.cancelled");
                ensure!(
                    captured.project == source.project,
                    "apps.dev_project_identity_changed"
                );
                if source.managed() {
                    validate_guest_source(&captured)?;
                }
                selected = captured
                    .snapshot
                    .entries()
                    .keys()
                    .map(|key| source.project.join(key))
                    .collect();
                *interests.write().unwrap_or_else(|p| p.into_inner()) = captured
                    .selection
                    .entries()
                    .keys()
                    .map(|key| source.project.join(key))
                    .collect();
                let current = self
                    .crud_store
                    .find_package_installation(&parent.id)
                    .await?
                    .context("apps.dev_removed")?;
                ensure!(
                    current.enabled && current.state != "removing",
                    "apps.dev_unavailable"
                );
                // Lifecycle state may have changed during source capture.
                ensure!(current.pending_json.is_none(), "apps.dev_mutation_pending");
                if current.package_fingerprint != captured.package.tree_digest {
                    self.refresh_dev_app(&source.context(), &current, captured)
                        .await?;
                }
                parent = self
                    .crud_store
                    .find_package_installation(&parent.id)
                    .await?
                    .context("apps.dev_removed")?;
                let failed = self
                    .crud_store
                    .list_plugin_components(&parent.id)
                    .await?
                    .into_iter()
                    .find(|component| component.status == "failed");
                if let Some(component) = failed {
                    anyhow::bail!(
                        "apps.dev_component_failed: {}: {}",
                        component.member_key,
                        component.diagnostic.unwrap_or_default()
                    );
                }
                Ok(())
            }
            .await;
            if stop.is_cancelled() {
                break;
            }
            let host = tokio::select! {
                _ = stop.cancelled() => break,
                result = self.dev_host_credentials(&parent.id, false) => result.map(|_| ()),
            };
            let outcome = outcome.and(host);
            // Resource deferral leaves this source change outstanding. A
            // different App or SDK setup can release capacity silently.
            let retry_install = outcome
                .as_ref()
                .err()
                .is_some_and(|error| AppStorage::install_should_retry(&error.to_string()));
            let mut views = self.dev_apps.views.lock().await;
            let view = views.entry(parent.id.clone()).or_insert_with(|| ViewState {
                workspace: parent.workspace_id.clone(),
                execution: generate_id(21),
                diagnostic: None,
            });
            view.diagnostic = outcome.as_ref().err().map(ToString::to_string);
            drop(views);
            // Reconcile watches after discovering selected subdirectories before
            // sleeping, and recapture once to close the registration race.
            let mut new_dirs = BTreeSet::new();
            for selected in &selected {
                let mut path = selected.as_path();
                while path.starts_with(&source.project) {
                    if path.is_dir() {
                        new_dirs.insert(path.to_path_buf());
                    }
                    let Some(next) = path.parent() else {
                        break;
                    };
                    path = next;
                }
            }
            let additions: Vec<_> = new_dirs.difference(&watched).cloned().collect();
            let mut failed_watch = false;
            for path in additions {
                match watcher.watch(&path, RecursiveMode::NonRecursive) {
                    Ok(()) => {
                        watched.insert(path);
                        wake.notify_one();
                    }
                    Err(error) => {
                        failed_watch = true;
                        if !retry_install
                            && let Some(view) = self.dev_apps.views.lock().await.get_mut(&parent.id)
                        {
                            view.diagnostic = Some(format!("apps.dev_watch_failed: {error}"));
                        }
                    }
                }
            }
            if retry_install {
                // A failed Continue publishes a new revision. Keep the delay
                // even if that notification is already queued.
                tokio::select! {
                    _ = stop.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {},
                }
                continue;
            }
            if failed_watch || retry_watch {
                tokio::select! { _ = stop.cancelled() => break, _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
                continue;
            }
            tokio::select! { _ = stop.cancelled() => break, _ = wake.notified() => { tokio::select! { _ = stop.cancelled() => break, _ = tokio::time::sleep(Duration::from_millis(150)) => {} } } }
            // Directory replacement invalidates native registrations even if
            // the lexical paths are unchanged (notably on Linux).
            for path in &watched {
                let _ = watcher.unwatch(path);
            }
            watched.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dev_credentials_survive_reopening_registration() {
        let data = tempfile::tempdir().unwrap();
        let dev_apps = DevApps::default();
        assert!(
            dev_apps
                .load_credentials(data.path(), false)
                .unwrap()
                .is_none()
        );
        let issued = dev_apps
            .load_credentials(data.path(), true)
            .unwrap()
            .unwrap();
        let restored = dev_apps
            .load_credentials(data.path(), false)
            .unwrap()
            .unwrap();
        let repeated = dev_apps
            .load_credentials(data.path(), true)
            .unwrap()
            .unwrap();
        assert_eq!(restored.host.expose_secret(), issued.host.expose_secret());
        assert_eq!(repeated.host.expose_secret(), issued.host.expose_secret());
        assert_eq!(restored.proxy.expose_secret(), issued.proxy.expose_secret());
        assert_ne!(
            restored.proxy.expose_secret(),
            restored.host.expose_secret()
        );
    }

    #[test]
    fn source_origin_cannot_select_remote_authority_or_embed_credentials() {
        for origin in [
            "http://localhost:3000",
            "http://127.0.0.1:3000",
            "http://[::1]:3000",
        ] {
            let endpoint = address(origin).unwrap();
            assert!(endpoint.ip().is_loopback());
            assert_eq!(endpoint.port(), 3000);
        }
        for origin in [
            "https://localhost:3000",
            "http://example.test:3000",
            "http://192.0.2.1:3000",
            "http://user:secret@localhost:3000",
            "http://localhost:3000/app",
            "http://localhost:3000?token=secret",
            "http://localhost:3000#fragment",
            "http://localhost:0",
            " http://localhost:3000",
        ] {
            assert!(address(origin).is_err(), "{origin}");
        }
    }
}
