//! App UI admission and execution-scoped view grants.
use super::super::*;
use crate::view_grants::{
    AppBrowserView, AppViewGrantScope, ViewGrantDisposition, ViewGrantScope, ViewGrantSubject,
};
use anyhow::{Context, Result};
use pioneer_observability::{
    app_startup::AppTrace,
    scenario::{Correlation, Outcome},
};
impl MessageProcessor {
    pub(crate) fn relay_app_view_base_url(&self) -> Option<pioneer_protocol::GatewayBaseUrl> {
        let status = self.remote_access_supervisor.as_ref()?.status_snapshot();
        (status.state == pioneer_protocol::GatewayRemoteAccessState::Connected)
            .then_some(status.public_base_url)
            .flatten()
    }

    pub(crate) fn app_view_local_port(&self) -> Option<u16> {
        self.gateway_listen_addr
            .read()
            .ok()?
            .map(|address| address.port())
    }

    pub(crate) async fn app_ui_endpoint(
        &self,
        context: &crate::request_context::AuthenticatedRequestContext,
        scope: &AppViewGrantScope,
    ) -> Result<(
        std::net::SocketAddr,
        pioneer_protocol::AuthSecretString,
        tokio_util::sync::CancellationToken,
        Option<url::Origin>,
    )> {
        self.admit_plugin_image(context, &scope.workspace_id)
            .await?;
        let parent = self
            .app_execution_parent(&scope.app_id, Some(context.principal()))
            .await?
            .context("apps.unavailable")?;
        anyhow::ensure!(
            parent.kind == pioneer_protocol::PackageKind::App
                && parent.workspace_id == scope.workspace_id
                && parent.enabled
                && parent.execution_committed(),
            "apps.unavailable"
        );
        if super::dev::is_dev(&parent) {
            anyhow::ensure!(
                self.dev_view_execution(&scope.app_id).await.as_deref()
                    == Some(scope.execution_id.as_str()),
                "apps.execution_unavailable"
            );
            let upstream = self.dev_upstream(&parent).await?;
            return Ok((
                upstream.address,
                upstream.credential,
                upstream.cancellation,
                (!super::dev::read_source(&parent)?.managed()).then_some(upstream.origin),
            ));
        }
        let status = self.app_runtime.status(&scope.app_id).await;
        anyhow::ensure!(
            status.state == "ready"
                && status.execution_id.as_deref() == Some(scope.execution_id.as_str()),
            "apps.execution_unavailable"
        );
        self.app_runtime
            .upstream(&scope.app_id, Some(&scope.execution_id))
            .await
            .map(|(address, credential, cancel)| (address, credential, cancel, None))
            .context("apps.execution_unavailable")
    }
    pub(super) async fn app_open_view(&self, context: &RequestContext, request: JsonRpcRequest) {
        let id = request.id;
        let origin_requested = request.params.as_ref().is_some_and(|params| {
            ["local_origin", "relay_origin"].iter().any(|field| {
                params
                    .get(*field)
                    .and_then(serde_json::Value::as_bool)
                    .is_some()
            })
        });
        let trace = AppTrace::start("gateway.open_view");
        let result: Result<pioneer_protocol::AppViewBootstrap> = async {
            let params: pioneer_protocol::AppViewParams =
                serde_json::from_value(request.params.context("apps.invalid_request")?)?;
            anyhow::ensure!(
                params.relay_origin != Some(true) || params.local_origin.is_none(),
                "apps.invalid_request"
            );
            let find_parent = || async {
                self.app_execution_parent(&params.app_id, Some(context.principal()))
                    .await?
                    .filter(|parent| {
                        parent.kind == pioneer_protocol::PackageKind::App
                            && parent.workspace_id == params.workspace_id
                            && parent.enabled
                            && parent.execution_committed()
                    })
                    .context("apps.unavailable")
            };
            let parent = find_parent().await?;
            let testing = super::testing::is_test(&parent);
            let development = super::dev::is_dev(&parent);
            let managed = development && super::dev::read_source(&parent)?.managed();
            let lock = if development {
                self.app_install_lock(
                    &parent.workspace_id,
                    super::super::packages::app_install_key(&parent),
                )
                .await
            } else {
                self.plugin_mutation_lock(&params.app_id).await
            };
            let _guard = lock
                .try_lock_owned()
                .map_err(|_| anyhow::anyhow!(pioneer_protocol::APPS_OPEN_ADMISSION_BUSY))?;
            let mut parent = find_parent().await?;
            // Dev openings normally hold only App install admission. Recover
            // this checkpoint under the same parent lock as Continue/Remove.
            let _parent_guard = if development && parent.registry_cleanup_pending() {
                let guard = self
                    .plugin_mutation_lock(&params.app_id)
                    .await
                    .try_lock_owned()
                    .map_err(|_| anyhow::anyhow!(pioneer_protocol::APPS_OPEN_ADMISSION_BUSY))?;
                parent = find_parent().await?;
                Some(guard)
            } else {
                None
            };
            if parent.registry_cleanup_pending() {
                self.recover_app_skill_locks(&parent).await?;
            }
            let manifest = pioneer_apps::AppManifest::parse(
                parent
                    .app_manifest_json
                    .as_deref()
                    .context("apps.invalid_manifest")?
                    .as_bytes(),
            )?;
            let ui = manifest.ui().context("apps.no_ui")?;
            let service = self.view_grant_service().context("apps.view_unavailable")?;
            let principal = context.principal();
            let connection = context.connection_id();
            let hold = if managed {
                Some(std::sync::Arc::new(super::idle::AppActivity::default()).hold())
            } else if development {
                None
            } else {
                // A stopped execution still owns the barrier until the lifecycle
                // worker finishes cleanup. Let this opening retry on its ticket.
                if self.app_runtime.is_cleaning_up(&parent.id).await {
                    service.finish_pending_app(connection, &params.app_id, params.opening_id);
                    if self.app_runtime.status(&parent.id).await.failure.as_deref()
                        == Some("apps.disk_capacity")
                    {
                        anyhow::bail!("apps.disk_capacity");
                    }
                    anyhow::bail!("apps.not_ready");
                }
                // Only a new opening may replace a failed execution. Polls
                // for an existing ticket must observe its terminal failure.
                let retry_failed = service
                    .claim_app_opening(
                        connection,
                        &params.app_id,
                        &principal.session_id,
                        params.opening_id,
                    )
                    .map_err(|_| anyhow::anyhow!("apps.view_unavailable"))?;
                self.admit_app_use_locked(&parent, retry_failed).await?
            };
            let mut status_trace = trace.stage("gateway.open_view_status");
            let status = if development {
                self.app_view_status(&params.app_id).await
            } else {
                self.app_runtime.status(&params.app_id).await
            };
            let execution_id = status.execution_id.filter(|_| status.state == "ready");
            let attempt = match (development, execution_id.as_deref()) {
                (true, Some(_)) if managed => Some(self.dev_upstream(&parent).await?.cancellation),
                (false, Some(id)) => self
                    .app_runtime
                    .upstream(&params.app_id, Some(id))
                    .await
                    .map(|(_, _, attempt)| attempt),
                _ => None,
            };
            if execution_id.is_none() || (!development && attempt.is_none()) {
                if matches!(status.state.as_str(), "failed" | "unavailable") {
                    service.finish_pending_app(connection, &params.app_id, params.opening_id);
                    if status.failure.as_deref() == Some("apps.disk_capacity") {
                        anyhow::bail!("apps.disk_capacity");
                    }
                } else if let Some(hold) = hold {
                    service
                        .retain_pending_app(
                            connection,
                            &params.app_id,
                            params.opening_id,
                            &principal.session_id,
                            hold,
                        )
                        .map_err(|_| anyhow::anyhow!("apps.view_unavailable"))?;
                }
                status_trace.detail("not_ready");
                status_trace.finish(Outcome::Failed);
                anyhow::bail!("apps.not_ready");
            }
            status_trace.finish(Outcome::Confirmed);
            let execution_id = execution_id.context("apps.not_ready")?;
            let links: Vec<Correlation> = self
                .app_runtime
                .startup_correlation(&params.app_id, parent.revision)
                .await
                .into_iter()
                .collect();
            let mut grant =
                AppTrace::linked("gateway.open_view_grant", &trace.correlation(), &links);
            let dev_url = if development && !managed {
                Some(super::dev::view_url(&parent)?)
            } else {
                None
            };
            let origin = if development && !managed {
                None
            } else if params.relay_origin == Some(true) {
                self.relay_app_view_base_url()
                    .and_then(|base| service.app_origins.relay_origin(&base, &parent.id))
                    .or_else(|| service.app_origins.origin(&parent.id, false))
            } else {
                params
                    .local_origin
                    .and_then(|local| service.app_origins.origin(&parent.id, local))
            };
            anyhow::ensure!(!managed || origin.is_some(), "apps.view_unavailable");
            let browser = origin.as_ref().map(|origin| AppBrowserView {
                origin: origin.clone(),
                entry_path: ui.path.clone(),
            });
            let scope = ViewGrantScope {
                gateway_id: principal.gateway_id.clone(),
                principal_id: principal.principal_id.clone(),
                auth_session_id: principal.session_id.clone(),
                disposition: ViewGrantDisposition::Inline,
                subject: ViewGrantSubject::App(AppViewGrantScope {
                    workspace_id: parent.workspace_id,
                    app_id: parent.id,
                    execution_id: execution_id.clone(),
                }),
            };
            let issued = if development && !managed {
                service.mint(scope)
            } else {
                let issued = service.mint_app(
                    scope,
                    connection,
                    hold.context("apps.not_ready")?,
                    &attempt.context("apps.not_ready")?,
                    browser,
                );
                service.finish_pending_app(connection, &params.app_id, params.opening_id);
                issued
            }
            .map_err(|_| anyhow::anyhow!("apps.view_unavailable"))?;
            let issued_url = issued.secret.into_relative_url();
            let token = issued_url
                .strip_prefix("/storage/views/")
                .context("apps.view_unavailable")?;
            let origin_url = origin.map(|origin| {
                pioneer_protocol::AuthSecretString::new(format!(
                    "{origin}{}{token}",
                    pioneer_protocol::APP_VIEW_BOOTSTRAP_PATH,
                ))
            });
            let entry = if origin_url.is_some() {
                "/"
            } else {
                ui.path.as_str()
            };
            grant.finish(Outcome::Confirmed);
            Ok(pioneer_protocol::AppViewBootstrap {
                testing,
                development,
                dev_url,
                origin_url,
                package_revision: parent.revision,
                relative_url: pioneer_protocol::AuthSecretString::new(format!(
                    "/storage/app-views/{token}{entry}"
                )),
                expires_at: issued.expires_at_unix,
                execution_id,
                title: {
                    let title = manifest.presentation("", &Default::default()).name;
                    if testing {
                        format!("[Test] {title}")
                    } else {
                        title
                    }
                },
            })
        }
        .await;
        trace.result(&result);
        match result {
            Ok(value) => {
                if let Ok(response) =
                    pioneer_protocol::JsonRpcResponse::from_result(id.clone(), &value)
                {
                    let _ = self.send_json(context.connection_id(), &response).await;
                }
            }
            Err(error) if error.to_string() == pioneer_protocol::APPS_UNSUPPORTED_HOST_PLATFORM => {
                let code = pioneer_protocol::APPS_UNSUPPORTED_HOST_PLATFORM;
                let mut response = super::super::packages::plugin_error(&id, code);
                response.error.data = Some(serde_json::json!({"code": code}));
                self.send_error(context.connection_id(), response).await;
            }
            Err(error)
                if matches!(
                    error.to_string().as_str(),
                    "apps.not_ready" | pioneer_protocol::APPS_OPEN_ADMISSION_BUSY
                ) =>
            {
                let mut response =
                    super::super::packages::plugin_error(&id, "apps.view_unavailable");
                response.error.data = Some(
                    if error.to_string() == pioneer_protocol::APPS_OPEN_ADMISSION_BUSY {
                        serde_json::json!({"code": "apps.not_ready", "open_admission_busy": true})
                    } else {
                        serde_json::json!({"code": "apps.not_ready"})
                    },
                );
                self.send_error(context.connection_id(), response).await;
            }
            Err(error) if error.to_string() == "apps.disk_capacity" => {
                let response = super::super::packages::plugin_error(&id, "apps.disk_capacity");
                self.send_error(context.connection_id(), response).await;
            }
            Err(error) if error.to_string() == "apps.view_denied" => {
                self.send_error(
                    context.connection_id(),
                    pioneer_protocol::JsonRpcErrorResponse::new(
                        Some(id.clone()),
                        pioneer_protocol::FORBIDDEN_CODE,
                        "apps.view_denied",
                    ),
                )
                .await
            }
            Err(_) => {
                let mut response =
                    super::super::packages::plugin_error(&id, "apps.view_unavailable");
                if origin_requested {
                    // Distinguish a handled origin-capable open from an
                    // older Gateway rejecting its unknown request field.
                    response.error.data =
                        Some(serde_json::json!({"code": "apps.origin_open_failed"}));
                }
                self.send_error(context.connection_id(), response).await;
            }
        }
    }
}

impl MessageProcessor {
    pub(super) async fn app_runtime_info_for(
        &self,
        workspace_id: &str,
        app_id: &str,
        include_logs: bool,
    ) -> Result<pioneer_protocol::AppRuntimeInfo> {
        let parent = self
            .crud_store
            .find_package_installation(app_id)
            .await?
            .filter(|p| {
                p.workspace_id == workspace_id && p.kind == pioneer_protocol::PackageKind::App
            })
            .context("apps.not_found")?;
        let status = self.app_view_status(&parent.id).await;
        let logs = if include_logs {
            self.app_runtime.logs(&parent.id).await
        } else {
            Vec::new()
        };
        Ok(pioneer_protocol::AppRuntimeInfo {
            state: status.state,
            execution_id: status.execution_id,
            diagnostic: status.failure,
            logs,
        })
    }

    pub(super) async fn app_runtime_info(&self, context: &RequestContext, request: JsonRpcRequest) {
        let id = request.id;
        let result: Result<pioneer_protocol::AppRuntimeInfo> = async {
            let params: pioneer_protocol::AppViewParams =
                serde_json::from_value(request.params.context("apps.invalid_request")?)?;
            self.app_runtime_info_for(
                &params.workspace_id,
                &params.app_id,
                context.principal().kind == pioneer_protocol::PrincipalKind::Superuser,
            )
            .await
        }
        .await;
        match result {
            Ok(info) => {
                if let Ok(response) =
                    pioneer_protocol::JsonRpcResponse::from_result(id.clone(), &info)
                {
                    let _ = self.send_json(context.connection_id(), &response).await;
                }
            }
            Err(_) => {
                self.send_error(
                    context.connection_id(),
                    super::super::packages::plugin_error(&id, "apps.unavailable"),
                )
                .await
            }
        }
    }
}

impl MessageProcessor {
    pub(super) async fn app_view_lease(&self, context: &RequestContext, request: JsonRpcRequest) {
        let close = request.method == pioneer_protocol::constants::methods::APPS_CLOSE_VIEW;
        let id = request.id;
        let result: Result<pioneer_protocol::AppViewLeaseResponse> = async {
            let params: pioneer_protocol::AppViewLeaseParams =
                serde_json::from_value(request.params.context("apps.invalid_request")?)?;
            let presented = params
                .relative_url
                .expose_secret()
                .strip_prefix("/storage/app-views/")
                .and_then(|tail| tail.split('/').next())
                .filter(|s| s.len() == 43)
                .context("apps.invalid_view")?;
            let service = self.view_grant_service().context("apps.unavailable")?;
            let resolved_scope = service
                .app_scope(presented)
                .map_err(|_| anyhow::anyhow!("apps.invalid_view"))?;
            let principal = context.principal();
            let scope = &resolved_scope;
            anyhow::ensure!(
                scope.gateway_id == principal.gateway_id
                    && scope.principal_id == principal.principal_id
                    && scope.auth_session_id == principal.session_id,
                "apps.invalid_view"
            );
            let ViewGrantSubject::App(app) = &scope.subject else {
                anyhow::bail!("apps.invalid_view");
            };
            if close {
                service
                    .close_app(presented, scope)
                    .map_err(|_| anyhow::anyhow!("apps.invalid_view"))?;
                return Ok(pioneer_protocol::AppViewLeaseResponse { expires_at: 0 });
            }
            let check = pioneer_protocol::JsonRpcRequest {
                jsonrpc: "2.0".into(),
                id: id.clone(),
                method: pioneer_protocol::constants::methods::APPS_DETAILS.into(),
                params: Some(
                    serde_json::json!({"workspace_id":app.workspace_id,"app_id":app.app_id}),
                ),
            };
            self.authorize_normal_request(context, &check)
                .await
                .map_err(|_| anyhow::anyhow!("apps.invalid_view"))?;
            let parent = self
                .app_execution_parent(&app.app_id, Some(context.principal()))
                .await?
                .context("apps.unavailable")?;
            anyhow::ensure!(
                parent.enabled
                    && parent.execution_committed()
                    && parent.workspace_id == app.workspace_id,
                "apps.unavailable"
            );
            let execution = if super::dev::is_dev(&parent) {
                self.dev_view_execution(&app.app_id).await
            } else {
                let status = self.app_runtime.status(&app.app_id).await;
                (status.state == "ready")
                    .then_some(status.execution_id)
                    .flatten()
            };
            anyhow::ensure!(
                execution.as_deref() == Some(app.execution_id.as_str()),
                "apps.unavailable"
            );
            let expires_at = service
                .renew_app(presented, scope)
                .map_err(|_| anyhow::anyhow!("apps.invalid_view"))?;
            Ok(pioneer_protocol::AppViewLeaseResponse { expires_at })
        }
        .await;
        match result {
            Ok(value) => {
                if let Ok(response) =
                    pioneer_protocol::JsonRpcResponse::from_result(id.clone(), &value)
                {
                    let _ = self.send_json(context.connection_id(), &response).await;
                }
            }
            Err(_) => {
                self.send_error(
                    context.connection_id(),
                    super::super::packages::plugin_error(&id, "apps.view_unavailable"),
                )
                .await
            }
        }
    }
}
