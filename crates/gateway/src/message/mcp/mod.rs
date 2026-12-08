use super::*;
use anyhow::{Context, Result};
use pioneer_crud::{
    McpAuditEventRecord, McpServerCatalogSnapshotRecord, McpServerInstallationRecord,
};
use pioneer_mcp::{
    InstallParseContext, McpScopeKind, McpSecretRef, McpServerInstallation, McpTransportConfig,
    parse_install_config,
};
use serde_json::json;
use std::collections::BTreeSet;
use std::str::FromStr;
use tracing::warn;

use crate::secrets::McpSecretDeleteReport;

const MCP_ERROR_INVALID_REQUEST: &str = "mcp.invalid_request";
const MCP_ERROR_NOT_FOUND: &str = "mcp.not_found";
const MCP_ERROR_INTERNAL: &str = "mcp.internal_error";

mod details;
mod install;
pub(super) use install::{PackageMcpOAuth, remap_owned_secret_refs};
mod list;
pub(in crate::message) use list::mcp_installation_is_disclosed;
mod oauth;
pub(crate) mod package;
mod policy;
mod restart;
mod uninstall;

impl MessageProcessor {
    pub(crate) async fn initialize_mcp_workspaces_with_retry(
        self: &std::sync::Arc<Self>,
        cancellation: &tokio_util::sync::CancellationToken,
        on_degraded: impl Fn(bool),
    ) -> Result<()> {
        let maintenance = self.for_background_reconciliation();
        let mut initialized = std::collections::HashSet::new();
        let mut retry_delay = std::time::Duration::from_millis(250);
        loop {
            if cancellation.is_cancelled() {
                anyhow::bail!("MCP workspace initialization cancelled");
            }
            let trace = pioneer_observability::GatewayOperationTrace::start(
                pioneer_observability::GatewayOperation::McpWorkspaceInitialize,
            );
            let workspaces_stage =
                trace.stage(pioneer_observability::GatewayOperationStage::McpWorkspacesLoad);
            let workspaces = match maintenance.workspace_manager.list_workspaces().await {
                Ok(workspaces) => {
                    workspaces_stage.succeed();
                    workspaces
                        .into_iter()
                        .filter(|workspace| workspace.is_active)
                        .collect::<Vec<_>>()
                }
                Err(error) => {
                    drop(workspaces_stage);
                    on_degraded(true);
                    warn!(
                        error = %error,
                        "failed to list workspaces for MCP startup supervisor"
                    );
                    trace.finish_failure();
                    tokio::select! {
                        _ = cancellation.cancelled() => anyhow::bail!("MCP workspace initialization cancelled"),
                        _ = tokio::time::sleep(retry_delay) => {}
                    }
                    retry_delay = retry_delay
                        .saturating_mul(2)
                        .min(std::time::Duration::from_secs(30));
                    continue;
                }
            };

            let current_workspace_ids = workspaces
                .iter()
                .map(|workspace| workspace.id.clone())
                .collect::<std::collections::HashSet<_>>();
            initialized.retain(|workspace_id| current_workspace_ids.contains(workspace_id));
            let pending_workspaces = workspaces
                .into_iter()
                .filter(|workspace| !initialized.contains(&workspace.id))
                .collect::<Vec<_>>();
            let mut first_error = None;
            for workspace in pending_workspaces {
                if cancellation.is_cancelled() {
                    trace.finish_cancelled();
                    anyhow::bail!("MCP workspace initialization cancelled");
                }
                let reload_stage =
                    trace.stage(pioneer_observability::GatewayOperationStage::McpWorkspaceReload);
                if let Err(error) = maintenance
                    .mcp_service
                    .reload_workspace_for_maintenance(workspace.id.as_str())
                    .await
                {
                    drop(reload_stage);
                    warn!(
                        workspace_id = workspace.id.as_str(),
                        error = %format!("{error:#}"),
                        "failed to start MCP workspace runtime"
                    );
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                } else {
                    reload_stage.succeed();
                    initialized.insert(workspace.id);
                }
            }
            if let Some(error) = first_error {
                on_degraded(true);
                trace.finish_failure();
                warn!(
                    error = %format!("{error:#}"),
                    retry_delay_ms = retry_delay.as_millis() as u64,
                    "MCP workspace initialization incomplete; retrying"
                );
                tokio::select! {
                    _ = cancellation.cancelled() => anyhow::bail!("MCP workspace initialization cancelled"),
                    _ = tokio::time::sleep(retry_delay) => {}
                }
                retry_delay = retry_delay
                    .saturating_mul(2)
                    .min(std::time::Duration::from_secs(30));
            } else {
                if cancellation.is_cancelled() {
                    trace.finish_cancelled();
                    anyhow::bail!("MCP workspace initialization cancelled");
                }
                on_degraded(false);
                trace.finish_success();
                return Ok(());
            }
        }
    }
}

fn mcp_error(
    request_id: Option<RequestId>,
    jsonrpc_code: i64,
    code: &'static str,
    message: impl Into<String>,
    details: serde_json::Value,
) -> JsonRpcErrorResponse {
    let message = message.into();
    let public_code = match code {
        MCP_ERROR_INVALID_REQUEST => pioneer_protocol::PublicErrorCode::InvalidInput,
        MCP_ERROR_NOT_FOUND => pioneer_protocol::PublicErrorCode::NotFound,
        _ => pioneer_protocol::PublicErrorCode::Internal,
    };
    let public_error = crate::public_error::build_public_error(
        public_code,
        pioneer_protocol::PublicErrorStage::Discovery,
    );
    match code {
        MCP_ERROR_INVALID_REQUEST => crate::public_error::report_expected_failure(
            &public_error,
            "mcp_request",
            "invalid_request",
        ),
        MCP_ERROR_NOT_FOUND => {
            crate::public_error::report_expected_failure(&public_error, "mcp_request", "not_found")
        }
        _ => crate::public_error::report_agent_failure(
            &public_error,
            format!("{code}: {message}; details={details}"),
        ),
    }
    JsonRpcErrorResponse {
        jsonrpc: pioneer_protocol::JSONRPC_VERSION.to_owned(),
        id: request_id,
        error: pioneer_protocol::JsonRpcError {
            code: jsonrpc_code,
            message: public_error.message.clone(),
            data: Some(json!({
                "public_error": public_error,
            })),
        },
    }
}

fn to_protocol_validation(
    diagnostic: &pioneer_mcp::McpValidationDiagnostic,
) -> McpValidationDiagnostic {
    McpValidationDiagnostic {
        code: diagnostic.code.clone(),
        level: match diagnostic.level {
            pioneer_mcp::McpDiagnosticLevel::Warning => McpDiagnosticLevel::Warning,
            pioneer_mcp::McpDiagnosticLevel::Error => McpDiagnosticLevel::Error,
        },
        message: diagnostic.message.clone(),
        field_path: diagnostic.field_path.clone(),
    }
}

pub(super) fn installation_record_from_domain(
    installation: &McpServerInstallation,
) -> Result<McpServerInstallationRecord> {
    Ok(McpServerInstallationRecord {
        id: None,
        scope_kind: installation.scope_kind.as_str().to_owned(),
        scope_key: installation.scope_key.clone(),
        name: installation.name.clone(),
        display_name: installation.display_name.clone(),
        source_kind: installation.source_kind.as_str().to_owned(),
        source_ref: serde_json::to_string(&installation.source_ref)
            .context("failed to encode MCP source_ref")?,
        transport_kind: installation.transport_kind().to_owned(),
        transport_json: serde_json::to_string(&installation.transport)
            .context("failed to encode MCP transport")?,
        auth_json: serde_json::to_string(&installation.auth)
            .context("failed to encode MCP auth config")?,
        secret_refs_json: serde_json::to_string(&installation.secret_refs)
            .context("failed to encode MCP secret refs")?,
        enabled: installation.enabled,
        allow_implicit_invocation: installation.allow_implicit_invocation,
        required: installation.required,
        fingerprint: installation.fingerprint.clone(),
        updated_at_unix: 0,
    })
}

fn parse_mcp_secret_ref_ids(secret_refs_json: &str) -> Result<BTreeSet<String>> {
    let refs = serde_json::from_str::<Vec<McpSecretRef>>(secret_refs_json)
        .context("failed to decode MCP secret refs")?;
    Ok(refs
        .into_iter()
        .map(|secret_ref| secret_ref.ref_id)
        .collect())
}

fn mcp_secret_ref_ids(refs: &[McpSecretRef]) -> BTreeSet<String> {
    refs.iter()
        .map(|secret_ref| secret_ref.ref_id.clone())
        .collect()
}

fn mcp_secret_label(server_name: &str, refs: &[McpSecretRef], ref_id: &str) -> String {
    refs.iter()
        .find(|secret_ref| secret_ref.ref_id == ref_id)
        .map(|secret_ref| format!("{server_name}:{}:{}", secret_ref.source, secret_ref.name))
        .unwrap_or_else(|| ref_id.to_owned())
}

fn warn_mcp_secret_delete_report(context: &str, report: &McpSecretDeleteReport) {
    if report.failed.is_empty() {
        return;
    }

    warn!(
        cleanup_context = context,
        attempted = report.attempted,
        deleted = report.deleted,
        missing = report.missing,
        failed = ?report.failed,
        "failed to delete MCP secrets"
    );
}

fn list_item_from_record(record: &McpServerInstallationRecord) -> McpListItem {
    list_item_from_record_with_catalog_and_runtime(record, None, None)
        .expect("fresh MCP installation record should map to protocol item")
}

fn list_item_from_record_with_catalog_and_runtime(
    record: &McpServerInstallationRecord,
    catalog: Option<&McpServerCatalogSnapshotRecord>,
    runtime: Option<&pioneer_mcp::McpServerRuntimeSnapshot>,
) -> Result<McpListItem> {
    let runtime_state = runtime
        .map(|runtime| protocol_runtime_state(runtime.state))
        .unwrap_or_else(|| {
            if record.enabled {
                McpRuntimeState::NotStarted
            } else {
                McpRuntimeState::Disabled
            }
        });
    Ok(McpListItem {
        plugin_owner: None,
        package_owner: None,
        id: record.id.clone().unwrap_or_default(),
        name: record.name.clone(),
        display_name: record.display_name.clone(),
        scope: protocol_scope_kind(record.scope_kind.as_str())?,
        policy: McpPolicyState {
            enabled: record.enabled,
            allow_implicit_invocation: record.allow_implicit_invocation,
        },
        required: record.required,
        runtime: McpRuntimeStatus {
            state: runtime_state,
            live: runtime.map(|runtime| runtime.live).unwrap_or(false),
            last_seen_at: runtime.and_then(|runtime| runtime.last_seen_at_unix),
        },
        tools_count: catalog
            .map(|catalog| count_json_array(catalog.tools_json.as_str()))
            .unwrap_or(0),
        resources_count: catalog
            .map(|catalog| count_json_array(catalog.resources_json.as_str()))
            .unwrap_or(0),
        resource_templates_count: catalog
            .map(|catalog| count_json_array(catalog.resource_templates_json.as_str()))
            .unwrap_or(0),
        prompts_count: catalog
            .map(|catalog| count_json_array(catalog.prompts_json.as_str()))
            .unwrap_or(0),
        status: McpServerStatus::from(runtime_state),
    })
}

fn protocol_runtime_state(state: pioneer_mcp::McpRuntimeState) -> McpRuntimeState {
    match state {
        pioneer_mcp::McpRuntimeState::NotStarted => McpRuntimeState::NotStarted,
        pioneer_mcp::McpRuntimeState::Disabled => McpRuntimeState::Disabled,
        pioneer_mcp::McpRuntimeState::Starting => McpRuntimeState::Starting,
        pioneer_mcp::McpRuntimeState::Ready => McpRuntimeState::Ready,
        pioneer_mcp::McpRuntimeState::Degraded => McpRuntimeState::Degraded,
        pioneer_mcp::McpRuntimeState::AuthRequired => McpRuntimeState::AuthRequired,
        pioneer_mcp::McpRuntimeState::Failed => McpRuntimeState::Failed,
        pioneer_mcp::McpRuntimeState::Stopping => McpRuntimeState::Stopping,
        pioneer_mcp::McpRuntimeState::Stopped => McpRuntimeState::Stopped,
        pioneer_mcp::McpRuntimeState::Restarting => McpRuntimeState::Restarting,
    }
}

fn count_json_array(value: &str) -> usize {
    serde_json::from_str::<Vec<serde_json::Value>>(value)
        .map(|items| items.len())
        .unwrap_or(0)
}

fn protocol_scope_kind(value: &str) -> Result<pioneer_protocol::McpScopeKind> {
    match value {
        "workspace" => Ok(pioneer_protocol::McpScopeKind::Workspace),
        "user" => Ok(pioneer_protocol::McpScopeKind::User),
        other => anyhow::bail!("unknown MCP scope kind `{other}`"),
    }
}

fn protocol_source_kind(value: &str) -> Result<McpSourceKind> {
    match value {
        "config" => Ok(McpSourceKind::Config),
        other => anyhow::bail!("unknown MCP source kind `{other}`"),
    }
}

fn transport_summary(kind: &str, transport_json: &str) -> Result<McpTransportSummary> {
    let parsed = serde_json::from_str::<McpTransportConfig>(transport_json)
        .with_context(|| format!("failed to decode normalized MCP transport `{kind}`"))?;
    match parsed {
        McpTransportConfig::Stdio { command, .. } => Ok(McpTransportSummary::Stdio { command }),
        McpTransportConfig::StreamableHttp { url, .. } => {
            Ok(McpTransportSummary::StreamableHttp { url })
        }
    }
}

impl MessageProcessor {
    pub(crate) async fn notify_mcp_changed(
        &self,
        workspace_id: &str,
        changed: Vec<McpChangedItem>,
        _event_timestamp_secs: i64,
    ) {
        if changed.is_empty() {
            return;
        }

        // Runtime configuration changes availability, not authorization grants.
        // Keep this on the MCP notification stream instead of a policy fence.
        let snapshot_version = self.next_mcp_snapshot_version();
        let notification = McpChangedNotification {
            workspace_id: workspace_id.to_owned(),
            snapshot_version,
            changed,
        };
        // Owned configuration/policy/removal already publishes its exact parent
        // under native parent admission. Standalone changes affect no parent.
        self.send_gateway_management_notification(events::MCP_CHANGED, &notification)
            .await;
    }

    /// Standalone RPCs acknowledge the write before notifications and runtime
    /// reload, preserving their existing ordering without a second installer.
    pub(super) async fn publish_mcp_changes(
        &self,
        workspace_id: &str,
        changed: Vec<McpChangedItem>,
    ) {
        self.notify_mcp_changed(workspace_id, changed, now_timestamp_secs())
            .await;
        if let Err(error) = self.mcp_service.reload_workspace(workspace_id).await {
            warn!(
                workspace_id,
                error = %format!("{error:#}"),
                "failed to reload MCP runtime after configuration change"
            );
        }
    }

    async fn validate_mcp_workspace(
        &self,
        connection_id: ConnectionId,
        request_id: RequestId,
        workspace_id: String,
        method: &str,
    ) -> std::result::Result<String, JsonRpcErrorResponse> {
        if workspace_id.trim().is_empty() {
            return Err(mcp_error(
                Some(request_id),
                INVALID_PARAMS_CODE,
                MCP_ERROR_INVALID_REQUEST,
                format!("`workspace_id` is required for `{method}`"),
                json!({}),
            ));
        }

        let workspace_id =
            self.workspace_manager
                .validate_workspace_id(workspace_id.as_str())
                .await
                .map_err(|error| match error {
                    WorkspaceError::Internal(message)
                    | WorkspaceError::DatabaseConflict(message) => mcp_error(
                        Some(request_id.clone()),
                        INVALID_REQUEST_CODE,
                        MCP_ERROR_INTERNAL,
                        format!("failed to validate workspace: {message}"),
                        json!({}),
                    ),
                    WorkspaceError::WorkspaceNotFound(_) | WorkspaceError::WorkspaceInactive(_) => {
                        mcp_error(
                            Some(request_id.clone()),
                            INVALID_PARAMS_CODE,
                            MCP_ERROR_NOT_FOUND,
                            format!("workspace `{}` is unavailable", workspace_id),
                            json!({"workspace_id": workspace_id}),
                        )
                    }
                    WorkspaceError::InvalidWorkspaceId
                    | WorkspaceError::InvalidWorkspaceName
                    | WorkspaceError::InvalidRecentWindow
                    | WorkspaceError::NoWorkspaceUpdateFields => mcp_error(
                        Some(request_id.clone()),
                        INVALID_PARAMS_CODE,
                        MCP_ERROR_INVALID_REQUEST,
                        format!("invalid workspace_id for `{method}`"),
                        json!({"workspace_id": workspace_id}),
                    ),
                })?;

        self.session_manager
            .set_connection_workspace(connection_id, Some(workspace_id.clone()))
            .await;

        Ok(workspace_id)
    }
}

#[cfg(test)]
mod public_error_tests {
    use super::*;
    use crate::public_error::test_support::*;

    #[test]
    fn mcp_refusals_are_expected_and_unknown_causes_remain_correlated_errors() {
        for (cause, public_code, expected) in [
            (
                MCP_ERROR_INVALID_REQUEST,
                pioneer_protocol::PublicErrorCode::InvalidInput,
                true,
            ),
            (
                MCP_ERROR_NOT_FOUND,
                pioneer_protocol::PublicErrorCode::NotFound,
                true,
            ),
            (
                MCP_ERROR_INTERNAL,
                pioneer_protocol::PublicErrorCode::Internal,
                false,
            ),
            (
                "mcp.unclassified",
                pioneer_protocol::PublicErrorCode::Internal,
                false,
            ),
        ] {
            let (response, events) = capture_events(|| {
                mcp_error(
                    None,
                    INVALID_PARAMS_CODE,
                    cause,
                    "bearer-token /private/path",
                    json!({"private": "bearer-token /private/path"}),
                )
            });
            let encoded = serde_json::to_string(&response).unwrap();
            assert!(!encoded.contains("bearer-token"));
            assert!(!encoded.contains("/private/path"));
            assert_eq!(response.error.code, INVALID_PARAMS_CODE);
            let public: pioneer_protocol::PublicError =
                serde_json::from_value(response.error.data.unwrap()["public_error"].clone())
                    .unwrap();
            assert_eq!(public.code, public_code);
            assert_eq!(public.stage, pioneer_protocol::PublicErrorStage::Discovery);
            if expected {
                assert!(events.is_empty());
            } else {
                assert_eq!(events.len(), 1);
                assert_correlated(&events[0], &public);
            }
        }
    }
}
