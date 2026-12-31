use super::*;

impl MessageProcessor {
    pub(crate) async fn mcp_uninstall(
        &self,
        request_context: &RequestContext,
        request_id: RequestId,
        params: McpUninstallParams,
    ) {
        match self
            .uninstall_mcp_deferred(request_context, request_id.clone(), params)
            .await
        {
            Ok((payload, workspace, changed)) => {
                match JsonRpcResponse::from_result(request_id, &payload) {
                    Ok(response) => {
                        if let Err(error) = self
                            .send_json(request_context.connection_id(), &response)
                            .await
                        {
                            warn!(error = %error, "failed to send mcp_uninstall response");
                        }
                    }
                    Err(error) => {
                        self.send_error(
                            request_context.connection_id(),
                            mcp_error(
                                None,
                                INVALID_REQUEST_CODE,
                                MCP_ERROR_INTERNAL,
                                "failed to encode uninstall response",
                                json!({"error": format!("{error:#}")}),
                            ),
                        )
                        .await
                    }
                }
                self.publish_mcp_changes(&workspace, changed).await;
            }
            Err(error) => {
                self.send_error(request_context.connection_id(), error)
                    .await
            }
        }
    }

    async fn uninstall_mcp_deferred(
        &self,
        request_context: &RequestContext,
        request_id: RequestId,
        params: McpUninstallParams,
    ) -> std::result::Result<
        (McpUninstallResponse, String, Vec<McpChangedItem>),
        JsonRpcErrorResponse,
    > {
        let deadline = self.agent_manager.control_operation_deadline();
        let scope = if params.scope_kind.as_str() == "workspace" {
            params.workspace_id.as_str()
        } else {
            "default"
        };
        let row = self
            .crud_store
            .find_mcp_server_installation(params.scope_kind.as_str(), scope, params.name.trim())
            .await
            .map_err(|_| {
                mcp_error(
                    Some(request_id.clone()),
                    INVALID_REQUEST_CODE,
                    MCP_ERROR_INTERNAL,
                    "failed to read MCP installation",
                    json!({}),
                )
            })?;
        let native = match row.as_ref().and_then(|row| row.id.as_deref()) {
            Some(id) => self
                .begin_native_plugin_change(
                    request_context,
                    &request_id,
                    &params.workspace_id,
                    "mcp",
                    id,
                    "remove",
                    &[],
                    deadline,
                )
                .await
                .map_err(|error| {
                    mcp_error(
                        Some(request_id.clone()),
                        INVALID_REQUEST_CODE,
                        MCP_ERROR_INVALID_REQUEST,
                        super::super::packages::native_plugin_error_code(&error),
                        json!({}),
                    )
                })?,
            None => None,
        };
        let work = self.uninstall_mcp_deferred_with_plugin_change(
            Some(request_context),
            request_id.clone(),
            params,
            native.as_ref().map(|change| &change.write),
        );
        let result = work.await;
        match (result, native) {
            (Ok(payload), Some(change)) => {
                self.finish_native_plugin_change(change)
                    .await
                    .map_err(|error| {
                        mcp_error(
                            Some(request_id),
                            INVALID_REQUEST_CODE,
                            MCP_ERROR_INTERNAL,
                            super::super::packages::native_plugin_error_code(&error),
                            json!({}),
                        )
                    })?;
                Ok(payload)
            }
            (Err(_), Some(change)) => {
                let _ = self
                    .interrupt_native_plugin_change(&change, "plugins.component_remove_failed")
                    .await;
                Err(mcp_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    MCP_ERROR_INTERNAL,
                    "plugin component removal requires repair",
                    json!({}),
                ))
            }
            (result, None) => result,
        }
    }

    pub(crate) async fn uninstall_mcp_with_plugin_change(
        &self,
        request_context: Option<&RequestContext>,
        request_id: RequestId,
        params: McpUninstallParams,
        native: Option<&pioneer_crud::PluginNativeWrite>,
    ) -> std::result::Result<McpUninstallResponse, JsonRpcErrorResponse> {
        let (response, workspace, changed) = self
            .uninstall_mcp_deferred_with_plugin_change(request_context, request_id, params, native)
            .await?;
        self.publish_mcp_changes(&workspace, changed).await;
        Ok(response)
    }

    async fn uninstall_mcp_deferred_with_plugin_change(
        &self,
        request_context: Option<&RequestContext>,
        request_id: RequestId,
        params: McpUninstallParams,
        native: Option<&pioneer_crud::PluginNativeWrite>,
    ) -> std::result::Result<
        (McpUninstallResponse, String, Vec<McpChangedItem>),
        JsonRpcErrorResponse,
    > {
        let workspace_id = if let Some(ctx) = request_context {
            self.validate_mcp_workspace(
                ctx.connection_id(),
                request_id.clone(),
                params.workspace_id,
                methods::MCP_UNINSTALL,
            )
            .await?
        } else if native.is_some_and(|n| n.kind == pioneer_protocol::PackageKind::App) {
            params.workspace_id
        } else {
            return Err(crate::message::packages::plugin_error(
                &request_id,
                "apps.invalid_component",
            ));
        };

        let name = params.name.trim().to_owned();
        if name.is_empty() {
            return Err(mcp_error(
                Some(request_id),
                INVALID_PARAMS_CODE,
                MCP_ERROR_INVALID_REQUEST,
                "MCP server name is required",
                json!({"name": params.name}),
            ));
        }

        let scope_kind = match McpScopeKind::from_str(params.scope_kind.as_str()) {
            Ok(scope_kind) => scope_kind,
            Err(error) => {
                return Err(mcp_error(
                    Some(request_id.clone()),
                    INVALID_PARAMS_CODE,
                    MCP_ERROR_INVALID_REQUEST,
                    "invalid MCP scope kind",
                    json!({"error": error}),
                ));
            }
        };
        let scope_key = match scope_kind {
            McpScopeKind::Workspace => workspace_id.clone(),
            McpScopeKind::User => "default".to_owned(),
        };

        let lifecycle = self
            .mcp_service
            .installation_lifecycle_guard(scope_kind.as_str(), &scope_key, &name)
            .await;
        let row = match self
            .crud_store
            .find_mcp_server_installation(scope_kind.as_str(), scope_key.as_str(), name.as_str())
            .await
        {
            Ok(Some(row)) => row,
            Ok(None) => {
                return Err(mcp_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    MCP_ERROR_NOT_FOUND,
                    "MCP server installation was not found",
                    json!({
                        "scope_kind": params.scope_kind,
                        "scope_key": scope_key,
                        "name": name,
                    }),
                ));
            }
            Err(error) => {
                return Err(mcp_error(
                    Some(request_id.clone()),
                    INVALID_REQUEST_CODE,
                    MCP_ERROR_INTERNAL,
                    "failed to query MCP server installation",
                    json!({"error": format!("{error:#}")}),
                ));
            }
        };

        let secret_ref_ids = match parse_mcp_secret_ref_ids(row.secret_refs_json.as_str()) {
            Ok(ref_ids) => ref_ids,
            Err(error) => {
                return Err(mcp_error(
                    Some(request_id.clone()),
                    INVALID_REQUEST_CODE,
                    MCP_ERROR_INTERNAL,
                    "failed to decode MCP secret refs",
                    json!({"error": format!("{error:#}")}),
                ));
            }
        };

        let now = now_timestamp_secs();
        let server_id = row.id.clone().unwrap_or_default();
        let audit = McpAuditEventRecord {
            turn_id: None,
            server_installation_id: row.id.clone(),
            server_name: row.name.clone(),
            raw_tool_name: None,
            callable_name: None,
            catalog_version: None,
            action: McpChangedAction::Uninstall.as_str().to_owned(),
            decision: "allowed".to_owned(),
            reason_code: None,
            details_json: serde_json::to_string(&json!({
                "scope_kind": row.scope_kind,
                "scope_key": row.scope_key,
                "source_kind": row.source_kind,
                "transport_kind": row.transport_kind,
                "fingerprint": row.fingerprint,
            }))
            .unwrap_or_else(|_| "{}".to_owned()),
            created_at_unix: now,
        };

        if let Some(write) = native {
            if row.id.as_deref() != Some(write.child_id.as_str()) {
                return Err(mcp_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    MCP_ERROR_INVALID_REQUEST,
                    "plugin component identity changed",
                    json!({}),
                ));
            }
            // The parent remains closed and the native row retains the opaque
            // references until both real cleanup operations acknowledge success.
            self.mcp_service
                .oauth()
                .disconnect(&server_id)
                .await
                .map_err(|_| {
                    mcp_error(
                        Some(request_id.clone()),
                        INVALID_REQUEST_CODE,
                        MCP_ERROR_INTERNAL,
                        "MCP OAuth cleanup requires repair",
                        json!({}),
                    )
                })?;
            let cleanup = self
                .gateway_secrets
                .delete_mcp_secrets(secret_ref_ids.iter().map(String::as_str));
            if !cleanup.failed.is_empty() {
                return Err(mcp_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    MCP_ERROR_INTERNAL,
                    "MCP secret cleanup requires repair",
                    json!({}),
                ));
            }
        }
        if let Err(error) = self
            .crud_store
            .delete_mcp_server_installation_with_plugin_change(&row, &audit, native)
            .await
        {
            return Err(mcp_error(
                Some(request_id.clone()),
                INVALID_REQUEST_CODE,
                MCP_ERROR_INTERNAL,
                "failed to delete MCP server installation",
                json!({"error": format!("{error:#}")}),
            ));
        }

        if native.is_none() {
            if let Err(error) = self.mcp_service.oauth().disconnect(&server_id).await {
                warn!(reason=%error.message, "MCP OAuth cleanup deferred");
            }
            let cleanup = self
                .gateway_secrets
                .delete_mcp_secrets(secret_ref_ids.iter().map(String::as_str));
            warn_mcp_secret_delete_report("mcp_uninstall", &cleanup);
        }
        // Package-owned refs were deleted before unlink. Never delete them
        // after releasing the name: a new install may reuse deterministic refs.
        drop(lifecycle);
        let response_payload = McpUninstallResponse {
            removed: true,
            server_id,
            name: row.name.clone(),
            scope_kind: params.scope_kind,
            audit: McpLifecycleAuditSummary { events_written: 1 },
        };

        let changed = vec![McpChangedItem {
            name: row.name,
            source_kind: McpSourceKind::Config,
            action: McpChangedAction::Uninstall,
        }];

        Ok((response_payload, workspace_id, changed))
    }
}
