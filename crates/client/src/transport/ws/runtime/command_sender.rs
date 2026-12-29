use super::*;
use crate::composer::turn_prepare as client_composer_turn_prepare;
use crate::transport::ws::command_sender as client_ws_commands;
use crate::{
    artifacts::upload::ArtifactUploadTransport, platform::ClientFileSystem,
    skills::catalog::SkillSnapshotTransport,
};
use pioneer_protocol::{
    ThreadFilePatchHistoryPageParams, ThreadFilePatchHistoryPageResponse,
    ThreadPatchStepsPageParams, ThreadPatchStepsPageResponse, ThreadReadParams, ThreadReadResponse,
    TurnMessageDeleteParams, TurnMessageDeleteResponse, TurnMessageEditParams,
    TurnMessageEditResponse, TurnMessageRevisionsPageParams, TurnMessageRevisionsPageResponse,
    TurnPatchDiffGetParams, TurnPatchDiffGetResponse, TurnPatchRecordGetParams,
    TurnPatchRecordGetResponse, TurnPatchStepsPageParams, TurnPatchStepsPageResponse,
};

impl crate::rpc::JsonRpcRequestTransport for GatewayWsCommandSender {
    fn send_json_rpc_request(
        &self,
        request_id: String,
        payload: String,
        response_tx: crate::rpc::JsonRpcResponseSender,
    ) -> std::result::Result<(), String> {
        #[cfg(test)]
        if let Some(transport) = self.test_requests.lock().unwrap().clone() {
            return transport.send_json_rpc_request(request_id, payload, response_tx);
        }
        if is_domain_cancel(&payload) {
            let Some(receipt) = self.socket.lock().unwrap().clone() else {
                let message = "websocket Cancel socket unavailable";
                let _ = response_tx.send(Err(crate::rpc::JsonRpcResponseError::transport(message)));
                return Err(message.into());
            };
            if self.connection_generations.lock().unwrap().active != Some(receipt.scope.connection)
            {
                response_tx.cancel();
                return Err("websocket Cancel route retired".into());
            }
            return receipt.admit_cancel(request_id, payload, response_tx);
        }
        self.command_tx
            .send(GatewayWsCommand::Request {
                expected_connection: None,
                request_id,
                payload,
                response_tx,
            })
            .map_err(|_| crate::rpc::WEBSOCKET_WORKER_UNAVAILABLE_MESSAGE.to_owned())
    }
}

impl ArtifactUploadTransport for GatewayWsCommandSender {
    fn artifact_upload_start(
        &self,
        params: ArtifactUploadStartParams,
    ) -> Result<ArtifactUploadStartResponse> {
        GatewayWsCommandSender::artifact_upload_start(self, params)
    }

    fn send_artifact_upload_chunk(
        &self,
        workspace_id: String,
        upload_id: String,
        offset: u64,
        chunk: Vec<u8>,
    ) -> Result<ArtifactUploadChunkAckNotification> {
        GatewayWsCommandSender::send_artifact_upload_chunk(
            self,
            workspace_id,
            upload_id,
            offset,
            chunk,
        )
    }

    fn artifact_upload_finish(
        &self,
        params: ArtifactUploadFinishParams,
    ) -> Result<ArtifactUploadFinishResponse> {
        GatewayWsCommandSender::artifact_upload_finish(self, params)
    }

    fn artifact_upload_abort(
        &self,
        params: ArtifactUploadAbortParams,
    ) -> Result<ArtifactUploadAbortResponse> {
        GatewayWsCommandSender::artifact_upload_abort(self, params)
    }
}

impl client_composer_turn_prepare::ComposerTurnPrepareTransport for GatewayWsCommandSender {
    fn artifact_capabilities(
        &self,
        params: ArtifactCapabilitiesParams,
    ) -> Result<ArtifactCapabilitiesResponse> {
        GatewayWsCommandSender::artifact_capabilities(self, params)
    }
}

impl<T: crate::rpc::JsonRpcRequestTransport> SkillSnapshotTransport for T {
    fn skills_list(&self, params: SkillListParams) -> Result<SkillListResponse> {
        client_ws_commands::skills_list(self, params)
    }

    fn skills_health(&self, params: SkillsHealthParams) -> Result<SkillsHealthResponse> {
        client_ws_commands::skills_health(self, params)
    }
}

impl GatewayWsCommandSender {
    pub(crate) fn gateway_state_event_is_current(&self, event: &GatewayWsEvent) -> bool {
        let id = super::super::event_connection_id(event);
        self.connection_generations.lock().is_ok_and(|generations| {
            generations.active == Some(id) || generations.pending == Some(id)
        })
    }

    fn begin_connection_attempt(&self) -> Result<GatewayConnectionAttempt<'_>> {
        let id = self
            .next_connection_id
            .fetch_add(1, Ordering::Relaxed)
            .checked_add(1)
            .expect("Gateway connection generation exhausted");
        self.connection_generations
            .lock()
            .map_err(|_| anyhow!("Gateway connection owner poisoned"))?
            .pending = Some(id);
        Ok(GatewayConnectionAttempt { sender: self, id })
    }

    pub(crate) fn accepts_gateway_event(&self, event: &GatewayWsEvent) -> bool {
        let id = super::super::event_connection_id(event);
        self.connection_generations
            .lock()
            .is_ok_and(|mut generations| {
                if generations.active == Some(id) || generations.pending == Some(id) {
                    return true;
                }
                if generations.retiring == Some(id)
                    && matches!(event, GatewayWsEvent::Disconnected { .. })
                {
                    generations.retiring = None;
                    return true;
                }
                false
            })
    }

    pub fn connect_and_wait(&self, spec: GatewayWsConnectSpec) -> Result<u64> {
        let attempt = self.begin_connection_attempt()?;
        let connection_id = attempt.id;
        let session_access = http_access_from_spec(&spec, connection_id);

        let (result_tx, result_rx) = mpsc::channel();

        self.command_tx
            .send(GatewayWsCommand::Connect {
                connection_id,
                spec,
                initial_result_tx: Some(result_tx),
                retry_initial_failure: false,
            })
            .map_err(|_| anyhow!("websocket worker is not available"))?;

        let _wait = pioneer_observability::live::WaitGuard::new(
            pioneer_observability::live::WaitKind::Reply,
        );
        let result = result_rx
            .recv()
            .map_err(|_| anyhow!("websocket worker dropped initial connect result"))?;

        result.map_err(anyhow::Error::msg)?;
        attempt.complete(session_access)
    }

    pub fn connect_with_retry(&self, spec: GatewayWsConnectSpec) -> Result<u64> {
        let attempt = self.begin_connection_attempt()?;
        let connection_id = attempt.id;
        let session_access = http_access_from_spec(&spec, connection_id);

        self.command_tx
            .send(GatewayWsCommand::Connect {
                connection_id,
                spec,
                initial_result_tx: None,
                retry_initial_failure: true,
            })
            .map_err(|_| anyhow!("websocket worker is not available"))?;

        // The Desktop action gate additionally requires a Connected event, so
        // this snapshot cannot authorize HTTP while the retrying WS is merely
        // connecting. Publishing it here keeps the sender as the single owner
        // of the ephemeral credential without copying it into shell state.
        attempt.complete(session_access)
    }

    pub fn replace_access_and_wait(&self, spec: GatewayWsConnectSpec) -> Result<u64> {
        let attempt = self.begin_connection_attempt()?;
        let connection_id = attempt.id;
        let session_access = http_access_from_spec(&spec, connection_id);
        let (result_tx, result_rx) = mpsc::channel();
        self.command_tx
            .send(GatewayWsCommand::Replace {
                connection_id,
                spec,
                result_tx,
            })
            .map_err(|_| anyhow!("websocket worker is not available"))?;
        let _wait = pioneer_observability::live::WaitGuard::new(
            pioneer_observability::live::WaitKind::Reply,
        );
        result_rx
            .recv()
            .map_err(|_| anyhow!("websocket worker dropped access replacement result"))?
            .map_err(anyhow::Error::msg)?;
        attempt.complete(session_access)
    }

    /// Update only an acknowledged lease on the currently owned physical transport.
    pub(crate) fn renew_access_and_wait(
        &self,
        connection_id: u64,
        spec: GatewayWsConnectSpec,
        refresh_generation: u64,
    ) -> Result<u64> {
        let previous = self
            .current_gateway_http_access()
            .map_err(|_| anyhow!("connection renewal unavailable"))?;
        anyhow::ensure!(
            previous.generation == connection_id,
            "connection renewal retired"
        );
        let access = http_access_from_spec(&spec, connection_id);
        let deadline = std::time::Instant::now() + crate::rpc::RPC_REQUEST_TIMEOUT;
        let (response_tx, response_rx) = mpsc::channel();
        let response_tx = crate::rpc::JsonRpcResponseSender::new(response_tx, deadline);
        let _request_guard = response_tx.retire_on_drop();
        self.command_tx
            .send(GatewayWsCommand::RenewAccess {
                connection_id,
                spec,
                refresh_generation,
                deadline: deadline.into(),
                response_tx,
            })
            .map_err(|_| anyhow!("websocket worker is not available"))?;
        let _wait = pioneer_observability::live::WaitGuard::with_timeout(
            pioneer_observability::live::WaitKind::Reply,
            deadline.saturating_duration_since(std::time::Instant::now()),
        );
        response_rx
            .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
            .map_err(|_| anyhow!("connection renewal unavailable"))?
            .map_err(anyhow::Error::new)?;
        let generations = self
            .connection_generations
            .lock()
            .map_err(|_| anyhow!("Gateway connection owner poisoned"))?;
        anyhow::ensure!(
            generations.active == Some(connection_id) && generations.pending.is_none(),
            "connection renewal retired"
        );
        let mut current = self
            .session_access
            .lock()
            .map_err(|_| anyhow!("Gateway access owner poisoned"))?;
        anyhow::ensure!(
            current
                .as_ref()
                .is_some_and(|current| current.generation == connection_id
                    && current.access_token == previous.access_token),
            "connection renewal superseded"
        );
        *current = access;
        Ok(connection_id)
    }

    pub fn shutdown(&self) -> Result<()> {
        {
            // Cancel bypasses queued lifecycle commands. Fence the current
            // physical socket while route admission is locked; a socket published
            // after this gate cannot admit a Cancel under the retired route.
            let mut generations = self
                .connection_generations
                .lock()
                .map_err(|_| anyhow!("Gateway connection owner poisoned"))?;
            *generations = GatewayConnectionGenerations::default();
            if let Some(receipt) = self.socket.lock().unwrap().as_ref() {
                receipt.retire();
            }
        }
        #[cfg(test)]
        {
            let owner = self.test_cancels.lock().unwrap().take();
            drop(owner);
        }
        self.replace_http_session_access(None)?;
        self.command_tx
            .send(GatewayWsCommand::Shutdown)
            .map_err(|_| anyhow!("websocket worker is not available"))
    }

    pub fn disconnect(&self) -> Result<()> {
        {
            let mut generations = self
                .connection_generations
                .lock()
                .map_err(|_| anyhow!("Gateway connection owner poisoned"))?;
            generations.retiring = generations.active.take();
            generations.pending = None;
            if let Some(receipt) = self.socket.lock().unwrap().as_ref() {
                receipt.retire();
            }
        }
        #[cfg(test)]
        {
            let owner = self.test_cancels.lock().unwrap().take();
            drop(owner);
        }
        self.replace_http_session_access(None)?;
        self.command_tx
            .send(GatewayWsCommand::Disconnect)
            .map_err(|_| anyhow!("websocket worker is not available"))
    }

    /// Retire only the named connection, preserving a newer active or pending attempt.
    pub(crate) fn disconnect_connection(&self, connection_id: u64) -> Result<()> {
        #[cfg(test)]
        let mut test_owner = None;
        let mut generations = self
            .connection_generations
            .lock()
            .map_err(|_| anyhow!("Gateway connection owner poisoned"))?;
        if generations.active == Some(connection_id) {
            generations.retiring = generations.active.take();
        }
        if generations.pending == Some(connection_id) {
            generations.pending = None;
        }
        if let Some(receipt) = self
            .socket
            .lock()
            .unwrap()
            .as_ref()
            .filter(|receipt| receipt.scope.connection == connection_id)
        {
            receipt.retire();
            #[cfg(test)]
            {
                test_owner = self.test_cancels.lock().unwrap().take();
            }
        }
        {
            let mut access = self
                .session_access
                .lock()
                .map_err(|_| anyhow!("Gateway session access lock is poisoned"))?;
            if access
                .as_ref()
                .is_some_and(|access| access.generation == connection_id)
            {
                *access = None;
            }
        }
        let sent = self
            .command_tx
            .send(GatewayWsCommand::DisconnectConnection { connection_id })
            .map_err(|_| anyhow!("websocket worker is not available"));
        drop(generations);
        #[cfg(test)]
        drop(test_owner);
        sent
    }

    pub fn current_gateway_http_access(
        &self,
    ) -> std::result::Result<GatewayHttpAccess, GatewayHttpAuthorityError> {
        self.session_access
            .lock()
            .map_err(|_| GatewayHttpAuthorityError::TemporarilyUnavailable)?
            .clone()
            .ok_or(GatewayHttpAuthorityError::TemporarilyUnavailable)
    }

    #[cfg(test)]
    pub(crate) fn set_http_session_access_for_test(&self, access: Option<GatewayHttpAccess>) {
        self.replace_http_session_access(access).unwrap();
    }

    pub(super) fn replace_http_session_access(
        &self,
        access: Option<GatewayHttpAccess>,
    ) -> Result<()> {
        *self
            .session_access
            .lock()
            .map_err(|_| anyhow!("Gateway session access lock is poisoned"))? = access;
        Ok(())
    }

    pub fn auth_me(&self) -> Result<AuthMeResponse> {
        client_ws_commands::auth_me(self)
    }

    pub fn authorization_capabilities(
        &self,
        params: AuthorizationCapabilitiesParams,
    ) -> Result<AuthorizationCapabilitySnapshot> {
        client_ws_commands::authorization_capabilities(self, params)
    }

    pub fn auth_profile_update(
        &self,
        params: AuthProfileUpdateParams,
    ) -> Result<AuthProfileUpdateResponse> {
        client_ws_commands::auth_profile_update(self, params)
    }

    pub fn auth_session_list(&self) -> Result<AuthSessionListResponse> {
        client_ws_commands::auth_session_list(self)
    }

    pub fn auth_session_revoke(
        &self,
        params: AuthSessionRevokeParams,
    ) -> Result<AuthSessionRevokeResponse> {
        client_ws_commands::auth_session_revoke(self, params)
    }

    pub fn auth_logout(&self) -> Result<AuthLogoutResponse> {
        client_ws_commands::auth_logout(self)
    }

    pub fn auth_device_create(&self) -> Result<AuthDeviceCreateResponse> {
        client_ws_commands::auth_device_create(self)
    }

    pub fn invitation_create(
        &self,
        params: InvitationCreateParams,
    ) -> Result<InvitationCreateResponse> {
        client_ws_commands::invitation_create(self, params)
    }

    pub fn invitation_list(&self, params: InvitationListParams) -> Result<InvitationListResponse> {
        client_ws_commands::invitation_list(self, params)
    }

    pub fn invitation_revoke(
        &self,
        params: InvitationRevokeParams,
    ) -> Result<InvitationRevokeResponse> {
        client_ws_commands::invitation_revoke(self, params)
    }

    pub fn member_list(&self, params: MemberListParams) -> Result<MemberListResponse> {
        client_ws_commands::member_list(self, params)
    }

    pub fn member_suspend(&self, params: MemberSuspendParams) -> Result<MemberMutationResponse> {
        client_ws_commands::member_suspend(self, params)
    }

    pub fn member_restore(&self, params: MemberRestoreParams) -> Result<MemberMutationResponse> {
        client_ws_commands::member_restore(self, params)
    }

    pub fn member_remove(&self, params: MemberRemoveParams) -> Result<MemberMutationResponse> {
        client_ws_commands::member_remove(self, params)
    }

    pub fn member_device_create(
        &self,
        params: MemberDeviceCreateParams,
    ) -> Result<MemberDeviceCreateResponse> {
        client_ws_commands::member_device_create(self, params)
    }

    pub fn workspace_member_list(
        &self,
        params: WorkspaceMemberListParams,
    ) -> Result<WorkspaceMemberListResponse> {
        client_ws_commands::workspace_member_list(self, params)
    }

    pub fn workspace_member_add(
        &self,
        params: WorkspaceMemberAddParams,
    ) -> Result<WorkspaceMemberMutationResponse> {
        client_ws_commands::workspace_member_add(self, params)
    }

    pub fn workspace_member_remove(
        &self,
        params: WorkspaceMemberRemoveParams,
    ) -> Result<WorkspaceMemberMutationResponse> {
        client_ws_commands::workspace_member_remove(self, params)
    }

    pub fn thread_start(&self, params: ThreadStartParams) -> Result<ThreadStartResponse> {
        client_ws_commands::thread_start(self, params)
    }

    pub fn thread_tree(&self, params: ThreadTreeParams) -> Result<ThreadTreeResponse> {
        client_ws_commands::thread_tree(self, params)
    }
    pub fn thread_get(&self, params: ThreadGetParams) -> Result<ThreadGetResponse> {
        client_ws_commands::thread_get(self, params)
    }

    pub fn thread_update(&self, params: ThreadUpdateParams) -> Result<ThreadUpdateResponse> {
        client_ws_commands::thread_update(self, params)
    }

    pub fn thread_participants_list(
        &self,
        params: ThreadParticipantsListParams,
    ) -> Result<ThreadParticipantsResponse> {
        client_ws_commands::thread_participants_list(self, params)
    }

    pub fn thread_participant_add(
        &self,
        params: ThreadParticipantMutationParams,
    ) -> Result<ThreadParticipantsResponse> {
        client_ws_commands::thread_participant_add(self, params)
    }

    pub fn thread_participant_remove(
        &self,
        params: ThreadParticipantMutationParams,
    ) -> Result<ThreadParticipantsResponse> {
        client_ws_commands::thread_participant_remove(self, params)
    }

    pub fn thread_move(&self, params: ThreadMoveParams) -> Result<ThreadMoveResponse> {
        client_ws_commands::thread_move(self, params)
    }

    pub fn thread_folder_create(
        &self,
        params: ThreadFolderCreateParams,
    ) -> Result<ThreadFolderCreateResponse> {
        client_ws_commands::thread_folder_create(self, params)
    }

    pub fn thread_folder_move(
        &self,
        params: ThreadFolderMoveParams,
    ) -> Result<ThreadFolderMoveResponse> {
        client_ws_commands::thread_folder_move(self, params)
    }

    pub fn thread_folder_delete(
        &self,
        params: ThreadFolderDeleteParams,
    ) -> Result<ThreadFolderDeleteResponse> {
        client_ws_commands::thread_folder_delete(self, params)
    }

    pub fn thread_agents_doc_get(
        &self,
        params: ThreadAgentsDocGetParams,
    ) -> Result<ThreadAgentsDocGetResponse> {
        client_ws_commands::thread_agents_doc_get(self, params)
    }

    pub fn thread_agents_doc_save(
        &self,
        params: ThreadAgentsDocSaveParams,
    ) -> Result<ThreadAgentsDocSaveResponse> {
        client_ws_commands::thread_agents_doc_save(self, params)
    }

    pub fn thread_agents_doc_archive(
        &self,
        params: ThreadAgentsDocArchiveParams,
    ) -> Result<ThreadAgentsDocArchiveResponse> {
        client_ws_commands::thread_agents_doc_archive(self, params)
    }
    pub fn thread_agents_doc_resolve_for_thread(
        &self,
        params: ThreadAgentsDocResolveForThreadParams,
    ) -> Result<ThreadAgentsDocResolveForThreadResponse> {
        client_ws_commands::thread_agents_doc_resolve_for_thread(self, params)
    }

    pub fn thread_timeline_page(
        &self,
        params: ThreadTimelinePageParams,
    ) -> Result<ThreadTimelinePageResponse> {
        client_ws_commands::thread_timeline_page(self, params)
    }

    pub fn thread_patch_steps_page(
        &self,
        params: ThreadPatchStepsPageParams,
    ) -> Result<ThreadPatchStepsPageResponse> {
        client_ws_commands::thread_patch_steps_page(self, params)
    }

    pub fn thread_file_patch_history_page(
        &self,
        params: ThreadFilePatchHistoryPageParams,
    ) -> Result<ThreadFilePatchHistoryPageResponse> {
        client_ws_commands::thread_file_patch_history_page(self, params)
    }

    pub fn workspace_default(&self) -> Result<WorkspaceDefaultResponse> {
        client_ws_commands::workspace_default(self)
    }

    pub fn workspace_list(&self) -> Result<WorkspaceListResponse> {
        client_ws_commands::workspace_list(self)
    }

    pub fn workspace_create(
        &self,
        params: WorkspaceCreateParams,
    ) -> Result<WorkspaceCreateResponse> {
        client_ws_commands::workspace_create(self, params)
    }

    pub fn workspace_select(
        &self,
        params: WorkspaceSelectParams,
    ) -> Result<WorkspaceSelectResponse> {
        client_ws_commands::workspace_select(self, params)
    }

    pub fn workspace_update(
        &self,
        params: WorkspaceUpdateParams,
    ) -> Result<WorkspaceUpdateResponse> {
        client_ws_commands::workspace_update(self, params)
    }

    pub fn thread_unsubscribe(&self, thread_id: String) -> Result<ThreadUnsubscribeResponse> {
        client_ws_commands::thread_unsubscribe(self, thread_id)
    }

    pub fn turn_start(&self, params: TurnStartParams) -> Result<TurnStartResponse> {
        client_ws_commands::turn_start(self, params)
    }

    pub fn turn_message_edit(
        &self,
        params: TurnMessageEditParams,
    ) -> Result<TurnMessageEditResponse> {
        client_ws_commands::turn_message_edit(self, params)
    }

    pub fn turn_message_delete(
        &self,
        params: TurnMessageDeleteParams,
    ) -> Result<TurnMessageDeleteResponse> {
        client_ws_commands::turn_message_delete(self, params)
    }

    pub fn turn_message_revisions_page(
        &self,
        params: TurnMessageRevisionsPageParams,
    ) -> Result<TurnMessageRevisionsPageResponse> {
        client_ws_commands::turn_message_revisions_page(self, params)
    }

    pub fn thread_read(&self, params: ThreadReadParams) -> Result<ThreadReadResponse> {
        client_ws_commands::thread_read(self, params)
    }

    pub fn turn_cancel(&self, params: TurnCancelParams) -> Result<TurnCancelResponse> {
        client_ws_commands::turn_cancel(self, params)
    }

    pub fn voice_status(&self, params: VoiceStatusParams) -> Result<VoiceStatusResponse> {
        client_ws_commands::voice_status(self, params)
    }

    pub fn voice_session_start(
        &self,
        params: VoiceSessionStartParams,
    ) -> Result<VoiceSessionStartResponse> {
        client_ws_commands::voice_session_start(self, params)
    }

    pub fn voice_session_finalize(
        &self,
        params: VoiceSessionFinalizeParams,
    ) -> Result<VoiceSessionFinalizeResponse> {
        client_ws_commands::voice_session_finalize(self, params)
    }

    pub fn voice_session_cancel(
        &self,
        params: VoiceSessionCancelParams,
    ) -> Result<VoiceSessionCancelResponse> {
        client_ws_commands::voice_session_cancel(self, params)
    }

    pub fn provider_list(&self, params: ProviderListParams) -> Result<ProviderListResponse> {
        client_ws_commands::provider_list(self, params)
    }

    pub fn cli_runtime_list(&self, params: CLIRuntimeListParams) -> Result<CLIRuntimeListResponse> {
        client_ws_commands::cli_runtime_list(self, params)
    }

    pub fn cli_runtime_list_models(
        &self,
        params: CLIRuntimeListModelsParams,
    ) -> Result<CLIRuntimeListModelsResponse> {
        client_ws_commands::cli_runtime_list_models(self, params)
    }

    pub fn cli_runtime_status(
        &self,
        params: CLIRuntimeStatusParams,
    ) -> Result<CLIRuntimeStatusResponse> {
        client_ws_commands::cli_runtime_status(self, params)
    }

    pub fn cli_runtime_thread_binding_get(
        &self,
        params: CLIRuntimeThreadBindingGetParams,
    ) -> Result<CLIRuntimeThreadBindingGetResponse> {
        client_ws_commands::cli_runtime_thread_binding_get(self, params)
    }

    pub fn cli_runtime_thread_compact(
        &self,
        params: CLIRuntimeThreadCompactParams,
    ) -> Result<CLIRuntimeThreadCompactResponse> {
        client_ws_commands::cli_runtime_thread_compact(self, params)
    }

    pub fn cli_runtime_thread_fork(
        &self,
        params: CLIRuntimeThreadForkParams,
    ) -> Result<CLIRuntimeThreadForkResponse> {
        client_ws_commands::cli_runtime_thread_fork(self, params)
    }

    pub fn turn_steer(&self, params: pioneer_protocol::TurnSteerParams) -> Result<bool> {
        client_ws_commands::turn_steer(self, params)
    }

    pub fn cli_runtime_turn_steer(
        &self,
        params: CLIRuntimeTurnSteerParams,
    ) -> Result<CLIRuntimeTurnSteerResponse> {
        client_ws_commands::cli_runtime_turn_steer(self, params)
    }

    pub fn cli_runtime_review_start(
        &self,
        params: CLIRuntimeReviewStartParams,
    ) -> Result<CLIRuntimeReviewStartResponse> {
        client_ws_commands::cli_runtime_review_start(self, params)
    }

    pub fn cli_runtime_refresh(
        &self,
        params: CLIRuntimeRefreshParams,
    ) -> Result<CLIRuntimeRefreshResponse> {
        client_ws_commands::cli_runtime_refresh(self, params)
    }

    pub fn cli_runtime_login_start(
        &self,
        params: CLIRuntimeLoginStartParams,
    ) -> Result<CLIRuntimeLoginStartResponse> {
        client_ws_commands::cli_runtime_login_start(self, params)
    }

    pub fn cli_runtime_login_cancel(
        &self,
        params: CLIRuntimeLoginCancelParams,
    ) -> Result<CLIRuntimeLoginCancelResponse> {
        client_ws_commands::cli_runtime_login_cancel(self, params)
    }

    pub fn cli_runtime_request_respond(
        &self,
        params: CLIRuntimeRequestRespondParams,
    ) -> Result<CLIRuntimeRequestRespondResponse> {
        client_ws_commands::cli_runtime_request_respond(self, params)
    }

    pub fn turn_permission_request_respond(
        &self,
        params: TurnPermissionRequestRespondParams,
    ) -> Result<TurnPermissionRequestRespondResponse> {
        client_ws_commands::turn_permission_request_respond(self, params)
    }

    pub fn gateway_settings_get(&self) -> Result<GatewaySettingsGetResponse> {
        client_ws_commands::gateway_settings_get(self)
    }

    pub fn gateway_settings_update(
        &self,
        update: GatewaySettingsUpdate,
    ) -> Result<GatewaySettingsUpdateResponse> {
        client_ws_commands::gateway_settings_update(self, update)
    }

    pub fn provider_list_models(
        &self,
        params: ProviderListModelsParams,
    ) -> Result<ProviderListModelsResponse> {
        client_ws_commands::provider_list_models(self, params)
    }

    pub fn provider_list_embedding_models(
        &self,
        params: ProviderListModelsParams,
    ) -> Result<ProviderListModelsResponse> {
        client_ws_commands::provider_list_embedding_models(self, params)
    }

    pub fn provider_list_decision_models(
        &self,
        params: ProviderListModelsParams,
    ) -> Result<ProviderListModelsResponse> {
        client_ws_commands::provider_list_decision_models(self, params)
    }

    pub fn provider_list_transcription_models(
        &self,
        params: ProviderListModelsParams,
    ) -> Result<ProviderListModelsResponse> {
        client_ws_commands::provider_list_transcription_models(self, params)
    }

    pub fn provider_set_api_key(
        &self,
        params: ProviderSetApiKeyParams,
    ) -> Result<ProviderSetApiKeyResponse> {
        client_ws_commands::provider_set_api_key(self, params)
    }

    pub fn provider_configure(
        &self,
        params: ProviderConfigureParams,
    ) -> Result<ProviderConfigureResponse> {
        client_ws_commands::provider_configure(self, params)
    }

    pub fn provider_delete_api_key(
        &self,
        params: ProviderDeleteApiKeyParams,
    ) -> Result<ProviderDeleteApiKeyResponse> {
        client_ws_commands::provider_delete_api_key(self, params)
    }

    pub fn cli_runtime_proxy_set(
        &self,
        params: CLIRuntimeProxySetParams,
    ) -> Result<CLIRuntimeProxySetResponse> {
        client_ws_commands::cli_runtime_proxy_set(self, params)
    }

    pub fn cli_runtime_proxy_delete(
        &self,
        params: CLIRuntimeProxyDeleteParams,
    ) -> Result<CLIRuntimeProxyDeleteResponse> {
        client_ws_commands::cli_runtime_proxy_delete(self, params)
    }

    pub fn turn_get(&self, params: TurnGetParams) -> Result<TurnGetResponse> {
        client_ws_commands::turn_get(self, params)
    }

    pub fn turn_items_page(&self, params: TurnItemsParams) -> Result<TurnItemsResponse> {
        client_ws_commands::turn_items_page(self, params)
    }

    pub fn turn_patch_steps_page(
        &self,
        params: TurnPatchStepsPageParams,
    ) -> Result<TurnPatchStepsPageResponse> {
        client_ws_commands::turn_patch_steps_page(self, params)
    }

    pub fn turn_patch_record_get(
        &self,
        params: TurnPatchRecordGetParams,
    ) -> Result<TurnPatchRecordGetResponse> {
        client_ws_commands::turn_patch_record_get(self, params)
    }

    pub fn turn_patch_diff_get(
        &self,
        params: TurnPatchDiffGetParams,
    ) -> Result<TurnPatchDiffGetResponse> {
        client_ws_commands::turn_patch_diff_get(self, params)
    }

    pub fn task_user_notification_list(
        &self,
        params: TaskUserNotificationListParams,
    ) -> Result<TaskUserNotificationListResponse> {
        client_ws_commands::task_user_notification_list(self, params)
    }

    pub fn task_user_notification_acknowledge(
        &self,
        params: TaskUserNotificationAcknowledgeParams,
    ) -> Result<TaskUserNotificationAcknowledgeResponse> {
        client_ws_commands::task_user_notification_acknowledge(self, params)
    }

    pub fn turn_work_page(&self, params: TurnWorkPageParams) -> Result<TurnWorkPageResponse> {
        client_ws_commands::turn_work_page(self, params)
    }

    pub fn turn_work_items_get(
        &self,
        params: TurnWorkItemsGetParams,
    ) -> Result<TurnWorkItemsGetResponse> {
        client_ws_commands::turn_work_items_get(self, params)
    }

    pub fn task_accept(&self, params: TaskAcceptParams) -> Result<TaskAcceptResponse> {
        client_ws_commands::task_accept(self, params)
    }

    pub fn task_revise(&self, params: TaskReviseParams) -> Result<TaskReviseResponse> {
        client_ws_commands::task_revise(self, params)
    }

    pub fn task_cancel(&self, params: TaskCancelParams) -> Result<TaskCancelResponse> {
        client_ws_commands::task_cancel(self, params)
    }

    pub fn plugins_list(
        &self,
        params: pioneer_protocol::PluginsListParams,
    ) -> Result<pioneer_protocol::PluginsListResponse> {
        client_ws_commands::plugins_list(self, params)
    }
    pub fn plugins_details(
        &self,
        params: pioneer_protocol::PluginsDetailsParams,
    ) -> Result<pioneer_protocol::PluginItem> {
        client_ws_commands::plugins_details(self, params)
    }
    pub fn plugins_preview(
        &self,
        params: pioneer_protocol::PluginsSourceParams,
    ) -> Result<pioneer_protocol::PluginsPreviewResponse> {
        client_ws_commands::plugins_preview(self, params)
    }
    pub fn plugins_install(
        &self,
        params: pioneer_protocol::PluginsInstallParams,
    ) -> Result<pioneer_protocol::PluginItem> {
        client_ws_commands::plugins_install(self, params)
    }
    pub fn task_finish(&self, params: TaskFinishParams) -> Result<TaskFinishResponse> {
        client_ws_commands::task_finish(self, params)
    }

    pub fn skills_list(&self, params: SkillListParams) -> Result<SkillListResponse> {
        client_ws_commands::skills_list(self, params)
    }

    pub fn mcp_list(&self, params: McpListParams) -> Result<McpListResponse> {
        client_ws_commands::mcp_list(self, params)
    }

    pub fn mcp_install(&self, params: McpInstallParams) -> Result<McpInstallResponse> {
        client_ws_commands::mcp_install(self, params)
    }

    pub fn mcp_policy_set(&self, params: McpPolicySetParams) -> Result<McpPolicySetResponse> {
        client_ws_commands::mcp_policy_set(self, params)
    }

    pub fn mcp_server_restart(
        &self,
        params: McpServerRestartParams,
    ) -> Result<McpServerRestartResponse> {
        client_ws_commands::mcp_server_restart(self, params)
    }

    pub fn mcp_uninstall(&self, params: McpUninstallParams) -> Result<McpUninstallResponse> {
        client_ws_commands::mcp_uninstall(self, params)
    }

    pub fn mcp_server_details(
        &self,
        params: McpServerDetailsParams,
    ) -> Result<McpServerDetailsResponse> {
        client_ws_commands::mcp_server_details(self, params)
    }

    pub fn skills_install(&self, params: SkillsInstallParams) -> Result<SkillsInstallResponse> {
        client_ws_commands::skills_install(self, params)
    }

    pub fn skills_pack_install(
        &self,
        params: SkillsPackInstallParams,
    ) -> Result<SkillsPackInstallResponse> {
        client_ws_commands::skills_pack_install(self, params)
    }

    pub fn skills_pack_update(
        &self,
        params: SkillsPackUpdateParams,
    ) -> Result<SkillsPackUpdateResponse> {
        client_ws_commands::skills_pack_update(self, params)
    }

    pub fn skills_pack_uninstall(
        &self,
        params: SkillsPackUninstallParams,
    ) -> Result<SkillsPackUninstallResponse> {
        client_ws_commands::skills_pack_uninstall(self, params)
    }

    pub fn skills_upload_start(
        &self,
        params: SkillsUploadStartParams,
    ) -> Result<SkillsUploadStartResponse> {
        client_ws_commands::skills_upload_start(self, params)
    }

    pub fn skills_upload_finish(
        &self,
        params: SkillsUploadFinishParams,
    ) -> Result<SkillsUploadFinishResponse> {
        client_ws_commands::skills_upload_finish(self, params)
    }

    pub fn skills_upload_abort(
        &self,
        params: SkillsUploadAbortParams,
    ) -> Result<SkillsUploadAbortResponse> {
        client_ws_commands::skills_upload_abort(self, params)
    }

    pub fn artifact_capabilities(
        &self,
        params: ArtifactCapabilitiesParams,
    ) -> Result<ArtifactCapabilitiesResponse> {
        client_ws_commands::artifact_capabilities(self, params)
    }
    pub fn artifact_list(&self, params: ArtifactListParams) -> Result<ArtifactListResponse> {
        client_ws_commands::artifact_list(self, params)
    }

    pub fn artifact_list_for_thread(
        &self,
        params: ArtifactListForThreadParams,
    ) -> Result<ArtifactListResponse> {
        client_ws_commands::artifact_list_for_thread(self, params)
    }
    pub fn artifact_list_for_turn(
        &self,
        params: ArtifactListForTurnParams,
    ) -> Result<ArtifactListResponse> {
        client_ws_commands::artifact_list_for_turn(self, params)
    }
    pub fn artifact_list_for_message(
        &self,
        params: ArtifactListForMessageParams,
    ) -> Result<ArtifactListResponse> {
        client_ws_commands::artifact_list_for_message(self, params)
    }
    pub fn artifact_get(&self, params: ArtifactGetParams) -> Result<ArtifactGetResponse> {
        client_ws_commands::artifact_get(self, params)
    }

    pub fn artifact_view_grant_create(
        &self,
        params: ArtifactViewGrantCreateParams,
    ) -> Result<ArtifactViewGrantCreateResponse> {
        client_ws_commands::artifact_view_grant_create(self, params)
    }

    pub fn thread_file_view_grant_create(
        &self,
        params: ThreadFileViewGrantCreateParams,
    ) -> Result<ThreadFileViewGrantCreateResponse> {
        client_ws_commands::thread_file_view_grant_create(self, params)
    }

    pub fn artifact_delete(&self, params: ArtifactDeleteParams) -> Result<ArtifactDeleteResponse> {
        client_ws_commands::artifact_delete(self, params)
    }
    pub fn artifact_restore(
        &self,
        params: ArtifactRestoreParams,
    ) -> Result<ArtifactRestoreResponse> {
        client_ws_commands::artifact_restore(self, params)
    }
    pub fn artifact_bind(&self, params: ArtifactBindParams) -> Result<ArtifactBindResponse> {
        client_ws_commands::artifact_bind(self, params)
    }

    pub fn artifact_upload_start(
        &self,
        params: ArtifactUploadStartParams,
    ) -> Result<ArtifactUploadStartResponse> {
        client_ws_commands::artifact_upload_start(self, params)
    }

    pub fn artifact_upload_finish(
        &self,
        params: ArtifactUploadFinishParams,
    ) -> Result<ArtifactUploadFinishResponse> {
        client_ws_commands::artifact_upload_finish(self, params)
    }

    pub fn artifact_upload_abort(
        &self,
        params: ArtifactUploadAbortParams,
    ) -> Result<ArtifactUploadAbortResponse> {
        client_ws_commands::artifact_upload_abort(self, params)
    }

    pub fn send_artifact_upload_chunk(
        &self,
        workspace_id: String,
        upload_id: String,
        offset: u64,
        chunk: Vec<u8>,
    ) -> Result<ArtifactUploadChunkAckNotification> {
        self.artifact_chunk(None, None, None, workspace_id, upload_id, offset, chunk)
    }

    fn artifact_chunk(
        &self,
        receipt: Option<&SocketReceipt>,
        subscription: Option<&Arc<Mutex<bool>>>,
        budget: Option<&crate::rpc::RequestBudget>,
        workspace_id: String,
        upload_id: String,
        offset: u64,
        chunk: Vec<u8>,
    ) -> Result<ArtifactUploadChunkAckNotification> {
        let deadline = std::time::Instant::now() + UPLOAD_CHUNK_ACK_TIMEOUT;
        let payload = crate::transport::ws::frames::encode_artifact_upload_chunk_frame(
            workspace_id,
            upload_id.clone(),
            offset,
            &chunk,
        )?;
        let (response_tx, response_rx) = mpsc::channel();
        let response = crate::rpc::JsonRpcResponseSender::new(response_tx, deadline);
        let _guard = response.retire_on_drop();
        if let Some(budget) = budget {
            budget.register(&response)?;
        }
        if let Some(receipt) = receipt {
            anyhow::ensure!(receipt.is_current(), "artifact upload socket retired");
            receipt.bind_request(&response);
        }
        if let Some(subscription) = subscription {
            response.bind_subscription(subscription.clone());
        }
        anyhow::ensure!(response.is_active(), "artifact upload request retired");
        self.command_tx
            .send(GatewayWsCommand::ArtifactBinaryUploadChunk {
                expected_connection: receipt.map(|receipt| receipt.scope.connection),
                upload_id,
                offset,
                payload,
                response_tx: response.clone(),
            })
            .map_err(|_| anyhow!("websocket worker is not available"))?;
        let remaining = response
            .deadline()
            .saturating_duration_since(std::time::Instant::now());
        drop(response);
        let _wait = pioneer_observability::live::WaitGuard::with_timeout(
            pioneer_observability::live::WaitKind::Reply,
            remaining,
        );
        let response = response_rx
            .recv_timeout(remaining)
            .map_err(|_| anyhow!("timed out waiting for artifact upload chunk ack"))??;
        crate::rpc::deserialize_json_rpc_result("artifact upload chunk ack", response)
    }

    pub(crate) fn send_voice_audio_chunk_for_connection(
        &self,
        connection: u64,
        session_id: String,
        sequence: u64,
        audio_format: VoiceAudioFormat,
        captured_at_unix_ms: Option<u64>,
        duration_ms: Option<u32>,
        pcm_chunk: Vec<u8>,
    ) -> Result<()> {
        let payload = crate::transport::ws::frames::encode_voice_audio_chunk_frame(
            session_id,
            sequence,
            audio_format,
            captured_at_unix_ms,
            duration_ms,
            &pcm_chunk,
        )?;
        let payload = self.voice_budget.admit(payload)?;
        let receipt = self
            .socket
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| anyhow!("voice socket unavailable"))?;
        anyhow::ensure!(
            receipt.scope.connection == connection,
            "voice socket replaced"
        );
        receipt.admit_voice(payload)
    }

    pub fn send_voice_audio_chunk(
        &self,
        session_id: String,
        sequence: u64,
        audio_format: VoiceAudioFormat,
        captured_at_unix_ms: Option<u64>,
        duration_ms: Option<u32>,
        pcm_chunk: Vec<u8>,
    ) -> Result<()> {
        let payload = crate::transport::ws::frames::encode_voice_audio_chunk_frame(
            session_id,
            sequence,
            audio_format,
            captured_at_unix_ms,
            duration_ms,
            pcm_chunk.as_slice(),
        )?;
        let payload = self.voice_budget.admit(payload)?;
        let receipt = self
            .socket
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| anyhow!("voice socket unavailable"))?;
        receipt.admit_voice(payload)
    }

    pub fn prepare_composer_turn_with_file_system(
        &self,
        file_system: &impl ClientFileSystem,
        request: client_composer_turn_prepare::PrepareComposerTurnRequest,
    ) -> Result<client_composer_turn_prepare::PreparedComposerTurn> {
        client_composer_turn_prepare::prepare_composer_turn(self, file_system, request)
    }

    pub fn send_skill_upload_chunk(
        &self,
        workspace_id: String,
        upload_id: String,
        offset: u64,
        chunk: Vec<u8>,
    ) -> Result<SkillsUploadChunkAckNotification> {
        self.send_skill_upload_chunk_bound(None, workspace_id, upload_id, offset, chunk)
    }
    /// Fence binary delivery just like RPC delivery; None preserves legacy callers.
    pub fn send_skill_upload_chunk_bound(
        &self,
        expected_connection: Option<u64>,
        workspace_id: String,
        upload_id: String,
        offset: u64,
        chunk: Vec<u8>,
    ) -> Result<SkillsUploadChunkAckNotification> {
        let payload = crate::transport::ws::frames::encode_skill_upload_chunk_frame(
            workspace_id,
            upload_id.clone(),
            offset,
            chunk.as_slice(),
        )?;

        let (response_tx, response_rx) = mpsc::channel();
        self.command_tx
            .send(GatewayWsCommand::BinaryUploadChunk {
                expected_connection,
                upload_id,
                offset,
                payload,
                response_tx,
            })
            .map_err(|_| anyhow!("websocket worker is not available"))?;

        let _wait = pioneer_observability::live::WaitGuard::with_timeout(
            pioneer_observability::live::WaitKind::Reply,
            UPLOAD_CHUNK_ACK_TIMEOUT,
        );
        let response = response_rx
            .recv_timeout(UPLOAD_CHUNK_ACK_TIMEOUT)
            .map_err(|_| anyhow!("timed out waiting for skill upload chunk ack"))?;

        response.map_err(anyhow::Error::msg)
    }

    pub fn skills_update(&self, params: SkillsUpdateParams) -> Result<SkillsUpdateResponse> {
        client_ws_commands::skills_update(self, params)
    }

    pub fn skills_uninstall(
        &self,
        params: SkillsUninstallParams,
    ) -> Result<SkillsUninstallResponse> {
        client_ws_commands::skills_uninstall(self, params)
    }

    pub fn skills_health(&self, params: SkillsHealthParams) -> Result<SkillsHealthResponse> {
        client_ws_commands::skills_health(self, params)
    }
    pub fn skills_policy_list(
        &self,
        params: SkillsPolicyListParams,
    ) -> Result<SkillsPolicyListResponse> {
        client_ws_commands::skills_policy_list(self, params)
    }

    pub fn skills_policy_set(
        &self,
        params: SkillsPolicySetParams,
    ) -> Result<SkillsPolicySetResponse> {
        client_ws_commands::skills_policy_set(self, params)
    }
    pub fn request_typed<T, P>(&self, method: &str, params: &P, timeout: Duration) -> Result<T>
    where
        T: DeserializeOwned,
        P: serde::Serialize,
    {
        let params_value =
            serde_json::to_value(params).context("failed to encode JSON-RPC params")?;
        let result = self.request_value(method, params_value, timeout)?;

        crate::rpc::deserialize_json_rpc_result(method, result)
    }
    pub fn request_value(
        &self,
        method: &str,
        params: JsonValue,
        timeout: Duration,
    ) -> Result<JsonValue> {
        crate::rpc::send_json_rpc_request_value(self, method, params, timeout)
    }
}

fn http_access_from_spec(
    spec: &GatewayWsConnectSpec,
    generation: u64,
) -> Option<GatewayHttpAccess> {
    let session = spec.session.as_ref()?;
    let access_token = spec.auth_token.clone()?;
    Some(GatewayHttpAccess {
        gateway_base_url: spec.gateway_base_url.clone(),
        gateway_id: session.server_gateway_id.clone(),
        session_id: session.session_id.clone(),
        generation,
        access_expires_at_unix: session.access_expires_at_unix,
        access_token,
    })
}

#[cfg(test)]
mod connection_generation_tests {
    use super::*;
    #[tokio::test]
    async fn cancel_classes_retain_independent_response_lifetimes_bound_and_unbound() {
        use crate::rpc::JsonRpcRequestTransport;
        use pioneer_protocol::constants::methods;
        for bound in [false, true] {
            for voice_first in [false, true] {
                let client = GatewayWsClient::new();
                let sender = client.command_sender();
                let (receipt, mut owner) = SocketReceipt::new(7);
                *sender.socket.lock().unwrap() = Some(receipt.clone());
                sender.connection_generations.lock().unwrap().active = Some(7);
                let transport: Box<dyn JsonRpcRequestTransport> = if bound {
                    Box::new(sender.requests_for_connection(7))
                } else {
                    Box::new(sender)
                };
                let methods = if voice_first {
                    [methods::VOICE_SESSION_CANCEL, methods::TURN_CANCEL]
                } else {
                    [methods::TURN_CANCEL, methods::VOICE_SESSION_CANCEL]
                };
                let mut requests = Vec::new();
                let mut responses = Vec::new();
                for (index, method) in methods.iter().enumerate() {
                    let id = format!("cancel-class-{index}");
                    let payload =
                        serde_json::json!({"jsonrpc":"2.0","id":id,"method":method,"params":{}})
                            .to_string();
                    let (tx, rx) = std::sync::mpsc::channel();
                    transport
                        .send_json_rpc_request(
                            id,
                            payload,
                            crate::rpc::JsonRpcResponseSender::new(
                                tx,
                                std::time::Instant::now() + Duration::from_secs(30),
                            ),
                        )
                        .unwrap();
                    requests.push(owner.recv().await.unwrap());
                    responses.push(rx);
                }
                assert!(requests[0].response.is_active());
                requests[1]
                    .response
                    .send(Ok(serde_json::json!({"cancelled":true})))
                    .unwrap();
                assert_eq!(responses[1].try_recv().unwrap().unwrap()["cancelled"], true);
                assert!(requests[0].response.is_active());
                requests[0].response.cancel();
                assert!(!requests[0].response.is_active());
                assert!(receipt.cancel_slots.available_permits() == 1);
                assert!(receipt.voice_cancel_slots.available_permits() == 1);
                for method in methods {
                    let (tx, rx) = std::sync::mpsc::channel();
                    let expired =
                        crate::rpc::JsonRpcResponseSender::new(tx, std::time::Instant::now());
                    assert!(transport.send_json_rpc_request("expired-control".into(),
                        serde_json::json!({"jsonrpc":"2.0","id":"expired-control","method":method,"params":{}}).to_string(), expired).is_err());
                    assert!(rx.try_recv().unwrap().is_err());
                }
                // A retired item may still occupy its own mailbox, but cannot
                // consume the other class's guaranteed mailbox or writer claim.
                let (tx, _rx) = std::sync::mpsc::channel();
                let stale = crate::rpc::JsonRpcResponseSender::new(
                    tx,
                    std::time::Instant::now() + Duration::from_secs(30),
                );
                transport.send_json_rpc_request("stale-control".into(),
                    serde_json::json!({"jsonrpc":"2.0","id":"stale-control","method":methods[0],"params":{}}).to_string(), stale.clone()).unwrap();
                stale.cancel();
                let (tx, rx) = std::sync::mpsc::channel();
                transport.send_json_rpc_request("other-control".into(),
                    serde_json::json!({"jsonrpc":"2.0","id":"other-control","method":methods[1],"params":{}}).to_string(),
                    crate::rpc::JsonRpcResponseSender::new(tx,std::time::Instant::now()+Duration::from_secs(30))).unwrap();
                for _ in 0..2 {
                    let request = owner.recv().await.unwrap();
                    if request.request_id == "stale-control" {
                        assert!(!request.response.try_start_write());
                    } else {
                        request
                            .response
                            .send(Ok(serde_json::json!({"cancelled":true})))
                            .unwrap();
                    }
                }
                assert_eq!(rx.try_recv().unwrap().unwrap()["cancelled"], true);
                assert_eq!(receipt.cancel_slots.available_permits(), 1);
                assert_eq!(receipt.voice_cancel_slots.available_permits(), 1);
                drop(owner);
                assert!(!receipt.is_current());
            }
        }
    }

    #[tokio::test]
    async fn typed_turn_cancel_uses_exact_socket_admission_for_bound_and_unbound_callers() {
        for bound in [false, true] {
            let client = GatewayWsClient::new();
            let sender = client.command_sender();
            let (receipt, mut owner) = SocketReceipt::new(7);
            *sender.socket.lock().unwrap() = Some(receipt.clone());
            sender.connection_generations.lock().unwrap().active = Some(7);
            let transport: Box<dyn crate::rpc::JsonRpcRequestTransport + Send + Sync> = if bound {
                Box::new(sender.requests_for_connection(7))
            } else {
                Box::new(sender)
            };
            let typed = pioneer_observability::work::spawn_blocking(move || {
                client_ws_commands::turn_cancel(
                    transport.as_ref(),
                    TurnCancelParams {
                        thread_id: "exact-thread".into(),
                        turn_id: "exact-turn".into(),
                        reason: Some("stop".into()),
                    },
                )
            });
            let request = tokio::time::timeout(Duration::from_secs(3), owner.recv())
                .await
                .unwrap()
                .unwrap();
            let value: pioneer_protocol::JsonRpcRequest =
                serde_json::from_str(&request.payload).unwrap();
            assert_eq!(
                value.method,
                pioneer_protocol::constants::methods::TURN_CANCEL
            );
            assert_eq!(value.id.as_str(), request.request_id);
            assert_eq!(value.params.unwrap()["turn_id"], "exact-turn");
            let retained = request.response.clone();
            request
                .response
                .send(Err(crate::rpc::JsonRpcResponseError::server(
                    Some(-32004),
                    "not found",
                    None,
                )))
                .unwrap();
            assert!(typed.await.unwrap().is_err());
            assert!(!retained.is_active());
            drop(owner);
            assert!(!receipt.is_current());
        }
    }

    fn event(id: u64) -> GatewayWsEvent {
        GatewayWsEvent::Connecting {
            connection_id: id,
            endpoint_id: "synthetic".into(),
            endpoint_name: "Synthetic".into(),
            endpoint_kind: crate::gateway::types::GatewayEndpointKind::Remote,
        }
    }
    #[test]
    #[ignore = "opens a real listener; excluded from the hermetic test suite"]
    fn automatic_reconnect_rejects_old_receipt_after_drain_during_backoff() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let (close, closed) = mpsc::channel();
        let (permit_second, permitted) = mpsc::channel();
        let server = std::thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let (stream, _) = listener.accept().await.unwrap();
                let mut first = tokio_tungstenite::accept_async(stream).await.unwrap();
                pioneer_observability::work::spawn_blocking(move || closed.recv_timeout(Duration::from_secs(5)).unwrap()).await.unwrap();
                first.close(None).await.unwrap();
                drop(first);
                let (stream, _) = listener.accept().await.unwrap();
                pioneer_observability::work::spawn_blocking(move || permitted.recv_timeout(Duration::from_secs(5)).unwrap()).await.unwrap();
                let mut second = tokio_tungstenite::accept_async(stream).await.unwrap();
                loop {
                    match tokio::time::timeout(Duration::from_secs(5), second.next()).await.unwrap().unwrap().unwrap() {
                        Message::Text(text) => {
                            let value: serde_json::Value = serde_json::from_str(&text).unwrap();
                            assert_eq!(value["method"], "synthetic/current-marker", "old receipt must never reach replacement socket");
                            second.send(Message::Text(serde_json::json!({"jsonrpc":"2.0", "id":value["id"], "result":true}).to_string().into())).await.unwrap();
                            break;
                        }
                        Message::Ping(payload) => second.send(Message::Pong(payload)).await.unwrap(),
                        _ => {}
                    }
                }
            });
        });
        let client = GatewayWsClient::new();
        let sender = client.command_sender();
        let connection = sender
            .connect_and_wait(GatewayWsConnectSpec {
                endpoint_id: "scope-regression".into(),
                endpoint_name: "Scope regression".into(),
                endpoint_kind: crate::gateway::types::GatewayEndpointKind::Local,
                gateway_base_url: crate::gateway::endpoint::GatewayBaseUrl::parse_presentation(
                    &format!("http://{address}"),
                )
                .unwrap(),
                auth_token: None,
                session: None,
                timings: crate::gateway::timings::GatewayWsTimings::from_millis(
                    2_000, 10_000, 20_000, 400, 400, 0,
                )
                .unwrap(),
            })
            .unwrap();
        let old = sender.requests_for_connection(connection);
        assert!(old.is_current());
        close.send(()).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        // No core dispatcher consumes these transport events. Its disconnect
        // state can therefore lag the monitor throughout this regression.
        loop {
            if client
                .drain_events()
                .iter()
                .any(|event| matches!(&event.value, GatewayWsEvent::Disconnected { .. }))
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "old monitor must stop"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(!old.is_current());
        let missing = sender.requests_for_connection(connection);
        assert!(!missing.is_current(), "backoff has no live socket");
        let request =
            crate::rpc::build_json_rpc_request_payload("synthetic/stale", serde_json::Value::Null)
                .unwrap();
        let (tx, rx) = mpsc::channel();
        let response = crate::rpc::JsonRpcResponseSender::new(
            tx,
            std::time::Instant::now() + crate::rpc::RPC_REQUEST_TIMEOUT,
        );
        old.receipt.as_ref().unwrap().bind_request(&response);
        sender
            .command_tx
            .send(GatewayWsCommand::Request {
                expected_connection: Some(connection),
                request_id: request.request_id,
                payload: request.payload,
                response_tx: response,
            })
            .unwrap();
        assert!(rx.recv_timeout(Duration::from_secs(1)).unwrap().is_err());
        permit_second.send(()).unwrap();
        let current = loop {
            let current = sender.requests_for_connection(connection);
            if current.is_current() {
                break current;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "replacement socket must connect"
            );
            std::thread::sleep(Duration::from_millis(1));
        };
        assert_ne!(old.scope(), current.scope());
        assert!(
            !missing.is_current(),
            "a missing capture must not rebind on reconnect"
        );
        assert_eq!(
            crate::rpc::send_json_rpc_request_value(
                &current,
                "synthetic/current-marker",
                serde_json::Value::Null,
                crate::rpc::RPC_REQUEST_TIMEOUT
            )
            .unwrap(),
            serde_json::json!(true)
        );
        sender.shutdown().unwrap();
        server.join().unwrap();
    }

    #[test]
    fn bound_transport_never_rebinds_missing_or_retired_socket_even_with_fixture_transport() {
        struct Reply;
        impl crate::rpc::JsonRpcRequestTransport for Reply {
            fn send_json_rpc_request(
                &self,
                _: String,
                _: String,
                response: crate::rpc::JsonRpcResponseSender,
            ) -> std::result::Result<(), String> {
                response.send(Ok(serde_json::Value::Null)).unwrap();
                Ok(())
            }
        }
        let client = GatewayWsClient::new();
        let sender = client.command_sender();
        *sender.test_requests.lock().unwrap() = Some(Arc::new(Reply));
        let missing = sender.requests_for_connection(7);
        let (first, _first_cancels) = SocketReceipt::new(7);
        *sender.socket.lock().unwrap() = Some(first.clone());
        let old = sender.requests_for_connection(7);
        let call = |transport: &ConnectionRequestTransport| {
            crate::rpc::send_json_rpc_request_value(
                transport,
                "synthetic/bound",
                serde_json::Value::Null,
                crate::rpc::RPC_REQUEST_TIMEOUT,
            )
        };
        assert!(
            call(&missing).is_err(),
            "capturing without a socket must fail closed forever"
        );
        assert!(call(&old).is_ok());
        let subscription = Arc::new(Mutex::new(true));
        let scoped = old.with_subscription_scope(subscription.clone());
        assert!(call(&scoped).is_ok());
        *subscription.lock().unwrap() = false;
        assert!(!scoped.is_current());
        assert!(
            call(&scoped).is_err(),
            "fixture cannot bypass same-socket subscription retirement"
        );
        let retry = scoped.with_subscription_scope(Arc::new(Mutex::new(true)));
        assert_eq!(
            retry.scope(),
            scoped.scope(),
            "retry retains captured physical socket"
        );
        assert!(call(&retry).is_ok());
        assert!(
            !scoped.is_current(),
            "replacing retry proof cannot revive old receipt"
        );
        first.retire();
        assert!(
            !retry.is_current(),
            "new subscription cannot revive physical socket"
        );
        let (new_socket, _new_cancels) = SocketReceipt::new(7);
        *sender.socket.lock().unwrap() = Some(new_socket);
        let current = sender.requests_for_connection(7);
        assert_ne!(old.scope(), current.scope());
        assert!(
            call(&old).is_err(),
            "fixture must not bypass physical scope admission"
        );
        assert!(call(&current).is_ok());
    }

    #[test]
    fn cancelled_send_allows_upload_abort_only_within_original_deadline_and_live_scope() {
        struct AbortReply {
            original: crate::rpc::RequestBudget,
            calls: std::sync::atomic::AtomicUsize,
            pending: Mutex<crate::rpc::PendingJsonRpcRequests>,
        }
        impl crate::rpc::JsonRpcRequestTransport for AbortReply {
            fn send_json_rpc_request(
                &self,
                request_id: String,
                payload: String,
                response: crate::rpc::JsonRpcResponseSender,
            ) -> std::result::Result<(), String> {
                let request: pioneer_protocol::JsonRpcRequest =
                    serde_json::from_str(&payload).unwrap();
                assert_eq!(request.method, "artifact/upload/abort");
                assert_eq!(
                    request.params,
                    Some(serde_json::json!({
                        "workspace_id": "workspace", "upload_id": "exact-upload",
                    }))
                );
                assert_eq!(
                    response.deadline(),
                    self.original.deadline(),
                    "cleanup cannot extend the operation"
                );
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.pending
                    .lock()
                    .unwrap()
                    .insert(request_id, response.clone());
                // Cancellation after cleanup admission still belongs to Send;
                // cleanup uses its own canonical response/write lifetime.
                self.original.cancel();
                assert!(response.try_start_write());
                response
                    .send(Ok(serde_json::json!({
                        "upload_id": "exact-upload", "status": "aborted",
                    })))
                    .unwrap();
                assert!(self.pending.lock().unwrap().is_empty());
                Ok(())
            }
        }
        let client = GatewayWsClient::new();
        let sender = client.command_sender();
        let (socket, _cancels) = SocketReceipt::new(7);
        *sender.socket.lock().unwrap() = Some(socket.clone());
        let subscription = Arc::new(Mutex::new(true));
        let captured = sender
            .requests_for_connection(7)
            .with_subscription_scope(subscription.clone());
        let original =
            crate::rpc::RequestBudget::new(std::time::Instant::now() + Duration::from_secs(5));
        let reply = Arc::new(AbortReply {
            original: original.clone(),
            calls: std::sync::atomic::AtomicUsize::new(0),
            pending: Mutex::default(),
        });
        *sender.test_requests.lock().unwrap() = Some(reply.clone());
        let params = || ArtifactUploadAbortParams {
            workspace_id: "workspace".into(),
            upload_id: "exact-upload".into(),
        };
        original.cancel();
        let transport = original.bind(captured.clone());
        let response = transport
            .artifact_upload_abort(params())
            .expect("exact cleanup survives individual cancel");
        assert_eq!(response.upload_id, "exact-upload");
        assert_eq!(response.status, "aborted");
        assert!(original.check().is_err(), "cleanup cannot revive Send");

        let expired = crate::rpc::RequestBudget::new(std::time::Instant::now());
        expired.cancel();
        assert!(
            expired
                .bind(captured)
                .artifact_upload_abort(params())
                .is_err()
        );
        *subscription.lock().unwrap() = false;
        assert!(
            transport.artifact_upload_abort(params()).is_err(),
            "cleanup cannot reuse revoked subscription"
        );
        let next_subscription = transport
            .transport
            .with_subscription_scope(Arc::new(Mutex::new(true)));
        socket.retire();
        assert!(
            original
                .bind(next_subscription)
                .artifact_upload_abort(params())
                .is_err(),
            "cleanup cannot reuse retired socket"
        );
        assert_eq!(
            reply.calls.load(Ordering::SeqCst),
            1,
            "denied cleanup never reaches the reply port"
        );
        assert!(reply.pending.lock().unwrap().is_empty());
    }

    #[test]
    fn typed_ingress_reduces_owned_settings_once_and_routes_only_unported_features() {
        use crate::core::{ClientCore, ClientScope};
        use crate::gateway::event_router::GatewayEventRoute;
        use pioneer_protocol::{GatewayNotification, GatewayVoiceInputStatusChangedNotification};
        let core = ClientCore::new();
        let sender = core.transport_runtime().ws_command_sender();
        let id = sender
            .begin_connection_attempt()
            .unwrap()
            .complete(None)
            .unwrap();
        let settings = GatewayWsEvent::Notification {
            connection_id: id,
            notification: GatewayNotification::GatewayVoiceInputStatusChanged(
                GatewayVoiceInputStatusChangedNotification {
                    settings: Default::default(),
                },
            ),
        };
        assert_eq!(core.route_gateway_event(&settings), None);
        let published = core.snapshot(&ClientScope::Settings).unwrap().snapshot();
        assert_eq!(core.route_gateway_event(&settings), None);
        assert!(Arc::ptr_eq(
            &published,
            &core.snapshot(&ClientScope::Settings).unwrap().snapshot()
        ));
        let feature = GatewayWsEvent::Notification {
            connection_id: id,
            notification: GatewayNotification::Unknown(
                pioneer_protocol::UnknownGatewayNotification {
                    method: "synthetic/event".into(),
                    workspace_id: None,
                    thread_id: None,
                    turn_id: None,
                    item_id: None,
                    params: serde_json::json!({}),
                },
            ),
        };
        assert_eq!(
            core.route_gateway_event(&feature),
            Some(GatewayEventRoute::Unknown)
        );
        sender.disconnect_connection(id).unwrap();
        assert_eq!(core.route_gateway_event(&feature), None);
        assert_eq!(core.route_gateway_event(&settings), None);
        assert!(Arc::ptr_eq(
            &published,
            &core.snapshot(&ClientScope::Settings).unwrap().snapshot()
        ));
        core.shutdown();
        assert_eq!(core.route_gateway_event(&settings), None);
    }

    // Raw queue only; no transport worker/network.
    #[test]
    fn bound_native_request_does_not_recapture_route_changed_before_send() {
        use crate::rpc::JsonRpcRequestTransport;
        let (command_tx, mut queue) = work_channel(Boundary::ClientCommand);
        let sender = GatewayWsCommandSender {
            command_tx,
            voice_budget: Arc::default(),
            socket: Arc::default(),
            test_cancels: Arc::default(),
            next_connection_id: Arc::new(AtomicU64::new(8)),
            session_access: Arc::new(Mutex::new(None)),
            connection_generations: Arc::default(),
            test_requests: Arc::default(),
        };
        let (receipt, owner) = SocketReceipt::new(7);
        *sender.socket.lock().unwrap() = Some(receipt);
        *sender.test_cancels.lock().unwrap() = Some(owner);
        sender.connection_generations.lock().unwrap().active = Some(7);
        let bound = sender.requests_for_connection(7);
        // Models replacement after native work's last current check. Every
        // mutation and OAuth callback uses this same bound Request transport.
        sender.connection_generations.lock().unwrap().active = Some(8);
        for method in [
            "mcp/install",
            "mcp/policy/set",
            "skills/policy/set",
            "mcp/oauth",
        ] {
            let (response_tx, _response_rx) = mpsc::channel();
            let response_tx = crate::rpc::JsonRpcResponseSender::new(
                response_tx,
                std::time::Instant::now() + crate::rpc::RPC_REQUEST_TIMEOUT,
            );
            bound
                .send_json_rpc_request("request".into(), method.into(), response_tx)
                .unwrap();
            let GatewayWsCommand::Request {
                expected_connection,
                ..
            } = queue.try_recv().unwrap().value
            else {
                panic!()
            };
            assert_eq!(expected_connection, Some(7));
            assert_ne!(
                expected_connection,
                sender.connection_generations.lock().unwrap().active
            );
        }
    }

    #[test]
    fn stale_retirement_preserves_new_active_and_pending_connections() {
        let client = GatewayWsClient::new();
        let sender = client.command_sender();
        let old = sender
            .begin_connection_attempt()
            .unwrap()
            .complete(None)
            .unwrap();
        let pending = sender.begin_connection_attempt().unwrap();
        let candidate = pending.id;
        sender.disconnect_connection(old).unwrap();
        assert!(sender.accepts_gateway_event(&event(candidate)));
        let current = pending.complete(None).unwrap();
        sender.disconnect_connection(old).unwrap();
        assert!(sender.accepts_gateway_event(&event(current)));
        sender.disconnect_connection(current).unwrap();
        assert!(!sender.accepts_gateway_event(&event(current)));
    }

    #[test]
    fn replacement_cancellation_keeps_active_generation_and_superseded_completion_cannot_commit() {
        let client = GatewayWsClient::new();
        let sender = client.command_sender();
        let first = sender.begin_connection_attempt().unwrap();
        let active = first.complete(None).unwrap();
        let replacement = sender.begin_connection_attempt().unwrap();
        let abandoned = replacement.id;
        assert!(sender.accepts_gateway_event(&event(active)));
        assert!(sender.accepts_gateway_event(&event(abandoned)));
        drop(replacement);
        assert!(!sender.accepts_gateway_event(&event(abandoned)));
        assert!(sender.accepts_gateway_event(&event(active)));
        let stale = sender.begin_connection_attempt().unwrap();
        let latest = sender.begin_connection_attempt().unwrap();
        assert!(stale.complete(None).is_err());
        let current = latest.complete(None).unwrap();
        assert!(!sender.accepts_gateway_event(&event(active)));
        assert!(sender.accepts_gateway_event(&event(current)));
        sender.disconnect().unwrap();
        assert!(!sender.accepts_gateway_event(&event(current)));
        let retiring = GatewayWsEvent::Disconnected {
            connection_id: current,
            endpoint_id: "synthetic".into(),
            endpoint_name: "Synthetic".into(),
            endpoint_kind: crate::gateway::types::GatewayEndpointKind::Remote,
            gateway_base_url: crate::gateway::endpoint::GatewayBaseUrl::parse_presentation(
                "https://gateway.invalid",
            )
            .unwrap(),
            reason: "synthetic disconnect".into(),
        };
        assert!(!sender.gateway_state_event_is_current(&retiring));
        assert!(sender.accepts_gateway_event(&retiring));
        assert!(!sender.accepts_gateway_event(&retiring));
    }
}

// Connection-bound commands are rejected by the worker after a route replacement.
#[derive(Clone)]
pub(crate) struct ConnectionRequestTransport {
    sender: GatewayWsCommandSender,
    connection: u64,
    receipt: Option<SocketReceipt>,
    subscription_live: Option<Arc<Mutex<bool>>>,
}
impl ConnectionRequestTransport {
    /// Retain the existing credential/socket retirement locks through a history
    /// mutation. Caller holds identity then registry. Transport lifecycle never
    /// waits for registry while retaining these locks; no callbacks run here.
    pub(crate) fn history_apply_fence(&self, generation: Option<u64>) -> (impl Sized + '_, bool) {
        let access = self
            .sender
            .session_access
            .lock()
            .expect("session access poisoned");
        let live = self
            .receipt
            .as_ref()
            .map(|r| r.live.lock().expect("socket receipt poisoned"));
        let current = access.as_ref().map(|a| a.generation) == generation
            && live.as_ref().is_some_and(|live| **live);
        ((access, live), current)
    }
    pub(crate) fn scope(&self) -> Option<ConnectionScope> {
        self.receipt.as_ref().map(|receipt| receipt.scope)
    }
    pub(crate) fn is_current(&self) -> bool {
        self.receipt.as_ref().is_some_and(SocketReceipt::is_current)
            && self
                .subscription_live
                .as_ref()
                .is_none_or(|live| *live.lock().unwrap())
    }

    /// Keep the captured socket, replacing only the subscription proof on retry.
    pub(crate) fn with_subscription_scope(&self, live: Arc<Mutex<bool>>) -> Self {
        Self {
            subscription_live: Some(live),
            ..self.clone()
        }
    }
}
impl crate::rpc::JsonRpcRequestTransport for ConnectionRequestTransport {
    fn send_json_rpc_request(
        &self,
        request_id: String,
        payload: String,
        response_tx: crate::rpc::JsonRpcResponseSender,
    ) -> std::result::Result<(), String> {
        if !self.is_current() {
            return Err("websocket request socket retired".into());
        }
        self.receipt
            .as_ref()
            .expect("current socket")
            .bind_request(&response_tx);
        if let Some(live) = &self.subscription_live {
            response_tx.bind_subscription(live.clone());
        }
        if !response_tx.is_active() {
            response_tx.cancel();
            return Err("websocket request retired".into());
        }
        #[cfg(test)]
        if let Some(transport) = self.sender.test_requests.lock().unwrap().clone() {
            return transport.send_json_rpc_request(request_id, payload, response_tx);
        }
        if is_domain_cancel(&payload) {
            if self.sender.connection_generations.lock().unwrap().active != Some(self.connection) {
                response_tx.cancel();
                return Err("websocket Cancel route retired".into());
            }
            return self.receipt.as_ref().expect("current socket").admit_cancel(
                request_id,
                payload,
                response_tx,
            );
        }
        self.sender
            .command_tx
            .send(GatewayWsCommand::Request {
                expected_connection: Some(self.connection),
                request_id,
                payload,
                response_tx,
            })
            .map_err(|_| crate::rpc::WEBSOCKET_WORKER_UNAVAILABLE_MESSAGE.to_owned())
    }
}
impl GatewayWsCommandSender {
    pub(crate) fn requests_for_connection(&self, connection: u64) -> ConnectionRequestTransport {
        ConnectionRequestTransport {
            sender: self.clone(),
            connection,
            subscription_live: None,
            receipt: self
                .socket
                .lock()
                .unwrap()
                .as_ref()
                .filter(|receipt| receipt.scope.connection == connection && receipt.is_current())
                .cloned(),
        }
    }
}

impl ArtifactUploadTransport for crate::rpc::BudgetedTransport<ConnectionRequestTransport> {
    fn artifact_upload_start(
        &self,
        params: ArtifactUploadStartParams,
    ) -> Result<ArtifactUploadStartResponse> {
        client_ws_commands::artifact_upload_start(self, params)
    }
    fn artifact_upload_finish(
        &self,
        params: ArtifactUploadFinishParams,
    ) -> Result<ArtifactUploadFinishResponse> {
        client_ws_commands::artifact_upload_finish(self, params)
    }
    fn artifact_upload_abort(
        &self,
        params: ArtifactUploadAbortParams,
    ) -> Result<ArtifactUploadAbortResponse> {
        // Exact-upload cleanup survives Send cancellation, within the same
        // absolute deadline and captured subscription/socket scope.
        let cleanup = crate::rpc::RequestBudget::new(self.budget.deadline());
        client_ws_commands::artifact_upload_abort(&cleanup.bind(self.transport.clone()), params)
    }
    fn send_artifact_upload_chunk(
        &self,
        workspace_id: String,
        upload_id: String,
        offset: u64,
        chunk: Vec<u8>,
    ) -> Result<ArtifactUploadChunkAckNotification> {
        anyhow::ensure!(
            self.transport.is_current(),
            "artifact upload socket retired"
        );
        self.transport.sender.artifact_chunk(
            self.transport.receipt.as_ref(),
            self.transport.subscription_live.as_ref(),
            Some(&self.budget),
            workspace_id,
            upload_id,
            offset,
            chunk,
        )
    }
}
impl client_composer_turn_prepare::ComposerTurnPrepareTransport
    for crate::rpc::BudgetedTransport<ConnectionRequestTransport>
{
    fn artifact_capabilities(
        &self,
        params: ArtifactCapabilitiesParams,
    ) -> Result<ArtifactCapabilitiesResponse> {
        client_ws_commands::artifact_capabilities(self, params)
    }
}
