use super::*;
use crate::voice::incremental::{
    self, GatewayVoiceSessionPipelineOutcome, SessionSpeechTranscriber, VoiceSignalStats,
};
use crate::voice::session_store::{GatewayVoiceSession, GatewayVoiceSessionState};
use crate::voice::transcription::{VoiceTranscript, VoiceTranscriptionNoSpeech};
use pioneer_protocol::{
    AgentExecutionBackend, ThreadMode, VoiceSessionOutcome, VoiceSessionResultNotification,
};

impl MessageProcessor {
    pub(super) async fn voice_status(
        &self,
        request_context: &RequestContext,
        request_id: RequestId,
        params: VoiceStatusParams,
    ) {
        let connection_id = request_context.connection_id();
        let owner = AuthenticatedTransferOwner::from_request_context(request_context);
        if let Some(workspace_id) = params.workspace_id.as_deref()
            && workspace_id.trim().is_empty()
        {
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_PARAMS_CODE,
                methods::VOICE_STATUS,
                VoiceError {
                    kind: VoiceErrorKind::InvalidSession,
                    message: "`workspace_id` must not be empty".to_owned(),
                    public_error: None,
                },
            )
            .await;
            return;
        }

        let settings = self
            .voice_input_supervisor
            .as_ref()
            .map(|supervisor| supervisor.settings_snapshot())
            .unwrap_or_default();
        let mut response_payload = VoiceStatusResponse {
            status: settings.runtime.phase.coarse_voice_status(),
            active_session_id: None,
            error: voice_runtime_error(&settings.runtime),
        };
        if let Some(session) = self.voice_sessions.active_session_for_owner(&owner) {
            if params
                .workspace_id
                .as_deref()
                .is_none_or(|workspace_id| workspace_id == session.workspace_id)
            {
                response_payload.active_session_id = Some(session.session_id.clone());
                response_payload.status = voice_status_for_session(&session);
            }
        }

        self.send_voice_result(
            connection_id,
            request_id,
            methods::VOICE_STATUS,
            &response_payload,
        )
        .await;
    }

    pub(super) async fn voice_session_start(
        &self,
        request_context: &RequestContext,
        request_id: RequestId,
        params: VoiceSessionStartParams,
    ) {
        let connection_id = request_context.connection_id();
        let owner = AuthenticatedTransferOwner::from_request_context(request_context);
        if let Err(message) = validate_voice_start_params(&params) {
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_PARAMS_CODE,
                methods::VOICE_SESSION_START,
                VoiceError {
                    kind: VoiceErrorKind::InvalidSession,
                    message,
                    public_error: None,
                },
            )
            .await;
            return;
        }
        if !self
            .revalidate_voice_thread_access(
                request_context,
                params.context.workspace_id.as_str(),
                params.context.thread_id.as_str(),
            )
            .await
        {
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_REQUEST_CODE,
                methods::VOICE_SESSION_START,
                VoiceError {
                    kind: VoiceErrorKind::InvalidSession,
                    message: "voice session target is unavailable".to_owned(),
                    public_error: None,
                },
            )
            .await;
            return;
        }

        let _settings_guard = self.gateway_settings_update_lock.lock().await;

        let mut settings = self
            .voice_input_supervisor
            .as_ref()
            .map(|supervisor| supervisor.settings_snapshot())
            .unwrap_or_default();
        if self
            .apply_persisted_voice_input_mode(&mut settings)
            .is_err()
        {
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_REQUEST_CODE,
                methods::VOICE_SESSION_START,
                VoiceError {
                    kind: VoiceErrorKind::InvalidSession,
                    message: "voice session settings are unavailable".to_owned(),
                    public_error: None,
                },
            )
            .await;
            return;
        }
        let model_status = settings.runtime.phase.coarse_voice_status();
        if model_status != VoiceStatus::Ready || !settings.runtime.effective_enabled {
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_REQUEST_CODE,
                methods::VOICE_SESSION_START,
                voice_error_for_unavailable_model(
                    model_status,
                    voice_runtime_error(&settings.runtime),
                ),
            )
            .await;
            return;
        }

        if let Some(active_session) = self.voice_sessions.active_session_for_owner(&owner) {
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_REQUEST_CODE,
                methods::VOICE_SESSION_START,
                VoiceError {
                    kind: VoiceErrorKind::GatewayBusy,
                    message: format!(
                        "connection already has active voice session `{}`",
                        active_session.session_id
                    ),
                    public_error: None,
                },
            )
            .await;
            return;
        }

        if let Err(error) = self
            .ensure_voice_start_context_owned_by_connection(connection_id, &params.context)
            .await
        {
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_REQUEST_CODE,
                methods::VOICE_SESSION_START,
                error,
            )
            .await;
            return;
        }

        // Keep at most one pending audio-overload outcome per physical owner.
        // The ingress worker removes this short-lived failed session after its
        // terminal notification is admitted to outbound (or transport retires).
        if self.voice_sessions.has_failed_ingress(connection_id) {
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_REQUEST_CODE,
                methods::VOICE_SESSION_START,
                VoiceError {
                    kind: VoiceErrorKind::GatewayBusy,
                    message: "voice ingress failure is retiring".to_owned(),
                    public_error: None,
                },
            )
            .await;
            return;
        }
        let session_id = format!("voice_{}", generate_id(21));
        let session = match self.voice_sessions.create_authenticated_session(
            session_id.clone(),
            owner.clone(),
            params.context,
            params.audio_format,
        ) {
            Ok(session) => session,
            Err(error) => {
                self.send_voice_error(
                    connection_id,
                    request_id,
                    INVALID_REQUEST_CODE,
                    methods::VOICE_SESSION_START,
                    error.into_voice_error(),
                )
                .await;
                return;
            }
        };

        let Some(lease) = self.voice_finalizations.reserve(connection_id) else {
            let _ = self
                .voice_sessions
                .remove_authenticated_session(&session_id, &owner);
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_REQUEST_CODE,
                methods::VOICE_SESSION_START,
                VoiceError {
                    kind: VoiceErrorKind::GatewayBusy,
                    message: "voice processing is busy or shutting down".to_owned(),
                    public_error: None,
                },
            )
            .await;
            return;
        };
        // Readiness was checked under the settings lock. Pin the current model
        // generation; each native call validates it again under the engine lock.
        let supervisor = self
            .voice_input_supervisor
            .as_ref()
            .expect("Ready voice supervisor")
            .clone();
        let Some(generation) = supervisor.try_session_generation() else {
            let _ = self
                .voice_sessions
                .remove_authenticated_session(&session_id, &owner);
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_REQUEST_CODE,
                methods::VOICE_SESSION_START,
                VoiceError {
                    kind: VoiceErrorKind::GatewayBusy,
                    message: "voice engine is busy or no longer Ready".to_owned(),
                    public_error: None,
                },
            )
            .await;
            return;
        };
        let transcriber = SessionSpeechTranscriber {
            generation,
            is_moonshine_base: settings
                .model
                .as_deref()
                .is_some_and(|model| model.trim() == "moonshine-base"),
            supervisor,
            cancellation: self.voice_finalizations.shutdown.child_token(),
            #[cfg(test)]
            fake: self.voice_test_transcriber.clone(),
        };
        if let Err(error) = incremental::start(
            self.voice_session_buffers.clone(),
            session_id.clone(),
            session.audio_format,
            &self.voice_finalizations,
            lease,
            transcriber,
            settings.transcribe_while_recording,
        ) {
            let _ = self
                .voice_sessions
                .remove_authenticated_session(&session_id, &owner);
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_REQUEST_CODE,
                methods::VOICE_SESSION_START,
                error.into_voice_error(),
            )
            .await;
            return;
        }

        if let Err(error) = self
            .voice_sessions
            .mark_recording_authenticated(&session_id, &owner)
        {
            let _ = self.voice_session_buffers.remove_session(&session_id);
            let _ = self
                .voice_sessions
                .remove_authenticated_session(&session_id, &owner);
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_REQUEST_CODE,
                methods::VOICE_SESSION_START,
                error.into_voice_error(),
            )
            .await;
            return;
        }

        let response_payload = VoiceSessionStartResponse {
            session_id,
            status: VoiceStatus::Recording,
            audio_integrity_version: Some(1),
        };
        self.send_voice_result(
            connection_id,
            request_id,
            methods::VOICE_SESSION_START,
            &response_payload,
        )
        .await;
    }

    pub(super) fn voice_session_finalize<'a>(
        &'a self,
        request_context: &'a RequestContext,
        request_id: RequestId,
        params: VoiceSessionFinalizeParams,
    ) -> MessageFuture<'a, ()> {
        // Finalization includes admission, turn preparation and publication.
        // Keep its state out of the dispatch branch's generated poll frame,
        // just like the other large turn-start handlers.
        message_future(async move {
            let connection_id = request_context.connection_id();
            let owner = AuthenticatedTransferOwner::from_request_context(request_context);
            let request_actor = request_context.persisted_actor();
            if let Err(message) = validate_voice_finalize_params(&params) {
                self.send_voice_error(
                    connection_id,
                    request_id,
                    INVALID_PARAMS_CODE,
                    methods::VOICE_SESSION_FINALIZE,
                    VoiceError {
                        kind: VoiceErrorKind::InvalidSession,
                        message,
                        public_error: None,
                    },
                )
                .await;
                return;
            }

            let pending_session = match self
                .voice_sessions
                .lookup_authenticated_session(params.session_id.as_str(), &owner)
            {
                Ok(session) => session,
                Err(error) => {
                    self.send_voice_error(
                        connection_id,
                        request_id,
                        INVALID_REQUEST_CODE,
                        methods::VOICE_SESSION_FINALIZE,
                        error.into_voice_error(),
                    )
                    .await;
                    return;
                }
            };

            if let Err(error) = self
                .ensure_voice_context_owned_by_connection(connection_id, &params.context)
                .await
                .and_then(|_| {
                    ensure_voice_finalize_context_matches_session(&pending_session, &params.context)
                })
            {
                self.send_voice_error(
                    connection_id,
                    request_id,
                    INVALID_REQUEST_CODE,
                    methods::VOICE_SESSION_FINALIZE,
                    error,
                )
                .await;
                return;
            }
            if !self
                .revalidate_voice_thread_access(
                    request_context,
                    pending_session.workspace_id.as_str(),
                    pending_session.thread_id.as_str(),
                )
                .await
            {
                self.send_voice_error(
                    connection_id,
                    request_id,
                    INVALID_REQUEST_CODE,
                    methods::VOICE_SESSION_FINALIZE,
                    VoiceError {
                        kind: VoiceErrorKind::InvalidSession,
                        message: "voice session target is unavailable".to_owned(),
                        public_error: None,
                    },
                )
                .await;
                return;
            }

            pending_session.ingress.seal();
            pending_session.ingress.drain().await;
            // The fence may wait on canonical chunk authorization or ACK delivery.
            // Neither the original access credential nor the pre-fence resource
            // proof is a lasting permit across that wait.
            let current = self.session_manager.connection_context(connection_id).await;
            let lease_live = if let Ok(current) = &current {
                if let Some(auth) = &self.auth_service {
                    auth.validate_session_lease(current.principal())
                        .await
                        .is_ok()
                } else {
                    true
                }
            } else {
                false
            };
            if !lease_live
                || !self
                    .revalidate_voice_thread_access(
                        request_context,
                        pending_session.workspace_id.as_str(),
                        pending_session.thread_id.as_str(),
                    )
                    .await
            {
                self.send_voice_error(
                    connection_id,
                    request_id,
                    INVALID_REQUEST_CODE,
                    methods::VOICE_SESSION_FINALIZE,
                    VoiceError {
                        kind: VoiceErrorKind::InvalidSession,
                        message: "voice session target is unavailable".to_owned(),
                        public_error: None,
                    },
                )
                .await;
                return;
            }
            let mut transition = None;
            for _ in 0..3 {
                let generation = self.authorization_invalidation_hub.observed_revision();
                if !self
                    .revalidate_voice_thread_access(
                        request_context,
                        pending_session.workspace_id.as_str(),
                        pending_session.thread_id.as_str(),
                    )
                    .await
                {
                    break;
                }
                let Ok(current) = self.session_manager.connection_context(connection_id).await
                else {
                    return;
                };
                if let Some(auth) = &self.auth_service {
                    if auth
                        .validate_session_lease(current.principal())
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                let attempt =
                    self.session_manager
                        .with_voice_ingress_connection(
                            connection_id,
                            request_context.principal(),
                            || {
                                if self.authorization_invalidation_hub.observed_revision()
                                    != generation
                                {
                                    return None;
                                }
                                Some(self.voice_sessions.mark_finalizing_authenticated(
                                    params.session_id.as_str(),
                                    &owner,
                                ))
                            },
                        )
                        .await;
                match attempt {
                    Some(Some(result)) => {
                        transition = Some(result);
                        break;
                    }
                    None => return,
                    Some(None) => continue,
                }
            }
            let Some(transition) = transition else {
                self.reject_voice_authorization(&pending_session).await;
                self.send_voice_error(
                    connection_id,
                    request_id,
                    INVALID_REQUEST_CODE,
                    methods::VOICE_SESSION_FINALIZE,
                    VoiceError {
                        kind: VoiceErrorKind::InvalidSession,
                        message: "voice authorization could not be established".into(),
                        public_error: None,
                    },
                )
                .await;
                return;
            };
            if let Err(error) = transition {
                self.send_voice_error(
                    connection_id,
                    request_id,
                    INVALID_REQUEST_CODE,
                    methods::VOICE_SESSION_FINALIZE,
                    error.into_voice_error(),
                )
                .await;
                return;
            }

            let session = match self
                .voice_sessions
                .mark_transcribing_authenticated(params.session_id.as_str(), &owner)
            {
                Ok(session) => session,
                Err(error) => {
                    self.send_voice_error(
                        connection_id,
                        request_id,
                        INVALID_REQUEST_CODE,
                        methods::VOICE_SESSION_FINALIZE,
                        error.into_voice_error(),
                    )
                    .await;
                    return;
                }
            };

            let completion = {
                let _finish = pioneer_observability::turn_startup::stage(
                    &session.turn_id,
                    pioneer_observability::turn_startup::Stage::VoiceFinish,
                );
                self.voice_session_buffers
                    .finish_processing_verified(&session.session_id, params.audio_integrity)
            };
            self.send_voice_result(
                connection_id,
                request_id.clone(),
                methods::VOICE_SESSION_FINALIZE,
                &VoiceSessionFinalizeResponse {
                    status: VoiceStatus::Transcribing,
                },
            )
            .await;

            crate::voice::finalization::acknowledge();
            // The final authorization is still repeated after transcription.
            // No audio or partial transcript goes to the CLI.
            let context = &params.context;
            let mut ingress = if let Some(admission) = self
                .resolve_voice_execution_admission(
                    request_context,
                    &session.workspace_id,
                    &session.thread_id,
                )
                .await
                && let Some(thread) = self.thread_manager.thread_get(&session.thread_id).await
                && admission
                    .validate_provider_request(
                        &thread.model_provider,
                        &thread.model,
                        context.model_provider.as_deref(),
                        context.model.as_deref(),
                        context.execution_backend.as_ref(),
                    )
                    .is_ok()
            {
                let preview = context
                    .clone()
                    .into_turn_start_params_with_transcript(String::new());
                self.begin_provider_preparation(
                    &admission,
                    &thread,
                    &preview,
                    crate::authorization::ExecutionAdmissionEntryPoint::VoiceTurn,
                )
            } else {
                None
            };
            let completion = {
                let _startup_stage = pioneer_observability::turn_startup::stage(
                    &session.turn_id,
                    pioneer_observability::turn_startup::Stage::VoiceFinalize,
                );
                match completion {
                    Ok(receiver) => receiver.await.map_err(|_| VoiceError {
                        kind: VoiceErrorKind::TranscriptionFailed,
                        message: "voice processing worker did not return a result".to_owned(),
                        public_error: None,
                    }),
                    Err(error) => Err(error.into_voice_error()),
                }
            };
            let (pipeline_outcome, _lease) = match completion {
                Ok(completion) => (completion.outcome, Some(completion.lease)),
                Err(error) => (Err(error), None),
            };
            let _ = self
                .voice_session_buffers
                .remove_session(&session.session_id);
            if self.voice_finalizations.shutdown.is_cancelled() {
                return;
            }
            // Claim the terminal outcome atomically against cancel/disconnect. The
            // native call cannot be interrupted, but a removed session must never
            // materialize its late transcript as a user turn or emit a second result.
            match self
                .voice_sessions
                .claim_finalized_authenticated_session(session.session_id.as_str(), &owner)
            {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => {
                    self.send_voice_session_result_notification(
                        connection_id,
                        session.thread_id.as_str(),
                        VoiceSessionResultNotification {
                            session_id: session.session_id.clone(),
                            outcome: VoiceSessionOutcome::Failed,
                            turn_id: Some(session.turn_id.clone()),
                            error: Some(error.into_voice_error()),
                        },
                    )
                    .await;
                    return;
                }
            }

            match pipeline_outcome {
                Ok(GatewayVoiceSessionPipelineOutcome::Transcript {
                    transcript,
                    signal_stats,
                }) => {
                    let execution_admission = match self
                        .resolve_voice_execution_admission(
                            request_context,
                            session.workspace_id.as_str(),
                            session.thread_id.as_str(),
                        )
                        .await
                    {
                        Some(admission) => admission,
                        None => {
                            self.send_voice_session_result_notification(
                                connection_id,
                                session.thread_id.as_str(),
                                VoiceSessionResultNotification {
                                    session_id: session.session_id.clone(),
                                    outcome: VoiceSessionOutcome::Failed,
                                    turn_id: Some(session.turn_id.clone()),
                                    error: Some(VoiceError {
                                        kind: VoiceErrorKind::InvalidSession,
                                        message: "voice session target is unavailable".to_owned(),
                                        public_error: None,
                                    }),
                                },
                            )
                            .await;
                            return;
                        }
                    };
                    let mut turn_params = match voice_turn_start_params_from_transcript(
                        &params.context,
                        transcript,
                    ) {
                        Ok(turn_params) => turn_params,
                        Err(no_speech) => {
                            let voice_error =
                                voice_error_for_no_speech(&no_speech, Some(signal_stats));
                            debug!(
                                connection_id,
                                session_id = %session.session_id,
                                thread_id = %session.thread_id,
                                turn_id = %session.turn_id,
                                reason = ?no_speech.reason,
                                total_samples = no_speech.total_samples,
                                signal_rms = signal_stats.rms,
                                signal_peak = signal_stats.peak,
                                non_zero_samples = signal_stats.non_zero_samples,
                                "voice session produced empty transcript; no turn will be created"
                            );
                            self.send_voice_session_result_notification(
                                connection_id,
                                session.thread_id.as_str(),
                                VoiceSessionResultNotification {
                                    session_id: session.session_id.clone(),
                                    outcome: VoiceSessionOutcome::NoSpeech,
                                    turn_id: Some(session.turn_id.clone()),
                                    error: Some(voice_error),
                                },
                            )
                            .await;
                            return;
                        }
                    };
                    if turn_params.mode == Some(ThreadMode::Message) {
                        let message_admission =
                        super::message_turn::MessageTurnAdmission::from_voice_execution_admission(
                            &execution_admission,
                        );
                        self.turn_start_message(
                            request_context,
                            message_admission,
                            super::message_turn::MessageTurnResponse::Voice {
                                session_id: session.session_id.clone(),
                                thread_id: session.thread_id.clone(),
                                turn_id: session.turn_id.clone(),
                            },
                            turn_params,
                            false,
                        )
                        .await;
                        return;
                    }
                    let thread = match self
                        .thread_manager
                        .thread_get(turn_params.thread_id.trim())
                        .await
                    {
                        Some(thread) => thread,
                        None => {
                            self.send_voice_session_result_notification(
                                connection_id,
                                session.thread_id.as_str(),
                                VoiceSessionResultNotification {
                                    session_id: session.session_id.clone(),
                                    outcome: VoiceSessionOutcome::Failed,
                                    turn_id: Some(session.turn_id.clone()),
                                    error: Some(VoiceError {
                                        kind: VoiceErrorKind::Unknown,
                                        message: format!(
                                            "thread `{}` is not loaded",
                                            turn_params.thread_id.trim()
                                        ),
                                        public_error: None,
                                    }),
                                },
                            )
                            .await;
                            return;
                        }
                    };
                    turn_params.mode = Some(super::message_turn::effective_turn_mode(
                        turn_params.mode,
                        thread.mode,
                    ));
                    if let Err(error) =
                        super::message_turn::normalize_tool_free_turn_params(&mut turn_params)
                    {
                        self.send_voice_session_result_notification(
                            connection_id,
                            session.thread_id.as_str(),
                            VoiceSessionResultNotification {
                                session_id: session.session_id.clone(),
                                outcome: VoiceSessionOutcome::Failed,
                                turn_id: Some(session.turn_id.clone()),
                                error: Some(VoiceError {
                                    kind: VoiceErrorKind::InvalidSession,
                                    message: error.into(),
                                    public_error: None,
                                }),
                            },
                        )
                        .await;
                        return;
                    }
                    if let Err(error) = execution_admission.validate_provider_request(
                        thread.model_provider.as_str(),
                        thread.model.as_str(),
                        turn_params.model_provider.as_deref(),
                        turn_params.model.as_deref(),
                        turn_params.execution_backend.as_ref(),
                    ) {
                        self.send_voice_session_result_notification(
                            connection_id,
                            session.thread_id.as_str(),
                            VoiceSessionResultNotification {
                                session_id: session.session_id.clone(),
                                outcome: VoiceSessionOutcome::Failed,
                                turn_id: Some(session.turn_id.clone()),
                                error: Some(VoiceError {
                                    kind: VoiceErrorKind::InvalidSession,
                                    message: error.to_string(),
                                    public_error: None,
                                }),
                            },
                        )
                        .await;
                        return;
                    }
                    pioneer_observability::turn_startup::thread_role(
                        &turn_params.turn_id,
                        thread.origin_kind == pioneer_protocol::ThreadOriginKind::TaskRun,
                    );
                    if thread.origin_kind.composer_execution_mode()
                        == pioneer_protocol::ThreadComposerExecutionMode::DetachedTask
                    {
                        self.composer_detached_task_start(
                            &mut ingress,
                            connection_id,
                            request_id,
                            request_actor.clone(),
                            turn_params,
                            thread,
                            execution_admission,
                            super::turn_handlers::TurnStartSuccessResponse::VoiceSessionFinalizeAccepted {
                                session_id: session.session_id.clone(),
                            },
                        )
                        .await;
                        return;
                    }

                    if let Some(backend) = turn_params.execution_backend.clone() {
                        match backend {
                            AgentExecutionBackend::CLIAgentRuntime { .. }
                                if turn_params.mode == Some(ThreadMode::Chat) => {}
                            AgentExecutionBackend::ApiProvider { .. } => {}
                            AgentExecutionBackend::CLIAgentRuntime {
                                runtime_id,
                                runtime_kind,
                            } => {
                                self.turn_start_cli_runtime(
                                    connection_id,
                                    request_id,
                                    request_actor,
                                    turn_params,
                                    runtime_id,
                                    runtime_kind,
                                    super::turn_handlers::TurnExecutionAuthority::Fresh(
                                        execution_admission,
                                    ),
                                    super::turn_handlers::TurnStartSuccessResponse::VoiceSessionFinalizeAccepted {
                                        session_id: session.session_id.clone(),
                                    },
                                )
                                .await;
                                return;
                            }
                            AgentExecutionBackend::ACPAgentRuntime { runtime_id } => {
                                let error = VoiceError {
                                    kind: VoiceErrorKind::Unknown,
                                    message: format!(
                                        "ACP agent runtime `{runtime_id}` is not supported"
                                    ),
                                    public_error: None,
                                };
                                self.send_voice_session_result_notification(
                                    connection_id,
                                    session.thread_id.as_str(),
                                    VoiceSessionResultNotification {
                                        session_id: session.session_id.clone(),
                                        outcome: VoiceSessionOutcome::Failed,
                                        turn_id: Some(session.turn_id.clone()),
                                        error: Some(error),
                                    },
                                )
                                .await;
                                return;
                            }
                        }
                    }

                    let requested_reasoning_effort =
                        super::turn_handlers::requested_reasoning_effort(&turn_params);
                    let admission = match self
                    .prepare_api_provider_turn_start(
                        connection_id,
                        request_actor,
                        (crate::authorization::AuthorizationService::new()
                            .runtime_principal_policy(
                                request_context.principal().kind,
                                request_context.principal().role_key.as_ref(),
                            )
                            == Some(
                                crate::authorization::RuntimePrincipalPolicy::ScopedCollaboration,
                            ))
                        .then(|| request_context.principal().principal_id.clone()),
                        turn_params,
                        requested_reasoning_effort.as_deref(),
                        crate::authorization::ExecutionAdmissionEntryPoint::VoiceTurn,
                        crate::message::turn_handlers::ApiProviderTurnPreparation::AllowNew,
                        execution_admission,
                    )
                    .await
                {
                    Ok(prepared) => prepared,
                    Err(message) => {
                        let error = VoiceError {
                            kind: VoiceErrorKind::Unknown,
                            message: format!(
                                "failed to start voice turn after transcription: {message}"
                            ),
                            public_error: None,
                        };
                        self.send_voice_session_result_notification(
                            connection_id,
                            session.thread_id.as_str(),
                            VoiceSessionResultNotification {
                                session_id: session.session_id.clone(),
                                outcome: VoiceSessionOutcome::Failed,
                                turn_id: Some(session.turn_id.clone()),
                                error: Some(error),
                            },
                        )
                        .await;
                        return;
                    }
                };
                    let prepared = match admission {
                        super::turn_handlers::ApiProviderTurnAdmission::New(prepared) => prepared,
                        super::turn_handlers::ApiProviderTurnAdmission::Replay(_) => {
                            self.send_voice_session_result_notification(
                                connection_id,
                                session.thread_id.as_str(),
                                VoiceSessionResultNotification {
                                    session_id: session.session_id.clone(),
                                    outcome: VoiceSessionOutcome::TurnStarted,
                                    turn_id: Some(session.turn_id.clone()),
                                    error: None,
                                },
                            )
                            .await;
                            return;
                        }
                    };

                    if !self
                        .finish_api_provider_turn_start_without_response(connection_id, &prepared)
                        .await
                    {
                        self.block_prepared_api_provider_turn_start(
                            &prepared,
                            "failed to commit native voice turn start lifecycle".to_owned(),
                        )
                        .await;
                        self.send_voice_session_result_notification(
                            connection_id,
                            session.thread_id.as_str(),
                            VoiceSessionResultNotification {
                                session_id: session.session_id.clone(),
                                outcome: VoiceSessionOutcome::Failed,
                                turn_id: Some(session.turn_id.clone()),
                                error: Some(VoiceError {
                                    kind: VoiceErrorKind::Unknown,
                                    message: "failed to commit native voice turn start lifecycle"
                                        .to_owned(),
                                    public_error: None,
                                }),
                            },
                        )
                        .await;
                        return;
                    }
                    self.send_voice_session_result_notification(
                        connection_id,
                        session.thread_id.as_str(),
                        VoiceSessionResultNotification {
                            session_id: session.session_id.clone(),
                            outcome: VoiceSessionOutcome::TurnStarted,
                            turn_id: Some(session.turn_id.clone()),
                            error: None,
                        },
                    )
                    .await;
                    if let Err(failure) = self
                        .dispatch_prepared_api_provider_turn_start(prepared)
                        .await
                    {
                        warn!(failure = %failure, "accepted voice turn dispatch requires reconciliation");
                    }
                    return;
                }
                Ok(GatewayVoiceSessionPipelineOutcome::NoSpeech {
                    no_speech,
                    signal_stats,
                }) => {
                    let voice_error = voice_error_for_no_speech(&no_speech, Some(signal_stats));
                    debug!(
                        connection_id,
                        session_id = %session.session_id,
                        thread_id = %session.thread_id,
                        turn_id = %session.turn_id,
                        reason = ?no_speech.reason,
                        total_samples = no_speech.total_samples,
                        signal_rms = signal_stats.rms,
                        signal_peak = signal_stats.peak,
                        non_zero_samples = signal_stats.non_zero_samples,
                        "voice session finalized with no speech; no turn will be created"
                    );
                    self.send_voice_session_result_notification(
                        connection_id,
                        session.thread_id.as_str(),
                        VoiceSessionResultNotification {
                            session_id: session.session_id.clone(),
                            outcome: VoiceSessionOutcome::NoSpeech,
                            turn_id: Some(session.turn_id.clone()),
                            error: Some(voice_error),
                        },
                    )
                    .await;
                    return;
                }
                Err(error) => {
                    self.send_voice_session_result_notification(
                        connection_id,
                        session.thread_id.as_str(),
                        VoiceSessionResultNotification {
                            session_id: session.session_id.clone(),
                            outcome: VoiceSessionOutcome::Failed,
                            turn_id: Some(session.turn_id.clone()),
                            error: Some(error),
                        },
                    )
                    .await;
                    return;
                }
            }
        })
    }

    pub(super) async fn voice_session_cancel(
        &self,
        request_context: &RequestContext,
        request_id: RequestId,
        params: VoiceSessionCancelParams,
    ) {
        let connection_id = request_context.connection_id();
        let owner = AuthenticatedTransferOwner::from_request_context(request_context);
        if params.session_id.trim().is_empty() {
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_PARAMS_CODE,
                methods::VOICE_SESSION_CANCEL,
                VoiceError {
                    kind: VoiceErrorKind::InvalidSession,
                    message: "`session_id` is required".to_owned(),
                    public_error: None,
                },
            )
            .await;
            return;
        }
        let pending_session = match self
            .voice_sessions
            .lookup_authenticated_session(params.session_id.as_str(), &owner)
        {
            Ok(session) => session,
            Err(error) => {
                self.send_voice_error(
                    connection_id,
                    request_id,
                    INVALID_REQUEST_CODE,
                    methods::VOICE_SESSION_CANCEL,
                    error.into_voice_error(),
                )
                .await;
                return;
            }
        };
        if !self
            .revalidate_voice_thread_access(
                request_context,
                pending_session.workspace_id.as_str(),
                pending_session.thread_id.as_str(),
            )
            .await
        {
            self.send_voice_error(
                connection_id,
                request_id,
                INVALID_REQUEST_CODE,
                methods::VOICE_SESSION_CANCEL,
                VoiceError {
                    kind: VoiceErrorKind::InvalidSession,
                    message: "voice session target is unavailable".to_owned(),
                    public_error: None,
                },
            )
            .await;
            return;
        }

        match self
            .voice_sessions
            .remove_authenticated_session(params.session_id.as_str(), &owner)
        {
            Ok(session) => {
                let _ = self
                    .voice_session_buffers
                    .remove_session(session.session_id.as_str());
                debug!(
                    connection_id,
                    session_id = %session.session_id,
                    reason = params.reason.as_deref().unwrap_or("client_cancel"),
                    "cancelled voice session"
                );
                self.send_voice_result(
                    connection_id,
                    request_id,
                    methods::VOICE_SESSION_CANCEL,
                    &VoiceSessionCancelResponse { cancelled: true },
                )
                .await;
                self.send_voice_session_result_notification(
                    connection_id,
                    session.thread_id.as_str(),
                    VoiceSessionResultNotification {
                        session_id: session.session_id,
                        outcome: VoiceSessionOutcome::Cancelled,
                        turn_id: Some(session.turn_id),
                        error: None,
                    },
                )
                .await;
            }
            Err(error) => {
                self.send_voice_error(
                    connection_id,
                    request_id,
                    INVALID_REQUEST_CODE,
                    methods::VOICE_SESSION_CANCEL,
                    error.into_voice_error(),
                )
                .await;
            }
        }
    }

    async fn revalidate_voice_thread_access(
        &self,
        request_context: &RequestContext,
        workspace_id: &str,
        thread_id: &str,
    ) -> bool {
        self.resolve_voice_execution_admission(request_context, workspace_id, thread_id)
            .await
            .is_some()
    }

    async fn resolve_voice_execution_admission(
        &self,
        request_context: &RequestContext,
        workspace_id: &str,
        thread_id: &str,
    ) -> Option<crate::authorization::ExecutionAuthorizationAdmission> {
        let service = crate::authorization::AuthorizationService::new();
        let action = crate::authorization::ResourceAction::AgentTurnStart;
        let authorization_revision = match self.current_authorization_revision().await {
            Ok(revision) => revision,
            Err(error) => {
                crate::authorization::record_authorization_unavailable(
                    action.safe_name(),
                    "thread",
                    "voice_admission",
                );
                tracing::warn!(
                    error = %format!("{error:#}"),
                    "voice admission policy generation is unavailable"
                );
                return None;
            }
        };
        let gate = service.authorize_action(
            request_context.principal().kind,
            request_context.role_key(),
            action,
        );
        let resolver = crate::authorization::AuthorizationResolver::new((*self.crud_store).clone());
        match resolver
            .authorize_thread(
                request_context.principal(),
                &gate,
                action,
                thread_id,
                Some(workspace_id),
            )
            .await
            .ok()?
        {
            crate::authorization::ProofResolution::Authorized(proof) => {
                crate::authorization::ExecutionAuthorizationAdmission::from_authorized_thread(
                    request_context,
                    &proof,
                    authorization_revision,
                )
                .ok()
            }
            crate::authorization::ProofResolution::Denied(decision)
                if matches!(
                    decision,
                    crate::authorization::AuthorizationDecision::Deny {
                        reason: crate::authorization::DenyReason::MissingAuthoritativeResource,
                        ..
                    }
                ) =>
            {
                if let crate::authorization::ProofResolution::Authorized(proof) = resolver
                    .authorize_internal_thread_via_root(
                        request_context.principal(),
                        &gate,
                        action,
                        thread_id,
                        Some(workspace_id),
                    )
                    .await
                    .ok()?
                {
                    return crate::authorization::ExecutionAuthorizationAdmission::from_authorized_thread(
                        request_context,
                        &proof,
                        authorization_revision,
                    )
                    .ok();
                }
                let (access, _) = self
                    .authorize_runtime_draft_for_request(
                        request_context,
                        action,
                        thread_id,
                        Some(workspace_id),
                    )
                    .await
                    .ok()??;
                crate::authorization::ExecutionAuthorizationAdmission::from_authorized_runtime_draft(
                    request_context,
                    access,
                    authorization_revision,
                )
                .ok()
            }
            crate::authorization::ProofResolution::Denied(_) => None,
        }
    }

    async fn ensure_voice_start_context_owned_by_connection(
        &self,
        connection_id: ConnectionId,
        context: &pioneer_protocol::VoiceSessionStartContext,
    ) -> Result<(), VoiceError> {
        self.ensure_voice_context_scope_owned_by_connection(
            connection_id,
            context.workspace_id.as_str(),
            context.thread_id.as_str(),
        )
        .await
    }

    async fn ensure_voice_context_owned_by_connection(
        &self,
        connection_id: ConnectionId,
        context: &pioneer_protocol::VoiceTurnContext,
    ) -> Result<(), VoiceError> {
        self.ensure_voice_context_scope_owned_by_connection(
            connection_id,
            context.workspace_id.as_str(),
            context.thread_id.as_str(),
        )
        .await
    }

    async fn ensure_voice_context_scope_owned_by_connection(
        &self,
        connection_id: ConnectionId,
        workspace_id: &str,
        thread_id: &str,
    ) -> Result<(), VoiceError> {
        let Some(thread) = self.thread_manager.thread_get(thread_id).await else {
            return Err(VoiceError {
                kind: VoiceErrorKind::InvalidSession,
                message: format!(
                    "thread `{}` is not loaded for voice session start",
                    thread_id
                ),
                public_error: None,
            });
        };
        if thread.workspace_id != workspace_id {
            return Err(VoiceError {
                kind: VoiceErrorKind::InvalidSession,
                message: format!(
                    "voice context workspace `{}` does not match thread `{}` workspace `{}`",
                    workspace_id, thread_id, thread.workspace_id
                ),
                public_error: None,
            });
        }

        if let Some(connection_workspace_id) = self
            .session_manager
            .connection_workspace_id(connection_id)
            .await
            && connection_workspace_id != workspace_id
        {
            return Err(VoiceError {
                kind: VoiceErrorKind::InvalidSession,
                message: format!(
                    "connection workspace `{connection_workspace_id}` does not match voice context workspace `{}`",
                    workspace_id
                ),
                public_error: None,
            });
        }

        let subscribed = self
            .thread_manager
            .subscribed_connection_ids(thread_id)
            .await
            .contains(&connection_id);
        if !subscribed {
            return Err(VoiceError {
                kind: VoiceErrorKind::InvalidSession,
                message: format!(
                    "connection `{connection_id}` is not subscribed to thread `{}`",
                    thread_id
                ),
                public_error: None,
            });
        }

        Ok(())
    }

    async fn send_voice_result<T>(
        &self,
        connection_id: ConnectionId,
        request_id: RequestId,
        method: &'static str,
        result: &T,
    ) where
        T: Serialize,
    {
        let response = match JsonRpcResponse::from_result(request_id, result) {
            Ok(response) => response,
            Err(error) => {
                self.send_error(
                    connection_id,
                    crate::public_error::agent_rpc_error(
                        None,
                        INVALID_REQUEST_CODE,
                        pioneer_protocol::PublicErrorCode::Internal,
                        pioneer_protocol::PublicErrorStage::Delivery,
                        format!("failed to encode `{method}` response: {error}"),
                    ),
                )
                .await;
                return;
            }
        };

        if let Err(error) = self.send_json(connection_id, &response).await {
            warn!(
                connection_id,
                method,
                error = %format!("{error:#}"),
                "failed to send voice response"
            );
        }
    }

    pub(super) async fn send_voice_session_result_notification(
        &self,
        connection_id: ConnectionId,
        thread_id: &str,
        mut notification: VoiceSessionResultNotification,
    ) {
        if let Some(key) = notification.turn_id.as_deref() {
            let outcome = match notification.outcome {
                VoiceSessionOutcome::Cancelled => {
                    Some(pioneer_observability::turn_startup::Outcome::Cancelled)
                }
                VoiceSessionOutcome::NoSpeech => {
                    Some(pioneer_observability::turn_startup::Outcome::NoSpeech)
                }
                VoiceSessionOutcome::Failed => {
                    Some(pioneer_observability::turn_startup::Outcome::Failed)
                }
                VoiceSessionOutcome::TurnStarted => None,
            };
            if let Some(outcome) = outcome {
                pioneer_observability::turn_startup::finish(key, outcome);
            }
        }
        if let Some(error) = notification.error.take() {
            notification.error = Some(voice_error_at_public_boundary(
                error,
                pioneer_protocol::PublicErrorStage::Execution,
            ));
        }
        if self
            .authorized_thread_connection_recipients(thread_id, vec![connection_id])
            .await
            .is_empty()
        {
            return;
        }
        // A terminal recording outcome is addressed to its authenticated
        // physical owner, not ordinary notification fanout. Its capacity and
        // lifecycle checks are the same as audio ACK/overflow delivery.
        if let Ok(text) =
            JsonRpcNotification::from_params(events::VOICE_SESSION_RESULT, &notification)
                .and_then(|notification| serde_json::to_string(&notification))
        {
            let _ = self
                .session_manager
                .send_voice_text_authorized(connection_id, text, true, || async {
                    !self
                        .authorized_thread_connection_recipients(thread_id, vec![connection_id])
                        .await
                        .is_empty()
                })
                .await;
        }
    }

    async fn send_voice_error(
        &self,
        connection_id: ConnectionId,
        request_id: RequestId,
        code: i64,
        method: &'static str,
        error: VoiceError,
    ) {
        let error =
            voice_error_at_public_boundary(error, pioneer_protocol::PublicErrorStage::Admission);
        let mut response = JsonRpcErrorResponse::new(
            Some(request_id),
            code,
            format!("{}: {}", voice_error_kind_code(error.kind), error.message),
        );
        response.error.data = serde_json::to_value(&error).ok();
        self.send_error(connection_id, response).await;
        warn!(
            connection_id,
            method,
            error_kind = ?error.kind,
            error = %error.message,
            "voice request failed"
        );
    }
}

fn voice_error_at_public_boundary(
    mut error: VoiceError,
    stage: pioneer_protocol::PublicErrorStage,
) -> VoiceError {
    if error.public_error.is_none() {
        let public_code = match error.kind {
            VoiceErrorKind::ModelUnavailable
            | VoiceErrorKind::ModelDownloading
            | VoiceErrorKind::GatewayBusy => pioneer_protocol::PublicErrorCode::Unavailable,
            VoiceErrorKind::MicrophonePermissionBlocked
            | VoiceErrorKind::DeviceUnavailable
            | VoiceErrorKind::InvalidSession
            | VoiceErrorKind::StaleChunk
            | VoiceErrorKind::SequenceGap
            | VoiceErrorKind::NoSpeech => pioneer_protocol::PublicErrorCode::InvalidInput,
            VoiceErrorKind::Cancelled => pioneer_protocol::PublicErrorCode::Conflict,
            VoiceErrorKind::TranscriptionFailed | VoiceErrorKind::Unknown => {
                pioneer_protocol::PublicErrorCode::Internal
            }
        };
        let public_error = crate::public_error::build_public_error(public_code, stage);
        match error.kind {
            VoiceErrorKind::Cancelled => crate::public_error::report_expected_failure(
                &public_error,
                "voice_request",
                "cancelled",
            ),
            VoiceErrorKind::MicrophonePermissionBlocked
            | VoiceErrorKind::DeviceUnavailable
            | VoiceErrorKind::InvalidSession
            | VoiceErrorKind::StaleChunk
            | VoiceErrorKind::SequenceGap
            | VoiceErrorKind::NoSpeech => crate::public_error::report_expected_failure(
                &public_error,
                "voice_request",
                "protocol_refusal",
            ),
            // Availability and unknown errors can represent infrastructure failures.
            _ => crate::public_error::report_agent_failure(&public_error, error.message),
        }
        error.message = public_error.message.clone();
        error.public_error = Some(public_error);
    }
    error
}

fn voice_runtime_error(
    runtime: &pioneer_protocol::GatewayVoiceInputRuntimeSnapshot,
) -> Option<VoiceError> {
    runtime.error.as_ref().map(|message| VoiceError {
        kind: VoiceErrorKind::ModelUnavailable,
        message: message.clone(),
        public_error: None,
    })
}

fn voice_turn_start_params_from_transcript(
    context: &pioneer_protocol::VoiceTurnContext,
    transcript: VoiceTranscript,
) -> Result<TurnStartParams, VoiceTranscriptionNoSpeech> {
    let _startup_input = pioneer_observability::turn_startup::current_stage(
        pioneer_observability::turn_startup::Stage::VoiceInput,
    );
    let transcript_text = transcript.text.trim();
    if transcript_text.is_empty() {
        return Err(VoiceTranscriptionNoSpeech {
            reason: crate::voice::transcription::VoiceTranscriptionNoSpeechReason::EmptyTranscript,
            total_samples: transcript.diagnostics.total_samples,
        });
    }

    Ok(context
        .clone()
        .into_turn_start_params_with_transcript(transcript_text.to_owned()))
}

fn validate_voice_start_params(params: &VoiceSessionStartParams) -> Result<(), String> {
    if params.context.workspace_id.trim().is_empty() {
        return Err("`context.workspace_id` is required".to_owned());
    }
    if params.context.thread_id.trim().is_empty() {
        return Err("`context.thread_id` is required".to_owned());
    }
    if params.context.turn_id.trim().is_empty() {
        return Err("`context.turn_id` is required".to_owned());
    }
    validate_voice_streaming_audio_format(&params.audio_format)
        .map_err(|error| format!("invalid `audio_format`: {error}"))?;
    Ok(())
}

fn validate_voice_finalize_params(params: &VoiceSessionFinalizeParams) -> Result<(), String> {
    if params.session_id.trim().is_empty() {
        return Err("`session_id` is required".to_owned());
    }
    if params.context.workspace_id.trim().is_empty() {
        return Err("`context.workspace_id` is required".to_owned());
    }
    if params.context.thread_id.trim().is_empty() {
        return Err("`context.thread_id` is required".to_owned());
    }
    if params.context.turn_id.trim().is_empty() {
        return Err("`context.turn_id` is required".to_owned());
    }
    Ok(())
}

fn ensure_voice_finalize_context_matches_session(
    session: &GatewayVoiceSession,
    context: &pioneer_protocol::VoiceTurnContext,
) -> Result<(), VoiceError> {
    if session.workspace_id != context.workspace_id
        || session.thread_id != context.thread_id
        || session.turn_id != context.turn_id
    {
        return Err(VoiceError {
            kind: VoiceErrorKind::InvalidSession,
            message: format!(
                "voice finalize context does not match session `{}`",
                session.session_id
            ),
            public_error: None,
        });
    }

    Ok(())
}

fn voice_error_for_unavailable_model(status: VoiceStatus, error: Option<VoiceError>) -> VoiceError {
    if let Some(error) = error {
        return error;
    }

    let kind = if status.is_model_bootstrap() {
        VoiceErrorKind::ModelDownloading
    } else {
        VoiceErrorKind::ModelUnavailable
    };
    VoiceError {
        kind,
        message: format!("voice model is not ready; current status is {status:?}"),
        public_error: None,
    }
}

fn voice_error_for_no_speech(
    no_speech: &VoiceTranscriptionNoSpeech,
    signal_stats: Option<VoiceSignalStats>,
) -> VoiceError {
    let signal_suffix = signal_stats
        .map(|stats| {
            format!(
                ", rms={:.6}, peak={:.6}, non_zero_samples={}",
                stats.rms, stats.peak, stats.non_zero_samples
            )
        })
        .unwrap_or_default();
    VoiceError {
        kind: VoiceErrorKind::NoSpeech,
        message: format!(
            "No speech detected. Hold the microphone and try again. reason={:?}, samples={}{}",
            no_speech.reason, no_speech.total_samples, signal_suffix
        ),
        public_error: None,
    }
}

fn voice_status_for_session(session: &GatewayVoiceSession) -> VoiceStatus {
    match session.state {
        GatewayVoiceSessionState::Created | GatewayVoiceSessionState::Recording => {
            VoiceStatus::Recording
        }
        GatewayVoiceSessionState::Finalizing | GatewayVoiceSessionState::Transcribing => {
            VoiceStatus::Transcribing
        }
    }
}

fn voice_error_kind_code(kind: VoiceErrorKind) -> &'static str {
    match kind {
        VoiceErrorKind::ModelUnavailable => "model_unavailable",
        VoiceErrorKind::MicrophonePermissionBlocked => "microphone_permission_blocked",
        VoiceErrorKind::DeviceUnavailable => "device_unavailable",
        VoiceErrorKind::InvalidSession => "invalid_session",
        VoiceErrorKind::StaleChunk => "stale_chunk",
        VoiceErrorKind::SequenceGap => "sequence_gap",
        VoiceErrorKind::Cancelled => "cancelled",
        VoiceErrorKind::NoSpeech => "no_speech",
        VoiceErrorKind::TranscriptionFailed => "transcription_failed",
        VoiceErrorKind::GatewayBusy => "gateway_busy",
        VoiceErrorKind::ModelDownloading => "model_downloading",
        VoiceErrorKind::Unknown => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_cancellation_and_protocol_refusal_are_breadcrumbs() {
        use crate::public_error::test_support::capture_events;
        let (_, events) = capture_events(|| {
            for kind in [
                VoiceErrorKind::Cancelled,
                VoiceErrorKind::InvalidSession,
                VoiceErrorKind::StaleChunk,
                VoiceErrorKind::SequenceGap,
                VoiceErrorKind::NoSpeech,
            ] {
                let error = voice_error_at_public_boundary(
                    VoiceError {
                        kind,
                        message: "bearer-token /Users/operator/private".to_owned(),
                        public_error: None,
                    },
                    pioneer_protocol::PublicErrorStage::Execution,
                );
                let encoded = serde_json::to_string(&error).unwrap();
                assert!(!encoded.contains("bearer-token"));
                assert!(!encoded.contains("/Users/operator/private"));
                let public = error.public_error.as_ref().unwrap();
                assert_eq!(public.stage, pioneer_protocol::PublicErrorStage::Execution);
                assert_eq!(
                    public.code,
                    if kind == VoiceErrorKind::Cancelled {
                        pioneer_protocol::PublicErrorCode::Conflict
                    } else {
                        pioneer_protocol::PublicErrorCode::InvalidInput
                    }
                );
                // Reusing an already sanitized error also does not register a failure.
                assert_eq!(
                    voice_error_at_public_boundary(
                        error.clone(),
                        pioneer_protocol::PublicErrorStage::Admission
                    ),
                    error
                );
            }
        });
        assert!(events.is_empty());
    }

    #[test]
    fn unknown_and_infrastructure_voice_failures_remain_errors() {
        use crate::public_error::test_support::*;
        for kind in [
            VoiceErrorKind::Unknown,
            VoiceErrorKind::GatewayBusy,
            VoiceErrorKind::ModelUnavailable,
            VoiceErrorKind::TranscriptionFailed,
        ] {
            let (error, events) = capture_events(|| {
                voice_error_at_public_boundary(
                    VoiceError {
                        kind,
                        message: "cancelled is only raw text here".to_owned(),
                        public_error: None,
                    },
                    pioneer_protocol::PublicErrorStage::Execution,
                )
            });
            assert_eq!(events.len(), 1);
            assert_correlated(&events[0], error.public_error.as_ref().unwrap());
        }
    }

    use crate::voice::transcription::{
        VoiceTranscriptionDiagnostics, VoiceTranscriptionNoSpeechReason, VoiceTranscriptionStrategy,
    };
    use pioneer_protocol::{
        AgentExecutionBackend, SkillId, ThreadMode, TurnCapability, TurnCapabilityKind, UserInput,
        VoiceTurnContext,
    };

    fn test_context() -> VoiceTurnContext {
        VoiceTurnContext {
            service_mode: None,
            context_authority: None,
            context_window: None,
            workspace_id: "workspace_1".to_owned(),
            thread_id: "thread_1".to_owned(),
            turn_id: "turn_1".to_owned(),
            prepared_input: vec![UserInput::LocalFile {
                path: "/tmp/prepared.txt".to_owned(),
            }],
            capabilities: vec![TurnCapability {
                id: "skill:VVVVVVVVVVVVVVVVVVVVV".to_owned(),
                kind: TurnCapabilityKind::Skill {
                    skill_id: SkillId::new("VVVVVVVVVVVVVVVVVVVVV")
                        .expect("valid voice fixture SkillId"),
                    pack_id: None,
                },
                label: Some("Demo".to_owned()),
            }],
            model: Some("model_1".to_owned()),
            model_provider: Some("provider_1".to_owned()),
            sandbox_policy: None,
            mode: Some(ThreadMode::Chat),
            execution_backend: Some(AgentExecutionBackend::ApiProvider {
                provider: "provider_1".to_owned(),
            }),
            reasoning: None,
            permission_profile: None,
            cli_runtime_options: None,
        }
    }

    fn transcript(text: &str, total_samples: usize) -> VoiceTranscript {
        VoiceTranscript {
            text: text.to_owned(),
            diagnostics: VoiceTranscriptionDiagnostics {
                sample_rate_hz: 16_000,
                total_samples,
                speech_samples: total_samples,
                segment_count: 1,
                strategy: VoiceTranscriptionStrategy::BufferedGatewaySession,
            },
        }
    }

    #[test]
    fn voice_transcript_becomes_first_turn_input_and_preserves_context() {
        let context = test_context();
        let expected_attachment = context.prepared_input[0].clone();
        let expected_capabilities = context.capabilities.clone();
        let params = voice_turn_start_params_from_transcript(
            &context,
            transcript("  create a summary  ", 16_000),
        )
        .expect("turn params");

        assert_eq!(
            params.input[0],
            UserInput::Text {
                text: "create a summary".to_owned(),
                text_elements: Vec::new(),
            }
        );
        assert_eq!(params.input[1], expected_attachment);
        assert_eq!(params.capabilities, expected_capabilities);
        assert_eq!(params.thread_id, "thread_1");
        assert_eq!(params.turn_id, "turn_1");
        assert_eq!(params.model.as_deref(), Some("model_1"));
        assert_eq!(params.model_provider.as_deref(), Some("provider_1"));
        assert_eq!(params.mode, Some(ThreadMode::Chat));
        assert_eq!(
            params.execution_backend,
            Some(AgentExecutionBackend::ApiProvider {
                provider: "provider_1".to_owned(),
            })
        );
    }

    #[test]
    fn empty_voice_transcript_is_no_speech_before_turn_params() {
        let context = test_context();

        let error = voice_turn_start_params_from_transcript(&context, transcript("  \n\t  ", 320))
            .expect_err("blank transcript should not build turn params");

        assert_eq!(
            error.reason,
            VoiceTranscriptionNoSpeechReason::EmptyTranscript
        );
        assert_eq!(error.total_samples, 320);
    }

    #[test]
    fn voice_signal_stats_reports_peak_rms_and_non_zero_samples() {
        let stats = VoiceSignalStats::from_samples(&[0.0, 0.5, -0.25, 0.0]);

        assert_eq!(stats.total_samples, 4);
        assert_eq!(stats.non_zero_samples, 2);
        assert_eq!(stats.peak, 0.5);
        assert!((stats.rms - 0.2795085).abs() < 0.000001);
    }
}
