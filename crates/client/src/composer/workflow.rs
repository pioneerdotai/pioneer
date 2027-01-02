//! Composer preparation always consumes the draft captured by the operation.

use super::{
    app_context::AppContextSend,
    capabilities::plan_composer_submission,
    skill_selection::ComposerSkillPickerProjection,
    store::{
        ComposerIntent, ComposerOperationCompletion, ComposerOperationIdentity,
        ComposerOperationKind, ComposerOperationPlan,
    },
    turn_prepare::{
        ComposerTurnPrepareTransport, PrepareComposerTurnRequest, PreparedComposerTurn,
    },
};
use crate::{
    core::{ClientCore, ClientTransitionOutcome},
    gateway::types::GatewayEndpointKind,
    platform::ClientFileSystem,
};

struct ComposerPreparationContext {
    pub workspace_id: String,
    pub turn_id: String,
    pub endpoint_kind: Option<GatewayEndpointKind>,
    pub skill_picker: ComposerSkillPickerProjection,
}

#[derive(Default)]
pub(crate) struct ComposerSendController {
    tasks: Vec<std::thread::JoinHandle<()>>,
    budgets: Vec<(ComposerOperationIdentity, crate::rpc::RequestBudget)>,
}

impl Drop for ComposerSendController {
    fn drop(&mut self) {
        for task in self.tasks.drain(..) {
            if task.thread().id() != std::thread::current().id() {
                let _ = task.join();
            }
        }
    }
}

use super::{
    model_selection as composer_model_selection,
    turn_prepare::{
        ComposerSubmitAvailabilityInput, PreparedComposerTurnSubmitContext,
        can_submit_composer_message, reduce_prepared_composer_turn_submit_success,
    },
};
use crate::{
    providers::list::{
        resolve_cli_runtime_execution_backend, runtime_id_from_cli_runtime_provider_key,
    },
    state::selectors as client_selectors,
    threads::session as thread_session,
    transport::ws::command_sender as ws_commands,
    turns::start::{now_unix_seconds, plan_turn_start_ids},
};
use pioneer_protocol::{
    AgentExecutionBackend, RuntimeSummary, ThreadComposerExecutionMode, ThreadMode,
};

struct ObservedSend<'a, T> {
    transport: &'a T,
    claimed: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl<T: crate::rpc::JsonRpcRequestTransport> crate::rpc::JsonRpcRequestTransport
    for ObservedSend<'_, T>
{
    fn send_json_rpc_request(
        &self,
        request_id: String,
        payload: String,
        response: crate::rpc::JsonRpcResponseSender,
    ) -> Result<(), String> {
        response.track_write_claim(self.claimed.clone());
        self.transport
            .send_json_rpc_request(request_id, payload, response)
    }
}

pub struct ComposerSendContext {
    pub workspace_id: Option<String>,
    pub endpoint_kind: Option<GatewayEndpointKind>,
    pub failure_message: String,
}

pub struct ComposerSendResult {
    pub thread_id: String,
    pub turn_id: String,
    pub pending_request_id: String,
    pub semantic_timeline_patch: crate::timeline::semantic::SemanticTimelineCachePatch,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComposerTurnSelection {
    pub selected_model: Option<String>,
    pub selected_provider: Option<String>,
    pub selected_mode: ThreadMode,
}

fn non_empty_string(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectedExecutionTarget {
    pub execution_backend: Option<AgentExecutionBackend>,
}

pub fn resolve_voice_turn_selection(
    inner: &ClientCore,
    thread_id: &str,
    requested_provider: Option<String>,
    requested_model: Option<String>,
    requested_mode: Option<ThreadMode>,
) -> anyhow::Result<ComposerTurnSelection> {
    let selected_mode =
        requested_mode.unwrap_or_else(composer_model_selection::default_composer_turn_mode);
    let coordinator = inner
        .thread_coordinator_snapshot(thread_id)
        .ok_or_else(|| anyhow::anyhow!("active thread must be opened before starting voice"))?;
    if selected_mode == ThreadMode::Message {
        return Ok(ComposerTurnSelection {
            selected_model: None,
            selected_provider: None,
            selected_mode,
        });
    }

    let requested_provider = non_empty_string(requested_provider);
    let requested_model = non_empty_string(requested_model);
    if selected_mode.is_media() {
        anyhow::ensure!(
            requested_provider
                .as_deref()
                .is_some_and(crate::providers::list::is_api_provider_key)
                && requested_model.is_some(),
            "Select a generation model"
        );
    }
    let requested_selection = match (requested_provider, requested_model) {
        (Some(provider), Some(model)) => Some(composer_model_selection::ComposerModelSelection {
            provider,
            model,
            selected_reasoning_effort: None,
            selected_context_window: None,
            selected_service_mode: None,
            selected_context_authority: None,
        }),
        (None, None) => None,
        _ => {
            return Err(anyhow::anyhow!(
                "model and provider must both be selected before starting voice"
            ));
        }
    };
    let resolved_selection = match requested_selection {
        Some(selection) => selection,
        None => client_selectors::resolve_composer_model_selection_from(
            Some(thread_id),
            Some(coordinator.workspace_id.as_str()),
            &inner.thread_coordinator_snapshots(),
        )
        .ok_or_else(|| {
            anyhow::anyhow!("model and provider must be selected before starting voice")
        })?,
    };
    if !coordinator.conversation.can_submit_message() {
        return Err(anyhow::anyhow!(
            "active thread is not ready to start a new voice turn"
        ));
    }

    Ok(ComposerTurnSelection {
        selected_model: Some(resolved_selection.model),
        selected_provider: Some(resolved_selection.provider),
        selected_mode,
    })
}

pub fn resolve_selected_execution_target(
    core: &ClientCore,
    workspace_id: &str,
    selected_provider: Option<&str>,
) -> anyhow::Result<SelectedExecutionTarget> {
    let Some(provider_key) = selected_provider
        .map(str::trim)
        .filter(|provider| !provider.is_empty())
    else {
        return Ok(SelectedExecutionTarget {
            execution_backend: None,
        });
    };
    let Some(_) = runtime_id_from_cli_runtime_provider_key(provider_key) else {
        return Ok(SelectedExecutionTarget {
            execution_backend: None,
        });
    };

    let _startup_readiness = pioneer_observability::turn_startup::current_stage(
        pioneer_observability::turn_startup::Stage::ReadinessWait,
    );
    let runtimes = core.read_provider_runtimes(workspace_id, true)?.runtimes;

    selected_execution_target_from_runtimes(Some(provider_key), runtimes.as_slice())
}

fn resolve_selected_execution_target_with_budget(
    core: &ClientCore,
    workspace_id: &str,
    selected_provider: Option<&str>,
    budget: &crate::rpc::RequestBudget,
) -> anyhow::Result<SelectedExecutionTarget> {
    budget.check()?;
    let Some(provider) = selected_provider
        .map(str::trim)
        .filter(|provider| runtime_id_from_cli_runtime_provider_key(provider).is_some())
    else {
        return Ok(SelectedExecutionTarget {
            execution_backend: None,
        });
    };
    let _startup_readiness = pioneer_observability::turn_startup::current_stage(
        pioneer_observability::turn_startup::Stage::ReadinessWait,
    );
    let runtimes = core.read_provider_runtimes_with_budget(workspace_id, false, budget)?;
    selected_execution_target_from_runtimes(Some(provider), &runtimes.runtimes)
}

pub fn selected_execution_target_from_runtimes(
    selected_provider: Option<&str>,
    runtimes: &[RuntimeSummary],
) -> anyhow::Result<SelectedExecutionTarget> {
    let Some(provider_key) = selected_provider
        .map(str::trim)
        .filter(|provider| !provider.is_empty())
    else {
        return Ok(SelectedExecutionTarget {
            execution_backend: None,
        });
    };
    let Some(_) = runtime_id_from_cli_runtime_provider_key(provider_key) else {
        return Ok(SelectedExecutionTarget {
            execution_backend: None,
        });
    };

    let execution_backend = resolve_cli_runtime_execution_backend(Some(provider_key), runtimes)
        .map_err(anyhow::Error::msg)?;
    Ok(SelectedExecutionTarget { execution_backend })
}

pub fn resolve_turn_selection(
    inner: &ClientCore,
    thread_id: &str,
    requested_provider: Option<String>,
    requested_model: Option<String>,
    requested_mode: Option<ThreadMode>,
    text: &str,
    has_attachments: bool,
    has_capabilities: bool,
) -> anyhow::Result<ComposerTurnSelection> {
    let selected_mode =
        requested_mode.unwrap_or_else(composer_model_selection::default_composer_turn_mode);
    let coordinator = inner
        .thread_coordinator_snapshot(thread_id)
        .ok_or_else(|| anyhow::anyhow!("active thread must be opened before starting turn"))?;

    if selected_mode == ThreadMode::Message {
        if !can_submit_composer_message(ComposerSubmitAvailabilityInput {
            gateway_connected: true,
            upload_in_progress: false,
            has_active_thread: true,
            selected_mode,
            has_complete_model_selection: true,
            // Message is an instant-completed Turn and never claims the
            // foreground execution slot held by Chat/Agent.
            conversation_can_submit: true,
            text,
            has_attachments,
            has_capabilities,
        }) {
            return Err(anyhow::anyhow!(
                "active thread is not ready to start a new turn"
            ));
        }

        return Ok(ComposerTurnSelection {
            selected_model: None,
            selected_provider: None,
            selected_mode,
        });
    }

    let requested_provider = non_empty_string(requested_provider);
    let requested_model = non_empty_string(requested_model);
    if selected_mode.is_media() {
        anyhow::ensure!(
            requested_provider
                .as_deref()
                .is_some_and(crate::providers::list::is_api_provider_key)
                && requested_model.is_some(),
            "Select a generation model"
        );
    }
    let requested_selection = match (requested_provider, requested_model) {
        (Some(provider), Some(model)) => Some(composer_model_selection::ComposerModelSelection {
            provider,
            model,
            selected_reasoning_effort: None,
            selected_context_window: None,
            selected_service_mode: None,
            selected_context_authority: None,
        }),
        (None, None) => None,
        _ => {
            return Err(anyhow::anyhow!(
                "model and provider must both be selected before starting turn"
            ));
        }
    };
    let resolved_selection = match requested_selection {
        Some(selection) => selection,
        None => client_selectors::resolve_composer_model_selection_from(
            Some(thread_id),
            Some(coordinator.workspace_id.as_str()),
            &inner.thread_coordinator_snapshots(),
        )
        .ok_or_else(|| {
            anyhow::anyhow!("model and provider must be selected before starting turn")
        })?,
    };
    if !can_submit_composer_message(ComposerSubmitAvailabilityInput {
        gateway_connected: true,
        upload_in_progress: false,
        has_active_thread: true,
        selected_mode,
        has_complete_model_selection: true,
        conversation_can_submit: coordinator.conversation.can_submit_message(),
        text,
        has_attachments,
        has_capabilities,
    }) {
        return Err(anyhow::anyhow!(
            "active thread is not ready to start a new turn"
        ));
    }

    Ok(ComposerTurnSelection {
        selected_model: Some(resolved_selection.model),
        selected_provider: Some(resolved_selection.provider),
        selected_mode,
    })
}

/// Derive a finite operation allowance from the existing serial work: five
/// ordinary RPCs (session, subscription, runtime, capabilities, dispatch), then
/// upload start/finish and 30s ACKs for the existing 256 KiB recommended chunks.
/// The current gateway's artifact capability/start responses both prescribe
/// 256 KiB chunks (1 MiB maximum). A different negotiated chunk size still uses
/// this single fixed deadline; successful stages never extend it. The existing
/// per-call caps and gateway upload TTL remain authoritative.
fn composer_send_timeout<F: ClientFileSystem + ?Sized>(
    plan: &ComposerOperationPlan,
    file_system: &F,
) -> std::time::Duration {
    let mut timeout = crate::rpc::COMPOSER_ADMISSION_TIMEOUT;
    for attachment in &plan.draft.domain.attachments {
        if matches!(
            attachment.upload_state,
            super::attachments::ComposerAttachmentUploadState::Uploaded { .. }
        ) {
            continue;
        }
        let path = crate::platform::ClientPath::new(attachment.path.clone());
        // Estimation must not validate local paths before the existing endpoint
        // upload policy decides whether they need reading. An unavailable stat
        // gets the current gateway's maximum-file allowance; preparation still
        // owns validation and reports filesystem errors when an upload is needed.
        let size = file_system
            .metadata(&path)
            .map(|metadata| metadata.len)
            .unwrap_or(50 * 1024 * 1024);
        let chunks = size.div_ceil(256 * 1024).max(1);
        timeout = timeout.saturating_add(crate::rpc::RPC_REQUEST_TIMEOUT.saturating_mul(2));
        timeout = timeout.saturating_add(
            std::time::Duration::from_secs(30)
                .saturating_mul(u32::try_from(chunks).unwrap_or(u32::MAX)),
        );
    }
    timeout
}

impl ClientCore {
    fn register_composer_send_budget(
        &self,
        identity: &ComposerOperationIdentity,
        budget: crate::rpc::RequestBudget,
    ) -> anyhow::Result<()> {
        // Same order as publication: draft owner -> send controller. Cancellation
        // cannot publish between validation and installation of the budget.
        let store = self.composer_store.lock().expect("composer store poisoned");
        anyhow::ensure!(
            !self.is_stopped()
                && store
                    .drafts
                    .get(&identity.thread_id)
                    .is_some_and(|draft| draft.draft_id() == identity.draft_id
                        && draft
                            .operation()
                            .is_some_and(|op| op.identity == *identity && op.pending())),
            "Composer send cancelled"
        );
        let mut sends = self
            .composer_sends
            .lock()
            .expect("composer send controller poisoned");
        anyhow::ensure!(
            !sends.budgets.iter().any(|(id, _)| id == identity),
            "Composer send already submitted"
        );
        sends.budgets.push((identity.clone(), budget));
        Ok(())
    }

    pub(crate) fn reconcile_composer_send_budget(
        &self,
        thread_id: &str,
        publication: Option<&super::store::ComposerPublication>,
    ) {
        let mut sends = self
            .composer_sends
            .lock()
            .expect("composer send controller poisoned");
        sends.budgets.retain(|(id, budget)| {
            let current = id.thread_id != thread_id
                || publication.is_some_and(|publication| {
                    id.draft_id == publication.draft_id()
                        && publication
                            .operation()
                            .is_some_and(|op| op.identity == *id && op.pending())
                });
            if !current {
                budget.cancel();
            }
            current
        });
        drop(sends);
        self.notify_send_readiness();
    }

    pub(crate) fn cancel_composer_send_budgets(&self) {
        let budgets = std::mem::take(
            &mut self
                .composer_sends
                .lock()
                .expect("composer send controller poisoned")
                .budgets,
        );
        for (_, budget) in budgets {
            budget.cancel();
        }
        self.notify_send_readiness();
    }

    fn retire_composer_send_budget(&self, identity: &ComposerOperationIdentity) {
        let mut sends = self
            .composer_sends
            .lock()
            .expect("composer send controller poisoned");
        sends.budgets.retain(|(id, budget)| {
            if id == identity {
                budget.cancel();
                false
            } else {
                true
            }
        });
        drop(sends);
        self.notify_send_readiness();
    }

    pub(super) fn wait_composer_session_refresh(
        &self,
        identity: &ComposerOperationIdentity,
        budget: &crate::rpc::RequestBudget,
    ) -> anyhow::Result<()> {
        let _startup_wait = pioneer_observability::turn_startup::stage(
            &identity.startup_observation_key(),
            pioneer_observability::turn_startup::Stage::ClientSessionWait,
        );
        budget.notify_on_cancel(&self.send_readiness);
        loop {
            let sequence = self.send_readiness_sequence();
            budget.check()?;
            anyhow::ensure!(
                self.composer_operation_plan(identity).is_some(),
                "Composer operation cancelled"
            );
            if !self.gateway_refresh_in_flight() {
                return Ok(());
            }
            self.wait_send_readiness(sequence, budget.deadline())?;
        }
    }

    pub fn submit_composer_send<F: ClientFileSystem + ?Sized>(
        self: &std::sync::Arc<Self>,
        identity: ComposerOperationIdentity,
        file_system: &F,
        context: ComposerSendContext,
    ) -> anyhow::Result<ComposerSendResult> {
        self.submit_composer_send_with_app_context(identity, file_system, context, None)
    }

    pub fn submit_composer_send_with_app_context<F: ClientFileSystem + ?Sized>(
        self: &std::sync::Arc<Self>,
        identity: ComposerOperationIdentity,
        file_system: &F,
        context: ComposerSendContext,
        app_context: Option<AppContextSend>,
    ) -> anyhow::Result<ComposerSendResult> {
        anyhow::ensure!(
            self.composer_intent(ComposerIntent::PrepareOperation {
                identity: identity.clone()
            })
            .outcome()
                == ClientTransitionOutcome::Changed,
            "Composer send cancelled or already submitted"
        );
        pioneer_observability::turn_startup::client_preparing(&identity.startup_observation_key());
        let _startup_prepare = pioneer_observability::turn_startup::stage(
            &identity.startup_observation_key(),
            pioneer_observability::turn_startup::Stage::ClientPrepare,
        );
        let result = pioneer_observability::turn_startup::scope_sync(
            Some(identity.startup_observation_key()),
            || {
                let plan = self
                    .composer_operation_plan(&identity)
                    .ok_or_else(|| anyhow::anyhow!("Composer send cancelled"))?;
                self.require_composer_model(&plan)?;
                let timeout = composer_send_timeout(&plan, file_system);
                let deadline = std::time::Instant::now()
                    .checked_add(timeout)
                    .ok_or_else(|| anyhow::anyhow!("Composer Send allowance exceeded"))?;
                let budget = crate::rpc::RequestBudget::new(deadline);
                self.register_composer_send_budget(&identity, budget.clone())?;
                self.wait_composer_session_refresh(&identity, &budget)?;
                self.prepare_and_send_composer(
                    identity.clone(),
                    file_system,
                    context,
                    &budget,
                    app_context,
                )
            },
        );
        if let Err(error) = &result {
            pioneer_observability::turn_startup::finish(
                &identity.startup_observation_key(),
                pioneer_observability::turn_startup::Outcome::Failed,
            );
            self.complete_composer_operation(
                identity.clone(),
                ComposerOperationCompletion::Failed {
                    message: format!("{error:#}"),
                },
            );
            self.retire_composer_send_budget(&identity);
        }
        result
    }

    fn prepare_and_send_composer<F: ClientFileSystem + ?Sized>(
        self: &std::sync::Arc<Self>,
        operation: ComposerOperationIdentity,
        file_system: &F,
        context: ComposerSendContext,
        budget: &crate::rpc::RequestBudget,
        app_context: Option<AppContextSend>,
    ) -> anyhow::Result<ComposerSendResult> {
        let ComposerSendContext {
            workspace_id: requested_workspace_id,
            endpoint_kind,
            failure_message,
        } = context;
        let skill_picker =
            self.composer_catalog_skill_picker(&operation.thread_id, operation.draft_id, "");
        let plan = self
            .composer_operation_plan(&operation)
            .filter(|plan| plan.kind == ComposerOperationKind::Send)
            .ok_or_else(|| anyhow::anyhow!("Composer send cancelled"))?;
        let thread_id = Some(operation.target_thread_id().to_owned());
        let skill_picker = plan.captured_skills.unwrap_or(skill_picker);
        let text = plan.draft.text;
        let mut domain = plan.draft.domain;
        if let Some(destination) = &plan.destination {
            anyhow::ensure!(
                domain.selected_mode.uses_text_model()
                    && !text.trim().is_empty()
                    && app_context.is_none()
                    && domain.attachments.is_empty()
                    && (domain.selected_mode == ThreadMode::Agent
                        || (domain.capabilities.is_empty() && domain.skill_selections.is_empty()))
                    && domain.selected_mentions.is_empty()
                    && !domain.has_workflow_target(),
                "Unsupported content for the selected gateway"
            );
            domain.selected_model = Some(destination.model.clone());
            domain.selected_provider = Some(destination.provider.clone());
            domain.selected_reasoning_effort = destination.effort.clone();
            domain.selected_context_window = None;
            domain.selected_service_mode = None;
            domain.selected_context_authority = None;
        }
        // Resolve the destination from the captured draft before selecting a
        // provider, constructing a TurnStart, or publishing optimistic history.
        // An expired or missing target must never fall back to a normal send.
        if let Some(request_id) = domain.workflow_answer() {
            anyhow::ensure!(
                app_context.is_none()
                    && domain.attachments.len() <= 32
                    && (!text.trim().is_empty() || !domain.attachments.is_empty()),
                "Invalid workflow reply"
            );
            let thread = operation.target_thread_id().to_owned();
            let (request, generation) = self
                .pending_request_for_action(&thread, request_id)
                .ok_or_else(|| anyhow::anyhow!("Workflow message closed"))?;
            anyhow::ensure!(
                self.can_respond_to_approval(&thread, &request)
                    && requested_workspace_id
                        .as_ref()
                        .is_none_or(|id| id == &request.workspace_id)
                    && request.workflow_message().is_some(),
                "Workflow message unavailable"
            );
            let question = request.workflow_message().expect("checked above");
            anyhow::ensure!(
                question["messageVersion"].as_u64()
                    == domain
                        .reply_target
                        .as_ref()
                        .and_then(|t| t.workflow_message_version),
                "Workflow message changed. Review it and choose Answer again."
            );
            let workspace_id = request.workspace_id.clone();
            let connection = self.ensure_thread_subscription(&thread, &workspace_id, budget)?;
            let transport = budget.bind(connection.clone());
            let prepared = self.prepare_composer_send(
                &operation,
                &transport,
                file_system,
                ComposerPreparationContext {
                    workspace_id: workspace_id.clone(),
                    // A unique upload namespace only. No turn ID is attached to these files.
                    turn_id: plan_turn_start_ids().turn_id,
                    endpoint_kind: None,
                    skill_picker,
                },
            )?;
            let mut files = Vec::new();
            for attachment in &prepared.attachments {
                let file = attachment
                    .artifact
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Missing uploaded artifact"))?;
                let version = file
                    .version_id
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Unversioned artifact"))?;
                files.push(serde_json::json!({"artifactId":file.artifact_id,"versionId":version}));
            }
            budget.check()?;
            anyhow::ensure!(
                connection.is_current()
                    && self.composer_operation_plan(&operation).is_some()
                    && self
                        .pending_request_for_action(&thread, request_id)
                        .is_some_and(|(current, g)| g == generation
                            && current == request
                            && self.can_respond_to_approval(&thread, &current)),
                "Workflow message changed"
            );
            ws_commands::cli_runtime_request_respond(
                &transport,
                pioneer_protocol::CLIRuntimeRequestRespondParams {
                    workspace_id: workspace_id.clone(),
                    runtime_id: pioneer_protocol::constants::runtime_ids::WORKFLOW.into(),
                    request_id: request_id.to_owned(),
                    resolution: pioneer_protocol::CLIRuntimeRequestResolution::Answered {
                        response: Some(serde_json::json!({
                            "suspensionId":question["id"],"messageVersion":question["messageVersion"],"decision":"message","text":text,"attachments":files
                        })),
                    },
                },
            )?;
            self.complete_composer_operation(operation.clone(), ComposerOperationCompletion::Sent);
            self.retire_composer_send_budget(&operation);
            return Ok(ComposerSendResult {
                turn_id: request.turn_id.unwrap_or_default(),
                pending_request_id: request_id.to_owned(),
                semantic_timeline_patch: crate::timeline::semantic::SemanticTimelineCachePatch {
                    workspace_id,
                    thread_id: thread.clone(),
                    ..Default::default()
                },
                thread_id: thread,
            });
        }
        let mut speech_voice = domain.selected_speech_voice.clone();
        if domain.selected_mode == ThreadMode::Speech {
            anyhow::ensure!(
                !text.trim().is_empty() && domain.attachments.is_empty() && app_context.is_none(),
                "Enter only the text to read aloud."
            );
        }
        if domain.selected_mode.is_media() {
            anyhow::ensure!(
                domain.selected_mode != ThreadMode::Video || !text.trim().is_empty(),
                "Describe the video to generate."
            );
            anyhow::ensure!(
                !domain.has_unsupported_attachments() && app_context.is_none(),
                "Media generation accepts only source images and text."
            );
            if let Some(snapshot) = self.composer_snapshot(&operation.thread_id)
                && snapshot.draft_id() == operation.draft_id
                && let Some(display) = snapshot.model_display()
                && Some(&display.key.provider) == domain.selected_provider.as_ref()
                && Some(&display.key.model) == domain.selected_model.as_ref()
            {
                if domain.selected_mode == ThreadMode::Speech {
                    if speech_voice.is_none() {
                        speech_voice = display.speech_voices.first().cloned();
                    }
                    if let Some(voice) = &speech_voice {
                        anyhow::ensure!(
                            display.speech_voices.is_empty()
                                || display.speech_voices.contains(voice),
                            "Choose an available voice."
                        );
                    }
                } else if let Some(inputs) = &display.image_inputs {
                    inputs
                        .validate_image_inputs(!text.trim().is_empty(), domain.attachments.len())
                        .map_err(anyhow::Error::msg)?;
                }
            }
        }
        let selected_model = domain.selected_model;
        let selected_provider = domain.selected_provider;
        let selected_service_mode = domain.selected_service_mode;
        let selected_context_authority = domain.selected_context_authority;
        let selected_context_window = domain.selected_context_window;
        let selected_reasoning_effort = domain.selected_reasoning_effort;
        let selected_mode = Some(domain.selected_mode);
        let reply_to_turn_id = domain
            .reply_target
            .filter(|target| target.workflow_quote.is_none())
            .map(|target| target.turn_id);
        let mentioned_principal_ids = domain
            .selected_mentions
            .iter()
            .map(|mention| mention.principal_id.clone())
            .collect();
        let permission_mode = domain.selected_permission_mode;
        let attachments = domain.attachments;
        let capabilities = domain.capabilities;
        let skill_selections = domain.skill_selections;

        let message_requested = selected_mode == Some(ThreadMode::Message);
        let message_has_execution_overrides = message_requested
            && [
                selected_model.as_deref(),
                selected_provider.as_deref(),
                selected_reasoning_effort.as_deref(),
            ]
            .into_iter()
            .flatten()
            .any(|value| !value.trim().is_empty());
        if message_has_execution_overrides {
            return Err(anyhow::anyhow!(
                "Message does not accept model, provider, or reasoning overrides"
            ));
        }
        if message_requested && (!capabilities.is_empty() || !skill_selections.is_empty()) {
            return Err(anyhow::anyhow!(
                "Message does not accept execution capabilities"
            ));
        }

        let thread_id = thread_session::require_thread_id(thread_id, "sending text")
            .map_err(anyhow::Error::msg)?;
        let ids = plan_turn_start_ids();
        let turn_id = ids.turn_id;
        pioneer_observability::turn_startup::bind(&operation.startup_observation_key(), &turn_id);
        let pending_request_id = ids.pending_request_id;
        let (workspace_id, composer_execution_mode) = {
            let inner = self;
            let coordinator = inner
                .thread_coordinator_snapshot(thread_id.as_str())
                .ok_or_else(|| {
                    anyhow::anyhow!("active thread must be opened before starting turn")
                })?;
            (
                coordinator.workspace_id.clone(),
                coordinator
                    .thread()
                    .map(|thread| thread.origin_kind.composer_execution_mode())
                    .unwrap_or(ThreadComposerExecutionMode::ForegroundTurn),
            )
        };
        if let Some(coordinator) = self.thread_coordinator_snapshot(thread_id.as_str()) {
            if let Some(thread) = coordinator.thread() {
                pioneer_observability::turn_startup::thread_role(
                    &turn_id,
                    thread.origin_kind == pioneer_protocol::ThreadOriginKind::TaskRun,
                );
            }
        }
        if composer_execution_mode == ThreadComposerExecutionMode::DetachedTask {
            pioneer_observability::turn_startup::delegated(&turn_id);
        }
        if let Some(requested_workspace_id) = requested_workspace_id.as_deref() {
            if requested_workspace_id != workspace_id {
                return Err(anyhow::anyhow!(
                    "active thread workspace `{workspace_id}` does not match composer workspace `{requested_workspace_id}`"
                ));
            }
        }

        // Carry exactly the socket that acknowledged the subscription through
        // preparation and dispatch; token renewal on that socket retains it.
        let connection = self.ensure_thread_subscription(&thread_id, &workspace_id, budget)?;
        let transport = budget.bind(connection.clone());

        let selection = {
            let inner = self;
            resolve_turn_selection(
                inner,
                thread_id.as_str(),
                selected_provider,
                selected_model,
                selected_mode,
                text.as_str(),
                !attachments.is_empty(),
                !capabilities.is_empty() || !skill_selections.is_empty(),
            )?
        };
        let is_message = selection.selected_mode == ThreadMode::Message;
        let execution_target = if is_message || plan.destination.is_some() {
            SelectedExecutionTarget {
                execution_backend: None,
            }
        } else {
            resolve_selected_execution_target_with_budget(
                self,
                workspace_id.as_str(),
                selection.selected_provider.as_deref(),
                budget,
            )?
        };
        let cli_runtime_selected = execution_target.execution_backend.is_some();
        let submission = plan_composer_submission(
            selection.selected_provider.as_deref(),
            text.as_str(),
            !attachments.is_empty(),
            capabilities.as_slice(),
        );
        if !submission.has_composer_payload && skill_selections.is_empty() {
            return Err(anyhow::anyhow!(
                "message content is required before starting turn"
            ));
        }
        let mut prepared = self.prepare_composer_send(
            &operation,
            &transport,
            file_system,
            ComposerPreparationContext {
                workspace_id: workspace_id.clone(),
                turn_id: turn_id.clone(),
                endpoint_kind,
                skill_picker,
            },
        )?;
        if domain.selected_mode == ThreadMode::Speech
            && let Some(voice) = speech_voice
        {
            prepared
                .input
                .push(pioneer_protocol::UserInput::SpeechVoice { voice });
        }
        if let Some(app_context) = &app_context {
            app_context.attach_to_turn(
                &operation,
                &workspace_id,
                selection.selected_mode,
                &mut prepared,
            )?;
        }
        let turn_model_provider = if is_message || cli_runtime_selected {
            None
        } else {
            selection.selected_provider.clone()
        };
        let submit_reduction = reduce_prepared_composer_turn_submit_success(
            PreparedComposerTurnSubmitContext {
                thread_id: thread_id.clone(),
                turn_id: turn_id.clone(),
                pending_request_id: pending_request_id.clone(),
                composer_execution_mode,
                selected_model: selection.selected_model,
                selected_provider: selection.selected_provider,
                turn_model_provider,
                selected_mode: Some(selection.selected_mode),
                reply_to_turn_id,
                mentioned_principal_ids,
                permission_mode,
                execution_backend: execution_target.execution_backend,
                selected_reasoning_effort,
                selected_context_window,
                selected_service_mode,
                selected_context_authority,
                cli_runtime_options: None,
                updated_at_unix: now_unix_seconds(),
            },
            prepared,
        );
        budget.check()?;
        anyhow::ensure!(
            connection.is_current(),
            "Thread subscription transport retired"
        );
        // Once the first turn crosses the admission gate, closing its editor
        // must not cancel the response needed to distinguish acceptance from abandonment.
        let transport = if self.surface_draft_admission(&thread_id).is_some() {
            crate::rpc::RequestBudget::new(budget.deadline()).bind(connection)
        } else {
            transport
        };
        let semantic_timeline_patch = self.send_prepared_composer_turn_using(
            operation,
            workspace_id,
            submit_reduction,
            failure_message,
            transport,
            app_context,
        )?;

        Ok(ComposerSendResult {
            thread_id,
            turn_id,
            pending_request_id,
            semantic_timeline_patch,
        })
    }

    fn send_prepared_composer_turn_using<
        T: crate::rpc::JsonRpcRequestTransport + Send + 'static,
    >(
        self: &std::sync::Arc<Self>,
        identity: ComposerOperationIdentity,
        workspace_id: String,
        reduction: super::turn_prepare::PreparedComposerTurnSubmitReduction,
        failure_message: String,
        sender: T,
        app_context: Option<AppContextSend>,
    ) -> anyhow::Result<crate::timeline::semantic::SemanticTimelineCachePatch> {
        let plan = self
            .composer_operation_plan(&identity)
            .ok_or_else(|| anyhow::anyhow!("Composer send cancelled"))?;
        let destination = plan.destination;
        let installations = plan.installations;
        let patch = self
            .commit_composer_send(&identity, &workspace_id, &reduction)
            .ok_or_else(|| anyhow::anyhow!("Composer send cancelled or already submitted"))?;
        let token = self
            .thread_operation_token(identity.target_thread_id())
            .ok_or_else(|| anyhow::anyhow!("Thread send cancelled"))?;
        let weak = std::sync::Arc::downgrade(self);
        let attempt_epoch = self.provider_runtime_epoch();
        let failed_identity = identity.clone();
        let failed_message = failure_message.clone();
        let failed_context = reduction.send_context.clone();
        let failed_token = self.thread_operation_token(identity.target_thread_id());
        let task = std::thread::Builder::new()
            .name("client-composer-send".into())
            .spawn(move || {
                let admission = weak
                    .upgrade()
                    .and_then(|core| core.surface_draft_admission(identity.target_thread_id()));
                let linked =
                    destination.is_some() || identity.target_thread_id().starts_with("linked/");
                let _admission = admission
                    .as_ref()
                    .map(|admission| admission.lock().expect("surface draft admission poisoned"));
                let current = || {
                    weak.upgrade().is_some_and(|core| {
                        !core.surface_draft_abandoned(identity.target_thread_id())
                            && core.composer_operation_plan(&identity).is_some()
                    })
                };
                let result = (|| {
                    if !current() {
                        return Err(anyhow::anyhow!("Composer send cancelled"));
                    }
                    let turn_id = reduction.send_context.turn_id.clone();
                    let params = crate::turns::start::turn_start_params_from_plan(
                        reduction.turn_start_params_plan,
                    );
                    let observed = ObservedSend {
                        transport: &sender,
                        claimed: Default::default(),
                    };
                    let result = if let Some(destination) = destination {
                        ws_commands::linked_composer_start(
                            &observed,
                            pioneer_protocol::linked_tasks::LinkedComposerStart {
                                resources: pioneer_protocol::linked_tasks::ResourceRequest {
                                    installations,
                                    ..Default::default()
                                },
                                turn: params,
                                target: destination.target,
                                identity: destination.identity,
                            },
                        )
                    } else {
                        ws_commands::turn_start(&observed, params)
                    };
                    let result = result.and_then(|response| {
                        anyhow::ensure!(
                            response.turn.id == turn_id,
                            "Mismatched turn acknowledgement"
                        );
                        Ok(response)
                    });
                    match &result {
                        Ok(_) => {
                            if let Some(context) = app_context {
                                context.accepted();
                            }
                        }
                        Err(error) => {
                            let error = crate::rpc::json_rpc_response_error(error);
                            let not_committed =
                                !observed.claimed.load(std::sync::atomic::Ordering::Acquire)
                                    || error
                                        .and_then(crate::rpc::JsonRpcResponseError::machine_code)
                                        .is_some_and(|code| {
                                            matches!(
                                                code,
                                                "turn_start_not_dispatched"
                                                    | "turn_start_not_committed"
                                            )
                                        });
                            if !not_committed
                                && (linked || app_context.is_some() || error.is_none())
                            {
                                // Exact read outlives the composer and uses the same request
                                // connection. A missing row after a lost reply is inconclusive.
                                let evidence = weak.upgrade().and_then(|core| {
                                    core.composer_turn_receipt(
                                        &workspace_id,
                                        identity.target_thread_id(),
                                        &turn_id,
                                        attempt_epoch,
                                    )
                                });
                                match evidence {
                                    Some(response) => {
                                        if let Some(context) = app_context {
                                            context.accepted();
                                        }
                                        return Ok(response);
                                    }
                                    None => {
                                        if let Some(context) = app_context {
                                            context.unconfirmed(turn_id);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    result
                })();
                let Some(core) = weak.upgrade() else {
                    return;
                };
                let reduction = match result {
                    Ok(response) => crate::turns::start::reduce_turn_start_send_success(
                        reduction.send_context,
                        response,
                    ),
                    Err(_) => crate::turns::start::reduce_turn_start_send_failure(
                        reduction.send_context,
                        failure_message.clone(),
                    ),
                };
                let accepted = matches!(
                    reduction,
                    crate::turns::start::TurnStartSendReduction::Accepted { .. }
                );
                if core.apply_thread_start_send_result(token, reduction) {
                    core.complete_composer_operation(
                        identity.clone(),
                        if accepted {
                            ComposerOperationCompletion::Sent
                        } else {
                            ComposerOperationCompletion::Failed {
                                message: failure_message,
                            }
                        },
                    );
                    // The peer can commit before the initial acknowledgement
                    // or while the first send is promoting a runtime draft.
                    if accepted && linked {
                        core.refresh_thread_timeline(identity.target_thread_id());
                    }
                }
                core.retire_composer_send_budget(&identity);
            });
        match task {
            Ok(task) => {
                let mut owner = self
                    .composer_sends
                    .lock()
                    .expect("composer send controller poisoned");
                let mut pending = Vec::new();
                for previous in owner.tasks.drain(..) {
                    if previous.is_finished() {
                        let _ = previous.join();
                    } else {
                        pending.push(previous);
                    }
                }
                pending.push(task);
                owner.tasks = pending;
                Ok(patch)
            }
            Err(error) => {
                if let Some(token) = failed_token {
                    self.apply_thread_start_send_result(
                        token,
                        crate::turns::start::reduce_turn_start_send_failure(
                            failed_context,
                            failed_message.clone(),
                        ),
                    );
                }
                self.complete_composer_operation(
                    failed_identity,
                    ComposerOperationCompletion::Failed {
                        message: failed_message,
                    },
                );
                Err(error.into())
            }
        }
    }

    // BeginOperation captures a draft. Check the selected route again at the
    // submission boundary, before uploads, voice capture or network requests.
    pub(super) fn require_composer_model(
        &self,
        plan: &ComposerOperationPlan,
    ) -> anyhow::Result<()> {
        let domain = &plan.draft.domain;
        if !domain.mode_policy().uses_model || domain.workflow_answer().is_some() {
            return Ok(());
        }
        let coordinator = self.thread_coordinator_snapshot(super::store::composer_target_thread(
            &plan.identity.thread_id,
        ));
        let ticket = self.current_auth_ticket();
        anyhow::ensure!(
            self.composer_snapshot(&plan.identity.thread_id)
                .is_some_and(|current| {
                    current.draft_id() == plan.identity.draft_id
                        && current
                            .operation()
                            .is_some_and(|op| op.identity == plan.identity && op.pending())
                        && current.domain().selected_mode == domain.selected_mode
                        && current.domain().selected_provider == domain.selected_provider
                        && current.domain().selected_model == domain.selected_model
                        && current.domain().selected_reasoning_effort
                            == domain.selected_reasoning_effort
                        && current
                            .targets
                            .saved
                            .as_ref()
                            .and_then(|s| s.destination.as_ref())
                            == plan.destination.as_ref()
                        && (if current.targets.saved.is_some() {
                            current.targets.discovery_ticket == Some(ticket)
                        } else if current.model_display_is_optional() {
                            ticket.1.is_some()
                                && current.selected_permission_mode_allowed()
                                && plan.authorization_fingerprint.is_some()
                                && plan.model_scope.as_ref().is_some_and(|(auth, workspace)| {
                                    *auth == ticket
                                        && coordinator
                                            .as_ref()
                                            .is_some_and(|c| &c.workspace_id == workspace)
                                })
                                && current.authorization_fingerprint()
                                    == plan.authorization_fingerprint.as_deref()
                        } else {
                            current.model_display().is_some_and(|display| {
                                display.auth_ticket == ticket
                                    && coordinator
                                        .as_ref()
                                        .is_some_and(|c| c.workspace_id == display.key.workspace_id)
                            })
                        })
                        && current.model_ready_for_submission()
                }),
            "Selected model is not ready"
        );
        Ok(())
    }

    pub fn composer_operation_plan(
        &self,
        identity: &ComposerOperationIdentity,
    ) -> Option<ComposerOperationPlan> {
        if self.is_stopped() {
            return None;
        }
        let publication = self.composer_snapshot(&identity.thread_id)?;
        let operation = publication.operation()?;
        (publication.draft_id() == identity.draft_id
            && operation.identity == *identity
            && operation.pending())
        .then(|| operation.plan.clone())
        .flatten()
    }

    pub fn complete_composer_operation(
        &self,
        identity: ComposerOperationIdentity,
        completion: ComposerOperationCompletion,
    ) -> bool {
        self.composer_intent(ComposerIntent::CompleteOperation {
            identity,
            completion,
        })
        .outcome()
            == ClientTransitionOutcome::Changed
    }

    pub fn prepare_composer_voice<F: ClientFileSystem + ?Sized>(
        &self,
        identity: &ComposerOperationIdentity,
        file_system: &F,
        endpoint_kind: Option<GatewayEndpointKind>,
    ) -> anyhow::Result<super::turn_prepare::PreparedVoiceComposerSnapshot> {
        let skill_picker =
            self.composer_catalog_skill_picker(&identity.thread_id, identity.draft_id, "");
        let plan = self
            .composer_operation_plan(identity)
            .filter(|plan| plan.kind == ComposerOperationKind::Voice)
            .ok_or_else(|| anyhow::anyhow!("Composer voice operation cancelled"))?;
        anyhow::ensure!(
            self.composer_intent(ComposerIntent::PrepareOperation {
                identity: identity.clone()
            })
            .outcome()
                == ClientTransitionOutcome::Changed,
            "Composer voice operation already prepared"
        );
        let result = (|| {
            self.require_composer_model(&plan)?;
            let context = plan
                .voice_start
                .ok_or_else(|| anyhow::anyhow!("Voice requires an opened thread"))?;
            let fingerprint = plan
                .authorization_fingerprint
                .ok_or_else(|| anyhow::anyhow!("Voice authorization context unavailable"))?;
            anyhow::ensure!(
                self.composer_snapshot(&identity.thread_id)
                    .is_some_and(|p| p.authorization_fingerprint() == Some(fingerprint.as_str())),
                "Voice draft policy changed"
            );
            anyhow::ensure!(
                self.thread_coordinator_snapshot(super::store::composer_target_thread(
                    &identity.thread_id
                ))
                .is_some_and(|thread| thread.workspace_id == context.workspace_id),
                "Voice thread scope changed"
            );
            let domain = plan.draft.domain;
            let selection = resolve_voice_turn_selection(
                self,
                identity.target_thread_id(),
                domain.selected_provider,
                domain.selected_model,
                Some(domain.selected_mode),
            )?;
            let message_mode = selection.selected_mode == ThreadMode::Message;
            let execution_backend = if message_mode {
                None
            } else {
                resolve_selected_execution_target(
                    self,
                    &context.workspace_id,
                    selection.selected_provider.as_deref(),
                )?
                .execution_backend
            };
            let capabilities = if selection.selected_mode != ThreadMode::Agent {
                vec![]
            } else {
                plan_composer_submission(
                    selection.selected_provider.as_deref(),
                    "",
                    !domain.attachments.is_empty(),
                    &domain.capabilities,
                )
                .capabilities
            };
            let turn_model_provider = if execution_backend.is_some() {
                None
            } else {
                selection.selected_provider.clone()
            };
            anyhow::ensure!(
                self.composer_intent(ComposerIntent::UploadOperation {
                    identity: identity.clone()
                })
                .outcome()
                    == ClientTransitionOutcome::Changed,
                "Composer voice operation cancelled"
            );
            let sender = self.transport_runtime().ws_command_sender();
            let transport = ComposerUploadTransport {
                core: self,
                identity,
                transport: &sender,
            };
            let prepared = super::turn_prepare::prepare_voice_composer_snapshot(
                &transport,
                file_system,
                super::turn_prepare::PrepareVoiceComposerSnapshotRequest {
                    authorization_fingerprint: fingerprint,
                    workspace_id: context.workspace_id,
                    thread_id: context.thread_id,
                    turn_id: context.turn_id,
                    endpoint_kind,
                    attachments: domain.attachments,
                    capabilities,
                    skill_selections: domain.skill_selections,
                    skill_picker,
                    selected_model: selection.selected_model,
                    selected_provider: selection.selected_provider,
                    turn_model_provider,
                    selected_mode: Some(selection.selected_mode),
                    permission_mode: domain.selected_permission_mode,
                    execution_backend,
                    selected_reasoning_effort: domain.selected_reasoning_effort,
                    selected_context_window: domain.selected_context_window,
                    selected_service_mode: domain.selected_service_mode.clone(),
                    selected_context_authority: domain.selected_context_authority.clone(),
                    cli_runtime_options: None,
                },
            )?;
            anyhow::ensure!(
                self.complete_composer_operation(
                    identity.clone(),
                    ComposerOperationCompletion::VoicePrepared {
                        snapshot: prepared.clone()
                    }
                ),
                "Composer voice operation cancelled"
            );
            Ok(prepared)
        })();
        if let Err(error) = &result {
            self.complete_composer_operation(
                identity.clone(),
                ComposerOperationCompletion::Failed {
                    message: format!("{error:#}"),
                },
            );
        }
        result
    }

    fn prepare_composer_send<T: ComposerTurnPrepareTransport, F: ClientFileSystem + ?Sized>(
        &self,
        identity: &ComposerOperationIdentity,
        transport: &T,
        file_system: &F,
        context: ComposerPreparationContext,
    ) -> anyhow::Result<PreparedComposerTurn> {
        let plan = self
            .composer_operation_plan(identity)
            .filter(|plan| plan.kind == ComposerOperationKind::Send)
            .ok_or_else(|| anyhow::anyhow!("Composer send cancelled"))?;
        anyhow::ensure!(
            self.composer_intent(ComposerIntent::UploadOperation {
                identity: identity.clone(),
            })
            .outcome()
                == ClientTransitionOutcome::Changed,
            "Composer send already prepared"
        );
        let mut domain = plan.draft.domain;
        if let Some(destination) = plan.destination {
            domain.selected_provider = Some(destination.provider);
            domain.selected_model = Some(destination.model);
            domain.selected_reasoning_effort = destination.effort;
        }
        let submission = plan_composer_submission(
            domain.selected_provider.as_deref(),
            plan.draft.text.trim(),
            !domain.attachments.is_empty(),
            &domain.capabilities,
        );
        let transport = ComposerUploadTransport {
            core: self,
            identity,
            transport,
        };
        let _startup_upload = pioneer_observability::turn_startup::stage(
            &identity.startup_observation_key(),
            pioneer_observability::turn_startup::Stage::ClientUpload,
        );
        let answer = domain.workflow_answer().is_some();
        let text = if let Some(quote) = domain
            .reply_target
            .as_ref()
            .and_then(|t| t.workflow_quote.as_ref())
        {
            anyhow::ensure!(
                !answer && domain.selected_mode == ThreadMode::Agent,
                "Invalid quote destination"
            );
            format!("> {}\n\n{}", quote.replace('\n', "\n> "), plan.draft.text)
        } else {
            plan.draft.text
        };
        let result = super::turn_prepare::prepare_composer_payload(
            &transport,
            file_system,
            PrepareComposerTurnRequest {
                workspace_id: context.workspace_id,
                thread_id: identity.target_thread_id().to_owned(),
                turn_id: context.turn_id,
                endpoint_kind: if domain.selected_mode.is_tool_free() {
                    None
                } else {
                    context.endpoint_kind
                },
                text,
                attachments: domain.attachments,
                capabilities: if answer {
                    vec![]
                } else {
                    submission.capabilities
                },
                skill_selections: if answer {
                    vec![]
                } else {
                    domain.skill_selections
                },
                skill_picker: context.skill_picker,
            },
            !answer,
        );
        match result {
            Ok(prepared) => {
                anyhow::ensure!(
                    self.complete_composer_operation(
                        identity.clone(),
                        ComposerOperationCompletion::Uploaded {
                            artifacts: prepared
                                .attachments
                                .iter()
                                .map(|attachment| attachment.artifact.clone())
                                .collect()
                        }
                    ),
                    "Composer send cancelled"
                );
                Ok(prepared)
            }
            Err(error) => {
                self.complete_composer_operation(
                    identity.clone(),
                    ComposerOperationCompletion::Failed {
                        message: format!("{error:#}"),
                    },
                );
                Err(error)
            }
        }
    }
}

struct ComposerUploadTransport<'a, T> {
    core: &'a ClientCore,
    identity: &'a ComposerOperationIdentity,
    transport: &'a T,
}

impl<T> ComposerUploadTransport<'_, T> {
    fn require_current(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.core.composer_operation_plan(self.identity).is_some(),
            "Composer upload cancelled"
        );
        Ok(())
    }
}

impl<T: ComposerTurnPrepareTransport> ComposerTurnPrepareTransport
    for ComposerUploadTransport<'_, T>
{
    fn artifact_capabilities(
        &self,
        params: pioneer_protocol::ArtifactCapabilitiesParams,
    ) -> anyhow::Result<pioneer_protocol::ArtifactCapabilitiesResponse> {
        self.require_current()?;
        self.transport.artifact_capabilities(params)
    }
}

impl<T: ComposerTurnPrepareTransport> crate::artifacts::upload::ArtifactUploadTransport
    for ComposerUploadTransport<'_, T>
{
    fn artifact_upload_start(
        &self,
        params: pioneer_protocol::ArtifactUploadStartParams,
    ) -> anyhow::Result<pioneer_protocol::ArtifactUploadStartResponse> {
        self.require_current()?;
        self.transport.artifact_upload_start(params)
    }
    fn send_artifact_upload_chunk(
        &self,
        workspace_id: String,
        upload_id: String,
        offset: u64,
        chunk: Vec<u8>,
    ) -> anyhow::Result<pioneer_protocol::ArtifactUploadChunkAckNotification> {
        self.require_current()?;
        self.transport
            .send_artifact_upload_chunk(workspace_id, upload_id, offset, chunk)
    }
    fn artifact_upload_finish(
        &self,
        params: pioneer_protocol::ArtifactUploadFinishParams,
    ) -> anyhow::Result<pioneer_protocol::ArtifactUploadFinishResponse> {
        self.require_current()?;
        self.transport.artifact_upload_finish(params)
    }
    fn artifact_upload_abort(
        &self,
        params: pioneer_protocol::ArtifactUploadAbortParams,
    ) -> anyhow::Result<pioneer_protocol::ArtifactUploadAbortResponse> {
        // Cleanup names the upload already started by this operation, including after cancellation.
        self.transport.artifact_upload_abort(params)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ClientResult,
        artifacts::upload::ArtifactUploadTransport,
        composer::{
            attachments::{
                ComposerAttachment, ComposerAttachmentKind, ComposerAttachmentUploadState,
            },
            state_machine::{ComposerDomainAction, ComposerDomainState},
            store::ComposerOperationStatus,
        },
        platform::{ClientFileMetadata, ClientPath},
    };
    use pioneer_protocol::*;
    use std::{cell::Cell, sync::Arc};

    #[test]
    fn text_target_reuses_ready_runtime_but_voice_resolver_still_forces_a_list() {
        use crate::rpc::{JsonRpcRequestTransport, JsonRpcResponseSender, RequestBudget};
        use std::{
            sync::atomic::{AtomicUsize, Ordering},
            time::{Duration, Instant},
        };
        struct RuntimeReplies(Arc<AtomicUsize>);
        impl JsonRpcRequestTransport for RuntimeReplies {
            fn send_json_rpc_request(
                &self,
                _: String,
                payload: String,
                reply: JsonRpcResponseSender,
            ) -> Result<(), String> {
                let request: JsonRpcRequest = serde_json::from_str(&payload).unwrap();
                assert_eq!(request.method, constants::methods::CLI_RUNTIME_LIST);
                self.0.fetch_add(1, Ordering::SeqCst);
                reply
                    .send(Ok(serde_json::json!({"revision": 1, "runtimes": [{
                        "runtime_id": "a", "kind": "codex", "display_name": "a", "enabled": true,
                        "status": {"state": "ready"}, "capabilities": RuntimeCapabilities::default()
                    }]})))
                    .map_err(|error| error.to_string())
            }
        }
        struct Cleanup(Arc<ClientCore>);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                self.0.shutdown();
            }
        }
        let core = crate::catalog_test_support::client();
        let _cleanup = Cleanup(core.clone());
        core.transport_runtime().inject_test_event(
            crate::transport::ws::GatewayWsEvent::Connected {
                connection_id: 7,
                endpoint_id: "endpoint".into(),
                endpoint_name: "Synthetic".into(),
                gateway_base_url: GatewayBaseUrl::parse_presentation("https://synthetic.invalid")
                    .unwrap(),
            },
        );
        let lists = Arc::new(AtomicUsize::new(0));
        *core
            .transport_runtime()
            .ws_command_sender()
            .test_requests
            .lock()
            .unwrap() = Some(Arc::new(RuntimeReplies(lists.clone())));
        core.start_provider_runtime_controller();
        let budget = RequestBudget::new(Instant::now() + Duration::from_secs(5));
        for _ in 0..2 {
            let target = resolve_selected_execution_target_with_budget(
                &core,
                "workspace",
                Some("cli_runtime:a"),
                &budget,
            )
            .unwrap();
            assert!(
                matches!(target.execution_backend, Some(AgentExecutionBackend::CLIAgentRuntime { runtime_id, .. }) if runtime_id == "a")
            );
        }
        assert_eq!(lists.load(Ordering::SeqCst), 1);
        assert!(
            resolve_selected_execution_target_with_budget(
                &core,
                "workspace",
                Some("cli_runtime:missing"),
                &budget
            )
            .is_err()
        );
        assert!(
            resolve_selected_execution_target_with_budget(
                &core,
                "workspace",
                Some("openai"),
                &budget
            )
            .unwrap()
            .execution_backend
            .is_none()
        );
        assert_eq!(lists.load(Ordering::SeqCst), 1);
        resolve_selected_execution_target(&core, "workspace", Some("cli_runtime:a")).unwrap();
        assert_eq!(lists.load(Ordering::SeqCst), 2);
        let mut runtime = core
            .provider_runtime_snapshot("workspace")
            .unwrap()
            .runtimes()[0]
            .runtime()
            .clone();
        runtime.enabled = false;
        runtime.status = RuntimeStatus::Disabled;
        for (revision, removed) in [(2, false), (3, true)] {
            core.observe_provider_runtime_notification(
                &GatewayNotification::CLIRuntimeStatusChanged(
                    CLIRuntimeStatusChangedNotification {
                        workspace_id: "workspace".into(),
                        revision,
                        runtime: runtime.clone(),
                        removed,
                    },
                ),
            );
            assert!(
                resolve_selected_execution_target_with_budget(
                    &core,
                    "workspace",
                    Some("cli_runtime:a"),
                    &budget
                )
                .is_err()
            );
        }
        assert_eq!(lists.load(Ordering::SeqCst), 2);
    }

    struct Files;
    impl ClientFileSystem for Files {
        fn read_file(&self, _: &ClientPath) -> ClientResult<Vec<u8>> {
            Ok(b"synthetic".to_vec())
        }
        fn metadata(&self, _: &ClientPath) -> ClientResult<ClientFileMetadata> {
            Ok(ClientFileMetadata {
                len: 9,
                modified: None,
                is_file: true,
                is_dir: false,
            })
        }
        fn write_cache_file(&self, _: &str, _: &[u8]) -> ClientResult<ClientPath> {
            panic!("upload must not write cache")
        }
    }
    struct Transport<'a> {
        starts: Cell<usize>,
        chunks: Cell<usize>,
        finishes: Cell<usize>,
        aborts: Cell<usize>,
        during_chunk: Box<dyn Fn() + 'a>,
    }
    impl<'a> Transport<'a> {
        fn new(during_chunk: impl Fn() + 'a) -> Self {
            Self {
                starts: Cell::new(0),
                chunks: Cell::new(0),
                finishes: Cell::new(0),
                aborts: Cell::new(0),
                during_chunk: Box::new(during_chunk),
            }
        }
    }
    impl ComposerTurnPrepareTransport for Transport<'_> {
        fn artifact_capabilities(
            &self,
            _: ArtifactCapabilitiesParams,
        ) -> anyhow::Result<ArtifactCapabilitiesResponse> {
            Ok(ArtifactCapabilitiesResponse {
                upload: ArtifactUploadCapabilities {
                    required_for_local_paths: true,
                    recommended_chunk_size_bytes: 3,
                    max_chunk_size_bytes: 3,
                    max_file_size_bytes: 100,
                    max_files_per_turn: 1,
                },
            })
        }
    }
    impl ArtifactUploadTransport for Transport<'_> {
        fn artifact_upload_start(
            &self,
            params: ArtifactUploadStartParams,
        ) -> anyhow::Result<ArtifactUploadStartResponse> {
            assert_eq!(params.thread_id.as_deref(), Some("a"));
            self.starts.set(self.starts.get() + 1);
            Ok(ArtifactUploadStartResponse {
                upload_id: "upload".into(),
                recommended_chunk_size_bytes: 3,
                max_chunk_size_bytes: 3,
                max_size_bytes: 100,
                expires_at_unix: 1,
            })
        }
        fn send_artifact_upload_chunk(
            &self,
            workspace_id: String,
            upload_id: String,
            offset: u64,
            chunk: Vec<u8>,
        ) -> anyhow::Result<ArtifactUploadChunkAckNotification> {
            self.chunks.set(self.chunks.get() + 1);
            (self.during_chunk)();
            let len = chunk.len() as u64;
            Ok(ArtifactUploadChunkAckNotification {
                workspace_id,
                upload_id,
                offset,
                len,
                received_bytes: offset + len,
                next_offset: offset + len,
            })
        }
        fn artifact_upload_finish(
            &self,
            params: ArtifactUploadFinishParams,
        ) -> anyhow::Result<ArtifactUploadFinishResponse> {
            self.finishes.set(self.finishes.get() + 1);
            Ok(ArtifactUploadFinishResponse {
                upload_id: params.upload_id,
                artifact: ArtifactRef {
                    artifact_id: "artifact".into(),
                    version_id: Some("version".into()),
                    display_name: "fixture.txt".into(),
                    kind: ArtifactKind::File,
                    mime_type: Some("text/plain".into()),
                    size_bytes: Some(9),
                    sha256: None,
                    status: ArtifactStatus::Ready,
                    preview: None,
                },
            })
        }
        fn artifact_upload_abort(
            &self,
            params: ArtifactUploadAbortParams,
        ) -> anyhow::Result<ArtifactUploadAbortResponse> {
            assert_eq!(params.upload_id, "upload");
            self.aborts.set(self.aborts.get() + 1);
            Ok(ArtifactUploadAbortResponse {
                upload_id: params.upload_id,
                status: "aborted".into(),
            })
        }
    }
    fn fixture() -> (Arc<ClientCore>, ComposerOperationIdentity) {
        fixture_using(Arc::new(ClientCore::new()))
    }
    fn fixture_using(core: Arc<ClientCore>) -> (Arc<ClientCore>, ComposerOperationIdentity) {
        core.composer_intent(ComposerIntent::Open {
            thread_id: "a".into(),
            defaults: ComposerDomainState::default(),
        });
        let draft_id = core.composer_snapshot("a").unwrap().draft_id();
        core.composer_intent(ComposerIntent::EditText {
            thread_id: "a".into(),
            draft_id,
            text: "captured draft".into(),
        });
        core.composer_intent(ComposerIntent::Domain {
            thread_id: "a".into(),
            draft_id,
            action: ComposerDomainAction::AddAttachment {
                attachment: ComposerAttachment {
                    path: "/synthetic/fixture.txt".into(),
                    file_name: "fixture.txt".into(),
                    kind: ComposerAttachmentKind::File,
                    upload_state: ComposerAttachmentUploadState::Local,
                },
            },
        });
        core.composer_intent(ComposerIntent::BeginOperation {
            thread_id: "a".into(),
            draft_id,
            operation: ComposerOperationKind::Send,
        });
        let identity = core
            .composer_snapshot("a")
            .unwrap()
            .operation()
            .unwrap()
            .identity
            .clone();
        (core, identity)
    }
    fn context() -> ComposerPreparationContext {
        ComposerPreparationContext {
            workspace_id: "workspace".into(),
            turn_id: "turn".into(),
            endpoint_kind: None,
            skill_picker: Default::default(),
        }
    }
    #[test]
    fn refresh_readiness_handles_ready_and_completion_between_predicate_and_registration() {
        let (core, identity) = fixture();
        let budget = crate::rpc::RequestBudget::new(
            std::time::Instant::now() + std::time::Duration::from_secs(1),
        );
        core.wait_composer_session_refresh(&identity, &budget)
            .unwrap();
        let refresh = core.schedule_gateway_refresh().unwrap();
        assert!(core.start_gateway_refresh(refresh));
        let sequence = core.send_readiness_sequence();
        assert!(core.gateway_refresh_in_flight());
        assert!(core.finish_gateway_refresh(refresh));
        // Exact race window: completion follows the predicate and precedes wait
        // registration. A lost notification would hit the supplied deadline.
        core.wait_send_readiness(sequence, budget.deadline())
            .unwrap();
        core.wait_composer_session_refresh(&identity, &budget)
            .unwrap();
    }

    #[test]
    fn refresh_waiters_wake_for_cancel_revoke_shutdown_and_refresh_failure() {
        for exit in [
            "cancel",
            "budget_cancel",
            "revoke",
            "shutdown",
            "refresh_failure",
        ] {
            let (core, identity) = fixture();
            let budget = crate::rpc::RequestBudget::new(
                std::time::Instant::now() + std::time::Duration::from_secs(2),
            );
            core.register_composer_send_budget(&identity, budget.clone())
                .unwrap();
            let refresh = core.schedule_gateway_refresh().unwrap();
            assert!(core.start_gateway_refresh(refresh));
            let (checked, checked_rx) = std::sync::mpsc::sync_channel(1);
            let (proceed, proceed_rx) = std::sync::mpsc::sync_channel(1);
            let (finished, finished_rx) = std::sync::mpsc::sync_channel(1);
            let waiting_core = core.clone();
            let waiting_budget = budget.clone();
            let waiting_identity = identity.clone();
            let waiter = std::thread::spawn(move || {
                waiting_budget.notify_on_cancel(&waiting_core.send_readiness);
                let sequence = waiting_core.send_readiness_sequence();
                assert!(waiting_core.gateway_refresh_in_flight());
                checked.send(()).unwrap();
                proceed_rx.recv().unwrap();
                let result = waiting_core
                    .wait_send_readiness(sequence, waiting_budget.deadline())
                    .and_then(|_| {
                        waiting_core
                            .wait_composer_session_refresh(&waiting_identity, &waiting_budget)
                    });
                finished.send(result.is_ok()).unwrap();
            });
            checked_rx
                .recv_timeout(std::time::Duration::from_secs(1))
                .unwrap();
            assert_eq!(
                core.composer_snapshot("a")
                    .unwrap()
                    .preparing_send()
                    .unwrap()
                    .text(),
                "captured draft"
            );
            match exit {
                "cancel" => {
                    core.complete_composer_operation(
                        identity.clone(),
                        ComposerOperationCompletion::Cancelled,
                    );
                }
                "budget_cancel" => budget.cancel(),
                "revoke" => core.begin_authorization_epoch(None),
                "shutdown" => core.shutdown(),
                "refresh_failure" => core.cancel_gateway_refresh(),
                _ => unreachable!(),
            }
            proceed.send(()).unwrap();
            assert_eq!(
                finished_rx
                    .recv_timeout(std::time::Duration::from_secs(1))
                    .unwrap(),
                exit == "refresh_failure"
            );
            waiter.join().unwrap();
            if exit != "refresh_failure" {
                assert!(budget.check().is_err());
                if exit != "budget_cancel" {
                    assert!(
                        core.composer_snapshot("a")
                            .is_none_or(|p| p.preparing_send().is_none())
                    );
                }
            }
        }
    }

    fn workflow_draft(quote: bool) -> (Arc<ClientCore>, ComposerOperationIdentity) {
        use crate::composer::state_machine::ComposerReplyTarget;
        let core = Arc::new(ClientCore::new());
        core.composer_intent(ComposerIntent::Open {
            thread_id: "a".into(),
            defaults: ComposerDomainState::default(),
        });
        let draft_id = core.composer_snapshot("a").unwrap().draft_id();
        core.composer_intent(ComposerIntent::EditText {
            thread_id: "a".into(),
            draft_id,
            text: "private reply".into(),
        });
        core.composer_intent(ComposerIntent::Domain {
            thread_id: "a".into(),
            draft_id,
            action: ComposerDomainAction::SetReplyTarget {
                target: ComposerReplyTarget {
                    turn_id: "request".into(),
                    author_display_name: None,
                    preview: Some("short".into()),
                    workflow_request_id: (!quote).then(|| "request".into()),
                    workflow_message_version: None,
                    workflow_quote: quote.then(|| "full report\nsecond line".into()),
                },
            },
        });
        core.composer_intent(ComposerIntent::BeginOperation {
            thread_id: "a".into(),
            draft_id,
            operation: ComposerOperationKind::Send,
        });
        let identity = core
            .composer_snapshot("a")
            .unwrap()
            .operation()
            .unwrap()
            .identity
            .clone();
        (core, identity)
    }

    #[test]
    fn a_missing_workflow_request_never_falls_through_to_agent_send() {
        let (core, identity) = workflow_draft(false);
        assert!(
            core.composer_snapshot("a")
                .unwrap()
                .preparing_send()
                .is_none()
        );
        let budget = crate::rpc::RequestBudget::new(
            std::time::Instant::now() + std::time::Duration::from_secs(2),
        );
        let result = core.prepare_and_send_composer(
            identity,
            &Files,
            ComposerSendContext {
                workspace_id: Some("workspace".into()),
                endpoint_kind: None,
                failure_message: "failed".into(),
            },
            &budget,
            None,
        );
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("Workflow message closed")
        );
        assert_eq!(
            core.composer_snapshot("a").unwrap().draft().text,
            "private reply"
        );
    }

    #[test]
    fn only_a_deliberate_workflow_quote_embeds_the_entire_markdown_in_turn_input() {
        let (core, identity) = workflow_draft(true);
        let prepared = core
            .prepare_composer_send(&identity, &Transport::new(|| {}), &Files, context())
            .unwrap();
        assert!(
            matches!(&prepared.input[0],UserInput::Text{text,..} if text=="> full report\n> second line\n\nprivate reply")
        );
    }

    #[test]
    fn preparation_consumes_captured_draft_and_duplicate_does_no_io() {
        let (core, identity) = fixture();
        let pending = core.composer_snapshot("a").unwrap();
        assert_eq!(pending.preparing_send().unwrap().identity(), &identity);
        let transport = Transport::new(|| {
            let current = core.composer_snapshot("a").unwrap();
            let surface = current.preparing_send().unwrap();
            assert_eq!(surface.text(), "captured draft");
            assert_eq!(surface.attachments()[0].path, "/synthetic/fixture.txt");
            assert_eq!(
                surface.attachments()[0].upload_state,
                ComposerAttachmentUploadState::Local
            );
            assert_eq!(
                current.operation().unwrap().status,
                ComposerOperationStatus::Uploading
            );
        });
        let prepared = core
            .prepare_composer_send(&identity, &transport, &Files, context())
            .unwrap();
        assert!(
            matches!(&prepared.input[0], UserInput::Text { text, .. } if text == "captured draft")
        );
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .operation()
                .unwrap()
                .status,
            ComposerOperationStatus::Prepared
        );
        let before = core.composer_snapshot("a").unwrap();
        assert_eq!(before.preparing_send(), pending.preparing_send());
        assert!(
            core.prepare_composer_send(&identity, &transport, &Files, context())
                .is_err()
        );
        assert!(Arc::ptr_eq(&before, &core.composer_snapshot("a").unwrap()));
        assert_eq!(
            (
                transport.starts.get(),
                transport.finishes.get(),
                transport.aborts.get()
            ),
            (1, 1, 0)
        );
    }
    #[test]
    fn editing_during_upload_aborts_old_upload_and_preserves_new_text() {
        let (core, identity) = fixture();
        let transport = Transport::new(|| {
            core.composer_intent(ComposerIntent::EditText {
                thread_id: "a".into(),
                draft_id: identity.draft_id,
                text: "new text".into(),
            });
        });
        assert!(
            core.prepare_composer_send(&identity, &transport, &Files, context())
                .is_err()
        );
        let input = core.composer_snapshot("a").unwrap();
        assert_eq!(input.draft().text, "new text");
        assert!(input.preparing_send().is_none());
        assert_eq!(
            input.operation().unwrap().status,
            ComposerOperationStatus::Cancelled
        );
        assert_eq!(
            input.domain().attachments[0].upload_state,
            ComposerAttachmentUploadState::Local
        );
        assert_eq!(
            (
                transport.chunks.get(),
                transport.finishes.get(),
                transport.aborts.get()
            ),
            (1, 0, 1)
        );
        assert!(
            !core.complete_composer_operation(identity.clone(), ComposerOperationCompletion::Sent)
        );
    }
    #[test]
    fn preflight_claim_is_exclusive_and_wrong_draft_does_no_io() {
        let (core, identity) = fixture();
        assert_eq!(
            core.composer_intent(ComposerIntent::PrepareOperation {
                identity: identity.clone()
            })
            .outcome(),
            ClientTransitionOutcome::Changed
        );
        let before = core.composer_snapshot("a").unwrap();
        assert_eq!(
            core.composer_intent(ComposerIntent::PrepareOperation {
                identity: identity.clone()
            })
            .outcome(),
            ClientTransitionOutcome::Noop
        );
        assert!(Arc::ptr_eq(&before, &core.composer_snapshot("a").unwrap()));
        core.composer_intent(ComposerIntent::Clear {
            thread_id: "a".into(),
            draft_id: identity.draft_id,
        });
        let transport = Transport::new(|| panic!("stale operation must not upload"));
        assert!(
            core.prepare_composer_send(&identity, &transport, &Files, context())
                .is_err()
        );
        assert_eq!(transport.starts.get(), 0);
    }

    struct SendTransport {
        started: std::sync::mpsc::SyncSender<TurnStartParams>,
        reply: std::sync::mpsc::Receiver<bool>,
    }
    impl crate::rpc::JsonRpcRequestTransport for SendTransport {
        fn send_json_rpc_request(
            &self,
            _: String,
            payload: String,
            response: crate::rpc::JsonRpcResponseSender,
        ) -> Result<(), String> {
            let request: serde_json::Value = serde_json::from_str(&payload).unwrap();
            assert_eq!(request["method"], "turn/start");
            let params: TurnStartParams =
                serde_json::from_value(request["params"].clone()).unwrap();
            self.started.send(params).map_err(|e| e.to_string())?;
            if !self.reply.recv().map_err(|e| e.to_string())? {
                return Err("synthetic rejection".into());
            }
            let result = TurnStartResponse {
                turn: Turn {
                    work_owner: Default::default(),
                    id: "turn".into(),
                    status: TurnStatus::InProgress,
                    turn_kind: TurnKind::Conversation,
                    origin: TurnOrigin::User,
                    mode: Default::default(),
                    author: None,
                    reply_to_turn_id: None,
                    mentions: vec![],
                    message_revision: 0,
                    message_deleted: false,
                    error: None,
                    prompt_manifest: None,
                    permission_profile: default_turn_permission_profile_snapshot(),
                },
            };
            response
                .send(Ok(serde_json::to_value(result).unwrap()))
                .map_err(|e| e.to_string())
        }
    }

    struct DeferredSendTransport {
        admitted: std::sync::mpsc::SyncSender<crate::rpc::JsonRpcResponseSender>,
    }
    impl crate::rpc::JsonRpcRequestTransport for DeferredSendTransport {
        fn send_json_rpc_request(
            &self,
            _: String,
            payload: String,
            response: crate::rpc::JsonRpcResponseSender,
        ) -> Result<(), String> {
            let request: serde_json::Value = serde_json::from_str(&payload).unwrap();
            assert_eq!(request["method"], "turn/start");
            self.admitted
                .send(response)
                .map_err(|error| error.to_string())
        }
    }

    #[test]
    fn edit_revoke_and_shutdown_retire_admitted_send_without_replacing_new_draft() {
        for exit in ["edit", "revoke", "shutdown"] {
            let (core, identity) = fixture();
            let reduction = ready_send(&core, &identity);
            let composer_scope = crate::core::ClientScope::Composer {
                thread_id: "a".into(),
            };
            let previous = core.snapshot(&composer_scope).unwrap();
            let mut stale = (*core.composer_snapshot("a").unwrap()).clone();
            stale.operation.as_mut().unwrap().status = ComposerOperationStatus::Cancelled;
            let budget = crate::rpc::RequestBudget::new(
                std::time::Instant::now() + std::time::Duration::from_secs(2),
            );
            core.register_composer_send_budget(&identity, budget.clone())
                .unwrap();
            let (admitted, admitted_rx) = std::sync::mpsc::sync_channel(1);
            core.send_prepared_composer_turn_using(
                identity.clone(),
                "workspace".into(),
                reduction,
                "send failed".into(),
                budget.bind(DeferredSendTransport { admitted }),
                None,
            )
            .unwrap();
            let response = admitted_rx
                .recv_timeout(std::time::Duration::from_secs(1))
                .unwrap();
            if exit == "edit" {
                let rejected = core.publish(
                    &crate::core::ClientMutationAuthority { _private: () },
                    composer_scope,
                    previous.revisions(),
                    Arc::new(stale),
                    vec![],
                );
                assert_eq!(rejected.outcome(), ClientTransitionOutcome::Stale);
                assert!(
                    budget.check().is_ok(),
                    "a rejected publication cannot cancel the current operation"
                );
                assert!(response.is_active());
            }
            match exit {
                "edit" => {
                    core.composer_intent(ComposerIntent::EditText {
                        thread_id: "a".into(),
                        draft_id: identity.draft_id,
                        text: "new draft".into(),
                    });
                }
                "revoke" => core.begin_authorization_epoch(None),
                "shutdown" => core.shutdown(),
                _ => unreachable!(),
            }
            assert!(budget.check().is_err());
            assert!(
                response.send(Ok(serde_json::json!({}))).is_err(),
                "late response cannot resurrect local observation"
            );
            join_sends(&core);
            assert!(core.composer_sends.lock().unwrap().budgets.is_empty());
            if exit == "edit" {
                assert_eq!(
                    core.composer_snapshot("a").unwrap().draft().text,
                    "new draft"
                );
            }
        }
    }

    fn ready_send(
        core: &ClientCore,
        identity: &ComposerOperationIdentity,
    ) -> super::super::turn_prepare::PreparedComposerTurnSubmitReduction {
        core.upsert_thread(Thread {
            context_window: None,
            service_mode: None,
            context_authority: None,
            workspace_id: "workspace".into(),
            id: "a".into(),
            name: None,
            preview: String::new(),
            preview_author: None,
            mode: ThreadMode::Agent,
            model: "model".into(),
            model_provider: "provider".into(),
            reasoning_effort: None,
            created_at: 1,
            updated_at: 1,
            status: ThreadStatus::Idle,
            origin_kind: ThreadOriginKind::User,
            sidebar_visibility: ThreadSidebarVisibility::Visible,
            agent_nickname: None,
            agent_role: None,
            visibility: None,
            turns: vec![],
        });
        let prepared = core
            .prepare_composer_send(identity, &Transport::new(|| {}), &Files, context())
            .unwrap();
        reduce_prepared_composer_turn_submit_success(
            PreparedComposerTurnSubmitContext {
                thread_id: "a".into(),
                turn_id: "turn".into(),
                pending_request_id: "pending".into(),
                composer_execution_mode: ThreadComposerExecutionMode::ForegroundTurn,
                selected_model: Some("model".into()),
                selected_provider: Some("provider".into()),
                turn_model_provider: Some("provider".into()),
                selected_mode: Some(ThreadMode::Agent),
                reply_to_turn_id: None,
                mentioned_principal_ids: vec![],
                permission_mode: TurnPermissionMode::Supervised,
                execution_backend: None,
                selected_reasoning_effort: None,
                selected_context_window: None,
                selected_service_mode: None,
                selected_context_authority: None,
                cli_runtime_options: None,
                updated_at_unix: 1,
            },
            prepared,
        )
    }
    fn join_sends(core: &ClientCore) {
        let tasks = std::mem::take(&mut core.composer_sends.lock().unwrap().tasks);
        for task in tasks {
            task.join().unwrap();
        }
    }

    #[test]
    fn submitted_send_reuses_warm_subscription_and_renews_only_for_new_socket() {
        struct Rpc {
            core: std::sync::Weak<ClientCore>,
            thread: Thread,
            subscriptions: std::sync::atomic::AtomicUsize,
            turns: std::sync::Mutex<Vec<Turn>>,
        }
        impl crate::rpc::JsonRpcRequestTransport for Rpc {
            fn send_json_rpc_request(
                &self,
                _: String,
                payload: String,
                response: crate::rpc::JsonRpcResponseSender,
            ) -> Result<(), String> {
                let request: serde_json::Value = serde_json::from_str(&payload).unwrap();
                let result = match request["method"].as_str().unwrap() {
                    "thread/start" => {
                        let core = self.core.upgrade().unwrap();
                        let input = core.composer_snapshot("a").unwrap();
                        assert_eq!(
                            input.operation().unwrap().status,
                            ComposerOperationStatus::Preparing
                        );
                        assert!(input.preparing_send().is_some());
                        assert!(
                            core.thread_coordinator_snapshot("a")
                                .unwrap()
                                .conversation
                                .in_flight_turn_id()
                                .is_none()
                        );
                        self.subscriptions
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        serde_json::to_value(ThreadStartResponse {
                            root_thread_id: None,
                            thread: self.thread.clone(),
                            sandbox: SandboxPolicy::from_mode(SandboxMode::FullAccess),
                        })
                        .unwrap()
                    }
                    "turn/start" => {
                        let params: TurnStartParams =
                            serde_json::from_value(request["params"].clone()).unwrap();
                        let turn = Turn {
                            work_owner: pioneer_protocol::TurnWorkOwner::Turn,
                            id: params.turn_id,
                            status: TurnStatus::InProgress,
                            turn_kind: TurnKind::Conversation,
                            origin: TurnOrigin::User,
                            mode: ThreadMode::Message,
                            author: None,
                            reply_to_turn_id: None,
                            mentions: vec![],
                            message_revision: 0,
                            message_deleted: false,
                            error: None,
                            prompt_manifest: None,
                            permission_profile: default_turn_permission_profile_snapshot(),
                        };
                        self.turns.lock().unwrap().push(turn.clone());
                        serde_json::to_value(TurnStartResponse { turn }).unwrap()
                    }
                    method => panic!("unexpected message Send RPC: {method}"),
                };
                response.send(Ok(result)).map_err(|error| error.to_string())
            }
        }
        let core = crate::catalog_test_support::settings_client();
        let thread: Thread = serde_json::from_value(serde_json::json!({
            "id": "a", "workspace_id": "workspace", "preview": "Synthetic", "mode": "Message",
            "model": "model", "model_provider": "provider", "created_at": 1, "updated_at": 1,
            "status": "Idle", "turns": []
        }))
        .unwrap();
        core.upsert_thread(thread.clone());
        let event = crate::transport::ws::GatewayWsEvent::Connected {
            connection_id: 7,
            endpoint_id: "endpoint".into(),
            endpoint_name: "Synthetic".into(),
            gateway_base_url: GatewayBaseUrl::parse_presentation("https://synthetic.invalid")
                .unwrap(),
        };
        core.transport_runtime().inject_test_event(event.clone());
        core.transport_runtime().drain_ws_events();
        {
            let mut session = core.gateway_session.lock().unwrap();
            session.observe_transport(&event);
            core.publish_gateway_session(&session);
        }
        core.transport_runtime()
            .ws_command_sender()
            .set_http_session_access_for_test(Some(crate::transport::http::GatewayHttpAccess {
                gateway_base_url: GatewayBaseUrl::parse_presentation("https://synthetic.invalid")
                    .unwrap(),
                gateway_id: GatewayId::new("GAAAAAAAAAAAAAAAAAAAA").unwrap(),
                session_id: AuthSessionId::new("SAAAAAAAAAAAAAAAAAAAA").unwrap(),
                generation: 7,
                access_expires_at_unix: u64::MAX,
                access_token: AuthSecretString::new("initial"),
            }));
        let rpc = Arc::new(Rpc {
            core: Arc::downgrade(&core),
            thread,
            subscriptions: std::sync::atomic::AtomicUsize::new(0),
            turns: Default::default(),
        });
        *core
            .transport_runtime()
            .ws_command_sender()
            .test_requests
            .lock()
            .unwrap() = Some(rpc.clone());
        core.composer_intent(ComposerIntent::Open {
            thread_id: "a".into(),
            defaults: ComposerDomainState {
                selected_mode: ThreadMode::Message,
                ..Default::default()
            },
        });
        for (stage, expected_subscriptions) in
            [("cold", 1), ("warm", 1), ("renewal", 1), ("reconnect", 2)]
        {
            if stage == "renewal" {
                let mut access = core
                    .transport_runtime()
                    .ws_command_sender()
                    .current_gateway_http_access()
                    .unwrap();
                access.access_token = AuthSecretString::new("renewed-on-same-socket");
                core.transport_runtime()
                    .ws_command_sender()
                    .set_http_session_access_for_test(Some(access));
            }
            if stage == "reconnect" {
                // Core has not processed a disconnect; same logical ID alone is insufficient.
                core.transport_runtime().inject_test_event(event.clone());
                core.transport_runtime().drain_ws_events();
            }
            let draft_id = core.composer_snapshot("a").unwrap().draft_id();
            core.composer_intent(ComposerIntent::EditText {
                thread_id: "a".into(),
                draft_id,
                text: stage.into(),
            });
            core.composer_intent(ComposerIntent::BeginOperation {
                thread_id: "a".into(),
                draft_id,
                operation: ComposerOperationKind::Send,
            });
            let identity = core
                .composer_snapshot("a")
                .unwrap()
                .operation()
                .unwrap()
                .identity
                .clone();
            core.submit_composer_send(
                identity,
                &Files,
                ComposerSendContext {
                    workspace_id: Some("workspace".into()),
                    endpoint_kind: None,
                    failure_message: "send failed".into(),
                },
            )
            .unwrap();
            join_sends(&core);
            assert_eq!(
                rpc.subscriptions.load(std::sync::atomic::Ordering::SeqCst),
                expected_subscriptions,
                "{stage}"
            );
            let mut turn = rpc.turns.lock().unwrap().last().unwrap().clone();
            turn.status = TurnStatus::Completed;
            core.apply_thread_notification(GatewayNotification::TurnCompleted(
                TurnCompletedNotification {
                    workspace_id: "workspace".into(),
                    thread_id: "a".into(),
                    turn,
                },
            ));
        }
        let turns = rpc.turns.lock().unwrap();
        assert_eq!(turns.len(), 4);
        assert_eq!(
            turns
                .iter()
                .map(|turn| &turn.id)
                .collect::<std::collections::HashSet<_>>()
                .len(),
            4
        );
        core.shutdown();
    }

    #[test]
    fn bounded_catalog_connection_transition_keeps_the_send_identity_and_dispatches_once() {
        let (core, identity) = fixture_using(crate::catalog_test_support::client());
        let reduction = ready_send(&core, &identity);
        let mut event = 0;
        let result = core.read_provider_runtimes_with_events_for_test("workspace", || {
            event += 1;
            if event == 1 {
                let scope = crate::core::ClientScope::Administration { workspace_id: None };
                let previous = core.snapshot(&scope).unwrap();
                let mut epoch = (*previous.snapshot().payload::<crate::gateway::identity_authorization::IdentityAuthorizationPublication>().unwrap()).clone();
                epoch.connection_id = Some(2);
                core.publish(&crate::core::ClientMutationAuthority { _private: () }, scope,
                    crate::threads::registry::revisions(previous.revisions().scoped().get() + 1), Arc::new(epoch), vec![]);
            } else {
                let request = core.provider_runtime_request_for_test("workspace").unwrap();
                core.complete_provider_runtime_for_test(request, Ok(pioneer_protocol::CLIRuntimeListResponse { revision: 1, runtimes: vec![] }));
            }
        });
        assert!(result.is_ok());
        assert_eq!(event, 2);
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .operation()
                .unwrap()
                .identity,
            identity
        );
        let (started, receive) = std::sync::mpsc::sync_channel(2);
        let (reply, finish) = std::sync::mpsc::sync_channel(1);
        core.send_prepared_composer_turn_using(
            identity.clone(),
            "workspace".into(),
            reduction.clone(),
            "send failed".into(),
            SendTransport {
                started: started.clone(),
                reply: finish,
            },
            None,
        )
        .unwrap();
        receive
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        let (_, never) = std::sync::mpsc::sync_channel(1);
        assert!(
            core.send_prepared_composer_turn_using(
                identity.clone(),
                "workspace".into(),
                reduction,
                "send failed".into(),
                SendTransport {
                    started,
                    reply: never
                },
                None,
            )
            .is_err()
        );
        reply.send(true).unwrap();
        join_sends(&core);
        assert!(receive.try_recv().is_err());
    }

    #[test]
    fn preparing_handoff_retires_feedback_before_optimistic_thread_publication() {
        for edit_before_commit in [false, true] {
            let (core, identity) = fixture();
            let reduction = ready_send(&core, &identity);
            assert!(
                core.composer_snapshot("a")
                    .unwrap()
                    .preparing_send()
                    .is_some()
            );
            assert!(
                core.thread_coordinator_snapshot("a")
                    .unwrap()
                    .conversation
                    .projection()
                    .turns
                    .is_empty()
            );
            if edit_before_commit {
                core.composer_intent(ComposerIntent::EditText {
                    thread_id: "a".into(),
                    draft_id: identity.draft_id,
                    text: "new draft".into(),
                });
            }
            let committed = core.commit_composer_send(&identity, "workspace", &reduction);
            let composer = core
                .snapshot(&crate::core::ClientScope::Composer {
                    thread_id: "a".into(),
                })
                .unwrap();
            assert!(
                core.composer_snapshot("a")
                    .unwrap()
                    .preparing_send()
                    .is_none()
            );
            let thread = core.thread_coordinator_snapshot("a").unwrap();
            if edit_before_commit {
                assert!(committed.is_none());
                assert!(thread.conversation.projection().turns.is_empty());
                assert_eq!(
                    core.composer_snapshot("a").unwrap().draft().text,
                    "new draft"
                );
            } else {
                assert!(committed.is_some());
                let sending = core.composer_snapshot("a").unwrap();
                assert!(!core.complete_composer_operation(
                    identity.clone(),
                    ComposerOperationCompletion::SendAdmissionFailed {
                        message: "late bridge error".into()
                    }
                ));
                assert!(
                    Arc::ptr_eq(&sending, &core.composer_snapshot("a").unwrap()),
                    "pre-admission cleanup cannot retire a committed Sending operation"
                );
                assert_eq!(thread.conversation.projection().turns.len(), 1);
                let thread_publication = core
                    .snapshot(&crate::core::ClientScope::Thread {
                        thread_id: "a".into(),
                    })
                    .unwrap();
                assert!(
                    composer.snapshot().sequence() < thread_publication.snapshot().sequence(),
                    "even a consumer splitting process batches must retire preparing before seeing the optimistic message"
                );
                assert!(
                    core.commit_composer_send(&identity, "workspace", &reduction)
                        .is_none()
                );
                assert_eq!(
                    core.thread_coordinator_snapshot("a")
                        .unwrap()
                        .conversation
                        .projection()
                        .turns
                        .len(),
                    1
                );
            }
        }
    }

    #[test]
    fn validation_failure_retires_preparing_without_starting_a_turn() {
        let (core, identity) = fixture();
        // No thread is open: actual submit fails its local admission before RPC/upload.
        assert!(
            core.composer_snapshot("a")
                .unwrap()
                .preparing_send()
                .is_some()
        );
        let result = core.submit_composer_send(
            identity.clone(),
            &Files,
            ComposerSendContext {
                workspace_id: Some("workspace".into()),
                endpoint_kind: None,
                failure_message: "failed".into(),
            },
        );
        assert!(result.is_err());
        let input = core.composer_snapshot("a").unwrap();
        assert!(input.preparing_send().is_none());
        assert_eq!(input.draft().text, "captured draft");
        assert!(matches!(
            input.operation().unwrap().status,
            ComposerOperationStatus::Failed { .. }
        ));
        assert!(core.thread_coordinator_snapshot("a").is_none());
        assert!(core.composer_sends.lock().unwrap().tasks.is_empty());
    }

    #[test]
    fn send_acknowledgement_clears_only_matching_draft_and_failure_retains_payload() {
        for (draft, accepted) in [(true, true), (true, false), (false, true), (false, false)] {
            let (core, identity) = fixture();
            let reduction = ready_send(&core, &identity);
            if draft {
                core.remember_thread_draft("workspace", Some("a".into()));
            }
            let (started, receive) = std::sync::mpsc::sync_channel(1);
            let (reply, finish) = std::sync::mpsc::sync_channel(1);
            core.send_prepared_composer_turn_using(
                identity.clone(),
                "workspace".into(),
                reduction,
                "send failed".into(),
                SendTransport {
                    started,
                    reply: finish,
                },
                None,
            )
            .unwrap();
            receive
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap();
            let sending = core.composer_snapshot("a").unwrap();
            assert_eq!(sending.draft().text, "captured draft");
            assert!(sending.preparing_send().is_none());
            assert_eq!(
                sending.operation().unwrap().status,
                ComposerOperationStatus::Sending
            );
            assert_eq!(
                core.thread_coordinator_snapshot("a")
                    .unwrap()
                    .conversation
                    .projection()
                    .turns
                    .len(),
                1
            );
            reply.send(accepted).unwrap();
            join_sends(&core);
            let input = core.composer_snapshot("a").unwrap();
            let published = core
                .snapshot(&crate::core::ClientScope::Composer {
                    thread_id: "a".into(),
                })
                .unwrap()
                .typed::<super::super::store::ComposerPublication>()
                .unwrap()
                .payload();
            assert!(
                Arc::ptr_eq(&input, &published),
                "send completion must reach Desktop/Mobile publications"
            );
            assert!(!published.operation().unwrap().pending());
            assert!(published.preparing_send().is_none());
            if accepted {
                assert!(input.draft().text.is_empty());
                assert_ne!(input.draft_id(), identity.draft_id);
                assert!(input.domain().attachments.is_empty());
                assert!(core.thread_workspace_draft("workspace").is_none());
            } else {
                assert_eq!(input.draft().text, "captured draft");
                assert_eq!(input.draft_id(), identity.draft_id);
                assert_eq!(input.domain().attachments.len(), 1);
                assert!(matches!(
                    input.operation().unwrap().status,
                    ComposerOperationStatus::Failed { .. }
                ));
            }
        }
    }

    #[test]
    fn late_send_acknowledgement_does_not_clear_a_new_edit_or_replacement_draft() {
        for replace in [false, true] {
            let (core, identity) = fixture();
            let reduction = ready_send(&core, &identity);
            let (started, receive) = std::sync::mpsc::sync_channel(1);
            let (reply, finish) = std::sync::mpsc::sync_channel(1);
            core.send_prepared_composer_turn_using(
                identity.clone(),
                "workspace".into(),
                reduction,
                "send failed".into(),
                SendTransport {
                    started,
                    reply: finish,
                },
                None,
            )
            .unwrap();
            receive
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap();
            if replace {
                core.composer_intent(ComposerIntent::Clear {
                    thread_id: "a".into(),
                    draft_id: identity.draft_id,
                });
            }
            let draft_id = core.composer_snapshot("a").unwrap().draft_id();
            core.composer_intent(ComposerIntent::EditText {
                thread_id: "a".into(),
                draft_id,
                text: "new draft".into(),
            });
            let before = core.composer_snapshot("a").unwrap();
            reply.send(true).unwrap();
            join_sends(&core);
            assert!(Arc::ptr_eq(&before, &core.composer_snapshot("a").unwrap()));
            assert_eq!(before.draft().text, "new draft");
            let published = core
                .snapshot(&crate::core::ClientScope::Composer {
                    thread_id: "a".into(),
                })
                .unwrap()
                .typed::<super::super::store::ComposerPublication>()
                .unwrap()
                .payload();
            assert!(
                Arc::ptr_eq(&before, &published),
                "edits during sending must remain published"
            );
        }
    }
}
