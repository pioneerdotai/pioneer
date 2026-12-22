//! Turn request preparation helpers.

use crate::{
    artifacts::upload::{ArtifactUploadFileRequest, ArtifactUploadTransport, upload_artifact_file},
    composer::attachments::{
        ComposerAttachment, ComposerAttachmentKind, ComposerAttachmentUploadState,
    },
    composer::capabilities::{
        ComposerCapability, turn_capabilities_from_composer_capabilities,
        user_message_attachments_from_composer_capabilities,
    },
    composer::permissions as composer_permissions,
    composer::skill_selection::{ComposerSkillPickerProjection, ComposerSkillSelection},
    gateway::types::GatewayEndpointKind,
    platform::{ClientFileSystem, ClientPath},
    turns::start as turn_start,
};
use anyhow::{Context as _, Result, anyhow};
use pioneer_protocol::{
    AgentExecutionBackend, ArtifactCapabilitiesParams, ArtifactCapabilitiesResponse, ArtifactRef,
    ThreadComposerExecutionMode, ThreadMode, TurnCLIRuntimeOptions, TurnCapability,
    TurnCapabilityKind, TurnPermissionMode, TurnSkillCapabilitySummary,
    TurnSkillPackCapabilitySummary, TurnSkillPackPresentationSummary, UserInput,
    UserMessageAttachment, VoiceTurnContext,
};
use std::collections::HashSet;

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct PreparedComposerAttachment {
    pub attachment: ComposerAttachment,
    pub artifact: Option<ArtifactRef>,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct PrepareComposerTurnRequest {
    pub workspace_id: String,
    pub thread_id: String,
    pub turn_id: String,
    pub endpoint_kind: Option<GatewayEndpointKind>,
    pub text: String,
    pub attachments: Vec<ComposerAttachment>,
    pub capabilities: Vec<ComposerCapability>,
    #[serde(default)]
    pub skill_selections: Vec<ComposerSkillSelection>,
    #[serde(default)]
    pub skill_picker: ComposerSkillPickerProjection,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct PreparedComposerTurn {
    pub input: Vec<UserInput>,
    pub capabilities: Vec<TurnCapability>,
    pub user_text: String,
    pub user_message_text: String,
    pub user_attachments: Vec<UserMessageAttachment>,
    pub attachments: Vec<PreparedComposerAttachment>,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct PrepareVoiceComposerSnapshotRequest {
    pub authorization_fingerprint: String,
    pub workspace_id: String,
    pub thread_id: String,
    pub turn_id: String,
    pub endpoint_kind: Option<GatewayEndpointKind>,
    pub attachments: Vec<ComposerAttachment>,
    pub capabilities: Vec<ComposerCapability>,
    #[serde(default)]
    pub skill_selections: Vec<ComposerSkillSelection>,
    #[serde(default)]
    pub skill_picker: ComposerSkillPickerProjection,
    pub selected_model: Option<String>,
    pub selected_provider: Option<String>,
    pub turn_model_provider: Option<String>,
    pub selected_mode: Option<ThreadMode>,
    pub permission_mode: TurnPermissionMode,
    pub execution_backend: Option<AgentExecutionBackend>,
    pub selected_reasoning_effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_service_mode: Option<pioneer_protocol::NativeServiceModeSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_context_authority: Option<String>,
    pub cli_runtime_options: Option<TurnCLIRuntimeOptions>,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct PreparedVoiceComposerSnapshot {
    pub context: VoiceTurnContext,
    pub attachments: Vec<PreparedComposerAttachment>,
    pub uploaded_attachment_artifacts: Vec<Option<ArtifactRef>>,
    pub locked_attachment_count: usize,
    pub locked_capability_count: usize,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct VoiceComposerSnapshotDiscardReduction {
    pub discard_snapshot: bool,
    pub clear_composer: bool,
    pub start_turn: bool,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct VoiceComposerLockState {
    pub attachment_edits_locked: bool,
    pub capability_edits_locked: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PreparedComposerTurnSubmitContext {
    pub thread_id: String,
    pub turn_id: String,
    pub pending_request_id: String,
    pub composer_execution_mode: ThreadComposerExecutionMode,
    pub selected_model: Option<String>,
    pub selected_provider: Option<String>,
    pub turn_model_provider: Option<String>,
    pub selected_mode: Option<ThreadMode>,
    pub reply_to_turn_id: Option<String>,
    pub mentioned_principal_ids: Vec<pioneer_protocol::PrincipalId>,
    pub permission_mode: TurnPermissionMode,
    pub execution_backend: Option<AgentExecutionBackend>,
    pub selected_reasoning_effort: Option<String>,
    pub selected_context_window: Option<u64>,
    pub selected_service_mode: Option<pioneer_protocol::NativeServiceModeSelection>,
    pub selected_context_authority: Option<String>,
    pub cli_runtime_options: Option<TurnCLIRuntimeOptions>,
    pub updated_at_unix: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedComposerThreadSnapshotUpdate {
    pub selected_model: Option<String>,
    pub selected_provider: Option<String>,
    pub selected_reasoning_effort: Option<String>,
    pub selected_context_window: Option<u64>,
    pub selected_service_mode: Option<pioneer_protocol::NativeServiceModeSelection>,
    pub selected_context_authority: Option<String>,
    pub user_text: String,
    pub updated_at_unix: i64,
}

#[derive(Debug, Clone)]
pub struct PreparedComposerTurnSubmitReduction {
    pub composer_upload_in_progress: bool,
    pub clear_composer_upload_error: bool,
    pub uploaded_attachment_artifacts: Vec<Option<ArtifactRef>>,
    pub clear_composer: bool,
    pub clear_thread_draft_id: String,
    pub thread_snapshot_update: PreparedComposerThreadSnapshotUpdate,
    pub promote_thread_from_draft_id: String,
    pub composer_execution_mode: ThreadComposerExecutionMode,
    pub local_turn_start_requested_event: crate::conversation::ConversationEvent,
    pub turn_start_params_plan: turn_start::TurnStartParamsPlan,
    pub send_context: turn_start::TurnStartSendContext,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepareComposerTurnFailureReduction {
    pub composer_upload_in_progress: bool,
    pub composer_upload_error: String,
    pub mark_uploading_attachments_failed_error: String,
}

pub trait ComposerTurnPrepareTransport: ArtifactUploadTransport {
    fn artifact_capabilities(
        &self,
        params: ArtifactCapabilitiesParams,
    ) -> Result<ArtifactCapabilitiesResponse>;
}

pub fn prepare_composer_turn<TTransport, TFileSystem>(
    transport: &TTransport,
    file_system: &TFileSystem,
    request: PrepareComposerTurnRequest,
) -> Result<PreparedComposerTurn>
where
    TTransport: ComposerTurnPrepareTransport,
    TFileSystem: ClientFileSystem + ?Sized,
{
    prepare_composer_payload(transport, file_system, request, true)
}

pub(super) fn prepare_composer_payload<
    TTransport: ComposerTurnPrepareTransport,
    TFileSystem: ClientFileSystem + ?Sized,
>(
    transport: &TTransport,
    file_system: &TFileSystem,
    request: PrepareComposerTurnRequest,
    for_turn: bool,
) -> Result<PreparedComposerTurn> {
    if request.workspace_id.trim().is_empty() {
        return Err(anyhow!(
            "workspace_id is required before uploading attachments"
        ));
    }

    let artifact_capabilities = artifact_capabilities_params_for_attachments(
        request.workspace_id.as_str(),
        !request.attachments.is_empty(),
    )
    .and_then(|params| transport.artifact_capabilities(params).ok());
    let upload_required = !for_turn
        || local_attachments_require_artifact_upload(
            request.endpoint_kind,
            artifact_capabilities.as_ref(),
        );
    let mut prepared_attachments = Vec::with_capacity(request.attachments.len());

    for (index, attachment) in request.attachments.into_iter().enumerate() {
        let artifact = if let Some(artifact) =
            crate::composer::attachments::uploaded_artifact_from_attachment(&attachment)
        {
            Some(artifact)
        } else if upload_required {
            let client_attachment_id = format!("{}_attachment_{index}", request.turn_id);
            Some(
                upload_artifact_file(
                    transport,
                    file_system,
                    ArtifactUploadFileRequest {
                        workspace_id: request.workspace_id.clone(),
                        thread_id: Some(request.thread_id.clone()),
                        planned_turn_id: for_turn.then(|| request.turn_id.clone()),
                        client_attachment_id,
                        path: ClientPath::new(attachment.path.clone()),
                        mime_type: None,
                    },
                )
                .with_context(|| {
                    format!(
                        "failed to upload `{}` before starting turn",
                        attachment.file_name
                    )
                })?,
            )
        } else {
            None
        };

        prepared_attachments.push(PreparedComposerAttachment {
            attachment,
            artifact,
        });
    }

    build_prepared_composer_turn_with_skill_selections(
        request.text,
        prepared_attachments,
        request.capabilities,
        request.skill_selections.as_slice(),
        &request.skill_picker,
    )
}

pub fn prepare_voice_composer_snapshot<TTransport, TFileSystem>(
    transport: &TTransport,
    file_system: &TFileSystem,
    request: PrepareVoiceComposerSnapshotRequest,
) -> Result<PreparedVoiceComposerSnapshot>
where
    TTransport: ComposerTurnPrepareTransport,
    TFileSystem: ClientFileSystem + ?Sized,
{
    let prepared = prepare_composer_turn(
        transport,
        file_system,
        PrepareComposerTurnRequest {
            workspace_id: request.workspace_id.clone(),
            thread_id: request.thread_id.clone(),
            turn_id: request.turn_id.clone(),
            endpoint_kind: if request
                .selected_mode
                .is_some_and(|mode| mode.is_tool_free())
            {
                None
            } else {
                request.endpoint_kind
            },
            text: String::new(),
            attachments: request.attachments,
            capabilities: request.capabilities,
            skill_selections: request.skill_selections,
            skill_picker: request.skill_picker,
        },
    )?;

    build_prepared_voice_composer_snapshot(
        PreparedVoiceComposerSnapshotContext {
            workspace_id: request.workspace_id,
            thread_id: request.thread_id,
            turn_id: request.turn_id,
            selected_model: request.selected_model,
            selected_provider: request.selected_provider,
            turn_model_provider: request.turn_model_provider,
            selected_mode: request.selected_mode,
            permission_mode: request.permission_mode,
            execution_backend: request.execution_backend,
            selected_reasoning_effort: request.selected_reasoning_effort,
            selected_context_window: request.selected_context_window,
            selected_service_mode: request.selected_service_mode.clone(),
            selected_context_authority: request.selected_context_authority.clone(),
            cli_runtime_options: request.cli_runtime_options,
        },
        prepared,
    )
}

#[derive(Debug, Clone, PartialEq)]
pub struct PreparedVoiceComposerSnapshotContext {
    pub workspace_id: String,
    pub thread_id: String,
    pub turn_id: String,
    pub selected_model: Option<String>,
    pub selected_provider: Option<String>,
    pub turn_model_provider: Option<String>,
    pub selected_mode: Option<ThreadMode>,
    pub permission_mode: TurnPermissionMode,
    pub execution_backend: Option<AgentExecutionBackend>,
    pub selected_reasoning_effort: Option<String>,
    pub selected_context_window: Option<u64>,
    pub selected_service_mode: Option<pioneer_protocol::NativeServiceModeSelection>,
    pub selected_context_authority: Option<String>,
    pub cli_runtime_options: Option<TurnCLIRuntimeOptions>,
}

pub fn build_prepared_voice_composer_snapshot(
    context: PreparedVoiceComposerSnapshotContext,
    prepared: PreparedComposerTurn,
) -> Result<PreparedVoiceComposerSnapshot> {
    if context.workspace_id.trim().is_empty() {
        return Err(anyhow!("workspace_id is required before starting voice"));
    }
    if context.thread_id.trim().is_empty() {
        return Err(anyhow!("thread_id is required before starting voice"));
    }
    if context.turn_id.trim().is_empty() {
        return Err(anyhow!("turn_id is required before starting voice"));
    }
    if prepared
        .input
        .iter()
        .any(|input| matches!(input, UserInput::Text { .. }))
    {
        return Err(anyhow!(
            "voice composer snapshot must not include text input; gateway transcript owns the user text"
        ));
    }

    let uploaded_attachment_artifacts = prepared
        .attachments
        .iter()
        .map(|prepared_attachment| prepared_attachment.artifact.clone())
        .collect::<Vec<_>>();
    let selected_mode = context.selected_mode.unwrap_or(ThreadMode::Agent);
    let message_mode = selected_mode == ThreadMode::Message;
    let capabilities = if selected_mode != ThreadMode::Agent {
        Vec::new()
    } else {
        prepared.capabilities
    };
    let selected_model = if message_mode {
        None
    } else {
        context.selected_model
    };
    let turn_model_provider = if message_mode {
        None
    } else {
        context.turn_model_provider
    };
    let execution_backend = if message_mode {
        None
    } else {
        context.execution_backend
    };
    let selected_reasoning_effort = if message_mode {
        None
    } else {
        context.selected_reasoning_effort
    };
    let cli_runtime_options = if selected_mode != ThreadMode::Agent {
        None
    } else if matches!(
        &execution_backend,
        Some(AgentExecutionBackend::CLIAgentRuntime { .. })
    ) {
        cli_runtime_options_with_reasoning_effort(
            context.cli_runtime_options,
            selected_reasoning_effort.clone(),
        )
    } else {
        context.cli_runtime_options
    };
    let locked_attachment_count = prepared.attachments.len();
    let locked_capability_count = capabilities.len();

    Ok(PreparedVoiceComposerSnapshot {
        context: VoiceTurnContext {
            service_mode: if message_mode
                || matches!(
                    &execution_backend,
                    Some(AgentExecutionBackend::CLIAgentRuntime { .. })
                ) {
                None
            } else {
                context.selected_service_mode
            },
            context_authority: if message_mode
                || matches!(
                    &execution_backend,
                    Some(AgentExecutionBackend::CLIAgentRuntime { .. })
                ) {
                None
            } else {
                context.selected_context_authority
            },
            context_window: if message_mode
                || matches!(
                    &execution_backend,
                    Some(AgentExecutionBackend::CLIAgentRuntime { .. })
                ) {
                None
            } else {
                context.selected_context_window
            },
            workspace_id: context.workspace_id,
            thread_id: context.thread_id,
            turn_id: context.turn_id,
            prepared_input: prepared.input,
            capabilities,
            model: selected_model,
            model_provider: turn_model_provider,
            sandbox_policy: None,
            mode: Some(selected_mode),
            execution_backend,
            reasoning: turn_start::turn_reasoning_selection_from_effort(selected_reasoning_effort),
            permission_profile: (selected_mode == ThreadMode::Agent).then(|| {
                composer_permissions::turn_permission_profile_selection_from_composer_mode(
                    context.permission_mode,
                )
            }),
            cli_runtime_options,
        },
        attachments: prepared.attachments,
        uploaded_attachment_artifacts,
        locked_attachment_count,
        locked_capability_count,
    })
}

pub fn reduce_prepared_voice_composer_snapshot_cancel(
    _snapshot: PreparedVoiceComposerSnapshot,
) -> VoiceComposerSnapshotDiscardReduction {
    VoiceComposerSnapshotDiscardReduction {
        discard_snapshot: true,
        clear_composer: false,
        start_turn: false,
    }
}

pub fn voice_composer_lock_state(active_voice_snapshot: bool) -> VoiceComposerLockState {
    VoiceComposerLockState {
        attachment_edits_locked: active_voice_snapshot,
        capability_edits_locked: active_voice_snapshot,
    }
}

pub fn build_prepared_composer_turn(
    text: String,
    prepared_attachments: Vec<PreparedComposerAttachment>,
    capabilities: Vec<ComposerCapability>,
) -> PreparedComposerTurn {
    let text_preparation = turn_start::prepare_text_turn(text.as_str());
    let input = turn_input_from_prepared_composer(text.as_str(), prepared_attachments.as_slice());
    let turn_capabilities = turn_capabilities_from_composer_capabilities(capabilities.as_slice());
    let user_text = user_message_preview_from_prepared_composer(
        text_preparation.user_text.as_str(),
        prepared_attachments.as_slice(),
    );
    let user_message_text = text_preparation.user_message_text;
    let mut user_attachments =
        user_message_attachments_from_prepared_composer(prepared_attachments.as_slice());
    user_attachments.extend(user_message_attachments_from_composer_capabilities(
        capabilities.as_slice(),
    ));

    PreparedComposerTurn {
        input,
        capabilities: turn_capabilities,
        user_text,
        user_message_text,
        user_attachments,
        attachments: prepared_attachments,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedComposerSkillSelections {
    pub capabilities: Vec<TurnCapability>,
    pub user_attachments: Vec<UserMessageAttachment>,
}

pub fn prepare_composer_skill_selections(
    selections: &[ComposerSkillSelection],
    picker: &ComposerSkillPickerProjection,
) -> Result<PreparedComposerSkillSelections> {
    let mut seen_selection_keys = HashSet::new();
    let mut seen_skill_ids = HashSet::new();
    let full_pack_ids = selections
        .iter()
        .filter_map(|selection| match selection {
            ComposerSkillSelection::SkillPack { pack_id } => Some(pack_id.clone()),
            ComposerSkillSelection::Skill { .. } => None,
        })
        .collect::<HashSet<_>>();

    for selection in selections {
        if !seen_selection_keys.insert(selection.key()) {
            return Err(anyhow!(
                "duplicate Composer skill selection `{}`",
                selection.key()
            ));
        }
        if let ComposerSkillSelection::Skill {
            pack_id: Some(pack_id),
            ..
        } = selection
            && full_pack_ids.contains(pack_id)
        {
            return Err(anyhow!(
                "skill pack `{pack_id}` cannot be selected together with one of its children"
            ));
        }
    }

    let mut capabilities = Vec::with_capacity(selections.len());
    let mut user_attachments = Vec::with_capacity(selections.len());
    for selection in selections {
        match selection {
            ComposerSkillSelection::SkillPack { pack_id } => {
                let pack = picker
                    .packs
                    .iter()
                    .find(|pack| &pack.pack_id == pack_id)
                    .filter(|pack| pack.selectable && !pack.children.is_empty())
                    .ok_or_else(|| anyhow!("skill pack `{pack_id}` is not selectable"))?;
                capabilities.push(TurnCapability {
                    id: pioneer_protocol::skill_pack_capability_key(pack_id),
                    kind: TurnCapabilityKind::SkillPack {
                        pack_id: pack_id.clone(),
                    },
                    label: non_empty_label(pack.label.as_str()),
                });
                user_attachments.push(UserMessageAttachment::SkillPack {
                    capability: TurnSkillPackCapabilitySummary {
                        pack_id: pack_id.clone(),
                        label: pack.label.clone(),
                    },
                });
            }
            ComposerSkillSelection::Skill { skill_id, pack_id } => {
                if !seen_skill_ids.insert(skill_id.clone()) {
                    return Err(anyhow!("skill `{skill_id}` is selected more than once"));
                }

                let (skill, pack) = match pack_id {
                    Some(pack_id) => {
                        let pack = picker
                            .packs
                            .iter()
                            .find(|pack| &pack.pack_id == pack_id)
                            .ok_or_else(|| anyhow!("skill pack `{pack_id}` is not available"))?;
                        let child = pack
                            .children
                            .iter()
                            .find(|child| &child.skill.skill_id == skill_id)
                            .filter(|child| child.skill.selectable)
                            .ok_or_else(|| {
                                anyhow!("skill `{skill_id}` is not selectable in pack `{pack_id}`")
                            })?;
                        (
                            &child.skill,
                            Some(TurnSkillPackPresentationSummary {
                                pack_id: pack_id.clone(),
                                label: pack.label.clone(),
                            }),
                        )
                    }
                    None => {
                        let skill = picker
                            .standalone
                            .iter()
                            .find(|skill| &skill.skill_id == skill_id)
                            .filter(|skill| skill.selectable)
                            .ok_or_else(|| {
                                anyhow!("standalone skill `{skill_id}` is not selectable")
                            })?;
                        (skill, None)
                    }
                };

                capabilities.push(TurnCapability {
                    id: pioneer_protocol::skill_capability_key(skill_id),
                    kind: TurnCapabilityKind::Skill {
                        skill_id: skill_id.clone(),
                        pack_id: pack_id.clone(),
                    },
                    label: non_empty_label(skill.label.as_str()),
                });
                user_attachments.push(UserMessageAttachment::Skill {
                    capability: TurnSkillCapabilitySummary {
                        skill_id: skill_id.clone(),
                        label: skill.label.clone(),
                        owner: skill.owner.clone(),
                        slug: skill.slug.clone(),
                        source_kind: skill.source_kind.clone(),
                        pack,
                    },
                });
            }
        }
    }

    Ok(PreparedComposerSkillSelections {
        capabilities,
        user_attachments,
    })
}

pub fn build_prepared_composer_turn_with_skill_selections(
    text: String,
    prepared_attachments: Vec<PreparedComposerAttachment>,
    capabilities: Vec<ComposerCapability>,
    skill_selections: &[ComposerSkillSelection],
    skill_picker: &ComposerSkillPickerProjection,
) -> Result<PreparedComposerTurn> {
    let skill_preparation = prepare_composer_skill_selections(skill_selections, skill_picker)?;
    let mut prepared = build_prepared_composer_turn(text, prepared_attachments, capabilities);

    let mut capability_ids = prepared
        .capabilities
        .iter()
        .map(|capability| capability.id.clone())
        .collect::<HashSet<_>>();
    for capability in &skill_preparation.capabilities {
        if !capability_ids.insert(capability.id.clone()) {
            return Err(anyhow!(
                "Composer capability `{}` is selected more than once",
                capability.id
            ));
        }
    }

    let legacy_skill_ids = prepared
        .capabilities
        .iter()
        .filter_map(|capability| match &capability.kind {
            TurnCapabilityKind::Skill { skill_id, .. } => Some(skill_id),
            TurnCapabilityKind::Plugin { .. }
            | TurnCapabilityKind::App { .. }
            | TurnCapabilityKind::SkillPack { .. }
            | TurnCapabilityKind::McpServer { .. }
            | TurnCapabilityKind::McpTool { .. } => None,
        })
        .collect::<HashSet<_>>();
    for full_pack_id in skill_selections
        .iter()
        .filter_map(|selection| match selection {
            ComposerSkillSelection::SkillPack { pack_id } => Some(pack_id),
            ComposerSkillSelection::Skill { .. } => None,
        })
    {
        let pack = skill_picker
            .packs
            .iter()
            .find(|pack| &pack.pack_id == full_pack_id)
            .expect("validated skill pack selection");
        if let Some(child) = pack
            .children
            .iter()
            .find(|child| legacy_skill_ids.contains(&child.skill.skill_id))
        {
            return Err(anyhow!(
                "skill pack `{full_pack_id}` cannot be selected with child `{}`",
                child.skill.skill_id
            ));
        }
    }

    prepared.capabilities.extend(skill_preparation.capabilities);
    prepared
        .user_attachments
        .extend(skill_preparation.user_attachments);
    Ok(prepared)
}

fn non_empty_label(label: &str) -> Option<String> {
    (!label.trim().is_empty()).then(|| label.to_owned())
}

pub fn reduce_prepared_composer_turn_submit_success(
    context: PreparedComposerTurnSubmitContext,
    prepared: PreparedComposerTurn,
) -> PreparedComposerTurnSubmitReduction {
    let selected_mode = context.selected_mode.unwrap_or(ThreadMode::Agent);
    let native_context = selected_mode != ThreadMode::Message
        && !matches!(
            &context.execution_backend,
            Some(AgentExecutionBackend::CLIAgentRuntime { .. })
        );
    let selected_service_mode = native_context
        .then_some(context.selected_service_mode)
        .flatten();
    let selected_context_window = native_context
        .then_some(context.selected_context_window)
        .flatten();
    let selected_context_authority =
        selected_context_window.and(context.selected_context_authority);

    let uploaded_attachment_artifacts = prepared
        .attachments
        .iter()
        .map(|prepared_attachment| prepared_attachment.artifact.clone())
        .collect::<Vec<_>>();
    let send_context = turn_start::TurnStartSendContext {
        thread_id: context.thread_id.clone(),
        turn_id: context.turn_id.clone(),
        pending_request_id: context.pending_request_id.clone(),
        mode: selected_mode,
    };
    let selected_reasoning_effort = context.selected_reasoning_effort.clone();
    let reasoning =
        turn_start::turn_reasoning_selection_from_effort(selected_reasoning_effort.clone());
    let cli_runtime_options = if matches!(
        &context.execution_backend,
        Some(AgentExecutionBackend::CLIAgentRuntime { .. })
    ) {
        cli_runtime_options_with_reasoning_effort(
            context.cli_runtime_options,
            selected_reasoning_effort.clone(),
        )
    } else {
        context.cli_runtime_options
    };

    PreparedComposerTurnSubmitReduction {
        composer_upload_in_progress: false,
        clear_composer_upload_error: true,
        uploaded_attachment_artifacts,
        clear_composer: true,
        clear_thread_draft_id: context.thread_id.clone(),
        thread_snapshot_update: PreparedComposerThreadSnapshotUpdate {
            selected_model: context.selected_model.clone(),
            selected_provider: context.selected_provider.clone(),
            selected_reasoning_effort,
            selected_context_window,
            selected_service_mode: selected_service_mode.clone(),
            selected_context_authority: selected_context_authority.clone(),
            user_text: prepared.user_text.clone(),
            updated_at_unix: context.updated_at_unix,
        },
        promote_thread_from_draft_id: context.thread_id.clone(),
        composer_execution_mode: context.composer_execution_mode,
        local_turn_start_requested_event: turn_start::local_turn_start_requested_event(
            context.thread_id.clone(),
            context.turn_id.clone(),
            context.pending_request_id.clone(),
            selected_mode,
            prepared.user_message_text.clone(),
            prepared.user_attachments.clone(),
        ),
        turn_start_params_plan: turn_start::TurnStartParamsPlan {
            service_mode: selected_service_mode,
            context_authority: selected_context_authority,
            context_window: selected_context_window,
            thread_id: context.thread_id,
            turn_id: context.turn_id,
            input: prepared.input,
            capabilities: prepared.capabilities,
            model: context.selected_model,
            model_provider: context.turn_model_provider,
            mode: Some(selected_mode),
            agent_launch: None,
            reply_to_turn_id: context.reply_to_turn_id,
            mentioned_principal_ids: context.mentioned_principal_ids,
            execution_backend: context.execution_backend,
            reasoning,
            permission_profile:
                composer_permissions::turn_permission_profile_selection_from_composer_mode(
                    context.permission_mode,
                ),
            cli_runtime_options,
        },
        send_context,
    }
}

fn cli_runtime_options_with_reasoning_effort(
    options: Option<TurnCLIRuntimeOptions>,
    selected_reasoning_effort: Option<String>,
) -> Option<TurnCLIRuntimeOptions> {
    let Some(effort) = turn_start::turn_reasoning_selection_from_effort(selected_reasoning_effort)
        .map(|selection| selection.effort)
    else {
        return options;
    };

    let mut options = options.unwrap_or(TurnCLIRuntimeOptions {
        sandbox: None,
        effort: None,
        personality: None,
        summary: None,
        steer_if_active: None,
    });
    options.effort = Some(effort);
    Some(options)
}

pub fn reduce_prepare_composer_turn_failure(
    error: impl Into<String>,
) -> PrepareComposerTurnFailureReduction {
    let error = error.into();
    PrepareComposerTurnFailureReduction {
        composer_upload_in_progress: false,
        composer_upload_error: error.clone(),
        mark_uploading_attachments_failed_error: error,
    }
}

pub fn artifact_capabilities_params_for_attachments(
    workspace_id: &str,
    has_attachments: bool,
) -> Option<ArtifactCapabilitiesParams> {
    has_attachments.then(|| ArtifactCapabilitiesParams {
        workspace_id: workspace_id.to_owned(),
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComposerSubmitAvailabilityInput<'a> {
    pub gateway_connected: bool,
    pub upload_in_progress: bool,
    pub has_active_thread: bool,
    pub selected_mode: ThreadMode,
    pub has_complete_model_selection: bool,
    pub conversation_can_submit: bool,
    pub text: &'a str,
    pub has_attachments: bool,
    pub has_capabilities: bool,
}

/// Content-independent prerequisites shared by Send and startup observation.
/// An upload or an executing turn is user work, not unfinished application setup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComposerSubmissionPrerequisites {
    pub gateway_connected: bool,
    pub has_active_thread: bool,
    pub selected_mode: ThreadMode,
    pub has_complete_model_selection: bool,
}

pub fn composer_submission_prerequisites_met(input: ComposerSubmissionPrerequisites) -> bool {
    input.gateway_connected
        && input.has_active_thread
        && (input.selected_mode == ThreadMode::Message || input.has_complete_model_selection)
}

pub fn can_submit_composer_message(input: ComposerSubmitAvailabilityInput<'_>) -> bool {
    if (input.selected_mode == ThreadMode::Speech && input.has_attachments)
        || (matches!(input.selected_mode, ThreadMode::Video | ThreadMode::Speech)
            && input.text.trim().is_empty())
    {
        return false;
    }
    let policy = super::state_machine::ComposerModePolicy::for_mode(input.selected_mode);
    let is_message = input.selected_mode == ThreadMode::Message;
    composer_submission_prerequisites_met(ComposerSubmissionPrerequisites {
        gateway_connected: input.gateway_connected,
        has_active_thread: input.has_active_thread,
        selected_mode: input.selected_mode,
        has_complete_model_selection: input.has_complete_model_selection,
    }) && !input.upload_in_progress
        && (is_message || input.conversation_can_submit)
        && composer_has_sendable_content(
            input.text,
            input.has_attachments,
            policy.allows_tools && input.has_capabilities,
        )
}

pub fn composer_has_sendable_content(
    text: &str,
    has_attachments: bool,
    has_capabilities: bool,
) -> bool {
    !text.trim().is_empty() || has_attachments || has_capabilities
}

pub fn local_attachments_require_artifact_upload(
    endpoint_kind: Option<GatewayEndpointKind>,
    capabilities: Option<&ArtifactCapabilitiesResponse>,
) -> bool {
    if capabilities.is_some_and(|capabilities| capabilities.upload.required_for_local_paths) {
        return true;
    }

    !matches!(endpoint_kind, Some(GatewayEndpointKind::Local)) || capabilities.is_none()
}

pub fn mark_pending_composer_attachments_uploading(attachments: &mut [ComposerAttachment]) -> bool {
    let mut changed = false;
    for attachment in attachments {
        if !matches!(
            attachment.upload_state,
            ComposerAttachmentUploadState::Uploaded { .. }
        ) {
            attachment.upload_state = ComposerAttachmentUploadState::Uploading;
            changed = true;
        }
    }
    changed
}

pub fn mark_uploading_composer_attachments_failed(
    attachments: &mut [ComposerAttachment],
    error: impl AsRef<str>,
) -> bool {
    let error = error.as_ref();
    let mut changed = false;
    for attachment in attachments {
        if matches!(
            attachment.upload_state,
            ComposerAttachmentUploadState::Uploading
        ) {
            attachment.upload_state = ComposerAttachmentUploadState::Failed {
                error: error.to_owned(),
            };
            changed = true;
        }
    }
    changed
}

pub fn apply_uploaded_composer_attachment_artifacts(
    attachments: &mut [ComposerAttachment],
    artifacts: impl IntoIterator<Item = Option<ArtifactRef>>,
) -> bool {
    let mut changed = false;
    for (attachment, artifact) in attachments.iter_mut().zip(artifacts) {
        if let Some(artifact) = artifact {
            attachment.upload_state = ComposerAttachmentUploadState::Uploaded { artifact };
            changed = true;
        }
    }
    changed
}

pub fn turn_input_from_prepared_composer(
    text: &str,
    attachments: &[PreparedComposerAttachment],
) -> Vec<UserInput> {
    let mut input = turn_start::text_user_input(text)
        .into_iter()
        .collect::<Vec<_>>();

    for prepared in attachments {
        if let Some(artifact) = prepared.artifact.as_ref() {
            input.push(UserInput::Artifact {
                artifact_id: artifact.artifact_id.clone(),
                version_id: artifact.version_id.clone(),
            });
        } else {
            input.push(local_user_input_from_attachment(&prepared.attachment));
        }
    }

    input
}

pub fn turn_input_from_composer_attachments(
    text: &str,
    attachments: &[ComposerAttachment],
) -> Vec<UserInput> {
    let mut input = turn_start::text_user_input(text)
        .into_iter()
        .collect::<Vec<_>>();

    for attachment in attachments {
        input.push(local_user_input_from_attachment(attachment));
    }

    input
}

pub fn local_user_input_from_attachment(attachment: &ComposerAttachment) -> UserInput {
    match attachment.kind {
        ComposerAttachmentKind::Image => UserInput::LocalImage {
            path: attachment.path.clone(),
        },
        ComposerAttachmentKind::Audio => UserInput::LocalAudio {
            path: attachment.path.clone(),
        },
        ComposerAttachmentKind::Video => UserInput::LocalVideo {
            path: attachment.path.clone(),
        },
        ComposerAttachmentKind::File => UserInput::LocalFile {
            path: attachment.path.clone(),
        },
    }
}

pub fn user_message_attachments_from_prepared_composer(
    attachments: &[PreparedComposerAttachment],
) -> Vec<UserMessageAttachment> {
    attachments
        .iter()
        .map(user_message_attachment_from_prepared_attachment)
        .collect()
}

pub fn user_message_attachment_from_prepared_attachment(
    prepared: &PreparedComposerAttachment,
) -> UserMessageAttachment {
    if let Some(artifact) = prepared.artifact.as_ref() {
        UserMessageAttachment::Artifact {
            artifact: artifact.clone(),
        }
    } else {
        local_user_message_attachment_from_attachment(&prepared.attachment)
    }
}

pub fn local_user_message_attachment_from_attachment(
    attachment: &ComposerAttachment,
) -> UserMessageAttachment {
    match attachment.kind {
        ComposerAttachmentKind::Image => UserMessageAttachment::LocalImage {
            path: attachment.path.clone(),
        },
        ComposerAttachmentKind::Audio => UserMessageAttachment::LocalAudio {
            path: attachment.path.clone(),
        },
        ComposerAttachmentKind::Video => UserMessageAttachment::LocalVideo {
            path: attachment.path.clone(),
        },
        ComposerAttachmentKind::File => UserMessageAttachment::LocalFile {
            path: attachment.path.clone(),
        },
    }
}

pub fn user_message_preview_from_prepared_composer(
    text: &str,
    attachments: &[PreparedComposerAttachment],
) -> String {
    let mut body_lines = Vec::new();
    let trimmed = text.trim();
    if !trimmed.is_empty() {
        body_lines.push(trimmed.to_owned());
    }

    let attachment_names = attachments
        .iter()
        .map(|prepared| {
            let display_name = prepared
                .artifact
                .as_ref()
                .map(|artifact| artifact.display_name.as_str())
                .filter(|display_name| !display_name.trim().is_empty())
                .unwrap_or(prepared.attachment.file_name.as_str());
            if display_name.trim().is_empty() {
                attachment_name_from_reference(prepared.attachment.path.as_str())
            } else {
                display_name.to_owned()
            }
        })
        .filter(|name| !name.trim().is_empty())
        .collect::<Vec<_>>();

    if !attachment_names.is_empty() {
        body_lines.push(attachment_names.join(", "));
    }

    body_lines.join("\n")
}

pub fn attachment_name_from_reference(reference: &str) -> String {
    if reference.contains("://") || reference.starts_with("data:") {
        let without_query = reference
            .split_once('?')
            .map_or(reference, |(value, _)| value);
        let without_fragment = without_query
            .split_once('#')
            .map_or(without_query, |(value, _)| value);
        let candidate = without_fragment
            .rsplit('/')
            .next()
            .unwrap_or(without_fragment);
        if candidate.is_empty() {
            reference.to_owned()
        } else {
            candidate.to_owned()
        }
    } else {
        std::path::Path::new(reference)
            .file_name()
            .and_then(|value| value.to_str())
            .map(str::to_owned)
            .unwrap_or_else(|| reference.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composer::attachments::{ComposerAttachmentKind, ComposerAttachmentUploadState};
    use crate::composer::capabilities::{
        ComposerCapability, ComposerCapabilityKind, SelectableSkillCapability,
        SkillCapabilityUnavailableReason,
    };
    use crate::composer::skill_selection::{
        SelectablePackedSkillCapability, SelectableSkillPackCapability,
    };
    use crate::platform::{ClientFileMetadata, ClientFileSystem, ClientPath};
    use crate::{ClientError, ClientResult};
    use pioneer_protocol::{
        ArtifactCapabilitiesResponse, ArtifactKind, ArtifactStatus, ArtifactUploadAbortParams,
        ArtifactUploadAbortResponse, ArtifactUploadCapabilities,
        ArtifactUploadChunkAckNotification, ArtifactUploadFinishParams,
        ArtifactUploadFinishResponse, ArtifactUploadStartParams, ArtifactUploadStartResponse,
        SkillId, SkillPackId,
    };
    use std::sync::Mutex;

    fn attachment(path: &str, upload_state: ComposerAttachmentUploadState) -> ComposerAttachment {
        ComposerAttachment {
            path: path.to_owned(),
            file_name: path.to_owned(),
            kind: ComposerAttachmentKind::File,
            upload_state,
        }
    }

    fn artifact_ref(id: &str) -> ArtifactRef {
        ArtifactRef {
            artifact_id: id.to_owned(),
            version_id: Some(format!("{id}_v1")),
            display_name: format!("{id}.txt"),
            kind: ArtifactKind::File,
            mime_type: Some("text/plain".to_owned()),
            size_bytes: Some(5),
            sha256: Some("a".repeat(64)),
            status: ArtifactStatus::Ready,
            preview: None,
        }
    }

    fn capabilities(required_for_local_paths: bool) -> ArtifactCapabilitiesResponse {
        ArtifactCapabilitiesResponse {
            upload: ArtifactUploadCapabilities {
                required_for_local_paths,
                recommended_chunk_size_bytes: 1024,
                max_chunk_size_bytes: 1024,
                max_file_size_bytes: 1024 * 1024,
                max_files_per_turn: 16,
            },
        }
    }

    fn skill_picker() -> ComposerSkillPickerProjection {
        let pack_id = SkillPackId::new("P".repeat(21)).expect("pack id");
        ComposerSkillPickerProjection {
            standalone: vec![selectable_skill('S', "standalone")],
            packs: vec![SelectableSkillPackCapability {
                key: pioneer_protocol::skill_pack_capability_key(&pack_id),
                pack_id: pack_id.clone(),
                label: "writer-pack".to_owned(),
                children: vec![SelectablePackedSkillCapability {
                    pack_id,
                    member_key: "writer".to_owned(),
                    skill: selectable_skill('C', "writer"),
                }],
                selectable: true,
            }],
        }
    }

    fn selectable_skill(character: char, slug: &str) -> SelectableSkillCapability {
        let skill_id = SkillId::new(character.to_string().repeat(21)).expect("skill id");
        SelectableSkillCapability {
            key: pioneer_protocol::skill_capability_key(&skill_id),
            skill_id,
            label: slug.to_owned(),
            display_name: slug.to_owned(),
            description: String::new(),
            owner: Some("pioneer".to_owned()),
            slug: slug.to_owned(),
            source_kind: "user".to_owned(),
            selectable: true,
            unavailable_reason: None::<SkillCapabilityUnavailableReason>,
        }
    }

    #[test]
    fn skill_selection_preparation_preserves_full_partial_and_standalone_intent() {
        let picker = skill_picker();
        let pack_id = picker.packs[0].pack_id.clone();
        let child_id = picker.packs[0].children[0].skill.skill_id.clone();
        let standalone_id = picker.standalone[0].skill_id.clone();

        let full = prepare_composer_skill_selections(
            &[ComposerSkillSelection::SkillPack {
                pack_id: pack_id.clone(),
            }],
            &picker,
        )
        .expect("full pack preparation");
        assert!(matches!(
            full.capabilities.as_slice(),
            [TurnCapability {
                kind: TurnCapabilityKind::SkillPack { pack_id: actual },
                ..
            }] if actual == &pack_id
        ));
        assert!(matches!(
            full.user_attachments.as_slice(),
            [UserMessageAttachment::SkillPack { capability }]
                if capability.pack_id == pack_id && capability.label == "writer-pack"
        ));

        let partial = prepare_composer_skill_selections(
            &[ComposerSkillSelection::Skill {
                skill_id: child_id.clone(),
                pack_id: Some(pack_id.clone()),
            }],
            &picker,
        )
        .expect("packed child preparation");
        assert!(matches!(
            partial.capabilities.as_slice(),
            [TurnCapability {
                kind: TurnCapabilityKind::Skill {
                    skill_id: actual_skill,
                    pack_id: Some(actual_pack),
                },
                ..
            }] if actual_skill == &child_id && actual_pack == &pack_id
        ));
        assert!(matches!(
            partial.user_attachments.as_slice(),
            [UserMessageAttachment::Skill { capability }]
                if capability.skill_id == child_id
                    && capability.pack.as_ref().is_some_and(|pack| pack.pack_id == pack_id)
        ));

        let standalone = prepare_composer_skill_selections(
            &[ComposerSkillSelection::Skill {
                skill_id: standalone_id.clone(),
                pack_id: None,
            }],
            &picker,
        )
        .expect("standalone preparation");
        assert!(matches!(
            standalone.capabilities.as_slice(),
            [TurnCapability {
                kind: TurnCapabilityKind::Skill {
                    skill_id: actual,
                    pack_id: None,
                },
                ..
            }] if actual == &standalone_id
        ));
        assert!(matches!(
            standalone.user_attachments.as_slice(),
            [UserMessageAttachment::Skill { capability }] if capability.pack.is_none()
        ));
    }

    #[test]
    fn skill_selection_preparation_rejects_mixed_parent_and_child() {
        let picker = skill_picker();
        let pack_id = picker.packs[0].pack_id.clone();
        let child_id = picker.packs[0].children[0].skill.skill_id.clone();
        let result = prepare_composer_skill_selections(
            &[
                ComposerSkillSelection::SkillPack {
                    pack_id: pack_id.clone(),
                },
                ComposerSkillSelection::Skill {
                    skill_id: child_id,
                    pack_id: Some(pack_id),
                },
            ],
            &picker,
        );
        assert!(result.is_err());
    }

    #[test]
    fn text_and_voice_share_exact_skill_selection_capabilities() {
        let picker = skill_picker();
        let selections = vec![
            ComposerSkillSelection::SkillPack {
                pack_id: picker.packs[0].pack_id.clone(),
            },
            ComposerSkillSelection::Skill {
                skill_id: picker.standalone[0].skill_id.clone(),
                pack_id: None,
            },
        ];
        let text = build_prepared_composer_turn_with_skill_selections(
            "hello".to_owned(),
            Vec::new(),
            Vec::new(),
            selections.as_slice(),
            &picker,
        )
        .expect("text preparation");
        let voice_prepared = build_prepared_composer_turn_with_skill_selections(
            String::new(),
            Vec::new(),
            Vec::new(),
            selections.as_slice(),
            &picker,
        )
        .expect("voice preparation");
        let voice =
            build_prepared_voice_composer_snapshot(voice_snapshot_context(), voice_prepared)
                .expect("voice snapshot");

        assert_eq!(voice.context.capabilities, text.capabilities);
        assert_eq!(text.user_attachments.len(), 2);
    }

    #[test]
    fn message_voice_snapshot_clears_execution_only_context() {
        let mut context = voice_snapshot_context();
        context.selected_mode = Some(ThreadMode::Message);
        context.selected_model = Some("stale-model".to_owned());
        context.turn_model_provider = Some("stale-provider".to_owned());
        context.execution_backend = Some(AgentExecutionBackend::ApiProvider {
            provider: "stale-provider".to_owned(),
        });
        context.selected_reasoning_effort = Some("high".to_owned());
        context.cli_runtime_options = Some(TurnCLIRuntimeOptions {
            sandbox: None,
            effort: Some("high".to_owned()),
            personality: None,
            summary: None,
            steer_if_active: None,
        });

        let skill_id = SkillId::new("S".repeat(21)).expect("skill id");
        let snapshot = build_prepared_voice_composer_snapshot(
            context,
            build_prepared_composer_turn(
                String::new(),
                Vec::new(),
                vec![ComposerCapability {
                    id: pioneer_protocol::skill_capability_key(&skill_id),
                    label: "stale skill".to_owned(),
                    kind: ComposerCapabilityKind::Skill {
                        skill_id,
                        owner: None,
                        slug: "stale-skill".to_owned(),
                        source_kind: "test".to_owned(),
                    },
                }],
            ),
        )
        .expect("message voice snapshot");

        assert_eq!(snapshot.context.mode, Some(ThreadMode::Message));
        assert!(snapshot.context.model.is_none());
        assert!(snapshot.context.model_provider.is_none());
        assert!(snapshot.context.execution_backend.is_none());
        assert!(snapshot.context.reasoning.is_none());
        assert!(snapshot.context.permission_profile.is_none());
        assert!(snapshot.context.cli_runtime_options.is_none());
        assert!(snapshot.context.capabilities.is_empty());
    }

    fn voice_snapshot_context() -> PreparedVoiceComposerSnapshotContext {
        PreparedVoiceComposerSnapshotContext {
            workspace_id: "ws_1".to_owned(),
            thread_id: "thread_1".to_owned(),
            turn_id: "turn_1".to_owned(),
            selected_model: Some("gpt-5".to_owned()),
            selected_provider: Some("openai".to_owned()),
            turn_model_provider: Some("openai".to_owned()),
            selected_mode: Some(ThreadMode::Agent),
            permission_mode: TurnPermissionMode::Supervised,
            execution_backend: None,
            selected_reasoning_effort: None,
            selected_context_window: None,
            selected_service_mode: None,
            selected_context_authority: None,
            cli_runtime_options: None,
        }
    }

    #[test]
    fn artifact_capabilities_params_are_only_needed_when_attachments_exist() {
        assert!(artifact_capabilities_params_for_attachments("ws_1", false).is_none());

        let params = artifact_capabilities_params_for_attachments("ws_1", true)
            .expect("capability query params");

        assert_eq!(params.workspace_id, "ws_1");
    }

    #[test]
    fn composer_content_gate_allows_text_attachment_or_capability() {
        assert!(composer_has_sendable_content("", false, true));
        assert!(composer_has_sendable_content("   ", true, false));
        assert!(composer_has_sendable_content("hello", false, false));
        assert!(!composer_has_sendable_content("   ", false, false));
    }

    #[test]
    fn composer_submit_availability_requires_ready_shell_and_sendable_content() {
        let ready = ComposerSubmitAvailabilityInput {
            gateway_connected: true,
            upload_in_progress: false,
            has_active_thread: true,
            selected_mode: ThreadMode::Agent,
            has_complete_model_selection: true,
            conversation_can_submit: true,
            text: "hello",
            has_attachments: false,
            has_capabilities: false,
        };

        assert!(can_submit_composer_message(ready));
        let image = ComposerSubmitAvailabilityInput {
            selected_mode: ThreadMode::Image,
            ..ready
        };
        assert!(can_submit_composer_message(image));
        assert!(can_submit_composer_message(
            ComposerSubmitAvailabilityInput {
                has_attachments: true,
                text: "",
                ..image
            }
        ));
        assert!(!can_submit_composer_message(
            ComposerSubmitAvailabilityInput {
                text: "  ",
                ..image
            }
        ));
        assert!(!can_submit_composer_message(
            ComposerSubmitAvailabilityInput {
                gateway_connected: false,
                ..ready
            }
        ));
        assert!(!can_submit_composer_message(
            ComposerSubmitAvailabilityInput {
                upload_in_progress: true,
                ..ready
            }
        ));
        assert!(!can_submit_composer_message(
            ComposerSubmitAvailabilityInput {
                has_active_thread: false,
                ..ready
            }
        ));
        assert!(!can_submit_composer_message(
            ComposerSubmitAvailabilityInput {
                has_complete_model_selection: false,
                ..ready
            }
        ));
        assert!(!can_submit_composer_message(
            ComposerSubmitAvailabilityInput {
                conversation_can_submit: false,
                ..ready
            }
        ));
        assert!(!can_submit_composer_message(
            ComposerSubmitAvailabilityInput {
                text: "   ",
                ..ready
            }
        ));
        assert!(can_submit_composer_message(
            ComposerSubmitAvailabilityInput {
                text: "   ",
                has_attachments: true,
                ..ready
            }
        ));

        assert!(can_submit_composer_message(
            ComposerSubmitAvailabilityInput {
                selected_mode: ThreadMode::Message,
                has_complete_model_selection: false,
                conversation_can_submit: false,
                text: "ordinary message",
                ..ready
            }
        ));
        assert!(!can_submit_composer_message(
            ComposerSubmitAvailabilityInput {
                selected_mode: ThreadMode::Message,
                has_complete_model_selection: false,
                conversation_can_submit: false,
                text: "   ",
                has_capabilities: true,
                ..ready
            }
        ));
    }

    #[test]
    fn startup_prerequisites_ignore_content_uploads_and_an_executing_turn() {
        for mode in [ThreadMode::Chat, ThreadMode::Agent, ThreadMode::Message] {
            let prerequisites = ComposerSubmissionPrerequisites {
                gateway_connected: true,
                has_active_thread: true,
                selected_mode: mode,
                has_complete_model_selection: mode != ThreadMode::Message,
            };
            assert!(composer_submission_prerequisites_met(prerequisites));
            assert!(!can_submit_composer_message(
                ComposerSubmitAvailabilityInput {
                    gateway_connected: true,
                    has_active_thread: true,
                    selected_mode: mode,
                    has_complete_model_selection: prerequisites.has_complete_model_selection,
                    upload_in_progress: true,
                    conversation_can_submit: false,
                    text: "",
                    has_attachments: false,
                    has_capabilities: false,
                }
            ));
            assert!(!composer_submission_prerequisites_met(
                ComposerSubmissionPrerequisites {
                    gateway_connected: false,
                    ..prerequisites
                }
            ));
        }
    }

    #[test]
    fn remote_gateway_requires_artifact_upload_even_when_capability_is_permissive() {
        let caps = capabilities(false);

        assert!(local_attachments_require_artifact_upload(
            Some(GatewayEndpointKind::Remote),
            Some(&caps)
        ));
        assert!(local_attachments_require_artifact_upload(None, Some(&caps)));
        assert!(!local_attachments_require_artifact_upload(
            Some(GatewayEndpointKind::Local),
            Some(&caps)
        ));
    }

    #[test]
    fn missing_capability_response_falls_back_to_upload() {
        assert!(local_attachments_require_artifact_upload(
            Some(GatewayEndpointKind::Local),
            None
        ));
    }

    #[test]
    fn mark_pending_uploading_skips_already_uploaded_attachments() {
        let uploaded = artifact_ref("artifact_1");
        let mut attachments = vec![
            attachment("/tmp/local.txt", ComposerAttachmentUploadState::Local),
            attachment(
                "/tmp/uploaded.txt",
                ComposerAttachmentUploadState::Uploaded {
                    artifact: uploaded.clone(),
                },
            ),
            attachment(
                "/tmp/failed.txt",
                ComposerAttachmentUploadState::Failed {
                    error: "old".to_owned(),
                },
            ),
        ];

        assert!(mark_pending_composer_attachments_uploading(
            &mut attachments
        ));

        assert_eq!(
            attachments[0].upload_state,
            ComposerAttachmentUploadState::Uploading
        );
        assert_eq!(
            attachments[1].upload_state,
            ComposerAttachmentUploadState::Uploaded { artifact: uploaded }
        );
        assert_eq!(
            attachments[2].upload_state,
            ComposerAttachmentUploadState::Uploading
        );
    }

    #[test]
    fn mark_uploading_failed_updates_only_uploading_attachments() {
        let uploaded = artifact_ref("artifact_1");
        let mut attachments = vec![
            attachment("/tmp/local.txt", ComposerAttachmentUploadState::Local),
            attachment(
                "/tmp/uploading.txt",
                ComposerAttachmentUploadState::Uploading,
            ),
            attachment(
                "/tmp/uploaded.txt",
                ComposerAttachmentUploadState::Uploaded {
                    artifact: uploaded.clone(),
                },
            ),
        ];

        assert!(mark_uploading_composer_attachments_failed(
            &mut attachments,
            "boom"
        ));

        assert_eq!(
            attachments[0].upload_state,
            ComposerAttachmentUploadState::Local
        );
        assert_eq!(
            attachments[1].upload_state,
            ComposerAttachmentUploadState::Failed {
                error: "boom".to_owned()
            }
        );
        assert_eq!(
            attachments[2].upload_state,
            ComposerAttachmentUploadState::Uploaded { artifact: uploaded }
        );
    }

    #[test]
    fn apply_uploaded_artifacts_updates_matching_attachment_positions() {
        let artifact = artifact_ref("artifact_1");
        let mut attachments = vec![
            attachment("/tmp/a.txt", ComposerAttachmentUploadState::Uploading),
            attachment("/tmp/b.txt", ComposerAttachmentUploadState::Uploading),
        ];

        assert!(apply_uploaded_composer_attachment_artifacts(
            &mut attachments,
            vec![None, Some(artifact.clone())]
        ));

        assert_eq!(
            attachments[0].upload_state,
            ComposerAttachmentUploadState::Uploading
        );
        assert_eq!(
            attachments[1].upload_state,
            ComposerAttachmentUploadState::Uploaded { artifact }
        );
    }

    #[test]
    fn turn_input_maps_uploaded_attachments_to_artifact_input() {
        let prepared = vec![
            PreparedComposerAttachment {
                attachment: attachment("/tmp/a.txt", ComposerAttachmentUploadState::Uploading),
                artifact: Some(artifact_ref("art_a")),
            },
            PreparedComposerAttachment {
                attachment: attachment("/tmp/b.txt", ComposerAttachmentUploadState::Uploading),
                artifact: Some(artifact_ref("art_b")),
            },
        ];

        let input = turn_input_from_prepared_composer("hello", prepared.as_slice());

        assert_eq!(input.len(), 3);
        assert!(matches!(
            input[1],
            UserInput::Artifact {
                ref artifact_id,
                ref version_id,
            } if artifact_id == "art_a" && version_id.as_deref() == Some("art_a_v1")
        ));
        assert!(matches!(
            input[2],
            UserInput::Artifact {
                ref artifact_id,
                ref version_id,
            } if artifact_id == "art_b" && version_id.as_deref() == Some("art_b_v1")
        ));
    }

    #[test]
    fn turn_input_keeps_local_input_when_upload_is_not_required() {
        let prepared = vec![PreparedComposerAttachment {
            attachment: attachment("/tmp/a.txt", ComposerAttachmentUploadState::Local),
            artifact: None,
        }];

        let input = turn_input_from_prepared_composer("hello", prepared.as_slice());

        assert!(matches!(input[1], UserInput::LocalFile { .. }));
    }

    #[test]
    fn user_message_attachments_project_artifacts_and_local_files() {
        let artifact = artifact_ref("art_a");
        let prepared = vec![
            PreparedComposerAttachment {
                attachment: attachment("/tmp/a.txt", ComposerAttachmentUploadState::Local),
                artifact: Some(artifact.clone()),
            },
            PreparedComposerAttachment {
                attachment: attachment("/tmp/b.txt", ComposerAttachmentUploadState::Local),
                artifact: None,
            },
        ];

        let attachments = user_message_attachments_from_prepared_composer(prepared.as_slice());

        assert!(matches!(
            attachments[0],
            UserMessageAttachment::Artifact {
                artifact: ref actual
            }
                if actual.artifact_id == artifact.artifact_id
        ));
        assert!(matches!(
            attachments[1],
            UserMessageAttachment::LocalFile { ref path } if path == "/tmp/b.txt"
        ));
    }

    #[test]
    fn voice_snapshot_freezes_attachment_capability_and_turn_context() {
        let artifact = artifact_ref("art_a");
        let skill_id = SkillId::new("V".repeat(21)).expect("valid skill id");
        let capability = ComposerCapability {
            id: pioneer_protocol::skill_capability_key(&skill_id),
            label: "Skill Cap".to_owned(),
            kind: ComposerCapabilityKind::Skill {
                skill_id: skill_id.clone(),
                owner: Some("pioneer".to_owned()),
                slug: "skill-a".to_owned(),
                source_kind: "workspace".to_owned(),
            },
        };
        let prepared = build_prepared_composer_turn(
            String::new(),
            vec![PreparedComposerAttachment {
                attachment: attachment("/tmp/a.txt", ComposerAttachmentUploadState::Uploading),
                artifact: Some(artifact.clone()),
            }],
            vec![capability],
        );

        let snapshot = build_prepared_voice_composer_snapshot(voice_snapshot_context(), prepared)
            .expect("voice snapshot");
        let turn_start = snapshot
            .context
            .clone()
            .into_turn_start_params_with_transcript("hello from voice".to_owned());

        assert_eq!(snapshot.locked_attachment_count, 1);
        assert_eq!(snapshot.locked_capability_count, 1);
        assert_eq!(snapshot.context.workspace_id, "ws_1");
        assert_eq!(snapshot.context.thread_id, "thread_1");
        assert_eq!(snapshot.context.turn_id, "turn_1");
        assert_eq!(snapshot.context.model.as_deref(), Some("gpt-5"));
        assert_eq!(snapshot.context.model_provider.as_deref(), Some("openai"));
        assert!(snapshot.context.permission_profile.is_some());
        assert_eq!(snapshot.context.capabilities.len(), 1);
        assert_eq!(
            snapshot.context.capabilities[0].id,
            pioneer_protocol::skill_capability_key(&skill_id)
        );
        assert!(matches!(
            snapshot.context.capabilities[0].kind,
            pioneer_protocol::TurnCapabilityKind::Skill {
                skill_id: ref actual,
                ..
            }
                if actual == &skill_id
        ));
        assert!(matches!(
            snapshot.context.prepared_input[0],
            UserInput::Artifact {
                ref artifact_id,
                ref version_id,
            } if artifact_id == "art_a" && version_id.as_deref() == Some("art_a_v1")
        ));
        assert!(matches!(
            turn_start.input[0],
            UserInput::Text { ref text, .. } if text == "hello from voice"
        ));
        assert!(matches!(turn_start.input[1], UserInput::Artifact { .. }));
    }

    #[test]
    fn voice_snapshot_fallback_is_serialized_as_explicit_agent_mode() {
        let mut context = voice_snapshot_context();
        context.selected_mode = None;

        let snapshot = build_prepared_voice_composer_snapshot(
            context,
            build_prepared_composer_turn(String::new(), Vec::new(), Vec::new()),
        )
        .expect("voice snapshot");

        assert_eq!(snapshot.context.mode, Some(ThreadMode::Agent));
    }

    #[test]
    fn voice_snapshot_rejects_text_input_because_transcript_is_gateway_owned() {
        let prepared =
            build_prepared_composer_turn("typed text".to_owned(), Vec::new(), Vec::new());

        let error = build_prepared_voice_composer_snapshot(voice_snapshot_context(), prepared)
            .expect_err("text input must be rejected");

        assert!(
            format!("{error:#}").contains("gateway transcript owns the user text"),
            "unexpected error: {error:#}"
        );
    }

    #[test]
    fn voice_snapshot_cancel_discards_context_without_turn_or_composer_clear() {
        let snapshot = build_prepared_voice_composer_snapshot(
            voice_snapshot_context(),
            build_prepared_composer_turn(String::new(), Vec::new(), Vec::new()),
        )
        .expect("voice snapshot");

        let reduction = reduce_prepared_voice_composer_snapshot_cancel(snapshot);
        let lock_state = voice_composer_lock_state(true);
        let unlocked_state = voice_composer_lock_state(false);

        assert!(reduction.discard_snapshot);
        assert!(!reduction.clear_composer);
        assert!(!reduction.start_turn);
        assert!(lock_state.attachment_edits_locked);
        assert!(lock_state.capability_edits_locked);
        assert!(!unlocked_state.attachment_edits_locked);
        assert!(!unlocked_state.capability_edits_locked);
    }

    #[test]
    fn prepare_voice_snapshot_uses_existing_attachment_upload_flow() {
        let transport = FakeTurnPrepareTransport::new(capabilities(true));
        let file_system = FakeTurnPrepareFileSystem {
            bytes: b"hello".to_vec(),
        };

        let snapshot = prepare_voice_composer_snapshot(
            &transport,
            &file_system,
            PrepareVoiceComposerSnapshotRequest {
                authorization_fingerprint: "fixture-policy".to_owned(),
                workspace_id: "ws_1".to_owned(),
                thread_id: "thread_1".to_owned(),
                turn_id: "turn_1".to_owned(),
                endpoint_kind: Some(GatewayEndpointKind::Local),
                attachments: vec![attachment(
                    "/tmp/report.txt",
                    ComposerAttachmentUploadState::Local,
                )],
                capabilities: Vec::new(),
                skill_selections: Vec::new(),
                skill_picker: ComposerSkillPickerProjection::default(),
                selected_model: Some("gpt-5".to_owned()),
                selected_provider: Some("openai".to_owned()),
                turn_model_provider: Some("openai".to_owned()),
                selected_mode: Some(ThreadMode::Agent),
                permission_mode: TurnPermissionMode::Supervised,
                execution_backend: None,
                selected_reasoning_effort: None,
                selected_context_window: None,
                selected_service_mode: None,
                selected_context_authority: None,
                cli_runtime_options: None,
            },
        )
        .expect("voice snapshot");

        assert_eq!(
            transport.started()[0].client_attachment_id,
            "turn_1_attachment_0"
        );
        assert_eq!(transport.chunks(), vec![(0, b"hello".to_vec())]);
        assert_eq!(snapshot.uploaded_attachment_artifacts.len(), 1);
        assert!(matches!(
            snapshot.context.prepared_input[0],
            UserInput::Artifact {
                ref artifact_id,
                ref version_id,
            } if artifact_id == "artifact_uploaded"
                && version_id.as_deref() == Some("version_uploaded")
        ));
    }

    #[test]
    fn prepared_composer_submit_success_reduction_builds_local_event_and_turn_start_plan() {
        let artifact = artifact_ref("art_a");
        let prepared = build_prepared_composer_turn(
            "  hello  ".to_owned(),
            vec![PreparedComposerAttachment {
                attachment: attachment("/tmp/a.txt", ComposerAttachmentUploadState::Uploading),
                artifact: Some(artifact.clone()),
            }],
            Vec::new(),
        );

        let reduction = reduce_prepared_composer_turn_submit_success(
            PreparedComposerTurnSubmitContext {
                thread_id: "thread_a".to_owned(),
                turn_id: "turn_a".to_owned(),
                pending_request_id: "pending_a".to_owned(),
                composer_execution_mode: ThreadComposerExecutionMode::ForegroundTurn,
                selected_model: Some("gpt-5".to_owned()),
                selected_provider: Some("openai".to_owned()),
                turn_model_provider: Some("openai".to_owned()),
                selected_mode: Some(ThreadMode::Agent),
                reply_to_turn_id: Some("turn_parent".to_owned()),
                mentioned_principal_ids: vec![
                    pioneer_protocol::PrincipalId::new("PAAAAAAAAAAAAAAAAAAAA")
                        .expect("principal id"),
                ],
                permission_mode: TurnPermissionMode::Supervised,
                execution_backend: None,
                selected_reasoning_effort: None,
                selected_context_window: None,
                selected_service_mode: None,
                selected_context_authority: None,
                cli_runtime_options: None,
                updated_at_unix: 42,
            },
            prepared,
        );

        assert!(!reduction.composer_upload_in_progress);
        assert!(reduction.clear_composer_upload_error);
        assert_eq!(
            reduction.uploaded_attachment_artifacts,
            vec![Some(artifact.clone())]
        );
        assert!(reduction.clear_composer);
        assert_eq!(reduction.clear_thread_draft_id, "thread_a");
        assert_eq!(reduction.promote_thread_from_draft_id, "thread_a");
        assert_eq!(
            reduction.thread_snapshot_update.user_text,
            "hello\nart_a.txt"
        );
        assert_eq!(
            reduction.thread_snapshot_update.selected_model.as_deref(),
            Some("gpt-5")
        );
        assert_eq!(
            reduction
                .thread_snapshot_update
                .selected_provider
                .as_deref(),
            Some("openai")
        );
        assert_eq!(reduction.thread_snapshot_update.updated_at_unix, 42);

        assert!(matches!(
            reduction.local_turn_start_requested_event,
            crate::conversation::ConversationEvent::LocalTurnStartRequested {
                ref thread_id,
                ref turn_id,
                ref pending_request_id,
                mode,
                ref user_text,
                ref attachments,
            } if thread_id == "thread_a"
                && turn_id == "turn_a"
                && pending_request_id == "pending_a"
                && mode == ThreadMode::Agent
                && user_text == "hello"
                && attachments.len() == 1
        ));
        assert_eq!(reduction.turn_start_params_plan.thread_id, "thread_a");
        assert_eq!(reduction.turn_start_params_plan.turn_id, "turn_a");
        assert_eq!(
            reduction.turn_start_params_plan.model.as_deref(),
            Some("gpt-5")
        );
        assert_eq!(
            reduction.turn_start_params_plan.model_provider.as_deref(),
            Some("openai")
        );
        assert_eq!(
            reduction.turn_start_params_plan.mode,
            Some(ThreadMode::Agent)
        );
        assert_eq!(
            reduction.turn_start_params_plan.permission_profile.mode,
            TurnPermissionMode::Supervised
        );
        assert_eq!(reduction.turn_start_params_plan.capabilities, Vec::new());
        assert_eq!(reduction.turn_start_params_plan.input.len(), 2);
        assert!(matches!(
            reduction.turn_start_params_plan.input[1],
            UserInput::Artifact {
                ref artifact_id, ..
            } if artifact_id == "art_a"
        ));
        assert_eq!(reduction.send_context.thread_id, "thread_a");
        assert_eq!(reduction.send_context.turn_id, "turn_a");
        assert_eq!(reduction.send_context.pending_request_id, "pending_a");
        assert_eq!(
            reduction.turn_start_params_plan.reply_to_turn_id.as_deref(),
            Some("turn_parent")
        );
        assert_eq!(
            reduction.turn_start_params_plan.mentioned_principal_ids[0].as_str(),
            "PAAAAAAAAAAAAAAAAAAAA"
        );
    }

    #[test]
    fn prepared_composer_submit_fallback_is_serialized_as_explicit_agent_mode() {
        let prepared = build_prepared_composer_turn("hello".to_owned(), Vec::new(), Vec::new());

        let reduction = reduce_prepared_composer_turn_submit_success(
            PreparedComposerTurnSubmitContext {
                thread_id: "thread_a".to_owned(),
                turn_id: "turn_a".to_owned(),
                pending_request_id: "pending_a".to_owned(),
                composer_execution_mode: ThreadComposerExecutionMode::ForegroundTurn,
                selected_model: Some("gpt-5".to_owned()),
                selected_provider: Some("openai".to_owned()),
                turn_model_provider: Some("openai".to_owned()),
                selected_mode: None,
                reply_to_turn_id: None,
                mentioned_principal_ids: Vec::new(),
                permission_mode: TurnPermissionMode::Supervised,
                execution_backend: None,
                selected_reasoning_effort: None,
                selected_context_window: None,
                selected_service_mode: None,
                selected_context_authority: None,
                cli_runtime_options: None,
                updated_at_unix: 42,
            },
            prepared,
        );

        assert_eq!(
            reduction.turn_start_params_plan.mode,
            Some(ThreadMode::Agent)
        );
        assert_eq!(reduction.send_context.mode, ThreadMode::Agent);
        assert!(matches!(
            reduction.local_turn_start_requested_event,
            crate::conversation::ConversationEvent::LocalTurnStartRequested {
                mode: ThreadMode::Agent,
                ..
            }
        ));
    }

    #[test]
    fn prepared_composer_submit_success_plans_api_reasoning_effort() {
        let prepared = build_prepared_composer_turn("hello".to_owned(), Vec::new(), Vec::new());

        let reduction = reduce_prepared_composer_turn_submit_success(
            PreparedComposerTurnSubmitContext {
                thread_id: "thread_a".to_owned(),
                turn_id: "turn_a".to_owned(),
                pending_request_id: "pending_a".to_owned(),
                composer_execution_mode: ThreadComposerExecutionMode::ForegroundTurn,
                selected_model: Some("gpt-5".to_owned()),
                selected_provider: Some("openai".to_owned()),
                turn_model_provider: Some("openai".to_owned()),
                selected_mode: Some(ThreadMode::Agent),
                reply_to_turn_id: None,
                mentioned_principal_ids: Vec::new(),
                permission_mode: TurnPermissionMode::AutoAcceptEdits,
                execution_backend: None,
                selected_reasoning_effort: Some(" high ".to_owned()),
                selected_context_window: Some(1050000),
                selected_service_mode: None,
                selected_context_authority: Some("picker-proof".into()),
                cli_runtime_options: None,
                updated_at_unix: 42,
            },
            prepared,
        );

        assert_eq!(
            reduction
                .turn_start_params_plan
                .reasoning
                .as_ref()
                .map(|selection| selection.effort.as_str()),
            Some("high")
        );
        assert!(
            reduction
                .turn_start_params_plan
                .cli_runtime_options
                .is_none()
        );
        assert_eq!(
            reduction.thread_snapshot_update.selected_context_window,
            Some(1050000)
        );
        let wire = turn_start::turn_start_params_from_plan(reduction.turn_start_params_plan);
        assert_eq!(wire.context_window, Some(1050000));
        assert_eq!(wire.context_authority.as_deref(), Some("picker-proof"));
    }

    #[test]
    fn prepared_composer_submit_success_plans_cli_reasoning_effort() {
        let prepared = build_prepared_composer_turn("hello".to_owned(), Vec::new(), Vec::new());

        let reduction = reduce_prepared_composer_turn_submit_success(
            PreparedComposerTurnSubmitContext {
                thread_id: "thread_a".to_owned(),
                turn_id: "turn_a".to_owned(),
                pending_request_id: "pending_a".to_owned(),
                composer_execution_mode: ThreadComposerExecutionMode::ForegroundTurn,
                selected_model: Some("gpt-5".to_owned()),
                selected_provider: Some("cli_runtime:codex".to_owned()),
                turn_model_provider: None,
                selected_mode: Some(ThreadMode::Agent),
                reply_to_turn_id: None,
                mentioned_principal_ids: Vec::new(),
                permission_mode: TurnPermissionMode::Supervised,
                execution_backend: Some(AgentExecutionBackend::CLIAgentRuntime {
                    runtime_id: "codex".to_owned(),
                    runtime_kind: pioneer_protocol::CLIAgentRuntimeKind::Codex,
                }),
                selected_reasoning_effort: Some("high".to_owned()),
                selected_context_window: Some(1050000),
                selected_service_mode: None,
                selected_context_authority: Some("stale-api-proof".into()),
                cli_runtime_options: None,
                updated_at_unix: 42,
            },
            prepared,
        );

        assert_eq!(
            reduction
                .turn_start_params_plan
                .reasoning
                .as_ref()
                .map(|selection| selection.effort.as_str()),
            Some("high")
        );
        assert_eq!(
            reduction
                .turn_start_params_plan
                .cli_runtime_options
                .as_ref()
                .and_then(|options| options.effort.as_deref()),
            Some("high")
        );
        assert_eq!(
            reduction.turn_start_params_plan.permission_profile.mode,
            TurnPermissionMode::Supervised
        );
        assert!(
            reduction
                .thread_snapshot_update
                .selected_context_window
                .is_none()
        );
        let wire = turn_start::turn_start_params_from_plan(reduction.turn_start_params_plan);
        assert!(wire.context_window.is_none() && wire.context_authority.is_none());
    }

    #[test]
    fn prepare_composer_turn_failure_reduction_clears_uploading_state_with_error() {
        assert_eq!(
            reduce_prepare_composer_turn_failure("boom"),
            PrepareComposerTurnFailureReduction {
                composer_upload_in_progress: false,
                composer_upload_error: "boom".to_owned(),
                mark_uploading_attachments_failed_error: "boom".to_owned(),
            }
        );
    }

    #[test]
    fn user_message_preview_uses_uploaded_display_names() {
        let prepared = vec![PreparedComposerAttachment {
            attachment: ComposerAttachment {
                path: "/tmp/a.txt".to_owned(),
                file_name: "local-a.txt".to_owned(),
                kind: ComposerAttachmentKind::File,
                upload_state: ComposerAttachmentUploadState::Local,
            },
            artifact: Some(ArtifactRef {
                display_name: "remote-a.txt".to_owned(),
                ..artifact_ref("art_a")
            }),
        }];

        let preview = user_message_preview_from_prepared_composer("hello", prepared.as_slice());

        assert_eq!(preview, "hello\nremote-a.txt");
    }

    #[test]
    fn prepare_composer_turn_uploads_local_attachment_when_required() {
        let transport = FakeTurnPrepareTransport::new(capabilities(true));
        let file_system = FakeTurnPrepareFileSystem {
            bytes: b"hello".to_vec(),
        };

        let prepared = prepare_composer_turn(
            &transport,
            &file_system,
            PrepareComposerTurnRequest {
                workspace_id: "ws_1".to_owned(),
                thread_id: "thread_1".to_owned(),
                turn_id: "turn_1".to_owned(),
                endpoint_kind: Some(GatewayEndpointKind::Local),
                text: "hello".to_owned(),
                attachments: vec![attachment(
                    "/tmp/report.txt",
                    ComposerAttachmentUploadState::Uploading,
                )],
                capabilities: Vec::new(),
                skill_selections: Vec::new(),
                skill_picker: ComposerSkillPickerProjection::default(),
            },
        )
        .expect("prepare composer turn");

        assert_eq!(prepared.input.len(), 2);
        assert!(matches!(
            prepared.input[1],
            UserInput::Artifact {
                ref artifact_id,
                ref version_id,
            } if artifact_id == "artifact_uploaded" && version_id.as_deref() == Some("version_uploaded")
        ));
        assert!(matches!(
            prepared.user_attachments[0],
            UserMessageAttachment::Artifact {
                artifact: ref actual,
            } if actual.artifact_id == "artifact_uploaded"
        ));
        assert_eq!(
            transport.started()[0].client_attachment_id,
            "turn_1_attachment_0"
        );
        assert_eq!(transport.chunks(), vec![(0, b"hello".to_vec())]);
    }

    struct FakeTurnPrepareFileSystem {
        bytes: Vec<u8>,
    }

    impl ClientFileSystem for FakeTurnPrepareFileSystem {
        fn read_file(&self, _path: &ClientPath) -> ClientResult<Vec<u8>> {
            Ok(self.bytes.clone())
        }

        fn metadata(&self, _path: &ClientPath) -> ClientResult<ClientFileMetadata> {
            Ok(ClientFileMetadata {
                len: self.bytes.len() as u64,
                modified: None,
                is_file: true,
                is_dir: false,
            })
        }

        fn write_cache_file(&self, _key: &str, _bytes: &[u8]) -> ClientResult<ClientPath> {
            Err(ClientError::platform("cache writes are not supported"))
        }
    }

    struct FakeTurnPrepareTransport {
        capabilities: ArtifactCapabilitiesResponse,
        started: Mutex<Vec<ArtifactUploadStartParams>>,
        chunks: Mutex<Vec<(u64, Vec<u8>)>>,
        finished: Mutex<Vec<ArtifactUploadFinishParams>>,
    }

    impl FakeTurnPrepareTransport {
        fn new(capabilities: ArtifactCapabilitiesResponse) -> Self {
            Self {
                capabilities,
                started: Mutex::new(Vec::new()),
                chunks: Mutex::new(Vec::new()),
                finished: Mutex::new(Vec::new()),
            }
        }

        fn started(&self) -> Vec<ArtifactUploadStartParams> {
            self.started.lock().expect("started").clone()
        }

        fn chunks(&self) -> Vec<(u64, Vec<u8>)> {
            self.chunks.lock().expect("chunks").clone()
        }
    }

    impl ComposerTurnPrepareTransport for FakeTurnPrepareTransport {
        fn artifact_capabilities(
            &self,
            _params: ArtifactCapabilitiesParams,
        ) -> Result<ArtifactCapabilitiesResponse> {
            Ok(self.capabilities.clone())
        }
    }

    impl ArtifactUploadTransport for FakeTurnPrepareTransport {
        fn artifact_upload_start(
            &self,
            params: ArtifactUploadStartParams,
        ) -> Result<ArtifactUploadStartResponse> {
            self.started.lock().expect("started").push(params);
            Ok(ArtifactUploadStartResponse {
                upload_id: "upload_1".to_owned(),
                recommended_chunk_size_bytes: 16,
                max_chunk_size_bytes: 16,
                max_size_bytes: 1024,
                expires_at_unix: 1_700_000_000,
            })
        }

        fn send_artifact_upload_chunk(
            &self,
            _workspace_id: String,
            upload_id: String,
            offset: u64,
            chunk: Vec<u8>,
        ) -> Result<ArtifactUploadChunkAckNotification> {
            assert_eq!(upload_id, "upload_1");
            let len = chunk.len() as u64;
            self.chunks.lock().expect("chunks").push((offset, chunk));
            Ok(ArtifactUploadChunkAckNotification {
                workspace_id: "ws_1".to_owned(),
                upload_id,
                offset,
                len,
                received_bytes: len,
                next_offset: offset + len,
            })
        }

        fn artifact_upload_finish(
            &self,
            params: ArtifactUploadFinishParams,
        ) -> Result<ArtifactUploadFinishResponse> {
            self.finished.lock().expect("finished").push(params.clone());
            Ok(ArtifactUploadFinishResponse {
                upload_id: params.upload_id,
                artifact: ArtifactRef {
                    artifact_id: "artifact_uploaded".to_owned(),
                    version_id: Some("version_uploaded".to_owned()),
                    display_name: "report.txt".to_owned(),
                    kind: ArtifactKind::File,
                    mime_type: Some("text/plain".to_owned()),
                    size_bytes: Some(5),
                    sha256: Some("a".repeat(64)),
                    status: ArtifactStatus::Ready,
                    preview: None,
                },
            })
        }

        fn artifact_upload_abort(
            &self,
            _params: ArtifactUploadAbortParams,
        ) -> Result<ArtifactUploadAbortResponse> {
            unreachable!("successful fake upload should not abort")
        }
    }
}
