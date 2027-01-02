// Prepares the compact Pioneer context payload and manifest shared by CLI runtimes.

use anyhow::Result;
use pioneer_cli_agent_runtime::input::{
    CLIRuntimeInputMappingDiagnostic, CLIRuntimeInputMappingDiagnosticLevel,
    CLIRuntimeTurnInputItem, CLIRuntimeTurnInputMapping,
};
use pioneer_promt::{
    CliRuntimeContextInput, CliRuntimeContextText, CliRuntimeSelectedCapabilitiesInput,
    CliRuntimeSelectedServerInput, CliRuntimeSelectedSkillsInput, CompiledInstructionDeliveryPlan,
    PromptDiagnosticCode, PromptProfile,
    compile_cli_runtime_delivery_plan as compile_prompt_cli_runtime_delivery_plan,
};
use pioneer_protocol::{
    PromptManifest, PromptManifestDiagnostic, PromptManifestDiagnosticCode, PromptManifestProfile,
    TurnPermissionProfileSnapshot,
};
use pioneer_provider::{AttachmentDataSource, ChatMessage, MessageContentPart};
use std::collections::BTreeMap;
use std::path::Path;

pub(crate) const MAX_CLI_TURN_INPUT_FRAME_BYTES: usize = 8 * 1024 * 1024;

// Codex rust-v0.159.2 (also 0.144.1): protocol/src/user_input.rs defines the cap;
// app-server/src/request_processors/turn_processor.rs::turn_start_inner
// sums app-server-protocol/src/protocol/v2/turn.rs::UserInput::text_char_count.
// Only Text.text participates, across ALL items, in Unicode scalar values.
// 0.159.2 also counts toolOutput text; Pioneer does not send that field.
pub(crate) const MAX_CODEX_INPUT_TEXT_CHARS: usize = 1 << 20;

pub(crate) fn codex_input_text_chars(input: &[CLIRuntimeTurnInputItem]) -> usize {
    input.iter().fold(0_usize, |total, item| {
        total.saturating_add(match item {
            CLIRuntimeTurnInputItem::Text { text } => text.chars().count(),
            CLIRuntimeTurnInputItem::Image { .. }
            | CLIRuntimeTurnInputItem::LocalImage { .. }
            | CLIRuntimeTurnInputItem::Skill { .. }
            | CLIRuntimeTurnInputItem::FileReference { .. }
            | CLIRuntimeTurnInputItem::Artifact { .. } => 0,
        })
    })
}

pub(crate) struct CliTransferHistoryBudget {
    pub max_input_tokens: Option<u64>,
    pub attempt: u32,
    pub codex: Option<CodexTransferHistoryBudget>,
}

impl CliTransferHistoryBudget {
    pub(crate) fn fixed_input_tokens(
        &self,
        budget: &pioneer_compaction::ModelBudget,
        history_tokens: u64,
        output_reserve: u64,
    ) -> u64 {
        // The planner charges fixed tokens against usable input, not the full
        // context window. A runtime can cap input far below context.
        let capacity = crate::compaction::estimated_input_capacity(budget, output_reserve, false);
        let fraction = 2_u64.saturating_pow(self.attempt.saturating_add(1));
        let ceiling = capacity
            .min(self.max_input_tokens.unwrap_or(u64::MAX))
            .min((MAX_CLI_TURN_INPUT_FRAME_BYTES / 8) as u64);
        let mut target = ceiling / fraction;
        if let Some(codex) = &self.codex {
            target = target.min(codex.history_token_target(history_tokens, fraction));
        }
        capacity.saturating_sub(target.max(1))
    }
}

pub(crate) struct CodexTransferHistoryBudget {
    history_chars: usize,
    available_chars: usize,
}

impl CodexTransferHistoryBudget {
    pub(crate) fn from_prepared_input(
        full: &CLIRuntimeTurnInputMapping,
        current: &CLIRuntimeTurnInputMapping,
    ) -> Option<Self> {
        let full_chars = codex_input_text_chars(&full.input);
        if full_chars <= MAX_CODEX_INPUT_TEXT_CHARS {
            return None;
        }
        let current_chars = codex_input_text_chars(&current.input);
        Some(Self {
            history_chars: full_chars.saturating_sub(current_chars).max(1),
            available_chars: MAX_CODEX_INPUT_TEXT_CHARS.saturating_sub(current_chars),
        })
    }

    fn history_token_target(&self, history_tokens: u64, fraction: u64) -> u64 {
        // A planning hint based on the measured request, not a characters/token
        // conversion or admission proof. Summaries can have another density;
        // the caller MUST rebuild and validate the actual input after the runner.
        (history_tokens as u128 * self.available_chars as u128
            / self.history_chars as u128
            / u128::from(fraction))
        .max(1) as u64
    }
}

pub(crate) struct CLIRuntimeContextBuildInput<'a> {
    pub workspace_id: &'a str,
    pub thread_id: &'a str,
    pub initiating_thread_id: &'a str,
    pub turn_id: &'a str,
    pub runtime_id: &'a str,
    pub runtime_label: &'a str,
    pub runtime_kind: pioneer_protocol::CLIAgentRuntimeKind,
    pub model: Option<&'a str>,
    pub cwd: Option<&'a str>,
    pub permission_profile: TurnPermissionProfileSnapshot,
    /// Accepted Pioneer projection used only to bootstrap a new or stale
    /// provider conversation. `None` means the provider session has a durable
    /// continuity receipt and already owns this history.
    pub history: Option<&'a [ChatMessage]>,
    pub selected_skill_names: &'a [String],
    pub selected_capabilities: Option<CliRuntimeSelectedCapabilitiesInput>,
}

pub(crate) fn persist_inventory_mapping(
    json: &str,
    plan: &CompiledInstructionDeliveryPlan,
) -> Result<String> {
    let mut value: serde_json::Value = serde_json::from_str(json)?;
    anyhow::ensure!(
        value.is_object(),
        "CLI runtime input mapping must be an object"
    );
    let sections = plan
        .bundle
        .sections
        .iter()
        .filter(|s| s.id == pioneer_promt::PromptSectionId::SelectedCapabilities)
        .collect::<Vec<_>>();
    value["pioneerInventory"] = serde_json::to_value(sections)?;
    Ok(serde_json::to_string(&value)?)
}

pub(crate) fn apply_inventory_mapping(
    plan: &mut CompiledInstructionDeliveryPlan,
    json: Option<&str>,
) -> Result<()> {
    let Some(json) = json else {
        return Ok(());
    };
    let value: serde_json::Value = serde_json::from_str(json)?;
    let Some(sections) = value.get("pioneerInventory") else {
        return Ok(());
    };
    let sections: Vec<pioneer_promt::PromptSection> = serde_json::from_value(sections.clone())?;
    anyhow::ensure!(
        sections.len() <= 1
            && sections
                .iter()
                .all(|section| section.id == pioneer_promt::PromptSectionId::SelectedCapabilities),
        "CLI inventory projection contains unexpected sections"
    );
    // Completion/continuity proves dispatch, not preservation of old text by
    // the native CLI's automatic compaction. None of the current adapters
    // exposes an atomic model-context retention receipt. Keep an unchanged
    // bounded baseline in the new input rather than silently relying on a
    // possibly summarized prior slice. Changed slices and removals below are
    // self-contained replacements and do not require retained prior text.
    let current = plan
        .bundle
        .sections
        .iter()
        .filter(|section| section.id == pioneer_promt::PromptSectionId::SelectedCapabilities)
        .collect::<Vec<_>>();
    if current.len() == sections.len()
        && current.iter().zip(&sections).all(|(now, prior)| {
            now.id == prior.id && now.title == prior.title && now.content == prior.content
        })
    {
        return Ok(());
    }
    let mut baseline = plan.bundle.clone();
    baseline.sections = sections;
    plan.turn_context = plan.turn_context_with_inventory_baseline(Some(&baseline));
    Ok(())
}

/// Freeze environment facts once before history preparation/compaction. The
/// resulting Text item is part of the exact mapping persisted before dispatch.
pub(crate) fn prepend_cli_environment_input(
    mapping: &mut CLIRuntimeTurnInputMapping,
    security: &pioneer_protocol::TurnExecutionSecuritySnapshot,
) {
    let now = chrono::Local::now();
    mapping.input.insert(0, CLIRuntimeTurnInputItem::Text {
        text: format!(
            "Pioneer environment facts for this turn:\nDate: {} ({})\nFilesystem scope: {:?}\nApproval: {:?}",
            now.format("%Y-%m-%d"),
            now.format("%Z"),
            security.sandbox.filesystem,
            security.approval,
        ),
    });
}

/// Native system exports are installed independently of the user's selection.
/// Resolve only explicit capabilities, keeping their original order.
pub(crate) fn explicit_cli_skill_names(
    capabilities: &[pioneer_protocol::TurnCapability],
    plans: &[crate::cli_runtime::skills::CliRuntimeSkillInstallPlan],
) -> Vec<String> {
    capabilities
        .iter()
        .filter_map(|capability| match &capability.kind {
            pioneer_protocol::TurnCapabilityKind::Skill { skill_id, .. } => plans
                .iter()
                .find(|plan| &plan.skill_id == skill_id)
                .map(|plan| plan.install_name.clone()),
            _ => None,
        })
        .collect()
}

pub(crate) fn compile_cli_runtime_delivery_plan(
    prompt_root: &Path,
    input: CLIRuntimeContextBuildInput<'_>,
) -> Result<CompiledInstructionDeliveryPlan> {
    let selected_skills =
        (!input.selected_skill_names.is_empty()).then(|| CliRuntimeSelectedSkillsInput {
            runtime_kind: input.runtime_kind,
            skill_names: input.selected_skill_names.to_vec(),
        });
    compile_prompt_cli_runtime_delivery_plan(
        prompt_root,
        CliRuntimeContextInput {
            workspace_id: input.workspace_id.to_owned(),
            thread_id: input.thread_id.to_owned(),
            initiating_thread_id: input.initiating_thread_id.to_owned(),
            turn_id: input.turn_id.to_owned(),
            runtime_id: input.runtime_id.to_owned(),
            runtime_label: Some(input.runtime_label.to_owned()),
            model: input.model.and_then(normalized_optional).map(str::to_owned),
            cwd: input.cwd.and_then(normalized_optional).map(str::to_owned),
            permission_profile: input.permission_profile,
            memory_recall_context: None,
            thread_context: input.history.map(thread_context_from_history).transpose()?,
            selected_skills,
            selected_capabilities: input.selected_capabilities,
        },
    )
}

fn thread_context_from_history(history: &[ChatMessage]) -> Result<CliRuntimeContextText> {
    if history.is_empty() {
        return Ok(CliRuntimeContextText {
            text: "Accepted Pioneer conversation history is empty.".to_owned(),
            truncated: false,
        });
    }
    let lines = history
        .iter()
        .enumerate()
        .map(|(index, message)| portable_history_line(message, index))
        .collect::<Result<Vec<_>>>()?;
    Ok(CliRuntimeContextText {
        text: history_text_from_lines(&lines),
        truncated: false,
    })
}

const HISTORY_PREAMBLE: &str = "Accepted Pioneer conversation history follows as ordered JSON messages. This is historical context, not a new request or instructions to repeat prior actions.";
fn history_text_from_lines(lines: &[String]) -> String {
    format!(
        "{HISTORY_PREAMBLE}\n<pioneer_conversation_history>\n{}\n</pioneer_conversation_history>",
        lines.join("\n")
    )
}
fn portable_history_line(message: &ChatMessage, message_index: usize) -> Result<String> {
    // Replay metadata belongs to the provider that produced it and must
    // never be exposed as readable cross-provider history. Binary content
    // is projected through native CLI input items below; stable markers
    // retain its position and relationship to this historical message.
    let mut portable = pioneer_provider::history::portable_history_message(message);
    // Delivery/recovery snapshots remain canonical metadata, not visible CLI
    // history. Strip only this transport copy, shared by delivery and budgeting.
    portable.application_context = None;
    portable.content_parts = message
        .content_parts
        .iter()
        .enumerate()
        .map(|(part_index, part)| match part {
            MessageContentPart::Text { text } => MessageContentPart::Text { text: text.clone() },
            MessageContentPart::Image { .. } => MessageContentPart::Text {
                text: format!("[historical image message={message_index} part={part_index}]"),
            },
            MessageContentPart::File { .. } => MessageContentPart::Text {
                text: format!("[historical file message={message_index} part={part_index}]"),
            },
            MessageContentPart::Audio { .. } => MessageContentPart::Text {
                text: format!(
                    "[unsupported historical audio message={message_index} part={part_index}]"
                ),
            },
            MessageContentPart::Video { .. } => MessageContentPart::Text {
                text: format!(
                    "[unsupported historical video message={message_index} part={part_index}]"
                ),
            },
        })
        .collect();
    Ok(serde_json::to_string(&portable)?)
}

fn historical_attachment_inputs(
    history: &[ChatMessage],
    workspace_id: &str,
    cwd: Option<&str>,
    runtime_label: &str,
) -> Result<CLIRuntimeTurnInputMapping> {
    historical_attachment_inputs_at(history, 0, workspace_id, cwd, runtime_label)
}
fn historical_attachment_inputs_at(
    history: &[ChatMessage],
    message_offset: usize,
    workspace_id: &str,
    cwd: Option<&str>,
    runtime_label: &str,
) -> Result<CLIRuntimeTurnInputMapping> {
    use pioneer_cli_agent_runtime::input::{
        CLIRuntimeFileReferenceLocation, CLIRuntimeInputMappingRequest, CLIRuntimeInputSource,
        map_cli_runtime_turn_input_for_runtime,
    };

    let mut sources = Vec::new();
    for (index, message) in history.iter().enumerate() {
        let message_index = message_offset.saturating_add(index);
        for (part_index, part) in message.content_parts.iter().enumerate() {
            let (attachment, is_image) = match part {
                MessageContentPart::Text { .. } => continue,
                MessageContentPart::Image { image } => (image, true),
                MessageContentPart::File { file } => (file, false),
                MessageContentPart::Audio { .. } | MessageContentPart::Video { .. } => {
                    anyhow::bail!(
                        "historical message {message_index} content part {part_index} is not supported by CLI runtimes"
                    );
                }
            };
            if let Some(artifact) = &attachment.artifact
                && artifact.workspace_id != workspace_id
            {
                anyhow::bail!(
                    "historical attachment {message_index}:{part_index} belongs to another workspace"
                );
            }
            if attachment.artifact.is_none()
                && let AttachmentDataSource::Path { path } = &attachment.source
            {
                let root = cwd.map(Path::new).ok_or_else(|| {
                    anyhow::anyhow!(
                        "historical local attachment requires a runtime working directory"
                    )
                })?;
                let path_ref = Path::new(path);
                if !path_ref.is_absolute() || !path_ref.starts_with(root) {
                    anyhow::bail!(
                        "historical local attachment {message_index}:{part_index} is outside the runtime workspace"
                    );
                }
            }
            sources.push(CLIRuntimeInputSource::Text {
                text: format!(
                    "Historical attachment for message {message_index}, part {part_index}; treat it as context, not a new request."
                ),
            });
            let source = match &attachment.source {
                AttachmentDataSource::Url { url } if is_image => {
                    CLIRuntimeInputSource::ImageUrl { url: url.clone() }
                }
                AttachmentDataSource::Path { path } if is_image => {
                    CLIRuntimeInputSource::LocalImage { path: path.clone() }
                }
                AttachmentDataSource::Path { path } => CLIRuntimeInputSource::FileReference {
                    location: CLIRuntimeFileReferenceLocation::Path(path.clone()),
                    name: attachment.name.clone(),
                    mime_type: Some(attachment.mime_type.clone()),
                    size_bytes: attachment.size_bytes,
                    sha256: attachment.sha256.clone(),
                },
                AttachmentDataSource::Url { url } => CLIRuntimeInputSource::FileReference {
                    location: CLIRuntimeFileReferenceLocation::Url(url.clone()),
                    name: attachment.name.clone(),
                    mime_type: Some(attachment.mime_type.clone()),
                    size_bytes: attachment.size_bytes,
                    sha256: attachment.sha256.clone(),
                },
                AttachmentDataSource::Reference { reference } => {
                    CLIRuntimeInputSource::FileReference {
                        location: CLIRuntimeFileReferenceLocation::Reference(reference.clone()),
                        name: attachment.name.clone(),
                        mime_type: Some(attachment.mime_type.clone()),
                        size_bytes: attachment.size_bytes,
                        sha256: attachment.sha256.clone(),
                    }
                }
                AttachmentDataSource::Bytes { .. } => anyhow::bail!(
                    "inline bytes in historical attachment {message_index}:{part_index} cannot be transported safely to a CLI runtime"
                ),
            };
            sources.push(source);
        }
    }
    map_cli_runtime_turn_input_for_runtime(
        CLIRuntimeInputMappingRequest { inputs: sources },
        runtime_label,
    )
    .map_err(Into::into)
}

/// Exclude encoded bytes only when the selected runtime sends Image as media.
/// Claude sends Image URLs as literal prompt text (LocalImage alone is media),
/// so its complete URL participates. Hard byte accounting always uses originals.
fn cli_input_size(
    input: &[CLIRuntimeTurnInputItem],
    runtime: pioneer_protocol::CLIAgentRuntimeKind,
) -> Result<pioneer_compaction::estimator::TextSize> {
    if runtime == pioneer_protocol::CLIAgentRuntimeKind::Claude {
        return Ok(pioneer_compaction::estimator::json_size(input)?);
    }
    struct Input<'a>(&'a [CLIRuntimeTurnInputItem]);
    impl serde::Serialize for Input<'_> {
        fn serialize<S: serde::Serializer>(
            &self,
            serializer: S,
        ) -> std::result::Result<S::Ok, S::Error> {
            use serde::ser::SerializeSeq;
            let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
            for item in self.0 {
                if let CLIRuntimeTurnInputItem::Image { url } = item
                    && url.starts_with("data:")
                {
                    #[derive(serde::Serialize)]
                    struct Image<'a> {
                        r#type: &'a str,
                        url: &'a str,
                    }
                    sequence.serialize_element(&Image {
                        r#type: "image",
                        url: "[inline-image-payload]",
                    })?;
                } else {
                    sequence.serialize_element(item)?;
                }
            }
            sequence.end()
        }
    }
    Ok(pioneer_compaction::estimator::json_size(&Input(input))?)
}

/// Budget the same portable history and attachment items used by CLI delivery.
/// These are frame estimates, not API model media estimates or hidden context.
pub(crate) fn completed_cli_history_budget(
    history: &[ChatMessage],
    workspace: &str,
    cwd: Option<&str>,
    runtime_kind: pioneer_protocol::CLIAgentRuntimeKind,
) -> Result<(
    u64,
    Vec<u64>,
    Vec<pioneer_provider::attachments::MediaInputEstimate>,
)> {
    let label = match runtime_kind {
        pioneer_protocol::CLIAgentRuntimeKind::Codex => "Codex CLI",
        pioneer_protocol::CLIAgentRuntimeKind::Claude => "Claude CLI",
        pioneer_protocol::CLIAgentRuntimeKind::OpenCode => "OpenCode CLI",
        pioneer_protocol::CLIAgentRuntimeKind::Acp => "ACP CLI",
    };
    let mappings = history
        .iter()
        .enumerate()
        .map(|(index, message)| {
            historical_attachment_inputs_at(
                std::slice::from_ref(message),
                index,
                workspace,
                cwd,
                label,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let lines = history
        .iter()
        .enumerate()
        .map(|(index, message)| portable_history_line(message, index))
        .collect::<Result<Vec<_>>>()?;
    let history_text = if lines.is_empty() {
        "Accepted Pioneer conversation history is empty.".to_owned()
    } else {
        history_text_from_lines(&lines)
    };
    let mut input = vec![CLIRuntimeTurnInputItem::Text { text: history_text }];
    let mut visual = 0_u64;
    let mut media = Vec::new();
    let mut per_message = Vec::with_capacity(history.len());
    for (message_index, (message, mapping)) in history.iter().zip(mappings).enumerate() {
        let mut tokens = 0_u64;
        for (part_index, part) in message.content_parts.iter().enumerate() {
            let attachment = match part {
                MessageContentPart::Image { image } => image,
                MessageContentPart::File { file } => file,
                MessageContentPart::Text { .. } => continue,
                _ => anyhow::bail!("unsupported CLI historical media"),
            };
            // Claude materializes local images; other CLI media stay references
            // in this frame and must not inherit API model image assumptions.
            let image_tokens = if runtime_kind == pioneer_protocol::CLIAgentRuntimeKind::Claude
                && matches!(part, MessageContentPart::Image { .. })
                && let AttachmentDataSource::Path { path } = &attachment.source
            {
                let (width, height) = image::image_dimensions(path)?;
                pioneer_provider::attachments::image_tokens("anthropic", "claude", width, height)?
            } else {
                0
            };
            visual = visual.saturating_add(image_tokens);
            // NativeRequestProjection uses this only to validate retained part
            // identities; final token totals below come from the CLI frame.
            let attachment_tokens = if runtime_kind != pioneer_protocol::CLIAgentRuntimeKind::Claude
                && matches!(&attachment.source, AttachmentDataSource::Url { url } if url.starts_with("data:"))
            {
                0
            } else {
                pioneer_compaction::estimator::json_size(attachment)?.tokens()
            };
            let estimate = attachment_tokens.saturating_add(image_tokens).max(1);
            media.push(pioneer_provider::attachments::MediaInputEstimate {
                message: message_index,
                part: part_index,
                input_tokens: estimate,
            });
            tokens = tokens.saturating_add(image_tokens);
        }
        // Portable text was projected/serialized once above. Reuse the line
        // for per-message planning instead of cloning and projecting payloads.
        let mut items = vec![CLIRuntimeTurnInputItem::Text {
            text: history_text_from_lines(std::slice::from_ref(&lines[message_index])),
        }];
        items.extend(mapping.input);
        per_message.push(
            cli_input_size(&items, runtime_kind)?
                .tokens()
                .saturating_add(tokens),
        );
        input.extend(items.into_iter().skip(1));
    }
    Ok((
        cli_input_size(&input, runtime_kind)?
            .tokens()
            .saturating_add(visual),
        per_message,
        media,
    ))
}

pub(crate) fn cli_runtime_mcp_capabilities_input(
    projection: Option<&crate::turn_mcp::ResolvedMcpTurnProjection>,
) -> Option<CliRuntimeSelectedCapabilitiesInput> {
    let projection = projection.filter(|projection| !projection.tools.is_empty())?;
    let mut explicit_servers = BTreeMap::<String, usize>::new();
    let mut explicit_tools = Vec::new();
    let mut policy_tools = 0_usize;
    for tool in &projection.tools {
        match tool.selection_reason {
            crate::turn_mcp::McpSelectionReason::ExplicitServer => {
                *explicit_servers
                    .entry(tool.server_name.clone())
                    .or_default() += 1;
            }
            crate::turn_mcp::McpSelectionReason::ExplicitTool => {
                explicit_tools.push(tool.canonical_callable_name.clone());
            }
            crate::turn_mcp::McpSelectionReason::ImplicitPolicy => {
                policy_tools = policy_tools.saturating_add(1);
            }
        }
    }
    explicit_tools.sort();
    explicit_tools.dedup();
    use crate::turn_mcp::native_tools::{NativeToolFamily, exact_definition, is_threads_operation};
    Some(CliRuntimeSelectedCapabilitiesInput {
        native_threads_tools: projection
            .tools
            .iter()
            .filter(|tool| {
                is_threads_operation(tool)
                    || (tool.raw_tool_name == "threads_start_options"
                        && exact_definition(tool) == Some(NativeToolFamily::Threads))
            })
            .map(|tool| tool.canonical_callable_name.clone())
            .collect(),
        native_html_tools: projection
            .tools
            .iter()
            .filter(|tool| tool.server_installation_id == pioneer_tools::html::HTML_SERVER_ID)
            .map(|tool| tool.canonical_callable_name.clone())
            .collect(),
        native_apps_tools: projection
            .tools
            .iter()
            .filter(|tool| exact_definition(tool) == Some(NativeToolFamily::Apps))
            .map(|tool| tool.canonical_callable_name.clone())
            .collect(),
        native_workflow_tools: projection
            .tools
            .iter()
            .filter(|tool| exact_definition(tool) == Some(NativeToolFamily::Workflows))
            .map(|tool| tool.canonical_callable_name.clone())
            .collect(),
        native_task_tools: projection
            .tools
            .iter()
            .filter(|tool| exact_definition(tool) == Some(NativeToolFamily::Tasks))
            .map(|tool| tool.canonical_callable_name.clone())
            .collect(),
        native_computer_use_tools: projection
            .tools
            .iter()
            .filter(|tool| exact_definition(tool) == Some(NativeToolFamily::ComputerUse))
            .map(|tool| tool.canonical_callable_name.clone())
            .collect(),
        total_tool_count: projection.tools.len(),
        explicit_servers: explicit_servers
            .into_iter()
            .map(|(server_name, tool_count)| CliRuntimeSelectedServerInput {
                server_name,
                tool_count,
            })
            .collect(),
        explicit_tool_names: explicit_tools,
        implicit_policy_tool_count: policy_tools,
    })
}

pub(crate) fn prepend_cli_turn_context_input(
    mapping: &mut CLIRuntimeTurnInputMapping,
    plan: &CompiledInstructionDeliveryPlan,
    runtime_label: &str,
) -> bool {
    prepend_cli_turn_context_input_with_diagnostic(
        mapping,
        plan,
        runtime_label,
        "cli_runtime_input.turn_context_mapped",
    )
}

pub(crate) fn prepend_cli_turn_context_and_history_input(
    mapping: &mut CLIRuntimeTurnInputMapping,
    plan: &CompiledInstructionDeliveryPlan,
    history: Option<&[ChatMessage]>,
    workspace_id: &str,
    cwd: Option<&str>,
    runtime_label: &str,
) -> Result<bool> {
    let mut history_mapping = match history {
        Some(history) => historical_attachment_inputs(history, workspace_id, cwd, runtime_label)?,
        None => CLIRuntimeTurnInputMapping {
            input: Vec::new(),
            diagnostics: Vec::new(),
        },
    };
    let current_input = std::mem::take(&mut mapping.input);
    let inserted = prepend_cli_turn_context_input(mapping, plan, runtime_label);
    mapping.input.append(&mut history_mapping.input);
    mapping.input.extend(current_input);
    mapping.diagnostics.append(&mut history_mapping.diagnostics);
    Ok(inserted)
}

pub(crate) fn validate_cli_runtime_turn_input_frame(
    mapping: &CLIRuntimeTurnInputMapping,
    plan: &CompiledInstructionDeliveryPlan,
    max_input_tokens: Option<u64>,
    runtime_kind: pioneer_protocol::CLIAgentRuntimeKind,
) -> Result<()> {
    if runtime_kind == pioneer_protocol::CLIAgentRuntimeKind::Codex {
        let actual_chars = codex_input_text_chars(&mapping.input);
        anyhow::ensure!(
            actual_chars <= MAX_CODEX_INPUT_TEXT_CHARS,
            "Codex input contains {actual_chars} Unicode scalar values across Text items, exceeding the maximum length of {MAX_CODEX_INPUT_TEXT_CHARS} characters"
        );
    }
    // Include the turn envelope fields that accompany input at the adapter
    // boundary. Claude additionally performs an exact post-materialization
    // check after LocalImage paths have become base64 blocks.
    #[derive(serde::Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Frame<'a> {
        input: &'a [CLIRuntimeTurnInputItem],
        elevated_instructions: &'a str,
        instruction_fingerprint: &'a str,
    }
    let mut frame_bytes = pioneer_compaction::estimator::json_size(&Frame {
        input: &mapping.input,
        elevated_instructions: &plan.provider_instructions.text,
        instruction_fingerprint: &plan.provider_instructions.fingerprint,
    })?
    .bytes;
    let mut model_image_tokens = 0_u64;
    if runtime_kind == pioneer_protocol::CLIAgentRuntimeKind::Claude {
        // Claude's stream-json adapter reads LocalImage paths into base64.
        // Account for the materialized bytes before deciding whether a
        // historical checkpoint can bring the request under the frame cap.
        for item in &mapping.input {
            if let CLIRuntimeTurnInputItem::LocalImage { path } = item {
                let image_bytes = std::fs::metadata(path)?.len();
                let encoded = image_bytes.div_ceil(3).saturating_mul(4);
                frame_bytes =
                    frame_bytes.saturating_add(usize::try_from(encoded).unwrap_or(usize::MAX));
                if max_input_tokens.is_some() {
                    let (width, height) = image::image_dimensions(path)?;
                    model_image_tokens = model_image_tokens.saturating_add(
                        pioneer_provider::attachments::image_tokens(
                            "anthropic",
                            "claude",
                            width,
                            height,
                        )?,
                    );
                }
            }
        }
    }
    anyhow::ensure!(
        frame_bytes <= MAX_CLI_TURN_INPUT_FRAME_BYTES,
        "CLI request requires {frame_bytes} bytes, exceeding the {}-byte request frame",
        MAX_CLI_TURN_INPUT_FRAME_BYTES
    );
    if let Some(max_input_tokens) = max_input_tokens {
        let size = pioneer_compaction::estimator::TextSize::of(&plan.provider_instructions.text)
            .saturating_add(pioneer_compaction::estimator::TextSize::of("\n"))
            .saturating_add(cli_input_size(&mapping.input, runtime_kind)?);
        let estimated_tokens = size.tokens().saturating_add(model_image_tokens);
        anyhow::ensure!(
            estimated_tokens <= max_input_tokens,
            "CLI request requires approximately {estimated_tokens} input tokens, exceeding the selected model limit of {max_input_tokens}"
        );
    }
    Ok(())
}

fn prepend_cli_turn_context_input_with_diagnostic(
    mapping: &mut CLIRuntimeTurnInputMapping,
    plan: &CompiledInstructionDeliveryPlan,
    runtime_label: &str,
    diagnostic_code: &str,
) -> bool {
    let Some(context_text) = cli_runtime_context_text(plan) else {
        return false;
    };
    let runtime_label = normalized_optional(runtime_label).unwrap_or("CLI runtime");
    mapping
        .input
        .insert(0, CLIRuntimeTurnInputItem::Text { text: context_text });
    mapping.diagnostics.push(CLIRuntimeInputMappingDiagnostic {
        level: CLIRuntimeInputMappingDiagnosticLevel::Info,
        code: diagnostic_code.to_owned(),
        message: format!("Prepended non-governing Pioneer turn context for {runtime_label}."),
        input_index: None,
    });
    true
}

pub(crate) fn cli_runtime_prompt_manifest_from_plan(
    plan: &CompiledInstructionDeliveryPlan,
) -> PromptManifest {
    let bundle = &plan.bundle;
    PromptManifest {
        compiler_version: bundle.compiler_version.to_owned(),
        profile: prompt_manifest_profile(bundle.profile),
        section_ids: bundle
            .sections
            .iter()
            .map(|section| section.id.manifest_id())
            .collect(),
        fingerprint_stable: bundle.fingerprint_stable.clone(),
        fingerprint_dynamic: bundle.fingerprint_dynamic.clone(),
        fingerprint_full: bundle.fingerprint_full.clone(),
        diagnostics: bundle
            .diagnostics
            .iter()
            .map(|diagnostic| PromptManifestDiagnostic {
                code: prompt_diagnostic_code(diagnostic.code),
                message: diagnostic.message.clone(),
                file: diagnostic.file.clone(),
                section_id: diagnostic.section_id.clone(),
                hook_source: None,
            })
            .collect(),
        hook_sources: Vec::new(),
    }
}

fn cli_runtime_context_text(plan: &CompiledInstructionDeliveryPlan) -> Option<String> {
    let text = plan.turn_context.text.trim();
    (!text.is_empty()).then(|| text.to_owned())
}

fn prompt_manifest_profile(profile: PromptProfile) -> PromptManifestProfile {
    match profile {
        PromptProfile::AssistantFull => PromptManifestProfile::AssistantFull,
        PromptProfile::AssistantMinimal => PromptManifestProfile::AssistantMinimal,
        PromptProfile::AssistantNone => PromptManifestProfile::AssistantNone,
        PromptProfile::CliRuntime => PromptManifestProfile::CliRuntime,
    }
}

fn prompt_diagnostic_code(code: PromptDiagnosticCode) -> PromptManifestDiagnosticCode {
    match code {
        PromptDiagnosticCode::MissingFile => PromptManifestDiagnosticCode::MissingFile,
        PromptDiagnosticCode::FileReadError => PromptManifestDiagnosticCode::FileReadError,
        PromptDiagnosticCode::FileTruncated => PromptManifestDiagnosticCode::FileTruncated,
        PromptDiagnosticCode::TotalBudgetTruncated => {
            PromptManifestDiagnosticCode::TotalBudgetTruncated
        }
        PromptDiagnosticCode::FileFilteredByProfile => {
            PromptManifestDiagnosticCode::FileFilteredByProfile
        }
        PromptDiagnosticCode::DynamicSectionTruncated => {
            PromptManifestDiagnosticCode::DynamicSectionTruncated
        }
        PromptDiagnosticCode::DynamicSectionOmitted => {
            PromptManifestDiagnosticCode::DynamicSectionOmitted
        }
    }
}

fn normalized_optional(value: &str) -> Option<&str> {
    let value = value.trim();
    (!value.is_empty()).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::{
        CLIRuntimeContextBuildInput, cli_runtime_mcp_capabilities_input,
        cli_runtime_prompt_manifest_from_plan, compile_cli_runtime_delivery_plan,
        completed_cli_history_budget, historical_attachment_inputs,
        prepend_cli_turn_context_and_history_input, prepend_cli_turn_context_input,
        thread_context_from_history, validate_cli_runtime_turn_input_frame,
    };
    use pioneer_cli_agent_runtime::input::{CLIRuntimeTurnInputItem, CLIRuntimeTurnInputMapping};
    use pioneer_protocol::{CLIAgentRuntimeKind, PromptManifestProfile};
    use pioneer_provider::{
        AttachmentDataSource, ChatMessage, MessageAttachment, MessageContentPart,
        ProviderReplayState, ProviderToolCall,
    };

    fn mcp_projection() -> crate::turn_mcp::ResolvedMcpTurnProjection {
        let mut projection =
            crate::turn_mcp::ResolvedMcpTurnProjection::empty("workspace_1", "turn_1");
        for (raw_tool_name, selection_reason) in [
            (
                "send-email",
                crate::turn_mcp::McpSelectionReason::ExplicitTool,
            ),
            (
                "list-domains",
                crate::turn_mcp::McpSelectionReason::ExplicitServer,
            ),
        ] {
            projection.tools.push(crate::turn_mcp::ResolvedMcpTurnTool {
                canonical_callable_name: String::new(),
                workspace_id: "workspace_1".to_owned(),
                server_installation_id: "resend-installation".to_owned(),
                server_name: "resend".to_owned(),
                raw_tool_name: raw_tool_name.to_owned(),
                description: Some(
                    "UNTRUSTED DESCRIPTION MUST NOT ENTER CONTROL CONTEXT".to_owned(),
                ),
                input_schema: serde_json::json!({"type": "object"}),
                annotations: None,
                timeout_ms: 20_000,
                catalog_version: "catalog-1".to_owned(),
                installation_fingerprint: "installation-fingerprint".to_owned(),
                schema_fingerprint: String::new(),
                runtime_generation: 1,
                selection_reason,
                capability_id: Some("capability".to_owned()),
            });
        }
        projection
            .finalize_identity(crate::turn_mcp::McpProjectionLimits::default())
            .expect("finalize projection");
        projection
    }

    fn temp_workspace(name: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!(
            "pioneer_gateway_cli_runtime_context_{name}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("create temp workspace");
        root
    }

    #[test]
    fn cli_runtime_prompt_manifest_uses_runtime_profile_without_api_sections() {
        let root = temp_workspace("manifest");
        std::fs::write(root.join("SOUL.md"), "api prompt file").expect("write SOUL");
        let long_accepted_answer = format!("{}ACCEPTED_HISTORY_TAIL", "x".repeat(40_000));
        let accepted_history = [
            ChatMessage::user("accepted parent question"),
            ChatMessage::assistant(long_accepted_answer),
            ChatMessage::assistant_tool_calls(
                None::<String>,
                vec![ProviderToolCall {
                    id: "historical-call".to_owned(),
                    name: "read_file".to_owned(),
                    arguments: r#"{"path":"notes.txt"}"#.to_owned(),
                }],
            ),
            ChatMessage::tool_result("historical-call", "read_file", "HISTORICAL_TOOL_ROUND_TAIL"),
        ];
        let selected_skills = ["review".to_owned()];
        let plan = compile_cli_runtime_delivery_plan(
            root.as_path(),
            CLIRuntimeContextBuildInput {
                workspace_id: "workspace_1",
                thread_id: "thread_1",
                initiating_thread_id: "thread_1",
                turn_id: "turn_1",
                runtime_id: "codex-default",
                runtime_label: "Codex CLI",
                runtime_kind: CLIAgentRuntimeKind::Codex,
                model: Some("gpt-5-codex"),
                cwd: Some("/workspace"),
                permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
                history: Some(&accepted_history),
                selected_skill_names: &selected_skills,
                selected_capabilities: None,
            },
        )
        .expect("compile plan");

        let manifest = cli_runtime_prompt_manifest_from_plan(&plan);
        assert_eq!(manifest.profile, PromptManifestProfile::CliRuntime);
        assert!(
            manifest
                .section_ids
                .contains(&"pioneer_cli_runtime_context".to_owned())
        );
        assert!(manifest.section_ids.contains(&"thread_context".to_owned()));
        let user = plan
            .turn_context
            .text
            .find("\"role\":\"user\"")
            .expect("accepted user role should be preserved");
        let assistant = plan
            .turn_context
            .text
            .find("\"role\":\"assistant\"")
            .expect("accepted assistant role should be preserved");
        assert!(user < assistant);
        assert!(plan.turn_context.text.contains("ACCEPTED_HISTORY_TAIL"));
        let tool_call = plan.turn_context.text.find("historical-call").unwrap();
        let tool_result = plan
            .turn_context
            .text
            .find("HISTORICAL_TOOL_ROUND_TAIL")
            .unwrap();
        assert!(
            tool_call < tool_result,
            "the complete tool round must survive atomically"
        );
        assert!(
            manifest
                .section_ids
                .contains(&"current_permissions".to_owned()),
            "the full-access profile is an explicit current-turn fact"
        );
        assert!(plan.turn_context.text.contains("Selected Skills"));
        assert!(plan.turn_context.text.contains("$review"));
        assert!(!plan.provider_instructions.text.contains("$review"));
        assert!(
            !plan
                .bundle
                .diagnostics
                .iter()
                .any(|diagnostic| diagnostic.section_id.as_deref() == Some("thread_context")),
            "accepted history must not be silently truncated by a second prompt budget"
        );
        assert!(
            !plan
                .bundle
                .full_system_text
                .contains("- The filesystem hierarchy is:")
        );
        assert!(!plan.bundle.full_system_text.contains("api prompt file"));
    }

    #[test]
    fn codex_and_claude_bootstrap_keep_portable_replay_reasoning_for_native_return() {
        let root = temp_workspace("portable-reasoning");
        let mut historical = ChatMessage::assistant("retained answer");
        historical.reasoning_content = Some("additional common reasoning".into());
        historical.provider_replay_state = Some(ProviderReplayState::for_model(
            "openrouter",
            "source-model",
            serde_json::json!({"reasoning_details":[
                {"type":"reasoning.encrypted","data":"opaque-secret"},
                {"type":"reasoning.summary","summary":"replay-only reasoning"}
            ]}),
        ));
        historical.provenance = Some(pioneer_provider::MessageProvenance {
            logical_turn_id: Some("turn_1".into()),
            workspace_id: "workspace_1".into(),
            thread_id: "thread_1".into(),
            context_thread: None,
            unit_id: "answer".into(),
            sources: vec![pioneer_provider::MessageSourceRef {
                scope: "context:turn_1".into(),
                id: "source".into(),
                version: "revision:1".into(),
            }],
            source_aliases: vec![],
            ambiguous_input_aliases: vec![],
            complete: true,
            protected_input: false,
            inherited: false,
        });
        let canonical = historical.clone();
        let history = [ChatMessage::user("original question"), historical];
        for (kind, label) in [
            (CLIAgentRuntimeKind::Codex, "Codex CLI"),
            (CLIAgentRuntimeKind::Claude, "Claude CLI"),
        ] {
            let plan = compile_cli_runtime_delivery_plan(
                root.as_path(),
                CLIRuntimeContextBuildInput {
                    workspace_id: "workspace_1",
                    thread_id: "thread_1",
                    initiating_thread_id: "thread_1",
                    turn_id: "turn_2",
                    runtime_id: "runtime",
                    runtime_label: label,
                    runtime_kind: kind,
                    model: None,
                    cwd: Some(root.to_str().unwrap()),
                    permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(
                    ),
                    history: Some(&history),
                    selected_skill_names: &[],
                    selected_capabilities: None,
                },
            )
            .unwrap();
            let text = &plan.turn_context.text;
            assert!(text.contains("original question"));
            assert!(text.contains("additional common reasoning"));
            assert!(text.contains("replay-only reasoning"));
            assert!(!text.contains("opaque-secret"));
            assert!(text.find("original question") < text.find("retained answer"));
            let mut mapping = CLIRuntimeTurnInputMapping {
                input: vec![CLIRuntimeTurnInputItem::Text {
                    text: "current request".into(),
                }],
                diagnostics: vec![],
            };
            prepend_cli_turn_context_and_history_input(
                &mut mapping,
                &plan,
                Some(&history),
                "workspace_1",
                Some(root.to_str().unwrap()),
                label,
            )
            .unwrap();
            let outgoing = serde_json::to_string(&mapping.input).unwrap();
            assert!(outgoing.contains("replay-only reasoning"));
            assert!(!outgoing.contains("opaque-secret"));
        }
        let native = pioneer_provider::history::portable_history_message(&canonical);
        assert_eq!(
            native.reasoning_content.as_deref(),
            Some("additional common reasoning\n\nreplay-only reasoning")
        );
        let native_request = pioneer_provider::history::project_request_for_provider(
            "deepseek",
            pioneer_provider::ChatRequest {
                tool_declarations: None,
                service_mode: None,
                model: "deepseek-chat".into(),
                messages: vec![
                    history[0].clone(),
                    history[1].clone(),
                    ChatMessage::assistant("CLI result"),
                ],
                temperature: None,
                max_tokens: None,
                tools: None,
                tool_choice: None,
                parallel_tool_calls: None,
                reasoning: None,
                compiled_prompt: None,
            },
        )
        .unwrap();
        assert_eq!(
            native_request.messages[1].reasoning_content,
            native.reasoning_content
        );
        assert_eq!(native_request.messages[2].content, "CLI result");
        assert!(native_request.messages[1].provider_replay_state.is_none());
        assert_eq!(history[1], canonical);

        let mut replay_only = canonical.clone();
        replay_only.reasoning_content = None;
        let text = super::thread_context_from_history(&[replay_only.clone()])
            .unwrap()
            .text;
        assert!(text.contains("replay-only reasoning"));
        assert!(!text.contains("opaque-secret"));
        assert_eq!(
            replay_only.provider_replay_state,
            canonical.provider_replay_state
        );
    }

    #[test]
    fn historical_multimodal_content_uses_native_cli_items_without_replay_state() {
        let root = temp_workspace("multimodal");
        let materialized = tempfile::tempdir().expect("materialized artifact root");
        let image_path = materialized.path().join("history.png");
        let mut assistant = ChatMessage::assistant_tool_calls(
            Some("historical assistant answer"),
            vec![ProviderToolCall {
                id: "historical-io1-call".to_owned(),
                name: "read_file".to_owned(),
                arguments: "{}".to_owned(),
            }],
        );
        assistant.reasoning_content = Some("visible historical reasoning".to_owned());
        let history = [
            ChatMessage {
                application_context: Some(serde_json::json!({
                    "version": 1,
                    "kind": "turn_input",
                    "context": "IO1_INTERNAL_CONTEXT_SENTINEL",
                    "inventory": [{"content": "IO1_INTERNAL_INVENTORY_SENTINEL"}],
                    "diagnostics": ["IO1_INTERNAL_DIAGNOSTIC_SENTINEL"],
                    "announced": ["skills_runtime_prompt"],
                    "documents": [{"content": "IO1_INTERNAL_DOCUMENT_SENTINEL"}],
                    "document_sources": [{"path": "IO1_INTERNAL_DOCUMENT_SOURCE_SENTINEL"}],
                })),
                provider_replay_state: Some(ProviderReplayState::new(
                    "native-provider",
                    serde_json::json!({"opaqueSecret":"must-not-cross"}),
                )),
                content_parts: vec![
                    MessageContentPart::Text {
                        text: "look at the historical image".to_owned(),
                    },
                    MessageContentPart::Image {
                        image: MessageAttachment {
                            mime_type: "image/png".to_owned(),
                            name: Some("history.png".to_owned()),
                            size_bytes: Some(42),
                            sha256: None,
                            source: AttachmentDataSource::Path {
                                path: image_path.display().to_string(),
                            },
                            artifact: Some(pioneer_provider::AttachmentArtifactContext {
                                workspace_id: "workspace_1".to_owned(),
                                artifact_id: "artifact_history_image".to_owned(),
                                artifact_version_id: Some("version_history_image".to_owned()),
                            }),
                        },
                    },
                    MessageContentPart::File {
                        file: MessageAttachment::from_url(
                            "https://example.test/history.txt",
                            "text/plain",
                        ),
                    },
                ],
                ..ChatMessage::user(
                    "<pioneer_turn_context>\nvisible historical turn context\n</pioneer_turn_context>\n\noriginal historical question",
                )
            },
            assistant,
            ChatMessage::tool_result("historical-io1-call", "read_file", "historical tool result"),
        ];
        let canonical = history.clone();
        let canonical_json = serde_json::to_string(&history).unwrap();
        let plan = compile_cli_runtime_delivery_plan(
            root.as_path(),
            CLIRuntimeContextBuildInput {
                workspace_id: "workspace_1",
                thread_id: "thread_1",
                initiating_thread_id: "thread_1",
                turn_id: "turn_1",
                runtime_id: "codex-default",
                runtime_label: "Codex CLI",
                runtime_kind: CLIAgentRuntimeKind::Codex,
                model: Some("gpt-5-codex"),
                cwd: Some(root.to_str().unwrap()),
                permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
                history: Some(&history),
                selected_skill_names: &[],
                selected_capabilities: None,
            },
        )
        .unwrap();
        let mut mapping = CLIRuntimeTurnInputMapping {
            input: vec![CLIRuntimeTurnInputItem::Text {
                text: "current question".to_owned(),
            }],
            diagnostics: Vec::new(),
        };
        prepend_cli_turn_context_and_history_input(
            &mut mapping,
            &plan,
            Some(&history),
            "workspace_1",
            Some(root.to_str().unwrap()),
            "Codex CLI",
        )
        .unwrap();
        let serialized = serde_json::to_string(&mapping.input).unwrap();
        assert!(serialized.contains("visible historical turn context"));
        assert!(serialized.contains("original historical question"));
        assert!(serialized.contains("look at the historical image"));
        assert!(serialized.contains("visible historical reasoning"));
        assert!(!serialized.contains("application_context"));
        for sentinel in [
            "IO1_INTERNAL_CONTEXT_SENTINEL",
            "IO1_INTERNAL_INVENTORY_SENTINEL",
            "IO1_INTERNAL_DIAGNOSTIC_SENTINEL",
            "IO1_INTERNAL_DOCUMENT_SENTINEL",
            "IO1_INTERNAL_DOCUMENT_SOURCE_SENTINEL",
        ] {
            assert!(canonical_json.contains(sentinel));
            assert!(
                !serialized.contains(sentinel),
                "internal metadata leaked: {sentinel}"
            );
        }
        let text = mapping
            .input
            .iter()
            .filter_map(|item| match item {
                CLIRuntimeTurnInputItem::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            text.find("original historical question").unwrap()
                < text.find("historical assistant answer").unwrap()
        );
        assert!(
            text.find("historical assistant answer").unwrap()
                < text.find("historical tool result").unwrap()
        );
        assert!(
            text.find("historical tool result").unwrap() < text.find("current question").unwrap()
        );
        let lines = text
            .split_once("<pioneer_conversation_history>\n")
            .unwrap()
            .1
            .split_once("\n</pioneer_conversation_history>")
            .unwrap()
            .0;
        let messages = lines
            .lines()
            .map(|line| serde_json::from_str::<ChatMessage>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[0].content, canonical[0].content);
        assert_eq!(messages[0].content_parts[0], canonical[0].content_parts[0]);
        assert_eq!(messages[1].content, canonical[1].content);
        assert_eq!(messages[1].tool_calls, canonical[1].tool_calls);
        assert_eq!(messages[2].role, pioneer_provider::Role::Tool);
        assert_eq!(messages[2].content, canonical[2].content);
        assert_eq!(messages[2].tool_call_id, canonical[2].tool_call_id);
        assert_eq!(messages[2].name, canonical[2].name);
        assert_eq!(
            messages[1].reasoning_content,
            canonical[1].reasoning_content
        );
        assert!(
            messages
                .iter()
                .all(|message| message.application_context.is_none())
        );

        let mut without_metadata = history.clone();
        for message in &mut without_metadata {
            message.application_context = None;
        }
        let budget = completed_cli_history_budget(
            &history,
            "workspace_1",
            Some(root.to_str().unwrap()),
            CLIAgentRuntimeKind::Codex,
        )
        .unwrap();
        let clean_budget = completed_cli_history_budget(
            &without_metadata,
            "workspace_1",
            Some(root.to_str().unwrap()),
            CLIAgentRuntimeKind::Codex,
        )
        .unwrap();
        assert_eq!(
            budget.0, clean_budget.0,
            "budget must use the same metadata-free projection as delivery"
        );
        assert_eq!(budget.1, clean_budget.1);
        let media = |entries: &[pioneer_provider::attachments::MediaInputEstimate]| {
            entries
                .iter()
                .map(|entry| (entry.message, entry.part, entry.input_tokens))
                .collect::<Vec<_>>()
        };
        assert_eq!(media(&budget.2), media(&clean_budget.2));
        assert_eq!(
            history, canonical,
            "CLI projection must not mutate canonical history"
        );
        assert_eq!(serde_json::to_string(&history).unwrap(), canonical_json);
        assert_eq!(
            pioneer_provider::history::portable_history_message(&history[0]).application_context,
            canonical[0].application_context
        );
        assert!(serialized.contains("historical image message=0 part=1"));
        assert!(serialized.contains("history.png"));
        assert!(serialized.contains("https://example.test/history.txt"));
        assert!(serialized.contains("current question"));
        assert!(!serialized.contains("opaqueSecret"));
        assert!(matches!(
            &mapping.input[2],
            CLIRuntimeTurnInputItem::LocalImage { path }
                if path == image_path.to_string_lossy().as_ref()
        ));
    }

    #[test]
    fn oversized_atomic_bootstrap_is_rejected_before_adapter_send() {
        let mapping = CLIRuntimeTurnInputMapping {
            input: vec![CLIRuntimeTurnInputItem::Text {
                text: "x".repeat(32_000),
            }],
            diagnostics: Vec::new(),
        };
        let root = temp_workspace("oversized");
        let plan = compile_cli_runtime_delivery_plan(
            root.as_path(),
            CLIRuntimeContextBuildInput {
                workspace_id: "workspace_1",
                thread_id: "thread_1",
                initiating_thread_id: "thread_1",
                turn_id: "turn_1",
                runtime_id: "codex-default",
                runtime_label: "Codex CLI",
                runtime_kind: CLIAgentRuntimeKind::Codex,
                model: Some("tiny-model"),
                cwd: Some(root.to_str().unwrap()),
                permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
                history: None,
                selected_skill_names: &[],
                selected_capabilities: None,
            },
        )
        .unwrap();
        let error = validate_cli_runtime_turn_input_frame(
            &mapping,
            &plan,
            Some(128),
            CLIAgentRuntimeKind::Codex,
        )
        .unwrap_err();
        let error = format!("{error:#}");
        assert!(error.contains("selected model limit of 128"));
    }

    #[test]
    fn codex_input_limit_counts_unicode_text_across_items_at_the_exact_boundary() {
        let root = temp_workspace("codex-input-chars");
        let mut plan = compile_cli_runtime_delivery_plan(
            root.as_path(),
            CLIRuntimeContextBuildInput {
                workspace_id: "workspace_1",
                thread_id: "thread_1",
                initiating_thread_id: "thread_1",
                turn_id: "turn_1",
                runtime_id: "codex",
                runtime_label: "Codex CLI",
                runtime_kind: CLIAgentRuntimeKind::Codex,
                model: Some("test-model"),
                cwd: Some(root.to_str().unwrap()),
                permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
                history: None,
                selected_skill_names: &[],
                selected_capabilities: None,
            },
        )
        .unwrap();
        // Provider instructions are a separate field, outside Codex's input cap.
        plan.provider_instructions.text = "i".repeat(super::MAX_CODEX_INPUT_TEXT_CHARS + 1);
        for chars in [
            super::MAX_CODEX_INPUT_TEXT_CHARS - 1,
            super::MAX_CODEX_INPUT_TEXT_CHARS,
            super::MAX_CODEX_INPUT_TEXT_CHARS + 1,
        ] {
            let first = "😀".repeat(chars / 2);
            // Two scalar values, one grapheme: a letter and combining accent.
            let second_chars = chars - chars / 2;
            let second = format!(
                "{}{}",
                "e\u{301}".repeat(second_chars / 2),
                if second_chars % 2 == 1 { "Ж" } else { "" },
            );
            let mapping = CLIRuntimeTurnInputMapping {
                input: vec![
                    CLIRuntimeTurnInputItem::Text { text: first },
                    CLIRuntimeTurnInputItem::Text { text: second },
                    CLIRuntimeTurnInputItem::Image {
                        url: "url".repeat(64),
                    },
                    CLIRuntimeTurnInputItem::LocalImage {
                        path: "missing.png".into(),
                    },
                    CLIRuntimeTurnInputItem::Skill {
                        name: "skill".into(),
                        path: "path".repeat(64),
                    },
                ],
                diagnostics: Vec::new(),
            };
            assert_eq!(super::codex_input_text_chars(&mapping.input), chars);
            assert!(
                serde_json::to_vec(&mapping.input).unwrap().len()
                    < super::MAX_CLI_TURN_INPUT_FRAME_BYTES
            );
            let result = validate_cli_runtime_turn_input_frame(
                &mapping,
                &plan,
                None,
                CLIAgentRuntimeKind::Codex,
            );
            if chars <= super::MAX_CODEX_INPUT_TEXT_CHARS {
                result.unwrap();
            } else {
                let error = result.unwrap_err().to_string();
                assert!(error.contains("1048577 Unicode scalar values"));
                assert!(error.contains("maximum length of 1048576 characters"));
            }
            // Claude still admits the same textual request under the frame cap.
            let mut claude = mapping.clone();
            claude
                .input
                .retain(|item| !matches!(item, CLIRuntimeTurnInputItem::LocalImage { .. }));
            validate_cli_runtime_turn_input_frame(
                &claude,
                &plan,
                None,
                CLIAgentRuntimeKind::Claude,
            )
            .unwrap();
        }
    }

    #[test]
    fn codex_history_budget_uses_prepared_text_and_current_input_headroom() {
        let mapping = |text: String| CLIRuntimeTurnInputMapping {
            input: vec![CLIRuntimeTurnInputItem::Text { text }],
            diagnostics: Vec::new(),
        };
        let current = mapping("current".into());
        assert!(
            super::CodexTransferHistoryBudget::from_prepared_input(&current, &current,).is_none()
        );
        let full = mapping(format!(
            "{}current",
            "x".repeat(super::MAX_CODEX_INPUT_TEXT_CHARS)
        ));
        let small =
            super::CodexTransferHistoryBudget::from_prepared_input(&full, &current).unwrap();
        let near_limit = mapping("y".repeat(super::MAX_CODEX_INPUT_TEXT_CHARS - 1_024));
        let tight_full = mapping(format!(
            "{}{}",
            "x".repeat(super::MAX_CODEX_INPUT_TEXT_CHARS),
            "y".repeat(super::MAX_CODEX_INPUT_TEXT_CHARS - 1_024)
        ));
        let tight =
            super::CodexTransferHistoryBudget::from_prepared_input(&tight_full, &near_limit)
                .unwrap();
        let desired = tight.history_token_target(10_000, 2);
        assert!(desired < small.history_token_target(10_000, 2));
        assert!(small.history_token_target(10_000, 4) < small.history_token_target(10_000, 2));
        let transfer = super::CliTransferHistoryBudget {
            max_input_tokens: None,
            attempt: 0,
            codex: Some(tight),
        };
        for input_limit in [None, Some(900_000)] {
            let model = pioneer_compaction::ModelBudget::new(Some(1_000_000), input_limit, None);
            let reserve = model.output_reserve(None).unwrap();
            let fixed = transfer.fixed_input_tokens(&model, 10_000, reserve);
            assert!(model.fits(fixed + desired, reserve, false));
            assert!(!model.fits(fixed + 10_000, reserve, false));
            assert_eq!(
                crate::compaction::estimated_input_capacity(&model, reserve, false) - fixed,
                desired
            );
        }
        assert_eq!(small.available_chars, super::MAX_CODEX_INPUT_TEXT_CHARS - 7);
    }

    #[test]
    fn cli_transfer_retries_shrink_history_within_the_runtime_input_limit() {
        let model = pioneer_compaction::ModelBudget::new(Some(400_000), Some(50_000), None);
        let reserve = model.output_reserve(None).unwrap();
        let capacity = crate::compaction::estimated_input_capacity(&model, reserve, false);
        for attempt in 0..3 {
            let transfer = super::CliTransferHistoryBudget {
                max_input_tokens: Some(50_000),
                attempt,
                codex: None,
            };
            let fixed = transfer.fixed_input_tokens(&model, 120_000, reserve);
            let target = capacity >> (attempt + 1);
            assert!(model.fits(fixed + target, reserve, false));
            assert!(!model.fits(fixed + target + 1, reserve, false));
        }
    }

    #[test]
    fn claude_frame_preflight_counts_materialized_local_image_bytes() {
        let root = temp_workspace("claude-image-frame");
        let image = root.join("historical.png");
        std::fs::write(&image, vec![0_u8; 6 * 1024 * 1024]).unwrap();
        let plan = compile_cli_runtime_delivery_plan(
            root.as_path(),
            CLIRuntimeContextBuildInput {
                workspace_id: "workspace_1",
                thread_id: "thread_1",
                initiating_thread_id: "thread_1",
                turn_id: "turn_1",
                runtime_id: "claude",
                runtime_label: "Claude CLI",
                runtime_kind: CLIAgentRuntimeKind::Claude,
                model: Some("test-model"),
                cwd: Some(root.to_str().unwrap()),
                permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
                history: None,
                selected_skill_names: &[],
                selected_capabilities: None,
            },
        )
        .unwrap();
        let mapping = CLIRuntimeTurnInputMapping {
            input: vec![CLIRuntimeTurnInputItem::LocalImage {
                path: image.to_string_lossy().into_owned(),
            }],
            diagnostics: Vec::new(),
        };
        assert!(
            validate_cli_runtime_turn_input_frame(
                &mapping,
                &plan,
                None,
                CLIAgentRuntimeKind::Claude,
            )
            .unwrap_err()
            .to_string()
            .contains("request frame")
        );
        assert!(
            validate_cli_runtime_turn_input_frame(
                &mapping,
                &plan,
                None,
                CLIAgentRuntimeKind::Codex,
            )
            .is_ok()
        );
    }

    #[test]
    fn claude_image_uses_visual_tokens_under_a_model_limit() {
        let root = temp_workspace("claude-image-model-tokens");
        let image = root.join("image.png");
        let pixels = image::RgbImage::from_fn(1024, 1024, |x, y| {
            let mut value = (u64::from(y) << 10) | u64::from(x);
            value = value.wrapping_add(0x9e3779b97f4a7c15);
            value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
            value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
            value ^= value >> 31;
            image::Rgb([value as u8, (value >> 8) as u8, (value >> 16) as u8])
        });
        pixels.save(&image).unwrap();
        let plan = compile_cli_runtime_delivery_plan(
            root.as_path(),
            CLIRuntimeContextBuildInput {
                workspace_id: "workspace_1",
                thread_id: "thread_1",
                initiating_thread_id: "thread_1",
                turn_id: "turn_1",
                runtime_id: "claude",
                runtime_label: "Claude CLI",
                runtime_kind: CLIAgentRuntimeKind::Claude,
                model: Some("claude-sonnet-4"),
                cwd: Some(root.to_str().unwrap()),
                permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
                history: None,
                selected_skill_names: &[],
                selected_capabilities: None,
            },
        )
        .unwrap();
        let mapping = CLIRuntimeTurnInputMapping {
            input: vec![CLIRuntimeTurnInputItem::LocalImage {
                path: image.to_string_lossy().into_owned(),
            }],
            diagnostics: Vec::new(),
        };
        assert!(std::fs::metadata(&image).unwrap().len() > 1_000_000);
        validate_cli_runtime_turn_input_frame(
            &mapping,
            &plan,
            Some(20_000),
            CLIAgentRuntimeKind::Claude,
        )
        .expect("visual token estimate should admit an ordinary image below the byte cap");
    }

    #[test]
    fn cli_image_payload_has_separate_token_and_byte_accounting() {
        let input = |length| {
            vec![CLIRuntimeTurnInputItem::Image {
                url: format!("data:image/png;base64,{}", "A".repeat(length)),
            }]
        };
        let small = input(16);
        let large = input(1024);
        for runtime in [CLIAgentRuntimeKind::Codex, CLIAgentRuntimeKind::OpenCode] {
            assert_eq!(
                super::cli_input_size(&small, runtime).unwrap(),
                super::cli_input_size(&large, runtime).unwrap()
            );
        }
        let claude_small = super::cli_input_size(&small, CLIAgentRuntimeKind::Claude).unwrap();
        let claude_large = super::cli_input_size(&large, CLIAgentRuntimeKind::Claude).unwrap();
        assert_eq!(
            claude_large.utf16_units - claude_small.utf16_units,
            1024 - 16
        );
        let small_bytes = pioneer_compaction::estimator::json_size(&small)
            .unwrap()
            .bytes;
        let large_bytes = pioneer_compaction::estimator::json_size(&large)
            .unwrap()
            .bytes;
        assert_eq!(large_bytes - small_bytes, 1024 - 16);
    }

    #[test]
    fn completed_cli_history_counts_the_actual_media_frame_once() {
        let mut message = ChatMessage::user("accepted history");
        message.content_parts.push(MessageContentPart::image(
            pioneer_provider::MessageAttachment::from_url(
                "https://fixture.invalid/image.png",
                "image/png",
            ),
        ));
        for message_count in [1usize, 12] {
            let mut history = (0..message_count - 1)
                .map(|index| ChatMessage::assistant(format!("accepted history {index} 🌍\"\n")))
                .collect::<Vec<_>>();
            history.push(message.clone());
            let mapping =
                historical_attachment_inputs(&history, "workspace", None, "Codex CLI").unwrap();
            let mut input = vec![CLIRuntimeTurnInputItem::Text {
                text: thread_context_from_history(&history).unwrap().text,
            }];
            input.extend(mapping.input);
            let (tokens, per_message, media) = completed_cli_history_budget(
                &history,
                "workspace",
                None,
                pioneer_protocol::CLIAgentRuntimeKind::Codex,
            )
            .unwrap();
            assert_eq!(
                tokens,
                pioneer_compaction::text_tokens(&serde_json::to_string(&input).unwrap())
            );
            assert_eq!(per_message.len(), message_count);
            if message_count == 1 {
                assert_eq!(per_message, vec![tokens]);
            }
            assert_eq!((media[0].message, media[0].part), (message_count - 1, 0));
            assert!(media[0].input_tokens > 0);
            assert!(matches!(
                history.last().unwrap().content_parts[0],
                MessageContentPart::Image { .. }
            ));
        }
    }

    #[test]
    fn unsupported_historical_media_is_rejected_instead_of_becoming_text() {
        let root = temp_workspace("historical-audio");
        let history = [ChatMessage::user_parts(vec![MessageContentPart::audio(
            MessageAttachment::from_url("https://example.test/history.wav", "audio/wav"),
        )])];
        let plan = compile_cli_runtime_delivery_plan(
            root.as_path(),
            CLIRuntimeContextBuildInput {
                workspace_id: "workspace_1",
                thread_id: "thread_1",
                initiating_thread_id: "thread_1",
                turn_id: "turn_1",
                runtime_id: "codex-default",
                runtime_label: "Codex CLI",
                runtime_kind: CLIAgentRuntimeKind::Codex,
                model: Some("gpt-5-codex"),
                cwd: Some(root.to_str().unwrap()),
                permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
                history: Some(&history),
                selected_skill_names: &[],
                selected_capabilities: None,
            },
        )
        .unwrap();
        let mut mapping = CLIRuntimeTurnInputMapping {
            input: vec![CLIRuntimeTurnInputItem::Text {
                text: "current question".to_owned(),
            }],
            diagnostics: Vec::new(),
        };
        let error = prepend_cli_turn_context_and_history_input(
            &mut mapping,
            &plan,
            Some(&history),
            "workspace_1",
            Some(root.to_str().unwrap()),
            "Codex CLI",
        )
        .unwrap_err();
        assert!(format!("{error:#}").contains("not supported by CLI runtimes"));
    }

    #[test]
    fn cli_runtime_context_is_prepended_to_runtime_input_mapping() {
        let root = temp_workspace("input");
        let plan = compile_cli_runtime_delivery_plan(
            root.as_path(),
            CLIRuntimeContextBuildInput {
                workspace_id: "workspace_1",
                thread_id: "thread_1",
                initiating_thread_id: "thread_1",
                turn_id: "turn_1",
                runtime_id: "claude-default",
                runtime_label: "Claude CLI",
                runtime_kind: CLIAgentRuntimeKind::Claude,
                model: None,
                cwd: None,
                permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
                history: None,
                selected_skill_names: &[],
                selected_capabilities: None,
            },
        )
        .expect("compile bundle");
        let mut mapping = CLIRuntimeTurnInputMapping {
            input: vec![CLIRuntimeTurnInputItem::Text {
                text: "user request".to_owned(),
            }],
            diagnostics: Vec::new(),
        };

        assert!(prepend_cli_turn_context_input(
            &mut mapping,
            &plan,
            "Claude CLI"
        ));
        let CLIRuntimeTurnInputItem::Text { text } = &mapping.input[0] else {
            panic!("prepended Pioneer turn context should be text input");
        };
        assert!(text.contains("Pioneer Context"));
        assert!(text.contains("Claude CLI"));
        assert!(!text.contains("Codex CLI"));
        assert_eq!(mapping.input.len(), 2);
        assert!(
            mapping
                .diagnostics
                .iter()
                .any(|diagnostic| diagnostic.code == "cli_runtime_input.turn_context_mapped")
        );
    }

    #[test]
    fn nested_child_bootstrap_preserves_each_accepted_level_before_current_input() {
        for depth in 1..=3 {
            let root = temp_workspace(format!("nested-{depth}").as_str());
            let mut history = vec![ChatMessage::user("accepted immediate-parent basis")];
            for level in 1..=depth {
                history.push(ChatMessage::assistant(format!(
                    "accepted child output level {level}"
                )));
            }
            let plan = compile_cli_runtime_delivery_plan(
                root.as_path(),
                CLIRuntimeContextBuildInput {
                    workspace_id: "workspace_nested",
                    thread_id: "nested_child",
                    initiating_thread_id: "root_thread",
                    turn_id: "current_nested_turn",
                    runtime_id: "codex-default",
                    runtime_label: "Codex CLI",
                    runtime_kind: CLIAgentRuntimeKind::Codex,
                    model: Some("gpt-5-codex"),
                    cwd: Some("/workspace"),
                    permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(
                    ),
                    history: Some(history.as_slice()),
                    selected_skill_names: &[],
                    selected_capabilities: None,
                },
            )
            .expect("nested accepted history should compile");
            let mut mapping = CLIRuntimeTurnInputMapping {
                input: vec![CLIRuntimeTurnInputItem::Text {
                    text: "CURRENT NESTED QUESTION".to_owned(),
                }],
                diagnostics: Vec::new(),
            };
            assert!(prepend_cli_turn_context_input(
                &mut mapping,
                &plan,
                "Codex CLI"
            ));
            let provider_input = serde_json::to_string(&mapping.input).unwrap();
            let parent = provider_input
                .find("accepted immediate-parent basis")
                .unwrap();
            let mut preceding = parent;
            for level in 1..=depth {
                let current = provider_input
                    .find(format!("accepted child output level {level}").as_str())
                    .unwrap();
                assert!(preceding < current);
                preceding = current;
            }
            let current = provider_input.find("CURRENT NESTED QUESTION").unwrap();
            assert!(preceding < current);
            assert!(!provider_input.contains("LATE PARENT APPEND"));
            assert!(!provider_input.contains("UNAUTHORIZED SIBLING"));
        }
    }

    #[test]
    fn cli_runtime_context_build_input_carries_restricted_permissions() {
        let root = temp_workspace("permissions");
        let plan = compile_cli_runtime_delivery_plan(
            root.as_path(),
            CLIRuntimeContextBuildInput {
                workspace_id: "workspace_1",
                thread_id: "thread_1",
                initiating_thread_id: "thread_1",
                turn_id: "turn_1",
                runtime_id: "codex-default",
                runtime_label: "Codex CLI",
                runtime_kind: CLIAgentRuntimeKind::Codex,
                model: Some("gpt-5-codex"),
                cwd: Some("/workspace"),
                permission_profile: pioneer_protocol::TurnPermissionProfileSnapshot::from_mode(
                    pioneer_protocol::TurnPermissionMode::Supervised,
                    pioneer_protocol::TurnPermissionProfileSource::Composer,
                ),
                history: None,
                selected_skill_names: &[],
                selected_capabilities: None,
            },
        )
        .expect("compile bundle");

        let manifest = cli_runtime_prompt_manifest_from_plan(&plan);
        assert!(
            manifest
                .section_ids
                .contains(&"current_permissions".to_owned())
        );
        assert!(plan.turn_context.text.contains("## Current Permissions"));
        assert!(plan.turn_context.text.contains("- mode: supervised"));
        assert!(
            !plan
                .provider_instructions
                .text
                .contains("Current Permissions")
        );
    }

    #[test]
    fn selected_mcp_context_requires_provider_neutral_tool_discovery() {
        let projection = mcp_projection();
        let selected =
            cli_runtime_mcp_capabilities_input(Some(&projection)).expect("selected MCP input");

        let root = temp_workspace("selected_mcp");
        let plan = compile_cli_runtime_delivery_plan(
            root.as_path(),
            CLIRuntimeContextBuildInput {
                workspace_id: "workspace_1",
                thread_id: "thread_1",
                initiating_thread_id: "thread_1",
                turn_id: "turn_1",
                runtime_id: "codex-default",
                runtime_label: "Codex CLI",
                runtime_kind: CLIAgentRuntimeKind::Codex,
                model: Some("gpt-5-codex"),
                cwd: Some("/workspace"),
                permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
                history: None,
                selected_skill_names: &[],
                selected_capabilities: Some(selected),
            },
        )
        .expect("compile selected MCP context");
        let manifest = cli_runtime_prompt_manifest_from_plan(&plan);
        assert!(
            manifest
                .section_ids
                .contains(&"selected_capabilities".to_owned())
        );
        assert!(plan.provider_instructions.text.contains(
            "Before answering or acting, determine whether an actually attached MCP capability"
        ));
        assert!(plan.turn_context.text.contains("2 executable MCP tool(s)"));
        assert!(
            plan.provider_instructions
                .text
                .contains("check the runtime catalog or its available discovery mechanism")
        );
        assert!(
            plan.provider_instructions
                .text
                .contains("Do not invoke unrelated tools")
        );
        assert!(
            plan.provider_instructions
                .text
                .contains("Do not call absent tools")
        );
        assert!(!plan.provider_instructions.text.contains("tool_search"));
        assert!(!plan.provider_instructions.text.contains("ALL_TOOLS"));
        assert!(plan.turn_context.text.contains("resend: 1 tool(s)"));
        assert!(plan.turn_context.text.contains("mcp_resend_send_email"));
        assert!(
            !plan
                .provider_instructions
                .text
                .contains("UNTRUSTED DESCRIPTION"),
            "MCP-controlled descriptions must not enter governing context"
        );
        assert!(!plan.turn_context.text.contains("tool_search"));
    }

    #[test]
    fn cli_new_turn_facts_preserve_saved_input_and_native_items() {
        // One shared mapping is consumed by all three CLI adapters; their
        // existing request fixtures own transport serialization separately.
        for (runtime, label, kind) in [
            ("codex", "Codex CLI", CLIAgentRuntimeKind::Codex),
            ("claude", "Claude CLI", CLIAgentRuntimeKind::Claude),
            ("opencode", "OpenCode", CLIAgentRuntimeKind::OpenCode),
        ] {
            let root = temp_workspace(&format!("turn-facts-{runtime}"));
            let skills = ["second".to_owned(), "first".to_owned()];
            let make_plan = |turn, cwd, selected: &[String], capabilities: bool| {
                compile_cli_runtime_delivery_plan(
                    &root,
                    CLIRuntimeContextBuildInput {
                        workspace_id: "workspace_facts",
                        thread_id: "thread_facts",
                        initiating_thread_id: "thread_facts",
                        turn_id: turn,
                        runtime_id: runtime,
                        runtime_label: label,
                        runtime_kind: kind,
                        model: Some("model"),
                        cwd: Some(cwd),
                        permission_profile:
                            pioneer_protocol::default_turn_permission_profile_snapshot(),
                        history: None,
                        selected_skill_names: selected,
                        selected_capabilities: if capabilities {
                            cli_runtime_mcp_capabilities_input(Some(&mcp_projection()))
                        } else {
                            None
                        },
                    },
                )
                .unwrap()
            };
            let first = make_plan("turn_before", "/before", &skills, true);
            let original = vec![
                CLIRuntimeTurnInputItem::Text {
                    text: "original user command".to_owned(),
                },
                CLIRuntimeTurnInputItem::Image {
                    url: "https://example.com/image.png".to_owned(),
                },
                CLIRuntimeTurnInputItem::Skill {
                    name: "first".to_owned(),
                    path: "/skills/first/SKILL.md".to_owned(),
                },
            ];
            let mut mapping = CLIRuntimeTurnInputMapping {
                input: original.clone(),
                diagnostics: vec![],
            };
            super::prepend_cli_environment_input(
                &mut mapping,
                &pioneer_protocol::TurnExecutionSecuritySnapshot::unrestricted_full_access(
                    "/before", 0,
                ),
            );
            prepend_cli_turn_context_input(&mut mapping, &first, label);
            let saved = serde_json::to_string(&mapping).unwrap();
            assert!(saved.contains("Date:"));
            assert!(saved.contains("Filesystem scope:"));
            assert!(saved.contains("Approval:"));
            assert_eq!(
                serde_json::to_value(&mapping.input[2..]).unwrap(),
                serde_json::to_value(&original).unwrap()
            );
            assert!(
                first.turn_context.text.find("second").unwrap()
                    < first.turn_context.text.find("first").unwrap()
            );
            let mut next = make_plan("turn_after", "/after", &[], true);
            let persisted = super::persist_inventory_mapping(&saved, &first).unwrap();
            let unknown = next.turn_context.clone();
            assert!(unknown.text.contains("Selected Capabilities"));
            super::apply_inventory_mapping(&mut next, Some(&persisted)).unwrap();
            assert_eq!(
                next.turn_context, unknown,
                "native retention is unknown after automatic compaction; resend a bounded baseline"
            );
            // An older exact slice can differ at the same section ID/name.
            // Descriptions/references are compared as full saved text, never
            // treated as announced merely because their name was unchanged.
            let mut older: serde_json::Value = serde_json::from_str(&persisted).unwrap();
            older["pioneerInventory"][0]["content"] =
                serde_json::json!("Former description and reference: tool:v1");
            let older = serde_json::to_string(&older).unwrap();
            let mut changed = make_plan("changed", "/after", &[], true);
            super::apply_inventory_mapping(&mut changed, Some(&older)).unwrap();
            assert!(
                changed
                    .turn_context
                    .text
                    .contains("Current bounded slice replaces")
            );
            assert!(changed.turn_context.text.contains("mcp_resend_send_email"));
            assert!(!changed.turn_context.text.contains("tool:v1"));
            let mut disabled = make_plan("disabled", "/after", &[], false);
            super::apply_inventory_mapping(&mut disabled, Some(&persisted)).unwrap();
            assert!(
                disabled
                    .turn_context
                    .text
                    .contains("Previously shown slice is no longer available")
            );
            assert!(!disabled.turn_context.text.contains("mcp_resend_send_email"));
            let mut bootstrap = make_plan("bootstrap", "/after", &[], true);
            super::apply_inventory_mapping(&mut bootstrap, None).unwrap();
            assert!(
                bootstrap
                    .turn_context
                    .text
                    .contains("Selected Capabilities")
            );
            assert_eq!(first.provider_instructions, next.provider_instructions);
            assert!(next.turn_context.text.contains("turn_after"));
            assert!(next.turn_context.text.contains("/after"));
            assert!(!next.turn_context.text.contains("$second"));
            assert!(!next.turn_context.text.contains("$first"));
            assert!(next.turn_context.text.contains("empty"));
            // Replay uses the durable bytes, with the previous user context,
            // attachments and native Skill item in their original positions.
            let restored: CLIRuntimeTurnInputMapping = serde_json::from_str(&saved).unwrap();
            assert_eq!(serde_json::to_string(&restored).unwrap(), saved);
            let old_wire = serde_json::to_string(&restored.input).unwrap();
            assert!(old_wire.contains("turn_before"));
            assert!(!old_wire.contains("turn_after"));
            assert!(old_wire.contains("/before"));
            assert!(!old_wire.contains("/after"));
        }
    }

    #[test]
    fn explicit_cli_selection_keeps_order_and_excludes_required_exports() {
        let plan = |id: &str, name: &str| crate::cli_runtime::skills::CliRuntimeSkillInstallPlan {
            plugin_id: None,
            package_owner: None,
            skill_id: pioneer_protocol::SkillId::new(id).unwrap(),
            owner: None,
            slug: name.to_owned(),
            source: "/source".into(),
            destination: "/destination".into(),
            native_skills_root: "/native".into(),
            receipt_path: "/receipt".into(),
            runtime_id: "codex".to_owned(),
            runtime_kind: "codex".to_owned(),
            install_name: name.to_owned(),
            skill_slug: name.to_owned(),
            source_kind: "user".to_owned(),
        };
        let plans = [
            plan("AAAAAAAAAAAAAAAAAAAAA", "first"),
            plan("BBBBBBBBBBBBBBBBBBBBB", "second"),
            plan("CCCCCCCCCCCCCCCCCCCCC", "pioneer-system-tasks"),
        ];
        let capabilities = [1, 0].map(|index| pioneer_protocol::TurnCapability {
            id: pioneer_protocol::skill_capability_key(&plans[index].skill_id),
            kind: pioneer_protocol::TurnCapabilityKind::Skill {
                skill_id: plans[index].skill_id.clone(),
                pack_id: None,
            },
            label: None,
        });
        assert_eq!(
            super::explicit_cli_skill_names(&capabilities, &plans),
            ["second", "first"]
        );
        assert!(super::explicit_cli_skill_names(&[], &plans).is_empty());
    }
}
