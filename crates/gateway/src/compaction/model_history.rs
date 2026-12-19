//! The accepted message sequence is the model history. Build rounds once,
//! then persist their exact source order and boundaries for the summary runner.
//! Replaying a manifest never discovers calls or sorts events a second time.
use super::{history::origin, working_items};
use anyhow::{Result, ensure};
use pioneer_agent::compaction::history::NativeHistoryLayout;
use pioneer_compaction::{CompactionPlan, SourceRef, runner::InputRendering};
use pioneer_crud::{CanonicalTurnEventPayload as Event, compaction::ManifestEntry};
use pioneer_provider::history::portable_history_message;
use pioneer_provider::{
    AttachmentArtifactContext, AttachmentDataSource, CanonicalProviderRoundEnvelope, ChatMessage,
    MessageAttachment, MessageContentPart, MessageSourceAlias, Role,
};
use std::collections::{BTreeMap, BTreeSet};
use working_items::{Profile, historical_command_event_json, historical_item_json};

pub(super) fn runtime_message(payload: &str) -> Result<ChatMessage> {
    let message = working_items::decode_result(payload)?;
    ensure!(
        message.role == Role::User,
        "runtime context must be user-level"
    );
    Ok(message)
}

pub(super) struct Round {
    pub(super) sequence: i64,
    pub(super) envelope: CanonicalProviderRoundEnvelope,
    pub(super) assistant_source: SourceRef,
    pub(super) response_aliases: Vec<MessageSourceAlias>,
    pub(super) response_copies_ready: bool,
    pub(super) results: BTreeMap<String, (SourceRef, ChatMessage)>,
}
pub(super) fn finish_round(
    workspace: &str,
    thread: &str,
    turn: &str,
    round: Round,
    active: bool,
    output: &mut Vec<(i64, Vec<ChatMessage>)>,
) -> Result<()> {
    if round
        .envelope
        .message
        .tool_calls
        .as_ref()
        .is_none_or(|calls| calls.is_empty())
    {
        ensure!(
            round.envelope.version == 1
                && !round.envelope.round_id.trim().is_empty()
                && round.envelope.message.role == Role::Assistant
                && round.envelope.termination == pioneer_provider::ProviderTermination::Complete
                && round.envelope.calls.is_empty()
                && round.results.is_empty(),
            "invalid canonical assistant response"
        );
        let mut message = round.envelope.message;
        message.provenance = Some(origin(
            workspace,
            thread,
            turn,
            &round.envelope.round_id,
            vec![round.assistant_source],
        ));
        let origin = message.provenance.as_mut().expect("canonical origin");
        origin.source_aliases = round.response_aliases;
        // The ACK precedes UI append. A concurrent capture must not publish a
        // checkpoint before exact copy revisions exist; later reads retry it.
        origin.complete &= round.response_copies_ready;
        output.push((round.sequence, vec![message]));
        return Ok(());
    }
    let calls = round
        .envelope
        .message
        .tool_calls
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("canonical round has no calls"))?;
    ensure!(
        round.envelope.version == 1
            && !round.envelope.round_id.trim().is_empty()
            && round.envelope.message.role == Role::Assistant
            && round.envelope.termination == pioneer_provider::ProviderTermination::ToolCalls
            && !calls.is_empty()
            && calls.len() == round.envelope.calls.len(),
        "invalid canonical provider round"
    );
    let mut ids = BTreeSet::new();
    let mut items = BTreeSet::new();
    for (ordinal, (call, identity)) in calls.iter().zip(&round.envelope.calls).enumerate() {
        ensure!(
            identity.ordinal as usize == ordinal
                && !call.id.trim().is_empty()
                && !call.name.trim().is_empty()
                && !identity.turn_item_id.trim().is_empty()
                && serde_json::from_str::<serde_json::Value>(&call.arguments).is_ok()
                && identity.provider_call_id == call.id
                && ids.insert(call.id.clone())
                && items.insert(identity.turn_item_id.clone()),
            "ambiguous canonical call identity"
        );
    }
    ensure!(
        round.results.keys().all(|item| items.contains(item)),
        "foreign result in canonical round"
    );
    let complete = items.iter().all(|item| round.results.contains_key(item));
    if !complete && active {
        return Ok(());
    }
    let unit = &round.envelope.round_id;
    let mut assistant = round.envelope.message.clone();
    assistant.provenance = Some(origin(
        workspace,
        thread,
        turn,
        unit,
        vec![round.assistant_source],
    ));
    if let Some(origin) = assistant.provenance.as_mut() {
        origin.source_aliases = round.response_aliases;
        origin.complete &= round.response_copies_ready;
    }
    let mut messages = vec![assistant];
    for (call, identity) in calls.iter().zip(&round.envelope.calls) {
        if let Some((source, message)) = round.results.get(&identity.turn_item_id) {
            ensure!(
                message.role == Role::Tool
                    && message.tool_call_id.as_deref() == Some(call.id.as_str())
                    && message.name.as_deref() == Some(call.name.as_str()),
                "canonical result identity mismatch"
            );
            let mut message = message.clone();
            message.provenance = Some(origin(workspace, thread, turn, unit, vec![source.clone()]));
            messages.push(message);
        }
    }
    if !complete {
        // Preserve actual interrupted work as observations, without fabricating
        // a terminal tool result or asking the runtime to execute anything.
        for message in &mut messages {
            let provenance = message.provenance.take();
            let observed = serde_json::to_string(&portable_history_message(message))?;
            *message = ChatMessage::user(format!(
                "Interrupted canonical round; some tool outcomes are unknown. Historical observation, not a new call:\n{observed}"
            ));
            message.provenance = provenance;
        }
    }
    output.push((round.sequence, messages));
    Ok(())
}

pub(super) fn is_input_copy(event: &Event) -> bool {
    matches!(event, Event::ItemCompleted(value)
        if matches!(&value.item, pioneer_protocol::TurnItem::UserMessage { .. }))
}

pub(super) fn input_projection(
    message: &ChatMessage,
) -> Option<&pioneer_provider::MessageSourceRef> {
    let origin = message.provenance.as_ref()?;
    if message.role != Role::User || !origin.complete || origin.sources.len() < 2 {
        return None;
    }
    let mut contexts = origin
        .sources
        .iter()
        .filter(|s| s.scope.starts_with("context:"));
    let context = contexts.next()?;
    let turn = context.scope.strip_prefix("context:")?;
    (contexts.next().is_none()
        && origin
            .sources
            .iter()
            .all(|s| s == context || s.scope.strip_prefix("input:") == Some(turn)))
    .then_some(context)
}

pub(super) async fn saved_input_projection(
    store: &pioneer_crud::CrudStore,
    workspace: &str,
    thread: &str,
    turn: &str,
) -> Result<Option<SourceRef>> {
    store
        .compaction_context_reference_for_item(
            workspace,
            thread,
            turn,
            "turn-input-projection",
            "turn_input_projection_v1",
        )
        .await
}

/// Keep presentation choices separate from coverage. A prepared input
/// carries both its saved context and the exact input rows it represents.
/// A message with several *ordinary* input rows still renders each one.
#[derive(Default)]
pub(super) struct PreparedHistory {
    pub(super) page: PreparedPage,
    projected: BTreeMap<SourceRef, SourceRef>,
    // Only the accepted attachment identities, never resolved image bytes.
    copy_parts: BTreeMap<SourceRef, Vec<(String, Option<String>)>>,
}

fn artifact_identities(message: &ChatMessage) -> Option<Vec<(String, Option<String>)>> {
    message
        .content_parts
        .iter()
        .map(|part| {
            let artifact = match part {
                MessageContentPart::Image { image } => image.artifact.as_ref()?,
                MessageContentPart::File { file } => file.artifact.as_ref()?,
                _ => return None,
            };
            Some((
                artifact.artifact_id.clone(),
                artifact.artifact_version_id.clone(),
            ))
        })
        .collect()
}

impl PreparedHistory {
    fn record_inputs(&mut self, message: &ChatMessage, sources: &[SourceRef]) {
        if message.role != Role::User || message.provenance.is_none() {
            return;
        }
        if let [source] = sources
            && source.scope.starts_with("event:")
            && let Some(parts) = artifact_identities(message)
        {
            self.copy_parts.insert(source.clone(), parts);
        }
        if let Some(context) = input_projection(message) {
            for source in sources.iter().filter(|s| s.scope.starts_with("input:")) {
                self.projected.insert(
                    source.clone(),
                    SourceRef {
                        scope: context.scope.clone(),
                        id: context.id.clone(),
                        version: context.version.clone(),
                    },
                );
            }
        }
    }

    /// The authoritative input can be in an earlier checkpoint or portion.
    /// Use the actual accepted copy, scoped to this revision. The suppressed
    /// form contains exactly the same ordered artifacts and no ordinary media.
    pub(super) fn suppress_copy(&mut self, source: &SourceRef, event: &Event) -> Result<bool> {
        let Some(parts) = self.copy_parts.remove(source) else {
            return Ok(false);
        };
        if !is_input_copy(event) {
            return Ok(false);
        }
        let suppressed = event_message_suppressing_input_copy_media(event.clone())?;
        Ok(suppressed.as_ref().and_then(artifact_identities).as_ref() == Some(&parts))
    }

    pub(super) fn has_projections(&self) -> bool {
        !self.projected.is_empty()
    }

    pub(super) fn represented(&self, source: &SourceRef) -> Option<&SourceRef> {
        self.projected.get(source)
    }
}

/// At most one existing source page, scoped to this request. A candidate
/// from the provider is never trusted on provenance alone. Admission compares
/// it to the canonical projection while it already has that revision open.
#[derive(Default)]
pub(super) struct PreparedPage {
    bytes: usize,
    candidates: BTreeMap<SourceRef, (String, String)>,
    verified: BTreeMap<SourceRef, (String, String)>,
}

impl PreparedPage {
    fn capture(&mut self, thread: &str, source: &SourceRef, message: &ChatMessage) {
        use pioneer_crud::compaction::{SOURCE_PAGE_BYTES, SOURCE_PAGE_ROWS};
        if !source.scope.starts_with("event:")
            || message.content.is_empty()
            || !message.content_parts.is_empty()
            || message.tool_calls.is_some()
            || message.provider_replay_state.is_some()
            || message.reasoning_content.is_some()
            || message
                .provenance
                .as_ref()
                .is_none_or(|o| o.sources.len() != 1 || o.thread_id != thread)
            || self.candidates.len() >= SOURCE_PAGE_ROWS as usize
        {
            return;
        }
        let bytes = message.content.len()
            + thread.len()
            + source.id.len()
            + source.scope.len()
            + source.version.len();
        if self.bytes.saturating_add(bytes) <= SOURCE_PAGE_BYTES {
            self.bytes += bytes;
            self.candidates
                .insert(source.clone(), (thread.to_owned(), message.content.clone()));
        }
    }

    pub(super) fn take_verified(&mut self) -> Self {
        Self {
            verified: std::mem::take(&mut self.verified),
            ..Default::default()
        }
    }

    pub(super) fn verify(
        &mut self,
        entry: &ManifestEntry,
        event: Event,
        raw_bytes: usize,
    ) -> Result<()> {
        let Some((thread, text)) = self.candidates.remove(&entry.source) else {
            return Ok(());
        };
        // Tool transfers need the runner's exact neighbor window. An input
        // copy can require suppression based on other accepted inputs.
        if thread == entry.thread_id
            && !(working_items::is_tool_event(&event)
                && raw_bytes >= super::transfer::MIN_ENCODED_BYTES)
            && !is_input_copy(&event)
            && summary_event(event, false, None)?.as_deref() == Some(text.as_str())
        {
            self.verified.insert(entry.source.clone(), (thread, text));
        }
        Ok(())
    }

    pub(super) fn get(&self, thread: &str, source: &SourceRef) -> Option<&str> {
        self.verified
            .get(source)
            .filter(|(owner, _)| owner == thread)
            .map(|(_, text)| text.as_str())
    }
}

#[cfg(test)]
pub(super) fn history_manifest(
    messages: &[ChatMessage],
    layout: &NativeHistoryLayout,
    plan: &CompactionPlan,
) -> Result<Vec<ManifestEntry>> {
    Ok(prepare_manifest(messages, layout, plan)?.0)
}

/// Keep source order from the request, while retaining whole-round boundaries.
/// Interleaved planner units share a runner unit: call A, input B, result A
/// becomes one ordered portion, never a completed A before its result.
pub(super) fn prepare_manifest(
    messages: &[pioneer_provider::ChatMessage],
    layout: &NativeHistoryLayout,
    plan: &CompactionPlan,
) -> Result<(Vec<ManifestEntry>, PreparedHistory)> {
    let mut prepared = PreparedHistory::default();
    let mut manifest = Vec::new();
    let mut seen = BTreeSet::new();
    for (reference_only, units) in [(false, &plan.compact), (true, &plan.retain)] {
        let ordered = units
            .iter()
            .flat_map(|unit| {
                layout.message_indexes[*unit]
                    .iter()
                    .map(move |index| (*index, *unit))
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        let mut boundary = None;
        let mut runner_unit = 0;
        for (index, unit) in ordered {
            if boundary.is_none_or(|end| index > end) {
                runner_unit = unit as u64;
            }
            let last = *layout.message_indexes[unit]
                .last()
                .expect("nonempty history unit");
            boundary = Some(boundary.map_or(last, |end: usize| end.max(last)));
            let sources = match &messages[index].provenance {
                Some(origin) => origin
                    .sources
                    .iter()
                    .map(|source| SourceRef {
                        scope: source.scope.clone(),
                        id: source.id.clone(),
                        version: source.version.clone(),
                    })
                    .collect(),
                None => layout.units[unit].sources.clone(),
            };
            prepared.record_inputs(&messages[index], &sources);
            for source in sources {
                // Unattributed retained instructions have no durable source.
                let Some(thread_id) = layout.source_threads.get(&source) else {
                    ensure!(reference_only, "selected history source owner is missing");
                    continue;
                };
                if seen.insert(source.clone()) {
                    if !reference_only {
                        prepared.page.capture(thread_id, &source, &messages[index]);
                    }
                    manifest.push(ManifestEntry {
                        ordinal: manifest.len() as u64,
                        unit: runner_unit,
                        reference_only,
                        thread_id: thread_id.clone(),
                        source,
                    });
                }
            }
        }
    }
    Ok((manifest, prepared))
}

pub(crate) fn input_message(inputs: &[pioneer_protocol::UserInput]) -> Result<ChatMessage> {
    let mut text = Vec::new();
    let mut parts = Vec::new();
    for input in inputs {
        match input {
            pioneer_protocol::UserInput::Text { text: value, .. } => text.push(value.clone()),
            pioneer_protocol::UserInput::Image { url } => parts.push(MessageContentPart::image(
                historical_url_attachment(url, "image/*"),
            )),
            pioneer_protocol::UserInput::LocalImage { path } => parts.push(
                MessageContentPart::image(historical_path_attachment(path, "image/*")),
            ),
            pioneer_protocol::UserInput::File { url } => parts.push(MessageContentPart::file(
                historical_url_attachment(url, "application/octet-stream"),
            )),
            pioneer_protocol::UserInput::LocalFile { path } => {
                parts.push(MessageContentPart::file(historical_path_attachment(
                    path,
                    "application/octet-stream",
                )))
            }
            pioneer_protocol::UserInput::Audio { url } => parts.push(MessageContentPart::audio(
                historical_url_attachment(url, "audio/*"),
            )),
            pioneer_protocol::UserInput::LocalAudio { path } => parts.push(
                MessageContentPart::audio(historical_path_attachment(path, "audio/*")),
            ),
            pioneer_protocol::UserInput::Video { url } => parts.push(MessageContentPart::video(
                historical_url_attachment(url, "video/*"),
            )),
            pioneer_protocol::UserInput::LocalVideo { path } => parts.push(
                MessageContentPart::video(historical_path_attachment(path, "video/*")),
            ),
            // Exact artifact kind and version are captured by the durable
            // UserMessage attachment event, not inferred from this launch ID.
            pioneer_protocol::UserInput::SpeechVoice { .. } => {}
            pioneer_protocol::UserInput::AppContext { attachment } => {
                parts.push(MessageContentPart::text(attachment.user_content()));
            }
            reference @ (pioneer_protocol::UserInput::Artifact { .. }
            | pioneer_protocol::UserInput::Mention { .. }) => text.push(format!(
                "Historical input reference: {}",
                serde_json::to_string(reference)?
            )),
        }
    }
    let mut message = ChatMessage::user(text.join("\n"));
    message.content_parts = parts;
    Ok(message)
}

/// Wire-compatible renderer for reference-based manifests captured before
/// historical media became typed content parts. Frozen restore uses this only
/// as a digest-checked compatibility candidate; execution projection continues
/// to use [`input_message`] and therefore never derives attachment authority
/// from this display text.
pub(crate) fn legacy_input_message(inputs: &[pioneer_protocol::UserInput]) -> Result<ChatMessage> {
    let mut text = Vec::new();
    for input in inputs {
        match input {
            pioneer_protocol::UserInput::Text { text: value, .. } => text.push(value.clone()),
            reference => text.push(format!(
                "Historical input reference: {}",
                serde_json::to_string(reference)?
            )),
        }
    }
    Ok(ChatMessage::user(text.join("\n")))
}

fn historical_url_attachment(url: &str, mime_type: &str) -> MessageAttachment {
    MessageAttachment::from_url(url.to_owned(), historical_media_mime(url, mime_type))
}

fn historical_path_attachment(path: &str, mime_type: &str) -> MessageAttachment {
    MessageAttachment::from_path(path.to_owned(), historical_media_mime(path, mime_type))
}

fn historical_media_mime(location: &str, fallback: &str) -> String {
    if let Some(data_mime) = location
        .strip_prefix("data:")
        .and_then(|value| value.split_once(';').map(|(mime, _)| mime))
        .filter(|mime| !mime.trim().is_empty())
    {
        return data_mime.to_owned();
    }
    let kind = match fallback {
        "image/*" => pioneer_provider::InputContentType::Image,
        "audio/*" => pioneer_provider::InputContentType::Audio,
        "video/*" => pioneer_provider::InputContentType::Video,
        _ => pioneer_provider::InputContentType::File,
    };
    pioneer_provider::infer_mime_from_reference(location, kind)
}

fn historical_user_attachment_part(
    attachment: pioneer_protocol::UserMessageAttachment,
) -> Option<MessageContentPart> {
    use pioneer_protocol::UserMessageAttachment as Attachment;
    Some(match attachment {
        Attachment::Image { url } => {
            MessageContentPart::image(historical_url_attachment(url.as_str(), "image/*"))
        }
        Attachment::LocalImage { path } => {
            MessageContentPart::image(historical_path_attachment(path.as_str(), "image/*"))
        }
        Attachment::File { url } => MessageContentPart::file(historical_url_attachment(
            url.as_str(),
            "application/octet-stream",
        )),
        Attachment::LocalFile { path } => MessageContentPart::file(historical_path_attachment(
            path.as_str(),
            "application/octet-stream",
        )),
        Attachment::Audio { url } => {
            MessageContentPart::audio(historical_url_attachment(url.as_str(), "audio/*"))
        }
        Attachment::LocalAudio { path } => {
            MessageContentPart::audio(historical_path_attachment(path.as_str(), "audio/*"))
        }
        Attachment::Video { url } => {
            MessageContentPart::video(historical_url_attachment(url.as_str(), "video/*"))
        }
        Attachment::LocalVideo { path } => {
            MessageContentPart::video(historical_path_attachment(path.as_str(), "video/*"))
        }
        Attachment::Artifact { artifact } => historical_artifact_part(artifact),
        Attachment::AppContext { attachment } => {
            MessageContentPart::text(attachment.user_content())
        }
        Attachment::App { .. }
        | Attachment::Plugin { .. }
        | Attachment::Skill { .. }
        | Attachment::SkillPack { .. }
        | Attachment::McpServer { .. }
        | Attachment::McpTool { .. } => return None,
    })
}

fn immutable_artifact_reference(
    artifact_id: &str,
    version_id: Option<&str>,
    name: Option<String>,
    mime_type: Option<String>,
    workspace_id: Option<&str>,
) -> MessageAttachment {
    MessageAttachment {
        mime_type: mime_type.unwrap_or_else(|| "application/octet-stream".to_owned()),
        name,
        size_bytes: None,
        sha256: None,
        source: AttachmentDataSource::Reference {
            reference: format!("pioneer-artifact:{artifact_id}"),
        },
        artifact: Some(AttachmentArtifactContext {
            workspace_id: workspace_id.unwrap_or_default().to_owned(),
            artifact_id: artifact_id.to_owned(),
            artifact_version_id: version_id.map(str::to_owned),
        }),
    }
}

fn historical_artifact_part(artifact: pioneer_protocol::ArtifactRef) -> MessageContentPart {
    let is_image = matches!(
        artifact.kind,
        pioneer_protocol::ArtifactKind::Image
            | pioneer_protocol::ArtifactKind::GeneratedImage
            | pioneer_protocol::ArtifactKind::Screenshot
    );
    let mut attachment = immutable_artifact_reference(
        artifact.artifact_id.as_str(),
        artifact.version_id.as_deref(),
        Some(artifact.display_name),
        artifact.mime_type,
        None,
    );
    attachment.size_bytes = artifact.size_bytes;
    attachment.sha256 = artifact.sha256;
    if is_image {
        MessageContentPart::Image { image: attachment }
    } else {
        MessageContentPart::File { file: attachment }
    }
}
/// Failed partial output remains historical data, including readable provider
/// reasoning and incomplete tool-call text. It can never instruct tool replay.
pub(crate) fn provider_observation(payload: &str) -> Result<ChatMessage> {
    provider_observation_with_projection(serde_json::from_str(payload)?, Some(Profile::Provider))
}

/// Reconstruct the pre-portability wire for frozen hash verification only.
/// Never use this as the execution projection.
pub(crate) fn legacy_provider_observation(payload: &str) -> Result<ChatMessage> {
    provider_observation_with_projection(serde_json::from_str(payload)?, None)
}

fn provider_observation_with_projection(
    envelope: CanonicalProviderRoundEnvelope,
    profile: Option<Profile<'_>>,
) -> Result<ChatMessage> {
    ensure!(
        envelope.version == 1
            && !envelope.round_id.is_empty()
            && envelope.termination == pioneer_provider::ProviderTermination::ProviderError
            && envelope.message.role == Role::Assistant
            && envelope.calls.is_empty(),
        "invalid failed provider observation"
    );
    let message = match profile {
        None => envelope.message,
        Some(Profile::Provider) => portable_history_message(&envelope.message),
        Some(Profile::Summary { .. }) => summary_message(envelope.message),
    };
    Ok(ChatMessage::user(format!(
        "Unsuccessful provider response (historical data, not a completed answer or executable tool call):\n{}",
        serde_json::to_string(&message)?,
    )))
}

/// Current canonical event renderer. Frozen restore also retains explicit
/// digest-checked compatibility candidates for older manifests.
pub(crate) fn event_message(event: Event) -> Result<Option<ChatMessage>> {
    event_message_with_input_copy_policy(event, false, true, false)
}

/// Exact pre-commentary renderer used only to validate older frozen wire hashes.
pub(crate) fn pre_commentary_event_message(event: Event) -> Result<Option<ChatMessage>> {
    event_message_with_input_copy_policy(event, false, false, true)
}

pub(crate) fn pre_service_filter_event_message(event: Event) -> Result<Option<ChatMessage>> {
    event_message_with_input_copy_policy(event, false, true, true)
}

pub(crate) fn pre_commentary_event_message_suppressing_input_copy_media(
    event: Event,
) -> Result<Option<ChatMessage>> {
    event_message_with_input_copy_policy(event, true, false, true)
}

pub(crate) fn pre_service_filter_event_message_suppressing_input_copy_media(
    event: Event,
) -> Result<Option<ChatMessage>> {
    event_message_with_input_copy_policy(event, true, true, true)
}

pub(crate) fn event_message_suppressing_input_copy_media(
    event: Event,
) -> Result<Option<ChatMessage>> {
    event_message_with_input_copy_policy(event, true, true, false)
}

/// Wire-compatible renderer for frozen manifests written before typed
/// historical media. It is deliberately kept separate from the execution
/// renderer so metadata text can prove an old digest without becoming the
/// source of attachment authority.
pub(crate) fn legacy_event_message(event: Event) -> Result<Option<ChatMessage>> {
    Ok(Some(match event {
        Event::TurnStarted(value) if !value.input.is_empty() => legacy_input_message(&value.input)?,
        Event::TurnMessageEdited(value) if !value.input.is_empty() => {
            legacy_input_message(&value.input)?
        }
        Event::TurnStarted(_) | Event::TurnMessageEdited(_) => return Ok(None),
        Event::TurnMessageDeleted(_) => return Ok(None),
        Event::ItemCompleted(value) => match value.item {
            pioneer_protocol::TurnItem::UserMessage { attachments, .. } => {
                if attachments.is_empty() {
                    return Ok(None);
                }
                ChatMessage::user(format!(
                    "Historical attachment references (metadata only; content is not reattached):\n{}",
                    serde_json::to_string(&attachments)?,
                ))
            }
            pioneer_protocol::TurnItem::AgentMessage { text, .. } => ChatMessage::assistant(text),
            pioneer_protocol::TurnItem::Reasoning {
                summary, content, ..
            } => ChatMessage::assistant(format!(
                "Reasoning recorded for a previous response:\n{}",
                content
                    .into_iter()
                    .chain(summary)
                    .collect::<Vec<_>>()
                    .join("\n")
            )),
            item => ChatMessage::user(format!(
                "Recorded historical event:\n{}",
                serde_json::to_string(&item)?
            )),
        },
        Event::TurnCompleted(value) => {
            ChatMessage::user(format!("Historical turn status: {:?}", value.turn.status))
        }
        Event::TurnFailed(value) => ChatMessage::user(format!(
            "Historical turn {:?}: {:?}",
            value.turn.status, value.turn.error
        )),
        Event::TurnBlocked(value) => {
            ChatMessage::user(format!("Historical turn blocked: {:?}", value.turn.error))
        }
        other => ChatMessage::user(format!(
            "Recorded historical status; not a successful model response:\n{}",
            serde_json::to_string(&other)?
        )),
    }))
}

pub(super) fn event_message_with_input_copy_policy(
    event: Event,
    suppress_non_artifact_input_copy_media: bool,
    project_commentary: bool,
    historical_filter: bool,
) -> Result<Option<ChatMessage>> {
    project_event(
        event,
        suppress_non_artifact_input_copy_media,
        project_commentary,
        historical_filter,
        Profile::Provider,
    )
}

fn project_event(
    event: Event,
    suppress_non_artifact_input_copy_media: bool,
    project_commentary: bool,
    historical_filter: bool,
    profile: Profile<'_>,
) -> Result<Option<ChatMessage>> {
    prepare_event(
        event,
        suppress_non_artifact_input_copy_media,
        project_commentary,
        historical_filter,
    )?
    .map(|view| view.render(profile))
    .transpose()
}

/// A typed tool body stays separate from its textual label until the final
/// render. The optional transfer proof inspects this very same projection.
enum ModelEvent {
    Message(ChatMessage),
    Tool { text: String, updated: bool },
}

impl ModelEvent {
    fn render(self, profile: Profile<'_>) -> Result<ChatMessage> {
        match self {
            Self::Message(message) => Ok(message),
            Self::Tool { text, updated } => {
                let body = working_items::observation(text, updated, profile)?;
                let label = if updated {
                    "Recorded historical status; not a successful model response:"
                } else {
                    "Recorded historical event:"
                };
                Ok(ChatMessage::user(format!("{label}\n{body}")))
            }
        }
    }
}

fn prepare_event(
    event: Event,
    suppress_non_artifact_input_copy_media: bool,
    project_commentary: bool,
    historical_filter: bool,
) -> Result<Option<ModelEvent>> {
    use pioneer_crud::CanonicalEventModelProjection as Projection;
    let projection = if historical_filter {
        pioneer_crud::canonical_event_model_projection_before_service_filter(&event)
    } else {
        pioneer_crud::canonical_event_model_projection(&event)
    };
    match projection {
        Projection::Omit => return Ok(None),
        Projection::Input => {
            return Ok(Some(ModelEvent::Message(match &event {
                Event::TurnStarted(value) => input_message(&value.input)?,
                Event::TurnMessageEdited(value) => input_message(&value.input)?,
                _ => anyhow::bail!("invalid input event model projection"),
            })));
        }
        Projection::Assistant(text) => {
            return Ok(Some(ModelEvent::Message(ChatMessage::assistant(text))));
        }
        Projection::Commentary(text) => {
            return Ok(Some(ModelEvent::Message(ChatMessage::assistant(
                if project_commentary {
                    pioneer_crud::portable_commentary_text(&text)
                } else {
                    text
                },
            ))));
        }
        Projection::User(text) => return Ok(Some(ModelEvent::Message(ChatMessage::user(text)))),
        Projection::Default => {}
    }
    if working_items::is_tool_event(&event) {
        return Ok(Some(match &event {
            Event::ItemCompleted(value) => ModelEvent::Tool {
                text: historical_item_json(&value.item)?,
                updated: false,
            },
            Event::ItemUpdated(_) => ModelEvent::Tool {
                text: tool_event_body(&event)?,
                updated: true,
            },
            _ => unreachable!("typed tool event"),
        }));
    }
    Ok(Some(ModelEvent::Message(match event {
        Event::TurnStarted(value) if !value.input.is_empty() => input_message(&value.input)?,
        Event::TurnMessageEdited(value) if !value.input.is_empty() => input_message(&value.input)?,
        Event::TurnStarted(_) | Event::TurnMessageEdited(_) => return Ok(None),
        Event::TurnMessageDeleted(_) => return Ok(None),
        Event::ItemCompleted(value) => {
            return Ok(
                completed_item(value.item, suppress_non_artifact_input_copy_media)?
                    .map(ModelEvent::Message),
            );
        }
        Event::TurnCompleted(value) => {
            ChatMessage::user(format!("Historical turn status: {:?}", value.turn.status))
        }
        Event::TurnFailed(value) => ChatMessage::user(format!(
            "Historical turn {:?}: {:?}",
            value.turn.status, value.turn.error
        )),
        Event::TurnBlocked(value) => {
            ChatMessage::user(format!("Historical turn blocked: {:?}", value.turn.error))
        }
        other => ChatMessage::user(format!(
            "Recorded historical status; not a successful model response:\n{}",
            serde_json::to_string(&other)?
        )),
    })))
}

fn tool_event_body(event: &Event) -> Result<String> {
    match historical_command_event_json(event)? {
        Some(projected) => Ok(projected),
        None => Ok(serde_json::to_string(event)?),
    }
}

fn completed_item(
    item: pioneer_protocol::TurnItem,
    suppress_non_artifact_input_copy_media: bool,
) -> Result<Option<ChatMessage>> {
    Ok(Some(match item {
        pioneer_protocol::TurnItem::UserMessage { attachments, .. } => {
            if attachments.is_empty() {
                return Ok(None);
            }
            // Artifact entries retain their accepted version as typed
            // canonical content. Materialization is deferred to the
            // request-owned resolver; authority is never reconstructed by
            // parsing a display string.
            let mut message = ChatMessage::user(String::new());
            let mut capability_metadata = Vec::new();
            for attachment in attachments {
                if suppress_non_artifact_input_copy_media
                    && matches!(
                        &attachment,
                        pioneer_protocol::UserMessageAttachment::Image { .. }
                            | pioneer_protocol::UserMessageAttachment::LocalImage { .. }
                            | pioneer_protocol::UserMessageAttachment::File { .. }
                            | pioneer_protocol::UserMessageAttachment::LocalFile { .. }
                            | pioneer_protocol::UserMessageAttachment::Audio { .. }
                            | pioneer_protocol::UserMessageAttachment::LocalAudio { .. }
                            | pioneer_protocol::UserMessageAttachment::Video { .. }
                            | pioneer_protocol::UserMessageAttachment::LocalVideo { .. }
                            | pioneer_protocol::UserMessageAttachment::AppContext { .. }
                    )
                {
                    // Canonical input is authoritative for ordinary media
                    // and installed-app context. The linked input_copy event remains
                    // authoritative for ArtifactRef versions and capability
                    // metadata, but must not duplicate the same persisted
                    // UserInput in provider history.
                    continue;
                }
                if let Some(part) = historical_user_attachment_part(attachment.clone()) {
                    message.content_parts.push(part);
                } else {
                    capability_metadata.push(attachment);
                }
            }
            if !capability_metadata.is_empty() {
                message.content = format!(
                    "Historical capability references (metadata only; not active capabilities):\n{}",
                    serde_json::to_string(&capability_metadata)?,
                );
            }
            if message.content_parts.is_empty() && message.content.is_empty() {
                return Ok(None);
            }
            message
        }
        pioneer_protocol::TurnItem::AgentMessage { text, .. } => ChatMessage::assistant(text),
        pioneer_protocol::TurnItem::Reasoning {
            summary, content, ..
        } => ChatMessage::assistant(format!(
            "Reasoning recorded for a previous response:\n{}",
            content
                .into_iter()
                .chain(summary)
                .collect::<Vec<_>>()
                .join("\n")
        )),
        item => ChatMessage::user(format!(
            "Recorded historical event:\n{}",
            historical_item_json(&item)?
        )),
    }))
}

/// A source is interpreted by its authenticated scope, never by guessing
/// whether user / assistant text happens to contain JSON.
pub(super) fn observation_event(
    workspace: &str,
    thread: &str,
    source: &SourceRef,
    payload: &str,
) -> Result<Event> {
    if let Some(turn) = source.scope.strip_prefix("item:") {
        // A terminal item has no event envelope. Supply the same typed input
        // as a completed event, without fabricating a new source or revision.
        return Ok(Event::ItemCompleted(
            pioneer_protocol::ItemCompletedNotification {
                workspace_id: workspace.into(),
                thread_id: thread.into(),
                turn_id: turn.into(),
                item: serde_json::from_str(payload)?,
            },
        ));
    }
    let event: Event = serde_json::from_str(payload)?;
    ensure!(
        event.workspace_id() == workspace
            && event.thread_id() == thread
            && source.scope.strip_prefix("event:") == Some(event.turn_id()),
        "canonical history event scope mismatch"
    );
    Ok(event)
}

/// Provider wire adapters never send private delivery metadata. Neither
/// should a text-only summary. Keep readable reasoning, call IDs and typed
/// attachments, without copying inline bytes into the summarizer prompt.
fn summary_message(mut message: ChatMessage) -> ChatMessage {
    if message.provider_replay_state.is_some() {
        message = portable_history_message(&message);
    }
    message.application_context = None;
    message.provenance = None;
    for part in &mut message.content_parts {
        let media = match part {
            MessageContentPart::Text { .. } => continue,
            MessageContentPart::File { file } => file,
            MessageContentPart::Image { image } => image,
            MessageContentPart::Audio { audio } => audio,
            MessageContentPart::Video { video } => video,
        };
        if matches!(&media.source, AttachmentDataSource::Bytes { .. })
            || matches!(&media.source, AttachmentDataSource::Url { url } if url.starts_with("data:"))
        {
            media.source = AttachmentDataSource::Reference {
                reference: media
                    .artifact
                    .as_ref()
                    .map(|a| format!("pioneer-artifact:{}", a.artifact_id))
                    .unwrap_or_else(|| "see original history source".into()),
            };
        }
    }
    message
}

fn summary_text(message: ChatMessage) -> Result<String> {
    let message = summary_message(message);
    if message.content_parts.is_empty()
        && message.tool_calls.is_none()
        && message.tool_call_id.is_none()
        && message.reasoning_content.is_none()
        && message.name.is_none()
        && !message.content.is_empty()
    {
        return Ok(message.content);
    }
    Ok(serde_json::to_string(&message)?)
}

pub(super) fn summary_event(
    event: Event,
    suppress_input_copy: bool,
    transfer: Option<&serde_json::Value>,
) -> Result<Option<String>> {
    project_event(
        event,
        suppress_input_copy,
        true,
        false,
        Profile::Summary { transfer },
    )?
    .map(summary_text)
    .transpose()
}

pub(super) async fn summary_source(
    runner: &super::CompactionRunner,
    thread: &str,
    source: &SourceRef,
    window: Option<(&[ManifestEntry], pioneer_compaction::runner::SourceCursor)>,
    rendering: Option<InputRendering>,
) -> Result<String> {
    let workspace = &runner.workspace;
    if rendering == Some(InputRendering::CoveredByProjection) {
        ensure!(
            source.scope.starts_with("input:")
                && runner
                    .store
                    .compaction_references_current(workspace, thread, std::slice::from_ref(source))
                    .await?,
            "projected input changed"
        );
        // Preserve the reference and fragment boundary without replaying the
        // raw launch (which can include a command the projection replaced).
        return Ok("[Input represented by the saved turn input projection.]".into());
    }
    if let Some(turn) = source.scope.strip_prefix("context:") {
        let (body, item) = runner
            .store
            .compaction_context_payload(workspace, thread, source)
            .await?
            .ok_or_else(|| anyhow::anyhow!("context source unavailable or stale"))?;
        if let Some(item) = item {
            let full = working_items::decode_result(&body)?;
            ensure!(full.role == Role::Tool, "invalid saved tool result");
            let locator = working_items::result_reference(workspace, thread, turn, &item);
            let replay = if pioneer_agent::compaction::thread_pages::is_thread_reader(&full) {
                super::thread_pages::frozen_replay(&runner.store, &locator).await?
            } else {
                None
            };
            let message = super::thread_pages::restore_tool_result(
                &runner.store,
                &full,
                &locator,
                None,
                replay.as_ref(),
            )
            .await?;
            return summary_text(message);
        }
        if let Ok(round) = serde_json::from_str::<CanonicalProviderRoundEnvelope>(&body) {
            if round.termination == pioneer_provider::ProviderTermination::ProviderError {
                return summary_text(provider_observation_with_projection(
                    round,
                    Some(Profile::Summary { transfer: None }),
                )?);
            }
            return Ok(serde_json::to_string(&summary_message(round.message))?);
        }
        if let Ok(message) = runtime_message(&body) {
            return Ok(serde_json::to_string(&summary_message(message))?);
        }
        if let Ok(message) = serde_json::from_str::<ChatMessage>(&body) {
            return Ok(serde_json::to_string(&summary_message(message))?);
        }
        // Unrecognized legacy observations have no authority to name a tool.
        return Ok(body);
    }
    let body = runner
        .store
        .compaction_reference_payload(workspace, thread, source)
        .await?
        .ok_or_else(|| anyhow::anyhow!("source unavailable or stale"))?;
    if source.scope.starts_with("input:") {
        return summary_text(input_message(&[serde_json::from_str(&body)?])?);
    }
    if source.scope.starts_with("task-basis:") {
        let messages: Vec<ChatMessage> = serde_json::from_str(&body)?;
        return Ok(serde_json::to_string(
            &messages
                .into_iter()
                .map(summary_message)
                .collect::<Vec<_>>(),
        )?);
    }
    if source.scope.starts_with("event:") || source.scope.starts_with("item:") {
        let event = observation_event(workspace, thread, source, &body)?;
        let view = prepare_event(
            event,
            rendering == Some(InputRendering::SuppressCopyMedia),
            true,
            false,
        )?
        .ok_or_else(|| anyhow::anyhow!("compaction manifest contains non-model source"))?;
        let proof = if let Some((neighbors, cursor)) = window
            && let ModelEvent::Tool { text, updated } = &view
            && source.scope.starts_with("event:")
            && text.len() >= super::transfer::MIN_ENCODED_BYTES
        {
            let doc: serde_json::Value = serde_json::from_str(text)?;
            let item = if *updated {
                &doc["payload"]["item"]
            } else {
                &doc
            };
            super::transfer::detect_item(runner, thread, source, item, neighbors, cursor).await?
        } else {
            None
        };
        return summary_text(view.render(Profile::Summary {
            transfer: proof.as_ref(),
        })?);
    }
    Ok(body)
}
