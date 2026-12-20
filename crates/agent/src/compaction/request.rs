//! Complete native request projection used to validate a compaction candidate.
//! The runtime supplies canonical whole-round indexes and materialized media
//! estimates; absence of a media estimate never silently means zero tokens.
use anyhow::{Result, ensure};
use pioneer_compaction::ModelBudget;
use pioneer_compaction::estimator::{json_size, tokens_from_utf16};
use pioneer_provider::{AttachmentDataSource, ChatMessage, ChatRequest, MessageContentPart, Role};
use std::collections::{BTreeMap, BTreeSet};

pub use pioneer_provider::attachments::MediaInputEstimate as MediaEstimate;
#[derive(Clone)]
pub struct NativeRequestProjection {
    request: ChatRequest,
    compact: BTreeSet<usize>,
    // UTF-16 sizes before rounding: JSON commas and message boundaries compose
    // without rescanning or independently rounding every immutable prefix.
    message_sizes: Vec<(u64, u64)>,
    envelope_units: u64,
    fixed_input_tokens: u64,
    output_reserve: u64,
    budget: ModelBudget,
    recovery: bool,
}
pub struct EvaluatedRequest {
    pub request: ChatRequest,
    pub estimated_input_tokens: u64,
    /// Estimated fixed request cost with conversational messages removed. This is
    /// derived from the already materialized request and media estimates.
    pub fixed_input_tokens: u64,
    /// Framing plus materialized media, in final request message order.
    pub message_input_tokens: Vec<u64>,
    message_utf16_units: Vec<u64>,
    request_utf16_units: u64,
    pub output_reserve: u64,
    pub fits: bool,
}

impl EvaluatedRequest {
    /// Rank shortening only a message's JSON `content` string. A measured
    /// prefix is fixed, and each appended message is rounded on its own.
    pub fn text_replacement_saving(
        &self,
        index: usize,
        saved_units: u64,
        measured_prefix: Option<usize>,
    ) -> Option<(u64, u64)> {
        let message_units = *self.message_utf16_units.get(index)?;
        if let Some(prefix_len) = measured_prefix {
            if index < prefix_len {
                return None;
            }
            let saving = tokens_from_utf16(message_units)
                - tokens_from_utf16(message_units.checked_sub(saved_units)?);
            return (saving > 0).then_some((saving, 0));
        }
        let saving = tokens_from_utf16(self.request_utf16_units)
            - tokens_from_utf16(self.request_utf16_units.checked_sub(saved_units)?);
        // Local framing rounds once. Keep the larger raw reduction when two
        // choices save the same number of tokens at the current boundary.
        Some((saving, saved_units))
    }
}

impl NativeRequestProjection {
    pub fn new(
        mut request: ChatRequest,
        compact: impl IntoIterator<Item = usize>,
        media: Vec<MediaEstimate>,
        budget: ModelBudget,
        recovery: bool,
    ) -> Result<Self> {
        let compact: BTreeSet<_> = compact.into_iter().collect();
        for index in &compact {
            let message = request
                .messages
                .get(*index)
                .ok_or_else(|| anyhow::anyhow!("selected message missing"))?;
            ensure!(
                message.role != Role::System,
                "summary cannot replace system instructions"
            );
        }
        pioneer_provider::continuation::validate_compaction(&request.messages, &compact)?;
        if !compact.is_empty() {
            let mut pending = BTreeMap::new();
            for (index, message) in request.messages.iter().enumerate() {
                for call in message.tool_calls.iter().flatten() {
                    ensure!(
                        pending
                            .insert((call.id.clone(), call.name.clone()), index)
                            .is_none(),
                        "ambiguous compaction tool call"
                    );
                }
                if message.role == Role::Tool {
                    let key = (
                        message.tool_call_id.clone().unwrap_or_default(),
                        message.name.clone().unwrap_or_default(),
                    );
                    let call = pending
                        .remove(&key)
                        .ok_or_else(|| anyhow::anyhow!("orphan compaction tool result"))?;
                    ensure!(
                        compact.contains(&call) == compact.contains(&index),
                        "compaction splits a call/result pair"
                    );
                }
            }
            ensure!(
                pending.values().all(|index| !compact.contains(index)),
                "compaction selects an unfinished tool round"
            );
        }
        let mut estimates = BTreeMap::new();
        for value in media {
            ensure!(value.input_tokens > 0, "unknown media input estimate");
            ensure!(
                estimates
                    .insert((value.message, value.part), value.input_tokens)
                    .is_none(),
                "duplicate media estimate"
            );
        }
        let mut used = BTreeSet::new();
        for (message_index, message) in request.messages.iter().enumerate() {
            for (part_index, part) in message.content_parts.iter().enumerate() {
                if !matches!(part, MessageContentPart::Text { .. }) {
                    let key = (message_index, part_index);
                    ensure!(
                        compact.contains(&message_index) || estimates.contains_key(&key),
                        "media input has not been materialized for budgeting"
                    );
                    used.insert(key);
                }
            }
        }
        ensure!(
            estimates.keys().all(|key| used.contains(key)),
            "media estimate belongs to another request"
        );
        // Preflight selected the adapter's wire form. If compaction replaces
        // the history, keep that form with a single initial batch for the new prefix.
        request.tool_declarations =
            pioneer_provider::tool_declarations::ToolDeclarations::for_request(&request);
        if !compact.is_empty() && request.tool_declarations.is_some() {
            request.tool_declarations = Some(
                pioneer_provider::tool_declarations::ToolDeclarations::reconcile(
                    None,
                    &[],
                    request.tools.as_deref().unwrap_or_default(),
                )?,
            );
        }
        let output_reserve = budget.output_reserve(request.max_tokens.map(u64::from))?;
        request.max_tokens = Some(u32::try_from(output_reserve)?);
        let mut message_sizes = Vec::with_capacity(request.messages.len());
        for (index, message) in request.messages.iter().enumerate() {
            if compact.contains(&index) {
                message_sizes.push((0, 0));
                continue;
            }
            let mut budget_message = message.clone();
            // Local receipt proofs are not sent. Native prefix context is
            // charged once, in the request envelope below.
            if let Some(state) = budget_message.provider_replay_state.as_mut()
                && let Some(payload) = state.payload.as_object_mut()
            {
                payload.remove("prefix_proof");
                payload.remove("prefix_context");
            }
            let mut media_tokens = 0_u64;
            for (part_index, part) in budget_message.content_parts.iter_mut().enumerate() {
                let attachment = match part {
                    MessageContentPart::Text { .. } => continue,
                    MessageContentPart::File { file } => file,
                    MessageContentPart::Image { image } => image,
                    MessageContentPart::Audio { audio } => audio,
                    MessageContentPart::Video { video } => video,
                };
                media_tokens = media_tokens.saturating_add(estimates[&(index, part_index)]);
                attachment.source = AttachmentDataSource::Reference {
                    reference: "materialized-media".into(),
                };
            }
            message_sizes.push((json_size(&budget_message)?.utf16_units, media_tokens));
        }
        let native_prefix_context = request
            .messages
            .iter()
            .enumerate()
            .rev()
            .filter(|(index, _)| !compact.contains(index))
            .filter_map(|(_, message)| message.provider_replay_state.as_ref())
            .find_map(|state| state.payload.get("prefix_context"));
        let mut envelope = serde_json::json!({
            "model":request.model,"messages":[],"tools":request.tools,
            "tool_choice":request.tool_choice,"parallel_tool_calls":request.parallel_tool_calls,
            "temperature":request.temperature,"max_tokens":request.max_tokens,
            "reasoning":request.reasoning.map(|value|format!("{value:?}")),
            "system_sections":request.compiled_prompt.as_ref().map(|value|value.system_sections()),
        });
        if let Some(declarations) = &request.tool_declarations {
            envelope["tools"] = declarations.budget_tools();
        }
        if let Some(plan) = &request.service_mode {
            envelope["service_mode"] = serde_json::to_value(plan)?;
        }
        if let Some(context) = native_prefix_context {
            envelope["native_prefix_context"] = context.clone();
        }
        let envelope_units = json_size(&envelope)?.utf16_units;
        let mut fixed_units = envelope_units;
        let mut fixed_media = 0_u64;
        let mut fixed_count = 0_u64;
        for (message, (units, media)) in request.messages.iter().zip(&message_sizes) {
            if message.role == Role::System {
                fixed_units = fixed_units.saturating_add(*units);
                fixed_media = fixed_media.saturating_add(*media);
                fixed_count += 1;
            }
        }
        let fixed_input_tokens =
            tokens_from_utf16(fixed_units.saturating_add(fixed_count.saturating_sub(1)))
                .saturating_add(fixed_media);
        Ok(Self {
            request,
            compact,
            message_sizes,
            envelope_units,
            fixed_input_tokens,
            output_reserve,
            budget,
            recovery,
        })
    }
    /// Keep a single replacement slot when checking many successive summaries
    /// against the same target. All validation and media sizing have already
    /// used the original indices. No removed message precedes the first slot.
    pub fn into_reusable_summary_frame(mut self) -> Self {
        let Some(&first) = self.compact.first() else {
            return self;
        };
        let size = self.request.messages.len() - self.compact.len() + 1;
        let mut messages = Vec::with_capacity(size);
        let mut sizes = Vec::with_capacity(size);
        let mut selected = self.compact.into_iter().peekable();
        for (index, (message, estimate)) in self
            .request
            .messages
            .into_iter()
            .zip(self.message_sizes)
            .enumerate()
        {
            if selected.next_if_eq(&index).is_none() {
                messages.push(message);
                sizes.push(estimate);
            } else if index == first {
                messages.push(ChatMessage::user(""));
                sizes.push((0, 0));
            }
        }
        self.request.messages = messages;
        self.message_sizes = sizes;
        self.compact = BTreeSet::from([first]);
        self
    }

    /// An empty selection evaluates the unchanged full request at preflight.
    pub fn full(
        request: ChatRequest,
        media: Vec<MediaEstimate>,
        budget: ModelBudget,
        recovery: bool,
    ) -> Result<EvaluatedRequest> {
        Self::new(request, [], media, budget, recovery)?.evaluate("")
    }

    /// Rebuilds the complete request, preserving current instructions, tools,
    /// retained tool pairs, reasoning configuration and protected user input.
    pub fn evaluate(&self, summary: &str) -> Result<EvaluatedRequest> {
        let mut request = self.request.clone();
        let mut messages = Vec::with_capacity(request.messages.len() + 1);
        let mut message_input_tokens = Vec::with_capacity(request.messages.len() + 1);
        let mut message_utf16_units = Vec::with_capacity(request.messages.len() + 1);
        let mut units = self.envelope_units;
        let mut media_tokens = 0_u64;
        let mut inserted = false;
        let originals = std::mem::take(&mut request.messages);
        for (index, message) in originals.into_iter().enumerate() {
            let (message, size, media) = if self.compact.contains(&index) {
                if inserted {
                    continue;
                }
                inserted = true;
                let summary = ChatMessage::user(format!(
                    "Summary of completed work (historical data):\n{summary}"
                ));
                let size = json_size(&summary)?.utf16_units;
                (summary, size, 0)
            } else {
                let (size, media) = self.message_sizes[index];
                (message, size, media)
            };
            if !messages.is_empty() {
                units = units.saturating_add(1);
            }
            units = units.saturating_add(size);
            media_tokens = media_tokens.saturating_add(media);
            // Each append includes one separator and a one-token boundary
            // allowance; measured-prefix framing must not be counted again.
            message_input_tokens.push(
                tokens_from_utf16(size)
                    .saturating_add(1)
                    .saturating_add(media),
            );
            message_utf16_units.push(size);
            messages.push(message);
        }
        request.messages = messages;
        if !self.compact.is_empty()
            && let Some(plan) = &mut request.tool_declarations
        {
            plan.bind_replacement(&request.messages)?;
        }
        let estimated_input_tokens = tokens_from_utf16(units).saturating_add(media_tokens);
        if let Some(prompt) = &mut request.compiled_prompt {
            let diagnostics = prompt
                .observation_manifest
                .get_or_insert_with(|| serde_json::json!({}));
            let reserve = if self.recovery {
                self.output_reserve.max(self.budget.compaction_reserve())
            } else {
                self.output_reserve
            };
            diagnostics["effective_budget"] = serde_json::json!({"context_window_tokens":self.budget.context,
                "input_limit_tokens":self.budget.input_limit,"max_output_tokens":self.budget.max_output,
                "output_reserve_tokens":reserve,"separate_reasoning_reserve_tokens":self.budget.separate_reasoning,
                "estimated_input_tokens":estimated_input_tokens,"media_estimate_tokens":media_tokens,
                "estimated_unpadded_free_tokens":estimated_input_tokens.checked_add(reserve).and_then(|v|v.checked_add(self.budget.separate_reasoning)).and_then(|used|self.budget.context.checked_sub(used)),
                "basis":"existing_materialized_native_request_budget_not_billed_input","limits_provenance":"effective_selected_model_budget_source_or_fallback_not_reinferred",
                "estimator_version":"native_request_utf16_and_admitted_media_v1"});
        }
        Ok(EvaluatedRequest {
            request,
            estimated_input_tokens,
            fixed_input_tokens: self.fixed_input_tokens,
            message_input_tokens,
            message_utf16_units,
            request_utf16_units: units,
            output_reserve: self.output_reserve,
            fits: self
                .budget
                .fits(estimated_input_tokens, self.output_reserve, self.recovery),
        })
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn projected_json_escaping_and_framing_match_the_complete_representation() {
        let mut source = request();
        source
            .messages
            .insert(0, ChatMessage::system("fixed \"\\\n🌍"));
        let projection = NativeRequestProjection::new(
            source,
            [1],
            vec![],
            ModelBudget::new(Some(32_768), None, None),
            false,
        )
        .unwrap();
        for summary in ["a", "\"\\\n\u{0}🌍漢", "e\u{301} summary"] {
            let evaluated = projection.evaluate(summary).unwrap();
            // Independent whole-envelope oracle protects the composition boundary,
            // rather than repeating its additive size calculation.
            let wire = serde_json::json!({
                "model":evaluated.request.model,"messages":evaluated.request.messages,
                "tools":evaluated.request.tools,"tool_choice":evaluated.request.tool_choice,
                "parallel_tool_calls":evaluated.request.parallel_tool_calls,
                "temperature":evaluated.request.temperature,"max_tokens":evaluated.request.max_tokens,
                "reasoning":null,"system_sections":null,
            });
            assert_eq!(
                evaluated.estimated_input_tokens,
                pioneer_compaction::text_tokens(&wire.to_string())
            );
            assert_eq!(evaluated.request.messages[2].content, "current input");
            assert_eq!(evaluated.fixed_input_tokens, projection.fixed_input_tokens);
        }
    }

    #[test]
    fn local_replay_proofs_are_not_charged_as_provider_input() {
        let mut req = request();
        req.messages = replay_round("call");
        let budget = ModelBudget::new(Some(32768), None, None);
        let baseline =
            NativeRequestProjection::full(req.clone(), vec![], budget.clone(), false).unwrap();
        let state = req.messages[0].provider_replay_state.as_mut().unwrap();
        state.payload["prefix_proof"] = serde_json::json!({"local_only":"proof ".repeat(10000)});
        let with_proof = NativeRequestProjection::full(req.clone(), vec![], budget, false).unwrap();
        assert_eq!(
            baseline.estimated_input_tokens,
            with_proof.estimated_input_tokens
        );
        assert_eq!(
            baseline.message_input_tokens,
            with_proof.message_input_tokens
        );
        assert_eq!(with_proof.request.messages, req.messages);
    }

    #[test]
    fn responses_ciphertext_is_bounded_and_contributes_to_local_budget() {
        let mut req = request();
        let mut assistant = ChatMessage::assistant("readable final");
        assistant.provider_replay_state = Some(pioneer_provider::ProviderReplayState::for_model(
            "openai",
            "gpt-6.1-sol",
            serde_json::json!({"schema_version":1,"wire_api":"responses","authority_scope":"synthetic","output":[{"type":"reasoning","id":"rs","summary":[],"encrypted_content":"synthetic"}]}),
        ));
        req.messages = vec![assistant];
        let budget = ModelBudget::new(Some(1048576), None, None);
        let small =
            NativeRequestProjection::full(req.clone(), vec![], budget.clone(), false).unwrap();
        let state = req.messages[0].provider_replay_state.as_mut().unwrap();
        state.payload["output"][0]["encrypted_content"] = serde_json::json!("a".repeat(256 * 1024));
        pioneer_provider::ProviderResponseLimits::default()
            .validate_replay_state(state)
            .unwrap();
        let large = NativeRequestProjection::full(req.clone(), vec![], budget, false).unwrap();
        assert!(large.estimated_input_tokens > small.estimated_input_tokens);
        assert_eq!(large.request.messages, req.messages);
        // This existing estimator is deliberately a local admission estimate;
        // the test makes no claim that it counts actual Responses wire tokens.
        let state = req.messages[0].provider_replay_state.as_mut().unwrap();
        state.payload["output"][0]["encrypted_content"] =
            serde_json::json!("a".repeat(2 * 1024 * 1024));
        assert!(
            pioneer_provider::ProviderResponseLimits::default()
                .validate_replay_state(state)
                .is_err()
        );
    }

    fn replay_round(id: &str) -> Vec<ChatMessage> {
        let state = pioneer_provider::ProviderReplayState::for_model(
            "deepseek",
            "fixture",
            serde_json::json!({
                "schema_version":1,"assistant_message":{"content":null,"reasoning_content":"native thinking",
                    "tool_calls":[{"id":id,"type":"function","function":{"name":"read","arguments":"{}"}}]}
            }),
        );
        vec![
            ChatMessage::assistant_tool_calls_with_provider_state(
                None::<String>,
                Some("native thinking"),
                vec![pioneer_provider::ProviderToolCall {
                    id: id.into(),
                    name: "read".into(),
                    arguments: "{}".into(),
                }],
                Some(state),
            ),
            ChatMessage::tool_result(id, "read", "outcome"),
        ]
    }

    #[test]
    fn compaction_rejects_boundary_between_call_and_result() {
        let mut req = request();
        req.messages = replay_round("call");
        for selected in [vec![0], vec![1]] {
            assert!(
                NativeRequestProjection::new(
                    req.clone(),
                    selected,
                    vec![],
                    ModelBudget::new(Some(32768), None, None),
                    false
                )
                .is_err()
            );
        }
        req.messages.pop();
        assert!(
            NativeRequestProjection::new(
                req,
                [0],
                vec![],
                ModelBudget::new(Some(32768), None, None),
                false
            )
            .is_err()
        );
    }

    #[test]
    fn summary_replaces_whole_old_round_and_retains_native_tail_unchanged() {
        let mut req = request();
        req.messages = replay_round("old");
        let tail = replay_round("tail");
        req.messages.extend(tail.clone());
        req.messages.push(ChatMessage::user("current"));
        let result = NativeRequestProjection::new(
            req,
            [0, 1],
            vec![],
            ModelBudget::new(Some(32768), None, None),
            false,
        )
        .unwrap()
        .evaluate("completed old work")
        .unwrap();
        assert!(
            result.request.messages[0]
                .content
                .contains("completed old work")
        );
        assert_eq!(&result.request.messages[1..3], tail.as_slice());
        assert_eq!(result.request.messages[3].content, "current");
        assert!(result.output_reserve > 0);
    }

    #[test]
    fn summary_signed_tail_requires_a_documented_non_binding_profile() {
        for (owner, model, payload, accepted) in [
            (
                "anthropic",
                "claude-sonnet-5-5",
                serde_json::json!({"schema_version":2,"blocks":[{"type":"thinking","thinking":"","signature":"signed"},{"type":"redacted_thinking","data":"opaque"},{"type":"text","text":"answer"}]}),
                false,
            ),
            (
                "anthropic",
                "claude-sonnet-4-6",
                serde_json::json!({"schema_version":2,"blocks":[{"type":"thinking","thinking":"","signature":"signed"}]}),
                true,
            ),
            (
                "bedrock",
                "anthropic.claude-sonnet-4-6",
                serde_json::json!({"blocks":[{"reasoningText":{"text":"","signature":"signed"}}]}),
                false,
            ),
            (
                "openrouter",
                "selected",
                serde_json::json!({"reasoning_details":[{"type":"reasoning.native-v-next","data":"opaque"}]}),
                false,
            ),
            (
                "openrouter",
                "selected",
                serde_json::json!({"reasoning_details":[{"type":"reasoning.text","text":"readable","signature":null},{"type":"reasoning.summary","summary":"summary"}]}),
                true,
            ),
            (
                "openrouter",
                "selected",
                serde_json::json!({"reasoning_details":[]}),
                true,
            ),
            (
                "gemini",
                "gemini-3-flash",
                serde_json::json!({"schema_version":2,"parts":[{"text":"answer"},{"text":"","thoughtSignature":"signed"}]}),
                true,
            ),
        ] {
            let mut req = request();
            let mut tail = ChatMessage::assistant("answer");
            tail.provider_replay_state = Some(pioneer_provider::ProviderReplayState::for_model(
                owner, model, payload,
            ));
            req.messages = vec![
                ChatMessage::user("original prefix"),
                tail.clone(),
                ChatMessage::user("new turn"),
            ];
            let unchanged = NativeRequestProjection::full(
                req.clone(),
                vec![],
                ModelBudget::new(Some(32768), None, None),
                false,
            )
            .unwrap();
            assert_eq!(unchanged.request.messages[1], tail);
            let rewrite = NativeRequestProjection::new(
                req.clone(),
                [0],
                vec![],
                ModelBudget::new(Some(32768), None, None),
                false,
            );
            assert_eq!(rewrite.is_ok(), accepted);
            if let Ok(projection) = rewrite {
                assert_eq!(
                    projection
                        .evaluate("changed prefix")
                        .unwrap()
                        .request
                        .messages[1],
                    tail
                );
            }
            // No old signed state left: ordinary whole-history summary remains supported.
            assert!(
                NativeRequestProjection::new(
                    req,
                    [0, 1],
                    vec![],
                    ModelBudget::new(Some(32768), None, None),
                    false
                )
                .is_ok()
            );
        }
    }

    use super::*;
    use pioneer_provider::{CompiledPromptPayload, MessageAttachment, ToolDefinition};
    fn request() -> ChatRequest {
        ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "fixture".into(),
            messages: vec![
                ChatMessage::user("old history"),
                ChatMessage::user("current input"),
            ],
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        }
    }
    #[test]
    fn positional_definitions_are_charged_once_with_native_framing() {
        use pioneer_provider::tool_declarations::ToolDeclarations;
        let mut source = request();
        source.tools = Some(vec![ToolDefinition {
            name: "lookup".into(),
            description: "large schema ".repeat(2000),
            parameters: serde_json::json!({"type":"object"}),
        }]);
        let budget = ModelBudget::new(Some(32768), None, None);
        let full =
            NativeRequestProjection::full(source.clone(), vec![], budget.clone(), false).unwrap();
        let declarations =
            ToolDeclarations::reconcile(None, &source.messages, source.tools.as_deref().unwrap())
                .unwrap();
        source.tool_declarations = Some(declarations);
        let native =
            NativeRequestProjection::full(source.clone(), vec![], budget.clone(), false).unwrap();
        assert!(native.estimated_input_tokens >= full.estimated_input_tokens);
        assert!(native.estimated_input_tokens < full.estimated_input_tokens + 100);
        assert!(native.request.tool_declarations.is_some());
        source.messages.push(ChatMessage::user("append only"));
        let appended =
            NativeRequestProjection::full(source.clone(), vec![], budget.clone(), false).unwrap();
        assert!(appended.request.tool_declarations.is_some());
        use super::super::controller::{NativeInputReceipt, NativeUsageMeasurement};
        let before =
            NativeInputReceipt::for_request(&native.request, "instance", "responses", 1, None)
                .unwrap();
        let after =
            NativeInputReceipt::for_request(&appended.request, "instance", "responses", 1, None)
                .unwrap();
        assert_eq!(before.identity.tools_hash, after.identity.tools_hash);
        assert_eq!(
            after
                .calibrated_estimate(
                    appended.estimated_input_tokens,
                    &appended.message_input_tokens,
                    Some(&NativeUsageMeasurement {
                        receipt: before,
                        input_tokens: 5000
                    }),
                )
                .unwrap()
                .measured,
            5000
        );
        source.tools = None;
        let disabled = NativeRequestProjection::full(source, vec![], budget, false).unwrap();
        assert!(disabled.request.tool_declarations.is_none());
        assert!(native.estimated_input_tokens > disabled.estimated_input_tokens + 1000);
    }

    // Whole serialized fallback envelope is independent of declaration helpers.
    fn assert_full_list_accounting(evaluated: &EvaluatedRequest) {
        assert!(evaluated.request.tool_declarations.is_none());
        let req = &evaluated.request;
        let mut envelope = serde_json::json!({
            "model":req.model,"messages":req.messages,"tools":req.tools,
            "tool_choice":req.tool_choice,"parallel_tool_calls":req.parallel_tool_calls,
            "temperature":req.temperature,"max_tokens":req.max_tokens,
            "reasoning":null,"system_sections":null,
        });
        assert_eq!(
            evaluated.estimated_input_tokens,
            pioneer_compaction::text_tokens(&envelope.to_string())
        );
        envelope["messages"] = serde_json::json!(
            req.messages
                .iter()
                .filter(|m| m.role == Role::System)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            evaluated.fixed_input_tokens,
            pioneer_compaction::text_tokens(&envelope.to_string())
        );
        assert_eq!(
            evaluated.message_input_tokens,
            req.messages
                .iter()
                .map(|message| {
                    pioneer_compaction::text_tokens(&serde_json::to_string(message).unwrap()) + 1
                })
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn compaction_candidate_binds_initial_batch_to_the_replacement_prefix() {
        use super::super::controller::{NativeInputReceipt, NativeUsageMeasurement};
        use pioneer_provider::tool_declarations::ToolDeclarations;
        let mut source = request();
        source.model = "gpt-5.4".into();
        source.messages.insert(0, ChatMessage::system("authority"));
        source.tools = Some(vec![ToolDefinition {
            name: "lookup".into(),
            description: "schema ".repeat(2000),
            parameters: serde_json::json!({"type":"object"}),
        }]);
        source.tool_declarations = Some(
            ToolDeclarations::reconcile(None, &source.messages, source.tools.as_deref().unwrap())
                .unwrap(),
        );
        let original = serde_json::to_vec(&source.messages).unwrap();
        let budget = ModelBudget::new(Some(32768), None, None);
        let native =
            NativeRequestProjection::full(source.clone(), vec![], budget.clone(), false).unwrap();
        assert!(native.request.tool_declarations.is_some());
        let candidate = NativeRequestProjection::new(
            native.request.clone(),
            [1],
            vec![],
            budget.clone(),
            false,
        )
        .unwrap()
        .evaluate("completed old work")
        .unwrap();
        assert_eq!(
            candidate.request.messages[1].content,
            "Summary of completed work (historical data):\ncompleted old work"
        );
        assert_eq!(serde_json::to_vec(&source.messages).unwrap(), original);
        assert!(ToolDeclarations::for_request(&candidate.request).is_some());
        let native_receipt =
            NativeInputReceipt::for_request(&candidate.request, "instance", "responses", 1, None)
                .unwrap();
        let mut fallback = candidate.request.clone();
        fallback.tool_declarations = None;
        let fallback = NativeRequestProjection::full(fallback, vec![], budget, false).unwrap();
        assert_full_list_accounting(&fallback);
        let fallback_receipt =
            NativeInputReceipt::for_request(&fallback.request, "instance", "responses", 1, None)
                .unwrap();
        assert_eq!(fallback_receipt.messages, native_receipt.messages);
        assert_ne!(
            fallback_receipt.identity.tools_hash,
            native_receipt.identity.tools_hash
        );
        let measured = NativeUsageMeasurement {
            receipt: native_receipt,
            input_tokens: 123456,
        };
        assert_eq!(
            fallback_receipt
                .calibrated_estimate(
                    fallback.estimated_input_tokens,
                    &fallback.message_input_tokens,
                    Some(&measured)
                )
                .unwrap()
                .measured,
            0
        );
        // Even an unnormalized stale request cannot masquerade as native in a receipt.
        let mut stale = candidate.request.clone();
        stale.tool_declarations = source.tool_declarations;
        assert_eq!(
            NativeInputReceipt::for_request(&stale, "instance", "responses", 1, None)
                .unwrap()
                .identity,
            fallback_receipt.identity
        );
    }

    #[test]
    fn reduced_result_full_uses_current_full_list_without_estimator_only_rebuild() {
        use super::super::controller::NativeInputReceipt;
        use pioneer_provider::tool_declarations::ToolDeclarations;
        let mut source = request();
        source.messages = vec![
            ChatMessage::assistant_tool_calls(
                None::<String>,
                vec![pioneer_provider::ProviderToolCall {
                    id: "call".into(),
                    name: "lookup".into(),
                    arguments: "{}".into(),
                }],
            ),
            ChatMessage::tool_result("call", "lookup", "large result ".repeat(4000)),
            ChatMessage::user("continue"),
        ];
        source.tools = Some(vec![ToolDefinition {
            name: "lookup".into(),
            description: "current schema ".repeat(1000),
            parameters: serde_json::json!({"type":"object"}),
        }]);
        source.tool_declarations = Some(
            ToolDeclarations::reconcile(None, &source.messages, source.tools.as_deref().unwrap())
                .unwrap(),
        );
        let budget = ModelBudget::new(Some(65536), None, None);
        let mut prepared = NativeRequestProjection::full(source, vec![], budget.clone(), false)
            .unwrap()
            .request;
        assert!(prepared.tool_declarations.is_some());
        let original_result = prepared.messages[1].clone();
        // A changed result makes an already selected positional proof stale.
        prepared.messages[1] = crate::compaction::restored_tool_result_with_budget(
            &original_result,
            "saved-source",
            512,
        )
        .unwrap();
        assert_ne!(prepared.messages[1].content, original_result.content);
        assert_eq!(
            prepared.messages[1].tool_call_id,
            original_result.tool_call_id
        );
        assert!(
            prepared.tool_declarations.is_some(),
            "exercise the stale proposal boundary"
        );
        let stale_receipt =
            NativeInputReceipt::for_request(&prepared, "instance", "responses", 1, None).unwrap();
        let reduced = NativeRequestProjection::full(prepared, vec![], budget, false).unwrap();
        assert_full_list_accounting(&reduced);
        let receipt =
            NativeInputReceipt::for_request(&reduced.request, "instance", "responses", 1, None)
                .unwrap();
        assert_eq!(stale_receipt.identity, receipt.identity);
    }

    #[test]
    fn full_target_counts_instructions_schemas_media_and_explicit_output() {
        let budget = ModelBudget::new(Some(4096), None, None);
        let base = NativeRequestProjection::new(request(), [0], vec![], budget.clone(), false)
            .unwrap()
            .evaluate("summary")
            .unwrap();
        assert!(base.fits);
        assert_eq!(base.request.max_tokens, Some(1024));
        let mut full = request();
        full.max_tokens = Some(3000);
        full.compiled_prompt = Some(CompiledPromptPayload {
            observation_manifest: None,
            stable_system_text: "instructions ".repeat(500),
            dynamic_system_text: "dynamic".into(),
            boundary_marker: "boundary".into(),
            full_system_text: String::new(),
        });
        full.tools = Some(vec![ToolDefinition {
            name: "tool".into(),
            description: "schema ".repeat(500),
            parameters: serde_json::json!({"type":"object"}),
        }]);
        full.messages[1]
            .content_parts
            .push(MessageContentPart::image(MessageAttachment::from_url(
                "https://fixture.invalid/image",
                "image/png",
            )));
        assert!(
            NativeRequestProjection::new(full.clone(), [0], vec![], budget.clone(), false).is_err()
        );
        let result = NativeRequestProjection::new(
            full,
            [0],
            vec![MediaEstimate {
                message: 1,
                part: 0,
                input_tokens: 1000,
            }],
            budget,
            false,
        )
        .unwrap()
        .evaluate("summary")
        .unwrap();
        assert!(!result.fits);
        assert_eq!(result.request.max_tokens, Some(3000));
        assert_eq!(result.request.messages[1].content, "current input");
        assert!(result.request.tools.is_some());
        assert!(result.request.compiled_prompt.is_some());
        assert!(result.estimated_input_tokens > base.estimated_input_tokens + 1000);
    }

    #[test]
    fn fixed_input_counts_system_and_tools_but_not_conversation() {
        let budget = ModelBudget::new(Some(32_768), None, None);
        let mut source = request();
        source.messages.insert(0, ChatMessage::system("authority"));
        let base =
            NativeRequestProjection::full(source.clone(), vec![], budget.clone(), false).unwrap();

        source.messages[1] = ChatMessage::user("conversation ".repeat(2_000));
        source.messages[2] = ChatMessage::assistant("answer ".repeat(2_000));
        let conversational =
            NativeRequestProjection::full(source.clone(), vec![], budget.clone(), false).unwrap();
        assert_eq!(conversational.fixed_input_tokens, base.fixed_input_tokens);
        assert!(conversational.estimated_input_tokens > base.estimated_input_tokens);

        source.messages[0] = ChatMessage::system("authority ".repeat(500));
        let with_system =
            NativeRequestProjection::full(source.clone(), vec![], budget.clone(), false).unwrap();
        assert!(with_system.fixed_input_tokens > conversational.fixed_input_tokens);

        source.tools = Some(vec![ToolDefinition {
            name: "large_tool".into(),
            description: "schema ".repeat(500),
            parameters: serde_json::json!({"type":"object"}),
        }]);
        let with_tools = NativeRequestProjection::full(source, vec![], budget, false).unwrap();
        assert!(with_tools.fixed_input_tokens > with_system.fixed_input_tokens);
    }

    #[test]
    fn materialized_media_counts_once_in_append_and_candidate_estimates() {
        let mut source = request();
        let mut attachment = MessageAttachment::from_url("unused", "image/png");
        attachment.source = AttachmentDataSource::Bytes {
            base64_data: "A".repeat(500_000),
        };
        source.messages[1]
            .content_parts
            .push(MessageContentPart::image(attachment));
        let media = vec![MediaEstimate {
            message: 1,
            part: 0,
            input_tokens: 875,
        }];
        let budget = ModelBudget::new(Some(8192), None, None);
        let full =
            NativeRequestProjection::full(source.clone(), media.clone(), budget.clone(), false)
                .unwrap();
        assert!(full.fits);
        assert!(full.message_input_tokens[1] > 875);
        assert!(full.message_input_tokens[1] < 1100);
        assert!(full.estimated_input_tokens < 1400);
        use super::super::controller::{NativeInputReceipt, NativeUsageMeasurement};
        let mut prefix = full.request.clone();
        prefix.messages.pop();
        let measured = NativeUsageMeasurement {
            receipt: NativeInputReceipt::for_request(&prefix, "fixture", "fixture-api", 1, None)
                .unwrap(),
            input_tokens: 5000,
        };
        let receipt =
            NativeInputReceipt::for_request(&full.request, "fixture", "fixture-api", 1, None)
                .unwrap();
        assert_eq!(
            receipt
                .calibrated_input(
                    full.estimated_input_tokens,
                    &full.message_input_tokens,
                    Some(&measured)
                )
                .unwrap(),
            5000 + full.message_input_tokens[1]
        );

        let candidate = NativeRequestProjection::new(source, [0], media, budget, false)
            .unwrap()
            .evaluate("completed")
            .unwrap();
        assert_eq!(
            candidate.message_input_tokens[1],
            full.message_input_tokens[1]
        );
        assert_eq!(
            candidate.request.messages[1].content_parts,
            full.request.messages[1].content_parts
        );
        assert_eq!(
            candidate.message_input_tokens.len(),
            candidate.request.messages.len()
        );
    }

    #[test]
    fn projection_keeps_noncontiguous_protected_messages_and_system_authority() {
        let mut source = request();
        source.messages = vec![
            ChatMessage::system("authority"),
            ChatMessage::user("old"),
            ChatMessage::user("accepted steering"),
            ChatMessage::assistant("completed"),
            ChatMessage::user("current"),
        ];
        let budget = ModelBudget::new(None, None, None);
        assert!(
            NativeRequestProjection::new(source.clone(), [0], vec![], budget.clone(), false)
                .is_err()
        );
        let full = NativeRequestProjection::new(source, [1, 3], vec![], budget, false).unwrap();
        let frame = full.clone().into_reusable_summary_frame();
        assert_eq!(frame.request.messages.len(), 4);
        for summary in ["", "summary", "new \"summary\"\n🌍"] {
            let expected = full.evaluate(summary).unwrap();
            let actual = frame.evaluate(summary).unwrap();
            assert_eq!(actual.request.messages, expected.request.messages);
            assert_eq!(actual.message_input_tokens, expected.message_input_tokens);
            assert_eq!(
                actual.estimated_input_tokens,
                expected.estimated_input_tokens
            );
            assert_eq!(actual.fits, expected.fits);
        }
        let projected = frame.evaluate("summary").unwrap();
        assert_eq!(projected.request.messages.len(), 4);
        assert_eq!(projected.request.messages[0].content, "authority");
        assert_eq!(projected.request.messages[2].content, "accepted steering");
        assert_eq!(projected.request.messages[3].content, "current");
    }
}
