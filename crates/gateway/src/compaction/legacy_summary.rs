//! Only for immutable, previously admitted v0–v6 character offsets.
//! New operations always use model_history, including after a restart.
use super::*;

impl CompactionRunner {
    pub(super) async fn legacy_summary_source(
        &self,
        thread: &str,
        source: &SourceRef,
        version: u32,
        window: Option<(&[pioneer_crud::compaction::ManifestEntry], SourceCursor)>,
    ) -> Result<String> {
        ensure!(
            version <= WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION,
            "unsupported source projection"
        );
        let current = version == WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION;
        let payload = if current && let Some(turn) = source.scope.strip_prefix("context:") {
            let (body, item) = self
                .store
                .compaction_context_payload(&self.workspace, thread, source)
                .await?
                .ok_or_else(|| anyhow::anyhow!("context source unavailable or stale"))?;
            if let Some(item) = item {
                let locator = working_items::result_reference(&self.workspace, thread, turn, &item);
                return working_items::summary_result(body, &locator);
            }
            body
        } else {
            self.store
                .compaction_reference_payload(&self.workspace, thread, source)
                .await?
                .ok_or_else(|| anyhow::anyhow!("source unavailable or stale"))?
        };
        // All decoding and rendering happens after the scoped read completes.
        let missing = || anyhow::anyhow!("compaction manifest contains non-model source");
        let (text, typed_event) = if current && source.scope.starts_with("event:") {
            // Inspect the envelope once. The projected text of a user or assistant
            // message may itself be valid event JSON, but it is never a tool call.
            let event = serde_json::from_str(&payload)?;
            let projection =
                pioneer_crud::canonical_event_model_projection_before_service_filter(&event);
            if !matches!(
                &projection,
                pioneer_crud::CanonicalEventModelProjection::Default
            ) || !working_items::is_tool_event(&event)
            {
                return event_model_payload(&event, projection, payload, version)?
                    .ok_or_else(missing);
            }
            (
                working_items::historical_command_event_json(&event)?.unwrap_or(payload),
                true,
            )
        } else {
            let typed = version == TRANSFER_SOURCE_TEXT_PROJECTION_VERSION
                && transfer::typed(source, &payload);
            let text =
                accepted_manifest_source_payload(source, payload, version)?.ok_or_else(missing)?;
            if current && source.scope.starts_with("item:") {
                return Ok(text);
            }
            (
                historical_source_model_payload(source, text, version)?,
                typed,
            )
        };
        if typed_event {
            let text = if let Some((neighbors, cur)) = window {
                transfer::render(self, thread, source, text, neighbors, cur).await?
            } else {
                text
            };
            return if current {
                working_items::summary_observation(text, true)
            } else {
                transfer::fold(text)
            };
        }
        Ok(text)
    }
}
pub(super) fn historical_source_model_payload(
    source: &SourceRef,
    payload: String,
    projection_version: u32,
) -> Result<String> {
    if projection_version == 0 {
        return Ok(payload);
    }
    if projection_version >= PORTABLE_CONTEXT_SOURCE_TEXT_PROJECTION_VERSION
        && source.scope.starts_with("context:")
    {
        return Ok(pioneer_provider::history::portable_history_payload(
            &payload,
        ));
    }
    if projection_version >= PORTABLE_TASK_BASIS_SOURCE_TEXT_PROJECTION_VERSION
        && source.scope.starts_with("task-basis:")
    {
        return pioneer_provider::history::portable_task_basis_payload(&payload);
    }
    ensure!(
        projection_version == pioneer_protocol::HISTORICAL_COMMAND_LLM_PROJECTION_VERSION
            || projection_version == PORTABLE_CONTEXT_SOURCE_TEXT_PROJECTION_VERSION
            || projection_version == PORTABLE_TASK_BASIS_SOURCE_TEXT_PROJECTION_VERSION
            || projection_version == COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION
            || projection_version == TRANSFER_SOURCE_TEXT_PROJECTION_VERSION
            || projection_version == WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION,
        "unsupported historical source text projection"
    );
    if source.scope.starts_with("item:") {
        let Ok(item) = serde_json::from_str::<pioneer_protocol::TurnItem>(&payload) else {
            return Ok(payload);
        };
        return Ok(working_items::command_json(&item)?.unwrap_or(payload));
    }
    if source.scope.starts_with("event:") {
        let Ok(event) = serde_json::from_str::<pioneer_crud::CanonicalTurnEventPayload>(&payload)
        else {
            return Ok(payload);
        };
        return Ok(working_items::historical_command_event_json(&event)?.unwrap_or(payload));
    }
    Ok(payload)
}

#[cfg(test)]
pub(super) fn model_source_payload(source: &SourceRef, payload: String) -> Result<Option<String>> {
    model_source_payload_for_version(source, payload, COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION)
}

#[cfg(test)]
pub(super) fn model_source_payload_for_version(
    source: &SourceRef,
    payload: String,
    projection_version: u32,
) -> Result<Option<String>> {
    source_model_payload(source, payload, projection_version, false)
}

// Membership was admitted before this runner started. Preserve the historical
// service-event representation (including character offsets) for that accepted
// work only. Payload/version authentication still precedes this transformation.
// New manifests and execution history continue to use the current filter.
pub(super) fn accepted_manifest_source_payload(
    source: &SourceRef,
    payload: String,
    projection_version: u32,
) -> Result<Option<String>> {
    source_model_payload(source, payload, projection_version, true)
}

fn source_model_payload(
    source: &SourceRef,
    payload: String,
    projection_version: u32,
    accepted_manifest: bool,
) -> Result<Option<String>> {
    use pioneer_crud::CanonicalEventModelProjection as Projection;
    if source.scope.starts_with("event:") {
        let event: pioneer_crud::CanonicalTurnEventPayload = serde_json::from_str(&payload)?;
        let projection = if accepted_manifest {
            pioneer_crud::canonical_event_model_projection_before_service_filter(&event)
        } else {
            pioneer_crud::canonical_event_model_projection(&event)
        };
        return event_model_payload(&event, projection, payload, projection_version);
    }
    if source.scope.starts_with("item:") {
        let item: pioneer_protocol::TurnItem = serde_json::from_str(&payload)?;
        let projection = if accepted_manifest {
            pioneer_crud::canonical_item_model_projection_before_service_filter(&item)
        } else {
            pioneer_crud::canonical_item_model_projection(&item)
        };
        return Ok(match projection {
            Projection::Omit => None,
            Projection::Assistant(text) | Projection::User(text) => Some(text),
            Projection::Commentary(text) => Some(
                if projection_version >= COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION {
                    pioneer_crud::portable_commentary_text(&text)
                } else {
                    text
                },
            ),
            Projection::Input => anyhow::bail!("invalid item input model projection"),
            Projection::Default
                if accepted_manifest
                    && projection_version == WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION
                    && matches!(
                        &item,
                        pioneer_protocol::TurnItem::CommandExecution { .. }
                            | pioneer_protocol::TurnItem::DynamicToolCall { .. }
                    ) =>
            {
                let text = working_items::command_json(&item)?.unwrap_or(payload);
                Some(working_items::summary_observation(text, false)?)
            }
            Projection::Default => Some(payload),
        });
    }
    Ok(Some(payload))
}

fn event_model_payload(
    event: &pioneer_crud::CanonicalTurnEventPayload,
    projection: pioneer_crud::CanonicalEventModelProjection,
    payload: String,
    projection_version: u32,
) -> Result<Option<String>> {
    use pioneer_crud::CanonicalEventModelProjection as Projection;
    Ok(match projection {
        Projection::Omit => None,
        Projection::Assistant(text) | Projection::User(text) => Some(text),
        Projection::Commentary(text) => Some(
            if projection_version >= COMMENTARY_SOURCE_TEXT_PROJECTION_VERSION {
                pioneer_crud::portable_commentary_text(&text)
            } else {
                text
            },
        ),
        Projection::Input => Some(match event {
            pioneer_crud::CanonicalTurnEventPayload::TurnStarted(value) => {
                model_input_payload(&value.input)?
            }
            pioneer_crud::CanonicalTurnEventPayload::TurnMessageEdited(value) => {
                model_input_payload(&value.input)?
            }
            _ => anyhow::bail!("invalid input event model projection"),
        }),
        Projection::Default => Some(payload),
    })
}

fn model_input_payload(inputs: &[pioneer_protocol::UserInput]) -> Result<String> {
    let message = history::input_message(inputs)?;
    if message.content_parts.is_empty() {
        return Ok(message.content);
    }
    // SummaryInput is text-only, so serialize only the model-visible input
    // body. Its typed attachment references and text share one representation
    // for compact, reference_only, fragmentation and their token estimates.
    Ok(serde_json::to_string(&serde_json::json!({
        "content": message.content,
        "content_parts": message.content_parts,
    }))?)
}
