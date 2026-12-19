//! One canonical tool decoder and historical command renderer. The provider
//! keeps its existing request framing and replay rules. Only the versioned
//! summary view may remove redundant fields or shorten historical output.
use anyhow::Result;
use pioneer_crud::CanonicalTurnEventPayload as Event;
use pioneer_provider::{ChatMessage, Role};
use pioneer_tools::ToolResultView;
use serde_json::{Value, json};

pub(super) fn decode_result(payload: &str) -> Result<ChatMessage> {
    let ToolResultView::Json {
        value,
        truncated: false,
    } = serde_json::from_str(payload)?
    else {
        anyhow::bail!("canonical result is incomplete")
    };
    Ok(serde_json::from_value(value)?)
}

pub(super) fn result_reference(workspace: &str, thread: &str, turn: &str, item: &str) -> String {
    json!({"workspace_id":workspace,"thread_id":thread,"turn_id":turn,"item_id":item}).to_string()
}

#[derive(Clone, Copy)]
pub(super) enum Profile<'a> {
    Provider,
    Summary { transfer: Option<&'a Value> },
}

pub(super) fn restore_result(
    message: &ChatMessage,
    reference: &str,
    profile: Profile<'_>,
) -> Result<ChatMessage> {
    let mut model = pioneer_agent::compaction::restored_tool_result_message(message, reference)?;
    if matches!(profile, Profile::Summary { .. }) {
        model.provider_replay_state = None;
    }
    Ok(model)
}

/// Only called for a revision-checked tool_result_v2 row. Never accept a
/// locator from the payload. A saved page has its own presentation contract.
pub(super) fn summary_result(payload: String, reference: &str) -> Result<String> {
    let Ok(full) = decode_result(&payload) else {
        return Ok(payload);
    };
    if full.role != Role::Tool {
        return Ok(payload);
    }
    // Preserve v6 page bytes even for rows larger than the current replay limit.
    let mut model = if full
        .name
        .as_deref()
        .is_some_and(pioneer_tools::is_thread_paged_tool)
    {
        full.clone()
    } else {
        restore_result(&full, reference, Profile::Summary { transfer: None })?
    };
    model.provider_replay_state = None;
    if model == full {
        return Ok(payload);
    }
    Ok(serde_json::to_string(&ToolResultView::Json {
        value: serde_json::to_value(model)?,
        truncated: false,
    })?)
}

pub(super) fn is_tool_event(event: &Event) -> bool {
    use pioneer_protocol::TurnItem;
    let item = match event {
        Event::ItemCompleted(value) => &value.item,
        Event::ItemUpdated(value) => &value.item,
        _ => return false,
    };
    matches!(
        item,
        TurnItem::CommandExecution { .. } | TurnItem::DynamicToolCall { .. }
    )
}

pub(super) fn command_json(item: &pioneer_protocol::TurnItem) -> Result<Option<String>> {
    Ok(item
        .historical_command_llm_projection()
        .map(|projection| serde_json::to_string(&projection))
        .transpose()?)
}

pub(super) fn historical_item_json(item: &pioneer_protocol::TurnItem) -> Result<String> {
    match command_json(item)? {
        Some(text) => Ok(text),
        None => Ok(serde_json::to_string(item)?),
    }
}

/// Preserve the canonical event envelope while replacing only a command item
/// in the model-facing copy. Both cold history and compaction use this renderer.
pub(super) fn historical_command_event_json(event: &Event) -> Result<Option<String>> {
    let item = match event {
        Event::ItemCompleted(value) => &value.item,
        Event::ItemUpdated(value) => &value.item,
        _ => return Ok(None),
    };
    let Some(projection) = item.historical_command_llm_projection() else {
        return Ok(None);
    };
    let mut value = serde_json::to_value(event)?;
    let item = value
        .get_mut("payload")
        .and_then(serde_json::Value::as_object_mut)
        .and_then(|payload| payload.get_mut("item"))
        .ok_or_else(|| anyhow::anyhow!("historical command event lost its item payload"))?;
    *item = serde_json::to_value(projection)?;
    Ok(Some(serde_json::to_string(&value)?))
}

/// Called only on canonical tool items, after the transfer proof has consumed
/// the original command output. Never interpret text supplied by a user as an item.
pub(super) fn summary_observation(text: String, event: bool) -> Result<String> {
    project_observation(text, event, false, None)
}

/// The provider wire already has a stable JSON representation. Keep it byte
/// exact, including field order. The text-only profile additionally eliminates
/// redundant CLI storage fields before charging the summary budget.
pub(super) fn observation(text: String, event: bool, profile: Profile<'_>) -> Result<String> {
    match profile {
        Profile::Provider => Ok(text),
        Profile::Summary { transfer } => project_observation(text, event, true, transfer),
    }
}

// v6 requires a matching display. New operations prove each
// equivalence independently, even when the display is hidden or redacted.
fn project_observation(
    text: String,
    event: bool,
    independent_metadata: bool,
    transfer: Option<&Value>,
) -> Result<String> {
    let mut doc: Value = serde_json::from_str(&text)?;
    let item = if event {
        doc.pointer_mut("/payload/item")
            .ok_or_else(|| anyhow::anyhow!("missing historical item"))?
    } else {
        &mut doc
    };
    let display = super::transfer::fold_display(item);
    if display
        || (independent_metadata
            && item["type"] == "dynamicToolCall"
            && matches!(
                item["storage"]["kind"].as_str(),
                Some("metadata" | "summary")
            ))
    {
        fold_arguments(item)?;
        fold_task_result(item);
    } else if transfer.is_none() && !bound_command(item)? {
        return Ok(text);
    }
    if let Some(proof) = transfer {
        super::transfer::apply_proof(item, proof)?;
    }
    let projected = serde_json::to_string(&doc)?;
    Ok(if projected.len() < text.len() {
        projected
    } else {
        text
    })
}

fn fold_arguments(item: &mut Value) -> Result<()> {
    use pioneer_protocol::ToolMetadataValue;
    let Some(args) = item["arguments"].as_object() else {
        return Ok(());
    };
    let Some(native) = args.get("nativeItemId").and_then(Value::as_str) else {
        return Ok(());
    };
    let storage = &item["storage"];
    let recorded = &storage["metadata"]["arguments"];
    if item["id"] != native
        || recorded["kind"] != "object"
        || storage.get("argumentsFrom").is_some()
    {
        return Ok(());
    }
    // The CLI projector adds nativeItemId. Compare both the original JSON
    // and its typed round trip so redaction, numeric conversion, or a
    // pre-existing nativeItemId can never turn a mismatch into a match.
    let mut original = args.clone();
    original.remove("nativeItemId");
    let typed = ToolMetadataValue::from_json(Value::Object(original));
    if serde_json::to_value(&typed)? != *recorded {
        return Ok(());
    }
    let Value::Object(mut restored) = typed.to_json() else {
        return Ok(());
    };
    restored.insert("nativeItemId".into(), Value::String(native.into()));
    if &restored != args {
        return Ok(());
    }
    let storage = &mut item["storage"];
    if let Some(fields) = storage["metadata"].as_object_mut() {
        fields.remove("arguments");
        storage["argumentsFrom"] = json!("item.arguments except nativeItemId");
    }
    Ok(())
}

fn fold_task_result(item: &mut Value) {
    let storage = &mut item["storage"];
    let metadata = &storage["metadata"];
    let task = &metadata["taskResult"];
    if storage.get("structuredContentFrom").is_some()
        || task["kind"] != "object"
        || metadata["result"]["kind"] != "object"
        || &metadata["result"]["fields"]["structuredContent"] != task
    {
        return;
    }
    if let Some(fields) = storage["metadata"]["result"]["fields"].as_object_mut() {
        fields.remove("structuredContent");
        storage["structuredContentFrom"] = json!("storage.metadata.taskResult");
    }
}

// Use the agent's two-ended limiter with the historical field names. Keep
// structured results, multiple representations and byte-indexed ranges intact.
fn bound_command(item: &mut Value) -> Result<bool> {
    if item["projectionVersion"] != pioneer_protocol::HISTORICAL_COMMAND_LLM_PROJECTION_VERSION
        || item["status"] != "completed"
        || item["success"] != true
    {
        return Ok(false);
    }
    let result = &mut item["result"];
    let Some(reps) = result["representations"].as_array() else {
        return Ok(false);
    };
    if reps.is_empty()
        || reps
            .iter()
            .any(|r| r["exitCode"] != 0 || r["timedOut"] == true || r["truncated"] != false)
        || result["llmTruncated"] == true
        || result["outputOmittedByPolicy"] == true
        || result["outputs"].as_array().map(Vec::len) != Some(1)
    {
        return Ok(false);
    }
    let output = &result["outputs"][0];
    if [
        "structured",
        "stdoutInAggregated",
        "stderrInAggregated",
        "stdoutInStdout",
        "stderrInStderr",
    ]
    .iter()
    .any(|key| output.get(*key).is_some())
    {
        return Ok(false);
    }
    const FIELDS: [(&str, &str); 3] = [
        ("aggregatedOutput", "aggregated_output"),
        ("stdout", "stdout"),
        ("stderr", "stderr"),
    ];
    let fits = |r: &Value| -> Result<bool> {
        let wire = serde_json::to_string(r)?;
        let size = pioneer_compaction::estimator::json_size(&wire)?;
        Ok(size.bytes <= pioneer_compaction::RESULT_BYTES
            && size.tokens() <= pioneer_compaction::RESULT_TOKENS)
    };
    if fits(result)? {
        return Ok(false);
    }
    let mut shell = json!({});
    for (field, key) in FIELDS {
        if result["outputs"][0][field].is_string() {
            shell[key] = result["outputs"][0][field].take();
        }
    }
    let render = |bounded: &Value| {
        let mut candidate = result.clone();
        for (field, key) in FIELDS {
            if let Some(text) = bounded.get(key) {
                candidate["outputs"][0][field] = text.clone();
            }
        }
        candidate["llmTruncated"] = Value::Bool(true);
        candidate
    };
    let Some(bounded) =
        pioneer_tools::bound_shell_output(&shell, |value| fits(&render(value)).unwrap_or(false))
    else {
        return Ok(false);
    };
    // If even the omission marker cannot fit, keep the canonical text.
    if FIELDS
        .iter()
        .any(|(_, key)| shell[*key].as_str().is_some_and(|s| !s.is_empty()) && bounded[*key] == "")
    {
        return Ok(false);
    }
    *result = render(&bounded);
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_protocol::ToolMetadataValue;

    fn observation(args: Value, task: Value) -> Value {
        let metadata = json!({
            "arguments": ToolMetadataValue::from_json(args.clone()),
            "taskResult": ToolMetadataValue::from_json(task.clone()),
            "result": ToolMetadataValue::from_json(json!({"structuredContent":task,"isError":false}))
        });
        let mut item = json!({
            "type":"dynamicToolCall","id":"one","arguments":args,
            "display":{"kind":"summary","metadata":metadata},
            "storage":{"kind":"metadata","metadata":metadata}
        });
        item["arguments"]["nativeItemId"] = json!("one");
        item
    }

    #[test]
    fn exact_typed_duplicates_are_removed_only_from_the_summary_copy() {
        let raw = observation(
            json!({"nested":[{"n":3,"jsx":"unique-argument"}]}),
            json!({"state":"unique-result"}),
        );
        let original = json!({"payload":{"item":raw}}).to_string();
        let text = summary_observation(original.clone(), true).unwrap();
        assert_eq!(text.matches("unique-argument").count(), 1);
        assert_eq!(text.matches("unique-result").count(), 1);
        let doc: Value = serde_json::from_str(&text).unwrap();
        let storage = &doc["payload"]["item"]["storage"];
        assert_eq!(
            storage["metadata"]["result"]["fields"]["isError"]["value"],
            false
        );
        assert_eq!(
            storage["metadata"]["taskResult"]["fields"]["state"]["value"],
            "unique-result"
        );
        assert!(storage["metadata"].get("arguments").is_none());
        assert_eq!(
            storage["argumentsFrom"],
            "item.arguments except nativeItemId"
        );
        assert_eq!(
            storage["structuredContentFrom"],
            "storage.metadata.taskResult"
        );
        let legacy = super::super::transfer::fold(original).unwrap();
        assert_eq!(legacy.matches("unique-argument").count(), 2);
        assert_eq!(legacy.matches("unique-result").count(), 2);
    }

    #[test]
    fn differing_redacted_and_overwritten_arguments_keep_their_evidence() {
        for args in [
            json!({"text":"private"}),
            json!({"nativeItemId":"prior"}),
            json!({"path":"old"}),
        ] {
            let mut item = observation(args, json!({"id":"first"}));
            if item["arguments"].get("path").is_some() {
                item["arguments"]["path"] = json!("new");
            }
            for field in ["display", "storage"] {
                item[field]["metadata"]["result"]["fields"]["structuredContent"]["fields"]["id"]
                    ["value"] = json!("other");
            }
            let projected: Value =
                serde_json::from_str(&summary_observation(item.to_string(), false).unwrap())
                    .unwrap();
            assert_eq!(projected["storage"], item["storage"]);
            assert_eq!(projected["arguments"], item["arguments"]);
        }
    }

    #[test]
    fn hidden_display_does_not_disable_exact_argument_and_task_result_proofs() {
        let mut item = observation(
            json!({"query":"one-argument"}),
            json!({"answer":"one-result"}),
        );
        item["display"] = json!({"kind":"hidden"});
        let original = item.to_string();
        assert_eq!(
            summary_observation(original.clone(), false).unwrap(),
            original
        );
        let text = super::observation(original.clone(), false, Profile::Summary { transfer: None })
            .unwrap();
        assert_eq!(text.matches("one-argument").count(), 1);
        assert_eq!(text.matches("one-result").count(), 1);
        assert_eq!(
            super::observation(original.clone(), false, Profile::Provider).unwrap(),
            original
        );
    }

    #[test]
    fn protected_pages_keep_their_saved_body_and_binary_data_uses_the_canonical_locator() {
        use pioneer_provider::{AttachmentDataSource, MessageAttachment, MessageContentPart};
        let encode = |m: &ChatMessage| {
            serde_json::to_string(&ToolResultView::Json {
                value: serde_json::to_value(m).unwrap(),
                truncated: false,
            })
            .unwrap()
        };
        let reference = result_reference("ws", "parent", "turn", "durable-item");
        let page = encode(&ChatMessage::tool_result(
            "id",
            "threads_history_read",
            "x".repeat(50000),
        ));
        assert_eq!(summary_result(page.clone(), &reference).unwrap(), page);
        let mut msg = ChatMessage::tool_result("id", "read_file", "caption");
        msg.content_parts
            .push(MessageContentPart::file(MessageAttachment {
                mime_type: "application/octet-stream".into(),
                name: None,
                size_bytes: Some(6),
                sha256: None,
                artifact: None,
                source: AttachmentDataSource::Bytes {
                    base64_data: "YWJjZGVm".into(),
                },
            }));
        let summary = summary_result(encode(&msg), &reference).unwrap();
        assert!(!summary.contains("YWJjZGVm"));
        let m = decode_result(&summary).unwrap();
        assert!(m.content.contains("durable-item") && m.content.contains("parent"));
        assert!(m.content_parts.is_empty());
    }
}
