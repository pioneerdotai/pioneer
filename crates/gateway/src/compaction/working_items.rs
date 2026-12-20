//! Both model views share the same historical tool representation. Only
//! summaries apply the extra command budget and verified binary transfers.
use anyhow::Result;
use pioneer_crud::CanonicalTurnEventPayload as Event;
use pioneer_protocol::{HistoricalCommandResult, ToolDisplayPayload, ToolStoragePayload, TurnItem};
use pioneer_provider::ChatMessage;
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

fn tool_item(event: &Event) -> Option<&TurnItem> {
    let item = match event {
        Event::ItemCompleted(value) => &value.item,
        Event::ItemUpdated(value) => &value.item,
        Event::ItemStarted(value) => &value.item,
        _ => return None,
    };
    item.is_tool_item().then_some(item)
}

pub(super) fn is_tool_event(event: &Event) -> bool {
    tool_item(event).is_some()
}

pub(super) fn may_transfer(event: &Event) -> bool {
    matches!(
        tool_item(event),
        Some(TurnItem::CommandExecution { .. } | TurnItem::DynamicToolCall { .. })
    )
}

pub(super) fn historical_item_json(item: &pioneer_protocol::TurnItem) -> Result<String> {
    match item.historical_command_llm_projection() {
        Some(projection) => Ok(serde_json::to_string(&projection)?),
        None => Ok(serde_json::to_string(item)?),
    }
}

/// Preserve the canonical event envelope while replacing only a command item
/// in the model-facing copy. Both cold history and compaction use this renderer.
fn historical_command_event_json(event: &Event) -> Result<Option<String>> {
    let Some(item) = tool_item(event) else {
        return Ok(None);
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

/// Keep the original framing and field order when no shorter representation
/// exists. Only typed tool events can enter this path, never quoted JSON.
pub(super) struct PreparedTool {
    original: String,
    enveloped: bool,
    document: Option<Value>,
    changed: bool,
}

impl PreparedTool {
    pub(super) fn from_event(event: &Event) -> Result<Option<Self>> {
        let Some(item) = tool_item(event) else {
            return Ok(None);
        };
        let enveloped = !matches!(event, Event::ItemCompleted(_));
        let original = if enveloped {
            match historical_command_event_json(event)? {
                Some(projected) => projected,
                None => serde_json::to_string(event)?,
            }
        } else {
            historical_item_json(item)?
        };
        let mut tool = Self::new(original, enveloped);
        // Native commands already passed through the protocol's renderer.
        if matches!(item, TurnItem::CommandExecution { .. }) {
            return Ok(Some(tool));
        }
        tool.fold_metadata()?;
        let body = tool.item()?;
        let rows = fold_web_rows(body, item);
        if fold_shell(body, item)? {
            // Policy decisions made by the shell renderer are mandatory even
            // for small outputs where preserving stream evidence costs bytes.
            tool.original = serde_json::to_string(tool.document.as_ref().unwrap())?;
            tool.changed = false;
        } else {
            tool.changed |= rows;
        }
        Ok(Some(tool))
    }

    fn new(original: String, enveloped: bool) -> Self {
        Self {
            original,
            enveloped,
            document: None,
            changed: false,
        }
    }

    pub(super) fn enveloped(&self) -> bool {
        self.enveloped
    }

    pub(super) fn original_len(&self) -> usize {
        self.original.len()
    }

    fn item(&mut self) -> Result<&mut Value> {
        let doc = match &mut self.document {
            Some(doc) => doc,
            slot => slot.insert(serde_json::from_str(&self.original)?),
        };
        if self.enveloped {
            doc.pointer_mut("/payload/item")
                .ok_or_else(|| anyhow::anyhow!("missing historical item"))
        } else {
            Ok(doc)
        }
    }

    /// The transfer proof reads the original arguments, tool identity and
    /// command output. Metadata folding never changes those fields.
    pub(super) fn transfer_item(&mut self) -> Result<&Value> {
        Ok(self.item()?)
    }

    fn fold_metadata(&mut self) -> Result<()> {
        let item = self.item()?;
        let mut changed = fold_caption(item, "display");
        changed |= fold_caption(item, "storage");
        changed |= fold_display(item);
        for channel in ["storage", "display"] {
            if item[channel]["metadata"].is_object() {
                changed |= fold_arguments(item, channel)?;
                changed |= fold_task_result(item, channel);
                changed |= fold_mcp_aliases(&mut item[channel]["metadata"]);
                changed |= fold_copies(item, channel)?;
            }
        }
        changed |= fold_promoted_arguments(item);
        self.changed = changed;
        Ok(())
    }

    pub(super) fn render(mut self, profile: Profile<'_>) -> Result<String> {
        if let Profile::Summary { transfer } = profile {
            if let Some(proof) = transfer {
                super::transfer::apply_proof(self.item()?, proof)?;
                self.changed = true;
            } else if !self.changed && bound_command(self.item()?)? {
                self.changed = true;
            }
        }
        if self.changed
            && let Some(doc) = self.document
        {
            let projected = serde_json::to_string(&doc)?;
            if projected.len() < self.original.len() {
                return Ok(projected);
            }
        }
        Ok(self.original)
    }
}

// Dynamic shells keep their tool type and arguments. Only the shell channels
// enter the command renderer, leaving any separate metadata channel intact.
fn fold_shell(item: &mut Value, source: &TurnItem) -> Result<bool> {
    let TurnItem::DynamicToolCall {
        output_policy,
        display,
        storage,
        ..
    } = source
    else {
        return Ok(false);
    };
    let has_display = matches!(display, ToolDisplayPayload::Shell { .. });
    let has_storage = matches!(storage, ToolStoragePayload::Shell { .. });
    if !has_display && !has_storage {
        return Ok(false);
    }
    let result = HistoricalCommandResult::from_payloads(
        output_policy,
        if has_display {
            display
        } else {
            &ToolDisplayPayload::Hidden
        },
        if has_storage {
            storage
        } else {
            &ToolStoragePayload::None
        },
    );
    let fields = item.as_object_mut().unwrap();
    if has_display {
        fields.remove("display");
        fields.remove("displayFrom");
    }
    if has_storage {
        fields.remove("storage");
    }
    fields.insert("result".into(), serde_json::to_value(result)?);
    Ok(true)
}

// Only projections of the same typed item are comparable. In particular,
// never look for matching text in other calls, user input, or command logs.
fn fold_display(item: &mut Value) -> bool {
    let storage = &item["storage"];
    let display = &item["display"];
    if display.is_object() && display == storage {
        item.as_object_mut().unwrap().remove("display");
        item["displayFrom"] = json!("storage");
        return true;
    }
    let mut display = item["display"].take();
    let storage = &item["storage"];
    let mut changed = false;
    if let Some(fields) = display.as_object_mut() {
        // A storage summary may have a different character limit. A patch
        // can also carry extra history exclusively in storage.
        if let Some(shared) = storage.get("metadata").and_then(Value::as_object)
            && let Some(metadata) = fields.get_mut("metadata").and_then(Value::as_object_mut)
        {
            if &*metadata == shared && !shared.is_empty() {
                fields.remove("metadata");
                fields.insert("metadataFrom".into(), json!("storage.metadata"));
                changed = true;
            } else {
                let before = metadata.len();
                metadata.retain(|key, value| shared.get(key) != Some(&*value));
                changed |= before != metadata.len();
            }
        }
        if storage["kind"] == "summary" {
            for key in ["title", "lines"] {
                if fields
                    .get(key)
                    .is_some_and(|value| Some(value) == storage.get(key))
                {
                    fields.remove(key);
                    changed = true;
                }
            }
        }
    }
    item["display"] = display;
    changed
}

// Metadata uses a tagged representation. Require a lossless round trip so
// a redacted field or a numeric conversion cannot conceal a difference.
fn matches_metadata(recorded: &Value, plain: &Value) -> Result<bool> {
    if recorded["kind"] == "redacted_raw" {
        return Ok(false);
    }
    let typed = pioneer_protocol::ToolMetadataValue::from_json(plain.clone());
    Ok(serde_json::to_value(&typed)? == *recorded && typed.to_json() == *plain)
}

// These are the fields lifted by the typed tool constructors. Keep
// transport identity, policy, recovery and arbitrary user arguments intact.
fn promoted<'a>(item: &'a Value, key: &str) -> Option<&'a Value> {
    match (item["type"].as_str()?, key) {
        (_, "toolName" | "status" | "success") => item.get(key),
        ("webSearch", "durationMs") => item.get("tookMs"),
        ("webSearch", "query" | "provider" | "tookMs" | "resultCount" | "results")
        | ("fileChange", "changedFiles" | "exitCode" | "stdout" | "stderr")
        | (
            "webFetch" | "download",
            "url" | "finalUrl" | "statusCode" | "contentType" | "elapsedMs" | "truncated",
        )
        | (
            "webFetch",
            "extractMode" | "resolvedMode" | "bytesReceived" | "title" | "wordCount" | "links",
        )
        | ("download", "path" | "bytesWritten" | "sha256") => item.get(key),
        _ => None,
    }
}

fn fold_mcp_aliases(metadata: &mut Value) -> bool {
    if metadata["source"]["value"] != "mcp" {
        return false;
    }
    let mut changed = false;
    if let Some(duration) = metadata.get("durationMs") {
        let root_copy = metadata.get("duration_ms") == Some(duration);
        let nested_copy = metadata["mcp"]["fields"].get("duration_ms") == Some(duration);
        if root_copy {
            metadata.as_object_mut().unwrap().remove("duration_ms");
            changed = true;
        }
        if nested_copy {
            metadata["mcp"]["fields"]
                .as_object_mut()
                .unwrap()
                .remove("duration_ms");
            changed = true;
        }
    }
    if let Some(fields) = metadata
        .pointer_mut("/mcp/fields")
        .and_then(Value::as_object_mut)
    {
        for &(key, alias) in pioneer_tools::MCP_METADATA_ALIASES {
            if fields.contains_key(key) && fields.get(key) == fields.get(alias) {
                fields.remove(alias);
                changed = true;
            }
        }
    }
    changed
}

fn fold_copies(item: &mut Value, channel: &str) -> Result<bool> {
    let fields = item[channel]["metadata"].as_object().unwrap();
    let args = &item["arguments"];
    let flat_cli = args.get("nativeItemId") == Some(&item["id"])
        && !fields.contains_key("arguments")
        && item[channel].get("argumentsFrom").is_none()
        && !super::transfer::is_append(item);
    let mut copies = Vec::new();
    for (key, recorded) in fields {
        // The CLI also puts a flat copy of its metadata in arguments when
        // there is no separate argument object. Keep transfer proof inputs
        // and the target of structuredContentFrom available by their paths.
        let from_args = if flat_cli && key != "taskResult" {
            args.get(key)
        } else {
            None
        };
        for plain in [promoted(item, key), from_args].into_iter().flatten() {
            if matches_metadata(recorded, plain)? {
                copies.push(key.clone());
                break;
            }
        }
    }
    let fields = item[channel]["metadata"].as_object_mut().unwrap();
    for key in &copies {
        fields.remove(key);
    }
    Ok(!copies.is_empty())
}

fn fold_promoted_arguments(item: &mut Value) -> bool {
    if !item["arguments"].is_object()
        || item["type"] == "dynamicToolCall"
        || item["storage"].get("argumentsFrom").is_some()
        || item["display"].get("argumentsFrom").is_some()
    {
        return false;
    }
    let mut args = item["arguments"].take();
    let fields = args.as_object_mut().unwrap();
    let before = fields.len();
    fields.retain(|key, value| promoted(item, key) != Some(&*value));
    let mut changed = before != fields.len();
    if item["type"] == "webSearch" {
        // Native search actions can supply both a query and the ordered
        // queries it was selected from. Keep the entire batch in order.
        if let Some(mut action) = fields.get_mut("action").map(Value::take) {
            if let Some(nested) = action.as_object_mut() {
                for (key, source) in [
                    ("query", item.get("query")),
                    ("queries", fields.get("queries")),
                    ("url", fields.get("url")),
                    ("pattern", fields.get("pattern")),
                ] {
                    if source.is_some() && nested.get(key) == source {
                        nested.remove(key);
                        changed = true;
                    }
                }
            }
            fields.insert("action".into(), action);
        }
        if fields.get("nativeItemId") == item.get("id")
            && !fields.contains_key("query")
            && let Some(query) = item.get("query")
            && fields
                .get("queries")
                .and_then(Value::as_array)
                .and_then(|values| values.first())
                == Some(query)
        {
            item.as_object_mut().unwrap().remove("query");
            changed = true;
        }
    }
    item["arguments"] = args;
    changed
}

fn fold_caption(item: &mut Value, channel: &str) -> bool {
    if item[channel]["kind"] != "summary" {
        return false;
    }
    let title = match item["type"].as_str() {
        Some("webSearch") => item["resultCount"]
            .as_u64()
            .map(|count| pioneer_tools::web_search_title(item["query"].as_str(), count)),
        Some("webFetch") => Some(pioneer_tools::web_fetch_title(item["url"].as_str())),
        Some("download") => Some(pioneer_tools::download_title(item["url"].as_str())),
        _ => None,
    };
    let mut changed = false;
    if title.is_some_and(|title| item[channel]["title"] == title) {
        item[channel].as_object_mut().unwrap().remove("title");
        changed = true;
    }
    let Some(mut lines) = item[channel].get_mut("lines").map(Value::take) else {
        return changed;
    };
    if let (Some(files), Some(rows)) = (item["changedFiles"].as_array(), lines.as_array())
        && files.starts_with(rows)
    {
        item[channel].as_object_mut().unwrap().remove("lines");
        return true;
    }
    if let Some(values) = lines.as_array_mut() {
        let before = values.len();
        let metadata = &item[channel]["metadata"];
        let fields = [&item["query"], &item["path"], &item["contentType"]];
        let messages = [
            &metadata["message"],
            &metadata["path"],
            &metadata["error"]["fields"]["message"],
        ];
        values.retain(|line| {
            !fields.contains(&line)
                && !messages
                    .iter()
                    .any(|entry| entry["kind"] == "string" && &entry["value"] == line)
        });
        changed |= values.len() != before;
    }
    if lines.as_array().is_some_and(Vec::is_empty) {
        item[channel].as_object_mut().unwrap().remove("lines");
    } else {
        item[channel]["lines"] = lines;
    }
    changed
}

// A metadata row can retain fields (e.g. favicon) absent from the timeline.
// In that case keep the richer rows only if the original projector reproduces
// the complete, ordered item list. Otherwise both lists carry evidence.
fn fold_web_rows(item: &mut Value, source: &TurnItem) -> bool {
    let (storage, key) = match source {
        TurnItem::WebSearch {
            storage, results, ..
        } if !results.is_empty() => (storage, "results"),
        TurnItem::WebFetch { storage, links, .. } if !links.is_empty() => (storage, "links"),
        _ => return false,
    };
    let metadata = match storage {
        ToolStoragePayload::Summary(summary) => &summary.metadata,
        ToolStoragePayload::Metadata { metadata } => metadata,
        _ => return false,
    };
    if item["storage"]["metadata"].get(key).is_none() {
        return false;
    }
    let covered = match source {
        TurnItem::WebSearch { results, .. } => {
            pioneer_tools::web_search_results_from_metadata(metadata) == *results
        }
        TurnItem::WebFetch { links, .. } => {
            pioneer_tools::web_fetch_links_from_metadata(metadata) == *links
        }
        _ => false,
    };
    if covered {
        item.as_object_mut().unwrap().remove(key);
    }
    covered
}

fn fold_arguments(item: &mut Value, channel: &str) -> Result<bool> {
    let Some(args) = item["arguments"].as_object() else {
        return Ok(false);
    };
    let native = args.get("nativeItemId");
    let storage = &item[channel];
    let recorded = &storage["metadata"]["arguments"];
    if native.is_some_and(|id| !id.is_string() || id != &item["id"])
        || recorded["kind"] != "object"
        || storage.get("argumentsFrom").is_some()
    {
        return Ok(false);
    }
    // Compare before removing any promoted fields. The CLI's synthetic
    // nativeItemId must not hide an overwritten original value.
    let mut original = args.clone();
    let source = if original.remove("nativeItemId").is_some() {
        "item.arguments except nativeItemId"
    } else {
        "item.arguments"
    };
    if !matches_metadata(recorded, &Value::Object(original))? {
        return Ok(false);
    }
    let storage = &mut item[channel];
    if let Some(fields) = storage["metadata"].as_object_mut() {
        fields.remove("arguments");
        storage["argumentsFrom"] = json!(source);
        return Ok(true);
    }
    Ok(false)
}

fn fold_task_result(item: &mut Value, channel: &str) -> bool {
    let storage = &mut item[channel];
    let metadata = &storage["metadata"];
    let task = &metadata["taskResult"];
    if storage.get("structuredContentFrom").is_some()
        || task["kind"] != "object"
        || metadata["result"]["kind"] != "object"
        || &metadata["result"]["fields"]["structuredContent"] != task
    {
        return false;
    }
    if let Some(fields) = storage["metadata"]["result"]["fields"].as_object_mut() {
        fields.remove("structuredContent");
        storage["structuredContentFrom"] = json!(format!("{channel}.metadata.taskResult"));
        return true;
    }
    false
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

    #[test]
    fn metadata_projection_is_reversible_and_keeps_distinct_display_values() {
        let meta = json!({"id":"identifier","details":"record".repeat(50)});
        let mut doc = json!({"payload":{"item":{"type":"dynamicToolCall","display":{"kind":"summary","metadata":meta},
            "storage":{"kind":"metadata","metadata":meta},"status":"failed"}}});
        let mut restored = doc.clone();
        assert!(fold_display(&mut restored["payload"]["item"]));
        let item = &mut restored["payload"]["item"];
        assert_eq!(
            item["display"]
                .as_object_mut()
                .unwrap()
                .remove("metadataFrom")
                .unwrap(),
            "storage.metadata"
        );
        item["display"]["metadata"] = item["storage"]["metadata"].clone();
        assert_eq!(restored, doc);
        doc["payload"]["item"]["display"]["metadata"]["id"] = json!("another");
        let item = &mut doc["payload"]["item"];
        assert!(fold_display(item));
        assert_eq!(item["display"]["metadata"], json!({"id":"another"}));
        assert_eq!(item["storage"]["metadata"], meta);
        assert!(!fold_display(item));
    }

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
    fn folds_exact_typed_duplicates_in_updated_items() {
        let raw = observation(
            json!({"nested":[{"n":3,"jsx":"unique-argument"}]}),
            json!({"state":"unique-result"}),
        );
        let original = json!({"payload":{"item":raw}}).to_string();
        let mut tool = PreparedTool::new(original, true);
        tool.fold_metadata().unwrap();
        let text = tool.render(Profile::Summary { transfer: None }).unwrap();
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
            let mut projected = item.clone();
            assert!(!fold_arguments(&mut projected, "storage").unwrap());
            assert!(!fold_task_result(&mut projected, "storage"));
            assert_eq!(projected["storage"], item["storage"]);
            assert_eq!(projected["arguments"], item["arguments"]);
        }
    }

    #[test]
    fn binary_data_uses_the_canonical_locator() {
        use pioneer_provider::{AttachmentDataSource, MessageAttachment, MessageContentPart};
        let reference = result_reference("ws", "parent", "turn", "durable-item");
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
        let m = pioneer_agent::compaction::restored_tool_result_message(&msg, &reference).unwrap();
        assert!(!serde_json::to_string(&m).unwrap().contains("YWJjZGVm"));
        assert!(m.content.contains("durable-item") && m.content.contains("parent"));
        assert!(m.content_parts.is_empty());
    }
}
