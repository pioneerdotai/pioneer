//! Compact only typed, authenticated transfer events in the model view.
//! Source payloads, revisions and coverage always refer to the canonical originals.
use super::*;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
fn sum(s: &str) -> String {
    hex::encode(Sha256::digest(s.as_bytes()))
}
pub(super) const MIN_ENCODED_BYTES: usize = 8192;
const TOOL: &str = "mcp_pioneer_sheets_files_upload_append";
fn append(item: &Value) -> Option<(String, Value)> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    if item["type"] != "dynamicToolCall"
        || item["toolName"] != TOOL
        || item["storage"]["metadata"]["canonicalCallableName"]["value"] != TOOL
        || item["storage"]["metadata"]["serverName"]["value"] != "pioneer-sheets"
        || item["storage"]["metadata"]["canonicalSchemaFingerprint"]["value"]
            != "cb69bb1dfae1fefd6e781ef8bf175f80a7d20d92a90b7071ac2953f5bd1a76d8"
        || !((item["status"] == "completed" && item["success"] == true)
            || (item["status"] == "failed" && item["success"] == false))
    {
        return None;
    }
    let a = &item["arguments"];
    if !(1..=256).contains(&a["uploadId"].as_str()?.len()) {
        return None;
    }
    let offset = a["offset"].as_u64()?;
    let s = a["base64"].as_str()?;
    if !(MIN_ENCODED_BYTES..=2097152).contains(&s.len()) {
        return None;
    }
    let raw = STANDARD.decode(s).ok()?;
    if STANDARD.encode(&raw) != s {
        return None;
    }
    let sha = hex::encode(Sha256::digest(&raw));
    Some((
        sum(s),
        json!({"bytes":raw.len(),"sha256":sha,"offset":offset,"success":item["success"]}),
    ))
}
pub(super) async fn detect(
    actor: &CompactionRunner,
    thread: &str,
    s: &SourceRef,
    t: &str,
    neighbors: &[pioneer_crud::compaction::ManifestEntry],
    cur: SourceCursor,
) -> Result<Option<Value>> {
    if t.len() < MIN_ENCODED_BYTES || !s.scope.starts_with("event:") {
        return Ok(None);
    }
    let Ok(j) = serde_json::from_str::<Value>(t) else {
        return Ok(None);
    };
    detect_item(actor, thread, s, &j["payload"]["item"], neighbors, cur).await
}

pub(super) async fn detect_item(
    actor: &CompactionRunner,
    thread: &str,
    s: &SourceRef,
    item: &Value,
    neighbors: &[pioneer_crud::compaction::ManifestEntry],
    cur: SourceCursor,
) -> Result<Option<Value>> {
    if let Some((h, mut proof)) = append(item) {
        proof["uploadId"] = item["arguments"]["uploadId"].clone();
        proof["kind"] = json!("append");
        proof["encoded"] = json!(h);
        proof["chars"] = json!(item["arguments"]["base64"].as_str().unwrap().len());
        return Ok(Some(proof));
    }
    if item["projectionVersion"] != pioneer_protocol::HISTORICAL_COMMAND_LLM_PROJECTION_VERSION
        || item["toolName"] != "exec_command"
        || item["status"] != "completed"
        || item["success"] != true
        || item["result"]["llmTruncated"] == true
        || item["result"]["outputs"].as_array().map(Vec::len) != Some(1)
    {
        return Ok(None);
    }
    let Some(raw) = item["result"]["outputs"][0]["aggregatedOutput"].as_str() else {
        return Ok(None);
    };
    let b = raw.trim();
    if !(MIN_ENCODED_BYTES..=2097152).contains(&b.len())
        || !b
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'/' | b'+' | b'='))
    {
        return Ok(None);
    }
    let h = sum(b);
    let extra;
    let page = if neighbors.len() < 9 {
        extra = actor
            .store
            .compaction_manifest_page(&actor.snapshot.id, false, cur.unit, cur.source)
            .await?;
        &extra[..]
    } else {
        neighbors
    };
    ensure!(
        page.first()
            .is_some_and(|v| &v.source == s && v.thread_id == thread),
        "page moved"
    );
    for v in page.iter().skip(1).take(8) {
        if v.thread_id != thread || v.source.scope != s.scope || v.reference_only {
            break;
        }
        let Some(txt) = actor
            .store
            .compaction_reference_payload(&actor.workspace, thread, &v.source)
            .await?
        else {
            anyhow::bail!("stale lookahead")
        };
        if !typed(&v.source, &txt) {
            continue;
        }
        let Ok(x) = serde_json::from_str::<Value>(&txt) else {
            continue;
        };
        if let Some((digest, mut proof)) = append(&x["payload"]["item"])
            && digest == h
        {
            proof["uploadId"] = x["payload"]["item"]["arguments"]["uploadId"].clone();
            proof["kind"] = json!("output");
            proof["encoded"] = json!(h);
            proof["chars"] = json!(b.len());
            return Ok(Some(proof));
        }
    }
    Ok(None)
}
pub(super) fn typed(s: &SourceRef, raw: &str) -> bool {
    if !s.scope.starts_with("event:")
        || !(raw.contains("dynamicToolCall") || raw.contains("commandExecution"))
    {
        return false;
    }
    serde_json::from_str(raw).is_ok_and(|event| working_items::is_tool_event(&event))
}
pub(super) fn fold_display(item: &mut Value) -> bool {
    if item["type"] != "dynamicToolCall"
        || item["display"]["kind"] != "summary"
        || item["storage"]["kind"] != "metadata"
        || item["display"]["metadata"].is_null()
        || item["display"]["metadata"] != item["storage"]["metadata"]
        || item["display"].get("metadataFrom").is_some()
    {
        return false;
    }
    let Some(display) = item["display"].as_object_mut() else {
        return false;
    };
    display.remove("metadata");
    display.insert("metadataFrom".into(), json!("storage.metadata"));
    true
}

pub(super) fn fold(t: String) -> Result<String> {
    if !t.contains("dynamicToolCall") {
        return Ok(t);
    }
    let Ok(mut j) = serde_json::from_str::<Value>(&t) else {
        return Ok(t);
    };
    let Some(item) = j.pointer_mut("/payload/item") else {
        return Ok(t);
    };
    if !fold_display(item) {
        return Ok(t);
    }
    let squashed = serde_json::to_string(&j)?;
    if squashed.len() >= t.len() {
        return Ok(t);
    }
    Ok(squashed)
}
pub(super) async fn render(
    actor: &CompactionRunner,
    thread: &str,
    s: &SourceRef,
    t: String,
    neighbors: &[pioneer_crud::compaction::ManifestEntry],
    cur: SourceCursor,
) -> Result<String> {
    let proof = detect(actor, thread, s, &t, neighbors, cur).await?;
    let Some(v) = proof else { return Ok(t) };
    let mut j: Value = serde_json::from_str(&t)?;
    apply_proof(&mut j["payload"]["item"], &v)?;
    Ok(serde_json::to_string(&j)?)
}

pub(super) fn apply_proof(item: &mut Value, v: &Value) -> Result<()> {
    let ptr = if v["kind"] == "append" {
        "/arguments/base64"
    } else {
        "/result/outputs/0/aggregatedOutput"
    };
    let Some(field) = item.pointer_mut(ptr) else {
        anyhow::bail!("unexpected transport field {}", ptr)
    };
    let orig = field.as_str().unwrap().trim();
    ensure!(
        orig.len() as u64 == v["chars"].as_u64().unwrap()
            && sum(orig) == v["encoded"].as_str().unwrap(),
        "unverified"
    );
    *field = Value::String(format!(
        "[binary transfer, {} bytes, SHA-256 {}, offset {}, upload {}, append accepted = {}, see original source under current access rights]",
        v["bytes"], v["sha256"], v["offset"], v["uploadId"], v["success"]
    ));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    #[test]
    fn requires_the_canonical_schema_and_a_reversible_payload_and_keeps_failure() {
        let bytes = vec![42; 6144];
        let item = json!({"type":"dynamicToolCall","status":"failed","success":false,"toolName":TOOL,
          "arguments":{"uploadId":"upload","offset":750,"base64":STANDARD.encode(&bytes)},
          "storage":{"metadata":{"canonicalCallableName":{"value":TOOL},"serverName":{"value":"pioneer-sheets"},
          "canonicalSchemaFingerprint":{"value":"cb69bb1dfae1fefd6e781ef8bf175f80a7d20d92a90b7071ac2953f5bd1a76d8"}}}});
        let (_, proof) = append(&item).unwrap();
        assert_eq!(proof["success"], false);
        assert_eq!(proof["offset"], 750);
        assert_eq!(proof["sha256"], hex::encode(Sha256::digest(&bytes)));
        for path in [
            "/type",
            "/toolName",
            "/status",
            "/success",
            "/arguments/offset",
            "/arguments/uploadId",
            "/arguments/base64",
            "/storage/metadata/serverName/value",
            "/storage/metadata/canonicalSchemaFingerprint/value",
        ] {
            let mut bad = item.clone();
            *bad.pointer_mut(path).unwrap() = Value::Null;
            assert!(append(&bad).is_none(), "{path}");
        }
    }
    #[test]
    fn metadata_projection_is_reversible_and_keeps_distinct_display_values() {
        let meta = json!({"id":"identifier","details":"record".repeat(50)});
        let mut doc = json!({"payload":{"item":{"type":"dynamicToolCall","display":{"kind":"summary","metadata":meta},
            "storage":{"kind":"metadata","metadata":meta},"status":"failed"}}});
        let compact = fold(doc.to_string()).unwrap();
        let mut restored: Value = serde_json::from_str(&compact).unwrap();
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
        assert_eq!(fold(doc.to_string()).unwrap(), doc.to_string());
    }
}
