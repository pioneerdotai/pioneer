//! Persist only edits reported by a completed ACP tool in its bound Pioneer turn.
use anyhow::{Context, Result, ensure};
use pioneer_cli_agent_runtime::event::RuntimeEvent;
use pioneer_crud::{CliRuntimeTurnBindingRecord, CrudStore};
use pioneer_tools::apply_patch::history::*;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::Path;

pub(crate) async fn persist(
    store: &CrudStore,
    binding: &CliRuntimeTurnBindingRecord,
    event: &mut RuntimeEvent,
) -> Result<()> {
    let RuntimeEvent::ItemCompleted(item) = event else {
        return Ok(());
    };
    let Some(meta) = item.metadata.as_mut() else {
        return Ok(());
    };
    if item.item_kind == "acpToolReports" {
        for report in meta
            .get_mut("callerReports")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            if report["reportedStatus"] == "completed" {
                persist_changes(
                    store,
                    binding,
                    report["callerItemId"]
                        .as_str()
                        .context("missing ACP item ID")?,
                    report,
                )
                .await?;
            }
            if let Some(obj) = report.as_object_mut() {
                obj.remove("acpDiffs");
                obj.remove("acpPatchOrdinals");
            }
        }
    } else if (item.item_kind == "dynamicToolCall" || meta["source"] == "acp_tool_report")
        && meta["status"] == "completed"
    {
        persist_changes(store, binding, &item.native_item_id, meta).await?;
        if let Some(obj) = meta.as_object_mut() {
            obj.remove("acpDiffs");
            obj.remove("acpPatchOrdinals");
        }
    }
    Ok(())
}

async fn persist_changes(
    store: &CrudStore,
    binding: &CliRuntimeTurnBindingRecord,
    item: &str,
    metadata: &Value,
) -> Result<()> {
    let Some(diffs) = metadata["acpDiffs"].as_array().filter(|d| !d.is_empty()) else {
        return Ok(());
    };
    let ordinals = metadata
        .get("acpPatchOrdinals")
        .and_then(|value| serde_json::from_value::<std::ops::Range<i64>>(value.clone()).ok());
    let history = PostgresAppliedPatchStore::new(store.database_connection());
    let domain = SnapshotDomain::new(
        format!("thread:{}", binding.thread_id),
        "pioneer",
        "thread_history",
    );
    let cwd = binding.cwd.as_deref().map(Path::new);
    for (index, diff) in diffs.iter().enumerate() {
        let source = diff["path"].as_str().context("missing ACP diff path")?;
        ensure!(
            !source.contains('\0') && !source.trim().is_empty(),
            "invalid ACP diff path"
        );
        let path = Path::new(source);
        let absolute = cwd
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|| path.to_owned());
        let display = cwd
            .and_then(|cwd| absolute.strip_prefix(cwd).ok())
            .unwrap_or(&absolute)
            .to_str()
            .context("invalid ACP diff path")?;
        let before = diff["oldText"].as_str().map(snapshot);
        let after = snapshot(diff["newText"].as_str().context("missing ACP new text")?);
        if before.as_ref().is_some_and(|s| s.version == after.version) {
            continue;
        }
        let key = Sha256::digest(serde_json::to_vec(&(item, index))?);
        let fingerprint = Sha256::digest(serde_json::to_vec(diff)?).into();
        let identity = InvocationIdentity::new(
            &binding.thread_id,
            &binding.turn_id,
            format!("acp-edit-{}", hex::encode(key)),
        )?;
        let change = DurablePatchChange {
            operation_index: 0,
            commit_step: 0,
            sequence: 0,
            kind: if before.is_some() {
                ChangeKind::Update
            } else {
                ChangeKind::Add
            },
            source_path: display.into(),
            destination_path: None,
            before: before.as_ref().map(TextSnapshotRef::from_snapshot),
            after: Some(TextSnapshotRef::from_snapshot(&after)),
            overwritten_destination: None,
            side_effects: Default::default(),
        };
        let mut record = AppliedPatchRecord::new(
            identity,
            CommitOrdinal(0),
            AppliedPatchRecordOutcome::CommitStateUncertain,
            vec![change],
        );
        record.provenance = PatchHistoryProvenance::ProviderAggregate;
        record.authority = TurnDiffAuthority::Unsupported;
        record.environment_id = binding.runtime_id.clone();
        record.committed_at_unix_ms = binding.created_at.timestamp_millis();
        let snapshots = before
            .into_iter()
            .chain(std::iter::once(after))
            .collect::<Vec<_>>();
        history
            .insert_reported_edit(
                record,
                fingerprint,
                &domain,
                &snapshots,
                absolute.to_str().context("invalid ACP path")?,
                ordinals.clone(),
            )
            .await?;
    }
    Ok(())
}

fn snapshot(text: &str) -> CommittedTextSnapshot {
    let lf = text.bytes().filter(|b| *b == b'\n').count();
    let crlf = text.matches("\r\n").count();
    let mixed = crlf > 0 && crlf < lf;
    let dominant = if mixed {
        LineEnding::Mixed
    } else if crlf > 0 {
        LineEnding::Crlf
    } else if lf > 0 {
        LineEnding::Lf
    } else {
        LineEnding::None
    };
    CommittedTextSnapshot::from_bytes(
        text.as_bytes().to_vec(),
        if text.starts_with('\u{feff}') {
            TextEncoding::Utf8Bom
        } else {
            TextEncoding::Utf8
        },
        LineEndingMetadata {
            dominant,
            mixed,
            final_newline: text.ends_with('\n'),
        },
    )
}
