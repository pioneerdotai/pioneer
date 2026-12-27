//! Preserve the observation read API while legacy JSON and frames coexist.
use crate::{BLOCK_BYTES, Frame};
use anyhow::{Context, Result, anyhow};
use pioneer_entity::execution_observation::Model;

pub fn source_item(operation: &str, facts: &serde_json::Value) -> Option<String> {
    if !operation.starts_with("obs1_") {
        return None;
    }
    facts
        .get("provider_source_item_id")?
        .as_str()
        .map(str::to_owned)
}

/// Only call after the query has released database capacity.
pub fn hydrate(mut row: Model) -> Result<Model> {
    if let Some(bytes) = row.facts_body.take() {
        row.facts_json = Frame {
            bytes,
            encoding: row
                .facts_codec
                .take()
                .context("missing facts codec")?
                .try_into()?,
            original_bytes: row
                .facts_bytes
                .take()
                .context("missing facts length")?
                .try_into()?,
            original_chars: row
                .facts_chars
                .take()
                .context("missing facts character count")?
                .try_into()?,
            sha256: row
                .facts_sha256
                .take()
                .context("missing facts hash")?
                .try_into()
                .map_err(|_| anyhow!("invalid facts hash"))?,
        }
        .decode(BLOCK_BYTES)?;
        row.provider_source_item_id = None;
    }
    Ok(row)
}
