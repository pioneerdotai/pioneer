//! Bounded reads of immutable Task outputs for one authorization pass.
use crate::frozen_import::EMPTY_FROZEN_IMPORT_SHA256;
use crate::frozen_lifetime::FrozenReadHold;
use crate::store::CompactionStore;
use crate::task_output::TaskOutputSnapshot;
use crate::{SOURCE_PAGE_BYTES, SOURCE_PAGE_ROWS};
use anyhow::{Result, ensure};
use pioneer_compaction::frozen::{FrozenHistoryRef, FrozenMessageRef};
use pioneer_entity::compaction_frozen_history as history;
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    TransactionTrait,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const HEADER_BATCH: usize = 16;

/// The hold keeps exactly these verified references and the empty import
/// stream alive. It confers no authority to render them or read their sources.
pub struct PreparedTaskOutput {
    _hold: FrozenReadHold,
    workspace: String,
    owner: String,
    descriptor: FrozenHistoryRef,
    references: Vec<FrozenMessageRef>,
    bytes: usize,
}

impl PreparedTaskOutput {
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn references(
        &self,
        workspace: &str,
        owner: &str,
        descriptor: &FrozenHistoryRef,
    ) -> Result<&[FrozenMessageRef]> {
        ensure!(
            self.workspace == workspace && self.owner == owner && &self.descriptor == descriptor,
            "prepared Task output identity changed"
        );
        Ok(&self.references)
    }
}

impl CompactionStore {
    /// Skip duplicate keys, unsupported layouts and incomplete pages. The
    /// caller still resolves every miss through the ordinary paged reader.
    pub async fn compaction_prepare_task_outputs(
        &self,
        workspace: &str,
        outputs: &[&TaskOutputSnapshot],
        mut budget: usize,
    ) -> Result<BTreeMap<String, PreparedTaskOutput>> {
        ensure!(
            outputs.len() as u64 <= SOURCE_PAGE_ROWS,
            "Task output page exceeds row bound"
        );
        let mut prepared = BTreeMap::new();
        if budget == 0 {
            return Ok(prepared);
        }
        let mut unique = BTreeMap::new();
        for &output in outputs {
            unique
                .entry(output.history.manifest_id.as_str())
                .and_modify(|value| *value = None)
                .or_insert(Some(output));
        }
        let mut group = Vec::new();
        let mut rows = 0;
        for output in unique.into_values().flatten() {
            let d = &output.history;
            if d.format != 1 || !(1..=SOURCE_PAGE_ROWS).contains(&d.messages) {
                continue;
            }
            if group.len() == HEADER_BATCH || rows + d.messages > SOURCE_PAGE_ROWS {
                self.prepare_output_group(workspace, &group, &mut budget, &mut prepared)
                    .await?;
                group.clear();
                rows = 0;
                if budget == 0 {
                    return Ok(prepared);
                }
            }
            rows += d.messages;
            group.push(output);
        }
        if !group.is_empty() {
            self.prepare_output_group(workspace, &group, &mut budget, &mut prepared)
                .await?;
        }
        Ok(prepared)
    }

    async fn prepare_output_group(
        &self,
        workspace: &str,
        group: &[&TaskOutputSnapshot],
        budget: &mut usize,
        prepared: &mut BTreeMap<String, PreparedTaskOutput>,
    ) -> Result<()> {
        // Register under the same shared lock as acquire_header. Never retain
        // a connection while fetching another page, parsing or hashing.
        let held = self
            .retry_write_on_conflict(|| async {
                let tx = self.connection.begin().await?;
                let heads = history::Entity::find()
                    .filter(history::Column::WorkspaceId.eq(workspace))
                    .filter(
                        history::Column::Id
                            .is_in(group.iter().map(|o| o.history.manifest_id.clone())),
                    )
                    .order_by_asc(history::Column::Id)
                    .lock_shared()
                    .all(&tx)
                    .await?;
                let mut result = Vec::new();
                for h in heads {
                    if h.ready != 1
                        || h.import_count != 0
                        || h.imports_sha256 != EMPTY_FROZEN_IMPORT_SHA256
                        || crate::frozen::logical_bounds(&h).is_err()
                    {
                        continue;
                    }
                    if let Some(output) = group.iter().find(|o| {
                        let d = &o.history;
                        h.id == d.manifest_id
                            && h.owner_thread == o.source_thread
                            && h.message_count as u64 == d.messages
                            && h.identity_sha256 == d.identity_sha256
                    }) {
                        let hold = FrozenReadHold::register(&self.frozen_readers, &h.id);
                        result.push((output.history.clone(), h.owner_thread, hold));
                    }
                }
                tx.commit().await?;
                Ok(result)
            })
            .await?;
        if held.is_empty() {
            return Ok(());
        }
        // SeaQuery lacks the JSON row set with a cumulative byte window
        // across ranges. The SQL restricts both streams as in LayoutScan,
        // plus a single complete message span and zero imports.
        let wanted = serde_json::to_string(
            &held
                .iter()
                .map(|(d, _, _)| &d.manifest_id)
                .collect::<Vec<_>>(),
        )?;
        let rows = self
            .connection
            .query_all_raw(sea_orm::Statement::from_sql_and_values(
                sea_orm::DbBackend::Postgres,
                include_str!("frozen_output.sql"),
                [
                    wanted.into(),
                    workspace.into(),
                    (SOURCE_PAGE_BYTES as i64).into(),
                    (SOURCE_PAGE_ROWS as i64).into(),
                    EMPTY_FROZEN_IMPORT_SHA256.into(),
                ],
            ))
            .await?;
        let mut raw = BTreeMap::<String, Vec<(i64, String)>>::new();
        for row in rows {
            raw.entry(row.try_get("", "id")?).or_default().push((
                row.try_get("", "ordinal")?,
                row.try_get("", "reference_json")?,
            ));
        }
        for (descriptor, owner, hold) in held {
            let Some(entries) = raw.remove(&descriptor.manifest_id) else {
                continue;
            };
            if entries.len() as u64 != descriptor.messages {
                continue;
            }
            let mut digest = Sha256::new();
            let mut references = Vec::with_capacity(entries.len());
            let mut bytes = 0;
            for (i, (ordinal, entry)) in entries.into_iter().enumerate() {
                ensure!(ordinal == i as i64, "noncontiguous Task output");
                let reference: FrozenMessageRef = serde_json::from_str(&entry)?;
                reference.validate()?;
                let encoded = serde_json::to_vec(&reference)?;
                digest.update((encoded.len() as u64).to_be_bytes());
                digest.update(&encoded);
                bytes += encoded.len();
                references.push(reference);
            }
            ensure!(
                hex::encode(digest.finalize()) == descriptor.identity_sha256,
                "accepted Task manifest digest mismatch"
            );
            if bytes <= *budget {
                *budget -= bytes;
                prepared.insert(
                    descriptor.manifest_id.clone(),
                    PreparedTaskOutput {
                        _hold: hold,
                        workspace: workspace.to_owned(),
                        owner,
                        descriptor,
                        references,
                        bytes,
                    },
                );
            }
        }
        Ok(())
    }
}
