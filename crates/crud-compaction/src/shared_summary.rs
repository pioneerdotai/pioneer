//! A bounded, disposable rendezvous. A key authorizes no history reads. The
//! caller must have independently materialized the exact admitted model input.
//! Slots never retain a checkpoint, an import or a payload.
use crate::store::CompactionStore;
use anyhow::Result;
use pioneer_entity::{
    compaction_checkpoint as cp,
    compaction_shared_summary::{ActiveModel, Column, Entity},
};
use sea_orm::{
    ColumnTrait, EntityTrait, QueryFilter, QuerySelect, Set, TransactionTrait,
    sea_query::{Expr, OnConflict},
};
use sha2::{Digest, Sha256};
use std::time::Duration;

const SIGNAL: &str = "compaction.shared_summary";
const LEASE_MS: i64 = pioneer_compaction::ATTEMPT_MILLIS as i64 + 30_000;
const READY_MS: i64 = 3_600_000;
fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[derive(Debug)]
pub struct SummaryTicket {
    slot: i64,
    ticket: String,
    pub until_ms: i64,
}
pub enum SummaryAccess {
    Reuse { summary: String, index: usize },
    Produce(SummaryTicket),
}

impl CompactionStore {
    /// Always try the first free way in slot order. Never delete a slot.
    /// A conflicting insertion or replacement invalidates the entire read.
    /// A ticket changes on *every* transition, including publication and release.
    pub async fn compaction_summary_access(
        &self,
        anchor: [u8; 32],
        keys: &[[u8; 32]],
    ) -> Result<SummaryAccess> {
        anyhow::ensure!(
            !keys.is_empty() && keys.len() <= crate::SOURCE_PAGE_ROWS as usize,
            "invalid summary boundaries"
        );
        let slot = first_slot_for(&anchor);
        let hashes = keys.iter().map(hex::encode).collect::<Vec<_>>();
        let hash = hashes.last().unwrap();
        let db = &self.connection;
        let signal = db.work_signal(SIGNAL);
        let mut events = signal.subscribe();
        loop {
            events.begin_pass(db).await?;
            let rows = Entity::find()
                .filter(Column::Slot.is_in([slot, slot + 1]))
                .all(db)
                .await?;
            let current = now();
            // Prefer the longest admissible live boundary. A longer request
            // may join an earlier, shorter producer but never the reverse.
            let hit = hashes.iter().enumerate().rev().find_map(|(i, h)| {
                rows.iter()
                    .find(|r| r.until_ms > current && &r.request_hash == h)
                    .map(|row| (i, row))
            });
            let matched = hit.map(|(_, row)| row);
            if let Some(row) = matched
                && row.until_ms > current
                && let (Some(id), Some(expected)) = (&row.checkpoint_id, &row.body_hash)
                && let Some(text) = cp::Entity::find_by_id(id.clone())
                    .select_only()
                    .column(cp::Column::Summary)
                    .into_tuple::<String>()
                    .one(db)
                    .await?
                && hex::encode(Sha256::digest(text.as_bytes())) == *expected
            {
                return Ok(SummaryAccess::Reuse {
                    summary: text,
                    index: hit.unwrap().0,
                });
            }
            let free = (slot..=slot + 1).find(|s| rows.iter().all(|r| r.slot != *s));
            let victim = matched.or_else(|| {
                if free.is_none() {
                    rows.iter().min_by_key(|r| {
                        (
                            r.checkpoint_id.is_none() && r.until_ms > current,
                            r.until_ms,
                            r.slot,
                        )
                    })
                } else {
                    None
                }
            });
            if let Some(row) = victim
                && row.checkpoint_id.is_none()
                && row.until_ms > current
            {
                // No DB resource or owner transaction is held while sleeping.
                // The deadline recovers even after a crashed producer.
                tokio::select! {
                    _=events.changed()=>{},
                    _=tokio::time::sleep(Duration::from_millis((row.until_ms-current).min(LEASE_MS) as u64))=>{},
                }
                continue;
            }
            let slot = victim.map(|r| r.slot).or(free).expect("two ways");
            let until_ms = current + LEASE_MS;
            let ticket = uuid::Uuid::new_v4().to_string();
            let change = signal.changing();
            // Different keys can finish concurrently in the two ways. A CAS
            // against the victim alone would allow two claimants that observed
            // different victims to both win. Serialize replacements on the
            // first slot, then compare both tickets in a fresh statement.
            // Empty buckets race on the same primary key. Slots are never deleted.
            let tx = db.begin().await?;
            if !rows.is_empty() {
                let first_slot = slot & !1;
                Entity::find_by_id(first_slot)
                    .lock_exclusive()
                    .one(&tx)
                    .await?;
                let current_rows = Entity::find()
                    .filter(Column::Slot.is_in([first_slot, first_slot + 1]))
                    .all(&tx)
                    .await?;
                if current_rows.len() != rows.len()
                    || current_rows.iter().any(|row| !rows.contains(row))
                {
                    tx.rollback().await?;
                    change.completed(false);
                    continue;
                }
            }
            let won = if let Some(old) = victim {
                Entity::update_many()
                    .col_expr(Column::Ticket, Expr::value(ticket.clone()))
                    .col_expr(Column::RequestHash, Expr::value(hash.clone()))
                    .col_expr(Column::UntilMs, Expr::value(until_ms))
                    .col_expr(Column::CheckpointId, Expr::value(None::<String>))
                    .col_expr(Column::BodyHash, Expr::value(None::<String>))
                    .filter(Column::Slot.eq(slot))
                    .filter(Column::Ticket.eq(old.ticket.clone()))
                    .exec(&tx)
                    .await?
                    .rows_affected
                    == 1
            } else {
                Entity::insert(ActiveModel {
                    slot: Set(slot),
                    ticket: Set(ticket.clone()),
                    request_hash: Set(hash.clone()),
                    until_ms: Set(until_ms),
                    checkpoint_id: Set(None),
                    body_hash: Set(None),
                })
                .on_conflict(OnConflict::column(Column::Slot).do_nothing().to_owned())
                .exec_without_returning(&tx)
                .await?
                    == 1
            };
            tx.commit().await?;
            change.completed(false);
            if won {
                return Ok(SummaryAccess::Produce(SummaryTicket {
                    slot,
                    ticket,
                    until_ms,
                }));
            }
        }
    }

    /// Only a successfully persisted, validated completion can be advertised.
    /// An expired producer cannot overwrite a successor's result.
    pub async fn compaction_summary_finish(
        &self,
        lease: &SummaryTicket,
        checkpoint: Option<&pioneer_compaction::Checkpoint>,
    ) -> Result<bool> {
        let id = checkpoint.map(|cp| cp.id.clone());
        let digest = checkpoint.map(|cp| hex::encode(Sha256::digest(cp.summary.as_bytes())));
        let current = now();
        let change = self.connection.work_signal(SIGNAL).changing();
        let changed = Entity::update_many()
            .col_expr(
                Column::Ticket,
                Expr::value(uuid::Uuid::new_v4().to_string()),
            )
            .col_expr(Column::CheckpointId, Expr::value(id))
            .col_expr(Column::BodyHash, Expr::value(digest))
            .col_expr(
                Column::UntilMs,
                Expr::value(if checkpoint.is_some() {
                    current + READY_MS
                } else {
                    0
                }),
            )
            .filter(Column::Slot.eq(lease.slot))
            .filter(Column::Ticket.eq(lease.ticket.clone()))
            .filter(Column::UntilMs.gt(current))
            .exec(&self.connection)
            .await?
            .rows_affected
            == 1;
        change.completed(changed);
        Ok(changed)
    }
}

// A boundary is only a batching hint, never evidence of coverage. Use an
// immediately evictable entry in the same bounded table. A collision must
// not displace a result or a producer. Only use the first way so an empty
// first slot still means an empty bucket for the claim protocol.
fn first_slot_for(key: &[u8; 32]) -> i64 {
    i64::from(u16::from_be_bytes([key[0], key[1]]) % 8192) * 2
}
const BOUNDARY: &str = "boundary-v1";
impl CompactionStore {
    pub async fn compaction_note_boundaries(&self, keys: &[[u8; 32]]) -> Result<()> {
        anyhow::ensure!(
            keys.len() <= crate::SOURCE_PAGE_ROWS as usize,
            "oversized boundary page"
        );
        if keys.is_empty() {
            return Ok(());
        }
        let hints = keys
            .iter()
            .map(|key| ActiveModel {
                slot: Set(first_slot_for(key)),
                request_hash: Set(hex::encode(key)),
                ticket: Set(BOUNDARY.to_owned()),
                until_ms: Set(0),
                checkpoint_id: Set(None),
                body_hash: Set(None),
            })
            .collect::<Vec<_>>();
        Entity::insert_many(hints)
            .on_conflict(OnConflict::column(Column::Slot).do_nothing().to_owned())
            .exec_without_returning(&self.connection)
            .await?;
        Ok(())
    }

    pub async fn compaction_first_boundary(&self, keys: &[[u8; 32]]) -> Result<Option<usize>> {
        anyhow::ensure!(
            keys.len() <= crate::SOURCE_PAGE_ROWS as usize,
            "oversized boundary lookup"
        );
        if keys.is_empty() {
            return Ok(None);
        }
        let hits = Entity::find()
            .select_only()
            .column(Column::RequestHash)
            .filter(Column::Slot.is_in(keys.iter().map(first_slot_for)))
            .filter(Column::Ticket.eq(BOUNDARY))
            .into_tuple::<String>()
            .all(&self.connection)
            .await?
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>();
        Ok(keys.iter().position(|key| hits.contains(&hex::encode(key))))
    }
}
