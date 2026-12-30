//! A finite pass per family. The database owns the exact dictionary bytes and
//! conversion cursor. A restart discards only uncommitted work and samples.
use crate::{
    Family, Frame,
    dictionary::{self, Dictionaries, SAMPLE_BYTES, TRAINING_BYTES},
};
use anyhow::{Context, Result, ensure};
use pioneer_entity::portable_payload_dictionary as entry;
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, FromQueryResult, QueryFilter, QueryOrder, Set,
    TransactionSession, TransactionTrait,
};
use sha2::{Digest, Sha256};
use std::collections::{HashSet, VecDeque};

mod rows;

pub async fn load(
    db: &impl ConnectionTrait,
    notify: impl Fn() + Send + Sync + 'static,
) -> Result<Dictionaries> {
    let rows = entry::Entity::find().all(db).await?;
    Dictionaries::bind(&rows, notify)
}

#[derive(Default)]
struct Samples {
    before: Option<String>,
    seen: HashSet<[u8; 32]>,
    lengths: Vec<usize>,
    bytes: Vec<u8>,
    scanned: usize,
}

impl Samples {
    fn extend(&mut self, family: Family, page: rows::Page) {
        self.before = page.next;
        self.scanned += page.rows.len();
        for mut row in page.rows {
            // Decoding verifies the stored checksum. Avoid decompressing the
            // same payload again, and hash only unframed historical facts.
            let checksum = row
                .checksum
                .as_deref()
                .and_then(|v| <[u8; 32]>::try_from(v).ok());
            if checksum.is_some_and(|hash| self.seen.contains(&hash)) {
                continue;
            }
            let Ok(Some(text)) = row.text(family) else {
                continue;
            };
            let hash = checksum.unwrap_or_else(|| Sha256::digest(text.as_bytes()).into());
            if text.is_empty() || !self.seen.insert(hash) {
                continue;
            }
            let n = text.len().min(SAMPLE_BYTES);
            self.lengths.push(n);
            self.bytes.extend_from_slice(&text.as_bytes()[..n]);
            if self.bytes.len() >= TRAINING_BYTES {
                break;
            }
        }
    }

    async fn build(self, family: Family, db: &impl ConnectionTrait) -> Result<()> {
        // Wait for a representative corpus on a fresh installation. Subsequent
        // writes wake this family without periodic empty scans.
        if self.bytes.len() < TRAINING_BYTES / 2 || self.lengths.len() < 128 {
            return Ok(());
        }
        let body =
            tokio::task::spawn_blocking(move || dictionary::train(&self.bytes, &self.lengths))
                .await??;
        let Some(through) = family.frontier(db).await? else {
            return Ok(());
        };
        let id = dictionary::dictionary_id(&body)?;
        let model = entry::ActiveModel {
            id: Set(id),
            family: Set(family.name().into()),
            generation: Set(1),
            sha256: Set(Sha256::digest(&body).to_vec()),
            body: Set(body),
            through_key: Set(Some(through)),
            ..Default::default()
        };
        entry::Entity::insert(model)
            .on_conflict_do_nothing_on([entry::Column::Family, entry::Column::Generation])
            .exec_without_returning(db)
            .await?;
        Ok(())
    }
}

async fn latest(db: &impl ConnectionTrait, family: Family) -> Result<Option<entry::Model>> {
    Ok(entry::Entity::find()
        .filter(entry::Column::Family.eq(family.name()))
        .order_by_desc(entry::Column::Generation)
        .one(db)
        .await?)
}

struct Conversion {
    family: Family,
    id: i64,
    after: Option<String>,
    through: String,
    skipped: i64,
}

impl Conversion {
    async fn step(&mut self, db: &(impl ConnectionTrait + TransactionTrait)) -> Result<bool> {
        let family = self.family;
        let id = self.id;
        let page = rows::page(
            db,
            family,
            self.after.as_deref(),
            Some(&self.through),
            false,
        )
        .await?;
        let next = page.next;
        let complete = next.is_none() || next.as_ref() == Some(&self.through);
        let (update, skipped) = if page.rows.is_empty() {
            (None, 0)
        } else {
            tokio::task::spawn_blocking(move || rows::prepare(family, id, page.rows)).await??
        };
        // A competing commit cannot advance us past an uncommitted batch. All
        // expensive work, including the bound VALUES list, precedes begin().
        let mut checkpoint = entry::Entity::update_many()
            .col_expr(
                entry::Column::AfterKey,
                sea_orm::sea_query::Expr::val(next.clone().or_else(|| self.after.clone())),
            )
            .col_expr(
                entry::Column::Skipped,
                sea_orm::sea_query::Expr::val(self.skipped + skipped),
            )
            .col_expr(
                entry::Column::Complete,
                sea_orm::sea_query::Expr::val(complete),
            )
            .filter(entry::Column::Id.eq(id))
            .filter(entry::Column::Complete.eq(false));
        checkpoint = match &self.after {
            Some(key) => checkpoint.filter(entry::Column::AfterKey.eq(key)),
            None => checkpoint.filter(entry::Column::AfterKey.is_null()),
        };
        let tx = db.begin().await?;
        ensure!(
            checkpoint.exec(&tx).await?.rows_affected == 1,
            "payload conversion state changed"
        );
        if let Some(update) = update {
            tx.execute_raw(update).await?;
        }
        tx.commit().await?;
        self.after = next;
        self.skipped += skipped;
        Ok(complete)
    }
}

pub struct Pass {
    discover: VecDeque<Family>,
    samples: Samples,
    conversions: VecDeque<Conversion>,
    generation: i64,
}

impl Default for Pass {
    fn default() -> Self {
        Self {
            discover: Family::ALL.into(),
            samples: Samples::default(),
            conversions: VecDeque::new(),
            generation: 0,
        }
    }
}

impl Pass {
    /// Each family only advances. Publish the sum only after successful EOF,
    /// so a restart can recover a commit that preceded its notification.
    pub fn generation(&self) -> i64 {
        self.generation
    }

    pub fn converting(&self) -> bool {
        !self.conversions.is_empty()
    }

    /// Capture one page, train once, or commit one page. Never overlap CPU
    /// batches. Each candidate family gets a turn before draining the backlog.
    pub async fn step(&mut self, db: &(impl ConnectionTrait + TransactionTrait)) -> Result<bool> {
        // Isolate failures. A failed family resumes from its last committed
        // position on the next pass. The others can still finish this pass.
        if let Some(family) = self.discover.pop_front() {
            let mut samples = std::mem::take(&mut self.samples);
            let mut active = if samples.before.is_none() {
                latest(db, family).await?
            } else {
                None
            };
            if active.is_none() {
                let page = rows::page(db, family, samples.before.as_deref(), None, true).await?;
                let empty = page.next.is_none();
                samples = tokio::task::spawn_blocking(move || {
                    samples.extend(family, page);
                    samples
                })
                .await?;
                if !empty && samples.bytes.len() < TRAINING_BYTES && samples.scanned < 131_072 {
                    self.samples = samples;
                    self.discover.push_front(family);
                    return Ok(true);
                }
                samples.build(family, db).await?;
                active = latest(db, family).await?;
            }
            if let Some(row) = active {
                Dictionaries::publish(&row)?;
                self.generation += row.generation;
                if !row.complete {
                    self.conversions.push_back(Conversion {
                        family,
                        id: row.id,
                        after: row.after_key,
                        skipped: row.skipped,
                        through: row
                            .through_key
                            .context("missing payload conversion frontier")?,
                    });
                }
            }
            return Ok(true);
        }
        if let Some(mut conversion) = self.conversions.pop_front() {
            if !conversion.step(db).await? {
                self.conversions.push_back(conversion)
            }
            return Ok(true);
        }
        Ok(false)
    }
}
