//! Prepare and size every suffix page before opening a writer. The prepared
//! pages, shared ranges, and the ready bit commit together. Larger captures
//! and retries continue through the resumable, paged writer.
use crate::accepted_import::{PreparedFrozenImport, prepare_import_batch, write_import_batch};
use crate::frozen_lifetime::FrozenReadHold;
use crate::store::CompactionStore;
use crate::{SOURCE_PAGE_BYTES, SOURCE_PAGE_ROWS};
use anyhow::{Result, ensure};
use pioneer_compaction::frozen::{FrozenHistoryRef, FrozenMessageRef};
use pioneer_entity::{
    compaction_frozen_history as history, compaction_frozen_layout as layout,
    compaction_frozen_message_data as data, compaction_frozen_span as span,
};
use sea_orm::sea_query::{Expr, LockType};
use sea_orm::{
    ActiveValue::Set, ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect, TransactionTrait,
};
use sha2::{Digest, Sha256};

// Cap the entire transaction as well as each statement. An import can
// require independent binding queries, so admit only one page of those.
const MAX_CAPTURE_PAGES: usize = 4;

fn storage_pages(
    start: usize,
    sizes: impl Iterator<Item = Result<usize>>,
    byte_limit: usize,
) -> Result<Vec<std::ops::Range<usize>>> {
    let mut pages = Vec::new();
    let mut begin = start;
    let mut end = start;
    let mut bytes = 0;
    for size in sizes {
        let size = size?;
        ensure!(
            size <= byte_limit,
            "single frozen row exceeds storage quantum"
        );
        if end - begin == SOURCE_PAGE_ROWS as usize || bytes > byte_limit - size {
            pages.push(begin..end);
            begin = end;
            bytes = 0;
        }
        bytes += size;
        end += 1;
    }
    if begin < end {
        pages.push(begin..end);
    }
    Ok(pages)
}

struct Prefix {
    kind: i64,
    count: usize,
    base: Option<(String, i64)>,
    spans: Vec<span::Model>,
}

impl Prefix {
    async fn prepare(
        db: &impl ConnectionTrait,
        workspace: &str,
        owner: &str,
        id: &str,
        kind: i64,
        entries: &[String],
        targets: &[String],
        imports: &[(u64, PreparedFrozenImport)],
    ) -> Result<Self> {
        let mut plan = Self {
            kind,
            count: 0,
            base: None,
            spans: Vec::new(),
        };
        if entries.is_empty() {
            return Ok(plan);
        }
        let Some(base) = crate::frozen_storage::candidate(db, workspace, owner, id, kind).await?
        else {
            return Ok(plan);
        };
        let revision = crate::frozen_copy::span_revision(db, &base, kind).await?;
        'pages: while plan.count < entries.len() {
            let rows =
                crate::frozen_storage::rows(db, &base, kind, i64::try_from(plan.count)?).await?;
            if rows.is_empty() {
                break;
            }
            for (_, stored) in rows {
                if entries.get(plan.count) != Some(&stored) {
                    break 'pages;
                }
                if kind == 1 {
                    let ordinal = usize::try_from(imports[plan.count].0)?;
                    let target = targets
                        .get(ordinal)
                        .ok_or_else(|| anyhow::anyhow!("import target missing"))?;
                    use crate::frozen_views::message;
                    let exact =
                        message::Entity::find_by_id((base.clone(), i64::try_from(ordinal)?))
                            .select_only()
                            .column(message::Column::Ordinal)
                            .filter(message::Column::Bytes.eq(i64::try_from(target.len())?))
                            .filter(message::Column::ReferenceJson.eq(target))
                            .into_tuple::<i64>()
                            .one(db)
                            .await?;
                    if exact.is_none() {
                        break 'pages;
                    }
                }
                plan.count += 1;
                if plan.count == entries.len() {
                    break 'pages;
                }
            }
        }
        if plan.count == 0 {
            return Ok(plan);
        }
        let mut end = i64::try_from(plan.count)?;
        plan.spans = span::Entity::find()
            .filter(span::Column::ManifestId.eq(&base))
            .filter(span::Column::Kind.eq(kind))
            .filter(span::Column::Start.lt(end))
            .order_by_asc(span::Column::Start)
            .limit(SOURCE_PAGE_ROWS)
            .all(db)
            .await?;
        if plan.spans.len() as u64 == SOURCE_PAGE_ROWS {
            // Limit the number of ranges attached to a new header. Copy the
            // remaining references into its own suffix, in the same transaction.
            plan.spans.truncate(SOURCE_PAGE_ROWS as usize - 1);
            end = plan.spans.last().expect("nonempty prefix").end.min(end);
            plan.count = usize::try_from(end)?;
        }
        let mut next = 0;
        for s in &mut plan.spans {
            ensure!(
                s.start == next && s.end > next && !s.source_manifest.is_empty(),
                "invalid frozen prefix range"
            );
            s.end = s.end.min(end);
            next = s.end;
        }
        ensure!(next == end, "incomplete frozen prefix");
        plan.base = Some((base, revision));
        Ok(plan)
    }

    async fn current(
        &self,
        tx: &impl ConnectionTrait,
        workspace: &str,
        owner: &str,
    ) -> Result<bool> {
        let Some((id, revision)) = &self.base else {
            return Ok(true);
        };
        let header = history::Entity::find_by_id(id)
            .filter(history::Column::WorkspaceId.eq(workspace))
            .filter(history::Column::OwnerThread.eq(owner))
            .filter(history::Column::Ready.eq(1_i64))
            .filter(history::Column::Expired.eq(0_i64))
            .one(tx)
            .await?;
        let Some(header) = header else {
            return Ok(false);
        };
        crate::frozen::logical_bounds(&header)?;
        let state = crate::frozen::find_layout(id.clone(), self.kind)
            .filter(layout::Column::Active.eq(1_i64))
            .filter(layout::Column::Failed.eq(0_i64))
            .filter(layout::Column::Pending.eq(0_i64))
            .one(tx)
            .await?;
        Ok(state.is_some()
            && crate::frozen_copy::span_revision(tx, id, self.kind).await? == *revision)
    }

    async fn install(&self, tx: &impl ConnectionTrait, id: &str, count: usize) -> Result<()> {
        let prefix = i64::try_from(self.count)?;
        layout::Entity::insert(layout::ActiveModel {
            manifest_id: Set(id.to_owned()),
            kind: Set(self.kind),
            active: Set(0),
            pending: Set(1),
            candidate: Set(self.base.as_ref().map(|(id, _)| id.clone())),
            compared: Set(prefix),
            copy_to: Set(Some(prefix)),
            copy_next: Set(prefix),
            cleanup_to: Set(0),
            cleanup_next: Set(0),
            failed: Set(0),
            ..Default::default()
        })
        .exec_without_returning(tx)
        .await?;
        let mut spans: Vec<_> = self
            .spans
            .iter()
            .map(|s| span::ActiveModel {
                manifest_id: Set(id.to_owned()),
                kind: Set(self.kind),
                start: Set(s.start),
                end: Set(s.end),
                source_manifest: Set(s.source_manifest.clone()),
                ..Default::default()
            })
            .collect();
        if self.count < count {
            spans.push(span::ActiveModel {
                manifest_id: Set(id.to_owned()),
                kind: Set(self.kind),
                start: Set(prefix),
                end: Set(i64::try_from(count)?),
                source_manifest: Set(id.to_owned()),
                ..Default::default()
            });
        }
        if !spans.is_empty() {
            span::Entity::insert_many(spans)
                .exec_without_returning(tx)
                .await?;
        }
        let revision = crate::frozen_copy::span_revision(tx, id, self.kind).await?;
        layout::Entity::update_many()
            .col_expr(layout::Column::Active, Expr::val(1_i64))
            .col_expr(layout::Column::Pending, Expr::val(0_i64))
            .col_expr(layout::Column::VerifiedSpanRevision, Expr::val(revision))
            .filter(layout::Column::ManifestId.eq(id))
            .filter(layout::Column::Kind.eq(self.kind))
            .exec(tx)
            .await?;
        Ok(())
    }
}

pub(crate) async fn publish(
    store: &CompactionStore,
    workspace: &str,
    owner: &str,
    descriptor: &FrozenHistoryRef,
    messages: &[FrozenMessageRef],
    imports: &[(u64, PreparedFrozenImport)],
    digest: &str,
) -> Result<Option<FrozenReadHold>> {
    let db = &store.connection;
    let id = &descriptor.manifest_id;
    ensure!(
        descriptor.messages == messages.len() as u64,
        "frozen capture message count mismatch"
    );
    if messages.len() > MAX_CAPTURE_PAGES * SOURCE_PAGE_ROWS as usize
        || imports.len() > SOURCE_PAGE_ROWS as usize
    {
        return Ok(None);
    }
    // Bound temporary storage too. Stop encoding as soon as the resumable
    // writer is required, even if many individual values are near the limit.
    let mut remaining = MAX_CAPTURE_PAGES * SOURCE_PAGE_BYTES;
    let mut refs = Vec::with_capacity(messages.len());
    for message in messages {
        let json = serde_json::to_string(message)?;
        let Some(rest) = remaining.checked_sub(json.len()) else {
            return Ok(None);
        };
        remaining = rest;
        refs.push(json);
    }
    let mut proofs = Vec::with_capacity(imports.len());
    for (ordinal, proof) in imports {
        let json = serde_json::to_string(&proof.record_at(*ordinal))?;
        let Some(rest) = remaining.checked_sub(json.len()) else {
            return Ok(None);
        };
        remaining = rest;
        proofs.push(json);
    }
    let verify_messages = storage_pages(0, refs.iter().map(|r| Ok(r.len())), SOURCE_PAGE_BYTES)?;
    let verify_imports = storage_pages(0, proofs.iter().map(|r| Ok(r.len())), SOURCE_PAGE_BYTES)?;
    if verify_messages.len() + verify_imports.len() > MAX_CAPTURE_PAGES {
        return Ok(None);
    }
    let mut identity = Sha256::new();
    for reference in &refs {
        identity.update((reference.len() as u64).to_be_bytes());
        identity.update(reference.as_bytes());
    }
    let mut grants = Sha256::new();
    for grant in &proofs {
        grants.update((grant.len() as u64).to_le_bytes());
        grants.update(grant.as_bytes());
    }
    ensure!(
        hex::encode(identity.finalize()) == descriptor.identity_sha256
            && hex::encode(grants.finalize()) == digest,
        "frozen publication digest mismatch"
    );
    let msg = Prefix::prepare(db, workspace, owner, id, 0, &refs, &refs, imports).await?;
    let message_pages = storage_pages(
        msg.count,
        refs[msg.count..]
            .iter()
            .map(|reference| Ok(reference.len())),
        SOURCE_PAGE_BYTES,
    )?;
    let proof = Prefix::prepare(db, workspace, owner, id, 1, &proofs, &refs, imports).await?;
    let proof_pages = storage_pages(
        0,
        imports.iter().map(|(ordinal, proof)| {
            let target = messages
                .get(usize::try_from(*ordinal)?)
                .ok_or_else(|| anyhow::anyhow!("import target missing"))?;
            proof.estimated_write_bytes(target)
        }),
        crate::accepted_import::FROZEN_IMPORT_PAGE_BYTES,
    )?;
    if proof_pages.len() > 1 {
        return Ok(None);
    }
    let batch = prepare_import_batch(store, workspace, owner, id, 0, imports, Some(&refs)).await?;
    let mut guards = Vec::new();
    let mut data = Vec::new();
    for (index, message) in messages.iter().enumerate() {
        message.validate()?;
        if message.tool_name.as_deref() == Some("html_preview") {
            let sources = message
                .replay_source
                .as_ref()
                .map(std::slice::from_ref)
                .unwrap_or(&message.sources);
            let statement = crate::source_revision::compaction_sources_current_statement(
                serde_json::to_string(sources)?,
                workspace,
                &message.source_thread,
            );
            guards.push((statement, i64::try_from(sources.len())?));
        }
        if index < msg.count {
            continue;
        }
        data.push(data::ActiveModel {
            manifest_id: Set(id.clone()),
            ordinal: Set(i64::try_from(index)?),
            reference_json: Set(refs[index].clone()),
            bytes: Set(i64::try_from(refs[index].len())?),
        });
    }
    let bases: std::collections::BTreeSet<_> = [&msg, &proof]
        .into_iter()
        .filter_map(|p| p.base.as_ref().map(|(id, _)| id.clone()))
        .collect();
    let frozen_change = db.work_signal("maintenance.frozen").changing();
    let changes = [
        db.work_signal("maintenance.html").changing(),
        db.work_signal("maintenance.portable").changing(),
    ];
    let result = store
        .retry_write_on_conflict(|| async {
            let tx = db.begin().await?;
            if !bases.is_empty() {
                history::Entity::find()
                    .select_only()
                    .column(history::Column::Id)
                    .filter(history::Column::Id.is_in(bases.iter().cloned()))
                    .order_by_asc(history::Column::Id)
                    .lock(LockType::NoKeyUpdate)
                    .into_tuple::<String>()
                    .all(&tx)
                    .await?;
            }
            if !msg.current(&tx, workspace, owner).await?
                || !proof.current(&tx, workspace, owner).await?
            {
                return Err(crate::HistoryPreparationChanged(
                    "shared frozen prefix changed before publication",
                )
                .into());
            }
            if history::Entity::find_by_id(id).one(&tx).await?.is_some() {
                tx.rollback().await?;
                return Ok(None);
            }
            crate::frozen_capture::compaction_begin_frozen_history_with_imports(
                &tx,
                workspace,
                owner,
                descriptor,
                imports.len() as u64,
                digest,
            )
            .await?;
            for (statement, expected) in &guards {
                let row = tx
                    .query_one_raw(statement.clone())
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("missing preview source fence"))?;
                ensure!(
                    row.try_get::<i64>("", "matched")? == *expected,
                    "HTML preview source changed during capture; prepare history again"
                );
            }
            msg.install(&tx, id, refs.len()).await?;
            proof.install(&tx, id, imports.len()).await?;
            for page in &message_pages {
                let rows = &data[page.start - msg.count..page.end - msg.count];
                data::Entity::insert_many(rows.iter().cloned())
                    .exec_without_returning(&tx)
                    .await?;
            }
            history::Entity::update_many()
                .col_expr(
                    history::Column::NextOrdinal,
                    Expr::val(i64::try_from(refs.len())?),
                )
                .filter(history::Column::Id.eq(id))
                .exec(&tx)
                .await?;
            if !batch.is_empty() {
                write_import_batch(
                    &tx,
                    workspace,
                    owner,
                    id,
                    0,
                    &batch,
                    Some(proof.count),
                    None,
                )
                .await?;
            }
            // Activation and progress updates advance the consumer generations. Certify the
            // final, transaction-local ranges only after both tails are complete.
            for kind in [0_i64, 1] {
                let revision = crate::frozen_copy::span_revision(&tx, id, kind).await?;
                layout::Entity::update_many()
                    .col_expr(layout::Column::VerifiedSpanRevision, Expr::val(revision))
                    .filter(layout::Column::ManifestId.eq(id))
                    .filter(layout::Column::Kind.eq(kind))
                    .exec(&tx)
                    .await?;
            }
            let written = history::Entity::update_many()
                .col_expr(history::Column::Ready, Expr::val(1_i64))
                .col_expr(history::Column::StorageRegistered, Expr::val(1_i64))
                .filter(history::Column::Id.eq(id))
                .filter(history::Column::WorkspaceId.eq(workspace))
                .filter(history::Column::OwnerThread.eq(owner))
                .filter(history::Column::IdentitySha256.eq(&descriptor.identity_sha256))
                .filter(history::Column::MessageCount.eq(i64::try_from(messages.len())?))
                .filter(history::Column::ImportCount.eq(i64::try_from(imports.len())?))
                .filter(history::Column::ImportsSha256.eq(digest))
                .filter(history::Column::Ready.eq(0_i64))
                .filter(history::Column::Expired.eq(0_i64))
                .filter(history::Column::NextOrdinal.eq(i64::try_from(messages.len())?))
                .filter(history::Column::NextImport.eq(i64::try_from(imports.len())?))
                .exec(&tx)
                .await?;
            ensure!(
                written.rows_affected == 1,
                "incomplete atomic frozen capture"
            );
            crate::frozen_lifetime::exact_header(&tx, workspace, descriptor).await?;
            // Verify exact output through both logical views in the same transaction,
            // including the shared prefix. No source body or prompt text is read.
            use crate::frozen_views::{import as vi, message as vm};
            for page in &verify_messages {
                let rows = vm::Entity::find()
                    .filter(vm::Column::ManifestId.eq(id))
                    .filter(vm::Column::Ordinal.gte(i64::try_from(page.start)?))
                    .filter(vm::Column::Ordinal.lt(i64::try_from(page.end)?))
                    .order_by_asc(vm::Column::Ordinal)
                    .all(&tx)
                    .await?;
                ensure!(rows.len() == page.len(), "short frozen page");
                for (n, r) in rows.iter().enumerate() {
                    let ix = page.start + n;
                    ensure!(
                        r.ordinal == i64::try_from(ix)?
                            && r.reference_json == refs[ix]
                            && r.bytes == i64::try_from(refs[ix].len())?,
                        "logical frozen row mismatch"
                    );
                }
            }
            for page in &verify_imports {
                let rows = vi::Entity::find()
                    .filter(vi::Column::ManifestId.eq(id))
                    .filter(vi::Column::Ordinal.gte(i64::try_from(page.start)?))
                    .filter(vi::Column::Ordinal.lt(i64::try_from(page.end)?))
                    .order_by_asc(vi::Column::Ordinal)
                    .all(&tx)
                    .await?;
                ensure!(rows.len() == page.len(), "short import page");
                for (n, r) in rows.iter().enumerate() {
                    let ix = page.start + n;
                    let (ordinal, prepared) = &imports[ix];
                    // Archival previews render a different source. Persisted
                    // columns always identify the originally accepted grant.
                    let original = prepared.original_source();
                    ensure!(
                        r.ordinal == i64::try_from(ix)?
                            && r.proof_json == proofs[ix]
                            && r.bytes == i64::try_from(proofs[ix].len())?
                            && r.message_ordinal == i64::try_from(*ordinal)?
                            && r.source_scope == original.scope
                            && r.source_id == original.id
                            && r.source_version == original.version
                            && r.source_thread == prepared.source_thread(),
                        "logical import row mismatch"
                    );
                }
            }
            let hold = FrozenReadHold::register(&store.frozen_readers, id);
            tx.commit().await?;
            Ok(Some(hold))
        })
        .await?;
    if result.is_some() {
        let keys: Vec<_> = bases
            .iter()
            .chain(std::iter::once(id))
            .map(|id| format!("m:{id}"))
            .collect();
        frozen_change.completed_keys(&keys);
    } else {
        frozen_change.completed(false);
    }
    for change in changes {
        change.completed(result.is_some());
    }
    Ok(result)
}
