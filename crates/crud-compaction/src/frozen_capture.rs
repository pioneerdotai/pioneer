//! Frozen-history manifests are populated in bounded restart-safe quanta. An
//! incomplete manifest cannot be referenced by a started execution snapshot.
use crate::frozen::{LayoutScan, logical_bounds};
use crate::frozen_copy::span_revision;
use crate::frozen_storage::append_source;
use crate::frozen_views::message as compaction_frozen_message;
use crate::source_revision::compaction_sources_current_statement;
use crate::{SOURCE_PAGE_BYTES, SOURCE_PAGE_ROWS};
use anyhow::{Result, ensure};
use pioneer_compaction::frozen::{FrozenHistoryRef, FrozenMessageRef};
use pioneer_entity::{
    compaction_frozen_history, compaction_frozen_layout as layout, compaction_frozen_message_data,
    thread,
};
use sea_orm::sea_query::{Expr, ExprTrait, LockType, OnConflict, Query};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect};
use sea_orm::{ConnectionTrait, TransactionSession, TransactionTrait};

pub async fn compaction_begin_frozen_history_with_imports<C: ConnectionTrait>(
    db: &C,
    workspace: &str,
    owner_thread: &str,
    descriptor: &FrozenHistoryRef,
    imports: u64,
    imports_sha256: &str,
) -> Result<()> {
    ensure!(
        descriptor.format == 1
            && !descriptor.manifest_id.is_empty()
            && descriptor.identity_sha256.len() == 64
            && descriptor
                .identity_sha256
                .bytes()
                .all(|c| c.is_ascii_hexdigit()),
        "invalid frozen history descriptor"
    );
    ensure!(
        imports_sha256.len() == 64 && imports_sha256.bytes().all(|c| c.is_ascii_hexdigit()),
        "invalid import digest"
    );
    let messages = i64::try_from(descriptor.messages)?;
    db.execute(
        &Query::insert()
            .into_table(compaction_frozen_history::Entity)
            .columns([
                compaction_frozen_history::Column::Id,
                compaction_frozen_history::Column::WorkspaceId,
                compaction_frozen_history::Column::OwnerThread,
                compaction_frozen_history::Column::IdentitySha256,
                compaction_frozen_history::Column::MessageCount,
                compaction_frozen_history::Column::ImportCount,
                compaction_frozen_history::Column::ImportsSha256,
            ])
            .select_from(
                thread::Entity::find()
                    .select_only()
                    .expr(Expr::Value(descriptor.manifest_id.clone().into()))
                    .expr(Expr::Value(workspace.into()))
                    .expr(Expr::Value(owner_thread.into()))
                    .expr(Expr::Value(descriptor.identity_sha256.clone().into()))
                    .expr(Expr::Value(messages.into()))
                    .expr(Expr::Value(i64::try_from(imports)?.into()))
                    .expr(Expr::Value(imports_sha256.into()))
                    .filter(
                        thread::Column::Id
                            .eq(owner_thread)
                            .and(thread::Column::WorkspaceId.eq(workspace)),
                    )
                    .into_query(),
            )?
            .on_conflict(OnConflict::columns(["id"]).do_nothing().to_owned())
            .to_owned(),
    )
    .await?;
    let row = compaction_frozen_history::Entity::find_by_id(descriptor.manifest_id.clone())
        .filter(compaction_frozen_history::Column::WorkspaceId.eq(workspace))
        .filter(compaction_frozen_history::Column::OwnerThread.eq(owner_thread))
        .one(db)
        .await?
        .ok_or_else(|| anyhow::anyhow!("frozen history scope is unavailable"))?;
    logical_bounds(&row)?;
    ensure!(
        row.identity_sha256 == descriptor.identity_sha256
            && row.message_count == messages
            && row.import_count == i64::try_from(imports)?
            && row.imports_sha256 == imports_sha256,
        "frozen history identity collision"
    );
    Ok(())
}

/// The prepared JSON contains typed references and hashes only. Before DB
/// admission it is validated and bounded; the transaction revalidates the
/// manifest owner/readiness and exact existing bytes on an idempotent retry.
pub async fn compaction_append_frozen_history(
    db: &(impl ConnectionTrait + TransactionTrait),
    workspace: &str,
    owner_thread: &str,
    manifest: &str,
    start: u64,
    messages: &[FrozenMessageRef],
) -> Result<()> {
    ensure!(
        messages.len() as u64 <= SOURCE_PAGE_ROWS,
        "frozen history batch row limit"
    );
    let mut batch = Vec::new();
    let mut total = 0;
    for (index, message) in messages.iter().enumerate() {
        message.validate()?;
        let json = serde_json::to_string(message)?;
        total += json.len();
        ensure!(
            total <= SOURCE_PAGE_BYTES,
            "frozen history batch byte limit"
        );
        batch.push((
            i64::try_from(
                start
                    .checked_add(index as u64)
                    .ok_or_else(|| anyhow::anyhow!("frozen ordinal overflow"))?,
            )?,
            json,
        ));
    }
    let mut preview_guards = Vec::new();
    for message in messages
        .iter()
        .filter(|m| m.tool_name.as_deref() == Some("html_preview"))
    {
        let sources = message
            .replay_source
            .as_ref()
            .map(std::slice::from_ref)
            .unwrap_or(&message.sources);
        let payload = serde_json::to_string(sources)?;
        ensure!(
            payload.len() <= SOURCE_PAGE_BYTES,
            "preview capture source bound"
        );
        preview_guards.push((
            compaction_sources_current_statement(payload, workspace, &message.source_thread),
            sources.len() as i64,
        ));
    }
    let packed = if batch.len() > 1 {
        Some(serde_json::to_string(
            &batch.iter().map(|x| x.1.as_str()).collect::<Vec<_>>(),
        )?)
    } else {
        None
    };
    let tx = db.begin().await?;
    let row = compaction_frozen_history::Entity::find_by_id(manifest)
        .filter(compaction_frozen_history::Column::WorkspaceId.eq(workspace))
        .filter(compaction_frozen_history::Column::OwnerThread.eq(owner_thread))
        .lock(LockType::NoKeyUpdate)
        .one(&tx)
        .await?
        .ok_or_else(|| anyhow::anyhow!("frozen history owner is unavailable"))?;
    logical_bounds(&row)?;
    // Revalidate already serialized bounded statements; source serialization
    // happens before writer admission, alongside reference preparation above.
    for (query, count) in &preview_guards {
        let row = tx
            .query_one_raw(query.clone())
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing preview source fence"))?;
        ensure!(
            row.try_get::<i64>("", "matched")? == *count,
            "HTML preview source changed during capture; prepare history again"
        );
    }
    let ready = row.ready == 1;
    let count = row.message_count;
    let next = row.next_ordinal;
    let start = i64::try_from(start)?;
    let end = start
        .checked_add(i64::try_from(batch.len())?)
        .ok_or_else(|| anyhow::anyhow!("frozen ordinal overflow"))?;
    ensure!(
        start <= next && end <= count && (start == next || end <= next),
        "frozen history append is not sequential or an exact retry"
    );
    if !ready && start == next && !batch.is_empty() {
        let local = packed.is_some()
            && crate::frozen_storage::reserve_local_tail(&tx, manifest, 0, start, end).await?;
        let mut rows = Vec::with_capacity(batch.len());
        for (ordinal, json) in &batch {
            let source = if local {
                manifest.to_owned()
            } else {
                append_source(&tx, manifest, 0, *ordinal).await?
            };
            let row = compaction_frozen_message_data::ActiveModel {
                manifest_id: sea_orm::Set(source),
                ordinal: sea_orm::Set(*ordinal),
                reference_json: sea_orm::Set(json.clone()),
                bytes: sea_orm::Set(json.len() as i64),
            };
            if local {
                rows.push(row);
            } else {
                // The next reservation may depend on this physical ordinal.
                compaction_frozen_message_data::Entity::insert(row)
                    .on_conflict(
                        OnConflict::columns([
                            compaction_frozen_message_data::Column::ManifestId,
                            compaction_frozen_message_data::Column::Ordinal,
                        ])
                        .do_nothing()
                        .to_owned(),
                    )
                    .exec_without_returning(&tx)
                    .await?;
            }
        }
        if !rows.is_empty() {
            compaction_frozen_message_data::Entity::insert_many(rows)
                .exec_without_returning(&tx)
                .await?;
        }
    }
    if start == next && !ready {
        compaction_frozen_history::Entity::update_many()
            .col_expr(
                compaction_frozen_history::Column::NextOrdinal,
                Expr::Value(end.into()),
            )
            .filter(
                Expr::col(compaction_frozen_history::Column::Id)
                    .eq(Expr::Value(manifest.into()))
                    .and(
                        Expr::col(compaction_frozen_history::Column::NextOrdinal)
                            .eq(Expr::Value(next.into())),
                    )
                    .and(Expr::col(compaction_frozen_history::Column::Ready).eq(Expr::val(0_i64))),
            )
            .exec(&tx)
            .await?;
    }
    if let Some(values) = packed.as_deref() {
        crate::frozen_storage::verify_frozen_batch(&tx, manifest, 0, start, batch.len(), values)
            .await?;
    } else {
        for (ordinal, json) in &batch {
            let matches =
                compaction_frozen_message::Entity::find_by_id((manifest.to_owned(), *ordinal))
                    .select_only()
                    .column(compaction_frozen_message::Column::Ordinal)
                    .filter(compaction_frozen_message::Column::ReferenceJson.eq(json.clone()))
                    .filter(compaction_frozen_message::Column::Bytes.eq(i64::try_from(json.len())?))
                    .into_tuple::<i64>()
                    .one(&tx)
                    .await?
                    .is_some();
            ensure!(matches, "frozen history retry changed an immutable entry");
        }
    }
    tx.commit().await?;
    Ok(())
}

pub struct ReadyLayoutCheck {
    header: compaction_frozen_history::Model,
    revisions: [i64; 2],
    layouts: Vec<layout::Model>,
}

impl ReadyLayoutCheck {
    pub async fn prepare(db: &impl ConnectionTrait, manifest: &str) -> Result<Option<Self>> {
        let Some(header) = compaction_frozen_history::Entity::find_by_id(manifest)
            .filter(compaction_frozen_history::Column::Ready.eq(0_i64))
            .one(db)
            .await?
        else {
            return Ok(None);
        };
        logical_bounds(&header)?;
        let revisions = [
            span_revision(db, manifest, 0).await?,
            span_revision(db, manifest, 1).await?,
        ];
        let layouts = layout::Entity::find()
            .filter(layout::Column::ManifestId.eq(manifest))
            .order_by_asc(layout::Column::Kind)
            .all(db)
            .await?;
        let mut scan = LayoutScan::new(header.clone(), 0, 2)?;
        while !scan.done() {
            scan.step(db).await?;
        }
        Ok(Some(Self {
            header,
            revisions,
            layouts,
        }))
    }

    async fn stamp<C: ConnectionTrait>(&self, db: &C) -> Result<()> {
        let manifest = &self.header.id;
        let ids = std::iter::once(manifest.as_str()).chain(
            self.layouts
                .iter()
                .filter_map(|state| state.candidate.as_deref()),
        );
        let headers = compaction_frozen_history::Entity::find()
            .filter(compaction_frozen_history::Column::Id.is_in(ids))
            .order_by_asc(compaction_frozen_history::Column::Id)
            .lock(LockType::NoKeyUpdate)
            .all(db)
            .await?;
        let current = headers
            .iter()
            .find(|header| &header.id == manifest)
            .ok_or_else(|| anyhow::anyhow!("frozen publication header disappeared"))?;
        if current.ready == 1 {
            return Ok(());
        }
        ensure!(
            current == &self.header,
            "frozen header changed before publication"
        );
        let layouts = layout::Entity::find()
            .filter(layout::Column::ManifestId.eq(manifest))
            .order_by_asc(layout::Column::Kind)
            .all(db)
            .await?;
        ensure!(
            layouts == self.layouts,
            "frozen layouts changed before publication"
        );
        for (kind, expected) in self.revisions.into_iter().enumerate() {
            let kind = i64::try_from(kind)?;
            ensure!(
                span_revision(db, manifest, kind).await? == expected,
                "frozen span revision changed before publication"
            );
            layout::Entity::update_many()
                .col_expr(layout::Column::VerifiedSpanRevision, Expr::val(expected))
                .filter(layout::Column::ManifestId.eq(manifest))
                .filter(layout::Column::Kind.eq(kind))
                .filter(layout::Column::Active.eq(1_i64))
                .exec(db)
                .await?;
        }
        Ok(())
    }
}

/// Publish with the header and span generations checked before the bounded scan.
pub async fn compaction_finish_frozen_history<C: ConnectionTrait>(
    db: &C,
    workspace: &str,
    owner_thread: &str,
    descriptor: &FrozenHistoryRef,
    layout_check: Option<&ReadyLayoutCheck>,
) -> Result<bool> {
    if let Some(check) = layout_check {
        ensure!(
            check.header.id == descriptor.manifest_id,
            "frozen layout check scope mismatch"
        );
        check.stamp(db).await?;
    }
    Ok(compaction_frozen_history::Entity::update_many()
        .col_expr(compaction_frozen_history::Column::Ready, Expr::val(1_i64))
        .filter(compaction_frozen_history::Column::Expired.eq(0_i64))
        .filter(compaction_frozen_history::Column::Ready.gte(i64::from(layout_check.is_none())))
        .filter(compaction_frozen_history::Column::MessageCount.gte(0))
        .filter(compaction_frozen_history::Column::ImportCount.gte(0))
        .filter(
            Expr::col(compaction_frozen_history::Column::Id)
                .eq(Expr::Value(descriptor.manifest_id.clone().into()))
                .and(
                    Expr::col(compaction_frozen_history::Column::WorkspaceId)
                        .eq(Expr::Value(workspace.into())),
                )
                .and(
                    Expr::col(compaction_frozen_history::Column::OwnerThread)
                        .eq(Expr::Value(owner_thread.into())),
                )
                .and(
                    Expr::col(compaction_frozen_history::Column::IdentitySha256)
                        .eq(Expr::Value(descriptor.identity_sha256.clone().into())),
                )
                .and(
                    Expr::col(compaction_frozen_history::Column::MessageCount)
                        .eq(Expr::Value(i64::try_from(descriptor.messages)?.into())),
                )
                .and(
                    Expr::col(compaction_frozen_history::Column::MessageCount)
                        .eq(Expr::col(compaction_frozen_history::Column::NextOrdinal)),
                )
                .and(
                    Expr::col(compaction_frozen_history::Column::ImportCount)
                        .eq(Expr::col(compaction_frozen_history::Column::NextImport)),
                ),
        )
        .exec(db)
        .await?
        .rows_affected
        == 1)
}

pub async fn compaction_frozen_history_owner<C: ConnectionTrait>(
    db: &C,
    workspace: &str,
    descriptor: &FrozenHistoryRef,
) -> Result<Option<String>> {
    use pioneer_entity::compaction_frozen_history as history;
    use sea_orm::{ColumnTrait, EntityTrait, QueryFilter};
    ensure!(descriptor.format == 1, "unsupported frozen history format");
    let row = history::Entity::find_by_id(&descriptor.manifest_id)
        .filter(history::Column::WorkspaceId.eq(workspace))
        .one(db)
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    logical_bounds(&row)?;
    if row.ready == 0 {
        return Ok(None);
    }
    ensure!(
        row.ready == 1
            && row.identity_sha256 == descriptor.identity_sha256
            && row.message_count == i64::try_from(descriptor.messages)?,
        "frozen history identity mismatch"
    );
    Ok(Some(row.owner_thread))
}

pub async fn compaction_frozen_history_page<C: ConnectionTrait>(
    db: &C,
    workspace: &str,
    owner_thread: &str,
    manifest: &str,
    start: u64,
) -> Result<Vec<FrozenMessageRef>> {
    let mut complete_count = None;
    if let Some(h) = compaction_frozen_history::Entity::find_by_id(manifest)
        .filter(compaction_frozen_history::Column::WorkspaceId.eq(workspace))
        .filter(compaction_frozen_history::Column::OwnerThread.eq(owner_thread))
        .one(db)
        .await?
    {
        logical_bounds(&h)?;
        if let Some(layout) = crate::frozen::find_layout(manifest.to_owned(), 0_i64)
            .one(db)
            .await?
        {
            ensure!(layout.failed == 0, "invalid frozen layout state");
        }
        if h.ready == 1 {
            complete_count = Some(h.message_count);
        }
    }
    let start_ordinal = i64::try_from(start)?;
    // Fetch bounded sizes first, release the reader, then choose a byte-bounded page.
    let scoped = compaction_frozen_message::Entity::find()
        .inner_join(compaction_frozen_history::Entity)
        .filter(compaction_frozen_history::Column::Id.eq(manifest))
        .filter(compaction_frozen_history::Column::WorkspaceId.eq(workspace))
        .filter(compaction_frozen_history::Column::OwnerThread.eq(owner_thread))
        .filter(compaction_frozen_history::Column::Ready.eq(1_i64))
        .filter(compaction_frozen_message::Column::Ordinal.gte(i64::try_from(start)?));
    let rows = scoped
        .clone()
        .select_only()
        .column(compaction_frozen_message::Column::Ordinal)
        .column(compaction_frozen_message::Column::Bytes)
        .order_by_asc(compaction_frozen_message::Column::Ordinal)
        .limit(SOURCE_PAGE_ROWS)
        .into_tuple::<(i64, i64)>()
        .all(db)
        .await?;
    let mut end = i64::try_from(start)?;
    let mut bytes = 0_i64;
    for (ordinal, size) in rows {
        ensure!(
            (0..=SOURCE_PAGE_BYTES as i64).contains(&size),
            "invalid frozen reference size"
        );
        if bytes + size > SOURCE_PAGE_BYTES as i64 {
            break;
        }
        ensure!(ordinal == end, "frozen history ordinal gap");
        bytes += size;
        end += 1;
    }
    ensure!(
        complete_count.is_none_or(|count| start_ordinal >= count || end > start_ordinal),
        "frozen history page missing before declared count"
    );
    let rows = scoped
        .select_only()
        .column(compaction_frozen_message::Column::ReferenceJson)
        .filter(compaction_frozen_message::Column::Ordinal.lt(end))
        .filter(Expr::cust("octet_length(compaction_frozen_message.reference_json)=compaction_frozen_message.bytes AND compaction_frozen_message.bytes BETWEEN 0 AND 262144"))
        .order_by_asc(compaction_frozen_message::Column::Ordinal)
        .into_tuple::<String>()
        .all(db)
        .await?;
    ensure!(
        rows.len() == usize::try_from(end - start_ordinal)?,
        "frozen history bounded readback incomplete"
    );
    let mut result = Vec::new();
    for json in rows {
        let message: FrozenMessageRef = serde_json::from_str(&json)?;
        message.validate()?;
        result.push(message);
    }
    Ok(result)
}

use sea_orm::QueryTrait;

pub async fn mark_storage_registered(db: &impl ConnectionTrait, manifest: &str) -> Result<()> {
    use pioneer_entity::compaction_frozen_layout as layout;
    use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QuerySelect, QueryTrait};
    let registered = |kind| {
        sea_orm::sea_query::Expr::exists(
            layout::Entity::find()
                .select_only()
                .column(layout::Column::ManifestId)
                .filter(layout::Column::ManifestId.eq(manifest))
                .filter(layout::Column::Kind.eq(kind))
                .into_query(),
        )
    };
    pioneer_entity::compaction_frozen_history::Entity::update_many()
        .col_expr(
            pioneer_entity::compaction_frozen_history::Column::StorageRegistered,
            sea_orm::sea_query::Expr::val(1_i64),
        )
        .filter(pioneer_entity::compaction_frozen_history::Column::Id.eq(manifest))
        .filter(registered(0))
        .filter(registered(1))
        .exec(db)
        .await?;
    Ok(())
}
