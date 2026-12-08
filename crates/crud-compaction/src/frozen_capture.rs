//! Frozen-history manifests are populated in bounded restart-safe quanta. An
//! incomplete manifest cannot be referenced by a started execution snapshot.
use crate::frozen::{LayoutScan, logical_bounds};
use crate::frozen_copy::span_revision;
use crate::frozen_storage::append_source;
use crate::frozen_views::message as compaction_frozen_message;
use crate::source_revision::compaction_sources_current_statement;
use crate::{SOURCE_PAGE_BYTES, SOURCE_PAGE_ROWS};
use std::collections::BTreeSet;

use anyhow::{Result, ensure};
use pioneer_compaction::frozen::{FrozenHistoryRef, FrozenMessageRef};
use pioneer_entity::{
    compaction_frozen_history, compaction_frozen_layout as layout, compaction_frozen_message_data,
    compaction_frozen_sweep_consumer as consumer, thread,
};
use sea_orm::sea_query::{Alias, Expr, ExprTrait, LockType, OnConflict, Query};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, QueryTrait};
use sea_orm::{ConnectionTrait, TransactionSession, TransactionTrait};
use sha2::{Digest, Sha256};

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
    for (ordinal, json) in &batch {
        ensure!(
            *ordinal < count,
            "frozen history ordinal exceeds declared count"
        );
        if !ready && *ordinal >= next {
            let source = append_source(&tx, manifest, 0, *ordinal).await?;
            compaction_frozen_message_data::Entity::insert(
                compaction_frozen_message_data::ActiveModel {
                    manifest_id: sea_orm::Set(source),
                    ordinal: sea_orm::Set(*ordinal),
                    reference_json: sea_orm::Set((json.clone()).to_owned()),
                    bytes: sea_orm::Set(json.len() as i64),
                },
            )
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
    tx.commit().await?;
    Ok(())
}

pub struct ReadyLayoutCheck {
    header: compaction_frozen_history::Model,
    revisions: [i64; 2],
    layouts: Vec<layout::Model>,
    source_threads: Option<(String, i64)>,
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
            source_threads: None,
        }))
    }

    pub(crate) async fn certify_source_threads(
        &mut self,
        db: &impl ConnectionTrait,
        workspace: &str,
        owner: &str,
        descriptor: &FrozenHistoryRef,
    ) -> Result<()> {
        ensure!(
            self.header.id == descriptor.manifest_id
                && self.header.workspace_id == workspace
                && self.header.owner_thread == owner
                && self.header.identity_sha256 == descriptor.identity_sha256
                && self.header.message_count == i64::try_from(descriptor.messages)?,
            "frozen source projection identity mismatch"
        );
        if self.header.message_count > SOURCE_PAGE_ROWS as i64
            || self.header.storage_registered != 1
            || !self
                .layouts
                .iter()
                .any(|layout| layout.kind == 0 && layout.active == 1)
        {
            return Ok(());
        }
        let manifest = &descriptor.manifest_id;
        if foreign_message_span(manifest)
            .into_tuple::<String>()
            .one(db)
            .await?
            .is_some()
        {
            return Ok(());
        }
        let Some(content_revision) = physical_content_revision(manifest)
            .into_tuple::<i64>()
            .one(db)
            .await?
        else {
            return Ok(());
        };
        let page = crate::frozen_storage::rows(db, manifest, 0, 0).await?;
        if page.len() as i64 != self.header.message_count {
            // Only a single bounded page is eligible for certification.
            return Ok(());
        }
        let mut threads = BTreeSet::from([owner.to_owned()]);
        let mut digest = Sha256::new();
        let mut scope_bytes = owner.len();
        for (index, (position, json)) in page.into_iter().enumerate() {
            ensure!(
                position == index as i64,
                "frozen source projection count mismatch"
            );
            let reference: FrozenMessageRef = serde_json::from_str(&json)?;
            reference.validate()?;
            reference.update_manifest_digest(&mut digest)?;
            for thread in std::iter::once(reference.source_thread).chain(reference.context_thread) {
                let bytes = thread.len();
                if threads.insert(thread) {
                    scope_bytes += bytes;
                }
            }
            if threads.len() > MAX_VERIFIED_THREADS || scope_bytes > MAX_VERIFIED_THREADS_BYTES {
                return Ok(());
            }
        }
        ensure!(
            hex::encode(digest.finalize()) == descriptor.identity_sha256,
            "frozen history digest mismatch"
        );
        let encoded = serde_json::to_string(&VerifiedSourceThreads {
            descriptor: descriptor.clone(),
            workspace: workspace.to_owned(),
            owner: owner.to_owned(),
            threads,
            content_revision,
        })?;
        // Reserve room for the post-publication layout generation prefix.
        self.source_threads = (encoded.len() + 21 <= MAX_VERIFIED_THREADS_BYTES)
            .then_some((encoded, content_revision));
        Ok(())
    }

    async fn stamp<C: ConnectionTrait>(&self, db: &C) -> Result<bool> {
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
            return Ok(false);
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
        Ok(true)
    }
}

const MAX_VERIFIED_THREADS: usize = 128;
const MAX_VERIFIED_THREADS_BYTES: usize = 16 * 1024;

#[derive(serde::Serialize, serde::Deserialize)]
struct VerifiedSourceThreads {
    descriptor: FrozenHistoryRef,
    workspace: String,
    owner: String,
    threads: BTreeSet<String>,
    content_revision: i64,
}

fn source_layout_generation(manifest: &str) -> Expr {
    let query = consumer::Entity::find()
        .select_only()
        .column(consumer::Column::Revision)
        .filter(consumer::Column::ManifestId.eq(manifest))
        .filter(consumer::Column::Kind.eq(0_i64))
        .into_query();
    Expr::SubQuery(None, Box::new(query.into()))
}

fn foreign_message_span(
    manifest: &str,
) -> sea_orm::Select<pioneer_entity::compaction_frozen_span::Entity> {
    use pioneer_entity::compaction_frozen_span as span;
    span::Entity::find()
        .select_only()
        .column(span::Column::SourceManifest)
        .filter(span::Column::ManifestId.eq(manifest))
        .filter(span::Column::Kind.eq(0_i64))
        .filter(span::Column::SourceManifest.ne(manifest))
}

fn physical_content_revision(
    manifest: &str,
) -> sea_orm::Select<pioneer_entity::compaction_frozen_sweep_work::Entity> {
    use pioneer_entity::compaction_frozen_sweep_work as work;
    work::Entity::find()
        .select_only()
        .column(work::Column::ReferenceContentRevision)
        .filter(work::Column::ManifestId.eq(manifest))
        .filter(work::Column::Kind.eq(0_i64))
}

fn source_content_generation(manifest: &str) -> Expr {
    Expr::SubQuery(
        None,
        Box::new(physical_content_revision(manifest).into_query().into()),
    )
}

/// Called with a live read hold and after the normal layout checks.
pub async fn verified_source_threads(
    db: &impl ConnectionTrait,
    workspace: &str,
    owner: &str,
    descriptor: &FrozenHistoryRef,
) -> Result<Option<BTreeSet<String>>> {
    use compaction_frozen_history::{Column as H, Entity};
    if descriptor.format != 1 || descriptor.messages > SOURCE_PAGE_ROWS {
        return Ok(None);
    }
    let count = i64::try_from(descriptor.messages)?;
    let projection = Expr::col((Entity, H::VerifiedSourceThreads));
    let layout_current = crate::frozen::find_layout(&descriptor.manifest_id, 0)
        .select_only()
        .column(layout::Column::ManifestId)
        .filter(layout::Column::Active.eq(1_i64))
        .filter(layout::Column::Failed.eq(0_i64));
    let encoded = Entity::find_by_id(&descriptor.manifest_id)
        .select_only()
        .column(H::VerifiedSourceThreads)
        .expr_as(
            source_layout_generation(&descriptor.manifest_id),
            "source_layout_generation",
        )
        .expr_as(
            source_content_generation(&descriptor.manifest_id),
            "current_reference_revision",
        )
        .filter(H::WorkspaceId.eq(workspace))
        .filter(H::OwnerThread.eq(owner))
        .filter(H::IdentitySha256.eq(&descriptor.identity_sha256))
        .filter(H::MessageCount.eq(count))
        .filter(H::Ready.eq(1_i64))
        .filter(H::Expired.eq(0_i64))
        .filter(H::StorageRegistered.eq(1_i64))
        .filter(Expr::col(H::MessageCount).eq(Expr::col(H::NextOrdinal)))
        .filter(Expr::col(H::ImportCount).eq(Expr::col(H::NextImport)))
        .filter(
            Expr::expr(sea_orm::sea_query::Func::cust(Alias::new("octet_length")).arg(projection))
                .lte(MAX_VERIFIED_THREADS_BYTES as i64),
        )
        .filter(Expr::exists(layout_current.into_query()))
        .filter(Expr::exists(foreign_message_span(&descriptor.manifest_id).into_query()).not())
        .into_tuple::<(String, Option<i64>, Option<i64>)>()
        .one(db)
        .await?;
    let Some((encoded, Some(current_generation), Some(content_revision))) = encoded else {
        return Ok(None);
    };
    let Some((generation, encoded)) = encoded.split_once(':') else {
        return Ok(None);
    };
    if generation.parse::<i64>().ok() != Some(current_generation) {
        return Ok(None);
    }
    let Ok(projection) = serde_json::from_str::<VerifiedSourceThreads>(&encoded) else {
        return Ok(None);
    };
    if projection.descriptor != *descriptor
        || projection.content_revision != content_revision
        || projection.workspace != workspace
        || projection.owner != owner
        || projection.threads.len() > MAX_VERIFIED_THREADS
        || !projection.threads.contains(owner)
    {
        return Ok(None);
    }
    Ok(Some(projection.threads))
}

/// Publish with the header and span generations checked before the bounded scan.
pub async fn compaction_finish_frozen_history<C: ConnectionTrait>(
    db: &C,
    workspace: &str,
    owner_thread: &str,
    descriptor: &FrozenHistoryRef,
    layout_check: Option<&ReadyLayoutCheck>,
) -> Result<bool> {
    let first_publication = if let Some(check) = layout_check {
        ensure!(
            check.header.id == descriptor.manifest_id,
            "frozen layout check scope mismatch"
        );
        check.stamp(db).await?
    } else {
        false
    };
    let published = compaction_frozen_history::Entity::update_many()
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
        == 1;

    if published
        && first_publication
        && let Some((encoded, content_revision)) =
            layout_check.and_then(|check| check.source_threads.as_ref())
    {
        // The ready update advances the layout generation without changing
        // the verified spans. Record that generation in the proof itself.
        // A later layout repair can stamp its own verification independently.
        let generation = source_layout_generation(&descriptor.manifest_id);
        // The ready update locks the same sweep work row used by physical
        // writers. Publish the proof only if its revision still matches after
        // taking that lock. A later write invalidates the proof on lookup.
        compaction_frozen_history::Entity::update_many()
            .col_expr(
                compaction_frozen_history::Column::VerifiedSourceThreads,
                Expr::expr(sea_orm::sea_query::Func::cust(Alias::new("concat")).args([
                    generation.clone(),
                    Expr::val(":").cast_as("text"),
                    Expr::val(encoded).cast_as("text"),
                ])),
            )
            .filter(compaction_frozen_history::Column::Id.eq(&descriptor.manifest_id))
            .filter(generation.is_not_null())
            .filter(source_content_generation(&descriptor.manifest_id).eq(*content_revision))
            .exec(db)
            .await?;
    }
    Ok(published)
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

pub async fn mark_storage_registered(db: &impl ConnectionTrait, manifest: &str) -> Result<()> {
    use pioneer_entity::compaction_frozen_layout as layout;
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
