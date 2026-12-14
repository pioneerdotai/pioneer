//! Ordered, payload-free size discovery for canonical history batches.

use sea_orm::{ConnectionTrait, DbBackend, DbErr, FromQueryResult, Statement};

#[derive(FromQueryResult)]
pub struct PayloadSize {
    pub ordinal: i64,
    pub bytes: i64,
}

#[derive(FromQueryResult)]
struct PayloadLocation {
    ordinal: Option<i64>,
    payload: Option<String>,
    payload_id: Option<String>,
    original_bytes: Option<i64>,
    original_chars: Option<i64>,
    sha256: Option<Vec<u8>>,
    codec: Option<i16>,
    body: Option<Vec<u8>>,
}

pub enum CapturedSource {
    Inline(String),
    Frame(pioneer_crud_payloads::Frame),
    Portable(pioneer_crud_payloads::storage::CapturedPayload),
}

impl CapturedSource {
    pub fn into_text(self) -> anyhow::Result<String> {
        match self {
            Self::Inline(text) => Ok(text),
            Self::Frame(frame) => frame.decode(pioneer_crud_payloads::BLOCK_BYTES),
            Self::Portable(body) => body.into_text(),
        }
    }
}

fn requested_sources(
    workspace: &str,
    thread: &str,
    sources: &str,
    limit: i64,
    direct: &str,
    portable: &str,
) -> Statement {
    // SeaQuery does not expose WITH ORDINALITY on a set-returning function.
    // Bind values and retain positions across both storage formats.
    Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            "WITH wanted AS MATERIALIZED (
                SELECT w.value->>'scope' AS scope, w.value->>'id' AS id,
                       w.value->>'version' AS version, w.position - 1 AS ordinal
                FROM json_array_elements($1::text::json) WITH ORDINALITY AS w(value, position)
                WHERE w.position <= $4
             ), resolved AS MATERIALIZED (
                SELECT w.ordinal, w.scope AS source_scope, w.id AS source_id, s.turn_id
                FROM wanted w
                JOIN LATERAL (
                    SELECT live.turn_id FROM compaction_live_sources live
                    WHERE live.workspace_id=$2 AND live.thread_id=$3
                      AND live.source_scope=w.scope AND live.source_id=w.id
                      AND live.source_version=w.version
                    LIMIT 1
                ) s ON true
             )
             SELECT r.ordinal, body.*
               FROM resolved r JOIN LATERAL (
                  SELECT {direct} FROM turn_input s
                  WHERE s.id=r.source_id AND s.turn_id=r.turn_id
                    AND r.source_scope='input:'||r.turn_id
                  LIMIT 1
               ) body ON true
             UNION ALL
             SELECT r.ordinal, body.*
               FROM resolved r JOIN LATERAL (
                  SELECT {direct} FROM turn_llm_context s
                  WHERE s.id=r.source_id AND s.turn_id=r.turn_id
                    AND r.source_scope='context:'||r.turn_id
                  LIMIT 1
               ) body ON true
             UNION ALL
             SELECT r.ordinal, body.*
               FROM resolved r JOIN LATERAL (
                  SELECT {portable} FROM turn_event s
                  LEFT JOIN portable_payload_value p ON p.id=s.payload_payload_id
                  WHERE s.id=r.source_id AND s.turn_id=r.turn_id
                    AND r.source_scope='event:'||r.turn_id
                  LIMIT 1
               ) body ON true
             UNION ALL
             SELECT r.ordinal, body.*
               FROM resolved r JOIN LATERAL (
                  SELECT {portable} FROM turn_item s
                  LEFT JOIN portable_payload_value p ON p.id=s.payload_payload_id
                  WHERE s.id=r.source_id AND s.turn_id=r.turn_id
                    AND r.source_scope='item:'||r.turn_id
                  LIMIT 1
               ) body ON true
             ORDER BY ordinal"
        ),
        [
            sources.into(),
            workspace.into(),
            thread.into(),
            limit.into(),
        ],
    )
}

pub async fn sizes(
    db: &impl ConnectionTrait,
    workspace: &str,
    thread: &str,
    sources: &str,
    limit: i64,
) -> Result<Vec<PayloadSize>, DbErr> {
    PayloadSize::find_by_statement(requested_sources(
        workspace,
        thread,
        sources,
        limit,
        "octet_length(s.payload::text)::bigint AS bytes",
        "COALESCE(p.original_bytes, octet_length(s.payload::text)::bigint) AS bytes",
    ))
    .all(db)
    .await
}

/// Capture the selected page in the same read snapshot as its size discovery.
/// Decompression and JSON parsing belong to the caller after snapshot release.
pub async fn capture(
    db: &impl ConnectionTrait,
    workspace: &str,
    thread: &str,
    sources: &str,
    limit: i64,
) -> anyhow::Result<Vec<(i64, CapturedSource)>> {
    use anyhow::Context;
    use pioneer_crud_payloads::storage::{self, Selection};
    let rows = PayloadLocation::find_by_statement(requested_sources(
        workspace,
        thread,
        sources,
        limit,
        "s.payload::text AS payload, NULL::text AS payload_id, NULL::bigint AS original_bytes,
         NULL::bigint AS original_chars, NULL::bytea AS sha256, NULL::smallint AS codec, NULL::bytea AS body",
        &format!(
            "s.payload::text AS payload, s.payload_payload_id AS payload_id, p.original_bytes, p.original_chars,
             p.sha256, p.codec, CASE WHEN p.original_bytes BETWEEN 1 AND {} AND octet_length(p.body)<=p.original_bytes
                                     THEN p.body END AS body",
            pioneer_crud_payloads::BLOCK_BYTES
        ),
    ))
    .all(db)
    .await?;
    let mut captured = Vec::with_capacity(rows.len());
    for row in rows {
        let ordinal = row.ordinal.context("missing canonical payload ordinal")?;
        let body = if row.body.is_none()
            && let Some(id) = &row.payload_id
        {
            CapturedSource::Portable(
                storage::capture(db, id, Selection::Full)
                    .await?
                    .context("missing canonical history payload")?,
            )
        } else {
            row.single_block()?
        };
        captured.push((ordinal, body));
    }
    Ok(captured)
}

impl PayloadLocation {
    fn single_block(self) -> anyhow::Result<CapturedSource> {
        use anyhow::Context;
        // Small portable values live in the joined row. Decode them after the
        // transaction using the same checks as a single-block portable read.
        Ok(if let Some(bytes) = self.body {
            CapturedSource::Frame(pioneer_crud_payloads::Frame {
                encoding: self
                    .codec
                    .context("missing portable payload codec")?
                    .try_into()?,
                bytes,
                original_bytes: usize::try_from(
                    self.original_bytes
                        .context("missing portable byte length")?,
                )?,
                original_chars: usize::try_from(
                    self.original_chars
                        .context("missing portable character length")?,
                )?,
                sha256: self
                    .sha256
                    .context("missing portable checksum")?
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid portable checksum length"))?,
            })
        } else {
            anyhow::ensure!(self.payload_id.is_none(), "missing portable block");
            CapturedSource::Inline(self.payload.context("missing inline history payload")?)
        })
    }
}

/// Read a bounded page of already validated canonical source identities.
pub async fn read_page(
    db: &pioneer_postgres_pools::PostgresDatabase,
    workspace: &str,
    thread: &str,
    candidates: &[pioneer_compaction::SourceRef],
    max_bytes: usize,
) -> anyhow::Result<(usize, Vec<String>)> {
    use anyhow::ensure;
    let batchable = candidates.len();
    let encoded = serde_json::to_string(candidates)?;
    if let Some(result) =
        single_block_page(db, workspace, thread, candidates, &encoded, max_bytes).await?
    {
        return Ok(result);
    }
    let reader = db.begin_read().await?;
    let sizes = sizes(
        &reader,
        workspace,
        thread,
        &encoded,
        i64::try_from(batchable)?,
    )
    .await?;
    if sizes.len() != candidates.len() {
        reader.commit().await?;
        anyhow::bail!("selected history source disappeared");
    }
    let mut consumed = 0usize;
    let mut bytes = 0usize;
    for (ordinal, row) in sizes.iter().enumerate() {
        ensure!(
            row.ordinal == ordinal as i64 && row.bytes >= 0,
            "invalid history payload size"
        );
        let size = usize::try_from(row.bytes)?;
        if consumed > 0 && bytes.saturating_add(size) > max_bytes {
            break;
        }
        bytes = bytes.saturating_add(size);
        consumed += 1;
    }
    // A single large value is admitted rather than imposing a new history limit.
    let rows = capture(
        &reader,
        workspace,
        thread,
        &encoded,
        i64::try_from(consumed)?,
    )
    .await?;
    reader.commit().await?;
    ensure!(
        rows.len() == consumed,
        "selected history source changed while loading"
    );
    let mut payloads = Vec::with_capacity(consumed);
    for (ordinal, (stored_ordinal, body)) in rows.into_iter().enumerate() {
        ensure!(
            stored_ordinal == ordinal as i64,
            "history payload order changed"
        );
        payloads.push(body.into_text()?);
    }
    Ok((consumed, payloads))
}

/// Revisions for all current history sources are registered by the database
/// on mutation. A history reader needs only its scoped thread to exist here.
pub async fn require_history_scope<C: sea_orm::ConnectionTrait>(
    db: &C,
    workspace: &str,
    thread_id: &str,
) -> anyhow::Result<()> {
    use pioneer_entity::thread;
    use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QuerySelect};

    anyhow::ensure!(
        thread::Entity::find_by_id(thread_id)
            .filter(thread::Column::WorkspaceId.eq(workspace))
            .select_only()
            .column(thread::Column::Id)
            .into_tuple::<String>()
            .one(db)
            .await?
            .is_some(),
        "history preparation thread is unavailable"
    );
    Ok(())
}

// The four static choices mirror compaction_live_sources. Only a kind
// matched below can select table names and revision prefixes.
fn source_page_branch(kind: &str) -> Option<String> {
    let (table, revisions, version, portable) = match kind {
        "context" => (
            "turn_llm_context",
            "compaction_source_revision",
            "revision:",
            false,
        ),
        "item" => (
            "turn_item",
            "compaction_item_revision",
            "item-revision:",
            true,
        ),
        "event" => (
            "turn_event",
            "compaction_event_revision",
            "event-revision:",
            true,
        ),
        "input" => (
            "turn_input",
            "compaction_input_revision",
            "input-revision:",
            false,
        ),
        _ => return None,
    };
    let (select, join, loc) = if portable {
        (
            "s.payload_payload_id AS payload_id,",
            "LEFT JOIN portable_payload_value p ON p.id=s.payload_payload_id",
            "p.original_bytes,p.original_chars,p.sha256,p.codec, CASE WHEN s.payload IS NULL AND p.original_bytes BETWEEN 1 AND $6 AND octet_length(p.body)<=p.original_bytes THEN p.body END AS body",
        )
    } else {
        (
            "NULL::text AS payload_id,",
            "",
            "NULL::bigint AS original_bytes,NULL::bigint AS original_chars,NULL::bytea AS sha256,NULL::smallint AS codec,NULL::bytea AS body",
        )
    };
    Some(format!("
        SELECT w.pos-1 AS ordinal, {select} {loc},
               CASE WHEN octet_length(s.payload::text) <= $5::bigint THEN s.payload::text END AS payload
        FROM json_array_elements($1::text::json) WITH ORDINALITY AS w(v,pos)
        CROSS JOIN LATERAL (SELECT r.source_id,r.turn_id FROM {revisions} r
            WHERE r.source_id=w.v->>'id' AND r.present=1 AND '{kind}:'||r.turn_id=w.v->>'scope'
            AND '{version}'||r.revision=w.v->>'version' LIMIT 1) r
        CROSS JOIN LATERAL (SELECT t.thread_id FROM turn t JOIN thread th ON th.id=t.thread_id
            WHERE t.id=r.turn_id AND t.thread_id=$3 AND th.workspace_id=$2 LIMIT 1) t
        CROSS JOIN LATERAL (SELECT a.* FROM {table} a WHERE a.id=r.source_id AND a.turn_id=r.turn_id LIMIT 1) s
        {join}
        WHERE starts_with(w.v->>'scope', '{kind}:')"))
}

/// Keep mixed event/item restores in one statement too. Only include the
/// branches needed by this page and restore input order across branches.
/// Larger values and incomplete pages use the ordinary snapshot reader.
async fn single_block_page(
    db: &pioneer_postgres_pools::PostgresDatabase,
    workspace: &str,
    thread: &str,
    candidates: &[pioneer_compaction::SourceRef],
    encoded: &str,
    max_bytes: usize,
) -> anyhow::Result<Option<(usize, Vec<String>)>> {
    if candidates.is_empty() || candidates.len() as u64 > crate::SOURCE_PAGE_ROWS {
        return Ok(None);
    }
    let mut kinds = std::collections::BTreeSet::new();
    for candidate in candidates {
        let Some((kind, _)) = candidate.scope.split_once(':') else {
            return Ok(None);
        };
        kinds.insert(kind);
    }
    let has_portable = kinds.contains("item") || kinds.contains("event");
    let Some(branches) = kinds
        .into_iter()
        .map(source_page_branch)
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    // SeaQuery has no WITH ORDINALITY for JSON values. Return only one
    // complete, validated, byte-bounded page and release DB before decoding.
    // Count valid locations with the read router's supported aggregates.
    // An unrecognized aggregate would queue this read on the writer pool.
    let sources = branches.join(" UNION ALL ");
    let sql = format!("WITH source_page AS MATERIALIZED (
       {sources}
    ), permitted AS (
       SELECT count(CASE
           WHEN payload_id IS NULL AND payload IS NOT NULL THEN 1
           WHEN payload_id IS NOT NULL AND body IS NOT NULL AND payload IS NULL THEN 1
       END)=$4
          AND sum(coalesce(original_bytes,octet_length(payload)::bigint))<=$5::bigint AS ok
       FROM source_page HAVING count(*)=$4
    ) SELECT s.ordinal, s.payload, s.payload_id, s.original_bytes, s.original_chars, s.sha256, s.codec, s.body
        FROM permitted p LEFT JOIN source_page s ON p.ok ORDER BY s.ordinal");
    let mut values = vec![
        sea_orm::Value::from(encoded),
        workspace.into(),
        thread.into(),
        (candidates.len() as i64).into(),
        i64::try_from(max_bytes.min(crate::SOURCE_PAGE_BYTES))?.into(),
    ];
    if has_portable {
        values.push(i64::try_from(pioneer_crud_payloads::BLOCK_BYTES)?.into());
    }
    let rows = PayloadLocation::find_by_statement(Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        values,
    ))
    .all(db)
    .await?;
    // HAVING returns no row if a requested identity or revision is gone.
    // Let the caller classify that failure with its usual revision probe.
    // A complete but oversized or multiblock page produces one NULL-extended
    // row instead, so only that case opens the paged read transaction.
    anyhow::ensure!(!rows.is_empty(), "selected history source disappeared");
    if rows.len() == 1 && rows[0].ordinal.is_none() {
        return Ok(None);
    }
    anyhow::ensure!(
        rows.len() == candidates.len(),
        "partial canonical source page"
    );
    let mut payloads = Vec::with_capacity(rows.len());
    for (i, row) in rows.into_iter().enumerate() {
        anyhow::ensure!(row.ordinal == Some(i as i64), "payload ordinal changed");
        payloads.push(row.single_block()?.into_text()?);
    }
    Ok(Some((payloads.len(), payloads)))
}
