//! The four owners use different keys and column names for the same Frame.
//! Project only the frame and the MVCC version, never whole conversation rows.
use super::*;
use sea_orm::Statement;
use sea_orm::sea_query::{
    Alias, Expr, ExprTrait, Func, IntoIden, Order, Query, TableRef, Value, ValueTuple,
};

struct Columns {
    key: &'static str,
    body: &'static str,
    codec: &'static str,
    bytes: &'static str,
    chars: &'static str,
    hash: &'static str,
}

impl Family {
    fn columns(self) -> Columns {
        let (key, body, codec, bytes, chars, hash) = match self {
            Self::Value => (
                "id",
                "body",
                "codec",
                "original_bytes",
                "original_chars",
                "sha256",
            ),
            Self::Observation => (
                "sequence",
                "facts_body",
                "facts_codec",
                "facts_bytes",
                "facts_chars",
                "facts_sha256",
            ),
            Self::Task => (
                "id",
                "payload_json",
                "payload_json_codec",
                "payload_json_bytes",
                "payload_json_chars",
                "payload_json_sha256",
            ),
            Self::Tool => (
                "ordinal",
                "text",
                "text_encoding",
                "text_original_bytes",
                "text_original_chars",
                "text_sha256",
            ),
        };
        Columns {
            key,
            body,
            codec,
            bytes,
            chars,
            hash,
        }
    }

    fn key(self, key: &str) -> Result<Value> {
        Ok(match self {
            Self::Value | Self::Task => key.to_owned().into(),
            Self::Observation | Self::Tool => key.parse::<i64>()?.into(),
        })
    }

    pub(super) async fn frontier(self, db: &impl ConnectionTrait) -> Result<Option<String>> {
        let key = self.columns().key;
        let query = Query::select()
            .expr_as(Expr::col(key).cast_as("text"), "row_key")
            .from(self.name())
            .order_by(key, Order::Desc)
            .limit(1)
            .to_owned();
        Ok(db
            .query_one(&query)
            .await?
            .map(|r| r.try_get("", "row_key"))
            .transpose()?)
    }
}

#[derive(FromQueryResult)]
pub(super) struct Row {
    pub key_text: String,
    version: String,
    body: Option<Vec<u8>>,
    codec: Option<i16>,
    byte_len: Option<i64>,
    char_len: Option<i64>,
    pub(super) checksum: Option<Vec<u8>>,
    legacy: Option<String>,
    legacy_size: Option<i32>,
    operation: Option<String>,
}

pub(super) struct Page {
    pub rows: Vec<Row>,
    pub next: Option<String>,
}

pub(super) async fn page(
    db: &impl ConnectionTrait,
    family: Family,
    after: Option<&str>,
    through: Option<&str>,
    training: bool,
) -> Result<Page> {
    let c = family.columns();
    let mut q = Query::select();
    q.from(family.name())
        .expr_as(Expr::col(c.key).cast_as("text"), "key_text")
        .expr_as(Expr::col("xmin").cast_as("text"), "version")
        .expr_as(Expr::col(c.codec), "codec")
        .expr_as(Expr::col(c.bytes), "byte_len")
        .expr_as(Expr::col(c.chars), "char_len")
        .expr_as(Expr::col(c.hash), "checksum");
    if family == Family::Observation {
        q.expr_as(Expr::col("facts_json"), "legacy")
            .expr_as(
                Func::cust(Alias::new("pg_column_size")).arg(Expr::col("facts_json")),
                "legacy_size",
            )
            .expr_as(Expr::col("operation_id"), "operation");
    } else {
        q.expr_as(Expr::val(None::<String>), "legacy")
            .expr_as(Expr::val(None::<i32>), "legacy_size")
            .expr_as(Expr::val(None::<String>), "operation");
    }
    q.expr_as(Expr::col(c.body), "body");
    let mut boundary = None;
    if family == Family::Task {
        // Task events can be much larger than other owners. Bound by declared
        // original bytes, allowing a large immutable event its own quantum.
        use pioneer_entity::task_event::{Column as C, Entity};
        use sea_orm::QuerySelect;
        let mut sizes = Entity::find()
            .select_only()
            .columns([C::Id, C::PayloadJsonBytes]);
        if let Some(key) = after {
            sizes = sizes.filter(if training {
                C::Id.lt(key)
            } else {
                C::Id.gt(key)
            });
        }
        if let Some(key) = through {
            sizes = sizes.filter(C::Id.lte(key));
        }
        let sizes = sizes
            .order_by(C::Id, if training { Order::Desc } else { Order::Asc })
            .limit(128)
            .into_tuple::<(String, i64)>()
            .all(db)
            .await?;
        let mut ids = Vec::new();
        let mut total = 0i64;
        for (id, len) in sizes {
            if !ids.is_empty() && total.saturating_add(len) > 2 * 1024 * 1024 {
                break;
            }
            total = total.saturating_add(len);
            ids.push(id);
        }
        // The metadata read sets the boundary even when concurrent cleanup
        // deletes all the selected events before the payload read.
        boundary = ids.last().cloned();
        if boundary.is_none() {
            return Ok(Page {
                rows: Vec::new(),
                next: None,
            });
        }
        q.and_where(Expr::col(c.key).is_in(ids));
    }
    if let Some(key) = after {
        let key = family.key(key)?;
        q.and_where(if training {
            Expr::col(c.key).lt(key)
        } else {
            Expr::col(c.key).gt(key)
        });
    }
    if let Some(key) = through {
        q.and_where(Expr::col(c.key).lte(family.key(key)?));
    }
    q.order_by(c.key, if training { Order::Desc } else { Order::Asc })
        .limit(match family {
            Family::Tool => 64,
            _ => 128,
        });
    let rows = Row::find_by_statement(db.get_database_backend().build(&q))
        .all(db)
        .await?;
    let next = boundary.or_else(|| rows.last().map(|row| row.key_text.clone()));
    Ok(Page { rows, next })
}

const MAX_EVENT: usize = (1 << 30) - 1;

impl Row {
    pub(super) fn text(&mut self, family: Family) -> Result<Option<String>> {
        let Some(bytes) = self.body.take() else {
            // Split values store their headers here and their bytes in parts.
            if family == Family::Value {
                return Ok(None);
            }
            let json = self.legacy.take().context("missing frame body")?;
            ensure!(
                json.len() <= crate::BLOCK_BYTES,
                "oversized legacy observation"
            );
            return Ok(Some(json));
        };
        let encoding = self.codec.context("missing payload encoding")?.try_into()?;
        if encoding == crate::Encoding::Zstd && dictionary::frame_id(&bytes).is_some() {
            return Ok(None);
        }
        let frame = Frame {
            bytes,
            encoding,
            original_bytes: self.byte_len.context("missing byte length")?.try_into()?,
            original_chars: self
                .char_len
                .context("missing character length")?
                .try_into()?,
            sha256: self
                .checksum
                .take()
                .context("missing checksum")?
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid payload checksum"))?,
        };
        let limit = match family {
            Family::Task => MAX_EVENT,
            Family::Tool => 128 * 1024,
            _ => crate::BLOCK_BYTES,
        };
        Ok(Some(frame.decode(limit)?))
    }

    fn replacement(
        self,
        family: Family,
        id: i64,
        text: String,
        old: Option<usize>,
    ) -> Result<Option<ValueTuple>> {
        let next = Frame::encode_for(family, &text)?;
        let encoded_len = next.bytes.len();
        if old.is_some_and(|len| encoded_len >= len) {
            return Ok(None);
        }
        if next.encoding == crate::Encoding::Zstd {
            ensure!(
                dictionary::frame_id(&next.bytes) == Some(id),
                "unexpected payload dictionary"
            );
        }
        let mut record = vec![
            family.key(&self.key_text)?,
            self.version.into(),
            next.bytes.into(),
            (next.encoding as i16).into(),
        ];
        if family == Family::Observation {
            let operation = self.operation.context("missing operation")?;
            let source = if operation.starts_with("obs1_") {
                crate::observation::source_item(&operation, &serde_json::from_str(&text)?)
            } else {
                None
            };
            if old.is_none() {
                // Historical JSON may already be TOAST-compressed. Include
                // lengths, codec, checksum, placeholder and alignment in the
                // estimate, as well as the separate cleanup projection.
                let overhead = 64 + source.as_ref().map_or(0, |id| id.len() + 4);
                let stored =
                    usize::try_from(self.legacy_size.context("missing stored facts size")?)?;
                if encoded_len + overhead >= stored {
                    return Ok(None);
                }
            }
            record.extend([
                Value::from(next.original_bytes as i64),
                Value::from(next.original_chars as i64),
                Value::from(next.sha256.to_vec()),
                Value::from(source),
            ]);
        }
        Ok(Some(ValueTuple::Many(record)))
    }
}

// SeaORM's update_many has one assignment for the entire batch. Use a
// SeaQuery VALUES relation to bind distinct frame bytes for each immutable
// owner. An intervening update or delete cannot be overwritten or resurrected.
pub(super) fn prepare(family: Family, id: i64, rows: Vec<Row>) -> Result<(Option<Statement>, i64)> {
    let mut skipped = 0;
    let mut changes = Vec::new();
    for mut row in rows {
        let old = row.body.as_ref().map(Vec::len);
        // Count a damaged source without masking a failed encoder as a
        // successful conversion. A systemic failure must roll back the page.
        let text = match row.text(family) {
            Ok(Some(text)) => text,
            Ok(None) => continue,
            Err(_) => {
                skipped += 1;
                continue;
            }
        };
        if let Some(change) = row.replacement(family, id, text, old)? {
            changes.push(change);
        }
    }
    if changes.is_empty() {
        return Ok((None, skipped));
    }
    let c = family.columns();
    let new = |column: &'static str| Expr::col(("batch", column));
    let mut q = Query::update();
    q.table(family.name())
        .from(TableRef::ValuesList(changes, "batch".into_iden()))
        .and_where(Expr::col(c.key).eq(new("column1")))
        .and_where(Expr::col("xmin").cast_as("text").eq(new("column2")))
        .value(c.body, new("column3"))
        .value(c.codec, new("column4"));
    if family == Family::Observation {
        q.value("facts_json", "{}")
            .value(c.bytes, new("column5"))
            .value(c.chars, new("column6"))
            .value(c.hash, new("column7"))
            .value("provider_source_item_id", new("column8"));
    }
    Ok((Some(sea_orm::DbBackend::Postgres.build(&q)), skipped))
}
