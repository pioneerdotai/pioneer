//! Offline only. Gateway's repeatable-read snapshots cannot safely span
//! REPACK (CONCURRENTLY). The installer holds exclusive cluster ownership.
use super::{Outcome, PhysicalMaintenance, required_space};
use anyhow::{Result, ensure};
use sea_orm::sqlx;

// Only managed, plain heap tables on the volume checked by the installer.
// pg_table_size includes TOAST. Index savings are deliberately not counted.
const TABLES: &str = "
SELECT t.oid::bigint, pg_relation_filenode(t.oid)::bigint,
       format('%I.%I', n.nspname, t.relname), pg_total_relation_size(t.oid),
       NOT EXISTS (
          SELECT FROM pg_index i JOIN pg_class idx ON idx.oid=i.indexrelid
          WHERE i.indrelid IN (t.oid, t.reltoastrelid)
          AND (NOT (i.indisvalid AND i.indisready AND i.indislive) OR idx.reltablespace<>0)
       )
FROM pg_class t JOIN pg_namespace n ON n.oid=t.relnamespace
JOIN pg_am am ON am.oid=t.relam
WHERE n.nspname='public' AND am.amname='heap' AND t.relkind='r'
  AND t.relpersistence='p' AND NOT t.relispartition AND t.reltablespace=0
  AND t.relowner=current_user::regrole AND t.oid::bigint > $1
  AND pg_table_size(t.oid) >= $2 AND ($3::bigint IS NULL OR t.oid::bigint=$3)
ORDER BY t.oid LIMIT 64";

pub struct Table {
    pub oid: i64,
    file: i64,
    pub name: String,
    pub bytes: i64,
    pub clean: bool,
}

impl PhysicalMaintenance {
    pub async fn tables(&self, after: i64, min_bytes: i64) -> Result<Vec<Table>> {
        let rows = sqlx::query_as::<_, (i64, i64, String, i64, bool)>(TABLES)
            .bind(after)
            .bind(min_bytes)
            .bind(None::<i64>)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|(oid, file, name, bytes, clean)| Table {
                oid,
                file,
                name,
                bytes,
                clean,
            })
            .collect())
    }

    pub async fn table_gain(&self, table: &Table) -> Result<i64> {
        let mut conn = self.pool.acquire().await?;
        conn.close_on_drop();
        sqlx::query("SET statement_timeout = '1h'")
            .execute(&mut *conn)
            .await?;
        let gain: i64 = sqlx::query_scalar(
            "SELECT sum(s.approx_free_space + s.dead_tuple_len)::bigint
             FROM pg_class t
             CROSS JOIN LATERAL unnest(array_remove(ARRAY[t.oid,t.reltoastrelid],0::oid)) r(id)
             CROSS JOIN LATERAL pioneer_maintenance.pgstattuple_approx(r.id::regclass) s
             WHERE t.oid=$1::bigint::oid",
        )
        .bind(table.oid)
        .fetch_one(&mut *conn)
        .await?;
        Ok(gain)
    }

    pub async fn repack(&self, table: &Table, free: u64) -> Result<Outcome> {
        let mut conn = self.pool.acquire().await?;
        conn.close_on_drop();
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(1885957998, 1)")
            .fetch_one(&mut *conn)
            .await?;
        if !locked {
            return Ok(Outcome::Deferred("maintenance_busy"));
        }
        let Some((_, file, name, before, clean)) =
            sqlx::query_as::<_, (i64, i64, String, i64, bool)>(TABLES)
                .bind(0i64)
                .bind(0i64)
                .bind(table.oid)
                .fetch_optional(&mut *conn)
                .await?
        else {
            return Ok(Outcome::Deferred("table_changed"));
        };
        if !clean || !table.clean {
            return Ok(Outcome::NeedsReview("invalid_index_or_tablespace"));
        }
        if file != table.file || name != table.name {
            return Ok(Outcome::Deferred("table_changed"));
        }
        if free < required_space(before) {
            return Ok(Outcome::Deferred("insufficient_space"));
        }
        sqlx::query("SET statement_timeout = '1h'")
            .execute(&mut *conn)
            .await?;
        // Only the server-quoted catalog name above can reach the DDL.
        let ddl = format!("REPACK {name}");
        sqlx::query(sqlx::AssertSqlSafe(ddl.as_str()))
            .persistent(false)
            .execute(&mut *conn)
            .await?;
        let (file, after): (i64, i64) = sqlx::query_as(
            "SELECT pg_relation_filenode($1::bigint::oid)::bigint,
                    pg_total_relation_size($1::bigint::oid)",
        )
        .bind(table.oid)
        .fetch_one(&mut *conn)
        .await?;
        ensure!(file != table.file, "unconfirmed table replacement");
        Ok(Outcome::Rebuilt { before, after })
    }
}
