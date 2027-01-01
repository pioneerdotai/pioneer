//! Only the bundled maintenance session can replace a table. Gateway
//! transactions share a snapshot registry. Independent operator sessions
//! instead hold a shared advisory lock for their entire connection lifetime.
use super::{LongCommand, Outcome, PhysicalMaintenance, required_space};
use anyhow::{Result, ensure};
use sea_orm::{ConnectOptions, sqlx};

/// Install on the live CLI reader, including every replacement connection.
/// The installer only reads migration history in one READ COMMITTED statement.
pub fn protect_operator(options: &mut ConnectOptions) {
    options.map_sqlx_postgres_pool_opts(|pool| {
        pool.after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SELECT pg_advisory_lock_shared(1885957998, 2)")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
    });
}

// Only managed, plain heap tables on the volume checked by Gateway.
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
  AND EXISTS (SELECT FROM pg_index i WHERE i.indrelid=t.oid
              AND (i.indisprimary OR i.indisreplident))
  AND NOT EXISTS (SELECT FROM pg_options_to_table(t.reloptions)
                  WHERE option_name='user_catalog_table' AND option_value IN ('true','on','1'))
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
        const SCAN: &str = "SELECT sum(s.approx_free_space + s.dead_tuple_len)::bigint
             FROM pg_class t
             CROSS JOIN LATERAL unnest(array_remove(ARRAY[t.oid,t.reltoastrelid],0::oid)) r(id)
             CROSS JOIN LATERAL pioneer_maintenance.pgstattuple_approx(r.id::regclass) s
             WHERE t.oid=$1::bigint::oid";
        let mut conn = self.pool.acquire().await?;
        conn.close_on_drop();
        let command = LongCommand::begin(self, &mut conn).await?;
        let scan = sqlx::query_scalar::<_, i64>(SCAN)
            .bind(table.oid)
            .fetch_one(&mut *conn);
        Ok(command.run(SCAN, scan).await??)
    }

    pub async fn repack(&self, table: &Table, free: u64) -> Result<Outcome> {
        if self.stop.is_cancelled() {
            return Ok(Outcome::Deferred("shutdown"));
        }
        let mut conn = self.pool.acquire().await?;
        conn.close_on_drop();
        let outcome = self.repack_locked(&mut conn, table, free).await;
        conn.close().await?;
        outcome
    }

    async fn repack_locked(
        &self,
        conn: &mut sqlx::PgConnection,
        table: &Table,
        free: u64,
    ) -> Result<Outcome> {
        let locked: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_lock(1885957998, 1) AND pg_try_advisory_lock(1885957998, 2)",
        )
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
        let command = LongCommand::begin(self, conn).await?;
        // Limit contention at the swap independently of the one-hour DDL budget.
        sqlx::query("SET lock_timeout = '250ms'")
            .execute(&mut *conn)
            .await?;
        let snapshots = self.control.snapshots();
        if !snapshots.try_start(&name) {
            return Ok(Outcome::Deferred("active_snapshot"));
        }
        // Only the server-quoted catalog name above can reach either command.
        let ddl = format!("REPACK (CONCURRENTLY) {name}");
        let repack = sqlx::query(sqlx::AssertSqlSafe(ddl.as_str()))
            .persistent(false)
            .execute(&mut *conn);
        let result = command.run(&ddl, repack).await?;
        // A dropped future or lost connection does not prove the server has
        // stopped. Keep protecting new snapshots until ownership is confirmed.
        if result.is_ok() || matches!(&result, Err(sqlx::Error::Database(_))) {
            snapshots.finish();
        }
        if let Err(sqlx::Error::Database(error)) = &result
            && error.code().as_deref() == Some("55P03")
        {
            return Ok(Outcome::Deferred("lock_timeout"));
        }
        result?;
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
