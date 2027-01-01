//! Administrative operations on Gateway's private postmaster. No application
//! SQL is admitted here. SeaORM has no pgstatindex, REPACK or concurrent REINDEX API,
//! and the advisory lock and autocommit DDL must use the same physical session.
use crate::PostgresDatabase;
use anyhow::{Result, ensure};
use sea_orm::{
    ConnectOptions, Database,
    sqlx::{self, PgConnection, PgPool},
};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

mod command;
mod repack;
mod snapshots;
use command::LongCommand;
pub use repack::Table;
pub use repack::protect_operator;
pub(crate) use snapshots::{Snapshot, Snapshots};

const MIN_GAIN: i64 = 1024 * 1024;
const CATALOG: &str = include_str!("catalog.sql");

pub struct PhysicalMaintenance {
    pool: PgPool,
    control: PostgresDatabase,
    stop: CancellationToken,
}

pub struct Index {
    oid: i64,
    file: i64,
    table: i64,
    name: String,
    definition: String,
    constraints: Vec<i64>,
    bytes: i64,
    fill: i32,
    clean: bool,
}

impl Index {
    pub fn oid(&self) -> i64 {
        self.oid
    }
    pub fn clean(&self) -> bool {
        self.clean
    }

    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn bytes(&self) -> i64 {
        self.bytes
    }

    fn required_space(&self) -> u64 {
        required_space(self.bytes)
    }

    fn same_definition(&self, other: &Self) -> bool {
        self.table == other.table
            && self.definition == other.definition
            && self.constraints == other.constraints
            && self.name == other.name
    }
}

// Single-volume preflight for replacement, sort and WAL plus a reserve.
fn required_space(bytes: i64) -> u64 {
    (bytes as u64).saturating_mul(4).saturating_add(2 << 30)
}

pub enum Outcome {
    Rebuilt { before: i64, after: i64 },
    Deferred(&'static str),
    NeedsReview(&'static str),
}

impl PhysicalMaintenance {
    /// Gateway opens this pool only for its bundled PostgreSQL instance.
    pub async fn open(
        mut options: ConnectOptions,
        control: PostgresDatabase,
        stop: CancellationToken,
    ) -> Result<Self> {
        options
            .min_connections(0)
            .max_connections(1)
            .connect_lazy(true)
            .idle_timeout(Duration::from_secs(30))
            .sqlx_logging(false)
            .record_stmt_in_spans(false)
            .map_sqlx_postgres_opts(|session| {
                session
                    .application_name("pioneer_gateway_maintenance")
                    .options([
                        ("search_path", "pg_catalog,pg_temp"),
                        ("lock_timeout", "3s"),
                        ("statement_timeout", "20s"),
                        ("max_parallel_maintenance_workers", "0"),
                    ])
            });
        let db = Database::connect(options).await?;
        Ok(Self {
            pool: db.get_postgres_connection_pool().clone(),
            control: control.with_critical_writes(),
            stop,
        })
    }

    pub async fn close(self) {
        self.pool.close().await;
    }

    /// Install only on a due pass. A missing module or an unexpected installation
    /// disables this pass without changing reader grants or blocking startup.
    pub async fn prepare(&self) -> Result<i64> {
        let mut tx = self.pool.begin().await?;
        // Recover from a lost reply even if the previous swap succeeded and
        // no table qualifies anymore. Its session must have released key 1.
        let snapshots = self.control.snapshots();
        if snapshots.protecting() {
            ensure!(
                sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_xact_lock(1885957998, 1)")
                    .fetch_one(&mut *tx)
                    .await?,
                "previous physical maintenance still active"
            );
            snapshots.finish();
        }
        ensure!(
            sqlx::query_scalar::<_, bool>(
                "SELECT current_setting('temp_tablespaces') = '' AND NOT pg_is_in_recovery()
             AND dattablespace = (SELECT oid FROM pg_tablespace WHERE spcname='pg_default')
             FROM pg_database WHERE datname=current_database()"
            )
            .fetch_one(&mut *tx)
            .await?,
            "unsupported maintenance storage"
        );
        sqlx::query("CREATE SCHEMA IF NOT EXISTS pioneer_maintenance")
            .execute(&mut *tx)
            .await?;
        ensure!(
            sqlx::query_scalar::<_, bool>(
                "SELECT nspowner=current_user::regrole AND NOT EXISTS (
                 SELECT FROM aclexplode(coalesce(nspacl,acldefault('n',nspowner)))
                 WHERE privilege_type='CREATE' AND grantee<>nspowner)
             FROM pg_namespace WHERE nspname='pioneer_maintenance'"
            )
            .fetch_one(&mut *tx)
            .await?,
            "untrusted extension schema"
        );
        sqlx::query("CREATE EXTENSION IF NOT EXISTS pgstattuple WITH SCHEMA pioneer_maintenance")
            .execute(&mut *tx)
            .await?;
        ensure!(
            sqlx::query_scalar::<_, bool>(
                "SELECT count(*)=2 FROM pg_extension e JOIN pg_depend d ON d.refobjid=e.oid
             WHERE e.extname='pgstattuple' AND e.extowner=current_user::regrole
               AND d.refclassid='pg_extension'::regclass AND d.classid='pg_proc'::regclass
               AND d.deptype='e' AND d.objid IN (
                 'pioneer_maintenance.pgstatindex(regclass)'::regprocedure,
                 'pioneer_maintenance.pgstattuple_approx(regclass)'::regprocedure)"
            )
            .fetch_one(&mut *tx)
            .await?,
            "unexpected pgstattuple installation"
        );
        tx.commit().await?;
        Ok(
            sqlx::query_scalar("SELECT coalesce(max(indexrelid::bigint),0) FROM pg_index")
                .fetch_one(&self.pool)
                .await?,
        )
    }

    pub async fn page(&self, after: i64, through: i64) -> Result<Vec<Index>> {
        let mut conn = self.pool.acquire().await?;
        catalog(&mut conn, after, through, None).await
    }

    pub async fn estimate(&self, index: &Index) -> Result<Option<i64>> {
        const SCAN: &str = "SELECT leaf_pages, empty_pages, deleted_pages, avg_leaf_density,
                    current_setting('block_size')::bigint
             FROM pioneer_maintenance.pgstatindex($1::bigint::oid::regclass)";
        let mut conn = self.pool.acquire().await?;
        let command = LongCommand::begin(self, &mut conn).await?;
        let scan = sqlx::query_as::<_, (i64, i64, i64, f64, i64)>(SCAN)
            .bind(index.oid)
            .fetch_one(&mut *conn);
        let result = command.run(SCAN, scan).await;
        // A timed-out drain has an unknown outcome. Never return that session
        // or its long statement timeout to the pool.
        if result.is_err()
            || sqlx::query("RESET statement_timeout")
                .execute(&mut *conn)
                .await
                .is_err()
        {
            conn.close().await?;
            anyhow::bail!("index inspection interrupted");
        }
        let (leaf, empty, deleted, density, block) = result??;
        Ok(projected_gain(
            leaf,
            empty + deleted,
            density,
            index.fill,
            block,
            index.bytes,
        ))
    }

    pub async fn rebuild(&self, index: &Index, free: u64) -> Result<Outcome> {
        if self.stop.is_cancelled() {
            return Ok(Outcome::Deferred("shutdown"));
        }
        if free < index.required_space() {
            return Ok(Outcome::Deferred("insufficient_space"));
        }
        let mut conn = self.pool.acquire().await?;
        // Never recycle an advisory lock, even on a failed command or panic.
        conn.close_on_drop();
        let outcome = rebuild_locked(self, &mut conn, index, free).await;
        conn.close().await?;
        outcome
    }
}

// pgstatindex reports density to two decimal places and NaN for an empty
// tree. Use integer arithmetic so an exact page boundary stays exact.
fn projected_gain(
    leaf: i64,
    unused: i64,
    density: f64,
    fill: i32,
    block: i64,
    bytes: i64,
) -> Option<i64> {
    let target = i64::from(fill) * 100;
    let packed = if leaf == 0 {
        0
    } else {
        if !density.is_finite() {
            return None;
        }
        (leaf * (density * 100.0).round() as i64 + target - 1) / target
    };
    let gain = ((leaf + unused - packed) * block).min(bytes - block);
    (gain >= MIN_GAIN).then_some(gain)
}

async fn catalog(
    conn: &mut PgConnection,
    after: i64,
    through: i64,
    name: Option<&str>,
) -> Result<Vec<Index>> {
    let rows =
        sqlx::query_as::<_, (i64, i64, i64, String, String, Vec<i64>, i64, i32, bool)>(CATALOG)
            .bind(after)
            .bind(through)
            .bind(name)
            .bind(MIN_GAIN)
            .fetch_all(conn)
            .await?;
    Ok(rows
        .into_iter()
        .map(
            |(oid, file, table, name, definition, constraints, bytes, fill, clean)| Index {
                oid,
                file,
                table,
                name,
                definition,
                constraints,
                bytes,
                fill,
                clean,
            },
        )
        .collect())
}

async fn rebuild_locked(
    maintenance: &PhysicalMaintenance,
    conn: &mut PgConnection,
    index: &Index,
    free: u64,
) -> Result<Outcome> {
    let admitted: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(1885957998, 1)")
        .fetch_one(&mut *conn)
        .await?;
    if !admitted {
        return Ok(Outcome::Deferred("maintenance_busy"));
    }
    let Some(before) = catalog(conn, 0, 0, Some(&index.name)).await?.pop() else {
        return Ok(Outcome::Deferred("index_unavailable"));
    };
    if !before.clean {
        return Ok(Outcome::NeedsReview("invalid_index"));
    }
    if before.oid != index.oid || before.file != index.file || !before.same_definition(index) {
        return Ok(Outcome::Deferred("index_changed"));
    }
    if before.required_space() > free {
        return Ok(Outcome::Deferred("insufficient_space"));
    }
    if maintenance.stop.is_cancelled() {
        return Ok(Outcome::Deferred("shutdown"));
    }
    // PostgreSQL cannot bind identifiers. Only the schema-qualified %I.%I
    // produced by the catalog query above can reach this standalone statement.
    let ddl = format!("REINDEX INDEX CONCURRENTLY {}", before.name);
    let command = LongCommand::begin(maintenance, conn).await?;
    // Waiting for an old snapshot can exceed the catalog lock budget and
    // leave an invalid sibling. This session is closed after this one DDL.
    sqlx::query("SET lock_timeout = 0")
        .execute(&mut *conn)
        .await?;
    let reindex = sqlx::query(sqlx::AssertSqlSafe(ddl.as_str()))
        .persistent(false)
        .execute(&mut *conn);
    let result = command.run(&ddl, reindex).await?;
    sqlx::query("RESET lock_timeout")
        .execute(&mut *conn)
        .await?;
    sqlx::query("RESET statement_timeout")
        .execute(&mut *conn)
        .await?;
    // A timeout can leave an invalid sibling even if the original is usable.
    let Some(after) = catalog(conn, 0, 0, Some(&before.name)).await?.pop() else {
        return Ok(Outcome::NeedsReview("index_missing_after_rebuild"));
    };
    if !after.clean {
        return Ok(Outcome::NeedsReview("invalid_index"));
    }
    if !after.same_definition(&before) {
        return Ok(Outcome::NeedsReview("definition_changed"));
    }
    result?;
    ensure!(after.oid != before.oid, "unconfirmed index replacement");
    Ok(Outcome::Rebuilt {
        before: before.bytes,
        after: after.bytes,
    })
}

#[cfg(test)]
mod tests;
