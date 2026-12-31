//! Large scans and concurrent rebuilds have a separate server budget. Only
//! shutdown uses an application writer to signal the pinned maintenance backend.
use super::PhysicalMaintenance;
use anyhow::{Result, ensure};
use sea_orm::{
    ConnectionTrait, DbBackend, Statement,
    sqlx::{self, PgConnection},
};
use std::{future::Future, time::Duration};
use tokio::time::timeout;

const GRACE: Duration = Duration::from_secs(5);
const SIGNAL_TIMEOUT: Duration = Duration::from_secs(2);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct LongCommand<'a> {
    owner: &'a PhysicalMaintenance,
    pid: i32,
    started: i64,
}

impl<'a> LongCommand<'a> {
    pub(super) async fn begin(
        owner: &'a PhysicalMaintenance,
        conn: &mut PgConnection,
    ) -> Result<Self> {
        let (pid, started, _): (i32, i64, String) = sqlx::query_as(
            "SELECT pid, (extract(epoch FROM backend_start)*1000000)::bigint,
                    set_config('statement_timeout','1h',false)
             FROM pg_stat_activity WHERE pid = pg_backend_pid()",
        )
        .fetch_one(conn)
        .await?;
        Ok(Self {
            owner,
            pid,
            started,
        })
    }

    /// Preserve SQL errors for the caller's post-swap check. An outer error
    /// means the command wasn't dispatched or its completion wasn't confirmed.
    pub(super) async fn run<T>(
        self,
        sql: &str,
        operation: impl Future<Output = Result<T, sqlx::Error>>,
    ) -> Result<Result<T, sqlx::Error>> {
        ensure!(
            !self.owner.stop.is_cancelled(),
            "physical maintenance stopping"
        );
        tokio::pin!(operation);
        tokio::select! {
            biased;
            result = &mut operation => return Ok(result),
            _ = self.owner.stop.cancelled() => {}
        }
        if let Ok(result) = timeout(GRACE, &mut operation).await {
            return Ok(result);
        }

        // SQLx does not expose a PostgreSQL CancelRequest handle. Guard
        // against PID reuse and a completion racing the cancellation. Even if
        // the signal fails, poll the original query for a server response.
        let signal = Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT pg_catalog.pg_cancel_backend(pid) FROM pg_catalog.pg_stat_activity
             WHERE pid = $1 AND (extract(epoch FROM backend_start)*1000000)::bigint = $2
               AND datname = current_database() AND usename = current_user
               AND application_name = 'pioneer_gateway_maintenance'
               AND state = 'active' AND query = $3",
            [self.pid.into(), self.started.into(), sql.to_owned().into()],
        );
        let _ = timeout(SIGNAL_TIMEOUT, self.owner.control.query_one_raw(signal)).await;
        Ok(timeout(DRAIN_TIMEOUT, operation).await?)
    }
}
