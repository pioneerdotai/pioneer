//! One persisted deadline per bundled cluster, outside PGDATA. Each pass
//! rediscovers its work from the catalog, including after an interrupted swap.
use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::Result;
use chrono::Utc;
use pioneer_observability::work::spawn_blocking;
use pioneer_postgres_pools::{
    PostgresDatabase,
    physical::{Outcome, PhysicalMaintenance},
    wait_for_unix_deadline,
};
use sea_orm::ConnectOptions;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

const MIN_REPACK: i64 = 128 << 20;
const RETRY: i64 = 3600;
const WEEK: i64 = 7 * 24 * RETRY;
const MARKER: &str = "index-maintenance.next";

fn deadline(root: &Path, now: i64, generation: i64) -> io::Result<i64> {
    let contents = match std::fs::read_to_string(root.join(MARKER)) {
        Ok(text) => text,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(now),
        Err(err) => return Err(err),
    };
    // A legacy one-line marker predates payload coordination. A changed
    // generation makes the pass due even if Gateway exited at the last commit.
    let mut lines = contents.lines();
    let next = lines.next().and_then(|s| s.parse().ok());
    let saved = lines.next().unwrap_or("0").parse::<i64>().ok();
    Ok(next
        .filter(|t| saved == Some(generation) && (now..=now + WEEK).contains(t))
        .unwrap_or(now))
}

async fn save(root: PathBuf, next: i64, generation: i64) -> Result<()> {
    spawn_blocking(move || -> io::Result<()> {
        let mut marker = tempfile::NamedTempFile::new_in(&root)?;
        writeln!(marker, "{next}")?;
        if generation != 0 {
            writeln!(marker, "{generation}")?;
        }
        marker.as_file().sync_all()?;
        marker.persist(root.join(MARKER))?;
        Ok(())
    })
    .await??;
    Ok(())
}

// In OS mode the private PGDATA tree belongs to the database account.
// Its parent is the OS-provisioned mount point for both data and WAL.
#[cfg(feature = "os")]
fn available(_: &Path) -> io::Result<u64> {
    let volume = Path::new("/var/lib/pioneer-postgres");
    if !volume.symlink_metadata()?.is_dir() {
        return Ok(0);
    }
    fs4::available_space(volume)
}

#[cfg(not(feature = "os"))]
fn available(root: &Path) -> io::Result<u64> {
    let data = root.join("data");
    #[cfg(unix)]
    let volume = std::os::unix::fs::MetadataExt::dev(&data.symlink_metadata()?);
    for path in [&data, &data.join("base"), &data.join("pg_wal")] {
        let metadata = path.symlink_metadata()?;
        if !metadata.is_dir() {
            return Ok(0);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if metadata.dev() != volume {
                return Ok(0);
            }
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            // Skip reparse points, including directory junctions.
            if metadata.file_attributes() & 0x400 != 0 {
                return Ok(0);
            }
        }
    }
    fs4::available_space(data)
}

pub(crate) async fn run(
    options: ConnectOptions,
    control: PostgresDatabase,
    root: PathBuf,
    mut payloads: watch::Receiver<Option<i64>>,
    stop: CancellationToken,
) {
    let Ok(pool) = PhysicalMaintenance::open(options, control, stop.clone()).await else {
        warn!("physical maintenance pool unavailable");
        return;
    };
    let mut previous = None;
    let mut next = 0;
    loop {
        let ready = *payloads.borrow_and_update();
        let Some(generation) = ready else {
            tokio::select! {
                _ = stop.cancelled() => break,
                changed = payloads.changed() => if changed.is_err() { break; },
            }
            continue;
        };
        if previous != ready {
            let dir = root.clone();
            next = spawn_blocking(move || deadline(&dir, Utc::now().timestamp(), generation))
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_default();
            previous = ready;
        }
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            changed = payloads.changed() => {
                if changed.is_err() { break; }
                continue;
            }
            _ = wait_for_unix_deadline(next) => {}
        }
        let start = Instant::now();
        // Record a fallback before the first SQL call so short-lived processes
        // do not repeatedly scan the same tables and indexes on startup.
        next = Utc::now().timestamp() + RETRY;
        if save(root.clone(), next, generation).await.is_err() {
            warn!(next, "cannot persist physical maintenance deadline");
            continue;
        }
        let mut stats = Stats::default();
        let failed = pass(&pool, &root, &stop, &mut stats, &payloads)
            .await
            .is_err();
        if stop.is_cancelled() {
            if failed || stats.review > 0 || stats.errors > 0 || stats.deferred > 0 {
                warn!(
                    review = stats.review,
                    errors = stats.errors,
                    "physical maintenance interrupted during shutdown"
                );
            }
            break;
        }
        // Never overwrite the fallback for an interrupted generation.
        if payloads.has_changed().unwrap_or(true) {
            continue;
        }
        next = Utc::now().timestamp() + stats.delay(failed);
        if save(root.clone(), next, generation).await.is_err() {
            warn!(next, "cannot persist physical maintenance deadline");
        }
        if failed || stats.review > 0 || stats.errors > 0 || stats.deferred > 0 {
            warn!(
                failed,
                review = stats.review,
                errors = stats.errors,
                "physical maintenance incomplete"
            );
        }
        info!(
            tables_checked = stats.tables_checked,
            repacked = stats.repacked,
            checked = stats.checked,
            rebuilt = stats.rebuilt,
            deferred = stats.deferred,
            saved_bytes = stats.saved_bytes,
            elapsed_ms = start.elapsed().as_millis() as u64,
            next,
            "physical maintenance pass finished"
        );
    }
    pool.close().await;
}

#[derive(Default)]
struct Stats {
    tables_checked: usize,
    repacked: usize,
    checked: usize,
    rebuilt: usize,
    deferred: usize,
    review: usize,
    errors: usize,
    saved_bytes: i64,
    retry: bool,
}

async fn pass(
    pool: &PhysicalMaintenance,
    root: &Path,
    stop: &CancellationToken,
    stats: &mut Stats,
    payloads: &watch::Receiver<Option<i64>>,
) -> Result<()> {
    if stop.is_cancelled() {
        return Ok(());
    }
    let through = pool.prepare().await.inspect_err(|_| {
        warn!("physical maintenance setup failed, check bundled storage and pgstattuple");
    })?;
    // REPACK also replaces the table's indexes. Estimate index savings only
    // after table maintenance, using the original finite catalog frontier.
    repack_tables(pool, root, stop, stats, payloads).await?;
    let mut cursor = 0;
    while !stop.is_cancelled() && !payloads.has_changed().unwrap_or(true) {
        let page = pool.page(cursor, through).await?;
        let Some(last) = page.last() else {
            break;
        };
        cursor = last.oid();
        let mut ranked = Vec::new();
        for index in page {
            if stop.is_cancelled() || payloads.has_changed().unwrap_or(true) {
                return Ok(());
            }
            if !index.clean() {
                warn!(
                    index = index.name(),
                    reason = "invalid_index",
                    "index maintenance skipped"
                );
                stats.review += 1;
                continue;
            }
            stats.checked += 1;
            let started = Instant::now();
            match pool.estimate(&index).await {
                Ok(Some(gain)) => ranked.push((gain, index)),
                Ok(None) => tracing::debug!(
                    index = index.name(),
                    bytes = index.bytes(),
                    reason = "below_threshold",
                    "index maintenance skipped"
                ),
                Err(error) => stats.error("inspect_index", index.name(), started, &error),
            }
            tokio::task::yield_now().await;
        }
        ranked.sort_unstable_by_key(|(gain, _)| std::cmp::Reverse(*gain));
        for (_, index) in ranked {
            tokio::select! {
                _ = stop.cancelled() => return Ok(()),
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
            }
            if stop.is_cancelled() || payloads.has_changed().unwrap_or(true) {
                return Ok(());
            }
            let free = free_space(root).await.inspect_err(|_| {
                warn!(
                    index = index.name(),
                    reason = "space_unavailable",
                    "index maintenance deferred"
                );
            })?;
            if stop.is_cancelled() || payloads.has_changed().unwrap_or(true) {
                return Ok(());
            }
            let start = Instant::now();
            let outcome = pool.rebuild(&index, free).await;
            stats.record("reindex", index.name(), start, outcome);
        }
    }
    Ok(())
}

async fn free_space(root: &Path) -> Result<u64> {
    let dir = root.to_owned();
    let free = spawn_blocking(move || available(&dir)).await??;
    anyhow::ensure!(free > 0, "cannot confirm available space for data and WAL");
    Ok(free)
}

impl Stats {
    fn delay(&self, failed: bool) -> i64 {
        if failed || self.retry { RETRY } else { WEEK }
    }

    fn error(
        &mut self,
        operation: &'static str,
        relation: &str,
        start: Instant,
        error: &anyhow::Error,
    ) {
        self.errors += 1;
        // Log SQLSTATE only. A server message can contain SQL or user data.
        let code = error
            .downcast_ref::<sea_orm::sqlx::Error>()
            .and_then(|e| e.as_database_error())
            .and_then(|e| e.code());
        let reason = code.as_deref().unwrap_or("maintenance_error");
        self.retry |= pioneer_postgres_pools::is_anyhow_database_transient_access(error)
            || matches!(reason.get(..2), Some("08" | "53" | "57" | "58"))
            || matches!(
                error.downcast_ref::<sea_orm::sqlx::Error>(),
                Some(sea_orm::sqlx::Error::Io(_))
            );
        warn!(
            operation,
            relation,
            reason,
            elapsed_ms = start.elapsed().as_millis() as u64,
            "physical maintenance failed"
        );
    }

    fn record(
        &mut self,
        operation: &'static str,
        relation: &str,
        start: Instant,
        result: Result<Outcome>,
    ) {
        let elapsed_ms = start.elapsed().as_millis() as u64;
        match result {
            Ok(Outcome::Rebuilt { before, after }) => {
                if operation == "repack" {
                    self.repacked += 1;
                } else {
                    self.rebuilt += 1;
                }
                self.saved_bytes += before - after;
                info!(
                    operation,
                    relation,
                    before,
                    after,
                    saved_bytes = before - after,
                    elapsed_ms,
                    "physical maintenance complete"
                );
            }
            Ok(Outcome::Deferred(reason)) => {
                self.deferred += 1;
                self.retry = true;
                warn!(
                    operation,
                    relation, reason, elapsed_ms, "physical maintenance deferred"
                );
            }
            Ok(Outcome::NeedsReview(reason)) => {
                self.review += 1;
                warn!(
                    operation,
                    relation, elapsed_ms, reason, "physical maintenance requires review"
                );
            }
            Err(error) => self.error(operation, relation, start, &error),
        }
    }
}

async fn repack_tables(
    pool: &PhysicalMaintenance,
    root: &Path,
    stop: &CancellationToken,
    stats: &mut Stats,
    payloads: &watch::Receiver<Option<i64>>,
) -> Result<()> {
    let interrupted = || stop.is_cancelled() || payloads.has_changed().unwrap_or(true);
    let mut cursor = 0;
    let mut ranked = Vec::new();
    while !interrupted() {
        let page = pool.tables(cursor, MIN_REPACK).await?;
        if page.is_empty() {
            break;
        }
        for table in page {
            if interrupted() {
                return Ok(());
            }
            cursor = table.oid;
            if !table.clean {
                stats.review += 1;
                warn!(
                    relation = table.name,
                    reason = "invalid_index_or_tablespace",
                    "repack skipped"
                );
                continue;
            }
            stats.tables_checked += 1;
            let started = Instant::now();
            match pool.table_gain(&table).await {
                Ok(gain) if gain >= MIN_REPACK => ranked.push((gain, table)),
                Ok(gain) => tracing::debug!(
                    relation = table.name,
                    bytes = table.bytes,
                    gain,
                    reason = "below_threshold",
                    "repack skipped"
                ),
                Err(error) => stats.error("inspect_table", &table.name, started, &error),
            }
        }
    }
    ranked.sort_unstable_by_key(|(gain, _)| std::cmp::Reverse(*gain));
    for (_, table) in ranked {
        if interrupted() {
            return Ok(());
        }
        let free = free_space(root).await.inspect_err(|_| {
            warn!(
                relation = table.name,
                reason = "space_unavailable",
                "repack deferred"
            );
        })?;
        if interrupted() {
            return Ok(());
        }
        let start = Instant::now();
        let result = pool.repack(&table, free).await;
        stats.record("repack", &table.name, start, result);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
