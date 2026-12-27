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
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

const RETRY: i64 = 3600;
const WEEK: i64 = 7 * 24 * RETRY;
const MARKER: &str = "index-maintenance.next";

fn deadline(root: &Path, now: i64) -> io::Result<i64> {
    let contents = match std::fs::read_to_string(root.join(MARKER)) {
        Ok(text) => text,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(now),
        Err(err) => return Err(err),
    };
    Ok(contents
        .trim()
        .parse()
        .ok()
        .filter(|t| (now..=now + WEEK).contains(t))
        .unwrap_or(now))
}

async fn save(root: PathBuf, next: i64) -> Result<()> {
    spawn_blocking(move || -> io::Result<()> {
        let mut marker = tempfile::NamedTempFile::new_in(&root)?;
        writeln!(marker, "{next}")?;
        marker.as_file().sync_all()?;
        marker.persist(root.join(MARKER))?;
        Ok(())
    })
    .await??;
    Ok(())
}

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
    stop: CancellationToken,
) {
    let Ok(pool) = PhysicalMaintenance::open(options, control, stop.clone()).await else {
        warn!("index maintenance pool unavailable");
        return;
    };
    let dir = root.clone();
    let mut next = spawn_blocking(move || deadline(&dir, Utc::now().timestamp()))
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = wait_for_unix_deadline(next) => {}
        }
        let start = Instant::now();
        // Record a fallback before the first SQL call so short-lived processes
        // do not repeatedly scan the same indexes on startup.
        next = Utc::now().timestamp() + RETRY;
        if save(root.clone(), next).await.is_err() {
            warn!(next, "cannot persist index maintenance deadline");
            continue;
        }
        let mut stats = Stats::default();
        let failed = pass(&pool, &root, &stop, &mut stats).await.is_err();
        if stop.is_cancelled() {
            if failed || stats.review > 0 || stats.errors > 0 {
                warn!(
                    review = stats.review,
                    errors = stats.errors,
                    "index maintenance interrupted during shutdown"
                );
            }
            break;
        }
        // A deferred or broken individual index must not trigger another
        // multi-gigabyte scan of the entire database every hour.
        next = Utc::now().timestamp() + if failed { RETRY } else { WEEK };
        if save(root.clone(), next).await.is_err() {
            warn!(next, "cannot persist index maintenance deadline");
        }
        if failed || stats.review > 0 || stats.errors > 0 {
            warn!(
                failed,
                review = stats.review,
                errors = stats.errors,
                "index maintenance incomplete"
            );
        }
        info!(
            checked = stats.checked,
            rebuilt = stats.rebuilt,
            deferred = stats.deferred,
            saved_bytes = stats.saved_bytes,
            elapsed_ms = start.elapsed().as_millis() as u64,
            next,
            "index maintenance pass finished"
        );
    }
    pool.close().await;
}

#[derive(Default)]
struct Stats {
    checked: usize,
    rebuilt: usize,
    deferred: usize,
    review: usize,
    errors: usize,
    saved_bytes: i64,
}

async fn pass(
    pool: &PhysicalMaintenance,
    root: &Path,
    stop: &CancellationToken,
    stats: &mut Stats,
) -> Result<()> {
    if stop.is_cancelled() {
        return Ok(());
    }
    let through = pool.prepare().await.inspect_err(|_| {
        warn!("index maintenance setup failed, check bundled storage and pgstattuple");
    })?;
    let mut cursor = 0;
    while !stop.is_cancelled() {
        let page = pool.page(cursor, through).await?;
        let Some(last) = page.last() else {
            break;
        };
        cursor = last.oid();
        let mut ranked = Vec::new();
        for index in page {
            if stop.is_cancelled() {
                return Ok(());
            }
            if !index.clean() {
                stats.review += 1;
                continue;
            }
            stats.checked += 1;
            match pool.estimate(&index).await {
                Ok(Some(gain)) => ranked.push((gain, index)),
                Ok(None) => {}
                Err(_) => stats.errors += 1,
            }
            tokio::task::yield_now().await;
        }
        ranked.sort_unstable_by_key(|(gain, _)| std::cmp::Reverse(*gain));
        for (_, index) in ranked {
            tokio::select! {
                _ = stop.cancelled() => return Ok(()),
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
            }
            let dir = root.to_owned();
            let free = spawn_blocking(move || available(&dir)).await??;
            if free == 0 {
                warn!(
                    "index maintenance deferred, cannot confirm local free space for data and WAL"
                );
                return Ok(());
            }
            if stop.is_cancelled() {
                return Ok(());
            }
            match pool.rebuild(&index, free).await {
                Ok(Outcome::Rebuilt(saved)) => {
                    stats.rebuilt += 1;
                    stats.saved_bytes += saved;
                }
                Ok(Outcome::Deferred) => stats.deferred += 1,
                Ok(Outcome::NeedsReview) => stats.review += 1,
                Err(_) => stats.errors += 1,
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
