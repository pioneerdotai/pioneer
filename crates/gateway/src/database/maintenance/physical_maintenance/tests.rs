use super::*;
use pioneer_postgres_test::with_empty_database;
use sea_orm::{ConnectionTrait, sqlx};

#[tokio::test]
async fn deadline_survives_restart_and_collapses_missed_or_invalid_schedules() -> Result<()> {
    let root = tempfile::tempdir()?;
    let now = Utc::now().timestamp();
    assert_eq!(deadline(root.path(), now)?, now);
    for delay in [RETRY, WEEK, -1, WEEK + 1] {
        save(root.path().to_owned(), now + delay).await?;
        assert_eq!(
            deadline(root.path(), now)?,
            if (0..=WEEK).contains(&delay) {
                now + delay
            } else {
                now
            }
        );
    }
    std::fs::write(root.path().join(MARKER), "invalid")?;
    assert_eq!(deadline(root.path(), now)?, now);
    Ok(())
}

#[cfg(unix)]
#[test]
fn relocated_wal_is_not_admitted() -> Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir_all(root.path().join("data/base"))?;
    std::os::unix::fs::symlink("base", root.path().join("data/pg_wal"))?;
    assert_eq!(available(root.path())?, 0);
    Ok(())
}

#[tokio::test]
async fn skipped_table_does_not_block_healthy_table_or_trigger_another_pass_on_restart()
-> Result<()> {
    with_empty_database(async |db| {
        let root = tempfile::tempdir()?;
        for subdir in ["data/base", "data/pg_wal"] {
            std::fs::create_dir_all(root.path().join(subdir))?;
        }
        let connection = db.connection();
        connection
            .execute_unprepared(
                "CREATE TABLE blocked (i bigint PRIMARY KEY);
                 CREATE TABLE healthy (i bigint PRIMARY KEY);
                 INSERT INTO blocked SELECT generate_series(1,80000);
                 INSERT INTO healthy SELECT * FROM blocked;
                 DELETE FROM healthy WHERE i % 5 <> 0",
            )
            .await?;
        connection
            .execute_unprepared("VACUUM ANALYZE healthy")
            .await?;
        assert!(
            connection
                .execute_unprepared("CREATE UNIQUE INDEX CONCURRENTLY bad ON blocked ((i % 2))")
                .await
                .is_err()
        );
        let options = ConnectOptions::new(db.url().to_string());
        let control = PostgresDatabase::from(connection.clone());
        let stop = CancellationToken::new();
        let pool =
            PhysicalMaintenance::open(options.clone(), control.clone(), stop.clone()).await?;
        let mut stats = Stats::default();
        pass(&pool, root.path(), &stop, &mut stats).await?;
        assert!(stats.review > 0);
        assert_eq!(stats.rebuilt, 1);
        assert!(stats.saved_bytes > 0);
        pool.close().await;

        let start = Utc::now().timestamp();
        let stop = CancellationToken::new();
        let wait = async {
            loop {
                if deadline(root.path(), Utc::now().timestamp())? > start + WEEK - 60 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            stop.cancel();
            Ok::<_, io::Error>(())
        };
        let (_, result) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(
                run(
                    options.clone(),
                    control.clone(),
                    root.path().to_owned(),
                    stop.clone()
                ),
                wait
            )
        })
        .await?;
        result?;
        let recorded = std::fs::read(root.path().join(MARKER))?;
        connection
            .execute_unprepared("DROP EXTENSION pgstattuple")
            .await?;
        let stop = CancellationToken::new();
        tokio::join!(
            run(options, control, root.path().to_owned(), stop.clone()),
            async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                stop.cancel();
            }
        );
        assert_eq!(std::fs::read(root.path().join(MARKER))?, recorded);
        let untouched: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS (SELECT FROM pg_extension WHERE extname='pgstattuple')
                 AND NOT EXISTS (SELECT FROM pg_stat_activity WHERE datname=current_database()
                     AND application_name='pioneer_gateway_maintenance')",
        )
        .fetch_one(connection.get_postgres_connection_pool())
        .await?;
        assert!(untouched);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn shutdown_joins_current_swap_and_stops_before_the_next_index() -> Result<()> {
    use crate::post_startup::PostStartupSupervisor;
    with_empty_database(async |db| {
        let root = tempfile::tempdir()?;
        for subdir in ["data/base", "data/pg_wal"] {
            std::fs::create_dir_all(root.path().join(subdir))?;
        }
        let connection = db.connection();
        connection
            .execute_unprepared(
                "CREATE TABLE busy (i bigint PRIMARY KEY);
             CREATE INDEX reverse_i ON busy (i DESC);
             INSERT INTO busy SELECT generate_series(1,90000);
             DELETE FROM busy WHERE i % 5 <> 0",
            )
            .await?;
        connection.execute_unprepared("VACUUM ANALYZE busy").await?;
        let observer = connection.get_postgres_connection_pool();
        let originals: Vec<i64> = sqlx::query_scalar(
            "SELECT indexrelid::bigint FROM pg_index WHERE indrelid='busy'::regclass",
        )
        .fetch_all(observer)
        .await?;
        let mut snapshot = observer.acquire().await?;
        sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *snapshot)
            .await?;
        sqlx::query("SELECT 1").execute(&mut *snapshot).await?;

        let options = ConnectOptions::new(db.url().to_string());
        let dir = root.path().to_owned();
        let control = PostgresDatabase::from(connection.clone());
        let mut supervisor = PostStartupSupervisor::start(move |scope| async move {
            scope.spawn(run(options, control, dir, scope.cancellation()));
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            while !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT FROM pg_stat_progress_create_index
                 WHERE datname=current_database() AND phase='waiting for old snapshots')",
            )
            .fetch_one(observer)
            .await?
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<_, sqlx::Error>(())
        })
        .await??;

        // An interactive write still succeeds while REINDEX waits. Shutdown
        // must keep the physical connection alive until the swap finishes.
        connection
            .execute_unprepared("INSERT INTO busy VALUES (1)")
            .await?;
        let release = async {
            tokio::time::sleep(Duration::from_millis(80)).await;
            sqlx::query("ROLLBACK").execute(&mut *snapshot).await
        };
        let (_, released) = tokio::join!(supervisor.shutdown(), release);
        released?;
        let state: (i64, i64, bool) = sqlx::query_as(
            "SELECT count(*), count(*) FILTER (WHERE indexrelid::bigint = ANY($1)),
                    bool_and(indisvalid AND indisready AND indislive)
             FROM pg_index WHERE indrelid='busy'::regclass",
        )
        .bind(originals)
        .fetch_one(observer)
        .await?;
        assert_eq!(state, (2, 1, true));
        let now = Utc::now().timestamp();
        assert!((now + RETRY - 60..=now + RETRY).contains(&deadline(root.path(), now)?));
        Ok(())
    })
    .await
}
