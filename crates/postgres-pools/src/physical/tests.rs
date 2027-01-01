use super::*;
use pioneer_postgres_test::{TestDatabase, with_empty_database};
use sea_orm::ConnectionTrait;

async fn open(db: &TestDatabase) -> Result<PhysicalMaintenance> {
    PhysicalMaintenance::open(
        ConnectOptions::new(db.url().to_string()),
        db.connection().clone().into(),
        CancellationToken::new(),
    )
    .await
}

async fn sparse(db: &TestDatabase) -> Result<()> {
    db.connection()
        .execute_unprepared(
            "CREATE TABLE items (id bigint PRIMARY KEY, label text);
         CREATE TABLE refs (item bigint REFERENCES items(id));
         CREATE INDEX \"quoted ; name\" ON items (lower(label)) WITH (fillfactor=80) WHERE id > 0;
         INSERT INTO items SELECT i, md5(i::text) FROM generate_series(1,90000) i;
         INSERT INTO refs VALUES (5);
         DELETE FROM items WHERE id % 5 <> 0",
        )
        .await?;
    db.connection()
        .execute_unprepared("VACUUM ANALYZE items")
        .await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_swaps_preserve_constraints_and_do_not_use_application_capacity() -> Result<()> {
    with_empty_database(async |db| {
        sparse(db).await?;
        let reader = db
            .connect_with_options(|o| {
                o.max_connections(1).map_sqlx_postgres_opts(|opts| {
                    opts.options([("default_transaction_read_only", "on")])
                });
            })
            .await?;
        let writer = db.connect_with_limit(1).await?;
        let _read = reader.get_postgres_connection_pool().acquire().await?;
        let _write = writer.get_postgres_connection_pool().acquire().await?;
        let pool = open(db).await?;
        assert_eq!(pool.pool.size(), 0);
        let through = pool.prepare().await?;
        let indexes = pool.page(0, through).await?;
        assert_eq!(indexes.len(), 2);
        {
            let mut conn = pool.pool.acquire().await?;
            let _command = LongCommand::begin(&pool, &mut conn).await?;
            let budgets: bool = sqlx::query_scalar(
                "SELECT current_setting('statement_timeout') = '1h'
                    AND current_setting('lock_timeout') = '3s'",
            )
            .fetch_one(&mut *conn)
            .await?;
            assert!(budgets);
            sqlx::query("RESET statement_timeout")
                .execute(&mut *conn)
                .await?;
        }
        assert_eq!(pool.pool.size(), 1);
        assert_eq!(pool.pool.options().get_max_connections(), 1);
        let stopped = open(db).await?;
        stopped.stop.cancel();
        assert!(matches!(
            stopped.rebuild(&indexes[0], u64::MAX).await?,
            Outcome::Deferred(_)
        ));
        assert_eq!(stopped.pool.size(), 0);
        stopped.close().await;
        for index in &indexes {
            assert!(pool.estimate(index).await?.is_some());
            let restored: bool =
                sqlx::query_scalar("SELECT current_setting('statement_timeout') = '20s'")
                    .fetch_one(&pool.pool)
                    .await?;
            assert!(restored);
            assert!(matches!(
                pool.rebuild(index, index.required_space() - 1).await?,
                Outcome::Deferred(_)
            ));
            let outcome = pool.rebuild(index, u64::MAX).await?;
            assert!(matches!(
                outcome, Outcome::Rebuilt { before, after } if before - after >= MIN_GAIN
            ));
            assert!(matches!(
                pool.rebuild(index, u64::MAX).await?,
                Outcome::Deferred(_)
            ));
        }
        assert!(pool.page(0, through).await?.is_empty());
        for index in pool.page(0, pool.prepare().await?).await? {
            assert!(pool.estimate(&index).await?.is_none());
        }
        assert!(
            db.connection()
                .execute_unprepared("INSERT INTO items VALUES (5, 'x')")
                .await
                .is_err()
        );
        assert!(
            db.connection()
                .execute_unprepared("DELETE FROM items WHERE id = 5")
                .await
                .is_err()
        );
        pool.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn busy_owner_defers_but_a_slow_snapshot_can_finish() -> Result<()> {
    with_empty_database(async |db| {
        sparse(db).await?;
        let pool = open(db).await?;
        let through = pool.prepare().await?;
        let index = &pool.page(0, through).await?[0];
        let mut owner = db
            .connection()
            .get_postgres_connection_pool()
            .acquire()
            .await?;
        sqlx::query("SELECT pg_advisory_lock(1885957998, 1)")
            .execute(&mut *owner)
            .await?;
        assert!(matches!(
            pool.rebuild(index, u64::MAX).await?,
            Outcome::Deferred(_)
        ));
        owner.close().await?;
        // The short lock budget belongs to the catalog only. Delay release
        // until the concurrent build has actually reached its snapshot wait.
        let observer = db.connection().get_postgres_connection_pool();
        let mut reader = observer.acquire().await?;
        sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *reader)
            .await?;
        sqlx::query("SELECT * FROM refs")
            .execute(&mut *reader)
            .await?;
        let release = async {
            while !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT FROM pg_stat_progress_create_index
                 WHERE datname=current_database() AND relid='items'::regclass
                 AND phase='waiting for old snapshots')",
            )
            .fetch_one(observer)
            .await?
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            tokio::time::sleep(Duration::from_millis(3200)).await;
            sqlx::query("ROLLBACK").execute(&mut *reader).await?;
            Ok::<_, anyhow::Error>(())
        };
        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::try_join!(pool.rebuild(index, u64::MAX), release)
        })
        .await??;
        assert!(matches!(outcome, Outcome::Rebuilt { .. }));
        assert!(
            pool.page(0, pool.prepare().await?)
                .await?
                .iter()
                .all(Index::clean)
        );
        pool.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn shutdown_cancels_a_blocked_rebuild_and_waits_for_the_server() -> Result<()> {
    with_empty_database(async |db| {
        sparse(db).await?;
        let pool = open(db).await?;
        let through = pool.prepare().await?;
        let index = &pool.page(0, through).await?[0];
        let observer = db.connection().get_postgres_connection_pool();

        // Hold an unrelated old snapshot past the shutdown grace period. Neither
        // server timeout can expire inside the test's outer deadline.
        sqlx::query("SET lock_timeout = '45s'")
            .execute(&pool.pool)
            .await?;
        let mut snapshot = observer.acquire().await?;
        sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *snapshot)
            .await?;
        sqlx::query("SELECT * FROM refs")
            .execute(&mut *snapshot)
            .await?;
        let stop = async {
            while !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT FROM pg_stat_progress_create_index
                 WHERE datname = current_database() AND relid = 'items'::regclass
                   AND phase = 'waiting for old snapshots')",
            )
            .fetch_one(observer)
            .await?
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            pool.stop.cancel();
            Ok::<_, anyhow::Error>(())
        };
        let result = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::try_join!(pool.rebuild(index, u64::MAX), stop)
        })
        .await;
        sqlx::query("ROLLBACK").execute(&mut *snapshot).await?;
        let (outcome, ()) = result??;
        assert!(matches!(outcome, Outcome::NeedsReview("invalid_index")));
        let original_usable: bool = sqlx::query_scalar(
            "SELECT indisvalid AND indisready AND indislive
             FROM pg_index WHERE indexrelid = $1::bigint::oid",
        )
        .bind(index.oid)
        .fetch_one(observer)
        .await?;
        assert!(original_usable);
        assert!(pool.page(0, through).await?.iter().all(|i| !i.clean()));
        pool.close().await;
        // A fresh owner must quarantine the invalid sibling after restart.
        let pool = open(db).await?;
        assert!(matches!(
            pool.rebuild(index, u64::MAX).await?,
            Outcome::NeedsReview("invalid_index")
        ));
        db.connection()
            .execute_unprepared("INSERT INTO items VALUES (1,'ok')")
            .await?;
        pool.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn unexpected_extension_location_rolls_back_private_schema() -> Result<()> {
    with_empty_database(async |db| {
        db.connection()
            .execute_unprepared("CREATE EXTENSION pgstattuple WITH SCHEMA public")
            .await?;
        let pool = open(db).await?;
        assert!(pool.prepare().await.is_err());
        let absent: bool =
            sqlx::query_scalar("SELECT to_regnamespace('pioneer_maintenance') IS NULL")
                .fetch_one(&pool.pool)
                .await?;
        assert!(absent);
        pool.close().await;
        Ok(())
    })
    .await
}

#[test]
fn admission_uses_absolute_bytes_even_for_large_indexes_and_empty_trees() {
    const GIB: i64 = 1 << 30;
    let pages = 10 * GIB / 8192;
    assert_eq!(
        projected_gain(pages, 0, 81.0, 90, 8192, 10 * GIB),
        Some(GIB)
    );
    assert_eq!(
        projected_gain(0, 128, f64::NAN, 90, 8192, 129 * 8192),
        Some(MIN_GAIN)
    );
    assert_eq!(projected_gain(0, 127, f64::NAN, 90, 8192, 128 * 8192), None);
    assert_eq!(projected_gain(pages, 0, 80.0, 80, 8192, 10 * GIB), None);
}

#[tokio::test]
async fn concurrent_repack_includes_toast_revalidates_and_keeps_constraints() -> Result<()> {
    with_empty_database(async |db| {
        let connection = db.connection();
        connection
            .execute_unprepared(
                r#"CREATE TABLE "odd ; table" (id int PRIMARY KEY, body text);
               ALTER TABLE "odd ; table" ALTER COLUMN body SET STORAGE EXTERNAL;
               INSERT INTO "odd ; table" SELECT n,repeat('a',5000) FROM generate_series(1,2000) n;
               DELETE FROM "odd ; table" WHERE id % 10 <> 0"#,
            )
            .await?;
        connection
            .execute_unprepared("CREATE TABLE no_identity (id int)")
            .await?;
        let pool = open(db).await?;
        pool.prepare().await?;
        assert!(pool.tables(0, 128 << 20).await?.is_empty());
        let tables = pool.tables(0, 1 << 20).await?;
        assert_eq!(tables.len(), 1);
        let table = &tables[0];
        assert!(pool.tables(table.oid, 0).await?.is_empty());
        assert!(pool.table_gain(table).await? > (5 << 20));
        assert!(matches!(
            pool.repack(table, 0).await?,
            Outcome::Deferred("insufficient_space")
        ));
        assert!(matches!(
            pool.repack(table, u64::MAX).await?,
            Outcome::Rebuilt { before, after } if before > after
        ));
        assert!(matches!(
            pool.repack(table, u64::MAX).await?,
            Outcome::Deferred("table_changed")
        ));
        let valid: bool = sqlx::query_scalar(
            r#"SELECT count(*)=200 AND bool_and(body=repeat('a',5000)) FROM "odd ; table""#,
        )
        .fetch_one(connection.get_postgres_connection_pool())
        .await?;
        assert!(valid);
        assert!(
            connection
                .execute_unprepared(r#"INSERT INTO "odd ; table" VALUES (10,'duplicate')"#)
                .await
                .is_err()
        );
        pool.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn snapshots_and_live_operators_defer_repack_without_blocking_application_writes()
-> Result<()> {
    use sea_orm::{IsolationLevel, TransactionTrait};

    with_empty_database(async |db| {
        sparse(db).await?;
        let app = PostgresDatabase::new(db.connect_read_only().await?, db.connect().await?);
        let pool = PhysicalMaintenance::open(
            ConnectOptions::new(db.url().to_string()),
            app.clone(),
            CancellationToken::new(),
        )
        .await?;
        pool.prepare().await?;
        let tables = pool.tables(0, 0).await?;
        assert_eq!(tables.len(), 1); // refs has no replica identity
        let table = &tables[0];
        let read = app.maintenance().begin_read().await?;
        assert!(matches!(
            pool.repack(table, u64::MAX).await?,
            Outcome::Deferred("active_snapshot")
        ));
        read.commit().await?;
        let write = app
            .begin_with_config(Some(IsolationLevel::Serializable), None)
            .await?;
        assert!(matches!(
            pool.repack(table, u64::MAX).await?,
            Outcome::Deferred("active_snapshot")
        ));
        write.rollback().await?;

        let operator = db.connect_with_options(protect_operator).await?;
        operator.ping().await?;
        assert!(matches!(
            pool.repack(table, u64::MAX).await?,
            Outcome::Deferred("maintenance_busy")
        ));
        operator.close().await?;

        // A different session can still delay the final swap. The lock
        // timeout must leave the old file and its constraints usable.
        let observer = db.connection().get_postgres_connection_pool();
        let mut blocker = observer.begin().await?;
        sqlx::query("LOCK TABLE items IN ACCESS SHARE MODE")
            .execute(&mut *blocker)
            .await?;
        assert!(matches!(
            pool.repack(table, u64::MAX).await?,
            Outcome::Deferred("lock_timeout")
        ));
        assert!(!app.snapshots().protecting());
        app.execute_unprepared("INSERT INTO items VALUES (1, 'retained')")
            .await?;
        blocker.rollback().await?;
        assert!(matches!(
            pool.repack(table, u64::MAX).await?,
            Outcome::Rebuilt { .. }
        ));
        let retained: bool = sqlx::query_scalar("SELECT label='retained' FROM items WHERE id=1")
            .fetch_one(observer)
            .await?;
        assert!(retained);
        pool.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn new_fixed_snapshots_lock_the_target_before_the_first_query() -> Result<()> {
    use sea_orm::{DbBackend, IsolationLevel, Statement, TransactionOptions, TransactionTrait};

    with_empty_database(async |db| {
        db.connection()
            .execute_unprepared(
                "CREATE TABLE items (id int PRIMARY KEY); CREATE TABLE unrelated (id int)",
            )
            .await?;
        let app = PostgresDatabase::new(db.connect_read_only().await?, db.connect().await?);
        let snapshots = app.snapshots();
        assert!(snapshots.try_start("public.items"));
        let reader = app.begin_read().await?;
        let writer = app
            .maintenance()
            .begin_with_options(TransactionOptions {
                isolation_level: Some(IsolationLevel::Serializable),
                ..Default::default()
            })
            .await?;
        let unrelated = Statement::from_string(DbBackend::Postgres, "SELECT id FROM unrelated");
        reader.query_all_raw(unrelated.clone()).await?;
        writer.query_all_raw(unrelated).await?;
        let observer = db.connection().get_postgres_connection_pool();
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_locks WHERE database=(SELECT oid FROM pg_database
              WHERE datname=current_database()) AND relation='items'::regclass
              AND mode='AccessShareLock' AND granted",
        )
        .fetch_one(observer)
        .await?;
        assert_eq!(count, 2);
        app.execute_unprepared("INSERT INTO items VALUES (1)")
            .await?;
        writer.rollback().await?;
        drop(reader);
        snapshots.finish();
        assert!(snapshots.try_start("public.items"));
        snapshots.finish();
        Ok(())
    })
    .await
}

#[tokio::test]
async fn cancelled_reader_releases_registration_and_unknown_swap_stays_protected() -> Result<()> {
    with_empty_database(async |db| {
        let observer = db.connection().get_postgres_connection_pool();
        db.connection()
            .execute_unprepared("CREATE TABLE items(id int PRIMARY KEY)")
            .await?;
        let pool = open(db).await?;
        let snapshots = pool.control.snapshots();
        let mut owner = observer.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(1885957998, 1)")
            .execute(&mut *owner)
            .await?;
        sqlx::query("LOCK TABLE items IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *owner)
            .await?;
        assert!(snapshots.try_start("public.items"));
        {
            let read = pool.control.begin_read();
            tokio::pin!(read);
            let waiting = async {
                while !sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS (SELECT FROM pg_locks WHERE database=(SELECT oid FROM pg_database
                        WHERE datname=current_database()) AND relation='items'::regclass
                        AND mode='AccessShareLock' AND NOT granted)"
                ).fetch_one(observer).await? {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok::<_, sqlx::Error>(())
            };
            tokio::select! {
                _ = &mut read => panic!("reader bypassed swap"),
                result = tokio::time::timeout(Duration::from_secs(5), waiting) => result??,
            }
        }
        assert!(pool.prepare().await.is_err());
        assert!(snapshots.protecting());
        owner.rollback().await?;
        pool.prepare().await?;
        assert!(!snapshots.protecting());
        assert!(snapshots.try_start("public.items"));
        snapshots.finish();
        pool.close().await;
        Ok(())
    })
    .await
}
