use pioneer_crud_access::authorization_scope::list_running_task_scopes;
use pioneer_postgres_pools::PostgresDatabase;
use pioneer_protocol::PrincipalId;
use sea_orm::ConnectionTrait;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

#[tokio::test]
async fn tree_task_activity_is_a_bounded_read_without_history_or_conversation_status() {
    pioneer_postgres_test::with_database(async |fixture| {
        let thread_id = "thr_task".to_owned();
        let mut writer = fixture.connection().clone();
        writer
            .execute_unprepared(
                "INSERT INTO workspace (id, name, is_active, is_current)
                     VALUES ('ws_task', 'Tasks', TRUE, FALSE);
                 INSERT INTO thread (id, workspace_id, preview, mode, model, model_provider,
                                     status, origin_kind, created_by_actor_kind)
                     VALUES ('thr_task', 'ws_task', '', 'agent', 'gpt-5.4', 'openai',
                             'idle', 'user', 'system');
                 INSERT INTO task (id, workspace_id, owner_kind, owner_id, created_by_thread_id,
                                   executor_kind, status, title, goal)
                     VALUES ('task_0000000000000001', 'ws_task', 'thread', 'thr_task', 'thr_task',
                             'agent', 'scheduled', 'Check weather', 'Send the daily weather summary');
                 INSERT INTO task_run (id, task_id, run_group_id, run_number, status, executor_kind)
                     VALUES ('run_00000000000000001', 'task_0000000000000001',
                             'run_00000000000000001', 1, 'running', 'agent')",
            )
            .await?;
        let mut reader = fixture.connect_read_only().await?;
        let counter = Arc::new(AtomicU64::new(0));
        for connection in [&mut writer, &mut reader] {
            let counter = Arc::clone(&counter);
            connection.set_metric_callback(move |_| {
                counter.fetch_add(1, Ordering::Relaxed);
            });
        }
        let db = PostgresDatabase::new(reader, writer);
        let principal = PrincipalId::new("P00000000000000000001").unwrap();
        counter.store(0, Ordering::Relaxed);
        let page = list_running_task_scopes(
            &db,
            "ws_task",
            &[thread_id.clone(), "missing-thread".into()],
            &principal,
            "",
        )
        .await
        .unwrap();
        assert_eq!(
            counter.load(Ordering::Relaxed),
            2,
            "thin discovery and one bounded scope SELECT"
        );
        let filtered = list_running_task_scopes(
            &db,
            "ws_task",
            &["missing-thread".into()],
            &principal,
            "",
        )
        .await
        .unwrap();
        assert!(filtered.scopes.is_empty());
        assert!(filtered.after_task_id.is_none(), "unrelated roots must not advance the delta cursor");
        assert_eq!(page.scopes.len(), 1);
        assert_eq!(
            page.scopes[0].0.root_thread_id.as_deref(),
            Some(thread_id.as_str())
        );
        assert!(
            list_running_task_scopes(
                &db.maintenance(),
                "ws_task",
                &[thread_id],
                &principal,
                page.after_task_id.as_deref().unwrap()
            )
            .await
            .unwrap()
            .scopes
            .is_empty()
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn canonical_run_records_thread_activity_and_rolls_back_with_run_status() {
    use pioneer_crud_access::{
        membership::thread_activity_candidates, task_activity::legacy_task_activity,
    };
    use sea_orm::{
        TransactionTrait,
        sea_query::{Expr, ExprTrait, Query},
    };

    pioneer_postgres_test::with_database(async |fixture| {
        let writer = fixture.connection();
        writer.execute_unprepared(
            "INSERT INTO workspace (id, name, is_active, is_current)
                 VALUES ('ws_recent', 'Recent', TRUE, FALSE);
             INSERT INTO thread (id, workspace_id, preview, mode, model, model_provider,
                                 status, origin_kind, created_by_actor_kind)
                 VALUES ('root_recent', 'ws_recent', '', 'agent', 'm', 'p', 'idle', 'user', 'system');
             INSERT INTO task (id, workspace_id, owner_kind, owner_id, created_by_thread_id,
                               executor_kind, status, title, goal)
                 VALUES ('task_recent', 'ws_recent', 'thread', 'root_recent', 'root_recent',
                         'agent', 'scheduled', 'Recent task', 'Record activity');
             INSERT INTO task_run (id, task_id, run_group_id, run_number, status, executor_kind, started_at)
                 VALUES ('run_recent', 'task_recent', 'run_recent', 1, 'running', 'agent', to_timestamp(1000));"
        ).await?;

        let reader = fixture.connect_read_only().await?;
        let running = thread_activity_candidates(&reader, "ws_recent", None, None, None).await?;
        assert_eq!(running, vec![("root_recent".to_owned(), Some(1000))]);

        writer.execute_unprepared(
            "UPDATE thread SET name = 'Renamed', updated_at = to_timestamp(2000) WHERE id = 'root_recent'"
        ).await?;
        assert_eq!(thread_activity_candidates(&reader, "ws_recent", None, None, None).await?, running);

        writer.execute_unprepared(
            "INSERT INTO task_run (id, task_id, run_group_id, run_number, status, executor_kind)
                VALUES ('queued_recent', 'task_recent', 'queued_recent', 2, 'queued', 'agent'),
                       ('claim_recent', 'task_recent', 'claim_recent', 3, 'queued', 'agent');
             UPDATE task_run SET status = 'cancelled', completed_at = to_timestamp(4000)
                 WHERE id = 'queued_recent';"
        ).await?;
        assert_eq!(thread_activity_candidates(&reader, "ws_recent", None, None, None).await?, running);
        let roots = ["root_recent".to_owned()];
        assert_eq!(legacy_task_activity(&reader, "ws_recent", &roots, 0).await?["root_recent"], 1000);

        let transaction = writer.begin().await?;
        let update = Query::update().table("task_run")
            .value("status", "succeeded")
            .value("completed_at", Expr::cust("to_timestamp(3000)"))
            .and_where(Expr::col("id").eq("run_recent"))
            .to_owned();
        transaction.execute(&update).await?;
        assert_eq!(
            thread_activity_candidates(&transaction, "ws_recent", None, None, None).await?,
            vec![("root_recent".to_owned(), Some(3000))]
        );
        transaction.rollback().await?;
        assert_eq!(thread_activity_candidates(&reader, "ws_recent", None, None, None).await?, running);
        writer.execute_unprepared(
            "UPDATE task_run SET status = 'starting', heartbeat_at = to_timestamp(5000), updated_at = to_timestamp(5000)
                 WHERE id = 'claim_recent';
             UPDATE task_run SET status = 'cancelled', completed_at = to_timestamp(6000)
                 WHERE id = 'claim_recent';"
        ).await?;
        assert_eq!(
            thread_activity_candidates(&reader, "ws_recent", None, None, None).await?,
            vec![("root_recent".to_owned(), Some(6000))]
        );
        assert_eq!(legacy_task_activity(&reader, "ws_recent", &roots, 0).await?["root_recent"], 6000);
        Ok(())
    }).await.unwrap();
}
