use super::*;
use crate::message::agent_runtime::NativeTurnEventDeliveryWake;
use futures_util::FutureExt;
use pioneer_entity::turn_event_delivery::{self, Column, Entity};
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, QueryOrder, Set};

const LIVE: &str = pioneer_crud::NATIVE_TURN_EVENT_LIVE_CONSUMER;
const EPISODIC: &str = pioneer_crud::NATIVE_TURN_EVENT_EPISODIC_CONSUMER;
const THREAD: &str = "delivery-worker-thread";
const TURN: &str = "delivery-worker-turn";

async fn fixture() -> (MessageProcessor, Arc<CrudStore>, String) {
    let (workspaces, store, workspace) = setup_workspace_manager().await;
    let processor = MessageProcessor::with_agent_manager(
        Arc::new(ThreadManager::new("test-model", "openai")),
        Arc::new(AgentManager::new(test_provider(), test_tool_loop_config())),
        Arc::new(SessionManager::new()),
        workspaces,
        store.clone(),
    );
    processor
        .set_thread_episodic_ingestor_for_test(Arc::new(RecordingThreadEpisodicIngestor::default()))
        .await;
    materialize_thread_episodic_ingest_turn(&store, &workspace, THREAD, TURN).await;
    (processor, store, workspace)
}

async fn commit(store: &CrudStore, workspace: &str, item: &str) {
    store
        .materialize_native_agent_turn_event(
            pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(ItemCompletedNotification {
                workspace_id: workspace.into(),
                thread_id: THREAD.into(),
                turn_id: TURN.into(),
                item: TurnItem::AgentMessage {
                    id: item.into(),
                    text: item.into(),
                    phase: pioneer_protocol::AgentMessagePhase::FinalAnswer,
                    markdown: None,
                    markdown_version: None,
                },
            }),
            now_timestamp_secs(),
            None,
        )
        .await
        .unwrap();
}

fn wake(processor: &MessageProcessor, consumer: &str) -> Arc<NativeTurnEventDeliveryWake> {
    match consumer {
        LIVE => processor.native_turn_event_delivery_workers.live.clone(),
        EPISODIC => processor
            .native_turn_event_delivery_workers
            .episodic
            .clone(),
        _ => unreachable!(),
    }
}

async fn reached(
    barrier: &super::super::compaction_background::CompletedHistoryPreparationBarrier,
) {
    timeout(Duration::from_secs(10), barrier.wait_until_reached())
        .await
        .expect("production delivery worker must reach the requested boundary");
}

async fn idle(processor: &MessageProcessor) {
    timeout(Duration::from_secs(10), async {
        while !processor
            .native_turn_event_delivery_workers
            .tasks
            .is_empty()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("delivery workers must drain without another kick or recovery tick");
    for consumer in [LIVE, EPISODIC] {
        assert!(!wake(processor, consumer).running.load(Ordering::SeqCst));
    }
}

async fn rows(store: &CrudStore, consumer: &str) -> Vec<turn_event_delivery::Model> {
    Entity::find()
        .filter(Column::TurnId.eq(TURN))
        .filter(Column::Consumer.eq(consumer))
        .order_by_asc(Column::Sequence)
        .all(&store.database_connection())
        .await
        .unwrap()
}

#[pioneer_postgres_test::postgres_test]
async fn commit_after_empty_claim_retains_wake_for_each_consumer() {
    for consumer in [LIVE, EPISODIC] {
        let (processor, store, workspace) = fixture().await;
        let owner = wake(&processor, consumer);
        owner.claim_barrier.arm("empty");
        processor.kick_native_turn_event_deliveries();
        reached(&owner.claim_barrier).await;
        // The final empty claim has returned, but running still belongs to the
        // original worker. No periodic worker is started in this fixture.
        // Closing only the CLI manager is not delivery teardown.
        processor.shutdown_cli_runtime_manager().await;
        commit(&store, &workspace, "after-empty").await;
        let background = processor.scoped_for_background_reconciliation();
        for _ in 0..32 {
            background.kick_native_turn_event_deliveries();
        }
        owner.claim_barrier.release();
        idle(&processor).await;
        let delivered = rows(&store, consumer).await;
        assert_eq!(delivered.len(), 1);
        assert_eq!(delivered[0].status, "delivered");
        assert!(delivered[0].claim_token.is_none());
        processor.shutdown_resilience_workers().await;
    }
}

#[pioneer_postgres_test::postgres_test]
async fn released_owner_neither_steals_replacement_wake_nor_resets_its_running_bit() {
    for consumer in [LIVE, EPISODIC] {
        let (processor, store, workspace) = fixture().await;
        let owner = wake(&processor, consumer);
        owner.handoff_barrier.arm("released");
        processor.kick_native_turn_event_deliveries();
        reached(&owner.handoff_barrier).await;
        // Owner A has disarmed its guard and published running=false. Owner B
        // acquires that same state and then stops after its own empty claim.
        owner.claim_barrier.arm("empty");
        processor.kick_native_turn_event_deliveries();
        reached(&owner.claim_barrier).await;
        commit(&store, &workspace, "replacement-wake").await;
        processor.kick_native_turn_event_deliveries();
        owner.handoff_barrier.release();
        // B stays behind a barrier. Wait for A's future (and old Drop guard)
        // and the other consumer to finish, rather than sleeping for a guess.
        timeout(Duration::from_secs(10), async {
            while processor.native_turn_event_delivery_workers.tasks.len() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            owner.running.load(Ordering::SeqCst),
            "A's Drop must not release B"
        );
        owner.claim_barrier.release();
        idle(&processor).await;
        let delivered = rows(&store, consumer).await;
        assert_eq!(delivered.len(), 1);
        assert_eq!(
            delivered[0].status, "delivered",
            "A must not consume B's pending wake"
        );
        processor.shutdown_resilience_workers().await;
    }
}

#[derive(Default)]
struct BlockingIngestor {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    calls: TokioMutex<Vec<String>>,
}

#[async_trait]
impl ThreadEpisodicIngestor for BlockingIngestor {
    async fn ingest_committed_item(
        &self,
        item: ThreadEpisodicCommittedItem,
    ) -> anyhow::Result<ThreadEpisodicIngestionOutcome> {
        let first = {
            let mut calls = self.calls.lock().await;
            calls.push(item.item_id);
            calls.len() == 1
        };
        if first {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(ThreadEpisodicIngestionOutcome::Accepted)
    }
}

#[pioneer_postgres_test::postgres_test]
async fn blocked_episodic_effect_does_not_hold_next_live_batch() {
    let (processor, store, workspace) = fixture().await;
    let ingestor = Arc::new(BlockingIngestor::default());
    processor
        .set_thread_episodic_ingestor_for_test(ingestor.clone())
        .await;
    commit(&store, &workspace, "first").await;
    processor.kick_native_turn_event_deliveries();
    timeout(Duration::from_secs(10), ingestor.entered.notified())
        .await
        .unwrap();
    let live = wake(&processor, LIVE);
    // Finish the first LIVE batch before making a second batch runnable.
    timeout(Duration::from_secs(10), async {
        while live.running.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    live.claim_barrier.arm("empty");
    commit(&store, &workspace, "second").await;
    processor.kick_native_turn_event_deliveries();
    reached(&live.claim_barrier).await;
    let live_rows = rows(&store, LIVE).await;
    let episodic_rows = rows(&store, EPISODIC).await;
    assert_eq!(live_rows.len(), 2);
    assert!(live_rows.iter().all(|row| row.status == "delivered"));
    assert_eq!(
        episodic_rows
            .iter()
            .map(|row| row.status.as_str())
            .collect::<Vec<_>>(),
        ["delivering", "pending"]
    );
    assert_eq!(*ingestor.calls.lock().await, ["first"]);
    live.claim_barrier.release();
    ingestor.release.notify_one();
    idle(&processor).await;
    assert_eq!(*ingestor.calls.lock().await, ["first", "second"]);
    let episodic_rows = rows(&store, EPISODIC).await;
    assert!(episodic_rows.iter().all(|row| row.status == "delivered"));
    assert_eq!(
        live_rows
            .iter()
            .map(|row| &row.event_id)
            .collect::<Vec<_>>(),
        episodic_rows
            .iter()
            .map(|row| &row.event_id)
            .collect::<Vec<_>>()
    );
    processor.shutdown_resilience_workers().await;
}

#[pioneer_postgres_test::postgres_test]
async fn exhausted_quantum_hands_causal_remainder_to_each_consumer_without_a_new_kick() {
    let (processor, store, workspace) = fixture().await;
    for index in 0..129 {
        commit(&store, &workspace, &format!("quantum-{index}")).await;
    }
    for consumer in [LIVE, EPISODIC] {
        wake(&processor, consumer).claim_barrier.arm("quantum");
    }
    processor.kick_native_turn_event_deliveries();
    for consumer in [LIVE, EPISODIC] {
        let owner = wake(&processor, consumer);
        reached(&owner.claim_barrier).await;
        let before = rows(&store, consumer).await;
        // Causal eligibility admits one head per turn/consumer per batch.
        assert_eq!(
            before
                .iter()
                .filter(|row| row.status == "delivered")
                .count(),
            128
        );
        assert_eq!(before.last().unwrap().status, "pending");
    }
    for consumer in [LIVE, EPISODIC] {
        wake(&processor, consumer).claim_barrier.release();
    }
    idle(&processor).await;
    for consumer in [LIVE, EPISODIC] {
        let delivered = rows(&store, consumer).await;
        assert_eq!(delivered.len(), 129);
        assert!(
            delivered
                .iter()
                .all(|row| row.status == "delivered" && row.attempt_count == 0)
        );
    }
    processor.shutdown_resilience_workers().await;
}

#[pioneer_postgres_test::postgres_test]
async fn periodic_and_commit_kicks_share_consumer_owners() {
    let (processor, store, workspace) = fixture().await;
    let processor = Arc::new(processor);
    processor.arm_completed_history_preparation_barrier("__event_delivery_recovery_before_kick__");
    let periodic = tokio::spawn(MessageProcessor::run_projection_delivery_resilience_worker(
        Arc::downgrade(&processor),
    ));
    timeout(
        Duration::from_secs(10),
        processor.wait_for_completed_history_preparation_barrier(),
    )
    .await
    .unwrap();
    for consumer in [LIVE, EPISODIC] {
        wake(&processor, consumer).claim_barrier.arm("empty");
    }
    processor.kick_native_turn_event_deliveries();
    for consumer in [LIVE, EPISODIC] {
        reached(&wake(&processor, consumer).claim_barrier).await;
    }
    commit(&store, &workspace, "periodic-and-commit").await;
    processor.kick_native_turn_event_deliveries();
    processor.release_completed_history_preparation_barrier();
    // Wait until the real periodic loop gets back to the same gate on its next
    // pass. Its first kick has then definitely coalesced with the commit kick.
    processor.arm_completed_history_preparation_barrier("__event_delivery_recovery_before_kick__");
    timeout(
        Duration::from_secs(10),
        processor.wait_for_completed_history_preparation_barrier(),
    )
    .await
    .unwrap();
    assert_eq!(processor.native_turn_event_delivery_workers.tasks.len(), 2);
    for consumer in [LIVE, EPISODIC] {
        wake(&processor, consumer).claim_barrier.release();
    }
    idle(&processor).await;
    for consumer in [LIVE, EPISODIC] {
        assert_eq!(rows(&store, consumer).await[0].status, "delivered");
    }
    periodic.abort();
    let _ = periodic.await;
    processor.shutdown_resilience_workers().await;
}

#[pioneer_postgres_test::postgres_test]
async fn coalesced_storage_failures_wait_and_shutdown_releases_both_owners() {
    let (processor, store, _) = fixture().await;
    store.database_connection().close().await.unwrap();
    for consumer in [LIVE, EPISODIC] {
        wake(&processor, consumer)
            .claim_barrier
            .arm("storage_failed");
    }
    processor.kick_native_turn_event_deliveries();
    for consumer in [LIVE, EPISODIC] {
        reached(&wake(&processor, consumer).claim_barrier).await;
    }
    tokio::time::pause();
    for _ in 0..32 {
        processor.kick_native_turn_event_deliveries();
    }
    for consumer in [LIVE, EPISODIC] {
        let owner = wake(&processor, consumer);
        owner.claim_barrier.arm("storage_failed");
        owner.claim_barrier.release();
    }
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(4)).await;
    for consumer in [LIVE, EPISODIC] {
        let owner = wake(&processor, consumer);
        assert!(
            owner
                .claim_barrier
                .wait_until_reached()
                .now_or_never()
                .is_none()
        );
        assert!(owner.running.load(Ordering::SeqCst));
    }
    assert_eq!(processor.native_turn_event_delivery_workers.tasks.len(), 2);
    tokio::time::advance(Duration::from_secs(1)).await;
    for consumer in [LIVE, EPISODIC] {
        reached(&wake(&processor, consumer).claim_barrier).await;
    }
    processor.shutdown_resilience_workers().await;
    idle(&processor).await;
    processor.kick_native_turn_event_deliveries();
    assert!(
        processor
            .native_turn_event_delivery_workers
            .tasks
            .is_empty()
    );
    // PostgreSQL fixture cleanup runs on this runtime and needs real IO deadlines.
    tokio::time::resume();
}

#[pioneer_postgres_test::postgres_test]
async fn shutdown_retains_claim_and_restored_processor_recovers_with_a_new_token() {
    let (processor, store, workspace) = fixture().await;
    let ingestor = Arc::new(BlockingIngestor::default());
    processor
        .set_thread_episodic_ingestor_for_test(ingestor.clone())
        .await;
    commit(&store, &workspace, "restore-first").await;
    commit(&store, &workspace, "restore-second").await;
    processor.kick_native_turn_event_deliveries();
    timeout(Duration::from_secs(10), ingestor.entered.notified())
        .await
        .unwrap();
    let original = rows(&store, EPISODIC).await.remove(0);
    let stale_token = original.claim_token.clone().unwrap();
    processor.shutdown_resilience_workers().await;
    idle(&processor).await;
    // A cancelled LIVE worker may have sent a claim that PostgreSQL is still
    // committing. Let it settle before deciding which leases to expire.
    store
        .database_connection()
        .maintenance()
        .settle_dispatched_writes()
        .await
        .expect("delivery writes must settle before simulating a restart");
    let after_shutdown = rows(&store, EPISODIC).await;
    assert_eq!(after_shutdown[0].status, "delivering");
    assert_eq!(after_shutdown[1].status, "pending");
    // Emulate elapsed durable lease time, without sleeping or changing the
    // claim protocol. All access still goes through the fixture's CrudStore DB.
    // Shutdown can also interrupt LIVE after claim and before ACK. Advance
    // every retained lease so restored workers do not wait for real lease time.
    for consumer in [LIVE, EPISODIC] {
        for row in rows(&store, consumer).await {
            if row.status == "delivering" {
                let mut expired: turn_event_delivery::ActiveModel = row.into();
                expired.claim_expires_at = Set(Some(
                    chrono::Utc::now().fixed_offset() - chrono::Duration::seconds(1),
                ));
                expired.update(&store.database_connection()).await.unwrap();
            }
        }
    }
    let restored = MessageProcessor::with_agent_manager(
        Arc::new(ThreadManager::new("test-model", "openai")),
        Arc::new(AgentManager::new(test_provider(), test_tool_loop_config())),
        Arc::new(SessionManager::new()),
        processor.workspace_manager.clone(),
        store.clone(),
    );
    let restored_ingestor = Arc::new(BlockingIngestor::default());
    restored
        .set_thread_episodic_ingestor_for_test(restored_ingestor.clone())
        .await;
    restored.kick_native_turn_event_deliveries();
    timeout(
        Duration::from_secs(10),
        restored_ingestor.entered.notified(),
    )
    .await
    .unwrap();
    let reclaimed = rows(&store, EPISODIC).await.remove(0);
    assert_eq!(reclaimed.id, original.id);
    assert_ne!(reclaimed.claim_token.as_deref(), Some(stale_token.as_str()));
    assert!(
        !store
            .complete_turn_event_delivery(&original.id, &stale_token, now_timestamp_secs())
            .await
            .unwrap()
    );
    assert_eq!(rows(&store, EPISODIC).await[0].status, "delivering");
    restored_ingestor.release.notify_one();
    idle(&restored).await;
    assert_eq!(
        *restored_ingestor.calls.lock().await,
        ["restore-first", "restore-second"]
    );
    for consumer in [LIVE, EPISODIC] {
        let delivered = rows(&store, consumer).await;
        assert_eq!(delivered.len(), 2, "{consumer}");
        for row in delivered {
            assert_eq!(row.status, "delivered", "{consumer}");
        }
    }
    restored.shutdown_resilience_workers().await;
}

#[pioneer_postgres_test::postgres_test]
async fn acknowledgement_and_deferral_storage_errors_leave_leases_for_recovery() {
    for (consumer, status) in [(LIVE, "delivered"), (EPISODIC, "failed")] {
        let (processor, store, workspace) = fixture().await;
        if consumer == EPISODIC {
            processor
                .set_thread_episodic_ingestor_for_test(Arc::new(RecordingThreadEpisodicIngestor {
                    fail: true,
                    ..Default::default()
                }))
                .await;
        }
        commit(&store, &workspace, "storage-write-failure").await;
        // Failure at the real acknowledgement/deferral boundary, rather than
        // a mock result from a copied drain algorithm.
        store.database_connection().execute_unprepared(&format!(
            "CREATE FUNCTION reject_delivery_status() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture delivery storage failure'; END; $$; CREATE TRIGGER reject_delivery_status BEFORE UPDATE OF status ON turn_event_delivery FOR EACH ROW WHEN (NEW.consumer = '{consumer}' AND NEW.status = '{status}') EXECUTE FUNCTION reject_delivery_status();"
        )).await.unwrap();
        let owner = wake(&processor, consumer);
        owner.claim_barrier.arm("storage_failed");
        processor.kick_native_turn_event_deliveries();
        reached(&owner.claim_barrier).await;
        let leased = rows(&store, consumer).await;
        assert_eq!(leased.len(), 1);
        assert_eq!(leased[0].status, "delivering");
        assert!(leased[0].claim_token.is_some());
        assert!(leased[0].delivered_at.is_none());
        assert_eq!(leased[0].attempt_count, 0);
        // Cancellation of the paused error path releases memory ownership,
        // while the outbox lease still owns the durable retry obligation.
        processor.shutdown_resilience_workers().await;
        idle(&processor).await;
        assert_eq!(rows(&store, consumer).await[0].status, "delivering");
    }
}

#[pioneer_postgres_test::postgres_test]
async fn future_due_retry_does_not_spin_or_unblock_its_causal_successor() {
    let (processor, store, workspace) = fixture().await;
    commit(&store, &workspace, "retry-head").await;
    commit(&store, &workspace, "retry-successor").await;
    let head = store
        .claim_due_turn_event_deliveries(EPISODIC, now_timestamp_secs(), 64)
        .await
        .unwrap()
        .remove(0);
    // Use the actual retry API with a future wall-clock observation so the
    // deadline stays unambiguously in the future even on a slow test machine.
    assert!(
        store
            .fail_turn_event_delivery(
                &head.id,
                &head.claim_token,
                head.attempt_count,
                "fixture retry".into(),
                now_timestamp_secs() + 3600,
            )
            .await
            .unwrap()
    );
    let before = rows(&store, EPISODIC).await;
    let owner = wake(&processor, EPISODIC);
    owner.claim_barrier.arm("empty");
    processor.kick_native_turn_event_deliveries();
    reached(&owner.claim_barrier).await;
    for _ in 0..32 {
        processor.kick_native_turn_event_deliveries();
    }
    owner.claim_barrier.arm("timer");
    owner.claim_barrier.release();
    reached(&owner.claim_barrier).await;
    let after = rows(&store, EPISODIC).await;
    assert_eq!(after[0].status, "failed");
    assert_eq!(after[0].attempt_count, 1);
    assert_eq!(after[0].next_run_at, before[0].next_run_at);
    assert_eq!(after[1].status, "pending");
    // EPISODIC remains parked on its future timer. Its barrier does not
    // synchronize the independent LIVE owner, and the shared tracker cannot
    // become idle while that timer is retained.
    timeout(Duration::from_secs(10), async {
        while wake(&processor, LIVE).running.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("LIVE owner must finish independently of the EPISODIC timer");
    assert!(
        rows(&store, LIVE)
            .await
            .iter()
            .all(|row| row.status == "delivered")
    );
    processor.shutdown_resilience_workers().await;
}

#[pioneer_postgres_test::postgres_test]
async fn eligible_retry_timer_drains_without_a_new_commit_or_kick() {
    let (processor, store, workspace) = fixture().await;
    commit(&store, &workspace, "timed-retry").await;
    let deadline = now_timestamp_secs() + 2;
    Entity::update_many()
        .col_expr(
            Column::NextRunAt,
            sea_orm::sea_query::Expr::value(
                chrono::DateTime::from_timestamp(deadline, 0)
                    .unwrap()
                    .fixed_offset(),
            ),
        )
        .filter(Column::TurnId.eq(TURN))
        .exec(&store.database_connection())
        .await
        .unwrap();
    processor.kick_native_turn_event_deliveries();
    idle(&processor).await;
    for consumer in [LIVE, EPISODIC] {
        assert!(
            rows(&store, consumer)
                .await
                .iter()
                .all(|row| row.status == "delivered")
        );
    }
}

#[pioneer_postgres_test::postgres_test]
async fn deadline_ignores_past_successors_behind_future_causal_head() {
    let (_processor, store, workspace) = fixture().await;
    commit(&store, &workspace, "head").await;
    commit(&store, &workspace, "blocked-successor").await;
    let deadline = now_timestamp_secs() + 120;
    for consumer in [LIVE, EPISODIC] {
        let head = rows(&store, consumer).await.remove(0);
        Entity::update_many()
            .col_expr(
                Column::NextRunAt,
                sea_orm::sea_query::Expr::value(
                    chrono::DateTime::from_timestamp(deadline, 0)
                        .unwrap()
                        .fixed_offset(),
                ),
            )
            .filter(Column::Id.eq(head.id.clone()))
            .exec(&store.database_connection())
            .await
            .unwrap();
        assert_eq!(
            store
                .next_turn_event_delivery_deadline(consumer)
                .await
                .unwrap(),
            Some(deadline)
        );
        let waiting = store
            .claim_due_turn_event_deliveries_with_deadline(consumer, deadline - 1, 64)
            .await
            .unwrap();
        assert!(waiting.deliveries.is_empty());
        assert_eq!(waiting.next_eligible_at_unix, Some(deadline));
        let claimed = store
            .claim_due_turn_event_deliveries_with_deadline(consumer, deadline, 64)
            .await
            .unwrap();
        assert_eq!(claimed.deliveries.len(), 1);
        let old_token = claimed.deliveries[0].claim_token.clone();
        assert_eq!(
            store
                .next_turn_event_delivery_deadline(consumer)
                .await
                .unwrap(),
            Some(deadline + 120)
        );
        let reclaimed = store
            .claim_due_turn_event_deliveries_with_deadline(consumer, deadline + 120, 64)
            .await
            .unwrap();
        assert_eq!(reclaimed.deliveries.len(), 1);
        assert_ne!(reclaimed.deliveries[0].claim_token, old_token);
        assert!(
            !store
                .complete_turn_event_delivery(&head.id, &old_token, deadline + 121)
                .await
                .unwrap()
        );
        Entity::update_many()
            .col_expr(
                Column::ClaimExpiresAt,
                sea_orm::sea_query::Expr::value(
                    Option::<chrono::DateTime<chrono::FixedOffset>>::None,
                ),
            )
            .filter(Column::Id.eq(head.id))
            .exec(&store.database_connection())
            .await
            .unwrap();
        let no_lease = store
            .claim_due_turn_event_deliveries_with_deadline(consumer, deadline + 1000, 64)
            .await
            .unwrap();
        assert!(no_lease.deliveries.is_empty());
        assert_eq!(
            no_lease.next_eligible_at_unix, None,
            "NULL lease cannot fall back to past retry clock or unblock successor"
        );
    }
}

#[pioneer_postgres_test::postgres_test]
async fn detach_ack_preserves_card_delivery_when_ordered_projection_is_pending() {
    use pioneer_crud::CanonicalTurnEventPayload as Event;
    use pioneer_protocol::{
        ItemUpdatedNotification, TaskAttachmentMode, TaskExecutorKind, TaskStatus, TaskTriggerKind,
        TaskTurnItem,
    };
    let (processor, store, workspace) = setup_execution_window_terminal_turn(THREAD, TURN).await;
    let db = store.database_connection();
    let now = now_timestamp_secs();
    let mut card = TaskTurnItem {
        execution_author: None,
        linked: None,
        id: "detached-task-anchor".into(),
        task_id: "detached-task".into(),
        created_by_turn_id: Some(TURN.into()),
        run_id: Some("task-run".into()),
        parent_task_id: None,
        root_task_id: None,
        title: "Detached execution".into(),
        status: TaskStatus::Running,
        attachment: TaskAttachmentMode::Attached,
        trigger_kind: TaskTriggerKind::Immediate,
        executor_kind: TaskExecutorKind::Agent,
        child_thread_id: Some("child-thread".into()),
        child_turn_id: Some("child-turn".into()),
        agent_role: None,
        depth: 0,
        max_depth: 3,
        next_fire_at: None,
        progress_preview: None,
        result_preview: None,
        error_preview: None,
        started_at: Some(now),
        created_at: now,
        updated_at: now,
    };
    // The independent card has no live-delivery receipt. Force an earlier
    // projection to fail while leaving canonical appends available.
    db.execute_unprepared(
        "CREATE FUNCTION reject_card_projection() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'fixture card projection failed'; END;
         $$;
         CREATE TRIGGER reject_card_projection BEFORE UPDATE OF status ON turn_event_projection_state
         FOR EACH ROW WHEN (NEW.status = 'projected') EXECUTE FUNCTION reject_card_projection();",
    ).await.unwrap();
    let error = processor
        .persist_task_anchor_event(
            Event::ItemCompleted(ItemCompletedNotification {
                workspace_id: workspace.clone(),
                thread_id: THREAD.into(),
                turn_id: TURN.into(),
                item: TurnItem::Task { item: card.clone() },
            }),
            now,
        )
        .await
        .expect_err("a failed projector must not be acknowledged");
    assert!(pioneer_crud::turn_event_was_appended_before_error(&error));
    card.attachment = TaskAttachmentMode::Detached;
    let live = processor
        .persist_task_anchor_event(
            Event::ItemUpdated(ItemUpdatedNotification {
                workspace_id: workspace,
                thread_id: THREAD.into(),
                turn_id: TURN.into(),
                item: TurnItem::Task { item: card.clone() },
            }),
            now + 1,
        )
        .await
        .expect("a durable update waiting for the preceding event must be acknowledged");
    assert!(
        !live,
        "direct notification must not be handed to a nonexistent worker"
    );
    db.execute_unprepared("DROP TRIGGER reject_card_projection ON turn_event_projection_state")
        .await
        .unwrap();
    for _ in 0..2 {
        let at = now + 3600;
        let replay = store
            .replay_turn_event_projection_frontier(at, 1, Some(&[TURN.to_owned()]), at)
            .await
            .unwrap();
        assert_eq!(replay.projected, 1, "{replay:?}");
    }
    assert!(matches!(
        store.get_turn_item(TURN, &card.id).await.unwrap(),
        Some(TurnItem::Task { item }) if item.attachment == TaskAttachmentMode::Detached
            && item.run_id == card.run_id
    ));
}

#[pioneer_postgres_test::postgres_test]
async fn permission_audit_ack_distinguishes_failed_and_deferred_projection() {
    use pioneer_entity::{turn_event, turn_event_projection_state as projection};
    use pioneer_protocol::{
        TurnPermissionAuditDecision, TurnPermissionAuditEvent, TurnPermissionAuditEventKind,
        TurnPermissionMode, TurnPermissionProfileSource,
    };

    // Unlike the delivery-worker fixture, this starts an authorized, in-progress turn.
    let (processor, store, workspace) = setup_execution_window_terminal_turn(THREAD, TURN).await;
    let db = store.database_connection();
    let audit = TurnPermissionAuditEvent {
        workspace_id: workspace,
        thread_id: THREAD.into(),
        turn_id: TURN.into(),
        event_kind: TurnPermissionAuditEventKind::DecisionAllowed,
        profile_mode: TurnPermissionMode::FullAccess,
        profile_source: TurnPermissionProfileSource::Defaulted,
        security_snapshot_id: None,
        security_snapshot_version: None,
        security_reason_code: None,
        security_capability: None,
        item_id: None,
        tool_call_id: Some("first-call".into()),
        tool_name: Some("task_wait".into()),
        action_kind: None,
        request_key: None,
        decision: Some(TurnPermissionAuditDecision::Allow),
        reason: None,
        cached: false,
    };
    let successor = TurnPermissionAuditEvent {
        tool_call_id: Some("second-call".into()),
        ..audit.clone()
    };

    // Fail only projection completion, not canonical append or failure bookkeeping.
    db.execute_unprepared(
        "CREATE FUNCTION reject_audit_projection() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'fixture audit projection failed'; END;
         $$;
         CREATE TRIGGER reject_audit_projection BEFORE UPDATE OF status ON turn_event_projection_state
         FOR EACH ROW WHEN (NEW.status = 'projected') EXECUTE FUNCTION reject_audit_projection();",
    )
    .await
    .unwrap();
    for attempt in ["first projection failure", "retry after projection failure"] {
        let rejection = processor
            .commit_durable_agent_event(AgentDurableEvent::TurnPermissionAudit {
                event: audit.clone(),
            })
            .await
            .expect_err(attempt);
        assert_eq!(rejection.code(), "projection_failed", "{attempt}");
    }
    for _ in 0..2 {
        processor
            .commit_durable_agent_event(AgentDurableEvent::TurnPermissionAudit {
                event: successor.clone(),
            })
            .await
            .expect("a durable audit waiting for its predecessor must be acknowledged");
    }

    let audit_events = || {
        turn_event::Entity::find()
            .filter(turn_event::Column::TurnId.eq(TURN))
            .filter(
                turn_event::Column::EventType
                    .eq(pioneer_protocol::constants::events::TURN_PERMISSION_AUDIT),
            )
            .order_by_asc(turn_event::Column::Sequence)
    };
    let events = audit_events().all(&db).await.unwrap();
    assert_eq!(
        events.len(),
        2,
        "one canonical record per audit despite retries"
    );
    assert_eq!(events[1].sequence, events[0].sequence + 1);
    let receipt = |index: usize| projection::Entity::find_by_id(events[index].id.clone()).one(&db);
    let first = receipt(0).await.unwrap().unwrap();
    let second = receipt(1).await.unwrap().unwrap();
    assert_eq!(first.status, "failed");
    assert!(
        first
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("fixture audit projection failed"))
    );
    assert_eq!(second.status, "pending");

    db.execute_unprepared("DROP TRIGGER reject_audit_projection ON turn_event_projection_state")
        .await
        .unwrap();
    let turn_ids = [TURN.to_owned()];
    let now = std::cmp::max(first.next_run_at, second.next_run_at).timestamp() + 1;
    for successor_status in ["pending", "projected"] {
        let replay = store
            .replay_turn_event_projection_frontier(now, 1, Some(&turn_ids), now)
            .await
            .unwrap();
        assert_eq!(replay.projected, 1);
        assert_eq!(replay.failed, 0);
        assert_eq!(receipt(0).await.unwrap().unwrap().status, "projected");
        assert_eq!(receipt(1).await.unwrap().unwrap().status, successor_status);
    }
    processor
        .commit_durable_agent_event(AgentDurableEvent::TurnPermissionAudit { event: audit })
        .await
        .expect("the same audit must be acknowledged once replay has projected it");
    assert_eq!(audit_events().all(&db).await.unwrap().len(), 2);
}

#[pioneer_postgres_test::postgres_test]
async fn projection_deadline_tracks_healthy_watermark_successor_and_quarantine() {
    use pioneer_entity::{
        turn_event_projection_state as projection, turn_event_projection_stream_state as stream,
    };
    let (_processor, store, workspace) = fixture().await;
    commit(&store, &workspace, "projection-timer").await;
    let connection = store.database_connection();
    let head = projection::Entity::find()
        .filter(projection::Column::TurnId.eq(TURN))
        .order_by_desc(projection::Column::Sequence)
        .one(&connection)
        .await
        .unwrap()
        .unwrap();
    let deadline = now_timestamp_secs() + 120;
    projection::Entity::update_many()
        .col_expr(
            projection::Column::Status,
            sea_orm::sea_query::Expr::value("failed"),
        )
        .col_expr(
            projection::Column::NextRunAt,
            sea_orm::sea_query::Expr::value(
                chrono::DateTime::from_timestamp(deadline, 0)
                    .unwrap()
                    .fixed_offset(),
            ),
        )
        .filter(projection::Column::EventId.eq(head.event_id))
        .exec(&connection)
        .await
        .unwrap();
    // Fixture an unprojected immediate successor; earlier projected receipts
    // and any old next_run_at values must have no influence on this clock.
    stream::Entity::update_many()
        .col_expr(
            stream::Column::ProjectedThroughSequence,
            sea_orm::sea_query::Expr::value(head.sequence - 1),
        )
        .filter(stream::Column::TurnId.eq(TURN))
        .exec(&connection)
        .await
        .unwrap();
    assert_eq!(
        store.next_turn_event_projection_deadline().await.unwrap(),
        Some(deadline)
    );
    let replay = store
        .replay_due_turn_event_projections(deadline - 1, 64)
        .await
        .unwrap();
    assert_eq!(replay.claimed, 0);
    assert_eq!(replay.next_eligible_at_unix, Some(deadline));
    stream::Entity::update_many()
        .col_expr(
            stream::Column::Status,
            sea_orm::sea_query::Expr::value("quarantined"),
        )
        .filter(stream::Column::TurnId.eq(TURN))
        .exec(&connection)
        .await
        .unwrap();
    assert_eq!(
        store.next_turn_event_projection_deadline().await.unwrap(),
        None
    );
    assert_eq!(
        store
            .replay_due_turn_event_projections(deadline - 1, 64)
            .await
            .unwrap()
            .next_eligible_at_unix,
        None
    );
    stream::Entity::update_many()
        .col_expr(
            stream::Column::Status,
            sea_orm::sea_query::Expr::value("healthy"),
        )
        .filter(stream::Column::TurnId.eq(TURN))
        .exec(&connection)
        .await
        .unwrap();
    assert_eq!(
        store.next_turn_event_projection_deadline().await.unwrap(),
        Some(deadline)
    );
    let replay = store
        .replay_due_turn_event_projections(deadline - 1, 64)
        .await
        .unwrap();
    assert_eq!(replay.claimed, 0);
    assert_eq!(replay.next_eligible_at_unix, Some(deadline));
}

#[pioneer_postgres_test::postgres_test]
async fn projection_recovery_deadline_storage_errors_remain_errors() {
    let (_processor, store, _) = fixture().await;
    store.database_connection().close().await.unwrap();
    assert!(
        store
            .replay_due_turn_event_projections(now_timestamp_secs(), 64)
            .await
            .is_err()
    );
    assert!(store.next_turn_event_delivery_deadline(LIVE).await.is_err());
}

#[pioneer_postgres_test::postgres_test]
async fn empty_delivery_owners_and_projection_cycles_do_not_repeat_deadline_queries() {
    use pioneer_postgres_pools::{
        PostgresDatabase, PostgresReadClass, PostgresReadEvent, PostgresReadOutcome,
        PostgresWriteExecutor,
    };
    let postgres_fixture = pioneer_postgres_test::scoped_database().await.unwrap();
    let (_, _, _) = setup_postgres_workspace_manager(&postgres_fixture).await;
    let writer = postgres_fixture.connect_with_limit(1).await.unwrap();
    let reader = postgres_fixture.connect_read_only().await.unwrap();
    let observer = Arc::new(NativeSchedulingObserver::default());
    let database = PostgresDatabase::from_executor_with_read_observer(
        reader,
        PostgresWriteExecutor::with_observer(writer, observer.clone()),
        observer.clone(),
    );
    let processor = Arc::new(MessageProcessor::with_agent_manager(
        Arc::new(ThreadManager::new("test-model", "openai")),
        Arc::new(AgentManager::new(test_provider(), test_tool_loop_config())),
        Arc::new(SessionManager::new()),
        Arc::new(WorkspaceManager::new(database.clone())),
        Arc::new(CrudStore::new(database)),
    ));
    let read_count = || {
        observer
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|event| {
                matches!(
                    event,
                    PostgresReadEvent::OperationFinished {
                        class: PostgresReadClass::Maintenance,
                        outcome: PostgresReadOutcome::Ok,
                        ..
                    }
                )
            })
            .count()
    };
    observer.reads.lock().unwrap().clear();
    observer.writes.lock().unwrap().clear();
    // Exercise the actual independent owner futures twice, not a deadline DAO.
    for expected in [2, 4] {
        processor.kick_native_turn_event_deliveries();
        idle(&processor).await;
        assert_eq!(
            read_count(),
            expected,
            "one discovery per consumer; no empty MIN or extra drain"
        );
        assert!(observer.writes.lock().unwrap().is_empty());
    }
    observer.reads.lock().unwrap().clear();
    processor.arm_completed_history_preparation_barrier("__event_delivery_recovery_before_kick__");
    let worker = tokio::spawn(MessageProcessor::run_projection_delivery_resilience_worker(
        Arc::downgrade(&processor),
    ));
    timeout(
        Duration::from_secs(10),
        processor.wait_for_completed_history_preparation_barrier(),
    )
    .await
    .unwrap();
    assert_eq!(
        read_count(),
        2,
        "projection discovery + unchanged finalization upper read"
    );
    processor.release_completed_history_preparation_barrier();
    processor.arm_completed_history_preparation_barrier("__event_delivery_recovery_before_kick__");
    // Empty owners now wait for a source invalidation instead of a timer.
    processor
        .crud_store
        .database_connection()
        .work_signal("projection")
        .notify();
    timeout(
        Duration::from_secs(10),
        processor.wait_for_completed_history_preparation_barrier(),
    )
    .await
    .unwrap();
    // The next cycle is paused before its kicks. Wait only for the first pair.
    idle(&processor).await;
    assert_eq!(
        read_count(),
        6,
        "two projection/finalization passes + two delivery discoveries; no deadline SQL"
    );
    assert!(observer.writes.lock().unwrap().is_empty());
    worker.abort();
    let _ = worker.await;
    processor.shutdown_resilience_workers().await;
}

#[pioneer_postgres_test::postgres_test]
async fn ready_batch_settlement_does_not_wait_for_a_slow_sibling_turn() {
    let (processor, store, workspace) = fixture().await;
    let ingestor = Arc::new(BlockingIngestor::default());
    processor
        .set_thread_episodic_ingestor_for_test(ingestor.clone())
        .await;
    commit(&store, &workspace, "batch-original").await;
    materialize_thread_episodic_ingest_turn(
        &store,
        &workspace,
        "batch-other-thread",
        "batch-other-turn",
    )
    .await;
    store
        .materialize_native_agent_turn_event(
            pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(ItemCompletedNotification {
                workspace_id: workspace.clone(),
                thread_id: "batch-other-thread".into(),
                turn_id: "batch-other-turn".into(),
                item: TurnItem::AgentMessage {
                    id: "batch-other".into(),
                    text: "other".into(),
                    phase: pioneer_protocol::AgentMessagePhase::FinalAnswer,
                    markdown: None,
                    markdown_version: None,
                },
            }),
            now_timestamp_secs(),
            None,
        )
        .await
        .unwrap();
    processor.kick_native_turn_event_deliveries();
    timeout(Duration::from_secs(2), ingestor.entered.notified())
        .await
        .unwrap();
    // One effect is blocked on an explicit gate. The other turn's durable ACK
    // must arrive before that gate opens, without a new commit or kick.
    timeout(Duration::from_secs(2), async {
        loop {
            let calls = ingestor.calls.lock().await.clone();
            if calls.len() == 2 {
                let turn = if calls[1] == "batch-original" {
                    TURN
                } else {
                    "batch-other-turn"
                };
                let row = Entity::find()
                    .filter(Column::Consumer.eq(EPISODIC))
                    .filter(Column::TurnId.eq(turn))
                    .one(&store.database_connection())
                    .await
                    .unwrap()
                    .unwrap();
                if row.status == "delivered" {
                    break;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let blocked_turn = if ingestor.calls.lock().await[0] == "batch-original" {
        TURN
    } else {
        "batch-other-turn"
    };
    let blocked = Entity::find()
        .filter(Column::Consumer.eq(EPISODIC))
        .filter(Column::TurnId.eq(blocked_turn))
        .one(&store.database_connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(blocked.status, "delivering");
    ingestor.release.notify_one();
    idle(&processor).await;
    processor.shutdown_resilience_workers().await;
}
