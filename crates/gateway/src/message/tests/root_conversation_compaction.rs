//! Publication-to-worker regressions. Deliberately not executed before external review.
use super::*;
use pioneer_agent::compaction::controller::{NativeContext, NativeContextController};
use pioneer_entity::compaction_history_check as check;
use sea_orm::{ConnectionTrait, EntityTrait};

pub(super) async fn enable_worker(harness: &Phase13CompactionHarness) {
    crate::compaction::load_test_catalog();
    harness
        .processor
        .agent_manager
        .set_context_controller(Some(Arc::new(
            crate::compaction::GatewayNativeContextController::new(Arc::downgrade(
                &harness.processor,
            )),
        )))
        .await;
}

pub(super) async fn personal_root(harness: &Phase13CompactionHarness) -> pioneer_protocol::Thread {
    ensure_test_superuser_execution_authority(&harness.crud_store).await;
    harness
        .crud_store
        .ensure_pioneer_threads(
            std::slice::from_ref(&harness.workspace_id),
            &authenticated_test_superuser().principal_id,
            None,
            ("test-model", "openai"),
        )
        .await
        .unwrap();
    let thread = harness
        .crud_store
        .list_threads_for_workspace(&harness.workspace_id, 20)
        .await
        .unwrap()
        .into_iter()
        .find(|t| t.origin_kind == ThreadOriginKind::Pioneer)
        .unwrap();
    assert_eq!(
        thread.visibility,
        Some(pioneer_protocol::ThreadVisibility::Private)
    );
    thread
}

pub(super) async fn human_input(
    harness: &Phase13CompactionHarness,
    thread: &str,
    turn: &str,
    at: i64,
    text: &str,
) {
    ensure_test_superuser_execution_authority(&harness.crud_store).await;
    let mut record = phase_13_test_thread(&harness.workspace_id, thread, at);
    if let Some(existing) = harness.crud_store.get_thread_model(thread).await.unwrap() {
        record.origin_kind = existing.origin_kind;
        record.visibility = existing.visibility;
    }
    harness
        .crud_store
        .materialize_turn_start(
            &record,
            SandboxMode::FullAccess,
            &phase_13_turn(turn, TurnStatus::InProgress),
            &[UserInput::Text {
                text: text.into(),
                text_elements: Vec::new(),
            }],
            pioneer_protocol::PersistedActorRef::Principal(
                authenticated_test_superuser().principal_id.clone(),
            ),
        )
        .await
        .unwrap();
    // Protocol Turn has no created_at field. materialize_turn_start passes
    // thread.updated_at as the durable TurnStarted event timestamp, and the
    // projector stores that timestamp on entity::turn.created_at. Verify the
    // actual persisted boundary, so a fixture default to wall time cannot hide
    // an expiry regression.
    let durable = pioneer_entity::turn::Entity::find_by_id(turn)
        .one(&harness.crud_store.database_connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(durable.created_at.timestamp(), at);
    persist_test_execution_authorization_context_for_principal(
        &harness.processor,
        authenticated_test_superuser().as_ref(),
        &harness.workspace_id,
        thread,
        turn,
    )
    .await;
}

pub(super) async fn answer(
    harness: &Phase13CompactionHarness,
    thread: &str,
    turn: &str,
    at: i64,
    text: &str,
) {
    harness
        .crud_store
        .materialize_item_completed(
            ItemCompletedNotification {
                workspace_id: harness.workspace_id.clone(),
                thread_id: thread.into(),
                turn_id: turn.into(),
                item: TurnItem::AgentMessage {
                    id: format!("{turn}-answer"),
                    text: text.into(),
                    phase: pioneer_protocol::AgentMessagePhase::FinalAnswer,
                    markdown: None,
                    markdown_version: None,
                },
            },
            at,
        )
        .await
        .unwrap();
    harness
        .crud_store
        .materialize_turn_completed(
            TurnCompletedNotification {
                workspace_id: harness.workspace_id.clone(),
                thread_id: thread.into(),
                turn: phase_13_turn(turn, TurnStatus::Completed),
            },
            at,
        )
        .await
        .unwrap();
}

pub(super) async fn drain_worker(processor: &MessageProcessor) {
    processor.poll_completed_history_checks().await.unwrap();
    settle_worker(processor).await;
}

async fn settle_worker(processor: &MessageProcessor) {
    let settled = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if processor
                .completed_history_checks
                .lock()
                .await
                .values()
                .all(|job| {
                    job.handle
                        .as_ref()
                        .is_none_or(tokio::task::JoinHandle::is_finished)
                })
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    if settled.is_err() {
        let operations = pioneer_entity::compaction_operation::Entity::find()
            .all(&processor.crud_store.database_connection())
            .await
            .unwrap();
        let progress: Vec<_> = operations
            .iter()
            .map(|operation| {
                (
                    &operation.status,
                    operation.attempts,
                    operation.next_portion,
                    &operation.outcome,
                )
            })
            .collect();
        eprintln!("Root history operations: {progress:?}");
    }
    assert!(
        settled.is_ok(),
        "history worker did not settle; durable checks: {:?}",
        check::Entity::find()
            .all(&processor.crud_store.database_connection())
            .await
            .unwrap()
    );
    processor.poll_completed_history_checks().await.unwrap();
}

#[pioneer_postgres_test::postgres_test]
async fn personal_root_new_input_retires_the_old_check_without_stopping_the_new_turn() {
    let provider = Arc::new(CaptureSummaryProvider::new("must not run"));
    let harness =
        setup_phase_13_compaction_harness(phase_13_provider_registry(provider.clone())).await;
    let root = personal_root(&harness).await;
    let at = phase_13_now_secs();
    human_input(&harness, &root.id, "old-question", at, "first").await;
    answer(&harness, &root.id, "old-question", at, "first answer").await;
    human_input(&harness, &root.id, "new-question", at + 1, "next").await;
    let old = check::Entity::find_by_id("old-question")
        .one(&harness.crud_store.database_connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old.outcome.as_deref(), Some("cancelled"));
    assert!(
        harness
            .crud_store
            .compaction_pending_history_checks()
            .await
            .unwrap()
            .is_empty()
    );
    answer(&harness, &root.id, "new-question", at + 1, "short answer").await;
    let due = harness
        .crud_store
        .compaction_pending_history_checks()
        .await
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].turn_id, "new-question");
    assert_eq!(due[0].thread_id, root.id);
    assert_eq!(provider.call_count(), 0);
}

#[pioneer_postgres_test::postgres_test]
async fn startup_after_an_expired_history_claim_reschedules_only_the_current_root() {
    let provider = Arc::new(CaptureSummaryProvider::new("must not run"));
    let mut harness =
        setup_phase_13_compaction_harness(phase_13_provider_registry(provider.clone())).await;
    let at = phase_13_now_secs();
    let clock = Arc::new(ManualCompactionClock::new(at as u64 * 1000));
    let mut processor = harness.processor.as_ref().clone();
    processor.compaction_clock = clock.clone();
    harness.processor = Arc::new(processor);
    enable_worker(&harness).await;
    let thread = "restart-root";
    let turn = "restart-turn";
    human_input(&harness, thread, turn, at, "question").await;
    answer(&harness, thread, turn, at, "short answer").await;
    let db = harness.crud_store.database_connection();
    let processor = &harness.processor;
    processor.arm_completed_history_preparation_barrier(turn);
    processor.poll_completed_history_checks().await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(30),
        processor.wait_for_completed_history_preparation_barrier(),
    )
    .await
    .unwrap();
    processor.suspend_completed_history_checks().await;
    let interrupted = check::Entity::find_by_id(turn)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    clock.set(interrupted.attempt_deadline_ms.unwrap() as u64 + 1);
    drain_worker(processor).await;
    let pending = check::Entity::find_by_id(turn)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending.state, "pending");
    assert_eq!(
        pending.diagnostic.unwrap()["code"],
        "expired_history_attempt"
    );
    assert_eq!(pending.descriptor, interrupted.descriptor);
    assert!(pending.attempt_deadline_ms.is_none());
    clock.set(pending.next_attempt_ms as u64);
    drain_worker(processor).await;
    let finished = check::Entity::find_by_id(turn)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(finished.outcome.as_deref(), Some("fits"));
    assert_eq!(provider.call_count(), 0);
}

#[pioneer_postgres_test::postgres_test]
async fn background_deadline_before_first_candidate_resumes_without_another_turn() {
    let summary = pioneer_compaction::summary::HEADINGS
        .map(|heading| format!("{heading}\nRecovered root fact."))
        .join("\n\n");
    let provider = Arc::new(CaptureSummaryProvider::new(summary));
    provider.pause_first.store(true, Ordering::SeqCst);
    let mut harness =
        setup_phase_13_compaction_harness(phase_13_provider_registry(provider.clone())).await;
    let at = phase_13_now_secs();
    let clock = Arc::new(ManualCompactionClock::new(at as u64 * 1000));
    let mut processor = harness.processor.as_ref().clone();
    processor.compaction_clock = clock.clone();
    harness.processor = Arc::new(processor);
    enable_worker(&harness).await;
    let thread = "expired-root";
    let turn = "expired-question";
    human_input(&harness, thread, turn, at, "root question").await;
    answer(&harness, thread, turn, at, &"🧪 ".repeat(200_000)).await;
    let db = harness.crud_store.database_connection();
    harness
        .processor
        .poll_completed_history_checks()
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(30),
        provider.request_recorded.notified(),
    )
    .await
    .unwrap();
    let claimed = check::Entity::find_by_id(turn)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    let deadline = claimed.attempt_deadline_ms.unwrap();
    clock.set(deadline as u64);
    settle_worker(&harness.processor).await;
    let pending = check::Entity::find_by_id(turn)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending.state, "pending");
    assert_eq!(pending.outcome.as_deref(), Some("retry_wait"));
    assert_eq!(pending.failures, 1);
    assert_eq!(pending.next_attempt_ms, deadline + 60_000);
    assert!(pending.attempt_deadline_ms.is_none());
    let original = pending.diagnostic.unwrap()["operation"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        !harness
            .crud_store
            .with_maintenance_access()
            .compaction_resume_background_deadline(
                &original,
                turn,
                deadline as u64 + pioneer_compaction::OPERATION_MILLIS,
                claimed.revision,
            )
            .await
            .unwrap(),
        "the expired claim cannot reopen its own operation"
    );
    let owner = crate::compaction::native_owner(&harness.workspace_id, thread);
    assert!(
        harness
            .crud_store
            .compaction_head(&owner)
            .await
            .unwrap()
            .is_none()
    );

    harness.processor.suspend_completed_history_checks().await;
    clock.set(pending.next_attempt_ms as u64 - 1);
    drain_worker(&harness.processor).await;
    assert_eq!(provider.call_count(), 1);
    clock.set(pending.next_attempt_ms as u64);
    drain_worker(&harness.processor).await;
    let done = check::Entity::find_by_id(turn)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        done.outcome.as_deref(),
        Some("compacted"),
        "{:?}",
        done.diagnostic
    );
    assert!(
        harness
            .crud_store
            .compaction_head(&owner)
            .await
            .unwrap()
            .is_some()
    );
    let operations = pioneer_entity::compaction_operation::Entity::find()
        .all(&db)
        .await
        .unwrap();
    assert!(
        operations
            .iter()
            .any(|op| op.id == original && op.status == "completed" && op.attempts >= 2)
    );
    let calls = provider.call_count();
    drain_worker(&harness.processor).await;
    assert_eq!(provider.call_count(), calls);
}

#[pioneer_postgres_test::postgres_test]
async fn published_human_answer_prepares_root_once_and_next_cli_and_native_reuse_checkpoint() {
    published_root_reuse(false).await;
}

#[pioneer_postgres_test::postgres_test]
async fn private_pioneer_answer_prepares_one_checkpoint_for_cli_and_native() {
    published_root_reuse(true).await;
}

async fn published_root_reuse(personal: bool) {
    let summary = [
        "Goal and constraints",
        "Decisions and rationale",
        "Completed work and results",
        "Failed attempts and unknowns",
        "Current work and next step",
        "Source references",
    ]
    .map(|heading| format!("## {heading}\nroot-prepared-checkpoint-fact"))
    .join("\n\n");
    let provider = Arc::new(CaptureSummaryProvider::new(&summary));
    let harness =
        setup_phase_13_compaction_harness(phase_13_provider_registry(provider.clone())).await;
    enable_worker(&harness).await;
    let root_id = if personal {
        personal_root(&harness).await.id
    } else {
        "warm-root".to_string()
    };
    let root = root_id.as_str();
    let at = phase_13_now_secs();
    human_input(&harness, root, "warm-root-answer", at, "root question").await;
    assert!(
        harness
            .crud_store
            .compaction_pending_history_checks()
            .await
            .unwrap()
            .is_empty(),
        "a question without a published answer is not a warmup trigger"
    );
    answer(
        &harness,
        root,
        "warm-root-answer",
        at,
        // Exceed the 128k model window with UTF-16 estimation as well as the
        // previous tokenizer. The marker still detects raw history replay.
        &format!("covered-root-raw-work {}", "🧪 ".repeat(200_000)),
    )
    .await;
    let due = harness
        .crud_store
        .compaction_pending_history_checks()
        .await
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].thread_id, root);
    assert_eq!(due[0].turn_id, "warm-root-answer");
    drain_worker(&harness.processor).await;
    let checkpoint = harness
        .crud_store
        .compaction_head(&crate::compaction::native_owner(
            &harness.workspace_id,
            root,
        ))
        .await
        .unwrap()
        .expect("published root answer was never compacted");
    let calls = provider.call_count();
    assert!(
        calls > 0,
        "oversized root must actually reach the summarizer double"
    );
    drain_worker(&harness.processor).await;
    assert_eq!(
        provider.call_count(),
        calls,
        "compaction lifecycle events must not feed back into warmup"
    );

    human_input(
        &harness,
        root,
        "warm-root-next",
        at + 1,
        "uncovered-next-input",
    )
    .await;
    assert!(
        harness
            .crud_store
            .compaction_root_history_activity(&harness.workspace_id, root, "warm-root-next")
            .await
            .unwrap()
            .is_some(),
        "a new input participates in the permanent live policy"
    );
    check_resume_after_publication(&harness, root, &checkpoint).await;
    // Model an upgraded cold conversation with a compatible checkpoint and a
    // question already present before the activity policy was installed.
    harness
        .crud_store
        .database_connection()
        .execute_raw(sea_orm::Statement::from_sql_and_values(
            sea_orm::DbBackend::Postgres,
            "DELETE FROM compaction_root_activity WHERE thread_id=$1",
            [root.into()],
        ))
        .await
        .unwrap();
    let deadline = u64::try_from(chrono::Utc::now().timestamp_millis())
        .unwrap()
        .saturating_add(pioneer_compaction::OPERATION_MILLIS);
    let cli = harness
        .processor
        .capture_cli_transfer_projection(&harness.workspace_id, root, "warm-root-next", deadline)
        .await
        .unwrap();
    assert!(
        cli.messages.iter().any(|message| message
            .provenance
            .as_ref()
            .is_some_and(|origin| origin.sources.iter().any(|source| source.id == checkpoint))),
        "the next actual CLI projection must reuse the root checkpoint"
    );
    assert!(
        !cli.messages
            .iter()
            .any(|message| message.content.contains("covered-root-raw-work")),
        "covered originals must not be sent again alongside their checkpoint"
    );
    let events = Arc::new(pioneer_runtime_events::ExecutionEventHub::new());
    let context = NativeContext {
        context_budget: None,
        summary_context: None,
        overflow_recovery: false,
        recovery_deadline_ms: None,
        workspace_id: harness.workspace_id.clone(),
        thread_id: root.into(),
        turn_id: "warm-root-next".into(),
        conversation_thread_id: None,
        provider_instance: "openai".into(),
        provider: provider.clone(),
        events: events.clone(),
        cancellation: tokio_util::sync::CancellationToken::new(),
    };
    let prepared =
        crate::compaction::GatewayNativeContextController::new(Arc::downgrade(&harness.processor))
            .prepare(
                &context,
                ChatRequest {
                    tool_declarations: None,
                    service_mode: None,
                    model: "test-model".into(),
                    messages: vec![pioneer_provider::ChatMessage::user("uncovered-next-input")],
                    temperature: None,
                    max_tokens: Some(1024),
                    tools: None,
                    tool_choice: None,
                    parallel_tool_calls: None,
                    reasoning: None,
                    compiled_prompt: None,
                },
                None,
                false,
            )
            .await
            .unwrap();
    assert!(
        prepared
            .request
            .messages
            .iter()
            .any(|message| message.content.contains("uncovered-next-input"))
    );
    assert!(prepared.request.messages.iter().any(|message| {
        message
            .provenance
            .as_ref()
            .is_some_and(|origin| origin.sources.iter().any(|source| source.id == checkpoint))
    }));
    assert!(
        !prepared
            .request
            .messages
            .iter()
            .any(|message| message.content.contains("covered-root-raw-work"))
    );
    assert_eq!(
        provider.call_count(),
        calls,
        "next request must not summarize covered history again"
    );
    assert_eq!(
        harness
            .crud_store
            .compaction_root_history_activity(&harness.workspace_id, root, "warm-root-next")
            .await
            .unwrap(),
        None,
        "mandatory CLI and Native preparation must not backfill cold activity"
    );
    answer(
        &harness,
        root,
        "warm-root-next",
        at + 2,
        "new published answer",
    )
    .await;
    assert_eq!(
        harness
            .crud_store
            .compaction_root_history_activity(&harness.workspace_id, root, "warm-root-next")
            .await
            .unwrap(),
        Some((at + 2) * 1000)
    );
    events.shutdown_progress().await;
}

#[pioneer_postgres_test::postgres_test]
async fn completed_cli_child_keeps_history_without_hypothetical_continuation_warmup() {
    let provider = Arc::new(CaptureSummaryProvider::new("must not run"));
    let harness =
        setup_phase_13_compaction_harness(phase_13_provider_registry(provider.clone())).await;
    enable_worker(&harness).await;
    human_input(
        &harness,
        "child-policy-root",
        "child-policy-question",
        phase_13_now_secs(),
        "question",
    )
    .await;
    seed_cli_runtime_turn_with_text(
        &harness.crud_store,
        &harness.workspace_id,
        "fixture-cli",
        "codex",
        "child-policy-child",
        "child-policy-result",
        "child-native",
        "retained child input",
    )
    .await;
    harness.crud_store.database_connection().execute_unprepared(
        "INSERT INTO thread_lineage(child_thread_id,parent_thread_id,root_thread_id,depth,created_at,origin_kind) VALUES('child-policy-child','child-policy-root','child-policy-root',1,CURRENT_TIMESTAMP,'task_run')",
    ).await.unwrap();
    // Native registration remains required even for a CLI fixture: it is not
    // itself evidence that the context was published to a user conversation.
    harness
        .crud_store
        .compaction_enqueue_native_history_check(
            &harness.workspace_id,
            "child-policy-child",
            "child-policy-result",
            "{}",
        )
        .await
        .unwrap();
    answer(
        &harness,
        "child-policy-child",
        "child-policy-result",
        phase_13_now_secs(),
        &"retained-child-work ".repeat(80_000),
    )
    .await;
    drain_worker(&harness.processor).await;
    assert!(
        harness
            .crud_store
            .compaction_pending_history_checks()
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(provider.call_count(), 0);
    assert!(
        harness
            .crud_store
            .compaction_head(&crate::compaction::native_owner(
                &harness.workspace_id,
                "child-policy-child"
            ))
            .await
            .unwrap()
            .is_none()
    );
    let item = harness
        .crud_store
        .get_turn_item("child-policy-result", "child-policy-result-answer")
        .await
        .unwrap()
        .expect("disabling optional warmup must retain child results");
    assert!(
        matches!(item, TurnItem::AgentMessage { text, .. } if text.contains("retained-child-work"))
    );
}

#[pioneer_postgres_test::postgres_test]
async fn worker_window_uses_original_activity_and_late_answer_opens_a_fresh_window() {
    // Config owner tests AppConfig layering; this boundary exercises the field
    // in the actual worker with a deterministic millisecond clock.
    let original = phase_13_now_secs() - 100000;
    for (window, offset, expected) in [
        (28800_u64, 28_799_999_u64, "fits"),
        (28800, 28_800_000, "cancelled"),
        (60, 59_999, "fits"),
        (60, 60_000, "cancelled"),
    ] {
        let provider = Arc::new(CaptureSummaryProvider::new("must not run"));
        let mut harness =
            setup_phase_13_compaction_harness(phase_13_provider_registry(provider.clone())).await;
        let clock = Arc::new(ManualCompactionClock::new(original as u64 * 1000 + offset));
        let mut processor = harness.processor.as_ref().clone();
        processor
            .context_compaction_config
            .hot_conversation_window_secs = window;
        processor.compaction_clock = clock.clone();
        harness.processor = Arc::new(processor);
        enable_worker(&harness).await;
        human_input(
            &harness,
            "window-root",
            "window-question",
            original,
            "old question",
        )
        .await;
        answer(
            &harness,
            "window-root",
            "window-question",
            original,
            "old ready answer",
        )
        .await;
        drain_worker(&harness.processor).await;
        let row = check::Entity::find_by_id("window-question")
            .one(&harness.crud_store.database_connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.outcome.as_deref(),
            Some(expected),
            "strict window boundary must use original activity and configured seconds"
        );
        assert_eq!(provider.call_count(), 0);
        // Replay the exact completed event. It must neither refresh activity nor
        // reopen finished work; no activity table/queue mutation in this test.
        harness
            .crud_store
            .materialize_turn_completed(
                TurnCompletedNotification {
                    workspace_id: harness.workspace_id.clone(),
                    thread_id: "window-root".into(),
                    turn: phase_13_turn("window-question", TurnStatus::Completed),
                },
                original,
            )
            .await
            .unwrap();
        drain_worker(&harness.processor).await;
        let replay = check::Entity::find_by_id("window-question")
            .one(&harness.crud_store.database_connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replay.revision, row.revision);
        assert_eq!(replay.outcome, row.outcome);
        let ready = original + 200000;
        clock.set(ready as u64 * 1000);
        human_input(
            &harness,
            "window-root",
            "late-question",
            original + 1,
            "long running question",
        )
        .await;
        answer(
            &harness,
            "window-root",
            "late-question",
            ready,
            "just ready answer",
        )
        .await;
        drain_worker(&harness.processor).await;
        let late = check::Entity::find_by_id("late-question")
            .one(&harness.crud_store.database_connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            late.outcome.as_deref(),
            Some("fits"),
            "late readiness must renew activity"
        );
        assert_eq!(provider.call_count(), 0);
    }
}

async fn accept_candidate(
    harness: &Phase13CompactionHarness,
    connection: ConnectionId,
    rx: &mut crate::session::test_support::OutboundTestReceiver,
    task_id: &str,
    run_id: &str,
    candidate: &TaskResultCandidate,
) {
    let request_id = generate_test_request_id("root-compaction", "accept");
    harness.processor.process_request_for_connection(connection, &json!({
        "jsonrpc":"2.0", "id":request_id, "method":pioneer_protocol::constants::methods::TASK_ACCEPT,
        "params":{"taskId":task_id,"runId":run_id,"candidateId":candidate.id,"reason":"approved"}
    }).to_string()).await;
    let response = recv_response_by_id(rx, &request_id).await;
    let accepted: TaskAcceptResponse = serde_json::from_value(response.result).unwrap();
    assert!(accepted.accepted);
}

async fn reviewed_task(
    harness: &Phase13CompactionHarness,
    goal: &str,
    destination: Option<&str>,
) -> (pioneer_protocol::TaskCreateResponse, TaskResultCandidate) {
    reviewed_task_in(
        harness,
        "delivery-root",
        "delivery-question",
        goal,
        destination,
    )
    .await
}

async fn reviewed_task_in(
    harness: &Phase13CompactionHarness,
    root: &str,
    question: &str,
    goal: &str,
    destination: Option<&str>,
) -> (pioneer_protocol::TaskCreateResponse, TaskResultCandidate) {
    let mut params = test_task_create_params(&harness.workspace_id, root, question, goal, 3);
    params.lifecycle_policy = Some(TaskLifecyclePolicy {
        attachment: TaskAttachmentMode::Detached,
        on_parent_cancel: TaskParentTerminalAction::KeepRunning,
        on_parent_failure: TaskParentTerminalAction::KeepRunning,
        completion: TaskCompletionBehavior::CompleteOnTerminalRun,
    });
    params.agent_spec.as_mut().unwrap().review_policy = Some(TaskAgentReviewPolicy {
        mode: TaskAgentReviewMode::UserApproval,
        max_revision_rounds: 2,
        unlimited_revision_rounds: false,
        run_revision_budget: None,
        require_explicit_acceptance: true,
        disable_timeout_acceptance: false,
        reviewers: vec![],
        resolution_strategy: TaskResultReviewResolutionStrategy::UserFinal,
    });
    if let Some(destination) = destination {
        params.delivery_policy = Some(TaskDeliveryPolicy {
            mode: TaskDeliveryMode::Thread,
            thread_target: Some(pioneer_protocol::TaskDeliveryThreadTarget::ExactThread),
            thread_id: Some(destination.into()),
            webhook_url: None,
            include_result: true,
            format: TaskDeliveryFormat::FullResult,
        });
    }
    let created = create_task_for_test(&harness.processor, params)
        .await
        .unwrap();
    let candidate = wait_for_result_candidate_status(
        harness.crud_store.clone(),
        &created.run.as_ref().unwrap().id,
        TaskResultCandidateStatus::PendingReview,
    )
    .await;
    (created, candidate)
}

#[test]
fn accepted_deliveries_coalesce_keep_frozen_outputs_and_preserve_work_arriving_during_preparation()
{
    run_large_history_message_test(
        "accepted deliveries with late parent work",
        accepted_deliveries_with_late_parent_work(),
    );
}

async fn accepted_deliveries_with_late_parent_work() {
    pioneer_postgres_test::with_database(async |fixture| {
        let provider = Arc::new(CaptureSummaryProvider::new(
            r#"<task_result>{"summary":"accepted task fact","data":{"answer":"ok"}}</task_result>"#,
        ));
        let sessions = Arc::new(SessionManager::new());
        let (tx, mut rx) = crate::session::test_support::outbound_channel(256);
        let connection = register_authenticated_test_connection(&sessions, tx).await;
        let (manager, store, workspace) =
            crate::message::tests::setup_postgres_workspace_manager(fixture).await;
        sessions
            .set_connection_workspace(connection, Some(workspace.clone()))
            .await;
        let processor = review_enabled_processor(
            phase_13_provider_registry(provider.clone()),
            sessions,
            manager,
            store.clone(),
        );
        let now = phase_13_now_secs();
        let original_activity = now - 3600;
        let clock = Arc::new(ManualCompactionClock::new(now as u64 * 1000));
        let mut processor_config = processor.as_ref().clone();
        processor_config.compaction_clock = clock.clone();
        let harness = Phase13CompactionHarness {
            processor: Arc::new(processor_config),
            crud_store: store,
            workspace_id: workspace,
        };
        enable_worker(&harness).await;
        harness.processor.bind_task_bridge().await;
        human_input(
            &harness,
            "delivery-root",
            "delivery-question",
            original_activity,
            "shared-root-history-once",
        )
        .await;
        // A message-only finished root has no response publication debt.
        harness
            .crud_store
            .materialize_turn_completed(
                TurnCompletedNotification {
                    workspace_id: harness.workspace_id.clone(),
                    thread_id: "delivery-root".into(),
                    turn: phase_13_turn("delivery-question", TurnStatus::Completed),
                },
                phase_13_now_secs(),
            )
            .await
            .unwrap();

        let mut frozen = Vec::new();
        for goal in ["first-result", "second-result"] {
            let (task, candidate) =
                Box::pin(reviewed_task(&harness, goal, Some("delivery-root"))).await;
            let run = task.run.as_ref().unwrap();
            let snapshot = harness
                .crud_store
                .compaction_task_output(&harness.workspace_id, &candidate.task_run_turn_id)
                .await
                .unwrap()
                .expect("review candidate must retain immutable output before acceptance");
            assert!(
                harness
                    .crud_store
                    .compaction_pending_history_checks()
                    .await
                    .unwrap()
                    .is_empty(),
                "unaccepted child completion is not root publication"
            );
            accept_candidate(
                &harness,
                connection,
                &mut rx,
                &task.task.id,
                &run.id,
                &candidate,
            )
            .await;
            if frozen.is_empty() {
                assert!(
                    harness
                        .crud_store
                        .compaction_pending_history_checks()
                        .await
                        .unwrap()
                        .is_empty(),
                    "acceptance alone must not prepare an undelivered result"
                );
            }
            frozen.push((candidate.task_run_turn_id.clone(), snapshot));
        }
        harness
            .processor
            .process_due_task_deliveries(phase_13_now_secs() + 1, 16)
            .await
            .unwrap();
        let pending = harness
            .crud_store
            .compaction_pending_history_checks()
            .await
            .unwrap();
        assert_eq!(
            pending.len(),
            1,
            "multiple deliveries must share one root work item"
        );
        assert_eq!(pending[0].thread_id, "delivery-root");
        assert_eq!(pending[0].turn_id, "delivery-question");
        assert_eq!(
            harness
                .crud_store
                .compaction_root_history_activity(
                    &harness.workspace_id,
                    "delivery-root",
                    "delivery-question",
                )
                .await
                .unwrap(),
            Some(original_activity * 1000),
            "ordinary results enter context but do not renew a conversation's activity"
        );
        let revision_before = pending[0].revision;
        let prepared = harness
            .processor
            .capture_current_context_basis_prepared(
                &harness.crud_store.with_maintenance_access(),
                &harness.workspace_id,
                "delivery-root",
                "delivery-question",
                None,
            )
            .await
            .unwrap();
        let joined = prepared
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(
            joined.matches("shared-root-history-once").count(),
            1,
            "accepted child branches must not duplicate their shared root history"
        );
        drop(prepared);

        harness
            .processor
            .arm_completed_history_preparation_barrier("delivery-question");
        harness
            .processor
            .poll_completed_history_checks()
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            harness
                .processor
                .wait_for_completed_history_preparation_barrier(),
        )
        .await
        .unwrap();
        assert_eq!(
            harness
                .processor
                .completed_history_checks
                .lock()
                .await
                .len(),
            1
        );
        let claimed = check::Entity::find_by_id("delivery-question")
            .one(&harness.crud_store.database_connection())
            .await
            .unwrap()
            .unwrap();
        assert!(claimed.revision > revision_before);
        let (third, candidate) = Box::pin(reviewed_task(
            &harness,
            "third-result",
            Some("delivery-root"),
        ))
        .await;
        let third_run = third.run.as_ref().unwrap();
        accept_candidate(
            &harness,
            connection,
            &mut rx,
            &third.task.id,
            &third_run.id,
            &candidate,
        )
        .await;
        harness
            .processor
            .process_due_task_deliveries(phase_13_now_secs() + 1, 16)
            .await
            .unwrap();
        let arrived = check::Entity::find_by_id("delivery-question")
            .one(&harness.crud_store.database_connection())
            .await
            .unwrap()
            .unwrap();
        assert!(
            arrived.revision > claimed.revision,
            "delivery must supersede the captured work revision"
        );
        harness
            .processor
            .release_completed_history_preparation_barrier();
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if harness
                    .processor
                    .completed_history_checks
                    .lock()
                    .await
                    .values()
                    .all(|job| {
                        job.handle
                            .as_ref()
                            .is_none_or(tokio::task::JoinHandle::is_finished)
                    })
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let retained = check::Entity::find_by_id("delivery-question")
            .one(&harness.crud_store.database_connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            retained.revision, arrived.revision,
            "stale worker completion must lose its CAS"
        );
        assert_eq!(
            retained.state, "pending",
            "the new delivery must survive the old worker"
        );
        // Drop in-memory ownership as at shutdown; publication debt is durable.
        harness.processor.suspend_completed_history_checks().await;
        drain_worker(&harness.processor).await;
        let finished = check::Entity::find_by_id("delivery-question")
            .one(&harness.crud_store.database_connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(finished.outcome.as_deref(), Some("fits"));
        let intermediate = frozen[0].1.source_thread.clone();
        for (id, snapshot) in frozen {
            assert_eq!(
                harness
                    .crud_store
                    .compaction_task_output(&harness.workspace_id, &id)
                    .await
                    .unwrap(),
                Some(snapshot)
            );
        }
        let calls = provider.call_count();
        harness
            .processor
            .process_due_task_deliveries(phase_13_now_secs() + 1, 16)
            .await
            .unwrap();
        drain_worker(&harness.processor).await;
        assert_eq!(
            provider.call_count(),
            calls,
            "replayed delivery and compaction events must not create a loop"
        );
        assert!(
            harness
                .crud_store
                .compaction_pending_history_checks()
                .await
                .unwrap()
                .is_empty()
        );

        let (intermediate_task, intermediate_candidate) =
            reviewed_task(&harness, "intermediate-only", Some(&intermediate)).await;
        accept_candidate(
            &harness,
            connection,
            &mut rx,
            &intermediate_task.task.id,
            &intermediate_task.run.as_ref().unwrap().id,
            &intermediate_candidate,
        )
        .await;
        harness
            .processor
            .process_due_task_deliveries(phase_13_now_secs() + 1, 16)
            .await
            .unwrap();
        assert!(
            harness
                .crud_store
                .compaction_pending_history_checks()
                .await
                .unwrap()
                .is_empty(),
            "delivery available only to an internal parent must not prepare root or intermediate"
        );
        assert!(
            harness
                .crud_store
                .compaction_head(&crate::compaction::native_owner(
                    &harness.workspace_id,
                    &intermediate
                ))
                .await
                .unwrap()
                .is_none()
        );

        let (task, candidate) = reviewed_task(&harness, "accepted-but-none", None).await;
        accept_candidate(
            &harness,
            connection,
            &mut rx,
            &task.task.id,
            &task.run.as_ref().unwrap().id,
            &candidate,
        )
        .await;
        harness
            .processor
            .process_due_task_deliveries(phase_13_now_secs() + 1, 16)
            .await
            .unwrap();
        assert!(
            harness
                .crud_store
                .compaction_pending_history_checks()
                .await
                .unwrap()
                .is_empty(),
            "accepted result with delivery none must not prepare root"
        );
        // A later independent report is real new context, but an abandoned root
        // stays cold. The Task still prepares its Native main request normally.
        clock.set(original_activity as u64 * 1000 + 28_800_000);
        let (monitor, candidate) = reviewed_task(
            &harness,
            "independent-monitor-report",
            Some("delivery-root"),
        )
        .await;
        accept_candidate(
            &harness,
            connection,
            &mut rx,
            &monitor.task.id,
            &monitor.run.as_ref().unwrap().id,
            &candidate,
        )
        .await;
        harness
            .processor
            .process_due_task_deliveries(phase_13_now_secs() + 1, 16)
            .await
            .unwrap();
        assert_eq!(
            harness
                .crud_store
                .compaction_root_history_activity(
                    &harness.workspace_id,
                    "delivery-root",
                    "delivery-question",
                )
                .await
                .unwrap(),
            Some(original_activity * 1000)
        );
        drain_worker(&harness.processor).await;
        let cold = check::Entity::find_by_id("delivery-question")
            .one(&harness.crud_store.database_connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            cold.outcome.as_deref(),
            Some("cancelled"),
            "monitor publication must not reopen an expired root window"
        );
        assert_eq!(
            provider
                .snapshot_requests()
                .iter()
                .filter(|request| {
                    request.messages.first().is_some_and(|message| {
                        message.content == pioneer_compaction::summary::INSTRUCTIONS
                    })
                })
                .count(),
            0,
            "cold root must not call the summarizer"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[test]
fn hidden_composer_defers_root_warmup_until_its_answer_is_delivered() {
    run_large_history_message_test(
        "hidden-composer-root-warmup",
        hidden_composer_delivery(false),
    );
}

#[test]
fn private_pioneer_root_waits_for_composer_and_skips_a_fitting_history() {
    run_large_history_message_test("private-pioneer-composer", hidden_composer_delivery(true));
}

async fn hidden_composer_delivery(personal: bool) {
    let provider = Arc::new(CaptureSummaryProvider::new(
        r#"<task_result>{"summary":"composer and ordinary work","data":{"answer":"ready"}}</task_result>"#,
    ));
    let sessions = Arc::new(SessionManager::new());
    let (tx, mut rx) = crate::session::test_support::outbound_channel(256);
    let connection = register_authenticated_test_connection(sessions.as_ref(), tx).await;
    let (manager, store, workspace) = setup_workspace_manager().await;
    let processor = review_enabled_processor(
        phase_13_provider_registry(provider.clone()),
        sessions.clone(),
        manager,
        store.clone(),
    );
    sessions
        .set_connection_workspace(connection, Some(workspace.clone()))
        .await;
    // The RPC uses the actual typed Composer producer. Backdate only the
    // persisted fixture input below; the service publication keeps its genuine
    // timestamp. The worker clock can cross eight hours without real waiting.
    let original_input = phase_13_now_secs() - 9 * 3600;
    let clock = Arc::new(ManualCompactionClock::new(
        original_input as u64 * 1000 + 1000,
    ));
    let mut processor = processor.as_ref().clone();
    processor.compaction_clock = clock.clone();
    let harness = Phase13CompactionHarness {
        processor: Arc::new(processor),
        crud_store: store,
        workspace_id: workspace,
    };
    enable_worker(&harness).await;
    harness.processor.bind_task_bridge().await;
    let seed = if personal {
        Some(personal_root(&harness).await)
    } else {
        None
    };
    let root_id = seed
        .as_ref()
        .map(|t| t.id.clone())
        .unwrap_or_else(|| "composer-warm-root".to_owned());
    let root = root_id.as_str();
    let started = harness
        .processor
        .thread_manager
        .thread_start_seeded(
            connection,
            harness.workspace_id.clone(),
            ThreadStartParams {
                thread_id: root.into(),
                workspace_id: harness.workspace_id.clone(),
                name: None,
                model: Some("test-model".into()),
                model_provider: Some("openai".into()),
                sandbox: Some(SandboxMode::FullAccess),
                mode: Some(ThreadMode::Agent),
                origin_kind: (!personal).then_some(ThreadOriginKind::Collaborative),
                sidebar_visibility: Some(ThreadSidebarVisibility::Visible),
                visibility: None,
                agent_nickname: None,
                agent_role: None,
            },
            seed,
            None,
        )
        .await
        .unwrap();
    if personal {
        assert_eq!(
            started.response.thread.origin_kind,
            ThreadOriginKind::Pioneer
        );
    } else {
        harness
            .crud_store
            .upsert_thread_model(
                &started.response.thread,
                pioneer_protocol::PersistedActorRef::System,
            )
            .await
            .unwrap();
    }
    // The double blocks the actual Composer provider call, after its real
    // hidden task, frozen history and execution authority have been admitted.
    provider.pause_first.store(true, Ordering::SeqCst);
    let request = generate_test_request_id("composer-root", "start");
    harness
        .processor
        .process_request_for_connection(
            connection,
            &json!({
                "jsonrpc":"2.0","id":request,"method":"turn/start",
                "params":{"thread_id":root,"turn_id":"composer-human-question",
                    "input":[{"type":"text","text":"composer-current-question"}],
                    "model":"test-model","model_provider":"openai","mode":"Agent"}
            })
            .to_string(),
        )
        .await;
    let response = recv_response_by_id(&mut rx, &request).await;
    let _: TurnStartResponse = serde_json::from_value(response.result).unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while provider.call_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let human = pioneer_entity::turn::Entity::find_by_id("composer-human-question")
        .one(&harness.crud_store.database_connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(human.work_owner, "detached_task");
    let input_timestamp = chrono::DateTime::from_timestamp(original_input, 0).unwrap();
    let db = harness.crud_store.database_connection();
    db.execute_raw(sea_orm::Statement::from_sql_and_values(
        sea_orm::DbBackend::Postgres,
        "UPDATE turn SET created_at=$1 WHERE id='composer-human-question'",
        [input_timestamp.into()],
    ))
    .await
    .unwrap();
    db.execute_raw(sea_orm::Statement::from_sql_and_values(sea_orm::DbBackend::Postgres,
        "UPDATE turn_event SET created_at=$1 WHERE turn_id='composer-human-question' AND event_type='turn/started'",
        [input_timestamp.into()],
    )).await.unwrap();
    db.execute_raw(sea_orm::Statement::from_sql_and_values(
        sea_orm::DbBackend::Postgres,
        "UPDATE compaction_root_activity SET last_user_activity_ms=$1 WHERE thread_id=$2",
        [(original_input * 1000).into(), root.into()],
    ))
    .await
    .unwrap();
    let activity = harness
        .crud_store
        .compaction_root_history_activity(&harness.workspace_id, root, "composer-human-question")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(activity, original_input * 1000);
    let tasks = harness
        .crud_store
        .list_tasks_created_by_turn(&harness.workspace_id, root, "composer-human-question")
        .await
        .unwrap();
    let composer = tasks
        .iter()
        .find(|task| {
            task.metadata
                .as_ref()
                .and_then(|metadata| metadata.composer_work.as_ref())
                .is_some()
        })
        .expect("normal Composer RPC must create its hidden technical task");
    let state = harness
        .crud_store
        .get_task(&composer.id)
        .await
        .unwrap()
        .unwrap();
    let run_id = state.runs.last().unwrap().id.clone();
    let lineage = wait_for_child_lineage_for_run(harness.crud_store.clone(), &run_id).await;
    assert_ne!(lineage.child_thread_id, root);
    let child_has_activity: bool = db
        .query_one_raw(sea_orm::Statement::from_sql_and_values(
            sea_orm::DbBackend::Postgres,
            "SELECT EXISTS(SELECT 1 FROM compaction_root_activity WHERE thread_id=$1) AS active",
            [lineage.child_thread_id.clone().into()],
        ))
        .await
        .unwrap()
        .unwrap()
        .try_get("", "active")
        .unwrap();
    assert!(!child_has_activity);
    assert!(
        harness
            .crud_store
            .compaction_pending_history_checks()
            .await
            .unwrap()
            .is_empty(),
        "visible message completion is not readiness of its hidden response"
    );

    // First retain the live-input case: ordinary work cannot bypass the
    // actual foreground Composer or extend the eight-hour window.
    let (ordinary, candidate) = reviewed_task_in(
        &harness,
        root,
        "composer-human-question",
        "ordinary-during-composer",
        Some(root),
    )
    .await;
    accept_candidate(
        &harness,
        connection,
        &mut rx,
        &ordinary.task.id,
        &ordinary.run.as_ref().unwrap().id,
        &candidate,
    )
    .await;
    harness
        .processor
        .process_due_task_deliveries(phase_13_now_secs() + 1, 16)
        .await
        .unwrap();
    assert_eq!(
        harness
            .crud_store
            .compaction_pending_history_checks()
            .await
            .unwrap()
            .len(),
        1
    );
    drain_worker(&harness.processor).await;
    let deferred = check::Entity::find_by_id("composer-human-question")
        .one(&harness.crud_store.database_connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(deferred.state, "pending");
    assert_eq!(
        deferred.outcome.as_deref(),
        Some("waiting_executor"),
        "busy detection must include the technical Composer execution"
    );
    assert_eq!(
        harness
            .crud_store
            .compaction_root_history_activity(
                &harness.workspace_id,
                root,
                "composer-human-question"
            )
            .await
            .unwrap(),
        Some(activity),
        "ordinary task output must not refresh human activity"
    );
    clock.set(activity as u64 + 28_800_000);
    drain_worker(&harness.processor).await;
    let expired = check::Entity::find_by_id("composer-human-question")
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        expired.outcome.as_deref(),
        Some("cancelled"),
        "ordinary delivery during a long Composer run does not extend the window"
    );
    // Now represent an old conversation whose question preceded the policy:
    // ordinary publication must not reconstruct activity or create work.
    db.execute_raw(sea_orm::Statement::from_sql_and_values(
        sea_orm::DbBackend::Postgres,
        "DELETE FROM compaction_root_activity WHERE thread_id=$1",
        [root.into()],
    ))
    .await
    .unwrap();
    let (cold_report, cold_candidate) = reviewed_task_in(
        &harness,
        root,
        "composer-human-question",
        "cold-monitor-result",
        Some(root),
    )
    .await;
    accept_candidate(
        &harness,
        connection,
        &mut rx,
        &cold_report.task.id,
        &cold_report.run.as_ref().unwrap().id,
        &cold_candidate,
    )
    .await;
    harness
        .processor
        .process_due_task_deliveries(phase_13_now_secs() + 1, 16)
        .await
        .unwrap();
    drain_worker(&harness.processor).await;
    assert_eq!(
        harness
            .crud_store
            .compaction_root_history_activity(
                &harness.workspace_id,
                root,
                "composer-human-question"
            )
            .await
            .unwrap(),
        None
    );
    assert!(
        harness
            .crud_store
            .compaction_pending_history_checks()
            .await
            .unwrap()
            .is_empty()
    );
    // Inspect the complete authorized conversation basis. A CLI transfer for
    // this same turn deliberately excludes its deliveries along with its input;
    // the next-turn CLI/Native consumer contract is covered above.
    let cold_basis = harness
        .processor
        .capture_current_context_basis_prepared(
            &harness.crud_store,
            &harness.workspace_id,
            root,
            "composer-human-question",
            None,
        )
        .await
        .unwrap();
    let cold_output = harness
        .crud_store
        .compaction_task_output(&harness.workspace_id, &cold_candidate.task_run_turn_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        cold_basis.messages.iter().any(|message| message
            .content
            .contains("composer and ordinary work")
            && message
                .provenance
                .as_ref()
                .is_some_and(|origin| origin.thread_id == cold_output.source_thread)),
        "a cold root retains this exact delivered output in its authorized request basis"
    );
    drop(cold_basis);
    assert_eq!(
        harness
            .crud_store
            .compaction_root_history_activity(
                &harness.workspace_id,
                root,
                "composer-human-question"
            )
            .await
            .unwrap(),
        None,
        "authorized history capture must not invent activity for the old request"
    );
    provider.release_first.notify_one();
    assert_eq!(
        wait_for_task_status(
            harness.crud_store.clone(),
            &composer.id,
            TaskStatus::Completed
        )
        .await,
        TaskStatus::Completed
    );
    assert_eq!(
        harness
            .crud_store
            .compaction_root_history_activity(
                &harness.workspace_id,
                root,
                "composer-human-question"
            )
            .await
            .unwrap(),
        None,
        "child computation completion must not masquerade as response publication"
    );
    harness
        .processor
        .process_due_task_deliveries(phase_13_now_secs() + 1, 16)
        .await
        .unwrap();
    let delivered_activity = harness
        .crud_store
        .compaction_root_history_activity(&harness.workspace_id, root, "composer-human-question")
        .await
        .unwrap()
        .unwrap();
    let receipts = harness
        .crud_store
        .list_task_deliveries(TaskDeliveriesParams {
            workspace_id: harness.workspace_id.clone(),
            task_id: Some(composer.id.clone()),
            run_id: Some(run_id.clone()),
            statuses: vec![TaskDeliveryStatus::Delivered],
            limit: Some(10),
        })
        .await
        .unwrap();
    let receipt = receipts
        .deliveries
        .first()
        .expect("actual Composer delivery must be acknowledged");
    let acknowledgement = harness.crud_store.database_connection().query_one_raw(
        sea_orm::Statement::from_sql_and_values(sea_orm::DbBackend::Postgres,
            "SELECT e.created_at FROM turn_event e JOIN compaction_event_revision r ON r.source_id=e.id WHERE e.turn_id=$1 AND e.event_type='item/completed' AND r.item_id=$2 AND r.present=1 AND r.projection_revision=r.revision ORDER BY e.sequence LIMIT 1",
            [receipt.delivered_turn_id.clone().unwrap().into(), pioneer_protocol::task_delivery_result_item_id(&receipt.id).into()],
        )
    ).await.unwrap().expect("exact published Composer acknowledgement");
    let ready_at: chrono::DateTime<chrono::FixedOffset> =
        acknowledgement.try_get("", "created_at").unwrap();
    assert_eq!(
        delivered_activity,
        std::cmp::max(activity, ready_at.timestamp_millis()),
        "Composer activity follows original publication, even if receipt processing crosses a clock second"
    );
    assert!(
        delivered_activity >= activity + 28_800_000,
        "this actual Composer response became ready later than eight hours after input"
    );
    let publication_revision = check::Entity::find_by_id("composer-human-question")
        .one(&db)
        .await
        .unwrap()
        .unwrap()
        .revision;
    clock.set(delivered_activity as u64 + 1000);
    harness
        .processor
        .process_due_task_deliveries(phase_13_now_secs() + 100, 16)
        .await
        .unwrap();
    assert_eq!(
        harness
            .crud_store
            .compaction_root_history_activity(
                &harness.workspace_id,
                root,
                "composer-human-question"
            )
            .await
            .unwrap(),
        Some(delivered_activity)
    );
    assert_eq!(
        check::Entity::find_by_id("composer-human-question")
            .one(&db)
            .await
            .unwrap()
            .unwrap()
            .revision,
        publication_revision,
        "delivery replay cannot create another preparation request"
    );
    clock.set(delivered_activity as u64);
    drain_worker(&harness.processor).await;
    let done = check::Entity::find_by_id("composer-human-question")
        .one(&harness.crud_store.database_connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.outcome.as_deref(), Some("fits"));
    assert!(
        harness
            .crud_store
            .compaction_head(&crate::compaction::native_owner(
                &harness.workspace_id,
                &lineage.child_thread_id
            ))
            .await
            .unwrap()
            .is_none(),
        "the hidden Composer child is never warmed for hypothetical continuation"
    );
}

#[tokio::test]
async fn composer_captures_history_while_the_visible_root_is_still_summarizing() {
    composer_during_or_after_compaction(false).await;
}

#[tokio::test]
async fn composer_turn_start_uses_resume_after_real_checkpoint_publication() {
    composer_during_or_after_compaction(true).await;
}

async fn composer_during_or_after_compaction(published: bool) {
    pioneer_postgres_test::with_database(async |fixture| {
    let provider = Arc::new(CaptureSummaryProvider::new(
        r#"<task_result>{"summary":"foreground completed","data":{"answer":"ready"}}</task_result>"#,
    ).with_valid_summary_completion());
    let sessions = Arc::new(SessionManager::new());
    let (tx, mut rx) = crate::session::test_support::outbound_channel(256);
    let connection = register_authenticated_test_connection(sessions.as_ref(), tx).await;
    let (manager, store, workspace) = crate::message::tests::setup_postgres_workspace_manager(fixture).await;
    let processor = review_enabled_processor(
        phase_13_provider_registry(provider.clone()),
        sessions.clone(),
        manager,
        store.clone(),
    );
    sessions
        .set_connection_workspace(connection, Some(workspace.clone()))
        .await;
    let harness = Phase13CompactionHarness {
        processor,
        crud_store: store,
        workspace_id: workspace,
    };
    // review_enabled_processor defaults to echo, while this registry exposes
    // summary-capture. Admit the actual root summarizer before pausing the background call.
    harness
        .processor
        .apply_compaction_settings(pioneer_compaction::CompactionSettings {
            selection: Some(pioneer_compaction::ModelSelection {
                service_mode: None,
                context_authority: None,
                context_window: None,
                transport: pioneer_compaction::Transport::Api,
                instance: "summary-capture".into(),
                model: "test-model".into(),
                effort: None,
            }),
        })
        .unwrap();
    enable_worker(&harness).await;
    harness.processor.bind_task_bridge().await;
    let started = harness
        .processor
        .thread_manager
        .thread_start_seeded(
            connection,
            harness.workspace_id.clone(),
            ThreadStartParams {
                thread_id: "priority-composer-root".into(),
                workspace_id: harness.workspace_id.clone(),
                name: None,
                model: Some("test-model".into()),
                model_provider: Some("openai".into()),
                sandbox: Some(SandboxMode::FullAccess),
                mode: Some(ThreadMode::Agent),
                origin_kind: Some(ThreadOriginKind::Collaborative),
                sidebar_visibility: Some(ThreadSidebarVisibility::Visible),
                visibility: None,
                agent_nickname: None,
                agent_role: None,
            },
            None,
            None,
        )
        .await
        .unwrap();
    harness
        .crud_store
        .upsert_thread_model(
            &started.response.thread,
            pioneer_protocol::PersistedActorRef::System,
        )
        .await
        .unwrap();
    human_input(
        &harness,
        "priority-composer-root",
        "priority-old-answer",
        phase_13_now_secs(),
        "prior root request",
    )
    .await;
    answer(
        &harness,
        "priority-composer-root",
        "priority-old-answer",
        phase_13_now_secs(),
        &"prior-root-work ".repeat(80_000),
    )
    .await;
    if published {
        drain_worker(&harness.processor).await;
        let owner = crate::compaction::native_owner(&harness.workspace_id, "priority-composer-root");
        assert!(harness.crud_store.compaction_head(&owner).await.unwrap().is_some());
        let before = harness.processor.resumed_capture_count.load(Ordering::SeqCst);
        let request = generate_test_request_id("resume-composer", "start");
        harness.processor.process_request_for_connection(connection, &json!({
            "jsonrpc":"2.0","id":request,"method":"turn/start",
            "params":{"thread_id":"priority-composer-root","turn_id":"resume-question",
                "input":[{"type":"text","text":"resume-composer-command"}],
                "model":"test-model","model_provider":"openai","mode":"Agent"}
        }).to_string()).await;
        let response = recv_response_by_id(&mut rx, &request).await;
        let accepted: TurnStartResponse = serde_json::from_value(response.result).unwrap();
        assert_eq!(accepted.turn.id, "resume-question");
        let tasks = harness.crud_store.list_tasks_created_by_turn(
            &harness.workspace_id, "priority-composer-root", "resume-question"
        ).await.unwrap();
        let task = tasks.first().expect("composer task").id.clone();
        let status = wait_for_task_status(harness.crud_store.clone(), &task, TaskStatus::Completed).await;
        assert_eq!(status, TaskStatus::Completed);
        assert!(harness.processor.resumed_capture_count.load(Ordering::SeqCst)>before,
            "turn/start must actually accept a resumed capture");
        let requests = provider.requests.lock().unwrap();
        assert!(requests.iter().any(|request| {
            request.messages.first().is_none_or(|m| m.content != pioneer_compaction::summary::INSTRUCTIONS)
                && request.messages.iter().any(|m| m.content.contains("resume-composer-command"))
                && !request.messages.iter().any(|m| m.content.contains("prior-root-work"))
        }));
        return Ok(());
    }
    provider.pause_first.store(true, Ordering::SeqCst);
    harness
        .processor
        .poll_completed_history_checks()
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), provider.request_recorded.notified())
        .await
        .expect("root summarizer must reach the paused provider");
    assert!(provider.requests.lock().unwrap()[0].messages.first().is_some_and(
        |message| message.content == pioneer_compaction::summary::INSTRUCTIONS
    ));
    let background = harness.processor.completed_history_checks.lock().await;
    assert!(background.values().any(|job| {
        job.handle
            .as_ref()
            .is_some_and(|handle| !handle.is_finished())
    }));
    drop(background);
    // Capture must make progress even with the actual root provider paused.
    // The oversized request may need that provider's result after sizing.
    harness.processor.arm_completed_history_preparation_barrier("__native_history_captured__");
    let request = generate_test_request_id("priority-composer", "start");
    harness
        .processor
        .process_request_for_connection(
            connection,
            &json!({
                "jsonrpc":"2.0","id":request,"method":"turn/start",
                "params":{"thread_id":"priority-composer-root","turn_id":"priority-new-question",
                    "input":[{"type":"text","text":"priority-new-composer-command"}],
                    "model":"test-model","model_provider":"openai","mode":"Agent"}
            })
            .to_string(),
        )
        .await;
    let response = recv_response_by_id(&mut rx, &request).await;
    let _: TurnStartResponse = serde_json::from_value(response.result).unwrap();
    tokio::time::timeout(Duration::from_secs(30),
        harness.processor.wait_for_completed_history_preparation_barrier()
    ).await.expect("Composer capture must not join root cleanup");
    let jobs = harness.processor.completed_history_checks.lock().await;
    let active = jobs.get(&(harness.workspace_id.clone(), "priority-composer-root".to_owned())).unwrap();
    assert!(active.handle.as_ref().is_some_and(|handle| !handle.is_finished()));
    drop(jobs);
    let stopped = pioneer_entity::compaction_execution_stop::Entity::find()
        .filter(pioneer_entity::compaction_execution_stop::Column::TurnId.eq("priority-old-answer"))
        .one(&harness.crud_store.database_connection()).await.unwrap();
    assert!(stopped.is_none(), "new human input is not an explicit Stop");
    provider.release_paused_call();
    harness.processor.release_completed_history_preparation_barrier();
    // The paused request contains the large root transcript. Avoid cloning
    // it on every poll of this current-thread runtime while the child starts.
    let foreground = tokio::time::timeout(Duration::from_secs(30), async {
        let mut seen = 1;
        loop {
            provider.request_recorded.notified().await;
            let requests = provider.requests.lock().unwrap();
            if requests[seen..].iter().any(|request| {
                request.messages.first().is_none_or(|message| {
                    message.content != pioneer_compaction::summary::INSTRUCTIONS
                }) && request
                    .messages
                    .iter()
                    .any(|message| message.content.contains("priority-new-composer-command"))
            }) {
                break;
            }
            seen = requests.len();
        }
    })
    .await;
    let tasks = harness
        .crud_store
        .list_tasks_created_by_turn(
            &harness.workspace_id,
            "priority-composer-root",
            "priority-new-question",
        )
        .await
        .unwrap();
    let composer = tasks.first().unwrap();
    if foreground.is_err() {
        let state = harness.crud_store.get_task(&composer.id).await.unwrap().unwrap();
        let runs = state.runs.iter().map(|run| (&run.status, &run.error)).collect::<Vec<_>>();
        let mut child_turns = Vec::new();
        for child in &state.task_run_turns {
            let turn = harness.crud_store.get_turn(&child.thread_id, &child.turn_id).await.unwrap();
            child_turns.push((&child.turn_id, turn.map(|(_, turn)| (turn.status, turn.error))));
        }
        let old = check::Entity::find_by_id("priority-old-answer")
            .one(&harness.crud_store.database_connection())
            .await
            .unwrap();
        panic!(
            "technical Composer must complete with the accepted input, \
             background={:?}, runs={runs:?}, child turns={child_turns:?}, provider calls={}",
            old.and_then(|row| row.outcome),
            provider.call_count(),
        );
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if harness
                .processor
                .completed_history_checks
                .lock()
                .await
                .values()
                .all(|job| {
                    job.handle
                        .as_ref()
                        .is_none_or(tokio::task::JoinHandle::is_finished)
                })
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the admitted root batch must settle after releasing the provider");
    assert!(harness.crud_store.compaction_head(&crate::compaction::native_owner(
        &harness.workspace_id,"priority-composer-root"
    )).await.unwrap().is_some(), "a superseded check can still publish its admitted prefix");
    let old = check::Entity::find_by_id("priority-old-answer")
        .one(&harness.crud_store.database_connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old.outcome.as_deref(), Some("cancelled"));
    let status = wait_for_task_status(
        harness.crud_store.clone(),
        &composer.id,
        TaskStatus::Completed,
    )
    .await;
    let state = harness
        .crud_store
        .get_task(&composer.id)
        .await
        .unwrap()
        .unwrap();
    if status != TaskStatus::Completed {
        let turns: Vec<_> = state
            .task_run_turns
            .iter()
            .map(|turn| turn.turn_id.clone())
            .collect();
        let events = pioneer_entity::turn_event::Entity::find()
            .filter(pioneer_entity::turn_event::Column::TurnId.is_in(turns))
            .filter(pioneer_entity::turn_event::Column::EventType.eq("turn/blocked"))
            .all(&harness.crud_store.database_connection())
            .await
            .unwrap();
        eprintln!("Composer blocked events: {events:?}");
    }
    assert_eq!(status, TaskStatus::Completed, "Composer state: {state:?}");
    let lineage =
        wait_for_child_lineage_for_run(harness.crud_store.clone(), &state.runs.last().unwrap().id)
            .await;
    assert_ne!(lineage.child_thread_id, "priority-composer-root");
    harness.processor.suspend_completed_history_checks().await;
    Ok(())
    }).await.unwrap();
}

#[pioneer_postgres_test::postgres_test]
async fn native_and_cli_rebudget_a_publication_racing_the_accepted_capture() {
    publication_racing_capture(PublishedHistory::QuestionAndAnswer).await;
}

#[pioneer_postgres_test::postgres_test]
async fn native_finishes_only_the_uncovered_answer_and_cli_reuses_the_result() {
    publication_racing_capture(PublishedHistory::QuestionOnly).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PublishedHistory {
    QuestionOnly,
    QuestionAndAnswer,
}

async fn publication_racing_capture(published: PublishedHistory) {
    let summary = [
        "Goal and constraints",
        "Decisions and rationale",
        "Completed work and results",
        "Failed attempts and unknowns",
        "Current work and next step",
        "Source references",
    ]
    .map(|heading| format!("## {heading}\nroot-prepared-checkpoint-fact"))
    .join("\n\n");
    let provider = Arc::new(CaptureSummaryProvider::new(&summary));
    let harness =
        setup_phase_13_compaction_harness(phase_13_provider_registry(provider.clone())).await;
    enable_worker(&harness).await;
    let at = phase_13_now_secs();

    human_input(&harness, "warm-root", "first", at, "first question").await;
    answer(
        &harness,
        "warm-root",
        "first",
        at,
        &format!("old-answer-marker {}", "🧪 ".repeat(200_000)),
    )
    .await;
    provider.pause_first.store(true, Ordering::SeqCst);
    harness
        .processor
        .poll_completed_history_checks()
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(30),
        provider.request_recorded.notified(),
    )
    .await
    .expect("the first batch should reach the provider");
    // The oversized answer starts its own batch. Interrupting the first
    // batch can publish only the question, even if the answer already exists.
    let owner = crate::compaction::native_owner(&harness.workspace_id, "warm-root");
    if published == PublishedHistory::QuestionAndAnswer {
        provider.pause_first.store(true, Ordering::SeqCst);
        provider.release_paused_call();
        tokio::time::timeout(
            Duration::from_secs(30),
            provider.request_recorded.notified(),
        )
        .await
        .expect("the answer batch should reach the provider");
    }
    let captured_head = harness.crud_store.compaction_head(&owner).await.unwrap();
    assert_eq!(
        captured_head.is_some(),
        published == PublishedHistory::QuestionAndAnswer
    );
    human_input(
        &harness,
        "warm-root",
        "warm-root-next",
        at + 1,
        "uncovered-next-input",
    )
    .await;
    let deadline = u64::try_from(chrono::Utc::now().timestamp_millis())
        .unwrap()
        .saturating_add(pioneer_compaction::OPERATION_MILLIS);
    let transfer = harness
        .processor
        .capture_cli_transfer_projection(
            &harness.workspace_id,
            "warm-root",
            "warm-root-next",
            deadline,
        )
        .await
        .unwrap();
    assert_eq!(transfer.expected_checkpoint, captured_head);
    harness
        .processor
        .arm_completed_history_preparation_barrier("__native_history_captured__");
    let events = Arc::new(pioneer_runtime_events::ExecutionEventHub::new());
    let context = NativeContext {
        context_budget: None,
        summary_context: None,
        overflow_recovery: false,
        recovery_deadline_ms: None,
        workspace_id: harness.workspace_id.clone(),
        thread_id: "warm-root".into(),
        turn_id: "warm-root-next".into(),
        conversation_thread_id: None,
        provider_instance: "openai".into(),
        provider: provider.clone(),
        events: events.clone(),
        cancellation: tokio_util::sync::CancellationToken::new(),
    };
    let controller =
        crate::compaction::GatewayNativeContextController::new(Arc::downgrade(&harness.processor));
    let prepare = controller.prepare(
        &context,
        ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "test-model".into(),
            messages: vec![pioneer_provider::ChatMessage::user("uncovered-next-input")],
            temperature: None,
            max_tokens: Some(1024),
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        },
        None,
        false,
    );

    tokio::pin!(prepare);
    tokio::select! {
        _ = harness.processor.wait_for_completed_history_preparation_barrier() => {}
        _ = &mut prepare => panic!("foreground did not pause after capture"),
        _ = tokio::time::sleep(Duration::from_secs(30)) => panic!("foreground joined background before sizing"),
    }
    provider.release_paused_call();
    drain_worker(&harness.processor).await;
    let published_head = harness
        .crud_store
        .compaction_head(&owner)
        .await
        .unwrap()
        .expect("old batch published");
    assert_ne!(Some(&published_head), captured_head.as_ref());
    {
        let requests = provider.requests.lock().unwrap();
        let saw = |marker: &str| {
            requests
                .iter()
                .flat_map(|r| &r.messages)
                .any(|m| m.content.contains(marker))
        };
        assert!(saw("first question"));
        assert_eq!(
            saw("old-answer-marker"),
            published == PublishedHistory::QuestionAndAnswer
        );
    }
    let background_calls = provider.call_count();
    harness
        .processor
        .release_completed_history_preparation_barrier();
    let prepared = prepare.await.unwrap();
    let head = harness
        .crud_store
        .compaction_head(&owner)
        .await
        .unwrap()
        .unwrap();
    let calls = provider.call_count();
    match published {
        PublishedHistory::QuestionAndAnswer => {
            assert_eq!(head, published_head);
            assert_eq!(
                calls, background_calls,
                "the winning checkpoint already fits"
            );
        }
        PublishedHistory::QuestionOnly => {
            assert_ne!(
                head, published_head,
                "the oversized answer still needs a checkpoint"
            );
            let requests = provider.requests.lock().unwrap();
            let foreground = &requests[background_calls..];
            assert!(
                foreground
                    .iter()
                    .flat_map(|r| &r.messages)
                    .any(|m| m.content.contains("old-answer-marker")),
                "the uncovered answer must reach the summarizer"
            );
            assert!(
                foreground
                    .iter()
                    .flat_map(|r| &r.messages)
                    .all(|m| !m.content.contains("first question")),
                "the covered question must not be summarized twice"
            );
        }
    }
    let messages = prepared.request.messages;
    assert!(
        messages
            .iter()
            .any(|message| message.content.contains("uncovered-next-input"))
    );
    assert!(
        !messages
            .iter()
            .any(|message| message.content.contains("old-answer-marker"))
    );
    assert_eq!(
        messages
            .iter()
            .filter(|message| message
                .provenance
                .as_ref()
                .is_some_and(|origin| origin.sources.iter().any(|source| source.id == head)))
            .count(),
        1
    );
    // CLI captured history before publication. It must adopt the final head
    // without replaying either the covered prefix or the answer.
    let mut diagnostic = pioneer_crud::compaction::HistoryCheckDiagnostic::default();
    let outcome = crate::compaction::prepare_completed_history_owned(
        &harness.processor,
        &harness.crud_store,
        &harness.workspace_id,
        "warm-root",
        "warm-root-next",
        &pioneer_compaction::ModelSelection {
            transport: pioneer_compaction::Transport::Claude,
            instance: "fixture-cli".into(),
            model: "unknown-cli-model".into(),
            service_mode: None,
            context_authority: None,
            context_window: None,
            effort: None,
        },
        &pioneer_compaction::CompactionSettings::default(),
        None,
        Arc::new(HistoricalCommandBackgroundObserver),
        tokio_util::sync::CancellationToken::new(),
        crate::compaction::ContextWorkPriority::Foreground,
        Some(deadline),
        None,
        0,
        None,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        Some(transfer),
        None,
        None,
        &mut diagnostic,
    )
    .await
    .unwrap();
    assert_eq!(outcome, pioneer_crud::compaction::HistoryCheckOutcome::Fits);
    assert_eq!(calls, provider.call_count());
    assert_eq!(
        harness.crud_store.compaction_head(&owner).await.unwrap(),
        Some(head)
    );
    events.shutdown_progress().await;
}

/// Exercise the same item/started -> item/completed pair as turn/start.
/// Capturing directly after materialize_turn_start masks epoch invalidation.
async fn check_resume_after_publication(h: &Phase13CompactionHarness, root: &str, head: &str) {
    let store = &h.crud_store;
    let ws = h.workspace_id.as_str();
    let turn = "warm-root-next";
    let before = store.compaction_projection_version(ws, root).await.unwrap();
    h.processor
        .emit_user_message_item_lifecycle_with_live_delivery(
            ws,
            root,
            turn,
            &[UserInput::Text {
                text: "uncovered-next-input".into(),
                text_elements: vec![],
            }],
            &[],
            true,
        )
        .await
        .unwrap();
    let epoch = store.compaction_projection_version(ws, root).await.unwrap();
    assert_eq!(
        epoch,
        before + 1,
        "dispatch fences still observe the item change"
    );
    let principal = authenticated_test_superuser();
    let capture = || {
        h.processor.capture_authorized_task_basis_prepared(
            store,
            &principal,
            ws,
            root,
            Some(turn),
            Some(turn),
            None,
        )
    };
    let fast = capture().await.unwrap();
    assert!(
        fast.publication
            .lanes
            .last()
            .unwrap()
            .fence
            .resume_turns
            .is_some()
    );
    store
        .verify_history_for_dispatch(ws, &fast.publication)
        .await
        .unwrap();
    let denied = authenticated_test_member_collaborator();
    assert!(
        h.processor
            .capture_authorized_task_basis_prepared(
                store,
                &denied,
                ws,
                root,
                Some(turn),
                Some(turn),
                None
            )
            .await
            .is_err()
    );
    // Simulate an existing installation without a continuation. The same
    // request must yield identical messages, provenance and accepted scopes.
    store
        .database_connection()
        .execute_raw(sea_orm::Statement::from_sql_and_values(
            sea_orm::DbBackend::Postgres,
            "UPDATE compaction_context SET history_resume=NULL WHERE thread_id=$1 AND head=$2",
            [root.into(), head.into()],
        ))
        .await
        .unwrap();
    let full = capture().await.unwrap();
    assert!(
        full.publication
            .lanes
            .last()
            .unwrap()
            .fence
            .resume_turns
            .is_none()
    );
    assert_eq!(fast.messages, full.messages);
    assert_eq!(fast.accepted_scopes, full.accepted_scopes);
    assert_eq!(fast.checkpoint, full.checkpoint);
    let maintenance = store.with_maintenance_access();
    assert!(
        !maintenance
            .refresh_history_resume(ws, root, head, before)
            .await
            .unwrap()
    );
    assert!(
        maintenance
            .refresh_history_resume(ws, root, head, epoch)
            .await
            .unwrap()
    );
    assert!(
        !maintenance
            .refresh_history_resume(ws, root, head, epoch)
            .await
            .unwrap()
    );
    let rebuilt = capture().await.unwrap();
    assert!(
        rebuilt
            .publication
            .lanes
            .last()
            .unwrap()
            .fence
            .resume_turns
            .is_some()
    );
    assert_eq!(rebuilt.messages, full.messages);
}
