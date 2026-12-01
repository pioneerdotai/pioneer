use super::*;
use pioneer_protocol::{
    TaskDependencyTriggerMode, TaskDependencyTriggerPolicy, TaskSubscriptionEvent,
    TaskSubscriptionSchedule, TaskSubscriptionSource,
};

async fn monitor(
    runtime: &TaskRuntime,
    worker: &str,
    schedule: Option<TaskSubscriptionSchedule>,
) -> pioneer_protocol::TaskCreateResponse {
    let mut params = create_params(TaskTriggerSpec::Dependency {
        policy: TaskDependencyTriggerPolicy {
            mode: TaskDependencyTriggerMode::TaskEvents,
            depends_on_task_ids: vec![worker.to_owned()],
            events: vec![
                TaskSubscriptionEvent::ReviewRequired,
                TaskSubscriptionEvent::RunCancelled,
            ],
            schedule,
        },
    });
    configure_agent_task(&mut params);
    params.owner_kind = TaskOwnerKind::Thread;
    params.owner_id = Some(TEST_PARENT_THREAD_ID.into());
    params.created_by_thread_id = params.owner_id.clone();
    let mut spec = agent_spec(3);
    spec.prompt.instructions = vec!["Read the current worker candidate.".into()];
    spec.prompt.output_instructions = Some("Return the verdict.".into());
    params.agent_spec = Some(spec);
    params.concurrency_policy = Some(TaskConcurrencyPolicy {
        key: None,
        max_parallel_runs: 1,
        on_conflict: TaskConcurrencyConflictPolicy::Queue,
    });
    runtime
        .service()
        .create_task(task_create_context_for(&params), params)
        .await
        .unwrap()
}

async fn late_review_source(runtime: &TaskRuntime, worker: &str) -> TaskSubscriptionSource {
    let (mut sources, next) = runtime
        .service()
        .store()
        .task_subscription_catch_up(worker, &[TaskSubscriptionEvent::ReviewRequired], None)
        .await
        .unwrap();
    assert!(next.is_none());
    assert_eq!(sources.len(), 1);
    sources.remove(0)
}

#[tokio::test]
async fn subscriptions_replay_late_candidate_revisions_and_pause_without_losing_queue_order() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (worker, worker_run, candidate) = create_waiting_review_agent_task(
            &runtime,
            3,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let mut another = create_params(TaskTriggerSpec::Immediate);
        another.owner_kind = TaskOwnerKind::Thread;
        another.owner_id = Some(TEST_PARENT_THREAD_ID.into());
        another.created_by_thread_id = another.owner_id.clone();
        let another = runtime
            .service()
            .create_task(TaskCreateContext::default(), another)
            .await?;
        let another_run = another.run.unwrap();
        let first = monitor(&runtime, &worker, None).await;
        let second = monitor(
            &runtime,
            &worker,
            Some(TaskSubscriptionSchedule::Interval {
                interval_seconds: 3600,
                interval_anchor_at: None,
                catch_up_policy: None,
            }),
        )
        .await;
        assert!(first.run.is_none() && second.run.is_none());
        assert_eq!(first.task.status, TaskStatus::Waiting);
        assert!(second.trigger.next_fire_at.is_some());
        let service = runtime.service();
        let store = service.store();
        let frontier = store
            .task_event_subscriber_frontier(&worker)
            .await?
            .expect("committed trigger projects subscription index");
        let mut subscribers = store.task_event_subscribers(&worker, "", &frontier).await?;
        subscribers.sort();
        let mut expected = vec![first.task.id.clone(), second.task.id.clone()];
        expected.sort();
        assert_eq!(subscribers, expected);

        let late = late_review_source(&runtime, &worker).await;
        assert_eq!(late.candidate_id.as_deref(), Some(candidate.as_str()));
        let snapshot = second.trigger.next_fire_at;
        let (one, replay, other) = tokio::join!(
            service.enqueue_task_subscription(&first.task.id, &late),
            service.enqueue_task_subscription(&first.task.id, &late),
            service.enqueue_task_subscription(&second.task.id, &late),
        );
        one?;
        replay?;
        other?;
        let first_run = store
            .get_task(&first.task.id)
            .await?
            .unwrap()
            .runs
            .remove(0);
        let mixed = store.get_task(&second.task.id).await?.unwrap();
        assert_eq!(mixed.runs.len(), 1);
        assert_eq!(mixed.triggers[0].next_fire_at, snapshot);
        runtime.process_due_once(snapshot.unwrap()).await?;
        let due = store.get_task(&second.task.id).await?.unwrap();
        assert_eq!(due.runs.len(), 2);
        let timer = due.runs[1].trigger_input.as_ref().unwrap();
        assert_eq!(timer.scheduled_at, snapshot);
        assert!(timer.task_event.is_none());
        assert_eq!(
            first_run
                .trigger_input
                .as_ref()
                .unwrap()
                .task_event
                .as_ref(),
            Some(&late)
        );
        assert!(
            store
                .claim_task_run_for_dispatch(&first_run.id, first_run.created_at)
                .await?
                .is_some()
        );

        let context = parent_accept_context_for_candidate(&runtime, &worker, &candidate).await;
        let revision = service
            .revise_task_result_candidate(
                context,
                revise_params(worker.clone(), worker_run.clone(), candidate),
            )
            .await?;
        assert!(!store.current_subscription_source(&late).await?);
        let mut turn = revision.task_run_turn;
        let timestamp = turn.created_at + 1;
        turn.status = TaskRunTurnStatus::CandidateCreated;
        turn.completed_at = Some(timestamp);
        let replacement = TaskResultCandidate {
            id: format!("replacement_{}", worker_run),
            task_id: worker.clone(),
            run_id: worker_run.clone(),
            task_run_turn_id: turn.id.clone(),
            thread_id: turn.thread_id.clone(),
            turn_id: turn.turn_id.clone(),
            round: turn.round,
            status: TaskResultCandidateStatus::PendingReview,
            result: None,
            extraction_error: None,
            summary: Some("revision".into()),
            diagnostics: Vec::new(),
            final_review_event_id: None,
            created_at: timestamp,
            updated_at: timestamp,
            resolved_at: None,
        };
        TaskExecutionHandle::new(
            store.clone(),
            runtime.event_bus(),
            worker.clone(),
            worker_run,
        )
        .record_pending_review_result_candidate(turn, replacement.clone(), timestamp)
        .await?;
        let updated = late_review_source(&runtime, &worker).await;
        assert_eq!(
            updated.candidate_id.as_deref(),
            Some(replacement.id.as_str())
        );
        assert_ne!(updated.event_id, late.event_id);

        service
            .pause_task(
                TaskMutationContext::default(),
                TaskPauseParams {
                    task_id: first.task.id.clone(),
                    reason: None,
                },
            )
            .await?;
        let closing = store
            .prepare_task_terminal_transition(TaskEventPayload::RunCancelled {
                task_id: first.task.id.clone(),
                run_id: first_run.id,
                reason: Some("first monitor run cancelled".into()),
                cancelled_at: timestamp,
            })
            .await?;
        service
            .enqueue_task_subscription(&first.task.id, &updated)
            .await?;
        let after = store.get_task(&first.task.id).await?.unwrap();
        assert_eq!(after.runs.len(), 2);
        let waiting = &after.runs[1];
        assert!(
            store
                .claim_task_run_for_dispatch(&waiting.id, waiting.created_at)
                .await?
                .is_none(),
        );
        store.commit_task_terminal_transition(closing).await?;
        assert!(
            store
                .claim_task_run_for_dispatch(&waiting.id, waiting.created_at)
                .await?
                .is_none()
        );

        // Recreate the runtime from the same durable store, including the
        // subscription, queue, pause and idempotency records.
        let recovered = TaskRuntime::new(store.clone());
        recovered
            .service()
            .enqueue_task_subscription(&first.task.id, &updated)
            .await?;
        assert_eq!(store.get_task(&first.task.id).await?.unwrap().runs.len(), 2);
        recovered
            .service()
            .resume_task(
                TaskMutationContext::default(),
                TaskResumeParams {
                    task_id: first.task.id.clone(),
                    reason: None,
                    retry_revision_turn_id: None,
                },
            )
            .await?;
        assert!(
            store
                .claim_task_run_for_dispatch(&waiting.id, waiting.created_at)
                .await?
                .is_some()
        );

        let service = recovered.service();
        let mut edited = second.trigger.spec.clone();
        let TaskTriggerSpec::Dependency { policy } = &mut edited else {
            unreachable!()
        };
        policy.depends_on_task_ids.push(another.task.id.clone());
        let before_edit = store.get_task(&second.task.id).await?.unwrap().triggers[0].next_fire_at;
        let update = service
            .update_task(
                TaskMutationContext::default(),
                TaskUpdateParams {
                    task_id: second.task.id.clone(),
                    trigger: Some(TaskTriggerInput {
                        spec: edited.clone(),
                    }),
                    ..Default::default()
                },
            )
            .await?;
        assert_eq!(update.trigger.as_ref().unwrap().next_fire_at, before_edit);
        assert!(
            store
                .task_event_subscriber_frontier(&another.task.id)
                .await?
                .is_some()
        );
        // Restore the actor slot/queue path by leaving the schedule run queued,
        // and publish a terminal outcome from its second source.
        let terminal = store
            .append_task_event(
                TaskEventPayload::RunCancelled {
                    task_id: another.task.id.clone(),
                    run_id: another_run.id,
                    reason: Some("second source finished".into()),
                    cancelled_at: timestamp,
                },
                timestamp,
            )
            .await?;
        let terminal =
            pioneer_crud::task_subscription_source(&terminal.id, &terminal.payload).unwrap();
        assert!(store.current_subscription_source(&terminal).await?);
        service
            .enqueue_task_subscription(&second.task.id, &terminal)
            .await?;
        assert_eq!(
            store.get_task(&second.task.id).await?.unwrap().runs.len(),
            3
        );
        let TaskTriggerSpec::Dependency { policy } = &mut edited else {
            unreachable!()
        };
        policy
            .depends_on_task_ids
            .retain(|id| id != &another.task.id);
        service
            .update_task(
                TaskMutationContext::default(),
                TaskUpdateParams {
                    task_id: second.task.id.clone(),
                    trigger: Some(TaskTriggerInput { spec: edited }),
                    ..Default::default()
                },
            )
            .await?;
        assert!(
            store
                .task_event_subscriber_frontier(&another.task.id)
                .await?
                .is_none()
        );

        recovered
            .service()
            .finish_task(
                TaskMutationContext::user(TEST_PRINCIPAL_ID),
                pioneer_protocol::TaskFinishParams {
                    task_id: first.task.id.clone(),
                    reason: None,
                },
            )
            .await?;
        let after_finish = store
            .task_event_subscriber_frontier(&worker)
            .await?
            .unwrap();
        assert_eq!(
            store
                .task_event_subscribers(&worker, "", &after_finish)
                .await?,
            vec![second.task.id.clone()]
        );
        // Publish a fresh selected outcome from the configured worker after finish.
        recovered
            .service()
            .cancel_task(
                TaskMutationContext::default(),
                TaskCancelParams {
                    task_id: worker.clone(),
                    reason: Some("worker cancelled after monitor finish".into()),
                    scope: pioneer_protocol::TaskCancelScope::TaskOnly,
                },
            )
            .await?;
        let fresh = store
            .list_task_events_after(&worker, 0)
            .await?
            .into_iter()
            .rev()
            .filter_map(|row| pioneer_crud::task_subscription_source(&row.id, &row.payload))
            .find(|event| event.event == TaskSubscriptionEvent::RunCancelled)
            .expect("configured worker committed a new terminal event");
        assert!(store.current_subscription_source(&fresh).await?);
        assert!(
            first
                .trigger
                .spec
                .subscription()
                .unwrap()
                .events
                .contains(&fresh.event)
        );
        let history = store.list_task_events_after(&first.task.id, 0).await?;
        assert!(!history.iter().any(|event| matches!(&event.payload,
            TaskEventPayload::RunCreated { run, .. }
                if run.trigger_input.as_ref().and_then(|input| input.task_event.as_ref())
                    .is_some_and(|source| source.event_id == fresh.event_id)
        )));
        // A still-registered control subscriber proves the same event admits.
        recovered
            .service()
            .enqueue_task_subscription(&second.task.id, &fresh)
            .await?;
        assert_eq!(store.get_task_runs(&second.task.id).await?.len(), 4);
        recovered
            .service()
            .enqueue_task_subscription(&first.task.id, &fresh)
            .await?;
        assert_eq!(store.get_task_runs(&first.task.id).await?.len(), 2);
        recovered
            .service()
            .cancel_task(
                TaskMutationContext::default(),
                TaskCancelParams {
                    task_id: second.task.id.clone(),
                    reason: None,
                    scope: pioneer_protocol::TaskCancelScope::TaskOnly,
                },
            )
            .await?;
        recovered
            .service()
            .enqueue_task_subscription(&second.task.id, &updated)
            .await?;
        assert_eq!(
            store.get_task(&second.task.id).await?.unwrap().runs.len(),
            4
        );
        assert!(
            store
                .task_event_subscriber_frontier(&worker)
                .await?
                .is_none()
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn subscriptions_preserve_an_armed_skip_missed_interval_across_an_edit() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (worker, _, _) = create_waiting_review_agent_task(
            &runtime,
            3,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let monitor = monitor(
            &runtime,
            &worker,
            Some(TaskSubscriptionSchedule::Interval {
                interval_seconds: 3600,
                interval_anchor_at: None,
                catch_up_policy: Some(pioneer_protocol::TaskTriggerCatchUpPolicy::skip_missed()),
            }),
        )
        .await;
        let deadline = monitor.trigger.next_fire_at.unwrap();
        runtime.process_due_once(deadline - 1).await?;
        let mut spec = monitor.trigger.spec;
        let TaskTriggerSpec::Dependency { policy } = &mut spec else {
            unreachable!()
        };
        policy
            .events
            .retain(|event| *event != TaskSubscriptionEvent::RunCancelled);
        let service = runtime.service();
        let updated = service
            .update_task(
                TaskMutationContext::default(),
                TaskUpdateParams {
                    task_id: monitor.task.id.clone(),
                    trigger: Some(TaskTriggerInput { spec }),
                    ..Default::default()
                },
            )
            .await?;
        assert_eq!(updated.trigger.unwrap().next_fire_at, Some(deadline));

        runtime.process_due_once(deadline + 1).await?;
        let response = service.store().get_task(&monitor.task.id).await?.unwrap();
        assert_eq!(response.runs.len(), 1);
        assert_eq!(
            response.runs[0]
                .trigger_input
                .as_ref()
                .unwrap()
                .scheduled_at,
            Some(deadline)
        );
        assert_eq!(response.triggers[0].next_fire_at, Some(deadline + 3600));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn subscriptions_catch_up_terminal_outcome_preceding_a_new_queued_run() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let service = runtime.service();
        let store = service.store();
        let source = service
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Interval {
                    interval_seconds: 3600,
                    interval_anchor_at: None,
                    catch_up_policy: None,
                }),
            )
            .await?;
        let deadline = source.trigger.next_fire_at.unwrap();
        runtime.process_due_once(deadline).await?;
        let mut runs = store.get_task_runs(&source.task.id).await?;
        let first = runs.remove(0);
        let terminal = store
            .append_task_event(
                TaskEventPayload::RunCancelled {
                    task_id: source.task.id.clone(),
                    run_id: first.id.clone(),
                    reason: Some("first occurrence was cancelled".into()),
                    cancelled_at: deadline + 1,
                },
                deadline + 1,
            )
            .await?;
        store
            .advance_task_event_fanout_cursor(&source.task.id, terminal.sequence)
            .await?;
        runtime.process_due_once(deadline + 3600).await?;
        let runs = store.get_task_runs(&source.task.id).await?;
        assert!(runs.iter().any(|run| run.run_number > first.run_number
            && matches!(
                run.status,
                TaskRunStatus::Queued | TaskRunStatus::Starting | TaskRunStatus::Running
            )));

        let (events, next) = store
            .task_subscription_catch_up(
                &source.task.id,
                &[TaskSubscriptionEvent::RunCancelled],
                None,
            )
            .await?;
        assert!(next.is_none());
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].run_id, first.id);
        assert_eq!(events[0].event_id, terminal.id);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn subscriptions_publish_and_replay_only_the_final_revision_block() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (worker, run_id, candidate) = create_waiting_review_agent_task(
            &runtime,
            3,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let service = runtime.service();
        let store = service.store();
        let monitor = monitor(&runtime, &worker, None).await;
        let mut spec = monitor.trigger.spec;
        let TaskTriggerSpec::Dependency { policy } = &mut spec else {
            unreachable!()
        };
        policy.events = vec![TaskSubscriptionEvent::RunBlocked];
        service
            .update_task(
                TaskMutationContext::default(),
                TaskUpdateParams {
                    task_id: monitor.task.id.clone(),
                    trigger: Some(TaskTriggerInput { spec }),
                    ..Default::default()
                },
            )
            .await?;

        let context = parent_accept_context_for_candidate(&runtime, &worker, &candidate).await;
        let mut turn = service
            .revise_task_result_candidate(
                context,
                revise_params(worker.clone(), run_id.clone(), candidate),
            )
            .await?
            .task_run_turn;
        let now = turn.created_at + 1;
        turn.status = TaskRunTurnStatus::Blocked;
        turn.completed_at = Some(now);
        let mut error = crate::service::task_error(
            pioneer_protocol::TASK_REVISION_RETRY_PENDING,
            "automatic revision recovery pending".to_owned(),
            TaskErrorClass::Internal,
            Some(run_id.clone()),
        );
        let mut manual_error = error.clone();
        manual_error.code = pioneer_protocol::TASK_REVISION_RETRY_REQUIRED.to_owned();
        assert!(
            pioneer_crud::task_subscription_source(
                "manual",
                &TaskEventPayload::RunBlocked {
                    task_id: worker.clone(),
                    run_id: run_id.clone(),
                    error: Some(manual_error),
                    blocked_at: now,
                }
            )
            .is_none()
        );
        // The normal terminal writer leaves the revision itself recoverable.
        TaskExecutionHandle::new(
            store.clone(),
            runtime.event_bus(),
            worker.clone(),
            run_id.clone(),
        )
        .block_run_with_revision(turn.clone(), error.clone(), now)
        .await?;
        let selected = [TaskSubscriptionEvent::RunBlocked];
        let (before, _) = store
            .task_subscription_catch_up(&worker, &selected, None)
            .await?;
        assert!(before.is_empty());

        let blocker = pioneer_protocol::TaskRevisionRetryBlocker::MissingRecoveryJob;
        for _ in 0..2 {
            assert!(
                store
                    .stop_pending_task_revision_retry(&turn, blocker, now + 1)
                    .await?
            );
        }
        let (after, _) = store
            .task_subscription_catch_up(&worker, &selected, None)
            .await?;
        assert_eq!(after.len(), 1);
        let event = &after[0];
        let events = store.list_task_events_after(&worker, 0).await?;
        let live = events
            .iter()
            .filter_map(|row| pioneer_crud::task_subscription_source(&row.id, &row.payload))
            .filter(|source| source.event == TaskSubscriptionEvent::RunBlocked)
            .collect::<Vec<_>>();
        assert_eq!(live, after);
        assert_eq!(event.run_id, run_id);
        assert!(store.current_subscription_source(event).await?);

        blocker.apply(&mut error);
        assert_eq!(
            store
                .get_task_run(&run_id)
                .await?
                .unwrap()
                .error
                .unwrap()
                .code,
            error.code
        );
        service
            .enqueue_task_subscription(&monitor.task.id, event)
            .await?;
        service
            .enqueue_task_subscription(&monitor.task.id, event)
            .await?;
        assert_eq!(store.get_task_runs(&monitor.task.id).await?.len(), 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn subscriptions_admit_a_review_candidate_that_requires_extraction_revision() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (worker, _, candidate) = create_waiting_review_agent_task(
            &runtime,
            3,
            0,
            TaskResultCandidateStatus::ExtractionFailed,
        )
        .await;
        let monitor = monitor(&runtime, &worker, None).await;
        let service = runtime.service();
        let event = late_review_source(&runtime, &worker).await;
        assert_eq!(event.candidate_id.as_deref(), Some(candidate.as_str()));
        assert!(service.store().current_subscription_source(&event).await?);
        service
            .enqueue_task_subscription(&monitor.task.id, &event)
            .await?;
        assert_eq!(
            service.store().get_task_runs(&monitor.task.id).await?.len(),
            1
        );
        Ok(())
    })
    .await
    .unwrap();
}
