use super::*;

#[tokio::test]
async fn workflow_card_waits_for_its_predecessor_and_keeps_later_work_visible() {
    pioneer_postgres_test::with_database(async |fixture| {
        let workspace = "ws_workflow_timeline";
        let thread = "thread_workflow_timeline";
        let turn = "turn_workflow_timeline";
        let (store, _, _) =
            postgres_store_with_started_turn(fixture, workspace, thread, turn).await;
        let worker = store.with_maintenance_access();
        let id = "workflow:run";
        let key = work_item_projection_id(turn, id);
        let card = |sequence: i64, status: &str| {
            let item = TurnItem::SystemEvent {
                id: id.into(),
                level: SystemEventLevel::Info,
                message: status.into(),
                code: Some("workflow_run".into()),
                details: Some(serde_json::json!({"sequence": sequence, "status": status})),
            };
            if sequence == 1 {
                CanonicalTurnEventPayload::ItemCompleted(ItemCompletedNotification {
                    workspace_id: workspace.into(),
                    thread_id: thread.into(),
                    turn_id: turn.into(),
                    item,
                })
            } else {
                CanonicalTurnEventPayload::ItemUpdated(ItemUpdatedNotification {
                    workspace_id: workspace.into(),
                    thread_id: thread.into(),
                    turn_id: turn.into(),
                    item,
                })
            }
        };
        let start = |name| ItemStartedNotification {
            workspace_id: workspace.into(),
            thread_id: thread.into(),
            turn_id: turn.into(),
            item: safe_web_fetch_item(name),
        };
        let now = 1_700_000_010;
        store
            .accept_turn_event_before_projection_for_test(
                CanonicalTurnEventPayload::ItemStarted(start("before")),
                now,
            )
            .await?;
        let queued = card(1, "queued");
        // An accepted tool start still owns the first projection. A duplicate
        // card and a newer version can both arrive before that start is visible.
        worker
            .materialize_workflow_card(queued.clone(), now)
            .await?;
        worker
            .materialize_workflow_card(queued.clone(), now)
            .await?;
        worker
            .materialize_workflow_card(card(2, "running"), now)
            .await?;
        assert!(store.get_turn_work_item_projection(&key).await?.is_none());
        assert!(
            store
                .independent_item_uses_live_delivery(thread, turn, id)
                .await?
        );
        let live = crate::NATIVE_TURN_EVENT_LIVE_CONSUMER;
        let pending = worker
            .claim_due_turn_event_deliveries_with_deadline(live, now, 8)
            .await?;
        assert!(pending.deliveries.is_empty());
        assert_eq!(pending.next_eligible_at_unix, None);
        assert_eq!(
            store
                .replay_due_turn_event_projections(now + 61, 1)
                .await?
                .projected,
            1
        );
        let ready = worker
            .claim_due_turn_event_deliveries(live, now + 61, 8)
            .await?;
        assert_eq!(ready.len(), 1);
        let before = store
            .get_turn_work_item_projection(&work_item_projection_id(turn, "before"))
            .await?
            .unwrap();
        assert_eq!(ready[0].event.sequence, before.source_sequence);
        assert!(
            worker
                .complete_turn_event_delivery(&ready[0].id, &ready[0].claim_token, now + 61)
                .await?
        );

        // The original claim expired. Neither card needs another Workflow
        // pass or a second lease timeout, even after restarting the projector.
        let restored = CrudStore::new(store.database_connection());
        assert_eq!(
            restored
                .replay_due_turn_event_projections(now + 61, 8)
                .await?
                .projected,
            2
        );
        let first = store.get_turn_work_item_projection(&key).await?.unwrap();
        assert_eq!(first.source_sequence, before.source_sequence + 2);
        assert_eq!(first.status, WORK_ITEM_STATUS_RUNNING);
        assert!(
            store
                .independent_item_uses_live_delivery(thread, turn, id)
                .await?
        );
        worker.materialize_workflow_card(queued, now + 63).await?;
        assert_eq!(
            store
                .get_turn_work_item_projection(&key)
                .await?
                .unwrap()
                .source_sequence,
            first.source_sequence
        );
        store
            .materialize_item_started(start("after"), now + 64)
            .await?;
        for (sequence, status) in [(3, "running"), (4, "succeeded")] {
            worker
                .materialize_workflow_card(card(sequence, status), now + 64 + sequence)
                .await?;
            let current = store.get_turn_work_item_projection(&key).await?.unwrap();
            assert_eq!(current.order_key, first.order_key);
            assert!(current.source_sequence > first.source_sequence);
            let later = store
                .list_turn_work_item_projection_page(
                    turn,
                    Some(WORK_VISIBILITY_VISIBLE),
                    ProjectionPageAnchor::After(&first.order_key),
                    10,
                )
                .await?;
            assert_eq!(later.len(), 1);
            assert_eq!(later[0].item_id, "after");
        }
        assert_eq!(
            store
                .get_turn_work_item_projection(&key)
                .await?
                .unwrap()
                .status,
            WORK_ITEM_STATUS_COMPLETED
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cli_runtime_timeline_state_tracks_native_start_not_work_item_gaps() {
    pioneer_postgres_test::with_database(async |fixture| {
        let workspace_id = "ws_cli_timeline_state";
        let thread_id = "thread_cli_timeline_state";
        let turn_id = "turn_cli_timeline_state";
        let (store, _, _) =
            postgres_store_with_started_turn(fixture, workspace_id, thread_id, turn_id).await;
        let queued_at = unix_to_datetime(1_700_000_010);
        let running_at = unix_to_datetime(1_700_000_020);

        let initial = NewCliRuntimeTurnBinding {
            turn_id: turn_id.to_owned(),
            thread_id: thread_id.to_owned(),
            continuation_thread_id: thread_id.to_owned(),
            workspace_id: workspace_id.to_owned(),
            runtime_id: "codex".to_owned(),
            runtime_kind: "codex".to_owned(),
            native_thread_id: "codex-thread-timeline-state".to_owned(),
            native_turn_id: None,
            request_id: None,
            status: "starting".to_owned(),
            model: Some("gpt-5.6".to_owned()),
            cwd: Some("/tmp/project".to_owned()),
            sandbox_json: None,
            approval_policy: Some("on-request".to_owned()),
            input_mapping_json: "{}".to_owned(),
            created_at: queued_at,
            updated_at: queued_at,
        };
        let database = store.database_connection();
        let mut portable = database.work_signal("maintenance.portable").subscribe();
        portable.begin_pass(&database).await.unwrap();
        let (_, attempt) = store
            .prepare_cli_runtime_initial_turn_attempt(
                initial.clone(),
                "attempt-cli-timeline-state".to_owned(),
                1,
            )
            .await
            .expect("queued CLI runtime attempt should prepare");
        assert!(futures_util::FutureExt::now_or_never(portable.wait(None)).is_some());
        portable.begin_pass(&database).await.unwrap();
        store
            .prepare_cli_runtime_initial_turn_attempt(
                initial,
                "attempt-cli-timeline-state".into(),
                1,
            )
            .await
            .unwrap();
        assert!(
            futures_util::FutureExt::now_or_never(portable.wait(None)).is_none(),
            "initial attempt replay must stay quiet"
        );
        assert_eq!(
            store
                .get_turn_work_projection(turn_id)
                .await
                .expect("queued work projection should load")
                .expect("queued work projection should exist")
                .state,
            "starting"
        );

        store
            .activate_cli_runtime_turn_attempt(
                turn_id,
                attempt.id.as_str(),
                "native-turn-timeline-state",
                None,
                running_at,
            )
            .await
            .expect("CLI runtime attempt should activate");
        assert_eq!(
            store
                .get_turn_work_projection(turn_id)
                .await
                .expect("running work projection should load")
                .expect("running work projection should exist")
                .state,
            "running",
            "a started CLI turn must stay running even when no work item is active"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_api_timeline_state_tracks_turn_lifecycle_not_work_item_gaps() {
    pioneer_postgres_test::with_database(async |fixture| {
        let workspace_id = "ws_native_timeline_state";
        let thread_id = "thread_native_timeline_state";
        let turn_id = "turn_native_timeline_state";
        let item_id = "item_native_timeline_state";
        let (store, _, _) =
            postgres_store_with_started_turn(fixture, workspace_id, thread_id, turn_id).await;

        let state = || async {
            store
                .get_turn_work_projection(turn_id)
                .await
                .expect("native work projection should load")
                .expect("native work projection should exist")
                .state
        };
        assert_eq!(
            state().await,
            "running",
            "a confirmed native Turn start is already running before its first work item"
        );

        let running_item = safe_web_fetch_item(item_id);
        store
            .materialize_item_started(
                ItemStartedNotification {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    item: running_item.clone(),
                },
                1_700_000_010,
            )
            .await
            .expect("native work item should start");
        assert_eq!(state().await, "running");
        let started_projection = store
            .get_turn_work_item_projection(work_item_projection_id(turn_id, item_id).as_str())
            .await
            .expect("started item projection should load")
            .expect("started item projection should exist");

        let mut completed_item = running_item;
        if let TurnItem::WebFetch {
            status, success, ..
        } = &mut completed_item
        {
            *status = ToolCallStatus::Completed;
            *success = Some(true);
        }
        store
            .materialize_item_completed(
                ItemCompletedNotification {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    item: completed_item,
                },
                1_700_000_020,
            )
            .await
            .expect("native work item should complete");
        let completed_projection = store
            .get_turn_work_item_projection(work_item_projection_id(turn_id, item_id).as_str())
            .await
            .expect("completed item projection should load")
            .expect("completed item projection should exist");
        assert_eq!(completed_projection.order_key, started_projection.order_key);
        assert!(
            completed_projection.source_sequence > started_projection.source_sequence,
            "projection revision must advance while stable ordering is preserved"
        );
        assert_ne!(
            completed_projection.source_event_id, started_projection.source_event_id,
            "projection revision must identify the completion event"
        );
        assert_eq!(
            state().await,
            "running",
            "a native Turn must remain running between completed and future work items"
        );
        Ok(())
    })
    .await
    .unwrap();
}
