use super::*;
use pioneer_crud::compaction::SummaryAccess;

async fn recipient(f: &Fixture, name: &str, unit: u64) -> Arc<CompactionRunner> {
    let mut snap = f.runner.snapshot.clone();
    snap.id = name.into();
    snap.owner = format!("context-{name}");
    snap.plan.fingerprint = format!("input-{name}");
    if name != "parent" {
        snap.plan.coverage_domain = pioneer_compaction::CoverageDomain::WorkingContext;
    }
    f.store
        .compaction_admit("ws", "thread", &snap)
        .await
        .unwrap();
    let mut manifest = f
        .store
        .compaction_manifest_page("operation", false, 0, 0)
        .await
        .unwrap();
    for entry in &mut manifest {
        entry.unit = unit
    }
    let budget = f.runner.summarizer.model_budget();
    f.store
        .compaction_prepare_runner(name, &budget, manifest.len() as u64, 0)
        .await
        .unwrap();
    f.store
        .compaction_append_manifest(name, &manifest)
        .await
        .unwrap();
    let mut state = RunnerState::new(snap.admission.deadline_ms, &budget, 500, None).unwrap();
    state.reduction = Some(Default::default());
    f.store
        .compaction_activate_runner(name, &state)
        .await
        .unwrap();
    Arc::new(CompactionRunner::new(
        f.store.clone(),
        "ws".into(),
        "thread".into(),
        snap,
        f.runner.summarizer.clone(),
        f.runner.target.clone(),
        f.observer.clone(),
        f.clock.clone(),
    ))
}

#[pioneer_postgres_test::postgres_test]
async fn siblings_grandchild_and_parent_apply_one_neutral_summary_to_independent_heads() {
    let f = fixture("A B C D E", vec![], true, false).await;
    let first = recipient(&f, "child-one", 0).await;
    let second = recipient(&f, "child-two", 1).await;
    let deep = recipient(&f, "grandchild", 4).await;
    let parent = recipient(&f, "parent", 7).await;
    let gate = f.provider.pause_next();
    let leader = tokio::spawn(async move { first.run(CancellationToken::new()).await });
    f.provider.wait_calls(1).await;
    let join = tokio::spawn(async move { second.run(CancellationToken::new()).await });
    gate.add_permits(1);
    for outcome in [
        leader.await.unwrap(),
        join.await.unwrap(),
        deep.run(CancellationToken::new()).await,
        parent.run(CancellationToken::new()).await,
    ] {
        assert!(matches!(outcome.unwrap(), CompactionExit::Applied(_)));
    }
    assert_eq!(f.provider.calls.lock().unwrap().len(), 1);
    for name in ["child-one", "child-two", "grandchild", "parent"] {
        let owner = format!("context-{name}");
        let head = f.store.compaction_head(&owner).await.unwrap().unwrap();
        let cp = f.store.compaction_checkpoint(&head).await.unwrap().unwrap();
        assert_eq!(cp.operation_id, name);
        assert_eq!(cp.owner, owner);
        assert_eq!(cp.coverage, f.runner.snapshot.plan.coverage);
        assert!(cp.previous.is_none());
    }
}

#[pioneer_postgres_test::postgres_test]
async fn cancelled_producer_releases_only_its_ticket_and_waiter_takes_over() {
    let f = fixture("cancel shared input", vec![], true, false).await;
    let first = recipient(&f, "child-a", 0).await;
    let next = recipient(&f, "child-b", 0).await;
    let _gate = f.provider.pause_next();
    let cancel = CancellationToken::new();
    let worker = tokio::spawn({
        let token = cancel.clone();
        async move { first.run(token).await }
    });
    f.provider.wait_calls(1).await;
    let waiting = tokio::spawn(async move { next.run(CancellationToken::new()).await });
    cancel.cancel();
    assert!(matches!(
        worker.await.unwrap().unwrap(),
        CompactionExit::Reconcile(FailureKind::Cancelled)
    ));
    f.provider.wait_calls(2).await;
    assert!(matches!(
        waiting.await.unwrap().unwrap(),
        CompactionExit::Applied(_)
    ));
    assert_eq!(f.provider.calls.lock().unwrap().len(), 2);
}

#[pioneer_postgres_test::postgres_test]
async fn collision_release_and_missing_checkpoint_never_grant_unverified_text() {
    let f = fixture("unrelated", vec![], true, false).await;
    let anchor = [3u8; 32];
    let SummaryAccess::Produce(first) = f
        .store
        .compaction_summary_access(anchor, &[[1; 32]])
        .await
        .unwrap()
    else {
        panic!()
    };
    let SummaryAccess::Produce(other) = f
        .store
        .compaction_summary_access(anchor, &[[2; 32]])
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(
        f.store
            .compaction_summary_finish(&first, None)
            .await
            .unwrap()
    );
    let SummaryAccess::Produce(replacement) = f
        .store
        .compaction_summary_access(anchor, &[[1; 32]])
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(
        !f.store
            .compaction_summary_finish(&first, None)
            .await
            .unwrap()
    );
    assert!(
        f.store
            .compaction_summary_finish(&other, None)
            .await
            .unwrap()
    );
    let missing = Checkpoint {
        id: "missing".into(),
        operation_id: "expired".into(),
        format_version: 1,
        owner: "old".into(),
        previous: None,
        coverage: vec![],
        summary: "missing summary".into(),
        selection: f.runner.snapshot.admission.selection.clone(),
        projection_version: 0,
    };
    assert!(
        f.store
            .compaction_summary_finish(&replacement, Some(&missing))
            .await
            .unwrap()
    );
    assert!(matches!(
        f.store
            .compaction_summary_access(anchor, &[[1; 32]])
            .await
            .unwrap(),
        SummaryAccess::Produce(_)
    ));
}

#[pioneer_postgres_test::postgres_test]
async fn a_shorter_fork_announces_a_cut_but_cannot_claim_coverage() {
    let f = fixture("shared", vec![], true, false).await;
    let end = [123; 32];
    let mut other = end;
    other[31] = 9;
    f.store
        .compaction_note_boundaries(&[end, end])
        .await
        .unwrap();
    assert_eq!(
        f.store
            .compaction_first_boundary(&[other, end])
            .await
            .unwrap(),
        Some(1)
    );
    let SummaryAccess::Produce(lease) = f
        .store
        .compaction_summary_access(end, &[end])
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(
        f.store
            .compaction_summary_finish(&lease, None)
            .await
            .unwrap()
    );
}

// A published summary followed by the same ordered tool outputs, with a
// variable number of child executions and a retained (uncovered) reference.
async fn imported_tail(f: &Fixture, separate: bool, heavy: usize) -> Arc<CompactionRunner> {
    let CompactionExit::Applied(head) = f.runner.run(CancellationToken::new()).await.unwrap()
    else {
        panic!()
    };
    let checkpoint = f
        .store
        .compaction_checkpoint_source("ws", "thread", &head)
        .await
        .unwrap()
        .unwrap();
    let mut snapshot = f.runner.snapshot.clone();
    snapshot.id = "import".into();
    snapshot.owner = "recipient".into();
    snapshot.plan.fingerprint = "imported-tail".into();
    snapshot.plan.coverage_domain = pioneer_compaction::CoverageDomain::WorkingContext;
    let mut manifest = vec![ManifestEntry {
        ordinal: 0,
        unit: 0,
        reference_only: false,
        thread_id: "thread".into(),
        source: checkpoint,
    }];
    let db = f.store.database_connection();
    let mut inherited = Vec::new();
    for index in 0..4 + heavy {
        let thread = if separate {
            format!("child-{index}")
        } else {
            "child-0".to_owned()
        };
        let turn = format!("execution-{index}");
        if snapshot.source_epochs.insert(thread.clone(), 0).is_none() {
            db.execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,
                "INSERT INTO thread(id,workspace_id,preview,mode,model,model_provider,status,origin_kind,access_class,created_at,updated_at) VALUES ($1,'ws','','agent','m','p','active','task_run','internal',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)",
                [thread.clone().into()])).await.unwrap();
            db.execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,
                "INSERT INTO thread_lineage(child_thread_id,parent_thread_id,root_thread_id,depth,created_at,origin_kind) VALUES ($1,'thread','thread',1,CURRENT_TIMESTAMP,'task_run')",
                [thread.clone().into()])).await.unwrap();
        }
        db.execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,
            "INSERT INTO turn(id,thread_id,status,turn_kind,origin,created_at,updated_at) VALUES ($1,$2,'completed','conversation','system',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)",
            [turn.clone().into(),thread.clone().into()])).await.unwrap();
        let retained = index == 3 + heavy;
        let output = if retained {
            "retained-fact".to_owned()
        } else {
            format!(
                "result-{index}-end {}",
                if index < 3 {
                    String::new()
                } else {
                    "x".repeat(6800)
                }
            )
        };
        let mut item = historical_command_fixture(&output);
        let id = format!("tool-{index}");
        if let pioneer_protocol::TurnItem::CommandExecution { id: item_id, .. } = &mut item {
            *item_id = id.clone();
        }
        let event = pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(
            pioneer_protocol::ItemCompletedNotification {
                workspace_id: "ws".into(),
                thread_id: thread.clone(),
                turn_id: turn.clone(),
                item,
            },
        );
        db.execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,
            "INSERT INTO turn_event(id,thread_id,turn_id,sequence,event_type,payload,created_at) VALUES ($1,$2,$3,1,$4,$5::text::json,CURRENT_TIMESTAMP)",
            [id.into(),thread.clone().into(),turn.clone().into(),event.event_type().into(),serde_json::to_string(&event).unwrap().into()])).await.unwrap();
        let source = f
            .store
            .compaction_source_page("ws", &thread, &turn, PagedSource::Event, 0)
            .await
            .unwrap()
            .entries
            .remove(0)
            .reference;
        let mut message = crate::compaction::history::event_message(event)
            .unwrap()
            .unwrap();
        message.provenance = Some(pioneer_provider::MessageProvenance {
            workspace_id: "ws".into(),
            thread_id: thread.clone(),
            context_thread: None,
            logical_turn_id: Some(turn.clone()),
            unit_id: turn,
            sources: vec![pioneer_provider::MessageSourceRef {
                scope: source.scope.clone(),
                id: source.id.clone(),
                version: source.version.clone(),
            }],
            source_aliases: vec![],
            ambiguous_input_aliases: vec![],
            inherited: true,
            complete: true,
            protected_input: false,
        });
        inherited.push(message);
        manifest.push(ManifestEntry {
            ordinal: index as u64 + 1,
            unit: index as u64 + 1,
            thread_id: thread,
            source,
            reference_only: retained,
        });
    }
    let count = manifest.len() - 1;
    snapshot.plan.compact = (0..count).collect();
    snapshot.plan.retain = vec![count];
    snapshot.plan.coverage = manifest[..count]
        .iter()
        .map(|entry| entry.source.clone())
        .collect();
    // Lineage alone doesn't grant access to child results. Bind the exact
    // inherited events to the recipient before preparing its runner.
    let allowed = snapshot.source_epochs.keys().cloned().collect();
    let basis = crate::compaction::frozen::capture(&f.store, "ws", "thread", &allowed, &inherited)
        .await
        .unwrap();
    let mut admitted = snapshot.clone();
    admitted.plan.compact.clear();
    admitted.plan.coverage.clear();
    let budget = f.runner.summarizer.model_budget();
    f.store
        .compaction_admit_for_turn("ws", "thread", &admitted, Some("turn"))
        .await
        .unwrap();
    f.store
        .compaction_bind_source_projection(&snapshot.id, &basis)
        .await
        .unwrap();
    f.store
        .compaction_prepare_runner(&snapshot.id, &budget, count as u64, 1)
        .await
        .unwrap();
    f.store
        .compaction_append_manifest(&snapshot.id, &manifest)
        .await
        .unwrap();
    assert!(
        f.store
            .compaction_manifest_sources_current(&snapshot.id)
            .await
            .unwrap(),
        "the recipient must have an accepted basis for every child result"
    );
    let mut state = RunnerState::new(snapshot.admission.deadline_ms, &budget, 500, None).unwrap();
    state.reduction = Some(Default::default());
    f.store
        .compaction_activate_runner(&snapshot.id, &state)
        .await
        .unwrap();
    Arc::new(CompactionRunner::new(
        f.store.clone(),
        "ws".into(),
        "thread".into(),
        snapshot,
        f.runner.summarizer.clone(),
        f.runner.target.clone(),
        f.observer.clone(),
        f.clock.clone(),
    ))
}

fn imported_requests(f: &Fixture) -> Vec<SummaryInput> {
    f.provider
        .calls
        .lock()
        .unwrap()
        .iter()
        .skip(1)
        .map(|call| serde_json::from_str(&call.messages[1].content).unwrap())
        .collect()
}

#[pioneer_postgres_test::postgres_test]
async fn fitting_import_and_short_children_need_only_one_call_in_either_layout() {
    for separate in [false, true] {
        let f = fixture("do-not-replay", vec![], true, false).await;
        let runner = imported_tail(&f, separate, 0).await;
        let CompactionExit::Applied(head) = runner.run(CancellationToken::new()).await.unwrap()
        else {
            panic!()
        };
        let inputs = imported_requests(&f);
        assert_eq!(inputs.len(), 1);
        let input = &inputs[0];
        let basis = f
            .store
            .compaction_checkpoint_body(&runner.snapshot.plan.coverage[0].id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(input.previous_summary, basis.summary);
        assert_eq!(input.reference_only.len(), 1);
        assert!(input.reference_only[0].text.contains("retained-fact"));
        assert_eq!(input.compact_units.len(), 3);
        for (i, part) in input.compact_units.iter().enumerate() {
            assert_eq!(part.text.matches(&format!("result-{i}-end")).count(), 1);
            assert!(!part.text.contains("do-not-replay"));
            assert_eq!(part.sources[0], runner.snapshot.plan.coverage[i + 1]);
        }
        let cp = f.store.compaction_checkpoint(&head).await.unwrap().unwrap();
        assert_eq!(cp.coverage, runner.snapshot.plan.coverage[1..]);
        let imported = f
            .store
            .compaction_checkpoint(cp.previous.as_ref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(imported.coverage, runner.snapshot.plan.coverage[..1]);
        assert_eq!(imported.summary, basis.summary);
    }
}

#[pioneer_postgres_test::postgres_test]
async fn independent_children_overlap_but_publish_in_order_with_one_budgeted_join() {
    let f = fixture("do-not-replay", vec![], true, false).await;
    let runner = imported_tail(&f, true, 5).await;
    let gate = f.provider.pause_next();
    let run = tokio::spawn(async move { runner.run(CancellationToken::new()).await });
    f.provider.wait_calls(3).await;
    let state = f
        .store
        .compaction_runner_state("import")
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(state.phase, RunnerPhase::Attempt { .. }));
    assert!(state.reduction.unwrap().concurrent_cursor.unwrap() > state.cursor);
    assert!(
        f.store
            .compaction_head("recipient")
            .await
            .unwrap()
            .is_none()
    );
    gate.add_permits(1);
    assert!(matches!(
        run.await.unwrap().unwrap(),
        CompactionExit::Applied(_)
    ));
    let inputs = imported_requests(&f);
    let (last, raw) = inputs.split_last().unwrap();
    assert!(raw.len() >= 4);
    assert!(
        raw.iter().all(|i| i.reference_only.is_empty()
            && i.compact_units.iter().all(|u| !u.sources.is_empty()))
    );
    assert!(
        last.compact_units.len() >= 4 && last.compact_units.iter().all(|u| u.sources.is_empty())
    );
    assert_eq!(last.reference_only.len(), 1);
    let text: String = raw
        .iter()
        .flat_map(|i| &i.compact_units)
        .map(|p| p.text.as_str())
        .collect();
    let mut offset = 0;
    for index in 0..8 {
        let marker = format!("result-{index}-end");
        assert_eq!(text.matches(&marker).count(), 1);
        let position = text.find(&marker).unwrap();
        assert!(position >= offset);
        offset = position + marker.len();
    }
    assert!(!text.contains("retained-fact") && !text.contains("do-not-replay"));
}

#[pioneer_postgres_test::postgres_test]
async fn stop_drops_both_independent_calls_without_publishing_a_partial_head() {
    let f = fixture(
        "original",
        vec![Reply::Success, Reply::Hang, Reply::Hang],
        true,
        false,
    )
    .await;
    let runner = imported_tail(&f, true, 4).await;
    let cancel = CancellationToken::new();
    let signal = cancel.clone();
    let run = tokio::spawn(async move { runner.run(signal).await });
    f.provider.wait_calls(3).await;
    assert_eq!(f.provider.active.load(Ordering::SeqCst), 2);
    cancel.cancel();
    assert!(matches!(
        run.await.unwrap().unwrap(),
        CompactionExit::Reconcile(FailureKind::Cancelled)
    ));
    assert_eq!(f.provider.active.load(Ordering::SeqCst), 0);
    assert!(
        f.store
            .compaction_head("recipient")
            .await
            .unwrap()
            .is_none()
    );
}

#[pioneer_postgres_test::postgres_test]
async fn stale_import_never_reaches_a_service_or_advances_the_recipient() {
    let f = fixture("original", vec![], true, false).await;
    let runner = imported_tail(&f, true, 0).await;
    f.store.database_connection().execute_unprepared(
        "UPDATE compaction_manifest SET source_version=repeat('0',64) WHERE operation_id='import' AND ordinal=0"
    ).await.unwrap();
    assert!(matches!(
        runner.run(CancellationToken::new()).await.unwrap(),
        CompactionExit::Failed(FailureKind::Permanent)
    ));
    assert!(imported_requests(&f).is_empty());
    assert!(
        f.store
            .compaction_head("recipient")
            .await
            .unwrap()
            .is_none()
    );
}

#[pioneer_postgres_test::postgres_test]
async fn overflow_in_second_portion_preserves_first_coverage_and_shrinks_only_the_rejected_input() {
    let f = fixture(
        "original",
        vec![Reply::Success, Reply::Success, Reply::Overflow],
        true,
        false,
    )
    .await;
    let runner = imported_tail(&f, true, 4).await;
    let CompactionExit::Applied(mut id) = runner.run(CancellationToken::new()).await.unwrap()
    else {
        panic!()
    };
    let inputs = imported_requests(&f);
    assert!(
        serde_json::to_string(&inputs[2]).unwrap().len()
            < serde_json::to_string(&inputs[1]).unwrap().len()
    );
    let mut groups = Vec::new();
    loop {
        let cp = f.store.compaction_checkpoint(&id).await.unwrap().unwrap();
        groups.push(cp.coverage);
        let Some(previous) = cp.previous else {
            break;
        };
        id = previous;
    }
    let coverage: Vec<_> = groups.into_iter().rev().flatten().collect();
    assert_eq!(coverage, runner.snapshot.plan.coverage);
}
