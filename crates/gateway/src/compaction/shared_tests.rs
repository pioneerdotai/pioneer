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
    state.source_text_projection_version = TRANSFER_SOURCE_TEXT_PROJECTION_VERSION;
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
