use anyhow::Result;
use pioneer_crud_tasks::linked::{self, Origin, Reference};
use pioneer_postgres_test::with_database;
use sea_orm::{ConnectionTrait, TransactionTrait};

fn reference() -> Reference {
    Reference {
        id: "ref".into(),
        pairing: "pair".into(),
        workspace_id: "ws".into(),
        publication: "space".into(),
        grant_id: "grant".into(),
        scope_id: "scope".into(),
        request_id: "request".into(),
        fingerprint: "payload".into(),
        revoked: false,
        gateway_id: "gateway".into(),
        gateway_name: "Linux".into(),
        thread_id: "child".into(),
        turn_id: "turn".into(),
        root_thread_id: "root".into(),
        remote_task_id: None,
        anchor: None,
        revision: 0,
        revoke_pending: false,
        attached: false,
        run_id: None,
        observation: None,
        parent_cancel_pending: false,
    }
}

#[tokio::test]
async fn linked_receipt_allows_replay_but_rejects_rebinding_and_stale_updates() -> Result<()> {
    with_database(async |fixture| {
        let db = fixture.connection();
        db.execute_unprepared(
            "INSERT INTO workspace (id,name) VALUES ('ws','Workspace');
             INSERT INTO link_workspace_access (pairing,remote,workspace_id,grant_id)
             VALUES ('pair','space','ws','grant');",
        )
        .await?;
        let tx = db.begin().await?;
        use pioneer_crud_tasks::finalization_revision::task_finalization_revision_for_connection as revision;
        let baseline = revision(&tx, "child", "turn").await?;
        let mut draft = reference();
        draft.attached = true;
        draft.id = "foreground".into();
        draft.request_id = "foreground-request".into();
        let mut pending = draft.clone();
        pending.id = "unadmitted".into();
        pending.request_id = "unadmitted-request".into();
        linked::reserve(&tx, pending.clone()).await?;
        assert_eq!(revision(&tx, "child", "turn").await?.attached_task_count, 1);
        for _ in 0..2 {
            linked::close_unadmitted(&tx, &pending.id).await?;
        }
        assert_eq!(revision(&tx, "child", "turn").await?, baseline);
        assert!(!linked::remember(&tx, &pending, "late", 1, "{}".into()).await?);
        let mut child = linked::reserve(&tx, draft).await?;
        let admitted = revision(&tx, "child", "turn").await?;
        assert_eq!(admitted.attached_task_count, 1);
        assert_eq!(revision(&tx, "other", "turn").await?.attached_task_count, 0);
        child.run_id = Some("run".into());
        child.observation = Some("{}".into());
        assert!(linked::remember(&tx, &child, "remote", 1, "{}".into()).await?);
        linked::close_unadmitted(&tx, &child.id).await?;
        let running = revision(&tx, "child", "turn").await?;
        assert_eq!(running.attached_task_count, 1);
        assert_ne!(running, admitted);
        assert!(linked::parent_cleanup(&tx, &child.id, true).await?);
        assert!(
            linked::reference(&tx, &child.id)
                .await?
                .unwrap()
                .parent_cancel_pending
        );
        linked::parent_cleanup(&tx, &child.id, false).await?;
        assert_eq!(
            linked::by_run(&tx, "ws", "root", "run").await?.unwrap().id,
            child.id
        );
        assert!(linked::by_run(&tx, "ws", "other", "run").await?.is_none());
        assert!(linked::by_run(&tx, "other", "root", "run").await?.is_none());
        let mut detached = child.clone();
        detached.attached = false;
        detached.observation = None;
        assert!(linked::remember(&tx, &detached, "remote", 2, "{}".into()).await?);
        assert!(!linked::remember(&tx, &child, "remote", 2, "{}".into()).await?);
        assert!(!linked::parent_cleanup(&tx, &child.id, true).await?);
        assert_eq!(revision(&tx, "child", "turn").await?, baseline);
        let original = linked::reserve(&tx, reference()).await?;
        let mut replay = reference();
        replay.id = "retry".into();
        assert_eq!(linked::reserve(&tx, replay.clone()).await?, original);
        replay.fingerprint = "different payload".into();
        assert!(linked::reserve(&tx, replay).await.is_err());
        assert!(
            linked::remember(&tx, &original, "task", 2, r#"{"status":"running"}"#.into()).await?
        );
        assert!(!linked::remember(&tx, &original, "task", 1, "{}".into()).await?);
        assert!(!linked::remember(&tx, &original, "other", 3, "{}".into()).await?);
        linked::revoke_reference(
            &tx,
            &original.id,
            true,
            Some(r#"{"status":"cancelled"}"#.into()),
        )
        .await?;
        assert!(!linked::remember(&tx, &original, "task", 4, "{}".into()).await?);
        assert!(linked::reserve(&tx, reference()).await.is_err());
        tx.commit().await?;
        let current = linked::reference(db, &original.id).await?.unwrap();
        assert_eq!(current.remote_task_id.as_deref(), Some("task"));
        assert_eq!(current.revision, 2);
        assert!(current.revoked && current.revoke_pending);
        assert_eq!(current.anchor.as_deref(), Some(r#"{"status":"cancelled"}"#));
        assert!(linked::reference(db, "retry").await?.is_none());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn linked_incoming_task_requires_a_current_publication_and_no_local_parent() -> Result<()> {
    with_database(async |fixture| {
        let db = fixture.connection();
        db.execute_unprepared(
            "INSERT INTO workspace (id,name) VALUES ('ws','Workspace');
             INSERT INTO link_workspace_access (pairing,remote,workspace_id,grant_id)
             VALUES ('pair','','ws','new');
             INSERT INTO task (id,workspace_id,owner_kind,owner_id,executor_kind,status,title,goal)
             VALUES ('task','ws','workspace','ws','agent','scheduled','Analysis','Report');",
        )
        .await?;
        let tx = db.begin().await?;
        let mut origin = Origin {
            id: "task".into(),
            pairing: "pair".into(),
            workspace_id: "ws".into(),
            publication: "old".into(),
            grant_id: "grant".into(),
            scope_id: "scope".into(),
            request_id: "request".into(),
            fingerprint: "payload".into(),
            revoked: false,
            admission: "{}".into(),
        };
        assert!(linked::admit(&tx, origin.clone()).await.is_err());
        origin.publication = "new".into();
        let mut late = origin.clone();
        late.request_id = "closed".into();
        let mut address = pioneer_protocol::linked_tasks::TaskAddress {
            request_id: late.request_id.clone(),
            grant_id: late.grant_id.clone(),
            publication: late.publication.clone(),
            scope_id: late.scope_id.clone(),
        };
        for _ in 0..2 {
            assert!(
                linked::resolve_admission(&tx, "pair", "ws", &address)
                    .await?
                    .is_none()
            );
        }
        assert!(linked::admit(&tx, late).await.is_err());
        address.request_id = origin.request_id.clone();
        linked::admit(&tx, origin.clone()).await?;
        assert_eq!(
            linked::resolve_admission(&tx, "pair", "ws", &address).await?,
            Some(origin.clone())
        );
        address.scope_id = "wrong".into();
        assert!(
            linked::resolve_admission(&tx, "pair", "ws", &address)
                .await
                .is_err()
        );
        tx.commit().await?;
        assert!(linked::incoming(db, "other", "request").await?.is_none());
        assert_eq!(
            linked::incoming(db, "pair", "request").await?,
            Some(origin.clone())
        );
        assert!(linked::includes_incoming(db, &["task".into()], &[]).await?);
        let mut sibling = origin.clone();
        sibling.id = "sibling".into();
        assert!(linked::shared_scope(&origin, &sibling));
        sibling.scope_id = "other".into();
        assert!(!linked::shared_scope(&origin, &sibling));
        linked::revoke_origin(db, "task").await?;
        let revoked = linked::origin(db, "task").await?.unwrap();
        assert!(!linked::shared_scope(&origin, &revoked));
        Ok(())
    })
    .await
}
