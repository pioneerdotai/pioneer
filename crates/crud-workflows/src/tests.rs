use super::*;
use sea_orm::{ConnectionTrait, TransactionTrait};

fn snapshot(id: &str, version: i64) -> Record {
    Record {
        id: id.into(),
        workspace_id: "ws".into(),
        thread_id: "thread".into(),
        principal_id: "principal".into(),
        kind: "run".into(),
        workflow_id: "wf".into(),
        version,
        active: false,
        pending_card: true,
        body: format!("v{version}"),
    }
}
#[pioneer_postgres_test::postgres_test]
async fn conflicting_batch_rolls_back_and_stale_ack_cannot_hide_progress() {
    let fixture = pioneer_postgres_test::scoped_database().await.unwrap();
    let db = PostgresDatabase::new(
        fixture.connect_read_only().await.unwrap(),
        fixture.connection().clone(),
    );
    db.execute_unprepared(
        "INSERT INTO workspace(id,name,is_active,is_current) VALUES ('ws','fixture',TRUE,FALSE)",
    )
    .await
    .unwrap();
    db.execute_unprepared("INSERT INTO thread(id,workspace_id,preview,mode,model,model_provider,status,origin_kind,access_class,created_at,updated_at) VALUES ('thread','ws','','agent','m','p','active','user','workspace',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)").await.unwrap();
    let repo = Repository(&db);
    let first = snapshot("a", 1);
    let scope = Scope::of(&first);
    let tx = db.begin().await.unwrap();
    assert!(
        repo.apply(&tx, &scope, None, vec![(first.clone(), None)])
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();
    let other = Scope {
        owner: "other".into(),
        ..scope.clone()
    };
    assert!(repo.get(&other, "a").await.unwrap().is_none());

    let end = repo.frontier().await.unwrap().unwrap();
    let tx = db.begin().await.unwrap();
    assert!(
        repo.apply(
            &tx,
            &scope,
            None,
            vec![(snapshot("a", 2), Some(1)), (snapshot("c", 1), None)]
        )
        .await
        .unwrap()
    );
    tx.commit().await.unwrap();

    // A competing writer also prepared v2 from v1. Its update is well formed
    // but stale, so the insert earlier in the same batch must roll back.
    let tx = db.begin().await.unwrap();
    assert!(
        !repo
            .apply(
                &tx,
                &scope,
                None,
                vec![(snapshot("b", 1), None), (snapshot("a", 2), Some(1))]
            )
            .await
            .unwrap()
    );
    tx.rollback().await.unwrap();
    assert!(repo.get(&scope, "b").await.unwrap().is_none());
    assert_eq!(repo.get(&scope, "a").await.unwrap(), Some(snapshot("a", 2)));
    repo.ack(&first).await.unwrap();
    assert_eq!(repo.ready("", &end).await.unwrap(), vec![snapshot("a", 2)]);
    repo.ack(&snapshot("a", 2)).await.unwrap();
    assert!(repo.ready("", &end).await.unwrap().is_empty());
    assert_eq!(repo.frontier().await.unwrap().as_deref(), Some("c"));
    assert_eq!(
        repo.latest(&scope, &["wf".to_string()]).await.unwrap(),
        vec![snapshot("c", 1)]
    );
    let events = [3, 1, 2]
        .into_iter()
        .map(|n| {
            let mut row = snapshot(&format!("event_a_{n:020}"), n);
            row.workflow_id = "a".into();
            row.kind = "event".into();
            row.pending_card = false;
            (row, None)
        })
        .collect();
    let tx = db.begin().await.unwrap();
    assert!(repo.apply(&tx, &scope, None, events).await.unwrap());
    tx.commit().await.unwrap();
    assert_eq!(repo.oldest_event_sequence(&other, "a").await.unwrap(), None);
    assert_eq!(
        repo.oldest_event_sequence(&scope, "a").await.unwrap(),
        Some(1)
    );
    assert!(repo.events(&other, "a", 0, 3).await.unwrap().is_empty());
    assert!(repo.events(&scope, "c", 0, 3).await.unwrap().is_empty());
    let page = repo.events(&scope, "a", 1, 3).await.unwrap();
    assert_eq!(
        page.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![2, 3]
    );
    assert_eq!(repo.events(&scope, "a", 0, 1).await.unwrap().len(), 1);
    db.execute_unprepared("DELETE FROM thread WHERE id='thread'")
        .await
        .unwrap();
    assert!(repo.frontier().await.unwrap().is_none());
}
