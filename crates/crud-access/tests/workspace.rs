use anyhow::{Context, Result};
use pioneer_crud_access::workspace;
use pioneer_postgres_test::with_database;
use sea_orm::TransactionTrait;

#[tokio::test]
async fn workspace_identity_and_current_selection_survive_reconnect() -> Result<()> {
    with_database(async |fixture| {
        let database = fixture.connection();
        assert!(!workspace::insert_default(database).await?);
        let id = "W00000000000000000001";

        let create = database.begin().await?;
        let (first, inserted) = workspace::create(&create, id, Some("First name".into())).await?;
        assert!(inserted);
        assert!(!first.is_current);
        create.commit().await?;

        let independent = fixture.connect().await?;
        let select = independent.begin().await?;
        let (same, inserted) = workspace::create(&select, id, Some("Second name".into())).await?;
        assert!(!inserted);
        assert_eq!(same.name, "First name");
        workspace::set_current(&select, same, chrono::Utc::now().fixed_offset()).await?;
        select.commit().await?;
        independent.close().await?;

        let observed = workspace::find(database, id)
            .await?
            .context("missing workspace")?;
        assert_eq!(observed.name, "First name");
        assert!(observed.is_current);
        let all = workspace::list(database).await?;
        assert_eq!(
            all.iter()
                .filter(|row| row.is_current)
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec![id],
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn link_access_is_directional_versioned_and_atomic_across_connections() -> Result<()> {
    use pioneer_crud_access::link_access::{change, forget, list};
    with_database(async |fixture| {
        let db = fixture.connection();
        let other = fixture.connect().await?;
        let id = workspace::DEFAULT_WORKSPACE_ID;
        assert!(list(db, "one", None).await?.is_empty());
        let tx = db.begin().await?;
        assert!(change(&tx, "one", id, None, None, "discard").await?);
        tx.rollback().await?;
        assert!(list(&other, "one", None).await?.is_empty());
        let (a, b) = tokio::join!(
            change(db, "one", id, None, None, "a"),
            change(&other, "one", id, None, None, "b")
        );
        assert_ne!(a?, b?);
        let grant = list(&other, "one", Some(id)).await?.pop().unwrap();
        assert!(grant.remote.is_none());
        assert!(list(db, "two", None).await?.is_empty());
        assert!(list(db, "one", Some("elsewhere")).await?.is_empty());
        assert!(
            pioneer_crud_access::link_access::consuming_pairs(db, id)
                .await?
                .is_empty()
        );
        assert!(change(db, "one", id, Some("remote"), None, "local").await?);
        assert!(
            pioneer_crud_access::link_access::consuming_pairs(&other, id)
                .await?
                .contains("one")
        );
        assert!(change(db, "one", id, None, Some(&grant.id), "").await?);
        assert!(change(db, "one", id, None, None, "new").await?);
        assert!(!change(&other, "one", id, None, Some(&grant.id), "").await?);
        assert_eq!(list(db, "one", None).await?.len(), 2);
        forget(db, "one").await?;
        assert!(list(&other, "one", None).await?.is_empty());
        other.close().await?;
        Ok(())
    })
    .await
}
