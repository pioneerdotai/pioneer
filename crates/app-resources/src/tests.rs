use super::*;
use anyhow::Result;
use pioneer_app_contract::resources::Resources;
use std::sync::Arc;
use tokio::fs;

fn manager(home: &std::path::Path) -> Manager {
    Manager::new(home.to_owned(), None, || {
        panic!("unexpected KiviDB startup")
    })
}

#[tokio::test]
async fn launch_cannot_provision_and_cleanup_does_not_read_inventory() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let manager = manager(dir.path());
    let app = Installation::new("workspace", "id");
    let file = manager.dir(&app).join("inventory.json");
    let request = serde_json::from_str(r#"{"kividb":{}, "postgres":{}}"#)?;
    let lease = Arc::new(manager).lease(app);
    assert!(lease.grant(&request).await.is_err());
    assert!(!file.try_exists()?);
    fs::create_dir_all(file.parent().unwrap()).await?;
    fs::write(&file, b"{").await?;
    assert!(lease.grant(&request).await.is_err());
    let stop = lease.clone();
    drop(lease);
    stop.revoke().await?;
    Ok(())
}

#[tokio::test]
async fn rollback_checks_target_and_requires_inventory_even_for_empty_baseline() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let manager = manager(dir.path());
    let app = Installation::new("workspace", "id");
    manager
        .checkpoint(&app, &Resources::default(), "next")
        .await?;
    manager.require_checkpoint(&app, "next").await?;
    assert!(manager.require_checkpoint(&app, "other").await.is_err());
    assert!(manager.restore(&app, "other").await.is_err());
    manager.restore(&app, "next").await?;
    manager.restore(&app, "next").await?;
    fs::remove_file(manager.dir(&app).join("inventory.json")).await?;
    assert!(manager.restore(&app, "next").await.is_err());
    Ok(())
}

#[tokio::test]
async fn unrelated_purge_and_usage_leave_idle_services_alone() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let manager = manager(dir.path());
    let app = Installation::new("workspace", "id");
    let root = dir.path().join("kividb");
    fs::create_dir(&root).await?;
    fs::write(root.join("users.acl"), b"").await?;
    let request = serde_json::from_str(r#"{"kividb":{}, "postgres":{}}"#)?;
    let usage = manager.usage(&app, &request).await;
    assert!(usage.postgres_bytes.is_none() && usage.kividb_bytes.is_none());
    manager.purge(&app, &Resources::default()).await?;
    assert!(!manager.dir(&app).try_exists()?);
    Ok(())
}

#[tokio::test]
async fn discovery_never_provisions_an_idle_or_stopped_manager() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let manager = manager(dir.path());
    assert!(!manager.postgres_configured());
    assert!(manager.postgres_extensions().await.is_err());
    // Test binaries can have a packaged companion or no companion at all.
    assert!(!matches!(manager.kividb_running().await, Ok(true)));
    assert!(std::fs::read_dir(dir.path())?.next().is_none());
    manager.stop().await;
    assert!(manager.kividb_running().await.is_err());
    assert!(manager.postgres_extensions().await.is_err());
    assert!(std::fs::read_dir(dir.path())?.next().is_none());
    Ok(())
}
