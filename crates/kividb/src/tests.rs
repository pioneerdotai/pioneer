use super::*;
use anyhow::Context;

#[tokio::test]
async fn invalid_namespace_and_idle_reads_never_request_credentials() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let service = Service::new(dir.path().join("idle"), || {
        panic!("unexpected credential lookup")
    });
    assert!(service.prepare("pa_*", false).await.is_err());
    assert!(service.purge("../other").await.is_err());
    service.purge("pa_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").await?;
    assert!(
        service
            .usage("pa_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            .await?
            .is_none()
    );
    assert!(!service.has_storage().await?);
    Ok(())
}

#[test]
fn administrator_credentials_are_bound_to_one_launch() {
    let first = server::process_password(&[7; 32], &[1; 32]);
    assert!(first.as_str() == server::process_password(&[7; 32], &[1; 32]).as_str());
    assert!(first.as_str() != server::process_password(&[7; 32], &[2; 32]).as_str());
}

fn secret() -> String {
    "a".repeat(64)
}
#[tokio::test]
#[ignore = "requires PIONEER_TEST_KIVIDB_RUNTIME pointing at the KiviDB runtime directory"]
async fn two_installations_survive_queue_rollback_and_revoke() -> Result<()> {
    let root = tempfile::tempdir()?;
    let runtime =
        std::env::var_os("PIONEER_TEST_KIVIDB_RUNTIME").context("missing KiviDB runtime")?;
    let server = server::Server::launch(Path::new(&runtime), root.path(), &[7; 32]).await?;
    let a = "pa_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let b = "pa_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let pass = secret();
    server.set_user(a, Some(&pass), true).await?;
    server.set_user(b, Some(&"b".repeat(64)), false).await?;
    let mut user = server.admin().await?;
    user.command(&["AUTH", a, &pass]).await?;
    let key = format!("app:{a}:jobs");
    let other = format!("app:{b}:jobs");
    user.command(&["SET", &key, "ok"]).await?;
    assert!(user.command(&["GET", &other]).await.is_err());
    assert!(user.command(&["PUBLISH", &other, "event"]).await.is_err());
    assert!(user.command(&["FLUSHDB"]).await.is_err());
    assert!(user.command(&["ACL", "LIST"]).await.is_err());
    let mut admin = server.admin().await?;
    admin.command(&["SET", &other, "untouched"]).await?;
    let backup = root.path().join("checkpoint");
    let digest = admin.snapshot(a, &backup).await?;
    assert!(user.command(&["GET", &key]).await.is_err());
    admin.command(&["SET", &key, "changed"]).await?;
    admin
        .restore(VerifiedSnapshot::open(a, &backup, &digest).await?)
        .await?;
    admin
        .restore(VerifiedSnapshot::open(a, &backup, &digest).await?)
        .await?;
    assert_eq!(admin.command(&["GET", &key]).await?, Some(b"ok".to_vec()));
    let c = "pa_cccccccccccccccccccccccccccccccc";
    assert!(
        VerifiedSnapshot::open(a, &backup, &digest)
            .await?
            .for_test(a)
            .is_err()
    );
    admin
        .restore(
            VerifiedSnapshot::open(a, &backup, &digest)
                .await?
                .for_test(c)?,
        )
        .await?;
    let copy = format!("app:{c}:jobs");
    assert_eq!(admin.command(&["GET", &copy]).await?, Some(b"ok".to_vec()));
    admin.command(&["SET", &copy, "private"]).await?;
    assert_eq!(admin.command(&["GET", &key]).await?, Some(b"ok".to_vec()));
    admin.clear(c).await?;
    admin.clear(a).await?;
    assert_eq!(admin.command(&["GET", &key]).await?, None);
    assert_eq!(
        admin.command(&["GET", &other]).await?,
        Some(b"untouched".to_vec())
    );
    server.stop().await;
    Ok(())
}
