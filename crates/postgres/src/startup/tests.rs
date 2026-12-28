use super::*;
use crate::{BundledPostgres, Runtime, recover_postmaster};
use std::{
    fs::File,
    net::{Ipv4Addr, TcpListener},
    process::Stdio,
    time::UNIX_EPOCH,
};
use tokio::io::AsyncWriteExt;

fn previous_boot() -> u64 {
    sysinfo::System::boot_time().checked_sub(60).unwrap()
}

fn write_pid(cluster: &Cluster, pid: u32, port: u16) -> Result<String> {
    let path = cluster.directory.join("postmaster.pid");
    let start = previous_boot();
    let dir = cluster.directory.display();
    let contents = format!("{pid}\n{dir}\n{start}\n{port}\n\n127.0.0.1\n\nready   \n");
    fs::write(&path, &contents)?;
    File::open(path)?.set_modified(UNIX_EPOCH + Duration::from_secs(start))?;
    Ok(contents)
}

#[tokio::test]
async fn only_clear_an_unchanged_previous_boot_record_for_our_cluster() -> Result<()> {
    let home = tempfile::tempdir()?;
    let cluster = Cluster {
        directory: home.path().to_owned(),
        password: String::new(),
        reader_password: String::new(),
        _owner: tempfile::tempfile()?,
    };
    let path = cluster.directory.join("postmaster.pid");
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let port = listener.local_addr()?.port();
    let pid = std::process::id();
    let original = write_pid(&cluster, pid, port)?;
    let boot = sysinfo::System::boot_time();
    let dir = cluster.directory.display();
    for text in [
        format!("{pid}\n{dir}\n{boot}\n{port}"),
        format!("{pid}\n{dir}\n0\n{port}"),
        format!("-{pid}\n{dir}\n1\n{port}"),
        format!("{pid}\n/\n1\n{port}"),
        format!("{pid}\n{dir}\ninvalid\n{port}"),
        String::new(),
    ] {
        assert!(!reused_since_boot(&cluster, &text, boot));
    }
    assert!(!reused_since_boot(&cluster, &original, 0));
    assert!(reused_since_boot(&cluster, &original, boot));

    recover_reused_pid(&cluster, &original, port).await?;
    assert_eq!(
        fs::read_to_string(&path)?,
        original,
        "listener still present"
    );
    drop(listener);
    let changed = write_pid(&cluster, pid + 1, port)?;
    recover_reused_pid(&cluster, &original, port).await?;
    assert_eq!(fs::read_to_string(&path)?, changed, "replacement PID file");
    fs::write(&path, &original)?;
    recover_reused_pid(&cluster, &original, port).await?;
    assert!(path.exists(), "file touched during this boot");
    write_pid(&cluster, pid, port)?;
    recover_reused_pid(&cluster, &original, port).await?;
    assert!(!path.exists());
    Ok(())
}

#[tokio::test]
async fn stderr_is_bounded_drained_and_never_echoed() -> Result<()> {
    let (mut writer, reader) = tokio::io::duplex(512);
    let mut diagnostics = Diagnostics::capture(reader);
    writer.write_all(&[b'x'; 65536]).await?;
    writer.write_all(b"Permission denied /private/path").await?;
    drop(writer);
    assert_eq!(diagnostics.reason().await, "unknown startup error");
    assert_eq!(
        classify("Permission denied /private/path"),
        "permission denied"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires PIONEER_TEST_POSTGRES_RUNTIME pointing at the PostgreSQL runtime directory"]
async fn bundled_postgres_recovers_after_pid_reuse() -> Result<()> {
    let home = tempfile::tempdir()?;
    let root = std::env::var_os("PIONEER_TEST_POSTGRES_RUNTIME").context("missing runtime")?;
    let runtime = || Runtime {
        root: root.clone().into(),
    };
    let cluster = Cluster::open(home.path(), &runtime(), true).await?;
    // PostgreSQL ignores its own PID and its parent's. Use a sibling process
    // that stays alive until its stdin closes, without touching the host DB.
    let mut other = tokio::process::Command::new("/bin/cat")
        .stdin(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?
        .local_addr()?
        .port();
    write_pid(&cluster, other.id().unwrap(), port)?;
    let error = BundledPostgres::launch(runtime(), cluster)
        .await
        .err()
        .context("expected PID collision")?;
    assert!(
        error.to_string().contains("postmaster PID conflict"),
        "{error}"
    );
    let cluster = Cluster::open(home.path(), &runtime(), false).await?;
    recover_postmaster(&runtime(), &cluster).await?;
    assert!(!cluster.directory.join("postmaster.pid").exists());
    let mut server = BundledPostgres::launch(runtime(), cluster).await?;
    assert!(other.try_wait()?.is_none());
    let path = server.cluster.directory.join("postmaster.pid");
    let live = fs::read_to_string(&path)?;
    // Even an apparently old timestamp cannot override a live postgres PID.
    let mut fields: Vec<_> = live.lines().collect();
    fields[2] = "1";
    assert!(!reused_since_boot(
        &server.cluster,
        &fields.join("\n"),
        sysinfo::System::boot_time()
    ));
    // A failed login must neither delete the PID file nor stop the server.
    server.cluster.password = "invalid".into();
    recover_postmaster(&server.runtime, &server.cluster).await?;
    assert_eq!(fs::read_to_string(path)?, live);
    assert!(server.child.try_wait()?.is_none());
    server.stop().await?;
    drop(other.stdin.take());
    assert!(other.wait().await?.success());
    Ok(())
}
