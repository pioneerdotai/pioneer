//! Recovery and failure reporting for the private postmaster.
use std::time::Duration;

use tokio::{io::AsyncReadExt, task::JoinHandle};

#[cfg(unix)]
use super::{Cluster, Context, Result, fs};

#[cfg(unix)]
fn reused_since_boot(cluster: &Cluster, contents: &str, boot: u64) -> bool {
    use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};

    let mut lines = contents.lines();
    let Some(pid) = lines.next().and_then(|s| s.parse::<i32>().ok()) else {
        return false;
    };
    let directory = lines.next().unwrap_or_default();
    let Some(started) = lines.next().and_then(|s| s.parse::<u64>().ok()) else {
        return false;
    };
    // A negative PID denotes a standalone backend. Leave it and all
    // current-boot or ambiguous records to PostgreSQL.
    if pid <= 0 || started == 0 || started >= boot {
        return false;
    }
    let Ok(expected) = cluster.directory.canonicalize() else {
        return false;
    };
    if !std::path::Path::new(directory).is_absolute()
        || fs::canonicalize(directory).ok().as_ref() != Some(&expected)
    {
        return false;
    }

    // PostgreSQL already handles a missing PID. Intervene only when a
    // different, identifiable process now occupies the previous boot's PID.
    let pid = Pid::from_u32(pid as u32);
    let mut system = System::new();
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        ProcessRefreshKind::new().with_exe(UpdateKind::Always),
    );
    system.process(pid).is_some_and(|process| {
        process.start_time() >= boot
            && process
                .exe()
                .filter(|p| p.is_absolute() && p.is_file())
                .and_then(|p| p.file_name())
                .is_some_and(|name| name != "postgres" && name != "postmaster")
    })
}

#[cfg(unix)]
pub(super) async fn recover_reused_pid(cluster: &Cluster, contents: &str, port: u16) -> Result<()> {
    use std::{io::ErrorKind, net::Ipv4Addr, os::unix::fs::MetadataExt};
    use tokio::net::TcpStream;

    let boot = sysinfo::System::boot_time();
    if !reused_since_boot(cluster, contents, boot) {
        return Ok(());
    }
    // A failed login, timeout or an occupied port is not proof of absence.
    let probe = TcpStream::connect((Ipv4Addr::LOCALHOST, port));
    let result = tokio::time::timeout(Duration::from_secs(1), probe).await;
    if !matches!(result, Ok(Err(e)) if e.kind() == ErrorKind::ConnectionRefused) {
        return Ok(());
    }

    // Cluster holds owner.lock throughout. Revalidate the file after the
    // asynchronous probe, including its own timestamp, before unlinking it.
    let path = cluster.directory.join("postmaster.pid");
    let Ok(meta) = path.symlink_metadata() else {
        return Ok(());
    };
    if meta.is_file()
        && meta.mtime() > 0
        && (meta.mtime() as u64) < boot
        && fs::read(&path).is_ok_and(|bytes| bytes == contents.as_bytes())
    {
        match fs::remove_file(path) {
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            result => result.context("remove previous-boot PostgreSQL PID file")?,
        }
    }
    Ok(())
}

// Never surface raw PostgreSQL stderr (paths, role names, SQL or credentials).
// Keep draining even after readiness so a full pipe cannot stall the server.
pub(super) struct Diagnostics(JoinHandle<&'static str>);

impl Diagnostics {
    pub(super) fn capture(mut stderr: impl tokio::io::AsyncRead + Unpin + Send + 'static) -> Self {
        Self(tokio::spawn(async move {
            let mut prefix = Vec::new();
            let mut limited = (&mut stderr).take(8192);
            let _ =
                tokio::time::timeout(super::START_TIMEOUT, limited.read_to_end(&mut prefix)).await;
            let reason = classify(&String::from_utf8_lossy(&prefix));
            drop(prefix);
            let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
            reason
        }))
    }

    pub(super) async fn reason(&mut self) -> &'static str {
        // Descendants may still have the write end open after an early exit.
        match tokio::time::timeout(Duration::from_millis(250), &mut self.0).await {
            Ok(Ok(reason)) => reason,
            _ => "diagnostics unavailable",
        }
    }
}

impl Drop for Diagnostics {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn classify(stderr: &str) -> &'static str {
    for (pattern, reason) in [
        (
            r#"lock file "postmaster.pid" already exists"#,
            "postmaster PID conflict",
        ),
        ("pre-existing shared memory block", "shared memory in use"),
        ("could not bind", "socket bind failed"),
        ("Permission denied", "permission denied"),
        ("No space left on device", "disk full"),
        (
            "database files are incompatible",
            "incompatible data directory",
        ),
        ("configuration file", "configuration error"),
    ] {
        if stderr.contains(pattern) {
            return reason;
        }
    }
    "unknown startup error"
}

#[cfg(all(test, unix))]
mod tests;
