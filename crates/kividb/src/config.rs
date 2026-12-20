use std::{path::Path, process::Stdio};
use tokio::process::Command;

pub(super) fn command(program: &Path, root: &Path, port: u16) -> Command {
    let mut cmd = Command::new(program);
    cmd.current_dir(root)
        .env_clear()
        .args([
            "--bind",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--threads",
            "2",
            "--dir",
            ".",
            "--aclfile",
            "users.acl",
            "--aof",
            "--maxmemory",
            "256mb",
            "--maxmemory-policy",
            "noeviction",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    if let Some(systemroot) = std::env::var_os("SystemRoot") {
        cmd.env("SystemRoot", systemroot);
    }
    cmd
}
