//! OpenSSH runs on the initiating Gateway. Use stdio forwarding, never a
//! listening port, a shell command, user-supplied flags or shell expansion.
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
};
use pioneer_protocol::gateway_links::{Problem, Ssh};
use sha2::{Digest, Sha256};
use std::{io::Write, path::PathBuf, process::Stdio};
use tokio::process::{Child, Command};

use crate::Result;

fn directory() -> Result<PathBuf> {
    std::env::home_dir()
        .map(|h| h.join(".ssh"))
        .ok_or(Problem::Ssh)
}

fn valid(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 253
        && !s.starts_with(['-', '.'])
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

fn host(server: &str, port: u16) -> Result<&str> {
    let (user, host) = server.split_once('@').ok_or(Problem::Ssh)?;
    if !valid(user) || !(valid(host) || host.parse::<std::net::Ipv6Addr>().is_ok()) || port == 0 {
        return Err(Problem::Ssh);
    }
    Ok(host)
}

pub fn keys() -> Vec<String> {
    let mut keys = vec![];
    if let Ok(entries) = directory().and_then(|d| d.read_dir().map_err(|_| Problem::Ssh)) {
        for entry in entries.flatten().take(512) {
            let Some(key) = entry
                .file_name()
                .to_str()
                .and_then(|s| s.strip_suffix(".pub"))
                .map(str::to_owned)
            else {
                continue;
            };
            if valid(&key)
                && entry
                    .path()
                    .with_file_name(&key)
                    .symlink_metadata()
                    .is_ok_and(|m| m.is_file())
            {
                keys.push(key);
            }
        }
    }
    keys.sort();
    keys
}

async fn scan(server: &str, port: u16) -> Result<(String, String)> {
    let h = host(server, port)?;
    let out = Command::new("ssh-keyscan")
        .args(["-T", "5", "-t", "ed25519", "-p", &port.to_string(), h])
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .await
        .map_err(|_| Problem::Ssh)?;
    let text = std::str::from_utf8(&out.stdout).map_err(|_| Problem::Ssh)?;
    let key = text
        .lines()
        .find_map(|s| {
            let mut parts = s.split_whitespace();
            parts.next()?;
            (parts.next()? == "ssh-ed25519")
                .then(|| parts.next())
                .flatten()
        })
        .ok_or(Problem::Ssh)?;
    let bytes = STANDARD.decode(key).map_err(|_| Problem::Ssh)?;
    if bytes.len() != 51 {
        return Err(Problem::Ssh);
    }
    let fingerprint = format!("SHA256:{}", STANDARD_NO_PAD.encode(Sha256::digest(bytes)));
    Ok((fingerprint, key.to_owned()))
}

pub async fn fingerprint(server: &str, port: u16) -> Result<String> {
    Ok(scan(server, port).await?.0)
}

pub struct Tunnel {
    pub child: Child,
    _known_hosts: tempfile::NamedTempFile,
}

pub async fn open(ssh: &Ssh, destination: &str) -> Result<Tunnel> {
    if !tokio::task::spawn_blocking(keys)
        .await
        .map_err(|_| Problem::Ssh)?
        .contains(&ssh.key)
    {
        return Err(Problem::Ssh);
    }
    let (fingerprint, key) = scan(&ssh.server, ssh.port).await?;
    if ssh.fingerprint != fingerprint {
        return Err(Problem::KeyChanged);
    }
    let mut known = tempfile::NamedTempFile::new().map_err(|_| Problem::Ssh)?;
    writeln!(known, "pioneer-peer ssh-ed25519 {key}").map_err(|_| Problem::Ssh)?;
    let hosts = known.path().to_str().ok_or(Problem::Ssh)?;
    if hosts.contains(['"', '\n', '\r', '%', '$']) {
        return Err(Problem::Ssh);
    }
    let child = Command::new("ssh")
        .args([
            "-F",
            "none",
            "-T",
            "-o",
            "BatchMode=yes",
            "-o",
            "IdentitiesOnly=yes",
            "-o",
            "HostKeyAlias=pioneer-peer",
            "-o",
            "GlobalKnownHostsFile=none",
            "-o",
            "HostKeyAlgorithms=ssh-ed25519",
            "-o",
            "StrictHostKeyChecking=yes",
            "-o",
            "CheckHostIP=no",
            "-o",
            "UpdateHostKeys=no",
            "-o",
            "ConnectTimeout=6",
            "-o",
            &format!("UserKnownHostsFile=\"{hosts}\""),
            "-i",
        ])
        .arg(directory()?.join(&ssh.key))
        .args([
            "-p",
            &ssh.port.to_string(),
            "-W",
            destination,
            "--",
            &ssh.server,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| Problem::Ssh)?;
    Ok(Tunnel {
        child,
        _known_hosts: known,
    })
}
