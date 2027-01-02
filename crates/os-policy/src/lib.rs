//! Mandatory ceiling for native code launched by the OS edition.
//! Turn restrictions can only narrow this layer. No environment overrides.
#![cfg(target_os = "linux")]

use nono::{AccessMode, CapabilitySet, Sandbox};
use std::{
    io,
    path::{Component, Path},
};

const WRITE: &[&str] = &[
    "/var/lib/pioneer-workdir",
    "/var/lib/pioneer-home",
    "/var/lib/pioneer/cli-runtime",
    "/tmp",
];
const READ: &[&str] = &[
    "/usr",
    "/var/usrlocal",
    "/var/lib/pioneer/skills",
    // Read the published host counters across atomic status file replacements.
    "/run/pioneer-storage",
    "/etc/ssl/certs",
    "/etc/pki/ca-trust/extracted",
    "/etc/pki/tls/certs",
    "/etc/pki/tls/openssl.cnf",
    "/etc/crypto-policies/back-ends",
    "/etc/hosts",
    "/etc/resolv.conf",
    "/etc/nsswitch.conf",
    "/etc/ld.so.cache",
    "/etc/passwd",
    "/etc/group",
    "/etc/localtime",
    "/sys/devices/system/cpu",
    "/proc/cpuinfo",
    "/proc/meminfo",
];
const DEVICES: &[&str] = &[
    "/dev/null",
    "/dev/zero",
    "/dev/urandom",
    "/dev/random",
    "/dev/tty",
];

// Only exported copies and turn output are agent-facing. Blob storage,
// staging, package state and the parent directories remain private.
const ARTIFACTS: &str = "/var/lib/pioneer/artifacts/workspaces";

fn artifact_access(path: &Path, write: bool) -> bool {
    let Ok(suffix) = path.strip_prefix(ARTIFACTS) else {
        return false;
    };
    let mut parts = suffix.components();
    if !matches!(parts.next(), Some(Component::Normal(_))) {
        return false;
    }
    matches!(parts.next(),Some(Component::Normal(s)) if s == "output" || (!write && s == "materialized"))
}

/// Apply to both lexical and resolved paths in native in-process file tools.
pub fn permits(path: &Path, write: bool) -> bool {
    path.is_absolute()
        && !path.components().any(|p| p == Component::ParentDir)
        && (artifact_access(path, write)
            || WRITE.iter().any(|root| path.starts_with(root))
            || (!write && READ.iter().any(|root| path.starts_with(root))))
}

fn baseline() -> io::Result<CapabilitySet> {
    let mut caps = CapabilitySet::new();
    for (roots, access) in [
        (WRITE, AccessMode::ReadWrite),
        (READ, AccessMode::Read),
        (DEVICES, AccessMode::ReadWrite),
    ] {
        for root in roots {
            let path = Path::new(root);
            let required = WRITE.contains(root) || *root == "/usr";
            if !required && !path.try_exists()? {
                continue;
            }
            if required && (!path.is_dir() || path.canonicalize()? != path) {
                return Err(io::Error::other(format!("invalid Pioneer OS root {root}")));
            }
            caps = if path.is_dir() {
                caps.allow_path(path, access)
            } else {
                caps.allow_file(path, access)
            }
            .map_err(|e| io::Error::other(e.to_string()))?;
        }
    }
    let artifacts = Path::new(ARTIFACTS);
    if artifacts.try_exists()? {
        for workspace in std::fs::read_dir(artifacts)? {
            let workspace = workspace?;
            if !workspace.file_type()?.is_dir() {
                continue;
            }
            for (name, mode) in [
                ("output", AccessMode::ReadWrite),
                ("materialized", AccessMode::Read),
            ] {
                let path = workspace.path().join(name);
                if path.try_exists()? && path.canonicalize()? == path {
                    caps = caps
                        .allow_path(&path, mode)
                        .map_err(|e| io::Error::other(e.to_string()))?;
                }
            }
        }
    }
    Ok(caps)
}

/// Landlock restricts the calling thread and its descendants. Never restrict
/// a shared Tokio worker, or allocate inside a post-fork pre_exec hook.
/// Only spawn is synchronous. Pipe ownership, timeouts and reaping stay with
/// the original supervisor and its runtime.
pub fn spawn<T: Send, E: From<io::Error> + Send>(
    start: impl FnOnce() -> Result<T, E> + Send,
) -> Result<T, E> {
    restricted(baseline()?, start)
}

fn restricted<T: Send, E: From<io::Error> + Send>(
    caps: CapabilitySet,
    start: impl FnOnce() -> Result<T, E> + Send,
) -> Result<T, E> {
    let runtime = tokio::runtime::Handle::try_current().ok();
    std::thread::scope(|scope| {
        let thread = std::thread::Builder::new()
            .name("pioneer-nono".into())
            .spawn_scoped(scope, move || {
                let _enter = runtime.as_ref().map(|r| r.enter());
                Sandbox::apply(&caps)
                    .map_err(|e| io::Error::other(format!("mandatory Pioneer OS sandbox: {e}")))?;
                start()
            })?;
        thread
            .join()
            .map_err(|_| io::Error::other("Pioneer OS sandbox thread failed"))?
    })
}

pub async fn output(command: &mut tokio::process::Command) -> io::Result<std::process::Output> {
    command
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    spawn(|| command.spawn())?.wait_with_output().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn os_contract_landlock_is_inherited_only_by_the_child() -> io::Result<()> {
        // Use a synthetic policy so CI needs no service account or privileged files.
        let mut caps = CapabilitySet::new();
        for path in ["/usr", "/lib", "/lib64", "/bin"] {
            let path = Path::new(path);
            if path == Path::new("/usr")
                || (path.is_dir() && !path.canonicalize()?.starts_with("/usr"))
            {
                caps = caps
                    .allow_path(path, AccessMode::Read)
                    .map_err(|e| io::Error::other(e.to_string()))?;
            }
        }
        let parent = std::fs::File::open("/etc/passwd")?;
        drop(parent);
        let status = restricted(caps, || {
            std::process::Command::new("/bin/sh")
                .args(["-c", "if ( : </etc/passwd ); then exit 1; fi; exit 0"])
                .status()
        })?;
        assert!(status.success());
        std::fs::File::open("/etc/passwd")?;
        Ok(())
    }

    #[test]
    fn system_resources_are_outside_the_ceiling() {
        for path in [
            "/",
            "/etc/pioneer/gateway.toml",
            "/etc/pioneer/credentials/postgres",
            "/var/lib/pioneer",
            "/var/lib/pioneer-home-old",
            "/var/lib/pioneer-agents",
            "/var/lib/pioneer-workspaces",
            "/var/lib/postgresql",
            "/var/lib/pioneer-workdir/../../etc/shadow",
            "/proc/self/environ",
            "/dev/kvm",
            "/run/systemd/private",
        ] {
            assert!(!permits(Path::new(path), false));
            assert!(!permits(Path::new(path), true));
        }
        let counters = Path::new("/run/pioneer-storage/status.json");
        assert!(permits(counters, false));
        assert!(!permits(counters, true));
        assert!(permits(Path::new("/var/lib/pioneer-home/.cache"), true));
        assert!(!permits(Path::new("/var/lib/pioneer-workdir-old"), true));
        let ws = Path::new(ARTIFACTS).join("workspace");
        assert!(permits(&ws.join("output/test"), true));
        assert!(permits(&ws.join("materialized/test"), false));
        assert!(!permits(&ws.join("materialized/test"), true));
        assert!(!permits(&ws.join("blobs/test"), false));
        assert!(permits(Path::new("/usr/bin/git"), false));
        assert!(!permits(Path::new("/usr/bin/git"), true));
        assert!(permits(Path::new("/var/lib/pioneer-workdir/file"), true));
        assert!(permits(Path::new("/var/lib/pioneer-home/file"), true));
        assert!(permits(
            Path::new("/var/lib/pioneer-workdir/project/file"),
            true
        ));
    }
}
