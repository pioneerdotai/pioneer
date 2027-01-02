//! Process ownership is independent of provider protocol, prompt and cache identity.
//! Stdio, cancellation, graceful shutdown and reaping stay with the existing caller.
use process_wrap::tokio::{ChildWrapper, CommandWrap, KillOnDrop};
use std::io;
use tokio::process::Command;

#[cfg(feature = "os")]
mod linux;
#[cfg(feature = "os")]
pub use linux::{Lease, initialize, prepare_doctor, resources, working_memory};
#[cfg(any(feature = "os", test))]
mod budget;

#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct Owner(String, String);
impl Owner {
    pub fn thread(workspace: &str, thread: &str) -> Self {
        Self(workspace.into(), thread.into())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Role {
    Provider,
    Service,
    Shell,
    Browser,
    Mcp,
    Pty,
    Diagnostic,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Limit {
    Memory,
    Tasks,
}

impl Limit {
    pub fn message(self) -> &'static str {
        match self {
            Self::Memory => {
                "PioneerOS recorded an out-of-memory kill in this process group. Reduce parallelism before retrying."
            }
            Self::Tasks => {
                "PioneerOS refused to create a process or thread at the task limit. Reduce parallelism before retrying."
            }
        }
    }
}

#[cfg(not(feature = "os"))]
#[derive(Debug, Default)]
pub struct Lease;
#[cfg(not(feature = "os"))]
impl Lease {
    pub fn limit(&self) -> Option<Limit> {
        None
    }
    fn prepare(_: Role, _: Option<&Owner>, _: &mut Command) -> io::Result<Self> {
        Ok(Self)
    }
}

/// Only classify direct OS errors from Gateway operations, never a child's
/// stderr, exit status or the resource usage of another launch.
#[cfg(feature = "os")]
pub fn launch_hint(error: &io::Error) -> Option<&'static str> {
    match error.raw_os_error()? {
        libc::EMFILE => {
            Some("EMFILE: check the launching process's open descriptors and LimitNOFILE.")
        }
        libc::ENFILE => Some("ENFILE: check the system open file table and per-user pipe limits."),
        libc::EAGAIN => Some(
            "EAGAIN: check pids.current, pids.max, LimitNPROC and system thread limits before retrying.",
        ),
        libc::ENOMEM => Some("ENOMEM: check available memory and cgroup limits before retrying."),
        _ => None,
    }
}

fn launch_error(error: io::Error) -> io::Error {
    #[cfg(feature = "os")]
    if let Some(hint) = launch_hint(&error) {
        return io::Error::new(
            error.kind(),
            format!("PioneerOS process launch failed ({error}). {hint}"),
        );
    }
    error
}

/// Group shutdown on Unix and Job Object ownership on Windows. The OS edition
/// also places each launch in a fresh leaf, even on session replacement.
pub fn spawn(
    command: Command,
    group: bool,
    role: Role,
    owner: Option<&Owner>,
) -> io::Result<(Box<dyn ChildWrapper>, Lease)> {
    let mut wrapped = CommandWrap::from(command);
    wrapped.wrap(KillOnDrop);
    if group {
        #[cfg(unix)]
        wrapped.wrap(process_wrap::tokio::ProcessGroup::leader());
        #[cfg(windows)]
        wrapped.wrap(process_wrap::tokio::JobObject);
    }
    let lease = Lease::prepare(role, owner, wrapped.command_mut()).map_err(launch_error)?;
    let child = launch(|| wrapped.spawn()).map_err(launch_error)?;
    Ok((child, lease))
}

pub fn spawn_service(command: &mut Command) -> io::Result<(tokio::process::Child, Lease)> {
    let lease = Lease::prepare(Role::Service, None, command).map_err(launch_error)?;
    Ok((launch(|| command.spawn()).map_err(launch_error)?, lease))
}

pub fn launch<T: Send, E: From<io::Error> + Send>(
    start: impl FnOnce() -> Result<T, E> + Send,
) -> Result<T, E> {
    #[cfg(feature = "os")]
    {
        pioneer_os_policy::spawn(start)
    }
    #[cfg(not(feature = "os"))]
    {
        start()
    }
}

#[cfg(windows)]
pub type ShellChild = Box<dyn ChildWrapper>;
#[cfg(not(windows))]
pub type ShellChild = tokio::process::Child;

pub fn spawn_shell(mut command: Command, owner: Option<&Owner>) -> io::Result<(ShellChild, Lease)> {
    // The async owner remains the cancellation fence if cleanup is interrupted.
    command.kill_on_drop(true);
    #[cfg(unix)]
    command.process_group(0);
    let lease = Lease::prepare(Role::Shell, owner, &mut command).map_err(launch_error)?;
    #[cfg(windows)]
    let child = {
        use process_wrap::tokio::{CreationFlags, JobObject};
        let mut wrapped = CommandWrap::from(command);
        let mut flags = CreationFlags(Default::default());
        flags.0.0 = 0x0000_0200;
        wrapped.wrap(KillOnDrop).wrap(flags).wrap(JobObject);
        wrapped.spawn()?
    };
    #[cfg(not(windows))]
    let child = launch(|| command.spawn()).map_err(launch_error)?;
    Ok((child, lease))
}

#[cfg(all(test, not(feature = "os"), unix))]
mod tests {
    use super::*;
    #[tokio::test]
    async fn ordinary_launch_preserves_exit_and_stdio_without_cgroups() -> io::Result<()> {
        let mut command = Command::new("sh");
        command
            .args(["-c", "printf output; exit 137"])
            .stdout(std::process::Stdio::piped());
        let (child, lease) = spawn_shell(command, Some(&Owner::thread("workspace", "thread")))?;
        let result = child.wait_with_output().await?;
        assert_eq!(result.status.code(), Some(137));
        assert_eq!(result.stdout, b"output");
        assert_eq!(lease.limit(), None);
        Ok(())
    }
}

#[cfg(all(test, feature = "os"))]
#[test]
fn only_direct_launch_errors_receive_resource_hints() {
    for (errno, label) in [
        (libc::EMFILE, "EMFILE"),
        (libc::ENFILE, "ENFILE"),
        (libc::EAGAIN, "EAGAIN"),
        (libc::ENOMEM, "ENOMEM"),
    ] {
        let original = io::Error::from_raw_os_error(errno);
        let kind = original.kind();
        let error = launch_error(original);
        assert_eq!(error.kind(), kind);
        assert!(error.to_string().contains(label));
    }
    let missing = launch_error(io::Error::from_raw_os_error(libc::ENOENT));
    assert_eq!(missing.raw_os_error(), Some(libc::ENOENT));
    assert!(launch_hint(&io::Error::other("EMFILE")).is_none());
    assert!(launch_hint(&io::Error::from_raw_os_error(libc::ENOSPC)).is_none());
}
