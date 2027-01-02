//! Shared ownership for Gateway-launched process trees.
use process_wrap::tokio::{CommandWrap, KillOnDrop};
use tokio::process::Command;
pub(crate) fn owned_process(command: Command) -> CommandWrap {
    // The same process ownership primitives as Pioneer CLI runtimes: a new
    // Unix group or Windows Job Object, never an existing skill browser/process.
    let mut wrapped = CommandWrap::from(command);
    wrapped.wrap(KillOnDrop);
    #[cfg(unix)]
    wrapped.wrap(process_wrap::tokio::ProcessGroup::leader());
    #[cfg(windows)]
    wrapped.wrap(process_wrap::tokio::JobObject);
    wrapped
}
