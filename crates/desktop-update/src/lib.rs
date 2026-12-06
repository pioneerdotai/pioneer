//! Independently retained Desktop update workflow and presentation.
mod check;
mod controller;
mod runtime;
mod snapshot;
mod updater;
mod view;
pub use controller::{
    DesktopUpdateCompletion, DesktopUpdateOperation, DesktopUpdatePlan, DesktopUpdatePort,
    NativeDesktopUpdatePort,
};
pub use runtime::{DesktopUpdateRuntime, ManualUpdateResult};
pub use snapshot::DesktopUpdateSnapshot;
pub use updater::relaunch::{DesktopPostUpdateReceipt, claim_post_update_receipt};
pub use view::{DesktopUpdateConfig, DesktopUpdateView};
pub fn desktop_current_version() -> &'static str {
    updater::desktop_current_version()
}
