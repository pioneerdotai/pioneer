//! Live filesystem and XFS project counters shared by startup and package delivery.
use std::{
    ffi::CStr,
    io::{self, ErrorKind},
};

fn stat(path: &CStr) -> io::Result<libc::statvfs> {
    let mut data = std::mem::MaybeUninit::uninit();
    // SAFETY: path is NUL-terminated and statvfs initializes data on success.
    if unsafe { libc::statvfs(path.as_ptr(), data.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { data.assume_init() })
}

pub(crate) fn workspace_stats() -> io::Result<(libc::statvfs, libc::statvfs)> {
    Ok((stat(c"/var")?, stat(c"/var/lib/pioneer-workdir")?))
}

pub(super) fn quota_failure(
    kind: ErrorKind,
    stats: impl FnOnce() -> io::Result<(libc::statvfs, libc::statvfs)>,
) -> bool {
    match kind {
        ErrorKind::QuotaExceeded => true,
        // XFS reports the project limit and remaining blocks on the
        // PROJINHERIT directory. Never hide physical exhaustion or a failed stat.
        ErrorKind::StorageFull => stats().is_ok_and(|(disk, project)| {
            disk.f_fsid == project.f_fsid
                && disk.f_frsize == project.f_frsize
                && disk.f_bavail > 0
                && disk.f_favail > 0
                && project.f_blocks < disk.f_blocks
                && project.f_bfree == 0
        }),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn os_contract_only_enospc_needs_confirmation() {
        assert!(quota_failure(ErrorKind::QuotaExceeded, || unreachable!()));
        for kind in [
            ErrorKind::PermissionDenied,
            ErrorKind::ReadOnlyFilesystem,
            ErrorKind::Other,
        ] {
            assert!(!quota_failure(kind, || unreachable!()));
        }
    }

    #[test]
    fn os_contract_enospc_requires_exhausted_project_on_healthy_disk() {
        let full = ErrorKind::StorageFull;
        assert!(!quota_failure(full, || Err(
            ErrorKind::PermissionDenied.into()
        )));
        // SAFETY: statvfs is a C record of integer counters.
        let mut disk: libc::statvfs = unsafe { std::mem::zeroed() };
        disk.f_blocks = 100;
        disk.f_bavail = 20;
        disk.f_favail = 1;
        let mut project = disk;
        project.f_blocks = 80;
        project.f_bavail = 0;
        assert!(quota_failure(full, || Ok((disk, project))));
        assert!(!quota_failure(full, || Ok((disk, disk))));
        project.f_bfree = 1;
        assert!(!quota_failure(full, || Ok((disk, project))));
        project.f_bfree = 0;
        disk.f_bavail = 0;
        assert!(!quota_failure(full, || Ok((disk, project))));
        disk.f_bavail = 20;
        disk.f_favail = 0;
        assert!(!quota_failure(full, || Ok((disk, project))));
        disk.f_favail = 1;
        project.f_fsid = 1;
        assert!(!quota_failure(full, || Ok((disk, project))));
    }
}
