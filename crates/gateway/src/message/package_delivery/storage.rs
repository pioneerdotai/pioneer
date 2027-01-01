//! PioneerOS shared quota. Estimates only cover known new bytes. XFS still
//! decides every allocation, including concurrent writes and metadata.
use pioneer_tools::storage::StorageIssue;
use serde::Deserialize;
use std::{
    ffi::CStr,
    io::{self, Read},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

const STATUS: &str = "/run/pioneer-storage/status.json";
const MAX_BYTES: u64 = 16 * 1024;
const WORKDIR: &str = "/var/lib/pioneer-workdir";
const PACKAGE_ROOTS: &[&str] = &[
    "/var/lib/pioneer/package-delivery",
    "/var/lib/pioneer/apps",
    "/var/lib/pioneer/plugins",
    "/var/lib/pioneer/skills",
];

#[derive(Deserialize)]
struct Sample {
    project_id: u32,
    reserve_bytes: u64,
    limit_bytes: u64,
    used_bytes: u64,
    available_bytes: u64,
    sampled_at_boot_seconds: u64,
    directories: Vec<PathBuf>,
}

#[derive(Debug)]
pub(in crate::message) struct Space {
    physical: u64,
    available: u64,
}

impl Space {
    pub(in crate::message) fn check(&self, bytes: u64) -> io::Result<()> {
        if bytes > self.physical {
            Err(io::ErrorKind::StorageFull.into())
        } else if bytes > self.available {
            Err(io::ErrorKind::QuotaExceeded.into())
        } else {
            Ok(())
        }
    }
}

fn unavailable() -> io::Error {
    io::Error::other(StorageIssue::Unavailable)
}

fn sample() -> io::Result<Sample> {
    let file = std::fs::File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(STATUS)?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.uid() != 0 || meta.mode() & 0o022 != 0 || meta.len() >= MAX_BYTES {
        return Err(unavailable());
    }
    serde_json::from_reader(file.take(MAX_BYTES)).map_err(|_| unavailable())
}

fn stat(path: &CStr) -> io::Result<libc::statvfs> {
    let mut data = std::mem::MaybeUninit::uninit();
    // SAFETY: path is NUL-terminated and statvfs initializes data on success.
    if unsafe { libc::statvfs(path.as_ptr(), data.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { data.assume_init() })
}

fn uptime() -> io::Result<u64> {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: ts is a writable timespec. Use the clock used by the OS publisher.
    if unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut ts) } != 0 {
        return Err(io::Error::last_os_error());
    }
    u64::try_from(ts.tv_sec).map_err(|_| unavailable())
}

impl Sample {
    fn validate(&self, now: u64) -> io::Result<()> {
        if self.project_id != 41001
            || self.reserve_bytes != 5 * 1024 * 1024 * 1024
            || now
                .checked_sub(self.sampled_at_boot_seconds)
                .is_none_or(|age| age > 90)
            || self.available_bytes > self.limit_bytes.saturating_sub(self.used_bytes)
            || !self.directories.iter().any(|dir| dir == Path::new(WORKDIR))
        {
            return Err(unavailable());
        }
        Ok(())
    }

    fn covers(&self, destination: &Path) -> io::Result<bool> {
        if let Some(root) = PACKAGE_ROOTS
            .iter()
            .copied()
            .find(|root| destination.starts_with(root))
            && !self.directories.iter().any(|dir| dir == Path::new(root))
        {
            return Err(unavailable());
        }
        Ok(self
            .directories
            .iter()
            .any(|dir| destination.starts_with(dir)))
    }

    fn space(&self, physical: u64, block: u64, blocks: u64, remaining: u64) -> io::Result<Space> {
        // The OS charges one extra anchor block so zero never means unlimited.
        let expected = self
            .limit_bytes
            .checked_add(block)
            .ok_or_else(unavailable)?;
        if block < 512
            || blocks.checked_mul(block) != Some(expected)
            || remaining > self.limit_bytes
        {
            return Err(unavailable());
        }
        // A sample can lag both writes and deletions. Use live project free
        // bytes and subtract the service reserve only from physical space.
        Ok(Space {
            physical,
            available: remaining.min(physical.saturating_sub(self.reserve_bytes)),
        })
    }
}

pub(in crate::message) fn shared_space(destination: &Path) -> io::Result<Option<Space>> {
    // Private tmpfs, other filesystems and development fixtures are outside this project.
    if ![WORKDIR, "/var/lib/pioneer-home", "/var/lib/pioneer"]
        .iter()
        .any(|root| destination.starts_with(root))
    {
        return Ok(None);
    }
    let sample = sample().map_err(|_| unavailable())?;
    sample.validate(uptime().map_err(|_| unavailable())?)?;
    if !sample.covers(destination)? {
        return Ok(None);
    }
    let disk = stat(c"/var").map_err(|_| unavailable())?;
    let project = stat(c"/var/lib/pioneer-workdir").map_err(|_| unavailable())?;
    if disk.f_frsize != project.f_frsize {
        return Err(unavailable());
    }
    sample
        .space(
            disk.f_bavail.saturating_mul(disk.f_frsize),
            project.f_frsize,
            project.f_blocks,
            project.f_bfree.saturating_mul(project.f_frsize),
        )
        .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Sample {
        Sample {
            project_id: 41001,
            reserve_bytes: 5 << 30,
            limit_bytes: 40960,
            used_bytes: 8192,
            available_bytes: 32768,
            sampled_at_boot_seconds: 100,
            directories: vec![WORKDIR.into()],
        }
    }

    #[test]
    fn os_contract_package_delivery_requires_explicit_coverage() {
        let mut sample = fixture();
        let upload = Path::new("/var/lib/pioneer/package-delivery/uploads/test");
        assert!(sample.covers(upload).is_err());
        sample
            .directories
            .push("/var/lib/pioneer/package-delivery".into());
        assert!(sample.covers(upload).unwrap());
        assert!(
            !sample
                .covers(Path::new("/var/lib/pioneer/package-delivery-old"))
                .unwrap()
        );
    }

    #[test]
    fn os_contract_io_diagnostics_only_classify_typed_failures() {
        for (errno, issue) in [
            (libc::EDQUOT, StorageIssue::SharedQuota),
            (libc::ENOSPC, StorageIssue::DiskFull),
        ] {
            let error = io::Error::from_raw_os_error(errno);
            assert_eq!(StorageIssue::from_io(&error), Some(issue));
            assert_eq!(pioneer_tools::storage::describe_io(&error), issue.message());
        }
        assert_eq!(StorageIssue::from_io(&io::Error::other("EDQUOT")), None);
        assert_eq!(
            StorageIssue::from_io(&unavailable()),
            Some(StorageIssue::Unavailable)
        );
    }

    #[test]
    fn os_contract_live_capacity_accounts_for_concurrent_changes_and_reserve_once() {
        let sample = fixture();
        let space = sample
            .space(sample.reserve_bytes + 16384, 4096, 11, 8192)
            .unwrap();
        space.check(8192).unwrap();
        assert_eq!(
            space.check(8193).unwrap_err().kind(),
            io::ErrorKind::QuotaExceeded
        );
        let space = sample
            .space(sample.reserve_bytes + 4096, 4096, 11, 32768)
            .unwrap();
        space.check(4096).unwrap();
        assert!(space.check(4097).is_err());
        assert_eq!(
            space.check(6 << 30).unwrap_err().kind(),
            io::ErrorKind::StorageFull
        );
        sample
            .space(6 << 30, 4096, 11, 40960)
            .unwrap()
            .check(40960)
            .unwrap();
        assert!(shared_space(Path::new("/tmp/test")).unwrap().is_none());
    }

    #[test]
    fn os_contract_rejects_stale_foreign_and_inconsistent_quota_samples() {
        let mut sample = fixture();
        sample.validate(190).unwrap();
        assert!(sample.validate(191).is_err());
        assert!(sample.validate(99).is_err());
        assert!(sample.space(6 << 30, 4096, 10, 0).is_err());
        sample.project_id += 1;
        assert!(sample.validate(100).is_err());
    }
}
