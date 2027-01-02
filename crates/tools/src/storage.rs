//! Filesystem failures shared by Gateway, file tools and artifact storage.
use std::io;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageIssue {
    DiskFull,
    SharedQuota,
    Unavailable,
}

impl StorageIssue {
    pub fn message(self) -> &'static str {
        match self {
            Self::DiskFull => {
                "Insufficient disk space (ENOSPC). Free space on that filesystem before retrying."
            }
            Self::SharedQuota => {
                "Insufficient PioneerOS shared quota (EDQUOT). Check storage.available_bytes with pioneer_os_doctor. Free shared space or increase the volume."
            }
            Self::Unavailable => {
                "PioneerOS cannot verify the shared storage limit. Check disk.shared_quota with pioneer_os_doctor."
            }
        }
    }

    pub fn from_io(error: &io::Error) -> Option<Self> {
        #[cfg(feature = "os")]
        match error.kind() {
            io::ErrorKind::StorageFull => Some(Self::DiskFull),
            io::ErrorKind::QuotaExceeded => Some(Self::SharedQuota),
            _ => error.get_ref()?.downcast_ref::<Self>().copied(),
        }
        #[cfg(not(feature = "os"))]
        {
            let _ = error;
            None
        }
    }
}

impl std::fmt::Display for StorageIssue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}
impl std::error::Error for StorageIssue {}

pub fn describe_io(error: &io::Error) -> String {
    StorageIssue::from_io(error)
        .map_or_else(|| error.to_string(), |issue| issue.message().to_owned())
}
