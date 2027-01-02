use anyhow::{Context, Result};
use std::path::Path;

pub(in crate::message) const MIB: u64 = 1024 * 1024;

#[derive(Default)]
pub(in crate::message) struct AppStorage {
    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    startup_triggers: std::sync::Mutex<
        std::collections::BTreeMap<String, (i64, pioneer_observability::app_startup::AppTrace)>,
    >,
}

pub(crate) type AppInstallAdmission = tokio::sync::OwnedMutexGuard<()>;

impl AppStorage {
    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    pub(in crate::message) fn trace_startup(&self, app: &str, revision: i64) {
        let trace = pioneer_observability::app_startup::AppTrace::start("startup.reconcile_wait");
        self.startup_triggers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(app.to_owned(), (revision, trace));
    }

    #[cfg(all(target_os = "macos", target_arch = "x86_64"))]
    pub(in crate::message) fn trace_startup(&self, _: &str, _: i64) {}

    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    pub(super) fn take_startup_trace(
        &self,
        app: &str,
        revision: i64,
    ) -> Option<pioneer_observability::app_startup::AppTrace> {
        self.startup_triggers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(app)
            .filter(|(expected, _)| *expected == revision)
            .map(|(_, trace)| trace)
    }

    pub(in crate::message) fn error_code(error: &anyhow::Error) -> &'static str {
        if let Some(code) = Self::disk_error(error) {
            return code;
        }
        match error.to_string().as_str() {
            "apps.package_root_too_long" => "apps.package_root_too_long",
            code => Self::capacity_error(code).unwrap_or("apps.disk_capacity_unavailable"),
        }
    }

    pub(in crate::message) fn capacity_error(code: &str) -> Option<&'static str> {
        match code {
            "apps.install_busy" => Some("apps.install_busy"),
            "apps.storage_recovering" => Some("apps.storage_recovering"),
            "apps.disk_capacity_unavailable" => Some("apps.disk_capacity_unavailable"),
            _ => Self::disk_code(code),
        }
    }

    pub(in crate::message) fn disk_code(code: &str) -> Option<&'static str> {
        match code {
            "apps.disk_capacity" => Some("apps.disk_capacity"),
            #[cfg(feature = "os")]
            "apps.disk_quota" => Some("apps.disk_quota"),
            _ => None,
        }
    }

    pub(in crate::message) fn install_should_retry(code: &str) -> bool {
        matches!(code, "apps.install_busy" | "apps.storage_recovering")
            || Self::disk_code(code).is_some()
    }

    pub(in crate::message) fn disk_error(error: &anyhow::Error) -> Option<&'static str> {
        error.chain().find_map(|cause| {
            if matches!(
                cause.downcast_ref::<pioneer_keystore::KeystoreError>(),
                Some(pioneer_keystore::KeystoreError::StorageFull)
            ) {
                return Some("apps.disk_capacity");
            }
            let io = cause.downcast_ref::<std::io::Error>()?;
            #[cfg(feature = "os")]
            {
                use pioneer_tools::storage::StorageIssue;
                Some(match StorageIssue::from_io(io)? {
                    StorageIssue::DiskFull => "apps.disk_capacity",
                    StorageIssue::SharedQuota => "apps.disk_quota",
                    StorageIssue::Unavailable => "apps.disk_capacity_unavailable",
                })
            }
            #[cfg(not(feature = "os"))]
            (io.kind() == std::io::ErrorKind::StorageFull).then_some("apps.disk_capacity")
        })
    }

    pub(in crate::message) fn check_archive_space(directory: &Path, bytes: u64) -> Result<()> {
        #[cfg(feature = "os")]
        if let Some(space) = crate::message::package_delivery::storage::shared_space(directory)? {
            space.check(bytes)?;
        }
        let existing = directory
            .ancestors()
            .find_map(|ancestor| match ancestor.canonicalize() {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                result => Some(result),
            })
            .context("apps.disk_capacity_unavailable")??;
        anyhow::ensure!(
            bytes <= fs4::available_space(existing)?,
            "apps.disk_capacity"
        );
        Ok(())
    }

    pub(in crate::message) fn validate_archive_paths(
        extraction: &Path,
        publication: &Path,
    ) -> Result<()> {
        #[cfg(target_os = "macos")]
        {
            validate_archive_root(extraction)?;
            validate_archive_root(publication)?;
            validate_archive_root(&publication.with_file_name("package-backup"))?;
        }
        #[cfg(not(target_os = "macos"))]
        let _ = (extraction, publication);
        Ok(())
    }
}

#[cfg(target_os = "macos")]
fn validate_archive_root(path: &Path) -> Result<()> {
    for ancestor in path.ancestors() {
        let canonical = match ancestor.canonicalize() {
            Ok(canonical) => canonical,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        let suffix = path.strip_prefix(ancestor)?;
        let resolved = if suffix.as_os_str().is_empty() {
            canonical
        } else {
            canonical.join(suffix)
        };
        let prefix_bytes = path.as_os_str().len().max(resolved.as_os_str().len());
        anyhow::ensure!(
            prefix_bytes + 1 + pioneer_app_contract::archive::MAX_ARCHIVE_PATH_BYTES + 1
                <= libc::PATH_MAX as usize,
            "apps.package_root_too_long"
        );
        return Ok(());
    }
    anyhow::bail!("apps.package_root_unavailable")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn os_contract_quota_keeps_its_identity_across_install_errors() {
        let err = anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::QuotaExceeded))
            .context("publishing package");
        #[cfg(feature = "os")]
        {
            assert_eq!(AppStorage::disk_error(&err), Some("apps.disk_quota"));
            assert!(AppStorage::install_should_retry("apps.disk_quota"));
            let id = pioneer_protocol::RequestId::new(pioneer_protocol::generate_id(21)).unwrap();
            for (code, errno) in [
                ("apps.disk_capacity", "ENOSPC"),
                ("apps.disk_quota", "EDQUOT"),
            ] {
                let response = crate::message::packages::plugin_error(&id, code);
                assert_eq!(response.error.message, code);
                let data = response.error.data.unwrap();
                assert_eq!(data["code"], code);
                assert!(data["message"].as_str().unwrap().contains(errno));
            }
            let missing = std::io::Error::other(pioneer_tools::storage::StorageIssue::Unavailable);
            assert_eq!(
                AppStorage::error_code(&missing.into()),
                "apps.disk_capacity_unavailable"
            );
        }
        #[cfg(not(feature = "os"))]
        assert_eq!(AppStorage::disk_error(&err), None);
        assert_eq!(AppStorage::disk_error(&anyhow::anyhow!("EDQUOT")), None);
    }

    #[test]
    fn only_storage_full_errors_map_to_disk_capacity() {
        let error = anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::StorageFull))
            .context("writing an App file");
        assert_eq!(AppStorage::disk_error(&error), Some("apps.disk_capacity"));
        let error = anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        assert_eq!(AppStorage::disk_error(&error), None);
    }
}
