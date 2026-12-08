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
            "apps.disk_capacity" => Some("apps.disk_capacity"),
            "apps.storage_recovering" => Some("apps.storage_recovering"),
            "apps.disk_capacity_unavailable" => Some("apps.disk_capacity_unavailable"),
            _ => None,
        }
    }

    pub(in crate::message) fn install_should_retry(code: &str) -> bool {
        matches!(
            code,
            "apps.install_busy" | "apps.storage_recovering" | "apps.disk_capacity"
        )
    }

    pub(in crate::message) fn disk_error(error: &anyhow::Error) -> Option<&'static str> {
        error
            .chain()
            .any(|cause| {
                cause
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::StorageFull)
                    || matches!(
                        cause.downcast_ref::<pioneer_keystore::KeystoreError>(),
                        Some(pioneer_keystore::KeystoreError::StorageFull)
                    )
            })
            .then_some("apps.disk_capacity")
    }

    pub(in crate::message) fn check_archive_space(directory: &Path, bytes: u64) -> Result<()> {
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
    fn only_storage_full_errors_map_to_disk_capacity() {
        let error = anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::StorageFull))
            .context("writing an App file");
        assert_eq!(AppStorage::disk_error(&error), Some("apps.disk_capacity"));
        let error = anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        assert_eq!(AppStorage::disk_error(&error), None);
    }
}
