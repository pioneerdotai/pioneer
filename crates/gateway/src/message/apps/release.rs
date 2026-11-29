//! Metadata for a validated package directory published by this Gateway.
use pioneer_protocol::PluginMetadata;
use serde::{Deserialize, Serialize};
#[cfg(unix)]
use std::fs::File;
use std::path::Path;

const RECORD: &str = "app-release-v1.json";

#[derive(Serialize, Deserialize)]
pub(in crate::message) struct PublishedRelease {
    fingerprint: String,
    #[cfg(unix)]
    generation: (u64, u64),
    pub metadata: PluginMetadata,
}

impl PublishedRelease {
    pub(in crate::message) fn read(parent: &pioneer_crud::PackageRecord) -> Option<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            let package = Path::new(&parent.package_path);
            let root = package.parent()?;
            let root_metadata = root.symlink_metadata().ok()?;
            let directory = package.symlink_metadata().ok()?;
            if !root_metadata.is_dir()
                || root_metadata.permissions().mode() & 0o077 != 0
                || !directory.is_dir()
            {
                return None;
            }
            let release: Self =
                serde_json::from_reader(File::open(root.join(RECORD)).ok()?).ok()?;
            (release.fingerprint == parent.package_fingerprint
                && release.generation == (directory.dev(), directory.ino()))
                .then_some(release)
        }
        #[cfg(not(unix))]
        {
            let _ = parent;
            None
        }
    }

    pub(in crate::message) fn write(
        package: &Path,
        fingerprint: &str,
        metadata: &PluginMetadata,
    ) -> anyhow::Result<()> {
        #[cfg(unix)]
        {
            use anyhow::Context;
            use std::os::unix::fs::MetadataExt;
            let directory = package.symlink_metadata()?;
            anyhow::ensure!(directory.is_dir(), "apps.invalid_path");
            let release = Self {
                fingerprint: fingerprint.into(),
                generation: (directory.dev(), directory.ino()),
                metadata: metadata.clone(),
            };
            let root = package.parent().context("apps.invalid_path")?;
            let file = File::options()
                .write(true)
                .create_new(true)
                .open(root.join(RECORD))?;
            serde_json::to_writer(&file, &release)?;
            file.sync_all()?;
        }
        #[cfg(not(unix))]
        let _ = (package, fingerprint, metadata);
        Ok(())
    }
}
