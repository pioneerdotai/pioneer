use super::{AppManifest, ManifestError, canonical_package_path as path};
use pioneer_app_contract::{EntryKind, SelectionPlan as ContractPlan};
use pioneer_observability::app_startup::measure;
use pioneer_packages::{Entry, Limits, Snapshot};
use std::{collections::BTreeMap, path::Path};

pub use pioneer_packages::SelectionKind;

#[derive(Debug, Clone)]
pub struct SelectionPlan(ContractPlan);

impl SelectionPlan {
    pub fn from_manifest(manifest: &AppManifest) -> Result<Self, ManifestError> {
        ContractPlan::from_manifest(manifest).map(Self)
    }

    pub fn for_source(manifest: &AppManifest) -> Result<Self, ManifestError> {
        ContractPlan::for_source(manifest).map(Self)
    }

    pub fn entries(&self) -> &BTreeMap<String, SelectionKind> {
        self.0.entries()
    }

    pub fn validate_snapshot(&self, snapshot: &Snapshot) -> Result<(), ManifestError> {
        self.0
            .validate_required(|path| snapshot.entries().get(path).and_then(entry_kind))?;
        for (path, entry) in snapshot.entries() {
            let kind = entry_kind(entry).ok_or_else(|| ManifestError::new("denied_entry", path))?;
            if !self.0.selects(path, kind) {
                return Err(ManifestError::new("unselected_entry", path));
            }
        }
        Ok(())
    }

    pub fn validate_package(snapshot: &Snapshot) -> Result<AppManifest, ManifestError> {
        Self::validate_release(snapshot, None, || false)
    }

    /// Validate the installed guest payload. Excluded variants are not admitted.
    pub fn validate_package_for_architecture(
        snapshot: &Snapshot,
        architecture: &str,
    ) -> Result<AppManifest, ManifestError> {
        Self::validate_for_architecture_cancellable(snapshot, architecture, || false)
    }

    pub(crate) fn validate_for_architecture_cancellable(
        snapshot: &Snapshot,
        architecture: &str,
        cancelled: impl Fn() -> bool,
    ) -> Result<AppManifest, ManifestError> {
        Self::validate_release(snapshot, Some(architecture), cancelled)
    }

    fn validate_release(
        snapshot: &Snapshot,
        architecture: Option<&str>,
        cancelled: impl Fn() -> bool,
    ) -> Result<AppManifest, ManifestError> {
        let manifest = read_manifest(snapshot)?;
        let plan = ContractPlan::from_manifest_for_architecture(&manifest, architecture)?;
        Self(plan).validate_snapshot(snapshot)?;
        manifest.load_localizations(|p| snapshot.file(p))?;
        ContractPlan::validate_artifacts(
            &manifest,
            architecture,
            |key| matches!(snapshot.entries().get(key), Some(Entry::File { mode, .. }) if mode & 0o500 == 0o500),
            |key| {
                measure("app.digest_runtime_artifact", || {
                    snapshot
                        .checked_member_digest_cancellable(key, &cancelled)
                        .ok()
                })
            },
        )?;
        Ok(manifest)
    }

    /// Select only the Gateway guest architecture before publishing a package.
    pub fn select_architecture(
        snapshot: &Snapshot,
        architecture: &str,
    ) -> anyhow::Result<Snapshot> {
        let selected = Self::prune_other_architectures(snapshot, architecture)?;
        Self::validate_package_for_architecture(&selected, architecture)?;
        Ok(selected)
    }

    pub(crate) fn prune_other_architectures(
        snapshot: &Snapshot,
        architecture: &str,
    ) -> anyhow::Result<Snapshot> {
        let manifest = read_manifest(snapshot)?;
        let mut excluded = Vec::new();
        if let Some(runtime) = manifest.runtime() {
            runtime.artifact(architecture)?;
            for (arch, artifact) in &runtime.artifacts {
                if arch != architecture {
                    excluded.push(path(&artifact.path, "app.json/runtime/artifacts/path")?);
                }
            }
        }
        if excluded.is_empty() {
            return Ok(snapshot.clone());
        }
        snapshot.excluding_subtrees(&excluded)
    }

    pub(crate) fn project_registry_release(
        snapshot: Snapshot,
        architecture: &str,
    ) -> anyhow::Result<Snapshot> {
        let manifest = read_manifest(&snapshot)?;
        let plan = ContractPlan::from_manifest_for_architecture(&manifest, Some(architecture))?;
        anyhow::ensure!(
            snapshot
                .entries()
                .values()
                .all(|entry| entry_kind(entry).is_some()),
            "denied_entry"
        );
        Ok(snapshot.retaining_entries(|path, entry| {
            entry_kind(entry).is_some_and(|kind| plan.selects(path, kind))
        }))
    }

    /// Only selected paths and their ancestors are visited. Excluded siblings are never scanned.
    pub fn capture(
        root: &Path,
        limits: Limits,
        cancelled: impl Fn() -> bool,
    ) -> anyhow::Result<(AppManifest, Snapshot)> {
        Self::capture_inputs(root, limits, cancelled, true)
    }

    /// Capture only declared authoring inputs; never read or verify release payloads.
    pub fn capture_source(
        root: &Path,
        limits: Limits,
        cancelled: impl Fn() -> bool,
    ) -> anyhow::Result<(AppManifest, Snapshot)> {
        Self::capture_inputs(root, limits, cancelled, false)
    }

    fn capture_inputs(
        root: &Path,
        limits: Limits,
        cancelled: impl Fn() -> bool,
        release: bool,
    ) -> anyhow::Result<(AppManifest, Snapshot)> {
        let manifest_limits = Limits {
            entry_bytes: limits.entry_bytes.min(1024 * 1024),
            expanded_bytes: limits.expanded_bytes.min(1024 * 1024),
            ..limits
        };
        let first = Snapshot::capture_selected(
            root,
            manifest_limits,
            &BTreeMap::from([("app.json".into(), SelectionKind::File)]),
            &cancelled,
        )?;
        let bytes = first.file("app.json").expect("selected manifest");
        let manifest = AppManifest::parse(bytes)?;
        let plan = if release {
            Self::from_manifest(&manifest)?
        } else {
            Self::for_source(&manifest)?
        };
        let snapshot = Snapshot::capture_selected(root, limits, plan.entries(), &cancelled)?;
        // The manifest used for planning must be byte-for-byte the captured manifest.
        if snapshot.file("app.json") != Some(bytes) {
            anyhow::bail!("source_changed: app.json");
        }
        plan.validate_snapshot(&snapshot)?;
        manifest.load_localizations(|p| snapshot.file(p))?;
        Ok((manifest, snapshot))
    }
}

fn read_manifest(snapshot: &Snapshot) -> Result<AppManifest, ManifestError> {
    AppManifest::parse(
        snapshot
            .file("app.json")
            .ok_or_else(|| ManifestError::new("missing_manifest", "app.json"))?,
    )
}

fn entry_kind(entry: &Entry) -> Option<EntryKind> {
    match entry {
        Entry::Directory { .. } => Some(EntryKind::Directory),
        Entry::File { .. } => Some(EntryKind::File),
        Entry::Denied => None,
    }
}
