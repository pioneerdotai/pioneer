use crate::{AppManifest, ManifestError, canonical_package_path as path};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectionKind {
    File,
    Directory,
    FileOrDirectory,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryKind {
    File,
    Directory,
}

#[derive(Debug, Clone)]
pub struct SelectionPlan {
    entries: BTreeMap<String, SelectionKind>,
    excluded: Vec<String>,
}
impl SelectionPlan {
    pub fn from_manifest(manifest: &AppManifest) -> Result<Self, ManifestError> {
        Self::plan(manifest, true)
    }

    /// Authoring inputs exclude the managed runtime and release payloads.
    /// Paths also declared as component inputs remain selected.
    pub fn for_source(manifest: &AppManifest) -> Result<Self, ManifestError> {
        Self::plan(manifest, false)
    }

    fn plan(manifest: &AppManifest, release: bool) -> Result<Self, ManifestError> {
        let mut entries = BTreeMap::from([("app.json".into(), SelectionKind::File)]);
        let mut add = |value: &Value, field: &str, kind| -> Result<(), ManifestError> {
            let p = path(value.as_str().expect("validated path"), field)?;
            if let Some(old) = entries.get(&p) {
                if *old != kind
                    && *old != SelectionKind::FileOrDirectory
                    && kind != SelectionKind::FileOrDirectory
                {
                    return Err(ManifestError::new("conflicting_path_kind", field));
                }
                if kind == SelectionKind::FileOrDirectory {
                    return Ok(());
                }
            }
            entries.insert(p, kind);
            Ok(())
        };
        let m = manifest.document();
        for (value, field) in [
            (m.get("icon"), "icon"),
            (m.get("composerIcon"), "composerIcon"),
            (m["developer"].get("logo"), "developer/logo"),
        ] {
            if let Some(value) = value {
                for theme in ["light", "dark"] {
                    add(
                        &value[theme],
                        &format!("app.json/{field}/{theme}"),
                        SelectionKind::File,
                    )?;
                }
            }
        }
        if let Some(v) = m.get("skills") {
            add(v, "app.json/skills", SelectionKind::Directory)?;
        }
        if let Some(v) = m.get("mcp") {
            add(&v["config"], "app.json/mcp/config", SelectionKind::File)?;
            if let Some(include) = v.get("include").and_then(Value::as_array) {
                for (i, v) in include.iter().enumerate() {
                    add(
                        v,
                        &format!("app.json/mcp/include/{i}"),
                        SelectionKind::FileOrDirectory,
                    )?;
                }
            }
        }
        for (locale, p) in manifest.locales() {
            add(
                &Value::String(p.clone()),
                &format!("app.json/locales/{locale}"),
                SelectionKind::File,
            )?;
        }
        if let Some(runtime) = manifest.runtime().filter(|_| release) {
            add(
                &Value::String(runtime.cwd.clone()),
                "app.json/runtime/cwd",
                SelectionKind::Directory,
            )?;
            for artifact in runtime.artifacts.values() {
                add(
                    &Value::String(artifact.path.clone()),
                    "app.json/runtime/artifacts/path",
                    SelectionKind::Directory,
                )?;
            }
        }
        Ok(Self {
            entries,
            excluded: Vec::new(),
        })
    }
    pub fn entries(&self) -> &BTreeMap<String, SelectionKind> {
        &self.entries
    }
    pub fn from_manifest_for_architecture(
        manifest: &AppManifest,
        architecture: Option<&str>,
    ) -> Result<Self, ManifestError> {
        let mut plan = Self::from_manifest(manifest)?;
        if let Some((runtime, architecture)) = manifest.runtime().zip(architecture) {
            runtime.artifact(architecture)?;
            for (arch, artifact) in &runtime.artifacts {
                if arch != architecture {
                    plan.entries.remove(&artifact.path);
                    plan.excluded.push(artifact.path.clone());
                }
            }
        }
        Ok(plan)
    }

    pub fn validate_required(
        &self,
        entry: impl Fn(&str) -> Option<EntryKind>,
    ) -> Result<(), ManifestError> {
        for (path, kind) in &self.entries {
            if self.excludes(path)
                || !matches!(
                    (kind, entry(path)),
                    (SelectionKind::File, Some(EntryKind::File))
                        | (SelectionKind::Directory, Some(EntryKind::Directory))
                        | (
                            SelectionKind::FileOrDirectory,
                            Some(EntryKind::File | EntryKind::Directory)
                        )
                )
            {
                return Err(ManifestError::new("selected_path_kind", path));
            }
        }
        Ok(())
    }

    fn excludes(&self, path: &str) -> bool {
        self.excluded.iter().any(|excluded| {
            path == excluded
                || path
                    .strip_prefix(excluded)
                    .is_some_and(|tail| tail.starts_with('/'))
        })
    }

    pub fn selects(&self, path: &str, kind: EntryKind) -> bool {
        if self.excludes(path) {
            return false;
        }
        if self.entries.contains_key(path) {
            return true;
        }
        for (index, _) in path.match_indices('/') {
            if self
                .entries
                .get(&path[..index])
                .is_some_and(|kind| *kind != SelectionKind::File)
            {
                return true;
            }
        }
        if kind != EntryKind::Directory {
            return false;
        }
        let prefix = format!("{path}/");
        self.entries
            .range(prefix.clone()..)
            .next()
            .is_some_and(|(selected, _)| selected.starts_with(&prefix))
    }

    pub fn validate_artifacts(
        manifest: &AppManifest,
        architecture: Option<&str>,
        executable: impl Fn(&str) -> bool,
        mut digest: impl FnMut(&str) -> Option<String>,
    ) -> Result<(), ManifestError> {
        if let Some(runtime) = manifest.runtime() {
            runtime.validate_executable(executable, architecture)?;
            for (arch, artifact) in &runtime.artifacts {
                if architecture.is_none_or(|selected| selected == arch)
                    && digest(&artifact.path).as_ref() != Some(&artifact.sha256)
                {
                    return Err(ManifestError::new(
                        "artifact_checksum_mismatch",
                        &artifact.path,
                    ));
                }
            }
        }
        Ok(())
    }
}
