//! Paths interpreted by the release loader and the memory budget they share.
use crate::{ManifestError, canonical_package_path};
use serde_json::Value;
use std::collections::BTreeSet;

pub const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_TOTAL_BYTES: u64 = 256 * 1024 * 1024;

pub fn fits_budget(previous: u64, file: u64) -> bool {
    file <= MAX_FILE_BYTES && previous.saturating_add(file) <= MAX_TOTAL_BYTES
}

pub struct ReleaseMetadata {
    paths: BTreeSet<String>,
    skills_prefix: Option<String>,
}

impl ReleaseMetadata {
    pub fn from_document(document: &Value) -> Result<Self, ManifestError> {
        let mut paths = BTreeSet::from(["app.json".to_owned()]);
        if let Some(locales) = document["locales"].as_object() {
            for path in locales.values().filter_map(Value::as_str) {
                paths.insert(canonical_package_path(path, "app.json/locales")?);
            }
        }
        for reference in [
            &document["icon"],
            &document["composerIcon"],
            &document["developer"]["logo"],
        ] {
            for theme in ["light", "dark"] {
                if let Some(path) = reference[theme].as_str() {
                    paths.insert(canonical_package_path(path, "image")?);
                }
            }
        }
        if let Some(path) = document["mcp"]["config"].as_str() {
            paths.insert(canonical_package_path(path, "app.json/mcp/config")?);
        }
        let skills_prefix = document["skills"]
            .as_str()
            .map(|path| {
                canonical_package_path(path, "app.json/skills").map(|key| format!("{key}/"))
            })
            .transpose()?;
        Ok(Self {
            paths,
            skills_prefix,
        })
    }

    pub fn retains(&self, key: &str) -> bool {
        self.paths.contains(key)
            || self.skills_prefix.as_ref().is_some_and(|prefix| {
                key.strip_prefix(prefix)
                    .and_then(|relative| relative.split_once('/'))
                    .is_some_and(|(_, file)| file == "SKILL.md")
            })
    }

    /// Check actual file sizes before architecture selection or interpretation.
    pub fn validate_sizes<'a>(
        &self,
        files: impl IntoIterator<Item = (&'a str, u64)>,
    ) -> Result<(), &'static str> {
        let mut total = 0;
        for (key, size) in files {
            if self.retains(key) {
                if !fits_budget(total, size) {
                    return Err("package_metadata_limit");
                }
                total += size;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn release_budget_counts_interpreted_files_and_excludes_ordinary_payloads() {
        let metadata = ReleaseMetadata::from_document(&json!({
            "mcp": {"config": "./mcp.json"},
            "skills": "./skills/",
            "icon": {"light": "icon.png", "dark": "icon.png"},
            "locales": {"en": "./en.json"},
        }))
        .unwrap();

        let full = [
            ("mcp.json", MAX_FILE_BYTES),
            ("skills/one/SKILL.md", MAX_FILE_BYTES),
            ("skills/two/SKILL.md", MAX_FILE_BYTES),
            ("skills/three/SKILL.md", MAX_FILE_BYTES),
            ("runtime/payload", MAX_TOTAL_BYTES),
            ("skills/three/resources/SKILL.md", MAX_TOTAL_BYTES),
        ];
        assert!(metadata.validate_sizes(full).is_ok());
        assert_eq!(
            metadata.validate_sizes(full.into_iter().chain([("app.json", 1)])),
            Err("package_metadata_limit")
        );
        assert_eq!(
            metadata.validate_sizes([("mcp.json", MAX_FILE_BYTES + 1)]),
            Err("package_metadata_limit")
        );
    }
}
