//! Portable names and default directory modes for wrapped App TAR archives.
use std::collections::{HashMap, hash_map::Entry};
use unicode_normalization::UnicodeNormalization;

pub const IMPLICIT_DIRECTORY_MODE: u32 = 0o755;
// Gateway must be able to materialize every component, including the wrapper,
// on filesystems with a 255-byte name limit.
const MAX_COMPONENT_BYTES: usize = 255;

/// Normalize TAR's slash-separated names before passing them to a host filesystem.
pub fn normalize_path(path: &[u8]) -> Result<String, &'static str> {
    let path = std::str::from_utf8(path).map_err(|_| "app archive path must be UTF-8")?;
    if path.starts_with('/') || path.contains(['\\', ':', '\0']) {
        return Err("app archive contains an invalid entry path");
    }
    let mut parts = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => return Err("app archive contains an invalid entry path"),
            _ if part.len() > MAX_COMPONENT_BYTES => {
                return Err("app archive path component exceeds 255 UTF-8 bytes");
            }
            _ => parts.push(part),
        }
    }
    Ok(parts.join("/"))
}

/// The package owner must be able to enumerate/traverse directories and
/// read files during full-tree capture and after publication.
pub fn validate_mode(kind: crate::EntryKind, mode: u32) -> Result<(), &'static str> {
    let required = match kind {
        crate::EntryKind::Directory => 0o500,
        crate::EntryKind::File => 0o400,
    };
    if mode & required != required {
        return Err("app archive entry lacks required owner access");
    }
    Ok(())
}

#[derive(Default)]
pub struct ArchivePaths(HashMap<String, String>);

impl ArchivePaths {
    /// Include inferred parents, so Foo/a and foo/b collide even if neither
    /// spelling of the parent has an explicit TAR header.
    pub fn record(&mut self, path: &str, limit: usize) -> Result<(), &'static str> {
        let mut path = path;
        while !path.is_empty() {
            let folded: String = path
                .nfd()
                .flat_map(char::to_lowercase)
                .flat_map(char::to_uppercase)
                .nfd()
                .collect();
            match self.0.entry(folded) {
                Entry::Occupied(entry) if entry.get() == path => break,
                Entry::Occupied(_) => return Err("app archive contains case-equivalent paths"),
                Entry::Vacant(entry) => {
                    entry.insert(path.to_owned());
                    if self.0.len() > limit {
                        return Err("app archive path count exceeds the package limit");
                    }
                }
            }
            path = path.rsplit_once('/').map_or("", |(parent, _)| parent);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archived_owner_can_read_files_and_walk_directories() {
        use crate::EntryKind::{Directory, File};
        assert!(validate_mode(Directory, 0o500).is_ok());
        assert!(validate_mode(Directory, 0o400).is_err());
        assert!(validate_mode(Directory, 0o100).is_err());
        assert!(validate_mode(File, 0o400).is_ok());
        assert!(validate_mode(File, 0o004).is_err());
    }

    #[test]
    fn component_limit_includes_wrapper_and_counts_utf8_bytes() {
        let longest = format!("{}x", "é".repeat(127));
        let too_long = "é".repeat(128);
        let valid = format!("{longest}/{longest}/app.json");
        assert_eq!(normalize_path(valid.as_bytes()).unwrap(), valid);

        for invalid in [
            format!("{too_long}/app.json"),
            format!("package/reports/{too_long}/unused.txt"),
        ] {
            assert_eq!(
                normalize_path(invalid.as_bytes()),
                Err("app archive path component exceeds 255 UTF-8 bytes")
            );
        }
    }
}
