//! Portable names and default directory modes for wrapped App TAR archives.
use std::collections::{HashMap, hash_map::Entry};
use unicode_normalization::UnicodeNormalization;

pub const IMPLICIT_DIRECTORY_MODE: u32 = 0o755;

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
            _ => parts.push(part),
        }
    }
    Ok(parts.join("/"))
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
