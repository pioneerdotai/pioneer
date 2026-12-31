//! Source trees are independent of release selection and App manifests.
use anyhow::{Result, ensure};
use std::collections::BTreeSet;

pub const MAX_FILES: usize = 100_000;
pub const MAX_FILE_BYTES: usize = 1024 * 1024 * 1024;
pub const MAX_PATH: usize = 512;

/// Gateway development state must stay out of both history and releases.
pub fn dev_private_component(part: &str) -> bool {
    let name = part.to_ascii_lowercase();
    matches!(
        name.as_str(),
        "credential.json" | "dev-credentials.json" | ".pioneer-data"
    ) || name.starts_with(".dev-bootstrap-")
}

/// Project history only contains explicitly selected, portable regular files.
/// Never traverse a working directory to infer the user's selection.
pub fn validate_path(path: &str) -> Result<()> {
    ensure!(
        !path.is_empty()
            && path.len() <= MAX_PATH
            && !path.contains(['\\', ':'])
            && !path.chars().any(char::is_control)
            && path.split('/').count() <= 64,
        "apps.invalid_path"
    );
    for part in path.split('/') {
        ensure!(
            !part.is_empty() && !part.ends_with(['.', ' ']) && part.len() <= 255,
            "apps.invalid_path"
        );
        let lower = part.to_ascii_lowercase();
        let stem = lower.split('.').next().unwrap();
        ensure!(
            !matches!(stem, "nul" | "aux" | "con" | "prn")
                && !(stem.len() == 4
                    && (stem.starts_with("com") || stem.starts_with("lpt"))
                    && stem.as_bytes()[3].is_ascii_digit()),
            "apps.invalid_path"
        );
        ensure!(
            !dev_private_component(part)
                && !matches!(
                    lower.as_str(),
                    ".git"
                        | ".ssh"
                        | ".aws"
                        | ".gnupg"
                        | ".netrc"
                        | ".npmrc"
                        | ".pypirc"
                        | ".env"
                        | ".pgpass"
                        | "id_rsa"
                        | "id_ed25519"
                        | "credentials.json"
                        | "secrets.json"
                        | ".pioneer"
                )
                && (!lower.starts_with(".env.")
                    || matches!(
                        lower.as_str(),
                        ".env.example" | ".env.sample" | ".env.template"
                    ))
                && ![
                    ".key",
                    ".p12",
                    ".pfx",
                    ".sqlite",
                    ".sqlite3",
                    ".db",
                    ".db-wal",
                    ".sqlite-wal",
                    ".sqlite3-wal"
                ]
                .iter()
                .any(|suffix| lower.ends_with(suffix)),
            "apps.private_file"
        );
    }
    Ok(())
}

pub fn validate_paths<'a>(paths: impl IntoIterator<Item = &'a str>) -> Result<()> {
    let mut names = BTreeSet::new();
    for path in paths {
        validate_path(path)?;
        ensure!(names.insert(path.to_lowercase()), "apps.invalid_path");
        ensure!(names.len() <= MAX_FILES, "apps.project_limit");
    }
    for name in &names {
        for (i, _) in name.match_indices('/') {
            ensure!(!names.contains(&name[..i]), "apps.invalid_path");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arbitrary_sources_without_manifest() {
        assert!(validate_paths(["tools/build", "src/日本語"]).is_ok());
        assert!(validate_paths(["tools/build", "TOOLS"]).is_err());
        assert!(validate_paths(["main", "Main"]).is_err());
    }

    #[test]
    fn rejects_escapes_and_private_state() {
        for name in [
            "",
            "../x",
            "a/./b",
            "/tmp/file",
            "a//b",
            "C:\\data",
            "x/.Git/config",
            "env/.env.local",
            "app/Credential.json",
            "dev-credentials.json",
            "sub/.pioneer-data/state",
            ".dev-bootstrap-xyz",
            "a.sqlite",
            "id_ed25519",
            "file:stream",
            "aux.txt",
        ] {
            assert!(validate_path(name).is_err(), "{name}");
        }
        assert!(validate_path(".env.example").is_ok());
    }
}
