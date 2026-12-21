use sha2::{Digest, Sha256};

/// Stable across upgrades and retained installs. Generated internally so no
/// manifest or caller can provide a filesystem path or a physical database name.
pub struct Installation(String);

impl Installation {
    pub fn new(workspace: &str, installation: &str) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"pioneer.apps.v1\0");
        hash.update((workspace.len() as u64).to_be_bytes());
        hash.update(workspace.as_bytes());
        hash.update(installation.as_bytes());
        Self(format!("pa_{}", hex::encode(&hash.finalize()[..16])))
    }
    pub(crate) fn key(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stable_scope_and_component_boundaries() {
        let key = Installation::new("ab", "c");
        assert_eq!(key.key(), Installation::new("ab", "c").key());
        for (workspace, app) in [("a", "bc"), ("other", "c"), ("ab", "other")] {
            assert_ne!(key.key(), Installation::new(workspace, app).key());
        }
        assert_eq!(key.key().len(), 35);
    }
}
