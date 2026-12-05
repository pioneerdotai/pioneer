//! Canonical v1 byte encoding for whole trees and selected members.
use ring::digest::{self, Context};

pub struct TreeDigest(Context);

impl Default for TreeDigest {
    fn default() -> Self {
        let mut hash = Context::new(&digest::SHA256);
        hash.update(b"pioneer-plugin-tree-v1\0");
        Self(hash)
    }
}

impl TreeDigest {
    pub fn entry(&mut self, path: &str, kind: u8, mode: Option<u32>) {
        self.0.update(&(path.len() as u64).to_le_bytes());
        self.0.update(path.as_bytes());
        self.0.update(&[kind]);
        if let Some(mode) = mode {
            self.0.update(&mode.to_le_bytes());
        }
    }

    pub fn file_len(&mut self, len: u64) {
        self.0.update(&len.to_le_bytes());
    }

    pub fn file_bytes(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    pub fn finish(self) -> String {
        hex::encode(self.0.finish().as_ref())
    }
}
