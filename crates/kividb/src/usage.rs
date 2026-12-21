use crate::client::Admin;
use anyhow::Result;
use sha2::{Digest, Sha256};
impl Admin {
    pub async fn usage(&mut self, id: &str) -> Result<i64> {
        let mut cursor = 0;
        let mut bytes = 0i64;
        let mut seen = std::collections::HashSet::new();
        loop {
            let (next, mut keys) = self.scan(cursor, &format!("app:{id}")).await?;
            keys.retain(|key| seen.insert(Sha256::digest(key)));
            for batch in keys.chunks(128) {
                bytes = bytes.saturating_add(self.memory_usage(batch).await?);
            }
            if next == 0 {
                return Ok(bytes);
            }
            cursor = next;
        }
    }
}
