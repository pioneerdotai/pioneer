use crate::{client::Admin, validate};
use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, path::Path};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};

fn now_ms() -> Result<u64> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as u64)
}

fn fingerprint(key: &[u8]) -> [u8; 32] {
    Sha256::digest(key).into()
}

async fn checksum(file: &mut fs::File) -> Result<String> {
    let mut sha = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let size = file.read(&mut buf).await?;
        if size == 0 {
            break;
        }
        sha.update(&buf[..size]);
    }
    Ok(hex::encode(sha.finalize()))
}

struct Record {
    key: Vec<u8>,
    payload: Vec<u8>,
    expiry: u64,
}

async fn record(file: &mut fs::File, prefix: &[u8]) -> Result<Option<Record>> {
    let n = file.read_u32().await? as usize;
    if n == 0 {
        ensure!(
            file.read(&mut [0u8; 1]).await? == 0,
            "trailing KiviDB checkpoint bytes"
        );
        return Ok(None);
    }
    let size = file.read_u32().await? as usize;
    ensure!(
        n <= 64 * 1024 * 1024 && (1..=64 * 1024 * 1024).contains(&size),
        "invalid KiviDB checkpoint entry"
    );
    let expiry = file.read_u64().await?;
    let mut key = vec![0; n];
    file.read_exact(&mut key).await?;
    ensure!(key.starts_with(prefix), "invalid KiviDB namespace");
    let mut payload = vec![0; size];
    file.read_exact(&mut payload).await?;
    Ok(Some(Record {
        key,
        payload,
        expiry,
    }))
}

/// Keep the verified file handle so a replaced path cannot change the restore input.
pub struct VerifiedSnapshot {
    source: String,
    id: String,
    file: fs::File,
}

impl VerifiedSnapshot {
    pub fn for_test(mut self, target: &str) -> Result<Self> {
        validate(target)?;
        ensure!(self.source != target, "invalid clone target");
        self.id = target.to_owned();
        Ok(self)
    }

    pub async fn open(id: &str, path: &Path, expected: &str) -> Result<Self> {
        validate(id)?;
        let mut file = fs::File::open(path).await?;
        ensure!(
            checksum(&mut file).await? == expected,
            "KiviDB checkpoint checksum mismatch"
        );
        file.rewind().await?;
        let mut header = [0; 4];
        file.read_exact(&mut header).await?;
        ensure!(&header == b"PKV1", "invalid KiviDB checkpoint");
        let prefix = format!("app:{id}:");
        while record(&mut file, prefix.as_bytes()).await?.is_some() {}
        file.seek(std::io::SeekFrom::Start(4)).await?;
        Ok(Self {
            source: id.to_owned(),
            id: id.to_owned(),
            file,
        })
    }
}

impl Admin {
    pub async fn clear(&mut self, id: &str) -> Result<()> {
        self.command(&["ACL", "DELUSER", id]).await?;
        self.remove_except(id, &HashSet::new()).await
    }

    async fn remove_except(&mut self, id: &str, keep: &HashSet<[u8; 32]>) -> Result<()> {
        // The ACL is revoked. Repeat if deleting keys changed the scan cursor.
        loop {
            let mut cursor = 0;
            let mut removed = false;
            loop {
                let (next, keys) = self.scan(cursor, &format!("app:{id}")).await?;
                for key in keys {
                    if !keep.is_empty() && keep.contains(&fingerprint(&key)) {
                        continue;
                    }
                    self.binary(&[b"DEL", &key]).await?;
                    removed = true;
                }
                if next == 0 {
                    break;
                }
                cursor = next;
            }
            if !removed {
                return Ok(());
            }
        }
    }

    pub async fn snapshot(&mut self, id: &str, path: &Path) -> Result<String> {
        self.command(&["ACL", "DELUSER", id]).await?;
        let mut out = fs::File::create(path).await?;
        out.write_all(b"PKV1").await?;
        let mut cursor = 0;
        loop {
            let (next, keys) = self.scan(cursor, &format!("app:{id}")).await?;
            for key in keys {
                let Some(payload) = self.binary(&[b"DUMP", &key]).await? else {
                    continue;
                };
                let start = now_ms()?;
                let ttl = String::from_utf8(
                    self.binary(&[b"PTTL", &key])
                        .await?
                        .context("missing ttl")?,
                )?
                .parse::<i64>()?;
                if ttl == -2 {
                    continue;
                }
                let expiry = if ttl < 0 {
                    0
                } else {
                    start.saturating_add(ttl as u64)
                };
                out.write_u32(key.len() as u32).await?;
                out.write_u32(payload.len() as u32).await?;
                out.write_u64(expiry).await?;
                out.write_all(&key).await?;
                out.write_all(&payload).await?;
            }
            if next == 0 {
                break;
            }
            cursor = next;
        }
        out.write_u32(0).await?;
        out.flush().await?;
        out.sync_all().await?;
        checksum(&mut fs::File::open(path).await?).await
    }

    pub async fn restore(&mut self, snapshot: VerifiedSnapshot) -> Result<()> {
        let VerifiedSnapshot {
            source,
            id,
            mut file,
        } = snapshot;
        self.command(&["ACL", "DELUSER", &id]).await?;
        let prefix = format!("app:{source}:");
        let destination = format!("app:{id}:");
        let mut restored = HashSet::new();
        // Keep the checkpoint on failure. Replaying a partial pass replaces the
        // same keys, and no existing keys are deleted until every write succeeded.
        while let Some(Record {
            mut key,
            payload,
            expiry,
        }) = record(&mut file, prefix.as_bytes()).await?
        {
            // Both validated tenant identifiers have the same fixed width.
            key[..prefix.len()].copy_from_slice(destination.as_bytes());
            let now = now_ms()?;
            if expiry != 0 && expiry <= now {
                continue;
            }
            self.binary(&[
                b"RESTORE",
                &key,
                expiry.saturating_sub(now).to_string().as_bytes(),
                &payload,
                b"REPLACE",
            ])
            .await?;
            restored.insert(fingerprint(&key));
        }
        self.remove_except(&id, &restored).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn invalid_snapshot_is_rejected_without_opening_a_server() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("checkpoint");
        let id = "pa_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        for bytes in [
            b"PKV1".as_slice(),
            b"PKV1\0\0\0\0trailing",
            b"PKV1\0\0\0\x01",
        ] {
            fs::write(&path, bytes).await?;
            let hash = hex::encode(Sha256::digest(bytes));
            assert!(VerifiedSnapshot::open(id, &path, &hash).await.is_err());
        }
        fs::write(&path, b"PKV1\0\0\0\0").await?;
        assert!(VerifiedSnapshot::open(id, &path, "wrong").await.is_err());
        Ok(())
    }
}
