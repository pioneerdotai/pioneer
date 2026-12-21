use anyhow::{Context, Result, ensure};
use pioneer_app_contract::resources::Resources;
use serde::{Deserialize, Serialize};
use std::path::Path;
use tokio::{fs, io::AsyncWriteExt};

/// Includes resources omitted by a later release. The pending flag is durable
/// before CREATE DATABASE, and cleared before a lease may be issued.
#[derive(Clone, Copy, Default, Deserialize, Serialize, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Inventory {
    pub postgres: bool,
    pub kividb: bool,
    #[serde(default)]
    pub provisioning: bool,
}

impl Inventory {
    pub async fn read(dir: &Path) -> Result<Option<Self>> {
        let bytes = match fs::read(dir.join("inventory.json")).await {
            Ok(raw) => raw,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        Ok(Some(serde_json::from_slice(&bytes)?))
    }

    pub async fn save(&self, dir: &Path) -> Result<()> {
        publish(&dir.join("inventory.json"), self).await
    }

    pub fn require(&self, request: &Resources) -> Result<()> {
        ensure!(
            !self.provisioning
                && (self.postgres || request.postgres.is_none())
                && (self.kividb || request.kividb.is_none()),
            "apps.resources_not_prepared"
        );
        Ok(())
    }

    pub fn include(&mut self, request: &Resources) {
        if request.postgres.is_some() && !self.postgres {
            self.postgres = true;
            self.provisioning = true;
        }
        self.kividb |= request.kividb.is_some();
    }
}

pub(crate) async fn publish(path: &Path, value: &impl Serialize) -> Result<()> {
    let dir = path.parent().context("missing resource directory")?;
    fs::create_dir_all(dir).await?;
    let (file, name) = tempfile::NamedTempFile::new_in(dir)?.into_parts();
    let mut out = fs::File::from_std(file);
    out.write_all(&serde_json::to_vec(value)?).await?;
    out.flush().await?;
    out.sync_all().await?;
    drop(out);
    name.persist(path)?;
    #[cfg(unix)]
    fs::File::open(dir).await?.sync_all().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn provisioning_is_retryable_but_never_grants_access() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        let request: Resources = serde_json::from_str(r#"{"postgres":{}}"#)?;
        let mut state = Inventory::default();
        assert_eq!(Inventory::read(root).await?, None);
        state.include(&request);
        state.save(root).await?;
        let mut retry = Inventory::read(root).await?.unwrap();
        retry.include(&request);
        assert!(retry.require(&request).is_err());
        retry.provisioning = false;
        retry.include(&Resources::default());
        retry.require(&request)?;
        assert!(!retry.provisioning);
        Ok(())
    }
}
