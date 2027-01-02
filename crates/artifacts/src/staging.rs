//! Only Gateway instances using this directory participate in its lease.
//! Older uploads, resumable packages and committed blobs live elsewhere.
use std::fs::{self, File, TryLockError};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct ArtifactStaging {
    root: PathBuf,
    _owners: Arc<File>,
}

impl ArtifactStaging {
    pub fn open(runtime_home: &Path) -> io::Result<Self> {
        let artifacts = runtime_home.join("artifacts");
        let root = artifacts.join(".gateway-staging-v1");
        for dir in [&artifacts, &root] {
            match fs::create_dir(dir) {
                Ok(()) => {}
                Err(e)
                    if e.kind() == ErrorKind::AlreadyExists
                        && fs::symlink_metadata(dir)?.is_dir() => {}
                Err(e) => return Err(e),
            }
        }

        let path = root.join(".owners.lock");
        // Never adopt an unmarked directory containing pre-existing files.
        // Two concurrent first starts may race to create the same lease.
        if !path.try_exists()? && fs::read_dir(&root)?.next().is_none() {
            match File::create_new(&path) {
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
        }
        if !fs::symlink_metadata(&path)?.is_file() {
            return Err(io::Error::other("invalid Gateway artifact staging lease"));
        }
        let owners = File::options().read(true).write(true).open(path)?;
        match owners.try_lock() {
            Ok(()) => {
                // No writer exists. Never recurse or follow a directory entry.
                for entry in fs::read_dir(&root)? {
                    let entry = entry?;
                    if entry.file_type()?.is_file()
                        && entry.file_name().to_str().is_some_and(is_staged_file)
                    {
                        fs::remove_file(entry.path())?;
                    }
                }
                owners.unlock()?;
            }
            Err(TryLockError::WouldBlock) => {}
            Err(TryLockError::Error(error)) => return Err(error),
        }
        // No write can start until this shared lease is held. Clones include
        // detached blocking writes that may outlive the originating request.
        owners.lock_shared()?;
        Ok(Self {
            root,
            _owners: Arc::new(owners),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn blob_path(&self) -> PathBuf {
        self.root
            .join(format!("put-{}.part", pioneer_protocol::generate_id(21)))
    }
}

fn is_staged_file(name: &str) -> bool {
    let Some(id) = name
        .strip_prefix("upload-")
        .or_else(|| name.strip_prefix("put-"))
        .and_then(|name| name.strip_suffix(".part"))
    else {
        return false;
    };
    id.len() == 21 && id.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ArtifactBlobInput, ArtifactBlobStore, LocalArtifactBlobStore};

    #[tokio::test]
    async fn artifact_staging_reclaims_only_unowned_files_and_preserves_blobs() {
        let home = tempfile::tempdir().unwrap();
        let staging = ArtifactStaging::open(home.path()).unwrap();
        let store = LocalArtifactBlobStore::new(home.path()).with_staging(staging.clone());
        let stored = store
            .put_bytes("ws", ArtifactBlobInput::Bytes(b"committed".to_vec()))
            .await
            .unwrap();
        let committed = store.blob_path("ws", &stored.storage_key).unwrap();
        let partial = staging.blob_path();
        let upload = staging.root().join("upload-123456789012345678901.part");
        let unknown = staging.root().join("other.part");
        let legacy = home.path().join("artifacts/workspaces/ws/tmp");
        fs::create_dir_all(&legacy).unwrap();
        let legacy = legacy.join("put-123456789012345678901.part");
        for path in [&partial, &upload, &unknown, &legacy] {
            fs::write(path, b"data").unwrap();
        }
        drop(staging);
        // Even a single outstanding clone of the blob store protects the root.
        drop(ArtifactStaging::open(home.path()).unwrap());
        assert!(partial.exists() && upload.exists());
        drop(store);
        for _ in 0..2 {
            drop(ArtifactStaging::open(home.path()).unwrap());
            assert!(!partial.exists() && !upload.exists());
            assert!(unknown.exists() && legacy.exists());
            assert_eq!(fs::read(&committed).unwrap(), b"committed");
        }
    }

    #[test]
    fn artifact_staging_refuses_to_adopt_files_without_a_lease() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().join("artifacts/.gateway-staging-v1");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("upload-123456789012345678901.part");
        fs::write(&path, b"keep").unwrap();
        for _ in 0..2 {
            assert!(ArtifactStaging::open(home.path()).is_err());
            assert!(path.exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn artifact_staging_does_not_follow_links_or_recurse() {
        use std::os::unix::fs::symlink;
        let home = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let victim = outside.path().join("put-123456789012345678901.part");
        fs::write(&victim, b"keep").unwrap();
        let staging = ArtifactStaging::open(home.path()).unwrap();
        let root = staging.root().to_owned();
        let file_link = staging.blob_path();
        let dir_link = staging.blob_path();
        symlink(&victim, &file_link).unwrap();
        symlink(outside.path(), &dir_link).unwrap();
        drop(staging);
        drop(ArtifactStaging::open(home.path()).unwrap());
        assert!(file_link.is_symlink() && dir_link.is_symlink());
        fs::remove_file(root.join(".owners.lock")).unwrap();
        symlink(&victim, root.join(".owners.lock")).unwrap();
        assert!(ArtifactStaging::open(home.path()).is_err());
        fs::rename(&root, root.with_file_name("saved")).unwrap();
        symlink(outside.path(), &root).unwrap();
        assert!(ArtifactStaging::open(home.path()).is_err());
        assert_eq!(fs::read(&victim).unwrap(), b"keep");
    }
}
