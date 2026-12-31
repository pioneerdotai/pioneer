//! Produce the same wrapped tar.gz as a developer upload. No build commands.
use super::{AppStorage, delivery, sha256_file_cancellable};
use anyhow::{Context, Result, ensure};
use pioneer_apps::MAX_UPLOAD_ARCHIVE_BYTES as LIMIT;
use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};
use tokio_util::sync::CancellationToken;

pub(super) fn stage(
    directory: &Path,
    source: Option<PathBuf>,
    expected: Option<(u64, String)>,
    token: &CancellationToken,
) -> Result<(delivery::TemporaryDirectory, (u64, String))> {
    let mut cleanup = delivery::TemporaryDirectory::new()?;
    AppStorage::check_archive_space(directory, expected.as_ref().map_or(1, |e| e.0))?;
    fs::create_dir_all(directory.parent().context("apps.source_unavailable")?)?;
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(directory)?;
    cleanup.remove_on_drop(directory.to_owned());
    let path = directory.join("payload.tar.gz");
    let mut file = fs::File::create_new(&path)?;
    let meta = if let Some(expected) = expected {
        file.sync_all()?;
        expected
    } else {
        let source = source.context("apps.source_unavailable")?;
        prepare(&source, &mut file, directory, token).map_err(|error| {
            if AppStorage::disk_error(&error).is_some() || error.to_string().starts_with("apps.") {
                error
            } else {
                error.context("apps.source_unavailable")
            }
        })?;
        file.sync_all()?;
        let size = file.metadata()?.len();
        ensure!((1..=LIMIT as u64).contains(&size), "apps.package_limit");
        (size, sha256_file_cancellable(&path, token)?)
    };
    Ok((cleanup, meta))
}

#[cfg(not(unix))]
fn prepare(_: &Path, _: &mut fs::File, _: &Path, _: &CancellationToken) -> Result<()> {
    anyhow::bail!("apps.local_unavailable")
}

#[cfg(unix)]
fn prepare(
    source: &Path,
    file: &mut fs::File,
    directory: &Path,
    token: &CancellationToken,
) -> Result<()> {
    use std::io::Read;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let source_file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(source)?;
    let meta = source_file.metadata()?;
    if meta.is_file() {
        ensure!(meta.nlink() == 1, "apps.source_unavailable");
        ensure!(
            (1..=LIMIT as u64).contains(&meta.len()),
            "apps.package_limit"
        );
        AppStorage::check_archive_space(directory, meta.len())?;
        let mut reader = delivery::preparation_reader(source_file, token).take(meta.len() + 1);
        ensure!(
            io::copy(&mut reader, file)? == meta.len(),
            "apps.source_unavailable"
        );
        return Ok(());
    }
    ensure!(
        meta.is_dir()
            && !directory
                .canonicalize()?
                .starts_with(source.canonicalize()?),
        "apps.source_unavailable"
    );
    let writer = Limited {
        file,
        left: LIMIT,
        directory,
        checked: 0,
    };
    let gzip = flate2::write::GzEncoder::new(writer, flate2::Compression::fast());
    let mut tar = tar::Builder::new(gzip);
    let limits = pioneer_apps::PACKAGE_LIMITS;
    let mut total = 0;
    let mut count = 1;
    let mut pending = vec![String::new()];
    while let Some(name) = pending.pop() {
        delivery::check_preparation(token)?;
        let mut entry = if name.is_empty() {
            source_file.try_clone()?
        } else {
            super::sources::open_file(&source_file, &name)?
        };
        let meta = entry.metadata()?;
        let key = if name.is_empty() {
            "app".to_string()
        } else {
            format!("app/{name}")
        };
        ensure!(
            pioneer_app_contract::archive::normalize_path(key.as_bytes()).as_deref()
                == Ok(key.as_str()),
            "apps.source_unavailable"
        );
        let mut header = tar::Header::new_gnu();
        header.set_mode(meta.mode() & 0o777);
        if meta.is_dir() {
            header.set_entry_type(tar::EntryType::Directory);
            header.set_size(0);
            tar.append_data(&mut header, &key, io::empty())?;
            let start = pending.len();
            for child in fs::read_dir(source.join(&name))? {
                delivery::check_preparation(token)?;
                count += 1;
                ensure!(count <= limits.entries, "apps.package_limit");
                let part = child?
                    .file_name()
                    .into_string()
                    .map_err(|_| anyhow::anyhow!("apps.source_unavailable"))?;
                let lower = part.to_ascii_lowercase();
                ensure!(
                    !matches!(
                        lower.as_str(),
                        ".git" | ".hg" | ".svn" | ".env" | ".ssh" | ".aws" | ".npmrc"
                    ) && !lower.starts_with(".env.")
                        && !pioneer_apps::project::dev_private_component(&lower),
                    "apps.source_unavailable"
                );
                let child = if name.is_empty() {
                    part
                } else {
                    format!("{name}/{part}")
                };
                ensure!(
                    child.split('/').count() <= limits.depth,
                    "apps.package_limit"
                );
                pending.push(child);
            }
            pending[start..].sort_unstable_by(|a, b| b.cmp(a));
        } else {
            ensure!(
                meta.is_file() && meta.nlink() == 1,
                "apps.source_unavailable"
            );
            ensure!(
                meta.len() <= limits.entry_bytes as u64
                    && meta.len() <= limits.expanded_bytes as u64 - total,
                "apps.package_limit"
            );
            total += meta.len();
            header.set_size(meta.len());
            header.set_entry_type(tar::EntryType::Regular);
            {
                let mut reader = delivery::preparation_reader(&mut entry, token).take(meta.len());
                tar.append_data(&mut header, &key, &mut reader)?;
                ensure!(reader.limit() == 0, "apps.source_unavailable");
            }
            let after = entry.metadata()?;
            ensure!(
                after.modified()? == meta.modified()? && after.len() == meta.len(),
                "apps.source_unavailable"
            );
        }
    }
    tar.into_inner()?.finish()?;
    Ok(())
}

#[cfg(unix)]
struct Limited<'a> {
    file: &'a mut fs::File,
    left: usize,
    directory: &'a Path,
    checked: usize,
}
#[cfg(unix)]
impl Write for Limited<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.left {
            return Err(io::Error::other("apps.package_limit"));
        }
        // A directory has no known compressed size. Check as it grows.
        if self.checked < bytes.len() {
            self.checked = fs4::available_space(self.directory)?
                .min(bytes.len().max(1024 * 1024) as u64) as usize;
            if self.checked < bytes.len() {
                return Err(io::Error::from(io::ErrorKind::StorageFull));
            }
        }
        let written = self.file.write(bytes)?;
        self.checked -= written;
        self.left -= written;
        Ok(written)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    #[tokio::test]
    async fn staging_freezes_release_modes_and_never_follows_links() -> Result<()> {
        use std::io::Read;
        use std::os::unix::fs::{PermissionsExt, symlink};
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("source");
        fs::create_dir(&root)?;
        let executable = root.join("run");
        fs::write(&executable, b"original")?;
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o755))?;
        let token = CancellationToken::new();
        let out = tmp.path().join("stage");
        let (_cleanup, (size, digest)) = stage(&out, Some(root.clone()), None, &token)?;
        fs::write(&executable, b"changed")?;
        let path = out.join("payload.tar.gz");
        assert_eq!(fs::metadata(&path)?.len(), size);
        assert_eq!(sha256_file_cancellable(&path, &token)?, digest);
        let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(fs::File::open(&path)?));
        let mut entry = archive.entries()?.nth(1).unwrap()?;
        assert_eq!(entry.path()?.as_ref(), Path::new("app/run"));
        assert_eq!(entry.header().mode()? & 0o111, 0o111);
        let mut data = String::new();
        entry.read_to_string(&mut data)?;
        assert_eq!(data, "original");
        let (_copy, meta) = stage(&tmp.path().join("copy"), Some(path), None, &token)?;
        assert_eq!(meta, (size, digest));
        for name in [
            "credential.json",
            "dev-credentials.json",
            ".dev-bootstrap-123",
            ".pioneer-data",
        ] {
            fs::write(root.join(name), b"private")?;
            assert!(
                stage(
                    &tmp.path().join(format!("reject-{name}")),
                    Some(root.clone()),
                    None,
                    &token
                )
                .is_err()
            );
            fs::remove_file(root.join(name))?;
        }
        symlink(&executable, root.join("alias"))?;
        assert!(stage(&tmp.path().join("link"), Some(root.clone()), None, &token).is_err());
        fs::remove_file(root.join("alias"))?;
        fs::hard_link(&executable, root.join("hard"))?;
        assert!(stage(&tmp.path().join("hard"), Some(root.clone()), None, &token).is_err());
        token.cancel();
        assert!(stage(&tmp.path().join("cancel"), Some(root), None, &token).is_err());
        Ok(())
    }
}
