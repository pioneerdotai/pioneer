//! One private bare repository per project. Only Git object IDs cross into CRUD.
//! External checkouts are read-only and local drafts have no access to Git metadata.
use anyhow::{Context, Result, ensure};
use gix::{
    ObjectId, Repository,
    bstr::ByteSlice,
    objs::{Kind, tree::EntryKind},
};
use pioneer_apps::project::{MAX_FILE_BYTES, MAX_FILES, validate_path, validate_paths};
use pioneer_entity::{app_project::Model as Project, app_project_copy::Model as CopyRow};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Seek, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

pub(super) fn hash(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

pub(super) fn oid(hex: &str) -> Result<ObjectId> {
    ObjectId::from_hex(hex.as_bytes()).context("apps.source_corrupt")
}

fn open(path: &Path) -> Result<Repository> {
    let parent = path.parent().context("apps.invalid_path")?;
    ensure!(
        !parent.symlink_metadata()?.is_symlink() && !path.symlink_metadata()?.is_symlink(),
        "apps.invalid_path"
    );
    let repo = gix::open_opts(
        path,
        gix::open::Options::isolated()
            .open_path_as_is(true)
            .config_overrides([
                "user.name=Pioneer",
                "user.email=apps@pioneer.local",
                "core.logAllRefUpdates=false",
            ]),
    )?;
    ensure!(repo.is_bare(), "apps.source_corrupt");
    Ok(repo)
}

fn init(path: &Path) -> Result<()> {
    let parent = path.parent().context("apps.invalid_path")?;
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.recursive(true).create(parent)?;
    ensure!(
        !parent.symlink_metadata()?.is_symlink(),
        "apps.invalid_path"
    );
    if !path.try_exists()? {
        let temp = tempfile::Builder::new()
            .prefix(".project-")
            .tempdir_in(parent)?;
        drop(gix::ThreadSafeRepository::init_opts(
            temp.path(),
            gix::create::Kind::Bare,
            Default::default(),
            gix::open::Options::isolated(),
        )?);
        if let Err(e) = fs::rename(temp.path(), path)
            && !path.try_exists()?
        {
            return Err(e.into());
        }
    }
    open(path)?;
    Ok(())
}

// Keep the writer lease in the blocking worker too, even if its caller is cancelled.
// A pending ref protects objects across the filesystem / SQL commit boundary.
const PENDING: &str = "refs/pioneer/pending";
const DRAFTS: &str = "refs/pioneer/drafts/";

#[derive(Clone)]
pub(super) struct Store {
    path: PathBuf,
    lease: Option<Arc<fs::File>>,
}

impl Store {
    pub(super) fn new(root: &Path, project: &str) -> Self {
        Self {
            path: root.join(format!("{}.git", hash(project.as_bytes()))),
            lease: None,
        }
    }

    pub(super) async fn initialize(&self) -> Result<()> {
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || init(&path)).await?
    }

    pub(super) async fn lock(&mut self) -> Result<()> {
        let path = self.path.clone();
        let file = tokio::task::spawn_blocking(move || -> Result<_> {
            open(&path).context("apps.source_unavailable")?;
            let file = fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(path.join("pioneer.writer"))?;
            file.try_lock().context("apps.project_busy")?;
            Ok(file)
        })
        .await??;
        self.lease = Some(Arc::new(file));
        Ok(())
    }

    pub(super) async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Repository) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let _lease = store.lease;
            let repo = open(&store.path).context("apps.source_unavailable")?;
            work(&repo)
        })
        .await?
    }

    pub(super) async fn pending(&self) -> Result<bool> {
        self.run(|repo| Ok(repo.try_find_reference(PENDING)?.is_some()))
            .await
    }

    pub(super) async fn reconcile(&self, head: Option<String>, copies: Vec<CopyRow>) -> Result<()> {
        self.run(move |repo| {
            if let Some(hex) = head {
                let branch = repo.head_name()?.context("apps.source_corrupt")?;
                pin(repo, std::str::from_utf8(branch.as_bstr())?, oid(&hex)?)?;
            }
            for copy in &copies {
                pin(repo, &format!("{DRAFTS}{}", copy.id), oid(&copy.tree_oid)?)?;
            }
            for reference in repo.references()?.all()? {
                let reference = reference?;
                if let Some(id) = reference.name().as_bstr().strip_prefix(DRAFTS.as_bytes())
                    && !copies.iter().any(|c| c.id.as_bytes() == id)
                {
                    reference.delete()?;
                }
            }
            // Last write. If interrupted, the next writer repeats reconciliation.
            if let Some(reference) = repo.try_find_reference(PENDING)? {
                reference.delete()?;
            }
            Ok(())
        })
        .await
    }
}

fn pin(repo: &Repository, name: &str, target: ObjectId) -> Result<()> {
    if repo
        .try_find_reference(name)?
        .and_then(|r| r.try_id())
        .is_some_and(|id| id.detach() == target)
    {
        return Ok(());
    }
    ensure!(repo.has_object(target), "apps.source_corrupt");
    repo.reference(
        name,
        target,
        gix::refs::transaction::PreviousValue::Any,
        "Pioneer Apps",
    )?;
    Ok(())
}

// A release based on an older revision is not necessarily an ancestor of
// HEAD. Pin its commit before publishing the source revision in PostgreSQL.
pub(super) fn pin_release_revision(
    repo: &Repository,
    revision: &str,
    commit: ObjectId,
) -> Result<()> {
    pin(repo, &format!("refs/pioneer/revisions/{revision}"), commit)
}

pub(super) fn stage(repo: &Repository, target: ObjectId) -> Result<String> {
    pin(repo, PENDING, target)?;
    Ok(target.to_string())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Entry {
    pub(super) executable: bool,
    pub(super) oid: ObjectId,
}
impl Entry {
    fn kind(self) -> EntryKind {
        if self.executable {
            EntryKind::BlobExecutable
        } else {
            EntryKind::Blob
        }
    }
}
pub(super) type Tree = BTreeMap<String, Entry>;

pub(super) fn entries(repo: &Repository, id: ObjectId) -> Result<Tree> {
    let mut result = Tree::new();
    let mut pending = vec![(String::new(), id)];
    while let Some((prefix, subtree)) = pending.pop() {
        for item in repo.find_tree(subtree)?.iter() {
            let item = item?;
            let name = std::str::from_utf8(item.filename())?;
            ensure!(!name.contains('/'), "apps.source_corrupt");
            let path = format!("{prefix}{name}");
            validate_path(&path)?;
            let oid = item.object_id();
            match item.kind() {
                EntryKind::Tree => pending.push((format!("{path}/"), oid)),
                EntryKind::Blob | EntryKind::BlobExecutable => {
                    let executable = item.kind() == EntryKind::BlobExecutable;
                    ensure!(
                        result.insert(path, Entry { oid, executable }).is_none(),
                        "apps.source_corrupt"
                    );
                }
                _ => anyhow::bail!("apps.source_corrupt"),
            }
            ensure!(
                result.len() + pending.len() <= MAX_FILES,
                "apps.project_limit"
            );
        }
    }
    validate_paths(result.keys().map(String::as_str))?;
    Ok(result)
}

pub(super) fn write_tree(repo: &Repository, tree: &Tree) -> Result<ObjectId> {
    validate_paths(tree.keys().map(String::as_str))?;
    if tree.is_empty() {
        return Ok(repo.write_object(&gix::objs::Tree::default())?.detach());
    }
    let mut editor = repo.empty_tree().edit()?;
    for (path, entry) in tree {
        editor.upsert(path.as_str(), entry.kind(), entry.oid)?;
    }
    Ok(editor.write()?.detach())
}

pub(super) fn commit(
    repo: &Repository,
    tree: ObjectId,
    parent: Option<ObjectId>,
    message: &str,
) -> Result<ObjectId> {
    if let Some(id) = parent {
        repo.find_commit(id)?;
    }
    let signature = gix::actor::Signature {
        name: "Pioneer".into(),
        email: "apps@pioneer.local".into(),
        time: gix::date::Time::now_utc(),
    };
    let object = gix::objs::Commit {
        tree,
        parents: parent.into_iter().collect(),
        message: message.into(),
        author: signature.clone(),
        committer: signature,
        encoding: None,
        extra_headers: Default::default(),
    };
    Ok(repo.write_object(&object)?.detach())
}

const PRIVATE_KEY: &[u8] = b"PRIVATE KEY-----";
fn validate_content(bytes: &[u8], first: bool) -> Result<()> {
    ensure!(
        !(first && bytes.starts_with(b"SQLite format 3\0")) && bytes.find(PRIVATE_KEY).is_none(),
        "apps.private_file"
    );
    Ok(())
}

pub(super) fn edit(
    repo: &Repository,
    base: ObjectId,
    path: &str,
    bytes: Option<Vec<u8>>,
    mode: Option<bool>,
) -> Result<ObjectId> {
    validate_path(path)?;
    let tree = repo.find_tree(base)?;
    let previous = tree.lookup_entry_by_path(path)?.map(|e| e.mode().kind());
    ensure!(
        matches!(
            previous,
            None | Some(EntryKind::Blob | EntryKind::BlobExecutable)
        ),
        "apps.invalid_path"
    );
    let mut editor = tree.edit()?;
    if let Some(bytes) = bytes {
        ensure!(bytes.len() <= MAX_FILE_BYTES, "apps.project_limit");
        validate_content(&bytes, true)?;
        // Replacing a file only touches its parent trees. New paths also need
        // the project's cross-platform collision and count checks.
        if previous.is_none() {
            let existing = entries(repo, base)?;
            validate_paths(
                existing
                    .keys()
                    .map(String::as_str)
                    .chain(std::iter::once(path)),
            )?;
        }
        let executable = mode.unwrap_or(previous == Some(EntryKind::BlobExecutable));
        let oid = repo.write_blob(bytes)?.detach();
        editor.upsert(path, Entry { oid, executable }.kind(), oid)?;
    } else {
        ensure!(previous.is_some(), "apps.invalid_path");
        editor.remove_leaf(path)?;
    }
    Ok(editor.write()?.detach())
}

// Hash and inspect the file in bounded chunks. Re-read only new blobs, streaming
// them directly to the object database. A racing edit cannot publish a different ID.
pub(super) fn file_oid(
    repo: &Repository,
    mut file: fs::File,
    len: u64,
    store: bool,
) -> Result<ObjectId> {
    use gix::objs::Write as _;
    let mut hasher = gix::hash::hasher(repo.object_hash());
    hasher.update(&gix::objs::encode::loose_header(Kind::Blob, len));
    let mut buf = vec![0u8; 64 * 1024];
    let mut overlap = 0;
    let mut remaining = len;
    while remaining > 0 {
        let end = buf.len().min(overlap + remaining as usize);
        file.read_exact(&mut buf[overlap..end])?;
        validate_content(&buf[..end], remaining == len)?;
        hasher.update(&buf[overlap..end]);
        remaining -= (end - overlap) as u64;
        overlap = end.min(PRIVATE_KEY.len() - 1);
        buf.copy_within(end - overlap..end, 0);
    }
    ensure!(file.metadata()?.len() == len, "apps.source_changed");
    let id = hasher.try_finalize()?;
    if store && !repo.has_object(id) {
        if len >= 1024 * 1024 {
            super::super::storage::AppStorage::check_archive_space(repo.git_dir(), len)?;
        }
        file.rewind()?;
        let written = repo
            .objects
            .write_stream(Kind::Blob, len, &mut file.take(len))?;
        ensure!(written == id, "apps.source_changed");
    }
    Ok(id)
}

pub(super) fn source_root(p: &Project) -> Result<PathBuf> {
    let root = PathBuf::from(p.source_path.as_deref().context("apps.not_external")?);
    ensure!(
        root.is_absolute() && root.is_dir() && root.canonicalize().ok().as_ref() == Some(&root),
        "apps.source_unavailable"
    );
    if let Some(path) = &p.subdirectory {
        validate_path(path)?;
        let sub = root.join(path);
        ensure!(
            sub.is_dir() && sub.canonicalize().ok().as_ref() == Some(&sub),
            "apps.source_unavailable"
        );
        Ok(sub)
    } else {
        Ok(root)
    }
}

#[cfg(unix)]
pub(super) fn open_file(root: &fs::File, name: &str) -> Result<fs::File> {
    use std::os::fd::{AsRawFd, FromRawFd};
    let mut dir = root.try_clone()?;
    let mut parts = name.split('/').peekable();
    while let Some(part) = parts.next() {
        let part = std::ffi::CString::new(part)?;
        let flags = libc::O_RDONLY
            | libc::O_NOFOLLOW
            | libc::O_CLOEXEC
            | libc::O_NONBLOCK
            | if parts.peek().is_some() {
                libc::O_DIRECTORY
            } else {
                0
            };
        // SAFETY: dir and the terminated component live through openat. Each
        // successful call transfers one fresh descriptor to the returned File.
        let fd = unsafe { libc::openat(dir.as_raw_fd(), part.as_ptr(), flags) };
        ensure!(fd >= 0, "apps.source_unavailable");
        dir = unsafe { fs::File::from_raw_fd(fd) };
    }
    Ok(dir)
}

pub(super) fn capture(
    repo: &Repository,
    root: &Path,
    files: &[String],
    store: bool,
) -> Result<Tree> {
    ensure!(
        !files.is_empty() && files.len() <= MAX_FILES,
        "apps.selection_required"
    );
    #[cfg(unix)]
    let dir = {
        use std::os::unix::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(root)
            .context("apps.source_unavailable")?
    };
    validate_paths(files.iter().map(String::as_str))?;
    let mut tree = Tree::new();
    for path in files {
        validate_path(path)?;
        #[cfg(unix)]
        let file = open_file(&dir, path)?;
        #[cfg(not(unix))]
        let file = {
            let full = root.join(path);
            ensure!(full.canonicalize()? == full, "apps.invalid_path");
            fs::File::open(full)?
        };
        let info = file.metadata()?;
        ensure!(
            info.is_file() && info.len() <= MAX_FILE_BYTES as u64,
            "apps.project_limit"
        );
        #[cfg(unix)]
        let executable = {
            use std::os::unix::fs::MetadataExt;
            ensure!(info.nlink() == 1, "apps.invalid_path");
            info.mode() & 0o111 != 0
        };
        #[cfg(not(unix))]
        let executable = false;
        let oid = file_oid(repo, file, info.len(), store)?;
        tree.insert(path.clone(), Entry { executable, oid });
    }
    Ok(tree)
}

/// Only compare bodies for the original selection. Extra paths count as
/// changes without opening their contents or exposing unselected names.
pub(super) fn dirty(repo: &Repository, root: &Path, tree: &Tree) -> Result<bool> {
    ensure!(
        root.is_dir() && !root.symlink_metadata()?.is_symlink(),
        "apps.source_unavailable"
    );
    let mut pending = vec![root.to_path_buf()];
    let mut count = 0;
    let mut entries = 0;
    while let Some(dir) = pending.pop() {
        for item in fs::read_dir(&dir)? {
            let item = item?;
            entries += 1;
            if entries > MAX_FILES * 2 {
                return Ok(true);
            }
            let path = item.path();
            let kind = item.file_type()?;
            if kind.is_dir() {
                pending.push(path);
                continue;
            }
            if !kind.is_file() {
                return Ok(true);
            }
            let Some(name) = path.strip_prefix(root)?.to_str() else {
                return Ok(true);
            };
            if !tree.contains_key(name) {
                return Ok(true);
            }
            count += 1;
        }
    }
    if count != tree.len() {
        return Ok(true);
    }
    let names = tree.keys().cloned().collect::<Vec<_>>();
    Ok(capture(repo, root, &names, false)? != *tree)
}

struct PendingDirectory(PathBuf);
impl Drop for PendingDirectory {
    fn drop(&mut self) {
        let _ = remove(&self.0);
    }
}

// A blocking filesystem operation may finish after its async caller is
// cancelled. Hold the same lock inside the worker for checkout and removal.
fn lifecycle_lock(path: &Path) -> Result<std::sync::MutexGuard<'static, ()>> {
    static LOCKS: [std::sync::Mutex<()>; 64] = [const { std::sync::Mutex::new(()) }; 64];
    let index = path
        .as_os_str()
        .as_encoded_bytes()
        .iter()
        .fold(0usize, |a, b| (31 * a + *b as usize) % 64);
    LOCKS[index]
        .lock()
        .map_err(|_| anyhow::anyhow!("apps.project_busy"))
}

// A copy stays in 'preparing' until atomic rename. A cancelled request can
// replay the stored selection. Never overwrite a previously exposed directory.
pub(super) fn checkout(repo: &Repository, path: &Path, tree: &Tree) -> Result<()> {
    let _io = lifecycle_lock(path)?;
    let parent = path.parent().context("apps.invalid_path")?;
    fs::create_dir_all(parent)?;
    ensure!(
        !parent.symlink_metadata()?.is_symlink(),
        "apps.invalid_path"
    );
    if path.try_exists()? {
        ensure!(
            path.is_dir() && !path.symlink_metadata()?.is_symlink(),
            "apps.invalid_path"
        );
        return Ok(());
    }
    super::super::storage::AppStorage::check_archive_space(
        parent,
        tree.values().try_fold(0u64, |size, entry| -> Result<_> {
            let header = repo.find_header(entry.oid)?;
            ensure!(
                header.kind() == Kind::Blob && header.size() <= MAX_FILE_BYTES as u64,
                "apps.source_corrupt"
            );
            Ok(size + header.size())
        })?,
    )?;
    let temp = parent.join(format!(
        ".{}.preparing",
        path.file_name().unwrap().to_string_lossy()
    ));
    remove(&temp)?;
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&temp)?;
    let _pending = PendingDirectory(temp.clone());
    for (name, entry) in tree {
        validate_path(name)?;
        let target = temp.join(name);
        fs::create_dir_all(target.parent().unwrap())?;
        let mut options = fs::OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(if entry.executable { 0o700 } else { 0o600 });
        }
        let mut file = options.create_new(true).write(true).open(target)?;
        file.write_all(&blob(repo, entry.oid)?)?;
        file.sync_all()?;
    }
    fs::rename(temp, path)?;
    Ok(())
}

fn remove(path: &Path) -> Result<()> {
    match fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn discard(path: &Path) -> Result<()> {
    let _io = lifecycle_lock(path)?;
    let parent = path.parent().context("apps.invalid_path")?;
    if !parent.try_exists()? {
        return Ok(());
    }
    ensure!(
        !parent.symlink_metadata()?.is_symlink(),
        "apps.invalid_path"
    );
    remove(&parent.join(format!(
        ".{}.preparing",
        path.file_name().unwrap().to_string_lossy()
    )))?;
    remove(path)
}

pub(super) fn blob(repo: &Repository, id: ObjectId) -> Result<Vec<u8>> {
    let header = repo.find_header(id)?;
    ensure!(
        header.kind() == Kind::Blob && header.size() <= MAX_FILE_BYTES as u64,
        "apps.source_corrupt"
    );
    let data = repo.find_blob(id)?.take_data();
    ensure!(
        gix::objs::compute_hash(repo.object_hash(), Kind::Blob, &data)? == id,
        "apps.source_corrupt"
    );
    Ok(data)
}

fn external(p: &Project) -> Result<Repository> {
    let root = Path::new(
        p.source_path
            .as_deref()
            .context("apps.source_unavailable")?,
    );
    ensure!(root.join(".git").exists(), "apps.invalid_commit");
    let repo = gix::open_opts(
        root,
        gix::open::Options::isolated().filter_config_section(|_| false),
    )?;
    ensure!(
        repo.workdir()
            .context("apps.invalid_commit")?
            .canonicalize()?
            == root,
        "apps.invalid_commit"
    );
    Ok(repo)
}

pub(super) async fn check_git(p: &Project) -> Result<bool> {
    let Some(commit) = &p.source_commit else {
        return Ok(false);
    };
    let expected = ObjectId::from_hex(commit.as_bytes()).context("apps.invalid_commit")?;
    let p = p.clone();
    tokio::task::spawn_blocking(move || {
        let repo = external(&p).context("apps.source_unavailable")?;
        ensure!(repo.head_id()?.detach() == expected, "apps.source_changed");
        let patterns = p
            .subdirectory
            .as_ref()
            .map(|s| gix::bstr::BString::from(format!(":(top,literal){s}")));
        let mut status = repo
            .status(gix::progress::Discard)?
            .index_worktree_submodules(None)
            .untracked_files(gix::status::UntrackedFiles::Files)
            .into_iter(patterns)?;
        Ok(status.next().transpose()?.is_some())
    })
    .await?
}

// Compare selected objects and executable modes against the pinned external
// commit. A clean status alone cannot attest edits made in a separate draft.
pub(super) fn matches_commit(managed: &Repository, p: &Project, tree: &Tree) -> Result<bool> {
    let Some(commit) = &p.source_commit else {
        return Ok(false);
    };
    let repo = external(p)?;
    let pinned = repo.find_commit(oid(commit)?)?.tree()?;
    let prefix = p
        .subdirectory
        .as_ref()
        .map(|s| format!("{s}/"))
        .unwrap_or_default();
    for (path, entry) in tree {
        let Some(item) = pinned.lookup_entry_by_path(format!("{prefix}{path}"))? else {
            return Ok(false);
        };
        let expected = if repo.object_hash() == managed.object_hash() {
            entry.oid
        } else {
            gix::objs::compute_hash(repo.object_hash(), Kind::Blob, &blob(managed, entry.oid)?)?
        };
        if item.mode().kind() != entry.kind() || item.object_id() != expected {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_checkout_retries_keep_drafts_and_never_remove_the_source() -> Result<()> {
        let home = tempfile::tempdir()?;
        let external = home.path().join("author");
        fs::create_dir(&external)?;
        fs::write(external.join("main"), "original")?;
        fs::write(external.join(".env"), "private")?;
        let path = home.path().join("project.git");
        init(&path)?;
        let repo = open(&path)?;
        let tree = capture(&repo, &external, &["main".into()], true)?;
        assert_eq!(tree.len(), 1);
        assert!(capture(&repo, &external, &[".env".into()], true).is_err());
        let tree = entries(&repo, write_tree(&repo, &tree)?)?;
        let first = home.path().join("working/a");
        let second = home.path().join("working/b");
        checkout(&repo, &first, &tree)?;
        fs::write(first.join("main"), "draft")?;
        checkout(&repo, &first, &tree)?;
        checkout(&repo, &second, &tree)?;
        assert!(dirty(&repo, &first, &tree)?);
        assert!(!dirty(&repo, &second, &tree)?);
        assert_eq!(fs::read_to_string(first.join("main"))?, "draft");
        assert_eq!(fs::read_to_string(second.join("main"))?, "original");
        discard(&first)?;
        discard(&first)?;
        assert_eq!(fs::read_to_string(external.join("main"))?, "original");
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn rejects_hard_links_and_intermediate_symlinks() -> Result<()> {
        let root = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        let repo = gix::init_bare(root.path())?;
        fs::write(outside.path().join("private"), "outside")?;
        std::os::unix::fs::symlink(outside.path(), root.path().join("link"))?;
        fs::hard_link(outside.path().join("private"), root.path().join("hard"))?;
        for name in ["hard", "link/private", "../outside"] {
            assert!(capture(&repo, root.path(), &[name.into()], true).is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn git_provenance_requires_exact_selected_bytes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let path = root.to_str().unwrap();
        drop(gix::init(&root)?);
        let repo = gix::open_opts(
            &root,
            gix::open::Options::isolated()
                .config_overrides(["user.name=Test", "user.email=test@example.org"]),
        )?;
        fs::create_dir(root.join("sub"))?;
        fs::write(root.join("sub/main"), "exact")?;
        let tree = write_tree(&repo, &capture(&repo, &root, &["sub/main".into()], true)?)?;
        let head = commit(&repo, tree, None, "fixture")?;
        let branch = repo.head_name()?.unwrap();
        pin(&repo, std::str::from_utf8(branch.as_bstr())?, head)?;
        repo.index_from_tree(&tree)?
            .write_to(fs::File::create(repo.index_path())?, Default::default())?;
        drop(repo);
        let home = tempfile::tempdir()?;
        let managed = gix::init_bare(home.path())?;
        let p = Project {
            id: "p".into(),
            workspace_id: "ws".into(),
            owner_id: "u".into(),
            name: "test".into(),
            description: None,
            request_hash: "create".into(),
            source_kind: "git".into(),
            source_path: Some(path.into()),
            source_commit: Some(head.to_string()),
            subdirectory: Some("sub".into()),
            head_revision_id: None,
            created_at: 1,
            updated_at: 1,
        };
        assert!(!check_git(&p).await?);
        let files = vec!["main".to_string()];
        assert!(matches_commit(
            &managed,
            &p,
            &capture(&managed, &source_root(&p)?, &files, true)?
        )?);
        fs::write(root.join("sub/main"), "dirty")?;
        assert!(check_git(&p).await?);
        assert!(!matches_commit(
            &managed,
            &p,
            &capture(&managed, &source_root(&p)?, &files, true)?
        )?);
        drop(dir);
        assert!(source_root(&p).is_err());
        Ok(())
    }

    fn object_bytes(dir: &Path) -> Result<u64> {
        let mut size = 0;
        for item in fs::read_dir(dir)? {
            let item = item?;
            if item.file_type()?.is_dir() {
                size += object_bytes(&item.path())?;
            } else {
                size += item.metadata()?.len();
            }
        }
        Ok(size)
    }

    #[test]
    fn repeated_saves_reuse_large_blobs_and_preserve_parent_trees() -> Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("app.git");
        init(&path)?;
        let repo = open(&path)?;
        // Larger than the previous whole-project limit, without allocating it in RAM.
        let large = fs::File::create(home.path().join("asset"))?;
        large.set_len(33 * 1024 * 1024)?;
        fs::write(home.path().join("main"), "one")?;
        let files = ["main".to_string(), "asset".to_string()];
        let first = capture(&repo, home.path(), &files, true)?;
        let original = write_tree(&repo, &first)?;
        let mut parent = commit(&repo, original, None, "first")?;
        let objects = path.join("objects");
        let before = object_bytes(&objects)?;
        assert_eq!(
            write_tree(&repo, &capture(&repo, home.path(), &files, true)?)?,
            original
        );
        assert_eq!(object_bytes(&objects)?, before);
        for _ in 0..30 {
            parent = commit(&repo, original, Some(parent), "unchanged")?;
        }
        // Thirty new commit objects, no duplicate contents or trees.
        assert!(object_bytes(&objects)? - before < 30 * 1024);
        let changed = edit(&repo, original, "main", Some(b"two".to_vec()), None)?;
        assert_ne!(original, changed);
        assert_eq!(entries(&repo, changed)?["asset"], first["asset"]);
        let last = commit(&repo, changed, Some(parent), "second")?;
        drop(repo);
        let repo = open(&path)?;
        assert_eq!(
            repo.find_commit(last)?
                .parent_ids()
                .next()
                .unwrap()
                .detach(),
            parent
        );
        assert_eq!(repo.find_commit(parent)?.tree_id()?.detach(), original);
        assert_eq!(blob(&repo, entries(&repo, original)?["main"].oid)?, b"one");
        assert_eq!(blob(&repo, entries(&repo, changed)?["main"].oid)?, b"two");
        Ok(())
    }

    #[test]
    fn rejects_private_data_across_chunks_and_portable_writes() -> Result<()> {
        let home = tempfile::tempdir()?;
        let repo = gix::init_bare(home.path())?;
        let mut bytes = vec![0; 65530];
        bytes.extend_from_slice(PRIVATE_KEY);
        fs::write(home.path().join("fixture"), &bytes)?;
        assert!(capture(&repo, home.path(), &["fixture".into()], true).is_err());
        let empty = write_tree(&repo, &Tree::new())?;
        assert!(edit(&repo, empty, "file", Some(bytes), None).is_err());
        assert!(
            edit(
                &repo,
                empty,
                "file",
                Some(b"SQLite format 3\0".to_vec()),
                None
            )
            .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_publication_recovers_the_authoritative_head_and_prunes_drafts()
    -> Result<()> {
        let home = tempfile::tempdir()?;
        let mut store = Store::new(home.path(), "p");
        store.initialize().await?;
        store.lock().await?;
        let head = store
            .run(|repo| {
                let empty = write_tree(repo, &Tree::new())?;
                let tree = edit(repo, empty, "src/main", Some(vec![1, 2]), Some(true))?;
                pin(repo, "refs/pioneer/drafts/old", tree)?;
                let head = commit(repo, tree, None, "saved")?;
                stage(repo, head)
            })
            .await?;
        drop(store);
        let mut reopened = Store::new(home.path(), "p");
        reopened.lock().await?;
        assert!(reopened.pending().await?);
        reopened.reconcile(Some(head.clone()), vec![]).await?;
        assert!(!reopened.pending().await?);
        reopened
            .run(move |repo| {
                assert_eq!(repo.head_id()?.detach(), oid(&head)?);
                assert!(
                    repo.try_find_reference("refs/pioneer/drafts/old")?
                        .is_none()
                );
                stage(repo, repo.empty_tree().id().detach())?;
                Ok(())
            })
            .await?;
        let head = reopened.run(|repo| Ok(repo.head_id()?.to_string())).await?;
        reopened.reconcile(Some(head.clone()), vec![]).await?;
        assert_eq!(
            reopened.run(|repo| Ok(repo.head_id()?.to_string())).await?,
            head
        );
        Ok(())
    }
}
