//! Only the SDK transports guest bytes. No host mount or shell execution.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use pioneer_apps::project::{MAX_FILE_BYTES, MAX_FILES, validate_path, validate_paths};

use microsandbox::{Context as _, ExecEvent};
use tempfile::NamedTempFile;
use tokio::io::AsyncWriteExt;
pub(super) async fn shell(
    vm: &Sandbox,
    script: &str,
    argv: Vec<String>,
    input: Vec<u8>,
    admin: bool,
    limit: usize,
) -> Result<Vec<u8>> {
    let mut exec = vm
        .exec_stream_with("/bin/bash", |e| {
            e.args(["-euc", script, "apps"])
                .args(argv)
                .user(if admin { "0:0" } else { USER })
                .stdin_bytes(input)
        })
        .await?;
    let mut data = vec![];
    while let Some(event) = exec.recv().await {
        match event {
            ExecEvent::Stdout(chunk) => {
                ensure!(data.len() + chunk.len() <= limit, "apps.project_limit");
                data.extend_from_slice(&chunk)
            }
            ExecEvent::Exited { code } => {
                ensure!(code == 0, "apps.source_changed");
                return Ok(data);
            }
            ExecEvent::Failed(_) => break,
            _ => {}
        }
    }
    bail!("apps.source_unavailable")
}
pub(super) async fn seed(h: &AppsHandler, c: &CopyRow, vm: &Sandbox, seeded: bool) -> Result<()> {
    shell(
        vm,
        "mkdir -p /home/dev; chown 1000:1000 /home/dev",
        vec![],
        vec![],
        true,
        0,
    )
    .await?;
    if seeded {
        return Ok(());
    }
    // Do not overwrite a completed import if Gateway crashed before the row commit.
    let present=shell(vm,"if [ -d /workspace/project ]; then printf yes; else rm -rf /workspace/.seed; mkdir /workspace/.seed; fi",vec![],vec![],true,3).await?;
    if !present.is_empty() {
        return Ok(());
    }
    let store = sources::Store::new(&root(h), &c.project_id);
    let oid = sources::oid(&c.tree_oid)?;
    // One streaming extraction for the whole revision. Keep at most one gix
    // blob plus a bounded pipe in memory, independent of the file count.
    let (send, mut recv) = tokio::sync::mpsc::channel::<Vec<u8>>(8);
    struct Pipe(tokio::sync::mpsc::Sender<Vec<u8>>);
    impl std::io::Write for Pipe {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            let n = data.len().min(65536);
            if n > 0 {
                self.0
                    .blocking_send(data[..n].to_vec())
                    .map_err(|_| std::io::ErrorKind::BrokenPipe)?;
            }
            Ok(n)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let producer = store.run(move |repo| {
        let mut tar = tar::Builder::new(std::io::BufWriter::with_capacity(65536, Pipe(send)));
        for (name, e) in sources::entries(repo, oid)? {
            validate_path(&name)?;
            let bytes = sources::blob(repo, e.oid)?;
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(if e.executable { 0o755 } else { 0o644 });
            tar.append_data(&mut header, name, bytes.as_slice())?;
        }
        std::io::Write::flush(&mut tar.into_inner()?)?;
        Ok(())
    });
    let consumer = async {
        let mut exec = vm
            .exec_stream_with("/usr/bin/tar", |e| {
                e.user("0:0")
                    .args(["-xf", "-", "-C", "/workspace/.seed", "--no-same-owner"])
                    .stdin_pipe()
            })
            .await?;
        let sink = exec.take_stdin().context("apps.source_unavailable")?;
        while let Some(chunk) = recv.recv().await {
            sink.write(&chunk).await?;
        }
        sink.close().await?;
        ensure!(exec.wait().await?.success, "apps.source_unavailable");
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(producer, consumer)?;
    shell(
        vm,
        "chown -R 1000:1000 /workspace/.seed; mv -T /workspace/.seed /workspace/project",
        vec![],
        vec![],
        true,
        0,
    )
    .await?;
    Ok(())
}
async fn spec(h: &AppsHandler, a: &Access, c: &CopyRow, op: &str) -> Result<Spec> {
    ensure!(
        c.mode == "managed" && a.operations.contains(&op),
        "apps.unavailable"
    );
    h.authorize(op).await?;
    let row = owner(h, a)
        .environment(&c.id)
        .await?
        .context("apps.copy_unavailable")?;
    ensure!(row.project_id == c.project_id, "apps.invalid_copy");
    Spec::parse(&row)
}
pub(in crate::message::apps) async fn read(
    h: &AppsHandler,
    a: &Access,
    c: &CopyRow,
    path: Option<String>,
    offset: usize,
    mut result: Value,
) -> Result<Value> {
    let s = spec(h, a, c, "apps_env_get").await?;
    let m = machine(h, &s).await?;
    *m.touched.lock().await = Instant::now();
    if let Some(path) = path {
        validate_path(&path)?;
        ensure!(offset <= MAX_FILE_BYTES, "apps.invalid_path");
        let data = shell(
            &m.vm,
            r#"cd /workspace/project
 test "$(realpath -e -- "$1")" = "$PWD/$1" && test -f "$1" || exit 1
 sha256sum < "$1" | cut -c1-64
 stat -c '%s %a' -- "$1"
 dd if="$1" iflag=skip_bytes,count_bytes skip="$2" count=4096 status=none"#,
            vec![path, offset.to_string()],
            vec![],
            false,
            4300,
        )
        .await?;
        let mut parts = data.splitn(3, |b| *b == 10);
        result["sha256"] = json!(std::str::from_utf8(
            parts.next().context("apps.invalid_path")?
        )?);
        let metadata = std::str::from_utf8(parts.next().context("apps.invalid_path")?)?;
        let (size, mode) = metadata.split_once(' ').context("apps.invalid_path")?;
        let bytes = parts.next().context("apps.invalid_path")?;
        if let Ok(text) = std::str::from_utf8(bytes) {
            result["text"] = json!(text)
        } else {
            result["base64"] = json!(STANDARD.encode(bytes))
        }
        result["executable"] = json!(u32::from_str_radix(mode, 8)? & 0o111 != 0);
        let next = offset + bytes.len();
        result["next_offset"] = json!((next < size.parse::<usize>()?).then_some(next));
    } else {
        ensure!(offset <= MAX_FILES, "apps.project_limit");
        let data=shell(&m.vm,r#"cd /workspace/project; find . -type f -printf '%P\0' | LC_ALL=C sort -z | tail -z -n "+$1" | head -z -n 13"#,vec![(offset+1).to_string()],vec![],false,16384).await?;
        let names = std::str::from_utf8(&data)?
            .split_terminator('\0')
            .collect::<Vec<_>>();
        result["files"] = json!(names.iter().take(12).collect::<Vec<_>>());
        result["next_offset"] = json!((names.len() > 12).then_some(offset + 12));
    }
    Ok(result)
}
pub(in crate::message::apps) async fn edit(
    h: &AppsHandler,
    a: &Access,
    c: &CopyRow,
    path: String,
    data: Option<Vec<u8>>,
    expected: Option<String>,
    executable: Option<bool>,
) -> Result<()> {
    let s = spec(h, a, c, "apps_env_exec").await?;
    let m = machine(h, &s).await?;
    ensure!(
        c.state == "open" && data.as_ref().is_none_or(|d| d.len() <= 1024 * 1024),
        "apps.invalid_copy"
    );
    *m.touched.lock().await = Instant::now();
    shell(&m.vm,r#"cd /workspace/project
 test "$(realpath -m -- "$1")" = "$PWD/$1"
 if test -e "$1"; then test -f "$1"; test "$(sha256sum < "$1"|cut -c1-64)" = "$2"; else test "$2" = absent; fi
 if test "$3" = delete; then rm -- "$1"; exit; fi
 mode=$3
 if test "$mode" = keep; then mode=644; if test -x "$1"; then mode=755; fi; fi
 mkdir -p -- "$(dirname -- "$1")"
 tmp=$(mktemp -- "$1.XXXXXXXX"); trap 'rm -f -- "$tmp"' EXIT
 cat > "$tmp"; chmod "$mode" "$tmp"
 test "$(realpath -m -- "$1")" = "$PWD/$1"
 if test -e "$1"; then test -f "$1"; test "$(sha256sum < "$1"|cut -c1-64)" = "$2"; else test "$2" = absent; fi
 mv -T -- "$tmp" "$1""#,
 vec![path,expected.unwrap_or_else(||"absent".into()),if data.is_none(){"delete"}else if executable==Some(true){"755"}else if executable==Some(false){"644"}else{"keep"}.into()],data.unwrap_or_default(),false,0).await?;
    Ok(())
}
pub(in crate::message::apps) async fn before_close(
    h: &AppsHandler,
    a: &Access,
    c: &CopyRow,
    discard: bool,
) -> Result<()> {
    if let Some(row) = owner(h, a).environment(&c.id).await? {
        let s = Spec::parse(&row)?;
        ensure!(
            matches!(s.state.as_str(), "removed" | "stopped" | "interrupted"),
            "apps.env_busy"
        );
        ensure!(!discard || s.state == "removed", "apps.env_exists");
    }
    Ok(())
}
pub(in crate::message::apps) async fn discard(
    h: &AppsHandler,
    a: &Access,
    c: &CopyRow,
) -> Result<()> {
    let repo = owner(h, a);
    if let Some(row) = repo.environment(&c.id).await? {
        let s = Spec::parse(&row)?;
        ensure!(s.state == "removed", "apps.env_exists");
        {
            h.authorize("apps_env_remove").await?;
            let b = context(&h.processor)?;
            remove_disk(&b, &s).await?;
            repo.forget_environment(&row).await?;
        }
    }
    Ok(())
}
async fn stream(
    vm: &Sandbox,
    script: &str,
    args: Vec<String>,
    input: Vec<u8>,
    max: u64,
) -> Result<NamedTempFile> {
    let temp = NamedTempFile::new()?;
    let mut file = tokio::fs::File::from_std(temp.reopen()?);
    let mut exec = vm
        .exec_stream_with("/bin/bash", |e| {
            e.args(["-euc", script, "export"])
                .args(args)
                .stdin_bytes(input)
        })
        .await?;
    let mut size = 0;
    while let Some(event) = exec.recv().await {
        match event {
            ExecEvent::Stdout(chunk) => {
                if size / (64 * 1048576) != (size + chunk.len() as u64) / (64 * 1048576)
                    || size == 0
                {
                    AppStorage::check_archive_space(
                        temp.path().parent().context("apps.invalid_path")?,
                        (max - size).min(64 * 1048576),
                    )?;
                }
                size += chunk.len() as u64;
                ensure!(size <= max, "apps.project_limit");
                file.write_all(&chunk).await?;
            }
            ExecEvent::Exited { code: 0 } => {
                file.flush().await?;
                return Ok(temp);
            }
            ExecEvent::Failed(_) | ExecEvent::Exited { .. } => break,
            _ => {}
        }
    }
    bail!("apps.source_changed")
}
// The SDK may still publish its row after a cancelled create. Keep the
// reservation until the same removal fence used by Workflows has settled.
struct ExportCleanup(
    Option<(Arc<LocalContext>, String, GuestReservation)>,
    tokio_util::task::TaskTracker,
);
impl Drop for ExportCleanup {
    fn drop(&mut self) {
        if let Some((backend, name, reservation)) = self.0.take() {
            self.1.spawn(async move {
                let _held = reservation;
                loop {
                    if provision::remove(
                        backend.clone(),
                        &name,
                        Instant::now() + provision::CLEANUP_BUDGET,
                    )
                    .await
                    .is_ok()
                    {
                        break;
                    }
                    tracing::warn!("App export VM cleanup pending");
                    tokio::time::sleep(provision::CLEANUP_RETRY).await;
                }
            });
        }
    }
}
async fn export(
    h: &AppsHandler,
    s: &Spec,
    files: &mut Vec<String>,
    manifest: Option<String>,
    package: Option<String>,
) -> Result<(NamedTempFile, Option<NamedTempFile>)> {
    ensure!(
        s.seeded && matches!(s.state.as_str(), "stopped" | "removed"),
        "apps.env_busy"
    );

    let p = &h.processor;
    let b = context(p)?;
    prepare(p, &b).await?;
    let v = b.volumes().get(&s.disk).await?;
    ensure!(
        s.volume == Some(v.id().to_string()),
        "apps.source_unavailable"
    );
    let name = format!("pioneer-export-{}", nonce());
    let reservation = p.reserve_guest(&name, 512, 1).await?;
    let cleanup = ExportCleanup(
        Some((b.clone(), name.clone(), reservation)),
        registry(p).transitions.clone(),
    );
    let lock = registry(p).image.lock().await;
    let pin = image(p, &b).await?;
    h.authorize("apps_env_get").await?;
    let vm = b
        .sandboxes()
        .builder(name)
        .image(IMAGE)
        .pull_policy(microsandbox::sandbox::PullPolicy::Never)
        .root_disk(512u32)
        .memory(512u32)
        .max_memory(512u32)
        .cpus(1)
        .max_cpus(1)
        .ephemeral(true)
        .volume("/workspace", |m| {
            m.named(s.disk.clone()).readonly().noexec()
        })
        .network(|n| n.enabled(false))
        .entrypoint(["/bin/sleep"])
        .cmd(["infinity"])
        .create()
        .await?;
    drop((pin, lock));
    let result = async {
        if let Some(path) = manifest {
            validate_path(&path)?;
            let bytes = shell(
                &vm,
                r#"cd /workspace/project
 test -f "$1"; test "$(realpath -e -- "$1")" = "$PWD/$1"
 test "$(stat -c %s -- "$1")" -le 16777216
 cat -- "$1""#,
                vec![path],
                vec![],
                true,
                16777216,
            )
            .await?;
            *files = serde_json::from_slice(&bytes).context("apps.selection_required")?;
        }
        ensure!(!files.is_empty(), "apps.selection_required");
        validate_paths(files.iter().map(String::as_str))?;
        let mut names = files.join("\0").into_bytes();
        names.push(0);
        let sources = stream(
            &vm,
            r#"cd /workspace/project
 cat >/tmp/selection
 # Resolve all components on the immutable mount. GNU tar does not follow links.
 xargs -0 -r stat -c %h -- </tmp/selection > /tmp/links
 test -z "$(grep -v -x 1 /tmp/links || true)"
 xargs -0 -r realpath -e -z -- </tmp/selection > /tmp/resolved
 while IFS= read -r -d '' f; do
 test -f "$f"; printf '%s\0' "$PWD/$f"
 done </tmp/selection > /tmp/expected
 cmp /tmp/expected /tmp/resolved
 tar -cf - --no-recursion --null -T /tmp/selection"#,
            vec![],
            names,
            u64::from(s.project_mib) * 1048576 + 128 * 1048576,
        )
        .await?;
        let release = if let Some(path) = package {
            validate_path(&path)?;
            Some(
                stream(
                    &vm,
                    r#"cd /workspace/project
 test "$(realpath -e -- "$1")" = "$PWD/$1"
 if test -d "$1"; then
 cd -- "$1"
 test -z "$(find . ! -type d \( ! -type f -o -links +1 \) -print -quit)"
 tar --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner --transform='s,^\.,app,' -czf - .
 else test -f "$1"; test "$(stat -c %h -- "$1")" = 1; cat -- "$1"; fi"#,
                    vec![path],
                    vec![],
                    pioneer_apps::MAX_UPLOAD_ARCHIVE_BYTES as u64,
                )
                .await?,
            )
        } else {
            None
        };
        Ok::<_, anyhow::Error>((sources, release))
    }
    .await;
    vm.destroy().await?;
    let mut cleanup = cleanup;
    drop(cleanup.0.take());
    result
}
fn ingest(repo: &gix::Repository, temp: NamedTempFile, names: &[String]) -> Result<gix::ObjectId> {
    let mut archive = tar::Archive::new(temp.reopen()?);
    let mut tree = sources::Tree::new();
    for item in archive.entries()? {
        let mut entry = item?;
        let path = std::str::from_utf8(&entry.path_bytes())?.to_owned();
        validate_path(&path)?;
        let len = entry.size();
        ensure!(
            names.get(tree.len()) == Some(&path)
                && entry.header().entry_type().is_file()
                && len <= MAX_FILE_BYTES as u64,
            "apps.invalid_path"
        );
        let executable = entry.header().mode()? & 0o111 != 0;
        let mut file = tempfile::tempfile()?;
        ensure!(
            std::io::copy(&mut entry, &mut file)? == len,
            "apps.source_changed"
        );
        std::io::Seek::rewind(&mut file)?;
        let oid = sources::file_oid(repo, file, len, true)?;
        tree.insert(path, sources::Entry { executable, oid });
    }
    ensure!(
        tree.len() == names.len() && !tree.is_empty(),
        "apps.source_changed"
    );
    sources::write_tree(repo, &tree)
}
pub(in crate::message::apps) async fn capture(
    h: &AppsHandler,
    a: &Access,
    c: &CopyRow,
    store: &sources::Store,
    mut names: Vec<String>,
    manifest: Option<String>,
) -> Result<gix::ObjectId> {
    let s = spec(h, a, c, "apps_env_get").await?;
    let (temp, _) = export(h, &s, &mut names, manifest, None).await?;
    h.authorize("apps_env_get").await?;
    store.run(move |r| ingest(r, temp, &names)).await
}
pub(in crate::message::apps) async fn package(
    h: &AppsHandler,
    a: &Access,
    r: &pioneer_protocol::app_packages::Prepare,
    id: &str,
) -> Result<NamedTempFile> {
    let repo = owner(h, a);
    let (row, _) = lookup(&repo, id).await?;
    let _guard = projects::project_guard(&row.project_id).await;
    let (row, s) = lookup(&repo, id).await?;
    h.authorize("apps_env_get").await?;
    h.authorize("apps_project_read").await?;
    ensure!(
        r.project_id.as_ref() == Some(&row.project_id),
        "apps.invalid_copy"
    );
    let c = repo
        .copy(&row.project_id, &row.copy_id)
        .await?
        .context("apps.copy_unavailable")?;
    ensure!(
        r.generation == Some(c.generation)
            && r.revision_id.is_some()
            && r.revision_id == c.base_revision_id,
        "apps.copy_changed"
    );
    let mut store = sources::Store::new(&root(h), &c.project_id);
    store.lock().await?;
    let oid = sources::oid(&c.tree_oid)?;
    let mut names = store
        .run(move |repo| Ok(sources::entries(repo, oid)?.into_keys().collect::<Vec<_>>()))
        .await?;
    let (temp, payload) = export(h, &s, &mut names, None, Some(r.source_path.clone())).await?;
    store
        .run(move |repo| {
            ensure!(ingest(repo, temp, &names)? == oid, "apps.source_changed");
            Ok(())
        })
        .await?;
    h.authorize("apps_env_get").await?;
    payload.context("apps.source_unavailable")
}

#[test]
fn export_preserves_executable_bytes_and_checks_selection() -> Result<()> {
    fn archive() -> Result<NamedTempFile> {
        let mut tar = tar::Builder::new(NamedTempFile::new()?);
        let mut header = tar::Header::new_gnu();
        header.set_mode(0o755);
        header.set_size(3);
        tar.append_data(&mut header, "bin/tool", &b"a\0b"[..])?;
        Ok(tar.into_inner()?)
    }
    let dir = tempfile::tempdir()?;
    let repo = gix::init_bare(dir.path())?;
    let tree = ingest(&repo, archive()?, &["bin/tool".into()])?;
    let entries = sources::entries(&repo, tree)?;
    let entry = &entries["bin/tool"];
    assert!(entry.executable);
    assert_eq!(sources::blob(&repo, entry.oid)?.as_slice(), b"a\0b");
    assert!(ingest(&repo, archive()?, &["bin/other".into()]).is_err());
    assert!(ingest(&repo, archive()?, &["bin/tool".into(), "missing".into()]).is_err());
    Ok(())
}
