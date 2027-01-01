use super::{Access, AppsHandler, PAGE_SIZE, releases, sources};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use pioneer_apps::project::{MAX_FILE_BYTES, MAX_FILES, validate_path};
use pioneer_crud::app_projects::{AppProjects, MAX_COPIES, PAGE};
use pioneer_entity::{
    app_project::Model as Project, app_project_copy::Model as CopyRow,
    app_project_revision::Model as Revision,
};
use pioneer_protocol::{AppProjectCapabilities, app_projects as args};
use pioneer_tools::{ConfiguredToolSpec, ExecutionClass, PayloadKind, ToolError, ToolSpec};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

operations! {
    List, "apps_projects_list", "List your workspace projects, including unreleased apps. Follow next_after.";
    Get, "apps_project_get", "Inspect a project's head, source availability, unfinished copies and linked installations. Use next_after_release as after_release for more.";
    Create, "apps_project_create", "Create a managed project or attach an existing Gateway directory or local Git checkout. Reuse request_id only on retries.";
    Open, "apps_project_open", "Open a separate draft from a revision, import selected external files, or resume by copy_id. Portable by default. Use managed for an environment volume.";
    History, "apps_project_history", "List immutable source revisions, newest first. Follow next_after.";
    Read, "apps_project_read", "List files or read a bounded chunk from a portable draft, a running managed copy or a saved revision.";
    Edit, "apps_project_edit", "Write or delete one file in a portable or running managed draft at its current generation. Include expected_sha256 when replacing a managed file. Use a new request_id per edit.";
    Save, "apps_project_save", "Save an immutable source revision. For a stopped managed copy pass files or file_manifest. Use a new request_id per change. Check head before resolving conflicts. Use preserve_head to save from a released revision without replacing unpublished work.";
    Close, "apps_project_close", "Keep a draft for later or explicitly discard the working copy and all unsaved files.";
    Detach, "apps_project_detach", "Disconnect an external source. Retain saved history, drafts and the author's files.";
}

pub(super) fn capabilities(access: &Access) -> AppProjectCapabilities {
    let has = |n: &str| access.operations.contains(&n);
    let mut sources = vec![];
    let mut modes = vec![];
    if has("apps_project_create") {
        sources.push("managed".into());
    }
    if has("apps_project_open") && has("apps_project_read") {
        modes.push("portable".into());
    }
    if has("apps_env_create") && has("apps_project_open") {
        modes.push("managed".into());
    }
    if access.local
        && has("apps_project_open")
        && has("apps_project_read")
        && has("apps_project_edit")
    {
        modes.push("gateway_directory".into());
        if has("apps_project_create") {
            sources.push("directory".into());
            sources.push("local_git".into());
        }
    }
    AppProjectCapabilities {
        operations: access
            .operations
            .iter()
            .filter(|n| n.starts_with("apps_project"))
            .map(|s| s.to_string())
            .collect(),
        access_modes: modes,
        sources,
        max_files: MAX_FILES,
        storage: "git".into(),
        max_file_bytes: MAX_FILE_BYTES,
        max_open_copies: MAX_COPIES,
        diagnostic: (!access.local).then(|| {
            "Gateway paths unavailable. Use portable project operations when permitted.".into()
        }),
    }
}

pub(super) fn diagnostic(code: &str) -> Option<&'static str> {
    if code == "apps.dev_copy_registered" {
        return Some("Remove the Dev App registration before discarding this working copy.");
    }
    Some(match code {
        "apps.env_admin_disabled" => {
            "This environment does not allow guest administrator commands."
        }
        "apps.env_ports" => {
            "Choose at most 16 distinct Dev ports in 1024–65535. Change them on restart."
        }
        "apps.env_engine" => {
            "The Gateway could not prepare Microsandbox. Check access to the pinned runtime download and local storage."
        }
        "apps.env_image" => {
            "The pinned Linux image could not be loaded. Check the OCI registry connection and local image cache."
        }
        "apps.env_boot" => {
            "Linux did not start. Check host virtualization, available capacity and the environment state before retrying."
        }
        "apps.disk_capacity" => {
            "Free disk space is insufficient. The project volume has not been discarded."
        }
        "apps.disk_capacity_unknown" => "Gateway could not determine available disk space.",
        "apps.dev_guest_stdio" => {
            "A managed Dev App can publish HTTP MCP servers only. Guest commands cannot run on Gateway."
        }
        "apps.env_exists" => {
            "A managed environment already owns this copy. Remove the environment before discarding the project disk."
        }
        "apps.env_busy" => "Stop the environment before exporting a revision or package.",
        "apps.env_stopped" => "Start the environment and use its new boot_id.",
        "apps.env_network_changed" => {
            "The saved network policy is not usable in this turn. Stop the environment and choose a compatible profile."
        }
        "apps.env_input_closed" => "Input is closed or the previous write has an unknown outcome.",
        "apps.env_process_missing" => "Refresh the process list for this boot.",
        "apps.cpu_capacity" | "apps.waiting_for_memory_capacity" | "apps.waiting_for_memory" => {
            "Reduce the requested capacity or stop another VM."
        }
        "apps.invalid_project" | "apps.invalid_copy" | "apps.invalid_revision" => {
            "Check the project, revision, request key and draft fields."
        }
        "apps.invalid_path" => {
            "Select distinct relative files inside the project. Links and path escapes are not allowed."
        }
        "apps.private_file" => "Remove private credentials and working data from the selection.",
        "apps.project_limit" => "Reduce the selected files or release unused working copies.",
        "apps.copy_limit" => "Close and discard an unused draft before creating another.",
        "apps.source_changed" => {
            "Check the external checkout or refresh the draft before retrying."
        }
        "apps.source_unavailable" => {
            "Check access to the connected directory and local Git checkout. Saved revisions remain separate."
        }
        "apps.invalid_commit" => {
            "Use the exact current commit of a local repository and an optional relative subdirectory."
        }
        "apps.source_corrupt" => "The saved source failed integrity validation.",
        "apps.not_external" => "This project has no connected external source.",
        "apps.selection_required" => {
            "Select the complete list of relative source files explicitly."
        }
        "apps.request_conflict" => "Use a new request_id for different arguments.",
        "apps.copy_changed" => "Refresh the working copy generation and reconcile changes.",
        "apps.head_conflict" => "The head moved. Refresh the project before merging changes.",
        "apps.copy_unavailable" => "Open an available draft in its original access mode.",
        "apps.revision_unavailable" => "Check the selected revision in this project's history.",
        "apps.local_unavailable" => {
            "This operation needs an unrestricted shared Gateway filesystem. Use portable mode for managed sources."
        }
        "apps.disk_capacity" => {
            "Free space on the Gateway before saving or opening a local working copy."
        }
        "apps.project_busy" => {
            "Another source operation is in progress. Retry with the same request_id."
        }
        _ => return None,
    })
}

fn now() -> i64 {
    chrono::Utc::now().timestamp_micros()
}
fn key(kind: &str, scope: &str, request: &str) -> Result<String> {
    ensure!(
        !request.trim().is_empty() && request.len() <= 128,
        "apps.invalid_project"
    );
    Ok(format!(
        "{kind}_{}",
        sources::hash(&serde_json::to_vec(&(kind, scope, request))?)
    ))
}

fn info(p: &Project) -> Value {
    json!({"project_id":p.id,"name":p.name,"description":p.description,"source_kind":p.source_kind,
        "head_revision_id":p.head_revision_id,"created_at":p.created_at,"updated_at":p.updated_at})
}
fn draft(c: &CopyRow) -> Value {
    json!({"copy_id":c.id,"project_id":c.project_id,"generation":c.generation,"mode":c.mode,"state":c.state,
        "base_revision_id":c.base_revision_id,"updated_at":c.updated_at,"tree_oid":c.tree_oid})
}
fn saved(r: &Revision) -> Value {
    json!({"project_id":r.project_id,"revision_id":r.id,"parent_id":r.parent_id,"message":r.message,
        "tree_oid":r.tree_oid,"commit_oid":r.commit_oid,"created_at":r.created_at,"git_commit":r.git_commit,"git_subdirectory":r.git_subdirectory})
}

struct Session<'a> {
    handler: &'a AppsHandler,
    repo: AppProjects,
    name: &'a str,
    access: Access,
    root: PathBuf,
    writer: Option<sources::Store>,
}

impl Session<'_> {
    fn local(&self) -> Result<()> {
        ensure!(
            self.access.local
                && self.access.operations.contains(&"apps_project_read")
                && self.access.operations.contains(&"apps_project_edit"),
            "apps.local_unavailable"
        );
        Ok(())
    }
    async fn recheck(&self, local: bool) -> Result<()> {
        let access = self.handler.authorize(self.name).await?;
        ensure!(
            access.principal.principal_id == self.access.principal.principal_id,
            "apps.unavailable"
        );
        if self.name == "apps_project_open" {
            ensure!(
                access.operations.contains(&"apps_project_read"),
                "apps.unavailable"
            );
        }
        if local {
            self.local()?;
            ensure!(
                access.local
                    && access.operations.contains(&"apps_project_read")
                    && access.operations.contains(&"apps_project_edit"),
                "apps.local_unavailable"
            );
        }
        Ok(())
    }
    async fn dirty(&self, c: &CopyRow) -> Result<bool> {
        ensure!(
            self.access.operations.contains(&"apps_project_read"),
            "apps.unavailable"
        );
        ensure!(
            matches!(c.state.as_str(), "kept" | "open"),
            "apps.copy_unavailable"
        );
        if c.mode == "managed" {
            return Ok(true);
        } // Commands can modify untracked files independently of generation.
        let Some(base) = &c.base_revision_id else {
            return Ok(true);
        };
        let revision = self
            .repo
            .revision(&c.project_id, base)
            .await?
            .context("apps.revision_unavailable")?;
        if c.mode == "portable" {
            return Ok(c.tree_oid != revision.tree_oid);
        }
        self.local()?;
        let path = self.root.join(&c.id);
        let store = sources::Store::new(&self.root, &c.project_id);
        store
            .run(move |repo| {
                let tree = sources::entries(repo, sources::oid(&revision.tree_oid)?)?;
                sources::dirty(repo, &path, &tree)
            })
            .await
    }
    async fn get(&self, id: &str, copy_id: Option<&str>, after: Option<&str>) -> Result<Value> {
        let p = self.repo.get(id).await?;
        let mut result = info(&p);
        if self.access.operations.contains(&"apps_get") {
            let store = &self.handler.processor.crud_store;
            let workspace = &self.handler.context.workspace_id;
            let mut rows = store
                .project_releases(
                    workspace,
                    self.access.principal.principal_id.as_str(),
                    id,
                    after,
                )
                .await?;
            let more = rows.len() > PAGE_SIZE;
            rows.truncate(PAGE_SIZE);
            result["next_after_release"] = json!(rows.last().filter(|_| more).map(|(r, _)| &r.id));
            let installations = rows
                .into_iter()
                .map(|(r, app)| {
                    let current = releases::current(&app, &r);
                    json!({
                        "release_id": r.id, "app_id": app.id, "version": r.version,
                        "revision_id": r.revision_id, "fingerprint": r.fingerprint,
                        "state": app.state, "release_state":r.state, "current":current
                    })
                })
                .collect::<Vec<_>>();
            result["installations"] = json!(installations);
        }
        let copies = self.repo.copies(id).await?;
        result["copies"] = json!(copies.iter().map(draft).collect::<Vec<_>>());
        if let Some(key) = copy_id {
            let copy = copies
                .iter()
                .find(|c| c.id == key)
                .context("apps.copy_unavailable")?;
            result["comparison"] =
                json!({"copy_id":key,"generation":copy.generation,"dirty":self.dirty(copy).await?});
        }
        if p.source_path.is_some() {
            if self.local().is_err() {
                result["source_status"] = json!("apps.local_unavailable");
            } else {
                result["directory"] = json!(p.source_path);
                result["git_commit"] = json!(p.source_commit);
                result["subdirectory"] = json!(p.subdirectory);
                result["source_status"] = json!(if sources::source_root(&p).is_err() {
                    "apps.source_unavailable"
                } else {
                    match sources::check_git(&p).await {
                        Ok(true) => "dirty",
                        Ok(false) => "available",
                        Err(e) if e.to_string() == "apps.source_changed" => "apps.source_changed",
                        Err(_) => "apps.source_unavailable",
                    }
                });
            }
        }
        Ok(result)
    }

    async fn create(&self, a: args::Create, hash: String) -> Result<Value> {
        ensure!(
            !a.name.trim().is_empty()
                && a.name.len() <= 128
                && a.description.as_ref().is_none_or(|s| s.len() <= 512),
            "apps.invalid_project"
        );
        ensure!(
            a.git_commit.is_some() || a.subdirectory.is_none(),
            "apps.invalid_commit"
        );
        let owner = self.access.principal.principal_id.as_str();
        let workspace = &self.handler.context.workspace_id;
        let id = key(
            "project",
            &serde_json::to_string(&(workspace, owner))?,
            &a.request_id,
        )?;
        let now = now();
        if let Some(prior) = self.repo.replay_create(&id, &hash).await? {
            return Ok(info(&prior));
        }
        let mut project = Project {
            id,
            workspace_id: workspace.clone(),
            owner_id: owner.into(),
            name: a.name,
            description: a.description,
            source_kind: "managed".into(),
            source_path: None,
            source_commit: a.git_commit,
            subdirectory: a.subdirectory,
            head_revision_id: None,
            request_hash: hash,
            created_at: now,
            updated_at: now,
        };
        let local = a.directory.is_some();
        if let Some(directory) = a.directory {
            self.local()?;
            ensure!(
                directory.len() <= 4096 && Path::new(&directory).is_absolute(),
                "apps.invalid_path"
            );
            let path = std::fs::canonicalize(directory).context("apps.source_unavailable")?;
            ensure!(!path.starts_with(&self.root), "apps.invalid_path");
            project.source_path = Some(path.to_str().context("apps.invalid_path")?.into());
            project.source_kind = if project.source_commit.is_some() {
                "git"
            } else {
                "directory"
            }
            .into();
            sources::source_root(&project)?;
            sources::check_git(&project).await?;
        } else {
            ensure!(project.source_commit.is_none(), "apps.invalid_commit");
        }
        self.recheck(local).await?;
        sources::Store::new(&self.root, &project.id)
            .initialize()
            .await?;
        self.recheck(local).await?;
        Ok(info(&self.repo.create(project).await?))
    }

    async fn copy(&self, id: &str, key: &str) -> Result<CopyRow> {
        self.repo
            .copy(id, key)
            .await?
            .context("apps.copy_unavailable")
    }

    fn writer(&self) -> Result<&sources::Store> {
        self.writer.as_ref().context("apps.project_busy")
    }

    async fn reconcile(&self, id: &str) -> Result<()> {
        let store = self.writer()?;
        if !store.pending().await? {
            return Ok(());
        }
        let p = self.repo.get(id).await?;
        let head = if let Some(key) = p.head_revision_id {
            Some(
                self.repo
                    .revision(id, &key)
                    .await?
                    .context("apps.revision_unavailable")?
                    .commit_oid,
            )
        } else {
            None
        };
        store.reconcile(head, self.repo.copies(id).await?).await
    }

    fn portable(c: &CopyRow) -> Result<()> {
        ensure!(
            c.state == "open" && c.mode == "portable",
            "apps.copy_unavailable"
        );
        Ok(())
    }

    async fn prepare(&self, a: args::Open, hash: String) -> Result<CopyRow> {
        let p = self.repo.get(&a.project_id).await?;
        if let Some(copy_id) = a.copy_id {
            ensure!(
                !a.request_id.trim().is_empty() && a.request_id.len() <= 128,
                "apps.invalid_copy"
            );
            ensure!(
                a.revision_id.is_none()
                    && a.import_files.is_none()
                    && a.local.is_none()
                    && a.managed.is_none(),
                "apps.invalid_copy"
            );
            return self.copy(&p.id, &copy_id).await;
        }
        // Independent agents often choose the same short request key.
        // Resuming across threads is explicit through copy_id.
        let id = key(
            "copy",
            &serde_json::to_string(&(&p.id, &self.handler.context.thread_id))?,
            &a.request_id,
        )?;
        if let Some(existing) = self.repo.copy(&p.id, &id).await? {
            ensure!(existing.request_hash == hash, "apps.request_conflict");
            return Ok(existing);
        }
        let local = a.local.unwrap_or(false);
        let managed = a.managed.unwrap_or(false);
        if managed {
            ensure!(!local, "apps.invalid_copy");
            self.handler.authorize("apps_env_create").await?;
        }
        let import = a.import_files.is_some();
        if local || import {
            self.local()?;
        }
        let base = a.revision_id.clone().or_else(|| p.head_revision_id.clone());
        let store = self.writer()?;
        let tree_oid = if let Some(files) = a.import_files {
            ensure!(a.revision_id.is_none(), "apps.invalid_copy");
            let root = sources::source_root(&p)?;
            sources::check_git(&p).await?;
            store
                .run(move |repo| {
                    let tree = sources::capture(repo, &root, &files, true)?;
                    sources::stage(repo, sources::write_tree(repo, &tree)?)
                })
                .await?
        } else if let Some(key) = &base {
            let rev = self
                .repo
                .revision(&p.id, key)
                .await?
                .context("apps.revision_unavailable")?;
            store
                .run(move |repo| {
                    let tree = repo
                        .find_commit(sources::oid(&rev.commit_oid)?)?
                        .tree_id()?
                        .detach();
                    ensure!(tree == sources::oid(&rev.tree_oid)?, "apps.source_corrupt");
                    sources::stage(repo, tree)
                })
                .await?
        } else {
            ensure!(p.source_path.is_none(), "apps.selection_required");
            store
                .run(|repo| sources::stage(repo, sources::write_tree(repo, &sources::Tree::new())?))
                .await?
        };
        let now = now();
        let row = CopyRow {
            id,
            project_id: p.id.clone(),
            base_revision_id: base,
            mode: if managed {
                "managed"
            } else if local {
                "local"
            } else {
                "portable"
            }
            .into(),
            state: if local { "preparing" } else { "open" }.into(),
            generation: 0,
            request_hash: hash,
            tree_oid,
            last_edit_hash: None,
            created_at: now,
            updated_at: now,
        };
        self.recheck(local || import).await?;
        self.repo.open(&p, row).await
    }
    async fn open(&self, a: args::Open, hash: String) -> Result<Value> {
        ensure!(
            self.access.operations.contains(&"apps_project_read"),
            "apps.unavailable"
        );
        let mut c = self.prepare(a, hash).await?;
        let local = c.mode == "local";
        if local {
            self.local()?;
        }
        if c.state == "kept" {
            self.recheck(local).await?;
            c = self.repo.transition(&c, "open", now()).await?;
        }
        if c.state == "preparing" && local {
            let oid = sources::oid(&c.tree_oid)?;
            let path = self.root.join(&c.id);
            self.recheck(true).await?;
            self.writer()?
                .run(move |repo| sources::checkout(repo, &path, &sources::entries(repo, oid)?))
                .await?;
            self.recheck(true).await?;
            c = self.repo.transition(&c, "open", now()).await?;
        }
        ensure!(c.state == "open", "apps.copy_unavailable");
        let mut out = draft(&c);
        if local {
            let path = self.root.join(&c.id);
            ensure!(
                path.is_dir() && !path.symlink_metadata()?.is_symlink(),
                "apps.source_unavailable"
            );
            out["gateway_directory"] = json!(path);
        }
        Ok(out)
    }

    async fn read(&self, a: args::Read) -> Result<Value> {
        let (tree_oid, mut result) = match (&a.copy_id, &a.revision_id) {
            (Some(key), None) => {
                let c = self.copy(&a.project_id, key).await?;
                #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
                if c.mode == "managed" {
                    return super::environment::read(
                        self.handler,
                        &self.access,
                        &c,
                        a.path,
                        a.offset.unwrap_or(0),
                        draft(&c),
                    )
                    .await;
                }
                Self::portable(&c)?;
                (c.tree_oid.clone(), draft(&c))
            }
            (None, Some(key)) => {
                let rev = self
                    .repo
                    .revision(&a.project_id, key)
                    .await?
                    .context("apps.revision_unavailable")?;
                (rev.tree_oid.clone(), saved(&rev))
            }
            _ => anyhow::bail!("apps.invalid_copy"),
        };
        let offset = a.offset.unwrap_or(0);
        let store = sources::Store::new(&self.root, &a.project_id);
        store
            .run(move |repo| {
                let id = sources::oid(&tree_oid)?;
                if let Some(path) = a.path {
                    validate_path(&path)?;
                    let entry = repo
                        .find_tree(id)?
                        .lookup_entry_by_path(&path)?
                        .context("apps.source_unavailable")?;
                    use gix::objs::tree::EntryKind;
                    ensure!(
                        matches!(
                            entry.mode().kind(),
                            EntryKind::Blob | EntryKind::BlobExecutable
                        ),
                        "apps.invalid_path"
                    );
                    let executable = entry.mode().kind() == EntryKind::BlobExecutable;
                    let bytes = sources::blob(repo, entry.object_id())?;
                    ensure!(offset <= bytes.len(), "apps.invalid_path");
                    let mut end = (offset + 4096).min(bytes.len());
                    if let Ok(text) = std::str::from_utf8(&bytes) {
                        ensure!(text.is_char_boundary(offset), "apps.invalid_path");
                        while !text.is_char_boundary(end) {
                            end -= 1;
                        }
                        result["text"] = json!(&text[offset..end]);
                    } else {
                        result["base64"] = json!(STANDARD.encode(&bytes[offset..end]));
                    }
                    result["executable"] = json!(executable);
                    result["next_offset"] = json!((end < bytes.len()).then_some(end));
                } else {
                    let tree = sources::entries(repo, id)?;
                    ensure!(offset <= tree.len(), "apps.invalid_path");
                    let paths = tree.keys().skip(offset).take(12).collect::<Vec<_>>();
                    let end = offset + paths.len();
                    result["files"] = json!(paths);
                    result["next_offset"] = json!((end < tree.len()).then_some(end));
                }
                Ok(result)
            })
            .await
    }

    async fn edit(&self, a: args::Edit, hash: String) -> Result<Value> {
        ensure!(
            !a.request_id.trim().is_empty() && a.request_id.len() <= 128,
            "apps.invalid_copy"
        );
        let c = self.copy(&a.project_id, &a.copy_id).await?;
        if c.last_edit_hash.as_ref() == Some(&hash) {
            return Ok(draft(&c));
        }
        ensure!(c.generation == a.generation, "apps.copy_changed");
        validate_path(&a.path)?;
        let bytes = match (a.text, a.base64, a.delete.unwrap_or(false)) {
            (None, None, true) => None,
            (Some(text), None, false) => Some(text.into_bytes()),
            (None, Some(binary), false) => {
                Some(STANDARD.decode(binary).context("apps.invalid_copy")?)
            }
            _ => anyhow::bail!("apps.invalid_copy"),
        };
        #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
        if c.mode == "managed" {
            super::environment::edit(
                self.handler,
                &self.access,
                &c,
                a.path,
                bytes,
                a.expected_sha256,
                a.executable,
            )
            .await?;
            self.recheck(false).await?;
            return Ok(draft(
                &self.repo.edit(&c, hash, c.tree_oid.clone(), now()).await?,
            ));
        }
        Self::portable(&c)?;
        let base = sources::oid(&c.tree_oid)?;
        let tree_oid = self
            .writer()?
            .run(move |repo| {
                let tree = sources::edit(repo, base, &a.path, bytes, a.executable)?;
                sources::stage(repo, tree)
            })
            .await?;
        self.recheck(false).await?;
        Ok(draft(&self.repo.edit(&c, hash, tree_oid, now()).await?))
    }

    async fn save(&self, a: args::Save, hash: String) -> Result<Value> {
        let p = self.repo.get(&a.project_id).await?;
        let id = key(
            "rev",
            &serde_json::to_string(&(&p.id, &a.copy_id))?,
            &a.request_id,
        )?;
        if let Some(old) = self.repo.revision(&p.id, &id).await? {
            ensure!(old.request_hash == hash, "apps.request_conflict");
            return Ok(saved(&old));
        }
        let c = self.copy(&p.id, &a.copy_id).await?;
        ensure!(
            c.generation == a.generation && c.state == "open",
            "apps.copy_changed"
        );
        ensure!(
            !a.message.trim().is_empty() && a.message.len() <= 512,
            "apps.invalid_revision"
        );
        let expected = a.expected_head.or_else(|| c.base_revision_id.clone());
        ensure!(
            !a.preserve_head || (c.base_revision_id.is_some() && c.base_revision_id == expected),
            "apps.invalid_revision"
        );
        if !a.preserve_head && p.head_revision_id != expected {
            return Ok(conflict(&p, &c));
        }
        let local = c.mode == "local";
        if local {
            self.local()?;
        } else if c.mode != "managed" {
            Self::portable(&c)?;
        }
        ensure!(
            a.file_manifest.is_none() || (c.mode == "managed" && a.files.is_none()),
            "apps.invalid_copy"
        );
        let managed: Option<gix::ObjectId> = if c.mode == "managed" {
            #[cfg(all(target_os = "macos", target_arch = "x86_64"))]
            anyhow::bail!("apps.unavailable");
            #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
            Some(
                super::environment::capture(
                    self.handler,
                    &self.access,
                    &c,
                    self.writer()?,
                    a.files.clone().unwrap_or_default(),
                    a.file_manifest.clone(),
                )
                .await?,
            )
        } else {
            None
        };
        let parent = if let Some(key) = &expected {
            let rev = self
                .repo
                .revision(&p.id, key)
                .await?
                .context("apps.revision_unavailable")?;
            Some(sources::oid(&rev.commit_oid)?)
        } else {
            None
        };
        let path = self.root.join(&c.id);
        let source = (self.local().is_ok() && p.source_commit.is_some()).then(|| p.clone());
        let current = sources::oid(&c.tree_oid)?;
        let message = a.message.clone();
        let side_revision = a.preserve_head.then(|| id.clone());
        let (tree_oid, commit_oid, exact) = self
            .writer()?
            .run(move |repo| {
                let tree_id = if let Some(id) = managed {
                    id
                } else if local {
                    let files = a.files.context("apps.selection_required")?;
                    let tree = sources::capture(repo, &path, &files, true)?;
                    sources::write_tree(repo, &tree)?
                } else if let Some(files) = a.files {
                    ensure!(files.len() <= MAX_FILES, "apps.project_limit");
                    let mut tree = sources::entries(repo, current)?;
                    let mut selected = sources::Tree::new();
                    for path in files {
                        selected.insert(
                            path.clone(),
                            tree.remove(&path).context("apps.invalid_path")?,
                        );
                    }
                    sources::write_tree(repo, &selected)?
                } else {
                    current
                };
                ensure!(
                    repo.find_tree(tree_id)?
                        .iter()
                        .next()
                        .transpose()?
                        .is_some(),
                    "apps.selection_required"
                );
                let exact = if let Some(source) = source
                    && sources::source_root(&source).is_ok()
                {
                    let tree = sources::entries(repo, tree_id)?;
                    sources::matches_commit(repo, &source, &tree).unwrap_or(false)
                } else {
                    false
                };
                let commit = sources::commit(repo, tree_id, parent, &message)?;
                if let Some(key) = side_revision {
                    sources::pin_release_revision(repo, &key, commit)?;
                }
                Ok((tree_id.to_string(), sources::stage(repo, commit)?, exact))
            })
            .await?;
        let rev = Revision {
            id,
            project_id: p.id.clone(),
            parent_id: expected,
            message: a.message,
            author_id: p.owner_id.clone(),
            request_hash: hash,
            tree_oid,
            commit_oid,
            created_at: now(),
            git_commit: if exact { p.source_commit.clone() } else { None },
            git_subdirectory: if exact { p.subdirectory.clone() } else { None },
        };
        self.recheck(local || exact).await?;
        match self.repo.save_revision(&c, rev, a.preserve_head).await {
            Ok(row) => Ok(saved(&row)),
            Err(e) if e.to_string() == "apps.head_conflict" => {
                Ok(conflict(&self.repo.get(&p.id).await?, &c))
            }
            Err(e) => Err(e),
        }
    }

    async fn close(&self, a: args::Close) -> Result<Value> {
        let mut c = self.copy(&a.project_id, &a.copy_id).await?;
        let local = c.mode == "local";
        if local {
            self.local()?;
        }
        if (a.discard && c.state == "discarded") || (!a.discard && c.state == "kept") {
            return Ok(draft(&c));
        }
        self.recheck(local).await?;
        #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
        if c.mode == "managed" {
            super::environment::before_close(self.handler, &self.access, &c, a.discard).await?;
        }
        if a.discard && (local || c.mode == "managed") && c.state != "discarding" {
            let identity = super::super::dev::source_identity(
                &self.handler.context.workspace_id,
                &self.root.canonicalize()?.join(&c.id),
            );
            ensure!(
                self.handler
                    .processor
                    .crud_store
                    .find_plugin_by_upload(&identity)
                    .await?
                    .is_none(),
                "apps.dev_copy_registered"
            );
        }
        if c.state != "discarding" {
            ensure!(a.generation == c.generation, "apps.copy_changed");
            c = self
                .repo
                .transition(&c, if a.discard { "discarding" } else { "kept" }, now())
                .await?;
        }
        if c.state == "discarding" {
            ensure!(a.discard, "apps.copy_changed");
            #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
            if c.mode == "managed" {
                super::environment::discard(self.handler, &self.access, &c).await?;
            }
            let tree = sources::oid(&c.tree_oid)?;
            self.writer()?
                .run(move |repo| sources::stage(repo, tree))
                .await?;
            if local || c.mode == "managed" {
                let path = self.root.join(&c.id);
                tokio::task::spawn_blocking(move || sources::discard(&path)).await??;
            }
            c = self.repo.transition(&c, "discarded", now()).await?;
        }
        Ok(draft(&c))
    }
}
fn conflict(p: &Project, c: &CopyRow) -> Value {
    json!({"saved":false,"code":"apps.head_conflict","project_id":p.id,"head_revision_id":p.head_revision_id,"base_revision_id":c.base_revision_id,"copy_id":c.id})
}

pub(super) async fn project_guard(id: &str) -> tokio::sync::MutexGuard<'static, ()> {
    static LOCKS: [tokio::sync::Mutex<()>; 64] = [const { tokio::sync::Mutex::const_new(()) }; 64];
    let stripe = id.bytes().fold(0usize, |n, b| (n * 31 + b as usize) % 64);
    LOCKS[stripe].lock().await
}

pub(super) async fn run(
    handler: &AppsHandler,
    name: &str,
    access: Access,
    request: Request,
) -> Result<Value> {
    // Bound concurrent filesystem work independently of the DB pools.
    static CAPACITY: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);
    let _capacity = CAPACITY.try_acquire().context("apps.project_busy")?;
    let repo = handler.processor.crud_store.app_projects(
        &handler.context.workspace_id,
        access.principal.principal_id.as_str(),
    );
    let root = handler
        .processor
        .artifact_runtime_home
        .join("app-projects")
        .join(sources::hash(handler.context.workspace_id.as_bytes()));
    let mut s = Session {
        handler,
        repo,
        name,
        access,
        root,
        writer: None,
    };
    // Serialize filesystem lifecycle transitions for a copy. Unrelated projects
    // share only bounded stripes. PostgreSQL fences publication across writers.

    let lock = match &request {
        Request::Open(a) => Some(&a.project_id),
        Request::Edit(a) => Some(&a.project_id),
        Request::Get(a) if a.copy_id.is_some() => Some(&a.project_id),
        Request::Close(a) => Some(&a.project_id),
        Request::Save(a) => Some(&a.project_id),
        _ => None,
    };
    let _guard = if let Some(id) = lock {
        Some(project_guard(id).await)
    } else {
        None
    };
    s.recheck(false).await?;
    let project_id = lock
        .filter(|_| !matches!(&request, Request::Get(_)))
        .cloned();
    if let Some(id) = &project_id {
        s.repo.get(id).await?;
        let mut store = sources::Store::new(&s.root, id);
        store.lock().await?;
        s.writer = Some(store);
        s.reconcile(id).await?;
    }
    let result = match request {
        Request::List(a) => {
            let mut rows = s.repo.list(a.after.as_deref()).await?;
            let more = rows.len() > PAGE as usize;
            rows.truncate(PAGE as usize);
            json!({"projects":rows.iter().map(info).collect::<Vec<_>>(),"next_after":rows.last().filter(|_|more).map(|p|&p.id)})
        }
        Request::History(a) => {
            let mut rows = s.repo.history(&a.project_id, a.after.as_deref()).await?;
            let more = rows.len() > PAGE as usize;
            rows.truncate(PAGE as usize);
            json!({"revisions":rows.iter().map(saved).collect::<Vec<_>>(),"next_after":rows.last().filter(|_|more).map(|r|&r.id)})
        }
        Request::Get(a) => {
            s.get(
                &a.project_id,
                a.copy_id.as_deref(),
                a.after_release.as_deref(),
            )
            .await?
        }
        Request::Read(a) => {
            let _reader = project_guard(&a.project_id).await;
            s.read(a).await?
        }
        Request::Create(a) => {
            let h = fingerprint(&a)?;
            s.create(a, h).await?
        }
        Request::Open(a) => {
            let h = fingerprint(&a)?;
            s.open(a, h).await?
        }
        Request::Edit(a) => {
            let h = fingerprint(&a)?;
            s.edit(a, h).await?
        }
        Request::Save(a) => {
            let h = fingerprint(&a)?;
            s.save(a, h).await?
        }
        Request::Close(a) => s.close(a).await?,
        Request::Detach(a) => info(&s.repo.detach(&a.project_id, now()).await?),
    };
    if let Some(id) = &project_id {
        s.reconcile(id).await?;
    }
    s.recheck(result.get("gateway_directory").is_some() || result.get("directory").is_some())
        .await?;
    Ok(result)
}

fn fingerprint<T: serde::Serialize>(args: &T) -> Result<String> {
    Ok(sources::hash(&serde_json::to_vec(args)?))
}

#[cfg(test)]
pub(super) fn sample(name: &str) -> Value {
    match name {
        "apps_projects_list" => json!({}),
        "apps_project_get" | "apps_project_history" | "apps_project_detach" => {
            json!({"project_id":"p"})
        }
        "apps_project_create" => json!({"request_id":"r","name":"n"}),
        "apps_project_open" => json!({"project_id":"p","request_id":"r"}),
        "apps_project_read" => json!({"project_id":"p","copy_id":"c"}),
        "apps_project_edit" => {
            json!({"project_id":"p","copy_id":"c","request_id":"r","generation":0,"path":"a","text":"a"})
        }
        "apps_project_save" => {
            json!({"project_id":"p","copy_id":"c","request_id":"r","generation":1,"message":"m"})
        }
        "apps_project_close" => {
            json!({"project_id":"p","copy_id":"c","generation":1,"discard":false})
        }
        _ => panic!("unexpected Apps operation"),
    }
}
