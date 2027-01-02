//! A delivery is an ordinary App upload with a durable initiating owner.
//! Only a short-lived, turn-bound proof authorizes the HTTP byte stream.
use super::*;
use crate::message::{
    apps::storage::AppStorage,
    now_timestamp_secs as now,
    package_delivery::{
        self as delivery,
        upload::{
            UPLOAD_STATUS_ABORTED, UPLOAD_STATUS_FINALIZED, UPLOAD_STATUS_RECEIVING, append_chunk,
            is_lower_hex_sha256, sha256_file_cancellable,
        },
    },
    skills::sanitize_workspace_id_component,
};
use anyhow::{Context, bail};
use pioneer_crud::{PackageUploadOwner, SkillUploadSessionRecord as Upload};
use pioneer_protocol::{SkillArchiveFormat, SkillUploadPurpose, app_packages as args};
use std::path::{Path, PathBuf};

mod archive;
mod deferred;

operations! {
    Prepare, "apps_package_prepare", "Stage a finished App directory or tar.gz. Use an absolute Gateway path for local_package_prepare, or a project-relative source_path with stopped env_id, generation, project_id and revision_id. Use a fresh request_id per build. Optional project_id and revision_id must be supplied together.";
    UploadStart, "apps_package_upload_start", "Start or resume a remote tar.gz. Supply byte length, lowercase SHA-256 and proof_sha256 of a fresh sender secret. Send bytes directly with HTTP PUT. See agent-development. Never send secrets or bytes here.";
    UploadFinish, "apps_package_upload_finish", "Verify the complete upload and freeze the package for preview.";
    Get, "apps_package_get", "Check your package status, accepted byte offset, digest and expiry.";
    Discard, "apps_package_discard", "Abort a transfer or remove a staged package without changing any installation.";
    Preview, "apps_preview", "Validate a finalized package. Omit both target fields for a new App. For an update pass app_id and expected_revision from apps_get. Does not install or run code.";
    Install, "apps_install", "Install and start the exact package checked by apps_preview. Supply package.fingerprint. Retry with the identical pair after a lost response. Check installed and runtime separately.";
    Start, "apps_start", "Start or retry an enabled installed App by installation ID. Check runtime.state and diagnostics.";
    Open, "apps_open", "Get an Open button for an App with a UI. Append message_action verbatim after a blank line at the end of your reply. The user opens it on their device.";
    Update, "apps_update", "Apply the exact previewed package_id and expected_fingerprint to app_id at expected_revision. Review confirm_changes_required before accepting changes to components, authorizations or resources. Set apply_when_idle to hand off a busy App to the Gateway and finish this turn. Retry identical arguments after interruption.";
    UpdatesList, "apps_updates_list", "List your pending updates in this workspace, optionally for app_id. Continue with next_after.";
    UpdateGet, "apps_update_get", "Read the current state, release and delivery outcome of your update_id.";
    UpdateCancel, "apps_update_cancel", "Cancel your queued update before activation begins.";
    UpdateResume, "apps_update_resume", "Authorize your paused update from a new turn. Supply the exact installation, revision, fingerprint and confirmation from the original preview.";
    ReleasesList, "apps_releases_list", "List App releases newest first, including failed activation attempts. Pass next_before_revision as before_revision for the next page.";
    ReleaseGet, "apps_release_get", "Read a release and its source revision when permitted. Only current=true identifies the active release.";
}

const START: &str = "apps_package_upload_start";
#[derive(Clone)]
pub(in crate::message) struct UploadGrant {
    context: TurnToolContext,
    proof_hash: String,
    principal: String,
}

pub(super) fn describe(row: &Upload) -> Value {
    let PackageUploadOwner::Agent {
        project_id,
        revision_id,
        ..
    } = &row.owner
    else {
        unreachable!("agent ownership checked")
    };
    json!({"package_id":row.upload_id,"status":row.status,"received_bytes":row.received_bytes,
        "compressed_size_bytes":row.compressed_size_bytes,"sha256":row.sha256,
        "expires_at_unix":row.expires_at_unix,"project_id":project_id,"revision_id":revision_id})
}

pub(super) fn owned(row: &Upload, workspace: &str, principal: &str) -> Result<()> {
    ensure!(
        row.workspace_id == workspace
            && row.purpose == "app"
            && matches!(&row.owner,PackageUploadOwner::Agent{principal_id,..} if principal_id==principal),
        "apps.package_unavailable"
    );
    Ok(())
}
pub(super) async fn verify_archive(row: &Upload) -> Result<()> {
    let path = PathBuf::from(&row.payload_path);
    let size = row.compressed_size_bytes;
    let hash = delivery::prepare_cancellable(move |token| {
        let info = std::fs::symlink_metadata(&path).context("apps.package_unavailable")?;
        ensure!(info.is_file() && info.len() == size, "apps.package_digest");
        sha256_file_cancellable(&path, token).context("apps.package_unavailable")
    })
    .await?;
    ensure!(hash == row.sha256, "apps.package_digest");
    Ok(())
}

pub(super) fn active(row: &Upload) -> Result<()> {
    ensure!(
        row.expires_at_unix > now()
            && matches!(
                row.status.as_str(),
                UPLOAD_STATUS_RECEIVING | UPLOAD_STATUS_FINALIZED
            ),
        "apps.package_expired"
    );
    Ok(())
}

fn diagnostic(code: &str) -> Option<Value> {
    let message = match code {
        pioneer_protocol::APPS_UNSUPPORTED_HOST_PLATFORM => {
            "This Gateway cannot run this App platform."
        }
        "apps.slug_conflict" => "This App is already installed. Inspect it with apps_list.",
        "apps.storage_recovering" => "The installer is busy. Retry the same request.",
        "apps.fingerprint_mismatch" => {
            "The release does not match the expected fingerprint. Preview the intended package again."
        }
        "apps.install_failed" | "plugins.install_failed" => {
            "Installation failed. Check Apps inventory before preparing a fresh package."
        }
        "apps.not_startable" => {
            "The App is disabled, in development or has an unfinished operation. Inspect apps_get."
        }
        "apps.package_reserved" => "Cancel the pending update before discarding this package.",
        "apps.update_applying" => {
            "Activation has started. Check the release before taking further action."
        }
        "apps.in_use" => {
            "An agent is using this app. Retry with apply_when_idle=true and finish your turn."
        }
        "plugins.confirm_changes" => {
            "Review component, authorization and resource changes in apps_preview before confirming."
        }
        "apps.request_unavailable" => "Check the update ID, workspace and initiating user.",
        "apps.update_unavailable" => {
            "Use the original installation channel. Development and registry apps require their own update path."
        }
        "apps.update_failed" => {
            "Check the app and release status before retrying the same request."
        }
        "apps.release_unavailable" => "Check the app and release IDs in this workspace.",
        "plugins.stale_or_upload_unavailable" => {
            "Refresh the app revision and verify that the staged package is still available."
        }
        "apps.busy" => "An operation is in progress. Retry with the same ID.",
        "apps.invalid_transfer" => {
            "Use a new request_id for each build, a positive size within archive_bytes and two lowercase SHA-256 values."
        }
        "apps.local_unavailable" => {
            "Use a remote upload or a full-access local turn with an absolute Gateway path."
        }
        "apps.source_unavailable" => {
            "Check the release path. Use readable regular files and directories without links or private state."
        }
        "apps.package_limit" => {
            "Reduce the archive, entry sizes, entry count or depth to the limits in apps_capabilities."
        }
        "apps.invalid_archive" => {
            "Supply a gzip tar with one App root, regular files and directories. Check paths, modes and package limits."
        }
        "apps.package_rejected" | "plugins.package_rejected" => {
            "Check app.json and the referenced files against the manifest guide. Prepare the corrected release with a new request_id."
        }
        "apps.package_expired" => {
            "This package expired or was discarded. Start again with a new request_id."
        }
        "apps.package_incomplete" => {
            "Resume with the same request_id at received_bytes, then finish."
        }
        "apps.package_digest" => {
            "Size or SHA-256 mismatch. Discard this package and upload a fresh build."
        }
        "apps.request_conflict" => {
            "The saved request differs. Retry the original arguments or prepare a new package."
        }
        "apps.revision_unavailable" => {
            "Supply an accessible project_id and revision_id together or omit both."
        }
        "apps.preview_target" => {
            "Pass app_id and expected_revision together for updates or omit both for a new installation."
        }
        "plugins.stale" => "Refresh apps_get and preview against the current revision.",
        "plugins.busy" | "package_delivery.busy" | "apps.install_busy" => {
            "The Gateway is busy. Retry the operation."
        }
        "plugins.fingerprint_changed" => {
            "Preview this package again and verify its fingerprint before updating."
        }
        "plugins.package_changed" | "plugins.use_continue_or_remove" => {
            "Resolve the pending installation or restore the original package before previewing."
        }
        "apps.slug_immutable" => {
            "Choose an installation with this package slug or preview a fresh install."
        }
        "plugins.inventory_failed" => {
            "Refresh the installed App and verify the existing files before retrying."
        }
        "apps.registry_update_required" => "Use the registry to update this installation.",
        "apps.disk_capacity" | "apps.disk_capacity_unavailable" => {
            "Check free space and permissions on Gateway storage before retrying."
        }
        "apps.package_root_too_long" => "Use a shorter Gateway storage path.",
        "apps.package_unavailable" | "plugins.not_found" => {
            "Check the package and installation IDs in the current workspace."
        }
        _ => return None,
    };
    Some(json!({"ok":false,"code":code,"message":message}))
}

fn app_marker(workspace: &str, id: &str) -> String {
    format!("[[pioneer-app:{workspace}:{id}]]")
}

pub(super) fn open_action(workspace: &str, id: &str, app: &Value) -> Result<Value> {
    if app["metadata"]["app"]["has_ui"] != true {
        return Ok(json!({"ok":false,"code":"apps.no_ui","app_id":id}));
    }
    ensure!(
        app["enabled"] == true && app["state"] == "installed",
        "apps.not_startable"
    );
    Ok(json!({"ok":true,"app_id":id,"message_action":app_marker(workspace,id)}))
}

#[test]
fn open_action_does_not_forward_app_metadata_or_view_credentials() {
    let mut app = json!({"metadata":{"app":{"has_ui":true}},"enabled":true,"state":"installed","url":"private"});
    assert_eq!(
        open_action("workspace", "app", &app).unwrap(),
        json!({"ok":true,"app_id":"app","message_action":"[[pioneer-app:workspace:app]]"})
    );
    let original = open_action("workspace", "app", &app).unwrap();
    app["revision"] = json!(8);
    app["release"] = json!({"release_id":"new-release","version":"2.0.0"});
    assert_eq!(original, open_action("workspace", "app", &app).unwrap());
    app["enabled"] = json!(false);
    assert!(open_action("workspace", "app", &app).is_err());
    app["metadata"]["app"]["has_ui"] = json!(false);
    assert_eq!(
        open_action("workspace", "app", &app).unwrap()["code"],
        "apps.no_ui"
    );
}

pub(super) async fn run(
    handler: &AppsHandler,
    name: &str,
    access: Access,
    request: Request,
) -> Result<Value> {
    let session = Session {
        managed: matches!(&request,Request::Prepare(a) if a.env_id.is_some()),
        handler,
        name,
        access,
    };
    let update = matches!(&request, Request::Preview(a) if a.app_id.is_some());
    if update {
        handler.authorize("apps_get").await?;
    }
    let result = session.execute(request).await;
    if update {
        handler.authorize("apps_get").await?;
    }
    session.recheck().await?;
    match result {
        Ok(v) => Ok(v),
        Err(e) => {
            let code = e.to_string();
            let diagnostic = match AppStorage::disk_error(&e) {
                Some(disk) => diagnostic(disk),
                None => diagnostic(&code),
            };
            diagnostic.ok_or(e)
        }
    }
}

struct Session<'a> {
    managed: bool,
    handler: &'a AppsHandler,
    name: &'a str,
    access: Access,
}
impl Session<'_> {
    fn principal(&self) -> &str {
        self.access.principal.principal_id.as_str()
    }
    fn workspace(&self) -> &str {
        &self.handler.context.workspace_id
    }
    async fn recheck(&self) -> Result<()> {
        let access = self.handler.authorize(self.name).await?;
        ensure!(
            access.principal.principal_id == self.access.principal.principal_id,
            "apps.unavailable"
        );
        if self.name == "apps_package_prepare" && self.managed {
            self.handler.authorize("apps_env_get").await?;
        } else if self.name == "apps_package_prepare" {
            ensure!(access.local && self.access.local, "apps.local_unavailable");
        }
        Ok(())
    }
    async fn status(&self, id: &str) -> Result<Value> {
        let info = self
            .handler
            .processor
            .app_runtime_info_for(self.workspace(), id, false)
            .await?;
        Ok(
            json!({"state":info.state,"execution_id":info.execution_id,"diagnostic":info.diagnostic.as_deref().map(notice)}),
        )
    }
    async fn installation(&self, id: &str, replayed: bool) -> Result<Value> {
        let app = self.handler.app_details(&self.access, id, false).await?;
        let installed = app["state"] == "installed";
        let runtime = self.status(id).await?;
        Ok(
            json!({"ok":installed,"installed":installed,"app_id":id,"replayed":replayed,"runtime":runtime,"app":app}),
        )
    }
    async fn start(&self, id: &str) -> Result<Value> {
        let processor = &self.handler.processor;
        let _guard = processor
            .plugin_mutation_lock(id)
            .await
            .try_lock_owned()
            .map_err(|_| anyhow::anyhow!("apps.busy"))?;
        let parent = processor
            .crud_store
            .find_package_installation(id)
            .await?
            .filter(|p| p.kind == PackageKind::App && p.workspace_id == self.workspace())
            .context("plugins.not_found")?;
        ensure!(
            parent.enabled && parent.execution_committed() && !super::super::dev::is_dev(&parent),
            "apps.not_startable"
        );
        self.recheck().await?;
        if let Some(manifest) = parent.app_manifest_json.as_deref()
            && pioneer_apps::AppManifest::parse(manifest.as_bytes())?
                .runtime()
                .is_none()
        {
            return Ok(
                json!({"ok":true,"app_id":id,"installed":true,"managed_runtime":false,"runtime":self.status(id).await?}),
            );
        }
        let started = processor.admit_app_use_locked(&parent, true).await;
        let runtime = self.status(id).await?;
        let failure = started.as_ref().err().map(|e| notice(&e.to_string()));
        Ok(
            json!({"ok":started.is_ok() && !matches!(runtime["state"].as_str(),Some("failed"|"stopped")),"managed_runtime":true,"app_id":id,"installed":true,"runtime":runtime,"diagnostic":failure}),
        )
    }
    async fn open(&self, id: &str) -> Result<Value> {
        let app = self.handler.app_details(&self.access, id, false).await?;
        open_action(self.workspace(), id, &app)
    }
    async fn history(&self, app: &str, before: Option<i64>, id: Option<&str>) -> Result<Value> {
        let parent = self.handler.release_parent(app).await?;
        let store = &self.handler.processor.crud_store;
        if let Some(id) = id {
            let row = store
                .app_release(self.workspace(), id)
                .await?
                .filter(|r| r.app_id == app)
                .context("apps.release_unavailable")?;
            let access = self.handler.authorize(self.name).await?;
            return Ok(releases::project(&access, &parent, &row));
        }
        let mut rows = store
            .app_release_page(self.workspace(), app, before, (PAGE_SIZE + 1) as u64)
            .await?;
        let more = rows.len() > PAGE_SIZE;
        rows.truncate(PAGE_SIZE);
        let access = self.handler.authorize(self.name).await?;
        Ok(json!({
            "app_id":app,
            "releases":rows.iter().map(|r|releases::project(&access,&parent,r)).collect::<Vec<_>>(),
            "next_before_revision":rows.last().filter(|_|more).map(|r|r.base_revision)
        }))
    }

    async fn update(&self, args: &args::Update, upload: Option<&Upload>) -> Result<Value> {
        let processor = &self.handler.processor;
        let store = &processor.crud_store;
        let app = &args.app_id;
        let parent = self.handler.release_parent(app).await?;
        let replayed = upload.is_none();
        let pending = if replayed {
            let r = store
                .app_release(self.workspace(), &args.package_id)
                .await?
                .context("apps.release_unavailable")?;
            ensure!(
                r.app_id == *app
                    && r.principal_id == self.principal()
                    && r.base_revision == args.expected_revision
                    && r.base_revision > 0,
                "apps.request_conflict"
            );
            ensure!(
                r.fingerprint == args.expected_fingerprint,
                "apps.fingerprint_mismatch"
            );
            matches!(
                r.state.as_str(),
                "updating" | "interrupted" | "recovery_failed"
            )
        } else {
            ensure!(parent.revision == args.expected_revision, "plugins.stale");
            true
        };

        let mut failure = None;
        if pending {
            self.recheck().await?;
            let result = processor
                .update_agent_app(
                    self.handler,
                    &self.access.principal,
                    self.workspace(),
                    args,
                    upload,
                    parent.revision,
                )
                .await;
            if let Err(err) = result {
                if err.error.message == "apps.unchanged" {
                    return Ok(
                        json!({"ok":true,"app_id":app,"updated":false,"unchanged":true,"replayed":false,
                        "app":self.handler.app_details(&self.access,app,false).await?,"runtime":self.status(app).await?}),
                    );
                }
                failure = Some(
                    diagnostic(&err.error.message)
                        .unwrap_or_else(|| json!({"ok":false,"code":"apps.update_failed"})),
                );
            }
        }
        let Some(receipt) = store
            .app_release(self.workspace(), &args.package_id)
            .await?
            .filter(|r| {
                r.app_id == *app
                    && r.principal_id == self.principal()
                    && r.fingerprint == args.expected_fingerprint
                    && r.base_revision == args.expected_revision
            })
        else {
            return Ok(failure.unwrap_or_else(|| json!({"ok":false,"code":"apps.update_failed"})));
        };
        if let Some(upload) = upload {
            let _ = processor.cleanup_upload_artifacts(upload).await;
        }
        let current = self.handler.release_parent(app).await?;
        let details = self.handler.app_details(&self.access, app, false).await?;
        let access = self.handler.authorize(self.name).await?;
        let updated = receipt.state == "installed";
        let mut response = json!({
            "ok":updated, "updated":updated,"app_id":app,"replayed":replayed,
            "release":releases::project(&access,&current,&receipt),
            "app":details,"runtime":self.status(app).await?
        });
        if !updated {
            response["code"] = json!(match receipt.state.as_str() {
                "rolled_back" => "apps.activation_rolled_back",
                "recovery_failed" => "apps.recovery_failed",
                _ => "apps.update_pending",
            });
            if let Some(reason) = failure {
                response["reason"] = reason;
            }
        }
        Ok(response)
    }

    async fn execute(&self, request: Request) -> Result<Value> {
        let processor = &self.handler.processor;
        let id = match &request {
            Request::UpdatesList(a) => return self.updates(a).await,
            Request::UpdateGet(a) => return self.inspect(&a.update_id).await,
            Request::UpdateCancel(a) => return self.control(&a.update_id, None).await,
            Request::UpdateResume(a) => return self.control(&a.update_id, Some(a)).await,
            Request::Prepare(a) => {
                if let Some(env) = &a.env_id {
                    #[cfg(all(target_os = "macos", target_arch = "x86_64"))]
                    bail!("apps.unavailable");
                    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
                    {
                        let file = super::environment::package(self.handler, &self.access, &a, env)
                            .await?;
                        let hash = delivery::prepare_cancellable(move |token| {
                            Ok::<_, anyhow::Error>((
                                sha256_file_cancellable(file.path(), token)?,
                                file,
                            ))
                        })
                        .await?;
                        return self
                            .stage(
                                &a.request_id,
                                None,
                                None,
                                &a.project_id,
                                &a.revision_id,
                                Some((hash.0, hash.1, sources::hash(&serde_json::to_vec(&a)?))),
                            )
                            .await;
                    }
                }
                ensure!(a.generation.is_none(), "apps.invalid_copy");
                ensure!(
                    self.access.local && Path::new(&a.source_path).is_absolute(),
                    "apps.local_unavailable"
                );
                return self
                    .stage(
                        &a.request_id,
                        Some(PathBuf::from(&a.source_path)),
                        None,
                        &a.project_id,
                        &a.revision_id,
                        None,
                    )
                    .await;
            }
            Request::UploadStart(a) => {
                ensure!(
                    is_lower_hex_sha256(&a.proof_sha256)
                        && is_lower_hex_sha256(&a.sha256)
                        && a.proof_sha256 != a.sha256
                        && (1..=pioneer_apps::MAX_UPLOAD_ARCHIVE_BYTES as u64)
                            .contains(&a.compressed_size_bytes),
                    "apps.invalid_transfer"
                );
                return self
                    .stage(
                        &a.request_id,
                        None,
                        Some(a),
                        &a.project_id,
                        &a.revision_id,
                        None,
                    )
                    .await;
            }
            Request::Update(a) => {
                ensure!(
                    a.expected_revision > 0
                        && !a.app_id.trim().is_empty()
                        && !a.expected_fingerprint.is_empty(),
                    "apps.preview_target"
                );
                &a.package_id
            }
            Request::ReleasesList(a) => {
                return self.history(&a.app_id, a.before_revision, None).await;
            }
            Request::ReleaseGet(a) => {
                return self.history(&a.app_id, None, Some(&a.release_id)).await;
            }
            Request::Install(a) => &a.package_id,
            Request::Start(a) => return self.start(&a.app_id).await,
            Request::Open(a) => return self.open(&a.app_id).await,
            Request::Get(a) => &a.package_id,
            Request::Discard(a) => &a.package_id,
            Request::UploadFinish(a) => &a.package_id,
            Request::Preview(a) => &a.package_id,
        };
        ensure!(is_lower_hex_sha256(id), "apps.package_unavailable");
        let _guard = processor.acquire_skill_upload_lock(id).await;
        let store = &processor.crud_store;
        if let Some(q) = store
            .app_updates()
            .get(self.workspace(), self.principal(), id)
            .await?
        {
            if let Request::Update(a) = &request {
                ensure!(deferred::matches_request(&q, a), "apps.request_conflict");
                // A failed rollback ends this handoff. Let the same authorized
                // request use the ordinary Continue path for the recorded release.
                // Never stage the package again or enqueue another operation.
                if q.state == "recovery_failed"
                    && store.app_release(self.workspace(), id).await?.is_some()
                {
                    return Box::pin(self.update(a, None)).await;
                }
                return Ok(deferred::describe_update(&q));
            }
            if q.pending && matches!(&request, Request::Discard(_) | Request::Install(_)) {
                bail!("apps.package_reserved");
            }
        }
        if let Request::Update(a) = &request
            && store.app_release(self.workspace(), id).await?.is_some()
        {
            return Box::pin(self.update(a, None)).await;
        }
        if let Request::Install(a) = &request
            && let Some(r) = store.app_release(self.workspace(), id).await?
        {
            ensure!(
                r.base_revision == 0 && r.principal_id == self.principal(),
                "apps.package_unavailable"
            );
            ensure!(
                r.fingerprint == a.expected_fingerprint,
                "apps.fingerprint_mismatch"
            );
            self.recheck().await?;
            if matches!(r.state.as_str(), "installing" | "interrupted") {
                if let Err(e) = processor
                    .resume_agent_install(
                        self.handler,
                        &self.access.principal,
                        self.workspace(),
                        &r.app_id,
                        id,
                        &a.expected_fingerprint,
                    )
                    .await
                {
                    let mut current = self.installation(&r.app_id, true).await?;
                    if current["installed"] != true {
                        current["recovery"] = diagnostic(&e.to_string())
                            .unwrap_or_else(|| notice("operation_interrupted"));
                    }
                    return Ok(current);
                }
            }
            return self.installation(&r.app_id, true).await;
        }
        let row = store
            .find_skill_upload_session(id)
            .await?
            .context("apps.package_unavailable")?;
        owned(&row, self.workspace(), self.principal())?;
        self.recheck().await?;
        if matches!(request, Request::Discard(_)) {
            if row.status != UPLOAD_STATUS_ABORTED {
                let t = now();
                store
                    .transition_skill_upload_status(
                        id,
                        &[UPLOAD_STATUS_RECEIVING, UPLOAD_STATUS_FINALIZED],
                        UPLOAD_STATUS_ABORTED,
                        None,
                        None,
                        Some(t),
                        t,
                    )
                    .await?
                    .context("apps.package_expired")?;
            }
            processor.cleanup_upload_artifacts(&row).await?;
            return Ok(json!({"package_id":id,"status":"aborted"}));
        }
        active(&row)?;
        if matches!(request, Request::Get(_)) {
            return Ok(describe(&row));
        }
        ensure!(
            row.received_bytes == row.compressed_size_bytes,
            "apps.package_incomplete"
        );
        verify_archive(&row).await?;
        active(&row)?;
        self.recheck().await?;
        if matches!(request, Request::UploadFinish(_)) {
            if row.status == UPLOAD_STATUS_FINALIZED {
                return Ok(describe(&row));
            }
            let t = now();
            let updated = store
                .transition_skill_upload_status(
                    id,
                    &[UPLOAD_STATUS_RECEIVING],
                    UPLOAD_STATUS_FINALIZED,
                    Some(t),
                    None,
                    None,
                    t,
                )
                .await?
                .context("apps.package_expired")?;
            processor.app_upload_grants.lock().await.remove(id);
            return Ok(describe(&updated));
        }
        ensure!(
            row.status == UPLOAD_STATUS_FINALIZED,
            "apps.package_incomplete"
        );
        let proof = match &request {
            Request::Update(a) => Some((
                &a.tested_id,
                a.tested_revision,
                &a.expected_fingerprint,
                Some((a.app_id.as_str(), a.expected_revision)),
            )),
            Request::Install(a) => Some((
                &a.tested_id,
                a.tested_revision,
                &a.expected_fingerprint,
                None,
            )),
            _ => None,
        };
        if let Some((test, revision, fingerprint, target)) = proof
            && (test.is_some() || revision.is_some())
        {
            self.handler.authorize("apps_test_get").await?;
            let id = test
                .as_deref()
                .filter(|id| super::super::testing::valid(id))
                .context("apps.request_conflict")?;
            // Release admission already holds the upload. A rehearsal owns its
            // test lock first, so never wait for it here.
            let _guard = processor
                .plugin_mutation_lock(id)
                .await
                .try_lock_owned()
                .context("plugins.busy")?;
            let t = processor
                .read_test(id)
                .await?
                .context("apps.request_conflict")?;
            ensure!(
                t.workspace == self.workspace()
                    && t.owner == self.principal()
                    && t.available()
                    && t.candidate.is_none()
                    && revision == Some(t.revision)
                    && t.active
                        .as_ref()
                        .is_some_and(|r| r.package["package_id"] == row.upload_id
                            && r.package["sha256"] == row.sha256
                            && &r.fingerprint == fingerprint)
                    && t.source
                        .as_ref()
                        .is_none_or(|(app, rev)| target == Some((app.as_str(), *rev))),
                "apps.request_conflict"
            );
        }
        if let Request::Update(a) = &request {
            if a.apply_when_idle {
                return Box::pin(self.enqueue(a, &row)).await;
            }
            return Box::pin(self.update(a, Some(&row))).await;
        }
        if let Request::Install(a) = &request {
            let result = processor
                .install_agent_package(
                    self.handler,
                    &self.access.principal,
                    row.clone(),
                    &a.expected_fingerprint,
                )
                .await;
            let id = match result {
                Ok(item) => item.id,
                Err(err) => {
                    if let Some(r) = store.app_release(self.workspace(), id).await?.filter(|r| {
                        r.base_revision == 0
                            && r.principal_id == self.principal()
                            && r.fingerprint == a.expected_fingerprint
                    }) {
                        return self.installation(&r.app_id, true).await;
                    }
                    return Ok(diagnostic(&err.error.message)
                        .or_else(|| diagnostic("apps.install_failed"))
                        .unwrap());
                }
            };
            let _ = processor.cleanup_upload_artifacts(&row).await;
            return self.installation(&id, false).await;
        }
        let Request::Preview(a) = &request else {
            unreachable!()
        };
        let target = match (&a.app_id, a.expected_revision) {
            (None, None) => None,
            (Some(id), Some(rev)) if !id.trim().is_empty() && rev >= 0 => Some((id.as_str(), rev)),
            _ => bail!("apps.preview_target"),
        };
        let result = processor
            .preview_agent_package(&self.access.principal, row.clone(), target)
            .await;
        active(&row)?;
        let mut value = match result {
            Ok(mut preview) => {
                preview["ok"] = json!(true);
                preview
            }
            Err(e) => {
                let mut failure = diagnostic(&e.error.message).context("apps.unavailable")?;
                if e.error.message == "apps.package_rejected" {
                    failure["diagnostic"] = e.error.data.unwrap_or(Value::Null);
                }
                failure
            }
        };
        value["delivery"] = describe(&row);
        Ok(value)
    }

    async fn stage(
        &self,
        request: &str,
        source: Option<PathBuf>,
        remote: Option<&args::UploadStart>,
        project: &Option<String>,
        revision: &Option<String>,
        guest: Option<(String, tempfile::NamedTempFile, String)>,
    ) -> Result<Value> {
        ensure!(
            !request.trim().is_empty() && request.len() <= 128,
            "apps.invalid_transfer"
        );
        let processor = &self.handler.processor;
        let store = &processor.crud_store;
        let workspace = self.workspace();
        let principal = self.principal();
        match (project, revision) {
            (Some(p), Some(r)) => {
                ensure!(
                    self.access.operations.contains(&"apps_project_read"),
                    "apps.unavailable"
                );
                store
                    .app_projects(workspace, principal)
                    .revision(p, r)
                    .await?
                    .context("apps.revision_unavailable")?;
            }
            (None, None) => {}
            _ => bail!("apps.revision_unavailable"),
        }
        let id = sources::hash(&serde_json::to_vec(&(
            "app-upload",
            workspace,
            principal,
            request,
        ))?);
        let owner = PackageUploadOwner::Agent {
            principal_id: principal.into(),
            project_id: project.clone(),
            revision_id: revision.clone(),
            request_hash: sources::hash(&serde_json::to_vec(&(
                guest
                    .as_ref()
                    .map(|v| PathBuf::from(format!("managed:{}:{}", v.0, v.2)))
                    .as_ref()
                    .or(source.as_ref()),
                remote.map(|a| (&a.sha256, a.compressed_size_bytes)),
                project,
                revision,
            ))?),
        };
        let lock = processor.acquire_skill_upload_lock(&id).await;
        let runtime = processor
            .package_delivery_context()
            .for_package(PackageKind::App);
        let (_lock, row) = if let Some(row) = store.find_skill_upload_session(&id).await? {
            owned(&row, workspace, principal)?;
            ensure!(row.owner == owner, "apps.request_conflict");
            (lock, row)
        } else {
            // A cancelled worker can drop its cleanup asynchronously. A unique
            // subdirectory prevents it from removing a retry under the same id.
            let directory = runtime
                .upload_root
                .join(sanitize_workspace_id_component(workspace))
                .join(&id)
                .join(pioneer_protocol::generate_id(21));
            let payload = directory.join("payload.tar.gz");
            let expected = remote.map(|a| (a.compressed_size_bytes, a.sha256.clone()));
            let connection = store.database_connection();
            let signal = connection.work_signal("gateway.control");
            let change = signal
                .changing()
                .with_keys(&[pioneer_crud::GatewayControlWake::Skills.key()]);
            let (lock, mut cleanup, (size, hash)) = delivery::prepare_cancellable(move |token| {
                let (cleanup, meta) = if let Some((digest, temp, _)) = guest {
                    let size = temp.as_file().metadata()?.len();
                    ensure!(
                        (1..=pioneer_apps::MAX_UPLOAD_ARCHIVE_BYTES as u64).contains(&size),
                        "apps.package_limit"
                    );
                    let out = archive::stage(&directory, None, Some((size, digest)), token)?;
                    let mut reader = delivery::preparation_reader(temp.reopen()?, token);
                    let mut dest = std::fs::OpenOptions::new()
                        .write(true)
                        .open(directory.join("payload.tar.gz"))?;
                    ensure!(
                        std::io::copy(&mut reader, &mut dest)? == size,
                        "apps.source_changed"
                    );
                    dest.sync_all()?;
                    out
                } else {
                    archive::stage(&directory, source, expected, token)?
                };
                Ok((lock, cleanup, meta))
            })
            .await?;
            change.completed(true);
            self.recheck().await?;
            if project.is_some() {
                self.handler.authorize("apps_project_read").await?;
            }
            let t = now();
            let frozen = remote.is_none();
            let row = Upload {
                upload_id: id.clone(),
                workspace_id: workspace.into(),
                owner,
                purpose: SkillUploadPurpose::App.as_str().into(),
                file_name: "app.tar.gz".into(),
                status: if frozen {
                    UPLOAD_STATUS_FINALIZED
                } else {
                    UPLOAD_STATUS_RECEIVING
                }
                .into(),
                archive_format: SkillArchiveFormat::TarGz.as_str().into(),
                compressed_size_bytes: size,
                received_bytes: if frozen { size } else { 0 },
                sha256: hash,
                payload_path: payload.to_string_lossy().into_owned(),
                created_at_unix: t,
                expires_at_unix: t
                    .saturating_add(runtime.upload_ttl_secs.try_into().unwrap_or(3600)),
                finalized_at_unix: frozen.then_some(t),
                consumed_at_unix: None,
                aborted_at_unix: None,
            };
            // The existing control worker reconciles abandoned directories after dispatch.
            cleanup.preserve();
            store.insert_skill_upload_session(&row).await?;
            (lock, row)
        };
        active(&row)?;
        let mut response = describe(&row);
        if self.managed {
            response["source_binding"] = json!("matched_revision");
        }
        if let Some(a) = remote
            && row.status == UPLOAD_STATUS_RECEIVING
        {
            self.recheck().await?;
            processor.app_upload_grants.lock().await.insert(
                id.clone(),
                UploadGrant {
                    context: self.handler.context.clone(),
                    principal: principal.into(),
                    proof_hash: a.proof_sha256.clone(),
                },
            );
            response["transfer"] = json!({"path":format!("/storage/app-packages/{id}"),
                "loopback_port":processor.app_view_local_port(),"chunk_bytes":runtime.upload_max_chunk_size_bytes});
        }
        Ok(response)
    }
}

impl MessageProcessor {
    /// A token authorizes only appending to one receiving payload, never inspection,
    /// finalization or installation. A fresh start rotates it under the same lock.
    pub(crate) async fn receive_app_package_chunk(
        self: &Arc<Self>,
        id: &str,
        secret: &str,
        offset: u64,
        body: axum::body::Body,
    ) -> Result<u64, axum::http::StatusCode> {
        use axum::http::StatusCode as Status;
        let denied = Status::NOT_FOUND;
        if !is_lower_hex_sha256(id) || !is_lower_hex_sha256(secret) {
            return Err(denied);
        }
        let hash = sources::hash(secret.as_bytes());
        let grant = self
            .app_upload_grants
            .lock()
            .await
            .get(id)
            .filter(|g| g.proof_hash == hash)
            .cloned()
            .ok_or(denied)?;
        let handler = AppsHandler {
            processor: self.clone(),
            context: grant.context,
            bound: vec![START],
            post_turn: false,
        };
        let session = Session {
            handler: &handler,
            managed: false,
            name: START,
            access: handler.authorize(START).await.map_err(|_| denied)?,
        };
        if session.principal() != grant.principal {
            return Err(denied);
        }
        let limit = self.package_delivery_context().upload_max_chunk_size_bytes;
        let bytes = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            axum::body::to_bytes(body, limit),
        )
        .await
        .map_err(|_| Status::REQUEST_TIMEOUT)?
        .map_err(|_| Status::PAYLOAD_TOO_LARGE)?;
        if bytes.is_empty() {
            return Err(Status::BAD_REQUEST);
        }
        let lock = self.acquire_skill_upload_lock(id).await;
        if !self
            .app_upload_grants
            .lock()
            .await
            .get(id)
            .is_some_and(|g| g.proof_hash == hash && g.context.turn_id == handler.context.turn_id)
        {
            return Err(denied);
        }
        let unavailable = Status::SERVICE_UNAVAILABLE;
        let row = self
            .crud_store
            .find_skill_upload_session(id)
            .await
            .map_err(|_| unavailable)?
            .ok_or(denied)?;
        owned(&row, session.workspace(), session.principal()).map_err(|_| denied)?;
        active(&row).map_err(|_| denied)?;
        if row.status != UPLOAD_STATUS_RECEIVING {
            return Err(denied);
        }
        session.recheck().await.map_err(|_| denied)?;
        let next = offset
            .checked_add(bytes.len() as u64)
            .filter(|n| *n <= row.compressed_size_bytes)
            .ok_or(Status::RANGE_NOT_SATISFIABLE)?;
        if offset != row.received_bytes {
            return Err(Status::CONFLICT);
        }
        let path = PathBuf::from(&row.payload_path);
        let _lock = delivery::prepare(move || {
            AppStorage::check_archive_space(&path, bytes.len() as u64)?;
            append_chunk(&path, &bytes, offset)?;
            Ok::<_, anyhow::Error>(lock)
        })
        .await
        .map_err(|_| unavailable)?
        .map_err(|e| {
            if AppStorage::disk_error(&e).is_some() {
                Status::INSUFFICIENT_STORAGE
            } else {
                unavailable
            }
        })?;
        // If the turn ended during I/O, the next authorized write truncates
        // the unacknowledged tail at the durable offset.
        session.recheck().await.map_err(|_| denied)?;
        active(&row).map_err(|_| denied)?;
        self.crud_store
            .update_skill_upload_received_bytes(id, next, now())
            .await
            .map_err(|_| unavailable)?
            .ok_or(denied)?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn package_handles_require_the_initiating_owner_workspace_and_app_purpose() {
        let mut row = Upload {
            purpose: "app".into(),
            upload_id: "a".repeat(64),
            workspace_id: "workspace".into(),
            owner: PackageUploadOwner::Agent {
                principal_id: "actor".into(),
                request_hash: "private".into(),
                project_id: Some("project".into()),
                revision_id: Some("revision".into()),
            },
            status: UPLOAD_STATUS_FINALIZED.into(),
            file_name: "app.tar.gz".into(),
            archive_format: "tar_gz".into(),
            compressed_size_bytes: 10,
            received_bytes: 10,
            sha256: "b".repeat(64),
            payload_path: "private-path".into(),
            created_at_unix: 1,
            expires_at_unix: now() + 3600,
            finalized_at_unix: Some(2),
            consumed_at_unix: None,
            aborted_at_unix: None,
        };
        assert!(owned(&row, "workspace", "actor").is_ok());
        assert!(owned(&row, "workspace", "other").is_err());
        assert!(owned(&row, "other", "actor").is_err());
        let public = describe(&row);
        assert_eq!(public["revision_id"], "revision");
        assert!(!public.to_string().contains("private"));
        assert!(active(&row).is_ok());
        row.expires_at_unix = now();
        assert!(active(&row).is_err());
        row.purpose = "plugin".into();
        assert!(owned(&row, "workspace", "actor").is_err());
        row.purpose = "app".into();
        row.owner = PackageUploadOwner::Connection(1);
        assert!(owned(&row, "workspace", "actor").is_err());
    }
}
