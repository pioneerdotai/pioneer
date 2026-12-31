//! Durable handoff from a selected Apps turn to the Gateway. Source copies
//! remain independent of the immutable upload and its installation revision.
use super::*;
use futures_util::{FutureExt, StreamExt, stream};
use pioneer_entity::app_update::Model as Update;
use std::{panic::AssertUnwindSafe, sync::Weak, time::Duration};

pub(super) fn matches_request(q: &Update, a: &args::Update) -> bool {
    q.id == a.package_id
        && q.app_id == a.app_id
        && q.expected_revision == a.expected_revision
        && q.fingerprint == a.expected_fingerprint
        && q.confirm_changes == a.confirm_changes
}

pub(super) fn describe_update(q: &Update) -> Value {
    json!({"ok":q.pending || matches!(q.state.as_str(), "completed" | "cancelled"),"update_id":q.id,"package_id":q.id,"app_id":q.app_id,
        "expected_revision":q.expected_revision,"expected_fingerprint":q.fingerprint,"confirm_changes":q.confirm_changes,
        "state":q.state,"pending":q.pending,"updated":q.state=="completed" && q.diagnostic.is_none(),
        "unchanged":q.state=="completed" && q.diagnostic.as_deref()==Some("apps.unchanged"),
        "code":q.diagnostic,"created_at":q.created_at,"updated_at":q.updated_at,"delivery":q.delivery})
}

impl Session<'_> {
    async fn request_by_id(&self, id: &str) -> Result<Update> {
        ensure!(is_lower_hex_sha256(id), "apps.request_unavailable");
        self.handler
            .processor
            .crud_store
            .app_updates()
            .get(self.workspace(), self.principal(), id)
            .await?
            .context("apps.request_unavailable")
    }

    pub(super) async fn updates(&self, a: &args::UpdatesList) -> Result<Value> {
        let mut rows = self
            .handler
            .processor
            .crud_store
            .app_updates()
            .list(
                self.workspace(),
                self.principal(),
                a.app_id.as_deref(),
                a.after,
            )
            .await?;
        let more = rows.len() > PAGE_SIZE;
        rows.truncate(PAGE_SIZE);
        Ok(
            json!({"updates":rows.iter().map(describe_update).collect::<Vec<_>>(),
            "next_after":rows.last().filter(|_|more).map(|r|r.sequence)}),
        )
    }

    pub(super) async fn inspect(&self, id: &str) -> Result<Value> {
        let q = self.request_by_id(id).await?;
        let mut result = describe_update(&q);
        result["history"] = serde_json::from_str(&q.history_json)?;
        result["sha256"] = json!(q.sha256);
        if matches!(q.state.as_str(), "rolled_back" | "recovery_failed") {
            result["activation_error"] = notice(if q.state == "rolled_back" {
                q.diagnostic.as_deref().unwrap_or("apps.activation_failed")
            } else {
                "apps.activation_failed"
            });
            if q.state == "recovery_failed" {
                result["recovery_error"] =
                    notice(q.diagnostic.as_deref().unwrap_or("apps.rollback_failed"));
            }
        }
        if self.access.operations.contains(&"apps_project_read")
            && self.access.operations.contains(&"apps_project_get")
        {
            result["project_id"] = json!(q.project_id);
            result["revision_id"] = json!(q.revision_id);
        }
        let store = &self.handler.processor.crud_store;
        if self.access.operations.contains(&"apps_release_get")
            && let Some(r) = store.app_release(self.workspace(), id).await?
            && let Some(parent) = store
                .find_package_installation(&q.app_id)
                .await?
                .filter(|p| p.workspace_id == q.workspace_id)
        {
            if q.state == "recovery_failed"
                && let Some(plan) = parent
                    .pending_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                && plan["source_upload_id"].as_str() == Some(id)
                && let Some(code) = plan["update_failure"].as_str()
            {
                result["activation_error"] = notice(code);
            }
            result["release"] = releases::project(&self.access, &parent, &r);
        }
        Ok(result)
    }

    pub(super) async fn control(
        &self,
        id: &str,
        resume: Option<&args::UpdateResume>,
    ) -> Result<Value> {
        let processor = &self.handler.processor;
        let observed = self.request_by_id(id).await?;
        ensure!(observed.state != "applying", "apps.update_applying");
        let _lock = processor.acquire_skill_upload_lock(id).await;
        let q = self.request_by_id(id).await?;
        self.recheck().await?;
        let store = &processor.crud_store;
        let queue = store.app_updates();
        let t = now();
        if let Some(a) = resume {
            ensure!(
                a.expected_revision == q.expected_revision
                    && a.expected_fingerprint == q.fingerprint
                    && a.app_id == q.app_id
                    && a.confirm_changes == q.confirm_changes,
                "apps.request_conflict"
            );
            if q.authorization_turn_id == self.handler.context.turn_id
                && q.state != "authorization_required"
            {
                return Ok(describe_update(&q));
            }
            ensure!(
                q.state == "authorization_required"
                    && q.authorization_turn_id != self.handler.context.turn_id,
                "apps.request_conflict"
            );
            self.handler
                .admit_update(self.workspace(), &self.access.principal)
                .await?;
            let parent = self.handler.release_parent(&q.app_id).await?;
            if store.app_release(self.workspace(), id).await?.is_none() {
                ensure!(parent.revision == q.expected_revision, "plugins.stale");
                let upload = store
                    .find_skill_upload_session(id)
                    .await?
                    .context("apps.package_unavailable")?;
                check_upload(&q, &upload).await?;
                self.preview_handoff(&request(&q), &upload).await?;
            }
            self.recheck().await?;
            let resumed = queue
                .transition(
                    &q,
                    "pending",
                    None,
                    t,
                    Some(t),
                    Some(&self.handler.context.turn_id),
                )
                .await?;
            Ok(describe_update(&resumed))
        } else {
            if !q.pending {
                return Ok(describe_update(&q));
            }
            ensure!(
                q.state != "applying" && store.app_release(self.workspace(), id).await?.is_none(),
                "apps.update_applying"
            );
            let cancelled = queue
                .transition(&q, "cancelled", None, t, None, None)
                .await?;
            Ok(describe_update(&cancelled))
        }
    }

    async fn preview_handoff(&self, a: &args::Update, row: &Upload) -> Result<bool> {
        let preview = self
            .handler
            .processor
            .preview_agent_package(
                &self.access.principal,
                row.clone(),
                Some((&a.app_id, a.expected_revision)),
            )
            .await
            .map_err(|e| anyhow::anyhow!("{}", e.error.message))?;
        ensure!(
            preview["package"]["fingerprint"].as_str() == Some(a.expected_fingerprint.as_str()),
            "plugins.fingerprint_changed"
        );
        ensure!(
            a.confirm_changes || preview["confirm_changes_required"] == false,
            "plugins.confirm_changes"
        );
        Ok(preview["changes"]["unchanged"] != true)
    }

    pub(super) async fn enqueue(&self, a: &args::Update, row: &Upload) -> Result<Value> {
        let processor = &self.handler.processor;
        let store = &processor.crud_store;
        let workspace = self.workspace();
        let owner = self.principal();
        let busy = store.app_has_active_agents(workspace, &a.app_id).await?;
        if !busy
            && !store
                .app_updates()
                .has_pending(workspace, &a.app_id)
                .await?
        {
            let result = Box::pin(self.update(a, Some(row))).await?;
            if result["code"] != "apps.in_use" {
                return Ok(result);
            }
        }
        ensure!(
            self.access.operations.contains(&"apps_update_get"),
            "apps.unavailable"
        );
        if !self.preview_handoff(a, row).await? {
            return Ok(json!({"ok":true,"app_id":a.app_id,"updated":false,"unchanged":true}));
        }
        let turn = &self.handler.context.turn_id;
        let context = processor
            .load_turn_execution_authorization_context(turn)
            .await?;
        let PackageUploadOwner::Agent {
            project_id,
            revision_id,
            ..
        } = &row.owner
        else {
            bail!("apps.package_unavailable")
        };
        self.recheck().await?;
        let t = now();
        let state = if busy { "waiting_for_idle" } else { "pending" };
        let q = store
            .app_updates()
            .enqueue(Update {
                sequence: 0,
                id: row.upload_id.clone(),
                workspace_id: workspace.into(),
                principal_id: owner.into(),
                thread_id: context.root_thread_id().to_owned(),
                turn_id: turn.clone(),
                authorization_turn_id: turn.clone(),
                app_id: a.app_id.clone(),
                expected_revision: a.expected_revision,
                fingerprint: a.expected_fingerprint.clone(),
                sha256: row.sha256.clone(),
                confirm_changes: a.confirm_changes,
                original_expiry: row.expires_at_unix,
                project_id: project_id.clone(),
                revision_id: revision_id.clone(),
                created_at: t,
                updated_at: t,
                state: state.into(),
                pending: true,
                due_at: Some(t),
                delivery: None,
                diagnostic: None,
                history_json: json!([{"state":state,"at":t,"authorization_turn_id":turn}])
                    .to_string(),
            })
            .await?;
        Ok(describe_update(&q))
    }
}

fn request(q: &Update) -> args::Update {
    args::Update {
        tested_id: None,
        tested_revision: None,
        package_id: q.id.clone(),
        app_id: q.app_id.clone(),
        expected_fingerprint: q.fingerprint.clone(),
        expected_revision: q.expected_revision,
        confirm_changes: q.confirm_changes,
        apply_when_idle: true,
    }
}

async fn check_upload(q: &Update, row: &Upload) -> Result<()> {
    owned(row, &q.workspace_id, &q.principal_id)?;
    ensure!(
        row.upload_id == q.id
            && row.status == UPLOAD_STATUS_FINALIZED
            && row.sha256 == q.sha256
            && matches!(&row.owner,PackageUploadOwner::Agent{project_id,revision_id,..} if project_id==&q.project_id && revision_id==&q.revision_id),
        "apps.package_digest"
    );
    verify_archive(row).await
}

impl MessageProcessor {
    // One supervised owner, bounded parallelism across installations. Wake on
    // admission or a concrete retry deadline. Empty queues have no timer.
    pub(in crate::message) async fn run_app_updates(weak: Weak<Self>) {
        let Some(owner) = weak.upgrade() else { return };
        let db = owner.crud_store.database_connection().maintenance();
        let mut changes = db.work_signal("apps.updates").subscribe();
        let mut executions = db.work_signal("tasks.lifecycle").subscribe();
        let mut installations = db.work_signal("apps.lifecycle").subscribe();
        let mut released = true;
        drop(owner);
        loop {
            let Some(owner) = weak.upgrade() else { return };
            let processor =
                owner.with_database_class(crate::message::PostgresWriteClass::Maintenance);
            drop(owner);
            let pass = AssertUnwindSafe(async {
                changes.begin_pass(&db).await?;
                executions.begin_pass(&db).await?;
                installations.begin_pass(&db).await?;
                processor.app_update_pass(released).await
            })
            .catch_unwind()
            .await;
            drop(processor);
            match pass {
                Ok(Ok(deadline)) => {
                    // Only outstanding requests need execution/installation
                    // wakeups. Drain backlogs before taking another deadline.
                    if deadline.is_some_and(|at| at <= now()) {
                        tokio::task::yield_now().await;
                    }
                    released = tokio::select! {
                        _=changes.wait(deadline)=>false,
                        _=executions.changed(),if deadline.is_some()=>true,
                        _=installations.changed(),if deadline.is_some()=>true,
                    };
                }
                _ => {
                    tracing::warn!("App update reconciliation failed");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    }

    async fn app_update_pass(self: &Arc<Self>, released: bool) -> Result<Option<i64>> {
        let queue = self.crud_store.app_updates();
        let cutoff = now();
        // A release may make a waiting request runnable before its
        // persisted fallback deadline. Never skip error or delivery backoff.
        let rows = queue
            .due(if released { cutoff + 30 } else { cutoff })
            .await?
            .into_iter()
            .filter(|q| {
                q.due_at.is_some_and(|at| at <= cutoff)
                    || matches!(q.state.as_str(), "waiting_for_idle" | "blocked")
            })
            .collect::<Vec<_>>();
        let errors = stream::iter(rows)
            .map(|q| async move {
                let result = Box::pin(self.advance_update(&q)).await;
                if result.is_err() {
                    tracing::warn!(update_id=%q.id,"App update pass will retry");
                }
                result.is_err()
            })
            .buffer_unordered(4)
            .collect::<Vec<_>>()
            .await;
        ensure!(!errors.contains(&true), "app update reconciliation failed");
        queue.deadline().await
    }

    async fn update_handler(self: &Arc<Self>, q: &Update) -> Result<(AppsHandler, Access)> {
        let (thread_id, workspace_id) = self
            .crud_store
            .get_turn_location(&q.authorization_turn_id)
            .await?
            .context("apps.unavailable")?;
        ensure!(workspace_id == q.workspace_id, "apps.unavailable");
        let handler = AppsHandler {
            processor: self.clone(),
            context: TurnToolContext {
                thread_id,
                workspace_id,
                turn_id: q.authorization_turn_id.clone(),
            },
            bound: vec!["apps_update", "apps_get", "apps_runtime_info"],
            post_turn: true,
        };
        let access = handler.authorize("apps_update").await?;
        ensure!(
            access.principal.principal_id.as_str() == q.principal_id,
            "apps.unavailable"
        );
        Ok((handler, access))
    }

    pub(in crate::message) async fn advance_update(
        self: &Arc<Self>,
        observed: &Update,
    ) -> Result<()> {
        let queue = self.crud_store.app_updates();
        let _lock = self.acquire_skill_upload_lock(&observed.id).await;
        let Some(q) = queue
            .get(&observed.workspace_id, &observed.principal_id, &observed.id)
            .await?
        else {
            return Ok(());
        };
        if &q != observed {
            return Ok(());
        }
        if !q.pending {
            let delivery = self.deliver_update(&q).await;
            queue.delivery(&q, delivery.ok(), now() + 15).await?;
            return Ok(());
        }
        let initial = self.crud_store.app_release(&q.workspace_id, &q.id).await?;
        if let Some(r) = &initial
            && (r.app_id != q.app_id
                || r.principal_id != q.principal_id
                || r.base_revision != q.expected_revision
                || r.fingerprint != q.fingerprint
                || r.sha256 != q.sha256)
        {
            queue
                .transition(
                    &q,
                    "conflict",
                    Some("apps.request_conflict"),
                    now(),
                    None,
                    None,
                )
                .await?;
            return Ok(());
        }
        if let Some(r) = &initial
            && let Some((state, reason)) = settled(r)
        {
            queue
                .transition(&q, state, reason, now(), None, None)
                .await?;
            return Ok(());
        }
        let parent = self
            .crud_store
            .find_package_installation(&q.app_id)
            .await?
            .filter(|p| p.workspace_id == q.workspace_id && p.kind == PackageKind::App);
        let Some(parent) = parent else {
            queue
                .transition(
                    &q,
                    "cancelled",
                    Some("plugins.not_found"),
                    now(),
                    None,
                    None,
                )
                .await?;
            return Ok(());
        };
        if initial.is_none() {
            if self
                .crud_store
                .get_thread_by_id(&q.thread_id)
                .await?
                .is_none_or(|t| t.workspace_id != q.workspace_id)
            {
                queue
                    .transition(
                        &q,
                        "cancelled",
                        Some("apps.thread_removed"),
                        now(),
                        None,
                        None,
                    )
                    .await?;
                return Ok(());
            }
            if parent.revision != q.expected_revision {
                queue
                    .transition(&q, "conflict", Some("plugins.stale"), now(), None, None)
                    .await?;
                return Ok(());
            }
        }
        if q.state == "authorization_required" {
            // Delivery retries reuse a separate destination for each expired
            // grant, leaving the final result's identity untouched.
            self.deliver_update(&q).await?;
            queue
                .transition(
                    &q,
                    &q.state,
                    q.diagnostic.as_deref(),
                    now(),
                    Some(now() + 300),
                    None,
                )
                .await?;
            return Ok(());
        }
        if !queue.first(&q).await? {
            if q.state != "blocked" || q.due_at.is_some_and(|at| at <= now()) {
                queue
                    .transition(&q, "blocked", None, now(), Some(now() + 30), None)
                    .await?;
            }
            return Ok(());
        }
        if self
            .crud_store
            .app_has_active_agents(&q.workspace_id, &q.app_id)
            .await?
        {
            if q.state != "waiting_for_idle" || q.due_at.is_some_and(|at| at <= now()) {
                queue
                    .transition(&q, "waiting_for_idle", None, now(), Some(now() + 30), None)
                    .await?;
            }
            return Ok(());
        }
        let (handler, access) = match self.update_handler(&q).await {
            Ok(pair) => pair,
            Err(e) if pioneer_postgres_pools::is_anyhow_database_transient_access(&e) => {
                return Err(e);
            }
            Err(_) => {
                queue
                    .transition(
                        &q,
                        "authorization_required",
                        Some("apps.unavailable"),
                        now(),
                        Some(now()),
                        None,
                    )
                    .await?;
                return Ok(());
            }
        };
        let upload = if initial.is_none() {
            let Some(row) = self.crud_store.find_skill_upload_session(&q.id).await? else {
                queue
                    .transition(
                        &q,
                        "failed",
                        Some("apps.package_unavailable"),
                        now(),
                        None,
                        None,
                    )
                    .await?;
                return Ok(());
            };
            if check_upload(&q, &row).await.is_err() {
                queue
                    .transition(&q, "failed", Some("apps.package_digest"), now(), None, None)
                    .await?;
                return Ok(());
            }
            Some(row)
        } else {
            None
        };
        let applying = queue
            .transition(&q, "applying", None, now(), Some(now()), None)
            .await?;
        let result = Box::pin(self.update_agent_app(
            &handler,
            &access.principal,
            &q.workspace_id,
            &request(&q),
            upload.as_ref(),
            parent.revision,
        ))
        .await;
        let receipt = self.crud_store.app_release(&q.workspace_id, &q.id).await?;
        let code = result.err().map(|e| e.error.message);
        if receipt.is_some()
            && let Some(upload) = &upload
        {
            let _ = self.cleanup_upload_artifacts(upload).await;
        }
        let (state, reason, retry) = if let Some(r) = &receipt
            && let Some((state, why)) = settled(r)
        {
            (state, why, None)
        } else {
            match code.as_deref() {
                Some("apps.in_use") => ("waiting_for_idle", None, Some(now() + 3)),
                Some(
                    "plugins.busy"
                    | "apps.busy"
                    | "apps.install_busy"
                    | "package_delivery.busy"
                    | "apps.storage_recovering",
                ) => ("pending", None, Some(now() + 5)),
                Some("apps.unavailable") => (
                    "authorization_required",
                    Some("apps.unavailable"),
                    Some(now()),
                ),
                Some("apps.thread_removed") => ("cancelled", Some("apps.thread_removed"), None),
                Some("plugins.stale") if receipt.is_none() => {
                    ("conflict", Some("plugins.stale"), None)
                }
                Some("apps.unchanged") => ("completed", Some("apps.unchanged"), None),
                _ if receipt.is_some() && initial.is_none() => {
                    ("recovering", Some("apps.update_pending"), Some(now() + 5))
                }
                _ if receipt.is_some() => ("recovery_failed", Some("apps.recovery_failed"), None),
                _ => (
                    "failed",
                    Some(
                        code.as_deref()
                            .filter(|c| diagnostic(c).is_some())
                            .unwrap_or("apps.update_failed"),
                    ),
                    None,
                ),
            }
        };
        queue
            .transition(&applying, state, reason, now(), retry, None)
            .await?;
        Ok(())
    }
}
fn settled(r: &pioneer_entity::app_release::Model) -> Option<(&'static str, Option<&str>)> {
    match r.state.as_str() {
        "installed" => Some(("completed", None)),
        "rolled_back" => Some((
            "rolled_back",
            Some(r.diagnostic.as_deref().unwrap_or("apps.activation_failed")),
        )),
        "recovery_failed" => Some((
            "recovery_failed",
            Some(r.diagnostic.as_deref().unwrap_or("apps.recovery_failed")),
        )),
        _ => None,
    }
}

impl MessageProcessor {
    async fn deliver_update(&self, q: &Update) -> Result<&'static str> {
        use crate::authorization::{
            AuthorizationResolver, AuthorizationService, ProofResolution,
            collaboration_authority_principal,
        };
        if self
            .crud_store
            .get_thread_by_id(&q.thread_id)
            .await?
            .is_none_or(|t| t.workspace_id != q.workspace_id)
        {
            return Ok("thread_removed");
        }
        let id = pioneer_protocol::PrincipalId::new(q.principal_id.clone())?;
        if pioneer_crud::load_principal_by_id(&self.crud_store.database_connection(), &id)
            .await?
            .is_none_or(|p| p.status != pioneer_protocol::PrincipalStatus::Active)
        {
            return Ok("access_revoked");
        }
        let principal = collaboration_authority_principal(&self.crud_store, &id).await?;
        let action = ResourceAction::MessageCreate;
        let gate = AuthorizationService::new().authorize_action(
            principal.kind,
            principal.role_key.as_ref(),
            action,
        );
        let resolver = AuthorizationResolver::new(self.crud_store.as_ref().clone());
        let resolution = resolver
            .authorize_thread(
                &principal,
                &gate,
                action,
                &q.thread_id,
                Some(&q.workspace_id),
            )
            .await?;
        if !matches!(resolution, ProofResolution::Authorized(_)) {
            return Ok("access_revoked");
        }
        let mut text = format!(
            "App `{}` · {}",
            q.app_id,
            match q.state.as_str() {
                "completed" if q.diagnostic.as_deref() == Some("apps.unchanged") =>
                    "This version was already installed.",
                "completed" => "The update is installed.",
                "cancelled" if q.diagnostic.as_deref() == Some("plugins.not_found") =>
                    "The installation was removed. The update was cancelled.",
                "cancelled" => "The update was cancelled.",
                "authorization_required" =>
                    "The update is paused. Select Apps in a new turn to review the request and authorize it again.",
                "conflict" =>
                    "The installed revision changed. Preview the update again before applying it.",
                "rolled_back" => "Activation failed. The previous release was restored.",
                "recovery_failed" =>
                    "Activation and recovery failed. Inspect the release before retrying.",
                _ => "The update failed. Check the update details before retrying.",
            }
        );
        if let Some(code) = &q.diagnostic {
            text.push_str(&format!(" (`{code}`)"));
        }
        if q.state == "completed"
            && let Some(app) = self.crud_store.find_package_installation(&q.app_id).await?
            && app.workspace_id == q.workspace_id
            && app.kind == PackageKind::App
            && app.enabled
            && app.execution_committed()
            && app
                .app_manifest_json
                .as_deref()
                .and_then(|raw| pioneer_apps::AppManifest::parse(raw.as_bytes()).ok())
                .is_some_and(|m| m.ui().is_some())
        {
            text.push_str(&format!("\n\n{}", app_marker(&q.workspace_id, &q.app_id)));
        }
        let key = if q.state == "authorization_required" {
            format!("{}:authorization:{}", q.id, q.authorization_turn_id)
        } else {
            q.id.clone()
        };
        self.publish_app_update_result(&q.workspace_id, &q.thread_id, &key, text)
            .await?;
        Ok("delivered")
    }
}
