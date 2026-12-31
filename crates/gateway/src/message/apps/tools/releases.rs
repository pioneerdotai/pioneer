//! Release history is scoped to a single installation. The active pointer
//! belongs to the package lifecycle, never to the newest source commit.
use super::*;
use anyhow::Context;
use pioneer_crud::PackageRecord;
use pioneer_entity::app_release::Model as Release;

pub(super) fn current(parent: &PackageRecord, r: &Release) -> bool {
    parent.execution_committed()
        && parent.id == r.app_id
        && parent.workspace_id == r.workspace_id
        && r.state == "installed"
        && parent.source_upload_id == r.id
        && parent.package_fingerprint == r.fingerprint
}

pub(super) fn project(access: &Access, parent: &PackageRecord, r: &Release) -> Value {
    let owner = r.principal_id == access.principal.principal_id.as_str();
    let mut result = json!({
        "release_id":r.id,"app_id":r.app_id,"previous_release_id":r.previous_release_id,
        "version":r.version,"state":r.state,"current":current(parent,r),"base_revision":r.base_revision,
        "fingerprint":r.fingerprint,"sha256":r.sha256,"created_at":r.created_at,
        "diagnostic":r.diagnostic.as_deref().map(notice)
    });
    if owner || access.principal.kind == PrincipalKind::Superuser {
        result["initiated_by"] = json!(r.principal_id);
        result["package_id"] = json!(r.id);
    }
    if owner
        && access.operations.contains(&"apps_project_get")
        && access.operations.contains(&"apps_project_read")
    {
        result["project_id"] = json!(r.project_id);
        result["revision_id"] = json!(r.revision_id);
    }
    result
}

pub(super) fn status(parent: &PackageRecord, latest: Option<&Release>) -> Value {
    let attempt = latest.filter(|r| r.base_revision > 0);
    json!({
        "pending":parent.pending_json.is_some() && !parent.registry_cleanup_pending(),
        "cleanup_pending":parent.registry_cleanup_pending(),
        "last_attempt":attempt.map(|r|json!({
            "release_id":r.id,"state":r.state,"current":current(parent,r),
            "diagnostic":r.diagnostic.as_deref().map(notice)
        }))
    })
}

impl AppsHandler {
    pub(super) async fn release_parent(&self, app: &str) -> Result<PackageRecord> {
        self.processor
            .crud_store
            .find_package_installation(app)
            .await?
            .filter(|p| p.workspace_id == self.context.workspace_id && p.kind == PackageKind::App)
            .context("plugins.not_found")
    }
    pub(super) async fn release_status(
        &self,
        app: &str,
    ) -> Result<(PackageRecord, Option<Release>)> {
        let parent = self.release_parent(app).await?;
        let latest = self
            .processor
            .crud_store
            .app_release_page(&self.context.workspace_id, app, None, 1)
            .await?
            .into_iter()
            .next();
        Ok((parent, latest))
    }
}
