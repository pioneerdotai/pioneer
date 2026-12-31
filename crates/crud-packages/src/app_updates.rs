//! One immutable request per prepared upload. The lifecycle receipt, keyed by
//! that same id, is authoritative across a crash during publication.
use anyhow::{Context, Result, ensure};
use pioneer_entity::{
    app_update::{ActiveModel, Column as C, Entity, Model},
    skill_upload_session as upload,
};
use pioneer_postgres_pools::PostgresDatabase;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, EntityTrait, IntoActiveModel, QueryFilter, QueryOrder,
    QuerySelect, Set, TransactionTrait,
};

pub struct AppUpdates(PostgresDatabase);

impl AppUpdates {
    pub fn new(db: PostgresDatabase) -> Self {
        Self(db)
    }
    pub async fn get(&self, workspace: &str, owner: &str, id: &str) -> Result<Option<Model>> {
        Ok(Entity::find()
            .filter(C::Id.eq(id))
            .filter(C::WorkspaceId.eq(workspace))
            .filter(C::PrincipalId.eq(owner))
            .one(&self.0)
            .await?)
    }

    pub async fn list(
        &self,
        workspace: &str,
        owner: &str,
        app: Option<&str>,
        after: Option<i64>,
    ) -> Result<Vec<Model>> {
        let mut q = Entity::find()
            .filter(C::WorkspaceId.eq(workspace))
            .filter(C::PrincipalId.eq(owner))
            .filter(C::Pending.eq(true))
            .filter(C::Sequence.gt(after.unwrap_or(0)));
        if let Some(app) = app {
            q = q.filter(C::AppId.eq(app));
        }
        Ok(q.order_by_asc(C::Sequence).limit(21).all(&self.0).await?)
    }

    pub async fn has_pending(&self, workspace: &str, app: &str) -> Result<bool> {
        Ok(Entity::find()
            .filter(C::AppId.eq(app))
            .filter(C::WorkspaceId.eq(workspace))
            .filter(C::Pending.eq(true))
            .one(&self.0)
            .await?
            .is_some())
    }
    pub async fn first(&self, row: &Model) -> Result<bool> {
        Ok(Entity::find()
            .filter(C::WorkspaceId.eq(&row.workspace_id))
            .filter(C::AppId.eq(&row.app_id))
            .filter(C::Pending.eq(true))
            .order_by_asc(C::Sequence)
            .one(&self.0)
            .await?
            .is_some_and(|head| head.id == row.id))
    }

    pub async fn due(&self, now: i64) -> Result<Vec<Model>> {
        Ok(Entity::find()
            .filter(C::DueAt.lte(now))
            .order_by_asc(C::DueAt)
            .order_by_asc(C::Sequence)
            .limit(16)
            .all(&self.0)
            .await?)
    }
    pub async fn deadline(&self) -> Result<Option<i64>> {
        Ok(Entity::find()
            .select_only()
            .column(C::DueAt)
            .filter(C::DueAt.is_not_null())
            .order_by_asc(C::DueAt)
            .limit(1)
            .into_tuple::<i64>()
            .one(&self.0)
            .await?)
    }

    pub async fn enqueue(&self, row: Model) -> Result<Model> {
        let change = self.0.work_signal("apps.updates").changing();
        let db = self.0.begin().await?;
        let u = upload::Entity::find_by_id(row.id.clone())
            .lock_exclusive()
            .one(&db)
            .await?
            .context("apps.package_unavailable")?;
        ensure!(
            u.purpose == "app"
                && u.status == "finalized"
                && u.workspace_id == row.workspace_id
                && u.agent_principal_id.as_deref() == Some(row.principal_id.as_str())
                && u.sha256 == row.sha256
                && u.source_project_id == row.project_id
                && u.source_revision_id == row.revision_id
                && u.expires_at_unix == row.original_expiry
                && u.expires_at_unix > row.created_at,
            "apps.package_unavailable"
        );
        let mut insert: ActiveModel = row.into_active_model().reset_all();
        insert.sequence = sea_orm::NotSet;
        let saved = insert.insert(&db).await?;
        db.commit().await?;
        change.completed(true);
        Ok(saved)
    }

    // Compare the entire observation under the row lock, including the grant
    // and deadline. A stale worker cannot undo cancellation or reauthorization.
    pub async fn transition(
        &self,
        row: &Model,
        state: &str,
        reason: Option<&str>,
        now: i64,
        due: Option<i64>,
        grant: Option<&str>,
    ) -> Result<Model> {
        let change = self.0.work_signal("apps.updates").changing();
        let uploads = due
            .is_none()
            .then(|| self.0.work_signal("gateway.control").changing());
        let db = self.0.begin().await?;
        let current = Entity::find()
            .filter(C::Sequence.eq(row.sequence))
            .lock_exclusive()
            .one(&db)
            .await?
            .context("apps.update_unavailable")?;
        ensure!(&current == row && row.pending, "apps.request_conflict");
        let mut next = current.into_active_model();
        if row.state != state || grant.is_some() {
            let mut history: Vec<serde_json::Value> = serde_json::from_str(&row.history_json)?;
            history.push(serde_json::json!({"state":state,"at":now,"code":reason,"authorization_turn_id":grant}));
            if history.len() > 64 {
                history.remove(1);
            }
            next.history_json = Set(serde_json::to_string(&history)?);
            next.updated_at = Set(now);
        }
        if let Some(turn) = grant {
            next.authorization_turn_id = Set(turn.into());
        }
        next.state = Set(state.into());
        next.diagnostic = Set(reason.map(str::to_owned));
        next.pending = Set(due.is_some());
        next.due_at = Set(Some(due.unwrap_or(now)));
        let saved = next.update(&db).await?;
        db.commit().await?;
        if let Some(uploads) = uploads {
            uploads.completed(true);
        }
        change.completed(grant.is_some() || !saved.pending);
        Ok(saved)
    }

    pub async fn delivery(&self, row: &Model, result: Option<&str>, retry: i64) -> Result<()> {
        ensure!(!row.pending, "apps.request_conflict");
        let change = self.0.work_signal("apps.updates").changing();
        Entity::update_many()
            .filter(C::Sequence.eq(row.sequence))
            .filter(C::Delivery.is_null())
            .col_expr(
                C::Delivery,
                sea_orm::sea_query::Expr::value(result.map(str::to_owned)),
            )
            .col_expr(
                C::DueAt,
                sea_orm::sea_query::Expr::value(result.is_none().then_some(retry)),
            )
            .exec(&self.0)
            .await?;
        change.completed(false);
        Ok(())
    }
}
