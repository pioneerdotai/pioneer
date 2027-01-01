//! Owner-scoped App source history. Only project-local transitions lock the parent.
//! The Gateway prepares Git objects before admission and updates refs after publication.
//! The transaction checks the locked head, copy generation and source reference.
use anyhow::{Context, Result, ensure};
use pioneer_entity::{
    app_project as project, app_project_copy as draft, app_project_revision as revision,
};
use pioneer_postgres_pools::{PostgresDatabase, PostgresTransaction as DatabaseTransaction};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, EntityTrait, IntoActiveModel, PaginatorTrait, QueryFilter,
    QueryOrder, QuerySelect, Set, TransactionTrait, sea_query::OnConflict,
};

pub const MAX_COPIES: u64 = 16;
pub const PAGE: u64 = 20;

pub struct AppProjects {
    db: PostgresDatabase,
    workspace: String,
    owner: String,
}

impl AppProjects {
    pub fn new(db: PostgresDatabase, workspace: &str, owner: &str) -> Self {
        Self {
            db,
            workspace: workspace.into(),
            owner: owner.into(),
        }
    }

    fn scope(&self) -> sea_orm::Select<project::Entity> {
        project::Entity::find()
            .filter(project::Column::WorkspaceId.eq(&self.workspace))
            .filter(project::Column::OwnerId.eq(&self.owner))
    }

    pub async fn list(&self, after: Option<&str>) -> Result<Vec<project::Model>> {
        let mut q = self.scope();
        if let Some(cursor) = after {
            q = q.filter(project::Column::Id.gt(cursor));
        }
        Ok(q.order_by_asc(project::Column::Id)
            .limit(PAGE + 1)
            .all(&self.db)
            .await?)
    }

    pub async fn get(&self, id: &str) -> Result<project::Model> {
        self.scope()
            .filter(project::Column::Id.eq(id))
            .one(&self.db)
            .await?
            .context("apps.project_unavailable")
    }

    async fn locked(&self, tx: &DatabaseTransaction, id: &str) -> Result<project::Model> {
        self.scope()
            .filter(project::Column::Id.eq(id))
            .lock_exclusive()
            .one(tx)
            .await?
            .context("apps.project_unavailable")
    }

    pub async fn replay_create(&self, id: &str, hash: &str) -> Result<Option<project::Model>> {
        let row = self
            .scope()
            .filter(project::Column::Id.eq(id))
            .one(&self.db)
            .await?;
        ensure!(
            row.as_ref().is_none_or(|p| p.request_hash == hash),
            "apps.request_conflict"
        );
        Ok(row)
    }

    pub async fn create(&self, mut row: project::Model) -> Result<project::Model> {
        row.workspace_id = self.workspace.clone();
        row.owner_id = self.owner.clone();
        let id = row.id.clone();
        let fingerprint = row.request_hash.clone();
        ensure!(row.head_revision_id.is_none(), "apps.invalid_project");
        project::Entity::insert(row.into_active_model().reset_all())
            .on_conflict(
                OnConflict::column(project::Column::Id)
                    .do_nothing()
                    .to_owned(),
            )
            .exec_without_returning(&self.db)
            .await?;
        let current = self.get(&id).await?;
        ensure!(current.request_hash == fingerprint, "apps.request_conflict");
        Ok(current)
    }

    pub async fn detach(&self, id: &str, now: i64) -> Result<project::Model> {
        let tx = self.db.begin().await?;
        let current = self.locked(&tx, id).await?;
        if current.source_kind == "detached" {
            tx.commit().await?;
            return Ok(current);
        }
        ensure!(current.source_path.is_some(), "apps.not_external");
        let now = now.max(current.updated_at);
        let mut change = current.into_active_model();
        change.source_kind = Set("detached".into());
        change.source_path = Set(None);
        change.subdirectory = Set(None);
        change.source_commit = Set(None);
        change.updated_at = Set(now);
        let row = change.update(&tx).await?;
        tx.commit().await?;
        Ok(row)
    }

    pub async fn copies(&self, id: &str) -> Result<Vec<draft::Model>> {
        self.get(id).await?;
        Ok(draft::Entity::find()
            .filter(draft::Column::ProjectId.eq(id))
            .filter(draft::Column::State.ne("discarded"))
            .order_by_asc(draft::Column::Id)
            .limit(MAX_COPIES)
            .all(&self.db)
            .await?)
    }

    pub async fn copy(&self, id: &str, key: &str) -> Result<Option<draft::Model>> {
        self.get(id).await?;
        Ok(draft::Entity::find_by_id(key)
            .filter(draft::Column::ProjectId.eq(id))
            .one(&self.db)
            .await?)
    }

    pub async fn revision(&self, id: &str, key: &str) -> Result<Option<revision::Model>> {
        self.get(id).await?;
        Ok(revision::Entity::find_by_id(key)
            .filter(revision::Column::ProjectId.eq(id))
            .one(&self.db)
            .await?)
    }

    pub async fn history(&self, id: &str, after: Option<&str>) -> Result<Vec<revision::Model>> {
        self.get(id).await?;
        let mut q = revision::Entity::find().filter(revision::Column::ProjectId.eq(id));
        if let Some(key) = after {
            let cursor = self
                .revision(id, key)
                .await?
                .context("apps.revision_unavailable")?;
            q = q.filter(revision::Column::CreatedAt.lt(cursor.created_at));
        }
        Ok(q.order_by_desc(revision::Column::CreatedAt)
            .limit(PAGE + 1)
            .all(&self.db)
            .await?)
    }

    pub async fn open(&self, source: &project::Model, row: draft::Model) -> Result<draft::Model> {
        let tx = self.db.begin().await?;
        let parent = self.locked(&tx, &row.project_id).await?;
        if let Some(old) = draft::Entity::find_by_id(&row.id)
            .filter(draft::Column::ProjectId.eq(&parent.id))
            .one(&tx)
            .await?
        {
            ensure!(
                old.request_hash == row.request_hash,
                "apps.request_conflict"
            );
            tx.commit().await?;
            return Ok(old);
        }
        ensure!(
            parent.id == source.id
                && parent.source_path == source.source_path
                && parent.source_commit == source.source_commit,
            "apps.source_changed"
        );
        if let Some(base) = &row.base_revision_id {
            ensure!(
                revision::Entity::find_by_id(base)
                    .filter(revision::Column::ProjectId.eq(&parent.id))
                    .one(&tx)
                    .await?
                    .is_some(),
                "apps.revision_unavailable"
            );
        }
        ensure!(
            draft::Entity::find()
                .filter(draft::Column::ProjectId.eq(&parent.id))
                .filter(draft::Column::State.ne("discarded"))
                .count(&tx)
                .await?
                < MAX_COPIES,
            "apps.copy_limit"
        );
        ensure!(row.generation == 0, "apps.invalid_copy");
        touch(&tx, parent, row.created_at, None).await?;
        let saved = row.into_active_model().reset_all().insert(&tx).await?;
        tx.commit().await?;
        Ok(saved)
    }

    pub async fn edit(
        &self,
        copy: &draft::Model,
        hash: String,
        tree_oid: String,
        now: i64,
    ) -> Result<draft::Model> {
        let tx = self.db.begin().await?;
        let parent = self.locked(&tx, &copy.project_id).await?;
        let current = current_copy(&tx, copy).await?;
        ensure!(
            matches!(current.mode.as_str(), "portable" | "managed") && current.state == "open",
            "apps.copy_unavailable"
        );
        touch(&tx, parent, now, None).await?;
        let mut change = current.into_active_model();
        change.generation = Set(copy.generation + 1);
        change.updated_at = Set(now);
        change.tree_oid = Set(tree_oid);
        change.last_edit_hash = Set(Some(hash));
        let row = change.update(&tx).await?;
        tx.commit().await?;
        Ok(row)
    }

    pub async fn save(
        &self,
        copy: &draft::Model,
        revision: revision::Model,
    ) -> Result<revision::Model> {
        self.save_revision(copy, revision, false).await
    }

    pub async fn save_revision(
        &self,
        copy: &draft::Model,
        mut revision: revision::Model,
        preserve_head: bool,
    ) -> Result<revision::Model> {
        let tx = self.db.begin().await?;
        let parent = self.locked(&tx, &copy.project_id).await?;
        ensure!(parent.id == revision.project_id, "apps.invalid_revision");
        if let Some(old) = revision::Entity::find_by_id(&revision.id)
            .filter(revision::Column::ProjectId.eq(&parent.id))
            .one(&tx)
            .await?
        {
            ensure!(
                old.request_hash == revision.request_hash,
                "apps.request_conflict"
            );
            tx.commit().await?;
            return Ok(old);
        }
        let current = current_copy(&tx, copy).await?;
        ensure!(current.state == "open", "apps.copy_unavailable");
        if preserve_head {
            ensure!(
                revision.parent_id.is_some() && revision.parent_id == current.base_revision_id,
                "apps.invalid_revision"
            );
        } else {
            ensure!(
                parent.head_revision_id == revision.parent_id,
                "apps.head_conflict"
            );
        }
        if let Some(commit) = &revision.git_commit {
            ensure!(
                parent.source_commit.as_ref() == Some(commit)
                    && parent.subdirectory == revision.git_subdirectory,
                "apps.source_changed"
            );
        }
        revision.author_id = self.owner.clone();
        // The locked project clock makes a stable newest-first history cursor.
        revision.created_at = revision.created_at.max(parent.updated_at + 1);
        let now = revision.created_at;
        touch(
            &tx,
            parent,
            now,
            (!preserve_head).then_some(revision.id.as_str()),
        )
        .await?;
        let mut change = current.into_active_model();
        change.base_revision_id = Set(Some(revision.id.clone()));
        change.generation = Set(copy.generation + 1);
        change.updated_at = Set(now);
        change.last_edit_hash = Set(None);
        if matches!(copy.mode.as_str(), "local" | "managed") {
            change.tree_oid = Set(revision.tree_oid.clone());
        }

        let saved = revision.into_active_model().reset_all().insert(&tx).await?;
        change.update(&tx).await?;
        tx.commit().await?;
        Ok(saved)
    }

    pub async fn transition(
        &self,
        copy: &draft::Model,
        next: &str,
        now: i64,
    ) -> Result<draft::Model> {
        let tx = self.db.begin().await?;
        let parent = self.locked(&tx, &copy.project_id).await?;
        let current = current_copy(&tx, copy).await?;

        ensure!(
            matches!(
                (current.state.as_str(), next),
                ("preparing", "open" | "discarding")
                    | ("open", "kept" | "discarding")
                    | ("kept", "open" | "discarding")
                    | ("discarding", "discarded")
            ),
            "apps.copy_changed"
        );
        touch(&tx, parent, now, None).await?;
        let mut change = current.into_active_model();
        change.state = Set(next.into());
        change.generation = Set(copy.generation + 1);
        change.updated_at = Set(now);
        change.last_edit_hash = Set(None);
        let saved = change.update(&tx).await?;
        tx.commit().await?;
        Ok(saved)
    }
}

async fn current_copy(tx: &DatabaseTransaction, expected: &draft::Model) -> Result<draft::Model> {
    let copy = draft::Entity::find_by_id(&expected.id)
        .filter(draft::Column::ProjectId.eq(&expected.project_id))
        .one(tx)
        .await?
        .context("apps.copy_unavailable")?;
    ensure!(
        copy.generation == expected.generation && copy.state == expected.state,
        "apps.copy_changed"
    );
    Ok(copy)
}

async fn touch(
    tx: &DatabaseTransaction,
    parent: project::Model,
    now: i64,
    head: Option<&str>,
) -> Result<()> {
    let updated = now.max(parent.updated_at);
    let mut change = parent.into_active_model();

    change.updated_at = Set(updated);
    if let Some(key) = head {
        change.head_revision_id = Set(Some(key.into()));
    }
    change.update(tx).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_entity::workspace;
    use std::time::Duration;

    fn project() -> project::Model {
        project::Model {
            id: "p".into(),
            name: "Same name".into(),
            workspace_id: String::new(),
            owner_id: String::new(),
            description: None,
            source_kind: "directory".into(),
            source_path: Some("/fixture".into()),
            source_commit: None,
            subdirectory: None,
            head_revision_id: None,
            request_hash: "create".into(),
            created_at: 1,
            updated_at: 1,
        }
    }
    fn copy(id: &str) -> draft::Model {
        draft::Model {
            id: id.into(),
            project_id: "p".into(),
            request_hash: id.into(),
            state: "open".into(),
            mode: "portable".into(),
            tree_oid: "initial".into(),
            generation: 0,
            base_revision_id: None,
            last_edit_hash: None,
            created_at: 2,
            updated_at: 2,
        }
    }
    fn rev(id: &str) -> revision::Model {
        revision::Model {
            id: id.into(),
            project_id: "p".into(),
            parent_id: None,
            author_id: String::new(),
            message: "first".into(),
            tree_oid: "saved".into(),
            commit_oid: "commit".into(),
            request_hash: id.into(),
            git_commit: None,
            git_subdirectory: None,
            created_at: 3,
        }
    }
    async fn database(f: &pioneer_postgres_test::TestDatabase) -> Result<PostgresDatabase> {
        let db =
            PostgresDatabase::new(f.connect_read_only().await?, f.connect_with_limit(1).await?);
        db.validate_reader().await?;
        Ok(db)
    }
    async fn seed(db: &PostgresDatabase) -> Result<AppProjects> {
        let now = chrono::Utc::now().fixed_offset();
        workspace::Entity::insert(workspace::ActiveModel {
            id: Set("ws".into()),
            name: Set("projects".into()),
            is_active: Set(true),
            is_current: Set(false),
            created_at: Set(now),
            updated_at: Set(now),
            recent_window_hours: sea_orm::NotSet,
        })
        .exec(db)
        .await?;
        let store = AppProjects::new(db.clone(), "ws", "owner");
        let first = store.create(project()).await?;
        assert_eq!(store.create(project()).await?, first);
        assert_eq!(store.list(None).await?.len(), 1);
        for (ws, user) in [("ws", "other"), ("other", "owner")] {
            let denied = AppProjects::new(db.clone(), ws, user);
            assert!(denied.get("p").await.is_err());
            assert!(denied.list(None).await?.is_empty());
            assert!(denied.detach("p", 1).await.is_err());
        }
        Ok(store)
    }

    #[tokio::test]
    async fn environment_is_owner_scoped_and_versioned() -> Result<()> {
        pioneer_postgres_test::with_database(async |f| {
            let db = database(f).await?;
            let repo = seed(&db).await?;
            let mut draft = copy("managed-copy");
            draft.mode = "managed".into();
            let c = repo.open(&repo.get("p").await?, draft).await?;
            let row = repo.put_environment(&c, 0, "{}".into()).await?;
            assert_eq!(
                repo.environment_page(None, false, false).await?,
                vec![row.clone()]
            );
            for (ws, user) in [("ws", "other"), ("other", "owner")] {
                let other = AppProjects::new(db.clone(), ws, user);
                assert!(other.environment(&c.id).await?.is_none());
                assert!(other.forget_environment(&row).await.is_err());
                assert!(other.environment_page(None, true, false).await.is_err());
            }
            let updated = repo.put_environment(&c, row.version, "{}".into()).await?;
            assert!(
                repo.put_environment(&c, row.version, "{}".into())
                    .await
                    .is_err()
            );
            assert!(repo.forget_environment(&row).await.is_err());
            repo.forget_environment(&updated).await?;
            assert!(repo.environment(&c.id).await?.is_none());
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn restart_retry_and_failed_publication_preserve_sources() -> Result<()> {
        pioneer_postgres_test::with_database(async |f| {
            let db = database(f).await?;
            let store = seed(&db).await?;
            let p = store.get("p").await?;
            let c = store.open(&p, copy("c")).await?;
            let mut stale = rev("stale");
            stale.parent_id = Some("unpublished".into());
            assert!(store.save(&c, stale).await.is_err());
            assert_eq!(store.get("p").await?.head_revision_id, None);
            assert!(store.history("p", None).await?.is_empty());
            let first = store.save(&c, rev("r1")).await?;
            let reopened = AppProjects::new(database(f).await?, "ws", "owner");
            assert_eq!(reopened.save(&c, rev("r1")).await?, first);
            let c = reopened.copy("p", "c").await?.unwrap();
            let edit = reopened.edit(&c, "edit".into(), "next".into(), 4).await?;
            assert!(reopened.transition(&c, "discarding", 5).await.is_err());
            let kept = reopened.transition(&edit, "kept", 6).await?;
            assert_eq!(store.copy("p", "c").await?.unwrap().tree_oid, "next");
            assert_eq!(store.revision("p", "r1").await?.unwrap().tree_oid, "saved");
            let pending = store.transition(&kept, "discarding", 7).await?;
            reopened.transition(&pending, "discarded", 8).await?;
            assert!(store.copies("p").await?.is_empty());
            assert_eq!(store.detach("p", 9).await?.source_path, None);
            assert_eq!(store.history("p", None).await?, vec![first]);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn concurrent_scopes_fence_the_head_and_release_cancelled_writers() -> Result<()> {
        pioneer_postgres_test::with_database(async |f| {
            let db = database(f).await?;
            let a = seed(&db).await?;
            let b = AppProjects::new(database(f).await?.maintenance(), "ws", "owner");
            use pioneer_postgres_pools::{PostgresReadClass, PostgresWriteClass};
            assert_eq!(a.db.read_class(), PostgresReadClass::Interactive);
            assert_eq!(a.db.write_class(), PostgresWriteClass::Interactive);
            assert_eq!(b.db.read_class(), PostgresReadClass::Maintenance);
            assert_eq!(b.db.write_class(), PostgresWriteClass::Maintenance);
            let p = a.get("p").await?;
            let one = a.open(&p, copy("one")).await?;
            let two = b.open(&p, copy("two")).await?;
            let tx = db.begin().await?;
            a.locked(&tx, "p").await?;
            assert!(
                tokio::time::timeout(Duration::from_millis(100), b.save(&two, rev("cancel")))
                    .await
                    .is_err()
            );
            tx.rollback().await?;
            let (x, y) = tokio::join!(a.save(&one, rev("left")), b.save(&two, rev("right")));
            assert_ne!(x.is_ok(), y.is_ok());
            assert_eq!(a.history("p", None).await?.len(), 1);
            assert!(b.revision("p", "cancel").await?.is_none());
            assert_eq!(a.copies("p").await?.len(), 2);
            assert_eq!(
                a.get("p").await?.head_revision_id,
                Some(b.history("p", None).await?[0].id.clone())
            );
            Ok(())
        })
        .await
    }
}

use pioneer_entity::app_environment as env_row;

// Detach in the same transaction as permanent removal. A suspension or a
// workspace membership change alone must never discard a user's draft.
pub async fn detach_removed_owner<C: sea_orm::ConnectionTrait>(db: &C, owner: &str) -> Result<()> {
    env_row::Entity::update_many()
        .col_expr(
            env_row::Column::WorkspaceId,
            sea_orm::sea_query::Expr::value(None::<String>),
        )
        .filter(env_row::Column::PrincipalId.eq(owner))
        .filter(env_row::Column::WorkspaceId.is_not_null())
        .exec(db)
        .await?;
    Ok(())
}
impl AppProjects {
    fn environments(&self) -> sea_orm::Select<env_row::Entity> {
        env_row::Entity::find()
            .filter(env_row::Column::WorkspaceId.eq(&self.workspace))
            .filter(env_row::Column::PrincipalId.eq(&self.owner))
    }
    pub async fn environment(&self, copy: &str) -> Result<Option<env_row::Model>> {
        Ok(self
            .environments()
            .filter(env_row::Column::CopyId.eq(copy))
            .one(&self.db)
            .await?)
    }
    pub async fn environment_page(
        &self,
        after: Option<&str>,
        recovery: bool,
        orphans_only: bool,
    ) -> Result<Vec<env_row::Model>> {
        let mut q = if recovery {
            ensure!(
                self.workspace.is_empty() && self.owner.is_empty(),
                "apps.unavailable"
            );
            let q = env_row::Entity::find();
            if orphans_only {
                q.filter(env_row::Column::WorkspaceId.is_null())
            } else {
                q
            }
        } else {
            self.environments()
        };
        if let Some(k) = after {
            q = q.filter(env_row::Column::CopyId.gt(k))
        }
        Ok(q.order_by_asc(env_row::Column::CopyId)
            .limit(PAGE)
            .all(&self.db)
            .await?)
    }
    // All physical work and JSON encoding finish before taking a writer. Recheck
    // the project, copy state and environment version before publishing the result.
    pub async fn put_environment(
        &self,
        copy: &draft::Model,
        version: i64,
        metadata: String,
    ) -> Result<env_row::Model> {
        let tx = self.db.begin().await?;
        self.locked(&tx, &copy.project_id).await?;
        let current = current_copy(&tx, copy).await?;
        ensure!(
            current.mode == "managed" && current.state != "discarded",
            "apps.copy_unavailable"
        );
        let row = if version == 0 {
            env_row::Model {
                workspace_id: Some(self.workspace.clone()),
                principal_id: self.owner.clone(),
                project_id: copy.project_id.clone(),
                copy_id: copy.id.clone(),
                metadata_json: metadata,
                version: 1,
            }
            .into_active_model()
            .reset_all()
            .insert(&tx)
            .await?
        } else {
            let old = self
                .environments()
                .filter(env_row::Column::CopyId.eq(&copy.id))
                .filter(env_row::Column::Version.eq(version))
                .lock_exclusive()
                .one(&tx)
                .await?
                .context("apps.copy_changed")?;
            let mut v = old.into_active_model();
            v.version = Set(version + 1);
            v.metadata_json = Set(metadata);
            v.update(&tx).await?
        };
        tx.commit().await?;
        Ok(row)
    }
    pub async fn forget_environment(&self, row: &env_row::Model) -> Result<()> {
        let query = env_row::Entity::delete_many()
            .filter(env_row::Column::CopyId.eq(&row.copy_id))
            .filter(env_row::Column::Version.eq(row.version));
        let query = if self.workspace.is_empty() && self.owner.is_empty() {
            query.filter(env_row::Column::WorkspaceId.is_null())
        } else {
            query
                .filter(env_row::Column::WorkspaceId.eq(&self.workspace))
                .filter(env_row::Column::PrincipalId.eq(&self.owner))
        };
        ensure!(
            query.exec(&self.db).await?.rows_affected == 1,
            "apps.copy_changed"
        );
        Ok(())
    }
}
