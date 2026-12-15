//! Bounded snapshots for the sequential engine. Use one transaction for a
//! receipt and its write set. All graph parsing and serialization precede it.
use anyhow::{Result, ensure};
use pioneer_entity::{
    thread,
    workflow_record::{Column, Entity},
};
use pioneer_postgres_pools::PostgresDatabase;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, DatabaseTransaction, EntityTrait, IntoActiveModel,
    QueryFilter, QueryOrder, QuerySelect, Set, sea_query::Expr,
};

pub use pioneer_entity::workflow_record::Model as Record;
pub const SIGNAL: &str = "workflows.progress";
pub const PAGE: u64 = 12;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scope {
    pub workspace: String,
    pub root: String,
    pub owner: String,
}
impl Scope {
    pub fn of(row: &Record) -> Self {
        Self {
            workspace: row.workspace_id.clone(),
            root: row.thread_id.clone(),
            owner: row.principal_id.clone(),
        }
    }
    fn filter(&self) -> Condition {
        Condition::all()
            .add(Column::WorkspaceId.eq(&self.workspace))
            .add(Column::ThreadId.eq(&self.root))
            .add(Column::PrincipalId.eq(&self.owner))
    }
}

pub struct Repository<'a>(pub &'a PostgresDatabase);
impl Repository<'_> {
    pub async fn get(&self, scope: &Scope, id: &str) -> Result<Option<Record>> {
        Ok(Entity::find_by_id(id)
            .filter(scope.filter())
            .one(self.0)
            .await?)
    }
    pub async fn list(
        &self,
        scope: &Scope,
        kind: &str,
        workflow: Option<&str>,
        after: &str,
    ) -> Result<Vec<Record>> {
        let mut q = Entity::find()
            .filter(scope.filter())
            .filter(Column::Kind.eq(kind));
        if !after.is_empty() {
            q = q.filter(Column::Id.lt(after));
        }
        if let Some(id) = workflow {
            q = q.filter(Column::WorkflowId.eq(id));
        }
        Ok(q.order_by_desc(Column::Id).limit(PAGE).all(self.0).await?)
    }
    pub async fn latest(&self, scope: &Scope, ids: &[String]) -> Result<Vec<Record>> {
        ensure!(ids.len() <= PAGE as usize, "workflow page too large");
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        Ok(Entity::find()
            .filter(scope.filter())
            .filter(Column::Kind.eq("run"))
            .filter(Column::WorkflowId.is_in(ids.to_vec()))
            .distinct_on([Column::WorkflowId])
            .order_by_asc(Column::WorkflowId)
            .order_by_desc(Column::Id)
            .all(self.0)
            .await?)
    }
    fn pending() -> Condition {
        Condition::any()
            .add(Column::Active.eq(true))
            .add(Column::PendingCard.eq(true))
    }
    pub async fn frontier(&self) -> Result<Option<String>> {
        Ok(Entity::find()
            .filter(Self::pending())
            .select_only()
            .column(Column::Id)
            .order_by_desc(Column::Id)
            .into_tuple::<String>()
            .one(self.0)
            .await?)
    }
    pub async fn ready(&self, after: &str, through: &str) -> Result<Vec<Record>> {
        Ok(Entity::find()
            .filter(Self::pending())
            .filter(Column::Id.gt(after))
            .filter(Column::Id.lte(through))
            .order_by_asc(Column::Id)
            .limit(PAGE)
            .all(self.0)
            .await?)
    }
    // The dispatcher serializes card publication per record. Conditional ACK
    // leaves a newer pending snapshot intact even if a command won the race.
    pub async fn ack(&self, row: &Record) -> Result<()> {
        Entity::update_many()
            .col_expr(Column::PendingCard, Expr::value(false))
            .filter(Column::Id.eq(&row.id))
            .filter(Scope::of(row).filter())
            .filter(Column::Version.eq(row.version))
            .filter(Column::PendingCard.eq(true))
            .exec(self.0)
            .await?;
        Ok(())
    }
    // Snapshot/receipt bodies are prepared outside the transaction. In the
    // transaction we lock the capsule, then revalidate ownership and version of
    // every changed/read head. None means insert-only, never an upsert.
    pub async fn apply(
        &self,
        tx: &DatabaseTransaction,
        scope: &Scope,
        guard: Option<(&str, i64)>,
        writes: Vec<(Record, Option<i64>)>,
    ) -> Result<bool> {
        ensure!(
            (1..=4).contains(&writes.len())
                && writes.iter().all(|(row, _)| Scope::of(row) == *scope),
            "invalid workflow batch"
        );

        let root = thread::Entity::find_by_id(&scope.root)
            .filter(thread::Column::WorkspaceId.eq(&scope.workspace))
            .lock_exclusive()
            .one(tx)
            .await?;
        ensure!(root.is_some(), "missing workspace root");
        if let Some((id, version)) = guard {
            let current = Entity::find_by_id(id)
                .filter(scope.filter())
                .filter(Column::Version.eq(version))
                .lock_exclusive()
                .one(tx)
                .await?;
            if current.is_none() {
                return Ok(false);
            }
        }
        for (row, expected) in writes {
            let old = Entity::find_by_id(&row.id).lock_exclusive().one(tx).await?;
            if old.as_ref().map(|r| r.version) != expected
                || old.as_ref().is_some_and(|r| {
                    Scope::of(r) != *scope || r.kind != row.kind || r.workflow_id != row.workflow_id
                })
            {
                return Ok(false);
            }
            if let Some(prev) = old {
                ensure!(
                    matches!(row.kind.as_str(), "workflow" | "run"),
                    "immutable workflow record"
                );
                ensure!(row.version == prev.version + 1, "version must advance once");
                let mut model = prev.into_active_model();
                model.version = Set(row.version);
                model.active = Set(row.active);
                model.pending_card = Set(row.pending_card);
                model.body = Set(row.body);
                model.update(tx).await?;
            } else {
                Entity::insert(row.into_active_model()).exec(tx).await?;
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
