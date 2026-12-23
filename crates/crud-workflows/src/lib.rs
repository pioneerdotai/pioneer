//! Mutable snapshots and immutable workflow events. Use one transaction for a
//! receipt and its write set. All graph parsing and serialization precede it.
use anyhow::{Result, ensure};
use pioneer_entity::{
    thread,
    workflow_record::{Column, Entity},
};
use pioneer_postgres_pools::PostgresDatabase;
use sea_orm::{
    ColumnTrait, Condition, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    QueryOrder, QuerySelect, sea_query::Expr,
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
    pub async fn oldest_event_sequence(&self, scope: &Scope, root: &str) -> Result<Option<i64>> {
        Ok(Entity::find()
            .select_only()
            .column(Column::Version)
            .filter(scope.filter())
            .filter(Column::Kind.eq("event"))
            .filter(Column::WorkflowId.eq(root))
            .order_by_asc(Column::Id)
            .into_tuple::<i64>()
            .one(self.0)
            .await?)
    }

    // The key includes the zero-padded root sequence. Restrict both ends
    // to the captured snapshot so a concurrent transition cannot leak in.
    pub async fn events(
        &self,
        scope: &Scope,
        root: &str,
        after: i64,
        through: i64,
    ) -> Result<Vec<Record>> {
        Ok(Entity::find()
            .filter(scope.filter())
            .filter(Column::Kind.eq("event"))
            .filter(Column::WorkflowId.eq(root))
            .filter(Column::Id.gt(format!("event_{root}_{after:020}")))
            .filter(Column::Id.lte(format!("event_{root}_{through:020}")))
            .order_by_asc(Column::Id)
            .limit(PAGE)
            .all(self.0)
            .await?)
    }
    pub async fn latest(&self, scope: &Scope, ids: &[String]) -> Result<Vec<Record>> {
        let mut results = Vec::new();
        for batch in ids.chunks(PAGE as usize) {
            results.extend(
                Entity::find()
                    .filter(scope.filter())
                    .filter(Column::Kind.eq("run"))
                    .filter(Column::WorkflowId.is_in(batch.to_vec()))
                    .distinct_on([Column::WorkflowId])
                    .order_by_asc(Column::WorkflowId)
                    .order_by_desc(Column::Id)
                    .all(self.0)
                    .await?,
            );
        }
        Ok(results)
    }
    // Global lookup is restricted to the unauthenticated webhook handshake.
    // The caller authenticates the capability before resolving the scoped head.
    pub async fn webhook(&self, id: &str) -> Result<Option<Record>> {
        Ok(Entity::find_by_id(id)
            .filter(Column::Kind.eq("trigger"))
            .one(self.0)
            .await?)
    }

    pub async fn next_outcome(
        &self,
        scope: &Scope,
        source: &str,
        after: i64,
    ) -> Result<Option<Record>> {
        Ok(Entity::find()
            .filter(scope.filter())
            .filter(Column::Kind.eq("outcome"))
            .filter(Column::WorkflowId.eq(source))
            .filter(Column::Id.gt(format!("outcome_{source}_{after:020}")))
            .order_by_asc(Column::Id)
            .one(self.0)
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
            !writes.is_empty() && writes.iter().all(|(row, _)| Scope::of(row) == *scope),
            "invalid workflow batch"
        );

        let root = thread::Entity::find_by_id(&scope.root)
            .filter(thread::Column::WorkspaceId.eq(&scope.workspace))
            .select_only()
            .column(thread::Column::Id)
            .lock_exclusive()
            .into_tuple::<String>()
            .one(tx)
            .await?;
        ensure!(root.is_some(), "missing workspace root");
        if let Some((id, version)) = guard {
            let current = Entity::find_by_id(id)
                .filter(scope.filter())
                .filter(Column::Version.eq(version))
                .select_only()
                .column(Column::Id)
                .lock_exclusive()
                .into_tuple::<String>()
                .one(tx)
                .await?;
            if current.is_none() {
                return Ok(false);
            }
        }
        for (mut row, expected) in writes {
            // The same capsule lock serializes fork admission and cleanup.
            // A source that vanished since fork preflight must not be linked.
            if row.kind == "link"
                && Entity::find_by_id(&row.workflow_id)
                    .filter(scope.filter())
                    .filter(Column::Kind.eq("run"))
                    .select_only()
                    .column(Column::Id)
                    .into_tuple::<String>()
                    .one(tx)
                    .await?
                    .is_none()
            {
                return Ok(false);
            }
            if row.kind == "purge" {
                ensure!(expected == Some(row.version), "invalid history version");
                let linked = Entity::find()
                    .filter(scope.filter())
                    .filter(Column::Kind.eq("link"))
                    .filter(Column::WorkflowId.eq(&row.id))
                    .select_only()
                    .column(Column::Id)
                    .into_tuple::<String>()
                    .one(tx)
                    .await?;
                ensure!(linked.is_none(), "history_in_use");
                let removed = Entity::delete_many()
                    .filter(scope.filter())
                    .filter(Column::Id.eq(&row.id))
                    .filter(Column::WorkflowId.eq(&row.workflow_id))
                    .filter(Column::Kind.eq("run"))
                    .filter(Column::Version.eq(row.version))
                    .filter(Column::Active.eq(false))
                    .filter(Column::PendingCard.eq(false))
                    .exec(tx)
                    .await?;
                if removed.rows_affected != 1 {
                    return Ok(false);
                }
                Entity::delete_many()
                    .filter(scope.filter())
                    .filter(Column::Kind.is_in(["event", "message_version"]))
                    .filter(Column::WorkflowId.eq(&row.id))
                    .exec(tx)
                    .await?;
                Entity::delete_many()
                    .filter(scope.filter())
                    .filter(Column::Kind.eq("link"))
                    .filter(Column::Id.eq(format!("link_{}", row.id)))
                    .exec(tx)
                    .await?;
                continue;
            }
            if row.kind == "outcome" {
                // Serialize the per-source event sequence under the capsule
                // lock above. Completion order can differ from run ID order.
                // The history index covers both the tail and forward reads.
                let last = Entity::find()
                    .filter(scope.filter())
                    .filter(Column::Kind.eq("outcome"))
                    .filter(Column::WorkflowId.eq(&row.workflow_id))
                    .select_only()
                    .column(Column::Version)
                    .order_by_desc(Column::Id)
                    .into_tuple::<i64>()
                    .one(tx)
                    .await?
                    .unwrap_or_default();
                row.version = last
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("sequence exhausted"))?;
                row.id = format!("outcome_{}_{:020}", row.workflow_id, row.version);
            }
            // Avoid loading large run bodies under the write lock. The scoped
            // update itself is the version check. Immutable rows are insert-only.
            let applied = if let Some(version) = expected {
                ensure!(
                    matches!(
                        row.kind.as_str(),
                        "workflow" | "run" | "trigger" | "message_anchor"
                    ),
                    "immutable workflow record"
                );
                ensure!(
                    version.checked_add(1) == Some(row.version),
                    "version must advance once"
                );
                Entity::update_many()
                    .filter(scope.filter())
                    .filter(Column::Id.eq(row.id))
                    .filter(Column::Kind.eq(row.kind))
                    .filter(Column::WorkflowId.eq(row.workflow_id))
                    .filter(Column::Version.eq(version))
                    .col_expr(Column::Version, Expr::value(row.version))
                    .col_expr(Column::Active, Expr::value(row.active))
                    .col_expr(Column::PendingCard, Expr::value(row.pending_card))
                    .col_expr(Column::Body, Expr::value(row.body))
                    .exec(tx)
                    .await?
                    .rows_affected
                    == 1
            } else {
                let inserted = Entity::insert(row.into_active_model())
                    .on_conflict_do_nothing_on([Column::Id])
                    .exec_without_returning(tx)
                    .await?;
                matches!(inserted, sea_orm::TryInsertResult::Inserted(1))
            };
            if !applied {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
