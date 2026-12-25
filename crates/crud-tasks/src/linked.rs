//! Gateway-local halves of an accepted delegation. No remote timeline data is
//! persisted in the reference. Pairing is a local key, never a wire parameter.
use anyhow::{Context, Result, ensure};
pub use origin::Model as Origin;
use pioneer_entity::{
    link_workspace_access as grant, linked_task_origin as origin,
    linked_task_reference as reference, workspace,
};
pub use reference::Model as Reference;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    QueryOrder, QuerySelect,
    sea_query::{Expr, ExprTrait, OnConflict},
};

#[derive(Clone, Debug)]
pub enum TaskAdmission {
    Collaboration(crate::task_execution_admission::NewTaskExecutionAdmission),
    Linked(Box<Origin>),
}

// Serialize admission against the exact publication/assignment being deleted.
// The workspace and handle can be replaced between discovery and commit.
pub(crate) async fn lock_grant(
    db: &DatabaseTransaction,
    pairing: &str,
    workspace_id: &str,
    publication: &str,
    id: &str,
) -> Result<()> {
    use grant::Column as C;
    grant::Entity::find()
        .filter(C::Pairing.eq(pairing))
        .filter(C::Remote.eq(publication))
        .filter(C::WorkspaceId.eq(workspace_id))
        .filter(C::GrantId.eq(id))
        .lock_shared()
        .one(db)
        .await?
        .context("workspace grant was withdrawn")?;
    workspace::Entity::find_by_id(workspace_id)
        .filter(workspace::Column::IsActive.eq(true))
        .lock_shared()
        .one(db)
        .await?
        .context("workspace is inactive")?;
    Ok(())
}
pub async fn admit(db: &DatabaseTransaction, record: Origin) -> Result<()> {
    lock_grant(
        db,
        &record.pairing,
        &record.workspace_id,
        "",
        &record.publication,
    )
    .await?;
    ensure!(
        !record.revoked && !record.grant_id.is_empty() && !record.scope_id.is_empty(),
        "invalid incoming Task ownership"
    );
    origin::Entity::insert(record.into_active_model())
        .exec(db)
        .await?;
    Ok(())
}
pub async fn reserve(db: &DatabaseTransaction, record: Reference) -> Result<Reference> {
    lock_grant(
        db,
        &record.pairing,
        &record.workspace_id,
        &record.publication,
        &record.grant_id,
    )
    .await?;
    reference::Entity::insert(record.clone().into_active_model())
        .on_conflict(
            OnConflict::columns([reference::Column::Pairing, reference::Column::RequestId])
                .do_nothing()
                .to_owned(),
        )
        .exec_without_returning(db)
        .await?;
    let winner = by_request(db, &record.pairing, &record.request_id)
        .await?
        .context("missing dispatch receipt")?;
    ensure!(
        winner.fingerprint == record.fingerprint
            && winner.thread_id == record.thread_id
            && winner.turn_id == record.turn_id
            && winner.root_thread_id == record.root_thread_id
            && winner.grant_id == record.grant_id
            && winner.scope_id == record.scope_id
            && winner.publication == record.publication
            && !winner.revoked,
        "dispatch conflict"
    );
    Ok(winner)
}
pub async fn incoming(
    db: &impl ConnectionTrait,
    pairing: &str,
    request: &str,
) -> Result<Option<Origin>> {
    Ok(origin::Entity::find()
        .filter(origin::Column::Pairing.eq(pairing))
        .filter(origin::Column::RequestId.eq(request))
        .one(db)
        .await?)
}
pub async fn includes_incoming(
    db: &impl ConnectionTrait,
    tasks: &[String],
    runs: &[String],
) -> Result<bool> {
    use pioneer_entity::task_run as run;
    use sea_orm::sea_query::Query;
    let by_run = Query::select()
        .column(run::Column::TaskId)
        .from(run::Entity)
        .and_where(run::Column::Id.is_in(runs.iter().cloned()))
        .to_owned();
    Ok(origin::Entity::find()
        .select_only()
        .column(origin::Column::Id)
        .filter(
            origin::Column::Id
                .is_in(tasks.iter().cloned())
                .or(origin::Column::Id.in_subquery(by_run)),
        )
        .into_tuple::<String>()
        .one(db)
        .await?
        .is_some())
}

pub async fn origin(db: &impl ConnectionTrait, task_id: &str) -> Result<Option<Origin>> {
    Ok(origin::Entity::find_by_id(task_id).one(db).await?)
}
pub async fn by_request(
    db: &impl ConnectionTrait,
    pairing: &str,
    request: &str,
) -> Result<Option<Reference>> {
    Ok(reference::Entity::find()
        .filter(reference::Column::Pairing.eq(pairing))
        .filter(reference::Column::RequestId.eq(request))
        .one(db)
        .await?)
}
pub async fn reference(db: &impl ConnectionTrait, id: &str) -> Result<Option<Reference>> {
    Ok(reference::Entity::find_by_id(id).one(db).await?)
}
pub async fn remember(
    db: &DatabaseTransaction,
    r: &Reference,
    task_id: &str,
    revision: i64,
    anchor: String,
) -> Result<bool> {
    use reference::Column as C;
    lock_grant(db, &r.pairing, &r.workspace_id, &r.publication, &r.grant_id).await?;
    Ok(reference::Entity::update_many()
        .filter(C::Id.eq(&r.id))
        .filter(C::Revoked.eq(false))
        .filter(C::Revision.lte(revision))
        .filter(
            sea_orm::Condition::any()
                .add(C::RemoteTaskId.is_null())
                .add(C::RemoteTaskId.eq(task_id)),
        )
        .col_expr(C::RemoteTaskId, Expr::value(task_id.to_owned()))
        .col_expr(C::Revision, Expr::value(revision))
        .col_expr(C::Anchor, Expr::value(anchor))
        .exec(db)
        .await?
        .rows_affected
        == 1)
}
pub async fn has_linked_tasks(db: &impl ConnectionTrait, pairing: &str) -> Result<bool> {
    Ok(reference::Entity::find()
        .select_only()
        .column(reference::Column::Id)
        .filter(reference::Column::Pairing.eq(pairing))
        .into_tuple::<String>()
        .one(db)
        .await?
        .is_some()
        || origin::Entity::find()
            .select_only()
            .column(origin::Column::Id)
            .filter(origin::Column::Pairing.eq(pairing))
            .into_tuple::<String>()
            .one(db)
            .await?
            .is_some())
}
pub async fn thread_references(
    db: &impl ConnectionTrait,
    workspace: &str,
    thread: &str,
    after: &str,
) -> Result<Vec<Reference>> {
    use reference::Column as C;
    Ok(reference::Entity::find()
        .filter(C::WorkspaceId.eq(workspace))
        .filter(C::Revoked.eq(false))
        .filter(
            sea_orm::Condition::any()
                .add(C::RootThreadId.eq(thread))
                .add(C::ThreadId.eq(thread)),
        )
        .filter(C::Id.gt(after))
        .order_by_asc(C::Id)
        .limit(64)
        .all(db)
        .await?)
}
pub async fn references(
    db: &impl ConnectionTrait,
    pairing: &str,
    after: &str,
) -> Result<Vec<Reference>> {
    use reference::Column as C;
    Ok(reference::Entity::find()
        .filter(C::Pairing.eq(pairing))
        .filter(C::Id.gt(after))
        .filter(
            sea_orm::Condition::any()
                .add(C::Revoked.eq(false))
                .add(C::RevokePending.eq(true)),
        )
        .order_by_asc(C::Id)
        .limit(64)
        .all(db)
        .await?)
}
pub async fn origins(db: &impl ConnectionTrait, pairing: &str, after: &str) -> Result<Vec<Origin>> {
    use origin::Column as C;
    Ok(origin::Entity::find()
        .filter(C::Pairing.eq(pairing))
        .filter(C::Id.gt(after))
        .order_by_asc(C::Id)
        .limit(64)
        .all(db)
        .await?)
}
pub async fn revoke_reference(
    db: &impl ConnectionTrait,
    id: &str,
    pending: bool,
    anchor: Option<String>,
) -> Result<()> {
    use reference::Column as C;
    let mut update = reference::Entity::update_many().filter(C::Id.eq(id));
    if let Some(anchor) = anchor {
        update = update.col_expr(C::Anchor, Expr::value(anchor));
    }
    update
        .col_expr(C::RevokePending, Expr::value(pending))
        .col_expr(C::Revoked, Expr::value(true))
        .exec(db)
        .await?;
    Ok(())
}
pub async fn revoke_origin(db: &impl ConnectionTrait, id: &str) -> Result<()> {
    origin::Entity::update_many()
        .filter(origin::Column::Id.eq(id))
        .col_expr(origin::Column::Revoked, Expr::value(true))
        .exec(db)
        .await?;
    Ok(())
}

pub async fn linked_turn(
    db: &impl ConnectionTrait,
    turn_id: &str,
) -> Result<Option<(String, String)>> {
    use pioneer_entity::task_run_turn as t;
    use sea_orm::QueryTrait;
    Ok(t::Entity::find()
        .select_only()
        .columns([t::Column::TaskId, t::Column::ThreadId])
        .filter(t::Column::TurnId.eq(turn_id))
        .filter(
            t::Column::TaskId.in_subquery(
                origin::Entity::find()
                    .select_only()
                    .column(origin::Column::Id)
                    .into_query(),
            ),
        )
        .into_tuple()
        .one(db)
        .await?)
}

pub fn shared_scope(a: &Origin, b: &Origin) -> bool {
    !a.revoked
        && !b.revoked
        && a.pairing == b.pairing
        && a.workspace_id == b.workspace_id
        && a.publication == b.publication
        && a.scope_id == b.scope_id
        && a.grant_id == b.grant_id
}
