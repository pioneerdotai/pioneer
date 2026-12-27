//! Gateway-local halves of an accepted delegation. No remote timeline data is
//! persisted in the reference. Pairing is a local key, never a wire parameter.
use anyhow::{Context, Result, ensure};
pub use origin::Model as Origin;
use pioneer_entity::linked_task_closed_request as closed;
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
    // The shared publication lock above also fences a concurrent negative
    // receipt. Closing takes the same lock exclusively, then re-reads origin.
    ensure!(
        closed::Entity::find()
            .filter(closed::Column::Pairing.eq(&record.pairing))
            .filter(closed::Column::RequestId.eq(&record.request_id))
            .one(db)
            .await?
            .is_none(),
        "dispatch already closed"
    );
    origin::Entity::insert(record.into_active_model())
        .exec(db)
        .await?;
    Ok(())
}
pub async fn resolve_admission(
    db: &DatabaseTransaction,
    pair: &str,
    workspace: &str,
    address: &pioneer_protocol::linked_tasks::TaskAddress,
) -> Result<Option<Origin>> {
    use grant::Column as C;
    grant::Entity::find()
        .filter(C::Pairing.eq(pair))
        .filter(C::WorkspaceId.eq(workspace))
        .filter(C::Remote.eq(""))
        .filter(C::GrantId.eq(&address.publication))
        .lock_exclusive()
        .one(db)
        .await?
        .context("publication no longer active")?;
    if let Some(origin) = incoming(db, pair, &address.request_id).await? {
        ensure!(
            origin.grant_id == address.grant_id
                && origin.scope_id == address.scope_id
                && origin.workspace_id == workspace
                && origin.publication == address.publication
                && !origin.revoked,
            "wrong admission scope"
        );
        return Ok(Some(origin));
    }
    closed::Entity::insert(
        closed::Model {
            pairing: pair.into(),
            request_id: address.request_id.clone(),
        }
        .into_active_model(),
    )
    .on_conflict(
        OnConflict::columns([closed::Column::Pairing, closed::Column::RequestId])
            .do_nothing()
            .to_owned(),
    )
    .exec_without_returning(db)
    .await?;
    Ok(None)
}

pub async fn attached_for_turn(
    db: &impl ConnectionTrait,
    thread: &str,
    turn: &str,
) -> Result<Vec<Reference>> {
    use reference::Column as C;
    Ok(reference::Entity::find()
        .filter(C::ThreadId.eq(thread))
        .filter(C::TurnId.eq(turn))
        .filter(C::Attached.eq(true))
        .order_by_asc(C::Id)
        .all(db)
        .await?)
}

pub async fn wait_references(db: &impl ConnectionTrait, ids: &[String]) -> Result<Vec<Reference>> {
    ensure!(ids.len() <= 64, "too many task references");
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    Ok(reference::Entity::find()
        .filter(reference::Column::Id.is_in(ids.iter().cloned()))
        .order_by_asc(reference::Column::Id)
        .all(db)
        .await?)
}

pub async fn by_run(
    db: &impl ConnectionTrait,
    workspace: &str,
    root: &str,
    run: &str,
) -> Result<Option<Reference>> {
    use reference::Column as C;
    let mut refs = reference::Entity::find()
        .filter(C::WorkspaceId.eq(workspace))
        .filter(C::RootThreadId.eq(root))
        .filter(C::RunId.eq(run))
        .filter(C::Revoked.eq(false))
        .limit(2)
        .all(db)
        .await?;
    ensure!(refs.len() <= 1, "ambiguous run");
    Ok(refs.pop())
}

pub async fn parent_cleanup(db: &impl ConnectionTrait, id: &str, pending: bool) -> Result<bool> {
    use reference::Column as C;
    let mut q = reference::Entity::update_many().filter(C::Id.eq(id));
    if pending {
        q = q.filter(C::Attached.eq(true)).filter(C::Revoked.eq(false));
    }
    Ok(q.col_expr(C::ParentCancelPending, Expr::value(pending))
        .exec(db)
        .await?
        .rows_affected
        == 1)
}

pub async fn close_unadmitted(db: &impl ConnectionTrait, id: &str) -> Result<()> {
    use reference::Column as C;
    reference::Entity::update_many()
        .filter(C::Id.eq(id))
        .filter(C::RemoteTaskId.is_null())
        .filter(
            sea_orm::Condition::any()
                .add(C::Attached.eq(true))
                .add(C::RequestId.starts_with("composer-")),
        )
        .col_expr(C::Attached, Expr::value(false))
        .col_expr(C::ParentCancelPending, Expr::value(false))
        .col_expr(C::Revoked, Expr::value(true))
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
    let mut update = reference::Entity::update_many();
    if r.attached {
        update = update.filter(C::Attached.eq(true));
    }
    Ok(update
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
        .col_expr(C::Attached, Expr::value(r.attached))
        .col_expr(C::RunId, Expr::value(r.run_id.clone()))
        .col_expr(C::Observation, Expr::value(r.observation.clone()))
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
        .col_expr(C::ParentCancelPending, Expr::value(false))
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

use pioneer_entity::linked_turn as turn_binding;
use pioneer_entity::linked_turn_author as turn_author;
use pioneer_protocol::TurnAuthorSnapshot;

pub fn prepare_turn_author(
    turn_id: &str,
    author: &TurnAuthorSnapshot,
) -> Result<turn_author::Model> {
    ensure!(author.is_execution_author(), "invalid linked executor");
    Ok(turn_author::Model {
        turn_id: turn_id.to_owned(),
        execution_author: serde_json::to_string(author)?,
    })
}

pub async fn remember_turn_author(
    db: &impl ConnectionTrait,
    author: turn_author::Model,
) -> Result<bool> {
    let inserted = turn_author::Entity::insert(author.into_active_model())
        .on_conflict(
            OnConflict::column(turn_author::Column::TurnId)
                .do_nothing()
                .to_owned(),
        )
        .exec_without_returning(db)
        .await?;
    Ok(inserted > 0)
}

pub async fn turn_authors(
    db: &impl ConnectionTrait,
    ids: &[String],
) -> Result<std::collections::HashMap<String, TurnAuthorSnapshot>> {
    if ids.is_empty() {
        return Ok(Default::default());
    }
    turn_author::Entity::find()
        .filter(turn_author::Column::TurnId.is_in(ids.iter().cloned()))
        .all(db)
        .await?
        .into_iter()
        .map(|row| Ok((row.turn_id, serde_json::from_str(&row.execution_author)?)))
        .collect()
}

pub use turn_binding::Model as TurnBinding;

pub async fn turn_binding(db: &impl ConnectionTrait, turn_id: &str) -> Result<Option<TurnBinding>> {
    Ok(turn_binding::Entity::find_by_id(turn_id).one(db).await?)
}

// A negative receipt is scoped to the same authenticated peer and
// publication as the matching start. Ordinary Task IDs cannot collide.
fn turn_receipt_key(publication: &str, id: &str) -> String {
    format!("foreground:{}:{publication}:{id}", publication.len())
}

pub async fn close_unseen_turn(
    db: &DatabaseTransaction,
    pair: &str,
    workspace: &str,
    publication: &str,
    id: &str,
) -> Result<bool> {
    use grant::Column as C;
    grant::Entity::find()
        .filter(C::Pairing.eq(pair))
        .filter(C::WorkspaceId.eq(workspace))
        .filter(C::Remote.eq(""))
        .filter(C::GrantId.eq(publication))
        .lock_exclusive()
        .one(db)
        .await?
        .context("inactive publication")?;
    if turn_binding(db, id).await?.is_some() {
        return Ok(false);
    }
    closed::Entity::insert(
        closed::Model {
            pairing: pair.to_owned(),
            request_id: turn_receipt_key(publication, id),
        }
        .into_active_model(),
    )
    .on_conflict(
        OnConflict::columns([closed::Column::Pairing, closed::Column::RequestId])
            .do_nothing()
            .to_owned(),
    )
    .exec_without_returning(db)
    .await?;
    Ok(true)
}

pub async fn reserve_turn(db: &DatabaseTransaction, binding: TurnBinding) -> Result<TurnBinding> {
    ensure!(
        !binding.revoked
            && !binding.settled
            && (binding.executor || binding.history_owner)
            && !binding.scope_id.is_empty()
            && !binding.request_id.is_empty()
            && !binding.thread_id.is_empty()
            && binding.fingerprint.len() == 64,
        "invalid linked turn"
    );
    let (remote, grant) = if binding.consumer {
        (binding.publication.as_str(), binding.grant_id.as_str())
    } else {
        ("", binding.publication.as_str())
    };
    lock_grant(db, &binding.pairing, &binding.workspace_id, remote, grant).await?;
    if !binding.consumer {
        ensure!(
            closed::Entity::find_by_id((
                binding.pairing.clone(),
                turn_receipt_key(&binding.publication, &binding.turn_id)
            ))
            .one(db)
            .await?
            .is_none(),
            "foreground admission already closed"
        );
    }
    turn_binding::Entity::insert(binding.clone().into_active_model())
        .on_conflict(
            OnConflict::column(turn_binding::Column::TurnId)
                .do_nothing()
                .to_owned(),
        )
        .exec_without_returning(db)
        .await?;
    let winner = turn_binding(db, &binding.turn_id)
        .await?
        .context("missing linked turn receipt")?;
    ensure!(
        winner.pairing == binding.pairing
            && winner.workspace_id == binding.workspace_id
            && winner.thread_id == binding.thread_id
            && winner.publication == binding.publication
            && winner.scope_id == binding.scope_id
            && winner.grant_id == binding.grant_id
            && winner.fingerprint == binding.fingerprint
            && winner.run_id == binding.run_id
            && winner.request_id == binding.request_id
            && winner.consumer == binding.consumer
            && winner.executor == binding.executor
            && winner.history_owner == binding.history_owner
            && !winner.revoked,
        "linked turn replay conflict"
    );
    Ok(winner)
}

pub async fn unsettled_turns(
    db: &impl ConnectionTrait,
    pairing: &str,
    after: &str,
) -> Result<Vec<TurnBinding>> {
    use turn_binding::Column as C;
    Ok(turn_binding::Entity::find()
        .filter(C::Pairing.eq(pairing))
        .filter(C::Settled.eq(false))
        .filter(C::TurnId.gt(after))
        .order_by_asc(C::TurnId)
        .limit(64)
        .all(db)
        .await?)
}

pub async fn settle_turn(
    db: &impl ConnectionTrait,
    binding: &TurnBinding,
    revoke: bool,
) -> Result<()> {
    use turn_binding::Column as C;
    // Retire the request body and session, keeping only immutable remote
    // attribution for the Gateway identity check on the next startup.
    let attribution = if binding.consumer {
        None
    } else {
        serde_json::from_str::<serde_json::Value>(&binding.admission)
            .ok()
            .and_then(|v| v.pointer("/author/actor/id")?.as_str().map(str::to_owned))
    };
    let retained = attribution
        .map(|id| serde_json::json!({"author":{"actor":{"id":id}}}).to_string())
        .unwrap_or_else(|| "{}".to_owned());
    let mut stmt = turn_binding::Entity::update_many()
        .filter(C::TurnId.eq(&binding.turn_id))
        .filter(C::Fingerprint.eq(&binding.fingerprint))
        .filter(C::Pairing.eq(&binding.pairing))
        .col_expr(C::Settled, Expr::value(true))
        .col_expr(C::Admission, Expr::value(retained));
    if revoke {
        stmt = stmt.col_expr(C::Revoked, Expr::value(true));
    }
    stmt.exec(db).await?;
    Ok(())
}
