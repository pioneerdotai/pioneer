use anyhow::{Context, Result};
use pioneer_crud_payloads::json_projection::{json_path_text, queryable_json};
use pioneer_entity::task;
use pioneer_protocol::{Task, TaskError, TaskResult, TaskStatus, generate_id};
use sea_orm::entity::prelude::DateTimeWithTimeZone;
use sea_orm::sea_query::{Alias, Expr, ExprTrait, OnConflict, Query, SelectStatement};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, Set,
};

use crate::projection::ProjectionWriteOutcome;
use crate::status::{
    is_terminal_task_status, task_executor_kind_from_db, task_executor_kind_to_db,
    task_owner_kind_from_db, task_owner_kind_to_db, task_status_from_db, task_status_to_db,
};
use crate::values::{
    optional_json_value_from_db, optional_json_value_to_db, optional_typed_json_from_db,
    optional_typed_json_to_db, unix_to_datetime,
};

const DB_ID_LEN: usize = 21;

#[derive(Clone, Debug)]
pub struct PreparedTaskProjection(task::ActiveModel);

pub fn prepare_task_projection(task_model: &Task) -> Result<PreparedTaskProjection> {
    active_model_from_task(task_model).map(PreparedTaskProjection)
}

pub fn prepare_task_result_json(result: Option<&TaskResult>) -> Result<Option<String>> {
    result
        .map(|value| serde_json::to_string(value).context("failed to serialize task result"))
        .transpose()
}

pub fn prepare_task_error_json(error: Option<&TaskError>) -> Result<Option<String>> {
    error
        .map(|value| serde_json::to_string(value).context("failed to serialize task error"))
        .transpose()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskRootAccessFilter {
    Local,
    Collaboration {
        allowed_root_thread_ids: Vec<String>,
    },
}

fn root_thread_condition(allowed_root_thread_ids: &[String]) -> Condition {
    if allowed_root_thread_ids.is_empty() {
        return Condition::all().add(Expr::cust("1 = 0"));
    }

    Condition::any()
        .add(task::Column::CreatedByThreadId.is_in(allowed_root_thread_ids.to_vec()))
        .add(
            Condition::all()
                .add(task::Column::OwnerKind.eq("thread"))
                .add(task::Column::OwnerId.is_in(allowed_root_thread_ids.to_vec())),
        )
}

pub fn accessible_task_ids(filter: &TaskRootAccessFilter) -> SelectStatement {
    let TaskRootAccessFilter::Collaboration {
        allowed_root_thread_ids,
    } = filter
    else {
        use pioneer_entity::linked_task_origin as incoming;
        let delegated = Query::select()
            .column(incoming::Column::Id)
            .from(incoming::Entity)
            .to_owned();
        return Query::select()
            .column(task::Column::Id)
            .from(task::Entity)
            .and_where(task::Column::Id.not_in_subquery(delegated.clone()))
            .and_where(
                task::Column::RootTaskId
                    .is_null()
                    .or(task::Column::RootTaskId.not_in_subquery(delegated)),
            )
            .to_owned();
    };
    let accessible_root_ids = Query::select()
        .column(task::Column::Id)
        .from(task::Entity)
        .and_where(task::Column::RootTaskId.is_null())
        .cond_where(root_thread_condition(allowed_root_thread_ids))
        .to_owned();

    Query::select()
        .column(task::Column::Id)
        .from(task::Entity)
        .cond_where(
            Condition::any()
                .add(
                    Condition::all()
                        .add(task::Column::RootTaskId.is_null())
                        .add(root_thread_condition(allowed_root_thread_ids)),
                )
                .add(task::Column::RootTaskId.in_subquery(accessible_root_ids)),
        )
        .to_owned()
}

pub(crate) fn apply_root_access_filter(
    query: sea_orm::Select<task::Entity>,
    filter: Option<&TaskRootAccessFilter>,
) -> sea_orm::Select<task::Entity> {
    match filter {
        Some(filter) => query.filter(task::Column::Id.in_subquery(accessible_task_ids(filter))),
        None => query,
    }
}

pub async fn upsert_prepared_task<C: ConnectionTrait>(
    db: &C,
    prepared: PreparedTaskProjection,
) -> Result<()> {
    let id = prepared.0.id.as_ref().to_owned();
    let old = task::Entity::find_by_id(&id)
        .lock_exclusive()
        .one(db)
        .await?;
    task::Entity::insert(prepared.0)
        .on_conflict(
            OnConflict::column(task::Column::Id)
                .update_columns([
                    task::Column::WorkspaceId,
                    task::Column::OwnerKind,
                    task::Column::OwnerId,
                    task::Column::CreatedByThreadId,
                    task::Column::CreatedByTurnId,
                    task::Column::RootTaskId,
                    task::Column::ParentTaskId,
                    task::Column::ExecutorKind,
                    task::Column::Status,
                    task::Column::Title,
                    task::Column::Goal,
                    task::Column::Priority,
                    task::Column::LifecyclePolicyJson,
                    task::Column::DeliveryPolicyJson,
                    task::Column::RetryPolicyJson,
                    task::Column::TimeoutPolicyJson,
                    task::Column::ConcurrencyPolicyJson,
                    task::Column::MetadataJson,
                    task::Column::ResultJson,
                    task::Column::ErrorJson,
                    task::Column::Revision,
                    task::Column::UpdatedAt,
                    task::Column::CompletedAt,
                ])
                .to_owned(),
        )
        .exec(db)
        .await
        .context("failed to upsert task")?;
    let new = task::Entity::find_by_id(&id)
        .lock_exclusive()
        .one(db)
        .await?;
    super::task_child_producers::task_change(db, old.as_ref(), new.as_ref()).await?;
    super::task_occurrence_producers::task_change(db, old.as_ref(), new.as_ref()).await?;
    Ok(())
}

pub async fn find_task_by_id<C: ConnectionTrait>(
    db: &C,
    task_id: &str,
) -> Result<Option<task::Model>> {
    task::Entity::find_by_id(task_id.to_owned())
        .one(db)
        .await
        .context("failed to query task by id")
}

pub async fn list_tasks_by_workspace_status_scoped<C: ConnectionTrait>(
    db: &C,
    workspace_id: &str,
    status: Option<&str>,
    limit: Option<u64>,
    offset: Option<u64>,
    access: Option<&TaskRootAccessFilter>,
) -> Result<Vec<task::Model>> {
    let mut query = apply_root_access_filter(
        task::Entity::find()
            .filter(task::Column::WorkspaceId.eq(workspace_id.to_owned()))
            .order_by_desc(task::Column::UpdatedAt)
            .order_by_asc(task::Column::Id),
        access,
    );

    if let Some(status) = status {
        let persisted_status = task::Column::Status;
        let status_filter = match status {
            "waiting" => persisted_status
                .is_in(["waiting", "blocked"])
                .and(crate::projection::effective_task_status_expr().eq(status)),
            "blocked" => persisted_status
                .eq(status)
                .and(crate::projection::effective_task_status_expr().eq(status)),
            _ => persisted_status.eq(status),
        };
        query = query.filter(status_filter);
    }
    if let Some(limit) = limit {
        query = query.limit(limit);
    }
    if let Some(offset) = offset {
        query = query.offset(offset);
    }

    query
        .all(db)
        .await
        .context("failed to list root-authorized workspace tasks")
}

pub async fn list_tasks_by_owner_scoped<C: ConnectionTrait>(
    db: &C,
    workspace_id: &str,
    owner_kind: &str,
    owner_id: Option<&str>,
    limit: Option<u64>,
    offset: Option<u64>,
    access: Option<&TaskRootAccessFilter>,
) -> Result<Vec<task::Model>> {
    let mut query = apply_root_access_filter(
        task::Entity::find()
            .filter(task::Column::WorkspaceId.eq(workspace_id.to_owned()))
            .filter(task::Column::OwnerKind.eq(owner_kind.to_owned()))
            .order_by_desc(task::Column::UpdatedAt)
            .order_by_asc(task::Column::Id),
        access,
    );

    query = match owner_id {
        Some(owner_id) => query.filter(task::Column::OwnerId.eq(owner_id.to_owned())),
        None => query.filter(task::Column::OwnerId.is_null()),
    };
    if let Some(limit) = limit {
        query = query.limit(limit);
    }
    if let Some(offset) = offset {
        query = query.offset(offset);
    }

    query
        .all(db)
        .await
        .context("failed to list root-authorized owner tasks")
}

pub async fn list_tasks_by_parent_scoped<C: ConnectionTrait>(
    db: &C,
    parent_task_id: &str,
    access: Option<&TaskRootAccessFilter>,
    limit: Option<u64>,
    offset: Option<u64>,
) -> Result<Vec<task::Model>> {
    let mut query = apply_root_access_filter(
        task::Entity::find()
            .filter(task::Column::ParentTaskId.eq(parent_task_id.to_owned()))
            .order_by_asc(task::Column::CreatedAt)
            .order_by_asc(task::Column::Id),
        access,
    );
    if let Some(limit) = limit {
        query = query.limit(limit);
    }
    if let Some(offset) = offset {
        query = query.offset(offset);
    }
    query
        .all(db)
        .await
        .context("failed to list root-authorized child tasks")
}

pub async fn list_tasks_by_root<C: ConnectionTrait>(
    db: &C,
    root_task_id: &str,
    limit: Option<u64>,
) -> Result<Vec<task::Model>> {
    let mut query = task::Entity::find()
        .filter(task::Column::RootTaskId.eq(root_task_id.to_owned()))
        .order_by_asc(task::Column::CreatedAt)
        .order_by_asc(task::Column::Id);
    if let Some(limit) = limit {
        query = query.limit(limit);
    }
    query.all(db).await.context("failed to list root task tree")
}

pub async fn list_tasks_by_root_scoped<C: ConnectionTrait>(
    db: &C,
    root_task_id: &str,
    access: Option<&TaskRootAccessFilter>,
    limit: Option<u64>,
    offset: Option<u64>,
) -> Result<Vec<task::Model>> {
    let mut query = apply_root_access_filter(
        task::Entity::find()
            .filter(task::Column::RootTaskId.eq(root_task_id.to_owned()))
            .order_by_asc(task::Column::CreatedAt)
            .order_by_asc(task::Column::Id),
        access,
    );
    if let Some(limit) = limit {
        query = query.limit(limit);
    }
    if let Some(offset) = offset {
        query = query.offset(offset);
    }
    query
        .all(db)
        .await
        .context("failed to list root-authorized task tree")
}
pub async fn list_tasks_by_creator_turns<C: ConnectionTrait>(
    db: &C,
    thread_id: &str,
    turn_ids: &[String],
) -> Result<Vec<task::Model>> {
    if turn_ids.is_empty() {
        return Ok(Vec::new());
    }
    task::Entity::find()
        .filter(task::Column::CreatedByThreadId.eq(thread_id.to_owned()))
        .filter(task::Column::CreatedByTurnId.is_in(turn_ids.to_vec()))
        .order_by_asc(task::Column::CreatedAt)
        .all(db)
        .await
        .context("failed to list tasks by creator turns")
}

pub async fn list_tasks_by_creator_turn<C: ConnectionTrait>(
    db: &C,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
) -> Result<Vec<task::Model>> {
    task::Entity::find()
        .filter(task::Column::WorkspaceId.eq(workspace_id.to_owned()))
        .filter(task::Column::CreatedByThreadId.eq(thread_id.to_owned()))
        .filter(task::Column::CreatedByTurnId.eq(turn_id.to_owned()))
        .order_by_asc(task::Column::CreatedAt)
        .all(db)
        .await
        .context("failed to list tasks by exact creator turn")
}

pub async fn update_task_status<C: ConnectionTrait>(
    db: &C,
    task_id: &str,
    status: TaskStatus,
    updated_at: DateTimeWithTimeZone,
    completed_at: Option<DateTimeWithTimeZone>,
) -> Result<ProjectionWriteOutcome> {
    let Some(model) = task::Entity::find_by_id(task_id)
        .lock_exclusive()
        .one(db)
        .await?
    else {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task `{task_id}` missing for status update"),
        });
    };
    if let Some(outcome) = terminal_task_transition_guard(task_id, model.status.as_str(), status) {
        return Ok(outcome);
    }

    let result = task::Entity::update_many()
        .filter(task::Column::Id.eq(task_id.to_owned()))
        .col_expr(task::Column::Status, Expr::value(task_status_to_db(status)))
        .col_expr(task::Column::UpdatedAt, Expr::value(updated_at))
        .col_expr(task::Column::CompletedAt, Expr::value(completed_at))
        .exec(db)
        .await
        .context("failed to update task status")?;
    if result.rows_affected == 0 {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task `{task_id}` status update affected zero rows"),
        });
    }
    let new = task::Entity::find_by_id(task_id)
        .lock_exclusive()
        .one(db)
        .await?;
    super::task_child_producers::task_change(db, Some(&model), new.as_ref()).await?;
    super::task_occurrence_producers::task_change(db, Some(&model), new.as_ref()).await?;
    Ok(ProjectionWriteOutcome::Applied)
}

pub async fn update_task_result_json<C: ConnectionTrait>(
    db: &C,
    task_id: &str,
    status: TaskStatus,
    result_json: Option<String>,
    updated_at: DateTimeWithTimeZone,
    completed_at: Option<DateTimeWithTimeZone>,
) -> Result<ProjectionWriteOutcome> {
    let Some(model) = task::Entity::find_by_id(task_id)
        .lock_exclusive()
        .one(db)
        .await?
    else {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task `{task_id}` missing for result update"),
        });
    };
    if let Some(outcome) = terminal_task_transition_guard(task_id, model.status.as_str(), status) {
        return Ok(outcome);
    }

    let result = task::Entity::update_many()
        .filter(task::Column::Id.eq(task_id.to_owned()))
        .filter(task::Column::Revision.lt(i64::MAX))
        .col_expr(task::Column::Status, Expr::value(task_status_to_db(status)))
        .col_expr(task::Column::ResultJson, Expr::value(result_json))
        .col_expr(task::Column::UpdatedAt, Expr::value(updated_at))
        .col_expr(task::Column::CompletedAt, Expr::value(completed_at))
        .col_expr(task::Column::Revision, Expr::cust("revision + 1"))
        .exec(db)
        .await
        .context("failed to update task result")?;
    if result.rows_affected == 0 {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task `{task_id}` result update affected zero rows"),
        });
    }
    let new = task::Entity::find_by_id(task_id)
        .lock_exclusive()
        .one(db)
        .await?;
    super::task_child_producers::task_change(db, Some(&model), new.as_ref()).await?;
    super::task_occurrence_producers::task_change(db, Some(&model), new.as_ref()).await?;
    Ok(ProjectionWriteOutcome::Applied)
}

pub async fn update_task_error_json<C: ConnectionTrait>(
    db: &C,
    task_id: &str,
    status: TaskStatus,
    error_json: Option<String>,
    updated_at: DateTimeWithTimeZone,
    completed_at: Option<DateTimeWithTimeZone>,
) -> Result<ProjectionWriteOutcome> {
    let Some(model) = task::Entity::find_by_id(task_id)
        .lock_exclusive()
        .one(db)
        .await?
    else {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task `{task_id}` missing for error update"),
        });
    };
    if let Some(outcome) = terminal_task_transition_guard(task_id, model.status.as_str(), status) {
        return Ok(outcome);
    }

    let result = task::Entity::update_many()
        .filter(task::Column::Id.eq(task_id.to_owned()))
        .filter(task::Column::Revision.lt(i64::MAX))
        .col_expr(task::Column::Status, Expr::value(task_status_to_db(status)))
        .col_expr(task::Column::ErrorJson, Expr::value(error_json))
        .col_expr(task::Column::UpdatedAt, Expr::value(updated_at))
        .col_expr(task::Column::CompletedAt, Expr::value(completed_at))
        .col_expr(task::Column::Revision, Expr::cust("revision + 1"))
        .exec(db)
        .await
        .context("failed to update task error")?;
    if result.rows_affected == 0 {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task `{task_id}` error update affected zero rows"),
        });
    }
    let new = task::Entity::find_by_id(task_id)
        .lock_exclusive()
        .one(db)
        .await?;
    super::task_child_producers::task_change(db, Some(&model), new.as_ref()).await?;
    super::task_occurrence_producers::task_change(db, Some(&model), new.as_ref()).await?;
    Ok(ProjectionWriteOutcome::Applied)
}

fn terminal_task_transition_guard(
    task_id: &str,
    current_status_db: &str,
    next_status: TaskStatus,
) -> Option<ProjectionWriteOutcome> {
    let Some(current_status) = task_status_from_db(current_status_db) else {
        return Some(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task `{task_id}` has unknown status `{current_status_db}`"),
        });
    };

    if !is_terminal_task_status(current_status) {
        return None;
    }
    // `Blocked` is terminal for execution, but remains explicitly
    // administrable: a caller with TaskCancel authority may close it.
    if current_status == TaskStatus::Blocked && next_status == TaskStatus::Cancelled {
        return None;
    }
    if current_status == next_status {
        return Some(ProjectionWriteOutcome::NoopDuplicateTerminal);
    }
    if !is_terminal_task_status(next_status) {
        return Some(ProjectionWriteOutcome::NoopAlreadyTerminal);
    }

    Some(ProjectionWriteOutcome::InvariantViolation {
        reason: format!(
            "task `{task_id}` cannot transition from terminal `{current_status_db}` to `{}`",
            task_status_to_db(next_status)
        ),
    })
}

fn active_model_from_task(task_model: &Task) -> Result<task::ActiveModel> {
    Ok(task::ActiveModel {
        id: Set(if task_model.id.is_empty() {
            generate_id(DB_ID_LEN)
        } else {
            task_model.id.clone()
        }),
        workspace_id: Set(task_model.workspace_id.clone()),
        owner_kind: Set(task_owner_kind_to_db(task_model.owner_kind).to_owned()),
        owner_id: Set(task_model.owner_id.clone()),
        created_by_thread_id: Set(task_model.created_by_thread_id.clone()),
        created_by_turn_id: Set(task_model.created_by_turn_id.clone()),
        root_task_id: Set(task_model.root_task_id.clone()),
        parent_task_id: Set(task_model.parent_task_id.clone()),
        executor_kind: Set(task_executor_kind_to_db(task_model.executor_kind).to_owned()),
        status: Set(task_status_to_db(task_model.status).to_owned()),
        title: Set(task_model.title.clone()),
        goal: Set(task_model.goal.clone()),
        priority: Set(task_model.priority),
        lifecycle_policy_json: Set(optional_json_value_to_db(&task_model.lifecycle_policy)?),
        delivery_policy_json: Set(optional_json_value_to_db(&task_model.delivery_policy)?),
        retry_policy_json: Set(optional_json_value_to_db(&task_model.retry_policy)?),
        timeout_policy_json: Set(optional_json_value_to_db(&task_model.timeout_policy)?),
        concurrency_policy_json: Set(optional_json_value_to_db(&task_model.concurrency_policy)?),
        metadata_json: Set(optional_json_value_to_db(&task_model.metadata)?),
        result_json: Set(optional_typed_json_to_db(&task_model.result)?),
        error_json: Set(optional_typed_json_to_db(&task_model.error)?),
        revision: Set(task_model.revision),
        created_at: Set(unix_to_datetime(task_model.created_at)),
        updated_at: Set(unix_to_datetime(task_model.updated_at)),
        completed_at: Set(task_model.completed_at.map(unix_to_datetime)),
    })
}

// Delivery writer preflight needs ownership, not the Task's potentially large
// goal/result/error payloads or accumulated run history.
#[derive(Clone, Debug, PartialEq, Eq, sea_orm::FromQueryResult)]
pub struct TaskDeliveryTaskFacts {
    pub id: String,
    pub workspace_id: String,
    pub executor_kind: String,
    pub owner_kind: String,
    pub owner_id: Option<String>,
}

pub async fn find_delivery_task_facts<C: ConnectionTrait>(
    db: &C,
    id: &str,
) -> Result<Option<TaskDeliveryTaskFacts>> {
    task::Entity::find_by_id(id.to_owned())
        .select_only()
        .columns([
            task::Column::Id,
            task::Column::WorkspaceId,
            task::Column::ExecutorKind,
            task::Column::OwnerKind,
            task::Column::OwnerId,
        ])
        .into_model::<TaskDeliveryTaskFacts>()
        .one(db)
        .await
        .context("failed to read Task delivery ownership facts")
}

pub use crate::projection::finish_requested_expr;

/// Read the server-owned admission fence without decoding potentially large metadata.
pub async fn finish_requested<C: ConnectionTrait>(db: &C, task_id: &str) -> Result<bool> {
    Ok(task::Entity::find_by_id(task_id.to_owned())
        .select_only()
        .column(task::Column::Id)
        .filter(finish_requested_expr())
        .into_tuple::<String>()
        .one(db)
        .await?
        .is_some())
}

pub async fn finish_first_run<C: ConnectionTrait>(db: &C, task_id: &str) -> Result<Option<i64>> {
    Ok(task::Entity::find_by_id(task_id.to_owned())
        .select_only()
        .expr_as(
            json_path_text(
                queryable_json(Expr::col(task::Column::MetadataJson)),
                &["finishRequest", "firstRunNumber"],
            )
            .cast_as(Alias::new("bigint")),
            "first_run",
        )
        .into_tuple::<Option<i64>>()
        .one(db)
        .await?
        .flatten())
}

pub fn task_from_db_model(model: pioneer_entity::task::Model) -> Result<Task> {
    let owner_kind = task_owner_kind_from_db(model.owner_kind.as_str())
        .with_context(|| format!("unknown task owner kind `{}`", model.owner_kind))?;
    let executor_kind = task_executor_kind_from_db(model.executor_kind.as_str())
        .with_context(|| format!("unknown task executor kind `{}`", model.executor_kind))?;
    let status = task_status_from_db(model.status.as_str())
        .with_context(|| format!("unknown task status `{}`", model.status))?;

    Ok(Task {
        id: model.id,
        workspace_id: model.workspace_id,
        owner_kind,
        owner_id: model.owner_id,
        created_by_thread_id: model.created_by_thread_id,
        created_by_turn_id: model.created_by_turn_id,
        root_task_id: model.root_task_id,
        parent_task_id: model.parent_task_id,
        executor_kind,
        status,
        title: model.title,
        goal: model.goal,
        priority: model.priority,
        lifecycle_policy: optional_json_value_from_db(model.lifecycle_policy_json)?,
        delivery_policy: optional_json_value_from_db(model.delivery_policy_json)?,
        retry_policy: optional_json_value_from_db(model.retry_policy_json)?,
        timeout_policy: optional_json_value_from_db(model.timeout_policy_json)?,
        concurrency_policy: optional_json_value_from_db(model.concurrency_policy_json)?,
        metadata: optional_json_value_from_db(model.metadata_json)?,
        result: optional_typed_json_from_db(model.result_json)?,
        error: optional_typed_json_from_db(model.error_json)?,
        revision: model.revision,
        created_at: model.created_at.timestamp(),
        updated_at: model.updated_at.timestamp(),
        completed_at: model.completed_at.map(|value| value.timestamp()),
    })
}
