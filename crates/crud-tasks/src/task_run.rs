use anyhow::{Context, Result};
use pioneer_entity::task_run;
use pioneer_protocol::{TaskError, TaskResult, TaskRun, TaskRunStatus};
use sea_orm::entity::prelude::DateTimeWithTimeZone;
use sea_orm::sea_query::{Expr, ExprTrait, OnConflict, Query};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect, Set,
};

use crate::projection::ProjectionWriteOutcome;
use crate::status::{
    is_terminal_task_run_status, task_executor_kind_from_db, task_executor_kind_to_db,
    task_run_status_from_db, task_run_status_to_db,
};
use crate::values::{optional_typed_json_from_db, optional_typed_json_to_db, unix_to_datetime};

#[derive(Clone, Debug)]
pub struct PreparedTaskRunProjection(task_run::ActiveModel);

pub fn prepare_run_projection(run: &TaskRun) -> Result<PreparedTaskRunProjection> {
    active_model_from_run(run).map(PreparedTaskRunProjection)
}

pub fn prepare_run_result_json(result: Option<&TaskResult>) -> Result<Option<String>> {
    result
        .map(|value| serde_json::to_string(value).context("failed to serialize task run result"))
        .transpose()
}

pub fn prepare_run_error_json(error: Option<&TaskError>) -> Result<Option<String>> {
    error
        .map(|value| serde_json::to_string(value).context("failed to serialize task run error"))
        .transpose()
}

pub async fn upsert_run<C: ConnectionTrait>(db: &C, run: &TaskRun) -> Result<()> {
    upsert_prepared_run(db, prepare_run_projection(run)?).await
}

pub async fn upsert_prepared_run<C: ConnectionTrait>(
    db: &C,
    prepared: PreparedTaskRunProjection,
) -> Result<()> {
    let id = prepared.0.id.as_ref().to_owned();
    let old = task_run::Entity::find_by_id(&id)
        .lock_exclusive()
        .one(db)
        .await?;
    task_run::Entity::insert(prepared.0)
        .on_conflict(
            OnConflict::column(task_run::Column::Id)
                .update_columns([
                    task_run::Column::TaskId,
                    task_run::Column::TriggerId,
                    task_run::Column::TriggerInputJson,
                    task_run::Column::ParentRunId,
                    task_run::Column::RunGroupId,
                    task_run::Column::AttemptNumber,
                    task_run::Column::RetryOfRunId,
                    task_run::Column::ReadyAt,
                    task_run::Column::RunNumber,
                    task_run::Column::Status,
                    task_run::Column::ExecutorKind,
                    task_run::Column::StartedAt,
                    task_run::Column::CompletedAt,
                    task_run::Column::HeartbeatAt,
                    task_run::Column::LockedBy,
                    task_run::Column::LockExpiresAt,
                    task_run::Column::ResultJson,
                    task_run::Column::ErrorJson,
                    task_run::Column::UpdatedAt,
                ])
                .to_owned(),
        )
        .exec(db)
        .await
        .context("failed to upsert task run")?;
    let new = task_run::Entity::find_by_id(&id)
        .lock_exclusive()
        .one(db)
        .await?;
    super::task_child_producers::run_change(db, old.as_ref(), new.as_ref()).await?;
    super::task_occurrence_producers::run_change(db, old.as_ref(), new.as_ref()).await?;
    Ok(())
}

fn missing_completion() -> Condition {
    Condition::all()
        .add(task_run::Column::Status.is_in([
            "succeeded",
            "failed",
            "blocked",
            "cancelled",
            "timed_out",
        ]))
        .add(task_run::Column::CompletedAt.is_null())
}

pub async fn missing_completion_high_watermark(
    db: &impl ConnectionTrait,
) -> Result<Option<String>> {
    task_run::Entity::find()
        .select_only()
        .column(task_run::Column::Id)
        .filter(missing_completion())
        .order_by_desc(task_run::Column::Id)
        .into_tuple()
        .one(db)
        .await
        .context("failed to load terminal task_run repair high-watermark")
}

pub async fn missing_completion_page(
    db: &impl ConnectionTrait,
    high_watermark: &str,
    cursor: Option<&str>,
    limit: u64,
) -> Result<Vec<String>> {
    let mut query = task_run::Entity::find()
        .select_only()
        .column(task_run::Column::Id)
        .filter(missing_completion())
        .filter(task_run::Column::Id.lte(high_watermark))
        .order_by_asc(task_run::Column::Id)
        .limit(limit);
    if let Some(cursor) = cursor {
        query = query.filter(task_run::Column::Id.gt(cursor));
    }
    query
        .into_tuple()
        .all(db)
        .await
        .context("failed to load terminal task_run repair batch")
}

pub async fn repair_missing_completion(
    tx: &DatabaseTransaction,
    run_ids: Vec<String>,
    completed_at: DateTimeWithTimeZone,
) -> Result<usize> {
    let previous = task_run::Entity::find()
        .filter(task_run::Column::Id.is_in(run_ids))
        .filter(missing_completion())
        .order_by_asc(task_run::Column::Id)
        .lock_exclusive()
        .all(tx)
        .await?;
    if previous.is_empty() {
        return Ok(0);
    }

    let repaired = task_run::Entity::update_many()
        .filter(task_run::Column::Id.is_in(previous.iter().map(|row| row.id.clone())))
        .col_expr(
            task_run::Column::CompletedAt,
            Expr::value(Some(completed_at)),
        )
        .exec_with_returning(tx)
        .await
        .context("failed to repair terminal runs missing completed_at")?;
    let repaired_count = repaired.len();
    let repaired = repaired
        .into_iter()
        .map(|row| (row.id.clone(), row))
        .collect::<std::collections::HashMap<_, _>>();
    for old in &previous {
        if let Some(new) = repaired.get(&old.id) {
            crate::task_occurrence_producers::run_change(tx, Some(old), Some(new)).await?;
        }
    }
    Ok(repaired_count)
}

pub async fn find_run_by_id<C: ConnectionTrait>(
    db: &C,
    run_id: &str,
) -> Result<Option<task_run::Model>> {
    task_run::Entity::find_by_id(run_id.to_owned())
        .one(db)
        .await
        .context("failed to query task run by id")
}

pub async fn find_retry_successor<C: ConnectionTrait>(
    db: &C,
    run_id: &str,
) -> Result<Option<task_run::Model>> {
    let mut rows = task_run::Entity::find()
        .filter(task_run::Column::RetryOfRunId.eq(run_id.to_owned()))
        .limit(2)
        .all(db)
        .await
        .context("failed to query exact task retry successor")?;
    if rows.len() > 1 {
        anyhow::bail!("terminal Task run has multiple retry successors");
    }
    Ok(rows.pop())
}

pub use crate::webhook_run::{has_webhook_sibling_activity, is_webhook_queue_run};

/// Bounded facts for draining an ordinary task with accepted extra runs.
#[derive(Clone, Debug, PartialEq)]
pub struct AdditionalCompletionRuns {
    pub pending_run_id: Option<String>,
    pub outcome: Option<task_run::Model>,
}

pub async fn additional_completion_runs<C: ConnectionTrait>(
    db: &C,
    task_id: &str,
    excluding: &str,
) -> Result<Option<AdditionalCompletionRuns>> {
    use pioneer_entity::task_run::{Column, Entity};
    let task_runs = Entity::find().filter(Column::TaskId.eq(task_id.to_owned()));
    let additional = task_runs
        .clone()
        .filter(Column::TriggerId.is_null())
        .select_only()
        .column(Column::Id)
        .into_tuple::<String>()
        .one(db)
        .await?;
    if additional.is_none() {
        return Ok(None);
    }
    let siblings = task_runs.filter(Column::Id.ne(excluding.to_owned()));
    let pending_run_id = siblings
        .clone()
        .filter(Column::Status.is_in([
            "queued",
            "starting",
            "running",
            "waiting",
            "waiting_review",
        ]))
        .order_by_asc(Column::RunNumber)
        .select_only()
        .column(Column::Id)
        .into_tuple::<String>()
        .one(db)
        .await?;
    // A failed attempt with a retry successor is not that occurrence's final
    // outcome. Preserve unsuperseded failures when the last sibling succeeds.
    let retry_sources = Query::select()
        .column(Column::RetryOfRunId)
        .from(Entity)
        .and_where(Column::TaskId.eq(task_id.to_owned()))
        .and_where(Column::RetryOfRunId.is_not_null())
        .to_owned();
    let outcome = siblings
        .filter(Column::Status.is_in(["failed", "blocked", "cancelled", "timed_out"]))
        .filter(Column::Id.not_in_subquery(retry_sources))
        .order_by_desc(Column::RunNumber)
        .one(db)
        .await?;
    Ok(Some(AdditionalCompletionRuns {
        pending_run_id,
        outcome,
    }))
}

pub async fn find_latest_numbered_run<C: ConnectionTrait>(
    db: &C,
    task_id: &str,
) -> Result<Option<task_run::Model>> {
    task_run::Entity::find()
        .filter(task_run::Column::TaskId.eq(task_id.to_owned()))
        .order_by_desc(task_run::Column::RunNumber)
        .one(db)
        .await
        .context("failed to query latest numbered task run")
}

pub async fn list_runs_by_task<C: ConnectionTrait>(
    db: &C,
    task_id: &str,
) -> Result<Vec<task_run::Model>> {
    task_run::Entity::find()
        .filter(task_run::Column::TaskId.eq(task_id.to_owned()))
        .order_by_asc(task_run::Column::RunNumber)
        .all(db)
        .await
        .context("failed to list task runs")
}

/// Finds the first run that prevents reopening an older blocked run.
///
/// This is deliberately a bounded SQL query. Resume fencing must be checked
/// again while the writer transaction is open, but it must not materialize and
/// inspect the task's complete run history while holding the physical writer.
pub async fn find_conflicting_successor_run<C: ConnectionTrait>(
    db: &C,
    task_id: &str,
    current_run_id: &str,
    current_run_number: i64,
) -> Result<Option<task_run::Model>> {
    let terminal_statuses = [
        TaskRunStatus::Succeeded,
        TaskRunStatus::Failed,
        TaskRunStatus::Blocked,
        TaskRunStatus::Cancelled,
        TaskRunStatus::TimedOut,
    ]
    .map(task_run_status_to_db);

    task_run::Entity::find()
        .filter(task_run::Column::TaskId.eq(task_id.to_owned()))
        .filter(task_run::Column::Id.ne(current_run_id.to_owned()))
        .filter(
            Condition::any()
                .add(task_run::Column::RunNumber.gt(current_run_number))
                .add(task_run::Column::Status.is_not_in(terminal_statuses)),
        )
        .order_by_asc(task_run::Column::RunNumber)
        .order_by_asc(task_run::Column::CreatedAt)
        .limit(1)
        .one(db)
        .await
        .context("failed to find conflicting successor task run")
}

pub async fn list_runs_by_tasks<C: ConnectionTrait>(
    db: &C,
    task_ids: &[String],
) -> Result<Vec<task_run::Model>> {
    if task_ids.is_empty() {
        return Ok(Vec::new());
    }
    task_run::Entity::find()
        .filter(task_run::Column::TaskId.is_in(task_ids.to_vec()))
        .order_by_asc(task_run::Column::CreatedAt)
        .order_by_asc(task_run::Column::RunNumber)
        .all(db)
        .await
        .context("failed to list task runs by tasks")
}

pub async fn list_runs_by_ids<C: ConnectionTrait>(
    db: &C,
    run_ids: &[String],
) -> Result<Vec<task_run::Model>> {
    if run_ids.is_empty() {
        return Ok(Vec::new());
    }
    task_run::Entity::find()
        .filter(task_run::Column::Id.is_in(run_ids.to_vec()))
        .all(db)
        .await
        .context("failed to list task runs by ids")
}

pub async fn list_runs_by_status<C: ConnectionTrait>(
    db: &C,
    status: TaskRunStatus,
    limit: u64,
) -> Result<Vec<task_run::Model>> {
    task_run::Entity::find()
        .filter(task_run::Column::Status.eq(task_run_status_to_db(status)))
        .order_by_asc(task_run::Column::CreatedAt)
        .limit(limit)
        .all(db)
        .await
        .context("failed to list task runs by status")
}

pub async fn list_scheduler_queued_runs<C: ConnectionTrait>(
    db: &C,
    task_id: &str,
) -> Result<Vec<task_run::Model>> {
    task_run::Entity::find()
        .filter(task_run::Column::TaskId.eq(task_id))
        .filter(task_run::Column::Status.eq("queued"))
        .order_by_asc(task_run::Column::ReadyAt)
        .limit(1024)
        .all(db)
        .await
        .context("failed to load task scheduler queue")
}

/// Rotating recovery audit. The status predicate uses idx_task_run_status;
/// ID is the portable keyset fence and bounds materialized rows per quantum.
pub async fn list_recovery_runs<C: ConnectionTrait>(
    db: &C,
    status: TaskRunStatus,
    after_id: Option<&str>,
    limit: u64,
) -> Result<Vec<task_run::Model>> {
    list_recovery_runs_through(db, status, after_id, None, limit).await
}

pub async fn list_recovery_runs_through<C: ConnectionTrait>(
    db: &C,
    status: TaskRunStatus,
    after_id: Option<&str>,
    upper: Option<&str>,
    limit: u64,
) -> Result<Vec<task_run::Model>> {
    let mut query =
        task_run::Entity::find().filter(task_run::Column::Status.eq(task_run_status_to_db(status)));
    if let Some(after_id) = after_id {
        query = query.filter(task_run::Column::Id.gt(after_id));
    }
    if let Some(id) = upper {
        query = query.filter(task_run::Column::Id.lte(id));
    }
    query
        .order_by_asc(task_run::Column::Id)
        .limit(limit)
        .all(db)
        .await
        .context("failed to audit task recovery runs")
}

pub async fn list_recovery_runs_for_task<C: ConnectionTrait>(
    db: &C,
    task_id: &str,
    status: TaskRunStatus,
    limit: u64,
) -> Result<Vec<task_run::Model>> {
    task_run::Entity::find()
        .filter(task_run::Column::TaskId.eq(task_id))
        .filter(task_run::Column::Status.eq(task_run_status_to_db(status)))
        .order_by_asc(task_run::Column::Id)
        .limit(limit)
        .all(db)
        .await
        .context("failed to reload task recovery runs")
}

// Event-only and mixed subscription tasks keep their durable queue while
// paused. Ordinary schedule queues retain the previous dispatch semantics.
fn subscription_dispatch_allowed() -> Expr {
    use pioneer_entity::task_trigger::{Column as Trigger, Entity as Triggers};
    let paused = Query::select()
        .expr(1)
        .from(Triggers)
        .and_where(
            Expr::col((Triggers, Trigger::Id))
                .eq(Expr::col((task_run::Entity, task_run::Column::TriggerId))),
        )
        .and_where(Expr::col((Triggers, Trigger::Kind)).eq("dependency"))
        .and_where(Expr::col((Triggers, Trigger::Status)).eq("paused"))
        .to_owned();
    Expr::exists(paused).not()
}

pub async fn is_paused_subscription_run(
    db: &impl ConnectionTrait,
    run: &task_run::Model,
) -> Result<bool> {
    let Some(trigger_id) = &run.trigger_id else {
        return Ok(false);
    };
    let Some(trigger) = crate::task_trigger::find_trigger_by_id(db, trigger_id).await? else {
        return Ok(false);
    };
    if trigger.status != "paused" {
        return Ok(false);
    }
    if trigger.kind == "dependency" {
        return Ok(true);
    }
    // Editing a paused subscription can replace its trigger kind. An
    // occurrence already prepared under that subscription still honors pause.
    let input = optional_typed_json_from_db::<pioneer_protocol::TaskRunTriggerInput>(
        run.trigger_input_json.clone(),
    )?;
    Ok(input.is_some_and(|input| input.task_event.is_some() || input.scheduled_at.is_some()))
}

pub async fn list_queued_schedule<C: ConnectionTrait>(
    db: &C,
    limit: u64,
) -> Result<Vec<task_run::Model>> {
    task_run::Entity::find()
        .filter(subscription_dispatch_allowed())
        .filter(task_run::Column::Status.eq("queued"))
        .order_by_asc(task_run::Column::ReadyAt)
        .order_by_asc(task_run::Column::Id)
        .limit(limit)
        .all(db)
        .await
        .context("failed to reconstruct queued task schedule")
}

/// Rotating due fallback prevents a full page waiting for capacity from hiding
/// another task. Eligibility is in SQL before the page limit.
pub async fn list_scheduler_due_runs<C: ConnectionTrait>(
    db: &C,
    now: DateTimeWithTimeZone,
    after_id: Option<&str>,
    limit: u64,
) -> Result<Vec<task_run::Model>> {
    list_scheduler_due_runs_through(db, now, after_id, None, limit).await
}

pub async fn list_scheduler_due_runs_through<C: ConnectionTrait>(
    db: &C,
    now: DateTimeWithTimeZone,
    after_id: Option<&str>,
    upper: Option<&str>,
    limit: u64,
) -> Result<Vec<task_run::Model>> {
    let mut query = task_run::Entity::find()
        .filter(subscription_dispatch_allowed())
        .filter(task_run::Column::Status.eq("queued"))
        .filter(
            task_run::Column::ReadyAt
                .is_null()
                .or(task_run::Column::ReadyAt.lte(now)),
        );
    if let Some(after_id) = after_id {
        query = query.filter(task_run::Column::Id.gt(after_id));
    }
    if let Some(id) = upper {
        query = query.filter(task_run::Column::Id.lte(id));
    }
    query
        .order_by_asc(task_run::Column::Id)
        .limit(limit)
        .all(db)
        .await
        .context("failed to discover task scheduler due runs")
}

pub async fn list_due_retry_runs<C: ConnectionTrait>(
    db: &C,
    now: DateTimeWithTimeZone,
    limit: u64,
) -> Result<Vec<task_run::Model>> {
    task_run::Entity::find()
        .filter(subscription_dispatch_allowed())
        .filter(task_run::Column::Status.eq(task_run_status_to_db(TaskRunStatus::Queued)))
        .filter(task_run::Column::RetryOfRunId.is_not_null())
        .filter(
            task_run::Column::ReadyAt
                .is_null()
                .or(task_run::Column::ReadyAt.lte(now)),
        )
        .order_by_asc(task_run::Column::ReadyAt)
        .order_by_asc(task_run::Column::CreatedAt)
        .limit(limit)
        .all(db)
        .await
        .context("failed to list due retry task runs")
}

/// Cleanup after an accepted finish is independent of dispatch eligibility,
/// including the retry delay and the Task's possibly terminal status.
pub async fn list_task_finish_queue_candidates<C: ConnectionTrait>(
    db: &C,
    limit: u64,
) -> Result<Vec<String>> {
    let finishing_tasks = Query::select()
        .column(pioneer_entity::task::Column::Id)
        .from(pioneer_entity::task::Entity)
        .and_where(crate::projection::finish_requested_expr())
        .to_owned();
    task_run::Entity::find()
        .select_only()
        .column(task_run::Column::TaskId)
        .distinct()
        .filter(task_run::Column::Status.eq(task_run_status_to_db(TaskRunStatus::Queued)))
        .filter(task_run::Column::TaskId.in_subquery(finishing_tasks))
        .order_by_asc(task_run::Column::TaskId)
        .limit(limit)
        .into_tuple::<String>()
        .all(db)
        .await
        .context("failed to list Task finish queue cleanup candidates")
}

pub async fn claim_run_for_dispatch<C: ConnectionTrait>(
    db: &C,
    run_id: &str,
    claimed_at: DateTimeWithTimeZone,
) -> Result<Option<task_run::Model>> {
    let old = task_run::Entity::find_by_id(run_id)
        .lock_exclusive()
        .one(db)
        .await?;
    let result = task_run::Entity::update_many()
        .filter(task_run::Column::Id.eq(run_id.to_owned()))
        .filter(task_run::Column::Status.eq(task_run_status_to_db(TaskRunStatus::Queued)))
        .col_expr(
            task_run::Column::Status,
            Expr::value(task_run_status_to_db(TaskRunStatus::Starting)),
        )
        .col_expr(task_run::Column::HeartbeatAt, Expr::value(claimed_at))
        .col_expr(task_run::Column::UpdatedAt, Expr::value(claimed_at))
        .exec(db)
        .await
        .context("failed to claim task run for dispatch")?;
    if result.rows_affected == 0 {
        return Ok(None);
    }
    let new = task_run::Entity::find_by_id(run_id)
        .lock_exclusive()
        .one(db)
        .await?;
    super::task_child_producers::run_change(db, old.as_ref(), new.as_ref()).await?;
    super::task_occurrence_producers::run_change(db, old.as_ref(), new.as_ref()).await?;
    Ok(new)
}

pub async fn next_run_number<C: ConnectionTrait>(db: &C, task_id: &str) -> Result<i64> {
    let max_run_number = db
        .query_one(
            &Query::select()
                .expr_as(
                    Expr::cust("COALESCE(MAX(run_number), 0)"),
                    sea_orm::sea_query::Alias::new("max_run_number"),
                )
                .from(sea_orm::sea_query::Alias::new("task_run"))
                .and_where(Expr::col(sea_orm::sea_query::Alias::new("task_id")).eq(task_id))
                .to_owned(),
        )
        .await
        .context("failed to query max task run number")?
        .and_then(|row| {
            row.try_get::<Option<i64>>("", "max_run_number")
                .ok()
                .flatten()
        })
        .unwrap_or(0);

    max_run_number
        .checked_add(1)
        .context("task run number is exhausted")
}

pub async fn update_run_status<C: ConnectionTrait>(
    db: &C,
    run_id: &str,
    status: TaskRunStatus,
    updated_at: DateTimeWithTimeZone,
) -> Result<ProjectionWriteOutcome> {
    let Some(model) = task_run::Entity::find_by_id(run_id)
        .lock_exclusive()
        .one(db)
        .await?
    else {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task run `{run_id}` missing for status update"),
        });
    };
    if let Some(outcome) = terminal_run_transition_guard(run_id, model.status.as_str(), status) {
        return Ok(outcome);
    }

    let result = task_run::Entity::update_many()
        .filter(task_run::Column::Id.eq(run_id.to_owned()))
        .col_expr(
            task_run::Column::Status,
            Expr::value(task_run_status_to_db(status)),
        )
        .col_expr(task_run::Column::UpdatedAt, Expr::value(updated_at))
        .exec(db)
        .await
        .context("failed to update task run status")?;
    if result.rows_affected == 0 {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task run `{run_id}` status update affected zero rows"),
        });
    }
    let new = task_run::Entity::find_by_id(run_id)
        .lock_exclusive()
        .one(db)
        .await?;
    super::task_child_producers::run_change(db, Some(&model), new.as_ref()).await?;
    super::task_occurrence_producers::run_change(db, Some(&model), new.as_ref()).await?;
    Ok(ProjectionWriteOutcome::Applied)
}

pub async fn update_run_started<C: ConnectionTrait>(
    db: &C,
    run_id: &str,
    started_at: DateTimeWithTimeZone,
) -> Result<ProjectionWriteOutcome> {
    let Some(model) = task_run::Entity::find_by_id(run_id)
        .lock_exclusive()
        .one(db)
        .await?
    else {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task run `{run_id}` missing for run start"),
        });
    };
    if task_run_status_from_db(model.status.as_str()) == Some(TaskRunStatus::Running) {
        return Ok(ProjectionWriteOutcome::NoopAlreadyStarted);
    }
    if let Some(outcome) =
        terminal_run_transition_guard(run_id, model.status.as_str(), TaskRunStatus::Running)
    {
        return Ok(outcome);
    }

    let result = task_run::Entity::update_many()
        .filter(task_run::Column::Id.eq(run_id.to_owned()))
        .col_expr(
            task_run::Column::Status,
            Expr::value(task_run_status_to_db(TaskRunStatus::Running)),
        )
        .col_expr(task_run::Column::StartedAt, Expr::value(started_at))
        .col_expr(task_run::Column::HeartbeatAt, Expr::value(started_at))
        .col_expr(task_run::Column::UpdatedAt, Expr::value(started_at))
        .exec(db)
        .await
        .context("failed to mark task run started")?;
    if result.rows_affected == 0 {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task run `{run_id}` start update affected zero rows"),
        });
    }
    let new = task_run::Entity::find_by_id(run_id)
        .lock_exclusive()
        .one(db)
        .await?;
    super::task_child_producers::run_change(db, Some(&model), new.as_ref()).await?;
    super::task_occurrence_producers::run_change(db, Some(&model), new.as_ref()).await?;
    Ok(ProjectionWriteOutcome::Applied)
}

pub async fn update_run_result<C: ConnectionTrait>(
    db: &C,
    run_id: &str,
    status: TaskRunStatus,
    result: Option<&TaskResult>,
    completed_at: DateTimeWithTimeZone,
) -> Result<ProjectionWriteOutcome> {
    let result_json = prepare_run_result_json(result)?;
    update_run_result_json(db, run_id, status, result_json, completed_at).await
}

pub async fn update_run_result_json<C: ConnectionTrait>(
    db: &C,
    run_id: &str,
    status: TaskRunStatus,
    result_json: Option<String>,
    completed_at: DateTimeWithTimeZone,
) -> Result<ProjectionWriteOutcome> {
    let Some(model) = task_run::Entity::find_by_id(run_id)
        .lock_exclusive()
        .one(db)
        .await?
    else {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task run `{run_id}` missing for result update"),
        });
    };
    if let Some(outcome) = terminal_run_transition_guard(run_id, model.status.as_str(), status) {
        return Ok(outcome);
    }

    let inbox_sequence = super::completion_inbox::next_completion_sequence(db).await?;
    let result = task_run::Entity::update_many()
        .filter(task_run::Column::Id.eq(run_id.to_owned()))
        .col_expr(
            task_run::Column::Status,
            Expr::value(task_run_status_to_db(status)),
        )
        .col_expr(task_run::Column::ResultJson, Expr::value(result_json))
        .col_expr(task_run::Column::CompletedAt, Expr::value(completed_at))
        .col_expr(task_run::Column::UpdatedAt, Expr::value(completed_at))
        .col_expr(task_run::Column::InboxSequence, Expr::value(inbox_sequence))
        .exec(db)
        .await
        .context("failed to update task run result")?;
    if result.rows_affected == 0 {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task run `{run_id}` result update affected zero rows"),
        });
    }
    let new = task_run::Entity::find_by_id(run_id)
        .lock_exclusive()
        .one(db)
        .await?;
    super::task_child_producers::run_change(db, Some(&model), new.as_ref()).await?;
    super::task_occurrence_producers::run_change(db, Some(&model), new.as_ref()).await?;
    Ok(ProjectionWriteOutcome::Applied)
}

pub async fn update_run_error<C: ConnectionTrait>(
    db: &C,
    run_id: &str,
    status: TaskRunStatus,
    error: Option<&TaskError>,
    completed_at: DateTimeWithTimeZone,
) -> Result<ProjectionWriteOutcome> {
    let error_json = prepare_run_error_json(error)?;
    update_run_error_json(db, run_id, status, error_json, completed_at).await
}

pub async fn update_run_error_json<C: ConnectionTrait>(
    db: &C,
    run_id: &str,
    status: TaskRunStatus,
    error_json: Option<String>,
    completed_at: DateTimeWithTimeZone,
) -> Result<ProjectionWriteOutcome> {
    let Some(model) = task_run::Entity::find_by_id(run_id)
        .lock_exclusive()
        .one(db)
        .await?
    else {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task run `{run_id}` missing for error update"),
        });
    };
    if let Some(outcome) = terminal_run_transition_guard(run_id, model.status.as_str(), status) {
        return Ok(outcome);
    }

    let inbox_sequence = super::completion_inbox::next_completion_sequence(db).await?;
    let result = task_run::Entity::update_many()
        .filter(task_run::Column::Id.eq(run_id.to_owned()))
        .col_expr(
            task_run::Column::Status,
            Expr::value(task_run_status_to_db(status)),
        )
        .col_expr(task_run::Column::ErrorJson, Expr::value(error_json))
        .col_expr(task_run::Column::CompletedAt, Expr::value(completed_at))
        .col_expr(task_run::Column::UpdatedAt, Expr::value(completed_at))
        .col_expr(task_run::Column::InboxSequence, Expr::value(inbox_sequence))
        .exec(db)
        .await
        .context("failed to update task run error")?;
    if result.rows_affected == 0 {
        return Ok(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task run `{run_id}` error update affected zero rows"),
        });
    }
    let new = task_run::Entity::find_by_id(run_id)
        .lock_exclusive()
        .one(db)
        .await?;
    super::task_child_producers::run_change(db, Some(&model), new.as_ref()).await?;
    super::task_occurrence_producers::run_change(db, Some(&model), new.as_ref()).await?;
    Ok(ProjectionWriteOutcome::Applied)
}

fn terminal_run_transition_guard(
    run_id: &str,
    current_status_db: &str,
    next_status: TaskRunStatus,
) -> Option<ProjectionWriteOutcome> {
    let Some(current_status) = task_run_status_from_db(current_status_db) else {
        return Some(ProjectionWriteOutcome::InvariantViolation {
            reason: format!("task run `{run_id}` has unknown status `{current_status_db}`"),
        });
    };
    if !is_terminal_task_run_status(current_status) {
        return None;
    }
    if current_status == next_status {
        return Some(ProjectionWriteOutcome::NoopDuplicateTerminal);
    }
    if !is_terminal_task_run_status(next_status) {
        return Some(ProjectionWriteOutcome::NoopAlreadyTerminal);
    }
    Some(ProjectionWriteOutcome::InvariantViolation {
        reason: format!(
            "task run `{run_id}` cannot transition from terminal `{current_status_db}` to `{}`",
            task_run_status_to_db(next_status)
        ),
    })
}

fn active_model_from_run(run: &TaskRun) -> Result<task_run::ActiveModel> {
    Ok(task_run::ActiveModel {
        id: Set(run.id.clone()),
        task_id: Set(run.task_id.clone()),
        trigger_id: Set(run.trigger_id.clone()),
        trigger_input_json: Set(optional_typed_json_to_db(&run.trigger_input)?),
        parent_run_id: Set(run.parent_run_id.clone()),
        run_group_id: Set(run.run_group_id.clone()),
        attempt_number: Set(i64::from(run.attempt_number)),
        retry_of_run_id: Set(run.retry_of_run_id.clone()),
        ready_at: Set(run.ready_at.map(unix_to_datetime)),
        run_number: Set(run.run_number),
        status: Set(task_run_status_to_db(run.status).to_owned()),
        executor_kind: Set(task_executor_kind_to_db(run.executor_kind).to_owned()),
        started_at: Set(run.started_at.map(unix_to_datetime)),
        completed_at: Set(run.completed_at.map(unix_to_datetime)),
        heartbeat_at: Set(run.heartbeat_at.map(unix_to_datetime)),
        locked_by: Set(run.locked_by.clone()),
        lock_expires_at: Set(run.lock_expires_at.map(unix_to_datetime)),
        result_json: Set(optional_typed_json_to_db(&run.result)?),
        error_json: Set(optional_typed_json_to_db(&run.error)?),
        created_at: Set(unix_to_datetime(run.created_at)),
        updated_at: Set(unix_to_datetime(run.updated_at)),
        ..Default::default()
    })
}

pub async fn scheduler_recovery_upper<C: ConnectionTrait>(
    db: &C,
    status: TaskRunStatus,
) -> Result<Option<String>> {
    task_run::Entity::find()
        .select_only()
        .column(task_run::Column::Id)
        .filter(task_run::Column::Status.eq(task_run_status_to_db(status)))
        .order_by_desc(task_run::Column::Id)
        .into_tuple::<String>()
        .one(db)
        .await
        .context("failed to capture recovery upper")
}
pub async fn scheduler_due_upper<C: ConnectionTrait>(
    db: &C,
    now: DateTimeWithTimeZone,
) -> Result<Option<String>> {
    task_run::Entity::find()
        .select_only()
        .column(task_run::Column::Id)
        .filter(task_run::Column::Status.eq("queued"))
        .filter(
            task_run::Column::ReadyAt
                .is_null()
                .or(task_run::Column::ReadyAt.lte(now)),
        )
        .order_by_desc(task_run::Column::Id)
        .into_tuple::<String>()
        .one(db)
        .await
        .context("failed to capture due run upper")
}

/// Future queued rows outside the in-memory bounded page still own deadlines.
pub async fn next_ready_deadline<C: ConnectionTrait>(db: &C, now: i64) -> Result<Option<i64>> {
    Ok(task_run::Entity::find()
        .filter(subscription_dispatch_allowed())
        .select_only()
        .column(task_run::Column::ReadyAt)
        .filter(task_run::Column::Status.eq(task_run_status_to_db(TaskRunStatus::Queued)))
        .filter(task_run::Column::ReadyAt.gt(unix_to_datetime(now)))
        .order_by_asc(task_run::Column::ReadyAt)
        .limit(1)
        .into_tuple::<DateTimeWithTimeZone>()
        .one(db)
        .await?
        .map(crate::values::deadline_unix_seconds))
}

pub fn task_run_from_db_model(model: pioneer_entity::task_run::Model) -> Result<TaskRun> {
    let status = task_run_status_from_db(model.status.as_str())
        .with_context(|| format!("unknown task run status `{}`", model.status))?;
    let executor_kind = task_executor_kind_from_db(model.executor_kind.as_str())
        .with_context(|| format!("unknown task run executor kind `{}`", model.executor_kind))?;

    Ok(TaskRun {
        trigger_input: optional_typed_json_from_db(model.trigger_input_json)?,
        id: model.id,
        task_id: model.task_id,
        trigger_id: model.trigger_id,
        parent_run_id: model.parent_run_id,
        run_group_id: model.run_group_id,
        attempt_number: u32::try_from(model.attempt_number)
            .context("task run attempt_number is out of range")?,
        retry_of_run_id: model.retry_of_run_id,
        ready_at: model.ready_at.map(|value| value.timestamp()),
        run_number: model.run_number,
        status,
        executor_kind,
        started_at: model.started_at.map(|value| value.timestamp()),
        completed_at: model.completed_at.map(|value| value.timestamp()),
        heartbeat_at: model.heartbeat_at.map(|value| value.timestamp()),
        locked_by: model.locked_by,
        lock_expires_at: model.lock_expires_at.map(|value| value.timestamp()),
        result: optional_typed_json_from_db(model.result_json)?,
        error: optional_typed_json_from_db(model.error_json)?,
        created_at: model.created_at.timestamp(),
        updated_at: model.updated_at.timestamp(),
    })
}
