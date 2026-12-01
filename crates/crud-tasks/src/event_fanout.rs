//! Durable frontier for the single Gateway dispatcher. No payloads in discovery.
use anyhow::{Context, Result};
use pioneer_entity::{
    task, task_event_fanout_cursor as cursor, task_event_fanout_pending as pending,
    task_event_fanout_sequence as generation,
};
use sea_orm::entity::prelude::DateTimeWithTimeZone;
use sea_orm::sea_query::{Expr, OnConflict};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, Set,
    TransactionSession, TransactionTrait,
};

pub const TASK_EVENT_FANOUT_TASK_BUDGET: u64 = 64;
pub const TASK_EVENT_FANOUT_EVENT_BUDGET: usize = 128;
pub const TASK_EVENT_FANOUT_BYTE_BUDGET: usize = 1024 * 1024;
/// Raw repository rows and decoded CRUD events share the same page boundary.
#[derive(Debug)]
pub enum TaskEventFanoutPage<T> {
    Prefix { events: Vec<T>, bytes: usize },
    BudgetDeferred,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskEventFanoutOutcome {
    Delivered,
    BudgetDeferred,
    SubscriptionContinues,
    Failed,
}
#[derive(Clone, Debug)]
pub struct TaskEventFanoutClaim {
    pub task_id: String,
    pub generation: i64,
    pub first_sequence: i64,
    pub token: String,
    pub retry_at: i64,
    prior_due_at: i64,
    prior_attempts: i64,
}

/// The event ID fences reuse after a cursor reset or stream replacement.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct TaskSubscriptionFanoutProgress {
    pub event_id: String,
    pub position: TaskSubscriptionFanoutPosition,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub enum TaskSubscriptionFanoutPosition {
    Subscribers {
        after: String,
        through: String,
    },
    CatchUp {
        source_index: usize,
        runs: Option<crate::subscriptions::TaskSubscriptionCatchUpCursor>,
    },
}

pub async fn subscription_progress(
    db: &impl ConnectionTrait,
    claim: &TaskEventFanoutClaim,
    event_id: &str,
) -> Result<Option<TaskSubscriptionFanoutPosition>> {
    let progress = pending::Entity::find_by_id(&claim.task_id)
        .select_only()
        .column(pending::Column::SubscriptionProgress)
        .filter(holder(claim))
        .into_tuple::<Option<serde_json::Value>>()
        .one(db)
        .await?
        .context("task fanout holder changed before subscription page")?;
    let Some(progress) = progress else {
        return Ok(None);
    };
    let progress: TaskSubscriptionFanoutProgress = serde_json::from_value(progress)?;
    Ok((progress.event_id == event_id).then_some(progress.position))
}

pub async fn save_subscription_progress(
    db: &(impl ConnectionTrait + TransactionTrait),
    claim: &TaskEventFanoutClaim,
    progress: TaskSubscriptionFanoutProgress,
) -> Result<()> {
    let progress = serde_json::to_value(progress)?;
    let tx = db.begin().await?;
    crate::event_log::lock_task(&tx, &claim.task_id).await?;
    let result = pending::Entity::update_many()
        .col_expr(pending::Column::SubscriptionProgress, Expr::val(progress))
        .filter(holder(claim))
        .exec(&tx)
        .await?;
    anyhow::ensure!(
        result.rows_affected == 1,
        "task fanout holder changed before subscription checkpoint"
    );
    tx.commit().await?;
    Ok(())
}

fn snapshot(row: &pending::Model) -> sea_orm::Condition {
    let c = sea_orm::Condition::all()
        .add(pending::Column::TaskId.eq(row.task_id.clone()))
        .add(pending::Column::Generation.eq(row.generation))
        .add(pending::Column::FirstSequence.eq(row.first_sequence))
        .add(pending::Column::NewestSequence.eq(row.newest_sequence))
        .add(pending::Column::DueAt.eq(row.due_at))
        .add(pending::Column::Attempts.eq(row.attempts));
    match &row.claim_token {
        Some(t) => c.add(pending::Column::ClaimToken.eq(t.clone())),
        None => c.add(pending::Column::ClaimToken.is_null()),
    }
}
fn holder(claim: &TaskEventFanoutClaim) -> sea_orm::Condition {
    sea_orm::Condition::all()
        .add(pending::Column::TaskId.eq(claim.task_id.clone()))
        .add(pending::Column::ClaimToken.eq(claim.token.clone()))
}
fn unix_to_datetime(value: i64) -> DateTimeWithTimeZone {
    chrono::DateTime::from_timestamp(value, 0)
        .unwrap_or_else(chrono::Utc::now)
        .fixed_offset()
}

fn retry(attempts: i64) -> i64 {
    (5_i64.saturating_mul(1_i64 << (attempts - 1).clamp(0, 15))).min(300)
}
pub async fn due<C: ConnectionTrait>(db: &C, now: i64, limit: u64) -> Result<Vec<pending::Model>> {
    Ok(pending::Entity::find()
        .filter(pending::Column::DueAt.lte(now))
        .order_by_asc(pending::Column::DueAt)
        .order_by_asc(pending::Column::Generation)
        .order_by_asc(pending::Column::TaskId)
        .limit(limit.min(64))
        .all(db)
        .await?)
}
pub async fn has_pending<C: ConnectionTrait>(db: &C) -> Result<bool> {
    Ok(pending::Entity::find()
        .select_only()
        .column(pending::Column::TaskId)
        .limit(1)
        .into_tuple::<String>()
        .one(db)
        .await?
        .is_some())
}
/// Reserve before preparation. Failed reservation defers only the complete old
/// snapshot; ambiguous commit never permits emission or another claim.
pub async fn claim(
    db: &(impl ConnectionTrait + TransactionTrait),
    row: &pending::Model,
    token: String,
    clock: &(dyn Fn() -> i64 + Send + Sync),
) -> Result<Option<TaskEventFanoutClaim>> {
    let attempts = row.attempts.saturating_add(1).min(16);
    let delay = retry(attempts);
    let tx = match db.begin().await {
        Ok(tx) => tx,
        Err(e) => {
            defer(db, row, attempts, delay, clock).await?;
            return Err(e.into());
        }
    };
    crate::event_log::lock_task(&tx, &row.task_id).await?;
    let now = clock();
    let retry_at = now.saturating_add(delay);
    let result = async {
        let affected = pending::Entity::update_many()
            .col_expr(pending::Column::ClaimToken, Expr::val(token.clone()))
            .col_expr(pending::Column::Attempts, Expr::val(attempts))
            .col_expr(pending::Column::DueAt, Expr::val(retry_at))
            .filter(snapshot(row))
            .filter(pending::Column::DueAt.lte(now))
            .exec(&tx)
            .await?
            .rows_affected;
        if affected == 1 {
            // Only this selected Task; never derive a cursor from event history.
            // INSERT reconciles completion but retains this new reservation.
            initialize_fanout_cursor(&tx, &row.task_id, 0, unix_to_datetime(now)).await?;
        }
        Ok::<_, anyhow::Error>(affected)
    }
    .await;
    let affected = match result {
        Ok(affected) => affected,
        Err(e) => {
            let _ = tx.rollback().await;
            defer(db, row, attempts, delay, clock).await?;
            return Err(e);
        }
    };
    tx.commit().await?;
    Ok((affected == 1).then_some(TaskEventFanoutClaim {
        task_id: row.task_id.clone(),
        generation: row.generation,
        first_sequence: row.first_sequence,
        token,
        retry_at,
        prior_due_at: row.due_at,
        prior_attempts: row.attempts,
    }))
}
async fn defer(
    db: &(impl ConnectionTrait + TransactionTrait),
    row: &pending::Model,
    attempts: i64,
    delay: i64,
    clock: &(dyn Fn() -> i64 + Send + Sync),
) -> Result<()> {
    let tx = db.begin().await?;
    crate::event_log::lock_task(&tx, &row.task_id).await?;
    let now = clock();
    pending::Entity::update_many()
        .col_expr(pending::Column::Attempts, Expr::val(attempts))
        .col_expr(pending::Column::DueAt, Expr::val(now.saturating_add(delay)))
        .filter(snapshot(row))
        .filter(pending::Column::DueAt.lte(now))
        .exec(&tx)
        .await?;
    tx.commit().await?;
    Ok(())
}
/// Appends keep the token. Generation fences errors, not successful immutable
/// prefixes. Renewal is only for this active Task, never another candidate.
pub async fn renew(
    db: &(impl ConnectionTrait + TransactionTrait),
    claim: &TaskEventFanoutClaim,
    clock: &(dyn Fn() -> i64 + Send + Sync),
) -> Result<bool> {
    let tx = db.begin().await?;
    crate::event_log::lock_task(&tx, &claim.task_id).await?;
    let now = clock();
    let n = pending::Entity::update_many()
        .col_expr(
            pending::Column::DueAt,
            sea_orm::sea_query::Func::cust(sea_orm::sea_query::Alias::new("greatest"))
                .args([
                    Expr::col(pending::Column::DueAt),
                    Expr::val(now.saturating_add(5)),
                ])
                .into(),
        )
        .filter(holder(claim))
        .exec(&tx)
        .await?
        .rows_affected;
    tx.commit().await?;
    Ok(n == 1)
}
pub async fn ack(
    db: &(impl ConnectionTrait + TransactionTrait),
    claim: &TaskEventFanoutClaim,
    sequence: i64,
    clock: &(dyn Fn() -> i64 + Send + Sync),
) -> Result<()> {
    let tx = db.begin().await?;
    crate::event_log::lock_task(&tx, &claim.task_id).await?;
    let now = clock();
    // This update intentionally has no generation/token predicate. A successful
    // selected prefix remains processed even when a new append changes frontier.
    let advanced = cursor::Entity::update_many()
        .col_expr(cursor::Column::LastSequence, Expr::val(sequence))
        .col_expr(cursor::Column::UpdatedAt, Expr::val(unix_to_datetime(now)))
        .filter(cursor::Column::TaskId.eq(claim.task_id.clone()))
        .filter(cursor::Column::LastSequence.lt(sequence))
        .exec(&tx)
        .await?
        .rows_affected;
    if advanced == 1 {
        pending::Entity::update_many()
            .col_expr(pending::Column::Attempts, Expr::val(0_i64))
            .col_expr(pending::Column::DueAt, Expr::val(now))
            .col_expr(
                pending::Column::SubscriptionProgress,
                Expr::val(Option::<serde_json::Value>::None),
            )
            .filter(holder(claim))
            .exec(&tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}
pub async fn release(
    db: &(impl ConnectionTrait + TransactionTrait),
    claim: &TaskEventFanoutClaim,
    outcome: TaskEventFanoutOutcome,
    clock: &(dyn Fn() -> i64 + Send + Sync),
) -> Result<()> {
    let tx = db.begin().await?;
    crate::event_log::lock_task(&tx, &claim.task_id).await?;
    let now = clock();
    let mut update = pending::Entity::update_many()
        .col_expr(
            pending::Column::ClaimToken,
            Expr::val(Option::<String>::None),
        )
        .filter(holder(claim));
    // Budget is admission, not an error. Undo only this unconsumed reservation:
    // no renewal/ACK/error may have changed its bookkeeping. Appends retain the
    // active token and these fields, so they do not defeat budget fairness.
    // A replacement holder or cursor reset changes/clears the unique token.
    if outcome == TaskEventFanoutOutcome::BudgetDeferred {
        update = update
            .filter(pending::Column::DueAt.eq(claim.retry_at))
            .filter(pending::Column::Attempts.eq(claim.prior_attempts.saturating_add(1).min(16)))
            .col_expr(pending::Column::DueAt, Expr::val(claim.prior_due_at))
            .col_expr(pending::Column::Attempts, Expr::val(claim.prior_attempts));
    } else if outcome == TaskEventFanoutOutcome::SubscriptionContinues {
        // Move the still-due stream behind peers without inserting another
        // event or waiting for the retry deadline. The stream and generation
        // locks use the same order as an ordinary event append.
        if pending::Entity::find_by_id(&claim.task_id)
            .select_only()
            .column(pending::Column::TaskId)
            .filter(holder(claim))
            .into_tuple::<String>()
            .one(&tx)
            .await?
            .is_none()
        {
            tx.rollback().await?;
            return Ok(());
        }
        let next = generation::Entity::update_many()
            .col_expr(
                generation::Column::Generation,
                sea_orm::sea_query::ExprTrait::add(
                    Expr::col(generation::Column::Generation),
                    1_i64,
                ),
            )
            .filter(generation::Column::Singleton.eq(1_i64))
            .filter(generation::Column::Generation.lt(i64::MAX))
            .exec_with_returning(&tx)
            .await?
            .pop()
            .context("task fanout generation missing or exhausted")?;
        update = update
            .col_expr(pending::Column::Generation, Expr::val(next.generation))
            .col_expr(pending::Column::DueAt, Expr::val(now))
            .col_expr(pending::Column::Attempts, Expr::val(0_i64));
    } else if outcome == TaskEventFanoutOutcome::Failed {
        let row = pending::Entity::find_by_id(claim.task_id.clone())
            .filter(holder(claim))
            .filter(pending::Column::Generation.eq(claim.generation))
            .one(&tx)
            .await?;
        if let Some(row) = row {
            update = update
                .filter(pending::Column::Generation.eq(claim.generation))
                .col_expr(pending::Column::Attempts, Expr::val(row.attempts.max(1)))
                .col_expr(
                    pending::Column::DueAt,
                    Expr::val(now.saturating_add(retry(row.attempts.max(1)))),
                );
        } else {
            tx.commit().await?;
            return Ok(());
        }
    }
    update.exec(&tx).await?;
    tx.commit().await?;
    Ok(())
}

pub async fn next_deadline<C: ConnectionTrait>(db: &C) -> Result<Option<i64>> {
    Ok(pending::Entity::find()
        .select_only()
        .column(pending::Column::DueAt)
        .order_by_asc(pending::Column::DueAt)
        .limit(1)
        .into_tuple::<i64>()
        .one(db)
        .await?)
}

pub async fn find_fanout_cursor<C: ConnectionTrait>(db: &C, task_id: &str) -> Result<Option<i64>> {
    Ok(cursor::Entity::find_by_id(task_id.to_owned())
        .one(db)
        .await
        .with_context(|| format!("failed to load task event fanout cursor for `{task_id}`"))?
        .map(|cursor| cursor.last_sequence))
}

pub async fn initialize_fanout_cursor<C: ConnectionTrait>(
    db: &C,
    task_id: &str,
    sequence: i64,
    initialized_at: DateTimeWithTimeZone,
) -> Result<()> {
    if sequence < 0 {
        anyhow::bail!("task event fanout sequence must be non-negative");
    }

    if cursor::Entity::find_by_id(task_id.to_owned())
        .one(db)
        .await
        .with_context(|| format!("failed to check task event fanout cursor for `{task_id}`"))?
        .is_some()
    {
        return Ok(());
    }
    if task::Entity::find_by_id(task_id.to_owned())
        .select_only()
        .column(task::Column::Id)
        .into_tuple::<String>()
        .one(db)
        .await
        .with_context(|| format!("failed to check task read model for fanout cursor `{task_id}`"))?
        .is_none()
    {
        return Ok(());
    }

    cursor::Entity::insert(cursor::ActiveModel {
        task_id: Set(task_id.to_owned()),
        last_sequence: Set(sequence),
        created_at: Set(initialized_at),
        updated_at: Set(initialized_at),
    })
    .on_conflict(
        OnConflict::column(cursor::Column::TaskId)
            .do_nothing()
            .to_owned(),
    )
    .exec_without_returning(db)
    .await
    .with_context(|| {
        format!("failed to initialize task event fanout cursor for `{task_id}` at {sequence}")
    })?;

    Ok(())
}

pub async fn advance_fanout_cursor<C: ConnectionTrait>(
    db: &C,
    task_id: &str,
    sequence: i64,
    advanced_at: DateTimeWithTimeZone,
) -> Result<()> {
    if sequence < 0 {
        anyhow::bail!("task event fanout sequence must be non-negative");
    }

    initialize_fanout_cursor(db, task_id, sequence, advanced_at).await?;

    cursor::Entity::update_many()
        .col_expr(
            cursor::Column::LastSequence,
            sea_orm::sea_query::Expr::value(sequence),
        )
        .col_expr(
            cursor::Column::UpdatedAt,
            sea_orm::sea_query::Expr::value(advanced_at),
        )
        .filter(cursor::Column::TaskId.eq(task_id.to_owned()))
        .filter(cursor::Column::LastSequence.lt(sequence))
        .exec(db)
        .await
        .with_context(|| {
            format!("failed to advance task event fanout cursor for `{task_id}` to {sequence}")
        })?;

    Ok(())
}
