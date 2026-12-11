use anyhow::{Context, Result};
use pioneer_crud_payloads::storage::{self, PreparedPayload, Selection};
use pioneer_entity::{turn, turn_item, turn_item_attempt};
use pioneer_protocol::{
    TurnItem, TurnItemAttemptStatus, TurnItemExecutionClass, TurnItemTimeoutReason, TurnItemType,
    TurnStatus,
};
use sea_orm::entity::prelude::DateTimeWithTimeZone;
use sea_orm::sea_query::{Alias, Expr, Func};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, EntityTrait, ExprTrait, QueryFilter, QueryOrder,
    QuerySelect, Set,
};
use std::collections::{HashMap, HashSet};

use crate::attempt_values::{
    ATTEMPT_STATUS_RUNNING, TURN_ITEM_STATUS_IN_PROGRESS, TURN_ITEM_STATUS_TIMED_OUT,
    turn_item_attempt_status_to_db, turn_item_execution_class_from_db,
    turn_item_execution_class_to_db, turn_item_timeout_reason_from_db,
    turn_item_timeout_reason_to_db,
};
use crate::cli_mcp_item::is_managed_cli_mcp_item;
use crate::turn_item_terminal::{TurnItemTerminalState, terminalize_turn_item_payload};
use pioneer_crud_conversations::turn_item::{
    find_turn_item_metadata, turn_item_type_from_db, turn_item_type_to_db,
};
use pioneer_crud_conversations::values::turn_status_to_db;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeoutCandidateCursor {
    pub started_at: DateTimeWithTimeZone,
    pub id: String,
    pub upper_started_at: DateTimeWithTimeZone,
    pub upper_id: String,
}

const MAX_TERMINAL_TURN_RUNNING_ATTEMPTS: u64 = 64;

#[derive(Debug, Clone)]
pub struct AttemptDeadlines {
    pub lease_expires_at: Option<DateTimeWithTimeZone>,
    pub idle_deadline_at: Option<DateTimeWithTimeZone>,
    pub hard_deadline_at: Option<DateTimeWithTimeZone>,
}

#[derive(Debug, Clone)]
pub struct RunningAttemptSnapshot {
    pub id: String,
    pub turn_id: String,
    pub item_id: String,
    pub item_type: TurnItemType,
    pub execution_class: Option<TurnItemExecutionClass>,
    pub attempt_number: i64,
    pub started_at: DateTimeWithTimeZone,
    pub started_event_sequence: Option<i64>,
    pub last_heartbeat_at: Option<DateTimeWithTimeZone>,
    pub lease_expires_at: Option<DateTimeWithTimeZone>,
    pub idle_deadline_at: Option<DateTimeWithTimeZone>,
    pub hard_deadline_at: Option<DateTimeWithTimeZone>,
}

#[derive(Debug, Clone)]
pub struct TimedOutAttemptSnapshot {
    pub id: String,
    pub turn_id: String,
    pub item_id: String,
    pub item_type: TurnItemType,
    pub execution_class: TurnItemExecutionClass,
    pub attempt_number: i64,
    pub timeout_reason: TurnItemTimeoutReason,
    pub started_at: DateTimeWithTimeZone,
    pub started_event_sequence: Option<i64>,
    pub last_heartbeat_at: Option<DateTimeWithTimeZone>,
    pub lease_expires_at: Option<DateTimeWithTimeZone>,
    pub idle_deadline_at: Option<DateTimeWithTimeZone>,
    pub hard_deadline_at: Option<DateTimeWithTimeZone>,
}

#[derive(Debug, Clone)]
pub struct PreparedRunningAttemptTimeout {
    attempt: RunningAttemptSnapshot,
    timeout_reason: TurnItemTimeoutReason,
    timeout_reason_db: String,
    expected_item_identity: String,
    expected_item_revision: i64,
    terminal_item_payload: PreparedPayload,
    updated_at: DateTimeWithTimeZone,
}

#[derive(Debug, Clone)]
pub struct PreparedTimedOutAttemptReactivation {
    attempt_id: String,
    turn_id: String,
    item_id: String,
    expected_attempt_payload: String,
    expected_attempt_updated_at: DateTimeWithTimeZone,
    item_payload: PreparedPayload,
}

#[derive(Debug, Clone)]
pub struct PreparedTerminalRunningAttempt {
    attempt_id: String,
    turn_id: String,
    item_id: String,
    expected_item_identity: String,
    expected_item_revision: i64,
    terminal_item_payload: PreparedPayload,
    terminal_item_status: String,
    updated_at: DateTimeWithTimeZone,
}

impl PreparedTerminalRunningAttempt {
    pub fn item_id(&self) -> &str {
        &self.item_id
    }
}

#[derive(Debug)]
pub struct TerminalRunningAttemptsChanged;

impl std::fmt::Display for TerminalRunningAttemptsChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("running attempts changed during terminal Turn preparation")
    }
}

impl std::error::Error for TerminalRunningAttemptsChanged {}

pub async fn create_running_attempt<C: ConnectionTrait>(
    db: &C,
    id: String,
    turn_id: &str,
    item_id: &str,
    item_type: TurnItemType,
    execution_class: TurnItemExecutionClass,
    payload_json: String,
    deadlines: AttemptDeadlines,
    started_at: DateTimeWithTimeZone,
    started_event_sequence: Option<i64>,
) -> Result<turn_item_attempt::Model> {
    let next_attempt_number = next_attempt_number(db, turn_id, item_id).await?;

    let status = turn_item_attempt_status_to_db(TurnItemAttemptStatus::Running).to_owned();
    let item_type_db = turn_item_type_to_db(item_type).to_owned();

    turn_item_attempt::Entity::insert(turn_item_attempt::ActiveModel {
        id: Set(id.clone()),
        turn_id: Set(turn_id.to_owned()),
        item_id: Set(item_id.to_owned()),
        item_type: Set(item_type_db),
        execution_class: Set(Some(
            turn_item_execution_class_to_db(execution_class).to_owned(),
        )),
        attempt_number: Set(next_attempt_number),
        status: Set(status.clone()),
        timeout_reason: Set(None),
        failure_reason: Set(None),
        recovery_action: Set(None),
        idempotency_key: Set(None),
        trace_id: Set(None),
        payload: Set(payload_json),
        started_at: Set(started_at),
        started_event_sequence: Set(started_event_sequence),
        last_heartbeat_at: Set(Some(started_at)),
        lease_expires_at: Set(deadlines.lease_expires_at),
        idle_deadline_at: Set(deadlines.idle_deadline_at),
        hard_deadline_at: Set(deadlines.hard_deadline_at),
        recovery_suppressed_reason: Set(None),
        recovery_suppressed_at: Set(None),
        recovery_suppression_context_json: Set(None),
        updated_at: Set(started_at),
    })
    .exec(db)
    .await
    .context("failed to insert turn_item_attempts running row")?;

    turn_item::Entity::update_many()
        .col_expr(
            turn_item::Column::ActiveAttemptNumber,
            Expr::value(next_attempt_number),
        )
        .col_expr(turn_item::Column::ActiveAttemptStatus, Expr::value(status))
        .col_expr(turn_item::Column::ActiveAttemptId, Expr::value(id.clone()))
        .col_expr(
            turn_item::Column::LastHeartbeatAt,
            Expr::value(Some(started_at)),
        )
        .col_expr(
            turn_item::Column::LeaseExpiresAt,
            Expr::value(deadlines.lease_expires_at),
        )
        .col_expr(turn_item::Column::UpdatedAt, Expr::value(started_at))
        .filter(turn_item::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item::Column::ItemId.eq(item_id.to_owned()))
        .exec(db)
        .await
        .context("failed to update turn_item active attempt metadata")?;

    turn_item_attempt::Entity::find_by_id(id)
        .one(db)
        .await
        .context("failed to reload inserted running attempt")?
        .context("inserted running attempt row is missing")
}

pub async fn heartbeat_running_attempt<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    item_id: &str,
    heartbeat_at: DateTimeWithTimeZone,
    next_lease_expires_at: Option<DateTimeWithTimeZone>,
    next_idle_deadline_at: Option<DateTimeWithTimeZone>,
    next_hard_deadline_at: Option<DateTimeWithTimeZone>,
) -> Result<bool> {
    let Some(running) = latest_running_attempt(db, turn_id, item_id).await? else {
        return Ok(false);
    };

    let mut update = turn_item_attempt::Entity::update_many()
        .col_expr(
            turn_item_attempt::Column::LastHeartbeatAt,
            Expr::value(Some(heartbeat_at)),
        )
        .col_expr(
            turn_item_attempt::Column::LeaseExpiresAt,
            Expr::value(next_lease_expires_at),
        )
        .col_expr(
            turn_item_attempt::Column::IdleDeadlineAt,
            Expr::value(next_idle_deadline_at),
        );
    if let Some(hard_deadline_at) = next_hard_deadline_at {
        update = update.col_expr(
            turn_item_attempt::Column::HardDeadlineAt,
            Expr::value(Some(hard_deadline_at)),
        );
    }
    let affected = update
        .col_expr(
            turn_item_attempt::Column::UpdatedAt,
            Expr::value(heartbeat_at),
        )
        .filter(turn_item_attempt::Column::Id.eq(running.id.clone()))
        .filter(
            turn_item_attempt::Column::Status.eq(turn_item_attempt_status_to_db(
                TurnItemAttemptStatus::Running,
            )),
        )
        .exec(db)
        .await
        .context("failed to heartbeat running attempt")?
        .rows_affected
        > 0;

    if !affected {
        return Ok(false);
    }

    turn_item::Entity::update_many()
        .col_expr(
            turn_item::Column::LastHeartbeatAt,
            Expr::value(Some(heartbeat_at)),
        )
        .col_expr(
            turn_item::Column::LeaseExpiresAt,
            Expr::value(next_lease_expires_at),
        )
        .col_expr(turn_item::Column::UpdatedAt, Expr::value(heartbeat_at))
        .filter(turn_item::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item::Column::ItemId.eq(item_id.to_owned()))
        .exec(db)
        .await
        .context("failed to heartbeat turn_item row")?;

    Ok(true)
}

pub async fn configure_running_attempt_deadlines<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    item_id: &str,
    heartbeat_at: DateTimeWithTimeZone,
    lease_expires_at: Option<DateTimeWithTimeZone>,
    idle_deadline_at: Option<DateTimeWithTimeZone>,
    hard_deadline_at: Option<DateTimeWithTimeZone>,
) -> Result<bool> {
    let Some(running) = latest_running_attempt(db, turn_id, item_id).await? else {
        return Ok(false);
    };

    let affected = turn_item_attempt::Entity::update_many()
        .col_expr(
            turn_item_attempt::Column::LastHeartbeatAt,
            Expr::value(Some(heartbeat_at)),
        )
        .col_expr(
            turn_item_attempt::Column::LeaseExpiresAt,
            Expr::value(lease_expires_at),
        )
        .col_expr(
            turn_item_attempt::Column::IdleDeadlineAt,
            Expr::value(idle_deadline_at),
        )
        .col_expr(
            turn_item_attempt::Column::HardDeadlineAt,
            Expr::value(hard_deadline_at),
        )
        .col_expr(
            turn_item_attempt::Column::UpdatedAt,
            Expr::value(heartbeat_at),
        )
        .filter(turn_item_attempt::Column::Id.eq(running.id.clone()))
        .filter(
            turn_item_attempt::Column::Status.eq(turn_item_attempt_status_to_db(
                TurnItemAttemptStatus::Running,
            )),
        )
        .exec(db)
        .await
        .context("failed to configure running attempt deadlines")?
        .rows_affected
        > 0;

    if !affected {
        return Ok(false);
    }

    turn_item::Entity::update_many()
        .col_expr(
            turn_item::Column::LastHeartbeatAt,
            Expr::value(Some(heartbeat_at)),
        )
        .col_expr(
            turn_item::Column::LeaseExpiresAt,
            Expr::value(lease_expires_at),
        )
        .col_expr(turn_item::Column::UpdatedAt, Expr::value(heartbeat_at))
        .filter(turn_item::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item::Column::ItemId.eq(item_id.to_owned()))
        .exec(db)
        .await
        .context("failed to update turn_item deadlines")?;

    Ok(true)
}

pub async fn finish_running_attempt<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    item_id: &str,
    status: TurnItemAttemptStatus,
    failure_reason: Option<String>,
    updated_at: DateTimeWithTimeZone,
) -> Result<bool> {
    let Some(running) = latest_running_attempt(db, turn_id, item_id).await? else {
        return Ok(false);
    };

    let status_db = turn_item_attempt_status_to_db(status).to_owned();

    let mut update = turn_item_attempt::Entity::update_many()
        .col_expr(
            turn_item_attempt::Column::Status,
            Expr::value(status_db.clone()),
        )
        .col_expr(
            turn_item_attempt::Column::FailureReason,
            Expr::value(failure_reason),
        )
        .col_expr(
            turn_item_attempt::Column::UpdatedAt,
            Expr::value(updated_at),
        );
    if clears_attempt_payload(status) {
        update = update.col_expr(turn_item_attempt::Column::Payload, Expr::value("{}"));
    }

    let affected = update
        .filter(turn_item_attempt::Column::Id.eq(running.id.clone()))
        .filter(
            turn_item_attempt::Column::Status.eq(turn_item_attempt_status_to_db(
                TurnItemAttemptStatus::Running,
            )),
        )
        .exec(db)
        .await
        .context("failed to update running attempt terminal status")?
        .rows_affected
        > 0;

    if !affected {
        return Ok(false);
    }

    turn_item::Entity::update_many()
        .col_expr(
            turn_item::Column::ActiveAttemptStatus,
            Expr::value(Some(status_db)),
        )
        .col_expr(turn_item::Column::UpdatedAt, Expr::value(updated_at))
        .filter(turn_item::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item::Column::ItemId.eq(item_id.to_owned()))
        .exec(db)
        .await
        .context("failed to update turn_item active status")?;

    Ok(true)
}

pub async fn is_unconfirmed_cli_mcp_attempt<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    item_id: &str,
    attempt_id: &str,
) -> Result<bool> {
    Ok(turn_item_attempt::Entity::find_by_id(attempt_id.to_owned())
        .filter(turn_item_attempt::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item_attempt::Column::ItemId.eq(item_id.to_owned()))
        .filter(turn_item_attempt::Column::Status.eq("interrupted"))
        .filter(turn_item_attempt::Column::FailureReason.eq("turn_terminal_before_item_completed"))
        .one(db)
        .await?
        .is_some())
}

/// Correct only the diagnostic gap created by terminal-Turn cleanup. A
/// confirmed managed MCP outcome is not a retry or reactivation of execution.
pub async fn finish_unconfirmed_cli_mcp_attempt<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    item_id: &str,
    attempt_id: &str,
    status: TurnItemAttemptStatus,
    failure_reason: Option<String>,
    completed_event_sequence: i64,
    updated_at: DateTimeWithTimeZone,
) -> Result<bool> {
    let status = turn_item_attempt_status_to_db(status);
    let affected = turn_item_attempt::Entity::update_many()
        .col_expr(turn_item_attempt::Column::Status, Expr::value(status))
        .col_expr(
            turn_item_attempt::Column::FailureReason,
            Expr::value(failure_reason),
        )
        .col_expr(
            turn_item_attempt::Column::UpdatedAt,
            Expr::value(updated_at),
        )
        .filter(turn_item_attempt::Column::Id.eq(attempt_id.to_owned()))
        .filter(turn_item_attempt::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item_attempt::Column::ItemId.eq(item_id.to_owned()))
        .filter(turn_item_attempt::Column::StartedEventSequence.lt(completed_event_sequence))
        .filter(turn_item_attempt::Column::Status.eq("interrupted"))
        .filter(turn_item_attempt::Column::FailureReason.eq("turn_terminal_before_item_completed"))
        .exec(db)
        .await?
        .rows_affected;
    if affected == 0 {
        return Ok(false);
    }
    let affected = turn_item::Entity::update_many()
        .col_expr(
            turn_item::Column::ActiveAttemptStatus,
            Expr::value(Some(status)),
        )
        .col_expr(turn_item::Column::UpdatedAt, Expr::value(updated_at))
        .filter(turn_item::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item::Column::ItemId.eq(item_id.to_owned()))
        .filter(turn_item::Column::ActiveAttemptId.eq(attempt_id.to_owned()))
        .filter(turn_item::Column::ActiveAttemptStatus.eq("interrupted"))
        .exec(db)
        .await?
        .rows_affected;
    anyhow::ensure!(affected == 1, "CLI MCP unconfirmed attempt lost its item");
    Ok(true)
}

fn clears_attempt_payload(status: TurnItemAttemptStatus) -> bool {
    matches!(
        status,
        TurnItemAttemptStatus::Completed
            | TurnItemAttemptStatus::Failed
            | TurnItemAttemptStatus::Cancelled
            | TurnItemAttemptStatus::Interrupted
            | TurnItemAttemptStatus::Exhausted
    )
}

pub async fn has_running_context_preparation<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    item_id: Option<&str>,
    after_sequence: Option<i64>,
) -> Result<bool> {
    use turn_item_attempt::Column;

    let query = turn_item_attempt::Entity::find()
        .select_only()
        .column(Column::Id)
        .filter(Column::TurnId.eq(turn_id))
        .filter(Column::Status.eq(ATTEMPT_STATUS_RUNNING))
        .filter(system_event_attempt_matches(context_preparation_marker()));
    let query = match item_id {
        Some(id) => query.filter(Column::ItemId.eq(id)),
        None => query,
    };
    let query = match after_sequence {
        Some(sequence) => query.filter(Column::StartedEventSequence.gt(sequence)),
        None => query,
    };
    Ok(query.into_tuple::<String>().one(db).await?.is_some())
}

/// Match the original start payload, which is retained for running and timed-out attempts.
pub(crate) fn watchdog_eligible_attempt() -> Expr {
    use pioneer_crud_payloads::json_projection::{json_path_text, queryable_json};

    let json = queryable_json(Expr::col(turn_item_attempt::Column::Payload));
    // Keep this marker aligned with TurnItem::is_provider_usage_observation.
    let usage = json_path_text(json.clone(), &["code"])
        .eq("provider_usage")
        .and(json_path_text(json, &["details", "nativeMethod"]).eq("provider/usage/observed"));
    system_event_attempt_matches(usage.or(context_preparation_marker())).not()
}

fn context_preparation_marker() -> Expr {
    use pioneer_crud_payloads::json_projection::{json_path_text, queryable_json};

    let json = queryable_json(Expr::col(turn_item_attempt::Column::Payload));
    json_path_text(json.clone(), &["code"])
        .eq("runtime_operation")
        .and(json_path_text(json, &["details", "operation_kind"]).eq("context_preparation"))
}

fn system_event_attempt_matches(marker: Expr) -> Expr {
    use turn_item_attempt::Column;

    let payload = Expr::col(Column::Payload);
    let is_system_event_with_json = Condition::all()
        .add(Column::ItemType.eq(turn_item_type_to_db(TurnItemType::SystemEvent)))
        .add(Expr::expr(
            Func::cust(Alias::new("pg_input_is_valid")).args([payload.clone(), Expr::val("json")]),
        ));
    let matches = Expr::case(marker, true).finally(false);
    Expr::case(is_system_event_with_json, Expr::expr(matches))
        .finally(false)
        .into()
}

pub async fn list_expired_running_attempt_page_scoped<C: ConnectionTrait>(
    db: &C,
    now: DateTimeWithTimeZone,
    limit: u64,
    after: Option<&TimeoutCandidateCursor>,
    turn_id: Option<&str>,
) -> Result<(Vec<RunningAttemptSnapshot>, Option<TimeoutCandidateCursor>)> {
    let scope = turn_id
        .map(|id| Condition::all().add(turn_item_attempt::Column::TurnId.eq(id)))
        .unwrap_or_else(Condition::all);
    let (upper_started_at, upper_id) = if let Some(cursor) = after {
        (cursor.upper_started_at, cursor.upper_id.clone())
    } else {
        let Some(upper) = turn_item_attempt::Entity::find()
            .filter(scope.clone())
            .select_only()
            .column(turn_item_attempt::Column::StartedAt)
            .column(turn_item_attempt::Column::Id)
            .filter(turn_item_attempt::Column::Status.eq("running"))
            .order_by_desc(turn_item_attempt::Column::StartedAt)
            .order_by_desc(turn_item_attempt::Column::Id)
            .into_tuple::<(DateTimeWithTimeZone, String)>()
            .one(db)
            .await?
        else {
            return Ok((Vec::new(), None));
        };
        upper
    };
    let upper = Condition::any()
        .add(turn_item_attempt::Column::StartedAt.lt(upper_started_at))
        .add(
            Condition::all()
                .add(turn_item_attempt::Column::StartedAt.eq(upper_started_at))
                .add(turn_item_attempt::Column::Id.lte(upper_id.clone())),
        );
    let running = turn_item_attempt_status_to_db(TurnItemAttemptStatus::Running);
    let after = after.map_or_else(Condition::all, |cursor| {
        Condition::any()
            .add(turn_item_attempt::Column::StartedAt.gt(cursor.started_at))
            .add(
                Condition::all()
                    .add(turn_item_attempt::Column::StartedAt.eq(cursor.started_at))
                    .add(turn_item_attempt::Column::Id.gt(cursor.id.clone())),
            )
    });
    let rows = turn_item_attempt::Entity::find()
        .filter(scope.clone())
        .filter(after)
        .filter(upper)
        .filter(turn_item_attempt::Column::Status.eq(running))
        // Legacy attempts remain non-destructive until the background data
        // migration has assigned their authoritative execution class.
        .filter(turn_item_attempt::Column::ExecutionClass.is_not_null())
        .filter(watchdog_eligible_attempt())
        .filter(
            Expr::col(turn_item_attempt::Column::HardDeadlineAt)
                .lte(now)
                .or(Expr::col(turn_item_attempt::Column::IdleDeadlineAt).lte(now))
                .or(Expr::col(turn_item_attempt::Column::LeaseExpiresAt).lte(now)),
        )
        .order_by_asc(turn_item_attempt::Column::StartedAt)
        .order_by_asc(turn_item_attempt::Column::Id)
        .limit(limit)
        .all(db)
        .await
        .context("failed to query expired running attempts")?;

    let next = if limit > 0 && rows.len() as u64 == limit {
        rows.last().map(|row| TimeoutCandidateCursor {
            started_at: row.started_at,
            id: row.id.clone(),
            upper_started_at,
            upper_id: upper_id.clone(),
        })
    } else {
        None
    };
    Ok((
        rows.into_iter()
            .map(running_snapshot_from_model)
            .collect::<Result<Vec<_>>>()?,
        next,
    ))
}

async fn decode_item_for_preparation<C: ConnectionTrait>(
    db: &C,
    item: &turn_item::Model,
) -> Result<TurnItem> {
    if let Some(id) = &item.payload_payload_id {
        let captured = storage::capture(db, id, Selection::Full)
            .await?
            .ok_or(pioneer_crud_conversations::turn_payload::PreflightRace)?;
        return Ok(serde_json::from_slice(&captured.into_bytes()?)?);
    }
    let payload = item
        .payload
        .as_ref()
        .context("turn item payload unavailable")?;
    Ok(serde::Deserialize::deserialize(payload)?)
}

pub async fn prepare_running_attempt_timeout<C: ConnectionTrait>(
    db: &C,
    attempt: &RunningAttemptSnapshot,
    timeout_reason: TurnItemTimeoutReason,
    updated_at: DateTimeWithTimeZone,
) -> Result<Option<PreparedRunningAttemptTimeout>> {
    let deadline = match timeout_reason {
        TurnItemTimeoutReason::StartDeadlineExceeded => return Ok(None),
        TurnItemTimeoutReason::HardDeadlineExceeded => attempt.hard_deadline_at.as_ref(),
        TurnItemTimeoutReason::IdleDeadlineExceeded => attempt.idle_deadline_at.as_ref(),
        TurnItemTimeoutReason::LeaseExpired => attempt.lease_expires_at.as_ref(),
    };
    if deadline.is_none_or(|deadline| deadline > &updated_at) {
        return Ok(None);
    }
    let item_row = turn_item::Entity::find()
        .filter(turn_item::Column::TurnId.eq(attempt.turn_id.clone()))
        .filter(turn_item::Column::ItemId.eq(attempt.item_id.clone()))
        .one(db)
        .await
        .context("failed to load turn_item row for timeout terminalization")?
        .context("timed out attempt missing turn_item row")?;
    let mut item = decode_item_for_preparation(db, &item_row)
        .await
        .with_context(|| {
            format!(
                "failed to decode timed out turn_item payload for turn `{}` item `{}`",
                attempt.turn_id, attempt.item_id
            )
        })?;
    terminalize_turn_item_payload(
        &mut item,
        TurnItemTerminalState::TimedOut {
            reason: timeout_reason,
        },
    );
    let terminal_item_payload =
        serde_json::to_string(&item).context("failed to encode terminalized item")?;
    Ok(Some(PreparedRunningAttemptTimeout {
        attempt: attempt.clone(),
        timeout_reason,
        timeout_reason_db: turn_item_timeout_reason_to_db(timeout_reason).to_owned(),
        expected_item_identity: item_row.portable_identity,
        expected_item_revision: item_row.portable_revision,
        terminal_item_payload: PreparedPayload::new_turn_item(&terminal_item_payload)?,
        updated_at,
    }))
}

pub async fn transition_prepared_running_attempt_to_timed_out(
    db: &sea_orm::DatabaseTransaction,
    prepared: PreparedRunningAttemptTimeout,
) -> Result<bool> {
    let attempt = &prepared.attempt;
    let updated_at = prepared.updated_at;
    let timed_out_status = turn_item_attempt_status_to_db(TurnItemAttemptStatus::TimedOut);
    let running_status = turn_item_attempt_status_to_db(TurnItemAttemptStatus::Running);

    let last_heartbeat_matches = match attempt.last_heartbeat_at.as_ref() {
        Some(value) => turn_item_attempt::Column::LastHeartbeatAt.eq(value.clone()),
        None => turn_item_attempt::Column::LastHeartbeatAt.is_null(),
    };
    let lease_matches = match attempt.lease_expires_at.as_ref() {
        Some(value) => turn_item_attempt::Column::LeaseExpiresAt.eq(value.clone()),
        None => turn_item_attempt::Column::LeaseExpiresAt.is_null(),
    };
    let idle_matches = match attempt.idle_deadline_at.as_ref() {
        Some(value) => turn_item_attempt::Column::IdleDeadlineAt.eq(value.clone()),
        None => turn_item_attempt::Column::IdleDeadlineAt.is_null(),
    };
    let hard_matches = match attempt.hard_deadline_at.as_ref() {
        Some(value) => turn_item_attempt::Column::HardDeadlineAt.eq(value.clone()),
        None => turn_item_attempt::Column::HardDeadlineAt.is_null(),
    };
    let expired_deadline = match prepared.timeout_reason {
        TurnItemTimeoutReason::StartDeadlineExceeded => return Ok(false),
        TurnItemTimeoutReason::HardDeadlineExceeded => {
            let Some(deadline) = attempt.hard_deadline_at.as_ref() else {
                return Ok(false);
            };
            if deadline > &updated_at {
                return Ok(false);
            }
            turn_item_attempt::Column::HardDeadlineAt.lte(updated_at.clone())
        }
        TurnItemTimeoutReason::IdleDeadlineExceeded => {
            let Some(deadline) = attempt.idle_deadline_at.as_ref() else {
                return Ok(false);
            };
            if deadline > &updated_at {
                return Ok(false);
            }
            turn_item_attempt::Column::IdleDeadlineAt.lte(updated_at.clone())
        }
        TurnItemTimeoutReason::LeaseExpired => {
            let Some(deadline) = attempt.lease_expires_at.as_ref() else {
                return Ok(false);
            };
            if deadline > &updated_at {
                return Ok(false);
            }
            turn_item_attempt::Column::LeaseExpiresAt.lte(updated_at.clone())
        }
    };

    // The timeout candidate was read before runtime observation. Match its
    // complete liveness frontier in the terminal update so a heartbeat that
    // moves any deadline makes this stale candidate a no-op.
    let current_candidate = Condition::all()
        .add(turn_item_attempt::Column::Id.eq(attempt.id.clone()))
        .add(turn_item_attempt::Column::Status.eq(running_status))
        .add(last_heartbeat_matches)
        .add(lease_matches)
        .add(idle_matches)
        .add(hard_matches)
        .add(expired_deadline);

    let affected = turn_item_attempt::Entity::update_many()
        .col_expr(
            turn_item_attempt::Column::Status,
            Expr::value(timed_out_status.to_owned()),
        )
        .col_expr(
            turn_item_attempt::Column::TimeoutReason,
            Expr::value(Some(prepared.timeout_reason_db)),
        )
        .col_expr(
            turn_item_attempt::Column::UpdatedAt,
            Expr::value(updated_at),
        )
        .filter(current_candidate)
        .exec(db)
        .await
        .context("failed to transition attempt to timed_out")?
        .rows_affected
        > 0;

    if !affected {
        return Ok(false);
    }

    let turn_item_status = Some(TURN_ITEM_STATUS_TIMED_OUT);

    let terminal_item_payload = prepared.terminal_item_payload;
    terminal_item_payload.insert(db).await?;
    turn_item::Entity::update_many()
        .col_expr(turn_item::Column::Status, Expr::value(turn_item_status))
        .col_expr(
            turn_item::Column::ActiveAttemptStatus,
            Expr::value(Some(timed_out_status)),
        )
        .col_expr(
            turn_item::Column::Payload,
            Expr::val(Option::<String>::None).cast_as("json"),
        )
        .col_expr(
            turn_item::Column::PayloadPayloadId,
            Expr::val(terminal_item_payload.id()),
        )
        .col_expr(
            turn_item::Column::UpdatedAt,
            Expr::value(updated_at.clone()),
        )
        .filter(turn_item::Column::TurnId.eq(attempt.turn_id.clone()))
        .filter(turn_item::Column::ItemId.eq(attempt.item_id.clone()))
        .filter(turn_item::Column::ActiveAttemptId.eq(attempt.id.clone()))
        .filter(turn_item::Column::ActiveAttemptStatus.eq(running_status))
        .filter(turn_item::Column::PortableIdentity.eq(prepared.expected_item_identity))
        .filter(turn_item::Column::PortableRevision.eq(prepared.expected_item_revision))
        .exec(db)
        .await
        .context("failed to mark turn_item timed_out")?;

    // The item and its attempt publish the same terminal result atomically.
    let item_updated =
        find_turn_item_metadata(db, attempt.turn_id.as_str(), attempt.item_id.as_str())
            .await
            .context("failed to verify timed_out turn_item update")?
            .is_some_and(|item| {
                item.status.as_deref() == Some(TURN_ITEM_STATUS_TIMED_OUT)
                    && item.active_attempt_id.as_deref() == Some(attempt.id.as_str())
                    && item.active_attempt_status.as_deref() == Some(timed_out_status)
                    && item.payload_payload_id.as_deref() == Some(terminal_item_payload.id())
                    && item.updated_at == updated_at
            });
    if !item_updated {
        anyhow::bail!(
            "timed out attempt `{}` no longer owns its source turn item",
            attempt.id
        );
    }

    Ok(true)
}

pub async fn find_timed_out_attempt_by_id<C: ConnectionTrait>(
    db: &C,
    attempt_id: &str,
) -> Result<Option<TimedOutAttemptSnapshot>> {
    let timed_out_status = turn_item_attempt_status_to_db(TurnItemAttemptStatus::TimedOut);
    let Some(row) = turn_item_attempt::Entity::find_by_id(attempt_id.to_owned())
        .filter(turn_item_attempt::Column::Status.eq(timed_out_status))
        .one(db)
        .await
        .context("failed to query timed_out attempt by id")?
    else {
        return Ok(None);
    };
    let execution_class = row
        .execution_class
        .as_deref()
        .and_then(turn_item_execution_class_from_db)
        .with_context(|| format!("attempt `{attempt_id}` has an invalid execution class"))?;
    Ok(Some(TimedOutAttemptSnapshot {
        id: row.id,
        turn_id: row.turn_id,
        item_id: row.item_id,
        item_type: turn_item_type_from_db(row.item_type.as_str())
            .unwrap_or(TurnItemType::DynamicToolCall),
        execution_class,
        attempt_number: row.attempt_number,
        timeout_reason: row
            .timeout_reason
            .as_deref()
            .and_then(turn_item_timeout_reason_from_db)
            .unwrap_or(TurnItemTimeoutReason::HardDeadlineExceeded),
        started_at: row.started_at,
        started_event_sequence: row.started_event_sequence,
        last_heartbeat_at: row.last_heartbeat_at,
        lease_expires_at: row.lease_expires_at,
        idle_deadline_at: row.idle_deadline_at,
        hard_deadline_at: row.hard_deadline_at,
    }))
}

pub async fn prepare_timed_out_attempt_reactivation<C: ConnectionTrait>(
    db: &C,
    attempt_id: &str,
) -> Result<Option<PreparedTimedOutAttemptReactivation>> {
    let timed_out_status = turn_item_attempt_status_to_db(TurnItemAttemptStatus::TimedOut);
    let Some(attempt) = turn_item_attempt::Entity::find_by_id(attempt_id.to_owned())
        .filter(turn_item_attempt::Column::Status.eq(timed_out_status))
        .one(db)
        .await
        .context("failed to load timed_out attempt for runtime rehydration")?
    else {
        return Ok(None);
    };
    if turn::Entity::find_by_id(attempt.turn_id.clone())
        .filter(turn::Column::Status.eq(turn_status_to_db(TurnStatus::InProgress)))
        .one(db)
        .await
        .context("failed to verify Turn status before attempt rehydration")?
        .is_none()
    {
        return Ok(None);
    }

    let item: TurnItem = serde_json::from_str(&attempt.payload).with_context(|| {
        format!(
            "failed to decode source payload for timed_out attempt `{}`",
            attempt.id
        )
    })?;
    if item.item_id() != attempt.item_id {
        anyhow::bail!(
            "timed_out attempt `{}` payload references item `{}` instead of `{}`",
            attempt.id,
            item.item_id(),
            attempt.item_id
        );
    }
    let item_payload =
        serde_json::to_string(&item).context("failed to encode rehydrated turn item")?;
    Ok(Some(PreparedTimedOutAttemptReactivation {
        attempt_id: attempt.id,
        turn_id: attempt.turn_id,
        item_id: attempt.item_id,
        expected_attempt_payload: attempt.payload,
        expected_attempt_updated_at: attempt.updated_at,
        item_payload: PreparedPayload::new_turn_item(&item_payload)?,
    }))
}

pub async fn reactivate_prepared_timed_out_attempt(
    db: &sea_orm::DatabaseTransaction,
    prepared: PreparedTimedOutAttemptReactivation,
    heartbeat_at: DateTimeWithTimeZone,
    deadlines: AttemptDeadlines,
) -> Result<bool> {
    let timed_out_status = turn_item_attempt_status_to_db(TurnItemAttemptStatus::TimedOut);
    let running_status = turn_item_attempt_status_to_db(TurnItemAttemptStatus::Running);
    if turn::Entity::find_by_id(prepared.turn_id.clone())
        .filter(turn::Column::Status.eq(turn_status_to_db(TurnStatus::InProgress)))
        .one(db)
        .await
        .context("failed to revalidate Turn status before attempt rehydration")?
        .is_none()
    {
        return Ok(false);
    }

    let attempt_affected = turn_item_attempt::Entity::update_many()
        .col_expr(
            turn_item_attempt::Column::Status,
            Expr::value(running_status.to_owned()),
        )
        .col_expr(
            turn_item_attempt::Column::TimeoutReason,
            Expr::value(Option::<String>::None),
        )
        .col_expr(
            turn_item_attempt::Column::FailureReason,
            Expr::value(Option::<String>::None),
        )
        .col_expr(
            turn_item_attempt::Column::RecoveryAction,
            Expr::value(Option::<String>::None),
        )
        .col_expr(
            turn_item_attempt::Column::RecoverySuppressedReason,
            Expr::value(Option::<String>::None),
        )
        .col_expr(
            turn_item_attempt::Column::RecoverySuppressedAt,
            Expr::value(Option::<DateTimeWithTimeZone>::None),
        )
        .col_expr(
            turn_item_attempt::Column::RecoverySuppressionContextJson,
            Expr::value(Option::<serde_json::Value>::None),
        )
        .col_expr(
            turn_item_attempt::Column::LastHeartbeatAt,
            Expr::value(Some(heartbeat_at.clone())),
        )
        .col_expr(
            turn_item_attempt::Column::LeaseExpiresAt,
            Expr::value(deadlines.lease_expires_at.clone()),
        )
        .col_expr(
            turn_item_attempt::Column::IdleDeadlineAt,
            Expr::value(deadlines.idle_deadline_at.clone()),
        )
        .col_expr(
            turn_item_attempt::Column::HardDeadlineAt,
            Expr::value(deadlines.hard_deadline_at.clone()),
        )
        .col_expr(
            turn_item_attempt::Column::UpdatedAt,
            Expr::value(heartbeat_at.clone()),
        )
        .filter(turn_item_attempt::Column::Id.eq(prepared.attempt_id.clone()))
        .filter(turn_item_attempt::Column::Status.eq(timed_out_status))
        .filter(turn_item_attempt::Column::Payload.eq(prepared.expected_attempt_payload.clone()))
        .filter(turn_item_attempt::Column::UpdatedAt.eq(prepared.expected_attempt_updated_at))
        .exec(db)
        .await
        .context("failed to reactivate timed_out attempt")?
        .rows_affected;
    if attempt_affected == 0 {
        return Ok(false);
    }

    let item_payload = prepared.item_payload;
    item_payload.insert(db).await?;
    turn_item::Entity::update_many()
        .col_expr(
            turn_item::Column::Status,
            Expr::value(Some(TURN_ITEM_STATUS_IN_PROGRESS)),
        )
        .col_expr(
            turn_item::Column::ActiveAttemptStatus,
            Expr::value(Some(running_status)),
        )
        .col_expr(
            turn_item::Column::Payload,
            Expr::val(Option::<String>::None).cast_as("json"),
        )
        .col_expr(
            turn_item::Column::PayloadPayloadId,
            Expr::val(item_payload.id()),
        )
        .col_expr(
            turn_item::Column::LastHeartbeatAt,
            Expr::value(Some(heartbeat_at.clone())),
        )
        .col_expr(
            turn_item::Column::LeaseExpiresAt,
            Expr::value(deadlines.lease_expires_at.clone()),
        )
        .col_expr(
            turn_item::Column::UpdatedAt,
            Expr::value(heartbeat_at.clone()),
        )
        .filter(turn_item::Column::TurnId.eq(prepared.turn_id.clone()))
        .filter(turn_item::Column::ItemId.eq(prepared.item_id.clone()))
        .filter(turn_item::Column::ActiveAttemptId.eq(prepared.attempt_id.clone()))
        .filter(turn_item::Column::ActiveAttemptStatus.eq(timed_out_status))
        .filter(turn_item::Column::Status.eq(TURN_ITEM_STATUS_TIMED_OUT))
        .exec(db)
        .await
        .context("failed to reactivate timed_out turn item")?;

    let item_updated =
        find_turn_item_metadata(db, prepared.turn_id.as_str(), prepared.item_id.as_str())
            .await
            .context("failed to verify reactivated turn_item update")?
            .is_some_and(|item| {
                item.status.as_deref() == Some(TURN_ITEM_STATUS_IN_PROGRESS)
                    && item.active_attempt_id.as_deref() == Some(prepared.attempt_id.as_str())
                    && item.active_attempt_status.as_deref() == Some(running_status)
                    && item.payload_payload_id.as_deref() == Some(item_payload.id())
                    && item.last_heartbeat_at.as_ref() == Some(&heartbeat_at)
                    && item.lease_expires_at == deadlines.lease_expires_at
                    && item.updated_at == heartbeat_at
            });
    if !item_updated {
        anyhow::bail!(
            "timed_out attempt `{}` no longer owns its terminal turn item",
            prepared.attempt_id
        );
    }

    Ok(true)
}

pub async fn list_running_attempts_for_turn<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
) -> Result<Vec<RunningAttemptSnapshot>> {
    let running = turn_item_attempt_status_to_db(TurnItemAttemptStatus::Running);
    let rows = turn_item_attempt::Entity::find()
        .filter(turn_item_attempt::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item_attempt::Column::Status.eq(running))
        .filter(watchdog_eligible_attempt())
        .order_by_asc(turn_item_attempt::Column::AttemptNumber)
        .all(db)
        .await
        .context("failed to list running attempts for turn")?;

    rows.into_iter().map(running_snapshot_from_model).collect()
}

#[derive(Debug, Clone, Default)]
pub struct PreparedTerminalAttemptBatch {
    pub attempts: Vec<PreparedTerminalRunningAttempt>,
    pub has_more: bool,
}

/// Prepares the payload changes needed to close every still-running item when
/// its Turn becomes terminal. The potentially expensive JSON work happens on
/// the reader side before the caller obtains the writer transaction.
pub async fn prepare_terminal_running_attempts<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    updated_at: DateTimeWithTimeZone,
) -> Result<PreparedTerminalAttemptBatch> {
    let running_status = turn_item_attempt_status_to_db(TurnItemAttemptStatus::Running);
    let mut attempts = turn_item_attempt::Entity::find()
        .filter(turn_item_attempt::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item_attempt::Column::Status.eq(running_status))
        .order_by_asc(turn_item_attempt::Column::AttemptNumber)
        .order_by_asc(turn_item_attempt::Column::Id)
        .limit(MAX_TERMINAL_TURN_RUNNING_ATTEMPTS.saturating_add(1))
        .all(db)
        .await
        .context("failed to prepare running attempts for terminal Turn")?;
    let has_more = attempts.len() > MAX_TERMINAL_TURN_RUNNING_ATTEMPTS as usize;
    attempts.truncate(MAX_TERMINAL_TURN_RUNNING_ATTEMPTS as usize);
    if attempts.is_empty() {
        return Ok(PreparedTerminalAttemptBatch::default());
    }

    let item_ids = attempts
        .iter()
        .map(|attempt| attempt.item_id.clone())
        .collect::<Vec<_>>();
    let items = turn_item::Entity::find()
        .filter(turn_item::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item::Column::ItemId.is_in(item_ids))
        .all(db)
        .await
        .context("failed to load running turn items for terminal Turn")?
        .into_iter()
        .map(|item| (item.item_id.clone(), item))
        .collect::<HashMap<_, _>>();

    let mut prepared = Vec::with_capacity(attempts.len());
    for attempt in attempts {
        let item = items.get(attempt.item_id.as_str()).with_context(|| {
            format!(
                "running attempt `{}` is missing its turn_item row",
                attempt.id
            )
        })?;
        if item.active_attempt_id.as_deref() != Some(attempt.id.as_str()) {
            anyhow::bail!(
                "running attempt `{}` does not own turn item `{}`",
                attempt.id,
                attempt.item_id
            );
        }
        let mut terminal_item = decode_item_for_preparation(db, item).await
                .with_context(|| {
                    format!(
                        "failed to decode running turn_item payload for terminal Turn `{turn_id}` item `{}`",
                        attempt.item_id
                    )
                })?;
        let terminal_state = TurnItemTerminalState::Failed {
            reason: Some("turn_terminal_before_item_completed".to_owned()),
        };
        let managed_mcp = is_managed_cli_mcp_item(&terminal_item);
        terminalize_turn_item_payload(&mut terminal_item, terminal_state.clone());
        if managed_mcp
            && let TurnItem::DynamicToolCall {
                success,
                outcome,
                display,
                storage,
                ..
            } = &mut terminal_item
        {
            // Turn closure proves neither execution failure nor accepted
            // cancellation. Retain an explicit unknown, non-retryable gap.
            *success = None;
            *outcome = Some(pioneer_protocol::ToolOutcome {
                status: pioneer_protocol::ToolOutcomeStatus::FatalError,
                error_class: Some(pioneer_protocol::ToolErrorClass::Unknown),
                should_retry: false,
                retry_hint: None,
                incomplete: true,
                incomplete_reason: Some("cli_mcp_result_unconfirmed".to_owned()),
            });
            let mark_metadata = |metadata: &mut pioneer_protocol::ToolMetadata| {
                metadata.insert(
                    "status",
                    pioneer_protocol::ToolMetadataValue::from_json(serde_json::json!(
                        "unconfirmed"
                    )),
                );
                metadata.insert("success", pioneer_protocol::ToolMetadataValue::Null);
                metadata.insert(
                    "responseDelivery",
                    pioneer_protocol::ToolMetadataValue::from_json(serde_json::json!(
                        "unconfirmed"
                    )),
                );
            };
            if let pioneer_protocol::ToolDisplayPayload::Summary(summary) = display {
                mark_metadata(&mut summary.metadata);
            }
            match storage {
                pioneer_protocol::ToolStoragePayload::Summary(summary) => {
                    mark_metadata(&mut summary.metadata)
                }
                pioneer_protocol::ToolStoragePayload::Metadata { metadata } => {
                    mark_metadata(metadata)
                }
                _ => {}
            }
        }
        let terminal_item_payload = serde_json::to_string(&terminal_item)
            .context("failed to encode terminalized turn item")?;
        prepared.push(PreparedTerminalRunningAttempt {
            attempt_id: attempt.id,
            turn_id: attempt.turn_id,
            item_id: attempt.item_id,
            expected_item_identity: item.portable_identity.clone(),
            expected_item_revision: item.portable_revision,
            terminal_item_payload: PreparedPayload::new_turn_item(&terminal_item_payload)?,
            terminal_item_status: terminal_state.to_turn_item_status().to_owned(),
            updated_at,
        });
    }
    Ok(PreparedTerminalAttemptBatch {
        attempts: prepared,
        has_more,
    })
}

/// Applies a reader-prepared terminalization plan. All work here is bounded
/// and consists only of database reads and conditional updates. A newly-created
/// running attempt that was absent from the reader snapshot rejects the whole
/// transaction rather than leaving a terminal Turn with live work.
pub async fn close_prepared_terminal_running_attempts(
    db: &sea_orm::DatabaseTransaction,
    turn_id: &str,
    prepared: Vec<PreparedTerminalRunningAttempt>,
) -> Result<()> {
    let running_status = turn_item_attempt_status_to_db(TurnItemAttemptStatus::Running);
    let current = turn_item_attempt::Entity::find()
        .filter(turn_item_attempt::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item_attempt::Column::Status.eq(running_status))
        .order_by_asc(turn_item_attempt::Column::AttemptNumber)
        .limit(MAX_TERMINAL_TURN_RUNNING_ATTEMPTS.saturating_add(1))
        .all(db)
        .await
        .context("failed to revalidate running attempts for terminal Turn")?;
    if current.len() > MAX_TERMINAL_TURN_RUNNING_ATTEMPTS as usize {
        return Err(TerminalRunningAttemptsChanged.into());
    }
    let prepared_ids = prepared
        .iter()
        .map(|attempt| attempt.attempt_id.as_str())
        .collect::<HashSet<_>>();
    if current
        .iter()
        .any(|attempt| !prepared_ids.contains(attempt.id.as_str()))
    {
        return Err(TerminalRunningAttemptsChanged.into());
    }

    apply_terminal_attempt_batch(db, prepared).await
}

/// Applies one prepared page under the caller's terminal event claim and stream fence.
/// Every item write still checks its active attempt and portable revision.
pub async fn apply_terminal_attempt_batch(
    db: &sea_orm::DatabaseTransaction,
    prepared: Vec<PreparedTerminalRunningAttempt>,
) -> Result<()> {
    let running_status = turn_item_attempt_status_to_db(TurnItemAttemptStatus::Running);
    let interrupted_status =
        turn_item_attempt_status_to_db(TurnItemAttemptStatus::Interrupted).to_owned();
    for attempt in prepared {
        let affected = turn_item_attempt::Entity::update_many()
            .col_expr(
                turn_item_attempt::Column::Status,
                Expr::value(interrupted_status.clone()),
            )
            .col_expr(
                turn_item_attempt::Column::FailureReason,
                Expr::value(Some("turn_terminal_before_item_completed".to_owned())),
            )
            .col_expr(turn_item_attempt::Column::Payload, Expr::value("{}"))
            .col_expr(
                turn_item_attempt::Column::UpdatedAt,
                Expr::value(attempt.updated_at),
            )
            .filter(turn_item_attempt::Column::Id.eq(attempt.attempt_id.clone()))
            .filter(turn_item_attempt::Column::TurnId.eq(attempt.turn_id.clone()))
            .filter(turn_item_attempt::Column::ItemId.eq(attempt.item_id.clone()))
            .filter(turn_item_attempt::Column::Status.eq(running_status))
            .exec(db)
            .await
            .context("failed to interrupt running attempt for terminal Turn")?
            .rows_affected;
        if affected == 0 {
            // A completed attempt from the reader snapshot is already terminal
            // and therefore needs no terminal-Turn projection.
            continue;
        }

        let terminal_item_status = attempt.terminal_item_status.clone();
        let terminal_item_payload = attempt.terminal_item_payload;
        terminal_item_payload.insert(db).await?;
        turn_item::Entity::update_many()
            .col_expr(
                turn_item::Column::Status,
                Expr::value(Some(terminal_item_status.clone())),
            )
            .col_expr(
                turn_item::Column::Payload,
                Expr::val(Option::<String>::None).cast_as("json"),
            )
            .col_expr(
                turn_item::Column::PayloadPayloadId,
                Expr::val(terminal_item_payload.id()),
            )
            .col_expr(
                turn_item::Column::ActiveAttemptStatus,
                Expr::value(Some(interrupted_status.clone())),
            )
            .col_expr(
                turn_item::Column::UpdatedAt,
                Expr::value(attempt.updated_at.clone()),
            )
            .filter(turn_item::Column::TurnId.eq(attempt.turn_id.clone()))
            .filter(turn_item::Column::ItemId.eq(attempt.item_id.clone()))
            .filter(turn_item::Column::ActiveAttemptId.eq(attempt.attempt_id.clone()))
            .filter(turn_item::Column::ActiveAttemptStatus.eq(running_status))
            .filter(turn_item::Column::PortableIdentity.eq(&attempt.expected_item_identity))
            .filter(turn_item::Column::PortableRevision.eq(attempt.expected_item_revision))
            .exec(db)
            .await
            .context("failed to terminalize running turn item")?;

        let item_updated =
            find_turn_item_metadata(db, attempt.turn_id.as_str(), attempt.item_id.as_str())
                .await
                .context("failed to verify terminalized running turn_item update")?
                .is_some_and(|item| {
                    item.status.as_deref() == Some(terminal_item_status.as_str())
                        && item.active_attempt_id.as_deref() == Some(attempt.attempt_id.as_str())
                        && item.active_attempt_status.as_deref()
                            == Some(interrupted_status.as_str())
                        && item.payload_payload_id.as_deref() == Some(terminal_item_payload.id())
                        && item.updated_at == attempt.updated_at
                });
        if !item_updated {
            anyhow::bail!(
                "running attempt `{}` lost its turn_item projection during terminal Turn preparation",
                attempt.attempt_id
            );
        }
    }
    Ok(())
}

pub async fn list_running_attempts_by_item_type<C: ConnectionTrait>(
    db: &C,
    item_type: TurnItemType,
    limit: u64,
) -> Result<Vec<RunningAttemptSnapshot>> {
    let running = turn_item_attempt_status_to_db(TurnItemAttemptStatus::Running);
    let rows = turn_item_attempt::Entity::find()
        .filter(turn_item_attempt::Column::Status.eq(running))
        .filter(turn_item_attempt::Column::ItemType.eq(turn_item_type_to_db(item_type)))
        .order_by_asc(turn_item_attempt::Column::StartedAt)
        .limit(limit)
        .all(db)
        .await
        .context("failed to list running attempts by item type")?;

    rows.into_iter().map(running_snapshot_from_model).collect()
}

pub async fn running_attempt_upper_id_by_item_type<C: ConnectionTrait>(
    db: &C,
    item_type: TurnItemType,
) -> Result<Option<String>> {
    Ok(turn_item_attempt::Entity::find()
        .select_only()
        .column(turn_item_attempt::Column::Id)
        .filter(turn_item_attempt::Column::Status.eq("running"))
        .filter(turn_item_attempt::Column::ItemType.eq(turn_item_type_to_db(item_type)))
        .order_by_desc(turn_item_attempt::Column::Id)
        .into_tuple::<String>()
        .one(db)
        .await?)
}

/// Stable bounded discovery for command supervision. Continue from raw rows,
/// including skipped legacy rows, within the captured upper frontier.
pub async fn list_running_attempt_page_by_item_type_bounded_scoped<C: ConnectionTrait>(
    db: &C,
    item_type: TurnItemType,
    after_id: Option<&str>,
    upper_id: &str,
    limit: u64,
    turn_id: Option<&str>,
) -> Result<(Vec<RunningAttemptSnapshot>, Option<String>)> {
    let limit = limit.clamp(1, 1_024);
    let mut query = turn_item_attempt::Entity::find()
        .filter(turn_item_attempt::Column::Id.lte(upper_id))
        .filter(
            turn_item_attempt::Column::Status.eq(turn_item_attempt_status_to_db(
                TurnItemAttemptStatus::Running,
            )),
        )
        .filter(turn_item_attempt::Column::ItemType.eq(turn_item_type_to_db(item_type)));
    if let Some(turn_id) = turn_id {
        query = query.filter(turn_item_attempt::Column::TurnId.eq(turn_id));
    }
    if let Some(after_id) = after_id {
        query = query.filter(turn_item_attempt::Column::Id.gt(after_id));
    }
    let rows = query
        .order_by_asc(turn_item_attempt::Column::Id)
        .limit(limit)
        .all(db)
        .await
        .context("failed to list running attempt page by item type")?;
    let next = if rows.len() == limit as usize {
        rows.last().map(|row| row.id.clone())
    } else {
        None
    };
    let snapshots = rows
        .into_iter()
        .map(running_snapshot_from_model)
        .collect::<Result<Vec<_>>>()?;
    Ok((snapshots, next))
}

pub async fn find_latest_running_attempt<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    item_id: &str,
) -> Result<Option<RunningAttemptSnapshot>> {
    latest_running_attempt(db, turn_id, item_id)
        .await?
        .map(running_snapshot_from_model)
        .transpose()
}

/// Fixed-ceiling discovery for a finite timeout backfill pass. Cursor progress
/// is based on raw selected rows and committed by the caller after processing.
pub async fn list_timed_out_without_recovery_page<C: ConnectionTrait>(
    db: &C,
    limit: u64,
    after: Option<&str>,
    upper: Option<&str>,
) -> Result<(Vec<TimedOutAttemptSnapshot>, Option<String>)> {
    let limit = limit.clamp(1, 512);
    let timed_out_status = turn_item_attempt_status_to_db(TurnItemAttemptStatus::TimedOut);
    let mut query = turn_item_attempt::Entity::find()
        .filter(turn_item_attempt::Column::Status.eq(timed_out_status))
        .filter(turn_item_attempt::Column::ExecutionClass.is_not_null())
        .filter(watchdog_eligible_attempt())
        .filter(turn_item_attempt::Column::RecoveryAction.is_null())
        .filter(turn_item_attempt::Column::RecoverySuppressedReason.is_null());
    if let Some(after) = after {
        query = query.filter(turn_item_attempt::Column::Id.gt(after));
    }
    if let Some(upper) = upper {
        query = query.filter(turn_item_attempt::Column::Id.lte(upper));
    }
    let rows = query
        .order_by_asc(turn_item_attempt::Column::Id)
        .limit(limit)
        .all(db)
        .await
        .context("failed to query timed_out attempts without recovery")?;
    let next = if rows.len() as u64 == limit {
        rows.last()
            .filter(|row| Some(row.id.as_str()) != upper)
            .map(|row| row.id.clone())
    } else {
        None
    };

    let snapshots = rows
        .into_iter()
        .map(|row| -> Result<TimedOutAttemptSnapshot> {
            let execution_class = row
                .execution_class
                .as_deref()
                .and_then(turn_item_execution_class_from_db)
                .with_context(|| format!("attempt `{}` has an invalid execution class", row.id))?;
            Ok(TimedOutAttemptSnapshot {
                id: row.id,
                turn_id: row.turn_id,
                item_id: row.item_id,
                item_type: turn_item_type_from_db(row.item_type.as_str())
                    .unwrap_or(TurnItemType::DynamicToolCall),
                execution_class,
                attempt_number: row.attempt_number,
                timeout_reason: row
                    .timeout_reason
                    .as_deref()
                    .and_then(turn_item_timeout_reason_from_db)
                    .unwrap_or(TurnItemTimeoutReason::HardDeadlineExceeded),
                started_at: row.started_at,
                started_event_sequence: row.started_event_sequence,
                last_heartbeat_at: row.last_heartbeat_at,
                lease_expires_at: row.lease_expires_at,
                idle_deadline_at: row.idle_deadline_at,
                hard_deadline_at: row.hard_deadline_at,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((snapshots, next))
}

fn running_snapshot_from_model(row: turn_item_attempt::Model) -> Result<RunningAttemptSnapshot> {
    let execution_class = match row.execution_class.as_deref() {
        Some(value) => Some(turn_item_execution_class_from_db(value).with_context(|| {
            format!("attempt `{}` has unknown execution class `{value}`", row.id)
        })?),
        None => None,
    };
    Ok(RunningAttemptSnapshot {
        id: row.id,
        turn_id: row.turn_id,
        item_id: row.item_id,
        item_type: turn_item_type_from_db(row.item_type.as_str())
            .unwrap_or(TurnItemType::DynamicToolCall),
        execution_class,
        attempt_number: row.attempt_number,
        started_at: row.started_at,
        started_event_sequence: row.started_event_sequence,
        last_heartbeat_at: row.last_heartbeat_at,
        lease_expires_at: row.lease_expires_at,
        idle_deadline_at: row.idle_deadline_at,
        hard_deadline_at: row.hard_deadline_at,
    })
}

pub async fn mark_recovery_action<C: ConnectionTrait>(
    db: &C,
    attempt_id: &str,
    recovery_action: &str,
    updated_at: DateTimeWithTimeZone,
) -> Result<bool> {
    let affected = turn_item_attempt::Entity::update_many()
        .col_expr(
            turn_item_attempt::Column::RecoveryAction,
            Expr::value(Some(recovery_action.to_owned())),
        )
        .col_expr(
            turn_item_attempt::Column::UpdatedAt,
            Expr::value(updated_at),
        )
        .filter(turn_item_attempt::Column::Id.eq(attempt_id.to_owned()))
        .filter(turn_item_attempt::Column::RecoveryAction.is_null())
        .exec(db)
        .await
        .with_context(|| format!("failed to mark recovery action for attempt `{attempt_id}`"))?
        .rows_affected
        > 0;

    Ok(affected)
}

async fn next_attempt_number<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    item_id: &str,
) -> Result<i64> {
    let max_attempt = turn_item_attempt::Entity::find()
        .filter(turn_item_attempt::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item_attempt::Column::ItemId.eq(item_id.to_owned()))
        .select_only()
        .column_as(
            turn_item_attempt::Column::AttemptNumber.max(),
            "max_attempt",
        )
        .into_tuple::<Option<i64>>()
        .one(db)
        .await
        .context("failed to query max attempt_number for turn item")?
        .flatten()
        .unwrap_or(0);

    Ok(max_attempt.saturating_add(1))
}

async fn latest_running_attempt<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    item_id: &str,
) -> Result<Option<turn_item_attempt::Model>> {
    turn_item_attempt::Entity::find()
        .filter(turn_item_attempt::Column::TurnId.eq(turn_id.to_owned()))
        .filter(turn_item_attempt::Column::ItemId.eq(item_id.to_owned()))
        .filter(
            turn_item_attempt::Column::Status.eq(turn_item_attempt_status_to_db(
                TurnItemAttemptStatus::Running,
            )),
        )
        .order_by_desc(turn_item_attempt::Column::AttemptNumber)
        .one(db)
        .await
        .context("failed to query latest running attempt")
}
