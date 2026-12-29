use pioneer_entity::{turn, turn_item};
use sea_orm::entity::prelude::DateTimeWithTimeZone;
use serde_json::json;

use crate::timeline_projection::TurnItemProjectionClassification;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemEventOrder {
    pub event_id: String,
    pub sequence: i64,
}

pub fn classification_metadata_json(
    classification: &TurnItemProjectionClassification,
    payload: Option<&serde_json::Value>,
) -> String {
    let mut metadata = json!({
        "placement": classification.placement_str(),
        "classification": classification.classification_str(),
        "audit": classification.audit,
        "auditReason": classification.audit_reason,
    });
    if let Some(payload) = payload {
        metadata["workHeader"] = pioneer_protocol::TurnItem::work_header_fields(payload);
    }
    metadata.to_string()
}

pub fn datetime_millis(value: DateTimeWithTimeZone) -> i64 {
    value.timestamp_millis()
}

pub fn elapsed_ms(started_at: DateTimeWithTimeZone, completed_at: DateTimeWithTimeZone) -> i64 {
    completed_at
        .signed_duration_since(started_at)
        .num_milliseconds()
        .max(0)
}

pub fn work_item_order_key(
    item: &turn_item::Model,
    source_order: Option<&ItemEventOrder>,
) -> String {
    if let Some(source_order) = source_order {
        return format!("{:020}:{}", source_order.sequence.max(0), item.item_id);
    }
    format!(
        "z:{:020}:{}",
        datetime_millis(item.created_at).max(0),
        item.item_id
    )
}

pub fn turn_block_sort_key(turn: &turn::Model, rank: u16, suffix: &str) -> String {
    format!(
        "{:020}:{}:{:03}:{}",
        datetime_millis(turn.created_at).max(0),
        turn.id,
        rank,
        suffix
    )
}

pub fn timeline_event_block_sort_key(
    occurred_at: DateTimeWithTimeZone,
    turn_id: &str,
    rank: u16,
    suffix: &str,
) -> String {
    format!(
        "{:020}:{}:{:03}:{}",
        datetime_millis(occurred_at).max(0),
        turn_id,
        rank,
        suffix
    )
}

pub fn user_block_id(turn_id: &str) -> String {
    format!("turn:{turn_id}:user")
}

pub fn work_block_id(turn_id: &str) -> String {
    format!("turn:{turn_id}:work")
}

pub fn detached_task_run_block_id(turn_id: &str, item_id: &str) -> String {
    format!("turn:{turn_id}:detached-task-run:{item_id}")
}

pub fn assistant_block_id(turn_id: &str, item_id: &str) -> String {
    format!("turn:{turn_id}:assistant:{item_id}")
}

pub fn work_item_projection_id(turn_id: &str, item_id: &str) -> String {
    format!("turn:{turn_id}:work:{item_id}")
}

pub fn approval_block_id(turn_id: &str, request_id: &str) -> String {
    format!("turn:{turn_id}:approval:{request_id}")
}

pub fn terminal_state_block_id(turn_id: &str) -> String {
    format!("turn:{turn_id}:terminal-state")
}

pub fn turn_work_presentation(turn: &turn::Model, has_final: bool) -> &'static str {
    if has_final {
        "collapsed_after_final"
    } else if turn_is_terminal(turn) {
        "collapsed_after_final"
    } else {
        "expanded_live"
    }
}

pub fn turn_work_state(
    turn_status: &str,
    cli_runtime_status: Option<&str>,
    pending_request_count: i64,
    has_stale_running_item: bool,
) -> &'static str {
    match turn_status {
        "completed" => return "completed",
        "failed" => return "failed",
        "interrupted" => return "interrupted",
        "blocked" => return "blocked",
        _ => {}
    }

    if pending_request_count > 0 {
        return "waiting_for_approval";
    }

    if has_stale_running_item {
        return "stalled";
    }

    if turn_status == "in_progress" {
        // A durable native/API TurnStarted record means execution is already
        // running. Only CLI runtimes have a persisted pre-native-start phase.
        return match cli_runtime_status {
            Some("starting") => "starting",
            _ => "running",
        };
    }

    "running"
}

pub fn turn_is_terminal(turn: &turn::Model) -> bool {
    matches!(
        turn.status.as_str(),
        "completed" | "failed" | "interrupted" | "blocked"
    )
}

pub fn terminal_turn_state(turn: &turn::Model) -> Option<&'static str> {
    match turn.status.as_str() {
        "failed" => Some("failed"),
        "interrupted" => Some("interrupted"),
        "blocked" => Some("blocked"),
        _ => None,
    }
}

pub fn terminal_completed_at(turn: &turn::Model) -> Option<DateTimeWithTimeZone> {
    if turn_is_terminal(turn) {
        Some(turn.updated_at)
    } else {
        None
    }
}
