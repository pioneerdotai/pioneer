use anyhow::{Context, Result};
use pioneer_entity::{
    cli_runtime_pending_request, thread as thread_entity, turn as turn_entity,
    turn_item as turn_item_entity,
};
use pioneer_protocol::{TaskTriggerKind, TurnItem};
use sea_orm::entity::prelude::DateTimeWithTimeZone;
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, EntityTrait, PaginatorTrait, QueryFilter, QueryOrder,
};
use serde_json::json;

use crate::timeline_projection::{ProjectionPlacement, classify_turn_item_row_for_turn};
use crate::timeline_projection_model::{
    ItemEventOrder, approval_block_id, assistant_block_id, classification_metadata_json,
    detached_task_run_block_id, elapsed_ms, terminal_completed_at, terminal_state_block_id,
    terminal_turn_state, timeline_event_block_sort_key, turn_block_sort_key,
    turn_work_presentation, turn_work_state, user_block_id, work_block_id, work_item_order_key,
    work_item_projection_id,
};
use pioneer_crud_conversations::events::{
    AppendedTurnEvent, TurnEventPayload, TurnStartedEventPayload, TurnWorkOwner,
};
use pioneer_crud_conversations::thread_metadata as thread;
use pioneer_crud_conversations::thread_timeline_projection as timeline_repository;
use pioneer_crud_conversations::thread_timeline_projection::{
    ProjectionPageAnchor, ThreadTimelineBlockRecord, TurnWorkItemProjectionRecord,
    TurnWorkProjectionRecord, WORK_VISIBILITY_HIDDEN, WORK_VISIBILITY_VISIBLE,
};
use pioneer_crud_conversations::turn_item::find_turn_item_metadata;
use pioneer_crud_conversations::turn_reads as turn;
use pioneer_crud_execution::cli_runtime_binding::{
    CliRuntimePendingRequestRecord, find_turn_binding,
};
use pioneer_crud_execution::time::unix_to_datetime;
use pioneer_crud_execution::turn_execution::{TurnExecutionStatus, TurnExecutorKind};
use pioneer_crud_tasks::task;

pub async fn project_semantic_timeline_live_turn_event<C: ConnectionTrait>(
    db: &C,
    event: &AppendedTurnEvent,
    item: Option<serde_json::Value>,
) -> Result<()> {
    match &event.payload {
        TurnEventPayload::TurnStarted(payload) => {
            project_turn_started(db, event, payload)
                .await
                .with_context(|| {
                    format!(
                        "failed to project semantic timeline turn/start for turn `{}`",
                        payload.turn.id
                    )
                })?;
        }
        TurnEventPayload::ItemStarted(_)
        | TurnEventPayload::ItemCompleted(_)
        | TurnEventPayload::ItemUpdated(_)
        | TurnEventPayload::ItemTimeoutDetected(_)
        | TurnEventPayload::ItemRecoveryOpened(_)
        | TurnEventPayload::ItemRecoveryAttached(_)
        | TurnEventPayload::ItemRetryScheduled(_)
        | TurnEventPayload::ItemRetryAttemptStarted(_)
        | TurnEventPayload::ItemRecoverySucceeded(_)
        | TurnEventPayload::ItemRecoveryExhausted(_)
        | TurnEventPayload::ItemToolRetryScheduled(_)
        | TurnEventPayload::ItemToolRetryResolved(_)
        | TurnEventPayload::ItemToolRetryExhausted(_) => {
            project_turn_item_event(db, event, item)
                .await
                .with_context(|| {
                    format!(
                        "failed to project semantic timeline item event `{}` for turn `{}`",
                        event.id, event.turn_id
                    )
                })?;
        }
        TurnEventPayload::TurnMessageEdited(payload) => {
            project_turn_message_mutation(db, event, payload.input.len()).await?;
        }
        TurnEventPayload::TurnMessageDeleted(_) => {
            project_turn_message_mutation(db, event, 0).await?;
        }
        TurnEventPayload::TurnCompleted(_)
        | TurnEventPayload::TurnFailed(_)
        | TurnEventPayload::TurnBlocked(_) => {
            project_terminal_turn_event(db, event).await.with_context(|| {
                format!(
                    "failed to project semantic timeline terminal turn event `{}` for turn `{}`",
                    event.id, event.turn_id
                )
            })?;
        }
        TurnEventPayload::TurnToolLoopBudgetExceeded(_)
        | TurnEventPayload::TurnExecutionWindowStarted(_)
        | TurnEventPayload::TurnExecutionWindowExhausted(_)
        | TurnEventPayload::TurnExecutionWindowCheckpointed(_)
        | TurnEventPayload::TurnExecutionWindowContinued(_)
        | TurnEventPayload::TurnExecutionWindowBlocked(_)
        | TurnEventPayload::TurnPermissionAudit(_) => {}
    }

    Ok(())
}

fn completed_message_marker(metadata_json: &str) -> Option<bool> {
    serde_json::from_str::<serde_json::Value>(metadata_json)
        .ok()
        .and_then(|value| value.get("messageCompleted").and_then(|v| v.as_bool()))
}

async fn user_message_sort_key<C: ConnectionTrait>(
    db: &C,
    turn: &turn_entity::Model,
    published_at: i64,
) -> Result<String> {
    if let Some(existing) =
        timeline_repository::find_user_message_block_by_turn_id(db, &turn.thread_id, &turn.id)
            .await?
    {
        return Ok(existing.sort_key);
    }
    timeline_repository::new_message_sort_key(
        db,
        &turn.thread_id,
        &crate::timeline_projection_model::user_block_id(&turn.id),
        &turn.id,
        turn_block_sort_key(turn, 0, "user"),
        published_at,
    )
    .await
}

// If a prompt needed a logical tick after a recent response, its related
// blocks must retain the existing rank order within that published domain.
async fn projected_turn_block_sort_key<C: ConnectionTrait>(
    db: &C,
    turn: &turn_entity::Model,
    rank: u16,
    suffix: &str,
) -> Result<String> {
    let candidate = turn_block_sort_key(turn, rank, suffix);
    let Some(prompt) =
        timeline_repository::find_user_message_block_by_turn_id(db, &turn.thread_id, &turn.id)
            .await?
    else {
        return Ok(candidate);
    };
    let (millis, _) = prompt
        .sort_key
        .split_once(':')
        .context("invalid prompt position")?;
    let (_, rest) = candidate
        .split_once(':')
        .context("invalid Turn block position")?;
    Ok(format!("{millis}:{rest}"))
}

async fn project_turn_message_mutation<C: ConnectionTrait>(
    db: &C,
    event: &AppendedTurnEvent,
    input_count: usize,
) -> Result<()> {
    let turn_model = turn::find_turn_by_id(db, event.turn_id.as_str())
        .await?
        .context("Turn message mutation projection cannot find its Turn")?;
    if turn_model.send_mode.as_deref() != Some("message") {
        anyhow::bail!("Turn message mutation projection found a non-Message Turn");
    }
    let thread_model = thread::find_thread_by_id(db, turn_model.thread_id.as_str())
        .await?
        .context("Turn message mutation projection cannot find its thread")?;
    timeline_repository::upsert_thread_timeline_block(
        db,
        ThreadTimelineBlockRecord {
            block_id: user_block_id(turn_model.id.as_str()),
            workspace_id: thread_model.workspace_id,
            thread_id: thread_model.id,
            turn_id: Some(turn_model.id.clone()),
            block_kind: timeline_repository::BLOCK_KIND_USER_MESSAGE.to_owned(),
            sort_key: user_message_sort_key(db, &turn_model, event.created_at.timestamp()).await?,
            source_kind: Some("turn_input".to_owned()),
            source_key: Some(turn_model.id),
            started_at: Some(turn_model.created_at),
            completed_at: Some(turn_model.created_at),
            metadata_json: json!({
                "turnId": event.turn_id,
                "inputCount": input_count,
                "messageRevision": turn_model.message_revision,
                "messageDeleted": turn_model.message_deleted_at.is_some(),
            })
            .to_string(),
            created_at: turn_model.created_at,
            updated_at: event.created_at,
        },
    )
    .await
}

pub async fn project_cli_runtime_pending_request<C: ConnectionTrait>(
    db: &C,
    request: &CliRuntimePendingRequestRecord,
) -> Result<()> {
    let Some(turn_id) = request.turn_id.as_deref() else {
        return Ok(());
    };
    let Some(turn_model) = turn::find_turn_by_id(db, turn_id).await? else {
        return Ok(());
    };
    let Some(thread_model) = thread::find_thread_by_id(db, turn_model.thread_id.as_str()).await?
    else {
        return Ok(());
    };

    if request.status.is_terminal() && !request.is_workflow_message() {
        timeline_repository::delete_thread_timeline_block(
            db,
            approval_block_id(turn_model.id.as_str(), request.request_id.as_str()).as_str(),
        )
        .await?;
        return refresh_turn_work_summary(db, &thread_model, &turn_model, 0, request.updated_at)
            .await;
    }

    let block_id = approval_block_id(&turn_model.id, &request.request_id);
    let sort_key = if request.is_workflow_message() {
        // Use the same content clock as the live collaboration-root proxy.
        // An answer gets its own, later key below.
        approval_block_sort_key(&turn_model, request)
    } else {
        let original = approval_block_sort_key(&turn_model, request);
        let suffix = format!("approval:{}", request.request_id);
        let after_prompt = projected_turn_block_sort_key(db, &turn_model, 150, &suffix).await?;
        if after_prompt > turn_block_sort_key(&turn_model, 150, &suffix) {
            original.max(after_prompt)
        } else {
            original
        }
    };
    let block = ThreadTimelineBlockRecord {
        block_id,
        workspace_id: thread_model.workspace_id.clone(),
        thread_id: thread_model.id.clone(),
        turn_id: Some(turn_model.id.clone()),
        block_kind: timeline_repository::BLOCK_KIND_APPROVAL.to_owned(),
        sort_key,
        source_kind: Some("cli_runtime_pending_request".to_owned()),
        source_key: Some(request.request_id.clone()),
        started_at: Some(request.created_at),
        completed_at: request.resolved_at,
        metadata_json: json!({
            "turnId": turn_model.id,
            "requestId": request.request_id,
            "requestKind": request.request_kind,
            "status": request.status.as_str(),
        })
        .to_string(),
        created_at: request.created_at,
        updated_at: request.updated_at,
    };
    // These are UI references only. In particular do not insert turn_item,
    // turn_event or turn input rows, which feed model replay and compaction.
    if request.is_workflow_message() && request.status.is_terminal() {
        let mut threads = vec![request.thread_id.as_str()];
        if let Some(root) = request.native_thread_id.as_deref()
            && root != request.thread_id
        {
            threads.push(root);
        }
        for thread in threads {
            for (index, id) in request
                .workflow_history_ids(thread, &block.block_id)
                .into_iter()
                .enumerate()
            {
                let mut row = block.clone();
                row.thread_id = thread.into();
                if thread != request.thread_id {
                    row.turn_id = None;
                }
                row.block_id = id;
                row.source_kind = Some("workflow_message".into());
                if index == 1 {
                    let at = request.resolved_at.unwrap_or(request.updated_at);
                    row.started_at = Some(at);
                    row.created_at = at;
                    row.source_kind = Some("workflow_answer".into());
                    row.sort_key = format!(
                        "{:020}:{}:151:answer:{}",
                        at.timestamp_millis().max(0),
                        turn_id,
                        request.request_id
                    )
                    .max(format!("{}:answer", block.sort_key));
                }
                timeline_repository::upsert_thread_timeline_block(db, row).await?;
            }
        }
    } else {
        timeline_repository::upsert_thread_timeline_block(db, block).await?;
    }

    refresh_turn_work_summary(db, &thread_model, &turn_model, 0, request.updated_at).await
}

pub async fn project_cli_runtime_turn_binding_state<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    refreshed_at: DateTimeWithTimeZone,
) -> Result<()> {
    let Some(turn_model) = turn::find_turn_by_id(db, turn_id).await? else {
        return Ok(());
    };
    let Some(thread_model) = thread::find_thread_by_id(db, turn_model.thread_id.as_str()).await?
    else {
        return Ok(());
    };
    refresh_turn_work_summary(db, &thread_model, &turn_model, 0, refreshed_at).await
}

fn approval_block_sort_key(
    turn_model: &turn_entity::Model,
    request: &CliRuntimePendingRequestRecord,
) -> String {
    format!(
        "{:020}:{}:150:approval:{}",
        request.workflow_message_time_ms().max(0),
        turn_model.id,
        request.request_id
    )
}

async fn project_turn_started<C: ConnectionTrait>(
    db: &C,
    event: &AppendedTurnEvent,
    payload: &TurnStartedEventPayload,
) -> Result<()> {
    let Some(thread_model) = thread::find_thread_by_id(db, payload.thread.id.as_str()).await?
    else {
        anyhow::bail!(
            "semantic timeline turn/start projection cannot find thread `{}`",
            payload.thread.id
        );
    };
    let Some(turn_model) = turn::find_turn_by_id(db, payload.turn.id.as_str()).await? else {
        anyhow::bail!(
            "semantic timeline turn/start projection cannot find turn `{}`",
            payload.turn.id
        );
    };

    timeline_repository::delete_thread_timeline_block(
        db,
        terminal_state_block_id(turn_model.id.as_str()).as_str(),
    )
    .await?;

    if !payload.input.is_empty() {
        timeline_repository::upsert_thread_timeline_block(
            db,
            ThreadTimelineBlockRecord {
                block_id: user_block_id(turn_model.id.as_str()),
                workspace_id: thread_model.workspace_id.clone(),
                thread_id: thread_model.id.clone(),
                turn_id: Some(turn_model.id.clone()),
                block_kind: timeline_repository::BLOCK_KIND_USER_MESSAGE.to_owned(),
                sort_key: user_message_sort_key(db, &turn_model, event.created_at.timestamp())
                    .await?,
                source_kind: Some("turn_input".to_owned()),
                source_key: Some(turn_model.id.clone()),
                started_at: Some(turn_model.created_at),
                completed_at: Some(turn_model.created_at),
                metadata_json: json!({
                    "turnId": turn_model.id,
                    "inputCount": payload.input.len(),
                })
                .to_string(),
                created_at: turn_model.created_at,
                updated_at: event.created_at,
            },
        )
        .await?;
    }

    if turn_model.send_mode.as_deref() == Some("message") {
        timeline_repository::delete_turn_work_projection(db, turn_model.id.as_str()).await?;
        timeline_repository::delete_turn_work_items_for_turn(db, turn_model.id.as_str()).await?;
        timeline_repository::delete_thread_timeline_block(
            db,
            work_block_id(turn_model.id.as_str()).as_str(),
        )
        .await?;
        return Ok(());
    }

    if detached_task_run_origin_hint(&turn_model) {
        timeline_repository::delete_turn_work_projection(db, turn_model.id.as_str()).await?;
        timeline_repository::delete_thread_timeline_block(
            db,
            work_block_id(turn_model.id.as_str()).as_str(),
        )
        .await?;
        return Ok(());
    }

    refresh_turn_work_summary(
        db,
        &thread_model,
        &turn_model,
        event.sequence,
        event.created_at,
    )
    .await
}

async fn project_terminal_turn_state<C: ConnectionTrait>(
    db: &C,
    thread_model: &thread_entity::Model,
    turn_model: &turn_entity::Model,
    projected_at: DateTimeWithTimeZone,
) -> Result<()> {
    let block_id = terminal_state_block_id(turn_model.id.as_str());
    if turn_has_detached_task_run_block(db, turn_model.id.as_str()).await? {
        timeline_repository::delete_thread_timeline_block(db, block_id.as_str()).await?;
        return Ok(());
    }
    let has_final = timeline_repository::count_thread_timeline_blocks_for_turn_kind(
        db,
        turn_model.id.as_str(),
        timeline_repository::BLOCK_KIND_ASSISTANT_MESSAGE,
    )
    .await?
        > 0;
    if has_final {
        timeline_repository::delete_thread_timeline_block(db, block_id.as_str()).await?;
        return Ok(());
    }
    let Some(state) = terminal_turn_state(turn_model) else {
        timeline_repository::delete_thread_timeline_block(db, block_id.as_str()).await?;
        return Ok(());
    };

    timeline_repository::upsert_thread_timeline_block(
        db,
        ThreadTimelineBlockRecord {
            block_id,
            workspace_id: thread_model.workspace_id.clone(),
            thread_id: thread_model.id.clone(),
            turn_id: Some(turn_model.id.clone()),
            block_kind: timeline_repository::BLOCK_KIND_SYSTEM.to_owned(),
            sort_key: projected_turn_block_sort_key(db, turn_model, 300, "terminal-state").await?,
            source_kind: Some("turn_terminal_state".to_owned()),
            source_key: Some(turn_model.id.clone()),
            started_at: Some(projected_at),
            completed_at: Some(projected_at),
            metadata_json: json!({
                "state": state,
                "message": turn_model.error,
            })
            .to_string(),
            created_at: projected_at,
            updated_at: projected_at,
        },
    )
    .await
}

async fn project_turn_item_event<C: ConnectionTrait>(
    db: &C,
    event: &AppendedTurnEvent,
    item: Option<serde_json::Value>,
) -> Result<()> {
    let Some(item_id) = payload_item_id(&event.payload) else {
        return Ok(());
    };
    let Some(turn_model) = turn::find_turn_by_id(db, event.turn_id.as_str()).await? else {
        anyhow::bail!(
            "semantic timeline item projection cannot find turn `{}`",
            event.turn_id
        );
    };
    let Some(thread_model) = thread::find_thread_by_id(db, turn_model.thread_id.as_str()).await?
    else {
        anyhow::bail!(
            "semantic timeline item projection cannot find thread `{}`",
            turn_model.thread_id
        );
    };
    let item_model = find_turn_item_metadata(db, turn_model.id.as_str(), item_id).await?;
    let Some(mut item_model) = item_model else {
        if item_payload_event_requires_canonical_row(&event.payload) {
            anyhow::bail!(
                "semantic timeline item projection cannot find turn_item `{}` in turn `{}`",
                item_id,
                turn_model.id
            );
        }
        return refresh_turn_work_summary(
            db,
            &thread_model,
            &turn_model,
            event.sequence,
            event.created_at,
        )
        .await;
    };

    if item.is_some() {
        item_model.payload = item;
    }
    let classification = classify_turn_item_row_for_turn(&item_model, &turn_model);
    let refresh_work_summary = !matches!(
        classification.placement,
        ProjectionPlacement::TopLevelUserMessage
    ) && !(matches!(event.payload, TurnEventPayload::ItemUpdated(_))
        && is_attached_task_projection(&item_model, &classification));

    project_turn_item_row(db, &thread_model, &turn_model, &item_model, event).await?;
    if !refresh_work_summary {
        return Ok(());
    }
    refresh_turn_work_summary(
        db,
        &thread_model,
        &turn_model,
        event.sequence,
        event.created_at,
    )
    .await
}

pub async fn project_semantic_timeline_snapshot_turn_item<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    item_id: &str,
    source_sequence: i64,
    refreshed_at: DateTimeWithTimeZone,
    item: serde_json::Value,
) -> Result<()> {
    let Some(turn_model) = turn::find_turn_by_id(db, turn_id).await? else {
        anyhow::bail!("semantic timeline snapshot cannot find turn `{turn_id}`");
    };
    let Some(thread_model) = thread::find_thread_by_id(db, turn_model.thread_id.as_str()).await?
    else {
        anyhow::bail!(
            "semantic timeline snapshot cannot find thread `{}`",
            turn_model.thread_id
        );
    };
    let Some(mut item_model) = find_turn_item_metadata(db, turn_model.id.as_str(), item_id).await?
    else {
        return refresh_turn_work_summary(
            db,
            &thread_model,
            &turn_model,
            source_sequence,
            refreshed_at,
        )
        .await;
    };

    item_model.payload = Some(item);
    let classification = classify_turn_item_row_for_turn(&item_model, &turn_model);
    let refresh_work_summary = !matches!(
        classification.placement,
        ProjectionPlacement::TopLevelUserMessage
    ) && !is_attached_task_projection(&item_model, &classification);

    project_snapshot_turn_item_row(
        db,
        &thread_model,
        &turn_model,
        &item_model,
        source_sequence,
        refreshed_at,
    )
    .await?;
    if !refresh_work_summary {
        return Ok(());
    }
    refresh_turn_work_summary(
        db,
        &thread_model,
        &turn_model,
        source_sequence,
        refreshed_at,
    )
    .await
}

async fn project_terminal_turn_event<C: ConnectionTrait>(
    db: &C,
    event: &AppendedTurnEvent,
) -> Result<()> {
    let Some(turn_model) = turn::find_turn_by_id(db, event.turn_id.as_str()).await? else {
        anyhow::bail!(
            "semantic timeline terminal projection cannot find turn `{}`",
            event.turn_id
        );
    };
    let Some(thread_model) = thread::find_thread_by_id(db, turn_model.thread_id.as_str()).await?
    else {
        anyhow::bail!(
            "semantic timeline terminal projection cannot find thread `{}`",
            turn_model.thread_id
        );
    };

    if turn_model.send_mode.as_deref() == Some("message") {
        timeline_repository::delete_turn_work_projection(db, turn_model.id.as_str()).await?;
        timeline_repository::delete_turn_work_items_for_turn(db, turn_model.id.as_str()).await?;
        timeline_repository::delete_thread_timeline_block(
            db,
            work_block_id(turn_model.id.as_str()).as_str(),
        )
        .await?;
        timeline_repository::delete_thread_timeline_block(
            db,
            terminal_state_block_id(turn_model.id.as_str()).as_str(),
        )
        .await?;
        return Ok(());
    }

    timeline_repository::refresh_terminal_running_turn_work_item_projections(
        db,
        turn_model.id.as_str(),
        event.id.as_str(),
        event.sequence,
        event.created_at,
    )
    .await?;

    refresh_turn_work_summary(
        db,
        &thread_model,
        &turn_model,
        event.sequence,
        event.created_at,
    )
    .await?;
    project_terminal_turn_state(db, &thread_model, &turn_model, event.created_at).await
}

async fn project_turn_item_row<C: ConnectionTrait>(
    db: &C,
    thread_model: &thread_entity::Model,
    turn_model: &turn_entity::Model,
    item_model: &turn_item_entity::Model,
    event: &AppendedTurnEvent,
) -> Result<()> {
    let classification = classify_turn_item_row_for_turn(item_model, turn_model);

    match classification.placement {
        ProjectionPlacement::TopLevelUserMessage => {}
        ProjectionPlacement::TopLevelDetachedTaskRun => {
            project_detached_task_run_block(
                db,
                thread_model,
                turn_model,
                item_model,
                event.created_at,
            )
            .await?;
        }
        ProjectionPlacement::TopLevelAssistantMessage => {
            let order_key = resolve_item_order_key(db, item_model, event.sequence).await?;
            timeline_repository::delete_turn_work_item_projection_for_item(
                db,
                turn_model.id.as_str(),
                item_model.item_id.as_str(),
            )
            .await?;
            let block_id = assistant_block_id(&turn_model.id, &item_model.item_id);
            let existing = timeline_repository::find_thread_timeline_block_by_id(
                db,
                &thread_model.id,
                &block_id,
            )
            .await?;
            let completed = item_model
                .status
                .as_deref()
                .is_some_and(|status| status == "completed");
            let was_completed = existing.as_ref().is_some_and(|block| {
                completed_message_marker(&block.metadata_json)
                    // Legacy completed rows have no marker. Content updates
                    // must adopt them without moving history; an actual first
                    // completion still promotes a pre-upgrade running row.
                    .unwrap_or(
                        completed && !matches!(&event.payload, TurnEventPayload::ItemCompleted(_)),
                    )
            });
            let candidate = if turn_has_detached_task_run_block(db, turn_model.id.as_str()).await? {
                timeline_event_block_sort_key(
                    item_model.created_at,
                    turn_model.id.as_str(),
                    200,
                    order_key.as_str(),
                )
            } else {
                projected_turn_block_sort_key(db, turn_model, 200, order_key.as_str()).await?
            };
            timeline_repository::upsert_thread_timeline_block(
                db,
                ThreadTimelineBlockRecord {
                    block_id: block_id.clone(),
                    workspace_id: thread_model.workspace_id.clone(),
                    thread_id: thread_model.id.clone(),
                    turn_id: Some(turn_model.id.clone()),
                    block_kind: timeline_repository::BLOCK_KIND_ASSISTANT_MESSAGE.to_owned(),
                    sort_key: if completed && !was_completed {
                        timeline_repository::new_message_sort_key(
                            db,
                            &thread_model.id,
                            &block_id,
                            &turn_model.id,
                            candidate,
                            event.created_at.timestamp(),
                        )
                        .await?
                    } else {
                        existing
                            .as_ref()
                            .map(|block| block.sort_key.clone())
                            .unwrap_or(candidate)
                    },
                    source_kind: Some("turn_item".to_owned()),
                    source_key: Some(item_model.item_id.clone()),
                    started_at: Some(item_model.created_at),
                    completed_at: Some(item_model.updated_at),
                    metadata_json: json!({
                        "turnId": turn_model.id,
                        "itemId": item_model.item_id,
                        "classification": classification.classification_str(),
                        // A replayed started/completed lifecycle still refers
                        // to the same canonical response and read position.
                        "messageCompleted": completed || was_completed,
                    })
                    .to_string(),
                    created_at: item_model.created_at,
                    updated_at: event.created_at,
                },
            )
            .await?;
            timeline_repository::delete_thread_timeline_block(
                db,
                terminal_state_block_id(turn_model.id.as_str()).as_str(),
            )
            .await?;
        }
        ProjectionPlacement::TurnWork | ProjectionPlacement::Hidden => {
            let order_key = resolve_item_order_key(db, item_model, event.sequence).await?;
            let timing = resolve_turn_work_item_timing(
                db,
                turn_model.id.as_str(),
                item_model,
                matches!(event.payload, TurnEventPayload::ItemUpdated(_))
                    && is_attached_task_projection(item_model, &classification),
            )
            .await?;
            timeline_repository::delete_thread_timeline_block(
                db,
                assistant_block_id(turn_model.id.as_str(), item_model.item_id.as_str()).as_str(),
            )
            .await?;
            timeline_repository::upsert_turn_work_item_projection(
                db,
                TurnWorkItemProjectionRecord {
                    work_item_id: work_item_projection_id(
                        turn_model.id.as_str(),
                        item_model.item_id.as_str(),
                    ),
                    workspace_id: thread_model.workspace_id.clone(),
                    thread_id: thread_model.id.clone(),
                    turn_id: turn_model.id.clone(),
                    item_id: item_model.item_id.clone(),
                    // Ordering and freshness are separate concerns. `order_key`
                    // is derived from the item's first durable event, while
                    // these fields identify the event that produced the
                    // current projected state.
                    source_event_id: Some(event.id.clone()),
                    source_sequence: event.sequence,
                    order_key,
                    item_type: item_model.item_type.clone(),
                    visibility: classification.visibility_str().to_owned(),
                    classification: classification.classification_str().to_owned(),
                    status: classification.status.to_owned(),
                    started_at: timing.started_at,
                    completed_at: timing.completed_at,
                    metadata_json: classification_metadata_json(
                        &classification,
                        item_model.payload.as_ref(),
                    ),
                    created_at: timing.created_at,
                    updated_at: event.created_at,
                },
            )
            .await?;
        }
    }

    Ok(())
}

async fn project_snapshot_turn_item_row<C: ConnectionTrait>(
    db: &C,
    thread_model: &thread_entity::Model,
    turn_model: &turn_entity::Model,
    item_model: &turn_item_entity::Model,
    source_sequence: i64,
    refreshed_at: DateTimeWithTimeZone,
) -> Result<()> {
    let classification = classify_turn_item_row_for_turn(item_model, turn_model);

    match classification.placement {
        ProjectionPlacement::TopLevelUserMessage => {}
        ProjectionPlacement::TopLevelDetachedTaskRun => {
            project_detached_task_run_block(db, thread_model, turn_model, item_model, refreshed_at)
                .await?;
        }
        ProjectionPlacement::TopLevelAssistantMessage => {
            let order_key = resolve_item_order_key(db, item_model, source_sequence).await?;
            timeline_repository::delete_turn_work_item_projection_for_item(
                db,
                turn_model.id.as_str(),
                item_model.item_id.as_str(),
            )
            .await?;
            let block_id = assistant_block_id(&turn_model.id, &item_model.item_id);
            let existing = timeline_repository::find_thread_timeline_block_by_id(
                db,
                &thread_model.id,
                &block_id,
            )
            .await?;
            let completed = item_model
                .status
                .as_deref()
                .is_some_and(|status| status == "completed");
            let was_completed = existing
                .as_ref()
                .is_some_and(|block| completed_message_marker(&block.metadata_json) == Some(true));
            let sort_key = if let Some(block) = &existing
                && (!completed || was_completed)
            {
                // A completion marker and its durable position are committed
                // together (or adopted by migration). Ordinary snapshots need
                // neither a ledger lookup nor a new candidate position.
                block.sort_key.clone()
            } else {
                let candidate = if let Some(block) = &existing {
                    block.sort_key.clone()
                } else if turn_has_detached_task_run_block(db, turn_model.id.as_str()).await? {
                    timeline_event_block_sort_key(
                        item_model.created_at,
                        turn_model.id.as_str(),
                        200,
                        order_key.as_str(),
                    )
                } else {
                    projected_turn_block_sort_key(db, turn_model, 200, order_key.as_str()).await?
                };
                if completed {
                    timeline_repository::new_message_sort_key(
                        db,
                        &thread_model.id,
                        &block_id,
                        &turn_model.id,
                        candidate,
                        refreshed_at.timestamp(),
                    )
                    .await?
                } else {
                    candidate
                }
            };
            timeline_repository::upsert_thread_timeline_block(
                db,
                ThreadTimelineBlockRecord {
                    block_id,
                    workspace_id: thread_model.workspace_id.clone(),
                    thread_id: thread_model.id.clone(),
                    turn_id: Some(turn_model.id.clone()),
                    block_kind: timeline_repository::BLOCK_KIND_ASSISTANT_MESSAGE.to_owned(),
                    sort_key,
                    source_kind: Some("turn_item".to_owned()),
                    source_key: Some(item_model.item_id.clone()),
                    started_at: Some(item_model.created_at),
                    completed_at: Some(item_model.updated_at),
                    metadata_json: json!({
                        "turnId": turn_model.id,
                        "itemId": item_model.item_id,
                        "classification": classification.classification_str(),
                        "messageCompleted": completed || was_completed,
                    })
                    .to_string(),
                    created_at: item_model.created_at,
                    updated_at: refreshed_at,
                },
            )
            .await?;
            timeline_repository::delete_thread_timeline_block(
                db,
                terminal_state_block_id(turn_model.id.as_str()).as_str(),
            )
            .await?;
        }
        ProjectionPlacement::TurnWork | ProjectionPlacement::Hidden => {
            let order_key = resolve_item_order_key(db, item_model, source_sequence).await?;
            let timing = resolve_turn_work_item_timing(
                db,
                turn_model.id.as_str(),
                item_model,
                is_attached_task_projection(item_model, &classification),
            )
            .await?;
            timeline_repository::delete_thread_timeline_block(
                db,
                assistant_block_id(turn_model.id.as_str(), item_model.item_id.as_str()).as_str(),
            )
            .await?;
            timeline_repository::upsert_turn_work_item_projection(
                db,
                TurnWorkItemProjectionRecord {
                    work_item_id: work_item_projection_id(
                        turn_model.id.as_str(),
                        item_model.item_id.as_str(),
                    ),
                    workspace_id: thread_model.workspace_id.clone(),
                    thread_id: thread_model.id.clone(),
                    turn_id: turn_model.id.clone(),
                    item_id: item_model.item_id.clone(),
                    // Snapshot refreshes have an authoritative stream
                    // high-watermark but not necessarily the corresponding
                    // event id. Do not retain an older event id as if it were
                    // the current revision.
                    source_event_id: None,
                    source_sequence: source_sequence.max(0),
                    order_key,
                    item_type: item_model.item_type.clone(),
                    visibility: classification.visibility_str().to_owned(),
                    classification: classification.classification_str().to_owned(),
                    status: classification.status.to_owned(),
                    started_at: timing.started_at,
                    completed_at: timing.completed_at,
                    metadata_json: classification_metadata_json(
                        &classification,
                        item_model.payload.as_ref(),
                    ),
                    created_at: timing.created_at,
                    updated_at: refreshed_at,
                },
            )
            .await?;
        }
    }

    Ok(())
}

async fn project_detached_task_run_block<C: ConnectionTrait>(
    db: &C,
    thread_model: &thread_entity::Model,
    turn_model: &turn_entity::Model,
    item_model: &turn_item_entity::Model,
    projected_at: DateTimeWithTimeZone,
) -> Result<()> {
    let causal_turn =
        detached_task_run_causal_turn(db, thread_model, turn_model, item_model).await?;
    let sort_turn = causal_turn.as_ref().unwrap_or(turn_model);
    let timing = detached_task_run_timing(item_model);
    timeline_repository::delete_turn_work_item_projection_for_item(
        db,
        turn_model.id.as_str(),
        item_model.item_id.as_str(),
    )
    .await?;
    timeline_repository::delete_thread_timeline_block(
        db,
        assistant_block_id(turn_model.id.as_str(), item_model.item_id.as_str()).as_str(),
    )
    .await?;
    timeline_repository::upsert_thread_timeline_block(
        db,
        ThreadTimelineBlockRecord {
            block_id: detached_task_run_block_id(
                turn_model.id.as_str(),
                item_model.item_id.as_str(),
            ),
            workspace_id: thread_model.workspace_id.clone(),
            thread_id: thread_model.id.clone(),
            turn_id: Some(turn_model.id.clone()),
            block_kind: timeline_repository::BLOCK_KIND_DETACHED_TASK_RUN.to_owned(),
            sort_key: projected_turn_block_sort_key(
                db,
                sort_turn,
                100,
                format!("detached-task-run:{}", item_model.item_id).as_str(),
            )
            .await?,
            source_kind: Some("turn_item".to_owned()),
            source_key: Some(item_model.item_id.clone()),
            started_at: Some(timing.started_at),
            completed_at: timing.completed_at,
            metadata_json: json!({
                "turnId": turn_model.id,
                "itemId": item_model.item_id,
                "attachment": "detached",
                "causalTurnId": causal_turn.as_ref().map(|turn| turn.id.as_str()),
            })
            .to_string(),
            created_at: item_model.created_at,
            updated_at: timing.completed_at.unwrap_or(projected_at),
        },
    )
    .await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DetachedTaskRunTiming {
    started_at: DateTimeWithTimeZone,
    completed_at: Option<DateTimeWithTimeZone>,
}

fn detached_task_run_timing(item_model: &turn_item_entity::Model) -> DetachedTaskRunTiming {
    let task = pioneer_crud_conversations::turn_payload::decode_item(item_model)
        .ok()
        .and_then(|item| match item {
            TurnItem::Task { item } => Some(item),
            _ => None,
        });
    let started_at = task
        .as_ref()
        .and_then(|item| item.started_at)
        .map(unix_to_datetime)
        .unwrap_or(item_model.created_at);
    let completed_at = task
        .filter(|item| item.status.is_terminal())
        .map(|item| unix_to_datetime(item.updated_at));
    DetachedTaskRunTiming {
        started_at,
        completed_at,
    }
}

async fn detached_task_run_causal_turn<C: ConnectionTrait>(
    db: &C,
    thread_model: &thread_entity::Model,
    turn_model: &turn_entity::Model,
    item_model: &turn_item_entity::Model,
) -> Result<Option<turn_entity::Model>> {
    let Ok(TurnItem::Task { item }) =
        pioneer_crud_conversations::turn_payload::decode_item(item_model)
    else {
        return Ok(None);
    };
    if item.trigger_kind != TaskTriggerKind::Immediate {
        return Ok(None);
    }

    let mut causal_turn_id = item.created_by_turn_id;
    if causal_turn_id.is_none() {
        causal_turn_id = task::find_task_by_id(db, item.task_id.as_str())
            .await?
            .and_then(|task| {
                (task.created_by_thread_id.as_deref() == Some(thread_model.id.as_str()))
                    .then_some(task.created_by_turn_id)
                    .flatten()
            });
    }
    let Some(causal_turn_id) = causal_turn_id else {
        return Ok(None);
    };
    if causal_turn_id == turn_model.id {
        return Ok(None);
    }
    let Some(causal_turn) = turn::find_turn_by_id(db, causal_turn_id.as_str()).await? else {
        return Ok(None);
    };
    if causal_turn.thread_id != thread_model.id {
        return Ok(None);
    }

    Ok(Some(causal_turn))
}

async fn turn_has_detached_task_run_block<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
) -> Result<bool> {
    Ok(
        timeline_repository::count_thread_timeline_blocks_for_turn_kind(
            db,
            turn_id,
            timeline_repository::BLOCK_KIND_DETACHED_TASK_RUN,
        )
        .await?
            > 0,
    )
}

fn detached_task_run_origin_hint(turn_model: &turn_entity::Model) -> bool {
    turn_model.turn_kind == "task_run"
        && matches!(
            turn_model.origin.as_str(),
            "scheduled_task" | "detached_task"
        )
}

async fn resolve_item_order_key<C: ConnectionTrait>(
    db: &C,
    item: &turn_item_entity::Model,
    fallback_sequence: i64,
) -> Result<String> {
    let work_item_id = work_item_projection_id(&item.turn_id, &item.item_id);
    if let Some(existing) =
        timeline_repository::find_turn_work_item_projection(db, &work_item_id).await?
        && existing.source_sequence > 0
    {
        // The source sequence advances with every update. Reusing it for
        // ordering would move a card past its neighbours on the second update.
        return Ok(existing.order_key);
    }

    Ok(work_item_order_key(
        item,
        Some(&ItemEventOrder {
            event_id: String::new(),
            sequence: fallback_sequence,
        }),
    ))
}

async fn refresh_turn_work_summary<C: ConnectionTrait>(
    db: &C,
    thread_model: &thread_entity::Model,
    turn_model: &turn_entity::Model,
    source_sequence: i64,
    refreshed_at: DateTimeWithTimeZone,
) -> Result<()> {
    // A collaborative Composer parent persists the user message, while its
    // detached child Task owns the execution UI. This immutable admission fact
    // prevents the parent from ever exposing a transient empty work row.
    if turn_model.work_owner == TurnWorkOwner::DetachedTask.as_db_str() {
        timeline_repository::delete_turn_work_projection(db, turn_model.id.as_str()).await?;
        timeline_repository::delete_thread_timeline_block(
            db,
            work_block_id(turn_model.id.as_str()).as_str(),
        )
        .await?;
        return Ok(());
    }

    let visible_work_count = count_to_i64(
        timeline_repository::count_turn_work_items(
            db,
            turn_model.id.as_str(),
            Some(WORK_VISIBILITY_VISIBLE),
        )
        .await?,
    );
    let hidden_work_count = count_to_i64(
        timeline_repository::count_turn_work_items(
            db,
            turn_model.id.as_str(),
            Some(WORK_VISIBILITY_HIDDEN),
        )
        .await?,
    );
    let work_count = visible_work_count.saturating_add(hidden_work_count);
    let has_html_publication = pioneer_crud_artifacts::artifact::ArtifactRepository::new()
        .has_html_publication(
            db,
            &thread_model.workspace_id,
            &thread_model.id,
            &turn_model.id,
        )
        .await?;
    let has_final = timeline_repository::count_thread_timeline_blocks_for_turn_kind(
        db,
        turn_model.id.as_str(),
        timeline_repository::BLOCK_KIND_ASSISTANT_MESSAGE,
    )
    .await?
        > 0;
    let has_detached_task_run = turn_has_detached_task_run_block(db, turn_model.id.as_str())
        .await?
        || detached_task_run_origin_hint(turn_model);
    let terminal_system_task_delivery_without_work = work_count == 0
        && !has_html_publication
        && turn_model.status != "in_progress"
        && turn_model.turn_kind == "conversation"
        && turn_model.origin == "task_delivery"
        && turn_model.initiated_by_actor_kind.as_deref() == Some("system");
    // A detached Task card represents the wrapper lifecycle in the parent.
    // Its actual work belongs to the child thread, so wrapper diagnostics must
    // never create a second, misleading "Worked" group beside the card.
    // Successful message-only turns likewise do not need an empty work block.
    let completed_without_work = turn_model.status == "completed" && work_count == 0;
    let needs_work_block = !has_detached_task_run
        && !terminal_system_task_delivery_without_work
        && (has_html_publication || work_count > 0 || (!has_final && !completed_without_work));

    if !needs_work_block {
        timeline_repository::delete_turn_work_projection(db, turn_model.id.as_str()).await?;
        timeline_repository::delete_thread_timeline_block(
            db,
            work_block_id(turn_model.id.as_str()).as_str(),
        )
        .await?;
        return Ok(());
    }

    let first_work_item_id =
        first_or_last_visible_work_item_id(db, turn_model.id.as_str(), ProjectionPageAnchor::Start)
            .await?;
    let last_work_item_id =
        first_or_last_visible_work_item_id(db, turn_model.id.as_str(), ProjectionPageAnchor::End)
            .await?;
    let existing =
        timeline_repository::find_turn_work_projection(db, turn_model.id.as_str()).await?;
    let source_high_watermark = existing
        .as_ref()
        .map(|projection| projection.source_high_watermark)
        .unwrap_or(0)
        .max(source_sequence);
    let mut summary_updated_at = max_datetime(turn_model.updated_at, refreshed_at);
    if has_html_publication && let Some(existing) = &existing {
        // An event rounded to seconds must not rewind an artifact-only revision.
        summary_updated_at = max_datetime(summary_updated_at, existing.updated_at);
    }
    let pending_request_count =
        count_pending_cli_runtime_requests(db, thread_model.id.as_str(), turn_model.id.as_str())
            .await?;
    let running_item_state =
        find_running_item_state(db, turn_model.id.as_str(), summary_updated_at).await?;
    let mut cli_runtime_status = find_turn_binding(db, turn_model.id.as_str())
        .await?
        .map(|binding| binding.status);
    // A child is visible before CLI history preparation creates its runtime
    // binding. Its existing execution receipt owns that queued interval.
    if cli_runtime_status.is_none()
        && turn_model.status == "in_progress"
        && let Some(execution) =
            pioneer_crud_execution::turn_execution::find(db, &turn_model.id).await?
        && execution.executor_kind == TurnExecutorKind::CliRuntime
        && execution.status == TurnExecutionStatus::Starting
    {
        cli_runtime_status = Some("starting".to_owned());
    }
    let presentation = turn_work_presentation(turn_model, has_final);
    let state = turn_work_state(
        turn_model.status.as_str(),
        cli_runtime_status.as_deref(),
        pending_request_count,
        running_item_state.stale,
    );

    let terminal_completed_at = terminal_completed_at(turn_model);
    let elapsed_through = turn_work_elapsed_through(terminal_completed_at, summary_updated_at);

    timeline_repository::upsert_turn_work_projection(
        db,
        TurnWorkProjectionRecord {
            turn_id: turn_model.id.clone(),
            workspace_id: thread_model.workspace_id.clone(),
            thread_id: thread_model.id.clone(),
            presentation: presentation.to_owned(),
            state: state.to_owned(),
            work_count,
            visible_work_count,
            hidden_work_count,
            first_work_item_id: first_work_item_id.clone(),
            last_work_item_id: last_work_item_id.clone(),
            started_at: Some(turn_model.created_at),
            completed_at: terminal_completed_at,
            elapsed_ms: Some(elapsed_ms(turn_model.created_at, elapsed_through)),
            source_high_watermark,
            metadata_json: json!({
                "hasFinalAssistantMessage": has_final,
                "pendingRequestCount": pending_request_count,
                "runningItemId": running_item_state.item_id,
                "staleRuntimeState": running_item_state.stale_reason,
                "presentation": presentation,
                "state": state,
            })
            .to_string(),
            created_at: turn_model.created_at,
            updated_at: summary_updated_at,
        },
    )
    .await?;

    timeline_repository::upsert_thread_timeline_block(
        db,
        ThreadTimelineBlockRecord {
            block_id: work_block_id(turn_model.id.as_str()),
            workspace_id: thread_model.workspace_id.clone(),
            thread_id: thread_model.id.clone(),
            turn_id: Some(turn_model.id.clone()),
            block_kind: timeline_repository::BLOCK_KIND_TURN_WORK.to_owned(),
            sort_key: projected_turn_block_sort_key(db, turn_model, 100, "work").await?,
            source_kind: Some("turn_work".to_owned()),
            source_key: Some(turn_model.id.clone()),
            started_at: Some(turn_model.created_at),
            completed_at: terminal_completed_at,
            metadata_json: json!({
                "turnId": turn_model.id,
                "workCount": work_count,
                "visibleWorkCount": visible_work_count,
                "hiddenWorkCount": hidden_work_count,
            })
            .to_string(),
            created_at: turn_model.created_at,
            updated_at: summary_updated_at,
        },
    )
    .await?;

    Ok(())
}

async fn first_or_last_visible_work_item_id<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    anchor: ProjectionPageAnchor<'_>,
) -> Result<Option<String>> {
    let row = timeline_repository::list_turn_work_items_page(
        db,
        turn_id,
        Some(WORK_VISIBILITY_VISIBLE),
        anchor,
        1,
    )
    .await?
    .into_iter()
    .next();
    Ok(row.map(|row| row.work_item_id))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct RunningItemState {
    item_id: Option<String>,
    stale: bool,
    stale_reason: Option<&'static str>,
}

async fn find_running_item_state<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    now: DateTimeWithTimeZone,
) -> Result<RunningItemState> {
    let running = Condition::any()
        .add(turn_item_entity::Column::Status.eq("in_progress"))
        .add(turn_item_entity::Column::ActiveAttemptStatus.eq("running"));
    let active = turn_item_entity::Entity::find()
        .filter(turn_item_entity::Column::TurnId.eq(turn_id.to_owned()))
        .filter(running.clone())
        .filter(
            Condition::any()
                .add(turn_item_entity::Column::LeaseExpiresAt.is_null())
                .add(turn_item_entity::Column::LeaseExpiresAt.gt(now)),
        )
        .order_by_desc(turn_item_entity::Column::CreatedAt)
        .one(db)
        .await
        .with_context(|| format!("failed to query running turn item state for turn `{turn_id}`"))?;
    if let Some(active) = active {
        return Ok(select_running_item_state(Some(active.item_id), None));
    }

    let latest = turn_item_entity::Entity::find()
        .filter(turn_item_entity::Column::TurnId.eq(turn_id.to_owned()))
        .filter(running)
        .order_by_desc(turn_item_entity::Column::CreatedAt)
        .one(db)
        .await
        .with_context(|| format!("failed to query stalled turn item state for turn `{turn_id}`"))?;

    Ok(select_running_item_state(
        None,
        latest.map(|item| item.item_id),
    ))
}

fn select_running_item_state(
    active_item_id: Option<String>,
    latest_stale_item_id: Option<String>,
) -> RunningItemState {
    if let Some(item_id) = active_item_id {
        return RunningItemState {
            item_id: Some(item_id),
            stale: false,
            stale_reason: None,
        };
    }
    let Some(item_id) = latest_stale_item_id else {
        return RunningItemState::default();
    };
    RunningItemState {
        item_id: Some(item_id),
        stale: true,
        stale_reason: Some("expired_lease"),
    }
}

async fn count_pending_cli_runtime_requests<C: ConnectionTrait>(
    db: &C,
    thread_id: &str,
    turn_id: &str,
) -> Result<i64> {
    let count = cli_runtime_pending_request::Entity::find()
        .filter(cli_runtime_pending_request::Column::ThreadId.eq(thread_id.to_owned()))
        .filter(cli_runtime_pending_request::Column::TurnId.eq(turn_id.to_owned()))
        .filter(cli_runtime_pending_request::Column::Status.eq("pending"))
        .count(db)
        .await
        .with_context(|| {
            format!("failed to count pending CLI runtime requests for turn `{turn_id}`")
        })?;
    Ok(i64::try_from(count).unwrap_or(i64::MAX))
}

pub fn payload_item_id(payload: &TurnEventPayload) -> Option<&str> {
    match payload {
        TurnEventPayload::ItemStarted(notification) => Some(notification.item.item_id()),
        TurnEventPayload::ItemCompleted(notification) => Some(notification.item.item_id()),
        TurnEventPayload::ItemUpdated(notification) => Some(notification.item.item_id()),
        TurnEventPayload::ItemTimeoutDetected(notification) => Some(notification.item_id.as_str()),
        TurnEventPayload::ItemRecoveryOpened(notification) => Some(notification.item_id.as_str()),
        TurnEventPayload::ItemRecoveryAttached(notification) => Some(notification.item_id.as_str()),
        TurnEventPayload::ItemRetryScheduled(notification) => Some(notification.item_id.as_str()),
        TurnEventPayload::ItemRetryAttemptStarted(notification) => {
            Some(notification.item_id.as_str())
        }
        TurnEventPayload::ItemRecoverySucceeded(notification) => {
            Some(notification.item_id.as_str())
        }
        TurnEventPayload::ItemRecoveryExhausted(notification) => {
            Some(notification.item_id.as_str())
        }
        TurnEventPayload::ItemToolRetryScheduled(notification) => {
            Some(notification.item_id.as_str())
        }
        TurnEventPayload::ItemToolRetryResolved(notification) => {
            Some(notification.item_id.as_str())
        }
        TurnEventPayload::ItemToolRetryExhausted(notification) => {
            Some(notification.item_id.as_str())
        }
        TurnEventPayload::TurnStarted(_)
        | TurnEventPayload::TurnToolLoopBudgetExceeded(_)
        | TurnEventPayload::TurnExecutionWindowStarted(_)
        | TurnEventPayload::TurnExecutionWindowExhausted(_)
        | TurnEventPayload::TurnExecutionWindowCheckpointed(_)
        | TurnEventPayload::TurnExecutionWindowContinued(_)
        | TurnEventPayload::TurnExecutionWindowBlocked(_)
        | TurnEventPayload::TurnPermissionAudit(_)
        | TurnEventPayload::TurnMessageEdited(_)
        | TurnEventPayload::TurnMessageDeleted(_)
        | TurnEventPayload::TurnCompleted(_)
        | TurnEventPayload::TurnFailed(_)
        | TurnEventPayload::TurnBlocked(_) => None,
    }
}

fn item_payload_event_requires_canonical_row(payload: &TurnEventPayload) -> bool {
    matches!(
        payload,
        TurnEventPayload::ItemStarted(_)
            | TurnEventPayload::ItemCompleted(_)
            | TurnEventPayload::ItemUpdated(_)
    )
}

fn count_to_i64(count: u64) -> i64 {
    i64::try_from(count).unwrap_or(i64::MAX)
}

fn is_attached_task_projection(
    item_model: &turn_item_entity::Model,
    classification: &crate::timeline_projection::TurnItemProjectionClassification,
) -> bool {
    item_model.item_type == "task"
        && matches!(classification.placement, ProjectionPlacement::TurnWork)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TurnWorkItemTiming {
    started_at: Option<DateTimeWithTimeZone>,
    completed_at: Option<DateTimeWithTimeZone>,
    created_at: DateTimeWithTimeZone,
}

async fn resolve_turn_work_item_timing<C: ConnectionTrait>(
    db: &C,
    turn_id: &str,
    item_model: &turn_item_entity::Model,
    preserve_existing: bool,
) -> Result<TurnWorkItemTiming> {
    let work_item_id = work_item_projection_id(turn_id, item_model.item_id.as_str());
    if preserve_existing
        && let Some(existing) =
            timeline_repository::find_turn_work_item_projection(db, work_item_id.as_str()).await?
    {
        return Ok(TurnWorkItemTiming {
            started_at: existing.started_at,
            completed_at: existing.completed_at,
            created_at: existing.created_at,
        });
    }

    Ok(TurnWorkItemTiming {
        started_at: Some(item_model.created_at),
        completed_at: Some(item_model.updated_at),
        created_at: item_model.created_at,
    })
}

fn max_datetime(left: DateTimeWithTimeZone, right: DateTimeWithTimeZone) -> DateTimeWithTimeZone {
    if left >= right { left } else { right }
}

fn turn_work_elapsed_through(
    terminal_completed_at: Option<DateTimeWithTimeZone>,
    refreshed_at: DateTimeWithTimeZone,
) -> DateTimeWithTimeZone {
    terminal_completed_at.unwrap_or(refreshed_at)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_protocol::{
        TaskAttachmentMode, TaskExecutorKind, TaskStatus, TaskTriggerKind, TaskTurnItem,
    };

    fn detached_task_item_row(
        started_at: Option<i64>,
        status: TaskStatus,
    ) -> turn_item_entity::Model {
        let created_at = unix_to_datetime(10);
        turn_item_entity::Model {
            insertion_ordinal: 1,
            publication_xid: String::new(),
            portable_identity: String::new(),
            portable_revision: 0,
            payload_payload_id: None,
            id: "row_1".to_owned(),
            turn_id: "turn_1".to_owned(),
            item_id: "task_anchor".to_owned(),
            item_type: "task".to_owned(),
            status: Some("running".to_owned()),
            payload: Some(
                serde_json::to_value(&TurnItem::Task {
                    item: TaskTurnItem {
                        execution_author: None,
                        linked: None,
                        id: "task_anchor".to_owned(),
                        task_id: "task_1".to_owned(),
                        created_by_turn_id: None,
                        run_id: Some("run_1".to_owned()),
                        parent_task_id: None,
                        root_task_id: None,
                        title: "Queued task".to_owned(),
                        status,
                        attachment: TaskAttachmentMode::Detached,
                        trigger_kind: TaskTriggerKind::Immediate,
                        executor_kind: TaskExecutorKind::Agent,
                        child_thread_id: Some("child_1".to_owned()),
                        child_turn_id: Some("child_turn_1".to_owned()),
                        agent_role: None,
                        depth: 0,
                        max_depth: 3,
                        next_fire_at: None,
                        progress_preview: None,
                        result_preview: None,
                        error_preview: None,
                        started_at,
                        created_at: 10,
                        updated_at: 20,
                    },
                })
                .expect("task item should serialize"),
            ),
            active_attempt_number: 0,
            active_attempt_status: None,
            active_attempt_id: None,
            last_heartbeat_at: None,
            lease_expires_at: None,
            created_at,
            updated_at: created_at,
        }
    }

    #[test]
    fn detached_task_projection_prefers_run_start_over_queue_creation() {
        let running = detached_task_item_row(Some(20), TaskStatus::Running);
        assert_eq!(
            detached_task_run_timing(&running).started_at,
            unix_to_datetime(20)
        );

        let queued = detached_task_item_row(None, TaskStatus::Queued);
        assert_eq!(
            detached_task_run_timing(&queued).started_at,
            unix_to_datetime(10)
        );
    }

    #[test]
    fn detached_task_projection_uses_terminal_run_timestamp() {
        let completed = detached_task_item_row(Some(12), TaskStatus::Completed);
        assert_eq!(
            detached_task_run_timing(&completed),
            DetachedTaskRunTiming {
                started_at: unix_to_datetime(12),
                completed_at: Some(unix_to_datetime(20)),
            }
        );

        let running = detached_task_item_row(Some(12), TaskStatus::Running);
        assert_eq!(detached_task_run_timing(&running).completed_at, None);
    }

    #[test]
    fn terminal_work_elapsed_time_ignores_late_projection_refresh() {
        let completed_at = unix_to_datetime(20);
        let refreshed_at = unix_to_datetime(4_000_000);

        assert_eq!(
            turn_work_elapsed_through(Some(completed_at), refreshed_at),
            completed_at
        );
        assert_eq!(turn_work_elapsed_through(None, refreshed_at), refreshed_at);
    }

    #[test]
    fn newer_active_item_wins_over_stale_orphan() {
        let selected = select_running_item_state(
            Some("active_command".to_owned()),
            Some("old_reasoning".to_owned()),
        );
        assert_eq!(selected.item_id.as_deref(), Some("active_command"));
        assert!(!selected.stale);
        assert_eq!(selected.stale_reason, None);
    }

    #[test]
    fn all_stale_items_keep_stalled_turn_visible() {
        let selected = select_running_item_state(None, Some("old_command".to_owned()));
        assert_eq!(selected.item_id.as_deref(), Some("old_command"));
        assert!(selected.stale);
        assert_eq!(selected.stale_reason, Some("expired_lease"));
    }
}

#[cfg(test)]
#[path = "timeline_live_projection_tests.rs"]
mod projection_regressions;
