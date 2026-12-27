//! Validate a Message snapshot before its atomic publication.
use crate::events::{TurnEventPayload, TurnStartedEventPayload};
use anyhow::{Result, bail};
use pioneer_protocol::{PersistedActorRef, SandboxMode, Thread, Turn, TurnStatus, UserInput};

pub struct CompletedMessageTurnWrite<'a> {
    pub thread: &'a Thread,
    pub sandbox_mode: SandboxMode,
    pub started_turn: &'a Turn,
    pub input: &'a [UserInput],
    pub actor: PersistedActorRef,
    pub completed: pioneer_protocol::TurnCompletedNotification,
    pub audit_event: pioneer_protocol::TurnPermissionAuditEvent,
}

pub fn completed_message_turn_events(
    write: CompletedMessageTurnWrite<'_>,
) -> Result<Vec<TurnEventPayload>> {
    if write.started_turn.mode != pioneer_protocol::ThreadMode::Message
        || write.started_turn.work_owner != pioneer_protocol::TurnWorkOwner::Turn
    {
        bail!("instant Message batch requires an in-progress Message start snapshot");
    }
    instant_turn_events(write)
}

pub fn linked_composer_events(
    write: CompletedMessageTurnWrite<'_>,
    message: Option<pioneer_protocol::TurnItem>,
) -> Result<Vec<TurnEventPayload>> {
    if write.started_turn.work_owner != pioneer_protocol::TurnWorkOwner::DetachedTask
        || !write.started_turn.mode.uses_text_model()
        || write.thread.origin_kind.composer_execution_mode()
            != pioneer_protocol::ThreadComposerExecutionMode::DetachedTask
        || !matches!(&write.actor, PersistedActorRef::Principal(_))
        || write.started_turn.author.as_ref().map(|a| &a.actor) != Some(&write.actor)
    {
        bail!("invalid linked composer admission");
    }
    let mut events = instant_turn_events(write)?;
    if let Some(message) = message {
        let TurnEventPayload::TurnStarted(start) = &events[0] else {
            unreachable!()
        };
        let items = linked_message_events(
            &start.thread.workspace_id,
            &start.thread.id,
            &start.turn.id,
            message,
        )?;
        events.splice(1..1, items);
    }
    Ok(events)
}

/// Freeze presentation alongside TurnStarted. The source never resolves a
/// remote installation or icon by a similarly named local installation.
pub fn linked_message_events(
    workspace: &str,
    thread: &str,
    turn: &str,
    item: pioneer_protocol::TurnItem,
) -> Result<[TurnEventPayload; 2]> {
    use pioneer_protocol::{ItemCompletedNotification, ItemStartedNotification, TurnItem};
    if !matches!(&item,TurnItem::UserMessage{id,..} if id==&format!("user_{turn}")) {
        bail!("unexpected linked input item")
    }
    Ok([
        TurnEventPayload::ItemStarted(ItemStartedNotification {
            workspace_id: workspace.into(),
            thread_id: thread.into(),
            turn_id: turn.into(),
            item: item.clone(),
        }),
        TurnEventPayload::ItemCompleted(ItemCompletedNotification {
            workspace_id: workspace.into(),
            thread_id: thread.into(),
            turn_id: turn.into(),
            item,
        }),
    ])
}

fn instant_turn_events(write: CompletedMessageTurnWrite<'_>) -> Result<Vec<TurnEventPayload>> {
    if write.started_turn.status != TurnStatus::InProgress
        || write.completed.turn.work_owner != write.started_turn.work_owner
        || write.completed.turn.permission_profile != write.started_turn.permission_profile
        || write.completed.workspace_id != write.thread.workspace_id
        || write.completed.thread_id != write.thread.id
        || write.completed.turn.id != write.started_turn.id
        || write.completed.turn.mode != write.started_turn.mode
        || write.completed.turn.status != TurnStatus::Completed
        || write.completed.turn.author != write.started_turn.author
        || write.completed.turn.reply_to_turn_id != write.started_turn.reply_to_turn_id
        || write.completed.turn.mentions != write.started_turn.mentions
        || write.completed.turn.message_revision != write.started_turn.message_revision
        || write.completed.turn.message_deleted != write.started_turn.message_deleted
    {
        bail!("instant Message completion differs from its start snapshot");
    }
    if write.audit_event.workspace_id != write.thread.workspace_id
        || write.audit_event.thread_id != write.thread.id
        || write.audit_event.turn_id != write.started_turn.id
    {
        bail!("instant Message permission audit scope differs from Turn scope");
    }
    Ok(vec![
        TurnEventPayload::TurnStarted(TurnStartedEventPayload {
            thread: write.thread.clone(),
            sandbox_mode: write.sandbox_mode,
            turn: write.started_turn.clone(),
            input: write.input.to_vec(),
            // An agent-authored Message does not select or run a model. Preserve
            // the destination's configuration, including an intentional None,
            // so single-thread and list snapshots restore the same selection.
            reasoning_effort: if write.started_turn.work_owner
                == pioneer_protocol::TurnWorkOwner::DetachedTask
                || matches!(&write.actor, PersistedActorRef::AgentExecution(_))
            {
                write.thread.reasoning_effort.clone()
            } else {
                None
            },
            actor: Some(write.actor),
            work_owner: write.started_turn.work_owner,
        }),
        TurnEventPayload::TurnCompleted(write.completed),
        TurnEventPayload::TurnPermissionAudit(write.audit_event),
    ])
}
