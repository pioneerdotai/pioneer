use super::{MessageProcessor, now_timestamp_secs};
use pioneer_crud::CanonicalTurnEventPayload as Event;
use pioneer_protocol::{
    ItemCompletedNotification, ItemUpdatedNotification, SystemEventLevel, TurnItem,
};
use serde_json::Value;

impl MessageProcessor {
    pub(crate) async fn validate_workflow_schedule(
        &self,
        context: &crate::authorization::ExecutionAuthorizationContext,
    ) -> anyhow::Result<()> {
        self.execution_leases
            .revalidate_context(
                &self.crud_store,
                context,
                crate::authorization::ResourceAction::TaskScheduleManage,
                self.current_authorization_revision().await?,
            )
            .await?;
        Ok(())
    }

    // Keep the same identity across restarts and terminal turn transitions.
    // Only the public summary may enter the shared timeline.
    pub(crate) async fn publish_workflow_card(
        &self,
        thread: &str,
        turn: &str,
        workspace: &str,
        id: &str,
        card: Value,
        initial: bool,
    ) -> anyhow::Result<()> {
        let key = format!("workflow:{id}");
        let (code, sequence) = if card["kind"] == "run" {
            ("workflow_run", "sequence")
        } else {
            ("workflow_created", "revision")
        };
        let version = card[sequence].as_i64();
        // Keep upstream error text and the card's user-supplied fields out of logs.
        let report = |stage: &'static str| {
            tracing::warn!(
                stage,
                kind = code,
                version,
                "Workflow card publication failed"
            );
        };
        let previous = self
            .crud_store
            .get_turn_item(turn, &key)
            .await
            .inspect_err(|_| report("read"))?;
        if let Some(TurnItem::SystemEvent {
            details: Some(last),
            ..
        }) = &previous
            && last[sequence].as_i64() >= version
        {
            return Ok(());
        }
        let title = card["title"].as_str().unwrap_or_default();
        let message = if code == "workflow_run" {
            format!(
                "{} · {} · {}/{}",
                title,
                card["status"].as_str().unwrap_or_default(),
                card["completed"],
                card["total"]
            )
        } else {
            format!("{} · v{}", title, card["revision"])
        };
        let item = TurnItem::SystemEvent {
            id: key,
            level: SystemEventLevel::Info,
            message,
            code: Some(code.into()),
            details: Some(card),
        };
        // A preceding card may already be durable while the Turn projector
        // is still catching up. Keep the event kind stable across replays.
        let event = if initial {
            Event::ItemCompleted(ItemCompletedNotification {
                workspace_id: workspace.into(),
                thread_id: thread.to_owned(),
                turn_id: turn.to_owned(),
                item,
            })
        } else {
            Event::ItemUpdated(ItemUpdatedNotification {
                workspace_id: workspace.into(),
                thread_id: thread.to_owned(),
                turn_id: turn.to_owned(),
                item,
            })
        };
        self.crud_store
            .materialize_workflow_card(event, now_timestamp_secs())
            .await
            .inspect_err(|_| report("append"))?;
        self.kick_native_turn_event_deliveries();
        Ok(())
    }
}
