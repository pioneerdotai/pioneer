use crate::store::events::event_preparation::{
    TURN_EVENT_PROJECTION_LEASE_SECS, prepare_projected_turn_event_for_permanent_storage,
};
use crate::{
    AgentCommitInput, CanonicalTurnEventPayload as Event, GatewayControlWake, WORKFLOW_SIGNAL,
};
use crate::{CrudStore, WorkflowRecord, WorkflowScope};
use anyhow::{Result, ensure};
use pioneer_crud_execution::time::unix_to_datetime;
use pioneer_crud_workflows::Repository;
use pioneer_protocol::TurnItem;
use sea_orm::TransactionTrait;

impl CrudStore {
    pub async fn workflow_record(
        &self,
        scope: &WorkflowScope,
        id: &str,
    ) -> Result<Option<WorkflowRecord>> {
        Repository(&self.connection).get(scope, id).await
    }
    pub async fn workflow_history(
        &self,
        scope: &WorkflowScope,
        kind: &str,
        workflow: Option<&str>,
        after: &str,
    ) -> Result<Vec<WorkflowRecord>> {
        Repository(&self.connection)
            .list(scope, kind, workflow, after)
            .await
    }
    pub async fn workflow_oldest_event_sequence(
        &self,
        scope: &WorkflowScope,
        root: &str,
    ) -> Result<Option<i64>> {
        Repository(&self.connection)
            .oldest_event_sequence(scope, root)
            .await
    }

    pub async fn workflow_events(
        &self,
        scope: &WorkflowScope,
        root: &str,
        after: i64,
        through: i64,
    ) -> Result<Vec<WorkflowRecord>> {
        Repository(&self.connection)
            .events(scope, root, after, through)
            .await
    }
    pub async fn workflow_latest_runs(
        &self,
        scope: &WorkflowScope,
        ids: &[String],
    ) -> Result<Vec<WorkflowRecord>> {
        Repository(&self.connection).latest(scope, ids).await
    }
    pub async fn workflow_webhook_binding(&self, id: &str) -> Result<Option<WorkflowRecord>> {
        Repository(&self.connection).webhook(id).await
    }
    pub async fn workflow_next_outcome(
        &self,
        scope: &WorkflowScope,
        source: &str,
        after: i64,
    ) -> Result<Option<WorkflowRecord>> {
        Repository(&self.connection)
            .next_outcome(scope, source, after)
            .await
    }
    pub async fn workflow_frontier(&self) -> Result<Option<String>> {
        Repository(&self.connection).frontier().await
    }
    pub async fn workflow_ready(&self, after: &str, through: &str) -> Result<Vec<WorkflowRecord>> {
        Repository(&self.connection).ready(after, through).await
    }
    pub async fn workflow_card_published(&self, row: &WorkflowRecord) -> Result<()> {
        Repository(&self.connection).ack(row).await
    }

    /// The worker and the originating tool call publish into the same Turn.
    /// Commit the card and its delivery obligations together. If a predecessor
    /// still owns the stream, ordered projection replay takes over in the same
    /// transaction, just as it does for a concurrent CLI tool completion.
    pub async fn materialize_workflow_card(&self, event: Event, timestamp: i64) -> Result<()> {
        let item = match &event {
            Event::ItemCompleted(n) => &n.item,
            Event::ItemUpdated(n) => &n.item,
            _ => anyhow::bail!("expected a workflow card event"),
        };
        ensure!(
            matches!(item, TurnItem::SystemEvent { code: Some(code), .. }
                if matches!(code.as_str(), "workflow_created" | "workflow_run")),
            "expected a workflow system event"
        );
        let created_at = unix_to_datetime(timestamp);
        let expires = unix_to_datetime(timestamp.saturating_add(TURN_EVENT_PROJECTION_LEASE_SECS));
        let turns = [event.turn_id().to_owned()];
        let wakes =
            pioneer_crud_execution::gateway_control::event_wakes(std::slice::from_ref(&event));
        // System events contain only the card payload. The canonical append
        // validates ownership and idempotency under the Turn stream lock.
        let prepared =
            prepare_projected_turn_event_for_permanent_storage(&self.connection, event, created_at)
                .await?;
        let cleanup = crate::terminal_cleanup::Change::events(&self.connection);
        let changes = [
            "gateway.control",
            "gateway.cli",
            "projection",
            "compaction",
            "tasks.lifecycle",
        ]
        .map(|domain| self.control_work_change(domain, &wakes));
        let changed = self
            .retry_write_on_conflict(|| async {
                let tx = self.connection.begin().await?;
                let changed = self
                    .append_and_project_turn_event_with_replay_in_transaction(
                        &tx,
                        prepared.clone(),
                        created_at,
                        expires,
                        true,
                        false,
                        true,
                    )
                    .await?;
                tx.commit().await?;
                Ok(changed)
            })
            .await?;
        cleanup.complete(&self.connection, changed, &turns).await;
        for change in changes {
            change.completed(changed);
        }
        Ok(())
    }

    pub async fn workflow_commit(
        &self,
        scope: &WorkflowScope,
        guard: Option<(&str, i64)>,
        writes: Vec<(WorkflowRecord, Option<i64>)>,
    ) -> Result<bool> {
        self.publish_workflow(scope, guard, writes, &[]).await
    }

    // The startup request owns the grants for all step launches.
    // Commit them while the originating execution and its source fences are
    // still live. No binding or permit from that turn is reused by the runner.
    pub async fn publish_workflow(
        &self,
        scope: &WorkflowScope,
        guard: Option<(&str, i64)>,
        writes: Vec<(WorkflowRecord, Option<i64>)>,
        actions: &[AgentCommitInput],
    ) -> Result<bool> {
        // Waiters can skip unrelated commits. The dispatcher still consumes
        // every change, including full invalidation on an uncertain write.
        let keys: Vec<_> = writes
            .iter()
            .filter(|(row, _)| {
                matches!(
                    row.kind.as_str(),
                    "run" | "workflow" | "trigger" | "outcome" | "purge"
                )
            })
            .map(|(row, _)| row.id.clone())
            .collect();
        let push = writes
            .iter()
            .any(|(row, _)| row.kind == "event" && row.body.contains("\"outcome\""))
            .then(|| self.connection.work_signal("tasks.push").changing());
        let change = self
            .connection
            .work_signal(WORKFLOW_SIGNAL)
            .changing()
            .with_keys(&keys);
        let control = (!actions.is_empty()).then(|| {
            self.control_work_change(
                "gateway.control",
                &[GatewayControlWake::Actions, GatewayControlWake::Resources],
            )
        });
        let tx = self.connection.begin().await?;
        let applied = Repository(&self.connection)
            .apply(&tx, scope, guard, writes)
            .await?;
        if applied {
            for action in actions {
                crate::store::execution::agent_transactions::commit_agent_action(&tx, action)
                    .await?;
            }
            tx.commit().await?;
        } else {
            tx.rollback().await?
        }
        change.completed(applied);
        if let Some(push) = push {
            push.completed(applied);
        }
        if let Some(wake) = control {
            wake.completed(applied)
        }
        Ok(applied)
    }
}
