//! Native output publication. One immutable binding per execution item and
//! output position. Task delivery is authorized separately by the task runtime.
use super::MessageProcessor;
use anyhow::{Context, Result, ensure};
use pioneer_agent::{TurnOutputBytes, TurnOutputKey, TurnOutputStore};
use pioneer_artifacts::{ArtifactBindingTarget, IngestArtifactBytesRequest};
use pioneer_protocol::{
    ArtifactBindingDirection, ArtifactBindingKind, ArtifactCreatedByKind,
    ArtifactCreatedNotification, ArtifactRef, ArtifactRole, ArtifactStatus,
};
use sha2::{Digest, Sha256};
use std::sync::Weak;

pub(super) struct GatewayTurnOutputStore(pub Weak<MessageProcessor>);

fn identity(key: &TurnOutputKey) -> String {
    let mut hash = Sha256::new();
    hash.update(b"pioneer/assistant-output/v1");
    for field in [
        &key.workspace_id,
        &key.thread_id,
        &key.turn_id,
        &key.item_id,
    ] {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    hash.update(key.index.to_be_bytes());
    hex::encode(hash.finalize())
}

#[async_trait::async_trait]
impl TurnOutputStore for GatewayTurnOutputStore {
    async fn operation_item(
        &self,
        key: &TurnOutputKey,
        id: &str,
    ) -> Result<Option<pioneer_protocol::TurnItem>> {
        let processor = self.0.upgrade().context("Turn output service stopped")?;
        processor.crud_store.get_turn_item(&key.turn_id, id).await
    }

    async fn existing(&self, key: &TurnOutputKey) -> Result<Option<ArtifactRef>> {
        let processor = self.0.upgrade().context("Turn output service stopped")?;
        let id = identity(key);
        let outputs = processor
            .crud_store
            .assistant_outputs(
                &key.workspace_id,
                &[(
                    key.thread_id.clone(),
                    key.turn_id.clone(),
                    key.item_id.clone(),
                )],
            )
            .await?;
        let found = outputs
            .into_values()
            .flatten()
            .find(|a| a.artifact_id == id);
        if let Some(a) = &found {
            ensure!(
                a.status == ArtifactStatus::Ready && a.version_id.is_some(),
                "Stored turn output is no longer available"
            );
        }
        Ok(found)
    }

    async fn store(
        &self,
        key: &TurnOutputKey,
        output: TurnOutputBytes,
        cancel: tokio_util::sync::CancellationToken,
    ) -> Result<ArtifactRef> {
        let processor = self.0.upgrade().context("Turn output service stopped")?;
        let guard = processor.guard_execution_commit(&key.turn_id).await?;
        let summary = processor
            .artifact_service
            .ingest_turn_output(
                IngestArtifactBytesRequest {
                    workspace_id: key.workspace_id.clone(),
                    primary_thread_id: Some(key.thread_id.clone()),
                    display_name: output.display_name,
                    kind: output.kind,
                    mime_type: Some(output.mime),
                    bytes: output.bytes,
                    created_by_kind: ArtifactCreatedByKind::Agent,
                    created_by_actor_id: None,
                    binding: Some(ArtifactBindingTarget {
                        thread_id: Some(key.thread_id.clone()),
                        turn_id: Some(key.turn_id.clone()),
                        turn_item_id: Some(key.item_id.clone()),
                        message_id: None,
                        tool_call_id: None,
                        task_id: None,
                        task_run_id: None,
                        item_index: Some(key.index.into()),
                        binding_kind: ArtifactBindingKind::AgentOutput,
                        direction: ArtifactBindingDirection::Output,
                        role: Some(ArtifactRole::Assistant),
                    }),
                    metadata: Default::default(),
                },
                identity(key),
                guard.policy_generation,
                cancel,
            )
            .await
            .context("Could not store turn output")?;
        let artifact = summary.artifact.clone();
        let id = summary.artifact.artifact_id.clone();
        processor
            .send_notification_to_thread_subscribers(
                &key.thread_id,
                super::events::ARTIFACT_CREATED,
                &ArtifactCreatedNotification {
                    workspace_id: key.workspace_id.clone(),
                    artifact: summary,
                },
            )
            .await;
        processor
            .send_thread_artifacts_changed_to_thread_and_ancestors(
                &key.workspace_id,
                &key.thread_id,
                vec![id],
                "turn_output",
                super::now_timestamp_secs(),
            )
            .await;
        Ok(artifact)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn generation_identity_is_per_exact_execution_and_position() {
        let mut key = TurnOutputKey {
            workspace_id: "w".into(),
            thread_id: "child".into(),
            turn_id: "a".into(),
            item_id: "final".into(),
            index: 0,
        };
        let id = identity(&key);
        assert_eq!(id, identity(&key));
        key.index = 1;
        assert_ne!(id, identity(&key));
        key.index = 0;
        key.turn_id = "follow-up".into();
        assert_ne!(id, identity(&key));
        key.turn_id = "a".into();
        key.thread_id = "parent".into();
        assert_ne!(id, identity(&key));
    }
}

impl MessageProcessor {
    pub(super) async fn completed_assistant_response(
        &self,
        workspace: &str,
        thread: &str,
        turn: &str,
    ) -> Result<Option<pioneer_agent::AssistantResponse>> {
        let Some(pioneer_protocol::TurnItem::AgentMessage { id, text, .. }) = self
            .crud_store
            .completed_turn_final_answer(workspace, thread, turn)
            .await?
        else {
            return Ok(None);
        };
        let key = (thread.to_owned(), turn.to_owned(), id.clone());
        let outputs = self
            .crud_store
            .assistant_outputs(workspace, std::slice::from_ref(&key))
            .await?
            .remove(&key)
            .unwrap_or_default();
        Ok(Some(pioneer_agent::AssistantResponse {
            item_id: id,
            text,
            outputs,
        }))
    }

    /// For deliveries the committed task snapshot is authoritative. Never
    /// infer a source from the latest child turn or from a model's text.
    pub(super) async fn timeline_assistant_outputs(
        &self,
        workspace: &str,
        thread: &str,
        responses: &[(String, String, bool)],
    ) -> Result<std::collections::HashMap<(String, String), Vec<ArtifactRef>>> {
        use pioneer_protocol::{TaskDeliveryStatus, TaskRunTurnKind, TaskValue};
        use std::collections::HashMap;
        let mut outputs = HashMap::new();
        let mut sources = Vec::new();
        let mut deliveries = Vec::new();
        for (turn, item, is_final) in responses {
            if !*is_final {
                continue;
            }
            if let Some(id) = pioneer_protocol::task_delivery_id_from_result_item_id(item) {
                deliveries.push((id.to_owned(), (turn.clone(), item.clone())));
            } else {
                sources.push((thread.to_owned(), turn.clone(), item.clone()));
            }
        }
        let mut pins = Vec::new();
        if !deliveries.is_empty() {
            let ids = deliveries
                .iter()
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>();
            let snapshots = self
                .crud_store
                .get_task_deliveries_by_ids(workspace, thread, &ids)
                .await?;
            let mut candidates = Vec::new();
            for (id, key) in deliveries {
                let Some(delivery) = snapshots.get(&id) else {
                    continue;
                };
                if delivery.status != TaskDeliveryStatus::Delivered
                    || delivery.delivered_turn_id.as_deref() != Some(key.0.as_str())
                    || delivery.error_snapshot.is_some()
                {
                    continue;
                }
                let Some(result) = &delivery.result_snapshot else {
                    continue;
                };
                if result
                    .completed_by_run_id
                    .as_ref()
                    .is_some_and(|run| run != &delivery.run_id)
                {
                    continue;
                }
                for artifact in &result.artifacts {
                    let (Some(artifact_id), Some(version), Some(TaskValue::Object(meta))) = (
                        &artifact.artifact_id,
                        &artifact.version_id,
                        &artifact.metadata,
                    ) else {
                        continue;
                    };
                    let Some(TaskValue::Object(origin)) = meta.get("assistantOutput") else {
                        continue;
                    };
                    let (
                        Some(TaskValue::String(child)),
                        Some(TaskValue::String(turn)),
                        Some(TaskValue::String(item)),
                    ) = (
                        origin.get("threadId"),
                        origin.get("turnId"),
                        origin.get("itemId"),
                    )
                    else {
                        continue;
                    };
                    candidates.push((
                        key.clone(),
                        delivery,
                        (child.clone(), turn.clone(), item.clone()),
                        (artifact_id.clone(), version.clone()),
                    ));
                }
            }
            if !candidates.is_empty() {
                let runs = self
                    .crud_store
                    .get_task_run_turns_by_sources(
                        workspace,
                        &candidates
                            .iter()
                            .map(|(_, _, s, _)| (s.0.clone(), s.1.clone()))
                            .collect::<Vec<_>>(),
                    )
                    .await?;
                let finals = self
                    .crud_store
                    .get_final_agent_message_keys(
                        workspace,
                        &candidates
                            .iter()
                            .map(|(_, _, s, _)| s.clone())
                            .collect::<Vec<_>>(),
                    )
                    .await?;
                for (key, delivery, source, pin) in candidates {
                    let Some(run) = runs.get(&(source.0.clone(), source.1.clone())) else {
                        continue;
                    };
                    if run.task_id != delivery.task_id
                        || run.run_id != delivery.run_id
                        || run.kind == TaskRunTurnKind::Review
                        || !finals.contains(&source)
                    {
                        continue;
                    }
                    sources.push(source.clone());
                    pins.push((key, source, pin));
                }
            }
        }
        let mut bindings = self
            .crud_store
            .assistant_outputs(workspace, &sources)
            .await?;
        for artifacts in bindings.values_mut() {
            artifacts.retain(|a| a.status == ArtifactStatus::Ready);
        }
        for (key, source, (id, version)) in pins {
            if let Some(output) = bindings.get(&source).and_then(|row| {
                row.iter().find(|a| {
                    a.artifact_id == id && a.version_id.as_deref() == Some(version.as_str())
                })
            }) {
                let row = outputs.entry(key).or_insert_with(Vec::new);
                if !row.contains(output) {
                    row.push(output.clone());
                }
            }
        }
        for ((owner, turn, item), artifacts) in bindings {
            if owner == thread {
                outputs.insert((turn, item), artifacts);
            }
        }
        Ok(outputs)
    }
}
