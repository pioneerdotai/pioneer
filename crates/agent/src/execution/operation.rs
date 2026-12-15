//! A pending operation is a durable fact in the existing turn journal.
//! Its ownership is independent of the task tree and the current picker.
use super::{OperationContext, TurnOutputKey};
use anyhow::{Context, Result, ensure};
use pioneer_protocol::{AgentDurableEvent, ItemCompletedNotification, SystemEventLevel, TurnItem};
use pioneer_provider::{GenerationResult, Provider, ProviderOperationHandle};
use sha2::{Digest, Sha256};
use std::time::Duration;

const CODE: &str = "provider_operation_accepted";

#[derive(serde::Serialize, serde::Deserialize)]
struct AcceptedOperation {
    provider: String,
    authority: Option<String>,
    model: String,
    operation_id: String,
}

fn journal_id(key: &TurnOutputKey) -> String {
    let mut digest = Sha256::new();
    digest.update(b"provider-operation-v1");
    for part in [
        &key.workspace_id,
        &key.thread_id,
        &key.turn_id,
        &key.item_id,
    ] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part.as_bytes());
    }
    digest.update(key.index.to_be_bytes());
    hex::encode(digest.finalize())[..21].into()
}

impl OperationContext {
    async fn accepted_operation(
        &self,
        provider: &dyn Provider,
    ) -> Result<Option<ProviderOperationHandle>> {
        let id = journal_id(&self.key);
        let Some(item) = self.outputs.operation_item(&self.key, &id).await? else {
            return Ok(None);
        };
        let TurnItem::SystemEvent {
            id: item_id,
            code: Some(code),
            details: Some(details),
            ..
        } = item
        else {
            anyhow::bail!("Invalid provider operation record")
        };
        ensure!(
            item_id == id && code == CODE,
            "Invalid provider operation identity"
        );
        let record: AcceptedOperation =
            serde_json::from_value(details).context("Invalid operation metadata")?;
        ensure!(
            record.provider == provider.name()
                && record.model == self.model
                && record.authority.as_deref() == provider.authority_fingerprint(),
            "Cannot resume generation with a different provider, account or model"
        );
        Ok(Some(ProviderOperationHandle::new(&record.operation_id)?))
    }

    async fn remember_operation(
        &self,
        provider: &dyn Provider,
        handle: &ProviderOperationHandle,
    ) -> Result<()> {
        let key = &self.key;
        let record = AcceptedOperation {
            provider: provider.name().into(),
            authority: provider.authority_fingerprint().map(str::to_owned),
            model: self.model.clone(),
            operation_id: handle.id().into(),
        };
        self.events
            .publish_durable_and_wait(AgentDurableEvent::ItemCompleted {
                notification: ItemCompletedNotification {
                    workspace_id: key.workspace_id.clone(),
                    thread_id: key.thread_id.clone(),
                    turn_id: key.turn_id.clone(),
                    item: TurnItem::SystemEvent {
                        id: journal_id(key),
                        level: SystemEventLevel::Info,
                        message: "Provider accepted generation".into(),
                        code: Some(CODE.into()),
                        details: Some(serde_json::to_value(record)?),
                    },
                },
            })
            .await
            .map_err(|_| anyhow::anyhow!("Could not persist the provider operation"))?;
        Ok(())
    }

    /// Submission stays lazy. A recovered handle goes straight to polling.
    pub(super) async fn generation<T, F>(
        &self,
        provider: &dyn Provider,
        submit: impl std::future::Future<Output = Result<GenerationResult<T>>>,
        poll: impl Fn(ProviderOperationHandle) -> F,
    ) -> Result<T>
    where
        F: std::future::Future<Output = Result<GenerationResult<T>>>,
    {
        let mut handle = match self.accepted_operation(provider).await? {
            Some(handle) => handle,
            None => {
                // The durable start precedes any paid request. If a previous
                // process died after dispatch but before recording its result
                // or job ID, the provider's acceptance is unknowable. Never
                // automatically issue a second paid request in that window.
                ensure!(
                    self.outputs
                        .operation_item(&self.key, &self.key.item_id)
                        .await?
                        .is_none(),
                    "Generation was interrupted before the provider result was saved. Check the provider before starting a new turn."
                );
                self.start().await?;
                match submit.await? {
                    GenerationResult::Completed(output) => return Ok(output),
                    GenerationResult::Pending(handle) => {
                        *self.pending.lock().expect("pending operation") = Some(handle.clone());
                        if let Err(error) = self.remember_operation(provider, &handle).await {
                            self.cancel_pending(provider).await;
                            return Err(error);
                        }
                        handle
                    }
                }
            }
        };
        *self.pending.lock().expect("pending operation") = Some(handle.clone());
        loop {
            tokio::time::sleep(
                handle
                    .retry_after
                    .clamp(Duration::from_millis(250), Duration::from_secs(60)),
            )
            .await;
            match poll(handle.clone()).await? {
                GenerationResult::Completed(output) => {
                    self.pending.lock().expect("pending operation").take();
                    return Ok(output);
                }
                GenerationResult::Pending(next) => {
                    ensure!(
                        next.id() == handle.id(),
                        "Provider changed the pending operation identity"
                    );
                    let progressed = next
                        .progress_percent
                        .is_some_and(|p| p <= 100 && p > handle.progress_percent.unwrap_or(0));
                    if progressed {
                        let key = &self.key;
                        self.events.publish_progress(pioneer_protocol::AgentProgressEvent::ItemHeartbeat {
                            workspace_id:key.workspace_id.clone(), thread_id:key.thread_id.clone(),
                            turn_id:key.turn_id.clone(), item_id:key.item_id.clone(),
                            item_type:pioneer_protocol::TurnItemType::AgentMessage,
                            source:pioneer_protocol::ItemHeartbeatSource::ConfirmedExternalActivity,
                        });
                    }
                    handle = next;
                }
            }
        }
    }

    pub(super) async fn cancel_pending(&self, provider: &dyn Provider) {
        let handle = self.pending.lock().expect("pending operation").take();
        if let Some(handle) = handle {
            let _ = tokio::time::timeout(
                Duration::from_millis(1500),
                provider.cancel_generation(&handle),
            )
            .await;
        }
    }
}
