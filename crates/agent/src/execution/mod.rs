//! Operation dispatch stays inside the native agent loop. Gateway owns durable
//! media storage. The execution thread and item, never the root of the tree,
//! identify the owner of an output.
use crate::{AgentEventHub, TurnTaskCompletion, TurnTaskFailure, TurnTaskSuccess};
use pioneer_protocol::{
    AgentDurableEvent, ArtifactKind, ArtifactRef, ItemCompletedNotification,
    ItemStartedNotification, TurnItem,
};
use pioneer_provider::Provider;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub(super) mod media;
mod operation;

pub(super) enum TurnExecutor {
    Text(Arc<dyn Provider>),
    Media {
        provider: Arc<dyn Provider>,
        outputs: Arc<dyn TurnOutputStore>,
    },
}

impl TurnExecutor {
    pub(super) fn provider(&self) -> &Arc<dyn Provider> {
        match self {
            Self::Text(provider) | Self::Media { provider, .. } => provider,
        }
    }
}

pub(crate) const TURN_FINALIZATION_GENERATION: i64 = 1;

pub(crate) fn deterministic_final_message_item_id(turn_id: &str) -> String {
    let digest = Sha256::digest(
        format!("native-turn-finalization:{turn_id}:{TURN_FINALIZATION_GENERATION}").as_bytes(),
    );
    hex::encode(digest)[..21].to_owned()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnOutputKey {
    pub workspace_id: String,
    pub thread_id: String,
    pub turn_id: String,
    pub item_id: String,
    pub index: u32,
}

/// Final response common to native output producers and task delivery.
/// The durable representation keeps text on the message and ordered, immutable
/// references in the artifact bindings. Never trust model-produced references.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AssistantResponse {
    pub item_id: String,
    pub text: String,
    pub outputs: Vec<ArtifactRef>,
}

impl AssistantResponse {
    fn output(key: &TurnOutputKey, artifact: ArtifactRef) -> Self {
        Self {
            item_id: key.item_id.clone(),
            text: String::new(),
            outputs: vec![artifact],
        }
    }

    pub fn compatible_text(&self) -> String {
        if self.text.is_empty() {
            self.outputs
                .iter()
                .map(|a| a.display_name.as_str())
                .collect::<Vec<_>>()
                .join("\n")
        } else {
            self.text.clone()
        }
    }
}

pub struct TurnOutputBytes {
    pub kind: ArtifactKind,
    pub display_name: String,
    pub mime: String,
    pub bytes: Vec<u8>,
}

#[async_trait::async_trait]
pub trait TurnOutputStore: Send + Sync {
    async fn operation_item(
        &self,
        key: &TurnOutputKey,
        id: &str,
    ) -> anyhow::Result<Option<TurnItem>>;
    async fn existing(&self, key: &TurnOutputKey) -> anyhow::Result<Option<ArtifactRef>>;
    async fn store(
        &self,
        key: &TurnOutputKey,
        output: TurnOutputBytes,
        cancel: CancellationToken,
    ) -> anyhow::Result<ArtifactRef>;
}

pub(super) struct OperationContext {
    key: TurnOutputKey,
    model: String,
    cancellation: CancellationToken,
    events: Arc<AgentEventHub>,
    outputs: Arc<dyn TurnOutputStore>,
    pending: std::sync::Mutex<Option<pioneer_provider::ProviderOperationHandle>>,
}

impl OperationContext {
    pub(super) fn new(
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        model: String,
        cancellation: CancellationToken,
        events: Arc<AgentEventHub>,
        outputs: Arc<dyn TurnOutputStore>,
    ) -> Self {
        let item_id = deterministic_final_message_item_id(&turn_id);
        Self {
            key: TurnOutputKey {
                workspace_id,
                thread_id,
                turn_id,
                item_id,
                index: 0,
            },
            model,
            cancellation,
            events,
            outputs,
            pending: Default::default(),
        }
    }

    async fn start(&self) -> anyhow::Result<()> {
        let key = &self.key;
        self.events
            .publish_durable_and_wait(AgentDurableEvent::ItemStarted {
                notification: ItemStartedNotification {
                    workspace_id: key.workspace_id.clone(),
                    thread_id: key.thread_id.clone(),
                    turn_id: key.turn_id.clone(),
                    item: self.message(String::new()),
                },
            })
            .await
            .map_err(|_| anyhow::anyhow!("Could not start the output item"))?;
        Ok(())
    }

    fn message(&self, text: String) -> TurnItem {
        TurnItem::AgentMessage {
            id: self.key.item_id.clone(),
            text,
            phase: Default::default(),
            markdown: None,
            markdown_version: None,
        }
    }

    /// The exact output version is bound to this message before the final
    /// intent. Text stays readable for older clients and text-only consumers.
    async fn finalize(&self, response: AssistantResponse) -> anyhow::Result<()> {
        let key = &self.key;
        anyhow::ensure!(
            response.item_id == key.item_id
                && (!response.text.trim().is_empty() || !response.outputs.is_empty())
                && response.outputs.iter().all(|output| output.status
                    == pioneer_protocol::ArtifactStatus::Ready
                    && output.version_id.as_deref().is_some_and(|v| !v.is_empty())),
            "Incomplete assistant response"
        );
        self.events
            .publish_durable_and_wait(AgentDurableEvent::TurnFinalizationPrepared {
                notification: ItemCompletedNotification {
                    workspace_id: key.workspace_id.clone(),
                    thread_id: key.thread_id.clone(),
                    turn_id: key.turn_id.clone(),
                    item: self.message(response.compatible_text()),
                },
                generation: TURN_FINALIZATION_GENERATION,
                task_finalization_revision: None,
            })
            .await
            .map_err(|_| anyhow::anyhow!("Could not commit the final output"))?;
        Ok(())
    }

    async fn run(
        &self,
        provider: &dyn Provider,
        operation: impl std::future::Future<Output = anyhow::Result<AssistantResponse>>,
    ) -> TurnTaskCompletion {
        let work = async {
            if let Some(artifact) = self.outputs.existing(&self.key).await? {
                return self
                    .finalize(AssistantResponse::output(&self.key, artifact))
                    .await;
            }
            self.finalize(operation.await?).await
        };
        let result = tokio::select! { biased;
            _ = self.cancellation.cancelled() => {
                self.cancel_pending(provider).await;
                Err(TurnTaskFailure::Terminal("Operation cancelled".into()))
            },
            result = work => result.map(|_| TurnTaskSuccess::Completed)
                .map_err(|error| TurnTaskFailure::Terminal(error.to_string())),
        };
        TurnTaskCompletion {
            result,
            post_turn_dispatch: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Replay {
        artifact: Option<ArtifactRef>,
        operation: bool,
    }

    #[async_trait::async_trait]
    impl TurnOutputStore for Replay {
        async fn existing(&self, _: &TurnOutputKey) -> anyhow::Result<Option<ArtifactRef>> {
            Ok(self.artifact.clone())
        }
        async fn store(
            &self,
            _: &TurnOutputKey,
            _: TurnOutputBytes,
            _: CancellationToken,
        ) -> anyhow::Result<ArtifactRef> {
            panic!("replay must not write a second artifact")
        }
        async fn operation_item(
            &self,
            key: &TurnOutputKey,
            id: &str,
        ) -> anyhow::Result<Option<TurnItem>> {
            if id == key.item_id {
                return Ok(Some(TurnItem::AgentMessage {
                    id: id.into(),
                    text: String::new(),
                    phase: Default::default(),
                    markdown: None,
                    markdown_version: None,
                }));
            }
            Ok(self.operation.then(||TurnItem::SystemEvent{
                id:id.into(),level:pioneer_protocol::SystemEventLevel::Info,
                code:Some("provider_operation_accepted".into()),message:String::new(),
                details:Some(serde_json::json!({"provider":"echo","model":"fixture","authority":null,"operation_id":"job-1"}))
            }))
        }
    }

    fn context(store: Replay) -> OperationContext {
        OperationContext::new(
            "workspace".into(),
            "child".into(),
            "turn".into(),
            "fixture".into(),
            CancellationToken::new(),
            Arc::new(AgentEventHub::new()),
            Arc::new(store),
        )
    }

    #[tokio::test]
    async fn stored_output_replays_finalization_without_a_provider_dispatch() {
        let artifact = serde_json::from_value(serde_json::json!({
            "artifact_id":"a","version_id":"v","display_name":"stored.png",
            "kind":"generated_image","status":"ready"
        }))
        .unwrap();
        let context = context(Replay {
            artifact: Some(artifact),
            operation: false,
        });
        let mut receiver = context.events.take_durable_receiver().await.unwrap();
        let provider = pioneer_provider::providers::EchoProvider::new();
        let (completion, ()) = tokio::join!(
            context.run(&provider, async { panic!("duplicate generation") }),
            async {
                let event = receiver.recv().await.unwrap();
                assert!(
                    matches!(&event,AgentDurableEvent::TurnFinalizationPrepared{notification,..}
                if matches!(&notification.item,TurnItem::AgentMessage{id,text,..} if id==&context.key.item_id && text=="stored.png"))
                );
                receiver.acknowledge_last(Ok(()));
            }
        );
        assert!(matches!(completion.result, Ok(TurnTaskSuccess::Completed)));
    }

    #[tokio::test(start_paused = true)]
    async fn pending_generation_polls_the_recorded_job_without_resubmitting() {
        let context = context(Replay {
            artifact: None,
            operation: true,
        });
        let provider = pioneer_provider::providers::EchoProvider::new();
        let output = context
            .generation(
                &provider,
                async { panic!("duplicate submission") },
                |handle| async move {
                    assert_eq!(handle.id(), "job-1");
                    Ok(pioneer_provider::GenerationResult::Completed(42))
                },
            )
            .await
            .unwrap();
        assert_eq!(output, 42);
    }

    #[tokio::test]
    async fn interrupted_dispatch_without_receipt_never_automatically_charges_again() {
        let context = context(Replay {
            artifact: None,
            operation: false,
        });
        let provider = pioneer_provider::providers::EchoProvider::new();
        let result: anyhow::Result<()> = context
            .generation(&provider, async { panic!("duplicate charge") }, |_| async {
                panic!("unknown operation")
            })
            .await;
        assert!(result.unwrap_err().to_string().contains("interrupted"));
    }

    #[test]
    fn final_answer_identity_is_stable_and_turn_scoped() {
        assert_eq!(
            deterministic_final_message_item_id("a"),
            deterministic_final_message_item_id("a")
        );
        assert_ne!(
            deterministic_final_message_item_id("a"),
            deterministic_final_message_item_id("b")
        );
    }
}
