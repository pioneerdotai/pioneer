//! Versioned DTO translation for the process-local Client binding.

use serde::{Deserialize, Serialize};

use pioneer_client::composer::store::{ComposerIntent, ComposerPublication, DraftId};
use pioneer_client::core::{
    ClientChangeSequence, ClientEffectCancellation, ClientEffectCompletion, ClientEffectPlan,
    ClientIntent, ClientPublicationReference, ClientScope, ClientSubscriptionEvent,
    ClientTransition, ClientTransitionOutcome,
};

pub const CLIENT_BINDING_SCHEMA_VERSION: u32 = 1;

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientScopeLeaseRequestDto {
    pub schema_version: u32,
    pub scope: ClientScope,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientIntentDispatchDto {
    pub schema_version: u32,
    pub intent: ClientIntent,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientScopedSnapshotRequestDto {
    pub schema_version: u32,
    pub scope: ClientScope,
    pub after_revision: Option<pioneer_client::core::ScopedRevision>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientChangeBatchRequestDto {
    pub schema_version: u32,
    pub scope: ClientScope,
    pub maximum_items: u16,
    /// The caller has already installed this scope through this publication.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after_sequence: Option<ClientChangeSequence>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientEffectCompletionDto {
    pub schema_version: u32,
    pub completion: ClientEffectCompletion,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientEffectCancellationDto {
    pub schema_version: u32,
    pub cancellation: ClientEffectCancellation,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientSequenceGapResnapshotDto {
    pub schema_version: u32,
    pub scope: ClientScope,
    pub received_predecessor: Option<ClientChangeSequence>,
    pub last_applied_sequence: Option<ClientChangeSequence>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ClientScopedSnapshotDto {
    pub schema_version: u32,
    pub sequence: ClientChangeSequence,
    pub scope: ClientScope,
    pub revisions: pioneer_client::core::ClientRevisions,
    pub payload: serde_json::Value,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ClientChangeDto {
    Publication {
        sequence: ClientChangeSequence,
        predecessor: Option<ClientChangeSequence>,
        snapshot: ClientScopedSnapshotDto,
    },
    ResnapshotRequired {
        scope: ClientScope,
        latest_sequence: ClientChangeSequence,
    },
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ClientChangeBatchDto {
    pub schema_version: u32,
    pub changes: Vec<ClientChangeDto>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientPublicationWaitRequestDto {
    pub schema_version: u32,
    pub after_sequence: ClientChangeSequence,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Serialize)]
pub struct ClientProcessChangeSetDto {
    #[serde(default)]
    pub timeline_changes: Vec<pioneer_client::timeline::presentation::TimelineChangeSet>,
    pub sequence: ClientChangeSequence,
    pub predecessor: Option<ClientChangeSequence>,
    pub snapshots: Vec<ClientScopedSnapshotDto>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Serialize)]
pub struct ClientProcessChangeBatchDto {
    pub closed: bool,
    pub effects: Vec<ClientEffectPlan>,
    pub schema_version: u32,
    pub sequence: ClientChangeSequence,
    pub resnapshot: bool,
    pub changes: Vec<ClientProcessChangeSetDto>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ClientTransitionDto {
    pub schema_version: u32,
    pub sequence: pioneer_client::core::ClientTransitionSequence,
    pub outcome: ClientTransitionOutcome,
    pub effects: Vec<ClientEffectPlan>,
    /// Command receipt from Begin's own immutable publication, independent of delivery.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub composer_begin_plan: Option<pioneer_client::composer::store::ComposerOperationPlan>,
    /// Full composer publication from this EditText, with its own change sequence.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub composer_edit_snapshot: Option<ClientScopedSnapshotDto>,
}

pub fn validate_schema_version(schema_version: u32) -> Result<(), String> {
    if schema_version != CLIENT_BINDING_SCHEMA_VERSION {
        return Err(format!(
            "unsupported Client binding schema version: {schema_version}"
        ));
    }
    Ok(())
}

pub fn snapshot_dto(publication: ClientPublicationReference) -> ClientScopedSnapshotDto {
    let snapshot = publication.snapshot();
    let mut payload = snapshot.serialized_payload().as_ref().clone();
    if matches!(snapshot.scope(), ClientScope::Thread { .. }) {
        if let Some(fields) = payload.as_object_mut() {
            fields.remove("semantic");
        }
        if let Some(projection) = payload
            .get_mut("projection")
            .and_then(serde_json::Value::as_object_mut)
        {
            projection.remove("items");
            projection.remove("timeline");
        }
    }
    ClientScopedSnapshotDto {
        schema_version: CLIENT_BINDING_SCHEMA_VERSION,
        sequence: snapshot.sequence(),
        scope: snapshot.scope().clone(),
        revisions: snapshot.revisions(),
        payload,
    }
}

pub fn transition_dto(transition: ClientTransition) -> ClientTransitionDto {
    ClientTransitionDto {
        schema_version: CLIENT_BINDING_SCHEMA_VERSION,
        sequence: transition.sequence(),
        outcome: transition.outcome(),
        effects: transition.effects().to_vec(),
        composer_begin_plan: None,
        composer_edit_snapshot: None,
    }
}

// Capture only the command identity before dispatch takes ownership of the text.
pub enum IntentReceipt {
    Begin(String),
    EditText(String, DraftId),
    None,
}

impl From<&ClientIntent> for IntentReceipt {
    fn from(intent: &ClientIntent) -> Self {
        match intent {
            ClientIntent::Composer {
                intent: ComposerIntent::BeginOperation { thread_id, .. },
            } => Self::Begin(thread_id.clone()),
            ClientIntent::Composer {
                intent:
                    ComposerIntent::EditText {
                        thread_id,
                        draft_id,
                        ..
                    },
            } => Self::EditText(thread_id.clone(), *draft_id),
            _ => Self::None,
        }
    }
}

pub fn intent_transition_dto(
    receipt: impl Into<IntentReceipt>,
    transition: ClientTransition,
) -> ClientTransitionDto {
    let changes = transition.changes();
    let mut result = transition_dto(transition);
    match receipt.into() {
        IntentReceipt::Begin(thread_id) => {
            let scope = ClientScope::Composer { thread_id };
            result.composer_begin_plan = changes
                .publications()
                .iter()
                .find(|p| p.scope() == &scope)
                .and_then(|p| {
                    p.snapshot()
                        .payload::<ComposerPublication>()?
                        .operation()?
                        .plan
                        .clone()
                });
        }
        IntentReceipt::EditText(thread_id, draft_id) => {
            // Never split a multi-scope transition or read a later draft from Core.
            if result.outcome == ClientTransitionOutcome::Changed
                && let [publication] = changes.publications()
                && publication.scope() == &(ClientScope::Composer { thread_id })
                && publication
                    .snapshot()
                    .payload::<ComposerPublication>()
                    .is_some_and(|composer| composer.draft_id() == draft_id)
            {
                result.composer_edit_snapshot = Some(snapshot_dto(publication.clone()));
            }
        }
        IntentReceipt::None => {}
    }
    result
}

pub fn change_dto(event: ClientSubscriptionEvent) -> ClientChangeDto {
    match event {
        ClientSubscriptionEvent::Publication {
            sequence,
            predecessor,
            publication,
        } => ClientChangeDto::Publication {
            sequence,
            predecessor,
            snapshot: snapshot_dto(publication),
        },
        ClientSubscriptionEvent::ResnapshotRequired {
            scope,
            latest_sequence,
        } => ClientChangeDto::ResnapshotRequired {
            scope,
            latest_sequence,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_version_is_fail_closed() {
        assert!(validate_schema_version(CLIENT_BINDING_SCHEMA_VERSION).is_ok());
        assert!(validate_schema_version(CLIENT_BINDING_SCHEMA_VERSION + 1).is_err());
    }
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientTransportReserveRequestDto {
    pub schema_version: u32,
    pub exclusive: bool,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientTransportLeaseRequestDto {
    pub schema_version: u32,
    pub lease_id: u64,
}

/// Steady-state timeline delivery carries a header plus exact row changes.
pub fn publication_dto(
    publication: ClientPublicationReference,
    incremental: bool,
) -> ClientScopedSnapshotDto {
    if !incremental {
        return snapshot_dto(publication);
    }
    let snapshot = publication.snapshot();
    let payload = publication
        .typed::<pioneer_client::timeline::presentation::TimelineSnapshot>()
        .map(|snapshot| snapshot.payload().serialized_header())
        .unwrap_or_else(|| snapshot.serialized_payload().as_ref().clone());
    ClientScopedSnapshotDto {
        schema_version: CLIENT_BINDING_SCHEMA_VERSION,
        sequence: snapshot.sequence(),
        scope: snapshot.scope().clone(),
        revisions: snapshot.revisions(),
        payload,
    }
}

#[cfg(test)]
mod composer_receipt_tests {
    use super::*;
    use pioneer_client::composer::store::{ComposerIntent, ComposerOperationKind};

    #[test]
    fn edit_receipt_is_the_accepted_publication_even_if_a_later_edit_wins() {
        let core = pioneer_client::core::ClientCore::shared();
        let thread = "edit";
        core.composer_intent(ComposerIntent::Open {
            thread_id: thread.into(),
            defaults: Default::default(),
        });
        let draft_id = core.composer_snapshot(thread).unwrap().draft_id();
        let edit = |text: &str| ClientIntent::Composer {
            intent: ComposerIntent::EditText {
                thread_id: thread.into(),
                draft_id,
                text: text.into(),
            },
        };
        let first = edit("first");
        let accepted = core.dispatch(first.clone());
        let expected = snapshot_dto(
            core.snapshot(&ClientScope::Composer {
                thread_id: thread.into(),
            })
            .unwrap(),
        );
        let duplicate = intent_transition_dto(&first, core.dispatch(first.clone()));
        assert_eq!(duplicate.outcome, ClientTransitionOutcome::Noop);
        assert!(duplicate.composer_edit_snapshot.is_none());

        core.dispatch(edit("last 👋"));
        let receipt = intent_transition_dto(&first, accepted);
        assert_eq!(receipt.composer_edit_snapshot, Some(expected));
        assert!(receipt.composer_begin_plan.is_none());
        let send = ClientIntent::Composer {
            intent: ComposerIntent::BeginOperation {
                thread_id: thread.into(),
                draft_id,
                operation: ComposerOperationKind::Send,
            },
        };
        let result = intent_transition_dto(&send, core.dispatch(send.clone()));
        assert_eq!(result.composer_begin_plan.unwrap().draft.text, "last 👋");
        assert!(result.composer_edit_snapshot.is_none());
    }

    #[test]
    fn scoped_batch_skips_installed_edits_but_keeps_newer_changes_and_overflow() {
        let runtime = crate::ClientFfiRuntime::default();
        assert!(
            runtime
                .initialize("{}")
                .unwrap()
                .supports_change_batch_after_sequence
        );
        let scope = ClientScope::Composer {
            thread_id: "t".into(),
        };
        runtime.core.composer_intent(ComposerIntent::Open {
            thread_id: "t".into(),
            defaults: Default::default(),
        });
        let draft_id = runtime.core.composer_snapshot("t").unwrap().draft_id();
        runtime
            .client_scope_acquire(
                &serde_json::json!({
                    "schema_version": 1, "scope": scope
                })
                .to_string(),
            )
            .unwrap();
        let edit = |n: usize| {
            let request = serde_json::json!({
                "schema_version": 1,
                "intent": { "kind": "composer", "intent": {
                    "kind": "edit_text", "thread_id": "t", "draft_id": draft_id,
                    "text": n.to_string(),
                }}
            });
            let result = runtime
                .client_intent_dispatch(&request.to_string())
                .unwrap();
            let receipt = result.composer_edit_snapshot.unwrap();
            assert_eq!(receipt.scope, scope);
            assert_eq!(receipt.payload["draft"]["text"], n.to_string());
            receipt.sequence
        };
        let read = |after: ClientChangeSequence| {
            let request = serde_json::json!({
                "schema_version": 1, "scope": scope, "maximum_items": 1, "after_sequence": after
            });
            runtime
                .client_change_batch(&request.to_string())
                .unwrap()
                .changes
        };
        let ack = edit(1);
        let newer = edit(2);
        let changes = read(ack);
        let [
            ClientChangeDto::Publication {
                predecessor,
                sequence,
                ..
            },
        ] = changes.as_slice()
        else {
            panic!("expected the edit after the acknowledged sequence");
        };
        assert_eq!(*predecessor, Some(ack));
        assert_eq!(*sequence, newer);

        for n in 0..=crate::CLIENT_SUBSCRIPTION_CAPACITY {
            edit(n);
        }
        let overflow = read(newer);
        let [
            ClientChangeDto::ResnapshotRequired {
                latest_sequence, ..
            },
        ] = overflow.as_slice()
        else {
            panic!("a newer overflow must still request recovery");
        };
        assert!(*latest_sequence > newer);

        for n in 0..=crate::CLIENT_SUBSCRIPTION_CAPACITY {
            edit(n);
        }
        assert!(read(edit(999)).is_empty());
    }

    #[test]
    fn begin_receipt_uses_its_immutable_transition_even_after_replacement() {
        let core = pioneer_client::core::ClientCore::shared();
        core.composer_intent(ComposerIntent::Open {
            thread_id: "receipt".into(),
            defaults: Default::default(),
        });
        let draft_id = core.composer_snapshot("receipt").unwrap().draft_id();
        let edit = |text: &str| ComposerIntent::EditText {
            thread_id: "receipt".into(),
            draft_id,
            text: text.into(),
        };
        core.composer_intent(edit("captured payload"));
        let begin = ClientIntent::Composer {
            intent: ComposerIntent::BeginOperation {
                thread_id: "receipt".into(),
                draft_id,
                operation: ComposerOperationKind::Send,
            },
        };
        let accepted = core.dispatch(begin.clone());
        let captured = core
            .composer_snapshot("receipt")
            .unwrap()
            .operation()
            .unwrap()
            .plan
            .clone()
            .unwrap();
        assert_eq!(accepted.outcome(), ClientTransitionOutcome::Changed);
        assert_eq!(captured.draft.text, "captured payload");
        let duplicate = intent_transition_dto(&begin, core.dispatch(begin.clone()));
        assert_eq!(duplicate.outcome, ClientTransitionOutcome::Noop);
        assert!(duplicate.composer_begin_plan.is_none());
        let edit = ClientIntent::Composer {
            intent: edit("new payload"),
        };
        let edited = intent_transition_dto(&edit, core.dispatch(edit.clone()));
        assert!(edited.composer_begin_plan.is_none());
        let snapshot = edited.composer_edit_snapshot.unwrap();
        assert_eq!(snapshot.payload["draft"]["text"], "new payload");
        let operation = &snapshot.payload["operation"];
        assert_eq!(operation["status"]["kind"], "cancelled");
        assert!(operation["plan"].is_null());
        assert!(snapshot.payload["preparing_send"].is_null());
        let replacement = intent_transition_dto(&begin, core.dispatch(begin.clone()))
            .composer_begin_plan
            .unwrap();
        assert_ne!(captured.identity, replacement.identity);
        assert_eq!(replacement.draft.text, "new payload");
        core.shutdown();
        // Receipt serialization has no current snapshot read: teardown and a
        // newer operation cannot replace the accepted command's ownership.
        let receipt = intent_transition_dto(&begin, accepted);
        assert_eq!(receipt.composer_begin_plan.as_ref(), Some(&captured));
        assert_eq!(
            serde_json::to_value(receipt).unwrap()["composer_begin_plan"],
            serde_json::to_value(&captured).unwrap()
        );
    }
}
