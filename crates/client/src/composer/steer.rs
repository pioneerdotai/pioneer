//! Steering consumes a captured draft and active execution; shells publish only the intent.

use super::store::{
    ComposerIntent, ComposerOperationCompletion, ComposerOperationKind, ComposerOperationPlan,
    ComposerOperationStatus, ComposerPublication, DraftId,
};
use crate::core::{ClientCore, ClientTransition, ClientTransitionOutcome};
use std::sync::{Arc, mpsc};

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ComposerSteerTarget {
    pub workspace_id: String,
    pub runtime_id: Option<String>,
    pub turn_id: String,
}

struct SteerRequest {
    plan: ComposerOperationPlan,
    auth_ticket: (u64, Option<u64>),
}

#[derive(Default)]
pub(crate) struct ComposerSteerController {
    sender: Option<mpsc::SyncSender<SteerRequest>>,
    task: Option<std::thread::JoinHandle<()>>,
}
impl ComposerSteerController {
    pub(crate) fn stop(&mut self) {
        self.sender.take();
    }
}
impl Drop for ComposerSteerController {
    fn drop(&mut self) {
        self.stop();
        if let Some(task) = self.task.take() {
            if task.thread().id() != std::thread::current().id() {
                let _ = task.join();
            }
        }
    }
}

impl ClientCore {
    pub fn composer_steer_target(&self, thread_id: &str) -> Option<ComposerSteerTarget> {
        let capability =
            self.thread_capability_snapshot(super::store::composer_target_thread(thread_id))?;
        if capability.request != crate::threads::capabilities::ThreadCapabilityRequestState::Ready
            || !capability
                .snapshot
                .as_ref()?
                .thread
                .as_ref()?
                .capabilities
                .can_steer_agent_execution
        {
            return None;
        }
        let source = self.thread_snapshot(super::store::composer_target_thread(thread_id))?;
        let thread = source.coordinator();
        let turn_id = thread.conversation.in_flight_turn_id()?;
        let runtime_id = source
            .cli_binding()
            .map(|binding| binding.runtime_id.clone());
        // Task cards live in the turn's work range, including when the
        // conversation has been resumed without its historical tool items.
        let attached = source
            .semantic()
            .thread(super::store::composer_target_thread(thread_id))
            .and_then(|timeline| timeline.work_range(turn_id))
            .is_some_and(|range| {
                range.items_by_id.values().any(|row| {
                    matches!(&row.item, pioneer_protocol::TurnItem::Task { item }
                    if item.linked.is_some()
                        && item.attachment == pioneer_protocol::TaskAttachmentMode::Attached
                        && !item.status.is_terminal())
                })
            });
        if runtime_id.is_none() && !attached {
            return None;
        }
        // A child execution can bind its CLI to a Turn without owning the
        // conversation's persistent CLI session. Use its recorded provider,
        // never the mutable model selected for the next message.
        let runtime_id = runtime_id.or_else(|| {
            crate::providers::list::runtime_id_from_cli_runtime_provider_key(
                &thread.thread()?.model_provider,
            )
            .map(str::to_owned)
        });
        if let Some(id) = &runtime_id {
            let providers = self.provider_runtime_snapshot(&thread.workspace_id)?;
            if !providers.runtimes().iter().any(|row| {
                row.runtime().runtime_id == *id && row.runtime().capabilities.supports_steer
            }) {
                return None;
            }
        }
        Some(ComposerSteerTarget {
            workspace_id: thread.workspace_id.clone(),
            runtime_id,
            turn_id: turn_id.to_owned(),
        })
    }

    pub(super) fn submit_composer_steer(
        &self,
        thread_id: String,
        draft_id: DraftId,
    ) -> ClientTransition {
        let ticket = self.current_auth_ticket();
        let transition = self.composer_intent(ComposerIntent::BeginOperation {
            thread_id: thread_id.clone(),
            draft_id,
            operation: ComposerOperationKind::Steer,
        });
        if transition.outcome() != ClientTransitionOutcome::Changed {
            return transition;
        }
        let Some(plan) = transition
            .changes()
            .publications()
            .iter()
            .filter_map(|p| p.typed::<ComposerPublication>())
            .find(|p| p.payload().thread_id() == thread_id)
            .and_then(|p| p.payload().operation().and_then(|op| op.plan.clone()))
        else {
            return transition;
        };
        let claimed = self.composer_intent(ComposerIntent::PrepareOperation {
            identity: plan.identity.clone(),
        });
        if claimed.outcome() != ClientTransitionOutcome::Changed {
            return claimed;
        }
        let identity = plan.identity.clone();
        let queued = self
            .composer_steers
            .lock()
            .expect("composer steer controller poisoned")
            .sender
            .as_ref()
            .is_some_and(|sender| {
                sender
                    .try_send(SteerRequest {
                        plan,
                        auth_ticket: ticket,
                    })
                    .is_ok()
            });
        if !queued {
            return self.composer_intent(ComposerIntent::CompleteOperation {
                identity,
                completion: ComposerOperationCompletion::Failed {
                    message: "steer unavailable".into(),
                },
            });
        }
        claimed
    }

    fn composer_steer_is_current(&self, request: &SteerRequest) -> bool {
        !self.is_stopped()
            && self.current_auth_ticket() == request.auth_ticket
            && self.composer_steer_target(&request.plan.identity.thread_id)
                == request.plan.steer_target
            && request.plan.steer_target.is_some()
            && self
                .composer_snapshot(&request.plan.identity.thread_id)
                .is_some_and(|p| {
                    p.draft_id() == request.plan.identity.draft_id
                        && p.operation().is_some_and(|op| {
                            op.identity == request.plan.identity
                                && op.kind == ComposerOperationKind::Steer
                                && op.status == ComposerOperationStatus::Preparing
                        })
                })
    }

    fn finish_composer_steer(&self, request: &SteerRequest, result: Result<(), String>) {
        let completion = if !self.composer_steer_is_current(request) {
            ComposerOperationCompletion::Cancelled
        } else {
            match result {
                Ok(()) => ComposerOperationCompletion::Sent,
                Err(message) => ComposerOperationCompletion::Failed { message },
            }
        };
        self.complete_composer_operation(request.plan.identity.clone(), completion);
    }

    pub(crate) fn start_composer_steer_controller(self: &Arc<Self>) {
        let (sender, receiver) = mpsc::sync_channel::<SteerRequest>(64);
        let weak = Arc::downgrade(self);
        let task = std::thread::Builder::new()
            .name("client-composer-steer".into())
            .spawn(move || {
                while let Ok(request) = receiver.recv() {
                    let Some(core) = weak.upgrade() else {
                        return;
                    };
                    if !core.composer_steer_is_current(&request) {
                        core.finish_composer_steer(&request, Ok(()));
                        continue;
                    }
                    let sender = core.transport_runtime().ws_command_sender();
                    drop(core);
                    let target = request.plan.steer_target.as_ref().unwrap();
                    let result = if let Some(runtime_id) = &target.runtime_id {
                        let params = crate::turns::steer::plan_cli_runtime_turn_steer(
                            &target.workspace_id,
                            runtime_id,
                            request.plan.identity.target_thread_id(),
                            &target.turn_id,
                            &request.plan.draft.text,
                        );
                        params
                            .ok_or_else(|| "invalid steer request".to_owned())
                            .and_then(|params| {
                                sender
                                    .cli_runtime_turn_steer(params)
                                    .map(|_| ())
                                    .map_err(|error| error.to_string())
                            })
                    } else {
                        sender
                            .turn_steer(pioneer_protocol::TurnSteerParams {
                                workspace_id: target.workspace_id.clone(),
                                turn_id: target.turn_id.clone(),
                                thread_id: request.plan.identity.target_thread_id().to_owned(),
                                message: request.plan.draft.text.clone(),
                            })
                            .map_err(|error| error.to_string())
                            .and_then(|accepted| {
                                accepted
                                    .then_some(())
                                    .ok_or_else(|| "clarification was not accepted".to_owned())
                            })
                    };
                    let Some(core) = weak.upgrade() else {
                        return;
                    };
                    core.finish_composer_steer(&request, result);
                }
            })
            .expect("composer steer worker could not start");
        let mut owner = self
            .composer_steers
            .lock()
            .expect("composer steer controller poisoned");
        owner.sender = Some(sender);
        owner.task = Some(task);
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    use super::{Arc, ClientCore};
    use crate::core::ClientMutationAuthority;
    use crate::providers::runtime::ProviderRuntimeIntent;
    use pioneer_protocol::*;

    /// Give the direct and FFI tests independent clients with the same active
    /// CLI turn. Complete the runtime read before any composer intent.
    pub fn cli_steer_core(mode: ThreadMode) -> Arc<ClientCore> {
        let core = Arc::new(ClientCore::new());
        let resources = AuthorizationOperationalResourceProjection {
            fingerprint: "runtime-policy".into(),
            cli_runtimes: AuthorizationResourceSelector {
                all: false,
                ids: vec!["runtime".into()],
            },
            ..Default::default()
        };
        let capabilities = AuthorizationCapabilitySnapshot {
            schema_version: AUTHORIZATION_CAPABILITY_SNAPSHOT_SCHEMA_VERSION,
            authorization_revision: 1,
            principal_id: PrincipalId::new("P00000000000000000001").unwrap(),
            role_key: "member".into(),
            role: AuthorizationRolePresentation {
                key: "member".into(),
                display_name: "Synthetic".into(),
                description: String::new(),
                built_in: false,
            },
            global: Default::default(),
            workspace: Some(AuthorizationWorkspaceCapabilitySnapshot {
                workspace_id: "ws".into(),
                capabilities: AuthorizationWorkspaceCapabilities {
                    can_use_cli_runtimes: true,
                    ..Default::default()
                },
                operational_resources: resources.clone(),
                execution_draft_policy: AuthorizationExecutionDraftPolicyProjection {
                    fingerprint: "policy".into(),
                    resources,
                    permission_options: vec![],
                    can_attach_artifacts: false,
                    mcp_invocation_limits: Default::default(),
                },
            }),
            thread: Some(AuthorizationThreadCapabilitySnapshot {
                workspace_id: "ws".into(),
                thread_id: "a".into(),
                capabilities: AuthorizationThreadCapabilities {
                    can_steer_agent_execution: true,
                    ..Default::default()
                },
            }),
        };
        let (generation, connection) = core.current_auth_ticket();
        assert_eq!(
            core.accept_authorization_projection(generation, connection, capabilities.clone()),
            crate::authorization::AuthorizationProjectionAcceptance::Accepted
        );
        let thread: Thread = serde_json::from_value(serde_json::json!({
            "workspace_id":"ws", "id":"a", "name":null, "preview":"", "mode":mode,
            "model":"model", "model_provider":"provider", "created_at":1,"updated_at":1,
            "status":"Idle", "origin_kind":"user", "sidebar_visibility":"visible", "turns":[]
        }))
        .unwrap();
        core.upsert_thread(thread);
        core.set_thread_cli_binding(
            "a",
            Some(CLIRuntimeThreadBinding {
                workspace_id: "ws".into(),
                thread_id: "a".into(),
                runtime_id: "runtime".into(),
                runtime_kind: CLIAgentRuntimeKind::Codex,
                status: "ready".into(),
            }),
        );
        core.apply_thread_conversation_event(
            "ws",
            crate::conversation::events::ConversationEvent::TurnStarted {
                thread_id: "a".into(),
                turn: serde_json::from_value(serde_json::json!({
                    "id":"turn", "items":[], "status":"InProgress", "error":null, "permission_profile": default_turn_permission_profile_snapshot()
                }))
                .unwrap(),
            },
            None,
        );
        ClientMutationAuthority { _private: () }
            .accept_thread_capabilities_for_test(&core, capabilities);
        core.provider_runtime_intent(ProviderRuntimeIntent::Refresh {
            workspace_id: "ws".into(),
        });
        let request = core
            .provider_runtime_request_for_test("ws")
            .expect("runtime read");
        let runtime = serde_json::from_value(serde_json::json!({
            "runtime_id": "runtime", "kind": "codex", "display_name": "Codex",
            "enabled": true, "status": {"state": "ready"},
            "capabilities": RuntimeCapabilities {
                supports_threads: true,
                supports_steer: true,
                ..Default::default()
            }
        }))
        .unwrap();
        core.complete_provider_runtime_for_test(
            request,
            Ok(CLIRuntimeListResponse {
                revision: 1,
                runtimes: vec![runtime],
            }),
        );
        core
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::ClientScope;
    use pioneer_protocol::*;

    fn fixture() -> (Arc<ClientCore>, mpsc::Receiver<SteerRequest>) {
        let core = test_support::cli_steer_core(ThreadMode::Chat);
        core.composer_intent(ComposerIntent::Open {
            thread_id: "a".into(),
            defaults: Default::default(),
        });
        let input = core.composer_snapshot("a").unwrap();
        core.composer_intent(ComposerIntent::EditText {
            thread_id: "a".into(),
            draft_id: input.draft_id(),
            text: "  keep going  ".into(),
        });
        let (sender, receiver) = mpsc::sync_channel(1);
        core.composer_steers.lock().unwrap().sender = Some(sender);
        (core, receiver)
    }
    fn submit(core: &ClientCore, receiver: &mpsc::Receiver<SteerRequest>) -> SteerRequest {
        let input = core.composer_snapshot("a").unwrap();
        assert_eq!(
            core.composer_intent(ComposerIntent::SubmitSteer {
                thread_id: "a".into(),
                draft_id: input.draft_id()
            })
            .outcome(),
            ClientTransitionOutcome::Changed
        );
        receiver.try_recv().unwrap()
    }
    #[test]
    fn unsupported_or_removed_runtime_rejects_steering_without_losing_the_draft() {
        for removed in [false, true] {
            let (core, receiver) = fixture();
            let input = core.composer_snapshot("a").unwrap();
            assert!(core.composer_steer_target("a").is_some());
            let snapshot = core.provider_runtime_snapshot("ws").unwrap();
            let mut runtime = snapshot.runtimes()[0].runtime().clone();
            if !removed {
                runtime.capabilities.supports_steer = false;
            }
            core.observe_provider_runtime_notification(
                &GatewayNotification::CLIRuntimeStatusChanged(
                    CLIRuntimeStatusChangedNotification {
                        workspace_id: "ws".into(),
                        revision: 2,
                        runtime,
                        removed,
                    },
                ),
            );
            assert!(core.composer_steer_target("a").is_none());
            assert_eq!(
                core.composer_intent(ComposerIntent::SubmitSteer {
                    thread_id: "a".into(),
                    draft_id: input.draft_id(),
                })
                .outcome(),
                ClientTransitionOutcome::Rejected
            );
            assert!(receiver.try_recv().is_err());
            let after = core.composer_snapshot("a").unwrap();
            assert_eq!(after.draft().text, input.draft().text);
            assert!(after.operation().is_none());
        }
    }

    #[test]
    fn steering_captures_execution_and_only_matching_success_clears_draft() {
        let (core, receiver) = fixture();
        let request = submit(&core, &receiver);
        let target = request.plan.steer_target.as_ref().unwrap();
        assert_eq!(
            (&target.workspace_id, &target.runtime_id, &target.turn_id),
            (&"ws".into(), &Some("runtime".into()), &"turn".into())
        );
        assert_eq!(request.plan.draft.text, "  keep going  ");
        let pending = core.composer_snapshot("a").unwrap();
        core.composer_intent(ComposerIntent::SubmitSteer {
            thread_id: "a".into(),
            draft_id: pending.draft_id(),
        });
        assert!(receiver.try_recv().is_err());
        core.composer_intent(ComposerIntent::EditText {
            thread_id: "a".into(),
            draft_id: pending.draft_id(),
            text: pending.draft().text.clone(),
        });
        assert!(Arc::ptr_eq(&pending, &core.composer_snapshot("a").unwrap()));
        core.finish_composer_steer(&request, Ok(()));
        let complete = core.composer_snapshot("a").unwrap();
        assert!(complete.draft().text.is_empty());
        assert_ne!(complete.draft_id(), pending.draft_id());
        core.finish_composer_steer(&request, Err("duplicate".into()));
        assert!(Arc::ptr_eq(
            &complete,
            &core.composer_snapshot("a").unwrap()
        ));
    }
    #[test]
    fn changed_text_replacement_cancel_and_binding_drop_reject_late_success() {
        for scenario in 0..5 {
            let (core, receiver) = fixture();
            let binding = core.subscribe(
                ClientScope::Composer {
                    thread_id: "a".into(),
                },
                std::num::NonZeroUsize::new(8).unwrap(),
            );
            let request = submit(&core, &receiver);
            match scenario {
                0 => {
                    core.composer_intent(ComposerIntent::EditText {
                        thread_id: "a".into(),
                        draft_id: request.plan.identity.draft_id,
                        text: "new text".into(),
                    });
                }
                1 => {
                    core.composer_intent(ComposerIntent::Clear {
                        thread_id: "a".into(),
                        draft_id: request.plan.identity.draft_id,
                    });
                }
                2 => {
                    core.complete_composer_operation(
                        request.plan.identity.clone(),
                        ComposerOperationCompletion::Cancelled,
                    );
                }
                3 => drop(binding),
                _ => core.remove_thread_store("a"),
            }
            let before = core.composer_snapshot("a");
            core.finish_composer_steer(&request, Ok(()));
            match before {
                Some(before) => {
                    assert!(Arc::ptr_eq(&before, &core.composer_snapshot("a").unwrap()))
                }
                None => assert!(core.composer_snapshot("a").is_none()),
            }
        }
    }
    #[test]
    fn failed_request_preserves_text_and_full_queue_is_terminal_until_retry() {
        let (core, receiver) = fixture();
        let request = submit(&core, &receiver);
        core.finish_composer_steer(&request, Err("synthetic failure".into()));
        let failed = core.composer_snapshot("a").unwrap();
        assert_eq!(failed.draft().text, request.plan.draft.text);
        assert_eq!(
            failed.operation().unwrap().status,
            ComposerOperationStatus::Failed {
                message: "synthetic failure".into()
            }
        );
        core.composer_intent(ComposerIntent::SubmitSteer {
            thread_id: "a".into(),
            draft_id: failed.draft_id(),
        });
        let queued = core
            .composer_snapshot("a")
            .unwrap()
            .operation()
            .unwrap()
            .identity
            .clone();
        core.complete_composer_operation(queued, ComposerOperationCompletion::Cancelled);
        core.composer_intent(ComposerIntent::SubmitSteer {
            thread_id: "a".into(),
            draft_id: failed.draft_id(),
        });
        let unavailable = core.composer_snapshot("a").unwrap();
        assert!(matches!(
            unavailable.operation().unwrap().status,
            ComposerOperationStatus::Failed { .. }
        ));
        let queued = receiver.try_recv().unwrap();
        core.finish_composer_steer(&queued, Ok(()));
        assert!(Arc::ptr_eq(
            &unavailable,
            &core.composer_snapshot("a").unwrap()
        ));
    }
    #[test]
    fn lost_execution_permission_and_wrong_auth_cannot_commit() {
        for lose_permission in [false, true] {
            let (core, receiver) = fixture();
            let mut request = submit(&core, &receiver);
            if lose_permission {
                core.invalidate_thread_capabilities(Some("a"));
            } else {
                request.auth_ticket.0 += 1;
            }
            core.finish_composer_steer(&request, Ok(()));
            let input = core.composer_snapshot("a").unwrap();
            assert_eq!(input.draft().text, request.plan.draft.text);
            assert_eq!(
                input.operation().unwrap().status,
                ComposerOperationStatus::Cancelled
            );
        }
    }
}
