//! Passive startup inspection of the same inputs used by the displayed composer.
use super::*;
use pioneer_client::{
    composer::{
        catalog::ComposerCatalogRequestState,
        turn_prepare::{ComposerSubmissionPrerequisites, composer_submission_prerequisites_met},
    },
    core::ClientScope,
    timeline::types::ThreadMode,
};
use pioneer_observability::DesktopStartupOutcome;
use std::sync::Arc;

impl ComposerView {
    pub(crate) fn observe_opening_inputs(&self) {
        use pioneer_client::threads::opening::ComposerReadiness;
        let Some(evidence) = self.client.opening_evidence(&self.thread_id) else {
            return;
        };
        let Some(navigation) = self.thread_bindings.publication(&ClientScope::Navigation) else {
            return;
        };
        if navigation.revisions().scoped().get() != evidence.navigation_revision {
            return;
        }
        let (Some(input), Some(identity)) = (&self.composer_input, &self.identity_input) else {
            return;
        };
        let Some(session) = self.thread_bindings.publication(&ClientScope::Session)
            .and_then(|publication| publication.typed::<pioneer_client::gateway::session_controller::GatewaySessionPublication>())
            .map(|publication| publication.payload()) else { return; };
        if !Arc::ptr_eq(&session, &self.client.gateway_session()) {
            return;
        }
        if self.composer_editor_draft != Some(input.draft_id()) {
            return;
        }
        let state = if identity.current_auth.is_none() {
            ComposerReadiness::AuthRequired
        } else if !desktop_composer_transport_ready(self.connection_state) {
            return;
        } else if !self.composer_scoped_write_allowed() {
            ComposerReadiness::ReadOnly
        } else if input.domain().mode_policy().shows_permissions
            && !input.selected_permission_mode_allowed()
        {
            ComposerReadiness::SetupRequired
        } else {
            match self.startup_outcome() {
                Some(DesktopStartupOutcome::Ready) => {
                    if self.message_mutation_pending()
                        || input
                            .operation()
                            .is_some_and(|operation| operation.pending())
                        || (input.domain().mode_policy().uses_model
                            && self
                                .active_thread_conversation()
                                .is_some_and(|conversation| !conversation.can_submit_message()))
                    {
                        ComposerReadiness::Busy
                    } else if input
                        .voice_readiness()
                        .and_then(|voice| voice.response.as_ref())
                        .is_some_and(|voice| {
                            voice.status == pioneer_client::voice::VoiceStatus::Disabled
                        })
                    {
                        ComposerReadiness::VoiceDisabled
                    } else {
                        ComposerReadiness::Ready
                    }
                }
                Some(DesktopStartupOutcome::SetupRequired) => ComposerReadiness::SetupRequired,
                Some(DesktopStartupOutcome::Degraded) => ComposerReadiness::Degraded,
                _ => return,
            }
        };
        evidence.ticket.correlation().run(|| {
            self.client.observe_opening_native(
                &self.thread_id,
                &evidence.ticket,
                input,
                identity,
                self.thread_capability_input.as_ref(),
                &session,
                state,
            );
        });
    }
    pub(crate) fn startup_outcome(&self) -> Option<DesktopStartupOutcome> {
        // Core publication precedes asynchronous application in the native view.
        // Inspect only committed inputs, and never synchronize or request work here.
        let navigation = self.client.navigation_snapshot();
        if navigation.active_thread_id() != Some(self.thread_id.as_str())
            || navigation.workspace_id() != self.active_workspace_id().as_deref()
        {
            return None;
        }
        let current = self.client.composer_snapshot(&self.composer_key)?;
        if self
            .composer_input
            .as_ref()
            .is_none_or(|p| !p.has_same_submission_prerequisites(&current))
        {
            return None;
        }
        let identity = self.client.snapshot(&ClientScope::Administration { workspace_id: None })?
            .typed::<pioneer_client::gateway::identity_authorization::IdentityAuthorizationPublication>()?.payload();
        if self
            .identity_input
            .as_ref()
            .is_none_or(|p| !Arc::ptr_eq(p, &identity))
        {
            return None;
        }
        let capabilities = self.client.thread_capability_snapshot(&self.thread_id);
        if match (&self.thread_capability_input, &capabilities) {
            (Some(applied), Some(current)) => !Arc::ptr_eq(applied, current),
            (None, None) => false,
            _ => true,
        } {
            return None;
        }
        if !desktop_composer_transport_ready(self.connection_state) {
            return None;
        }
        if !self.composer_scoped_write_allowed() {
            return Some(DesktopStartupOutcome::Degraded);
        }
        let policy = capabilities
            .as_ref()
            .and_then(|p| p.snapshot.clone())
            .or_else(|| {
                identity
                    .capabilities
                    .snapshot(navigation.workspace_id(), None)
            })?
            .workspace?;
        if Some(policy.workspace_id.as_str()) != navigation.workspace_id() {
            return None;
        }
        if current.authorization_fingerprint()
            != Some(policy.execution_draft_policy.fingerprint.as_str())
        {
            // Send reconciles against this policy before accepting an operation.
            // Wait for the existing owner to publish that reconciliation.
            return None;
        }
        let mode = current.domain().mode_policy().mode;
        if mode == ThreadMode::Chat && self.ask_runtime_unavailable() {
            return Some(DesktopStartupOutcome::SetupRequired);
        }
        if mode != ThreadMode::Message && current.targets.saved.is_some() {
            if current.targets.loading {
                return None;
            }
            if !current.model_ready_for_submission() {
                return Some(DesktopStartupOutcome::SetupRequired);
            }
        } else if mode != ThreadMode::Message {
            if !current.selected_provider_ready()
                && !self
                    .principal_presentation_capabilities()
                    .can_use_cli_runtimes
            {
                return Some(DesktopStartupOutcome::Degraded);
            }
            let workspace = navigation.workspace_id()?;
            let discovery = self
                .client
                .provider_runtime_snapshot(workspace)
                .filter(|p| p.workspace_id() == workspace);
            // A ready list is not proof that the selected runtime has finished
            // preparing. Read the current owner's matching row without demand.
            if !current.selected_provider_ready()
                && current.runtime_selection().is_some_and(|p| p.request.state == ComposerCatalogRequestState::Ready)
                && discovery.as_ref().is_none_or(|p| p.workspace_id() != workspace
                    || *p.request() != pioneer_client::providers::runtime::ProviderRuntimeRequestState::Ready)
            {
                return None;
            }
            let selected = current.domain().selected_provider.as_deref().and_then(
                pioneer_client::providers::list::runtime_id_from_cli_runtime_provider_key,
            );
            let row = discovery.as_ref().and_then(|p| {
                p.runtimes()
                    .iter()
                    .find(|row| Some(row.runtime().runtime_id.as_str()) == selected)
            });
            // Initializing can precede capability discovery. Capabilities are
            // required only by the existing ready/Send gate, not by this wait.
            let status = row
                .filter(|row| row.runtime().enabled)
                .map(|row| &row.runtime().status);
            let row_ready = row.is_some_and(|row| {
                pioneer_client::providers::list::provider_ready_for_model_selector(
                    current.domain().selected_provider.as_deref(),
                    std::slice::from_ref(row.runtime()),
                )
            });
            if selected.is_some()
                && (discovery.is_none() || current.selected_provider_ready() != row_ready)
            {
                // The owner row and composer projection must describe the same
                // selection. Await their existing publications while they differ.
                return None;
            }
            match model_selection_outcome(&current, workspace, status) {
                Some(DesktopStartupOutcome::Ready) => {}
                Some(DesktopStartupOutcome::SetupRequired)
                    if self.composer_model_selection_pending() =>
                {
                    return None;
                }
                other => return other,
            }
        }
        composer_submission_prerequisites_met(ComposerSubmissionPrerequisites {
            gateway_connected: desktop_composer_transport_ready(self.connection_state)
                && self.composer_scoped_write_allowed(),
            has_active_thread: self.current_active_thread_id().is_some(),
            selected_mode: mode,
            has_complete_model_selection: self.has_complete_composer_model_selection(),
        })
        .then_some(DesktopStartupOutcome::Ready)
    }
}

fn model_selection_outcome(
    current: &pioneer_client::composer::store::ComposerPublication,
    workspace: &str,
    selected_runtime_status: Option<&pioneer_client::providers::types::RuntimeStatus>,
) -> Option<DesktopStartupOutcome> {
    if !current.domain().mode_policy().uses_model {
        return Some(DesktopStartupOutcome::Ready);
    }
    if !pioneer_client::composer::model_selection::has_complete_composer_model_selection(
        current.domain().selected_provider.as_deref(),
        current.domain().selected_model.as_deref(),
    ) {
        return Some(DesktopStartupOutcome::SetupRequired);
    }
    let selected_cli = current
        .domain()
        .selected_provider
        .as_deref()
        .and_then(pioneer_client::providers::list::runtime_id_from_cli_runtime_provider_key)
        .is_some();
    if selected_cli
        && current.runtime_selection().is_none_or(|p| {
            p.workspace_id != workspace
                || p.identity.draft_id != current.draft_id()
                || p.selected_provider != current.domain().selected_provider
        })
    {
        return None;
    }
    if current.model_ready_for_submission() {
        return Some(DesktopStartupOutcome::Ready);
    }
    if current.has_complete_model_selection() {
        use pioneer_client::composer::model_display::ComposerModelDisplayRequestState as State;
        return match current.selected_model_request() {
            Some(State::Failed { .. } | State::Cancelled) => Some(DesktopStartupOutcome::Degraded),
            _ => None,
        };
    }
    match current
        .runtime_selection()
        .filter(|p| {
            p.identity.draft_id == current.draft_id()
                && p.selected_provider == current.domain().selected_provider
                && p.workspace_id == workspace
        })
        .map(|p| &p.request.state)
    {
        None | Some(ComposerCatalogRequestState::Idle | ComposerCatalogRequestState::Loading) => {
            None
        }
        Some(ComposerCatalogRequestState::Ready) => {
            if matches!(
                selected_runtime_status,
                Some(pioneer_client::providers::types::RuntimeStatus::Initializing)
            ) {
                None
            } else {
                Some(DesktopStartupOutcome::SetupRequired)
            }
        }
        Some(
            ComposerCatalogRequestState::Failed { .. } | ComposerCatalogRequestState::Cancelled,
        ) => Some(DesktopStartupOutcome::Degraded),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_client::{
        composer::{
            state_machine::ComposerDomainState,
            store::{ComposerIntent, ComposerPublication},
        },
        core::ClientCore,
    };
    use serde_json::json;

    fn publication(
        mode: ThreadMode,
        runtime: Option<ComposerCatalogRequestState>,
        ready: bool,
    ) -> ComposerPublication {
        let core = ClientCore::new();
        core.composer_intent(ComposerIntent::Open {
            thread_id: "thread".into(),
            defaults: ComposerDomainState {
                selected_mode: mode,
                mode_manually_selected: true,
                ..Default::default()
            },
        });
        let current = core.composer_snapshot("thread").unwrap();
        let mut value = serde_json::to_value(&*current).unwrap();
        value["draft"]["domain"]["selected_provider"] = json!("cli_runtime:codex");
        value["draft"]["domain"]["selected_model"] = json!("model");
        value["selected_provider_ready"] = json!(ready);
        if ready {
            value["model_display"] = json!({
                "identity":{"thread_id":"thread","draft_id":current.draft_id(),"generation":1},
                "key":{"workspace_id":"workspace","provider":"cli_runtime:codex","model":"model"},
                "reasoning_effort":null,"request":{"kind":"ready"},"label":null,"reasoning_effort_label":null
            });
        }
        if let Some(state) = runtime {
            value["runtime_selection"] = json!({
                "identity": {"thread_id":"thread", "draft_id":current.draft_id(), "generation":1},
                "workspace_id":"workspace", "request":{"generation":1,"state":state},
                "selected_provider":"cli_runtime:codex", "selected_provider_ready":ready,
                "active_runtime_supports_steer":null
            });
        }
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn agent_catalog_lookup_only_changes_the_picker_not_send_readiness() {
        use crate::composer::queries::selected_model_display;
        use pioneer_client::providers::presentation::ProviderModelDisplayState as Display;

        let mut value = serde_json::to_value(publication(ThreadMode::Agent, None, true)).unwrap();
        value["draft"]["domain"]["selected_provider"] = json!("openai");
        value["model_display"]["key"]["provider"] = json!("openai");
        for (request, label, expected) in [
            (json!({"kind":"loading"}), None, Display::Loading),
            (
                json!({"kind":"ready"}),
                Some("Model Name"),
                Display::Label("Model Name".into()),
            ),
            (
                json!({"kind":"ready"}),
                None,
                Display::Label("model".into()),
            ),
            (
                json!({"kind":"failed","message":"unavailable"}),
                None,
                Display::Label("model".into()),
            ),
            (
                json!({"kind":"cancelled"}),
                None,
                Display::Label("model".into()),
            ),
        ] {
            value["model_display"]["request"] = request;
            value["model_display"]["label"] = json!(label);
            let current: ComposerPublication = serde_json::from_value(value.clone()).unwrap();
            assert!(current.model_ready_for_submission());
            assert_eq!(
                model_selection_outcome(&current, "workspace", None),
                Some(DesktopStartupOutcome::Ready)
            );
            assert_eq!(selected_model_display(&current), Some(expected));
        }
    }

    #[test]
    fn selected_runtime_wait_failure_and_unavailable_are_distinct() {
        for mode in [ThreadMode::Chat, ThreadMode::Agent] {
            for state in [
                None,
                Some(ComposerCatalogRequestState::Idle),
                Some(ComposerCatalogRequestState::Loading),
            ] {
                assert_eq!(
                    model_selection_outcome(&publication(mode, state, false), "workspace", None),
                    None
                );
            }
            assert_eq!(
                model_selection_outcome(
                    &publication(
                        mode,
                        Some(ComposerCatalogRequestState::Failed {
                            message: "synthetic".into()
                        }),
                        false
                    ),
                    "workspace",
                    None
                ),
                Some(DesktopStartupOutcome::Degraded)
            );
            assert_eq!(
                model_selection_outcome(
                    &publication(mode, Some(ComposerCatalogRequestState::Ready), false),
                    "workspace",
                    None
                ),
                Some(DesktopStartupOutcome::SetupRequired)
            );
            assert_eq!(
                model_selection_outcome(
                    &publication(mode, Some(ComposerCatalogRequestState::Ready), true),
                    "workspace",
                    None
                ),
                Some(DesktopStartupOutcome::Ready)
            );
        }
    }

    #[test]
    fn a_background_probe_does_not_block_a_confirmed_selection() {
        for state in [
            ComposerCatalogRequestState::Loading,
            ComposerCatalogRequestState::Failed {
                message: "probe failed".into(),
            },
        ] {
            let current = publication(ThreadMode::Agent, Some(state), true);
            assert!(current.model_ready_for_submission());
            assert_eq!(
                model_selection_outcome(
                    &current,
                    "workspace",
                    Some(&pioneer_client::providers::types::RuntimeStatus::Initializing)
                ),
                Some(DesktopStartupOutcome::Ready)
            );
        }
    }

    #[test]
    fn message_needs_neither_selection_nor_runtime_and_empty_text_is_ready() {
        let mut value =
            serde_json::to_value(publication(ThreadMode::Message, None, false)).unwrap();
        value["draft"]["domain"]["selected_provider"] = json!(null);
        value["draft"]["domain"]["selected_model"] = json!(null);
        let message: ComposerPublication = serde_json::from_value(value).unwrap();
        assert!(message.draft().text.is_empty());
        assert_eq!(
            model_selection_outcome(&message, "workspace", None),
            Some(DesktopStartupOutcome::Ready)
        );
    }

    #[test]
    fn answering_a_workflow_ignores_the_saved_agent_model() {
        let agent = publication(ThreadMode::Agent, None, false);
        let mut value = serde_json::to_value(&agent).unwrap();
        value["draft"]["domain"]["reply_target"] = json!({
            "turn_id": "turn", "workflow_request_id": "request", "workflow_message_version": 1
        });
        let answer: ComposerPublication = serde_json::from_value(value).unwrap();
        assert_eq!(answer.domain().selected_mode, ThreadMode::Agent);
        assert!(!agent.has_same_submission_prerequisites(&answer));
        assert!(answer.model_ready_for_submission());
        assert_eq!(
            model_selection_outcome(&answer, "workspace", None),
            Some(DesktopStartupOutcome::Ready)
        );
    }

    #[test]
    fn input_and_labels_are_independent_of_selected_model_readiness() {
        let ready = publication(
            ThreadMode::Agent,
            Some(ComposerCatalogRequestState::Ready),
            true,
        );
        let mut value = serde_json::to_value(&ready).unwrap();
        value["revision"] = json!(ready.revision() + 1);
        value["model_display"] = json!({
            "identity": {"thread_id":"thread", "draft_id":ready.draft_id(), "generation":2},
            "key":{"workspace_id":"workspace", "provider":"cli_runtime:codex", "model":"model"},
            "reasoning_effort":null, "request":{"kind":"loading"}, "label":null, "reasoning_effort_label":null
        });
        value["draft"]["text"] = json!("user has already started working");
        let pending: ComposerPublication = serde_json::from_value(value.clone()).unwrap();
        assert!(!ready.has_same_submission_prerequisites(&pending));
        assert!(!pending.model_ready_for_submission());
        assert_eq!(model_selection_outcome(&pending, "workspace", None), None);
        value["model_display"]["request"] = json!({"kind":"ready"});
        value["model_display"]["label"] = json!("updated name");
        let content: ComposerPublication = serde_json::from_value(value.clone()).unwrap();
        assert!(ready.has_same_submission_prerequisites(&content));
        value["draft"]["domain"]["selected_model"] = json!("other-model");
        let other: ComposerPublication = serde_json::from_value(value).unwrap();
        assert!(!ready.has_same_submission_prerequisites(&other));
    }

    #[test]
    fn missing_model_is_setup_required_without_waiting_for_runtime() {
        let mut value = serde_json::to_value(publication(ThreadMode::Agent, None, false)).unwrap();
        value["draft"]["domain"]["selected_model"] = json!(null);
        let unconfigured: ComposerPublication = serde_json::from_value(value).unwrap();
        assert_eq!(
            model_selection_outcome(&unconfigured, "workspace", None),
            Some(DesktopStartupOutcome::SetupRequired)
        );
    }

    #[test]
    fn runtime_from_an_old_workspace_cannot_complete_preparation() {
        for ready in [false, true] {
            let selected = publication(
                ThreadMode::Agent,
                Some(ComposerCatalogRequestState::Ready),
                ready,
            );
            assert_eq!(model_selection_outcome(&selected, "other", None), None);
        }
    }
}
