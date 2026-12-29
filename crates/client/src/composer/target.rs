//! A draft-local execution destination. No transport, active workspace, or
//! provider preference is changed by browsing or saving a destination.
use super::{
    model_selection::ModelSelectorSelection,
    state_machine::ComposerDomainState,
    store::{DraftId, composer_target_thread},
};
use crate::core::{ClientCore, ClientTransition};
use pioneer_protocol::{
    AgentIdentityId, constants::methods, gateway_links::Space, linked_tasks::*,
};

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TargetAction {
    Refresh,
    Open,
    Gateway { gateway_id: Option<String> },
    Workspace { publication_id: String },
    Save,
    Cancel,
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct Destination {
    pub target: LinkedTaskTarget,
    pub identity: AgentIdentityId,
    pub provider: String,
    pub model: String,
    pub label: String,
    pub effort: Option<String>,
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct SavedTarget {
    pub gateway_name: String,
    pub workspace_name: String,
    pub pair: LinkedTaskTarget,
    pub executors: Vec<ComposerExecutor>,
    pub destination: Option<Destination>,
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct TargetState {
    pub active_name: String,
    pub active_address: String,
    pub active_workspace: String,
    pub gateways: Vec<ComposerGateway>,
    pub saved: Option<SavedTarget>,
    pub editing: bool,
    pub gateway: Option<String>,
    pub workspace: Option<String>,
    pub spaces: Vec<Space>,
    pub executors: Vec<ComposerExecutor>,
    pub loading: bool,
    pub failed: bool,
    pub generation: u64,
    #[serde(skip)]
    pub(super) discovery_ticket: Option<(u64, Option<u64>)>,
}
pub(super) fn provider_label(e: &ComposerExecutor) -> String {
    match e.executor.backend {
        pioneer_protocol::AgentToolBackendKind::Api => e.executor.provider_id.clone(),
        _ => e.name.clone(),
    }
}
pub(super) fn provider_key(e: &ComposerExecutor) -> String {
    format!("{}/{}", e.identity, e.executor.provider_id)
}
impl TargetState {
    pub fn can_save(&self) -> bool {
        self.editing
            && !self.loading
            && !self.failed
            && (self.gateway.is_none() || (self.workspace.is_some() && !self.executors.is_empty()))
    }
    pub(super) fn reset(&mut self) {
        *self = Self {
            active_name: std::mem::take(&mut self.active_name),
            active_address: std::mem::take(&mut self.active_address),
            active_workspace: std::mem::take(&mut self.active_workspace),
            gateways: std::mem::take(&mut self.gateways),
            generation: self.generation.wrapping_add(1),
            ..Default::default()
        };
    }
    pub(super) fn invalidate(&mut self) {
        self.gateways.clear();
        self.cancel();
        if let Some(saved) = &mut self.saved {
            saved.executors.clear();
            saved.destination = None;
        }
    }
    fn cancel(&mut self) {
        let saved = self.saved.take();
        self.reset();
        self.saved = saved;
    }
    pub(super) fn published_support(
        &self,
    ) -> Option<super::capabilities::ComposerCapabilityTarget> {
        use super::capabilities::{
            ComposerCapabilityPolicy as Policy, ComposerCapabilityTarget as Target,
        };
        let saved = self.saved.as_ref()?;
        let Some(dest) = &saved.destination else {
            return Some(Target::cli(Policy::unsupported_cli()));
        };
        if !dest.provider.starts_with("cli_runtime:") {
            return Some(Target::native());
        }
        let flags = saved
            .executors
            .iter()
            .find(|e| e.identity == dest.identity && e.executor.provider_id == dest.provider)
            .and_then(|e| e.runtime_tools);
        Some(Target::cli(
            flags.map_or_else(Policy::unsupported_cli, |p| Policy::cli(p.skills, p.mcp)),
        ))
    }
    pub fn resources_supported(&self) -> bool {
        self.saved.as_ref().is_none_or(|s| {
            s.destination.is_some()
                && self
                    .gateways
                    .iter()
                    .any(|g| g.machine.id == s.pair.gateway_id && g.supported && g.resources)
        })
    }
    pub fn selection_supported(&self, d: &ComposerDomainState) -> bool {
        use super::capabilities::{
            ComposerCapabilityKind, composer_capability_is_eligible_for_target,
        };
        let Some(target) = self.published_support() else {
            return true;
        };
        let policy = target.policy();
        (policy.supports_skills || d.skill_selections.is_empty())
            && d.capabilities.iter().all(|cap| match &cap.kind {
                ComposerCapabilityKind::Plugin { .. } => {
                    policy.supports_skills && policy.supports_mcp_tools
                }
                _ => composer_capability_is_eligible_for_target(cap, target),
            })
    }
    pub fn ready(&self, d: &ComposerDomainState) -> bool {
        !self.loading
            && !self.failed
            && self
                .saved
                .as_ref()
                .and_then(|s| s.destination.as_ref())
                .is_some()
            && d.selected_mode.uses_text_model()
            && d.attachments.is_empty()
            && ((d.capabilities.is_empty() && d.skill_selections.is_empty())
                || (self.resources_supported()
                    && self.selection_supported(d)
                    && d.selected_mode == pioneer_protocol::ThreadMode::Agent))
            && d.selected_mentions.is_empty()
            && !d.has_workflow_target()
    }
    pub(super) fn apply_model(&mut self, selection: ModelSelectorSelection) -> bool {
        let Some(saved) = &mut self.saved else {
            return false;
        };
        let Some(executor) = saved
            .executors
            .iter()
            .find(|e| Some(provider_key(e)) == selection.provider)
        else {
            return false;
        };
        let Some(model) = executor
            .executor
            .models
            .iter()
            .find(|m| Some(&m.id) == selection.model.as_ref())
        else {
            return false;
        };
        saved.destination = Some(Destination {
            target: saved.pair.clone(),
            identity: executor.identity.clone(),
            provider: executor.executor.provider_id.clone(),
            model: model.id.clone(),
            label: model.display_name.clone(),
            effort: selection.selected_reasoning_effort,
        });
        true
    }
    fn save(&mut self, d: &ComposerDomainState) -> bool {
        if !self.can_save() {
            return false;
        }
        if let Some(id) = &self.gateway {
            let Some(gateway) = self
                .gateways
                .iter()
                .find(|g| g.machine.id == *id && g.supported)
            else {
                return false;
            };
            let Some(space) = self
                .spaces
                .iter()
                .find(|s| Some(&s.id) == self.workspace.as_ref())
            else {
                return false;
            };
            let pair = LinkedTaskTarget {
                gateway_id: id.clone(),
                publication_id: space.id.clone(),
            };
            let previous = self
                .saved
                .as_ref()
                .filter(|s| s.pair == pair)
                .and_then(|s| s.destination.as_ref());
            let provider = previous
                .map(|v| &v.provider)
                .or(d.selected_provider.as_ref());
            let model = previous.map(|v| &v.model).or(d.selected_model.as_ref());
            let effort = previous
                .map(|v| &v.effort)
                .unwrap_or(&d.selected_reasoning_effort);
            let mut matches = self
                .executors
                .iter()
                .filter(|e| {
                    Some(&e.executor.provider_id) == provider
                        && previous.is_none_or(|v| v.identity == e.identity)
                })
                .flat_map(|e| e.executor.models.iter().map(move |m| (e, m)))
                .filter(|(_, m)| {
                    Some(&m.id) == model
                        && effort.as_ref().is_none_or(|effort| {
                            m.reasoning
                                .as_ref()
                                .is_some_and(|r| r.effort_options.contains(effort))
                        })
                });
            let destination = matches
                .next()
                .filter(|_| matches.next().is_none())
                .map(|(e, m)| Destination {
                    target: pair.clone(),
                    identity: e.identity.clone(),
                    provider: e.executor.provider_id.clone(),
                    model: m.id.clone(),
                    label: m.display_name.clone(),
                    effort: effort.clone(),
                });
            self.saved = Some(SavedTarget {
                gateway_name: gateway.machine.name.clone(),
                workspace_name: space.name.clone(),
                pair,
                executors: std::mem::take(&mut self.executors),
                destination,
            });
        } else {
            self.saved = None;
        }
        self.cancel();
        true
    }
}
#[derive(Clone)]
pub(super) struct TargetWork {
    thread: String,
    draft: DraftId,
    generation: u64,
    auth: (u64, Option<u64>),
    params: ComposerTargetsParams,
}
impl ClientCore {
    pub(crate) fn refresh_composer_targets(&self, thread: Option<&str>) {
        // An explicit invalidation also expires the lookup for covered drafts.
        // They will revalidate on activation without starting a background RPC now.
        {
            let mut store = self.composer_store.lock().expect("composer store poisoned");
            for (key, draft) in &mut store.drafts {
                if !draft.targets.editing
                    && draft.targets.discovery_ticket.is_some()
                    && thread.is_none_or(|id| composer_target_thread(key) == id)
                {
                    std::sync::Arc::make_mut(draft).targets.discovery_ticket = None;
                }
            }
        }
        self.prepare_thread_targets(thread);
    }

    pub(crate) fn prepare_thread_targets(&self, thread: Option<&str>) {
        let active = {
            let store = self.composer_store.lock().expect("composer store poisoned");
            store
                .drafts
                .iter()
                .filter(|(key, d)| {
                    !store.suspended.contains(*key)
                        && !d.targets.editing
                        && thread.is_none_or(|id| composer_target_thread(key) == id)
                })
                .map(|(key, d)| (key.clone(), d.draft_id()))
                .collect::<Vec<_>>()
        };
        for (key, draft) in active {
            self.update_composer_target(&key, draft, None);
        }
    }

    pub(super) fn choose_composer_target(
        &self,
        thread: &str,
        draft: DraftId,
        action: TargetAction,
    ) -> ClientTransition {
        self.update_composer_target(thread, draft, Some(action))
    }

    pub(super) fn update_composer_target(
        &self,
        thread: &str,
        draft: DraftId,
        action: Option<TargetAction>,
    ) -> ClientTransition {
        // Activation and the subscription ACK race. Check the ticket under
        // the same lock that records it. A user retry always starts a lookup.
        let prepare = action.is_none();
        let action = action.unwrap_or(TargetAction::Refresh);
        // An unbound draft has no authenticated conversation to query.
        // The coordinator refreshes discovery when its scope becomes ready.
        if matches!(action, TargetAction::Refresh)
            && (self.active_gateway_endpoint().is_none()
                || self
                    .thread_coordinator_snapshot(composer_target_thread(thread))
                    .is_none())
        {
            return self.reject_intent();
        }
        let auth = self.current_auth_ticket();
        let endpoint = self.active_gateway_endpoint();
        let workspace = self
            .thread_coordinator_snapshot(composer_target_thread(thread))
            .and_then(|c| {
                self.workspace_catalog()
                    .workspaces()
                    .iter()
                    .find(|w| w.id == c.workspace_id)
                    .map(|w| w.name.clone())
            });
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        let Some(current) = store
            .drafts
            .get(thread)
            .filter(|p| p.draft_id() == draft)
            .cloned()
        else {
            return self.reject_intent();
        };
        if self.is_stopped()
            || store.suspended.contains(thread)
            || current.operation().is_some_and(|o| o.pending())
            || store.model_pickers.get(thread).is_some_and(|p| !p.closed)
        {
            return self.reject_intent();
        }
        let mut next = (*current).clone();
        let t = &mut next.targets;
        if let Some(endpoint) = endpoint {
            t.active_name = endpoint.name;
            t.active_address = endpoint.gateway_base_url.as_str().to_owned();
        }
        if let Some(name) = workspace {
            t.active_workspace = name;
        }
        let returning_to_local =
            matches!(action, TargetAction::Save) && t.gateway.is_none() && t.saved.is_some();
        let query = match action {
            TargetAction::Refresh if !t.editing => {
                // Local drafts need only the button label. Discovery starts
                // when the user opens the picker or has a saved destination.
                if t.saved.is_none()
                    || (prepare && t.discovery_ticket == Some(auth))
                    || !current.domain().mode_policy().uses_model
                    || current.domain().workflow_answer().is_some()
                {
                    if *t == current.targets {
                        return self.transition(
                            &crate::core::ClientMutationAuthority { _private: () },
                            vec![],
                            vec![],
                        );
                    }
                    return self.publish_composer_model_display(&mut store, next);
                }
                t.gateway = t.saved.as_ref().map(|s| s.pair.gateway_id.clone());
                t.workspace = t.saved.as_ref().map(|s| s.pair.publication_id.clone());
                true
            }
            TargetAction::Open => {
                t.cancel();
                t.editing = true;
                t.gateway = t.saved.as_ref().map(|s| s.pair.gateway_id.clone());
                t.workspace = t.saved.as_ref().map(|s| s.pair.publication_id.clone());
                true
            }
            TargetAction::Gateway { gateway_id } if t.editing => {
                if let Some(id) = &gateway_id
                    && !t
                        .gateways
                        .iter()
                        .any(|g| g.machine.id == *id && g.supported)
                {
                    return self.reject_intent();
                }
                t.gateway = gateway_id;
                t.workspace = None;
                t.spaces.clear();
                t.executors.clear();
                t.gateway.is_some()
            }
            TargetAction::Workspace { publication_id }
                if t.editing && t.spaces.iter().any(|s| s.id == publication_id) =>
            {
                t.workspace = Some(publication_id);
                t.executors.clear();
                true
            }
            TargetAction::Cancel => {
                t.cancel();
                // A cancelled picker may have interrupted verification of the
                // saved destination. Revalidate it before accepting a send.
                t.gateway = t.saved.as_ref().map(|s| s.pair.gateway_id.clone());
                t.workspace = t.saved.as_ref().map(|s| s.pair.publication_id.clone());
                t.saved.is_some()
            }
            TargetAction::Save
                if (t.gateway.is_none() || t.discovery_ticket == Some(auth))
                    && t.save(current.domain()) =>
            {
                false
            }
            _ => return self.reject_intent(),
        };
        t.generation = t.generation.wrapping_add(1);
        t.failed = false;
        t.loading = query;
        t.discovery_ticket = (query || t.saved.is_some()).then_some(auth);
        let work = TargetWork {
            thread: thread.into(),
            draft,
            generation: t.generation,
            auth,
            params: ComposerTargetsParams {
                resources: Default::default(),
                model_presentation: true,
                thread_id: composer_target_thread(thread).into(),
                gateway_id: t.gateway.clone(),
                publication_id: t.workspace.clone(),
            },
        };
        if t.saved.as_ref().map(|s| &s.pair) != current.targets.saved.as_ref().map(|s| &s.pair) {
            // Retire all request generations and the open picker under the same lock.
            // New requests use the global operation counter, including after A -> B -> A.
            next.resource_installations.clear();
            next.draft.domain.capabilities.clear();
            next.draft.domain.skill_selections.clear();
            self.publish_composer_catalog(
                &mut store,
                super::catalog::ComposerCatalogPublication::new(thread, draft),
            );
        }
        if let Some(support) = t.published_support() {
            next.draft.domain.capability_target = support
        } else if current.targets.saved.is_some() {
            next.draft.domain.capability_target =
                super::capabilities::composer_submission_target_for_provider(
                    next.draft.domain.selected_provider.as_deref(),
                );
        }
        if t.saved.is_some() && current.targets.saved.is_none() {
            store.runtimes.remove(thread);
            next.runtime_selection = None;
            next.model_display = None;
        }
        let transition = self.publish_composer_model_display(&mut store, next);
        drop(store);
        if returning_to_local {
            self.observe_composer_runtime(thread, None, false);
            self.observe_composer_model_display(thread, None);
        }
        if query && !self.enqueue_target(work.clone()) {
            self.finish_target(work, None)
        }
        transition
    }
    pub(super) fn load_target(&self, work: TargetWork) {
        if self.current_auth_ticket() != work.auth
            || self.composer_snapshot(&work.thread).is_none_or(|d| {
                d.draft_id() != work.draft
                    || d.targets.generation != work.generation
                    || d.targets.discovery_ticket != Some(work.auth)
            })
        {
            return;
        }
        let sender = self.transport_runtime().ws_command_sender();
        let result = sender.current_gateway_http_access().ok().and_then(|a| {
            crate::rpc::send_json_rpc_request_typed(
                &sender.requests_for_connection(a.generation),
                methods::COMPOSER_TARGETS,
                &work.params,
                std::time::Duration::from_secs(15),
            )
            .ok()
        });
        self.finish_target(work, result);
    }
    fn finish_target(&self, work: TargetWork, result: Option<ComposerTargets>) {
        if self.is_stopped() || self.current_auth_ticket() != work.auth {
            return;
        }
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        let Some(current) = store
            .drafts
            .get(&work.thread)
            .filter(|p| {
                p.draft_id() == work.draft
                    && p.targets.generation == work.generation
                    && p.targets.discovery_ticket == Some(work.auth)
                    && p.targets.loading
            })
            .cloned()
        else {
            return;
        };
        let mut next = (*current).clone();
        let t = &mut next.targets;
        t.loading = false;
        let mut follow = None;
        if let Some(data) = result {
            if !t.editing
                && let Some(saved) = &mut t.saved
            {
                let supported = data
                    .gateways
                    .iter()
                    .any(|g| g.machine.id == saved.pair.gateway_id && g.supported);
                saved.executors = if supported {
                    data.executors.clone()
                } else {
                    vec![]
                };
                saved.destination = saved.destination.take().filter(|destination| {
                    saved.executors.iter().any(|e| {
                        e.identity == destination.identity
                            && e.executor.provider_id == destination.provider
                            && e.executor.models.iter().any(|model| {
                                model.id == destination.model
                                    && destination.effort.as_ref().is_none_or(|effort| {
                                        model
                                            .reasoning
                                            .as_ref()
                                            .is_some_and(|r| r.effort_options.contains(effort))
                                    })
                            })
                    })
                });
            }
            t.gateways = data.gateways;
            t.spaces = data.workspaces;
            t.executors = data.executors;
            if t.gateway.is_some() && t.workspace.is_none() && t.spaces.len() == 1 {
                follow = Some(t.spaces[0].id.clone());
            }
            t.failed = t.workspace.is_some() && t.executors.is_empty();
        } else {
            t.failed = true;
        }
        self.publish_composer_model_display(&mut store, next);
        drop(store);
        if let Some(publication_id) = follow {
            self.choose_composer_target(
                &work.thread,
                work.draft,
                TargetAction::Workspace { publication_id },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_protocol::{
        AgentToolBackendKind, AgentToolExecutorModels, AgentToolModelOption,
        gateway_links::{Machine, Status},
    };

    fn editing() -> TargetState {
        TargetState {
            active_name: "source".into(),
            active_workspace: "source-workspace".into(),
            editing: true,
            gateways: vec![ComposerGateway {
                resources: Default::default(),
                machine: Machine {
                    id: "remote".into(),
                    name: "remote".into(),
                    os: "macOS".into(),
                },
                status: Status::Online,
                supported: true,
            }],
            gateway: Some("remote".into()),
            workspace: Some("publication".into()),
            spaces: vec![Space {
                id: "publication".into(),
                name: "published".into(),
            }],
            executors: vec![ComposerExecutor {
                runtime_tools: None,
                identity: AgentIdentityId::new("A0000000000000000000A").unwrap(),
                name: "agent".into(),
                executor: AgentToolExecutorModels {
                    provider_id: "api".into(),
                    display_name: "API".into(),
                    backend: AgentToolBackendKind::Api,
                    models: vec![AgentToolModelOption {
                        id: "model".into(),
                        display_name: "Model".into(),
                        description: Some("Provider description".into()),
                        reasoning: None,
                    }],
                    default_model_id: None,
                    unavailable_reason: None,
                },
            }],
            ..Default::default()
        }
    }

    #[test]
    fn destination_is_bound_to_one_draft_and_preserves_the_active_gateway() {
        let mut target = editing();
        let d = ComposerDomainState {
            selected_provider: Some("api".into()),
            selected_model: Some("model".into()),
            ..Default::default()
        };
        assert!(target.save(&d));
        let saved = target.saved.clone().unwrap();
        assert_eq!(
            saved.destination.as_ref().unwrap().target.publication_id,
            "publication"
        );
        target.editing = true;
        target.cancel();
        assert_eq!(target.saved.as_ref(), Some(&saved));
        target.reset();
        assert!(target.saved.is_none());
        assert_eq!(target.active_name, "source");
        assert_eq!(target.active_workspace, "source-workspace");
        assert_eq!(d.selected_model.as_deref(), Some("model"));
    }

    #[test]
    fn remote_choices_use_the_local_provider_title_without_leaking_the_routing_key() {
        let mut executor = editing().executors.remove(0);
        executor.name = "Pioneer".into();
        executor.executor.provider_id = "openai".into();
        executor.executor.display_name = "openai".into();
        let key = provider_key(&executor);
        let mut picker =
            crate::providers::list::ProviderModelSelectorState::new(Some(key.clone()), None);
        picker.set_published_providers(vec![(key.clone(), provider_label(&executor))]);
        assert_eq!(picker.provider_catalog_key(&key), "openai");
        assert_eq!(picker.selected_provider_label().as_deref(), Some("openai"));
        assert_eq!(picker.selected_provider(), Some(key.as_str()));

        executor.name = "Codex".into();
        executor.executor.provider_id = "cli_runtime:codex".into();
        executor.executor.display_name = "codex".into();
        executor.executor.backend = AgentToolBackendKind::Cli;
        assert_eq!(provider_label(&executor), "Codex");
        assert_eq!(
            picker.provider_catalog_key(&provider_key(&executor)),
            "cli_runtime:codex"
        );
    }

    #[test]
    fn unmatched_destination_leaves_the_model_empty_and_send_disabled() {
        for (provider, model) in [("api", "missing"), ("other", "model")] {
            let mut target = editing();
            let domain = ComposerDomainState {
                selected_provider: Some(provider.into()),
                selected_model: Some(model.into()),
                ..Default::default()
            };
            assert!(target.save(&domain));
            assert!(target.saved.as_ref().unwrap().destination.is_none());
            assert!(!target.ready(&domain));
        }
    }

    #[test]
    fn unknown_effort_and_ambiguous_identity_require_an_explicit_remote_choice() {
        let mut d = ComposerDomainState {
            selected_provider: Some("api".into()),
            selected_model: Some("model".into()),
            selected_reasoning_effort: Some("low".into()),
            ..Default::default()
        };
        let mut target = editing();
        assert!(target.save(&d));
        assert!(target.saved.unwrap().destination.is_none());
        d.selected_reasoning_effort = None;
        let mut target = editing();
        let mut duplicate = target.executors[0].clone();
        duplicate.identity = AgentIdentityId::new("A0000000000000000000B").unwrap();
        target.executors.push(duplicate);
        assert!(target.save(&d));
        assert!(target.saved.unwrap().destination.is_none());
    }

    #[test]
    fn incomplete_or_retired_catalog_never_turns_into_a_local_send() {
        let mut target = editing();
        target.workspace = None;
        assert!(!target.can_save());
        target.workspace = Some("withdrawn".into());
        assert!(!target.save(&ComposerDomainState::default()));
        let mut target = editing();
        assert!(target.save(&ComposerDomainState::default()));
        target.invalidate();
        assert!(target.saved.is_some());
        assert!(!target.ready(&ComposerDomainState::default()));
        assert!(target.gateways.is_empty());
    }
}
