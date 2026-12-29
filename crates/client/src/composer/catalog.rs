//! Draft-scoped capability catalogs and explicit picker selection sessions.
use super::{
    capabilities::{self, SelectableMcpCapability},
    skill_selection::{self, ComposerSkillSelection},
    state_machine::ComposerDomainAction,
    store::{ComposerIntent, ComposerOperationIdentity, ComposerStore, DraftId},
};
use crate::{
    core::{ClientCore, ClientDemand, ClientMutationAuthority, ClientScope, ClientTransition},
    skills::catalog::SkillManagementProjection,
};
use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, mpsc},
};

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ComposerCatalogKind {
    Apps,
    Plugins,
    Skills,
    McpServers,
    McpTools { server_id: String },
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ComposerCatalogRequestState {
    #[default]
    Idle,
    Loading,
    Ready,
    Failed {
        message: String,
    },
    Cancelled,
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ComposerCatalogRequest {
    pub generation: u64,
    pub state: ComposerCatalogRequestState,
}
impl ComposerCatalogRequest {
    pub fn transport_unavailable(&self) -> bool {
        matches!(&self.state, ComposerCatalogRequestState::Failed { message } if message.contains(crate::rpc::WEBSOCKET_WORKER_UNAVAILABLE_MESSAGE))
    }
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComposerPickerKind {
    Apps,
    Plugins,
    Skills,
    Mcp,
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ComposerPickerSelection {
    Apps {
        capabilities: Vec<capabilities::ComposerCapability>,
    },
    Immediate,
    Plugins {
        capabilities: Vec<capabilities::ComposerCapability>,
    },
    Skills {
        selections: Vec<ComposerSkillSelection>,
    },
    Mcp {
        selected: std::collections::BTreeSet<String>,
    },
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ComposerPickerSession {
    pub identity: ComposerOperationIdentity,
    pub kind: ComposerPickerKind,
    pub selection: ComposerPickerSelection,
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ComposerCatalogPublication {
    pub thread_id: String,
    pub draft_id: DraftId,
    pub revision: u64,
    pub apps: Vec<pioneer_protocol::PluginItem>,
    pub app_request: ComposerCatalogRequest,
    pub plugins: Vec<pioneer_protocol::PluginItem>,
    pub plugin_request: ComposerCatalogRequest,
    pub skills: SkillManagementProjection,
    pub skill_request: ComposerCatalogRequest,
    pub mcp_servers: Vec<SelectableMcpCapability>,
    pub mcp_tools: Vec<SelectableMcpCapability>,
    pub mcp_request: ComposerCatalogRequest,
    pub tool_requests: BTreeMap<String, ComposerCatalogRequest>,
    pub session: Option<ComposerPickerSession>,
}
impl ComposerCatalogPublication {
    pub(super) fn new(thread: &str, draft_id: DraftId) -> Self {
        Self {
            thread_id: thread.into(),
            draft_id,
            revision: 0,
            apps: vec![],
            app_request: Default::default(),
            plugins: vec![],
            plugin_request: Default::default(),
            skills: Default::default(),
            skill_request: Default::default(),
            mcp_servers: vec![],
            mcp_tools: vec![],
            mcp_request: Default::default(),
            tool_requests: Default::default(),
            session: None,
        }
    }
    fn request_mut(&mut self, kind: &ComposerCatalogKind) -> &mut ComposerCatalogRequest {
        match kind {
            ComposerCatalogKind::Apps => &mut self.app_request,
            ComposerCatalogKind::Plugins => &mut self.plugin_request,
            ComposerCatalogKind::Skills => &mut self.skill_request,
            ComposerCatalogKind::McpServers => &mut self.mcp_request,
            ComposerCatalogKind::McpTools { server_id } => {
                self.tool_requests.entry(server_id.clone()).or_default()
            }
        }
    }
    fn request(&self, kind: &ComposerCatalogKind) -> Option<&ComposerCatalogRequest> {
        match kind {
            ComposerCatalogKind::Apps => Some(&self.app_request),
            ComposerCatalogKind::Plugins => Some(&self.plugin_request),
            ComposerCatalogKind::Skills => Some(&self.skill_request),
            ComposerCatalogKind::McpServers => Some(&self.mcp_request),
            ComposerCatalogKind::McpTools { server_id } => self.tool_requests.get(server_id),
        }
    }
}
#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ComposerCatalogIntent {
    RemoveSkillChip {
        thread_id: String,
        draft_id: DraftId,
        key: String,
    },
    Observe {
        thread_id: String,
        draft_id: DraftId,
        catalog: ComposerCatalogKind,
    },
    Retry {
        thread_id: String,
        draft_id: DraftId,
        catalog: ComposerCatalogKind,
    },
    OpenPicker {
        thread_id: String,
        draft_id: DraftId,
        picker: ComposerPickerKind,
        deferred: bool,
    },
    ToggleApp {
        identity: ComposerOperationIdentity,
        app_id: String,
    },
    TogglePlugin {
        identity: ComposerOperationIdentity,
        plugin_id: String,
    },
    ToggleSkill {
        identity: ComposerOperationIdentity,
        selection: ComposerSkillSelection,
    },
    ToggleMcp {
        identity: ComposerOperationIdentity,
        key: String,
    },
    CommitPicker {
        identity: ComposerOperationIdentity,
    },
    ClosePicker {
        identity: ComposerOperationIdentity,
    },
}
#[derive(Clone)]
struct CatalogWork {
    target: Option<pioneer_protocol::linked_tasks::LinkedTaskTarget>,
    identity: ComposerOperationIdentity,
    workspace: String,
    kind: ComposerCatalogKind,
    auth: ((u64, u64), Option<u64>),
}
enum CatalogResult {
    Apps(Vec<pioneer_protocol::PluginItem>),
    Plugins(Vec<pioneer_protocol::PluginItem>),
    Skills(SkillManagementProjection),
    Servers(Vec<SelectableMcpCapability>, Vec<String>),
    Tools(Vec<SelectableMcpCapability>),
}
#[derive(Default)]
pub(crate) struct ComposerCatalogController {
    sender: Option<mpsc::SyncSender<CatalogWork>>,
    task: Option<std::thread::JoinHandle<()>>,
    // At most one follow-up per active Plugins read, fenced by its generation.
    plugin_refreshes: BTreeMap<(String, bool), u64>,
}
impl ComposerCatalogController {
    pub(crate) fn stop(&mut self) {
        self.sender.take();
        self.plugin_refreshes.clear();
    }
}
impl Drop for ComposerCatalogController {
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
    /// Rows for the active selection session, retaining pinned parent revisions.
    pub fn composer_catalog_plugin_picker(
        &self,
        thread: &str,
        draft: DraftId,
        query: &str,
    ) -> Vec<crate::plugins::PluginPickerRow> {
        self.composer_catalog_package_picker(
            pioneer_protocol::PackageKind::Plugin,
            thread,
            draft,
            query,
        )
    }
    pub fn composer_catalog_package_picker(
        &self,
        kind: pioneer_protocol::PackageKind,
        thread: &str,
        draft: DraftId,
        query: &str,
    ) -> Vec<crate::plugins::PluginPickerRow> {
        self.composer_catalog_package_picker_for_locale(kind, thread, draft, query, "")
    }
    pub fn composer_catalog_package_picker_for_locale(
        &self,
        kind: pioneer_protocol::PackageKind,
        thread: &str,
        draft: DraftId,
        query: &str,
        locale: &str,
    ) -> Vec<crate::plugins::PluginPickerRow> {
        let Some(input) = self
            .composer_snapshot(thread)
            .filter(|p| p.draft_id() == draft)
        else {
            return vec![];
        };
        let catalog = self
            .composer_catalog_snapshot(thread)
            .filter(|p| p.draft_id == draft);
        let selected = catalog
            .as_ref()
            .and_then(|p| p.session.as_ref())
            .and_then(|s| match &s.selection {
                ComposerPickerSelection::Plugins { capabilities }
                | ComposerPickerSelection::Apps { capabilities } => Some(capabilities.as_slice()),
                _ => None,
            })
            .unwrap_or(&input.domain().capabilities);
        let mut parents = catalog
            .as_ref()
            .map(|p| {
                if kind == pioneer_protocol::PackageKind::App {
                    p.apps.clone()
                } else {
                    p.plugins.clone()
                }
            })
            .unwrap_or_default();
        if kind == pioneer_protocol::PackageKind::App {
            for parent in &mut parents {
                parent.metadata.display_name =
                    Some(parent.metadata.name_for_locale(&parent.name, locale));
                parent.description = parent
                    .metadata
                    .description_for_locale(parent.description.as_deref(), locale);
            }
        }
        let mut rows = crate::packages::package_picker_rows(kind, selected, &parents, query);
        for row in &mut rows {
            let parent = catalog.as_ref().and_then(|p| {
                if kind == pioneer_protocol::PackageKind::App {
                    p.apps.iter().find(|p| p.id == row.plugin_id)
                } else {
                    p.plugins.iter().find(|p| p.id == row.plugin_id)
                }
            });
            row.selectable &= parent.is_some_and(|parent| {
                crate::packages::package_target_supported(
                    kind,
                    parent,
                    input.domain().capability_target,
                )
            });
        }
        rows
    }
    pub fn composer_catalog_skill_picker(
        &self,
        thread: &str,
        draft: DraftId,
        query: &str,
    ) -> skill_selection::ComposerSkillPickerProjection {
        let store = self.composer_store.lock().expect("composer store poisoned");
        if store
            .drafts
            .get(thread)
            .is_none_or(|input| input.draft_id() != draft)
        {
            return Default::default();
        }
        store
            .catalogs
            .get(thread)
            .filter(|p| p.draft_id == draft)
            .map(|p| skill_selection::project_composer_skill_picker(&p.skills, query))
            .unwrap_or_default()
    }
    pub fn composer_catalog_snapshot(
        &self,
        thread: &str,
    ) -> Option<Arc<ComposerCatalogPublication>> {
        self.composer_store
            .lock()
            .expect("composer store poisoned")
            .catalogs
            .get(thread)
            .cloned()
    }
    fn catalog_transition(&self) -> ClientTransition {
        self.transition(&ClientMutationAuthority { _private: () }, vec![], vec![])
    }
    pub(super) fn publish_composer_catalog(
        &self,
        store: &mut ComposerStore,
        mut next: ComposerCatalogPublication,
    ) -> ClientTransition {
        let scope = ClientScope::ComposerCatalog {
            thread_id: next.thread_id.clone(),
        };
        next.revision = store
            .catalogs
            .get(&next.thread_id)
            .map_or_else(
                || {
                    self.snapshot(&scope)
                        .map_or(0, |p| p.revisions().scoped().get())
                },
                |p| p.revision,
            )
            .checked_add(1)
            .expect("composer catalog revision exhausted");
        let revision = next.revision;
        let next = Arc::new(next);
        store.catalogs.insert(next.thread_id.clone(), next.clone());
        self.publish(
            &ClientMutationAuthority { _private: () },
            scope,
            crate::threads::registry::revisions(revision),
            next,
            vec![],
        )
    }
    fn catalog_allowed(&self, thread: &str, workspace: &str, kind: &ComposerCatalogKind) -> bool {
        self.thread_capability_snapshot(super::store::composer_target_thread(thread))
            .filter(|p| {
                p.workspace_id == workspace
                    && p.request
                        == crate::threads::capabilities::ThreadCapabilityRequestState::Ready
            })
            .and_then(|p| p.snapshot.clone())
            .or_else(|| self.authorization_snapshot(Some(workspace), None))
            .is_some_and(|p| {
                let capabilities = crate::authorization::principal_presentation_capabilities(&p);
                match kind {
                    ComposerCatalogKind::Plugins | ComposerCatalogKind::Apps => {
                        capabilities.can_use_skills && capabilities.can_use_mcp
                    }
                    ComposerCatalogKind::Skills => capabilities.can_use_skills,
                    _ => capabilities.can_use_mcp,
                }
            })
    }
    fn request_composer_catalog(
        &self,
        thread: &str,
        draft: DraftId,
        kind: ComposerCatalogKind,
        retry: bool,
    ) -> ClientTransition {
        if self
            .composer_snapshot(thread)
            .is_some_and(|d| !d.targets.resources_supported())
        {
            return self.reject_intent();
        }
        let Some(workspace) = self
            .thread_coordinator_snapshot(super::store::composer_target_thread(thread))
            .map(|p| p.workspace_id.clone())
        else {
            return self.reject_intent();
        };
        if self.is_stopped() || !self.catalog_allowed(thread, &workspace, &kind) {
            return self.reject_intent();
        }
        let auth = self.composer_catalog_auth_epoch();
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        if store.catalog_suspended.contains(thread)
            || store.suspended.contains(thread)
            || store
                .drafts
                .get(thread)
                .is_none_or(|p| p.draft_id() != draft)
        {
            return self.catalog_transition();
        }
        // Draft restoration can observe the same catalog on every publication.
        // Check demand before copying its rows.
        let current = store.catalogs.get(thread).filter(|p| p.draft_id == draft);
        if let ComposerCatalogKind::McpTools { server_id } = &kind
            && !current.is_some_and(|p| p.mcp_servers.iter().any(|row| &row.server_id == server_id))
        {
            return self.reject_intent();
        }
        if let Some(request) = current.and_then(|p| p.request(&kind)) {
            if request.state == ComposerCatalogRequestState::Loading {
                if retry
                    && matches!(
                        kind,
                        ComposerCatalogKind::Plugins | ComposerCatalogKind::Apps
                    )
                {
                    self.composer_catalog_requests
                        .lock()
                        .expect("composer catalogs poisoned")
                        .plugin_refreshes
                        .insert(
                            (thread.into(), kind == ComposerCatalogKind::Apps),
                            request.generation,
                        );
                }
                return self.catalog_transition();
            }
            if !retry
                && !matches!(
                    request.state,
                    ComposerCatalogRequestState::Idle | ComposerCatalogRequestState::Cancelled
                )
            {
                return self.catalog_transition();
            }
        }
        let mut next = current
            .map(|p| (**p).clone())
            .unwrap_or_else(|| ComposerCatalogPublication::new(thread, draft));
        store.next_operation = store
            .next_operation
            .checked_add(1)
            .expect("composer catalog generation exhausted");
        let generation = store.next_operation;
        if matches!(
            kind,
            ComposerCatalogKind::Plugins | ComposerCatalogKind::Apps
        ) {
            self.composer_catalog_requests
                .lock()
                .expect("composer catalogs poisoned")
                .plugin_refreshes
                .remove(&(thread.to_owned(), kind == ComposerCatalogKind::Apps));
        }
        *next.request_mut(&kind) = ComposerCatalogRequest {
            generation,
            state: ComposerCatalogRequestState::Loading,
        };
        let target = store
            .drafts
            .get(thread)
            .and_then(|d| d.targets.saved.as_ref())
            .map(|saved| saved.pair.clone());
        let work = CatalogWork {
            target,
            identity: ComposerOperationIdentity {
                thread_id: thread.into(),
                draft_id: draft,
                generation,
            },
            workspace,
            kind,
            auth,
        };
        let transition = self.publish_composer_catalog(&mut store, next);
        drop(store);
        self.enqueue_composer_catalog(work);
        transition
    }
    fn enqueue_composer_catalog(&self, work: CatalogWork) {
        let queued = self
            .composer_catalog_requests
            .lock()
            .expect("composer catalogs poisoned")
            .sender
            .as_ref()
            .is_some_and(|sender| sender.try_send(work.clone()).is_ok());
        if !queued {
            self.complete_composer_catalog(work, Err("Catalog request queue unavailable".into()));
        }
    }
    pub fn composer_catalog_intent(&self, intent: ComposerCatalogIntent) -> ClientTransition {
        match intent {
            ComposerCatalogIntent::RemoveSkillChip {
                thread_id,
                draft_id,
                key,
            } => {
                let Some(draft) = self
                    .composer_snapshot(&thread_id)
                    .filter(|p| p.draft_id() == draft_id)
                else {
                    return self.catalog_transition();
                };
                let picker = self.composer_catalog_skill_picker(&thread_id, draft_id, "");
                let Some(chip) = skill_selection::project_composer_skill_chips(
                    &draft.domain().skill_selections,
                    &picker,
                )
                .into_iter()
                .find(|chip| chip.key == key) else {
                    return self.catalog_transition();
                };
                let selection = match chip.kind {
                    skill_selection::ComposerSkillChipKind::SkillPack => chip
                        .pack_id
                        .map(|pack_id| ComposerSkillSelection::SkillPack { pack_id }),
                    _ => chip.skill_id.map(|skill_id| ComposerSkillSelection::Skill {
                        skill_id,
                        pack_id: chip.pack_id,
                    }),
                };
                let Some(selection) = selection else {
                    return self.catalog_transition();
                };
                self.composer_intent(ComposerIntent::Domain {
                    thread_id,
                    draft_id,
                    action: ComposerDomainAction::RemoveSkillSelection { selection },
                })
            }
            ComposerCatalogIntent::Observe {
                thread_id,
                draft_id,
                catalog,
            } => self.request_composer_catalog(&thread_id, draft_id, catalog, false),
            ComposerCatalogIntent::Retry {
                thread_id,
                draft_id,
                catalog,
            } => self.request_composer_catalog(&thread_id, draft_id, catalog, true),
            ComposerCatalogIntent::OpenPicker {
                thread_id,
                draft_id,
                picker,
                deferred,
            } => {
                let catalog = match picker {
                    ComposerPickerKind::Apps => ComposerCatalogKind::Apps,
                    ComposerPickerKind::Plugins => ComposerCatalogKind::Plugins,
                    ComposerPickerKind::Skills => ComposerCatalogKind::Skills,
                    ComposerPickerKind::Mcp => ComposerCatalogKind::McpServers,
                };
                let Some(workspace) = self
                    .thread_coordinator_snapshot(super::store::composer_target_thread(&thread_id))
                    .map(|p| p.workspace_id.clone())
                else {
                    return self.reject_intent();
                };
                if self.is_stopped() || !self.catalog_allowed(&thread_id, &workspace, &catalog) {
                    return self.reject_intent();
                }
                let mut store = self.composer_store.lock().expect("composer store poisoned");
                let Some(draft) = store
                    .drafts
                    .get(&thread_id)
                    .filter(|p| p.draft_id() == draft_id)
                    .cloned()
                else {
                    return self.catalog_transition();
                };
                if store.catalog_suspended.contains(&thread_id)
                    || store.suspended.contains(&thread_id)
                {
                    return self.catalog_transition();
                }
                let mut next = store
                    .catalogs
                    .get(&thread_id)
                    .filter(|p| p.draft_id == draft_id)
                    .map(|p| (**p).clone())
                    .unwrap_or_else(|| ComposerCatalogPublication::new(&thread_id, draft_id));
                if next.session.is_some() {
                    return self.catalog_transition();
                }
                store.next_operation = store
                    .next_operation
                    .checked_add(1)
                    .expect("composer picker generation exhausted");
                next.session = Some(ComposerPickerSession {
                    identity: ComposerOperationIdentity {
                        thread_id: thread_id.clone(),
                        draft_id,
                        generation: store.next_operation,
                    },
                    kind: picker,
                    selection: if !deferred {
                        ComposerPickerSelection::Immediate
                    } else {
                        match picker {
                            ComposerPickerKind::Apps => ComposerPickerSelection::Apps {
                                capabilities: draft
                                    .domain()
                                    .capabilities
                                    .iter()
                                    .filter(|c| {
                                        matches!(
                                            c.kind,
                                            capabilities::ComposerCapabilityKind::App { .. }
                                        )
                                    })
                                    .cloned()
                                    .collect(),
                            },
                            ComposerPickerKind::Plugins => ComposerPickerSelection::Plugins {
                                capabilities: draft
                                    .domain()
                                    .capabilities
                                    .iter()
                                    .filter(|c| {
                                        matches!(
                                            c.kind,
                                            capabilities::ComposerCapabilityKind::Plugin { .. }
                                        )
                                    })
                                    .cloned()
                                    .collect(),
                            },
                            ComposerPickerKind::Skills => ComposerPickerSelection::Skills {
                                selections: draft.domain().skill_selections.clone(),
                            },
                            ComposerPickerKind::Mcp => ComposerPickerSelection::Mcp {
                                selected: draft
                                    .domain()
                                    .capabilities
                                    .iter()
                                    .map(|c| c.id.clone())
                                    .collect(),
                            },
                        }
                    },
                });
                let result = self.publish_composer_catalog(&mut store, next);
                drop(store);
                self.request_composer_catalog(&thread_id, draft_id, catalog, true);
                result
            }
            intent => self.composer_picker_action(intent),
        }
    }
    fn composer_picker_action(&self, intent: ComposerCatalogIntent) -> ClientTransition {
        let identity = match &intent {
            ComposerCatalogIntent::ToggleApp { identity, .. }
            | ComposerCatalogIntent::TogglePlugin { identity, .. }
            | ComposerCatalogIntent::ToggleSkill { identity, .. }
            | ComposerCatalogIntent::ToggleMcp { identity, .. }
            | ComposerCatalogIntent::CommitPicker { identity }
            | ComposerCatalogIntent::ClosePicker { identity } => identity.clone(),
            _ => unreachable!(),
        };
        if self.is_stopped() {
            return self.reject_intent();
        }
        if !matches!(intent, ComposerCatalogIntent::ClosePicker { .. }) {
            let catalog = self
                .composer_catalog_snapshot(&identity.thread_id)
                .and_then(|p| {
                    p.session.as_ref().map(|s| match s.kind {
                        ComposerPickerKind::Apps => ComposerCatalogKind::Apps,
                        ComposerPickerKind::Plugins => ComposerCatalogKind::Plugins,
                        ComposerPickerKind::Skills => ComposerCatalogKind::Skills,
                        ComposerPickerKind::Mcp => ComposerCatalogKind::McpServers,
                    })
                });
            let workspace = self
                .thread_coordinator_snapshot(super::store::composer_target_thread(
                    &identity.thread_id,
                ))
                .map(|p| p.workspace_id.clone());
            if let (Some(catalog), Some(workspace)) = (catalog, workspace) {
                if !self.catalog_allowed(&identity.thread_id, &workspace, &catalog) {
                    return self.reject_intent();
                }
            } else {
                return self.catalog_transition();
            }
        }
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        if store.catalog_suspended.contains(&identity.thread_id)
            || store.suspended.contains(&identity.thread_id)
        {
            return self.catalog_transition();
        }
        let Some(draft) = store
            .drafts
            .get(&identity.thread_id)
            .filter(|p| p.draft_id() == identity.draft_id)
            .cloned()
        else {
            return self.catalog_transition();
        };
        let Some(current) = store
            .catalogs
            .get(&identity.thread_id)
            .filter(|p| p.session.as_ref().is_some_and(|s| s.identity == identity))
            .cloned()
        else {
            return self.catalog_transition();
        };
        let mut next = (*current).clone();
        let session = next.session.as_mut().expect("matched session");
        let mut action = None;
        let package_kind = session.kind.package_kind();
        let ending_plugin_session = package_kind.is_some()
            && matches!(
                &intent,
                ComposerCatalogIntent::CommitPicker { .. }
                    | ComposerCatalogIntent::ClosePicker { .. }
            );
        let intent_package_kind = match &intent {
            ComposerCatalogIntent::ToggleApp { .. } => Some(pioneer_protocol::PackageKind::App),
            ComposerCatalogIntent::TogglePlugin { .. } => {
                Some(pioneer_protocol::PackageKind::Plugin)
            }
            _ => None,
        };
        match intent {
            ComposerCatalogIntent::ToggleSkill { selection, .. } => {
                if session.kind != ComposerPickerKind::Skills {
                    return self.reject_intent();
                }
                let picker = skill_selection::project_composer_skill_picker(&next.skills, "");
                let selected = match &session.selection {
                    ComposerPickerSelection::Skills { selections } => selections,
                    ComposerPickerSelection::Immediate => &draft.domain().skill_selections,
                    _ => return self.reject_intent(),
                };
                let reduction = skill_selection::reduce_composer_skill_selection_toggle(
                    selected,
                    &picker,
                    selection.clone(),
                );
                if !reduction.changed {
                    return self.catalog_transition();
                }
                if let ComposerPickerSelection::Skills { selections } = &mut session.selection {
                    *selections = reduction.selections;
                } else {
                    action = Some(ComposerDomainAction::ToggleSkillSelection { picker, selection });
                }
            }
            ComposerCatalogIntent::TogglePlugin { plugin_id, .. }
            | ComposerCatalogIntent::ToggleApp {
                app_id: plugin_id, ..
            } => {
                let Some(kind) = package_kind else {
                    return self.reject_intent();
                };
                if intent_package_kind != Some(kind) {
                    return self.reject_intent();
                }
                let key = pioneer_protocol::package_capability(kind, &plugin_id, 1).id;
                let selected = match &session.selection {
                    ComposerPickerSelection::Plugins { capabilities }
                    | ComposerPickerSelection::Apps { capabilities } => capabilities,
                    ComposerPickerSelection::Immediate => &draft.domain().capabilities,
                    _ => return self.reject_intent(),
                };
                let removing = selected.iter().any(|c| c.id == key);
                let capability = if removing {
                    None
                } else {
                    let parent = (if kind == pioneer_protocol::PackageKind::App {
                        &next.apps
                    } else {
                        &next.plugins
                    })
                    .iter()
                    .find(|p| p.id == plugin_id);
                    let Some(parent) = parent.filter(|p| {
                        crate::packages::package_target_supported(
                            kind,
                            p,
                            draft.domain().capability_target,
                        )
                    }) else {
                        return self.reject_intent();
                    };
                    let Some(capability) = crate::packages::package_capability(kind, parent) else {
                        return self.reject_intent();
                    };
                    Some(capability)
                };
                if let ComposerPickerSelection::Plugins { capabilities }
                | ComposerPickerSelection::Apps { capabilities } = &mut session.selection
                {
                    capabilities.retain(|c| c.id != key);
                    capabilities.extend(capability);
                } else {
                    action = Some(if removing {
                        ComposerDomainAction::RemoveCapability { id: key }
                    } else {
                        ComposerDomainAction::AddCapabilities {
                            capabilities: capability.into_iter().collect(),
                        }
                    });
                }
                // Target-only toggle: never refresh revisions of other selected parents.
            }
            ComposerCatalogIntent::ToggleMcp { key, .. } => {
                if session.kind != ComposerPickerKind::Mcp {
                    return self.reject_intent();
                }
                let Some(row) = next
                    .mcp_servers
                    .iter()
                    .chain(&next.mcp_tools)
                    .find(|row| row.key == key && row.selectable)
                else {
                    return self.reject_intent();
                };
                let mut selected: HashSet<String> = match &session.selection {
                    ComposerPickerSelection::Mcp { selected } => selected.iter().cloned().collect(),
                    ComposerPickerSelection::Immediate => draft
                        .domain()
                        .capabilities
                        .iter()
                        .map(|c| c.id.clone())
                        .collect(),
                    _ => return self.reject_intent(),
                };
                capabilities::toggle_mcp_capability_selection(
                    &mut selected,
                    &next.mcp_servers,
                    &next.mcp_tools,
                    row,
                );
                if let ComposerPickerSelection::Mcp { selected: output } = &mut session.selection {
                    *output = selected.into_iter().collect();
                } else {
                    action = Some(ComposerDomainAction::ToggleMcpSelection {
                        server_rows: next.mcp_servers.clone(),
                        tool_rows: next.mcp_tools.clone(),
                        key,
                    });
                }
            }
            ComposerCatalogIntent::CommitPicker { .. } => {
                action = match &session.selection {
                    ComposerPickerSelection::Skills { selections } => {
                        Some(ComposerDomainAction::SetSkillSelections {
                            selections: selections.clone(),
                        })
                    }
                    ComposerPickerSelection::Mcp { selected } => {
                        // The deferred MCP picker confirms additions; immediate toggles replace selection.
                        Some(ComposerDomainAction::AddCapabilities {
                            capabilities:
                                capabilities::selected_mcp_composer_capabilities_from_rows(
                                    &next.mcp_servers,
                                    &next.mcp_tools,
                                    &selected.iter().cloned().collect(),
                                ),
                        })
                    }
                    ComposerPickerSelection::Plugins {
                        capabilities: selected,
                    }
                    | ComposerPickerSelection::Apps {
                        capabilities: selected,
                    } => {
                        // Preserve pinned revisions and unrelated native capability edits.
                        // A provider change may still permit removals, but never new parents.
                        if selected
                            .iter()
                            .filter(|c| !draft.domain().capabilities.contains(c))
                            .any(|c| {
                                let kind = c.kind.package_kind().expect("parent picker selection");
                                let rows = if kind == pioneer_protocol::PackageKind::App {
                                    &next.apps
                                } else {
                                    &next.plugins
                                };
                                rows.iter()
                                    .find(|p| {
                                        pioneer_protocol::package_capability(
                                            kind, &p.id, p.revision,
                                        )
                                        .id == c.id
                                    })
                                    .is_none_or(|p| {
                                        !crate::packages::package_target_supported(
                                            kind,
                                            p,
                                            draft.domain().capability_target,
                                        )
                                    })
                            })
                        {
                            return self.reject_intent();
                        }
                        let mut capabilities: Vec<_> = draft
                            .domain()
                            .capabilities
                            .iter()
                            .filter(|c| c.kind.package_kind() != package_kind)
                            .cloned()
                            .collect();
                        capabilities.extend(selected.iter().cloned());
                        Some(ComposerDomainAction::SetCapabilities { capabilities })
                    }
                    ComposerPickerSelection::Immediate => None,
                };
                next.session = None;
            }
            ComposerCatalogIntent::ClosePicker { .. } => {
                next.session = None;
            }
            _ => unreachable!(),
        }
        if ending_plugin_session {
            self.composer_catalog_requests
                .lock()
                .expect("composer catalogs poisoned")
                .plugin_refreshes
                .remove(&(
                    identity.thread_id.clone(),
                    package_kind == Some(pioneer_protocol::PackageKind::App),
                ));
            next.request_mut(
                &if package_kind == Some(pioneer_protocol::PackageKind::App) {
                    ComposerCatalogKind::Apps
                } else {
                    ComposerCatalogKind::Plugins
                },
            )
            .state = ComposerCatalogRequestState::Cancelled;
        }
        let changed = next != *current;
        let result = if changed {
            self.publish_composer_catalog(&mut store, next)
        } else {
            self.catalog_transition()
        };
        drop(store);
        if let Some(action) = action {
            let transition = self.composer_intent_observed(
                ComposerIntent::Domain {
                    thread_id: identity.thread_id,
                    draft_id: identity.draft_id,
                    action,
                },
                Some(&draft),
            );
            self.observe_opening_core();
            return transition;
        }
        result
    }
    fn composer_catalog_auth_epoch(&self) -> ((u64, u64), Option<u64>) {
        // Background auth/me reads have their own request counter. Only a
        // replacement connection or policy invalidates a catalog read.
        let owner = self
            .identity_authorization
            .lock()
            .expect("identity owner poisoned");
        (owner.authorization_epoch(), self.gateway_http_generation())
    }
    fn catalog_work_current(&self, work: &CatalogWork) -> bool {
        !self.is_stopped()
            && self.composer_catalog_auth_epoch() == work.auth
            && self
                .composer_snapshot(&work.identity.thread_id)
                .is_some_and(|p| {
                    p.draft_id() == work.identity.draft_id
                        && p.targets.saved.as_ref().map(|s| &s.pair) == work.target.as_ref()
                })
            && self
                .composer_catalog_snapshot(&work.identity.thread_id)
                .is_some_and(|p| {
                    p.draft_id == work.identity.draft_id
                        && p.request(&work.kind).is_some_and(|r| {
                            r.generation == work.identity.generation
                                && r.state == ComposerCatalogRequestState::Loading
                        })
                })
    }
    fn discard_composer_plugin_refresh(&self, work: &CatalogWork) {
        if !matches!(
            work.kind,
            ComposerCatalogKind::Plugins | ComposerCatalogKind::Apps
        ) {
            return;
        }
        let mut owner = self
            .composer_catalog_requests
            .lock()
            .expect("composer catalogs poisoned");
        if owner.plugin_refreshes.get(&(
            work.identity.thread_id.clone(),
            work.kind == ComposerCatalogKind::Apps,
        )) == Some(&work.identity.generation)
        {
            owner.plugin_refreshes.remove(&(
                work.identity.thread_id.clone(),
                work.kind == ComposerCatalogKind::Apps,
            ));
        }
    }
    fn complete_composer_catalog(&self, work: CatalogWork, result: Result<CatalogResult, String>) {
        if !self.catalog_work_current(&work) {
            self.discard_composer_plugin_refresh(&work);
            return;
        }
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        if store.drafts.get(&work.identity.thread_id).is_none_or(|p| {
            p.draft_id() != work.identity.draft_id
                || p.targets.saved.as_ref().map(|s| &s.pair) != work.target.as_ref()
        }) {
            return;
        }
        let Some(current) = store
            .catalogs
            .get(&work.identity.thread_id)
            .filter(|p| {
                p.draft_id == work.identity.draft_id
                    && p.request(&work.kind).is_some_and(|r| {
                        r.generation == work.identity.generation
                            && r.state == ComposerCatalogRequestState::Loading
                    })
            })
            .cloned()
        else {
            return;
        };
        let mut next = (*current).clone();
        let refresh = matches!(
            work.kind,
            ComposerCatalogKind::Plugins | ComposerCatalogKind::Apps
        ) && self
            .composer_catalog_requests
            .lock()
            .expect("composer catalogs poisoned")
            .plugin_refreshes
            .remove(&(
                work.identity.thread_id.clone(),
                work.kind == ComposerCatalogKind::Apps,
            ))
            == Some(work.identity.generation);
        if refresh {
            // Consume the obligation once, preserving warm rows and the session.
            // Reserve the follow-up under the same draft/generation lock so Close,
            // suspend or auth cancellation cannot be bridged by a later retry.
            store.next_operation = store
                .next_operation
                .checked_add(1)
                .expect("composer catalog generation exhausted");
            let mut fresh = work.clone();
            fresh.identity.generation = store.next_operation;
            *next.request_mut(&work.kind) = ComposerCatalogRequest {
                generation: fresh.identity.generation,
                state: ComposerCatalogRequestState::Loading,
            };
            self.publish_composer_catalog(&mut store, next);
            drop(store);
            self.enqueue_composer_catalog(fresh);
            return;
        }
        let mut prefetch = vec![];
        match result {
            Ok(result) => {
                next.request_mut(&work.kind).state = ComposerCatalogRequestState::Ready;
                match result {
                    CatalogResult::Apps(apps) => next.apps = apps,
                    CatalogResult::Plugins(plugins) => next.plugins = plugins,
                    CatalogResult::Skills(management) => next.skills = management,
                    CatalogResult::Servers(rows, ids) => {
                        next.mcp_servers = rows;
                        next.mcp_tools.clear();
                        next.tool_requests.clear();
                        prefetch = ids;
                    }
                    CatalogResult::Tools(rows) => {
                        if let ComposerCatalogKind::McpTools { server_id } = &work.kind {
                            next.mcp_tools.retain(|row| &row.server_id != server_id);
                            next.mcp_tools.extend(rows);
                        }
                    }
                }
            }
            Err(message) => {
                next.request_mut(&work.kind).state = ComposerCatalogRequestState::Failed { message }
            }
        }
        self.publish_composer_catalog(&mut store, next);
        drop(store);
        for server_id in prefetch {
            self.request_composer_catalog(
                &work.identity.thread_id,
                work.identity.draft_id,
                ComposerCatalogKind::McpTools { server_id },
                false,
            );
        }
    }
    pub(crate) fn cancel_composer_catalog(&self, thread: &str) {
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        self.composer_catalog_requests
            .lock()
            .expect("composer catalogs poisoned")
            .plugin_refreshes
            .retain(|(id, _), _| id != thread);
        if let Some(current) = store.catalogs.get(thread).cloned() {
            let mut next = ComposerCatalogPublication::new(thread, current.draft_id);
            next.plugin_request.state = ComposerCatalogRequestState::Cancelled;
            next.app_request.state = ComposerCatalogRequestState::Cancelled;
            next.skill_request.state = ComposerCatalogRequestState::Cancelled;
            next.mcp_request.state = ComposerCatalogRequestState::Cancelled;
            self.publish_composer_catalog(&mut store, next);
            store.catalogs.remove(thread);
        }
    }
    pub(crate) fn composer_catalog_subscription_changed(&self, scope: &ClientScope, added: bool) {
        let ClientScope::ComposerCatalog { thread_id } = scope else {
            return;
        };
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        if !self.composer_surface_is_open(super::store::ComposerSurface::for_scope(scope)) {
            return;
        }
        let count = store
            .catalog_subscriptions
            .entry(thread_id.clone())
            .or_default();
        if added {
            *count += 1;
            store.catalog_suspended.remove(thread_id);
        } else {
            *count = count.saturating_sub(1);
            if *count == 0 {
                store.catalog_subscriptions.remove(thread_id);
                drop(store);
                self.cancel_composer_catalog(thread_id);
            }
        }
    }
    pub(crate) fn composer_catalog_demand_changed(
        &self,
        scope: &ClientScope,
        demand: ClientDemand,
    ) {
        let ClientScope::ComposerCatalog { thread_id } = scope else {
            return;
        };
        let mut store = self.composer_store.lock().expect("composer store poisoned");
        if !self.composer_surface_is_open(super::store::ComposerSurface::for_scope(scope)) {
            return;
        }
        if demand != ClientDemand::Suspended {
            store.catalog_suspended.remove(thread_id);
            return;
        }
        store.catalog_suspended.insert(thread_id.clone());
        drop(store);
        self.cancel_composer_catalog(thread_id);
    }
    pub(crate) fn refresh_composer_plugins(&self, workspace: &str) {
        let targets: Vec<_> = {
            let store = self.composer_store.lock().expect("composer store poisoned");
            store
                .catalogs
                .values()
                .flat_map(|p| {
                    [
                        (ComposerCatalogKind::Plugins, &p.plugin_request),
                        (ComposerCatalogKind::Apps, &p.app_request),
                    ]
                    .into_iter()
                    .filter(|(_, r)| r.state != ComposerCatalogRequestState::Idle)
                    .map(|(kind, _)| (p.thread_id.clone(), p.draft_id, kind))
                })
                .collect()
        };
        for (thread, draft, kind) in targets {
            if self
                .thread_coordinator_snapshot(super::store::composer_target_thread(&thread))
                .is_some_and(|p| p.workspace_id == workspace)
            {
                self.request_composer_catalog(&thread, draft, kind, true);
            }
        }
    }
    fn read_target_resources(
        &self,
        work: &CatalogWork,
        target: &pioneer_protocol::linked_tasks::LinkedTaskTarget,
    ) -> anyhow::Result<CatalogResult> {
        use pioneer_protocol::{constants::methods, linked_tasks::*};
        let section = match &work.kind {
            ComposerCatalogKind::Skills => ResourceSection::Skills,
            ComposerCatalogKind::Apps => ResourceSection::Apps,
            ComposerCatalogKind::Plugins => ResourceSection::Plugins,
            ComposerCatalogKind::McpServers => ResourceSection::McpServers,
            ComposerCatalogKind::McpTools { server_id } => ResourceSection::McpTools {
                server_id: server_id.clone(),
            },
        };
        let sender = self.transport_runtime().ws_command_sender();
        let access = sender
            .current_gateway_http_access()
            .map_err(|_| anyhow::anyhow!("Gateway offline"))?;
        let value = crate::rpc::request::send_json_rpc_request_value_while(
            &sender.requests_for_connection(access.generation),
            methods::TARGET_CAPABILITIES,
            serde_json::to_value(ComposerTargetsParams {
                thread_id: super::store::composer_target_thread(&work.identity.thread_id).into(),
                model_presentation: true,
                gateway_id: Some(target.gateway_id.clone()),
                publication_id: Some(target.publication_id.clone()),
                resources: Some(section),
            })?,
            std::time::Duration::from_secs(15),
            Some(&|| self.catalog_work_current(work)),
        )?;
        let response: ComposerTargets =
            crate::rpc::deserialize_json_rpc_result(methods::TARGET_CAPABILITIES, value)?;
        anyhow::ensure!(
            response
                .gateways
                .iter()
                .any(|g| g.machine.id == target.gateway_id && g.resources && g.supported)
                && response
                    .workspaces
                    .iter()
                    .any(|s| s.id == target.publication_id),
            "Target is unavailable"
        );
        let (mut skills, mut packs, mut packages, mut mcp) = (vec![], vec![], vec![], vec![]);
        for row in response.rows {
            match row {
                ResourceRow::Runtime { .. } => anyhow::bail!("unexpected runtime support record"),
                ResourceRow::Skill(skill) => skills.push(*skill),
                ResourceRow::Pack(pack) => packs.push(pack),
                ResourceRow::Package(package) => packages.push(*package),
                ResourceRow::Mcp {
                    server_id,
                    name,
                    scope,
                    label,
                    tool,
                    description,
                    tools_count,
                } => {
                    let key = match &tool {
                        Some(t) => pioneer_protocol::mcp_tool_capability_key(scope, &name, t),
                        None => pioneer_protocol::mcp_server_capability_key(scope, &name),
                    };
                    mcp.push(SelectableMcpCapability {
                        key,
                        label,
                        description,
                        server_id,
                        server_name: name,
                        scope_kind: scope,
                        tools_count: tool.is_none().then_some(tools_count),
                        raw_tool_name: tool,
                        selectable: true,
                        unavailable_reason: None,
                    });
                }
            }
        }
        capabilities::sort_selectable_mcp_capability_rows(&mut mcp);
        Ok(match work.kind {
            ComposerCatalogKind::Skills => CatalogResult::Skills(
                crate::skills::catalog::project_skill_management(&skills, packs),
            ),
            ComposerCatalogKind::Apps => CatalogResult::Apps(packages),
            ComposerCatalogKind::Plugins => CatalogResult::Plugins(packages),
            ComposerCatalogKind::McpServers => {
                let ids = capabilities::selectable_mcp_server_ids(&mcp);
                CatalogResult::Servers(mcp, ids)
            }
            ComposerCatalogKind::McpTools { .. } => CatalogResult::Tools(mcp),
        })
    }
    pub(crate) fn start_composer_catalog_controller(self: &Arc<Self>) {
        let (sender, receiver) = mpsc::sync_channel::<CatalogWork>(64);
        let weak = Arc::downgrade(self);
        let task = std::thread::Builder::new()
            .name("client-composer-catalog".into())
            .spawn(move || {
                while let Ok(work) = receiver.recv() {
                    let Some(core) = weak.upgrade() else {
                        return;
                    };
                    if !core.catalog_work_current(&work) {
                        core.discard_composer_plugin_refresh(&work);
                        continue;
                    }
                    let current = || {
                        weak.upgrade()
                            .is_some_and(|core| core.catalog_work_current(&work))
                    };
                    let result = if let Some(target) = &work.target {
                        core.read_target_resources(&work, target)
                    } else {
                        match &work.kind {
                            ComposerCatalogKind::Apps => core
                                .read_apps(&work.workspace)
                                .map(|p| CatalogResult::Apps(p.plugins)),
                            ComposerCatalogKind::Plugins => core
                                .read_plugins(&work.workspace)
                                .map(|p| CatalogResult::Plugins(p.plugins)),
                            ComposerCatalogKind::Skills => {
                                let read = core.read_skills_catalog(&work.workspace);
                                drop(core);
                                read.wait_while(current).and_then(|p| {
                                    anyhow::ensure!(
                                        p.request == crate::skills::store::SkillsLoadState::Ready,
                                        "skills_catalog_unavailable"
                                    );
                                    Ok(CatalogResult::Skills((*p.management).clone()))
                                })
                            }
                            ComposerCatalogKind::McpServers => {
                                let read = core.read_mcp_catalog(&work.workspace);
                                drop(core);
                                read.wait_while(current).and_then(|p| {
                                    anyhow::ensure!(
                                        p.request() == crate::mcp::store::McpLoadState::Ready,
                                        "mcp_catalog_unavailable"
                                    );
                                    let rows =
                                    capabilities::reduce_composer_mcp_server_picker_rows_response(
                                        pioneer_protocol::McpListResponse {
                                            snapshot_version: 0,
                                            generated_at: 0,
                                            servers: p
                                                .servers()
                                                .iter()
                                                .map(|s| (**s).clone())
                                                .collect(),
                                        },
                                        "",
                                    );
                                    Ok(CatalogResult::Servers(rows.rows, rows.prefetch_server_ids))
                                })
                            }
                            ComposerCatalogKind::McpTools { server_id } => {
                                let read = core.read_mcp_details(&work.workspace, server_id);
                                drop(core);
                                read.wait_while(current).and_then(|p| {
                                    anyhow::ensure!(
                                        p.request() == crate::mcp::store::McpLoadState::Ready,
                                        "mcp_details_unavailable"
                                    );
                                    let response = p.details().ok_or_else(|| {
                                        anyhow::anyhow!("mcp_details_unavailable")
                                    })?;
                                    Ok(CatalogResult::Tools(
                                    capabilities::reduce_composer_mcp_tool_picker_rows_response(
                                        (**response).clone(),
                                        "",
                                    )
                                    .rows,
                                ))
                                })
                            }
                        }
                    }
                    .map_err(|error| format!("{error:#}"));
                    let Some(core) = weak.upgrade() else {
                        return;
                    };
                    core.complete_composer_catalog(work, result);
                }
            })
            .expect("composer catalog worker could not start");
        let mut owner = self
            .composer_catalog_requests
            .lock()
            .expect("composer catalogs poisoned");
        owner.sender = Some(sender);
        owner.task = Some(task);
    }
}

impl ComposerPickerKind {
    fn package_kind(self) -> Option<pioneer_protocol::PackageKind> {
        match self {
            Self::Apps => Some(pioneer_protocol::PackageKind::App),
            Self::Plugins => Some(pioneer_protocol::PackageKind::Plugin),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::ClientTransitionOutcome;
    use pioneer_protocol::*;

    fn fixture() -> (Arc<ClientCore>, mpsc::Receiver<CatalogWork>) {
        let core = Arc::new(ClientCore::new());
        core.upsert_thread(serde_json::from_value(serde_json::json!({
            "workspace_id":"ws", "id":"a", "preview":"", "mode":"Agent", "model":"model", "model_provider":"provider", "created_at":1,"updated_at":1,"status":"Idle","origin_kind":"user","sidebar_visibility":"visible","turns":[]
        })).unwrap());
        ClientMutationAuthority { _private: () }.accept_thread_capabilities_for_test(
            &core,
            AuthorizationCapabilitySnapshot {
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
                        can_use_skills: true,
                        can_use_mcp: true,
                        ..Default::default()
                    },
                    operational_resources: AuthorizationOperationalResourceProjection {
                        skills: AuthorizationResourceSelector {
                            all: true,
                            ids: vec![],
                        },
                        mcp_servers: AuthorizationResourceSelector {
                            all: true,
                            ids: vec![],
                        },
                        ..Default::default()
                    },
                    execution_draft_policy: AuthorizationExecutionDraftPolicyProjection {
                        fingerprint: "policy".into(),
                        resources: AuthorizationOperationalResourceProjection {
                            skills: AuthorizationResourceSelector {
                                all: true,
                                ids: vec![],
                            },
                            mcp_servers: AuthorizationResourceSelector {
                                all: true,
                                ids: vec![],
                            },
                            ..Default::default()
                        },
                        permission_options: vec![],
                        can_attach_artifacts: false,
                        mcp_invocation_limits: Default::default(),
                    },
                }),
                thread: Some(AuthorizationThreadCapabilitySnapshot {
                    thread_id: "a".into(),
                    workspace_id: "ws".into(),
                    capabilities: AuthorizationThreadCapabilities {
                        can_start_turn: true,
                        ..Default::default()
                    },
                }),
            },
        );
        core.composer_intent(ComposerIntent::Open {
            thread_id: "a".into(),
            defaults: super::super::state_machine::ComposerDomainState {
                selected_mode: ThreadMode::Agent,
                ..Default::default()
            },
        });
        let (sender, receiver) = mpsc::sync_channel(64);
        core.composer_catalog_requests.lock().unwrap().sender = Some(sender);
        (core, receiver)
    }
    fn observe(
        core: &ClientCore,
        kind: ComposerCatalogKind,
        retry: bool,
    ) -> ClientTransitionOutcome {
        let draft_id = core.composer_snapshot("a").unwrap().draft_id();
        core.composer_catalog_intent(if retry {
            ComposerCatalogIntent::Retry {
                thread_id: "a".into(),
                draft_id,
                catalog: kind,
            }
        } else {
            ComposerCatalogIntent::Observe {
                thread_id: "a".into(),
                draft_id,
                catalog: kind,
            }
        })
        .outcome()
    }
    fn open(
        core: &ClientCore,
        kind: ComposerPickerKind,
        deferred: bool,
    ) -> ComposerOperationIdentity {
        let draft_id = core.composer_snapshot("a").unwrap().draft_id();
        assert_eq!(
            core.composer_catalog_intent(ComposerCatalogIntent::OpenPicker {
                thread_id: "a".into(),
                draft_id,
                picker: kind,
                deferred
            })
            .outcome(),
            ClientTransitionOutcome::Changed
        );
        core.composer_catalog_snapshot("a")
            .unwrap()
            .session
            .as_ref()
            .unwrap()
            .identity
            .clone()
    }
    fn skill(id: char) -> SkillListItem {
        serde_json::from_value(serde_json::json!({
            "skill_id":id.to_string().repeat(21), "owner":null, "slug":id.to_string(), "source_kind":"user", "display_name":id.to_string(), "description":"Synthetic skill", "version":null,"fingerprint":"skill", "trust_level":"community", "install":{"managed":true,"installed":true,"lifecycle_editable":true,"install_path":null,"updated_at":null}, "policy":{"enabled":true,"allow_implicit_invocation":true,"allow_implicit_invocation_editable":true}, "health":{"status":"ok","dependency_failures":[],"security_blocks":[],"validation_issues":[]},"status":"active","status_reason":null
        })).unwrap()
    }
    fn selection(id: char) -> ComposerSkillSelection {
        ComposerSkillSelection::Skill {
            skill_id: skill(id).skill_id,
            pack_id: None,
        }
    }
    fn management() -> SkillManagementProjection {
        SkillManagementProjection {
            standalone: vec![skill('A'), skill('B')],
            packs: vec![],
        }
    }
    fn server(tool: bool) -> SelectableMcpCapability {
        SelectableMcpCapability {
            key: if tool { "tool" } else { "server" }.into(),
            label: "Synthetic".into(),
            description: String::new(),
            server_id: "server".into(),
            server_name: "Synthetic".into(),
            raw_tool_name: tool.then(|| "tool".into()),
            scope_kind: McpScopeKind::Workspace,
            tools_count: Some(1),
            selectable: true,
            unavailable_reason: None,
        }
    }
    // NOT_RUN / NOT_COMPILED. Same shared domain drives phone and desktop.
    #[test]
    fn plugin_toggle_never_refreshes_other_selected_parents_or_adds_children() {
        fn parent(id: char, revision: i64) -> PluginItem {
            PluginItem {
                id: id.to_string().repeat(21),
                name: "Mixed".into(),
                version: None,
                description: None,
                metadata: Default::default(),
                enabled: true,
                allow_implicit_invocation: false,
                auto_unload: None,
                resource_usage: None,
                runtime_status: None,
                state: "installed".into(),
                revision,
                status: "partial".into(),
                components: vec![],
                diagnostics: vec![],
            }
        }
        let (core, receiver) = fixture();
        let identity = open(&core, ComposerPickerKind::Plugins, false);
        core.complete_composer_catalog(
            receiver.try_recv().unwrap(),
            Ok(CatalogResult::Plugins(vec![parent('P', 7), parent('Q', 1)])),
        );
        core.composer_catalog_intent(ComposerCatalogIntent::TogglePlugin {
            identity: identity.clone(),
            plugin_id: "P".repeat(21),
        });
        assert!(receiver.try_recv().is_err()); // A clean read must not self-wake.
        observe(&core, ComposerCatalogKind::Plugins, true);
        let stale = receiver.try_recv().unwrap();
        for _ in 0..8 {
            // Actual notification consumer; no management publication is required.
            core.refresh_plugin_publication("ws");
        }
        assert!(receiver.try_recv().is_err());
        core.complete_composer_catalog(
            stale.clone(),
            Ok(CatalogResult::Plugins(vec![parent('P', 8), parent('Q', 1)])),
        );
        let pending = core.composer_catalog_snapshot("a").unwrap();
        assert_eq!(
            pending.plugin_request.state,
            ComposerCatalogRequestState::Loading
        );
        assert_eq!(pending.plugins[0].revision, 7); // Do not publish stale Ready.
        assert_eq!(pending.session.as_ref().unwrap().identity, identity);
        let fresh = receiver.try_recv().unwrap(); // No new input/event after settlement.
        assert_ne!(fresh.identity.generation, stale.identity.generation);
        assert!(receiver.try_recv().is_err()); // Repeated invalidation coalesced.
        core.complete_composer_catalog(stale, Err("late duplicate".into()));
        assert!(Arc::ptr_eq(
            &pending,
            &core.composer_catalog_snapshot("a").unwrap()
        ));
        core.complete_composer_catalog(
            fresh,
            Ok(CatalogResult::Plugins(vec![parent('P', 9), parent('Q', 1)])),
        );
        let ready = core.composer_catalog_snapshot("a").unwrap();
        assert_eq!(
            ready.plugin_request.state,
            ComposerCatalogRequestState::Ready
        );
        assert_eq!(ready.plugins[0].revision, 9);
        assert!(receiver.try_recv().is_err());
        // The same continuation is owed if the invalidated read settles with an error.
        observe(&core, ComposerCatalogKind::Plugins, true);
        let failed = receiver.try_recv().unwrap();
        core.refresh_plugin_publication("ws");
        core.complete_composer_catalog(failed, Err("invalidated read failed".into()));
        let fresh = receiver.try_recv().unwrap();
        core.complete_composer_catalog(
            fresh,
            Ok(CatalogResult::Plugins(vec![parent('P', 9), parent('Q', 1)])),
        );
        assert!(receiver.try_recv().is_err());
        core.composer_catalog_intent(ComposerCatalogIntent::TogglePlugin {
            identity: identity.clone(),
            plugin_id: "Q".repeat(21),
        });
        let draft = core.composer_snapshot("a").unwrap();
        assert_eq!(draft.domain().capabilities.len(), 2);
        assert!(matches!(
            draft.domain().capabilities[0].kind,
            capabilities::ComposerCapabilityKind::Plugin {
                expected_revision: 7,
                ..
            }
        ));
        assert!(draft.domain().skill_selections.is_empty());
        core.composer_catalog_intent(ComposerCatalogIntent::TogglePlugin {
            identity,
            plugin_id: "P".repeat(21),
        });
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .capabilities
                .len(),
            1
        );
    }
    // Deferred desktop selection adds cancellation semantics to the immediate API.
    // The existing immediate-toggle regression above owns its original contract.
    #[test]
    fn deferred_plugin_selection_preserves_pins_cancel_and_target_gates() {
        for enabled in [false, true] {
            let core = super::super::runtime_selection::tests::fixture();
            let (sender, receiver) = mpsc::sync_channel(64);
            core.composer_catalog_requests.lock().unwrap().sender = Some(sender);
            let runtime = |enabled, skills, mcp| {
                serde_json::from_value(serde_json::json!({
                    "runtime_id": "codex", "kind": "codex", "display_name": "Codex",
                    "enabled": enabled, "status": {"state": "ready"},
                    "capabilities": RuntimeCapabilities {
                        supports_threads: true, supports_model_list: true, supports_steer: true,
                        supports_skills: skills, supports_mcp_tools: mcp, ..Default::default()
                    }
                }))
                .unwrap()
            };
            let request = core.provider_runtime_request_for_test("ws").unwrap();
            core.complete_provider_runtime_for_test(
                request,
                Ok(CLIRuntimeListResponse {
                    revision: 1,
                    runtimes: vec![runtime(true, true, true)],
                }),
            );
            let draft_id = core.composer_snapshot("a").unwrap().draft_id();
            let pinned = capabilities::ComposerCapability {
                id: plugin_capability_key(&"P".repeat(21)),
                label: "Pinned parent".into(),
                kind: capabilities::ComposerCapabilityKind::Plugin {
                    plugin_id: "P".repeat(21),
                    expected_revision: 7,
                    icon: None,
                },
            };
            core.composer_intent(ComposerIntent::Domain {
                thread_id: "a".into(),
                draft_id,
                action: ComposerDomainAction::AddCapability {
                    capability: pinned.clone(),
                },
            });
            let identity = open(&core, ComposerPickerKind::Plugins, true);
            core.complete_composer_catalog(
                receiver.try_recv().unwrap(),
                Ok(CatalogResult::Plugins(vec![PluginItem {
                    id: "Q".repeat(21),
                    name: "New parent".into(),
                    version: None,
                    description: None,
                    metadata: Default::default(),
                    enabled: true,
                    allow_implicit_invocation: false,
                    auto_unload: None,
                    resource_usage: None,
                    runtime_status: None,
                    state: "installed".into(),
                    revision: 1,
                    status: "partial".into(),
                    components: vec![],
                    diagnostics: vec![],
                }])),
            );
            let before = core.composer_snapshot("a").unwrap();
            core.composer_catalog_intent(ComposerCatalogIntent::TogglePlugin {
                identity: identity.clone(),
                plugin_id: "Q".repeat(21),
            });
            assert_eq!(
                core.composer_snapshot("a").unwrap().domain().capabilities,
                vec![pinned.clone()]
            );
            let rows = core.composer_catalog_plugin_picker("a", draft_id, "");
            assert!(
                rows.iter()
                    .any(|r| r.plugin_id == "P".repeat(21) && r.selected && r.stale)
            );
            core.composer_catalog_intent(ComposerCatalogIntent::ClosePicker { identity });
            assert_eq!(
                before.domain().capabilities,
                core.composer_snapshot("a").unwrap().domain().capabilities
            );

            let identity = open(&core, ComposerPickerKind::Plugins, true);
            core.composer_catalog_intent(ComposerCatalogIntent::TogglePlugin {
                identity: identity.clone(),
                plugin_id: "Q".repeat(21),
            });
            // Technical capability changes are diagnostic, not a veto of an
            // explicit selection. Disabling the runtime is a structural gate.
            // Both arrive while the picker has a pending addition.
            core.observe_provider_runtime_notification(
                &GatewayNotification::CLIRuntimeStatusChanged(
                    CLIRuntimeStatusChangedNotification {
                        workspace_id: "ws".into(),
                        revision: 2,
                        runtime: runtime(enabled, false, false),
                        removed: false,
                    },
                ),
            );
            assert_eq!(
                crate::plugins::plugin_picker_target_supported(
                    core.composer_snapshot("a")
                        .unwrap()
                        .domain()
                        .capability_target,
                ),
                enabled,
            );
            let result = core.composer_catalog_intent(ComposerCatalogIntent::CommitPicker {
                identity: identity.clone(),
            });
            if enabled {
                assert_eq!(result.outcome(), ClientTransitionOutcome::Changed);
                assert_eq!(
                    core.composer_snapshot("a").unwrap().domain().capabilities[0],
                    pinned
                );
                assert_eq!(
                    core.composer_snapshot("a")
                        .unwrap()
                        .domain()
                        .capabilities
                        .len(),
                    2
                );
            } else {
                assert_eq!(result.outcome(), ClientTransitionOutcome::Rejected);
                assert_eq!(
                    core.composer_snapshot("a").unwrap().domain().capabilities,
                    vec![pinned]
                );
                assert!(
                    core.composer_catalog_snapshot("a")
                        .unwrap()
                        .session
                        .is_some()
                );
                assert!(
                    core.composer_catalog_plugin_picker("a", draft_id, "")
                        .iter()
                        .all(|r| !r.selectable)
                );
                // Both missing pinned and unsupported pending parents remain removable.
                for id in ["P", "Q"] {
                    core.composer_catalog_intent(ComposerCatalogIntent::TogglePlugin {
                        identity: identity.clone(),
                        plugin_id: id.repeat(21),
                    });
                }
                core.composer_catalog_intent(ComposerCatalogIntent::CommitPicker { identity });
                assert!(
                    core.composer_snapshot("a")
                        .unwrap()
                        .domain()
                        .capabilities
                        .is_empty()
                );
            }
        }
    }
    #[test]
    fn persistent_failure_requires_retry_and_equal_observation_does_not_schedule_work() {
        let (core, receiver) = fixture();
        observe(&core, ComposerCatalogKind::Skills, false);
        let first = receiver.try_recv().unwrap();
        core.complete_composer_catalog(first.clone(), Err("persistent".into()));
        let failed = core.composer_catalog_snapshot("a").unwrap();
        for _ in 0..100 {
            assert_eq!(
                observe(&core, ComposerCatalogKind::Skills, false),
                ClientTransitionOutcome::Noop
            );
        }
        assert!(receiver.try_recv().is_err());
        assert!(Arc::ptr_eq(
            &failed,
            &core.composer_catalog_snapshot("a").unwrap()
        ));
        observe(&core, ComposerCatalogKind::Skills, true);
        let retry = receiver.try_recv().unwrap();
        assert_ne!(first.identity.generation, retry.identity.generation);
        core.complete_composer_catalog(first, Ok(CatalogResult::Skills(management())));
        assert_eq!(
            core.composer_catalog_snapshot("a")
                .unwrap()
                .skill_request
                .state,
            ComposerCatalogRequestState::Loading
        );
        core.complete_composer_catalog(retry.clone(), Ok(CatalogResult::Skills(management())));
        let ready = core.composer_catalog_snapshot("a").unwrap();
        core.complete_composer_catalog(retry, Err("duplicate".into()));
        assert!(Arc::ptr_eq(
            &ready,
            &core.composer_catalog_snapshot("a").unwrap()
        ));
    }
    fn save_target(core: &ClientCore, publication: Option<&str>) {
        use pioneer_protocol::{
            gateway_links::{Machine, Space, Status},
            linked_tasks::{ComposerExecutor, ComposerGateway},
        };
        let auth = core.current_auth_ticket();
        let mut store = core.composer_store.lock().unwrap();
        let draft = Arc::make_mut(store.drafts.get_mut("a").unwrap());
        let id = draft.draft_id();
        let t = &mut draft.targets;
        t.discovery_ticket = Some(auth);
        t.editing = true;
        t.gateway = publication.map(|_| "B".to_string());
        t.workspace = publication.map(String::from);
        if let Some(workspace) = publication {
            t.gateways = vec![ComposerGateway {
                machine: Machine {
                    id: "B".into(),
                    name: "Remote".into(),
                    os: "macos".into(),
                },
                status: Status::Online,
                supported: true,
                resources: true,
            }];
            t.spaces = vec![Space {
                id: workspace.into(),
                name: "Project".into(),
            }];
            t.executors = vec![ComposerExecutor {
                identity: AgentIdentityId::new("A12345678901234567890").unwrap(),
                name: "API".into(),
                runtime_tools: None,
                executor: AgentToolExecutorModels {
                    provider_id: "p".into(),
                    display_name: "p".into(),
                    backend: AgentToolBackendKind::Api,
                    models: vec![],
                    default_model_id: None,
                    unavailable_reason: None,
                },
            }];
        }
        drop(store);
        core.choose_composer_target("a", id, super::super::target::TargetAction::Save);
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .targets
                .saved
                .as_ref()
                .map(|x| x.pair.publication_id.as_str()),
            publication
        );
    }

    #[test]
    fn confirmed_target_change_retires_selection_picker_and_pending_pages_even_after_return() {
        let (core, receiver) = fixture();
        let session = open(&core, ComposerPickerKind::Skills, false);
        let stale = receiver.try_recv().unwrap();
        let draft = core.composer_snapshot("a").unwrap();
        let mut store = core.composer_store.lock().unwrap();
        let active = Arc::make_mut(store.drafts.get_mut("a").unwrap());
        active.draft.text = "keep me".into();
        active.draft.domain.skill_selections = vec![selection('A')];
        drop(store);
        save_target(&core, Some("project"));
        let remote = core.composer_snapshot("a").unwrap();
        assert!(remote.domain().skill_selections.is_empty());
        assert_eq!(remote.draft.text, "keep me");
        assert_eq!(remote.draft_id(), draft.draft_id());
        assert!(!remote.targets.ready(remote.domain()));
        assert!(
            core.composer_catalog_snapshot("a")
                .unwrap()
                .session
                .is_none()
        );
        let mut store = core.composer_store.lock().unwrap();
        Arc::make_mut(store.drafts.get_mut("a").unwrap())
            .draft
            .domain
            .skill_selections = vec![selection('B')];
        drop(store);
        save_target(&core, Some("project"));
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .skill_selections,
            vec![selection('B')]
        );
        save_target(&core, Some("test"));
        assert!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .skill_selections
                .is_empty()
        );
        save_target(&core, None);
        let fresh = open(&core, ComposerPickerKind::Skills, false);
        assert_ne!(session, fresh);
        assert!(!core.catalog_work_current(&stale));
        core.complete_composer_catalog(stale, Ok(CatalogResult::Skills(management())));
        core.composer_catalog_intent(ComposerCatalogIntent::ToggleSkill {
            identity: session,
            selection: selection('A'),
        });
        let catalog = core.composer_catalog_snapshot("a").unwrap();
        assert!(catalog.skills.standalone.is_empty());
        assert_eq!(catalog.session.as_ref().unwrap().identity, fresh);
        assert!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .skill_selections
                .is_empty()
        );
    }

    #[test]
    fn deferred_selection_is_owned_by_client_and_only_commit_changes_the_draft() {
        let (core, receiver) = fixture();
        let identity = open(&core, ComposerPickerKind::Skills, true);
        core.complete_composer_catalog(
            receiver.try_recv().unwrap(),
            Ok(CatalogResult::Skills(management())),
        );
        let draft = core.composer_snapshot("a").unwrap();
        core.composer_catalog_intent(ComposerCatalogIntent::ToggleSkill {
            identity: identity.clone(),
            selection: selection('B'),
        });
        assert!(Arc::ptr_eq(&draft, &core.composer_snapshot("a").unwrap()));
        core.composer_catalog_intent(ComposerCatalogIntent::ClosePicker {
            identity: identity.clone(),
        });
        let next = open(&core, ComposerPickerKind::Skills, true);
        assert_ne!(identity, next);
        assert_eq!(
            core.composer_catalog_intent(ComposerCatalogIntent::ToggleSkill {
                identity,
                selection: selection('A')
            })
            .outcome(),
            ClientTransitionOutcome::Noop
        );
        core.composer_catalog_intent(ComposerCatalogIntent::ToggleSkill {
            identity: next.clone(),
            selection: selection('B'),
        });
        core.composer_catalog_intent(ComposerCatalogIntent::CommitPicker {
            identity: next.clone(),
        });
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .skill_selections,
            vec![selection('B')]
        );
        assert_eq!(
            core.composer_catalog_intent(ComposerCatalogIntent::CommitPicker { identity: next })
                .outcome(),
            ClientTransitionOutcome::Noop
        );
    }
    #[test]
    fn immediate_selection_uses_domain_identity_after_catalog_reordering() {
        let (core, receiver) = fixture();
        let identity = open(&core, ComposerPickerKind::Skills, false);
        core.complete_composer_catalog(
            receiver.try_recv().unwrap(),
            Ok(CatalogResult::Skills(management())),
        );
        core.composer_catalog_intent(ComposerCatalogIntent::ToggleSkill {
            identity: identity.clone(),
            selection: selection('B'),
        });
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .skill_selections,
            vec![selection('B')]
        );
        observe(&core, ComposerCatalogKind::Skills, true);
        let mut reordered = management();
        reordered.standalone.reverse();
        core.complete_composer_catalog(
            receiver.try_recv().unwrap(),
            Ok(CatalogResult::Skills(reordered)),
        );
        core.composer_catalog_intent(ComposerCatalogIntent::ToggleSkill {
            identity,
            selection: selection('B'),
        });
        assert!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .skill_selections
                .is_empty()
        );
    }
    #[test]
    fn mcp_catalog_prefetch_and_selection_share_canonical_rows() {
        let (core, receiver) = fixture();
        let identity = open(&core, ComposerPickerKind::Mcp, false);
        core.complete_composer_catalog(
            receiver.try_recv().unwrap(),
            Ok(CatalogResult::Servers(
                vec![server(false)],
                vec!["server".into()],
            )),
        );
        let tools = receiver.try_recv().unwrap();
        assert_eq!(
            tools.kind,
            ComposerCatalogKind::McpTools {
                server_id: "server".into()
            }
        );
        core.complete_composer_catalog(tools, Ok(CatalogResult::Tools(vec![server(true)])));
        core.composer_catalog_intent(ComposerCatalogIntent::ToggleMcp {
            identity: identity.clone(),
            key: "tool".into(),
        });
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .capabilities
                .len(),
            1
        );
        core.composer_catalog_intent(ComposerCatalogIntent::ToggleMcp {
            identity: identity.clone(),
            key: "server".into(),
        });
        assert_eq!(
            core.composer_snapshot("a")
                .unwrap()
                .domain()
                .capabilities
                .len(),
            1
        );
        assert!(matches!(
            core.composer_snapshot("a").unwrap().domain().capabilities[0].kind,
            capabilities::ComposerCapabilityKind::McpServer { .. }
        ));
        assert_eq!(
            core.composer_catalog_intent(ComposerCatalogIntent::ToggleMcp {
                identity,
                key: "missing".into()
            })
            .outcome(),
            ClientTransitionOutcome::Rejected
        );
    }
    #[test]
    fn picker_reads_finish_after_background_identity_refresh_in_both_shell_modes() {
        for deferred in [false, true] {
            for fail in [false, true] {
                let (core, receiver) = fixture();
                let identity = open(&core, ComposerPickerKind::Mcp, deferred);
                let work = receiver.try_recv().unwrap();
                let before = core.current_auth_ticket();
                // A routine auth/me read advances its request ticket even if
                // the transport fails. It does not change the session or policy.
                let _ = core.refresh_current_auth();
                assert_eq!(core.current_auth_ticket(), before);
                core.complete_composer_catalog(
                    work,
                    if fail {
                        Err("synthetic read failure".into())
                    } else {
                        Ok(CatalogResult::Servers(vec![server(false)], vec![]))
                    },
                );
                let publication = core.composer_catalog_snapshot("a").unwrap();
                assert_eq!(publication.session.as_ref().unwrap().identity, identity);
                if fail {
                    assert!(matches!(
                        publication.mcp_request.state,
                        ComposerCatalogRequestState::Failed { .. }
                    ));
                } else {
                    assert_eq!(
                        publication.mcp_request.state,
                        ComposerCatalogRequestState::Ready
                    );
                    assert_eq!(publication.mcp_servers.len(), 1);
                    observe(
                        &core,
                        ComposerCatalogKind::McpTools {
                            server_id: server(false).server_id,
                        },
                        false,
                    );
                    let tools = receiver.try_recv().unwrap();
                    let _ = core.refresh_current_auth();
                    core.complete_composer_catalog(
                        tools,
                        Ok(CatalogResult::Tools(vec![server(true)])),
                    );
                    let publication = core.composer_catalog_snapshot("a").unwrap();
                    assert_eq!(publication.mcp_tools.len(), 1);
                    assert!(
                        publication
                            .tool_requests
                            .values()
                            .all(|r| r.state == ComposerCatalogRequestState::Ready)
                    );
                }
            }
        }
    }

    #[test]
    fn cancelled_wrong_draft_and_unmounted_requests_cannot_restore_a_catalog() {
        for plugins in [false, true] {
            let scenarios = if plugins { 11 } else { 9 };
            for scenario in 0..scenarios {
                let (core, receiver) = fixture();
                let scope = ClientScope::ComposerCatalog {
                    thread_id: "a".into(),
                };
                let lease = core.subscribe(scope.clone(), std::num::NonZeroUsize::new(8).unwrap());
                let session = if plugins {
                    Some(open(&core, ComposerPickerKind::Plugins, true))
                } else {
                    observe(&core, ComposerCatalogKind::Skills, false);
                    None
                };
                let work = receiver.try_recv().unwrap();
                if plugins {
                    core.refresh_plugin_publication("ws");
                    core.refresh_plugin_publication("ws");
                    assert!(receiver.try_recv().is_err());
                }
                match scenario {
                    0 => {
                        core.composer_intent(ComposerIntent::Clear {
                            thread_id: "a".into(),
                            draft_id: work.identity.draft_id,
                        });
                    }
                    1 => drop(lease),
                    2 => core.composer_catalog_demand_changed(&scope, ClientDemand::Suspended),
                    3 => {
                        core.composer_intent(ComposerIntent::ClearAll);
                    }
                    4 => core.clear_authorization_projections(),
                    5 => core.remove_thread_store("a"),
                    6 => core.shutdown(),
                    7 => core.invalidate_authorization_revision(2),
                    8 => core.begin_authorization_epoch(Some(("replacement".into(), 2))),
                    9 => {
                        core.composer_catalog_intent(ComposerCatalogIntent::ClosePicker {
                            identity: session.clone().unwrap(),
                        });
                    }
                    _ => {
                        core.composer_catalog_intent(ComposerCatalogIntent::CommitPicker {
                            identity: session.clone().unwrap(),
                        });
                    }
                }
                let before = core.composer_catalog_snapshot("a");
                let result = || {
                    if plugins {
                        Ok(CatalogResult::Plugins(vec![]))
                    } else {
                        Ok(CatalogResult::Skills(management()))
                    }
                };
                core.complete_composer_catalog(work.clone(), result());
                assert_eq!(
                    before,
                    core.composer_catalog_snapshot("a"),
                    "plugins={plugins}, scenario={scenario}"
                );
                assert!(receiver.try_recv().is_err()); // Cancellation cannot resurrect the obligation.
                if plugins && scenario >= 9 {
                    // A new session must not inherit the old generation's dirty bit.
                    let identity = open(&core, ComposerPickerKind::Plugins, true);
                    assert_ne!(Some(identity), session);
                    let fresh = receiver.try_recv().unwrap();
                    let pending = core.composer_catalog_snapshot("a").unwrap();
                    core.complete_composer_catalog(work, result());
                    assert!(Arc::ptr_eq(
                        &pending,
                        &core.composer_catalog_snapshot("a").unwrap()
                    ));
                    core.complete_composer_catalog(fresh, result());
                    assert_eq!(
                        core.composer_catalog_snapshot("a")
                            .unwrap()
                            .plugin_request
                            .state,
                        ComposerCatalogRequestState::Ready
                    );
                    assert!(receiver.try_recv().is_err());
                }
            }
        }
    }
    // NOT_RUN / NOT_COMPILED. Apps picker cannot replace another domain's pins.
    #[test]
    fn app_picker_commits_only_apps_and_rejects_plugin_toggle() {
        fn row(id: &str) -> pioneer_protocol::PluginItem {
            serde_json::from_value(serde_json::json!({"id":id.repeat(21),"name":"parent","version":null,"description":null,"enabled":true,"state":"installed","revision":7,"status":"installed","components":[],"diagnostics":[]})).unwrap()
        }
        let (core, receiver) = fixture();
        let plugin = row("P");
        let app = row("A");
        let identity = open(&core, ComposerPickerKind::Plugins, false);
        core.complete_composer_catalog(
            receiver.try_recv().unwrap(),
            Ok(CatalogResult::Plugins(vec![plugin.clone()])),
        );
        core.composer_catalog_intent(ComposerCatalogIntent::TogglePlugin {
            identity: identity.clone(),
            plugin_id: plugin.id.clone(),
        });
        core.composer_catalog_intent(ComposerCatalogIntent::ClosePicker { identity });
        let identity = open(&core, ComposerPickerKind::Apps, true);
        core.complete_composer_catalog(
            receiver.try_recv().unwrap(),
            Ok(CatalogResult::Apps(vec![app.clone()])),
        );
        assert_eq!(
            core.composer_catalog_intent(ComposerCatalogIntent::TogglePlugin {
                identity: identity.clone(),
                plugin_id: plugin.id.clone()
            })
            .outcome(),
            ClientTransitionOutcome::Rejected
        );
        core.composer_catalog_intent(ComposerCatalogIntent::ToggleApp {
            identity: identity.clone(),
            app_id: app.id.clone(),
        });
        core.composer_catalog_intent(ComposerCatalogIntent::CommitPicker { identity });
        let draft = core.composer_snapshot("a").unwrap();
        let selected = &draft.domain().capabilities;
        assert_eq!(selected.len(), 2);
        assert!(selected.iter().any(|c|matches!(&c.kind,capabilities::ComposerCapabilityKind::Plugin{plugin_id,expected_revision:7,..} if plugin_id==&plugin.id)));
        assert!(selected.iter().any(|c|matches!(&c.kind,capabilities::ComposerCapabilityKind::App{app_id,expected_revision:7,..} if app_id==&app.id)));
        assert!(receiver.try_recv().is_err());
    }
}

#[cfg(any(test, feature = "test-support"))]
impl ClientMutationAuthority {
    pub fn accept_composer_catalog_for_test(
        &self,
        core: &ClientCore,
        thread: &str,
        skills: SkillManagementProjection,
        servers: Vec<SelectableMcpCapability>,
        tools: Vec<SelectableMcpCapability>,
    ) {
        let mut store = core.composer_store.lock().unwrap();
        let draft = store
            .drafts
            .get(thread)
            .expect("composer fixture")
            .draft_id();
        let mut next = store
            .catalogs
            .get(thread)
            .filter(|p| p.draft_id == draft)
            .map(|p| (**p).clone())
            .unwrap_or_else(|| ComposerCatalogPublication::new(thread, draft));
        next.skills = skills;
        next.mcp_servers = servers;
        next.mcp_tools = tools;
        next.skill_request.state = ComposerCatalogRequestState::Ready;
        next.mcp_request.state = ComposerCatalogRequestState::Ready;
        core.publish_composer_catalog(&mut store, next);
    }
}
