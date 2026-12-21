use super::*;
use pioneer_client::{
    navigation::SemanticDestination, state::client_state::GatewayConnectionState,
};

impl PackageCatalogView {
    pub fn new(
        client: Arc<ClientCore>,
        registrar: Arc<dyn ClientBindingRegistrar>,
        component_details: PluginComponentDetailsFactory,
        window: &mut Window,
        cx: &mut App,
    ) -> Entity<Self> {
        cx.new(|cx| {
            let binding = CatalogBinding::new(registrar.clone());
            let mut changed = binding.watch();
            let publications = cx.spawn(async move |view: WeakEntity<Self>, cx| {
                while changed.changed().await.is_ok() {
                    if view
                        .update(cx, |view, cx| view.sync_publications(cx))
                        .is_err()
                    {
                        break;
                    }
                }
            });
            let upload = PluginUploadView::new(client.clone(), registrar, cx);
            let upload_changes = cx.subscribe(
                &upload,
                |view: &mut Self, upload, _: &UploadVisibility, cx| {
                    let publication = upload.read(cx).publication().cloned();
                    view.sync_upload(publication, cx);
                },
            );
            let mut view = Self {
                kind: pioneer_client::plugins::PackageKind::Plugin,
                marketplace: Default::default(),
                usage: Default::default(),
                completed_install: None,
                client,
                binding,
                input: Arc::new(PluginPublication::default()),
                plugin_images: pioneer_desktop_foundation::ImageViews::new()
                    .placeholder("icons/box.svg"),
                workspace: None,
                connection: 0,
                authorization: None,
                window_active: false,
                demand: None,
                skills_demand: None,
                mcp_demand: None,
                demand_key: None,
                selected: None,
                source_picker: None,
                upload,
                applying_update: None,
                preview_dismissed: false,
                presentation_error: None,
                restore_confirmation: None,
                sidebar_width: px(0.),
                route_child: None,
                component_details,
                child_details: None,
                child_locator: None,
                window: window.window_handle(),
                child_sync_pending: false,
                _publications: publications,
                _upload_changes: upload_changes,
            };
            view.sync_publications(cx);
            view
        })
    }

    pub fn set_sidebar_width(&mut self, width: Pixels, cx: &mut Context<Self>) {
        if self.sidebar_width != width {
            self.sidebar_width = width;
            cx.notify();
        }
        if let Some(child) = &self.child_details {
            (child.set_sidebar_width)(width, self.window_active, cx);
        }
    }

    pub fn set_window_active(&mut self, active: bool, cx: &mut Context<Self>) {
        if self.window_active != active {
            self.window_active = active;
            if let Some(child) = &self.child_details {
                (child.set_sidebar_width)(self.sidebar_width, active, cx);
            }
            self.sync_publications(cx);
        }
    }

    fn sync_demand(&mut self) {
        let navigation = self.client.navigation_snapshot();
        let session = self.client.gateway_session();
        let connected = session
            .status
            .as_ref()
            .is_some_and(|status| status.connection_state == GatewayConnectionState::Connected);
        let wanted = (self.window_active
            && connected
            && navigation.destination().package_kind() == Some(self.kind))
        .then(|| {
            self.workspace.as_ref().map(|workspace| {
                (
                    workspace.clone(),
                    self.selected.clone(),
                    self.connection,
                    self.client.plugins_management_allowed(workspace),
                    self.selected.is_some() && self.route_child.is_none(),
                )
            })
        })
        .flatten();
        if self.demand_key != wanted {
            self.demand = None;
            self.skills_demand = None;
            self.mcp_demand = None;
            self.demand_key = wanted.clone();
            if let Some((workspace, selected, _, _, overview)) = wanted {
                // The visible overview owns catalog leases for its native cards.
                // A child page retains its own detail demand instead.
                if overview {
                    self.skills_demand = Some(self.client.acquire_skills_demand(&workspace, None));
                    self.mcp_demand = Some(self.client.acquire_mcp_demand(&workspace, None));
                }
                self.demand = Some(self.client.packages(self.kind).acquire_plugin_demand(
                    &self.client,
                    &workspace,
                    selected.as_deref(),
                ));
            }
        }
    }

    pub(super) fn sync_publications(&mut self, cx: &mut Context<Self>) {
        if let Some(kind) = self
            .client
            .navigation_snapshot()
            .destination()
            .package_kind()
        {
            if kind != self.kind {
                self.kind = kind;
                self.completed_install = None;
                self.demand = None;
                self.skills_demand = None;
                self.mcp_demand = None;
                self.demand_key = None;
                self.selected = None;
                self.route_child = None;
                if let Some(child) = self.child_details.take() {
                    (child.set_sidebar_width)(self.sidebar_width, false, cx);
                }
                self.child_locator = None;
                self.restore_confirmation = None;
                self.source_picker = None;
                self.applying_update = None;
                self.presentation_error = None;
                self.preview_dismissed = false;
                self.upload.update(cx, |upload, cx| upload.clear(cx));
                self.input = Arc::new(PluginPublication::default());
                self.plugin_images = pioneer_desktop_foundation::ImageViews::new();
                if kind == pioneer_client::plugins::PackageKind::Plugin {
                    self.plugin_images = self.plugin_images.clone().placeholder("icons/box.svg");
                }
                cx.notify();
            }
        }
        let workspace = self
            .client
            .navigation_snapshot()
            .workspace_id()
            .map(str::to_owned);
        let connection = self.client.authorization_connection_generation();
        let authorization = self.client.authorization_permissions_epoch();
        if self.workspace != workspace
            || self.connection != connection
            || self.authorization != authorization
        {
            self.demand = None;
            self.skills_demand = None;
            self.mcp_demand = None;
            self.demand_key = None;
            self.marketplace = Default::default();
            self.workspace = workspace;
            self.completed_install = None;
            self.connection = connection;
            self.authorization = authorization;
            self.selected = None;
            if let Some(child) = self.child_details.take() {
                (child.set_sidebar_width)(self.sidebar_width, false, cx);
            }
            self.child_locator = None;
            self.restore_confirmation = None;
            self.source_picker = None;
            self.applying_update = None;
            self.presentation_error = None;
            self.upload.update(cx, |upload, cx| upload.clear(cx));
            self.input = Arc::new(PluginPublication::default());
            cx.notify();
        }
        let mut scopes = vec![
            ClientScope::Navigation,
            ClientScope::Session,
            ClientScope::Administration { workspace_id: None },
        ];
        if let Some(workspace) = &self.workspace {
            scopes.push(ClientScope::Administration {
                workspace_id: Some(workspace.clone()),
            });
            scopes.push(self.client.packages(self.kind).scope(workspace.clone()));
            if self.window_active
                && self
                    .client
                    .navigation_snapshot()
                    .destination()
                    .package_details()
                    .is_some_and(|(kind, _, child)| kind == self.kind && child.is_none())
            {
                scopes.push(ClientScope::Skills {
                    workspace_id: Some(workspace.clone()),
                });
                scopes.push(ClientScope::Mcp {
                    workspace_id: Some(workspace.clone()),
                });
            }
        }
        self.binding.set_scopes(&scopes);
        let navigation = self.client.navigation_snapshot();
        let in_apps = navigation.destination().package_kind()
            == Some(pioneer_client::plugins::PackageKind::App);
        if in_apps != self.marketplace.in_apps {
            self.marketplace.in_apps = in_apps;
            self.marketplace.visible = false;
            self.marketplace.tab_selected = false;
        }
        let (selected, child) = navigation
            .destination()
            .package_details()
            .filter(|(kind, _, _)| *kind == self.kind)
            .map(|(_, id, child)| (Some(id.to_owned()), child.cloned()))
            .unwrap_or((None, None));
        if self.selected != selected || self.route_child != child {
            self.marketplace.choose_after_repair = None;
            self.marketplace.diagnostics = None;
            self.selected = selected;
            self.route_child = child;
            if let Some(child) = self.child_details.take() {
                (child.set_sidebar_width)(self.sidebar_width, false, cx);
            }
            self.child_locator = None;
            self.restore_confirmation = None;
            cx.notify();
        }
        self.sync_demand();
        let next = self
            .workspace
            .as_ref()
            .and_then(|workspace| {
                if let Some(id) = &self.selected {
                    return self
                        .client
                        .packages(self.kind)
                        .plugin_details_publication(workspace, id)
                        .map(|mut p| {
                            // Catalog read and command failures have distinct owners.
                            p.error = self
                                .client
                                .snapshot(&self.client.packages(self.kind).scope(workspace.clone()))
                                .and_then(|p| p.snapshot().payload::<PluginPublication>())
                                .and_then(|p| p.error.clone());
                            Arc::new(p)
                        });
                }
                self.client
                    .snapshot(&self.client.packages(self.kind).scope(workspace.clone()))
                    .and_then(|publication| publication.snapshot().payload::<PluginPublication>())
            })
            .filter(|publication| {
                publication.connection_id == self.client.gateway_session().startup.connection_id
            })
            .unwrap_or_else(|| Arc::new(PluginPublication::default()));
        let changed = self.input.connection_id != next.connection_id
            || self.input.plugin_id != next.plugin_id
            || self.input.plugins != next.plugins
            || self.input.details != next.details
            || self.input.skills != next.skills
            || self.input.mcp != next.mcp
            || self.input.loaded != next.loaded
            || self.input.busy != next.busy
            || self.input.managing != next.managing
            || self.input.error != next.error
            || self.input.operations != next.operations;
        if matches!(navigation.destination(), SemanticDestination::Apps)
            && !self.marketplace.tab_selected
            && next.loaded
            && next.error.is_none()
        {
            self.marketplace.select_tab(next.plugins.is_empty());
            cx.notify();
        }
        let refresh_store = self.kind == pioneer_client::plugins::PackageKind::App
            && next.loaded
            && next.error.is_none()
            && !self
                .input
                .plugins
                .iter()
                .map(|app| {
                    (
                        &app.id,
                        app.revision,
                        &app.state,
                        &app.status,
                        &app.diagnostics,
                    )
                })
                .eq(next.plugins.iter().map(|app| {
                    (
                        &app.id,
                        app.revision,
                        &app.state,
                        &app.status,
                        &app.diagnostics,
                    )
                }));
        self.input = next;
        self.sync_resource_usage(cx);
        if refresh_store {
            self.invalidate_marketplace(cx);
        } else if self.marketplace.visible
            && self.selected.is_none()
            && (self.marketplace.refresh_queued
                || (!self.marketplace.loaded && !self.marketplace.catalog_failed))
        {
            self.fetch_marketplace(cx);
        }
        if self.kind == pioneer_client::plugins::PackageKind::App {
            let installed = self.upload.read(cx).publication().and_then(|upload| {
                if upload.target != SkillUploadTarget::AppPreview
                    || self.completed_install == Some(upload.operation_id)
                {
                    return None;
                }
                self.input
                    .operations
                    .get(&format!("upload:{}", upload.operation_id))
                    .and_then(|operation| operation.result.as_ref())
                    .and_then(|result| result.plugin.as_ref())
                    .map(|app| (upload.operation_id, app.id.clone()))
            });
            if let Some((operation, id)) = installed {
                self.completed_install = Some(operation);
                self.select_plugin(Some(id), cx);
                return;
            }
        }
        let icons = self
            .input
            .plugins
            .iter()
            .chain(self.input.details.iter())
            .filter(|_| self.demand.is_some() && self.route_child.is_none())
            .flat_map(|p| {
                p.metadata.logo.iter().cloned().chain(
                    p.metadata
                        .app
                        .iter()
                        .filter_map(|a| a.icon.as_ref())
                        .flat_map(|i| [i.light.clone(), i.dark.clone()]),
                )
            })
            .collect::<Vec<_>>();
        self.plugin_images.reconcile(icons, cx);
        // Navigate only after the selected parent's acknowledged removal. A
        // missing row during a refresh is not proof that deletion completed.
        if self.operation().is_some_and(|operation| {
            !operation.busy
                && operation
                    .result
                    .as_ref()
                    .is_some_and(|result| result.removed)
        }) {
            self.select_plugin(None, cx);
            return;
        }
        if let Some((id, generation)) = self.marketplace.choose_after_repair.clone() {
            let operation = self
                .input
                .operations
                .get(&id)
                .filter(|o| o.generation == generation);
            if !operation.is_some_and(|o| o.busy) {
                self.marketplace.choose_after_repair = None;
                if let Some(restored) = operation
                    .filter(|o| !o.uncertain && o.error.is_none())
                    .and_then(|o| o.result.as_ref())
                    .and_then(|r| r.plugin.as_ref())
                    .filter(|p| p.id == id && matches!(p.state.as_str(), "installed" | "retained"))
                    && self
                        .selected_plugin()
                        .is_some_and(|p| p.id == id && p.revision == restored.revision)
                {
                    self.pick_source(
                        SkillUploadTarget::AppUpdatePreview {
                            app_id: id,
                            expected_revision: restored.revision,
                        },
                        cx,
                    );
                }
            }
        }
        self.sync_agent_waits(cx);
        self.sync_update_upload(cx);
        self.schedule_child_sync(cx);
        if changed {
            cx.notify();
        }
    }

    fn sync_update_upload(&mut self, cx: &mut Context<Self>) {
        let (Some((parent, operation)), Some(workspace)) = (&self.applying_update, &self.workspace)
        else {
            return;
        };
        let Some(upload) = self.client.skill_upload_snapshot(workspace, *operation) else {
            return;
        };
        let exact = matches!(&upload.target, SkillUploadTarget::PluginUpdatePreview { plugin_id, .. } | SkillUploadTarget::AppUpdatePreview {app_id:plugin_id,..} if plugin_id == parent);
        if exact
            && self.kind == pioneer_client::plugins::PackageKind::App
            && self
                .input
                .operations
                .get(parent)
                .is_some_and(|o| !o.busy && (o.error.is_some() || o.uncertain))
        {
            // Keep the exact upload available on this App, but release the picker.
            self.applying_update = None;
            cx.notify();
            return;
        }
        // Only consumption of this exact preview acknowledges its Apply. A
        // selected parent's older result cannot establish this upload's outcome.
        if exact
            && upload.state == SkillUploadState::Succeeded
            && !upload.mutation_uncertain
            && upload.plugin_update_preview.is_none()
            && self.input.operations.get(parent).is_none_or(|o| !o.busy)
        {
            self.applying_update = None;
            self.upload.update(cx, |view, cx| view.clear(cx));
            cx.notify();
        }
    }

    fn schedule_child_sync(&mut self, cx: &mut Context<Self>) {
        if self.child_sync_pending {
            return;
        }
        self.child_sync_pending = true;
        let window = self.window;
        let owner = cx.weak_entity();
        cx.defer(move |cx| {
            let _ = window.update(cx, |_, window, cx| {
                let _ = owner.update(cx, |view, cx| {
                    view.child_sync_pending = false;
                    view.sync_child_surface(window, cx);
                });
            });
        });
    }

    fn sync_child_surface(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        // A deferred callback always resolves the latest publication/route, not
        // a captured member that may have been restored with a new native ID.
        let navigation = self.client.navigation_snapshot();
        let wanted = self.workspace.as_ref().and_then(|workspace| {
            if navigation.workspace_id() != Some(workspace.as_str()) {
                return None;
            }
            let (kind, plugin_id, Some(key)) = navigation.destination().package_details()? else {
                return None;
            };
            if kind != self.kind {
                return None;
            }
            let parent = self
                .client
                .packages(self.kind)
                .plugin_details_publication(workspace, plugin_id)?
                .details?;
            let member = parent
                .components
                .into_iter()
                .find(|c| c.kind == key.kind && c.member_key == key.member_key)?;
            let native = match member.kind.as_str() {
                "mcp" => member.mcp_installation_id.clone()?,
                "skill" => member.skill_id.as_ref()?.to_string(),
                _ => return None,
            };
            Some((
                (
                    workspace.clone(),
                    plugin_id.to_owned(),
                    key.kind.clone(),
                    key.member_key.clone(),
                    native,
                ),
                member,
            ))
        });
        let locator = wanted.as_ref().map(|(locator, _)| locator.clone());
        if self.child_locator == locator {
            return;
        }
        if let Some(child) = self.child_details.take() {
            (child.set_sidebar_width)(self.sidebar_width, false, cx);
        }
        self.child_locator = locator;
        if let Some(((workspace, parent, _, _, _), member)) = wanted {
            self.child_details =
                (self.component_details)(self.kind, &workspace, &parent, &member, window, cx);
            if let Some(child) = &self.child_details {
                (child.set_sidebar_width)(self.sidebar_width, self.window_active, cx);
            }
        }
        cx.notify();
    }

    pub(super) fn selected_plugin(&self) -> Option<&PluginItem> {
        let selected = self.selected.as_ref()?;
        self.input
            .details
            .as_ref()
            .filter(|plugin| &plugin.id == selected)
            .or_else(|| {
                self.input
                    .plugins
                    .iter()
                    .find(|plugin| &plugin.id == selected)
            })
    }

    pub(super) fn select_plugin(&mut self, selected: Option<String>, cx: &mut Context<Self>) {
        self.client.navigate(
            pioneer_client::navigation::NavigationIntent::Navigate {
                destination: selected.map_or(
                    if self.kind == pioneer_client::plugins::PackageKind::App {
                        SemanticDestination::Apps
                    } else {
                        SemanticDestination::Plugins
                    },
                    |id| SemanticDestination::package(self.kind, id, None),
                ),
            },
            None,
        );
        self.sync_publications(cx);
        cx.notify();
    }

    pub(super) fn send_intent(&mut self, intent: PluginIntent, cx: &mut Context<Self>) {
        if let Some(workspace) = &self.workspace {
            let applying_update = match &intent {
                PluginIntent::ApplyUpdate {
                    upload_operation, ..
                } => self
                    .upload
                    .read(cx)
                    .publication()
                    .and_then(|p| match &p.target {
                        SkillUploadTarget::PluginUpdatePreview { plugin_id, .. }
                        | SkillUploadTarget::AppUpdatePreview {
                            app_id: plugin_id, ..
                        } if p.operation_id == *upload_operation => {
                            Some((plugin_id.clone(), *upload_operation))
                        }
                        _ => None,
                    }),
                _ => None,
            };
            if self.connection != self.client.authorization_connection_generation()
                || self.authorization != self.client.authorization_permissions_epoch()
                || !self.connected()
            {
                self.set_presentation_error(Some(t!("plugins.change_failed").to_string()));
                cx.notify();
                return;
            }
            let parent = match &intent {
                PluginIntent::Mutate { plugin_id, .. }
                | PluginIntent::SetEnabled { plugin_id, .. } => Some(plugin_id.clone()),
                PluginIntent::Observe { plugin_id } => plugin_id.clone(),
                PluginIntent::Install { .. } => None,
                PluginIntent::ApplyUpdate { .. } => {
                    self.upload
                        .read(cx)
                        .publication()
                        .and_then(|p| match &p.target {
                            SkillUploadTarget::PluginUpdatePreview { plugin_id, .. }
                            | SkillUploadTarget::AppUpdatePreview {
                                app_id: plugin_id, ..
                            } => Some(plugin_id.clone()),
                            _ => None,
                        })
                }
                _ => self.selected.clone(),
            };
            let submitted = if self.kind == pioneer_client::plugins::PackageKind::App {
                match &intent {
                    PluginIntent::ApplyUpdate {
                        upload_operation, ..
                    } => self
                        .upload
                        .read(cx)
                        .publication()
                        .filter(|p| p.operation_id == *upload_operation && !p.mutation_uncertain)
                        .and_then(|p| match &p.target {
                            SkillUploadTarget::AppUpdatePreview {
                                app_id,
                                expected_revision,
                            } => Some((app_id.clone(), *expected_revision, intent.clone())),
                            _ => None,
                        }),
                    PluginIntent::Mutate {
                        plugin_id,
                        expected_revision,
                        intent: pioneer_protocol::PluginManagementIntent::Continue,
                    } => Some((plugin_id.clone(), *expected_revision, intent.clone())),
                    _ => None,
                }
            } else {
                None
            };
            let transition = if let Some(id) = &parent {
                self.client
                    .packages(self.kind)
                    .plugin_intent_for(workspace, id, intent)
            } else {
                self.client
                    .packages(self.kind)
                    .plugin_intent(workspace, intent)
            };
            self.set_presentation_error(
                matches!(
                    transition.outcome(),
                    pioneer_client::core::ClientTransitionOutcome::Rejected
                        | pioneer_client::core::ClientTransitionOutcome::Stale
                )
                .then(|| t!("plugins.change_failed").to_string()),
            );
            cx.notify();
            if transition.outcome() == pioneer_client::core::ClientTransitionOutcome::Changed {
                if let Some((id, revision, request)) = submitted
                    && let Some(generation) =
                        transition
                            .changes()
                            .publications()
                            .iter()
                            .find_map(|change| {
                                let publication =
                                    change.snapshot().payload::<PluginPublication>()?;
                                Some(publication.operations.get(&id)?.generation)
                            })
                {
                    self.marketplace
                        .submitted_updates
                        .insert(id, (generation, revision, request));
                }
                if applying_update.is_some() {
                    self.applying_update = applying_update;
                }
            }
            self.sync_publications(cx);
        }
    }

    pub(super) fn refresh(&mut self, cx: &mut Context<Self>) {
        self.send_intent(
            PluginIntent::Observe {
                plugin_id: self.selected.clone(),
            },
            cx,
        );
    }

    pub(super) fn connected(&self) -> bool {
        self.client
            .gateway_session()
            .status
            .as_ref()
            .is_some_and(|s| s.connection_state == GatewayConnectionState::Connected)
    }
    fn operation(&self) -> Option<&pioneer_client::packages::runtime::PluginOperationPublication> {
        self.selected
            .as_ref()
            .and_then(|id| self.input.operations.get(id))
    }
    pub(super) fn readable(&self) -> bool {
        self.workspace
            .as_deref()
            .and_then(|workspace| self.client.authorization_snapshot(Some(workspace), None))
            .is_some_and(|a| {
                let p = pioneer_client::authorization::principal_presentation_capabilities(&a);
                p.can_manage_capabilities || (p.can_use_skills && p.can_use_mcp)
            })
    }
    pub(super) fn access_label(&self) -> String {
        let known = self
            .workspace
            .as_deref()
            .and_then(|w| self.client.authorization_snapshot(Some(w), None))
            .is_some();
        t!(if known {
            "plugins.forbidden"
        } else {
            "plugins.unavailable"
        })
        .to_string()
    }
    pub(super) fn missing_parent_label(&self) -> String {
        if !self.connected() {
            return t!("plugins.offline").to_string();
        }
        if !self.readable() {
            return self.access_label();
        }
        if self.input.error.is_some() {
            return t!(if self.kind == pioneer_client::plugins::PackageKind::App {
                "apps.error"
            } else {
                "plugins.error"
            })
            .to_string();
        }
        if self.initial_loading() {
            return t!(if self.kind == pioneer_client::plugins::PackageKind::App {
                "apps.loading"
            } else {
                "plugins.loading"
            })
            .to_string();
        }
        t!("plugins.unavailable").to_string()
    }
    pub(super) fn initial_loading(&self) -> bool {
        self.connected()
            && self.readable()
            && self.demand.is_some()
            && self.input.busy
            && !self.input.loaded
            && self.input.error.is_none()
    }
    pub(super) fn busy(&self, cx: &App) -> bool {
        !self.connected()
            || self
                .selected
                .as_ref()
                .is_some_and(|id| self.marketplace.waiting.contains_key(id))
            || self.operation().is_some_and(|o| {
                o.busy
                    || (o.uncertain
                        && !self
                            .workspace
                            .as_deref()
                            .zip(self.selected.as_deref())
                            .is_some_and(|(workspace, parent)| {
                                self.client
                                    .packages(self.kind)
                                    .plugin_parent_recovery_available(workspace, parent)
                            }))
            })
            || self.upload.read(cx).active()
            || (self.kind != pioneer_client::plugins::PackageKind::App
                && self
                    .upload
                    .read(cx)
                    .publication()
                    .is_some_and(|p| p.mutation_uncertain))
            || self.source_picker.is_some()
            || self.restore_confirmation.is_some()
            || self
                .selected
                .as_ref()
                .is_some_and(|id| self.selected_plugin().is_none_or(|p| &p.id != id))
    }
    pub(super) fn set_presentation_error(&mut self, error: Option<String>) {
        self.presentation_error = error.map(|error| (self.selected.clone(), error));
    }

    pub(super) fn upload_visible(&self, upload: &SkillUploadPublication) -> bool {
        match &upload.target {
            SkillUploadTarget::AppPreview => self.selected.is_none(),
            SkillUploadTarget::AppUpdatePreview { app_id, .. } => {
                self.selected.as_ref() == Some(app_id)
            }
            _ => true,
        }
    }

    pub(super) fn dismiss_upload(&mut self, operation: u64, cx: &mut Context<Self>) {
        let Some(upload) = self.upload.read(cx).publication() else {
            return;
        };
        if upload.operation_id != operation
            || !self.upload_visible(upload)
            || self.upload.read(cx).active()
        {
            return;
        }
        let key = match &upload.target {
            SkillUploadTarget::AppUpdatePreview { app_id, .. } => app_id.clone(),
            _ => format!("upload:{operation}"),
        };
        if self.input.operations.get(&key).is_some_and(|o| o.busy) {
            return;
        }
        if self
            .marketplace
            .waiting
            .get(&key)
            .is_some_and(|(id, _)| *id == Some(operation))
        {
            self.marketplace.waiting.remove(&key);
        }
        self.marketplace.submitted_updates.remove(&key);
        self.applying_update = None;
        self.upload.update(cx, |view, cx| view.clear(cx));
        self.set_presentation_error(None);
        self.refresh(cx);
    }

    pub(super) fn installation_error(&self, cx: &App) -> Option<String> {
        if let Some(upload) = self
            .upload
            .read(cx)
            .publication()
            .filter(|p| self.upload_visible(p))
        {
            if upload.mutation_uncertain {
                return Some(t!("plugins.uncertain").to_string());
            }
            if matches!(upload.target, SkillUploadTarget::AppPreview)
                && let Some(error) = self
                    .input
                    .operations
                    .get(&format!("upload:{}", upload.operation_id))
                    .and_then(|o| o.error.as_deref())
            {
                return Some(package_error_label(error));
            }
        }
        self.presentation_error
            .as_ref()
            .filter(|(parent, _)| parent == &self.selected)
            .map(|(_, error)| error.clone())
            .or_else(|| {
                self.operation().and_then(|o| {
                    if o.uncertain {
                        Some(t!("plugins.uncertain").to_string())
                    } else {
                        o.error
                            .as_deref()
                            .filter(|code| *code != "apps.in_use")
                            .map(package_error_label)
                    }
                })
            })
            .or_else(|| {
                self.upload.read(cx).error().filter(|_| {
                    self.upload
                        .read(cx)
                        .publication()
                        .is_some_and(|p| self.upload_visible(p))
                })
            })
    }

    pub(super) fn begin_install(&mut self, cx: &mut Context<Self>) {
        self.pick_source(
            if self.kind == pioneer_client::plugins::PackageKind::App {
                SkillUploadTarget::AppPreview
            } else {
                SkillUploadTarget::PluginInstall
            },
            cx,
        );
    }

    pub(super) fn pick_source(&mut self, target: SkillUploadTarget, cx: &mut Context<Self>) {
        if self.busy(cx)
            || self.applying_update.is_some()
            || self
                .workspace
                .as_ref()
                .is_none_or(|w| !self.client.plugins_management_allowed(w))
        {
            return;
        }
        let paths = cx.prompt_for_paths(PathPromptOptions {
            files: true,
            directories: true,
            multiple: false,
            prompt: None,
        });
        let workspace = self.workspace.clone();
        let connection = self.connection;
        let authorization = self.authorization;
        let kind = self.kind;
        self.source_picker = Some(cx.spawn(async move |view, cx| {
            let answer = paths.await;
            let _ = view.update(cx, |view, cx| {
                if view.kind != kind
                    || view.workspace != workspace
                    || view.connection != connection
                    || view.client.authorization_permissions_epoch() != authorization
                {
                    return;
                }
                view.source_picker = None;
                cx.notify();
                let path = match answer {
                    Ok(Ok(Some(mut paths))) => paths.pop(),
                    Ok(Ok(None)) => None,
                    _ => {
                        view.set_presentation_error(Some(
                            t!("plugins.upload_source_unavailable").to_string(),
                        ));
                        None
                    }
                };
                let (Some(path), Some(workspace)) = (path, workspace) else {
                    return;
                };
                if !view.connected() || !view.client.plugins_management_allowed(&workspace) {
                    return;
                }
                if target == SkillUploadTarget::AppPreview {
                    view.marketplace.select_tab(false);
                }
                view.preview_dismissed = false;
                let result = view
                    .upload
                    .update(cx, |upload, cx| upload.start(workspace, target, path, cx));
                view.set_presentation_error(result.err().map(PluginUploadView::failure_message));
            });
        }));
        cx.notify();
    }

    fn sync_upload(
        &mut self,
        publication: Option<Arc<SkillUploadPublication>>,
        cx: &mut Context<Self>,
    ) {
        // Replacing a manual preview retires only its pending retry.
        let current = publication.as_ref().map(|p| p.operation_id);
        self.marketplace
            .waiting
            .retain(|_, (op, _)| op.is_none() || *op == current);
        if let Some(publication) =
            publication.filter(|publication| publication.state == SkillUploadState::Succeeded)
            && let Some(plugin) = &publication.plugin_result
        {
            self.select_plugin(Some(plugin.id.clone()), cx);
        }
        cx.notify();
    }
}

fn package_error_label(code: &str) -> String {
    t!(match code {
        "apps.slug_conflict" => "apps.already_installed",
        "apps.registry_update_required" => "apps.store_only",
        "apps.install_busy" | "plugins.busy" => "marketplace.busy",
        "plugins.use_continue_or_remove" => "plugins.repair_notice",
        "apps.previous_restored" | "apps.registry_previous_restored" =>
            "marketplace.previous_restored",
        "apps.package_rejected"
        | "plugins.package_rejected"
        | "plugins.upload_unavailable_or_invalid_archive" => "marketplace.invalid_package",
        "plugins.staging_failed" => "apps.staging_failed",
        _ => "plugins.change_failed",
    })
    .to_string()
}

#[cfg(test)]
#[path = "catalog_tests.rs"]
mod tests;
