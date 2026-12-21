use super::{Arc, PackageCatalogView, PluginItem, PluginPublication, SemanticDestination};
use gpui_kit::{AppContext, TestAppContext};
use pioneer_client::{core::*, navigation::NavigationIntent};
use pioneer_desktop_foundation::{
    ClientBindingRegistrar, ClientBindingRegistration, ClientPublicationSink,
};
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    rc::Rc,
    sync::Weak,
};

struct Registrar {
    client: Arc<ClientCore>,
    sinks: Rc<RefCell<HashMap<ClientScope, Weak<dyn ClientPublicationSink>>>>,
}
impl ClientBindingRegistrar for Registrar {
    fn register(
        &self,
        scope: ClientScope,
        sink: Weak<dyn ClientPublicationSink>,
    ) -> ClientBindingRegistration {
        self.sinks.borrow_mut().insert(scope.clone(), sink.clone());
        if let Some(publication) = self.client.snapshot(&scope)
            && let Some(sink) = sink.upgrade()
        {
            sink.publish(publication);
        }
        let sinks = self.sinks.clone();
        ClientBindingRegistration::new(move || {
            sinks.borrow_mut().remove(&scope);
        })
    }
}
impl Registrar {
    fn deliver(&self, scope: &ClientScope) {
        let sink = self.sinks.borrow().get(scope).unwrap().upgrade().unwrap();
        sink.publish(self.client.snapshot(scope).unwrap());
    }
}
fn publish(client: &ClientCore, scope: &ClientScope, input: PluginPublication) {
    publish_value(client, scope.clone(), |authority, scope, revisions| {
        authority.publication(scope, revisions, Arc::new(input))
    });
}

#[gpui_kit::test]
fn scoped_publications_update_plugin_details_without_redrawing_unchanged_content(
    cx: &mut TestAppContext,
) {
    cx.update(gpui_kit::init);
    let client = pioneer_client::catalog_test_support::client();
    set_origin(&client);
    select_workspace(&client);
    let transition = client.navigate(
        NavigationIntent::Navigate {
            destination: SemanticDestination::Plugins,
        },
        None,
    );
    assert_eq!(transition.outcome(), ClientTransitionOutcome::Changed);
    let scope = ClientScope::Plugins {
        workspace_id: "workspace".into(),
    };
    let plugin = PluginItem {
        id: "P".repeat(21),
        name: "Before".into(),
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
        status: "installed".into(),
        components: vec![],
        diagnostics: vec![],
    };
    let mut input = PluginPublication {
        revision: 1,
        generation: 1,
        loaded: true,
        connection_id: client.gateway_session().startup.connection_id,
        plugins: vec![plugin.clone()],
        details: Some(plugin.clone()),
        plugin_id: Some(plugin.id.clone()),
        ..Default::default()
    };
    publish(&client, &scope, input.clone());
    let registrar = Arc::new(Registrar {
        client: client.clone(),
        sinks: Rc::default(),
    });
    let (root, cx) = cx.add_window_view(|window, cx| {
        let view = PackageCatalogView::new(
            client.clone(),
            registrar.clone(),
            Box::new(|_, _, _, _, _, _| None),
            window,
            cx,
        );
        gpui_kit::component::Root::new(view, window, cx)
    });
    let view = root.read_with(cx, |root, _| {
        root.view()
            .clone()
            .downcast::<PackageCatalogView>()
            .unwrap()
    });
    cx.update(|_, cx| {
        view.update(cx, |view, cx| {
            view.select_plugin(Some(plugin.id.clone()), cx)
        })
    });
    cx.run_until_parked();
    assert_eq!(
        view.read_with(cx, |view, _| view.selected_plugin().unwrap().name.clone()),
        "Before"
    );
    let notifications = Rc::new(Cell::new(0));
    let count = notifications.clone();
    let _observation = cx.update(|_, cx| cx.observe(&view, move |_, _| count.set(count.get() + 1)));
    input.revision += 1;
    input.generation += 1;
    publish(&client, &scope, input.clone());
    registrar.deliver(&scope);
    cx.run_until_parked();
    assert_eq!(notifications.get(), 0);

    input.revision += 1;
    input.plugins[0].name = "After".into();
    input.details.as_mut().unwrap().name = "After".into();
    publish(&client, &scope, input);
    registrar.deliver(&scope);
    cx.run_until_parked();
    assert_eq!(notifications.get(), 1);
    cx.update(|_, cx| {
        view.update(cx, |view, cx| {
            view.set_window_active(true, cx);
            view.set_window_active(false, cx);
            view.set_window_active(true, cx);
        })
    });
    cx.run_until_parked();
    assert_eq!(notifications.get(), 1);
    view.read_with(cx, |view, _| {
        assert_eq!(view.selected.as_deref(), Some(plugin.id.as_str()));
        assert_eq!(view.selected_plugin().unwrap().name, "After");
        assert!(!view.initial_loading());
    });
}

fn publish_value(
    client: &ClientCore,
    scope: ClientScope,
    draft: impl FnOnce(&ClientMutationAuthority, ClientScope, ClientRevisions) -> ClientPublicationDraft,
) {
    let current = client
        .snapshot(&scope)
        .map(|publication| publication.revisions());
    let advance = |revision: u64| revision.checked_add(1).expect("fixture revision overflow");
    let revisions = ClientRevisions::new(
        DomainRevision::new(advance(current.map_or(0, |r| r.domain().get()))),
        PresentationRevision::new(advance(current.map_or(0, |r| r.presentation().get()))),
        ContentRevision::new(advance(current.map_or(0, |r| r.content().get()))),
        ScopedRevision::new(advance(current.map_or(0, |r| r.scoped().get()))),
    );
    let authority = ClientMutationAuthority::for_test();
    let transition = client.transition(
        &authority,
        vec![draft(&authority, scope.clone(), revisions)],
        vec![],
    );
    assert_eq!(
        transition.outcome(),
        ClientTransitionOutcome::Changed,
        "fixture publication was not admitted for {scope:?}",
    );
    assert_eq!(client.snapshot(&scope).unwrap().revisions(), revisions);
}
fn parent(id: &str) -> PluginItem {
    PluginItem {
        id: id.into(),
        name: id.into(),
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
        status: "installed".into(),
        components: vec![],
        diagnostics: vec![],
    }
}
fn select_workspace(client: &ClientCore) {
    let transition = client.navigate(
        NavigationIntent::SelectWorkspace {
            workspace_id: Some("workspace".into()),
        },
        None,
    );
    assert_eq!(transition.outcome(), ClientTransitionOutcome::Changed);
    assert_eq!(
        client.navigation_snapshot().workspace_id(),
        Some("workspace")
    );
}
fn set_origin(client: &ClientCore) {
    let mut session = (*client.gateway_session()).clone();
    session.startup.connection_id = Some(7); // Existing catalog_test_support origin.
    publish_value(
        client,
        ClientScope::Session,
        |authority, scope, revisions| authority.publication(scope, revisions, Arc::new(session)),
    );
    assert_eq!(client.gateway_session().startup.connection_id, Some(7));
}
fn set_connected(client: &ClientCore) {
    let mut session = (*client.gateway_session()).clone();
    session.status = Some(pioneer_client::state::reducers::GatewayStatusProjection {
        status: pioneer_client::state::reducers::GatewayStatusTextUpdate::KeepExisting,
        status_level: pioneer_client::state::client_state::GatewayStatusLevel::Connected,
        connection_state: pioneer_client::state::client_state::GatewayConnectionState::Connected,
        clear_gateway_error: false,
    });
    publish_value(
        client,
        ClientScope::Session,
        |authority, scope, revisions| authority.publication(scope, revisions, Arc::new(session)),
    );
    assert_eq!(
        client
            .gateway_session()
            .status
            .as_ref()
            .unwrap()
            .connection_state,
        pioneer_client::state::client_state::GatewayConnectionState::Connected,
    );
}
fn workspace_access(client: &ClientCore, allowed: bool) {
    use pioneer_protocol::*;
    let mut authorization = client.authorization_snapshot(None, None).unwrap();
    authorization.authorization_revision += 1;
    authorization.global.can_manage_capabilities = false;
    let resources = AuthorizationOperationalResourceProjection {
        fingerprint: "fixture".into(),
        ..Default::default()
    };
    authorization.workspace = Some(AuthorizationWorkspaceCapabilitySnapshot {
        workspace_id: "workspace".into(),
        capabilities: AuthorizationWorkspaceCapabilities {
            can_read: true,
            can_use_skills: allowed,
            can_use_mcp: allowed,
            ..Default::default()
        },
        operational_resources: resources.clone(),
        execution_draft_policy: AuthorizationExecutionDraftPolicyProjection {
            fingerprint: "fixture".into(),
            resources,
            permission_options: vec![],
            can_attach_artifacts: false,
            mcp_invocation_limits: Default::default(),
        },
    });
    let (generation, connection) = client.current_auth_ticket();
    assert_eq!(
        client.accept_authorization_projection(generation, connection, authorization),
        pioneer_client::authorization::AuthorizationProjectionAcceptance::Accepted,
    );
    let accepted = client
        .authorization_snapshot(Some("workspace"), None)
        .unwrap();
    let capabilities = &accepted.workspace.as_ref().unwrap().capabilities;
    assert_eq!(capabilities.can_use_skills, allowed);
    assert_eq!(capabilities.can_use_mcp, allowed);
}

#[gpui_kit::test]
fn accepted_update_keeps_exact_upload_through_other_parent_and_uncertain_settlement(
    cx: &mut TestAppContext,
) {
    use pioneer_client::packages::runtime::PluginOperationPublication;
    use pioneer_client::skills::{operations::SkillUploadTarget, upload_flow::*};
    use pioneer_protocol::*;
    cx.update(gpui_kit::init);
    let client = pioneer_client::catalog_test_support::client();
    set_origin(&client);
    select_workspace(&client);
    let registrar = Arc::new(Registrar {
        client: client.clone(),
        sinks: Rc::default(),
    });
    let (root, cx) = cx.add_window_view(|window, cx| {
        let view = PackageCatalogView::new(
            client.clone(),
            registrar.clone(),
            Box::new(|_, _, _, _, _, _| None),
            window,
            cx,
        );
        gpui_kit::component::Root::new(view, window, cx)
    });
    let view = root.read_with(cx, |root, _| {
        root.view()
            .clone()
            .downcast::<PackageCatalogView>()
            .unwrap()
    });
    let mut publication = PluginPublication {
        revision: 1,
        connection_id: Some(7),
        loaded: true,
        plugins: vec![parent("A"), parent("B")],
        ..Default::default()
    };
    publication.operations.insert(
        "A".into(),
        PluginOperationPublication {
            busy: true,
            ..Default::default()
        },
    );
    publication.operations.insert(
        "B".into(),
        PluginOperationPublication {
            result: Some(PluginsMutationResponse {
                plugin: Some(parent("B")),
                removed: false,
            }),
            ..Default::default()
        },
    );
    let mut upload = SkillUploadPublication {
        failure: None,
        mutation_uncertain: false,
        plugin_preview: None,
        plugin_result: None,
        plugin_update_preview: Some(PluginUpdatePreviewPublication {
            upload_id: "exact-upload".into(),
            preview: PluginsUpdatePreviewResponse {
                supporting_files_changed: false,

                package: PluginsPreviewResponse {
                    name: "A".into(),
                    version: None,
                    description: None,
                    fingerprint: "exact-fingerprint".into(),
                    components: vec![],
                    diagnostics: vec![],
                },
                added: vec![],
                updated: vec![],
                removed: vec![],
                identity_resets: vec![],
                authorization_changes: vec![],
            },
        }),
        operation_id: 71,
        generation: 1,
        revision: 1,
        state: SkillUploadState::Succeeded,
        sent_bytes: 8,
        total_bytes: 8,
        target: SkillUploadTarget::PluginUpdatePreview {
            plugin_id: "A".into(),
            expected_revision: 1,
        },
        pack: false,
    };
    let scope = ClientScope::Plugins {
        workspace_id: "workspace".into(),
    };
    let upload_scope = ClientScope::SkillsUpload {
        workspace_id: "workspace".into(),
        operation_id: 71,
    };
    publish_value(
        &client,
        upload_scope.clone(),
        |authority, scope, revisions| {
            authority.publication(scope, revisions, Arc::new(upload.clone()))
        },
    );
    publish(&client, &scope, publication.clone());
    cx.update(|_, cx| {
        view.update(cx, |v, cx| {
            v.applying_update = Some(("A".into(), 71));
            v.select_plugin(Some("B".into()), cx);
        })
    });
    assert_eq!(
        view.read_with(cx, |v, _| v.applying_update.clone()),
        Some(("A".into(), 71))
    );
    publication.operations.get_mut("A").unwrap().busy = false;
    publication.operations.get_mut("A").unwrap().uncertain = true;
    publication.error = Some("read failed".into());
    publication.revision += 1;
    upload.mutation_uncertain = true;
    upload.revision += 1;
    publish_value(
        &client,
        upload_scope.clone(),
        |authority, scope, revisions| {
            authority.publication(scope, revisions, Arc::new(upload.clone()))
        },
    );
    publish(&client, &scope, publication.clone());
    cx.update(|_, cx| view.update(cx, |v, cx| v.sync_publications(cx)));
    assert!(view.read_with(cx, |v, _| v.applying_update.is_some()));
    assert_eq!(
        client
            .skill_upload_snapshot("workspace", 71)
            .unwrap()
            .plugin_update_preview
            .as_ref()
            .unwrap()
            .preview
            .package
            .fingerprint,
        "exact-fingerprint"
    );
    publication.operations.get_mut("A").unwrap().uncertain = false;
    publication.revision += 1;
    upload.mutation_uncertain = false;
    upload.plugin_update_preview = None;
    upload.revision += 1;
    publish_value(&client, upload_scope, |authority, scope, revisions| {
        authority.publication(scope, revisions, Arc::new(upload))
    });
    publish(&client, &scope, publication);
    cx.update(|_, cx| view.update(cx, |v, cx| v.sync_publications(cx)));
    assert!(view.read_with(cx, |v, _| v.applying_update.is_none()));
    assert_eq!(
        view.read_with(cx, |v, _| v.selected.clone()),
        Some("B".into())
    );
}

struct NativeSurface {
    _demand: Option<pioneer_client::mcp::store::McpDemand>,
}
impl gpui_kit::Render for NativeSurface {
    fn render(
        &mut self,
        _: &mut gpui_kit::Window,
        _: &mut gpui_kit::Context<Self>,
    ) -> impl gpui_kit::IntoElement {
        gpui_kit::div()
    }
}
#[gpui_kit::test]
fn publication_replaces_child_only_when_native_locator_changes_and_releases_old_demand(
    cx: &mut TestAppContext,
) {
    cx.update(gpui_kit::init);
    let client = pioneer_client::catalog_test_support::client();
    set_origin(&client);
    select_workspace(&client);
    let registrar = Arc::new(Registrar {
        client: client.clone(),
        sinks: Rc::default(),
    });
    let mounts = Rc::new(RefCell::new(Vec::new()));
    let created = mounts.clone();
    let native_client = client.clone();
    let (root, cx) = cx.add_window_view(|window, cx| {
        let view = PackageCatalogView::new(
            client.clone(),
            registrar.clone(),
            Box::new(move |_, workspace, _, member, _, cx| {
                let id = member.mcp_installation_id.as_ref().unwrap();
                created.borrow_mut().push(id.clone());
                let child = cx.new(|_| NativeSurface {
                    _demand: Some(native_client.acquire_mcp_demand(workspace, Some(id))),
                });
                let activity = child.downgrade();
                Some(super::PluginComponentDetails::new(
                    child.clone().into(),
                    child.into(),
                    move |_, active, cx| {
                        if !active {
                            let _ = activity.update(cx, |child, _| {
                                child._demand.take();
                            });
                        }
                    },
                ))
            }),
            window,
            cx,
        );
        gpui_kit::component::Root::new(view, window, cx)
    });
    let view = root.read_with(cx, |root, _| {
        root.view()
            .clone()
            .downcast::<PackageCatalogView>()
            .unwrap()
    });
    let mut plugin = parent("A");
    plugin
        .components
        .push(pioneer_client::plugins::PluginComponentItem {
            kind: "mcp".into(),
            member_key: "member".into(),
            status: "installed".into(),
            diagnostic: None,
            skill_id: None,
            mcp_installation_id: Some("old".into()),
            runtime_status: None,
        });
    let mut publication = PluginPublication {
        revision: 1,
        connection_id: Some(7),
        loaded: true,
        plugins: vec![plugin],
        ..Default::default()
    };
    let scope = ClientScope::Plugins {
        workspace_id: "workspace".into(),
    };
    publish(&client, &scope, publication.clone());
    let transition = client.navigate(
        NavigationIntent::Navigate {
            destination: SemanticDestination::Plugin {
                plugin_id: "A".into(),
                component: Some(pioneer_client::plugins::PluginComponentKey {
                    kind: "mcp".into(),
                    member_key: "member".into(),
                }),
            },
        },
        None,
    );
    assert_eq!(transition.outcome(), ClientTransitionOutcome::Changed);
    assert!(matches!(
        client.navigation_snapshot().destination(),
        SemanticDestination::Plugin { plugin_id, component: Some(_) } if plugin_id == "A",
    ));
    cx.update(|_, cx| view.update(cx, |v, cx| v.set_window_active(true, cx)));
    cx.run_until_parked();
    assert_eq!(
        view.read_with(cx, |v, _| v.selected.clone()),
        Some("A".into())
    );
    assert_eq!(&*mounts.borrow(), &["old".to_string()]);
    let original = view.read_with(cx, |v, _| v.child_details.as_ref().unwrap().content.clone());
    assert_eq!(client.mcp_demand_count_for_test("workspace"), 1);
    publication.plugins[0].components[0].runtime_status = Some("restarting".into());
    publication.revision += 1;
    publish(&client, &scope, publication.clone());
    cx.update(|_, cx| view.update(cx, |v, cx| v.sync_publications(cx)));
    cx.run_until_parked();
    assert_eq!(
        view.read_with(cx, |v, _| v
            .child_details
            .as_ref()
            .unwrap()
            .content
            .entity_id()),
        original.entity_id()
    );
    drop(original);
    publication.plugins[0].components[0].mcp_installation_id = Some("new".into());
    publication.revision += 1;
    publish(&client, &scope, publication.clone());
    cx.update(|_, cx| view.update(cx, |v, cx| v.sync_publications(cx)));
    cx.run_until_parked();
    assert_eq!(&*mounts.borrow(), &["old".to_string(), "new".to_string()]);
    assert_eq!(client.mcp_demand_count_for_test("workspace"), 1);
    publication.plugins[0].components[0].mcp_installation_id = None;
    publication.revision += 1;
    publish(&client, &scope, publication);
    cx.update(|_, cx| view.update(cx, |v, cx| v.sync_publications(cx)));
    cx.run_until_parked();
    assert!(view.read_with(cx, |v, _| v.child_details.is_none()));
    assert_eq!(client.mcp_demand_count_for_test("workspace"), 0);
}

#[gpui_kit::test]
fn missing_parent_uses_admission_authorization_and_connection_states(cx: &mut TestAppContext) {
    cx.update(gpui_kit::init);
    let client = pioneer_client::catalog_test_support::client();
    set_origin(&client);
    select_workspace(&client);
    let registrar = Arc::new(Registrar {
        client: client.clone(),
        sinks: Rc::default(),
    });
    let (root, cx) = cx.add_window_view(|window, cx| {
        gpui_kit::component::Root::new(
            PackageCatalogView::new(
                client.clone(),
                registrar,
                Box::new(|_, _, _, _, _, _| None),
                window,
                cx,
            ),
            window,
            cx,
        )
    });
    let view = root.read_with(cx, |root, _| {
        root.view()
            .clone()
            .downcast::<PackageCatalogView>()
            .unwrap()
    });
    assert!(!view.read_with(cx, |v, _| v.connected()));
    assert_eq!(
        view.read_with(cx, |v, _| v.missing_parent_label()),
        t!("plugins.offline").to_string()
    );
    cx.update(|_, cx| view.update(cx, |v, cx| v.select_plugin(Some("missing".into()), cx)));
    assert!(matches!(
        client.navigation_snapshot().destination(),
        SemanticDestination::Plugin { plugin_id, .. } if plugin_id == "missing",
    ));
    set_connected(&client);
    cx.update(|_, cx| view.update(cx, |v, cx| v.sync_publications(cx)));
    assert!(view.read_with(cx, |v, _| v.connected() && v.selected_plugin().is_none()));
    assert_eq!(
        view.read_with(cx, |v, _| v.missing_parent_label()),
        t!("plugins.unavailable").to_string()
    );
    workspace_access(&client, false);
    cx.update(|_, cx| {
        view.update(cx, |v, cx| {
            v.sync_publications(cx);
            Arc::make_mut(&mut v.input).error = Some("read failed".into());
        })
    });
    assert!(view.read_with(cx, |v, _| v.connected()
        && !v.readable()
        && v.input.error.is_some()));
    assert_eq!(
        view.read_with(cx, |v, _| v.missing_parent_label()),
        t!("plugins.forbidden").to_string()
    );
    workspace_access(&client, true);
    cx.update(|_, cx| {
        view.update(cx, |v, cx| {
            v.set_window_active(true, cx);
            let p = Arc::make_mut(&mut v.input);
            p.busy = true;
            p.error = None;
        })
    });
    assert!(view.read_with(cx, |v, _| v.connected()
        && v.readable()
        && v.initial_loading()));
    assert_eq!(
        view.read_with(cx, |v, _| v.missing_parent_label()),
        t!("plugins.loading").to_string()
    );
    cx.update(|_, cx| {
        view.update(cx, |v, _| {
            let p = Arc::make_mut(&mut v.input);
            p.loaded = true;
            p.busy = false;
        })
    });
    assert!(view.read_with(cx, |v, _| {
        v.connected() && v.input.loaded && !v.initial_loading() && v.selected_plugin().is_none()
    }));
    assert_eq!(
        view.read_with(cx, |v, _| v.missing_parent_label()),
        t!("plugins.unavailable").to_string()
    );
}

// NOT_RUN / NOT_COMPILED. One retained management surface switches domain
// subscriptions without displaying another inventory or accepting late rows.
#[gpui_kit::test]
fn apps_navigation_uses_its_live_scope_and_ignores_retired_app_publications(
    cx: &mut TestAppContext,
) {
    cx.update(gpui_kit::init);
    let client = pioneer_client::catalog_test_support::client();
    set_origin(&client);
    select_workspace(&client);
    client.navigate(
        NavigationIntent::Navigate {
            destination: SemanticDestination::Apps,
        },
        None,
    );
    let app_scope = ClientScope::Apps {
        workspace_id: "workspace".into(),
    };
    let plugin_scope = ClientScope::Plugins {
        workspace_id: "workspace".into(),
    };
    let row = |id: &str| PluginItem {
        id: id.repeat(21),
        name: id.into(),
        version: Some("1.0.0".into()),
        description: None,
        metadata: Default::default(),
        enabled: true,
        allow_implicit_invocation: false,
        auto_unload: None,
        resource_usage: None,
        runtime_status: None,
        state: "installed".into(),
        revision: 3,
        status: "installed".into(),
        components: vec![],
        diagnostics: vec![],
    };
    let app = row("A");
    let plugin = row("P");
    for (scope, item) in [(&app_scope, &app), (&plugin_scope, &plugin)] {
        publish(
            &client,
            scope,
            PluginPublication {
                loaded: true,
                connection_id: client.gateway_session().startup.connection_id,
                revision: 1,
                plugins: vec![item.clone()],
                ..Default::default()
            },
        );
    }
    let registrar = Arc::new(Registrar {
        client: client.clone(),
        sinks: Rc::default(),
    });
    let (root, cx) = cx.add_window_view(|window, cx| {
        let view = PackageCatalogView::new(
            client.clone(),
            registrar.clone(),
            Box::new(|_, _, _, _, _, _| None),
            window,
            cx,
        );
        gpui_kit::component::Root::new(view, window, cx)
    });
    let view = root.read_with(cx, |root, _| {
        root.view()
            .clone()
            .downcast::<PackageCatalogView>()
            .unwrap()
    });
    assert_eq!(
        view.read_with(cx, |view, _| view.kind),
        pioneer_client::plugins::PackageKind::App
    );
    assert_eq!(
        view.read_with(cx, |view, _| view.input.plugins[0].id.clone()),
        app.id
    );
    // Only the submitted generation can enter agent wait. Repeated catalog
    // publications must not create a second update, error banner or repair UI.
    set_connected(&client);
    cx.update(|_, cx| {
        view.update(cx, |v, cx| {
            let mut inventory = (*v.input).clone();
            let sheets = row("S");
            inventory.plugins.push(sheets.clone());
            inventory.operations.insert(
                sheets.id.clone(),
                pioneer_client::packages::runtime::PluginOperationPublication {
                    generation: 9,
                    error: Some("apps.in_use".into()),
                    ..Default::default()
                },
            );
            v.input = Arc::new(inventory);
            let intent = pioneer_client::packages::runtime::PluginIntent::ApplyUpdate {
                upload_operation: 42,
                confirm_changes: true,
            };
            v.marketplace
                .submitted_updates
                .insert(sheets.id.clone(), (8, sheets.revision, intent.clone()));
            v.sync_agent_waits(cx);
            assert!(v.marketplace.waiting.is_empty());
            v.marketplace
                .submitted_updates
                .insert(sheets.id.clone(), (9, sheets.revision, intent));
            v.sync_agent_waits(cx);
            v.sync_agent_waits(cx);
            assert_eq!(v.marketplace.waiting.len(), 1);
            assert!(v.marketplace.submitted_updates.is_empty());
            assert!(v.marketplace.waiting.contains_key(&sheets.id));
            assert!(v.app_recovery(&sheets, true, true, cx).is_none());
            v.selected = Some(sheets.id.clone());
            assert!(v.installation_error(cx).is_none());
            v.selected = Some(app.id.clone());
            assert!(!v.busy(cx));
            v.selected = None;
            v.marketplace.waiting.clear();
            let mut inventory = (*v.input).clone();
            inventory.plugins.retain(|item| item.id != sheets.id);
            inventory.operations.remove(&sheets.id);
            v.input = Arc::new(inventory);
        })
    });
    // An ambiguous Sheets update must not disable another App or the list.
    cx.update(|_, cx| {
        view.update(cx, |v, cx| {
            let mut inventory = (*v.input).clone();
            let mut broken = row("S");
            broken.state = "interrupted".into();
            inventory.plugins.push(broken.clone());
            inventory.operations.insert(
                broken.id.clone(),
                pioneer_client::packages::runtime::PluginOperationPublication {
                    uncertain: true,
                    ..Default::default()
                },
            );
            inventory.mutation_uncertain = true;
            v.input = Arc::new(inventory);
            let upload = pioneer_client::skills::upload_flow::SkillUploadPublication {
                mutation_uncertain: true,
                failure: None,
                plugin_preview: None,
                plugin_result: None,
                plugin_update_preview: None,
                operation_id: 42,
                generation: 1,
                revision: 1,
                state: pioneer_client::skills::upload_flow::SkillUploadState::Succeeded,
                sent_bytes: 1,
                total_bytes: 1,
                pack: false,
                target: pioneer_client::skills::operations::SkillUploadTarget::AppUpdatePreview {
                    app_id: broken.id.clone(),
                    expected_revision: broken.revision,
                },
            };
            assert!(!v.busy(cx));
            assert!(!v.upload_visible(&upload));
            v.selected = Some(broken.id.clone());
            assert!(v.upload_visible(&upload));
            assert!(v.busy(cx));
            v.selected = Some(app.id.clone());
            assert!(!v.upload_visible(&upload));
            assert!(!v.busy(cx));
            v.selected = None;
        })
    });
    let retired = registrar
        .sinks
        .borrow()
        .get(&app_scope)
        .unwrap()
        .upgrade()
        .unwrap();
    client.navigate(
        NavigationIntent::Navigate {
            destination: SemanticDestination::Plugin {
                plugin_id: plugin.id.clone(),
                component: None,
            },
        },
        None,
    );
    cx.update(|_, cx| view.update(cx, |view, cx| view.sync_publications(cx)));
    retired.publish(client.snapshot(&app_scope).unwrap());
    cx.update(|_, cx| view.update(cx, |view, cx| view.sync_publications(cx)));
    assert_eq!(
        view.read_with(cx, |view, _| view.kind),
        pioneer_client::plugins::PackageKind::Plugin
    );
    assert_eq!(
        view.read_with(cx, |view, _| view.selected_plugin().unwrap().id.clone()),
        plugin.id
    );
}

#[gpui_kit::test]
fn marketplace_refreshes_first_page_when_inventory_changes_during_pagination(
    cx: &mut TestAppContext,
) {
    use pioneer_protocol::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Poll, Waker};

    cx.update(gpui_kit::init);
    let client = pioneer_client::catalog_test_support::client();
    set_origin(&client);
    set_connected(&client);
    select_workspace(&client);
    workspace_access(&client, true);
    client.navigate(
        NavigationIntent::Navigate {
            destination: SemanticDestination::Apps,
        },
        None,
    );
    let scope = ClientScope::Apps {
        workspace_id: "workspace".into(),
    };
    let app_id = "S".repeat(21);
    let item = PluginItem {
        id: app_id.clone(),
        name: "sheets".into(),
        version: Some("1.0.0".into()),
        description: None,
        metadata: Default::default(),
        enabled: true,
        allow_implicit_invocation: false,
        auto_unload: None,
        resource_usage: None,
        state: "installed".into(),
        revision: 1,
        status: "installed".into(),
        runtime_status: None,
        components: vec![],
        diagnostics: vec![],
    };
    let mut input = PluginPublication {
        loaded: true,
        connection_id: Some(7),
        revision: 1,
        plugins: vec![item],
        ..Default::default()
    };
    publish(&client, &scope, input.clone());
    let registrar = Arc::new(Registrar {
        client: client.clone(),
        sinks: Rc::default(),
    });
    let (root, cx) = cx.add_window_view(|window, cx| {
        let view = PackageCatalogView::new(
            client.clone(),
            registrar.clone(),
            Box::new(|_, _, _, _, _, _| None),
            window,
            cx,
        );
        gpui_kit::component::Root::new(view, window, cx)
    });
    let view = root.read_with(cx, |root, _| {
        root.view()
            .clone()
            .downcast::<PackageCatalogView>()
            .unwrap()
    });
    #[derive(Default)]
    struct Pages {
        first_requests: AtomicUsize,
        second_page: Mutex<Option<Waker>>,
        unlocked: AtomicBool,
    }
    let pages = Arc::new(Pages::default());
    let reader = pages.clone();
    cx.update(|_, cx| {
        view.update(cx, |view, cx| {
            view.marketplace.visible = true;
            view.marketplace
                .errors
                .insert("sheets".into(), "operation message".into());
            view.marketplace.test_page = Some(Arc::new(move |params| {
                let pages = reader.clone();
                let app_id = app_id.clone();
                Box::pin(async move {
                    assert_eq!(params.workspace_id, "workspace");
                    if let Some(cursor) = params.after {
                        assert_eq!(cursor, "sheets");
                        std::future::poll_fn(|cx| {
                            if pages.unlocked.load(Ordering::SeqCst) {
                                Poll::Ready(())
                            } else {
                                *pages.second_page.lock().unwrap() = Some(cx.waker().clone());
                                Poll::Pending
                            }
                        })
                        .await;
                        return Ok(AppsCatalogPage {
                            apps: vec![],
                            next_after: None,
                        });
                    }
                    let request = pages.first_requests.fetch_add(1, Ordering::SeqCst);
                    let installation = if request == 0 {
                        AppCatalogInstallation::Installed {
                            target: AppPreviewTarget {
                                app_id,
                                expected_revision: 1,
                            },
                            version: Some("1.0.0".into()),
                            update_available: false,
                            partial: false,
                        }
                    } else {
                        AppCatalogInstallation::Available
                    };
                    Ok(AppsCatalogPage {
                        apps: vec![AppCatalogEntry {
                            slug: "sheets".into(),
                            name: "Sheets".into(),
                            description: String::new(),
                            developer: "Pioneer".into(),
                            icon_url: None,
                            icon_dark_url: None,
                            release: AppRegistryRelease {
                                identity: AppRegistryIdentity {
                                    registry: "fixture".into(),
                                    app_id: "sheets-id".into(),
                                    developer_id: "pioneer-id".into(),
                                },
                                version: "1.0.0".into(),
                                sha256: "0".repeat(64),
                            },
                            compatible: true,
                            installation,
                        }],
                        next_after: Some("sheets".into()),
                    })
                })
            }));
            view.fetch_marketplace(cx);
        })
    });
    cx.run_until_parked();
    assert_eq!(pages.first_requests.load(Ordering::SeqCst), 1);
    assert!(pages.second_page.lock().unwrap().is_some());

    input.revision += 1;
    input.plugins.clear();
    publish(&client, &scope, input);
    registrar.deliver(&scope);
    cx.run_until_parked();
    assert_eq!(pages.first_requests.load(Ordering::SeqCst), 1);
    assert!(view.read_with(cx, |view, _| view.input.plugins.is_empty()));

    pages.unlocked.store(true, Ordering::SeqCst);
    pages.second_page.lock().unwrap().take().unwrap().wake();
    cx.run_until_parked();
    assert_eq!(pages.first_requests.load(Ordering::SeqCst), 2);
    assert!(view.read_with(cx, |view, _| {
        view.marketplace.loaded
            && view.marketplace.apps[0].installation == AppCatalogInstallation::Available
            && view.marketplace.errors.get("sheets").map(String::as_str)
                == Some("operation message")
    }));
}
