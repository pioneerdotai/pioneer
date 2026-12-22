use gpui_kit::component::{Root, WindowExt};
use gpui_kit::{
    AppContext, Context, FocusHandle, InteractiveElement, IntoElement, Render, TestAppContext,
    Window, div,
};

struct FocusOwner {
    focus: FocusHandle,
}

#[gpui_kit::test]
fn policy_refresh_keeps_members_dialog_open_before_and_after_result(cx: &mut TestAppContext) {
    use pioneer_client::navigation::{AdministrationRoute, NavigationIntent, SemanticDestination};
    cx.update(gpui_kit::init);
    cx.update(crate::client_runtime::DesktopRuntimeCoordinator::install_for_test);
    let core = cx.update(|cx| {
        cx.global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .core()
    });
    let destination = SemanticDestination::Administration {
        route: AdministrationRoute::Members,
    };
    core.activate_thread(Some("thread"), Some("workspace"));
    core.navigate(
        NavigationIntent::Navigate {
            destination: destination.clone(),
        },
        None,
    );
    let (_root, cx) = cx.add_window_view(|window, cx| {
        let registrar = cx
            .global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .registrar();
        let navigation = crate::desktop_navigation::DesktopNavigationStore::new(registrar.as_ref());
        let layout = cx.new(|cx| crate::shell_state::ShellStateStore::new(window, cx));

        let shell = cx
            .new(|cx| crate::desktop_shell::DesktopShellView::new(navigation, layout, window, cx));
        Root::new(shell, window, cx)
    });
    cx.run_until_parked();
    let result = cx.new(|_| None::<String>);
    cx.update(|window, cx| {
        let result = result.clone();
        window.open_dialog(cx, move |dialog, _, cx| {
            dialog.title(
                result
                    .read(cx)
                    .clone()
                    .unwrap_or_else(|| "Creating invitation".into()),
            )
        });
    });
    for revision in [7, 8] {
        core.invalidate_authorization_revision(revision);
        cx.run_until_parked();
        cx.update(|window, cx| {
            assert_eq!(core.navigation_snapshot().destination(), &destination);
            assert!(window.has_active_dialog(cx));
            if revision == 7 {
                result.update(cx, |result, cx| {
                    *result = Some("Synthetic invitation result".into());
                    cx.notify();
                });
            } else {
                assert!(result.read(cx).is_some());
            }
        });
    }
    // Genuine route changes still close the one-time credential presentation.
    core.navigate(
        NavigationIntent::Navigate {
            destination: SemanticDestination::Threads,
        },
        None,
    );
    cx.run_until_parked();
    cx.update(|window, cx| assert!(!window.has_active_dialog(cx)));
}

#[gpui_kit::test]
async fn desktop_window_constructs_gateway_views_before_first_frame(cx: &mut TestAppContext) {
    cx.update(gpui_kit::init);
    cx.update(crate::client_runtime::DesktopRuntimeCoordinator::install_for_test);
    let (handle, desktop) = crate::client_runtime::DesktopRuntimeCoordinator::open_window(
        Default::default(),
        &mut cx.to_async(),
    )
    .await
    .unwrap();
    handle
        .update(cx, |root, window, cx| {
            let root = root.downcast::<Root>().unwrap();
            assert_eq!(
                root.read(cx).view().entity_id(),
                desktop.upgrade().unwrap().entity_id(),
            );
            window.open_dialog(cx, |dialog, _, _| dialog);
            assert!(window.has_active_dialog(cx));
            window.close_dialog(cx);
            assert!(!window.has_active_dialog(cx));
        })
        .unwrap();
    handle
        .update(cx, |_, window, _| window.remove_window())
        .unwrap();
    cx.run_until_parked();
    assert!(desktop.upgrade().is_none());
}
impl Render for FocusOwner {
    fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        div().track_focus(&self.focus)
    }
}

#[gpui_kit::test]
async fn root_nested_overlays_restore_the_retained_trigger(cx: &mut TestAppContext) {
    cx.update(gpui_kit::init);
    let (handle, owner) = cx
        .update(|cx| {
            gpui_kit::open_window(Default::default(), cx, |_, cx| {
                cx.new(|cx| FocusOwner {
                    focus: cx.focus_handle(),
                })
            })
        })
        .await
        .unwrap();
    handle
        .update(cx, |_, window, cx| {
            let focus = owner.read(cx).focus.clone();
            focus.focus(window, cx);
            window.open_dialog(cx, |dialog, _, _| dialog);
            let first_dialog = window.focused(cx).unwrap();
            window.open_dialog(cx, |dialog, _, _| dialog);
            window.close_dialog(cx);
            assert_eq!(window.focused(cx), Some(first_dialog));
            window.close_dialog(cx);
            assert_eq!(window.focused(cx), Some(focus.clone()));
            window.open_sheet(cx, |sheet, _, _| sheet);
            window.close_sheet(cx);
            assert_eq!(window.focused(cx), Some(focus));
        })
        .unwrap();
}

struct ActionOwner {
    focus: FocusHandle,
    calls: usize,
}
impl Render for ActionOwner {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        use gpui_kit::{ParentElement, Styled};
        let target = self.focus.clone();
        div()
            .size_full()
            .track_focus(&self.focus)
            .key_context("DesktopShell")
            .on_action(
                cx.listener(|view, _: &crate::desktop_navigation::OpenThreads, _, cx| {
                    view.calls += 1;
                    cx.notify();
                }),
            )
            .child(
                gpui_kit::component::button::Button::new("open-threads")
                    .label("Threads")
                    .on_click(move |_, window, cx| {
                        target.dispatch_action(&crate::desktop_navigation::OpenThreads, window, cx)
                    }),
            )
    }
}

#[gpui_kit::test]
fn pointer_key_and_menu_dispatch_reach_one_action_handler(cx: &mut TestAppContext) {
    use crate::desktop_navigation::OpenThreads;
    use gpui_kit::{KeyBinding, Modifiers, point, px};
    cx.update(gpui_kit::init);
    let (root, cx) = cx.add_window_view(|window, cx| {
        let owner = cx.new(|cx| ActionOwner {
            focus: cx.focus_handle(),
            calls: 0,
        });
        Root::new(owner, window, cx)
    });
    let owner = root.read_with(cx, |root, _| {
        root.view().clone().downcast::<ActionOwner>().unwrap()
    });
    cx.update(|window, cx| {
        window.blur(cx);
        cx.bind_keys([KeyBinding::new(
            "ctrl-alt-t",
            OpenThreads,
            Some("DesktopShell"),
        )]);
    });
    cx.run_until_parked();
    cx.simulate_click(point(px(10.), px(10.)), Modifiers::default());
    cx.run_until_parked();
    assert_eq!(owner.read_with(cx, |owner, _| owner.calls), 1);
    cx.update(|window, cx| {
        let focus = owner.read(cx).focus.clone();
        focus.focus(window, cx);
    });
    cx.simulate_keystrokes("ctrl-alt-t");
    cx.run_until_parked();
    assert_eq!(owner.read_with(cx, |owner, _| owner.calls), 2);
    cx.dispatch_action(OpenThreads);
    cx.run_until_parked();
    assert_eq!(owner.read_with(cx, |owner, _| owner.calls), 3);
}

struct ThreadAllocationProbe {
    layout: gpui_kit::Entity<crate::shell_state::ShellStateStore>,
    clicks: std::rc::Rc<std::cell::Cell<usize>>,
}
impl Render for ThreadAllocationProbe {
    fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        use gpui_kit::component::{button::Button, v_flex};
        use gpui_kit::{ParentElement, Styled};
        let clicks = self.clicks.clone();
        super::DesktopBody {
            layout: self.layout.clone(),
            thread_mounted: true,
            expanded: false,
            bottom_app: None,
            right_app: None,
            right_width: gpui_kit::px(320.),
            sidebar: div()
                .size_full()
                .debug_selector(|| "allocation-sidebar".into())
                .into_any_element(),
            screen: v_flex()
                .size_full()
                .debug_selector(|| "allocation-thread".into())
                .child(div().flex_1().min_h_0())
                .child(
                    div()
                        .h_8()
                        .flex_none()
                        .debug_selector(|| "allocation-thread-footer".into())
                        .child(
                            Button::new("allocation-action")
                                .label("Panel")
                                .on_click(move |_, _, _| clicks.set(clicks.get() + 1)),
                        ),
                )
                .into_any_element(),
            bottom: div()
                .h_8()
                .debug_selector(|| "allocation-bottom".into())
                .into_any_element(),
        }
    }
}
#[gpui_kit::test]
fn thread_footer_shares_the_existing_bottom_bar_allocation_and_receives_pointer_events(
    cx: &mut TestAppContext,
) {
    cx.update(gpui_kit::init);
    let clicks = std::rc::Rc::new(std::cell::Cell::new(0));
    let (_, cx) = cx.add_window_view(|window, cx| {
        let layout = cx.new(|cx| crate::shell_state::ShellStateStore::new(window, cx));
        let probe = cx.new(|_| ThreadAllocationProbe {
            layout,
            clicks: clicks.clone(),
        });
        Root::new(probe, window, cx)
    });
    cx.run_until_parked();
    let sidebar = cx.debug_bounds("allocation-sidebar").unwrap();
    let thread = cx.debug_bounds("allocation-thread").unwrap();
    let footer = cx.debug_bounds("allocation-thread-footer").unwrap();
    let bottom = cx.debug_bounds("allocation-bottom").unwrap();
    assert_eq!(footer.origin.y, bottom.origin.y);
    assert_eq!(footer.size.height, bottom.size.height);
    assert_eq!(sidebar.bottom(), bottom.top());
    assert_eq!(thread.bottom(), bottom.bottom());
    cx.simulate_click(
        footer.origin + gpui_kit::point(gpui_kit::px(20.), gpui_kit::px(12.)),
        gpui_kit::Modifiers::default(),
    );
    assert_eq!(clicks.get(), 1);
}

fn parent_and_child_window(
    cx: &mut TestAppContext,
) -> (
    std::sync::Arc<pioneer_client::core::ClientCore>,
    gpui_kit::Entity<super::DesktopShellView>,
    &mut gpui_kit::VisualTestContext,
) {
    use super::DesktopShellView;
    cx.update(gpui_kit::init);
    cx.update(crate::client_runtime::DesktopRuntimeCoordinator::install_for_test);
    let core = cx.update(|cx| {
        cx.global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .core()
    });
    for id in ["parent", "child"] {
        core.upsert_thread(serde_json::from_value(serde_json::json!({
            "created_at":1,"id":id,"mode":"Chat","model":"synthetic-model","model_provider":"synthetic-provider","origin_kind":"user","preview":"","sidebar_visibility":"visible","status":"Idle","turns":[],"updated_at":2,"workspace_id":"workspace"
        })).unwrap());
    }
    core.activate_thread(Some("parent"), Some("workspace"));
    let (root, cx) = cx.add_window_view(|window, cx| {
        let registrar = cx
            .global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .registrar();
        let navigation = crate::desktop_navigation::DesktopNavigationStore::new(registrar.as_ref());
        let layout = cx.new(|cx| crate::shell_state::ShellStateStore::new(window, cx));
        let shell = cx.new(|cx| DesktopShellView::new(navigation, layout, window, cx));
        Root::new(shell, window, cx)
    });
    cx.run_until_parked();
    let shell = root.read_with(cx, |root, _| {
        root.view().clone().downcast::<DesktopShellView>().unwrap()
    });
    (core, shell, cx)
}

#[gpui_kit::test]
fn task_positions_belong_only_to_the_current_navigation_path(cx: &mut TestAppContext) {
    use pioneer_client::navigation::{NavigationIntent, TaskThreadLineage};
    let (core, shell, cx) = parent_and_child_window(cx);
    let push = |parent: &str, child: &str| NavigationIntent::PushTaskThread {
        entry: TaskThreadLineage::new(
            parent.into(),
            child.into(),
            "workspace".into(),
            "Task".into(),
        ),
    };
    for (intent, active, parents) in [
        (push("parent", "child"), "child", vec!["parent"]),
        (
            push("child", "grandchild"),
            "grandchild",
            vec!["parent", "child"],
        ),
        (NavigationIntent::PopTaskThread, "child", vec!["parent"]),
        (NavigationIntent::PopTaskThread, "parent", vec![]),
        (push("parent", "child"), "child", vec!["parent"]),
        (NavigationIntent::ClearLineage, "child", vec![]),
    ] {
        core.navigate(intent, None);
        cx.run_until_parked();
        shell.read_with(cx, |shell, _| {
            assert_eq!(shell.thread.as_ref().unwrap().0, active);
            assert_eq!(shell.parent_positions.len(), parents.len());
            for id in parents {
                assert!(shell.parent_positions.contains_key(id));
            }
        });
    }
}

#[gpui_kit::test]
fn viewer_replaces_the_body_and_restores_the_same_thread_and_focus(cx: &mut TestAppContext) {
    use pioneer_desktop_thread::ThreadNavigationEvent;
    let (core, shell, cx) = parent_and_child_window(cx);
    let thread = shell.read_with(cx, |shell, _| shell.thread.as_ref().unwrap().1.clone());
    let focus = shell.read_with(cx, |shell, _| shell.action_region.clone());
    let open = |cx: &mut gpui_kit::VisualTestContext| {
        let controls = cx.new(|_| pioneer_desktop_thread::FileViewerControls::default());
        cx.update(|window, cx| {
            focus.focus(window, cx);
            let content = cx.new(|cx| FocusOwner {
                focus: cx.focus_handle(),
            });
            thread.update(cx, |_, cx| {
                cx.emit(ThreadNavigationEvent::OpenFileViewer(
                    content.into(),
                    controls.clone(),
                ))
            });
        });
        cx.run_until_parked();
        cx.update(|window, cx| assert!(!window.has_active_dialog(cx)));
        let viewer = cx.debug_bounds("file-viewer").unwrap();
        let button = cx.debug_bounds("file-viewer-close").unwrap();
        assert!(button.center().x > viewer.center().x && button.center().y < viewer.center().y);
        assert!(cx.debug_bounds("bottom-bar-open-providers").is_none());
        (button.center(), controls)
    };
    for escape in [false, true] {
        let (button, _) = open(cx);
        if escape {
            cx.simulate_keystrokes("escape");
        } else {
            cx.simulate_click(button, Default::default());
        }
        cx.run_until_parked();
        assert!(cx.debug_bounds("file-viewer").is_none());
        cx.update(|window, cx| assert_eq!(window.focused(cx), Some(focus.clone())));
        assert!(shell.read_with(cx, |shell, _| shell.thread.as_ref().unwrap().1 == thread));
    }
    // The shell owns the button until the player is ready and takes it back
    // if that surface fails. A released viewer cannot close the next one.
    let (_, controls) = open(cx);
    for embedded in [true, false, true] {
        controls.update(cx, |state, cx| {
            assert!(!state.close_label.is_empty());
            state.embedded_close = embedded;
            cx.notify();
        });
        cx.run_until_parked();
        assert_eq!(cx.debug_bounds("file-viewer-close").is_none(), embedded);
    }
    controls.update(cx, |_, cx| cx.emit(pioneer_desktop_thread::CloseFileViewer));
    cx.run_until_parked();
    assert!(cx.debug_bounds("file-viewer").is_none());
    cx.update(|window, cx| assert_eq!(window.focused(cx), Some(focus.clone())));
    open(cx);
    controls.update(cx, |_, cx| cx.emit(pioneer_desktop_thread::CloseFileViewer));
    cx.run_until_parked();
    assert!(cx.debug_bounds("file-viewer").is_some());
    core.activate_thread(Some("child"), Some("workspace"));
    cx.run_until_parked();
    assert!(cx.debug_bounds("file-viewer").is_none());
}

#[gpui_kit::test]
fn replacing_thread_or_route_hides_the_previous_root_even_if_a_frame_retains_it(
    cx: &mut TestAppContext,
) {
    use pioneer_client::navigation::{NavigationIntent, SemanticDestination, SettingsRoute};
    let (core, shell, cx) = parent_and_child_window(cx);
    let mut retained = Vec::new();
    for id in [Some("child"), Some("parent"), None] {
        let previous = shell.read_with(cx, |shell, _| shell.thread.as_ref().unwrap().1.clone());
        assert!(previous.read_with(cx, |thread, _| thread.is_visible()));
        core.activate_thread(id, Some("workspace"));
        cx.run_until_parked();
        assert!(
            !previous.read_with(cx, |thread, _| thread.is_visible()),
            "retained page must hide before selecting a child, parent or new draft"
        );
        retained.push(previous);
    }
    let previous = shell.read_with(cx, |shell, _| shell.thread.as_ref().unwrap().1.clone());
    core.navigate(
        NavigationIntent::Navigate {
            destination: SemanticDestination::Settings {
                route: SettingsRoute::Account,
            },
        },
        None,
    );
    cx.run_until_parked();
    assert!(!previous.read_with(cx, |thread, _| thread.is_visible()));
    retained.push(previous);
    assert!(
        retained
            .iter()
            .all(|thread| thread.read_with(cx, |thread, _| !thread.is_visible()))
    );
    core.open_workspace_thread("workspace".to_owned(), Some("parent".to_owned()), None);
    cx.run_until_parked();
    let previous = shell.read_with(cx, |shell, _| shell.thread.as_ref().unwrap().1.clone());
    cx.update(|window, cx| shell.update(cx, |shell, cx| shell.close(window, cx)));
    assert!(
        !previous.read_with(cx, |thread, _| thread.is_visible()),
        "window close retires native pages before dropping the feature"
    );
}

#[gpui_kit::test]
fn every_production_route_retains_its_feature_and_window_close_releases_it(
    cx: &mut TestAppContext,
) {
    use super::{DesktopShellView, MainRoute, WindowRoute};
    use pioneer_client::navigation::{
        AdministrationRoute, NavigationIntent, SemanticDestination, SettingsRoute,
    };
    cx.update(gpui_kit::init);
    cx.update(crate::client_runtime::DesktopRuntimeCoordinator::install_for_test);
    let core = cx.update(|cx| {
        cx.global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .core()
    });
    let (root, cx) = cx.add_window_view(|window, cx| {
        let registrar = cx
            .global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .registrar();
        let navigation = crate::desktop_navigation::DesktopNavigationStore::new(registrar.as_ref());
        let layout = cx.new(|cx| crate::shell_state::ShellStateStore::new(window, cx));
        let shell = cx.new(|cx| DesktopShellView::new(navigation, layout, window, cx));
        Root::new(shell, window, cx)
    });
    cx.run_until_parked();
    let shell = cx.update(|_, cx| {
        root.read(cx)
            .view()
            .clone()
            .downcast::<DesktopShellView>()
            .unwrap()
    });
    let roots = cx.update(|_, cx| {
        let s = shell.read(cx);
        (
            s.providers.as_ref().unwrap().entity_id(),
            s.administration.as_ref().unwrap().entity_id(),
            s.settings.as_ref().unwrap().entity_id(),
            s.mcp.as_ref().unwrap().entity_id(),
            s.skills.as_ref().unwrap().entity_id(),
            s.onboarding.as_ref().unwrap().downgrade(),
        )
    });
    let routes = [
        (
            SemanticDestination::Providers {
                filter: pioneer_client::providers::selectors::ProviderFilter::Api,
            },
            MainRoute::Providers,
        ),
        (
            SemanticDestination::Administration {
                route: AdministrationRoute::Members,
            },
            MainRoute::Administration,
        ),
        (
            SemanticDestination::Settings {
                route: SettingsRoute::Account,
            },
            MainRoute::Settings,
        ),
        (SemanticDestination::Mcp { server_id: None }, MainRoute::Mcp),
        (
            SemanticDestination::Mcp {
                server_id: Some("synthetic-server".into()),
            },
            MainRoute::McpDetails,
        ),
        (
            SemanticDestination::Skills { skill_id: None },
            MainRoute::Skills,
        ),
        (
            SemanticDestination::Skills {
                skill_id: Some(pioneer_protocol::SkillId::new("S00000000000000000001").unwrap()),
            },
            MainRoute::SkillDetails,
        ),
    ];
    for (destination, expected) in routes {
        core.navigate(NavigationIntent::Navigate { destination }, None);
        cx.run_until_parked();
        cx.update(|_, cx| {
            let s = shell.read(cx);
            assert_eq!(s.navigation.snapshot().route(), expected);
            let mounted = s.selected_screen().unwrap().entity_id();
            let expected_id = match expected {
                MainRoute::Providers => roots.0,
                MainRoute::Administration => roots.1,
                MainRoute::Settings => roots.2,
                MainRoute::Mcp | MainRoute::McpDetails => roots.3,
                MainRoute::Skills | MainRoute::SkillDetails => roots.4,
                _ => unreachable!(),
            };
            assert_eq!(mounted, expected_id);
            assert_eq!(
                (
                    s.providers.as_ref().unwrap().entity_id(),
                    s.administration.as_ref().unwrap().entity_id(),
                    s.settings.as_ref().unwrap().entity_id(),
                    s.mcp.as_ref().unwrap().entity_id(),
                    s.skills.as_ref().unwrap().entity_id()
                ),
                (roots.0, roots.1, roots.2, roots.3, roots.4)
            );
        });
    }
    core.activate_thread(Some("synthetic-thread"), Some("synthetic-workspace"));
    core.navigate(
        NavigationIntent::OpenAgentsDocument {
            scope: pioneer_client::agents_doc::scope::AgentsDocEditorScope::root(
                "synthetic-workspace",
            ),
        },
        None,
    );
    cx.run_until_parked();
    cx.update(|_, cx| {
        let s = shell.read(cx);
        assert_eq!(
            s.selected_screen().unwrap().entity_id(),
            s.agents_document.as_ref().unwrap().entity_id()
        );
    });
    core.navigate(
        NavigationIntent::Navigate {
            destination: SemanticDestination::Threads,
        },
        None,
    );
    cx.run_until_parked();
    cx.update(|_, cx| {
        let s = shell.read(cx);
        assert_eq!(
            s.selected_screen().unwrap().entity_id(),
            s.thread.as_ref().unwrap().1.entity_id()
        );
    });
    let onboarding = roots.5.upgrade().unwrap();
    cx.update(|_, cx| {
        onboarding.update(cx, |_, cx| {
            cx.emit(
                pioneer_desktop_onboarding::OnboardingEvent::NavigationChanged {
                    invitation_active: true,
                    setup_required: true,
                },
            )
        })
    });
    cx.run_until_parked();
    cx.update(|_, cx| {
        let s = shell.read(cx);
        assert!(s.setup_required);
        assert_eq!(
            s.navigation.snapshot().window_route(),
            WindowRoute::InvitationJoin
        );
        assert_eq!(
            s.selected_screen().unwrap().entity_id(),
            onboarding.entity_id()
        );
    });
    drop(onboarding);
    for route in [
        WindowRoute::GatewaySetup,
        WindowRoute::InvitationJoin,
        WindowRoute::Main,
    ] {
        cx.update(|_, cx| shell.read(cx).navigation.set_window_route(route));
        cx.run_until_parked();
        cx.update(|_, cx| assert_eq!(shell.read(cx).navigation.snapshot().window_route(), route));
    }
    cx.update(|window, cx| shell.update(cx, |s, cx| s.close(window, cx)));
    cx.run_until_parked();
    assert!(roots.5.upgrade().is_none());
    cx.update(|_, cx| {
        let s = shell.read(cx);
        assert!(s.thread.is_none() && s.sidebar.is_none() && s.identity.is_none());
    });
}

#[gpui_kit::test]
fn late_capabilities_enable_catalog_navigation_and_revocation_closes_access(
    cx: &mut TestAppContext,
) {
    use pioneer_client::navigation::{NavigationIntent, SemanticDestination};
    use pioneer_protocol::*;
    cx.update(gpui_kit::init);
    cx.update(crate::client_runtime::DesktopRuntimeCoordinator::install_for_test);
    let core = cx.update(|cx| {
        cx.global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .core()
    });
    let (root, cx) = cx.add_window_view(|window, cx| {
        let registrar = cx
            .global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .registrar();
        let navigation = crate::desktop_navigation::DesktopNavigationStore::new(registrar.as_ref());
        let layout = cx.new(|cx| crate::shell_state::ShellStateStore::new(window, cx));
        let shell = cx.new(|cx| super::DesktopShellView::new(navigation, layout, window, cx));
        Root::new(shell, window, cx)
    });
    cx.run_until_parked();
    assert!(cx.debug_bounds("bottom-bar-open-apps").is_none());
    let mut capabilities = AuthorizationCapabilitySnapshot {
        schema_version: AUTHORIZATION_CAPABILITY_SNAPSHOT_SCHEMA_VERSION,
        authorization_revision: 1,
        principal_id: PrincipalId::new("P00000000000000000001").unwrap(),
        role_key: "admin".into(),
        role: AuthorizationRolePresentation {
            key: "admin".into(),
            display_name: "Synthetic".into(),
            description: String::new(),
            built_in: false,
        },
        global: AuthorizationGlobalCapabilities {
            can_manage_capabilities: true,
            ..Default::default()
        },
        workspace: None,
        thread: None,
    };
    let (generation, connection) = core.current_auth_ticket();
    assert_eq!(
        core.accept_authorization_projection(generation, connection, capabilities.clone()),
        pioneer_client::authorization::AuthorizationProjectionAcceptance::Accepted
    );
    cx.run_until_parked();
    for (selector, expected) in [
        ("bottom-bar-open-apps", SemanticDestination::Apps),
        ("catalog-sidebar-plugins", SemanticDestination::Plugins),
        (
            "catalog-sidebar-mcp",
            SemanticDestination::Mcp { server_id: None },
        ),
        (
            "catalog-sidebar-skills",
            SemanticDestination::Skills { skill_id: None },
        ),
    ] {
        let button = cx
            .debug_bounds(selector)
            .expect("authorized production toolbar button");
        cx.simulate_click(button.center(), gpui_kit::Modifiers::default());
        cx.run_until_parked();
        assert_eq!(core.navigation_snapshot().destination(), &expected);
        cx.update(|_, cx| {
            let shell = root
                .read(cx)
                .view()
                .clone()
                .downcast::<super::DesktopShellView>()
                .unwrap();
            let shell = shell.read(cx);
            let feature = match expected {
                SemanticDestination::Apps | SemanticDestination::Plugins => {
                    shell.plugins.as_ref().unwrap().entity_id()
                }
                SemanticDestination::Mcp { .. } => shell.mcp.as_ref().unwrap().entity_id(),
                SemanticDestination::Skills { .. } => shell.skills.as_ref().unwrap().entity_id(),
                _ => unreachable!(),
            };
            assert_eq!(shell.selected_screen().unwrap().entity_id(), feature);
        });
    }
    for visible in [false, true] {
        let apps = cx.debug_bounds("bottom-bar-open-apps").unwrap();
        cx.simulate_click(apps.center(), gpui_kit::Modifiers::default());
        cx.run_until_parked();
        assert_eq!(
            core.navigation_snapshot().destination(),
            &SemanticDestination::Skills { skill_id: None }
        );
        cx.update(|_, cx| {
            let shell = root
                .read(cx)
                .view()
                .clone()
                .downcast::<super::DesktopShellView>()
                .unwrap();
            assert_eq!(shell.read(cx).layout.read(cx).sidebar_visible(), visible);
        });
    }

    for (details, catalog) in [
        (
            SemanticDestination::App {
                app_id: "synthetic-app".into(),
                component: None,
            },
            SemanticDestination::Apps,
        ),
        (
            SemanticDestination::Plugin {
                plugin_id: "synthetic-plugin".into(),
                component: None,
            },
            SemanticDestination::Plugins,
        ),
        (
            SemanticDestination::Mcp {
                server_id: Some("synthetic-server".into()),
            },
            SemanticDestination::Mcp { server_id: None },
        ),
        (
            SemanticDestination::Skills {
                skill_id: Some(SkillId::new("S00000000000000000001").unwrap()),
            },
            SemanticDestination::Skills { skill_id: None },
        ),
    ] {
        core.navigate(
            NavigationIntent::Navigate {
                destination: details.clone(),
            },
            None,
        );
        cx.run_until_parked();
        assert_eq!(core.navigation_snapshot().destination(), &details);
        // Retained rendering can preserve diagnostic bounds from the previous frame.
        cx.update(|window, _| window.refresh());
        cx.run_until_parked();
        assert!(cx.debug_bounds("catalog-sidebar-apps").is_none());

        core.navigate(
            NavigationIntent::Navigate {
                destination: catalog,
            },
            None,
        );
        cx.run_until_parked();
        assert!(cx.debug_bounds("catalog-sidebar-apps").is_some());
    }

    core.navigate(
        NavigationIntent::Navigate {
            destination: SemanticDestination::Threads,
        },
        None,
    );
    capabilities.authorization_revision += 1;
    capabilities.global.can_manage_capabilities = false;
    let (generation, connection) = core.current_auth_ticket();
    assert_eq!(
        core.accept_authorization_projection(generation, connection, capabilities),
        pioneer_client::authorization::AuthorizationProjectionAcceptance::Accepted
    );
    cx.run_until_parked();
    cx.update(|_, cx| {
        let shell = root
            .read(cx)
            .view()
            .clone()
            .downcast::<super::DesktopShellView>()
            .unwrap();
        assert!(!shell.read(cx).can_manage);
    });
    cx.dispatch_action(crate::desktop_navigation::OpenMcp);
    cx.run_until_parked();
    assert_eq!(
        core.navigation_snapshot().destination(),
        &SemanticDestination::Threads
    );
    // Fast copies previous debug selectors when any subtree is reused. An
    // absence assertion needs a full frame, not that retained diagnostic map.
    cx.update(|window, _| window.refresh());
    cx.run_until_parked();
    assert!(cx.debug_bounds("bottom-bar-open-apps").is_none());
}

#[gpui_kit::test]
fn production_navigation_pointer_keyboard_and_menu_share_one_transition(cx: &mut TestAppContext) {
    use crate::desktop_navigation::OpenProviders;
    use pioneer_client::{
        core::ClientScope,
        navigation::{NavigationIntent, SemanticDestination},
    };
    cx.update(gpui_kit::init);
    cx.update(crate::client_runtime::DesktopRuntimeCoordinator::install_for_test);
    let core = cx.update(|cx| {
        cx.global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .core()
    });
    core.activate_thread(
        Some("synthetic-thread".into()),
        Some("synthetic-workspace".into()),
    );
    let (root, cx) = cx.add_window_view(|window, cx| {
        let registrar = cx
            .global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .registrar();
        let navigation = crate::desktop_navigation::DesktopNavigationStore::new(registrar.as_ref());
        let layout = cx.new(|cx| crate::shell_state::ShellStateStore::new(window, cx));
        let shell = cx.new(|cx| super::DesktopShellView::new(navigation, layout, window, cx));
        Root::new(shell, window, cx)
    });
    cx.run_until_parked();
    let shell = cx.update(|_, cx| {
        root.read(cx)
            .view()
            .clone()
            .downcast::<super::DesktopShellView>()
            .unwrap()
    });
    cx.update(|_, cx| {
        cx.bind_keys([gpui_kit::KeyBinding::new(
            "ctrl-alt-p",
            OpenProviders,
            Some("DesktopShell"),
        )])
    });
    for entry in 0..3 {
        core.navigate(
            NavigationIntent::Navigate {
                destination: SemanticDestination::Threads,
            },
            None,
        );
        cx.run_until_parked();
        cx.update(|window, cx| shell.read(cx).action_region.clone().focus(window, cx));
        cx.run_until_parked();
        let before = core
            .snapshot(&ClientScope::Navigation)
            .unwrap()
            .revisions()
            .scoped()
            .get();
        match entry {
            0 => {
                let bounds = cx
                    .debug_bounds("bottom-bar-open-providers")
                    .expect("production toolbar button");
                cx.simulate_click(bounds.center(), gpui_kit::Modifiers::default());
            }
            1 => cx.simulate_keystrokes("ctrl-alt-p"),
            _ => cx.dispatch_action(OpenProviders),
        }
        cx.run_until_parked();
        assert!(matches!(
            core.navigation_snapshot().destination(),
            SemanticDestination::Providers { .. }
        ));
        assert_eq!(
            core.snapshot(&ClientScope::Navigation)
                .unwrap()
                .revisions()
                .scoped()
                .get(),
            before + 1
        );
    }
}
