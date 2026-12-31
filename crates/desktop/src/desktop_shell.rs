//! Window composition through retained capability roots.
use crate::app_context::MainAppContexts;
use crate::desktop_navigation::*;
use crate::thread_positions::MainThreadPositions;
use crate::{desktop_navigation::DesktopNavigationStore, shell_state::ShellStateStore};
use crate::{settings::WindowThemePreference, window};
use gpui_kit::component::{
    Icon, Sizable,
    button::{Button, ButtonVariants},
    h_flex,
    separator::Separator,
    theme::{Theme, ThemeMode},
};
use gpui_kit::component::{
    WindowExt,
    resizable::{h_resizable, resizable_panel},
    theme::ActiveTheme,
    v_flex,
};
use gpui_kit::{prelude::*, *};
use pioneer_desktop_apps::{AppPlacement, AppThreadRequest};
use std::sync::Arc;

struct DesktopUpdateApplyFailedNotification;

struct ReviewAlerts(tokio::sync::watch::Sender<u64>);
impl pioneer_desktop_foundation::ClientPublicationSink for ReviewAlerts {
    fn publish(&self, publication: pioneer_client::core::ClientPublicationReference) {
        let sequence = publication.snapshot().sequence().get();
        self.0.send_if_modified(|previous| {
            if sequence <= *previous {
                return false;
            }
            *previous = sequence;
            true
        });
    }
}

pub(crate) fn new_desktop_update_banner(
    cx: &mut App,
    manual_fallback: bool,
) -> Option<Entity<pioneer_desktop_update::DesktopUpdateView>> {
    let runtime = crate::client_runtime::DesktopRuntimeCoordinator::desktop_update(cx)?;
    let config = pioneer_desktop_update::DesktopUpdateConfig::new(
        t!("desktop_update.ready_title").to_string().into(),
        t!("desktop_update.downloading").to_string().into(),
        "icons/leaf.svg".into(),
        |details, window, cx| {
            use gpui_kit::component::notification::{Notification, NotificationType};
            let message = t!("desktop_update.apply_failed", error = details.as_str()).to_string();
            window.push_notification(
                Notification::new()
                    .with_type(NotificationType::Warning)
                    .id1::<DesktopUpdateApplyFailedNotification>((
                        "desktop-update-apply-failed",
                        0u64,
                    ))
                    .content(move |_, _, _| {
                        v_flex()
                            .child(
                                div()
                                    .text_sm()
                                    .opacity(0.8)
                                    .line_height(relative(1.4))
                                    .whitespace_normal()
                                    .child(message.clone()),
                            )
                            .into_any_element()
                    }),
                cx,
            );
        },
    );
    Some(cx.new(|cx| {
        let banner = pioneer_desktop_update::DesktopUpdateView::new(runtime, config, cx);
        if manual_fallback {
            banner.manual_fallback()
        } else {
            banner
        }
    }))
}

fn thread_view_target(
    navigation: &DesktopNavigationStore,
    client: &pioneer_client::core::ClientCore,
    window_active: bool,
) -> Option<String> {
    if navigation.activity(MainRoute::Threads, window_active) == RouteActivity::Dormant {
        return None;
    }
    navigation
        .snapshot()
        .navigation()
        .active_thread_id()
        .map(str::to_owned)
        .or_else(|| {
            navigation
                .is_visible(MainRoute::Threads)
                .then(|| client.prepare_thread_draft())
                .flatten()
        })
}

pub(crate) struct DesktopShellView {
    thread: Option<(String, Entity<pioneer_desktop_thread::ThreadView>)>,
    parent_positions: MainThreadPositions,
    thread_events: Option<Subscription>,
    file_viewer: Option<crate::file_viewer::FileViewer>,
    main_app_contexts: MainAppContexts,
    floating_chats: Vec<crate::floating_chat::FloatingChatWindow>,
    workspaces: Option<Entity<pioneer_desktop_workspaces::WorkspaceNavigationView>>,
    _workspace_events: Subscription,
    _task_notification_events: Subscription,
    _onboarding_events: Subscription,
    identity: Option<Arc<crate::gateway::IdentityAuthorizationBinding>>,
    identity_task: Option<Task<()>>,
    can_manage: bool,
    can_notify: bool,
    setup_required: bool,
    gateway_switcher: Option<AnyView>,
    onboarding: Option<Entity<pioneer_desktop_onboarding::OnboardingView>>,
    settings: Option<Entity<pioneer_desktop_settings::SettingsView>>,
    administration: Option<Entity<pioneer_desktop_administration::AdministrationView>>,
    providers: Option<Entity<pioneer_desktop_providers::ProviderCatalogView>>,
    mcp: Option<Entity<pioneer_desktop_mcp::McpCatalogView>>,
    skills: Option<Entity<pioneer_desktop_skills::SkillsCatalogView>>,
    plugins: Option<Entity<pioneer_desktop_packages::PackageCatalogView>>,
    app_view: Option<Entity<pioneer_desktop_apps::AppView>>,
    app_events: Option<Subscription>,
    app_panel_layout_subscription: Option<Subscription>,
    _app_catalog_events: Subscription,
    agents_document: Option<Entity<pioneer_desktop_agents_doc::AgentsDocumentEditor>>,
    task_notifications: Option<Entity<pioneer_desktop_task_notifications::TaskNotificationView>>,
    action_region: FocusHandle,
    app_menu_bar: Option<Entity<gpui_kit::component::menu::AppMenuBar>>,
    _app_menu_subscription: Option<Subscription>,
    sidebar: Option<Entity<SidebarHostView>>,
    update_fallback: Option<Entity<pioneer_desktop_update::DesktopUpdateView>>,
    navigation: Arc<DesktopNavigationStore>,
    layout: Entity<ShellStateStore>,
    _layout_subscription: Subscription,
    _activation_subscription: Subscription,
    route_task: Option<Task<()>>,
    _review_alerts: Task<()>,
    _dev_open_requests: Task<()>,
    close_task: Option<Task<()>>,
    mounted_route: Arc<DesktopRouteSnapshot>,
}
impl DesktopShellView {
    pub(crate) fn startup_thread(&self) -> Option<Entity<pioneer_desktop_thread::ThreadView>> {
        self.navigation
            .is_visible(MainRoute::Threads)
            .then(|| self.thread.as_ref().map(|(_, view)| view.clone()))
            .flatten()
    }

    fn selected_screen(&self) -> Option<AnyView> {
        let route = self.navigation.snapshot();
        if route.window_route() != WindowRoute::Main {
            self.onboarding.as_ref().map(|root| root.clone().into())
        } else {
            match route.route() {
                MainRoute::Plugins | MainRoute::Apps => {
                    self.plugins.as_ref().map(|root| root.clone().into())
                }
                MainRoute::Threads => self.thread.as_ref().map(|(_, root)| root.clone().into()),
                MainRoute::AgentsDoc => self
                    .agents_document
                    .as_ref()
                    .map(|root| root.clone().into()),
                MainRoute::Providers => self.providers.as_ref().map(|root| root.clone().into()),
                MainRoute::Administration => {
                    self.administration.as_ref().map(|root| root.clone().into())
                }
                MainRoute::Mcp | MainRoute::McpDetails => {
                    self.mcp.as_ref().map(|root| root.clone().into())
                }
                MainRoute::Skills | MainRoute::SkillDetails => {
                    self.skills.as_ref().map(|root| root.clone().into())
                }
                MainRoute::Settings => self.settings.as_ref().map(|root| root.clone().into()),
            }
        }
    }

    fn sync_sidebar_width(&self, cx: &mut App) {
        let width = if self.layout.read(cx).sidebar_visible() {
            self.layout.read(cx).sidebar_width()
        } else {
            px(0.)
        };
        if let Some(view) = &self.plugins {
            view.update(cx, |view, cx| view.set_sidebar_width(width, cx));
        }
        if let Some(view) = &self.providers {
            view.update(cx, |view, cx| view.set_sidebar_width(width, cx));
        }
        if let Some(view) = &self.mcp {
            view.update(cx, |view, cx| view.set_sidebar_width(width, cx));
        }
        if let Some(view) = &self.skills {
            view.update(cx, |view, cx| view.set_sidebar_width(width, cx));
        }
    }
    fn sync_activity(&self, active: bool, cx: &mut App) {
        let active = active && self.navigation.snapshot().window_route() == WindowRoute::Main;
        if let Some(view) = &self.providers {
            view.update(cx, |view, cx| view.set_window_active(active, cx));
        }
        if let Some(view) = &self.administration {
            view.update(cx, |view, cx| view.set_window_active(active, cx));
        }
        if let Some(view) = &self.mcp {
            view.update(cx, |view, cx| view.set_window_active(active, cx));
        }
        if let Some(view) = &self.skills {
            view.update(cx, |view, cx| view.set_window_active(active, cx));
        }
        if let Some(view) = &self.plugins {
            view.update(cx, |view, cx| view.set_window_active(active, cx));
        }
        if let Some(view) = &self.settings {
            view.update(cx, |view, cx| {
                view.set_active(
                    active && self.navigation.is_visible(MainRoute::Settings),
                    cx,
                )
            });
        }
    }
    fn sync_chrome(&mut self, cx: &mut Context<Self>) {
        let route = self.navigation.snapshot();
        let capabilities = self
            .identity
            .as_ref()
            .and_then(|binding| binding.publication())
            .and_then(|p| {
                p.capabilities
                    .snapshot(route.navigation().workspace_id(), None)
                    .or_else(|| p.capabilities.snapshot(None, None))
            })
            .map(|p| pioneer_client::authorization::principal_presentation_capabilities(&p))
            .unwrap_or_default();
        let next = (
            capabilities.can_manage_capabilities,
            capabilities.can_read_own_notifications,
        );
        if (self.can_manage, self.can_notify) != next {
            (self.can_manage, self.can_notify) = next;
            cx.notify();
        }
    }
    fn open_agents_document(
        &mut self,
        scope: pioneer_client::agents_doc::scope::AgentsDocEditorScope,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        cx.global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .core()
            .navigate(
                pioneer_client::navigation::NavigationIntent::OpenAgentsDocument { scope },
                None,
            );
        crate::client_runtime::DesktopRuntimeCoordinator::deliver_pending(cx);
        self.mount_agents_document(window, cx);
    }
    fn mount_agents_document(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let route = self.navigation.snapshot();
        let scope = route.navigation().agents_document_scope();
        if self
            .agents_document
            .as_ref()
            .map(|view| view.read(cx).scope())
            == scope
        {
            return;
        }
        if let Some(view) = self.agents_document.take() {
            view.update(cx, |view, cx| view.flush_pending_save(window, cx));
        }
        if let Some(scope) = scope {
            let runtime = cx.global::<crate::client_runtime::DesktopRuntimeCoordinator>();
            self.agents_document = Some(pioneer_desktop_agents_doc::AgentsDocumentEditor::new(
                pioneer_desktop_agents_doc::AgentsDocumentConfig::new(
                    runtime.core(),
                    runtime.registrar(),
                    scope.clone(),
                ),
                window,
                cx,
            ));
        }
    }
    pub(crate) fn handle_invitation_url(
        &mut self,
        uri: String,
        _: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Ok(presentation) = pioneer_protocol::InvitationPresentation::parse(&uri) else {
            return;
        };
        if presentation.app_url_scheme()
            != pioneer_protocol::PioneerAppUrlScheme::for_current_build()
        {
            return;
        }
        cx.global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .core()
            .onboarding_intent(
                pioneer_client::gateway::onboarding_runtime::OnboardingIntent::Invitation {
                    intent:
                        pioneer_client::gateway::invitation_controller::InvitationIntent::Open {
                            uri: pioneer_protocol::AuthSecretString::new(uri),
                        },
                },
            );
    }
    fn open_floating_chat(
        &mut self,
        workspace_id: String,
        thread_id: String,
        cx: &mut Context<Self>,
    ) {
        let shell = cx.weak_entity();
        let client = cx
            .global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .core();
        let generation = client.authorization_connection_generation();
        cx.defer(move |cx| {
            let _ = shell.update(cx, |view, cx| {
                if view.close_task.is_some()
                    || client.authorization_connection_generation() != generation
                {
                    return;
                }
                let windows = cx.windows();
                view.floating_chats
                    .retain(|chat| windows.contains(&chat.handle));
                if let Ok(opening) = crate::floating_chat::open(workspace_id, thread_id, cx) {
                    cx.spawn(async move |shell, cx| {
                        if let Ok(chat) = opening.await {
                            cx.update(|cx| {
                                let _ = Self::retain_floating_chat(&shell, chat, None, cx);
                            });
                        }
                    })
                    .detach();
                }
            });
        });
    }

    fn title_bar(&self, cx: &mut Context<Self>) -> AnyElement {
        let invitation_active = self.navigation.snapshot().window_route()
            == crate::desktop_navigation::WindowRoute::InvitationJoin;

        let theme_icon = if cx.theme().mode.is_dark() {
            gpui_kit::component::IconName::Sun
        } else {
            gpui_kit::component::IconName::Moon
        };

        let is_gateway_setup_required = self.setup_required;
        let show_gateway_switcher = !invitation_active;
        let show_task_notifications = !is_gateway_setup_required && self.can_notify;

        gpui_kit::component::TitleBar::new()
            .child(
                h_flex()
                    .w_full()
                    .pr_4()
                    .justify_between()
                    .items_center()
                    .bg(cx.theme().title_bar)
                    .child(
                        h_flex()
                            .h_full()
                            .items_center()
                            .children(
                                self.app_menu_bar.clone().map(|bar| {
                                    div().w(px(144.)).h_full().flex_shrink_0().child(bar)
                                }),
                            )
                            .child(if show_gateway_switcher {
                                self.gateway_switcher
                                    .as_ref()
                                    .expect("mounted gateway switcher")
                                    .clone()
                                    .into_any_element()
                            } else {
                                div().into_any_element()
                            }),
                    )
                    .child(
                        h_flex()
                            .h_full()
                            .gap_1()
                            .items_center()
                            .child(if show_task_notifications {
                                div()
                                    .children(self.task_notifications.clone())
                                    .into_any_element()
                            } else {
                                div().into_any_element()
                            })
                            .child(if show_task_notifications {
                                Separator::vertical().h_4().mx_0p5().into_any_element()
                            } else {
                                div().into_any_element()
                            })
                            .child(
                                Button::new("toggle-theme")
                                    .ghost()
                                    .small()
                                    .compact()
                                    .child(Icon::new(theme_icon).size_3p5().opacity(0.6))
                                    .on_click(|_, window, cx| {
                                        let (mode, theme_preference) = if cx.theme().mode.is_dark()
                                        {
                                            (ThemeMode::Light, WindowThemePreference::Light)
                                        } else {
                                            (ThemeMode::Dark, WindowThemePreference::Dark)
                                        };
                                        Theme::change(mode, Some(window), cx);
                                        window::persist_theme_preference(
                                            window,
                                            theme_preference,
                                            cx,
                                        );
                                    }),
                            ),
                    ),
            )
            .into_any_element()
    }
    pub(crate) fn new(
        navigation: Arc<DesktopNavigationStore>,
        layout: Entity<ShellStateStore>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let (client, registrar) = {
            let runtime = cx.global::<crate::client_runtime::DesktopRuntimeCoordinator>();
            (runtime.core(), runtime.registrar())
        };
        if !cx.has_global::<pioneer_desktop_foundation::ImageViewConfig>() {
            cx.set_global(pioneer_desktop_foundation::ImageViewConfig::new(
                client.clone(),
                registrar.clone(),
                Arc::new(crate::platform::images::DesktopImageViews(client.clone())),
            ));
        }
        let onboarding = pioneer_desktop_onboarding::OnboardingView::new(
            pioneer_desktop_onboarding::OnboardingConfig {
                client: client.clone(),
                bindings: registrar.clone(),
                photos: std::rc::Rc::new(crate::profile_photo::DesktopProfilePhotoPort),
            },
            window,
            cx,
        );
        let onboarding_events = cx.subscribe(&onboarding, |view, _, event, cx| match event {
            pioneer_desktop_onboarding::OnboardingEvent::NavigationChanged {
                invitation_active,
                setup_required,
            } => {
                let changed = view.setup_required != *setup_required;
                view.setup_required = *setup_required;
                if changed {
                    cx.notify();
                }
                view.navigation.set_window_route(if *invitation_active {
                    WindowRoute::InvitationJoin
                } else if *setup_required {
                    WindowRoute::GatewaySetup
                } else {
                    WindowRoute::Main
                });
            }
            pioneer_desktop_onboarding::OnboardingEvent::Authenticated { .. } => {}
        });
        let settings = pioneer_desktop_settings::SettingsView::new(
            crate::platform::settings::settings_config(client.clone(), cx),
            window,
            cx,
        );
        let providers = pioneer_desktop_providers::ProviderCatalogView::new(
            crate::platform::providers::provider_config(client.clone(), cx),
            window,
            cx,
        );
        let administration = pioneer_desktop_administration::AdministrationView::new(
            crate::platform::administration::administration_config(client.clone(), cx),
            window,
            cx,
        );
        let mcp = pioneer_desktop_mcp::McpCatalogView::new(
            pioneer_desktop_mcp::McpCatalogConfig::new(client.clone(), registrar.clone()),
            window,
            cx,
        );
        let skills = pioneer_desktop_skills::SkillsCatalogView::new(
            pioneer_desktop_skills::SkillsCatalogConfig::new(client.clone(), registrar.clone()),
            window,
            cx,
        );
        let details_client = client.clone();
        let details_registrar = registrar.clone();
        let plugins = pioneer_desktop_packages::PackageCatalogView::new(
            client.clone(),
            registrar.clone(),
            Box::new(move |kind, workspace, plugin, component, window, cx| {
                if let Some(id) = component.mcp_installation_id.clone() {
                    let view = pioneer_desktop_mcp::McpCatalogView::new_package_details(
                        pioneer_desktop_mcp::McpCatalogConfig::new(
                            details_client.clone(),
                            details_registrar.clone(),
                        ),
                        kind,
                        workspace.to_owned(),
                        plugin.to_owned(),
                        id,
                        window,
                        cx,
                    );
                    let sidebar = view.read(cx).sidebar();
                    let bounds_owner = view.downgrade();
                    Some(pioneer_desktop_packages::PluginComponentDetails::new(
                        view.into(),
                        sidebar,
                        move |width, active, cx| {
                            let _ = bounds_owner.update(cx, |view, cx| {
                                view.set_embedded_context(width, active, cx)
                            });
                        },
                    ))
                } else {
                    component.skill_id.clone().map(|id| {
                        let view = pioneer_desktop_skills::SkillsCatalogView::new_package_details(
                            pioneer_desktop_skills::SkillsCatalogConfig::new(
                                details_client.clone(),
                                details_registrar.clone(),
                            ),
                            kind,
                            workspace.to_owned(),
                            plugin.to_owned(),
                            id,
                            window,
                            cx,
                        );
                        let sidebar = view.read(cx).sidebar();
                        let bounds_owner = view.downgrade();
                        pioneer_desktop_packages::PluginComponentDetails::new(
                            view.into(),
                            sidebar,
                            move |width, active, cx| {
                                let _ = bounds_owner.update(cx, |view, cx| {
                                    view.set_embedded_context(width, active, cx)
                                });
                            },
                        )
                    })
                }
            }),
            window,
            cx,
        );
        let identity = crate::gateway::IdentityAuthorizationBinding::new(registrar.as_ref());
        let mut identity_changes = identity.watch();
        let identity_task = cx.spawn(async move |view, cx| {
            while identity_changes.changed().await.is_ok() {
                if view.update(cx, |view, cx| view.sync_chrome(cx)).is_err() {
                    break;
                }
            }
        });
        let config = pioneer_desktop_task_notifications::TaskNotificationConfig::new(
            client.clone(),
            registrar.clone(),
            pioneer_desktop_task_notifications::TaskNotificationLabels::new(
                t!("tasks.notifications.title").to_string(),
                t!("tasks.notifications.task").to_string(),
                t!("tasks.notifications.loading").to_string(),
                t!("tasks.notifications.empty").to_string(),
                t!("tasks.notifications.completed").to_string(),
                t!("tasks.notifications.mark_read").to_string(),
            )
            .history(
                t!("tasks.notifications.open").to_string(),
                t!("tasks.notifications.mark_all_read").to_string(),
                t!("tasks.notifications.read").to_string(),
                t!("tasks.notifications.unread").to_string(),
                t!("tasks.notifications.retry").to_string(),
                t!("tasks.notifications.loading_failed").to_string(),
            )
            .terminal_statuses(
                t!("timeline.task.status.failed").to_string(),
                t!("timeline.task.status.blocked").to_string(),
                t!("timeline.task.status.cancelled").to_string(),
                t!("tasks.notifications.timed_out").to_string(),
            )
            .time_formatter(|at| {
                pioneer_desktop_thread::format_local_timestamp(at.saturating_mul(1000))
            }),
        );
        let task_notifications =
            cx.new(|cx| pioneer_desktop_task_notifications::TaskNotificationView::new(config, cx));
        let task_notification_events =
            cx.subscribe_in(&task_notifications, window, |view, _, event, window, cx| {
                let pioneer_desktop_task_notifications::TaskNotificationEvent::OpenThread {
                    ..
                } = event;
                crate::client_runtime::DesktopRuntimeCoordinator::deliver_pending(cx);
                view.mount_thread(window, cx);
            });
        let desktop_update = new_desktop_update_banner(cx, false);
        let workspace_config = workspace_navigation_config(client.clone(), registrar.clone());
        let workspaces = cx.new(|cx| {
            pioneer_desktop_workspaces::WorkspaceNavigationView::new(workspace_config, cx)
        });
        let workspace_events = cx.subscribe_in(
            &workspaces,
            window,
            |view, _, event, window, cx| match event {
                pioneer_desktop_workspaces::WorkspaceNavigationEvent::OpenThread { .. } => {
                    view.mount_thread(window, cx)
                }
                pioneer_desktop_workspaces::WorkspaceNavigationEvent::OpenThreadInWindow {
                    workspace_id,
                    thread_id,
                } => view.open_floating_chat(workspace_id.clone(), thread_id.clone(), cx),
                pioneer_desktop_workspaces::WorkspaceNavigationEvent::OpenAgentsDocument {
                    scope,
                } => view.open_agents_document(scope.clone(), window, cx),
            },
        );
        navigation.set_window_route(if client.onboarding_setup_required() {
            WindowRoute::GatewaySetup
        } else {
            WindowRoute::Main
        });
        let mut requests = client.dev_open_requests();
        let dev_client = client.clone();
        let dev_open_requests = cx.spawn_in(window, async move |shell, cx| {
            loop {
                let (generation, target) = match requests.recv().await {
                    Ok(message) => message,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                };
                if shell
                    .update_in(cx, |shell, window, cx| {
                        if !shell.setup_required && dev_client.accept_dev_open(generation, &target)
                        {
                            shell.open_app_view(target.workspace_id, target.app_id, window, cx);
                        }
                    })
                    .is_err()
                {
                    break;
                }
            }
        });
        let app_catalog_events = cx.subscribe_in(
            &plugins,
            window,
            |shell, _, event: &pioneer_desktop_packages::PackageCatalogEvent, window, cx| {
                match event {
                    pioneer_desktop_packages::PackageCatalogEvent::OpenApp {
                        workspace_id,
                        app_id,
                    } => shell.open_app_view(workspace_id.clone(), app_id.clone(), window, cx),
                }
            },
        );
        let plugins_sidebar =
            pioneer_desktop_packages::PackageCatalogView::sidebar_surface(&plugins, cx);
        let action_region = cx.focus_handle();
        let sidebar = cx.new(|cx| SidebarHostView {
            action_region: action_region.clone(),
            workspaces: workspaces.clone(),
            desktop_update,
            navigation: navigation.clone(),
            settings: settings.read(cx).sidebar_surface(),
            providers: providers.read(cx).sidebar(),
            administration: administration.read(cx).sidebar(),
            mcp: mcp.read(cx).sidebar(),
            plugins_sidebar,
            skills: skills.read(cx).sidebar(),
        });
        let layout_subscription = cx.observe(&layout, |view, _, cx| {
            view.sync_sidebar_width(cx);
            cx.notify();
        });
        let scope = pioneer_client::core::ClientScope::WorkflowReviewAlert;
        let initial = client
            .snapshot(&scope)
            .map_or(0, |p| p.snapshot().sequence().get());
        let (sender, mut alerts) = tokio::sync::watch::channel(initial);
        let sink: Arc<dyn pioneer_desktop_foundation::ClientPublicationSink> =
            Arc::new(ReviewAlerts(sender));
        let registration = registrar.register(scope, Arc::downgrade(&sink));
        let review_alerts = cx.spawn_in(window, async move |view, cx| {
            let _binding = (registration, sink);
            while alerts.changed().await.is_ok() {
                if view
                    .update_in(cx, |view, window, cx| {
                        if view.can_notify && !view.setup_required {
                            window.push_notification(
                                gpui_kit::component::notification::Notification::new()
                                    .title(t!("timeline.workflow.attention").to_string()),
                                cx,
                            );
                        }
                    })
                    .is_err()
                {
                    break;
                }
            }
        });
        let mut changes = navigation.watch();
        let route_task = cx.spawn_in(window, async move |view, cx| {
            while changes.changed().await.is_ok() {
                if view
                    .update_in(cx, |view, window, cx| {
                        let route = view.navigation.snapshot();
                        let previous = &view.mounted_route;
                        let route_changed = previous.navigation().destination()
                            != route.navigation().destination()
                            || previous.route() != route.route()
                            || previous.window_route() != route.window_route()
                            || previous.navigation().workspace_id()
                                != route.navigation().workspace_id()
                            || (route.route() == MainRoute::Threads
                                && previous.navigation().active_thread_id()
                                    != route.navigation().active_thread_id());
                        if route_changed {
                            window.close_all_dialogs(cx);
                            window.close_sheet(cx);
                        }
                        view.mounted_route = route;
                        if let Some(sidebar) = &view.sidebar {
                            sidebar.update(cx, |_, cx| cx.notify());
                        }
                        view.sync_chrome(cx);
                        view.mount_agents_document(window, cx);
                        view.sync_activity(window.is_window_active(), cx);
                        view.mount_thread(window, cx);
                        cx.notify();
                    })
                    .is_err()
                {
                    break;
                }
            }
        });
        let activation_subscription = cx.observe_window_activation(window, |view, window, cx| {
            if let Some((_, thread)) = &view.thread {
                thread.update(cx, |thread, cx| {
                    thread.set_window_active(window.is_window_active(), cx)
                });
            }
            view.sync_activity(window.is_window_active(), cx);
        });
        let shell = cx.weak_entity();
        window.on_window_should_close(cx, move |window, cx| {
            shell
                .update(cx, |view, cx| view.request_close(window, cx))
                .unwrap_or(true)
        });
        let gateway_switcher = Some(onboarding.read(cx).gateway_switcher_surface());
        let app_menu_bar = crate::menu::new_client_menu_bar(cx);
        let app_menu_subscription = app_menu_bar.as_ref().map(|_| {
            cx.observe_global::<crate::menu::ClientMenusChanged>(|shell, cx| {
                if let Some(bar) = &shell.app_menu_bar {
                    bar.update(cx, |bar, cx| bar.reload(cx));
                }
            })
        });
        let mut view = Self {
            thread: None,
            parent_positions: MainThreadPositions::default(),
            thread_events: None,
            _review_alerts: review_alerts,
            _dev_open_requests: dev_open_requests,
            file_viewer: None,
            main_app_contexts: MainAppContexts::default(),
            floating_chats: Vec::new(),
            workspaces: Some(workspaces),
            _workspace_events: workspace_events,
            _task_notification_events: task_notification_events,
            _onboarding_events: onboarding_events,
            identity: Some(identity),
            identity_task: Some(identity_task),
            can_manage: false,
            can_notify: false,
            setup_required: client.onboarding_setup_required(),
            gateway_switcher,
            onboarding: Some(onboarding),
            settings: Some(settings),
            providers: Some(providers),
            administration: Some(administration),
            mcp: Some(mcp),
            skills: Some(skills),
            plugins: Some(plugins),
            app_view: None,
            app_panel_layout_subscription: None,
            app_events: None,
            _app_catalog_events: app_catalog_events,
            agents_document: None,
            task_notifications: Some(task_notifications),
            action_region,
            app_menu_bar,
            _app_menu_subscription: app_menu_subscription,
            mounted_route: navigation.snapshot(),
            sidebar: Some(sidebar),
            update_fallback: new_desktop_update_banner(cx, true),
            navigation,
            layout,
            _layout_subscription: layout_subscription,
            _activation_subscription: activation_subscription,
            route_task: Some(route_task),
            close_task: None,
        };
        view.sync_sidebar_width(cx);
        view.sync_activity(window.is_window_active(), cx);
        view.sync_chrome(cx);
        view.mount_agents_document(window, cx);
        view.mount_thread(window, cx);
        view
    }

    fn close_file_viewer(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(viewer) = self.file_viewer.take() {
            if let Some((_, thread)) = &self.thread {
                thread.update(cx, |thread, cx| {
                    thread.set_file_viewer_open(false, window, cx)
                });
            }
            self.sync_app_visibility(window, cx);
            viewer.restore_focus(window, cx);
            cx.notify();
        }
    }

    fn retire_thread(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.file_viewer.take();
        self.thread_events.take();
        if let Some((_, thread)) = self.thread.take() {
            // Retained frame/element references may outlive this shell owner.
            // Hide native children while the old feature is still addressable.
            thread.update(cx, |thread, cx| thread.set_visible(false, window, cx));
        }
    }

    fn mount_thread(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let expanded = self.app_view.as_ref().is_some_and(|view| {
            view.read(cx).placement() == pioneer_desktop_apps::AppPlacement::Expanded
        });
        let visible = self.navigation.is_visible(MainRoute::Threads) && !expanded;
        if !visible {
            self.file_viewer.take();
        }
        self.mount_thread_view(visible, window, cx);
        self.sync_app_visibility(window, cx);
    }

    fn sync_app_visibility(&self, window: &Window, cx: &mut App) {
        if let Some(view) = &self.app_view {
            let main = self.navigation.snapshot().window_route() == WindowRoute::Main
                && self.file_viewer.is_none();
            let sidebar_visible =
                pioneer_desktop_thread::ThreadView::window_app_panel_visible(window, cx);
            let thread = self.navigation.snapshot().route() == MainRoute::Threads;
            view.update(cx, |view, cx| {
                view.set_visible(
                    main && (view.placement() != pioneer_desktop_apps::AppPlacement::Right
                        || !thread
                        || sidebar_visible),
                    cx,
                )
            });
        }
    }

    fn mount_thread_view(&mut self, visible: bool, window: &mut Window, cx: &mut Context<Self>) {
        let (client, registrar) = {
            let runtime = cx.global::<crate::client_runtime::DesktopRuntimeCoordinator>();
            (runtime.core(), runtime.registrar())
        };
        self.main_app_contexts.retain_current(&client);
        let target = thread_view_target(&self.navigation, &client, window.is_window_active());
        self.parent_positions.reconcile(
            target.as_deref(),
            self.navigation.snapshot().navigation().lineage(),
            self.thread.as_ref(),
            cx,
        );
        if self.thread.as_ref().map(|(id, _)| id) == target.as_ref() {
            if let Some((_, thread)) = &self.thread
                && thread.read(cx).is_visible() != visible
            {
                thread.update(cx, |thread, cx| thread.set_visible(visible, window, cx));
            }
            return;
        }
        self.retire_thread(window, cx);
        let Some(thread_id) = target.filter(|_| visible) else {
            return;
        };
        let Some(config) = thread_view_config(client, registrar, thread_id.clone()) else {
            return;
        };
        let config = config
            .with_pending_app_context(self.main_app_contexts.for_mount(&thread_id))
            .with_reading_position(self.parent_positions.take(&thread_id));
        let thread = pioneer_desktop_thread::ThreadView::new(config, window, cx);
        self.thread_events = Some(cx.subscribe_in(
            &thread,
            window,
            |view, thread, event: &pioneer_desktop_thread::ThreadNavigationEvent, window, cx| {
                use pioneer_client::navigation::{
                    NavigationIntent, SemanticDestination, TaskThreadLineage,
                };
                let core = cx
                    .global::<crate::client_runtime::DesktopRuntimeCoordinator>()
                    .core();
                match event {
                    pioneer_desktop_thread::ThreadNavigationEvent::OpenFileViewer(
                        content,
                        controls,
                    ) => {
                        if view.file_viewer.is_none() && thread.read(cx).is_visible() {
                            view.file_viewer = Some(crate::file_viewer::FileViewer::new(
                                content.clone(),
                                controls.clone(),
                                Self::close_file_viewer,
                                window,
                                cx,
                            ));
                            thread.update(cx, |thread, cx| {
                                thread.set_file_viewer_open(true, window, cx)
                            });
                            view.sync_app_visibility(window, cx);
                            cx.notify();
                        }
                        return;
                    }
                    pioneer_desktop_thread::ThreadNavigationEvent::CloseFileViewer => {
                        view.close_file_viewer(window, cx);
                        return;
                    }
                    pioneer_desktop_thread::ThreadNavigationEvent::OpenTaskThread {
                        parent_thread_id,
                        child_thread_id,
                        title,
                    } => {
                        let _opening_action = pioneer_client::threads::opening::desktop_action();
                        if let Some(workspace) = core.navigation_snapshot().workspace_id() {
                            core.navigate(
                                NavigationIntent::PushTaskThread {
                                    entry: TaskThreadLineage::new(
                                        parent_thread_id.clone(),
                                        child_thread_id.clone(),
                                        workspace.to_owned(),
                                        title.clone(),
                                    ),
                                },
                                None,
                            );
                        } else {
                            core.observe_unavailable_task_selection();
                        }
                    }
                    pioneer_desktop_thread::ThreadNavigationEvent::CloseTaskThread => {
                        let _opening_action = pioneer_client::threads::opening::desktop_action();
                        core.navigate(NavigationIntent::PopTaskThread, None);
                    }
                    pioneer_desktop_thread::ThreadNavigationEvent::OpenApp {
                        workspace_id,
                        app_id,
                    } => {
                        if thread.read(cx).is_visible() {
                            view.open_app_view(workspace_id.clone(), app_id.clone(), window, cx);
                        }
                    }
                    pioneer_desktop_thread::ThreadNavigationEvent::OpenMcpServer { server_id } => {
                        core.navigate(
                            NavigationIntent::Navigate {
                                destination: core.navigation_snapshot().workspace_id().map_or(
                                    SemanticDestination::Mcp {
                                        server_id: Some(server_id.clone()),
                                    },
                                    |workspace| core.mcp_destination(workspace, server_id),
                                ),
                            },
                            None,
                        );
                    }
                }
                crate::client_runtime::DesktopRuntimeCoordinator::deliver_pending(cx);
                view.mount_thread(window, cx);
            },
        ));
        self.thread = Some((thread_id.to_owned(), thread));
    }
    fn open_thread_from_app(
        &mut self,
        request: AppThreadRequest,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Result<Task<Result<(), &'static str>>, &'static str> {
        if self.close_task.is_some()
            || self.app_view.as_ref().map(Entity::entity_id) != Some(request.view_id)
        {
            return Err("host.app_view_unavailable");
        }
        if request.thread_id.is_none()
            && matches!(
                request.placement,
                AppPlacement::Right | AppPlacement::Bottom
            )
        {
            crate::client_runtime::DesktopRuntimeCoordinator::deliver_pending(cx);
            if self.navigation.is_visible(MainRoute::Threads) {
                return self
                    .attach_to_main_thread(request, window, cx)
                    .map(|()| Task::ready(Ok(())));
            }
        }

        let windows = cx.windows();
        self.floating_chats
            .retain(|chat| windows.contains(&chat.handle));
        let view_id = request.view_id;
        let opening = crate::floating_chat::open_from_app(
            request.source,
            request.thread_id,
            request.authorization,
            request.exact_read,
            &self.floating_chats,
            cx,
        )?;
        Ok(cx.spawn(async move |shell, cx| {
            if let Some(chat) = opening.await? {
                cx.update(|cx| Self::retain_floating_chat(&shell, chat, Some(view_id), cx))?;
            }
            Ok(())
        }))
    }

    fn retain_floating_chat(
        shell: &WeakEntity<Self>,
        chat: crate::floating_chat::FloatingChatWindow,
        app_view: Option<EntityId>,
        cx: &mut App,
    ) -> Result<(), &'static str> {
        let handle = chat.handle;
        let retained = shell
            .update(cx, |view, _| {
                if view.close_task.is_some()
                    || app_view
                        .is_some_and(|id| view.app_view.as_ref().map(Entity::entity_id) != Some(id))
                {
                    return false;
                }
                view.floating_chats.push(chat);
                true
            })
            .unwrap_or(false);
        if retained {
            Ok(())
        } else {
            let _ = handle.update(cx, |_, window, _| window.remove_window());
            Err("host.app_view_unavailable")
        }
    }

    fn attach_to_main_thread(
        &mut self,
        request: AppThreadRequest,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Result<(), &'static str> {
        let client = cx
            .global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .core();
        let route = self.navigation.snapshot();
        let current = client.navigation_snapshot();
        let workspace = request.source.workspace_id.as_str();
        let auth = client.current_auth().ok_or("host.app_view_unavailable")?;
        if client.authorization_connection_generation() != request.authorization
            || route.navigation().workspace_id() != Some(workspace)
            || current.workspace_id() != Some(workspace)
            || current.active_thread_id() != route.navigation().active_thread_id()
            || current.destination() != route.navigation().destination()
            || (request.placement == AppPlacement::Right
                && !pioneer_desktop_thread::ThreadView::window_app_panel_visible(window, cx))
        {
            return Err("host.app_view_unavailable");
        }

        // The requesting AppView is being updated. Mount the normal target
        // without reading or updating that AppView again.
        self.mount_thread_view(true, window, cx);
        let (thread_id, thread) = self.thread.as_ref().ok_or("host.thread_unavailable")?;
        let current = client.navigation_snapshot();
        let current_target = current
            .active_thread_id()
            .or_else(|| current.draft(workspace))
            .map(str::to_owned)
            .or_else(|| client.thread_start_snapshot().pending_thread_id);
        if current.destination() != route.navigation().destination()
            || current_target.as_ref() != Some(thread_id)
        {
            return Err("host.thread_unavailable");
        }
        let context = self.main_app_contexts.attach(
            &client,
            thread_id,
            request.source,
            request.authorization,
            auth.principal.id,
        )?;
        thread.update(cx, |thread, cx| {
            thread.set_pending_app_context(Some(context), cx);
            thread.focus_composer(window, cx);
        });
        cx.notify();
        Ok(())
    }

    // Floating conversations share the main window's App host.
    pub(crate) fn open_from_chat(workspace: String, app: String, cx: &mut App) {
        for handle in cx.windows() {
            let opened = handle.update(cx, |root, window, cx| {
                let Ok(root) = root.clone().downcast::<gpui_kit::component::Root>() else {
                    return false;
                };
                let content = root.read(cx).view().clone();
                let Ok(shell) = content.downcast::<Self>() else {
                    return false;
                };
                shell.update(cx, |view, cx| {
                    view.open_app_view(workspace.clone(), app.clone(), window, cx)
                });
                window.activate_window();
                true
            });
            if matches!(opened, Ok(true)) {
                break;
            }
        }
    }

    fn open_app_view(
        &mut self,
        workspace: String,
        app: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        pioneer_desktop_thread::ThreadView::set_window_app_panel(window, None, cx);
        let height = self.layout.read(cx).app_height();
        pioneer_desktop_thread::ThreadView::set_window_app_bottom(window, None, height, cx);
        self.app_events.take();
        if let Some(previous) = self.app_view.take() {
            previous.read(cx).hide(cx);
        }
        let client = cx
            .global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .core();
        let shell = cx.weak_entity();
        let open_thread = Box::new(move |request, window: &mut Window, cx: &mut App| {
            shell
                .update(cx, |view, cx| {
                    view.open_thread_from_app(request, window, cx)
                })
                .unwrap_or(Err("host.app_view_unavailable"))
        });
        let Ok(view) =
            pioneer_desktop_apps::AppView::new(client, workspace, app, open_thread, window, cx)
        else {
            return;
        };
        self.app_events = Some(cx.subscribe_in(
            &view,
            window,
            |shell, _, event: &pioneer_desktop_apps::AppViewEvent, window, cx| {
                if matches!(event, pioneer_desktop_apps::AppViewEvent::Close) {
                    pioneer_desktop_thread::ThreadView::set_window_app_panel(window, None, cx);
                    let height = shell.layout.read(cx).app_height();
                    pioneer_desktop_thread::ThreadView::set_window_app_bottom(
                        window, None, height, cx,
                    );
                    shell.app_view.take();
                    shell.app_events.take();
                    window.focus(&shell.action_region, cx);
                } else {
                    let panel = shell
                        .app_view
                        .as_ref()
                        .filter(|view| {
                            view.read(cx).placement() == pioneer_desktop_apps::AppPlacement::Right
                        })
                        .map(|view| view.clone().into());
                    pioneer_desktop_thread::ThreadView::set_window_app_panel(window, panel, cx);
                    let bottom = shell
                        .app_view
                        .as_ref()
                        .filter(|view| {
                            view.read(cx).placement() == pioneer_desktop_apps::AppPlacement::Bottom
                        })
                        .map(|view| view.clone().into());
                    let height = shell.layout.read(cx).app_height();
                    pioneer_desktop_thread::ThreadView::set_window_app_bottom(
                        window, bottom, height, cx,
                    );
                }
                shell.mount_thread(window, cx);
                cx.notify();
            },
        ));
        self.app_panel_layout_subscription = Some(
            pioneer_desktop_thread::ThreadView::observe_window_app_panel(
                window,
                cx,
                |shell, _, height, window, cx| {
                    if shell.layout.read(cx).app_height() != height {
                        shell
                            .layout
                            .update(cx, |layout, cx| layout.set_app_height(height, cx));
                    }
                    shell.sync_app_visibility(window, cx);
                },
            ),
        );
        self.file_viewer.take();
        self.app_view = Some(view);
        if let Some((_, thread)) = &self.thread {
            thread.update(cx, |thread, cx| thread.set_visible(false, window, cx));
        }
        cx.notify();
    }
    fn activate_navigation(&mut self, route: MainRoute, cx: &mut Context<Self>) {
        use pioneer_client::navigation::{NavigationIntent, SemanticDestination, SettingsRoute};
        let current = self.navigation.snapshot();
        if route.catalog_section().is_none()
            && (current.route() == route
                || (route == MainRoute::Threads && current.route() == MainRoute::AgentsDoc))
        {
            self.layout
                .update(cx, |layout, cx| layout.toggle_sidebar(cx));
            return;
        }
        let destination = match route {
            MainRoute::Threads => SemanticDestination::Threads,
            MainRoute::Providers => SemanticDestination::Providers {
                filter: current.navigation().providers_route(),
            },
            MainRoute::Administration => SemanticDestination::Administration {
                route: current.navigation().administration_route(),
            },
            MainRoute::Settings => SemanticDestination::Settings {
                route: SettingsRoute::Account,
            },
            MainRoute::Mcp if self.can_manage => SemanticDestination::Mcp { server_id: None },
            MainRoute::Apps if self.can_manage => SemanticDestination::Apps,
            MainRoute::Plugins if self.can_manage => SemanticDestination::Plugins,
            MainRoute::Skills if self.can_manage => SemanticDestination::Skills { skill_id: None },
            _ => return,
        };
        if route.catalog_section().is_some() && !self.layout.read(cx).sidebar_visible() {
            self.layout
                .update(cx, |layout, cx| layout.toggle_sidebar(cx));
        }
        cx.global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .core()
            .navigate(NavigationIntent::Navigate { destination }, None);
        crate::client_runtime::DesktopRuntimeCoordinator::deliver_pending(cx);
    }

    fn request_close(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        if self.close_task.is_some() {
            return false;
        }
        let windows = cx.windows();
        let closes_floating_chat = self
            .floating_chats
            .iter()
            .any(|chat| windows.contains(&chat.handle));
        let last_window = windows.len() == 1;
        let scope = (!last_window && !closes_floating_chat)
            .then(|| {
                self.agents_document
                    .as_ref()
                    .map(|editor| editor.read(cx).scope().clone())
            })
            .flatten();
        if scope.is_none() && !last_window && !closes_floating_chat {
            self.close(window, cx);
            return true;
        }
        let core = cx
            .global::<crate::client_runtime::DesktopRuntimeCoordinator>()
            .core();
        let handle = window.window_handle();
        self.close_task = Some(cx.spawn(async move |shell, cx| {
            let result = core
                .flush_agents_documents_before_close(scope.clone())
                .await;
            let _ = cx.update_window(handle, |_, window, cx| {
                shell.update(cx, |shell, cx| {
                    shell.close_task.take();
                    match result.and_then(|_| core.agents_documents_close_status(scope.as_ref())) {
                        Ok(true) => {
                            shell.close(window, cx);
                            window.remove_window();
                        }
                        Ok(false) => {
                            if shell.request_close(window, cx) {
                                window.remove_window();
                            }
                        }
                        Err(error) => shell.present_document_close_error(&error, window, cx),
                    }
                })
            });
        }));
        false
    }
    pub(crate) fn present_document_close_error(
        &mut self,
        error: &pioneer_client::agents_doc::controller::AgentsDocumentCloseError,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        use pioneer_client::agents_doc::controller::AgentsDocumentCloseError;
        if let AgentsDocumentCloseError::SaveFailed(scope)
        | AgentsDocumentCloseError::Conflict(scope) = error
        {
            self.open_agents_document(scope.clone(), window, cx);
        }
        pioneer_desktop_agents_doc::present_close_error(error, window, cx);
    }

    pub(crate) fn close(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.close_task.take();
        for chat in self.floating_chats.drain(..) {
            let _ = chat
                .handle
                .update(cx, |_, window, _| window.remove_window());
        }
        window.close_all_dialogs(cx);
        window.close_sheet(cx);
        self.layout
            .update(cx, |layout, cx| layout.persist(window, cx));
        self.route_task.take();
        self.retire_thread(window, cx);
        self.parent_positions.clear();
        self.main_app_contexts.clear();
        self.identity_task.take();
        self.identity.take();
        self.gateway_switcher.take();
        self.sync_activity(false, cx);
        self.agents_document.take();
        self.onboarding.take();
        self.settings.take();
        self.providers.take();
        self.administration.take();
        self.mcp.take();
        self.skills.take();
        if let Some(view) = self.task_notifications.take() {
            view.update(cx, |view, _| view.close());
        }
        if let Some(view) = self.workspaces.take() {
            view.update(cx, |view, cx| view.close(cx));
        }
        pioneer_desktop_thread::ThreadView::set_window_app_panel(window, None, cx);
        let height = self.layout.read(cx).app_height();
        pioneer_desktop_thread::ThreadView::set_window_app_bottom(window, None, height, cx);
        self.app_events.take();
        self.app_view.take();
        self.navigation.close();
        self.sidebar.take();
        self.update_fallback.take();
    }
}
impl Render for DesktopShellView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if self.onboarding.is_none() {
            return div().into_any_element();
        }
        let route = self.navigation.snapshot();
        let title = TitleBarSurface {
            content: self.title_bar(cx),
        };
        let placement = self.app_view.as_ref().map(|view| view.read(cx).placement());
        let expanded = placement == Some(pioneer_desktop_apps::AppPlacement::Expanded);
        let sidebar_visible = route.window_route() == WindowRoute::Main
            && self.layout.read(cx).sidebar_visible()
            && !expanded;
        let selected = if expanded {
            self.app_view.as_ref().map(|view| view.clone().into())
        } else {
            self.selected_screen()
        };
        let thread_mounted =
            !expanded && route.route() == MainRoute::Threads && self.thread.is_some();
        let screen = ScreenHostView { selected };
        let body = if let Some(viewer) = &self.file_viewer {
            viewer.render(cx)
        } else if route.window_route() == WindowRoute::Main {
            DesktopBody {
                sidebar: self
                    .sidebar
                    .as_ref()
                    .expect("live sidebar")
                    .clone()
                    .into_any_element(),
                thread_mounted,
                expanded,
                bottom_app: self
                    .app_view
                    .as_ref()
                    .filter(|_| {
                        placement == Some(pioneer_desktop_apps::AppPlacement::Bottom)
                            && !thread_mounted
                    })
                    .map(|view| view.clone().into()),
                right_app: self
                    .app_view
                    .as_ref()
                    .filter(|_| {
                        placement == Some(pioneer_desktop_apps::AppPlacement::Right)
                            && !thread_mounted
                    })
                    .map(|view| view.clone().into()),
                right_width: pioneer_desktop_thread::ThreadView::window_app_panel_width(window, cx),
                screen: screen.into_any_element(),
                bottom: BottomBarSurface {
                    content: crate::desktop_chrome::bottom_bar(
                        route.route(),
                        sidebar_visible,
                        self.can_manage,
                        &self.action_region,
                        cx,
                    ),
                }
                .into_any_element(),
                layout: self.layout.clone(),
            }
            .into_any_element()
        } else {
            screen.into_any_element()
        };
        div()
            .size_full()
            .track_focus(&self.action_region)
            .key_context("DesktopShell")
            .on_action(cx.listener(|view, _: &OpenThreads, _, cx| {
                view.activate_navigation(MainRoute::Threads, cx)
            }))
            .on_action(cx.listener(|view, _: &OpenProviders, _, cx| {
                view.activate_navigation(MainRoute::Providers, cx)
            }))
            .on_action(
                cx.listener(|view, _: &OpenMcp, _, cx| {
                    view.activate_navigation(MainRoute::Mcp, cx)
                }),
            )
            .on_action(cx.listener(|view, _: &ToggleCatalog, _, cx| {
                if view
                    .navigation
                    .snapshot()
                    .route()
                    .catalog_section()
                    .is_some()
                {
                    view.layout
                        .update(cx, |layout, cx| layout.toggle_sidebar(cx));
                } else {
                    view.activate_navigation(MainRoute::Apps, cx);
                }
            }))
            .on_action(cx.listener(|view, _: &OpenApps, _, cx| {
                view.activate_navigation(MainRoute::Apps, cx)
            }))
            .on_action(cx.listener(|view, _: &OpenPlugins, _, cx| {
                view.activate_navigation(MainRoute::Plugins, cx)
            }))
            .on_action(cx.listener(|view, _: &OpenSkills, _, cx| {
                view.activate_navigation(MainRoute::Skills, cx)
            }))
            .on_action(cx.listener(|view, _: &OpenAdministration, _, cx| {
                view.activate_navigation(MainRoute::Administration, cx)
            }))
            .on_action(cx.listener(|view, _: &OpenSettings, _, cx| {
                view.activate_navigation(MainRoute::Settings, cx)
            }))
            .child(
                v_flex()
                    .size_full()
                    .child(title)
                    .children(
                        self.update_fallback
                            .clone()
                            .filter(|_| !sidebar_visible && self.file_viewer.is_none()),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_h_0()
                            .w_full()
                            .overflow_hidden()
                            .child(body),
                    ),
            )
            .into_any_element()
    }
}
#[derive(gpui_kit::IntoElement)]
struct TitleBarSurface {
    content: AnyElement,
}
impl RenderOnce for TitleBarSurface {
    fn render(self, _: &mut Window, _: &mut App) -> impl IntoElement {
        self.content
    }
}
#[derive(gpui_kit::IntoElement)]
struct BottomBarSurface {
    content: AnyElement,
}
impl RenderOnce for BottomBarSurface {
    fn render(self, _: &mut Window, _: &mut App) -> impl IntoElement {
        self.content
    }
}
#[derive(gpui_kit::IntoElement)]
struct ScreenHostView {
    selected: Option<AnyView>,
}
impl RenderOnce for ScreenHostView {
    fn render(self, _: &mut Window, _: &mut App) -> impl IntoElement {
        div().size_full().children(self.selected)
    }
}
struct SidebarHostView {
    action_region: FocusHandle,
    workspaces: Entity<pioneer_desktop_workspaces::WorkspaceNavigationView>,
    desktop_update: Option<Entity<pioneer_desktop_update::DesktopUpdateView>>,
    navigation: Arc<DesktopNavigationStore>,
    settings: AnyView,
    providers: AnyView,
    administration: AnyView,
    mcp: AnyView,
    plugins_sidebar: AnyView,
    skills: AnyView,
}
impl Render for SidebarHostView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let route = self.navigation.snapshot();
        if matches!(route.route(), MainRoute::Threads | MainRoute::AgentsDoc) {
            return v_flex()
                .size_full()
                .bg(cx.theme().sidebar)
                .gap_2()
                .child(
                    div()
                        .flex_1()
                        .min_h_0()
                        .w_full()
                        .overflow_hidden()
                        .child(self.workspaces.clone()),
                )
                .children(self.desktop_update.clone())
                .into_any_element();
        }
        use pioneer_client::navigation::SemanticDestination;
        let content = match route.navigation().destination() {
            SemanticDestination::Apps
            | SemanticDestination::Plugins
            | SemanticDestination::Mcp { server_id: None }
            | SemanticDestination::Skills { skill_id: None } => {
                crate::desktop_chrome::catalog_sidebar_navigation(
                    route.route(),
                    &self.action_region,
                    cx,
                )
                .into_any_element()
            }
            SemanticDestination::App { .. } | SemanticDestination::Plugin { .. } => {
                self.plugins_sidebar.clone().into_any_element()
            }
            SemanticDestination::Mcp { server_id: Some(_) } => self.mcp.clone().into_any_element(),
            SemanticDestination::Skills { skill_id: Some(_) } => {
                self.skills.clone().into_any_element()
            }
            SemanticDestination::Settings { .. } => self.settings.clone().into_any_element(),
            SemanticDestination::Providers { .. } => self.providers.clone().into_any_element(),
            SemanticDestination::Administration { .. } => {
                self.administration.clone().into_any_element()
            }
            SemanticDestination::Threads | SemanticDestination::AgentsDocument => unreachable!(),
        };
        v_flex()
            .size_full()
            .bg(cx.theme().sidebar)
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    .w_full()
                    .overflow_hidden()
                    .child(content),
            )
            .children(self.desktop_update.clone())
            .into_any_element()
    }
}
#[derive(gpui_kit::IntoElement)]
struct DesktopBody {
    sidebar: AnyElement,
    screen: AnyElement,
    thread_mounted: bool,
    expanded: bool,
    bottom_app: Option<AnyView>,
    right_app: Option<AnyView>,
    right_width: Pixels,
    bottom: AnyElement,
    layout: Entity<ShellStateStore>,
}
impl RenderOnce for DesktopBody {
    fn render(self, _: &mut Window, cx: &mut App) -> impl IntoElement {
        let visible = self.layout.read(cx).sidebar_visible() && !self.expanded;
        let right_visible = self.right_app.is_some();
        let bottom_visible = self.bottom_app.is_some();
        let width = self.layout.read(cx).sidebar_width();
        let height = self.layout.read(cx).app_height();
        let layout = self.layout.downgrade();
        let screen = div().relative().size_full().child(
            div()
                .absolute()
                .top_0()
                .left_0()
                .right_0()
                .bottom(if self.thread_mounted && self.bottom_app.is_none() {
                    -rems(2.)
                } else {
                    rems(0.)
                })
                .child(self.screen),
        );
        let center = gpui_kit::component::resizable::v_resizable("desktop-app-bottom")
            .on_resize(move |state, window, cx| {
                if let Some(height) = state
                    .read(cx)
                    .sizes()
                    .get(1)
                    .copied()
                    .filter(|_| bottom_visible)
                {
                    pioneer_desktop_thread::ThreadView::resize_window_app_bottom(
                        window, height, cx,
                    );
                }
            })
            .child(resizable_panel().child(screen))
            .child(
                resizable_panel()
                    .visible(bottom_visible)
                    .size(height)
                    .fixed()
                    .size_range(px(180.)..Pixels::MAX)
                    .child(
                        self.bottom_app
                            .map(|view| view.into_any_element())
                            .unwrap_or_else(|| div().into_any_element()),
                    ),
            );
        let columns = h_resizable("desktop-layout")
            .on_resize(move |state, window, cx| {
                if let Some(width) = state
                    .read(cx)
                    .sizes()
                    .get(2)
                    .copied()
                    .filter(|_| right_visible)
                {
                    pioneer_desktop_thread::ThreadView::resize_window_app_panel(window, width, cx);
                }
                if let Some(width) = state.read(cx).sizes().first().copied().filter(|_| visible) {
                    let _ = layout.update(cx, |layout, cx| layout.set_sidebar_width(width, cx));
                }
            })
            .child(
                resizable_panel()
                    .visible(visible)
                    .size(width)
                    .fixed()
                    .size_range(px(260.)..px(520.))
                    .child(self.sidebar),
            )
            .child(resizable_panel().child(center))
            .child(
                resizable_panel()
                    .visible(self.right_app.is_some())
                    .size(self.right_width)
                    .fixed()
                    .size_range(px(320.)..Pixels::MAX)
                    .child(
                        self.right_app
                            .map(|view| view.into_any_element())
                            .unwrap_or_else(|| div().into_any_element()),
                    ),
            );
        v_flex()
            .relative()
            .size_full()
            .pb_8()
            .child(div().flex_1().min_h_0().w_full().child(columns))
            .child(
                div()
                    .absolute()
                    .bottom_0()
                    .left_0()
                    .right_0()
                    .child(self.bottom),
            )
    }
}

pub(crate) fn workspace_navigation_config(
    client: Arc<pioneer_client::core::ClientCore>,
    registrar: Arc<dyn pioneer_desktop_foundation::ClientBindingRegistrar>,
) -> pioneer_desktop_workspaces::WorkspaceNavigationConfig {
    pioneer_desktop_workspaces::WorkspaceNavigationConfig::new(
        client,
        registrar,
        |workspace, cx| crate::state::thread_folders_expanded_for_workspace(cx, Some(workspace)),
        |workspace, folder, expanded, cx| {
            let _ = crate::state::set_thread_folder_expanded_for_workspace(
                cx, workspace, folder, expanded,
            );
        },
        |builder, window, cx| {
            window.open_dialog(cx, move |dialog, window, cx| builder(dialog, window, cx));
        },
        |builder, window, cx| {
            window.open_dialog(cx, move |dialog, window, cx| builder(dialog, window, cx));
        },
        |builder, window, cx| {
            window.open_dialog(cx, move |dialog, window, cx| builder(dialog, window, cx));
        },
        |builder, window, cx| {
            window.open_dialog(cx, move |dialog, window, cx| builder(dialog, window, cx));
        },
    )
    .with_section_collapse_persistence(
        |workspace, cx| crate::state::collapsed_thread_sections_for_workspace(cx, workspace),
        |workspace, section, collapsed, cx| {
            if let Err(error) = crate::state::set_thread_section_collapsed_for_workspace(
                cx, workspace, section, collapsed,
            ) {
                tracing::warn!(%error, "failed to save desktop sidebar section state");
            }
        },
    )
}

pub(crate) fn thread_view_config(
    client: Arc<pioneer_client::core::ClientCore>,
    registrar: Arc<dyn pioneer_desktop_foundation::ClientBindingRegistrar>,
    thread_id: String,
) -> Option<pioneer_desktop_thread::ThreadViewConfig> {
    let runtime_root = crate::state::runtime_home_dir().ok()?;
    Some(
        pioneer_desktop_thread::ThreadViewConfig::new(
            client.clone(),
            thread_id,
            registrar,
            Arc::new(crate::thread_platform::DesktopThreadFilePort::new(
                client.clone(),
                pioneer_client::platform::ClientPath::new(runtime_root),
            )),
            Arc::new(crate::audio::thread_port::DesktopThreadAudioPort::new(
                client,
            )),
            Arc::new(crate::thread_platform::DesktopThreadExternalNavigationPort),
        )
        .with_api_provider_title(pioneer_desktop_providers::api_provider_title),
    )
}

#[cfg(test)]
#[path = "shell_context_tests.rs"]
mod context_tests;
