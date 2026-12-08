mod binding_router;
mod platform_effect_router;
mod session_demand;
mod startup;

use platform_effect_router::{DesktopPlatformEffectRouter, DesktopSessionStorageAdapter};

use binding_router::DesktopClientBindingRouter;
use gpui_kit::{App, AppContext, Entity, Global, Subscription};
use pioneer_client::core::ClientCore;
use pioneer_desktop_foundation::ClientBindingRegistrar;
use pioneer_desktop_update::{DesktopUpdateRuntime, ManualUpdateResult, NativeDesktopUpdatePort};
use std::sync::Arc;

pub(crate) struct DesktopRuntimeCoordinator {
    startup: Option<startup::DesktopStartupCoordinator>,
    desktop_update: Option<Entity<DesktopUpdateRuntime>>,
    core: Arc<ClientCore>,
    binding_router: Entity<DesktopClientBindingRouter>,
    registrar: Arc<dyn ClientBindingRegistrar>,
    session_demand: Option<session_demand::DesktopSessionDemand>,
    storage_adapter: Option<DesktopSessionStorageAdapter>,
    _effect_router: Arc<DesktopPlatformEffectRouter>,
    _quit: Subscription,
    quit_task: Option<gpui_kit::Task<()>>,
}

impl Global for DesktopRuntimeCoordinator {}

impl DesktopRuntimeCoordinator {
    pub(crate) async fn open_window(
        options: gpui_kit::WindowOptions,
        cx: &mut gpui_kit::AsyncApp,
    ) -> anyhow::Result<(
        gpui_kit::AnyWindowHandle,
        gpui_kit::WeakEntity<crate::desktop_shell::DesktopShellView>,
    )> {
        let (handle, desktop) = cx
            .update(|cx| {
                gpui_kit::open_window(options, cx, |window, cx| {
                    Self::install(cx);
                    let registrar = cx.global::<Self>().registrar();
                    let navigation =
                        crate::desktop_navigation::DesktopNavigationStore::new(registrar.as_ref());
                    Self::deliver_pending(cx);
                    let layout = cx.new(|cx| crate::shell_state::ShellStateStore::new(window, cx));
                    let shell = cx.new(|cx| {
                        crate::desktop_shell::DesktopShellView::new(navigation, layout, window, cx)
                    });
                    if let Some(updater) = Self::desktop_update(cx) {
                        updater.update(cx, DesktopUpdateRuntime::start);
                    }
                    shell
                })
            })
            .await?;
        cx.update(|cx| {
            if cx.platform_info().is_mac() {
                crate::menu::refresh_system_menus(cx);
            }
        });
        Ok((handle, desktop.downgrade()))
    }

    #[cfg(test)]
    pub(crate) fn install_for_test(cx: &mut App) {
        // Keep publications on GPUI's deterministic test executor; native client
        // workers and the session storage thread belong to application startup.
        let core = Arc::new(ClientCore::new());
        let binding_router = cx.new(|cx| DesktopClientBindingRouter::new(core.clone(), cx));
        let registrar = DesktopClientBindingRouter::registrar(&binding_router, &core, cx);
        let quit = cx.on_app_quit(|_| async {});
        cx.set_global(Self {
            startup: None,
            desktop_update: None,
            core,
            binding_router,
            registrar,
            session_demand: None,
            storage_adapter: None,
            _effect_router: Arc::new(DesktopPlatformEffectRouter),
            _quit: quit,
            quit_task: None,
        });
    }

    pub(crate) fn install(cx: &mut App) {
        Self::install_with_startup(None, cx);
    }

    pub(crate) fn install_with_startup(
        trace: Option<pioneer_observability::DesktopStartupTrace>,
        cx: &mut App,
    ) {
        if cx.has_global::<Self>() {
            return;
        }
        let core = ClientCore::shared();
        pioneer_desktop_thread::init_thread_calls(core.clone(), cx);
        core.set_mcp_oauth_shell(Arc::new(
            crate::platform::mcp_oauth::DesktopMcpOAuthShell::new(
                pioneer_config::AppConfig::load()
                    .map(|config| config.desktop.mcp_oauth)
                    .map_err(|error| {
                        if pioneer_config::is_mcp_oauth_callback_port_error(&error) {
                            pioneer_client::mcp::oauth::OAuthPreparationError::InvalidCallbackPort
                        } else {
                            pioneer_client::mcp::oauth::OAuthPreparationError::ConfigurationLoad
                        }
                    }),
            ),
        ));
        let effect_router = Arc::new(DesktopPlatformEffectRouter);
        let storage_adapter =
            DesktopSessionStorageAdapter::start(core.clone(), &effect_router, trace);
        let binding_router = cx.new(|cx| DesktopClientBindingRouter::new(core.clone(), cx));
        let registrar = DesktopClientBindingRouter::registrar(&binding_router, &core, cx);
        let session_demand =
            session_demand::DesktopSessionDemand::new(core.clone(), registrar.as_ref(), cx);
        let desktop_update = crate::state::runtime_home_dir().ok().map(|runtime_home| {
            cx.new(|_| DesktopUpdateRuntime::new(runtime_home, Arc::new(NativeDesktopUpdatePort)))
        });
        let quit = cx.on_app_quit(|cx| {
            if let Some(updater) = Self::desktop_update(cx) {
                updater.update(cx, |updater, _| updater.shutdown());
            }
            for handle in cx.windows() {
                let _ = handle.update(cx, |root, window, cx| {
                    if let Ok(root) = root.clone().downcast::<gpui_kit::component::Root>() {
                        let content = root.read(cx).view().clone();
                        if let Ok(shell) =
                            content.downcast::<crate::desktop_shell::DesktopShellView>()
                        {
                            shell.update(cx, |shell, cx| shell.close(window, cx));
                        }
                    }
                });
            }
            let mut owner = cx.remove_global::<Self>();
            owner.startup.take();
            owner.session_demand.take();
            owner
                .binding_router
                .update(cx, |router, _| router.shutdown());
            let adapter = owner.storage_adapter.take();
            let core = owner.core.clone();
            let deadline = cx
                .background_executor()
                .timer(std::time::Duration::from_millis(100));
            let cleanup = cx.background_spawn(async move {
                // OS-forced quit has GPUI's 200 ms shutdown budget. Ordinary
                // menu/window closes already passed the unbounded save barrier.
                // Keep this final attempt bounded, and report cancellation
                // without logging document contents or claiming a successful save.
                let flush = Box::pin(core.flush_agents_documents_before_close(None));
                let deadline = Box::pin(deadline);
                let saved = matches!(
                    futures_util::future::select(flush, deadline).await,
                    futures_util::future::Either::Left((Ok(()), _))
                );
                if !saved {
                    tracing::warn!(
                        "Agents document save could not finish before forced process shutdown"
                    );
                }
                core.shutdown();
                if let Some(adapter) = adapter {
                    adapter.join();
                }
            });
            async move {
                cleanup.await;
                drop(owner);
            }
        });
        let startup_core = core.clone();
        cx.set_global(Self {
            startup: None,
            desktop_update,
            core,
            binding_router,
            registrar,
            session_demand: Some(session_demand),
            storage_adapter: Some(storage_adapter),
            _effect_router: effect_router,
            _quit: quit,
            quit_task: None,
        });
        startup_core.onboarding_intent(
            pioneer_client::gateway::onboarding_runtime::OnboardingIntent::Initialize,
        );
    }

    pub(crate) fn desktop_update(cx: &App) -> Option<Entity<DesktopUpdateRuntime>> {
        cx.try_global::<Self>()?.desktop_update.clone()
    }

    pub(crate) fn check_for_desktop_updates(handle: gpui_kit::AnyWindowHandle, cx: &mut App) {
        // The action is app-wide, but feedback belongs to the exact window
        // captured at dispatch. Do not substitute another window after deferral.
        let _ = handle.update(cx, |_, window, cx| {
            if let Some(updater) = Self::desktop_update(cx) {
                updater.update(cx, |updater, cx| {
                    updater.check_from_menu(handle, crate::menu::show_update_result, cx);
                });
            } else {
                crate::menu::show_update_result(ManualUpdateResult::Failed, window, cx);
            }
        });
    }

    pub(crate) fn observe_startup(trace: pioneer_observability::DesktopStartupTrace, cx: &mut App) {
        let owner = cx.global::<Self>();
        let startup = startup::DesktopStartupCoordinator::new(trace, owner.core(), cx);
        cx.global_mut::<Self>().startup = Some(startup);
    }

    /// Menu/keyboard quit waits before entering GPUI's bounded final shutdown.
    pub(crate) fn request_quit(cx: &mut App) {
        if !cx.has_global::<Self>() {
            cx.quit();
            return;
        }
        let owner = cx.global::<Self>();
        if owner.quit_task.is_some() {
            return;
        }
        let core = owner.core.clone();
        let task = cx.spawn(async move |cx| {
            let result = core.flush_agents_documents_before_close(None).await;
            let _ = cx.update(|cx| {
                cx.global_mut::<Self>().quit_task.take();
                match result.and_then(|_| core.agents_documents_close_status(None)) {
                    Ok(true) => cx.quit(),
                    Ok(false) => Self::request_quit(cx),
                    Err(error) => {
                        for handle in cx.windows() {
                            let _ = handle.update(cx, |root, window, cx| {
                                if let Ok(root) =
                                    root.clone().downcast::<gpui_kit::component::Root>()
                                {
                                    let content = root.read(cx).view().clone();
                                    if let Ok(shell) =
                                        content.downcast::<crate::desktop_shell::DesktopShellView>()
                                    {
                                        shell.update(cx, |shell, cx| {
                                            shell.present_document_close_error(&error, window, cx)
                                        });
                                    }
                                }
                            });
                        }
                    }
                }
            });
        });
        cx.global_mut::<Self>().quit_task = Some(task);
    }

    /// Deliver already committed publications after a synchronous UI command.
    pub(crate) fn deliver_pending(cx: &App) {
        let owner = cx.global::<Self>();
        owner.binding_router.read(cx).deliver_pending(&owner.core);
    }

    pub(crate) fn core(&self) -> Arc<ClientCore> {
        self.core.clone()
    }
    pub(crate) fn registrar(&self) -> Arc<dyn ClientBindingRegistrar> {
        self.registrar.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gpui_kit::{
        Context, IntoElement, OperatingSystem, OwnedMenuItem, PlatformInfo, PlatformTarget, Render,
        TestAppContext, Window, div,
    };
    use pioneer_desktop_update::{DesktopUpdateCompletion, DesktopUpdatePlan, DesktopUpdatePort};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct CountChecks(AtomicUsize);

    impl DesktopUpdatePort for CountChecks {
        fn execute(&self, plan: DesktopUpdatePlan) -> DesktopUpdateCompletion {
            self.0.fetch_add(1, Ordering::Relaxed);
            DesktopUpdateCompletion::no_update(plan.operation())
        }
    }

    #[gpui_kit::test]
    async fn system_menu_update_action_reaches_app_updater_without_a_focused_sidebar(
        cx: &mut TestAppContext,
    ) {
        struct StandaloneWindow;
        impl Render for StandaloneWindow {
            fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
                div()
            }
        }

        fn menu_has_update_action(cx: &App) -> bool {
            cx.get_menus().unwrap()[0].items.iter().any(|item| {
                matches!(item, OwnedMenuItem::Action { action, .. } if action.as_any().is::<crate::menu::CheckForUpdates>())
            })
        }

        let mut app = cx.new_app();
        app.set_platform_info(PlatformInfo {
            os: OperatingSystem::Mac,
            target: PlatformTarget::Native,
        });
        let port = Arc::new(CountChecks::default());
        app.update(|cx| {
            DesktopRuntimeCoordinator::install_for_test(cx);
            let updater = cx.new(|_| DesktopUpdateRuntime::new(std::env::temp_dir(), port.clone()));
            cx.global_mut::<DesktopRuntimeCoordinator>().desktop_update = Some(updater);
            crate::menu::init_system_menus(cx);
            assert!(!menu_has_update_action(cx));
            cx.dispatch_action(&crate::menu::CheckForUpdates);
        });
        app.run_until_parked();
        assert_eq!(port.0.load(Ordering::Relaxed), 0);

        let window = app
            .update(|cx| cx.open_window(Default::default(), |_, cx| cx.new(|_| StandaloneWindow)))
            .await
            .unwrap();
        app.update(|cx| {
            crate::menu::refresh_system_menus(cx);
            assert!(menu_has_update_action(cx));
            cx.dispatch_action(&crate::menu::CheckForUpdates);
        });
        app.run_until_parked();
        assert_eq!(port.0.load(Ordering::Relaxed), 1);

        app.update(|cx| {
            window
                .update(cx, |_, window, _| window.remove_window())
                .unwrap()
        });
        app.run_until_parked();
        app.update(|cx| {
            assert!(!menu_has_update_action(cx));
            cx.dispatch_action(&crate::menu::CheckForUpdates);
        });
        app.run_until_parked();
        assert_eq!(port.0.load(Ordering::Relaxed), 1);
    }
}
