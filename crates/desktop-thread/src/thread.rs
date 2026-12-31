use crate::{
    artifacts::ThreadArtifactsView,
    binding::ThreadBindings,
    composer::ComposerView,
    footer::ThreadFooterView,
    header::{HeaderBack, ThreadHeaderView},
    members::ThreadMembersView,
    panel_layout::ThreadPanelLayoutStore,
    panels::ThreadSidePanelHostView,
    ports::*,
    screen::{ThreadScreenEvent, TimelineView},
};
use gpui_kit::{
    component::{
        resizable::{h_resizable, resizable_panel},
        theme::ActiveTheme,
        v_flex,
    },
    prelude::*,
    *,
};
use pioneer_client::core::{ClientCore, ClientPublicationReference};
use pioneer_desktop_foundation::ClientBindingRegistrar;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use pioneer_client::composer::app_context::PendingAppContext;

pub struct ThreadViewConfig {
    pending_app_context: Option<PendingAppContext>,
    reading_position: Option<crate::ThreadReadingPosition>,
    client: Arc<ClientCore>,
    thread_id: String,
    initial: Vec<ClientPublicationReference>,
    composer_surface: Option<pioneer_client::composer::store::ComposerSurface>,
    task_lineage: Option<pioneer_client::navigation::TaskThreadLineage>,
    footer_start: Option<AnyView>,
    api_provider_title: Option<fn(&str) -> Option<String>>,
    registrar: Arc<dyn ClientBindingRegistrar>,
    files: Arc<dyn ThreadFilePort>,
    audio: Arc<dyn ThreadAudioPort>,
    external: Arc<dyn ThreadExternalNavigationPort>,
}
impl ThreadViewConfig {
    pub fn new(
        client: Arc<ClientCore>,
        thread_id: String,
        registrar: Arc<dyn ClientBindingRegistrar>,
        files: Arc<dyn ThreadFilePort>,
        audio: Arc<dyn ThreadAudioPort>,
        external: Arc<dyn ThreadExternalNavigationPort>,
    ) -> Self {
        Self {
            client,
            thread_id,
            registrar,
            files,
            audio,
            external,
            initial: Vec::new(),
            composer_surface: None,
            pending_app_context: None,
            reading_position: None,
            task_lineage: None,
            footer_start: None,
            api_provider_title: None,
        }
    }
    pub fn with_composer_surface(
        mut self,
        surface: pioneer_client::composer::store::ComposerSurface,
    ) -> Self {
        self.composer_surface = Some(surface);
        self
    }

    pub fn with_pending_app_context(mut self, context: Option<PendingAppContext>) -> Self {
        self.pending_app_context = context;
        self
    }

    pub fn with_reading_position(mut self, position: Option<crate::ThreadReadingPosition>) -> Self {
        self.reading_position = position;
        self
    }

    pub fn with_task_lineage(
        mut self,
        entry: Option<pioneer_client::navigation::TaskThreadLineage>,
    ) -> Self {
        self.task_lineage = entry;
        self
    }

    pub fn with_initial_publications(mut self, initial: Vec<ClientPublicationReference>) -> Self {
        self.initial = initial;
        self
    }

    pub fn with_footer_start(mut self, start: AnyView) -> Self {
        self.footer_start = Some(start);
        self
    }

    pub fn with_api_provider_title(mut self, title: fn(&str) -> Option<String>) -> Self {
        self.api_provider_title = Some(title);
        self
    }
}

/// Only semantic navigation crosses the feature boundary.
pub enum ThreadNavigationEvent {
    OpenFileViewer(AnyView, Entity<crate::FileViewerControls>),
    CloseFileViewer,
    OpenTaskThread {
        parent_thread_id: String,
        child_thread_id: String,
        title: String,
    },
    CloseTaskThread,
    OpenApp {
        workspace_id: String,
        app_id: String,
    },
    OpenMcpServer {
        server_id: String,
    },
}

/// One opaque capability root per mounted thread. Domain publications terminate
/// in its private owning children; only window layout changes notify this root.
pub struct ThreadView {
    thread_id: String,
    screen: Entity<TimelineView>,
    header: Entity<ThreadHeaderView>,
    composer: Entity<ComposerView>,
    panels: Entity<ThreadSidePanelHostView>,
    footer: Entity<ThreadFooterView>,
    layout: Entity<ThreadPanelLayoutStore>,
    files: Arc<dyn ThreadFilePort>,
    external: Arc<dyn ThreadExternalNavigationPort>,
    mount: u64,
    visible: bool,
    client: Arc<ClientCore>,
    registrar: Arc<dyn ClientBindingRegistrar>,
    message_history: Option<Entity<crate::message_history::MessageRevisionView>>,
    _subscriptions: Vec<Subscription>,
}
impl EventEmitter<ThreadNavigationEvent> for ThreadView {}
static NEXT_MOUNT: AtomicU64 = AtomicU64::new(1);
impl ThreadView {
    /// Observe native composer input application without retaining client demand.
    pub fn observe_composer_inputs(
        this: &Entity<Self>,
        cx: &mut App,
        mut changed: impl FnMut(&mut App) + 'static,
    ) -> Subscription {
        let composer = this.read(cx).composer.clone();
        cx.observe(&composer, move |_, cx| changed(cx))
    }

    /// Startup-only, content-independent inspection of the visible native composer.
    pub fn composer_startup_outcome(
        &self,
        cx: &App,
    ) -> Option<pioneer_observability::DesktopStartupOutcome> {
        self.visible
            .then(|| self.composer.read(cx).startup_outcome())
            .flatten()
    }

    pub fn focus_composer(&self, window: &mut Window, cx: &mut App) {
        self.composer
            .update(cx, |composer, cx| composer.focus(window, cx));
    }

    pub fn set_pending_app_context(&self, context: Option<PendingAppContext>, cx: &mut App) {
        self.composer.update(cx, |composer, cx| {
            composer.set_pending_app_context(context, cx)
        });
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    pub fn reading_position(&self, cx: &App) -> crate::ThreadReadingPosition {
        self.screen.read(cx).reading_position(cx)
    }

    pub fn set_visible(&mut self, visible: bool, window: &mut Window, cx: &mut Context<Self>) {
        if self.visible == visible {
            return;
        }
        self.visible = visible;
        self.screen
            .update(cx, |view, cx| view.set_visible(visible, window, cx));
        self.composer
            .update(cx, |view, cx| view.set_visible(visible, window, cx));
        self.header.read(cx).set_visible(visible);
        self.panels
            .update(cx, |view, cx| view.set_route_visible(visible, cx));
        if !visible {
            self.message_history.take();
        }
        self.set_window_active(window.is_window_active(), cx);
    }
    /// Temporarily cover the viewport without retiring the composer, its pending
    /// operations, or the timeline's retained layout and scroll position.
    pub fn set_file_viewer_open(&self, open: bool, _window: &mut Window, cx: &mut App) {
        if !self.visible {
            return;
        }
        self.screen.update(cx, |screen, cx| {
            screen.set_viewport_visible(!open, cx);
            if !open {
                crate::timeline::controller::DesktopTimelineController::schedule(screen, cx);
            }
        });
    }

    pub fn set_window_active(&mut self, active: bool, cx: &mut Context<Self>) {
        let active = active && self.visible;
        self.screen.update(cx, |screen, cx| {
            let active = active && screen.thread_timeline_view_state.visible;
            if !active {
                screen.set_row_activities_visible(&std::collections::HashSet::new(), cx);
            }
            screen.avatar_activities.borrow_mut().set_active(active, cx);
        });
        self.composer
            .update(cx, |composer, cx| composer.set_window_active(active, cx));
    }
    pub fn new(config: ThreadViewConfig, window: &mut Window, cx: &mut App) -> Entity<Self> {
        let mount = NEXT_MOUNT
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |mount| {
                mount.checked_add(3)
            })
            .expect("thread mount identity exhausted");
        let composer_key = config.composer_surface.map_or_else(
            || config.thread_id.clone(),
            |surface| surface.key(&config.thread_id),
        );
        config
            .client
            .composer_intent(pioneer_client::composer::store::ComposerIntent::Activate {
                thread_id: composer_key.clone(),
            });
        let layout = ThreadPanelLayoutStore::for_window(window, cx);
        let screen_bindings = ThreadBindings::for_composer(
            config.registrar.clone(),
            &config.thread_id,
            &composer_key,
            config.initial.clone(),
        );
        let composer_bindings = ThreadBindings::scoped(
            config.registrar.clone(),
            vec![
                pioneer_client::core::ClientScope::Composer {
                    thread_id: composer_key.clone(),
                },
                pioneer_client::core::ClientScope::ComposerCatalog {
                    thread_id: composer_key.clone(),
                },
                pioneer_client::core::ClientScope::Thread {
                    thread_id: config.thread_id.clone(),
                },
                pioneer_client::core::ClientScope::ThreadCapability {
                    thread_id: config.thread_id.clone(),
                },
                pioneer_client::core::ClientScope::ThreadMember {
                    thread_id: config.thread_id.clone(),
                },
                pioneer_client::core::ClientScope::TurnCancellation {
                    thread_id: config.thread_id.clone(),
                },
                pioneer_client::core::ClientScope::Administration { workspace_id: None },
                pioneer_client::core::ClientScope::Session,
            ],
            config.initial,
        );
        let screen = TimelineView::new(
            config.client.clone(),
            config.thread_id.clone(),
            screen_bindings,
            config.files.clone(),
            config.external.clone(),
            mount,
            window,
            cx,
        );
        if let Some(position) = config.reading_position
            && position.thread_id == config.thread_id
            && position.authorization == config.client.authorization_connection_generation()
        {
            screen.update(cx, |screen, _| {
                let state = &mut screen.thread_timeline_view_state;
                state.return_anchor = position.anchor;
                state.expanded = position.expanded;
            });
        }
        if let Some(entry) = config.task_lineage.clone() {
            screen.update(cx, |screen, cx| screen.set_task_lineage(entry, window, cx));
        }
        let composer = ComposerView::new(
            config.client.clone(),
            config.thread_id.clone(),
            composer_bindings,
            screen.downgrade(),
            config.files.clone(),
            config.audio,
            mount + 1,
            window,
            cx,
        );
        composer.update(cx, |composer, cx| {
            composer.set_pending_app_context(config.pending_app_context, cx);
            composer.api_provider_title = config.api_provider_title;
        });
        let header = ThreadHeaderView::new(
            config.client.clone(),
            config.thread_id.clone(),
            config.composer_surface.is_none(),
            config.task_lineage,
            config.registrar.clone(),
            layout.clone(),
            config.files.clone(),
            mount,
            window,
            cx,
        );
        let members = ThreadMembersView::new(
            config.client.clone(),
            config.thread_id.clone(),
            config.registrar.clone(),
            screen.downgrade(),
            window,
            cx,
        );
        let artifacts = ThreadArtifactsView::new(
            config.client.clone(),
            config.thread_id.clone(),
            composer_key,
            config.registrar.clone(),
            config.files.clone(),
            config.external.clone(),
            mount + 2,
            cx,
        );
        let panels =
            cx.new(|cx| ThreadSidePanelHostView::new(layout.clone(), artifacts, members, cx));
        let footer = cx.new(|cx| ThreadFooterView::new(layout.clone(), config.footer_start, cx));
        cx.new(|cx: &mut Context<Self>| {
            let subscriptions = vec![
                cx.observe(&layout, |view, _, cx| {
                    view.screen.update(cx, |timeline, cx| {
                        crate::timeline::controller::DesktopTimelineController::schedule(
                            timeline, cx,
                        )
                    });
                    cx.notify();
                }),
                cx.subscribe(&header, |_, _, _: &HeaderBack, cx| {
                    cx.emit(ThreadNavigationEvent::CloseTaskThread)
                }),
                cx.subscribe_in(
                    &screen,
                    window,
                    |view, _, event: &ThreadScreenEvent, window, cx| match event {
                        ThreadScreenEvent::FocusComposer => {
                            view.composer.update(cx, |view, cx| view.focus(window, cx))
                        }
                        ThreadScreenEvent::ComposerDomain(action) => {
                            view.composer.update(cx, |view, cx| {
                                if view.composer_domain_intent(action.clone()) {
                                    cx.notify();
                                }
                            });
                        }
                        ThreadScreenEvent::EditMessage(message) => {
                            view.composer.update(cx, |view, cx| {
                                view.start_composer_message_edit(message.clone(), window, cx)
                            })
                        }
                        ThreadScreenEvent::CancelMessageEdit => view
                            .composer
                            .update(cx, |view, cx| view.cancel_composer_message_edit(window, cx)),
                        ThreadScreenEvent::OpenFileViewer(content, controls) => {
                            if view.visible {
                                cx.emit(ThreadNavigationEvent::OpenFileViewer(
                                    content.clone(),
                                    controls.clone(),
                                ));
                            }
                        }
                        ThreadScreenEvent::CloseFileViewer => {
                            cx.emit(ThreadNavigationEvent::CloseFileViewer);
                        }
                        ThreadScreenEvent::OpenArtifact(artifact) => view
                            .panels
                            .update(cx, |view, cx| view.open_artifact(artifact.clone(), cx)),
                        ThreadScreenEvent::OpenTaskThread {
                            child_thread_id,
                            title,
                        } => cx.emit(ThreadNavigationEvent::OpenTaskThread {
                            parent_thread_id: view.thread_id.clone(),
                            child_thread_id: child_thread_id.clone(),
                            title: title.clone(),
                        }),
                        ThreadScreenEvent::OpenApp {
                            workspace_id,
                            app_id,
                        } => cx.emit(ThreadNavigationEvent::OpenApp {
                            workspace_id: workspace_id.clone(),
                            app_id: app_id.clone(),
                        }),
                        ThreadScreenEvent::OpenMcpServer(server_id) => {
                            cx.emit(ThreadNavigationEvent::OpenMcpServer {
                                server_id: server_id.clone(),
                            })
                        }
                        ThreadScreenEvent::MessageHistory { thread_id, turn_id } => {
                            view.message_history =
                                Some(crate::message_history::MessageRevisionView::new(
                                    view.client.clone(),
                                    thread_id.clone(),
                                    turn_id.clone(),
                                    view.registrar.clone(),
                                    window,
                                    cx,
                                ))
                        }
                    },
                ),
            ];
            Self {
                thread_id: config.thread_id,
                screen,
                header,
                composer,
                panels,
                footer,
                layout,
                files: config.files,
                external: config.external,
                mount,
                visible: true,
                client: config.client,
                registrar: config.registrar,
                message_history: None,
                _subscriptions: subscriptions,
            }
        })
    }
}
impl Render for ThreadView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let layout = self.layout.read(cx);
        let open = layout.is_open();
        let width = layout.width();
        let bottom_app = layout.bottom_app();
        let bottom_visible = bottom_app.is_some();
        let app_height = layout.app_height();
        let bottom_layout = self.layout.downgrade();
        let layout = self.layout.downgrade();
        let body = v_flex()
            .size_full()
            .min_w_0()
            .min_h_0()
            .bg(cx.theme().background)
            .child(
                v_flex()
                    .flex_1()
                    .min_w_0()
                    .min_h_0()
                    .overflow_hidden()
                    .child(div().flex_1().min_h_0().child(self.screen.clone()))
                    .child(self.composer.clone()),
            );
        let body = gpui_kit::component::resizable::v_resizable("thread-app-bottom")
            .on_resize(move |state, _, cx| {
                if let Some(height) = state
                    .read(cx)
                    .sizes()
                    .get(1)
                    .copied()
                    .filter(|_| bottom_visible)
                {
                    let _ = bottom_layout.update(cx, |layout, cx| layout.resize_app(height, cx));
                }
            })
            .child(resizable_panel().child(body))
            .child(
                resizable_panel()
                    .visible(bottom_visible)
                    .size(app_height)
                    .fixed()
                    .size_range(px(180.)..Pixels::MAX)
                    .child(
                        bottom_app
                            .map(|view| view.into_any_element())
                            .unwrap_or_else(|| div().into_any_element()),
                    ),
            );
        let split = h_resizable("thread-artifacts-layout")
            .on_resize(move |state, _, cx| {
                if let Some(width) = state.read(cx).sizes().get(1).copied().filter(|_| open) {
                    let _ = layout.update(cx, |layout, cx| layout.resize(width, cx));
                }
            })
            .child(resizable_panel().child(body))
            .child(
                resizable_panel()
                    .visible(open)
                    .size(width)
                    .fixed()
                    .size_range(px(320.)..Pixels::MAX)
                    .child(self.panels.clone()),
            );
        v_flex()
            .size_full()
            .min_w_0()
            .min_h_0()
            .bg(cx.theme().background)
            .child(self.header.clone())
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    .w_full()
                    .overflow_hidden()
                    .child(split),
            )
            .child(self.footer.clone())
    }
}
impl Drop for ThreadView {
    fn drop(&mut self) {
        self.files.retire_mount(&self.thread_id, self.mount);
        self.external.retire_mount(&self.thread_id, self.mount);
    }
}

#[cfg(test)]
mod tests {
    use super::{ThreadView, ThreadViewConfig};
    use crate::{
        panel_layout::{ThreadPanelKind, ThreadPanelLayoutStore},
        test_support::*,
    };
    use gpui_kit::{
        AppContext, Context, Entity, IntoElement, ParentElement, Render, Styled, TestAppContext,
        Window, component::Root, div, px,
    };
    use pioneer_client::core::ClientCore;
    use std::sync::Arc;
    struct Host(Option<Entity<ThreadView>>);
    impl Render for Host {
        fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
            div().size_full().children(self.0.clone())
        }
    }
    #[gpui_kit::test]
    fn new_thread_draws_empty_timeline_and_editable_composer_before_bootstrap(
        cx: &mut TestAppContext,
    ) {
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        assert!(client.navigation_snapshot().active_thread_id().is_none());
        let id = client.prepare_thread_draft().unwrap();
        let (registrar, deliver) = binding_router(client.clone());
        let (root, cx) = cx.add_window_view(|window, cx| {
            let thread = ThreadView::new(
                ThreadViewConfig::new(
                    client.clone(),
                    id.clone(),
                    registrar,
                    Arc::new(ThreadPorts),
                    Arc::new(ThreadPorts),
                    Arc::new(ThreadPorts),
                ),
                window,
                cx,
            );
            Root::new(thread, window, cx)
        });
        deliver();
        cx.run_until_parked();
        cx.update(|window, cx| window.draw(cx).clear(cx));
        for selector in ["thread-empty-timeline", "thread-composer"] {
            let bounds = cx
                .debug_bounds(selector)
                .expect("new-thread surface must be drawn");
            assert!(
                bounds.size.width > px(0.) && bounds.size.height > px(0.),
                "{selector}"
            );
        }
        let thread = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<ThreadView>().unwrap()
        });
        // Connecting the selected Gateway starts an authorization epoch and
        // clears pre-session composer publications while this draft stays mounted.
        client.begin_authorization_epoch(Some(("synthetic-endpoint".into(), 1)));
        deliver();
        cx.run_until_parked();
        assert!(client.composer_snapshot(&id).is_some());
        cx.update(|window, cx| {
            let composer = thread.read(cx).composer.clone();
            composer.update(cx, |composer, cx| composer.focus(window, cx));
        });
        cx.simulate_input("Before bootstrap");
        deliver();
        cx.run_until_parked();
        assert_eq!(
            client.composer_snapshot(&id).unwrap().draft().text,
            "Before bootstrap"
        );
        client.activate_thread(None, Some("workspace"));
        deliver();
        cx.run_until_parked();
        cx.update(|window, cx| window.draw(cx).clear(cx));
        assert!(cx.debug_bounds("thread-composer").is_some());
        assert_eq!(
            client.composer_snapshot(&id).unwrap().draft().text,
            "Before bootstrap"
        );
        assert!(client.navigation_snapshot().active_thread_id().is_none());
        assert!(!client.thread_start_snapshot().in_progress);
        assert!(client.thread_coordinator_snapshot(&id).is_none());
    }

    #[gpui_kit::test]
    fn command_publications_publish_row_owned_terminal_through_completion_and_retirement(
        cx: &mut TestAppContext,
    ) {
        use pioneer_client::timeline::semantic::{TopLevelPageMergeMode, WorkPageMergeMode};
        // The public TerminalView seam reads this synthetic stream on an OS thread.
        cx.background_executor.allow_parking();
        let client = Arc::new(ClientCore::new());
        install_thread_timeline(&client, "a", "message");
        let work = serde_json::json!({
            "turnId":"turn", "presentation":"expanded_terminal_no_final", "state":"completed",
            "workCount":1,"visibleWorkCount":1,"hiddenWorkCount":0,
            "hasMoreBefore":false,"hasMoreAfter":false
        });
        client.apply_thread_timeline_page(
            serde_json::from_value(serde_json::json!({
                "workspaceId":"workspace","threadId":"a","projectionVersion":1,
                "blocks":[{"workspaceId":"workspace","threadId":"a","blockId":"work-block",
                    "turnId":"turn","sortKey":"1","kind":{"kind":"turn_work","work":work}}],
                "page":{"hasMoreBefore":false,"hasMoreAfter":false}
            }))
            .unwrap(),
            TopLevelPageMergeMode::Reset,
        );
        let publish = |revision: i64, output: &str, active: bool| {
            client.apply_turn_work_page(serde_json::from_value(serde_json::json!({
                "workspaceId":"workspace","threadId":"a","turnId":"turn","projectionVersion":1,
                "sourceHighWatermark":revision,"projectionUpdatedAtUnixMicros":revision,"work":work,
                "items":[{"workItemId":"work-id","itemId":"command-id","turnId":"turn","orderKey":"1",
                    "sourceSequence":revision,"sourceUpdatedAtUnixMicros":revision,
                    "itemType":"command_execution","status":if active {"running"} else {"completed"},
                    "item":{"type":"commandExecution","id":"command-id","toolName":"exec_command",
                        "arguments":{},"status":if active {"in_progress"} else {"completed"},"command":["synthetic"],
                        "outputPolicy":{"llm":{"mode":"summary_only"},"llmRetention":{"mode":"do_not_retain"},
                            "timeline":{"mode":"full","max_bytes":24000},"storage":{"mode":"none"},
                            "recovery":{"mode":"none"},"deltas":{"mode":"disabled"}},
                        "display":{"kind":"shell","stdout":output,"truncated":false},"storage":{"kind":"none"}}
                }],"page":{"hasMoreBefore":false,"hasMoreAfter":false}
            })).unwrap(), WorkPageMergeMode::Reset);
            // Flush the copied publication without starting a Client worker.
            let _flush = client.subscribe(
                pioneer_client::core::ClientScope::Timeline {
                    thread_id: "a".into(),
                },
                std::num::NonZeroUsize::new(8).unwrap(),
            );
        };
        publish(1, "streaming", true);
        client.set_thread_turn_work_expanded("a", "turn", true);
        cx.update(gpui_kit::init);
        let (registrar, deliver) = binding_router(client.clone());
        let (root, cx) = cx.add_window_view(|window, cx| {
            let thread = ThreadView::new(
                ThreadViewConfig::new(
                    client.clone(),
                    "a".into(),
                    registrar,
                    Arc::new(ThreadPorts),
                    Arc::new(ThreadPorts),
                    Arc::new(ThreadPorts),
                ),
                window,
                cx,
            );
            Root::new(thread, window, cx)
        });
        deliver();
        cx.run_until_parked();
        let thread = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<ThreadView>().unwrap()
        });
        let timeline = thread.read_with(cx, |thread, _| thread.screen.clone());
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        cx.update(|window, cx| {
            timeline.update(cx, |view, cx| {
                crate::timeline::controller::DesktopTimelineController::dispatch(
                    view,
                    &crate::timeline::controller::TimelineAction::Expand {
                        entry_id: "work-id".into(),
                    },
                    window,
                    cx,
                );
            })
        });
        for _ in 0..3 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
            cx.run_until_parked();
        }
        let row_terminal = |cx: &mut gpui_kit::VisualTestContext| {
            // This fixture drives publications without an authenticated shell;
            // provide the viewport membership explicitly.
            timeline.update(cx, |view, cx| {
                view.set_row_terminals_visible(&["work-id".to_owned()].into_iter().collect(), cx);
            });
            timeline.read_with(cx, |view, cx| {
                let slot = view
                    .thread_timeline_view_state
                    .prepared
                    .as_ref()
                    .unwrap()
                    .slots
                    .iter()
                    .find(|slot| slot.snapshot().id().as_str() == "work-id")
                    .unwrap_or_else(|| {
                        panic!(
                            "semantic command row missing: {:?}",
                            view.thread_timeline_view_state
                                .prepared
                                .as_ref()
                                .unwrap()
                                .model
                                .rows
                        )
                    });
                let terminal = slot.terminal_for_test(cx).expect("visible terminal child");
                let registered = view.row_registry.get(slot.snapshot().id()).unwrap();
                if Arc::ptr_eq(registered.snapshot(), slot.snapshot()) {
                    assert_eq!(
                        registered.terminal_for_test(cx).unwrap().entity_id(),
                        terminal.entity_id()
                    );
                }
                terminal.clone()
            })
        };
        let active = row_terminal(cx);
        timeline.read_with(cx, |view, _| {
            assert!(
                view.thread_timeline_terminal_item
                    .borrow()
                    .entries
                    .contains_key("work-id")
            )
        });
        publish(2, "final", false);
        deliver();
        cx.update(|window, cx| {
            timeline.update(cx, |view, cx| {
                crate::timeline::controller::DesktopTimelineController::reconcile_publication(
                    view, window, cx,
                );
                assert!(view.measurement_coordinator.draw.is_some());
                let slot = view
                    .thread_timeline_view_state
                    .prepared
                    .as_ref()
                    .unwrap()
                    .slots
                    .iter()
                    .find(|slot| slot.snapshot().id().as_str() == "work-id")
                    .unwrap();
                assert_eq!(
                    slot.terminal_for_test(cx).unwrap().entity_id(),
                    active.entity_id()
                );
            });
        });
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        let completed = row_terminal(cx);
        assert_eq!(completed.entity_id(), active.entity_id());
        timeline.read_with(cx, |view, _| {
            assert!(
                view.thread_timeline_terminal_item
                    .borrow()
                    .entries
                    .is_empty()
            )
        });
        publish(3, "late final", false);
        deliver();
        cx.update(|window, cx| {
            timeline.update(cx, |view, cx| {
                crate::timeline::controller::DesktopTimelineController::reconcile_publication(
                    view, window, cx,
                );
                assert!(view.measurement_coordinator.draw.is_some());
                let slot = view
                    .thread_timeline_view_state
                    .prepared
                    .as_ref()
                    .unwrap()
                    .slots
                    .iter()
                    .find(|slot| slot.snapshot().id().as_str() == "work-id")
                    .unwrap();
                assert_eq!(
                    slot.terminal_for_test(cx).unwrap().entity_id(),
                    completed.entity_id()
                );
            });
        });
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        let replaced = row_terminal(cx);
        assert_ne!(replaced.entity_id(), completed.entity_id());
        publish(4, "late final", false);
        deliver();
        cx.run_until_parked();
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        assert_eq!(row_terminal(cx).entity_id(), replaced.entity_id());
        let weak = replaced.downgrade();
        drop(replaced);
        timeline.update(cx, |view, cx| view.retire_timeline_rows(cx));
        cx.run_until_parked();
        assert!(weak.upgrade().is_none());
    }
    #[gpui_kit::test]
    fn timeline_reconciles_publications_before_composition_and_equal_input_is_quiet(
        cx: &mut TestAppContext,
    ) {
        use std::{cell::Cell, rc::Rc};
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        install_thread_timeline(&client, "a", "A text");
        let (registrar, deliver) = binding_router(client.clone());
        let (root, cx) = cx.add_window_view(|window, cx| {
            let thread = ThreadView::new(
                ThreadViewConfig::new(
                    client.clone(),
                    "a".into(),
                    registrar,
                    Arc::new(ThreadPorts),
                    Arc::new(ThreadPorts),
                    Arc::new(ThreadPorts),
                ),
                window,
                cx,
            );
            Root::new(thread, window, cx)
        });
        deliver();
        cx.run_until_parked();
        let thread = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<ThreadView>().unwrap()
        });
        let timeline = thread.read_with(cx, |thread, _| thread.screen.clone());
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        let notifications = Rc::new(Cell::new(0));
        let subscription = cx.update(|_, cx| {
            let notifications = notifications.clone();
            cx.observe(&timeline, move |_, _| {
                notifications.set(notifications.get() + 1)
            })
        });
        cx.update(|window, cx| {
            timeline.update(cx, |view, cx| {
                assert!(
                    !crate::timeline::controller::DesktopTimelineController::reconcile_publication(
                        view, window, cx
                    )
                );
                let revision = view.thread_timeline_view_state.model.revision;
                let viewport_revision = view.thread_timeline_view_state.viewport_revision;
                let prepared = view
                    .thread_timeline_view_state
                    .prepared
                    .as_ref()
                    .unwrap()
                    .item_sizes
                    .clone();
                drop(view.render(window, cx));
                assert_eq!(view.thread_timeline_view_state.model.revision, revision);
                assert_eq!(
                    view.thread_timeline_view_state.viewport_revision,
                    viewport_revision
                );
                assert!(Rc::ptr_eq(
                    &prepared,
                    &view
                        .thread_timeline_view_state
                        .prepared
                        .as_ref()
                        .unwrap()
                        .item_sizes
                ));
            })
        });
        cx.run_until_parked();
        assert_eq!(notifications.get(), 0);
        drop(subscription);

        // A completed draw can be superseded before its deferred measurement
        // commits. Only the newest layout generation may replace the snapshot.
        let previous_sizes = timeline.read_with(cx, |view, _| {
            view.thread_timeline_view_state
                .prepared
                .as_ref()
                .unwrap()
                .item_sizes
                .clone()
        });
        cx.update(|window, cx| {
            timeline.update(cx, |view, cx| {
                view.layout_store.theme_revision += 1;
                view.layout_store.context_changed();
                view.reconcile_timeline(window, cx);
                cx.notify();
            });
            window.draw(cx).clear(cx);
            timeline.update(cx, |view, cx| {
                view.reconcile_timeline(window, cx);
                // The fixture replaces the single-use draw payload directly;
                // notify its retained owner so Fast renders the new generation.
                cx.notify();
            });
            let timeline = timeline.clone();
            let previous_sizes = previous_sizes.clone();
            window.defer(cx, move |_, cx| {
                timeline.update(cx, |view, cx| {
                    // The stale commit has run, but Test mode has not yet drawn
                    // the notified replacement generation.
                    assert!(Rc::ptr_eq(
                        &previous_sizes,
                        &view
                            .thread_timeline_view_state
                            .prepared
                            .as_ref()
                            .unwrap()
                            .item_sizes
                    ));
                    assert!(view.measurement_coordinator.draw.is_some());
                    let scroller = view.thread_timeline_view_state.scroller.clone();
                    assert!(scroller.read(cx).is_following_tail());
                    // Reading history between measurement and commit pauses following.
                    scroller.update(cx, |state, cx| assert!(state.scroll_to_item(0, cx)));
                    assert!(!scroller.read(cx).is_following_tail());
                });
            });
        });
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        timeline.read_with(cx, |view, _| {
            assert!(view.measurement_coordinator.draw.is_none());
            let current = &view
                .thread_timeline_view_state
                .prepared
                .as_ref()
                .unwrap()
                .item_sizes;
            assert!(!Rc::ptr_eq(&previous_sizes, current));
            assert_eq!(previous_sizes.as_ref(), current.as_ref());
        });

        // Transient expansion must not paint with the preceding collapsed layout.
        let row_id = timeline.read_with(cx, |view, _| {
            view.thread_timeline_view_state
                .prepared
                .as_ref()
                .unwrap()
                .slots[0]
                .snapshot()
                .id()
                .as_str()
                .to_owned()
        });
        cx.update(|window, cx| {
            timeline.update(cx, |view, cx| {
                assert!(
                    !view
                        .thread_timeline_view_state
                        .prepared
                        .as_ref()
                        .unwrap()
                        .row_inputs[0]
                        .0
                        .expanded
                );
                crate::timeline::controller::DesktopTimelineController::expand(
                    view, &row_id, window, cx,
                );
                assert!(view.measurement_coordinator.draw.is_some());
                assert!(
                    !view
                        .thread_timeline_view_state
                        .prepared
                        .as_ref()
                        .unwrap()
                        .row_inputs[0]
                        .0
                        .expanded
                );
            })
        });
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        timeline.read_with(cx, |view, _| {
            assert!(view.measurement_coordinator.draw.is_none());
            assert!(
                view.thread_timeline_view_state
                    .prepared
                    .as_ref()
                    .unwrap()
                    .row_inputs[0]
                    .0
                    .expanded
            );
        });

        // Revocation between draw and deferred commit retires the complete row closure.
        cx.update(|window, cx| {
            timeline.update(cx, |view, cx| {
                crate::timeline::controller::DesktopTimelineController::expand(
                    view, &row_id, window, cx,
                )
            });
            window.draw(cx).clear(cx);
            timeline.update(cx, |view, cx| view.retire_timeline_rows(cx));
        });
        cx.run_until_parked();
        timeline.read_with(cx, |view, _| {
            assert!(view.thread_timeline_view_state.prepared.is_none());
            assert!(view.row_registry.slots().is_empty());
            assert_eq!(view.layout_store.index.borrow().len(), 0);
            assert!(view.markdown_highlights.borrow().is_empty());
            assert!(
                view.thread_timeline_terminal_item
                    .borrow()
                    .entries
                    .is_empty()
            );
            assert!(view.measurement_coordinator.draw.is_none());
        });
    }

    #[gpui_kit::test]
    fn task_return_restores_the_parent_row_after_history_changes(cx: &mut TestAppContext) {
        use gpui_kit::{ListOffset, VisualTestContext};
        use pioneer_client::timeline::semantic::TopLevelPageMergeMode;
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        install_thread_timeline(&client, "parent", "Initial");
        install_thread_timeline(&client, "child", "Child");
        let history = |start: usize, revision: i64| {
            let blocks = (start..30).map(|id| serde_json::json!({
                "workspaceId": "workspace", "threadId": "parent",
                "blockId": format!("message-{id}"), "turnId": format!("turn-{id}"),
                "sortKey": format!("{id:03}"),
                "kind": {"kind":"user_message","text":format!("Message {id}\nSecond line\nThird line"),
                         "mode":"Message","revision":1}
            })).collect::<Vec<_>>();
            client.apply_thread_timeline_page(
                serde_json::from_value(serde_json::json!({
                    "workspaceId":"workspace","threadId":"parent","projectionVersion":revision,
                    "blocks":blocks,"page":{"hasMoreBefore":false,"hasMoreAfter":false}
                }))
                .unwrap(),
                TopLevelPageMergeMode::Reset,
            );
        };
        history(3, 2);
        let (registrar, deliver) = binding_router(client.clone());
        let (root, cx) =
            cx.add_window_view(|window, cx| Root::new(cx.new(|_| Host(None)), window, cx));
        let host = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<Host>().unwrap()
        });
        let mount = |id: &str, position, cx: &mut VisualTestContext| {
            let config = ThreadViewConfig::new(
                client.clone(),
                id.into(),
                registrar.clone(),
                Arc::new(ThreadPorts),
                Arc::new(ThreadPorts),
                Arc::new(ThreadPorts),
            )
            .with_reading_position(position);
            let thread = cx.update(|window, cx| {
                let thread = ThreadView::new(config, window, cx);
                host.update(cx, |host, cx| {
                    if let Some(old) = host.0.replace(thread.clone()) {
                        old.update(cx, |view, cx| view.set_visible(false, window, cx));
                    }
                    cx.notify();
                });
                thread
            });
            // The empty frame before the initial publication must not consume the position.
            cx.run_until_parked();
            deliver();
            cx.run_until_parked();
            cx.update(|window, cx| window.draw(cx).clear(cx));
            cx.run_until_parked();
            thread
        };
        let parent = mount("parent", None, cx);
        let saved = cx.update(|_, cx| {
            let view = parent.read(cx);
            let scroller = view
                .screen
                .read(cx)
                .thread_timeline_view_state
                .scroller
                .clone();
            scroller.update(cx, |state, cx| {
                assert!(state.scroll_to_offset(
                    ListOffset {
                        item_ix: 2,
                        offset_in_item: px(11.)
                    },
                    cx
                ));
            });
            parent.read(cx).reading_position(cx)
        });
        drop(parent);
        let child = mount("child", None, cx);
        assert!(child.read_with(cx, |view, cx| view.reading_position(cx).anchor.is_none()));
        history(0, 3);
        let parent = mount("parent", Some(saved), cx);
        parent.read_with(cx, |view, cx| {
            let state = &view.screen.read(cx).thread_timeline_view_state;
            let scroller = state.scroller.read(cx);
            assert!(!scroller.is_following_tail());
            assert_eq!(
                scroller.logical_scroll_top(),
                ListOffset {
                    item_ix: 5,
                    offset_in_item: px(11.)
                }
            );
            assert!(state.return_anchor.is_none());
        });
    }

    #[gpui_kit::test]
    fn mounted_root_keeps_window_layout_and_replaces_all_thread_content(cx: &mut TestAppContext) {
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        install_thread_timeline(&client, "a", "A text");
        install_thread_timeline(&client, "b", "B text");
        let (registrar, deliver) = binding_router(client.clone());
        let make_config = |thread: &str| {
            ThreadViewConfig::new(
                client.clone(),
                thread.into(),
                registrar.clone(),
                Arc::new(ThreadPorts),
                Arc::new(ThreadPorts),
                Arc::new(ThreadPorts),
            )
        };
        let (root, cx) = cx.add_window_view(|window, cx| {
            let thread = ThreadView::new(make_config("a"), window, cx);
            let host = cx.new(|_| Host(Some(thread)));
            Root::new(host, window, cx)
        });
        deliver();
        cx.run_until_parked();
        let host = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<Host>().unwrap()
        });
        let a = host.read_with(cx, |host, _| host.0.clone().unwrap());
        let (weak_root, weak_screen, weak_composer, weak_panels, weak_header, weak_footer) = a
            .read_with(cx, |view, cx| {
                assert_eq!(view.screen.read(cx).thread_id, "a");
                let model = view
                    .screen
                    .read(cx)
                    .thread_timeline_view_state
                    .model
                    .clone();
                assert_eq!(
                    model
                        .item_presentations
                        .values()
                        .next()
                        .unwrap()
                        .content()
                        .unwrap()
                        .text,
                    "A text"
                );
                (
                    a.downgrade(),
                    view.screen.downgrade(),
                    view.composer.downgrade(),
                    view.panels.downgrade(),
                    view.header.downgrade(),
                    view.footer.downgrade(),
                )
            });
        cx.update(|window, cx| {
            let scroller = a
                .read(cx)
                .screen
                .read(cx)
                .thread_timeline_view_state
                .scroller
                .clone();
            scroller.update(cx, |state, cx| assert!(state.scroll_to_item(0, cx)));
            a.update(cx, |view, cx| view.set_visible(false, window, cx));
            host.update(cx, |host, cx| {
                host.0 = None;
                cx.notify();
            });
        });
        deliver();
        cx.run_until_parked();
        assert!(weak_root.upgrade().is_some());
        assert!(weak_screen.upgrade().is_some());
        cx.update(|window, cx| {
            assert!(
                !a.read(cx)
                    .screen
                    .read(cx)
                    .thread_timeline_view_state
                    .scroller
                    .read(cx)
                    .is_following_tail()
            );
            a.update(cx, |view, cx| view.set_visible(true, window, cx));
            host.update(cx, |host, cx| {
                host.0 = Some(a.clone());
                cx.notify();
            });
        });
        deliver();
        cx.run_until_parked();
        // Complete the remount draw transaction before measuring unrelated publications.
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        let notifications = std::rc::Rc::new(std::cell::Cell::new((0, 0)));
        let observers = cx.update(|_, cx| {
            let screen = a.read(cx).screen.clone();
            let root_notifications = notifications.clone();
            let screen_notifications = notifications.clone();
            [
                cx.observe(&a, move |_, _| {
                    let (root, screen) = root_notifications.get();
                    root_notifications.set((root + 1, screen));
                }),
                cx.observe(&screen, move |_, _| {
                    let (root, screen) = screen_notifications.get();
                    screen_notifications.set((root, screen + 1));
                }),
            ]
        });
        let input = client.composer_snapshot("a").unwrap();
        client.composer_intent(pioneer_client::composer::store::ComposerIntent::EditText {
            thread_id: "a".into(),
            draft_id: input.draft_id(),
            text: "typed text".into(),
        });
        deliver();
        cx.run_until_parked();
        assert_eq!(
            notifications.get(),
            (0, 0),
            "controlled composer text notified the root or timeline"
        );
        // Send feedback is a Composer-only publication too, but it must redraw
        // the mounted surface even though the edit target and text stay equal.
        client.composer_intent(
            pioneer_client::composer::store::ComposerIntent::BeginOperation {
                thread_id: "a".into(),
                draft_id: input.draft_id(),
                operation: pioneer_client::composer::store::ComposerOperationKind::Send,
            },
        );
        let identity = client
            .composer_snapshot("a")
            .unwrap()
            .preparing_send()
            .unwrap()
            .identity()
            .clone();
        deliver();
        cx.run_until_parked();
        assert!(
            notifications.get().1 > 0,
            "captured Send did not notify the timeline binding"
        );
        let before_cancel = notifications.get().1;
        client.complete_composer_operation(
            identity,
            pioneer_client::composer::store::ComposerOperationCompletion::Cancelled,
        );
        deliver();
        cx.run_until_parked();
        assert!(
            notifications.get().1 > before_cancel,
            "retired Send did not notify the timeline binding"
        );
        assert!(
            client
                .composer_snapshot("a")
                .unwrap()
                .preparing_send()
                .is_none()
        );
        drop(observers);
        cx.update(|window, cx| {
            let layout = ThreadPanelLayoutStore::for_window(window, cx);
            layout.update(cx, |layout, cx| {
                layout.open(ThreadPanelKind::Members, cx);
                layout.resize(px(412.), cx);
            });
            let b = ThreadView::new(make_config("b"), window, cx);
            host.update(cx, |host, cx| {
                host.0 = Some(b);
                cx.notify();
            });
        });
        drop(a);
        deliver();
        cx.run_until_parked();
        cx.update(|window, cx| {
            window.draw(cx).clear(cx);
        });
        cx.run_until_parked();
        assert!(weak_root.upgrade().is_none());
        assert!(weak_screen.upgrade().is_none());
        assert!(weak_composer.upgrade().is_none());
        assert!(weak_panels.upgrade().is_none());
        assert!(weak_header.upgrade().is_none());
        assert!(weak_footer.upgrade().is_none());
        host.read_with(cx, |host, cx| {
            let b = host.0.as_ref().unwrap().read(cx);
            assert_eq!(b.thread_id, "b");
            assert_eq!(b.screen.read(cx).thread_id, "b");
            assert_eq!(b.layout.read(cx).width(), px(412.));
            assert!(b.layout.read(cx).is_visible(ThreadPanelKind::Members));
            assert!(
                b.screen
                    .read(cx)
                    .thread_bindings
                    .timeline_model(Some("a"))
                    .is_none()
            );
            assert_eq!(
                b.screen
                    .read(cx)
                    .thread_timeline_view_state
                    .model
                    .clone()
                    .item_presentations
                    .values()
                    .next()
                    .unwrap()
                    .content()
                    .unwrap()
                    .text,
                "B text"
            );
        });
        host.update(cx, |host, cx| {
            host.0 = None;
            cx.notify();
        });
        cx.run_until_parked();
    }
}

#[cfg(test)]
impl ThreadView {
    pub(crate) fn timeline_for_test(&self) -> Entity<crate::screen::TimelineView> {
        self.screen.clone()
    }
}

impl ThreadView {
    /// Mount App content in the existing window-owned sidebar without changing
    /// thread identity or replacing artifacts/member panel ownership.
    pub fn set_window_app_panel(window: &Window, app: Option<AnyView>, cx: &mut App) {
        let layout = ThreadPanelLayoutStore::for_window(window, cx);
        layout.update(cx, |layout, cx| layout.set_app(app, cx));
    }
    pub fn set_window_app_bottom(
        window: &Window,
        app: Option<AnyView>,
        height: Pixels,
        cx: &mut App,
    ) {
        ThreadPanelLayoutStore::for_window(window, cx)
            .update(cx, |layout, cx| layout.set_bottom_app(app, height, cx));
    }
    pub fn resize_window_app_bottom(window: &Window, height: Pixels, cx: &mut App) {
        ThreadPanelLayoutStore::for_window(window, cx)
            .update(cx, |layout, cx| layout.resize_app(height, cx));
    }
    pub fn window_app_panel_visible(window: &Window, cx: &mut App) -> bool {
        ThreadPanelLayoutStore::for_window(window, cx)
            .read(cx)
            .is_visible(crate::panel_layout::ThreadPanelKind::App)
    }
    pub fn observe_window_app_panel<T: 'static>(
        window: &mut Window,
        cx: &mut Context<T>,
        mut changed: impl FnMut(&mut T, bool, Pixels, &mut Window, &mut Context<T>) + 'static,
    ) -> Subscription {
        let layout = ThreadPanelLayoutStore::for_window(window, cx);
        cx.observe_in(&layout, window, move |owner, layout, window, cx| {
            let visible = layout
                .read(cx)
                .is_visible(crate::panel_layout::ThreadPanelKind::App);
            let height = layout.read(cx).app_height();
            changed(owner, visible, height, window, cx);
        })
    }
    pub fn window_app_panel_width(window: &Window, cx: &App) -> Pixels {
        ThreadPanelLayoutStore::existing_width(window, cx)
    }
    pub fn resize_window_app_panel(window: &Window, width: Pixels, cx: &mut App) {
        ThreadPanelLayoutStore::for_window(window, cx)
            .update(cx, |layout, cx| layout.resize(width, cx));
    }
}
