//! A second native Threads surface over the desktop runtime's shared client.
use gpui_kit::{
    component::{
        Icon, Placement, Sizable, TitleBar, WindowExt, button::*, h_flex, theme::ActiveTheme,
        v_flex,
    },
    prelude::*,
    *,
};
use pioneer_client::{
    apps::AppViewContextSource,
    composer::{
        app_context::{AppContextState, PendingAppContext},
        store::ComposerSurface,
    },
    core::{ClientCore, ClientPublicationReference, ClientScope},
    navigation::TaskThreadLineage,
};
use pioneer_desktop_agents_doc::{AgentsDocumentConfig, AgentsDocumentEditor};
use pioneer_desktop_foundation::{
    ClientBindingRegistrar, ClientBindingRegistration, ClientPublicationSink,
};
use pioneer_desktop_thread::{ThreadNavigationEvent, ThreadReadingPosition, ThreadView};
use pioneer_desktop_workspaces::{WorkspaceNavigationEvent, WorkspaceNavigationView};
use std::sync::Arc;
use std::time::Instant;

pub(crate) struct FloatingChatWindow {
    pub(crate) handle: AnyWindowHandle,
    view: WeakEntity<FloatingChat>,
}

pub(crate) fn open(
    workspace_id: String,
    thread_id: String,
    cx: &mut App,
) -> Result<Task<Result<FloatingChatWindow, &'static str>>, &'static str> {
    open_window(workspace_id, Some(thread_id), None, None, false, cx)
}

pub(crate) fn open_from_app(
    source: AppViewContextSource,
    thread_id: Option<String>,
    authorization: u64,
    exact_read: bool,
    windows: &[FloatingChatWindow],
    cx: &mut App,
) -> Result<Task<Result<Option<FloatingChatWindow>, &'static str>>, &'static str> {
    if thread_id.is_none()
        && let Some((chat, entity)) = windows
            .iter()
            .filter_map(|chat| chat.view.upgrade().map(|entity| (chat, entity)))
            .max_by_key(|(_, entity)| {
                let view = entity.read(cx);
                (view.close_task.is_none(), view.last_active)
            })
    {
        let result = chat
            .handle
            .update(cx, |_, window, cx| {
                entity.update(cx, |view, cx| {
                    view.apply_app_context(source, authorization, window, cx)
                })?;
                window.activate_window();
                Ok(())
            })
            .map_err(|_| "host.floating_thread_unavailable")?;
        return Ok(Task::ready(result.map(|()| None)));
    }

    let opening = open_window(
        source.workspace_id.clone(),
        thread_id,
        Some(PendingAppContext::new(source)),
        Some(authorization),
        exact_read,
        cx,
    )?;
    Ok(cx.spawn(async move |_| opening.await.map(Some)))
}

fn open_window(
    workspace_id: String,
    thread_id: Option<String>,
    pending_app_context: Option<PendingAppContext>,
    expected_authorization: Option<u64>,
    exact_read: bool,
    cx: &mut App,
) -> Result<Task<Result<FloatingChatWindow, &'static str>>, &'static str> {
    let runtime = cx.global::<crate::client_runtime::DesktopRuntimeCoordinator>();
    let client = runtime.core();
    let registrar = runtime.registrar();
    let authorization = client.authorization_connection_generation();
    if client.current_auth().is_none()
        || expected_authorization.is_some_and(|expected| expected != authorization)
        || client.navigation_snapshot().workspace_id() != Some(workspace_id.as_str())
    {
        return Err("host.app_view_unavailable");
    }
    if !exact_read
        && thread_id.as_deref().is_some_and(|thread_id| {
            !client
                .workspace_tree(&workspace_id)
                .is_some_and(|tree| tree.snapshot().threads_by_id.contains_key(thread_id))
        })
    {
        return Err("host.thread_unavailable");
    }
    let bounds = Bounds::centered(None, size(px(740.), px(640.)), cx);
    let opening = gpui_kit::open_window(
        WindowOptions {
            window_bounds: Some(WindowBounds::Windowed(bounds)),
            window_min_size: Some(size(px(420.), px(380.))),
            ..TitleBar::window_options()
        },
        cx,
        |window, cx| cx.new(|cx| FloatingChat::new(client, registrar, window, cx)),
    );
    Ok(cx.spawn(async move |cx| {
        let (handle, view) = opening
            .await
            .map_err(|_| "host.floating_thread_unavailable")?;
        cx.update(|cx| {
            handle
                .update(cx, |_, window, cx| {
                    view.update(cx, |view, cx| {
                        view.synchronize(window, cx);
                        if view.workspace.as_deref() != Some(workspace_id.as_str())
                            || view.authorization != authorization
                        {
                            window.remove_window();
                            return Err("host.app_view_unavailable");
                        }
                        view.set_app_context(pending_app_context, window, cx);
                        if let Some(thread_id) = thread_id {
                            if exact_read {
                                view.select_thread(thread_id, window, cx);
                            } else {
                                view.open_listed_thread(&thread_id, window, cx);
                            }
                            if view.thread.is_none() {
                                window.remove_window();
                                return Err("host.thread_unavailable");
                            }
                        } else {
                            view.show_sidebar(window, cx);
                        }
                        Ok(())
                    })
                })
                .map_err(|_| "host.floating_thread_unavailable")??;
            Ok(FloatingChatWindow {
                handle,
                view: view.downgrade(),
            })
        })
    }))
}

fn tree_is_ready(tree: &pioneer_client::workspaces::directory::ThreadTreePublication) -> bool {
    use pioneer_client::workspaces::directory::ThreadTreeLoadState;
    tree.load()
        .is_some_and(|receipt| receipt.state == ThreadTreeLoadState::Ready)
}

struct Changes(tokio::sync::watch::Sender<()>);

impl ClientPublicationSink for Changes {
    fn publish(&self, _: ClientPublicationReference) {
        self.0.send_replace(());
    }
}

struct ParentSelection {
    entry: TaskThreadLineage,
    position: ThreadReadingPosition,
    removal: tokio::sync::watch::Receiver<bool>,
    listed: bool,
}

struct FloatingChat {
    update_fallback: Option<Entity<pioneer_desktop_update::DesktopUpdateView>>,
    client: Arc<ClientCore>,
    registrar: Arc<dyn ClientBindingRegistrar>,
    sidebar: Entity<WorkspaceNavigationView>,
    footer_start: Entity<FloatingChatFooterStart>,
    thread: Option<(String, Entity<ThreadView>)>,
    thread_events: Option<Subscription>,
    file_viewer: Option<crate::file_viewer::FileViewer>,
    thread_binding: Option<ClientBindingRegistration>,
    selection: Option<tokio::sync::watch::Receiver<bool>>,
    selection_watch: Option<Task<()>>,
    workspace_binding: Option<ClientBindingRegistration>,
    selected_in_tree: bool,
    document: Option<Entity<AgentsDocumentEditor>>,
    workspace: Option<String>,
    authorization: u64,
    endpoint: Option<String>,
    surface: ComposerSurface,
    pending_app_context: Option<PendingAppContext>,
    app_context_updates: Option<Task<()>>,
    app_context_receipt_binding: Option<(String, ClientBindingRegistration)>,
    draft: Option<String>,
    draft_task: Option<Task<()>>,
    draft_failed: bool,
    lineage: Vec<ParentSelection>,
    changes: Arc<dyn ClientPublicationSink>,
    _registrations: Vec<ClientBindingRegistration>,
    _watch: Task<()>,
    _sidebar_events: Subscription,
    _activation: Subscription,
    last_active: Instant,
    close_task: Option<Task<()>>,
}

impl FloatingChat {
    fn new(
        client: Arc<ClientCore>,
        registrar: Arc<dyn ClientBindingRegistrar>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let config =
            crate::desktop_shell::workspace_navigation_config(client.clone(), registrar.clone())
                .with_independent_selection();
        let sidebar = cx.new(|cx| WorkspaceNavigationView::new(config, cx));
        let sidebar_events = cx.subscribe_in(&sidebar, window, Self::sidebar_event);
        let (sender, mut watch) = tokio::sync::watch::channel(());
        let changes: Arc<dyn ClientPublicationSink> = Arc::new(Changes(sender));
        let registrations = [
            ClientScope::Navigation,
            ClientScope::Session,
            ClientScope::Administration { workspace_id: None },
        ]
        .into_iter()
        .map(|scope| registrar.register(scope, Arc::downgrade(&changes)))
        .collect();
        let watch = cx.spawn_in(window, async move |view, cx| {
            while watch.changed().await.is_ok() {
                if view.update_in(cx, Self::synchronize).is_err() {
                    break;
                }
            }
        });
        let activation = cx.observe_window_activation(window, |view, window, cx| {
            if window.is_window_active() {
                view.last_active = Instant::now();
            }
            if let Some((_, thread)) = &view.thread {
                thread.update(cx, |view, cx| {
                    view.set_window_active(window.is_window_active(), cx)
                });
            }
        });
        let owner = cx.entity();
        let footer_start = cx.new(|cx| FloatingChatFooterStart {
            owner: owner.downgrade(),
            _owner_changed: cx.observe(&owner, |_, _, cx| cx.notify()),
        });
        let owner = owner.downgrade();
        let close_owner = owner.clone();
        window.on_window_should_close(cx, move |window, cx| {
            close_owner
                .update(cx, |view, cx| view.request_close(window, cx))
                .unwrap_or(true)
        });
        let surface = client.create_composer_surface();
        Self {
            update_fallback: crate::desktop_shell::new_desktop_update_banner(cx, true),
            workspace: None,
            endpoint: client.gateway_session().startup.endpoint_id.clone(),
            authorization: client.authorization_connection_generation(),
            client,
            registrar,
            sidebar,
            footer_start,
            document: None,
            thread: None,
            thread_events: None,
            file_viewer: None,
            thread_binding: None,
            selection: None,
            selection_watch: None,
            workspace_binding: None,
            selected_in_tree: false,
            surface,
            pending_app_context: None,
            app_context_updates: None,
            app_context_receipt_binding: None,
            draft: None,
            draft_task: None,
            draft_failed: false,
            lineage: Vec::new(),
            changes,
            _registrations: registrations,
            _watch: watch,
            _sidebar_events: sidebar_events,
            _activation: activation,
            last_active: Instant::now(),
            close_task: None,
        }
    }

    fn apply_app_context(
        &mut self,
        source: AppViewContextSource,
        authorization: u64,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Result<(), &'static str> {
        if self.close_task.is_some() {
            return Err("host.floating_thread_unavailable");
        }
        self.synchronize(window, cx);
        if self.workspace.as_deref() != Some(source.workspace_id.as_str())
            || self.authorization != authorization
        {
            return Err("host.app_view_unavailable");
        }
        // Keep tracking the original send until its context can be safely replaced.
        if self
            .pending_app_context
            .as_ref()
            .is_some_and(|context| context.state().blocks_send())
        {
            return Err("host.floating_thread_unavailable");
        }
        self.close_file_viewer(window, cx);
        self.set_app_context(Some(PendingAppContext::new(source)), window, cx);
        let sidebar_open = window.has_active_sheet(cx);
        if let Some((_, thread)) = &self.thread {
            if sidebar_open {
                window.close_sheet(cx);
            }
            thread.update(cx, |thread, cx| thread.focus_composer(window, cx));
        } else if !sidebar_open {
            self.show_sidebar(window, cx);
        }
        Ok(())
    }

    fn set_app_context(
        &mut self,
        context: Option<PendingAppContext>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.app_context_receipt_binding = None;
        self.app_context_updates = context.as_ref().map(|context| {
            let mut updates = context.watch();
            cx.spawn_in(window, async move |owner, cx| {
                while updates.changed().await.is_ok() {
                    if owner
                        .update_in(cx, |view, _, _| view.reconcile_app_context())
                        .is_err()
                    {
                        break;
                    }
                }
            })
        });
        if let Some((_, thread)) = &self.thread {
            thread.update(cx, |thread, cx| {
                thread.set_pending_app_context(context.clone(), cx)
            });
        }
        self.pending_app_context = context;
    }

    fn reconcile_app_context(&mut self) {
        let source = self.pending_app_context.as_ref().and_then(|context| {
            context.reconcile(&self.client);
            match context.state() {
                AppContextState::Unconfirmed(_, identity, _) => {
                    Some(identity.target_thread_id().to_owned())
                }
                _ => None,
            }
        });
        if self
            .app_context_receipt_binding
            .as_ref()
            .map(|(thread, _)| thread)
            != source.as_ref()
        {
            self.app_context_receipt_binding = source.map(|thread_id| {
                let binding = self.registrar.register(
                    ClientScope::Thread {
                        thread_id: thread_id.clone(),
                    },
                    Arc::downgrade(&self.changes),
                );
                (thread_id, binding)
            });
        }
    }

    fn synchronize(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let endpoint = self.client.gateway_session().startup.endpoint_id.clone();
        let authorization = self.client.authorization_connection_generation();
        let navigation = self.client.navigation_snapshot();
        let workspace = self
            .client
            .current_auth()
            .and_then(|_| navigation.workspace_id().map(str::to_owned));
        let session_changed = self.endpoint != endpoint || self.authorization != authorization;
        if session_changed || self.workspace != workspace {
            self.endpoint = endpoint;
            self.authorization = authorization;
            self.workspace_binding = workspace.as_ref().map(|id| {
                self.registrar.register(
                    ClientScope::WorkspaceTree {
                        workspace_id: Some(id.clone()),
                    },
                    Arc::downgrade(&self.changes),
                )
            });
            self.workspace = workspace;
            self.set_app_context(None, window, cx);
            self.lineage.clear();
            self.release_draft();
            self.clear_selection(window, cx);
            self.client.release_composer_surface(self.surface);
            self.surface = self.client.create_composer_surface();
            self.sync_sidebar(cx);
            cx.notify();
        } else if let Some(id) = self.draft.as_deref()
            && let Some(workspace) = self.workspace.as_deref()
            && !self.client.is_thread_draft(workspace, id)
        {
            // A retired draft without a hydrated thread can be an access
            // revocation. Await the same full-tree confirmation as for a
            // previously listed selection before removing its view.
            if self
                .thread
                .as_ref()
                .is_some_and(|(selected, _)| selected == id)
                && self.client.thread_coordinator_snapshot(id).is_none()
            {
                self.selected_in_tree = true;
            }
            self.draft_task.take();
            self.draft.take();
            self.draft_failed = false;
            self.sync_sidebar(cx);
            cx.notify();
        }
        self.reconcile_app_context();
        if self
            .selection
            .as_ref()
            .is_some_and(|selection| *selection.borrow())
        {
            self.clear_thread_selection(window, cx);
        }
        if let Some((id, _)) = &self.thread
            && let Some(tree) = self
                .workspace
                .as_deref()
                .and_then(|workspace| self.client.workspace_tree(workspace))
        {
            if tree.snapshot().threads_by_id.contains_key(id) {
                self.selected_in_tree = true;
            } else if self.selected_in_tree && tree_is_ready(&tree) {
                self.clear_thread_selection(window, cx);
            }
        }
    }

    fn show_sidebar(&self, window: &mut Window, cx: &mut App) {
        if window.has_active_sheet(cx) {
            window.close_sheet(cx);
        } else {
            let sidebar = self.sidebar.clone();
            window.open_sheet_at(Placement::Left, cx, move |sheet, _, cx| {
                sheet
                    .size(px(295.))
                    .p_0()
                    .bg(cx.theme().sidebar)
                    .title(t!("floating_chat.threads").to_string())
                    .child(sidebar.clone())
            });
        }
    }

    fn sync_sidebar(&self, cx: &mut App) {
        let document = self
            .document
            .as_ref()
            .map(|editor| editor.read(cx).scope().clone());
        self.sidebar.update(cx, |sidebar, cx| {
            sidebar.set_thread_selection(
                self.thread.as_ref().map(|(id, _)| id.clone()),
                self.draft.clone(),
                document,
                cx,
            );
        });
    }

    fn sidebar_event(
        &mut self,
        _: &Entity<WorkspaceNavigationView>,
        event: &WorkspaceNavigationEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.synchronize(window, cx);
        let Some(workspace) = self.workspace.as_deref() else {
            return;
        };
        match event {
            WorkspaceNavigationEvent::OpenThread {
                thread_id: Some(thread),
            } => {
                self.open_listed_thread(thread, window, cx);
            }
            WorkspaceNavigationEvent::OpenThread { thread_id: None } => {
                self.lineage.clear();
                self.open_draft(window, cx);
            }
            WorkspaceNavigationEvent::OpenAgentsDocument { scope }
                if scope.workspace_id() == workspace =>
            {
                self.lineage.clear();
                self.clear_selection(window, cx);
                self.document = Some(AgentsDocumentEditor::new(
                    AgentsDocumentConfig::new(
                        self.client.clone(),
                        self.registrar.clone(),
                        scope.clone(),
                    ),
                    window,
                    cx,
                ));
                window.close_sheet(cx);
                self.sync_sidebar(cx);
                cx.notify();
            }
            _ => {}
        }
    }

    fn open_listed_thread(&mut self, thread: &str, window: &mut Window, cx: &mut Context<Self>) {
        if self
            .workspace
            .as_deref()
            .and_then(|workspace| self.client.workspace_tree(workspace))
            .is_some_and(|tree| tree.snapshot().threads_by_id.contains_key(thread))
        {
            self.lineage.clear();
            self.select_thread(thread.to_owned(), window, cx);
        }
    }

    fn open_draft(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(workspace) = self.workspace.clone() else {
            return;
        };
        if self
            .draft
            .as_deref()
            .is_none_or(|id| !self.client.is_thread_draft(&workspace, id))
        {
            self.release_draft();
            self.draft = self.client.reserve_surface_thread_draft(&workspace);
        }
        let Some(id) = self.draft.clone() else {
            self.draft_failed = true;
            cx.notify();
            return;
        };
        self.select_thread(id.clone(), window, cx);
        if self.draft_task.is_some() {
            return;
        }
        if self
            .client
            .thread_coordinator_snapshot(&id)
            .is_some_and(|thread| thread.thread().is_some())
            && self.client.is_thread_draft(&workspace, &id)
        {
            self.draft_failed = false;
            cx.notify();
            return;
        }
        self.draft_failed = false;
        let client = self.client.clone();
        let requested_id = id.clone();
        let create = cx.background_spawn(async move {
            client.create_surface_thread_draft(&workspace, &requested_id)
        });
        self.draft_task = Some(cx.spawn_in(window, async move |owner, cx| {
            let result = create.await;
            let _ = owner.update_in(cx, |view, window, cx| {
                view.synchronize(window, cx);
                if view.draft.as_deref() != Some(id.as_str()) {
                    return;
                }
                view.draft_task.take();
                view.draft_failed = result.is_err();
                view.sync_sidebar(cx);
                cx.notify();
            });
        }));
        cx.notify();
    }

    fn select_thread(&mut self, id: String, window: &mut Window, cx: &mut Context<Self>) {
        let _opening_action = pioneer_client::threads::opening::desktop_action();
        let Some(workspace) = self.workspace.as_deref() else {
            return;
        };
        let selection = self.client.watch_thread_selection(workspace, &id);
        self.mount_thread(id, selection, false, None, window, cx);
    }

    fn mount_thread(
        &mut self,
        id: String,
        selection: tokio::sync::watch::Receiver<bool>,
        previously_listed: bool,
        position: Option<ThreadReadingPosition>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(workspace) = self.workspace.as_deref() else {
            return;
        };
        if *selection.borrow() {
            self.clear_thread_selection(window, cx);
            return;
        }
        if self
            .thread
            .as_ref()
            .is_some_and(|(current, _)| *current == id)
        {
            window.close_sheet(cx);
            return;
        }
        let Some(config) = crate::desktop_shell::thread_view_config(
            self.client.clone(),
            self.registrar.clone(),
            id.clone(),
        ) else {
            return;
        };
        let selected_in_tree = self
            .client
            .workspace_tree(workspace)
            .is_some_and(|tree| tree.snapshot().threads_by_id.contains_key(&id));
        self.client.schedule_thread_subscription(&id, workspace);
        self.clear_selection(window, cx);
        self.selected_in_tree = previously_listed || selected_in_tree;
        let config = config
            .with_composer_surface(self.surface)
            .with_reading_position(position)
            .with_pending_app_context(self.pending_app_context.clone())
            .with_footer_start(self.footer_start.clone().into())
            .with_task_lineage(self.lineage.last().map(|parent| parent.entry.clone()));
        let thread = ThreadView::new(config, window, cx);
        thread.update(cx, |view, cx| {
            view.set_window_active(window.is_window_active(), cx)
        });
        self.thread_events = Some(cx.subscribe_in(
            &thread,
            window,
            |view, thread, event, window, cx| {
                match event {
                    ThreadNavigationEvent::OpenFileViewer(content, controls) => {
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
                            cx.notify();
                        }
                    }
                    ThreadNavigationEvent::CloseFileViewer => view.close_file_viewer(window, cx),
                    ThreadNavigationEvent::OpenTaskThread {
                        parent_thread_id,
                        child_thread_id,
                        title,
                    } => {
                        if let Some(workspace) = view.workspace.as_ref()
                            && let Some(parent_selection) = view.selection.as_ref()
                            && !*parent_selection.borrow()
                            && view
                                .thread
                                .as_ref()
                                .is_some_and(|(id, _)| id == parent_thread_id)
                        {
                            view.lineage.push(ParentSelection {
                                position: thread.read(cx).reading_position(cx),
                                entry: TaskThreadLineage::new(
                                    parent_thread_id.clone(),
                                    child_thread_id.clone(),
                                    workspace.clone(),
                                    title.clone(),
                                ),
                                removal: parent_selection.clone(),
                                listed: view.selected_in_tree,
                            });
                            view.select_thread(child_thread_id.clone(), window, cx);
                        }
                    }
                    ThreadNavigationEvent::CloseTaskThread => view.back(window, cx),
                    ThreadNavigationEvent::OpenApp {
                        workspace_id,
                        app_id,
                    } => {
                        if thread.read(cx).is_visible() {
                            let workspace = workspace_id.clone();
                            let app = app_id.clone();
                            cx.defer(move |cx| {
                                crate::desktop_shell::DesktopShellView::open_from_chat(
                                    workspace, app, cx,
                                )
                            });
                        }
                    }
                    ThreadNavigationEvent::OpenMcpServer { .. } => {}
                }
            },
        ));
        self.thread_binding = Some(self.registrar.register(
            ClientScope::Thread {
                thread_id: id.clone(),
            },
            Arc::downgrade(&self.changes),
        ));
        let mut watch = selection.clone();
        self.selection = Some(selection);
        self.selection_watch = Some(cx.spawn_in(window, async move |view, cx| {
            // The receiver may already have the removal when this task starts.
            let removed = *watch.borrow();
            if !removed && watch.changed().await.is_err() {
                return;
            }
            let _ = view.update_in(cx, Self::synchronize);
        }));
        self.thread = Some((id, thread));
        window.close_sheet(cx);
        if let Some((_, thread)) = &self.thread {
            thread.update(cx, |thread, cx| thread.focus_composer(window, cx));
        }
        self.sync_sidebar(cx);
        cx.notify();
    }

    fn back(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(parent) = self.lineage.pop() {
            let id = parent.entry.parent_thread_id();
            let excluded = parent.listed
                && self
                    .client
                    .workspace_tree(parent.entry.workspace_id())
                    .is_some_and(|tree| {
                        tree_is_ready(&tree) && !tree.snapshot().threads_by_id.contains_key(id)
                    });
            if *parent.removal.borrow() || excluded {
                self.clear_thread_selection(window, cx);
            } else {
                self.mount_thread(
                    id.to_owned(),
                    parent.removal,
                    parent.listed,
                    Some(parent.position),
                    window,
                    cx,
                );
            }
        } else if self.document.is_some() {
            self.clear_selection(window, cx);
            self.sync_sidebar(cx);
            self.show_sidebar(window, cx);
            cx.notify();
        }
    }

    fn clear_thread_selection(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.lineage.clear();
        self.clear_selection(window, cx);
        self.sync_sidebar(cx);
        cx.notify();
    }

    fn close_file_viewer(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(viewer) = self.file_viewer.take() {
            if let Some((_, thread)) = &self.thread {
                thread.update(cx, |thread, cx| {
                    thread.set_file_viewer_open(false, window, cx)
                });
            }
            viewer.restore_focus(window, cx);
            cx.notify();
        }
    }

    fn clear_selection(&mut self, window: &mut Window, cx: &mut App) {
        self.file_viewer.take();
        self.thread_events.take();
        self.thread_binding.take();
        self.selection_watch.take();
        self.selection.take();
        self.selected_in_tree = false;
        if let Some((_, thread)) = self.thread.take() {
            thread.update(cx, |view, cx| view.set_visible(false, window, cx));
        }
        if let Some(document) = self.document.take() {
            document.update(cx, |view, cx| view.flush_pending_save(window, cx));
        }
    }

    fn release_draft(&mut self) {
        self.draft_task.take();
        if let Some(id) = self.draft.take() {
            self.client.release_surface_thread_draft(&id);
        }
        self.draft_failed = false;
    }

    fn request_close(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        let Some(editor) = self.document.as_ref() else {
            self.release_draft();
            self.clear_selection(window, cx);
            self.sidebar.update(cx, |view, cx| view.close(cx));
            return true;
        };
        if self.close_task.is_some() {
            return false;
        }
        let scope = editor.read(cx).scope().clone();
        let client = self.client.clone();
        self.close_task = Some(cx.spawn_in(window, async move |view, cx| {
            let result = client
                .flush_agents_documents_before_close(Some(scope.clone()))
                .await;
            let _ = view.update_in(cx, |view, window, cx| {
                view.close_task.take();
                match result.and_then(|_| client.agents_documents_close_status(Some(&scope))) {
                    Ok(true) => {
                        view.clear_selection(window, cx);
                        window.remove_window();
                    }
                    Ok(false) => {
                        if view.request_close(window, cx) {
                            window.remove_window();
                        }
                    }
                    Err(error) => {
                        pioneer_desktop_agents_doc::present_close_error(&error, window, cx)
                    }
                }
            });
        }));
        false
    }
}

impl Drop for FloatingChat {
    fn drop(&mut self) {
        self.release_draft();
        self.client.release_composer_surface(self.surface);
    }
}

impl Render for FloatingChat {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let owner = cx.weak_entity();
        v_flex()
            .size_full()
            .bg(cx.theme().background)
            .child(TitleBar::new().bg(cx.theme().title_bar).on_close_window(
                move |_, window, cx| {
                    if owner
                        .update(cx, |view, cx| view.request_close(window, cx))
                        .unwrap_or(true)
                    {
                        window.remove_window();
                    }
                },
            ))
            .children(
                self.update_fallback
                    .clone()
                    .filter(|_| self.file_viewer.is_none()),
            )
            .child(div().flex_1().min_h_0().w_full().map(|body| {
                if let Some(viewer) = &self.file_viewer {
                    body.child(viewer.render(cx))
                } else {
                    body.children(self.thread.as_ref().map(|(_, thread)| thread.clone()))
                        .children(self.document.clone())
                }
            }))
            .when(self.thread.is_none(), |view| {
                view.child(
                    crate::desktop_chrome::bottom_bar_frame(cx)
                        .flex_shrink_0()
                        .child(self.footer_start.clone()),
                )
            })
    }
}

struct FloatingChatFooterStart {
    owner: WeakEntity<FloatingChat>,
    _owner_changed: Subscription,
}

impl Render for FloatingChatFooterStart {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let Some(owner) = self.owner.upgrade() else {
            return div();
        };
        let threads_visible = window.has_active_sheet(cx);
        let view = owner.read(cx);
        let show_owner = self.owner.clone();
        let editing_draft = view.thread.as_ref().map(|(id, _)| id) == view.draft.as_ref();
        let threads = t!("floating_chat.threads").to_string();
        h_flex()
            .gap_1()
            .child(
                crate::desktop_chrome::threads_button(threads_visible, cx)
                    .tooltip(threads.clone())
                    .accessibility_label(threads)
                    .on_click(move |_, window, cx| {
                        let _ = show_owner.update(cx, |view, cx| view.show_sidebar(window, cx));
                    }),
            )
            .when(view.document.is_some(), |bar| {
                let back = t!("floating_chat.back").to_string();
                let owner = self.owner.clone();
                bar.child(
                    Button::new("floating-chat-back")
                        .ghost()
                        .small()
                        .compact()
                        .tooltip(back.clone())
                        .accessibility_label(back)
                        .child(Icon::new(gpui_kit::component::IconName::ChevronLeft))
                        .on_click(move |_, window, cx| {
                            let _ = owner.update(cx, |view, cx| view.back(window, cx));
                        }),
                )
            })
            .when(view.draft_failed && editing_draft, |bar| {
                let owner = self.owner.clone();
                bar.child(
                    Button::new("floating-chat-retry")
                        .ghost()
                        .small()
                        .label(t!("floating_chat.retry").to_string())
                        .on_click(move |_, window, cx| {
                            let _ = owner.update(cx, |view, cx| view.open_draft(window, cx));
                        }),
                )
            })
            .when(view.draft_task.is_some() && editing_draft, |bar| {
                bar.child(gpui_kit::component::spinner::Spinner::new().small())
            })
    }
}
