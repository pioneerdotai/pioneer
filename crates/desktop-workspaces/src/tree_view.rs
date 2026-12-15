use crate::sidebar::*;
use gpui_kit::component::{
    button::*, collapsible::Collapsible, list::ListItem, menu::ContextMenuExt, theme::ActiveTheme,
    tree::TreeItem, *,
};
use gpui_kit::{ClickEvent, base::LayoutDirection, prelude::*, *};
use pioneer_client::agents_doc::scope::{self as agents_doc_scope, AgentsDocEditAction};
use pioneer_client::threads::tree::{self as client_thread_tree, SidebarTreeNodeKey};
use pioneer_client::workspaces::{ThreadAgentsDocSummary, ThreadFolder};
use std::any::Any;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

const TREE_ROW_HEIGHT_PX: f32 = 32.0;
const TREE_ROW_CONTENT_HEIGHT_PX: f32 = 28.0;
const TREE_GUIDE_HEIGHT_PX: f32 = 32.0;
const TREE_ROW_GAP_PX: f32 = 6.0;
const TREE_ROW_CONTENT_PADDING_X_PX: f32 = 8.0;
const TREE_GUIDE_LINE_X_PX: f32 = 14.0;
const SIDEBAR_MENU_ITEM_OPACITY: f32 = 0.8;

#[derive(Clone)]
struct SidebarThreadRow {
    thread_id: String,
    // Resolve the localized fallback while rendering, so locale changes do not
    // require a new directory publication.
    title: Option<String>,
    unread_count: u64,
}

/// One workspace's immutable presentation data. Replaced on publication/owner
/// changes; render callbacks share handles instead of copying whole maps.
#[derive(Default)]
pub(super) struct SidebarPreparation {
    input: Option<Arc<pioneer_client::workspaces::directory::ThreadTreePublication>>,
    workspace_id: Option<String>,
    can_manage_workspace: bool,
    agents_scope: Option<ThreadAgentsDocEditorScope>,
    rows: Arc<HashMap<String, SidebarThreadRow>>,
    unread_by_section: HashMap<&'static str, u64>,
    folders: Arc<HashMap<String, ThreadFolder>>,
    summaries: Arc<HashMap<ThreadAgentsDocSummaryKey, ThreadAgentsDocSummary>>,
}

// Stock Spinner animation invalidates only this retained view. Virtualized
// rows that are not painted do not keep the sidebar/tree rendering each frame.
pub(super) struct TaskActivityIndicator;
impl Render for TaskActivityIndicator {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .id("task-activity")
            .debug_selector(|| "sidebar-task-activity".into())
            .flex_shrink_0()
            .tooltip(|window, cx| {
                tooltip::Tooltip::new(t!("sidebar.taskActivity").to_string()).build(window, cx)
            })
            .child(
                spinner::Spinner::new()
                    .small()
                    .color(cx.theme().muted_foreground),
            )
    }
}

struct SidebarTreeModel {
    items: Vec<TreeItem>,
    visible_node_ids: Vec<String>,
}

actions!(
    sidebar_folder_menu,
    [
        SidebarFolderRename,
        SidebarFolderDelete,
        SidebarFolderEditAgentsDoc,
        SidebarFolderRemoveAgentsDoc
    ]
);
actions!(
    sidebar_root_menu,
    [SidebarRootEditAgentsDoc, SidebarRootRemoveAgentsDoc]
);
actions!(
    sidebar_thread_menu,
    [SidebarThreadRename, SidebarThreadOpenInWindow]
);

/// Effective row inputs only: publication identity and unused summary fields are
/// deliberately absent. Tree interaction state is never stored here.
#[derive(Clone, PartialEq, Eq)]
struct SidebarRowInputs {
    depth: usize,
    section_collapsed: bool,
    title: Option<String>,
    unread_count: u64,
    can_manage_workspace: bool,
    can_manage_thread: bool,
    agents_doc_edit_action: AgentsDocEditAction,
    agents_doc_active: bool,
    agents_doc_can_remove: bool,
    workspace_id: Option<String>,
    indicator: Option<Entity<TaskActivityIndicator>>,
}

/// Tree owns interaction state; this projection only controls the existing
/// selected styling and disclosure icons inside a retained row. It cannot
/// change Tree selection or expansion and never includes right-click state.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct SidebarTreeRowPresentation {
    selected: bool,
    open: bool,
}

pub(super) struct SidebarRetainedRow {
    view: Entity<SidebarRowView>,
    _lifetime: Rc<()>,
}

#[derive(Clone)]
struct SidebarRowOwner {
    sidebar: WeakEntity<ThreadSidebarView>,
    lifetime: std::rc::Weak<()>,
    node_id: String,
}

fn sidebar_thread_management_allowed(view: &ThreadSidebarView, id: &str) -> bool {
    let allowed = view
        .principal_presentation_capabilities()
        .can_manage_all_threads
        || (view.thread_scope_capabilities_thread_id.as_deref() == Some(id)
            && view.thread_scope_capabilities.can_manage_thread);
    allowed && view.can_manage_thread_presentation(id)
}

impl SidebarRowOwner {
    fn read<R>(&self, cx: &App, read: impl FnOnce(&ThreadSidebarView, &App) -> R) -> Option<R> {
        self.lifetime.upgrade()?;
        let sidebar = self.sidebar.upgrade()?;
        let view = sidebar.read(cx);
        view.sidebar_row_owner_is_current().then(|| read(view, cx))
    }

    fn listener<E: 'static>(
        &self,
        manage: bool,
        listener: impl Fn(&mut ThreadSidebarView, &E, &mut Window, &mut Context<ThreadSidebarView>)
        + 'static,
    ) -> Box<dyn Fn(&E, &mut Window, &mut App) + 'static> {
        let owner = self.clone();
        Box::new(move |event, window, cx| {
            if owner.lifetime.upgrade().is_none() {
                return;
            }
            let node_id = owner.node_id.clone();
            let _ = owner.sidebar.update(cx, |view, cx| {
                // Events from an old retained frame must not cross workspace,
                // authorization-owner, deletion, or permission boundaries.
                if !view.sidebar_row_owner_is_current() {
                    return;
                }
                let allowed = match parse_sidebar_tree_node_key(&node_id) {
                    SidebarTreeNodeKey::Thread(id) if manage => {
                        sidebar_thread_management_allowed(view, id)
                    }
                    SidebarTreeNodeKey::AgentsDocRoot | SidebarTreeNodeKey::AgentsDocFolder(_) => {
                        view.principal_presentation_capabilities()
                            .can_manage_workspace
                    }
                    _ if manage => {
                        view.principal_presentation_capabilities()
                            .can_manage_workspace
                    }
                    _ => true,
                };
                if allowed {
                    listener(view, event, window, cx);
                }
            });
        })
    }
}

#[cfg(test)]
#[derive(Default)]
struct SidebarRowRenderProbe {
    builds: std::cell::Cell<usize>,
    // Recorded at the actual thread title / unread child construction sites.
    thread: std::cell::RefCell<Option<(String, Option<u64>, bool)>>,
}

struct SidebarRowView {
    node_id: String,
    inputs: SidebarRowInputs,
    owner: SidebarRowOwner,
    tree_presentation: SidebarTreeRowPresentation,
    #[cfg(test)]
    render_probe: Rc<SidebarRowRenderProbe>,
}

impl Render for SidebarRowView {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        #[cfg(test)]
        self.render_probe
            .builds
            .set(self.render_probe.builds.get() + 1);
        let item_id = self.node_id.as_str();
        let selected = self.tree_presentation.selected;
        let can_manage_workspace = self.inputs.can_manage_workspace;
        let root_agents_doc_active = self.inputs.agents_doc_active;
        let root_agents_doc_edit_menu_label = self.inputs.agents_doc_edit_action;
        match parse_sidebar_tree_node_key(item_id) {
            SidebarTreeNodeKey::ThreadsHeader => {
                let create_folder_listener =
                    self.owner
                        .listener(true, move |view, _: &ClickEvent, _window, cx| {
                            view.create_folder_from_sidebar(cx);
                            cx.notify();
                        });
                let root_edit_agents_doc_action_listener = self.owner.listener(
                    true,
                    move |view, _: &SidebarRootEditAgentsDoc, window, cx| {
                        view.open_root_agents_doc_editor_from_sidebar(window, cx);
                        cx.notify();
                    },
                );
                let root_remove_agents_doc_action_listener = self.owner.listener(
                    true,
                    move |view, _: &SidebarRootRemoveAgentsDoc, _window, cx| {
                        view.remove_root_agents_doc_override_from_sidebar(cx);
                        cx.notify();
                    },
                );

                let open = !self.inputs.section_collapsed;
                let toggle_listener =
                    self.owner
                        .listener(false, |view, _: &ClickEvent, window, cx| {
                            view.thread_tree_state
                                .read(cx)
                                .focus_handle(cx)
                                .focus(window, cx);
                            view.toggle_sidebar_section(
                                client_thread_tree::SIDEBAR_THREADS_HEADER_NODE_ID,
                                cx,
                            );
                        });
                sidebar_header_row()
                    .id(format!("thread-tree-root-{item_id}"))
                    .when(selected, |header| header.bg(cx.theme().sidebar_accent))
                    .when(can_manage_workspace, |this| {
                        this.on_action(root_edit_agents_doc_action_listener)
                            .on_action(root_remove_agents_doc_action_listener)
                    })
                    .context_menu({
                        let owner = self.owner.clone();
                        move |menu, _, cx| {
                            let can_manage_workspace = owner
                                .read(cx, |view, _| {
                                    view.principal_presentation_capabilities()
                                        .can_manage_workspace
                                })
                                .unwrap_or(false);
                            if !can_manage_workspace {
                                return menu;
                            }
                            let menu = menu.menu(
                                match root_agents_doc_edit_menu_label {
                                    AgentsDocEditAction::Create => {
                                        t!("sidebar.contextmenu.folder.create_agents_doc")
                                    }
                                    AgentsDocEditAction::Edit => {
                                        t!("sidebar.contextmenu.folder.edit_agents_doc")
                                    }
                                },
                                Box::new(SidebarRootEditAgentsDoc),
                            );
                            if root_agents_doc_active {
                                menu.menu(
                                    t!("sidebar.contextmenu.folder.remove_agents_doc_override"),
                                    Box::new(SidebarRootRemoveAgentsDoc),
                                )
                            } else {
                                menu
                            }
                        }
                    })
                    .child(sidebar_header_title(
                        t!("sidebar.title.threads").to_string(),
                        cx,
                    ))
                    .child(
                        h_flex()
                            .gap_1()
                            .when(!open && self.inputs.unread_count > 0, |actions| {
                                actions.child(sidebar_unread_badge(self.inputs.unread_count, cx))
                            })
                            .when(can_manage_workspace, |actions| {
                                actions.child(
                                    sidebar_header_action().child(
                                        Button::new("create-thread-folder")
                                            .xsmall()
                                            .ghost()
                                            .compact()
                                            .child(sidebar_header_icon(
                                                Icon::empty().path("icons/folder-plus.svg"),
                                                cx,
                                            ))
                                            .on_click(create_folder_listener),
                                    ),
                                )
                            })
                            .child(
                                sidebar_header_action().child(
                                    sidebar_disclosure_button(
                                        t!("sidebar.title.threads").to_string(),
                                        open,
                                        cx,
                                    )
                                    .on_click(toggle_listener),
                                ),
                            ),
                    )
                    .into_any_element()
            }
            SidebarTreeNodeKey::Thread(thread_id) => {
                let row = SidebarThreadRow {
                    thread_id: thread_id.to_owned(),
                    title: self.inputs.title.clone(),
                    unread_count: self.inputs.unread_count,
                };
                let title = row
                    .title
                    .clone()
                    .unwrap_or_else(|| t!("sidebar.thread.untitled").to_string());
                let can_manage_thread = self.inputs.can_manage_thread;
                let thread_id_for_menu = row.thread_id.clone();
                let thread_id_for_click = row.thread_id.clone();
                let thread_id_for_window = row.thread_id.clone();
                let thread_id_for_context_menu_rename = row.thread_id.clone();
                let thread_payload = SidebarTreeDragPayload {
                    label: title.clone(),
                    item: SidebarTreeDragItem::Thread {
                        thread_id: row.thread_id.clone(),
                    },
                };
                let selected_node = item_id.to_owned();
                let open_listener =
                    self.owner
                        .listener(false, move |view, _: &ClickEvent, window, cx| {
                            view.set_thread_tree_selected_node_id(Some(selected_node.clone()));
                            view.open_thread_from_sidebar(thread_id_for_click.clone(), window, cx);
                            cx.notify();
                        });
                let thread_rename_action_listener =
                    self.owner
                        .listener(true, move |view, _: &SidebarThreadRename, window, cx| {
                            view.open_rename_thread_dialog(
                                thread_id_for_context_menu_rename.clone(),
                                window,
                                cx,
                            );
                            cx.notify();
                        });
                let open_in_window_listener = self.owner.listener(
                    false,
                    move |view, _: &SidebarThreadOpenInWindow, _, cx| {
                        if !view.independent_selection
                            && let Some(workspace_id) = view.active_workspace_id()
                        {
                            cx.emit(crate::WorkspaceNavigationEvent::OpenThreadInWindow {
                                workspace_id: workspace_id.to_owned(),
                                thread_id: thread_id_for_window.clone(),
                            });
                        }
                    },
                );

                div()
                    .id(format!("thread-tree-thread-drag-{item_id}"))
                    .w_full()
                    .h(px(TREE_ROW_HEIGHT_PX))
                    .on_click(open_listener)
                    .on_action(open_in_window_listener)
                    .when(can_manage_thread, |this| {
                        this.on_action(thread_rename_action_listener)
                    })
                    .when(can_manage_workspace, |this| {
                        this.on_drag(thread_payload, |drag, _, _, cx| {
                            cx.new(|_| crate::drag_preview::SidebarDragSession(drag.clone()))
                        })
                    })
                    .context_menu({
                        let owner = self.owner.clone();
                        move |menu, _, cx| {
                            let (open_in_window, can_manage_thread) = owner
                                .read(cx, |view, _| {
                                    (
                                        !view.independent_selection,
                                        sidebar_thread_management_allowed(
                                            view,
                                            &thread_id_for_menu,
                                        ),
                                    )
                                })
                                .unwrap_or_default();
                            let menu = if open_in_window {
                                menu.menu(
                                    t!("sidebar.contextmenu.thread.open_in_window"),
                                    Box::new(SidebarThreadOpenInWindow),
                                )
                            } else {
                                menu
                            };
                            if can_manage_thread {
                                menu.menu(
                                    t!("sidebar.contextmenu.thread.edit"),
                                    Box::new(SidebarThreadRename),
                                )
                            } else {
                                menu
                            }
                        }
                    })
                    .child(
                        h_flex()
                            .w_full()
                            .h(px(TREE_ROW_HEIGHT_PX))
                            .min_w_0()
                            .items_center()
                            .child(tree_depth_guides(self.inputs.depth, cx))
                            .child(
                                h_flex()
                                    // Newer GPUI versions only schedule an immediate
                                    // hover repaint for elements with persistent state.
                                    .id(format!("thread-tree-thread-hover-{item_id}"))
                                    .w_full()
                                    .min_w_0()
                                    .h(px(TREE_ROW_CONTENT_HEIGHT_PX))
                                    .px(px(TREE_ROW_CONTENT_PADDING_X_PX))
                                    .items_center()
                                    .gap(px(TREE_ROW_GAP_PX))
                                    .rounded_md()
                                    .hover(|this| this.bg(cx.theme().sidebar_accent))
                                    .when(selected, |this| this.bg(cx.theme().sidebar_accent))
                                    .child(
                                        div()
                                            .flex_1()
                                            .min_w_0()
                                            .overflow_hidden()
                                            .text_ellipsis()
                                            .text_sm()
                                            .text_color(cx.theme().foreground)
                                            .line_height(relative(1.0))
                                            .font_normal()
                                            .opacity(SIDEBAR_MENU_ITEM_OPACITY)
                                            .when(selected, |this| this.opacity(1.0))
                                            .child({
                                                #[cfg(test)]
                                                {
                                                    *self.render_probe.thread.borrow_mut() =
                                                        Some((title.clone(), None, selected));
                                                }
                                                title
                                            }),
                                    )
                                    .when_some(
                                        thread_unread_badge(row.unread_count, selected, cx),
                                        |this, badge| {
                                            #[cfg(test)]
                                            {
                                                self.render_probe
                                                    .thread
                                                    .borrow_mut()
                                                    .as_mut()
                                                    .unwrap()
                                                    .1 = Some(row.unread_count);
                                            }
                                            this.child(badge)
                                        },
                                    )
                                    .children(self.inputs.indicator.clone()),
                            ),
                    )
                    .into_any_element()
            }
            SidebarTreeNodeKey::AgentsDocRoot => {
                let workspace_id = self.inputs.workspace_id.clone();
                let open_listener =
                    self.owner
                        .listener(false, move |view, _: &ClickEvent, window, cx| {
                            let Some(workspace_id) = workspace_id.clone() else {
                                return;
                            };
                            view.open_agents_doc_editor(
                                ThreadAgentsDocEditorScope::Root { workspace_id },
                                window,
                                cx,
                            );
                            cx.notify();
                        });
                render_agents_doc_file_row(item_id, self.inputs.depth, selected, open_listener, cx)
            }
            SidebarTreeNodeKey::Folder(folder_id) => {
                let unread_count = self.inputs.unread_count;
                let folder_name = self
                    .inputs
                    .title
                    .clone()
                    .unwrap_or_else(|| folder_id.to_owned());
                let agents_doc_edit_menu_label = self.inputs.agents_doc_edit_action;
                let agents_doc_can_remove = self.inputs.agents_doc_can_remove;
                let folder_id_for_move = folder_id.to_owned();
                let folder_id_for_click = folder_id.to_owned();
                let folder_id_for_context_menu_rename = folder_id.to_owned();
                let folder_id_for_context_menu_delete = folder_id.to_owned();
                let folder_id_for_context_menu_edit_agents_doc = folder_id.to_owned();
                let folder_id_for_context_menu_remove_agents_doc = folder_id.to_owned();
                let folder_payload = SidebarTreeDragPayload {
                    label: folder_name.clone(),
                    item: SidebarTreeDragItem::Folder {
                        folder_id: folder_id.to_owned(),
                    },
                };
                let drop_listener = self.owner.listener(
                    true,
                    move |view, payload: &SidebarTreeDragPayload, _window, cx| {
                        view.handle_sidebar_drop_to_folder(
                            payload.clone(),
                            folder_id_for_move.clone(),
                            cx,
                        );
                        cx.notify();
                    },
                );
                let folder_click_listener =
                    self.owner
                        .listener(false, move |view, _: &ClickEvent, _window, cx| {
                            // The row shell handles disclosure.
                            view.set_thread_tree_selected_node_id(Some(folder_node_key(
                                folder_id_for_click.as_str(),
                            )));
                            cx.notify();
                        });
                let folder_rename_action_listener =
                    self.owner
                        .listener(true, move |view, _: &SidebarFolderRename, window, cx| {
                            view.open_rename_folder_dialog(
                                folder_id_for_context_menu_rename.clone(),
                                window,
                                cx,
                            );
                            cx.notify();
                        });
                let folder_delete_action_listener =
                    self.owner
                        .listener(true, move |view, _: &SidebarFolderDelete, _window, cx| {
                            view.delete_folder_from_sidebar(
                                folder_id_for_context_menu_delete.clone(),
                                cx,
                            );
                            cx.notify();
                        });
                let folder_edit_agents_doc_action_listener = self.owner.listener(
                    true,
                    move |view, _: &SidebarFolderEditAgentsDoc, window, cx| {
                        view.open_folder_agents_doc_editor_from_sidebar(
                            folder_id_for_context_menu_edit_agents_doc.clone(),
                            window,
                            cx,
                        );
                        cx.notify();
                    },
                );
                let folder_remove_agents_doc_action_listener = self.owner.listener(
                    true,
                    move |view, _: &SidebarFolderRemoveAgentsDoc, _window, cx| {
                        view.remove_folder_agents_doc_override_from_sidebar(
                            folder_id_for_context_menu_remove_agents_doc.clone(),
                            cx,
                        );
                        cx.notify();
                    },
                );

                let folder_icon = if self.tree_presentation.open {
                    IconName::FolderOpen
                } else {
                    IconName::FolderClosed
                };
                let disclosure_icon = if self.tree_presentation.open {
                    IconName::ChevronDown
                } else {
                    IconName::ChevronRight
                };

                div()
                    .id(format!("thread-tree-folder-drag-{item_id}"))
                    .on_click(folder_click_listener)
                    .when(can_manage_workspace, |this| {
                        this.on_action(folder_rename_action_listener)
                            .on_action(folder_delete_action_listener)
                            .on_action(folder_edit_agents_doc_action_listener)
                            .on_action(folder_remove_agents_doc_action_listener)
                            .on_drag(folder_payload, |drag, _, _, cx| {
                                cx.new(|_| crate::drag_preview::SidebarDragSession(drag.clone()))
                            })
                            .can_drop({
                                let folder_id = folder_id.to_owned();
                                let owner = self.owner.clone();
                                move |value, _, cx| {
                                    owner
                                        .read(cx, |view, _| {
                                            view.principal_presentation_capabilities()
                                                .can_manage_workspace
                                                && can_drop_on_folder(
                                                    value,
                                                    view.active_workspace_id(),
                                                    view.prepared_sidebar.folders.as_ref(),
                                                    &folder_id,
                                                )
                                        })
                                        .unwrap_or(false)
                                }
                            })
                            .drag_over::<SidebarTreeDragPayload>(|style, _, _, cx| {
                                style.rounded_md().bg(cx.theme().sidebar_accent)
                            })
                            .on_drop(drop_listener)
                    })
                    .context_menu({
                        let owner = self.owner.clone();
                        move |menu, _, cx| {
                            let can_manage_workspace = owner
                                .read(cx, |view, _| {
                                    view.principal_presentation_capabilities()
                                        .can_manage_workspace
                                })
                                .unwrap_or(false);
                            if !can_manage_workspace {
                                return menu;
                            }
                            let menu = menu
                                .menu(
                                    t!("sidebar.contextmenu.folder.rename"),
                                    Box::new(SidebarFolderRename),
                                )
                                .menu(
                                    t!("sidebar.contextmenu.folder.delete"),
                                    Box::new(SidebarFolderDelete),
                                )
                                .separator()
                                .menu(
                                    match agents_doc_edit_menu_label {
                                        AgentsDocEditAction::Create => {
                                            t!("sidebar.contextmenu.folder.create_agents_doc")
                                        }
                                        AgentsDocEditAction::Edit => {
                                            t!("sidebar.contextmenu.folder.edit_agents_doc")
                                        }
                                    },
                                    Box::new(SidebarFolderEditAgentsDoc),
                                );

                            if agents_doc_can_remove {
                                menu.menu(
                                    t!("sidebar.contextmenu.folder.remove_agents_doc_override"),
                                    Box::new(SidebarFolderRemoveAgentsDoc),
                                )
                            } else {
                                menu
                            }
                        }
                    })
                    .w_full()
                    .h(px(TREE_ROW_HEIGHT_PX))
                    .child(
                        h_flex()
                            .w_full()
                            .h(px(TREE_ROW_HEIGHT_PX))
                            .items_center()
                            .child(tree_depth_guides(self.inputs.depth, cx))
                            .child(
                                h_flex()
                                    .id(format!("thread-tree-folder-hover-{item_id}"))
                                    .flex_1()
                                    .min_w_0()
                                    .h(px(TREE_ROW_CONTENT_HEIGHT_PX))
                                    .items_center()
                                    .gap(px(TREE_ROW_GAP_PX))
                                    .px(px(TREE_ROW_CONTENT_PADDING_X_PX))
                                    .rounded_md()
                                    .hover(|this| this.bg(cx.theme().sidebar_accent))
                                    .when(selected, |this| this.bg(cx.theme().sidebar_accent))
                                    .child(
                                        Icon::new(disclosure_icon)
                                            .size_3p5()
                                            .ml_neg_px()
                                            .opacity(SIDEBAR_MENU_ITEM_OPACITY)
                                            .text_color(cx.theme().foreground),
                                    )
                                    .child(
                                        Icon::new(folder_icon)
                                            .size_3p5()
                                            .opacity(SIDEBAR_MENU_ITEM_OPACITY)
                                            .text_color(cx.theme().foreground),
                                    )
                                    .child(
                                        div()
                                            .flex_1()
                                            .min_w_0()
                                            .overflow_hidden()
                                            .text_ellipsis()
                                            .text_sm()
                                            .text_color(cx.theme().foreground)
                                            .line_height(relative(1.0))
                                            .font_normal()
                                            .opacity(SIDEBAR_MENU_ITEM_OPACITY)
                                            .child(folder_name),
                                    )
                                    .when(unread_count > 0, |this| {
                                        this.child(
                                            div()
                                                .min_w_5()
                                                .h_5()
                                                .px_1()
                                                .rounded_full()
                                                .flex()
                                                .flex_shrink_0()
                                                .items_center()
                                                .justify_center()
                                                .text_xs()
                                                .bg(cx.theme().muted)
                                                .child(
                                                    div()
                                                        .opacity(0.8)
                                                        .child(unread_count.to_string()),
                                                ),
                                        )
                                    })
                                    .when_some(self.inputs.indicator.clone(), |this, indicator| {
                                        this.child(indicator)
                                    }),
                            ),
                    )
                    .into_any_element()
            }
            SidebarTreeNodeKey::AgentsDocFolder(folder_id) => {
                let workspace_id = self.inputs.workspace_id.clone();
                let folder_id_for_open = folder_id.to_owned();
                let open_listener =
                    self.owner
                        .listener(false, move |view, _: &ClickEvent, window, cx| {
                            let Some(workspace_id) = workspace_id.clone() else {
                                return;
                            };
                            view.open_agents_doc_editor(
                                ThreadAgentsDocEditorScope::Folder {
                                    workspace_id,
                                    folder_id: folder_id_for_open.clone(),
                                },
                                window,
                                cx,
                            );
                            cx.notify();
                        });
                render_agents_doc_file_row(item_id, self.inputs.depth, selected, open_listener, cx)
            }
            SidebarTreeNodeKey::Unknown => div().into_any_element(),
        }
    }
}

impl ThreadSidebarView {
    pub(super) fn refresh_sidebar_tree_state(
        &mut self,
        force_structure: bool,
        selection_changed: bool,
        cx: &mut Context<Self>,
    ) -> bool {
        let workspace_changed =
            self.prepared_sidebar.workspace_id.as_deref() != self.active_workspace_id();
        let input_changed = workspace_changed
            || match (&self.prepared_sidebar.input, &self.input) {
                (Some(before), Some(after)) => !Arc::ptr_eq(before, after),
                (None, None) => false,
                _ => true,
            };
        let can_manage_workspace = self
            .principal_presentation_capabilities()
            .can_manage_workspace;
        let structure_changed = force_structure
            || workspace_changed
            || self.prepared_sidebar.can_manage_workspace != can_manage_workspace
            || self.prepared_sidebar.agents_scope != self.active_agents_doc_editor_scope
            || (input_changed
                && sidebar_tree_source_changed(
                    self.prepared_sidebar.input.as_deref(),
                    self.input.as_deref(),
                    can_manage_workspace,
                ));
        if input_changed {
            self.prepare_sidebar_rows();
            self.refresh_task_activity_indicators(cx);
        }
        self.prepared_sidebar.input = self.input.clone();
        self.prepared_sidebar.workspace_id = self.active_workspace_id().map(str::to_owned);
        self.prepared_sidebar.can_manage_workspace = can_manage_workspace;
        self.prepared_sidebar.agents_scope = self.active_agents_doc_editor_scope.clone();
        if structure_changed {
            let model = self.build_sidebar_tree_model();
            self.visible_node_count = model.visible_node_ids.len();
            let mut structure = Vec::new();
            tree_structure(&model.items, 0, &mut structure);
            if force_structure || structure != self.tree_structure {
                self.tree_structure = structure;
                self.thread_tree_state
                    .update(cx, |state, cx| state.set_items(model.items, cx));
                self.refresh_sidebar_blocks(cx);
                self.sync_sidebar_tree_selection(cx);
            } else if selection_changed {
                self.sync_sidebar_tree_selection(cx);
            }
        } else if selection_changed {
            self.sync_sidebar_tree_selection(cx);
        }
        if input_changed || structure_changed || selection_changed {
            self.refresh_sidebar_row_views(cx);
        }
        input_changed || structure_changed
    }

    pub(super) fn refresh_sidebar_row_views(&mut self, cx: &mut Context<Self>) {
        let live_ids = self
            .tree_structure
            .iter()
            .map(|(id, ..)| id.as_str())
            .collect::<std::collections::HashSet<_>>();
        self.retained_sidebar_rows
            .retain(|id, _| live_ids.contains(id.as_str()));
        let capabilities = self.principal_presentation_capabilities();
        for (node_id, depth, _, _) in &self.tree_structure {
            if is_section_header(node_id) {
                continue;
            }
            let key = parse_sidebar_tree_node_key(node_id);
            let mut inputs = SidebarRowInputs {
                depth: *depth,
                section_collapsed: self.collapsed_sections.contains(node_id),
                title: None,
                unread_count: 0,
                can_manage_workspace: false,
                can_manage_thread: false,
                agents_doc_edit_action: AgentsDocEditAction::Create,
                agents_doc_active: false,
                agents_doc_can_remove: false,
                workspace_id: None,
                indicator: None,
            };
            match key {
                SidebarTreeNodeKey::ThreadsHeader => {
                    if inputs.section_collapsed {
                        inputs.unread_count = self
                            .prepared_sidebar
                            .unread_by_section
                            .get(client_thread_tree::SIDEBAR_THREADS_HEADER_NODE_ID)
                            .copied()
                            .unwrap_or_default();
                    }
                    inputs.can_manage_workspace = capabilities.can_manage_workspace;
                    if inputs.can_manage_workspace {
                        let summary = self
                            .prepared_sidebar
                            .summaries
                            .get(&ThreadAgentsDocSummaryKey::Root);
                        inputs.agents_doc_edit_action =
                            agents_doc_scope::agents_doc_edit_action(summary);
                        inputs.agents_doc_active =
                            agents_doc_scope::agents_doc_has_active_explicit_badge(summary);
                    }
                }
                SidebarTreeNodeKey::Thread(id) => {
                    if node_id.starts_with("section:") {
                        if let Some(row) = self
                            .input
                            .as_ref()
                            .and_then(|input| input.snapshot().thread_sections.rows.get(id))
                        {
                            inputs.title = thread_display_title(&row.thread);
                            inputs.unread_count = row.unread_count;
                        }
                    } else if let Some(row) = self.prepared_sidebar.rows.get(id) {
                        inputs.title = row.title.clone();
                        inputs.unread_count = row.unread_count;
                    } else {
                        inputs.title = Some(id.to_owned());
                    }
                    inputs.can_manage_workspace = capabilities.can_manage_workspace;
                    inputs.can_manage_thread = capabilities.can_manage_all_threads
                        || (self.thread_scope_capabilities_thread_id.as_deref() == Some(id)
                            && self.thread_scope_capabilities.can_manage_thread);
                    inputs.indicator = self.task_activity_indicators.get(node_id).cloned();
                }
                SidebarTreeNodeKey::Folder(id) => {
                    inputs.title = Some(
                        self.prepared_sidebar
                            .folders
                            .get(id)
                            .map_or_else(|| id.to_owned(), |folder| folder.name.clone()),
                    );
                    inputs.unread_count = self
                        .input
                        .as_ref()
                        .and_then(|input| input.snapshot().unread_by_folder_id.get(id))
                        .copied()
                        .unwrap_or(0);
                    inputs.can_manage_workspace = capabilities.can_manage_workspace;
                    if inputs.can_manage_workspace {
                        let summary = self
                            .prepared_sidebar
                            .summaries
                            .get(&ThreadAgentsDocSummaryKey::Folder(id.to_owned()));
                        inputs.agents_doc_edit_action =
                            agents_doc_scope::agents_doc_edit_action(summary);
                        inputs.agents_doc_can_remove =
                            agents_doc_scope::agents_doc_can_remove_override(summary);
                    }
                    inputs.indicator = self.task_activity_indicators.get(node_id).cloned();
                }
                SidebarTreeNodeKey::AgentsDocRoot => {
                    inputs.workspace_id = self.active_workspace_id().map(str::to_owned);
                }
                SidebarTreeNodeKey::AgentsDocFolder(id) => {
                    inputs.workspace_id = self
                        .prepared_sidebar
                        .folders
                        .get(id)
                        .map(|folder| folder.workspace_id.clone());
                }
                SidebarTreeNodeKey::Unknown => {}
            };
            if let Some(retained) = self.retained_sidebar_rows.get(node_id) {
                if retained.view.read(cx).inputs != inputs {
                    retained.view.update(cx, |view, cx| {
                        view.inputs = inputs;
                        cx.notify();
                    });
                }
            } else {
                let lifetime = Rc::new(());
                let owner = SidebarRowOwner {
                    sidebar: cx.weak_entity(),
                    lifetime: Rc::downgrade(&lifetime),
                    node_id: node_id.clone(),
                };
                let view = cx.new(|_| SidebarRowView {
                    node_id: node_id.clone(),
                    inputs,
                    owner,
                    tree_presentation: Default::default(),
                    #[cfg(test)]
                    render_probe: Rc::default(),
                });
                self.retained_sidebar_rows.insert(
                    node_id.clone(),
                    SidebarRetainedRow {
                        view,
                        _lifetime: lifetime,
                    },
                );
            }
        }
        self.refresh_sidebar_row_tree_presentations(cx);
    }

    /// Also called by the Tree observer, so pointer/keyboard selection and
    /// expansion need no client publication and do not run through render.
    pub(super) fn refresh_sidebar_row_tree_presentations(&mut self, cx: &mut Context<Self>) {
        let state = self.thread_tree_state.read(cx);
        let mut presentations = HashMap::new();
        let mut ix = 0;
        while let Some(entry) = state.entry(ix) {
            presentations.insert(
                entry.item().id.to_string(),
                SidebarTreeRowPresentation {
                    selected: state.selected_index() == Some(ix),
                    open: entry.is_expanded() && entry.is_folder(),
                },
            );
            ix += 1;
        }
        for (id, row) in &self.retained_sidebar_rows {
            let presentation = presentations.get(id).copied().unwrap_or_default();
            if row.view.read(cx).tree_presentation != presentation {
                row.view.update(cx, |view, cx| {
                    view.tree_presentation = presentation;
                    cx.notify();
                });
            }
        }
    }

    fn refresh_task_activity_indicators(&mut self, cx: &mut Context<Self>) {
        let mut active_nodes = std::collections::HashSet::new();
        if let Some(input) = &self.input {
            active_nodes.extend(
                input
                    .snapshot()
                    .running_task_thread_ids
                    .iter()
                    .map(|id| thread_node_key(id)),
            );
            let sections = &input.snapshot().thread_sections;
            for (section, ids) in sidebar_sections(sections) {
                active_nodes.extend(
                    ids.iter()
                        .filter(|id| {
                            sections
                                .rows
                                .get(*id)
                                .is_some_and(|row| row.has_running_tasks)
                        })
                        .map(|id| section_thread_key(section, id)),
                );
            }
            active_nodes.extend(
                input
                    .snapshot()
                    .running_task_folder_ids
                    .iter()
                    .map(|id| client_thread_tree::sidebar_folder_node_id(id)),
            );
        }
        let indicators = Rc::make_mut(&mut self.task_activity_indicators);
        indicators.retain(|id, _| active_nodes.contains(id));
        for id in active_nodes {
            indicators
                .entry(id)
                .or_insert_with(|| cx.new(|_| TaskActivityIndicator));
        }
    }

    fn sync_sidebar_tree_selection(&mut self, cx: &mut Context<Self>) {
        let state = self.thread_tree_state.read(cx);
        let selected = self.selected_thread_tree_node_id();
        let index_of = |id: &str| state.index_of(&id.to_owned().into());
        let selected_ix = match self.main_content_view() {
            MainContentView::AgentsDoc => selected.and_then(index_of),
            MainContentView::Threads => {
                if let Some(navigation) = self.active_task_thread_navigation() {
                    index_of(&thread_node_key(navigation.parent_thread_id()))
                } else if let Some(active) = self.current_active_thread_id() {
                    let clicked_row = selected.filter(|row| {
                        matches!(parse_sidebar_tree_node_key(row), SidebarTreeNodeKey::Thread(id) if id == active)
                    });
                    let section_index = |section| index_of(&section_thread_key(section, active));
                    clicked_row
                        .and_then(index_of)
                        .or_else(|| section_index("recent"))
                        .or_else(|| index_of(&thread_node_key(active)))
                        .or_else(|| {
                            // Threads outside the tree can still be opened from a section.
                            if clicked_row
                                .is_some_and(|row| row.starts_with("section:need-attention:"))
                            {
                                return None;
                            }
                            section_index("need-attention").or_else(|| section_index("working"))
                        })
                } else {
                    selected.and_then(index_of)
                }
            }
            MainContentView::Other => None,
        };
        self.thread_tree_state.update(cx, |state, cx| {
            if state.selected_index() != selected_ix {
                state.set_selected_index(selected_ix, cx);
            }
        });
    }

    pub(super) fn update_visible_node_count(&mut self) {
        let mut collapsed_depth = None;
        self.visible_node_count = self
            .tree_structure
            .iter()
            .filter(|(_, depth, expanded, _)| {
                if collapsed_depth.is_some_and(|hidden_depth| *depth > hidden_depth) {
                    return false;
                }
                collapsed_depth = (!expanded).then_some(*depth);
                true
            })
            .count();
    }

    pub(super) fn refresh_sidebar_blocks(&mut self, cx: &mut Context<Self>) {
        let state = self.thread_tree_state.read(cx);
        let mut blocks: Vec<Vec<String>> = Vec::new();
        for entry in (0..).map_while(|index| state.entry(index)) {
            let id = entry.item().id.as_ref();
            if let Some((section, _)) = id
                .strip_prefix("section:")
                .and_then(|id| id.split_once(':'))
                && let Some(block) = blocks.last_mut()
                && block[0].strip_prefix("section:") == Some(section)
            {
                block.push(id.to_owned());
            } else {
                blocks.push(vec![id.to_owned()]);
            }
        }
        let old = &*self.sidebar_blocks;
        if old == &blocks {
            return;
        }

        let top = self.sidebar_list.logical_scroll_top();
        let heights = self.sidebar_row_heights.borrow();
        let height = |id: &str| heights.get(id).copied().unwrap_or(px(TREE_ROW_HEIGHT_PX));
        let viewport = self.sidebar_list.viewport_bounds();
        // Preserve the first surviving visible row, including a card within
        // a section whose content just changed.
        let anchor = old
            .iter()
            .enumerate()
            .skip(top.item_ix)
            .map_while(|(index, block)| {
                let offset = if index == top.item_ix {
                    -top.offset_in_item
                } else {
                    self.sidebar_list.bounds_for_item(index)?.top() - viewport.top()
                };
                (offset < viewport.size.height).then_some((block, offset))
            })
            .find_map(|(block, mut offset)| {
                block.iter().find_map(|id| {
                    let row_top = offset;
                    offset += height(id);
                    if offset <= px(0.) || row_top >= viewport.size.height {
                        return None;
                    }
                    let (index, new_block) = blocks
                        .iter()
                        .enumerate()
                        .find(|(_, block)| block.contains(id))?;
                    let row_offset: Pixels = new_block
                        .iter()
                        .take_while(|row| *row != id)
                        .map(|row| height(row))
                        .sum();
                    Some(ListOffset {
                        item_ix: index,
                        offset_in_item: row_offset - row_top,
                    })
                })
            });
        drop(heights);
        let start = old.iter().zip(&blocks).take_while(|(a, b)| a == b).count();
        let suffix = old[start..]
            .iter()
            .rev()
            .zip(blocks[start..].iter().rev())
            .take_while(|(a, b)| a == b)
            .count();
        // The last activity block has a gap only when another block follows it.
        let start = start.saturating_sub(1);
        self.sidebar_list
            .splice(start..old.len() - suffix, blocks.len() - start - suffix);
        self.sidebar_list
            .scroll_to(if top == ListOffset::default() {
                top
            } else {
                anchor.unwrap_or_default()
            });
        self.sidebar_blocks = Rc::new(blocks);
        cx.notify();
    }

    fn toggle_sidebar_section(&mut self, id: &str, cx: &mut Context<Self>) {
        let collapsed = !self.collapsed_sections.remove(id);
        if collapsed {
            self.collapsed_sections.insert(id.to_owned());
        }
        if let Some(workspace) = self.active_workspace_id() {
            (self.save_section_collapse)(workspace, id, collapsed, cx);
        }
        self.refresh_sidebar_tree_state(true, false, cx);
        cx.notify();
    }

    fn on_sidebar_key_down(
        &mut self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let state = self.thread_tree_state.read(cx);
        let current = state.selected_index();
        match event.keystroke.key.as_str() {
            "up" | "down" => {
                let count = self.visible_node_count;
                if count == 0 {
                    return;
                }
                let up = event.keystroke.key == "up";
                let start = current.unwrap_or(if up { 0 } else { count - 1 });
                let next = (1..=count).find_map(|step| {
                    let ix = if up {
                        (start + count - step) % count
                    } else {
                        (start + step) % count
                    };
                    let entry = state.entry(ix)?;
                    let id = entry.item().id.as_ref();
                    (!entry.is_disabled() || is_collapsible_sidebar_header(id))
                        .then_some((ix, id.to_owned()))
                });
                if let Some((ix, id)) = next {
                    self.thread_tree_state
                        .update(cx, |state, cx| state.set_selected_index(Some(ix), cx));
                    self.reveal_sidebar_row(&id);
                }
            }
            key @ ("left" | "right" | "enter") => {
                let Some(entry) = state.selected_entry() else {
                    return;
                };
                let id = entry.item().id.to_string();
                let open = if is_collapsible_sidebar_header(&id) {
                    !self.collapsed_sections.contains(&id)
                } else {
                    entry.is_expanded()
                };
                let expand = match key {
                    "enter" => !open,
                    "right" => !LayoutDirection::global(cx).is_rtl(),
                    _ => LayoutDirection::global(cx).is_rtl(),
                };
                if expand != open && is_collapsible_sidebar_header(&id) {
                    self.toggle_sidebar_section(&id, cx);
                    if let Some(ix) = self.thread_tree_state.read(cx).index_of(&id.clone().into()) {
                        self.thread_tree_state
                            .update(cx, |state, cx| state.set_selected_index(Some(ix), cx));
                    }
                } else if expand != open && entry.is_folder() {
                    if let SidebarTreeNodeKey::Folder(folder) = parse_sidebar_tree_node_key(&id) {
                        self.set_sidebar_folder_expanded(folder, expand, cx);
                        if let Some(ix) = self.thread_tree_state.read(cx).index_of(&id.into()) {
                            self.thread_tree_state
                                .update(cx, |state, cx| state.set_selected_index(Some(ix), cx));
                        }
                    }
                } else {
                    return;
                }
            }
            _ => return,
        }
        cx.notify();
        window.prevent_default();
        cx.stop_propagation();
    }

    fn reveal_sidebar_row(&self, id: &str) {
        let Some((index, block)) = self
            .sidebar_blocks
            .iter()
            .enumerate()
            .find(|(_, block)| block.iter().any(|row| row == id))
        else {
            return;
        };
        if block.len() == 1 {
            self.sidebar_list.scroll_to_reveal_item(index);
            return;
        }
        let heights = self.sidebar_row_heights.borrow();
        let height = |id: &str| heights.get(id).copied().unwrap_or(px(TREE_ROW_HEIGHT_PX));
        let offset: Pixels = block
            .iter()
            .take_while(|row| row.as_str() != id)
            .map(|row| height(row))
            .sum();
        let top = self.sidebar_list.logical_scroll_top();
        let viewport = self.sidebar_list.viewport_bounds();
        let row_top = if top.item_ix == index {
            Some(offset - top.offset_in_item)
        } else {
            self.sidebar_list
                .bounds_for_item(index)
                .map(|bounds| bounds.top() - viewport.top() + offset)
        };
        if !row_top.is_some_and(|top| top >= px(0.) && top + height(id) <= viewport.size.height) {
            self.sidebar_list.scroll_to(ListOffset {
                item_ix: index,
                offset_in_item: offset,
            });
        }
    }

    fn render_sidebar_row(
        &self,
        id: &str,
        owner: &Entity<Self>,
        window: &Window,
        cx: &App,
    ) -> AnyElement {
        let state = self.thread_tree_state.read(cx);
        let node: SharedString = id.to_owned().into();
        let entry = state.index_of(&node).and_then(|ix| state.entry(ix));
        let selectable = entry.is_some_and(|entry| !entry.is_disabled());
        let id = id.to_owned();
        let dynamic = id.starts_with("section:");
        let item = ListItem::new(format!("thread-tree-row-{id}"))
            .separator()
            .py_0()
            .when(!dynamic, |row| row.h(px(TREE_ROW_HEIGHT_PX)))
            .map(|row| match parse_sidebar_tree_node_key(&id) {
                SidebarTreeNodeKey::ThreadsHeader => row.px_0(),
                _ => row.px_2(),
            })
            .when_some(self.retained_sidebar_rows.get(&id), |row, retained| {
                row.child(retained.view.clone())
            });
        div()
            .id(format!("sidebar-row-{id}"))
            .relative()
            .role(Role::TreeItem)
            .aria_selected(state.selected_item().is_some_and(|item| item.id == node))
            .when_some(entry.filter(|entry| entry.is_folder()), |row, entry| {
                row.aria_expanded(entry.is_expanded())
            })
            .child(item)
            .when(dynamic, |row| {
                let heights = self.sidebar_row_heights.clone();
                let id = id.clone();
                row.child(
                    canvas(
                        move |bounds, _, _| {
                            heights.borrow_mut().insert(id.clone(), bounds.size.height);
                        },
                        |_, _, _, _| {},
                    )
                    .absolute()
                    .top_0()
                    .left_0()
                    .size_full(),
                )
            })
            .when(selectable, |row| {
                row.on_click(
                    window.listener_for(owner, move |view, _: &ClickEvent, window, cx| {
                        view.thread_tree_state
                            .read(cx)
                            .focus_handle(cx)
                            .focus(window, cx);
                        let node: SharedString = id.clone().into();
                        let state = view.thread_tree_state.read(cx);
                        let Some(entry) = state.index_of(&node).and_then(|ix| state.entry(ix))
                        else {
                            return;
                        };
                        if entry.is_folder()
                            && let SidebarTreeNodeKey::Folder(folder) =
                                parse_sidebar_tree_node_key(&id)
                        {
                            let expanded = !entry.is_expanded();
                            view.set_sidebar_folder_expanded(folder, expanded, cx);
                        }
                        let ix = view.thread_tree_state.read(cx).index_of(&node);
                        view.thread_tree_state
                            .update(cx, |state, cx| state.set_selected_index(ix, cx));
                    }),
                )
            })
            .into_any_element()
    }

    pub(crate) fn render_sidebar(&self, cx: &mut Context<Self>) -> AnyElement {
        let principal_capabilities = self.principal_presentation_capabilities();
        let can_manage_workspace = principal_capabilities.can_manage_workspace;
        let agents_doc_summaries = self.prepared_sidebar.summaries.clone();
        let root_agents_doc_summary = agents_doc_summaries.get(&ThreadAgentsDocSummaryKey::Root);
        let root_agents_doc_active =
            agents_doc_scope::agents_doc_has_active_explicit_badge(root_agents_doc_summary);
        let root_agents_doc_edit_menu_label =
            agents_doc_scope::agents_doc_edit_action(root_agents_doc_summary);
        let root_area_agents_doc_active = root_agents_doc_active;
        let root_area_agents_doc_edit_menu_label = root_agents_doc_edit_menu_label;
        let root_context_list = self.sidebar_list.clone();
        let is_new_thread_active = self.main_content_view() == MainContentView::Threads
            && match (
                self.current_active_thread_id(),
                self.draft_thread_id().as_deref(),
            ) {
                (Some(active_thread_id), Some(draft_thread_id)) => {
                    active_thread_id == draft_thread_id
                }
                (None, _) => true,
                _ => false,
            };

        let workspace_tree = self
            .input
            .as_ref()
            .filter(|input| {
                Some(input.snapshot().workspace_id.as_str()) == self.active_workspace_id()
            })
            .map(|input| input.snapshot());
        let pioneer = workspace_tree.and_then(|tree| tree.pioneer_thread());
        // Keep the ghost hover, but use the selected fill from mouse-down onward.
        let theme = cx.theme();
        let inactive_foreground = theme
            .secondary_foreground
            .opacity(SIDEBAR_MENU_ITEM_OPACITY);
        let shortcut_style = ButtonCustomVariant::new(cx)
            .foreground(theme.secondary_foreground)
            .hover_foreground(theme.accent_foreground.opacity(SIDEBAR_MENU_ITEM_OPACITY))
            .hover(if theme.mode.is_dark() {
                theme.accent.opacity(0.5)
            } else {
                theme.accent
            })
            .active(theme.secondary_active);
        let shortcuts = pioneer
            .into_iter()
            .map(Some)
            .chain(std::iter::once(None))
            .map(|thread| {
                let (id, label, selected) = if let Some(thread) = thread {
                    (
                        "pioneer-thread",
                        thread.name.clone().unwrap_or_else(|| "Pioneer".to_owned()),
                        self.main_content_view() == MainContentView::Threads
                            && self.current_active_thread_id() == Some(thread.id.as_str()),
                    )
                } else {
                    (
                        "create-thread-session",
                        t!("sidebar.action.new_thread").to_string(),
                        is_new_thread_active,
                    )
                };
                let thread_id = thread.map(|thread| thread.id.clone());
                let unread_count = thread_id
                    .as_ref()
                    .and_then(|id| self.prepared_sidebar.rows.get(id))
                    .map_or(0, |row| row.unread_count);
                let indicator = thread_id
                    .as_deref()
                    .and_then(|id| self.task_activity_indicators.get(&thread_node_key(id)))
                    .cloned();
                let icon = if let (Some(_), Some((still, animated))) = (thread, &self.pioneer_icons)
                {
                    let image = if selected { animated } else { still };
                    let frame = workspace_tree
                        .and_then(|tree| tree.pioneer_avatar.as_ref())
                        .and_then(|avatar| avatar.rest_frame);
                    pioneer_desktop_foundation::pioneer_avatar_slot(
                        self.pioneer_images.element(Some(image)),
                        frame,
                    )
                    .size_6()
                    .into_any_element()
                } else if thread.is_some() {
                    img("app-icon-1024.png")
                        .size_6()
                        .flex_none()
                        .rounded_full()
                        .into_any_element()
                } else {
                    let hover = cx.theme().foreground.opacity(0.1);
                    div()
                        .size_6()
                        .flex_none()
                        .rounded_full()
                        .bg(cx.theme().foreground.opacity(0.075))
                        .group_hover(id, move |style| style.bg(hover))
                        .flex()
                        .items_center()
                        .justify_center()
                        .child(Icon::new(IconName::Plus).size_4())
                        .into_any_element()
                };
                Button::new(id)
                    .custom(shortcut_style)
                    .justify_start()
                    // Button clips its content. Keep the padding inside that
                    // clip so the character can widen on landing.
                    .px_0()
                    .group(id)
                    .selected(selected)
                    .when(!selected, |button| button.text_color(inactive_foreground))
                    .child(
                        h_flex()
                            .w_full()
                            .px_2()
                            .items_center()
                            .justify_start()
                            .gap_2()
                            .child(icon)
                            .child(
                                h_flex()
                                    .flex_1()
                                    .min_w_0()
                                    .gap(px(TREE_ROW_GAP_PX))
                                    .child(
                                        div()
                                            .flex_1()
                                            .min_w_0()
                                            .truncate()
                                            .line_height(relative(1.))
                                            .child(label),
                                    )
                                    .children(thread_unread_badge(unread_count, selected, cx))
                                    .children(indicator),
                            ),
                    )
                    .on_click(cx.listener(move |view, _, window, cx| {
                        if let Some(thread_id) = &thread_id {
                            view.open_thread_from_sidebar(thread_id.clone(), window, cx);
                        } else {
                            view.open_or_create_new_thread_from_sidebar(window, cx);
                        }
                        // The click already published navigation. Read it before mouse-up
                        // paints a hover frame using the previous selection.
                        view.sync(cx);
                    }))
            })
            .collect::<Vec<_>>();

        let row_owner = cx.weak_entity();
        let blocks = self.sidebar_blocks.clone();
        let tree_view = div()
            .id("sidebar-thread-list")
            .size_full()
            .role(Role::Tree)
            .track_focus(&self.thread_tree_focus)
            .on_key_down(cx.listener(Self::on_sidebar_key_down))
            .child(
                list(self.sidebar_list.clone(), move |index, window, cx| {
                    let Some(owner) = row_owner.upgrade() else {
                        return div().into_any_element();
                    };
                    let view = owner.read(cx);
                    let block = &blocks[index];
                    let id = &block[0];
                    let gap = index + 1 < blocks.len() && is_section_header(id);
                    if let Some(title) = section_header_title(id) {
                        let open = !view.collapsed_sections.contains(id);
                        let toggle_listener = || {
                            let section_id = id.clone();
                            window.listener_for(&owner, move |view, _: &ClickEvent, window, cx| {
                                view.thread_tree_state
                                    .read(cx)
                                    .focus_handle(cx)
                                    .focus(window, cx);
                                view.toggle_sidebar_section(&section_id, cx);
                            })
                        };
                        let unread = id
                            .strip_prefix("section:")
                            .and_then(|section| {
                                view.prepared_sidebar.unread_by_section.get(section)
                            })
                            .copied()
                            .unwrap_or_default();
                        let header = sidebar_header_row()
                            .id(id.clone())
                            .when(
                                view.thread_tree_state
                                    .read(cx)
                                    .selected_item()
                                    .is_some_and(|item| item.id.as_ref() == id.as_str()),
                                |header| header.bg(cx.theme().sidebar_accent),
                            )
                            .child(
                                sidebar_header_title(title.clone(), cx)
                                    .id("section-title")
                                    .flex_1()
                                    .h_full()
                                    .flex()
                                    .items_center(),
                            )
                            .child(
                                h_flex()
                                    .gap_1()
                                    .when(!open && unread > 0, |actions| {
                                        actions.child(sidebar_unread_badge(unread, cx))
                                    })
                                    .child(
                                        sidebar_header_action().child(
                                            sidebar_disclosure_button(title, open, cx)
                                                .on_click(toggle_listener()),
                                        ),
                                    ),
                            );
                        return div()
                            .when(gap, |this| this.pb_5())
                            .child(
                                Collapsible::new()
                                    .w_full()
                                    .open(open)
                                    .child(header)
                                    .content(v_flex().children(block.iter().skip(1).map(|id| {
                                        view.render_sidebar_row(id, &owner, window, cx)
                                    }))),
                            )
                            .into_any_element();
                    }
                    view.render_sidebar_row(id, &owner, window, cx)
                })
                .size_full(),
            );

        v_flex()
            .size_full()
            .bg(cx.theme().sidebar)
            .p_0()
            .gap_5()
            .child(
                v_flex()
                    .pt_4()
                    .px_2()
                    .gap_5()
                    .when(!self.independent_selection, |header| {
                        header.child(div().w_full().child(self.render_workspaces_popover(cx)))
                    })
                    .child(v_flex().gap_2().children(shortcuts)),
            )
            .child(
                div().flex_1().min_h_0().w_full().overflow_hidden().child(
                    div()
                        .size_full()
                        .id("thread-tree-root-drop")
                        .relative()
                        .when(can_manage_workspace, |this| {
                            this.can_drop(can_drop_on_root)
                                .drag_over::<SidebarTreeDragPayload>(|style, _, _, cx| {
                                    style.bg(cx.theme().sidebar)
                                })
                                .on_drop(cx.listener(
                                    |view, payload: &SidebarTreeDragPayload, _, cx| {
                                        view.handle_sidebar_drop_to_root(payload.clone(), cx);
                                        cx.notify();
                                    },
                                ))
                        })
                        .child(tree_view)
                        .map(|this| {
                            if !can_manage_workspace {
                                return this.into_any_element();
                            }
                            this.on_action(cx.listener(
                                |view, _: &SidebarRootEditAgentsDoc, window, cx| {
                                    view.open_root_agents_doc_editor_from_sidebar(window, cx);
                                    cx.notify();
                                },
                            ))
                            .on_action(cx.listener(
                                |view, _: &SidebarRootRemoveAgentsDoc, _, cx| {
                                    view.remove_root_agents_doc_override_from_sidebar(cx);
                                    cx.notify();
                                },
                            ))
                            .context_menu(move |menu, window, _| {
                                if let Some(last) = root_context_list.item_count().checked_sub(1)
                                    && !root_context_list.bounds_for_item(last).is_some_and(
                                        |bounds| window.mouse_position().y >= bounds.bottom(),
                                    )
                                {
                                    return menu;
                                }
                                let menu = menu.menu(
                                    match root_area_agents_doc_edit_menu_label {
                                        AgentsDocEditAction::Create => {
                                            t!("sidebar.contextmenu.folder.create_agents_doc")
                                        }
                                        AgentsDocEditAction::Edit => {
                                            t!("sidebar.contextmenu.folder.edit_agents_doc")
                                        }
                                    },
                                    Box::new(SidebarRootEditAgentsDoc),
                                );
                                if root_area_agents_doc_active {
                                    menu.menu(
                                        t!("sidebar.contextmenu.folder.remove_agents_doc_override"),
                                        Box::new(SidebarRootRemoveAgentsDoc),
                                    )
                                } else {
                                    menu
                                }
                            })
                            .into_any_element()
                        }),
                ),
            )
            .into_any_element()
    }

    fn prepare_sidebar_rows(&mut self) {
        let Some(input) = &self.input else {
            self.prepared_sidebar.rows = Arc::default();
            self.prepared_sidebar.unread_by_section.clear();
            self.prepared_sidebar.folders = Arc::default();
            self.prepared_sidebar.summaries = Arc::default();
            return;
        };
        let snapshot = input.snapshot();
        let unread_by_thread_id = snapshot
            .unread
            .iter()
            .map(|entry| (entry.thread_id.as_str(), entry.unread_count))
            .collect::<HashMap<_, _>>();
        let mut unread_by_section = sidebar_sections(&snapshot.thread_sections)
            .into_iter()
            .map(|(section, ids)| {
                let total = ids
                    .iter()
                    .filter_map(|id| snapshot.thread_sections.rows.get(id))
                    .map(|row| row.unread_count)
                    .fold(0, u64::saturating_add);
                (section, total)
            })
            .collect::<HashMap<_, _>>();
        // Count each tree thread directly. Folder badges already include descendants.
        unread_by_section.insert(
            client_thread_tree::SIDEBAR_THREADS_HEADER_NODE_ID,
            snapshot
                .thread_ids_by_folder_id
                .values()
                .flatten()
                .filter_map(|id| unread_by_thread_id.get(id.as_str()).copied())
                .fold(0, u64::saturating_add),
        );
        self.prepared_sidebar.unread_by_section = unread_by_section;
        self.prepared_sidebar.rows = Arc::new(
            snapshot
                .threads_by_id
                .iter()
                .map(|(id, thread)| {
                    (
                        id.clone(),
                        SidebarThreadRow {
                            thread_id: id.clone(),
                            title: thread_display_title(thread),
                            unread_count: unread_by_thread_id
                                .get(id.as_str())
                                .copied()
                                .unwrap_or(0),
                        },
                    )
                })
                .collect(),
        );
        self.prepared_sidebar.folders = Arc::new(snapshot.folders_by_id.clone());
        self.prepared_sidebar.summaries = Arc::new(self.agents_doc_summaries());
    }

    fn build_sidebar_tree_model(&self) -> SidebarTreeModel {
        let Some(workspace_id) = self.active_workspace_id() else {
            return SidebarTreeModel {
                items: Vec::new(),
                visible_node_ids: Vec::new(),
            };
        };
        let can_manage_workspace = self
            .principal_presentation_capabilities()
            .can_manage_workspace;
        let summaries = &self.prepared_sidebar.summaries;
        let client_model = client_thread_tree::sidebar_tree_model_from_workspace_data(
            client_thread_tree::SidebarTreeSourceData {
                workspace_id,
                folders: self.thread_folders_for_workspace(workspace_id),
                placements: self.thread_placements_for_workspace(workspace_id),
                // The authoritative projection already groups threads in their
                // display order. Order between different folders is irrelevant.
                sorted_thread_ids: self
                    .input
                    .as_ref()
                    .into_iter()
                    .flat_map(|input| input.snapshot().thread_ids_by_folder_id.values())
                    .flatten()
                    .cloned()
                    .collect(),
                agents_doc_summaries: if can_manage_workspace {
                    summaries.values().collect()
                } else {
                    Vec::new()
                },
                active_agents_doc_editor_scope: can_manage_workspace
                    .then_some(self.active_agents_doc_editor_scope.as_ref())
                    .flatten(),
                expanded_folder_ids: self
                    .thread_folder_expanded
                    .iter()
                    .filter_map(|(folder_id, expanded)| expanded.then_some(folder_id.clone()))
                    .collect(),
            },
        );
        let mut items = Vec::new();
        let mut visible_node_ids = Vec::new();
        if let Some(input) = self
            .input
            .as_ref()
            .filter(|input| input.snapshot().workspace_id == workspace_id)
        {
            for (section, ids) in sidebar_sections(&input.snapshot().thread_sections) {
                if ids.is_empty() {
                    continue;
                }
                let header = format!("section:{section}");
                let collapsed = self.collapsed_sections.contains(&header);
                items.push(TreeItem::new(header.clone(), "").disabled(true));
                visible_node_ids.push(header);
                if collapsed {
                    continue;
                }
                for id in ids {
                    let node = section_thread_key(section, id);
                    items.push(TreeItem::new(node.clone(), ""));
                    visible_node_ids.push(node);
                }
            }
        }
        let threads_header = client_thread_tree::SIDEBAR_THREADS_HEADER_NODE_ID;
        if self.collapsed_sections.contains(threads_header) && !client_model.items.is_empty() {
            items.push(TreeItem::new(threads_header, "").disabled(true));
            visible_node_ids.push(threads_header.to_owned());
        } else {
            items.extend(
                client_model
                    .items
                    .iter()
                    .map(gpui_tree_item_from_sidebar_item),
            );
            visible_node_ids.extend(client_model.visible_node_ids);
        }
        SidebarTreeModel {
            items,
            visible_node_ids,
        }
    }
}

fn sidebar_tree_source_changed(
    before: Option<&pioneer_client::workspaces::directory::ThreadTreePublication>,
    after: Option<&pioneer_client::workspaces::directory::ThreadTreePublication>,
    can_manage_workspace: bool,
) -> bool {
    let (Some(before), Some(after)) = (before, after) else {
        return before.is_some() != after.is_some();
    };
    let before = before.snapshot();
    let after = after.snapshot();
    before.workspace_id != after.workspace_id
        || sidebar_sections(&before.thread_sections) != sidebar_sections(&after.thread_sections)
        || before.thread_ids_by_folder_id != after.thread_ids_by_folder_id
        || before.folders_by_id.len() != after.folders_by_id.len()
        || before.folders_by_id.iter().any(|(id, folder)| {
            after.folders_by_id.get(id).is_none_or(|next| {
                folder.name != next.name || folder.parent_folder_id != next.parent_folder_id
            })
        })
        || before.placements_by_thread_id != after.placements_by_thread_id
        || (can_manage_workspace
            && (before.agents_doc_summaries_by_folder_key.len()
                != after.agents_doc_summaries_by_folder_key.len()
                || before
                    .agents_doc_summaries_by_folder_key
                    .keys()
                    .any(|key| !after.agents_doc_summaries_by_folder_key.contains_key(key))))
}

fn thread_unread_badge(unread_count: u64, selected: bool, cx: &App) -> Option<Div> {
    (unread_count > 0 && !selected).then(|| {
        sidebar_unread_badge(unread_count, cx)
            .debug_selector(move || format!("thread-unread-{unread_count}"))
            .font_normal()
            .text_color(cx.theme().foreground)
    })
}

fn gpui_tree_item_from_sidebar_item(item: &client_thread_tree::SidebarTreeItem) -> TreeItem {
    let children = item
        .children
        .iter()
        .map(gpui_tree_item_from_sidebar_item)
        .collect::<Vec<_>>();
    TreeItem::new(item.id.clone(), item.label.clone())
        .children(children)
        .expanded(item.expanded)
        .disabled(item.disabled)
}

fn thread_node_key(thread_id: &str) -> String {
    client_thread_tree::sidebar_thread_node_id(thread_id)
}

fn folder_node_key(folder_id: &str) -> String {
    client_thread_tree::sidebar_folder_node_id(folder_id)
}

fn render_agents_doc_file_row(
    item_id: &str,
    depth: usize,
    selected: bool,
    open_listener: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    cx: &mut App,
) -> AnyElement {
    div()
        .id(format!("thread-tree-agents-doc-{item_id}"))
        .w_full()
        .h(px(TREE_ROW_HEIGHT_PX))
        .on_click(open_listener)
        .child(
            h_flex()
                .w_full()
                .h(px(TREE_ROW_HEIGHT_PX))
                .min_w_0()
                .items_center()
                .child(tree_depth_guides(depth, cx))
                .child(
                    h_flex()
                        .id(format!("thread-tree-agents-doc-hover-{item_id}"))
                        .w_full()
                        .min_w_0()
                        .h(px(TREE_ROW_CONTENT_HEIGHT_PX))
                        .px(px(TREE_ROW_CONTENT_PADDING_X_PX))
                        .items_center()
                        .gap(px(TREE_ROW_GAP_PX))
                        .rounded_md()
                        .hover(|this| this.bg(cx.theme().sidebar_accent))
                        .when(selected, |this| this.bg(cx.theme().sidebar_accent))
                        .child(
                            Icon::new(IconName::File)
                                .size_3p5()
                                .opacity(SIDEBAR_MENU_ITEM_OPACITY)
                                .text_color(cx.theme().foreground),
                        )
                        .child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .overflow_hidden()
                                .text_ellipsis()
                                .text_sm()
                                .text_color(cx.theme().foreground)
                                .line_height(relative(1.0))
                                .font_normal()
                                .opacity(SIDEBAR_MENU_ITEM_OPACITY)
                                .when(selected, |this| this.opacity(1.0))
                                .child("AGENTS.md"),
                        ),
                ),
        )
        .into_any_element()
}

fn tree_depth_guides(depth: usize, cx: &mut App) -> AnyElement {
    let guide_color = cx.theme().border;
    let mut guides = h_flex().flex_none().items_start();

    for _ in 0..depth {
        guides = guides.child(
            div()
                .w(px(1.))
                .h(px(TREE_GUIDE_HEIGHT_PX))
                .relative()
                .ml(px(TREE_GUIDE_LINE_X_PX))
                .mr_2()
                .bg(guide_color),
        );
    }

    guides.into_any_element()
}

fn sidebar_sections(
    sections: &pioneer_client::workspaces::thread_sections::ThreadSections,
) -> [(&'static str, &[String]); 3] {
    [
        ("need-attention", &sections.need_attention),
        ("working", &sections.working),
        ("recent", &sections.recent),
    ]
}

fn sidebar_unread_badge(unread: u64, cx: &App) -> Div {
    div()
        .flex_shrink_0()
        .min_w_5()
        .h_5()
        .px_1()
        .flex()
        .items_center()
        .justify_center()
        .rounded_full()
        .text_xs()
        .bg(cx.theme().muted)
        .child(div().opacity(0.8).child(unread.to_string()))
}

fn sidebar_header_row() -> Div {
    h_flex()
        .w_full()
        .h(px(TREE_ROW_HEIGHT_PX))
        .items_center()
        .justify_between()
        .pl_4()
        // Match the spinner center: 8 px outer + 8 px inner + 7 px radius.
        .pr(px(11.))
}

fn sidebar_header_title(title: String, cx: &App) -> Div {
    div()
        .text_xs()
        .font_medium()
        .text_color(cx.theme().muted_foreground)
        .child(title)
}

fn sidebar_header_action() -> Div {
    h_flex().size_6().items_center().justify_center()
}

fn sidebar_header_icon(icon: Icon, cx: &App) -> Icon {
    icon.size_4().text_color(cx.theme().muted_foreground)
}

fn sidebar_disclosure_button(title: String, open: bool, cx: &App) -> Button {
    let chevron = if open {
        IconName::ChevronUp
    } else {
        IconName::ChevronDown
    };
    Button::new("toggle-section")
        .xsmall()
        .ghost()
        .compact()
        .accessibility_label(title)
        .aria_expanded(open)
        .child(sidebar_header_icon(Icon::new(chevron), cx))
}

fn is_collapsible_sidebar_header(id: &str) -> bool {
    id == client_thread_tree::SIDEBAR_THREADS_HEADER_NODE_ID || is_section_header(id)
}

fn is_section_header(id: &str) -> bool {
    matches!(
        id,
        "section:need-attention" | "section:working" | "section:recent"
    )
}

fn section_header_title(id: &str) -> Option<String> {
    Some(match id {
        "section:need-attention" => t!("sidebar.title.need_attention").to_string(),
        "section:working" => t!("sidebar.title.working").to_string(),
        "section:recent" => t!("sidebar.title.recent").to_string(),
        _ => return None,
    })
}

fn section_thread_key(section: &str, id: &str) -> String {
    format!("section:{section}:{id}")
}

fn parse_sidebar_tree_node_key(value: &str) -> SidebarTreeNodeKey<'_> {
    if let Some((_, id)) = value
        .strip_prefix("section:")
        .and_then(|key| key.split_once(':'))
    {
        return SidebarTreeNodeKey::Thread(id);
    }
    client_thread_tree::parse_sidebar_tree_node_id(value)
}

fn can_drop_on_root(value: &dyn Any, _: &mut Window, _: &mut App) -> bool {
    value.is::<SidebarTreeDragPayload>()
}

fn can_drop_on_folder(
    value: &dyn Any,
    active_workspace_id: Option<&str>,
    folders: &HashMap<String, ThreadFolder>,
    target_folder_id: &str,
) -> bool {
    let Some(payload) = value.downcast_ref::<SidebarTreeDragPayload>() else {
        return false;
    };

    let item = match &payload.item {
        SidebarTreeDragItem::Thread { thread_id } => {
            client_thread_tree::SidebarTreeDragItemRef::Thread {
                thread_id: thread_id.as_str(),
            }
        }
        SidebarTreeDragItem::Folder { folder_id } => {
            client_thread_tree::SidebarTreeDragItemRef::Folder {
                folder_id: folder_id.as_str(),
            }
        }
    };

    client_thread_tree::can_drop_sidebar_tree_item_on_folder(
        folders,
        active_workspace_id,
        item,
        target_folder_id,
    )
}

fn tree_structure(items: &[TreeItem], depth: usize, output: &mut Vec<(String, usize, bool, bool)>) {
    for item in items {
        output.push((
            item.id.to_string(),
            depth,
            item.is_expanded(),
            item.is_disabled(),
        ));
        tree_structure(&item.children, depth + 1, output);
    }
}

#[cfg(test)]
mod tests {
    use super::{ThreadSidebarView, section_thread_key, thread_node_key};
    use gpui_kit::{AppContext, TestAppContext};
    use std::sync::Arc;

    #[gpui_kit::test]
    fn selection_follows_thread_from_need_attention_to_recent(cx: &mut TestAppContext) {
        use pioneer_client::workspaces::directory::ThreadTreePublication;

        cx.update(gpui_kit::init);
        let core = Arc::new(pioneer_client::core::ClientCore::new());
        let thread = serde_json::from_value(serde_json::json!({
            "id":"a","workspace_id":"w","name":"Alpha","preview":"","mode":"Chat",
            "model":"m","model_provider":"p","created_at":1,"updated_at":1,
            "status":"Idle","turns":[]
        }))
        .unwrap();
        core.upsert_thread(thread);
        core.open_workspace_thread("w".into(), Some("a".into()), None);
        let base = core.workspace_tree("w").unwrap();
        let config = crate::context_tests::config(core, Default::default());
        let sidebar = cx.new(|cx| ThreadSidebarView::new(config, cx));
        let tree = sidebar.read_with(cx, |sidebar, _| sidebar.thread_tree_state.clone());
        let attention = section_thread_key("need-attention", "a");
        let recent = section_thread_key("recent", "a");
        let ordinary = thread_node_key("a");

        sidebar.update(cx, |sidebar, cx| {
            sidebar.set_thread_tree_selected_node_id(Some(attention.clone()));
            let mut snapshot = base.snapshot().clone();
            for (revision, needs_attention, is_recent, working, expected) in [
                (1, true, false, false, &attention),
                (2, false, true, false, &recent),
                (3, false, false, true, &ordinary),
                (4, false, true, false, &recent),
            ] {
                if revision == 4 {
                    sidebar.set_thread_tree_selected_node_id(None);
                }
                snapshot.thread_sections.need_attention =
                    needs_attention.then(|| "a".into()).into_iter().collect();
                snapshot.thread_sections.recent =
                    is_recent.then(|| "a".into()).into_iter().collect();
                snapshot.thread_sections.working =
                    working.then(|| "a".into()).into_iter().collect();
                let publication: ThreadTreePublication =
                    serde_json::from_value(serde_json::json!({
                        "revision":revision,"snapshot":snapshot,
                        "changes":{"changed":[],"removed":[],"reordered_folders":[]},
                        "loading":false,"error":null
                    }))
                    .unwrap();
                sidebar.input = Some(Arc::new(publication));
                sidebar.refresh_sidebar_tree_state(false, false, cx);
                assert_eq!(
                    tree.read(cx).selected_item().unwrap().id.as_ref(),
                    expected.as_str()
                );
            }
        });
    }

    #[gpui_kit::test]
    fn pioneer_shortcut_tracks_unread_and_activity_outside_the_tree(cx: &mut TestAppContext) {
        use gpui_kit::component::Root;
        use pioneer_client::workspaces::projection::thread_tree_snapshot_from_parts;

        cx.update(gpui_kit::init);
        let core = Arc::new(pioneer_client::core::ClientCore::new());
        core.open_workspace_thread("w".into(), None, None);
        let config = crate::context_tests::config(core.clone(), Default::default());
        let sidebar = cx.new(|cx| ThreadSidebarView::new(config, cx));
        let (_, cx) = cx.add_window_view(|window, cx| Root::new(sidebar.clone(), window, cx));
        let mut snapshot = thread_tree_snapshot_from_parts(
            "w".into(),
            vec![
                serde_json::from_value(serde_json::json!({
                    "id":"p","workspace_id":"w","origin_kind":"pioneer","name":"Renamed",
                    "preview":"","mode":"Agent","model":"m","model_provider":"p",
                    "created_at":1,"updated_at":1,"status":"Idle","turns":[]
                }))
                .unwrap(),
            ],
            vec![],
            vec![
                serde_json::from_value(serde_json::json!({"thread_id":"p","unread_count":4}))
                    .unwrap(),
            ],
            vec![],
            vec![],
            vec![],
        );
        for (revision, selected, unread, running) in [
            (1, false, true, false),
            (2, false, true, true),
            (3, true, true, true),
            (4, false, false, true),
            (5, false, false, false),
        ] {
            core.open_workspace_thread("w".into(), selected.then(|| "p".into()), None);
            if running {
                snapshot.running_task_thread_ids.insert("p".into());
            } else {
                snapshot.running_task_thread_ids.clear();
            }
            if !unread {
                snapshot.unread.clear();
            }
            sidebar.update(cx, |sidebar, cx| {
                sidebar.sync(cx);
                sidebar.input = Some(Arc::new(
                    serde_json::from_value(serde_json::json!({
                        "revision":revision,"snapshot":snapshot,
                        "changes":{"changed":[],"removed":[],"reordered_folders":[]},
                        "loading":false,"error":null
                    }))
                    .unwrap(),
                ));
                sidebar.refresh_sidebar_tree_state(false, false, cx);
                assert!(
                    !sidebar
                        .retained_sidebar_rows
                        .contains_key(&thread_node_key("p"))
                );
                cx.notify();
            });
            cx.update(|window, cx| window.draw(cx).clear(cx));
            assert_eq!(
                cx.debug_bounds("thread-unread-4").is_some(),
                !selected && unread
            );
            assert_eq!(cx.debug_bounds("sidebar-task-activity").is_some(), running);
        }
    }

    #[gpui_kit::test]
    fn indicator_frames_reuse_row_content_and_tree_changes_remain_live(cx: &mut TestAppContext) {
        use gpui_kit::{VisualTestContext, component::Root};
        use pioneer_client::workspaces::{
            directory::ThreadTreePublication, projection::ThreadTreeSnapshot,
        };
        use std::{cell::Cell, rc::Rc};

        cx.update(gpui_kit::init);
        cx.update(|cx| cx.set_reduce_motion(false));
        let core = Arc::new(pioneer_client::core::ClientCore::new());
        let thread = |id: &str, name: &str| {
            serde_json::from_value(serde_json::json!({
                "id":id,"workspace_id":"w","name":name,"preview":"","mode":"Chat",
                "model":"m","model_provider":"p","created_at":1,"updated_at":1,
                "status":"Idle","turns":[]
            }))
            .unwrap()
        };
        core.upsert_thread(thread("a", "Alpha"));
        core.upsert_thread(thread("b", "Beta"));
        core.open_workspace_thread("w".into(), Some("a".into()), None);
        let cursor =
            serde_json::from_value(serde_json::json!({"sort_key":"1","through_turn_id":"turn"}))
                .unwrap();
        core.apply_directory_read("w", "b", &cursor, 4);
        let mut snapshot = core.workspace_tree("w").unwrap().snapshot().clone();
        snapshot.running_task_thread_ids.insert("b".into());
        let publication =
            |revision: u64, snapshot: &ThreadTreeSnapshot| -> Arc<ThreadTreePublication> {
                Arc::new(
                    serde_json::from_value(serde_json::json!({
                        "revision":revision,"snapshot":snapshot,
                        "changes":{"changed":[],"removed":[],"reordered_folders":[]},
                        "loading":false,"error":null
                    }))
                    .unwrap(),
                )
            };
        let initial = publication(1, &snapshot);
        let config = crate::context_tests::config(core.clone(), Default::default());
        let (root, cx) = cx.add_window_view(|window, cx| {
            let sidebar = cx.new(|cx| {
                let mut sidebar = ThreadSidebarView::new(config, cx);
                sidebar.input = Some(initial);
                sidebar.refresh_sidebar_tree_state(false, false, cx);
                sidebar
            });
            Root::new(sidebar, window, cx)
        });
        let sidebar = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<ThreadSidebarView>().unwrap()
        });
        let tree = sidebar.read_with(cx, |sidebar, _| sidebar.thread_tree_state.clone());
        let b = sidebar.read_with(cx, |sidebar, _| {
            sidebar.retained_sidebar_rows[&thread_node_key("b")]
                .view
                .clone()
        });
        let probe = b.read_with(cx, |row, _| row.render_probe.clone());
        assert!(
            probe.builds.get() > 0,
            "exercise mounted content, not just a retained ID"
        );
        assert_eq!(
            *probe.thread.borrow(),
            Some(("Beta".into(), Some(4), false))
        );
        let before = probe.builds.get();
        for _ in 0..3 {
            let callbacks = cx.update(|window, cx| window.simulate_next_frame(cx));
            assert!(
                callbacks > 0,
                "the stock nested Spinner must request its next frame"
            );
            cx.update(|window, cx| window.draw(cx).clear(cx));
            assert_eq!(
                probe.builds.get(),
                before,
                "an indicator frame must not rebuild heavy row content"
            );
        }
        let publish = |revision, snapshot: &ThreadTreeSnapshot, cx: &mut VisualTestContext| {
            sidebar.update(cx, |sidebar, cx| {
                sidebar.input = Some(publication(revision, snapshot));
                if sidebar.refresh_sidebar_tree_state(false, false, cx) {
                    cx.notify();
                }
            });
            cx.update(|window, cx| window.draw(cx).clear(cx));
        };
        // New publication identity and unrelated row metadata are not b's inputs.
        publish(2, &snapshot, cx);
        snapshot
            .threads_by_id
            .insert("a".into(), thread("a", "Other title"));
        publish(3, &snapshot, cx);
        assert_eq!(probe.builds.get(), before);
        snapshot
            .threads_by_id
            .insert("b".into(), thread("b", "Renamed"));
        snapshot
            .unread
            .iter_mut()
            .find(|row| row.thread_id == "b")
            .unwrap()
            .unread_count = 7;
        publish(4, &snapshot, cx);
        assert!(probe.builds.get() > before);
        assert_eq!(
            *probe.thread.borrow(),
            Some(("Renamed".into(), Some(7), false))
        );
        // Selection comes directly from Tree, without a navigation publication.
        for (id, expected_badge, selected) in [("b", None, true), ("a", Some(7), false)] {
            tree.update(cx, |tree, cx| {
                let ix = tree.index_of(&thread_node_key(id).into()).unwrap();
                tree.set_selected_index(Some(ix), cx);
            });
            cx.run_until_parked();
            cx.update(|window, cx| window.draw(cx).clear(cx));
            assert_eq!(
                *probe.thread.borrow(),
                Some(("Renamed".into(), expected_badge, selected))
            );
        }
        let indicator = sidebar.read_with(cx, |sidebar, _| {
            sidebar.task_activity_indicators[&thread_node_key("b")].downgrade()
        });
        snapshot.running_task_thread_ids.clear();
        publish(5, &snapshot, cx);
        assert!(b.read_with(cx, |row, _| row.inputs.indicator.is_none()));
        // Drain the already scheduled frame after unmount. No hidden view may
        // keep requesting stock animation frames after its indicator is gone.
        cx.update(|window, cx| window.simulate_next_frame(cx));
        cx.update(|window, cx| window.draw(cx).clear(cx));
        assert_eq!(cx.update(|window, cx| window.simulate_next_frame(cx)), 0);
        // A saved event is valid now, and must become inert on node deletion.
        let calls = Rc::new(Cell::new(0));
        let owner = b.read_with(cx, |row, _| row.owner.clone());
        let on_event = owner.listener(false, {
            let calls = calls.clone();
            move |_, _: &(), _, _| calls.set(calls.get() + 1)
        });
        cx.update(|window, cx| on_event(&(), window, cx));
        assert_eq!(calls.get(), 1);
        let weak = b.downgrade();
        drop(b);
        snapshot.threads_by_id.remove("b");
        snapshot.unread.retain(|row| row.thread_id != "b");
        for ids in snapshot.thread_ids_by_folder_id.values_mut() {
            ids.retain(|id| id != "b");
        }
        publish(6, &snapshot, cx);
        cx.update(|window, cx| on_event(&(), window, cx));
        assert_eq!(calls.get(), 1, "deleted row events are inert");
        // Retained frame records may keep views until the next frame is retired.
        for _ in 0..2 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
        }
        cx.run_until_parked();
        assert!(weak.upgrade().is_none());
        assert!(indicator.upgrade().is_none());
        let old_a = sidebar.read_with(cx, |sidebar, cx| {
            let row = &sidebar.retained_sidebar_rows[&thread_node_key("a")];
            (row.view.downgrade(), row.view.read(cx).owner.clone())
        });
        // Same workspace ID with a different authorization owner also expires rows.
        core.begin_authorization_epoch(Some(("replacement".into(), 1)));
        core.upsert_thread(thread("a", "Replacement owner"));
        core.open_workspace_thread("w".into(), Some("a".into()), None);
        sidebar.update(cx, |sidebar, cx| sidebar.sync(cx));
        cx.update(|window, cx| window.draw(cx).clear(cx));
        assert!(cx.update(|_, cx| old_a.1.read(cx, |_, _| ())).is_none());
        for _ in 0..2 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
        }
        cx.run_until_parked();
        assert!(old_a.0.upgrade().is_none());
        let replacement = sidebar.read_with(cx, |sidebar, _| {
            sidebar.retained_sidebar_rows[&thread_node_key("a")]
                .view
                .downgrade()
        });
        core.open_workspace_thread("other".into(), None, None);
        sidebar.update(cx, |sidebar, cx| sidebar.sync(cx));
        for _ in 0..2 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
        }
        cx.run_until_parked();
        assert!(replacement.upgrade().is_none());
        sidebar.update(cx, |sidebar, cx| {
            sidebar.close(cx);
            assert!(sidebar.retained_sidebar_rows.is_empty());
        });
    }

    #[gpui_kit::test]
    fn prepared_rows_follow_unread_metadata_and_owner_without_resetting_selection(
        cx: &mut TestAppContext,
    ) {
        cx.update(gpui_kit::init);
        let core = Arc::new(pioneer_client::core::ClientCore::new());
        let thread = |id: &str, name: &str| {
            serde_json::from_value(serde_json::json!({
                "id":id,"workspace_id":"w","name":name,"preview":"","mode":"Chat",
                "model":"m","model_provider":"p","created_at":1,"updated_at":1,
                "status":"Idle","turns":[]
            }))
            .unwrap()
        };
        core.upsert_thread(thread("a", "Alpha"));
        core.upsert_thread(thread("b", "Beta"));
        core.open_workspace_thread("w".into(), Some("a".into()), None);
        let config = crate::context_tests::config(core.clone(), Default::default());
        let sidebar = cx.new(|cx| ThreadSidebarView::new(config, cx));
        let tree = sidebar.read_with(cx, |sidebar, _| sidebar.thread_tree_state.clone());
        let selected = tree.read_with(cx, |tree, _| tree.selected_item().unwrap().id.clone());
        let rows = sidebar.read_with(cx, |sidebar, _| sidebar.prepared_sidebar.rows.clone());
        for _ in 0..3 {
            sidebar.update(cx, |sidebar, cx| sidebar.sync(cx));
            assert!(sidebar.read_with(cx, |sidebar, _| Arc::ptr_eq(
                &rows,
                &sidebar.prepared_sidebar.rows
            )));
        }
        let cursor = serde_json::from_value(serde_json::json!({
            "sort_key":"1","through_turn_id":"turn"
        }))
        .unwrap();
        for (id, unread) in [("a", 9), ("b", 4)] {
            core.apply_directory_read("w", id, &cursor, unread);
        }
        sidebar.update(cx, |sidebar, cx| sidebar.sync(cx));
        sidebar.read_with(cx, |sidebar, _| {
            assert_eq!(sidebar.prepared_sidebar.rows["a"].unread_count, 9);
            assert_eq!(sidebar.prepared_sidebar.rows["b"].unread_count, 4);
            assert_eq!(sidebar.visible_node_count, 3);
        });
        core.apply_directory_read("w", "a", &cursor, 0);
        core.upsert_thread(thread("a", "Renamed"));
        sidebar.update(cx, |sidebar, cx| sidebar.sync(cx));
        sidebar.read_with(cx, |sidebar, _| {
            assert_eq!(sidebar.prepared_sidebar.rows["a"].unread_count, 0);
            assert_eq!(sidebar.prepared_sidebar.rows["b"].unread_count, 4);
            assert_eq!(
                sidebar.prepared_sidebar.rows["a"].title.as_deref(),
                Some("Renamed")
            );
        });
        assert_eq!(
            tree.read_with(cx, |tree, _| tree.selected_item().unwrap().id.clone()),
            selected
        );
        drop(rows);
        let old_rows = sidebar.read_with(cx, |sidebar, _| {
            Arc::downgrade(&sidebar.prepared_sidebar.rows)
        });
        // Replace the gateway owner while reusing the workspace identifier.
        core.begin_authorization_epoch(Some(("replacement".into(), 1)));
        core.upsert_thread(thread("c", "New owner"));
        core.open_workspace_thread("w".into(), Some("c".into()), None);
        sidebar.update(cx, |sidebar, cx| sidebar.sync(cx));
        sidebar.read_with(cx, |sidebar, _| {
            assert_eq!(sidebar.prepared_sidebar.rows.len(), 1);
            assert_eq!(
                sidebar.prepared_sidebar.rows["c"].title.as_deref(),
                Some("New owner")
            );
            assert_eq!(sidebar.visible_node_count, 2);
        });
        assert!(old_rows.upgrade().is_none());
        assert!(tree.read_with(cx, |tree, _| {
            tree.index_of(&thread_node_key("a").into()).is_none()
        }));
        // Clearing only the active thread keeps the workspace tree visible.
        core.navigate(
            pioneer_client::navigation::NavigationIntent::SelectWorkspace { workspace_id: None },
            None,
        );
        sidebar.update(cx, |sidebar, cx| sidebar.sync(cx));
        assert!(tree.read_with(cx, |tree, _| tree.entry(0).is_none()));
        sidebar.update(cx, |sidebar, cx| {
            sidebar.close(cx);
            assert!(sidebar.prepared_sidebar.rows.is_empty());
            assert!(sidebar.prepared_sidebar.folders.is_empty());
            assert!(sidebar.prepared_sidebar.summaries.is_empty());
            assert_eq!(sidebar.visible_node_count, 0);
        });
    }
}
