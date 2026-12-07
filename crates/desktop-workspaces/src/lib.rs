//! Retained workspace navigation over scoped Client publications.
#[macro_use]
extern crate rust_i18n;
rust_i18n::i18n!("locales", fallback = "en");
mod binding;
mod buttons;
mod catalog_dialogs;
mod catalog_view;
mod dialogs;
mod drag_preview;
mod sidebar;
mod tree_view;
use gpui_kit::component::dialog::Dialog;
use gpui_kit::{prelude::*, *};
use pioneer_client::{agents_doc::scope::AgentsDocEditorScope, core::ClientCore};
use pioneer_desktop_foundation::ClientBindingRegistrar;
use std::{
    collections::{HashMap, HashSet},
    rc::Rc,
    sync::Arc,
};
type LoadCollapsedSections = Rc<dyn Fn(&str, &mut App) -> HashSet<String>>;
type SaveSectionCollapse = Rc<dyn Fn(&str, &str, bool, &mut App)>;

type DialogBuilder = Rc<dyn Fn(Dialog, &mut Window, &mut App) -> Dialog>;
type DialogPresenter = Rc<dyn Fn(DialogBuilder, &mut Window, &mut App)>;

#[derive(Clone)]
pub enum WorkspaceNavigationEvent {
    OpenThread {
        thread_id: Option<String>,
    },
    OpenThreadInWindow {
        workspace_id: String,
        thread_id: String,
    },
    OpenAgentsDocument {
        scope: AgentsDocEditorScope,
    },
}
pub struct WorkspaceNavigationConfig {
    independent_selection: bool,
    client: Arc<ClientCore>,
    registrar: Arc<dyn ClientBindingRegistrar>,
    load_expansion: Rc<dyn Fn(&str, &mut App) -> HashMap<String, bool>>,
    save_expansion: Rc<dyn Fn(&str, &str, bool, &mut App)>,
    load_collapsed_sections: LoadCollapsedSections,
    save_section_collapse: SaveSectionCollapse,
    rename_thread_dialog: DialogPresenter,
    rename_folder_dialog: DialogPresenter,
    rename_workspace_dialog: DialogPresenter,
    create_workspace_dialog: DialogPresenter,
}
impl WorkspaceNavigationConfig {
    pub fn new(
        client: Arc<ClientCore>,
        registrar: Arc<dyn ClientBindingRegistrar>,
        load_expansion: impl Fn(&str, &mut App) -> HashMap<String, bool> + 'static,
        save_expansion: impl Fn(&str, &str, bool, &mut App) + 'static,
        rename_thread_dialog: impl Fn(DialogBuilder, &mut Window, &mut App) + 'static,
        rename_folder_dialog: impl Fn(DialogBuilder, &mut Window, &mut App) + 'static,
        rename_workspace_dialog: impl Fn(DialogBuilder, &mut Window, &mut App) + 'static,
        create_workspace_dialog: impl Fn(DialogBuilder, &mut Window, &mut App) + 'static,
    ) -> Self {
        Self {
            independent_selection: false,
            client,
            registrar,
            load_expansion: Rc::new(load_expansion),
            save_expansion: Rc::new(save_expansion),
            load_collapsed_sections: Rc::new(|_, _| HashSet::new()),
            save_section_collapse: Rc::new(|_, _, _, _| {}),
            rename_thread_dialog: Rc::new(rename_thread_dialog),
            rename_folder_dialog: Rc::new(rename_folder_dialog),
            rename_workspace_dialog: Rc::new(rename_workspace_dialog),
            create_workspace_dialog: Rc::new(create_workspace_dialog),
        }
    }
    pub fn with_section_collapse_persistence(
        mut self,
        load: impl Fn(&str, &mut App) -> HashSet<String> + 'static,
        save: impl Fn(&str, &str, bool, &mut App) + 'static,
    ) -> Self {
        self.load_collapsed_sections = Rc::new(load);
        self.save_section_collapse = Rc::new(save);
        self
    }

    pub fn with_independent_selection(mut self) -> Self {
        self.independent_selection = true;
        self
    }
}
pub struct WorkspaceNavigationView {
    sidebar: Entity<sidebar::ThreadSidebarView>,
    _events: Subscription,
}
impl EventEmitter<WorkspaceNavigationEvent> for WorkspaceNavigationView {}
impl WorkspaceNavigationView {
    pub fn new(config: WorkspaceNavigationConfig, cx: &mut Context<Self>) -> Self {
        let sidebar = cx.new(|cx| sidebar::ThreadSidebarView::new(config, cx));
        let events = cx.subscribe(&sidebar, |_, _, event: &WorkspaceNavigationEvent, cx| {
            cx.emit(event.clone())
        });
        Self {
            sidebar,
            _events: events,
        }
    }
    pub fn set_thread_selection(
        &mut self,
        thread_id: Option<String>,
        draft: Option<String>,
        document: Option<AgentsDocEditorScope>,
        cx: &mut Context<Self>,
    ) {
        self.sidebar.update(cx, |sidebar, cx| {
            sidebar.set_thread_selection(thread_id, draft, document, cx)
        });
    }

    pub fn close(&mut self, cx: &mut Context<Self>) {
        self.sidebar.update(cx, |view, cx| view.close(cx));
    }
}
impl Render for WorkspaceNavigationView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .size_full()
            .key_context("WorkspaceNavigation")
            .on_action(cx.listener(|view, _: &NewThread, window, cx| {
                view.sidebar.update(cx, |sidebar, cx| {
                    sidebar.open_or_create_new_thread_from_sidebar(window, cx)
                })
            }))
            .on_action(cx.listener(|view, action: &RenameThread, window, cx| {
                view.rename_thread(action, window, cx)
            }))
            .on_action(cx.listener(|view, action: &SelectThread, window, cx| {
                view.sidebar.update(cx, |sidebar, cx| {
                    sidebar.open_thread_from_sidebar(action.thread_id.clone(), window, cx)
                })
            }))
            .on_action(cx.listener(|view, action: &SelectWorkspace, _, cx| {
                view.sidebar.update(cx, |sidebar, cx| {
                    sidebar.switch_workspace_from_popover(action.workspace_id.clone(), cx)
                })
            }))
            .on_action(cx.listener(|view, action: &DeleteThread, _, cx| {
                view.sidebar.update(cx, |sidebar, cx| {
                    sidebar.delete_thread(&action.thread_id, cx)
                })
            }))
            .on_action(cx.listener(|view, action: &MoveThread, _, cx| {
                view.sidebar.update(cx, |sidebar, cx| {
                    sidebar.move_thread(&action.thread_id, action.folder_id.clone(), cx)
                })
            }))
            .child(self.sidebar.clone())
    }
}

#[derive(Clone, Debug, PartialEq, gpui_kit::Action, serde::Deserialize)]
#[action(no_json)]
pub struct RenameThread {
    pub thread_id: String,
}
impl WorkspaceNavigationView {
    pub fn rename_thread(
        &mut self,
        action: &RenameThread,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.sidebar.update(cx, |sidebar, cx| {
            sidebar.open_rename_thread_dialog(action.thread_id.clone(), window, cx)
        });
    }
}

actions!(workspace_navigation, [NewThread]);
#[derive(Clone, Debug, PartialEq, gpui_kit::Action, serde::Deserialize)]
#[action(no_json)]
pub struct SelectThread {
    pub thread_id: String,
}
#[derive(Clone, Debug, PartialEq, gpui_kit::Action, serde::Deserialize)]
#[action(no_json)]
pub struct SelectWorkspace {
    pub workspace_id: String,
}
#[derive(Clone, Debug, PartialEq, gpui_kit::Action, serde::Deserialize)]
#[action(no_json)]
pub struct DeleteThread {
    pub thread_id: String,
}
#[derive(Clone, Debug, PartialEq, gpui_kit::Action, serde::Deserialize)]
#[action(no_json)]
pub struct MoveThread {
    pub thread_id: String,
    pub folder_id: Option<String>,
}

#[cfg(test)]
mod context_tests;
