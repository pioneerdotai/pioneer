use crate::{buttons::*, sidebar::*};
use gpui_kit::component::{
    StyledExt, WindowExt,
    dialog::DialogFooter,
    form::{field, v_form},
    input::{Input, InputState},
    v_flex,
};
use gpui_kit::{prelude::*, *};
use std::rc::Rc;

impl ThreadSidebarView {
    pub(crate) fn open_rename_thread_dialog(
        &mut self,
        thread_id: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !self.can_manage_thread_presentation(thread_id.as_str()) {
            return;
        }
        self.rename_thread_lookup.take();
        let Some(workspace) = self.active_workspace_id().map(str::to_owned) else {
            return;
        };
        let Some(authorization) = self.client.authorization_permissions_epoch() else {
            return;
        };
        let Some(input) = self.input.as_ref() else {
            return;
        };
        let snapshot = input.snapshot();
        if snapshot.workspace_id != workspace {
            return;
        }
        if let Some(thread) = snapshot.threads_by_id.get(&thread_id) {
            let initial_name = thread_display_title(thread);
            self.present_rename_thread_dialog(
                workspace,
                authorization,
                thread_id,
                initial_name,
                window,
                cx,
            );
        } else if snapshot.thread_sections.rows.contains_key(&thread_id) {
            let client = self.client.clone();
            let request_workspace = workspace.clone();
            let request_thread = thread_id.clone();
            let lookup = cx.background_spawn(async move {
                client.read_directory_thread(&request_workspace, &request_thread)
            });
            self.rename_thread_lookup = Some(cx.spawn_in(window, async move |view, cx| {
                let Ok(thread) = lookup.await else {
                    return;
                };
                let _ = view.update_in(cx, |view, window, cx| {
                    if view.active_workspace_id() == Some(workspace.as_str())
                        && view.client.authorization_permissions_epoch() == Some(authorization)
                        && view.can_manage_thread_presentation(&thread_id)
                    {
                        view.present_rename_thread_dialog(
                            workspace,
                            authorization,
                            thread_id,
                            thread_display_title(&thread),
                            window,
                            cx,
                        );
                    }
                });
            }));
        }
    }

    fn present_rename_thread_dialog(
        &mut self,
        workspace: String,
        authorization: (u64, u64),
        thread_id: String,
        initial_name: Option<String>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let initial_name =
            initial_name.unwrap_or_else(|| t!("sidebar.thread.untitled").to_string());
        let rename_input_state = cx.new(|cx| InputState::new(window, cx));
        rename_input_state.update(cx, |state, cx| {
            state.set_value(initial_name, window, cx);
        });
        let desktop_entity = cx.weak_entity();
        let save_rename: Rc<dyn Fn(&mut App) -> bool> = Rc::new({
            let desktop_entity = desktop_entity.clone();
            let thread_id = thread_id.clone();
            let rename_input_state = rename_input_state.clone();
            move |cx| {
                let new_name = rename_input_state.read(cx).value().trim().to_owned();
                if new_name.is_empty() {
                    return false;
                }
                desktop_entity
                    .update(cx, |view, cx| {
                        if view.active_workspace_id() != Some(workspace.as_str())
                            || view.client.authorization_permissions_epoch() != Some(authorization)
                            || !view.can_manage_thread_presentation(&thread_id)
                        {
                            return false;
                        }
                        view.rename_thread_from_sidebar(thread_id.clone(), new_name, cx);
                        cx.notify();
                        true
                    })
                    .unwrap_or(false)
            }
        });

        (self.rename_thread_dialog)(
            Rc::new(move |dialog, window, cx| {
                rename_input_state.update(cx, |state, cx| state.focus(window, cx));

                dialog
                    .gap_1()
                    .rounded_2xl()
                    .title(
                        div()
                            .text_base()
                            .font_semibold()
                            .child(t!("dialog.thread.rename.title").to_string()),
                    )
                    .on_ok({
                        let save_rename = save_rename.clone();
                        move |_, _, cx| save_rename(cx)
                    })
                    .footer(DialogFooter::new().children({
                        let save_rename = save_rename.clone();
                        vec![
                            default_outline_button("rename-thread-cancel")
                                .label(t!("buttons.cancel").to_string())
                                .outline()
                                .on_click(|_, window, cx| {
                                    window.close_dialog(cx);
                                })
                                .into_any_element(),
                            default_primary_button("rename-thread-save")
                                .label(t!("buttons.save").to_string())
                                .on_click({
                                    let save_rename = save_rename.clone();
                                    move |_, window, cx| {
                                        if save_rename(cx) {
                                            window.close_dialog(cx);
                                        }
                                    }
                                })
                                .into_any_element(),
                        ]
                    }))
                    .child(
                        v_flex()
                            .w_full()
                            .pb_5()
                            .gap_4()
                            .child(
                                div()
                                    .text_sm()
                                    .opacity(0.6)
                                    .child(t!("dialog.thread.rename.description").to_string()),
                            )
                            .child(
                                v_form().child(
                                    field()
                                        .label(t!("common.name").to_string())
                                        .child(Input::new(&rename_input_state).min_w_0()),
                                ),
                            ),
                    )
            }),
            window,
            cx,
        );
    }

    pub(super) fn open_rename_folder_dialog(
        &mut self,
        folder_id: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !self
            .principal_presentation_capabilities()
            .can_manage_workspace
        {
            return;
        }
        let Some(folder) = self.thread_folder(folder_id.as_str()).cloned() else {
            return;
        };
        let initial_name = folder.name;
        let rename_input_state = cx.new(|cx| InputState::new(window, cx));
        rename_input_state.update(cx, |state, cx| {
            state.set_value(initial_name.clone(), window, cx);
        });
        let desktop_entity = cx.weak_entity();
        let save_rename: Rc<dyn Fn(&mut App) -> bool> = Rc::new({
            let desktop_entity = desktop_entity.clone();
            let folder_id = folder_id.clone();
            let rename_input_state = rename_input_state.clone();
            move |cx| {
                let new_name = rename_input_state.read(cx).value().trim().to_owned();
                if new_name.is_empty() {
                    return false;
                }
                let _ = desktop_entity.update(cx, |view, cx| {
                    view.rename_folder_from_sidebar(folder_id.clone(), new_name.clone(), cx);
                    cx.notify();
                });
                true
            }
        });

        (self.rename_folder_dialog)(
            Rc::new(move |dialog, window, cx| {
                rename_input_state.update(cx, |state, cx| state.focus(window, cx));

                dialog
                    .gap_1()
                    .rounded_2xl()
                    .title(
                        div()
                            .text_base()
                            .font_semibold()
                            .child(t!("dialog.folder.rename.title").to_string()),
                    )
                    .on_ok({
                        let save_rename = save_rename.clone();
                        move |_, _, cx| save_rename(cx)
                    })
                    .footer(DialogFooter::new().children({
                        let save_rename = save_rename.clone();
                        vec![
                            default_outline_button("rename-folder-cancel")
                                .label(t!("buttons.cancel").to_string())
                                .outline()
                                .on_click(|_, window, cx| {
                                    window.close_dialog(cx);
                                })
                                .into_any_element(),
                            default_primary_button("rename-folder-save")
                                .label(t!("buttons.save").to_string())
                                .on_click({
                                    let save_rename = save_rename.clone();
                                    move |_, window, cx| {
                                        if save_rename(cx) {
                                            window.close_dialog(cx);
                                        }
                                    }
                                })
                                .into_any_element(),
                        ]
                    }))
                    .child(
                        v_flex()
                            .w_full()
                            .pb_5()
                            .gap_4()
                            .child(
                                div()
                                    .text_sm()
                                    .opacity(0.6)
                                    .child(t!("dialog.folder.rename.description").to_string()),
                            )
                            .child(
                                v_form().child(
                                    field()
                                        .label(t!("common.name").to_string())
                                        .child(Input::new(&rename_input_state).min_w_0()),
                                ),
                            ),
                    )
            }),
            window,
            cx,
        );
    }
}
