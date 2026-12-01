use crate::{buttons::*, sidebar::*};
use gpui_kit::component::{
    Disableable, StyledExt, WindowExt,
    dialog::DialogFooter,
    form::{field, v_form},
    input::{Input, InputState},
    theme::ActiveTheme,
    v_flex,
};
use gpui_kit::{prelude::*, *};
use pioneer_client::workspaces::{MAX_RECENT_WINDOW_HOURS, WorkspaceRecentWindowUpdate};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

impl ThreadSidebarView {
    pub(crate) fn open_rename_workspace_dialog(
        &mut self,
        workspace_id: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !self
            .principal_presentation_capabilities()
            .can_manage_workspace
            || self.workspace_action_in_progress()
        {
            return;
        }

        let Some(workspace) = self.workspace_by_id(workspace_id.as_str()).cloned() else {
            return;
        };

        let name_input_state = cx.new(|cx| {
            InputState::new(window, cx).placeholder(t!("workspace.dialog.name_label").to_string())
        });
        name_input_state.update(cx, |state, cx| {
            state.set_value(workspace.name.clone(), window, cx);
        });
        let recent_input_state = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder(t!("workspace.dialog.recent_window_inherit").to_string())
        });
        let initial_recent = workspace
            .recent_window_hours
            .map(|hours| hours.to_string())
            .unwrap_or_default();
        recent_input_state.update(cx, |state, cx| {
            state.set_value(initial_recent.clone(), window, cx)
        });
        let desktop_entity = cx.weak_entity();
        let field_error: Rc<RefCell<Option<String>>> = Rc::new(RefCell::new(None));
        let initial_name = workspace.name.trim().to_owned();

        let rename_workspace: Rc<dyn Fn(&mut App) -> bool> = Rc::new({
            let desktop_entity = desktop_entity.clone();
            let name_input_state = name_input_state.clone();
            let field_error = field_error.clone();
            let recent_input_state = recent_input_state.clone();
            let initial_recent = initial_recent.clone();
            let workspace_id = workspace_id.clone();

            move |cx| {
                let name = name_input_state.read(cx).value().trim().to_owned();
                if name.is_empty() {
                    *field_error.borrow_mut() = Some(t!("workspace.dialog.empty_name").to_string());
                    return false;
                }

                let recent = recent_input_state.read(cx).value().trim().to_owned();
                let recent_window = if recent == initial_recent {
                    None
                } else if recent.is_empty() {
                    Some(WorkspaceRecentWindowUpdate::Inherit)
                } else if let Ok(hours) = recent.parse::<u16>()
                    && (1..=MAX_RECENT_WINDOW_HOURS).contains(&hours)
                {
                    Some(WorkspaceRecentWindowUpdate::Hours { hours })
                } else {
                    *field_error.borrow_mut() =
                        Some(t!("workspace.dialog.recent_window_invalid").to_string());
                    return false;
                };
                *field_error.borrow_mut() = None;
                let error = desktop_entity.update(cx, |view, cx| {
                    if view.rename_workspace_from_dialog(
                        workspace_id.clone(),
                        name.clone(),
                        recent_window,
                        cx,
                    ) {
                        None
                    } else {
                        view.workspaces_error()
                            .map(str::to_owned)
                            .or_else(|| Some(t!("workspace.error.rename_failed").to_string()))
                    }
                });
                if let Some(error) =
                    error.unwrap_or_else(|_| Some(t!("workspace.error.create_failed").to_string()))
                {
                    *field_error.borrow_mut() = Some(error);
                    return false;
                }
                true
            }
        });

        let focused = Cell::new(false);
        (self.rename_workspace_dialog)(
            Rc::new(move |dialog, window, cx| {
                if !focused.replace(true) {
                    name_input_state.update(cx, |state, cx| state.focus(window, cx));
                }
                let current_name = name_input_state.read(cx).value().trim().to_owned();
                let can_submit = !current_name.is_empty()
                    && (current_name != initial_name
                        || recent_input_state.read(cx).value().trim() != initial_recent);
                let field_error_message = field_error.borrow().clone();

                dialog
                    .w(px(384.))
                    .gap_1()
                    .rounded_2xl()
                    .close_button(true)
                    .overlay_closable(true)
                    .keyboard(true)
                    .title(
                        div()
                            .text_base()
                            .font_semibold()
                            .child(t!("workspace.dialog.rename_title").to_string()),
                    )
                    .on_ok({
                        let rename_workspace = rename_workspace.clone();
                        move |_, _, cx| rename_workspace(cx)
                    })
                    .footer(DialogFooter::new().children({
                        let rename_workspace = rename_workspace.clone();
                        vec![
                            default_outline_button("rename-workspace-cancel")
                                .label(t!("buttons.cancel").to_string())
                                .outline()
                                .on_click(|_, window, cx| {
                                    window.close_dialog(cx);
                                })
                                .into_any_element(),
                            default_primary_button("rename-workspace-save")
                                .label(t!("buttons.save").to_string())
                                .disabled(!can_submit)
                                .on_click({
                                    let rename_workspace = rename_workspace.clone();
                                    move |_, window, cx| {
                                        if rename_workspace(cx) {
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
                                    .line_height(relative(1.35))
                                    .child(t!("workspace.dialog.rename_description").to_string()),
                            )
                            .child(
                                v_form()
                                    .child(
                                        field()
                                            .label(t!("workspace.dialog.name_label").to_string())
                                            .child(Input::new(&name_input_state).min_w_0()),
                                    )
                                    .child(
                                        field()
                                            .label(
                                                t!("workspace.dialog.recent_window_hours")
                                                    .to_string(),
                                            )
                                            .child(Input::new(&recent_input_state).min_w_0()),
                                    )
                                    .when_some(field_error_message, |this, error| {
                                        this.child(
                                            field().label_indent(false).child(
                                                div()
                                                    .text_sm()
                                                    .text_color(cx.theme().danger)
                                                    .line_height(relative(1.3))
                                                    .whitespace_normal()
                                                    .child(error),
                                            ),
                                        )
                                    }),
                            ),
                    )
            }),
            window,
            cx,
        );
    }

    pub(crate) fn open_create_workspace_dialog(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !self
            .principal_presentation_capabilities()
            .can_create_workspace
            || self.workspace_action_in_progress()
        {
            return;
        }

        let name_input_state = cx.new(|cx| {
            InputState::new(window, cx).placeholder(t!("workspace.dialog.name_label").to_string())
        });
        let desktop_entity = cx.weak_entity();
        let field_error: Rc<RefCell<Option<String>>> = Rc::new(RefCell::new(None));

        let create_workspace: Rc<dyn Fn(&mut App) -> bool> = Rc::new({
            let desktop_entity = desktop_entity.clone();
            let name_input_state = name_input_state.clone();
            let field_error = field_error.clone();

            move |cx| {
                let name = name_input_state.read(cx).value().trim().to_owned();
                if name.is_empty() {
                    *field_error.borrow_mut() = Some(t!("workspace.dialog.empty_name").to_string());
                    return false;
                }

                *field_error.borrow_mut() = None;
                let error = desktop_entity.update(cx, |view, cx| {
                    if view.create_workspace_from_dialog(name.clone(), cx) {
                        None
                    } else {
                        view.workspaces_error()
                            .map(str::to_owned)
                            .or_else(|| Some(t!("workspace.error.create_failed").to_string()))
                    }
                });
                if let Some(error) =
                    error.unwrap_or_else(|_| Some(t!("workspace.error.create_failed").to_string()))
                {
                    *field_error.borrow_mut() = Some(error);
                    return false;
                }
                true
            }
        });

        (self.create_workspace_dialog)(
            Rc::new(move |dialog, window, cx| {
                name_input_state.update(cx, |state, cx| state.focus(window, cx));
                let current_name = name_input_state.read(cx).value().trim().to_owned();
                let can_submit = !current_name.is_empty();
                let field_error_message = field_error.borrow().clone();

                dialog
                    .w(px(384.))
                    .gap_1()
                    .rounded_2xl()
                    .close_button(true)
                    .overlay_closable(true)
                    .keyboard(true)
                    .title(
                        div()
                            .text_base()
                            .font_semibold()
                            .child(t!("workspace.dialog.create_title").to_string()),
                    )
                    .on_ok({
                        let create_workspace = create_workspace.clone();
                        move |_, _, cx| create_workspace(cx)
                    })
                    .footer(DialogFooter::new().children({
                        let create_workspace = create_workspace.clone();
                        vec![
                            default_outline_button("create-workspace-cancel")
                                .label(t!("buttons.cancel").to_string())
                                .outline()
                                .on_click(|_, window, cx| {
                                    window.close_dialog(cx);
                                })
                                .into_any_element(),
                            default_primary_button("create-workspace-save")
                                .label(t!("workspace.action.create").to_string())
                                .disabled(!can_submit)
                                .on_click({
                                    let create_workspace = create_workspace.clone();
                                    move |_, window, cx| {
                                        if create_workspace(cx) {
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
                                    .line_height(relative(1.35))
                                    .child(t!("workspace.dialog.create_description").to_string()),
                            )
                            .child(
                                v_form()
                                    .child(
                                        field()
                                            .label(t!("workspace.dialog.name_label").to_string())
                                            .child(Input::new(&name_input_state).min_w_0()),
                                    )
                                    .when_some(field_error_message, |this, error| {
                                        this.child(
                                            field().label_indent(false).child(
                                                div()
                                                    .text_sm()
                                                    .text_color(cx.theme().danger)
                                                    .line_height(relative(1.3))
                                                    .whitespace_normal()
                                                    .child(error),
                                            ),
                                        )
                                    }),
                            ),
                    )
            }),
            window,
            cx,
        );
    }
}
