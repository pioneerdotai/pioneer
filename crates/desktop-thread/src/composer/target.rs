use super::ComposerView;
use gpui_kit::{
    component::{
        WindowExt,
        form::{field, v_form},
        v_flex,
    },
    prelude::*,
    *,
};
use pioneer_client::composer::{store::ComposerIntent, target::TargetAction};
use pioneer_desktop_foundation::{ChoicePopover, PickerOption};

impl ComposerView {
    pub(super) fn target_picker(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        let draft = self.composer_input.as_ref()?;
        let t = &draft.targets;
        if !draft.domain().selected_mode.uses_text_model()
            || !self.composer_picker_available()
            || (t.saved.is_none() && t.active_name.is_empty())
        {
            return None;
        }
        let name = t
            .saved
            .as_ref()
            .map(|s| s.gateway_name.clone())
            .unwrap_or_else(|| t.active_name.clone());
        Some(
            self.composer_picker_button("composer-gateway", name, None, false, 180., cx)
                .on_click(cx.listener(|view, _, window, cx| view.open_target(window, cx)))
                .into_any_element(),
        )
    }
    fn open_target(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.target_dialog.is_some() || !self.composer_picker_available() {
            return;
        }
        let Some(draft) = self.composer_input.as_ref() else {
            return;
        };
        let client = self.client.clone();
        let key = draft.thread_id().to_owned();
        let draft_id = draft.draft_id();
        let thread_id = key.clone();
        let send = move |action| {
            client.composer_intent(ComposerIntent::Target {
                thread_id: thread_id.clone(),
                draft_id,
                action,
            });
        };
        send(TargetAction::Open);
        let gateway = ChoicePopover::new("composer-target-gateway").with_keyboard(cx);
        let workspace = ChoicePopover::new("composer-target-workspace").with_keyboard(cx);
        let owner = cx.weak_entity();
        self.target_dialog = Some(window.open_dialog(cx, move |dialog, _, cx| {
            let Some(view) = owner.upgrade() else {
                return dialog;
            };
            let Some(input) = view
                .read(cx)
                .client
                .composer_snapshot(&key)
                .filter(|d| d.draft_id() == draft_id)
            else {
                return dialog;
            };
            let t = &input.targets;
            let mut machines = vec![PickerOption {
                label: t.active_name.clone(),
                detail: Some(t.active_address.clone()),
                online: Some(true),
                selected: t.gateway.is_none(),
                action: Some(TargetAction::Gateway { gateway_id: None }),
            }];
            machines.extend(t.gateways.iter().map(|g| PickerOption {
                label: g.machine.name.clone(),
                detail: Some(
                    if g.machine.name == t.active_name
                        || t.gateways.iter().any(|other| {
                            other.machine.id != g.machine.id && other.machine.name == g.machine.name
                        })
                    {
                        format!("{} · {}", g.machine.os, g.machine.id)
                    } else {
                        g.machine.os.clone()
                    },
                ),
                selected: Some(&g.machine.id) == t.gateway.as_ref(),
                online: Some(g.supported),
                action: g.supported.then(|| TargetAction::Gateway {
                    gateway_id: Some(g.machine.id.clone()),
                }),
            }));
            let name = machines
                .iter()
                .find(|g| g.selected)
                .map(|g| g.label.clone())
                .unwrap_or_else(|| t!("chat.composer.target.unavailable").to_string());
            let spaces = if t.gateway.is_none() {
                vec![PickerOption {
                    label: t.active_workspace.clone(),
                    detail: None,
                    online: None,
                    selected: true,
                    action: None,
                }]
            } else {
                t.spaces
                    .iter()
                    .map(|s| PickerOption {
                        label: s.name.clone(),
                        detail: None,
                        online: None,
                        selected: Some(&s.id) == t.workspace.as_ref(),
                        action: Some(TargetAction::Workspace {
                            publication_id: s.id.clone(),
                        }),
                    })
                    .collect()
            };
            let space = spaces
                .iter()
                .find(|s| s.selected)
                .map(|s| s.label.clone())
                .unwrap_or_else(|| t!("chat.composer.target.choose").to_string());
            let select_gateway = send.clone();
            let select_space = send.clone();
            let save = send.clone();
            let cancel = send.clone();
            let closed = owner.clone();
            let fields = v_form()
                .child(
                    field()
                        .label(t!("chat.composer.target.gateway").to_string())
                        .child(gateway.options(name, false, machines, move |action, _| {
                            select_gateway(action)
                        })),
                )
                .child(
                    field()
                        .label(t!("chat.composer.target.workspace").to_string())
                        .child(
                            workspace.options(space, t.loading, spaces, move |action, _| {
                                select_space(action)
                            }),
                        ),
                );
            crate::model_picker::composer_settings_dialog_enabled(
                dialog,
                t!("chat.composer.target.title").to_string(),
                t.can_save(),
                move |_| save(TargetAction::Save),
                move |cx| {
                    cancel(TargetAction::Cancel);
                    let _ = closed.update(cx, |view, cx| {
                        view.target_dialog = None;
                        cx.notify();
                    });
                },
            )
            .child(v_flex().w_full().pt_4().pb_5().child(fields).when(
                t.failed || (!t.loading && t.gateway.is_some() && t.spaces.is_empty()),
                |v| {
                    v.child(
                        div()
                            .text_sm()
                            .child(t!("chat.composer.target.unavailable").to_string()),
                    )
                },
            ))
        }));
    }
}
