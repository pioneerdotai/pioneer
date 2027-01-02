use crate::assets::PioneerIconName;
use crate::composer::ComposerAttachmentUploadState;
use crate::composer::ComposerCapability;
use crate::composer::ComposerCapabilityKind;
use crate::composer::ComposerView;
use crate::composer::voice::DesktopVoiceEntryAvailability;
use crate::media_file::MediaPreview;
use crate::member_picker::MemberPicker;
use crate::member_picker::member_picker_items;
use gpui_kit::component::IconName;
use gpui_kit::component::button::*;
use gpui_kit::component::input::Textarea;
use gpui_kit::component::menu::DropdownMenu;
use gpui_kit::component::menu::PopupMenuItem;
use gpui_kit::component::theme::ActiveTheme;
use gpui_kit::component::*;
use gpui_kit::prelude::*;
use gpui_kit::*;
use pioneer_client::composer::app_context::AppContextState;
use pioneer_client::composer::skill_selection::ComposerSkillChip;
use pioneer_client::composer::skill_selection::ComposerSkillChipKind;
use pioneer_client::composer::skill_selection::ComposerSkillSelection;
use pioneer_client::composer::skill_selection::project_composer_skill_chips;
use pioneer_client::composer::state_machine::ComposerDomainAction;
use pioneer_client::composer::state_machine::ComposerMentionCandidate;
use pioneer_client::state::snapshot::ActiveThreadSnapshot;
const COMPOSER_ATTACHMENT_TEXT_FADE_WIDTH: Pixels = px(24.);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DesktopComposerPrimaryAction {
    Send,
    Stop,
    VoiceReady,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DesktopComposerPrimaryActionState {
    action: DesktopComposerPrimaryAction,
    disabled: bool,
    loading: bool,
}

#[derive(Clone, Copy, Debug)]
struct DesktopComposerPrimaryActionInput {
    voice_hold_ui_active: bool,
    has_in_flight_turn: bool,
    message_mode: bool,
    composer_text_empty: bool,
    voice_entry_availability: DesktopVoiceEntryAvailability,
    can_send: bool,
    can_stop: bool,
    is_cancelling: bool,
    upload_in_progress: bool,
    voice_send_processing: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DesktopComposerActiveTurnState {
    has_in_flight_turn: bool,
    is_cancelling: bool,
    can_stop: bool,
}

fn desktop_composer_active_turn_state(
    active_thread: &ActiveThreadSnapshot,
    gateway_connected: bool,
) -> DesktopComposerActiveTurnState {
    DesktopComposerActiveTurnState {
        has_in_flight_turn: active_thread.has_in_flight_turn(),
        is_cancelling: active_thread.is_cancelling_turn(),
        can_stop: active_thread.can_request_turn_cancel(gateway_connected),
    }
}

fn resolve_desktop_composer_primary_action(
    input: DesktopComposerPrimaryActionInput,
) -> DesktopComposerPrimaryActionState {
    let action = if input.voice_hold_ui_active {
        DesktopComposerPrimaryAction::VoiceReady
    } else if input.has_in_flight_turn && !input.message_mode {
        DesktopComposerPrimaryAction::Stop
    } else if input.composer_text_empty
        && input.voice_entry_availability == DesktopVoiceEntryAvailability::Ready
    {
        DesktopComposerPrimaryAction::VoiceReady
    } else {
        DesktopComposerPrimaryAction::Send
    };
    let disabled = match action {
        DesktopComposerPrimaryAction::VoiceReady => false,
        DesktopComposerPrimaryAction::Stop => !input.can_stop,
        DesktopComposerPrimaryAction::Send => !input.voice_send_processing && !input.can_send,
    };
    let loading = input.upload_in_progress
        || (action == DesktopComposerPrimaryAction::Stop
            && input.has_in_flight_turn
            && input.is_cancelling)
        || input.voice_send_processing;

    DesktopComposerPrimaryActionState {
        action,
        disabled,
        loading,
    }
}

impl ComposerView {
    pub(crate) fn render_composer(&mut self, cx: &mut Context<Self>) -> AnyElement {
        pioneer_client::timeline::diagnostics::record_qualification_diagnostic!(record_render(
            pioneer_client::timeline::diagnostics::RenderRegion::Composer
        ));
        let composer_state = self.composer_state.clone();
        let attachments = self.composer_domain().attachments.clone();
        let capabilities = self.effective_composer_capabilities();
        let skill_chips = self.composer_skill_chips();
        let policy = self.composer_domain().mode_policy();
        let execution_target = self.target_picker(cx);
        let speech_voice = self.speech_voice_picker(cx);
        let app_context = self.app_context_state();
        let workflow_reply = self.composer_domain().workflow_answer().is_some();
        let unsupported_image_input = !workflow_reply
            && self.composer_domain().has_unsupported_attachments()
            || (policy.mode.is_media() && app_context.attachment().is_some());
        let ask_unavailable = !workflow_reply && self.ask_runtime_unavailable();
        let remote = self
            .composer_input
            .as_ref()
            .filter(|d| policy.uses_model && !workflow_reply && d.targets.saved.is_some());
        let remote_selected = remote.is_some();
        let model_wait = self.composer_input.as_ref().and_then(|draft| {
            use pioneer_client::composer::catalog::ComposerCatalogRequestState as Runtime;
            use pioneer_client::composer::model_display::ComposerModelDisplayRequestState as Model;
            if workflow_reply || !policy.uses_model {
                return None;
            }
            if remote.is_some() {
                return (draft.targets.loading || draft.targets.failed)
                    .then_some(draft.targets.failed);
            }
            if draft.model_display_is_optional() {
                return None;
            }
            draft.domain().selected_model.as_ref()?;
            draft.domain().selected_provider.as_ref()?;
            let runtime = draft.runtime_selection().filter(|r| {
                !draft.selected_provider_ready()
                    && r.selected_provider == draft.domain().selected_provider
            });
            if matches!(
                draft.selected_model_request(),
                Some(Model::Failed { .. } | Model::Cancelled)
            ) || runtime.is_some_and(|r| {
                matches!(r.request.state, Runtime::Failed { .. } | Runtime::Cancelled)
            }) {
                return Some(true);
            }
            (draft.selected_model_request() != Some(&Model::Ready)
                || runtime
                    .is_some_and(|r| matches!(r.request.state, Runtime::Idle | Runtime::Loading)))
            .then_some(false)
        });
        let destination_error = remote
            .filter(|d| !d.targets.loading && !d.targets.failed)
            .and_then(|draft| {
                let domain = draft.domain();
                if draft.targets.saved.as_ref()?.destination.is_none() {
                    Some(t!("chat.composer.target.model").to_string())
                } else if !domain.attachments.is_empty()
                    || !domain.selected_mentions.is_empty()
                    || domain.has_workflow_target()
                    || app_context.attachment().is_some()
                {
                    Some(t!("chat.composer.target.plain").to_string())
                } else if !draft.targets.ready(domain) {
                    Some(t!("chat.composer.target.unavailable").to_string())
                } else {
                    None
                }
            });
        let composer_error = self
            .composer_edit_target()
            .and_then(|target| {
                target.failed.then(|| {
                    if target.conflicted {
                        t!("timeline.message.edit_conflict").to_string()
                    } else {
                        t!("timeline.message.edit_failed").to_string()
                    }
                })
            })
            .or_else(|| destination_error)
            .or_else(|| {
                ask_unavailable.then(|| t!("chat.composer.ask_runtime_unavailable").to_string())
            })
            .or_else(|| {
                unsupported_image_input.then(|| {
                    if !policy.allows_attachments {
                        t!("chat.composer.speech_text_only").to_string()
                    } else {
                        t!("chat.composer.image_files_only").to_string()
                    }
                })
            })
            .or_else(|| self.composer_upload_error.clone());
        let microphone_error = self.desktop_microphone_error_message(cx);
        let editing_message = self.composer_edit_target().is_some();
        let message_mode = !self.composer_domain().mode_policy().uses_model;
        let active_thread_snapshot = self.active_thread_snapshot();
        let gateway_connected =
            self.connection_state == crate::composer::GatewayConnectionState::Connected;
        // A TaskRun thread is a normal foreground conversation. Its active turn must remain
        // visible here so the Composer exposes Stop instead of a disabled Send action.
        let active_turn_state =
            desktop_composer_active_turn_state(&active_thread_snapshot, gateway_connected);
        let is_cancelling = active_turn_state.is_cancelling;
        let can_stop =
            active_turn_state.can_stop && self.can_cancel_active_thread_agent_presentation();
        let has_in_flight_turn = active_turn_state.has_in_flight_turn;
        let composer_text = composer_state.read(cx).value().trim().to_owned();
        let show_app_context = self.composer_domain().workflow_answer().is_none()
            && !editing_message
            && app_context.attachment().is_some();
        let can_send = if let Some(target) = self.composer_edit_target() {
            gateway_connected
                && !self.message_mutation_pending()
                && !target.conflicted
                && (!composer_text.is_empty() || !target.artifacts.is_empty())
        } else {
            self.can_submit_message(cx)
        };
        let has_steer_target = remote.is_none()
            && policy.allows_steering
            && has_in_flight_turn
            && self.client.composer_steer_target(&self.thread_id).is_some();
        let can_steer_turn = !show_app_context
            && has_steer_target
            && gateway_connected
            && active_thread_snapshot
                .thread_id
                .as_deref()
                .is_some_and(|thread_id| {
                    self.thread_presentation_capabilities(thread_id)
                        .is_some_and(|capabilities| capabilities.can_steer_agent_execution)
                })
            && !is_cancelling
            && !self.composer_upload_in_progress()
            && attachments.is_empty()
            && capabilities.is_empty()
            && self.composer_domain().skill_selections.is_empty()
            && !composer_text.is_empty();
        let desktop_voice_context_locked = self.desktop_voice_context_locked();
        let desktop_voice_hold_ui_active = self.voice.read(cx).desktop_voice_hold_ui_active();
        let desktop_voice_send_processing = self.voice.read(cx).desktop_voice_send_processing();
        let voice_entry_availability = if self.composer_domain().has_workflow_target()
            || !policy.allows_attachments
            || unsupported_image_input
            || (policy.mode.is_media() && !attachments.is_empty())
            || ask_unavailable
            || show_app_context
            || editing_message
            || (has_in_flight_turn && !message_mode)
        {
            DesktopVoiceEntryAvailability::Hidden
        } else {
            self.voice.read(cx).desktop_voice_entry_availability()
        };
        let composer_busy = self.composer_upload_in_progress() || self.message_mutation_pending();
        let coordinator = self.client.thread_coordinator_snapshot(&self.thread_id);
        let input_enabled = !desktop_voice_context_locked
            && !composer_busy
            // A local draft can be edited before bootstrap creates a thread.
            // Submission still requires the corresponding workspace or thread grant.
            && (self.composer_scoped_write_allowed()
                || (coordinator.is_none()
                    && self.client.thread_start_snapshot().pending_thread_id.as_deref()
                        == Some(self.thread_id.as_str())))
            && self
                .composer_input
                .as_ref()
                .is_some_and(|input| self.composer_editor_draft == Some(input.draft_id()))
            && !coordinator.is_some_and(|coordinator| {
                    coordinator.thread().is_some_and(|thread| {
                        thread.status == pioneer_client::threads::scope::ThreadStatus::Closed
                    })
                });
        if !desktop_voice_hold_ui_active && input_enabled {
            self.client
                .observe_opening_render(&self.thread_id, None, None);
        }
        let composer_primary_action =
            resolve_desktop_composer_primary_action(DesktopComposerPrimaryActionInput {
                voice_hold_ui_active: desktop_voice_hold_ui_active,
                has_in_flight_turn,
                message_mode,
                composer_text_empty: composer_text.is_empty(),
                voice_entry_availability,
                can_send,
                can_stop,
                is_cancelling,
                upload_in_progress: composer_busy,
                voice_send_processing: desktop_voice_send_processing,
            });
        let composer_action_loading = composer_primary_action.loading;
        let composer_action_disabled = composer_primary_action.disabled;
        let composer_primary_action = composer_primary_action.action;

        let composer_action_is_stop = composer_primary_action == DesktopComposerPrimaryAction::Stop;
        let composer_action_id = if composer_action_is_stop {
            "stop-turn"
        } else {
            "send-message"
        };
        let mention_picker = if message_mode && self.composer_domain().workflow_answer().is_none() {
            self.render_composer_mention_picker()
        } else {
            None
        };

        h_flex()
            .debug_selector(|| "thread-composer".into())
            .w_full()
            .flex_none()
            .justify_center()
            .pb_4()
            .child(
                v_flex()
                    .w_full()
                    .flex_none()
                    .max_w(px(800.))
                    .px_6()
                    .items_end()
                    .child(self.render_composer_mode_selector(cx))
                    .child(
                        v_flex()
                            .w_full()
                            .flex_none()
                            .border_1()
                            .border_color(cx.theme().border)
                            .rounded_2xl()
                            .shadow_xs()
                            .on_mouse_move(cx.listener(|view, event: &MouseMoveEvent, _, cx| {
                                view.voice.update(cx, |voice, cx| voice.update_desktop_voice_hold_pointer(event.position, cx));
                            }))
                            .on_mouse_up(
                                MouseButton::Left,
                                cx.listener(|view, event: &MouseUpEvent, _, cx| {
                                    view.voice.update(cx, |voice, cx| voice.release_desktop_voice_hold_at(event.position, cx));
                                }),
                            )
                            .on_mouse_up_out(
                                MouseButton::Left,
                                cx.listener(|view, event: &MouseUpEvent, _, cx| {
                                    view.voice.update(cx, |voice, cx| voice.release_desktop_voice_hold_at(event.position, cx));
                                }),
                            )
                            .child(
                                v_flex()
                                    .bg(cx.theme().background)
                                    .rounded_t_2xl()
                                    .when(
                                        !attachments.is_empty()
                                            || !capabilities.is_empty()
                                            || !skill_chips.is_empty()
                                            || show_app_context,
                                        |this| this.child(self.render_composer_chip_badges(
                                            show_app_context.then_some(&app_context), cx,
                                        )),
                                    )
                                    .when(matches!(app_context, AppContextState::Unconfirmed(..)) && show_app_context, |this| {
                                        this.child(div().mx_2().mt_1().text_xs()
                                            .text_color(cx.theme().muted_foreground)
                                            .child(t!("chat.composer.app_context_unconfirmed").to_string()))
                                    })
                                    .when_some(model_wait, |this, failed| {
                                        this.child(h_flex().mx_2().mt_1().gap_2().text_xs()
                                            .text_color(cx.theme().muted_foreground)
                                            .child(if failed && remote_selected {
                                                t!("chat.composer.target.unavailable").to_string()
                                            } else if failed {
                                                t!("chat.composer.model.load_error", error = t!("chat.composer.model.model_label").to_string()).to_string()
                                            } else {
                                                t!("chat.composer.model.loading_models").to_string()
                                            })
                                            .when(failed, |row| row.child(
                                                Button::new("retry-selected-model").small().ghost()
                                                    .label(t!("approval.retry").to_string())
                                                    .on_click(cx.listener(|view, _, _, _| {
                                                        use pioneer_client::composer::store::ComposerIntent;
                                                        let Some(input) = &view.composer_input else { return };
                                                        let draft_id = input.draft_id();
                                                        if input.targets.saved.is_some() {
                                                            view.client.composer_intent(ComposerIntent::Target {
                                                                thread_id: view.composer_key.clone(), draft_id,
                                                                action: pioneer_client::composer::target::TargetAction::Refresh,
                                                            });
                                                            return;
                                                        }
                                                        if !input.selected_provider_ready() {
                                                            view.client.composer_intent(ComposerIntent::RetryRuntimeSelection {
                                                                thread_id: view.composer_key.clone(), draft_id,
                                                            });
                                                        }
                                                        view.client.composer_intent(ComposerIntent::RetryModelDisplay {
                                                            thread_id: view.composer_key.clone(), draft_id,
                                                        });
                                                    }))
                                            )))
                                    })
                                    .when_some(composer_error, |this, error| {
                                        this.child(
                                            h_flex()
                                                .mx_2()
                                                .mb_2()
                                                .gap_2()
                                                .items_start()
                                                .rounded_md()
                                                .border_1()
                                                .border_color(cx.theme().danger.opacity(0.25))
                                                .bg(cx.theme().danger.opacity(0.08))
                                                .px_2()
                                                .py_1p5()
                                                .child(
                                                    Icon::new(IconName::TriangleAlert)
                                                        .size_3()
                                                        .text_color(cx.theme().danger),
                                                )
                                                .child(
                                                    div()
                                                        .text_xs()
                                                        .line_height(relative(1.25))
                                                        .text_color(cx.theme().danger)
                                                        .child(error),
                                                ),
                                        )
                                    })
                                    .when_some(microphone_error, |this, error| {
                                        this.child(
                                            h_flex()
                                                .mx_2()
                                                .mb_2()
                                                .gap_2()
                                                .items_start()
                                                .rounded_md()
                                                .border_1()
                                                .border_color(cx.theme().danger.opacity(0.25))
                                                .bg(cx.theme().danger.opacity(0.08))
                                                .px_2()
                                                .py_1p5()
                                                .child(
                                                    Icon::new(IconName::TriangleAlert)
                                                        .size_3()
                                                        .text_color(cx.theme().danger),
                                                )
                                                .child(
                                                    div()
                                                        .text_xs()
                                                        .line_height(relative(1.25))
                                                        .text_color(cx.theme().danger)
                                                        .child(error),
                                                ),
                                        )
                                    })
                                    .child(if desktop_voice_hold_ui_active {
                                        self.voice.update(cx, |voice, cx| voice.render_desktop_voice_hold_prompt(cx))
                                    } else {
                                        Textarea::new(&composer_state)
                                            .appearance(false)
                                            .disabled(!input_enabled)
                                            .into_any_element()
                                    }),
                            )
                            .child(
                                h_flex()
                                    .px_2()
                                    .pb_2()
                                    .justify_between()
                                    .items_center()
                                    .bg(cx.theme().background)
                                    .rounded_b_2xl()
                                    .child(
                                        h_flex()
                                            .items_center()
                                            .gap_2()
                                            .when(policy.allows_attachments, |this| this.child(self.render_composer_add_menu(cx)))
                                            .when_some(execution_target, |this, picker| this.child(picker))
                                            .when_some(mention_picker, |this, picker| {
                                                this.child(picker)
                                            })
                                            .when(policy.shows_permissions, |this| {
                                                this.child(self.render_composer_permission_selector(cx))
                                            })
                                            .when(!message_mode, |this| {
                                                this.child(self.render_composer_model_selector(cx))
                                            })
                                            .when_some(speech_voice, |this, voice| this.child(voice)),
                                    )
                                    .child(
                                        h_flex()
                                            .items_center()
                                            .gap_2()
                                            .when(message_mode && has_in_flight_turn, |this| {
                                                this.child(
                                                    Button::new("stop-turn-while-messaging")
                                                        .small()
                                                        .ghost()
                                                        .rounded_full()
                                                        .icon(PioneerIconName::Square)
                                                        .tooltip(
                                                            t!("chat.composer.stop_reason")
                                                                .to_string(),
                                                        )
                                                        .disabled(!can_stop)
                                                        .loading(crate::qualification_diagnostics::observed_loading!(
                                                            pioneer_client::timeline::diagnostics::AnimationSourceId::ComposerCancelTurnButton,
                                                            is_cancelling,
                                                        ))
                                                        .on_click(cx.listener(
                                                            |view, _, window, cx| {
                                                                view.stop_active_turn(window, cx);
                                                            },
                                                        )),
                                                )
                                            })
                                            .when(has_steer_target, |this| {
                                                this.child(
                                                    Button::new("steer-running-cli-runtime-turn")
                                                        .small()
                                                        .ghost()
                                                        .rounded_full()
                                                        .icon(IconName::ArrowUp)
                                                        .tooltip(
                                                            t!("chat.composer.steer_cli_runtime")
                                                                .to_string(),
                                                        )
                                                        .disabled(!can_steer_turn)
                                                        .on_click(cx.listener(
                                                            move |view, _, window, cx| {
                                                                view.steer_active_cli_runtime_turn(
                                                                    window, cx,
                                                                );
                                                            },
                                                        )),
                                                )
                                            })
                                            .child(match composer_primary_action {
                                                DesktopComposerPrimaryAction::VoiceReady => {
                                                    self.voice.clone().into_any_element()
                                                }
                                                DesktopComposerPrimaryAction::Send
                                                | DesktopComposerPrimaryAction::Stop => {
                                                    Button::new(composer_action_id)
                                                        .primary()
                                                        .rounded_full()
                                                        .disabled(composer_action_disabled)
                                                        .loading(crate::qualification_diagnostics::observed_loading!(
                                                            pioneer_client::timeline::diagnostics::AnimationSourceId::ComposerPrimaryActionButton,
                                                            composer_action_loading,
                                                        ))
                                                        .when(composer_action_is_stop, |this| {
                                                            this.icon(PioneerIconName::Square)
                                                        })
                                                        .when(!composer_action_is_stop, |this| {
                                                            this.icon(IconName::ArrowUp)
                                                        })
                                                        .on_click(cx.listener(
                                                            move |view, _, window, cx| {
                                                                if composer_action_is_stop {
                                                                    view.stop_active_turn(
                                                                        window, cx,
                                                                    );
                                                                } else {
                                                                    if view
                                                                        .composer_edit_target()
                                                                        .is_some()
                                                                    {
                                                                        view.submit_composer_message_edit(
                                                                            window, cx,
                                                                        );
                                                                    } else {
                                                                        view.submit_composer_message(
                                                                            window, cx,
                                                                        );
                                                                    }
                                                                }
                                                            },
                                                        ))
                                                        .into_any_element()
                                                }
                                            }),
                                    ),
                            ),
                    ),
            )
            .into_any_element()
    }

    pub(super) fn synchronize_mention_items(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> bool {
        let candidates = self
            .thread_member_input
            .as_ref()
            .map(|p| p.mention_candidates.clone())
            .unwrap_or_default();
        // Updating the Combobox items on every render resets SearchableVec's
        // current query and makes typing appear to have no effect. Keep the
        // source candidates in the view and replace the items only when the
        // workspace member list actually changes.
        if self.composer_mention_items != candidates {
            self.composer_mention_items = candidates.clone();

            let screen = self.screen.upgrade();
            let select_items = member_picker_items(candidates, |principal_id| {
                screen.as_ref().and_then(|screen| {
                    screen
                        .read(cx)
                        .member_avatar_state
                        .presentation(principal_id)
                        .and_then(|avatar| avatar.cached_image_path.clone())
                })
            });
            self.composer_mention_select.update(cx, |state, cx| {
                state.set_items(select_items, window, cx);
            });
            return true;
        }
        false
    }

    fn render_composer_mention_picker(&mut self) -> Option<AnyElement> {
        if self.client.is_pioneer_thread(&self.thread_id) {
            return None;
        }
        let trigger = if self.composer_upload_in_progress() {
            div()
                .id("composer-mention-picker")
                .size_6()
                .ml_0p5()
                .flex()
                .items_center()
                .justify_center()
                .opacity(0.35)
                .child(Icon::new(PioneerIconName::AtSign).size_3p5())
                .into_any_element()
        } else {
            let client = self.client.clone();
            let thread_id = self.thread_id.clone();
            div()
                .on_mouse_down(MouseButton::Left, move |_, _, _| {
                    use pioneer_client::threads::members::{
                        ThreadMemberIntent, ThreadMemberRequestState,
                    };
                    let retry = client.thread_member_snapshot(&thread_id).is_some_and(|p| {
                        matches!(p.request, ThreadMemberRequestState::Failed { .. })
                    });
                    client.thread_member_intent(if retry {
                        ThreadMemberIntent::Retry {
                            thread_id: thread_id.clone(),
                        }
                    } else {
                        ThreadMemberIntent::Observe {
                            thread_id: thread_id.clone(),
                        }
                    });
                })
                .child(
                    MemberPicker::new(
                        "composer-mention-picker",
                        "composer-mention-trigger-button",
                        &self.composer_mention_select,
                        Icon::new(PioneerIconName::AtSign).size_3p5().opacity(0.6),
                    )
                    .inset_trigger(),
                )
                .into_any_element()
        };

        Some(trigger)
    }

    pub(crate) fn insert_composer_mention(
        &mut self,
        candidate: ComposerMentionCandidate,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.composer_domain_intent(ComposerDomainAction::SelectMention { candidate });
        if let Some(input) = &self.composer_input {
            let text = input.draft().text.clone();
            self.composer_state.update(cx, move |state, cx| {
                if state.value().as_str() != text {
                    state.set_value(text, window, cx);
                }
                state.focus(window, cx);
            });
        }
        cx.notify();
    }

    fn render_composer_add_menu(&self, cx: &mut Context<Self>) -> AnyElement {
        let message_mode = !self.composer_domain().mode_policy().uses_model;
        let scoped_action_allowed = if message_mode {
            self.can_write_active_thread_presentation()
        } else {
            self.can_start_active_thread_agent_presentation()
        };
        let desktop_entity = cx.entity().clone();
        let capabilities = self.principal_presentation_capabilities();
        let can_start_agent = self
            .composer_input
            .as_ref()
            .is_some_and(|d| d.targets.resources_supported())
            && self.composer_domain().mode_policy().allows_tools
            && self.can_start_active_thread_agent_presentation();
        let can_use_skills = capabilities.can_use_skills && can_start_agent;
        let can_use_mcp = capabilities.can_use_mcp && can_start_agent;
        let can_attach = self.active_artifact_presentation_policy().can_attach;
        let disabled = self.composer_upload_in_progress()
            || self.message_mutation_pending()
            || self.composer_edit_target().is_some()
            || self.desktop_voice_context_locked()
            || !scoped_action_allowed
            || !(can_attach || can_use_skills || can_use_mcp);
        Button::new("composer-add-attachment")
            .small()
            .ghost()
            .compact()
            .child(Icon::new(IconName::Plus).size_5().opacity(0.6))
            .disabled(disabled)
            .dropdown_menu_with_anchor(Anchor::BottomLeft, move |menu, _, _| {
                let menu = menu.min_w(px(196.));
                let menu = if can_attach {
                    menu.item(Self::composer_add_menu_item(
                        t!("chat.composer.add_menu.files").to_string().into(),
                        PioneerIconName::Paperclip,
                        {
                            let desktop_entity = desktop_entity.clone();
                            move |window, cx| {
                                let _ = desktop_entity.update(cx, |view, cx| {
                                    view.open_composer_file_picker(window, cx);
                                    cx.notify();
                                });
                            }
                        },
                    ))
                } else {
                    menu
                };

                if message_mode {
                    return menu;
                }

                let menu = if can_use_skills {
                    menu.item(Self::composer_add_menu_item(
                        t!("chat.composer.add_menu.apps").to_string().into(),
                        PioneerIconName::LayoutGridCircles,
                        {
                            let entity = desktop_entity.clone();
                            move |window, cx| {
                                let _ = entity.update(cx, |view, cx| {
                                    view.open_composer_apps_picker(window, cx)
                                });
                            }
                        },
                    ))
                } else {
                    menu
                };
                let menu = if can_use_skills && can_use_mcp {
                    menu.item(Self::composer_add_menu_item(
                        t!("chat.composer.add_menu.plugins").to_string().into(),
                        PioneerIconName::Plugin,
                        {
                            let entity = desktop_entity.clone();
                            move |window, cx| {
                                let _ = entity.update(cx, |view, cx| {
                                    view.open_composer_plugins_picker(window, cx)
                                });
                            }
                        },
                    ))
                } else {
                    menu
                };

                let menu = if can_use_skills {
                    menu.item(Self::composer_add_menu_item(
                        t!("chat.composer.add_menu.skills").to_string().into(),
                        PioneerIconName::Zap,
                        {
                            let desktop_entity = desktop_entity.clone();
                            move |window, cx| {
                                let _ = desktop_entity.update(cx, |view, cx| {
                                    view.open_composer_skills_picker(window, cx);
                                    cx.notify();
                                });
                            }
                        },
                    ))
                } else {
                    menu
                };

                if can_use_mcp {
                    menu.item(Self::composer_add_menu_item(
                        t!("chat.composer.add_menu.mcp").to_string().into(),
                        PioneerIconName::Mcp,
                        {
                            let desktop_entity = desktop_entity.clone();
                            move |window, cx| {
                                let _ = desktop_entity.update(cx, |view, cx| {
                                    view.open_composer_mcp_picker(window, cx);
                                    cx.notify();
                                });
                            }
                        },
                    ))
                } else {
                    menu
                }
            })
            .into_any_element()
    }

    fn composer_add_menu_item(
        label: SharedString,
        icon: PioneerIconName,
        action: impl Fn(&mut Window, &mut App) + 'static,
    ) -> PopupMenuItem {
        PopupMenuItem::element({
            let label = label.clone();
            move |_, _| {
                h_flex()
                    .w_full()
                    .items_center()
                    .gap_2()
                    .child(Icon::new(icon.clone()).xsmall())
                    .child(label.clone())
            }
        })
        .on_click(move |_, window, cx| action(window, cx))
    }

    fn render_composer_chip_badges(
        &self,
        app_context: Option<&AppContextState>,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let mut chips = Vec::new();
        if let Some(state) = app_context
            && let Some(attachment) = state.attachment()
        {
            let remove = Button::new("composer-app-context-remove")
                .flex_none()
                .ghost()
                .xsmall()
                .compact()
                .icon(IconName::Close)
                .tooltip(t!("chat.composer.remove_app_context").to_string())
                .disabled(matches!(state, AppContextState::Sending(..)))
                .rounded_full()
                .on_click(cx.listener(|view, _, _, cx| {
                    if let Some(context) = view.active_pending_app_context() {
                        context.remove();
                        cx.notify();
                    }
                }));
            chips.push(Self::render_capability_style_chip(
                "composer-app-context-chip".into(),
                attachment.display_label(),
                Icon::new(PioneerIconName::Plugin)
                    .size_3()
                    .opacity(0.8)
                    .text_color(cx.theme().foreground)
                    .into_any_element(),
                remove,
                cx,
            ));
        }
        for attachment in self.composer_domain().attachments.iter().cloned() {
            chips.push(self.render_composer_attachment_badge(attachment, cx));
        }

        let effective_capabilities = self.effective_composer_capabilities();
        for chip in self.composer_skill_chips() {
            chips.push(self.render_composer_skill_selection_badge(chip, cx));
        }
        for capability in effective_capabilities {
            chips.push(self.render_composer_capability_badge(capability, cx));
        }

        h_flex()
            .id("composer-attachment-chips")
            .w_full()
            .min_w_0()
            .pt_2()
            .px_2()
            .flex_wrap()
            .gap_1p5()
            .children(chips)
            .into_any_element()
    }

    fn render_composer_attachment_badge(
        &self,
        attachment: crate::composer::ComposerAttachment,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let preview = MediaPreview::for_attachment(&attachment).filter(|image| {
            matches!(image, MediaPreview::Local(_))
                || self.active_artifact_presentation_policy().can_open
        });
        let thumbnail = match (&preview, &attachment.upload_state) {
            (Some(MediaPreview::Local(path)), ComposerAttachmentUploadState::Local) => {
                Some(path.clone())
            }
            _ => None,
        };
        let identity = attachment.path.clone();
        let group_id = format!("composer-attachment-chip-{identity}");

        let file_name =
            pioneer_client::composer::attachments::composer_attachment_display_name(&attachment);

        let (status_icon, status_color, is_uploading) = match &attachment.upload_state {
            ComposerAttachmentUploadState::Local => (IconName::File, cx.theme().foreground, false),
            ComposerAttachmentUploadState::Uploading => {
                (IconName::Loader, cx.theme().muted_foreground, true)
            }
            ComposerAttachmentUploadState::Uploaded { .. } => {
                (IconName::Check, cx.theme().muted_foreground, false)
            }
            ComposerAttachmentUploadState::Failed { .. } => {
                (IconName::TriangleAlert, cx.theme().danger, false)
            }
        };

        h_flex()
            .id(SharedString::from(group_id.clone()))
            .flex_initial()
            .max_w(px(196.))
            .min_w_0()
            .h(px(32.))
            .pl_2()
            .pr_1p5()
            .items_center()
            .gap_1()
            .rounded_full()
            .border_1()
            .border_color(cx.theme().border)
            .bg(cx.theme().background)
            .group(group_id.clone())
            .when_some(preview, |chip, image| {
                let screen = self.screen.clone();
                chip.cursor_pointer().on_click(move |_, _, cx| {
                    cx.stop_propagation();
                    let _ = screen.update(cx, |view, cx| view.preview_media(image.clone(), cx));
                })
            })
            .child(
                div()
                    .flex_none()
                    .size(px(20.))
                    .rounded_full()
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(if let Some(path) = thumbnail {
                        img(path)
                            .size_full()
                            .rounded_full()
                            .object_fit(ObjectFit::Cover)
                            .with_fallback(|| Icon::new(PioneerIconName::Image).size_3().into_any_element())
                            .into_any_element()
                    } else if is_uploading {
                        crate::qualification_diagnostics::spinner!(
                            pioneer_client::timeline::diagnostics::AnimationSourceId::ComposerAttachmentUpload,
                        )
                        .with_size(gpui_kit::component::Size::Small)
                        .color(status_color)
                        .into_any_element()
                    } else {
                        Icon::new(status_icon)
                            .size_3()
                            .opacity(0.8)
                            .text_color(status_color)
                            .into_any_element()
                    }),
            )
            .child(
                div()
                    .relative()
                    .flex_initial()
                    .min_w_0()
                    .overflow_hidden()
                    .whitespace_nowrap()
                    .pr(COMPOSER_ATTACHMENT_TEXT_FADE_WIDTH)
                    .text_xs()
                    .child(file_name)
                    .child(
                        div()
                            .absolute()
                            .top_0()
                            .right_0()
                            .bottom_0()
                            .w(COMPOSER_ATTACHMENT_TEXT_FADE_WIDTH)
                            .bg(linear_gradient(
                                90.,
                                linear_color_stop(cx.theme().background.opacity(0.), 0.),
                                linear_color_stop(cx.theme().background, 1.),
                            )),
                    ),
            )
            .child(
                Button::new(SharedString::from(format!(
                    "composer-attachment-remove-{identity}"
                )))
                .flex_none()
                .ghost()
                .xsmall()
                .compact()
                .icon(IconName::Close)
                .disabled(self.composer_upload_in_progress() || self.desktop_voice_context_locked())
                .rounded_full()
                .on_click(cx.listener(move |view, _, _, cx| {
                    cx.stop_propagation();
                    if view.remove_composer_attachment(identity.clone()) {
                        cx.notify();
                    }
                })),
            )
            .into_any_element()
    }

    fn render_composer_capability_badge(
        &self,
        capability: ComposerCapability,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let label = self.client.composer_capability_label(
            &self.composer_key,
            &capability,
            &rust_i18n::locale(),
        );
        let identity = capability.id.clone();
        let group_id = format!("composer-capability-chip-{identity}");
        let plugin_icon = match &capability.kind {
            ComposerCapabilityKind::Plugin { icon, .. } => Some(icon.clone()),
            ComposerCapabilityKind::App {
                icon, dark_icon, ..
            } => Some(if cx.theme().mode.is_dark() {
                dark_icon.clone()
            } else {
                icon.clone()
            }),
            _ => None,
        };
        let icon = match capability.kind {
            ComposerCapabilityKind::Plugin { .. } | ComposerCapabilityKind::App { .. } => {
                PioneerIconName::Plugin
            }
            ComposerCapabilityKind::Skill { .. } => PioneerIconName::Zap,
            ComposerCapabilityKind::McpServer { .. } | ComposerCapabilityKind::McpTool { .. } => {
                PioneerIconName::Mcp
            }
        };

        let glyph = match plugin_icon {
            Some(icon) => self
                .plugin_images
                .element(icon.as_ref())
                .size_3()
                .into_any_element(),
            None => Icon::new(icon)
                .size_3()
                .opacity(0.8)
                .text_color(cx.theme().foreground)
                .into_any_element(),
        };
        let remove = Button::new(SharedString::from(format!(
            "composer-capability-remove-{identity}"
        )))
        .flex_none()
        .ghost()
        .xsmall()
        .compact()
        .icon(IconName::Close)
        .disabled(self.composer_upload_in_progress() || self.desktop_voice_context_locked())
        .rounded_full()
        .on_click(cx.listener(move |view, _, _, cx| {
            if view.remove_composer_capability(identity.clone()) {
                cx.notify();
            }
        }));
        Self::render_capability_style_chip(group_id.into(), label, glyph, remove, cx)
    }

    fn render_capability_style_chip(
        group_id: SharedString,
        label: String,
        glyph: AnyElement,
        remove: Button,
        cx: &mut App,
    ) -> AnyElement {
        h_flex()
            .id(group_id.clone())
            .flex_initial()
            .max_w(px(196.))
            .min_w_0()
            .h(px(32.))
            .pl_2()
            .pr_1p5()
            .items_center()
            .gap_1()
            .rounded_full()
            .border_1()
            .border_color(cx.theme().border)
            .bg(cx.theme().background)
            .group(group_id)
            .child(
                div()
                    .flex_none()
                    .size(px(20.))
                    .rounded_full()
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(glyph),
            )
            .child(
                div()
                    .relative()
                    .flex_initial()
                    .min_w_0()
                    .overflow_hidden()
                    .whitespace_nowrap()
                    .pr(COMPOSER_ATTACHMENT_TEXT_FADE_WIDTH)
                    .text_xs()
                    .child(label)
                    .child(
                        div()
                            .absolute()
                            .top_0()
                            .right_0()
                            .bottom_0()
                            .w(COMPOSER_ATTACHMENT_TEXT_FADE_WIDTH)
                            .bg(linear_gradient(
                                90.,
                                linear_color_stop(cx.theme().background.opacity(0.), 0.),
                                linear_color_stop(cx.theme().background, 1.),
                            )),
                    ),
            )
            .child(remove)
            .into_any_element()
    }

    fn composer_skill_chips(&self) -> Vec<ComposerSkillChip> {
        let picker = self.composer_skill_picker_projection("");
        project_composer_skill_chips(self.composer_domain().skill_selections.as_slice(), &picker)
    }

    fn render_composer_skill_selection_badge(
        &self,
        chip: ComposerSkillChip,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let Some(selection) = composer_skill_selection_from_chip(&chip) else {
            return div().into_any_element();
        };
        let identity = chip.key.clone();
        let group_id = format!("composer-skill-selection-chip-{identity}");

        h_flex()
            .id(SharedString::from(group_id.clone()))
            .flex_initial()
            .max_w(px(196.))
            .min_w_0()
            .h(px(32.))
            .pl_2()
            .pr_1p5()
            .items_center()
            .gap_1()
            .rounded_full()
            .border_1()
            .border_color(cx.theme().border)
            .bg(cx.theme().background)
            .group(group_id)
            .child(
                div()
                    .flex_none()
                    .size(px(20.))
                    .rounded_full()
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(
                        Icon::new(PioneerIconName::Zap)
                            .size_3()
                            .opacity(0.8)
                            .text_color(cx.theme().foreground),
                    ),
            )
            .child(
                div()
                    .relative()
                    .flex_initial()
                    .min_w_0()
                    .overflow_hidden()
                    .whitespace_nowrap()
                    .pr(COMPOSER_ATTACHMENT_TEXT_FADE_WIDTH)
                    .text_xs()
                    .child(chip.label)
                    .child(
                        div()
                            .absolute()
                            .top_0()
                            .right_0()
                            .bottom_0()
                            .w(COMPOSER_ATTACHMENT_TEXT_FADE_WIDTH)
                            .bg(linear_gradient(
                                90.,
                                linear_color_stop(cx.theme().background.opacity(0.), 0.),
                                linear_color_stop(cx.theme().background, 1.),
                            )),
                    ),
            )
            .child(
                Button::new(SharedString::from(format!(
                    "composer-skill-selection-remove-{identity}"
                )))
                .flex_none()
                .ghost()
                .xsmall()
                .compact()
                .icon(IconName::Close)
                .disabled(self.composer_upload_in_progress() || self.desktop_voice_context_locked())
                .rounded_full()
                .on_click(cx.listener(move |view, _, _, cx| {
                    if view.remove_composer_skill_selection(selection.clone()) {
                        cx.notify();
                    }
                })),
            )
            .into_any_element()
    }
}

fn composer_skill_selection_from_chip(chip: &ComposerSkillChip) -> Option<ComposerSkillSelection> {
    match chip.kind {
        ComposerSkillChipKind::SkillPack => Some(ComposerSkillSelection::SkillPack {
            pack_id: chip.pack_id.clone()?,
        }),
        ComposerSkillChipKind::PackedSkill | ComposerSkillChipKind::StandaloneSkill => {
            Some(ComposerSkillSelection::Skill {
                skill_id: chip.skill_id.clone()?,
                pack_id: chip.pack_id.clone(),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_client::timeline::types::SkillId;
    use pioneer_client::timeline::types::SkillPackId;

    const READY_INPUT: DesktopComposerPrimaryActionInput = DesktopComposerPrimaryActionInput {
        voice_hold_ui_active: false,
        has_in_flight_turn: false,
        message_mode: false,
        composer_text_empty: true,
        voice_entry_availability: DesktopVoiceEntryAvailability::Ready,
        can_send: false,
        can_stop: true,
        is_cancelling: false,
        upload_in_progress: false,
        voice_send_processing: false,
    };

    const VOICE_AVAILABILITIES: [DesktopVoiceEntryAvailability; 2] = [
        DesktopVoiceEntryAvailability::Hidden,
        DesktopVoiceEntryAvailability::Ready,
    ];

    #[::core::prelude::v1::test]
    fn task_child_foreground_turn_exposes_stop_state() {
        let active_thread = ActiveThreadSnapshot {
            thread_id: Some("task-child".to_owned()),
            in_flight_turn_id: Some("child-turn".to_owned()),
            phase: pioneer_client::state::snapshot::ActiveThreadPhaseSnapshot::Running,
            ..ActiveThreadSnapshot::default()
        };

        assert_eq!(
            desktop_composer_active_turn_state(&active_thread, true),
            DesktopComposerActiveTurnState {
                has_in_flight_turn: true,
                is_cancelling: false,
                can_stop: true,
            }
        );
        assert_eq!(
            resolve_desktop_composer_primary_action(DesktopComposerPrimaryActionInput {
                has_in_flight_turn: true,
                can_stop: true,
                voice_entry_availability: DesktopVoiceEntryAvailability::Hidden,
                ..READY_INPUT
            }),
            DesktopComposerPrimaryActionState {
                action: DesktopComposerPrimaryAction::Stop,
                disabled: false,
                loading: false,
            }
        );
    }

    #[::core::prelude::v1::test]
    fn desktop_composer_primary_action_priority_matrix_is_complete() {
        for availability in VOICE_AVAILABILITIES {
            assert_eq!(
                resolve_desktop_composer_primary_action(DesktopComposerPrimaryActionInput {
                    voice_hold_ui_active: true,
                    voice_entry_availability: availability,
                    ..READY_INPUT
                })
                .action,
                DesktopComposerPrimaryAction::VoiceReady,
            );
            assert_eq!(
                resolve_desktop_composer_primary_action(DesktopComposerPrimaryActionInput {
                    voice_hold_ui_active: true,
                    has_in_flight_turn: true,
                    voice_entry_availability: availability,
                    ..READY_INPUT
                })
                .action,
                DesktopComposerPrimaryAction::VoiceReady,
            );
            assert_eq!(
                resolve_desktop_composer_primary_action(DesktopComposerPrimaryActionInput {
                    has_in_flight_turn: true,
                    voice_entry_availability: availability,
                    ..READY_INPUT
                })
                .action,
                DesktopComposerPrimaryAction::Stop,
            );
        }
    }

    #[::core::prelude::v1::test]
    fn desktop_composer_empty_text_keeps_microphone_with_frozen_non_text_payload() {
        // can_send=true with empty text represents selected attachments or capabilities.
        assert_eq!(
            resolve_desktop_composer_primary_action(DesktopComposerPrimaryActionInput {
                can_send: true,
                ..READY_INPUT
            }),
            DesktopComposerPrimaryActionState {
                action: DesktopComposerPrimaryAction::VoiceReady,
                disabled: false,
                loading: false,
            },
        );
    }

    #[::core::prelude::v1::test]
    fn desktop_composer_typed_text_uses_enabled_send() {
        assert_eq!(
            resolve_desktop_composer_primary_action(DesktopComposerPrimaryActionInput {
                composer_text_empty: false,
                can_send: true,
                ..READY_INPUT
            }),
            DesktopComposerPrimaryActionState {
                action: DesktopComposerPrimaryAction::Send,
                disabled: false,
                loading: false,
            },
        );
    }

    #[::core::prelude::v1::test]
    fn message_mode_can_send_while_an_execution_is_running() {
        assert_eq!(
            resolve_desktop_composer_primary_action(DesktopComposerPrimaryActionInput {
                has_in_flight_turn: true,
                message_mode: true,
                composer_text_empty: false,
                voice_entry_availability: DesktopVoiceEntryAvailability::Hidden,
                can_send: true,
                ..READY_INPUT
            }),
            DesktopComposerPrimaryActionState {
                action: DesktopComposerPrimaryAction::Send,
                disabled: false,
                loading: false,
            },
        );
    }

    #[::core::prelude::v1::test]
    fn desktop_composer_voice_fallback_uses_normal_send_availability() {
        for (can_send, disabled) in [(false, true), (true, false)] {
            assert_eq!(
                resolve_desktop_composer_primary_action(DesktopComposerPrimaryActionInput {
                    voice_entry_availability: DesktopVoiceEntryAvailability::Hidden,
                    can_send,
                    ..READY_INPUT
                }),
                DesktopComposerPrimaryActionState {
                    action: DesktopComposerPrimaryAction::Send,
                    disabled,
                    loading: false,
                },
            );
        }
    }

    #[::core::prelude::v1::test]
    fn desktop_composer_stop_and_processing_states_keep_their_existing_behavior() {
        assert_eq!(
            resolve_desktop_composer_primary_action(DesktopComposerPrimaryActionInput {
                has_in_flight_turn: true,
                can_stop: false,
                is_cancelling: true,
                ..READY_INPUT
            }),
            DesktopComposerPrimaryActionState {
                action: DesktopComposerPrimaryAction::Stop,
                disabled: true,
                loading: true,
            },
        );
        assert_eq!(
            resolve_desktop_composer_primary_action(DesktopComposerPrimaryActionInput {
                voice_entry_availability: DesktopVoiceEntryAvailability::Hidden,
                voice_send_processing: true,
                ..READY_INPUT
            }),
            DesktopComposerPrimaryActionState {
                action: DesktopComposerPrimaryAction::Send,
                disabled: false,
                loading: true,
            },
        );
        assert_eq!(
            resolve_desktop_composer_primary_action(DesktopComposerPrimaryActionInput {
                voice_entry_availability: DesktopVoiceEntryAvailability::Hidden,
                upload_in_progress: true,
                ..READY_INPUT
            }),
            DesktopComposerPrimaryActionState {
                action: DesktopComposerPrimaryAction::Send,
                disabled: true,
                loading: true,
            },
        );
    }

    #[::core::prelude::v1::test]
    fn desktop_skill_chip_removal_recovers_full_partial_and_standalone_intent() {
        let pack_id = SkillPackId::new("P".repeat(21)).expect("pack id");
        let skill_id = SkillId::new("S".repeat(21)).expect("skill id");

        for (chip, expected) in [
            (
                ComposerSkillChip {
                    key: "pack".to_owned(),
                    label: "Pack".to_owned(),
                    kind: ComposerSkillChipKind::SkillPack,
                    skill_id: None,
                    pack_id: Some(pack_id.clone()),
                },
                ComposerSkillSelection::SkillPack {
                    pack_id: pack_id.clone(),
                },
            ),
            (
                ComposerSkillChip {
                    key: "packed".to_owned(),
                    label: "Pack / Skill".to_owned(),
                    kind: ComposerSkillChipKind::PackedSkill,
                    skill_id: Some(skill_id.clone()),
                    pack_id: Some(pack_id.clone()),
                },
                ComposerSkillSelection::Skill {
                    skill_id: skill_id.clone(),
                    pack_id: Some(pack_id.clone()),
                },
            ),
            (
                ComposerSkillChip {
                    key: "standalone".to_owned(),
                    label: "Skill".to_owned(),
                    kind: ComposerSkillChipKind::StandaloneSkill,
                    skill_id: Some(skill_id.clone()),
                    pack_id: None,
                },
                ComposerSkillSelection::Skill {
                    skill_id: skill_id.clone(),
                    pack_id: None,
                },
            ),
        ] {
            assert_eq!(composer_skill_selection_from_chip(&chip), Some(expected));
        }
    }
}
