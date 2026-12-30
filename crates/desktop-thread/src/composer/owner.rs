use super::{
    capabilities::CapabilityPickerState,
    voice_owner::{VoiceInputEvent, VoiceInputView},
    *,
};
use crate::{binding::ThreadBindings, member_picker::*, ports::*, screen::TimelineView};
use gpui_kit::{
    component::input::{InputEvent, TextareaState},
    prelude::*,
    *,
};
use pioneer_client::{
    composer::{state_machine::ComposerMentionCandidate, store::*},
    core::{ClientCore, ClientScope},
    timeline::semantic::{SemanticTimelineState, TimelineRequestStatus},
};
use std::sync::Arc;

// The picker can always request Skills explicitly. Only restoring a saved
// selection waits for the initial history read to settle.
fn can_restore_draft_skills(
    timeline: &SemanticTimelineState,
    thread_id: &str,
    is_draft: bool,
) -> bool {
    is_draft
        || timeline.thread(thread_id).is_some_and(|thread| {
            thread.top_level.has_loaded_page
                || matches!(
                    thread.top_level.request_status,
                    TimelineRequestStatus::Failed { .. }
                )
        })
}

/// Thread reads used by Composer, plus existing draft/catalog revision fences
/// for inputs read directly from ClientCore before their binding echo arrives.
#[derive(PartialEq, Eq)]
struct ComposerThreadInputs {
    workspace_id: String,
    is_draft: bool,
    is_closed: bool,
    has_in_flight_turn: bool,
    is_cancelling: bool,
    conversation_can_submit: bool,
    has_cli_binding: bool,
    history_loading: bool,
    model_selection_pending: bool,
    message_mutation_pending: bool,
    draft_id: DraftId,
    composer_revision: u64,
    catalog_revision: Option<u64>,
}

use pioneer_client::composer::app_context::{AppContextState, PendingAppContext};

pub(crate) struct ComposerView {
    pending_app_context: Option<PendingAppContext>,
    pub(super) send_carries_app_context: bool,
    app_context_updates: Option<Task<()>>,
    pub(super) client: Arc<ClientCore>,
    pub(super) thread_id: String,
    pub(super) composer_key: String,
    pub(super) thread_bindings: Arc<ThreadBindings>,
    pub(super) screen: WeakEntity<TimelineView>,
    pub(super) composer_input: Option<Arc<ComposerPublication>>,
    pub(super) identity_input: Option<
        Arc<pioneer_client::gateway::identity_authorization::IdentityAuthorizationPublication>,
    >,
    pub(super) thread_member_input:
        Option<Arc<pioneer_client::threads::members::ThreadMemberPublication>>,
    pub(super) thread_capability_input:
        Option<Arc<pioneer_client::threads::capabilities::ThreadCapabilityPublication>>,
    pub(super) connection_state: GatewayConnectionState,
    pub(super) composer_state: Entity<TextareaState>,
    placeholder_mode: Option<pioneer_client::timeline::types::ThreadMode>,
    pub(super) composer_editor_draft: Option<DraftId>,
    pub(super) composer_mention_select: MemberPickerState,
    pub(super) composer_mention_items: Vec<ComposerMentionCandidate>,
    pub(super) composer_hovered_mode: Option<pioneer_client::timeline::types::ThreadMode>,
    pub(super) capability_picker: Option<Entity<CapabilityPickerState>>,
    pub(super) target_dialog: Option<gpui_kit::component::dialog::DialogId>,
    pub(super) speech_settings_dialog: Option<gpui_kit::component::dialog::DialogId>,
    pub(super) composer_model_picker: Option<(Entity<ComposerModelPickerView>, Subscription)>,
    pub(crate) api_provider_title: Option<fn(&str) -> Option<String>>,
    pub(super) composer_upload_error: Option<String>,
    pub(super) voice: Entity<VoiceInputView>,
    pub(super) files: Arc<dyn ThreadFilePort>,
    pub(super) mount: u64,
    pub(super) native_generation: u64,
    pub(super) file_operation: Option<ComposerOperationIdentity>,
    pub(super) send_operation: Option<ComposerOperationIdentity>,
    pub(super) file_task: Option<Task<()>>,
    pub(super) send_task: Option<Task<()>>,
    synchronized_thread_inputs: Option<ComposerThreadInputs>,
    pub(super) plugin_images: pioneer_desktop_foundation::ImageViews,
    images_visible: bool,
    _release: Subscription,
    _subscriptions: Vec<Subscription>,
    _binding_task: Task<()>,
}
impl Render for ComposerView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.render_composer(cx)
    }
}
impl ComposerView {
    pub(crate) fn new(
        client: Arc<ClientCore>,
        thread_id: String,
        thread_bindings: Arc<ThreadBindings>,
        screen: WeakEntity<TimelineView>,
        files: Arc<dyn ThreadFilePort>,
        audio: Arc<dyn ThreadAudioPort>,
        mount: u64,
        window: &mut Window,
        cx: &mut App,
    ) -> Entity<Self> {
        let composer_key = thread_bindings.composer_key(&thread_id).to_owned();
        let voice = VoiceInputView::new(
            client.clone(),
            thread_id.clone(),
            composer_key.clone(),
            thread_bindings.registrar(),
            files.clone(),
            audio,
            mount,
            window.is_window_active(),
            cx,
        );
        cx.new(|cx: &mut Context<Self>| {
            let voice_events = cx.subscribe(&voice, |view, _, event: &VoiceInputEvent, cx| {
                if let VoiceInputEvent::UploadError(error) = event {
                    view.composer_upload_error = error.clone();
                }
                cx.notify();
            });
            let composer_state = cx.new(|cx| {
                TextareaState::new(window, cx)
                    .auto_grow(2, 13)
                    .submit_on_enter(true)
                    .placeholder(t!("chat.composer.placeholder").to_string())
            });
            let composer_mention_select = cx.new(|cx| new_member_picker_state(window, cx));
            let input_subscription = cx.subscribe_in(
                &composer_state,
                window,
                |view, input, event: &InputEvent, window, cx| match event {
                    InputEvent::Change => {
                        if view.composer_text_intent(input.read(cx).value().to_string()) {
                            cx.notify();
                        }
                    }
                    InputEvent::PressEnter {
                        secondary: false,
                        shift: false,
                    } => {
                        if input.read(cx).value().trim().is_empty()
                            || view.desktop_voice_context_locked()
                            || view.composer_upload_in_progress()
                            || view.message_mutation_pending()
                            || input.update(cx, |state, cx| {
                                state.marked_text_range(window, cx).is_some()
                            })
                        {
                            return;
                        }
                        if let Some(target) = view.composer_edit_target() {
                            if view.connection_state == GatewayConnectionState::Connected
                                && !target.conflicted
                            {
                                view.submit_composer_message_edit(window, cx);
                            }
                        } else {
                            view.submit_composer_message(window, cx);
                        }
                    }
                    _ => {}
                },
            );
            let mention_subscription = cx.subscribe_in(
                &composer_mention_select,
                window,
                |view,
                 select,
                 event: &gpui_kit::component::combobox::ComboboxEvent<MemberPickerDelegate>,
                 window,
                 cx| {
                    let gpui_kit::component::combobox::ComboboxEvent::Confirm(candidates) = event
                    else {
                        return;
                    };
                    let Some(candidate) = candidates.first().cloned() else {
                        return;
                    };
                    let Some(input) = &view.composer_input else {
                        return;
                    };
                    let draft = input.draft_id();
                    let root = cx.entity().downgrade();
                    let select = select.downgrade();
                    window.defer(cx, move |window, cx| {
                        let applied = root
                            .update(cx, |view, cx| {
                                if view
                                    .composer_input
                                    .as_ref()
                                    .is_none_or(|input| input.draft_id() != draft)
                                {
                                    return false;
                                }
                                view.insert_composer_mention(candidate, window, cx);
                                true
                            })
                            .unwrap_or(false);
                        if applied {
                            let _ = select.update(cx, |state, cx| state.clear_selection(cx));
                        }
                    });
                },
            );
            let binding = thread_bindings.clone();
            let mut changes = binding.watch();
            let binding_task = cx.spawn_in(window, async move |view, cx| {
                while changes.changed().await.is_ok() {
                    let publications = binding.drain();
                    if publications.is_empty() {
                        continue;
                    }
                    if view
                        .update_in(cx, |view, window, cx| {
                            let thread_only = publications.iter().all(|publication| {
                                matches!(publication.scope(), ClientScope::Thread { thread_id }
                                    if thread_id == &view.thread_id)
                            });
                            view.synchronize_inputs(thread_only, window, cx);
                        })
                        .is_err()
                    {
                        break;
                    }
                }
            });
            let release = cx.on_release_in(window, |view, window, cx| {
                view.close_composer_pickers(window, cx);
                if view
                    .composer_state
                    .read(cx)
                    .focus_handle(cx)
                    .is_focused(window)
                {
                    window.blur(cx);
                }
                // Kit lazily removes registrations for inputs unmounted while focused.
                use gpui_kit::component::WindowExt;
                let _ = window.focused_input(cx);
            });
            let mut view = Self {
                pending_app_context: None,
                send_carries_app_context: false,
                app_context_updates: None,
                client,
                thread_id,
                composer_key,
                thread_bindings,
                screen,
                files,
                voice,
                mount,
                native_generation: 0,
                composer_input: None,
                identity_input: None,
                thread_member_input: None,
                thread_capability_input: None,
                connection_state: GatewayConnectionState::Disconnected,
                composer_state,
                placeholder_mode: None,
                composer_editor_draft: None,
                composer_mention_select,
                composer_mention_items: Vec::new(),
                composer_hovered_mode: None,
                capability_picker: None,
                target_dialog: None,
                speech_settings_dialog: None,
                composer_model_picker: None,
                api_provider_title: None,
                composer_upload_error: None,
                file_operation: None,
                send_operation: None,
                file_task: None,
                send_task: None,
                synchronized_thread_inputs: None,
                plugin_images: pioneer_desktop_foundation::ImageViews::new()
                    .placeholder("icons/box.svg"),
                images_visible: false,
                _release: release,
                _subscriptions: vec![input_subscription, mention_subscription, voice_events],
                _binding_task: binding_task,
            };
            view.synchronize_inputs(false, window, cx);
            view
        })
    }
    pub(crate) fn set_pending_app_context(
        &mut self,
        context: Option<PendingAppContext>,
        cx: &mut Context<Self>,
    ) {
        self.app_context_updates = context.as_ref().map(|context| {
            let mut updates = context.watch();
            cx.spawn(async move |view, cx| {
                while updates.changed().await.is_ok() {
                    if view.update(cx, |_, cx| cx.notify()).is_err() {
                        break;
                    }
                }
            })
        });
        self.pending_app_context = context;
        cx.notify();
    }

    pub(super) fn active_pending_app_context(&self) -> Option<&PendingAppContext> {
        self.pending_app_context
            .as_ref()
            .filter(|context| context.is_current_for(&self.client, &self.composer_key))
    }

    pub(super) fn app_context_state(&self) -> AppContextState {
        self.active_pending_app_context()
            .map_or(AppContextState::Empty, |context| {
                context.reconcile(&self.client);
                context.state()
            })
    }

    fn release_send_observer(&mut self) -> Option<ComposerOperationIdentity> {
        let identity = self.send_operation.take();
        if self.send_carries_app_context {
            // A thread switch unmounts this composer. The exact Send still owns
            // the window attachment until the shared client settles admission.
            if let Some(task) = self.send_task.take() {
                task.detach();
            }
            self.send_carries_app_context = false;
            None
        } else {
            identity
        }
    }

    fn thread_inputs(&self) -> Option<ComposerThreadInputs> {
        let thread = self.client.thread_snapshot(&self.thread_id)?;
        let coordinator = thread.coordinator();
        let input = self.composer_input.as_ref()?;
        // Pending creation, missing authorization and stale draft owners do
        // not provide a safe baseline for suppressing a notification.
        let is_closed =
            coordinator.thread()?.status == pioneer_client::threads::scope::ThreadStatus::Closed;
        self.identity_input.as_ref()?.current_auth.as_ref()?;
        input.authorization_fingerprint()?;
        if coordinator.workspace_id.is_empty() || input.thread_id() != self.composer_key {
            return None;
        }
        // Only modes that observe the tools catalog need its revision fence.
        let catalog_revision = if input.domain().mode_policy().allows_tools
            && !input.domain().skill_selections.is_empty()
        {
            let catalog = self.client.composer_catalog_snapshot(&self.composer_key)?;
            if catalog.thread_id != self.composer_key || catalog.draft_id != input.draft_id() {
                return None;
            }
            Some(catalog.revision)
        } else {
            None
        };
        let is_draft = self
            .client
            .is_thread_draft(&coordinator.workspace_id, &self.thread_id);
        let active = pioneer_client::state::snapshot::ActiveThreadSnapshot::from_coordinator(
            Some(&self.thread_id),
            Some(coordinator.as_ref()),
            is_draft,
        );
        Some(ComposerThreadInputs {
            workspace_id: coordinator.workspace_id.clone(),
            is_draft,
            is_closed,
            has_in_flight_turn: active.has_in_flight_turn(),
            is_cancelling: active.is_cancelling_turn(),
            conversation_can_submit: thread.conversation().can_submit_message(),
            has_cli_binding: thread.cli_binding().is_some(),
            history_loading: active.history_loading,
            model_selection_pending: self.composer_model_selection_pending(),
            message_mutation_pending: self.message_mutation_pending(),
            draft_id: input.draft_id(),
            composer_revision: input.revision(),
            catalog_revision,
        })
    }
    pub(super) fn synchronize_inputs(
        &mut self,
        thread_only: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let local_before = (
            self.composer_upload_error.clone(),
            self.send_operation.clone(),
        );
        let payload = |scope: ClientScope| self.thread_bindings.publication(&scope);
        // Native input commits to the client synchronously, while binding
        // publications arrive asynchronously. An older echo must not replace
        // newer typing and reset the textarea's selection via set_value.
        self.composer_input = self.client.composer_snapshot(&self.composer_key);
        self.thread_member_input = payload(ClientScope::ThreadMember {
            thread_id: self.thread_id.clone(),
        })
        .and_then(|p| p.typed::<pioneer_client::threads::members::ThreadMemberPublication>())
        .map(|p| p.payload());
        self.thread_capability_input = payload(ClientScope::ThreadCapability {
            thread_id: self.thread_id.clone(),
        })
        .and_then(|p| {
            p.typed::<pioneer_client::threads::capabilities::ThreadCapabilityPublication>()
        })
        .map(|p| p.payload());
        self.identity_input = payload(ClientScope::Administration { workspace_id: None })
            .and_then(|p| p.typed::<pioneer_client::gateway::identity_authorization::IdentityAuthorizationPublication>()).map(|p| p.payload());
        self.connection_state = payload(ClientScope::Session)
            .and_then(|p| {
                p.typed::<pioneer_client::gateway::session_controller::GatewaySessionPublication>()
            })
            .and_then(|p| {
                p.payload()
                    .status
                    .as_ref()
                    .map(|status| status.connection_state)
            })
            .unwrap_or(GatewayConnectionState::Disconnected);
        // The startup draft can be mounted before the first authorization epoch.
        // A session fence clears its publication, but the reserved creation ID
        // still belongs to this composer. Reopen an empty draft in the new epoch.
        if self.composer_input.is_none()
            && self.client.composer_snapshot(&self.composer_key).is_none()
            && self
                .client
                .thread_start_snapshot()
                .pending_thread_id
                .as_deref()
                == Some(self.thread_id.as_str())
        {
            self.client.composer_intent(ComposerIntent::Activate {
                thread_id: self.composer_key.clone(),
            });
            self.composer_input = self.client.composer_snapshot(&self.composer_key);
        }
        use pioneer_client::timeline::types::ThreadMode;
        let mode = self
            .composer_input
            .as_ref()
            .map(|p| p.domain().selected_mode);
        if mode != self.placeholder_mode {
            self.placeholder_mode = mode;
            let placeholder = match mode {
                Some(ThreadMode::Image) => t!("chat.composer.image_placeholder"),
                Some(ThreadMode::Video) => t!("chat.composer.video_placeholder"),
                Some(ThreadMode::Speech) => t!("chat.composer.speech_placeholder"),
                Some(ThreadMode::Chat) => t!("chat.composer.ask_placeholder"),
                _ => t!("chat.composer.placeholder"),
            };
            self.composer_state.update(cx, |state, cx| {
                state.set_placeholder(placeholder.to_string(), window, cx)
            });
        }
        if let Some(input) = &self.composer_input
            && input.domain().mode_policy().allows_tools
            && !input.domain().skill_selections.is_empty()
            && let Some(thread) = self.client.thread_snapshot(&self.thread_id)
            && can_restore_draft_skills(
                &thread.semantic(),
                &self.thread_id,
                self.client
                    .is_thread_draft(&thread.coordinator().workspace_id, &self.thread_id),
            )
        {
            self.client.composer_catalog_intent(
                pioneer_client::composer::catalog::ComposerCatalogIntent::Observe {
                    thread_id: self.composer_key.clone(),
                    draft_id: input.draft_id(),
                    catalog: pioneer_client::composer::catalog::ComposerCatalogKind::Skills,
                },
            );
        }
        self.present_composer_send_outcome();
        let editor_changed = self.controlled_text(window, cx);
        let mentions_changed = self.synchronize_mention_items(window, cx);
        let local_changed = local_before
            != (
                self.composer_upload_error.clone(),
                self.send_operation.clone(),
            );
        if self
            .identity_input
            .as_ref()
            .is_none_or(|identity| identity.current_auth.is_none())
        {
            self.file_task.take();
            self.send_task.take();
            self.close_composer_pickers(window, cx);
            self.files.retire_mount(&self.thread_id, self.mount);
        }
        // Compare against the last completed synchronization, never a "before"
        // snapshot taken from ClientCore after it has already been updated.
        let next = self.thread_inputs();
        let notify = !thread_only
            || editor_changed
            || mentions_changed
            || local_changed
            || next.is_none()
            || next != self.synchronized_thread_inputs;
        let icons = self
            .effective_composer_capabilities()
            .into_iter()
            .filter(|_| self.images_visible)
            .flat_map(|capability| match capability.kind {
                ComposerCapabilityKind::Plugin { icon, .. } => icon.into_iter().collect::<Vec<_>>(),
                ComposerCapabilityKind::App {
                    icon, dark_icon, ..
                } => icon.into_iter().chain(dark_icon).collect(),
                _ => vec![],
            })
            .collect::<Vec<_>>();
        self.plugin_images.reconcile(icons, cx);
        self.synchronized_thread_inputs = next;
        self.observe_opening_inputs();
        if notify {
            cx.notify();
        }
    }
    pub(super) fn controlled_text(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        let draft_id = self.composer_input.as_ref().map(|input| input.draft_id());
        let draft_changed = draft_id != self.composer_editor_draft;
        let draft_switched = draft_id.is_some()
            && self.composer_editor_draft.is_some()
            && draft_id != self.composer_editor_draft;
        self.composer_editor_draft = draft_id;
        let text = self
            .composer_input
            .as_ref()
            .map(|input| input.draft().text.clone())
            .unwrap_or_default();
        self.composer_state.update(cx, |state, cx| {
            if state.value().as_str() != text {
                // Marked IME edits reach the buffer without emitting
                // InputEvent::Change, so the draft trails the value for the
                // whole composition and every publication update would
                // otherwise rewrite the buffer, cancel the composition and
                // reset the caret. The commit's Change event re-syncs the
                // draft, so the rewrite becomes a no-op. A genuine draft swap
                // (edit mode, epoch fence) must still land.
                if !draft_switched && state.marked_text_range(window, cx).is_some() {
                    return draft_changed;
                }
                state.set_value(text, window, cx);
                return true;
            }
            draft_changed
        })
    }
    pub(crate) fn set_visible(
        &mut self,
        visible: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.images_visible = visible;
        self.thread_bindings.set_active(visible);
        if visible {
            let icons = self
                .effective_composer_capabilities()
                .into_iter()
                .flat_map(|capability| match capability.kind {
                    ComposerCapabilityKind::Plugin { icon, .. } => {
                        icon.into_iter().collect::<Vec<_>>()
                    }
                    ComposerCapabilityKind::App {
                        icon, dark_icon, ..
                    } => icon.into_iter().chain(dark_icon).collect(),
                    _ => vec![],
                })
                .collect::<Vec<_>>();
            self.plugin_images.reconcile(icons, cx);
        }
        self.voice.update(cx, |voice, cx| {
            voice.set_visible(visible, window.is_window_active(), cx)
        });
        if !visible {
            for identity in [self.file_operation.take(), self.release_send_observer()]
                .into_iter()
                .flatten()
            {
                self.client
                    .complete_composer_operation(identity, ComposerOperationCompletion::Cancelled);
            }
            self.plugin_images.reconcile(Vec::new(), cx);
            self.file_task.take();
            self.send_task.take();
            self.files.retire_mount(&self.thread_id, self.mount);
            self.close_composer_pickers(window, cx);
        }
    }
    fn close_composer_pickers(&mut self, window: &mut Window, cx: &mut App) {
        use gpui_kit::component::WindowExt;
        if let Some(id) = self.target_dialog.take() {
            window.close_dialog_by_id(id, cx);
        }
        if let Some(id) = self.speech_settings_dialog.take() {
            window.close_dialog_by_id(id, cx);
        }
        if let Some(picker) = self.capability_picker.take() {
            picker.update(cx, |picker, cx| picker.close(window, cx));
        }
        if let Some((picker, _)) = self.composer_model_picker.take() {
            picker.update(cx, |picker, cx| picker.close(window, cx));
        }
    }

    pub(crate) fn set_window_active(&mut self, active: bool, cx: &mut Context<Self>) {
        self.voice
            .update(cx, |voice, cx| voice.set_window_active(active, cx));
    }
    pub(crate) fn focus(&self, window: &mut Window, cx: &mut Context<Self>) {
        self.composer_state
            .update(cx, |state, cx| state.focus(window, cx));
    }
}
impl Drop for ComposerView {
    fn drop(&mut self) {
        for identity in [self.file_operation.take(), self.release_send_observer()]
            .into_iter()
            .flatten()
        {
            self.client
                .complete_composer_operation(identity, ComposerOperationCompletion::Cancelled);
        }
        self.files.retire_mount(&self.thread_id, self.mount);
        self.thread_bindings.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Arc, ClientCore, ClientScope, ComposerIntent, ComposerView, ThreadAudioCompletion,
        ThreadAudioError, ThreadAudioPort, ThreadAudioRequest, ThreadBindings, TimelineView,
    };
    use gpui_kit::component::Root;
    use gpui_kit::prelude::*;
    use gpui_kit::{
        App, AppContext, Context, Entity, IntoElement, Render, Task, TestAppContext, Window, div,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn restoring_skills_waits_for_this_threads_initial_page_only() {
        use super::{SemanticTimelineState, TimelineRequestStatus, can_restore_draft_skills};

        let mut timeline = SemanticTimelineState::default();
        timeline.thread_mut("other").top_level.has_loaded_page = true;
        assert!(!can_restore_draft_skills(&timeline, "a", false));
        assert!(can_restore_draft_skills(&timeline, "a", true));
        timeline.thread_mut("a").top_level.request_status = TimelineRequestStatus::Loading {
            request_key: "first".into(),
        };
        assert!(!can_restore_draft_skills(&timeline, "a", false));
        timeline.thread_mut("a").top_level.request_status = TimelineRequestStatus::Failed {
            message: "offline".into(),
        };
        assert!(can_restore_draft_skills(&timeline, "a", false));
        timeline.thread_mut("a").top_level.has_loaded_page = true;
        timeline.thread_mut("a").top_level.request_status = TimelineRequestStatus::Loading {
            request_key: "refresh".into(),
        };
        assert!(can_restore_draft_skills(&timeline, "a", false));
    }

    struct Audio(AtomicUsize);
    impl ThreadAudioPort for Audio {
        fn start_capture(
            &self,
            _: ThreadAudioRequest,
            _: &mut App,
        ) -> Task<Result<ThreadAudioCompletion, ThreadAudioError>> {
            panic!("mount and controlled publication must not capture audio")
        }
        fn stop_recording(
            &self,
            _: &ThreadAudioRequest,
        ) -> Result<ThreadAudioCompletion, ThreadAudioError> {
            panic!("no capture was started")
        }
        fn finalize_capture(
            &self,
            _: ThreadAudioRequest,
            _: pioneer_client::composer::turn_prepare::PreparedVoiceComposerSnapshot,
            _: &mut App,
        ) -> Task<Result<ThreadAudioCompletion, ThreadAudioError>> {
            panic!("no capture was started")
        }
        fn cancel_capture(&self, _: &ThreadAudioRequest) {
            panic!("no capture was started")
        }
        fn retire_mount(&self, _: &str, _: u64) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct Host {
        composer: Option<Entity<ComposerView>>,
        screen: Entity<TimelineView>,
    }
    impl Render for Host {
        fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
            div().size_full().children(self.composer.clone())
        }
    }
    fn writable_thread_capabilities()
    -> pioneer_client::authorization::AuthorizationCapabilitySnapshot {
        use serde_json::json;
        let mut capabilities = workspace_capabilities("workspace");
        capabilities.thread = Some(serde_json::from_value(json!({
            "workspace_id": "workspace", "thread_id": "a", "capabilities": {
                "can_read": true, "can_write": true, "can_edit_own_message": true,
                "can_delete_own_message": false, "can_start_turn": true,
                "can_observe_agent_execution": false, "can_cancel_agent_execution": false,
                "can_resume_agent_execution": false, "can_steer_agent_execution": false,
                "can_observe_agent_requests": false, "can_respond_to_agent_requests": false,
                "can_control_cli_runtime": false, "can_create_task": false, "can_review_tasks": false,
                "can_cancel_tasks": false, "can_read_artifacts": true, "can_write_artifacts": true,
                "can_bind_artifacts": true, "can_read_agents_document": false,
                "can_manage_agents_document": false, "can_manage": false,
                "can_manage_private_participants": false, "can_move": false
            }
        })).unwrap());
        capabilities
    }

    fn workspace_capabilities(
        workspace: &str,
    ) -> pioneer_client::authorization::AuthorizationCapabilitySnapshot {
        use serde_json::json;
        let resources = json!({
            "fingerprint": "synthetic-resources", "providers": {"all": true},
            "provider_models_all": true, "cli_runtimes": {"all": true},
            "cli_models_all": true, "skills": {"all": true}, "mcp_servers": {"all": true}
        });
        pioneer_client::authorization::AuthorizationCapabilitySnapshot {
            schema_version: 7,
            authorization_revision: 1,
            principal_id: "P00000000000000000001".try_into().unwrap(),
            role_key: "member".into(),
            role: serde_json::from_value(json!({"key": "member", "display_name": "Member", "description": "", "built_in": true})).unwrap(),
            global: Default::default(),
            workspace: Some(serde_json::from_value(json!({
                "workspace_id": workspace,
                "capabilities": {
                    "can_read": true, "can_create_thread": true, "can_manage": false,
                    "can_read_own_notifications": false, "can_acknowledge_own_notifications": false,
                    "can_use_providers": true, "can_use_cli_runtimes": true, "can_use_skills": true,
                    "can_use_mcp": true, "can_run_tasks": true, "can_read_artifacts": true,
                    "can_write_artifacts": true,
                    "execution_limits": {"max_active_executions": 1, "max_queued_tasks": 1, "max_scheduled_tasks": 1},
                    "agent_permission_options": [], "can_list_members": false, "can_add_member": false,
                    "can_remove_member": false, "thread_visibility_options": []
                },
                "operational_resources": resources,
                "execution_draft_policy": {
                    "fingerprint": "synthetic-policy", "resources": resources,
                    "permission_options": [], "can_attach_artifacts": true,
                    "mcp_invocation_limits": {"profile_version": 5, "max_arguments_bytes": 1024,
                        "max_queue_wait_ms": 1000, "max_concurrent_calls": 1, "max_queued_calls": 1}
                }
            })).unwrap()),
            thread: None,
        }
    }

    #[gpui_kit::test]
    fn workspace_publications_enable_draft_and_existing_composer_actions(cx: &mut TestAppContext) {
        use pioneer_client::{
            authorization::AuthorizationProjectionAcceptance,
            core::ClientMutationAuthority,
            gateway::{
                identity_authorization::IdentityAuthorizationPublication,
                session_controller::GatewaySessionPublication,
            },
            state::{
                client_state::{GatewayConnectionState, GatewayStatusLevel},
                reducers::{GatewayStatusProjection, GatewayStatusTextUpdate},
            },
        };
        fn publish<T: serde::Serialize + Send + Sync + 'static>(
            client: &ClientCore,
            authority: &ClientMutationAuthority,
            scope: ClientScope,
            payload: T,
        ) {
            use pioneer_client::core::{ClientRevisions, ClientTransitionOutcome, ScopedRevision};
            let previous = client
                .snapshot(&scope)
                .map(|p| p.revisions())
                .unwrap_or_default();
            let revisions = ClientRevisions::new(
                previous.domain(),
                previous.presentation(),
                previous.content(),
                ScopedRevision::new(previous.scoped().get() + 1),
            );
            assert_eq!(
                client
                    .publish(authority, scope, revisions, Arc::new(payload), vec![])
                    .outcome(),
                ClientTransitionOutcome::Changed
            );
        }
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        crate::test_support::install_thread_timeline(&client, "a", "row");
        client.remember_thread_draft("workspace", Some("a".into()));
        assert_eq!(
            client.thread_workspace_draft("workspace").as_deref(),
            Some("a")
        );
        client.composer_intent(ComposerIntent::Open {
            thread_id: "a".into(),
            defaults: Default::default(),
        });
        let (registrar, deliver) = crate::test_support::binding_router(client.clone());
        let screen_binding = ThreadBindings::new(registrar.clone(), "a", vec![]);
        let composer_binding = ThreadBindings::new(registrar, "a", vec![]);
        deliver();
        let (root, cx) = cx.add_window_view(|window, cx| {
            let ports = Arc::new(crate::test_support::ThreadPorts);
            let screen = TimelineView::new(
                client.clone(),
                "a".into(),
                screen_binding.clone(),
                ports.clone(),
                ports.clone(),
                1,
                window,
                cx,
            );
            let composer = ComposerView::new(
                client.clone(),
                "a".into(),
                composer_binding.clone(),
                screen.downgrade(),
                ports,
                Arc::new(Audio(AtomicUsize::new(0))),
                1,
                window,
                cx,
            );
            let host = cx.new(|_| Host {
                composer: Some(composer),
                screen,
            });
            Root::new(host, window, cx)
        });
        cx.run_until_parked();
        let host = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<Host>().unwrap()
        });
        let composer = host.read_with(cx, |host, _| host.composer.clone().unwrap());
        let authority = ClientMutationAuthority::for_test();
        let publish_identity = |snapshot| {
            let mut identity = IdentityAuthorizationPublication::default();
            assert_eq!(
                identity.capabilities.accept(snapshot),
                AuthorizationProjectionAcceptance::Accepted
            );
            publish(
                &client,
                &authority,
                ClientScope::Administration { workspace_id: None },
                identity,
            );
        };
        let mut session = GatewaySessionPublication::default();
        session.status = Some(GatewayStatusProjection {
            status: GatewayStatusTextUpdate::KeepExisting,
            status_level: GatewayStatusLevel::Neutral,
            connection_state: GatewayConnectionState::Connected,
            clear_gateway_error: false,
        });
        publish(&client, &authority, ClientScope::Session, session);
        // Another workspace must not grant rights to the mounted thread.
        publish_identity(workspace_capabilities("other"));
        deliver();
        cx.run_until_parked();
        composer.read_with(cx, |view, _| {
            assert!(!view.principal_presentation_capabilities().can_use_providers);
            assert!(!view.can_start_active_thread_agent_presentation());
            assert!(!view.active_artifact_presentation_policy().can_attach);
        });
        publish_identity(workspace_capabilities("workspace"));
        deliver();
        cx.run_until_parked();
        composer.read_with(cx, |view, _| {
            let rights = view.principal_presentation_capabilities();
            assert!(rights.can_use_providers && rights.can_use_cli_runtimes);
            assert!(rights.can_use_skills && rights.can_use_mcp);
            assert!(view.can_start_active_thread_agent_presentation());
            assert!(view.active_artifact_presentation_policy().can_attach);
        });
        host.read_with(cx, |host, cx| {
            assert!(
                host.screen
                    .read(cx)
                    .principal_presentation_capabilities()
                    .can_use_mcp
            )
        });
        // Once promoted, attachment/start rights come from the thread scope.
        client.remember_thread_draft("workspace", None);
        let mut snapshot = workspace_capabilities("workspace");
        snapshot.thread = Some(serde_json::from_value(serde_json::json!({
            "workspace_id": "workspace", "thread_id": "a",
            "capabilities": {
                "can_read": true, "can_write": true, "can_edit_own_message": false,
                "can_delete_own_message": false, "can_start_turn": true,
                "can_observe_agent_execution": false, "can_cancel_agent_execution": false,
                "can_resume_agent_execution": false, "can_steer_agent_execution": false,
                "can_observe_agent_requests": false, "can_respond_to_agent_requests": false,
                "can_control_cli_runtime": false, "can_create_task": false, "can_review_tasks": false,
                "can_cancel_tasks": false, "can_read_artifacts": true, "can_write_artifacts": true,
                "can_bind_artifacts": true, "can_read_agents_document": false,
                "can_manage_agents_document": false, "can_manage": false,
                "can_manage_private_participants": false, "can_move": false
            }
        })).unwrap());
        authority.accept_thread_capabilities_for_test(&client, snapshot.clone());
        deliver();
        cx.run_until_parked();
        composer.read_with(cx, |view, _| {
            assert!(view.principal_presentation_capabilities().can_use_skills);
            assert!(view.can_start_active_thread_agent_presentation());
            assert!(view.active_artifact_presentation_policy().can_attach);
        });
        let scope = snapshot.thread.as_mut().unwrap();
        scope.capabilities.can_start_turn = false;
        scope.capabilities.can_bind_artifacts = false;
        authority.accept_thread_capabilities_for_test(&client, snapshot);
        deliver();
        cx.run_until_parked();
        composer.read_with(cx, |view, _| {
            assert!(!view.can_start_active_thread_agent_presentation());
            assert!(!view.active_artifact_presentation_policy().can_attach);
        });
        publish(
            &client,
            &authority,
            ClientScope::Administration { workspace_id: None },
            IdentityAuthorizationPublication::default(),
        );
        deliver();
        cx.run_until_parked();
        composer.read_with(cx, |view, _| {
            assert!(!view.principal_presentation_capabilities().can_use_providers);
            assert!(!view.principal_presentation_capabilities().can_use_skills);
            assert!(!view.principal_presentation_capabilities().can_use_mcp);
        });
    }

    #[gpui_kit::test]
    fn retained_input_publishes_one_edit_accepts_controlled_updates_without_echo_and_drops(
        cx: &mut TestAppContext,
    ) {
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        crate::test_support::install_thread_timeline(&client, "a", "row");
        pioneer_client::core::ClientMutationAuthority::for_test()
            .accept_thread_capabilities_for_test(&client, writable_thread_capabilities());
        client.composer_intent(ComposerIntent::Open {
            thread_id: "a".into(),
            defaults: Default::default(),
        });
        let (registrar, deliver) = crate::test_support::binding_router(client.clone());
        let screen_binding = ThreadBindings::new(registrar.clone(), "a", vec![]);
        let composer_binding = ThreadBindings::new(registrar, "a", vec![]);
        deliver();
        let audio = Arc::new(Audio(AtomicUsize::new(0)));
        let (root, cx) = cx.add_window_view(|window, cx| {
            let ports = Arc::new(crate::test_support::ThreadPorts);
            let screen = TimelineView::new(
                client.clone(),
                "a".into(),
                screen_binding.clone(),
                ports.clone(),
                ports.clone(),
                1,
                window,
                cx,
            );
            let composer = ComposerView::new(
                client.clone(),
                "a".into(),
                composer_binding.clone(),
                screen.downgrade(),
                ports,
                audio.clone(),
                1,
                window,
                cx,
            );
            let host = cx.new(|_| Host {
                composer: Some(composer),
                screen,
            });
            Root::new(host, window, cx)
        });
        cx.run_until_parked();
        let host = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<Host>().unwrap()
        });
        let composer = host.read_with(cx, |host, _| host.composer.clone().unwrap());
        let input = composer.read_with(cx, |view, _| view.composer_state.clone());
        let before = client.composer_snapshot("a").unwrap();
        cx.update(|window, cx| input.update(cx, |state, cx| state.focus(window, cx)));
        cx.run_until_parked();
        cx.simulate_input("x");
        cx.run_until_parked();
        let typed = client.composer_snapshot("a").unwrap();
        assert_eq!(typed.draft().text, "x");
        assert_eq!(typed.revision(), before.revision() + 1);
        deliver();
        cx.run_until_parked();
        assert!(Arc::ptr_eq(&typed, &client.composer_snapshot("a").unwrap()));
        client.composer_intent(ComposerIntent::EditText {
            thread_id: "a".into(),
            draft_id: typed.draft_id(),
            text: "controlled".into(),
        });
        let controlled = client.composer_snapshot("a").unwrap();
        deliver();
        cx.run_until_parked();
        assert_eq!(
            input.read_with(cx, |input, _| input.value().to_string()),
            "controlled"
        );
        assert!(Arc::ptr_eq(
            &controlled,
            &client.composer_snapshot("a").unwrap()
        ));
        let file = composer
            .update(cx, |view, _| {
                view.begin_operation(
                    pioneer_client::composer::store::ComposerOperationKind::PickFiles,
                )
            })
            .unwrap();
        let weak_input = input.downgrade();
        let weak_composer = composer.downgrade();
        drop(input);
        drop(composer);
        let retirements = audio.0.load(Ordering::SeqCst);
        host.update(cx, |host, cx| {
            host.composer.take();
            cx.notify();
        });
        cx.run_until_parked();
        assert!(weak_composer.upgrade().is_none());
        // The platform text handler is replaced at the next framework frame.
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        assert!(weak_input.upgrade().is_none());
        assert!(audio.0.load(Ordering::SeqCst) > retirements);
        let retired = client.composer_snapshot("a").unwrap();
        assert_eq!(retired.operation().unwrap().identity, file.identity);
        assert_eq!(
            retired.operation().unwrap().status,
            pioneer_client::composer::store::ComposerOperationStatus::Cancelled
        );
        assert!(!client.complete_composer_operation(
            file.identity,
            pioneer_client::composer::store::ComposerOperationCompletion::FilesSelected {
                attachments: vec![]
            }
        ));
        assert!(
            composer_binding
                .publication(&ClientScope::Composer {
                    thread_id: "a".into()
                })
                .is_none()
        );
        deliver();
        cx.run_until_parked();
        assert!(weak_composer.upgrade().is_none());
        assert!(
            host.read_with(cx, |host, _| host.screen.downgrade())
                .upgrade()
                .is_some()
        );
    }

    #[gpui_kit::test]
    fn ime_marked_composition_survives_non_composer_publication(cx: &mut TestAppContext) {
        use gpui_kit::EntityInputHandler as _;
        use pioneer_client::{
            core::{
                ClientMutationAuthority, ClientRevisions, ClientTransitionOutcome, ScopedRevision,
            },
            gateway::session_controller::GatewaySessionPublication,
            state::{
                client_state::{GatewayConnectionState, GatewayStatusLevel},
                reducers::{GatewayStatusProjection, GatewayStatusTextUpdate},
            },
        };
        fn publish_session_connected(client: &ClientCore, authority: &ClientMutationAuthority) {
            let scope = ClientScope::Session;
            let previous = client
                .snapshot(&scope)
                .map(|p| p.revisions())
                .unwrap_or_default();
            let revisions = ClientRevisions::new(
                previous.domain(),
                previous.presentation(),
                previous.content(),
                ScopedRevision::new(previous.scoped().get() + 1),
            );
            let mut session = GatewaySessionPublication::default();
            session.status = Some(GatewayStatusProjection {
                status: GatewayStatusTextUpdate::KeepExisting,
                status_level: GatewayStatusLevel::Neutral,
                connection_state: GatewayConnectionState::Connected,
                clear_gateway_error: false,
            });
            assert_eq!(
                client
                    .publish(authority, scope, revisions, Arc::new(session), vec![])
                    .outcome(),
                ClientTransitionOutcome::Changed
            );
        }
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        crate::test_support::install_thread_timeline(&client, "a", "row");
        pioneer_client::core::ClientMutationAuthority::for_test()
            .accept_thread_capabilities_for_test(&client, writable_thread_capabilities());
        client.composer_intent(ComposerIntent::Open {
            thread_id: "a".into(),
            defaults: Default::default(),
        });
        let (registrar, deliver) = crate::test_support::binding_router(client.clone());
        let screen_binding = ThreadBindings::new(registrar.clone(), "a", vec![]);
        let composer_binding = ThreadBindings::new(registrar, "a", vec![]);
        deliver();
        let (root, cx) = cx.add_window_view(|window, cx| {
            let ports = Arc::new(crate::test_support::ThreadPorts);
            let screen = TimelineView::new(
                client.clone(),
                "a".into(),
                screen_binding.clone(),
                ports.clone(),
                ports.clone(),
                1,
                window,
                cx,
            );
            let composer = ComposerView::new(
                client.clone(),
                "a".into(),
                composer_binding.clone(),
                screen.downgrade(),
                ports,
                Arc::new(Audio(AtomicUsize::new(0))),
                1,
                window,
                cx,
            );
            let host = cx.new(|_| Host {
                composer: Some(composer),
                screen,
            });
            Root::new(host, window, cx)
        });
        cx.run_until_parked();
        let host = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<Host>().unwrap()
        });
        let composer = host.read_with(cx, |host, _| host.composer.clone().unwrap());
        let input = composer.read_with(cx, |view, _| view.composer_state.clone());
        cx.update(|window, cx| input.update(cx, |state, cx| state.focus(window, cx)));
        cx.simulate_input("hello");
        deliver();
        cx.run_until_parked();
        assert_eq!(client.composer_snapshot("a").unwrap().draft().text, "hello");

        // The platform IME delivers marked text for an in-flight pinyin
        // composition. Marked edits never emit InputEvent::Change, so the
        // draft stays behind the buffer until the composition commits.
        cx.update(|window, cx| {
            input.update(cx, |state, cx| {
                state.replace_and_mark_text_in_range(None, "ni", Some(2..2), window, cx);
            });
        });
        let mut marked_start: Option<usize> = None;
        cx.update(|window, cx| {
            input.update(cx, |state, cx| {
                assert_eq!(state.value().to_string(), "helloni");
                marked_start = state.marked_text_range(window, cx).map(|r| r.start);
            });
        });
        assert!(
            marked_start.is_some(),
            "composition must be active before the publication lands"
        );

        // Any watched publication changes mid-composition (session status,
        // streaming timeline, presence) and wakes the owner binding task.
        let authority = ClientMutationAuthority::for_test();
        publish_session_connected(&client, &authority);
        deliver();
        cx.run_until_parked();

        let value_after = input.read_with(cx, |state, _| state.value().to_string());
        assert_eq!(
            value_after, "helloni",
            "an unrelated publication must not rewrite the buffer mid-composition"
        );
        let mut marked_after: Option<usize> = None;
        cx.update(|window, cx| {
            input.update(cx, |state, cx| {
                marked_after = state.marked_text_range(window, cx).map(|r| r.start);
            });
        });
        assert_eq!(
            marked_after, marked_start,
            "the composition must survive the publication update"
        );
    }
    mod interaction {
        // A glob import would shadow the Rust #[test] emitted by GPUI's macro.
        use super::super::{ComposerView, ThreadBindings, TimelineView};
        use super::writable_thread_capabilities;
        use crate::ports::{
            ThreadAudioCompletion, ThreadAudioError, ThreadAudioPort, ThreadAudioRequest,
            ThreadPresentationOperation,
        };
        use gpui_kit::component::{Root, input::TextareaState};
        use gpui_kit::test::TestWindowExt;
        use gpui_kit::{
            AppContext, Context, Entity, EntityInputHandler, IntoElement, ParentElement, Render,
            Styled, TestAppContext, VisualTestContext, Window, div,
        };
        use pioneer_client::{
            composer::{
                state_machine::ComposerDomainState,
                store::{
                    ComposerIntent, ComposerOperationIdentity, ComposerOperationKind,
                    ComposerOperationStatus,
                },
            },
            core::{
                ClientCore, ClientMutationAuthority, ClientRevisions, ClientScope,
                ClientTransitionOutcome, ScopedRevision,
            },
            gateway::session_controller::GatewaySessionPublication,
            state::{
                client_state::{GatewayConnectionState, GatewayStatusLevel},
                reducers::{GatewayStatusProjection, GatewayStatusTextUpdate},
            },
            timeline::{semantic::TopLevelPageMergeMode, types::ThreadMode},
        };
        use serde_json::json;
        use std::sync::{Arc, Mutex};

        struct Host {
            composer: Entity<ComposerView>,
            _screen: Entity<TimelineView>,
        }

        impl Render for Host {
            fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
                div().size_full().child(self.composer.clone())
            }
        }

        struct Fixture<'a> {
            client: Arc<ClientCore>,
            composer: Entity<ComposerView>,
            input: Entity<TextareaState>,
            deliver: Box<dyn Fn()>,
            cx: &'a mut VisualTestContext,
            _root: Entity<Root>,
        }

        impl<'a> Fixture<'a> {
            fn new(cx: &'a mut TestAppContext) -> Self {
                cx.update(gpui_kit::init);
                let client = Arc::new(ClientCore::new());
                let authority = ClientMutationAuthority::for_test();
                authority
                .accept_identity_for_test(
                    &client,
                    serde_json::from_value(json!({
                        "gateway": {"id": "G00000000000000000001"},
                        "principal": {"id": "P00000000000000000001", "kind": "user",
                            "display_name": "Alice", "nickname": "alice"},
                        "device": {"id": "D00000000000000000001", "installation_id": "synthetic",
                            "display_name": "Test", "client_kind": "desktop", "status": "active"},
                        "session": {"id": "S00000000000000000001", "device_id": "D00000000000000000001",
                            "token_family_id": "F00000000000000000001", "status": "active",
                            "refresh_generation": 1, "refresh_expires_at_unix": 1000}
                    }))
                    .unwrap(),
                )
                .unwrap();
                let capabilities = writable_thread_capabilities();
                let ticket = client.current_auth_ticket();
                assert_eq!(
                    client.accept_authorization_projection(
                        ticket.0,
                        ticket.1,
                        capabilities.clone()
                    ),
                    pioneer_client::authorization::AuthorizationProjectionAcceptance::Accepted
                );
                // The first authorization revision fences protected thread data.
                // Load this fixture's thread and timeline in the accepted epoch.
                crate::test_support::install_thread_timeline(&client, "a", "original message");
                client.apply_thread_timeline_page(
                serde_json::from_value(json!({
                    "workspaceId": "workspace", "threadId": "a", "projectionVersion": 2,
                    "blocks": [{"workspaceId": "workspace", "threadId": "a", "blockId": "message",
                        "turnId": "turn", "sortKey": "1", "kind": {
                            "kind": "user_message", "itemId": "item", "text": "original message",
                            "mode": "Message", "revision": 1,
                            "author": {"actor": {"kind": "principal", "id": "P00000000000000000001"},
                                "display_name": "Alice", "nickname": "alice"}
                        }}],
                    "page": {"hasMoreBefore": false, "hasMoreAfter": false}
                }))
                .unwrap(),
                TopLevelPageMergeMode::Reset,
            );
                authority.accept_thread_capabilities_for_test(&client, capabilities);
                publish_connection(&client, GatewayConnectionState::Connected);
                Self::mount(cx, client, "a", 1)
            }

            fn mount(
                cx: &'a mut TestAppContext,
                client: Arc<ClientCore>,
                composer_key: &str,
                mount: u64,
            ) -> Self {
                client.composer_intent(ComposerIntent::Open {
                    thread_id: composer_key.into(),
                    defaults: ComposerDomainState {
                        selected_mode: ThreadMode::Message,
                        mode_manually_selected: true,
                        ..Default::default()
                    },
                });
                assert_eq!(
                    client
                        .composer_snapshot(composer_key)
                        .unwrap()
                        .authorization_fingerprint(),
                    Some("synthetic-policy"),
                    "fixture thread must be loaded after the authorization fence"
                );
                let (registrar, deliver) = crate::test_support::binding_router(client.clone());
                let screen_binding =
                    ThreadBindings::for_composer(registrar.clone(), "a", composer_key, vec![]);
                let composer_binding =
                    ThreadBindings::for_composer(registrar, "a", composer_key, vec![]);
                deliver();
                let (root, cx) = cx.add_window_view(|window, cx| {
                    let ports = Arc::new(crate::test_support::ThreadPorts);
                    let screen = TimelineView::new(
                        client.clone(),
                        "a".into(),
                        screen_binding,
                        ports.clone(),
                        ports.clone(),
                        mount,
                        window,
                        cx,
                    );
                    let composer = ComposerView::new(
                        client.clone(),
                        "a".into(),
                        composer_binding,
                        screen.downgrade(),
                        ports.clone(),
                        ports,
                        mount,
                        window,
                        cx,
                    );
                    let host = cx.new(|_| Host {
                        composer,
                        _screen: screen,
                    });
                    Root::new(host, window, cx)
                });
                let host = root.read_with(cx, |root, _| {
                    root.view().clone().downcast::<Host>().unwrap()
                });
                let composer = host.read_with(cx, |host, _| host.composer.clone());
                let input = composer.read_with(cx, |view, _| view.composer_state.clone());
                cx.update(|window, cx| input.update(cx, |state, cx| state.focus(window, cx)));
                cx.run_until_parked();
                assert!(
                    client
                        .composer_snapshot(composer_key)
                        .unwrap()
                        .authorization_fingerprint()
                        .is_some()
                );
                Self {
                    client,
                    composer,
                    input,
                    deliver: Box::new(deliver),
                    cx,
                    _root: root,
                }
            }

            // Native text callbacks flush Change events without running the asynchronous
            // binding task. This lets the regression test control publication ordering.
            fn type_text(&mut self, text: &str) {
                self.cx.update(|window, cx| {
                    self.input.update(cx, |state, cx| {
                        state.replace_text_in_range(None, text, window, cx);
                    });
                });
            }

            fn press(&mut self, key: &str) {
                // Kit dispatches command keys without simulated IME text insertion.
                // Do not drain the executor here: a successful Enter queues a send task.
                // These UI tests inspect its immutable operation plan before any I/O.
                self.cx.update(|window, cx| {
                    window.press(key, cx);
                });
            }

            fn synchronize(&mut self) {
                (self.deliver)();
                self.cx.run_until_parked();
            }

            // Deliver real committed publications in a chosen batch, leaving
            // other scopes queued in the router to exercise delayed echoes.
            fn deliver_composer_scopes(&mut self, scopes: &[ClientScope]) {
                use pioneer_desktop_foundation::ClientPublicationSink;
                for scope in scopes {
                    let publication = self.client.snapshot(scope).unwrap();
                    self.composer.read_with(self.cx, |view, _| {
                        view.thread_bindings.publish(publication);
                    });
                }
                self.cx.run_until_parked();
            }

            fn update_thread_metadata(&self) {
                let previous_revision = self.client.thread_snapshot("a").unwrap().revision();
                let mut thread = self
                    .client
                    .thread_snapshot("a")
                    .unwrap()
                    .coordinator()
                    .thread()
                    .unwrap()
                    .clone();
                thread.updated_at += 1;
                thread.preview = format!("metadata revision {}", thread.updated_at);
                self.client.upsert_thread(thread);
                assert!(self.client.thread_snapshot("a").unwrap().revision() > previous_revision);
            }

            fn observe_composer(
                &mut self,
            ) -> (std::rc::Rc<std::cell::Cell<usize>>, gpui_kit::Subscription) {
                let notifications = std::rc::Rc::new(std::cell::Cell::new(0));
                let observed = notifications.clone();
                let subscription = self.cx.update(|_, cx| {
                    cx.observe(&self.composer, move |_, _| {
                        observed.set(observed.get() + 1);
                    })
                });
                (notifications, subscription)
            }

            fn assert_editor(&self, text: &str, cursor: usize) {
                self.input.read_with(self.cx, |input, _| {
                    assert_eq!(input.value().as_str(), text);
                    assert_eq!(input.cursor(), cursor);
                });
            }

            fn assert_no_submission(&self) {
                assert!(
                    self.client
                        .composer_snapshot("a")
                        .unwrap()
                        .operation()
                        .is_none()
                );
                self.composer
                    .read_with(self.cx, |view, _| assert!(view.send_operation.is_none()));
            }

            fn start_edit(&mut self) {
                let draft = self.client.composer_snapshot("a").unwrap();
                assert_eq!(
                    self.client
                        .composer_intent(ComposerIntent::StartMessageEdit {
                            thread_id: "a".into(),
                            draft_id: draft.draft_id(),
                            turn_id: "turn".into(),
                        })
                        .outcome(),
                    ClientTransitionOutcome::Changed
                );
                self.synchronize();
                assert!(
                    self.client
                        .composer_snapshot("a")
                        .unwrap()
                        .message_edit()
                        .is_some()
                );
            }
        }

        impl Drop for Fixture<'_> {
            fn drop(&mut self) {
                // Cancel the queued preparation future before the test executor can run
                // it. No transport/controller workers are started by this fixture.
                self.composer.update(self.cx, |view, _| {
                    view.send_task.take();
                });
            }
        }

        fn publish_connection(client: &ClientCore, connection_state: GatewayConnectionState) {
            let mut session = GatewaySessionPublication::default();
            session.status = Some(GatewayStatusProjection {
                status: GatewayStatusTextUpdate::KeepExisting,
                status_level: GatewayStatusLevel::Neutral,
                connection_state,
                clear_gateway_error: false,
            });
            publish_session(client, session);
        }

        fn publish_session(client: &ClientCore, session: GatewaySessionPublication) {
            let previous = client
                .snapshot(&ClientScope::Session)
                .map(|p| p.revisions())
                .unwrap_or_default();
            assert_eq!(
                client
                    .publish(
                        &ClientMutationAuthority::for_test(),
                        ClientScope::Session,
                        ClientRevisions::new(
                            previous.domain(),
                            previous.presentation(),
                            previous.content(),
                            ScopedRevision::new(previous.scoped().get() + 1)
                        ),
                        Arc::new(session),
                        vec![],
                    )
                    .outcome(),
                ClientTransitionOutcome::Changed
            );
        }

        #[gpui_kit::test]
        fn thread_metadata_is_quiet_and_mixed_batch_keeps_notification(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.type_text("message");
            fixture.synchronize();
            let (notifications, _observer) = fixture.observe_composer();
            let thread = ClientScope::Thread {
                thread_id: "a".into(),
            };
            for _ in 0..2 {
                fixture.update_thread_metadata();
                fixture.deliver_composer_scopes(&[thread.clone()]);
                assert_eq!(notifications.get(), 0);
                fixture.assert_editor("message", 7);
                fixture.composer.update(fixture.cx, |view, cx| {
                    assert!(view.can_submit_message(cx));
                });
            }
            fixture.update_thread_metadata();
            let mut session = (*fixture.client.gateway_session()).clone();
            // Status level is not a Composer input. Mixed batches must notify
            // even when their effective Composer inputs are unchanged.
            session.status.as_mut().unwrap().status_level = GatewayStatusLevel::Degraded;
            publish_session(&fixture.client, session);
            fixture.deliver_composer_scopes(&[thread.clone(), ClientScope::Session]);
            assert!(notifications.get() > 0, "unchanged mixed batch must notify");
            notifications.set(0);
            fixture.update_thread_metadata();
            publish_connection(&fixture.client, GatewayConnectionState::Reconnecting);
            fixture.deliver_composer_scopes(&[thread.clone(), ClientScope::Session]);
            assert!(notifications.get() > 0, "mixed batch must notify");
            fixture.composer.update(fixture.cx, |view, cx| {
                assert!(!view.can_submit_message(cx));
            });
            // A conservative synchronization must also advance the baseline.
            notifications.set(0);
            fixture.update_thread_metadata();
            fixture.deliver_composer_scopes(&[thread]);
            assert_eq!(notifications.get(), 0);
        }

        #[gpui_kit::test]
        fn thread_metadata_stays_quiet_across_composer_mode_changes(cx: &mut TestAppContext) {
            use pioneer_client::composer::state_machine::ComposerDomainAction;
            let mut fixture = Fixture::new(cx);
            let (notifications, _observer) = fixture.observe_composer();
            let thread = ClientScope::Thread {
                thread_id: "a".into(),
            };
            for mode in [
                ThreadMode::Chat,
                ThreadMode::Image,
                ThreadMode::Agent,
                ThreadMode::Chat,
            ] {
                let draft = fixture.client.composer_snapshot("a").unwrap();
                fixture.client.composer_intent(ComposerIntent::Domain {
                    thread_id: "a".into(),
                    draft_id: draft.draft_id(),
                    action: ComposerDomainAction::SetModeFromUser { mode },
                });
                fixture.synchronize();
                fixture.composer.read_with(fixture.cx, |view, _| {
                    let inputs = view.thread_inputs().expect("synchronized composer");
                    assert!(inputs.catalog_revision.is_none());
                });
                notifications.set(0);
                fixture.update_thread_metadata();
                fixture.deliver_composer_scopes(std::slice::from_ref(&thread));
                assert_eq!(notifications.get(), 0, "metadata update in {mode:?}");
            }
        }

        #[gpui_kit::test]
        fn thread_only_turn_and_cli_target_changes_keep_composer_actions_current(
            cx: &mut TestAppContext,
        ) {
            use pioneer_client::{
                composer::state_machine::ComposerDomainAction, conversation::ConversationEvent,
            };
            let mut fixture = Fixture::new(cx);
            let draft = fixture.client.composer_snapshot("a").unwrap();
            for action in [
                ComposerDomainAction::SetModeFromUser {
                    mode: ThreadMode::Chat,
                },
                ComposerDomainAction::SetModelSelectionFromUser {
                    provider: Some("synthetic-provider".into()),
                    model: Some("synthetic-model".into()),
                    capability_target: None,
                },
            ] {
                fixture.client.composer_intent(ComposerIntent::Domain {
                    thread_id: "a".into(),
                    draft_id: draft.draft_id(),
                    action,
                });
            }
            let mut capabilities = fixture
                .client
                .thread_capability_snapshot("a")
                .unwrap()
                .snapshot
                .clone()
                .unwrap();
            capabilities
                .thread
                .as_mut()
                .unwrap()
                .capabilities
                .can_cancel_agent_execution = true;
            ClientMutationAuthority::for_test()
                .accept_thread_capabilities_for_test(&fixture.client, capabilities);
            fixture
                .client
                .confirm_selected_model_for_test("a", "workspace");
            fixture.type_text("next message");
            fixture.synchronize();
            fixture
                .composer
                .update(fixture.cx, |view, cx| assert!(view.can_submit_message(cx)));
            let (notifications, _observer) = fixture.observe_composer();
            let thread = ClientScope::Thread {
                thread_id: "a".into(),
            };
            for (turn_id, status) in [("completed", "Completed"), ("cancelled", "Interrupted")] {
                notifications.set(0);
                fixture.client.apply_thread_conversation_event(
                    "workspace",
                    ConversationEvent::LocalTurnStartRequested {
                        thread_id: "a".into(),
                        turn_id: turn_id.into(),
                        pending_request_id: format!("request-{turn_id}"),
                        mode: ThreadMode::Chat,
                        user_text: "running".into(),
                        attachments: vec![],
                    },
                    None,
                );
                fixture.deliver_composer_scopes(&[thread.clone()]);
                assert!(notifications.get() > 0);
                fixture.composer.update(fixture.cx, |view, cx| {
                    assert!(!view.can_submit_message(cx));
                    assert!(view.active_thread_snapshot().can_request_turn_cancel(true));
                    assert!(view.can_cancel_active_thread_agent_presentation());
                });
                // A CLI binding can appear without changing the active turn ID.
                notifications.set(0);
                fixture.client.set_thread_cli_binding(
                    "a",
                    Some(
                        serde_json::from_value(json!({
                            "workspace_id": "workspace", "thread_id": "a", "runtime_id": "runtime",
                            "runtime_kind": "codex", "status": "active"
                        }))
                        .unwrap(),
                    ),
                );
                fixture.deliver_composer_scopes(&[thread.clone()]);
                assert!(notifications.get() > 0);
                notifications.set(0);
                fixture.client.set_thread_cli_binding("a", None);
                fixture.deliver_composer_scopes(&[thread.clone()]);
                assert!(notifications.get() > 0);
                notifications.set(0);
                fixture.client.apply_thread_conversation_event(
                    "workspace",
                    ConversationEvent::LocalTurnCancelRequested {
                        thread_id: "a".into(),
                        turn_id: turn_id.into(),
                    },
                    None,
                );
                fixture.deliver_composer_scopes(&[thread.clone()]);
                assert!(notifications.get() > 0);
                fixture.composer.update(fixture.cx, |view, cx| {
                    assert!(view.active_thread_snapshot().is_cancelling_turn());
                    assert!(!view.active_thread_snapshot().can_request_turn_cancel(true));
                    assert!(!view.can_submit_message(cx));
                });
                notifications.set(0);
                // Accept a real terminal turn snapshot, including its permission profile.
                let policy: serde_json::Map<String, serde_json::Value> = [
                    "default_behavior",
                    "file_read",
                    "file_write",
                    "shell_command",
                    "network",
                    "mcp_read",
                    "mcp_write_or_unknown",
                    "dynamic_skill_tool",
                    "computer_use",
                    "task_subagent",
                    "memory_write",
                    "agent_action",
                ]
                .into_iter()
                .map(|key| (key.into(), json!("allow")))
                .collect();
                let turn = serde_json::from_value(json!({
                    "id": turn_id, "status": status, "mode": "Chat",
                    "permission_profile": {"mode": "full_access", "source": "defaulted", "effective_policy": policy}
                })).unwrap();
                let event = if status == "Completed" {
                    ConversationEvent::TurnCompleted {
                        thread_id: "a".into(),
                        turn,
                    }
                } else {
                    ConversationEvent::TurnFailed {
                        thread_id: "a".into(),
                        turn,
                    }
                };
                fixture
                    .client
                    .apply_thread_conversation_event("workspace", event, None);
                fixture.client.tick_thread_conversations();
                fixture.deliver_composer_scopes(&[thread.clone()]);
                assert!(notifications.get() > 0);
                fixture.composer.update(fixture.cx, |view, cx| {
                    assert!(!view.active_thread_snapshot().has_in_flight_turn());
                    assert!(view.can_submit_message(cx));
                });
            }
        }

        #[gpui_kit::test]
        fn thread_only_sync_preserves_ime_and_notifies_editor_repair(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.type_text("hello ");
            fixture.synchronize();
            fixture.cx.update(|window, cx| {
                fixture.input.update(cx, |state, cx| {
                    state.replace_and_mark_text_in_range(None, "world", Some(5..5), window, cx);
                });
            });
            let (notifications, _observer) = fixture.observe_composer();
            let thread = ClientScope::Thread {
                thread_id: "a".into(),
            };
            fixture.update_thread_metadata();
            fixture.deliver_composer_scopes(&[thread.clone()]);
            assert_eq!(notifications.get(), 0);
            fixture.assert_editor("hello world", 11);
            fixture.cx.update(|window, cx| {
                fixture.input.update(cx, |state, cx| {
                    assert!(state.marked_text_range(window, cx).is_some());
                    // A controlled child value can differ without changing the
                    // Client draft. Repair still needs a Composer notification.
                    state.set_value("temporary child value", window, cx);
                    assert!(state.marked_text_range(window, cx).is_none());
                });
            });
            notifications.set(0);
            fixture.update_thread_metadata();
            fixture.deliver_composer_scopes(&[thread]);
            assert!(notifications.get() > 0);
            fixture.assert_editor("hello ", 0);
            assert_eq!(
                fixture.client.composer_snapshot("a").unwrap().draft().text,
                "hello "
            );
        }

        #[gpui_kit::test]
        fn thread_only_sync_applies_a_new_draft_during_ime_and_terminal_send(
            cx: &mut TestAppContext,
        ) {
            use pioneer_client::composer::store::ComposerOperationCompletion;
            let mut fixture = Fixture::new(cx);
            fixture.type_text("message");
            fixture.synchronize();
            let plan = fixture.composer.update(fixture.cx, |view, _| {
                view.begin_operation(ComposerOperationKind::Send).unwrap()
            });
            fixture.client.complete_composer_operation(
                plan.identity,
                ComposerOperationCompletion::Failed {
                    message: "technical error".into(),
                },
            );
            let (notifications, _observer) = fixture.observe_composer();
            let thread = ClientScope::Thread {
                thread_id: "a".into(),
            };
            fixture.update_thread_metadata();
            // The Composer echo is deliberately still queued, but lifecycle
            // synchronization must consume the latest Client operation outcome.
            fixture.deliver_composer_scopes(&[thread.clone()]);
            assert!(notifications.get() > 0);
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert!(view.send_operation.is_none());
                assert_eq!(
                    view.composer_upload_error.as_deref(),
                    Some(t!("chat.composer.send_failed").as_ref())
                );
            });
            fixture.cx.update(|window, cx| {
                fixture.input.update(cx, |state, cx| {
                    state.replace_and_mark_text_in_range(None, "ime", Some(3..3), window, cx);
                });
            });
            let draft = fixture.client.composer_snapshot("a").unwrap();
            assert_eq!(
                fixture
                    .client
                    .composer_intent(ComposerIntent::StartMessageEdit {
                        thread_id: "a".into(),
                        draft_id: draft.draft_id(),
                        turn_id: "turn".into(),
                    })
                    .outcome(),
                ClientTransitionOutcome::Changed
            );
            notifications.set(0);
            fixture.update_thread_metadata();
            fixture.deliver_composer_scopes(&[thread]);
            assert!(notifications.get() > 0);
            fixture.assert_editor("original message", 0);
            fixture.cx.update(|window, cx| {
                fixture.input.update(cx, |state, cx| {
                    assert!(state.marked_text_range(window, cx).is_none());
                });
            });
        }

        #[gpui_kit::test]
        fn native_opening_cannot_promote_startup_inputs_without_connection_authority(
            cx: &mut TestAppContext,
        ) {
            const NAME: &str = "composer::owner::tests::interaction::native_opening_cannot_promote_startup_inputs_without_connection_authority";
            const CHILD: &str = "PIONEER_OPENING_NATIVE_OBSERVER_CHILD";
            const DONE: &str = "opening-native-observer-completed";
            if std::env::var(CHILD).ok().as_deref() != Some(NAME) {
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", NAME, "--test-threads=1", "--nocapture"])
                    .env(CHILD, NAME)
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{}",
                    String::from_utf8_lossy(&output.stderr)
                );
                assert!(
                    String::from_utf8_lossy(&output.stdout).contains(DONE),
                    "exact child must execute this fixture"
                );
                return;
            }
            // This existing fixture has native publications, not a live bound
            // socket/receipt. Startup inspection alone is therefore insufficient.
            pioneer_observability::set_telemetry_enabled(true);
            let mut fixture = Fixture::new(cx);
            fixture.client.navigate(
                pioneer_client::navigation::NavigationIntent::SelectThread {
                    workspace_id: Some("workspace".into()),
                    thread_id: Some("a".into()),
                },
                None,
            );
            fixture.synchronize();
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(
                    view.startup_outcome(),
                    Some(pioneer_observability::DesktopStartupOutcome::Ready)
                )
            });
            let evidence = fixture.client.opening_evidence("a").unwrap();
            assert!(!evidence.subscription_acknowledged);
            assert_eq!(evidence.composer_core, None);
            assert_eq!(
                evidence.native_inputs, None,
                "an applied startup projection cannot invent current connection authority"
            );
            assert_eq!(evidence.presentation_observed, None);
            fixture.client.shutdown();
            pioneer_observability::set_telemetry_enabled(false);
            println!("{DONE}");
        }

        #[gpui_kit::test]
        fn ready_composer_ignores_full_catalog_and_an_already_executing_turn(
            cx: &mut TestAppContext,
        ) {
            use pioneer_client::{
                composer::state_machine::ComposerDomainAction,
                conversation::ConversationEvent,
                gateway::session_controller::{StartupStage, StartupStageState},
                navigation::NavigationIntent,
            };
            use pioneer_observability::DesktopStartupOutcome;
            for mode in [ThreadMode::Chat, ThreadMode::Agent] {
                let mut fixture = Fixture::new(cx);
                fixture.client.navigate(
                    NavigationIntent::SelectThread {
                        workspace_id: Some("workspace".into()),
                        thread_id: Some("a".into()),
                    },
                    None,
                );
                let draft = fixture.client.composer_snapshot("a").unwrap();
                for action in [
                    ComposerDomainAction::SetModeFromUser { mode },
                    ComposerDomainAction::SetModelSelectionFromUser {
                        provider: Some("synthetic-provider".into()),
                        model: Some("synthetic-model".into()),
                        capability_target: None,
                    },
                ] {
                    fixture.client.composer_intent(ComposerIntent::Domain {
                        thread_id: "a".into(),
                        draft_id: draft.draft_id(),
                        action,
                    });
                }
                fixture
                    .client
                    .confirm_selected_model_for_test("a", "workspace");
                for catalog in [
                    None,
                    Some(StartupStageState::Pending),
                    Some(StartupStageState::Failed),
                    Some(StartupStageState::Succeeded),
                ] {
                    let mut session = (*fixture.client.gateway_session()).clone();
                    session.startup.stages.remove(&StartupStage::Provider);
                    if let Some(state) = catalog {
                        session.startup.stages.insert(StartupStage::Provider, state);
                    }
                    // The initial absent-catalog case already matches the fixture.
                    // ClientCore deduplicates equal payloads even at a new revision.
                    if session != *fixture.client.gateway_session() {
                        publish_session(&fixture.client, session);
                    }
                    assert_eq!(
                        fixture
                            .client
                            .gateway_session()
                            .startup
                            .stages
                            .get(&StartupStage::Provider)
                            .copied(),
                        catalog
                    );
                    fixture.synchronize();
                    fixture.composer.read_with(fixture.cx, |view, _| {
                        assert_eq!(view.startup_outcome(), Some(DesktopStartupOutcome::Ready))
                    });
                    assert!(
                        fixture
                            .client
                            .composer_snapshot("a")
                            .unwrap()
                            .draft()
                            .text
                            .is_empty()
                    );
                }
                fixture.client.apply_thread_conversation_event(
                    "workspace",
                    ConversationEvent::LocalTurnStartRequested {
                        thread_id: "a".into(),
                        turn_id: "active".into(),
                        pending_request_id: "request".into(),
                        mode,
                        user_text: "already submitted".into(),
                        attachments: vec![],
                    },
                    None,
                );
                fixture.synchronize();
                fixture.composer.update(fixture.cx, |view, cx| {
                    assert!(
                        !view
                            .active_thread_conversation()
                            .unwrap()
                            .can_submit_message()
                    );
                    assert!(!view.can_submit_message(cx));
                    assert_eq!(view.startup_outcome(), Some(DesktopStartupOutcome::Ready));
                });
            }
        }

        #[gpui_kit::test]
        fn ready_catalog_does_not_complete_a_composer_waiting_for_selected_cli(
            cx: &mut TestAppContext,
        ) {
            use pioneer_client::{
                composer::{
                    catalog::ComposerCatalogRequestState, state_machine::ComposerDomainAction,
                },
                gateway::session_controller::{StartupStage, StartupStageState},
                navigation::NavigationIntent,
                providers::{runtime::ProviderRuntimeRequestState, store::ProviderCollectionKey},
            };
            let mut fixture = Fixture::new(cx);
            fixture.client.navigate(
                NavigationIntent::SelectThread {
                    workspace_id: Some("workspace".into()),
                    thread_id: Some("a".into()),
                },
                None,
            );
            let draft = fixture.client.composer_snapshot("a").unwrap();
            for action in [
                ComposerDomainAction::SetModeFromUser {
                    mode: ThreadMode::Agent,
                },
                ComposerDomainAction::SetModelSelectionFromUser {
                    provider: Some("cli_runtime:codex".into()),
                    model: Some("model".into()),
                    capability_target: None,
                },
            ] {
                fixture.client.composer_intent(ComposerIntent::Domain {
                    thread_id: "a".into(),
                    draft_id: draft.draft_id(),
                    action,
                });
            }
            fixture
                .client
                .composer_intent(ComposerIntent::RetryRuntimeSelection {
                    thread_id: "a".into(),
                    draft_id: draft.draft_id(),
                });
            let mut session = (*fixture.client.gateway_session()).clone();
            session
                .startup
                .stages
                .insert(StartupStage::Provider, StartupStageState::Succeeded);
            publish_session(&fixture.client, session);
            fixture.synchronize();
            assert!(matches!(
                fixture
                    .client
                    .composer_snapshot("a")
                    .unwrap()
                    .runtime_selection()
                    .unwrap()
                    .request
                    .state,
                ComposerCatalogRequestState::Loading
            ));
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(view.startup_outcome(), None)
            });
            // The first three failed attempts retain Loading and schedule a
            // retry. Each completion helper fetches the owner's current request.
            for _ in 0..3 {
                ClientMutationAuthority::for_test().complete_provider_runtime_for_test(
                    &fixture.client,
                    "workspace",
                    Err(()),
                );
                fixture.synchronize();
                assert_eq!(
                    fixture
                        .client
                        .provider_runtime_snapshot("workspace")
                        .unwrap()
                        .request(),
                    &ProviderRuntimeRequestState::Loading
                );
                assert!(matches!(
                    fixture
                        .client
                        .composer_snapshot("a")
                        .unwrap()
                        .runtime_selection()
                        .unwrap()
                        .request
                        .state,
                    ComposerCatalogRequestState::Loading
                ));
                fixture.composer.read_with(fixture.cx, |view, _| {
                    assert_eq!(view.startup_outcome(), None)
                });
            }
            ClientMutationAuthority::for_test().complete_provider_runtime_for_test(
                &fixture.client,
                "workspace",
                Err(()),
            );
            assert_eq!(
                fixture
                    .client
                    .provider_runtime_snapshot("workspace")
                    .unwrap()
                    .request(),
                &ProviderRuntimeRequestState::Failed
            );
            assert!(matches!(
                fixture
                    .client
                    .composer_snapshot("a")
                    .unwrap()
                    .runtime_selection()
                    .unwrap()
                    .request
                    .state,
                ComposerCatalogRequestState::Failed { .. }
            ));
            fixture.synchronize();
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(
                    view.startup_outcome(),
                    Some(pioneer_observability::DesktopStartupOutcome::Degraded)
                );
            });
            assert!(
                fixture
                    .client
                    .provider_collection_snapshot(&ProviderCollectionKey::catalog("workspace"))
                    .is_none(),
                "readiness inspection cannot request the full catalog"
            );
        }

        #[gpui_kit::test]
        fn selected_runtime_waits_for_capabilities_and_native_application(cx: &mut TestAppContext) {
            use pioneer_client::providers::types::{RuntimeStatus, RuntimeSummary};
            use pioneer_client::{
                composer::state_machine::ComposerDomainAction, navigation::NavigationIntent,
            };
            use pioneer_observability::DesktopStartupOutcome;
            let mut fixture = Fixture::new(cx);
            fixture.client.navigate(
                NavigationIntent::SelectThread {
                    workspace_id: Some("workspace".into()),
                    thread_id: Some("a".into()),
                },
                None,
            );
            let draft = fixture.client.composer_snapshot("a").unwrap();
            for action in [
                ComposerDomainAction::SetModeFromUser {
                    mode: ThreadMode::Agent,
                },
                ComposerDomainAction::SetModelSelectionFromUser {
                    provider: Some("cli_runtime:codex".into()),
                    model: Some("model".into()),
                    capability_target: None,
                },
            ] {
                fixture.client.composer_intent(ComposerIntent::Domain {
                    thread_id: "a".into(),
                    draft_id: draft.draft_id(),
                    action,
                });
            }
            fixture
                .client
                .composer_intent(ComposerIntent::RetryRuntimeSelection {
                    thread_id: "a".into(),
                    draft_id: draft.draft_id(),
                });
            let authority = ClientMutationAuthority::for_test();
            let mut runtime: RuntimeSummary = serde_json::from_value(json!({"runtime_id":"codex", "kind":"codex", "display_name":"Codex", "enabled":true, "status":{"state":"initializing"}, "capabilities":pioneer_client::providers::types::RuntimeCapabilities::default()})).unwrap();
            authority.complete_provider_runtime_for_test(
                &fixture.client,
                "workspace",
                Ok(
                    serde_json::from_value(json!({"revision":1,"runtimes":[runtime.clone()]}))
                        .unwrap(),
                ),
            );
            fixture.synchronize();
            assert_eq!(
                fixture
                    .client
                    .provider_runtime_snapshot("workspace")
                    .unwrap()
                    .request(),
                &pioneer_client::providers::runtime::ProviderRuntimeRequestState::Ready
            );
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(view.startup_outcome(), None)
            });
            runtime.status = RuntimeStatus::Ready;
            runtime.capabilities.supports_threads = true;
            runtime.capabilities.supports_model_list = true;
            authority.provider_runtime_status_changed_for_test(
                &fixture.client,
                serde_json::from_value(json!({"workspace_id":"workspace","revision":2,"runtime":runtime,"removed":false})).unwrap(),
            );
            fixture
                .client
                .confirm_selected_model_for_test("a", "workspace");
            assert!(
                fixture
                    .client
                    .composer_snapshot("a")
                    .unwrap()
                    .selected_provider_ready()
            );
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(
                    view.startup_outcome(),
                    None,
                    "Ready must reach native inputs"
                )
            });
            fixture.synchronize();
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(view.startup_outcome(), Some(DesktopStartupOutcome::Ready))
            });
            // Diagnostic status alone must not invalidate a usable selection.
            runtime.status = RuntimeStatus::NeedsAuth;
            authority.provider_runtime_status_changed_for_test(
                &fixture.client,
                serde_json::from_value(json!({"workspace_id":"workspace","revision":3,"runtime":runtime,"removed":false})).unwrap(),
            );
            fixture.synchronize();
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(view.startup_outcome(), Some(DesktopStartupOutcome::Ready));
            });
            let selected = fixture.client.composer_snapshot("a").unwrap();
            assert_eq!(
                selected.domain().selected_provider.as_deref(),
                Some("cli_runtime:codex")
            );
            assert_eq!(selected.domain().selected_model.as_deref(), Some("model"));
            assert!(matches!(
                &fixture
                    .client
                    .provider_runtime_snapshot("workspace")
                    .unwrap()
                    .runtimes()[0]
                    .runtime()
                    .status,
                RuntimeStatus::NeedsAuth
            ));
            // Explicit disablement and removal still block this runtime.
            runtime.enabled = false;
            authority.provider_runtime_status_changed_for_test(
                &fixture.client,
                serde_json::from_value(json!({"workspace_id":"workspace","revision":4,"runtime":runtime,"removed":false})).unwrap(),
            );
            fixture.synchronize();
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(
                    view.startup_outcome(),
                    Some(DesktopStartupOutcome::SetupRequired)
                );
            });
            authority.provider_runtime_status_changed_for_test(
                &fixture.client,
                serde_json::from_value(json!({"workspace_id":"workspace","revision":5,"runtime":runtime,"removed":true})).unwrap(),
            );
            fixture.synchronize();
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(
                    view.startup_outcome(),
                    Some(DesktopStartupOutcome::SetupRequired)
                );
            });
        }

        #[gpui_kit::test]
        fn startup_observes_applied_empty_composer_and_rejects_old_scope(cx: &mut TestAppContext) {
            use pioneer_client::navigation::NavigationIntent;
            use pioneer_observability::DesktopStartupOutcome;
            let mut fixture = Fixture::new(cx);
            fixture.client.navigate(
                NavigationIntent::SelectThread {
                    workspace_id: Some("workspace".into()),
                    thread_id: Some("a".into()),
                },
                None,
            );
            fixture.synchronize();
            fixture.composer.update(fixture.cx, |view, cx| {
                assert_eq!(view.startup_outcome(), Some(DesktopStartupOutcome::Ready));
                assert!(
                    !view.can_submit_message(cx),
                    "empty content still disables Send"
                );
            });
            publish_connection(&fixture.client, GatewayConnectionState::Reconnecting);
            fixture.synchronize();
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(view.startup_outcome(), None)
            });
            publish_connection(&fixture.client, GatewayConnectionState::Connected);
            fixture.synchronize();
            fixture.client.navigate(
                NavigationIntent::SelectThread {
                    workspace_id: Some("other".into()),
                    thread_id: Some("b".into()),
                },
                None,
            );
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(view.startup_outcome(), None)
            });
        }

        #[gpui_kit::test]
        fn startup_waits_for_native_application_and_finishes_denied_scope(cx: &mut TestAppContext) {
            use pioneer_client::{
                composer::state_machine::ComposerDomainAction, navigation::NavigationIntent,
            };
            use pioneer_observability::DesktopStartupOutcome;
            let mut fixture = Fixture::new(cx);
            fixture.client.navigate(
                NavigationIntent::SelectThread {
                    workspace_id: Some("workspace".into()),
                    thread_id: Some("a".into()),
                },
                None,
            );
            fixture.synchronize();
            let draft = fixture.client.composer_snapshot("a").unwrap();
            // Message has no execution selection; configure the Agent fixture
            // explicitly instead of relying on history in a semantic-only page.
            for action in [
                ComposerDomainAction::SetModeFromUser {
                    mode: ThreadMode::Agent,
                },
                ComposerDomainAction::SetModelSelectionFromUser {
                    provider: Some("synthetic-provider".into()),
                    model: Some("synthetic-model".into()),
                    capability_target: None,
                },
            ] {
                fixture.client.composer_intent(ComposerIntent::Domain {
                    thread_id: "a".into(),
                    draft_id: draft.draft_id(),
                    action,
                });
            }
            fixture
                .client
                .confirm_selected_model_for_test("a", "workspace");
            assert!(
                fixture
                    .client
                    .composer_snapshot("a")
                    .unwrap()
                    .has_complete_model_selection()
            );
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(
                    view.startup_outcome(),
                    None,
                    "core publication has not reached native inputs"
                )
            });
            fixture.synchronize();
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(view.startup_outcome(), Some(DesktopStartupOutcome::Ready))
            });
            // The current authorization projection is changed through the existing fixture authority.
            let mut denied = fixture
                .client
                .thread_capability_snapshot("a")
                .unwrap()
                .snapshot
                .clone()
                .unwrap();
            denied.thread.as_mut().unwrap().capabilities.can_start_turn = false;
            ClientMutationAuthority::for_test()
                .accept_thread_capabilities_for_test(&fixture.client, denied);
            fixture.synchronize();
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(
                    view.startup_outcome(),
                    Some(DesktopStartupOutcome::Degraded)
                )
            });
        }

        #[derive(Default)]
        struct TerminalAudio {
            starts: Mutex<Vec<ThreadAudioRequest>>,
            finalized: Mutex<Vec<ComposerOperationIdentity>>,
            cancelled: Mutex<Vec<ComposerOperationIdentity>>,
        }
        impl ThreadAudioPort for TerminalAudio {
            fn start_capture(
                &self,
                request: ThreadAudioRequest,
                _: &mut gpui_kit::App,
            ) -> gpui_kit::Task<Result<ThreadAudioCompletion, ThreadAudioError>> {
                self.starts.lock().unwrap().push(request);
                gpui_kit::Task::ready(Ok(ThreadAudioCompletion::CaptureReady))
            }
            fn stop_recording(
                &self,
                _: &ThreadAudioRequest,
            ) -> Result<ThreadAudioCompletion, ThreadAudioError> {
                Ok(ThreadAudioCompletion::RecordingStopped)
            }
            fn finalize_capture(
                &self,
                request: ThreadAudioRequest,
                prepared: pioneer_client::composer::turn_prepare::PreparedVoiceComposerSnapshot,
                _: &mut gpui_kit::App,
            ) -> gpui_kit::Task<Result<ThreadAudioCompletion, ThreadAudioError>> {
                assert_eq!(
                    prepared.context.thread_id,
                    request.presentation().thread_id()
                );
                self.finalized
                    .lock()
                    .unwrap()
                    .push(request.plan().identity.clone());
                gpui_kit::Task::ready(Ok(ThreadAudioCompletion::Finalized))
            }
            fn cancel_capture(&self, request: &ThreadAudioRequest) {
                self.cancelled
                    .lock()
                    .unwrap()
                    .push(request.plan().identity.clone());
            }
            fn retire_mount(&self, _: &str, _: u64) {}
        }

        impl Fixture<'_> {
            fn start_voice(&mut self, audio: &Arc<TerminalAudio>) -> ComposerOperationIdentity {
                let voice = self
                    .composer
                    .read_with(self.cx, |view, _| view.voice.clone());
                self.cx.update(|window, cx| {
                    voice.update(cx, |view, cx| {
                        view.audio = audio.clone();
                        view.set_window_active(true, cx);
                        // Simulate the Gateway's readiness response for this draft.
                        let draft = view.composer_input.as_deref().unwrap();
                        let mut input = serde_json::to_value(draft).unwrap();
                        input["voice_readiness"] = json!({
                            "identity": {
                                "thread_id": draft.thread_id(),
                                "draft_id": draft.draft_id(),
                                "generation": 1
                            },
                            "demand": "until_ready",
                            "loading": false,
                            "response": {"status": "ready"}
                        });
                        view.composer_input =
                            Some(Arc::new(serde_json::from_value(input).unwrap()));
                        view.start_desktop_voice_hold(Default::default(), window, cx);
                    });
                });
                self.cx.run_until_parked();
                let starts = audio.starts.lock().unwrap();
                assert_eq!(starts.len(), 1);
                let request = &starts[0];
                assert_eq!(request.presentation().thread_id(), "a");
                assert_eq!(request.plan().voice_start.as_ref().unwrap().thread_id, "a");
                request.plan().identity.clone()
            }
        }

        #[gpui_kit::test]
        fn floating_voice_capture_targets_the_thread_and_preserves_the_main_draft(
            cx: &mut TestAppContext,
        ) {
            use crate::composer::voice::DesktopVoiceComposerState;
            use pioneer_client::{
                apps::{AppContextAttachment, AppViewContextSource},
                composer::{app_context::PendingAppContext, store::ComposerOperationCompletion},
            };

            let mut main = Fixture::new(cx);
            main.type_text("main draft");
            main.synchronize();
            let client = main.client.clone();
            let original = client.composer_snapshot("a").unwrap();
            assert_eq!(original.draft().text, "main draft");
            let surface = client.create_composer_surface();
            let key = surface.key("a");
            let mut floating = Fixture::mount(main.cx, client.clone(), &key, 2);
            let voice = floating
                .composer
                .read_with(floating.cx, |view, _| view.voice.clone());
            for with_context in [false, true] {
                let context = with_context.then(|| {
                    PendingAppContext::new(AppViewContextSource {
                        workspace_id: "workspace".into(),
                        package_revision: 1,
                        attachment: AppContextAttachment {
                            app_id: "sheets".into(),
                            app_name: "Sheets".into(),
                            context: None,
                        },
                    })
                });
                floating.composer.update(floating.cx, |view, cx| {
                    view.set_pending_app_context(context, cx);
                    assert_eq!(view.active_pending_app_context().is_some(), with_context);
                });
                for send in [false, true] {
                    let audio = Arc::new(TerminalAudio::default());
                    let draft = client.composer_snapshot(&key).unwrap();
                    let identity = floating.start_voice(&audio);
                    assert_eq!(identity.thread_id, key);
                    assert_eq!(identity.draft_id, draft.draft_id());
                    assert_eq!(
                        client
                            .composer_intent(ComposerIntent::VoiceSessionStarted {
                                identity: identity.clone(),
                                session_id: "session".into(),
                            })
                            .outcome(),
                        ClientTransitionOutcome::Changed
                    );
                    voice.update(floating.cx, |view, cx| {
                        assert!(matches!(
                            view.desktop_voice_composer,
                            DesktopVoiceComposerState::Holding { .. }
                        ));
                        if send {
                            view.release_desktop_voice_hold_at(Default::default(), cx);
                        } else {
                            view.cancel_desktop_voice_hold("test_cancel", cx);
                        }
                    });
                    floating.cx.run_until_parked();
                    if send {
                        assert_eq!(
                            audio.finalized.lock().unwrap().as_slice(),
                            std::slice::from_ref(&identity)
                        );
                        assert!(client.complete_composer_operation(
                            identity.clone(),
                            ComposerOperationCompletion::Sent
                        ));
                    } else {
                        assert!(audio.finalized.lock().unwrap().is_empty());
                    }
                    floating.synchronize();
                    let current = client.composer_snapshot(&key).unwrap();
                    assert_eq!(
                        current.operation().unwrap().status,
                        if send {
                            ComposerOperationStatus::Completed
                        } else {
                            ComposerOperationStatus::Cancelled
                        }
                    );
                    assert_eq!(audio.cancelled.lock().unwrap().as_slice(), &[identity]);
                    let other = client.composer_snapshot("a").unwrap();
                    assert_eq!(other.draft_id(), original.draft_id());
                    assert_eq!(other.draft(), original.draft());
                    assert!(other.operation().is_none());
                }
            }
            drop(floating);
            main.synchronize();
            main.assert_editor("main draft", "main draft".len());
        }

        #[gpui_kit::test]
        fn terminal_voice_failure_and_native_cancel_release_only_their_owner(
            cx: &mut TestAppContext,
        ) {
            use crate::composer::voice::DesktopVoiceComposerState;
            use pioneer_client::composer::store::ComposerOperationCompletion;
            let fixture = Fixture::new(cx);
            let voice = fixture
                .composer
                .read_with(fixture.cx, |view, _| view.voice.clone());
            let audio = Arc::new(TerminalAudio::default());
            for failed in [true, false] {
                let draft = fixture.client.composer_snapshot("a").unwrap();
                assert_eq!(
                    fixture
                        .client
                        .composer_intent(ComposerIntent::BeginOperation {
                            thread_id: "a".into(),
                            draft_id: draft.draft_id(),
                            operation: ComposerOperationKind::Voice,
                        })
                        .outcome(),
                    ClientTransitionOutcome::Changed
                );
                let plan = fixture
                    .client
                    .composer_snapshot("a")
                    .unwrap()
                    .operation()
                    .unwrap()
                    .plan
                    .clone()
                    .unwrap();
                let identity = plan.identity.clone();
                voice.update(fixture.cx, |view, _| {
                    view.audio = audio.clone();
                    view.window_active = true;
                    view.desktop_voice_operation = Some(identity.clone());
                    view.desktop_voice_request = Some(ThreadAudioRequest::new(
                        ThreadPresentationOperation::new(
                            "a".into(),
                            view.mount,
                            identity.generation,
                        ),
                        plan,
                    ));
                    view.desktop_voice_composer = DesktopVoiceComposerState::Finalizing {
                        thread_id: "a".into(),
                    };
                });
                if failed {
                    fixture.client.complete_composer_operation(
                        identity.clone(),
                        ComposerOperationCompletion::Failed {
                            message: "raw technical error".into(),
                        },
                    );
                    voice.update(fixture.cx, |view, cx| {
                        view.composer_input = view.client.composer_snapshot("a");
                        view.present_desktop_voice_publication(cx);
                    });
                } else {
                    voice.update(fixture.cx, |view, cx| {
                        view.finish_desktop_voice_native_finalize(
                            &identity,
                            Ok(ThreadAudioCompletion::Cancelled),
                            cx,
                        )
                    });
                }
                voice.read_with(fixture.cx, |view, _| {
                    assert!(view.desktop_voice_operation.is_none());
                    assert!(view.desktop_voice_request.is_none());
                    assert!(view.desktop_voice_prepare_task.is_none());
                    assert!(!view.desktop_voice_composer.is_active());
                    assert_eq!(view.desktop_voice_error_message().is_some(), failed);
                    if failed {
                        assert_ne!(
                            view.desktop_voice_error_message(),
                            Some("raw technical error")
                        );
                    }
                });
                assert_eq!(audio.cancelled.lock().unwrap().last(), Some(&identity));
                // A late native completion cannot change the next manually created owner.
                let draft = fixture.client.composer_snapshot("a").unwrap();
                fixture
                    .client
                    .composer_intent(ComposerIntent::BeginOperation {
                        thread_id: "a".into(),
                        draft_id: draft.draft_id(),
                        operation: ComposerOperationKind::Voice,
                    });
                let next = fixture
                    .client
                    .composer_snapshot("a")
                    .unwrap()
                    .operation()
                    .unwrap()
                    .identity
                    .clone();
                voice.update(fixture.cx, |view, cx| {
                    view.desktop_voice_operation = Some(next.clone());
                    view.finish_desktop_voice_native_finalize(
                        &identity,
                        Ok(ThreadAudioCompletion::Cancelled),
                        cx,
                    );
                    assert_eq!(view.desktop_voice_operation.as_ref(), Some(&next));
                    view.cancel_desktop_voice_operation("test_end");
                });
            }
            assert_eq!(audio.cancelled.lock().unwrap().len(), 2);
        }

        #[gpui_kit::test]
        fn client_terminal_outcome_precedes_native_cancel_and_late_binding(
            cx: &mut TestAppContext,
        ) {
            use crate::composer::voice::DesktopVoiceComposerState;
            use pioneer_client::composer::store::ComposerOperationCompletion;
            let mut fixture = Fixture::new(cx);
            let voice = fixture
                .composer
                .read_with(fixture.cx, |view, _| view.voice.clone());
            let audio = Arc::new(TerminalAudio::default());
            for outcome in [
                ComposerOperationCompletion::Failed {
                    message: "raw technical failure".into(),
                },
                ComposerOperationCompletion::Cancelled,
                ComposerOperationCompletion::Sent,
            ] {
                let failed = matches!(&outcome, ComposerOperationCompletion::Failed { .. });
                let draft = fixture.client.composer_snapshot("a").unwrap();
                assert_eq!(
                    fixture
                        .client
                        .composer_intent(ComposerIntent::BeginOperation {
                            thread_id: "a".into(),
                            draft_id: draft.draft_id(),
                            operation: ComposerOperationKind::Voice,
                        })
                        .outcome(),
                    ClientTransitionOutcome::Changed
                );
                let pending = fixture.client.composer_snapshot("a").unwrap();
                let plan = pending.operation().unwrap().plan.clone().unwrap();
                let identity = plan.identity.clone();
                voice.update(fixture.cx, |view, _| {
                    view.audio = audio.clone();
                    view.window_active = true;
                    view.composer_input = Some(pending);
                    view.desktop_voice_operation = Some(identity.clone());
                    view.desktop_voice_request = Some(ThreadAudioRequest::new(
                        ThreadPresentationOperation::new(
                            "a".into(),
                            view.mount,
                            identity.generation,
                        ),
                        plan,
                    ));
                    view.desktop_voice_composer = DesktopVoiceComposerState::Finalizing {
                        thread_id: "a".into(),
                    };
                });
                let cancellations = audio.cancelled.lock().unwrap().len();
                assert!(
                    fixture
                        .client
                        .complete_composer_operation(identity.clone(), outcome)
                );
                let terminal = fixture
                    .client
                    .composer_snapshot("a")
                    .unwrap()
                    .operation()
                    .unwrap()
                    .clone();
                // Leave the binding undelivered: native completion must read Client's latest outcome.
                voice.update(fixture.cx, |view, cx| {
                    assert!(
                        view.composer_input
                            .as_ref()
                            .unwrap()
                            .operation()
                            .unwrap()
                            .pending()
                    );
                    view.finish_desktop_voice_native_finalize(
                        &identity,
                        Ok(ThreadAudioCompletion::Cancelled),
                        cx,
                    );
                    if failed {
                        assert!(view.desktop_voice_operation.is_none());
                        assert_eq!(
                            view.desktop_voice_error_message(),
                            Some(t!("chat.composer.voice.transcription_failed").as_ref())
                        );
                    }
                });
                fixture.synchronize();
                voice.read_with(fixture.cx, |view, _| {
                    assert!(view.desktop_voice_operation.is_none());
                    assert!(view.desktop_voice_request.is_none());
                    assert!(view.desktop_voice_prepare_task.is_none());
                    assert!(!view.desktop_voice_composer.is_active());
                    assert_eq!(view.desktop_voice_error_message().is_some(), failed);
                });
                assert_eq!(audio.cancelled.lock().unwrap().len(), cancellations + 1);
                assert_eq!(audio.cancelled.lock().unwrap().last(), Some(&identity));
                assert_eq!(
                    fixture
                        .client
                        .composer_snapshot("a")
                        .unwrap()
                        .operation()
                        .unwrap(),
                    &terminal
                );
                // A duplicate late native callback neither clears the error nor releases twice.
                voice.update(fixture.cx, |view, cx| {
                    view.finish_desktop_voice_native_finalize(
                        &identity,
                        Ok(ThreadAudioCompletion::Cancelled),
                        cx,
                    );
                    assert_eq!(view.desktop_voice_error_message().is_some(), failed);
                });
                assert_eq!(audio.cancelled.lock().unwrap().len(), cancellations + 1);
            }
        }

        #[gpui_kit::test]
        fn send_failure_is_localized_and_user_cancellation_is_quiet(cx: &mut TestAppContext) {
            use pioneer_client::composer::store::ComposerOperationCompletion;
            let mut fixture = Fixture::new(cx);
            for failed in [true, false] {
                fixture.type_text("message");
                fixture.synchronize();
                let plan = fixture.composer.update(fixture.cx, |view, _| {
                    view.composer_upload_error = None;
                    view.begin_operation(ComposerOperationKind::Send).unwrap()
                });
                fixture.client.complete_composer_operation(
                    plan.identity,
                    if failed {
                        ComposerOperationCompletion::Failed {
                            message: "raw technical error".into(),
                        }
                    } else {
                        ComposerOperationCompletion::Cancelled
                    },
                );
                fixture.synchronize();
                fixture.composer.read_with(fixture.cx, |view, _| {
                    assert!(view.send_operation.is_none());
                    assert_eq!(view.composer_upload_error.is_some(), failed);
                    assert_ne!(
                        view.composer_upload_error.as_deref(),
                        Some("raw technical error")
                    );
                });
            }
        }

        #[gpui_kit::test]
        fn delayed_echo_preserves_text_caret_and_continued_typing(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.type_text("hello");
            (fixture.deliver)();
            fixture.type_text(" world");
            assert_eq!(
                fixture.client.composer_snapshot("a").unwrap().draft().text,
                "hello world"
            );
            // Process the old echo before delivering the second edit.
            fixture.cx.run_until_parked();
            fixture.assert_editor("hello world", 11);
            // The full text can be restored by a later echo while the cursor stays at
            // zero on the old implementation. Check both values after that echo too.
            fixture.synchronize();
            fixture.assert_editor("hello world", 11);
            fixture.type_text("!");
            fixture.synchronize();
            fixture.assert_editor("hello world!", 12);
            assert_eq!(
                fixture.client.composer_snapshot("a").unwrap().draft().text,
                "hello world!"
            );
        }

        #[gpui_kit::test]
        fn preparing_send_publication_preserves_marked_text_and_caret(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.type_text("captured ");
            fixture.synchronize();
            fixture.cx.update(|window, cx| {
                fixture.input.update(cx, |state, cx| {
                    state.replace_and_mark_text_in_range(None, "input", Some(5..5), window, cx);
                });
            });
            let (notifications, _observer) = fixture.observe_composer();
            let draft = fixture.client.composer_snapshot("a").unwrap();
            fixture
                .client
                .composer_intent(ComposerIntent::BeginOperation {
                    thread_id: "a".into(),
                    draft_id: draft.draft_id(),
                    operation: ComposerOperationKind::Send,
                });
            fixture.synchronize();
            assert!(notifications.get() > 0);
            fixture.composer.read_with(fixture.cx, |view, _| {
                assert_eq!(
                    view.composer_input
                        .as_ref()
                        .unwrap()
                        .preparing_send()
                        .unwrap()
                        .text(),
                    "captured "
                );
            });
            fixture.assert_editor("captured input", 14);
            fixture.cx.update(|window, cx| {
                fixture.input.update(cx, |state, cx| {
                    assert!(state.marked_text_range(window, cx).is_some());
                });
            });
        }

        #[gpui_kit::test]
        fn unrelated_session_update_preserves_local_typing(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            publish_connection(&fixture.client, GatewayConnectionState::Reconnecting);
            (fixture.deliver)();
            fixture.type_text("hello");
            fixture.cx.run_until_parked();
            fixture.assert_editor("hello", 5);
            fixture.synchronize();
            fixture.assert_editor("hello", 5);
        }

        #[gpui_kit::test]
        fn entering_and_cancelling_message_edit_replaces_the_draft(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.type_text("unsent draft");
            let original_id = fixture.client.composer_snapshot("a").unwrap().draft_id();
            fixture.start_edit();
            let editing = fixture.client.composer_snapshot("a").unwrap();
            assert_ne!(editing.draft_id(), original_id);
            fixture.assert_editor("original message", 0);
            fixture.client.composer_intent(ComposerIntent::Clear {
                thread_id: "a".into(),
                draft_id: editing.draft_id(),
            });
            fixture.synchronize();
            fixture.assert_editor("", 0);
            assert!(
                fixture
                    .client
                    .composer_snapshot("a")
                    .unwrap()
                    .message_edit()
                    .is_none()
            );
        }

        #[gpui_kit::test]
        fn enter_queues_one_send_without_inserting_a_newline(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.type_text("hello");
            fixture.synchronize();
            fixture
                .composer
                .update(fixture.cx, |view, cx| assert!(view.can_submit_message(cx)));
            fixture.press("enter");
            let sent = fixture.client.composer_snapshot("a").unwrap();
            let operation = sent
                .operation()
                .expect("Enter must create a send operation");
            assert_eq!(operation.kind, ComposerOperationKind::Send);
            assert_eq!(operation.status, ComposerOperationStatus::Pending);
            assert_eq!(operation.plan.as_ref().unwrap().draft.text, "hello");
            fixture.assert_editor("hello", 5);
            fixture.press("enter");
            let repeated = fixture.client.composer_snapshot("a").unwrap();
            assert_eq!(repeated.operation().unwrap().identity, operation.identity);
            assert_eq!(repeated.revision(), sent.revision());
        }

        #[gpui_kit::test]
        fn shift_enter_inserts_newline_without_submitting(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.type_text("hello");
            fixture.synchronize();
            fixture.press("shift-enter");
            fixture.assert_editor("hello\n", 6);
            fixture.type_text("world");
            fixture.assert_editor("hello\nworld", 11);
            assert_eq!(
                fixture.client.composer_snapshot("a").unwrap().draft().text,
                "hello\nworld"
            );
            fixture.assert_no_submission();
        }

        #[gpui_kit::test]
        fn enter_ignores_empty_and_whitespace_only_text(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.press("enter");
            fixture.assert_editor("", 0);
            fixture.assert_no_submission();
            fixture.type_text("   ");
            fixture.press("enter");
            fixture.assert_editor("   ", 3);
            fixture.assert_no_submission();
        }

        #[gpui_kit::test]
        fn enter_does_not_submit_an_active_ime_composition(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.type_text("hello ");
            fixture.synchronize();
            fixture.cx.update(|window, cx| {
                fixture.input.update(cx, |state, cx| {
                    state.replace_and_mark_text_in_range(None, "world", Some(5..5), window, cx);
                    assert!(state.marked_text_range(window, cx).is_some());
                });
            });
            fixture.press("enter");
            fixture.assert_editor("hello world", 11);
            fixture.cx.update(|window, cx| {
                fixture.input.update(cx, |state, cx| {
                    assert!(state.marked_text_range(window, cx).is_some());
                });
            });
            assert_eq!(
                fixture.client.composer_snapshot("a").unwrap().draft().text,
                "hello "
            );
            fixture.assert_no_submission();
        }

        #[gpui_kit::test]
        fn enter_does_not_send_while_disconnected(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.type_text("hello");
            publish_connection(&fixture.client, GatewayConnectionState::Disconnected);
            fixture.synchronize();
            fixture.press("enter");
            fixture.assert_editor("hello", 5);
            fixture.assert_no_submission();
        }

        #[gpui_kit::test]
        fn enter_submits_the_message_edit_instead_of_a_new_message(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.start_edit();
            fixture.cx.update(|window, cx| {
                fixture.input.update(cx, |state, cx| {
                    state.replace_text_in_range(Some(0..16), "edited message", window, cx);
                });
            });
            fixture.press("enter");
            let draft = fixture.client.composer_snapshot("a").unwrap();
            let operation = draft
                .operation()
                .expect("Enter must submit the edited message");
            assert_eq!(operation.kind, ComposerOperationKind::EditMessage);
            // The fixture has no edit transport worker. A failed queue attempt still
            // records the edit operation and must never fall back to a new message.
            assert!(matches!(
                operation.status,
                ComposerOperationStatus::Failed { .. }
            ));
            assert_eq!(draft.draft().text, "edited message");
            assert!(draft.message_edit().unwrap().failed);
            fixture
                .composer
                .read_with(fixture.cx, |view, _| assert!(view.send_operation.is_none()));
        }

        #[gpui_kit::test]
        fn enter_respects_revoked_write_permission(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.type_text("hello");
            let mut capabilities = fixture
                .client
                .thread_capability_snapshot("a")
                .unwrap()
                .snapshot
                .clone()
                .unwrap();
            capabilities.thread.as_mut().unwrap().capabilities.can_write = false;
            ClientMutationAuthority::for_test()
                .accept_thread_capabilities_for_test(&fixture.client, capabilities);
            fixture.synchronize();
            fixture.press("enter");
            fixture.assert_editor("hello", 5);
            fixture.assert_no_submission();
        }

        #[gpui_kit::test]
        fn enter_does_not_submit_a_message_edit_while_disconnected(cx: &mut TestAppContext) {
            let mut fixture = Fixture::new(cx);
            fixture.start_edit();
            publish_connection(&fixture.client, GatewayConnectionState::Disconnected);
            fixture.synchronize();
            fixture.press("enter");
            fixture.assert_editor("original message", 0);
            fixture.assert_no_submission();
            assert!(
                !fixture
                    .client
                    .composer_snapshot("a")
                    .unwrap()
                    .message_edit()
                    .unwrap()
                    .failed
            );
        }
    }
}
