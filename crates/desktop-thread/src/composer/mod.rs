mod capabilities;
mod mode_selector;

mod model_selector;
pub(crate) use crate::model_picker::ComposerModelPickerView;
mod commands;
mod owner;
mod permission_selector;
mod queries;
mod speech_settings;
mod startup;
mod target;
mod view;
mod voice;
mod voice_owner;
pub(crate) use owner::ComposerView;
pub(crate) use pioneer_client::composer::attachments::{
    ComposerAttachment, ComposerAttachmentUploadState,
};
pub(crate) use pioneer_client::composer::capabilities::{
    ComposerCapability, ComposerCapabilityKind,
};
pub(crate) use pioneer_client::state::client_state::GatewayConnectionState;

use gpui_kit::prelude::*;
use pioneer_client::composer::turn_prepare::ComposerSubmitAvailabilityInput;
use pioneer_client::composer::turn_prepare::can_submit_composer_message;

fn desktop_composer_transport_ready(connection_state: GatewayConnectionState) -> bool {
    connection_state == GatewayConnectionState::Connected
}

impl ComposerView {
    pub(crate) fn desktop_microphone_error_message(&self, cx: &Context<Self>) -> Option<String> {
        self.voice
            .read(cx)
            .desktop_voice_error_message()
            .map(str::to_owned)
    }

    pub(crate) fn can_submit_message(&self, cx: &Context<Self>) -> bool {
        if let Some(id) = self.composer_domain().workflow_answer() {
            return desktop_composer_transport_ready(self.connection_state)
                && !self.composer_upload_in_progress()
                && self
                    .client
                    .approval_action_snapshot(&self.thread_id, id)
                    .is_some_and(|p| {
                        p.can_answer_workflow_message()
                            && p.workflow_message_version()
                                == self
                                    .composer_domain()
                                    .reply_target
                                    .as_ref()
                                    .and_then(|t| t.workflow_message_version)
                    })
                && (!self.composer_state.read(cx).value().trim().is_empty()
                    || !self.composer_domain().attachments.is_empty());
        }
        let app_context = self.app_context_state();
        if (app_context.attachment().is_some()
            && self
                .composer_input
                .as_ref()
                .is_some_and(|d| d.targets.saved.is_some()))
            || app_context.blocks_send()
            || self.ask_runtime_unavailable()
            || self.composer_domain().has_unsupported_attachments()
            || (self.composer_domain().selected_mode.is_media()
                && app_context.attachment().is_some())
        {
            return false;
        }
        let composer_text = self.composer_state.read(cx).value();
        let effective_capabilities = self.effective_composer_capabilities();
        let scoped_write_allowed = self.composer_scoped_write_allowed();
        can_submit_composer_message(ComposerSubmitAvailabilityInput {
            gateway_connected: desktop_composer_transport_ready(self.connection_state)
                && scoped_write_allowed,
            upload_in_progress: self.composer_upload_in_progress(),
            has_active_thread: self.current_active_thread_id().is_some(),
            selected_mode: self.composer_domain().selected_mode,
            has_complete_model_selection: self.has_complete_composer_model_selection(),
            conversation_can_submit: self
                .active_thread_conversation()
                .is_some_and(|conversation| conversation.can_submit_message()),
            text: composer_text.as_str(),
            has_attachments: !self.composer_domain().attachments.is_empty(),
            has_capabilities: !effective_capabilities.is_empty()
                || !self.composer_domain().skill_selections.is_empty(),
        })
    }

    fn composer_scoped_write_allowed(&self) -> bool {
        if self.composer_domain().workflow_answer().is_some() {
            self.thread_presentation_capabilities(&self.thread_id)
                .is_some_and(|p| p.can_respond_to_agent_requests)
        } else if !self.composer_domain().mode_policy().uses_model {
            self.can_write_active_thread_presentation()
        } else {
            self.can_start_active_thread_agent_presentation()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn composer_transport_tracks_the_connection_not_background_workspace_sync() {
        assert!(desktop_composer_transport_ready(
            GatewayConnectionState::Connected
        ));
        assert!(!desktop_composer_transport_ready(
            GatewayConnectionState::Reconnecting
        ));
    }
}
