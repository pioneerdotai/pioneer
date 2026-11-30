//! One installed-app attachment belongs to a composer surface or a particular draft.
use super::store::{ComposerOperationIdentity, DraftId};
use super::turn_prepare::PreparedComposerTurn;
use crate::{apps::AppViewContextSource, core::ClientCore};
use pioneer_protocol::{
    AppContextAttachment, PackageKind, PrincipalId, ThreadMode, TurnCapabilityKind, UserInput,
    UserMessageAttachment, package_capability,
};
use std::sync::Arc;
use tokio::sync::watch;

#[derive(Clone)]
pub struct PendingAppContext {
    state: Arc<watch::Sender<AppContextState>>,
    workspace_id: Arc<str>,
    package_revision: i64,
    draft: Option<DraftScope>,
}

#[derive(Clone)]
struct DraftScope {
    composer_key: Arc<str>,
    draft_id: DraftId,
    authorization: u64,
    principal_id: PrincipalId,
}

#[derive(Clone)]
pub enum AppContextState {
    Empty,
    Ready(Arc<AppContextAttachment>),
    Sending(Arc<AppContextAttachment>, ComposerOperationIdentity),
    Unconfirmed(Arc<AppContextAttachment>, ComposerOperationIdentity, String),
}

impl AppContextState {
    pub fn attachment(&self) -> Option<&AppContextAttachment> {
        match self {
            Self::Empty => None,
            Self::Ready(attachment)
            | Self::Sending(attachment, _)
            | Self::Unconfirmed(attachment, ..) => Some(attachment),
        }
    }

    pub fn blocks_send(&self) -> bool {
        matches!(self, Self::Sending(..) | Self::Unconfirmed(..))
    }
}

impl PendingAppContext {
    pub fn new(source: AppViewContextSource) -> Self {
        Self {
            state: Arc::new(watch::Sender::new(AppContextState::Ready(Arc::new(
                source.attachment,
            )))),
            workspace_id: source.workspace_id.into(),
            package_revision: source.package_revision,
            draft: None,
        }
    }

    pub fn for_draft(
        source: AppViewContextSource,
        composer_key: &str,
        draft_id: DraftId,
        authorization: u64,
        principal_id: PrincipalId,
    ) -> Self {
        let mut context = Self::new(source);
        context.draft = Some(DraftScope {
            composer_key: composer_key.into(),
            draft_id,
            authorization,
            principal_id,
        });
        context
    }

    pub fn is_current_for(&self, client: &ClientCore, composer_key: &str) -> bool {
        self.draft.as_ref().is_none_or(|draft| {
            draft.composer_key.as_ref() == composer_key
                && client.authorization_connection_generation() == draft.authorization
                && client
                    .current_auth()
                    .is_some_and(|auth| auth.principal.id == draft.principal_id)
                && client.navigation_snapshot().workspace_id() == Some(self.workspace_id.as_ref())
                && client
                    .composer_snapshot(composer_key)
                    .is_some_and(|current| current.draft_id() == draft.draft_id)
        })
    }

    pub fn state(&self) -> AppContextState {
        self.state.borrow().clone()
    }

    pub fn watch(&self) -> watch::Receiver<AppContextState> {
        self.state.subscribe()
    }

    pub fn remove(&self) {
        self.state.send_if_modified(|state| {
            if matches!(
                state,
                AppContextState::Ready(_) | AppContextState::Unconfirmed(..)
            ) {
                *state = AppContextState::Empty;
                true
            } else {
                false
            }
        });
    }

    pub fn reconcile(&self, client: &ClientCore) {
        let AppContextState::Unconfirmed(_, identity, turn_id) = self.state() else {
            return;
        };
        let confirmed = client
            .thread_coordinator_snapshot(identity.target_thread_id())
            .is_some_and(|thread| {
                thread
                    .thread()
                    .is_some_and(|thread| thread.turns.iter().any(|turn| turn.id == turn_id))
            });
        if confirmed {
            self.state.send_if_modified(|state| {
                if matches!(state, AppContextState::Unconfirmed(_, current, _) if *current == identity) {
                    *state = AppContextState::Empty;
                    true
                } else {
                    false
                }
            });
        }
    }

    pub fn reserve(&self, identity: ComposerOperationIdentity) -> Option<AppContextSend> {
        if self.draft.as_ref().is_some_and(|draft| {
            draft.composer_key.as_ref() != identity.thread_id.as_str()
                || draft.draft_id != identity.draft_id
        }) {
            return None;
        }
        let mut lease = None;
        self.state.send_if_modified(|state| {
            let AppContextState::Ready(attachment) = state else {
                return false;
            };
            lease = Some(AppContextSend {
                owner: self.clone(),
                identity: identity.clone(),
                attachment: attachment.clone(),
            });
            *state = AppContextState::Sending(attachment.clone(), identity);
            true
        });
        lease
    }
}

/// Taken synchronously with Send and owned by that send until Gateway settles.
pub struct AppContextSend {
    owner: PendingAppContext,
    identity: ComposerOperationIdentity,
    attachment: Arc<AppContextAttachment>,
}

impl AppContextSend {
    pub(super) fn attach_to_turn(
        &self,
        identity: &ComposerOperationIdentity,
        workspace_id: &str,
        mode: ThreadMode,
        prepared: &mut PreparedComposerTurn,
    ) -> anyhow::Result<()> {
        assert_eq!(&self.identity, identity);
        anyhow::ensure!(
            self.owner.workspace_id.as_ref() == workspace_id,
            "App context workspace does not match the turn workspace"
        );
        let attachment = self.attachment.as_ref();
        let app_id = &attachment.app_id;
        if mode != ThreadMode::Message
            && !prepared.capabilities.iter().any(|capability| {
                matches!(&capability.kind, TurnCapabilityKind::App { app_id: selected, .. } if selected == app_id)
            })
        {
            prepared.capabilities.push(package_capability(
                PackageKind::App,
                app_id,
                self.owner.package_revision,
            ));
        }

        prepared.input.push(UserInput::AppContext {
            attachment: attachment.clone(),
        });
        prepared.user_attachments.retain(|item| {
            !matches!(item, UserMessageAttachment::App { capability } if &capability.app_id == app_id)
        });
        prepared
            .user_attachments
            .push(UserMessageAttachment::AppContext {
                attachment: attachment.clone(),
            });
        Ok(())
    }

    pub(super) fn accepted(self) {
        self.settle(AppContextState::Empty);
    }

    pub(super) fn unconfirmed(self, turn_id: String) {
        self.settle(AppContextState::Unconfirmed(
            self.attachment.clone(),
            self.identity.clone(),
            turn_id,
        ));
    }

    fn settle(&self, replacement: AppContextState) {
        self.owner.state.send_if_modified(|state| {
            if matches!(state, AppContextState::Sending(_, identity) if *identity == self.identity)
            {
                *state = replacement;
                true
            } else {
                false
            }
        });
    }
}

impl Drop for AppContextSend {
    fn drop(&mut self) {
        self.settle(AppContextState::Ready(self.attachment.clone()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composer::{
        capabilities::{ComposerCapability, ComposerCapabilityKind},
        turn_prepare::build_prepared_composer_turn,
    };

    fn pending_sheets() -> PendingAppContext {
        PendingAppContext::new(AppViewContextSource {
            workspace_id: "workspace".into(),
            package_revision: 7,
            attachment: AppContextAttachment {
                app_id: "sheets".into(),
                app_name: "Sheets".into(),
                context: None,
            },
        })
    }

    #[test]
    fn one_send_owns_the_attachment_across_thread_changes() {
        let context = pending_sheets();
        let identity = |thread: &str, generation| ComposerOperationIdentity {
            thread_id: thread.to_owned(),
            draft_id: serde_json::from_str("1").unwrap(),
            generation,
        };
        let first = context.reserve(identity("first", 1)).unwrap();
        context.remove();
        assert!(context.reserve(identity("second", 1)).is_none());

        drop(first);
        let retry = context.reserve(identity("second", 2)).unwrap();
        retry.accepted();
        assert!(matches!(context.state(), AppContextState::Empty));
    }

    #[test]
    fn context_adds_the_pinned_app_only_for_execution_and_preserves_manual_selection() {
        let identity = ComposerOperationIdentity {
            thread_id: "thread".into(),
            draft_id: serde_json::from_str("1").unwrap(),
            generation: 1,
        };
        let send = pending_sheets().reserve(identity.clone()).unwrap();
        let app = |id: &str, revision| ComposerCapability {
            id: pioneer_protocol::app_capability_key(id),
            label: id.to_owned(),
            kind: ComposerCapabilityKind::App {
                app_id: id.to_owned(),
                expected_revision: revision,
                icon: None,
                dark_icon: None,
            },
        };
        for mode in [ThreadMode::Chat, ThreadMode::Agent, ThreadMode::Message] {
            let mut prepared =
                build_prepared_composer_turn("Edit A1".into(), Vec::new(), Vec::new());
            send.attach_to_turn(&identity, "workspace", mode, &mut prepared)
                .unwrap();
            assert!(matches!(
                prepared.input.as_slice(),
                [UserInput::Text { text, .. }, UserInput::AppContext { .. }] if text == "Edit A1"
            ));
            if mode == ThreadMode::Message {
                assert!(prepared.capabilities.is_empty());
            } else {
                assert_eq!(
                    prepared.capabilities,
                    vec![package_capability(PackageKind::App, "sheets", 7)]
                );
            }
            assert!(matches!(
                prepared.user_attachments.as_slice(),
                [UserMessageAttachment::AppContext { .. }]
            ));
        }

        let mut prepared = build_prepared_composer_turn(
            "Edit A1".into(),
            Vec::new(),
            vec![app("sheets", 9), app("notes", 2)],
        );
        let manual = prepared.capabilities.clone();
        assert!(
            send.attach_to_turn(&identity, "other", ThreadMode::Agent, &mut prepared)
                .is_err()
        );
        send.attach_to_turn(&identity, "workspace", ThreadMode::Agent, &mut prepared)
            .unwrap();
        assert_eq!(prepared.capabilities, manual);
        assert!(matches!(
            prepared.user_attachments.as_slice(),
            [UserMessageAttachment::App { capability }, UserMessageAttachment::AppContext { .. }]
                if capability.app_id == "notes"
        ));
    }
}

impl crate::core::ClientCore {
    /// Exact authorized observation on the sending session, outside its retired
    /// Send budget. A denied or failed read is inconclusive.
    pub(super) fn app_context_turn_receipt(
        &self,
        workspace: &str,
        thread: &str,
        turn: &str,
        epoch: (u64, u64, Option<u64>),
    ) -> Option<pioneer_protocol::TurnStartResponse> {
        if self.provider_runtime_epoch() != epoch {
            return None;
        }
        let sender = self
            .transport_runtime()
            .ws_command_sender()
            .requests_for_connection(epoch.2?);
        let budget = crate::rpc::RequestBudget::new(
            std::time::Instant::now() + std::time::Duration::from_secs(5),
        );
        let result = crate::transport::ws::command_sender::turn_get(
            &budget.bind(sender),
            pioneer_protocol::TurnGetParams {
                thread_id: thread.into(),
                turn_id: turn.into(),
            },
        );
        if self.provider_runtime_epoch() != epoch {
            return None;
        }
        match result {
            Ok(reply)
                if reply.workspace_id == workspace
                    && reply.thread_id == thread
                    && reply.turn.id == turn =>
            {
                Some(pioneer_protocol::TurnStartResponse { turn: reply.turn })
            }
            _ => None,
        }
    }
}
