use pioneer_client::{
    apps::AppViewContextSource,
    composer::{app_context::PendingAppContext, store::ComposerOperationKind},
    core::ClientCore,
};
use pioneer_protocol::PrincipalId;
use std::collections::HashMap;

/// Retains main-window app attachments while their composer views are unmounted.
#[derive(Default)]
pub(crate) struct MainAppContexts {
    contexts: HashMap<String, PendingAppContext>,
}

impl MainAppContexts {
    pub(crate) fn retain_current(&mut self, client: &ClientCore) {
        self.contexts.retain(|key, context| {
            context.is_current_for(client, key) && context.state().attachment().is_some()
        });
    }

    pub(crate) fn for_mount(&self, thread_id: &str) -> Option<PendingAppContext> {
        self.contexts.get(thread_id).cloned()
    }

    pub(crate) fn attach(
        &mut self,
        client: &ClientCore,
        thread_id: &str,
        source: AppViewContextSource,
        authorization: u64,
        principal_id: PrincipalId,
    ) -> Result<PendingAppContext, &'static str> {
        let draft = client
            .composer_snapshot(thread_id)
            .filter(|draft| {
                // A pending operation can replace this draft before the new
                // context can be used. File and media selection preserve it.
                draft.message_edit().is_none()
                    && !draft.operation().is_some_and(|operation| {
                        operation.pending()
                            && !matches!(
                                operation.kind,
                                ComposerOperationKind::PickFiles | ComposerOperationKind::PickMedia
                            )
                    })
            })
            .ok_or("host.thread_unavailable")?;
        if let Some(previous) = self.contexts.get(thread_id) {
            previous.reconcile(client);
            if previous.state().blocks_send() {
                return Err("host.thread_unavailable");
            }
        }
        let context = PendingAppContext::for_draft(
            source,
            thread_id,
            draft.draft_id(),
            authorization,
            principal_id,
        );
        if !context.is_current_for(client, thread_id) {
            return Err("host.app_view_unavailable");
        }
        self.contexts.insert(thread_id.to_owned(), context.clone());
        Ok(context)
    }

    pub(crate) fn clear(&mut self) {
        self.contexts.clear();
    }
}
