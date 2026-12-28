use crate::{CrudStore, LinkedTaskOrigin, LinkedTaskReference};
use anyhow::Result;
use pioneer_crud_access::link_access;
use pioneer_crud_tasks::linked;
use pioneer_protocol::gateway_links::{Grant, Space};
use sea_orm::TransactionTrait;
impl CrudStore {
    pub async fn reserve_linked_task(&self, r: LinkedTaskReference) -> Result<LinkedTaskReference> {
        let tx = self.connection.begin().await?;
        if r.attached {
            // Same lock as Turn finalization. Never dispatch on a closed Turn.
            pioneer_crud_conversations::turn_event::lock_stream(&tx, &r.turn_id).await?;
            let turn = pioneer_crud_conversations::turn_reads::find_turn_by_thread_and_id(
                &tx,
                &r.thread_id,
                &r.turn_id,
            )
            .await?;
            anyhow::ensure!(
                turn.is_some_and(|t| t.status == "in_progress"),
                "parent turn closed"
            );
        }
        let reference = linked::reserve(&tx, r).await?;
        tx.commit().await?;
        Ok(reference)
    }
    pub async fn resolve_linked_admission(
        &self,
        pair: &str,
        workspace: &str,
        address: &pioneer_protocol::linked_tasks::TaskAddress,
    ) -> Result<Option<LinkedTaskOrigin>> {
        let tx = self.connection.begin().await?;
        let outcome = linked::resolve_admission(&tx, pair, workspace, address).await?;
        tx.commit().await?;
        Ok(outcome)
    }
    pub async fn linked_attached_for_turn(
        &self,
        thread: &str,
        turn: &str,
    ) -> Result<Vec<LinkedTaskReference>> {
        linked::attached_for_turn(&self.connection, thread, turn).await
    }
    pub async fn linked_wait_references(&self, ids: &[String]) -> Result<Vec<LinkedTaskReference>> {
        linked::wait_references(&self.connection, ids).await
    }
    pub async fn linked_reference_by_run(
        &self,
        workspace: &str,
        root: &str,
        run: &str,
    ) -> Result<Option<LinkedTaskReference>> {
        linked::by_run(&self.connection, workspace, root, run).await
    }
    pub async fn linked_parent_cleanup(&self, id: &str, pending: bool) -> Result<bool> {
        linked::parent_cleanup(&self.connection, id, pending).await
    }
    pub async fn close_unadmitted_link(&self, id: &str) -> Result<()> {
        linked::close_unadmitted(&self.connection, id).await
    }
    pub async fn linked_task_turn(&self, id: &str) -> Result<Option<(String, String)>> {
        linked::linked_turn(&self.connection, id).await
    }
    pub async fn includes_incoming_task(&self, tasks: &[String], runs: &[String]) -> Result<bool> {
        linked::includes_incoming(&self.connection, tasks, runs).await
    }
    pub async fn linked_task_origin(&self, id: &str) -> Result<Option<LinkedTaskOrigin>> {
        linked::origin(&self.connection, id).await
    }
    pub async fn incoming_linked_task(
        &self,
        pair: &str,
        request: &str,
    ) -> Result<Option<LinkedTaskOrigin>> {
        linked::incoming(&self.connection, pair, request).await
    }
    pub async fn linked_task_by_request(
        &self,
        pair: &str,
        request: &str,
    ) -> Result<Option<LinkedTaskReference>> {
        linked::by_request(&self.connection, pair, request).await
    }
    pub async fn linked_task_reference(&self, id: &str) -> Result<Option<LinkedTaskReference>> {
        linked::reference(&self.connection, id).await
    }
    pub async fn remember_linked_task(
        &self,
        r: &LinkedTaskReference,
        id: &str,
        revision: i64,
        anchor: String,
    ) -> Result<bool> {
        let tx = self.connection.begin().await?;
        if r.attached || r.run_id.is_some() || r.observation.is_some() {
            pioneer_crud_conversations::turn_event::lock_stream(&tx, &r.turn_id).await?;
        }
        let changed = linked::remember(&tx, r, id, revision, anchor).await?;
        tx.commit().await?;
        Ok(changed)
    }
    pub async fn has_linked_tasks(&self, pair: &str) -> Result<bool> {
        linked::has_linked_tasks(&self.connection, pair).await
    }
    pub async fn linked_thread_references(
        &self,
        workspace: &str,
        thread: &str,
        after: &str,
    ) -> Result<Vec<LinkedTaskReference>> {
        linked::thread_references(&self.connection, workspace, thread, after).await
    }
    pub async fn linked_task_references(
        &self,
        pair: &str,
        after: &str,
    ) -> Result<Vec<LinkedTaskReference>> {
        linked::references(&self.connection, pair, after).await
    }
    pub async fn linked_task_origins(
        &self,
        pair: &str,
        after: &str,
    ) -> Result<Vec<LinkedTaskOrigin>> {
        linked::origins(&self.connection, pair, after).await
    }
    pub async fn revoke_linked_task_reference(
        &self,
        id: &str,
        pending: bool,
        anchor: Option<String>,
    ) -> Result<()> {
        linked::revoke_reference(&self.connection, id, pending, anchor).await
    }
    pub async fn revoke_linked_task_origin(&self, id: &str) -> Result<()> {
        linked::revoke_origin(&self.connection, id).await
    }
    pub async fn link_spaces(&self) -> Result<Vec<Space>> {
        link_access::spaces(&self.connection).await
    }
    pub async fn consuming_pairs(&self, local: &str) -> Result<std::collections::HashSet<String>> {
        link_access::consuming_pairs(&self.connection, local).await
    }
    pub async fn link_grants(&self, pairing: &str, local: Option<&str>) -> Result<Vec<Grant>> {
        link_access::list(&self.connection, pairing, local).await
    }
    pub async fn change_link_grant(
        &self,
        pairing: &str,
        workspace: &str,
        remote: Option<&str>,
        expected: Option<&str>,
        new_id: &str,
    ) -> Result<bool> {
        link_access::change(
            &self.connection,
            pairing,
            workspace,
            remote,
            expected,
            new_id,
        )
        .await
    }
    pub async fn forget_link_grants(&self, pairing: &str) -> Result<()> {
        link_access::forget(&self.connection, pairing).await
    }
}

impl CrudStore {
    pub async fn linked_turn_authors(
        &self,
        ids: &[String],
    ) -> Result<std::collections::HashMap<String, pioneer_protocol::TurnAuthorSnapshot>> {
        linked::turn_authors(&self.connection, ids).await
    }
    pub async fn remember_linked_turn_author(
        &self,
        binding: &linked::TurnBinding,
        author: &pioneer_protocol::TurnAuthorSnapshot,
    ) -> Result<bool> {
        anyhow::ensure!(
            binding.history_owner && !binding.executor && !binding.revoked,
            "not a linked history projection"
        );
        let row = linked::prepare_turn_author(&binding.turn_id, author)?;
        linked::remember_turn_author(&self.connection, row).await
    }
    pub async fn linked_turn_binding(&self, id: &str) -> Result<Option<linked::TurnBinding>> {
        linked::turn_binding(&self.connection, id).await
    }
    pub async fn close_unseen_linked_turn(
        &self,
        pair: &str,
        workspace: &str,
        publication: &str,
        id: &str,
    ) -> Result<bool> {
        let tx = self.connection.begin().await?;
        let closed = linked::close_unseen_turn(&tx, pair, workspace, publication, id).await?;
        tx.commit().await?;
        Ok(closed)
    }
    pub async fn reserve_linked_turn(
        &self,
        binding: linked::TurnBinding,
    ) -> Result<linked::TurnBinding> {
        let tx = self.connection.begin().await?;
        let result = linked::reserve_turn(&tx, binding).await?;
        tx.commit().await?;
        Ok(result)
    }
    pub async fn unsettled_linked_turns(
        &self,
        pair: &str,
        after: &str,
    ) -> Result<Vec<linked::TurnBinding>> {
        linked::unsettled_turns(&self.connection, pair, after).await
    }
    pub async fn settle_linked_turn(
        &self,
        binding: &linked::TurnBinding,
        revoke: bool,
    ) -> Result<()> {
        linked::settle_turn(&self.connection, binding, revoke).await
    }
}
