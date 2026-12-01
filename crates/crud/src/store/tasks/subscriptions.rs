use crate::CrudStore;
use anyhow::Result;

impl CrudStore {
    pub async fn task_subscription_fanout_progress(
        &self,
        claim: &crate::TaskEventFanoutClaim,
        event_id: &str,
    ) -> Result<Option<crate::TaskSubscriptionFanoutPosition>> {
        pioneer_crud_tasks::event_fanout::subscription_progress(&self.connection, claim, event_id)
            .await
    }

    pub async fn save_task_subscription_fanout_progress(
        &self,
        claim: &crate::TaskEventFanoutClaim,
        progress: crate::TaskSubscriptionFanoutProgress,
    ) -> Result<()> {
        pioneer_crud_tasks::event_fanout::save_subscription_progress(
            &self.connection,
            claim,
            progress,
        )
        .await
    }

    pub async fn task_event_subscriber_frontier(&self, source: &str) -> Result<Option<String>> {
        pioneer_crud_tasks::subscriptions::subscriber_frontier(&self.connection, source).await
    }

    pub async fn task_event_subscribers(
        &self,
        source: &str,
        after: &str,
        through: &str,
    ) -> Result<Vec<String>> {
        pioneer_crud_tasks::subscriptions::subscribers(&self.connection, source, after, through)
            .await
    }

    pub async fn resolve_task_subscription_candidate(
        &self,
        source: &mut pioneer_protocol::TaskSubscriptionSource,
    ) -> Result<()> {
        if source.event == pioneer_protocol::TaskSubscriptionEvent::RunSucceeded {
            source.candidate_id =
                pioneer_crud_tasks::task_result_candidate::find_candidate_by_run_and_status(
                    &self.connection,
                    &source.run_id,
                    pioneer_protocol::TaskResultCandidateStatus::Accepted,
                )
                .await?
                .map(|candidate| candidate.id);
        }
        Ok(())
    }

    pub async fn current_subscription_source(
        &self,
        source: &pioneer_protocol::TaskSubscriptionSource,
    ) -> Result<bool> {
        pioneer_crud_tasks::subscriptions::is_current(&self.connection, source).await
    }

    pub async fn task_subscription_catch_up(
        &self,
        task_id: &str,
        selected: &[pioneer_protocol::TaskSubscriptionEvent],
        cursor: Option<crate::TaskSubscriptionCatchUpCursor>,
    ) -> Result<(
        Vec<pioneer_protocol::TaskSubscriptionSource>,
        Option<crate::TaskSubscriptionCatchUpCursor>,
    )> {
        pioneer_crud_tasks::subscriptions::catch_up(&self.connection, task_id, selected, cursor)
            .await
    }
}
