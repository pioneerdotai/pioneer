//! Detached Composer answers are committed by the delivery projector, after
//! the user's launch turn has already completed. SeaORM entity writes cannot
//! invoke the queue's snapshot publisher or combine its lease function with
//! a second source in one PostgreSQL snapshot. Both statements bind all inputs.
use pioneer_protocol::{
    TaskDelivery, TaskDeliveryMode, TaskDeliveryThreadTarget, TaskEventPayload,
};
use sea_orm::{ConnectionTrait, DatabaseTransaction, DbBackend, Statement};

fn origin_thread(delivery: &TaskDelivery) -> bool {
    delivery.mode == TaskDeliveryMode::Thread
        && delivery.thread_target == Some(TaskDeliveryThreadTarget::OriginThread)
}

pub fn may_publish(event: &TaskEventPayload) -> bool {
    matches!(event, TaskEventPayload::DeliveryDelivered { delivery, .. }
        if delivery.mode == TaskDeliveryMode::UserNotification || origin_thread(delivery))
}

pub(crate) fn candidate(event: &TaskEventPayload) -> Option<String> {
    match event {
        TaskEventPayload::DeliveryDelivered { delivery, .. } if origin_thread(delivery) => {
            Some(delivery.id.clone())
        }
        _ => None,
    }
}

pub(crate) async fn publish(tx: &DatabaseTransaction, id: String) -> anyhow::Result<()> {
    const PUBLISH: &str = concat!(
        "SELECT push_publish_source(principal_id, workspace_id, thread_id,
            jsonb_build_array('turn', thread_id, launch_id), source_info, 3600)
         FROM (",
        include_str!("composer_push.sql"),
        ") AS answer WHERE delivery_id=$1"
    );
    tx.query_one_raw(Statement::from_sql_and_values(
        DbBackend::Postgres,
        PUBLISH,
        [id.into()],
    ))
    .await?;
    Ok(())
}

/// Reuse the publication predicate verbatim at handoff.
pub const ANSWER_SOURCE: &str = include_str!("composer_push.sql");
