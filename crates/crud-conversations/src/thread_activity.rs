use anyhow::{Context, Result};
use pioneer_entity::{thread, turn, turn_work_projection, unread_message_position};
use pioneer_protocol::Thread;
use sea_orm::sea_query::{Expr, Func};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QuerySelect,
    entity::prelude::DateTimeWithTimeZone,
};
use std::collections::HashMap;

/// On-demand recovery for rows that predate the materialized timestamp. The
/// caller supplies one authorized keyset page; no write/backfill job is needed.
pub async fn legacy_activity<C: ConnectionTrait>(
    db: &C,
    ids: &[String],
    cutoff: i64,
) -> Result<HashMap<String, i64>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    anyhow::ensure!(ids.len() <= 100, "legacy activity batch too large");
    let since = chrono::DateTime::from_timestamp(cutoff, 0)
        .context("invalid recent cutoff")?
        .fixed_offset();
    let publications = unread_message_position::Entity::find()
        .select_only()
        .column(unread_message_position::Column::ThreadId)
        .expr_as(
            Func::max(Expr::col(unread_message_position::Column::PublishedAt)),
            "activity",
        )
        .filter(unread_message_position::Column::ThreadId.is_in(ids.iter().cloned()))
        .filter(unread_message_position::Column::PublishedAt.gt(cutoff.max(0)))
        .group_by(unread_message_position::Column::ThreadId)
        .into_tuple::<(String, i64)>()
        .all(db)
        .await?;
    let turns = turn::Entity::find()
        .select_only()
        .column(turn::Column::ThreadId)
        .expr_as(Func::max(Expr::col(turn::Column::CreatedAt)), "activity")
        .filter(turn::Column::ThreadId.is_in(ids.iter().cloned()))
        .filter(turn::Column::TurnKind.eq("conversation"))
        .filter(turn::Column::CreatedAt.gt(since))
        .group_by(turn::Column::ThreadId)
        .into_tuple::<(String, DateTimeWithTimeZone)>()
        .all(db)
        .await?;
    let completed = turn_work_projection::Entity::find()
        .select_only()
        .column(turn_work_projection::Column::ThreadId)
        .expr_as(
            Func::max(Expr::col(turn_work_projection::Column::CompletedAt)),
            "activity",
        )
        .filter(turn_work_projection::Column::ThreadId.is_in(ids.iter().cloned()))
        .filter(turn_work_projection::Column::CompletedAt.gt(since))
        .group_by(turn_work_projection::Column::ThreadId)
        .into_tuple::<(String, DateTimeWithTimeZone)>()
        .all(db)
        .await?;
    let mut result: HashMap<_, _> = publications.into_iter().collect();
    for (id, at) in turns.into_iter().chain(completed) {
        let at = at.timestamp();
        result
            .entry(id)
            .and_modify(|previous| *previous = (*previous).max(at))
            .or_insert(at);
    }
    Ok(result)
}

pub async fn summaries<C: ConnectionTrait>(
    db: &C,
    workspace_id: &str,
    ids: &[String],
) -> Result<Vec<Thread>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    anyhow::ensure!(ids.len() <= 100, "thread activity metadata batch too large");
    let models = thread::Entity::find()
        .filter(thread::Column::WorkspaceId.eq(workspace_id))
        .filter(thread::Column::SidebarVisibility.eq("visible"))
        .filter(thread::Column::Id.is_in(ids.iter().cloned()))
        .all(db)
        .await?;
    let mut summaries = Vec::with_capacity(models.len());
    for model in models {
        if let Some(mut thread) = crate::protocol_projection::thread_from_db_model(model)? {
            // Section rows need the same tooltip/preview source and no history.
            // Unnamed rows display a preview prefix. The Gateway budgets the
            // complete encoded row, including long titles and author metadata.
            thread.preview = thread.preview.trim_start().chars().take(240).collect();
            summaries.push(thread);
        }
    }
    Ok(summaries)
}
