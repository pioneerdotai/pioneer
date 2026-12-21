//! A single replaceable continuation for the native head. Entries name
//! rendering units, not copies of messages or a list of historical leaves.
use crate::{history_fence::HistoryReadFence, store::CompactionStore};
use anyhow::{Context, Result};
use pioneer_compaction::SourceRef;
use pioneer_crud_conversations::events::CanonicalTurnEventPayload;
use pioneer_entity::{compaction_checkpoint as cp, compaction_context as ctx, turn};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbBackend, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    Statement,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Serialize, Deserialize)]
struct Continuation {
    head: String,
    orders: [i64; 3],
    turns: Vec<String>,
    epoch: u64,
    working: bool,
    through: i64,
}

fn orders(f: &HistoryReadFence) -> [i64; 3] {
    [f.input_order, f.event_order, f.context_order]
}

impl CompactionStore {
    pub async fn history_resume_proofs(
        &self,
        thread: &str,
        owner: &str,
        turns: &[String],
    ) -> Result<Vec<String>> {
        // Use the two reverse indexes with a bounded JSON table argument.
        let mut ids = std::collections::BTreeSet::<String>::new();
        for page in turns.chunks(128) {
            let rows = self
                .connection
                .query_all_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    include_str!("history_resume_proofs.sql"),
                    [
                        serde_json::to_value(page)?.into(),
                        thread.into(),
                        owner.into(),
                    ],
                ))
                .await?;
            for row in rows {
                ids.insert(row.try_get("", "id")?);
            }
        }
        Ok(ids.into_iter().collect())
    }
    // The JSON set and three independently ordered ranges need a table
    // function in FROM, which SeaQuery cannot express as a typed entity.
    async fn resume_page(
        &self,
        thread: &str,
        saved: &Continuation,
        fence: &HistoryReadFence,
        after: &str,
    ) -> Result<Vec<String>> {
        let [i, e, c] = saved.orders;
        let [x, y, z] = orders(fence);
        let rows = self
            .connection
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                include_str!("history_resume_turns.sql"),
                [
                    thread.into(),
                    serde_json::to_value(&saved.turns)?.into(),
                    i.into(),
                    e.into(),
                    c.into(),
                    x.into(),
                    y.into(),
                    z.into(),
                    after.into(),
                ],
            ))
            .await?;
        rows.iter().map(|r| Ok(r.try_get("", "id")?)).collect()
    }

    /// Take the cut before reading any unit. Later inserts necessarily stay
    /// above the cut even if publication is delayed. Without a valid
    /// continuation, page through this thread. Otherwise revisit only
    /// previously live units and the new interval.
    pub(crate) async fn prepare_history_resume(
        &self,
        head: &str,
        expected: Option<&str>,
    ) -> Result<Option<Value>> {
        let Some((owner, operation)) = cp::Entity::find_by_id(head)
            .select_only()
            .columns([cp::Column::Owner, cp::Column::OperationId])
            .into_tuple::<(String, String)>()
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        let Some(context) = ctx::Entity::find_by_id(&owner)
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        if context.head.as_deref() != expected
            || owner != crate::operations::native_owner(&context.workspace_id, &context.thread_id)
        {
            return Ok(None);
        }
        let thread = &context.thread_id;
        let epoch = self
            .compaction_projection_version(&context.workspace_id, thread)
            .await?;
        let previous = context
            .history_resume
            .and_then(|v| serde_json::from_value::<Continuation>(v).ok())
            .filter(|s| s.epoch == epoch && Some(s.head.as_str()) == expected);
        let fence = self.compaction_history_read_fence().await?;
        // The aggregate requires PostgreSQL JSON path extraction and BOOL_OR
        // over sealed portions. A foreign checkpoint needs its own lineage.
        let row=self.connection.query_one_raw(Statement::from_sql_and_values(DbBackend::Postgres,
            r#"SELECT bool_or(o.snapshot::jsonb #>> '{plan,coverage_domain}'='working_context') AS working,
             bool_or(k.source_scope LIKE 'checkpoint:%' AND k.source_scope<>'checkpoint:'||c.owner) AS foreign_root,
             max(t.insertion_ordinal) AS last_turn, bool_or(k.source_scope NOT LIKE 'checkpoint:%') AS covered
             FROM compaction_checkpoint c JOIN compaction_operation o ON o.id=c.operation_id
             LEFT JOIN compaction_coverage k ON k.checkpoint_id=c.id
             LEFT JOIN turn t ON t.id=split_part(k.source_scope,':',2) AND t.thread_id=$2
             WHERE c.owner=$1 AND c.status IN ('applied','retained')
                AND (c.operation_id=$3 OR ($4 AND o.status='completed' AND o.outcome='applied'))"#,
            [owner.as_str().into(),thread.as_str().into(),operation.as_str().into(),previous.is_none().into()])).await?.context("resume coverage")?;
        if row
            .try_get::<Option<bool>>("", "foreign_root")?
            .unwrap_or(false)
            || (previous.is_none() && !row.try_get::<Option<bool>>("", "covered")?.unwrap_or(false))
        {
            return Ok(None);
        }
        let mut state = Continuation {
            head: head.into(),
            epoch,
            orders: orders(&fence),
            turns: Vec::new(),
            working: previous.as_ref().is_some_and(|s| s.working)
                || row.try_get::<Option<bool>>("", "working")?.unwrap_or(false),
            through: previous
                .as_ref()
                .map_or(0, |s| s.through)
                .max(row.try_get::<Option<i64>>("", "last_turn")?.unwrap_or(0)),
        };
        let mut after = String::new();
        loop {
            let page = if let Some(saved) = &previous {
                self.resume_page(thread, saved, &fence, &after).await?
            } else {
                turn::Entity::find()
                    .select_only()
                    .column(turn::Column::Id)
                    .filter(turn::Column::ThreadId.eq(thread))
                    .filter(turn::Column::Id.gt(&after))
                    .order_by_asc(turn::Column::Id)
                    .limit(128)
                    .into_tuple::<String>()
                    .all(&self.connection)
                    .await?
            };
            let Some(last) = page.last() else { break };
            after.clone_from(last);
            // PostgreSQL expands immutable output references inline. No
            // message bodies, grants or raw payloads are copied to the cursor.
            let keep = self
                .connection
                .query_all_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    include_str!("history_resume_keep.sql"),
                    [
                        serde_json::to_value(&page)?.into(),
                        thread.as_str().into(),
                        owner.as_str().into(),
                        operation.as_str().into(),
                    ],
                ))
                .await?;
            let mut copies = Vec::new();
            for row in keep {
                let id: String = row.try_get("", "id")?;
                if let Some(sid) = row.try_get::<Option<String>>("", "sid")? {
                    let revision: i64 = row.try_get("", "rev")?;
                    copies.push(SourceRef {
                        scope: format!("event:{id}"),
                        id: sid,
                        version: format!("event-revision:{revision}"),
                    });
                } else {
                    state.turns.push(id)
                }
            }
            // Only a copy with no attachments is unconditionally empty.
            // If cleanup raced the read, retain the turn conservatively.
            let mut pending = copies.as_slice();
            while !pending.is_empty() {
                let Ok((count, payloads)) = self
                    .compaction_reference_payload_batch(&context.workspace_id, thread, pending)
                    .await
                else {
                    break;
                };
                if count == 0 || count > pending.len() || payloads.len() != count {
                    break;
                }
                for (source, payload) in pending.iter().zip(payloads) {
                    let empty = matches!(serde_json::from_str::<CanonicalTurnEventPayload>(&payload),
                        Ok(CanonicalTurnEventPayload::ItemCompleted(event))
                        if matches!(&event.item,pioneer_protocol::TurnItem::UserMessage{attachments,..} if attachments.is_empty()));
                    if !empty {
                        state.turns.push(source.scope["event:".len()..].to_owned())
                    }
                }
                pending = &pending[count..];
            }
            state
                .turns
                .extend(pending.iter().map(|s| s.scope["event:".len()..].to_owned()));
            if page.len() < 128 {
                break;
            }
        }
        if self
            .compaction_projection_version(&context.workspace_id, thread)
            .await?
            != epoch
        {
            return Ok(None);
        }
        state.turns.sort_unstable();
        Ok(Some(serde_json::to_value(state)?))
    }

    pub async fn history_resume(
        &self,
        workspace: &str,
        thread: &str,
        head: &str,
        launch: &str,
        epoch: u64,
        fence: &HistoryReadFence,
    ) -> Result<Option<(Vec<String>, bool)>> {
        let Some(Some(value)) = ctx::Entity::find()
            .select_only()
            .column(ctx::Column::HistoryResume)
            .filter(ctx::Column::ThreadId.eq(thread))
            .filter(ctx::Column::WorkspaceId.eq(workspace))
            .filter(ctx::Column::Head.eq(head))
            .into_tuple::<Option<Value>>()
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        // An edit can change the rendering role of a source without
        // allocating an append position. Use the complete reader if the
        // projection epoch changed since the cut.
        let Ok(state) = serde_json::from_value::<Continuation>(value) else {
            return Ok(None);
        };
        if state.head != head
            || state.epoch != epoch
            || turn::Entity::find_by_id(launch)
                .filter(turn::Column::ThreadId.eq(thread))
                .filter(turn::Column::InsertionOrdinal.gt(state.through))
                .select_only()
                .column(turn::Column::Id)
                .into_tuple::<String>()
                .one(&self.connection)
                .await?
                .is_none()
        {
            return Ok(None);
        }
        if state
            .orders
            .into_iter()
            .zip(orders(fence))
            .any(|(a, b)| a > b)
        {
            return Ok(None);
        }
        let mut turns = Vec::new();
        loop {
            let page = self
                .resume_page(
                    thread,
                    &state,
                    fence,
                    turns.last().map_or("", String::as_str),
                )
                .await?;
            let done = page.len() < 128;
            turns.extend(page);
            if done {
                break;
            }
        }
        turns.retain(|t| t != launch);
        Ok(Some((turns, state.working)))
    }
}
