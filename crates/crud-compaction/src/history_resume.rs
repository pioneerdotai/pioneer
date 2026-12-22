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
    // Older cuts remain readable. Reclassify them once during maintenance.
    #[serde(default)]
    selection_version: u8,
    head: String,
    orders: [i64; 3],
    turns: Vec<String>,
    // Reconsider claims on the next publication. A second target can make
    // an earlier input alias ambiguous even when no new input arrived.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    recheck: Vec<String>,
    epoch: u64,
    working: bool,
    through: i64,
    #[serde(default)]
    links: crate::history::HistoryResumeLinks,
}

fn orders(f: &HistoryReadFence) -> [i64; 3] {
    [f.input_order, f.event_order, f.context_order]
}

fn redundant_input_copy(
    payload: &str,
    workspace: &str,
    thread: &str,
    turn: &str,
    authoritative: bool,
) -> bool {
    let Ok(CanonicalTurnEventPayload::ItemCompleted(event)) =
        serde_json::from_str::<CanonicalTurnEventPayload>(payload)
    else {
        return false;
    };
    let pioneer_protocol::TurnItem::UserMessage { attachments, .. } = event.item else {
        return false;
    };
    event.workspace_id == workspace
        && event.thread_id == thread
        && event.turn_id == turn
        && attachments
            .iter()
            .all(|part| authoritative && part.represented_by_user_input())
}

impl CompactionStore {
    /// Rebuild an existing published head during completed-turn maintenance.
    /// No startup scan. A competing publication, edit or first completion
    /// either changes the CAS witness or leaves a stale epoch the reader rejects.
    pub async fn refresh_history_resume(
        &self,
        workspace: &str,
        thread: &str,
        head: &str,
        epoch: u64,
    ) -> Result<bool> {
        use sea_orm::sea_query::Expr;
        let owner = crate::operations::native_owner(workspace, thread);
        let Some(context) = ctx::Entity::find_by_id(&owner)
            .filter(ctx::Column::WorkspaceId.eq(workspace))
            .filter(ctx::Column::ThreadId.eq(thread))
            .filter(ctx::Column::Head.eq(head))
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        if context
            .history_resume
            .as_ref()
            .and_then(|v| serde_json::from_value::<Continuation>(v.clone()).ok())
            .is_some_and(|s| s.head == head && s.epoch == epoch && s.selection_version == 1)
        {
            return Ok(false);
        }
        // Only a sealed, published checkpoint can supply an upgrade cut.
        if cp::Entity::find_by_id(head)
            .select_only()
            .column(cp::Column::Id)
            .filter(cp::Column::Owner.eq(&owner))
            .filter(cp::Column::Status.eq("applied"))
            .filter(cp::Column::ProofVersion.eq(1))
            .filter(cp::Column::FormatVersion.eq(1))
            .into_tuple::<String>()
            .one(&self.connection)
            .await?
            .is_none()
        {
            return Ok(false);
        }
        let Some(value) = self.prepare_history_resume(head, Some(head)).await? else {
            return Ok(false);
        };
        if value["epoch"].as_u64() != Some(epoch) {
            return Ok(false);
        }
        let unchanged = match context.history_resume {
            Some(old) => ctx::Column::HistoryResume.eq(old),
            None => ctx::Column::HistoryResume.is_null(),
        };
        Ok(ctx::Entity::update_many()
            .col_expr(ctx::Column::HistoryResume, Expr::val(value))
            .filter(ctx::Column::Owner.eq(owner))
            .filter(ctx::Column::Head.eq(head))
            .filter(unchanged)
            .exec(&self.connection)
            .await?
            .rows_affected
            == 1)
    }

    /// Summary provenance outlives the source turns. The query needs a
    /// table-valued JSON argument and a correlated cross-check on each target.
    pub async fn history_resume_aliases(
        &self,
        workspace: &str,
        owner: &str,
        links: &crate::history::HistoryResumeLinks,
    ) -> Result<Option<Vec<crate::checkpoint_proofs::HistoricalReplayAlias>>> {
        use crate::checkpoint_proofs::{HistoricalReplayAlias, HistoricalSourceRef};
        let ids = serde_json::to_value(links.keys().collect::<Vec<_>>())?;
        let mut after = i64::MIN;
        let mut aliases = Vec::new();
        loop {
            let page = self
                .connection
                .query_all_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    include_str!("history_resume_aliases.sql"),
                    [
                        workspace.into(),
                        owner.into(),
                        ids.clone().into(),
                        after.into(),
                    ],
                ))
                .await?;
            for row in &page {
                if !row.try_get::<bool>("", "represented")?
                    && !row.try_get::<bool>("", "ambiguous")?
                {
                    return Ok(None);
                }
                after = row.try_get("", "insertion_ordinal")?;
                let source = |prefix| -> Result<HistoricalSourceRef> {
                    Ok(HistoricalSourceRef {
                        source_thread: row.try_get("", &format!("{prefix}_thread"))?,
                        source: SourceRef {
                            scope: row.try_get("", &format!("{prefix}_scope"))?,
                            id: row.try_get("", &format!("{prefix}_id"))?,
                            version: row.try_get("", &format!("{prefix}_version"))?,
                        },
                    })
                };
                aliases.push(HistoricalReplayAlias {
                    covered: source("covered")?,
                    replay: source("replay")?,
                    tool_item_id: row.try_get("", "tool_item_id")?,
                });
            }
            if page.len() < 128 {
                return Ok(Some(aliases));
            }
        }
    }

    pub async fn history_resume_proofs(
        &self,
        thread: &str,
        owner: &str,
        turns: &[String],
        links: &crate::history::HistoryResumeLinks,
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
                        serde_json::to_value(links.keys().collect::<Vec<_>>())?.into(),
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
        let mut previous = context
            .history_resume
            .and_then(|v| serde_json::from_value::<Continuation>(v).ok())
            .filter(|s| {
                s.epoch == epoch && Some(s.head.as_str()) == expected && s.selection_version == 1
            });
        if let Some(saved) = &mut previous {
            saved.turns.append(&mut saved.recheck);
        }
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
        let mut links = previous
            .as_ref()
            .map(|s| s.links.clone())
            .unwrap_or_default();
        let mut linked_working = false;
        if row
            .try_get::<Option<bool>>("", "foreign_root")?
            .unwrap_or(false)
        {
            // PostgreSQL recursive CTE. Publication has already validated
            // the immutable graph. Persist identities, never grants or bodies.
            let nodes = self
                .connection
                .query_all_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    include_str!("history_resume_links.sql"),
                    [
                        head.into(),
                        owner.as_str().into(),
                        context.workspace_id.as_str().into(),
                    ],
                ))
                .await?;
            if nodes.is_empty() || nodes.len() > 65536 {
                return Ok(None);
            }
            links.clear();
            for node in nodes {
                if node.try_get::<Option<bool>>("", "valid")? != Some(true) {
                    return Ok(None);
                }
                linked_working |= node
                    .try_get::<Option<bool>>("", "working")?
                    .unwrap_or(false);
                links.insert(
                    node.try_get("", "id")?,
                    (
                        node.try_get("", "owner")?,
                        node.try_get("", "identity_sha256")?,
                    ),
                );
            }
        }
        if links.is_empty()
            && previous.is_none()
            && !row.try_get::<Option<bool>>("", "covered")?.unwrap_or(false)
        {
            return Ok(None);
        }
        let linked_ids = serde_json::to_value(links.keys().collect::<Vec<_>>())?;
        let mut state = Continuation {
            selection_version: 1,
            head: head.into(),
            links,
            epoch,
            orders: orders(&fence),
            turns: Vec::new(),
            recheck: Vec::new(),
            working: linked_working
                || previous.as_ref().is_some_and(|s| s.working)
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
                        linked_ids.clone().into(),
                    ],
                ))
                .await?;
            let mut copies = Vec::new();
            let mut authoritative = std::collections::BTreeSet::new();
            for row in keep {
                let id: String = row.try_get("", "id")?;
                if row.try_get::<bool>("", "recheck")? {
                    state.recheck.push(id);
                } else if let Some(sid) = row.try_get::<Option<String>>("", "sid")? {
                    let revision: i64 = row.try_get("", "rev")?;
                    if row.try_get::<bool>("", "authoritative")? {
                        authoritative.insert(sid.clone());
                    }
                    copies.push(SourceRef {
                        scope: format!("event:{id}"),
                        id: sid,
                        version: format!("event-revision:{revision}"),
                    });
                } else {
                    state.turns.push(id)
                }
            }
            state.turns.extend(
                self.live_input_copies(&context.workspace_id, thread, &copies, &authoritative)
                    .await?,
            );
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
        state
            .recheck
            .retain(|id| state.turns.binary_search(id).is_err());
        state.recheck.sort_unstable();
        Ok(Some(serde_json::to_value(state)?))
    }

    async fn live_input_copies(
        &self,
        workspace: &str,
        thread: &str,
        copies: &[SourceRef],
        authoritative: &std::collections::BTreeSet<String>,
    ) -> Result<Vec<String>> {
        let mut keep = Vec::new();
        // Use the same attachment policy as the canonical event renderer.
        // If cleanup raced the read, retain the turn conservatively.
        let mut pending = copies;
        while !pending.is_empty() {
            let Ok((count, payloads)) = self
                .compaction_reference_payload_batch(workspace, thread, pending)
                .await
            else {
                break;
            };
            if count == 0 || count > pending.len() || payloads.len() != count {
                break;
            }
            for (source, payload) in pending.iter().zip(payloads) {
                if !redundant_input_copy(
                    &payload,
                    workspace,
                    thread,
                    &source.scope["event:".len()..],
                    authoritative.contains(&source.id),
                ) {
                    keep.push(source.scope["event:".len()..].to_owned())
                }
            }
            pending = &pending[count..];
        }
        keep.extend(pending.iter().map(|s| s.scope["event:".len()..].to_owned()));

        Ok(keep)
    }

    /// Narrow payload work only. The caller keeps all lane selection keys for
    /// publication. SeaQuery cannot expand a bound JSON object into correlated
    /// per-turn sets of exact (scope, id, revision) tuples.
    pub async fn represented_history_turns(
        &self,
        workspace: &str,
        thread: &str,
        fence: &HistoryReadFence,
        proofs: &std::collections::BTreeMap<&str, Vec<&SourceRef>>,
    ) -> Result<std::collections::BTreeSet<String>> {
        let mut omit = std::collections::BTreeSet::new();
        for page in proofs.iter().collect::<Vec<_>>().chunks(64) {
            let mut keys = serde_json::Map::new();
            for (id, sources) in page {
                if sources.len() > 64 {
                    continue;
                }
                let refs: Vec<_> = sources
                    .iter()
                    .map(|s| [&s.scope, &s.id, &s.version])
                    .collect();
                keys.insert((**id).to_owned(), serde_json::to_value(refs)?);
            }
            if keys.is_empty() || serde_json::to_vec(&keys)?.len() > crate::SOURCE_PAGE_BYTES {
                continue;
            }
            let rows = self
                .connection
                .query_all_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    include_str!("history_render_units.sql"),
                    [
                        workspace.into(),
                        thread.into(),
                        Value::Object(keys).into(),
                        fence.input_order.into(),
                        fence.event_order.into(),
                        fence.before.into(),
                    ],
                ))
                .await?;
            let mut copies = Vec::new();
            let mut authoritative = std::collections::BTreeSet::new();
            for row in rows {
                let id: String = row.try_get("", "id")?;
                if let Some(sid) = row.try_get::<Option<String>>("", "sid")? {
                    let revision: i64 = row.try_get("", "rev")?;
                    authoritative.insert(sid.clone());
                    copies.push(SourceRef {
                        scope: format!("event:{id}"),
                        id: sid,
                        version: format!("event-revision:{revision}"),
                    });
                }
                omit.insert(id);
            }
            for live in self
                .live_input_copies(workspace, thread, &copies, &authoritative)
                .await?
            {
                omit.remove(&live);
            }
        }
        Ok(omit)
    }

    pub async fn history_resume(
        &self,
        workspace: &str,
        thread: &str,
        head: &str,
        launch: &str,
        epoch: u64,
        fence: &HistoryReadFence,
    ) -> Result<Option<crate::history::HistoryResume>> {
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
        // An imported proof certifies only this fixed identity. Missing or
        // changed evidence sends the entire request back to the full reader.
        for page in state.links.iter().collect::<Vec<_>>().chunks(128) {
            let keys = page
                .iter()
                .copied()
                .collect::<std::collections::BTreeMap<_, _>>();
            let row = self
                .connection
                .query_one_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    include_str!("history_resume_validate.sql"),
                    [serde_json::to_value(keys)?.into(), workspace.into()],
                ))
                .await?
                .context("resume dependency page")?;
            if !row.try_get::<bool>("", "valid")? {
                return Ok(None);
            }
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
        Ok(Some(crate::history::HistoryResume {
            turns,
            working: state.working,
            links: state.links,
        }))
    }
}

#[test]
fn app_context_needs_a_matching_lane_and_a_canonical_input() {
    let wire = |attachments: Value| {
        serde_json::json!({
            "kind":"item_completed", "payload":{
                "workspace_id":"ws","thread_id":"thread","turn_id":"turn",
                "item":{"type":"userMessage","id":"copy","text":"body","attachments":attachments}
            }
        })
        .to_string()
    };
    let app =
        serde_json::json!({"type":"appContext","attachment":{"appId":"editor","appName":"Editor"}});
    let only = wire(serde_json::json!([app]));
    assert!(redundant_input_copy(&only, "ws", "thread", "turn", true));
    assert!(!redundant_input_copy(&only, "ws", "thread", "turn", false));
    assert!(!redundant_input_copy(&only, "ws", "other", "turn", true));
    assert!(redundant_input_copy(
        &wire(serde_json::json!([])),
        "ws",
        "thread",
        "turn",
        false
    ));
    let mixed = wire(serde_json::json!([app,{"type":"artifact","artifact":{
        "artifact_id":"a","version_id":"v","display_name":"file","kind":"file","status":"ready"
    }}]));
    assert!(serde_json::from_str::<CanonicalTurnEventPayload>(&mixed).is_ok());
    assert!(!redundant_input_copy(&mixed, "ws", "thread", "turn", true));
    assert!(!redundant_input_copy("bad", "ws", "thread", "turn", true));
}
