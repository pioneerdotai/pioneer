//! Attach and release retained history roots for runtime and Task snapshots.
use crate::{frozen_lifetime, store::CompactionStore};
use anyhow::Result;
use pioneer_crud_execution::turn_runtime_snapshot::{
    self, NewTurnRuntimeSnapshot, TurnRuntimeSnapshotRecord,
};
use pioneer_crud_tasks::{
    conversation_snapshot::{
        self as task_run_conversation_snapshot, NewTaskRunConversationSnapshot,
        TaskRunConversationSnapshotRecord,
    },
    task_child_producers,
};
use pioneer_postgres_pools::{
    DEFAULT_LOCK_RETRY_ATTEMPTS, DEFAULT_LOCK_RETRY_BASE_DELAY_MS, retry_with_backoff,
};
use sea_orm::{ConnectionTrait, DbBackend, EntityTrait, QuerySelect, Statement, TransactionTrait};
use std::{future::Future, time::Duration};

pub(crate) async fn retry_snapshot_write<T, F, Fut>(operation: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    retry_with_backoff(
        operation,
        pioneer_crud_tasks::retry::is_retryable,
        DEFAULT_LOCK_RETRY_ATTEMPTS,
        Duration::from_millis(DEFAULT_LOCK_RETRY_BASE_DELAY_MS),
    )
    .await
}

#[derive(Debug)]
pub struct HistoryPreparationChanged(pub &'static str);

impl std::fmt::Display for HistoryPreparationChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for HistoryPreparationChanged {}

#[derive(Clone, Debug, Default)]
pub struct HistoryPublication {
    pub authority: Option<pioneer_crud_access::policy_generation::TaskReadAuthorityRevision>,
    pub lanes: Vec<LaneHistoryRead>,
    pub dispatch_epochs: std::collections::BTreeMap<String, u64>,
}

#[derive(Clone, Debug)]
pub struct LaneHistoryRead {
    pub thread: String,
    pub excluded: Option<String>,
    pub fence: crate::history_fence::HistoryReadFence,
    pub head: Option<Option<String>>,
    pub selection: serde_json::Value,
    pub turns: Option<serde_json::Value>,
    pub prefix_modes: serde_json::Value,
}

// SeaQuery cannot expand a JSON array as a named table. Pass the
// per-request dependency sets as parameters; PostgreSQL compares real keys.
const LINE_QUERY: &str = "SELECT v->>'thread' AS thread, v->>'excluded' AS excluded, v->>'delivery_checkpoint' AS delivery_checkpoint,
    v->'resume' AS resume, (v->>'cutoff')::timestamptz AS cutoff,(v->>'first')::bigint AS first,
    (v->>'turn_order')::bigint AS turn_order,(v->>'input_order')::bigint AS input_order,
    (v->>'event_order')::bigint AS event_order,(v->>'context_order')::bigint AS context_order,
    (v->>'deliveries')::boolean AS deliveries,(v->>'causal')::boolean AS causal,v->'expected' AS expected,v->'modes' AS modes,
    (v->>'expected_count')::bigint AS expected_count,v->>'no_head_owner' AS no_head_owner
    FROM jsonb_array_elements($2::text::jsonb) lines(v)";
// Bound the primary delivery locators before expanding their output dependencies.
fn selection_sql(delivery_bound: &str, checkpoint: bool, resume: bool) -> String {
    let candidates;
    let delivery_relation = if resume {
        "jsonb_array_elements_text(nullif(w.resume,'null'::jsonb)) k(id) CROSS JOIN LATERAL
        (SELECT * FROM public.task_delivery WHERE delivered_turn_id=k.id AND target_thread_id=w.thread AND workspace_id=$1 OFFSET 0) d"
    } else if checkpoint {
        candidates = format!(
            "({}) k CROSS JOIN LATERAL (SELECT * FROM public.task_delivery WHERE id=k.id OFFSET 0) d",
            include_str!("history_delivery_candidates.sql")
        );
        candidates.as_str()
    } else {
        "task_delivery d"
    };
    format!(
        include_str!("history_selection.sql"),
        delivery_bound = delivery_bound,
        turn_relation = if resume {
            r#"jsonb_array_elements_text(nullif(w.resume,'null'::jsonb)) k(id) CROSS JOIN LATERAL
                (SELECT * FROM public.turn WHERE id=k.id OFFSET 0) t"#
        } else {
            "turn t"
        },
        delivery_relation = delivery_relation
    )
}
const APPENDS: &str = include_str!("history_publication.sql");

fn line_parameters(
    thread: &str,
    excluded: Option<&str>,
    fence: &crate::history_fence::HistoryReadFence,
    deliveries: bool,
    expected: Option<&serde_json::Value>,
    modes: Option<&serde_json::Value>,
) -> serde_json::Value {
    serde_json::json!({
        "resume": fence.resume_turns, "delivery_checkpoint": deliveries.then_some(&fence.delivery_checkpoint), "thread": thread, "excluded": excluded, "cutoff": fence.before, "first": fence.checkpoint_tail_from,
        "turn_order": fence.turn_order, "input_order": fence.input_order, "event_order": fence.event_order,
        "context_order": fence.context_order, "deliveries": deliveries,
        "expected": expected,
        "expected_count": expected.and_then(serde_json::Value::as_object).map(|keys| keys.len()),
        "modes": modes.unwrap_or(&serde_json::json!([])),
    })
}

pub struct PreparedPublication<'a> {
    proof: &'a HistoryPublication,
    visibility: Result<Option<String>, HistoryPreparationChanged>,
    page_check: Option<Statement>,
}

impl HistoryPublication {
    /// Encode the selection before reserving a writer or retaining a reader.
    fn selection_statements(
        &self,
        workspace: &str,
        publishing: bool,
    ) -> Result<(Option<Statement>, Option<Statement>)> {
        if self.lanes.is_empty() && self.dispatch_epochs.is_empty() {
            return Ok((None, None));
        }
        let mut lines = Vec::new();
        for lane in &self.lanes {
            let mut deliveries = line_parameters(
                &lane.thread,
                lane.excluded.as_deref(),
                &lane.fence,
                true,
                Some(&lane.selection),
                None,
            );
            deliveries["causal"] = lane.turns.is_some().into();
            if lane.head == Some(None) {
                // A missing context row cannot be locked FOR SHARE.
                deliveries["no_head_owner"] =
                    crate::operations::native_owner(workspace, &lane.thread).into();
            }
            lines.push(deliveries);
            if let Some(turns) = &lane.turns {
                lines.push(line_parameters(
                    &lane.thread,
                    lane.excluded.as_deref(),
                    &lane.fence,
                    false,
                    Some(turns),
                    Some(&lane.prefix_modes),
                ));
            }
        }
        // One statement snapshot for all lanes, mutable relations and negative
        // membership. Each key is unique within its section. Equality of the
        // count plus equality at every actual key detects removed keys too.
        let checkpoint = self
            .lanes
            .iter()
            .any(|lane| lane.fence.delivery_checkpoint.is_some());
        let resume = self
            .lanes
            .iter()
            .any(|lane| lane.fence.resume_turns.is_some());
        // Keep one statement snapshot across the inherited lines and the
        // destination. An ancestor has its own cutoff and no resume list.
        let selection = if resume
            && self
                .lanes
                .iter()
                .any(|lane| lane.fence.resume_turns.is_none())
        {
            let full = selection_sql("", false, false);
            let tail = selection_sql("", false, true);
            format!(
                "SELECT * FROM ({full}) x WHERE w.resume='null'::jsonb
                UNION ALL SELECT * FROM ({tail}) x WHERE w.resume<>'null'::jsonb"
            )
        } else {
            selection_sql("", checkpoint, resume)
        };
        let mismatch = format!("NOT EXISTS (SELECT 1 FROM thread th WHERE th.id=w.thread AND th.workspace_id=$1)
               OR EXISTS (SELECT 1 FROM compaction_context c WHERE c.owner=w.no_head_owner AND c.head IS NOT NULL)
               OR (w.deliveries AND ({APPENDS}))
               OR EXISTS (SELECT 1 FROM jsonb_array_elements(w.modes) m(pair)
                  LEFT JOIN public.turn t ON t.id=(m.pair->>0) AND t.thread_id=w.thread
                  WHERE t.id IS NULL OR ((t.send_mode IN ('agent','chat')) IS TRUE)<>(m.pair->>1)::boolean
                     OR ((m.pair->>2)::boolean IS TRUE AND NOT EXISTS (
                        SELECT 1 FROM public.task_run pr JOIN public.task pa ON pa.id=pr.task_id
                        WHERE pr.id=t.id AND pa.workspace_id=$1)))
               OR (SELECT count(*)<>w.expected_count
                       OR count(*) FILTER (WHERE w.expected->(d.kind||':'||d.id) IS DISTINCT FROM d.value)>0
                   FROM ({selection}) d)");
        let params = "FROM (VALUES ($1::text,$3::text)) p(workspace,epochs)";
        // Keep the lane projection outside the per-key aggregate. Pulling it
        // into the aggregate repeatedly extracts the same large expected map.
        let sql = format!("SELECT pg_current_snapshot()::text AS visibility {params}
            WHERE NOT EXISTS ({CHANGED_EPOCHS}) AND NOT EXISTS (SELECT 1 FROM ({LINE_QUERY} OFFSET 0) w WHERE {mismatch})");
        let encoded = serde_json::to_string(&lines)?;
        let epochs = serde_json::to_string(&self.dispatch_epochs)?;
        let bindings = [
            workspace.into(),
            encoded.as_str().into(),
            epochs.as_str().into(),
        ];
        let dependencies = self.dispatch_epochs.len()
            + lines
                .iter()
                .map(|line| {
                    line["expected"].as_object().map_or(0, |keys| keys.len())
                        + line["modes"].as_array().map_or(0, |modes| modes.len())
                })
                .sum::<usize>();
        let page_check = if publishing
            && !checkpoint
            && !resume
            && lines.len() <= crate::SOURCE_PAGE_ROWS as usize
            && dependencies <= crate::SOURCE_PAGE_ROWS as usize
            && encoded.len() + epochs.len() <= crate::SOURCE_PAGE_BYTES
        {
            let scope = format!(
                include_str!("history_publication_page.sql"),
                mismatch = mismatch
            );
            // NULL means a candidate range overflowed. A false match is a
            // definite change even if another range could not be certified.
            let sql = format!(
                "SELECT CASE WHEN EXISTS ({CHANGED_EPOCHS}) THEN false ELSE (
                SELECT CASE WHEN count(*) FILTER (WHERE changed)>0 THEN false
                            WHEN count(changed)<count(*) THEN NULL ELSE true END
                FROM ({LINE_QUERY}) w CROSS JOIN LATERAL (
                    SELECT greatest($4::bigint,w.expected_count) AS budget
                ) lim CROSS JOIN LATERAL ({scope}) checked
                ) END AS valid {params}"
            );
            let mut values = bindings.to_vec();
            values
                .push(((crate::SOURCE_PAGE_ROWS as i64) / (self.lanes.len().max(1) as i64)).into());
            Some(Statement::from_sql_and_values(
                DbBackend::Postgres,
                sql,
                values,
            ))
        } else {
            None
        };
        Ok((
            Some(Statement::from_sql_and_values(
                DbBackend::Postgres,
                sql,
                bindings,
            )),
            page_check,
        ))
    }

    async fn read_selection(
        &self,
        db: &impl ConnectionTrait,
        (statement, page_check): (Option<Statement>, Option<Statement>),
    ) -> Result<PreparedPublication<'_>> {
        // Keep a stale outcome until the write actually wins insert-if-absent.
        // A replay of an already published snapshot does not consume this proof.
        let visibility = match statement {
            None => Ok(None),
            Some(statement) => match db.query_one_raw(statement).await? {
                Some(row) => Ok(Some(row.try_get("", "visibility")?)),
                None => Err(HistoryPreparationChanged(
                    "selected history sources or delivery changed",
                )),
            },
        };
        Ok(PreparedPublication {
            proof: self,
            visibility,
            page_check,
        })
    }

    /// Validate the selection on the scoped reader, before opening the writer.
    /// Attaching a runtime, CLI or Task root does not write the selected turn,
    /// canonical source or delivery rows. Their checked view is sealed below.
    pub async fn prepare(
        &self,
        db: &impl ConnectionTrait,
        workspace: &str,
    ) -> Result<PreparedPublication<'_>> {
        self.read_selection(db, self.selection_statements(workspace, true)?)
            .await
    }
}

impl PreparedPublication<'_> {
    pub async fn verify(
        self,
        db: &impl ConnectionTrait,
        workspace: &str,
        publishing: bool,
    ) -> Result<()> {
        if let Some(expected) = self.proof.authority {
            let actual = pioneer_crud_access::policy_generation::task_read_authority_revision(
                db, publishing,
            )
            .await?;
            if expected != actual {
                return Err(HistoryPreparationChanged("history read authority changed").into());
            }
        }
        for line in &self.proof.lanes {
            if let Some(expected) = &line.head {
                use pioneer_entity::compaction_context as ctx;
                let owner = crate::operations::native_owner(workspace, &line.thread);
                let q = ctx::Entity::find_by_id(owner)
                    .select_only()
                    .column(ctx::Column::Head);
                let q = if publishing { q.lock_shared() } else { q };
                if q.into_tuple::<Option<String>>().one(db).await?.flatten() != *expected {
                    return Err(HistoryPreparationChanged("history checkpoint changed").into());
                }
            }
        }
        if let Some(visibility) = self.visibility?
            && publishing
        {
            db.execute_unprepared("SELECT pg_catalog.pg_advisory_xact_lock_shared(1885955182, 1)")
                .await?;
            // READ COMMITTED takes this statement's snapshot after the wait.
            // Equal visibility certifies even missing keys. Otherwise recheck a
            // bounded selection in the writer's current view.
            let same_view = db
                .query_one_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    "SELECT 1 WHERE pg_current_snapshot()::text = $1",
                    [visibility.into()],
                ))
                .await?
                .is_some();
            if !same_view {
                if let Some(statement) = self.page_check {
                    let row = db
                        .query_one_raw(statement)
                        .await?
                        .ok_or_else(|| anyhow::anyhow!("missing history selection verdict"))?;
                    match row.try_get::<Option<bool>>("", "valid")? {
                        Some(true) => return Ok(()),
                        Some(false) => {
                            return Err(HistoryPreparationChanged(
                                "selected history sources or delivery changed",
                            )
                            .into());
                        }
                        None => {}
                    }
                }
                return Err(anyhow::Error::new(
                    pioneer_crud_conversations::turn_payload::PreflightRace,
                )
                .context("history visibility changed during publication validation"));
            }
        }
        Ok(())
    }
}

// SeaQuery cannot expand a bound JSON object as a table of epoch keys.
const CHANGED_EPOCHS: &str = "SELECT 1 FROM json_each_text(p.epochs::json) wanted
    LEFT JOIN thread t ON t.id=wanted.key AND t.workspace_id=p.workspace
    LEFT JOIN compaction_projection_epoch e ON e.thread_id=t.id
    WHERE t.id IS NULL OR COALESCE(e.version,0)<>wanted.value::bigint";

async fn verify_source_epochs<C: ConnectionTrait>(
    db: &C,
    workspace: &str,
    epochs_json: &str,
) -> Result<()> {
    let changed = db
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            format!(
                "SELECT 1 FROM (VALUES ($1::text,$2::text)) p(workspace,epochs)
                 WHERE EXISTS ({CHANGED_EPOCHS})"
            ),
            [workspace.into(), epochs_json.into()],
        ))
        .await?;
    if changed.is_some() {
        return Err(
            HistoryPreparationChanged("history source epochs changed before publication").into(),
        );
    }
    Ok(())
}

async fn attach_runtime_snapshot<C: ConnectionTrait>(
    db: &C,
    snapshot: NewTurnRuntimeSnapshot,
    root: &frozen_lifetime::PreparedFrozenRoot,
) -> Result<TurnRuntimeSnapshotRecord> {
    root.verify(db, &snapshot.workspace_id).await?;
    task_child_producers::lock_capsule_turn(db, &snapshot.turn_id).await?;
    let old = turn_runtime_snapshot::lock_identity(db, &snapshot.turn_id).await?;
    let capsule_identity_changed = old.as_ref().is_none_or(|(thread, workspace)| {
        thread != &snapshot.thread_id || workspace != &snapshot.workspace_id
    });
    let frozen_manifest_id = root.locator();
    let row = turn_runtime_snapshot::upsert_turn_runtime_snapshot(
        db,
        snapshot,
        frozen_manifest_id.as_deref(),
    )
    .await?;
    if capsule_identity_changed {
        task_child_producers::capsule_birth(db, &row.turn_id).await?;
    }
    Ok(row)
}

impl CompactionStore {
    // The eligibility probe shares the tail reader's PostgreSQL split_part
    // and substring-from expressions, unavailable in typed Entity filters.
    pub async fn compaction_history_tail_available(
        &self,
        workspace: &str,
        thread: &str,
        head: &str,
        turn: &str,
    ) -> Result<bool> {
        Ok(self
            .connection
            .query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                include_str!("history_tail_available.sql"),
                [workspace.into(), thread.into(), head.into(), turn.into()],
            ))
            .await?
            .is_some())
    }

    pub async fn history_lane_selection(
        &self,
        workspace: &str,
        thread: &str,
        excluded: Option<&str>,
        fence: &crate::history_fence::HistoryReadFence,
        deliveries: bool,
    ) -> Result<serde_json::Value> {
        let line = line_parameters(thread, excluded, fence, deliveries, None, None);
        let selection = selection_sql(
            r#"AND ($3::text IS NULL OR d.id COLLATE "C" > $4::text) ORDER BY d.id COLLATE "C" LIMIT $5"#,
            deliveries && fence.delivery_checkpoint.is_some(),
            fence.resume_turns.is_some(),
        );
        let sql = format!("WITH page AS MATERIALIZED (
            SELECT d.* FROM ({LINE_QUERY}) w CROSS JOIN LATERAL ({selection}) d
            WHERE ($3::text IS NULL OR (d.kind,d.id) > ($3,$4::text))
            ORDER BY d.kind,d.id LIMIT $5
        ), sized AS (
            SELECT page.*, sum(octet_length(id)+octet_length(value::text)+2) OVER
                (ORDER BY kind,id ROWS UNBOUNDED PRECEDING) AS bytes,
                row_number() OVER (ORDER BY kind,id) AS pos, count(*) OVER () AS candidates FROM page
        ) SELECT kind, CASE WHEN bytes<=$6 THEN id END AS id,
                       CASE WHEN bytes<=$6 THEN value END AS value, pos=candidates AND candidates<$5 AS done FROM sized
          WHERE bytes<=$6 OR pos=1 ORDER BY kind,sized.id");
        let lines = serde_json::to_string(&[line])?;
        let mut after: Option<(String, String)> = None;
        let mut keys = serde_json::Map::new();
        loop {
            let rows = self
                .connection
                .query_all_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    &sql,
                    [
                        workspace.into(),
                        lines.as_str().into(),
                        after.as_ref().map(|(kind, _)| kind.as_str()).into(),
                        after.as_ref().map(|(_, id)| id.as_str()).into(),
                        (crate::SOURCE_PAGE_ROWS as i64).into(),
                        (crate::SOURCE_PAGE_BYTES as i64).into(),
                    ],
                ))
                .await?;
            let Some(last) = rows.last() else { break };
            let done: bool = last.try_get("", "done")?;
            for row in rows {
                let kind: String = row.try_get("", "kind")?;
                let id = row.try_get::<Option<String>>("", "id")?.ok_or_else(|| {
                    anyhow::anyhow!("single history selection entry exceeds metadata page bound")
                })?;
                keys.insert(format!("{kind}:{id}"), row.try_get("", "value")?);
                after = Some((kind, id));
            }
            if done {
                break;
            }
        }
        Ok(serde_json::Value::Object(keys))
    }

    pub async fn history_delivery_matches(
        &self,
        workspace: &str,
        thread: &str,
        excluded: Option<&str>,
        fence: &crate::history_fence::HistoryReadFence,
        delivery_id: &str,
        expected: Option<&serde_json::Value>,
    ) -> Result<bool> {
        let line = line_parameters(thread, excluded, fence, true, None, None);
        let selection = selection_sql(
            "AND d.id=$3",
            fence.delivery_checkpoint.is_some(),
            fence.resume_turns.is_some(),
        );
        let sql = format!(
            "SELECT (SELECT d.value FROM ({LINE_QUERY}) w CROSS JOIN LATERAL ({selection}) d
                           WHERE d.kind='d') IS NOT DISTINCT FROM $4::text::jsonb AS matches"
        );
        let row = self
            .connection
            .query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                sql,
                [
                    workspace.into(),
                    serde_json::to_string(&[line])?.into(),
                    delivery_id.into(),
                    expected.map(serde_json::to_string).transpose()?.into(),
                ],
            ))
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing delivery comparison"))?;
        Ok(row.try_get("", "matches")?)
    }

    pub async fn verify_history_for_dispatch(
        &self,
        workspace: &str,
        proof: &HistoryPublication,
    ) -> Result<()> {
        let statement = proof.selection_statements(workspace, false)?;
        let reader = self.connection.begin_read().await?;
        let proof = proof.read_selection(&reader, statement).await?;
        proof.verify(&reader, workspace, false).await?;
        reader.commit().await?;
        Ok(())
    }

    pub async fn upsert_turn_runtime_snapshot(
        &self,
        snapshot: NewTurnRuntimeSnapshot,
    ) -> Result<TurnRuntimeSnapshotRecord> {
        self.upsert_turn_runtime_snapshot_with_source_epochs(
            snapshot,
            &std::collections::BTreeMap::new(),
        )
        .await
    }

    pub async fn upsert_turn_runtime_snapshot_with_source_epochs(
        &self,
        snapshot: NewTurnRuntimeSnapshot,
        source_epochs: &std::collections::BTreeMap<String, u64>,
    ) -> Result<TurnRuntimeSnapshotRecord> {
        self.publish_runtime_history(snapshot, source_epochs, &HistoryPublication::default())
            .await
    }

    pub async fn publish_runtime_history(
        &self,
        snapshot: NewTurnRuntimeSnapshot,
        source_epochs: &std::collections::BTreeMap<String, u64>,
        publication: &HistoryPublication,
    ) -> Result<TurnRuntimeSnapshotRecord> {
        let task_change = self.connection.work_signal("tasks.lifecycle").changing();
        let task_before =
            pioneer_entity::turn_runtime_snapshot::Entity::find_by_id(snapshot.turn_id.clone())
                .select_only()
                .columns([
                    pioneer_entity::turn_runtime_snapshot::Column::ThreadId,
                    pioneer_entity::turn_runtime_snapshot::Column::WorkspaceId,
                ])
                .into_tuple::<(String, String)>()
                .one(&self.connection)
                .await?;
        let task_requested = (snapshot.thread_id.clone(), snapshot.workspace_id.clone());
        let task_result = async {
            let frozen_change = self.connection.work_signal("maintenance.frozen").changing();
            let html_change = self.connection.work_signal("maintenance.html").changing();
            let maintenance_result = async {
                let root = frozen_lifetime::PreparedFrozenRoot::history(&snapshot.history_json)?;
                // Preparation reads these epochs without writer capacity. Edits can
                // race the handoff, so revalidate them in the runtime-root transaction.
                let source_epochs_json = serde_json::to_string(source_epochs)?;
                anyhow::ensure!(
                    source_epochs_json.len() <= crate::SOURCE_PAGE_BYTES,
                    "runtime source epochs exceed metadata byte bound"
                );
                retry_snapshot_write(|| async {
                    let proof = publication
                        .prepare(&self.connection, &snapshot.workspace_id)
                        .await?;
                    let transaction = self
                        .connection
                        .begin_with_config(
                            (!publication.lanes.is_empty()
                                || !publication.dispatch_epochs.is_empty())
                            .then_some(sea_orm::IsolationLevel::ReadCommitted),
                            None,
                        )
                        .await?;
                    let before = pioneer_entity::turn_runtime_snapshot::Entity::find_by_id(
                        snapshot.turn_id.clone(),
                    )
                    .select_only()
                    .columns([
                        pioneer_entity::turn_runtime_snapshot::Column::FrozenManifestId,
                        pioneer_entity::turn_runtime_snapshot::Column::WorkspaceId,
                    ])
                    .into_tuple::<(Option<String>, String)>()
                    .one(&transaction)
                    .await?;
                    let html_changed = before
                        .as_ref()
                        .is_none_or(|(_, workspace)| workspace != &snapshot.workspace_id);
                    let old_root = before.and_then(|(root, _)| root);

                    let result =
                        attach_runtime_snapshot(&transaction, snapshot.clone(), &root).await?;
                    proof
                        .verify(&transaction, &snapshot.workspace_id, true)
                        .await?;
                    if !source_epochs.is_empty() && source_epochs != &publication.dispatch_epochs {
                        verify_source_epochs(
                            &transaction,
                            &snapshot.workspace_id,
                            &source_epochs_json,
                        )
                        .await?;
                    }
                    transaction.commit().await?;
                    Ok((
                        result,
                        frozen_lifetime::changed_root_keys(old_root, root.locator()),
                        html_changed,
                    ))
                })
                .await
            }
            .await;
            if let Ok((_, keys, html_changed)) = &maintenance_result {
                html_change.completed(*html_changed);
                frozen_lifetime::complete_keys(frozen_change, keys, true);
            }
            maintenance_result.map(|(record, _, _)| record)
        }
        .await;
        if task_result.is_ok() {
            task_change.completed(task_before.as_ref() != Some(&task_requested));
        }
        task_result
    }

    pub async fn get_turn_runtime_snapshot(
        &self,
        turn_id: &str,
    ) -> Result<Option<TurnRuntimeSnapshotRecord>> {
        turn_runtime_snapshot::find_turn_runtime_snapshot(&self.connection, turn_id).await
    }

    pub async fn clear_turn_runtime_snapshot_agent_skill_versions_if_matches(
        &self,
        thread_id: &str,
        turn_id: &str,
        expected_agent_skill_versions_json: &str,
    ) -> Result<bool> {
        let thread_id = thread_id.to_owned();
        let turn_id = turn_id.to_owned();
        let expected_agent_skill_versions_json = expected_agent_skill_versions_json.to_owned();
        retry_snapshot_write(|| async {
            turn_runtime_snapshot::clear_agent_skill_versions_if_matches(
                &self.connection,
                thread_id.as_str(),
                turn_id.as_str(),
                expected_agent_skill_versions_json.as_str(),
                chrono::Utc::now().fixed_offset(),
            )
            .await
        })
        .await
    }

    pub async fn delete_turn_runtime_snapshot(&self, turn_id: &str) -> Result<u64> {
        let frozen_change = self.connection.work_signal("maintenance.frozen").changing();
        let maintenance_changes = [self.connection.work_signal("maintenance.html").changing()];
        let maintenance_result = async {
            let turn_id = turn_id.to_owned();
            retry_snapshot_write(|| async {
                let transaction = self.connection.begin().await?;
                let old_root =
                    pioneer_entity::turn_runtime_snapshot::Entity::find_by_id(turn_id.to_owned())
                        .select_only()
                        .column(pioneer_entity::turn_runtime_snapshot::Column::FrozenManifestId)
                        .into_tuple::<Option<String>>()
                        .one(&transaction)
                        .await?
                        .flatten();
                let deleted = turn_runtime_snapshot::delete_turn_runtime_snapshot(
                    &transaction,
                    turn_id.as_str(),
                )
                .await?;
                transaction.commit().await?;
                Ok((deleted, frozen_lifetime::changed_root_keys(old_root, None)))
            })
            .await
        }
        .await;
        let maintenance_changed = maintenance_result
            .as_ref()
            .is_ok_and(|(changed, _)| *changed > 0);
        if let Ok((_, keys)) = &maintenance_result {
            frozen_lifetime::complete_keys(frozen_change, keys, maintenance_changed);
        }
        if maintenance_result.is_ok() {
            for change in maintenance_changes {
                change.completed(maintenance_changed);
            }
        }
        maintenance_result.map(|(deleted, _)| deleted)
    }

    pub async fn delete_turn_runtime_snapshots_for_closed_turns(&self) -> Result<u64> {
        let maintenance_changes = [
            self.connection.work_signal("maintenance.frozen").changing(),
            self.connection.work_signal("maintenance.html").changing(),
        ];
        let maintenance_result = async {
            retry_snapshot_write(|| async {
                turn_runtime_snapshot::delete_turn_runtime_snapshots_for_closed_turns(
                    &self.connection,
                )
                .await
            })
            .await
        }
        .await;
        let maintenance_changed = maintenance_result
            .as_ref()
            .is_ok_and(|changed| *changed > 0);
        if maintenance_result.is_ok() {
            for change in maintenance_changes {
                change.completed(maintenance_changed);
            }
        }
        maintenance_result
    }

    pub async fn insert_task_run_conversation_snapshot_if_absent(
        &self,
        snapshot: NewTaskRunConversationSnapshot,
    ) -> Result<TaskRunConversationSnapshotRecord> {
        self.insert_prepared_task_run_snapshot(
            snapshot,
            &Default::default(),
            &HistoryPublication::default(),
        )
        .await
    }

    pub async fn insert_prepared_task_run_snapshot(
        &self,
        snapshot: NewTaskRunConversationSnapshot,
        source_epochs: &std::collections::BTreeMap<String, u64>,
        publication: &HistoryPublication,
    ) -> Result<TaskRunConversationSnapshotRecord> {
        let epochs = serde_json::to_string(source_epochs)?;
        anyhow::ensure!(
            epochs.len() <= crate::SOURCE_PAGE_BYTES,
            "Task source epochs exceed metadata byte bound"
        );
        let change = self.connection.work_signal("tasks.lifecycle").changing();
        let existed = pioneer_entity::task_run_conversation_snapshot::Entity::find_by_id(
            snapshot.run_id.clone(),
        )
        .select_only()
        .column(pioneer_entity::task_run_conversation_snapshot::Column::RunId)
        .into_tuple::<String>()
        .one(&self.connection)
        .await?
        .is_some();
        let task_result = async {
            let frozen_change = self.connection.work_signal("maintenance.frozen").changing();
            let frozen_task_keys = vec![format!("t:{}", snapshot.task_id)];
            let maintenance_change = self.connection.work_signal("maintenance.html").changing();
            let maintenance_result = async {
                let root = frozen_lifetime::PreparedFrozenRoot::history(&snapshot.history_json)?;
                let prepared = root
                    .locator()
                    .is_none()
                    .then(|| {
                        pioneer_crud_payloads::storage::PreparedPayload::new(&snapshot.history_json)
                    })
                    .transpose()?;
                retry_snapshot_write(|| async {
                    // An already accepted winner is a complete logical read. Do not
                    // acquire/replace its root or replay a committed write to hydrate.
                    if let Some(winner) = task_run_conversation_snapshot::get_scoped(
                        &self.connection,
                        &snapshot.run_id,
                    )
                    .await?
                    {
                        return Ok((winner, false));
                    }
                    let proof = publication
                        .prepare(&self.connection, &snapshot.workspace_id)
                        .await?;
                    let transaction = self
                        .connection
                        .begin_with_config(
                            (!publication.lanes.is_empty()
                                || !publication.dispatch_epochs.is_empty())
                            .then_some(sea_orm::IsolationLevel::ReadCommitted),
                            None,
                        )
                        .await?;
                    root.verify(&transaction, &snapshot.workspace_id).await?;
                    let (stored, inserted) = task_run_conversation_snapshot::insert_if_absent(
                        &transaction,
                        &snapshot,
                        root.locator(),
                        prepared.as_ref(),
                    )
                    .await?;
                    if !inserted {
                        transaction.rollback().await?;
                        return Err(pioneer_crud_conversations::turn_payload::PreflightRace.into());
                    }
                    task_child_producers::run(&transaction, &snapshot.run_id).await?;
                    proof
                        .verify(&transaction, &snapshot.workspace_id, true)
                        .await?;
                    if !source_epochs.is_empty() && source_epochs != &publication.dispatch_epochs {
                        verify_source_epochs(&transaction, &snapshot.workspace_id, &epochs).await?;
                    }
                    transaction.commit().await?;
                    // The bytes prepared by the winning transaction remain
                    // available even if the row is deleted after commit.
                    Ok((
                        task_run_conversation_snapshot::record_from_bytes(
                            stored,
                            snapshot.history_json.clone(),
                        ),
                        true,
                    ))
                })
                .await
            }
            .await;
            let maintenance_changed = maintenance_result
                .as_ref()
                .is_ok_and(|(_, inserted)| *inserted);
            if maintenance_result.is_ok() {
                frozen_change.completed_keys(if maintenance_changed {
                    &frozen_task_keys
                } else {
                    &[]
                });
                maintenance_change.completed(maintenance_changed);
            }
            maintenance_result.map(|(record, _)| record)
        }
        .await;
        if task_result.is_ok() {
            change.completed(!existed);
        }
        task_result
    }

    pub async fn delete_task_run_conversation_snapshot(&self, run_id: &str) -> Result<u64> {
        let frozen_change = self.connection.work_signal("maintenance.frozen").changing();
        let maintenance_changes = [
            self.connection
                .work_signal("maintenance.portable")
                .changing(),
            self.connection.work_signal("maintenance.html").changing(),
        ];
        let maintenance_result = async {
            retry_snapshot_write(|| async {
                let tx = self.connection.begin().await?;
                let old_root = pioneer_entity::task_run_conversation_snapshot::Entity::find_by_id(
                    run_id.to_owned(),
                )
                .select_only()
                .column(pioneer_entity::task_run_conversation_snapshot::Column::FrozenManifestId)
                .into_tuple::<Option<String>>()
                .one(&tx)
                .await?
                .flatten();

                let deleted = task_run_conversation_snapshot::delete_by_run(&tx, run_id).await?;
                if deleted > 0 {
                    task_child_producers::run(&tx, run_id).await?;
                }
                tx.commit().await?;
                Ok((deleted, frozen_lifetime::changed_root_keys(old_root, None)))
            })
            .await
        }
        .await;
        let maintenance_changed = maintenance_result
            .as_ref()
            .is_ok_and(|(changed, _)| *changed > 0);
        if let Ok((_, keys)) = &maintenance_result {
            frozen_lifetime::complete_keys(frozen_change, keys, maintenance_changed);
        }
        if maintenance_result.is_ok() {
            for change in maintenance_changes {
                change.completed(maintenance_changed);
            }
        }
        maintenance_result.map(|(deleted, _)| deleted)
    }
}

#[cfg(test)]
#[path = "retained_snapshots_tests.rs"]
mod tests;
