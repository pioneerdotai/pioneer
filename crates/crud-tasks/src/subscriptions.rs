use anyhow::{Context, Result};
use pioneer_entity::{task_dependency, task_event, task_result_candidate, task_run};
use pioneer_protocol::{
    TaskEventPayload, TaskSubscriptionEvent as Event, TaskSubscriptionSource, TaskTrigger,
    constants::events,
};
use sea_orm::{ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect};

const KIND: &str = "task_events";
pub const TASK_SUBSCRIPTION_PAGE_SIZE: u64 = 32;

pub async fn close(db: &impl ConnectionTrait, subscriber: &str) -> Result<()> {
    task_dependency::Entity::delete_many()
        .filter(task_dependency::Column::TaskId.eq(subscriber))
        .filter(task_dependency::Column::Kind.eq(KIND))
        .exec(db)
        .await?;
    Ok(())
}

pub async fn project(db: &impl ConnectionTrait, trigger: &TaskTrigger) -> Result<()> {
    if trigger.status == pioneer_protocol::TaskTriggerStatus::Cancelled {
        return close(db, &trigger.task_id).await;
    }
    let source_ids = trigger
        .spec
        .subscription()
        .map_or(&[][..], |policy| policy.depends_on_task_ids.as_slice());
    let existing = task_dependency::Entity::find()
        .filter(task_dependency::Column::TaskId.eq(&trigger.task_id))
        .filter(task_dependency::Column::Kind.eq(KIND))
        .all(db)
        .await?;
    if source_ids.is_empty() && existing.is_empty() {
        return Ok(());
    }
    if source_ids
        .iter()
        .any(|source| !existing.iter().any(|row| &row.depends_on_task_id == source))
    {
        // Serialize graph additions so two concurrent edits cannot each
        // approve one half of a cycle from separate reader snapshots.
        crate::event_log::lock_task(db, "task-subscription-graph").await?;
        validate_acyclic(db, &trigger.task_id, source_ids).await?;
    }
    let removed = existing
        .iter()
        .filter(|row| !source_ids.contains(&row.depends_on_task_id))
        .map(|row| row.id.as_str())
        .collect::<Vec<_>>();
    if !removed.is_empty() {
        task_dependency::Entity::delete_many()
            .filter(task_dependency::Column::Id.is_in(removed))
            .exec(db)
            .await?;
    }
    for source in source_ids {
        if !existing.iter().any(|row| &row.depends_on_task_id == source) {
            crate::task_dependency::upsert_dependency(
                db,
                &pioneer_protocol::TaskDependency {
                    id: pioneer_protocol::stable_derived_id(
                        "subscription_",
                        &[&trigger.id, source],
                    ),
                    task_id: trigger.task_id.clone(),
                    depends_on_task_id: source.clone(),
                    kind: KIND.to_owned(),
                    condition: None,
                    created_at: trigger.updated_at,
                },
            )
            .await?;
        }
    }
    Ok(())
}

async fn validate_acyclic(
    db: &impl ConnectionTrait,
    subscriber: &str,
    source_ids: &[String],
) -> Result<()> {
    const EDGE_LIMIT: usize = 4096;
    let mut pending = std::collections::VecDeque::from(source_ids.to_vec());
    let mut visited = std::collections::HashSet::new();
    let mut remaining = EDGE_LIMIT;
    while !pending.is_empty() {
        let frontier = (0..TASK_SUBSCRIPTION_PAGE_SIZE)
            .filter_map(|_| pending.pop_front())
            .filter(|id| visited.insert(id.clone()))
            .collect::<Vec<_>>();
        anyhow::ensure!(
            !frontier.iter().any(|id| id == subscriber),
            "task subscriptions cannot form a cycle"
        );
        if frontier.is_empty() {
            continue;
        }
        let edges = task_dependency::Entity::find()
            .select_only()
            .column(task_dependency::Column::DependsOnTaskId)
            .filter(task_dependency::Column::Kind.eq(KIND))
            .filter(task_dependency::Column::TaskId.is_in(frontier))
            .limit((remaining + 1) as u64)
            .into_tuple::<String>()
            .all(db)
            .await?;
        anyhow::ensure!(
            edges.len() <= remaining,
            "task subscription graph exceeds validation budget"
        );
        remaining -= edges.len();
        pending.extend(edges);
    }
    Ok(())
}

pub async fn subscriber_frontier(
    db: &impl ConnectionTrait,
    source: &str,
) -> Result<Option<String>> {
    Ok(task_dependency::Entity::find()
        .select_only()
        .column(task_dependency::Column::TaskId)
        .filter(task_dependency::Column::DependsOnTaskId.eq(source))
        .filter(task_dependency::Column::Kind.eq(KIND))
        .order_by_desc(task_dependency::Column::TaskId)
        .into_tuple::<String>()
        .one(db)
        .await?)
}

pub async fn subscribers(
    db: &impl ConnectionTrait,
    source: &str,
    after: &str,
    through: &str,
) -> Result<Vec<String>> {
    Ok(task_dependency::Entity::find()
        .select_only()
        .column(task_dependency::Column::TaskId)
        .filter(task_dependency::Column::DependsOnTaskId.eq(source))
        .filter(task_dependency::Column::Kind.eq(KIND))
        .filter(task_dependency::Column::TaskId.gt(after))
        .filter(task_dependency::Column::TaskId.lte(through))
        .order_by_asc(task_dependency::Column::TaskId)
        .limit(TASK_SUBSCRIPTION_PAGE_SIZE)
        .into_tuple::<String>()
        .all(db)
        .await?)
}

pub fn source(event_id: &str, payload: &TaskEventPayload) -> Option<TaskSubscriptionSource> {
    let (event, candidate_id) = match payload {
        TaskEventPayload::TaskRunEnteredReview { candidate_id, .. } => {
            (Event::ReviewRequired, Some(candidate_id.clone()))
        }
        TaskEventPayload::RunCompleted { .. } => (Event::RunSucceeded, None),
        TaskEventPayload::RunFailed { .. } => (Event::RunFailed, None),
        TaskEventPayload::RunBlocked { error, .. }
            if !error.as_ref().is_some_and(|error| {
                error.is_revision_retry_pending()
                    || error.code == pioneer_protocol::TASK_REVISION_RETRY_REQUIRED
            }) =>
        {
            (Event::RunBlocked, None)
        }
        TaskEventPayload::RunCancelled { .. } => (Event::RunCancelled, None),
        _ => return None,
    };
    Some(TaskSubscriptionSource {
        task_id: payload.task_id().to_owned(),
        run_id: payload.run_id()?.to_owned(),
        candidate_id,
        event,
        event_id: event_id.to_owned(),
    })
}

pub(crate) async fn can_start(
    db: &impl ConnectionTrait,
    run: task_run::Model,
    authority: &crate::scheduler_writes::TaskSubscriptionRunAuthority<'_>,
) -> Result<bool> {
    let source = authority.source;
    let Some(subscriber) = crate::task::find_task_by_id(db, &run.task_id).await? else {
        return Ok(false);
    };
    if crate::status::task_status_from_db(&subscriber.status)
        .is_none_or(|status| status.is_terminal())
    {
        return Ok(false);
    }
    let run = crate::task_run::task_run_from_db_model(run)?;
    if run
        .trigger_input
        .as_ref()
        .and_then(|input| input.task_event.as_ref())
        != Some(source)
    {
        return Ok(false);
    }
    // Both resources still have to resolve inside the admission capsule, even
    // when the outside proof was obtained before a scope projection changed.
    for task_id in [&run.task_id, &source.task_id] {
        let scope = pioneer_crud_access::authorization_scope::resolve_task_authorization_scope(
            db,
            task_id,
            Some(authority.workspace_id),
            Some(authority.root_thread_id),
        )
        .await?;
        if scope.is_none_or(|scope| !scope.workspace_is_active) {
            return Ok(false);
        }
    }
    is_current(db, source).await
}

/// Keep the reason stable: it distinguishes a retired reservation from a
/// user cancellation or a run that did process the notification.
pub const SUBSCRIPTION_REMOVED_BEFORE_START: &str = "task subscription was removed before start";

pub(crate) async fn latest_subscription_run(
    db: &impl ConnectionTrait,
    subscriber: &str,
    source: &TaskSubscriptionSource,
) -> Result<Option<task_run::Model>> {
    use pioneer_entity::task_occurrence_contract::{Column as Field, Entity as Occurrences};
    let run_id = Occurrences::find()
        .select_only()
        .column(Field::RunId)
        .filter(Field::TaskId.eq(subscriber))
        .filter(Field::OccurrenceKey.eq(source.occurrence_key()))
        .order_by_desc(Field::ExecutionGeneration)
        .into_tuple::<String>()
        .one(db)
        .await?;
    match run_id {
        Some(id) => Ok(Some(
            crate::task_run::find_run_by_id(db, &id)
                .await?
                .context("subscription occurrence has no run")?,
        )),
        None => Ok(None),
    }
}

pub(crate) fn is_retired_subscription_reservation(run: &task_run::Model) -> Result<bool> {
    if run.status != "cancelled" || run.started_at.is_some() {
        return Ok(false);
    }
    let error = crate::values::optional_typed_json_from_db::<pioneer_protocol::TaskError>(
        run.error_json.clone(),
    )?;
    Ok(error.is_some_and(|error| {
        error.code == "task_run_cancelled"
            && matches!(
                error.message.as_str(),
                SUBSCRIPTION_REMOVED_BEFORE_START | "task subscription is no longer eligible"
            )
    }))
}

pub(crate) async fn run_still_subscribed(
    db: &impl ConnectionTrait,
    run: &task_run::Model,
    source: &TaskSubscriptionSource,
) -> Result<bool> {
    let Some(trigger_id) = run.trigger_id.as_deref() else {
        return Ok(false);
    };
    let Some(trigger) = crate::task_trigger::find_trigger_by_id(db, trigger_id).await? else {
        return Ok(false);
    };
    let trigger = crate::task_trigger::task_trigger_from_db_model(trigger)?;
    Ok(trigger.task_id == run.task_id
        && trigger.spec.subscription().is_some_and(|policy| {
            policy.depends_on_task_ids.contains(&source.task_id)
                && policy.events.contains(&source.event)
        }))
}

pub async fn is_current(
    db: &impl ConnectionTrait,
    source: &TaskSubscriptionSource,
) -> Result<bool> {
    if task_run::Entity::find_by_id(&source.run_id)
        .select_only()
        .column(task_run::Column::Id)
        .filter(task_run::Column::TaskId.eq(&source.task_id))
        .filter(task_run::Column::Status.eq(status(source.event)))
        .into_tuple::<String>()
        .one(db)
        .await?
        .is_none()
    {
        return Ok(false);
    }
    if source.event != Event::ReviewRequired {
        return terminal_is_final(db, &source.run_id, source.event).await;
    }
    let Some(candidate_id) = &source.candidate_id else {
        return Ok(false);
    };
    Ok(task_result_candidate::Entity::find_by_id(candidate_id)
        .select_only()
        .column(task_result_candidate::Column::Id)
        .filter(task_result_candidate::Column::TaskId.eq(&source.task_id))
        .filter(task_result_candidate::Column::RunId.eq(&source.run_id))
        .filter(task_result_candidate::Column::Status.is_in([
            crate::status::task_result_candidate_status_to_db(
                pioneer_protocol::TaskResultCandidateStatus::PendingReview,
            ),
            crate::status::task_result_candidate_status_to_db(
                pioneer_protocol::TaskResultCandidateStatus::ExtractionFailed,
            ),
        ]))
        .into_tuple::<String>()
        .one(db)
        .await?
        .is_some())
}

async fn terminal_is_final(db: &impl ConnectionTrait, run_id: &str, event: Event) -> Result<bool> {
    match event {
        Event::RunSucceeded => Ok(!task_event::Entity::find()
            .select_only()
            .column(task_event::Column::Id)
            .filter(task_event::Column::RunId.eq(run_id))
            .filter(task_event::Column::EventType.eq(events::TASK_RUN_ENTERED_REVIEW))
            .into_tuple::<String>()
            .one(db)
            .await?
            .is_some()),
        Event::RunFailed => Ok(task_run::Entity::find()
            .select_only()
            .column(task_run::Column::Id)
            .filter(task_run::Column::RetryOfRunId.eq(run_id))
            .into_tuple::<String>()
            .one(db)
            .await?
            .is_none()),
        Event::RunBlocked => {
            let error = task_run::Entity::find_by_id(run_id)
                .select_only()
                .column(task_run::Column::ErrorJson)
                .filter(task_run::Column::Status.eq(status(Event::RunBlocked)))
                .into_tuple::<Option<String>>()
                .one(db)
                .await?;
            let Some(error) = error else { return Ok(false) };
            let error =
                crate::values::optional_typed_json_from_db::<pioneer_protocol::TaskError>(error)?;
            Ok(error.is_none_or(|error| {
                !error.is_revision_retry_pending()
                    && error.code != pioneer_protocol::TASK_REVISION_RETRY_REQUIRED
            }))
        }
        Event::RunCancelled => Ok(true),
        Event::ReviewRequired => unreachable!("a candidate is not a terminal run"),
    }
}

fn status(event: Event) -> &'static str {
    match event {
        Event::ReviewRequired => "waiting_review",
        Event::RunSucceeded => "succeeded",
        Event::RunFailed => "failed",
        Event::RunBlocked => "blocked",
        Event::RunCancelled => "cancelled",
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub enum TaskSubscriptionCatchUpCursor {
    Reviews { after: i64, through: i64 },
    Terminal { through: i64 },
}

pub async fn catch_up(
    db: &impl ConnectionTrait,
    task_id: &str,
    selected: &[Event],
    cursor: Option<TaskSubscriptionCatchUpCursor>,
) -> Result<(
    Vec<TaskSubscriptionSource>,
    Option<TaskSubscriptionCatchUpCursor>,
)> {
    use TaskSubscriptionCatchUpCursor as Cursor;
    let cursor = if let Some(cursor) = cursor {
        cursor
    } else {
        let through = task_run::Entity::find()
            .select_only()
            .column(task_run::Column::RunNumber)
            .filter(task_run::Column::TaskId.eq(task_id))
            .order_by_desc(task_run::Column::RunNumber)
            .into_tuple::<i64>()
            .one(db)
            .await?;
        let Some(through) = through else {
            return Ok((Vec::new(), None));
        };
        if selected.contains(&Event::ReviewRequired) {
            Cursor::Reviews { after: 0, through }
        } else {
            Cursor::Terminal { through }
        }
    };
    let (after, through) = match cursor {
        Cursor::Reviews { after, through } => (after, through),
        Cursor::Terminal { through } => {
            return terminal_catch_up_page(db, task_id, selected, through).await;
        }
    };
    let runs = task_run::Entity::find()
        .select_only()
        .columns([task_run::Column::Id, task_run::Column::RunNumber])
        .filter(task_run::Column::TaskId.eq(task_id))
        .filter(task_run::Column::Status.eq("waiting_review"))
        .filter(task_run::Column::RunNumber.gt(after))
        .filter(task_run::Column::RunNumber.lte(through))
        .order_by_asc(task_run::Column::RunNumber)
        .limit(TASK_SUBSCRIPTION_PAGE_SIZE)
        .into_tuple::<(String, i64)>()
        .all(db)
        .await?;
    let last = runs.last().map(|(_, number)| *number);
    let next = if runs.len() == TASK_SUBSCRIPTION_PAGE_SIZE as usize
        && let Some(after) = last.filter(|last| *last < through)
    {
        Some(Cursor::Reviews { after, through })
    } else if selected.iter().any(|event| *event != Event::ReviewRequired) {
        Some(Cursor::Terminal { through })
    } else {
        None
    };
    let mut sources = Vec::new();
    for (run_id, _) in runs {
        if let Some(source) = read_source_event(db, task_id, &run_id, Event::ReviewRequired).await?
        {
            sources.push(source);
        }
    }
    Ok((sources, next))
}

async fn read_source_event(
    db: &impl ConnectionTrait,
    task_id: &str,
    run_id: &str,
    event: Event,
) -> Result<Option<TaskSubscriptionSource>> {
    let event_type = match event {
        Event::ReviewRequired => events::TASK_RUN_ENTERED_REVIEW,
        Event::RunSucceeded => events::TASK_RUN_COMPLETED,
        Event::RunFailed => events::TASK_RUN_FAILED,
        Event::RunBlocked => events::TASK_RUN_BLOCKED,
        Event::RunCancelled => events::TASK_RUN_CANCELLED,
    };
    let row = task_event::Entity::find()
        .filter(task_event::Column::TaskId.eq(task_id))
        .filter(task_event::Column::RunId.eq(run_id))
        .filter(task_event::Column::EventType.eq(event_type))
        .order_by_desc(task_event::Column::Sequence)
        .one(db)
        .await?;
    let Some(mut row) = row else { return Ok(None) };
    let payload =
        crate::event_reads::decode_event(&mut row).context("invalid task subscription event")?;
    let source = source(&row.id, &payload);
    if source.is_none() && event == Event::RunBlocked {
        return legacy_revision_settlement(db, task_id, run_id).await;
    }
    Ok(source)
}

// Before the typed settlement event, the same writer recorded its blocker
// in TaskRecovered. Preserve catch-up for those saved runs. When the typed
// fact exists it always wins, so live delivery and catch-up share its ID.
async fn legacy_revision_settlement(
    db: &impl ConnectionTrait,
    task_id: &str,
    run_id: &str,
) -> Result<Option<TaskSubscriptionSource>> {
    let Some(run) = crate::task_run::find_run_by_id(db, run_id).await? else {
        return Ok(None);
    };
    let Some(blocker) = crate::task_run::task_run_from_db_model(run)?
        .error
        .and_then(|error| pioneer_protocol::TaskRevisionRetryBlocker::from_code(&error.code))
    else {
        return Ok(None);
    };
    let Some(mut row) = task_event::Entity::find()
        .filter(task_event::Column::TaskId.eq(task_id))
        .filter(task_event::Column::RunId.eq(run_id))
        .filter(task_event::Column::EventType.eq(events::TASK_RECOVERED))
        .order_by_desc(task_event::Column::Sequence)
        .one(db)
        .await?
    else {
        return Ok(None);
    };
    let payload = crate::event_reads::decode_event(&mut row)
        .context("invalid task revision settlement event")?;
    let TaskEventPayload::TaskRecovered { message, .. } = payload else {
        return Ok(None);
    };
    if message != blocker.message() {
        return Ok(None);
    }
    Ok(Some(TaskSubscriptionSource {
        task_id: task_id.to_owned(),
        run_id: run_id.to_owned(),
        candidate_id: None,
        event: Event::RunBlocked,
        event_id: row.id,
    }))
}

/// A late subscriber gets at most one selected terminal run. Seek a bounded
/// page for each status using the task/status/number index, then check only a
/// bounded merged prefix for retries or reviewed successes. A page of skipped
/// attempts yields a durable continuation, so long history cannot monopolize
/// one fanout ticket.
async fn terminal_catch_up_page(
    db: &impl ConnectionTrait,
    task_id: &str,
    selected: &[Event],
    through: i64,
) -> Result<(
    Vec<TaskSubscriptionSource>,
    Option<TaskSubscriptionCatchUpCursor>,
)> {
    let mut runs = Vec::new();
    for event in selected
        .iter()
        .copied()
        .filter(|event| *event != Event::ReviewRequired)
    {
        let page = task_run::Entity::find()
            .select_only()
            .columns([task_run::Column::Id, task_run::Column::RunNumber])
            .filter(task_run::Column::TaskId.eq(task_id))
            .filter(task_run::Column::Status.eq(status(event)))
            .filter(task_run::Column::RunNumber.lte(through))
            .order_by_desc(task_run::Column::RunNumber)
            .limit(TASK_SUBSCRIPTION_PAGE_SIZE + 1)
            .into_tuple::<(String, i64)>()
            .all(db)
            .await?;
        runs.extend(page.into_iter().map(|(id, number)| (id, number, event)));
    }
    runs.sort_unstable_by_key(|(_, number, _)| std::cmp::Reverse(*number));
    let more = runs.len() > TASK_SUBSCRIPTION_PAGE_SIZE as usize;
    runs.truncate(TASK_SUBSCRIPTION_PAGE_SIZE as usize);
    let next = more.then(|| TaskSubscriptionCatchUpCursor::Terminal {
        through: runs.last().expect("full terminal search page").1 - 1,
    });
    for (id, _, event) in runs {
        if terminal_is_final(db, &id, event).await?
            && let Some(source) = read_source_event(db, task_id, &id, event).await?
        {
            return Ok((vec![source], None));
        }
    }
    Ok((Vec::new(), next))
}

#[cfg(test)]
mod tests {
    use migration::{Migrator, MigratorTrait, SchemaManager};

    #[tokio::test]
    async fn subscription_occurrence_lookup_index_upgrades_and_rolls_back() {
        pioneer_postgres_test::with_empty_database(async |fixture| {
            let db = fixture.connection();
            let manager = SchemaManager::new(db);
            let previous = u32::try_from(
                Migrator::migrations()
                    .iter()
                    .position(|migration| {
                        migration.name() == "m20261201_000017_task_subscription_occurrence_lookup"
                    })
                    .expect("subscription occurrence lookup migration is registered"),
            )?;
            let table = "task_occurrence_contract";
            let index = "idx_task_occurrence_key_generation";
            Migrator::up(db, Some(previous)).await?;
            assert!(!manager.has_index(table, index).await?);
            Migrator::up(db, Some(1)).await?;
            assert!(manager.has_index(table, index).await?);
            Migrator::down(db, Some(1)).await?;
            assert!(!manager.has_index(table, index).await?);
            Migrator::up(db, Some(1)).await?;
            assert!(manager.has_index(table, index).await?);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn subscription_fences_upgrade_and_rollback_on_existing_schema() {
        pioneer_postgres_test::with_empty_database(async |fixture| {
            let db = fixture.connection();
            let manager = SchemaManager::new(db);
            let previous = u32::try_from(
                Migrator::migrations()
                    .iter()
                    .position(|migration| {
                        migration.name() == "m20261201_000016_task_subscription_fences"
                    })
                    .expect("subscription fences migration is registered"),
            )?;
            let columns = [
                ("task_event_fanout_pending", "subscription_progress"),
                ("authorization_policy_state", "task_read_revision"),
            ];
            Migrator::up(db, Some(previous)).await?;
            for (table, column) in columns {
                assert!(!manager.has_column(table, column).await?);
            }
            Migrator::up(db, Some(1)).await?;
            for (table, column) in columns {
                assert!(manager.has_column(table, column).await?);
            }
            assert!(
                manager
                    .has_index("task_event", "idx_task_event_run_kind_sequence")
                    .await?
            );
            Migrator::down(db, Some(1)).await?;
            for (table, column) in columns {
                assert!(!manager.has_column(table, column).await?);
            }
            assert!(
                !manager
                    .has_index("task_event", "idx_task_event_run_kind_sequence")
                    .await?
            );
            Migrator::up(db, Some(1)).await?;
            for (table, column) in columns {
                assert!(manager.has_column(table, column).await?);
            }
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn subscription_indexes_upgrade_and_reapply_on_existing_schema() {
        pioneer_postgres_test::with_empty_database(async |fixture| {
            let db = fixture.connection();
            let manager = SchemaManager::new(db);
            let previous = u32::try_from(
                Migrator::migrations()
                    .iter()
                    .position(|migration| {
                        migration.name() == "m20261201_000015_task_subscription_indexes"
                    })
                    .expect("subscription indexes migration is registered"),
            )?;
            let indexes = [
                ("task_dependency", "idx_task_dependency_source_kind_task"),
                ("task_run", "idx_task_run_task_status_number"),
            ];
            Migrator::up(db, Some(previous)).await?;
            for (table, index) in indexes {
                assert!(!manager.has_index(table, index).await?);
            }
            Migrator::up(db, Some(1)).await?;
            for (table, index) in indexes {
                assert!(manager.has_index(table, index).await?);
            }
            Migrator::down(db, Some(1)).await?;
            for (table, index) in indexes {
                assert!(!manager.has_index(table, index).await?);
            }
            Migrator::up(db, Some(1)).await?;
            for (table, index) in indexes {
                assert!(manager.has_index(table, index).await?);
            }
            Ok(())
        })
        .await
        .unwrap();
    }
}
