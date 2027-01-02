//! Typed API for the transactional PostgreSQL queue. SeaORM's entity
//! operations cannot invoke trigger-coupled lease and CAS routines. All
//! calls are constant, parameterized statements on the scoped database.
//! Use explicit writers for functions that mutate even though they return rows.
use crate::CrudStore;
use anyhow::{Context, Result};
use sea_orm::{ConnectionTrait, DbBackend, Statement, TransactionTrait, Value};
use serde::{Deserialize, de::DeserializeOwned};

// SeaORM cannot compose the installed lease routine with additional source
// projections under one statement snapshot. Only static SQL is spliced in.
// The claim and service origin remain bound parameters.
static LIVE_SOURCE: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    include_str!("push_live_source.sql").replace(
        "/* composer source */",
        pioneer_crud_tasks::composer_push::ANSWER_SOURCE,
    )
});

pub struct Subject<'a> {
    pub gateway: &'a str,
    pub principal: &'a str,
    pub device: &'a str,
    pub session: &'a str,
}
pub enum Change<'a> {
    Status,
    Bind(&'a str, i64, &'a str),
    Unbind(&'a str, i64),
}
#[derive(Deserialize)]
pub struct Binding {
    pub error: Option<String>,
    #[serde(default)]
    pub revision: u64,
    pub subscription: Option<String>,
    pub secret: Option<String>,
}
#[derive(Deserialize)]
pub struct Claim {
    pub subscription_id: String,
    pub expires_at: i64,
    pub attempts: i64,
    pub claim: String,
    #[serde(flatten)]
    pub kind: Work,
}
#[derive(Deserialize)]
#[serde(untagged)]
pub enum Work {
    Revoke {
        origin: String,
        secret_ref: String,
    },
    Deliver {
        event_id: String,
        workspace_id: String,
        principal_id: String,
        run_id: Option<String>,
        task_id: Option<String>,
    },
}
#[derive(Deserialize, PartialEq)]
pub struct LiveSource {
    pub secret_ref: String,
    pub principal_kind: String,
    pub role_key: Option<String>,
    pub session: String,
    pub label: Option<String>,
    pub source: serde_json::Value,
    pub details: serde_json::Value,
}

#[derive(Deserialize, PartialEq)]
pub struct Permit {
    pub principal_kind: String,
    pub secret_ref: String,
    pub role_key: Option<String>,
    pub task_sequence: i64,
    pub summary: Option<String>,
    pub failed: bool,
}

async fn call<T: DeserializeOwned, C: ConnectionTrait>(
    db: &C,
    sql: &'static str,
    args: Vec<Value>,
) -> Result<T> {
    let row = db
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            sql,
            args,
        ))
        .await?
        .context("push transition returned no result")?;
    let value: Option<serde_json::Value> = row.try_get("", "result")?;
    Ok(serde_json::from_value(value.unwrap_or_default())?)
}

impl CrudStore {
    async fn push_write<T: DeserializeOwned>(
        &self,
        sql: &'static str,
        args: Vec<Value>,
    ) -> Result<T> {
        let tx = self.connection.begin().await?;
        let result = call(&tx, sql, args).await?;
        tx.commit().await?;
        Ok(result)
    }
    pub async fn push_transition(
        &self,
        who: Subject<'_>,
        origin: Option<&str>,
        change: Change<'_>,
    ) -> Result<Binding> {
        let (op, sub, rev, key) = match change {
            Change::Status => ("status", None, 0, None),
            Change::Bind(sub, rev, key) => ("bind", Some(sub), rev, Some(key)),
            Change::Unbind(sub, rev) => ("unbind", Some(sub), rev, None),
        };
        let signal = self.connection.work_signal("tasks.push").changing();
        let result: Binding = self
            .push_write(
                "SELECT push_transition($1,$2,$3,$4,$5,$6,$7,$8,$9) AS result",
                vec![
                    who.gateway.into(),
                    who.principal.into(),
                    who.device.into(),
                    who.session.into(),
                    origin.map(str::to_owned).into(),
                    op.into(),
                    sub.map(str::to_owned).into(),
                    rev.into(),
                    key.map(str::to_owned).into(),
                ],
            )
            .await?;
        signal.completed(result.error.is_none());
        Ok(result)
    }
    pub async fn push_forget(&self, key: &str) -> Result<()> {
        let change = self.connection.work_signal("tasks.push").changing();
        let _: bool = self
            .push_write(
                "SELECT to_jsonb(true) AS result FROM push_forget($1)",
                vec![key.into()],
            )
            .await?;
        change.completed(true);
        Ok(())
    }
    pub async fn push_referenced(&self, key: &str) -> Result<bool> {
        call(
            &self.connection,
            "SELECT to_jsonb(push_referenced($1)) AS result",
            vec![key.into()],
        )
        .await
    }
    pub async fn push_page(&self, origin: Option<&str>, now: i64) -> Result<()> {
        let _: bool = self
            .push_write(
                "SELECT to_jsonb(true) AS result FROM push_page($1,$2), push_dismiss_page($2)",
                vec![origin.map(str::to_owned).into(), now.into()],
            )
            .await?;
        Ok(())
    }
    pub async fn push_claim(&self, now: i64, prefer_delete: bool) -> Result<Option<Claim>> {
        self.push_write(
            "SELECT push_claim($1,$2,$3) AS result",
            vec![
                now.into(),
                uuid::Uuid::new_v4().to_string().into(),
                prefer_delete.into(),
            ],
        )
        .await
    }
    /// Reconstruct the title at publication from the existing Task stream.
    /// A rename between attempts must not change an already submitted message.
    pub async fn push_task_title(&self, task_id: &str, sequence: i64) -> Result<Option<String>> {
        use pioneer_entity::task_event::{Column, Entity};
        use pioneer_protocol::{TaskEventPayload, constants::events};
        use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder};
        let Some(mut row) = Entity::find()
            .filter(Column::TaskId.eq(task_id))
            .filter(Column::Sequence.lte(sequence))
            .filter(Column::EventType.is_in([events::TASK_CREATED, events::TASK_UPDATED]))
            .order_by_desc(Column::Sequence)
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        Ok(
            match pioneer_crud_tasks::event_reads::decode_event(&mut row)? {
                TaskEventPayload::TaskCreated { task }
                | TaskEventPayload::TaskUpdated { task, .. }
                    if task.id == task_id =>
                {
                    Some(task.title)
                }
                _ => None,
            },
        )
    }
    pub async fn push_live_source(&self, claim: &str, origin: &str) -> Result<Option<LiveSource>> {
        call(
            &self.connection,
            LIVE_SOURCE.as_str(),
            vec![claim.into(), origin.into()],
        )
        .await
    }

    pub async fn push_user_review(&self, task: &str, run: &str) -> Result<bool> {
        use pioneer_protocol::{TaskAgentReviewMode, TaskAgentReviewPolicy};
        let policy = pioneer_crud_tasks::task_agent_spec::find_delivery_review_policy(
            &self.connection,
            task,
            run,
        )
        .await?
        .filter(|s| s.task_id == task)
        .and_then(|s| s.review_policy_json)
        .map(|s| serde_json::from_str::<TaskAgentReviewPolicy>(&s))
        .transpose()?;
        Ok(policy.is_some_and(|p| p.mode == TaskAgentReviewMode::UserApproval))
    }

    pub async fn push_permit(&self, claim: &str, origin: &str) -> Result<Option<Permit>> {
        call(
            &self.connection,
            "SELECT push_permit($1,$2) AS result",
            vec![claim.into(), origin.into()],
        )
        .await
    }
    pub async fn push_finish(
        &self,
        claim: &str,
        now: i64,
        due: i64,
        outcome: &str,
    ) -> Result<bool> {
        self.push_write(
            "SELECT to_jsonb(push_finish($1,$2,$3,$4)) AS result",
            vec![claim.into(), now.into(), due.into(), outcome.into()],
        )
        .await
    }
    pub async fn push_deadline(&self, origin: Option<&str>) -> Result<Option<i64>> {
        call(
            &self.connection,
            "SELECT to_jsonb(least(push_deadline($1),
              (SELECT ceil(extract(epoch FROM min(updated_at)))::bigint+2 FROM push_delivery
               WHERE failure_class='dismiss_pending'))) AS result",
            vec![origin.map(str::to_owned).into()],
        )
        .await
    }
}

#[derive(Deserialize, PartialEq)]
pub struct PushTarget {
    pub workspace: String,
    pub source: serde_json::Value,
    pub details: serde_json::Value,
}

impl CrudStore {
    // The installed trigger predicate and the binding must see a single
    // snapshot. The caller supplies neither principal nor device in the RPC.
    pub async fn reconcile_push(
        &self,
        who: Subject<'_>,
        origin: &str,
        subscription: &str,
        event_ids: &[String],
    ) -> Result<Vec<String>> {
        anyhow::ensure!(
            (1..=pioneer_protocol::push::MAX_DISMISS_EVENTS).contains(&event_ids.len())
        );
        call(
            &self.connection,
            include_str!("push_reconcile.sql"),
            vec![
                who.gateway.into(),
                who.principal.into(),
                who.device.into(),
                who.session.into(),
                origin.into(),
                subscription.into(),
                serde_json::to_value(event_ids)?.into(),
            ],
        )
        .await
    }

    // The queue has no generated entity. Its composite binding fence, recursive
    // lineage and per-source predicates must see one read snapshot.
    pub async fn push_target(
        &self,
        who: Subject<'_>,
        origin: &str,
        subscription: &str,
        event: &str,
    ) -> Result<Option<PushTarget>> {
        static SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
            include_str!("push_target.sql").replace(
                "/* composer source */",
                pioneer_crud_tasks::composer_push::ANSWER_SOURCE,
            )
        });
        call(
            &self.connection,
            SQL.as_str(),
            vec![
                who.gateway.into(),
                who.principal.into(),
                who.device.into(),
                who.session.into(),
                origin.into(),
                subscription.into(),
                event.into(),
            ],
        )
        .await
    }
}
