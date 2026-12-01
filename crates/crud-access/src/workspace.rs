use anyhow::{Context, Result};
use pioneer_entity::workspace;
use sea_orm::entity::prelude::DateTimeWithTimeZone;
use sea_orm::sea_query::{Alias, Expr, OnConflict, Query};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, FromQueryResult, PaginatorTrait,
    QueryFilter, QueryOrder, QuerySelect, Set,
};

pub const DEFAULT_WORKSPACE_ID: &str = "000000000000000000000";
pub const DEFAULT_WORKSPACE_NAME: &str = "Default Workspace";

pub async fn find<C: ConnectionTrait>(db: &C, id: &str) -> Result<Option<workspace::Model>> {
    workspace::Entity::find_by_id(id)
        .one(db)
        .await
        .context("read workspace")
}

#[derive(FromQueryResult)]
pub struct WorkspaceWithRecentWindow {
    #[sea_orm(nested)]
    pub model: workspace::Model,
    pub recent_window_hours: Option<i32>,
}

fn with_recent_window(
    query: sea_orm::Select<workspace::Entity>,
) -> sea_orm::Select<workspace::Entity> {
    // The preference column is not part of the generated Entity yet.
    query.column_as(
        Expr::col((workspace::Entity, Alias::new("recent_window_hours"))),
        "recent_window_hours",
    )
}

pub async fn find_with_recent_window<C: ConnectionTrait>(
    db: &C,
    id: &str,
) -> Result<Option<WorkspaceWithRecentWindow>> {
    with_recent_window(workspace::Entity::find_by_id(id))
        .into_model::<WorkspaceWithRecentWindow>()
        .one(db)
        .await
        .context("read workspace with recent window")
}

pub async fn find_active_default<C: ConnectionTrait>(
    db: &C,
) -> Result<Option<WorkspaceWithRecentWindow>> {
    with_recent_window(workspace::Entity::find())
        .filter(workspace::Column::IsActive.eq(true))
        .order_by_desc(workspace::Column::IsCurrent)
        .order_by_asc(workspace::Column::CreatedAt)
        .order_by_asc(workspace::Column::Id)
        .into_model::<WorkspaceWithRecentWindow>()
        .one(db)
        .await
        .context("read active default workspace")
}

pub async fn list<C: ConnectionTrait>(db: &C) -> Result<Vec<workspace::Model>> {
    workspace::Entity::find()
        .order_by_asc(workspace::Column::CreatedAt)
        .order_by_asc(workspace::Column::Id)
        .all(db)
        .await
        .context("list workspaces")
}

/// Serialize changes that choose the current workspace across connections.
/// SeaORM's row locks cannot protect the empty set or the gap after clearing
/// the previous selection. PostgreSQL releases this local lock at commit.
pub async fn lock_current_selection<C: ConnectionTrait>(transaction: &C) -> Result<()> {
    let statement = Query::select()
        .expr(Expr::cust_with_values(
            "pg_advisory_xact_lock($1)",
            [1987281851_i64],
        ))
        .to_owned();
    transaction.query_one(&statement).await?;
    Ok(())
}

pub async fn create<C: ConnectionTrait>(
    transaction: &C,
    id: &str,
    name: Option<String>,
) -> Result<(workspace::Model, bool)> {
    lock_current_selection(transaction).await?;
    if let Some(model) = find(transaction, id).await? {
        return Ok((model, false));
    }
    let name = match name {
        Some(name) => name,
        None => {
            let count = workspace::Entity::find().count(transaction).await?;
            format!("Workspace {}", count + 1)
        }
    };
    let current = workspace::Entity::find()
        .filter(workspace::Column::IsCurrent.eq(true))
        .filter(workspace::Column::IsActive.eq(true))
        .count(transaction)
        .await?
        > 0;
    let inserted = workspace::ActiveModel {
        id: Set(id.to_owned()),
        name: Set(name),
        is_active: Set(true),
        is_current: Set(!current),
        ..Default::default()
    }
    .insert(transaction)
    .await
    .context("create workspace")?;
    Ok((inserted, true))
}

pub async fn set_current<C: ConnectionTrait>(
    transaction: &C,
    model: workspace::Model,
    now: DateTimeWithTimeZone,
) -> Result<workspace::Model> {
    workspace::Entity::update_many()
        .filter(workspace::Column::IsActive.eq(true))
        .filter(workspace::Column::IsCurrent.eq(true))
        .col_expr(workspace::Column::IsCurrent, Expr::val(false))
        .col_expr(workspace::Column::UpdatedAt, Expr::val(now))
        .exec(transaction)
        .await
        .context("clear previous workspace selection")?;
    let mut active: workspace::ActiveModel = model.into();
    active.is_current = Set(true);
    active.updated_at = Set(now);
    active.update(transaction).await.context("select workspace")
}

pub async fn set_name<C: ConnectionTrait>(
    db: &C,
    model: workspace::Model,
    name: String,
    now: DateTimeWithTimeZone,
) -> Result<workspace::Model> {
    let mut active: workspace::ActiveModel = model.into();
    active.name = Set(name);
    active.updated_at = Set(now);
    active.update(db).await.context("rename workspace")
}

pub async fn insert_default<C: ConnectionTrait>(db: &C) -> Result<bool> {
    let count = workspace::Entity::insert(workspace::ActiveModel {
        id: Set(DEFAULT_WORKSPACE_ID.to_owned()),
        name: Set(DEFAULT_WORKSPACE_NAME.to_owned()),
        is_active: Set(true),
        is_current: Set(true),
        ..Default::default()
    })
    .on_conflict(OnConflict::new().do_nothing().to_owned())
    .exec_without_returning(db)
    .await
    .context("insert default workspace")?;
    Ok(count == 1)
}

/// Called inside the transaction that also establishes the default's Pioneer identity.
pub async fn ensure_default<C: ConnectionTrait>(
    transaction: &C,
) -> Result<(WorkspaceWithRecentWindow, bool)> {
    lock_current_selection(transaction).await?;
    if let Some(active) = find_active_default(transaction).await? {
        return Ok((active, false));
    }

    let inserted = insert_default(transaction).await?;
    let existing = find_with_recent_window(transaction, DEFAULT_WORKSPACE_ID)
        .await?
        .context("default workspace missing after insert")?;
    if existing.model.is_active && existing.model.is_current {
        return Ok((existing, inserted));
    }

    let mut active: workspace::ActiveModel = existing.model.into();
    active.name = Set(DEFAULT_WORKSPACE_NAME.to_owned());
    active.is_active = Set(true);
    active.is_current = Set(true);
    active
        .update(transaction)
        .await
        .context("activate default workspace")?;
    let updated = find_with_recent_window(transaction, DEFAULT_WORKSPACE_ID)
        .await?
        .context("default workspace missing after activation")?;
    Ok((updated, true))
}

pub async fn recent_window_overrides<C: ConnectionTrait>(
    db: &C,
    ids: &[String],
) -> Result<std::collections::HashMap<String, u16>> {
    let mut overrides = std::collections::HashMap::new();
    for batch in ids.chunks(128) {
        let rows = with_recent_window(
            workspace::Entity::find()
                .select_only()
                .column(workspace::Column::Id),
        )
        .filter(workspace::Column::Id.is_in(batch.iter().cloned()))
        .into_tuple::<(String, Option<i32>)>()
        .all(db)
        .await
        .context("read workspace recent window")?;
        for (id, hours) in rows {
            if let Some(hours) = hours {
                overrides.insert(id, u16::try_from(hours)?);
            }
        }
    }
    Ok(overrides)
}

pub async fn update_workspace_preferences<C: ConnectionTrait>(
    transaction: &C,
    id: &str,
    name: Option<String>,
    recent_window_hours: Option<i32>,
    now: DateTimeWithTimeZone,
) -> Result<Option<workspace::Model>> {
    // Update::col_expr only accepts generated columns. This narrow typed
    // SeaQuery update projects the new nullable setting without editing Entity.
    let mut update = Query::update();
    update
        .table(workspace::Entity)
        .value(workspace::Column::UpdatedAt, now)
        .value(Alias::new("recent_window_hours"), recent_window_hours)
        .and_where(workspace::Column::Id.eq(id))
        .and_where(workspace::Column::IsActive.eq(true));
    if let Some(name) = name {
        update.value(workspace::Column::Name, name);
    }
    if transaction
        .execute(&update)
        .await
        .context("update workspace preferences")?
        .rows_affected()
        == 0
    {
        return Ok(None);
    }
    find(transaction, id).await
}
