//! A catalog grant is bound to the authenticated pairing, never a machine name.
use anyhow::Result;
use pioneer_entity::{link_workspace_access as access, workspace};
use pioneer_protocol::gateway_links::{Grant, Space};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, RelationTrait,
    Set, sea_query::OnConflict,
};

pub async fn spaces(db: &impl ConnectionTrait) -> Result<Vec<Space>> {
    Ok(workspace::Entity::find()
        .filter(workspace::Column::IsActive.eq(true))
        .order_by_asc(workspace::Column::CreatedAt)
        .order_by_asc(workspace::Column::Id)
        .all(db)
        .await?
        .into_iter()
        .map(|s| Space {
            id: s.id,
            name: s.name,
        })
        .collect())
}

/// One indexed lookup for all links, including an active-workspace check.
pub async fn consuming_pairs(
    db: &impl ConnectionTrait,
    local: &str,
) -> Result<std::collections::HashSet<String>> {
    use access::Column as C;
    Ok(access::Entity::find()
        .select_only()
        .column(C::Pairing)
        .distinct()
        .join(
            sea_orm::JoinType::InnerJoin,
            access::Relation::Workspace.def(),
        )
        .filter(workspace::Column::IsActive.eq(true))
        .filter(C::WorkspaceId.eq(local))
        .filter(C::Remote.ne(""))
        .into_tuple::<String>()
        .all(db)
        .await?
        .into_iter()
        .collect())
}

pub async fn list(
    db: &impl ConnectionTrait,
    pairing: &str,
    local: Option<&str>,
) -> Result<Vec<Grant>> {
    use access::Column as C;
    let mut query = access::Entity::find().filter(C::Pairing.eq(pairing));
    if let Some(id) = local {
        query = query.filter(C::WorkspaceId.eq(id));
    }
    Ok(query
        .find_also_related(workspace::Entity)
        .filter(workspace::Column::IsActive.eq(true))
        .order_by_asc(C::Remote)
        .order_by_asc(C::WorkspaceId)
        .all(db)
        .await?
        .into_iter()
        .map(|(g, _)| Grant {
            workspace: g.workspace_id,
            remote: (!g.remote.is_empty()).then_some(g.remote),
            id: g.grant_id,
        })
        .collect())
}

// Each edit is a single conditional write. A stale client cannot remove a
// replacement grant, or overwrite a concurrent change to another checkbox.
pub async fn change(
    db: &impl ConnectionTrait,
    pairing: &str,
    workspace: &str,
    remote: Option<&str>,
    expected: Option<&str>,
    new_id: &str,
) -> Result<bool> {
    use access::Column as C;
    let remote = remote.unwrap_or_default();
    if let Some(id) = expected {
        return Ok(access::Entity::delete_many()
            .filter(C::Pairing.eq(pairing))
            .filter(C::Remote.eq(remote))
            .filter(C::WorkspaceId.eq(workspace))
            .filter(C::GrantId.eq(id))
            .exec(db)
            .await?
            .rows_affected
            == 1);
    }
    // Deletion is protected by the FK. Inactive spaces are excluded on every read.
    if !crate::workspace::find(db, workspace)
        .await?
        .is_some_and(|w| w.is_active)
    {
        return Ok(false);
    }
    Ok(access::Entity::insert(access::ActiveModel {
        pairing: Set(pairing.into()),
        workspace_id: Set(workspace.into()),
        remote: Set(remote.into()),
        grant_id: Set(new_id.into()),
    })
    .on_conflict(OnConflict::new().do_nothing().to_owned())
    .exec_without_returning(db)
    .await?
        == 1)
}

pub async fn forget(db: &impl ConnectionTrait, pairing: &str) -> Result<()> {
    access::Entity::delete_many()
        .filter(access::Column::Pairing.eq(pairing))
        .exec(db)
        .await?;
    Ok(())
}
