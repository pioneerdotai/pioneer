use anyhow::Result;
use pioneer_crud_access::identity::GatewayPrincipalRecord;
use pioneer_crud_access::membership::{NewThreadMembership, NewWorkspaceMembership};
use pioneer_entity::{thread_membership, workspace_membership};
use pioneer_protocol::{GatewayId, PrincipalId};
use sea_orm::entity::prelude::DateTimeWithTimeZone;
use sea_orm::{ConnectionTrait, DatabaseTransaction};

#[allow(clippy::too_many_arguments)]
pub async fn create_superuser<C: ConnectionTrait>(
    db: &C,
    id: &PrincipalId,
    gateway_id: &GatewayId,
    display_name: &str,
    nickname: &str,
    nickname_key: &str,
    now: DateTimeWithTimeZone,
) -> Result<GatewayPrincipalRecord> {
    let sequence = pioneer_crud_tasks::completion_inbox::current_completion_sequence(db).await?;
    pioneer_crud_access::identity::create_superuser(
        db,
        id,
        gateway_id,
        display_name,
        nickname,
        nickname_key,
        now,
        sequence,
    )
    .await
}

pub async fn insert_workspace_membership(
    db: &DatabaseTransaction,
    input: &NewWorkspaceMembership,
) -> Result<workspace_membership::Model> {
    let sequence = pioneer_crud_tasks::completion_inbox::current_completion_sequence(db).await?;
    pioneer_crud_access::membership::insert_workspace_membership(db, input, sequence).await
}

/// Install the personal conversation in the same commit as a new grant.
/// Re-granting access restores the original membership and title.
pub async fn grant_workspace_with_pioneer(
    db: &DatabaseTransaction,
    input: &NewWorkspaceMembership,
) -> Result<()> {
    insert_workspace_membership(db, input).await?;
    ensure_personal_thread(
        db,
        &input.workspace_id,
        &input.principal_id,
        Some(&input.gateway_id),
        input.now,
        ("", ""),
    )
    .await
}

async fn ensure_personal_thread(
    db: &DatabaseTransaction,
    workspace: &str,
    owner: &PrincipalId,
    member_gateway: Option<&GatewayId>,
    now: DateTimeWithTimeZone,
    defaults: (&str, &str),
) -> Result<()> {
    use pioneer_crud_conversations::thread_state;
    use pioneer_protocol::{
        PersistedActorRef, Thread, ThreadMode, ThreadOriginKind, ThreadSidebarVisibility,
        ThreadStatus, ThreadVisibility,
    };
    let creator = PersistedActorRef::Principal(owner.clone());
    let key = format!("pioneer:{}:{workspace}", owner.as_str());
    thread_state::lock_thread_creation(db, &key).await?;
    let existing = thread_state::pioneer_threads(db, owner, &[workspace.to_owned()]).await?;
    let id = if let Some((_, id)) = existing.into_iter().next() {
        id
    } else {
        let thread = Thread {
            workspace_id: workspace.to_owned(),
            id: pioneer_protocol::generate_id(21),
            name: Some("Pioneer".to_owned()),
            preview: String::new(),
            preview_author: None,
            mode: ThreadMode::Agent,
            model: defaults.0.to_owned(),
            model_provider: defaults.1.to_owned(),
            status: ThreadStatus::Idle,
            origin_kind: ThreadOriginKind::Pioneer,
            sidebar_visibility: ThreadSidebarVisibility::Visible,
            visibility: Some(ThreadVisibility::Private),
            agent_nickname: None,
            agent_role: None,
            context_window: None,
            service_mode: None,
            context_authority: None,
            reasoning_effort: None,
            created_at: now.timestamp(),
            updated_at: now.timestamp(),
            turns: Vec::new(),
        };
        super::conversations::thread_writes::insert_user_thread_with_creator(
            db,
            &thread,
            &creator,
            crate::PersistedThreadAccessClass::Private,
            now,
            now,
        )
        .await?;
        thread.id
    };
    if let Some(gateway) = member_gateway {
        insert_thread_membership(
            db,
            &NewThreadMembership {
                gateway_id: gateway.clone(),
                principal_id: owner.clone(),
                workspace_id: workspace.to_owned(),
                thread_id: id,
                added_by: creator,
                now,
            },
        )
        .await?;
    }
    Ok(())
}

impl crate::CrudStore {
    pub async fn ensure_pioneer_threads(
        &self,
        workspaces: &[String],
        owner: &PrincipalId,
        member_gateway: Option<&GatewayId>,
        defaults: (&str, &str),
    ) -> Result<()> {
        use sea_orm::TransactionTrait;
        for batch in workspaces.chunks(128) {
            let existing = pioneer_crud_conversations::thread_state::pioneer_threads(
                &self.connection,
                owner,
                batch,
            )
            .await?;
            for workspace in batch {
                if existing.iter().any(|(id, _)| id == workspace) {
                    continue;
                }
                let tx = self.connection.begin().await?;
                ensure_personal_thread(
                    &tx,
                    workspace,
                    owner,
                    member_gateway,
                    chrono::Utc::now().fixed_offset(),
                    defaults,
                )
                .await?;
                tx.commit().await?;
            }
        }
        Ok(())
    }
}

pub async fn insert_thread_membership(
    db: &DatabaseTransaction,
    input: &NewThreadMembership,
) -> Result<thread_membership::Model> {
    let sequence = pioneer_crud_tasks::completion_inbox::current_completion_sequence(db).await?;
    pioneer_crud_access::membership::insert_thread_membership(db, input, sequence).await
}

#[cfg(test)]
#[path = "access/membership_tests.rs"]
mod tests;
