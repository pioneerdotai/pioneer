use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

const INDEX: &str = "idx_pioneer_thread_owner";

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // One scan at installation. Only personal threads occupy the index,
        // which protects concurrent first opens and serves owner lookups.
        manager
            .create_index(
                Index::create()
                    .name(INDEX)
                    .table(Alias::new("thread"))
                    .col(Alias::new("created_by_actor_id"))
                    .col(Alias::new("workspace_id"))
                    .unique()
                    .and_where(Expr::col(Alias::new("origin_kind")).eq("pioneer"))
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_index(Index::drop().name(INDEX).to_owned())
            .await
    }
}
