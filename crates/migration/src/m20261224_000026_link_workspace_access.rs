use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[derive(DeriveIden)]
enum LinkWorkspaceAccess {
    Table,
    Pairing,
    Remote,
    WorkspaceId,
    GrantId,
}

// One row per checkbox. An empty remote denotes a publication. Its random
// grant id is the public handle, so republishing cannot resurrect consumers.
// Both indexes start empty. The PK serves pairing reads, the second covers
// cascades on workspace deletion. No backfill or scan of existing workspaces.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        use LinkWorkspaceAccess::*;
        manager
            .create_table(
                sea_orm_migration::prelude::Table::create()
                    .table(Table)
                    .col(ColumnDef::new(Pairing).text().not_null())
                    .col(ColumnDef::new(Remote).text().not_null())
                    .col(ColumnDef::new(WorkspaceId).text().not_null())
                    .col(ColumnDef::new(GrantId).text().not_null())
                    .primary_key(Index::create().col(Pairing).col(Remote).col(WorkspaceId))
                    .foreign_key(
                        ForeignKey::create()
                            .from(Table, WorkspaceId)
                            .to(Alias::new("workspace"), Alias::new("id"))
                            .on_delete(ForeignKeyAction::Cascade),
                    )
                    .to_owned(),
            )
            .await?;
        manager
            .create_index(
                Index::create()
                    .name("link_workspace_local")
                    .table(Table)
                    .col(WorkspaceId)
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table(LinkWorkspaceAccess::Table).to_owned())
            .await
    }
}
