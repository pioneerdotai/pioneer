use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

// Per-turn routing and receipt. The two sides share the turn ID, never
// their pairing keys. No Task or run is created for a continuation.
// Both indexes are installed on an empty table. The second index bounds
// reconnect and withdrawal reads to one authenticated pairing.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        let mut table = Table::create();
        table.table(Alias::new("linked_turn")).col(
            ColumnDef::new(Alias::new("turn_id"))
                .text()
                .not_null()
                .primary_key(),
        );
        for name in [
            "thread_id",
            "workspace_id",
            "pairing",
            "publication",
            "grant_id",
            "request_id",
            "scope_id",
            "fingerprint",
            "admission",
        ] {
            table.col(ColumnDef::new(Alias::new(name)).text().not_null());
        }
        for name in [
            "history_owner",
            "executor",
            "consumer",
            "revoked",
            "settled",
        ] {
            table.col(
                ColumnDef::new(Alias::new(name))
                    .boolean()
                    .not_null()
                    .default(false),
            );
        }
        table
            .col(ColumnDef::new(Alias::new("run_id")).text())
            .foreign_key(
                ForeignKey::create()
                    .from(Alias::new("linked_turn"), Alias::new("workspace_id"))
                    .to(Alias::new("workspace"), Alias::new("id"))
                    .on_delete(ForeignKeyAction::Cascade),
            );
        m.create_table(table).await?;
        m.create_index(
            Index::create()
                .name("linked_turn_resume")
                .table(Alias::new("linked_turn"))
                .col(Alias::new("pairing"))
                .col(Alias::new("settled"))
                .col(Alias::new("turn_id"))
                .to_owned(),
        )
        .await
    }

    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        m.drop_table(Table::drop().table(Alias::new("linked_turn")).to_owned())
            .await
    }
}
