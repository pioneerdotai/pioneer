use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(Alias::new("thread"))
                    .add_column(ColumnDef::new(Alias::new("last_activity_at")).big_integer())
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table(Alias::new("workspace"))
                    .add_column(ColumnDef::new(Alias::new("recent_window_hours")).integer())
                    .to_owned(),
            )
            .await?;
        // SeaQuery has no PostgreSQL trigger/function builders. These triggers
        // keep the timestamp atomic with the semantic write, including recovery
        // paths and writers that do not originate from a client RPC.
        manager
            .get_connection()
            .execute_unprepared(include_str!(
                "sql/m20261201_000015_thread_activity_sections/up.sql"
            ))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!(
                "sql/m20261201_000015_thread_activity_sections/down.sql"
            ))
            .await?;
        for (table, column) in [
            ("thread", "last_activity_at"),
            ("workspace", "recent_window_hours"),
        ] {
            manager
                .alter_table(
                    Table::alter()
                        .table(Alias::new(table))
                        .drop_column(Alias::new(column))
                        .to_owned(),
                )
                .await?;
        }
        Ok(())
    }
}
