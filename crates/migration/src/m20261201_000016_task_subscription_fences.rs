use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(Alias::new("task_event_fanout_pending"))
                    .add_column(ColumnDef::new(Alias::new("subscription_progress")).json_binary())
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table(Alias::new("authorization_policy_state"))
                    .add_column(
                        ColumnDef::new(Alias::new("task_read_revision"))
                            .big_integer()
                            .not_null()
                            .default(0),
                    )
                    .to_owned(),
            )
            .await?;
        // A terminal lookup must not scan unrelated progress from the same run.
        manager
            .create_index(
                Index::create()
                    .name("idx_task_event_run_kind_sequence")
                    .table(Alias::new("task_event"))
                    .col(Alias::new("run_id"))
                    .col(Alias::new("event_type"))
                    .col(Alias::new("sequence"))
                    .to_owned(),
            )
            .await?;
        // SeaQuery has no trigger/function DDL builder.
        manager
            .get_connection()
            .execute_unprepared(include_str!(
                "sql/m20261201_000016_task_subscription_fences/up.sql"
            ))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!(
                "sql/m20261201_000016_task_subscription_fences/down.sql"
            ))
            .await?;
        manager
            .drop_index(
                Index::drop()
                    .table(Alias::new("task_event"))
                    .name("idx_task_event_run_kind_sequence")
                    .to_owned(),
            )
            .await?;
        for (table, column) in [
            ("authorization_policy_state", "task_read_revision"),
            ("task_event_fanout_pending", "subscription_progress"),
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
