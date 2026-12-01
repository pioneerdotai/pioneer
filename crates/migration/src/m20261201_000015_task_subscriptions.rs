use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Index creation scans existing rows. Build the indexes before adding
        // columns so the ALTER TABLE locks are held only for the remaining DDL.

        // Reverse fanout seeks through subscriber IDs instead of sorting or
        // reading every dependent of a busy source for each page.
        manager
            .create_index(
                Index::create()
                    .name("idx_task_dependency_source_kind_task")
                    .table(Alias::new("task_dependency"))
                    .col(Alias::new("depends_on_task_id"))
                    .col(Alias::new("kind"))
                    .col(Alias::new("task_id"))
                    .to_owned(),
            )
            .await?;
        // Late subscriptions seek pending review runs without scanning
        // unrelated terminal history of a long-lived recurring source.
        manager
            .create_index(
                Index::create()
                    .name("idx_task_run_task_status_number")
                    .table(Alias::new("task_run"))
                    .col(Alias::new("task_id"))
                    .col(Alias::new("status"))
                    .col(Alias::new("run_number"))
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
        // An event can have more than one historical reservation. Seek its
        // latest generation without walking unrelated runs or cancellation history.
        manager
            .create_index(
                Index::create()
                    .name("idx_task_occurrence_key_generation")
                    .table(Alias::new("task_occurrence_contract"))
                    .col(Alias::new("task_id"))
                    .col(Alias::new("occurrence_key"))
                    .col(Alias::new("execution_generation"))
                    .to_owned(),
            )
            .await?;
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
        // SeaQuery has no trigger/function DDL builder.
        manager
            .get_connection()
            .execute_unprepared(include_str!(
                "sql/m20261201_000015_task_subscriptions/up.sql"
            ))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!(
                "sql/m20261201_000015_task_subscriptions/down.sql"
            ))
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
        for (table, name) in [
            (
                "task_occurrence_contract",
                "idx_task_occurrence_key_generation",
            ),
            ("task_event", "idx_task_event_run_kind_sequence"),
            ("task_run", "idx_task_run_task_status_number"),
            ("task_dependency", "idx_task_dependency_source_kind_task"),
        ] {
            manager
                .drop_index(Index::drop().table(Alias::new(table)).name(name).to_owned())
                .await?;
        }
        Ok(())
    }
}
