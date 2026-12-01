use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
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
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        for (table, name) in [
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
