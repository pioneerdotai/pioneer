use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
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
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_index(
                Index::drop()
                    .table(Alias::new("task_occurrence_contract"))
                    .name("idx_task_occurrence_key_generation")
                    .to_owned(),
            )
            .await
    }
}
