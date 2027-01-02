use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

// PostgreSQL trigger functions and partial/expression indexes are not ordinary
// table DDL. No model changes. Index construction scans only the two retained
// push queues (seven days), never conversation history or task projections.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!("sql/m20270102_000033_push_dismiss/up.sql"))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!("sql/m20270102_000033_push_dismiss/down.sql"))
            .await?;
        Ok(())
    }
}
