use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

// SeaQuery has no ALTER CHECK ... NOT VALID / VALIDATE CONSTRAINT.
// Validation scans each existing table once. No columns or row data change.
// Speech synthesis and general audio generation have distinct composer modes.
// Down fails if any row still uses a mode the previous schema cannot represent.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!("sql/m20261215_000020_image_turns/up.sql"))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!("sql/m20261215_000020_image_turns/down.sql"))
            .await?;
        Ok(())
    }
}
