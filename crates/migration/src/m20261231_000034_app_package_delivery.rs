use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

// SeaQuery lacks ALTER CHECK ... NOT VALID. All existing rows have a
// connection by construction. Nullable columns and a new-write constraint
// avoid a scan or rewrite. Existing ID and expiry indexes serve both owners.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!(
                "sql/m20261231_000034_app_package_delivery/up.sql"
            ))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!(
                "sql/m20261231_000034_app_package_delivery/down.sql"
            ))
            .await?;
        Ok(())
    }
}
