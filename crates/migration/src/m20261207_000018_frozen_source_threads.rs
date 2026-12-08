use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Nullable with no default: existing manifests retain the verified
        // scan and PostgreSQL does not need to rewrite their rows.
        manager
            .alter_table(
                Table::alter()
                    .table(Alias::new("compaction_frozen_history"))
                    .add_column(
                        ColumnDef::new(Alias::new("verified_source_threads"))
                            .text()
                            .null(),
                    )
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table(Alias::new("compaction_frozen_sweep_work"))
                    .add_column(
                        ColumnDef::new(Alias::new("reference_content_revision"))
                            .big_integer()
                            .not_null()
                            .default(0_i64),
                    )
                    .to_owned(),
            )
            .await?;
        // SeaQuery has no API for PostgreSQL transition-table triggers.
        manager
            .get_connection()
            .execute_unprepared(include_str!(
                "sql/m20261207_000018_frozen_source_threads/up.sql"
            ))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!(
                "sql/m20261207_000018_frozen_source_threads/down.sql"
            ))
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table(Alias::new("compaction_frozen_sweep_work"))
                    .drop_column(Alias::new("reference_content_revision"))
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table(Alias::new("compaction_frozen_history"))
                    .drop_column(Alias::new("verified_source_threads"))
                    .to_owned(),
            )
            .await
    }
}
