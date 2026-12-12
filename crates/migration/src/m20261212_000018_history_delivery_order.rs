use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // The key matches history_delivery_candidates.sql. SeaQuery has no
        // PostgreSQL IS DISTINCT FROM operator. A plain capture-order index
        // would also scan unrelated, already projected events. Building this
        // index scans the table once and blocks writes during installation.
        let key = Expr::cust(
            "CASE WHEN present=1 AND (projection_revision IS DISTINCT FROM revision OR starts_with(item_id,'task_delivery_result_')) THEN capture_order END",
        );
        manager
            .create_index(
                Index::create()
                    .name("idx_compaction_event_delivery_order")
                    .table(Alias::new("compaction_event_revision"))
                    .col(key.clone())
                    .and_where(key.is_not_null())
                    .to_owned(),
            )
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_index(
                Index::drop()
                    .name("idx_compaction_event_delivery_order")
                    .to_owned(),
            )
            .await
    }
}
