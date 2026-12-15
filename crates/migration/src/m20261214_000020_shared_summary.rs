use sea_orm_migration::prelude::*;
use sea_orm_migration::schema::{big_integer, text, text_null};

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Two ways per bucket, bounded independently of the number of turns.
        // The primary key indexes only the new empty table. No history scan.
        // This is a disposable hint. A dangling pointer is a miss, never a
        // reason to hold a checkpoint or its input history past normal cleanup.
        manager
            .create_table(
                Table::create()
                    .table("compaction_shared_summary")
                    .col(big_integer("slot").primary_key())
                    .col(text("request_hash"))
                    .col(text("ticket"))
                    .col(big_integer("until_ms"))
                    .col(text_null("checkpoint_id"))
                    .col(text_null("body_hash"))
                    .check(Expr::col("slot").between(0_i64, 16383_i64))
                    .check(
                        Expr::col("checkpoint_id")
                            .is_null()
                            .eq(Expr::col("body_hash").is_null()),
                    )
                    .to_owned(),
            )
            .await?;
        // SeaQuery has no PostgreSQL SET UNLOGGED table alteration. Recovery
        // may forget hints. Publication, coverage and runner progress stay logged.
        manager
            .get_connection()
            .execute_unprepared("ALTER TABLE compaction_shared_summary SET UNLOGGED")
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        crate::drop_tables(manager, &["compaction_shared_summary"]).await
    }
}
