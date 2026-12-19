use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

// Definitions, immutable revisions, runs and command receipts share the same
// access boundary. Only this new, initially empty table is indexed. Keep the
// bounded step history in the run, committed together with its cursor.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let name = Alias::new("workflow_record");
        manager
            .create_table(
                Table::create()
                    .table(name.clone())
                    .col(
                        ColumnDef::new(Alias::new("id"))
                            .text()
                            .not_null()
                            .primary_key(),
                    )
                    .col(ColumnDef::new(Alias::new("workspace_id")).text().not_null())
                    .col(ColumnDef::new(Alias::new("thread_id")).text().not_null())
                    .col(ColumnDef::new(Alias::new("principal_id")).text().not_null())
                    .col(ColumnDef::new(Alias::new("kind")).text().not_null())
                    .col(ColumnDef::new(Alias::new("workflow_id")).text().not_null())
                    .col(
                        ColumnDef::new(Alias::new("version"))
                            .big_integer()
                            .not_null(),
                    )
                    .col(ColumnDef::new(Alias::new("active")).boolean().not_null())
                    .col(
                        ColumnDef::new(Alias::new("pending_card"))
                            .boolean()
                            .not_null(),
                    )
                    .col(ColumnDef::new(Alias::new("body")).text().not_null())
                    .foreign_key(
                        ForeignKey::create()
                            .name("fk_workflow_record_thread")
                            .from(name.clone(), Alias::new("thread_id"))
                            .to(Alias::new("thread"), Alias::new("id"))
                            .on_delete(ForeignKeyAction::Cascade),
                    )
                    .to_owned(),
            )
            .await?;
        // Owner-scoped keyset scans for workflow_list and per-definition runs.
        manager
            .create_index(
                Index::create()
                    .name("idx_workflow_history")
                    .table(name.clone())
                    .col(Alias::new("thread_id"))
                    .col(Alias::new("principal_id"))
                    .col(Alias::new("kind"))
                    .col(Alias::new("workflow_id"))
                    .col(Alias::new("id"))
                    .to_owned(),
            )
            .await?;
        // Idle runs and already published cards stay outside the worker index.
        manager
            .create_index(
                Index::create()
                    .name("idx_workflow_ready")
                    .table(name)
                    .col(Alias::new("id"))
                    .and_where(
                        Expr::col(Alias::new("active"))
                            .eq(true)
                            .or(Expr::col(Alias::new("pending_card")).eq(true)),
                    )
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        super::drop_tables(manager, &["workflow_record"]).await
    }
}
