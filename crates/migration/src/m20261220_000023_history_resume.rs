use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

const STREAMS: [&str; 3] = [
    "compaction_input_revision",
    "compaction_event_revision",
    "compaction_source_revision",
];

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(Alias::new("compaction_context"))
                    .add_column(
                        ColumnDef::new(Alias::new("history_resume"))
                            .json_binary()
                            .null(),
                    )
                    .to_owned(),
            )
            .await?;
        // A lane and a capture order are the two range keys. Older rows are
        // already below the first cut. Adding a nullable column avoids a heap
        // rewrite. Creating each partial index scans its journal once, but
        // does not index the old transcript.
        for table in STREAMS {
            manager
                .alter_table(
                    Table::alter()
                        .table(Alias::new(table))
                        .add_column(ColumnDef::new(Alias::new("capture_thread")).text().null())
                        .to_owned(),
                )
                .await?;
            manager
                .create_index(
                    Index::create()
                        .table(Alias::new(table))
                        .name(format!("{table}_lane_order"))
                        .col(Alias::new("capture_thread"))
                        .col(Alias::new("capture_order"))
                        .and_where(Expr::col(Alias::new("capture_thread")).is_not_null())
                        .to_owned(),
                )
                .await?;
        }
        // Reverse lookups for the few turns straddling a cut. Each builds
        // once over existing proof metadata, never over message payloads.
        for (table, field) in [
            ("compaction_coverage", "source_scope"),
            ("compaction_checkpoint_replay_alias", "replay_scope"),
        ] {
            manager
                .create_index(
                    Index::create()
                        .table(Alias::new(table))
                        .name(format!("{table}_resume_scope"))
                        .col(Alias::new(field))
                        .to_owned(),
                )
                .await?;
        }
        // SeaQuery has no PostgreSQL trigger builder.
        manager
            .get_connection()
            .execute_unprepared(include_str!("sql/m20261220_000023_history_resume/up.sql"))
            .await
            .map(|_| ())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!("sql/m20261220_000023_history_resume/down.sql"))
            .await?;
        for table in ["compaction_coverage", "compaction_checkpoint_replay_alias"] {
            manager
                .drop_index(
                    Index::drop()
                        .table(Alias::new(table))
                        .name(format!("{table}_resume_scope"))
                        .to_owned(),
                )
                .await?;
        }
        for table in STREAMS {
            manager
                .alter_table(
                    Table::alter()
                        .table(Alias::new(table))
                        .drop_column(Alias::new("capture_thread"))
                        .to_owned(),
                )
                .await?;
        }
        manager
            .alter_table(
                Table::alter()
                    .table(Alias::new("compaction_context"))
                    .drop_column(Alias::new("history_resume"))
                    .to_owned(),
            )
            .await
    }
}
