use sea_orm_migration::prelude::*;
use sea_orm_migration::schema::{big_integer, binary, boolean, text, text_null};

#[derive(DeriveMigrationName)]
pub struct Migration;

const CATALOG: &str = "portable_payload_dictionary";
const FACTS: &str = "execution_observation";

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        // One immutable dictionary per family and generation. The initial indexes
        // are empty. The same row checkpoints its finite, resumable conversion.
        m.create_table(Table::create().table(CATALOG)
            .col(big_integer("id").primary_key())
            .col(text("family"))
            .col(big_integer("generation"))
            .col(binary("body"))
            .col(binary("sha256"))
            .col(text_null("after_key"))
            .col(text_null("through_key"))
            .col(boolean("complete").default(false))
            .col(big_integer("skipped").default(0))
            .check(Expr::cust("id BETWEEN 1 AND 4294967295 AND generation > 0 AND octet_length(sha256) = 32 AND octet_length(body) > 0"))
            .to_owned()).await?;
        m.create_index(
            Index::create()
                .table(CATALOG)
                .name("payload_dictionary_version")
                .col("family")
                .col("generation")
                .unique()
                .to_owned(),
        )
        .await?;
        // Keep the original text column readable for legacy rows. Adding nullable
        // columns and an unvalidated check avoids rewriting or scanning the heap.
        m.alter_table(
            Table::alter()
                .table(Alias::new(FACTS))
                .add_column(ColumnDef::new("facts_body").binary().null())
                .add_column(ColumnDef::new("facts_codec").small_integer().null())
                .add_column(ColumnDef::new("facts_bytes").big_integer().null())
                .add_column(ColumnDef::new("facts_chars").big_integer().null())
                .add_column(ColumnDef::new("facts_sha256").binary().null())
                .add_column(ColumnDef::new("provider_source_item_id").text().null())
                .to_owned(),
        )
        .await?;
        // SeaQuery lacks STORAGE EXTERNAL, CHECK NOT VALID and trigger functions.
        let db = m.get_connection();
        db.execute_unprepared(include_str!(
            "sql/m20261227_000029_payload_dictionaries/frame.sql"
        ))
        .await?;
        db.execute_unprepared(include_str!(
            "sql/m20261227_000029_payload_dictionaries/cleanup.sql"
        ))
        .await?;
        Ok(())
    }

    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        let db = m.get_connection();
        // PostgreSQL cannot restore dictionary frames to UTF-8. Never make a
        // populated database unreadable by silently removing its dictionaries.
        db.execute_unprepared(include_str!(
            "sql/m20261227_000029_payload_dictionaries/guard.sql"
        ))
        .await?;
        db.execute_unprepared(include_str!(
            "sql/m20261125_000013_compact_observation_turn_cleanup/up.sql"
        ))
        .await?;
        let mut alter = Table::alter();
        alter.table(Alias::new(FACTS));
        for col in [
            "facts_body",
            "facts_codec",
            "facts_bytes",
            "facts_chars",
            "facts_sha256",
            "provider_source_item_id",
        ] {
            alter.drop_column(Alias::new(col));
        }
        m.alter_table(alter.to_owned()).await?;
        m.drop_table(Table::drop().table(Alias::new(CATALOG)).to_owned())
            .await
    }
}
