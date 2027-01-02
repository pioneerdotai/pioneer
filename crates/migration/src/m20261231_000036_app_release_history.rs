use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

// No package bytes or data copies. Existing receipts are first installations.
// The unique index scans only app_release and orders each App's history by
// the installation revision it replaced, even for equal timestamps or versions.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        let a = Alias::new;
        m.alter_table(
            Table::alter()
                .table(a("app_release"))
                .add_column(
                    ColumnDef::new(a("base_revision"))
                        .big_integer()
                        .not_null()
                        .default(0),
                )
                .add_column(ColumnDef::new(a("previous_release_id")).text().null())
                .add_column(ColumnDef::new(a("diagnostic")).text().null())
                .to_owned(),
        )
        .await?;
        m.create_index(
            Index::create()
                .name("app_release_revision")
                .unique()
                .table(a("app_release"))
                .col(a("app_id"))
                .col(a("base_revision"))
                .to_owned(),
        )
        .await
    }
    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        let a = Alias::new;
        m.drop_index(
            Index::drop()
                .name("app_release_revision")
                .table(a("app_release"))
                .to_owned(),
        )
        .await?;
        m.alter_table(
            Table::alter()
                .table(a("app_release"))
                .drop_column(a("diagnostic"))
                .drop_column(a("previous_release_id"))
                .drop_column(a("base_revision"))
                .to_owned(),
        )
        .await
    }
}
