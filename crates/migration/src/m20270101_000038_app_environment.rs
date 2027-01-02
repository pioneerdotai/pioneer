use sea_orm_migration::prelude::*;
#[derive(DeriveMigrationName)]
pub struct Migration;

// One allocation per managed copy. Keep the physical identities after a workspace
// cascade until the Apps supervisor has confirmed disk removal. Both indexes start empty.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        let a = Alias::new;
        let mut t = Table::create();
        t.table(a("app_environment"))
            .col(ColumnDef::new(a("copy_id")).text().not_null().primary_key())
            .col(ColumnDef::new(a("workspace_id")).text().null());
        for key in ["principal_id", "project_id", "metadata_json"] {
            t.col(ColumnDef::new(a(key)).text().not_null());
        }
        t.col(ColumnDef::new(a("version")).big_integer().not_null())
            .foreign_key(
                ForeignKey::create()
                    .from(a("app_environment"), a("workspace_id"))
                    .to(a("workspace"), a("id"))
                    .on_delete(ForeignKeyAction::SetNull),
            );
        m.create_table(t.to_owned()).await?;
        m.create_index(
            Index::create()
                .name("app_environment_owner")
                .table(a("app_environment"))
                .col(a("workspace_id"))
                .col(a("principal_id"))
                .col(a("copy_id"))
                .to_owned(),
        )
        .await
    }
    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        crate::drop_tables(m, &["app_environment"]).await
    }
}
