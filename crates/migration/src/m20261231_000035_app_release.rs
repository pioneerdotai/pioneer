use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

// One durable receipt per agent release. The primary key is the immutable
// package id. All indexes start empty, without scanning installed packages.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        let a = Alias::new;
        let mut t = Table::create();
        t.table(a("app_release"))
            .col(ColumnDef::new(a("id")).text().not_null().primary_key());
        for key in [
            "app_id",
            "workspace_id",
            "principal_id",
            "fingerprint",
            "sha256",
            "state",
        ] {
            t.col(ColumnDef::new(a(key)).text().not_null());
        }
        for key in ["version", "project_id", "revision_id"] {
            t.col(ColumnDef::new(a(key)).text().null());
        }
        t.col(ColumnDef::new(a("created_at")).big_integer().not_null())
            .foreign_key(
                ForeignKey::create()
                    .from(a("app_release"), a("app_id"))
                    .to(a("package_installation"), a("id"))
                    .on_delete(ForeignKeyAction::Cascade),
            );
        m.create_table(t.to_owned()).await?;
        m.create_index(
            Index::create()
                .table(a("app_release"))
                .name("app_release_install")
                .col(a("app_id"))
                .to_owned(),
        )
        .await?;
        m.create_index(
            Index::create()
                .table(a("app_release"))
                .name("app_release_project")
                .col(a("workspace_id"))
                .col(a("principal_id"))
                .col(a("project_id"))
                .col(a("id"))
                .to_owned(),
        )
        .await
    }

    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        m.drop_table(Table::drop().table(Alias::new("app_release")).to_owned())
            .await
    }
}
