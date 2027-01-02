use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

// A request survives removal of its App or originating thread so that the
// worker can release the upload and record the outcome. Workspace deletion
// releases the upload for normal expiry. All indexes start empty.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        let a = Alias::new;
        let mut t = Table::create();
        t.table(a("app_update"))
            .col(
                ColumnDef::new(a("sequence"))
                    .big_integer()
                    .not_null()
                    .auto_increment()
                    .primary_key(),
            )
            .col(ColumnDef::new(a("id")).text().not_null().unique_key());
        for key in [
            "app_id",
            "workspace_id",
            "principal_id",
            "thread_id",
            "turn_id",
            "authorization_turn_id",
            "fingerprint",
            "sha256",
            "state",
            "history_json",
        ] {
            t.col(ColumnDef::new(a(key)).text().not_null());
        }
        for key in [
            "expected_revision",
            "created_at",
            "updated_at",
            "original_expiry",
        ] {
            t.col(ColumnDef::new(a(key)).big_integer().not_null());
        }
        for key in ["project_id", "revision_id", "diagnostic", "delivery"] {
            t.col(ColumnDef::new(a(key)).text().null());
        }
        t.col(ColumnDef::new(a("confirm_changes")).boolean().not_null())
            .col(ColumnDef::new(a("due_at")).big_integer().null())
            .col(ColumnDef::new(a("pending")).boolean().not_null())
            .foreign_key(
                ForeignKey::create()
                    .from(a("app_update"), a("workspace_id"))
                    .to(a("workspace"), a("id"))
                    .on_delete(ForeignKeyAction::Cascade),
            );
        m.create_table(t.to_owned()).await?;
        for (name, keys) in [
            ("due", &["due_at", "sequence"][..]),
            ("fifo", &["app_id", "pending", "sequence"]),
            (
                "owner",
                &["workspace_id", "principal_id", "pending", "sequence"],
            ),
            (
                "app_owner",
                &[
                    "workspace_id",
                    "principal_id",
                    "app_id",
                    "pending",
                    "sequence",
                ],
            ),
        ] {
            let mut index = Index::create();
            index
                .table(a("app_update"))
                .name(format!("app_update_{name}"));
            for key in keys {
                index.col(a(*key));
            }
            m.create_index(index.to_owned()).await?;
        }
        Ok(())
    }

    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        m.drop_table(Table::drop().table(Alias::new("app_update")).to_owned())
            .await
    }
}
