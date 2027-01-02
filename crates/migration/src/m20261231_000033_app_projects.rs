use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

fn a(name: &str) -> Alias {
    Alias::new(name)
}

// Only empty tables are indexed. Existing workspace rows need no rewrite.
// Separate copies and revisions keep drafts mutable without updating history.
// Source content lives exclusively in the project Git repository on disk.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        for (name, required, nullable, numbers) in [
            (
                "app_project",
                &[
                    "workspace_id",
                    "owner_id",
                    "name",
                    "source_kind",
                    "request_hash",
                ][..],
                &[
                    "description",
                    "source_path",
                    "source_commit",
                    "subdirectory",
                    "head_revision_id",
                ][..],
                &["updated_at"][..],
            ),
            (
                "app_project_revision",
                &[
                    "project_id",
                    "author_id",
                    "message",
                    "tree_oid",
                    "commit_oid",
                    "request_hash",
                ],
                &["parent_id", "git_commit", "git_subdirectory"],
                &[],
            ),
            (
                "app_project_copy",
                &["project_id", "request_hash", "mode", "state", "tree_oid"],
                &["base_revision_id", "last_edit_hash"],
                &["generation", "updated_at"],
            ),
        ] {
            let mut table = Table::create();
            table
                .table(a(name))
                .col(ColumnDef::new(a("id")).text().not_null().primary_key());
            for &key in required {
                table.col(ColumnDef::new(a(key)).text().not_null());
            }
            for &key in nullable {
                table.col(ColumnDef::new(a(key)).text().null());
            }
            for &key in numbers.iter().chain(["created_at"].iter()) {
                table.col(ColumnDef::new(a(key)).big_integer().not_null());
            }
            let (key, parent) = if name == "app_project" {
                ("workspace_id", "workspace")
            } else {
                ("project_id", "app_project")
            };
            table.foreign_key(
                ForeignKey::create()
                    .from(a(name), a(key))
                    .to(a(parent), a("id"))
                    .on_delete(ForeignKeyAction::Cascade),
            );
            m.create_table(table).await?;
            // Workspace/owner inventory, per-project drafts, chronological history and FK cleanup.
            let mut index = Index::create();
            index
                .name(format!("idx_{name}_scope"))
                .table(a(name))
                .col(a(key));
            if name == "app_project" {
                index.col(a("owner_id"));
            }
            if name == "app_project_revision" {
                index.col(a("created_at"));
            }
            index.col(a("id"));
            m.create_index(index).await?;
        }
        Ok(())
    }

    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        crate::drop_tables(
            m,
            &["app_project_copy", "app_project_revision", "app_project"],
        )
        .await
    }
}
