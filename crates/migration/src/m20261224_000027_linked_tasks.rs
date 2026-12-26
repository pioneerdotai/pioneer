use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

fn field(name: &str) -> ColumnDef {
    let mut column = ColumnDef::new(Alias::new(name));
    column.text().not_null();
    column
}

// Incoming ownership is an alternative to local collaboration admission. On
// the sending side only the address, receipt and anchor survive the handoff.
// The indexes start empty. Resumption and revocation scan one pairing at a time.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        for (name, incoming) in [
            ("linked_task_origin", true),
            ("linked_task_reference", false),
        ] {
            let mut t = Table::create();
            t.table(Alias::new(name))
                .col(field("id").primary_key())
                .col(field("pairing"))
                .col(field("workspace_id"))
                .col(field("publication"))
                .col(field("grant_id"))
                .col(field("scope_id"))
                .col(field("request_id"))
                .col(field("fingerprint"))
                .col(
                    ColumnDef::new(Alias::new("revoked"))
                        .boolean()
                        .not_null()
                        .default(false),
                )
                .index(
                    Index::create()
                        .unique()
                        .col(Alias::new("pairing"))
                        .col(Alias::new("request_id")),
                )
                .foreign_key(
                    ForeignKey::create()
                        .from(Alias::new(name), Alias::new("workspace_id"))
                        .to(Alias::new("workspace"), Alias::new("id"))
                        .on_delete(ForeignKeyAction::Cascade),
                );
            if incoming {
                t.col(field("admission"))
                    .foreign_key(
                        ForeignKey::create()
                            .from(Alias::new(name), Alias::new("id"))
                            .to(Alias::new("task"), Alias::new("id"))
                            .on_delete(ForeignKeyAction::Cascade),
                    )
                    .check(Expr::cust("admission IS JSON OBJECT"));
            } else {
                t.col(field("gateway_id"))
                    .col(field("gateway_name"))
                    .col(field("thread_id"))
                    .col(field("turn_id"))
                    .col(field("root_thread_id"))
                    .col(ColumnDef::new(Alias::new("remote_task_id")).text())
                    .col(ColumnDef::new(Alias::new("anchor")).text())
                    .col(
                        ColumnDef::new(Alias::new("revision"))
                            .big_integer()
                            .not_null()
                            .default(0),
                    )
                    .col(
                        ColumnDef::new(Alias::new("revoke_pending"))
                            .boolean()
                            .not_null()
                            .default(false),
                    )
                    .check(Expr::cust("anchor IS NULL OR anchor IS JSON OBJECT"));
            }
            m.create_table(t.to_owned()).await?;
            m.create_index(
                Index::create()
                    .name(format!("{name}_workspace"))
                    .table(Alias::new(name))
                    .col(Alias::new("workspace_id"))
                    .col(Alias::new("scope_id"))
                    .to_owned(),
            )
            .await?;
        }
        // SeaQuery's alter-table API cannot add a named CHECK. Altering
        // nullability is metadata only. Validate existing local rows once.
        m.get_connection()
            .execute_unprepared(
                "ALTER TABLE agent_execution
                ALTER COLUMN home_root_thread_id DROP NOT NULL,
                ADD COLUMN linked_task_id text REFERENCES linked_task_origin(id),
                ADD CONSTRAINT agent_execution_one_home CHECK
                ((home_root_thread_id IS NOT NULL) <> (linked_task_id IS NOT NULL))",
            )
            .await?;
        Ok(())
    }

    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        // Refuse to invent local ownership for existing linked executions.
        m.get_connection()
            .execute_unprepared(
                "ALTER TABLE agent_execution
                ALTER COLUMN home_root_thread_id SET NOT NULL,
                DROP CONSTRAINT agent_execution_one_home,
                DROP COLUMN linked_task_id",
            )
            .await?;
        for name in ["linked_task_reference", "linked_task_origin"] {
            m.drop_table(Table::drop().table(Alias::new(name)).to_owned())
                .await?;
        }
        Ok(())
    }
}
