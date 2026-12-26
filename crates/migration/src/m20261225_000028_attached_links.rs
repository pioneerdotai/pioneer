use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

const REF: &str = "linked_task_reference";
const CLOSED: &str = "linked_task_closed_request";
const INDEXES: [(&str, [&str; 2]); 2] = [
    ("linked_task_creator", ["thread_id", "turn_id"]),
    ("linked_task_run", ["workspace_id", "run_id"]),
];

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        // A null observation with attached=true is an in-flight admission.
        // All prior dispatches, including unacknowledged ones, were detached.
        let mut alter = Table::alter();
        alter.table(Alias::new(REF));
        for name in ["attached", "parent_cancel_pending"] {
            alter.add_column(
                ColumnDef::new(Alias::new(name))
                    .boolean()
                    .not_null()
                    .default(false),
            );
        }
        for name in ["run_id", "observation"] {
            alter.add_column(ColumnDef::new(Alias::new(name)).text());
        }
        m.alter_table(alter.to_owned()).await?;
        // One build over the small dispatch receipts per lookup. These avoid
        // scanning a workspace's history for every final answer or run wait.
        for (name, cols) in INDEXES {
            m.create_index(
                Index::create()
                    .name(name)
                    .table(Alias::new(REF))
                    .col(Alias::new(cols[0]))
                    .col(Alias::new(cols[1]))
                    .to_owned(),
            )
            .await?;
        }
        // Only negative receipts for ambiguous admissions. An origin requires
        // a real Task FK, so it cannot represent a definitively absent Task.
        m.create_table(
            Table::create()
                .table(Alias::new(CLOSED))
                .col(ColumnDef::new(Alias::new("pairing")).text().not_null())
                .col(ColumnDef::new(Alias::new("request_id")).text().not_null())
                .primary_key(
                    Index::create()
                        .col(Alias::new("pairing"))
                        .col(Alias::new("request_id")),
                )
                .to_owned(),
        )
        .await
    }
    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        m.drop_table(Table::drop().table(Alias::new(CLOSED)).to_owned())
            .await?;
        for (name, _) in INDEXES {
            m.drop_index(Index::drop().name(name).table(Alias::new(REF)).to_owned())
                .await?;
        }
        let mut alter = Table::alter();
        alter.table(Alias::new(REF));
        for name in ["observation", "run_id", "parent_cancel_pending", "attached"] {
            alter.drop_column(Alias::new(name));
        }
        m.alter_table(alter.to_owned()).await
    }
}
