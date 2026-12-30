use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

fn a(name: &str) -> Alias {
    Alias::new(name)
}

async fn create(
    m: &SchemaManager<'_>,
    name: &str,
    required: &[&str],
    optional: &[&str],
    numbers: &[&str],
    keys: &[&[&str]],
) -> Result<(), DbErr> {
    let mut table = Table::create();
    table.table(a(name));
    for n in required {
        table.col(ColumnDef::new(a(n)).text().not_null());
    }
    for n in optional {
        table.col(ColumnDef::new(a(n)).text());
    }
    for n in numbers {
        table.col(ColumnDef::new(a(n)).big_integer().not_null().default(0i64));
    }
    for n in ["created_at", "updated_at"] {
        table.col(
            ColumnDef::new(a(n))
                .timestamp_with_time_zone()
                .not_null()
                .default(Expr::current_timestamp()),
        );
    }
    if name == "push_event" {
        table.col(ColumnDef::new(a("source_info")).json_binary().null());
    }
    let mut pk = Index::create();
    for k in keys[0] {
        pk.col(a(k));
    }
    table.primary_key(&mut pk);
    if name == "push_binding" {
        for (field, parent) in [
            ("device_id", "device"),
            ("principal_id", "gateway_principal"),
        ] {
            table.foreign_key(
                ForeignKey::create()
                    .from(a(name), a(field))
                    .to(a(parent), a("id"))
                    .on_delete(ForeignKeyAction::Cascade),
            );
        }
    }
    if name == "push_delivery" {
        table.foreign_key(
            ForeignKey::create()
                .from(a(name), a("event_id"))
                .to(a("push_event"), a("event_id"))
                .on_delete(ForeignKeyAction::Cascade),
        );
    }
    m.create_table(table).await?;
    for (i, cols) in keys.iter().enumerate().skip(1) {
        let mut index = Index::create();
        index.table(a(name)).name(format!("idx_{name}_{i}"));
        if i == 1 && matches!(name, "push_event" | "push_binding") {
            index.unique();
        }
        for k in *cols {
            index.col(a(k));
        }
        m.create_index(index).await?;
    }
    Ok(())
}

// SeaQuery cannot express trigger or PL/pgSQL function DDL. The functions
// own the transactional handoff, concurrent lease transitions and revocation
// on cascades. No existing receipts are backfilled. All indexes are built
// on empty tables. Binding indexes fence ownership and support fan-out,
// session invalidation and vault recovery. Per recipient, Task receipts
// deduplicate by run and other events by source key. Queue time indexes
// drive wakeups, claim indexes fence workers,
// and device/revision or origin/subscription indexes bound revocation work.
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        create(
            m,
            "push_binding",
            &["gateway_id", "principal_id", "device_id"],
            &[
                "origin",
                "subscription_id",
                "secret_ref",
                "bound_tx",
                "session_id",
                "last_id",
            ],
            &["revision"],
            &[
                &["device_id"],
                &["origin", "subscription_id"],
                &["principal_id", "device_id"],
                &["session_id"],
                &["secret_ref"],
            ],
        )
        .await?;
        create(
            m,
            "push_event",
            &[
                "event_id",
                "principal_id",
                "workspace_id",
                "binding_snapshot",
            ],
            &["run_id", "task_id", "receipt_id", "cursor_id", "source_key"],
            &["expires_at", "next_at", "cleanup_at", "task_sequence"],
            &[
                &["event_id"],
                &["run_id", "principal_id"],
                &["next_at"],
                &["cleanup_at"],
            ],
        )
        .await?;
        m.create_index(
            Index::create()
                .table(a("push_event"))
                .name("idx_push_source")
                .col(a("principal_id"))
                .col(a("source_key"))
                .unique()
                .to_owned(),
        )
        .await?;
        create(
            m,
            "push_delivery",
            &["event_id", "subscription_id", "device_id"],
            &["claim", "failure_class"],
            &["revision", "attempts", "next_at"],
            &[
                &["event_id", "subscription_id"],
                &["next_at"],
                &["device_id", "revision"],
                &["claim"],
            ],
        )
        .await?;
        create(
            m,
            "push_revocation",
            &["secret_ref", "origin", "subscription_id"],
            &["claim"],
            &["attempts", "next_at", "expires_at"],
            &[
                &["secret_ref"],
                &["next_at"],
                &["origin", "subscription_id"],
                &["claim"],
            ],
        )
        .await?;
        m.get_connection()
            .execute_unprepared(include_str!("sql/m20261229_000031_task_push/up.sql"))
            .await?;
        Ok(())
    }
    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        m.get_connection()
            .execute_unprepared(include_str!("sql/m20261229_000031_task_push/down.sql"))
            .await?;
        for name in [
            "push_revocation",
            "push_delivery",
            "push_event",
            "push_binding",
        ] {
            m.drop_table(Table::drop().table(a(name)).to_owned())
                .await?;
        }
        Ok(())
    }
}
