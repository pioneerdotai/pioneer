use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

// Private storage for PostgreSQL trigger functions. The public schema and
// Entity API are unchanged. Build the indexes empty before seeding one key
// per historical completion (one migration scan, independent of user count).
#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        let db = m.get_connection();
        // SeaQuery has no PostgreSQL namespace, trigger or function DDL.
        db.execute_unprepared("CREATE SCHEMA pioneer_inbox").await?;
        fn a(name: &str) -> Alias {
            Alias::new(name)
        }
        for (table, keys, counters) in [
            (
                "feed",
                &["workspace_id"][..],
                &["revision", "epoch", "review", "ticket"][..],
            ),
            (
                "candidate",
                &["workspace_id", "run_id"],
                &["revision", "published_revision"],
            ),
            (
                "badge",
                &["workspace_id", "principal_id"],
                &[
                    "position",
                    "epoch",
                    "generation",
                    "unread",
                    "stamp",
                    "review",
                ],
            ),
            (
                "member",
                &["workspace_id", "principal_id", "run_id"],
                &["generation"],
            ),
            (
                "boundary",
                &["workspace_id", "principal_id", "generation"],
                &[
                    "generation",
                    "after_revision",
                    "through_revision",
                    "through_sequence",
                ],
            ),
        ] {
            let mut create = Table::create();
            create.table((a("pioneer_inbox"), a(table)));
            let mut pk = Index::create();
            for key in keys {
                pk.col(a(*key));
                if !counters.contains(key) {
                    create.col(ColumnDef::new(a(*key)).text().not_null());
                }
            }
            for field in counters {
                create.col(
                    ColumnDef::new(a(*field))
                        .big_integer()
                        .not_null()
                        .default(0i64),
                );
            }
            match table {
                "feed" => {
                    create.col(
                        ColumnDef::new(a("pending"))
                            .boolean()
                            .not_null()
                            .default(true),
                    );
                }
                "badge" => {
                    // At most one durable, bounded push obligation per recipient.
                    create.col(ColumnDef::new(a("outgoing")).json_binary());
                    create.col(
                        ColumnDef::new(a("rebuilding"))
                            .boolean()
                            .not_null()
                            .default(false),
                    );
                    create.col(ColumnDef::new(a("review_after")).text());
                    create.col(
                        ColumnDef::new(a("is_absolute"))
                            .boolean()
                            .not_null()
                            .default(false),
                    );
                }
                "member" => {
                    create.col(
                        ColumnDef::new(a("completed_at"))
                            .timestamp_with_time_zone()
                            .not_null(),
                    );
                }
                "boundary" => {
                    create.col(
                        ColumnDef::new(a("read_at"))
                            .timestamp_with_time_zone()
                            .not_null(),
                    );
                }
                _ => {}
            }
            create.primary_key(&mut pk);
            m.create_table(create).await?;
        }
        // Replay only changes after a subscriber's position. Seek directly
        // into the active generation in descending keyset order for pages.
        for (table, name, fields) in [
            // Idle workspaces never participate in fanout discovery.
            ("feed", "inbox_pending", &["pending", "workspace_id"][..]),
            (
                "candidate",
                "inbox_replay",
                &["workspace_id", "revision"][..],
            ),
            // Seek to the first read-all covering an as-yet unprojected run.
            (
                "boundary",
                "inbox_watermark",
                &[
                    "workspace_id",
                    "principal_id",
                    "through_revision",
                    "generation",
                ],
            ),
            // ACL revocation revisits current unread references only.
            (
                "member",
                "inbox_review",
                &["workspace_id", "principal_id", "generation", "run_id"],
            ),
            (
                "badge",
                "inbox_principal",
                &["principal_id", "workspace_id"],
            ),
            (
                "member",
                "inbox_page",
                &[
                    "workspace_id",
                    "principal_id",
                    "generation",
                    "completed_at",
                    "run_id",
                ],
            ),
        ] {
            let mut index = Index::create();
            index.table((a("pioneer_inbox"), a(table))).name(name);
            for field in fields {
                index.col(a(*field));
            }
            m.create_index(index).await?;
        }
        let mut outgoing = Index::create();
        outgoing
            .table((a("pioneer_inbox"), a("badge")))
            .name("inbox_outgoing")
            .col(a("workspace_id"))
            .col(a("principal_id"))
            .and_where(Expr::col(a("outgoing")).is_not_null());
        m.create_index(outgoing).await?;
        db.execute_unprepared(include_str!("sql/m20270102_000033_inbox/up.sql"))
            .await?;
        Ok(())
    }

    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        m.get_connection()
            .execute_unprepared(include_str!("sql/m20270102_000033_inbox/down.sql"))
            .await?;
        Ok(())
    }
}
