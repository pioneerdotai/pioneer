use super::*;
use sea_orm::{DbBackend, Statement, TransactionTrait};

#[pioneer_postgres_test::postgres_test]
async fn exact_tool_item_reads_preserve_canonical_revisions_with_compression() {
    use pioneer_crud_conversations::turn_item::{ItemWrite, upsert};
    use pioneer_crud_payloads::storage::PreparedPayload;

    for compressed in [false, true] {
        let db = fixture().await;
        for id in ["compressed", "inline"] {
            if compressed {
                let wire = serde_json::json!({
                    "storage": {"kind": "shell"},
                    "output": "retained result 🌍".repeat(8_192),
                })
                .to_string();
                let body = PreparedPayload::new_turn_item(&wire).unwrap();
                let now = sea_orm::prelude::DateTimeUtc::from(std::time::SystemTime::now())
                    .fixed_offset();
                let tx = db.begin().await.unwrap();
                upsert(
                    &tx,
                    ItemWrite {
                        id: id.into(),
                        turn_id: "turn".into(),
                        item_id: id.into(),
                        item_type: "command_execution".into(),
                        status: Some("completed".into()),
                        created_at: now,
                        updated_at: now,
                    },
                    &body,
                )
                .await
                .unwrap();
                tx.commit().await.unwrap();
                let blocks = db.query_one_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    "SELECT count(*) AS n FROM portable_payload_part WHERE payload_id=$1 AND codec=1",
                    [body.id().into()],
                )).await.unwrap().unwrap();
                assert!(blocks.try_get::<i64>("", "n").unwrap() > 1);
            } else {
                db.execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,
                    r#"INSERT INTO turn_item(id,turn_id,item_id,item_type,status,payload,created_at,updated_at) VALUES ($1,'turn',$2,'command_execution','completed','{"storage":{"kind":"shell"},"output":"retained result"}',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)"#,
                    [id.into(), id.into()])).await.unwrap();
            }
        }
        // Both committed representations have revisions from the canonical
        // insert trigger and must be readable through the query-only pool.
        for id in ["compressed", "inline"] {
            let reference = compaction_tool_item_reference(&db, "ws", "thread", "turn", id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(reference.version, "item-revision:1");
            let fragment = compaction_reference_fragment(&db, "ws", "thread", &reference, 0)
                .await
                .unwrap()
                .unwrap();
            assert!(fragment.text.contains("retained result"));
            assert_eq!(fragment.reference, reference);
            assert_eq!(
                compaction_replay_item_id(&db, "ws", "thread", &reference)
                    .await
                    .unwrap()
                    .as_deref(),
                Some(id)
            );
            for (workspace, thread) in [("other", "thread"), ("ws", "other")] {
                assert!(
                    compaction_reference_fragment(&db, workspace, thread, &reference, 0)
                        .await
                        .unwrap()
                        .is_none()
                );
                assert!(
                    compaction_replay_item_id(&db, workspace, thread, &reference)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            db.execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,
                "UPDATE turn_item SET payload=to_jsonb(json_build_object('storage',json_build_object('kind','shell'),'output','changed result'))::json,payload_payload_id=NULL WHERE id=$1", [id.into()]
            )).await.unwrap();
            assert!(
                compaction_reference_fragment(&db, "ws", "thread", &reference, 0)
                    .await
                    .is_err()
            );
            assert!(
                compaction_replay_item_id(&db, "ws", "thread", &reference)
                    .await
                    .unwrap()
                    .is_none()
            );
            let current = compaction_tool_result_fragment(&db, "ws", "thread", "turn", id, None, 0)
                .await
                .unwrap()
                .unwrap();
            assert!(current.text.contains("changed result"));
            assert_ne!(current.reference.version, reference.version);
            db.execute_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "DELETE FROM turn_item WHERE id=$1",
                [id.into()],
            ))
            .await
            .unwrap();
            assert!(
                compaction_reference_fragment(&db, "ws", "thread", &current.reference, 0)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }
}

async fn fixture() -> PostgresDatabase {
    let fixture = pioneer_postgres_test::scoped_database().await.unwrap();
    let writer = fixture.connection();
    writer
        .execute_unprepared(
            "INSERT INTO workspace(id,name) VALUES ('ws','fixture');
             INSERT INTO thread(id,workspace_id,preview,mode,model,model_provider,status)
                 VALUES ('thread','ws','','agent','m','p','active');
             INSERT INTO turn(id,thread_id,status) VALUES ('turn','thread','completed');",
        )
        .await
        .unwrap();
    let db = PostgresDatabase::new(fixture.connect_read_only().await.unwrap(), writer.clone())
        .maintenance();
    assert!(db.reader_is_read_only().await.unwrap());
    db
}

#[pioneer_postgres_test::postgres_test]
async fn history_capture_preserves_compressed_event_across_a_fence() {
    let db = fixture().await;
    use crate::history_fence::compaction_history_read_fence;
    use crate::history_turn_pages::compaction_history_turn_page;
    use crate::plan_test_support::seed_portable_event;
    let wire = format!(r#"{{"text":"{}"}}"#, "retained original 🌍".repeat(4096));
    seed_portable_event(&db, "first", 1, &wire).await;
    let backed = db.query_one_raw(Statement::from_string(DbBackend::Postgres,
        "SELECT p.original_bytes, EXISTS (SELECT 1 FROM portable_payload_part b WHERE b.payload_id=p.id AND b.codec=1) AS compressed
         FROM turn_event e JOIN portable_payload_value p ON p.id=e.payload_payload_id WHERE e.id='first'"
    )).await.unwrap().unwrap();
    assert_eq!(
        backed.try_get::<i64>("", "original_bytes").unwrap(),
        wire.len() as i64
    );
    assert!(backed.try_get::<bool>("", "compressed").unwrap());
    let first = compaction_source_metadata_page(&db, "ws", "thread", "turn", PagedSource::Event, 0)
        .await
        .unwrap()
        .entries
        .remove(0)
        .reference;
    let fence = compaction_history_read_fence(&db).await.unwrap();
    let before = compaction_history_turn_page(&db, "ws", "thread", "", &fence)
        .await
        .unwrap();
    assert_eq!(before.len(), 1);
    seed_portable_event(&db, "later", 2, r#"{"text":"after the captured fence"}"#).await;
    let after = compaction_history_turn_page(&db, "ws", "thread", "", &fence)
        .await
        .unwrap();
    assert_eq!(after.len(), before.len());
    let (before, after) = (&before[0], &after[0]);
    assert_eq!(after.id, before.id);
    assert_eq!(after.created_at, before.created_at);
    assert_eq!(after.creation_order, before.creation_order);
    assert_eq!(after.legacy_creation_order, before.legacy_creation_order);
    assert_eq!(after.status, before.status);
    assert_eq!(after.turn_kind, before.turn_kind);
    assert_eq!(after.send_mode, before.send_mode);
    assert_eq!(after.input_high_water, before.input_high_water);
    assert_eq!(after.event_high_water, before.event_high_water);
    assert_eq!(after.context_high_water, before.context_high_water);
    assert_eq!(after.event_high_water, 1);
    let next_fence = compaction_history_read_fence(&db).await.unwrap();
    assert_eq!(
        compaction_history_turn_page(&db, "ws", "thread", "", &next_fence)
            .await
            .unwrap()[0]
            .event_high_water,
        2
    );
    assert!(
        compaction_history_turn_page(&db, "other", "thread", "", &fence)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        compaction_history_turn_page(&db, "ws", "thread", &after.id, &fence)
            .await
            .unwrap()
            .is_empty()
    );
    let mut rebuilt = String::new();
    let mut offset = 0;
    loop {
        let page = compaction_reference_fragment(&db, "ws", "thread", &first, offset)
            .await
            .unwrap()
            .unwrap();
        rebuilt.push_str(&page.text);
        match page.next_character {
            Some(next) => offset = next,
            None => break,
        }
    }
    assert_eq!(rebuilt.as_bytes(), wire.as_bytes());
}

#[pioneer_postgres_test::postgres_test]
async fn poison_source_progress_and_scope_are_bounded() {
    let db = fixture().await;
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "INSERT INTO turn_event(id,thread_id,turn_id,sequence,event_type,payload)
             VALUES ('huge','thread','turn',1,'fixture',to_json($1::text)),
                    ('next','thread','turn',2,'fixture',to_json('small'::text))",
        ["x".repeat(SOURCE_PAGE_BYTES + 1).into()],
    ))
    .await
    .unwrap();
    let page = compaction_source_page(&db, "ws", "thread", "turn", PagedSource::Event, 0)
        .await
        .unwrap();
    assert!(page.entries[0].incomplete);
    assert_eq!(page.entries[1].payload.as_deref(), Some(r#""small""#));
    assert_eq!(page.next_sequence, 2);
    assert!(
        compaction_source_page(&db, "other", "thread", "turn", PagedSource::Event, 0)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(
        db.read_class(),
        pioneer_postgres_pools::PostgresReadClass::Maintenance
    );
    assert_eq!(
        db.write_class(),
        pioneer_postgres_pools::PostgresWriteClass::Maintenance
    );
}

#[pioneer_postgres_test::postgres_test]
async fn context_boundary_respects_capture_time_and_turn_scope() {
    use crate::history_fence::compaction_history_read_fence;
    use crate::history_turn_pages::{
        compaction_history_selected_turn_page, compaction_history_turn_page,
    };
    use chrono::Timelike;

    let db = fixture().await;
    let cutoff = (chrono::Utc::now() + chrono::Duration::days(1))
        .with_nanosecond(0)
        .unwrap()
        .fixed_offset();
    db.execute_unprepared(
        "INSERT INTO turn(id,thread_id,status) VALUES ('z-other','thread','completed');
         INSERT INTO turn_llm_context(id,turn_id,sequence,source,payload)
         VALUES ('a','turn',1,'fixture','{}'),('z','z-other',17,'fixture','{}')",
    )
    .await
    .unwrap();
    let first = compaction_history_read_fence(&db).await.unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "INSERT INTO turn_llm_context(id,turn_id,sequence,source,payload,created_at)
         VALUES ('b','turn',2,'fixture','{}',$1)",
        [cutoff.into()],
    ))
    .await
    .unwrap();
    let mut next = compaction_history_read_fence(&db).await.unwrap();
    assert!(next.context_order > first.context_order);
    let at = async |fence| {
        let page = compaction_history_turn_page(&db, "ws", "thread", "", &fence)
            .await
            .unwrap();
        assert_eq!(page.len(), 2);
        assert_eq!(page[0].id, "turn");
        assert_eq!(page[1].context_high_water, 17);
        let selected = compaction_history_selected_turn_page(
            &db,
            "ws",
            "thread",
            &["turn".to_owned()],
            &fence,
        )
        .await
        .unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].context_high_water, page[0].context_high_water);
        page[0].context_high_water
    };
    assert_eq!(at(first).await, 1);
    assert_eq!(at(next.clone()).await, 2);
    next.before = Some(cutoff);
    assert_eq!(at(next).await, 1);
    db.execute_unprepared("DELETE FROM turn_llm_context WHERE turn_id='turn'")
        .await
        .unwrap();
    let empty = compaction_history_read_fence(&db).await.unwrap();
    assert_eq!(at(empty).await, 0);
}

#[pioneer_postgres_test::postgres_test]
async fn empty_resume_includes_late_appends_to_covered_turns_only_after_the_fence() {
    use crate::{plan_test_support::seed_portable_event, store::CompactionStore};
    let db = fixture().await;
    let store = CompactionStore::for_test(db.clone());
    seed_portable_event(&db, "covered", 1, "{}").await;
    db.execute_unprepared(
        "INSERT INTO turn(id,thread_id,status) VALUES ('launch','thread','completed');
         INSERT INTO compaction_context(workspace_id,thread_id,owner,format_version)
            VALUES ('ws','thread','native:2:ws:6:thread',1);
         INSERT INTO compaction_operation(id,owner,fingerprint,status,snapshot,deadline_ms,outcome)
            VALUES ('old-op','native:2:ws:6:thread','old','completed','{}',1,'applied'),
                   ('op','native:2:ws:6:thread','fingerprint','completed','{}',1,'applied');
         INSERT INTO compaction_checkpoint(id,operation_id,owner,portion,summary,identity_sha256,selection,projection_version,format_version,status)
            VALUES ('old','old-op','native:2:ws:6:thread',0,'old','old-identity','{}',0,1,'applied'),
                   ('head','op','native:2:ws:6:thread',0,'summary','identity','{}',0,1,'applied');
         INSERT INTO compaction_coverage(checkpoint_id,source_scope,source_id,source_version)
            VALUES ('head','event:turn','covered','event-revision:1');
         UPDATE compaction_context SET head='old' WHERE owner='native:2:ws:6:thread';"
    ).await.unwrap();
    let epoch = store
        .compaction_projection_version("ws", "thread")
        .await
        .unwrap();
    let old = store.compaction_history_read_fence().await.unwrap();
    assert_eq!(
        store
            .history_resume("ws", "thread", "old", "launch", epoch, &old)
            .await
            .unwrap(),
        None
    );
    let resume = store
        .prepare_history_resume("head", Some("old"))
        .await
        .unwrap()
        .expect("the next checkpoint can start a continuation for an existing thread");
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "UPDATE compaction_context SET head='head', history_resume=$1
         WHERE owner='native:2:ws:6:thread' AND head='old'",
        [resume.into()],
    ))
    .await
    .unwrap();
    seed_portable_event(&db, "late", 2, "{}").await;
    seed_portable_event(&db, "late-again", 3, "{}").await;
    let new = store.compaction_history_read_fence().await.unwrap();
    assert_eq!(
        store
            .history_resume("ws", "thread", "head", "launch", epoch, &old)
            .await
            .unwrap(),
        Some(crate::history::HistoryResume {
            turns: vec![],
            working: false,
            links: Default::default()
        })
    );
    assert_eq!(
        store
            .history_resume("ws", "thread", "head", "launch", epoch, &new)
            .await
            .unwrap(),
        Some(crate::history::HistoryResume {
            turns: vec!["turn".to_owned()],
            working: false,
            links: Default::default()
        })
    );
    for (head, launch, version) in [
        ("other", "launch", epoch),
        ("head", "turn", epoch),
        ("head", "launch", epoch + 1),
    ] {
        assert!(
            store
                .history_resume("ws", "thread", head, launch, version, &new)
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[pioneer_postgres_test::postgres_test]
async fn resume_follows_only_new_unchanged_first_message_completions() {
    let db = fixture().await;
    db.execute_unprepared(
        "INSERT INTO compaction_context(workspace_id,thread_id,owner,format_version)
            VALUES ('ws','thread','native:2:ws:6:thread',1);
         INSERT INTO compaction_operation(id,owner,fingerprint,status,snapshot,deadline_ms,outcome)
            VALUES ('op','native:2:ws:6:thread','fingerprint','completed','{}',1,'applied');
         INSERT INTO compaction_checkpoint(id,operation_id,owner,portion,summary,identity_sha256,selection,projection_version,format_version,status)
            VALUES ('head','op','native:2:ws:6:thread',0,'summary','identity','{}',0,1,'applied');
         UPDATE compaction_context SET head='head', history_resume=
            jsonb_build_object('head','head','epoch',coalesce(
               (SELECT version FROM compaction_projection_epoch WHERE thread_id='thread'),0),
               'orders',jsonb_build_array(0,0,0))
            WHERE thread_id='thread';"
    ).await.unwrap();
    for (scenario, follows) in [
        ("new", true),
        ("stale", false),
        ("edit", false),
        ("old_input", false),
        ("other_head", false),
        ("missing_input", false),
        ("repeat", false),
    ] {
        let tx = db.begin().await.unwrap();
        tx.execute_unprepared(
            "INSERT INTO turn(id,thread_id,status) VALUES ('incoming','thread','in_progress');
             INSERT INTO turn_input(id,turn_id,input_index,input_type,text)
                VALUES ('new-input','incoming',0,'text','question');
             INSERT INTO turn_item(id,turn_id,item_id,item_type,status,payload,created_at,updated_at)
                VALUES ('user','incoming','message','user_message','in_progress','{}',now(),now());"
        ).await.unwrap();
        let change = match scenario {
            "stale" => "UPDATE compaction_context SET history_resume=jsonb_set(history_resume,'{epoch}','-1')",
            "other_head" => "UPDATE compaction_context SET history_resume=jsonb_set(history_resume,'{head}','\"other\"')",
            "old_input" => "UPDATE compaction_context SET history_resume=jsonb_set(history_resume,'{orders,0}', (SELECT to_jsonb(capture_order) FROM compaction_input_revision WHERE source_id='new-input'))",
            "missing_input" => "DELETE FROM turn_input WHERE id='new-input'",
            "repeat" => "UPDATE turn_item SET status='completed' WHERE id='user';
                UPDATE turn_item SET status='in_progress' WHERE id='user';
                UPDATE compaction_context SET history_resume=jsonb_set(history_resume,'{epoch}',(SELECT to_jsonb(version) FROM compaction_projection_epoch WHERE thread_id='thread'))",
            _ => "SELECT 1",
        };
        tx.execute_unprepared(change).await.unwrap();
        let complete = if scenario == "edit" {
            "UPDATE turn_item SET status='completed',payload='{\"text\":\"edited\"}' WHERE id='user'"
        } else {
            "UPDATE turn_item SET status='completed' WHERE id='user'"
        };
        tx.execute_unprepared(complete).await.unwrap();
        let row=tx.query_one_raw(Statement::from_string(DbBackend::Postgres,
            "SELECT history_resume->'epoch'=to_jsonb(version) AS follows FROM compaction_context JOIN compaction_projection_epoch USING(thread_id) WHERE thread_id='thread'")).await.unwrap().unwrap();
        assert_eq!(
            row.try_get::<bool>("", "follows").unwrap(),
            follows,
            "{scenario}"
        );
        tx.rollback().await.unwrap();
    }
}

#[pioneer_postgres_test::postgres_test]
async fn resume_follows_only_the_imported_checkpoint_and_rechecks_its_identity() {
    use crate::{plan_test_support::seed_portable_event, store::CompactionStore};
    let db = fixture().await;
    let store = CompactionStore::for_test(db.clone());
    seed_portable_event(&db, "covered", 1, "{}").await;
    seed_portable_event(&db, "unrelated", 2, "{}").await;
    db.execute_unprepared(
        "INSERT INTO thread(id,workspace_id,preview,mode,model,model_provider,status)
            VALUES ('other','ws','','agent','m','p','active');
         INSERT INTO turn(id,thread_id,status) VALUES ('launch','thread','completed');
         INSERT INTO compaction_context(workspace_id,thread_id,owner,format_version)
            VALUES ('ws','thread','native:2:ws:6:thread',1),('ws','other','native:2:ws:5:other',1);
         INSERT INTO compaction_operation(id,owner,fingerprint,status,snapshot,deadline_ms,outcome,next_portion)
            VALUES ('op','native:2:ws:6:thread','local','completed','{}',1,'applied',0),
                   ('import','native:2:ws:5:other','foreign','completed','{}',1,'applied',0);
         INSERT INTO compaction_checkpoint(id,operation_id,owner,portion,summary,identity_sha256,selection,projection_version,format_version,status,proof_version)
            VALUES ('head','op','native:2:ws:6:thread',0,'summary','identity','{}',0,1,'applied',0),
                   ('linked','import','native:2:ws:5:other',0,'earlier','exact','{}',0,1,'retained',0),
                   ('newer','import','native:2:ws:5:other',1,'later','unrelated','{}',0,1,'applied',0);
         INSERT INTO compaction_coverage(checkpoint_id,source_scope,source_id,source_version)
            VALUES ('head','checkpoint:native:2:ws:5:other','linked','exact'),
                   ('linked','event:turn','covered','event-revision:1'),
                   ('newer','event:turn','unrelated','event-revision:1');
         INSERT INTO compaction_coverage(checkpoint_id,source_scope,source_id,source_version)
            VALUES ('linked','input:old','original','input-revision:1');
         INSERT INTO compaction_manifest(operation_id,ordinal,unit_ordinal,reference_only,source_thread,source_scope,source_id,source_version)
            VALUES ('import',0,0,0,'other','input:old','original','input-revision:1');
         INSERT INTO compaction_checkpoint_replay_alias(checkpoint_id,covered_thread,covered_scope,covered_id,covered_version,replay_thread,replay_scope,replay_id,replay_version)
            SELECT 'head','other','input:old','original','input-revision:1',
                   'thread','input:copy','copy-'||i,'input-revision:1' FROM generate_series(1,129) i;
         UPDATE compaction_operation SET next_portion=CASE WHEN id='op' THEN 1 ELSE 2 END;
         UPDATE compaction_checkpoint SET proof_version=1;
         UPDATE compaction_context SET head=CASE WHEN thread_id='thread' THEN 'head' ELSE 'newer' END;"
    ).await.unwrap();
    let epoch = store
        .compaction_projection_version("ws", "thread")
        .await
        .unwrap();
    assert!(
        store
            .refresh_history_resume("ws", "thread", "head", epoch)
            .await
            .unwrap()
    );
    let fence = store.compaction_history_read_fence().await.unwrap();
    let read = || store.history_resume("ws", "thread", "head", "launch", epoch, &fence);
    let cut = read().await.unwrap().unwrap();
    assert_eq!(
        cut.turns,
        ["turn"],
        "a sibling proof cannot retire the unit"
    );
    assert_eq!(cut.links.len(), 1);
    assert_eq!(cut.links["linked"].1, "exact");
    // All summary aliases must survive even if their source turns and
    // targets lie outside the live tail and span multiple metadata pages.
    let aliases = store
        .history_resume_aliases("ws", "native:2:ws:6:thread", &cut.links)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(aliases.len(), 129);
    assert!(
        aliases
            .iter()
            .all(|a| a.covered.source_thread == "other" && a.covered.source.id == "original")
    );
    assert!(
        store
            .history_resume_aliases("ws", "native:2:ws:6:thread", &Default::default())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .history_resume_proofs("thread", "native:2:ws:6:thread", &cut.turns, &cut.links)
            .await
            .unwrap(),
        ["linked"]
    );
    db.execute_unprepared("UPDATE compaction_context SET history_resume=jsonb_set(history_resume,'{links,linked,1}','\"wrong\"') WHERE thread_id='thread'").await.unwrap();
    assert!(read().await.unwrap().is_none());
}

#[pioneer_postgres_test::postgres_test]
async fn inherited_date_page_matches_individual_cutoffs_and_scope() {
    use crate::{plan_test_support::seed_portable_event, store::CompactionStore};
    let db = fixture().await;
    let store = CompactionStore::for_test(db.clone());
    seed_portable_event(&db, "event", 1, "{}").await;
    db.execute_unprepared("INSERT INTO turn_input(id,turn_id,input_index,input_type,text) VALUES ('input','turn',0,'text','question')").await.unwrap();
    let event = SourceRef {
        scope: "event:turn".into(),
        id: "event".into(),
        version: "event-revision:1".into(),
    };
    let input = SourceRef {
        scope: "input:turn".into(),
        id: "input".into(),
        version: "input-revision:1".into(),
    };
    let missing = SourceRef {
        scope: "event:missing".into(),
        ..event.clone()
    };
    let page = [
        ("thread", &input),
        ("other", &event),
        ("thread", &event),
        ("thread", &missing),
        ("thread", &event),
    ];
    for workspace in ["ws", "other"] {
        let dates = store
            .compaction_history_source_dates(workspace, &page)
            .await
            .unwrap();
        for ((thread, source), date) in page.iter().zip(dates) {
            assert_eq!(
                store
                    .compaction_history_source_created_at(workspace, thread, source)
                    .await
                    .unwrap(),
                date
            );
        }
    }
}

#[pioneer_postgres_test::postgres_test]
async fn resume_reconsiders_exact_text_replays_when_the_next_head_disagrees() {
    use crate::store::CompactionStore;
    let db = fixture().await;
    let store = CompactionStore::for_test(db.clone());
    db.execute_unprepared(
        "UPDATE turn SET turn_kind='conversation',send_mode='agent' WHERE id='turn';
         INSERT INTO turn_input(id,turn_id,input_index,input_type,text,payload,created_at)
            VALUES ('copy','turn',0,'text','body','{\"type\":\"text\",\"text\":\"body\"}',CURRENT_TIMESTAMP);
         UPDATE compaction_input_revision SET capture_thread=NULL WHERE source_id='copy';
         INSERT INTO compaction_context(workspace_id,thread_id,owner,format_version)
            VALUES ('ws','thread','native:2:ws:6:thread',1);
         INSERT INTO compaction_operation(id,owner,fingerprint,status,snapshot,deadline_ms,outcome,next_portion)
            VALUES ('op','native:2:ws:6:thread','local','completed','{}',1,'applied',0);
         INSERT INTO compaction_checkpoint(id,operation_id,owner,portion,summary,identity_sha256,selection,projection_version,format_version,status,proof_version)
            VALUES ('head','op','native:2:ws:6:thread',0,'summary','identity','{}',0,1,'applied',0);
         INSERT INTO compaction_coverage(checkpoint_id,source_scope,source_id,source_version)
            VALUES ('head','input:old','original','input-revision:1');
         INSERT INTO compaction_manifest(operation_id,ordinal,unit_ordinal,reference_only,source_thread,source_scope,source_id,source_version)
            VALUES ('op',0,0,0,'other','input:old','original','input-revision:1');
         INSERT INTO compaction_checkpoint_replay_alias(checkpoint_id,covered_thread,covered_scope,covered_id,covered_version,replay_thread,replay_scope,replay_id,replay_version)
            VALUES ('head','other','input:old','original','input-revision:1','thread','input:turn','copy','input-revision:1');
         UPDATE compaction_operation SET next_portion=1;
         UPDATE compaction_checkpoint SET proof_version=1;
         UPDATE compaction_context SET head='head';"
    ).await.unwrap();
    let cut = store
        .prepare_history_resume("head", Some("head"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cut["turns"], serde_json::json!([]));
    assert_eq!(cut["recheck"], serde_json::json!(["turn"]));
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "UPDATE compaction_context SET history_resume=$1 WHERE head='head'",
        [cut.into()],
    ))
    .await
    .unwrap();
    // A self claim is the durable ambiguity marker. No canonical input changed.
    db.execute_unprepared(
        "INSERT INTO compaction_operation(id,owner,fingerprint,status,snapshot,deadline_ms,outcome,next_portion)
            VALUES ('op2','native:2:ws:6:thread','second','completed','{}',1,'applied',0);
         INSERT INTO compaction_checkpoint(id,operation_id,owner,portion,summary,identity_sha256,selection,projection_version,format_version,status,proof_version)
            VALUES ('next','op2','native:2:ws:6:thread',0,'summary','identity2','{}',0,1,'applied',0);
         INSERT INTO compaction_checkpoint_replay_alias(checkpoint_id,covered_thread,covered_scope,covered_id,covered_version,replay_thread,replay_scope,replay_id,replay_version)
            VALUES ('next','thread','input:turn','copy','input-revision:1','thread','input:turn','copy','input-revision:1');
         UPDATE compaction_operation SET next_portion=1 WHERE id='op2';
         UPDATE compaction_checkpoint SET proof_version=1 WHERE id='next';"
    ).await.unwrap();
    let next = store
        .prepare_history_resume("next", Some("head"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next["turns"], serde_json::json!(["turn"]));
}
