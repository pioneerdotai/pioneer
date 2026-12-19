use super::*;
use pioneer_provider::ChatMessage;

#[pioneer_postgres_test::postgres_test]
async fn summary_uses_the_saved_budget_and_owner_without_changing_canonical_or_legacy_text() {
    let f = fixture("unused", vec![], true, false).await;
    let mut full = ChatMessage::tool_result(
        "call",
        "read_file",
        format!("first {} last", "🌍\\\"".repeat(9000)),
    );
    full.application_context = Some(serde_json::json!({"model_result_token_limit": 1024}));
    let canonical = serde_json::to_string(&pioneer_tools::ToolResultView::Json {
        value: serde_json::to_value(&full).unwrap(),
        truncated: false,
    })
    .unwrap();
    let db = f.store.database_connection();
    for (id, kind, seq) in [
        ("tool", "tool_result_v2", 1_i64),
        ("untrusted", "assistant_round", 2_i64),
    ] {
        db.execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,
            "INSERT INTO turn_llm_context(id,turn_id,item_id,sequence,source,payload,output_policy_snapshot,created_at) VALUES($1,'turn',$2,$3,$4,$5,'{}',CURRENT_TIMESTAMP)",
            [id.into(),format!("{id}-item").into(),seq.into(),kind.into(),canonical.clone().into()]))
            .await.unwrap();
    }
    let entries = f
        .store
        .compaction_source_page("ws", "thread", "turn", PagedSource::ProviderContext, 0)
        .await
        .unwrap()
        .entries;
    let source = |id: &str| {
        entries
            .iter()
            .find(|row| row.reference.id == id)
            .unwrap()
            .reference
            .clone()
    };
    let tool = source("tool");
    let v6 = WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION;
    let locator = working_items::result_reference("ws", "thread", "turn", "tool-item");
    let expected =
        pioneer_agent::compaction::restored_tool_result_message(&full, &locator).unwrap();
    let projected = f
        .runner
        .summary_source("thread", &tool, v6, None)
        .await
        .unwrap();
    assert_eq!(working_items::decode_result(&projected).unwrap(), expected);
    assert!(expected.content.starts_with("first ") && expected.content.ends_with(" last"));
    assert!(expected.content.contains("tool-item") && projected.len() < canonical.len());
    assert_eq!(
        f.runner
            .summary_source("thread", &source("untrusted"), v6, None)
            .await
            .unwrap(),
        canonical
    );
    assert_eq!(
        f.runner
            .summary_source(
                "thread",
                &tool,
                TRANSFER_SOURCE_TEXT_PROJECTION_VERSION,
                None
            )
            .await
            .unwrap(),
        canonical
    );
    assert_eq!(
        f.store
            .compaction_reference_payload("ws", "thread", &tool)
            .await
            .unwrap()
            .unwrap(),
        canonical
    );
    let at = 30;
    for version in [TRANSFER_SOURCE_TEXT_PROJECTION_VERSION, v6] {
        let expected = if version == v6 {
            &projected
        } else {
            &canonical
        };
        let fragment = f
            .runner
            .active_payload_fragment_with_projection("thread", &tool, at, version)
            .await
            .unwrap();
        assert_eq!(
            fragment.text,
            expected
                .chars()
                .skip(at as usize)
                .take(RUNNER_FRAGMENT_CHARACTERS as usize)
                .collect::<String>()
        );
    }
}

#[test]
fn historical_log_limit_is_summary_only_and_preserves_failure_and_stream_ranges() {
    let output = format!("head {} tail", "a🌍".repeat(26000));
    let mut item = historical_command_fixture(&output);
    let with_ranges = working_items::historical_item_json(&item).unwrap();
    assert_eq!(
        working_items::summary_observation(with_ranges.clone(), false).unwrap(),
        with_ranges
    );
    let pioneer_protocol::TurnItem::CommandExecution {
        display:
            pioneer_protocol::ToolDisplayPayload::Shell {
                stdout: display, ..
            },
        storage:
            pioneer_protocol::ToolStoragePayload::Shell {
                stdout: storage, ..
            },
        ..
    } = &mut item
    else {
        unreachable!()
    };
    *display = None;
    *storage = None;
    let original =
        serde_json::to_string(&item.historical_command_llm_projection().unwrap()).unwrap();
    let text = working_items::summary_observation(original.clone(), false).unwrap();
    assert!(text.len() < original.len());
    let doc: serde_json::Value = serde_json::from_str(&text).unwrap();
    let result = &doc["result"];
    assert_eq!(result["llmTruncated"], true);
    assert_eq!(result["representations"][0]["exitCode"], 0);
    assert_eq!(result["representations"][0]["truncated"], false);
    let body = result["outputs"][0]["aggregatedOutput"].as_str().unwrap();
    assert!(body.starts_with("head ") && body.ends_with(" tail"));
    let wire = serde_json::to_string(&result.to_string()).unwrap();
    assert!(wire.len() <= pioneer_compaction::RESULT_BYTES);
    assert!(pioneer_compaction::text_tokens(&wire) <= pioneer_compaction::RESULT_TOKENS);
    assert_eq!(
        working_items::historical_item_json(&item).unwrap(),
        original
    );
    let mut failed: serde_json::Value = serde_json::from_str(&original).unwrap();
    failed["result"]["representations"][0]["exitCode"] = serde_json::json!(1);
    assert_eq!(
        working_items::summary_observation(failed.to_string(), false).unwrap(),
        failed.to_string()
    );
}

#[test]
fn admitted_working_item_version_survives_partial_and_boundary_restarts() {
    let mut state = RunnerState::new(
        100_000,
        &ModelBudget::new(Some(8192), None, None),
        500,
        None,
    )
    .unwrap();
    let source = SourceRef {
        scope: "event:turn".into(),
        id: "example".into(),
        version: "event-revision:1".into(),
    };
    for version in [
        TRANSFER_SOURCE_TEXT_PROJECTION_VERSION,
        WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION,
    ] {
        state.source_text_projection_version = version;
        state.reduction = Some(Default::default());
        for pos in [0, 123] {
            state.cursor.character = pos;
            let restored: RunnerState =
                serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
            assert_eq!(
                source_text_projection_for_cursor(&restored, &source),
                version
            );
            assert_eq!(projection_for_next_source(&restored), version);
        }
    }
}

#[pioneer_postgres_test::postgres_test]
async fn quoted_command_event_is_plain_text_even_when_it_decodes_as_a_real_event() {
    let quoted = serde_json::to_string(&pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(
        pioneer_protocol::ItemCompletedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            item: historical_command_fixture("keep the exact original"),
        },
    ))
    .unwrap();
    let f = fixture(&quoted, vec![], true, false).await;
    let source = f
        .store
        .compaction_source_page("ws", "thread", "turn", PagedSource::Event, 0)
        .await
        .unwrap()
        .entries
        .remove(0)
        .reference;
    let text = f
        .runner
        .summary_source(
            "thread",
            &source,
            WORKING_ITEM_SOURCE_TEXT_PROJECTION_VERSION,
            None,
        )
        .await
        .unwrap();
    assert_eq!(text, quoted);
}
