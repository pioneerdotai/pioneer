use super::*;
use pioneer_provider::ChatMessage;

#[pioneer_postgres_test::postgres_test]
async fn summary_uses_the_saved_budget_and_owner_without_changing_canonical_text() {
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
    let locator = working_items::result_reference("ws", "thread", "turn", "tool-item");
    let expected =
        pioneer_agent::compaction::restored_tool_result_message(&full, &locator).unwrap();
    let portable = f
        .runner
        .render_source("thread", &tool, None, None)
        .await
        .unwrap();
    let mut portable_expected = expected.clone();
    portable_expected.application_context = None;
    assert_eq!(
        serde_json::from_str::<ChatMessage>(&portable).unwrap(),
        portable_expected
    );
    assert!(!portable.contains("model_result_token_limit"));
    assert!(expected.content.starts_with("first ") && expected.content.ends_with(" last"));
    assert!(expected.content.contains("tool-item") && portable.len() < canonical.len());
    assert_eq!(
        f.runner
            .render_source("thread", &source("untrusted"), None, None)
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
    let fragment = f
        .runner
        .active_payload_fragment("thread", &tool, at)
        .await
        .unwrap();
    assert_eq!(
        fragment.text,
        portable
            .chars()
            .skip(at as usize)
            .take(RUNNER_FRAGMENT_CHARACTERS as usize)
            .collect::<String>()
    );
}

#[test]
fn historical_log_limit_is_summary_only_and_preserves_failure_and_stream_ranges() {
    let summary = |item: &pioneer_protocol::TurnItem| {
        let event = pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(
            pioneer_protocol::ItemCompletedNotification {
                workspace_id: "ws".into(),
                thread_id: "thread".into(),
                turn_id: "turn".into(),
                item: item.clone(),
            },
        );
        working_items::PreparedTool::from_event(&event)
            .unwrap()
            .unwrap()
            .render(working_items::Profile::Summary { transfer: None })
            .unwrap()
    };
    let output = format!("head {} tail", "a🌍".repeat(26000));
    let mut item = historical_command_fixture(&output);
    let with_ranges = working_items::historical_item_json(&item).unwrap();
    assert_eq!(summary(&item), with_ranges);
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
    let text = summary(&item);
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
    let pioneer_protocol::TurnItem::CommandExecution {
        display:
            pioneer_protocol::ToolDisplayPayload::Shell {
                exit_code: display, ..
            },
        storage:
            pioneer_protocol::ToolStoragePayload::Shell {
                exit_code: storage, ..
            },
        ..
    } = &mut item
    else {
        unreachable!()
    };
    *display = Some(1);
    *storage = Some(1);
    assert_eq!(
        summary(&item),
        working_items::historical_item_json(&item).unwrap()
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
    state
        .input_renderings
        .insert(3, InputRendering::CoveredByProjection);
    state
        .input_renderings
        .insert(7, InputRendering::SuppressCopyMedia);
    state.reduction = Some(Default::default());
    for pos in [0, 123] {
        state.cursor.character = pos;
        let restored: RunnerState =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        assert!(restored.has_current_projection());
        assert_eq!(restored.cursor, state.cursor);
        assert_eq!(restored.input_renderings, state.input_renderings);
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
    assert_eq!(
        f.runner
            .render_source("thread", &source, None, None)
            .await
            .unwrap(),
        quoted
    );
}

#[test]
fn command_status_and_single_copy_of_output_match_the_provider_on_both_event_paths() {
    use pioneer_crud::CanonicalTurnEventPayload as Event;
    let item = historical_command_fixture("one-distinct-command-output");
    let completed = Event::ItemCompleted(pioneer_protocol::ItemCompletedNotification {
        workspace_id: "ws".into(),
        thread_id: "thread".into(),
        turn_id: "turn".into(),
        item: item.clone(),
    });
    let updated = Event::ItemUpdated(pioneer_protocol::ItemUpdatedNotification {
        workspace_id: "ws".into(),
        thread_id: "thread".into(),
        turn_id: "turn".into(),
        item,
    });
    for event in [completed, updated] {
        let original = serde_json::to_vec(&event).unwrap();
        let provider = history::event_message(event.clone()).unwrap().unwrap();
        let summary = model_history::summary_event(event.clone(), false, None)
            .unwrap()
            .unwrap();
        assert_eq!(summary, provider.content);
        assert_eq!(summary.matches("one-distinct-command-output").count(), 1);
        assert_eq!(serde_json::to_vec(&event).unwrap(), original);
    }
}

#[pioneer_postgres_test::postgres_test]
async fn prepared_page_requires_exact_owner_revision_and_identical_cold_rendering() {
    use pioneer_agent::compaction::history::NativeHistoryLayout;
    let f = fixture("same text", vec![], true, false).await;
    let source = f
        .store
        .compaction_source_page("ws", "thread", "turn", PagedSource::Event, 0)
        .await
        .unwrap()
        .entries
        .remove(0)
        .reference;
    let event: pioneer_crud::CanonicalTurnEventPayload = serde_json::from_str(
        &canonical_agent_message_event_payload("fixture-agent-message", "same text"),
    )
    .unwrap();
    for content in ["same text", "provider-specific rewrite"] {
        let mut message = ChatMessage::assistant(content);
        message.provenance = Some(history::origin(
            "ws",
            "thread",
            "turn",
            "one",
            vec![source.clone()],
        ));
        let messages = [message];
        let layout = NativeHistoryLayout::from_messages("ws", "thread", &messages, &[10]).unwrap();
        let mut plan = f.runner.snapshot.plan.clone();
        plan.compact = vec![0];
        plan.retain.clear();
        let (entries, mut prepared) =
            model_history::prepare_manifest(&messages, &layout, &plan).unwrap();
        assert!(prepared.page.get("thread", &source).is_none());
        prepared
            .page
            .verify(
                &entries[0],
                event.clone(),
                serde_json::to_vec(&event).unwrap().len(),
            )
            .unwrap();
        assert!(prepared.page.get("other", &source).is_none());
        let mut stale = source.clone();
        stale.version.push('0');
        assert!(prepared.page.get("thread", &stale).is_none());
        let cold = f
            .runner
            .render_source("thread", &source, None, None)
            .await
            .unwrap();
        assert_eq!(
            prepared.page.get("thread", &source),
            (content == cold).then_some(cold.as_str())
        );
    }
}

#[test]
fn mixed_input_copy_keeps_the_accepted_artifact_when_the_input_is_in_an_earlier_checkpoint() {
    use pioneer_protocol::{
        ArtifactKind, ArtifactRef, ArtifactStatus, TurnItem, UserMessageAttachment,
    };
    let event = pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(
        pioneer_protocol::ItemCompletedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            item: TurnItem::UserMessage {
                id: "copy".into(),
                text: String::new(),
                attachments: vec![
                    UserMessageAttachment::LocalFile {
                        path: "/original-copy.txt".into(),
                    },
                    UserMessageAttachment::Artifact {
                        artifact: ArtifactRef {
                            artifact_id: "artifact".into(),
                            version_id: Some("accepted-version".into()),
                            display_name: "artifact.png".into(),
                            kind: ArtifactKind::Image,
                            mime_type: Some("image/png".into()),
                            size_bytes: Some(5),
                            sha256: None,
                            status: ArtifactStatus::Ready,
                            preview: None,
                        },
                    },
                ],
            },
        },
    );
    let source = SourceRef {
        scope: "event:turn".into(),
        id: "copy".into(),
        version: "event-revision:1".into(),
    };
    for suppress in [true, false] {
        let mut message = if suppress {
            history::event_message_suppressing_input_copy_media(event.clone())
        } else {
            history::event_message(event.clone())
        }
        .unwrap()
        .unwrap();
        message.provenance = Some(history::origin(
            "ws",
            "thread",
            "turn",
            "copy",
            vec![source.clone()],
        ));
        let layout = pioneer_agent::compaction::history::NativeHistoryLayout::from_messages(
            "ws",
            "thread",
            std::slice::from_ref(&message),
            &[100],
        )
        .unwrap();
        let plan = CompactionPlan {
            mode: CompactionMode::Normal,
            coverage_domain: pioneer_compaction::CoverageDomain::WorkingContext,
            compact: vec![0],
            retain: vec![],
            coverage: vec![source.clone()],
            fingerprint: "copy".into(),
        };
        let (manifest, mut prepared) =
            model_history::prepare_manifest(&[message], &layout, &plan).unwrap();
        assert_eq!(manifest[0].source, source);
        let choice = prepared.suppress_copy(&source, &event).unwrap();
        assert_eq!(choice, suppress);
        let text = model_history::summary_event(event.clone(), choice, None)
            .unwrap()
            .unwrap();
        assert_eq!(text.contains("/original-copy.txt"), !suppress);
        assert!(text.contains("accepted-version"));
    }
}

#[test]
fn only_the_input_rows_of_a_composite_projected_message_are_covered() {
    let source = |scope: &str, id: &str| SourceRef {
        scope: scope.into(),
        id: id.into(),
        version: "1".into(),
    };
    let context = source("context:turn", "projected");
    let input = source("input:turn", "raw");
    let mut message = ChatMessage::user("prepared");
    for (sources, represented) in [
        (vec![context.clone(), input.clone()], true),
        (vec![input.clone(), source("input:turn", "second")], false),
        (vec![context.clone(), source("input:other", "other")], false),
        (
            vec![
                context.clone(),
                source("context:turn", "second"),
                input.clone(),
            ],
            false,
        ),
    ] {
        message.provenance = Some(history::origin("ws", "thread", "turn", "input", sources));
        assert_eq!(
            model_history::input_projection(&message).is_some(),
            represented
        );
    }
}

pub(super) fn cli_task_event(updated: bool) -> pioneer_crud::CanonicalTurnEventPayload {
    use pioneer_crud::CanonicalTurnEventPayload as Event;
    use pioneer_protocol::{
        ItemCompletedNotification, ItemUpdatedNotification, ToolCallStatus, ToolDisplayPayload,
        ToolMetadata, ToolOutputPolicySnapshot, ToolOutputSummary, ToolStoragePayload, TurnItem,
    };
    use serde_json::json;

    let arguments = json!({"taskId":"cli-argument-marker"});
    let task = json!({"answer":"cli-result-marker"});
    let metadata = ToolMetadata::from_json(json!({
        "arguments":arguments,
        "taskResult":task,
        "result":{"structuredContent":task,"isError":false},
        "serverName":"cli-server-marker"
    }));
    let item = TurnItem::DynamicToolCall {
        id: "native-id".into(),
        tool_name: "task_wait".into(),
        arguments: json!({"nativeItemId":"native-id","taskId":"cli-argument-marker"}),
        status: ToolCallStatus::Completed,
        execution_class: Default::default(),
        recovery_policy: None,
        output_policy: ToolOutputPolicySnapshot::for_external_runtime_tool_name("task_wait"),
        display: ToolDisplayPayload::Summary(ToolOutputSummary {
            title: "Task response".into(),
            lines: vec!["display-only".into()],
            metadata: metadata.clone(),
            truncated: false,
        }),
        storage: ToolStoragePayload::Metadata { metadata },
        recovery: None,
        success: Some(true),
        outcome: None,
        observation: None,
    };
    if updated {
        Event::ItemUpdated(ItemUpdatedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            item,
        })
    } else {
        Event::ItemCompleted(ItemCompletedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            item,
        })
    }
}

#[test]
fn cli_tool_metadata_is_shared_before_rendering_both_model_views() {
    for updated in [false, true] {
        let event = cli_task_event(updated);
        let wire = serde_json::to_string(&event).unwrap();
        let original = history::legacy_event_message(event.clone())
            .unwrap()
            .unwrap();
        assert_eq!(original.content.matches("cli-argument-marker").count(), 3);
        assert_eq!(original.content.matches("cli-result-marker").count(), 4);
        let provider = history::event_message(event.clone()).unwrap().unwrap();
        let summary = model_history::summary_event(event.clone(), false, None)
            .unwrap()
            .unwrap();
        assert_eq!(provider.content, summary);
        for marker in [
            "cli-argument-marker",
            "cli-result-marker",
            "cli-server-marker",
            "display-only",
        ] {
            assert_eq!(summary.matches(marker).count(), 1, "{marker}");
        }
        let (_, body) = summary.split_once('\n').unwrap();
        let doc: serde_json::Value = serde_json::from_str(body).unwrap();
        let item = if updated {
            assert_eq!(doc["kind"], "item_updated");
            &doc["payload"]["item"]
        } else {
            &doc
        };
        assert_eq!(item["id"], "native-id");
        assert_eq!(item["display"]["metadataFrom"], "storage.metadata");
        assert_eq!(
            item["storage"]["argumentsFrom"],
            "item.arguments except nativeItemId"
        );
        assert_eq!(
            item["storage"]["structuredContentFrom"],
            "storage.metadata.taskResult"
        );
        assert_eq!(
            item["storage"]["metadata"]["result"]["fields"]["isError"]["value"],
            false
        );
        assert_eq!(serde_json::to_string(&event).unwrap(), wire);
        let reloaded = history::event_message(serde_json::from_str(&wire).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(reloaded, provider);
    }
}

#[test]
fn hidden_display_still_folds_exact_storage_but_keeps_distinct_values_byte_exact() {
    use pioneer_crud::CanonicalTurnEventPayload as Event;
    use pioneer_protocol::{ToolDisplayPayload, TurnItem};
    for changed in [false, true] {
        let mut event = cli_task_event(false);
        let Event::ItemCompleted(completed) = &mut event else {
            unreachable!()
        };
        let TurnItem::DynamicToolCall {
            display,
            arguments,
            storage,
            ..
        } = &mut completed.item
        else {
            unreachable!()
        };
        *display = ToolDisplayPayload::Hidden;
        if changed {
            arguments["taskId"] = serde_json::json!("other-task-id");
            let pioneer_protocol::ToolStoragePayload::Metadata { metadata } = storage else {
                unreachable!()
            };
            metadata.insert(
                "taskResult",
                pioneer_protocol::ToolMetadataValue::from_json(
                    serde_json::json!({"answer":"other-result"}),
                ),
            );
        }
        let original = history::legacy_event_message(event.clone())
            .unwrap()
            .unwrap();
        let provider = history::event_message(event.clone()).unwrap().unwrap();
        let summary = model_history::summary_event(event, false, None)
            .unwrap()
            .unwrap();
        assert_eq!(provider.content, summary);
        if changed {
            assert_eq!(provider, original);
        } else {
            assert!(provider.content.len() < original.content.len());
            assert_eq!(summary.matches("cli-argument-marker").count(), 1);
            assert_eq!(summary.matches("cli-result-marker").count(), 1);
        }
    }
}

pub(super) fn search_event() -> pioneer_crud::CanonicalTurnEventPayload {
    use pioneer_protocol::{
        ToolDisplayPayload, ToolMetadata, ToolOutputSummary, ToolStoragePayload,
    };
    use serde_json::json;
    let metadata = ToolMetadata::from_json(json!({
        "query": "search-query-marker", "resultCount": 1, "provider": "search-provider-marker",
        "results": [{"rank": 1, "title": "search-title-marker", "url": "https://example.org",
                     "snippet": "search-result-marker", "source": "example.org",
                     "favicon": "search-icon-marker", "published_at": "2026-03-01"}]
    }));
    let summary = ToolOutputSummary {
        title: pioneer_tools::web_search_title(Some("search-query-marker"), 1),
        lines: vec!["search-query-marker".into(), "extra-line-marker".into()],
        metadata: metadata.clone(),
        truncated: false,
    };
    pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(
        pioneer_protocol::ItemCompletedNotification {
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            item: pioneer_protocol::TurnItem::WebSearch {
                id: "search".into(),
                tool_name: "web_search".into(),
                arguments: json!({"query":"search-query-marker"}),
                status: pioneer_protocol::ToolCallStatus::Completed,
                recovery_policy: None,
                recovery: None,
                outcome: None,
                observation: None,
                output_policy: pioneer_protocol::ToolOutputPolicySnapshot::for_tool_name(
                    "web_search",
                ),
                display: ToolDisplayPayload::Summary(summary.clone()),
                storage: ToolStoragePayload::Summary(summary),
                query: Some("search-query-marker".into()),
                provider: Some("search-provider-marker".into()),
                took_ms: None,
                result_count: Some(1),
                success: Some(true),
                results: pioneer_tools::web_search_results_from_metadata(&metadata),
            },
        },
    )
}

fn shared_tool_history(event: &pioneer_crud::CanonicalTurnEventPayload) -> String {
    let wire = serde_json::to_vec(event).unwrap();
    let provider = history::event_message(event.clone()).unwrap().unwrap();
    let summary = model_history::summary_event(serde_json::from_slice(&wire).unwrap(), false, None)
        .unwrap()
        .unwrap();
    assert_eq!(provider.content, summary);
    if let pioneer_crud::CanonicalTurnEventPayload::ItemCompleted(record) = event {
        let source = SourceRef {
            scope: format!("item:{}", record.turn_id),
            id: record.item.item_id().into(),
            version: "item-revision:1".into(),
        };
        let restored = model_history::observation_event(
            &record.workspace_id,
            &record.thread_id,
            &source,
            &serde_json::to_string(&record.item).unwrap(),
        )
        .unwrap();
        assert_eq!(
            model_history::summary_event(restored, false, None)
                .unwrap()
                .as_deref(),
            Some(summary.as_str())
        );
    }
    assert_eq!(serde_json::to_vec(event).unwrap(), wire);
    summary
}

#[test]
fn search_keeps_complete_results_once_and_preserves_a_distinct_projection() {
    use pioneer_crud::CanonicalTurnEventPayload as Event;
    let event = search_event();
    let text = shared_tool_history(&event);
    for marker in [
        "search-query-marker",
        "search-title-marker",
        "search-result-marker",
        "search-icon-marker",
        "search-provider-marker",
        "extra-line-marker",
        "2026-03-01",
    ] {
        assert_eq!(text.matches(marker).count(), 1, "{marker}");
    }
    let Event::ItemCompleted(mut record) = event else {
        unreachable!()
    };
    let pioneer_protocol::TurnItem::WebSearch {
        results, arguments, ..
    } = &mut record.item
    else {
        unreachable!()
    };
    results[0].snippet = "distinct-snippet".into();
    arguments["query"] = serde_json::json!("different-query");
    let text = shared_tool_history(&Event::ItemCompleted(record));
    for marker in [
        "search-result-marker",
        "distinct-snippet",
        "different-query",
        "search-query-marker",
    ] {
        assert!(text.contains(marker), "{marker}");
    }
}

#[test]
fn cli_search_keeps_ordered_batch_and_action_for_each_event_kind() {
    use pioneer_crud::CanonicalTurnEventPayload as Event;
    use pioneer_protocol::{ToolDisplayPayload, ToolMetadata, ToolStoragePayload, TurnItem};
    use serde_json::json;
    let Event::ItemCompleted(mut record) = search_event() else {
        unreachable!()
    };
    let TurnItem::WebSearch {
        arguments,
        display,
        storage,
        results,
        ..
    } = &mut record.item
    else {
        unreachable!()
    };
    let queries = json!(["search-query-marker", "second-query"]);
    *arguments = json!({"query":"search-query-marker", "queries":queries,
        "url":"url-marker","pattern":"pattern-marker","action":{
        "type":"search","query":"search-query-marker", "queries":queries,"extra":"action-marker",
        "url":"url-marker","pattern":"pattern-marker"
    }});
    let ToolDisplayPayload::Summary(summary) = display else {
        unreachable!()
    };
    summary.metadata = ToolMetadata::from_json(arguments.clone());
    *storage = ToolStoragePayload::Summary(summary.clone());
    arguments["nativeItemId"] = json!("search");
    results.clear();
    for kind in ["item_started", "item_updated", "item_completed"] {
        let event: Event = serde_json::from_value(json!({"kind":kind,"payload":record})).unwrap();
        let text = shared_tool_history(&event);
        for marker in [
            "search-query-marker",
            "second-query",
            "action-marker",
            "extra-line-marker",
            "url-marker",
            "pattern-marker",
        ] {
            assert_eq!(text.matches(marker).count(), 1, "{kind} {marker}");
        }
        assert!(text.find("search-query-marker").unwrap() < text.find("second-query").unwrap());
        if kind != "item_completed" {
            assert!(text.contains(kind));
        }
    }
}

#[test]
fn dynamic_shell_uses_the_command_renderer_without_losing_status_or_tool_identity() {
    use pioneer_crud::CanonicalTurnEventPayload as Event;
    use pioneer_protocol::{ToolStoragePayload, TurnItem};
    let Event::ItemCompleted(mut record) = cli_task_event(false) else {
        unreachable!()
    };
    let TurnItem::DynamicToolCall {
        tool_name,
        display,
        storage,
        output_policy,
        ..
    } = &mut record.item
    else {
        unreachable!()
    };
    let TurnItem::CommandExecution {
        display: out,
        storage: saved,
        output_policy: policy,
        ..
    } = historical_command_fixture("one-shell-output")
    else {
        unreachable!()
    };
    *tool_name = "custom-shell".into();
    *display = out;
    *storage = saved;
    *output_policy = policy;
    let ToolStoragePayload::Shell { stderr, .. } = storage else {
        unreachable!()
    };
    *stderr = Some("separate-diagnostic".into());
    let text = shared_tool_history(&Event::ItemCompleted(record));
    for marker in [
        "one-shell-output",
        "separate-diagnostic",
        "custom-shell",
        "cli-argument-marker",
    ] {
        assert_eq!(text.matches(marker).count(), 1, "{marker}");
    }
    let doc: serde_json::Value = serde_json::from_str(text.split_once('\n').unwrap().1).unwrap();
    assert_eq!(doc["type"], "dynamicToolCall");
    assert_eq!(doc["result"]["representations"][0]["exitCode"], 0);
}

#[test]
fn failed_dynamic_tool_keeps_distinct_diagnostics_and_only_matching_aliases_are_removed() {
    use pioneer_crud::CanonicalTurnEventPayload as Event;
    use pioneer_protocol::{ToolDisplayPayload, ToolMetadata, ToolStoragePayload, TurnItem};
    use serde_json::json;
    let Event::ItemCompleted(mut record) = cli_task_event(false) else {
        unreachable!()
    };
    let TurnItem::DynamicToolCall {
        display,
        storage,
        status,
        success,
        ..
    } = &mut record.item
    else {
        unreachable!()
    };
    *status = pioneer_protocol::ToolCallStatus::Failed;
    *success = Some(false);
    let ToolDisplayPayload::Summary(summary) = display else {
        unreachable!()
    };
    summary.lines = vec!["error-marker".into(), "other-diagnostic".into()];
    summary.metadata = ToolMetadata::from_json(json!({
        "source":"mcp", "error":{"message":"error-marker"},
        "mcp":{"serverName":"server-marker","server_name":"server-marker",
               "rawToolName":"canonical-name","raw_tool_name":"different-name",
               "duration_ms":72391}, "durationMs":72391,"duration_ms":72391
    }));
    *storage = ToolStoragePayload::Metadata {
        metadata: summary.metadata.clone(),
    };
    let text = shared_tool_history(&Event::ItemCompleted(record));
    for marker in [
        "error-marker",
        "other-diagnostic",
        "server-marker",
        "canonical-name",
        "different-name",
        "72391",
        "failed",
    ] {
        assert_eq!(text.matches(marker).count(), 1, "{marker}");
    }
}

#[test]
fn other_tool_items_share_only_exact_fields_and_keep_channel_specific_data() {
    use pioneer_protocol::{ToolMetadata, ToolOutputPolicySnapshot};
    use serde_json::json;
    for (kind, name, key, value, marker) in [
        (
            "fileChange",
            "apply_patch",
            "changedFiles",
            json!(["file-marker"]),
            "file-marker",
        ),
        (
            "webFetch",
            "web_fetch",
            "url",
            json!("fetch-marker"),
            "fetch-marker",
        ),
        (
            "download",
            "download",
            "path",
            json!("path-marker"),
            "path-marker",
        ),
    ] {
        let args = json!({(key):value});
        let mut stored = args.clone();
        stored["extra"] = json!("storage-only");
        let mut item = json!({
            "type":kind, "id":"call", "toolName":name, "arguments":args,
            "status":"completed", "outputPolicy":ToolOutputPolicySnapshot::for_tool_name(name),
            "display":{"kind":"summary","title":"display-only", "truncated":false,
                "lines":if kind == "fileChange" {value.clone()} else {json!([])},
                "metadata":ToolMetadata::from_json(args.clone())},
            "storage":{"kind":"metadata", "metadata":ToolMetadata::from_json(stored)}
        });
        item[key] = value;
        let event = serde_json::from_value(json!({"kind":"item_completed","payload":{
            "workspace_id":"ws","thread_id":"thread","turn_id":"turn","item":item
        }}))
        .unwrap();
        let text = shared_tool_history(&event);
        for expected in [marker, "storage-only", "display-only"] {
            assert_eq!(text.matches(expected).count(), 1, "{kind} {expected}");
        }
    }
}

#[pioneer_postgres_test::postgres_test]
async fn frozen_cli_event_authenticates_both_formats_and_replays_the_shared_view() {
    for event in [cli_task_event(false), search_event()] {
        assert_frozen_tool_history(event).await;
    }
}

async fn assert_frozen_tool_history(event: pioneer_crud::CanonicalTurnEventPayload) {
    use pioneer_compaction::frozen::FrozenMessageRef;
    use sha2::{Digest, Sha256};
    let f =
        fixture_with_canonical_payload(serde_json::to_string(&event).unwrap(), vec![], true, false)
            .await;
    let source = f
        .store
        .compaction_source_page("ws", "thread", "turn", PagedSource::Event, 0)
        .await
        .unwrap()
        .entries
        .remove(0)
        .reference;
    let original = history::legacy_event_message(event.clone())
        .unwrap()
        .unwrap();
    let current = history::event_message(event).unwrap().unwrap();
    let cold = f
        .runner
        .render_source("thread", &source, None, None)
        .await
        .unwrap();
    assert_eq!(current.content, cold);
    let mut reference = FrozenMessageRef {
        source_aliases: vec![],
        ambiguous_input_aliases: vec![],
        publication_aliases: None,
        logical_turn_id: None,
        source_thread: "thread".into(),
        context_thread: None,
        unit_id: "cli-unit".into(),
        sources: vec![source],
        inherited: false,
        complete: true,
        protected_input: false,
        wire_sha256: String::new(),
        replay_source: None,
        tool_item_id: None,
        tool_call_id: None,
        tool_name: None,
        event_input_role: None,
    };
    for wire in [&original, &current] {
        reference.wire_sha256 = hex::encode(Sha256::digest(serde_json::to_vec(wire).unwrap()));
        let literal = frozen::restore_entries_page_for_test(
            &f.store,
            "ws",
            std::slice::from_ref(&reference),
            false,
        )
        .await
        .unwrap()
        .remove(0)
        .unwrap();
        assert_eq!(literal.content, wire.content);
        let restored = frozen::restore_reference_for_test(&f.store, "ws", &reference)
            .await
            .unwrap();
        assert_eq!(restored.content, current.content);
        assert_eq!(
            restored.provenance.unwrap().sources[0].id,
            reference.sources[0].id
        );
    }
    reference.wire_sha256 = "0".repeat(64);
    assert!(
        frozen::restore_reference_for_test(&f.store, "ws", &reference)
            .await
            .is_err()
    );
}
