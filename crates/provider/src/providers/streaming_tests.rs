//! In-memory wire regressions. These use the production decoders without HTTP,
//! servers, model inference or credentials.
use super::*;
use crate::{ProviderTermination, StreamChunk};
use anyhow::Result;
use bytes::Bytes;
use futures_util::{StreamExt, stream, stream::BoxStream};
use serde_json::json;

fn wire(value: serde_json::Value) -> String {
    format!("data: {value}\n\n")
}

fn fragmented(wire: &str) -> BoxStream<'static, Result<Bytes>> {
    Box::pin(stream::iter(
        wire.as_bytes()
            .iter()
            .map(|byte| Ok(Bytes::copy_from_slice(&[*byte])))
            .collect::<Vec<_>>(),
    ))
}

fn chat_decoders(wire: &str) -> Vec<BoxStream<'static, Result<StreamChunk>>> {
    vec![
        OpenAiProvider::decode_stream(fragmented(wire)),
        AzureOpenAiProvider::decode_stream(fragmented(wire)),
        OpenRouterProvider::decode_stream(fragmented(wire)),
        ChatCompletionsApiCompatibleProvider::decode_stream(
            fragmented(wire),
            "fixture".into(),
            false,
        ),
        GlmProvider::decode_stream(fragmented(wire)),
        CopilotProvider::decode_stream(fragmented(wire)),
        TelnyxProvider::decode_stream(fragmented(wire)),
    ]
}

#[tokio::test]
async fn anthropic_preserves_initial_block_payload_and_cumulative_terminal_usage() {
    let input = "event: ping\ndata: {\"type\":\"ping\"}\n\n".to_owned()
        + &wire(
            json!({"type":"message_start","message":{"usage":{"input_tokens":3,"cache_creation_input_tokens":0,"cache_read_input_tokens":0}}}),
        )
        + &wire(
            json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"initial reasoning"}}),
        )
        + &wire(json!({"type":"content_block_stop","index":0}))
        + &wire(
            json!({"type":"content_block_start","index":1,"content_block":{"type":"text","text":"initial text"}}),
        )
        + &wire(
            json!({"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":" delta"}}),
        )
        + "event: ping\ndata: {\"type\":\"ping\"}\n\n"
        + &wire(json!({"type":"content_block_stop","index":1}))
        + &wire(
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}),
        )
        + &wire(json!({"type":"message_stop"}));
    let chunks = AnthropicProvider::decode_stream(fragmented(&input))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        chunks
            .iter()
            .map(|chunk| chunk.delta.as_str())
            .collect::<String>(),
        "initial text delta"
    );
    assert_eq!(
        chunks
            .iter()
            .filter_map(|chunk| chunk.reasoning_delta.as_deref())
            .collect::<String>(),
        "initial reasoning"
    );
    assert!(chunks.iter().any(|chunk| {
        chunk
            .usage
            .as_ref()
            .is_some_and(|usage| usage.output_tokens == Some(5))
    }));
    assert_eq!(
        chunks.last().unwrap().termination,
        Some(ProviderTermination::Complete)
    );
}

#[tokio::test]
async fn all_chat_decoders_preserve_interleaved_calls_utf8_and_late_usage() {
    // Azure can precede the chunks with a content-filter annotation.
    let mut input = wire(json!({"object":"","choices":[],"prompt_filter_results":[]}));
    input += &wire(
        json!({"object":"chat.completion.chunk","choices":[{"delta":{"content":"Привет 🌍", "reasoning_content":"trace"}}]}),
    );
    input += &wire(
        json!({"object":"chat.completion","choices":[{"delta":{"tool_calls":[
            {"index":1,"id":"b","function":{"name":"second","arguments":"{\"x\":"}},
            {"index":0,"id":"a","function":{"name":"first","arguments":"{"}}
        ]}}]}),
    );
    input += &wire(json!({"choices":[{"delta":{"tool_calls":[
        {"index":0,"function":{"arguments":"\"y\":2}"}},
        {"index":1,"function":{"arguments":"1}"}}
    ]},"finish_reason":"tool_calls"}]}));
    input += &wire(json!({"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":7}}));
    input += ": OPENROUTER PROCESSING\n\ndata: [DONE]\n\n";
    for decoder in chat_decoders(&input) {
        let chunks = decoder
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            chunks.iter().map(|c| c.delta.as_str()).collect::<String>(),
            "Привет 🌍"
        );
        let calls = chunks
            .iter()
            .flat_map(|c| &c.tool_calls)
            .collect::<Vec<_>>();
        assert_eq!(calls.len(), 2);
        assert_eq!(
            (&calls[0].id, &calls[1].id),
            (&"a".to_owned(), &"b".to_owned())
        );
        assert_eq!(calls[0].arguments, "{\"y\":2}");
        assert_eq!(calls[1].arguments, "{\"x\":1}");
        assert!(
            chunks
                .iter()
                .any(|c| c.usage.as_ref().is_some_and(|u| u.output_tokens == Some(7)))
        );
        assert_eq!(
            chunks.last().unwrap().termination,
            Some(ProviderTermination::ToolCalls)
        );
    }
}

#[tokio::test]
async fn all_chat_decoders_reject_empty_partial_and_aborted_terminal_frames() {
    use crate::failure::classify_stream_error;
    use pioneer_protocol::ProviderFailureClass::{ResponseProtocol, StreamTruncated};

    let finish = wire(json!({"choices":[{"delta":{},"finish_reason":"stop"}]}));
    let named_done = "event: chat.completion.chunk\ndata: [DONE]\n\n";
    for (input, expected) in [
        (String::new(), StreamTruncated),
        (
            wire(json!({"choices":[{"delta":{"content":"partial"}}]})),
            StreamTruncated,
        ),
        (finish.clone(), StreamTruncated),
        ("data: [DONE]\n\n".into(), StreamTruncated),
        ("data: [DONE]\n".into(), StreamTruncated),
        ("data: {\"choices\":".into(), StreamTruncated),
        (named_done.into(), ResponseProtocol),
        (finish + named_done, ResponseProtocol),
    ] {
        for decoder in chat_decoders(&input) {
            let chunks = decoder.collect::<Vec<_>>().await;
            let error = chunks.last().unwrap().as_ref().unwrap_err();
            let facts = classify_stream_error(error)
                .or_else(|| {
                    crate::Provider::classify_failure(&OpenRouterProvider::new("fixture"), error)
                })
                .unwrap();
            assert_eq!(facts.class, expected, "{input}");
            assert!(
                !chunks.iter().any(|c| c.as_ref().is_ok_and(|c| c.is_final)),
                "{input}"
            );
        }
    }
}

#[tokio::test]
async fn protocol_failures_remain_distinct_from_truncation_across_wire_formats() {
    use crate::failure::classify_stream_error;
    use pioneer_protocol::ProviderFailureClass;

    for (wire, expected) in [
        (
            "event: unknown\ndata: {\"choices\":[]}\n\n",
            ProviderFailureClass::ResponseProtocol,
        ),
        (
            "event: error\ndata: [DONE]\n\n",
            ProviderFailureClass::ResponseProtocol,
        ),
        (
            "data: {invalid}\n\n",
            ProviderFailureClass::ResponseProtocol,
        ),
        (
            "data: {\"type\":\"error\",\"error\":{\"code\":400,\"message\":\"invalid request\"},\"choices\":[}\n\n",
            ProviderFailureClass::ResponseProtocol,
        ),
        (
            ": heartbeat only\n\n",
            ProviderFailureClass::StreamTruncated,
        ),
    ] {
        let mut decoders = chat_decoders(wire);
        decoders.push(GeminiProvider::decode_stream(fragmented(wire)));
        for decoder in decoders {
            let chunks = decoder.collect::<Vec<_>>().await;
            let error = chunks.last().unwrap().as_ref().unwrap_err();
            let class = classify_stream_error(error)
                .or_else(|| {
                    crate::Provider::classify_failure(&OpenRouterProvider::new("fixture"), error)
                })
                .unwrap()
                .class;
            assert_eq!(class, expected, "{wire}");
            assert!(
                !chunks
                    .iter()
                    .any(|chunk| chunk.as_ref().is_ok_and(|chunk| chunk.is_final))
            );
        }
    }

    for (wire, expected) in [
        (
            "event: ping\ndata: {\"type\":\"ping\"}\n\n",
            ProviderFailureClass::StreamTruncated,
        ),
        (
            "event: ping\ndata: {\"type\":\"message_stop\"}\n\n",
            ProviderFailureClass::ResponseProtocol,
        ),
        (
            "data: {\"type\":\"ping\",\"usage\":{}}\n\n",
            ProviderFailureClass::ResponseProtocol,
        ),
        (
            "data: {\"type\":\"unknown\",\"delta\":{\"text\":\"lost\"}}\n\n",
            ProviderFailureClass::ResponseProtocol,
        ),
    ] {
        let chunks = AnthropicProvider::decode_stream(fragmented(wire))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(chunks.len(), 1);
        assert_eq!(
            classify_stream_error(chunks[0].as_ref().unwrap_err())
                .unwrap()
                .class,
            expected
        );
    }

    for (wire, expected) in [
        ("\n\nnot-json\n", ProviderFailureClass::ResponseProtocol),
        (
            "\n\n{\"done\":false}\n",
            ProviderFailureClass::StreamTruncated,
        ),
    ] {
        let chunks = OllamaProvider::decode_stream(fragmented(wire))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(chunks.len(), 1);
        assert_eq!(
            classify_stream_error(chunks[0].as_ref().unwrap_err())
                .unwrap()
                .class,
            expected
        );
    }
}

#[tokio::test]
async fn explicit_unknown_events_cannot_disappear_between_valid_frames() {
    use crate::failure::classify_stream_error;
    use pioneer_protocol::ProviderFailureClass::ResponseProtocol;

    let unknown = wire(json!({"type":"future.output_text.delta","delta":"lost"}));
    let chat_start =
        wire(json!({"type":"chat.completion.chunk","choices":[{"delta":{"content":"visible"}}]}));
    let chat_end = wire(json!({"choices":[{"delta":{},"finish_reason":"stop"}]}))
        + ": heartbeat\n\n"
        + &wire(json!({"choices":[],"usage":{"completion_tokens":1}}))
        + "data: [DONE]\n\n";
    let gemini_start = wire(json!({"candidates":[{"content":{"parts":[{"text":"visible"}]}}]}));
    let gemini_end = wire(
        json!({"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"candidatesTokenCount":1}}),
    );
    for event_name in ["", "event: message\n"] {
        let chat = format!("{chat_start}{event_name}{unknown}{chat_end}");
        let gemini = format!("{gemini_start}{event_name}{unknown}{gemini_end}");
        let mut decoders = chat_decoders(&chat);
        decoders.push(GeminiProvider::decode_stream(fragmented(&gemini)));
        for decoder in decoders {
            let chunks = decoder.collect::<Vec<_>>().await;
            assert_eq!(chunks[0].as_ref().unwrap().delta, "visible");
            let error = chunks[1].as_ref().unwrap_err();
            let facts = classify_stream_error(error)
                .or_else(|| {
                    crate::Provider::classify_failure(&OpenRouterProvider::new("fixture"), error)
                })
                .unwrap();
            assert_eq!(facts.class, ResponseProtocol);
            assert_eq!(chunks.len(), 2);
        }

        let foreign_object = wire(json!({"object":"response.output_text.delta","delta":"lost"}));
        let chat = format!("{chat_start}{event_name}{foreign_object}{chat_end}");
        for decoder in chat_decoders(&chat) {
            let chunks = decoder.collect::<Vec<_>>().await;
            assert_eq!(chunks.len(), 2);
            assert_eq!(chunks[0].as_ref().unwrap().delta, "visible");
            let error = chunks[1].as_ref().unwrap_err();
            let facts = classify_stream_error(error)
                .or_else(|| {
                    crate::Provider::classify_failure(&OpenRouterProvider::new("fixture"), error)
                })
                .unwrap();
            assert_eq!(facts.class, ResponseProtocol);
        }
    }

    let data = "{\"message\":{\"content\":\"visible\"}}\n{\"type\":\"future.output_text.delta\",\"delta\":\"lost\"}\n{\"done\":true}\n";
    let chunks = OllamaProvider::decode_stream(fragmented(data))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(chunks[0].as_ref().unwrap().delta, "visible");
    assert_eq!(
        classify_stream_error(chunks[1].as_ref().unwrap_err())
            .unwrap()
            .class,
        ResponseProtocol
    );
    assert_eq!(chunks.len(), 2);
}

#[tokio::test]
async fn named_errors_use_typed_payloads_and_skip_large_unknown_metadata() {
    use crate::failure::classify_stream_error;
    use pioneer_protocol::ProviderFailureClass::{Provider5xx, ResponseProtocol};
    // Large unknown fields are skipped by the native DTO. Feed the bounded
    // body as one read to avoid one test allocation per input byte.
    let metadata = "0,".repeat(256 * 1024);
    let native = r#"{"code":503,"message":"synthetic"}"#;
    let input =
        format!("event: error\ndata: {{\"error\":{native},\"metadata\":[{metadata}0]}}\n\n");
    let bytes = || stream::iter([Ok(Bytes::copy_from_slice(input.as_bytes()))]).boxed();
    let mut decoders = vec![
        OpenAiProvider::decode_stream(bytes()),
        GeminiProvider::decode_stream(bytes()),
    ];
    for (event, json_type) in [("error", ""), ("message", r#""type":"error","#)] {
        let nested = format!(
            "event: {event}\ndata: {{{json_type}\"choices\":[{{\"error\":{native}}}],\"metadata\":[{metadata}0]}}\n\n"
        );
        decoders.push(OpenRouterProvider::decode_stream(
            stream::iter([Ok(Bytes::from(nested))]).boxed(),
        ));
    }
    for decoder in decoders {
        let chunks = decoder.collect::<Vec<_>>().await;
        assert_eq!(chunks.len(), 1);
        let error = chunks[0].as_ref().unwrap_err();
        let facts = classify_stream_error(error)
            .or_else(|| {
                crate::Provider::classify_failure(&OpenRouterProvider::new("fixture"), error)
            })
            .unwrap();
        assert_eq!(facts.class, Provider5xx);
    }

    for frame in [
        "event: error\ndata: {}\n\n",
        "data: {\"type\":\"error\"}\n\n",
        "data: {\"type\":\"error\",\"error\":{}}\n\n",
        "data: {\"type\":\"error\",\"error\":{\"message\":\" \", \"code\":true}}\n\n",
        "event: message\ndata: {\"type\":\"error\",\"error\":null}\n\n",
    ] {
        let chat = wire(json!({"choices":[{"delta":{"content":"visible"}}]}))
            + frame
            + &wire(json!({"choices":[{"delta":{},"finish_reason":"stop"}]}))
            + "data: [DONE]\n\n";
        let gemini = wire(json!({"candidates":[{"content":{"parts":[{"text":"visible"}]}}]}))
            + frame
            + &wire(json!({"candidates":[{"finishReason":"STOP"}]}));
        let mut decoders = chat_decoders(&chat);
        decoders.push(GeminiProvider::decode_stream(fragmented(&gemini)));
        for decoder in decoders {
            let chunks = decoder.collect::<Vec<_>>().await;
            assert_eq!(chunks.len(), 2, "{frame}");
            assert_eq!(chunks[0].as_ref().unwrap().delta, "visible");
            let error = chunks[1].as_ref().unwrap_err();
            let facts = classify_stream_error(error)
                .or_else(|| {
                    crate::Provider::classify_failure(&OpenRouterProvider::new("fixture"), error)
                })
                .unwrap();
            assert_eq!(facts.class, ResponseProtocol, "{frame}");
        }
    }

    let chat = wire(json!({"object":"error","error":{"code":503,"message":"synthetic"}}));
    for decoder in chat_decoders(&chat) {
        let chunks = decoder.collect::<Vec<_>>().await;
        assert_eq!(chunks.len(), 1);
        let error = chunks[0].as_ref().unwrap_err();
        let facts = classify_stream_error(error)
            .or_else(|| {
                crate::Provider::classify_failure(&OpenRouterProvider::new("fixture"), error)
            })
            .unwrap();
        assert_eq!(facts.class, Provider5xx);
        assert!(facts.http_status.is_none());
    }
}

#[tokio::test]
async fn all_chat_decoders_do_not_hide_native_error_after_finish() {
    use pioneer_protocol::ProviderFailureClass::{Provider5xx, ProviderRejected, ResponseProtocol};

    let finish = wire(json!({"choices":[{"delta":{},"finish_reason":"stop"}]}));
    let choices = json!([{"delta":{"content":"private late text"}}]);
    for (frame, expected) in [
        (
            json!({"type":"error","error":{"code":503,"type":"server_error","message":"private credential and payload"}}),
            Provider5xx,
        ),
        (
            json!({
                "type":"error",
                "id":"gen-late",
                "usage":{"completion_tokens":9},
                "error":{"code":400,"message":"private upstream rejection"},
                "choices":choices,
            }),
            ProviderRejected,
        ),
        (
            json!({
                "choices":[{"delta":null}],
                "type":"error",
                "id":"gen-late",
                "usage":{"completion_tokens":9},
                "error":{"code":400,"message":"invalid request"},
            }),
            ProviderRejected,
        ),
        (json!({"choices":[{"delta":null}]}), ResponseProtocol),
        (json!({"choices":choices}), ResponseProtocol),
    ] {
        let reported_usage = frame.get("usage").is_some();
        let input = finish.clone() + &wire(frame) + "data: [DONE]\n\n";
        for decoder in chat_decoders(&input) {
            let chunks = decoder.collect::<Vec<_>>().await;
            let error = chunks.last().unwrap().as_ref().unwrap_err();
            let facts = crate::failure::classify_stream_error(error)
                .or_else(|| {
                    crate::Provider::classify_failure(&OpenRouterProvider::new("fixture"), error)
                })
                .unwrap();
            assert_eq!(facts.class, expected);
            assert!(facts.http_status.is_none());
            assert!(!format!("{error:?}").contains("private"));
            assert!(
                !chunks
                    .iter()
                    .any(|c| { c.as_ref().is_ok_and(|c| c.is_final || !c.delta.is_empty()) })
            );
            if reported_usage {
                assert!(chunks.iter().any(|c| {
                    c.as_ref().is_ok_and(|c| {
                        c.usage.as_ref().is_some_and(|usage| {
                            usage.generation_id.as_deref() == Some("gen-late")
                                && usage.output_tokens == Some(9)
                        })
                    })
                }));
            }
        }
    }
}

#[tokio::test]
async fn repeated_terminal_usage_reason_is_allowed_but_changed_reason_is_rejected() {
    for reason in ["stop", "error"] {
        let input = wire(json!({"choices":[{"delta":{},"finish_reason":"stop"}]}))
            + &wire(
                json!({"choices":[{"delta":{"content":""},"finish_reason":reason}],"usage":{"completion_tokens":7}}),
            )
            + "data: [DONE]\n\n";
        for decoder in chat_decoders(&input) {
            let chunks = decoder.collect::<Vec<_>>().await;
            if reason == "stop" {
                assert!(chunks.iter().all(Result::is_ok));
                assert!(chunks.last().unwrap().as_ref().unwrap().is_final);
            } else {
                assert!(chunks.iter().any(Result::is_err));
                assert!(
                    !chunks
                        .iter()
                        .any(|chunk| chunk.as_ref().is_ok_and(|chunk| chunk.is_final))
                );
            }
        }
    }
}

#[tokio::test]
async fn anthropic_native_error_has_safe_structured_cause_before_and_after_partial_call() {
    for prefix in [
        String::new(),
        wire(json!({"type":"message_start","message":{"usage":{"input_tokens":3}}}))
            + &wire(
                json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t","name":"write","input":{}}}),
            )
            + &wire(
                json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"x\":"}}),
            ),
    ] {
        let input = prefix
            + "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"credential=secret payload\"}}\n\n";
        let chunks = AnthropicProvider::decode_stream(fragmented(&input))
            .collect::<Vec<_>>()
            .await;
        let error = chunks.iter().find_map(|c| c.as_ref().err()).unwrap();
        assert_eq!(
            crate::failure::anthropic_stream_error(error),
            Some(crate::failure::AnthropicStreamError::Overloaded)
        );
        let classification = crate::failure::classify_stream_error(error).unwrap();
        assert_eq!(
            classification.provider_code.as_deref(),
            Some("overloaded_error")
        );
        assert_eq!(
            classification.class,
            pioneer_protocol::ProviderFailureClass::Provider5xx
        );
        assert!(!format!("{error:?} {error}").contains("secret"));
        assert!(!chunks.iter().any(|c| {
            c.as_ref()
                .is_ok_and(|c| c.is_final || !c.tool_calls.is_empty())
        }));
    }
    use pioneer_protocol::ProviderFailureClass::{ProviderRejected, ResponseProtocol};
    for (payload, expected) in [
        (json!({}), ResponseProtocol),
        (json!({"type":" ","message":" "}), ResponseProtocol),
        (json!({"type":"future_error"}), ProviderRejected),
    ] {
        let input = wire(json!({"type":"error","error":payload}));
        let chunks = AnthropicProvider::decode_stream(fragmented(&input))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(chunks.len(), 1);
        assert_eq!(
            crate::failure::classify_stream_error(chunks[0].as_ref().unwrap_err())
                .unwrap()
                .class,
            expected
        );
    }
    for (frame, expected) in [
        (
            "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"secret rejection\"},\"delta\":[]}\n\n",
            ProviderRejected,
        ),
        (
            "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\"},\"content_block\":{\"type\":\"tool_use\",\"id\":\"t\",\"name\":\"write\",\"input\":{}},\"delta\":{\"text\":\"lost\"}}\n\n",
            ProviderRejected,
        ),
        (
            "event: message_delta\ndata: {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\"},\"delta\":[]}\n\n",
            ResponseProtocol,
        ),
        (
            "event: error\ndata: {\"type\":\"message_delta\",\"error\":{\"type\":\"invalid_request_error\"}}\n\n",
            ResponseProtocol,
        ),
        (
            "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\"},\"delta\":[}\n\n",
            ResponseProtocol,
        ),
        (
            "event: error\ndata: {\"type\":\"error\",\"error\":[\"invalid_request_error\"]}\n\n",
            ResponseProtocol,
        ),
    ] {
        let chunks = AnthropicProvider::decode_stream(fragmented(frame))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(chunks.len(), 1);
        let error = chunks[0].as_ref().unwrap_err();
        let classification = crate::failure::classify_stream_error(error).unwrap();
        assert_eq!(classification.class, expected);
        assert_eq!(classification.http_status, None);
        if expected == ProviderRejected {
            assert_eq!(
                classification.provider_code.as_deref(),
                Some("invalid_request_error")
            );
        }
        assert!(!format!("{error:#} {error:#?}").contains("secret"));
    }
}

#[tokio::test]
async fn anthropic_parallel_calls_require_closed_blocks_and_message_stop() {
    use pioneer_protocol::ProviderFailureClass::{ResponseProtocol, StreamTruncated};

    let mut input = wire(json!({"type":"message_start","message":{}}));
    let message_stop = wire(json!({"type":"message_stop"}));
    for index in 0..2 {
        input += &wire(
            json!({"type":"content_block_start","index":index,"content_block":{"type":"tool_use","id":format!("t{index}"),"name":"read","input":{}}}),
        );
    }
    let stop_with_open_blocks = format!("{input}{message_stop}");
    for index in [1, 0] {
        input += &wire(
            json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"🌍\"}"}}),
        );
        input += &wire(json!({"type":"content_block_stop","index":index}));
    }
    let stop_without_delta = format!("{input}{message_stop}");
    input += &wire(
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":7}}),
    );
    for (incomplete, expected) in [
        (stop_with_open_blocks.as_str(), ResponseProtocol),
        (stop_without_delta.as_str(), ResponseProtocol),
        (input.as_str(), StreamTruncated),
    ] {
        let chunks = AnthropicProvider::decode_stream(fragmented(incomplete))
            .collect::<Vec<_>>()
            .await;
        let error = chunks.last().unwrap().as_ref().unwrap_err();
        assert_eq!(
            crate::failure::classify_stream_error(error).unwrap().class,
            expected
        );
        assert!(!chunks.iter().any(|c| c.as_ref().is_ok_and(|c| c.is_final)));
    }
    input += &message_stop;
    let chunks = AnthropicProvider::decode_stream(fragmented(&input))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(chunks.iter().flat_map(|c| &c.tool_calls).count(), 2);
    assert_eq!(
        chunks.last().unwrap().termination,
        Some(ProviderTermination::ToolCalls)
    );
}

#[tokio::test]
async fn gemini_waits_for_late_usage_and_does_not_hide_late_error() {
    let input =
        wire(json!({"candidates":[{"content":{"parts":[{"text":"🌍"}]},"finishReason":"STOP"}]}));
    let usage = wire(json!({"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":2}}));
    let chunks = GeminiProvider::decode_stream(fragmented(&(input.clone() + &usage)))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        chunks.last().unwrap().termination,
        Some(ProviderTermination::Complete)
    );
    assert!(
        chunks
            .iter()
            .any(|c| c.usage.as_ref().is_some_and(|u| u.input_tokens == Some(4)))
    );
    let input = input
        + &wire(json!({
            "responseId":"gemini-error-fixture",
        "usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":2,"thoughtsTokenCount":0},
            "error":{"code":429,"message":"secret"},
            "candidates":[null],
        }));
    let chunks = GeminiProvider::decode_stream(fragmented(&input))
        .collect::<Vec<_>>()
        .await;
    let error = chunks.iter().find_map(|c| c.as_ref().err()).unwrap();
    assert_eq!(
        crate::failure::classify_stream_error(error).unwrap().class,
        pioneer_protocol::ProviderFailureClass::RateLimit
    );
    assert!(!format!("{error:?}").contains("secret"));
    let usage = crate::usage::error_usage(error).unwrap();
    assert_eq!(usage.generation_id.as_deref(), Some("gemini-error-fixture"));
    assert_eq!(usage.output_tokens, Some(2));
    assert!(!chunks.iter().any(|c| c.as_ref().is_ok_and(|c| c.is_final)));
}

#[tokio::test]
async fn ollama_keeps_terminal_content_and_detects_native_error_and_eof() {
    let input = format!(
        "{}\n",
        json!({"message":{"content":"🌍","thinking":"trace"},"done":true,"prompt_eval_count":4,"eval_count":2})
    );
    let chunks = OllamaProvider::decode_stream(fragmented(&input))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        chunks.iter().map(|c| c.delta.as_str()).collect::<String>(),
        "🌍"
    );
    assert_eq!(
        chunks.last().unwrap().usage.as_ref().unwrap().output_tokens,
        Some(2)
    );
    for input in [
        "{\"error\":\"secret\"}\n",
        "{\"message\":{\"content\":\"partial\"},\"done\":false}\n",
        "",
    ] {
        let chunks = OllamaProvider::decode_stream(fragmented(input))
            .collect::<Vec<_>>()
            .await;
        assert!(chunks.iter().any(Result::is_err));
        assert!(!chunks.iter().any(|c| c.as_ref().is_ok_and(|c| c.is_final)));
    }
}

struct PendingWire {
    prefix: Option<Bytes>,
    dropped: Option<tokio::sync::oneshot::Sender<()>>,
}
impl futures_util::Stream for PendingWire {
    type Item = Result<Bytes>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match self.prefix.take() {
            Some(prefix) => std::task::Poll::Ready(Some(Ok(prefix))),
            None => std::task::Poll::Pending,
        }
    }
}
impl Drop for PendingWire {
    fn drop(&mut self) {
        if let Some(sender) = self.dropped.take() {
            let _ = sender.send(());
        }
    }
}

#[tokio::test]
async fn dropping_consumer_cancels_pending_transport_before_and_after_partial_output() {
    let chat_prefix = wire(
        json!({"choices":[{"delta":{"content":"partial","tool_calls":[{"index":0,"id":"t","function":{"name":"write","arguments":"{"}}]}}]}),
    );
    let anthropic_prefix = wire(json!({"type":"message_start"}))
        + &wire(
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"partial"}}),
        )
        + &wire(json!({"type":"content_block_stop","index":0}))
        + &wire(
            json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"t","name":"write","input":{}}}),
        )
        + &wire(
            json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{"}}),
        );
    for decoder in 0..11 {
        for has_prefix in [false, true] {
            let prefix = match decoder {
                8 => anthropic_prefix.clone(),
                9 => wire(json!({"candidates":[{"content":{"parts":[{"text":"partial"}]}}]})),
                10 => format!(
                    "{}\n",
                    json!({"message":{"content":"partial","tool_calls":[{"function":{"name":"write","arguments":{}}}]},"done":false})
                ),
                _ => chat_prefix.clone(),
            };
            let (sender, receiver) = tokio::sync::oneshot::channel();
            let input: BoxStream<'static, Result<Bytes>> = Box::pin(PendingWire {
                prefix: has_prefix.then(|| Bytes::from(prefix)),
                dropped: Some(sender),
            });
            let mut chunks = match decoder {
                0 => OpenAiProvider::decode_stream(input),
                1 => AzureOpenAiProvider::decode_stream(input),
                2 => OpenRouterProvider::decode_stream(input),
                3 => ChatCompletionsApiCompatibleProvider::decode_stream(
                    input,
                    "fixture".into(),
                    false,
                ),
                4 => GlmProvider::decode_stream(input),
                5 => CopilotProvider::decode_stream(input),
                6 => TelnyxProvider::decode_stream(input),
                7 => DeepSeekProvider::validate_stream(
                    "deepseek-reasoner".into(),
                    ChatCompletionsApiCompatibleProvider::decode_stream(
                        input,
                        "deepseek".into(),
                        true,
                    ),
                ),
                8 => AnthropicProvider::decode_stream(input),
                9 => GeminiProvider::decode_stream(input),
                _ => OllamaProvider::decode_stream(input),
            };
            if has_prefix {
                tokio::time::timeout(std::time::Duration::from_secs(1), async {
                    loop {
                        if chunks.next().await.unwrap().unwrap().delta == "partial" {
                            break;
                        }
                    }
                })
                .await
                .unwrap();
            }
            drop(chunks);
            tokio::time::timeout(std::time::Duration::from_secs(1), receiver)
                .await
                .unwrap()
                .unwrap();
        }
    }
}

#[tokio::test]
async fn ollama_distinct_no_id_calls_across_frames_remain_distinct_even_if_identical() {
    let call = json!({"function":{"name":"read","arguments":{"path":"x"}}});
    let mut input = String::new();
    for _ in 0..2 {
        input += &format!(
            "{}\n",
            json!({"message":{"tool_calls":[call.clone()]},"done":false})
        );
    }
    input += &format!(
        "{}\n",
        json!({"message":{},"done":true,"done_reason":"stop"})
    );
    let chunks = OllamaProvider::decode_stream(fragmented(&input))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    let calls = chunks
        .iter()
        .flat_map(|c| &c.tool_calls)
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 2);
    assert_ne!(calls[0].id, calls[1].id);
    assert_eq!(
        chunks.last().unwrap().termination,
        Some(ProviderTermination::ToolCalls)
    );
}

#[tokio::test]
async fn native_terminal_reasons_are_immutable_even_with_same_normalized_outcome() {
    for (first, second) in [
        ("MAX_TOKENS", "STOP"),
        ("SAFETY", "STOP"),
        ("STOP", "SAFETY"),
        ("SAFETY", "RECITATION"),
    ] {
        let input = wire(
            json!({"candidates":[{"content":{"parts":[{"text":"partial"}]},"finishReason":first}]}),
        ) + &wire(json!({"candidates":[{"finishReason":second}]}));
        let chunks = GeminiProvider::decode_stream(fragmented(&input))
            .collect::<Vec<_>>()
            .await;
        assert!(
            chunks
                .iter()
                .any(|c| c.as_ref().is_ok_and(|c| c.delta == "partial"))
        );
        assert_contradictory_chunks(&chunks, 0);
    }
    for (first, second) in [
        ("max_tokens", "end_turn"),
        ("end_turn", "max_tokens"),
        ("end_turn", "stop_sequence"),
        ("tool_use", "end_turn"),
    ] {
        let input = anthropic_closed_call()
            + &wire(json!({"type":"message_delta","delta":{"stop_reason":first}}))
            + &wire(json!({"type":"message_delta","delta":{"stop_reason":second}}))
            + &wire(json!({"type":"message_stop"}));
        let chunks = AnthropicProvider::decode_stream(fragmented(&input))
            .collect::<Vec<_>>()
            .await;
        assert_contradictory_chunks(&chunks, 1);
    }
    // main includes G02's canonical part casing; exercise that wire format here.
    let input = wire(
        json!({"candidates":[{"content":{"parts":[{"functionCall":{"name":"read","args":{}}}]},"finishReason":"STOP"}]}),
    ) + &wire(json!({"candidates":[{"finishReason":"MAX_TOKENS"}]}));
    let chunks = GeminiProvider::decode_stream(fragmented(&input))
        .collect::<Vec<_>>()
        .await;
    assert_contradictory_chunks(&chunks, 1);
}

fn assert_contradictory_chunks(chunks: &[Result<StreamChunk>], calls: usize) {
    assert!(chunks.iter().any(|c| {
        c.as_ref()
            .is_err_and(|error| error.to_string().contains("contradictory"))
    }));
    assert_eq!(
        chunks
            .iter()
            .filter_map(|c| c.as_ref().ok())
            .flat_map(|c| &c.tool_calls)
            .count(),
        calls
    );
    assert!(!chunks.iter().any(|c| c.as_ref().is_ok_and(|c| c.is_final)));
}

async fn assert_failed_decode(decoder: BoxStream<'static, Result<StreamChunk>>) {
    let chunks = decoder.collect::<Vec<_>>().await;
    assert!(chunks.iter().any(Result::is_err));
    assert!(
        !chunks
            .iter()
            .any(|chunk| chunk.as_ref().is_ok_and(|chunk| chunk.is_final))
    );
}

fn anthropic_closed_call() -> String {
    wire(json!({"type":"message_start","message":{}}))
        + &wire(
            json!({"type":"content_block_start","index":7,"content_block":{"type":"tool_use","id":"valid","name":"read","input":{"path":"initial"}}}),
        )
        + &wire(json!({"type":"content_block_stop","index":7}))
}

#[tokio::test]
async fn native_repeated_reasons_and_reasonless_metadata_preserve_late_usage() {
    let input = anthropic_closed_call()
        + &wire(json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}))
        + &wire(json!({"type":"message_delta","delta":{},"usage":{"output_tokens":4}}))
        + &wire(
            json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":9}}),
        )
        + &wire(json!({"type":"message_stop"}));
    let chunks = AnthropicProvider::decode_stream(fragmented(&input))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        chunks.last().unwrap().termination,
        Some(ProviderTermination::ToolCalls)
    );
    assert!(
        chunks
            .iter()
            .any(|c| c.usage.as_ref().is_some_and(|u| u.output_tokens == Some(9)))
    );
    let input = wire(
        json!({"candidates":[{"content":{"parts":[{"text":"text"}]},"finishReason":"STOP"}]}),
    ) + &wire(json!({"candidates":[{}]}))
        + &wire(
            json!({"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"candidatesTokenCount":9,"thoughtsTokenCount":0}}),
        );
    let chunks = GeminiProvider::decode_stream(fragmented(&input))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        chunks.last().unwrap().termination,
        Some(ProviderTermination::Complete)
    );
    assert!(
        chunks
            .iter()
            .any(|c| c.usage.as_ref().is_some_and(|u| u.output_tokens == Some(9)))
    );
}

#[tokio::test]
async fn anthropic_malformed_second_block_invalidates_previously_collected_call() {
    for block in [
        json!({"type":"tool_use","id":"distinct","name":"read","input":{}}),
        json!({"type":"tool_use","name":"read","input":{}}),
        json!({"type":"tool_use","id":"distinct","input":{}}),
        json!({"type":"tool_use","id":"distinct","name":"read"}),
    ] {
        let index = if block["id"] == "distinct"
            && block.get("name").is_some()
            && block.get("input").is_some()
        {
            7
        } else {
            11
        };
        let input = anthropic_closed_call()
            + &wire(json!({"type":"content_block_start","index":index,"content_block":block}))
            + &wire(json!({"type":"content_block_stop","index":index}))
            + &wire(json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}))
            + &wire(json!({"type":"message_stop"}));
        assert_failed_decode(AnthropicProvider::decode_stream(fragmented(&input))).await;
    }
    for input in [
        wire(json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}})),
        wire(json!({"type":"message_start"}))
            + &wire(json!({"type":"content_block_start","index":0})),
        wire(json!({"type":"message_start"}))
            + &wire(
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"initial"}}),
            )
            + &wire(json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}})),
        anthropic_closed_call()
            + &wire(json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}))
            + &wire(
                json!({"type":"content_block_start","index":11,"content_block":{"type":"text","text":"late"}}),
            ),
        anthropic_closed_call()
            + &wire(
                json!({"type":"content_block_start","index":11,"content_block":{
                    "type":"tool_use","id":"distinct","name":"read","input":[]
                }}),
            )
            + &wire(
                json!({"type":"content_block_delta","index":11,"delta":{"type":"input_json_delta","partial_json":"{}"}}),
            )
            + &wire(json!({"type":"content_block_stop","index":11}))
            + &wire(json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}))
            + &wire(json!({"type":"message_stop"})),
        wire(json!({"type":"message_start"}))
            + &wire(
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            )
            + &wire(
                json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{}"}}),
            ),
    ] {
        assert_failed_decode(AnthropicProvider::decode_stream(fragmented(&input))).await;
    }
}

#[tokio::test]
async fn anthropic_unknown_future_events_blocks_and_deltas_are_gracefully_ignored() {
    let input = anthropic_closed_call()
        + &wire(json!({"type":"future_event","payload":"ignored"}))
        + &wire(
            json!({"type":"content_block_start","index":42,"content_block":{"type":"future_block"}}),
        )
        + &wire(
            json!({"type":"content_block_delta","index":42,"delta":{"type":"future_delta","text":"not text output"}}),
        )
        + &wire(json!({"type":"content_block_stop","index":42}))
        + &wire(
            json!({"type":"content_block_start","index":43,"content_block":{"type":"text","text":""}}),
        )
        + &wire(
            json!({"type":"content_block_delta","index":43,"delta":{"type":"future_delta","opaque":"ignored"}}),
        )
        + &wire(json!({"type":"content_block_stop","index":43}))
        + &wire(json!({"type":"message_delta","delta":{
            "type":"future_message_delta","opaque":"ignored",
            "stop_reason":"tool_use","stop_sequence":null
        },"usage":{"output_tokens":5}}))
        + &wire(json!({"type":"message_stop"}));
    let chunks = AnthropicProvider::decode_stream(fragmented(&input))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(chunks.iter().flat_map(|c| &c.tool_calls).count(), 1);
    assert!(chunks.iter().all(|c| c.delta.is_empty()));
    assert!(chunks.iter().any(|chunk| {
        chunk
            .usage
            .as_ref()
            .is_some_and(|usage| usage.output_tokens == Some(5))
    }));
    assert_eq!(
        chunks.last().unwrap().termination,
        Some(ProviderTermination::ToolCalls)
    );

    for field in [
        "text",
        "thinking",
        "signature",
        "partial_json",
        "stop_reason",
    ] {
        let mut delta = json!({"type":"future_delta"});
        delta[field] = json!("lost");
        let input = wire(json!({"type":"message_start","message":{}}))
            + &wire(
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            )
            + &wire(json!({"type":"content_block_delta","index":0,"delta":delta}))
            + &wire(json!({"type":"content_block_stop","index":0}))
            + &wire(json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}))
            + &wire(json!({"type":"message_stop"}));
        let chunks = AnthropicProvider::decode_stream(fragmented(&input))
            .collect::<Vec<_>>()
            .await;
        assert!(
            !chunks
                .iter()
                .any(|chunk| chunk.as_ref().is_ok_and(|chunk| chunk.is_final))
        );
        let error = chunks.last().unwrap().as_ref().unwrap_err();
        assert_eq!(
            crate::failure::classify_stream_error(error).unwrap().class,
            pioneer_protocol::ProviderFailureClass::ResponseProtocol,
            "{field}",
        );
    }
    let input = wire(json!({"type":"message_start","message":{}}))
        + &wire(
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        )
        + &wire(json!({"type":"content_block_delta","index":0,"delta":{
            "type":"text_delta","text":"visible","partial_json":"{}"
        }}))
        + &wire(json!({"type":"content_block_stop","index":0}))
        + &wire(json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}))
        + &wire(json!({"type":"message_stop"}));
    let chunks = AnthropicProvider::decode_stream(fragmented(&input))
        .collect::<Vec<_>>()
        .await;
    assert!(chunks.iter().all(|chunk| {
        chunk
            .as_ref()
            .map_or(true, |chunk| !chunk.is_final && chunk.delta.is_empty())
    }));
    assert_eq!(
        crate::failure::classify_stream_error(chunks.last().unwrap().as_ref().unwrap_err())
            .unwrap()
            .class,
        pioneer_protocol::ProviderFailureClass::ResponseProtocol
    );

    let closed_text = wire(json!({"type":"message_start","message":{}}))
        + &wire(
            json!({"type":"content_block_start","index":0,"content_block":{
                "type":"text","text":"kept"
            }}),
        )
        + &wire(json!({"type":"content_block_stop","index":0}));
    let deltas = [
        json!({"type":"text_delta","text":"lost"}),
        json!({"type":"text_delta"}),
        json!({"type":"thinking_delta"}),
        json!({"type":"signature_delta"}),
        json!({"type":"input_json_delta"}),
        json!({"text":"lost"}),
        json!({"thinking":"lost"}),
        json!({"signature":"lost"}),
        json!({"partial_json":"{}"}),
    ]
    .into_iter()
    .map(|delta| json!({"delta":delta}));
    let block_fields = [
        json!({"index":0,"delta":{}}),
        json!({"content_block":{"type":"text","text":"lost"},"delta":{}}),
        json!({"index":0,"content_block":{"type":"text","text":"lost"},"delta":{}}),
    ];
    for mut event in deltas.chain(block_fields) {
        event["type"] = json!("message_delta");
        event["delta"]["stop_reason"] = json!("end_turn");
        let input =
            closed_text.clone() + &wire(event.clone()) + &wire(json!({"type":"message_stop"}));
        let chunks = AnthropicProvider::decode_stream(fragmented(&input))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(
            chunks
                .iter()
                .filter_map(|chunk| chunk.as_ref().ok())
                .map(|chunk| chunk.delta.as_str())
                .collect::<String>(),
            "kept"
        );
        assert!(
            !chunks
                .iter()
                .any(|chunk| chunk.as_ref().is_ok_and(|chunk| chunk.is_final))
        );
        let error = chunks.last().unwrap().as_ref().unwrap_err();
        assert_eq!(
            crate::failure::classify_stream_error(error).unwrap().class,
            pioneer_protocol::ProviderFailureClass::ResponseProtocol,
            "{event}",
        );
    }
}

#[test]
fn ollama_non_stream_requires_affirmative_done_before_tool_normalization() {
    for done in [None, Some(false), Some(true)] {
        for tools in [false, true] {
            for reason in ["stop", "length", "content_filter", "unknown_native_reason"] {
                let message = if tools {
                    json!({"tool_calls":[{"function":{"name":"read","arguments":{}}}]})
                } else {
                    json!({"content":"text"})
                };
                let mut value = json!({"message":message,"done_reason":reason});
                if let Some(done) = done {
                    value["done"] = json!(done);
                }
                let result = OllamaProvider::decode_chat_fixture(value);
                if done != Some(true) {
                    let error = result.unwrap_err();
                    assert_eq!(
                        crate::failure::classify_stream_error(&error).unwrap().class,
                        pioneer_protocol::ProviderFailureClass::ResponseProtocol,
                    );
                    continue;
                }
                let response = result.unwrap();
                if reason == "stop" {
                    assert_eq!(
                        response.termination,
                        if tools {
                            ProviderTermination::ToolCalls
                        } else {
                            ProviderTermination::Complete
                        }
                    );
                } else {
                    assert!(!matches!(
                        response.termination,
                        ProviderTermination::Complete | ProviderTermination::ToolCalls
                    ));
                }
            }
        }
    }
}

#[tokio::test]
async fn ollama_native_error_envelopes_take_precedence_over_completion() {
    use crate::failure::classify_stream_error;
    use pioneer_protocol::ProviderFailureClass::{ProviderRejected, ResponseProtocol};

    for (response, expected) in [
        (json!({"error":"model native error"}), ProviderRejected),
        (
            json!({"type":"error","error":"model native error","done":true,"message":{"content":"misleading"}}),
            ProviderRejected,
        ),
        (
            json!({"error":"model not found","message":null,"done":"invalid","eval_count":5}),
            ProviderRejected,
        ),
        (json!({"message":null,"done":true}), ResponseProtocol),
        (
            json!({"type":"error","error":"","done":true,"message":{"content":"misleading"}}),
            ResponseProtocol,
        ),
        (json!({"error":" "}), ResponseProtocol),
        (
            json!({"type":"error","done":true,"message":{"content":"misleading"}}),
            ResponseProtocol,
        ),
        (
            json!({"type":"error","error":null,"done":true,"message":{"content":"misleading"}}),
            ResponseProtocol,
        ),
    ] {
        let observed_tokens = response["eval_count"].as_u64();
        let error = OllamaProvider::decode_chat_fixture(response.clone()).unwrap_err();
        assert_eq!(classify_stream_error(&error).unwrap().class, expected);
        if let Some(tokens) = observed_tokens {
            assert_eq!(
                crate::usage::error_usage(&error).unwrap().output_tokens,
                Some(tokens)
            );
        }

        let input =
            format!("{{\"message\":{{\"content\":\"visible\"}}}}\n{response}\n{{\"done\":true}}\n");
        let chunks = OllamaProvider::decode_stream(fragmented(&input))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].as_ref().unwrap().delta, "visible");
        let error = chunks[1].as_ref().unwrap_err();
        assert_eq!(classify_stream_error(error).unwrap().class, expected);
        if let Some(tokens) = observed_tokens {
            assert_eq!(
                crate::usage::error_usage(error).unwrap().output_tokens,
                Some(tokens)
            );
        }
    }
}

#[tokio::test]
async fn anthropic_native_error_after_terminal_reason_still_rejects_round() {
    let input = anthropic_closed_call()
        + &wire(json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}))
        + &wire(
            json!({"type":"error","error":{"type":"overloaded_error","message":"private payload"}}),
        )
        + &wire(json!({"type":"message_stop"}));
    assert_failed_decode(AnthropicProvider::decode_stream(fragmented(&input))).await;
}

#[tokio::test]
async fn ollama_stream_terminal_payload_preserves_tool_call_and_usage() {
    let input = format!(
        "{}\n",
        json!({"message":{"content":"terminal","tool_calls":[{"function":{"name":"read","arguments":{"path":"🌍"}}}]},"done":true,"done_reason":"stop","eval_count":6})
    );
    let chunks = OllamaProvider::decode_stream(fragmented(&input))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(chunks.iter().flat_map(|c| &c.tool_calls).count(), 1);
    assert_eq!(
        chunks.iter().map(|c| c.delta.as_str()).collect::<String>(),
        "terminal"
    );
    assert_eq!(
        chunks.last().unwrap().termination,
        Some(ProviderTermination::ToolCalls)
    );
    assert_eq!(
        chunks.last().unwrap().usage.as_ref().unwrap().output_tokens,
        Some(6)
    );
}
