use crate::attachments::prepare_messages_for_provider;
use crate::traits::Provider;
use crate::types::ChatMessage;

trait FixtureChoices<T> {
    fn fixture_choices(self) -> Vec<T>;
}

impl<T> FixtureChoices<T> for Option<Vec<T>> {
    fn fixture_choices(self) -> Vec<T> {
        self.unwrap()
    }
}

impl<T: serde::de::DeserializeOwned> FixtureChoices<T>
    for crate::tools::parse::DeferredResponseField<Option<Vec<T>>>
{
    fn fixture_choices(self) -> Vec<T> {
        self.decode().unwrap().unwrap()
    }
}

#[test]
fn canonical_chat_rounds_parse_and_render_native_messages() {
    let provider = wire_provider();
    let mut history = vec![
        ChatMessage::system("Use tools"),
        ChatMessage::user("Forecast and time"),
    ];
    for (round, fixture) in [
        include_str!("../../../tests/fixtures/wire/chat-round-1.json"),
        include_str!("../../../tests/fixtures/wire/chat-round-2.json"),
    ]
    .iter()
    .enumerate()
    {
        let response: ApiChatResponse = serde_json::from_str(fixture).unwrap();
        let choices = response.choices.fixture_choices();
        let message = &choices[0].message;
        let calls =
            parse_tool_calls(message.tool_calls.as_ref(), message.function_call.as_ref()).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].id, ["forecast_1", "clock_2"][round]);
        assert_eq!(calls[0].name, ["forecast", "clock"][round]);
        let args: serde_json::Value = serde_json::from_str(&calls[0].arguments).unwrap();
        if round == 0 {
            assert_eq!(args["location"]["city"], "Moscow");
            assert_eq!(args["days"], 2);
            assert_eq!(args["metric"], true);
        } else {
            assert_eq!(args, serde_json::json!({}));
        }
        history.push(ChatMessage::assistant_tool_calls(
            None::<String>,
            calls.clone(),
        ));
        history.push(ChatMessage::tool_result(&calls[0].id, &calls[0].name, crate::providers::history_test_support::COMPACT_SHELL_RESULT));
        let prepared =
            prepare_messages_for_provider(provider.name(), &provider.capabilities(), &history)
                .unwrap();
        let wire =
            serde_json::to_value(WireProvider::convert_messages(&prepared).unwrap()).unwrap();
        assert_eq!(wire[0]["role"], "system");
        for previous in 0..=round {
            let assistant = &wire[2 + previous * 2];
            let result = &wire[3 + previous * 2];
            assert_eq!(assistant["role"], "assistant");
            assert!(assistant["tool_calls"][0]["function"]["arguments"].is_string());
            assert_eq!(
                assistant["tool_calls"][0]["id"],
                ["forecast_1", "clock_2"][previous]
            );
            assert_eq!(result["role"], "tool");
            assert_eq!(result["tool_call_id"], assistant["tool_calls"][0]["id"]);
            assert_eq!(result["content"], crate::providers::history_test_support::COMPACT_SHELL_RESULT);
        }
    }
}

#[tokio::test]
async fn canonical_error_accepts_numeric_and_string_codes() {
    use futures_util::{StreamExt, stream};
    use pioneer_protocol::ProviderFailureClass::RateLimit;

    let provider = wire_provider();
    for (code, message) in [
        (serde_json::json!(429), "Request rejected"),
        (serde_json::json!("rate_limit_exceeded"), "rate limit reached"),
    ] {
        let event = serde_json::json!({
            "error":{"message":message, "type":"rate_limit_error", "code":code}
        });
        let input = bytes::Bytes::from(format!("data: {event}\n\n"));
        let mut chunks = WireProvider::decode_stream(stream::iter([Ok(input)]).boxed());
        let error = chunks.next().await.unwrap().unwrap_err();
        let failure = provider.classify_failure(&error).unwrap();
        assert_eq!(failure.class, RateLimit);
        assert!(failure.http_status.is_none());
        assert!(chunks.next().await.is_none());
    }
}
