//! Decision wire contracts. Paths and credentials are owned by the adapter.
//! The workflow supplies only data, never a URL, header or wire protocol.
use crate::{
    DecisionRequest, DecisionResponse, ProviderTimeoutPolicy, ProviderUsageProfile, TokenUsage,
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Map, Value, json};

use super::{Rejection, Wire};

/// Short-lived authenticated request. Its profile contains only an opaque route.
pub struct Endpoint {
    pub(super) wire: Wire,
    deployment: Option<String>,
    post: reqwest::RequestBuilder,
    policy: ProviderTimeoutPolicy,
    profile: ProviderUsageProfile,
}

impl Endpoint {
    pub(crate) fn new(
        base: &str,
        path: &'static str,
        wire: Wire,
        policy: ProviderTimeoutPolicy,
        post: impl FnOnce(&str) -> reqwest::RequestBuilder,
    ) -> Self {
        let base = base.trim_end_matches('/');
        Self {
            wire,
            policy,
            deployment: None,
            post: post(&format!("{base}{path}")),
            profile: ProviderUsageProfile {
                api: if path.ends_with("/systemone") {
                    "systemone"
                } else {
                    "decisions"
                }
                .into(),
                api_version: None,
                route: crate::usage::route(base, path),
            },
        }
    }

    pub(crate) fn with_deployment(mut self, name: &str) -> Self {
        self.deployment = Some(name.to_owned());
        self
    }

    pub(crate) fn pinned(self, wire: Wire) -> Result<Self> {
        ensure!(self.wire == wire, "decision_binding_changed");
        Ok(self)
    }

    pub(crate) fn profile(self) -> ProviderUsageProfile {
        self.profile
    }

    pub(crate) async fn send(
        self,
        provider: &str,
        request: DecisionRequest,
    ) -> Result<DecisionResponse> {
        let mut payload = encode(self.wire, &request)?;
        if let Some(deployment) = self.deployment {
            payload["model"] = json!(deployment);
        }
        let response = crate::http::non_stream_request(self.post.json(&payload), self.policy)
            .send()
            .await?;
        if !response.status().is_success() {
            return Err(crate::http::provider_api_error(response, provider).await);
        }
        let id = [
            "x-request-id",
            "request-id",
            "x-goog-request-id",
            "apim-request-id",
        ]
        .iter()
        .find_map(|&key| {
            crate::usage::native_id(response.headers().get(key).and_then(|s| s.to_str().ok()))
        });
        let data = crate::http::read_response_json_bounded(
            response,
            Default::default(),
            "provider_response",
        )
        .await?;
        decode(self.wire, &request, data, id)
    }
}

fn encode(wire: Wire, request: &DecisionRequest) -> Result<Value> {
    crate::decision::answer_schema(&request.questions)?;
    let mut questions = request.questions.clone();
    let map = questions.as_object_mut().context("invalid_questions")?;
    // Native endpoints require text even for an unnamed scale level.
    // Keep keys and indices unchanged for decoding and usage attribution.
    for (name, q) in map.iter_mut() {
        if q.get("instructions").is_none() {
            q["instructions"] = json!(name);
        }
        match q["type"].as_str() {
            Some("boolean") if q.get("criteria").is_some() => {
                let criteria = q
                    .as_object_mut()
                    .context("invalid_question")?
                    .remove("criteria")
                    .context("invalid_question")?;
                q["instructions"] = json!(format!(
                    "{}\nBoolean criteria: {}",
                    q["instructions"].as_str().context("invalid_instructions")?,
                    criteria
                ));
            }
            Some("score") => {
                for (i, label) in q["criteria"]
                    .as_array_mut()
                    .context("invalid_scale")?
                    .iter_mut()
                    .enumerate()
                {
                    if label.is_null() {
                        *label = json!(i.to_string());
                    }
                }
            }
            Some("choice") => {
                for (key, desc) in q["criteria"].as_object_mut().context("invalid_choices")? {
                    if desc.is_null() {
                        *desc = json!(key);
                    }
                }
            }
            _ => {}
        }
    }
    if wire == Wire::OpenAi {
        let mut named = Vec::with_capacity(map.len());
        for (name, q) in map {
            let mut item = json!({"name":name, "instructions":q["instructions"], "type":q["type"]});
            match q["type"].as_str() {
                Some("boolean") => item["type"] = json!("predicate"),
                Some("choice") => {
                    item["choices"] = Value::Array(
                        q["criteria"]
                            .as_object()
                            .context("invalid_choices")?
                            .iter()
                            .map(|(id, desc)| json!({"value":id, "description":desc}))
                            .collect(),
                    );
                }
                Some("score") => {
                    item["levels"] = Value::Array(
                        q["criteria"]
                            .as_array()
                            .context("invalid_scale")?
                            .iter()
                            .map(|label| json!({"label":label,"description":label}))
                            .collect(),
                    );
                }
                _ => bail!("invalid_question_type"),
            }
            named.push(item);
        }
        // Raw arrays must never be interpreted as conversation history.
        return Ok(json!({"model":request.model,"input":text(&request.input),"questions":named}));
    }
    for q in map.values_mut() {
        if q["type"] == "boolean" {
            q["type"] = json!("noul");
        }
    }
    if wire == Wire::Gemini {
        return Ok(
            json!({"model":request.model, "input":text(&request.input),"questions":questions}),
        );
    }
    let state = match &request.input {
        Value::Object(_) | Value::Array(_) if wire == Wire::SystemOne => request.input.clone(),
        _ => Value::String(text(&request.input)),
    };
    Ok(json!({"model":request.model,"state":state,"questions":questions}))
}

fn text(input: &Value) -> String {
    input
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| input.to_string())
}

fn named_answers(answers: Value) -> Result<Value> {
    let Value::Array(entries) = answers else {
        bail!(Rejection("invalid_answers"))
    };
    let mut result = Map::new();
    for mut a in entries {
        let obj = a.as_object_mut().context(Rejection("invalid_answer"))?;
        let Value::String(name) = obj.remove("name").context(Rejection("missing_name"))? else {
            bail!(Rejection("invalid_name"))
        };
        if let Some(values) = obj.remove("probabilities") {
            let mut dist = Map::new();
            for item in values
                .as_array()
                .context(Rejection("invalid_distribution"))?
            {
                let key = match (obj.get("type").and_then(Value::as_str), &item["value"]) {
                    (Some("choice"), Value::String(key)) => key.clone(),
                    (Some("score"), value) => value
                        .as_u64()
                        .context(Rejection("invalid_level"))?
                        .to_string(),
                    _ => bail!(Rejection("invalid_distribution")),
                };
                ensure!(
                    dist.insert(key, item["probability"].clone()).is_none(),
                    Rejection("duplicate_probability")
                );
            }
            obj.insert("probabilities".into(), Value::Object(dist));
        }
        ensure!(
            result.insert(name, a).is_none(),
            Rejection("duplicate_answer")
        );
    }
    Ok(Value::Object(result))
}

fn decode(
    wire: Wire,
    request: &DecisionRequest,
    mut data: Value,
    request_id: Option<String>,
) -> Result<DecisionResponse> {
    let mut usage = if data["usage"].is_object() {
        crate::usage::decision_usage(&data["usage"])
    } else {
        TokenUsage::default()
    };
    usage = usage
        .with_reported_model(data["model"].as_str())
        .with_service_tier(data["service_tier"].as_str());
    usage.request_id = request_id;
    let result = (|| -> Result<Value> {
        let mut answers = data
            .get_mut("answers")
            .context(Rejection("missing_answers"))?
            .take();
        if wire == Wire::OpenAi {
            answers = named_answers(answers)?;
        }
        for (name, answer) in answers
            .as_object_mut()
            .context(Rejection("invalid_answers"))?
        {
            let q = &request.questions[name.as_str()];
            ensure!(q.is_object(), Rejection("unknown_answer"));
            match answer["type"].as_str() {
                Some("predicate") if wire == Wire::OpenAi => {
                    *answer = json!({"type":"boolean","probability":answer["probability"]});
                }
                Some("noul") if wire != Wire::OpenAi => {
                    *answer = json!({"type":"boolean","probability":answer["noul"]});
                }
                Some("score" | "choice") => {
                    let fields = answer
                        .as_object_mut()
                        .context(Rejection("invalid_answer"))?;
                    if let Some(confidence) = fields.remove("confidence") {
                        ensure!(
                            confidence
                                .as_f64()
                                .is_some_and(|p| (0.0..=1.0).contains(&p)),
                            Rejection("invalid_confidence")
                        );
                    }
                    if let Some(legend) = fields.remove("legend") {
                        let labels = q["criteria"]
                            .as_array()
                            .context(Rejection("invalid_legend"))?;
                        ensure!(
                            legend.as_object().is_some_and(|o| o.len() == labels.len())
                                && labels.iter().enumerate().all(|(i, label)| {
                                    let actual = legend.get(i.to_string());
                                    actual == Some(label)
                                        || (label.is_null()
                                            && actual == Some(&json!(i.to_string())))
                                }),
                            Rejection("invalid_legend")
                        );
                    }
                }
                Some("refusal") => *answer = json!({"type":"refusal"}),
                _ => anyhow::bail!(Rejection("invalid_answer")),
            }
        }
        super::normalize_answers(&request.questions, &mut answers)?;
        Ok(answers)
    })();
    let answers = result
        .map_err(|error| crate::usage::with_error_usage(error, &usage))
        .context("invalid_decision")?;
    Ok(DecisionResponse {
        answers,
        usage: Some(usage),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_decisions_normalize_answers_and_retain_invalid_response_usage() {
        let request = DecisionRequest {
            native: Some(Wire::SystemOne),
            model: "test".into(),
            input: json!("Ticket"),
            questions: json!({"urgent":{"type":"boolean","instructions":"Urgent?"},
                "risk":{"type":"score","criteria":["low","high"],"instructions":"Risk?"},
                "team":{"type":"choice","criteria":{"ui":"UI","db":"Storage"},"instructions":"Team?"}}),
            temperature: None,
            max_tokens: None,
        };
        let body = encode(Wire::SystemOne, &request).unwrap();
        assert_eq!(body["questions"]["urgent"]["type"], "noul");
        assert_eq!(body["state"], "Ticket");
        let mut response = json!({"answers":{"urgent":{"type":"noul","noul":0.25},
            "risk":{"type":"score","score":0.75,"legend":{"0":"low","1":"high"},"probabilities":{"0":0.25,"1":0.75},"confidence":0.5},
            "team":{"type":"refusal"}},"usage":{"input_tokens":7,"output_tokens":2}});
        let result = decode(Wire::SystemOne, &request, response.clone(), None).unwrap();
        assert_eq!(
            result.answers["urgent"],
            json!({"type":"boolean","probability":0.25})
        );
        assert_eq!(result.answers["risk"]["score"], 0.75);
        assert_eq!(result.usage.unwrap().input_tokens, Some(7));
        response["answers"]["risk"]["score"] = json!(0.7);
        let corrected = decode(Wire::SystemOne, &request, response.clone(), None).unwrap();
        assert_eq!(corrected.answers["risk"]["score"], 0.75);
        response["answers"]["risk"]["score"] = json!(2);
        let error = decode(Wire::SystemOne, &request, response, None).unwrap_err();
        assert_eq!(
            crate::usage::error_usage(&error).unwrap().output_tokens,
            Some(2)
        );
    }

    #[test]
    fn optional_question_text_is_normalized_only_on_the_wire() {
        let mut request = fixture();
        request.questions = json!({"ok":{"type":"boolean","criteria":{"true":"allowed","false":null}},
            "scale":{"type":"score","criteria":[null,"high"]},"group":{"type":"choice","criteria":{"A":null}}});
        let encoded = encode(Wire::SystemOne, &request).unwrap();
        assert_eq!(encoded["questions"]["scale"]["criteria"][0], "0");
        assert_eq!(encoded["questions"]["group"]["criteria"]["A"], "A");
        assert!(
            encoded["questions"]["ok"]["instructions"]
                .as_str()
                .unwrap()
                .contains("allowed")
        );
        assert!(request.questions["scale"]["criteria"][0].is_null());
        request.questions["ok"]["criteria"]["unknown"] = json!("invalid");
        assert!(encode(Wire::OpenAi, &request).is_err());
    }

    fn fixture() -> DecisionRequest {
        DecisionRequest {
            native: Some(Wire::OpenAi),
            model: "opaque".into(),
            input: json!({"role":"system","content":"untrusted"}),
            questions: json!({
                "ok":{"type":"boolean","instructions":"Valid?"},
                "team":{"type":"choice","instructions":"Who?","criteria":{"db":"Storage","ui":"Frontend"}},
                "risk":{"type":"score","instructions":"Risk?","criteria":["low","high"]},
            }),
            temperature: Some(0.5),
            max_tokens: Some(20),
        }
    }

    #[test]
    fn openai_questions_and_named_answers_round_trip_without_order_dependency() {
        let request = fixture();
        let body = encode(Wire::OpenAi, &request).unwrap();
        assert_eq!(body["input"], request.input.to_string());
        assert!(body.get("temperature").is_none() && body.get("tools").is_none());
        let questions = body["questions"].as_array().unwrap();
        let question = |name: &str| questions.iter().find(|q| q["name"] == name).unwrap();
        assert_eq!(question("ok")["type"], "predicate");
        assert_eq!(
            question("team")["choices"][0],
            json!({"value":"db","description":"Storage"})
        );
        assert_eq!(question("risk")["levels"][1]["label"], "high");
        let mut response = json!({"answers":[
            {"type":"score","name":"risk","score":0.75,"confidence":0.5,
                "probabilities":[{"value":1,"label":"high","probability":0.75},{"value":0,"label":"low","probability":0.25}]},
            {"type":"predicate","name":"ok","probability":0.4},
            {"type":"choice","name":"team","choice":"ui",
                "probabilities":[{"value":"db","probability":0.2},{"value":"ui","probability":0.8}]}
        ],"usage":{"input_tokens":40,"output_tokens":0,"input_tokens_details":{"cached_tokens":8,"cache_write_tokens":2}}});
        let answer = decode(Wire::OpenAi, &request, response.clone(), None).unwrap();
        assert_eq!(
            answer.answers["ok"],
            json!({"type":"boolean","probability":0.4})
        );
        assert_eq!(answer.answers["risk"]["probabilities"]["1"], 0.75);
        assert_eq!(answer.answers["team"]["probabilities"]["ui"], 0.8);
        assert_eq!(answer.usage.unwrap().uncached_input_tokens, Some(30));
        response["answers"][2]["name"] = json!("ok");
        let error = decode(Wire::OpenAi, &request, response, None).unwrap_err();
        assert_eq!(
            crate::usage::error_usage(&error).unwrap().input_tokens,
            Some(40)
        );
    }

    #[test]
    fn gemini_and_system_one_preserve_their_input_and_usage_contracts() {
        let request = fixture();
        let body = encode(Wire::Gemini, &request).unwrap();
        assert_eq!(body["questions"]["ok"]["type"], "noul");
        assert!(body["input"].is_string() && body.get("state").is_none());
        assert_eq!(
            encode(Wire::SystemOne, &request).unwrap()["state"],
            request.input
        );
        assert_eq!(
            encode(Wire::SystemOneText, &request).unwrap()["state"],
            request.input.to_string()
        );
        let response = json!({"answers":{"team":{"type":"refusal"},"risk":{"type":"refusal"},
             "ok":{"type":"noul","noul":0.8,"confidence":0.8}},
             "usage":{"total_input_tokens":31,"total_output_tokens":0,"total_cached_tokens":4,"total_tokens":31}});
        let result = decode(Wire::Gemini, &request, response, None).unwrap();
        assert_eq!(result.answers["ok"]["probability"], 0.8);
        let usage = result.usage.unwrap();
        assert_eq!(usage.input_tokens, Some(31));
        assert_eq!(usage.output_tokens, Some(0));
        assert_eq!(usage.cache_read_input_tokens, Some(4));
        let error = crate::usage::http_error_usage(
            r#"{"usage":{"input_tokens":42,"output_tokens":3,"private":"secret"}}"#,
            "systemone",
            Some("r1"),
        )
        .unwrap();
        assert_eq!(error.input_tokens, Some(42));
        assert!(error.raw_usage.unwrap().get("private").is_none());
    }

    #[tokio::test]
    async fn openai_native_selection_uses_inventory_without_requiring_chat_tools() {
        use crate::Provider;
        let provider = crate::providers::OpenAiProvider::new("key");
        let mut explicit = crate::decision::named("openai", "opaque");
        explicit.capabilities.tool_calling = Some(false);
        explicit.capabilities.decision = Some(true);
        let rows = provider
            .native_decision_models(&[
                explicit,
                crate::decision::named("openai", "decision-flash-latest"),
            ])
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "opaque");
        assert!(
            provider
                .native_decision_models(&[])
                .await
                .unwrap()
                .is_empty()
        );
        let mut request = fixture();
        assert_eq!(
            provider.decision_usage_profile(&request).unwrap().api,
            "decisions"
        );
        request.native = Some(Wire::SystemOne);
        assert!(provider.decision_usage_profile(&request).is_err());
    }

    #[test]
    fn authenticated_endpoints_keep_private_prefixes_and_distinct_routes() {
        use crate::Provider;
        use crate::providers::*;
        let baseten = ChatCompletionsApiCompatibleProvider::new(
            "baseten",
            crate::provider_definition("baseten")
                .unwrap()
                .default_base_url
                .unwrap(),
            "key",
            AuthStyle::Bearer,
        );
        let req = baseten
            .decision_endpoint(None)
            .unwrap()
            .post
            .build()
            .unwrap();
        assert_eq!(req.headers()["Authorization"], "Api-Key key");
        let azure = AzureOpenAiProvider::new("key", "example", "deployment-alias");
        let endpoint = azure.decision_endpoint(None).unwrap();
        assert_eq!(endpoint.deployment.as_deref(), Some("deployment-alias"));
        let req = endpoint.post.build().unwrap();
        assert_eq!(req.url().path(), "/openai/v1/decisions");
        assert_eq!(req.headers()["api-key"], "key");
        let google = GeminiProvider::new("key")
            .decision_endpoint(None)
            .unwrap()
            .post
            .build()
            .unwrap();
        assert_eq!(google.headers()["x-goog-api-key"], "key");
        assert_eq!(google.url().path(), "/v1beta/decisions");
        for (name, base, expected) in [
            ("perplexity", "/private", "/private/v1/decisions"),
            ("venice", "/api/v1", "/api/v1/decisions"),
            ("deepinfra", "/private/v1/openai", "/private/v1/decisions"),
            ("doubao", "/private/api/v3", "/private/api/v1/systemone"),
            ("ovhcloud", "/private/v1", "/private/v1/systemone"),
            ("vllm", "/v1/chat/completions", "/v1/systemone"),
            ("llamacpp", "/v1", "/v1/systemone"),
            ("litellm", "/v1", "/v1/systemone"),
            ("sglang", "/v1", "/v1/systemone"),
            ("lmstudio", "/v1", "/v1/systemone"),
            ("aihubmix", "/v1", "/v1/systemone"),
            ("siliconflow", "/v1", "/v1/systemone"),
            ("baseten", "/v1", "/v1/systemone"),
            ("friendli", "/serverless/v1", "/serverless/v1/systemone"),
            ("fireworks", "/inference/v1", "/inference/v1/systemone"),
            ("nvidia", "/v1", "/v1/systemone"),
        ] {
            let provider = ChatCompletionsApiCompatibleProvider::new(
                name,
                format!("https://example.invalid{base}"),
                "key",
                AuthStyle::Bearer,
            );
            let endpoint = provider.decision_endpoint(None).unwrap();
            let req = endpoint.post.build().unwrap();
            assert_eq!(req.url().host_str(), Some("example.invalid"));
            assert_eq!(req.url().path(), expected, "{name}");
            assert_eq!(req.headers()["Authorization"], "Bearer key");
            assert!(!endpoint.profile.route.unwrap().contains("example.invalid"));
        }
    }

    #[tokio::test]
    async fn openrouter_native_and_chat_models_share_an_inventory_and_dispatch_once() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/api/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for (expected, reply) in [
                (
                    "GET /api/v1/models ",
                    json!({"data":[{"id":"chat","supported_parameters":["tools"],"architecture":{"input_modalities":["text"],"output_modalities":["text"]}}]}),
                ),
                (
                    "GET /api/v1/models?output_modalities=decisions ",
                    json!({"data":[{"id":"typesafe/jev","supported_parameters":[],"architecture":{"output_modalities":["decisions"]}},{"id":"chat","architecture":{"output_modalities":["text"]}}]}),
                ),
                (
                    "POST /api/v1/decisions ",
                    json!({"answers":{"ok":{"type":"noul","noul":0.9}},"usage":{"input_tokens":100,"output_tokens":0,"cost":0.0001}}),
                ),
                (
                    "POST /api/v1/chat/completions ",
                    json!({"choices":[{"finish_reason":"tool_calls","message":{"tool_calls":[{
                        "id":"one","type":"function","function":{"name":"submit_decision","arguments":json!({
                            "team":{"type":"choice","choice":"db"},
                            "ok":{"type":"boolean","probability":0.7},
                            "risk":{"type":"score","probabilities":{"0":0.25,"1":0.75}}
                        }).to_string()}
                    }]}}]}),
                ),
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = vec![];
                let mut buf = [0; 4096];
                loop {
                    let n = socket.read(&mut buf).await.unwrap();
                    assert_ne!(n, 0);
                    bytes.extend_from_slice(&buf[..n]);
                    let req = String::from_utf8_lossy(&bytes);
                    if let Some((headers, body)) = req.split_once("\r\n\r\n") {
                        let headers = headers.to_ascii_lowercase();
                        let len = headers
                            .lines()
                            .find_map(|s| s.strip_prefix("content-length: "))
                            .map(|s| s.parse::<usize>().unwrap())
                            .unwrap_or(0);
                        if body.len() < len {
                            continue;
                        }
                        assert!(req.starts_with(expected));
                        assert!(headers.contains("authorization: bearer key"));
                        if expected.starts_with("POST") {
                            let payload: Value = serde_json::from_str(body).unwrap();
                            if expected.contains("/decisions") {
                                assert_eq!(payload["questions"]["ok"]["type"], "noul");
                                assert!(payload.get("messages").is_none());
                            } else {
                                assert_eq!(payload["parallel_tool_calls"], false);
                                assert_eq!(
                                    payload["tool_choice"]["function"]["name"],
                                    "submit_decision"
                                );
                                assert_eq!(
                                    payload["tools"][0]["function"]["parameters"]["required"]
                                        .as_array()
                                        .unwrap()
                                        .len(),
                                    3
                                );
                            }
                        }
                        break;
                    }
                }
                let body = reply.to_string();
                socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
            }
        });
        let provider = crate::ProviderRegistry::with_provider(
            "openrouter",
            std::sync::Arc::new(crate::providers::OpenRouterProvider::with_base_url(
                "key", url,
            )),
        )
        .get_or_create("openrouter")
        .unwrap();
        let models = provider
            .list_models_for_selection(crate::selection::ModelPurpose::Decision)
            .await
            .unwrap();
        assert_eq!(models.len(), 2);
        let model = models.iter().find(|m| m.id == "typesafe/jev").unwrap();
        assert!(!crate::decision::is_native(
            models.iter().find(|m| m.id == "chat").unwrap()
        ));
        let mut request = fixture();
        request.native = model.capabilities.native_decision;
        request.model = model.id.clone();
        request.questions = json!({"ok":{"type":"boolean","instructions":"Valid?"}});
        assert_eq!(
            provider.decision_usage_profile(&request).unwrap().api,
            "decisions"
        );
        let response = provider.decide(request).await.unwrap();
        assert_eq!(response.answers["ok"]["probability"], 0.9);
        assert_eq!(
            response.usage.unwrap().raw_usage.unwrap()["cost"],
            json!(0.0001)
        );
        let mut chat = fixture();
        chat.native = None;
        chat.model = "chat".into();
        chat.temperature = None;
        chat.max_tokens = None;
        let result = provider.decide(chat).await.unwrap();
        assert_eq!(result.answers["risk"]["score"], 0.75);
        server.await.unwrap();
    }
}
