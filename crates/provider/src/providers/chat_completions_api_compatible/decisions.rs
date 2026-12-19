//! Authority-scoped discovery and routing for OpenAI-compatible inventories.
//! A compatible chat API does not imply a particular decision protocol.
use super::{ChatCompletionsApiCompatibleProvider, CompatModelEntry};
use crate::decision::{Endpoint, Wire, named};
use anyhow::{Result, bail};
use pioneer_protocol::ProviderModelInfo;
use serde_json::Value;

fn marker(v: &Value) -> bool {
    matches!(
        v.as_str(),
        Some("decision" | "decisions" | "evaluation" | "systemone")
    )
}

fn supports_openai_wire(provider: &str) -> bool {
    matches!(
        provider,
        "litellm" | "friendli" | "vllm" | "sglang" | "llamacpp" | "lmstudio" | "nvidia"
    )
}

impl CompatModelEntry {
    pub(super) fn decision_protocol(&self, provider: &str) -> Option<Wire> {
        // A server may publish only the OpenAI route for one of its models.
        // Venice and DeepInfra use a different wire at the same path.
        if !supports_openai_wire(provider) {
            return None;
        }
        let paths = self.metadata.supported_endpoints.as_array()?;
        let supported = |name: &str| {
            paths.iter().any(|v| {
                v.as_str()
                    .is_some_and(|s| s.rsplit('/').next() == Some(name))
            })
        };
        (supported("decisions") && !supported("systemone")).then_some(Wire::OpenAi)
    }
}

impl ChatCompletionsApiCompatibleProvider {
    pub(super) fn stock_decision_base(&self) -> bool {
        crate::provider_definition(&self.name)
            .and_then(|d| d.default_base_url)
            .is_some_and(|stock| Self::models_url_for_base(stock) == self.models_url())
    }

    fn decision_route(&self) -> Option<(String, &'static str, Wire)> {
        let models = self.models_url();
        let base = models.strip_suffix("/models")?;
        let (base, path, wire) = match self.name.as_str() {
            "venice" => (base, "/decisions", Wire::SystemOne),
            "friendli" if self.stock_decision_base() => (
                "https://api.friendli.ai/dedicated/v1",
                "/systemone",
                Wire::SystemOne,
            ),
            "perplexity" => (
                base.trim_end_matches("/v1"),
                "/v1/decisions",
                Wire::SystemOneText,
            ),
            "deepinfra" => (
                base.strip_suffix("/openai").unwrap_or(base),
                "/decisions",
                Wire::SystemOne,
            ),
            "doubao" => (
                base.strip_suffix("/api/v3").unwrap_or(base),
                "/api/v1/systemone",
                Wire::SystemOneText,
            ),
            // OVH documents a distinct inference origin. A custom authority
            // always retains its own origin, credentials and prefix.
            "ovhcloud" if self.stock_decision_base() => (
                "https://oai.endpoints.kepler.ai.cloud.ovh.net/api/v1",
                "/systemone",
                Wire::SystemOne,
            ),
            "ovhcloud" | "aihubmix" | "baseten" | "siliconflow" | "fireworks" | "friendli" => {
                (base, "/systemone", Wire::SystemOne)
            }
            "nvidia" | "lmstudio" | "llamacpp" | "sglang" | "vllm" | "litellm" => {
                (base, "/systemone", Wire::SystemOneText)
            }
            _ => return None,
        };
        Some((base.into(), path, wire))
    }

    pub(super) fn compat_decision_inventory(&self) -> Option<crate::decision::Inventory> {
        let (_, _, wire) = self.decision_route()?;
        let independent = matches!(self.name.as_str(), "venice" | "lmstudio")
            || (self.name == "friendli" && self.stock_decision_base());
        Some(crate::decision::Inventory { wire, independent })
    }

    pub(super) fn compat_decision_endpoint(&self, protocol: Option<Wire>) -> Result<Endpoint> {
        let Some((base, path, wire)) = self.decision_route() else {
            bail!("decision_unsupported")
        };
        let (path, wire) = if supports_openai_wire(&self.name) && protocol == Some(Wire::OpenAi) {
            ("/decisions", Wire::OpenAi)
        } else {
            (path, wire)
        };
        Ok(Endpoint::new(
            &base,
            path,
            wire,
            self.timeout_policy,
            |url| {
                if self.name == "baseten" && self.stock_decision_base() {
                    self.authorize(self.client.post(url), "Api-Key")
                } else {
                    self.authorized_post(url)
                }
            },
        ))
    }

    pub(super) async fn discover_decisions(
        &self,
        available: &[ProviderModelInfo],
    ) -> Result<Vec<ProviderModelInfo>> {
        let Some((base, _, _)) = self.decision_route() else {
            return Ok(vec![]);
        };
        // Friendli's stock chat list is serverless. The dedicated inventory
        // has its own endpoint IDs and may not be enabled for this account.
        let dedicated;
        let available = if self.name == "friendli" && self.stock_decision_base() {
            dedicated = self
                .discover_models(self.authorized_get(&format!("{base}/models")))
                .await?;
            dedicated.as_slice()
        } else {
            available
        };
        if self.name == "venice" {
            let request = self
                .authorized_get(&self.models_url())
                .query(&[("type", "decision")]);
            let models = self.discover_models(request).await?;
            return Ok(models
                .into_iter()
                .filter(|m| m.capabilities.decision == Some(true))
                .collect());
        }
        let mut rows = crate::decision::confirmed(available);
        if matches!(self.name.as_str(), "lmstudio" | "litellm") {
            let models = self.models_url();
            let root = models.trim_end_matches("/models").trim_end_matches("/v1");
            let suffix = if self.name == "lmstudio" {
                "/api/v1/models"
            } else {
                "/model/info"
            };
            let get = self.authorized_get(&format!("{root}{suffix}"));
            let extra = async {
                let response = crate::http::non_stream_request(get, self.timeout_policy)
                    .send()
                    .await?;
                if !response.status().is_success() {
                    return Err(self.api_error(response).await);
                }
                crate::http::read_response_json_bounded::<Value>(
                    response,
                    Default::default(),
                    "provider_models",
                )
                .await
            }
            .await;
            match extra {
                Ok(data) => {
                    let mut typed = self.local_decision_rows(&data, available);
                    typed.append(&mut rows);
                    rows = typed;
                }
                Err(error) if rows.is_empty() => return Err(error),
                Err(_) => {
                    tracing::debug!(provider = %self.name, "optional decision metadata unavailable")
                }
            }
        }
        Ok(rows)
    }

    fn local_decision_rows(
        &self,
        data: &Value,
        available: &[ProviderModelInfo],
    ) -> Vec<ProviderModelInfo> {
        if self.name == "lmstudio" {
            // The OpenAI list can omit non-chat models. LM Studio's REST
            // inventory exposes the actual type even for arbitrary file names.
            return data["models"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|entry| entry["type"] == "decision")
                .filter_map(|entry| {
                    let id = entry["key"].as_str()?;
                    let mut row = named(&self.name, id);
                    row.name = entry["display_name"].as_str().map(str::to_owned);
                    Some(row)
                })
                .collect();
        }
        // Match only aliases visible to this credential. Keep deployment details private.
        let aliases = data["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|entry| marker(&entry["model_info"]["mode"]))
            .filter_map(|entry| {
                let id = entry["model_name"].as_str()?;
                let wire = if matches!(
                    entry["litellm_params"]["custom_llm_provider"].as_str(),
                    Some("openai" | "azure")
                ) || entry["model_info"]["mode"] == "evaluation"
                {
                    Wire::OpenAi
                } else {
                    Wire::SystemOneText
                };
                Some((id, wire))
            })
            .collect::<std::collections::HashMap<_, _>>();
        available
            .iter()
            .filter(|m| m.capabilities.decision != Some(false))
            .filter_map(|m| {
                let wire = aliases.get(m.id.as_str())?;
                let mut row = m.clone();
                row.capabilities.native_decision = Some(*wire);
                Some(row)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::AuthStyle;
    use serde_json::json;

    fn adapter(name: &str) -> ChatCompletionsApiCompatibleProvider {
        ChatCompletionsApiCompatibleProvider::new(
            name,
            "https://example.invalid/v1",
            "key",
            AuthStyle::Bearer,
        )
    }

    #[test]
    fn authority_metadata_handles_aliases_and_private_inventories() {
        let entry: CompatModelEntry = serde_json::from_value(json!({
            "id":"alias","supported_endpoints":["/v1/decisions"]
        }))
        .unwrap();
        assert_eq!(entry.decision_protocol("sglang"), Some(Wire::OpenAi));
        assert_eq!(entry.decision_protocol("venice"), None);
        let lm = adapter("lmstudio");
        let models = lm.local_decision_rows(
            &json!({"models":[
            {"type":"decision","key":"custom","display_name":"Team model"},
            {"type":"llm","key":"other"}]}),
            &[],
        );
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].id, "custom");
        let proxy = adapter("litellm");
        let selected = proxy.local_decision_rows(
            &json!({"data":[
            {"model_name":"alias","model_info":{"mode":"evaluation"}},
            {"model_name":"hidden","model_info":{"mode":"decisions"}}]}),
            &[named("litellm", "alias")],
        );
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].id, "alias");
        assert_eq!(selected[0].capabilities.native_decision, Some(Wire::OpenAi));
        assert!(!proxy.stock_decision_base());
        let friendli = ChatCompletionsApiCompatibleProvider::new(
            "friendli",
            crate::provider_definition("friendli")
                .unwrap()
                .default_base_url
                .unwrap(),
            "key",
            AuthStyle::Bearer,
        );
        assert_eq!(
            friendli.decision_route().unwrap().0,
            "https://api.friendli.ai/dedicated/v1"
        );
        let rows = friendli.normalize_models(
            serde_json::from_value(json!({"data":[
                {"id":"deployment-1","supported_endpoints":["/v1/systemone"]},
                {"id":"deployment-2","root":"nvidia/NVIDIA-Nemotron-3.5-Decision-8B-BF16"}
            ]}))
            .unwrap(),
        );
        assert_eq!(rows[0].id, "deployment-1");
        assert_eq!(rows[0].capabilities.decision, Some(true));
        assert_eq!(rows[1].capabilities.decision, None);
    }

    #[tokio::test]
    async fn compatible_native_models_do_not_require_chat_tools_or_public_aliases() {
        let p = adapter("deepinfra");
        let models = p.normalize_models(
            serde_json::from_value(json!({"data":[
                {"id":"native","type":"decision"},
                {"id":"negative","capabilities":{"decision":false},"type":"decision"},
                {"id":"chat","type":"chat"}
            ]}))
            .unwrap(),
        );
        let found = p.discover_decisions(&models).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, "native");
        assert!(
            adapter("groq")
                .discover_decisions(&models)
                .await
                .unwrap()
                .is_empty()
        );
    }
}
