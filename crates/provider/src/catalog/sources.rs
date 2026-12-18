//! Source-specific transforms and provider routing. No I/O and no generated
//! catalog lookups: new source entries follow the same rules as saved fixtures.
use super::compatibility::{effort_map, together};
use super::rules::*;
use super::*;
use std::collections::BTreeSet;
const WORKERS: &str = "https://api.cloudflare.com/client/v4/accounts/{CLOUDFLARE_ACCOUNT_ID}/ai/v1";
const CF_PREFIX: &str =
    "https://gateway.ai.cloudflare.com/v1/{CLOUDFLARE_ACCOUNT_ID}/{CLOUDFLARE_GATEWAY_ID}";
fn entries<'a>(data: &'a Value, provider: &str) -> impl Iterator<Item = (&'a String, &'a Value)> {
    data[provider]["models"]
        .as_object()
        .into_iter()
        .flat_map(|m| m.iter())
}
fn constrained_compat() -> Value {
    json!({"supportsStore":false,"supportsDeveloperRole":false,"supportsReasoningEffort":false,"maxTokensField":"max_tokens","supportsStrictMode":false,"supportsLongCacheRetention":false})
}

pub(super) fn models_dev(
    data: &Value,
    nvidia: &Value,
    strict: bool,
) -> Result<(Vec<Candidate>, BTreeSet<&'static str>)> {
    let mut result = Vec::new();
    let mut specialized = BTreeSet::new();
    let specs = [
        (
            "amazon-bedrock",
            "amazon-bedrock",
            "bedrock-converse-stream",
            "https://bedrock-runtime.us-east-1.amazonaws.com",
        ),
        (
            "anthropic",
            "anthropic",
            "anthropic-messages",
            "https://api.anthropic.com",
        ),
        (
            "google",
            "google",
            "google-generative-ai",
            "https://generativelanguage.googleapis.com/v1beta",
        ),
        (
            "google-vertex",
            "google-vertex",
            "google-vertex",
            "https://{location}-aiplatform.googleapis.com",
        ),
        (
            "openai",
            "openai",
            "openai-responses",
            "https://api.openai.com/v1",
        ),
        (
            "deepseek",
            "deepseek",
            "openai-completions",
            "https://api.deepseek.com",
        ),
        (
            "groq",
            "groq",
            "openai-completions",
            "https://api.groq.com/openai/v1",
        ),
        // Keep standard API metadata separate from the coding subscription
        // sources below. Source data remains the owner of limits and pricing.
        (
            "zai",
            "zai-standard",
            "openai-completions",
            "https://api.z.ai/api/paas/v4",
        ),
        (
            "zhipuai",
            "glm",
            "openai-completions",
            "https://open.bigmodel.cn/api/paas/v4",
        ),
        (
            "cerebras",
            "cerebras",
            "openai-completions",
            "https://api.cerebras.ai/v1",
        ),
        (
            "cloudflare-workers-ai",
            "cloudflare-workers-ai",
            "openai-completions",
            WORKERS,
        ),
        ("xai", "xai", "openai-responses", "https://api.x.ai/v1"),
        (
            "mistral",
            "mistral",
            "mistral-conversations",
            "https://api.mistral.ai",
        ),
        (
            "huggingface",
            "huggingface",
            "openai-completions",
            "https://router.huggingface.co/v1",
        ),
        (
            "minimax",
            "minimax",
            "anthropic-messages",
            "https://api.minimax.io/anthropic",
        ),
        (
            "minimax-cn",
            "minimax-cn",
            "anthropic-messages",
            "https://api.minimaxi.com/anthropic",
        ),
        (
            "xiaomi",
            "xiaomi",
            "openai-completions",
            "https://api.xiaomimimo.com/v1",
        ),
        (
            "xiaomi-token-plan-cn",
            "xiaomi-token-plan-cn",
            "openai-completions",
            "https://token-plan-cn.xiaomimimo.com/v1",
        ),
        (
            "xiaomi-token-plan-ams",
            "xiaomi-token-plan-ams",
            "openai-completions",
            "https://token-plan-ams.xiaomimimo.com/v1",
        ),
        (
            "xiaomi-token-plan-sgp",
            "xiaomi-token-plan-sgp",
            "openai-completions",
            "https://token-plan-sgp.xiaomimimo.com/v1",
        ),
    ];
    for (source, provider, api, url) in specs {
        specialized.insert(provider);
        for (id, m) in entries(data, source) {
            if m["tool_call"] != true {
                continue;
            }
            if provider == "amazon-bedrock"
                && (BEDROCK_INFERENCE_PROFILE_ONLY_MODEL_IDS.contains(&id.as_str())
                    || id.starts_with("ai21.jamba")
                    || id.starts_with("mistral.mistral-7b-instruct-v0"))
            {
                continue;
            }
            if provider == "openai"
                && MODELS_DEV_OPENAI_UNSUPPORTED_MODEL_IDS.contains(&id.as_str())
            {
                continue;
            }
            if provider == "google-vertex"
                && (!id.starts_with("gemini-") || id == "gemini-3.1-flash-lite-preview")
            {
                continue;
            }
            if provider.starts_with("xiaomi") && m["status"] == "deprecated" {
                continue;
            }
            let alias = match id.as_str() {
                "gemini-flash-latest" => Some("gemini-3.5-flash"),
                "gemini-flash-lite-latest" => Some("gemini-3.1-flash-lite"),
                _ => None,
            };
            let effective = if matches!(provider, "google" | "google-vertex") {
                alias
                    .and_then(|a| data[source]["models"].get(a))
                    .unwrap_or(m)
            } else {
                m
            };
            let mut candidate = base(provider, id, api, url, effective, (4096, 4096));
            if matches!(provider, "google" | "google-vertex")
                && let Some(resolved) = alias.filter(|a| data[source]["models"].get(*a).is_some())
            {
                // Retain the identity of the existing source alias resolution;
                // effort names alone do not identify a budget/level protocol.
                candidate.model["sourceGeneration"]["resolvedModelId"] = json!(resolved);
            }
            candidate.model["name"] =
                json!(m["name"].as_str().filter(|s| !s.is_empty()).unwrap_or(id));
            if matches!(provider, "glm" | "zai-standard") {
                // These are native CN/global GLM endpoints, not hosted relays.
                // Use the same documented controls as the coding profiles,
                // with each profile's own updateable source options and limits.
                // https://docs.z.ai/guides/llm/glm-5.3
                candidate.compat(json!({"supportsDeveloperRole":false,"thinkingFormat":"zai"}));
                if let Some(mut map) = effort_map(&m["reasoning_options"]) {
                    if matches!(id.as_str(), "glm-5.2" | "glm-5.2-highspeed") {
                        map["off"] = json!("none");
                    }
                    candidate.thinking(map);
                    candidate.compat(json!({"supportsReasoningEffort":true}));
                }
            }
            match provider {
                "amazon-bedrock"=>{if id.starts_with("eu."){candidate.model["baseUrl"]=json!("https://bedrock-runtime.eu-central-1.amazonaws.com");}
if m["structured_output"]==true {candidate.compat(json!({"supportsStrictMode":true}));}},
                "google-vertex"=>{candidate.model["cost"]["cacheWrite"]=json!(0);if id=="gemini-2.5-flash"{candidate.model["cost"]["cacheRead"]=json!(0.03);}},
                "cloudflare-workers-ai"=>candidate.compat(json!({"sendSessionAffinityHeaders":true})),
                "xai"=>candidate.compat(json!({"supportsLongCacheRetention":false})),
                "mistral"=>{if m["cost"]["cache_read"].is_null(){candidate.model["cost"]["cacheRead"]=m["cost"]["input"].as_f64().map(|v|json!(round(v*0.1))).unwrap_or(Value::Null);}},
                "huggingface"=>candidate.compat(json!({"supportsDeveloperRole":false})),
                p if p.starts_with("xiaomi")=>candidate.compat(json!({"requiresReasoningContentOnAssistantMessages":true,"thinkingFormat":"deepseek"})),
                _=>{}
            }
            result.push(candidate);
        }
    }
    specialized.insert("cloudflare-ai-gateway");
    let mut cloudflare_ids = BTreeSet::new();
    for (prefixed, m) in entries(data, "cloudflare-ai-gateway") {
        if m["tool_call"] != true {
            continue;
        }
        let Some((upstream, native)) = prefixed.split_once('/') else {
            continue;
        };
        let (id, api, path) = match upstream {
            "openai" => (native, "openai-responses", "openai"),
            "anthropic" => (native, "anthropic-messages", "anthropic"),
            "workers-ai" => (prefixed.as_str(), "openai-completions", "compat"),
            _ => continue,
        };
        let mut c = base(
            "cloudflare-ai-gateway",
            id,
            api,
            &format!("{CF_PREFIX}/{path}"),
            m,
            (4096, 4096),
        );
        if upstream != "openai" {
            c.compat(json!({"sendSessionAffinityHeaders":true}));
        }
        cloudflare_ids.insert(id.to_owned());
        result.push(c);
    }
    for (id, m) in entries(data, "cloudflare-workers-ai") {
        let id = format!("workers-ai/{id}");
        if m["tool_call"] != true || !cloudflare_ids.insert(id.clone()) {
            continue;
        }
        let mut c = base(
            "cloudflare-ai-gateway",
            &id,
            "openai-completions",
            &format!("{CF_PREFIX}/compat"),
            m,
            (4096, 4096),
        );
        c.compat(json!({"sendSessionAffinityHeaders":true}));
        result.push(c);
    }
    specialized.insert("nvidia");
    let mut live = BTreeMap::new();
    for m in nvidia["data"].as_array().into_iter().flatten() {
        let id = text(&m["id"]);
        live.insert(id.to_owned(), id);
        live.insert(id.to_lowercase().replace('_', "."), id);
    }
    for (id, m) in entries(data, "nvidia") {
        if m["tool_call"] != true
            || !has(&m["modalities"]["input"], "text")
            || !has(&m["modalities"]["output"], "text")
        {
            continue;
        }
        let Some(id) = live
            .get(id)
            .or_else(|| live.get(&id.to_lowercase().replace('_', ".")))
        else {
            continue;
        };
        if NVIDIA_NIM_UNSUPPORTED_MODELS.contains(id) {
            continue;
        }
        let mut c = base(
            "nvidia",
            id,
            "openai-completions",
            "https://integrate.api.nvidia.com/v1",
            m,
            (4096, 4096),
        );
        c.compat(constrained_compat());
        c.model["headers"] = json!({"NVCF-POLL-SECONDS":"3600"});
        result.push(c);
    }
    for (source, provider, url) in [
        (
            "zai-coding-plan",
            "zai",
            "https://api.z.ai/api/coding/paas/v4",
        ),
        (
            "zhipuai-coding-plan",
            "zai-coding-cn",
            "https://open.bigmodel.cn/api/coding/paas/v4",
        ),
    ] {
        specialized.insert(provider);
        for (id, m) in entries(data, source) {
            if m["tool_call"] != true {
                continue;
            }
            let mut c = base(provider, id, "openai-completions", url, m, (4096, 4096));
            c.model["cost"] = cost(data["zai"]["models"][id].get("cost").unwrap_or(&m["cost"]));
            c.compat(json!({"supportsDeveloperRole":false,"thinkingFormat":"zai"}));
            if let Some(mut map) = effort_map(&m["reasoning_options"]) {
                if matches!(id.as_str(), "glm-5.2" | "glm-5.2-highspeed") {
                    map["off"] = json!("none");
                }
                c.thinking(map);
                c.compat(json!({"supportsReasoningEffort":true}));
            }
            if !ZAI_TOOL_STREAM_UNSUPPORTED_MODELS.contains(&id.as_str()) {
                c.compat(json!({"zaiToolStream":true}));
            }
            result.push(c);
        }
    }
    specialized.insert("together");
    let together_source = ["together", "togetherai", "together-ai"]
        .into_iter()
        .find(|p| !data[*p].is_null())
        .unwrap_or("together");
    for (id, m) in entries(data, together_source) {
        if m["tool_call"] != true || m["status"] == "deprecated" {
            continue;
        }
        let mut c = base(
            "together",
            id,
            "openai-completions",
            "https://api.together.ai/v1",
            m,
            (4096, 4096),
        );
        together(&mut c);
        result.push(c);
    }
    specialized.insert("baseten");
    for (id, m) in entries(data, "baseten") {
        if m["status"] == "deprecated" {
            continue;
        }
        let glm = matches!(id.as_str(), "zai-org/GLM-5.2" | "zai-org/GLM-5.2-Fast");
        let options = m["reasoning_options"].as_array();
        let toggle = glm || options.is_some_and(|v| v.iter().any(|o| o["type"] == "toggle"));
        let effort = glm || options.is_some_and(|v| v.iter().any(|o| o["type"] == "effort"));
        let mut c = base(
            "baseten",
            id,
            "openai-completions",
            "https://inference.baseten.co/v1",
            m,
            (4096, 4096),
        );
        c.reasoning_options = Value::Null;
        c.compat(constrained_compat());
        c.compat(json!({"supportsUsageInStreaming":true,"supportsStrictMode":true}));
        if effort {
            c.compat(json!({"supportsReasoningEffort":true,"thinkingFormat":"openai"}));
        }
        if toggle {
            c.compat(json!({"thinkingFormat":"baseten","chatTemplateArgs":{"enable_thinking":{"$var":"thinking.enabled"}}}));
        }
        if glm {
            c.model["input"] = json!(["text"]);
            c.model["inputOrigin"] = json!({"kind":"override","expression":"existing Pi Baseten GLM compatibility projection; raw modalities retained in sourceMetadata"});
            c.thinking(json!({"off":"none","minimal":null,"low":null,"medium":null,"high":"high","xhigh":null,"max":"max"}));
        } else if toggle {
            c.thinking(json!({"off":"off","minimal":null,"low":null,"medium":null,"high":"high","xhigh":null,"max":null}));
        } else if let Some(map) = effort_map(&m["reasoning_options"]) {
            c.thinking(map);
        }
        result.push(c);
    }
    specialized.insert("fireworks");
    for (id, m) in entries(data, "fireworks-ai") {
        if m["tool_call"] != true {
            continue;
        }
        let openai = id.contains("glm-") || id.contains("kimi-k3");
        let mut c = base(
            "fireworks",
            id,
            if openai {
                "openai-completions"
            } else {
                "anthropic-messages"
            },
            if openai {
                "https://api.fireworks.ai/inference/v1"
            } else {
                "https://api.fireworks.ai/inference"
            },
            m,
            (4096, 4096),
        );
        c.compat(json!({"sendSessionAffinityHeaders":true,"supportsLongCacheRetention":false}));
        if openai {
            c.compat(json!({"supportsStore":false,"supportsDeveloperRole":false}));
        } else {
            c.compat(json!({"supportsEagerToolInputStreaming":false,"supportsCacheControlOnTools":false}));
        }
        if id.contains("kimi-k3") {
            c.compat(json!({"requiresReasoningContentOnAssistantMessages":true,"thinkingFormat":"openai","deferredToolsMode":"kimi"}));
        }
        result.push(c);
    }
    for provider in ["opencode", "opencode-go"] {
        let url = if provider == "opencode" {
            "https://opencode.ai/zen"
        } else {
            "https://opencode.ai/zen/go"
        };
        specialized.insert(provider);
        for (id, m) in entries(data, provider) {
            if m["tool_call"] != true || m["status"] == "deprecated" {
                continue;
            }
            let api = match text(&m["provider"]["npm"]) {
                "@ai-sdk/openai" => "openai-responses",
                "@ai-sdk/anthropic" => "anthropic-messages",
                "@ai-sdk/google" => "google-generative-ai",
                _ => "openai-completions",
            };
            let mut c = base(
                provider,
                id,
                api,
                &if api == "anthropic-messages" {
                    url.into()
                } else {
                    format!("{url}/v1")
                },
                m,
                (4096, 4096),
            );
            if api == "openai-responses" {
                c.compat(json!({"sessionAffinityFormat":"openai-nosession"}));
            }
            if m["provider"]["npm"] == "@ai-sdk/alibaba" {
                c.compat(json!({"cacheControlFormat":"anthropic"}));
            }
            if provider == "opencode" && id == "grok-build-0.1" {
                c.compat(json!({"supportsReasoningEffort":false}));
            }
            if id == "kimi-k2.6" {
                c.compat(json!({"thinkingFormat":"deepseek","supportsReasoningEffort":false}));
            }
            if provider == "opencode-go"
                && matches!(
                    id.as_str(),
                    "minimax-m2.7" | "qwen3.5-plus" | "qwen3.6-plus"
                )
            {
                c.model["api"] = json!("openai-completions");
                c.model["baseUrl"] = json!(format!("{url}/v1"));
                if id.starts_with("qwen") {
                    c.compat(json!({"thinkingFormat":"qwen"}));
                }
            }
            if c.api() == "openai-completions" {
                c.compat(json!({"maxTokensField":"max_tokens"}));
                if OPENCODE_OPENAI_COMPLETIONS_LONG_CACHE_RETENTION_UNSUPPORTED_MODELS
                    .contains(&format!("{provider}:{id}").as_str())
                {
                    c.compat(json!({"supportsLongCacheRetention":false}));
                }
            }
            result.push(c);
        }
    }
    specialized.insert("github-copilot");
    for (id, m) in entries(data, "github-copilot") {
        if m["tool_call"] != true || m["status"] == "deprecated" {
            continue;
        }
        let claude = ["haiku", "sonnet", "opus", "fable"].iter().any(|family| {
            ["4", "5"].iter().any(|v| {
                let prefix = format!("claude-{family}-{v}");
                id == &prefix
                    || id.starts_with(&format!("{prefix}."))
                    || id.starts_with(&format!("{prefix}-"))
            })
        });
        let api = if claude {
            "anthropic-messages"
        } else if ["grok-", "gpt-5", "oswe", "mai-"]
            .iter()
            .any(|prefix| id.starts_with(prefix))
        {
            "openai-responses"
        } else {
            "openai-completions"
        };
        let mut c = base(
            "github-copilot",
            id,
            api,
            "https://api.individual.githubcopilot.com",
            m,
            (128000, 8192),
        );
        c.model["headers"] = json!({"User-Agent":"GitHubCopilotChat/0.35.0","Editor-Version":"vscode/1.107.0","Editor-Plugin-Version":"copilot-chat/0.35.0","Copilot-Integration-Id":"vscode-chat"});
        let tiers: Vec<_> = m["cost"]["tiers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|t| t["tier"]["type"] == "context" && !t["tier"]["size"].is_null())
            .map(|t| {
                let mut v = cost(t);
                v["inputTokensAbove"] = t["tier"]["size"].clone();
                v
            })
            .collect();
        if !tiers.is_empty() {
            c.model["cost"]["tiers"] = json!(tiers);
        }
        if api == "openai-completions" {
            c.compat(json!({"supportsStore":false,"supportsDeveloperRole":false,"supportsReasoningEffort":false}));
        }
        result.push(c);
    }
    specialized.insert("kimi-coding");
    for (id, m) in entries(data, "kimi-for-coding") {
        if m["tool_call"] != true {
            continue;
        }
        let alias = matches!(id.as_str(), "k2p5" | "k2p6" | "k2p7");
        if alias
            && data["kimi-for-coding"]["models"]
                .get("kimi-for-coding")
                .is_some()
        {
            continue;
        }
        let id = if alias { "kimi-for-coding" } else { id };
        let mut c = base(
            "kimi-coding",
            id,
            "anthropic-messages",
            "https://api.kimi.com/coding",
            m,
            (4096, 4096),
        );
        if alias {
            c.model["name"] = json!("Kimi For Coding");
        }
        c.compat(json!({"forceAdaptiveThinking":true}));
        if matches!(id, "k3" | "kimi-for-coding") {
            c.compat(json!({"allowEmptySignature":true}));
        }
        if id == "k3" {
            c.model["reasoning"] = json!(true);
        }
        let rates = match id {
            "k3" => [3., 15., 0.3, 0.],
            "kimi-for-coding" => [0.95, 4., 0.19, 0.],
            "kimi-for-coding-highspeed" => [1.9, 8., 0.38, 0.],
            "kimi-k2-thinking" => [0.6, 2.5, 0.15, 0.],
            _ => [0.; 4],
        };
        for (key, rate) in ["input", "output", "cacheRead", "cacheWrite"]
            .into_iter()
            .zip(rates)
        {
            if number(&c.model["cost"][key]) == 0. {
                c.model["cost"][key] = json!(rate);
            }
        }
        result.push(c);
    }
    for (provider, url) in [
        ("moonshotai", "https://api.moonshot.ai/v1"),
        ("moonshotai-cn", "https://api.moonshot.cn/v1"),
    ] {
        specialized.insert(provider);
        for (id, m) in entries(data, provider) {
            if m["tool_call"] != true {
                continue;
            }
            let mut c = base(provider, id, "openai-completions", url, m, (4096, 4096));
            c.compat(json!({"supportsStore":false,"supportsDeveloperRole":false,"supportsReasoningEffort":false,"maxTokensField":"max_tokens","supportsStrictMode":false,"thinkingFormat":"deepseek"}));
            if id == "kimi-k3" {
                c.model["reasoning"] = json!(true);
                c.compat(json!({"requiresReasoningContentOnAssistantMessages":true,"deferredToolsMode":"kimi","thinkingFormat":"openai","supportsReasoningEffort":true}));
                for (key, rate) in ["input", "output", "cacheRead", "cacheWrite"]
                    .into_iter()
                    .zip([3., 15., 0.3, 0.])
                {
                    if number(&c.model["cost"][key]) == 0. {
                        c.model["cost"][key] = json!(rate);
                    }
                }
            }
            result.push(c);
        }
    }
    for (source, provider, region, individual) in [
        (
            "alibaba-token-plan",
            "qwen-token-plan",
            "ap-southeast-1",
            false,
        ),
        (
            "alibaba-token-plan",
            "qwen-token-plan-individual",
            "ap-southeast-1",
            true,
        ),
        (
            "alibaba-token-plan-cn",
            "qwen-token-plan-cn",
            "cn-beijing",
            false,
        ),
    ] {
        let mut emitted = BTreeSet::new();
        specialized.insert(provider);
        for (id, m) in entries(data, source) {
            if m["tool_call"] != true
                || QWEN_TOKEN_PLAN_EXCLUDED_MODEL_IDS.contains(&id.as_str())
                || individual && !QWEN_TOKEN_PLAN_INDIVIDUAL_MODEL_IDS.contains(&id.as_str())
            {
                continue;
            }
            let map=effort_map(&m["reasoning_options"]).or_else(||QWEN_TOKEN_PLAN_REASONING_EFFORT_FALLBACK_MODEL_IDS.contains(&id.as_str()).then(||json!({"minimal":null,"low":null,"medium":null,"high":"high","xhigh":null,"max":"max"})));
            let mut c = base(
                provider,
                id,
                "openai-completions",
                &format!("https://token-plan.{region}.maas.aliyuncs.com/compatible-mode/v1"),
                m,
                (4096, 4096),
            );
            c.reasoning_options = Value::Null;
            c.compat(json!({"thinkingFormat":"qwen","supportsDeveloperRole":false,"supportsStore":false,"supportsReasoningEffort":map.is_some()}));
            if let Some(map) = map {
                c.thinking(map);
            }
            emitted.insert(id.as_str());
            result.push(c);
        }
        if individual && strict {
            ensure!(
                emitted
                    == QWEN_TOKEN_PLAN_INDIVIDUAL_MODEL_IDS
                        .iter()
                        .copied()
                        .collect(),
                "incomplete Qwen individual model allowlist"
            );
        }
    }
    Ok((result, specialized))
}

/// Supplemental registered brands have lower precedence than specialized
/// routes and existing explicit corrections, even when a route emits zero rows.
pub(super) fn registered_supplements(
    data: &Value,
    specialized: &BTreeSet<&str>,
    existing: &[Candidate],
) -> Vec<Candidate> {
    let mut result: Vec<Candidate> = Vec::new();
    // Extend the existing dynamic source path to registered compatible brands.
    // Specialized transforms above retain precedence. Missing named data does
    // not inherit the modalities of a similarly named upstream model.
    for definition in crate::definition::provider_definitions() {
        let provider = definition.name;
        if matches!(
            provider,
            "openai"
                | "anthropic"
                | "gemini"
                | "bedrock"
                | "copilot"
                | "azure-openai"
                | "ollama"
                // The native /models route below owns this gateway's identities
                // and filters. models.dev must not refill rejected native rows.
                | "openrouter"
                | "vercel-ai-gateway"
                | "local"
                | "telnyx"
                | "glm"
                | "custom"
        ) {
            continue;
        }
        // Never refill entries intentionally filtered by specialized routing
        // (notably NVIDIA's live model list and provider-specific exclusions).
        if specialized.contains(crate::catalog::catalog_provider(provider).as_str())
            || specialized.iter().any(|route| {
                crate::definition::provider_definition(route)
                    .map_or(*route == provider, |d| d.name == provider)
            })
        {
            continue;
        }
        let Some(url) = definition.default_base_url else {
            continue;
        };
        // Reuse canonical aliases and source-declared endpoint identity rather
        // than a second provider-name table. Ambiguous identities stay unknown.
        let source = if data[provider]["models"].is_object() {
            provider
        } else {
            let matches = data
                .as_object()
                .into_iter()
                .flat_map(|providers| providers.iter())
                .filter(|(name, value)| {
                    value["models"].is_object()
                        && (crate::definition::provider_definition(name)
                            .is_some_and(|d| d.name == provider)
                            || value["api"].as_str() == Some(url))
                })
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>();
            let [source] = matches.as_slice() else {
                continue;
            };
            *source
        };
        for (id, model) in entries(data, source) {
            if model["tool_call"] != true
                || model["status"] == "deprecated"
                || result
                    .iter()
                    .chain(existing.iter())
                    .any(|c| c.provider() == provider && c.id() == id)
            {
                continue;
            }
            let mut candidate = base(provider, id, "openai-completions", url, model, (4096, 4096));
            // A list of effort names alone does not establish a wire format.
            // These profiles document the standard Chat effort field.
            // Sources: each vendor's Chat schema, recorded in G04 coverage.
            if !matches!(
                provider,
                "deepinfra" | "friendli" | "venice" | "synthetic" | "nebius" | "cohere"
            ) {
                candidate.compat(json!({"supportsReasoningEffort":false}));
            }
            candidate.compat(json!({"maxTokensField":"max_tokens"}));
            if provider == "cohere" && model["reasoning"] == true {
                // Compatibility API documents only none/high, corresponding
                // to off/on, including toggle-only source entries.
                candidate.thinking(json!({"off":"none","minimal":null,"low":null,
                    "medium":null,"high":"high","xhigh":null,"max":null}));
                candidate.compat(
                    json!({"generationSource":"https://docs.cohere.com/docs/compatibility-api"}),
                );
            }
            if provider == "novita" {
                // Official Chat schema documents the switch for these families;
                // a generic toggle in source metadata does not prove this field.
                let supports_off = matches!(
                    id.as_str(),
                    "zai-org/glm-4.5"
                        | "deepseek/deepseek-v3.1"
                        | "deepseek/deepseek-v3.1-terminus"
                        | "deepseek/deepseek-v3.2-exp"
                );
                candidate.compat(json!({"thinkingFormat":"novita","supportsThinkingToggle":supports_off,
                    "generationSource":"https://docs.novita.ai/api-reference/model-apis-llm-create-chat-completion"}));
            }
            if provider == "siliconflow" {
                candidate.compat(json!({"thinkingFormat":"siliconflow",
                    "supportsThinkingToggle":model["reasoning_options"].as_array().is_some_and(|o| o.iter().any(|o| o["type"] == "toggle")),
                    "generationCapIncludesThinking":false,
                    "generationSource":"https://docs.siliconflow.cn/docs/api/chat-completions-post"}));
            }
            result.push(candidate);
        }
    }
    result
}

// Shared source-unit conversion, not a tariff table. Invalid known values
// remain invalid through validation instead of overflow serializing as null.
fn per_token_rate(value: &Value) -> Value {
    let converted = value
        .as_str()
        .and_then(|s| s.parse::<f64>().ok())
        .or_else(|| value.as_f64())
        .filter(|v| v.is_finite() && *v >= 0.)
        .map(|v| round(v * 1_000_000.));
    match converted {
        Some(v) if v.is_finite() => json!(v),
        Some(_) => json!("invalid_scaled_source_rate"),
        None => value.clone(),
    }
}

pub(super) fn openrouter(data: &Value) -> Vec<Candidate> {
    data["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|m| has(&m["supported_parameters"], "tools"))
        .map(|m| {
            let id = text(&m["id"]);
            let anthropic = id.starts_with("anthropic/") && !id.ends_with(":batch");
            let mut c = base(
                "openrouter",
                id,
                if anthropic {
                    "anthropic-messages"
                } else {
                    "openai-completions"
                },
                if anthropic {
                    "https://openrouter.ai/api"
                } else {
                    "https://openrouter.ai/api/v1"
                },
                &json!({}),
                (4096, 4096),
            );
            if let Some(name) = m["name"].as_str().filter(|name| !name.trim().is_empty()) {
                c.model["name"] = json!(name);
            }
            // This source's candidates were filtered by supported_parameters.
            c.tool_calling = Some(has(&m["supported_parameters"], "tools"));
            c.model["reasoning"] = json!(has(&m["supported_parameters"], "reasoning"));
            // Explicit arrays preserve audio/video/file. Legacy modality strings
            // describe the same contract; absent metadata stays unknown.
            let input = m["architecture"]["input_modalities"].as_array().cloned()
                .or_else(|| m["architecture"]["modality"].as_str()
                    .and_then(|v| v.split_once("->"))
                    .map(|(input, _)| input.split('+').map(|v| json!(v)).collect()));
            c.model["input"] = json!(input.clone().unwrap_or_default());
            c.model["inputOrigin"] = json!({"kind":if input.is_some(){"source"}else{"fallback"},"expression":"openrouter.architecture.input_modalities or modality"});
            c.model["sourceMetadata"] = json!({
                "architecture":m["architecture"],
                "description":m["description"].as_str(),
            });
            c.model["output"] = m["architecture"]["output_modalities"].clone();
            let context = if number(&m["top_provider"]["context_length"]) != 0. {
                &m["top_provider"]["context_length"]
            } else {
                &m["context_length"]
            };
            (c.model["contextWindow"], c.context_origin) =
                limit(context, 4096, "openrouter.context_length");
            (c.model["maxTokens"], c.output_origin) = limit(
                &m["top_provider"]["max_completion_tokens"],
                4096,
                "openrouter.max_completion_tokens",
            );
            for (key, source) in [
                ("input", "prompt"),
                ("output", "completion"),
                ("cacheRead", "input_cache_read"),
                ("cacheWrite", "input_cache_write"),
            ] {
                c.model["cost"][key] = match &m["pricing"][source] {
                    Value::Null => Value::Null,
                    // The pinned Models API snapshot uses -1 for Auto Router's
                    // dynamic selected-model tariff, not a negative/free rate.
                    // Contract: https://openrouter.ai/docs/guides/routing/routers/auto-router
                    // Scope this exception to documented auto slugs and token
                    // input/output fields; other negative/malformed rates fail validation.
                    value
                        if matches!(id, "openrouter/auto" | "openrouter/auto-beta")
                            && matches!(source, "prompt" | "completion")
                            && (value.as_str() == Some("-1") || value.as_f64() == Some(-1.)) =>
                    {
                        Value::Null
                    }
                    value => per_token_rate(value),
                };
            }
            c.model["pricingSource"] =
                json!({"url":SOURCE_URLS[1],"units":"USD_per_token","raw":m["pricing"]});
            if matches!(id, "openrouter/auto" | "openrouter/auto-beta")
                && ["prompt", "completion"].iter().any(|key| {
                    m["pricing"][key].as_str() == Some("-1")
                        || m["pricing"][key].as_f64() == Some(-1.)
                })
            {
                c.model["pricingSource"]["unknownRateContract"] = json!({
                    "reason":"dynamic_selected_model_tariff", "sentinel":-1,
                    "url":"https://openrouter.ai/docs/guides/routing/routers/auto-router"
                });
            }
            let reasoning = &m["reasoning"];
            let mandatory = reasoning["mandatory"] == true;
            if let Some(mut map) =
                effort_map(&json!([{"type":"effort","values":reasoning["supported_efforts"]}]))
            {
                map["off"] = if mandatory {
                    Value::Null
                } else {
                    json!("none")
                };
                c.thinking(map);
            } else if mandatory {
                c.thinking(json!({"off":null}));
            }
            c
        })
        .collect()
}
pub(super) fn vercel_model(m: &Value) -> Option<Candidate> {
    let id = m["id"].as_str().filter(|id| !id.trim().is_empty())?;
    let mut c = base(
        "vercel-ai-gateway",
        id,
        "openai-responses",
        "https://ai-gateway.vercel.sh/v1",
        m,
        (4096, 4096),
    );
    c.model["pricingSource"] =
        json!({"url":SOURCE_URLS[2],"units":"USD_per_token","raw":m["pricing"]});
    c.model["reasoning"] = json!(
        has(&m["tags"], "reasoning")
            || m["reasoning_options"]
                .as_array()
                .is_some_and(|v| !v.is_empty())
    );
    c.tool_calling = crate::catalog::tool_support_from_marker_list(&m["tags"], "tool-use");
    c.model["toolCalling"] = c.tool_calling.map_or(Value::Null, |v| json!(v));
    for (field, legacy) in [
        ("input", "input_modalities"),
        ("output", "output_modalities"),
    ] {
        let current = &m["modalities"][field];
        let valid = |v: &Value| v.as_array().is_some_and(|v| v.iter().all(Value::is_string));
        let (value, expression, kind) = if valid(current) {
            (
                current.clone(),
                format!("vercel.modalities.{field}"),
                "source",
            )
        } else if current.is_null() && valid(&m[legacy]) {
            (
                m[legacy].clone(),
                format!("vercel.{legacy} (legacy schema)"),
                "source",
            )
        } else if field == "input" && has(&m["tags"], "vision") {
            (
                json!(["image"]),
                "vercel positive vision tag".into(),
                "partial",
            )
        } else {
            (json!([]), format!("vercel.{field} unknown"), "fallback")
        };
        c.model[field] = value;
        c.model[format!("{field}Origin")] = json!({"kind":kind,"expression":expression});
    }
    (c.model["contextWindow"], c.context_origin) =
        limit(&m["context_window"], 4096, "vercel.context_window");
    (c.model["maxTokens"], c.output_origin) = limit(&m["max_tokens"], 4096, "vercel.max_tokens");
    c.model["vercelLimitOrigins"] =
        json!({"contextWindow":c.context_origin,"maxTokens":c.output_origin});
    for (key, source) in [
        ("input", "input"),
        ("output", "output"),
        ("cacheRead", "input_cache_read"),
        ("cacheWrite", "input_cache_write"),
    ] {
        c.model["cost"][key] = per_token_rate(&m["pricing"][source]);
    }
    // Variable/tiered tariffs are retained as source evidence; the runtime's
    // pricing estimator must not interpret the floor as an exact account bill.
    if m["pricing"]["varies_by_provider"] == true
        || m["pricing"].as_object().is_some_and(|pricing| {
            pricing
                .keys()
                .any(|key| key == "tiers" || key.ends_with("_tiers"))
        })
    {
        c.model["pricingSource"]["unknownRateContract"] =
            json!({"reason":"variable_vercel_tariff"});
    }
    if let Some(temperature) = m["temperature"].as_bool() {
        c.compat(json!({"supportsTemperature":temperature}));
    }
    Some(c)
}

pub(super) fn vercel_chat_eligible(m: &Value) -> bool {
    let output = if m["modalities"]["output"].is_null() {
        &m["output_modalities"]
    } else {
        &m["modalities"]["output"]
    };
    m["type"] == "language"
        && has(output, "text")
        && has(&m["tags"], "tool-use")
        && !text(&m["id"]).ends_with("-batch")
        && !has(&m["tags"], "realtime")
}

pub(super) fn vercel(data: &Value) -> Vec<Candidate> {
    data["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|m| vercel_chat_eligible(m))
        .filter_map(vercel_model)
        .collect()
}

/// The public OpenAPI contract is operation-scoped. Resolve a local schema
/// reference only, without ever fetching a URL supplied in a schema.
pub(super) fn openai_generation_ids(spec: &Value) -> impl Iterator<Item = (&str, bool)> {
    operation_ids(spec, "/images/generations")
}

fn openai_operation_schema<'a>(spec: &'a Value, route: &str) -> &'a Value {
    let content = &spec["paths"][route]["post"]["requestBody"]["content"];
    let schema = content["application/json"]
        .get("schema")
        .unwrap_or(&content["multipart/form-data"]["schema"]);
    schema["$ref"]
        .as_str()
        .and_then(|reference| reference.strip_prefix('#'))
        .and_then(|pointer| spec.pointer(pointer))
        .unwrap_or(schema)
}

pub(super) fn operation_ids<'a>(
    spec: &'a Value,
    route: &str,
) -> impl Iterator<Item = (&'a str, bool)> + use<'a> {
    let model = &openai_operation_schema(spec, route)["properties"]["model"];
    let model = model["$ref"]
        .as_str()
        .and_then(|r| r.strip_prefix('#'))
        .and_then(|path| spec.pointer(path))
        .unwrap_or(model);
    std::iter::once(model)
        .chain(model["anyOf"].as_array().into_iter().flatten())
        .chain(model["oneOf"].as_array().into_iter().flatten())
        .flat_map(|variant| {
            variant["enum"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .filter(|id| !id.trim().is_empty())
                .map(move |id| (id, variant["x-openai-enum-deprecations"].get(id).is_some()))
        })
}

/// Keep video operations out of chat defaults. These facts only qualify
/// model IDs returned by the active connection's discovery endpoint.
pub(super) fn video_models(snapshot: &SourceSnapshot) -> super::super::VideoModels {
    use crate::video_generation::{VideoFacts, router_model};
    let mut result = super::super::VideoModels::new();
    if let Some(rows) = snapshot
        .source_body(ROUTER_VIDEOS)
        .and_then(|v| v["data"].as_array())
    {
        for (id, mut facts) in rows.iter().filter_map(router_model) {
            facts.source = ROUTER_VIDEOS.into();
            result
                .entry("openrouter".into())
                .or_default()
                .insert(id, facts);
        }
    }
    if let Some(rows) = snapshot
        .source_body(SOURCE_URLS[2])
        .and_then(|v| v["data"].as_array())
    {
        for (id, mut facts) in rows
            .iter()
            .filter_map(crate::video_generation::vercel_model)
        {
            facts.source = SOURCE_URLS[2].into();
            result
                .entry("vercel-ai-gateway".into())
                .or_default()
                .insert(id, facts);
        }
    }
    if let Some(spec) = snapshot.source_body(OPENAI_SPEC) {
        for (id, deprecated) in operation_ids(spec, "/videos") {
            let mut facts = VideoFacts::new(OPENAI_SPEC, true);
            facts.max_input_images = Some(1);
            facts.deprecated = deprecated;
            result
                .entry("openai".into())
                .or_default()
                .insert(id.into(), facts);
        }
    }
    for (key, row) in snapshot
        .source_body(OPERATION_METADATA)
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
    {
        let outputs = row["supported_output_modalities"].as_array();
        let video_output = outputs.is_some_and(|out| out.iter().any(|m| m == "video"));
        let interactions = row["supported_endpoints"]
            .as_array()
            .is_some_and(|endpoints| {
                endpoints
                    .iter()
                    .any(|v| v.as_str().is_some_and(|s| s.ends_with("/interactions")))
            });
        if (row["mode"] != "video_generation" && !(interactions && video_output))
            || (outputs.is_some() && !video_output)
        {
            continue;
        }
        let Some(source) = row["litellm_provider"].as_str() else {
            continue;
        };
        let Some(definition) = crate::provider_definition(&source.replace('_', "-")) else {
            continue;
        };
        // The Interactions adapter cannot submit legacy long-running predictions.
        if definition.name == "gemini" && !interactions {
            continue;
        }
        let id = key
            .strip_prefix(source)
            .and_then(|v| v.strip_prefix('/'))
            .unwrap_or(key);
        if id.is_empty() || id.contains(['*', ' ']) {
            continue;
        }
        let inputs = row["supported_modalities"].as_array();
        if inputs.is_some_and(|v| !v.iter().any(|m| m == "text")) {
            continue;
        }
        let images = inputs.is_some_and(|v| v.iter().any(|m| m == "image"));
        result
            .entry(super::super::catalog_provider(definition.name))
            .or_default()
            .entry(id.to_owned())
            .or_insert_with(|| {
                let mut facts = VideoFacts::new(OPERATION_METADATA, images);
                if interactions {
                    facts.first_frame = false;
                }
                facts
            });
    }
    for (source, data) in snapshot
        .source_body(SOURCE_URLS[0])
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
    {
        let Some(definition) = crate::provider_definition(source) else {
            continue;
        };
        for (id, row) in data["models"].as_object().into_iter().flatten() {
            let modalities = &row["modalities"];
            if !modalities["output"]
                .as_array()
                .is_some_and(|v| v.iter().any(|m| m == "video"))
            {
                continue;
            }
            let Some(input) = modalities["input"].as_array() else {
                continue;
            };
            if !input.iter().any(|m| m == "text") {
                continue;
            }
            result
                .entry(super::super::catalog_provider(definition.name))
                .or_default()
                .entry(id.clone())
                .or_insert_with(|| {
                    VideoFacts::new(SOURCE_URLS[0], input.iter().any(|m| m == "image"))
                });
        }
    }
    result
}

pub(super) fn router_image(row: &Value) -> Option<(String, crate::image_generation::ImageFacts)> {
    let id = row["id"].as_str()?.trim();
    let mut facts = crate::image_generation::ImageFacts::from_listing(row, true);
    facts.source = Some(ROUTER_IMAGES.into());
    (!id.is_empty() && facts.image_output()).then(|| (id.to_owned(), facts))
}

// Some price keys encode quality and resolution before a model ID. They
// describe a tariff, not another model. Preserve real namespaced model IDs.
fn image_price_key(id: &str) -> bool {
    id.split('/').any(|part| {
        part.split_once("-x-")
            .is_some_and(|(w, h)| w.parse::<u32>().is_ok() && h.parse::<u32>().is_ok())
    })
}

/// Keep operation facts even for models omitted by the chat/tool transforms.
/// No provider, URL, price or chat model is added by this index. Discovery
/// still has to return the same model ID from the selected endpoint.
pub(super) fn image_models(snapshot: &SourceSnapshot) -> super::super::ImageModels {
    use crate::image_generation::ImageFacts;
    let mut result = super::super::ImageModels::new();
    for (source, data) in snapshot
        .source_body(SOURCE_URLS[0])
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
    {
        // Use the registry's existing aliases. When a source has a different
        // spelling, only an unambiguous exact endpoint can establish identity.
        let endpoint_name = data["api"].as_str().and_then(|url| {
            let mut matches = crate::definition::provider_definitions()
                .filter(|definition| definition.default_base_url == Some(url));
            let first = matches.next()?;
            matches.next().is_none().then_some(first.name)
        });
        let key = crate::provider_definition(source)
            .map(|d| d.name)
            .or(endpoint_name);
        let provider = super::super::catalog_provider(key.unwrap_or(source.as_str()));
        for (id, raw) in data["models"].as_object().into_iter().flatten() {
            if id.trim().is_empty() {
                continue;
            }
            let facts = ImageFacts::from_metadata(raw);
            if !facts.image_output() {
                continue;
            }
            let mut facts = facts;
            facts.source = Some(SOURCE_URLS[0].into());
            result
                .entry(provider.clone())
                .or_default()
                .insert(id.clone(), facts);
        }
    }
    // Supplemental operation contracts fill gaps in the catalog (for example
    // when /models reports only IDs). Resolve aliases through the factory.
    // No name/prefix guessing, cross-provider borrowing, or importing prices.
    for (key, row) in snapshot
        .source_body(OPERATION_METADATA)
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
    {
        if !matches!(
            row["mode"].as_str(),
            Some("image_generation" | "image_edit")
        ) || row["supported_endpoints"].as_array().is_some_and(|routes| {
            !routes.is_empty()
                && !routes.iter().any(|path| {
                    path.as_str().is_some_and(|p| {
                        p.ends_with("/images/generations") || p.ends_with("/images/edits")
                    })
                })
        }) {
            continue;
        }
        let Some(source) = row["litellm_provider"].as_str() else {
            continue;
        };
        let Some(definition) = crate::provider_definition(&source.replace('_', "-")) else {
            continue;
        };
        let id = key
            .strip_prefix(source)
            .and_then(|s| s.strip_prefix('/'))
            .unwrap_or(key);
        if id.trim().is_empty() || id.contains('*') || id.contains(' ') || image_price_key(id) {
            continue;
        }
        let mut facts = ImageFacts::from_metadata(row);
        facts.source = Some(OPERATION_METADATA.into());
        if facts.output.is_empty() {
            facts.output.push("image".into());
        }
        if facts.image_output() {
            result
                .entry(super::super::catalog_provider(definition.name))
                .or_default()
                .entry(id.to_owned())
                .or_insert(facts);
        }
    }
    // Each OpenAI operation publishes its own model enum. Only the overlap
    // accepts both prompts alone and prompts with references.
    if let Some(spec) = snapshot.source_body(OPENAI_SPEC) {
        let edits = openai_operation_schema(spec, "/images/edits");
        let images = &edits["properties"]["images"];
        let models = result.entry("openai".into()).or_default();
        let generation_ids: std::collections::BTreeMap<_, _> =
            openai_generation_ids(spec).collect();
        let edit_ids: std::collections::BTreeMap<_, _> =
            operation_ids(spec, "/images/edits").collect();
        for &id in generation_ids.keys().chain(
            edit_ids
                .keys()
                .filter(|key| !generation_ids.contains_key(**key)),
        ) {
            let can_generate = generation_ids.contains_key(id);
            let can_edit = edit_ids.contains_key(id);
            let facts = models
                .entry(id.into())
                .or_insert_with(|| ImageFacts::from_listing(&Value::Null, true));
            facts.input = vec!["text".into()];
            if can_edit {
                facts.input.push("image".into());
            }
            facts.min_input_images = if can_generate {
                Some(0)
            } else {
                Some(images["minItems"].as_u64().unwrap_or(1).max(1))
            };
            facts.max_input_images = if can_edit {
                images["maxItems"].as_u64()
            } else {
                Some(0)
            };
            facts.deprecated |= generation_ids
                .get(id)
                .or_else(|| edit_ids.get(id))
                .copied()
                .unwrap_or(false);
            facts.source = Some(OPENAI_SPEC.into());
        }
    }
    // Operation-specific native sources use their own public IDs.
    for (source, provider) in model_list_sources() {
        for raw in snapshot
            .source_body(source)
            .and_then(|data| data["data"].as_array())
            .into_iter()
            .flatten()
        {
            let Some(id) = raw["id"].as_str().filter(|s| !s.trim().is_empty()) else {
                continue;
            };
            let facts = ImageFacts::from_metadata(raw);
            if facts.image_output() {
                let mut facts = facts;
                facts.source = Some(source.into());
                result
                    .entry(provider.into())
                    .or_default()
                    .insert(id.into(), facts);
            } else if !facts.output.is_empty() || facts.unavailable {
                if let Some(models) = result.get_mut(provider) {
                    models.remove(id);
                }
            }
        }
    }
    // The default OpenRouter /models list excludes image-only models and
    // includes batch variants. A successful Images list replaces it entirely.
    if let Some(rows) = snapshot
        .source_body(ROUTER_IMAGES)
        .and_then(|body| body["data"].as_array())
    {
        let images = rows.iter().filter_map(router_image).collect();
        result.insert("openrouter".into(), images);
    }
    result
}

/// Capability-only supplement collected before tool-capable list filtering.
/// No limits/pricing/routes are generated for negative or unknown entries.
/// Dedicated endpoint listings override models.dev only with explicit evidence.
pub(super) fn tool_capabilities(snapshot: &SourceSnapshot) -> super::super::ToolCapabilities {
    let mut result = super::super::ToolCapabilities::new();
    for (provider, data) in snapshot
        .source_body(SOURCE_URLS[0])
        .unwrap_or(&Value::Null)
        .as_object()
        .into_iter()
        .flatten()
    {
        let provider = super::super::catalog_provider(provider);
        for (id, model) in data["models"].as_object().into_iter().flatten() {
            if let Some(supported) = model["tool_call"].as_bool() {
                result
                    .entry(provider.clone())
                    .or_default()
                    .insert(id.clone(), supported);
            }
        }
    }
    for (url, provider, field, marker) in [
        (
            SOURCE_URLS[1],
            "openrouter",
            "supported_parameters",
            "tools",
        ),
        (SOURCE_URLS[2], "vercel-ai-gateway", "tags", "tool-use"),
    ] {
        for model in snapshot.source_body(url).unwrap_or(&Value::Null)["data"]
            .as_array()
            .into_iter()
            .flatten()
        {
            let Some(id) = model["id"].as_str().filter(|id| !id.is_empty()) else {
                continue;
            };
            // Missing/null/malformed metadata is unknown, an explicit valid
            // list without the capability is negative (including an empty list).
            let Some(supported) =
                crate::catalog::tool_support_from_marker_list(&model[field], marker)
            else {
                continue;
            };
            result
                .entry(provider.into())
                .or_default()
                .insert(id.into(), supported);
        }
    }
    result
}

/// Keep operation tariffs from the same captured sources, separate from chat
/// eligibility. Known adapter identities, never an embedding-looking name alone.
pub(super) fn billing_models(
    snapshot: &SourceSnapshot,
) -> BTreeMap<String, BTreeMap<String, Value>> {
    let mut result = BTreeMap::<String, BTreeMap<String, Value>>::new();
    if let Some(source) = snapshot.source_body(SOURCE_URLS[0]) {
        for (id, raw) in entries(source, "openai") {
            if crate::providers::openai::embedding_model_definition(id).is_none() {
                continue;
            }
            let mut candidate = base(
                "openai",
                id,
                "openai-embeddings",
                "https://api.openai.com/v1",
                raw,
                (0, 0),
            );
            candidate.model["pricingEvidenceVersion"] = json!(1);
            candidate.model["pricingCapturedAt"] = json!(snapshot.captured_at);
            candidate.model["pricingUnits"] = json!("USD_per_million_tokens");
            result
                .entry("openai".into())
                .or_default()
                .insert(id.clone(), candidate.model);
        }
    }
    if let Some(source) = snapshot.source_body(SOURCE_URLS[2]) {
        for raw in source["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|raw| vercel_embedding_eligible(raw))
        {
            if let Some(mut candidate) = vercel_model(raw) {
                candidate.model["api"] = json!("openai-embeddings");
                candidate.model["pricingEvidenceVersion"] = json!(1);
                candidate.model["pricingCapturedAt"] = json!(snapshot.captured_at);
                candidate.model["pricingUnits"] = json!("USD_per_million_tokens");
                result
                    .entry("vercel-ai-gateway".into())
                    .or_default()
                    .insert(candidate.id().into(), candidate.model);
            }
        }
    }
    result
}

#[cfg(test)]
mod image_tests {
    use super::*;

    #[test]
    fn dedicated_catalog_overrides_general_list_and_keeps_edit_requirements() {
        let snapshot = SourceSnapshot {
            captured_at: String::new(),
            sources: [
                (SOURCE_URLS[1], json!({"data":[{"id":"old","type":"image"}]})),
                (ROUTER_IMAGES, json!({"data":[{"id":"new","output_modalities":[{"type":"image"}]}]})),
                (OPERATION_METADATA, json!({
                    "openai/future": {"mode":"image_generation","litellm_provider":"openai","supported_endpoints":["/v1/images/generations"]},
                    "editor": {"mode":"image_generation","litellm_provider":"openai","supported_endpoints":["/v1/images/edits"]},
                    "vision": {"mode":"chat","litellm_provider":"openai","supports_vision":true}
                })),
            ].into_iter().map(|(url,body)| (url.to_owned(),SourceResponse {status:200,error:None,body})).collect(),
        };
        let models = image_models(&snapshot);
        assert_eq!(models["openrouter"].len(), 1);
        assert!(models["openrouter"]["new"].image_output());
        assert_eq!(models["openai"].len(), 2);
        assert_eq!(models["openai"]["editor"].min_input_images, Some(1));
        assert!(models["openai"]["future"].image_output());
    }

    #[test]
    fn openapi_merges_generation_and_edit_contracts_by_exact_model() {
        let spec = json!({
            "paths":{"/images/generations":{"post":{"requestBody":{"content":{"application/json":{
                "schema":{"$ref":"#/components/schemas/Generation"}
            }}}}}, "/images/edits":{"post":{"requestBody":{"content":{"application/json":{
                "schema":{"$ref":"#/components/schemas/Edit"}
            }}}}}},
            "components":{"schemas":{
                "Generation":{"properties":{"model":{"anyOf":[{"type":"string"},{
                    "enum":["new","older"],"x-openai-enum-deprecations":{"older":{}}
                }]}}},
                "Edit":{"properties":{"model":{"enum":["edit-only","new"]},"images":{"minItems":1,"maxItems":8}}}
            }}
        });
        let snapshot = SourceSnapshot {
            captured_at: String::new(),
            sources: [
                (OPENAI_SPEC, spec),
                (OPERATION_METADATA, json!({
                    "high/1024-x-1024/new":{"mode":"image_generation","litellm_provider":"openai"},
                    "together_ai/team/new":{"mode":"image_generation","litellm_provider":"together_ai"}
                })),
            ].into_iter().map(|(url,body)| (url.to_owned(),SourceResponse {status:200,error:None,body})).collect(),
        };
        let models = image_models(&snapshot);
        assert_eq!(models["openai"].len(), 3);
        assert_eq!(models["openai"]["new"].min_input_images, Some(0));
        assert_eq!(models["openai"]["new"].max_input_images, Some(8));
        assert_eq!(models["openai"]["edit-only"].min_input_images, Some(1));
        assert_eq!(models["openai"]["older"].max_input_images, Some(0));
        assert_eq!(models["openai"]["new"].source.as_deref(), Some(OPENAI_SPEC));
        assert!(models["openai"]["older"].deprecated);
        assert!(!models["openai"]["older"].unavailable);
        assert!(models["together"]["team/new"].image_output());
    }

    #[test]
    fn image_index_precedes_chat_filters_and_uses_provider_identity() {
        let snapshot = SourceSnapshot {
            captured_at: String::new(),
            sources: [(SOURCE_URLS[0].to_owned(), SourceResponse {
                status: 200,
                error: None,
                body: json!({
                    "future-api": {"models": {
                       "plain-id": {"tool_call": false, "modalities": {"input":["text"], "output":["image"]}},
                       "vision-generator": {"modalities": {"input":["text","image"], "output":["text"]}}
                    }},
                    "different-spelling": {"api":"https://api.together.ai/v1","models":{
                        "another": {"type":"image"}
                    }},
                    "google": {"models":{"camera":{"modalities":{"output":["image","text"]}}}}
                }),
            })].into_iter().collect(),
        };
        let indexed = image_models(&snapshot);
        assert_eq!(indexed["future-api"].len(), 1);
        assert!(indexed["future-api"]["plain-id"].image_output());
        assert!(indexed["together"]["another"].image_output());
        assert!(indexed[&crate::catalog::catalog_provider("gemini")]["camera"].image_output());
        assert!(!indexed["future-api"].contains_key("camera"));
    }
}
