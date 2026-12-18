//! Shared generation transport. Quoted costs and counts can be recorded,
//! but never retain the provider response or a signed asset location.
use crate::TokenUsage;
use anyhow::{Context, Result, ensure};
use pioneer_protocol::{ProviderModelCapabilities, ProviderModelInfo};
use serde_json::Value;

pub(crate) fn model_info(raw: &Value, id: &str, provider: &str) -> ProviderModelInfo {
    ProviderModelInfo {
        id: id.to_owned(),
        provider: provider.into(),
        name: raw["displayName"]
            .as_str()
            .or_else(|| raw["name"].as_str())
            .map(str::to_owned),
        description: raw["description"].as_str().map(str::to_owned),
        owned_by: raw["owned_by"].as_str().map(str::to_owned),
        created: raw["created"].as_i64(),
        active: raw["active"].as_bool(),
        lifecycle_status: raw["status"].as_str().map(str::to_owned),
        service_modes: None,
        context_authority: None,
        context_tiers: None,
        family: None,
        limits: Default::default(),
        capabilities: ProviderModelCapabilities::default(),
        transcription: None,
        pricing: None,
    }
}

pub(crate) fn modalities(raw: &Value, field: &str) -> Vec<String> {
    let snake = format!("{field}_modalities");
    let camel = format!("{field}Modalities");
    let caps = &raw["capabilities"];
    [
        &raw["modalities"][field],
        &raw[snake.as_str()],
        &raw[camel.as_str()],
        &raw["architecture"][snake.as_str()],
        &caps["modalities"][field],
        &caps[snake.as_str()],
        &caps[camel.as_str()],
    ]
    .into_iter()
    .find_map(|value| {
        let list = value.as_array()?;
        if list.is_empty() {
            return None;
        }
        list.iter()
            .map(|s| {
                s.as_str()
                    .or_else(|| s["type"].as_str())
                    .map(str::to_ascii_lowercase)
            })
            .collect::<Option<Vec<_>>>()
    })
    .or_else(|| {
        let (input, output) = raw["architecture"]["modality"].as_str()?.split_once("->")?;
        let side = if field == "input" { input } else { output };
        Some(
            side.split('+')
                .map(|item| item.trim().to_ascii_lowercase())
                .collect(),
        )
    })
    .unwrap_or_default()
}

/// Minimum and maximum number of input images and explicit support for multiple references.
pub(crate) fn reference_limits(raw: &Value) -> (Option<u64>, Option<u64>, bool) {
    // OpenRouter publishes both an operation range and a nested input
    // contract. Intersect them so a required reference is never optional.
    let references = raw["input_modalities"]
        .as_array()
        .and_then(|items| items.iter().find(|item| item["type"] == "image"))
        .and_then(|item| item.pointer("/supported_inputs/references"));
    let ranges = [
        raw.pointer("/supported_parameters/input_references"),
        references,
    ];
    let min_input_images = ranges
        .iter()
        .flatten()
        .filter_map(|v| v["min"].as_u64())
        .max();
    let parameters = &raw["supported_parameters"];
    let supports = |key: &str| {
        parameters
            .get(key)
            .is_some_and(|v| v.as_bool() != Some(false) && !v.is_null())
            || parameters
                .as_array()
                .is_some_and(|keys| keys.iter().any(|v| v == key))
    };
    let multiple = supports("reference_images") || supports("input_references");
    let single = supports("image_url") && !multiple;
    let max_input_images = ranges
        .iter()
        .flatten()
        .filter_map(|v| v["max"].as_u64())
        .min()
        .or_else(|| {
            raw.pointer("/model_spec/constraints/maxInputImages")
                .and_then(Value::as_u64)
        })
        .or_else(|| {
            (raw.pointer("/model_spec/constraints/combineImages") == Some(&Value::Bool(false)))
                .then_some(1)
        })
        .or_else(|| single.then_some(1));
    (min_input_images, max_input_images, multiple)
}

pub(crate) const MAX_VIDEO_BYTES: usize = 128 * 1024 * 1024;
pub(crate) enum MediaKind {
    Image,
    Video,
}

pub(crate) fn usage(provider: &str, api: &str, data: &Value) -> Option<TokenUsage> {
    let u = data.get("usage").or_else(|| data.get("usageMetadata"));
    u.map(|usage| TokenUsage {
        raw_usage: Some(crate::usage::bounded_usage(usage)),
        input_tokens: ["input_tokens", "prompt_tokens", "promptTokenCount"]
            .iter()
            .find_map(|key| usage[*key].as_u64()),
        output_tokens: ["output_tokens", "completion_tokens", "candidatesTokenCount"]
            .iter()
            .find_map(|key| usage[*key].as_u64()),
        reported_total_tokens: usage["total_tokens"]
            .as_u64()
            .or_else(|| usage["totalTokenCount"].as_u64()),
        provider: Some(provider.to_owned()),
        api: Some(api.into()),
        ..Default::default()
    })
}

// A signed result URL is untrusted. Use the workspace's existing attachment
// policy, public pinned addresses and an isolated client without credentials.
// Do not copy signed query parameters into diagnostics, history or artifacts.
pub(crate) async fn download_media(provider: &str, raw: &str, kind: MediaKind) -> Result<Vec<u8>> {
    use crate::attachments::{default_attachment_pipeline_config, security};
    let mut policy = default_attachment_pipeline_config().security;
    let (component, limit) = match kind {
        MediaKind::Image => (
            "generated_image",
            policy.url_fetch_max_bytes.min(24 * 1024 * 1024),
        ),
        MediaKind::Video => {
            // Clip transfers can be substantially larger than image previews.
            policy.url_fetch_timeout_ms = policy.url_fetch_timeout_ms.max(120_000);
            ("generated_video", MAX_VIDEO_BYTES)
        }
    };
    policy.dry_run = false;
    policy.allow_private_network = false;
    policy.allow_http = false;
    let url = security::parse_and_validate_url(provider, raw, &policy)?;
    let host = url.host_str().context("No media host")?.to_owned();
    let (name, domain, port, rule) = (
        provider.to_owned(),
        host.clone(),
        url.port_or_known_default(),
        policy.clone(),
    );
    let addresses = tokio::task::spawn_blocking(move || {
        security::resolve_and_validate_host_addresses(&name, &domain, port, &rule)
    })
    .await??;
    let client = reqwest::Client::builder()
        .no_proxy()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_millis(
            policy.url_fetch_timeout_ms.max(1),
        ))
        .resolve_to_addrs(&host, &addresses)
        .build()?;
    let response = client.get(url).send().await?;
    security::validate_connected_peer(
        provider,
        response.remote_addr().context("Missing media peer")?,
        &addresses,
        &policy,
    )?;
    ensure!(response.status().is_success(), "Media fetch failed");
    crate::http::read_response_bytes_bounded(response, limit, component).await
}

/// Apply a transport ceiling without claiming the model takes references.
pub(crate) fn limit_references(models: &mut [ProviderModelInfo], ceiling: u64) {
    for model in models {
        let max = &mut model.capabilities.max_input_images;
        *max = Some(max.unwrap_or(ceiling).min(ceiling));
    }
}
