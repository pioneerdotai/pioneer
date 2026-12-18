//! Operation-specific inventory and billing. No model-name inference or
//! translation of a router listing into access on another authority.
use super::{
    OPENAI_SPEC, OPERATION_METADATA, ROUTER_DECISIONS, SOURCE_URLS, SourceSnapshot, sources,
};
use crate::catalog::{CatalogModel, DecisionFacts, DecisionModels, catalog_provider};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn output(v: &Value) -> bool {
    v.as_array().is_some_and(|a| {
        a.iter()
            .any(|v| matches!(v.as_str(), Some("decision" | "decisions")))
    })
}

pub(super) fn router_decision(row: &Value) -> bool {
    row["id"].as_str().is_some_and(|id| !id.trim().is_empty())
        && output(&row["architecture"]["output_modalities"])
}

pub(super) fn operation_supported(row: &Value) -> bool {
    matches!(
        row["mode"].as_str(),
        Some("decisions" | "decision" | "systemone")
    ) || crate::decision::decision_endpoint_list(&row["supported_endpoints"])
}

// A shared model's unqualified prices belong to its primary operation.
// Preserve source tier boundaries and avoid floating-point price arithmetic.
fn rates(row: &Value) -> Option<(Value, &'static str)> {
    let suffix = if matches!(
        row["mode"].as_str(),
        Some("decisions" | "decision" | "systemone")
    ) {
        ""
    } else {
        "_decisions"
    };
    let mut tiers = BTreeMap::<u64, Value>::new();
    for (key, value) in row.as_object()? {
        let Some(key) = key.strip_suffix(suffix) else {
            continue;
        };
        for (field, meter) in [
            ("input_cost_per_token", "input"),
            ("output_cost_per_token", "output"),
            ("cache_read_input_token_cost", "cacheRead"),
            ("cache_creation_input_token_cost", "cacheWrite"),
        ] {
            let Some(tail) = key.strip_prefix(field) else {
                continue;
            };
            let threshold = if tail.is_empty() {
                0
            } else if tail.starts_with("_above_") {
                tail.strip_prefix("_above_")?
                    .strip_suffix("k_tokens")?
                    .parse::<u64>()
                    .ok()?
                    .checked_mul(1000)?
            } else {
                continue;
            };
            let price = crate::usage::per_token_to_million(value)?;
            tiers.entry(threshold).or_insert_with(|| json!({}))[meter] = json!(price);
        }
    }
    if tiers
        .values()
        .any(|v| v["input"].is_null() || v["output"].is_null())
    {
        return None;
    }
    let mut cost = tiers.remove(&0)?;
    let meter = if cost["cacheRead"].is_null() && cost["cacheWrite"].is_null() {
        "all_decision_input"
    } else {
        "separate_cache"
    };
    if !tiers.is_empty() {
        cost["tiers"] = Value::Array(
            tiers
                .into_iter()
                .map(|(n, mut tier)| {
                    tier["inputTokensAbove"] = json!(n);
                    tier
                })
                .collect(),
        );
    }
    Some((cost, meter))
}

fn tariff(
    snapshot: &SourceSnapshot,
    provider: &str,
    id: &str,
    url: &str,
    row: &Value,
) -> Option<CatalogModel> {
    let base = crate::provider_definition(provider)?.default_base_url?;
    let (cost, source) = if url == OPERATION_METADATA {
        let (cost, meter) = rates(row)?;
        (cost, json!({"url":url,"meter":meter}))
    } else if (url == ROUTER_DECISIONS
        || (url == SOURCE_URLS[2] && super::vercel_decision_product(row)))
        && row["pricing"].is_object()
    {
        (
            json!({}),
            json!({"url":url,"units":"USD_per_token","raw":row["pricing"]}),
        )
    } else {
        return None;
    };
    Some(CatalogModel {
        id: id.into(),
        name: id.into(),
        provider: provider.into(),
        api: "decisions".into(),
        base_url: base.into(),
        context_window: 0,
        max_tokens: 0,
        reasoning: false,
        input: vec!["text".into()],
        cost,
        metadata: BTreeMap::from([
            ("pricingEvidenceVersion".into(), json!(1)),
            ("pricingUnits".into(), json!("USD_per_million_tokens")),
            ("pricingCapturedAt".into(), json!(snapshot.captured_at)),
            ("pricingSource".into(), source),
        ]),
    })
}

pub(super) fn collect(snapshot: &SourceSnapshot) -> DecisionModels {
    // Native listings are authoritative for their own ID namespaces.
    let listings: [(&str, &str, fn(&Value) -> bool); 3] = [
        (ROUTER_DECISIONS, "openrouter", router_decision),
        (
            SOURCE_URLS[2],
            "vercel-ai-gateway",
            super::vercel_decision_eligible,
        ),
        (SOURCE_URLS[3], "nvidia", operation_supported),
    ];
    let has_listing = |provider: &str| listings.iter().any(|(_, name, _)| *name == provider);
    let mut result = DecisionModels::new();
    let mut add = |provider: &str, id: &str, source: &str, row: &Value, deprecated: bool| {
        if id.trim().is_empty() || id.contains('*') {
            return;
        }
        let facts = DecisionFacts {
            source: source.into(),
            deprecated,
            tariff: tariff(snapshot, provider, id, source, row),
        };
        result
            .entry(catalog_provider(provider))
            .or_default()
            .insert(id.into(), facts);
    };
    if let Some(data) = snapshot
        .source_body(SOURCE_URLS[0])
        .and_then(Value::as_object)
    {
        for (provider, data) in data {
            if has_listing(provider) {
                continue;
            }
            for (id, row) in data["models"].as_object().into_iter().flatten() {
                if output(&row["modalities"]["output"]) {
                    add(
                        provider,
                        id,
                        SOURCE_URLS[0],
                        row,
                        row["status"] == "deprecated",
                    );
                }
            }
        }
    }
    if let Some(data) = snapshot
        .source_body(OPERATION_METADATA)
        .and_then(Value::as_object)
    {
        for (key, row) in data {
            if !operation_supported(row) {
                continue;
            }
            let Some(source) = row["litellm_provider"].as_str() else {
                continue;
            };
            let Some(provider) = crate::provider_definition(&source.replace('_', "-")) else {
                continue;
            };
            if has_listing(provider.name) {
                continue;
            }
            let id = key
                .strip_prefix(source)
                .and_then(|s| s.strip_prefix('/'))
                .unwrap_or(key);
            add(
                provider.name,
                id,
                OPERATION_METADATA,
                row,
                row["deprecated"] == true,
            );
        }
    }
    for (url, provider, predicate) in listings {
        let Some(rows) = snapshot.source_body(url).and_then(|v| v["data"].as_array()) else {
            continue;
        };
        for row in rows.iter().filter(|row| predicate(row)) {
            if let Some(id) = row["id"].as_str() {
                add(provider, id, url, row, row["deprecated"] == true);
            }
        }
    }
    if let Some(spec) = snapshot.source_body(OPENAI_SPEC) {
        for (id, deprecated) in sources::operation_ids(spec, "/decisions") {
            let entry = result
                .entry(catalog_provider("openai"))
                .or_default()
                .entry(id.into())
                .or_insert_with(|| DecisionFacts {
                    source: OPENAI_SPEC.into(),
                    deprecated,
                    tariff: None,
                });
            entry.deprecated = deprecated;
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn public_tariffs_require_the_matching_route_and_keep_reported_costs() {
        use super::super::SourceResponse;
        use crate::usage::{accounting, decision_usage, route};
        let snapshot = SourceSnapshot {
            captured_at: "2026-12-18T00:00:00Z".into(),
            sources: BTreeMap::from([(
                OPERATION_METADATA.into(),
                SourceResponse {
                    status: 200,
                    error: None,
                    body: json!({"opaque":{
                        "litellm_provider":"openai","mode":"chat","supported_endpoints":["/v1/decisions"],
                        "input_cost_per_token":0.02,"input_cost_per_token_decisions":"1e-7",
                        "cache_creation_input_token_cost_decisions":"1.25e-7",
                        "cache_read_input_token_cost_decisions":"1e-8","output_cost_per_token_decisions":0
                    }}),
                },
            )]),
        };
        let catalog = crate::catalog::ModelCatalog::parse(
            include_str!("../../tests/fixtures/catalog/models.json"),
            include_str!("../../tests/fixtures/catalog/provenance.json"),
        )
        .unwrap()
        .with_decision_models(collect(&snapshot))
        .unwrap();
        let mut observed = decision_usage(&json!({"input_tokens":1000,"output_tokens":0,
            "input_tokens_details":{"cached_tokens":100,"cache_write_tokens":100},"cost":0.003}));
        observed.api = Some("decisions".into());
        observed.route = route(crate::providers::openai::BASE_URL, "/decisions");
        let account = accounting(&observed, "openai", "opaque", Some(&catalog));
        assert_eq!(account["estimated_cost"]["amount_decimal"], "0.0000935");
        assert_eq!(account["reported_cost"]["amount_decimal"], "0.003");
        observed.route = route("https://example.invalid/v1", "/decisions");
        assert!(
            accounting(&observed, "openai", "opaque", Some(&catalog))["estimated_cost"].is_null()
        );
    }

    #[test]
    fn shared_ids_require_decision_rates_and_preserve_tiers() {
        let mut row = json!({"mode":"chat","supported_endpoints":["/v1/decisions"],
            "input_cost_per_token":0.05,"output_cost_per_token":0.01});
        assert!(operation_supported(&row));
        assert!(rates(&row).is_none());
        row["input_cost_per_token_decisions"] = json!("1e-7");
        row["output_cost_per_token_decisions"] = json!(0);
        row["input_cost_per_token_above_8k_tokens_decisions"] = json!("2e-7");
        row["output_cost_per_token_above_8k_tokens_decisions"] = json!(0);
        let (cost, _) = rates(&row).unwrap();
        assert_eq!(cost["input"], "0.1");
        assert_eq!(cost["output"], "0");
        assert_eq!(cost["tiers"][0]["inputTokensAbove"], 8000);
        assert_eq!(cost["tiers"][0]["input"], "0.2");
        row["input_cost_per_token_decisions"] = json!(-1);
        assert!(rates(&row).is_none());
    }
}
