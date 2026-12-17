//! Keep author schemas intact. Static analysis rejects known contradictions,
//! and the full JSON Schema is applied at the actual data boundary.
use crate::Issue;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(transparent)]
pub struct Schema(pub Value);

impl Schema {
    pub fn text() -> Self {
        Self(
            json!({"type":"object","required":["text"],"properties":{"text":{"type":"string"}},"additionalProperties":false}),
        )
    }

    pub fn validate(&self, path: &str) -> Result<()> {
        ensure!(
            jsonschema::validator_for(&self.0).is_ok(),
            Issue::new(
                "invalid-schema",
                path,
                "Expected a valid JSON Schema with locally resolvable references."
            )
        );
        Ok(())
    }
    pub fn check(&self, value: &Value) -> Result<()> {
        let validator = jsonschema::validator_for(&self.0).map_err(|_| {
            Issue::new("invalid-schema", "inputData", "Cannot resolve this schema.")
        })?;
        ensure!(
            validator.is_valid(value),
            Issue::new(
                "incompatible-schema",
                "inputData",
                "The value does not match its declared schema."
            )
            .schema(&fields(&self.0), &fields(&literal(value)))
        );
        Ok(())
    }
    pub fn invalid_fields(&self, value: &Value) -> Vec<String> {
        let Ok(v) = jsonschema::validator_for(&self.0) else {
            return vec![];
        };
        let mut fields = std::collections::BTreeSet::new();
        for error in v.iter_errors(value) {
            if let Some(name) = error.instance_path().as_str().split('/').nth(1) {
                let key = name.replace("~1", "/").replace("~0", "~");
                if self.0["properties"].get(&key).is_some() {
                    fields.insert(key);
                }
            }
        }
        if let Some(required) = self.0["required"].as_array() {
            for key in required.iter().filter_map(Value::as_str) {
                if value.get(key).is_none() {
                    fields.insert(key.to_owned());
                }
            }
        }
        fields.into_iter().collect()
    }
}

fn fields(schema: &Value) -> BTreeMap<String, String> {
    schema["properties"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(k, v)| (k.clone(), v["type"].as_str().unwrap_or("any").to_owned()))
        .collect()
}
pub fn object(properties: BTreeMap<String, Value>) -> Value {
    json!({"type":"object","required":properties.keys().collect::<Vec<_>>(),"properties":properties,"additionalProperties":false})
}
pub fn literal(value: &Value) -> Value {
    let ty = match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::String(_) => "string",
        Value::Number(n)
            if n.is_i64() || n.is_u64() || n.as_f64().is_some_and(|v| v.fract() == 0.0) =>
        {
            "integer"
        }
        Value::Number(_) => "number",
        Value::Array(_) => "array",
        Value::Object(map) => {
            return object(map.iter().map(|(k, v)| (k.clone(), literal(v))).collect());
        }
    };
    json!({"type":ty,"const":value})
}

fn types(s: &Value) -> Vec<&str> {
    match &s["type"] {
        Value::String(t) => vec![t],
        Value::Array(a) => a.iter().filter_map(Value::as_str).collect(),
        _ => vec![],
    }
}

/// A hint for the Task prompt only. Never expand references or manufacture
/// values to satisfy arbitrary constraints. The full schema has the last word.
pub(crate) fn output_example(schema: &Value) -> Option<Value> {
    fn sample(s: &Value) -> Option<Value> {
        if let Some(value) = s.get("const").or_else(|| s["enum"].get(0)) {
            return Some(value.clone());
        }
        let kinds = types(s);
        let kind = kinds
            .iter()
            .copied()
            .find(|t| *t != "null")
            .or_else(|| kinds.first().copied())?;
        match kind {
            "object" => {
                let mut result = serde_json::Map::new();
                for (key, field) in s.get("properties")?.as_object()? {
                    if let Some(value) = sample(field) {
                        result.insert(key.clone(), value);
                    }
                }
                Some(Value::Object(result))
            }
            "array" => Some(Value::Array(vec![sample(s.get("items")?)?])),
            "string" => Some(json!("<string>")),
            "integer" | "number" => Some(json!(0)),
            "boolean" => Some(Value::Bool(false)),
            "null" => Some(Value::Null),
            _ => None,
        }
    }

    let example = sample(schema)?;
    let validator = jsonschema::validator_for(schema).ok()?;
    validator.is_valid(&example).then_some(example)
}

fn can_flow(to: &Value, from: &Value) -> bool {
    if to == false || from == false {
        return false;
    }
    if let Some(value) = from.get("const")
        && let Ok(validator) = jsonschema::validator_for(to)
    {
        return validator.is_valid(value);
    }
    let expected = types(to);
    let actual = types(from);
    if !expected.is_empty()
        && !actual.is_empty()
        && !actual
            .iter()
            .any(|a| expected.contains(a) || (*a == "integer" && expected.contains(&"number")))
    {
        return false;
    }
    if actual == ["array"]
        && let (Some(a), Some(b)) = (to.get("items"), from.get("items"))
    {
        return can_flow(a, b);
    }
    if actual != ["object"] {
        return true;
    }
    if from["additionalProperties"] == false
        && let Some(req) = to["required"].as_array()
        && req
            .iter()
            .filter_map(Value::as_str)
            .any(|k| from["properties"].get(k).is_none() && from.get("patternProperties").is_none())
    {
        return false;
    }
    for (k, sub) in from["properties"].as_object().into_iter().flatten() {
        let target = to["properties"].get(k).or_else(|| {
            to.get("additionalProperties")
                .filter(|_| to.get("patternProperties").is_none())
        });
        if let Some(t) = target
            && !can_flow(t, sub)
            && from["required"]
                .as_array()
                .is_some_and(|xs| xs.iter().any(|x| x == k.as_str()))
        {
            return false;
        }
    }
    true
}
pub fn compatible(to: &Value, from: &Value, path: &str, id: Option<&str>) -> Result<()> {
    if from["x-pioneer-conditional"] == true
        && to["required"].as_array().is_some_and(|xs| !xs.is_empty())
    {
        let mut issue = Issue::new(
            "optional-branch",
            path,
            "A conditional may return an empty object. Handle absent branches explicitly.",
        );
        issue.step_id = id.map(str::to_owned);
        return Err(issue.into());
    }
    if !can_flow(to, from) {
        let mut issue = Issue::new(
            "incompatible-schema",
            path,
            "The preceding data cannot satisfy this schema.",
        )
        .schema(&fields(to), &fields(from));
        issue.step_id = id.map(str::to_owned);
        if let Some(keys) = from["required"].as_array() {
            issue.actual = Some(
                keys.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect(),
            );
        }
        return Err(issue.into());
    }
    Ok(())
}

// A path array is exact, including empty keys and dots. A string is a
// dotted path or JSON Pointer. The empty string denotes the whole value.
pub fn select(schema: &Value, path: &Value) -> Option<(Vec<String>, Value)> {
    let keys: Vec<String> = match path {
        Value::String(s) if s.is_empty() => vec![],
        Value::String(s) if s.starts_with('/') => s[1..]
            .split('/')
            .map(|k| k.replace("~1", "/").replace("~0", "~"))
            .collect(),
        Value::String(s) => s.split('.').map(str::to_owned).collect(),
        Value::Array(xs) => xs
            .iter()
            .map(|x| {
                x.as_str()
                    .map(str::to_owned)
                    .or_else(|| x.as_u64().map(|n| n.to_string()))
            })
            .collect::<Option<_>>()?,
        _ => return None,
    };
    let mut current = schema;
    let any = json!(true);
    for key in &keys {
        if let Some(ptr) = current["$ref"].as_str().and_then(|s| s.strip_prefix('#')) {
            current = schema.pointer(ptr).unwrap_or(&any);
        }
        current = match current["type"].as_str() {
            Some("array") => {
                let index = key.parse::<usize>().ok()?;
                current["prefixItems"]
                    .get(index)
                    .or_else(|| current.get("items"))
                    .unwrap_or(&any)
            }
            Some("object") | None => current["properties"]
                .get(key)
                .or_else(|| {
                    current
                        .get("additionalProperties")
                        .filter(|_| current.get("patternProperties").is_none())
                })
                .unwrap_or(&any),
            _ => return None,
        };
        if current == false {
            return None;
        }
    }
    Some((keys, current.clone()))
}
