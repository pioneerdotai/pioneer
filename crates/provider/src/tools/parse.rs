use crate::{failure::ResponseProtocolError, types::ProviderToolCall};
use anyhow::Result;
use serde::{Deserialize, Deserializer, de::DeserializeOwned};
use serde_json::{Value, value::RawValue};
use std::marker::PhantomData;

/// Keep a bounded result field opaque until the native error has been read.
/// The surrounding deserializer still checks the syntax of the whole envelope.
#[derive(Debug)]
pub(crate) struct DeferredResponseField<T>(Option<Box<RawValue>>, PhantomData<T>);

impl<T> Default for DeferredResponseField<T> {
    fn default() -> Self {
        Self(None, PhantomData)
    }
}

impl<'de, T> Deserialize<'de> for DeferredResponseField<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        Box::<RawValue>::deserialize(deserializer).map(|raw| Self(Some(raw), PhantomData))
    }
}

impl<T: DeserializeOwned + Default> DeferredResponseField<T> {
    pub(crate) fn decode(&self) -> Result<T> {
        self.decode_as()
    }

    pub(crate) fn decode_as<U: DeserializeOwned + Default>(&self) -> Result<U> {
        match &self.0 {
            Some(raw) => serde_json::from_str(raw.get()).map_err(|_| {
                ResponseProtocolError("provider response field does not match its schema").into()
            }),
            None => Ok(U::default()),
        }
    }
}

pub(crate) fn parse_tool_calls(
    tool_calls: Option<&Value>,
    function_call: Option<&Value>,
) -> Result<Vec<ProviderToolCall>> {
    let mut parsed = match tool_calls {
        Some(value) => parse_tool_calls_from_value(value)?,
        None => Vec::new(),
    };

    if parsed.is_empty() {
        if let Some(function_call) = function_call {
            parsed.push(parse_tool_call_value(function_call, 0)?);
        }
    }

    Ok(parsed)
}

fn parse_tool_calls_from_value(value: &Value) -> Result<Vec<ProviderToolCall>> {
    match value {
        Value::Array(items) => items
            .iter()
            .enumerate()
            .map(|(index, item)| parse_tool_call_value(item, index))
            .collect(),
        Value::String(encoded) => {
            let decoded = serde_json::from_str::<Value>(encoded).map_err(|_| {
                ResponseProtocolError("provider tool_calls string is not valid JSON")
            })?;
            parse_tool_calls_from_value(&decoded)
        }
        _ => Err(
            ResponseProtocolError("provider tool_calls must be an array or encoded array").into(),
        ),
    }
}

fn parse_tool_call_value(value: &Value, index: usize) -> Result<ProviderToolCall> {
    let id = value
        .get("id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("call_{}", index + 1));

    let (name, arguments_value) = if let Some(function) = value.get("function") {
        (
            function
                .get("name")
                .and_then(Value::as_str)
                .or_else(|| value.get("name").and_then(Value::as_str)),
            function
                .get("arguments")
                .or_else(|| value.get("arguments"))
                .or_else(|| value.get("parameters")),
        )
    } else {
        (
            value.get("name").and_then(Value::as_str),
            value.get("arguments").or_else(|| value.get("parameters")),
        )
    };

    let name = name
        .filter(|name| !name.trim().is_empty())
        .ok_or(ResponseProtocolError(
            "provider tool call is missing a non-empty function name",
        ))?
        .to_owned();
    let arguments = normalize_arguments(arguments_value)?;

    Ok(ProviderToolCall {
        id,
        name,
        arguments,
    })
}

fn normalize_arguments(arguments: Option<&Value>) -> Result<String> {
    match arguments {
        Some(Value::String(text)) => {
            serde_json::from_str::<Value>(text).map_err(|_| {
                ResponseProtocolError("provider tool call arguments string is not valid JSON")
            })?;
            Ok(text.clone())
        }
        Some(other) => serde_json::to_string(other).map_err(|_| {
            ResponseProtocolError("provider tool call arguments cannot be serialized").into()
        }),
        None => Err(ResponseProtocolError("provider tool call is missing arguments").into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_tool_calls_accepts_object_arguments() {
        let value = serde_json::json!([
            {
                "id": "call_1",
                "function": {
                    "name": "shell",
                    "arguments": {"command": "pwd"}
                }
            }
        ]);

        let parsed = parse_tool_calls(Some(&value), None).unwrap();
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].id, "call_1");
        assert_eq!(parsed[0].name, "shell");
        assert_eq!(parsed[0].arguments, r#"{"command":"pwd"}"#);
    }

    #[test]
    fn malformed_member_rejects_the_entire_parallel_round() {
        let value = serde_json::json!([
            {"id":"ok","function":{"name":"shell","arguments":"{}"}},
            {"id":"bad","function":{"arguments":"{}"}}
        ]);
        let error = parse_tool_calls(Some(&value), None).unwrap_err();
        assert!(error.is::<ResponseProtocolError>());
    }

    #[test]
    fn missing_and_invalid_arguments_are_not_coerced_to_empty_objects() {
        let missing = serde_json::json!([
            {"id":"bad","function":{"name":"shell"}}
        ]);
        let invalid = serde_json::json!([
            {"id":"bad","function":{"name":"shell","arguments":"{"}}
        ]);
        for value in [missing, invalid] {
            let error = parse_tool_calls(Some(&value), None).unwrap_err();
            assert!(error.is::<ResponseProtocolError>());
            assert!(error.source().is_none());
        }
    }
}
