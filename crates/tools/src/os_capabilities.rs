//! Read the image inventory only when an agent requests it. The same builtin
//! handles native calls and the Gateway's first-party MCP binding.
use crate::context::{FunctionToolOutput, ToolInvocation, ToolOutput, ToolPayload};
use crate::registry::ToolHandler;
use crate::spec::configured_builtin_spec;
use crate::{
    ConfiguredToolSpec, ExecutionClass, PayloadKind, ToolError, ToolIdempotencyMode,
    ToolRecoveryMetadata, ToolRetryClass,
};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Value, json};
use std::io::Read;

pub const NAME: &str = "pioneer_os_capabilities";
const INVENTORY: &str = "/usr/share/pioneer-os/capabilities.json";
const MAX_BYTES: u64 = 8 * 1024 * 1024;
const PAGE_SIZE: usize = 100;
const SECTIONS: &[&str] = &[
    "system",
    "tools",
    "agent_tools",
    "diagnostics",
    "runtimes",
    "python_packages",
    "ffmpeg_codecs",
    "fonts",
    "browser",
    "isolation",
    "services",
    "storage",
    "execution",
];

pub fn spec() -> ConfiguredToolSpec {
    configured_builtin_spec(
        NAME,
        "Inspect the PioneerOS host image. Omit arguments for a summary, choose a section, or look up one command by name. Installed tools may have separate runtime permissions or be unavailable inside a guest.",
        json!({
            "type": "object",
            "properties": {
                "section": {"type": "string", "enum": SECTIONS, "description": "The tools section returns command names in pages. Use next_offset for the next page."},
                "tool": {"type": "string", "minLength": 1, "maxLength": 255, "description": "Exact command name, such as ffmpeg. Use alone to get path and version."},
                "offset": {"type": "integer", "minimum": 0, "description": "Starting index for section=tools only."}
            },
            "additionalProperties": false
        }),
        PayloadKind::Function,
        ExecutionClass::Shared,
        ToolRecoveryMetadata {
            retry_class: ToolRetryClass::Arguments,
            idempotency_mode: ToolIdempotencyMode::Safe,
            max_attempts: 2,
            can_resume: false,
            max_wall_clock_secs: Some(10),
        },
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    section: Option<String>,
    tool: Option<String>,
    offset: Option<usize>,
}

fn read_inventory(path: &std::path::Path) -> Result<Value, ToolError> {
    let mut options = std::fs::File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let unavailable = |err: std::io::Error| {
        ToolError::execution_failed(format!("Cannot read {INVENTORY}: {}", err.kind()))
    };
    let file = options.open(path).map_err(unavailable)?;
    let metadata = file.metadata().map_err(unavailable)?;
    if !metadata.is_file() {
        return Err(ToolError::execution_failed(
            "Expected a regular PioneerOS inventory file",
        ));
    }
    let too_large = || ToolError::execution_failed("PioneerOS inventory exceeds the size limit");
    if metadata.len() > MAX_BYTES {
        return Err(too_large());
    }
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(unavailable)?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(too_large());
    }
    serde_json::from_slice(&bytes)
        .map_err(|_| ToolError::execution_failed("Invalid PioneerOS inventory JSON"))
}

fn select(inventory: &Value, query: Query) -> Result<Value, ToolError> {
    let invalid =
        || ToolError::execution_failed("Invalid or unsupported PioneerOS host image inventory");
    if inventory["schema_version"] != 1 || inventory["scope"] != "host_image" {
        return Err(invalid());
    }
    let tools = inventory["tools"].as_object().ok_or_else(invalid)?;
    let mut result = json!({"schema_version": 1, "scope": "host_image"});
    match (query.section.as_deref(), query.tool, query.offset) {
        (None, None, None) => {
            for key in ["system", "agent_tools", "runtimes"] {
                result[key] = inventory.get(key).ok_or_else(invalid)?.clone();
            }
            result["tool_count"] = json!(tools.len());
            result["sections"] = json!(SECTIONS);
        }
        (None, Some(name), None) => {
            result["tool"] = json!(name);
            result["found"] = json!(tools.contains_key(&name));
            result["details"] = tools.get(&name).cloned().unwrap_or(Value::Null);
        }
        (Some("tools"), None, offset) => {
            let start = offset.unwrap_or_default();
            let mut names = tools.keys().collect::<Vec<_>>();
            names.sort_unstable();
            let page = names
                .get(start..)
                .ok_or_else(|| ToolError::invalid_arguments("offset exceeds tool count"))?;
            let count = PAGE_SIZE.min(page.len());
            result["tools"] = json!(&page[..count]);
            result["tool_count"] = json!(names.len());
            if count < page.len() {
                result["next_offset"] = json!(start + count);
            }
        }
        (Some(section), None, None) if SECTIONS.contains(&section) => {
            result[section] = inventory.get(section).ok_or_else(invalid)?.clone();
        }
        _ => {
            return Err(ToolError::invalid_arguments(
                "Use either section or tool. Only section=tools accepts offset.",
            ));
        }
    }
    Ok(result)
}

pub(crate) struct Handler;

#[async_trait]
impl ToolHandler for Handler {
    async fn handle(
        &self,
        invocation: ToolInvocation,
        _trace: crate::events::ToolEventTrace,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let ToolPayload::Function { arguments } = invocation.payload else {
            return Err(ToolError::invalid_arguments("Expected function arguments"));
        };
        let query = serde_json::from_value(arguments)
            .map_err(|_| ToolError::invalid_arguments("Invalid PioneerOS capabilities query"))?;
        let payload = tokio::task::spawn_blocking(move || {
            select(&read_inventory(std::path::Path::new(INVENTORY))?, query)
        })
        .await
        .map_err(|_| ToolError::internal("PioneerOS inventory reader failed"))??;
        Ok(Box::new(FunctionToolOutput::with_payload(
            payload.to_string(),
            true,
            payload,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Value {
        json!({
            "schema_version": 1, "scope": "host_image",
            "system": {"version": "fixture"},
            "agent_tools": ["ffmpeg"], "runtimes": ["python3"],
            "tools": {"ffmpeg": {"path": "/usr/bin/ffmpeg", "version": "8"}},
            "fonts": {"families": ["Inter", "Geist"]},
            "browser": {"headless": true}
        })
    }

    fn lookup(image: &Value, args: Value) -> Result<Value, ToolError> {
        select(image, serde_json::from_value(args).unwrap())
    }

    #[test]
    fn os_contract_summary_and_lookups_only_return_requested_data() {
        let image = fixture();
        let summary = lookup(&image, json!({})).unwrap();
        assert_eq!(summary["tool_count"], 1);
        assert_eq!(summary["agent_tools"], image["agent_tools"]);
        assert!(summary.get("tools").is_none());
        for section in ["browser", "fonts"] {
            let details = lookup(&image, json!({"section": section})).unwrap();
            assert_eq!(details[section], image[section]);
            assert!(details.get("tools").is_none());
        }
        let found = lookup(&image, json!({"tool": "ffmpeg"})).unwrap();
        assert_eq!(found["details"], image["tools"]["ffmpeg"]);
        assert_eq!(
            lookup(&image, json!({"tool": "missing"})).unwrap()["found"],
            false
        );
        assert!(lookup(&image, json!({"section": "tools", "tool": "ffmpeg"})).is_err());
        assert!(lookup(&image, json!({"offset": 1})).is_err());
        assert!(lookup(&image, json!({"section": "not_in_schema"})).is_err());
    }

    #[test]
    fn os_contract_tools_are_paged_in_name_order() {
        let mut image = fixture();
        for i in (0..PAGE_SIZE).rev() {
            image["tools"][format!("bin{i:03}")] = json!({});
        }
        let first = lookup(&image, json!({"section":"tools"})).unwrap();
        assert_eq!(first["tools"][0], "bin000");
        assert_eq!(first["tools"].as_array().unwrap().len(), PAGE_SIZE);
        let last = lookup(
            &image,
            json!({"section":"tools","offset":first["next_offset"]}),
        )
        .unwrap();
        assert_eq!(last["tools"], json!(["ffmpeg"]));
        assert!(last.get("next_offset").is_none());
    }

    #[test]
    fn os_contract_inventory_reader_rejects_missing_malformed_and_oversized_files() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("capabilities.json");
        assert!(read_inventory(&path).is_err());
        std::fs::write(&path, "{").unwrap();
        assert!(read_inventory(&path).is_err());
        std::fs::write(&path, fixture().to_string()).unwrap();
        assert_eq!(read_inventory(&path).unwrap(), fixture());
        #[cfg(unix)]
        {
            let link = root.path().join("link");
            std::os::unix::fs::symlink(&path, &link).unwrap();
            assert!(read_inventory(&link).is_err());
        }
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_len(MAX_BYTES + 1).unwrap();
        assert!(read_inventory(&path).is_err());
    }

    #[test]
    fn os_contract_rejects_foreign_or_missing_inventory() {
        let mut image = fixture();
        image["scope"] = json!("guest");
        assert!(lookup(&image, json!({})).is_err());
        image["scope"] = json!("host_image");
        image["schema_version"] = json!(2);
        assert!(lookup(&image, json!({})).is_err());
        assert!(lookup(&json!({}), json!({})).is_err());
    }
}
