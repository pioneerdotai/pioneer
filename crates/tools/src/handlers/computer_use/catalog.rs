// Canonical CUA native tool schemas from trycua/cua (MIT).
#[cfg(feature = "computer-use")]
use crate::output_policy::computer_use_output_policy;
#[cfg(feature = "computer-use")]
use crate::spec::{
    ConfiguredToolSpec, ExecutionClass, PayloadKind, ToolIdempotencyMode, ToolRecoveryMetadata,
    ToolRetryClass, ToolSpec,
};
#[cfg(feature = "computer-use")]
use serde_json::Value;

pub use pioneer_protocol::CUA_TOOL_NAMES as TOOL_NAMES;
pub fn upstream_name(name: &str) -> Option<&str> {
    TOOL_NAMES
        .contains(&name)
        .then(|| name.strip_prefix("cua_"))
        .flatten()
}
#[cfg(feature = "computer-use")]
pub fn configured_specs() -> Vec<ConfiguredToolSpec> {
    let native: Value = serde_json::from_str(include_str!("native-contract.json"))
        .expect("pinned native contract is valid JSON");
    let schemas = native["tools"]
        .as_array()
        .expect("native tools")
        .iter()
        .map(|tool| {
            (
                tool["name"].as_str().expect("native name"),
                tool["description"].as_str().expect("native description"),
                tool["input_schema"].clone(),
            )
        })
        .chain(super::browser_catalog::schemas());

    schemas
        .filter_map(|(name, description, mut schema)| {
            let name = format!("cua_{name}");
            if !TOOL_NAMES.contains(&name.as_str()) {
                return None;
            }
            // A Gateway turn owns one trusted session. Only the host can select it.
            if let Some(properties) = schema.get_mut("properties").and_then(Value::as_object_mut) {
                properties.remove("session");
            }
            if let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut) {
                required.retain(|field| field.as_str() != Some("session"));
            }
            let spec = ToolSpec::new(
                name,
                format!("{description} Controls the selected Gateway computer. Gateway owns the turn session. Omit session and reserved transport fields. Observe again after each action to verify its effect. Never replay an unknown outcome."),
                schema,
                PayloadKind::Function,
            )
            .with_recovery(ToolRecoveryMetadata {
                retry_class: ToolRetryClass::Never,
                idempotency_mode: ToolIdempotencyMode::None,
                max_attempts: 1,
                can_resume: false,
                max_wall_clock_secs: None,
            });
            Some(ConfiguredToolSpec::new(
                spec,
                ExecutionClass::Shared,
                computer_use_output_policy(),
            ))
        })
        .collect()
}

#[cfg(all(test, feature = "computer-use"))]
mod tests {
    use super::super::{is_capture, is_passive_operation};
    use super::*;

    #[test]
    fn registered_schemas_match_the_protocol_and_leave_session_control_to_gateway() {
        let specs = configured_specs();
        let names: Vec<_> = specs.iter().map(|s| s.spec.name.as_str()).collect();
        assert_eq!(names.as_slice(), TOOL_NAMES);
        for spec in specs {
            let schema = &spec.spec.parameters;
            assert!(schema["properties"].get("session").is_none());
            assert!(schema["required"].as_array().is_none_or(|fields| {
                fields.iter().all(|field| field.as_str() != Some("session"))
            }));
        }
        for name in [
            "cua_start_session",
            "cua_set_agent_cursor",
            "cua_end_session",
            "cua_browser_click",
            "cua_hotkey",
            "cua_verify_state",
        ] {
            assert!(upstream_name(name).is_none());
        }
    }

    #[test]
    fn desktop_input_requires_a_delivered_frame_with_current_coordinates() {
        assert!(is_capture("get_desktop_state", &serde_json::json!({})));
        for arguments in [
            serde_json::json!({"metadata_only": "display"}),
            serde_json::json!({"metadata_only": "pointer"}),
            serde_json::json!({"display_only": true}),
            serde_json::json!({"screenshot_out_file": "screen.png"}),
        ] {
            assert!(!is_capture("get_desktop_state", &arguments));
        }
        for operation in ["active_context", "get_agent_cursor_state", "screen_lock"] {
            assert!(is_passive_operation(operation));
            assert!(!is_capture(operation, &serde_json::json!({})));
        }
    }

    #[test]
    fn browser_commands_require_bound_tabs_and_fresh_observations() {
        let specs = configured_specs();
        let schema = |name: &str| {
            &specs
                .iter()
                .find(|s| s.spec.name == name)
                .unwrap()
                .spec
                .parameters
        };
        assert_eq!(
            schema("cua_get_browser_state")["required"],
            serde_json::json!(["pid", "window_id"])
        );
        assert_eq!(
            schema("cua_browser_cdp")["required"],
            serde_json::json!(["target_id", "tab_id", "method"])
        );
        assert!(is_passive_operation("get_browser_state"));
        for operation in ["browser_cdp", "browser_prepare", "hover"] {
            assert!(!is_passive_operation(operation));
        }
    }
}
