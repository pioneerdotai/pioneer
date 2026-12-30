// Adapted from trycua/cua, libs/cua-driver/rust/crates/cua-driver-core/src/browser/tools.rs
// and src/wire/schema.rs (MIT, Copyright (c) 2026 Cua AI, Inc.). Gateway binds the session.
use serde_json::{Value, json};

pub(super) fn schemas<'a>() -> Vec<(&'a str, &'a str, Value)> {
    let delivery_mode = json!({
        "type": "string",
        "enum": ["background", "foreground"],
        "default": "background",
        "description": "Background refuses actions that would activate the browser. Use foreground only if the user allows activation."
    });
    let start = json!({"type":"number", "minimum":0});
    let side = json!({"type":"number", "minimum":0, "description":"Must be greater than zero."});
    vec![
        (
            "get_browser_state",
            "Bind a browser window by pid and window_id. Returns target_id and tabs with tab_id for cua_browser_cdp. If setup is required, use cua_browser_prepare and observe again.",
            json!({
                "type": "object",
                "properties": {
                    "pid": {"type":"integer", "description":"Native browser process id."},
                    "window_id": {"type":"integer", "description":"Native window id owned by pid."},
                    "tab_id": {"type":"string", "description":"Inspect this tab. Defaults to the active tab."},
                    "include_snapshot": {"type":"boolean", "default":false, "description":"Read the indexed accessibility tree with viewport bounds and DOM references."},
                    "query": {"type":"string", "maxLength":256, "description":"Filter roles, names or text. Separate alternatives with |. Implies include_snapshot."},
                    "include_screenshot": {"type":"boolean", "default":false, "description":"Capture the visible page and return capture_id and coordinate_space."},
                    "region": {
                        "type":"object", "description":"Crop the screenshot in viewport CSS pixels. Requires include_screenshot.",
                        "properties":{"x":start, "y":start, "width":side, "height":side},
                        "required":["x","y","width","height"], "additionalProperties":false
                    },
                    "refresh_target_id": {"type":"string", "description":"Refresh an exact binding and retain ids for surviving tabs."}
                },
                "required": ["pid", "window_id"],
                "additionalProperties": false
            }),
        ),
        (
            "browser_prepare",
            "Prepare an isolated Chromium profile or attach to an existing profile with the user's permission. Existing profiles require remote debugging enabled by the user. Observe the window with cua_get_browser_state after setup.",
            json!({
                "type": "object",
                "properties": {
                    "pid": {"type":"integer", "description":"Browser process id. Required unless launching an isolated profile."},
                    "window_id": {"type":"integer", "description":"Exact window to authorize for existing_profile."},
                    "allow_launch": {"type":"boolean", "description":"Allow launching an isolated Chromium process. Defaults to false."},
                    "profile": {
                        "type":"object", "description":"Use with allow_launch=true for a driver-owned profile.",
                        "properties": {
                            "mode": {"type":"string", "enum":["isolated_new","isolated_named"]},
                            "name": {"type":"string", "description":"Required for isolated_named only. Use 1-64 path-safe ASCII characters."}
                        },
                        "required":["mode"], "additionalProperties":false
                    },
                    "strategy": {
                        "type":"object", "description":"Attach to the running profile at pid and window_id.",
                        "properties":{"kind":{"type":"string","enum":["existing_profile"]}},
                        "required":["kind"], "additionalProperties":false
                    },
                    "delivery_mode": delivery_mode
                },
                "required": [],
                "additionalProperties": true
            }),
        ),
        (
            "browser_cdp",
            "Send one driver-policy-filtered Chrome DevTools Protocol command to an observed tab. Page.navigate accepts HTTP, HTTPS or about:blank. Runtime.evaluate executes JavaScript with page privileges.",
            json!({
                "type": "object",
                "properties": {
                    "target_id": {"type":"string", "description":"Opaque target id from cua_get_browser_state."},
                    "tab_id": {"type":"string", "description":"Opaque tab id from the same binding."},
                    "method": {"type":"string", "description":"CDP method such as Page.navigate."},
                    "params": {"type":"object", "description":"Parameters for this command.", "additionalProperties":true},
                    "delivery_mode": delivery_mode
                },
                "required": ["target_id", "tab_id", "method"],
                "additionalProperties": false
            }),
        ),
    ]
}
