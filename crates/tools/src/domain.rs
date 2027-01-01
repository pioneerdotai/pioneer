use serde::{Deserialize, Serialize};

pub const APPS_DOMAIN_TOOL_NAMES: &[&str] = &[
    "apps_capabilities",
    "apps_list",
    "apps_get",
    "apps_runtime_info",
    "apps_projects_list",
    "apps_project_get",
    "apps_project_create",
    "apps_project_open",
    "apps_project_history",
    "apps_project_read",
    "apps_project_edit",
    "apps_project_save",
    "apps_project_close",
    "apps_project_detach",
    "apps_package_prepare",
    "apps_package_upload_start",
    "apps_package_upload_finish",
    "apps_package_get",
    "apps_package_discard",
    "apps_preview",
    "apps_install",
    "apps_start",
    "apps_open",
    "apps_update",
    "apps_updates_list",
    "apps_update_get",
    "apps_update_cancel",
    "apps_update_resume",
    "apps_releases_list",
    "apps_release_get",
    "apps_dev_add",
    "apps_dev_list",
    "apps_dev_status",
    "apps_dev_start",
    "apps_dev_stop",
    "apps_dev_restart",
    "apps_dev_logs",
    "apps_dev_open",
    "apps_dev_remove",
    "apps_env_create",
    "apps_env_list",
    "apps_env_get",
    "apps_env_start",
    "apps_env_stop",
    "apps_env_restart",
    "apps_env_remove",
    "apps_env_exec",
    "apps_env_processes",
    "apps_env_process_get",
    "apps_env_process_output",
    "apps_env_process_input",
    "apps_env_process_stop",
    "apps_test_create",
    "apps_test_list",
    "apps_test_get",
    "apps_test_update",
    "apps_test_reset",
    "apps_test_remove",
    "apps_test_restart",
    "apps_test_open",
    "apps_test_component",
    "apps_test_request",
];
pub fn apps_mutation(name: &str) -> bool {
    matches!(
        name,
        "apps_project_create"
            | "apps_project_open"
            | "apps_project_edit"
            | "apps_project_save"
            | "apps_project_close"
            | "apps_project_detach"
            | "apps_package_prepare"
            | "apps_package_upload_start"
            | "apps_package_upload_finish"
            | "apps_package_discard"
            | "apps_install"
            | "apps_update"
            | "apps_update_cancel"
            | "apps_update_resume"
            | "apps_dev_add"
            | "apps_dev_start"
            | "apps_dev_stop"
            | "apps_dev_restart"
            | "apps_dev_open"
            | "apps_dev_remove"
            | "apps_env_create"
            | "apps_env_start"
            | "apps_env_stop"
            | "apps_env_restart"
            | "apps_env_remove"
            | "apps_env_exec"
            | "apps_env_process_input"
            | "apps_env_process_stop"
            | "apps_test_create"
            | "apps_test_update"
            | "apps_test_reset"
            | "apps_test_remove"
            | "apps_test_restart"
            | "apps_test_component"
            | "apps_test_request"
            | "apps_test_open"
            | "apps_start"
    )
}
pub const MEMORY_DOMAIN_TOOL_NAMES: &[&str] = &[
    "memory_search",
    "memory_list",
    "memory_get",
    "memory_remember",
    "memory_forget",
];
pub const TASK_START_OPTIONS_TOOL: &str = "task_start_options";
pub const TASK_IDENTITY_MODELS_LIST_TOOL: &str = "task_identity_models_list";

pub const WORKFLOW_START_OPTIONS_TOOL: &str = "workflow_start_options";
pub const WORKFLOW_IDENTITY_MODELS_LIST_TOOL: &str = "workflow_identity_models_list";

// Both domains expose the same two Thread catalog operations.
const LAUNCH_CATALOG_ALIASES: [(&str, &str, &str); 2] = [
    (
        pioneer_protocol::AgentModelToolName::AgentStartOptions.as_str(),
        TASK_START_OPTIONS_TOOL,
        WORKFLOW_START_OPTIONS_TOOL,
    ),
    (
        pioneer_protocol::AgentModelToolName::IdentityModelsList.as_str(),
        TASK_IDENTITY_MODELS_LIST_TOOL,
        WORKFLOW_IDENTITY_MODELS_LIST_TOOL,
    ),
];

pub fn task_launch_catalog_alias(original: &str) -> Option<&'static str> {
    LAUNCH_CATALOG_ALIASES
        .iter()
        .find_map(|&(name, task, _)| (name == original).then_some(task))
}

pub fn workflow_launch_catalog_alias(original: &str) -> Option<&'static str> {
    LAUNCH_CATALOG_ALIASES
        .iter()
        .find_map(|&(name, _, workflow)| (name == original).then_some(workflow))
}

pub fn launch_catalog_original(alias: &str) -> Option<&'static str> {
    LAUNCH_CATALOG_ALIASES
        .iter()
        .find_map(|&(name, task, workflow)| (alias == task || alias == workflow).then_some(name))
}

pub const TASK_DOMAIN_TOOL_NAMES: &[&str] = &[
    TASK_START_OPTIONS_TOOL,
    TASK_IDENTITY_MODELS_LIST_TOOL,
    "task_capabilities_list",
    "task_create",
    "task_wait",
    "task_result",
    "task_accept",
    "task_revise",
    "task_cancel",
    "task_finish",
    "task_update",
    "task_detach",
    "task_list",
    "task_get",
    "task_reschedule",
    "task_run_now",
    "task_pause",
    "task_resume",
];
macro_rules! workflow_commands {
    ($($command:expr),+ $(,)?) => {
        pub const WORKFLOW_DOMAIN_TOOL_NAMES:&[&str]=&[$($command),+];
        const WORKFLOW_DISCOVERY:&[&str]=&[$($command),+,"secrets_list","secrets_request"];
    }
}
workflow_commands!(
    WORKFLOW_START_OPTIONS_TOOL,
    WORKFLOW_IDENTITY_MODELS_LIST_TOOL,
    "workflow_catalog",
    "workflow_validate",
    "workflow_create",
    "workflow_list",
    "workflow_get",
    "workflow_update",
    "workflow_run",
    "workflow_run_fork",
    "workflow_schedule_list",
    "workflow_schedule_set",
    "workflow_run_get",
    "workflow_run_wait",
    "workflow_run_result",
    "workflow_run_pause",
    "workflow_message_update",
    "workflow_run_resume",
    "workflow_run_cancel",
);
pub const ARTIFACT_DOMAIN_TOOL_NAMES: &[&str] = &[
    "artifact_prepare",
    "artifact_register",
    "artifact_read",
    "artifact_create",
];
pub const THREADS_DOMAIN_TOOL_NAMES: &[&str] = &[
    "threads_tools_result_read",
    "threads_list",
    "threads_history_read",
    "threads_search",
    "threads_children_list",
    "threads_start_options",
    "threads_identity_models_list",
    "thread_message_send",
    "thread_create",
    "threads_turn_start",
];
pub const COMPUTER_USE_DOMAIN_TOOL_NAMES: &[&str] = crate::handlers::computer_use::TOOL_NAMES;
pub const REQUEST_TOOLS_REASON_MAX_CHARS: usize = 512;

pub const REQUEST_TOOLS_DOMAIN_VALUES: &[&str] = &[
    BuiltinToolDomain::Threads.as_str(),
    BuiltinToolDomain::Memory.as_str(),
    BuiltinToolDomain::Task.as_str(),
    BuiltinToolDomain::Workflow.as_str(),
    BuiltinToolDomain::Artifact.as_str(),
    BuiltinToolDomain::ComputerUse.as_str(),
    BuiltinToolDomain::Apps.as_str(),
];

// Domain membership can overlap; tool registration still uses each name once.
pub const BUILTIN_TOOL_DOMAIN_MAP: [(BuiltinToolDomain, &'static [&'static str]); 7] = [
    (BuiltinToolDomain::Threads, THREADS_DOMAIN_TOOL_NAMES),
    (BuiltinToolDomain::Memory, MEMORY_DOMAIN_TOOL_NAMES),
    (BuiltinToolDomain::Task, TASK_DOMAIN_TOOL_NAMES),
    (BuiltinToolDomain::Workflow, WORKFLOW_DISCOVERY),
    (BuiltinToolDomain::Artifact, ARTIFACT_DOMAIN_TOOL_NAMES),
    (
        BuiltinToolDomain::ComputerUse,
        COMPUTER_USE_DOMAIN_TOOL_NAMES,
    ),
    (BuiltinToolDomain::Apps, APPS_DOMAIN_TOOL_NAMES),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuiltinToolDomain {
    Threads,
    Memory,
    Task,
    Workflow,
    Artifact,
    ComputerUse,
    Apps,
}

impl BuiltinToolDomain {
    pub const ALL: [Self; 7] = [
        Self::Threads,
        Self::Memory,
        Self::Task,
        Self::Workflow,
        Self::Artifact,
        Self::ComputerUse,
        Self::Apps,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Threads => "threads",
            Self::Memory => "memory",
            Self::Task => "task",
            Self::Workflow => "workflow",
            Self::Artifact => "artifact",
            Self::ComputerUse => "computer_use",
            Self::Apps => "apps",
        }
    }

    pub const fn tool_names(self) -> &'static [&'static str] {
        match self {
            Self::Threads => THREADS_DOMAIN_TOOL_NAMES,
            Self::Memory => MEMORY_DOMAIN_TOOL_NAMES,
            Self::Task => TASK_DOMAIN_TOOL_NAMES,
            Self::Workflow => WORKFLOW_DISCOVERY,
            Self::Artifact => ARTIFACT_DOMAIN_TOOL_NAMES,
            Self::ComputerUse => COMPUTER_USE_DOMAIN_TOOL_NAMES,
            Self::Apps => APPS_DOMAIN_TOOL_NAMES,
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "threads" => Some(Self::Threads),
            "memory" => Some(Self::Memory),
            "task" => Some(Self::Task),
            "workflow" => Some(Self::Workflow),
            "artifact" => Some(Self::Artifact),
            "computer_use" => Some(Self::ComputerUse),
            "apps" => Some(Self::Apps),
            _ => None,
        }
    }
}

pub fn parse_request_tools_domains(
    arguments: &serde_json::Value,
) -> Result<Vec<BuiltinToolDomain>, String> {
    let object = arguments
        .as_object()
        .ok_or_else(|| "request_tools arguments must be a JSON object".to_owned())?;

    for key in object.keys() {
        if key != "domains" && key != "reason" {
            return Err(format!("request_tools does not accept `{key}`"));
        }
    }

    let domains = object
        .get("domains")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| "request_tools `domains` must be a non-empty array".to_owned())?;

    if domains.is_empty() {
        return Err("request_tools `domains` must be a non-empty array".to_owned());
    }

    let mut parsed = Vec::with_capacity(domains.len());

    for domain in domains {
        let Some(domain) = domain.as_str() else {
            return Err("request_tools `domains` entries must be strings".to_owned());
        };
        let Some(domain) = BuiltinToolDomain::parse(domain) else {
            return Err(format!(
                "invalid request_tools domain `{domain}`; expected one of: {}",
                REQUEST_TOOLS_DOMAIN_VALUES.join(", ")
            ));
        };
        parsed.push(domain);
    }

    let reason = object
        .get("reason")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "request_tools `reason` is required".to_owned())?;

    if reason.trim().is_empty() {
        return Err("request_tools `reason` must be a non-empty string".to_owned());
    }

    if reason.chars().count() > REQUEST_TOOLS_REASON_MAX_CHARS {
        return Err(format!(
            "request_tools `reason` must be at most {REQUEST_TOOLS_REASON_MAX_CHARS} characters"
        ));
    }

    Ok(parsed)
}

pub fn dedupe_request_tools_domains(
    domains: impl IntoIterator<Item = BuiltinToolDomain>,
) -> Vec<BuiltinToolDomain> {
    let mut deduped = Vec::new();
    for domain in domains {
        if !deduped.contains(&domain) {
            deduped.push(domain);
        }
    }
    deduped
}

pub fn builtin_tool_domain_map() -> &'static [(BuiltinToolDomain, &'static [&'static str])] {
    &BUILTIN_TOOL_DOMAIN_MAP
}

pub fn builtin_tool_domain_names(domain: BuiltinToolDomain) -> &'static [&'static str] {
    domain.tool_names()
}

pub fn registered_domain_tool_names<F>(
    domain: BuiltinToolDomain,
    mut is_registered: F,
) -> Vec<&'static str>
where
    F: FnMut(&str) -> bool,
{
    domain
        .tool_names()
        .iter()
        .copied()
        .filter(|name| is_registered(name))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::REQUEST_TOOLS_TOOL_NAME;
    use std::collections::HashSet;

    #[test]
    fn domain_map_contains_exact_builtin_tool_names() {
        assert_eq!(
            BuiltinToolDomain::Memory.tool_names(),
            [
                "memory_search",
                "memory_list",
                "memory_get",
                "memory_remember",
                "memory_forget",
            ]
        );
        assert_eq!(
            BuiltinToolDomain::Task.tool_names(),
            [
                "task_start_options",
                "task_identity_models_list",
                "task_capabilities_list",
                "task_create",
                "task_wait",
                "task_result",
                "task_accept",
                "task_revise",
                "task_cancel",
                "task_finish",
                "task_update",
                "task_detach",
                "task_list",
                "task_get",
                "task_reschedule",
                "task_run_now",
                "task_pause",
                "task_resume",
            ]
        );
        assert_eq!(
            BuiltinToolDomain::Threads.tool_names(),
            [
                "threads_tools_result_read",
                "threads_list",
                "threads_history_read",
                "threads_search",
                "threads_children_list",
                "threads_start_options",
                "threads_identity_models_list",
                "thread_message_send",
                "thread_create",
                "threads_turn_start",
            ]
        );
        assert_eq!(
            BuiltinToolDomain::Artifact.tool_names(),
            [
                "artifact_prepare",
                "artifact_register",
                "artifact_read",
                "artifact_create"
            ]
        );
    }

    #[test]
    fn domain_map_excludes_dynamic_skill_mcp_and_control_tools() {
        let mapped = builtin_tool_domain_map()
            .iter()
            .flat_map(|(_, names)| names.iter().copied())
            .collect::<Vec<_>>();

        assert!(!mapped.contains(&REQUEST_TOOLS_TOOL_NAME));
        assert!(!mapped.contains(&"read_skill"));
        for core_file_tool in crate::tool_index::CORE_FILE_TOOL_NAMES {
            assert!(
                !mapped.contains(core_file_tool),
                "core file tool `{core_file_tool}` must not be a request_tools domain candidate"
            );
        }
        assert!(!mapped.iter().any(|name| name.starts_with("skill.")));
        assert!(!mapped.iter().any(|name| name.starts_with("mcp_")));
        assert!(!mapped.iter().any(|name| name.contains("dynamic")));
    }

    #[test]
    fn domain_map_names_are_unique_within_each_domain() {
        for (_, tool_names) in builtin_tool_domain_map() {
            let mut names = HashSet::new();
            for name in *tool_names {
                assert!(names.insert(*name), "duplicate domain tool name: {name}");
            }
        }
    }

    #[test]
    fn domain_parser_accepts_only_requestable_domain_values() {
        for value in REQUEST_TOOLS_DOMAIN_VALUES {
            assert_eq!(
                BuiltinToolDomain::parse(value).map(BuiltinToolDomain::as_str),
                Some(*value)
            );
        }

        assert_eq!(BuiltinToolDomain::parse("task_create"), None);
        assert_eq!(BuiltinToolDomain::parse("mcp_server_tool"), None);
    }

    #[test]
    fn parse_request_tools_domains_rejects_invalid_tool_name_domains() {
        let error = parse_request_tools_domains(&serde_json::json!({
            "domains": ["task_create"],
            "reason": "Need task tools."
        }))
        .expect_err("tool names must not be accepted as request_tools domains");

        assert!(error.contains("invalid request_tools domain `task_create`"));
    }

    #[test]
    fn parse_request_tools_domains_rejects_strict_schema_violations() {
        let error = parse_request_tools_domains(&serde_json::json!({
            "domains": ["task"],
            "reason": "Need task tools.",
            "toolNames": ["task_create"]
        }))
        .expect_err("request_tools must reject extra keys");
        assert!(error.contains("does not accept `toolNames`"));

        let error = parse_request_tools_domains(&serde_json::json!({
            "domains": ["task"]
        }))
        .expect_err("request_tools must require reason");
        assert!(error.contains("`reason` is required"));

        let error = parse_request_tools_domains(&serde_json::json!({
            "domains": ["task"],
            "reason": "   "
        }))
        .expect_err("request_tools must reject blank reasons");
        assert!(error.contains("`reason` must be a non-empty string"));

        let too_long = "x".repeat(REQUEST_TOOLS_REASON_MAX_CHARS + 1);
        let error = parse_request_tools_domains(&serde_json::json!({
            "domains": ["task"],
            "reason": too_long
        }))
        .expect_err("request_tools must reject overlong reasons");
        assert!(error.contains("must be at most"));

        let error = parse_request_tools_domains(&serde_json::json!({
            "domains": [42],
            "reason": "Need task tools."
        }))
        .expect_err("request_tools domains must be strings");
        assert!(error.contains("entries must be strings"));

        let error = parse_request_tools_domains(&serde_json::json!({
            "domains": [],
            "reason": "Need task tools."
        }))
        .expect_err("request_tools must reject empty domains");
        assert!(error.contains("`domains` must be a non-empty array"));

        let error = parse_request_tools_domains(&serde_json::json!({
            "domains": ["calendar"],
            "reason": "Need task tools."
        }))
        .expect_err("request_tools must reject unknown domains");
        assert!(error.contains("invalid request_tools domain `calendar`"));
    }

    #[test]
    fn dedupe_request_tools_domains_preserves_first_request_order() {
        let deduped = dedupe_request_tools_domains([
            BuiltinToolDomain::Task,
            BuiltinToolDomain::Memory,
            BuiltinToolDomain::Task,
            BuiltinToolDomain::Artifact,
            BuiltinToolDomain::Memory,
        ]);

        assert_eq!(
            deduped,
            vec![
                BuiltinToolDomain::Task,
                BuiltinToolDomain::Memory,
                BuiltinToolDomain::Artifact,
            ]
        );
    }
}
