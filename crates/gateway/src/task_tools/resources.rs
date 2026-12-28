//! Task-specific discovery and launch input. Never installs tools on the caller.
use super::*;
use pioneer_protocol::{
    TurnCapability, TurnCapabilityKind,
    linked_tasks::{LinkedTaskTarget, ResourceRequest, ResourceRow, ResourceSection},
};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct TaskResourceRef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target: Option<LinkedTaskTarget>,
    selection: TurnCapability,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    installation_id: Option<String>,
}

#[derive(Default, Debug, Clone, Serialize, Deserialize)]
pub(super) struct TaskLaunchInput {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    capabilities: Vec<TaskResourceRef>,
    #[serde(flatten)]
    pub(super) selection: AgentToolLaunchSelection,
}

impl TaskLaunchInput {
    pub(super) fn resources(
        &self,
        target: Option<&LinkedTaskTarget>,
    ) -> Result<ResourceRequest, ToolError> {
        let mut request = ResourceRequest::default();
        if !self.capabilities.is_empty()
            && (!self.selection.skill_ids.is_empty() || !self.selection.mcp_server_ids.is_empty())
        {
            return Err(ToolError::invalid_arguments(
                "Choose capabilities or legacy skillIds/mcpServerIds",
            ));
        }
        for reference in &self.capabilities {
            if reference.target.as_ref() != target {
                return Err(ToolError::invalid_arguments(
                    "Resource is from another workspace",
                ));
            }
            match &reference.selection.kind {
                TurnCapabilityKind::McpServer { name, scope_kind }
                | TurnCapabilityKind::McpTool {
                    server_name: name,
                    scope_kind,
                    ..
                } => {
                    let id = reference
                        .installation_id
                        .as_ref()
                        .ok_or_else(|| ToolError::invalid_arguments("Missing installation ID"))?;
                    let key = pioneer_protocol::mcp_server_capability_key(*scope_kind, name);
                    if request
                        .installations
                        .insert(key, id.clone())
                        .is_some_and(|v| &v != id)
                    {
                        return Err(ToolError::invalid_arguments(
                            "Conflicting MCP installations",
                        ));
                    }
                }
                _ if reference.installation_id.is_some() => {
                    return Err(ToolError::invalid_arguments(
                        "Unexpected MCP installation ID",
                    ));
                }
                _ => {}
            }
            request.selected.push(reference.selection.clone());
        }
        Ok(request)
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct TaskCapabilityQuery {
    gateway_id: Option<String>,
    publication_id: Option<String>,
    identity_id: Option<pioneer_protocol::AgentIdentityId>,
    section: ResourceSection,
    search: Option<String>,
    cursor: Option<String>,
    limit: Option<u32>,
}
impl TaskToolHandler {
    pub(super) async fn resources_list(
        &self,
        invocation: ToolInvocation,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        use crate::authorization::ResourceAction;
        let q: TaskCapabilityQuery = decode_tool_args(invocation)?;
        if q.section == ResourceSection::RuntimeSupport {
            return Err(ToolError::invalid_arguments("Choose a resource section"));
        }
        let p = &self.processor;
        let authority = p
            .load_turn_execution_authorization_context(&self.context.turn_id)
            .await
            .map_err(task_runtime_tool_error)?;
        if authority.workspace_id() != self.context.workspace_id || authority.is_linked() {
            return Err(task_tool_authorization_error());
        }
        let target = match (q.gateway_id, q.publication_id) {
            (None, None) => None,
            (Some(gateway_id), Some(publication_id)) => Some(LinkedTaskTarget {
                gateway_id,
                publication_id,
            }),
            _ => {
                return Err(ToolError::invalid_arguments(
                    "Specify both gatewayId and publicationId",
                ));
            }
        };
        let mut binding = p
            .agent_action_binding(&self.context.turn_id)
            .await
            .ok_or_else(task_tool_authorization_error)?;
        if !agent_bound_task_tool_visible(TASK_CAPABILITIES_TOOL, &binding.capabilities) {
            return Err(task_tool_authorization_error());
        }
        if target.is_none() {
            binding
                .refresh_start_options_catalog(p, &self.context.turn_id)
                .await
                .map_err(|_| task_tool_authorization_error())?;
            if q.identity_id
                .as_ref()
                .is_some_and(|id| !binding.options.identities.iter().any(|i| i.id == *id))
            {
                return Err(task_tool_authorization_error());
            }
        }
        let local = &self.context.workspace_id;
        let mut runtime = None;
        let rows = if let Some(t) = &target {
            let links = p
                .gateway_links
                .as_ref()
                .ok_or_else(task_tool_authorization_error)?;
            let peer = links
                .peers()
                .await
                .into_iter()
                .find(|g| g.machine.id == t.gateway_id && g.resources && g.tasks)
                .ok_or_else(task_tool_authorization_error)?;
            if let Some(id) = &q.identity_id {
                let models = p
                    .linked_resources(
                        &authority,
                        &t.gateway_id,
                        Some(&t.publication_id),
                        Some(id.clone()),
                    )
                    .await
                    .map_err(|_| task_tool_authorization_error())?;
                let executors: Vec<pioneer_protocol::AgentToolExecutorModels> =
                    serde_json::from_value(models["executors"].clone())
                        .map_err(|_| task_tool_authorization_error())?;
                if !executors.iter().any(|e| !e.models.is_empty()) {
                    return Err(task_tool_authorization_error());
                }
                if let Some(id) = executors
                    .iter()
                    .find_map(|e| e.provider_id.strip_prefix("cli_runtime:"))
                {
                    let flags = p
                        .linked_resource_rows(
                            &peer,
                            local,
                            &t.publication_id,
                            ResourceSection::RuntimeSupport,
                        )
                        .await
                        .map_err(|_| task_tool_authorization_error())?;
                    runtime = Some(
                        crate::message::linked_catalog::runtime_tools(&flags, id)
                            .ok_or_else(task_tool_authorization_error)?,
                    );
                }
            }
            p.linked_resource_rows(&peer, local, &t.publication_id, q.section.clone())
                .await
                .map_err(|_| ToolError::execution_failed("Target resource catalog unavailable"))?
        } else {
            if let Some(id) = &q.identity_id
                && binding.options.identities.iter().any(|i| {
                    &i.id == id
                        && i.source_kind
                            == pioneer_protocol::AgentIdentitySourceKind::CliRuntimeInstance
                })
            {
                let source = pioneer_crud::load_agent_identity(
                    &p.crud_store.database_connection(),
                    id.as_str(),
                )
                .await
                .map_err(task_runtime_tool_error)?
                .filter(|s| s.workspace_id == *local)
                .ok_or_else(task_tool_authorization_error)?;
                let flags = p
                    .workspace_resource_rows(local, &ResourceSection::RuntimeSupport, None)
                    .await
                    .map_err(task_runtime_tool_error)?;
                runtime = Some(
                    crate::message::linked_catalog::runtime_tools(&flags, &source.source_id)
                        .ok_or_else(task_tool_authorization_error)?,
                );
            }
            p.workspace_resource_rows(local, &q.section, Some(&binding.options))
                .await
                .map_err(task_runtime_tool_error)?
        };
        let allowed_skill =
            |id: &pioneer_protocol::SkillId| binding.options.allowed_skill_ids.contains(id);
        let excluded_packs = rows
            .iter()
            .filter_map(|row| match row {
                ResourceRow::Skill(skill) if !allowed_skill(&skill.skill_id) => {
                    skill.pack.as_ref().map(|p| p.pack_id.clone())
                }
                _ => None,
            })
            .collect::<std::collections::HashSet<_>>();
        let search = q.search.unwrap_or_default().trim().to_lowercase();
        let mut items = Vec::new();
        for row in rows {
            if matches!(row, ResourceRow::Runtime { .. }) {
                continue;
            }
            if target.is_none()
                && !match &row {
                    ResourceRow::Skill(s) => allowed_skill(&s.skill_id),
                    ResourceRow::Pack(p) => !excluded_packs.contains(&p.id),
                    ResourceRow::Mcp { scope, name, .. } => binding
                        .options
                        .allowed_mcp_server_ids
                        .contains(&pioneer_protocol::mcp_server_capability_key(*scope, name)),
                    ResourceRow::Package(_) => true,
                    ResourceRow::Runtime { .. } => false,
                }
            {
                continue;
            }
            let cap = crate::message::linked_catalog::resource_choice(&q.section, &row);
            let (description, installation_id) = match &row {
                ResourceRow::Runtime { .. } => continue,
                ResourceRow::Skill(skill) => (Some(skill.description.clone()), None),
                ResourceRow::Pack(_) => (None, None),
                ResourceRow::Mcp {
                    description,
                    server_id,
                    ..
                } => (Some(description.clone()), Some(server_id.clone())),
                ResourceRow::Package(package) => (package.description.clone(), None),
            };
            if !search.is_empty()
                && ![Some(&cap.id), cap.label.as_ref(), description.as_ref()]
                    .into_iter()
                    .flatten()
                    .any(|s| s.to_lowercase().contains(&search))
            {
                continue;
            }
            if let Some(flags) = runtime {
                let compatible = match &row {
                    ResourceRow::Mcp { .. } => flags.mcp,
                    ResourceRow::Skill(_) | ResourceRow::Pack(_) => flags.skills,
                    ResourceRow::Package(p) => p.components.iter().all(|c| match c.kind.as_str() {
                        "skill" => flags.skills,
                        "mcp" => flags.mcp,
                        _ => true,
                    }),
                    ResourceRow::Runtime { .. } => false,
                };
                if !compatible {
                    continue;
                }
            }
            let permitted = match &cap.kind {
                TurnCapabilityKind::Skill { .. }
                | TurnCapabilityKind::SkillPack { .. }
                | TurnCapabilityKind::App { .. } => {
                    authority.grants_action(ResourceAction::SkillUse)
                }
                TurnCapabilityKind::McpTool { .. } | TurnCapabilityKind::McpServer { .. } => {
                    authority.grants_action(ResourceAction::McpUse)
                }
                _ => {
                    authority.grants_action(ResourceAction::SkillUse)
                        && authority.grants_action(ResourceAction::McpUse)
                }
            };
            if !permitted {
                continue;
            }
            let reference = TaskResourceRef {
                target: target.clone(),
                selection: cap,
                installation_id,
            };
            items.push(json!({"reference":reference,"description":description}));
        }
        let limit = q.limit.unwrap_or(30);
        let scope = json!([
            TASK_CAPABILITIES_TOOL,
            local,
            self.context.thread_id,
            self.context.turn_id,
            target,
            q.identity_id,
            q.section,
            search,
            limit
        ])
        .to_string();
        let page = p
            .page_task_resources(
                json!({"resources":items}),
                limit,
                q.cursor.as_deref(),
                &scope,
            )
            .map_err(|_| {
                ToolError::invalid_arguments(
                    "Invalid or stale resource cursor. Restart reading with limit 1 to 100.",
                )
            })?;
        Ok(function_output(page))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn tool(id: &str) -> TaskResourceRef {
        let row = ResourceRow::Mcp {
            server_id: id.into(),
            name: "demo".into(),
            scope: pioneer_protocol::McpScopeKind::Workspace,
            label: "demo/read".into(),
            tools_count: 2,
            tool: Some("read".into()),
            description: String::new(),
        };
        TaskResourceRef {
            target: Some(LinkedTaskTarget {
                gateway_id: "B".into(),
                publication_id: "project".into(),
            }),
            installation_id: Some(id.into()),
            selection: crate::message::linked_catalog::resource_choice(
                &ResourceSection::McpTools {
                    server_id: id.into(),
                },
                &row,
            ),
        }
    }
    #[test]
    fn task_resource_references_retain_tool_and_installation_and_disallow_mixing() {
        let resource = tool("one");
        let target = resource.target.clone();
        let mut input: TaskLaunchInput =
            serde_json::from_value(json!({"capabilities":[resource]})).unwrap();
        let request = input.resources(target.as_ref()).unwrap();
        assert_eq!(request.installations["mcp-server:workspace:demo"], "one");
        assert!(
            matches!(&request.selected[0].kind,TurnCapabilityKind::McpTool{raw_tool_name,..} if raw_tool_name=="read")
        );
        assert!(input.resources(None).is_err());
        input
            .selection
            .mcp_server_ids
            .push("mcp-server:workspace:demo".into());
        assert!(input.resources(target.as_ref()).is_err());
        input.selection.mcp_server_ids.clear();
        input.capabilities.push(tool("two"));
        assert!(input.resources(target.as_ref()).is_err());
        input.capabilities = (0..513)
            .map(|i| {
                let mut reference = tool("one");
                let TurnCapabilityKind::McpTool { raw_tool_name, .. } =
                    &mut reference.selection.kind
                else {
                    unreachable!()
                };
                *raw_tool_name = format!("read_{i}");
                reference.selection.id = format!("mcp-tool:workspace:demo:read_{i}");
                reference
            })
            .collect();
        let request = input.resources(target.as_ref()).unwrap();
        assert_eq!(request.selected.len(), 513);
        assert_eq!(request.installations.len(), 1);
        assert!(
            serde_json::from_value::<TaskLaunchInput>(json!({"skillIds":[]}))
                .unwrap()
                .resources(None)
                .unwrap()
                .is_empty()
        );
        let schema = super::super::task_create_schema();
        let capabilities =
            &schema["$defs"]["AgentToolLaunchSelection"]["properties"]["capabilities"];
        assert!(capabilities.is_object());
        assert!(capabilities.get("maxItems").is_none());
    }
}
