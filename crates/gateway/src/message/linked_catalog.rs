//! Read-only discovery. A pairing authenticates a Gateway, not one of its
//! users. The owner publishes workspaces and the caller narrows visibility.
use super::{
    MessageProcessor,
    agent_action_tools::{
        CatalogReader, models_for_reader, workspace_identities, workspace_identities_in_order,
    },
};
use crate::authorization::{ExecutionAuthorizationContext, ResourceAction};
use futures_util::future::BoxFuture;
use pioneer_gateway_links::{Catalog, CatalogSource, Links, Peer, Query, RemoteAgent, Result};
use pioneer_protocol::linked_tasks::{ResourceRow, ResourceSection};
use pioneer_protocol::{
    AgentIdentityId, AgentIdentitySourceKind, AgentToolBackendKind, gateway_links::*,
};
use serde_json::{Value, json};
use std::sync::{Arc, Weak};

struct Source(Weak<MessageProcessor>);

/// Only disclose catalog state for an already visible destination. A missing
/// publication and a withdrawn grant have the same non-disclosing response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CatalogRejection {
    Hidden,
    Offline,
    Incompatible,
    Unavailable,
    ResourceChanged,
    InstallationChanged,
    InvalidSelection,
}

impl From<Problem> for CatalogRejection {
    fn from(problem: Problem) -> Self {
        match problem {
            Problem::Forbidden | Problem::Revoked => Self::Hidden,
            Problem::Unreachable | Problem::Paused => Self::Offline,
            Problem::Incompatible => Self::Incompatible,
            _ => Self::Unavailable,
        }
    }
}

impl CatalogRejection {
    pub(super) fn response(
        self,
        id: pioneer_protocol::RequestId,
    ) -> pioneer_protocol::JsonRpcErrorResponse {
        use pioneer_protocol::*;
        const INTERNAL_ERROR_CODE: i64 = -32603;
        let (code, reason) = match self {
            Self::Hidden => {
                return crate::authorization::AuthorizationExternalError::NotFound.response(id);
            }
            Self::Offline => (INTERNAL_ERROR_CODE, "linked_gateway_offline"),
            Self::Incompatible => (INVALID_PARAMS_CODE, "linked_gateway_incompatible"),
            Self::Unavailable => (INTERNAL_ERROR_CODE, "linked_catalog_unavailable"),
            Self::ResourceChanged => (INVALID_PARAMS_CODE, "linked_resource_changed"),
            Self::InstallationChanged => (INVALID_PARAMS_CODE, "linked_mcp_installation_changed"),
            Self::InvalidSelection => (INVALID_PARAMS_CODE, "invalid_resource_selection"),
        };
        JsonRpcErrorResponse {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id: Some(id),
            error: JsonRpcError {
                code,
                message: reason.to_owned(),
                data: Some(json!({ "code": reason })),
            },
        }
    }
}

impl std::fmt::Display for CatalogRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Hidden => "target unavailable",
            Self::Offline => "linked gateway offline",
            Self::Incompatible => "linked gateway incompatible",
            Self::Unavailable => "target resource catalog unavailable",
            Self::ResourceChanged => "resource no longer available in selected workspace",
            Self::InstallationChanged => "MCP installation changed",
            Self::InvalidSelection => "invalid resource selection",
        })
    }
}

impl std::error::Error for CatalogRejection {}

// Constructed only after verifying publication on this authenticated pairing.
pub(super) struct PublishedSpace(String);
impl PublishedSpace {
    pub(super) fn id(&self) -> &str {
        &self.0
    }
}

impl CatalogSource for Source {
    fn read(&self, pairing: String, query: Query) -> BoxFuture<'static, Result<Catalog>> {
        let owner = self.0.upgrade();
        Box::pin(async move {
            let processor = owner.ok_or(Problem::Unreachable)?;
            processor.published_catalog(&pairing, query).await
        })
    }
}

async fn publications(links: &Links, peer: &Peer) -> Result<Vec<Space>> {
    if peer.status == Status::Paused {
        return Err(Problem::Paused);
    }
    if peer.status != Status::Online {
        return Err(Problem::Unreachable);
    }
    let Catalog::Spaces(spaces) = links.read_catalog(peer, Query::Spaces).await? else {
        return Err(Problem::Incompatible);
    };
    if spaces
        .iter()
        .any(|s| s.id.is_empty() || s.id.len() > 128 || s.name.chars().any(char::is_control))
    {
        return Err(Problem::Incompatible);
    }
    Ok(spaces)
}

impl MessageProcessor {
    pub(crate) fn attach_link_catalog(self: &Arc<Self>) {
        if let Some(links) = &self.gateway_links {
            links.attach_tasks(Arc::new(super::linked_tasks::Source(Arc::downgrade(self))));
            links.attach_catalog(Arc::new(Source(Arc::downgrade(self))));
        }
    }

    pub(super) async fn execute_link_command(
        &self,
        links: &Arc<Links>,
        command: Command,
        address: String,
    ) -> Reply {
        let result: Result<Reply> = async {
            match command {
                Command::Access { revision } => {
                    let peer = links.peer(&revision).await?;
                    let result = publications(links, &peer).await;
                    let problem = result.as_ref().err().copied();
                    let remote = result.unwrap_or_default();
                    let local = self
                        .crud_store
                        .link_spaces()
                        .await
                        .map_err(|_| Problem::Storage)?;
                    let grants = self.grants(&peer.pairing, None).await?;
                    links.peer(&revision).await?;
                    Ok(Reply::Access {
                        access: Access {
                            local,
                            remote,
                            grants,
                            problem,
                        },
                    })
                }
                Command::ToggleAccess {
                    revision,
                    workspace,
                    remote,
                    grant,
                } => {
                    let peer = links.peer(&revision).await?;
                    if let Some(id) = &remote {
                        if id.is_empty() || id.len() > 128 {
                            return Err(Problem::Forbidden);
                        }
                        if grant.is_none()
                            && !publications(links, &peer)
                                .await?
                                .iter()
                                .any(|s| &s.id == id)
                        {
                            return Err(Problem::Conflict);
                        }
                    }
                    let id = hex::encode(rand::random::<[u8; 16]>());
                    links.peer(&revision).await?;
                    if !self
                        .crud_store
                        .change_link_grant(
                            &peer.pairing,
                            &workspace,
                            remote.as_deref(),
                            grant.as_deref(),
                            &id,
                        )
                        .await
                        .map_err(|_| Problem::Storage)?
                    {
                        return Err(Problem::Conflict);
                    }
                    links.peer(&revision).await?;
                    if let Some(grant) = grant.as_deref() {
                        self.withdraw_tasks(&peer.pairing, Some(grant))
                            .await
                            .map_err(|_| Problem::Storage)?;
                    }
                    self.refresh_linked_capabilities(&peer.pairing).await;
                    Ok(Reply::AccessChanged {
                        grant: grant.is_none().then_some(id),
                    })
                }
                Command::Unlink { ref revision } => {
                    let prior = links.pairing_for_removal(revision).await;
                    let reply = links.execute(command, address).await;
                    if matches!(reply, Reply::Overview { .. })
                        && let Some(pairing) = prior
                    {
                        self.withdraw_tasks(&pairing, None)
                            .await
                            .map_err(|_| Problem::Storage)?;
                        // A removed pairing is unreachable even if cleanup fails.
                        if self.crud_store.forget_link_grants(&pairing).await.is_err() {
                            tracing::warn!("Could not remove obsolete link workspace grants");
                        }
                    }
                    Ok(reply)
                }
                _ => Ok(links.execute(command, address).await),
            }
        }
        .await;
        result.unwrap_or_else(|problem| Reply::Failed { problem })
    }

    pub(super) async fn grants(&self, pairing: &str, local: Option<&str>) -> Result<Vec<Grant>> {
        self.crud_store
            .link_grants(pairing, local)
            .await
            .map_err(|_| Problem::Storage)
    }

    pub(super) async fn published_space(
        &self,
        pairing: &str,
        publication: &str,
    ) -> Result<PublishedSpace> {
        self.grants(pairing, None)
            .await?
            .into_iter()
            .find(|g| g.remote.is_none() && g.id == publication)
            .map(|g| PublishedSpace(g.workspace))
            .ok_or(Problem::Forbidden)
    }

    pub(crate) fn page_task_resources(
        &self,
        value: Value,
        limit: u32,
        cursor: Option<&str>,
        scope: &str,
    ) -> anyhow::Result<Value> {
        super::thread_launch_pages::catalog_page(
            value,
            limit,
            cursor,
            &self.thread_read_cursor_codec()?,
            scope,
        )
    }
    pub(crate) async fn check_runtime_resources(
        &self,
        workspace: &str,
        provider: &str,
        execution: &[pioneer_protocol::TurnCapability],
    ) -> anyhow::Result<()> {
        let Some(runtime) = provider.strip_prefix("cli_runtime:") else {
            return Ok(());
        };
        if execution.is_empty() {
            return Ok(());
        }
        let rows = self
            .workspace_resource_rows(workspace, &ResourceSection::RuntimeSupport, None)
            .await?;
        let flags = runtime_tools(&rows, runtime)
            .ok_or_else(|| anyhow::anyhow!("CLI runtime unavailable"))?;
        for cap in execution {
            use pioneer_protocol::TurnCapabilityKind as K;
            let supported = match cap.kind {
                K::Skill { .. } => flags.skills,
                K::McpTool { .. } | K::McpServer { .. } => flags.mcp,
                _ => false,
            };
            anyhow::ensure!(supported, "selected resource unsupported by CLI runtime");
        }
        Ok(())
    }

    pub(crate) async fn workspace_resource_rows(
        &self,
        workspace: &str,
        section: &ResourceSection,
        options: Option<&pioneer_protocol::AgentToolOptionsProjection>,
    ) -> anyhow::Result<Vec<ResourceRow>> {
        use pioneer_protocol::PackageKind;
        match section {
            ResourceSection::RuntimeSupport => Ok(self
                .cli_runtime_readiness_snapshot_or_seed(workspace)
                .await?
                .runtimes
                .into_iter()
                .filter(|r| r.enabled)
                .map(|r| ResourceRow::Runtime {
                    id: r.runtime_id,
                    skills: r.capabilities.supports_skills,
                    mcp: r.capabilities.supports_mcp_tools,
                })
                .collect()),
            ResourceSection::Skills => {
                let inventory = self
                    .selectable_skill_inventory(workspace, None, true, false)
                    .await?;
                let mut rows = Vec::new();
                let mut packs = std::collections::HashSet::new();
                for mut skill in inventory.skills {
                    if skill.is_package_component()
                        || !skill.policy.allow_implicit_invocation_editable
                        || !skill.install.installed
                        || !skill.policy.enabled
                        || skill.status != "active"
                    {
                        continue;
                    }
                    if let Some(pack) = &skill.pack {
                        packs.insert(pack.pack_id.clone());
                    }
                    skill.fingerprint.clear();
                    skill.version = None;
                    skill.trust_level.clear();
                    skill.status_reason = None;
                    rows.push(ResourceRow::Skill(Box::new(skill)));
                }
                rows.extend(
                    inventory
                        .packs
                        .into_iter()
                        .filter(|p| packs.contains(&p.id))
                        .map(ResourceRow::Pack),
                );
                Ok(rows)
            }
            ResourceSection::Apps => {
                self.resource_packages(workspace, PackageKind::App, options)
                    .await
            }
            ResourceSection::Plugins => {
                self.resource_packages(workspace, PackageKind::Plugin, options)
                    .await
            }
            ResourceSection::McpServers => self.resource_mcp(workspace, None).await,
            ResourceSection::McpTools { server_id } => {
                self.resource_mcp(workspace, Some(server_id)).await
            }
        }
    }

    pub(crate) async fn linked_resource_rows(
        &self,
        peer: &Peer,
        local: &str,
        publication: &str,
        section: ResourceSection,
    ) -> Result<Vec<ResourceRow>> {
        let links = self.gateway_links.as_ref().ok_or(Problem::Unreachable)?;
        if !peer.resources {
            return Err(Problem::Incompatible);
        }
        let grant = self
            .grants(&peer.pairing, Some(local))
            .await?
            .into_iter()
            .find(|g| g.remote.as_deref() == Some(publication))
            .ok_or(Problem::Forbidden)?;
        let Catalog::Resources(rows) = links
            .read_catalog(
                peer,
                Query::Resources {
                    publication: publication.to_owned(),
                    section: section.clone(),
                },
            )
            .await?
        else {
            return Err(Problem::Incompatible);
        };
        if !self
            .grants(&peer.pairing, Some(local))
            .await?
            .contains(&grant)
        {
            return Err(Problem::Forbidden);
        }
        for row in &rows {
            let matches = match (&section, row) {
                (ResourceSection::RuntimeSupport, ResourceRow::Runtime { .. })
                | (ResourceSection::Skills, ResourceRow::Skill(_) | ResourceRow::Pack(_))
                | (ResourceSection::Plugins | ResourceSection::Apps, ResourceRow::Package(_))
                | (ResourceSection::McpServers, ResourceRow::Mcp { tool: None, .. }) => true,
                (
                    ResourceSection::McpTools { server_id },
                    ResourceRow::Mcp {
                        server_id: actual,
                        tool: Some(_),
                        ..
                    },
                ) => actual == server_id,
                _ => false,
            };
            if !matches {
                return Err(Problem::Incompatible);
            }
        }
        Ok(rows)
    }
    pub(super) async fn published_catalog(&self, pairing: &str, query: Query) -> Result<Catalog> {
        let presentation = matches!(query, Query::Composer { .. });
        let (publication, identity) = match query {
            Query::Spaces => {
                let local = self
                    .crud_store
                    .link_spaces()
                    .await
                    .map_err(|_| Problem::Storage)?;
                let grants = self.grants(pairing, None).await?;
                return Ok(Catalog::Spaces(
                    local
                        .into_iter()
                        .filter_map(|s| {
                            let g = grants
                                .iter()
                                .find(|g| g.remote.is_none() && g.workspace == s.id)?;
                            Some(Space {
                                id: g.id.clone(),
                                name: s.name,
                            })
                        })
                        .collect(),
                ));
            }
            Query::Resources {
                publication,
                section,
            } => {
                let space = self.published_space(pairing, &publication).await?;
                let rows = self
                    .workspace_resource_rows(space.id(), &section, None)
                    .await
                    .map_err(|_| Problem::Storage)?;
                if self.published_space(pairing, &publication).await?.id() != space.id() {
                    return Err(Problem::Conflict);
                }
                return Ok(Catalog::Resources(rows));
            }
            Query::Composer {
                publication,
                identity,
            } => (publication, identity),
            Query::Agents { publication } => (publication, None),
            Query::Models {
                publication,
                identity,
            } => (publication, Some(identity)),
        };
        let space = self.published_space(pairing, &publication).await?;
        let picker_runtimes = if presentation && identity.is_none() {
            Some(
                self.cli_runtime_readiness_snapshot_or_seed(space.id())
                    .await
                    .map_err(|_| Problem::Storage)?
                    .runtimes,
            )
        } else {
            None
        };
        let agents = workspace_identities_in_order(self, space.id(), picker_runtimes.as_deref())
            .await
            .map_err(|_| Problem::Storage)?;
        let result = if let Some(id) = identity {
            let agent = agents
                .iter()
                .find(|a| a.id == id)
                .ok_or(Problem::Forbidden)?;
            let source = pioneer_crud::load_agent_identity(
                &self.crud_store.database_connection(),
                id.as_str(),
            )
            .await
            .map_err(|_| Problem::Storage)?
            .ok_or(Problem::Forbidden)?;
            if source.workspace_id != space.id()
                || source.source_fingerprint != agent.source_fingerprint
                || u64::try_from(source.source_revision).ok() != Some(agent.source_revision)
                || source.status != "active"
                || source.retired_at.is_some()
            {
                return Err(Problem::Conflict);
            }
            let executors = models_for_reader(
                self,
                agent,
                &source.source_id,
                if presentation {
                    CatalogReader::Composer(&space)
                } else {
                    CatalogReader::Published(&space)
                },
            )
            .await
            .map_err(|_| Problem::Storage)?;
            if !workspace_identities(self, space.id())
                .await
                .map_err(|_| Problem::Storage)?
                .contains(agent)
            {
                return Err(Problem::Conflict);
            }
            Catalog::Models(executors)
        } else {
            Catalog::Agents(
                agents
                    .into_iter()
                    .map(|a| RemoteAgent {
                        identity_id: a.id,
                        display_name: a.display_name,
                        source_kind: a.source_kind,
                    })
                    .collect(),
            )
        };
        self.published_space(pairing, &publication).await?;
        Ok(result)
    }

    pub(super) async fn linked_machines(&self, local: &str) -> Result<Vec<Value>> {
        let mut machines = vec![];
        if let Some(links) = &self.gateway_links {
            let peers = links.peers().await;
            if peers.is_empty() {
                return Ok(machines);
            }
            let visible = self
                .crud_store
                .consuming_pairs(local)
                .await
                .map_err(|_| Problem::Storage)?;
            for peer in peers {
                if visible.contains(&peer.pairing) {
                    machines.push(json!({"gatewayId":peer.machine.id,"name":peer.machine.name,"os":peer.machine.os,
                        "status":peer.status,"tasksSupported":peer.tasks,"catalogSupported":(peer.status==Status::Online).then_some(peer.compatible)}));
                }
            }
        }
        Ok(machines)
    }

    pub(crate) async fn linked_resources(
        &self,
        authority: &ExecutionAuthorizationContext,
        gateway: &str,
        publication: Option<&str>,
        identity: Option<AgentIdentityId>,
    ) -> Result<Value> {
        let local = authority.workspace_id();
        let links = self.gateway_links.as_ref().ok_or(Problem::Forbidden)?;
        let peer = links
            .peers()
            .await
            .into_iter()
            .find(|p| p.machine.id == gateway)
            .ok_or(Problem::Forbidden)?;
        let before = self.grants(&peer.pairing, Some(local)).await?;
        if !before.iter().any(|g| g.remote.is_some()) {
            return Err(Problem::Forbidden);
        }
        let mut value =
            json!({"gatewayId":gateway,"gatewayName":peer.machine.name,"readOnly":!peer.tasks});
        if let Some(publication) = publication {
            let grant = before
                .iter()
                .find(|g| g.remote.as_deref() == Some(publication))
                .ok_or(Problem::Forbidden)?;
            value["publicationId"] = json!(publication);
            if let Some(id) = identity {
                let Catalog::Models(mut executors) = links
                    .read_catalog(
                        &peer,
                        Query::Models {
                            publication: publication.into(),
                            identity: id.clone(),
                        },
                    )
                    .await?
                else {
                    return Err(Problem::Incompatible);
                };
                executors.retain_mut(|e| {
                    let cli = e.backend == AgentToolBackendKind::Cli;
                    // The role registry keys CLI grants by runtime ID, not by the
                    // executor's "cli_runtime:" presentation prefix.
                    let source = if cli {
                        let Some(source) = e.provider_id.strip_prefix("cli_runtime:") else {
                            return false;
                        };
                        source
                    } else {
                        e.provider_id.as_str()
                    };
                    if !authority.child_launch_executor_allowed(source, cli) {
                        return false;
                    }
                    e.models
                        .retain(|m| authority.child_launch_model_allowed(source, &m.id, cli));
                    !e.models.is_empty() || e.unavailable_reason.is_some()
                });
                value["identityId"] = json!(id);
                value["executors"] = json!(executors);
            } else {
                let Catalog::Agents(mut agents) = links
                    .read_catalog(
                        &peer,
                        Query::Agents {
                            publication: publication.into(),
                        },
                    )
                    .await?
                else {
                    return Err(Problem::Incompatible);
                };
                agents.retain(|agent| match agent.source_kind {
                    AgentIdentitySourceKind::NativeAgent => {
                        authority.grants_action(ResourceAction::ProviderUse)
                    }
                    AgentIdentitySourceKind::CliRuntimeInstance => {
                        authority.grants_action(ResourceAction::CliRuntimeUse)
                    }
                    AgentIdentitySourceKind::Ephemeral => false,
                });
                value["agents"] = json!(agents);
            }
            if !self
                .grants(&peer.pairing, Some(local))
                .await?
                .contains(grant)
            {
                return Err(Problem::Forbidden);
            }
        } else {
            if identity.is_some() {
                return Err(Problem::Forbidden);
            }
            let remote = publications(links, &peer).await?;
            let after = self.grants(&peer.pairing, Some(local)).await?;
            value["workspaces"] = Value::Array(
                remote
                    .into_iter()
                    .filter(|s| {
                        before
                            .iter()
                            .any(|g| g.remote.as_ref() == Some(&s.id) && after.contains(g))
                    })
                    .map(|s| json!({"publicationId":s.id,"name":s.name}))
                    .collect(),
            );
        }
        links.peer(&peer.revision).await?;
        Ok(value)
    }
}

impl MessageProcessor {
    pub(super) async fn reply_composer_targets(
        &self,
        c: &super::RequestContext,
        request: super::JsonRpcRequest,
        workspace: &str,
    ) {
        let result = match serde_json::from_value(request.params.unwrap_or_default()) {
            Ok(params) => self.composer_targets(c, workspace, params).await,
            Err(_) => Err(Problem::Forbidden),
        };
        match result {
            Ok(data) => {
                if let Ok(reply) = super::JsonRpcResponse::from_result(request.id, &data) {
                    let _ = self.send_json(c.connection_id(), &reply).await;
                }
            }
            Err(problem) => {
                self.send_error(
                    c.connection_id(),
                    CatalogRejection::from(problem).response(request.id),
                )
                .await
            }
        }
    }

    /// Discovery never grants execution. Both the grant and the selected model
    /// are checked again at admission, independently of the picker cache.
    pub(super) async fn composer_targets(
        &self,
        c: &super::RequestContext,
        local: &str,
        query: pioneer_protocol::linked_tasks::ComposerTargetsParams,
    ) -> Result<pioneer_protocol::linked_tasks::ComposerTargets> {
        use crate::authorization::{ActionGateDecision, AuthorizationService};
        use pioneer_protocol::linked_tasks::{ComposerExecutor, ComposerGateway, ComposerTargets};
        let mut output = ComposerTargets::default();
        let Some(links) = &self.gateway_links else {
            return Ok(output);
        };
        let peers = links.peers().await;
        if peers.is_empty() {
            return Ok(output);
        }
        let visible = self
            .crud_store
            .consuming_pairs(local)
            .await
            .map_err(|_| Problem::Storage)?;
        let view = if let Some((key, _)) = super::linked_tasks::route(&query.thread_id) {
            let r = self
                .crud_store
                .linked_task_reference(key)
                .await
                .map_err(|_| Problem::Storage)?
                .filter(|r| !r.revoked && r.workspace_id == local)
                .ok_or(Problem::Forbidden)?;
            self.authorize_linked_view(c, &r, ResourceAction::AgentTurnStart)
                .await
                .map_err(|_| Problem::Forbidden)?;
            Some(r)
        } else {
            None
        };
        let visible = visible
            .into_iter()
            .filter(|pair| view.as_ref().is_none_or(|r| &r.pairing == pair))
            .collect::<std::collections::HashSet<_>>();
        output.gateways = peers
            .iter()
            .filter(|p| visible.contains(&p.pairing))
            .map(|p| ComposerGateway {
                machine: p.machine.clone(),
                status: p.status,
                resources: p.resources && query.model_presentation,
                supported: p.status == Status::Online && p.composer && p.compatible && p.tasks,
            })
            .collect();
        let Some(id) = query.gateway_id else {
            return Ok(output);
        };
        let peer = peers
            .into_iter()
            .find(|p| p.machine.id == id && visible.contains(&p.pairing))
            .ok_or(Problem::Forbidden)?;
        if peer.status != Status::Online {
            return Err(Problem::Unreachable);
        }
        if !peer.composer || !peer.compatible || !peer.tasks {
            return Err(Problem::Incompatible);
        }
        let grants = self.grants(&peer.pairing, Some(local)).await?;
        let spaces = publications(links, &peer).await?;
        output.workspaces = spaces
            .into_iter()
            .filter(|s| {
                view.as_ref().is_none_or(|r| r.publication == s.id)
                    && grants.iter().any(|g| g.remote.as_ref() == Some(&s.id))
            })
            .collect();
        if let Some(publication) = query.publication_id {
            if !output.workspaces.iter().any(|s| s.id == publication) {
                return Err(Problem::Forbidden);
            }
            if let Some(section) = query.resources {
                let policy = AuthorizationService::new();
                let allowed = |action| {
                    !matches!(
                        policy.authorize_action(c.principal().kind, c.role_key(), action),
                        ActionGateDecision::Deny { .. }
                    )
                };
                let skills = allowed(ResourceAction::SkillUse);
                let mcp = allowed(ResourceAction::McpUse);
                if !match &section {
                    ResourceSection::Skills | ResourceSection::Apps => skills,
                    ResourceSection::RuntimeSupport => false,
                    ResourceSection::McpServers | ResourceSection::McpTools { .. } => mcp,
                    _ => skills && mcp,
                } {
                    return Err(Problem::Forbidden);
                }
                output.rows = self
                    .linked_resource_rows(&peer, local, &publication, section)
                    .await?;
                return Ok(output);
            }
            let runtimes = if query.model_presentation && peer.resources {
                self.linked_resource_rows(
                    &peer,
                    local,
                    &publication,
                    ResourceSection::RuntimeSupport,
                )
                .await?
            } else {
                vec![]
            };
            let catalog_query = |identity| {
                Query::Composer {
                    publication: publication.clone(),
                    identity,
                }
                .with_model_presentation(query.model_presentation)
            };
            let Catalog::Agents(agents) = links.read_catalog(&peer, catalog_query(None)).await?
            else {
                return Err(Problem::Incompatible);
            };
            let policy = AuthorizationService::new();
            let kind = c.principal().kind;
            let role = c.role_key();
            for agent in agents {
                let cli = match agent.source_kind {
                    AgentIdentitySourceKind::NativeAgent => false,
                    AgentIdentitySourceKind::CliRuntimeInstance => true,
                    AgentIdentitySourceKind::Ephemeral => continue,
                };
                let action = if cli {
                    ResourceAction::CliRuntimeUse
                } else {
                    ResourceAction::ProviderUse
                };
                if matches!(
                    policy.authorize_action(kind, role, action),
                    ActionGateDecision::Deny { .. }
                ) {
                    continue;
                }
                let Catalog::Models(models) = links
                    .read_catalog(&peer, catalog_query(Some(agent.identity_id.clone())))
                    .await?
                else {
                    return Err(Problem::Incompatible);
                };
                for mut executor in models {
                    if executor.unavailable_reason.is_some()
                        || executor.backend
                            != if cli {
                                AgentToolBackendKind::Cli
                            } else {
                                AgentToolBackendKind::Api
                            }
                    {
                        continue;
                    }
                    let provider = &executor.provider_id;
                    if cli {
                        let Some(runtime) = provider.strip_prefix("cli_runtime:") else {
                            continue;
                        };
                        if !policy.cli_runtime_allowed(kind, role, runtime) {
                            continue;
                        }
                        executor
                            .models
                            .retain(|m| policy.cli_model_allowed(kind, role, runtime, &m.id));
                    } else {
                        if !policy.provider_allowed(kind, role, provider) {
                            continue;
                        }
                        executor
                            .models
                            .retain(|m| policy.provider_model_allowed(kind, role, provider, &m.id));
                    }
                    if executor.models.is_empty() {
                        continue;
                    }
                    executor.default_model_id = None;
                    output.executors.push(ComposerExecutor {
                        runtime_tools: executor
                            .provider_id
                            .strip_prefix("cli_runtime:")
                            .and_then(|runtime| runtime_tools(&runtimes, runtime)),
                        identity: agent.identity_id.clone(),
                        name: agent.display_name.clone(),
                        executor,
                    });
                }
            }
        }
        if query.model_presentation {
            // The local selector lists API providers by ID, then CLI instances in runtime order.
            output.executors.sort_by_cached_key(|entry| {
                let cli = entry.executor.backend == AgentToolBackendKind::Cli;
                (cli, (!cli).then(|| entry.executor.provider_id.clone()))
            });
        }
        let after = self.grants(&peer.pairing, Some(local)).await?;
        if grants
            .iter()
            .any(|g| g.remote.is_some() && !after.contains(g))
        {
            return Err(Problem::Forbidden);
        }
        links.peer(&peer.revision).await?;
        Ok(output)
    }
}

/// A projected continuation can be executed on the consumer. Only its
/// user-visible selection belongs in this history, never local package data.
pub(super) fn present_source_selection(
    launch: &pioneer_protocol::linked_tasks::ForegroundLaunch,
) -> anyhow::Result<Vec<pioneer_protocol::UserMessageAttachment>> {
    let mut packs = launch
        .source_packs
        .iter()
        .map(|p| (p.pack_id.clone(), p.label.clone()))
        .collect::<std::collections::HashMap<_, _>>();
    for p in launch.source_skills.iter().filter_map(|s| s.pack.as_ref()) {
        packs.insert(p.pack_id.clone(), p.label.clone());
    }
    super::agent_runtime::user_message_attachments_from_capabilities_with_lookup(
        &launch.turn.capabilities,
        |id| {
            launch
                .source_skills
                .iter()
                .find(|s| &s.skill_id == id)
                .map(|s| (s.owner.as_deref(), s.slug.as_str(), s.source_kind.as_str()))
        },
        &packs,
    )
}

/// Typed rows are shared by the agent and the composer. Only the destination
/// can turn a row into an executable selection.
pub(crate) fn runtime_tools(
    rows: &[ResourceRow],
    runtime: &str,
) -> Option<pioneer_protocol::linked_tasks::RuntimeTools> {
    rows.iter().find_map(|row| match row {
        ResourceRow::Runtime { id, skills, mcp } if id == runtime => {
            Some(pioneer_protocol::linked_tasks::RuntimeTools {
                skills: *skills,
                mcp: *mcp,
            })
        }
        _ => None,
    })
}

pub(crate) fn resource_choice(
    section: &ResourceSection,
    row: &ResourceRow,
) -> pioneer_protocol::TurnCapability {
    use pioneer_protocol::{PackageKind, TurnCapability as Cap, TurnCapabilityKind as Kind};
    match row {
        ResourceRow::Runtime { .. } => unreachable!("runtime support is not a selectable resource"),
        ResourceRow::Skill(s) => Cap {
            id: pioneer_protocol::skill_capability_key(&s.skill_id),
            label: Some(s.display_name.clone()),
            kind: Kind::Skill {
                skill_id: s.skill_id.clone(),
                pack_id: s.pack.as_ref().map(|p| p.pack_id.clone()),
            },
        },
        ResourceRow::Pack(p) => Cap {
            id: pioneer_protocol::skill_pack_capability_key(&p.id),
            label: Some(p.name.clone()),
            kind: Kind::SkillPack {
                pack_id: p.id.clone(),
            },
        },
        ResourceRow::Package(p) => {
            let mut c = pioneer_protocol::package_capability(
                if *section == ResourceSection::Apps {
                    PackageKind::App
                } else {
                    PackageKind::Plugin
                },
                &p.id,
                p.revision,
            );
            c.label = Some(
                p.metadata
                    .display_name
                    .clone()
                    .unwrap_or_else(|| p.name.clone()),
            );
            c
        }
        ResourceRow::Mcp {
            name,
            scope,
            tool,
            label,
            ..
        } => match tool {
            None => Cap {
                id: pioneer_protocol::mcp_server_capability_key(*scope, name),
                label: Some(label.clone()),
                kind: Kind::McpServer {
                    name: name.clone(),
                    scope_kind: *scope,
                },
            },
            Some(t) => Cap {
                id: pioneer_protocol::mcp_tool_capability_key(*scope, name, t),
                label: Some(label.clone()),
                kind: Kind::McpTool {
                    server_name: name.clone(),
                    raw_tool_name: t.clone(),
                    scope_kind: *scope,
                },
            },
        },
    }
}
impl MessageProcessor {
    pub(crate) async fn check_resource_request(
        &self,
        workspace: &str,
        request: &pioneer_protocol::linked_tasks::ResourceRequest,
        remote: Option<(&Peer, &str)>,
    ) -> anyhow::Result<(
        Vec<pioneer_protocol::TurnCapability>,
        Vec<pioneer_protocol::UserMessageAttachment>,
    )> {
        use anyhow::ensure;
        use pioneer_protocol::TurnCapabilityKind as K;
        let mut seen = std::collections::HashSet::new();
        let mut snapshots: Vec<(ResourceSection, Vec<ResourceRow>)> = vec![];
        let mut verified = Vec::new();
        let mut pins = std::collections::BTreeMap::new();
        for selected in &request.selected {
            ensure!(
                seen.insert(&selected.id),
                CatalogRejection::InvalidSelection
            );
            let section = match &selected.kind {
                K::Skill { .. } | K::SkillPack { .. } => ResourceSection::Skills,
                K::App { .. } => ResourceSection::Apps,
                K::Plugin { .. } => ResourceSection::Plugins,
                K::McpServer { .. } => ResourceSection::McpServers,
                K::McpTool {
                    server_name,
                    scope_kind,
                    ..
                } => {
                    let key = pioneer_protocol::mcp_server_capability_key(*scope_kind, server_name);
                    ResourceSection::McpTools {
                        server_id: request
                            .installations
                            .get(&key)
                            .ok_or(CatalogRejection::InvalidSelection)?
                            .clone(),
                    }
                }
            };
            let rows = if let Some(i) = snapshots.iter().position(|(s, _)| s == &section) {
                &snapshots[i].1
            } else {
                let rows = match remote {
                    Some((peer, publication)) => self
                        .linked_resource_rows(peer, workspace, publication, section.clone())
                        .await
                        .map_err(CatalogRejection::from)?,
                    None => {
                        self.workspace_resource_rows(workspace, &section, None)
                            .await?
                    }
                };
                snapshots.push((section.clone(), rows));
                &snapshots.last().unwrap().1
            };
            let (row, choice) = rows
                .iter()
                .find_map(|r| {
                    let c = resource_choice(&section, r);
                    (c.id == selected.id && c.kind == selected.kind).then_some((r, c))
                })
                .ok_or(CatalogRejection::ResourceChanged)?;
            if let ResourceRow::Mcp {
                server_id,
                scope,
                name,
                ..
            } = row
            {
                pins.insert(
                    pioneer_protocol::mcp_server_capability_key(*scope, name),
                    server_id.clone(),
                );
            }
            verified.push(choice);
        }
        ensure!(
            pins == request.installations,
            CatalogRejection::InstallationChanged
        );
        let attachments = if remote.is_some() {
            let rows = || snapshots.iter().flat_map(|(_, rows)| rows.iter());
            let packs = rows()
                .filter_map(|r| {
                    if let ResourceRow::Pack(p) = r {
                        Some((p.id.clone(), p.name.clone()))
                    } else {
                        None
                    }
                })
                .collect();
            super::agent_runtime::user_message_attachments_from_capabilities_with_lookup(
                &verified,
                |id| {
                    rows().find_map(|r| match r {
                        ResourceRow::Skill(s) if &s.skill_id == id => {
                            Some((s.owner.as_deref(), s.slug.as_str(), s.source_kind.as_str()))
                        }
                        _ => None,
                    })
                },
                &packs,
            )?
        } else {
            Vec::new()
        };
        Ok((verified, attachments))
    }
    pub(crate) async fn prepare_resource_request(
        &self,
        workspace: &str,
        request: &pioneer_protocol::linked_tasks::ResourceRequest,
        launch: &mut pioneer_protocol::AgentLaunchSelection,
    ) -> anyhow::Result<super::turn_handlers::NormalizedTurnCapabilities> {
        let (verified, _) = self
            .check_resource_request(workspace, request, None)
            .await?;
        let normalized = self
            .normalize_selected_turn_capabilities(workspace, &verified)
            .await
            .map_err(|e| anyhow::anyhow!(e))?;
        self.validate_turn_skill_capabilities(workspace, &normalized.execution)
            .await
            .map_err(|e| anyhow::anyhow!(e))?;
        super::agent_action_tools::pin_immediate_task_capabilities(launch, &normalized.execution)?;
        if normalized.plugin_selection.is_some() {
            launch.execution.selected_capabilities = normalized.task_selection();
        }
        Ok(normalized)
    }
}

#[cfg(test)]
mod catalog_rejection_tests {
    use super::{CatalogRejection, Problem};
    use pioneer_protocol::RequestId;

    #[test]
    fn visible_offline_gateway_is_distinct_from_a_hidden_publication() {
        let reason = |problem| {
            CatalogRejection::from(problem)
                .response(RequestId::new("a".repeat(21)).unwrap())
                .error
                .message
        };
        assert_eq!(reason(Problem::Forbidden), "not_found");
        assert_eq!(reason(Problem::Revoked), reason(Problem::Forbidden));
        assert_eq!(reason(Problem::Unreachable), "linked_gateway_offline");
        assert_eq!(reason(Problem::Incompatible), "linked_gateway_incompatible");
    }
}
