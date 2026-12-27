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
use pioneer_protocol::{
    AgentIdentityId, AgentIdentitySourceKind, AgentToolBackendKind, gateway_links::*,
};
use serde_json::{Value, json};
use std::sync::{Arc, Weak};

struct Source(Weak<MessageProcessor>);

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

    pub(super) async fn linked_resources(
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
            Err(_) => {
                self.send_error(
                    c.connection_id(),
                    crate::authorization::AuthorizationExternalError::NotFound.response(request.id),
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
                supported: p.status == Status::Online && p.composer && p.compatible && p.tasks,
            })
            .collect();
        let Some(id) = query.gateway_id else {
            return Ok(output);
        };
        let peer = peers
            .into_iter()
            .find(|p| {
                p.machine.id == id
                    && visible.contains(&p.pairing)
                    && p.status == Status::Online
                    && p.composer
                    && p.compatible
                    && p.tasks
            })
            .ok_or(Problem::Forbidden)?;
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
