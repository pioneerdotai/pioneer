//! Read-only discovery. A pairing authenticates a Gateway, not one of its
//! users. The owner publishes workspaces and the caller narrows visibility.
use super::{
    MessageProcessor,
    agent_action_tools::{CatalogReader, models_for_reader, workspace_identities},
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
            Query::Agents { publication } => (publication, None),
            Query::Models {
                publication,
                identity,
            } => (publication, Some(identity)),
        };
        let space = self.published_space(pairing, &publication).await?;
        let agents = workspace_identities(self, space.id())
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
                CatalogReader::Published(&space),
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
