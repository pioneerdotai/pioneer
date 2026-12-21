//! An immutable workflow, scoped to the connection that opened its timeline card.
use crate::{
    core::ClientCore,
    rpc::{RPC_REQUEST_TIMEOUT, send_json_rpc_request_typed},
};
use anyhow::{Context, Result, ensure};
use pioneer_protocol::{WorkflowGetParams, WorkflowGetResponse, constants::methods};
use serde_json::Value;
use std::collections::HashMap;

#[derive(Clone)]
pub struct WorkflowRead {
    params: WorkflowGetParams,
    ticket: (u64, Option<u64>),
    authorization: (u64, u64),
    workspace_generation: u64,
}

impl WorkflowRead {
    pub fn new(
        client: &ClientCore,
        workspace_id: String,
        thread_id: String,
        workflow_id: String,
        revision: i64,
    ) -> Self {
        Self {
            workspace_generation: client.workspace_operation_generation(&workspace_id),
            ticket: client.current_auth_ticket(),
            authorization: client.authorization_operation_epoch(),
            params: WorkflowGetParams {
                workspace_id,
                thread_id,
                workflow_id,
                revision,
            },
        }
    }

    pub fn current(&self, client: &ClientCore) -> bool {
        !client.is_stopped()
            && self.ticket == client.current_auth_ticket()
            && self.authorization == client.authorization_operation_epoch()
            && self.workspace_generation
                == client.workspace_operation_generation(&self.params.workspace_id)
    }

    /// Synchronous transport. Call from a background worker.
    pub fn load(&self, client: &ClientCore, revision: i64) -> Result<WorkflowGraph> {
        ensure!(
            self.current(client) && revision > 0,
            "inactive workflow request"
        );
        let sender = client.transport_runtime().ws_command_sender();
        let transport = sender.requests_for_connection(self.ticket.1.context("no connection")?);
        let params = WorkflowGetParams {
            revision,
            ..self.params.clone()
        };
        let response: WorkflowGetResponse = send_json_rpc_request_typed(
            &transport,
            methods::WORKFLOW_GET,
            &params,
            RPC_REQUEST_TIMEOUT,
        )?;
        ensure!(
            self.current(client)
                && response.workflow_id == params.workflow_id
                && response.revision == revision
                && response.head_revision >= revision,
            "stale workflow response"
        );
        WorkflowGraph::from_response(response)
    }
}

/// Indices are local to a revision. Synthetic boundaries never share an ID
/// namespace with user-defined steps, even when a step is named "input".
pub struct WorkflowGraph {
    pub head_revision: i64,
    pub nodes: Vec<WorkflowNode>,
    pub sequence: Vec<usize>,
    pub bindings: Vec<Binding>,
}

pub struct WorkflowNode {
    pub kind: String,
    pub title: String,
    pub fields: Value,
    pub parent: Option<usize>,
    pub children: Vec<usize>,
    pub mapping: Option<usize>,
    pub predicate: Option<Value>,
}

pub struct Binding {
    pub source: usize,
    pub target: usize,
    pub from: String,
    pub to: String,
}

fn path(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        _ => v.to_string(),
    }
}

impl WorkflowGraph {
    fn insert(
        &mut self,
        mut fields: Value,
        parent: Option<usize>,
        predicate: Option<Value>,
    ) -> Result<usize> {
        let kind = fields["type"]
            .as_str()
            .context("missing step type")?
            .to_owned();
        let title = fields["metadata"]["title"]
            .as_str()
            .or_else(|| fields["metadata"]["label"].as_str())
            .or_else(|| fields["description"].as_str())
            .or_else(|| fields["id"].as_str())
            .unwrap_or_default()
            .to_owned();
        let obj = fields.as_object_mut().context("invalid step")?;
        let mapping = obj.remove("inputMapping").filter(Value::is_object);
        let body = obj.remove("step");
        let steps = obj.remove("steps").unwrap_or_default();
        let predicates = obj.remove("predicates").unwrap_or_default();
        let id = self.nodes.len();
        self.nodes.push(WorkflowNode {
            kind,
            title,
            fields,
            parent,
            children: Vec::new(),
            mapping: None,
            predicate,
        });
        if let Some(mapping) = mapping {
            let child = self.insert(mapping, Some(id), None)?;
            self.nodes[id].mapping = Some(child);
        }
        for (index, child) in steps
            .as_array()
            .into_iter()
            .flatten()
            .cloned()
            .chain(body)
            .enumerate()
        {
            let next = self.insert(child, Some(id), predicates.get(index).cloned())?;
            self.nodes[id].children.push(next);
        }
        Ok(id)
    }

    fn from_response(mut response: WorkflowGetResponse) -> Result<Self> {
        let mut graph = Self {
            head_revision: response.head_revision,
            nodes: vec![],
            sequence: vec![],
            bindings: vec![],
        };
        let doc = response
            .definition
            .as_object_mut()
            .context("invalid definition")?;
        let steps = doc.remove("graph").context("missing graph")?;
        let output = doc.remove("outputSchema").context("missing output")?;
        doc.insert("type".into(), Value::from("start"));
        let start = graph.insert(response.definition, None, None)?;
        graph.sequence.push(start);
        for step in steps.as_array().context("invalid graph")? {
            let index = graph.insert(step.clone(), None, None)?;
            graph.sequence.push(index);
        }
        let end = graph.insert(
            serde_json::json!({"type":"end","outputSchema":output}),
            None,
            None,
        )?;
        graph.sequence.push(end);
        // Preserve the submitted schema when one exists. Inferred outputs are
        // especially useful for mappings, classifiers and joins.
        for node in graph.nodes.iter_mut().skip(1) {
            if let Some(id) = node.fields["id"].as_str() {
                let revision = response.pinned_revisions.remove(id);
                let effect = response.tool_effects.remove(id);
                if let Some(revision) = revision {
                    node.fields["revision"] = Value::from(revision);
                }
                if let Some(effect) = effect {
                    node.fields["toolEffect"] = Value::from(effect);
                }
            }
            if let Some(output) = node.fields["id"]
                .as_str()
                .and_then(|id| response.step_outputs.remove(id))
                && node.fields.get("outputSchema").is_none()
                && node.fields.get("resumeSchema").is_none()
            {
                node.fields["outputSchema"] = output;
            }
        }
        let ids = graph
            .nodes
            .iter()
            .enumerate()
            .skip(1)
            .filter_map(|(i, node)| Some((node.fields["id"].as_str()?, i)))
            .collect::<HashMap<_, _>>();
        for row in response.connections {
            let target = &row["target"];
            let to = if target["kind"] == "output" {
                end
            } else {
                *ids.get(target["stepId"].as_str().context("missing target")?)
                    .context("unknown target")?
            };
            for source in row["sources"].as_array().into_iter().flatten() {
                let from = match source["stepId"].as_str() {
                    Some(id) => *ids.get(id).context("unknown source")?,
                    None => start,
                };
                let mut field = path(&source["path"]);
                if let Some(namespace @ ("requestContext" | "systemContext" | "state")) =
                    source["via"].as_str()
                {
                    field = format!("{namespace}.{field}");
                }
                graph.bindings.push(Binding {
                    source: from,
                    target: to,
                    from: field,
                    to: path(&target["path"]),
                });
            }
        }
        Ok(graph)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn displays_resolved_details_only_on_the_matching_step() {
        let graph = WorkflowGraph::from_response(WorkflowGetResponse {
            workflow_id: "w".into(),
            revision: 1,
            head_revision: 1,
            definition: json!({"id":"w","inputSchema":true,"outputSchema":true,"graph":[
                {"id":"child","type":"workflow","workflowId":"w2"},
                {"id":"read","type":"tool","toolId":"orders.get"}
            ]}),
            connections: vec![],
            pinned_revisions: [("child".to_owned(), 2)].into(),
            tool_effects: [("read".to_owned(), "read".to_owned())].into(),
            step_outputs: Default::default(),
        })
        .unwrap();
        assert_eq!(graph.nodes[1].fields["revision"], 2);
        assert!(graph.nodes[1].fields.get("toolEffect").is_none());
        assert_eq!(graph.nodes[2].fields["toolEffect"], "read");
        assert!(graph.nodes[2].fields.get("revision").is_none());
    }

    #[test]
    fn keeps_mapping_before_its_owner_and_distinguishes_named_steps_from_boundaries() {
        let graph = WorkflowGraph::from_response(WorkflowGetResponse {
            workflow_id: "w".into(), revision: 1, head_revision: 2,
            definition: json!({"id":"input","inputSchema":true,"outputSchema":true,"graph":[
                {"id":"choose","type":"conditional","predicates":[{"eq":[1,1]}],"steps":[
                    {"id":"input","type":"agent","inputMapping":{"id":"m","type":"mapping"}}
                ]}
            ]}),
            connections: vec![json!({"target":{"kind":"output","path":"result"},"sources":[{"stepId":"input","path":"answer"}]})],
            pinned_revisions: Default::default(),
            tool_effects: Default::default(),
            step_outputs: [("input".to_owned(),json!({"type":"string"}))].into(),
        }).unwrap();
        assert_eq!(graph.sequence, [0, 1, 4]);
        assert_eq!(graph.nodes[1].children, [2]);
        assert_eq!(graph.nodes[2].mapping, Some(3));
        assert_eq!(graph.nodes[2].fields["outputSchema"]["type"], "string");
        assert!(graph.nodes[2].predicate.is_some());
        assert_eq!((graph.bindings[0].source, graph.bindings[0].target), (2, 4));
    }
}
