//! Live parts are a bounded, best-effort side channel. They never advance a
//! checkpoint, enter a card or alter execution. Durable replay uses the journal.
use super::*;
use anyhow::Context;
use std::{collections::VecDeque, sync::Mutex};
use tokio::sync::watch;

const RUNS: usize = 64;
const PARTS: usize = 128;
const BYTES: usize = 4096;

struct Channel {
    root: String,
    epoch: uuid::Uuid,
    sequence: u64,
    parts: VecDeque<Part>,
    changed: watch::Sender<()>,
}
struct Part {
    sequence: u64,
    task: Option<(String, String)>,
    data: Value,
}
struct Route {
    thread: String,
    turn: String,
    task: String,
    occurrence: String,
    frame: String,
    step: String,
}
#[derive(Default)]
struct Buffer {
    routes: VecDeque<Route>,
    channels: VecDeque<Channel>,
}
#[derive(Default)]
pub struct LiveStream(Mutex<Buffer>);
impl Buffer {
    fn channel(&mut self, root: &str) -> &mut Channel {
        if let Some(i) = self.channels.iter().position(|c| c.root == root) {
            let entry = self.channels.remove(i).unwrap();
            self.channels.push_back(entry);
        } else {
            if self.channels.len() >= RUNS {
                self.channels.pop_front();
            }
            self.channels.push_back(Channel {
                root: root.into(),
                epoch: uuid::Uuid::new_v4(),
                sequence: 0,
                parts: Default::default(),
                changed: watch::channel(()).0,
            });
        }
        self.channels.back_mut().unwrap()
    }
    fn push(
        &mut self,
        frame: &str,
        step: &str,
        task: Option<(String, String)>,
        kind: &str,
        data: Value,
    ) {
        let root = frame.split_once(':').map_or(frame, |(root, _)| root);
        let c = self.channel(root);
        c.sequence += 1;
        if c.parts.len() >= PARTS {
            c.parts.pop_front();
        }
        c.parts.push_back(Part{sequence:c.sequence,task,data:json!({"kind":kind,"runId":frame,"stepPath":step,"data":data,"at":execution::now_ms()})});
        c.changed.send_replace(());
    }
}
impl LiveStream {
    pub(super) fn forget(&self, id: &str) {
        let mut store = self.0.lock().unwrap();
        store.channels.retain(|c| c.root != id);
        store
            .routes
            .retain(|r| r.frame.split(':').next() != Some(id));
    }

    // A label is only a routing hint. Delivery additionally requires the
    // persisted Task and occurrence to match the authorized run snapshot.
    pub async fn register(
        &self,
        store: &pioneer_crud::CrudStore,
        root: &str,
        task: &pioneer_protocol::Task,
        turn: &pioneer_protocol::TaskRunTurn,
    ) -> Result<()> {
        let Some(nonce) = task
            .metadata
            .as_ref()
            .and_then(|m| m.labels.first())
            .and_then(|v| v.strip_prefix("pioneer.workflow."))
            .filter(|n| n.len() == 32 && n.bytes().all(|c| c.is_ascii_hexdigit()))
        else {
            return Ok(());
        };
        let Some(owner) = task.owner_id.clone() else {
            return Ok(());
        };
        let scope = Scope {
            workspace: task.workspace_id.clone(),
            root: root.to_owned(),
            owner,
        };
        let marker = service::load(store, &scope, &format!("dispatch_{nonce}"), "dispatch").await?;
        let link: Value = serde_json::from_str(&marker.body)?;
        let frame = link["child"]
            .as_str()
            .or_else(|| link["run"].as_str())
            .context("invalid dispatch")?;
        let step = service::string(&link, "step")?;
        let mut guard = self.0.lock().unwrap();
        if guard.routes.len() >= 512 {
            guard.routes.pop_front();
        }
        guard.routes.push_back(Route {
            thread: turn.thread_id.clone(),
            turn: turn.turn_id.clone(),
            task: task.id.clone(),
            occurrence: turn.run_id.clone(),
            frame: frame.into(),
            step: step.into(),
        });
        Ok(())
    }
    /// Only the lifecycle envelope is safe for the live channel. Arguments,
    /// outputs and provider storage stay behind the tool result policy.
    pub fn tool_event(
        &self,
        thread: &str,
        turn: &str,
        item: &str,
        tool: &str,
        status: pioneer_protocol::ToolCallStatus,
    ) {
        if item.len().saturating_add(tool.len()) > BYTES {
            return;
        }
        let mut buffers = self.0.lock().unwrap();
        let Some(route) = buffers
            .routes
            .iter()
            .rev()
            .find(|r| r.thread == thread && r.turn == turn)
        else {
            return;
        };
        let frame = route.frame.clone();
        let step = route.step.clone();
        let task = (route.task.clone(), route.occurrence.clone());
        let data = json!({"itemId":item,"toolName":tool,"status":status});
        if data.to_string().len() <= BYTES {
            buffers.push(&frame, &step, Some(task), "toolCall", data);
        }
    }
    pub fn delta(&self, thread: &str, turn: &str, item: &str, tool: bool, text: &str) {
        if text.is_empty() {
            return;
        }
        let mut b = self.0.lock().unwrap();
        let Some(route) = b
            .routes
            .iter()
            .rev()
            .find(|r| r.thread == thread && r.turn == turn)
        else {
            return;
        };
        let (frame, step, task) = (
            route.frame.clone(),
            route.step.clone(),
            (route.task.clone(), route.occurrence.clone()),
        );
        // Earlier chunks of an oversized single delta would immediately
        // fall out of the ring. Advance the cursor so a reader detects loss.
        let mut rest = text;
        if rest.len() > PARTS * BYTES {
            let root = frame.split(':').next().unwrap_or(&frame);
            b.channel(root).sequence += 1;
            rest = &rest[rest.ceil_char_boundary(rest.len() - PARTS * BYTES)..];
        }
        while !rest.is_empty() {
            let (chunk, tail) = rest.split_at(rest.floor_char_boundary(BYTES));
            b.push(
                &frame,
                &step,
                Some(task.clone()),
                if tool { "toolProgress" } else { "agentText" },
                json!({"itemId":item,"delta":chunk}),
            );
            rest = tail;
        }
    }
    pub fn emit(&self, frame: &str, step: &str, iteration: u64, attempt: u64, value: Value) {
        if value.to_string().len() <= BYTES {
            self.0.lock().unwrap().push(
                frame,
                step,
                None,
                "custom",
                json!({"iteration":iteration,"attempt":attempt,"value":value}),
            );
        }
    }
    pub(super) fn page(
        &self,
        root: &str,
        tree: &Run,
        args: &Value,
        view: &mut Value,
    ) -> Result<watch::Receiver<()>> {
        let cursor = args["streamCursor"]
            .as_str()
            .map(|v| -> Result<_> {
                let (epoch, n) = v.split_once(':').context("invalid_cursor")?;
                Ok((
                    uuid::Uuid::parse_str(epoch).context("invalid_cursor")?,
                    n.parse::<u64>().context("invalid_cursor")?,
                ))
            })
            .transpose()?;
        let mut authorized = BTreeSet::new();
        for run in tree.all_runs() {
            for (_, binding) in run.local_tasks() {
                if let Some(id) = binding.run {
                    authorized.insert((binding.task, id));
                }
            }
        }
        let mut guard = self.0.lock().unwrap();
        let c = guard.channel(root);
        let first = c.sequence - c.parts.len() as u64;
        let (epoch, after) = cursor.unwrap_or((c.epoch, 0));
        let reset = epoch != c.epoch || after < first || after > c.sequence;
        let mut position = if reset { first } else { after };
        let limit = journal::page_size(args);
        let mut parts = vec![];
        for part in &c.parts {
            if part.sequence <= position {
                continue;
            }
            // The agent may emit before Task admission is committed.
            if let Some(task) = &part.task
                && !authorized.contains(task)
            {
                if tree.status.terminal() {
                    position = part.sequence;
                    continue;
                }
                break;
            }
            // Task text, custom output and tool progress can contain either side
            // of a workflow conversation. Advance past them even on reconnect.
            if tree.message_workflow && part.data["kind"] != "toolCall" {
                position = part.sequence;
                continue;
            }
            parts.push(part.data.clone());
            position = part.sequence;
            if parts.len() == limit {
                break;
            }
        }
        view["streamCursor"] = json!(format!("{}:{position}", c.epoch));
        view["streamResetRequired"] = json!(reset);
        view["parts"] = Value::Array(parts);
        view["moreParts"] = json!(
            position < c.sequence && view["parts"].as_array().is_some_and(|v| v.len() == limit)
        );
        Ok(c.changed.subscribe())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_routes_are_exact_and_unicode_deltas_reassemble() {
        let live = LiveStream::default();
        live.0.lock().unwrap().routes.push_back(Route {
            thread: "child".into(),
            turn: "turn".into(),
            task: "task".into(),
            occurrence: "execution".into(),
            frame: "root:child".into(),
            step: "agent".into(),
        });
        live.delta("other", "turn", "item", false, "unrelated");
        live.delta("child", "other", "item", false, "unrelated");
        let text = "月".repeat(1600);
        live.delta("child", "turn", "item", false, &text);
        live.delta("child", "turn", "tool", true, "progress");
        live.tool_event(
            "other",
            "turn",
            "call",
            "read",
            pioneer_protocol::ToolCallStatus::Failed,
        );
        live.tool_event(
            "child",
            "turn",
            "call",
            "read",
            pioneer_protocol::ToolCallStatus::Completed,
        );
        {
            let guard = live.0.lock().unwrap();
            let c = guard.channels.front().unwrap();
            assert_eq!(c.root, "root");
            assert_eq!(c.parts.len(), 4);
            assert_eq!(c.parts[3].data["kind"], "toolCall");
            assert_eq!(
                c.parts[3].data["data"],
                json!({"itemId":"call","toolName":"read","status":"completed"})
            );
            assert_eq!(c.parts[2].data["kind"], "toolProgress");
            let rebuilt = c
                .parts
                .iter()
                .take(2)
                .map(|p| p.data["data"]["delta"].as_str().unwrap())
                .collect::<String>();
            assert_eq!(rebuilt, text);
        }
        live.forget("root");
        assert!(live.0.lock().unwrap().channels.is_empty());
    }
}
