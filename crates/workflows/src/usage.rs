//! Collect only locally executed attempts. Dependency bindings authorize
//! reads but belong to another frame or another run and must not be billed twice.
use super::*;
use anyhow::ensure;

#[derive(Default)]
pub struct UsageScope {
    pub runs: BTreeSet<String>,
    pub turns: BTreeMap<String, BTreeMap<String, (String, String)>>,
    pub has_decisions: bool,
}

impl Run {
    pub(super) fn local_tasks(&self) -> Vec<(String, Binding)> {
        let mut out = Vec::new();
        let ids = self
            .bindings
            .keys()
            .chain(self.repetitions.keys())
            .collect::<BTreeSet<_>>();
        for id in ids {
            if self.inherited(id) {
                continue;
            }
            for b in self.local_bindings(id) {
                out.push((id.clone(), b.clone()));
            }
        }
        out
    }
}

impl WorkflowService {
    pub(super) async fn authorize_tree(&self, tree: &Run) -> Result<()> {
        self.authorize_result(tree, None).await?;
        for frame in tree.batch.frames.values() {
            self.authorize_result(frame, None).await?;
        }
        Ok(())
    }
    pub(super) async fn usage(
        &self,
        scope: &Scope,
        tree: &Run,
        root: &str,
        requested: &str,
    ) -> Result<Value> {
        self.authorize_tree(tree).await?;
        let mut query = UsageScope::default();
        query.runs.insert(requested.to_owned());
        // Frame order is not necessarily topological.
        loop {
            let n = query.runs.len();
            for (id, child) in &tree.batch.frames {
                if child.batch.address.as_ref().is_some_and(|a| {
                    a.inherited_from.is_none() && query.runs.contains(&a.parent_run_id)
                }) {
                    query.runs.insert(id.clone());
                }
            }
            if query.runs.len() == n {
                break;
            }
        }
        let mut tasks = BTreeMap::new();
        for id in &query.runs {
            let frame = if id == root {
                tree
            } else {
                &tree.batch.frames[id]
            };
            query.has_decisions |= !frame.data.profiles.is_empty();
            for (step, binding) in frame.local_tasks() {
                if let Some(run) = binding.run {
                    let path = frame
                        .data
                        .attempts
                        .get(&step)
                        .and_then(|a| a["step"]["path"].as_str())
                        .unwrap_or(&step);
                    tasks.insert((binding.task, run), (id.clone(), path.to_owned()));
                }
            }
        }
        for ((task, run), coordinate) in tasks {
            for turn in self.store.list_task_run_turns(&run).await? {
                ensure!(turn.task_id == task && turn.run_id == run, "access_denied");
                query
                    .turns
                    .entry(turn.thread_id)
                    .or_default()
                    .insert(turn.turn_id, coordinate.clone());
            }
        }
        self.host.workflow_usage(scope, query).await
    }
}
