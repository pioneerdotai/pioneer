//! Transfer only authored definitions. Rebind dependencies through the
//! ordinary atomic bundle compiler under the destination's permissions.
use super::*;
use anyhow::Context;

fn rewrite(node: &mut Value, pins: &bundle::Pins, keys: &BTreeMap<String, String>) -> Result<()> {
    let field = match node["type"].as_str() {
        Some("workflow") => "workflowId",
        Some("classifier") if node.get("classifierId").is_some() => "classifierId",
        Some("loop" | "foreach") => return rewrite(&mut node["step"], pins, keys),
        Some("conditional" | "parallel") => {
            for branch in node["steps"].as_array_mut().context("revision_corrupt")? {
                rewrite(branch, pins, keys)?;
            }
            return Ok(());
        }
        _ => return Ok(()),
    };
    let pin = pins
        .get(service::string(node, "id")?)
        .context("revision_corrupt")?;
    node[field] = json!(keys.get(&pin.slot()).context("revision_corrupt")?);
    node.as_object_mut()
        .context("revision_corrupt")?
        .remove("revision");
    Ok(())
}
fn portable(plan: &Plan, key: &str, keys: &BTreeMap<String, String>) -> Result<Value> {
    let mut doc = serde_json::to_value(&plan.doc)?;
    doc["id"] = json!(key);
    for node in doc["graph"].as_array_mut().context("revision_corrupt")? {
        rewrite(node, &plan.pins, keys)?;
    }
    Ok(doc)
}
impl WorkflowService {
    pub(super) async fn export_bundle(&self, scope: &Scope, id: &str, rev: i64) -> Result<Value> {
        let plan = service::definition(&self.store, scope, id, rev).await?;
        // Multiple calls can share a version, or pin different versions with
        // the same local key. Allocate once per slot before rewriting edges.
        let mut seen = BTreeSet::from([plan.doc.id.clone()]);
        let mut keys = BTreeMap::new();
        for (slot, dep) in &plan.children {
            let mut key = dep.doc.id.clone();
            let mut suffix = 1;
            while !seen.insert(key.clone()) {
                suffix += 1;
                key = format!("{}-{suffix}", dep.doc.id);
            }
            keys.insert(slot.clone(), key);
        }
        let children = plan
            .children
            .iter()
            .map(|(slot, dep)| portable(dep, &keys[slot], &keys))
            .collect::<Result<Vec<_>>>()?;
        Ok(json!({"root":portable(&plan,&plan.doc.id,&keys)?,"workflows":children}))
    }
}

pub(super) fn compare(left: &Value, right: &Value, a: &bundle::Pins, b: &bundle::Pins) -> Value {
    let mut paths = Vec::new();
    changed_paths(left, right, String::new(), &mut paths);
    let pins = a
        .keys()
        .chain(b.keys())
        .filter(|k| a.get(*k) != b.get(*k))
        .collect::<BTreeSet<_>>();
    json!({"changedPaths":paths,"changedDependencies":pins,"identical":paths.is_empty() && pins.is_empty()})
}

// RFC 6901 paths avoid copying code or user payloads to comparison output.
fn changed_paths(a: &Value, b: &Value, path: String, out: &mut Vec<String>) {
    match (a, b) {
        (Value::Object(l), Value::Object(r)) => {
            for key in l.keys().chain(r.keys()).collect::<BTreeSet<_>>() {
                let child = format!("{path}/{}", key.replace('~', "~0").replace('/', "~1"));
                match (l.get(key), r.get(key)) {
                    (Some(x), Some(y)) => changed_paths(x, y, child, out),
                    _ => out.push(child),
                }
            }
        }
        (Value::Array(l), Value::Array(r)) => {
            for i in 0..l.len().max(r.len()) {
                let child = format!("{path}/{i}");
                match (l.get(i), r.get(i)) {
                    (Some(x), Some(y)) => changed_paths(x, y, child, out),
                    _ => out.push(child),
                }
            }
        }
        _ if a != b => out.push(path),
        _ => {}
    }
}
