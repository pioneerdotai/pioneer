//! Text for compact node summaries. Keep structured values intact in the inspector.
use super::nodes::kind;
use pioneer_client::workflows::{WorkflowGraph, WorkflowNode};
use serde_json::Value;

pub(super) fn scalar(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Bool(_) | Value::Number(_) => v.to_string(),
        _ => String::new(),
    }
}

pub(super) fn path(v: &Value) -> String {
    match v.as_array() {
        Some(parts) => parts.iter().map(scalar).collect::<Vec<_>>().join("."),
        None => scalar(v),
    }
}

pub(super) fn source(v: &Value) -> String {
    if !v.is_object() {
        return path(v);
    }
    if let Some(reference) = context_path(v) {
        return reference;
    }
    for key in ["template", "value"] {
        if let Some(item) = v.get(key) {
            return if item.is_object() || item.is_array() {
                shape(item)
            } else {
                scalar(item)
            };
        }
    }
    let step = path(&v["step"]);
    let key = path(&v["path"]);
    match (step.is_empty(), key.is_empty()) {
        (false, false) => format!("{step}.{key}"),
        (false, true) => step,
        (true, false) => key,
        _ if v["initData"] == true => t!("workflow.start").to_string(),
        _ => t!("workflow.inputs").to_string(),
    }
}

fn context_path(v: &Value) -> Option<String> {
    ["state", "requestContext", "systemContext"]
        .into_iter()
        .find_map(|root| {
            let key = path(v.get(format!("{root}Path"))?);
            Some(if key.is_empty() {
                root.to_owned()
            } else {
                format!("{root}.{key}")
            })
        })
}

fn operand(v: &Value) -> String {
    if let Some(literal) = v.get("literal") {
        return literal.to_string();
    }
    if let Some(reference) = context_path(v) {
        return reference;
    }
    let p = path(&v["path"]);
    let p = p.trim();
    let p = p
        .strip_prefix("${")
        .and_then(|s| s.strip_suffix('}'))
        .unwrap_or(p)
        .trim();
    p.strip_prefix("inputData.")
        .or_else(|| p.strip_prefix("initData."))
        .unwrap_or(p)
        .to_owned()
}

pub(super) fn predicate(v: &Value) -> String {
    let op = v["op"].as_str().unwrap_or_default();
    let symbol = match op {
        "eq" => "=",
        "ne" => "≠",
        "gt" => ">",
        "gte" => "≥",
        "lt" => "<",
        "lte" => "≤",
        "truthy" => return operand(&v["value"]),
        "falsy" => return format!("¬ {}", operand(&v["value"])),
        "exists" => return operand(v),
        "notExists" => return format!("¬ {}", operand(v)),
        "not" => return format!("¬ ({})", predicate(&v["arg"])),
        "in" | "notIn" => {
            return format!(
                "{} {} [{}]",
                operand(&v["value"]),
                if op == "in" { "∈" } else { "∉" },
                v["set"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(Value::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        "or" | "and" => {
            return v["args"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|child| {
                    let text = predicate(child);
                    if matches!(child["op"].as_str(), Some("and" | "or")) {
                        format!("({text})")
                    } else {
                        text
                    }
                })
                .collect::<Vec<_>>()
                .join(if op == "or" { " ∨ " } else { " ∧ " });
        }
        _ => return t!("workflow.condition").to_string(),
    };
    format!("{} {symbol} {}", operand(&v["left"]), operand(&v["right"]))
}

pub(super) fn branch(v: &Value) -> String {
    if v["op"] == "eq"
        && let Some(literal) = v["right"].get("literal")
    {
        let label = scalar(literal);
        if !label.is_empty() {
            return label;
        }
    }
    predicate(v)
}

pub(super) fn shape(v: &Value) -> String {
    if let Some(title) = v["title"].as_str() {
        return title.to_owned();
    }
    if v.get("enum").is_some() {
        return t!("workflow.choice").to_string();
    }
    match v["type"].as_str() {
        Some("string") => t!("workflow.text").to_string(),
        Some("integer" | "number") => t!("workflow.number").to_string(),
        Some("boolean") => t!("workflow.boolean").to_string(),
        Some("array") => t!("workflow.list").to_string(),
        Some("object") => t!("workflow.object").to_string(),
        _ if v.is_array() => t!("workflow.list").to_string(),
        _ if v["type"].is_array() => path(&v["type"]).replace('.', " / "),
        _ => t!("workflow.data").to_string(),
    }
}

pub(super) fn shape_icon(v: &Value) -> &'static str {
    match v["type"].as_str() {
        Some("number" | "integer") => "hash",
        Some("array" | "object") => "layers-2",
        _ => "text-align-start",
    }
}

enum Count {
    Fields,
    Branches,
}

fn counted(what: Count, count: usize) -> String {
    let ending = if &*rust_i18n::locale() == "ru" && !(11..=14).contains(&(count % 100)) {
        count % 10
    } else if count == 1 {
        1
    } else {
        0
    };
    match (what, ending) {
        (Count::Fields, 1) => t!("workflow.fields_one", count = count),
        (Count::Fields, 2..=4) => t!("workflow.fields_few", count = count),
        (Count::Fields, _) => t!("workflow.fields_many", count = count),
        (Count::Branches, 1) => t!("workflow.branches_one", count = count),
        (Count::Branches, 2..=4) => t!("workflow.branches_few", count = count),
        (Count::Branches, _) => t!("workflow.branches_many", count = count),
    }
    .to_string()
}

pub(super) fn boundary(node: &WorkflowNode) -> (String, String) {
    let start = node.kind == "start";
    let schema = &node.fields[if start { "inputSchema" } else { "outputSchema" }];
    let title = schema["title"]
        .as_str()
        .or_else(|| (!node.title.is_empty()).then_some(node.title.as_str()))
        .map(str::to_owned)
        .unwrap_or_else(|| kind(node).1);
    let summary = match schema["properties"].as_object() {
        Some(props) if !start && props.len() == 1 => shape(props.values().next().unwrap()),
        Some(props) => counted(Count::Fields, props.len()),
        None if schema.get("title").is_some() => String::new(),
        None => shape(schema),
    };
    (title, summary)
}

pub(super) fn classes(f: &Value) -> Vec<String> {
    let Some(questions) = f["questions"].as_object() else {
        return vec![];
    };
    if questions.len() == 1
        && let Some(choices) = questions
            .values()
            .next()
            .and_then(|q| q["criteria"].as_object())
    {
        return choices.keys().cloned().collect();
    }
    questions.keys().cloned().collect()
}

pub(super) fn duration(v: &Value) -> String {
    let Some(ms) = v.as_u64() else {
        return source(v);
    };
    if ms > 0 && ms % 3_600_000 == 0 {
        t!("workflow.hours", count = ms / 3_600_000).to_string()
    } else if ms > 0 && ms % 60_000 == 0 {
        t!("workflow.minutes", count = ms / 60_000).to_string()
    } else if ms % 1000 == 0 {
        t!("workflow.seconds", count = ms / 1000).to_string()
    } else {
        t!("workflow.milliseconds", count = ms).to_string()
    }
}

pub(super) fn date(v: &Value) -> (String, String) {
    if let Some(dt) = v
        .as_str()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
    {
        let fmt = if dt.timestamp() % 60 == 0 {
            "%H:%M · %d.%m.%Y"
        } else {
            "%H:%M:%S · %d.%m.%Y"
        };
        (
            dt.format(fmt).to_string(),
            format!("UTC{}", dt.format("%:z")),
        )
    } else {
        (source(v), String::new())
    }
}

pub(super) fn access(f: &Value) -> String {
    match f["toolEffect"].as_str() {
        Some("read") => t!("workflow.read").to_string(),
        Some("write" | "filesystem_write") => t!("workflow.write").to_string(),
        _ if f["approval"].is_object() => t!("workflow.approval").to_string(),
        _ => String::new(),
    }
}

pub(super) fn agent_role(f: &Value) -> String {
    f["metadata"]["role"]
        .as_str()
        .or_else(|| f["launch"]["identity"]["role_label"].as_str())
        .or_else(|| f["launch"]["identity"]["display_name_hint"].as_str())
        .or_else(|| f["agentId"].as_str())
        .unwrap_or_default()
        .to_owned()
}

pub(super) fn agent_tools(f: &Value) -> String {
    let v = &f["metadata"]["tools"];
    v.as_array()
        .map(|a| {
            a.iter()
                .map(|t| {
                    t["title"]
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| scalar(t))
                })
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_else(|| scalar(v))
}

pub(super) fn result_kind(f: &Value) -> String {
    let schema = &f["outputSchema"];
    if let Some(fields) = schema["properties"].as_object()
        && fields.len() == 1
        && let Some(text) = fields.get("text")
    {
        return shape(text);
    }
    if schema.is_null() {
        t!("workflow.text").to_string()
    } else {
        shape(schema)
    }
}

pub(super) fn group_info(id: usize, doc: &WorkflowGraph) -> (String, String) {
    let node = &doc.nodes[id];
    let f = &node.fields;
    let count = node.children.len();
    match node.kind.as_str() {
        "conditional" => {
            let by = node
                .children
                .first()
                .and_then(|i| doc.nodes[*i].predicate.as_ref())
                .filter(|p| {
                    node.children.iter().all(|&child| {
                        doc.nodes[child]
                            .predicate
                            .as_ref()
                            .is_some_and(|q| q["left"] == p["left"])
                    })
                })
                .map(|p| operand(&p["left"]))
                .unwrap_or_default();
            (
                by.trim_start_matches("inputData.").to_owned(),
                counted(Count::Branches, count),
            )
        }
        "parallel" => (
            t!("workflow.join").to_string(),
            counted(Count::Branches, count),
        ),
        "foreach" => {
            let concurrency = if f["opts"]["concurrency"].is_null() {
                "1".into()
            } else {
                source(&f["opts"]["concurrency"])
            };
            let input = doc
                .bindings
                .iter()
                .find(|b| {
                    node.children.contains(&b.target)
                        && !node.children.contains(&b.source)
                        && b.source != id
                })
                .map(|b| {
                    if b.from.is_empty() {
                        let source_node = &doc.nodes[b.source];
                        if source_node.kind == "mapping" && !source_node.fields["source"].is_null()
                        {
                            source(&source_node.fields["source"])
                        } else if source_node.kind == "start" {
                            boundary(source_node).0
                        } else {
                            source_node.title.clone()
                        }
                    } else {
                        b.from.clone()
                    }
                })
                .unwrap_or_default();
            (
                input,
                t!("workflow.concurrency", count = concurrency).to_string(),
            )
        }
        _ => (
            predicate(&f["predicate"]),
            if f["loopType"] == "dowhile" {
                t!("workflow.while").to_string()
            } else {
                t!("workflow.until_true").to_string()
            },
        ),
    }
}

pub(super) fn state_action(node: &WorkflowNode, doc: &WorkflowGraph) -> String {
    match node.fields["action"].as_str() {
        Some("increment") => {
            let amount = node
                .mapping
                .map(|id| &doc.nodes[id].fields["source"]["value"]);
            match amount {
                Some(Value::Number(n)) if n.as_f64().is_some_and(|x| x < 0.) => n.to_string(),
                Some(Value::Number(n)) => format!("+{n}"),
                _ => "+".into(),
            }
        }
        Some("append") => t!("workflow.append").to_string(),
        Some("merge") => t!("workflow.merge").to_string(),
        _ => t!("workflow.set").to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn branch_labels_keep_empty_values_and_group_nested_expressions() {
        let empty = json!({"op":"eq","left":{"path":"initData.message"},"right":{"literal":""}});
        let topic =
            json!({"op":"eq","left":{"path":"inputData.topic"},"right":{"literal":"Delivery"}});
        assert_eq!(branch(&topic), "Delivery");
        assert_eq!(branch(&empty), r#"message = """#);
        let all = json!({"op":"and","args":[{"op":"or","args":[empty,topic]},{"op":"truthy","value":{"statePath":"valid"}}]});
        assert_eq!(
            predicate(&all),
            r#"(message = "" ∨ topic = "Delivery") ∧ state.valid"#
        );
    }
}
