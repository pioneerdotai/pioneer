//! The graph owns routing. Labels use the same world coordinates as the
//! nodes, but stay plain, non-interactive text in the read-only viewer.
use super::{details::*, *};
use gpui_flow::edges::{PlacedEdgeLabel, layout_edge_labels};
use std::collections::BTreeMap;

fn labels(
    graph: &WorkflowGraph,
    from: usize,
    to: usize,
    source: &str,
    target: &str,
) -> Vec<String> {
    let a = &graph.nodes[from];
    let b = &graph.nodes[to];
    if b.is_message() && matches!(target, "messagePath" | "notifyPath") {
        return vec![message_source(a, source, target == "notifyPath")];
    }
    if a.is_message() {
        let mut fields = Vec::new();
        if source.is_empty() || matches!(source, "kind" | "action" | "text" | "attachments") {
            fields.push(t!("workflow.answer").to_string());
        }
        if source.starts_with("reviewedMessage")
            || source.is_empty()
                && matches!(
                    a.fields["updatePolicy"].as_str(),
                    Some("append" | "replace")
                )
        {
            fields.push(t!("workflow.reviewed").to_string());
        }
        return fields;
    }
    if a.kind == "readMessage" {
        if source.is_empty() || source == "markdown" {
            return vec![t!("workflow.current_report").to_string()];
        }
        if let Some((_, name)) = feedback_field(a, source) {
            return vec![name];
        }
    }
    if b.kind == "end" {
        let output = &b.fields["outputSchema"];
        if let Some(title) = output["title"]
            .as_str()
            .or_else(|| output["properties"][target]["title"].as_str())
        {
            return vec![title.to_owned()];
        }
        // The default agent output is a single text field. Prefer a description
        // of the result to the raw property name on the last connector.
        if a.kind == "agent"
            && matches!(source, "" | "text")
            && a.fields["outputSchema"]["properties"]
                .as_object()
                .is_some_and(|p| p.len() == 1 && p.contains_key("text"))
        {
            return vec![
                a.fields["outputSchema"]["properties"]["text"]["title"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| t!("workflow.final_result").to_string()),
            ];
        }
    }
    let schema = &a.fields[if a.kind == "start" {
        "inputSchema"
    } else {
        "outputSchema"
    }];
    if source.is_empty()
        && let Some(fields) = schema["properties"].as_object()
    {
        return fields
            .iter()
            .map(|(key, def)| def["title"].as_str().unwrap_or(key).to_owned())
            .collect();
    }
    let key = if source.is_empty() { target } else { source };
    vec![
        schema["properties"][key]["title"]
            .as_str()
            .unwrap_or(key)
            .to_owned(),
    ]
}

fn short_label(values: &[String]) -> String {
    let mut label = values
        .iter()
        .take(2)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(" · ");
    if values.len() > 2 {
        label.push_str(&format!(" +{}", values.len() - 2));
    }
    if label.chars().count() > 40 {
        label = label.chars().take(39).chain(['…']).collect();
    }
    label.replace(['\r', '\n'], " ")
}

pub(super) fn project(
    graph: &WorkflowGraph,
    state: &mut FlowState,
    data: bool,
) -> Vec<PlacedEdgeLabel> {
    let mut names = BTreeMap::<(usize, usize), Vec<String>>::new();
    if data {
        for b in &graph.bindings {
            let group = names.entry((b.source, b.target)).or_default();
            for label in labels(graph, b.source, b.target, &b.from, &b.to) {
                if !label.is_empty() && !group.contains(&label) {
                    group.push(label);
                }
            }
        }
    }
    let mut any = false;
    for edge in &mut state.edges {
        let (Ok(from), Ok(to)) = (edge.source.parse::<usize>(), edge.target.parse::<usize>())
        else {
            continue;
        };
        if data {
            if let Some(fields) = names.get(&(from, to)).filter(|v| !v.is_empty()) {
                edge.label = Some(short_label(fields).into());
            }
        } else if graph.nodes[from].is_message() {
            edge.label = Some(t!("workflow.after_answer").to_string().into());
        }
        any |= edge.label.is_some();
    }
    if !any {
        return vec![];
    }
    // Resolve all connectors in one pass. Suppress the library's draggable
    // pill renderer and keep the label on a free side of the connector.
    let placed = layout_edge_labels(state);
    for edge in &mut state.edges {
        edge.label = None;
    }
    let mut result = Vec::<PlacedEdgeLabel>::new();
    for mut item in placed {
        let (w, h) = item.size;
        let y = item.center.y;
        let offset = w / 2. + 10.;
        for x in [item.center.x + offset, item.center.x - offset] {
            let blocked = state
                .nodes
                .iter()
                .filter(|n| !n.id.starts_with("frame-"))
                .any(|n| {
                    let (nw, nh) = n.dimensions();
                    x + w / 2. > n.position.x
                        && x - w / 2. < n.position.x + nw
                        && y + h / 2. > n.position.y
                        && y - h / 2. < n.position.y + nh
                })
                || result.iter().any(|other| {
                    (other.center.y - y).abs() < h
                        && (other.center.x - x).abs() < (w + other.size.0) / 2.
                });
            if !blocked {
                item.center.x = x;
                result.push(item);
                break;
            }
        }
    }
    result
}

impl Viewer {
    pub(super) fn edge_captions(&self, cx: &App) -> Vec<Div> {
        let viewport = &self.state.read(cx).viewport;
        let scale = viewport.zoom;
        if scale < 0.45 {
            return Vec::new();
        }
        let color = nodes::accent((0x404040, 0xd4d4d4), cx);
        self.captions
            .iter()
            .map(|item| {
                let (x, y) = viewport.flow_to_screen(item.center);
                div()
                    .absolute()
                    .left(px(x - item.size.0 * scale / 2.))
                    .top(px(y - 10. * scale))
                    .bg(cx.theme().background)
                    .text_size(px(12. * scale))
                    .line_height(px(20. * scale))
                    .text_color(color)
                    .font_weight(FontWeight::MEDIUM)
                    .px(px(4. * scale))
                    .max_w(px(item.size.0 * scale))
                    .truncate()
                    .child(item.text.clone())
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{labels, project};
    use crate::workflow_viewer::layout;
    use pioneer_client::workflows::{Binding, WorkflowGraph, WorkflowNode};
    use serde_json::json;
    use std::collections::HashSet;

    #[test]
    fn message_links_group_fields_and_keep_the_same_node_positions() {
        let mut graph = WorkflowGraph {
            head_revision: 1,
            schedules: vec![],
            sequence: (0..5).collect(),
            nodes: ["start", "agent", "input", "agent", "end"]
                .into_iter()
                .map(|kind| WorkflowNode {
                    kind: kind.into(),
                    title: kind.into(),
                    fields: json!({}),
                    mapping: None,
                    predicate: None,
                    parent: None,
                    children: vec![],
                })
                .collect(),
            bindings: vec![
                Binding {
                    source: 1,
                    target: 2,
                    from: "/report".into(),
                    to: "messagePath".into(),
                },
                Binding {
                    source: 1,
                    target: 2,
                    from: "/urgent".into(),
                    to: "notifyPath".into(),
                },
                Binding {
                    source: 2,
                    target: 3,
                    from: String::new(),
                    to: String::new(),
                },
            ],
        };
        graph.nodes[2].fields = json!({"control":"message","updatePolicy":"replace"});
        let mut order = layout::project(&graph, &HashSet::new(), false, None, false);
        let mut data = layout::project(&graph, &HashSet::new(), true, None, true);
        let order_labels = project(&graph, &mut order, false);
        let data_labels = project(&graph, &mut data, true);
        assert_eq!(order_labels.len(), 1);
        assert_eq!(data_labels.len(), 2);
        assert_eq!(
            data_labels[0].text.as_ref(),
            format!("{} · {}", t!("workflow.report"), t!("workflow.urgency"))
        );
        assert_eq!(
            data_labels[1].text.as_ref(),
            format!("{} · {}", t!("workflow.answer"), t!("workflow.reviewed"))
        );
        assert!(data.edges.iter().all(|edge| edge.label.is_none()));
        for (a, b) in data.nodes.iter().zip(&order.nodes) {
            assert_eq!(a.position, b.position);
        }
        graph.nodes[2].fields["updatePolicy"] = json!("locked");
        assert_eq!(
            labels(&graph, 2, 3, "", ""),
            vec![t!("workflow.answer").to_string()]
        );
    }
}
