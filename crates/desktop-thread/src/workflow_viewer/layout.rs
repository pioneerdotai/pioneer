//! Order is structural. Data edges can skip steps, cross branches, or feed back.
//! Switching layers must never move a node or change the execution order.
use gpui_flow::{
    EdgeType, FlowEdge, FlowNode, FlowPoint, FlowState, HandleDef, HandlePosition, MarkerType,
};
use pioneer_client::workflows::WorkflowGraph;
use std::collections::{BTreeSet, HashSet};

const WIDTH: f32 = 312.;
pub(super) const GAP: f32 = 48.;
const COLUMN: f32 = 40.;
// Group edges originate at the fork, above the branch labels. The
// heading is drawn to the left of the fork, outside the connector path.
const FORK_Y: f32 = 21.;
const BRANCH_Y: f32 = 109.;
const JOIN_SPACE: f32 = 85.;
const GUTTER: f32 = 28.;

struct Block {
    id: usize,
    width: f32,
    height: f32,
    input: Option<Box<Block>>,
    children: Vec<Block>,
}

impl Block {
    fn measure(graph: &WorkflowGraph, id: usize, folded: &HashSet<usize>) -> Self {
        let node = &graph.nodes[id];
        let input = node
            .mapping
            .map(|idx| Box::new(Self::measure(graph, idx, folded)));
        let children: Vec<_> = node
            .children
            .iter()
            .filter(|_| !folded.contains(&id))
            .map(|&child| Self::measure(graph, child, folded))
            .collect();
        let (width, height) = if !children.is_empty() {
            let width = children.iter().map(|b| b.width).sum::<f32>()
                + (children.len() - 1) as f32 * COLUMN;
            let height = children.iter().map(Self::total_height).fold(0., f32::max);
            (width + GUTTER * 2., BRANCH_Y + height + JOIN_SPACE)
        } else if matches!(node.kind.as_str(), "start" | "end") {
            (240., 46.)
        } else {
            (WIDTH, 112.)
        };
        Self {
            id,
            width,
            height,
            input,
            children,
        }
    }

    fn total_height(&self) -> f32 {
        self.height + self.input.as_ref().map_or(0., |b| b.total_height() + GAP)
    }

    fn place(
        &self,
        layout: &mut Layout,
        x: f32,
        mut y: f32,
        graph: &WorkflowGraph,
    ) -> (String, String) {
        let id = self.id.to_string();
        let mut first = id.clone();
        if let Some(input) = &self.input {
            let (entry, exit) = input.place(layout, x, y, graph);
            first = entry;
            layout.order.push((exit, id.clone()));
            y += input.total_height() + GAP;
        }
        let node = &graph.nodes[self.id];
        let width = self.width;
        let left = x - width / 2.;
        let mut last = id.clone();
        let mut height = self.height;
        if !self.children.is_empty() {
            let mut frame =
                FlowNode::new(format!("frame-{}", self.id), left, y).size(width, height);
            frame.z_index = -1;
            layout.nodes.push(frame);
            last = format!("join-{}", self.id);
            layout.nodes.push(port_node(
                &last,
                x - 4.5,
                y + height - 9.,
                9.,
                9.,
                true,
                true,
            ));
            let mut child_x = left + GUTTER;
            for child in &self.children {
                let (entry, exit) =
                    child.place(layout, child_x + child.width / 2., y + BRANCH_Y, graph);
                layout.order.push((id.clone(), entry));
                if node.kind == "loop" {
                    // Show the repeat path even when the data layer is hidden.
                    layout.order.push((exit.clone(), exit.clone()));
                }
                layout.order.push((exit, last.clone()));
                child_x += child.width + COLUMN;
            }
            height = FORK_Y;
        }
        layout.nodes.push(
            port_node(
                &id,
                left,
                y,
                width,
                height,
                node.kind != "start",
                node.kind != "end",
            )
            .label(node.title.clone()),
        );
        layout.exits[self.id] = last.clone();
        (first, last)
    }
}

fn port_node(id: &str, x: f32, y: f32, w: f32, h: f32, input: bool, output: bool) -> FlowNode {
    let mut handles = vec![];
    if input {
        handles.push(HandleDef::target(HandlePosition::Top).connectable(false));
    }
    if output {
        handles.push(HandleDef::source(HandlePosition::Bottom).connectable(false));
    }
    FlowNode::new(id.to_owned(), x, y)
        .size(w, h)
        .handles(handles)
}

struct Layout {
    nodes: Vec<FlowNode>,
    order: Vec<(String, String)>,
    exits: Vec<String>,
}

pub(super) fn project(
    graph: &WorkflowGraph,
    folded: &HashSet<usize>,
    data: bool,
    selected: Option<usize>,
    dark: bool,
) -> FlowState {
    let mut layout = Layout {
        nodes: vec![],
        order: vec![],
        exits: vec![String::new(); graph.nodes.len()],
    };
    let mut prior = None;
    let mut y = 0.;
    for &id in &graph.sequence {
        let block = Block::measure(graph, id, folded);
        let (start, end) = block.place(&mut layout, 0., y, graph);
        if let Some(previous) = prior {
            layout.order.push((previous, start));
        }
        prior = Some(end);
        y += block.total_height() + GAP;
    }
    let visible = |mut id: usize| {
        while layout.exits[id].is_empty() {
            let Some(parent) = graph.nodes[id].parent else {
                break;
            };
            id = parent;
        }
        id
    };
    let links: BTreeSet<_> = if data {
        graph
            .bindings
            .iter()
            .filter_map(|b| {
                let (from, to) = (visible(b.source), visible(b.target));
                if from == to && (b.source != b.target || from != b.source) {
                    return None;
                }
                // Inputs flow out of the header into a body. Collected results
                // terminate at the join and feed subsequent steps from there.
                let source = if graph.nodes[to].parent == Some(from) {
                    from.to_string()
                } else {
                    layout.exits[from].clone()
                };
                let target = if graph.nodes[from].parent == Some(to) {
                    layout.exits[to].clone()
                } else {
                    to.to_string()
                };
                Some((source, target))
            })
            .collect()
    } else {
        layout.order.into_iter().collect()
    };
    let mut edges = Vec::new();
    for (from, to) in links {
        let active = selected.is_some_and(|id| {
            let key = id.to_string();
            from == key
                || to == key
                || from == layout.exits[id]
                || to == layout.exits[id]
                || (!data && graph.nodes[id].mapping.is_some_and(|m| to == m.to_string()))
        });
        let color = if active || data {
            0x1071ff
        } else if dark {
            0x868686
        } else {
            0x929292
        };
        let mut connect = |source: String, target: String, waypoints: Vec<FlowPoint>| {
            // The feedback leg has no sequence arrow on the card.
            let marker = if source.starts_with("feedback-") && !data {
                MarkerType::ArrowOpen
            } else {
                MarkerType::None
            };
            let mut edge = FlowEdge::new(format!("edge-{}", edges.len()), source, target)
                .edge_type(EdgeType::SmoothStep {
                    border_radius: 12.,
                    offset: 18.,
                })
                .dashed(data)
                .marker_end(marker)
                .waypoints(waypoints)
                .color(color)
                .stroke_width(if active { 2. } else { 1.5 });
            edge.deletable = false;
            edge.selectable = false;
            edges.push(edge);
        };
        if from == to {
            // gpui-flow elides self-edges. Split loop feedback at a small
            // routing point inside the frame's left gutter.
            let Some(body) = layout
                .nodes
                .iter()
                .find(|node| node.id.as_ref() == from.as_str())
            else {
                continue;
            };
            let (w, h) = body.dimensions();
            let x = body.position.x + w / 2.;
            let left = body.position.x - 16.;
            let top = body.position.y - 14.;
            let bottom = body.position.y + h + 14.;
            let mid = (top + bottom) / 2.;
            let via = format!("feedback-{from}");
            layout.nodes.push(
                FlowNode::new(via.clone(), left - 1., mid - 1.)
                    .size(2., 2.)
                    .handles(vec![
                        HandleDef::target(HandlePosition::Bottom).connectable(false),
                        HandleDef::source(HandlePosition::Top).connectable(false),
                    ]),
            );
            connect(
                from,
                via.clone(),
                vec![FlowPoint::new(x, bottom), FlowPoint::new(left, bottom)],
            );
            connect(
                via,
                to,
                vec![FlowPoint::new(left, top), FlowPoint::new(x, top)],
            );
        } else {
            connect(from, to, vec![]);
        }
    }
    for node in &mut layout.nodes {
        node.locked = true;
        node.draggable = false;
        node.connectable = false;
        node.selectable = false;
        node.deletable = false;
    }
    let mut state = FlowState::new(layout.nodes, edges);
    state.interactive = false;
    state.elements_selectable = false;
    state.nodes_draggable = false;
    state.nodes_connectable = false;
    state.delete_key_codes.clear();
    state.min_zoom = 0.1;
    state.max_zoom = 2.;
    state
}

#[cfg(test)]
mod tests {
    use super::project;
    use pioneer_client::workflows::{Binding, WorkflowGraph, WorkflowNode};
    use serde_json::Value;
    use std::collections::HashSet;

    fn graph() -> WorkflowGraph {
        let nodes = ["start", "conditional", "agent", "loop", "code", "end"]
            .into_iter()
            .enumerate()
            .map(|(i, kind)| WorkflowNode {
                kind: kind.into(),
                title: i.to_string(),
                fields: Value::Null,
                mapping: None,
                predicate: None,
                parent: match i {
                    2 | 3 => Some(1),
                    4 => Some(3),
                    _ => None,
                },
                children: match i {
                    1 => vec![2, 3],
                    3 => vec![4],
                    _ => vec![],
                },
            })
            .collect();
        WorkflowGraph {
            head_revision: 1,
            schedules: vec![],
            nodes,
            sequence: vec![0, 1, 5],
            bindings: [(0, 4), (4, 4), (4, 3), (3, 1), (1, 5)]
                .into_iter()
                .map(|(source, target)| Binding {
                    source,
                    target,
                    from: String::new(),
                    to: String::new(),
                })
                .collect(),
        }
    }

    #[test]
    fn data_layer_preserves_positions_and_routes_loop_feedback() {
        let graph = graph();
        let order = project(&graph, &HashSet::new(), false, None, false);
        let data = project(&graph, &HashSet::new(), true, Some(4), true);
        assert!(
            data.edges
                .iter()
                .all(|edge| edge.dashed && edge.color == Some(0x1071ff))
        );
        assert!(order.edges.iter().all(|edge| !edge.dashed));
        assert!(
            order
                .edges
                .iter()
                .any(|e| e.target.as_ref() == "feedback-4")
        );
        for node in &order.nodes {
            assert_eq!(node.position, data.get_node(&node.id).unwrap().position);
            assert!(node.locked && !node.connectable && !node.deletable);
        }
        assert!(!data.interactive && !data.nodes_draggable);
        assert!(data.edges.iter().any(|e| e.target.as_ref() == "feedback-4"));
        assert!(
            data.edges
                .iter()
                .all(|e| e.source != e.target && !e.deletable)
        );
        assert!(
            order.get_node(&"2".into()).unwrap().position.x
                < order.get_node(&"3".into()).unwrap().position.x
        );
    }

    #[test]
    fn viewer_spacing_matches_the_three_branch_layout() {
        let mut graph = graph();
        graph.nodes[1].children = vec![2, 3, 4];
        graph.nodes[3].children.clear();
        graph.nodes[4].parent = Some(1);
        let state = project(&graph, &HashSet::new(), false, Some(3), false);
        let node = |id: &str| state.get_node(&id.to_owned().into()).unwrap();
        let frame = node("frame-1");
        assert_eq!(frame.dimensions(), (1072., 306.));
        assert_eq!(frame.position.y, 46. + 48.);
        assert_eq!(node("5").position.y, frame.position.y + 306. + 48.);
        for (i, id) in ["2", "3", "4"].iter().enumerate() {
            let child = node(id);
            assert_eq!(child.dimensions(), (312., 112.));
            assert_eq!(child.position.x - frame.position.x, 28. + i as f32 * 352.);
            assert_eq!(child.position.y - frame.position.y, 109.);
        }
    }

    #[test]
    fn folded_branches_redirect_external_links_and_hide_internal_edges() {
        let graph = graph();
        for data in [false, true] {
            let state = project(&graph, &HashSet::from([1]), data, None, false);
            assert_eq!(state.nodes.len(), 3);
            assert_eq!(state.edges.len(), 2);
            assert!(state.edges.iter().all(
                |e| state.get_node(&e.source).is_some() && state.get_node(&e.target).is_some()
            ));
        }
    }
}
