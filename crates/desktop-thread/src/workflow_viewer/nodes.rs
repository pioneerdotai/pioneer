use super::details::*;
use super::*;
use gpui_flow::FlowNode;

use pioneer_client::workflows::WorkflowNode;

pub(super) fn kind(node: &WorkflowNode) -> (&'static str, String, (u32, u32)) {
    let (image, name, color) = match node.kind.as_str() {
        "start" => (
            "arrow-down-to-line",
            t!("workflow.start"),
            (0x404040, 0xd4d4d4),
        ),
        "end" => ("flag", t!("workflow.end"), (0x008464, 0x5fd3ab)),
        "agent" => ("bot", t!("workflow.agent"), (0x0965dd, 0x69adff)),
        "classifier" => ("tags", t!("workflow.classifier"), (0x7053b9, 0xb6a1fd)),
        "tool" => ("wrench", t!("workflow.tool"), (0x008464, 0x5fd3ab)),
        "code" => ("code-xml", t!("workflow.code"), (0x007b95, 0x47c3d9)),
        "workflow" => ("workflow", t!("workflow.workflow"), (0x008464, 0x5fd3ab)),
        "input" if node.is_message() => (
            "message-square",
            t!("workflow.message"),
            (0xb06500, 0xfbbf24),
        ),
        "readMessage" => (
            "message-square-text",
            t!("workflow.read_message"),
            (0xb06500, 0xfbbf24),
        ),
        "input" => (
            "message-circle-question-mark",
            t!("workflow.input"),
            (0xb06500, 0xfbbf24),
        ),
        "mapping" => (
            "arrow-right-left",
            t!("workflow.mapping"),
            (0x0965dd, 0x69adff),
        ),
        "state" => ("database", t!("workflow.state"), (0x007b95, 0x47c3d9)),
        "conditional" => ("split", t!("workflow.conditional"), (0x7053b9, 0xb6a1fd)),
        "parallel" => ("columns-3", t!("workflow.parallel"), (0x0965dd, 0x69adff)),
        "foreach" => ("list-restart", t!("workflow.foreach"), (0x007b95, 0x47c3d9)),
        "loop" => ("repeat-2", t!("workflow.loop"), (0x008464, 0x5fd3ab)),
        "sleep" => ("timer", t!("workflow.sleep"), (0xb06500, 0xfbbf24)),
        "sleepUntil" => ("calendar-clock", t!("workflow.until"), (0xb06500, 0xfbbf24)),
        "bail" => (
            "circle-check-big",
            t!("workflow.bail"),
            (0x008464, 0x5fd3ab),
        ),
        "tripwire" => (
            "octagon-alert",
            t!("workflow.tripwire"),
            (0xc63535, 0xf87171),
        ),
        _ => return ("workflow", node.kind.clone(), (0x404040, 0xd4d4d4)),
    };
    (image, name.to_string(), color)
}

pub(super) fn glyph(name: &str, size: f32, color: impl Into<Hsla>) -> Svg {
    svg()
        .path(format!("icons/{name}.svg"))
        .size(px(size))
        .flex_none()
        .text_color(color)
}

// Flow coordinates are fixed design units. Scope GPUI's type and spacing
// scale to each card so layout, hit testing and painting use the same zoom.
struct ZoomedCard {
    rem: Pixels,
    child: AnyElement,
}

impl Element for ZoomedCard {
    type RequestLayoutState = ();
    type PrepaintState = ();

    fn id(&self) -> Option<ElementId> {
        None
    }
    fn source_location(&self) -> Option<&'static std::panic::Location<'static>> {
        None
    }

    fn request_layout(
        &mut self,
        _: Option<&GlobalElementId>,
        _: Option<&InspectorElementId>,
        window: &mut Window,
        cx: &mut App,
    ) -> (LayoutId, ()) {
        (
            window.with_rem_size(Some(self.rem), |w| self.child.request_layout(w, cx)),
            (),
        )
    }

    fn prepaint(
        &mut self,
        _: Option<&GlobalElementId>,
        _: Option<&InspectorElementId>,
        _: Bounds<Pixels>,
        _: &mut (),
        window: &mut Window,
        cx: &mut App,
    ) {
        window.with_rem_size(Some(self.rem), |w| self.child.prepaint(w, cx));
    }

    fn paint(
        &mut self,
        _: Option<&GlobalElementId>,
        _: Option<&InspectorElementId>,
        _: Bounds<Pixels>,
        _: &mut (),
        _: &mut (),
        window: &mut Window,
        cx: &mut App,
    ) {
        window.with_rem_size(Some(self.rem), |w| self.child.paint(w, cx));
    }
}

impl Viewer {
    pub(super) fn node(&self, flow: &FlowNode, owner: WeakEntity<Self>, cx: &App) -> AnyElement {
        let scale = self.state.read(cx).viewport.zoom;
        let theme = cx.theme();
        let card = theme.popover;
        if flow.id.starts_with("feedback-") {
            return div().size_full().into_any_element();
        }
        if flow.id.starts_with("frame-") {
            return div()
                .size_full()
                .rounded(px(16. * scale))
                .bg(theme.muted.opacity(0.55))
                .border_1()
                .border_color(theme.border)
                .into_any_element();
        }
        let Some(doc) = self.document.as_ref() else {
            return div().into_any_element();
        };
        let Some((id, node)) = flow
            .id
            .parse::<usize>()
            .ok()
            .and_then(|id| Some((id, doc.nodes.get(id)?)))
        else {
            return div()
                .size_full()
                .rounded_full()
                .bg(card)
                .border_1()
                .border_color(themed(0x909090, 0x989898, cx))
                .into_any_element();
        };
        let (image, name, color) = kind(node);
        let boundary = matches!(node.kind.as_str(), "start" | "end");
        let group = !node.children.is_empty();
        let expanded = group && !self.folded.contains(&id);
        let selected = self.selected == Some(id);
        let stacked = !expanded
            && (node.kind == "workflow"
                || node.parent.is_some_and(|p| doc.nodes[p].kind == "foreach"));
        let outline = themed(0xd4d4d4, 0x424242, cx);
        let pan = self.pan;
        let select = owner.clone();
        // Keep the outline outside the content layout so selection never
        // changes text positions or the width available to a label.
        let mut tile = v_flex()
            .size_full()
            .relative()
            .when(stacked, |el| el.h(rems(6.25)))
            .when(boundary, |el| el.justify_center())
            .when(expanded, |el| {
                el.absolute().top_0().left_0().h_16().pt_4().px_5()
            })
            .when(!expanded, |el| el.px_4())
            .when(!expanded && !boundary, |el| el.pt_3().gap_1())
            .when(!expanded || selected, |el| {
                el.child(
                    div()
                        .absolute()
                        .inset_0()
                        .rounded(px(if boundary { 23. } else { 12. } * scale))
                        .when(!expanded, |bg| bg.bg(card).shadow(shadows(scale, cx)))
                        .border_1()
                        .border_color(outline)
                        .when(selected, |bg| bg.border_2().border_color(rgb(0x1071ff))),
                )
            })
            .when(!pan, |el| {
                el.cursor_pointer()
                    .on_mouse_down(MouseButton::Left, move |_, _, cx| {
                        cx.stop_propagation();
                        let _ = select.update(cx, |viewer, cx| {
                            viewer.select(Some(id), cx);
                        });
                    })
            });

        let muted = theme.muted_foreground;
        let ink = accent(color, cx);
        let mut label = h_flex()
            .flex_none()
            .h_6()
            .gap_2()
            .when(expanded, |el| el.gap_2p5())
            .text_color(themed(0x404040, 0xd4d4d4, cx))
            .font_weight(FontWeight::MEDIUM)
            .text_xs()
            .line_height(rems(1.25))
            .child(glyph(image, 18. * scale, ink));
        let mut subtitle = None;
        if boundary {
            let (title, detail) = details::boundary(node);
            label = label
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .truncate()
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_base()
                        .line_height(rems(1.5))
                        .text_color(theme.foreground)
                        .child(title),
                )
                .child(
                    div()
                        .max_w(px(76. * scale))
                        .truncate()
                        .text_xs()
                        .line_height(rems(1.))
                        .text_color(muted)
                        .child(detail),
                );
        } else if expanded {
            let (by, count) = group_info(id, doc);
            let detail = if by.is_empty() || node.kind == "conditional" || node.kind == "parallel" {
                format!("{name} · {count}")
            } else {
                format!("{by} · {count}")
            };
            // Reserve the center of the group for the vertical connector.
            label = label.child(
                div()
                    .min_w_0()
                    .flex_1()
                    .max_w(relative(0.38))
                    .truncate()
                    .font_weight(FontWeight::SEMIBOLD)
                    .text_base()
                    .line_height(rems(1.5))
                    .text_color(theme.foreground)
                    .child(node.title.clone()),
            );
            label = label.child(div().flex_1());
            subtitle = Some(
                div()
                    .max_w(relative(0.48))
                    .pl_7()
                    .mt_1()
                    .text_xs()
                    .line_height(rems(1.))
                    .text_color(muted)
                    .truncate()
                    .child(detail),
            );
        } else {
            label = label.child(div().flex_1().truncate().child(name));
            if node.kind == "workflow" {
                label = label.child(glyph("arrow-up-right", 16. * scale, muted))
            }
        }
        if group {
            label = label.child(
                div()
                    .id(("fold", id))
                    .cursor_pointer()
                    .flex_none()
                    .h_6()
                    .flex()
                    .items_center()
                    .child(glyph(
                        if expanded {
                            "chevron-up"
                        } else {
                            "chevrons-up-down"
                        },
                        16. * scale,
                        muted,
                    ))
                    .on_mouse_down(MouseButton::Left, move |_, _, cx| {
                        cx.stop_propagation();
                        let _ = owner.update(cx, |viewer, cx| {
                            if !viewer.folded.remove(&id) {
                                viewer.folded.insert(id);
                            }
                            viewer.select(None, cx);
                        });
                    }),
            );
        }
        tile = tile.child(label).children(subtitle);
        if !expanded && !boundary {
            tile = tile
                .child(
                    div()
                        .truncate()
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_base()
                        .line_height(rems(1.5))
                        .child(node.title.clone()),
                )
                .child(
                    h_flex()
                        .flex_none()
                        .h_8()
                        .when(stacked, |row| row.h_6())
                        .child(footer(id, doc, scale, cx).w_full()),
                );
        }
        let mut wrapper = div().relative().size_full();
        if stacked {
            for depth in [2., 1.] {
                wrapper = wrapper.child(
                    div()
                        .absolute()
                        .left(px(depth * 8. * scale))
                        .right(px(depth * 8. * scale))
                        .bottom(px((2. - depth) * 4. * scale))
                        .h(px(24. * scale))
                        .rounded(px(12. * scale))
                        .border_1()
                        .border_color(outline)
                        .bg(card),
                );
            }
        }
        wrapper = wrapper.child(tile);
        let width = flow.dimensions().0;
        for top in [true, false] {
            if (top && node.kind == "start") || (!top && node.kind == "end") {
                continue;
            }
            let radius = if expanded && !top { 3.5 } else { 4.5 };
            wrapper = wrapper.child(
                div()
                    .absolute()
                    .left(px((width / 2. - radius) * scale))
                    .when(top, |p| p.top(px(-radius * scale)))
                    .when(!top, |p| p.bottom(px(-radius * scale)))
                    .size(px(2. * radius * scale))
                    .rounded_full()
                    .bg(if expanded && !top { muted } else { card })
                    .border_1()
                    .border_color(if selected || self.data {
                        rgb(0x1071ff).into()
                    } else {
                        themed(0x909090, 0x989898, cx)
                    }),
            );
        }
        // A branch with a local input mapping starts at that mapping's port.
        let branch_id = node
            .parent
            .filter(|&p| doc.nodes[p].mapping == Some(id))
            .unwrap_or(id);
        // Straight sequence links carry a centered arrow. Branches
        // communicate the route via their labels and convergence points.
        if !self.data
            && node.kind != "start"
            && (doc.nodes[branch_id].parent.is_none() || node.mapping.is_some())
        {
            wrapper = wrapper.child(
                div()
                    .absolute()
                    .left(px((width / 2. - 8.) * scale))
                    .top(px(-(layout::GAP / 2. + 8.) * scale))
                    .child(glyph(
                        "arrow-down",
                        16. * scale,
                        themed(0x929292, 0x868686, cx),
                    )),
            );
        }
        if (branch_id != id || node.mapping.is_none())
            && let Some(p) = &doc.nodes[branch_id].predicate
        {
            let active = selected || self.selected == Some(branch_id);
            let blue: Hsla = rgb(0x1071ff).into();
            wrapper = wrapper.child(
                h_flex()
                    .absolute()
                    .top(px(-44. * scale))
                    .left_0()
                    .w_full()
                    .justify_center()
                    .child(
                        div()
                            .h_6()
                            .min_w(px(92. * scale))
                            .max_w(px(250. * scale))
                            .px_3()
                            .text_center()
                            .truncate()
                            .rounded_full()
                            .border_1()
                            .flex()
                            .items_center()
                            .justify_center()
                            .text_xs()
                            .line_height(rems(1.))
                            .font_weight(FontWeight::MEDIUM)
                            .bg(card)
                            .border_color(theme.border)
                            .when(active, |b| {
                                b.bg(card.blend(blue.opacity(0.06)))
                                    .border_color(blue.opacity(0.4))
                                    .text_color(blue)
                            })
                            .child(div().min_w_0().truncate().child(branch(p))),
                    ),
            );
        }
        ZoomedCard {
            rem: px(16. * scale),
            child: wrapper.into_any_element(),
        }
        .into_any()
    }
}

fn themed(light: u32, dark: u32, cx: &App) -> Hsla {
    rgb(if cx.theme().mode.is_dark() {
        dark
    } else {
        light
    })
    .into()
}

pub(super) fn accent(color: (u32, u32), cx: &App) -> Hsla {
    themed(color.0, color.1, cx)
}

pub(super) fn shadows(scale: f32, cx: &App) -> Vec<BoxShadow> {
    let shadow = |y: f32, blur: f32, alpha: u32| {
        BoxShadow::new(px(0.), px(y * scale), rgba(alpha).into()).blur_radius(px(blur * scale))
    };
    if cx.theme().mode.is_dark() {
        vec![shadow(2., 5., 0x35)]
    } else {
        vec![shadow(1., 3., 0x0c), shadow(2., 6., 0x04)]
    }
}

fn footer(id: usize, doc: &WorkflowGraph, s: f32, cx: &App) -> Div {
    let node = &doc.nodes[id];
    let f = &node.fields;
    let theme = cx.theme();
    let muted = theme.muted_foreground;
    let row = h_flex()
        .h_6()
        .items_center()
        .gap_2()
        .text_xs()
        .line_height(rems(1.))
        .text_color(themed(0x404040, 0xd4d4d4, cx))
        .min_w_0();
    let text = |label: String| div().flex_1().min_w_0().truncate().child(label);
    let note = |label: String| {
        div()
            .truncate()
            .max_w(px(132. * s))
            .text_color(muted)
            .child(label)
    };
    let badge = |label: String| {
        div()
            .max_w(px(108. * s))
            .truncate()
            .bg(theme.muted)
            .rounded(px(6. * s))
            .min_w_10()
            .text_center()
            .px_3()
            .py_1()
            .font_weight(FontWeight::MEDIUM)
            .text_xs()
            .child(label)
    };
    let icon = |name: &str| glyph(name, 15. * s, muted);
    match node.kind.as_str() {
        "agent" => {
            let mut tools = agent_tools(f);
            if tools.is_empty()
                && let Some(servers) = f["launch"]["mcpServerIds"].as_array()
            {
                tools = servers.iter().map(scalar).collect::<Vec<_>>().join(", ");
            }
            let has_tools = !tools.is_empty();
            row.child(icon(if has_tools { "headset" } else { "user-round" }))
                .child(
                    div()
                        .min_w_0()
                        .w(px(81. * s))
                        .truncate()
                        .child(agent_role(f)),
                )
                .child(div().mr_2().w(px(s)).h_4().bg(theme.border))
                .child(icon(if has_tools {
                    "package-search"
                } else {
                    "file-text"
                }))
                .child(text(if has_tools { tools } else { result_kind(f) }))
        }
        "classifier" if f["questions"].is_object() => {
            let choices = classes(f);
            let more = choices.len().saturating_sub(3);
            row.children(choices.into_iter().take(3).map(|name| badge(name).px_4()))
                .when(more > 0, |r| r.child(note(format!("+{more}"))))
        }
        "workflow" | "classifier" => {
            let name = if node.kind == "workflow" {
                &f["workflowId"]
            } else {
                &f["classifierId"]
            };
            row.child(icon("layers-2"))
                .child(text(scalar(name)))
                .when_some(f["revision"].as_i64(), |r, v| {
                    r.child(badge(format!("v{v}")))
                })
        }
        "tool" => {
            let label = access(f);
            row.child(text(scalar(&f["toolId"])))
                .when(!label.is_empty(), |r| {
                    r.child(glyph("lock-keyhole", 14. * s, muted))
                        .child(note(label))
                })
        }
        "code" => {
            let script = f["source"]
                .as_str()
                .and_then(|src| src.lines().find(|line| !line.trim().is_empty()))
                .unwrap_or_default();
            let language = match f["language"].as_str() {
                Some("node") => "JavaScript",
                Some("python") => "Python",
                _ => "",
            };
            row.bg(theme.muted.opacity(0.55))
                .rounded(px(6. * s))
                .h_7()
                .px_2()
                .child(text(script.trim().to_owned()))
                .child(note(language.to_owned()))
        }
        "readMessage" => row
            .child(icon("key-round"))
            .child(text(scalar(&f["messageKey"]))),
        "input" if node.is_message() => {
            let editable = matches!(f["updatePolicy"].as_str(), Some("replace" | "append"));
            let count = f["actions"].as_array().map_or(0, Vec::len);
            let summary = if count == 0 {
                t!("workflow.free_reply").to_string()
            } else {
                counted(Count::Actions, count)
            };
            row.child(icon(if count == 0 {
                "message-square"
            } else {
                "mouse-pointer-click"
            }))
            .child(
                div()
                    .min_w_0()
                    .max_w(relative(0.44))
                    .truncate()
                    .child(summary),
            )
            .child(div().flex_none().w(px(s)).h_4().bg(theme.border))
            .child(icon(if editable {
                "refresh-cw"
            } else {
                "lock-keyhole"
            }))
            .child(text(if editable {
                t!("workflow.editable").to_string()
            } else {
                t!("workflow.locked").to_string()
            }))
        }
        "input" => row
            .h_8()
            .justify_between()
            .child(
                text(scalar(&f["question"]))
                    .rounded_full()
                    .bg(theme.muted)
                    .max_w(px(212. * s))
                    .px_3()
                    .py_2(),
            )
            .child(
                note(if let Some(choices) = node.choices() {
                    counted(Count::Options, choices.len())
                } else if f["control"] == "textarea" {
                    t!("workflow.multiline").to_string()
                } else if f["resumeSchema"].is_null() {
                    t!("workflow.text").to_string()
                } else {
                    shape(&f["resumeSchema"])
                })
                .max_w(px(144. * s))
                .flex_none(),
            ),
        "mapping" => {
            let pair = f["mapConfig"].as_object().and_then(|m| m.iter().next());
            let (to, from) = pair
                .map(|(k, v)| (k.to_owned(), source(v)))
                .unwrap_or_else(|| (t!("workflow.outputs").to_string(), source(&f["source"])));
            let more = f["mapConfig"]
                .as_object()
                .map_or(0, |m| m.len().saturating_sub(1));
            row.child(div().w_24().min_w_0().truncate().child(from))
                .child(glyph("arrow-right", 16. * s, muted))
                .child(text(to))
                .when(more > 0, |r| r.child(note(format!("+{more}"))))
        }
        "state" => {
            let action = state_action(node, doc);
            let key = path(&f["path"]);
            row.child(text(if key.is_empty() {
                t!("workflow.state").to_string()
            } else {
                key
            }))
            .child(badge(action).text_color(themed(0x008464, 0x5fd3ab, cx)))
        }
        "sleep" => row
            .child(glyph("clock-3", 16. * s, muted))
            .child(text(duration(&f["duration"]))),
        "sleepUntil" => {
            let (stamp, zone) = date(&f["date"]);
            row.child(text(stamp)).child(note(zone))
        }
        "bail" | "tripwire" => {
            let (color, status) = if node.kind == "bail" {
                ((0x008464, 0x5fd3ab), t!("workflow.success"))
            } else {
                ((0xc63535, 0xf87171), t!("workflow.stop"))
            };
            row.child(text(predicate(&f["predicate"])))
                .child(note(status.to_string()).text_color(accent(color, cx)))
        }
        _ => {
            let (desc, count) = group_info(id, doc);
            row.child(text(desc)).child(note(count))
        }
    }
}
