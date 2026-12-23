use super::details::*;
use super::*;

use super::nodes::{glyph, kind};
use crate::timeline::code_highlighting::MarkdownHighlightController;
use gpui_kit::component::clipboard::Clipboard;
use serde_json::Value;

// Center the glyph on the first line even if its label or description wraps.
fn labeled_icon(icon: &str, size: f32, muted: Hsla, label: String) -> Div {
    h_flex()
        .items_start()
        .gap_2p5()
        .text_sm()
        .line_height(rems(1.25))
        .font_weight(FontWeight::MEDIUM)
        .child(
            h_flex()
                .w(rems(1.125))
                .h_5()
                .flex_none()
                .items_center()
                .justify_center()
                .child(glyph(icon, size, muted)),
        )
        .child(div().min_w_0().flex_1().child(label))
}

impl Viewer {
    pub(super) fn inspector(
        &self,
        id: usize,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let Some(doc) = self.document.as_ref() else {
            return div().into_any_element();
        };
        let node = &doc.nodes[id];
        let (image, name, color) = kind(node);
        let muted = cx.theme().muted_foreground;
        let border = cx.theme().border;
        let f = &node.fields;
        let mut body = v_flex()
            .id(("workflow-fields", id))
            .flex_1()
            .min_h_0()
            .overflow_y_scroll()
            .text_sm()
            .line_height(rems(1.25))
            .child(
                div()
                    .flex_none()
                    .px_5()
                    .pt_1p5()
                    .when(node.parent.is_some(), |el| el.pb_3p5())
                    .when(node.parent.is_none(), |el| el.pb_5())
                    .text_xl()
                    .line_height(rems(1.75))
                    .font_weight(FontWeight::SEMIBOLD)
                    .child(if matches!(node.kind.as_str(), "start" | "end") {
                        boundary(node).0
                    } else if node.title.is_empty()
                        || (node.is_message() && f["question"] == node.title.as_str())
                    {
                        name.clone()
                    } else {
                        node.title.clone()
                    }),
            );
        let field = |key: String, text: String| {
            v_flex()
                .gap_1()
                .flex_none()
                .text_sm()
                .child(div().text_xs().text_color(muted).child(key))
                .child(div().w_full().child(text))
        };
        if let Some(parent) = node.parent {
            let owner = &doc.nodes[parent];
            let title = if owner.title.is_empty() {
                kind(owner).1
            } else {
                owner.title.clone()
            };
            body = body.child(
                h_flex()
                    .id("parent-step")
                    .mx_5()
                    .mb_5()
                    .flex_none()
                    .gap_2()
                    .items_center()
                    .cursor_pointer()
                    .text_xs()
                    .line_height(rems(1.))
                    .text_color(muted)
                    .child(glyph(kind(owner).0, 15., muted))
                    .child(div().min_w_0().truncate().child(title))
                    .when_some(node.predicate.as_ref(), |row, p| {
                        row.child(glyph("chevron-right", 13., muted))
                            .child(div().truncate().child(branch(p)))
                    })
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.select(Some(parent), cx);
                    })),
            );
        }
        let viewer = cx.entity_id();
        let revision = self.revision as u64;
        let dark = cx.theme().mode.is_dark();
        let code_bg = cx.theme().muted.opacity(0.75);
        let mut block = 0;
        let mut data_field = |key: String, v: &Value, script: Option<&str>| {
            let language = match (v, script) {
                (Value::Object(_) | Value::Array(_), _) => "json",
                (Value::String(_), Some(language)) => language,
                _ => return field(key, scalar(v)),
            };
            // The graph is immutable within a revision. Keep formatting and tokenization
            // out of repeated renders while the user moves around the canvas.
            block += 1;
            let state_id = SharedString::from(format!(
                "workflow-code-{viewer}-{revision}-{id}-{block}-{dark}"
            ));
            let code = window.use_keyed_state(state_id, cx, |window, cx| {
                let source = match v {
                    Value::String(source) => source.clone(),
                    _ => serde_json::to_string_pretty(v).unwrap_or_else(|_| v.to_string()),
                };
                MarkdownHighlightController::snippet(source, language, revision, window, cx)
            });
            let copy = code.clone();
            v_flex()
                .w_full()
                .min_w_0()
                .flex_none()
                .gap_1()
                .when(script.is_some(), |el| el.gap_2())
                .child(
                    h_flex()
                        .items_center()
                        .gap_1()
                        .text_xs()
                        .text_color(muted)
                        .child(div().flex_1().min_w_0().child(key))
                        .child(
                            Clipboard::new(("workflow-copy", code.entity_id()))
                                .value_fn(move |_, cx| copy.read(cx).source().to_owned().into()),
                        ),
                )
                .child(
                    div()
                        .w_full()
                        .rounded_md()
                        .bg(code_bg)
                        .p_2()
                        .whitespace_normal()
                        .font_family("monospace")
                        .text_xs()
                        .line_height(relative(1.5))
                        .child(code),
                )
        };
        let mut params = properties(id, doc, muted);
        if node.kind == "code"
            && let Some(src) = f.get("source")
        {
            params.push(data_field(
                scalar(&f["language"]),
                src,
                f["language"].as_str(),
            ));
        }
        let mut technical = Vec::new();
        if !self.collapsed.contains("technical") {
            if let Some(p) = &node.predicate {
                technical.push(data_field(t!("workflow.condition").to_string(), p, None));
            }
            if let Some(fields) = f.as_object() {
                for (key, v) in fields {
                    if key == "type" || v.is_null() || (key == "source" && node.kind == "code") {
                        continue;
                    }
                    technical.push(data_field(key.clone(), v, None));
                }
            }
        }
        let section = |key: &'static str, title: String, rows: Vec<Div>| {
            let folded = self.collapsed.contains(key);
            v_flex()
                .flex_none()
                .px_5()
                .relative()
                .pt_5()
                .when(folded, |el| el.pb_5())
                .when(!folded, |el| el.pb_6())
                .child(
                    div()
                        .absolute()
                        .top_0()
                        .left_0()
                        .right_0()
                        .h_px()
                        .bg(border),
                )
                .child(
                    h_flex()
                        .id(key)
                        .cursor_pointer()
                        .items_center()
                        .justify_between()
                        .text_base()
                        .line_height(rems(1.5))
                        .font_weight(FontWeight::SEMIBOLD)
                        .child(div().flex_1().min_w_0().child(title))
                        .child(h_flex().size_5().flex_none().justify_center().child(glyph(
                            if folded { "chevron-down" } else { "chevron-up" },
                            15.,
                            muted,
                        )))
                        .on_click(cx.listener(move |this, _, _, cx| {
                            if !this.collapsed.remove(key) {
                                this.collapsed.insert(key);
                            }
                            cx.notify();
                        })),
                )
                .when(!folded, |el| {
                    let rows_view = v_flex().flex_none().mt_4();
                    let rows_view = match key {
                        "inputs" | "outputs" => rows_view.gap_5(),
                        _ => rows_view.gap_4(),
                    };
                    el.child(rows_view.children(rows))
                })
        };
        if node.kind == "start" && !doc.schedules.is_empty() {
            let pair = |key: String, text: String| {
                field_value(
                    key,
                    div().font_weight(FontWeight::MEDIUM).child(text),
                    muted,
                )
            };
            let mut rows = Vec::new();
            for (index, schedule) in doc.schedules.iter().enumerate() {
                if index > 0 {
                    rows.push(div().w_full().h_px().bg(border).my_1());
                }
                if doc.schedules.len() > 1 || schedule.title.is_some() {
                    let title = schedule.title.clone().unwrap_or_else(|| {
                        t!("workflow.schedule_index", index = index + 1).to_string()
                    });
                    rows.push(labeled_icon("calendar-clock", 16., muted, title));
                }
                let (description, zone, overlap) = schedules::describe(&schedule.timer);
                rows.push(pair(t!("workflow.schedule").to_string(), description));
                if let Some(zone) = zone {
                    rows.push(pair(t!("workflow.timezone").to_string(), zone));
                }
                if let Some(policy) = overlap {
                    rows.push(pair(t!("workflow.overlap").to_string(), policy));
                }
                let state = match schedule.state.as_str() {
                    "paused" => Some(t!("timeline.workflow.trigger.paused").to_string()),
                    "finished" => Some(t!("timeline.workflow.trigger.finished").to_string()),
                    _ => None,
                };
                if let Some(state) = state {
                    rows.push(pair(t!("workflow.state").to_string(), state));
                }
            }
            body = body.child(section("launch", t!("workflow.launch").to_string(), rows));
        }
        if !params.is_empty() {
            body = body.child(section(
                "parameters",
                t!("workflow.parameters").to_string(),
                params,
            ));
        }
        for input in [true, false] {
            let rows = connections(id, doc, input, muted);
            if !rows.is_empty() {
                body = body.child(if input {
                    section("inputs", t!("workflow.inputs").to_string(), rows)
                } else {
                    section("outputs", t!("workflow.outputs").to_string(), rows)
                });
            }
        }
        body = body
            .child(section(
                "technical",
                t!("workflow.technical").to_string(),
                technical,
            ))
            .pb_5();
        v_flex()
            .w(rems(21.))
            .max_w(relative(0.48))
            .h_full()
            .flex_none()
            .relative()
            .child(
                div()
                    .absolute()
                    .left_0()
                    .top_0()
                    .bottom_0()
                    .w_px()
                    .bg(border),
            )
            .child(
                h_flex()
                    .h_12()
                    .pt_4()
                    .flex_none()
                    .items_center()
                    .pl_5()
                    .pr_4()
                    .gap_2p5()
                    .child(glyph(image, 18., nodes::accent(color, cx)))
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .truncate()
                            .text_sm()
                            .line_height(rems(1.25))
                            .font_weight(FontWeight::MEDIUM)
                            .text_color(nodes::accent((0x404040, 0xd4d4d4), cx))
                            .child(name),
                    )
                    .child(
                        close_button("dismiss-step", t!("workflow.dismiss").to_string(), cx)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.select(None, cx);
                            })),
                    ),
            )
            .child(body)
            .into_any_element()
    }
}

fn field_value(key: String, value: Div, muted: Hsla) -> Div {
    v_flex()
        .w_full()
        .flex_none()
        .gap_2()
        .text_sm()
        .line_height(rems(1.25))
        .child(
            div()
                .text_xs()
                .line_height(rems(1.))
                .text_color(muted)
                .child(key),
        )
        .child(value.w_full().min_w_0().whitespace_normal())
}

fn properties(id: usize, doc: &WorkflowGraph, muted: Hsla) -> Vec<Div> {
    let node = &doc.nodes[id];
    let f = &node.fields;
    let mut rows = Vec::new();
    let parameter = |key, value| field_value(key, value, muted);
    let pair = |key: String, text: String| {
        parameter(key, div().font_weight(FontWeight::MEDIUM).child(text))
    };
    let details = |key: String, text: String| parameter(key, div().child(text));
    if let Some(p) = &node.predicate {
        rows.push(pair(t!("workflow.condition").to_string(), predicate(p)));
    }
    let retries = f["retries"]
        .as_u64()
        .or_else(|| {
            node.parent.and_then(|i| {
                let parent = &doc.nodes[i];
                (parent.kind == "loop")
                    .then(|| parent.fields["retries"].as_u64())
                    .flatten()
            })
        })
        .or_else(|| doc.nodes[doc.sequence[0]].fields["retryConfig"]["attempts"].as_u64())
        .unwrap_or(0);
    if matches!(
        node.kind.as_str(),
        "agent" | "classifier" | "tool" | "code" | "workflow"
    ) {
        if node.kind == "agent" {
            rows.push(pair(t!("workflow.role").to_string(), agent_role(f)));
        }
        if matches!(node.kind.as_str(), "agent" | "classifier") {
            let profile = &f["launch"]["profile"];
            let model = profile["modelId"]
                .as_str()
                .or_else(|| profile["id"].as_str())
                .or_else(|| f["model"]["modelId"].as_str())
                .or_else(|| f["model"].as_str())
                .map(str::to_owned)
                .unwrap_or_else(|| t!("workflow.inherit").to_string());
            rows.push(pair(t!("workflow.model").to_string(), model));
        }
        rows.push(pair(
            t!("workflow.failure").to_string(),
            if retries > 0 {
                t!("workflow.retries", count = retries).to_string()
            } else {
                t!("workflow.no_retry").to_string()
            },
        ));
    }
    match node.kind.as_str() {
        "agent" => {
            let mapping = node
                .mapping
                .map(|idx| &doc.nodes[idx].fields["mapConfig"]["prompt"]);
            let instruction = mapping.filter(|v| !v.is_null()).map(source).or_else(|| {
                f["metadata"]["instruction"]
                    .as_str()
                    .or_else(|| f["description"].as_str())
                    .map(str::to_owned)
            });
            if let Some(text) = instruction {
                rows.push(details(t!("workflow.instruction").to_string(), text));
            }
            let tools = agent_tools(f);
            if !tools.is_empty() {
                rows.push(parameter(
                    t!("workflow.tools").to_string(),
                    labeled_icon("package-search", 17., muted, tools),
                ));
            }
            for (key, label) in [
                ("mcpServerIds", "MCP".to_owned()),
                ("skillIds", t!("workflow.skills").to_string()),
            ] {
                if let Some(list) = f["launch"][key].as_array().filter(|a| !a.is_empty()) {
                    rows.push(details(
                        label,
                        list.iter().map(scalar).collect::<Vec<_>>().join(", "),
                    ));
                }
            }
        }
        "classifier" if f["questions"].is_object() => {
            if let Some(q) = f["questions"].as_object() {
                for (key, v) in q {
                    rows.push(details(key.clone(), scalar(&v["instructions"])));
                    if let Some(options) = v["criteria"].as_object() {
                        for (name, rule) in options {
                            rows.push(pair(name.clone(), scalar(rule)));
                        }
                    }
                }
            }
        }
        "workflow" | "classifier" => {
            let key = if node.kind == "workflow" {
                "workflowId"
            } else {
                "classifierId"
            };
            let version = f["revision"]
                .as_i64()
                .map(|rev| t!("workflow.version", version = rev).to_string());
            rows.push(parameter(
                kind(node).1,
                v_flex()
                    .gap_1()
                    .child(div().font_weight(FontWeight::MEDIUM).child(scalar(&f[key])))
                    .children(version),
            ));
        }
        "tool" => {
            rows.push(pair(t!("workflow.tool").to_string(), scalar(&f["toolId"])));
            if !access(f).is_empty() {
                rows.push(pair(t!("workflow.access").to_string(), access(f)));
            }
            if let Some(q) = f["approval"]["question"].as_str() {
                rows.push(details(t!("workflow.approval").to_string(), q.to_owned()));
            }
        }
        "input" if node.is_message() => {
            rows.push(pair(
                t!("workflow.input").to_string(),
                scalar(&f["question"]),
            ));
            let mut content = Vec::new();
            if let Some(lead) = f["description"].as_str().filter(|s| !s.is_empty()) {
                content.push(lead.to_owned());
            }
            if let Some(binding) = doc
                .bindings
                .iter()
                .find(|b| b.target == id && b.to == "messagePath")
            {
                let origin = &doc.nodes[binding.source];
                let name = if origin.kind == "start" {
                    boundary(origin).0
                } else {
                    origin.title.clone()
                };
                content.push(if binding.from.is_empty() {
                    name
                } else {
                    format!("{name} → {}", message_source(origin, &binding.from, false))
                });
            } else if let Some(path) = f["messagePath"].as_str() {
                content.push(pointer_label(path));
            }
            if !content.is_empty() {
                rows.push(details(
                    t!("workflow.content").to_string(),
                    content.join("\n\n"),
                ));
            }
            // Inert copies of the timeline's wrapped ghost actions. They must
            // never focus, send a reply or look disabled in the read-only view.
            let labels = f["actions"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v["label"].as_str().map(str::to_owned))
                .chain(std::iter::once(format!("{}…", t!("approval.answer"))));
            rows.push(parameter(
                t!("workflow.actions").to_string(),
                h_flex().flex_wrap().gap_2().children(labels.map(|label| {
                    h_flex()
                        .min_h_8()
                        .px_4()
                        .rounded_full()
                        .max_w_full()
                        .items_center()
                        .justify_center()
                        .child(div().min_w_0().whitespace_normal().child(label))
                })),
            ));
            let policy = f["updatePolicy"].as_str().unwrap_or("locked");
            let mode = match policy {
                "append" => t!("workflow.append_report"),
                "replace" => t!("workflow.replace_report"),
                _ => t!("workflow.locked"),
            };
            rows.push(pair(t!("workflow.updates").to_string(), mode.to_string()));
            if let Some(key) = f["messageKey"].as_str() {
                rows.push(pair(t!("workflow.message_key").to_string(), key.to_owned()));
            }
            if policy != "locked" {
                let notify = if let Some(pointer) = f["notifyPath"].as_str() {
                    let field = doc
                        .bindings
                        .iter()
                        .find(|b| b.target == id && b.to == "notifyPath")
                        .map(|b| message_source(&doc.nodes[b.source], pointer, true))
                        .unwrap_or_else(|| pointer_label(pointer));
                    t!("workflow.when_true", field = field).to_string()
                } else if f["notifyOnUpdate"] == true {
                    t!("workflow.each_update").to_string()
                } else {
                    t!("workflow.silent").to_string()
                };
                rows.push(pair(t!("workflow.notify").to_string(), notify));
            }
        }
        "input" => {
            rows.push(pair(
                t!("workflow.input").to_string(),
                scalar(&f["question"]),
            ));
            if let Some(description) = f["description"]
                .as_str()
                .filter(|s| !s.is_empty() && *s != node.title.as_str())
            {
                rows.push(details(
                    t!("workflow.content").to_string(),
                    description.to_owned(),
                ));
            }
            let choices = node.choices();
            let control = if choices.is_some() {
                t!("workflow.single_choice")
            } else if f["control"] == "textarea" {
                t!("workflow.multiline")
            } else {
                t!("workflow.text")
            };
            rows.push(pair(
                t!("workflow.response_type").to_string(),
                control.to_string(),
            ));
            if let Some(options) = choices {
                rows.push(parameter(
                    t!("workflow.options").to_string(),
                    v_flex().gap_3().children(options.iter().map(|value| {
                        let label = value
                            .as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| value.to_string());
                        labeled_icon("circle", 16., muted, label)
                    })),
                ));
            }
        }
        "readMessage" => {
            rows.push(pair(
                t!("workflow.message_key").to_string(),
                scalar(&f["messageKey"]),
            ));
            if let Some(review) = doc
                .nodes
                .iter()
                .find(|n| n.is_message() && n.fields["messageKey"] == f["messageKey"])
            {
                rows.push(pair(
                    t!("workflow.related_step").to_string(),
                    review.title.clone(),
                ));
            }
            rows.push(details(
                t!("workflow.read_which").to_string(),
                t!("workflow.read_pending").to_string(),
            ));
        }
        "mapping" => {
            if let Some(config) = f["mapConfig"].as_object() {
                for (name, v) in config {
                    rows.push(pair(name.clone(), source(v)));
                }
            } else {
                rows.push(pair(t!("workflow.from").to_string(), source(&f["source"])));
            }
        }
        "state" => rows.push(pair(path(&f["path"]), state_action(node, doc))),
        "sleep" => rows.push(pair(kind(node).1, duration(&f["duration"]))),
        "sleepUntil" => {
            let (stamp, zone) = date(&f["date"]);
            rows.push(pair(kind(node).1, format!("{stamp} {zone}")));
        }
        "bail" | "tripwire" => {
            rows.push(details(
                t!("workflow.conditional").to_string(),
                predicate(&f["predicate"]),
            ));
            if let Some(reason) = f["reason"].as_str() {
                rows.push(details(
                    t!("workflow.reason").to_string(),
                    reason.to_owned(),
                ));
            }
        }
        "conditional" | "parallel" | "loop" | "foreach" => {
            let (desc, count) = group_info(id, doc);
            rows.push(parameter(
                kind(node).1,
                v_flex()
                    .gap_1()
                    .child(div().font_weight(FontWeight::MEDIUM).child(count))
                    .when(!desc.is_empty(), |el| el.child(desc)),
            ));
            for &i in &node.children {
                let child = &doc.nodes[i];
                let key = child
                    .predicate
                    .as_ref()
                    .map(branch)
                    .unwrap_or_else(|| kind(child).1);
                rows.push(pair(key, child.title.clone()));
            }
        }
        _ => {}
    }
    rows
}

fn connections(id: usize, doc: &WorkflowGraph, input: bool, muted: Hsla) -> Vec<Div> {
    let node = &doc.nodes[id];
    let f = &node.fields;
    let mut rows = Vec::new();
    let row = |icon: &str, label: String, detail: String| {
        v_flex()
            .flex_none()
            .gap_1()
            .child(labeled_icon(icon, 16., muted, label))
            .child(
                div()
                    .pl_7()
                    .text_xs()
                    .line_height(rems(1.))
                    .text_color(muted)
                    .child(detail),
            )
    };
    let schema = if input {
        &f["inputSchema"]
    } else {
        f.get("resumeSchema").unwrap_or(&f["outputSchema"])
    };
    let fields = schema["properties"].as_object();
    let mut linked = HashSet::new();
    for b in &doc.bindings {
        let (local, other, remote) = if input && b.target == id {
            (&b.to, b.source, &b.from)
        } else if !input && b.source == id {
            (&b.from, b.target, &b.to)
        } else {
            continue;
        };
        let target = &doc.nodes[other];
        let origin = if matches!(target.kind.as_str(), "start" | "end") {
            boundary(target).0
        } else if target.title.is_empty() {
            kind(target).1
        } else {
            target.title.clone()
        };
        if input && node.is_message() && matches!(local.as_str(), "messagePath" | "notifyPath") {
            let notify = local == "notifyPath";
            let key = pointer_label(remote);
            let detail = if remote.is_empty() {
                origin
            } else {
                format!("{origin} / {key}")
            };
            rows.push(row(
                if notify {
                    "toggle-right"
                } else {
                    "text-align-start"
                },
                message_source(target, remote, notify),
                detail,
            ));
            continue;
        }
        // One binding can carry an entire object. Show its individual fields
        // using the declared names and the schema of the source step.
        if input && local.is_empty() && remote.is_empty() {
            let upstream = if target.kind == "start" {
                &target.fields["inputSchema"]
            } else {
                target
                    .fields
                    .get("resumeSchema")
                    .unwrap_or(&target.fields["outputSchema"])
            };
            if let Some(props) = upstream["properties"].as_object().filter(|p| !p.is_empty()) {
                for (key, def) in ordered_fields(target, props) {
                    if let Some((icon, label)) = feedback_field(target, key) {
                        // kind distinguishes clicks from text replies and is
                        // listed on the producer's output and in technical data.
                        if key != "kind" {
                            rows.push(row(icon, label, format!("{origin} / {key}")));
                        }
                        linked.insert(key.as_str());
                        continue;
                    }
                    let field = fields.and_then(|m| m.get(key)).unwrap_or(def);
                    let label = field["title"]
                        .as_str()
                        .or_else(|| def["title"].as_str())
                        .unwrap_or(key);
                    rows.push(row(
                        shape_icon(field),
                        label.to_owned(),
                        format!("{origin} / {key}"),
                    ));
                    linked.insert(key.as_str());
                }
                continue;
            }
        }
        // The result section describes the emitted value. Its consumers
        // are already visible on the data layer.
        if !input && !schema.is_null() {
            continue;
        }
        if input && let Some((icon, label)) = feedback_field(target, remote) {
            let label = if local.is_empty() || local == remote {
                label
            } else {
                local.clone()
            };
            rows.push(row(icon, label, format!("{origin} / {remote}")));
            linked.insert(local.as_str());
            continue;
        }
        let def = fields.and_then(|m| m.get(local)).unwrap_or(schema);
        let label = if !local.is_empty() {
            def["title"].as_str().unwrap_or(local).to_owned()
        } else if input {
            t!("workflow.from").to_string()
        } else {
            t!("workflow.to").to_string()
        };
        let detail = if remote.is_empty() {
            origin
        } else {
            format!("{origin} / {remote}")
        };
        rows.push(row(shape_icon(def), label, detail));
        if input {
            linked.insert(local.as_str());
        }
    }
    if let Some(props) = fields {
        for (name, def) in ordered_fields(node, props) {
            if !input && node.choices().is_some() {
                let detail = if def["type"] == "string" {
                    t!("workflow.text").to_string()
                } else {
                    shape(def)
                };
                rows.push(row(
                    shape_icon(def),
                    t!("workflow.chosen").to_string(),
                    format!("{detail} / {name}"),
                ));
                continue;
            }
            if !input && let Some((icon, label)) = feedback_field(node, name) {
                rows.push(row(icon, label, format!("{} / {name}", shape(def))));
                continue;
            }
            if linked.contains(name.as_str()) {
                continue;
            }
            let reply = node.kind == "agent" && name == "text" && !input;
            let label = if reply {
                t!("workflow.reply").to_string()
            } else {
                def["title"].as_str().unwrap_or(name).to_owned()
            };
            let detail = if label == *name {
                shape(def)
            } else {
                format!("{} / {name}", shape(def))
            };
            rows.push(row(
                if reply { "file-text" } else { shape_icon(def) },
                label,
                detail,
            ));
        }
    } else if !schema.is_null() {
        let reply = !input && node.kind == "agent";
        rows.push(row(
            if reply {
                "file-text"
            } else {
                shape_icon(schema)
            },
            if reply {
                t!("workflow.reply").to_string()
            } else if input {
                t!("workflow.inputs").to_string()
            } else if node.choices().is_some() {
                t!("workflow.chosen").to_string()
            } else {
                t!("workflow.outputs").to_string()
            },
            if node.choices().is_some() && schema["type"] == "string" {
                t!("workflow.text").to_string()
            } else {
                shape(schema)
            },
        ));
    }
    rows
}
