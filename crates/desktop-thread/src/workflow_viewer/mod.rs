//! Window-local, read-only view over a pinned workflow. The thread stays mounted.
mod captions;
mod details;
mod inspector;
mod layout;
mod minimap;
mod nodes;
mod schedules;

use crate::{
    buttons::header_button,
    header::{header_picker_menu, header_picker_row},
    media_file::{CloseFileViewer, FileViewerControls},
    screen::{ThreadScreenEvent, TimelineView},
};
use gpui_flow::{BackgroundPattern, FlowGraph, FlowState};
use gpui_kit::{
    component::{
        Disableable, Icon,
        button::{Button, ButtonVariants},
        h_flex,
        menu::{DropdownMenu, PopupMenuItem},
        theme::ActiveTheme,
        v_flex,
    },
    prelude::*,
    *,
};
use pioneer_client::{
    core::ClientCore,
    workflows::{WorkflowGraph, WorkflowRead},
};
use std::{collections::HashSet, sync::Arc};

impl TimelineView {
    pub(crate) fn open_workflow(
        &mut self,
        workflow: String,
        revision: i64,
        cx: &mut Context<Self>,
    ) {
        if !self.thread_timeline_view_state.visible {
            return;
        }
        let Some(workspace) = self.thread_workspace_id(&self.thread_id) else {
            return;
        };
        let read = WorkflowRead::new(
            &self.client,
            workspace,
            self.thread_id.clone(),
            workflow,
            revision,
        );
        let controls = cx.new(|_| FileViewerControls {
            embedded_close: true,
            ..Default::default()
        });
        let view =
            cx.new(|cx| Viewer::new(self.client.clone(), read, revision, controls.clone(), cx));
        cx.emit(ThreadScreenEvent::OpenFileViewer(view.into(), controls));
    }
}

struct Viewer {
    controls: Entity<FileViewerControls>,
    client: Arc<ClientCore>,
    read: WorkflowRead,
    loading: Option<Task<()>>,
    revision: i64,
    head: i64,
    document: Option<WorkflowGraph>,
    state: Entity<FlowState>,
    captions: Vec<gpui_flow::edges::PlacedEdgeLabel>,
    graph: Entity<FlowGraph>,
    map_drag: bool,
    selected: Option<usize>,
    collapsed: HashSet<&'static str>,
    folded: HashSet<usize>,
    data: bool,
    pan: bool,
    fit: bool,
    palette: Option<[u32; 4]>,
    previous_canvas_width: Option<f32>,
    _observer: Subscription,
    _theme: Subscription,
}

#[derive(Clone, Copy)]
enum Zoom {
    In,
    Out,
    Reset,
    Fit,
}

fn icon(name: &str) -> Icon {
    Icon::default().path(format!("icons/{name}.svg"))
}

fn action(id: &'static str, image: &'static str, label: String) -> Button {
    Button::new(id)
        .ghost()
        .compact()
        .p_0()
        .size_8()
        .child(icon(image).size_4())
        .tooltip(label.clone())
        .accessibility_label(label)
}

fn close_button(id: &'static str, label: String, cx: &App) -> Button {
    header_button(id)
        .w_7()
        .p_0()
        .tooltip(label.clone())
        .accessibility_label(label)
        .child(icon("x").size_4().text_color(cx.theme().muted_foreground))
}

impl Viewer {
    fn new(
        client: Arc<ClientCore>,
        read: WorkflowRead,
        revision: i64,
        controls: Entity<FileViewerControls>,
        cx: &mut Context<Self>,
    ) -> Self {
        let state = cx.new(|_| FlowState::new(vec![], vec![]));
        let owner = cx.weak_entity();
        let graph = cx.new(|cx| {
            FlowGraph::new(state.clone(), cx)
                .no_node_chrome()
                .quiet_ports()
                .bg_pattern(BackgroundPattern::Dots)
                .default_renderer(move |node, _, cx| {
                    let Some(viewer) = owner.upgrade() else {
                        return div().into_any_element();
                    };
                    viewer.read(cx).node(node, owner.clone(), cx)
                })
        });
        let observer = cx.observe(&state, |this, _, cx| {
            this.graph.update(cx, |_, cx| cx.notify());
            cx.notify();
        });
        let mut viewer = Self {
            controls,
            client,
            read,
            loading: None,
            revision,
            head: 0,
            document: None,
            state,
            graph,
            captions: Vec::new(),
            map_drag: false,
            selected: None,
            collapsed: HashSet::new(),
            folded: HashSet::new(),
            data: false,
            pan: false,
            fit: false,
            palette: None,
            previous_canvas_width: None,
            _observer: observer,
            _theme: cx.observe_global::<gpui_kit::component::Theme>(Self::sync_theme),
        };
        viewer.sync_theme(cx);
        viewer.load(revision, cx);
        viewer
    }

    fn select(&mut self, id: Option<usize>, cx: &mut Context<Self>) {
        // Rebuilding replaces FlowState, including its last measured canvas.
        // Preserve the viewport center while the inspector opens or closes.
        self.previous_canvas_width = self.state.read(cx).canvas_size().map(|(width, _)| width);
        self.selected = id;
        self.collapsed.clear();
        self.collapsed.insert("technical");
        if let Some(doc) = self.document.as_ref()
            && let Some(id) = id
            && (doc.nodes[id].is_message()
                || doc.nodes[id].kind == "agent"
                    && doc
                        .bindings
                        .iter()
                        .any(|b| b.target == id && doc.nodes[b.source].is_message()))
        {
            self.collapsed.insert("outputs");
        }
        self.rebuild(cx);
    }

    fn load(&mut self, revision: i64, cx: &mut Context<Self>) {
        self.revision = revision;
        self.document = None;
        self.selected = None;
        self.fit = false;
        self.previous_canvas_width = None;
        self.folded.clear();
        let read = self.read.clone();
        let client = self.client.clone();
        self.loading = Some(cx.spawn(async move |view, cx| {
            let loaded = cx
                .background_spawn(async move { read.load(&client, revision) })
                .await;
            let _ = view.update(cx, |this, cx| {
                if this.revision != revision {
                    return;
                }
                this.loading = None;
                if let Ok(doc) = loaded
                    && this.read.current(&this.client)
                {
                    this.head = doc.head_revision;
                    this.document = Some(doc);
                    this.fit = true;
                    this.rebuild(cx);
                }
                cx.notify();
            });
        }));
        cx.notify();
    }

    fn rebuild(&mut self, cx: &mut Context<Self>) {
        let Some(doc) = &self.document else { return };
        let mut next = layout::project(
            doc,
            &self.folded,
            self.data,
            self.selected,
            cx.theme().mode.is_dark(),
        );
        self.captions = captions::project(doc, &mut next, self.data);
        self.state.update(cx, |state, cx| {
            let viewport = state.viewport;
            *state = next;
            state.set_viewport(viewport);
            cx.notify();
        });
        cx.notify();
    }

    fn zoom(&mut self, mode: Zoom, cx: &mut Context<Self>) {
        self.state.update(cx, |s, cx| {
            let Some((w, h)) = s.canvas_size() else {
                return;
            };
            match mode {
                Zoom::In => s.zoom_in(w, h),
                Zoom::Out => s.zoom_out(w, h),
                Zoom::Reset => {
                    let center = s.viewport.screen_to_flow(w / 2., h / 2.);
                    s.viewport.zoom = 1.;
                    s.set_center(center.x, center.y, w, h);
                }
                Zoom::Fit => {
                    let max = s.max_zoom;
                    s.max_zoom = 1.;
                    s.fit_view(32., w, h);
                    s.max_zoom = max;
                }
            }
            cx.notify();
        });
    }

    fn close(&self, cx: &mut Context<Self>) {
        self.controls.update(cx, |_, cx| cx.emit(CloseFileViewer));
    }

    fn header(&self, cx: &mut Context<Self>) -> Div {
        h_flex()
            .flex_none()
            .items_center()
            .pl_4()
            .pr_4()
            .py_2()
            .justify_between()
            .border_b_1()
            .border_color(cx.theme().border)
            .child(self.version_picker(cx))
            .child(
                close_button("close-workflow", t!("workflow.close").to_string(), cx)
                    .on_click(cx.listener(|this, _, _, cx| this.close(cx))),
            )
    }

    fn version_picker(&self, cx: &Context<Self>) -> AnyElement {
        let version = t!("workflow.version", version = self.revision).to_string();
        let head = self.head;
        let current = self.revision;
        let viewer = cx.weak_entity();
        header_button("workflow-version")
            .px_3()
            .disabled(head == 0)
            .accessibility_label(version.clone())
            .child(
                h_flex()
                    .gap_2()
                    .text_sm()
                    .text_color(cx.theme().muted_foreground)
                    .line_height(rems(1.25))
                    .child(div().min_w(rems(4.25)).child(version))
                    .child(icon("chevrons-up-down").size_3p5()),
            )
            .dropdown_menu_with_anchor(Anchor::TopLeft, move |menu, _, _| {
                let mut menu = header_picker_menu(menu);
                for revision in (1..=head).rev() {
                    let label: SharedString = t!("workflow.version", version = revision)
                        .to_string()
                        .into();
                    let viewer = viewer.clone();
                    let selected = revision == current;
                    let row_label = label.clone();
                    menu = menu.item(
                        PopupMenuItem::element(move |window, cx| {
                            header_picker_row(None, row_label.clone(), selected, window, cx)
                        })
                        .accessibility_label(label)
                        .on_click(move |_, _, cx| {
                            if !selected {
                                let _ = viewer.update(cx, |this, cx| this.load(revision, cx));
                            }
                        }),
                    );
                }
                menu
            })
            .into_any_element()
    }

    fn canvas(&self, cx: &mut Context<Self>) -> AnyElement {
        let panel = || {
            h_flex()
                .absolute()
                .left_5()
                .p_1()
                .gap_1()
                .rounded_lg()
                .shadow(nodes::shadows(1., cx))
                // Paint the stroke independently of the 4-unit content inset.
                .child(
                    div()
                        .absolute()
                        .inset_0()
                        .rounded_lg()
                        .border_1()
                        .border_color(cx.theme().border),
                )
                .bg(cx.theme().popover)
                .occlude()
        };
        let mut layers = panel().top_5().items_center();
        let route = icon("route").transform(Transformation::scale(size(-1., 1.)));
        for (data, id, image, label) in [
            (false, "order", route, t!("workflow.order")),
            (true, "data", icon("cable"), t!("workflow.data")),
        ] {
            let selected = self.data == data;
            let color = if selected {
                cx.theme().foreground
            } else {
                cx.theme().muted_foreground
            };
            layers = layers.child(
                Button::new(id)
                    .ghost()
                    .px_4()
                    .h_8()
                    .rounded_md()
                    .toggled(selected)
                    .when(selected, |b| b.bg(cx.theme().muted))
                    .accessibility_label(label.to_string())
                    .child(
                        h_flex()
                            .items_center()
                            .gap_2()
                            .text_xs()
                            .line_height(rems(1.))
                            .font_weight(FontWeight::MEDIUM)
                            .text_color(color)
                            .child(image.size_4().flex_none())
                            .child(label.to_string()),
                    )
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.data = data;
                        this.rebuild(cx);
                    })),
            );
        }
        let mut bar = panel()
            .bottom_5()
            .w(rems(18.25))
            .h(rems(2.625))
            .gap_0()
            .items_center();
        for (pan, id, image, label) in [
            (false, "select", "mouse-pointer-2", t!("workflow.select")),
            (true, "pan", "hand", t!("workflow.pan")),
        ] {
            bar = bar.child(
                action(id, image, label.to_string())
                    .when(!pan, |b| b.size(rems(2.125)).mr_1())
                    .when(self.pan == pan, |b| b.bg(cx.theme().muted))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.pan = pan;
                        this.graph.update(cx, |_, cx| cx.notify());
                        cx.notify();
                    })),
            );
        }
        let zoom = self.state.read(cx).viewport.zoom;
        bar = bar
            .child(div().mx_2().w_px().h_5().bg(cx.theme().border))
            .child(
                action("minus", "minus", t!("workflow.out").to_string())
                    .on_click(cx.listener(|this, _, _, cx| this.zoom(Zoom::Out, cx))),
            )
            .child(
                Button::new("zoom")
                    .ghost()
                    .compact()
                    .p_0()
                    .w(rems(3.75))
                    .child(
                        div()
                            .text_xs()
                            .font_weight(FontWeight::MEDIUM)
                            .child(format!("{:.0} %", zoom * 100.)),
                    )
                    .tooltip(t!("workflow.reset").to_string())
                    .on_click(cx.listener(|this, _, _, cx| this.zoom(Zoom::Reset, cx))),
            )
            .child(
                action("plus", "plus", t!("workflow.in").to_string())
                    .on_click(cx.listener(|this, _, _, cx| this.zoom(Zoom::In, cx))),
            )
            .child(div().mx_2().w_px().h_5().bg(cx.theme().border))
            .child(
                action("fit", "scan", t!("workflow.fit").to_string())
                    .flex_1()
                    .mr_1()
                    .on_click(cx.listener(|this, _, _, cx| this.zoom(Zoom::Fit, cx))),
            );
        div()
            .relative()
            .flex_1()
            .min_w_0()
            .h_full()
            .overflow_hidden()
            // Intercept graph shortcuts only on the canvas. The version menu
            // handles Escape itself while it has focus.
            .child(
                div()
                    .size_full()
                    .capture_key_down(cx.listener(|this, event: &KeyDownEvent, _, cx| {
                        cx.stop_propagation();
                        if event.keystroke.key == "escape" {
                            this.close(cx);
                        }
                    }))
                    .child(self.graph.clone()),
            )
            .children(self.edge_captions(cx))
            .child(layers)
            .child(bar)
            .child(
                div()
                    .absolute()
                    .right_5()
                    .bottom_5()
                    .occlude()
                    .child(self.minimap(cx)),
            )
            .into_any_element()
    }

    fn sync_theme(&mut self, cx: &mut Context<Self>) {
        let theme = cx.theme();
        // gpui-flow takes opaque RGB, so composite the dots over the canvas first.
        let dot_opacity = if theme.mode.is_dark() { 0.14 } else { 0.22 };
        let grid = theme
            .background
            .blend(theme.foreground.opacity(dot_opacity));
        let colors = [
            theme.background,
            grid,
            theme.popover,
            theme.popover.blend(theme.border),
        ]
        .map(|color| u32::from(color.to_rgb()) >> 8);
        if self.palette != Some(colors) {
            self.palette = Some(colors);
            let [bg, grid, card, border] = colors;
            self.graph.update(cx, |graph, cx| {
                graph.set_theme_colors(bg, grid, card, border);
                cx.notify();
            });
            if self.document.is_some() {
                self.rebuild(cx);
            }
        }
    }
}

impl Render for Viewer {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        // Only consume viewport changes once the graph has laid out its canvas.
        if self.previous_canvas_width.is_some() {
            cx.on_next_frame(window, |this, _, cx| {
                let Some(previous_width) = this.previous_canvas_width.take() else {
                    return;
                };
                let selected = this.selected;
                this.state.update(cx, |state, cx| {
                    let Some((w, h)) = state.canvas_size() else {
                        return;
                    };
                    state.viewport.x += (w - previous_width) * 0.5;
                    cx.notify();
                    let Some(id) = selected else { return };
                    let Some(node) = state.get_node(&id.to_string().into()) else {
                        return;
                    };
                    let (x, y) = state.viewport.flow_to_screen(node.position);
                    let (nw, nh) = node.dimensions();
                    let delta = |start: f32, size: f32, limit: f32| {
                        if size + 32. > limit {
                            (limit - size) / 2. - start
                        } else {
                            start.clamp(16., limit - size - 16.) - start
                        }
                    };
                    let z = state.viewport.zoom;
                    state.viewport.x += delta(x, nw * z, w);
                    state.viewport.y += delta(y, nh * z, h);
                });
            });
        }
        if self.fit {
            cx.on_next_frame(window, |this, _, cx| {
                if std::mem::take(&mut this.fit) {
                    this.zoom(Zoom::Fit, cx);
                }
            });
        }
        let body = if self.document.is_some() && self.read.current(&self.client) {
            h_flex()
                .flex_1()
                .min_h_0()
                .w_full()
                .items_stretch()
                .child(self.canvas(cx))
                .when_some(self.selected, |row, id| {
                    row.child(self.inspector(id, window, cx))
                })
                .into_any_element()
        } else {
            v_flex()
                .flex_1()
                .items_center()
                .justify_center()
                .gap_3()
                .text_sm()
                .text_color(cx.theme().muted_foreground)
                .child(if self.loading.is_some() {
                    t!("workflow.loading").to_string()
                } else {
                    t!("workflow.unavailable").to_string()
                })
                .when(
                    self.loading.is_none() && self.read.current(&self.client),
                    |el| {
                        el.child(
                            Button::new("retry")
                                .label(t!("workflow.retry").to_string())
                                .on_click(
                                    cx.listener(|this, _, _, cx| this.load(this.revision, cx)),
                                ),
                        )
                    },
                )
                .into_any_element()
        };
        v_flex()
            .relative()
            .size_full()
            .overflow_hidden()
            .bg(cx.theme().background)
            .text_color(cx.theme().foreground)
            .child(self.header(cx))
            .child(body)
    }
}
