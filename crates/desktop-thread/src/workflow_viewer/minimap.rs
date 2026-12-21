//! Project the read-only selection without enabling gpui-flow's editor selection.
use super::*;
use std::{cell::Cell, rc::Rc};

const W: f32 = 174.;
const H: f32 = 112.;

#[derive(Clone, Copy, Default)]
struct Projection {
    origin: Point<Pixels>,
    scale: f32,
}

impl Viewer {
    fn pan_map(&self, map: Projection, at: Point<Pixels>, cx: &mut Context<Self>) {
        if map.scale <= 0. {
            return;
        }
        self.state.update(cx, |state, cx| {
            if let Some((w, h)) = state.canvas_size() {
                let delta = at - map.origin;
                state.set_center(
                    f32::from(delta.x) / map.scale,
                    f32::from(delta.y) / map.scale,
                    w,
                    h,
                );
                cx.notify();
            }
        });
    }

    pub(super) fn minimap(&self, cx: &mut Context<Self>) -> Div {
        let map = Rc::new(Cell::new(Projection::default()));
        let click = map.clone();
        let drag = map.clone();
        let state = self.state.clone();
        let selected = self.selected;
        let theme = cx.theme();
        let ink = theme.foreground.opacity(0.42);
        let border = theme.border;
        let bg = if theme.mode.is_dark() {
            theme.popover
        } else {
            theme.background
        };
        let blue: Hsla = rgb(0x1071ff).into();
        div()
            .w(px(W))
            .h(px(H))
            .rounded_lg()
            .bg(bg)
            .shadow(nodes::shadows(1., cx))
            .border_1()
            .border_color(border)
            .overflow_hidden()
            .cursor_pointer()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(move |this, event: &MouseDownEvent, _, cx| {
                    cx.stop_propagation();
                    this.map_drag = true;
                    this.pan_map(click.get(), event.position, cx);
                }),
            )
            .on_mouse_move(cx.listener(move |this, event: &MouseMoveEvent, _, cx| {
                if this.map_drag && event.pressed_button == Some(MouseButton::Left) {
                    this.pan_map(drag.get(), event.position, cx);
                }
            }))
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(|this, _, _, _| this.map_drag = false),
            )
            .on_mouse_up_out(
                MouseButton::Left,
                cx.listener(|this, _, _, _| this.map_drag = false),
            )
            .child(
                canvas(
                    |_, _, _| (),
                    move |bounds, _, window, cx| {
                        let state = state.read(cx);
                        let Some((x0, y0, x1, y1)) = state.visible_nodes_bounds(false) else {
                            return;
                        };
                        let scale =
                            ((W - 28.) / (x1 - x0).max(1.)).min((H - 24.) / (y1 - y0).max(1.));
                        let origin = bounds.origin
                            + point(
                                px((W - (x0 + x1) * scale) * 0.5),
                                px((H - (y0 + y1) * scale) * 0.5),
                            );
                        map.set(Projection { origin, scale });
                        let rect = |x: f32, y: f32, w: f32, h: f32| {
                            Bounds::new(
                                origin + point(px(x * scale), px(y * scale)),
                                size(px((w * scale).max(2.)), px((h * scale).max(1.5))),
                            )
                        };
                        // Draw the same branch structure beneath the miniature cards.
                        let wire = cx.theme().foreground.opacity(0.24);
                        for edge in &state.edges {
                            let (Some(a), Some(b)) =
                                (state.get_node(&edge.source), state.get_node(&edge.target))
                            else {
                                continue;
                            };
                            if a.hidden
                                || b.hidden
                                || a.id.starts_with("feedback-")
                                || b.id.starts_with("feedback-")
                            {
                                continue;
                            }
                            let (width, height) = a.dimensions();
                            let x = a.position.x + width * 0.5;
                            let y = a.position.y + height;
                            let target_x = b.position.x + b.dimensions().0 * 0.5;
                            let target_y = b.position.y;
                            let middle = (y + target_y) * 0.5;
                            let line = |x: f32, y: f32, w: f32, h: f32| {
                                Bounds::new(
                                    origin + point(px(x * scale), px(y * scale)),
                                    size(px((w * scale).max(1.)), px((h * scale).max(1.))),
                                )
                            };
                            window.paint_quad(fill(
                                line(x, y.min(middle), 0., (y - middle).abs()),
                                wire,
                            ));
                            if (x - target_x).abs() > 0.1 {
                                window.paint_quad(fill(
                                    line(x.min(target_x), middle, (x - target_x).abs(), 0.),
                                    wire,
                                ));
                            }
                            window.paint_quad(fill(
                                line(
                                    target_x,
                                    middle.min(target_y),
                                    0.,
                                    (middle - target_y).abs(),
                                ),
                                wire,
                            ));
                        }
                        for n in &state.nodes {
                            if n.hidden
                                || n.id.starts_with("join-")
                                || n.id.starts_with("feedback-")
                            {
                                continue;
                            }
                            let (w, h) = n.dimensions();
                            let area = rect(n.position.x, n.position.y, w, h);
                            if n.id.starts_with("frame-") {
                                window.paint_quad(
                                    fill(area, ink.opacity(0.08))
                                        .border_widths(px(1.))
                                        .border_color(border)
                                        .corner_radii(px(3.)),
                                );
                            } else {
                                let active =
                                    selected.is_some_and(|id| n.id.parse::<usize>() == Ok(id));
                                window.paint_quad(
                                    fill(area, if active { blue } else { ink })
                                        .corner_radii(px(1.5)),
                                );
                            }
                        }
                        if let Some((w, h)) = state.canvas_size() {
                            let v = state.viewport;
                            let first = v.screen_to_flow(0., 0.);
                            let (vw, vh) = (w / v.zoom, h / v.zoom);
                            if first.x > x0
                                || first.y > y0
                                || first.x + vw < x1
                                || first.y + vh < y1
                            {
                                window.paint_quad(
                                    fill(rect(first.x, first.y, vw, vh), blue.opacity(0.07))
                                        .border_color(blue.opacity(0.65))
                                        .border_widths(px(1.)),
                                );
                            } else {
                                // At fit zoom the viewport covers the entire map.
                                let frame = Bounds::new(
                                    bounds.origin + point(px(12.), px(8.)),
                                    size(px(W - 24.), px(H - 16.)),
                                );
                                window.paint_quad(
                                    fill(frame, ink.opacity(0.05))
                                        .corner_radii(px(4.))
                                        .border_color(border)
                                        .border_widths(px(1.)),
                                );
                            }
                        }
                    },
                )
                .size_full(),
            )
    }
}
