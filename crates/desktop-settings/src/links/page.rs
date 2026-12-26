use super::*;
use crate::{buttons::settings_add_button, view::SETTINGS_CONTENT_MAX_WIDTH_PX};
use gpui_kit::component::menu::{DropdownMenu, PopupMenuItem};
use pioneer_desktop_foundation::{settings_divider, settings_group};
use pioneer_protocol::gateway_links::RouteState;

fn heading(title: String, body: String) -> Div {
    v_flex()
        .min_w_0()
        .flex_1()
        .child(div().text_xl().font_semibold().child(title))
        .child(div().text_sm().opacity(0.6).whitespace_normal().child(body))
}
fn value_row(key: &str, value: String, cx: &App) -> Div {
    h_flex()
        .w_full()
        .justify_between()
        .gap_4()
        .py_3()
        .text_sm()
        .child(
            div()
                .flex_shrink_0()
                .text_color(cx.theme().muted_foreground)
                .child(tr(key)),
        )
        .child(if key == "id" {
            gateway_id_value(value, "copy-peer-id")
        } else {
            div().font_medium().truncate().child(value)
        })
}
fn stamp(unix: u64) -> String {
    chrono::DateTime::from_timestamp(unix as i64, 0)
        .map(|v| {
            v.with_timezone(&chrono::Local)
                .format("%d.%m.%Y, %H:%M")
                .to_string()
        })
        .unwrap_or_default()
}

fn node(machine: &Machine, sub: String, status: Status, local: bool, cx: &App) -> Div {
    let (bg, fg) = if local {
        (cx.theme().foreground, cx.theme().background)
    } else {
        (cx.theme().background, cx.theme().foreground)
    };
    h_flex()
        .h_16()
        .w_full()
        .gap_3()
        .px_4()
        .py_3()
        .bg(bg)
        .text_color(fg)
        .rounded_xl()
        .border_1()
        .border_color(if local { bg } else { cx.theme().border })
        .child(Icon::new(device(machine)).size_5())
        .child(
            v_flex()
                .flex_1()
                .min_w_0()
                .gap_1()
                .child(
                    div()
                        .text_sm()
                        .font_semibold()
                        .truncate()
                        .child(machine.name.clone()),
                )
                .child(
                    h_flex()
                        .gap_2()
                        .child(dot(status, cx))
                        .child(div().text_xs().truncate().opacity(0.8).child(sub)),
                ),
        )
}

impl LinksPage {
    pub(super) fn select(&mut self, id: Option<String>, cx: &mut Context<Self>) {
        self.selected = id;
        self.access.screen = None;
        self.access.data = None;
        self.access.error = None;
        self.order = None;
        self.error = None;
        cx.notify()
    }
    fn map(&self, overview: &Overview, cx: &mut Context<Self>) -> Div {
        // The diagram previews four peers. The list below always includes every peer.
        let count = overview.links.len().min(4);
        let stroke = cx.theme().border;
        let connected = cx.theme().success.opacity(0.65);
        let online: Vec<_> = overview
            .links
            .iter()
            .take(count)
            .map(|l| l.status == Status::Online)
            .collect();
        let background = canvas(
            |_, _, _| (),
            move |bounds, _, window, _| {
                let x = bounds.origin.x;
                let y = bounds.origin.y;
                let w = bounds.size.width;
                let h = bounds.size.height;
                let mut grid = PathBuilder::stroke(px(1.5));
                let mut dx = px(8.);
                while dx < w {
                    let mut dy = px(8.);
                    while dy < h {
                        grid.move_to(point(x + dx, y + dy));
                        grid.line_to(point(x + dx + px(1.5), y + dy));
                        dy += px(16.);
                    }
                    dx += px(16.);
                }
                if let Ok(path) = grid.build() {
                    window.paint_path(path, stroke.opacity(0.65))
                }
                for (i, is_online) in online.iter().enumerate() {
                    let side = if i % 2 == 0 { 0.15 } else { 0.85 };
                    let dest = if count > i % 2 + 2 {
                        if i < 2 { 0.2667 } else { 0.7333 }
                    } else {
                        0.5
                    };
                    let mut path = PathBuilder::stroke(px(1.5));
                    path.move_to(point(x + w * 0.5, y + h * 0.5));
                    let mid = x + w * ((side + 0.5) * 0.5);
                    path.cubic_bezier_to(
                        point(x + w * side, y + h * dest),
                        point(mid, y + h * 0.5),
                        point(mid, y + h * dest),
                    );
                    if let Ok(path) = path.build() {
                        window.paint_path(path, if *is_online { connected } else { stroke })
                    }
                }
            },
        )
        .absolute()
        .inset_0();
        let column =
            |side: usize, cx: &mut Context<Self>| {
                v_flex().w(relative(0.26)).min_w_0().gap_12().children(
                    overview
                        .links
                        .iter()
                        .take(4)
                        .enumerate()
                        .filter(|(i, _)| i % 2 == side)
                        .map(|(i, l)| {
                            let id = l.peer.id.clone();
                            div()
                                .id(("link-map", i))
                                .w_full()
                                .cursor_pointer()
                                .child(node(
                                    &l.peer,
                                    l.active_route
                                        .and_then(|idx| l.routes.get(idx))
                                        .or(l.routes.first())
                                        .map(route_name)
                                        .unwrap_or_else(|| tr("incoming")),
                                    l.status,
                                    false,
                                    cx,
                                ))
                                .on_click(cx.listener(move |page, _, _, cx| {
                                    page.select(Some(id.clone()), cx)
                                }))
                        }),
                )
            };
        h_flex()
            .relative()
            .w_full()
            .h(rems(15.))
            .rounded_lg()
            .overflow_hidden()
            .bg(cx.theme().muted.opacity(0.45))
            .px_10()
            .justify_between()
            .child(background)
            .child(column(0, cx))
            .child(div().w(relative(0.27)).child(node(
                &overview.local,
                tr("here"),
                Status::Online,
                true,
                cx,
            )))
            .child(column(1, cx))
    }
    fn list(&self, cx: &mut Context<Self>) -> Div {
        // In the same small button slot KeyRound spans 13pt and Plus 9pt.
        // Scale about the center to match both the glyph and its label gap.
        const KEY_SCALE: f32 = 9. / 13.;
        let key_icon = Icon::new(IconName::KeyRound)
            .transform(Transformation::scale(size(KEY_SCALE, KEY_SCALE)));
        let mut page = v_flex().w_full().gap_6().child(
            h_flex()
                .w_full()
                .flex_wrap()
                .gap_2()
                .child(heading(
                    tr("title"),
                    self.data
                        .as_ref()
                        .map(|overview| {
                            t!("links.intro_local", local = overview.local.name.as_str())
                                .to_string()
                        })
                        .unwrap_or_else(|| tr("intro")),
                ))
                .child(ghost("create-link-code", "invite").icon(key_icon).on_click(
                    cx.listener(|p, _, w, cx| p.open(Step::Invite, Purpose::Pair, w, cx)),
                ))
                .child(
                    primary("link-gateway", "link")
                        .icon(IconName::Plus)
                        .on_click(
                            cx.listener(|p, _, w, cx| p.open(Step::Form, Purpose::Pair, w, cx)),
                        ),
                ),
        );
        let Some(data) = &self.data else {
            return page.when(self.error.is_none(), |v| v.child(hint(tr("loading"), cx)));
        };
        if data.links.is_empty() {
            return page.child(
                v_flex()
                    .h(rems(15.))
                    .w_full()
                    .gap_3()
                    .items_center()
                    .justify_center()
                    .rounded_lg()
                    .bg(cx.theme().muted.opacity(0.45))
                    .child(Icon::new(IconName::Link2).size_6())
                    .child(div().text_base().font_semibold().child(tr("empty")))
                    .child(hint(tr("empty_hint"), cx)),
            );
        }
        page = page.child(self.map(data, cx));
        let mut group = settings_group(cx);
        for (i, link) in data.links.iter().enumerate() {
            let id = link.peer.id.clone();
            let sub = link
                .active_route
                .and_then(|idx| link.routes.get(idx))
                .or(link.routes.first())
                .map(|route| format!("{}  ·  {}", route_name(route), address(route)))
                .unwrap_or_else(|| tr("incoming"));
            if i > 0 {
                group = group.child(settings_divider(cx))
            }
            group = group.child(
                h_flex()
                    .id(("peer-row", i))
                    .w_full()
                    .py_3()
                    .gap_4()
                    .cursor_pointer()
                    .child(
                        h_flex()
                            .size_10()
                            .flex_none()
                            .justify_center()
                            .rounded_full()
                            .bg(cx.theme().muted)
                            .child(Icon::new(device(&link.peer)).size_5()),
                    )
                    .child(
                        v_flex()
                            .flex_1()
                            .min_w_0()
                            .gap_1()
                            .child(
                                div()
                                    .text_sm()
                                    .font_medium()
                                    .truncate()
                                    .child(link.peer.name.clone()),
                            )
                            .child(hint(sub, cx).truncate()),
                    )
                    .child(
                        h_flex()
                            .gap_2()
                            .child(dot(link.status, cx))
                            .child(hint(status_name(link.status), cx)),
                    )
                    .child(Icon::new(IconName::ChevronRight).size_4().opacity(0.6))
                    .on_click(cx.listener(move |p, _, _, cx| p.select(Some(id.clone()), cx))),
            );
        }
        let connected = data
            .links
            .iter()
            .filter(|link| link.status == Status::Online)
            .count();
        page.child(
            v_flex()
                .gap_3()
                .child(
                    h_flex()
                        .justify_between()
                        .child(div().font_semibold().text_base().child(tr("all_peers")))
                        .child(hint(
                            t!(
                                "links.connected_count",
                                selected = connected,
                                total = data.links.len()
                            )
                            .to_string(),
                            cx,
                        )),
                )
                .child(group),
        )
    }

    fn details(&self, link: &Link, cx: &mut Context<Self>) -> Div {
        let peer_id = link.peer.id.clone();
        let rev = link.revision.clone();
        let paused = link.paused;
        let revoked = link.status == Status::Revoked;
        let mut page = v_flex().gap_6().w_full().child(
            h_flex()
                .rounded_lg()
                .p_4()
                .gap_4()
                .bg(cx.theme().muted)
                .child(
                    h_flex()
                        .size_12()
                        .rounded_full()
                        .bg(cx.theme().background)
                        .justify_center()
                        .child(Icon::new(device(&link.peer)).size_6()),
                )
                .child(
                    v_flex()
                        .flex_1()
                        .gap_1()
                        .min_w_0()
                        .child(
                            div()
                                .text_lg()
                                .font_semibold()
                                .truncate()
                                .child(link.peer.name.clone()),
                        )
                        .child(h_flex().gap_2().child(dot(link.status, cx)).child(hint(
                            if !paused && link.status == Status::Paused {
                                tr("peer_paused")
                            } else {
                                let status = status_name(link.status);
                                link.active_route
                                    .and_then(|i| link.routes.get(i))
                                    .map(|route| format!("{status}  ·  {}", route_name(route)))
                                    .unwrap_or(status)
                            },
                            cx,
                        ))),
                )
                .when(!revoked, |head| {
                    head.child(
                        ghost("pause-link", if paused { "resume" } else { "pause" }).on_click(
                            cx.listener(move |p, _, w, cx| {
                                if paused {
                                    p.send(
                                        Command::Pause {
                                            revision: rev.clone(),
                                            paused: false,
                                        },
                                        cx,
                                    )
                                } else {
                                    p.open(Step::Pause, Purpose::Pair, w, cx)
                                }
                            }),
                        ),
                    )
                }),
        );
        let mut info = settings_group(cx)
            .child(value_row("id", peer_id, cx))
            .child(settings_divider(cx))
            .child(value_row(
                "direction",
                if link.status == Status::Online && link.active_route.is_none() {
                    t!("links.incoming_from", peer = link.peer.name.as_str()).to_string()
                } else if link.active_route.is_some() {
                    t!("links.outgoing_from", local = self.local_name()).to_string()
                } else {
                    "—".to_owned()
                },
                cx,
            ))
            .child(settings_divider(cx))
            .child(value_row("created", stamp(link.created), cx));
        if let Some(seen) = link.last_seen
            && link.status != Status::Online
        {
            info = info
                .child(settings_divider(cx))
                .child(value_row("seen", stamp(seen), cx))
        }
        page = page.child(info);
        if !revoked {
            page = page.child(settings_group(cx).child(self.access_entry(
                "link-access",
                tr("access"),
                tr("access_caption"),
                access::Screen::Home,
                cx,
            )));
            page = page.child(self.routes(link, cx));
            if link.status == Status::Offline {
                let revision = link.revision.clone();
                page = page.child(
                    h_flex()
                        .gap_3()
                        .child(Icon::new(IconName::WifiOff).size_5())
                        .child(
                            div()
                                .min_w_0()
                                .flex_1()
                                .whitespace_normal()
                                .text_sm()
                                .child(problem(link.error.unwrap_or(Problem::Unreachable))),
                        )
                        .child(ghost("retry-peer", "retry").on_click(cx.listener(
                            move |p, _, _, cx| {
                                p.send(
                                    Command::Retry {
                                        revision: revision.clone(),
                                    },
                                    cx,
                                )
                            },
                        ))),
                );
            }
        }
        page.child(settings_divider(cx)).child(
            h_flex()
                .gap_4()
                .child(
                    v_flex()
                        .flex_1()
                        .gap_1()
                        .child(div().text_base().font_semibold().child(tr(if revoked {
                            "revoked"
                        } else {
                            "unlink"
                        })))
                        .child(hint(tr("relink_hint"), cx)),
                )
                .child(
                    action_button("unlink", if revoked { "remove" } else { "unlink" })
                        // Keep the transparent Ghost surface and its pressed state.
                        // Only the hover colors come from the Danger variant.
                        .custom(
                            ButtonCustomVariant::new(cx)
                                .foreground(cx.theme().danger)
                                .hover(cx.theme().button_danger_hover)
                                .hover_foreground(cx.theme().button_danger_foreground)
                                .active(cx.theme().button_active),
                        )
                        .active(|style| style.text_color(cx.theme().secondary_foreground))
                        .on_click(
                            cx.listener(|p, _, w, cx| p.open(Step::Unlink, Purpose::Pair, w, cx)),
                        ),
                ),
        )
    }
    fn routes(&self, link: &Link, cx: &mut Context<Self>) -> Div {
        let routes = self.order.as_ref().unwrap_or(&link.routes);
        let editing = self.order.is_some();
        let mut header = h_flex().gap_2().flex_wrap().child(
            v_flex()
                .flex_1()
                .gap_1()
                .child(div().text_base().font_semibold().child(tr("routes")))
                .child(hint(
                    tr(if editing {
                        "drag"
                    } else if routes.is_empty() {
                        "no_routes"
                    } else {
                        "routes_hint"
                    }),
                    cx,
                )),
        );
        if editing {
            let revision = link.revision.clone();
            header = header
                .child(
                    ghost("cancel-order", "cancel").on_click(cx.listener(|p, _, _, cx| {
                        p.order = None;
                        cx.notify()
                    })),
                )
                .child(
                    primary("save-order", "save").on_click(cx.listener(move |p, _, _, cx| {
                        if let Some(routes) = p.order.clone() {
                            p.send(
                                Command::Routes {
                                    revision: revision.clone(),
                                    routes,
                                },
                                cx,
                            )
                        }
                    })),
                );
        } else {
            header =
                header
                    .when(routes.len() > 1, |v| {
                        v.child(ghost("edit-order", "order").on_click(cx.listener(
                            |p, _, _, cx| {
                                p.order = p.link().map(|l| l.routes.clone());
                                cx.notify()
                            },
                        )))
                    })
                    .child(settings_add_button("add-route", tr("add"), cx).on_click(
                        cx.listener(|p, _, w, cx| p.open(Step::Form, Purpose::Add, w, cx)),
                    ));
        }
        let mut group = settings_group(cx);
        if routes.is_empty() {
            group = group.child(
                h_flex()
                    .gap_4()
                    .py_3()
                    .child(Icon::new(IconName::ArrowLeftRight).size_5())
                    .child(hint(tr("reverse"), cx)),
            );
        }
        for (i, r) in routes.iter().enumerate() {
            if i > 0 {
                group = group.child(settings_divider(cx))
            }
            let active = link.active_route == Some(i) && !editing;
            let mut row = h_flex()
                .gap_4()
                .py_3()
                .w_full()
                .child(
                    Icon::new(if editing {
                        IconName::GripVertical
                    } else if r.ssh.is_some() {
                        IconName::Terminal
                    } else {
                        IconName::Globe
                    })
                    .size_5(),
                )
                .child(
                    v_flex()
                        .min_w_0()
                        .flex_1()
                        .gap_1()
                        .child(div().text_sm().font_medium().child(route_name(r)))
                        .child(hint(address(r), cx).truncate()),
                )
                .when(!editing, |row| match link.route_states.get(i) {
                    Some(RouteState::Checking) => row.child(hint(tr("checking_route"), cx)),
                    Some(RouteState::Unavailable) => row.child(hint(tr("route_unavailable"), cx)),
                    _ => row,
                })
                .when(active, |row| {
                    row.child(
                        h_flex()
                            .gap_2()
                            .child(dot(Status::Online, cx))
                            .child(hint(tr("active"), cx)),
                    )
                });
            if editing {
                let drag = GatewayRouteDrag(i, address(r));
                row = row.child(hint(format!("{:02}", i + 1), cx));
                group = group.child(
                    div()
                        .id(("drag-route", i))
                        .cursor_move()
                        .child(row)
                        .on_drag(drag, |d, _, _, cx| cx.new(|_| d.clone()))
                        .on_drop(cx.listener(move |p, drag: &GatewayRouteDrag, _, cx| {
                            if let Some(order) = &mut p.order
                                && drag.0 < order.len()
                                && i < order.len()
                            {
                                let r = order.remove(drag.0);
                                order.insert(i, r);
                                cx.notify()
                            }
                        })),
                );
            } else {
                let page = cx.weak_entity();
                let revision = link.revision.clone();
                group = group.child(
                    row.child(
                        icon_button(("route-menu", i), IconName::Ellipsis, "route_actions")
                            .dropdown_menu_with_anchor(Anchor::TopRight, move |menu, _, _| {
                                let item = |entry: PopupMenuItem, step: Step, purpose: Purpose| {
                                    let page = page.clone();
                                    let revision = revision.clone();
                                    entry.on_click(move |_, window, cx| {
                                        let _ = page.update(cx, |p, cx| {
                                            if p.link().is_some_and(|l| l.revision == revision) {
                                                p.open(step, purpose, window, cx);
                                            } else {
                                                p.error = Some(Problem::Conflict);
                                                cx.notify();
                                            }
                                        });
                                    })
                                };
                                menu.item(item(
                                    PopupMenuItem::new(tr("check"))
                                        .icon(Icon::new(IconName::RefreshCw)),
                                    Step::Check,
                                    Purpose::Test(i),
                                ))
                                .item(item(
                                    PopupMenuItem::new(tr("edit"))
                                        .icon(crate::assets::PioneerIconName::Pen),
                                    Step::Form,
                                    Purpose::Edit(i),
                                ))
                                .item(item(
                                    PopupMenuItem::new(tr("remove_route"))
                                        .icon(crate::assets::PioneerIconName::Trash)
                                        .danger(),
                                    Step::Remove,
                                    Purpose::Edit(i),
                                ))
                            }),
                    ),
                );
            }
        }
        v_flex().gap_4().child(header).child(group)
    }
}
#[derive(Clone)]
struct GatewayRouteDrag(usize, String);
impl Render for GatewayRouteDrag {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .rounded_lg()
            .bg(cx.theme().background)
            .p_3()
            .text_sm()
            .child(self.1.clone())
    }
}
impl Render for LinksPage {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let mut content = if let Some(link) = self.link() {
            if self.access.screen.is_some() {
                self.access_body(link, cx)
            } else {
                self.details(link, cx)
            }
        } else {
            self.list(cx)
        };
        if let Some(error) = self.error
            && self.step.is_none()
        {
            content = content.child(
                h_flex()
                    .gap_3()
                    .child(Icon::new(IconName::Info).size_5())
                    .child(
                        div()
                            .min_w_0()
                            .text_sm()
                            .whitespace_normal()
                            .flex_1()
                            .child(problem(error)),
                    )
                    .child(
                        ghost("reload", "retry").on_click(cx.listener(|p, _, _, cx| {
                            if p.access.screen.is_some() {
                                p.reload_access(cx)
                            } else {
                                p.send(Command::List, cx)
                            }
                        })),
                    ),
            );
        }
        if let Some(link) = self.link() {
            let (title, scroll) = self.access_title(link);
            let header = crate::profile_presentation::settings_detail_header(
                title,
                "links-back",
                false,
                cx.listener(|p, _, _, cx| p.access_back(cx)),
                None,
                cx,
            );
            return crate::profile_presentation::settings_detail_page(
                scroll,
                header,
                content.into_any_element(),
                None,
                SETTINGS_CONTENT_MAX_WIDTH_PX,
                cx,
            );
        }
        v_flex()
            .overflow_y_scrollbar()
            .id("gateway-links-scroll")
            .size_full()
            .min_h_0()
            .p_6()
            .bg(cx.theme().background)
            .child(
                h_flex()
                    .w_full()
                    .justify_center()
                    .child(content.max_w(px(SETTINGS_CONTENT_MAX_WIDTH_PX))),
            )
            .into_any_element()
    }
}
