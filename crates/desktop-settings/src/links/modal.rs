use super::*;

struct Body {
    page: Entity<LinksPage>,
    _observe: Subscription,
}
impl Render for Body {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.page.update(cx, |p, cx| p.body(cx))
    }
}
fn field(key: &str, input: &Entity<InputState>) -> Div {
    v_flex()
        .w_full()
        .gap_2()
        .child(div().text_sm().font_medium().child(tr(key)))
        .child(Input::new(input).w_full().h_9())
}
fn time_left(expires: u64) -> u64 {
    expires.saturating_sub(chrono::Utc::now().timestamp().max(0) as u64)
}
fn note(text: String, cx: &App) -> Div {
    h_flex()
        .w_full()
        .items_center()
        .gap_2()
        .child(
            Icon::new(IconName::Info)
                .size_4()
                .text_color(cx.theme().muted_foreground),
        )
        .child(hint(text, cx).flex_1().min_w_0().whitespace_normal())
}
impl LinksPage {
    pub(super) fn open(
        &mut self,
        step: Step,
        purpose: Purpose,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.step = Some(step);
        self.error = None;
        self.form = Form::default();
        self.pending = None;
        self.purpose = purpose;
        self.inputs = Inputs::new(window, cx);
        if let Some(key) = self.data.as_ref().and_then(|d| d.ssh_keys.first()) {
            self.form.key = key.clone()
        }
        if let Purpose::Edit(i) | Purpose::Test(i) = purpose
            && let Some(l) = self.link().cloned()
            && let Some(route) = l.routes.get(i)
        {
            Inputs::set(&self.inputs.address, &route.address, window, cx);
            if let Some(spec) = &route.ssh {
                self.form.ssh = true;
                self.form.key = spec.key.clone();
                Inputs::set(&self.inputs.server, &spec.server, window, cx);
                Inputs::set(&self.inputs.port, &spec.port.to_string(), window, cx);
            }
            self.form.route = Some(route.clone());
            if matches!(purpose, Purpose::Test(_)) {
                self.send(
                    Command::Check {
                        revision: l.revision,
                        route: route.clone(),
                    },
                    cx,
                )
            }
        }
        if step == Step::Invite {
            self.send(Command::Invite, cx)
        }
        let page = cx.entity();
        let body = cx.new(|cx| Body {
            _observe: cx.observe(&page, |_, _, cx| cx.notify()),
            page: page.clone(),
        });
        self.dialog = Some(window.open_dialog(cx, move |d, _, _| {
            let page = page.clone();
            d.centered()
                .w(px(512.))
                .rounded_2xl()
                .p_6()
                .gap_0()
                .close_button(false)
                .overlay_closable(false)
                .keyboard(false)
                .on_close(move |_, w, cx| page.update(cx, |p, cx| p.clear(w, cx)))
                .child(body.clone())
        }));
        cx.notify()
    }
    fn clear(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.dialog = None;
        self.step = None;
        self.form = Form::default();
        self.inputs = Inputs::new(window, cx);
        self.error = None;
        self.pending = None;
        cx.notify();
    }
    pub(super) fn close(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let dialog = self.dialog.take();
        self.clear(window, cx);
        if let Some(dialog) = dialog {
            window.close_dialog_by_id(dialog, cx)
        }
    }
    fn switch(&mut self, ssh: bool, window: &mut Window, cx: &mut Context<Self>) {
        if ssh != self.form.ssh {
            self.form.ssh = ssh;
            self.form.saved = false;
            self.form.keys = false;
            self.form.fingerprint.clear();
            self.error = None;
            Inputs::set(
                &self.inputs.address,
                if ssh { "127.0.0.1:17878" } else { "" },
                window,
                cx,
            );
            cx.notify()
        }
    }
    fn submit(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let mut address = self.inputs.address.read(cx).value().trim().to_owned();
        let mut code = self.inputs.code.read(cx).value().trim().to_owned();
        let invitation = if code.starts_with("pioneer://link/#") {
            &code
        } else {
            &address
        };
        if let Some((c, base)) = invitation
            .strip_prefix("pioneer://link/#")
            .and_then(|v| v.split_once('/'))
        {
            let pasted_code = c.to_owned();
            if !self.form.ssh || address.is_empty() || address.starts_with("pioneer://link/#") {
                address = base.to_owned();
            }
            code = pasted_code;
            Inputs::set(&self.inputs.address, &address, window, cx);
            Inputs::set(&self.inputs.code, &code, window, cx);
        }
        if self.purpose == Purpose::Pair
            && code
                .chars()
                .filter(|c| !matches!(c, '-' | '–' | ' '))
                .count()
                != 12
        {
            self.error = Some(Problem::InvalidCode);
            cx.notify();
            return;
        }
        let ssh = if self.form.ssh {
            let server = self.inputs.server.read(cx).value().trim().to_owned();
            let port = self.inputs.port.read(cx).value();
            let port = if port.is_empty() {
                22
            } else {
                port.parse::<u16>().unwrap_or_default()
            };
            if self.form.key.is_empty() || server.is_empty() || port == 0 {
                self.error = Some(Problem::Ssh);
                cx.notify();
                return;
            }
            if self.step != Some(Step::Trust) {
                self.send(Command::Fingerprint { server, port }, cx);
                return;
            }
            Some(Ssh {
                server,
                port,
                key: self.form.key.clone(),
                fingerprint: self.form.fingerprint.clone(),
            })
        } else {
            None
        };
        let route = Route { address, ssh };
        self.form.route = Some(route.clone());
        self.form.code = code.clone();
        self.step = Some(Step::Form);
        if self.purpose == Purpose::Pair {
            self.send(Command::Preview { route, code }, cx)
        } else if let Some(link) = self.link() {
            self.send(
                Command::Check {
                    revision: link.revision.clone(),
                    route,
                },
                cx,
            )
        }
    }
    fn save_route(&mut self, delete: bool, cx: &mut Context<Self>) {
        let Some(link) = self.link() else { return };
        let mut routes = link.routes.clone();
        match self.purpose {
            Purpose::Edit(i) if i < routes.len() => {
                if delete {
                    routes.remove(i);
                } else if let Some(r) = self.form.route.clone() {
                    routes[i] = r
                }
            }
            Purpose::Add => {
                if let Some(r) = self.form.route.clone() {
                    routes.push(r)
                }
            }
            _ => return,
        }
        self.send(
            Command::Routes {
                revision: link.revision.clone(),
                routes,
            },
            cx,
        )
    }
    fn confirm(&mut self, step: Step, window: &mut Window, cx: &mut Context<Self>) {
        match step {
            Step::Form | Step::Trust => self.submit(window, cx),
            Step::Invite => {
                if let Some((address, code, expires)) = &self.form.invite
                    && time_left(*expires) > 0
                {
                    copy(format!("pioneer://link/#{code}/{address}"), cx);
                    self.form.copied = true;
                    cx.notify()
                } else {
                    self.send(Command::Invite, cx)
                }
            }
            Step::Confirm => {
                if let (Some(route), Some(peer)) =
                    (self.form.route.clone(), self.form.peer.as_ref())
                {
                    self.send(
                        Command::Pair {
                            route,
                            code: self.form.code.clone(),
                            peer_id: peer.id.clone(),
                        },
                        cx,
                    )
                }
            }
            Step::Done => self.close(window, cx),
            Step::Check if matches!(self.purpose, Purpose::Test(_)) => self.close(window, cx),
            Step::Check => self.save_route(false, cx),
            Step::Remove => self.save_route(true, cx),
            Step::Pause | Step::Unlink => {
                if let Some(link) = self.link() {
                    let revision = link.revision.clone();
                    self.send(
                        if step == Step::Pause {
                            Command::Pause {
                                revision,
                                paused: true,
                            }
                        } else {
                            Command::Unlink { revision }
                        },
                        cx,
                    )
                }
            }
        }
    }
    fn body(&self, cx: &mut Context<Self>) -> AnyElement {
        let Some(step) = self.step else {
            return div().into_any_element();
        };
        let (title, ok) = match step {
            Step::Invite => (
                "invite_title",
                if self
                    .form
                    .invite
                    .as_ref()
                    .is_none_or(|v| time_left(v.2) == 0)
                {
                    "new_code"
                } else if self.form.copied {
                    "copied"
                } else {
                    "copy_invite"
                },
            ),
            Step::Form => (
                match self.purpose {
                    Purpose::Pair => "link",
                    Purpose::Add => "add_route",
                    _ => "edit_route",
                },
                if self.purpose == Purpose::Pair {
                    "next"
                } else {
                    "check"
                },
            ),
            Step::Trust => ("fingerprint", "trust"),
            Step::Confirm => ("pair_title", "pair"),
            Step::Done => ("linked", "done"),
            Step::Check => (
                if self.error.is_some() {
                    "check"
                } else {
                    "checked"
                },
                if matches!(self.purpose, Purpose::Test(_)) {
                    "done"
                } else {
                    "save"
                },
            ),
            Step::Pause => ("pause_title", "pause"),
            Step::Unlink => ("unlink_title", "unlink"),
            Step::Remove => ("delete_route", "remove"),
        };
        let waiting = self.pending.is_some();
        let mut body = v_flex()
            .w_full()
            .gap_4()
            .whitespace_normal()
            .text_sm()
            .child(
                h_flex()
                    .gap_2()
                    .w_full()
                    .justify_between()
                    .child(div().text_lg().font_semibold().child(if waiting {
                        tr("waiting")
                    } else {
                        tr(title)
                    }))
                    .child(
                        icon_button("close-link", IconName::X, "close")
                            .on_click(cx.listener(|p, _, w, cx| p.close(w, cx))),
                    ),
            );
        if waiting {
            return body
                .child(
                    h_flex()
                        .justify_center()
                        .h_24()
                        .child(spinner::Spinner::new()),
                )
                .into_any_element();
        }
        match step {
            Step::Invite => {
                if let Some((base, code, expires)) = &self.form.invite {
                    let time = time_left(*expires);
                    let c = code.clone();
                    let url = base.clone();
                    body = body
                        .child(div().child(tr("invite_hint")))
                        .child(
                            h_flex()
                                .justify_between()
                                .child(div().font_medium().child(tr("code")))
                                .child(hint(
                                    if time == 0 {
                                        tr("expired")
                                    } else {
                                        format!("{} {:02}:{:02}", tr("left"), time / 60, time % 60)
                                    },
                                    cx,
                                )),
                        )
                        .child(
                            h_flex()
                                .rounded_lg()
                                .bg(cx.theme().muted)
                                .px_3()
                                .h_16()
                                .child(
                                    div()
                                        .flex_1()
                                        .text_center()
                                        .font_semibold()
                                        .text_xl()
                                        .child(if time > 0 {
                                            code.clone()
                                        } else {
                                            "•••• – •••• – ••••".into()
                                        }),
                                )
                                .when(time > 0, |v| {
                                    v.child(
                                        icon_button("copy-code", IconName::Copy, "copy")
                                            .on_click(move |_, _, cx| copy(c.clone(), cx)),
                                    )
                                }),
                        )
                        .child(
                            v_flex()
                                .gap_2()
                                .child(div().font_medium().child(tr("address")))
                                .child(
                                    h_flex()
                                        .px_3()
                                        .h_9()
                                        .gap_2()
                                        .border_1()
                                        .border_color(cx.theme().border)
                                        .rounded_md()
                                        .child(div().truncate().flex_1().child(base.clone()))
                                        .child(
                                            icon_button("copy-url", IconName::Copy, "copy")
                                                .on_click(move |_, _, cx| copy(url.clone(), cx)),
                                        ),
                                ),
                        )
                        .child(note(
                            tr(if base.contains("127.0.0.1") || base.contains("[::1]") {
                                "loopback"
                            } else {
                                "once"
                            }),
                            cx,
                        ))
                }
            }
            Step::Form => body = body.child(self.form_fields(cx)),
            Step::Trust => {
                let fp = self.form.fingerprint.clone();
                body = body.child(div().child(tr("verify_key"))).child(
                    h_flex()
                        .p_4()
                        .rounded_lg()
                        .bg(cx.theme().muted)
                        .child(div().flex_1().text_xs().font_medium().child(fp.clone()))
                        .child(
                            icon_button("copy-fp", IconName::Copy, "copy")
                                .on_click(move |_, _, cx| copy(fp.clone(), cx)),
                        ),
                );
            }
            Step::Confirm | Step::Done => {
                if let (Some(data), Some(peer)) = (&self.data, &self.form.peer) {
                    let machine = |m: &Machine| {
                        v_flex()
                            .flex_1()
                            .min_w_0()
                            .items_center()
                            .gap_2()
                            .child(
                                h_flex()
                                    .justify_center()
                                    .rounded_full()
                                    .size_12()
                                    .bg(cx.theme().muted)
                                    .child(Icon::new(device(m)).size_6()),
                            )
                            .child(div().font_medium().truncate().child(m.name.clone()))
                    };
                    body = body.child(
                        h_flex()
                            .gap_4()
                            .py_2()
                            .child(machine(&data.local))
                            .child(
                                Icon::new(if step == Step::Done {
                                    IconName::CircleCheck
                                } else {
                                    IconName::Link2
                                })
                                .size_6(),
                            )
                            .child(machine(peer)),
                    );
                    if step == Step::Confirm
                        && let Some(route) = &self.form.route
                    {
                        let id = peer.id.clone();
                        for (key, value) in [
                            ("route", route_name(route)),
                            ("address", address(route)),
                            ("id", id.clone()),
                        ] {
                            let id = id.clone();
                            body = body.child(
                                h_flex()
                                    .justify_between()
                                    .gap_3()
                                    .w_full()
                                    .child(hint(tr(key), cx).flex_shrink_0())
                                    .child(
                                        div()
                                            .min_w_0()
                                            .flex_1()
                                            .text_right()
                                            .truncate()
                                            .text_sm()
                                            .font_medium()
                                            .child(value),
                                    )
                                    .when(key == "id", |v| {
                                        v.child(
                                            icon_button("copy-dialog-id", IconName::Copy, "copy")
                                                .on_click(move |_, _, cx| copy(id.clone(), cx)),
                                        )
                                    }),
                            )
                        }
                    }
                }
                body = body.child(note(
                    tr(if step == Step::Done {
                        "linked_hint"
                    } else {
                        "pair_hint"
                    }),
                    cx,
                ));
            }
            Step::Check => {
                if let Some(r) = &self.form.route {
                    body = body.child(
                        h_flex()
                            .gap_3()
                            .when(self.error.is_none(), |v| {
                                v.child(
                                    Icon::new(IconName::CircleCheck)
                                        .size_5()
                                        .text_color(cx.theme().success),
                                )
                            })
                            .child(div().flex_1().min_w_0().truncate().child(address(r))),
                    );
                }
            }
            Step::Pause | Step::Remove | Step::Unlink => {
                let subject = if step == Step::Remove {
                    self.form.route.as_ref().map(address)
                } else {
                    self.link().map(|l| l.peer.name.clone())
                };
                body = body
                    .child(div().font_semibold().child(subject.unwrap_or_default()))
                    .child(div().child(tr(match step {
                        Step::Pause => "pause_hint",
                        Step::Remove => "delete_hint",
                        _ => "unlink_hint",
                    })));
            }
        }
        if let Some(p) = self.error {
            body = body.child(
                h_flex()
                    .gap_2()
                    .text_color(cx.theme().danger)
                    .child(Icon::new(IconName::Info).size_4())
                    .child(
                        div()
                            .min_w_0()
                            .flex_1()
                            .whitespace_normal()
                            .text_xs()
                            .child(problem(p)),
                    ),
            )
        }
        body.child(
            h_flex()
                .justify_end()
                .gap_2()
                .pt_2()
                .when(step != Step::Done, |v| {
                    v.child(
                        ghost(
                            "close-dialog",
                            if step == Step::Invite {
                                "close"
                            } else {
                                "cancel"
                            },
                        )
                        .on_click(cx.listener(|p, _, w, cx| p.close(w, cx))),
                    )
                })
                .child(
                    primary("confirm-link", ok)
                        .when(matches!(step, Step::Remove | Step::Unlink), |b| b.danger())
                        .on_click(cx.listener(move |p, _, w, cx| p.confirm(step, w, cx))),
                ),
        )
        .into_any_element()
    }
    fn form_fields(&self, cx: &mut Context<Self>) -> Div {
        let ssh = self.form.ssh;
        let mut form =
            v_flex()
                .gap_4()
                .child(h_flex().rounded_full().p_1().bg(cx.theme().muted).children(
                    [false, true].into_iter().map(|tab| {
                        Button::new(if tab { "tab-ssh" } else { "tab-url" })
                            .small()
                            .ghost()
                            .rounded_full()
                            .h_7()
                            .flex_1()
                            .when(ssh == tab, |v| v.bg(cx.theme().background))
                            .label(if tab { "SSH".into() } else { tr("address") })
                            .on_click(cx.listener(move |p, _, w, cx| p.switch(tab, w, cx)))
                    }),
                ));
        if ssh {
            form = form
                .child(
                    h_flex()
                        .gap_3()
                        .child(
                            div()
                                .flex_1()
                                .child(field("ssh_server", &self.inputs.server)),
                        )
                        .child(div().w_24().child(field("port", &self.inputs.port))),
                )
                .child(
                    v_flex()
                        .gap_2()
                        .child(div().font_medium().child(tr("key")))
                        .child(
                            h_flex()
                                .px_3()
                                .h_9()
                                .gap_2()
                                .rounded_md()
                                .border_1()
                                .border_color(cx.theme().border)
                                .child(Icon::new(IconName::KeyRound).size_4())
                                .child(div().flex_1().truncate().child(self.form.key.clone()))
                                .child(
                                    icon_button("ssh-keys", IconName::ChevronDown, "key").on_click(
                                        cx.listener(|p, _, _, cx| {
                                            p.form.keys = !p.form.keys;
                                            cx.notify()
                                        }),
                                    ),
                                ),
                        ),
                );
            if self.form.key.is_empty() {
                form = form.child(note(tr("no_key"), cx))
            }
            if self.form.keys
                && let Some(data) = &self.data
            {
                form = form.children(data.ssh_keys.iter().enumerate().map(|(i, key)| {
                    let value = key.clone();
                    Button::new(("key", i))
                        .rounded_full()
                        .ghost()
                        .small()
                        .label(value.clone())
                        .on_click(cx.listener(move |p, _, _, cx| {
                            p.form.key = value.clone();
                            p.form.keys = false;
                            cx.notify()
                        }))
                }))
            }
            form = form.child(field("destination", &self.inputs.address))
        } else {
            form = form.child(
                v_flex()
                    .gap_2()
                    .child(div().font_medium().child(tr("enter")))
                    .child(
                        h_flex()
                            .gap_1()
                            .child(
                                div()
                                    .flex_1()
                                    .min_w_0()
                                    .child(Input::new(&self.inputs.address).h_9().w_full()),
                            )
                            .when(!self.saved.is_empty(), |v| {
                                v.child(
                                    icon_button("saved-links", IconName::ChevronDown, "saved")
                                        .on_click(cx.listener(|p, _, _, cx| {
                                            p.form.saved = !p.form.saved;
                                            cx.notify()
                                        })),
                                )
                            }),
                    )
                    .child(hint(tr("url_hint"), cx)),
            );
            if self.form.saved {
                form = form.children(self.saved.iter().enumerate().map(|(i, s)| {
                    let url = s.address.clone();
                    Button::new(("saved", i))
                        .rounded_full()
                        .small()
                        .ghost()
                        .justify_start()
                        .label(format!("{}  ·  {}", s.name, url))
                        .on_click(cx.listener(move |p, _, w, cx| {
                            Inputs::set(&p.inputs.address, &url, w, cx);
                            p.form.saved = false;
                            cx.notify()
                        }))
                }));
            }
        }
        if self.purpose == Purpose::Pair {
            form = form
                .child(
                    v_flex()
                        .gap_2()
                        .child(div().font_medium().child(tr("code")))
                        .child(
                            h_flex()
                                .gap_1()
                                .child(
                                    div()
                                        .flex_1()
                                        .min_w_0()
                                        .child(Input::new(&self.inputs.code).w_full().h_9()),
                                )
                                .child(
                                    icon_button("paste-code", IconName::ClipboardPaste, "paste")
                                        .on_click(cx.listener(|p, _, w, cx| {
                                            if let Some(s) = cx
                                                .read_from_clipboard()
                                                .and_then(|item| item.text())
                                            {
                                                Inputs::set(&p.inputs.code, &s, w, cx)
                                            }
                                        })),
                                ),
                        ),
                )
                .child(note(tr("code_hint"), cx))
                .when(ssh, |form| form.child(note(tr("headless"), cx)));
        }
        form
    }
}
