use super::*;
use gpui_kit::{base::Checkbox, component::theme::white};
use pioneer_desktop_foundation::{settings_divider, settings_group};
use pioneer_protocol::gateway_links::{Access, Space};
use std::collections::VecDeque;

#[derive(Clone)]
pub(super) enum Screen {
    Home,
    Published,
    Consumers(Space),
}
#[derive(Default)]
pub(super) struct State {
    pub screen: Option<Screen>,
    pub data: Option<Access>,
    edits: VecDeque<Command>,
    pub(super) error: Option<Problem>,
    failed: Option<(String, bool)>,
    pub(super) closed: bool,
}

impl State {
    pub(super) fn needs_reconnect(&self) -> bool {
        matches!(self.screen, Some(Screen::Home))
            && self.error.is_none()
            && self
                .data
                .as_ref()
                .is_some_and(|d| d.problem == Some(Problem::Unreachable))
    }
}

impl LinksPage {
    pub(super) fn local_name(&self) -> &str {
        self.data.as_ref().map_or("", |d| d.local.name.as_str())
    }

    pub(super) fn access_title(&self, link: &Link) -> (String, &'static str) {
        match &self.access.screen {
            None => (tr("details"), "link-detail"),
            Some(Screen::Home) => (tr("access"), "link-access-home"),
            Some(Screen::Published) => (
                t!("links.access_for", peer = link.peer.name.as_str()).to_string(),
                "link-publish",
            ),
            Some(Screen::Consumers(space)) => (
                format!("{} · {}", space.name, link.peer.name),
                "link-consume",
            ),
        }
    }
    pub(super) fn access_back(&mut self, cx: &mut Context<Self>) {
        self.access.screen = match self.access.screen.take() {
            Some(Screen::Consumers(_) | Screen::Published) => Some(Screen::Home),
            Some(Screen::Home) => None,
            None => {
                self.select(None, cx);
                return;
            }
        };
        self.error = None;
        cx.notify();
    }

    pub(super) fn reload_access(&mut self, cx: &mut Context<Self>) {
        if self
            .pending
            .as_ref()
            .is_some_and(|(_, command, _)| !matches!(command, Command::List))
        {
            return;
        }
        if let Some(link) = self.link() {
            let revision = link.revision.clone();
            self.access.error = None;
            self.access.failed = None;
            self.access.closed = false;
            self.send(Command::Access { revision }, cx);
        }
    }

    pub(super) fn access_entry<I: Into<ElementId>>(
        &self,
        id: I,
        title: String,
        detail: String,
        screen: Screen,
        cx: &mut Context<Self>,
    ) -> impl IntoElement + use<I> {
        let detail = if matches!(screen, Screen::Home) {
            v_flex()
                .gap_1()
                .flex_1()
                .min_w_0()
                .child(div().font_medium().child(title))
                .child(hint(detail, cx))
        } else {
            h_flex()
                .gap_3()
                .flex_1()
                .min_w_0()
                .child(div().flex_1().min_w_0().whitespace_normal().child(title))
                .child(div().text_color(cx.theme().muted_foreground).child(detail))
        };
        h_flex()
            .id(id)
            .w_full()
            .min_h_12()
            .py_3()
            .gap_3()
            .cursor_pointer()
            .text_sm()
            .child(detail)
            .child(
                Icon::new(IconName::ChevronRight)
                    .size_4()
                    .text_color(cx.theme().muted_foreground),
            )
            .on_click(cx.listener(move |p, _, _, cx| {
                p.access.screen = Some(screen.clone());
                if matches!(screen, Screen::Home)
                    && p.access.edits.is_empty()
                    && !p
                        .pending
                        .as_ref()
                        .is_some_and(|(_, cmd, _)| matches!(cmd, Command::ToggleAccess { .. }))
                {
                    p.reload_access(cx);
                }
                cx.notify();
            }))
    }

    fn editing(&self, id: &str, remote: &Option<String>) -> bool {
        self.pending.iter().map(|(_,c,_)|c).chain(&self.access.edits)
            .any(|cmd|matches!(cmd,Command::ToggleAccess{workspace,remote:r,..} if workspace==id && r==remote))
    }

    fn toggle(&mut self, workspace: String, remote: Option<String>, cx: &mut Context<Self>) {
        if self.editing(&workspace, &remote) {
            return;
        }
        let Some(revision) = self.link().map(|l| l.revision.clone()) else {
            return;
        };
        let Some(data) = &mut self.access.data else {
            return;
        };
        if self.access.error != Some(Problem::Conflict) {
            self.access.error = None;
            self.access.failed = None;
        }
        self.access.closed = false;
        let grant = data.grant(&workspace, remote.as_deref()).map(str::to_owned);
        data.update(
            workspace.clone(),
            remote.clone(),
            grant.is_none().then(String::new),
        );
        self.access.edits.push_back(Command::ToggleAccess {
            revision,
            workspace,
            remote,
            grant,
        });
        self.next_edit(cx);
        cx.notify();
    }

    pub(super) fn next_edit(&mut self, cx: &mut Context<Self>) {
        while self.pending.is_none()
            && let Some(command) = self.access.edits.pop_front()
        {
            self.send(command.clone(), cx);
            if self.pending.is_none() {
                self.rollback_access(command);
                self.access.error = self.error.take();
            }
        }
        if self.pending.is_none() && self.access.screen.is_some() && self.access.data.is_none() {
            self.reload_access(cx);
        }
    }
    fn rollback_access(&mut self, command: Command) {
        if let Command::ToggleAccess {
            revision,
            workspace,
            remote,
            grant,
        } = command
            && self.link().is_some_and(|l| l.revision == revision)
            && let Some(data) = &mut self.access.data
        {
            self.access.failed = data
                .local
                .iter()
                .find(|w| w.id == workspace)
                .map(|w| (w.name.clone(), grant.is_none()));
            data.update(workspace, remote, grant);
        }
    }
    pub(super) fn access_failure(
        &mut self,
        command: Command,
        problem: Problem,
        cx: &mut Context<Self>,
    ) {
        match &command {
            Command::ToggleAccess { revision, .. } => {
                if self.link().is_some_and(|link| &link.revision == revision) {
                    self.rollback_access(command);
                    self.access.error = Some(problem);
                }
                self.next_edit(cx);
            }
            Command::Access { revision } => {
                if self.link().is_some_and(|link| &link.revision == revision) {
                    self.access.error = Some(problem);
                } else if self.access.screen.is_some() {
                    self.reload_access(cx);
                }
            }
            _ => self.error = Some(problem),
        }
    }

    fn remote_spaces(&self, data: &Access, peer: &str, cx: &mut Context<Self>) -> Div {
        let mut group = settings_group(cx);
        let state = v_flex()
            .w_full()
            .gap_1()
            .items_center()
            .py_6()
            .text_sm()
            .text_center();
        match data.problem {
            Some(Problem::Unreachable) => {
                return group.child(
                    state
                        .child(t!("links.access_offline", peer = peer).to_string())
                        .child(hint(tr("access_reconnect"), cx)),
                );
            }
            Some(Problem::Incompatible) => {
                return group.child(
                    state
                        .child(t!("links.access_upgrade", peer = peer).to_string())
                        .child(hint(tr("access_version"), cx)),
                );
            }
            Some(reason) => {
                return group.child(
                    state
                        .child(match reason {
                            Problem::Paused | Problem::Forbidden | Problem::Revoked => {
                                problem(reason)
                            }
                            _ => tr("access_failed"),
                        })
                        .child(
                            ghost("access-retry", "retry")
                                .on_click(cx.listener(|p, _, _, cx| p.reload_access(cx))),
                        ),
                );
            }
            None if data.remote.is_empty() => {
                return group.child(state.child(tr("access_empty")).child(hint(
                    t!("links.access_empty_detail", peer = peer).to_string(),
                    cx,
                )));
            }
            None => {}
        }
        let mut counts = std::collections::HashMap::new();
        for remote in data.grants.iter().filter_map(|g| g.remote.as_deref()) {
            *counts.entry(remote).or_insert(0usize) += 1;
        }
        for (i, space) in data.remote.iter().enumerate() {
            if i > 0 {
                group = group.child(settings_divider(cx));
            }
            group = group.child(
                self.access_entry(
                    ("remote", i),
                    space.name.clone(),
                    t!(
                        "links.access_count",
                        selected = counts.get(space.id.as_str()).copied().unwrap_or_default(),
                        total = data.local.len()
                    )
                    .to_string(),
                    Screen::Consumers(space.clone()),
                    cx,
                ),
            );
        }
        group
    }

    pub(super) fn access_body(&self, link: &Link, cx: &mut Context<Self>) -> Div {
        let mut body = v_flex().w_full().gap_4();
        let peer = link.peer.name.as_str();
        let local = self.local_name();
        let publish = t!("links.access_publish", peer = peer, local = local).to_string();
        let loading = matches!(self.pending, Some((_, Command::Access { .. }, _)));
        let section = |title: String, description: String, cx: &App| {
            v_flex().w_full().gap_4().child(
                v_flex()
                    .gap_1()
                    .child(
                        div()
                            .text_base()
                            .font_semibold()
                            .whitespace_normal()
                            .child(title),
                    )
                    .child(hint(description, cx)),
            )
        };
        let data = self.access.data.as_ref();
        if matches!(self.access.screen, Some(Screen::Home)) {
            let mut own = section(t!("links.access_for", peer = peer).to_string(), publish, cx);
            let mut other = section(
                t!("links.access_to", peer = peer).to_string(),
                t!("links.access_remote", peer = peer, local = local).to_string(),
                cx,
            );
            if let Some(data) = data {
                let count = data.grants.iter().filter(|g| g.remote.is_none()).count();
                own = own.child(
                    settings_group(cx).child(
                        self.access_entry(
                            "access-for",
                            t!("links.access_spaces", local = local).to_string(),
                            t!(
                                "links.access_count",
                                selected = count,
                                total = data.local.len()
                            )
                            .to_string(),
                            Screen::Published,
                            cx,
                        ),
                    ),
                );
                other = other.child(self.remote_spaces(data, peer, cx));
            } else if loading {
                own = own.child(hint(tr("access_loading"), cx));
                other = other.child(hint(tr("access_loading"), cx));
            }
            body = body.child(v_flex().gap_8().child(own).child(other));
        } else if let (Some(screen), Some(data)) = (&self.access.screen, data) {
            let (remote, description) = if let Screen::Consumers(space) = screen {
                if !data.remote.iter().any(|s| s.id == space.id) {
                    return body
                        .child(hint(
                            data.problem
                                .map(problem)
                                .unwrap_or_else(|| tr("access_revoked")),
                            cx,
                        ))
                        .child(
                            ghost("reload-space", "retry")
                                .on_click(cx.listener(|p, _, _, cx| p.reload_access(cx))),
                        );
                }
                (
                    Some(space.id.clone()),
                    t!(
                        "links.access_consumers",
                        local = local,
                        workspace = space.name.as_str(),
                        peer = peer
                    )
                    .to_string(),
                )
            } else {
                (None, publish)
            };
            let mut group = settings_group(cx);
            let selected: std::collections::HashSet<_> = data
                .grants
                .iter()
                .filter(|g| g.remote == remote)
                .map(|g| g.workspace.as_str())
                .collect();
            let summary = h_flex()
                .gap_3()
                .w_full()
                .text_sm()
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .font_semibold()
                        .whitespace_normal()
                        .child(t!("links.access_summary", local = local).to_string()),
                )
                .child(hint(
                    t!(
                        "links.access_selected",
                        selected = selected.len(),
                        total = data.local.len()
                    )
                    .to_string(),
                    cx,
                ));
            if data.local.is_empty() {
                group = group.child(hint(tr("access_no_local"), cx).py_4());
            }
            for (i, space) in data.local.iter().enumerate() {
                if i > 0 {
                    group = group.child(settings_divider(cx));
                }
                let workspace = space.id.clone();
                let remote = remote.clone();
                let checked = selected.contains(workspace.as_str());
                let disabled = loading || self.editing(&workspace, &remote);
                let toggle = cx.listener(move |p, _: &ClickEvent, _, cx| {
                    p.toggle(workspace.clone(), remote.clone(), cx)
                });
                let mark = h_flex()
                    .size_6()
                    .flex_none()
                    .justify_center()
                    .rounded_full()
                    .border_1()
                    .border_color(if checked {
                        cx.theme().blue
                    } else {
                        cx.theme().border
                    })
                    .when(checked, |v| {
                        v.bg(cx.theme().blue)
                            .child(Icon::new(IconName::Check).size_4().text_color(white()))
                    })
                    .when(disabled, |v| v.opacity(0.55));
                group = group.child(
                    Checkbox::new(("link-workspace", i))
                        .accessibility_label(space.name.clone())
                        .checked(checked)
                        .disabled(disabled)
                        .on_change(move |_, event, window, cx| toggle(event, window, cx))
                        .child(
                            h_flex()
                                .w_full()
                                .min_h_12()
                                .py_3()
                                .gap_3()
                                .when(!disabled, |row| row.cursor_pointer())
                                .child(
                                    div()
                                        .flex_1()
                                        .min_w_0()
                                        .text_sm()
                                        .whitespace_normal()
                                        .child(space.name.clone()),
                                )
                                .child(mark),
                        ),
                );
            }
            body = body.child(
                v_flex()
                    .gap_6()
                    .child(hint(description, cx))
                    .child(v_flex().gap_3().child(summary).child(group)),
            );
            if remote.is_none()
                && self.access.closed
                && selected.is_empty()
                && self.access.edits.is_empty()
                && self.pending.is_none()
            {
                body = body.child(hint(
                    t!("links.access_closed", peer = peer, local = local).to_string(),
                    cx,
                ));
            }
        } else if loading {
            body = body.child(hint(tr("access_loading"), cx));
        }
        if let Some(reason) = self.access.error {
            let message = match (reason, &self.access.failed) {
                (Problem::Conflict, _) => tr("access_conflict"),
                (Problem::Forbidden | Problem::Revoked | Problem::Paused, _) => problem(reason),
                (_, Some((workspace, true))) => {
                    t!("links.access_grant_failed", workspace = workspace.as_str()).to_string()
                }
                (_, Some((workspace, false))) => {
                    t!("links.access_save_failed", workspace = workspace.as_str()).to_string()
                }
                _ => tr("access_failed"),
            };
            body = body.child(
                h_flex()
                    .gap_3()
                    .child(
                        div()
                            .text_color(cx.theme().danger)
                            .flex_1()
                            .text_sm()
                            .whitespace_normal()
                            .child(message),
                    )
                    .child(
                        ghost(
                            "refresh-access",
                            if reason == Problem::Conflict {
                                "access_refresh"
                            } else {
                                "retry"
                            },
                        )
                        .on_click(cx.listener(|p, _, _, cx| p.reload_access(cx))),
                    ),
            );
        }
        body
    }
}
