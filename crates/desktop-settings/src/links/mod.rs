//! The Settings page only owns presentation. Both shells dispatch the same
//! connection-bound commands through the shared client's settings worker.
mod modal;
mod page;
use crate::{binding::SettingsBinding, screen::SettingsConfig};
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    button::*,
    input::{Input, InputState},
    scroll::ScrollableElement,
    theme::ActiveTheme,
    *,
};
use gpui_kit::{prelude::*, *};
use pioneer_client::{
    core::{ClientScope, ClientTransitionOutcome},
    settings::{
        links::{GatewayLinksPublication, SavedAddress},
        runtime::SettingsIntent,
    },
};
use pioneer_protocol::gateway_links::{
    Command, Link, Machine, Overview, Problem, Reply, Route, Ssh, Status,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

fn tr(key: &str) -> String {
    let path = format!("links.{key}");
    t!(&path).to_string()
}
fn problem(p: Problem) -> String {
    let key = match p {
        Problem::Ssh => "ssh_error".to_owned(),
        Problem::Paused => "peer_paused".to_owned(),
        _ => serde_json::to_value(p)
            .ok()
            .and_then(|v| v.as_str().map(str::to_owned))
            .unwrap_or_else(|| "unavailable".to_owned()),
    };
    tr(&key)
}
fn status_name(status: Status) -> String {
    tr(match status {
        Status::Online => "online",
        Status::Connecting => "connecting",
        Status::Paused => "paused",
        Status::Offline => "offline",
        Status::Revoked => "revoked",
    })
}
fn kind(route: &Route) -> &'static str {
    if route.ssh.is_some() {
        return "SSH";
    }
    let Ok(base) = pioneer_protocol::GatewayBaseUrl::parse_presentation(&route.address) else {
        return "direct";
    };
    let url = base.websocket_url();
    let host = url.host_str().unwrap_or_default().trim_end_matches('.');
    if host.ends_with(".ts.net") {
        "Tailscale"
    } else if host.ends_with(".getpioneer.dev") {
        "Pioneer Relay"
    } else if host.ends_with(".local") {
        "local"
    } else if let Ok(ip) = host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
        match ip.to_canonical() {
            std::net::IpAddr::V4(v)
                if v.octets()[0] == 100 && (64..=127).contains(&v.octets()[1]) =>
            {
                "Tailscale"
            }
            std::net::IpAddr::V4(v) if v.is_private() || v.is_link_local() => "local",
            std::net::IpAddr::V6(v) if v.is_unique_local() => "local",
            _ => "direct",
        }
    } else {
        "direct"
    }
}
fn route_name(route: &Route) -> String {
    match kind(route) {
        "direct" => tr("direct"),
        "local" => tr("local"),
        s => s.to_owned(),
    }
}
fn address(route: &Route) -> String {
    route
        .ssh
        .as_ref()
        .map(|ssh| format!("{}:{} → {}", ssh.server, ssh.port, route.address))
        .unwrap_or_else(|| route.address.clone())
}
fn ghost(id: impl Into<ElementId>, key: &str) -> Button {
    Button::new(id)
        .small()
        .ghost()
        .rounded_full()
        .h_8()
        .px_4()
        .gap_2()
        .label(tr(key))
}
fn primary(id: impl Into<ElementId>, key: &str) -> Button {
    Button::new(id)
        .small()
        .primary()
        .rounded_full()
        .h_8()
        .px_4()
        .gap_2()
        .label(tr(key))
}
fn icon_button(id: impl Into<ElementId>, icon: IconName, key: &str) -> Button {
    Button::new(id)
        .small()
        .ghost()
        .rounded_full()
        .size_8()
        .icon(icon)
        .accessibility_label(tr(key))
}
fn hint(text: String, cx: &App) -> Div {
    div()
        .text_xs()
        .whitespace_normal()
        .text_color(cx.theme().muted_foreground)
        .child(text)
}
fn dot(status: Status, cx: &App) -> Div {
    div()
        .size_2()
        .flex_shrink_0()
        .rounded_full()
        .bg(match status {
            Status::Online => cx.theme().success,
            Status::Connecting => cx.theme().warning,
            Status::Paused => cx.theme().muted_foreground,
            _ => cx.theme().danger,
        })
}
fn device(m: &Machine) -> IconName {
    if m.os == "linux" {
        IconName::Server
    } else {
        IconName::Laptop
    }
}
fn copy(value: String, cx: &mut App) {
    cx.write_to_clipboard(ClipboardItem::new_string(value))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    Invite,
    Form,
    Trust,
    Confirm,
    Done,
    Check,
    Pause,
    Remove,
    Unlink,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Purpose {
    Pair,
    Add,
    Edit(usize),
    Test(usize),
}
#[derive(Default)]
struct Form {
    ssh: bool,
    fingerprint: String,
    key: String,
    saved: bool,
    keys: bool,
    copied: bool,
    invite: Option<(String, String, u64)>,
    route: Option<Route>,
    peer: Option<Machine>,
    code: String,
}
struct Inputs {
    address: Entity<InputState>,
    code: Entity<InputState>,
    server: Entity<InputState>,
    port: Entity<InputState>,
}
impl Inputs {
    fn new(window: &mut Window, cx: &mut App) -> Self {
        let mut field = |s: &'static str| cx.new(|cx| InputState::new(window, cx).placeholder(s));
        Self {
            address: field("https://…"),
            code: field("XXXX–XXXX–XXXX"),
            server: field("user@server"),
            port: field("22"),
        }
    }
    fn set(input: &Entity<InputState>, v: &str, window: &mut Window, cx: &mut App) {
        input.update(cx, |s, cx| s.set_value(v.to_owned(), window, cx))
    }
}
pub(crate) struct LinksPage {
    config: SettingsConfig,
    _binding: Arc<SettingsBinding>,
    _task: Task<()>,
    timer: Option<Task<()>>,
    data: Option<Overview>,
    saved: Vec<SavedAddress>,
    selected: Option<String>,
    pending: Option<(String, Command, Instant)>,
    error: Option<Problem>,
    order: Option<Vec<Route>>,
    step: Option<Step>,
    dialog: Option<dialog::DialogId>,
    form: Form,
    inputs: Inputs,
    purpose: Purpose,
    epoch: u64,
    was_allowed: bool,
}
impl LinksPage {
    pub fn new(config: SettingsConfig, window: &mut Window, cx: &mut App) -> Entity<Self> {
        cx.new(|cx| {
            let binding = SettingsBinding::new(
                vec![
                    ClientScope::GatewayLinks,
                    ClientScope::Session,
                    ClientScope::Administration { workspace_id: None },
                ],
                &config.bindings,
            );
            let mut changed = binding.changed.subscribe();
            let handle = window.window_handle();
            let task = cx.spawn(async move |this: WeakEntity<Self>, cx| {
                while changed.changed().await.is_ok() {
                    if handle
                        .update(cx, |_, window, cx| {
                            this.update(cx, |page, cx| page.sync(window, cx))
                        })
                        .is_err()
                    {
                        break;
                    }
                }
            });
            let epoch = config.client.authorization_connection_generation();
            Self {
                config,
                _binding: binding,
                _task: task,
                timer: None,
                data: None,
                saved: vec![],
                selected: None,
                pending: None,
                error: None,
                order: None,
                step: None,
                dialog: None,
                form: Form::default(),
                inputs: Inputs::new(window, cx),
                purpose: Purpose::Pair,
                epoch,
                was_allowed: false,
            }
        })
    }
    pub fn set_active(&mut self, active: bool, cx: &mut Context<Self>) {
        if active == self.timer.is_some() {
            return;
        }
        if !active {
            // Losing window focus only suspends refresh. The dialog may still
            // be open while the user copies an invitation from another app.
            self.timer = None;
            return;
        }
        if self.step.is_none() && self.order.is_none() && self.pending.is_none() {
            self.send(Command::List, cx);
        }
        self.timer = Some(cx.spawn(async move |this: WeakEntity<Self>, cx| {
            let mut ticks = 0;
            loop {
                cx.background_executor().timer(Duration::from_secs(1)).await;
                ticks += 1;
                if this
                    .update(cx, |page, cx| {
                        if page.step == Some(Step::Invite) {
                            cx.notify()
                        }
                        if page
                            .pending
                            .as_ref()
                            .is_some_and(|(_, _, t)| t.elapsed() > Duration::from_secs(32))
                        {
                            page.pending = None;
                            page.error = Some(Problem::Unreachable);
                            cx.notify();
                        }
                        if ticks % 5 == 0
                            && page.step.is_none()
                            && page.order.is_none()
                            && page.pending.is_none()
                            && page.error.is_none()
                        {
                            page.send(Command::List, cx)
                        }
                    })
                    .is_err()
                {
                    break;
                }
            }
        }));
    }
    fn link(&self) -> Option<&Link> {
        let id = self.selected.as_ref()?;
        self.data.as_ref()?.links.iter().find(|l| &l.peer.id == id)
    }
    fn send(&mut self, command: Command, cx: &mut Context<Self>) {
        if self
            .pending
            .as_ref()
            .is_some_and(|(_, cmd, _)| !matches!(cmd, Command::List))
        {
            return;
        }
        let request_id = pioneer_protocol::generate_id(21);
        self.error = None;
        let result = self
            .config
            .client
            .settings_intent(SettingsIntent::GatewayLinks {
                request_id: request_id.clone(),
                command: command.clone(),
            });
        if result.outcome() == ClientTransitionOutcome::Changed {
            self.pending = Some((request_id, command, Instant::now()));
        } else {
            self.pending = None;
            self.error = Some(Problem::Forbidden)
        }
        cx.notify();
    }
    fn sync(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let allowed = self
            .config
            .client
            .authorization_snapshot(None, None)
            .is_some_and(|s| s.global.can_manage_gateway_settings);
        let gained_access = allowed && !self.was_allowed;
        self.was_allowed = allowed;
        if self.epoch != self.config.client.authorization_connection_generation() || !allowed {
            if self.step.is_some() {
                self.close(window, cx)
            }
            self.data = None;
            self.saved.clear();
            self.pending = None;
            self.order = None;
            self.selected = None;
            self.error = Some(Problem::Forbidden);
            self.epoch = self.config.client.authorization_connection_generation();
            if allowed && self.timer.is_some() {
                self.send(Command::List, cx);
            }
            cx.notify();
            return;
        }
        if gained_access && self.data.is_none() && self.timer.is_some() && self.pending.is_none() {
            self.send(Command::List, cx);
            return;
        }
        let Some(publication) = self
            .config
            .client
            .snapshot(&ClientScope::GatewayLinks)
            .and_then(|p| p.typed::<GatewayLinksPublication>())
        else {
            return;
        };
        let reply = publication.payload();
        if !self
            .pending
            .as_ref()
            .is_some_and(|(id, _, _)| *id == reply.request_id)
        {
            return;
        }
        let Some((_, cmd, _)) = self.pending.take() else {
            return;
        };
        match reply.reply.clone() {
            Reply::Overview { overview } => {
                self.data = Some(overview);
                self.saved = reply.saved.clone();
                if self.link().is_none() {
                    self.selected = None
                }
                if matches!(cmd, Command::Pair { .. }) {
                    self.step = Some(Step::Done);
                    self.form.code.clear();
                } else if !matches!(cmd, Command::List) {
                    self.order = None;
                    if self.step.is_some() {
                        self.close(window, cx)
                    }
                }
            }
            Reply::Invitation {
                address,
                code,
                expires,
            } => self.form.invite = Some((address, code, expires)),
            Reply::Fingerprint { fingerprint } => {
                self.form.fingerprint = fingerprint;
                self.step = Some(Step::Trust)
            }
            Reply::Preview { peer } => {
                self.form.peer = Some(peer);
                self.step = Some(Step::Confirm)
            }
            Reply::Checked => self.step = Some(Step::Check),
            Reply::Failed { problem } => {
                self.error = Some(problem);
                if matches!(cmd, Command::Pair { .. } | Command::Preview { .. }) {
                    self.step = Some(Step::Form)
                }
            }
        }
        cx.notify();
    }
}

#[cfg(test)]
mod tests {
    use super::{Inputs, LinksPage, Purpose, Route, SettingsConfig, Step, kind};
    use crate::account::{Native, Registrar};
    use gpui_kit::{Entity, TestAppContext};
    use std::{rc::Rc, sync::Arc};

    #[test]
    fn labels_use_the_parsed_host_not_prefixes_or_ports() {
        for (address, expected) in [
            ("100.64.2.1:17878", "Tailscale"),
            ("100.12.2.3:17878", "direct"),
            ("node.tailnet.ts.net:17878", "Tailscale"),
            ("https://node.getpioneer.dev/", "Pioneer Relay"),
            ("172.20.1.8:17878", "local"),
            ("172.32.1.8:17878", "direct"),
            ("https://node.local.example/", "direct"),
            ("http://mac.local:17878/", "local"),
        ] {
            assert_eq!(
                kind(&Route {
                    address: address.into(),
                    ssh: None
                }),
                expected,
                "{address}"
            );
        }
    }

    #[gpui_kit::test]
    fn switching_windows_preserves_the_link_dialog_and_draft(cx: &mut TestAppContext) {
        cx.update(gpui_kit::init);
        let client = pioneer_client::catalog_test_support::settings_client();
        let config = SettingsConfig {
            client: client.clone(),
            bindings: Arc::new(Registrar(Arc::default())),
            platform: Rc::new(Native),
            avatars: Rc::new(Native),
            photos: Rc::new(Native),
        };
        let (root, cx) = cx.add_window_view(|window, cx| {
            let view = LinksPage::new(config, window, cx);
            gpui_kit::component::Root::new(view, window, cx)
        });
        let view: Entity<LinksPage> =
            root.read_with(cx, |root, _| root.view().clone().downcast().unwrap());
        view.update_in(cx, |page, window, cx| {
            page.set_active(true, cx);
            page.open(Step::Form, Purpose::Pair, window, cx);
            Inputs::set(&page.inputs.address, "192.168.1.12:17878", window, cx);
            page.set_active(false, cx);
            assert!(page.timer.is_none());
            page.set_active(true, cx);
            assert!(page.step == Some(Step::Form));
            assert!(page.dialog.is_some());
            assert_eq!(
                page.inputs.address.read(cx).value().as_str(),
                "192.168.1.12:17878"
            );
            assert!(page.pending.is_none());
            page.close(window, cx);
            page.set_active(false, cx);
            assert!(page.dialog.is_none());
        });
        client.shutdown();
    }
}
