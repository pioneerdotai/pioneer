//! The Settings page only owns presentation. Both shells dispatch the same
//! connection-bound commands through the shared client's settings worker.
mod access;
mod address;
mod modal;
mod page;
use crate::{binding::SettingsBinding, screen::SettingsConfig};
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    button::*,
    clipboard::Clipboard,
    input::{Input, InputState, OtpState},
    list::ListState,
    scroll::ScrollableElement,
    searchable_list::SearchableListItem,
    select::{Select, SelectState},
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
fn action_button(id: impl Into<ElementId>, key: &str) -> Button {
    Button::new(id)
        .small()
        .rounded_full()
        .h_8()
        .px_4()
        .gap_2()
        .label(tr(key))
}
fn ghost(id: impl Into<ElementId>, key: &str) -> Button {
    action_button(id, key).ghost()
}
fn primary(id: impl Into<ElementId>, key: &str) -> Button {
    action_button(id, key).primary()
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
fn copy_button(id: &'static str, value: impl Into<SharedString>) -> Clipboard {
    Clipboard::new(id)
        .value(value)
        .tooltip(tr("copy"))
        .accessibility_label(tr("copy"))
}

fn gateway_id_value(value: String, copy_id: &'static str) -> Div {
    h_flex()
        .flex_1()
        .min_w_0()
        .justify_end()
        .gap_1()
        .child(
            div()
                .min_w_0()
                .text_sm()
                .font_medium()
                .truncate()
                .child(value.clone()),
        )
        .child(
            // Align the glyph with the text, accounting for the clipboard
            // button's 20px hit target around its 12px icon.
            div()
                .flex_none()
                .relative()
                .top(px(1.))
                .mr(rems(-0.25))
                .child(copy_button(copy_id, value)),
        )
}

const LINK_CODE_SYMBOLS: usize = 12;

/// Match the link invite alphabet. Device activation uses different aliases
/// (notably L → 1) that would corrupt a valid gateway link code.
fn link_code_input(text: &str) -> Option<String> {
    let mut code = String::with_capacity(LINK_CODE_SYMBOLS);
    for c in text.chars() {
        if matches!(c, '-' | '–' | ' ') {
            continue;
        }
        let c = c.to_ascii_uppercase();
        if code.len() == LINK_CODE_SYMBOLS || !"ABCDEFGHJKLMNPQRSTUVWXYZ23456789".contains(c) {
            return None;
        }
        code.push(c);
    }
    Some(code)
}

#[derive(Clone)]
struct SshKey(String);

impl SearchableListItem for SshKey {
    type Value = String;

    fn value(&self) -> &String {
        &self.0
    }

    fn title(&self) -> SharedString {
        self.0.clone().into()
    }

    fn display_title(&self) -> Option<AnyElement> {
        Some(
            h_flex()
                .gap_2()
                .child(Icon::new(IconName::KeyRound).size_4())
                .child(div().flex_1().min_w_0().truncate().child(self.title()))
                .into_any_element(),
        )
    }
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
    copied: bool,
    invite: Option<(String, String, u64)>,
    route: Option<Route>,
    peer: Option<Machine>,
    code: String,
}
struct Inputs {
    address: Entity<InputState>,
    suggestions: Option<Entity<ListState<address::AddressSuggestions>>>,
    code: Entity<OtpState>,
    server: Entity<InputState>,
    port: Entity<InputState>,
    key: Entity<SelectState<Vec<SshKey>>>,
}
impl Inputs {
    fn new(keys: &[String], saved: &[SavedAddress], window: &mut Window, cx: &mut App) -> Self {
        let mut field = |s: &'static str| cx.new(|cx| InputState::new(window, cx).placeholder(s));
        let address = field("https://…");
        Self {
            server: field("user@server"),
            port: field("22"),
            code: cx.new(|cx| OtpState::new(LINK_CODE_SYMBOLS, window, cx)),
            suggestions: (!saved.is_empty()).then(|| {
                let delegate = address::AddressSuggestions::new(address.clone(), saved);
                cx.new(|cx| ListState::new(delegate, window, cx))
            }),
            address,
            key: cx.new(|cx| {
                let first = (!keys.is_empty()).then(|| IndexPath::new(0));
                SelectState::new(
                    keys.iter().cloned().map(SshKey).collect::<Vec<_>>(),
                    first,
                    window,
                    cx,
                )
            }),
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
    access: access::State,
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
                access: Default::default(),
                data: None,
                saved: vec![],
                selected: None,
                pending: None,
                error: None,
                order: None,
                step: None,
                dialog: None,
                form: Form::default(),
                inputs: Inputs::new(&[], &[], window, cx),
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
        if self.step.is_none()
            && self.order.is_none()
            && self.pending.is_none()
            && self.access.screen.is_none()
        {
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
                            if let Some((_, cmd, _)) = page.pending.take() {
                                page.access_failure(cmd, Problem::Unreachable, cx);
                            }
                            cx.notify();
                        }
                        if ticks % 5 == 0
                            && page.step.is_none()
                            && page.order.is_none()
                            && page.pending.is_none()
                            && page.error.is_none()
                        {
                            if page.access.screen.is_none() {
                                page.send(Command::List, cx)
                            } else if page.access.needs_reconnect() {
                                page.reload_access(cx)
                            }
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
            self.access = Default::default();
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
            Reply::Access { access } => {
                if matches!(&cmd,Command::Access{revision} if self.link().is_some_and(|l| &l.revision==revision))
                {
                    self.access.data = Some(access);
                } else if self.access.screen.is_some() {
                    self.reload_access(cx);
                }
            }
            Reply::AccessChanged { grant } => {
                if let Command::ToggleAccess {
                    workspace,
                    remote,
                    revision,
                    ..
                } = cmd
                    && self.link().is_some_and(|l| l.revision == revision)
                    && let Some(data) = &mut self.access.data
                {
                    let unpublished = remote.is_none() && grant.is_none();
                    data.update(workspace, remote, grant);
                    if unpublished && !data.grants.iter().any(|g| g.remote.is_none()) {
                        self.access.closed = true;
                    }
                }
                self.next_edit(cx);
            }
            Reply::Overview { overview } => {
                let previous = self.link().map(|l| l.revision.clone());
                self.data = Some(overview);
                if self.link().map(|l| &l.revision) != previous.as_ref() {
                    self.access = Default::default();
                }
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
            } => {
                Inputs::set(&self.inputs.address, &address, window, cx);
                self.form.copied = false;
                self.form.invite = Some((address, code, expires));
            }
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
                self.access_failure(cmd.clone(), problem, cx);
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
    use super::{Inputs, LinksPage, Purpose, Route, SettingsConfig, Step, kind, tr};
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

    fn links_window(
        cx: &mut TestAppContext,
    ) -> (
        Arc<pioneer_client::core::ClientCore>,
        Entity<LinksPage>,
        &mut gpui_kit::VisualTestContext,
    ) {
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
        (client, view, cx)
    }

    #[gpui_kit::test]
    fn link_dropdowns_commit_the_choice_without_moving_the_dialog(cx: &mut TestAppContext) {
        use gpui_kit::test::{TestQueryExt, TestWindowExt};
        use pioneer_protocol::gateway_links::{Machine, Overview};

        let (client, view, cx) = links_window(cx);
        let url = "https://office.example/";
        view.update_in(cx, |page, window, cx| {
            page.data = Some(Overview {
                local: Machine {
                    id: "a".into(),
                    name: "Local".into(),
                    os: "macos".into(),
                },
                links: vec![],
                ssh_keys: vec!["id_rsa".into(), "id_ed25519".into()],
            });
            page.saved = vec![super::SavedAddress {
                name: "Office".into(),
                address: url.into(),
            }];
            page.open(Step::Form, Purpose::Add, window, cx);
        });
        let before = cx.update(|window, cx| {
            window.render_frame(cx);
            let field = view.read(cx).inputs.address.clone();
            field.update(cx, |input, cx| input.focus(window, cx));
            window.find("confirm-link").bounds()
        });
        cx.simulate_input("OFF");
        cx.run_until_parked();
        let saved = cx.update(|window, cx| {
            window.render_frame(cx);
            assert_eq!(window.find("confirm-link").bounds(), before);
            assert_eq!(window.find_by_label(&tr("enter")).expanded(), Some(true));
            window
                .find_by_label(&format!("Office  ·  {url}"))
                .bounds()
                .center()
        });
        cx.simulate_click(saved, Default::default());
        view.read_with(cx, |page, cx| {
            assert_eq!(page.inputs.address.read(cx).value().as_str(), url)
        });
        cx.update(|window, cx| window.click("tab-ssh", cx));
        let second = cx.update(|window, cx| {
            window.render_frame(cx);
            let before = window.find("confirm-link").bounds();
            assert_eq!(window.find("ssh-keys").value(), Some("id_rsa"));
            window.click("ssh-keys", cx);
            window.render_frame(cx);
            assert_eq!(window.find("confirm-link").bounds(), before);
            window.find_by_label("id_ed25519").bounds().center()
        });
        cx.simulate_click(second, Default::default());
        view.update_in(cx, |page, window, cx| {
            assert_eq!(
                page.inputs
                    .key
                    .read(cx)
                    .selected_value()
                    .map(String::as_str),
                Some("id_ed25519")
            );
            page.close(window, cx);
        });
        client.shutdown();
    }

    #[gpui_kit::test]
    fn saved_addresses_filter_by_name_and_url_without_restricting_the_field(
        cx: &mut TestAppContext,
    ) {
        use gpui_kit::test::{TestQueryExt, TestWindowExt};
        let (client, view, cx) = links_window(cx);
        let field = view.update_in(cx, |page, window, cx| {
            page.saved = vec![
                super::SavedAddress {
                    name: "Office".into(),
                    address: "https://one.example/".into(),
                },
                super::SavedAddress {
                    name: "Home".into(),
                    address: "https://two.example/".into(),
                },
            ];
            page.open(Step::Form, Purpose::Pair, window, cx);
            page.inputs.address.clone()
        });
        cx.update(|window, cx| {
            window.render_frame(cx);
            field.update(cx, |input, cx| input.focus(window, cx));
        });
        for (query, expected) in [
            ("hOm", "https://two.example/"),
            ("one.", "https://one.example/"),
        ] {
            cx.simulate_input(query);
            cx.run_until_parked();
            cx.update(|window, cx| {
                window.render_frame(cx);
                assert_eq!(window.find_all_by_role(gpui_kit::Role::ListItem).len(), 1);
            });
            cx.simulate_keystrokes("down enter");
            cx.run_until_parked();
            assert_eq!(
                field.read_with(cx, |input, _| input.value()).as_str(),
                expected
            );
            cx.update(|window, cx| Inputs::set(&field, "", window, cx));
        }
        let invitation = "pioneer://link/#ABCD-EFGH-JKLM/https://other.example/";
        cx.simulate_input(invitation);
        cx.run_until_parked();
        cx.update(|window, cx| {
            window.render_frame(cx);
            assert_eq!(window.find_by_label(&tr("enter")).expanded(), Some(false));
            assert_eq!(field.read(cx).value().as_str(), invitation);
        });
        view.update_in(cx, |page, window, cx| page.close(window, cx));
        client.shutdown();
    }

    #[gpui_kit::test]
    fn pairing_code_uses_all_twelve_cells_and_survives_switching_to_ssh(cx: &mut TestAppContext) {
        use gpui_kit::test::TestWindowExt;
        let (client, view, cx) = links_window(cx);
        let code = view.update_in(cx, |page, window, cx| {
            page.open(Step::Form, Purpose::Pair, window, cx);
            page.inputs.code.clone()
        });
        cx.update(|window, cx| {
            window.render_frame(cx);
            assert!(window.try_find("paste-code").is_none());
        });
        let bounds = cx.debug_bounds("gateway-code-input").unwrap();
        cx.simulate_click(bounds.center(), Default::default());
        cx.simulate_keystrokes("a 2 0 i o 1 l u b c d 8 k 9 v 7 z");
        let value =
            |cx: &gpui_kit::VisualTestContext| code.read_with(cx, |s, _| s.value().to_string());
        assert_eq!(value(cx), "A2LUBCD8K9V7");
        cx.simulate_keystrokes("backspace 5");
        assert_eq!(value(cx), "A2LUBCD8K9V5");
        cx.update(|window, cx| {
            window.click("tab-ssh", cx);
            window.render_frame(cx);
        });
        assert_eq!(value(cx), "A2LUBCD8K9V5");
        let ssh_bounds = cx.debug_bounds("gateway-code-input").unwrap();
        assert_eq!(bounds.size, ssh_bounds.size);
        cx.simulate_click(ssh_bounds.center(), Default::default());
        let paste = cx.update(|_, cx| {
            if cx.platform_info().is_mac() {
                "cmd-v"
            } else {
                "ctrl-v"
            }
        });
        for text in [" vhle-ye67-224y\n", "VHLE–YE67 224Y", "VHLEYE67224Y"] {
            cx.update(|_, cx| {
                cx.write_to_clipboard(gpui_kit::ClipboardItem::new_string(text.into()))
            });
            cx.simulate_keystrokes(paste);
            assert_eq!(value(cx), "VHLEYE67224Y");
            cx.simulate_keystrokes("backspace");
        }
        cx.simulate_keystrokes("enter");
        view.read_with(cx, |page, _| {
            assert_eq!(page.error, Some(super::Problem::InvalidCode));
            assert!(page.pending.is_none());
        });
        view.update_in(cx, |page, window, cx| page.close(window, cx));
        client.shutdown();
    }

    #[gpui_kit::test]
    fn pairing_invitation_in_address_fills_the_code_and_preserves_the_url(cx: &mut TestAppContext) {
        use gpui_kit::test::TestWindowExt;
        let (client, view, cx) = links_window(cx);
        view.update_in(cx, |page, window, cx| {
            page.open(Step::Form, Purpose::Pair, window, cx);
            Inputs::set(
                &page.inputs.address,
                "pioneer://link/#abcd-efgh-jklm/https://other.example/",
                window,
                cx,
            );
        });
        cx.update(|window, cx| window.click("confirm-link", cx));
        view.update_in(cx, |page, window, cx| {
            assert_eq!(
                page.inputs.address.read(cx).value().as_str(),
                "https://other.example/"
            );
            assert_eq!(page.inputs.code.read(cx).value().as_str(), "ABCDEFGHJKLM");
            assert_eq!(page.form.code, "ABCDEFGHJKLM");
            page.close(window, cx);
        });
        client.shutdown();
    }

    #[gpui_kit::test]
    fn link_invite_copies_full_values_and_hides_expired_code(cx: &mut TestAppContext) {
        use gpui_kit::test::TestWindowExt;
        let (client, view, cx) = links_window(cx);
        let url = format!("https://{}.example/", "x".repeat(60));
        let code = "ABCD-EFGH-JKLM";
        view.update_in(cx, |page, window, cx| {
            page.open(Step::Form, Purpose::Pair, window, cx);
            page.step = Some(Step::Invite);
            page.form.invite = Some((url.clone(), code.into(), u64::MAX));
            Inputs::set(&page.inputs.address, &url, window, cx);
        });
        cx.update(|window, cx| {
            for (id, expected) in [("copy-url", url.as_str()), ("copy-code", code)] {
                window.click(id, cx);
                assert_eq!(
                    cx.read_from_clipboard()
                        .and_then(|item| item.text())
                        .as_deref(),
                    Some(expected)
                );
            }
        });
        view.update(cx, |page, cx| {
            page.form.invite.as_mut().unwrap().2 = 0;
            cx.notify();
        });
        cx.update(|window, cx| {
            window.render_frame(cx);
            assert!(window.try_find("copy-code").is_none());
            assert!(window.find("copy-url").visible());
        });
        view.update_in(cx, |page, window, cx| page.close(window, cx));
        client.shutdown();
    }

    fn overview() -> super::Overview {
        use pioneer_protocol::gateway_links::{Link, Machine, Overview, Status};
        let local = Machine {
            id: "a".into(),
            name: "Mac".into(),
            os: "macos".into(),
        };
        let peer = Machine {
            id: "b".into(),
            name: "Server".into(),
            os: "linux".into(),
        };
        let link = Link {
            peer,
            routes: vec![],
            created: 1,
            last_seen: None,
            status: Status::Online,
            active_route: None,
            route_states: vec![],
            error: None,
            paused: false,
            revision: "r1".into(),
        };
        Overview {
            local,
            links: vec![link],
            ssh_keys: vec![],
        }
    }

    #[gpui_kit::test]
    fn link_details_copy_peer_id_and_keep_the_saved_ssh_identity(cx: &mut TestAppContext) {
        use gpui_kit::test::TestWindowExt;

        let (client, view, cx) = links_window(cx);
        view.update(cx, |page, cx| {
            let mut data = overview();
            data.ssh_keys = vec!["id_rsa".into(), "id_ed25519".into()];
            data.links[0].routes.push(Route {
                address: "127.0.0.1:17878".into(),
                ssh: Some(super::Ssh {
                    server: "user@server".into(),
                    port: 22,
                    key: "id_ed25519".into(),
                    fingerprint: String::new(),
                }),
            });
            page.data = Some(data);
            page.select(Some("b".into()), cx);
        });
        cx.update(|window, cx| {
            window.click("copy-peer-id", cx);
            assert_eq!(
                cx.read_from_clipboard()
                    .and_then(|item| item.text())
                    .as_deref(),
                Some("b")
            );
        });
        view.update_in(cx, |page, window, cx| {
            page.open(Step::Form, Purpose::Edit(0), window, cx);
            assert_eq!(
                page.inputs
                    .key
                    .read(cx)
                    .selected_value()
                    .map(String::as_str),
                Some("id_ed25519")
            );
            page.close(window, cx);
            page.data.as_mut().unwrap().ssh_keys.pop();
            page.open(Step::Form, Purpose::Edit(0), window, cx);
            assert!(page.inputs.key.read(cx).selected_value().is_none());
            page.close(window, cx);
        });
        client.shutdown();
    }

    #[gpui_kit::test]
    fn link_access_returns_one_level_and_preserves_other_choices_on_failure(
        cx: &mut TestAppContext,
    ) {
        use super::access::Screen;
        use pioneer_protocol::gateway_links::*;
        let (client, view, cx) = links_window(cx);
        view.update_in(cx, |page, _, cx| {
            page.data = Some(overview());
            page.select(Some("b".into()), cx);
            assert_eq!(page.access_title(page.link().unwrap()).0, tr("details"));
            let remote = Space {
                id: "p".into(),
                name: "Team".into(),
            };
            let mut data = Access {
                local: (0..25)
                    .map(|i| Space {
                        id: i.to_string(),
                        name: format!("Team {i}"),
                    })
                    .collect(),
                remote: vec![remote.clone()],
                grants: vec![],
                problem: None,
            };
            data.update("0".into(), None, Some("saved".into()));
            data.update("24".into(), Some("p".into()), Some(String::new()));
            page.access.data = Some(data);
            page.access.screen = Some(Screen::Consumers(remote));
            assert_eq!(page.access_title(page.link().unwrap()).0, "Team · Server");
            page.access_failure(
                Command::ToggleAccess {
                    revision: "r1".into(),
                    workspace: "24".into(),
                    remote: Some("p".into()),
                    grant: None,
                },
                Problem::Conflict,
                cx,
            );
            assert_eq!(page.access.error, Some(Problem::Conflict));
            let data = page.access.data.as_ref().unwrap();
            assert_eq!(data.grant("24", Some("p")), None);
            assert_eq!(data.grant("0", None), Some("saved"));
            page.access_back(cx);
            assert!(matches!(page.access.screen, Some(Screen::Home)));
            page.access.screen = Some(Screen::Published);
            assert_eq!(
                page.access_title(page.link().unwrap()).0,
                t!("links.access_for", peer = "Server").to_string()
            );
            page.access_back(cx);
            assert!(matches!(page.access.screen, Some(Screen::Home)));
            page.access.error = None;
            page.access.data.as_mut().unwrap().problem = Some(Problem::Unreachable);
            assert!(page.access.needs_reconnect());
            page.access.data.as_mut().unwrap().problem = Some(Problem::Incompatible);
            assert!(!page.access.needs_reconnect());
            page.access_back(cx);
            assert!(page.access.screen.is_none() && page.link().is_some());
            page.access_back(cx);
            assert!(page.link().is_none() && page.access.data.is_none());
        });
        client.shutdown();
    }

    #[gpui_kit::test]
    fn switching_windows_preserves_the_link_dialog_and_draft(cx: &mut TestAppContext) {
        let (client, view, cx) = links_window(cx);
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
