//! Gateway-owned, bidirectional links. Only addresses and credentials are
//! durable. Network availability is always established by a fresh handshake.
mod catalog;
pub use catalog::{Catalog, CatalogSource, Peer, Query, RemoteAgent};
mod tasks;
pub use tasks::TaskSource;
mod session;
mod ssh;
#[cfg(test)]
mod tests;
mod wire;

use pioneer_protocol::{GatewayId, gateway_links::*};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Mutex, Semaphore, watch},
    time::timeout,
};
use wire::{Channel, Frame};
pub use wire::{LIMIT, PATH};
use zeroize::Zeroizing;

pub type Result<T> = std::result::Result<T, Problem>;
const HANDSHAKE: Duration = Duration::from_secs(16);
const MAX_LINKS: usize = 128;
const MAX_ROUTES: usize = 16;
const ALPHABET: &[u8; 32] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

/// Atomic replacement in the installation's private keystore. Implementations
/// must not expose these bytes to any secret listing or client API.
pub trait Vault: Send + Sync + 'static {
    fn load(&self) -> Result<Option<String>>;
    fn save(&self, json: &str) -> Result<()>;
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
fn random(len: usize) -> String {
    (0..len)
        .map(|_| ALPHABET[(rand::random::<u8>() & 31) as usize] as char)
        .collect()
}
fn code(input: &str) -> Result<Zeroizing<String>> {
    let s: String = input
        .chars()
        .filter(|c| !matches!(c, '-' | '–' | ' '))
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if s.len() != 12 || !s.bytes().all(|b| ALPHABET.contains(&b)) {
        return Err(Problem::InvalidCode);
    }
    Ok(Zeroizing::new(s))
}

#[derive(Clone, Serialize, Deserialize)]
struct Record {
    #[serde(default)]
    pairing: String,
    link: Link,
    token: String,
    key: Zeroizing<[u8; 32]>,
    removed: Option<u64>,
    provisional: bool,
}
impl Record {
    fn new(
        peer: Machine,
        token: String,
        key: [u8; 32],
        routes: Vec<Route>,
        provisional: bool,
    ) -> Self {
        Self {
            pairing: random(32),
            token,
            key: Zeroizing::new(key),
            removed: None,
            provisional,
            link: Link {
                peer,
                routes,
                paused: false,
                created: now(),
                last_seen: None,
                status: Status::Offline,
                active_route: None,
                route_states: vec![],
                error: None,
                revision: random(24),
            },
        }
    }
    fn enabled(&self) -> bool {
        !self.link.paused && self.removed.is_none() && self.link.status != Status::Revoked
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Book {
    records: Vec<Record>,
}
impl Book {
    fn insert(&mut self, r: Record) -> Result<()> {
        self.records.retain(|prior| {
            prior.link.status != Status::Revoked || prior.link.peer.id != r.link.peer.id
        });
        if self.records.len() >= MAX_LINKS {
            return Err(Problem::Busy);
        }
        for prior in &self.records {
            if prior.token == r.token
                || (prior.link.peer.id == r.link.peer.id
                    && prior.removed.is_none()
                    && prior.link.status != Status::Revoked)
            {
                return Err(Problem::Duplicate);
            }
        }
        self.records.push(r);
        Ok(())
    }
    fn revision(&self, id: &str) -> Result<&Record> {
        self.records
            .iter()
            .find(|r| r.link.revision == id && r.removed.is_none())
            .ok_or(Problem::Conflict)
    }
    fn token(&self, token: &str) -> Result<&Record> {
        self.records
            .iter()
            .find(|r| r.token == token)
            .ok_or(Problem::WrongGateway)
    }
}

#[derive(Clone)]
struct Invitation {
    code: Zeroizing<String>,
    expires: u64,
}
#[derive(Default)]
struct Presence {
    resources: std::collections::HashSet<u64>,
    tasks: HashMap<u64, (u8, bool, tokio::sync::mpsc::Sender<tasks::Call>)>,
    catalogs: HashMap<u64, tokio::sync::mpsc::Sender<catalog::Call>>,
    connections: HashMap<u64, Option<usize>>,
    seen: Option<u64>,
    error: Option<Problem>,
    checking: Option<usize>,
    unavailable: Vec<usize>,
}
struct State {
    book: Book,
    invite: Option<Invitation>,
    live: HashMap<String, Presence>,
}
pub struct Links {
    task_source: std::sync::OnceLock<Arc<dyn TaskSource>>,
    source: std::sync::OnceLock<Arc<dyn CatalogSource>>,
    catalog_slots: Arc<Semaphore>,
    catalog_budget: Arc<Semaphore>,
    local: Machine,
    vault: Arc<dyn Vault>,
    state: Mutex<State>,
    changes: watch::Sender<bool>,
    handshakes: Arc<Semaphore>,
}

impl Links {
    pub fn machine(id: &GatewayId) -> Machine {
        let name = hostname::get()
            .ok()
            .and_then(|n| n.into_string().ok())
            .filter(|n| !n.is_empty() && n.len() <= 128 && !n.chars().any(char::is_control))
            .unwrap_or_else(|| format!("Gateway {}", &id.as_str()[..6]));
        Machine {
            id: id.as_str().to_owned(),
            name,
            os: std::env::consts::OS.to_owned(),
        }
    }
    pub async fn start(local: Machine, vault: Arc<dyn Vault>) -> Result<Arc<Self>> {
        let store = vault.clone();
        let book = tokio::task::spawn_blocking(move || {
            let mut book = Book::default();
            if let Some(raw) = store.load()? {
                let raw = Zeroizing::new(raw);
                book = serde_json::from_str(&raw).map_err(|_| Problem::Storage)?;
                // Upgrade v1 locally. Neither peer-supplied IDs nor mutable route
                // revisions can identify a particular lifetime of a pairing.
                if book.records.iter().any(|r| r.pairing.is_empty()) {
                    for r in &mut book.records {
                        if r.pairing.is_empty() {
                            r.pairing = random(32);
                        }
                    }
                    store.save(&Zeroizing::new(
                        serde_json::to_string(&book).map_err(|_| Problem::Storage)?,
                    ))?;
                }
            }
            Ok(book)
        })
        .await
        .map_err(|_| Problem::Storage)??;
        let links = Arc::new(Self {
            task_source: Default::default(),
            source: Default::default(),
            catalog_slots: Arc::new(Semaphore::new(32)),
            catalog_budget: Arc::new(Semaphore::new(128 * 1024 * 1024)),
            local,
            vault,
            state: Mutex::new(State {
                book,
                live: HashMap::new(),
                invite: None,
            }),
            handshakes: Arc::new(Semaphore::new(32)),
            changes: watch::channel(false).0,
        });
        let service = links.clone();
        tokio::spawn(async move { service.supervise().await });
        Ok(links)
    }
    pub fn shutdown(&self) {
        self.changes.send_replace(true);
    }
    pub fn reserve(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.handshakes.clone().try_acquire_owned().ok()
    }

    // Mutations run to completion even if the RPC or handshake is cancelled.
    // Publish the new book only after successful atomic persistence.
    async fn change<F>(self: &Arc<Self>, edit: F) -> Result<()>
    where
        F: FnOnce(&mut Book, &mut Option<Invitation>) -> Result<()> + Send + 'static,
    {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut state = this.state.blocking_lock();
            let mut book = state.book.clone();
            book.records.retain(|r| {
                !r.removed
                    .is_some_and(|t| now().saturating_sub(t) > 7 * 86400)
            });
            // Failed writes must never consume a still-valid invitation.
            let mut invite = state.invite.clone();
            edit(&mut book, &mut invite)?;
            for r in &mut book.records {
                if let Some(last) = state.live.get(&r.token).and_then(|p| p.seen) {
                    r.link.last_seen = Some(last);
                }
            }
            let json = Zeroizing::new(serde_json::to_string(&book).map_err(|_| Problem::Storage)?);
            this.vault.save(&json)?;
            // Invalidate observations only after a successful write. A failed
            // edit must leave the current connection and revision intact.
            let State {
                live, book: old, ..
            } = &mut *state;
            live.retain(|token, _| {
                matches!((old.token(token), book.token(token)),
                    (Ok(a), Ok(b)) if a.link.revision == b.link.revision)
            });
            state.book = book;
            state.invite = invite;
            this.changes.send_modify(|_| {});
            Ok(())
        })
        .await
        .map_err(|_| Problem::Storage)?
    }
    async fn overview(&self) -> Reply {
        let ssh_keys = tokio::task::spawn_blocking(ssh::keys)
            .await
            .unwrap_or_default();
        let state = self.state.lock().await;
        let links = state
            .book
            .records
            .iter()
            .filter(|r| r.removed.is_none())
            .map(|r| {
                let mut l = r.link.clone();
                let p = state.live.get(&r.token);
                l.last_seen = p.and_then(|p| p.seen).or(l.last_seen);
                if l.status != Status::Revoked {
                    l.status = if l.paused {
                        Status::Paused
                    } else if let Some(p) = p {
                        l.error = p.error;
                        if !p.connections.is_empty() {
                            l.active_route = p.connections.values().filter_map(|i| *i).min();
                            l.error = None;
                            Status::Online
                        } else if p.error == Some(Problem::Paused) {
                            Status::Paused
                        } else if p.checking.is_some() {
                            Status::Connecting
                        } else {
                            Status::Offline
                        }
                    } else if l.routes.is_empty() {
                        Status::Offline
                    } else {
                        // The new revision is durable but the dialer may not
                        // have run yet. There has been no failed attempt.
                        Status::Connecting
                    };
                }
                l.route_states = (0..l.routes.len())
                    .map(|i| {
                        if matches!(l.status, Status::Paused | Status::Revoked) {
                            RouteState::Idle
                        } else if l.active_route == Some(i) {
                            RouteState::Active
                        } else if p.is_some_and(|p| p.checking == Some(i)) {
                            RouteState::Checking
                        } else if p.is_some_and(|p| p.unavailable.contains(&i)) {
                            RouteState::Unavailable
                        } else {
                            RouteState::Idle
                        }
                    })
                    .collect();
                l
            })
            .collect();
        Reply::Overview {
            overview: Overview {
                local: self.local.clone(),
                links,
                ssh_keys,
            },
        }
    }
    fn validate_peer(&self, peer: &Machine) -> Result<()> {
        if peer.id == self.local.id {
            return Err(Problem::SameGateway);
        }
        if GatewayId::new(&peer.id).is_err()
            || peer.os.len() > 32
            || peer.name.is_empty()
            || peer.name.len() > 128
            || peer
                .name
                .chars()
                .chain(peer.os.chars())
                .any(char::is_control)
        {
            return Err(Problem::Incompatible);
        }
        Ok(())
    }
    async fn identify(&self, ch: &mut Channel) -> Result<Machine> {
        ch.send(Frame::Identify(wire::LinkIdentity {
            machine: self.local.clone(),
            catalog: 1,
            catalog_pages: true,
            model_presentation: true,
            resources: true,
            tasks: u8::from(self.task_source.get().is_some()),
            composer: self.task_source.get().is_some(),
            attached: if self.task_source.get().is_some() {
                2
            } else {
                0
            },
        }))
        .await?;
        let Frame::Identify(peer) = ch.read().await? else {
            return Err(Problem::Incompatible);
        };
        ch.tasks = peer.tasks == 1 && self.task_source.get().is_some();
        ch.composer = ch.tasks && peer.composer;
        ch.attached = if ch.tasks { peer.attached.min(2) } else { 0 };
        ch.catalog = peer.catalog == 1;
        ch.catalog_pages = ch.catalog && peer.catalog_pages;
        ch.model_presentation = ch.catalog && peer.model_presentation;
        ch.resources = ch.catalog && peer.resources;
        self.validate_peer(&peer.machine)?;
        Ok(peer.machine)
    }
    async fn begin(&self, route: &Route, input: &str) -> Result<(Channel, Machine)> {
        let _permit = self.reserve().ok_or(Problem::Busy)?;
        let mut ch = Channel::pair(route, &code(input)?).await?;
        let peer = self.identify(&mut ch).await?;
        if self.state.lock().await.book.records.iter().any(|r| {
            r.removed.is_none() && r.link.status != Status::Revoked && r.link.peer.id == peer.id
        }) {
            return Err(Problem::Duplicate);
        }
        Ok((ch, peer))
    }

    pub async fn execute(self: &Arc<Self>, cmd: Command, address: String) -> Reply {
        match self.run(cmd, address).await {
            Ok(reply) => reply,
            Err(problem) => Reply::Failed { problem },
        }
    }

    async fn run(self: &Arc<Self>, cmd: Command, address: String) -> Result<Reply> {
        match cmd {
            Command::List => {}
            // The authenticated Gateway, not the transport, owns access decisions.
            Command::Access { .. } | Command::ToggleAccess { .. } => {
                return Err(Problem::Forbidden);
            }
            Command::Invite => {
                let raw = random(12);
                let expires = now() + 600;
                let code = format!("{}-{}-{}", &raw[..4], &raw[4..8], &raw[8..]);
                self.state.lock().await.invite = Some(Invitation {
                    code: Zeroizing::new(raw),
                    expires,
                });
                return Ok(Reply::Invitation {
                    code,
                    address,
                    expires,
                });
            }
            Command::Fingerprint { server, port } => {
                let fingerprint = timeout(HANDSHAKE, ssh::fingerprint(&server, port))
                    .await
                    .map_err(|_| Problem::Ssh)??;
                return Ok(Reply::Fingerprint { fingerprint });
            }
            Command::Preview { route, code } => {
                let peer = timeout(HANDSHAKE, async {
                    let (mut channel, peer) = self.begin(&route, &code).await?;
                    channel.send(Frame::Preview).await?;
                    Result::Ok(peer)
                })
                .await
                .map_err(|_| Problem::Unreachable)??;
                return Ok(Reply::Preview { peer });
            }
            Command::Pair {
                route,
                code,
                peer_id,
            } => {
                let (mut ch, peer) = timeout(HANDSHAKE, self.begin(&route, &code))
                    .await
                    .map_err(|_| Problem::Unreachable)??;
                if peer.id != peer_id {
                    return Err(Problem::WrongGateway);
                }
                let key = rand::random();
                let token = random(32);
                let rec = Record::new(peer, token.clone(), key, vec![route], true);
                self.change(move |book, _| book.insert(rec)).await?;
                let result = timeout(Duration::from_secs(8), async {
                    ch.send(Frame::Commit {
                        token: token.clone(),
                        key,
                    })
                    .await?;
                    match ch.read().await? {
                        Frame::Accepted => Ok(()),
                        _ => Err(Problem::Incompatible),
                    }
                })
                .await
                .unwrap_or(Err(Problem::Unreachable));
                if matches!(result, Err(Problem::Unreachable | Problem::Ssh)) {
                    // A lost acknowledgment is ambiguous. Resume with the
                    // persisted key; never replay a consumed invitation.
                    return result.map(|_| Reply::Checked);
                }
                self.change(move |book, _| {
                    if result.is_err() {
                        book.records.retain(|r| r.token != token)
                    } else if let Some(r) = book.records.iter_mut().find(|r| r.token == token) {
                        r.provisional = false;
                        r.link.revision = random(24);
                    }
                    Ok(())
                })
                .await?;
                result?;
            }
            Command::Check { revision, route } => {
                let r = self.state.lock().await.book.revision(&revision)?.clone();
                self.probe(&r, &route).await?;
                return Ok(Reply::Checked);
            }
            Command::Routes { revision, routes } => {
                if routes.len() > MAX_ROUTES {
                    return Err(Problem::Busy);
                }
                let r = self.state.lock().await.book.revision(&revision)?.clone();
                for (i, route) in routes.iter().enumerate() {
                    let base = wire::normalize(route)?;
                    if routes[..i].iter().any(|other| {
                        other.ssh == route.ssh && wire::normalize(other).as_ref() == Ok(&base)
                    }) {
                        return Err(Problem::Duplicate);
                    }
                    if !r.link.routes.contains(route) {
                        self.probe(&r, route).await?
                    }
                }
                self.edit(revision, move |r| r.link.routes = routes).await?;
            }
            Command::Pause { revision, paused } => {
                self.edit(revision, move |r| r.link.paused = paused).await?
            }
            Command::Retry { revision } => self.edit(revision, |_| {}).await?,
            Command::Unlink { revision } => {
                self.change(move |book, _| {
                    let r = book.revision(&revision)?;
                    if r.link.status == Status::Revoked {
                        book.records.retain(|r| r.link.revision != revision);
                    } else {
                        let r = book
                            .records
                            .iter_mut()
                            .find(|r| r.link.revision == revision)
                            .ok_or(Problem::Conflict)?;
                        r.removed = Some(now());
                        r.link.revision = random(24);
                    }
                    Ok(())
                })
                .await?;
            }
        }
        Ok(self.overview().await)
    }
    async fn edit(
        self: &Arc<Self>,
        revision: String,
        apply: impl FnOnce(&mut Record) + Send + 'static,
    ) -> Result<()> {
        self.change(move |book, _| {
            let r = book
                .records
                .iter_mut()
                .find(|r| r.link.revision == revision && r.removed.is_none())
                .ok_or(Problem::Conflict)?;
            if r.link.status == Status::Revoked {
                return Err(Problem::Revoked);
            }
            apply(r);
            r.link.revision = random(24);
            Ok(())
        })
        .await
    }
}
