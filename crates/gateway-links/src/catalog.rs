//! Duplex catalog reads on the authenticated session. No general RPC proxy.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use pioneer_protocol::{
    AgentIdentityId, AgentIdentitySourceKind, AgentToolExecutorModels, AgentToolModelOption,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, sleep_until},
};

const DEADLINE: Duration = Duration::from_secs(24);
pub(super) const READ_IDLE: Duration = Duration::from_secs(90);
pub(super) const MAX_RECORD: usize = 8 * 1024 * 1024;
pub(super) const CHUNK: usize = 2800;
pub(super) const PARALLEL: usize = 4;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum Query {
    Resources {
        publication: String,
        section: pioneer_protocol::linked_tasks::ResourceSection,
    },
    Spaces,
    Agents {
        publication: String,
    },
    Models {
        publication: String,
        identity: AgentIdentityId,
    },
    /// Use the same catalog, grants and paging, with the provider's UI order and descriptions.
    Composer {
        publication: String,
        identity: Option<AgentIdentityId>,
    },
}

impl Query {
    /// Both the requesting client and the actual peer connection must support presentation.
    /// A peer may have both a new and a draining old session.
    pub fn with_model_presentation(self, model_presentation: bool) -> Self {
        match self {
            Self::Composer {
                publication,
                identity,
            } if !model_presentation => match identity {
                Some(identity) => Self::Models {
                    publication,
                    identity,
                },
                None => Self::Agents { publication },
            },
            query => query,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RemoteAgent {
    pub identity_id: AgentIdentityId,
    pub display_name: String,
    pub source_kind: AgentIdentitySourceKind,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum Catalog {
    Resources(Vec<pioneer_protocol::linked_tasks::ResourceRow>),
    Spaces(Vec<Space>),
    Agents(Vec<RemoteAgent>),
    Models(Vec<AgentToolExecutorModels>),
}

pub trait CatalogSource: Send + Sync + 'static {
    fn read(&self, pairing: String, query: Query) -> BoxFuture<'static, Result<Catalog>>;
}

#[derive(Clone)]
pub struct Peer {
    pub pairing: String,
    pub revision: String,
    pub machine: Machine,
    pub status: Status,
    pub compatible: bool,
    pub tasks: bool,
    pub attached: u8,
    pub resources: bool,
    pub composer: bool,
}

pub(super) struct Call {
    query: Query,
    reply: oneshot::Sender<Result<Catalog>>,
}

// One JSON line per item. Splitting providers from their models also bounds
// decoding when a single provider has more than a page of results. The last
// flag terminates a stream, including an empty catalog. Offsets count bytes.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Row {
    Resource(pioneer_protocol::linked_tasks::ResourceRow),
    Space(Space),
    Agent(RemoteAgent),
    Executor(AgentToolExecutorModels),
    Model(AgentToolModelOption),
}

impl Catalog {
    fn empty(query: &Query) -> Self {
        match query {
            Query::Resources { .. } => Self::Resources(vec![]),
            Query::Spaces => Self::Spaces(Vec::new()),
            Query::Agents { .. } | Query::Composer { identity: None, .. } => {
                Self::Agents(Vec::new())
            }
            Query::Models { .. }
            | Query::Composer {
                identity: Some(_), ..
            } => Self::Models(Vec::new()),
        }
    }

    fn push(&mut self, row: Row) -> Result<()> {
        match (self, row) {
            (Self::Resources(items), Row::Resource(row)) => items.push(row),
            (Self::Spaces(items), Row::Space(space)) => items.push(space),
            (Self::Agents(items), Row::Agent(agent)) => items.push(agent),
            (Self::Models(items), Row::Executor(executor)) if executor.models.is_empty() => {
                items.push(executor)
            }
            (Self::Models(items), Row::Model(model)) => items
                .last_mut()
                .ok_or(Problem::Incompatible)?
                .models
                .push(model),
            _ => return Err(Problem::Incompatible),
        }
        Ok(())
    }
}

struct Pending {
    reply: oneshot::Sender<Result<Catalog>>,
    expires: Instant,
    catalog: Option<Catalog>,
    bytes: Vec<u8>,
    // Reservations are shared by all peers of this gateway and returned on
    // every exit path, including a dropped caller or an interrupted stream.
    reservation: tokio::sync::OwnedSemaphorePermit,
    offset: usize,
}

impl Pending {
    fn append(&mut self, offset: usize, data: String, last: bool) -> Result<()> {
        let bytes = STANDARD.decode(data).map_err(|_| Problem::Incompatible)?;
        if offset != self.offset || (bytes.is_empty() && !last) || bytes.len() > CHUNK {
            return Err(Problem::Incompatible);
        }
        self.offset += bytes.len();
        self.expires = Instant::now() + READ_IDLE;
        if self.offset > self.reservation.num_permits() {
            let budget = self.reservation.semaphore().clone();
            self.reservation.merge(
                budget
                    .try_acquire_many_owned(64 * 1024)
                    .map_err(|_| Problem::Busy)?,
            );
        }
        if let Some(catalog) = &mut self.catalog {
            for part in bytes.split_inclusive(|b| *b == b'\n') {
                if self.bytes.len() + part.len() > MAX_RECORD {
                    return Err(Problem::Incompatible);
                }
                self.bytes.extend_from_slice(part);
                if part.last() == Some(&b'\n') {
                    catalog.push(
                        serde_json::from_slice(&self.bytes).map_err(|_| Problem::Incompatible)?,
                    )?;
                    self.bytes.clear();
                }
            }
        } else {
            if self.offset > MAX_RECORD {
                return Err(Problem::Incompatible);
            }
            self.bytes.extend_from_slice(&bytes);
        }
        Ok(())
    }

    fn finish(self) {
        let result = match self.catalog {
            Some(catalog) if self.bytes.is_empty() => Ok(catalog),
            Some(_) => Err(Problem::Incompatible),
            None => serde_json::from_slice(&self.bytes).map_err(|_| Problem::Incompatible),
        };
        let _ = self.reply.send(result);
    }
}

struct Pages<'a> {
    id: u64,
    offset: usize,
    page: Vec<u8>,
    writer: &'a mpsc::Sender<Frame>,
}

impl Pages<'_> {
    async fn send(&mut self, last: bool) -> Result<()> {
        let size = self.page.len();
        for (index, part) in self.page.chunks(CHUNK).enumerate() {
            self.writer
                .send(Frame::Part {
                    id: self.id,
                    offset: self.offset,
                    last: last && (index + 1) * CHUNK >= size,
                    data: STANDARD.encode(part),
                })
                .await
                .map_err(|_| Problem::Unreachable)?;
            self.offset += part.len();
        }
        if last && size == 0 {
            self.writer
                .send(Frame::Part {
                    id: self.id,
                    offset: self.offset,
                    last: true,
                    data: String::new(),
                })
                .await
                .map_err(|_| Problem::Unreachable)?;
        }
        self.page.clear();
        Ok(())
    }
    async fn row(&mut self, row: Row) -> Result<()> {
        let start = self.page.len();
        serde_json::to_writer(&mut self.page, &row).map_err(|_| Problem::Incompatible)?;
        self.page.push(b'\n');
        if self.page.len() - start > MAX_RECORD {
            return Err(Problem::Busy);
        }
        if self.page.len() >= CHUNK * 16 {
            self.send(false).await?;
        }
        Ok(())
    }
    async fn stream(mut self, catalog: Catalog, paged: bool) -> Result<()> {
        if !paged {
            serde_json::to_writer(&mut self.page, &catalog).map_err(|_| Problem::Incompatible)?;
            if self.page.len() > MAX_RECORD {
                return Err(Problem::Busy);
            }
        } else {
            match catalog {
                Catalog::Resources(items) => {
                    for row in items {
                        self.row(Row::Resource(row)).await?;
                    }
                }
                Catalog::Spaces(items) => {
                    for space in items {
                        self.row(Row::Space(space)).await?;
                    }
                }
                Catalog::Agents(items) => {
                    for agent in items {
                        self.row(Row::Agent(agent)).await?;
                    }
                }
                Catalog::Models(items) => {
                    for mut executor in items {
                        let models = std::mem::take(&mut executor.models);
                        self.row(Row::Executor(executor)).await?;
                        for model in models {
                            self.row(Row::Model(model)).await?;
                        }
                    }
                }
            }
        }
        self.send(true).await
    }
}

async fn reply_frames(
    id: u64,
    future: BoxFuture<'static, Result<Catalog>>,
    writer: mpsc::Sender<Frame>,
    slots: Arc<Semaphore>,
    paged: bool,
) {
    let result = async {
        let _permit = slots.acquire_owned().await.map_err(|_| Problem::Busy)?;
        let catalog = timeout(READ_IDLE, future)
            .await
            .map_err(|_| Problem::Unreachable)??;
        Pages {
            id,
            offset: 0,
            page: Vec::new(),
            writer: &writer,
        }
        .stream(catalog, paged)
        .await
    }
    .await;
    if let Err(problem) = result {
        let _ = writer.send(Frame::Failed { id, problem }).await;
    }
}
impl Links {
    /// Includes revoked records until an administrator removes them locally.
    /// This key is for deleting local grants only and never admits a read.
    pub async fn pairing_for_removal(&self, revision: &str) -> Option<String> {
        self.state
            .lock()
            .await
            .book
            .revision(revision)
            .ok()
            .map(|r| r.pairing.clone())
    }

    async fn mark_seen(&self, r: &Record) {
        if let Some(live) = self.state.lock().await.live.get_mut(&r.token) {
            live.seen = Some(now());
        }
    }

    pub fn attach_catalog(&self, source: Arc<dyn CatalogSource>) {
        assert!(self.source.set(source).is_ok());
    }

    pub async fn peers(&self) -> Vec<Peer> {
        let state = self.state.lock().await;
        state
            .book
            .records
            .iter()
            .filter(|r| !r.provisional && r.removed.is_none() && r.link.status != Status::Revoked)
            .map(|r| {
                let live = state.live.get(&r.token);
                let status = if r.link.paused
                    || live.is_some_and(|p| {
                        p.connections.is_empty() && p.error == Some(Problem::Paused)
                    }) {
                    Status::Paused
                } else if live.is_some_and(|p| !p.connections.is_empty()) {
                    Status::Online
                } else if live.is_some_and(|p| p.checking.is_some()) {
                    Status::Connecting
                } else {
                    Status::Offline
                };
                Peer {
                    pairing: r.pairing.clone(),
                    machine: r.link.peer.clone(),
                    revision: r.link.revision.clone(),
                    status,
                    tasks: live.is_some_and(|p| !p.tasks.is_empty()),
                    resources: live.is_some_and(|p| !p.resources.is_empty()),
                    composer: live
                        .is_some_and(|p| p.tasks.values().any(|(_, composer, _)| *composer)),
                    attached: live
                        .and_then(|p| p.tasks.values().map(|(v, _, _)| *v).max())
                        .unwrap_or(0),
                    compatible: live.is_some_and(|p| !p.catalogs.is_empty()),
                }
            })
            .collect()
    }

    pub async fn peer(&self, revision: &str) -> Result<Peer> {
        self.peers()
            .await
            .into_iter()
            .find(|p| p.revision == revision)
            .ok_or(Problem::Conflict)
    }

    pub async fn read_catalog(&self, peer: &Peer, query: Query) -> Result<Catalog> {
        let tx = {
            let state = self.state.lock().await;
            let r = state.book.revision(&peer.revision)?;
            if !r.enabled() || r.provisional || r.pairing != peer.pairing {
                return Err(Problem::Forbidden);
            }
            let live = state.live.get(&r.token).ok_or(Problem::Unreachable)?;
            if live.connections.is_empty() {
                return Err(Problem::Unreachable);
            }
            live.catalogs
                .iter()
                .find(|(id, _)| {
                    !matches!(query, Query::Resources { .. }) || live.resources.contains(*id)
                })
                .map(|(_, sender)| sender)
                .ok_or(Problem::Incompatible)?
                .clone()
        };
        let (reply, rx) = oneshot::channel();
        tx.send(Call { query, reply })
            .await
            .map_err(|_| Problem::Unreachable)?;
        let result = rx.await.map_err(|_| Problem::Unreachable)??;
        self.peer(&peer.revision).await?;
        Ok(result)
    }

    // Reply producers share a bounded channel and are dropped with the session.
    // Only this loop touches the cipher or the socket. A slow provider never
    // blocks heartbeat processing or a request in the opposite direction.
    pub(super) async fn exchange(
        &self,
        r: &Record,
        ch: &mut Channel,
        dialer: bool,
        mut rx: mpsc::Receiver<Call>,
        mut task_rx: mpsc::Receiver<tasks::Call>,
    ) -> Result<()> {
        let (writer, mut writes) = mpsc::channel::<Frame>(8);
        let mut jobs = FuturesUnordered::new();
        let mut waiting = HashMap::<u64, Pending>::new();
        let mut tasks = tasks::Exchange::new(self, r, writer.clone());
        let mut seq = 0u64;
        let mut ping = false;
        let mut deadline = Instant::now() + DEADLINE;
        let mut next_ping = Instant::now() + Duration::from_secs(8);
        loop {
            waiting.retain(|_, p| !p.reply.is_closed());
            let expires = waiting
                .values()
                .map(|p| p.expires)
                .min()
                .unwrap_or(deadline);
            let task_deadline = tasks.expiry();
            let outgoing = tokio::select! {
                _=sleep_until(task_deadline.unwrap_or(deadline)), if task_deadline.is_some()=>{ tasks.expire();continue; }
                Some(())=tasks.jobs.next()=>continue,
                Some(call)=task_rx.recv(), if tasks.available()=>{seq=seq.wrapping_add(1); tasks.start(seq,call)?;continue; }
                _ = sleep_until(deadline) => return Err(Problem::Unreachable),
                _ = sleep_until(expires), if !waiting.is_empty() => {
                    let now=Instant::now();
                    for (_,pending) in waiting.extract_if(|_,p|p.expires<=now) {
                        let _=pending.reply.send(Err(Problem::Unreachable));
                    }
                    continue;
                }
                _ = sleep_until(next_ping), if dialer && !ping => {
                    ping = true;
                    Frame::Ping
                }
                Some(()) = jobs.next() => continue,
                Some(frame) = writes.recv() => frame,
                Some(call) = rx.recv(), if waiting.len()<PARALLEL => {
                    if call.reply.is_closed() { continue; }
                    seq = seq.wrapping_add(1);
                    waiting.insert(seq, Pending { reply: call.reply, bytes: vec![],expires:Instant::now()+READ_IDLE,
                        catalog:ch.catalog_pages.then(|| Catalog::empty(&call.query)),offset:0,
                        reservation:self.catalog_budget.clone().try_acquire_many_owned(0).map_err(|_|Problem::Busy)? });
                    Frame::Catalog { id: seq, query: call.query.with_model_presentation(ch.model_presentation) }
                }
                received = ch.read() => match received? {
                    Frame::Ping if !dialer => {
                        deadline = Instant::now() + DEADLINE;
                        self.mark_seen(r).await;
                        Frame::Pong
                    }
                    Frame::Pong if dialer && ping => {
                        ping = false;
                        deadline = Instant::now() + DEADLINE;
                        next_ping = Instant::now() + Duration::from_secs(8);
                        self.mark_seen(r).await;
                        continue;
                    }
                    Frame::TaskPart{id,response,offset,last,data} if ch.tasks=>{
                        tasks.receive(id,response,offset,last,data)?;
                        continue;
                    }
                    Frame::TaskFailed{id,problem} if ch.tasks=>{tasks.fail(id,problem);continue;}
                    Frame::Catalog { id, query } if ch.catalog => {
                        if jobs.len() < PARALLEL
                            && let Some(source) = self.source.get()
                        {
                            let future = source.read(r.pairing.clone(), query);
                            jobs.push(reply_frames(id, future, writer.clone(), self.catalog_slots.clone(),ch.catalog_pages));
                            continue;
                        }
                        Frame::Failed { id, problem: Problem::Busy }
                    }
                    Frame::Part { id, offset, last, data } if ch.catalog => {
                        let Some(p) = waiting.get_mut(&id) else { continue };
                        if let Err(reason)=p.append(offset,data,last) {
                            if let Some(p)=waiting.remove(&id){let _=p.reply.send(Err(reason));}
                        } else if last && let Some(p)=waiting.remove(&id){p.finish();}
                        continue;
                    }
                    Frame::Failed { id, problem } if ch.catalog => {
                        if let Some(p) = waiting.remove(&id) {
                            let _ = p.reply.send(Err(problem));
                        }
                        continue;
                    }
                    _ => return Err(Problem::Incompatible),
                }
            };
            tokio::time::timeout_at(deadline, ch.send(outgoing))
                .await
                .map_err(|_| Problem::Unreachable)??;
        }
    }
}
