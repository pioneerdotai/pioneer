//! Task operations share the link's authenticated socket, deadlines, frame
//! limit, concurrency ceiling and memory budget. The peer never supplies the
//! local pairing identity.
use super::{
    catalog::{CHUNK, MAX_RECORD, PARALLEL, READ_IDLE},
    *,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{future::BoxFuture, stream::FuturesUnordered};
use pioneer_protocol::linked_tasks::{TaskReply, TaskRequest};
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};

pub trait TaskSource: Send + Sync + 'static {
    fn request(
        &self,
        pairing: String,
        request: TaskRequest,
    ) -> BoxFuture<'static, Result<TaskReply>>;
    fn availability(&self, pairing: &str, connected: bool);
    fn revoke(&self, pairing: String) -> BoxFuture<'static, Result<()>>;
    fn pending_revocation(&self, pairing: String) -> BoxFuture<'static, Result<bool>>;
}

pub(super) struct Call {
    bytes: Vec<u8>,
    reply: oneshot::Sender<Result<TaskReply>>,
    reservation: tokio::sync::OwnedSemaphorePermit,
}

impl Links {
    pub fn attach_tasks(&self, handler: Arc<dyn TaskSource>) {
        assert!(self.task_source.set(handler).is_ok());
    }
    pub async fn task(&self, pairing: &str, request: TaskRequest) -> Result<TaskReply> {
        let tx = {
            let state = self.state.lock().await;
            let r = state
                .book
                .records
                .iter()
                .find(|r| r.pairing == pairing && r.enabled() && !r.provisional)
                .ok_or(Problem::Revoked)?;
            let live = state.live.get(&r.token).ok_or(Problem::Unreachable)?;
            if live.connections.is_empty() {
                return Err(Problem::Unreachable);
            }
            use pioneer_protocol::{TaskAttachmentMode, linked_tasks::TaskOperation as Op};
            let composer = matches!(&request.operation, Op::Create(launch) if launch.composer.is_some())
                || matches!(&request.operation, Op::Foreground(_));
            let required = match &request.operation {
                Op::Detach => 2,
                Op::ResolveAttached | Op::CancelAttached | Op::Terminal { .. } => 1,
                Op::Create(launch)
                    if launch
                        .params
                        .lifecycle_policy
                        .as_ref()
                        .is_some_and(|p| p.attachment == TaskAttachmentMode::Attached) =>
                {
                    1
                }
                _ => 0,
            };
            let resources = match &request.operation {
                Op::Create(l) => !l.resources.is_empty(),
                Op::Foreground(op) => {
                    matches!(op.as_ref(),pioneer_protocol::linked_tasks::ForegroundOperation::Start(l) if !l.turn.capabilities.is_empty() || !l.resources.is_empty())
                }
                _ => false,
            };
            live.tasks
                .iter()
                .filter(|(id, _)| !resources || live.resources.contains(*id))
                .map(|(_, value)| value)
                .filter(|(level, supported, _)| *level >= required && (!composer || *supported))
                .max_by_key(|(level, _, _)| *level)
                .ok_or(Problem::Incompatible)?
                .2
                .clone()
        };
        let bytes = serde_json::to_vec(&request).map_err(|_| Problem::Incompatible)?;
        if bytes.len() > MAX_RECORD {
            return Err(Problem::Busy);
        }
        let reservation = self
            .catalog_budget
            .clone()
            .try_acquire_many_owned(bytes.len() as u32)
            .map_err(|_| Problem::Busy)?;
        let (reply, rx) = oneshot::channel();
        tx.try_send(Call {
            bytes,
            reply,
            reservation,
        })
        .map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => Problem::Busy,
            mpsc::error::TrySendError::Closed(_) => Problem::Unreachable,
        })?;
        timeout(READ_IDLE, rx)
            .await
            .map_err(|_| Problem::Unreachable)?
            .map_err(|_| Problem::Unreachable)?
    }
}

struct Message {
    bytes: Vec<u8>,
    expires: Instant,
    reservation: tokio::sync::OwnedSemaphorePermit,
}
impl Message {
    fn new(links: &Links) -> Result<Self> {
        Ok(Self {
            bytes: vec![],
            expires: Instant::now() + READ_IDLE,
            reservation: links
                .catalog_budget
                .clone()
                .try_acquire_many_owned(0)
                .map_err(|_| Problem::Busy)?,
        })
    }
    fn append(&mut self, offset: usize, data: String) -> Result<()> {
        let bytes = STANDARD.decode(data).map_err(|_| Problem::Incompatible)?;
        if self.bytes.len() != offset
            || bytes.is_empty()
            || bytes.len() > CHUNK
            || offset + bytes.len() > MAX_RECORD
        {
            return Err(Problem::Incompatible);
        }
        if offset + bytes.len() > self.reservation.num_permits() {
            let pool = self.reservation.semaphore().clone();
            self.reservation.merge(
                pool.try_acquire_many_owned(65536)
                    .map_err(|_| Problem::Busy)?,
            );
        }
        self.bytes.extend(bytes);
        self.expires = Instant::now() + READ_IDLE;
        Ok(())
    }
}

async fn send(tx: &mpsc::Sender<Frame>, id: u64, response: bool, bytes: &[u8]) -> Result<()> {
    for (idx, chunk) in bytes.chunks(CHUNK).enumerate() {
        let offset = idx * CHUNK;
        tx.send(Frame::TaskPart {
            id,
            response,
            offset,
            last: offset + chunk.len() == bytes.len(),
            data: STANDARD.encode(chunk),
        })
        .await
        .map_err(|_| Problem::Unreachable)?;
    }
    Ok(())
}

pub(super) struct Exchange<'a> {
    links: &'a Links,
    record: &'a Record,
    writer: mpsc::Sender<Frame>,
    pub jobs: FuturesUnordered<BoxFuture<'static, ()>>,
    incoming: HashMap<u64, Message>,
    pending: HashMap<u64, (Message, oneshot::Sender<Result<TaskReply>>)>,
}
impl<'a> Exchange<'a> {
    pub fn new(links: &'a Links, record: &'a Record, writer: mpsc::Sender<Frame>) -> Self {
        Self {
            links,
            record,
            writer,
            jobs: Default::default(),
            incoming: Default::default(),
            pending: Default::default(),
        }
    }
    pub fn available(&self) -> bool {
        self.pending.len() < PARALLEL && self.jobs.len() < PARALLEL * 2
    }
    pub fn expiry(&self) -> Option<Instant> {
        self.pending
            .values()
            .map(|p| p.0.expires)
            .chain(self.incoming.values().map(|m| m.expires))
            .min()
    }
    pub fn expire(&mut self) {
        let now = Instant::now();
        self.incoming.retain(|_, m| m.expires > now);
        self.pending
            .retain(|_, (m, reply)| m.expires > now && !reply.is_closed());
    }
    pub fn start(&mut self, id: u64, call: Call) -> Result<()> {
        if call.reply.is_closed() {
            return Ok(());
        }
        self.pending
            .insert(id, (Message::new(self.links)?, call.reply));
        let writer = self.writer.clone();
        self.jobs.push(Box::pin(async move {
            let _hold = call.reservation;
            let _ = send(&writer, id, false, &call.bytes).await;
        }));
        Ok(())
    }
    pub fn fail(&mut self, id: u64, problem: Problem) {
        if let Some((_, tx)) = self.pending.remove(&id) {
            let _ = tx.send(Err(problem));
        }
    }
    pub fn receive(
        &mut self,
        id: u64,
        response: bool,
        offset: usize,
        last: bool,
        data: String,
    ) -> Result<()> {
        if response {
            let Some((msg, _)) = self.pending.get_mut(&id) else {
                return Ok(());
            };
            msg.append(offset, data)?;
            if last && let Some((msg, tx)) = self.pending.remove(&id) {
                let _ =
                    tx.send(serde_json::from_slice(&msg.bytes).map_err(|_| Problem::Incompatible));
            }
            return Ok(());
        }
        if offset == 0 {
            if self.incoming.len() >= PARALLEL || self.incoming.contains_key(&id) {
                return Err(Problem::Busy);
            }
            self.incoming.insert(id, Message::new(self.links)?);
        }
        self.incoming
            .get_mut(&id)
            .ok_or(Problem::Incompatible)?
            .append(offset, data)?;
        if !last {
            return Ok(());
        }
        let msg = self.incoming.remove(&id).ok_or(Problem::Incompatible)?;
        if self.jobs.len() >= PARALLEL * 2 {
            return self
                .writer
                .try_send(Frame::TaskFailed {
                    id,
                    problem: Problem::Busy,
                })
                .map_err(|_| Problem::Busy);
        }
        let source = self
            .links
            .task_source
            .get()
            .ok_or(Problem::Incompatible)?
            .clone();
        let slots = self.links.catalog_slots.clone();
        let pairing = self.record.pairing.clone();
        let writer = self.writer.clone();
        self.jobs.push(Box::pin(async move {
            let service = async {
                use pioneer_protocol::linked_tasks::{ForegroundOperation, TaskOperation};
                let slot = slots.try_acquire_owned().map_err(|_| Problem::Busy)?;
                let request: TaskRequest =
                    serde_json::from_slice(&msg.bytes).map_err(|_| Problem::Incompatible)?;
                let admission = matches!(&request.operation,
                    TaskOperation::Foreground(op) if matches!(op.as_ref(), ForegroundOperation::Start(_)));
                // A transport disconnect can drop the jobs collection between
                // committing the Turn and activating its runtime. Keep that
                // transition and its resource permits alive independently of
                // the socket. State/Stop serialize with it on the same turn ID.
                let dispatch = async move {
                    let response = source.request(pairing, request).await;
                    (response, slot, msg)
                };
                let (result, _slot, _msg) = if admission {
                    tokio::spawn(dispatch).await.map_err(|_| Problem::Unreachable)?
                } else {
                    dispatch.await
                };
                let response = result?;
                let bytes = serde_json::to_vec(&response).map_err(|_| Problem::Incompatible)?;
                if bytes.len() > MAX_RECORD {
                    return Err(Problem::Busy);
                }
                send(&writer, id, true, &bytes).await
            };
            if let Err(problem) = timeout(READ_IDLE, service)
                .await
                .unwrap_or(Err(Problem::Unreachable))
            {
                let _ = writer.send(Frame::TaskFailed { id, problem }).await;
            }
        }));
        Ok(())
    }
}
