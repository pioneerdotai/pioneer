use super::*;
use tokio::time::sleep;
use wire::{Hello, Request};

enum Connected {
    Accepted(Channel),
    Revoked(Channel),
}

impl Links {
    pub async fn accept(
        self: Arc<Self>,
        ws: axum::extract::ws::WebSocket,
        permit: tokio::sync::OwnedSemaphorePermit,
        finish: impl FnOnce(bool) + Send,
    ) {
        let start = timeout(HANDSHAKE, self.incoming(ws)).await;
        drop(permit);
        finish(matches!(start, Ok(Ok(_))));
        if let Ok(Ok(Some((r, ch)))) = start {
            let _ = self.session(&r, ch, None).await;
        }
    }

    async fn incoming(
        self: &Arc<Self>,
        ws: axum::extract::ws::WebSocket,
    ) -> Result<Option<(Record, Channel)>> {
        let (hello, request) = Hello::receive(ws).await?;
        match request {
            Request::Pair => {
                let code = {
                    let state = self.state.lock().await;
                    let invite = state.invite.as_ref().ok_or(Problem::InvalidCode)?;
                    if invite.expires <= now() {
                        return Err(Problem::Expired);
                    }
                    invite.code.clone()
                };
                let mut channel = hello.accept(Some(&code), None).await?;
                let peer = self.identify(&mut channel).await?;
                let (token, key) = match channel.read().await? {
                    Frame::Preview => return Ok(None),
                    Frame::Commit { token, key } => (token, key),
                    _ => return Err(Problem::Incompatible),
                };
                if token.len() != 32 || !token.as_bytes().iter().all(|c| ALPHABET.contains(c)) {
                    return Err(Problem::InvalidCode);
                }
                let result = self
                    .change(move |book, invite| {
                        let current = invite.as_ref().ok_or(Problem::InvalidCode)?;
                        if current.expires <= now() || current.code != code {
                            return Err(Problem::Expired);
                        }
                        book.insert(Record::new(peer, token, key, vec![], false))?;
                        *invite = None;
                        Ok(())
                    })
                    .await;
                channel
                    .send(match result {
                        Ok(()) => Frame::Accepted,
                        Err(p) => Frame::Reject(p),
                    })
                    .await?;
                Ok(None)
            }
            Request::Resume(token) => {
                let r = self.state.lock().await.book.token(&token)?.clone();
                if r.link.status == Status::Revoked {
                    return Err(Problem::Revoked);
                }
                let mut ch = hello.accept(None, Some(&r.key)).await?;
                let peer = self.identify(&mut ch).await?;
                if peer.id != r.link.peer.id {
                    return Err(Problem::WrongGateway);
                }
                let command = ch.read().await;
                if matches!(command, Err(Problem::Revoked)) {
                    self.revoked(&r.token).await?;
                    ch.send(Frame::Accepted).await?;
                    return Ok(None);
                }
                let current = self.state.lock().await.book.token(&token)?.clone();
                if !current.enabled() {
                    if current.removed.is_some() {
                        ch.send(Frame::Revoke).await?;
                        if matches!(ch.read().await, Ok(Frame::Accepted)) {
                            self.revoked(&token).await?;
                        }
                    } else if current.link.status == Status::Revoked {
                        ch.send(Frame::Revoke).await?;
                    } else {
                        ch.send(Frame::Pause).await?;
                    }
                    return Ok(None);
                }
                match command? {
                    Frame::Probe => {
                        ch.send(Frame::Accepted).await?;
                        Ok(None)
                    }
                    Frame::Start => {
                        ch.send(Frame::Accepted).await?;
                        Ok(Some((current, ch)))
                    }
                    _ => Err(Problem::Incompatible),
                }
            }
        }
    }
    async fn connect(
        self: &Arc<Self>,
        r: &Record,
        route: &Route,
        command: Frame,
    ) -> Result<Connected> {
        timeout(HANDSHAKE, async {
            let mut ch = Channel::resume(route, &r.token, &r.key).await?;
            let peer = self.identify(&mut ch).await?;
            if peer.id != r.link.peer.id {
                return Err(Problem::WrongGateway);
            }
            ch.send(command).await?;
            match ch.read().await {
                Ok(Frame::Accepted) => Ok(Connected::Accepted(ch)),
                Err(Problem::Revoked) => Ok(Connected::Revoked(ch)),
                Err(p) => Err(p),
                _ => Err(Problem::Incompatible),
            }
        })
        .await
        .map_err(|_| Problem::Unreachable)?
    }
    pub(super) async fn probe(self: &Arc<Self>, r: &Record, route: &Route) -> Result<()> {
        if !r.enabled() {
            return Err(if r.link.paused {
                Problem::Paused
            } else {
                Problem::Revoked
            });
        }
        if let Some(spec) = &route.ssh {
            for previous in r.link.routes.iter().filter_map(|r| r.ssh.as_ref()) {
                if previous.server.eq_ignore_ascii_case(&spec.server)
                    && previous.port == spec.port
                    && previous.fingerprint != spec.fingerprint
                {
                    return Err(Problem::KeyChanged);
                }
            }
        }
        let _permit = self.reserve().ok_or(Problem::Busy)?;
        match self.connect(r, route, Frame::Probe).await? {
            Connected::Accepted(_) => Ok(()),
            Connected::Revoked(ch) => {
                self.acknowledge_revocation(r, ch).await?;
                Err(Problem::Revoked)
            }
        }
    }

    // Persist first. Committing a new revision notifies changed(), so the
    // acknowledgement must run outside the cancellable connection attempt.
    async fn acknowledge_revocation(self: &Arc<Self>, r: &Record, mut ch: Channel) -> Result<()> {
        self.revoked(&r.token).await?;
        let _ = timeout(Duration::from_secs(2), ch.send(Frame::Accepted)).await;
        Ok(())
    }

    async fn revoked(self: &Arc<Self>, token: &str) -> Result<()> {
        if let Some(owner) = self.task_source.get() {
            let pairing = self.state.lock().await.book.token(token)?.pairing.clone();
            owner.revoke(pairing).await?;
        }
        let token = token.to_owned();
        self.change(move |book, _| {
            let r = book
                .records
                .iter_mut()
                .find(|r| r.token == token)
                .ok_or(Problem::Conflict)?;
            if r.removed.is_some() {
                book.records.retain(|r| r.token != token)
            } else {
                r.link.status = Status::Revoked;
                r.link.revision = random(24);
                r.key = Zeroizing::new([0; 32]);
            }
            Ok(())
        })
        .await
    }

    // Exactly one outbound worker per revision. A watch change interrupts
    // network I/O and backoff. Incoming sessions also observe local edits.
    pub(super) async fn supervise(self: Arc<Self>) {
        let mut changes = self.changes.subscribe();
        let mut workers = HashMap::<String, tokio::task::JoinHandle<()>>::new();
        while !*changes.borrow_and_update() {
            let records = self.state.lock().await.book.records.clone();
            workers.retain(|rev, _| records.iter().any(|r| r.link.revision == *rev));
            for r in records {
                if (r.enabled() && !r.link.routes.is_empty()) || r.removed.is_some() {
                    workers.entry(r.link.revision.clone()).or_insert_with(|| {
                        let service = self.clone();
                        tokio::spawn(async move { service.worker(r).await })
                    });
                }
            }
            if changes.changed().await.is_err() {
                break;
            }
        }
    }

    async fn changed(&self, r: &Record) {
        let mut changes = self.changes.subscribe();
        loop {
            if *changes.borrow_and_update() {
                return;
            }
            let current = self
                .state
                .lock()
                .await
                .book
                .token(&r.token)
                .is_ok_and(|s| s.link.revision == r.link.revision);
            if !current || changes.changed().await.is_err() {
                return;
            }
        }
    }

    async fn worker(self: Arc<Self>, r: Record) {
        let mut delay = 1;
        if r.provisional {
            tokio::select! {_ = self.changed(&r)=>return,_=sleep(Duration::from_secs(10))=>{}}
        }
        loop {
            if let Some(t) = r.removed {
                // A tombstone can only send an authenticated revocation.
                // Keep it for incoming reconnects when no return address exists.
                if now() >= t + 7 * 86400
                    && match self.task_source.get() {
                        Some(owner) => {
                            matches!(owner.pending_revocation(r.pairing.clone()).await, Ok(false))
                        }
                        None => true,
                    }
                {
                    let _ = self.revoked(&r.token).await;
                    return;
                }
            }
            let mut error = Problem::Unreachable;
            for (index, route) in r.link.routes.iter().enumerate() {
                {
                    let mut state = self.state.lock().await;
                    if !state
                        .book
                        .token(&r.token)
                        .is_ok_and(|s| s.link.revision == r.link.revision)
                    {
                        return;
                    }
                    state.live.entry(r.token.clone()).or_default().checking = Some(index);
                }
                let action = if r.removed.is_some() {
                    Frame::Revoke
                } else {
                    Frame::Start
                };
                let result = tokio::select! {
                    _=self.changed(&r)=>return,
                    result=self.connect(&r,route,action)=>result
                };
                match result {
                    Ok(Connected::Revoked(ch)) => {
                        if self.acknowledge_revocation(&r, ch).await.is_ok() {
                            return;
                        }
                        error = Problem::Storage;
                    }
                    Ok(Connected::Accepted(_)) if r.removed.is_some() => {
                        let _ = self.revoked(&r.token).await;
                        return;
                    }
                    Ok(Connected::Accepted(ch)) => {
                        delay = 1;
                        if r.provisional {
                            let token = r.token.clone();
                            let _ = self
                                .change(move |book, _| {
                                    if let Some(r) =
                                        book.records.iter_mut().find(|r| r.token == token)
                                    {
                                        r.provisional = false
                                    }
                                    Ok(())
                                })
                                .await;
                        }
                        match self.session(&r, ch, Some(index)).await {
                            Ok(()) => return,
                            Err(p) => error = p,
                        }
                    }
                    Err(Problem::Revoked) => return,
                    Err(p) => error = p,
                }
                if matches!(error, Problem::Paused | Problem::Revoked) {
                    break;
                }
                let mut state = self.state.lock().await;
                if !state
                    .book
                    .token(&r.token)
                    .is_ok_and(|s| s.link.revision == r.link.revision)
                {
                    return;
                }
                let live = state.live.entry(r.token.clone()).or_default();
                if !live.unavailable.contains(&index) {
                    live.unavailable.push(index);
                }
            }
            {
                let mut state = self.state.lock().await;
                let live = state.live.entry(r.token.clone()).or_default();
                live.checking = None;
                live.error = Some(error);
            }
            let wait = if r.link.routes.is_empty() {
                let remaining = (r.removed.unwrap_or_default() + 7 * 86400).saturating_sub(now());
                if remaining == 0 {
                    self.changed(&r).await;
                    return;
                }
                remaining
            } else {
                delay
            };
            tokio::select! {_=self.changed(&r)=>return,_=sleep(Duration::from_secs(wait))=>{}}
            delay = (delay * 2).min(60);
        }
    }

    async fn session(
        self: &Arc<Self>,
        r: &Record,
        mut ch: Channel,
        index: Option<usize>,
    ) -> Result<()> {
        let id = rand::random::<u64>();
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let (task_tx, task_rx) = tokio::sync::mpsc::channel(8);
        {
            let mut state = self.state.lock().await;
            let current = state.book.token(&r.token)?;
            if current.link.revision != r.link.revision || !current.enabled() {
                return Err(Problem::Paused);
            }
            let live = state.live.entry(r.token.clone()).or_default();
            if live
                .connections
                .values()
                .any(|v| v.is_some() == index.is_some())
            {
                return Err(Problem::Busy);
            }
            live.connections.insert(id, index);
            if ch.resources {
                live.resources.insert(id);
            }
            if ch.tasks {
                live.tasks.insert(id, (ch.attached, ch.composer, task_tx));
            }
            if ch.catalog {
                live.catalogs.insert(id, tx.clone());
            }
            live.seen = Some(now());
            if let Some(index) = index {
                live.checking = None;
                live.unavailable.retain(|i| *i != index);
            }
            live.error = None;
        }
        if ch.tasks
            && let Some(owner) = self.task_source.get()
        {
            owner.availability(&r.pairing, true);
        }
        let flow = self.exchange(r, &mut ch, index.is_some(), rx, task_rx);
        let result: Result<()> = tokio::select! {
            _=self.changed(r)=>Ok(()),
            result=flow=>result
        };
        let (reason, seen, last_task_route) = {
            let mut state = self.state.lock().await;
            let seen = state.live.get_mut(&r.token).and_then(|live| {
                live.catalogs.remove(&id);
                live.resources.remove(&id);
                live.tasks.remove(&id);
                live.connections.remove(&id)?;
                if let Err(p) = result {
                    live.error = Some(p)
                }
                live.seen
            });
            let reason = state.book.token(&r.token).ok().and_then(|s| {
                if s.removed.is_some() {
                    Some(Frame::Revoke)
                } else if s.link.paused {
                    Some(Frame::Pause)
                } else {
                    None
                }
            });
            let last_task_route = state
                .live
                .get(&r.token)
                .is_none_or(|live| live.tasks.is_empty());
            (reason, seen, last_task_route)
        };
        if ch.tasks
            && last_task_route
            && let Some(owner) = self.task_source.get()
        {
            owner.availability(&r.pairing, false);
        }
        if result == Err(Problem::Revoked) {
            self.acknowledge_revocation(r, ch).await?;
        } else if let Some(Frame::Revoke) = reason {
            let acknowledged = timeout(Duration::from_secs(12), async {
                ch.send(Frame::Revoke).await?;
                // A heartbeat may have crossed our revocation in transit.
                match ch.read().await? {
                    Frame::Accepted => Ok(()),
                    Frame::Ping | Frame::Pong if matches!(ch.read().await?, Frame::Accepted) => {
                        Ok(())
                    }
                    _ => Err(Problem::Incompatible),
                }
            })
            .await;
            if matches!(acknowledged, Ok(Ok(()))) {
                let _ = self.revoked(&r.token).await;
            }
        } else {
            if let Some(reason) = reason {
                let _ = timeout(Duration::from_secs(2), ch.send(reason)).await;
            }
            let token = r.token.clone();
            let _ = self
                .change(move |book, _| {
                    let r = book
                        .records
                        .iter_mut()
                        .find(|r| r.token == token)
                        .ok_or(Problem::Conflict)?;
                    if let Some(seen) = seen {
                        r.link.last_seen = Some(seen);
                    }
                    Ok(())
                })
                .await;
        }
        result
    }
}
