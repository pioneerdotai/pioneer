use super::*;
use axum::{Router, extract::WebSocketUpgrade, routing::get};
use std::sync::Mutex as Lock;
use tokio::time::{sleep, timeout};

#[derive(Default)]
struct Memory(Lock<Option<String>>);
impl Vault for Memory {
    fn load(&self) -> Result<Option<String>> {
        Ok(self.0.lock().unwrap().clone())
    }
    fn save(&self, json: &str) -> Result<()> {
        *self.0.lock().unwrap() = Some(json.to_owned());
        Ok(())
    }
}

fn machine(ch: char) -> Machine {
    Machine {
        id: ch.to_string().repeat(21),
        name: format!("Machine {ch}"),
        os: "linux".into(),
    }
}
async fn service(ch: char, store: Arc<Memory>) -> Arc<Links> {
    Links::start(machine(ch), store).await.unwrap()
}

async fn serve(s: &Arc<Links>) -> (Route, tokio::task::JoinHandle<()>) {
    serve_at(s, "").await
}

async fn serve_at(s: &Arc<Links>, prefix: &str) -> (Route, tokio::task::JoinHandle<()>) {
    let service = s.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let app = Router::new().route(
        &format!("{prefix}{PATH}"),
        get(move |ws: WebSocketUpgrade| async move {
            let permit = service.reserve().unwrap();
            ws.on_upgrade(move |socket| service.accept(socket, permit, |_| {}))
        }),
    );
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (
        Route {
            address: format!("http://gateway.test:{port}{prefix}"),
            ssh: None,
        },
        task,
    )
}
async fn invite(s: &Arc<Links>) -> String {
    let Reply::Invitation { code, .. } = s.run(Command::Invite, String::new()).await.unwrap()
    else {
        panic!()
    };
    code
}
async fn snapshot(s: &Arc<Links>) -> Vec<Link> {
    let Reply::Overview { overview } = s.overview().await else {
        panic!()
    };
    overview.links
}
async fn wait_for(s: &Arc<Links>, status: Status) -> Link {
    timeout(Duration::from_secs(12), async {
        loop {
            if let Some(link) = snapshot(s).await.into_iter().find(|l| l.status == status) {
                return link;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("did not reach {status:?}"))
}
async fn pair(a: &Arc<Links>, b: &Arc<Links>, route: &Route) -> String {
    let code = invite(b).await;
    let (_, peer) = a.begin(route, &code).await.unwrap();
    assert_eq!(peer, b.local);
    assert!(snapshot(a).await.is_empty() && snapshot(b).await.is_empty());
    a.run(
        Command::Pair {
            route: route.clone(),
            code: code.clone(),
            peer_id: peer.id,
        },
        String::new(),
    )
    .await
    .unwrap();
    wait_for(a, Status::Online).await;
    wait_for(b, Status::Online).await;
    code
}

#[tokio::test]
async fn pair_restart_pause_resume_and_revoke() {
    let vault = Arc::new(Memory::default());
    let a = service('A', vault.clone()).await;
    let b = service('B', Arc::default()).await;
    let (route, server) = serve(&b).await;
    let code = pair(&a, &b, &route).await;
    assert_eq!(
        a.begin(&route, &code).await.err(),
        Some(Problem::InvalidCode)
    );
    let incoming = wait_for(&b, Status::Online).await;
    assert!(incoming.routes.is_empty());
    assert_eq!(incoming.active_route, None);
    assert!(!vault.load().unwrap().unwrap().contains(&code));
    a.shutdown();
    wait_for(&b, Status::Offline).await;
    let a = service('A', vault.clone()).await;
    let link = wait_for(&a, Status::Online).await;
    assert_eq!(link.active_route, Some(0));
    a.run(
        Command::Pause {
            revision: link.revision.clone(),
            paused: true,
        },
        String::new(),
    )
    .await
    .unwrap();
    let paused = wait_for(&a, Status::Paused).await;
    let stored: Book = serde_json::from_str(&vault.load().unwrap().unwrap()).unwrap();
    assert!(stored.records[0].link.last_seen.is_some());
    wait_for(&b, Status::Paused).await;
    assert_eq!(
        a.run(
            Command::Retry {
                revision: link.revision
            },
            String::new()
        )
        .await
        .err(),
        Some(Problem::Conflict)
    );
    a.run(
        Command::Pause {
            revision: paused.revision,
            paused: false,
        },
        String::new(),
    )
    .await
    .unwrap();
    let online = wait_for(&a, Status::Online).await;
    a.run(
        Command::Unlink {
            revision: online.revision,
        },
        String::new(),
    )
    .await
    .unwrap();
    assert!(snapshot(&a).await.is_empty());
    wait_for(&b, Status::Revoked).await;
    a.shutdown();
    b.shutdown();
    server.abort();
}

#[tokio::test]
async fn rejects_bad_codes_changed_identity_duplicate_and_foreign_route() {
    let a = service('A', Arc::default()).await;
    let b = service('B', Arc::default()).await;
    let c = service('C', Arc::default()).await;
    let (route, server) = serve(&b).await;
    let (other, second) = serve(&c).await;
    let code = invite(&b).await;
    assert_eq!(
        a.begin(&route, "ZZZZ-ZZZZ-ZZZZ").await.err(),
        Some(Problem::InvalidCode)
    );
    assert_eq!(
        b.begin(&route, &code).await.err(),
        Some(Problem::SameGateway)
    );
    assert_eq!(
        a.run(
            Command::Pair {
                route: route.clone(),
                code,
                peer_id: c.local.id.clone()
            },
            String::new()
        )
        .await
        .err(),
        Some(Problem::WrongGateway)
    );
    pair(&a, &b, &route).await;
    let second_code = invite(&b).await;
    assert_eq!(
        a.begin(&route, &second_code).await.err(),
        Some(Problem::Duplicate)
    );
    let link = wait_for(&a, Status::Online).await;
    assert_eq!(
        a.run(
            Command::Routes {
                revision: link.revision,
                routes: vec![other]
            },
            String::new()
        )
        .await
        .err(),
        Some(Problem::WrongGateway)
    );
    assert_eq!(snapshot(&a).await[0].routes, vec![route]);
    a.shutdown();
    b.shutdown();
    c.shutdown();
    server.abort();
    second.abort();
}
#[test]
fn validates_addresses_and_codes() {
    for address in [
        "http://127.0.0.1:17878",
        "http://[::1]",
        "http://localhost",
        "https://user:pw@example.com",
        "https://example.com/t?secret=1",
        "file:///",
    ] {
        assert!(
            wire::normalize(&Route {
                address: address.into(),
                ssh: None
            })
            .is_err(),
            "{address}"
        );
    }
    assert!(code("ABCD–EFGH–JKLM").is_ok());
    assert!(code("abc").is_err());
}

#[tokio::test]
async fn upgrade_errors_distinguish_startup_from_incompatible_gateways() {
    use axum::http::StatusCode;
    let client = service('A', Arc::default()).await;
    for (status, problem) in [
        (StatusCode::SERVICE_UNAVAILABLE, Problem::Unreachable),
        (StatusCode::BAD_GATEWAY, Problem::Unreachable),
        (StatusCode::TOO_MANY_REQUESTS, Problem::Busy),
        (StatusCode::FORBIDDEN, Problem::Forbidden),
        (StatusCode::NOT_FOUND, Problem::Incompatible),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let app = Router::new().route(PATH, get(move || async move { status }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let route = Route {
            address: format!("http://gateway.test:{port}"),
            ssh: None,
        };
        assert_eq!(
            client.begin(&route, "ABCD-EFGH-JKLM").await.err(),
            Some(problem)
        );
        server.abort();
    }
    client.shutdown();
}

#[tokio::test]
async fn relay_prefix_is_preserved_for_pairing_and_reconnection() {
    let a = service('A', Arc::default()).await;
    let b = service('B', Arc::default()).await;
    let (route, server) = serve_at(&b, "/pioneer").await;
    pair(&a, &b, &route).await;
    let link = wait_for(&a, Status::Online).await;
    let reply = a
        .run(
            Command::Retry {
                revision: link.revision,
            },
            String::new(),
        )
        .await
        .unwrap();
    let Reply::Overview { overview } = reply else {
        panic!()
    };
    assert!(matches!(
        overview.links[0].status,
        Status::Online | Status::Connecting
    ));
    wait_for(&a, Status::Online).await;
    a.shutdown();
    b.shutdown();
    server.abort();
}

#[tokio::test]
async fn only_one_commit_wins_even_with_two_verified_previews() {
    let a = service('A', Arc::default()).await;
    let b = service('B', Arc::default()).await;
    let c = service('C', Arc::default()).await;
    let (route, server) = serve(&b).await;
    let code = invite(&b).await;
    let (mut left, _) = a.begin(&route, &code).await.unwrap();
    let (mut right, _) = c.begin(&route, &code).await.unwrap();
    async fn commit(ch: &mut Channel) -> Result<Frame> {
        ch.send(Frame::Commit {
            token: random(32),
            key: rand::random(),
        })
        .await?;
        ch.read().await
    }
    let results = tokio::join!(commit(&mut left), commit(&mut right));
    assert!(matches!(
        results,
        (Ok(Frame::Accepted), Err(Problem::InvalidCode))
            | (Err(Problem::InvalidCode), Ok(Frame::Accepted))
    ));
    assert_eq!(snapshot(&b).await.len(), 1);
    assert!(b.state.lock().await.invite.is_none());
    a.shutdown();
    b.shutdown();
    c.shutdown();
    server.abort();
}

#[tokio::test]
async fn invitation_rotation_and_expiry_fence_open_handshakes() {
    let a = service('A', Arc::default()).await;
    let b = service('B', Arc::default()).await;
    let (route, server) = serve(&b).await;
    for replace in [true, false] {
        let code = invite(&b).await;
        let (mut ch, _) = a.begin(&route, &code).await.unwrap();
        if replace {
            invite(&b).await;
        } else {
            b.state.lock().await.invite.as_mut().unwrap().expires = now() - 1;
        }
        ch.send(Frame::Commit {
            token: random(32),
            key: rand::random(),
        })
        .await
        .unwrap();
        assert_eq!(ch.read().await.err(), Some(Problem::Expired));
        assert!(snapshot(&b).await.is_empty());
    }
    a.shutdown();
    b.shutdown();
    server.abort();
}

#[tokio::test]
async fn ordered_routes_fall_back_and_preserve_the_peer() {
    let a = service('A', Arc::default()).await;
    let b = service('B', Arc::default()).await;
    let (primary, first) = serve(&b).await;
    let (backup, second) = serve(&b).await;
    pair(&a, &b, &primary).await;
    let revision = snapshot(&a).await[0].revision.clone();
    let routes = vec![primary, backup.clone()];
    first.abort();
    let _ = first.await;
    a.run(
        Command::Routes {
            revision,
            routes: routes.clone(),
        },
        String::new(),
    )
    .await
    .unwrap();
    timeout(Duration::from_secs(8), async {
        loop {
            let l = snapshot(&a).await.remove(0);
            if l.status == Status::Online && l.active_route == Some(1) {
                assert_eq!(l.peer.id, b.local.id);
                assert_eq!(l.routes, routes);
                assert_eq!(
                    l.route_states,
                    vec![RouteState::Unavailable, RouteState::Active]
                );
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let revision = snapshot(&a).await[0].revision.clone();
    a.run(
        Command::Routes {
            revision,
            routes: vec![backup],
        },
        String::new(),
    )
    .await
    .unwrap();
    let l = wait_for(&a, Status::Online).await;
    assert_eq!(l.active_route, Some(0));
    a.shutdown();
    b.shutdown();
    second.abort();
}

#[tokio::test]
async fn reverse_unlink_while_offline_delivers_revocation_on_resume() {
    let vault = Arc::new(Memory::default());
    let a = service('A', vault.clone()).await;
    let b = service('B', Arc::default()).await;
    let (route, server) = serve(&b).await;
    pair(&a, &b, &route).await;
    a.shutdown();
    let incoming = wait_for(&b, Status::Offline).await;
    b.run(
        Command::Unlink {
            revision: incoming.revision,
        },
        String::new(),
    )
    .await
    .unwrap();
    assert!(snapshot(&b).await.is_empty());
    let a = service('A', vault).await;
    let revoked = wait_for(&a, Status::Revoked).await;
    assert_eq!(
        a.run(
            Command::Check {
                revision: revoked.revision,
                route
            },
            String::new()
        )
        .await
        .err(),
        Some(Problem::Revoked)
    );
    timeout(Duration::from_secs(3), async {
        while !b.state.lock().await.book.records.is_empty() {
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("acknowledged revocation retires the tombstone");
    a.shutdown();
    b.shutdown();
    server.abort();
}

#[tokio::test]
async fn failed_storage_does_not_publish_link_or_consume_invitation() {
    struct ReadOnly;
    impl Vault for ReadOnly {
        fn load(&self) -> Result<Option<String>> {
            Ok(None)
        }
        fn save(&self, _: &str) -> Result<()> {
            Err(Problem::Storage)
        }
    }
    let a = service('A', Arc::default()).await;
    let b = Links::start(machine('B'), Arc::new(ReadOnly))
        .await
        .unwrap();
    let (route, server) = serve(&b).await;
    let code = invite(&b).await;
    let reply = a
        .run(
            Command::Pair {
                code: code.clone(),
                route: route.clone(),
                peer_id: b.local.id.clone(),
            },
            String::new(),
        )
        .await;
    assert_eq!(reply.err(), Some(Problem::Storage));
    assert!(snapshot(&a).await.is_empty() && snapshot(&b).await.is_empty());
    assert!(a.begin(&route, &code).await.is_ok());
    a.shutdown();
    b.shutdown();
    server.abort();
}
