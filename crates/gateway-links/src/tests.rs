use super::*;
use axum::{Router, extract::WebSocketUpgrade, routing::get};
use std::sync::Mutex as Lock;
use tokio::time::{sleep, timeout};

#[test]
fn composer_catalog_uses_legacy_queries_if_either_side_lacks_presentation() {
    let query = |identity| Query::Composer {
        publication: "space".into(),
        identity,
    };
    let id = pioneer_protocol::AgentIdentityId::new("A12345678901234567890").unwrap();
    for (client, peer) in [(false, true), (true, false), (false, false)] {
        let negotiated = |identity| {
            query(identity)
                .with_model_presentation(client)
                .with_model_presentation(peer)
        };
        assert!(
            matches!(negotiated(None), Query::Agents { publication } if publication == "space")
        );
        assert!(
            matches!(negotiated(Some(id.clone())), Query::Models { publication, identity } if publication == "space" && identity == id)
        );
    }
}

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

struct CatalogFixture(char);
impl CatalogSource for CatalogFixture {
    fn read(
        &self,
        _: String,
        query: Query,
    ) -> futures_util::future::BoxFuture<'static, Result<Catalog>> {
        let id = self.0;
        Box::pin(async move {
            match query {
                Query::Resources {
                    publication,
                    section: pioneer_protocol::linked_tasks::ResourceSection::McpTools { server_id },
                } if publication == "project" && server_id == "server-b" => Ok(Catalog::Resources(
                    (0..350)
                        .map(|n| pioneer_protocol::linked_tasks::ResourceRow::Mcp {
                            server_id: server_id.clone(),
                            scope: pioneer_protocol::McpScopeKind::Workspace,
                            name: "demo".into(),
                            label: format!("{id}/tool-{n}"),
                            tool: Some(format!("tool-{n}")),
                            tools_count: 350,
                            description: "Описание".repeat(500),
                        })
                        .collect(),
                )),
                Query::Spaces => Ok(Catalog::Spaces(
                    (0..350)
                        .map(|n| Space {
                            id: n.to_string(),
                            name: format!("{id} · Проект {n}"),
                        })
                        .collect(),
                )),
                Query::Composer {
                    publication,
                    identity: Some(_),
                } if publication == "large" => Ok(Catalog::Models(vec![
                    pioneer_protocol::AgentToolExecutorModels {
                        provider_id: "large".into(),
                        display_name: "Many models".into(),
                        backend: pioneer_protocol::AgentToolBackendKind::Api,
                        default_model_id: Some("model-0".into()),
                        unavailable_reason: None,
                        models: (0..4096)
                            .map(|i| pioneer_protocol::AgentToolModelOption {
                                id: format!("model-{i}"),
                                display_name: "М".repeat(1024),
                                description: Some(format!("Описание {i}")),
                                reasoning: None,
                            })
                            .collect(),
                    },
                ])),
                Query::Agents { publication } if publication == "slow" => {
                    sleep(Duration::from_millis(300)).await;
                    Ok(Catalog::Agents(vec![]))
                }
                _ => Err(Problem::Forbidden),
            }
        })
    }
}

#[tokio::test]
async fn resource_pages_use_the_negotiated_session_and_preserve_scoped_tool_identity() {
    use pioneer_protocol::linked_tasks::{ResourceRow, ResourceSection};
    let a = service('A', Arc::default()).await;
    let b = service('B', Arc::default()).await;
    a.attach_catalog(Arc::new(CatalogFixture('A')));
    b.attach_catalog(Arc::new(CatalogFixture('B')));
    let (route, server) = serve(&b).await;
    pair(&a, &b, &route).await;
    let peer = a.peers().await.pop().unwrap();
    assert!(peer.resources);
    let query = |server: &str| Query::Resources {
        publication: "project".into(),
        section: ResourceSection::McpTools {
            server_id: server.into(),
        },
    };
    assert!(matches!(
        a.read_catalog(&peer, query("other")).await,
        Err(Problem::Forbidden)
    ));
    let Catalog::Resources(rows) = a.read_catalog(&peer, query("server-b")).await.unwrap() else {
        panic!()
    };
    assert_eq!(rows.len(), 350);
    for (i, row) in rows.into_iter().enumerate() {
        let ResourceRow::Mcp {
            label,
            description,
            server_id,
            ..
        } = row
        else {
            panic!()
        };
        assert_eq!(label, format!("B/tool-{i}"));
        assert_eq!(server_id, "server-b");
        assert_eq!(description, "Описание".repeat(500));
    }
    {
        let mut state = a.state.lock().await;
        for live in state.live.values_mut() {
            live.resources.clear();
        }
    }
    assert!(matches!(
        a.read_catalog(&peer, query("server-b")).await,
        Err(Problem::Incompatible)
    ));
    assert!(matches!(
        a.read_catalog(&peer, Query::Spaces).await,
        Ok(Catalog::Spaces(_))
    ));
    a.shutdown();
    b.shutdown();
    server.abort();
}

#[tokio::test]
async fn catalog_both_ways_fragmentation_concurrency_pause_and_pairing_lifetime() {
    let vault = Arc::new(Memory::default());
    let a = service('A', vault.clone()).await;
    let b = service('B', Arc::default()).await;
    a.attach_catalog(Arc::new(CatalogFixture('A')));
    b.attach_catalog(Arc::new(CatalogFixture('B')));
    let (route, server) = serve(&b).await;
    pair(&a, &b, &route).await;
    let ab = a.peers().await.pop().unwrap();
    let ba = b.peers().await.pop().unwrap();
    assert!(ab.compatible && ba.compatible);
    let (from_b, from_a, denied) = tokio::join!(
        a.read_catalog(&ab, Query::Spaces),
        b.read_catalog(&ba, Query::Spaces),
        a.read_catalog(
            &ab,
            Query::Agents {
                publication: "hidden".into()
            }
        )
    );
    assert_eq!(denied.err(), Some(Problem::Forbidden));
    for (result, name) in [(from_b, "B"), (from_a, "A")] {
        let Catalog::Spaces(spaces) = result.unwrap() else {
            panic!()
        };
        assert_eq!(spaces.len(), 350);
        assert_eq!(spaces[349].name, format!("{name} · Проект 349"));
    }
    let (late, paused) = tokio::join!(
        a.read_catalog(
            &ab,
            Query::Agents {
                publication: "slow".into()
            }
        ),
        async {
            sleep(Duration::from_millis(30)).await;
            a.run(
                Command::Pause {
                    revision: ab.revision.clone(),
                    paused: true,
                },
                String::new(),
            )
            .await
        }
    );
    assert!(paused.is_ok() && late.is_err());
    let paused = a.peers().await.pop().unwrap();
    assert_eq!(paused.pairing, ab.pairing);
    assert!(a.read_catalog(&paused, Query::Spaces).await.is_err());
    wait_for(&b, Status::Paused).await;
    a.shutdown();
    let a = service('A', vault).await;
    assert_eq!(a.peers().await[0].pairing, ab.pairing);
    a.run(
        Command::Unlink {
            revision: paused.revision,
        },
        String::new(),
    )
    .await
    .unwrap();
    let revoked = wait_for(&b, Status::Revoked).await;
    b.run(
        Command::Unlink {
            revision: revoked.revision,
        },
        String::new(),
    )
    .await
    .unwrap();
    assert!(a.peers().await.is_empty());
    pair(&a, &b, &route).await;
    assert_ne!(a.peers().await[0].pairing, ab.pairing);
    assert_ne!(b.peers().await[0].pairing, ba.pairing);
    a.shutdown();
    b.shutdown();
    server.abort();
}

#[test]
fn catalog_capability_is_optional_for_v1_peers() {
    let old = machine('B');
    let v1 = serde_json::json!({"identify":old});
    let Frame::Identify(peer) = serde_json::from_value(v1).unwrap() else {
        panic!()
    };
    assert!(!peer.composer);
    assert!(!peer.resources);
    assert!(!peer.model_presentation);
    assert_eq!(peer.attached, 0);
    assert_eq!(peer.catalog, 0);
    assert!(!peer.catalog_pages);
    let frame = serde_json::to_value(Frame::Identify(wire::LinkIdentity {
        attached: 0,
        composer: true,
        model_presentation: true,
        resources: true,
        machine: old.clone(),
        catalog: 1,
        catalog_pages: true,
        tasks: 0,
    }))
    .unwrap();
    assert_eq!(
        serde_json::from_value::<Machine>(frame["identify"].clone()).unwrap(),
        old
    );
}

#[tokio::test]
async fn catalog_pages_preserve_nested_models_and_queue_more_than_four_requests() {
    let a = service('A', Arc::default()).await;
    let b = service('B', Arc::default()).await;
    b.attach_catalog(Arc::new(CatalogFixture('B')));
    let (route, server) = serve(&b).await;
    pair(&a, &b, &route).await;
    let peer = a.peers().await.pop().unwrap();
    let queue =
        futures_util::future::join_all((0..16).map(|_| a.read_catalog(&peer, Query::Spaces)));
    let big = a.read_catalog(
        &peer,
        Query::Composer {
            publication: "large".into(),
            identity: Some(
                pioneer_protocol::AgentIdentityId::new("A12345678901234567890").unwrap(),
            ),
        },
    );
    let (models, spaces) = tokio::join!(big, queue);
    for result in spaces {
        assert!(matches!(result,Ok(Catalog::Spaces(items)) if items.len()==350));
    }
    let Catalog::Models(providers) = models.unwrap() else {
        panic!()
    };
    assert_eq!(providers.len(), 1);
    assert_eq!(providers[0].models.len(), 4096);
    assert_eq!(providers[0].default_model_id.as_deref(), Some("model-0"));
    for (i, model) in providers[0].models.iter().enumerate() {
        assert_eq!(model.id, format!("model-{i}"));
        assert_eq!(model.display_name, "М".repeat(1024));
        assert_eq!(model.description, Some(format!("Описание {i}")));
    }
    assert_eq!(a.catalog_budget.available_permits(), 128 * 1024 * 1024);
    a.shutdown();
    b.shutdown();
    server.abort();
}

#[tokio::test]
async fn linked_task_frames_use_the_receivers_pairing_and_preserve_request_boundaries() {
    use futures_util::future::BoxFuture;
    use pioneer_protocol::linked_tasks::{TaskAddress, TaskOperation, TaskReply, TaskRequest};

    struct TaskFixture;
    impl TaskSource for TaskFixture {
        fn request(
            &self,
            pairing: String,
            request: TaskRequest,
        ) -> BoxFuture<'static, Result<TaskReply>> {
            Box::pin(async move {
                if request.address.grant_id != "granted" {
                    return Err(Problem::Forbidden);
                }
                Ok(TaskReply::Run(format!(
                    "{pairing}/{}",
                    request.address.request_id
                )))
            })
        }
        fn availability(&self, _: &str, _: bool) {}
        fn revoke(&self, _: String) -> BoxFuture<'static, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn pending_revocation(&self, _: String) -> BoxFuture<'static, Result<bool>> {
            Box::pin(async { Ok(false) })
        }
    }
    let a = service('A', Arc::default()).await;
    let b = service('B', Arc::default()).await;
    a.attach_tasks(Arc::new(TaskFixture));
    b.attach_tasks(Arc::new(TaskFixture));
    let (route, server) = serve(&b).await;
    pair(&a, &b, &route).await;
    let ab = a.peers().await.pop().unwrap();
    let ba = b.peers().await.pop().unwrap();
    let request = |id: &str, grant: &str| TaskRequest {
        address: TaskAddress {
            publication: "space".into(),
            scope_id: "source".into(),
            grant_id: grant.into(),
            request_id: id.into(),
        },
        operation: TaskOperation::State,
    };
    let large = "Шлюз".repeat(1500);
    let (forward, reverse, refused) = tokio::join!(
        a.task(&ab.pairing, request(&large, "granted")),
        b.task(&ba.pairing, request("reverse", "granted")),
        a.task(&ab.pairing, request("other", "withdrawn")),
    );
    assert!(matches!(forward, Ok(TaskReply::Run(s)) if s == format!("{}/{large}", ba.pairing)));
    assert!(matches!(reverse, Ok(TaskReply::Run(s)) if s == format!("{}/reverse", ab.pairing)));
    assert_eq!(refused.err(), Some(Problem::Forbidden));
    a.run(
        Command::Pause {
            revision: ab.revision,
            paused: true,
        },
        String::new(),
    )
    .await
    .unwrap();
    assert!(
        a.task(&ab.pairing, request("paused", "granted"))
            .await
            .is_err()
    );
    a.shutdown();
    b.shutdown();
    server.abort();
}
