//! Typed thread opening over the process-local registry.
use crate::{core::ClientCore, rpc::JsonRpcRequestTransport};
use pioneer_protocol::Thread;

impl ClientCore {
    pub fn open_thread_by_id(&self, id: &str) -> anyhow::Result<()> {
        self.open_thread_observed(id, pioneer_observability::opening::Fact::IdOnly)
    }
    fn open_thread_observed(
        &self,
        id: &str,
        source: pioneer_observability::opening::Fact,
    ) -> anyhow::Result<()> {
        let opening = self.begin_opening(Some(id), source);
        let correlation = opening.correlation();
        // An ID-only open selects its store after the ACK. Cover the gap
        // until page admission, including concurrent opens and failures.
        self.thread_registry
            .lock()
            .expect("thread registry poisoned")
            .opening_selections += 1;
        let result = correlation.run(|| {
            anyhow::ensure!(
                !id.trim().is_empty() && !self.is_stopped(),
                "thread_open_cancelled"
            );
            self.open_existing_thread_subscription(id, &opening)
        });
        {
            let mut registry = self
                .thread_registry
                .lock()
                .expect("thread registry poisoned");
            registry.opening_selections -= 1;
            self.resume_directory_refresh(&mut registry);
        }
        if let Err(error) = &result {
            opening.finish(super::opening::failure(error));
        }
        result
    }

    /// A cached record is only a target hint; subscription authority is unchanged.
    pub fn open_thread(&self, thread: Thread) -> anyhow::Result<()> {
        self.open_thread_observed(&thread.id, pioneer_observability::opening::Fact::CachedHint)
    }
    /// Reuses the canonical Workspace draft before creating a new one.
    pub fn open_workspace_draft(
        &self,
        transport: &impl JsonRpcRequestTransport,
        workspace: &str,
        visibility: pioneer_protocol::ThreadVisibility,
    ) -> anyhow::Result<String> {
        anyhow::ensure!(
            !workspace.trim().is_empty() && !self.is_stopped(),
            "thread_draft_cancelled"
        );
        if let Some(id) = self.thread_workspace_draft(workspace) {
            self.activate_thread(Some(&id), Some(workspace));
            return Ok(id);
        }
        self.create_workspace_thread_draft(transport, workspace, visibility)
    }

    /// Retires all thread leases when a shell leaves the authenticated session.
    pub fn close_thread_sessions(&self, transport: &impl JsonRpcRequestTransport) -> Vec<String> {
        let ids: Vec<String> = self.thread_snapshots().into_keys().collect();
        self.clear_thread_stores();
        for id in &ids {
            let _ = crate::transport::ws::command_sender::thread_unsubscribe(transport, id.clone());
        }
        ids
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct ThreadRead {
        core: std::sync::Weak<ClientCore>,
        replace_route: u8,
        revoke: bool,
        revoke_on_start: bool,
        returned_id: &'static str,
        calls: AtomicUsize,
    }
    impl JsonRpcRequestTransport for ThreadRead {
        fn send_json_rpc_request(
            &self,
            _: String,
            payload: String,
            response: crate::rpc::JsonRpcResponseSender,
        ) -> Result<(), String> {
            let core = self
                .core
                .upgrade()
                .ok_or_else(|| "fixture core dropped".to_owned())?;
            self.calls.fetch_add(1, Ordering::SeqCst);
            let request: serde_json::Value = serde_json::from_str(&payload).unwrap();
            assert!(matches!(request["method"].as_str(), Some("thread/open")));
            if self.revoke_on_start && request["method"] == "thread/open" {
                core.begin_authorization_epoch(None);
            }
            if self.replace_route > 0 {
                core.navigate(
                    crate::navigation::NavigationIntent::SelectWorkspace {
                        workspace_id: Some("replacement".into()),
                    },
                    None,
                );
            }
            if self.replace_route == 2 {
                core.navigate(
                    crate::navigation::NavigationIntent::SelectWorkspace { workspace_id: None },
                    None,
                );
            }
            if self.revoke {
                core.invalidate_authorization_revision(9);
            }
            response
                .send(Ok(serde_json::json!({"thread": {
                    "id": self.returned_id, "workspace_id": "workspace", "preview": "Synthetic",
                    "mode": "Chat", "model": "model", "model_provider": "provider",
                    "created_at": 1, "updated_at": 1, "status": "Idle", "turns": []
                }, "sandbox": pioneer_protocol::SandboxPolicy::from_mode(pioneer_protocol::SandboxMode::FullAccess)})))
                .map_err(|error| error.to_string())
        }
    }
    fn connected_core() -> Arc<ClientCore> {
        let core = crate::catalog_test_support::settings_client();
        let event = crate::transport::ws::GatewayWsEvent::Connected {
            connection_id: 7,
            endpoint_id: "endpoint".into(),
            endpoint_name: "Synthetic".into(),
            gateway_base_url: pioneer_protocol::GatewayBaseUrl::parse_presentation(
                "https://synthetic.invalid",
            )
            .unwrap(),
        };
        core.transport_runtime()
            .ws_command_sender()
            .set_http_session_access_for_test(Some(crate::transport::http::GatewayHttpAccess {
                gateway_base_url: pioneer_protocol::GatewayBaseUrl::parse_presentation(
                    "https://synthetic.invalid",
                )
                .unwrap(),
                gateway_id: pioneer_protocol::GatewayId::new("GAAAAAAAAAAAAAAAAAAAA").unwrap(),
                session_id: pioneer_protocol::AuthSessionId::new("SAAAAAAAAAAAAAAAAAAAA").unwrap(),
                generation: 7,
                access_expires_at_unix: u64::MAX,
                access_token: pioneer_protocol::AuthSecretString::new("synthetic"),
            }));
        core.transport_runtime().inject_test_event(event.clone());
        core.transport_runtime().drain_ws_events();
        {
            let mut session = core.gateway_session.lock().unwrap();
            session.observe_transport(&event);
            core.publish_gateway_session(&session);
        }

        core
    }

    #[test]
    fn authoritative_open_selects_once_and_late_subscription_cannot_restore_revoked_data() {
        for revoke_on_start in [false, true] {
            let core = connected_core();

            let transport = Arc::new(ThreadRead {
                core: Arc::downgrade(&core),
                replace_route: 0,
                revoke: false,
                revoke_on_start,
                returned_id: "thread",
                calls: AtomicUsize::new(0),
            });
            *core
                .transport_runtime()
                .ws_command_sender()
                .test_requests
                .lock()
                .unwrap() = Some(transport.clone());
            let result = core.open_thread_by_id("thread");
            assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
            assert_eq!(result.is_err(), revoke_on_start);
            if revoke_on_start {
                assert!(core.thread_snapshot("thread").is_none());
                assert!(core.navigation_snapshot().active_thread_id().is_none());
            } else {
                assert_eq!(
                    core.navigation_snapshot().active_thread_id(),
                    Some("thread")
                );
                let budget = crate::rpc::RequestBudget::new(
                    std::time::Instant::now() + crate::rpc::RPC_REQUEST_TIMEOUT,
                );
                core.ensure_thread_subscription("thread", "workspace", &budget)
                    .unwrap();
                assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
                assert_eq!(
                    core.thread_snapshot("thread")
                        .unwrap()
                        .coordinator()
                        .thread()
                        .unwrap()
                        .preview,
                    "Synthetic"
                );
            }
        }
    }

    #[test]
    fn thread_open_cannot_follow_a_replaced_route_or_accept_a_different_thread() {
        for (replace_route, revoke, returned_id) in [
            (1, false, "thread"),
            (2, false, "thread"),
            (0, false, "other"),
            (0, true, "thread"),
        ] {
            let core = connected_core();
            let transport = Arc::new(ThreadRead {
                core: Arc::downgrade(&core),
                replace_route,
                revoke,
                revoke_on_start: false,
                returned_id,
                calls: AtomicUsize::new(0),
            });
            *core
                .transport_runtime()
                .ws_command_sender()
                .test_requests
                .lock()
                .unwrap() = Some(transport.clone());
            let _error = core.open_thread_by_id("thread").unwrap_err();
            assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
            // Navigation retirement does not invalidate a successful shared subscription.
            assert_eq!(core.thread_snapshot("thread").is_some(), replace_route > 0);
            assert!(core.thread_snapshot("other").is_none());
            assert_eq!(
                core.navigation_snapshot().workspace_id(),
                (replace_route == 1).then_some("replacement")
            );
        }
    }
}
