//! WebSocket message decoding helpers.

use super::{
    GatewayWsEvent,
    frames::{fail_pending_transfer_chunks, upload_chunk_key},
};
use crate::rpc::{
    PendingJsonRpcRequests, decode_json_rpc_response_value, fail_pending_json_rpc_requests,
};
use pioneer_protocol::{
    ArtifactUploadChunkAckNotification, GatewayNotification, JsonRpcNotification,
    SkillsUploadChunkAckNotification, constants::events,
};
use serde_json::Value as JsonValue;
use std::{collections::HashMap, sync::mpsc::Sender};

pub fn process_text_payload(
    payload: &str,
    connection_id: u64,
    pending_requests: &mut PendingJsonRpcRequests,
    pending_upload_chunks: &mut HashMap<
        String,
        Sender<std::result::Result<SkillsUploadChunkAckNotification, String>>,
    >,
    pending_artifact_upload_chunks: &mut PendingJsonRpcRequests,
    event_tx: &super::client::GatewayWsEventSender,
) -> Option<GatewayNotification> {
    let received_at = pioneer_observability::telemetry_enabled().then(std::time::Instant::now);
    let mut decode = pioneer_observability::updates::StageObservation::start(
        pioneer_observability::updates::Stage::ClientDecode,
    );
    let value = match serde_json::from_str::<JsonValue>(payload) {
        Ok(value) => value,
        Err(_) => {
            decode.finish(pioneer_observability::updates::Fact::Rejected);
            return None;
        }
    };

    if let Some((response_id, response)) = decode_json_rpc_response_value(&value) {
        let Some(response_tx) = pending_requests.remove(response_id.as_str()) else {
            decode.finish(pioneer_observability::updates::Fact::Rejected);
            return None;
        };

        let _ = response_tx.send(response);
        decode.finish(pioneer_observability::updates::Fact::Returned);
        return None;
    }

    let mut notification = match serde_json::from_value::<JsonRpcNotification>(value) {
        Ok(notification) => notification,
        Err(_) => {
            decode.finish(pioneer_observability::updates::Fact::Rejected);
            return None;
        }
    };

    let mut update = notification.params.as_mut().and_then(|params| {
        pioneer_observability::updates::receive(&notification.method, params, connection_id).0
    });
    if let Some(update) = update.as_mut() {
        update.received_at(received_at);
    }
    if let Some(params) = notification.params.as_mut() {
        pioneer_observability::turn_startup::observe_notification(&notification.method, params);
        pioneer_observability::turn_startup::strip_notification_metadata(params);
    }

    if notification.method == events::SKILLS_UPLOAD_CHUNK_ACK
        && let Some(params) = notification.params.clone()
        && let Ok(ack) = serde_json::from_value::<SkillsUploadChunkAckNotification>(params)
    {
        let key = upload_ack_key(ack.upload_id.as_str(), ack.offset);
        if let Some(response_tx) = pending_upload_chunks.remove(&key) {
            let _ = response_tx.send(match &ack.error {
                Some(error) => Err(error.clone()),
                None => Ok(ack.clone()),
            });
        }
    }

    if notification.method == events::ARTIFACT_UPLOAD_CHUNK_ACK
        && let Some(params) = notification.params.clone()
        && let Ok(ack) = serde_json::from_value::<ArtifactUploadChunkAckNotification>(params)
    {
        let key = upload_ack_key(ack.upload_id.as_str(), ack.offset);
        if let Some(response_tx) = pending_artifact_upload_chunks.remove(&key) {
            let _ = response_tx.send(Ok(serde_json::to_value(&ack).expect("artifact chunk ACK")));
        }
    }

    let notification = GatewayNotification::from_jsonrpc(notification);
    if let Some(notification) = notification.clone() {
        let send = || {
            event_tx.send(GatewayWsEvent::Notification {
                connection_id,
                notification,
            })
        };
        let _ = if let Some(update) = update {
            update.run(send)
        } else {
            send()
        };
    }
    decode.finish(pioneer_observability::updates::Fact::Returned);
    notification
}

pub fn upload_ack_key(upload_id: &str, offset: u64) -> String {
    upload_chunk_key(upload_id, offset)
}

pub fn fail_pending_requests(pending_requests: &mut PendingJsonRpcRequests, error: &str) {
    fail_pending_json_rpc_requests(pending_requests, error);
}

pub fn fail_pending_upload_chunks(
    pending_upload_chunks: &mut HashMap<
        String,
        Sender<std::result::Result<SkillsUploadChunkAckNotification, String>>,
    >,
    error: &str,
) {
    fail_pending_transfer_chunks(pending_upload_chunks, error);
}

pub fn fail_pending_artifact_upload_chunks(
    pending_upload_chunks: &mut PendingJsonRpcRequests,
    error: &str,
) {
    pending_upload_chunks.fail_all(error);
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_protocol::{
        AccessChangeKind, AccessChangeOutcome, GatewayNotification, TurnItem, WorkspaceChangeKind,
        constants::events,
    };
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn decode_routes_unknown_gateway_notification() {
        let (event_tx, event_rx) = std::sync::mpsc::channel();
        let event_tx = super::super::client::GatewayWsEventSender::from(event_tx);
        let mut pending_requests = PendingJsonRpcRequests::default();
        let mut pending_upload_chunks = HashMap::new();
        let mut pending_artifact_upload_chunks = PendingJsonRpcRequests::default();
        let payload = json!({
            "jsonrpc": "2.0",
            "method": "item/tool.started",
            "params": {
                "thread_id": "thr_123",
                "turn_id": "turn_123",
                "name": "tool-call"
            }
        })
        .to_string();

        process_text_payload(
            payload.as_str(),
            17,
            &mut pending_requests,
            &mut pending_upload_chunks,
            &mut pending_artifact_upload_chunks,
            &event_tx,
        );

        let event = event_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("expected websocket event")
            .value;
        assert!(matches!(
            event,
            GatewayWsEvent::Notification {
                connection_id: 17,
                notification: GatewayNotification::Unknown(_),
            }
        ));
    }

    #[test]
    fn decode_routes_typed_item_completed_notification() {
        let (event_tx, event_rx) = std::sync::mpsc::channel();
        let event_tx = super::super::client::GatewayWsEventSender::from(event_tx);
        let mut pending_requests = PendingJsonRpcRequests::default();
        let mut pending_upload_chunks = HashMap::new();
        let mut pending_artifact_upload_chunks = PendingJsonRpcRequests::default();
        let payload = json!({
            "jsonrpc": "2.0",
            "method": events::ITEM_COMPLETED,
            "params": {
                "workspace_id": "ws_1",
                "thread_id": "thread_parent000001",
                "turn_id": "turn_parent0000001",
                "item": {
                    "type": "task",
                    "id": "task_item_review001",
                    "taskId": "task_review00000001",
                    "runId": "run_review000000001",
                    "parentTaskId": null,
                    "rootTaskId": null,
                    "title": "Review child work",
                    "status": "waiting_review",
                    "triggerKind": "immediate",
                    "executorKind": "agent",
                    "childThreadId": "thread_child0000001",
                    "childTurnId": "turn_child000000001",
                    "agentRole": "worker",
                    "depth": 0,
                    "maxDepth": 3,
                    "nextFireAt": null,
                    "resultPreview": null,
                    "errorPreview": null,
                    "createdAt": 10,
                    "updatedAt": 20
                }
            }
        })
        .to_string();

        process_text_payload(
            payload.as_str(),
            17,
            &mut pending_requests,
            &mut pending_upload_chunks,
            &mut pending_artifact_upload_chunks,
            &event_tx,
        );

        let event = event_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("expected websocket event")
            .value;
        let GatewayWsEvent::Notification {
            notification: GatewayNotification::ItemCompleted(notification),
            ..
        } = event
        else {
            panic!("unexpected event");
        };
        assert!(matches!(notification.item, TurnItem::Task { .. }));
    }

    #[test]
    fn decode_routes_thread_updated_notification() {
        let (event_tx, event_rx) = std::sync::mpsc::channel();
        let event_tx = super::super::client::GatewayWsEventSender::from(event_tx);
        let mut pending_requests = PendingJsonRpcRequests::default();
        let mut pending_upload_chunks = HashMap::new();
        let mut pending_artifact_upload_chunks = PendingJsonRpcRequests::default();
        let payload = json!({
            "jsonrpc": "2.0",
            "method": "thread/updated",
            "params": {
                "thread": {
                    "workspace_id": "ws_123",
                    "id": "thr_123",
                    "name": "New title",
                    "preview": "",
                    "mode": "Chat",
                    "model": "gpt-5.4",
                    "model_provider": "openai",
                    "created_at": 0,
                    "updated_at": 0,
                    "status": "Idle",
                    "turns": []
                }
            }
        })
        .to_string();

        process_text_payload(
            payload.as_str(),
            17,
            &mut pending_requests,
            &mut pending_upload_chunks,
            &mut pending_artifact_upload_chunks,
            &event_tx,
        );

        let event = event_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("expected websocket event")
            .value;
        let GatewayWsEvent::Notification {
            notification: GatewayNotification::ThreadUpdated(notification),
            ..
        } = event
        else {
            panic!("unexpected event");
        };
        assert_eq!(notification.thread.workspace_id, "ws_123");
        assert_eq!(notification.thread.id, "thr_123");
        assert_eq!(notification.thread.name.as_deref(), Some("New title"));
    }

    #[test]
    fn decode_routes_workspace_changed_notification() {
        let (event_tx, event_rx) = std::sync::mpsc::channel();
        let event_tx = super::super::client::GatewayWsEventSender::from(event_tx);
        let mut pending_requests = PendingJsonRpcRequests::default();
        let mut pending_upload_chunks = HashMap::new();
        let mut pending_artifact_upload_chunks = PendingJsonRpcRequests::default();
        let payload = json!({
            "jsonrpc": "2.0",
            "method": events::WORKSPACE_CHANGED,
            "params": {
                "kind": "updated",
                "workspace": {
                    "id": "ws_123",
                    "name": "Renamed Workspace",
                    "is_active": true,
                    "is_current": false,
                    "created_at": 1,
                    "updated_at": 2
                }
            }
        })
        .to_string();

        process_text_payload(
            payload.as_str(),
            17,
            &mut pending_requests,
            &mut pending_upload_chunks,
            &mut pending_artifact_upload_chunks,
            &event_tx,
        );

        let event = event_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("expected websocket event")
            .value;
        let GatewayWsEvent::Notification {
            notification: GatewayNotification::WorkspaceChanged(notification),
            ..
        } = event
        else {
            panic!("unexpected event");
        };
        assert_eq!(notification.kind, WorkspaceChangeKind::Updated);
        assert_eq!(notification.workspace.id, "ws_123");
        assert_eq!(notification.workspace.name, "Renamed Workspace");
    }

    #[test]
    fn decode_routes_minimal_access_changed_notification() {
        let (event_tx, event_rx) = std::sync::mpsc::channel();
        let event_tx = super::super::client::GatewayWsEventSender::from(event_tx);
        let mut pending_requests = PendingJsonRpcRequests::default();
        let mut pending_upload_chunks = HashMap::new();
        let mut pending_artifact_upload_chunks = PendingJsonRpcRequests::default();
        let payload = json!({
            "jsonrpc": "2.0",
            "method": events::ACCESS_CHANGED,
            "params": {
                "authorization_revision": 19,
                "workspace_id": "ws_revoked",
                "outcome": "revoked",
                "change": "workspace_membership"
            }
        })
        .to_string();

        process_text_payload(
            payload.as_str(),
            17,
            &mut pending_requests,
            &mut pending_upload_chunks,
            &mut pending_artifact_upload_chunks,
            &event_tx,
        );

        let event = event_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("expected websocket event")
            .value;
        let GatewayWsEvent::Notification {
            notification: GatewayNotification::AccessChanged(notification),
            ..
        } = event
        else {
            panic!("unexpected event");
        };
        assert_eq!(notification.authorization_revision, 19);
        assert_eq!(notification.workspace_id, "ws_revoked");
        assert_eq!(notification.outcome, AccessChangeOutcome::Revoked);
        assert_eq!(notification.change, AccessChangeKind::WorkspaceMembership);
    }

    #[test]
    fn decode_routes_artifact_upload_ack_to_pending_sender() {
        let (event_tx, _event_rx) = std::sync::mpsc::channel();
        let event_tx = super::super::client::GatewayWsEventSender::from(event_tx);
        let mut pending_requests = PendingJsonRpcRequests::default();
        let mut pending_upload_chunks = HashMap::new();
        let mut pending_artifact_upload_chunks = PendingJsonRpcRequests::default();
        let (ack_tx, ack_rx) = std::sync::mpsc::channel();
        pending_artifact_upload_chunks.insert(
            upload_ack_key("artifact_upload_1", 0),
            crate::rpc::JsonRpcResponseSender::new(
                ack_tx,
                std::time::Instant::now() + Duration::from_secs(1),
            ),
        );
        let payload = json!({
            "jsonrpc": "2.0",
            "method": events::ARTIFACT_UPLOAD_CHUNK_ACK,
            "params": {
                "workspace_id": "ws_1",
                "upload_id": "artifact_upload_1",
                "offset": 0,
                "len": 5,
                "received_bytes": 5,
                "next_offset": 5
            }
        })
        .to_string();

        process_text_payload(
            payload.as_str(),
            17,
            &mut pending_requests,
            &mut pending_upload_chunks,
            &mut pending_artifact_upload_chunks,
            &event_tx,
        );

        let ack = ack_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("expected artifact ack")
            .expect("ack should be ok");
        let ack: ArtifactUploadChunkAckNotification = serde_json::from_value(ack).unwrap();
        assert_eq!(ack.workspace_id, "ws_1");
        assert_eq!(ack.upload_id, "artifact_upload_1");
        assert!(pending_artifact_upload_chunks.is_empty());
    }

    #[test]
    fn decode_routes_json_rpc_response_to_pending_request() {
        let mut pending_requests = PendingJsonRpcRequests::default();
        let mut pending_upload_chunks = HashMap::new();
        let mut pending_artifact_upload_chunks = PendingJsonRpcRequests::default();
        let (response_tx, response_rx) = std::sync::mpsc::channel();
        pending_requests.insert(
            "req_1".to_owned(),
            crate::rpc::JsonRpcResponseSender::new(
                response_tx,
                std::time::Instant::now() + crate::rpc::RPC_REQUEST_TIMEOUT,
            ),
        );
        let (event_tx, event_rx) = std::sync::mpsc::channel();
        let event_tx = super::super::client::GatewayWsEventSender::from(event_tx);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": "req_1",
            "result": { "ok": true }
        })
        .to_string();

        process_text_payload(
            payload.as_str(),
            17,
            &mut pending_requests,
            &mut pending_upload_chunks,
            &mut pending_artifact_upload_chunks,
            &event_tx,
        );

        assert!(event_rx.try_recv().is_err());
        assert_eq!(
            response_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("response"),
            Ok(json!({ "ok": true }))
        );
        assert!(pending_requests.is_empty());
    }
}

#[cfg(test)]
mod update_handoff_tests {
    use super::*;
    #[test]
    fn typed_delta_and_optional_correlation_survive_the_real_event_channel() {
        let _lock = crate::OBSERVABILITY_TEST_LOCK.lock().unwrap();
        let old = pioneer_observability::telemetry_enabled();
        pioneer_observability::set_telemetry_enabled(true);
        let payload = serde_json::json!({"jsonrpc":"2.0","method":"item/agent_message/delta","params":{
            "workspace_id":"workspace","thread_id":"thread","turn_id":"turn","item_id":"item","delta":"abc",
            "_pioneer_update":{"v":1,"trace":"11111111111111111111111111111111","span":"2222222222222222","flags":1,"origin":0,"complete":true},
            "_pioneer_telemetry":{"not_a_valid_startup":true}
        }}).to_string();
        let (sender, receiver) = std::sync::mpsc::channel();
        let sender = super::super::client::GatewayWsEventSender::from(sender);
        process_text_payload(
            &payload,
            17,
            &mut Default::default(),
            &mut Default::default(),
            &mut Default::default(),
            &sender,
        );
        let (event, work) = receiver.recv().unwrap().received(
            pioneer_observability::work::Boundary::EventLane,
            pioneer_observability::work::WorkKind::Event,
            pioneer_observability::work::ExecutorRole::ClientController,
        );
        assert!(matches!(event, GatewayWsEvent::Notification {
            connection_id:17, notification: GatewayNotification::ItemDelta(ref delta)
        } if delta.delta == "abc"));
        work.run(|| {
            let context =
                pioneer_observability::updates::capture().expect("selected decoder sidecar");
            assert_eq!(context.hint().unwrap().item.as_deref(), Some("item"));
            assert!(context.elapsed().is_some());
            assert_eq!(
                pioneer_observability::work::current().unwrap().trace_id,
                Some([0x11; 16])
            );
        });
        pioneer_observability::set_telemetry_enabled(old);
    }
}
