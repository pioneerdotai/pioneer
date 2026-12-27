//! Typed gateway RPC command layer.

pub mod request;
pub mod validation;

pub use request::{
    INVALID_JSON_RPC_RESPONSE_PAYLOAD_MESSAGE, JSON_RPC_REQUEST_FAILED_MESSAGE,
    JsonRpcAuthorizationFailure, JsonRpcRequestPayload, JsonRpcRequestTransport,
    JsonRpcResponseError, JsonRpcResponseResult, JsonRpcResponseSender, PendingJsonRpcRequests,
    RPC_REQUEST_TIMEOUT, RPC_UNSUBSCRIBE_TIMEOUT, WEBSOCKET_WORKER_UNAVAILABLE_MESSAGE,
    build_json_rpc_request_payload, decode_json_rpc_response_value, deserialize_json_rpc_result,
    fail_pending_json_rpc_requests, json_rpc_authorization_failure, json_rpc_response_error,
    new_request_id, request_timeout_message, send_json_rpc_request_typed,
    send_json_rpc_request_value,
};

pub(crate) use request::{BudgetedTransport, RequestBudget};

/// Linked admission includes catalog validation and a round trip to the
/// execution Gateway. It may consume the shared Composer budget, never extend it.
pub(crate) const COMPOSER_ADMISSION_TIMEOUT: std::time::Duration =
    RPC_REQUEST_TIMEOUT.saturating_mul(5);
