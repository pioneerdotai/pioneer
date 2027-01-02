//! Authenticated device subscription. Sender capabilities must never be logged.
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Pioneer,
    Custom,
    Disabled,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    pub version: u8,
    pub mode: Mode,
    pub revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subscription_id: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Bind {
    pub subscription_id: String,
    pub expected_revision: u64,
    pub send_token: String,
}
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Unbind {
    pub subscription_id: String,
    pub expected_revision: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn resolve_only_accepts_an_event_and_subscription_and_encodes_exact_target() {
        let mut params = serde_json::json!({"eventId":"e","subscriptionId":"s"});
        assert!(serde_json::from_value::<Resolve>(params.clone()).is_ok());
        params["threadId"] = "forged".into();
        assert!(serde_json::from_value::<Resolve>(params).is_err());
        assert_eq!(
            serde_json::to_value(Target::Unavailable).unwrap(),
            serde_json::json!({"kind":"unavailable"})
        );
        let target = Target::Request {
            workspace_id: "w".into(),
            thread_id: "t".into(),
            turn_id: "v".into(),
            runtime_id: "r".into(),
            request_id: "q".into(),
            state: RequestState::Resolved,
        };
        let wire = serde_json::to_value(&target).unwrap();
        assert_eq!(
            wire,
            serde_json::json!({"kind":"request","workspaceId":"w","threadId":"t","turnId":"v","runtimeId":"r","requestId":"q","state":"resolved"})
        );
        assert_eq!(serde_json::from_value::<Target>(wire).unwrap(), target);
    }

    #[test]
    fn push_notification_denies_caller_selected_identity_and_origin() {
        for key in ["deviceId", "principalId", "gatewayId", "origin"] {
            let mut params =
                serde_json::json!({"subscriptionId":"s","expectedRevision":0,"sendToken":"t"});
            params[key] = "foreign".into();
            assert!(serde_json::from_value::<Bind>(params).is_err());
        }
        let status = Status {
            version: 1,
            mode: Mode::Disabled,
            revision: 4,
            origin: None,
            subscription_id: None,
        };
        assert_eq!(
            serde_json::to_value(status).unwrap(),
            serde_json::json!({"version":1,"mode":"disabled","revision":4})
        );
    }
}

/// Neither the destination nor the recipient is supplied by the phone.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Resolve {
    pub subscription_id: String,
    pub event_id: String,
}

pub const MAX_DISMISS_EVENTS: usize = 48;

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Reconcile {
    pub subscription_id: String,
    pub event_ids: Vec<String>,
}

/// Only positive receipts. A missing event is not proof of a read.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Reconciled {
    pub event_ids: Vec<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RequestState {
    Pending,
    Resolved,
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, PartialEq, Eq)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum Target {
    Unavailable,
    Task {
        workspace_id: String,
        task_id: String,
        run_id: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        result_turn_ids: Vec<String>,
    },
    Thread {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        event_type: String,
    },
    Request {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        request_id: String,
        runtime_id: String,
        state: RequestState,
    },
    Review {
        workspace_id: String,
        thread_id: String,
        task_id: String,
        run_id: String,
        candidate_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        anchor_turn_id: Option<String>,
    },
    Workflow {
        workspace_id: String,
        thread_id: String,
        turn_id: String,
        workflow_id: String,
        run_id: String,
        outcome: String,
        nested: bool,
    },
    Invitation {
        invitation_id: String,
    },
}
