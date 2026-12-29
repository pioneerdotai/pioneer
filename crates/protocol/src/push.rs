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
