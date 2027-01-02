//! Device subscriptions and event delivery are independent of WebSocket acknowledgements.
use super::{MessageProcessor, auth_handlers, now_timestamp_secs as now};
use crate::{
    authorization::{ActionGateDecision, AuthorizationService, AuthorizedSession, ResourceAction},
    request_context::RequestContext,
};
use pioneer_config::{PushConfig, PushMode};
use pioneer_crud::{
    CrudStore,
    push::{Binding, Change, Subject},
};
use pioneer_keystore::{SecretFilter, SecretId, SecretKind, SecretMeta, SecretStore};
use pioneer_protocol::{
    JsonRpcErrorResponse, RequestId,
    constants::methods,
    push::{Bind, MAX_DISMISS_EVENTS, Mode, Reconcile, Reconciled, Status, Unbind},
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
use uuid::Uuid;
mod resolve;
mod worker;

pub(super) struct PushService {
    mode: Mode,
    origin: Option<String>,
    client: reqwest::Client,
    vault: Arc<dyn SecretStore>,
    key_prefix: String,
    staging: Mutex<()>,
}
type Failure = &'static str;
const UNAVAILABLE: Failure = "unavailable";
const DENIED: Failure = "policy_denied";
const INVALID: Failure = "invalid_input";

fn trusted_origin(raw: &str) -> Option<String> {
    let url = url::Url::parse(raw).ok()?;
    (url.scheme() == "https"
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.path() == "/"
        && url.query().is_none()
        && url.fragment().is_none())
    .then(|| url.origin().ascii_serialization())
}
fn valid_id(id: &str) -> bool {
    Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == id)
}
fn valid_batch(ids: &[String]) -> bool {
    (1..=MAX_DISMISS_EVENTS).contains(&ids.len())
        && ids
            .iter()
            .enumerate()
            .all(|(i, id)| valid_id(id) && !ids[..i].contains(id))
}
fn valid_token(token: &str) -> bool {
    token.len() == 43
        && token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

impl MessageProcessor {
    pub(crate) fn with_push(
        mut self,
        config: &PushConfig,
        gateway_id: &str,
    ) -> anyhow::Result<Self> {
        let (mode, origin) = match config.mode {
            PushMode::Pioneer => (
                Mode::Pioneer,
                Some("https://push.getpioneer.dev".to_owned()),
            ),
            PushMode::Disabled => (Mode::Disabled, None),
            PushMode::Custom => (
                Mode::Custom,
                Some(
                    config
                        .origin
                        .as_deref()
                        .and_then(trusted_origin)
                        .ok_or_else(|| anyhow::anyhow!("push.origin requires an HTTPS origin"))?,
                ),
            ),
        };
        self.push_service = Some(Arc::new(PushService {
            mode,
            origin,
            vault: self.gateway_secrets.push_store(),
            key_prefix: format!("{gateway_id}:"),
            staging: Mutex::new(()),
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .https_only(true)
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(15))
                .build()?,
        }));
        Ok(self)
    }
    pub(super) async fn push_rpc(
        &self,
        ctx: &RequestContext,
        proof: &AuthorizedSession,
        id: RequestId,
        method: &str,
        params: Value,
    ) {
        let result = if !auth_handlers::authorized_session_matches(
            ctx,
            proof,
            ResourceAction::SessionReadOwn,
            &ctx.principal().session_id,
        ) {
            Err(DENIED)
        } else if let Some(service) = &self.push_service {
            if method == methods::PUSH_RECONCILE {
                match (
                    service.origin.as_deref(),
                    serde_json::from_value::<Reconcile>(params),
                ) {
                    (Some(origin), Ok(query))
                        if valid_id(&query.subscription_id) && valid_batch(&query.event_ids) =>
                    {
                        let user = ctx.principal();
                        let who = Subject {
                            gateway: user.gateway_id.as_str(),
                            principal: user.principal_id.as_str(),
                            device: user.device_id.as_str(),
                            session: user.session_id.as_str(),
                        };
                        match self
                            .crud_store
                            .reconcile_push(who, origin, &query.subscription_id, &query.event_ids)
                            .await
                        {
                            Ok(event_ids) => {
                                return self
                                    .send_auth_result(ctx, id, &Reconciled { event_ids })
                                    .await;
                            }
                            Err(_) => Err(UNAVAILABLE),
                        }
                    }
                    (None, _) => Err(UNAVAILABLE),
                    _ => Err(INVALID),
                }
            } else if method == methods::PUSH_RESOLVE {
                match serde_json::from_value::<pioneer_protocol::push::Resolve>(params) {
                    Ok(query) => match self.resolve_push_target(ctx, service, &query).await {
                        Ok(target) => return self.send_auth_result(ctx, id, &target).await,
                        Err(_) => Err(UNAVAILABLE),
                    },
                    Err(_) => Err(INVALID),
                }
            } else {
                service.rpc(&self.crud_store, ctx, method, params).await
            }
        } else {
            Err(UNAVAILABLE)
        };
        match result {
            Ok(status) => self.send_auth_result(ctx, id, &status).await,
            Err(code) => {
                let mut response = JsonRpcErrorResponse::new(
                    Some(id),
                    match code {
                        INVALID => -32602,
                        DENIED => -32043,
                        "conflict" => -32009,
                        _ => -32003,
                    },
                    code,
                );
                response.error.data = Some(json!({"code":code}));
                self.send_error(ctx.connection_id(), response).await;
            }
        }
    }
}
impl PushService {
    async fn secret<T: Send + 'static>(
        &self,
        action: impl FnOnce(&dyn SecretStore) -> pioneer_keystore::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let vault = self.vault.clone();
        Ok(tokio::task::spawn_blocking(move || action(vault.as_ref())).await??)
    }
    async fn load(&self, key: &str) -> anyhow::Result<Option<String>> {
        let id = SecretId::push_sender(key)?;
        self.secret(move |s| s.get_string(&id)).await
    }
    async fn remove(&self, key: &str) -> anyhow::Result<()> {
        let id = SecretId::push_sender(key)?;
        self.secret(move |s| s.delete(&id)).await?;
        Ok(())
    }
    async fn reconcile(&self, db: &CrudStore) -> anyhow::Result<()> {
        let _guard = self.staging.lock().await;
        let keys = self
            .secret(|s| s.list(SecretFilter::Kind(SecretKind::PushSender)))
            .await?;
        for key in keys {
            if key.id.user().starts_with(self.key_prefix.as_str())
                && !db.push_referenced(key.id.user()).await?
            {
                self.remove(key.id.user()).await?;
            }
        }
        Ok(())
    }
    async fn rpc(
        &self,
        db: &CrudStore,
        ctx: &RequestContext,
        method: &str,
        params: Value,
    ) -> Result<Status, Failure> {
        let user = ctx.principal();
        let subject = || Subject {
            gateway: user.gateway_id.as_str(),
            principal: user.principal_id.as_str(),
            device: user.device_id.as_str(),
            session: user.session_id.as_str(),
        };
        let origin = self.origin.as_deref();
        let row = match method {
            methods::PUSH_STATUS if params.as_object().is_some_and(|o| o.is_empty()) => {
                let mut row = db
                    .push_transition(subject(), origin, Change::Status)
                    .await
                    .map_err(|_| UNAVAILABLE)?;
                if let Some(k) = &row.secret {
                    if self.load(k).await.map_err(|_| UNAVAILABLE)?.is_none() {
                        db.push_forget(k).await.map_err(|_| UNAVAILABLE)?;
                        row = db
                            .push_transition(subject(), origin, Change::Status)
                            .await
                            .map_err(|_| UNAVAILABLE)?;
                    }
                }
                row
            }
            methods::PUSH_UNBIND => {
                let request: Unbind = serde_json::from_value(params).map_err(|_| INVALID)?;
                if !valid_id(&request.subscription_id) {
                    return Err(INVALID);
                }
                let rev = i64::try_from(request.expected_revision).map_err(|_| INVALID)?;
                db.push_transition(
                    subject(),
                    origin,
                    Change::Unbind(&request.subscription_id, rev),
                )
                .await
                .map_err(|_| UNAVAILABLE)?
            }
            methods::PUSH_BIND => {
                let request: Bind = serde_json::from_value(params).map_err(|_| INVALID)?;
                let id = &request.subscription_id;
                if !valid_id(id) || !valid_token(&request.send_token) {
                    return Err(INVALID);
                }
                let rev = i64::try_from(request.expected_revision).map_err(|_| INVALID)?;
                let base = origin.ok_or(DENIED)?;
                let res = self
                    .client
                    .get(format!("{base}/v1/subscriptions/{id}"))
                    .bearer_auth(&request.send_token)
                    .send()
                    .await
                    .map_err(|_| UNAVAILABLE)?;
                match res.status().as_u16() {
                    200 => (),
                    401 | 403 | 404 | 410 => return Err(DENIED),
                    _ => return Err(UNAVAILABLE),
                }
                let active = res.json::<Value>().await.map_err(|_| UNAVAILABLE)?;
                if active["subscriptionId"].as_str() != Some(id.as_str())
                    || active["active"] != true
                {
                    return Err(DENIED);
                }
                if user.access_expires_at_unix <= now() as u64 {
                    return Err(DENIED);
                }
                let _guard = self.staging.lock().await;
                let key = format!("{}{}", self.key_prefix, Uuid::new_v4());
                let secret_id = SecretId::push_sender(&key).map_err(|_| UNAVAILABLE)?;
                let token = request.send_token;
                self.secret(move |s| {
                    s.put_string(
                        &secret_id,
                        &token,
                        SecretMeta::new(SecretKind::PushSender, None, now()),
                    )
                })
                .await
                .map_err(|_| UNAVAILABLE)?;
                // An ambiguous commit must not erase the winning sender. Startup
                // reconciliation removes orphan staging keys after crashes.
                let row = db
                    .push_transition(subject(), origin, Change::Bind(id, rev, &key))
                    .await
                    .map_err(|_| UNAVAILABLE)?;
                if row.secret.as_deref() != Some(key.as_str()) {
                    self.remove(&key).await.map_err(|_| UNAVAILABLE)?;
                }
                row
            }
            _ => return Err(INVALID),
        };
        self.status(row)
    }
    fn status(&self, row: Binding) -> Result<Status, Failure> {
        match row.error.as_deref() {
            Some("conflict") => Err("conflict"),
            Some(_) => Err(DENIED),
            None => Ok(Status {
                version: 1,
                mode: self.mode,
                origin: self.origin.clone(),
                revision: row.revision,
                subscription_id: row.subscription,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn push_reconcile_accepts_only_bounded_unique_routes() {
        let mut ids: Vec<_> = (0..MAX_DISMISS_EVENTS)
            .map(|_| Uuid::new_v4().to_string())
            .collect();
        assert!(valid_batch(&ids));
        assert!(!valid_batch(&[]));
        assert!(!valid_batch(&[ids[0].clone(), ids[0].clone()]));
        assert!(!valid_batch(&["not-an-event".into()]));
        ids.push(Uuid::new_v4().to_string());
        assert!(!valid_batch(&ids));
        assert!(
            serde_json::from_value::<Reconcile>(json!({
                "subscriptionId": ids[0], "eventIds": [ids[1]], "principalId": "other"
            }))
            .is_err()
        );
    }

    #[test]
    fn push_notification_origin_and_capability_are_strict() {
        assert_eq!(
            trusted_origin("https://push.example:443/").as_deref(),
            Some("https://push.example")
        );
        for value in [
            "http://host",
            "https://u@host",
            "https://host/path",
            "https://host/?x",
            "https://host/#x",
        ] {
            assert!(trusted_origin(value).is_none());
        }
        assert!(valid_token(&"a".repeat(43)));
        assert!(!valid_token(&format!("{}=", "a".repeat(42))));
        assert!(!valid_id("../devices"));
    }
}
