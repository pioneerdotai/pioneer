use crate::NativeEventBudget;
use crate::driver::{
    JsonlRpcError, JsonlRpcId, JsonlRpcIncomingMessage, JsonlRpcNotification, JsonlRpcRequest,
    JsonlRpcResponse,
};
use crate::process::{
    CLIAgentProcess, CLIAgentProcessSpawnConfig, DEFAULT_SHUTDOWN_GRACE, spawn_cli_agent_process,
};
use agent_client_protocol as sdk;
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, sink};
use sdk::v1::schema::{ClientNotification, ClientRequest};
use sdk::{JsonRpcMessage, RawJsonRpcId, RawJsonRpcMessage, UntypedMessage};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, BufWriter},
    sync::{Mutex, mpsc, oneshot},
    task::JoinHandle,
};
use tokio_util::{
    codec::{FramedRead, LinesCodec},
    sync::CancellationToken,
};

enum ConfigResponse {
    Other,
    Open,
    Set(String),
    Legacy {
        session: String,
        category: &'static str,
        value: String,
    },
}

impl ConfigResponse {
    fn for_request(method: &str, params: &Value) -> Self {
        let session_id = || params["sessionId"].as_str().map(str::to_owned);
        match method {
            "session/new" => Self::Open,
            "session/set_model" | "session/set_mode" => {
                let (category, field) = if method == "session/set_model" {
                    ("model", "modelId")
                } else {
                    ("mode", "modeId")
                };
                match (session_id(), params[field].as_str()) {
                    (Some(session), Some(value)) => Self::Legacy {
                        session,
                        category,
                        value: value.to_owned(),
                    },
                    _ => Self::Other,
                }
            }
            "session/set_config_option" => session_id().map_or(Self::Other, Self::Set),
            _ => Self::Other,
        }
    }
}

/// Pioneer opens one session per connection. Keep configuration independent of
/// the prompt lane and apply all full-list replacements in stdout order.
#[derive(Default)]
struct SessionConfig {
    owned: Option<(String, Value)>,
    opening_updates: HashMap<String, Value>,
    // Older v1 agents return models/modes separately. Keep the wire method
    // out of provider-controlled config IDs and prefer current configOptions.
    legacy: Vec<Value>,
}

impl SessionConfig {
    fn notification(&mut self, params: &Value) {
        let (Some(id), Some(config)) = (params["sessionId"].as_str(), params.get("update")) else {
            return;
        };
        if config["sessionUpdate"] == "current_mode_update" {
            if let Some(value) = config["currentModeId"].as_str() {
                self.update_legacy(id, "mode", value);
            }
            return;
        }
        if config["sessionUpdate"] != "config_option_update" || !config["configOptions"].is_array()
        {
            return;
        }
        if let Some((owned, options)) = &mut self.owned {
            if owned == id {
                *options = config["configOptions"].clone();
            }
        } else if !id.is_empty()
            && (self.opening_updates.len() < 8 || self.opening_updates.contains_key(id))
        {
            // The agent can stream updates before returning its session configuration.
            self.opening_updates
                .insert(id.to_owned(), config["configOptions"].clone());
        }
    }

    fn update_legacy(&mut self, session: &str, category: &str, value: &str) {
        if self.is_open_for(session)
            && let Some(selector) = self
                .legacy
                .iter_mut()
                .find(|row| row["category"] == category)
        {
            selector["currentValue"] = json!(value);
        }
    }

    fn legacy_selector(&self, session: &str, category: &str) -> Option<&Value> {
        let (owned, current) = self.owned.as_ref()?;
        if session != owned
            || current.as_array().is_some_and(|options| {
                options
                    .iter()
                    .any(|option| option["category"] == category || option["id"] == category)
            })
        {
            return None;
        }
        self.legacy.iter().find(|row| row["category"] == category)
    }

    fn response(&mut self, purpose: ConfigResponse, result: &Value) {
        let options = result
            .get("configOptions")
            .filter(|options| options.is_array());
        match purpose {
            ConfigResponse::Open => {
                if let Some(id) = result["sessionId"].as_str().filter(|id| !id.is_empty()) {
                    let options = options
                        .cloned()
                        .or_else(|| self.opening_updates.remove(id))
                        .unwrap_or_default();
                    self.opening_updates.clear();
                    self.legacy = [
                        legacy_selector(
                            &result["models"],
                            "model",
                            "availableModels",
                            "currentModelId",
                            "modelId",
                        ),
                        legacy_selector(
                            &result["modes"],
                            "mode",
                            "availableModes",
                            "currentModeId",
                            "id",
                        ),
                    ]
                    .into_iter()
                    .flatten()
                    .collect();
                    self.owned = Some((id.to_owned(), options));
                }
            }
            ConfigResponse::Set(id) => {
                if let Some((owned, current)) = &mut self.owned
                    && *owned == id
                    && let Some(options) = options
                {
                    *current = options.clone();
                }
            }
            ConfigResponse::Legacy {
                session,
                category,
                value,
            } => {
                self.update_legacy(&session, category, &value);
            }
            ConfigResponse::Other => {}
        }
    }

    fn is_open_for(&self, session_id: &str) -> bool {
        self.owned.as_ref().is_some_and(|(id, _)| id == session_id)
    }

    fn options(&self, session_id: &str) -> Option<Value> {
        self.owned
            .as_ref()
            .filter(|(id, _)| id == session_id)
            .map(|(_, options)| {
                let mut options = options.as_array().cloned().unwrap_or_default();
                for category in ["model", "mode"] {
                    if let Some(legacy) = self.legacy_selector(session_id, category) {
                        options.push(legacy.clone());
                    }
                }
                Value::Array(options)
            })
    }
}

fn legacy_selector(
    data: &Value,
    category: &str,
    available: &str,
    current: &str,
    key: &str,
) -> Option<Value> {
    let choices = data[available]
        .as_array()?
        .iter()
        .filter_map(|row| {
            let value = row[key].as_str().filter(|id| !id.is_empty())?;
            Some(json!({
                "value":value, "name":row["name"].as_str().unwrap_or(value),
                "description":row["description"],
            }))
        })
        .collect::<Vec<_>>();
    (!choices.is_empty()).then(|| {
        json!({
            "id":category, "category":category, "type":"select",
            "currentValue":data[current], "options":choices,
        })
    })
}

#[derive(Debug)]
pub struct AcpRequestTooLarge;

impl std::fmt::Display for AcpRequestTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ACP request exceeds the frame budget")
    }
}

impl std::error::Error for AcpRequestTooLarge {}

#[derive(Debug)]
pub struct AcpRpcError {
    pub code: i64,
}

impl std::fmt::Display for AcpRpcError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "ACP request failed (code {})", self.code)
    }
}

impl std::error::Error for AcpRpcError {}

impl AcpRpcError {
    pub fn method_unavailable(error: &anyhow::Error) -> bool {
        error
            .downcast_ref::<Self>()
            .is_some_and(|rpc| rpc.code == -32601)
    }
}

fn rpc_error(error: sdk::Error) -> AcpRpcError {
    AcpRpcError {
        code: i64::from(i32::from(error.code)),
    }
}

fn local_id(id: &RawJsonRpcId) -> Option<JsonlRpcId> {
    match id {
        RawJsonRpcId::Number(id) => Some(JsonlRpcId::Number(*id)),
        RawJsonRpcId::Str(id) => Some(JsonlRpcId::String(id.clone())),
        RawJsonRpcId::Null => None,
    }
}

pub struct AcpRequestFrame(sdk::v1::PreparedRequest<Value>);

impl AcpRequestFrame {
    pub fn id(&self) -> Result<JsonlRpcId> {
        local_id(self.0.raw_id()).context("ACP request is missing its ID")
    }
}

type Responders = StdMutex<HashMap<RawJsonRpcId, sdk::v1::Responder>>;
type WriteReceipt = StdMutex<Option<(RawJsonRpcId, oneshot::Sender<()>)>>;
const INBOUND_CAPACITY: usize = 32;

struct EventLane {
    tx: mpsc::Sender<JsonlRpcIncomingMessage>,
    responders: Arc<Responders>,
    config: Arc<StdMutex<SessionConfig>>,
    closed: CancellationToken,
}

impl EventLane {
    fn forward(&self, message: JsonlRpcIncomingMessage) {
        // The SDK dispatch runs in wire order, including response dispatch.
        // On overload retire the whole generation so no tool or approval event
        // is silently lost and no queued prompt can continue on a broken lane.
        if self.tx.try_send(message).is_err() {
            self.closed.cancel();
        }
    }

    fn dispatch(&self, dispatch: sdk::v1::Dispatch) -> sdk::Result<()> {
        match dispatch {
            sdk::Dispatch::Request(message, responder) => {
                let id = responder.raw_id().clone();
                let Some(local_id) = local_id(&id) else {
                    return responder.respond_with_error(sdk::Error::invalid_request());
                };
                let mut responders = self.responders.lock().unwrap();
                if responders.len() >= INBOUND_CAPACITY || responders.contains_key(&id) {
                    self.closed.cancel();
                    return responder.respond_with_error(sdk::Error::invalid_request());
                }
                responders.insert(id, responder);
                self.forward(JsonlRpcIncomingMessage::ServerRequest(
                    JsonlRpcRequest::new(local_id, message.method, Some(message.params)),
                ));
            }
            sdk::Dispatch::Notification(message) => {
                if message.method == "auth/status_update"
                    && self.config.lock().unwrap().owned.is_some()
                {
                    self.closed.cancel();
                    return Ok(());
                }
                if message.method == "session/update" {
                    let params = &message.params;
                    let mut config = self.config.lock().unwrap();
                    if matches!(
                        params["update"]["sessionUpdate"].as_str(),
                        Some("config_option_update" | "current_mode_update")
                    ) {
                        config.notification(params);
                        return Ok(());
                    }
                    // Replay is sent before load acknowledges. Pioneer owns the
                    // saved conversation and must never project replay as live.
                    if !params["sessionId"]
                        .as_str()
                        .is_some_and(|id| config.is_open_for(id))
                    {
                        return Ok(());
                    }
                }
                self.forward(JsonlRpcIncomingMessage::Notification(
                    JsonlRpcNotification::new(message.method, Some(message.params)),
                ));
            }
            sdk::Dispatch::Response(result, router) => {
                // Prompt completion travels through the same lane as the
                // preceding tool calls and text, including on EOF.
                if router.method() == "session/prompt" {
                    let (value, error) = match result {
                        Ok(value) => (Some(value), None),
                        Err(error) => (
                            None,
                            Some(JsonlRpcError {
                                code: rpc_error(error).code,
                                message: "ACP prompt failed".into(),
                                data: None,
                                extra: Default::default(),
                            }),
                        ),
                    };
                    self.forward(JsonlRpcIncomingMessage::Response(JsonlRpcResponse {
                        id: local_id(router.raw_id()),
                        result: value,
                        error,
                        extra: Default::default(),
                        raw: Value::Null,
                    }));
                    return router.route(Value::Null);
                }
                // The request registers an ordered response hook for session
                // configuration. Other response values are routed untouched.
                router.route_with_result(result)?;
            }
        }
        Ok(())
    }
}

pub struct AcpClient {
    process: Mutex<Option<CLIAgentProcess>>,
    connection: sdk::v1::ConnectionTo<sdk::Agent>,
    responders: Arc<Responders>,
    config: Arc<StdMutex<SessionConfig>>,
    closed: CancellationToken,
    writer_receipt: Arc<WriteReceipt>,
    driver: Mutex<Option<JoinHandle<()>>>,
    max_frame_bytes: usize,
}

impl AcpClient {
    pub async fn spawn(
        config: &CLIAgentProcessSpawnConfig,
        budget: NativeEventBudget,
        write_timeout: Duration,
    ) -> Result<(Self, mpsc::Receiver<JsonlRpcIncomingMessage>, u32)> {
        Self::spawn_for(config, budget, write_timeout, None).await
    }
    pub async fn spawn_for(
        config: &CLIAgentProcessSpawnConfig,
        budget: NativeEventBudget,
        write_timeout: Duration,
        owner: Option<&pioneer_process::Owner>,
    ) -> Result<(Self, mpsc::Receiver<JsonlRpcIncomingMessage>, u32)> {
        ensure!(budget.is_valid(), "invalid ACP frame budget");
        let mut process = match owner {
            Some(o) => crate::process::spawn_cli_agent_process_for(config, o),
            None => spawn_cli_agent_process(config),
        }?;
        let pid = process
            .id()
            .context("ACP process identity is unavailable")?;
        let (stdout, stdin) = process.take_stdio()?;
        let (tx, rx) = mpsc::channel(INBOUND_CAPACITY);
        let responders = Arc::new(Responders::default());
        let session_config = Arc::new(StdMutex::new(SessionConfig::default()));
        let closed = CancellationToken::new();
        let writer_receipt = Arc::new(WriteReceipt::default());
        let lane = EventLane {
            tx,
            responders: responders.clone(),
            config: session_config.clone(),
            closed: closed.clone(),
        };
        let builder = sdk::Client.v1().name("pioneer").on_receive_dispatch(
            async move |dispatch: sdk::v1::Dispatch, _| lane.dispatch(dispatch),
            sdk::on_receive_dispatch!(),
        );
        let max_frame_bytes = budget.max_frame_bytes;
        let incoming = FramedRead::new(stdout, LinesCodec::new_with_max_length(max_frame_bytes))
            .then(move |line| async move {
                // Give dispatch an opportunity to drain before pulling the
                // next frame into the SDK's internal transport queue.
                tokio::task::yield_now().await;
                let line = line.map_err(io::Error::other)?;
                if line.len() > max_frame_bytes {
                    return Err(io::Error::other("ACP input exceeds the frame budget"));
                }
                Ok(line)
            });
        let receipts = writer_receipt.clone();
        let outgoing = sink::unfold(
            BufWriter::new(stdin),
            move |mut writer, mut line: String| {
                let receipts = receipts.clone();
                async move {
                    if line.len() > max_frame_bytes {
                        return Err(io::Error::other("ACP output exceeds the frame budget"));
                    }
                    let id = if receipts.lock().unwrap().is_some()
                        && let Ok(RawJsonRpcMessage::Request(request)) =
                            serde_json::from_str::<RawJsonRpcMessage>(&line)
                    {
                        Some(request.id)
                    } else {
                        None
                    };
                    line.push('\n');
                    tokio::time::timeout(write_timeout, async {
                        writer.write_all(line.as_bytes()).await?;
                        writer.flush().await
                    })
                    .await
                    .map_err(io::Error::other)??;
                    let mut receipt = receipts.lock().unwrap();
                    if receipt
                        .as_ref()
                        .is_some_and(|(waiting, _)| Some(waiting) == id.as_ref())
                    {
                        if let Some((_, written)) = receipt.take() {
                            let _ = written.send(());
                        }
                    }
                    Ok::<_, io::Error>(writer)
                }
            },
        );
        let (ready_tx, ready_rx) = oneshot::channel();
        let driver_closed = closed.clone();
        let driver_receipts = writer_receipt.clone();
        let driver_responders = responders.clone();
        let driver = tokio::spawn(async move {
            tokio::select! {
                _ = driver_closed.cancelled() => {}
                _ = builder.connect_with(sdk::Lines::new(outgoing, incoming),
                    async move |connection| {
                        let incoming = connection.clone();
                        let _ = ready_tx.send(connection);
                        incoming.incoming_closed().await;
                        Ok(())
                    }
                ) => {}
            }
            driver_closed.cancel();
            driver_receipts.lock().unwrap().take();
            driver_responders.lock().unwrap().clear();
        });
        // If the caller is cancelled while acquiring the connection, drop the
        // process and tell the driver to exit even when it has already started.
        let ready_guard = closed.clone().drop_guard();
        let connection = ready_rx.await.context("ACP connection failed to start")?;
        let _ = ready_guard.disarm();
        Ok((
            Self {
                process: Mutex::new(Some(process)),
                connection,
                responders,
                config: session_config,
                closed,
                writer_receipt,
                driver: Mutex::new(Some(driver)),
                max_frame_bytes,
            },
            rx,
            pid,
        ))
    }

    pub fn session_config_options(&self, session_id: &str) -> Option<Value> {
        self.config.lock().unwrap().options(session_id)
    }

    pub fn uses_legacy_selector(&self, session: &str, category: &str) -> bool {
        self.config
            .lock()
            .unwrap()
            .legacy_selector(session, category)
            .is_some()
    }

    pub fn is_usable(&self) -> bool {
        !self.closed.is_cancelled()
    }

    pub fn invalidate(&self) {
        self.closed.cancel();
    }

    fn prepare(
        &self,
        method: &str,
        mut params: Value,
        nested_config_value: bool,
    ) -> Result<sdk::v1::PreparedRequest<Value>> {
        ensure!(self.is_usable(), "ACP connection is closed");
        // Validate standard requests with the SDK schema. Preserve their
        // original payload through this bridge for vendor-specific _meta.
        if method == "session/set_model" {
            // The deprecated selector is no longer in the SDK schema. Permit
            // only a model offered in this connection's legacy session/new.
            let session = params["sessionId"]
                .as_str()
                .context("missing ACP session ID")?;
            let model = params["modelId"].as_str().context("missing ACP model ID")?;
            ensure!(
                self.config
                    .lock()
                    .unwrap()
                    .legacy_selector(session, "model")
                    .and_then(|selector| selector["options"].as_array())
                    .is_some_and(|choices| choices.iter().any(|row| row["value"] == model)),
                "unadvertised legacy ACP model"
            );
        } else {
            ClientRequest::parse_message(method, &params).map_err(rpc_error)?;
        }
        if nested_config_value {
            ensure!(
                method == "session/set_config_option",
                "invalid wrapped ACP option"
            );
            let value = params["value"].take();
            params["value"] = json!({"value":value});
        }
        let request = self
            .connection
            .prepare_request(UntypedMessage::new(method, &params).map_err(rpc_error)?);
        let frame = RawJsonRpcMessage::request(method.into(), params, request.raw_id().clone())
            .map_err(rpc_error)?;
        if serde_json::to_vec(&frame)?.len() > self.max_frame_bytes {
            return Err(AcpRequestTooLarge.into());
        }
        Ok(request)
    }

    pub fn prepare_prompt(&self, params: Value) -> Result<AcpRequestFrame> {
        Ok(AcpRequestFrame(self.prepare(
            "session/prompt",
            params,
            false,
        )?))
    }

    pub async fn request(&self, method: &str, params: Value, timeout: Duration) -> Result<Value> {
        self.request_wire(method, params, timeout, false).await
    }

    pub async fn set_config_option(
        &self,
        session: &str,
        config_id: &str,
        value: &str,
        nested_value: bool,
        timeout: Duration,
    ) -> Result<Value> {
        self.request_wire(
            "session/set_config_option",
            json!({"sessionId":session,"configId":config_id,"value":value}),
            timeout,
            nested_value,
        )
        .await
    }

    async fn request_wire(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
        nested_config_value: bool,
    ) -> Result<Value> {
        let purpose = ConfigResponse::for_request(method, &params);
        let request = self.prepare(method, params, nested_config_value)?;
        let (tx, rx) = oneshot::channel();
        let config = self.config.clone();
        request
            .on_receiving_result(move |result| async move {
                if let Ok(value) = &result {
                    config.lock().unwrap().response(purpose, value);
                }
                let _ = tx.send(result);
                Ok(())
            })
            .map_err(rpc_error)?;
        match tokio::time::timeout(timeout, rx).await {
            Ok(result) => Ok(result
                .context("ACP connection closed before request completed")?
                .map_err(rpc_error)?),
            Err(error) => {
                self.invalidate();
                Err(error).context("ACP request timed out")
            }
        }
    }

    pub async fn notify(&self, method: &str, params: Value, _timeout: Duration) -> Result<()> {
        ensure!(self.is_usable(), "ACP connection is closed");
        let notification = ClientNotification::parse_message(method, &params).map_err(rpc_error)?;
        self.connection
            .send_notification(notification)
            .map_err(rpc_error)?;
        Ok(())
    }

    pub async fn respond(&self, id: Value, result: Value, _timeout: Duration) -> Result<()> {
        self.take_responder(id)?
            .respond(result)
            .map_err(rpc_error)?;
        Ok(())
    }

    pub async fn fail(
        &self,
        id: Value,
        code: i64,
        message: &str,
        _timeout: Duration,
    ) -> Result<()> {
        self.take_responder(id)?
            .respond_with_error(sdk::Error::new(i32::try_from(code)?, message))
            .map_err(rpc_error)?;
        Ok(())
    }

    fn take_responder(&self, id: Value) -> Result<sdk::v1::Responder> {
        let id = serde_json::from_value(id)?;
        self.responders
            .lock()
            .unwrap()
            .remove(&id)
            .context("ACP request is no longer pending")
    }

    pub async fn send_frame(&self, frame: AcpRequestFrame, timeout: Duration) -> Result<()> {
        ensure!(self.is_usable(), "ACP connection is closed");
        let (written, receipt) = oneshot::channel();
        {
            let mut pending = self.writer_receipt.lock().unwrap();
            ensure!(pending.is_none(), "ACP prompt already awaits dispatch");
            *pending = Some((frame.0.raw_id().clone(), written));
        }
        let guard = self.closed.clone().drop_guard();
        frame.0.detach().map_err(rpc_error)?;
        tokio::time::timeout(timeout, receipt)
            .await?
            .context("ACP connection closed before writing prompt")?;
        let _ = guard.disarm();
        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        self.invalidate();
        let mut driver = self.driver.lock().await;
        if let Some(task) = driver.as_mut() {
            let _ = task.await;
            driver.take();
        }
        let mut process = self.process.lock().await;
        if let Some(child) = process.as_mut() {
            child.terminate_with_grace(DEFAULT_SHUTDOWN_GRACE).await?;
            process.take();
        }
        Ok(())
    }
}

impl Drop for AcpClient {
    fn drop(&mut self) {
        self.invalidate();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn update(session_id: &str, options: &Value) -> Value {
        json!({"sessionId": session_id, "update": {
            "sessionUpdate": "config_option_update",
            "configOptions": options,
        }})
    }

    #[test]
    fn session_config_tracks_full_lists_in_wire_order_without_a_prompt() {
        let mut config = SessionConfig::default();
        let a = json!([{"id":"model","currentValue":"A"}]);
        let b = json!([{"id":"model","currentValue":"B"},{"id":"effort","currentValue":"high"}]);
        config.response(
            ConfigResponse::Open,
            &json!({
                "sessionId":"owned","configOptions":a,
            }),
        );
        assert_eq!(config.options("owned"), Some(a.clone()));

        config.notification(&update("owned", &b));
        config.notification(&update("foreign", &a));
        assert_eq!(config.options("owned"), Some(b.clone()));
        assert_eq!(config.options("foreign"), None);

        config.response(
            ConfigResponse::Set("owned".into()),
            &json!({"configOptions":a}),
        );
        assert_eq!(config.options("owned"), Some(a));

        let empty = json!([]);
        config.notification(&update("owned", &empty));
        config.response(
            ConfigResponse::Set("foreign".into()),
            &json!({"configOptions":b}),
        );
        assert_eq!(config.options("owned"), Some(empty));
    }

    #[test]
    fn legacy_selectors_follow_the_session_and_yield_to_modern_controls() {
        let mut config = SessionConfig::default();
        config.response(ConfigResponse::Open, &json!({
            "sessionId":"s",
            "models":{"currentModelId":"a","availableModels":[{"modelId":"a"},{"modelId":"b","name":"Beta"}]},
            "modes":{"currentModeId":"ask","availableModes":[{"id":"ask"}]},
        }));
        let options = config.options("s").unwrap();
        assert_eq!(options[0]["options"][1]["value"], "b");
        assert_eq!(options[1]["currentValue"], "ask");
        assert!(config.legacy_selector("other", "model").is_none());
        config.response(
            ConfigResponse::for_request(
                "session/set_model",
                &json!({"sessionId":"s","modelId":"b"}),
            ),
            &json!({}),
        );
        assert_eq!(config.options("s").unwrap()[0]["currentValue"], "b");
        config.notification(&update(
            "s",
            &json!([{"id":"picker","category":"model","currentValue":"modern"}]),
        ));
        assert!(config.legacy_selector("s", "model").is_none());
        assert_eq!(config.options("s").unwrap().as_array().unwrap().len(), 2);
    }

    #[test]
    fn new_session_accepts_opening_updates_for_its_own_session() {
        let mut config = SessionConfig::default();
        let options = json!([{"id":"model","currentValue":"B"}]);
        config.notification(&update("owned", &options));
        config.notification(&update("foreign", &json!([])));
        config.response(ConfigResponse::Open, &json!({"sessionId":"owned"}));
        assert_eq!(config.options("owned"), Some(options));
        assert_eq!(config.options("foreign"), None);
    }
}
