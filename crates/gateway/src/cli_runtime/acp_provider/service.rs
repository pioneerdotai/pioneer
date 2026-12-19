//! One disposable, text-only ACP session per title or compaction attempt.
use super::{AcpInstructionDelivery, AcpMcpScope, spawn_config};
use crate::cli_runtime::acp_session::select_config;
use anyhow::{Context, Result, bail, ensure};
use pioneer_cli_agent_runtime::{
    acp::{AcpCapabilities, AcpClient, AcpRequestTooLarge, AcpRpcError, text},
    driver::{JsonlRpcId, JsonlRpcIncomingMessage},
    process::SensitiveEnvironment,
    service::{ObservedServiceUsage, ServiceFailure, ServiceStage},
};
use pioneer_config::EffectiveGatewayCliAgentRuntimeInstanceConfig;
use pioneer_protocol::{AcpAgent, ProviderFailureClass, TurnPermissionMode};
use serde_json::{Value, json};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::sync::{Mutex, mpsc};

const MAX_TEXT_BYTES: usize = 8 * 1024 * 1024;

// An empty Grok tools list means "inherit". Use a curated registry with one
// known entry, then remove it. The allowlist also excludes hosted tools.
const GROK_SERVICE_PROFILE: &str = r#"---
name: pioneer-text-service
description: Generate text for a Pioneer service request
agentsMd: false
discoverSkills: false
injectDefaultTools: false
toolConfig:
  tools:
    - id: GrokBuild:read_file
tools: [read_file]
disallowedTools: [read_file, search_tool, use_tool]
---
"#;

struct PreparedConnection {
    model: String,
    scope: AcpMcpScope,
    incoming: mpsc::Receiver<JsonlRpcIncomingMessage>,
    initialize: Value,
}

struct ServiceProcess {
    client: Arc<AcpClient>,
    _directory: tempfile::TempDir,
    ready: Option<PreparedConnection>,
}

pub(crate) struct AcpSummaryService {
    ask: bool,
    instance: EffectiveGatewayCliAgentRuntimeInstanceConfig,
    environment: SensitiveEnvironment,
    owner: Mutex<Option<ServiceProcess>>,
    deltas: Option<mpsc::Sender<String>>,
}

pub(crate) struct AcpServiceCompletion {
    pub text: String,
    pub usage: Value,
}

impl AcpSummaryService {
    pub(crate) fn new(
        instance: EffectiveGatewayCliAgentRuntimeInstanceConfig,
        environment: SensitiveEnvironment,
    ) -> Self {
        Self {
            instance,
            environment,
            owner: Mutex::new(None),
            ask: false,
            deltas: None,
        }
    }

    pub(crate) fn with_ask_deltas(mut self, deltas: Option<mpsc::Sender<String>>) -> Self {
        self.ask = true;
        self.deltas = deltas;
        self
    }

    /// Stop at initialize. Opening a session and providing any user data
    /// require the final no-action policy and a budgeted transcript.
    pub(crate) async fn prestart_ask(&self, model: &str, timeout: Duration) -> Result<()> {
        let mut owner = self.owner.lock().await;
        ensure!(owner.is_none(), "ACP service already owns a process");
        tokio::time::timeout(timeout, self.initialize(&mut owner, model, timeout, true)).await?
    }

    async fn initialize(
        &self,
        owner: &mut Option<ServiceProcess>,
        model: &str,
        timeout: Duration,
        ask: bool,
    ) -> Result<()> {
        let _session = ask.then(|| {
            pioneer_observability::turn_startup::current_stage(
                pioneer_observability::turn_startup::Stage::CliInitialize,
            )
        });
        let directory = tempfile::tempdir()?;
        let (mut config, scope) =
            spawn_config(&self.instance, &self.environment, directory.path())?;
        match scope.agent {
            AcpAgent::ANTIGRAVITY => {
                config.args.push("--sandbox".into());
            }
            AcpAgent::GROK => {
                let profile = directory.path().join("service.md");
                std::fs::write(&profile, GROK_SERVICE_PROFILE)?;
                config.args.insert(
                    1,
                    format!(
                        "--agent-profile={}",
                        profile
                            .to_str()
                            .context("ACP service profile path must be UTF-8")?
                    ),
                );
                // An explicit agent keeps the chosen profile when switching models.
                config.env.insert_plain("GROK_AGENT", "grok-build");
                config.env.insert_plain("GROK_SANDBOX", "workspace");
                config.env.insert_plain("GROK_STORAGE_MODE", "local");
                config.env.insert_plain("GROK_MEMORY", "0");
            }
            _ => {}
        }
        let (client, mut incoming, _) = AcpClient::spawn(&config, Default::default(), timeout)
            .await
            .context(ServiceStage("cli_process_start"))?;
        let client = Arc::new(client);
        let process = owner.insert(ServiceProcess {
            client: client.clone(),
            _directory: directory,
            ready: None,
        });
        let _handshake = ask.then(|| {
            pioneer_observability::turn_startup::current_stage(
                pioneer_observability::turn_startup::Stage::CliHandshake,
            )
        });
        let handshake = AcpCapabilities::initialize_with(
            &client,
            json!({}),
            AcpCapabilities::parameterized_model_picker(Some(model)),
            timeout,
        );
        tokio::pin!(handshake);
        let initialize = loop {
            tokio::select! {
                result = &mut handshake => break result.map_err(classify_service_error)?.1,
                message = incoming.recv() => match message {
                    Some(JsonlRpcIncomingMessage::ServerRequest(request)) => reject_request(&client, request, timeout).await?,
                    Some(_) => {},
                    None => bail!("ACP service closed during initialize"),
                },
            }
        };
        process.ready = Some(PreparedConnection {
            model: model.to_owned(),
            scope,
            incoming,
            initialize,
        });
        Ok(())
    }

    pub(crate) async fn summarize(
        &self,
        model: &str,
        effort: Option<&str>,
        instructions: &str,
        input: String,
        timeout: Duration,
    ) -> Result<AcpServiceCompletion> {
        let mut owner = self.owner.lock().await;
        let operation = async {
            if owner.is_none() {
                self.initialize(&mut owner, model, timeout, self.ask)
                    .await?;
            }
            let process = owner.as_mut().context("missing ACP service process")?;
            let ready = process.ready.take().context("ACP service already in use")?;
            ensure!(ready.model == model, "ACP service model changed");
            run_prompt(
                &process.client,
                ready.incoming,
                &ready.scope,
                ready.initialize,
                model,
                effort,
                instructions,
                input,
                timeout,
                self.deltas.as_ref(),
                self.ask,
            )
            .await
            .map_err(classify_service_error)
        };
        let result = tokio::time::timeout(timeout, operation)
            .await
            .unwrap_or_else(|_| {
                Err(ServiceFailure {
                    class: ProviderFailureClass::NetworkTransient,
                    retry_after_ms: None,
                }
                .into())
            });
        // Keep ownership through stop, including when a deadline or cancellation
        // drops this future. The compaction runner can then await cleanup.
        let cleanup = Self::stop(&mut owner).await;
        match (result, cleanup) {
            (Ok(done), Ok(())) => Ok(done),
            (Err(error), _) => Err(error),
            (Ok(done), Err(error)) => Err(error
                .context(ObservedServiceUsage(done.usage))
                .context(ServiceStage("cli_cleanup"))),
        }
    }

    async fn stop(owner: &mut Option<ServiceProcess>) -> Result<()> {
        if let Some(process) = owner.as_ref() {
            process.client.stop().await?;
            owner.take();
        }
        Ok(())
    }

    pub(crate) async fn cleanup(&self) -> Result<()> {
        let mut owner = self.owner.lock().await;
        Self::stop(&mut owner).await
    }
}

async fn reject_request(
    client: &AcpClient,
    request: pioneer_cli_agent_runtime::driver::JsonlRpcRequest,
    timeout: Duration,
) -> Result<()> {
    let id = serde_json::to_value(request.id)?;
    if request.method == "session/request_permission" {
        client
            .respond(id, json!({"outcome":{"outcome":"cancelled"}}), timeout)
            .await?;
        bail!("ACP service requested permission to use a tool");
    }
    client
        .fail(
            id,
            -32601,
            "Client method unavailable in a text service",
            timeout,
        )
        .await?;
    Ok(())
}

async fn run_prompt(
    client: &AcpClient,
    mut incoming: mpsc::Receiver<JsonlRpcIncomingMessage>,
    scope: &AcpMcpScope,
    init: Value,
    model: &str,
    effort: Option<&str>,
    instructions: &str,
    input: String,
    timeout: Duration,
    deltas: Option<&mpsc::Sender<String>>,
    ask: bool,
) -> Result<AcpServiceCompletion> {
    let active = OnceLock::<(String, JsonlRpcId)>::new();
    let send = async {
        let mut delivery = AcpInstructionDelivery::new(
            scope.agent,
            &init,
            instructions,
            TurnPermissionMode::Supervised,
        );
        if scope.agent == AcpAgent::ANTIGRAVITY {
            delivery.session_fields["_meta"]["disableBuiltInTools"] = json!(true);
        }
        scope.validate()?;
        let cwd = scope
            .cwd
            .to_str()
            .context("ACP service directory must be UTF-8")?;
        let opened = delivery.open(client, cwd, &[], timeout).await?;
        let session = opened["sessionId"]
            .as_str()
            .context("ACP service session ID missing")?;
        if scope.agent == AcpAgent::CURSOR {
            select_config(client, scope.agent, session, "mode", Some("ask"), timeout).await?;
        }
        select_config(client, scope.agent, session, "model", Some(model), timeout).await?;
        select_config(
            client,
            scope.agent,
            session,
            "thought_level",
            effort,
            timeout,
        )
        .await?;
        let mut prompt = delivery.prompt_blocks();
        prompt.push(text(input));
        let frame = client.prepare_prompt(json!({"sessionId":session,"prompt":prompt}))?;
        active
            .set((session.to_owned(), frame.id()?))
            .map_err(|_| anyhow::anyhow!("ACP service prompt already sent"))?;
        let _prompt = ask.then(pioneer_observability::turn_startup::cli_prompt);
        client.send_frame(frame, timeout).await
    };
    let collect = async {
        let mut output = String::new();
        while let Some(event) = incoming.recv().await {
            match event {
                JsonlRpcIncomingMessage::ServerRequest(request) => {
                    reject_request(client, request, timeout).await?;
                }
                JsonlRpcIncomingMessage::Notification(notice)
                    if notice.method == "session/update" =>
                {
                    if let Some((session, _)) = active.get()
                        && let Some(params) = notice.params
                        && params["sessionId"].as_str() == Some(session.as_str())
                    {
                        let previous = output.len();
                        append_service_update(&mut output, &params["update"])?;
                        if let Some(sender) = deltas
                            && output.len() > previous
                        {
                            sender
                                .send(output[previous..].to_owned())
                                .await
                                .map_err(|_| anyhow::anyhow!("Ask cancelled"))?;
                        }
                    }
                }
                JsonlRpcIncomingMessage::Response(response)
                    if active
                        .get()
                        .is_some_and(|(_, id)| response.id.as_ref() == Some(id)) =>
                {
                    if let Some(error) = response.error {
                        return Err(AcpRpcError { code: error.code }.into());
                    }
                    return finish(
                        scope.agent,
                        output,
                        response.result.context("Missing ACP service result")?,
                    );
                }
                _ => {}
            }
        }
        Err(ServiceFailure {
            class: ProviderFailureClass::NetworkTransient,
            retry_after_ms: None,
        }
        .into())
    };
    let ((), result) = tokio::try_join!(send, collect)?;
    Ok(result)
}

fn append_service_update(output: &mut String, update: &Value) -> Result<()> {
    match update["sessionUpdate"].as_str() {
        Some("agent_message_chunk") => {
            ensure!(
                update["content"]["type"] == "text",
                "Non-text ACP service output"
            );
            let delta = update["content"]["text"]
                .as_str()
                .context("Invalid ACP service text")?;
            ensure!(
                delta.len() <= MAX_TEXT_BYTES - output.len(),
                "ACP service output exceeds the byte limit"
            );
            output.push_str(delta);
        }
        Some("tool_call" | "tool_call_update") => {
            bail!("Unexpected tool call in an ACP text service")
        }
        _ => {}
    }
    Ok(())
}

fn finish(agent: AcpAgent, text: String, response: Value) -> Result<AcpServiceCompletion> {
    // Grok reports whole-prompt counters under _meta.usage. Its adjacent
    // _meta.inputTokens/outputTokens are only the last internal model call.
    let grok_usage = &response["_meta"]["usage"];
    let totals = if response["usage"].is_object() {
        &response["usage"]
    } else if agent == AcpAgent::GROK && grok_usage["usageIsIncomplete"] != true {
        grok_usage
    } else {
        &Value::Null
    };
    let mut usage = json!({});
    for (native, key) in [
        ("inputTokens", "input_tokens"),
        ("outputTokens", "output_tokens"),
        ("totalTokens", "total_tokens"),
        ("thoughtTokens", "reasoning_tokens"),
        ("cachedReadTokens", "cache_read_input_tokens"),
        ("cachedWriteTokens", "cache_write_input_tokens"),
        ("cacheCreationTokens", "cache_write_input_tokens"),
        ("reasoningTokens", "reasoning_tokens"),
    ] {
        if let Some(value) = totals[native].as_u64() {
            usage[key] = value.into();
        }
    }
    let class = match response["stopReason"].as_str() {
        Some("end_turn") if !text.trim().is_empty() => {
            return Ok(AcpServiceCompletion { text, usage });
        }
        Some("end_turn") => ProviderFailureClass::EmptyResponse,
        Some("max_tokens") => ProviderFailureClass::MaxOutputTokens,
        Some("refusal" | "cancelled" | "max_turn_requests") => {
            ProviderFailureClass::ProviderRejected
        }
        _ => ProviderFailureClass::ResponseProtocol,
    };
    Err(anyhow::Error::new(ServiceFailure {
        class,
        retry_after_ms: None,
    })
    .context(ObservedServiceUsage(usage)))
}

fn classify_service_error(error: anyhow::Error) -> anyhow::Error {
    let class = if error.is::<AcpRequestTooLarge>() {
        ProviderFailureClass::PromptTooLong
    } else if let Some(rpc) = error.downcast_ref::<AcpRpcError>() {
        match rpc.code {
            -32000 => ProviderFailureClass::AuthOrPermission,
            -32003 => ProviderFailureClass::RateLimit,
            _ => ProviderFailureClass::ProviderRejected,
        }
    } else if error
        .downcast_ref::<tokio::time::error::Elapsed>()
        .is_some()
    {
        ProviderFailureClass::NetworkTransient
    } else {
        return error;
    };
    error.context(ServiceFailure {
        class,
        retry_after_ms: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_partial_or_tool_using_reply_cannot_be_published_as_a_summary() {
        let mut output = String::new();
        for (kind, delta) in [
            ("agent_thought_chunk", "hidden"),
            ("agent_message_chunk", "partial"),
        ] {
            append_service_update(
                &mut output,
                &json!({"sessionUpdate":kind,"content":{"type":"text","text":delta}}),
            )
            .unwrap();
        }
        assert_eq!(output, "partial");
        assert!(append_service_update(&mut output, &json!({"sessionUpdate":"tool_call"})).is_err());
        let result = finish(
            AcpAgent::GROK,
            output,
            json!({"stopReason":"max_tokens","_meta":{"usage":{"outputTokens":3}}}),
        );
        let err = result.err().expect("truncated output must fail");
        assert_eq!(
            err.downcast_ref::<ObservedServiceUsage>().unwrap().0["output_tokens"],
            3
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn both_agents_use_fresh_tool_free_sessions_and_the_selected_model() -> Result<()> {
        use std::{fs, os::unix::fs::PermissionsExt};
        let fixture = tempfile::tempdir()?;
        let profile = fixture.path().join("account");
        fs::create_dir(&profile)?;
        for (agent, version) in [
            (AcpAgent::GROK, "1.5.26"),
            (AcpAgent::ANTIGRAVITY, "1.5.26"),
            (AcpAgent::ANTIGRAVITY, "1.3.0"),
        ] {
            fs::write(profile.join("version"), version)?;
            let executable = fixture.path().join(agent.binary());
            fs::write(
                &executable,
                r#"#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
def emit(msg):
    print(json.dumps(dict(jsonrpc="2.0", **msg)), flush=True)
grok = Path(sys.argv[0]).name == "grok"
home = Path(os.environ["GROK_HOME" if grok else "GEMINI_HOME"])
version = (home / "version").read_text()
prompt_prefix = not grok and version == "1.3.0"
if grok:
    profile = Path(next(a.split("=", 1)[1] for a in sys.argv if a.startswith("--agent-profile=")))
    assert "injectDefaultTools: false" in profile.read_text()
else:
    assert "--sandbox" in sys.argv and "--include-default-customizations=false" not in sys.argv
session = str(os.getpid())
selected = "initial-model"
def options():
    return [{"type":"select","category":"model","id":"model","name":"Model","currentValue":selected,
             "options":[{"value":x,"name":x} for x in ["initial-model","selected-model"]]}]
for line in sys.stdin:
    req = json.loads(line)
    method, params = req["method"], req["params"]
    if method == "initialize":
        assert params["clientCapabilities"] == {"_meta":{"parameterizedModelPicker":True}}
        result = {"protocolVersion":1,"agentCapabilities":{},"agentInfo":{"name":"fixture","version":version}}
    elif method == "session/new":
        assert Path(params["cwd"]).resolve() == Path.cwd() and Path.cwd() != home
        assert params["mcpServers"] == []
        meta = params["_meta"]
        if grok:
            assert meta["rules"] == "trusted instructions" and meta["yoloMode"] is False
        else:
            assert meta["disableBuiltInTools"] is True
            if prompt_prefix:
                assert "antigravity" not in meta and "systemPrompt" not in params
            else:
                assert meta["antigravity"]["systemPrompt"]["append"] == "trusted instructions"
        with (home / "opened").open("a") as out: print(params["cwd"], file=out)
        result = {"sessionId":session,"configOptions":options()}
    elif method == "session/set_config_option":
        if grok and isinstance(params["value"], str):
            emit({"id":req["id"],"error":{"code":-32602,"message":"expected object"}})
            continue
        selected = params["value"]["value"] if grok else params["value"]
        assert selected == "selected-model"
        result = {"configOptions":options()}
    elif method == "session/prompt":
        assert params["sessionId"] == session and selected == "selected-model"
        expected = [{"type":"text","text":"user data"}]
        if prompt_prefix:
            expected.insert(0, {"type":"text","text":"<pioneer_instructions>\ntrusted instructions\n</pioneer_instructions>\n\n"})
        assert params["prompt"] == expected
        for delta in ["service ", "result"]:
            emit({"method":"session/update","params":{"sessionId":session,"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":delta}}}})
        totals = {"inputTokens":11,"outputTokens":4}
        result = {"stopReason":"end_turn", **({"_meta":{"usage":totals}} if grok else {"usage":totals})}
    else:
        raise AssertionError(method)
    emit({"id":req["id"], "result":result})
"#,
            )?;
            fs::set_permissions(&executable, fs::Permissions::from_mode(0o700))?;
            let service = AcpSummaryService::new(
                EffectiveGatewayCliAgentRuntimeInstanceConfig {
                    kind: pioneer_config::GatewayCliAgentRuntimeKindConfig::Acp,
                    id: agent.id().into(),
                    display_name: "fixture".into(),
                    enabled: true,
                    binary_path: executable.to_str().unwrap().into(),
                    home_path: fixture.path().join("unused").to_str().unwrap().into(),
                    shadow_home_path: Some(profile.to_str().unwrap().into()),
                    custom_models: vec![],
                    app_server_args: vec![],
                    startup_probe_timeout_ms: 1000,
                    request_timeout_ms: 5000,
                    idle_session_ttl_secs: 60,
                    event_channel_capacity: 16,
                    stderr_ring_lines: 0,
                    debug_native_events: false,
                },
                SensitiveEnvironment::new(),
            );
            service
                .prestart_ask("selected-model", Duration::from_secs(5))
                .await?;
            assert!(!profile.join("opened").exists());
            let prepared_directory = service
                .owner
                .lock()
                .await
                .as_ref()
                .unwrap()
                ._directory
                .path()
                .canonicalize()?;
            for _ in 0..2 {
                let result = service
                    .summarize(
                        "selected-model",
                        None,
                        "trusted instructions",
                        "user data".into(),
                        Duration::from_secs(5),
                    )
                    .await?;
                assert_eq!(result.text, "service result");
                assert_eq!(result.usage["input_tokens"], 11);
            }
            let opened = fs::read_to_string(profile.join("opened"))?;
            let directories: Vec<_> = opened.lines().collect();
            assert_eq!(directories.len(), 2);
            assert_eq!(
                std::path::Path::new(directories[0]),
                prepared_directory.as_path()
            );
            assert_ne!(directories[0], directories[1]);
            assert!(
                directories
                    .iter()
                    .all(|path| !std::path::Path::new(path).exists())
            );
            fs::remove_file(profile.join("opened"))?;
            service
                .prestart_ask("selected-model", Duration::from_secs(5))
                .await?;
            let abandoned = service
                .owner
                .lock()
                .await
                .as_ref()
                .unwrap()
                ._directory
                .path()
                .to_owned();
            service.cleanup().await?;
            assert!(!abandoned.exists());
            assert!(!profile.join("opened").exists());
        }
        Ok(())
    }
}
