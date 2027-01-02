//! Resolve only the selected component of the verified test release.
//! Use a short-lived MCP session, with no OAuth provider or secret store.
use super::*;
use pioneer_mcp::{self as mcp, McpRuntimeConnector};

struct Target {
    processor: Arc<MessageProcessor>,
    parent: PackageRecord,
    execution: String,
}

impl mcp::McpSecretResolver for Target {
    fn resolve_mcp_secret(&self, _: &str) -> Option<String> {
        None
    }
}

#[async_trait]
impl mcp::McpHttpResolver for Target {
    async fn resolve(
        &self,
        _: &str,
        installation: &mcp::McpServerInstallation,
        _: Option<&mcp::McpCaller>,
    ) -> Result<mcp::McpHttpTarget, mcp::McpRuntimeError> {
        let target = self
            .processor
            .app_mcp_target(&self.parent, installation)
            .await
            .map_err(|_| mcp::McpRuntimeError::failed("App unavailable"))?;
        let current = self.processor.app_runtime.status(&self.parent.id).await;
        if current.execution_id.as_ref() != Some(&self.execution) {
            return Err(mcp::McpRuntimeError::failed("App execution changed"));
        }
        Ok(target)
    }
}

enum Member {
    Skill(Value),
    Server(mcp::McpServerInstallation),
}

fn member(p: &PackageRecord, id: &str) -> Result<Member> {
    let (snapshot, loaded) = load(Path::new(&p.package_path), &p.package_fingerprint)?;
    for item in loaded.components {
        match item {
            ComponentPlan::Skill {
                member_key,
                member_path,
                tree_digest,
            } if id == format!("skill:{member_key}") => {
                let text = std::str::from_utf8(
                    snapshot
                        .file(&format!("{member_path}/SKILL.md"))
                        .context("apps.invalid_component")?,
                )?;
                return Ok(Member::Skill(
                    json!({"component":id,"digest":tree_digest,"markdown":text}),
                ));
            }
            ComponentPlan::Mcp { member_key, server } if id == format!("mcp:{member_key}") => {
                let config = json!({"mcpServers":{(member_key):server.config()}});
                let plan = mcp::parse_install_config(
                    &config.to_string(),
                    mcp::InstallParseContext {
                        scope_kind: mcp::McpScopeKind::Workspace,
                        scope_key: p.source_upload_id.clone(),
                        default_enabled: true,
                        default_allow_implicit_invocation: false,
                    },
                )
                .map_err(|_| anyhow::anyhow!("apps.invalid_component"))?;
                let installation = plan
                    .items
                    .into_iter()
                    .next()
                    .and_then(|i| i.installation)
                    .context("apps.invalid_component")?;
                ensure!(
                    installation.enabled
                        && installation.is_pioneer()
                        && installation.secret_refs.is_empty()
                        && matches!(&installation.transport,mcp::McpTransportConfig::StreamableHttp{headers,..} if headers.is_empty()),
                    "apps.invalid_component"
                );
                return Ok(Member::Server(installation));
            }
            _ => {}
        }
    }
    bail!("apps.invalid_component")
}

pub(super) async fn inspect(
    session: &Session,
    parent: &PackageRecord,
    a: args::Component,
) -> Result<Value> {
    let p = parent.clone();
    let component = a.component.clone();
    let server =
        match package_delivery::prepare_cancellable(move |_| member(&p, &component)).await? {
            Member::Skill(result) => {
                ensure!(
                    a.tool.is_none() && a.arguments.is_none(),
                    "apps.invalid_component"
                );
                return Ok(result);
            }
            Member::Server(server) => server,
        };
    ensure!(
        a.tool.is_some() || a.arguments.is_none(),
        "apps.invalid_request"
    );
    let args = a.arguments.unwrap_or_else(|| json!({}));
    ensure!(
        args.is_object() && mcp::validate_mcp_arguments(&args, Default::default()).is_ok(),
        "apps.invalid_request"
    );
    session.check().await?;
    session.ready(parent).await?;
    let mp = session.mp();
    let _hold = mp
        .admit_app_use_locked(parent, false)
        .await?
        .context("apps.runtime_unavailable")?;
    let execution = mp
        .app_runtime
        .status(&parent.id)
        .await
        .execution_id
        .context("apps.runtime_unavailable")?;
    let (_, credential, cancelled) = mp
        .app_runtime
        .upstream(&parent.id, Some(&execution))
        .await
        .context("apps.runtime_unavailable")?;
    let target = Arc::new(Target {
        processor: session.handler.processor.clone(),
        parent: parent.clone(),
        execution,
    });
    let connector = mcp::RmcpRuntimeConnector::new().with_http_resolver(target.clone());
    let timeout = Duration::from_secs(30);
    let mut client = tokio::time::timeout(
        timeout,
        connector.connect(server, pioneer_protocol::generate_id(21), target, now()),
    )
    .await
    .context("apps.test_mcp_failed")?
    .map_err(|_| anyhow::anyhow!("apps.test_mcp_failed"))?;
    let result: Result<Value> = async {
        ensure!(client.startup_failure().is_none(), "apps.test_mcp_failed");
        let tools: Value = serde_json::from_str(&client.initial_catalog().tools_json)?;
        let Some(tool) = a.tool else {
            return Ok(json!({"component":a.component,"tools":tools}));
        };
        ensure!(
            tools
                .as_array()
                .is_some_and(|items| items.iter().any(|v| v["name"] == tool)),
            "apps.invalid_component"
        );
        session.check().await?;
        let response = client
            .call_tool(
                &tool,
                args,
                Default::default(),
                timeout,
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .map_err(|_| anyhow::anyhow!("apps.test_mcp_failed"))?;
        Ok(json!({"component":a.component,"result":response}))
    }
    .await;
    client.shutdown().await;
    ensure!(!cancelled.is_cancelled(), "apps.test_mcp_failed");
    // The server can echo its request headers in tool descriptions or responses.
    let output = serde_json::to_string(&result?)?;
    Ok(serde_json::from_str(
        &output.replace(credential.expose_secret(), "[redacted]"),
    )?)
}
