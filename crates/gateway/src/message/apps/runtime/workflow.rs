use super::super::prefetch;
use super::{credentials::Credentials, guest, provision};
use crate::message::{MessageProcessor, program_tools::Names};
use anyhow::{Context, Result, bail, ensure};
use microsandbox::{NetworkPolicy, NetworkRule};
use pioneer_apps::runtime::Environment;
use pioneer_protocol::{TurnExecutionSecuritySnapshot, TurnNetworkMode, TurnNetworkPolicySnapshot};
use pioneer_workflows::CodeInvocation;
use serde_json::{Value, json};
use std::sync::atomic::Ordering;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

impl MessageProcessor {
    pub(in crate::message) async fn run_workflow_sandbox(
        &self,
        call: CodeInvocation,
        snapshot: TurnExecutionSecuritySnapshot,
        names: Names,
    ) -> Result<Value> {
        let runtime = &self.app_runtime;
        // Subscribe under the same lock as shutdown. The supervisor waits for
        // all admitted steps to finish destroying their VMs before returning.
        let (shutdown, _job) = {
            let worker = runtime.worker.lock().await;
            let (stop, _) = worker.as_ref().context("sandbox_start_failed")?;
            (stop.clone(), runtime.workflow_jobs.token())
        };
        let cancel = call.cancellation.clone();
        let run = self.workflow_vm(call, snapshot, names, &shutdown);
        tokio::pin!(run);
        tokio::select! {
            result = &mut run => result,
            _ = shutdown.cancelled() => {
                cancel.cancel();
                run.await
            }
        }
    }

    async fn workflow_vm(
        &self,
        call: CodeInvocation,
        snapshot: TurnExecutionSecuritySnapshot,
        names: Names,
        shutdown: &CancellationToken,
    ) -> Result<Value> {
        let environment = match call.language.as_str() {
            "python" => Environment::Python,
            "node" => Environment::Node,
            _ => bail!("code_unavailable"),
        };
        let cancel = &call.cancellation;
        let runtime = &self.app_runtime;
        let mut changed = runtime.changed.subscribe();
        while !runtime.recovered.load(Ordering::Acquire) {
            tokio::select! {
                _ = cancel.cancelled() => bail!("cancelled"),
                result = changed.changed() => result?,
            }
        }
        let backend = runtime
            .backend
            .get()
            .context("sandbox_start_failed")?
            .clone();
        if !provision::ready(&backend) {
            let _setup = tokio::select! {
                _ = cancel.cancelled() => bail!("cancelled"),
                guard = runtime.setup.lock() => guard,
            };
            provision::prepare(&backend, cancel)
                .await
                .context("sandbox_start_failed")?;
        }
        let image = provision::image(environment)?;
        let image_guard = tokio::select! {
            _ = cancel.cancelled() => bail!("cancelled"),
            guard = runtime.image_prefetch.for_launch(environment) => guard,
        };
        let pin = prefetch::prepare_image(backend.clone(), environment, true, cancel)
            .await
            .context("sandbox_start_failed")?;
        let credentials = Credentials::bind(names, &call.secrets, &snapshot)
            .await
            .context("secret_unavailable")?;
        let policy = network(&snapshot.network, credentials.as_ref().map(|c| c.port))?;
        let urls = credentials
            .as_ref()
            .map(|c| c.urls.clone())
            .unwrap_or_default();
        let payload =
            serde_json::to_vec(&json!({"source":call.source,"input":call.input,"urls":urls}))?;
        let name = format!(
            "pioneer-workflow-{}",
            hex::encode(rand::random::<[u8; 32]>())
        );
        ensure!(!cancel.is_cancelled(), "cancelled");
        // Let create settle even on cancellation, so it cannot publish a new
        // catalog row after the removal fence. No user code runs during boot.
        let _capacity = self.reserve_guest(&name, 512, 1).await?;
        let created = guest::create(&backend, &name, &image, policy).await;
        drop((pin, image_guard));
        let result = match created {
            Err(_) => Err(anyhow::anyhow!("sandbox_start_failed")),
            Ok(ref sandbox) => {
                let execute = async {
                    guest::execute(
                        sandbox,
                        &call.language,
                        payload,
                        call.iteration,
                        call.attempt_no,
                        cancel,
                        |value| {
                            if call.secrets.is_empty() {
                                self.workflow_stream.emit(
                                    &call.run_id,
                                    &call.step,
                                    call.iteration,
                                    call.attempt_no,
                                    value,
                                );
                            }
                        },
                    )
                    .await
                    .map_err(|error| match error.to_string().as_str() {
                        "temporarily_unavailable" => anyhow::anyhow!("temporarily_unavailable"),
                        _ => anyhow::anyhow!("code_execution_failed"),
                    })
                };
                match &credentials {
                    Some(server) => tokio::select! {
                        result = execute => result,
                        _ = server.serve() => Err(anyhow::anyhow!("secret_unavailable")),
                    },
                    None => execute.await,
                }
            }
        };
        drop(credentials);
        // Also resolve partial creates by name. Do not release the workflow
        // checkpoint until destruction has been confirmed by the SDK.
        if let Ok(vm) = &created {
            let destroyed =
                provision::cleanup_before(Instant::now() + provision::CLEANUP_BUDGET, async {
                    Ok(vm
                        .destroy_with(microsandbox::sandbox::DestroyOptions {
                            force: true,
                            timeout: provision::CLEANUP_BUDGET,
                        })
                        .await?)
                })
                .await;
            if destroyed.is_ok() {
                return result;
            }
        }
        // A step cancellation must not cancel teardown. As with App VMs, only
        // Gateway shutdown can hand unconfirmed cleanup to startup recovery.
        loop {
            let deadline = Instant::now() + provision::CLEANUP_BUDGET;
            if provision::remove(backend.clone(), &name, deadline)
                .await
                .is_ok()
            {
                return result;
            }
            tracing::warn!(sandbox = %name, "Retrying workflow VM cleanup");
            tokio::select! {
                _ = shutdown.cancelled() => bail!("sandbox_cleanup_failed"),
                _ = tokio::time::sleep(provision::CLEANUP_RETRY) => {}
            }
        }
    }
}

pub(in crate::message::apps) fn network(
    snapshot: &TurnNetworkPolicySnapshot,
    port: Option<u16>,
) -> Result<Option<NetworkPolicy>> {
    if snapshot.mode == TurnNetworkMode::Disabled {
        ensure!(port.is_none(), "access_denied");
        return Ok(None);
    }
    let mut rules = NetworkPolicy::builder().default_deny();
    if let Some(port) = port {
        rules = rules.egress(|r| r.tcp().port(port).allow_host());
    }
    rules = rules.egress(|r| r.deny_local().deny_private().deny_meta().deny_multicast());
    for domain in &snapshot.denied_domains {
        if let Some(exact) = domain.strip_prefix('=') {
            let url = url::Url::parse(exact).ok();
            let host = url.as_ref().and_then(|u| u.host_str()).unwrap_or(exact);
            rules = rules.egress(|r| r.deny_domains([host]));
        } else {
            let domain = domain.trim_start_matches("*.").trim_matches('.');
            rules = rules.egress(|r| r.deny_domains([domain]).deny_domain_suffixes([domain]));
        }
    }
    match snapshot.mode {
        TurnNetworkMode::Enabled => rules = rules.egress(|r| r.allow_public()),
        TurnNetworkMode::Restricted => {
            for domain in &snapshot.allowed_domains {
                if let Some(exact) = domain.strip_prefix('=') {
                    // A transport rule cannot authorize an exact *scheme*.
                    // Scoped credential requests check the complete URL separately.
                    if !exact.contains("://") {
                        rules = rules.egress(|r| r.allow_domains([exact]));
                    }
                } else {
                    let domain = domain.trim_start_matches("*.").trim_matches('.');
                    rules =
                        rules.egress(|r| r.allow_domains([domain]).allow_domain_suffixes([domain]));
                }
            }
        }
        TurnNetworkMode::Disabled => unreachable!(),
    }
    let mut policy = rules.build()?;
    policy.rules.insert(0, NetworkRule::allow_dns());
    Ok(Some(policy))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn disabled_network_never_gets_a_route_to_the_host() {
        let policy = TurnNetworkPolicySnapshot::disabled();
        assert!(network(&policy, None).unwrap().is_none());
        assert!(network(&policy, Some(4000)).is_err());
        let mut policy = TurnNetworkPolicySnapshot::enabled();
        policy.denied_domains.push("private.example.org".into());
        assert!(network(&policy, Some(4000)).unwrap().is_some());
    }

    #[tokio::test]
    #[ignore = "requires a supported hypervisor and access to the pinned runtime images"]
    async fn workflow_guest_round_trip_and_teardown() -> Result<()> {
        use microsandbox::Context as _;

        #[cfg(unix)]
        let root = tempfile::tempdir_in("/tmp")?;
        #[cfg(not(unix))]
        let root = tempfile::tempdir()?;
        let backend = provision::backend(root.path())?;
        let cancel = CancellationToken::new();
        provision::prepare(&backend, &cancel).await?;
        assert!(provision::ready(&backend));
        for (environment, source) in [
            (Environment::Python, "print('log')\ninput_data + 1"),
            (
                Environment::Node,
                "return await Promise.resolve(input_data + 1);",
            ),
            (
                Environment::Python,
                "import os, sys\nsys.exit(75) if os.environ['PIONEER_WORKFLOW_ATTEMPT'] == '2' else 0",
            ),
            (
                Environment::Node,
                "if (process.env.PIONEER_WORKFLOW_ITERATION === '3') process.exit(75);",
            ),
            (Environment::Python, "raise RuntimeError()"),
            (Environment::Node, "while (true) {}"),
        ] {
            let image = provision::image(environment)?;
            let pin = prefetch::prepare_image(backend.clone(), environment, true, &cancel).await?;
            let name = format!(
                "pioneer-workflow-{}",
                hex::encode(rand::random::<[u8; 32]>())
            );
            let vm = guest::create(&backend, &name, &image, None).await?;
            drop(pin);
            let token = cancel.child_token();
            let infinite = source.starts_with("while");
            if infinite {
                let stop = token.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    stop.cancel();
                });
            }
            let payload = serde_json::to_vec(&json!({"input":41,"source":source,"urls":{}}))?;
            let result =
                guest::execute(&vm, environment.name(), payload, 3, 2, &token, |_| {}).await;
            vm.destroy_with(microsandbox::sandbox::DestroyOptions {
                force: true,
                timeout: provision::CLEANUP_BUDGET,
            })
            .await?;
            assert!(backend.sandboxes().list().await?.sandboxes.is_empty());
            if infinite {
                assert_eq!(result.unwrap_err().to_string(), "cancelled");
            } else if source.contains("exit(75)") {
                assert_eq!(result.unwrap_err().to_string(), "temporarily_unavailable");
            } else if source.starts_with("raise") {
                assert_eq!(result.unwrap_err().to_string(), "code_execution_failed");
            } else {
                assert_eq!(result?, json!(42));
            }
        }
        Ok(())
    }
}
