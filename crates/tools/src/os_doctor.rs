//! On-demand host diagnostics. Only the image's fixed probes run as Gateway.
//! Agent commands still go through the ordinary execution sandbox.
use crate::context::{FunctionToolOutput, ToolInvocation, ToolOutput, ToolPayload};
use crate::file_policy::FilePolicyChecker;
use crate::network_policy::enforce_network_url;
use crate::registry::ToolHandler;
use crate::spec::configured_builtin_spec;
use crate::{
    ConfiguredToolSpec, ExecutionClass, PayloadKind, ToolError, ToolIdempotencyMode,
    ToolRecoveryMetadata, ToolRetryClass,
};
use async_trait::async_trait;
use process_wrap::tokio::{CommandWrap, KillOnDrop};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use tokio::{io::AsyncReadExt, process::Command, sync::Semaphore};
use tokio_util::sync::CancellationToken;

pub const NAME: &str = "pioneer_os_doctor";
// The network policy represents hosts as origins. Doctor only resolves DNS.
pub(crate) const DNS_ORIGIN: &str = "https://example.com/";
const PROGRAM: &str = "/usr/bin/pioneer-os-doctor";
pub(crate) const WRITE_DIRS: [&str; 2] = ["/var/lib/pioneer-workdir", "/tmp"];
const MAX_BYTES: u64 = 256 * 1024;
const FULL_SECONDS: u64 = 270;
static FULL_PROBE: Semaphore = Semaphore::const_new(1);

pub fn spec() -> ConfiguredToolSpec {
    configured_builtin_spec(
        NAME,
        "Diagnose PioneerOS host readiness and services without making repairs. Start with {}. Quick and full checks resolve example.com. For live resource counters alone, request section resources. Read status, checks and remedies even when the host is degraded or blocked.",
        json!({
            "type": "object",
            "properties": {
                "section":{"type":"string","enum":["resources"],"description":"Read current RAM, swap, CPU, I/O, shared quota and this thread’s process limits without probes or DNS. Omit full."},
                "full": {"type": "boolean", "default": false, "description": "Only for deeper diagnostics. Writes temporary files, exercises installed tools, renders a local page in Chromium and starts a disposable 512 MiB microVM."}
            },
            "additionalProperties": false
        }),
        PayloadKind::Function,
        ExecutionClass::Shared,
        ToolRecoveryMetadata {
            retry_class: ToolRetryClass::Never,
            idempotency_mode: ToolIdempotencyMode::None,
            max_attempts: 1,
            can_resume: false,
            max_wall_clock_secs: Some(FULL_SECONDS + 10),
        },
    )
}

pub(crate) fn full_mode(args: &Value) -> Result<bool, ToolError> {
    if let Some(fields) = args.as_object() {
        if fields.is_empty() {
            return Ok(false);
        }
        if fields.len() == 1
            && let Some(full) = fields.get("full").and_then(Value::as_bool)
        {
            return Ok(full);
        }
    }
    Err(ToolError::invalid_arguments(
        r#"Expected {}, {"full":true/false} or {"section":"resources"}"#,
    ))
}

// Project the public v1 fields. Do not forward directory lists, unknown fields,
// raw process output or serde errors to the model.
#[derive(Deserialize, Serialize)]
struct Report {
    schema_version: u8,
    scope: String,
    mode: String,
    status: String,
    checks: Vec<Check>,
    #[serde(skip_serializing_if = "Option::is_none")]
    storage: Option<Storage>,
}

#[derive(Deserialize, Serialize)]
struct Check {
    id: String,
    status: String,
    detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    remedy: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct Storage {
    project_id: u32,
    reserve_bytes: u64,
    total_bytes: u64,
    free_bytes: u64,
    limit_bytes: u64,
    used_bytes: u64,
    available_bytes: u64,
    level: String,
    unclassified_directories: u64,
    sampled_at_boot_seconds: u64,
}

fn report(bytes: &[u8], code: Option<i32>, full: bool) -> Result<Value, ToolError> {
    let invalid = || ToolError::execution_failed("Invalid PioneerOS Doctor report");
    let report: Report = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    let mut severity: usize = 0;
    for check in &report.checks {
        let level = match check.status.as_str() {
            "pass" => 0,
            "warn" => 1,
            "fail" => 2,
            _ => return Err(invalid()),
        };
        severity = severity.max(level);
    }
    if report.schema_version != 1
        || report.scope != "host"
        || report.mode != (if full { "full" } else { "quick" })
        || !report.checks.iter().any(|check| check.id == "identity")
        || report.status != ["ready", "degraded", "blocked"][severity]
        || code != Some(severity as i32)
    {
        return Err(invalid());
    }
    serde_json::to_value(report).map_err(|_| invalid())
}

fn command(full: bool) -> Command {
    let mut cmd = Command::new(PROGRAM);
    cmd.env_clear()
        .env("PATH", "/usr/bin:/usr/sbin")
        .env("LC_ALL", "C")
        .current_dir("/")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .arg("--json");
    if full {
        cmd.arg("--full");
    }
    cmd
}

fn doctor_error(message: &'static str, error: std::io::Error) -> ToolError {
    match pioneer_process::launch_hint(&error) {
        Some(hint) => ToolError::execution_failed(format!("{message}. {hint}")),
        None => ToolError::execution_failed(message),
    }
}

async fn run(
    full: bool,
    cancel: CancellationToken,
    max_duration_ms: u64,
) -> Result<Value, ToolError> {
    let _permit = if full {
        Some(FULL_PROBE.try_acquire().map_err(|_| {
            ToolError::execution_failed("A full PioneerOS diagnostic is already running")
        })?)
    } else {
        None
    };
    let cancelled = || ToolError::cancelled("PioneerOS diagnostics cancelled");
    if max_duration_ms == 0 {
        return Err(ToolError::Rejected("Process time limit is zero".into()));
    }
    if cancel.is_cancelled() {
        return Err(cancelled());
    }
    let mut wrapped = CommandWrap::from(command(full));
    wrapped.wrap(KillOnDrop);
    #[cfg(unix)]
    wrapped.wrap(process_wrap::tokio::ProcessGroup::leader());
    let lease = pioneer_process::prepare_doctor(wrapped.command_mut())
        .map_err(|error| doctor_error("Could not isolate PioneerOS Doctor", error))?;
    let mut child = wrapped
        .spawn()
        .map_err(|error| doctor_error("Could not start PioneerOS Doctor", error))?;
    let mut bytes = Vec::new();
    let operation = async {
        let stdout = child
            .stdout()
            .take()
            .ok_or_else(|| ToolError::internal("Missing Doctor output pipe"))?;
        stdout
            .take(MAX_BYTES + 1)
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| ToolError::execution_failed("Could not read PioneerOS Doctor report"))?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(ToolError::execution_failed(
                "PioneerOS Doctor report too large",
            ));
        }
        child
            .wait()
            .await
            .map_err(|_| ToolError::execution_failed("Could not wait for PioneerOS Doctor"))
    };
    let deadline = Duration::from_secs(if full { FULL_SECONDS } else { 90 })
        .min(Duration::from_millis(max_duration_ms));
    let result = tokio::select! {
        _ = cancel.cancelled() => Err(cancelled()),
        result = tokio::time::timeout(deadline, operation) => result.unwrap_or_else(|_| Err(ToolError::execution_failed("PioneerOS diagnostics timed out"))),
    };
    match result {
        Ok(status) => {
            if !status.success()
                && let Some(cause) = lease.limit()
            {
                return Err(ToolError::execution_failed(cause.message()));
            }
            report(&bytes, status.code(), full)
        }
        Err(error) => {
            let _ = tokio::time::timeout(Duration::from_secs(5), Box::into_pin(child.kill())).await;
            Err(error)
        }
    }
}

fn check_permissions(
    snapshot: &pioneer_protocol::TurnExecutionSecuritySnapshot,
    full: bool,
) -> Result<(), ToolError> {
    // Doctor performs a fixed DNS lookup in both modes.
    enforce_network_url(Some(snapshot), DNS_ORIGIN, NAME)?;
    if full {
        crate::process_policy::enforce_process_policy(snapshot, &[PROGRAM.to_owned()])?;
        if WRITE_DIRS
            .iter()
            .any(|dir| !FilePolicyChecker::check_write(snapshot, *dir).is_allowed())
        {
            return Err(ToolError::Rejected(
                "Full diagnostics require temporary and working directory writes".into(),
            ));
        }
    }
    Ok(())
}

pub(crate) struct Handler(pub(crate) pioneer_process::Owner);

pub(crate) fn resources_only(args: &Value) -> bool {
    args.as_object().is_some_and(|fields| {
        fields.len() == 1 && fields.get("section").and_then(Value::as_str) == Some("resources")
    })
}

#[async_trait]
impl ToolHandler for Handler {
    async fn handle(
        &self,
        invocation: ToolInvocation,
        _trace: crate::events::ToolEventTrace,
    ) -> Result<Box<dyn ToolOutput>, ToolError> {
        let ToolPayload::Function { arguments } = invocation.payload else {
            return Err(ToolError::invalid_arguments("Expected function arguments"));
        };
        let snapshot = invocation
            .execution_security_snapshot
            .as_ref()
            .ok_or_else(|| {
                ToolError::Rejected("Missing PioneerOS diagnostic permissions".into())
            })?;
        if resources_only(&arguments) {
            if invocation.cancellation.is_cancelled() {
                return Err(ToolError::cancelled("PioneerOS diagnostics cancelled"));
            }
            let payload = pioneer_process::resources(&self.0).map_err(|error| {
                doctor_error("Could not read PioneerOS resource counters", error)
            })?;
            return Ok(Box::new(FunctionToolOutput::with_payload(
                payload.to_string(),
                true,
                payload,
            )));
        }
        let full = full_mode(&arguments)?;
        check_permissions(snapshot, full)?;
        let payload = run(
            full,
            invocation.cancellation,
            snapshot.process.timeout.max_duration_ms,
        )
        .await?;
        Ok(Box::new(FunctionToolOutput::with_payload(
            payload.to_string(),
            true,
            payload,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn os_contract_resource_report_is_exclusive() {
        assert!(resources_only(&json!({"section":"resources"})));
        for args in [
            json!({"section":"resources","full":false}),
            json!({"section":"other"}),
            json!({"section":"resources","owner":"x"}),
        ] {
            assert!(!resources_only(&args));
            assert!(full_mode(&args).is_err());
        }
    }
    #[test]
    fn os_contract_doctor_only_accepts_two_fixed_invocations() {
        for (args, full) in [
            (json!({}), false),
            (json!({"full": false}), false),
            (json!({"full": true}), true),
        ] {
            assert_eq!(full_mode(&args).unwrap(), full);
            let cmd = command(full);
            let cmd = cmd.as_std();
            assert_eq!(cmd.get_program(), std::ffi::OsStr::new(PROGRAM));
            let expected = if full {
                vec!["--json", "--full"]
            } else {
                vec!["--json"]
            };
            assert_eq!(
                cmd.get_args()
                    .map(|arg| arg.to_str().unwrap())
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(cmd.get_current_dir(), Some(std::path::Path::new("/")));
        }
        for args in [
            json!([]),
            json!(null),
            json!({"full":null}),
            json!({"full":"true"}),
            json!({"full":true,"path":"other"}),
            json!({"args":["--help"]}),
        ] {
            assert!(full_mode(&args).is_err());
        }
    }

    #[test]
    fn os_contract_doctor_returns_findings_even_for_nonzero_exits() {
        for (code, status, level) in [
            (0, "ready", "pass"),
            (1, "degraded", "warn"),
            (2, "blocked", "fail"),
        ] {
            let input = json!({
                "schema_version": 1, "scope":"host","mode":"full","status":status,
                "checks":[{"id":"identity","status":"pass","detail":"pioneer"},
                          {"id":"isolation.microvm","status":level,"detail":"probe result","remedy":"Check KVM","extra":"private"}],
                "storage":{"project_id":41001,"reserve_bytes":5368709120u64,"total_bytes":100,"free_bytes":80,
                    "used_bytes":20,"limit_bytes":60,"available_bytes":40,"level":"ok",
                    "unclassified_directories":0,"sampled_at_boot_seconds":34,"directories":["private"]},
                "stderr":"private"
            });
            let bytes = serde_json::to_vec(&input).unwrap();
            let output = report(&bytes, Some(code), true).unwrap();
            assert_eq!(output["status"], status);
            assert_eq!(output["checks"][1]["remedy"], "Check KVM");
            assert_eq!(output["storage"]["available_bytes"], 40);
            assert!(!output.to_string().contains("private"));
            assert!(report(&bytes, Some(code), false).is_err());
            assert!(report(&bytes, Some((code + 1) % 3), true).is_err());
            assert!(report(&bytes, None, true).is_err());
        }
    }

    #[test]
    fn os_contract_doctor_rejects_malformed_or_unrelated_reports() {
        let valid = json!({"schema_version":1, "scope":"host","mode":"quick","status":"ready",
                          "checks":[{"id":"identity","status":"pass","detail":"pioneer"}]});
        assert!(report(valid.to_string().as_bytes(), Some(0), false).is_ok());
        for (key, value) in [
            ("schema_version", json!(2)),
            ("scope", json!("guest")),
            ("checks", json!([])),
            ("status", json!("blocked")),
        ] {
            let mut input = valid.clone();
            input[key] = value;
            assert!(report(input.to_string().as_bytes(), Some(0), false).is_err());
        }
        let err = report(b"private output", Some(64), false).unwrap_err();
        assert!(!err.to_string().contains("private"));
    }

    #[test]
    fn os_contract_doctor_checks_resolved_turn_restrictions() {
        let mut snapshot =
            pioneer_protocol::TurnExecutionSecuritySnapshot::unrestricted_full_access("/", 0);
        assert!(check_permissions(&snapshot, false).is_ok());
        snapshot.process.shell.enabled = false;
        assert!(matches!(
            check_permissions(&snapshot, true),
            Err(ToolError::Rejected(_))
        ));
        snapshot.network = pioneer_protocol::TurnNetworkPolicySnapshot::disabled();
        snapshot.sandbox.network = snapshot.network.clone();
        assert!(matches!(
            check_permissions(&snapshot, false),
            Err(ToolError::Rejected(_))
        ));
    }

    #[tokio::test]
    async fn os_contract_doctor_cancelled_before_spawn() {
        let token = CancellationToken::new();
        token.cancel();
        assert!(matches!(
            run(false, token, 1000).await,
            Err(ToolError::Cancelled(_))
        ));
    }
}
