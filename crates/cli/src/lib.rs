// This crate also computes the layout of Gateway's nested startup future.
#![recursion_limit = "256"]

include!(concat!(env!("OUT_DIR"), "/pioneer-build-section.rs"));
mod dev_app;
#[cfg(all(debug_assertions, feature = "computer-use"))]
mod dev_runtime;
mod diagnostics;
mod installer;
mod secrets;
mod service;
mod task_invariants;

use anyhow::Result;
use pioneer_config::InstallManagedBy;
use serde_json::json;
use std::env;
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::io::{self, Write};
use tracing::warn;

pub fn main_entry() {
    // This must remain the first dispatch in the signed binary. The hidden
    // stdio helper cannot initialize tracing, Sentry, Gateway, or ordinary CLI
    // parsing because stdout is exclusively the provider MCP transport.
    if let Some(exit_code) = dispatch_hidden_cli_mcp_stdio(env::args_os().skip(1)) {
        if exit_code != 0 {
            std::process::exit(exit_code);
        }
        return;
    }

    #[cfg(target_os = "macos")]
    if let Some(result) = pioneer_gateway::dispatch_livekit_supervisor(env::args_os().skip(1)) {
        if result.is_err() {
            std::process::exit(1);
        }
        return;
    }

    std::hint::black_box(&PIONEER_BUILD_SECTION);
    let _ = pioneer_observability::identity::configure_build(include_str!(concat!(
        env!("OUT_DIR"),
        "/pioneer-build.json"
    )));

    // Operator diagnostics can contain private local artifact/tool failures.
    // Keep this local command outside ordinary CLI Sentry/tracing initialization;
    // the selected application authorizes observations through its own consent.
    if env::args_os().nth(1).as_deref() == Some(OsStr::new("diagnostics")) {
        if let Err(error) = diagnostics::run(env::args().skip(2)) {
            eprintln!("{error:#}");
            std::process::exit(1);
        }
        return;
    }

    // The service loads its persisted telemetry preference inside the Gateway.
    // Keep external reporting closed until then so an existing opt-out also
    // covers the service bootstrap performed by this shared CLI binary.
    if env::args_os().nth(1).as_deref() == Some(OsStr::new(service::SERVICE_MODE_ARG)) {
        pioneer_observability::set_telemetry_enabled(false);
    }

    let sentry_guard =
        pioneer_observability::init_sentry(pioneer_observability::SentryTarget::Shared);
    if requests_json_output(env::args_os().skip(1)) {
        pioneer_observability::init_tracing_to_stderr(sentry_guard.is_some());
    } else {
        pioneer_observability::init_tracing(sentry_guard.is_some());
    }

    if let Err(error) = run() {
        if is_usage_error(&error) {
            eprintln!("{error:#}");
        } else if installer::is_transient_download_error(&error) {
            warn!(
                error = %format!("{error:#}"),
                "pioneer command failed after transient installer network failure"
            );
        } else {
            warn!(error = %format!("{error:#}"), "pioneer command failed");
            pioneer_observability::capture_anyhow(&error);
        }
        drop(sentry_guard);
        std::process::exit(1);
    }
}

fn requests_json_output(args: impl Iterator<Item = OsString>) -> bool {
    args.into_iter()
        .any(|arg| arg == OsStr::new("--json") || arg == OsStr::new("diagnostics"))
}

fn dispatch_hidden_cli_mcp_stdio(args: impl Iterator<Item = OsString>) -> Option<i32> {
    let bootstrap_path = match pioneer_cli_mcp_bridge::helper::parse_hidden_helper_args(args) {
        Ok(None) => return None,
        Ok(Some(path)) => path,
        Err(error) => {
            eprintln!(
                "{}",
                pioneer_cli_mcp_bridge::helper::bounded_diagnostic(&error)
            );
            return Some(2);
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => {
            eprintln!("CLI MCP helper runtime initialization failed");
            return Some(1);
        }
    };
    match runtime.block_on(pioneer_cli_mcp_bridge::helper::run_hidden_helper(
        &bootstrap_path,
    )) {
        Ok(()) => Some(0),
        Err(error) => {
            eprintln!(
                "{}",
                pioneer_cli_mcp_bridge::helper::bounded_diagnostic(&error)
            );
            Some(1)
        }
    }
}

#[derive(Debug)]
pub(crate) struct CliUsageError {
    message: String,
}

impl fmt::Display for CliUsageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.message.as_str())
    }
}

impl std::error::Error for CliUsageError {}

pub(crate) fn usage_error(message: impl Into<String>) -> anyhow::Error {
    CliUsageError {
        message: message.into(),
    }
    .into()
}

fn is_usage_error(error: &anyhow::Error) -> bool {
    error.downcast_ref::<CliUsageError>().is_some()
}

fn run() -> Result<()> {
    run_with_args(env::args().skip(1))
}

fn run_with_args(mut args: impl Iterator<Item = String>) -> Result<()> {
    let command = args.next();
    if cfg!(feature = "os")
        && matches!(
            command.as_deref(),
            Some("install" | "update" | "self-update" | "start" | "stop")
        )
    {
        return Err(usage_error(
            "Pioneer OS owns Gateway installation, updates and service lifecycle",
        ));
    }
    match command.as_deref() {
        Some(command @ ("install" | "update" | "self-update")) => {
            let (options, json_output) = parse_install_command_options(command, args)?;
            let command = options.command;
            // Complete installer side effects before acquiring stdout or writing the report.
            let result = installer::run_install(options);
            finish_install_result(command, result, json_output, &mut io::stdout().lock())
        }
        Some("start") => {
            let json_output = parse_optional_json_flag(args)?;
            let report = service::start_gateway_service()?;
            if json_output {
                print_start_report(report)
            } else {
                Ok(())
            }
        }
        Some("device") => match args.next().as_deref() {
            Some("create") => {
                let json_output = parse_optional_json_flag(args)?;
                let device = service::create_device()?;
                if json_output {
                    println!("{}", serde_json::to_string_pretty(&device)?);
                } else {
                    println!("{}", device.activation_code.expose_secret());
                }
                Ok(())
            }
            Some(command) => Err(usage_error(format!(
                "unknown device command: {command}; expected `create`"
            ))),
            None => Err(usage_error("missing device command; expected `create`")),
        },
        Some("dev") => dev_app::run(args),
        Some("diagnostics") => diagnostics::run(args),
        Some("task-invariants") => task_invariants::run(args),
        Some("secrets") => secrets::run(args),
        Some("status") => {
            let json_output = parse_optional_json_flag(args)?;
            print_status(json_output)
        }
        Some("version") | Some("--version") | Some("-V") => {
            let json_output = parse_optional_json_flag(args)?;
            print_version(json_output)
        }
        Some("stop") => {
            ensure_no_extra_args(args)?;
            service::stop_gateway_service()
        }
        Some(service::SERVICE_MODE_ARG) => {
            if let Some(environment) = parse_gateway_service_environment(args)? {
                environment.select_for_foreground_gateway()?;
            }
            service::run_gateway_service()
        }
        Some("help") | Some("--help") | Some("-h") | None => {
            print_help();
            Ok(())
        }
        Some(command) => Err(usage_error(format!(
            "unknown command: {command}\n\n{}",
            help_text()
        ))),
    }
}

fn ensure_no_extra_args(mut args: impl Iterator<Item = String>) -> Result<()> {
    if let Some(extra) = args.next() {
        return Err(usage_error(format!("unexpected argument: {extra}")));
    }
    Ok(())
}

fn parse_gateway_service_environment(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<pioneer_config::RuntimeEnvironment>> {
    match args.next().as_deref() {
        None => Ok(None),
        Some("--environment") => {
            match args.next().as_deref() {
                Some("production") => {}
                Some(value) => {
                    return Err(usage_error(format!(
                        "invalid environment: {value}; expected `production`"
                    )));
                }
                None => {
                    return Err(usage_error(
                        "missing value for --environment; expected `production`",
                    ));
                }
            }
            ensure_no_extra_args(args)?;
            Ok(Some(pioneer_config::RuntimeEnvironment::Production))
        }
        Some(flag) => Err(usage_error(format!(
            "unexpected argument: {flag}; expected `--environment production`"
        ))),
    }
}

fn parse_optional_json_flag(mut args: impl Iterator<Item = String>) -> Result<bool> {
    match args.next().as_deref() {
        None => Ok(false),
        Some("--json") => {
            ensure_no_extra_args(args)?;
            Ok(true)
        }
        Some(flag) => Err(usage_error(format!(
            "unexpected argument: {flag}; expected `--json`"
        ))),
    }
}

fn parse_install_options(
    command: installer::InstallCommand,
    mut args: impl Iterator<Item = String>,
) -> Result<(installer::InstallOptions, bool)> {
    let mut source_kind: Option<String> = None;
    let mut asset_path = None;
    let mut checksums_path = None;
    let mut channel = installer::ReleaseChannel::Stable;
    let mut channel_explicit = false;
    let mut version = None;
    let mut managed_by = InstallManagedBy::Manual;
    let mut no_start = false;
    let mut force_start = false;
    let mut json_output = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--source" => {
                let value = args.next().ok_or_else(|| {
                    usage_error("`--source` requires a value: local|release|channel")
                })?;
                source_kind = Some(value.trim().to_ascii_lowercase());
            }
            "--asset" => {
                let value = args
                    .next()
                    .ok_or_else(|| usage_error("`--asset` requires a file path value"))?;
                asset_path = Some(std::path::PathBuf::from(value));
            }
            "--checksums" => {
                let value = args
                    .next()
                    .ok_or_else(|| usage_error("`--checksums` requires a file path value"))?;
                checksums_path = Some(std::path::PathBuf::from(value));
            }
            "--channel" => {
                let value = args.next().ok_or_else(|| {
                    usage_error("`--channel` requires a value: stable|beta|canary")
                })?;
                channel = parse_release_channel(value.as_str())?;
                channel_explicit = true;
            }
            "--version" => {
                let value = args
                    .next()
                    .ok_or_else(|| usage_error("`--version` requires a value"))?;
                version = Some(value);
            }
            "--managed-by" => {
                let value = args.next().ok_or_else(|| {
                    usage_error("`--managed-by` requires a value: script|desktop|manual|unknown")
                })?;
                managed_by = parse_managed_by_flag(value.as_str())?;
            }
            "--no-start" => {
                no_start = true;
            }
            "--force-start" => {
                force_start = true;
            }
            "--json" => {
                json_output = true;
            }
            flag => {
                return Err(usage_error(format!(
                    "unexpected argument for install/update: {flag}\n\n{}",
                    help_text()
                )));
            }
        }
    }

    let source = match source_kind.as_deref() {
        Some("local") => {
            let asset_path = asset_path.ok_or_else(|| {
                usage_error("missing required `--asset <path>` for --source local")
            })?;
            let checksums_path = checksums_path.ok_or_else(|| {
                usage_error("missing required `--checksums <path>` for --source local")
            })?;
            installer::InstallSourceSpec::Local {
                asset_path,
                checksums_path,
            }
        }
        Some("release") => {
            if asset_path.is_some() || checksums_path.is_some() {
                return Err(usage_error(
                    "`--asset/--checksums` cannot be used with `--source release`",
                ));
            }
            installer::InstallSourceSpec::Release { channel, version }
        }
        Some("channel") => {
            if asset_path.is_some() || checksums_path.is_some() {
                return Err(usage_error(
                    "`--asset/--checksums` cannot be used with `--source channel`",
                ));
            }
            if !channel_explicit {
                return Err(usage_error(
                    "`--source channel` requires explicit `--channel stable|beta|canary`",
                ));
            }
            if version.is_some() {
                return Err(usage_error(
                    "`--version` cannot be used with `--source channel`",
                ));
            }
            installer::InstallSourceSpec::Release {
                channel,
                version: None,
            }
        }
        Some(other) => {
            return Err(usage_error(format!(
                "invalid value for --source: {other}; expected local|release|channel"
            )));
        }
        None => {
            if asset_path.is_some() || checksums_path.is_some() {
                let asset_path =
                    asset_path.ok_or_else(|| usage_error("missing required `--asset <path>`"))?;
                let checksums_path = checksums_path
                    .ok_or_else(|| usage_error("missing required `--checksums <path>`"))?;
                installer::InstallSourceSpec::Local {
                    asset_path,
                    checksums_path,
                }
            } else {
                installer::InstallSourceSpec::Release { channel, version }
            }
        }
    };

    Ok((
        installer::InstallOptions {
            command,
            source,
            managed_by,
            no_start,
            force_start,
        },
        json_output,
    ))
}

fn parse_release_channel(value: &str) -> Result<installer::ReleaseChannel> {
    match value.trim().to_ascii_lowercase().as_str() {
        "stable" => Ok(installer::ReleaseChannel::Stable),
        "beta" => Ok(installer::ReleaseChannel::Beta),
        "canary" => Ok(installer::ReleaseChannel::Canary),
        _ => Err(usage_error(format!(
            "invalid value for --channel: {}; expected stable|beta|canary",
            value
        ))),
    }
}

fn parse_managed_by_flag(value: &str) -> Result<InstallManagedBy> {
    match value.trim().to_ascii_lowercase().as_str() {
        "script" => Ok(InstallManagedBy::Script),
        "desktop" => Ok(InstallManagedBy::Desktop),
        "manual" => Ok(InstallManagedBy::Manual),
        "unknown" => Ok(InstallManagedBy::Unknown),
        _ => Err(usage_error(format!(
            "invalid value for --managed-by: {}; expected script|desktop|manual|unknown",
            value
        ))),
    }
}

fn parse_install_command_options(
    command: &str,
    args: impl Iterator<Item = String>,
) -> Result<(installer::InstallOptions, bool)> {
    let command = match command {
        "install" => installer::InstallCommand::Install,
        "update" | "self-update" => installer::InstallCommand::Update,
        _ => return Err(usage_error(format!("unknown install command: {command}"))),
    };
    parse_install_options(command, args)
}

#[derive(Debug)]
struct InstallFailureReportError(anyhow::Error);

impl fmt::Display for InstallFailureReportError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "failed to output installation failure report: {:#}",
            self.0
        )
    }
}

fn finish_install_result(
    command: installer::InstallCommand,
    result: Result<installer::InstallReport>,
    json_output: bool,
    writer: &mut impl Write,
) -> Result<()> {
    match result {
        Ok(report) => print_install_report(report, json_output, writer),
        Err(error) => {
            if json_output {
                if let Err(report_error) = print_install_failure_json(command, &error, writer) {
                    // Keep the installer error as the source, including anyhow downcasts.
                    return Err(error.context(InstallFailureReportError(report_error)));
                }
            }
            Err(error)
        }
    }
}

fn write_install_report(writer: &mut impl Write, bytes: &[u8]) -> Result<()> {
    // write_all handles short writes. Never flush or retry after a failed write.
    let result = writer.write_all(bytes).and_then(|()| writer.flush());
    match result {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::BrokenPipe => Ok(()),
        Err(error) => {
            Err(anyhow::Error::new(error).context("failed to write or flush install report"))
        }
    }
}

fn print_install_report(
    report: installer::InstallReport,
    json_output: bool,
    writer: &mut impl Write,
) -> Result<()> {
    if json_output {
        let mut bytes = serde_json::to_vec_pretty(&report)?;
        bytes.push(b'\n');
        return write_install_report(writer, &bytes);
    }

    let mut bytes = Vec::new();
    writeln!(bytes, "Phase: {}", report.phase)?;
    writeln!(bytes, "Command: {}", report.command)?;
    writeln!(bytes, "Install root: {}", report.install_root)?;
    writeln!(bytes, "Installed binary: {}", report.installed_binary)?;
    writeln!(bytes, "Installed version: {}", report.installed_version)?;
    writeln!(
        bytes,
        "Service active before install: {}",
        report.was_active
    )?;
    writeln!(bytes, "Service started after install: {}", report.started)?;
    writeln!(
        bytes,
        "Command link created: {}",
        report.command_link_created
    )?;
    writeln!(bytes, "PATH updated: {}", report.path_updated)?;
    writeln!(bytes, "Service active now: {}", report.service_active)?;
    writeln!(bytes, "Gateway reachable now: {}", report.gateway_reachable)?;
    if !report.warnings.is_empty() {
        writeln!(bytes, "Warnings:")?;
        for warning in report.warnings {
            writeln!(bytes, "- [{}] {}", warning.code, warning.message)?;
        }
    }
    write_install_report(writer, &bytes)
}

fn print_install_failure_json(
    command: installer::InstallCommand,
    error: &anyhow::Error,
    writer: &mut impl Write,
) -> Result<()> {
    let error_text = format!("{error:#}");
    let rollback = error
        .chain()
        .find_map(|source| source.downcast_ref::<installer::InstallRecoveryFailure>())
        .map(|failure| &failure.rollback);
    let rolled_back = rollback.is_some_and(|outcome| outcome.performed());
    let health_failure = error
        .chain()
        .find_map(|source| source.downcast_ref::<installer::GatewayHealthFailure>());
    let error_code = install_error_code(command, error_text.as_str());
    let payload = json!({
        "phase": "failed",
        "command": match command {
            installer::InstallCommand::Install => "install",
            installer::InstallCommand::Update => "update",
        },
        "installed_version": env!("CARGO_PKG_VERSION"),
        "service_active": rollback.is_some_and(|outcome| outcome.healthy()),
        "gateway_reachable": rollback.is_some_and(|outcome| outcome.healthy()),
        "command_link_created": false,
        "path_updated": false,
        "rollback_performed": rolled_back,
        "rollback_outcome": rollback,
        "gateway_health_failure": health_failure,
        "rollback_healthy": rollback.is_some_and(|outcome| outcome.healthy()),
        "error_code": error_code,
        "warnings": [],
        "stage_timings": [],
        "error": error_text,
    });
    let mut bytes = serde_json::to_vec_pretty(&payload)?;
    bytes.push(b'\n');
    write_install_report(writer, &bytes)
}

fn install_error_code(command: installer::InstallCommand, error_text: &str) -> &'static str {
    if error_text.contains("transient network failure") {
        return "download_transient_network_failure";
    }
    if error_text.contains("checksum mismatch") {
        return "checksum_mismatch";
    }
    if error_text.contains("health check") {
        return "health_check_failed";
    }
    if error_text.contains("persist install-state") {
        return "install_state_persist_failed";
    }
    if error_text.contains("systemd linger") {
        return "linux_linger_required";
    }
    if error_text.contains("Permission denied") || error_text.contains("Access is denied") {
        return "insufficient_privileges";
    }

    match command {
        installer::InstallCommand::Install => "install_failed",
        installer::InstallCommand::Update => "update_failed",
    }
}

fn print_start_report(mut report: service::GatewayServiceStartReport) -> Result<()> {
    let status = report.observe("service.status.probe", service::gateway_service_status)?;
    let payload = json!({
        "phase": "started",
        "installed_version": env!("CARGO_PKG_VERSION"),
        "service_active": status.service_active,
        "gateway_reachable": status.gateway_reachable,
        "rollback_performed": false,
        "error_code": serde_json::Value::Null,
        "warnings": report.warnings,
        "stage_timings": report.stage_timings,
    });
    println!("{}", serde_json::to_string_pretty(&payload)?);
    Ok(())
}

fn print_version(json_output: bool) -> Result<()> {
    if json_output {
        let mut version = json!({
            "name": binary_display_name(),
            "version": env!("CARGO_PKG_VERSION"),
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
            "computer_use": cfg!(feature = "computer-use"),
            "compiled_database_migrations": pioneer_gateway::compiled_database_migration_names()
        });
        if cfg!(feature = "os") {
            version["gateway_variant"] = json!("os");
        }
        println!("{}", serde_json::to_string_pretty(&version)?);
    } else {
        println!("{} {}", binary_display_name(), env!("CARGO_PKG_VERSION"));
    }

    Ok(())
}

fn print_status(json_output: bool) -> Result<()> {
    let status = service::gateway_service_status()?;

    if json_output {
        println!("{}", serde_json::to_string_pretty(&status)?);
        return Ok(());
    }

    println!("Service name: {}", status.service_name);
    println!("Listen address: {}", status.listen_addr);
    println!("Service active: {}", status.service_active);
    println!("Gateway reachable: {}", status.gateway_reachable);
    println!("Runtime home: {}", status.runtime_home);

    if let Some(install_state) = status.install_state {
        println!("Install state version: {}", install_state.version);
        println!(
            "Managed by: {}",
            managed_by_label(&install_state.managed_by)
        );
        println!("Installed version: {}", install_state.installed_version);
        println!("Binary path: {}", install_state.binary_path.display());
        if let Some(root) = install_state.install_root {
            println!("Install root: {}", root.display());
        }
        println!(
            "Install state updated_at_unix: {}",
            install_state.updated_at_unix
        );
    } else {
        if cfg!(feature = "os") {
            println!("Managed by: Pioneer OS");
        } else {
            println!("Install state: not found");
        }
    }

    Ok(())
}

fn managed_by_label(value: &InstallManagedBy) -> &'static str {
    match value {
        InstallManagedBy::Script => "script",
        InstallManagedBy::Desktop => "desktop",
        InstallManagedBy::Manual => "manual",
        InstallManagedBy::Unknown => "unknown",
    }
}

fn print_help() {
    println!("{}", help_text());
}

fn help_text() -> String {
    if cfg!(feature = "os") {
        return "Pioneer OS managed Gateway\nUsage: pioneer gateway-service | status | version | device create | diagnostics | secrets | task-invariants | dev".into();
    }
    let command = binary_display_name();
    format!(
        "Usage:
  {command} install [--source local|release|channel] [--asset <path> --checksums <path>] [--channel stable|beta|canary] [--version x.y.z]
                  [--managed-by desktop|script|manual|unknown] [--no-start] [--force-start] [--json]
  {command} update [--source local|release|channel] [--asset <path> --checksums <path>] [--channel stable|beta|canary] [--version x.y.z]
                 [--managed-by desktop|script|manual|unknown] [--no-start] [--force-start] [--json]
  {command} self-update (alias of `update`)
  {command} start [--json]      Install and start the persistent gateway service
  {command} dev app add <project> --url <origin>
  {command} dev app list
  {command} dev app remove <id>
                                Use selected local Gateway/workspace; --gateway/--workspace override
  {command} status [--json]     Show gateway service status
  {command} device create [--json]  Create a pending device session and one-time activation code
  {command} task-invariants [--json] [--stale-turn-after-seconds <seconds>]
                                Scan task/subagent runtime invariants in a PostgreSQL gateway DB
  {command} secrets status [--json]  Show keystore status without secret values
  {command} secrets garbage-collection [--dry-run] [--json]  Clean orphan MCP secret values
  {command} stop                Stop and uninstall the persistent gateway service
  {command} gateway-service [--environment production]
                                Run Gateway in the foreground; optionally use production configuration in a debug build
  {command} version [--json]    Show {command} version
  {command} help                Show this help"
    )
}

fn binary_display_name() -> String {
    env::args_os()
        .next()
        .and_then(|arg| {
            let path = std::path::PathBuf::from(arg);
            path.file_stem()
                .or_else(|| path.file_name())
                .map(|value| value.to_string_lossy().into_owned())
        })
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "pioneer".to_owned())
}

#[cfg(test)]
mod install_report_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn args<'a>(values: &'a [&'a str]) -> impl Iterator<Item = String> + 'a {
        values.iter().map(|value| (*value).to_owned())
    }

    #[test]
    fn json_commands_reserve_stdout_for_the_machine_protocol() {
        assert!(requests_json_output(
            [OsString::from("start"), OsString::from("--json")].into_iter()
        ));
        assert!(requests_json_output(
            [OsString::from("install"), OsString::from("--json")].into_iter()
        ));
        assert!(!requests_json_output([OsString::from("start")].into_iter()));
    }

    #[test]
    fn unknown_command_is_usage_error() {
        for command in ["/load", "/install", "-install"] {
            let error = run_with_args(args(&[command])).expect_err("unknown command should fail");

            assert!(is_usage_error(&error), "{command} should be a usage error");
            assert!(format!("{error:#}").contains(format!("unknown command: {command}").as_str()));
        }
    }

    #[test]
    fn unexpected_argument_is_usage_error() {
        let error = parse_optional_json_flag(args(&["--verbose"]))
            .expect_err("unexpected flag should fail");

        assert!(is_usage_error(&error));
        assert!(format!("{error:#}").contains("expected `--json`"));
    }

    #[test]
    fn foreground_environment_requires_an_explicit_valid_selection() {
        assert_eq!(parse_gateway_service_environment(args(&[])).unwrap(), None);
        assert_eq!(
            parse_gateway_service_environment(args(&["--environment", "production"])).unwrap(),
            Some(pioneer_config::RuntimeEnvironment::Production)
        );
        for values in [
            vec!["--environment"],
            vec!["--environment", "prod"],
            vec!["--unknown"],
            vec!["--environment", "production", "extra"],
            vec!["--environment", "production", "--environment", "production"],
        ] {
            let error = parse_gateway_service_environment(args(&values)).unwrap_err();
            assert!(is_usage_error(&error), "{values:?}");
        }
        // These must reject the flag before service or installer side effects.
        for command in ["start", "stop", "install", "update"] {
            let error = run_with_args(args(&[command, "--environment", "production"]))
                .expect_err("only the foreground command may select an environment");
            assert!(is_usage_error(&error), "{command}");
        }
    }

    #[test]
    fn invalid_install_option_is_usage_error() {
        let error = parse_install_options(
            installer::InstallCommand::Install,
            args(&["--channel", "nightly"]),
        )
        .expect_err("invalid channel should fail");

        assert!(is_usage_error(&error));
        assert!(format!("{error:#}").contains("invalid value for --channel"));
    }

    #[test]
    fn subcommand_parse_failures_are_usage_errors() {
        let error = run_with_args(args(&["secrets", "unknown"]))
            .expect_err("unknown secrets command should fail");
        assert!(is_usage_error(&error));

        let error = run_with_args(args(&["task-invariants", "--unexpected"]))
            .expect_err("unknown task-invariants option should fail");
        assert!(is_usage_error(&error));
    }
}

#[cfg(all(test, feature = "os"))]
mod os_contract {
    #[test]
    fn rejects_user_installation_and_service_mutation_before_parsing() {
        for name in ["install", "update", "self-update", "start", "stop"] {
            let err = super::run_with_args([name.to_owned()].into_iter()).unwrap_err();
            assert!(err.to_string().contains("Pioneer OS owns"));
        }
        assert!(super::help_text().contains("gateway-service"));
        assert!(!super::help_text().contains("self-update"));
        assert_eq!(
            pioneer_config::RuntimeEnvironment::current(),
            pioneer_config::RuntimeEnvironment::Production
        );
    }
}
