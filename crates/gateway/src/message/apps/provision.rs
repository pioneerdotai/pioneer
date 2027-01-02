//! SDK configuration for this Gateway's private local Microsandbox backend.
use anyhow::{Context, Result, bail};
use microsandbox::{Context as _, LocalContext, MicrosandboxError};
use std::{path::Path, sync::Arc};

use super::architecture;

#[cfg(feature = "os")]
mod os;

pub(super) fn backend(root: &Path) -> Result<Arc<LocalContext>> {
    architecture()?;
    let home = root.join("msb");
    // Unix-domain sockets have a pathname budget. The SDK uses named pipes on
    // Windows, so applying this limit there rejects ordinary AppData paths.
    #[cfg(unix)]
    anyhow::ensure!(
        home.as_os_str().as_encoded_bytes().len() + 52 < 104,
        "apps.runtime_home_too_long"
    );
    #[cfg(feature = "os")]
    let backend = os::backend(&home)?;
    #[cfg(not(feature = "os"))]
    let backend = LocalContext::builder()
        .home(&home)
        .config_path(home.join("gateway.json"))
        .build()?;
    anyhow::ensure!(
        backend.config().home() == home,
        "apps.runtime_home_redirected"
    );
    for directory in [
        backend.sandboxes_dir(),
        backend.volumes_dir(),
        backend.snapshots_dir(),
        backend.cache_dir(),
        backend.logs_dir(),
        backend.secrets_dir(),
    ] {
        anyhow::ensure!(directory.starts_with(&home), "apps.runtime_home_redirected");
    }
    // Refuse ambient runtime overrides instead of using a user's engine or
    // mutating process-global SDK configuration shared with other consumers.
    #[cfg(not(feature = "os"))]
    for path in [
        &backend.config().paths.msb,
        &backend.config().paths.libkrunfw,
        &backend.config().paths.agentd,
    ]
    .into_iter()
    .flatten()
    {
        anyhow::ensure!(path.starts_with(&home), "apps.runtime_path_redirected");
    }
    #[cfg(feature = "os")]
    os::prepare_state(&backend)?;
    Ok(Arc::new(backend))
}

#[cfg(feature = "os")]
pub(super) fn ready(backend: &LocalContext) -> bool {
    os::validate(backend).is_ok()
}

#[cfg(feature = "os")]
pub(super) async fn prepare(
    backend: &LocalContext,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<()> {
    if cancel.is_cancelled() {
        bail!("apps.cancelled");
    }
    os::validate(backend)
}

#[cfg(not(feature = "os"))]
const RUNTIME_MARKER: &str = ".pioneer-runtime-version";

#[cfg(not(feature = "os"))]
pub(super) fn ready(backend: &LocalContext) -> bool {
    // SDK ensure_runtime accepts any complete pair, including an older release.
    microsandbox::setup::is_runtime_installed(backend.config())
        && std::fs::read_to_string(backend.config().home().join(RUNTIME_MARKER))
            .is_ok_and(|version| version == microsandbox::setup::InstallOptions::default().version)
}

#[cfg(not(feature = "os"))]
pub(super) async fn prepare(
    backend: &LocalContext,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<()> {
    if ready(backend) {
        return Ok(());
    }
    // Follow the prebuilt release pinned by the SDK. Publish the marker only
    // after the SDK has installed and verified both runtime components.
    let options = microsandbox::setup::InstallOptions {
        force: true,
        ..Default::default()
    };
    let version = options.version.clone();
    let install = microsandbox::setup::install_runtime(backend.config(), options);
    tokio::select! {
        biased;
        _ = cancel.cancelled() => bail!("apps.cancelled"),
        result = tokio::time::timeout(std::time::Duration::from_secs(180), install) => match result {
            Ok(result) => {
                result?;
                tokio::fs::write(backend.config().home().join(RUNTIME_MARKER), version).await?;
                Ok(())
            },
            Err(_) => Err(MicrosandboxError::Io(std::io::Error::from(std::io::ErrorKind::TimedOut)).into()),
        }
    }
}
pub(super) fn retryable(error: &anyhow::Error) -> bool {
    match error.downcast_ref::<MicrosandboxError>() {
        Some(MicrosandboxError::BootStart { err, .. }) => {
            err.reason.is_none()
                && cfg!(unix)
                && err.errno.is_some_and(|errno| {
                    use std::io::ErrorKind;
                    matches!(
                        std::io::Error::from_raw_os_error(errno).kind(),
                        ErrorKind::AddrInUse | ErrorKind::WouldBlock | ErrorKind::TimedOut
                    )
                })
        }
        Some(MicrosandboxError::Http(error)) => retryable_http(error),
        Some(MicrosandboxError::Io(error)) => retryable_io(error),
        Some(MicrosandboxError::Image(error)) => {
            use microsandbox_image::ImageError;
            use oci_client::errors::OciDistributionError;
            match error {
                ImageError::NotCached { .. } => true,
                ImageError::Registry(OciDistributionError::ServerError { code, .. }) => {
                    matches!(*code, 429 | 500..=599)
                }
                ImageError::Registry(OciDistributionError::RequestError(error)) => {
                    retryable_http(error)
                }
                ImageError::Registry(OciDistributionError::IoError(error))
                | ImageError::Io(error)
                | ImageError::Cache { source: error, .. } => retryable_io(error),
                ImageError::Materialize {
                    source: Some(error),
                    ..
                } => error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(retryable_io),
                _ => false,
            }
        }
        _ => false,
    }
}

fn retryable_http(error: &reqwest::Error) -> bool {
    error.is_timeout()
        || error.is_connect()
        || error.is_body()
        || error
            .status()
            .is_some_and(|status| status.is_server_error() || status.as_u16() == 429)
}

fn retryable_io(error: &std::io::Error) -> bool {
    use std::io::ErrorKind;
    matches!(
        error.kind(),
        ErrorKind::TimedOut
            | ErrorKind::ConnectionRefused
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::WouldBlock
            | ErrorKind::Interrupted
    )
}

// SDK 0.8.5 flattens the I/O source for these local OCI cache writes.
const OCI_WRITE_ERROR_PREFIXES: &[&str] = &[
    "tar ingestion failed: I/O error: ",
    "EROFS write failed: I/O error: ",
    "fsmeta write failed: I/O error: ",
    "VMDK write failed: ",
];

fn disk_io_code(error: &std::io::Error) -> Option<&'static str> {
    match error.kind() {
        std::io::ErrorKind::StorageFull => Some("apps.disk_capacity"),
        #[cfg(feature = "os")]
        std::io::ErrorKind::QuotaExceeded => Some("apps.disk_quota"),
        _ => None,
    }
}

fn flattened_disk_code(cause: &str) -> Option<&'static str> {
    #[cfg(feature = "os")]
    if cause == std::io::Error::from_raw_os_error(libc::EDQUOT).to_string() {
        return Some("apps.disk_quota");
    }
    #[cfg(unix)]
    const DISK_FULL: &[i32] = &[libc::ENOSPC];
    #[cfg(windows)]
    const DISK_FULL: &[i32] = &[39, 112]; // ERROR_HANDLE_DISK_FULL, ERROR_DISK_FULL
    #[cfg(not(any(unix, windows)))]
    const DISK_FULL: &[i32] = &[];

    DISK_FULL
        .iter()
        .any(|&code| cause == std::io::Error::from_raw_os_error(code).to_string())
        .then_some("apps.disk_capacity")
}

fn sdk_sqlite_full(error: &sea_orm::DbErr) -> bool {
    use sea_orm::{DbErr, RuntimeErr, SqlxSqliteError};

    // The local SDK wraps SQLite writes and COMMIT in SeaORM's RuntimeErr.
    const SQLITE_FULL: &str = "13";
    let (DbErr::Conn(runtime) | DbErr::Exec(runtime) | DbErr::Query(runtime)) = error else {
        return false;
    };
    let RuntimeErr::SqlxError(sqlx) = runtime else {
        return false;
    };
    sqlx.as_database_error().is_some_and(|db| {
        db.try_downcast_ref::<SqlxSqliteError>().is_some()
            && db.code().as_deref() == Some(SQLITE_FULL)
    })
}

pub(super) fn disk_error(error: &anyhow::Error) -> Option<&'static str> {
    use std::io::Error;
    if let Some(code) = super::storage::AppStorage::disk_error(error) {
        return Some(code);
    }
    match error.downcast_ref::<MicrosandboxError>() {
        Some(MicrosandboxError::Database(error)) => {
            sdk_sqlite_full(error).then_some("apps.disk_capacity")
        }
        Some(MicrosandboxError::BootStart { err, .. }) if err.reason.is_none() => err
            .errno
            .and_then(|errno| disk_io_code(&Error::from_raw_os_error(errno))),
        // SDK 0.8.5 flattens the ext4 formatter I/O source at this boundary.
        Some(MicrosandboxError::Custom(message)) => message
            .strip_prefix("failed to create upper.ext4: ext4 I/O error: ")
            .and_then(flattened_disk_code),
        // The image I/O wrapper is transparent and can omit the io::Error
        // itself from the source chain.
        Some(MicrosandboxError::Image(microsandbox_image::ImageError::Io(error))) => {
            disk_io_code(error)
        }
        Some(MicrosandboxError::Image(microsandbox_image::ImageError::Materialize {
            message,
            source: None,
            ..
        })) => OCI_WRITE_ERROR_PREFIXES
            .iter()
            .find_map(|prefix| message.strip_prefix(*prefix).and_then(flattened_disk_code)),
        _ => None,
    }
}

pub(super) fn failure_detail(error: &anyhow::Error) -> &'static str {
    if let Some(code) = disk_error(error) {
        return code;
    }
    match error.to_string().as_str() {
        "apps.cancelled" => return "apps.cancelled",
        "apps.startup_timeout" => return "apps.startup_timeout",
        "apps.gateway_endpoint_unavailable" => return "apps.gateway_endpoint_unavailable",
        _ => {}
    }
    match error.downcast_ref::<MicrosandboxError>() {
        Some(MicrosandboxError::BootStart { err, .. }) => {
            if err.reason.is_some() {
                "sandbox_guest_initialization"
            } else {
                "sandbox_boot"
            }
        }
        Some(MicrosandboxError::Image(microsandbox_image::ImageError::Cache { .. })) => {
            "image_cache"
        }
        Some(MicrosandboxError::Image(microsandbox_image::ImageError::Registry(_))) => {
            "image_registry"
        }
        Some(MicrosandboxError::Image(_) | MicrosandboxError::ImageNotFound(_)) => "image",
        Some(
            MicrosandboxError::RuntimeNotInstalled(_) | MicrosandboxError::RuntimeIncomplete(_),
        ) => "runtime_installation",
        Some(MicrosandboxError::Io(_)) => "sdk_io",
        Some(MicrosandboxError::Http(_)) => "sdk_http",
        Some(MicrosandboxError::InvalidConfig(_)) => "invalid_config",
        Some(MicrosandboxError::ControlClient(_) | MicrosandboxError::AgentClient(_)) => {
            "runtime_control"
        }
        Some(MicrosandboxError::Database(_)) => "sdk_catalog",
        _ if error.is::<std::io::Error>() => "host_io",
        _ if error.is::<tokio::task::JoinError>() => "sdk_task",
        _ => "startup_error",
    }
}
pub(in crate::message) fn image(environment: pioneer_apps::runtime::Environment) -> Result<String> {
    let value: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../packaging/app-runtimes/runtime-catalog.candidate.json"
    ))?;
    value["runtimes"][environment.name()]["image"]
        .as_str()
        .filter(|v| v.starts_with("ghcr.io/pioneerdotai/runtime-") && v.contains("@sha256:"))
        .map(str::to_owned)
        .context("apps.invalid_runtime_catalog")
}
pub(super) fn owned_name(name: &str) -> bool {
    name.strip_prefix("pioneer-app-")
        .or_else(|| name.strip_prefix("pioneer-workflow-"))
        .is_some_and(|suffix| {
            suffix.len() == 64
                && suffix
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}
pub(super) const CLEANUP_BUDGET: std::time::Duration = std::time::Duration::from_secs(20);
pub(super) const CLEANUP_RETRY: std::time::Duration = std::time::Duration::from_secs(10);

// The SDK timeout only bounds stopped-state observation. Keep one Gateway
// deadline around lookup, transition-lock acquisition, termination and removal.
pub(super) async fn cleanup_before<T>(
    deadline: tokio::time::Instant,
    operation: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    anyhow::ensure!(
        tokio::time::Instant::now() < deadline,
        "apps.runtime_cleanup_not_confirmed"
    );
    tokio::time::timeout_at(deadline, operation)
        .await
        .context("apps.runtime_cleanup_not_confirmed")?
}

pub(super) async fn remove(
    backend: Arc<LocalContext>,
    name: &str,
    deadline: tokio::time::Instant,
) -> Result<()> {
    anyhow::ensure!(owned_name(name), "apps.runtime_identity_mismatch");
    cleanup_before(deadline, async {
        // Queue behind a cancelled SDK insert/commit on the SDK's single
        // SQLite writer. A reader alone could report no sandbox before that
        // writer finishes. This barrier does not acquire the transition lock.
        backend
            .db()
            .await?
            .write()
            .transaction(|transaction| async move { Ok::<_, MicrosandboxError>((transaction, ())) })
            .await?;
        let handle = match backend.sandboxes().get(name).await {
            Ok(handle) => handle,
            Err(MicrosandboxError::SandboxNotFound(_)) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        handle
            .destroy_with(microsandbox::sandbox::DestroyOptions {
                force: true,
                timeout: CLEANUP_BUDGET,
            })
            .await?;
        Ok(())
    })
    .await
}

pub(super) async fn recover(
    backend: Arc<LocalContext>,
    shutdown: &tokio_util::sync::CancellationToken,
) -> Result<()> {
    let mut cursor = None;
    let mut survivors = Vec::new();
    loop {
        anyhow::ensure!(!shutdown.is_cancelled(), "apps.cancelled");
        let page = cleanup_before(tokio::time::Instant::now() + CLEANUP_BUDGET, async {
            Ok(backend
                .sandboxes()
                .list_with(|query| {
                    let query = query.limit(64);
                    match cursor.as_ref() {
                        Some(cursor) => query.cursor(cursor),
                        None => query,
                    }
                })
                .await?)
        })
        .await?;
        cursor = page.next_cursor;
        survivors.extend(
            page.sandboxes
                .into_iter()
                .filter(|handle| owned_name(handle.name())),
        );
        if cursor.is_none() {
            break;
        }
    }
    if survivors.is_empty() {
        return Ok(());
    }

    prepare(&backend, shutdown).await?;
    for handle in survivors {
        anyhow::ensure!(!shutdown.is_cancelled(), "apps.cancelled");
        // An in-progress destroy must settle even when shutdown is requested.
        cleanup_before(tokio::time::Instant::now() + CLEANUP_BUDGET, async {
            handle
                .destroy_with(microsandbox::sandbox::DestroyOptions {
                    force: true,
                    timeout: CLEANUP_BUDGET,
                })
                .await?;
            Ok(())
        })
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod sdk_boundary_tests {
    use super::*;
    #[cfg(feature = "os")]
    #[test]
    fn os_contract_sdk_reports_quota_only_for_known_io_sources() {
        let error = std::io::Error::from_raw_os_error(libc::EDQUOT);
        let custom = |message| anyhow::Error::new(MicrosandboxError::Custom(message));
        assert_eq!(disk_error(&custom(error.to_string())), None);
        assert_eq!(
            disk_error(&custom(format!(
                "failed to create upper.ext4: ext4 I/O error: {error}"
            ))),
            Some("apps.disk_quota")
        );
    }

    #[test]
    #[cfg(any(unix, windows))]
    fn disk_error_recognizes_only_local_storage_full_at_the_oci_boundary() {
        #[cfg(unix)]
        let enospc = libc::ENOSPC;
        #[cfg(windows)]
        let enospc = 112;
        let full = std::io::Error::from_raw_os_error(enospc);
        let local_io = anyhow::Error::new(MicrosandboxError::Image(
            microsandbox_image::ImageError::Io(std::io::Error::from_raw_os_error(enospc)),
        ));
        assert_eq!(disk_error(&local_io), Some("apps.disk_capacity"));
        let denied = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
        let materialize = |message| {
            anyhow::Error::new(MicrosandboxError::Image(
                microsandbox_image::ImageError::Materialize {
                    digest: "sha256:layer".into(),
                    message,
                    source: None,
                },
            ))
        };
        for prefix in [
            "tar ingestion failed: I/O error: ",
            "EROFS write failed: I/O error: ",
            "fsmeta write failed: I/O error: ",
            "VMDK write failed: ",
        ] {
            assert_eq!(
                disk_error(&materialize(format!("{prefix}{full}"))),
                Some("apps.disk_capacity")
            );
            assert_eq!(disk_error(&materialize(format!("{prefix}{denied}"))), None);
        }
        assert_eq!(
            disk_error(&materialize(format!(
                "EROFS write failed: invalid data: {full}"
            ))),
            None
        );
        assert_eq!(
            disk_error(&materialize(format!("layer download failed: {full}"))),
            None
        );
    }

    #[tokio::test]
    async fn disk_error_recognizes_sqlite_full_from_the_local_sdk() {
        use sea_orm::{ConnectOptions, ConnectionTrait, Database};

        let mut options = ConnectOptions::new("sqlite::memory:");
        options.max_connections(1);
        let db = Database::connect(options).await.unwrap();
        db.execute_unprepared("CREATE TABLE startup (value BLOB)")
            .await
            .unwrap();
        db.execute_unprepared("PRAGMA max_page_count = 4")
            .await
            .unwrap();
        let full = db
            .execute_unprepared("INSERT INTO startup VALUES (zeroblob(1048576))")
            .await
            .unwrap_err();
        let full = anyhow::Error::new(MicrosandboxError::Database(full)).context("SDK create");
        assert_eq!(disk_error(&full), Some("apps.disk_capacity"));

        db.execute_unprepared("PRAGMA query_only = ON")
            .await
            .unwrap();
        let readonly = db
            .execute_unprepared("INSERT INTO startup VALUES (NULL)")
            .await
            .unwrap_err();
        assert_eq!(
            disk_error(&MicrosandboxError::Database(readonly).into()),
            None
        );
    }

    #[test]
    fn recovery_only_accepts_gateway_execution_names() {
        assert!(owned_name(&format!("pioneer-workflow-{}", "b".repeat(64))));
        assert!(owned_name(&format!("pioneer-app-{}", "a".repeat(64))));
        for name in [
            "pioneer-app-test".to_owned(),
            "pioneer-workflow-test".to_owned(),
            format!("other-{}", "a".repeat(64)),
            format!("pioneer-app-{}", "A".repeat(64)),
            format!("pioneer-app-{}", "a".repeat(63)),
        ] {
            assert!(!owned_name(&name));
        }
    }
    #[test]
    #[cfg(unix)]
    fn private_sdk_home_rejects_socket_paths_before_opening_the_backend() {
        let root = std::path::PathBuf::from(format!("/{}", "x".repeat(128)));
        let error = backend(&root)
            .err()
            .expect("long SDK home must be rejected");
        if architecture().is_ok() {
            assert_eq!(error.to_string(), "apps.runtime_home_too_long");
        } else {
            assert_eq!(error.to_string(), "apps.unsupported_host_platform");
        }
    }
}

#[cfg(all(test, windows))]
mod windows_sdk_boundary_tests {
    use super::*;

    #[test]
    fn windows_apps_accept_a_private_home_longer_than_a_unix_socket_path() {
        #[cfg(target_arch = "x86_64")]
        assert_eq!(architecture().unwrap(), "linux/amd64");
        #[cfg(target_arch = "aarch64")]
        assert_eq!(architecture().unwrap(), "linux/arm64");
        let directory = tempfile::tempdir().unwrap();
        let home = directory.path().join("windows-app-data-path-".repeat(6));
        // Only resolves lazy SDK configuration: no installation, VM, SDK
        // database, or host hypervisor access is needed by this regression.
        assert!(
            backend(&home).is_ok(),
            "Windows named pipes have no Unix socket pathname budget"
        );
    }
}
