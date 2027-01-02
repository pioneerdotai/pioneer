//! Fixed loopback services are provisioned by Pioneer OS. No ambient URLs,
//! provider environment, per-user settings or writable workspace files select them.
mod doctor;
pub(crate) mod storage;
use anyhow::{Context, Result, ensure};
pub(crate) use doctor::Startup;
use std::{fs, path::Path};
use zeroize::Zeroizing;

const POSTGRES_PORT: u16 = 5432;
const KIVI_PORT: u16 = 6379;

fn credential(name: &str) -> Result<Zeroizing<String>> {
    use std::os::unix::fs::MetadataExt;
    let path = Path::new("/etc/pioneer/credentials").join(name);
    let meta = fs::symlink_metadata(&path)
        .with_context(|| format!("missing Pioneer OS credential: {name}"))?;
    ensure!(
        meta.is_file() && meta.uid() == 0 && meta.mode() & 0o027 == 0 && meta.len() <= 128,
        "invalid Pioneer OS credential permissions: {name}"
    );
    let raw = Zeroizing::new(fs::read_to_string(path)?);
    let value = raw.trim_end_matches(['\r', '\n']);
    ensure!(
        value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid Pioneer OS credential format: {name}"
    );
    Ok(Zeroizing::new(value.to_owned()))
}

pub(crate) fn postgres(
    capacity: u32,
) -> Result<(sea_orm::ConnectOptions, sea_orm::ConnectOptions)> {
    Ok(pioneer_postgres::system_connection_options(
        POSTGRES_PORT,
        credential("postgres")?.as_str(),
        credential("postgres-reader")?.as_str(),
        capacity,
    ))
}

pub(crate) fn resources(
    home: &Path,
    pool_size: u32,
    maintenance: bool,
) -> Result<pioneer_app_resources::Manager> {
    let pg = pioneer_postgres::apps::AppDatabases::dedicated_system_cluster(
        POSTGRES_PORT,
        credential("postgres")?.as_str().to_owned(),
        pool_size,
        maintenance,
    );
    Ok(pioneer_app_resources::Manager::system(
        home.join("app-services"),
        pg,
        KIVI_PORT,
        credential("kividb")?,
    ))
}

pub(crate) fn livekit(
    settings: &pioneer_config::GatewayConfig,
    signal: Option<url::Url>,
) -> Result<pioneer_calls::livekit::LiveKit> {
    let calls = &settings.calls;
    ensure!(
        calls.livekit_executable.is_none(),
        "Pioneer OS manages LiveKit"
    );
    ensure!(
        matches!(calls.livekit_http_port, 0 | 7880) && calls.livekit_udp_port == 7882,
        "Pioneer OS reserves LiveKit ports 7880 and 7882"
    );
    pioneer_calls::livekit::LiveKit::system(
        7880,
        calls.livekit_udp_port,
        signal,
        credential("livekit")?.as_str(),
    )
}

pub(crate) fn prepare(home: &Path) -> Result<Startup> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    // SAFETY: geteuid has no arguments or preconditions.
    let uid = unsafe { libc::geteuid() };
    ensure!(
        uid != 0 && fs::metadata(home)?.uid() == uid,
        "run Gateway as the Pioneer OS service account"
    );
    fs::create_dir_all(home.join("cli-runtime"))?;
    fs::create_dir_all(home.join("postgres"))?;
    ensure!(
        fs::metadata("/dev/kvm")?.file_type().is_char_device(),
        "Pioneer OS requires KVM"
    );
    fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/kvm")
        .context("Pioneer OS requires access to KVM")?;
    let mut checks = Startup::default();
    let sandbox = check_native_sandbox(home, &mut checks);
    checks.publish();
    sandbox.context("check mandatory native sandbox")?;
    pioneer_process::initialize().context("initialize delegated PioneerOS process groups")?;
    Ok(checks)
}

fn check_native_sandbox(home: &Path, checks: &mut Startup) -> Result<()> {
    // Open a fresh file as the same uid on both sides of the Landlock boundary.
    // A successful apply alone would not catch an overly broad allow rule.
    let private = tempfile::NamedTempFile::new_in(home)?;
    let path = private.path();
    let allowed = Path::new("/var/lib/pioneer-workdir");
    pioneer_os_policy::spawn(|| -> Result<()> {
        use std::io::{ErrorKind, Write};
        let write_probe = |directory: &Path| -> std::io::Result<()> {
            let mut probe = tempfile::NamedTempFile::new_in(directory)?;
            probe.write_all(b"pioneer")?;
            probe.as_file().sync_data()
        };
        // An exhausted shared quota must not prevent Gateway from restarting
        // to free space. XFS can report either EDQUOT or ENOSPC.
        if let Err(error) = write_probe(allowed) {
            if !storage::quota_failure(error.kind(), storage::workspace_stats) {
                return Err(error.into());
            }
            write_probe(Path::new("/tmp"))?;
            checks.nono_workspace = Some(doctor::Workspace::QuotaExceeded);
        } else {
            checks.nono_workspace = Some(doctor::Workspace::Writable);
        }
        checks.nono_private = Some(false);
        for access in [
            fs::File::open(path),
            fs::OpenOptions::new().write(true).open(path),
        ] {
            ensure!(
                matches!(access, Err(error) if error.kind() == ErrorKind::PermissionDenied),
                "native sandbox must deny access to private Gateway state"
            );
        }
        Ok(())
    })?;
    private.reopen()?;
    checks.nono_private = Some(true);
    Ok(())
}
