//! PioneerOS supplies the runtime. The SDK owns only mutable sandbox state.
use anyhow::{Context, Result, ensure};
use microsandbox::{LocalContext, setup};
use std::{fs, os::unix::fs::MetadataExt, path::Path};

const ROOT: &str = "/usr/libexec/pioneer/msb";

fn trusted_file(path: &Path, executable: bool) -> Result<()> {
    let meta = fs::symlink_metadata(path)
        .with_context(|| format!("missing Microsandbox file {}", path.display()))?;
    let required = if executable { 0o005 } else { 0o004 };
    ensure!(
        meta.is_file()
            && meta.len() > 0
            && meta.uid() == 0
            && meta.mode() & 0o022 == 0
            && meta.mode() & required == required,
        "invalid Microsandbox file or permissions at {}",
        path.display()
    );
    Ok(())
}

pub(super) fn backend(home: &Path) -> Result<LocalContext> {
    let root = Path::new(ROOT);
    for path in root.ancestors() {
        let meta = fs::symlink_metadata(path)?;
        ensure!(
            meta.is_dir() && meta.uid() == 0 && meta.mode() & 0o022 == 0,
            "untrusted Microsandbox directory {}",
            path.display()
        );
    }
    let config = root.join("gateway.json");
    trusted_file(&config, false)?;
    let backend = LocalContext::builder()
        .home(home)
        .config_path(config)
        .build()?;
    let paths = &backend.config().paths;
    ensure!(
        paths.sandboxes.is_none()
            && paths.snapshots.is_none()
            && paths.volumes.is_none()
            && paths.logs.is_none()
            && paths.cache.is_none()
            && paths.secrets.is_none(),
        "apps.runtime_home_redirected"
    );
    validate(&backend)?;
    Ok(backend)
}

fn check_paths(backend: &LocalContext, root: &Path) -> Result<()> {
    // Environment and managed overrides can take precedence over gateway.json.
    // Require all three explicit paths, including the guest agent, before
    // letting the SDK look up its pair in a potentially populated home.
    let paths = &backend.config().paths;
    for (path, name) in [
        (&paths.msb, "msb"),
        (&paths.libkrunfw, "libkrunfw.so"),
        (&paths.agentd, "agentd"),
    ] {
        ensure!(
            path.as_deref() == Some(root.join(name).as_path()),
            "unexpected Pioneer OS Microsandbox path for {name}"
        );
    }
    Ok(())
}

fn check_version(version: Option<setup::Version>) -> Result<()> {
    let version = version.context("missing embedded Microsandbox version")?;
    let expected = setup::InstallOptions::default().version;
    ensure!(
        version.to_string() == expected,
        "Pioneer OS provides Microsandbox {version}, Gateway requires {expected}"
    );
    Ok(())
}

pub(super) fn validate(backend: &LocalContext) -> Result<()> {
    let root = Path::new(ROOT);
    check_paths(backend, root)?;
    let runtime = setup::resolve_runtime(backend.config())?;
    trusted_file(&runtime.msb_path, true)?;
    trusted_file(&runtime.libkrunfw_path, false)?;
    trusted_file(&root.join("agentd"), true)?;
    check_version(setup::resolve_runtime_version(runtime.msb_path)?)
}

pub(super) fn prepare_state(backend: &LocalContext) -> Result<()> {
    // A fresh OS installation never runs the SDK installer. Create the
    // parents needed for the first sandbox without populating bin/ or lib/.
    let config = backend.config();
    let home = config.home();
    for directory in [
        home.parent()
            .context("missing Apps runtime root")?
            .to_owned(),
        home,
        config.run_dir(),
        config.sandboxes_dir(),
        config.snapshots_dir(),
        config.run_dir().join("agent"),
        config.run_dir().join("sandboxes"),
    ] {
        match fs::create_dir(&directory) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                ensure!(
                    fs::symlink_metadata(&directory)?.is_dir(),
                    "apps.runtime_home_redirected"
                );
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

#[cfg(test)]
mod os_contract {
    use super::*;

    #[test]
    fn requires_the_sdk_release_even_if_another_runtime_is_installed() -> Result<()> {
        let pinned = setup::Version::parse(&setup::InstallOptions::default().version)?;
        check_version(Some(pinned.clone()))?;
        let mut different = pinned;
        different.patch += 1;
        assert!(check_version(Some(different)).is_err());
        assert!(check_version(None).is_err());
        Ok(())
    }

    #[test]
    fn resolves_the_image_pair_and_keeps_state_private() -> Result<()> {
        let temp = tempfile::tempdir_in("/tmp")?;
        let root = temp.path().join("runtime");
        let home = temp.path().join("state");
        fs::create_dir(&root)?;
        for file in ["msb", "libkrunfw.so", "agentd"] {
            fs::write(root.join(file), b"fixture")?;
        }
        let config = root.join("gateway.json");
        let mut settings = serde_json::json!({"paths": {
            "msb": root.join("msb"),
            "libkrunfw": root.join("libkrunfw.so"),
            "agentd": root.join("agentd"),
        }});
        let load = |value: &serde_json::Value| -> Result<LocalContext> {
            fs::write(&config, serde_json::to_vec(value)?)?;
            Ok(LocalContext::builder()
                .home(&home)
                .config_path(&config)
                .build()?)
        };
        let backend = load(&settings)?;
        check_paths(&backend, &root)?;
        let pair = setup::resolve_runtime(backend.config())?;
        assert_eq!(pair.msb_path, root.join("msb"));
        assert_eq!(pair.libkrunfw_path, root.join("libkrunfw.so"));
        prepare_state(&backend)?;
        // A restart reuses the same private state.
        prepare_state(&backend)?;
        assert!(home.join("sandboxes").is_dir());
        assert!(!home.join("bin").exists());
        assert!(!home.join("lib").exists());
        for name in ["msb", "libkrunfw", "agentd"] {
            let original = settings["paths"][name].take();
            assert!(check_paths(&load(&settings)?, &root).is_err());
            settings["paths"][name] = serde_json::json!(home.join(name));
            assert!(check_paths(&load(&settings)?, &root).is_err());
            settings["paths"][name] = original;
        }
        Ok(())
    }

    #[tokio::test]
    async fn refuses_private_runtime_without_installing_a_replacement() -> Result<()> {
        let temp = tempfile::tempdir_in("/tmp")?;
        let home = temp.path();
        let backend = LocalContext::builder()
            .home(home)
            .config_path(home.join("unused.json"))
            .build()?;
        fs::write(
            home.join(".pioneer-runtime-version"),
            setup::InstallOptions::default().version,
        )?;
        assert!(!super::super::ready(&backend));
        let cancel = tokio_util::sync::CancellationToken::new();
        let error = super::super::prepare(&backend, &cancel).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("unexpected Pioneer OS Microsandbox path")
        );
        assert!(!home.join("bin").exists());
        assert!(!home.join("lib").exists());
        Ok(())
    }
}
