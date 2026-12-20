//! Locate packaged services relative to the installed Gateway, independent of its data home.

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};

pub fn companion_dir(gateway: &Path) -> Result<PathBuf> {
    // Desktop and the standalone installer place the macOS CU app inside the payload.
    if cfg!(target_os = "macos") && gateway.ends_with("Pioneer Gateway.app/Contents/MacOS/pioneer")
    {
        return Ok(gateway
            .ancestors()
            .nth(4)
            .context("invalid Gateway bundle path")?
            .to_owned());
    }
    let parent = gateway
        .parent()
        .context("Gateway executable has no directory")?;
    let runtime = parent.join("runtime");
    Ok(if runtime.exists() {
        runtime
    } else {
        parent.join("cua")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_layout_takes_precedence_over_legacy() {
        let home = tempfile::tempdir().unwrap();
        let executable = home.path().join("pioneer");
        std::fs::create_dir(home.path().join("cua")).unwrap();
        assert_eq!(companion_dir(&executable).unwrap(), home.path().join("cua"));
        std::fs::create_dir(home.path().join("runtime")).unwrap();
        assert_eq!(
            companion_dir(&executable).unwrap(),
            home.path().join("runtime")
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn bundled_gateway_uses_siblings_of_the_app() {
        let gateway = Path::new("/install/runtime/Pioneer Gateway.app/Contents/MacOS/pioneer");
        assert_eq!(
            companion_dir(gateway).unwrap(),
            Path::new("/install/runtime")
        );
    }
}
