//! Local startup results for pioneer-os-doctor. No public health endpoint
//! needs to expose the installed version or the service's sandbox policy.
use serde::Serialize;
use std::{net::SocketAddr, path::Path};

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Workspace {
    Writable,
    QuotaExceeded,
}

#[derive(Default, Serialize)]
pub(crate) struct Startup {
    pub(super) nono_workspace: Option<Workspace>,
    pub(super) nono_private: Option<bool>,
    pub(crate) microsandbox_sdk: Option<bool>,
    pub(crate) listen: Option<SocketAddr>,
}

impl Startup {
    pub(crate) fn publish(&self) {
        let Ok(invocation) = std::env::var("INVOCATION_ID") else {
            return;
        };
        // Losing diagnostics must never prevent a healthy Gateway from starting.
        if let Err(error) = self.write(Path::new("/run/pioneer-gateway"), &invocation) {
            tracing::warn!(%error, "could not publish PioneerOS startup checks");
        }
    }

    fn write(&self, dir: &Path, invocation: &str) -> anyhow::Result<()> {
        let file = tempfile::NamedTempFile::new_in(dir)?;
        serde_json::to_writer(
            file.as_file(),
            &serde_json::json!({
                "invocation": invocation,
                "version": env!("CARGO_PKG_VERSION"),
                "checks": self,
            }),
        )?;
        file.persist(dir.join("doctor.json"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn os_contract_doctor_replaces_results_on_restart() {
        let dir = tempfile::tempdir().unwrap();
        let mut checks = Startup {
            nono_workspace: Some(Workspace::QuotaExceeded),
            nono_private: Some(true),
            ..Default::default()
        };
        let read = || {
            serde_json::from_slice::<serde_json::Value>(
                &std::fs::read(dir.path().join("doctor.json")).unwrap(),
            )
            .unwrap()
        };
        checks.write(dir.path(), "first").unwrap();
        assert_eq!(read()["checks"]["nono_workspace"], "quota_exceeded");
        assert!(read()["checks"]["microsandbox_sdk"].is_null());
        checks.microsandbox_sdk = Some(true);
        checks.listen = Some("0.0.0.0:12345".parse().unwrap());
        checks.write(dir.path(), "first").unwrap();
        assert_eq!(read()["checks"]["listen"], "0.0.0.0:12345");
        let next = Startup {
            nono_workspace: Some(Workspace::Writable),
            nono_private: Some(false),
            ..Default::default()
        };
        next.write(dir.path(), "next").unwrap();
        let snapshot = read();
        assert_eq!(snapshot["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(snapshot["invocation"], "next");
        assert_eq!(snapshot["checks"]["nono_private"], false);
        assert!(snapshot["checks"]["listen"].is_null());
    }
}
