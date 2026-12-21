//! Sandbox-specific delivery of one execution's resource credentials.
use anyhow::{Context, Result};
use pioneer_app_contract::resources::Resources;
use pioneer_app_resources::{Access, Lease};
use std::path::Path;
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

#[derive(Default)]
pub(super) struct Grant {
    pub ports: Vec<u16>,
    pub secrets: Zeroizing<Vec<String>>,
    pub service_exit: CancellationToken,
}

pub(super) async fn revoke(lease: &Option<Lease>) -> Result<()> {
    if let Some(lease) = lease {
        lease.revoke().await?;
    }
    Ok(())
}

pub(super) async fn grant(
    lease: &Option<Lease>,
    request: &Resources,
    root: &Path,
) -> Result<Grant> {
    if request.empty() {
        return Ok(Grant::default());
    }
    let access = lease
        .as_ref()
        .context("apps.resources_unavailable")?
        .grant(request)
        .await?;
    let (grant, document) = document(access)?;
    // The VM is built only after the private, execution-owned file is closed.
    // The bootstrap directory guard removes even an incomplete file on failure.
    let mut options = tokio::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options.open(root.join("resources.json")).await?;
    file.write_all(&document).await?;
    file.flush().await?;
    Ok(grant)
}

fn document(access: Access) -> Result<(Grant, Zeroizing<Vec<u8>>)> {
    const HOST: &str = "host.microsandbox.internal";
    let key = access.installation_id;
    let mut grant = Grant::default();
    let mut doc = serde_json::json!({"version":1,"installationId":key});
    if let Some(db) = access.postgres {
        let port = db.port;
        let password = db.password.as_str();
        doc["postgres"] = serde_json::json!({
            "url":format!("postgresql://{key}:{password}@{HOST}:{port}/{key}"),
            "maxConnections":db.max_connections,"poolSize":db.pool_size,
        });
        grant.ports.push(port);
        grant.secrets.push(password.to_owned());
    }
    if let Some(kv) = access.kividb {
        let port = kv.port;
        let password = kv.password.as_str();
        doc["kividb"] = serde_json::json!({
            "url":format!("redis://{key}:{password}@{HOST}:{port}/0"),
            "prefix":kv.prefix,"lua":kv.lua,
        });
        grant.ports.push(port);
        grant.secrets.push(password.to_owned());
        grant.service_exit = kv.exited;
    }
    Ok((grant, Zeroizing::new(serde_json::to_vec(&doc)?)))
}
