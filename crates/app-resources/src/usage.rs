use crate::{Installation, Manager};
use pioneer_app_contract::resources::Resources;
use std::time::Duration;
use tokio::time::timeout;

#[derive(Default)]
pub struct Usage {
    pub postgres_bytes: Option<i64>,
    pub postgres_connections: Option<i64>,
    pub kividb_bytes: Option<i64>,
}

impl Manager {
    /// Only requested for the visible details of one installation. Unavailable
    /// measurements remain unknown. Reads never start a stopped service.
    pub async fn usage(&self, app: &Installation, request: &Resources) -> Usage {
        let budget = Duration::from_secs(2);
        let pg = async {
            request.postgres.as_ref()?;
            timeout(budget, self.postgres.as_ref()?.usage(app.key()))
                .await
                .ok()?
                .ok()
        };
        let kv = async {
            request.kividb.as_ref()?;
            timeout(budget, self.kivi.usage(app.key()))
                .await
                .ok()?
                .ok()
                .flatten()
        };
        let (db, kividb_bytes) = tokio::join!(pg, kv);
        Usage {
            postgres_bytes: db.map(|v| v.0),
            postgres_connections: db.map(|v| v.1),
            kividb_bytes,
        }
    }
}
