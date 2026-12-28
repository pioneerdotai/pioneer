use pioneer_crud::{CrudStore, PAYLOAD_DICTIONARY_WORK, PayloadDictionaryPass};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

pub(super) async fn run(store: Arc<CrudStore>, cancel: CancellationToken) {
    let db = store.database_connection();
    let mut wake = db.work_signal(PAYLOAD_DICTIONARY_WORK).subscribe();
    loop {
        let pass: anyhow::Result<()> = async {
            wake.begin_pass(&db).await?;
            let mut pass = PayloadDictionaryPass::default();
            // Await an admitted page (including spawn_blocking and commit) on
            // shutdown. Only the following page can be cancelled.
            let mut failed = false;
            while !cancel.is_cancelled() {
                match store.maintain_payloads(&mut pass).await {
                    Ok(false) => break,
                    Ok(true) => {}
                    Err(_) => failed = true,
                }
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {},
                }
            }
            anyhow::ensure!(!failed, "payload dictionary pass incomplete");
            Ok(())
        }
        .await;
        if pass.is_err() {
            tracing::warn!("payload dictionary maintenance deferred");
            tokio::select! {
                _ = cancel.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_secs(60)) => {},
            }
        } else {
            tokio::select! {
                _ = cancel.cancelled() => return,
                _ = wake.changed() => {},
            }
        }
    }
}
