use pioneer_crud::{CrudStore, PAYLOAD_DICTIONARY_WORK, PayloadDictionaryPass};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

pub(super) async fn run(
    store: Arc<CrudStore>,
    state: tokio::sync::watch::Sender<Option<i64>>,
    cancel: CancellationToken,
) {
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
                    Ok(true) => {
                        if pass.converting() {
                            state.send_if_modified(|ready| ready.take().is_some());
                        }
                    }
                    Err(_) => failed = true,
                }
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {},
                }
            }
            anyhow::ensure!(!failed, "payload dictionary pass incomplete");
            if !cancel.is_cancelled() {
                let ready = Some(pass.generation());
                state.send_if_modified(|previous| std::mem::replace(previous, ready) != ready);
            }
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
