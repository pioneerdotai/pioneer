//! Warm the same layered image cache that the local SDK uses to create App VMs.
use super::{provision, storage::AppStorage};
use anyhow::{Context, Result};
use microsandbox::LocalBackend;
use microsandbox_image::{GlobalCache, Platform, PullOptions, Registry};
use pioneer_apps::runtime::Environment;
use pioneer_observability::{app_startup::AppTrace, scenario::Outcome};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex, MutexGuard, Notify};
use tokio_util::sync::CancellationToken;

const ENVIRONMENTS: [Environment; 4] = [
    Environment::Node,
    Environment::Python,
    Environment::Native,
    Environment::Wasm,
];

#[derive(Default)]
pub(super) struct ImagePrefetch {
    foreground: AtomicUsize,
    idle: Notify,
    images: [Mutex<()>; ENVIRONMENTS.len()],
}

pub(super) struct ForegroundLaunch<'a>(&'a ImagePrefetch);

impl Drop for ForegroundLaunch<'_> {
    fn drop(&mut self) {
        if self.0.foreground.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

impl ImagePrefetch {
    fn image(&self, environment: Environment) -> &Mutex<()> {
        &self.images[match environment {
            Environment::Node => 0,
            Environment::Python => 1,
            Environment::Native => 2,
            Environment::Wasm => 3,
        }]
    }

    pub(super) async fn for_launch(
        &self,
        environment: Environment,
    ) -> (ForegroundLaunch<'_>, MutexGuard<'_, ()>) {
        self.foreground.fetch_add(1, Ordering::AcqRel);
        let foreground = ForegroundLaunch(self);
        let image = self.image(environment).lock().await;
        (foreground, image)
    }

    async fn for_prefetch(&self, environment: Environment) -> MutexGuard<'_, ()> {
        // Let queued launches go first. A pull already in progress can finish,
        // and a launch for a different image can proceed independently.
        loop {
            let mut idle = std::pin::pin!(self.idle.notified());
            idle.as_mut().enable();
            if self.foreground.load(Ordering::Acquire) == 0 {
                let image = self.image(environment).lock().await;
                if self.foreground.load(Ordering::Acquire) == 0 {
                    return image;
                }
            }
            idle.await;
        }
    }

    pub(super) async fn run(
        &self,
        backend: Arc<LocalBackend>,
        storage: Arc<AppStorage>,
        preferred: Vec<Environment>,
        cancel: CancellationToken,
    ) {
        let mut pending = ENVIRONMENTS.to_vec();
        pending.sort_by_key(|environment| !preferred.contains(environment));
        let mut backoff = Duration::from_secs(30);
        let work = async {
            while !pending.is_empty() {
                let mut retry = Vec::new();
                for environment in pending {
                    let _image = self.for_prefetch(environment).await;
                    let mut trace = AppTrace::start("startup.prefetch_image");
                    trace.detail(environment.name());
                    let result = tokio::time::timeout(
                        Duration::from_secs(180),
                        prepare_image(&backend, &storage, environment),
                    )
                    .await;
                    match result {
                        Ok(Ok(())) => trace.finish(Outcome::Confirmed),
                        failure => {
                            trace.finish(if failure.is_err() {
                                Outcome::DeadlineExceeded
                            } else {
                                Outcome::Failed
                            });
                            tracing::debug!(
                                runtime = environment.name(),
                                "App image prefetch will retry"
                            );
                            retry.push(environment);
                        }
                    }
                }
                pending = retry;
                if !pending.is_empty() {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(900));
                }
            }
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {},
            _ = work => {},
        }
    }
}

async fn prepare_image(
    backend: &LocalBackend,
    storage: &Arc<AppStorage>,
    environment: Environment,
) -> Result<()> {
    let reference = provision::image(environment)?
        .parse::<microsandbox_image::Reference>()
        .context("apps.invalid_runtime_catalog")?;
    let path = backend.cache_dir();
    let cache = GlobalCache::new_async(&path).await?.operation();
    let options = PullOptions::default();
    if Registry::pull_cached_async(&cache, &reference, &options)
        .await?
        .is_some()
    {
        return Ok(());
    }

    // Use the same free-space floor as on-demand SDK pulls, without taking
    // the App install mutex during network I/O. SDK image growth is unbounded.
    let storage = storage.clone();
    let _space =
        super::super::package_delivery::prepare(move || storage.reserve(&[(&path, 0)])).await?;
    let config = backend
        .registry_config(reference.registry(), Default::default())
        .await?;
    Registry::builder(Platform::host_linux(), cache)
        .auth(config.auth)
        .extra_ca_certs(config.ca_certs)
        .add_insecure_registries(config.insecure_registries)
        .build()?
        .pull(&reference, &options)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn foreground_shares_its_image_gate_and_bypasses_other_images() {
        let prefetch = ImagePrefetch::default();
        let node = prefetch.for_prefetch(Environment::Node).await;
        let mut launch = std::pin::pin!(prefetch.for_launch(Environment::Node));
        assert!(futures_util::poll!(&mut launch).is_pending());
        let python = prefetch.for_launch(Environment::Python).await;
        drop(python);
        drop(node);
        let started = launch.await;
        let mut next = std::pin::pin!(prefetch.for_prefetch(Environment::Wasm));
        assert!(futures_util::poll!(&mut next).is_pending());
        drop(prefetch.for_launch(Environment::Python).await);
        assert!(futures_util::poll!(&mut next).is_pending());
        drop(started);
        drop(next.await);
    }

    #[tokio::test]
    async fn cancelling_a_queued_launch_releases_foreground_priority() {
        let prefetch = ImagePrefetch::default();
        let node = prefetch.for_prefetch(Environment::Node).await;
        let mut launch = Box::pin(prefetch.for_launch(Environment::Node));
        assert!(futures_util::poll!(&mut launch).is_pending());
        drop(launch);
        let other = prefetch.for_prefetch(Environment::Python).await;
        drop((other, node));
    }
}
