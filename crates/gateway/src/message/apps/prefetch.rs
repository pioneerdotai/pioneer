//! Warm the same layered image cache that the local SDK uses to create App VMs.
use super::{
    provision,
    storage::{AppStorage, SdkDiskWrites},
};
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
        while !pending.is_empty() {
            let mut retry = Vec::new();
            for environment in pending {
                let _image = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    image = self.for_prefetch(environment) => image,
                };
                let mut trace = AppTrace::start("startup.prefetch_image");
                trace.detail(environment.name());
                let result = prepare_image(
                    backend.clone(),
                    environment,
                    ImageAdmission::Prefetch(storage.clone()),
                    &cancel,
                )
                .await;
                if cancel.is_cancelled() {
                    trace.finish(Outcome::CancelledWaiter);
                    return;
                }
                match result {
                    Ok(_) => trace.finish(Outcome::Confirmed),
                    Err(_) => {
                        trace.finish(Outcome::Failed);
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
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(backoff) => {},
                }
                backoff = (backoff * 2).min(Duration::from_secs(900));
            }
        }
    }
}

pub(super) enum ImageAdmission {
    Launch(Arc<SdkDiskWrites>),
    Prefetch(Arc<AppStorage>),
}

pub(super) async fn prepare_image(
    backend: Arc<LocalBackend>,
    environment: Environment,
    admission: ImageAdmission,
    cancel: &CancellationToken,
) -> Result<GlobalCache> {
    let stop = cancel.child_token();
    let _stop_on_drop = stop.clone().drop_guard();
    super::super::package_delivery::prepare(move || {
        // The SDK starts layer tasks and blocking filesystem jobs on the
        // current Tokio runtime. Runtime drop cancels its network tasks and
        // joins blocking jobs before this owner releases disk admission.
        let (pin_for_launch, storage, mut writes) = match admission {
            ImageAdmission::Launch(writes) => (true, None, Some(writes)),
            ImageAdmission::Prefetch(storage) => (false, Some(storage), None),
        };
        run_oci_worker(
            stop,
            pull_image(
                &backend,
                environment,
                pin_for_launch,
                storage.as_deref(),
                &mut writes,
            ),
        )
    })
    .await?
}

fn run_oci_worker<T>(
    stop: CancellationToken,
    pull: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let worker = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = worker.block_on(async {
        tokio::select! {
            biased;
            _ = stop.cancelled() => anyhow::bail!("apps.cancelled"),
            result = tokio::time::timeout(Duration::from_secs(180), pull) => {
                result.map_err(|_| microsandbox::MicrosandboxError::Io(std::io::ErrorKind::TimedOut.into()))?
            },
        }
    });
    drop(worker);
    result
}

async fn pull_image(
    backend: &LocalBackend,
    environment: Environment,
    pin_for_launch: bool,
    prefetch_storage: Option<&AppStorage>,
    writes: &mut Option<Arc<SdkDiskWrites>>,
) -> Result<GlobalCache> {
    use microsandbox::MicrosandboxError;
    use microsandbox_image::{ImageError, PullPolicy};

    let reference = provision::image(environment)?
        .parse::<microsandbox_image::Reference>()
        .context("apps.invalid_runtime_catalog")?;
    let cache = GlobalCache::new_async(&backend.cache_dir())
        .await
        .map_err(MicrosandboxError::from)?
        .operation();
    let cache_only = PullOptions {
        pull_policy: PullPolicy::Never,
        ..Default::default()
    };
    // Registry::pull uses cancellable async leases for the cache lookup.
    // pull_cached_async instead waits for OS locks in a blocking job.
    let warm = Registry::new(Platform::host_linux(), cache.clone())
        .map_err(MicrosandboxError::from)?
        .pull(&reference, &cache_only)
        .await;
    let selected = match warm {
        Ok(result) => result,
        Err(ImageError::NotCached { .. }) => {
            let config = backend
                .registry_config(reference.registry(), Default::default())
                .await?;
            if let Some(storage) = prefetch_storage {
                // Cache-only lookup cannot download or grow image payloads.
                // Only a confirmed miss enters the SDK writer admission.
                *writes = Some(Arc::new(storage.reserve_sdk(&[backend.cache_dir()])?));
            }
            Registry::builder(Platform::host_linux(), cache.clone())
                .auth(config.auth)
                .extra_ca_certs(config.ca_certs)
                .add_insecure_registries(config.insecure_registries)
                .build()
                .map_err(MicrosandboxError::from)?
                .pull(&reference, &PullOptions::default())
                .await
                .map_err(MicrosandboxError::from)?
        }
        Err(error) => return Err(MicrosandboxError::from(error).into()),
    };

    if pin_for_launch {
        // The SDK's cache-only create reopens the reference in its own scope.
        // Hold the reference publication gate and the selected files until the
        // SDK publishes the sandbox row. Gateway pulls for this image already
        // share the environment lock, and prune takes nonblocking claims.
        let publication = cache
            .image_metadata_path(&reference)
            .with_extension("publication");
        cache
            .lease_paths_async(vec![publication])
            .await
            .map_err(MicrosandboxError::from)?;
        let metadata = cache
            .read_image_metadata_async(&reference)
            .await
            .map_err(MicrosandboxError::from)?;
        if !metadata.is_some_and(|metadata| {
            metadata.manifest_digest == selected.manifest_digest.to_string()
        }) {
            return Err(MicrosandboxError::Io(std::io::ErrorKind::WouldBlock.into()).into());
        }
    }
    Ok(cache)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_oci_worker_stops_detached_task_and_joins_blocking_write() {
        use tokio::sync::oneshot;
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let (writing, started) = oneshot::channel();
        let (release, finish) = oneshot::channel();
        let (dropped, stopped) = oneshot::channel();
        struct NotifyOnDrop(Option<oneshot::Sender<()>>);
        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                let _ = self.0.take().unwrap().send(());
            }
        }
        let detached = NotifyOnDrop(Some(dropped));
        let mut job = tokio::task::spawn_blocking(move || {
            run_oci_worker(stop, async move {
                tokio::spawn(async move {
                    let _detached = detached;
                    std::future::pending::<()>().await;
                });
                tokio::task::spawn_blocking(move || {
                    let _ = writing.send(());
                    finish.blocking_recv().unwrap();
                });
                std::future::pending::<Result<()>>().await
            })
        });
        started.await.unwrap();
        cancel.cancel();
        stopped.await.unwrap();
        assert!(futures_util::poll!(&mut job).is_pending());
        release.send(()).unwrap();
        assert_eq!(
            job.await.unwrap().unwrap_err().to_string(),
            "apps.cancelled"
        );
    }

    #[tokio::test]
    async fn cancellation_releases_async_cache_wait_before_exclusive_claim_drops() {
        use microsandbox_image::storage_lease::StorageLease;
        let dir = tempfile::tempdir().unwrap();
        let cache = GlobalCache::new_async(dir.path())
            .await
            .unwrap()
            .operation();
        let reference = "example.invalid/pioneer/app:fixture"
            .parse::<microsandbox_image::Reference>()
            .unwrap();
        let claim = StorageLease::try_exclusive(&cache.image_metadata_path(&reference))
            .unwrap()
            .unwrap();
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let mut job = tokio::task::spawn_blocking(move || {
            run_oci_worker(stop, async move {
                let mut read = std::pin::pin!(cache.read_image_metadata_async(&reference));
                assert!(futures_util::poll!(read.as_mut()).is_pending());
                entered.send(()).unwrap();
                read.await?;
                Ok(())
            })
        });
        waiting.await.unwrap();
        cancel.cancel();
        let completed = tokio::time::timeout(Duration::from_secs(2), &mut job).await;
        drop(claim);
        assert_eq!(
            completed.unwrap().unwrap().unwrap_err().to_string(),
            "apps.cancelled"
        );
    }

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
