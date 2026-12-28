//! The Gateway owns one database per Tokio runtime. A binding lasts only as
//! long as that Gateway. Preparing a frame or decoding a captured range never
//! needs a connection, including when preparation runs on spawn_blocking.
use anyhow::{Context, Result, ensure};
use pioneer_entity::portable_payload_dictionary as entry;
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    collections::HashMap,
    sync::{
        Arc, LazyLock, RwLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::runtime::{Handle, Id};
use zstd::zstd_safe::{self, CCtx, CDict, DCtx, DDict};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Family {
    Value,
    Observation,
    Task,
    Tool,
}

impl Family {
    pub const ALL: [Self; 4] = [Self::Value, Self::Observation, Self::Task, Self::Tool];

    pub fn name(self) -> &'static str {
        match self {
            Self::Value => "portable_payload_value",
            Self::Observation => "execution_observation",
            Self::Task => "task_event",
            Self::Tool => "tool_output_chunk",
        }
    }
}

pub(super) const TRAINING_BYTES: usize = 10 * 1024 * 1024;
pub(super) const SAMPLE_BYTES: usize = 4096;
const DICTIONARY_BYTES: usize = 256 * 1024;

pub(super) fn train(bytes: &[u8], lengths: &[usize]) -> Result<Vec<u8>> {
    let mut body = zstd::dict::from_continuous(bytes, lengths, DICTIONARY_BYTES)?;
    let binding = current().context("payload dictionaries not loaded")?;
    let catalog = binding.catalog.read().unwrap_or_else(|e| e.into_inner());
    if catalog.by_id.contains_key(&dictionary_id(&body)?) {
        // Two families may train on identical input. A formatted Zstd dictionary
        // stores its little-endian ID immediately after the four-byte magic.
        let free = (32768u32..=i32::MAX as u32)
            .find(|id| !catalog.by_id.contains_key(&i64::from(*id)))
            .context("no free payload dictionary ID")?;
        body[4..8].copy_from_slice(&free.to_le_bytes());
    }
    Ok(body)
}

pub fn dictionary_id(body: &[u8]) -> Result<i64> {
    let id = zstd_safe::get_dict_id_from_dict(body).context("missing Zstd dictionary ID")?;
    Ok(i64::from(id.get()))
}

struct Dictionary {
    family: Family,
    generation: i64,
    id: i64,
    sha256: [u8; 32],
    encoder: CDict<'static>,
    decoder: DDict<'static>,
}

impl Dictionary {
    fn prepare(row: &entry::Model) -> Result<Self> {
        let family = Family::ALL
            .into_iter()
            .find(|f| f.name() == row.family)
            .context("unrecognized payload dictionary family")?;
        let sha256: [u8; 32] = Sha256::digest(&row.body).into();
        ensure!(
            dictionary_id(&row.body)? == row.id && sha256.as_slice() == row.sha256.as_slice(),
            "invalid payload dictionary identity"
        );
        Ok(Self {
            family,
            generation: row.generation,
            id: row.id,
            sha256,
            encoder: CDict::try_create(&row.body, super::ZSTD_LEVEL)
                .context("invalid payload encoder")?,
            decoder: DDict::try_create(&row.body).context("invalid payload decoder")?,
        })
    }
}

#[derive(Default)]
struct Catalog {
    by_id: HashMap<i64, Arc<Dictionary>>,
    current: HashMap<Family, Arc<Dictionary>>,
}

impl Catalog {
    fn add(&mut self, dict: Dictionary) -> Result<()> {
        ensure!(
            !self.by_id.contains_key(&dict.id),
            "duplicate dictionary ID"
        );
        let dict = Arc::new(dict);
        if self
            .current
            .get(&dict.family)
            .is_none_or(|old| old.generation < dict.generation)
        {
            self.current.insert(dict.family, dict.clone());
        }
        self.by_id.insert(dict.id, dict);
        Ok(())
    }
}

struct Binding {
    catalog: RwLock<Catalog>,
    pending: [AtomicUsize; 4],
    ready: AtomicBool,
    notify: Box<dyn Fn() + Send + Sync>,
}

static BINDINGS: LazyLock<RwLock<HashMap<Id, Arc<Binding>>>> = LazyLock::new(Default::default);

fn current() -> Option<Arc<Binding>> {
    let runtime = Handle::try_current().ok()?.id();
    BINDINGS
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(&runtime)
        .cloned()
}

#[must_use]
pub struct Dictionaries(Id);

impl Dictionaries {
    pub fn bind(rows: &[entry::Model], notify: impl Fn() + Send + Sync + 'static) -> Result<Self> {
        let id = Handle::try_current()?.id();
        let mut catalog = Catalog::default();
        for row in rows {
            catalog.add(Dictionary::prepare(row)?)?;
        }
        let binding = Binding {
            catalog: RwLock::new(catalog),
            pending: Default::default(),
            ready: AtomicBool::new(false),
            notify: Box::new(notify),
        };
        let mut bindings = BINDINGS.write().unwrap_or_else(|e| e.into_inner());
        ensure!(
            !bindings.contains_key(&id),
            "payload dictionaries already bound to this runtime"
        );
        bindings.insert(id, Arc::new(binding));
        Ok(Self(id))
    }

    // Only publish persisted bytes, including after a retry with an ambiguous commit.
    pub(super) fn publish(row: &entry::Model) -> Result<()> {
        let binding = current().context("payload dictionaries not loaded")?;
        if let Some(loaded) = binding
            .catalog
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .by_id
            .get(&row.id)
        {
            ensure!(
                loaded.family.name() == row.family
                    && loaded.generation == row.generation
                    && loaded.sha256.as_slice() == row.sha256.as_slice()
                    && loaded.sha256.as_slice() == Sha256::digest(&row.body).as_slice(),
                "persisted payload dictionary changed"
            );
            return Ok(());
        }
        let dict = Dictionary::prepare(row)?;
        binding
            .catalog
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .add(dict)
    }

    /// Preparations count bytes only. Discovery is triggered on writer release
    /// and takes every training sample from committed rows, never from a draft.
    pub fn writer_released() {
        if let Some(binding) = current()
            && binding.ready.load(Ordering::Relaxed)
            && binding.ready.swap(false, Ordering::Relaxed)
        {
            (binding.notify)();
        }
    }
}

impl Drop for Dictionaries {
    fn drop(&mut self) {
        BINDINGS
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.0);
    }
}

// The borrowed dictionary is attached for one call only. No cross-thread lock
// is held while compressing and the contexts can reuse their scratch buffers.
thread_local! {
    static ENCODER: RefCell<CCtx<'static>> = RefCell::new(CCtx::create());
    static DECODER: RefCell<DCtx<'static>> = RefCell::new(DCtx::create());
}

pub(crate) fn compress(family: Family, input: &[u8]) -> Result<Option<Vec<u8>>> {
    let Some(binding) = current() else {
        return Ok(None);
    };
    let dict = binding
        .catalog
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .current
        .get(&family)
        .cloned();
    let Some(dict) = dict else {
        let count = &binding.pending[family as usize];
        let n = input.len().min(SAMPLE_BYTES);
        if count.fetch_add(n, Ordering::Relaxed) + n >= TRAINING_BYTES {
            count.store(0, Ordering::Relaxed);
            binding.ready.store(true, Ordering::Relaxed);
        }
        return Ok(None);
    };
    let mut out = Vec::with_capacity(zstd_safe::compress_bound(input.len()));
    ENCODER
        .with_borrow_mut(|ctx| ctx.compress_with_cdict(&mut out, input, &dict.encoder))
        .map_err(|_| anyhow::anyhow!("compress portable payload with dictionary"))?;
    ensure!(
        out.len().saturating_add(2) >= input.len() || frame_id(&out) == Some(dict.id),
        "missing portable payload dictionary ID"
    );
    Ok(Some(out))
}

pub fn frame_id(bytes: &[u8]) -> Option<i64> {
    zstd_safe::get_dict_id_from_frame(bytes).map(|v| i64::from(v.get()))
}

pub(crate) fn decompress(id: i64, input: &[u8], size: usize) -> Result<Vec<u8>> {
    let dict = current()
        .and_then(|binding| {
            binding
                .catalog
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .by_id
                .get(&id)
                .cloned()
        })
        .context("missing portable payload dictionary")?;
    let mut out = Vec::with_capacity(size);
    DECODER
        .with_borrow_mut(|ctx| ctx.decompress_using_ddict(&mut out, input, &dict.decoder))
        .map_err(|_| anyhow::anyhow!("decompress portable payload with dictionary"))?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn discovery_wakes_only_after_release_and_stays_quiet_without_more_input() -> Result<()> {
        let count = Arc::new(AtomicUsize::new(0));
        let observer = count.clone();
        let _binding = Dictionaries::bind(&[], move || {
            observer.fetch_add(1, Ordering::Relaxed);
        })?;
        let chunk = [0; SAMPLE_BYTES];
        for _ in 0..TRAINING_BYTES / SAMPLE_BYTES {
            assert!(compress(Family::Tool, &chunk)?.is_none());
        }
        assert_eq!(count.load(Ordering::Relaxed), 0);
        Dictionaries::writer_released();
        Dictionaries::writer_released();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        Ok(())
    }
}
