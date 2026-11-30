/*
Copyright 2024-2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! Benchmark-only prototype: an on-disk tier under the Vortex segment cache,
//! stored in `object-store-cache`'s slab store so the storage engine (entry
//! codec, CRC, slab layout, index-on-close, restart rescan) matches the 1 MiB
//! block cache and only the caching unit and layer differ.
//!
//! Enabled only by `SPICE_PROTO_SEGMENT_DISK_CACHE_DIR` and
//! `SPICE_PROTO_SEGMENT_DISK_CACHE_MB`. Nothing is evicted: a write that would
//! take the store past its budget is dropped.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use object_store_cache::testing::{BlockKey, BlockStore, SlabStore, StoredMeta, entry_len};
use tokio::sync::{OnceCell, Semaphore, mpsc};
use vortex::buffer::{Alignment, ByteBuffer};

const DIR_ENV: &str = "SPICE_PROTO_SEGMENT_DISK_CACHE_DIR";
const MB_ENV: &str = "SPICE_PROTO_SEGMENT_DISK_CACHE_MB";
const LOG_TARGET: &str = "cayenne::proto_segment_disk";

/// Same queue depth and write concurrency as the block cache's demand lane.
const WRITE_QUEUE: usize = 64;
const CONCURRENT_WRITES: usize = 4;
const MAX_SLAB_BYTES: u64 = 256 << 20;
const MIN_SLAB_BYTES: u64 = 64 << 20;
const PAGE: u64 = 4096;
const STATS_INTERVAL: Duration = Duration::from_secs(10);
const INLINE_COPY_MAX_BYTES: usize = 256 * 1024;

/// Marks a segment entry in the `block_size` field of its key, so a segment
/// key can never equal a block-cache key even in a shared directory.
const SEGMENT_KEY_BLOCK_SIZE: u64 = 0;

#[derive(Debug, Default)]
pub(crate) struct DiskTierCounters {
    pub(crate) hits: AtomicU64,
    pub(crate) misses: AtomicU64,
    pub(crate) writes: AtomicU64,
    pub(crate) write_bytes: AtomicU64,
    pub(crate) drops_queue_full: AtomicU64,
    pub(crate) drops_budget: AtomicU64,
    pub(crate) write_errors: AtomicU64,
    pub(crate) read_errors: AtomicU64,
    pub(crate) skipped_resident: AtomicU64,
}

impl DiskTierCounters {
    fn line(&self) -> String {
        let l = |c: &AtomicU64| c.load(Ordering::Relaxed);
        format!(
            "hits={} misses={} writes={} write_bytes={} drops_queue_full={} drops_budget={} write_errors={} read_errors={} skipped_resident={}",
            l(&self.hits),
            l(&self.misses),
            l(&self.writes),
            l(&self.write_bytes),
            l(&self.drops_queue_full),
            l(&self.drops_budget),
            l(&self.write_errors),
            l(&self.read_errors),
            l(&self.skipped_resident),
        )
    }
}

struct WriteJob {
    key: BlockKey,
    buffer: ByteBuffer,
    entry_bytes: u64,
}

#[derive(Debug)]
pub(crate) struct DiskTier {
    store: Arc<SlabStore>,
    tx: mpsc::Sender<WriteJob>,
    budget_bytes: u64,
    /// Entry bytes queued or being written, so admission counts them.
    pending_bytes: Arc<AtomicU64>,
    closed: AtomicBool,
    pub(crate) counters: Arc<DiskTierCounters>,
}

impl std::fmt::Debug for WriteJob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteJob").field("key", &self.key).finish()
    }
}

fn slab_bytes(budget: u64) -> u64 {
    let quarter = (budget / 4).clamp(MIN_SLAB_BYTES, MAX_SLAB_BYTES);
    quarter - quarter % PAGE
}

/// Stored value: the segment bytes followed by one byte holding the
/// alignment exponent. A suffix keeps the data at the start of the read
/// buffer, so a read needs no copy when that buffer is already aligned.
fn encode_value(buffer: &ByteBuffer) -> Bytes {
    let mut v = Vec::with_capacity(buffer.len() + 1);
    v.extend_from_slice(buffer.as_slice());
    v.push(buffer.alignment().exponent());
    Bytes::from(v)
}

fn decode_value(stored: Bytes) -> Option<ByteBuffer> {
    let (&exp, _) = stored.split_last()?;
    let alignment = Alignment::try_from_untrusted_exponent(exp).ok()?;
    let data = stored.slice(..stored.len() - 1);
    // The read buffer also holds the 4 KiB entry header. Small segments are
    // copied out so the memory tier's weight is their resident size; for large
    // ones the header is noise and the copy is not worth it.
    if data.len() <= INLINE_COPY_MAX_BYTES {
        return Some(ByteBuffer::copy_from_aligned(&data[..], alignment));
    }
    Some(ByteBuffer::from(data).aligned(alignment))
}

impl DiskTier {
    pub(crate) async fn open(dir: PathBuf, budget_bytes: u64) -> object_store_cache::Result<Arc<Self>> {
        let store = SlabStore::open(&dir, slab_bytes(budget_bytes)).await?;
        let (tx, rx) = mpsc::channel(WRITE_QUEUE);
        let counters = Arc::new(DiskTierCounters::default());
        let pending_bytes = Arc::new(AtomicU64::new(0));
        tokio::spawn(run_writer(
            Arc::clone(&store),
            rx,
            Arc::clone(&counters),
            Arc::clone(&pending_bytes),
        ));
        tracing::info!(
            target: LOG_TARGET,
            "Prototype segment disk cache opened at '{}': {} entries recovered, {} MiB on disk, budget {} MiB, slab {} MiB",
            dir.display(),
            store.len(),
            store.disk_bytes() >> 20,
            budget_bytes >> 20,
            slab_bytes(budget_bytes) >> 20,
        );
        Ok(Arc::new(Self {
            store,
            tx,
            budget_bytes,
            pending_bytes,
            closed: AtomicBool::new(false),
            counters,
        }))
    }

    pub(crate) fn key(store: &str, path: &str, object_size: u64, id: u32) -> BlockKey {
        BlockKey {
            store: store.to_owned(),
            path: path.to_owned(),
            object_size,
            block_size: SEGMENT_KEY_BLOCK_SIZE,
            index: u64::from(id),
        }
    }

    /// The segment, if the disk tier holds a verified copy. Decides a miss
    /// without awaiting when the index does not list the key, so a cold read
    /// is not delayed behind the tier.
    pub(crate) async fn get(&self, key: &BlockKey) -> Option<ByteBuffer> {
        if !self.store.contains(key) {
            self.counters.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        match self.store.get(key).await {
            Ok(Some(stored)) => {
                if let Some(buffer) = decode_value(stored) {
                    self.counters.hits.fetch_add(1, Ordering::Relaxed);
                    Some(buffer)
                } else {
                    self.counters.read_errors.fetch_add(1, Ordering::Relaxed);
                    None
                }
            }
            Ok(None) => {
                self.counters.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
            Err(error) => {
                self.counters.read_errors.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(target: LOG_TARGET, %error, "segment disk read failed");
                None
            }
        }
    }

    /// Queues the segment for a background write; never waits. Dropped when
    /// the queue is full or the write would exceed the budget.
    pub(crate) fn offer(&self, key: BlockKey, buffer: ByteBuffer) {
        if self.closed.load(Ordering::Relaxed) {
            return;
        }
        if self.store.contains(&key) {
            self.counters.skipped_resident.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let entry_bytes = entry_len(buffer.len() as u64 + 1);
        let pending = self.pending_bytes.fetch_add(entry_bytes, Ordering::Relaxed);
        if self.store.disk_bytes() + pending + entry_bytes > self.budget_bytes {
            self.pending_bytes.fetch_sub(entry_bytes, Ordering::Relaxed);
            self.counters.drops_budget.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if self
            .tx
            .try_send(WriteJob {
                key,
                buffer,
                entry_bytes,
            })
            .is_err()
        {
            self.pending_bytes.fetch_sub(entry_bytes, Ordering::Relaxed);
            self.counters.drops_queue_full.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn entries(&self) -> u64 {
        self.store.len()
    }

    /// Waits until no write is queued or running, up to `within`.
    pub(crate) async fn drain(&self, within: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + within;
        while self.pending_bytes.load(Ordering::Relaxed) > 0 {
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        true
    }

    /// Stops admitting writes, waits briefly for queued ones, and seals the
    /// active slab so the next open reads indexes instead of rescanning.
    pub(crate) async fn close(&self, within: Duration) {
        self.closed.store(true, Ordering::Relaxed);
        let _ = self.drain(within).await;
        if let Err(error) = self.store.close().await {
            tracing::warn!(target: LOG_TARGET, %error, "Prototype segment disk cache failed to close; the next start rescans its last slab");
        }
        tracing::info!(target: LOG_TARGET, "Prototype segment disk cache closed: {}", self.counters.line());
    }
}

async fn run_writer(
    store: Arc<SlabStore>,
    mut rx: mpsc::Receiver<WriteJob>,
    counters: Arc<DiskTierCounters>,
    pending_bytes: Arc<AtomicU64>,
) {
    let permits = Arc::new(Semaphore::new(CONCURRENT_WRITES));
    loop {
        let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
            break;
        };
        let Some(job) = rx.recv().await else {
            break;
        };
        let store = Arc::clone(&store);
        let counters = Arc::clone(&counters);
        let pending_bytes = Arc::clone(&pending_bytes);
        tokio::spawn(async move {
            let WriteJob {
                key,
                buffer,
                entry_bytes,
            } = job;
            let len = buffer.len() as u64;
            let value = tokio::task::spawn_blocking(move || encode_value(&buffer)).await;
            let result = match value {
                Ok(value) => store.put(&key, value, &StoredMeta::NONE).await.is_ok(),
                Err(_) => false,
            };
            if result {
                counters.writes.fetch_add(1, Ordering::Relaxed);
                counters.write_bytes.fetch_add(len, Ordering::Relaxed);
            } else {
                counters.write_errors.fetch_add(1, Ordering::Relaxed);
            }
            pending_bytes.fetch_sub(entry_bytes, Ordering::Relaxed);
            drop(permit);
        });
    }
}

static PROCESS_TIER: OnceCell<Option<Arc<DiskTier>>> = OnceCell::const_new();

fn env_config() -> Option<(PathBuf, u64)> {
    let dir = std::env::var_os(DIR_ENV).filter(|d| !d.is_empty())?;
    let mb: u64 = std::env::var(MB_ENV).ok()?.trim().parse().ok()?;
    (mb > 0).then(|| (PathBuf::from(dir), mb << 20))
}

/// The process's disk tier, opened on first use from the environment.
/// `None` when the environment does not enable it or the open failed.
pub(crate) async fn process_disk_tier() -> Option<Arc<DiskTier>> {
    PROCESS_TIER
        .get_or_init(|| async {
            let (dir, budget) = env_config()?;
            match DiskTier::open(dir.clone(), budget).await {
                Ok(tier) => {
                    let weak = Arc::downgrade(&tier);
                    tokio::spawn(async move {
                        let mut ticks = tokio::time::interval(STATS_INTERVAL);
                        ticks.tick().await;
                        loop {
                            ticks.tick().await;
                            let Some(tier) = weak.upgrade() else { return };
                            tracing::info!(
                                target: LOG_TARGET,
                                "Prototype segment disk cache stats: entries={} disk_mib={} {}",
                                tier.entries(),
                                tier.store.disk_bytes() >> 20,
                                tier.counters.line()
                            );
                        }
                    });
                    Some(tier)
                }
                Err(error) => {
                    tracing::warn!(target: LOG_TARGET, %error, "Prototype segment disk cache failed to open at '{}'; running without it", dir.display());
                    None
                }
            }
        })
        .await
        .clone()
}

/// Starts opening the process disk tier in the background, if a Tokio
/// runtime is current, so the first scan does not pay for the open.
pub(crate) fn start_process_disk_tier() {
    if env_config().is_none() {
        return;
    }
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async {
            let _ = process_disk_tier().await;
        });
    }
}

/// Closes the process disk tier if it was opened. A process killed instead
/// recovers by rescanning its unsealed slab at the next open.
pub async fn close_process_segment_disk_tier(within: Duration) {
    if let Some(Some(tier)) = PROCESS_TIER.get() {
        tier.close(within).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistent::segment_cache::SharedSegmentCache;
    use object_store::path::Path;
    use vortex::layout::segments::SegmentId;

    fn segment(seed: u8, len: usize) -> ByteBuffer {
        let data: Vec<u8> = (0..len).map(|i| seed.wrapping_add((i % 251) as u8)).collect();
        ByteBuffer::copy_from_aligned(&data, Alignment::new(64))
    }

    /// Set `PROTO_TEST_DISABLE_TIER=1` to run with no disk tier: the reopened
    /// process then has nothing to serve and the test must fail.
    fn tier_for_test(tier: &Arc<DiskTier>) -> Option<Arc<DiskTier>> {
        if std::env::var_os("PROTO_TEST_DISABLE_TIER").is_some() {
            None
        } else {
            Some(Arc::clone(tier))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_segment_written_to_disk_is_served_after_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store: Arc<str> = Arc::from("s3://bucket/");
        let path = Path::from("cayenne/t/data/f-1.vortex");
        let object_size = 10_000_000;
        let small = segment(7, 1000);
        let large = segment(9, 3 << 20);

        {
            let tier = DiskTier::open(dir.path().to_path_buf(), 1 << 30)
                .await
                .expect("open tier");
            let memory = SharedSegmentCache::new(64 << 20, true, "proto-disk-test-a");
            let view = memory.for_file(
                Arc::clone(&store),
                path.clone(),
                object_size,
                tier_for_test(&tier),
            );
            assert!(view.get(SegmentId::from(3)).await.expect("get").is_none());
            view.put(SegmentId::from(3), small.clone()).await.expect("put");
            view.put(SegmentId::from(4), large.clone()).await.expect("put");
            assert!(tier.drain(Duration::from_secs(10)).await, "writes drained");
            tier.close(Duration::from_secs(1)).await;
        }

        // A new process: empty memory cache, the tier reopened from disk.
        let tier = DiskTier::open(dir.path().to_path_buf(), 1 << 30)
            .await
            .expect("reopen tier");
        let memory = SharedSegmentCache::new(64 << 20, true, "proto-disk-test-b");
        let view = memory.for_file(
            Arc::clone(&store),
            path.clone(),
            object_size,
            tier_for_test(&tier),
        );
        let got = view
            .get(SegmentId::from(3))
            .await
            .expect("get")
            .expect("segment 3 served from the disk tier after reopen");
        assert_eq!(got.as_slice(), small.as_slice());
        assert_eq!(got.alignment(), Alignment::new(64));
        let got = view
            .get(SegmentId::from(4))
            .await
            .expect("get")
            .expect("segment 4 served from the disk tier after reopen");
        assert_eq!(got.as_slice(), large.as_slice());
        assert_eq!(tier.counters.hits.load(Ordering::Relaxed), 2);

        // Another file, the same path at another size, or another store never
        // matches. A fresh memory cache, so only the disk tier can answer.
        let memory = SharedSegmentCache::new(64 << 20, true, "proto-disk-test-c");
        let other = memory.for_file(
            Arc::clone(&store),
            Path::from("cayenne/t/data/f-2.vortex"),
            object_size,
            tier_for_test(&tier),
        );
        assert!(other.get(SegmentId::from(3)).await.expect("get").is_none());
        let resized = memory.for_file(
            Arc::clone(&store),
            path.clone(),
            object_size + 1,
            tier_for_test(&tier),
        );
        assert!(resized.get(SegmentId::from(3)).await.expect("get").is_none());
        let other_store = memory.for_file(
            Arc::from("s3://other/"),
            path,
            object_size,
            tier_for_test(&tier),
        );
        assert!(other_store.get(SegmentId::from(3)).await.expect("get").is_none());
    }
}
