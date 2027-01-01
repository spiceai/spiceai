/*
Copyright 2026 The Spice.ai OSS Authors
Licensed under the Apache License, Version 2.0 (the "License");
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! The files of a secondary index's paged runs: reading the pages a lookup
//! needs, and deleting a file once nothing can read it any more.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use datafusion::execution::memory_pool::MemoryReservation;
use futures::{StreamExt, TryStreamExt};
use key_index::tiered::{IndexView, LoadedPages, Page, PageId, PagedRun, hold_page};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parking_lot::Mutex;
use snafu::Snafu;

use super::memory_account::CayenneMemoryAccount;

/// Runs whose pages one lookup reads at the same time.
const PARALLEL_RUN_READS: usize = 8;

/// The filter pages, then the key pages those do not rule out.
const LOAD_ROUNDS: usize = 2;

/// What one page held for a lookup takes beside its contents.
const PAGE_OVERHEAD_BYTES: usize = 256;

/// The file of a paged run, attached to the run so that it outlives every
/// index, view and merge that can read it. It is read through the store of the
/// provider that opened it. Its cached pages go with the last of them too, so
/// that a lookup still in flight cannot leave any behind.
pub(crate) struct PagedRunFile {
    store: Arc<dyn ObjectStore>,
    open: Arc<OpenFile>,
    /// Whether other processes read the file too.
    shared: bool,
    run: u64,
    account: Arc<CayenneMemoryAccount>,
}

impl std::fmt::Debug for PagedRunFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PagedRunFile")
            .field("open", &self.open)
            .field("run", &self.run)
            .finish_non_exhaustive()
    }
}

impl Drop for PagedRunFile {
    fn drop(&mut self) {
        self.account.index_pages().forget_run(self.run);
        self.account.release_index_pages();
    }
}

/// A file open in this process, which every provider that reads it shares. The
/// last of them to let go of it deletes it, once it is unwanted.
#[derive(Debug)]
struct OpenFile {
    store: Arc<dyn ObjectStore>,
    path: Path,
    unwanted: AtomicBool,
}

type OpenFiles = Mutex<HashMap<Path, Weak<OpenFile>>>;

/// The files open in this process, by path. A paged run's name is never used
/// twice, so one path is one file whichever store object it is reached by.
fn open_files() -> &'static OpenFiles {
    static OPEN: OnceLock<OpenFiles> = OnceLock::new();
    OPEN.get_or_init(Mutex::default)
}

impl PagedRunFile {
    /// The file at `path`, to attach to the run with id `run` opened from it,
    /// whose pages are cached through `account`.
    pub(crate) fn open(
        store: &Arc<dyn ObjectStore>,
        path: &Path,
        run: u64,
        account: &Arc<CayenneMemoryAccount>,
    ) -> Arc<Self> {
        Arc::new(Self {
            store: Arc::clone(store),
            open: OpenFile::share(store, path),
            shared: false,
            run,
            account: Arc::clone(account),
        })
    }

    /// A file other processes read too, which this one never deletes.
    pub(crate) fn shared(
        store: &Arc<dyn ObjectStore>,
        path: &Path,
        run: u64,
        account: &Arc<CayenneMemoryAccount>,
    ) -> Arc<Self> {
        Arc::new(Self {
            store: Arc::clone(store),
            open: Arc::new(OpenFile {
                store: Arc::clone(store),
                path: path.clone(),
                unwanted: AtomicBool::new(false),
            }),
            shared: true,
            run,
            account: Arc::clone(account),
        })
    }

    async fn read_ranges(&self, ranges: &[Range<u64>]) -> object_store::Result<Vec<bytes::Bytes>> {
        match ranges {
            [range] => Ok(vec![self.read(range.clone()).await?]),
            ranges => self.store.get_ranges(self.path(), ranges).await,
        }
    }

    /// The file attached to `run`.
    pub(crate) fn of(run: &PagedRun) -> Option<Arc<Self>> {
        Arc::clone(run.attached()?).downcast().ok()
    }

    pub(crate) fn path(&self) -> &Path {
        &self.open.path
    }

    pub(crate) async fn read(&self, range: Range<u64>) -> object_store::Result<bytes::Bytes> {
        self.store.get_range(self.path(), range).await
    }

    /// Whether a read of bytes up to `end` failed with `error` because the file
    /// is gone or too short, and not because the store could not be reached.
    pub(crate) async fn lost(&self, error: &object_store::Error, end: u64) -> bool {
        if matches!(error, object_store::Error::NotFound { .. }) {
            return true;
        }
        match self.store.head(self.path()).await {
            Ok(file) => file.size < end,
            Err(error) => matches!(error, object_store::Error::NotFound { .. }),
        }
    }

    pub(crate) fn name(&self) -> &str {
        self.path().filename().unwrap_or_default()
    }

    /// Deletes the file at `path`, whose run is not registered, now or when its
    /// last reader in this process is done.
    pub(crate) async fn delete(store: &Arc<dyn ObjectStore>, path: &Path) {
        let open = {
            let open = open_files().lock();
            let file = open.get(path).and_then(Weak::upgrade);
            if let Some(file) = &file {
                file.unwanted.store(true, Ordering::Release);
            }
            file
        };
        // When it is the last one, its drop deletes the file.
        if open.is_none() {
            delete_file(store.as_ref(), path).await;
        }
    }
}

impl OpenFile {
    fn share(store: &Arc<dyn ObjectStore>, path: &Path) -> Arc<Self> {
        let mut open = open_files().lock();
        if let Some(file) = open.get(path).and_then(Weak::upgrade) {
            // Registered again, by a snapshot restored over it.
            file.unwanted.store(false, Ordering::Release);
            return file;
        }
        open.retain(|_, file| file.strong_count() > 0);
        let file = Arc::new(Self {
            store: Arc::clone(store),
            path: path.clone(),
            unwanted: AtomicBool::new(false),
        });
        open.insert(path.clone(), Arc::downgrade(&file));
        file
    }
}

async fn delete_file(store: &dyn ObjectStore, path: &Path) {
    match store.delete(path).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
        Err(error) => {
            tracing::debug!(run_file = %path, %error, "An unregistered persisted secondary index run was not deleted; the next open retries");
        }
    }
}

impl Drop for OpenFile {
    fn drop(&mut self) {
        // Without a runtime the next open deletes the file, as unregistered.
        if *self.unwanted.get_mut()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let (store, path) = (Arc::clone(&self.store), self.path.clone());
            runtime.spawn(async move { delete_file(store.as_ref(), &path).await });
        }
    }
}

/// Why the pages of a lookup could not all be loaded. The lookup then has no
/// answer from any paged run.
#[derive(Debug, Snafu)]
pub(crate) enum PageLoadError {
    #[snafu(display("The query memory pool refused pages of a secondary index"))]
    Refused,
    #[snafu(display("Pages of a secondary index were not read in time"))]
    TimedOut,
    #[snafu(display("Failed to read a page of a secondary index: {source}"))]
    Unavailable { source: object_store::Error },
    /// The run's file is gone or is not what was written.
    #[snafu(display("A paged secondary index run cannot be read: {message}"))]
    Damaged { run: Arc<PagedRun>, message: String },
}

/// Bytes between two pages of a shared file that are read rather than starting
/// another request, and the most one request reads.
const MERGED_GAP_BYTES: u64 = 64 << 10;
const MERGED_READ_BYTES: u64 = 1 << 20;

/// Reads of shared files this process has under way at once, over all tables.
static SHARED_READS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(32);

/// How long the pages of one lookup in shared files may take, over all of its
/// reads. The data files are read in full instead after it.
pub(crate) const SHARED_LOOKUP_TIME: std::time::Duration = std::time::Duration::from_secs(5);

/// Keys past which finding their pages leaves the async workers.
const INLINE_KEYS: usize = 64;

/// Pages past which decoding them leaves the async workers.
const INLINE_PAGES: usize = 32;

/// Loads every page that looking up the encoded `keys` in the paged runs of
/// `view` needs. `held` is grown by what they take, to at most `limit` bytes,
/// and must be kept for as long as they are.
pub(crate) async fn load_pages(
    account: &CayenneMemoryAccount,
    view: &IndexView,
    keys: &Arc<Vec<Vec<u8>>>,
    held: &Arc<MemoryReservation>,
    limit: usize,
) -> Result<LoadedPages, PageLoadError> {
    let mut pages = LoadedPages::new();
    for _ in 0..LOAD_ROUNDS {
        let needed;
        (needed, pages) = {
            let (view, keys) = (view.clone(), Arc::clone(keys));
            off_workers(keys.len() > INLINE_KEYS, move || {
                let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
                (view.needed_pages(&keys, &pages), pages)
            })
            .await?
        };
        if needed.is_empty() {
            break;
        }
        let mut loads = futures::stream::iter(needed.into_iter().map(|(run, ids)| {
            load_run_pages(account, run, ids.into_iter().collect(), held, limit)
        }))
        .buffer_unordered(PARALLEL_RUN_READS);
        while let Some(loaded) = loads.try_next().await? {
            for page in loaded {
                hold_page(&mut pages, page);
            }
        }
    }
    Ok(pages)
}

/// Runs `work` here, or on the blocking pool when it is `large`.
async fn off_workers<T: Send + 'static>(
    large: bool,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, PageLoadError> {
    if !large {
        return Ok(work());
    }
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| PageLoadError::Unavailable {
            source: object_store::Error::JoinError { source: error },
        })
}

/// Pages `ids` of `run`, with `held` grown by what they take as for
/// [`load_pages`].
pub(crate) async fn load_run_pages(
    account: &CayenneMemoryAccount,
    run: Arc<PagedRun>,
    ids: Vec<PageId>,
    held: &Arc<MemoryReservation>,
    limit: usize,
) -> Result<Vec<Arc<Page>>, PageLoadError> {
    let damaged = |message: String| PageLoadError::Damaged {
        run: Arc::clone(&run),
        message,
    };
    let charge = |bytes: usize| {
        if held.size().saturating_add(bytes) > limit || held.try_grow(bytes).is_err() {
            return Err(PageLoadError::Refused);
        }
        Ok(())
    };
    let mut pages = Vec::with_capacity(ids.len());
    let mut missing = Vec::new();
    for id in ids {
        let range = run
            .page_bytes(id)
            .ok_or_else(|| damaged(format!("it has no page {id:?}")))?;
        if let Some(page) = account.index_pages().get(run.id(), id) {
            charge(page.heap_bytes().saturating_add(PAGE_OVERHEAD_BYTES))?;
            pages.push(page);
        } else {
            missing.push((id, range));
        }
    }
    if missing.is_empty() {
        return Ok(pages);
    }
    let file = PagedRunFile::of(&run).ok_or_else(|| damaged("it has no file".to_string()))?;
    let reads = if file.shared {
        merge_reads(missing)
    } else {
        vec![PageRead {
            ranges: missing.iter().map(|(_, range)| range.clone()).collect(),
            pages: missing,
        }]
    };
    let (run, file, charge, damaged) = (&run, &file, &charge, &damaged);
    let mut reads = futures::stream::iter(reads.into_iter().map(|read| async move {
        let _permit = if file.shared {
            SHARED_READS.acquire().await.ok()
        } else {
            None
        };
        let bytes = read.working_bytes();
        charge(bytes)?;
        let found = match file.read_ranges(&read.ranges).await {
            Ok(found) => found,
            Err(source) => {
                let end = read.ranges.iter().map(|range| range.end).max().unwrap_or(0);
                return Err(if file.lost(&source, end).await {
                    damaged(source.to_string())
                } else {
                    PageLoadError::Unavailable { source }
                });
            }
        };
        let decoding = Arc::clone(run);
        let charged = Arc::clone(held);
        let decoded = off_workers(read.pages.len() > INLINE_PAGES, move || {
            // Kept until this is done, even when the lookup is cancelled.
            let _charged = charged;
            read.decode(&decoding, &found)
        })
        .await?
        .map_err(damaged)?;
        let kept = (decoded.iter())
            .map(|page| page.heap_bytes().saturating_add(PAGE_OVERHEAD_BYTES))
            .fold(0_usize, usize::saturating_add);
        if kept > bytes {
            charge(kept - bytes)?;
        } else {
            held.shrink(bytes - kept);
        }
        Ok(decoded)
    }))
    .buffer_unordered(PARALLEL_RUN_READS);
    while let Some(decoded) = reads.try_next().await? {
        for page in decoded {
            account.keep_index_page(&page);
            pages.push(page);
        }
    }
    Ok(pages)
}

/// Pages read together, from `ranges` of their run's file.
#[derive(Debug, PartialEq)]
struct PageRead {
    ranges: Vec<Range<u64>>,
    pages: Vec<(PageId, Range<u64>)>,
}

impl PageRead {
    /// What reading and decoding the pages takes.
    fn working_bytes(&self) -> usize {
        let len = |range: &Range<u64>| usize::try_from(range.end - range.start);
        let read = self.ranges.iter().map(|r| len(r).unwrap_or(usize::MAX));
        let decoded = self.pages.iter().map(|(id, range)| {
            // A filter page also passes through a list of words.
            let copies = if matches!(id, PageId::Filter(_)) {
                2
            } else {
                1
            };
            (len(range).unwrap_or(usize::MAX))
                .saturating_mul(copies)
                .saturating_add(PAGE_OVERHEAD_BYTES)
        });
        read.chain(decoded).fold(0, usize::saturating_add)
    }

    /// The pages, out of `found`, the bytes of each range.
    fn decode(&self, run: &PagedRun, found: &[bytes::Bytes]) -> Result<Vec<Arc<Page>>, String> {
        (self.pages.iter())
            .map(|(id, page)| {
                let bytes = self.ranges.iter().zip(found).find_map(|(range, bytes)| {
                    let from = usize::try_from(page.start.checked_sub(range.start)?).ok()?;
                    let to = usize::try_from(page.end.checked_sub(range.start)?).ok()?;
                    (page.end <= range.end).then(|| bytes.get(from..to))
                });
                let bytes = bytes.flatten().ok_or("the store returned other ranges")?;
                run.decode_page(*id, bytes)
                    .map(Arc::new)
                    .map_err(|error| error.to_string())
            })
            .collect()
    }
}

/// Reads of `pages` of a shared file: pages near each other are read at once.
fn merge_reads(mut pages: Vec<(PageId, Range<u64>)>) -> Vec<PageRead> {
    pages.sort_by_key(|(_, range)| range.start);
    let mut reads: Vec<PageRead> = Vec::new();
    for (id, page) in pages {
        if let Some(read) = reads.last_mut()
            && let [range] = read.ranges.as_mut_slice()
            && page.start.saturating_sub(range.end) <= MERGED_GAP_BYTES
            && page.end - range.start <= MERGED_READ_BYTES
        {
            range.end = range.end.max(page.end);
            read.pages.push((id, page));
        } else {
            reads.push(PageRead {
                ranges: vec![page.clone()],
                pages: vec![(id, page)],
            });
        }
    }
    reads
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::ops::ControlFlow;

    use arrow::array::{ArrayRef, Int64Array};
    use arrow_schema::DataType;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
    use key_index::tiered::{RunBuilder, TieredIndex};
    use key_index::{KeyEncoder, KeyField};
    use object_store::memory::InMemory;

    use super::*;

    const INDEX: u128 = 7;

    fn encoder() -> KeyEncoder {
        KeyEncoder::new(vec![KeyField::new(DataType::Int64, false)]).expect("encoder")
    }

    fn encoded(key: i64) -> Vec<u8> {
        let columns: [ArrayRef; 1] = [Arc::new(Int64Array::from(vec![key]))];
        let mut out = Vec::new();
        let encoder = encoder();
        let bound = encoder.bind(&columns).expect("bind");
        bound.encode_row(0, &mut out);
        out
    }

    struct Fixture {
        store: Arc<dyn ObjectStore>,
        path: Path,
        pool: Arc<dyn MemoryPool>,
        account: Arc<CayenneMemoryAccount>,
        index: TieredIndex,
    }

    impl Fixture {
        /// An index of one paged run over the keys `0..5000` of data file `f`,
        /// stored as `name`.
        async fn new(name: &str) -> Self {
            Self::stored_in(Arc::new(InMemory::new()), name).await
        }

        async fn stored_in(store: Arc<dyn ObjectStore>, name: &str) -> Self {
            let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(0..5000));
            let mut builder = RunBuilder::new(encoder());
            builder.add_batch("f", 0, &[keys]).expect("add");
            let run = builder.finish().expect("finish");
            let (paged, bytes) = run.write_paged(INDEX, Vec::new()).expect("write");
            let path = Path::from(name);
            store.put(&path, bytes.into()).await.expect("put");
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
            let account = Arc::new(CayenneMemoryAccount::new(name, &pool));
            let file = PagedRunFile::open(&store, &path, paged.id(), &account);
            let paged = paged.with_attached(file);
            let index = TieredIndex::new(encoder());
            index.publish_paged(vec![paged], &HashSet::from(["f"]));
            Self {
                store,
                path,
                pool,
                account,
                index,
            }
        }

        async fn rows(&self, view: &IndexView, key: i64) -> Result<Vec<u64>, PageLoadError> {
            let key = encoded(key);
            let held = Arc::new(MemoryConsumer::new("lookup").register(&self.pool));
            let pages = load_pages(
                &self.account,
                view,
                &Arc::new(vec![key.clone()]),
                &held,
                usize::MAX,
            )
            .await?;
            let mut rows = Vec::new();
            let flow = view
                .try_paged_candidates(&key, &pages, |candidate| {
                    rows.push(candidate.position);
                    ControlFlow::Continue(())
                })
                .expect("every page is loaded");
            assert!(flow.is_continue());
            Ok(rows)
        }

        async fn stored(&self) -> bool {
            // Lets a delete that a drop spawned run.
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            self.store.head(&self.path).await.is_ok()
        }
    }

    #[tokio::test]
    async fn a_lookup_reads_pages_once_and_then_from_memory() {
        let fixture = Fixture::new("reads-once.prun").await;
        let view = fixture.index.view();
        assert_eq!(fixture.rows(&view, 1234).await.expect("load"), [1234]);
        assert_eq!(fixture.rows(&view, 5000).await.expect("load"), [0_u64; 0]);
        fixture.store.delete(&fixture.path).await.expect("delete");
        assert_eq!(fixture.rows(&view, 1234).await.expect("cached"), [1234]);
    }

    /// Neither a missing nor a changed file is an empty answer, and the error
    /// names the run to let go of.
    #[tokio::test]
    async fn an_unreadable_file_is_an_error() {
        let fixture = Fixture::new("unreadable.prun").await;
        let view = fixture.index.view();
        let run = Arc::clone(view.paged_runs().next().expect("a run"));
        let bytes = fixture.store.get(&fixture.path).await.expect("get");
        let mut bytes = bytes.bytes().await.expect("bytes").to_vec();
        for byte in &mut bytes {
            *byte ^= 1;
        }
        fixture
            .store
            .put(&fixture.path, bytes.into())
            .await
            .expect("put");
        for _ in 0..2 {
            let Err(PageLoadError::Damaged { run: named, .. }) = fixture.rows(&view, 7).await
            else {
                panic!("the file is damaged, then gone");
            };
            assert!(Arc::ptr_eq(&named, &run));
            fixture.store.delete(&fixture.path).await.expect("delete");
        }
    }

    /// A file cut short is damaged, wherever the pages looked up are in it.
    #[tokio::test]
    async fn a_file_cut_short_is_damaged() {
        let directory = tempfile::tempdir().expect("directory");
        let local = object_store::local::LocalFileSystem::new_with_prefix(directory.path());
        let local: Arc<dyn ObjectStore> = Arc::new(local.expect("store"));
        for (name, store) in [
            (
                "memory.prun",
                Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
            ),
            ("local.prun", local),
        ] {
            let fixture = Fixture::stored_in(store, name).await;
            let view = fixture.index.view();
            let nothing = object_store::PutPayload::new();
            (fixture.store.put(&fixture.path, nothing).await).expect("put");
            let rows = fixture.rows(&view, 7).await;
            assert!(matches!(rows, Err(PageLoadError::Damaged { .. })), "{name}");
        }
    }

    /// What a lookup holds is what its pages take, read or cached.
    #[tokio::test]
    async fn a_lookup_is_charged_for_the_pages_it_holds() {
        let fixture = Fixture::new("charged.prun").await;
        let view = fixture.index.view();
        let keys = Arc::new(vec![encoded(7)]);
        for cached in [false, true] {
            let held = Arc::new(MemoryConsumer::new("lookup").register(&fixture.pool));
            let pages = load_pages(&fixture.account, &view, &keys, &held, usize::MAX);
            let pages = pages.await.expect("load");
            let taken: usize = (pages.values().flat_map(|run| run.values()))
                .map(|page| page.heap_bytes() + PAGE_OVERHEAD_BYTES)
                .sum();
            assert_eq!(held.size(), taken, "cached: {cached}");
        }
    }

    #[tokio::test]
    async fn a_full_pool_refuses_a_lookup() {
        let fixture = Fixture::new("refused.prun").await;
        let queries = MemoryConsumer::new("queries").register(&fixture.pool);
        queries.grow(64 << 20);
        let view = fixture.index.view();
        let refused = fixture.rows(&view, 7).await;
        assert!(matches!(refused, Err(PageLoadError::Refused)));
        assert_eq!(fixture.pool.reserved(), queries.size());
    }

    /// Two providers of one table: a file deleted by one is read by the
    /// other's views until the last of them is gone.
    #[tokio::test]
    async fn a_deleted_file_stays_until_its_last_reader_is_done() {
        let fixture = Fixture::new("shared.prun").await;
        let reopened = PagedRunFile::open(&fixture.store, &fixture.path, 0, &fixture.account);
        let view = fixture.index.view();
        PagedRunFile::delete(&fixture.store, &fixture.path).await;
        fixture.index.reconcile(&HashSet::new());
        drop(reopened);
        assert!(fixture.stored().await);
        assert_eq!(fixture.rows(&view, 42).await.expect("load"), [42]);
        drop(view);
        assert!(!fixture.stored().await);
    }

    /// A file no one asked to delete outlives its readers, and one no one
    /// reads is deleted at once.
    #[tokio::test]
    async fn only_unwanted_files_are_deleted() {
        let fixture = Fixture::new("kept.prun").await;
        fixture.index.reconcile(&HashSet::new());
        assert!(fixture.stored().await);
        PagedRunFile::delete(&fixture.store, &fixture.path).await;
        assert!(!fixture.stored().await);
    }

    #[test]
    fn near_pages_of_a_shared_file_are_read_together() {
        use super::{MERGED_GAP_BYTES as GAP, MERGED_READ_BYTES as MOST, PageId, merge_reads};
        let read = |pages: &[std::ops::Range<u64>]| -> Vec<_> {
            let pages = pages.iter().map(|page| (PageId::Keys(0), page.clone()));
            merge_reads(pages.collect())
                .into_iter()
                .map(|read| (read.ranges[0].clone(), read.pages.len()))
                .collect()
        };
        assert_eq!(read(&[]), []);
        assert_eq!(
            read(&[20..30, 0..10, 30 + GAP..40 + GAP]),
            [(0..40 + GAP, 3)]
        );
        assert_eq!(read(&[0..10, 11 + GAP..12 + GAP]).len(), 2, "too far apart");
        assert_eq!(read(&[0..10, 10..MOST]), [(0..MOST, 2)]);
        assert_eq!(read(&[0..10, 10..MOST + 1]).len(), 2, "too long");
        let long = 0..2 * MOST;
        assert_eq!(
            read(std::slice::from_ref(&long)),
            [(long, 1)],
            "one long page"
        );
    }
}
