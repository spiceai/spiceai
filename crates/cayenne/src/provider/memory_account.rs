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

//! Memory-pool accounting for Cayenne resident state that lives outside query execution.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use key_index::tiered::{Page, PageCache};
use parking_lot::Mutex as ParkingMutex;

use super::lookup_index::LookupIndexState;

/// The part of a memory pool that secondary indexes may hold: one over this.
/// An index is resident for the life of its table, and nothing evicts it, so
/// without a ceiling the indexes of a few large tables would leave queries no
/// memory at all.
const INDEX_POOL_SHARE: usize = 2;

/// The part of a memory pool that building secondary indexes may take: one over
/// this. A build needs several times the memory of the index it produces, so
/// under one ceiling with the resident indexes a compaction of a table whose
/// index fits could not index its output. With both ceilings reached, queries
/// keep a quarter of the pool.
const INDEX_BUILD_POOL_SHARE: usize = 4;

/// The longest a background build waits for the others of its pool.
const BACKGROUND_TURN_WAIT: Duration = Duration::from_secs(60);

/// The part of the indexes' share that cached pages of paged runs may take: one
/// over this, and never more than [`MAX_PAGE_CACHE_BYTES`].
const PAGE_CACHE_SHARE: usize = 4;

const MAX_PAGE_CACHE_BYTES: usize = 1 << 30;

/// The most the page cache's memory grows by at once.
const PAGE_CACHE_STEP_BYTES: usize = 8 << 20;

/// Bytes every table on one memory pool holds for one purpose, against the most
/// they may hold together.
struct Ceiling {
    limit: usize,
    held: AtomicUsize,
}

/// What the secondary indexes of every table on one memory pool may hold.
struct IndexCeilings {
    pool: Weak<dyn MemoryPool>,
    /// The indexes that can page out.
    pagers: ParkingMutex<Vec<Weak<LookupIndexState>>>,
    /// The indexes themselves.
    resident: Ceiling,
    /// The working memory of building them.
    building: Ceiling,
    /// Held by the one background build that is reading files back, so tables
    /// wait for the builds' memory instead of refusing each other.
    background_turn: Arc<tokio::sync::Mutex<()>>,
    /// The pages of paged runs kept in memory.
    pages: IndexPages,
}

/// The page cache of every table on one memory pool. It holds no memory until a
/// page is kept, and counts toward the indexes' share, which it gives back to
/// any index that needs it.
struct IndexPages {
    cache: PageCache,
    most: usize,
    /// What the cache may hold, which is its limit. Locked while either changes,
    /// so that the cache is never allowed more than is reserved.
    reserved: ParkingMutex<MemoryReservation>,
}

impl IndexPages {
    fn held(&self) -> usize {
        self.reserved.lock().size()
    }
}

/// A memory pool, and the ceilings of the tables on it.
type PoolCeilings = (Weak<dyn MemoryPool>, Weak<IndexCeilings>);

/// The ceilings of each live pool. The weak pool reference keeps the pool's
/// address from being reused while its entry is here.
static INDEX_CEILINGS: ParkingMutex<Vec<PoolCeilings>> = ParkingMutex::new(Vec::new());

impl IndexCeilings {
    /// The ceilings shared by every table on `pool`.
    fn of(pool: &Arc<dyn MemoryPool>) -> Arc<Self> {
        let mut ceilings = INDEX_CEILINGS.lock();
        ceilings.retain(|(_, ceiling)| ceiling.strong_count() > 0);
        if let Some(ceiling) = ceilings.iter().find_map(|(known, ceiling)| {
            std::ptr::addr_eq(known.as_ptr(), Arc::as_ptr(pool))
                .then(|| ceiling.upgrade())
                .flatten()
        }) {
            return ceiling;
        }
        let share = |parts: usize| match pool.memory_limit() {
            MemoryLimit::Finite(bytes) => bytes / parts,
            MemoryLimit::Infinite | MemoryLimit::Unknown => usize::MAX,
        };
        let most = (share(INDEX_POOL_SHARE) / PAGE_CACHE_SHARE).min(MAX_PAGE_CACHE_BYTES);
        let ceiling = Arc::new(Self {
            pool: Arc::downgrade(pool),
            pages: IndexPages {
                cache: PageCache::growing(0, most),
                most,
                reserved: ParkingMutex::new(
                    MemoryConsumer::new("cayenne_index_pages").register(pool),
                ),
            },
            resident: Ceiling::new(share(INDEX_POOL_SHARE)),
            building: Ceiling::new(share(INDEX_BUILD_POOL_SHARE)),
            background_turn: Arc::default(),
            pagers: ParkingMutex::new(Vec::new()),
        });
        ceilings.push((Arc::downgrade(pool), Arc::downgrade(&ceiling)));
        ceiling
    }

    /// Keeps a page that was read, with more memory for the cache when it is
    /// nearly full and both the pool and the indexes' share have it to give.
    fn keep_page(&self, page: &Arc<Page>) {
        let reserved = self.pages.reserved.lock();
        let held = reserved.size();
        if self.pages.cache.bytes() >= held / 4 * 3 {
            let step = PAGE_CACHE_STEP_BYTES.min(self.pages.most - held);
            if step > 0 && self.resident.try_take(step) {
                if reserved.try_grow(step).is_ok() {
                    self.pages.cache.resize(held + step);
                } else {
                    self.resident.give_back(step);
                }
            }
        }
        drop(reserved);
        self.pages.cache.insert(page);
    }

    /// Gives back the memory the cache no longer needs for the pages it has.
    fn release_pages(&self) {
        let reserved = self.pages.reserved.lock();
        let held = reserved.size();
        let wanted = (self.pages.cache.bytes() / 3 * 4).next_multiple_of(PAGE_CACHE_STEP_BYTES);
        if wanted < held {
            self.pages.cache.resize(wanted);
            reserved.shrink(held - wanted);
            self.resident.give_back(held - wanted);
        }
    }

    /// How many bytes the pool, which refused `growth`, lacks for it: as far as
    /// is known, when it has no limit or keeps some back.
    fn pool_missing(&self, growth: usize) -> usize {
        let known = self
            .pool
            .upgrade()
            .and_then(|pool| match pool.memory_limit() {
                MemoryLimit::Finite(limit) => {
                    let wanted = pool.reserved().saturating_add(growth);
                    Some(wanted.saturating_sub(limit)).filter(|missing| *missing > 0)
                }
                MemoryLimit::Infinite | MemoryLimit::Unknown => None,
            });
        known.unwrap_or_else(|| growth.min(self.pages.held()))
    }

    /// Takes `bytes` from the page cache for an index that was refused them, and
    /// returns whether it did: not when the cache has less, since the index would
    /// then be refused again.
    fn take_from_pages(&self, bytes: usize) -> bool {
        let reserved = self.pages.reserved.lock();
        let held = reserved.size();
        if bytes == 0 || bytes > held {
            return false;
        }
        self.pages.cache.resize(held - bytes);
        reserved.shrink(bytes);
        self.resident.give_back(bytes);
        true
    }
}

impl Ceiling {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            held: AtomicUsize::new(0),
        }
    }

    /// Takes `bytes` of the ceiling, or nothing when they do not fit.
    fn try_take(&self, bytes: usize) -> bool {
        self.held
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_add(bytes).filter(|held| *held <= self.limit)
            })
            .is_ok()
    }

    /// How far past the ceiling `bytes` more would go.
    fn missing(&self, bytes: usize) -> usize {
        (self.held.load(Ordering::Acquire).saturating_add(bytes)).saturating_sub(self.limit)
    }

    fn give_back(&self, bytes: usize) {
        self.held.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// Per-table accounting of Cayenne's long-lived resident state (outside query-
/// operator reservations): the PK keyset and deletion indexes, registered
/// against the `DataFusion` [`MemoryPool`] that
/// `runtime.query.memory_limit` controls. Before this reservation, that state
/// was invisible to the pool, so queries planned against the full budget while
/// the process drifted toward OOM. With the state registered, the pool reflects
/// real Cayenne usage, so the query path sees the *actually available* budget
/// and fails fast (`ResourcesExhausted`) instead of over-committing the host.
///
/// Accounting is intentionally **infallible** (`resize`, which over-commits the
/// `GreedyMemoryPool` rather than erroring): a deletion index can never be
/// silently dropped to fit a budget (that would resurrect deleted rows), so the
/// real bound on deletions is compaction, and the real bound on the keyset is
/// its memory-derived `pk_keyset_cache_max_bytes` cap with bloom fallback. The
/// reservation's job here is visibility + correct cross-consumer back-pressure,
/// not to gate Cayenne's own growth.
pub(crate) struct CayenneMemoryAccount {
    /// The reservation and the three component figures it is computed from, under
    /// one lock.
    ///
    /// The components are not independent of the reservation — the reservation
    /// *is* their sum, and their agreement is the whole diagnosis (see
    /// [`Self::snapshot`]). Published from separate atomics, a sampler could pair
    /// one write's components with another write's total and report an accounting
    /// gap that does not exist, and a mutation that computed its total before a
    /// concurrent one could resize the pool back down to a stale figure. Every
    /// mutation already had to take this lock to resize, so holding the
    /// components here costs no extra acquisition.
    state: ParkingMutex<AccountState>,
    /// What the secondary indexes of every table on this pool may hold.
    index_ceilings: Arc<IndexCeilings>,
    /// The pool's limit, when it has one.
    pool_limit: Option<usize>,
}

struct AccountState {
    reservation: MemoryReservation,
    keyset_bytes: usize,
    deletion_bytes: usize,
    cold_existence_bytes: usize,
    lookup_index_bytes: usize,
}

impl AccountState {
    fn resize_to_total(&mut self) {
        let total = self
            .keyset_bytes
            .saturating_add(self.deletion_bytes)
            .saturating_add(self.cold_existence_bytes)
            .saturating_add(self.lookup_index_bytes);
        // `resize` is infallible (over-commits the greedy pool). See the
        // `CayenneMemoryAccount` docstring for why deletions must never
        // fail-to-fit.
        self.reservation.resize(total);
    }
}

/// A coherent read of one table's accounting: the components Cayenne
/// computed, and the total that reached the `DataFusion` pool. Every figure is
/// bytes.
pub(crate) struct MemoryAccountSnapshot {
    /// The PK keyset — an exact keyset or the bloom that replaced it.
    pub keyset: usize,
    /// Deletion and insert-record indexes.
    pub deletion_index: usize,
    /// The cold-tier PK existence view.
    pub cold_existence: usize,
    /// The point-lookup index.
    pub lookup_index: usize,
    /// What the `DataFusion` pool reservation actually holds — the sum of the
    /// components above as of this same read.
    pub reserved: usize,
}

impl CayenneMemoryAccount {
    #[must_use]
    pub(crate) fn new(table_id: &str, pool: &Arc<dyn MemoryPool>) -> Self {
        Self {
            state: ParkingMutex::new(AccountState {
                reservation: MemoryConsumer::new(format!("cayenne:{table_id}")).register(pool),
                keyset_bytes: 0,
                deletion_bytes: 0,
                cold_existence_bytes: 0,
                lookup_index_bytes: 0,
            }),
            index_ceilings: IndexCeilings::of(pool),
            pool_limit: match pool.memory_limit() {
                MemoryLimit::Finite(limit) => Some(limit),
                MemoryLimit::Infinite | MemoryLimit::Unknown => None,
            },
        }
    }

    /// The limit of the pool this account reserves from, when it has one: what
    /// background work sizes its share of the pool by.
    #[must_use]
    pub(crate) fn pool_limit(&self) -> Option<usize> {
        self.pool_limit
    }

    /// Account the resident bytes of the PK keyset (exact keyset or bloom).
    pub(crate) fn set_keyset_bytes(&self, bytes: usize) {
        let previous = {
            let mut state = self.state.lock();
            let previous = std::mem::replace(&mut state.keyset_bytes, bytes);
            state.resize_to_total();
            previous
        };
        // The fleet delta is applied off this lock: it is a saturating add/sub on
        // a process-global counter, so concurrent transitions of this table
        // compose in any order, and taking a second lock inside the first buys
        // nothing.
        //
        // Keep this table's share of the process-global keyset ceiling in step,
        // as a delta. Residency is recomputed and republished here on every
        // change, so one place can hold the fleet figure honest.
        if bytes > previous {
            let growth = (bytes - previous) as u64;
            // Record it even if it does not fit: the clamp in
            // `effective_pk_keyset_budget` is what prevents growth, and once the
            // bytes EXIST, hiding them would let siblings over-commit against
            // headroom that is not there.
            //
            // This is a publication, not an admission — the caller already grew.
            // Two tables can read the same headroom, both grow into it, and the
            // second land here with nothing left, so the aggregate can exceed
            // the ceiling by what was in flight between the two. See
            // `try_reserve_keyset_bytes` for why that is the intended trade and
            // what bounds the overshoot.
            if !super::pk_keyset_budget::try_reserve_keyset_bytes(growth) {
                super::pk_keyset_budget::force_reserve_keyset_bytes(growth);
            }
        } else if previous > bytes {
            super::pk_keyset_budget::release_keyset_bytes((previous - bytes) as u64);
        }
    }

    /// Account the resident bytes of deletion + insert-record indexes (deleted
    /// keys, insert records, and position deletion vectors). Reset to 0 at
    /// compaction.
    pub(crate) fn set_deletion_bytes(&self, bytes: usize) {
        let mut state = self.state.lock();
        state.deletion_bytes = bytes;
        state.resize_to_total();
    }

    /// Account the resident bytes of the cold-tier PK existence view (the
    /// per-cold-file bloom union). Reset to 0 whenever the view is cleared.
    pub(crate) fn set_cold_existence_bytes(&self, bytes: usize) {
        let mut state = self.state.lock();
        state.cold_existence_bytes = bytes;
        state.resize_to_total();
    }

    /// Reserves `bytes` of secondary-index memory in this table's account, or
    /// `None` when the pool cannot fit them, or when every table's indexes would
    /// then hold more than their share of it ([`INDEX_POOL_SHARE`]).
    ///
    /// Unlike every other component this one is admitted, not just published:
    /// an index is always safe to go without — a lookup that has none scans — so
    /// when queries already hold the pool, the index is what gives way. The bytes
    /// stay reserved until the returned reservation is dropped, which is when the
    /// index itself is dropped, so a replaced, stale or abandoned index can never
    /// leave its bytes behind.
    pub(crate) fn try_reserve_lookup_index(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Option<LookupIndexReservation> {
        let mut reservation = LookupIndexReservation {
            account: Arc::clone(self),
            bytes: 0,
            resident: 0,
            overlap: 0,
        };
        reservation.try_resize(bytes).then_some(reservation)
    }

    /// [`Self::try_reserve_lookup_index`] for the run a merge makes, which is held
    /// beside the runs it replaces until it is published: once the indexes' share is
    /// used up, it counts toward the builds' share.
    pub(crate) fn try_reserve_index_merge(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Option<LookupIndexReservation> {
        self.try_reserve_lookup_index(bytes).or_else(|| {
            let mut reservation = self.try_reserve_lookup_index(0)?;
            reservation
                .try_resize_overlapping(bytes)
                .then_some(reservation)
        })
    }

    /// Whether the secondary indexes of this account's pool hold three quarters
    /// of their share or more, without the pages cached for them.
    pub(crate) fn indexes_nearly_full(&self) -> bool {
        let ceilings = &self.index_ceilings;
        let pages = ceilings.pages.held();
        let held = ceilings.resident.held.load(Ordering::Acquire);
        held.saturating_sub(pages) >= ceilings.resident.limit / 4 * 3
    }

    /// What the index builds of every table on this account's pool may hold.
    pub(crate) fn index_build_bytes(&self) -> usize {
        self.index_ceilings.building.limit
    }

    /// Adds an index that can page out to those [`Self::page_out_others`] asks.
    pub(crate) fn pages_out(&self, index: &Arc<LookupIndexState>) {
        let mut pagers = self.index_ceilings.pagers.lock();
        pagers.retain(|pager| pager.strong_count() > 0);
        pagers.push(Arc::downgrade(index));
    }

    /// Lets every index on this account's pool page out where it is due, after
    /// one of them had no room: one that is not used does not look by itself.
    pub(crate) fn page_out_others(&self) {
        let pagers = self.index_ceilings.pagers.lock().clone();
        if pagers.is_empty() {
            return;
        }
        // The caller may hold locks of its index.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                for index in pagers.iter().filter_map(Weak::upgrade) {
                    index.page_out_if_due();
                }
            });
        }
    }

    /// The cached pages of every table on this account's pool.
    pub(crate) fn index_pages(&self) -> &PageCache {
        &self.index_ceilings.pages.cache
    }

    /// Keeps a page that was read in [`Self::index_pages`], as far as memory
    /// allows.
    pub(crate) fn keep_index_page(&self, page: &Arc<Page>) {
        self.index_ceilings.keep_page(page);
    }

    /// Gives back the memory that [`Self::index_pages`] holds and does not need,
    /// after a table's pages were let go of.
    pub(crate) fn release_index_pages(&self) {
        self.index_ceilings.release_pages();
    }

    /// Working memory for building a secondary index of `table_name`, charged to
    /// `pool`, this account's pool, and to the builds' share of it
    /// ([`INDEX_BUILD_POOL_SHARE`]). It holds nothing yet.
    pub(crate) fn index_build_reservation(
        &self,
        table_name: &str,
        pool: &Arc<dyn MemoryPool>,
    ) -> IndexBuildReservation {
        IndexBuildReservation {
            reservation: MemoryConsumer::new(format!("cayenne_index_build:{table_name}"))
                .register(pool),
            ceilings: Arc::clone(&self.index_ceilings),
        }
    }

    /// Waits for this table's turn to build in the background, which lasts until
    /// the guard is dropped. `None` when another table has held it for
    /// [`BACKGROUND_TURN_WAIT`], reading from a store that stalls, say: this build
    /// then goes ahead beside it, within the same ceiling.
    pub(crate) async fn background_build_turn(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let turn = Arc::clone(&self.index_ceilings.background_turn).lock_owned();
        tokio::time::timeout(BACKGROUND_TURN_WAIT, turn).await.ok()
    }

    /// The working memory a background build should not go past by adding a file:
    /// half of the builds' share, so that writes can index their own files.
    pub(crate) fn background_build_bytes(&self) -> usize {
        self.index_ceilings.building.limit / 2
    }

    /// Current total reserved bytes (keyset + deletions + cold existence +
    /// lookup index). For observability and tests.
    #[must_use]
    pub(crate) fn reserved_bytes(&self) -> usize {
        self.state.lock().reservation.size()
    }

    /// The components and the reservation, read together.
    ///
    /// Both halves are published because their relationship is the diagnosis,
    /// not either one alone. The components are what Cayenne *computed*;
    /// `reserved_bytes` is what actually reached the `DataFusion` pool. Equal
    /// means the accounting lands, and a resident-memory figure far above the
    /// pool is then off-pool structures. Components far above the reservation
    /// means the accounting itself is not landing — and no single gauge can tell
    /// those two apart, which is why they must come from one read rather than
    /// two.
    #[must_use]
    pub(crate) fn snapshot(&self) -> MemoryAccountSnapshot {
        let state = self.state.lock();
        MemoryAccountSnapshot {
            keyset: state.keyset_bytes,
            deletion_index: state.deletion_bytes,
            cold_existence: state.cold_existence_bytes,
            lookup_index: state.lookup_index_bytes,
            reserved: state.reservation.size(),
        }
    }
}

/// Working memory of one secondary-index build, released when dropped. See
/// [`CayenneMemoryAccount::index_build_reservation`].
pub(crate) struct IndexBuildReservation {
    reservation: MemoryReservation,
    ceilings: Arc<IndexCeilings>,
}

impl IndexBuildReservation {
    /// Changes the reservation to `bytes`. Returns `false`, keeping what it held,
    /// when the pool or the builds' share of it cannot fit the growth; shrinking
    /// always succeeds.
    #[must_use]
    pub(crate) fn try_resize(&mut self, bytes: usize) -> bool {
        let held = self.reservation.size();
        if bytes <= held {
            self.shrink_to(bytes);
            return true;
        }
        if !self.ceilings.building.try_take(bytes - held) {
            return false;
        }
        let growth = bytes - held;
        if self.reservation.try_grow(growth).is_err() {
            let missing = self.ceilings.pool_missing(growth);
            if !self.ceilings.take_from_pages(missing) || self.reservation.try_grow(growth).is_err()
            {
                self.ceilings.building.give_back(growth);
                return false;
            }
        }
        true
    }

    /// Gives back what it holds past `bytes`.
    pub(crate) fn shrink_to(&mut self, bytes: usize) {
        let excess = self.reservation.size().saturating_sub(bytes);
        self.reservation.shrink(excess);
        self.ceilings.building.give_back(excess);
    }

    pub(crate) fn free(&mut self) {
        self.ceilings.building.give_back(self.reservation.free());
    }

    /// What it holds as a reservation of the pool alone.
    pub(crate) fn into_pool_reservation(mut self) -> MemoryReservation {
        let reservation = self.reservation.take();
        self.ceilings.building.give_back(reservation.size());
        reservation
    }

    /// Moves what it holds to a reservation of its own, leaving this one empty.
    pub(crate) fn take(&mut self) -> Self {
        Self {
            reservation: self.reservation.take(),
            ceilings: Arc::clone(&self.ceilings),
        }
    }
}

impl Drop for IndexBuildReservation {
    fn drop(&mut self) {
        self.free();
    }
}

/// Secondary-index bytes held in a table's account, released when dropped. See
/// [`CayenneMemoryAccount::try_reserve_lookup_index`].
pub(crate) struct LookupIndexReservation {
    account: Arc<CayenneMemoryAccount>,
    bytes: usize,
    /// How many of `bytes` count toward the indexes' share of the pool.
    resident: usize,
    /// How many of `bytes` count toward the builds' share of it.
    overlap: usize,
}

impl LookupIndexReservation {
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Transfers already admitted bytes without returning them to the pool.
    pub(crate) fn absorb(&mut self, mut other: Self) -> Result<(), Self> {
        if !Arc::ptr_eq(&self.account, &other.account) {
            return Err(other);
        }
        let Some(bytes) = self.bytes.checked_add(other.bytes) else {
            return Err(other);
        };
        self.bytes = bytes;
        self.resident += other.resident;
        self.overlap += other.overlap;
        other.bytes = 0;
        other.resident = 0;
        other.overlap = 0;
        Ok(())
    }

    /// The part of it that counts toward the indexes' share of the pool.
    pub(crate) fn resident(&self) -> usize {
        self.resident
    }

    /// The part of it that only the pool bounds.
    pub(crate) fn scratch(&self) -> usize {
        self.bytes - self.resident
    }

    /// Changes the reservation to `bytes`, all of them the index's own. Returns
    /// `false`, keeping what it held, when the pool or the indexes' share of it
    /// cannot fit the growth; shrinking always succeeds.
    pub(crate) fn try_resize(&mut self, bytes: usize) -> bool {
        self.try_resize_with_scratch(bytes, 0)
    }

    /// [`Self::try_resize`] to `resident` bytes of index and `scratch` bytes of
    /// memory needed only while it loads, which do not count toward the indexes'
    /// share: an index within its share must be able to load again.
    pub(crate) fn try_resize_with_scratch(&mut self, resident: usize, scratch: usize) -> bool {
        self.try_set(resident, 0, scratch)
    }

    /// [`Self::try_resize`] to `bytes` of index, of which those past what already
    /// counts toward the indexes' share count toward the builds' share. For an index
    /// that briefly holds the runs of a rewrite beside those of the files it
    /// replaces: whatever such rewrites add, indexes and builds together leave
    /// queries a quarter of the pool.
    pub(crate) fn try_resize_overlapping(&mut self, bytes: usize) -> bool {
        let resident = self.resident.min(bytes);
        self.try_set(resident, bytes - resident, 0)
    }

    /// Sets the three parts, taking memory back from cached pages when that is
    /// what they lack.
    fn try_set(&mut self, resident: usize, overlap: usize, scratch: usize) -> bool {
        if self.try_set_once(resident, overlap, scratch) {
            return true;
        }
        let ceilings = Arc::clone(&self.account.index_ceilings);
        let growth = resident.saturating_sub(self.resident);
        let over = ceilings.resident.missing(growth);
        if over > 0 {
            if !ceilings.take_from_pages(over) {
                return false;
            }
            if self.try_set_once(resident, overlap, scratch) {
                return true;
            }
        }
        if ceilings
            .building
            .missing(overlap.saturating_sub(self.overlap))
            > 0
        {
            return false;
        }
        // Within both shares, so it is the pool that has no room.
        let bytes = resident.saturating_add(overlap).saturating_add(scratch);
        let missing = ceilings.pool_missing(bytes.saturating_sub(self.bytes));
        ceilings.take_from_pages(missing) && self.try_set_once(resident, overlap, scratch)
    }

    fn try_set_once(&mut self, resident: usize, overlap: usize, scratch: usize) -> bool {
        let Some(scratch) = overlap.checked_add(scratch) else {
            return false;
        };
        let Some(bytes) = resident.checked_add(scratch) else {
            return false;
        };
        let mut state = self.account.state.lock();
        let Some(lookup_index_bytes) = state
            .lookup_index_bytes
            .saturating_sub(self.bytes)
            .checked_add(bytes)
        else {
            return false;
        };
        let ceiling = &self.account.index_ceilings.resident;
        let building = &self.account.index_ceilings.building;
        let growth = resident.saturating_sub(self.resident);
        if growth > 0 && !ceiling.try_take(growth) {
            return false;
        }
        let overlap_growth = overlap.saturating_sub(self.overlap);
        if overlap_growth > 0 && !building.try_take(overlap_growth) {
            ceiling.give_back(growth);
            return false;
        }
        if bytes > self.bytes {
            let total = state
                .keyset_bytes
                .saturating_add(state.deletion_bytes)
                .saturating_add(state.cold_existence_bytes)
                .saturating_add(lookup_index_bytes);
            if state.reservation.try_resize(total).is_err() {
                ceiling.give_back(growth);
                building.give_back(overlap_growth);
                return false;
            }
            state.lookup_index_bytes = lookup_index_bytes;
        } else {
            state.lookup_index_bytes = lookup_index_bytes;
            state.resize_to_total();
        }
        ceiling.give_back(self.resident.saturating_sub(resident));
        building.give_back(self.overlap.saturating_sub(overlap));
        self.bytes = bytes;
        self.resident = resident;
        self.overlap = overlap;
        true
    }
}

impl std::fmt::Debug for LookupIndexReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LookupIndexReservation")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl Drop for LookupIndexReservation {
    fn drop(&mut self) {
        let mut state = self.account.state.lock();
        state.lookup_index_bytes = state.lookup_index_bytes.saturating_sub(self.bytes);
        state.resize_to_total();
        self.account
            .index_ceilings
            .resident
            .give_back(self.resident);
        self.account.index_ceilings.building.give_back(self.overlap);
    }
}

impl Drop for CayenneMemoryAccount {
    /// Return this table's share of the process-global keyset ceiling.
    ///
    /// Without this a dropped table's share is never released, so a pod that
    /// creates and drops tables — a re-registration, a schema evolution, a test
    /// harness building providers in a loop — walks the fleet budget down until
    /// every surviving table is refused and falls back to a bloom, with no
    /// memory actually in use. The `MemoryReservation` beside it already frees
    /// itself on drop; this gives the fleet budget the same property.
    fn drop(&mut self) {
        let held = self.state.get_mut().keyset_bytes;
        if held > 0 {
            super::pk_keyset_budget::release_keyset_bytes(held as u64);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use datafusion::execution::memory_pool::GreedyMemoryPool;

    #[test]
    fn lookup_index_reservation_resizes_within_the_pool() {
        // An unstated limit sets no ceiling, so only the pool refuses here.
        let pool: Arc<dyn MemoryPool> = Arc::new(UnstatedLimit(GreedyMemoryPool::new(1000)));
        let account = Arc::new(CayenneMemoryAccount::new("resize", &pool));
        account.set_keyset_bytes(100);
        let mut reservation = account
            .try_reserve_lookup_index(200)
            .expect("fits the pool");
        assert!(reservation.try_resize(900), "grows up to the pool");
        assert_eq!(pool.reserved(), 1000);
        assert!(!reservation.try_resize(901), "refused past the pool");
        assert_eq!(
            reservation.bytes(),
            900,
            "a refused resize keeps what it held"
        );
        assert_eq!(pool.reserved(), 1000);
        assert!(reservation.try_resize(50), "shrinking always succeeds");
        assert_eq!(pool.reserved(), 150);
        drop(reservation);
        assert_eq!(pool.reserved(), 100);
    }

    /// Rewrites of two tables at once: what their indexes hold past the indexes' share
    /// takes from the builds' share, so a quarter of the pool stays free of both.
    #[test]
    fn overlapping_indexes_and_builds_leave_a_quarter_of_the_pool() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1000));
        let a = Arc::new(CayenneMemoryAccount::new("a", &pool));
        let b = Arc::new(CayenneMemoryAccount::new("b", &pool));
        let mut one = a.try_reserve_lookup_index(300).expect("fits the share");
        let mut two = b.try_reserve_lookup_index(200).expect("fits the share");
        assert!(!one.try_resize(301), "the indexes' share is used up");
        let merge = a.try_reserve_index_merge(250).expect("the builds' share");
        assert_eq!((merge.resident(), pool.reserved()), (0, 750));
        assert!(
            b.try_reserve_index_merge(1).is_none(),
            "both shares are used"
        );
        drop(merge);
        assert!(one.try_resize_overlapping(450));
        assert!(!two.try_resize_overlapping(301), "150 of 250 are taken");
        assert!(two.try_resize_overlapping(300));
        assert_eq!((one.resident(), two.resident()), (300, 200));
        assert_eq!(pool.reserved(), 750);
        let mut build = a.index_build_reservation("a", &pool);
        assert!(!build.try_resize(1), "the builds' share is used up too");
        assert!(one.try_resize(250), "the replaced files' runs are retired");
        assert!(build.try_resize(150));
        assert!(two.try_resize(250), "and what overlapped fits the share");
        assert!(build.try_resize(250));
        drop((one, two, build));
        assert_eq!(pool.reserved(), 0);
        assert!(b.try_reserve_lookup_index(500).is_some());
        assert!(a.index_build_reservation("a", &pool).try_resize(250));
    }

    /// A table whose build never ends does not keep the others of its pool waiting.
    #[tokio::test(start_paused = true)]
    async fn a_held_build_turn_delays_other_tables_for_a_bounded_time() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1000));
        let a = CayenneMemoryAccount::new("a", &pool);
        let b = CayenneMemoryAccount::new("b", &pool);
        let stalled = a.background_build_turn().await;
        assert!(stalled.is_some());
        let waiting = tokio::time::Instant::now();
        assert!(b.background_build_turn().await.is_none());
        assert_eq!(waiting.elapsed(), BACKGROUND_TURN_WAIT);
        drop(stalled);
        assert!(b.background_build_turn().await.is_some());
    }

    /// A pool that does not say how large it is.
    #[derive(Debug)]
    struct UnstatedLimit(GreedyMemoryPool);

    impl std::fmt::Display for UnstatedLimit {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            self.0.fmt(f)
        }
    }

    impl MemoryPool for UnstatedLimit {
        fn name(&self) -> &'static str {
            "unstated"
        }
        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.0.grow(reservation, additional);
        }
        fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
            self.0.shrink(reservation, shrink);
        }
        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> datafusion_common::Result<()> {
            self.0.try_grow(reservation, additional)
        }
        fn reserved(&self) -> usize {
            self.0.reserved()
        }
    }

    fn page(at: i64) -> Arc<Page> {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow_schema::DataType;
        use key_index::{KeyEncoder, KeyField, tiered::PageId, tiered::RunBuilder};

        let field = KeyField::new(DataType::Int64, false);
        let encoder = KeyEncoder::new(vec![field]).expect("encoder");
        let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(at..at + 512));
        let mut builder = RunBuilder::new(encoder);
        builder.add_batch("f", 0, &[keys]).expect("add");
        let run = builder.finish().expect("finish");
        let (paged, file) = run.write_paged(1, Vec::new()).expect("write");
        let bytes = paged.page_bytes(PageId::Keys(0)).expect("a page");
        let at = |offset| usize::try_from(offset).expect("fits");
        let bytes = &file[at(bytes.start)..at(bytes.end)];
        Arc::new(paged.decode_page(PageId::Keys(0), bytes).expect("intact"))
    }

    /// Two tables on one pool share its cached pages, which count toward the
    /// indexes' share and give way to an index of either table.
    #[test]
    fn cached_pages_give_way_to_indexes() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let a = Arc::new(CayenneMemoryAccount::new("a", &pool));
        let b = Arc::new(CayenneMemoryAccount::new("b", &pool));
        assert_eq!(pool.reserved(), 0, "nothing until a page is kept");
        for at in 0..200 {
            a.keep_index_page(&page(at));
            assert!(b.index_pages().bytes() <= pool.reserved());
        }
        let most = (1 << 19) / PAGE_CACHE_SHARE;
        assert_eq!(pool.reserved(), most, "a pool smaller than one step");
        assert!(a.index_pages().bytes() > most / 2);

        let held = b.try_reserve_lookup_index((1 << 19) - most / 2);
        assert!(held.is_some(), "half of the pages' memory is enough");
        assert_eq!(pool.reserved(), 1 << 19);
        assert!(a.index_pages().bytes() <= most / 2);
        assert!(a.try_reserve_lookup_index(1 << 19).is_none());
        assert_eq!(
            pool.reserved(),
            1 << 19,
            "the rest is kept: it is not enough"
        );
    }

    /// Memory that queries took is made up for by cached pages too, and a full
    /// pool keeps none.
    #[test]
    fn cached_pages_give_way_when_the_pool_is_full() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let account = Arc::new(CayenneMemoryAccount::new("a", &pool));
        let queries = MemoryConsumer::new("queries").register(&pool);
        queries.grow(1 << 20);
        account.keep_index_page(&page(0));
        assert_eq!(account.index_pages().bytes(), 0);
        queries.shrink(1 << 18);
        account.keep_index_page(&page(0));
        assert!(account.index_pages().bytes() > 0);
        queries.grow((1 << 20) - pool.reserved());

        let index = account.try_reserve_lookup_index(1 << 10);
        assert!(index.is_some());
        assert_eq!(pool.reserved(), 1 << 20);
        drop(index);
        drop(account);
        assert_eq!(pool.reserved(), queries.size(), "all of it given back");
    }

    /// Tables on one pool share the ceiling, whichever of them holds the bytes;
    /// a table on another pool has a ceiling of its own.
    #[test]
    fn indexes_on_one_pool_share_half_of_it() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1000));
        let other: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1000));
        let a = Arc::new(CayenneMemoryAccount::new("a", &pool));
        let b = Arc::new(CayenneMemoryAccount::new("b", &pool));
        let apart = Arc::new(CayenneMemoryAccount::new("apart", &other));

        let mut held = a.try_reserve_lookup_index(300).expect("within the share");
        assert!(b.try_reserve_lookup_index(201).is_none(), "501 of 500");
        let beside = b.try_reserve_lookup_index(200).expect("exactly the share");
        assert!(!held.try_resize(301), "growth is refused too");
        assert_eq!((held.bytes(), pool.reserved()), (300, 500));
        assert!(
            apart.try_reserve_lookup_index(500).is_some(),
            "another pool's indexes do not count"
        );

        assert!(held.try_resize(100), "shrinking gives its bytes back");
        assert!(b.try_reserve_lookup_index(200).is_some());
        drop(held);
        drop(beside);
        // Keysets and queries are not held to the ceiling, and a pool they fill
        // refuses the index without using any of it up.
        a.set_keyset_bytes(900);
        assert!(
            b.try_reserve_lookup_index(200).is_none(),
            "the pool is full"
        );
        a.set_keyset_bytes(0);
        assert!(
            b.try_reserve_lookup_index(500).is_some(),
            "everything given back, the whole share is free"
        );
    }

    /// Memory needed only while an index loads is the pool's to bound, so an index
    /// that fills its share can load again.
    #[test]
    fn load_scratch_does_not_count_toward_the_indexes_share() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1000));
        let account = Arc::new(CayenneMemoryAccount::new("load", &pool));
        let mut one = account.try_reserve_lookup_index(0).expect("nothing yet");
        assert!(one.try_resize_with_scratch(0, 900), "decoding");
        assert!(!one.try_resize_with_scratch(0, 1001), "past the pool");
        assert!(!one.try_resize_with_scratch(501, 0), "past the share");
        assert_eq!(
            (one.bytes(), pool.reserved()),
            (900, 900),
            "kept on refusal"
        );
        assert!(one.try_resize_with_scratch(300, 100));
        let mut two = account.try_reserve_lookup_index(0).expect("nothing yet");
        assert!(!two.try_resize_with_scratch(201, 0));
        assert!(two.try_resize_with_scratch(200, 50));
        one.absorb(two).expect("one account");
        assert_eq!((one.resident(), one.scratch()), (500, 150));
        assert!(one.try_resize(500), "settled");
        assert_eq!(pool.reserved(), 500);
        assert!(account.try_reserve_lookup_index(1).is_none());
        drop(one);
        assert_eq!(pool.reserved(), 0);
        assert!(account.try_reserve_lookup_index(500).is_some());
    }

    /// Builds have a ceiling apart from the indexes they produce, shared by every
    /// table on the pool, and every way a reservation ends gives its bytes back.
    #[test]
    fn index_builds_on_one_pool_share_a_quarter_of_it() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1000));
        let a = Arc::new(CayenneMemoryAccount::new("a", &pool));
        let b = CayenneMemoryAccount::new("b", &pool);
        let _index = a.try_reserve_lookup_index(500).expect("the indexes' share");

        let mut one = a.index_build_reservation("a", &pool);
        let mut two = b.index_build_reservation("b", &pool);
        assert!(one.try_resize(150));
        assert!(!two.try_resize(101), "251 of 250");
        assert!(two.try_resize(100), "exactly the share");
        assert!(!one.try_resize(151));
        assert_eq!(pool.reserved(), 750, "a quarter is left to queries");

        assert!(two.try_resize(40), "shrinking gives its bytes back");
        let mut moved = one.take();
        drop(one);
        assert!(moved.try_resize(210), "taking moves the bytes");
        moved.free();
        assert_eq!(pool.reserved(), 540);
        drop(two);
        assert!(moved.try_resize(250), "everything given back");
        let upload = moved.take().into_pool_reservation();
        assert_eq!(upload.size(), 250);
        assert!(moved.try_resize(200), "an upload is the pool's to bound");
        drop(upload);
        assert!(moved.try_resize(0));

        // A pool that others fill refuses without using up the share.
        a.set_keyset_bytes(400);
        assert!(!moved.try_resize(101), "the pool is full");
        a.set_keyset_bytes(0);
        assert!(moved.try_resize(250));
    }

    #[test]
    fn snapshot_components_always_sum_to_the_reservation() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let account = CayenneMemoryAccount::new("coherence", &pool);

        for (keyset, deletion, cold) in [(0, 0, 0), (400, 0, 0), (400, 600, 0), (7, 600, 90)] {
            account.set_keyset_bytes(keyset);
            account.set_deletion_bytes(deletion);
            account.set_cold_existence_bytes(cold);

            let snapshot = account.snapshot();
            assert_eq!(
                snapshot.keyset + snapshot.deletion_index + snapshot.cold_existence,
                snapshot.reserved,
                "a snapshot's components and its reservation must agree, or the \
                 gap between them reads as an accounting bug that is not there"
            );
        }
    }

    #[test]
    fn cayenne_memory_account_tracks_keyset_and_deletions() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let account = CayenneMemoryAccount::new("test_table", &pool);
        assert_eq!(account.reserved_bytes(), 0);

        account.set_keyset_bytes(400);
        assert_eq!(account.reserved_bytes(), 400);
        assert_eq!(
            pool.reserved(),
            400,
            "the keyset reservation reaches the pool"
        );

        account.set_deletion_bytes(600);
        assert_eq!(
            account.reserved_bytes(),
            1000,
            "the reservation is keyset + deletion bytes"
        );
        assert_eq!(pool.reserved(), 1000);

        // A keyset shrink (e.g. an exact->bloom downgrade) leaves the deletion
        // accounting intact.
        account.set_keyset_bytes(50);
        assert_eq!(account.reserved_bytes(), 650);

        // The cold-tier existence view adds on top of both.
        account.set_cold_existence_bytes(100);
        assert_eq!(account.reserved_bytes(), 750);

        // Compaction clears the deletions; clearing the rest releases all.
        account.set_deletion_bytes(0);
        assert_eq!(account.reserved_bytes(), 150);
        account.set_cold_existence_bytes(0);
        assert_eq!(account.reserved_bytes(), 50);
        account.set_keyset_bytes(0);
        assert_eq!(account.reserved_bytes(), 0);
        assert_eq!(pool.reserved(), 0, "all reservation is released");
    }

    #[test]
    fn cayenne_memory_account_overcommits_a_tight_pool() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let account = CayenneMemoryAccount::new("tight", &pool);
        account.set_deletion_bytes(10_000);
        assert_eq!(account.reserved_bytes(), 10_000);
        assert!(
            pool.reserved() >= 10_000,
            "Cayenne over-commit must be visible in the pool's reserved total"
        );
    }
}
