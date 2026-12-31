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

//! The store the predicate cache and the per-file aggregate cache each keep
//! their entries in: one per process for each cache, under a byte budget,
//! evicting the least recently used entry first.
//!
//! Every file open looks its file up under the store's lock, so the store
//! indexes its entries by table and file: retiring a file's names or dropping
//! a table touches only that table's entries, however many the store holds.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::Hash;
use std::sync::Arc;

/// What a store needs to know of an entry's key.
pub(crate) trait StoreKey: Clone + Eq + Hash {
    /// The table the entry belongs to.
    fn table(&self) -> u64;
    /// The name of the data file the entry describes.
    fn file(&self) -> &Arc<str>;
    /// Count only entries displaced by the budget, not table drops or replacements.
    fn record_eviction() {}
}

/// Where a store's clock starts. Uses count up from here; an entry not used
/// since it was kept or demoted has a tick below it.
const CLOCK_START: u64 = 1 << 62;

/// Where the ticks of unused entries start: a demoted entry takes a tick below
/// every other (see [`Store::demote_files`]), counting down from here, and one
/// kept unused (see [`Store::insert_unused`]) a tick counting up from here.
const UNUSED_START: u64 = 1 << 61;

struct StoreEntry<V> {
    value: V,
    bytes: usize,
    last_used: u64,
}

/// Entries under a byte budget, evicted least recently used first.
pub(crate) struct Store<K, V> {
    budget: usize,
    bytes: usize,
    clock: u64,
    /// The tick the last demoted entry took; every other tick is above it.
    front: u64,
    /// The tick the last entry kept unused took.
    unused: u64,
    entries: HashMap<K, StoreEntry<V>>,
    /// `last_used` → key, oldest first.
    recency: BTreeMap<u64, K>,
    /// Table → file name → the keys of that file's entries.
    files: HashMap<u64, HashMap<Arc<str>, HashSet<K>>>,
}

impl<K: StoreKey, V: Clone> Store<K, V> {
    pub(crate) fn new(budget: usize) -> Self {
        Self {
            budget,
            bytes: 0,
            clock: CLOCK_START,
            front: UNUSED_START,
            unused: UNUSED_START,
            entries: HashMap::new(),
            recency: BTreeMap::new(),
            files: HashMap::new(),
        }
    }

    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    /// Inspect an entry without changing its recency. A late fill must not
    /// promote a file demoted since its scan opened it.
    pub(crate) fn peek(&self, key: &K) -> Option<(&V, bool)> {
        self.entries
            .get(key)
            .map(|entry| (&entry.value, entry.last_used < UNUSED_START))
    }

    /// The value under `key`, which becomes the most recently used entry.
    pub(crate) fn get(&mut self, key: &K) -> Option<V> {
        let now = self.tick();
        let entry = self.entries.get_mut(key)?;
        self.recency.remove(&entry.last_used);
        entry.last_used = now;
        self.recency.insert(now, key.clone());
        Some(entry.value.clone())
    }

    /// Keeps `value`, which costs `bytes`, under `key`, evicting the least
    /// recently used entries to make room. Returns whether it was kept: an
    /// entry larger than the whole budget is not.
    pub(crate) fn insert(&mut self, key: K, value: V, bytes: usize) -> bool {
        if bytes > self.budget {
            return false;
        }
        self.remove(&key);
        self.make_room(bytes);
        let now = self.tick();
        self.link(key, value, bytes, now);
        true
    }

    /// Keeps `value`, which costs `bytes`, under `key` as an entry no run has
    /// used: evicted after the demoted entries and those kept unused before it,
    /// and ahead of every used one, until a use moves it back. Makes room only by
    /// evicting such entries. Returns whether it was kept: not when used entries
    /// fill the budget, nor when `key` has an entry, which stays as it is.
    pub(crate) fn insert_unused(&mut self, key: K, value: V, bytes: usize) -> bool {
        if self.entries.contains_key(&key) {
            return false;
        }
        let room = self.budget.saturating_sub(self.bytes);
        let mut freed = 0;
        for unused in self.recency.range(..CLOCK_START).map(|(_, key)| key) {
            if room + freed >= bytes {
                break;
            }
            freed += self.entries.get(unused).map_or(0, |entry| entry.bytes);
        }
        if room + freed < bytes {
            return false;
        }
        self.make_room(bytes);
        self.unused += 1;
        self.link(key, value, bytes, self.unused);
        true
    }

    /// Indexes `key`'s entry, last used at `last_used`, for which there is room.
    fn link(&mut self, key: K, value: V, bytes: usize, last_used: u64) {
        self.recency.insert(last_used, key.clone());
        self.files
            .entry(key.table())
            .or_default()
            .entry(Arc::clone(key.file()))
            .or_default()
            .insert(key.clone());
        self.entries.insert(
            key,
            StoreEntry {
                value,
                bytes,
                last_used,
            },
        );
        self.bytes += bytes;
    }

    /// Bounds the store by `budget`, evicting what no longer fits.
    pub(crate) fn resize(&mut self, budget: usize) {
        self.budget = budget;
        self.make_room(0);
    }

    /// Evicts the least recently used entries until `bytes` more fit.
    fn make_room(&mut self, bytes: usize) {
        while self.bytes + bytes > self.budget {
            let Some((_, oldest)) = self.recency.pop_first() else {
                break;
            };
            if let Some(evicted) = self.unlink(&oldest) {
                self.bytes -= evicted.bytes;
                K::record_eviction();
            }
        }
    }

    fn remove(&mut self, key: &K) {
        if let Some(entry) = self.unlink(key) {
            self.recency.remove(&entry.last_used);
            self.bytes -= entry.bytes;
        }
    }

    /// Takes `key`'s entry out of the entries and the file index; the caller
    /// settles its recency and bytes.
    ///
    /// Each collection it removes from asks to keep room for twice its keys.
    /// `shrink_to` reallocates only when that fits in fewer buckets than the
    /// collection has, so a collection shrinks, at least by half, once about a
    /// quarter full: one that once held many keys does not keep that capacity,
    /// uncharged, for as long as it holds a few. It compares the allocation's
    /// buckets, where `capacity()` can report fewer slots once removals leave
    /// tombstones. The entries and a table's file index keep room for at least
    /// 1,024 and 16 keys. The entries charge their keys' slots at the load a
    /// growing collection keeps.
    fn unlink(&mut self, key: &K) -> Option<StoreEntry<V>> {
        let entry = self.entries.remove(key)?;
        self.entries.shrink_to((2 * self.entries.len()).max(1024));
        if let Some(files) = self.files.get_mut(&key.table()) {
            if let Some(keys) = files.get_mut(key.file()) {
                keys.remove(key);
                if keys.is_empty() {
                    files.remove(key.file());
                    files.shrink_to((2 * files.len()).max(16));
                } else {
                    keys.shrink_to(2 * keys.len());
                }
            }
            if files.is_empty() {
                self.files.remove(&key.table());
            }
        }
        Some(entry)
    }

    /// Makes the entries of `table`'s files named in `names` the next evicted,
    /// ahead of every entry not demoted; a later use moves one back like any
    /// other.
    pub(crate) fn demote_files(&mut self, table: u64, names: &HashSet<&str>) {
        let Some(files) = self.files.get(&table) else {
            return;
        };
        let demoted: Vec<K> = names
            .iter()
            .filter_map(|name| files.get(*name))
            .flatten()
            .cloned()
            .collect();
        for key in demoted {
            let Some(entry) = self.entries.get_mut(&key) else {
                continue;
            };
            self.recency.remove(&entry.last_used);
            self.front -= 1;
            entry.last_used = self.front;
            self.recency.insert(self.front, key);
        }
    }

    /// Removes every entry of `table` and returns their values, for the
    /// caller to drop once it has released the store's lock.
    pub(crate) fn drop_table(&mut self, table: u64) -> Vec<V> {
        let Some(files) = self.files.remove(&table) else {
            return Vec::new();
        };
        let mut values = Vec::new();
        for key in files.into_values().flatten() {
            if let Some(entry) = self.entries.remove(&key) {
                self.recency.remove(&entry.last_used);
                self.bytes -= entry.bytes;
                values.push(entry.value);
            }
        }
        self.entries.shrink_to((2 * self.entries.len()).max(1024));
        values
    }

    /// The keys of `table`'s entries, in no particular order.
    pub(crate) fn table_keys(&self, table: u64) -> impl Iterator<Item = &K> {
        self.files
            .get(&table)
            .into_iter()
            .flat_map(HashMap::values)
            .flatten()
    }

    /// `table`'s keys and values, in no particular order; reading them is not a
    /// use.
    pub(crate) fn table_entries(&self, table: u64) -> impl Iterator<Item = (&K, &V)> {
        self.table_keys(table)
            .filter_map(|key| self.entries.get(key).map(|entry| (key, &entry.value)))
    }

    /// Entries the store holds.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Bytes the store's entries count against its budget.
    #[cfg(test)]
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Bytes the store may hold.
    #[cfg(test)]
    pub(crate) fn budget(&self) -> usize {
        self.budget
    }

    /// Every key, least recently used first.
    #[cfg(test)]
    pub(crate) fn eviction_order(&self) -> Vec<K> {
        self.recency.values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, PartialEq, Eq, Hash, Debug)]
    struct Key {
        table: u64,
        file: Arc<str>,
        part: u32,
    }

    impl StoreKey for Key {
        fn table(&self) -> u64 {
            self.table
        }
        fn file(&self) -> &Arc<str> {
            &self.file
        }
    }

    fn key(table: u64, file: &str, part: u32) -> Key {
        Key {
            table,
            file: Arc::from(file),
            part,
        }
    }

    fn names(keys: Vec<Key>) -> Vec<String> {
        keys.into_iter()
            .map(|key| format!("{}/{}/{}", key.table, key.file, key.part))
            .collect()
    }

    #[test]
    fn the_least_recently_used_entry_is_evicted_to_fit_the_budget() {
        let mut store = Store::new(300);
        assert!(store.insert(key(1, "a", 0), 1, 100));
        assert!(store.insert(key(1, "b", 0), 2, 100));
        assert!(store.insert(key(1, "c", 0), 3, 100));
        assert_eq!(store.get(&key(1, "a", 0)), Some(1));
        assert!(store.insert(key(1, "d", 0), 4, 100));
        assert_eq!(
            store.get(&key(1, "b", 0)),
            None,
            "b was used least recently"
        );
        assert_eq!((store.len(), store.bytes()), (3, 300));
        assert!(
            !store.insert(key(1, "e", 0), 5, 301),
            "an entry larger than the budget is not kept"
        );
        assert_eq!(store.bytes(), 300);
    }

    /// An entry kept unused makes room only by evicting demoted entries, then
    /// those kept unused before it; a use puts it among the used ones.
    #[test]
    fn an_entry_kept_unused_never_evicts_a_used_one() {
        let mut store = Store::new(400);
        for file in ["a", "b", "c"] {
            assert!(store.insert(key(1, file, 0), 0, 100));
        }
        assert!(store.insert_unused(key(1, "d", 0), 0, 100));
        assert!(store.insert_unused(key(1, "e", 0), 0, 100));
        assert_eq!(
            names(store.eviction_order()),
            ["1/e/0", "1/a/0", "1/b/0", "1/c/0"],
            "e took the room of d, the only entry not used"
        );
        assert!(
            !store.insert_unused(key(1, "f", 0), 0, 101),
            "evicting every unused entry leaves too little room"
        );
        assert!(
            !store.insert_unused(key(1, "a", 0), 1, 1),
            "a used entry stays under its key"
        );
        assert_eq!(store.peek(&key(1, "a", 0)), Some((&0, false)));
        assert_eq!(
            store.peek(&key(1, "e", 0)),
            Some((&0, false)),
            "an unused entry is not a demoted one"
        );
        store.demote_files(1, &HashSet::from(["b"]));
        assert_eq!(
            names(store.eviction_order()),
            ["1/b/0", "1/e/0", "1/a/0", "1/c/0"]
        );
        assert_eq!(store.peek(&key(1, "b", 0)), Some((&0, true)));
        assert!(store.insert_unused(key(1, "f", 0), 0, 100));
        assert_eq!(store.get(&key(1, "e", 0)), Some(0));
        assert_eq!(
            names(store.eviction_order()),
            ["1/f/0", "1/a/0", "1/c/0", "1/e/0"]
        );
        assert_eq!((store.len(), store.bytes()), (4, 400));
    }

    /// The entries, a table's file index and a file's keys give their
    /// capacity back as their keys go, so a store that once held many keys
    /// does not keep the room for them.
    #[test]
    fn the_store_shrinks_as_its_keys_go() {
        let mut store = Store::new(usize::MAX);
        for file in 0..10_000 {
            assert!(store.insert(key(1, &file.to_string(), 0), 0, 1));
        }
        for part in 1..1_000 {
            assert!(store.insert(key(1, "0", part), 0, 1));
        }
        for file in 1..10_000 {
            store.remove(&key(1, &file.to_string(), 0));
        }
        for part in 1..1_000 {
            store.remove(&key(1, "0", part));
        }
        assert!(store.entries.capacity() <= 4 * 1024);
        assert!(store.files[&1].capacity() < 64);
        assert!(store.files[&1]["0"].capacity() <= 4);
    }

    #[test]
    fn a_smaller_budget_evicts_down_to_it() {
        let mut store = Store::new(400);
        for (n, file) in ["a", "b", "c", "d"].into_iter().enumerate() {
            assert!(store.insert(key(1, file, 0), n, 100));
        }
        assert_eq!(store.get(&key(1, "a", 0)), Some(0));
        store.resize(200);
        assert_eq!((store.len(), store.bytes(), store.budget()), (2, 200, 200));
        assert_eq!(names(store.eviction_order()), vec!["1/d/0", "1/a/0"]);
    }

    #[test]
    fn demoted_files_are_evicted_before_any_other_entry_until_used() {
        let mut store = Store::new(500);
        for file in ["a", "b", "c"] {
            assert!(store.insert(key(1, file, 0), 0, 100));
        }
        assert!(store.insert(key(1, "a", 1), 0, 100));
        // Another table's file of the same name is not table 1's to demote.
        assert!(store.insert(key(2, "a", 0), 0, 100));
        store.demote_files(1, &HashSet::from(["a", "missing"]));
        let order = names(store.eviction_order());
        assert_eq!(&order[2..], ["1/b/0", "1/c/0", "2/a/0"]);
        assert!(order[..2].contains(&"1/a/0".to_string()));
        assert!(order[..2].contains(&"1/a/1".to_string()));

        assert!(store.get(&key(1, "a", 0)).is_some());
        assert_eq!(
            names(store.eviction_order()).last().map(String::as_str),
            Some("1/a/0"),
            "a use moves a demoted entry back"
        );
        assert!(store.insert(key(1, "d", 0), 0, 100));
        assert_eq!(
            store.get(&key(1, "a", 1)),
            None,
            "the demoted entry went first"
        );
    }

    #[test]
    fn dropping_a_table_removes_only_its_entries() {
        let mut store = Store::new(1_000);
        for (table, file) in [(1, "a"), (1, "b"), (2, "a")] {
            assert!(store.insert(key(table, file, 0), 0, 100));
        }
        assert_eq!(store.drop_table(1).len(), 2, "its values go to the caller");
        assert_eq!((store.len(), store.bytes()), (1, 100));
        assert_eq!(store.table_keys(1).count(), 0);
        assert_eq!(names(store.table_keys(2).cloned().collect()), vec!["2/a/0"]);
        assert_eq!(names(store.eviction_order()), vec!["2/a/0"]);
        // An evicted or replaced entry leaves the index too.
        let mut small = Store::new(100);
        assert!(small.insert(key(1, "a", 0), 0, 100));
        assert!(small.insert(key(1, "a", 0), 1, 100));
        assert!(small.insert(key(1, "b", 0), 2, 100));
        assert_eq!(names(small.table_keys(1).cloned().collect()), vec!["1/b/0"]);
    }
}
