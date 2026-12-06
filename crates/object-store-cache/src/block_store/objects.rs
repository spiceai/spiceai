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

//! The objects a store holds blocks of, with the digests of their resident
//! blocks and the object's metadata (size, e-tag, modification time,
//! version) per object. Built from the slab indexes (or entry headers) at
//! open and kept up to date as entries come and go, so the node cache can
//! find an object's size and metadata after a restart, list a store's
//! objects for eviction by reference, and remove one object by looking at its
//! own entries only.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use super::{Digest, ObjectInfo, ObjectKey, StoredMeta};
use crate::util::visit_under;

#[derive(Debug)]
struct Resident {
    key: Arc<ObjectKey>,
    /// One per entry the index lists: about 20 to 40 bytes per entry.
    digests: HashSet<Digest>,
    /// Shared with every [`ObjectInfo`] handed out, so a lookup copies no
    /// strings.
    meta: Arc<StoredMeta>,
}

/// Store URL → path → the block sizes held (normally one). Paths are
/// ordered, so the objects under a prefix are found without walking the
/// store's others.
#[derive(Debug, Default)]
pub(crate) struct Objects {
    stores: HashMap<Arc<str>, BTreeMap<Arc<str>, Vec<Resident>>>,
}

impl Objects {
    /// Records `digests` as resident blocks of the object (a digest already
    /// recorded counts once), merges the fields `meta` names into the
    /// object's metadata, and returns the object's shared key.
    pub(crate) fn acquire(
        &mut self,
        store: &str,
        path: &str,
        block_size: u64,
        digests: impl IntoIterator<Item = Digest>,
        meta: &StoredMeta,
    ) -> Arc<ObjectKey> {
        let store_key = match self.stores.get_key_value(store) {
            Some((k, _)) => Arc::clone(k),
            None => Arc::from(store),
        };
        let paths = self.stores.entry(Arc::clone(&store_key)).or_default();
        let path_key = match paths.get_key_value(path) {
            Some((k, _)) => Arc::clone(k),
            None => Arc::from(path),
        };
        let held = paths.entry(Arc::clone(&path_key)).or_default();
        if let Some(r) = held.iter_mut().find(|r| r.key.block_size == block_size) {
            r.digests.extend(digests);
            // Merged, not replaced: a field `meta` leaves out keeps the value
            // recorded, so the version check that admitted `meta` still sees it.
            let merged = meta.merged(&r.meta);
            if merged != *r.meta {
                r.meta = Arc::new(merged);
            }
            return Arc::clone(&r.key);
        }
        let key = Arc::new(ObjectKey {
            store: store_key,
            path: path_key,
            block_size,
        });
        held.push(Resident {
            key: Arc::clone(&key),
            digests: digests.into_iter().collect(),
            meta: Arc::new(meta.clone()),
        });
        key
    }

    /// Forgets the resident block `digest` of the object.
    pub(crate) fn release(&mut self, key: &ObjectKey, digest: &Digest) {
        let Some(paths) = self.stores.get_mut(&*key.store) else {
            return;
        };
        let Some(held) = paths.get_mut(&*key.path) else {
            return;
        };
        if let Some(pos) = held.iter().position(|r| r.key.block_size == key.block_size) {
            held[pos].digests.remove(digest);
            if held[pos].digests.is_empty() {
                held.swap_remove(pos);
            }
        }
        if held.is_empty() {
            paths.remove(&*key.path);
        }
        if paths.is_empty() {
            self.stores.remove(&*key.store);
        }
    }

    /// False when `meta` names another version than the metadata recorded
    /// for the object's resident blocks.
    pub(crate) fn admits(&self, key: &ObjectKey, meta: &StoredMeta) -> bool {
        self.find(key).is_none_or(|r| r.meta.same_version(meta))
    }

    /// The digests of the object's resident blocks.
    pub(crate) fn digests_of(&self, key: &ObjectKey) -> Vec<Digest> {
        self.find(key)
            .map(|r| r.digests.iter().copied().collect())
            .unwrap_or_default()
    }

    /// The paths of `store` with resident blocks at `prefix` or under it on a
    /// segment boundary (every path for an empty prefix).
    pub(crate) fn paths_under(&self, store: &str, prefix: &str) -> Vec<Arc<str>> {
        let mut out = Vec::new();
        if let Some(paths) = self.stores.get(store) {
            visit_under(paths, prefix, |path, _| out.push(Arc::clone(path)));
        }
        out
    }

    pub(crate) fn of_path(&self, store: &str, path: &str) -> Vec<ObjectKey> {
        self.stores
            .get(store)
            .and_then(|paths| paths.get(path))
            .map(|held| held.iter().map(|r| (*r.key).clone()).collect())
            .unwrap_or_default()
    }

    fn find(&self, key: &ObjectKey) -> Option<&Resident> {
        self.stores
            .get(&*key.store)?
            .get(&*key.path)?
            .iter()
            .find(|r| r.key.block_size == key.block_size)
    }

    fn find_mut(&mut self, key: &ObjectKey) -> Option<&mut Resident> {
        self.stores
            .get_mut(&*key.store)?
            .get_mut(&*key.path)?
            .iter_mut()
            .find(|r| r.key.block_size == key.block_size)
    }

    /// The object's size as its metadata records it: `None` when it holds
    /// no blocks or its size is not known.
    pub(crate) fn size_of(&self, key: &ObjectKey) -> Option<u64> {
        self.find(key).and_then(|r| r.meta.size)
    }

    /// Merges `meta` into the metadata of the object, when it holds blocks
    /// and `meta` names the same version.
    pub(crate) fn note_meta(&mut self, key: &ObjectKey, meta: &StoredMeta) {
        if let Some(r) = self.find_mut(key)
            && r.meta.same_version(meta)
        {
            let merged = r.meta.merged(meta);
            if merged != *r.meta {
                r.meta = Arc::new(merged);
            }
        }
    }

    /// The metadata recorded for the object, or `None` when it holds no
    /// blocks.
    pub(crate) fn meta_of(&self, key: &ObjectKey) -> Option<StoredMeta> {
        self.find(key).map(|r| (*r.meta).clone())
    }

    /// The object's resident blocks.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn resident_blocks(&self, key: &ObjectKey) -> u64 {
        self.find(key).map_or(0, |r| r.digests.len() as u64)
    }

    pub(crate) fn info_of(&self, store: &str, path: &str, block_size: u64) -> Option<ObjectInfo> {
        let r = self
            .stores
            .get(store)?
            .get(path)?
            .iter()
            .find(|r| r.key.block_size == block_size)?;
        Some(ObjectInfo {
            meta: Arc::clone(&r.meta),
        })
    }
}
