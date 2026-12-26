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

//! The Cayenne warm tier's blocks: node-local disk copies of immutable
//! object-store byte blocks. The object store keeps every byte; the warm tier
//! holds the blocks read and written.
//!
//! One [`NodeCache`] per process holds the blocks of every object store it
//! [wraps](NodeCache::wrap), in packed slab files under one budget. The
//! wrapper serves reads of immutable paths in fixed-size blocks keyed by the
//! caller's namespace for the store, the path, the object size, the block
//! size and the block index, and passes everything else to the wrapped
//! store. A warm tier error never fails a read the store can serve.
//!
//! The capacity is the budget, less when the volume would otherwise keep
//! less than its reserve free (15 % of the volume, at least 4 GiB and, unless
//! the reserve is uncapped, at most 64 GiB); space is
//! reclaimed by whole slab weighed by a read-frequency sketch; removals and
//! object sizes survive a restart; a caller removes objects it no longer
//! references with [`NodeCache::evict_unreferenced`], and the wrapper removes
//! durably what its own writes, renames and deletes change; and one
//! [`NodeCache`] at a time may open a directory. The directory is the warm
//! tier's root: it holds the tier's lock and the blocks' folder, `blocks/`,
//! and the blocks touch nothing else in it. The directory and files are
//! readable by their owner only.
//!
//! The warm tier needs Unix file APIs; on other platforms [`NodeCache::open`]
//! returns [`Error::UnsupportedPlatform`].

mod block_store;
#[cfg(unix)]
mod dir_lock;
mod error;
mod frequency;
mod node_cache;
mod store;
mod util;
mod volume;

pub use error::{Error, Result};
pub use node_cache::{
    BLOCKS_DIR, NodeCache, NodeCacheConfig, NodeCacheStats, VolumeRoom, default_file_bytes,
    volume_floor_bytes,
};
pub use store::Cacheable;
pub use volume::{Space, Statvfs, VolumeSpace};

/// Internals the crate's own integration tests reach: the block-store
/// contract for fault injection, the slab store and its directory, the entry
/// size and header checksum, and the tuning knobs. Not part of the supported
/// API; built only with the `test-util` feature.
#[cfg(feature = "test-util")]
#[doc(hidden)]
pub mod testing {
    pub use crate::block_store::codec::{crc32c_concat, entry_len};
    #[cfg(unix)]
    pub use crate::block_store::slab::{
        Layout, ReadHook, SLAB_DIR, SlabPutEvent, SlabPutHook, SlabStore,
    };
    pub use crate::block_store::{
        BlockHeat, BlockKey, BlockStore, Digest, ObjectInfo, ObjectKey, Parts, PartsError,
        Reclaimed, StoreCounters, StoredMeta, Stream,
    };
    pub use crate::node_cache::{
        BLOCKS_DIR, Eviction, Tuning, WritePath, freeing_bytes, open_with, path_generation,
        pending_claims, take_write_path, with_block_store,
    };
    pub use crate::volume::Reserve;
}
