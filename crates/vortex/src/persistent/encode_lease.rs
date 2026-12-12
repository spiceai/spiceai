// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! What a write holds only while it encodes.

use std::any::Any;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;

/// Something a write holds only while it encodes, such as Cayenne's encode
/// permits: given back once every shard of the write has encoded its last
/// file, before that file's last upload step (the one PUT of a file small
/// enough to go up whole, or the remaining parts and the completion of a
/// multipart upload), so the wait for the object store holds none of it.
///
/// Whatever is never released early (a failed write, a Hive-partitioned
/// write) is given back when the last clone of the lease drops, with the
/// format and plan that carry it, or by an explicit [`Self::release`].
#[derive(Clone)]
pub struct EncodeLease(Arc<Mutex<Option<Box<dyn Any + Send>>>>);

impl EncodeLease {
    /// A lease on `held`, dropped on release.
    #[must_use]
    pub fn new(held: impl Any + Send) -> Self {
        Self(Arc::new(Mutex::new(Some(Box::new(held)))))
    }

    /// Drop what the lease holds, if it still holds it.
    pub fn release(&self) {
        let held = self.0.lock().take();
        drop(held);
    }

    /// Whether the lease still holds what it was given.
    #[must_use]
    pub fn is_held(&self) -> bool {
        self.0.lock().is_some()
    }
}

impl fmt::Debug for EncodeLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncodeLease")
            .field("held", &self.is_held())
            .finish()
    }
}

/// Releases a write's [`EncodeLease`] once each of its shards has encoded its
/// last file.
pub(super) struct ShardsEncoding {
    remaining: AtomicUsize,
    lease: EncodeLease,
}

impl ShardsEncoding {
    /// One token per shard; the lease is released when the last is spent.
    pub(super) fn tokens(shards: usize, lease: EncodeLease) -> Vec<ShardEncoding> {
        let shards = shards.max(1);
        let encoding = Arc::new(Self {
            remaining: AtomicUsize::new(shards),
            lease,
        });
        (0..shards)
            .map(|_| ShardEncoding(Arc::clone(&encoding)))
            .collect()
    }
}

/// One shard's share of [`ShardsEncoding`]. Spent once, by [`Self::encoded`],
/// when the shard has nothing left to encode. Dropped unspent (the shard
/// failed), it releases nothing early: the write is failing, and the lease
/// drops with it.
pub(super) struct ShardEncoding(Arc<ShardsEncoding>);

impl ShardEncoding {
    /// This shard has encoded everything it will write.
    pub(super) fn encoded(self) {
        if self.0.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.lease.release();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The lease is released by the last shard to finish encoding, not before.
    #[test]
    fn the_last_shard_to_encode_releases_the_lease() {
        let lease = EncodeLease::new(());
        let mut tokens = ShardsEncoding::tokens(3, lease.clone());
        tokens.pop().expect("token").encoded();
        tokens.pop().expect("token").encoded();
        assert!(lease.is_held(), "one shard is still encoding");
        tokens.pop().expect("token").encoded();
        assert!(!lease.is_held(), "every shard has encoded");
    }
}
