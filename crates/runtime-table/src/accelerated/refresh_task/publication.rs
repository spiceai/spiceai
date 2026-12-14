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

//! Keeping results cached before a refresh out of the caches while the refresh
//! publishes its rows.
//!
//! A refresh makes its rows readable when the accelerator commits, and its search
//! indexes when they commit after that, but the plans and search caches learn of
//! it only from [`cache::Caching::invalidate_for_refresh`], which runs once the
//! refresh has returned. A result cached before the refresh would be served in
//! between. A [`PublicationFence`] holds a [`cache::RefreshPublication`] from just
//! before the first row becomes readable until the write returns, so in that
//! window those caches answer from the accelerator instead.

use std::sync::{Arc, Weak};

use cache::{Caching, RefreshPublication};
use datafusion::common::TableReference;

/// The publication of one refresh write, begun once and ended when dropped or
/// when [`Self::end`] runs.
///
/// Shared between the write's input stream, which begins it when the stream ends
/// (an accelerator publishes only once it has read all of its input), and the
/// refresh that ends it once the write has returned.
#[derive(Debug, Clone)]
pub(crate) struct PublicationFence {
    inner: Arc<FenceState>,
}

#[derive(Debug)]
struct FenceState {
    caching: Option<Weak<Caching>>,
    tables: Vec<TableReference>,
    publication: parking_lot::Mutex<Fence>,
}

#[derive(Debug, Default)]
enum Fence {
    #[default]
    NotBegun,
    /// Held only to be dropped: dropping it ends the publication.
    Begun {
        _publication: Option<RefreshPublication>,
    },
    Ended,
}

impl PublicationFence {
    /// A fence over `tables`: the dataset and every synchronized child the write
    /// rewrites. Without caching it does nothing.
    pub(crate) fn new(caching: Option<Weak<Caching>>, tables: Vec<TableReference>) -> Self {
        Self {
            inner: Arc::new(FenceState {
                caching,
                tables,
                publication: parking_lot::Mutex::new(Fence::NotBegun),
            }),
        }
    }

    /// Keeps the tables out of the caches until [`Self::end`]. Only the first
    /// call begins; one after [`Self::end`] does nothing, so a stream polled
    /// again after the write returned cannot mark the tables for good.
    pub(crate) fn begin(&self) {
        let mut publication = self.inner.publication.lock();
        if matches!(*publication, Fence::NotBegun) {
            let caching = self.inner.caching.as_ref().and_then(Weak::upgrade);
            *publication = Fence::Begun {
                _publication: caching
                    .map(|caching| caching.begin_refresh_publication(self.inner.tables.clone())),
            };
        }
    }

    /// Records that the tables changed now and lets them back into the caches.
    /// It never begins, so a write that ended before reading all its input, and
    /// so published nothing, leaves the caches as they were.
    pub(crate) fn end(&self) {
        let ended = std::mem::replace(&mut *self.inner.publication.lock(), Fence::Ended);
        // Dropped outside the lock: ending takes each cache's clock lock.
        drop(ended);
    }
}
