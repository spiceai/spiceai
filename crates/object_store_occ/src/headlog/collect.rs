// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Deletion of a log's objects below its floor.
//!
//! When a checkpoint's floor is published, the batches it covers, the payloads
//! their records spilled and the previous checkpoint leave the head, but a
//! reader that read an older head may still be fetching them. Every age here
//! is the head's store time (`LastModified`), never a local clock:
//!
//! - A floor is stamped with the `LastModified` of a head with a higher commit
//!   than the one the collector first saw it in. That head was written on a
//!   base that already held the floor, so after the floor was published. The
//!   head that first shows the floor is not enough: a store may set an
//!   object's `LastModified` when its upload starts, before it is published
//!   (the local store stamps the staged file before its rename).
//! - Objects below a floor are deleted once the head's store time is a
//!   retention past the floor's stamp. A reader that read an older head read it
//!   before the floor was published, so it has had at least the retention to
//!   fetch what that head lists.
//! - A collector that starts knows no stamps. It stamps the current floor
//!   afresh, which covers every floor below it with a later, so safe, stamp.
//!
//! A reader that takes longer than the retention can find an object gone; it
//! gets an error, never other rows, and [`super::Reader::open`] retries from
//! the newer head. Resolution of an uncertain commit never needs a deleted
//! object: below the floor it uses only the current checkpoint's evidence.
//!
//! The collector deletes by name, so it also removes an object that a fenced
//! writer re-created below the floor after an earlier collection.
//! The protocol is the `window` family of `cayenne-metastore-model`, whose
//! traces replay against this collector.
//!
//! Checkpoint pages are named by the checkpoint that wrote them, and a later
//! checkpoint lists a page again only while its floor's checkpoint lists it.
//! The floors a log records form a chain, each checkpoint staged on the one
//! below it, so a page written at or below a floor that any later checkpoint
//! lists is listed by that floor's checkpoint too. Pages written at or below
//! the floor that its checkpoint does not list are deleted with the rest:
//! pages only older checkpoints list, and pages of attempts that never
//! recorded. A page written above the floor may belong to an attempt still
//! uploading. This is the `checkpoint-pages` model's collection rule.
//!
//! A checkpoint below a floor another collector has collected at may be one a
//! fenced writer created again after that collection deleted it, listing other
//! pages than the floors above it were staged on. So the collector keeps the
//! digest each head publishes with its floor, and reads pages against a
//! floor's checkpoint only if it matches; otherwise it deletes no page.
//!
//! A packed checkpoint lists pages at offsets in older checkpoint objects, so
//! below a packed floor a checkpoint object is deleted only when the floor's
//! checkpoint lists no page in it, by the same chain argument; when that
//! listing cannot be read, no checkpoint object is. This is the
//! `checkpoint-packs` model's collection rule.

use std::{collections::VecDeque, sync::Arc, time::Duration};

use std::collections::HashSet;

use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};

use super::{
    BATCHES, CHECKPOINTS, PAGES, Result, SPILLED, format::decode_checkpoint, invalid, is_packed,
    numbered, page_path, read_head_at,
};

/// How long objects stay after their floor is published, by default. A reader
/// that has not fetched an older head's objects by then retries from a newer
/// head.
pub const DEFAULT_RETENTION: Duration = Duration::from_secs(600);

/// A floor a collector has seen published.
struct Retired {
    floor: u64,
    /// The commit of the head it was first seen in.
    seen: u64,
    stamp: Option<u64>,
    /// The digest of its checkpoint, as that head published it.
    checkpoint: Vec<u8>,
    /// Whether its checkpoint is a packed object.
    packed: bool,
}

/// What one collection deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Collected {
    /// The floor objects were deleted below.
    pub floor: u64,
    /// Objects deleted, including ones another collector deleted first.
    pub deleted: usize,
}

/// Deletes a log's batches, spilled payloads, checkpoints and checkpoint pages
/// below its floor once no reader within the retention can still need them. One collector per
/// log per process; several collectors on one log are safe, since each
/// deletes only below a floor it has itself seen published a retention ago.
pub struct Collector {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    retention_ms: u64,
    incarnation: Vec<u8>,
    /// Floors seen published, oldest first: each with the commit of the head
    /// it was first seen in, its stamp (store time, Unix milliseconds) once a
    /// head with a higher commit has been read, and the digest of its
    /// checkpoint that head published.
    retired: VecDeque<Retired>,
    /// The floor objects were last deleted below.
    collected: u64,
}

impl Collector {
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, prefix: Path, retention: Duration) -> Self {
        Self {
            store,
            prefix,
            retention_ms: u64::try_from(retention.as_millis()).unwrap_or(u64::MAX),
            incarnation: Vec::new(),
            retired: VecDeque::new(),
            collected: 0,
        }
    }

    /// Read the head, note its floor if it is new, stamp the floors noted at
    /// a lower commit, and delete below the newest floor stamped a retention
    /// ago. One head `GET`, and when a floor is due one `LIST` per object
    /// directory and a bulk delete, and that floor's checkpoint when a page is
    /// at or below it.
    /// # Errors
    /// Returns an error when the head cannot be read or a request fails; what
    /// was already deleted stays deleted, and the next call deletes the rest.
    pub async fn collect(&mut self) -> Result<Option<Collected>> {
        let (state, modified) = read_head_at(self.store.as_ref(), &self.prefix).await?;
        let head = state.head;
        let packed = is_packed(&head);
        if head.incarnation != self.incarnation {
            self.incarnation = head.incarnation;
            self.retired.clear();
            self.collected = 0;
        }
        let newest = self.retired.back().map_or(self.collected, |r| r.floor);
        if head.floor > newest {
            self.retired.push_back(Retired {
                floor: head.floor,
                seen: head.commit,
                stamp: None,
                packed,
                checkpoint: head.floor_checkpoint,
            });
        }
        for retired in &mut self.retired {
            if head.commit > retired.seen {
                retired.stamp.get_or_insert(modified);
            }
        }
        let due = self
            .retired
            .iter()
            .filter(|r| {
                r.stamp
                    .is_some_and(|stamp| stamp.saturating_add(self.retention_ms) <= modified)
            })
            .max_by_key(|r| r.floor);
        let Some(due) = due else {
            return Ok(None);
        };
        let (due, checkpoint, packed) = (due.floor, due.checkpoint.clone(), due.packed);
        let deleted = self.delete_below(due, &checkpoint, packed).await?;
        self.collected = due;
        self.retired.retain(|r| r.floor > due);
        Ok(Some(Collected {
            floor: due,
            deleted,
        }))
    }

    /// Delete every batch that starts at or below `floor`, every payload
    /// spilled by a record at or below it, every checkpoint below it (below a
    /// `packed` floor, every one its checkpoint lists no page in), and every
    /// page written at or below it that its checkpoint, the one whose object
    /// has digest `checkpoint`, does not list. A floor is a batch end, so no
    /// batch that starts below it ends above it.
    async fn delete_below(&self, floor: u64, checkpoint: &[u8], packed: bool) -> Result<usize> {
        let mut doomed = Vec::new();
        for (directory, keep) in [(BATCHES, floor + 1), (SPILLED, floor + 1)] {
            doomed.extend(self.numbered_below(directory, keep).await?);
        }
        let checkpoints = self.numbered_below(CHECKPOINTS, floor).await?;
        // Pages and packed checkpoints are read against the floor's
        // checkpoint only when one is a candidate. A listing that cannot be
        // read deletes none of them, and is reported once the other objects
        // are deleted.
        let mut listing = Ok(());
        let pages = self.numbered_below(PAGES, floor + 1).await?;
        let (guarded, free) = if packed {
            (checkpoints, Vec::new())
        } else {
            (Vec::new(), checkpoints)
        };
        doomed.extend(free);
        let candidates: Vec<Path> = pages.into_iter().chain(guarded).collect();
        if !candidates.is_empty() {
            match self.listed_at(floor, checkpoint, packed).await {
                Ok(Some(kept)) => {
                    doomed.extend(candidates.into_iter().filter(|path| !kept.contains(path)));
                }
                Ok(None) => {}
                Err(error) => listing = Err(error),
            }
        }
        let count = doomed.len();
        let mut results = self
            .store
            .delete_stream(futures::stream::iter(doomed.into_iter().map(Ok)).boxed());
        while let Some(result) = results.next().await {
            match result {
                Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
        listing.map(|()| count)
    }

    /// The objects in `directory` whose name starts with a number below `keep`.
    async fn numbered_below(&self, directory: &str, keep: u64) -> Result<Vec<Path>> {
        let listed: Vec<_> = self
            .store
            .list(Some(&self.prefix.clone().join(directory)))
            .try_collect()
            .await?;
        Ok(listed
            .into_iter()
            .filter(|meta| {
                meta.location
                    .filename()
                    .and_then(|name| name.split('-').next())
                    .and_then(|number| number.parse::<u64>().ok())
                    .is_some_and(|number| number < keep)
            })
            .map(|meta| meta.location)
            .collect())
    }

    /// The objects the checkpoint at `floor` lists pages in: `pages/`
    /// objects, and packed checkpoint objects. `None` when it is gone: only a
    /// collection at a higher floor deletes it, and that collection deletes
    /// every object this one would. Also `None` when its object is not the
    /// one whose digest the head published with the floor (`checkpoint`): a
    /// fenced writer created it again after that collection, or the head
    /// predates the digest. A checkpoint that names another log is an error,
    /// and nothing it guards is deleted.
    async fn listed_at(
        &self,
        floor: u64,
        checkpoint: &[u8],
        packed: bool,
    ) -> Result<Option<HashSet<Path>>> {
        let bytes = match self
            .store
            .get(&numbered(&self.prefix, CHECKPOINTS, floor))
            .await
        {
            Ok(result) => result.bytes().await?,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if checkpoint.is_empty() || blake3::hash(&bytes).as_bytes()[..] != checkpoint[..] {
            return Ok(None);
        }
        let checkpoint = decode_checkpoint(bytes, packed)?;
        if checkpoint.incarnation != self.incarnation || checkpoint.commit != floor {
            return invalid("checkpoint does not match the floor it is collected at");
        }
        Ok(Some(
            checkpoint
                .pages
                .iter()
                .map(|page| match page.offset {
                    None => page_path(&self.prefix, page.at, &page.digest),
                    Some(_) => numbered(&self.prefix, CHECKPOINTS, page.at),
                })
                .collect(),
        ))
    }
}
