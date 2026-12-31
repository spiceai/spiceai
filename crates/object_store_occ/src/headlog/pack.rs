// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Checkpoint objects, which pack the pages they write.
//!
//! A checkpoint object, `checkpoints/<at>`, is:
//!
//! ```text
//! [HEAD_MAGIC: 8][index length: u64 LE][index][pages...][checkpoint][checkpoint length: u64 LE][TAIL_MAGIC: 8]
//! ```
//!
//! The index lists each page the object holds (digest and length) in the
//! order the pages follow it, which is their order in the root of the
//! checkpoint that wrote them. The object's first `HEADER + index length +
//! pages length` bytes are its pack: one ranged read fetches a pack's index
//! together with its pages.
//!
//! A checkpoint lists the packs its root's pages are in ([`PackRef`]): the
//! object, the digest and length of its index, the length of its pages, and a
//! roaring bitmap of the positions it uses. Its root is the pages the runs
//! ([`Run`]) take, in order: each takes the next pages of one pack, in
//! ascending position. Pages a later checkpoint keeps from an older one keep
//! their relative order, so a run list grows with the pages a checkpoint
//! changes, not with the root; [`plan`] writes again any page that would
//! break that order, so no reader relies on it.
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::ops::Range;

use bytes::Bytes;
use prost::Message;
use roaring::RoaringBitmap;

use super::format::{Checkpoint, PackRef, Run};
use super::{Error, MAX_PACKS, Result};

/// The first bytes of a checkpoint object.
const HEAD_MAGIC: &[u8; 8] = b"SPKPACK1";
/// The header: [`HEAD_MAGIC`], then the index's encoded length.
pub(super) const HEADER: usize = 16;
/// The last bytes of a checkpoint object.
const TAIL_MAGIC: &[u8; 8] = b"SPKCKPT1";
/// The trailer: the checkpoint's encoded length, then [`TAIL_MAGIC`].
const TRAILER: usize = 16;

/// The pages a checkpoint object holds, in order.
#[derive(Clone, PartialEq, Message)]
pub(super) struct Index {
    #[prost(message, repeated, tag = "1")]
    pub pages: Vec<IndexEntry>,
}

/// A page of a pack, verified by its length and BLAKE3 digest.
#[derive(Clone, PartialEq, Message)]
pub(super) struct IndexEntry {
    #[prost(bytes = "vec", tag = "1")]
    pub digest: Vec<u8>,
    #[prost(uint64, tag = "2")]
    pub len: u64,
}

fn malformed<T>(reason: &str) -> Result<T> {
    Err(Error::Invalid {
        reason: format!("malformed checkpoint object: {reason}"),
    })
}

/// A pack's index, checked against the [`PackRef`] that names it: each
/// page's BLAKE3 digest and byte range in the object, 48 bytes a page.
#[derive(Debug)]
pub(super) struct Parsed {
    pub digests: Vec<[u8; 32]>,
    pub ranges: Vec<Range<u64>>,
}

impl Parsed {
    /// How many pages the pack holds.
    pub(super) fn count(&self) -> usize {
        self.digests.len()
    }

    /// The digest and byte range of the page at `position`.
    pub(super) fn page(&self, position: u32) -> Option<(&[u8; 32], &Range<u64>)> {
        let position = usize::try_from(position).ok()?;
        Some((self.digests.get(position)?, self.ranges.get(position)?))
    }

    /// The end of the pack's pages in the object.
    pub(super) fn end(&self) -> u64 {
        self.ranges.last().map_or(0, |range| range.end)
    }
}

/// The bytes of a pack's header and index, which `pack` names.
pub(super) fn index_end(pack: &PackRef) -> Result<u64> {
    (HEADER as u64)
        .checked_add(pack.index_len)
        .map_or_else(|| malformed("index length overflows"), Ok)
}

/// The bytes of a pack's header, index and pages, which `pack` names.
pub(super) fn pack_end(pack: &PackRef) -> Result<u64> {
    index_end(pack)?
        .checked_add(pack.pages_len)
        .map_or_else(|| malformed("pages length overflows"), Ok)
}

/// The index of the pack `pack` names, from `object`, which holds at least
/// its header and index (`index_end(pack)` bytes). The index must have the
/// length and digest `pack` lists, at least one page, and pages whose
/// lengths sum to `pack.pages_len`.
pub(super) fn parse_index(object: &[u8], pack: &PackRef) -> Result<Parsed> {
    let end = index_end(pack)?;
    let Ok(end_usize) = usize::try_from(end) else {
        return malformed("index lies outside the object");
    };
    if object.len() < end_usize || &object[..8] != HEAD_MAGIC {
        return malformed("no pack header");
    }
    let mut stored = [0_u8; 8];
    stored.copy_from_slice(&object[8..16]);
    if u64::from_le_bytes(stored) != pack.index_len {
        return malformed("index length differs from the checkpoint's");
    }
    let index = &object[16..end_usize];
    if blake3::hash(index).as_bytes()[..] != pack.index_digest[..] {
        return malformed("index differs from the checkpoint's digest");
    }
    let index = Index::decode(index)?;
    if index.pages.is_empty() {
        return malformed("a listed pack holds no pages");
    }
    let mut ranges = Vec::with_capacity(index.pages.len());
    let mut digests = Vec::with_capacity(index.pages.len());
    let mut offset = end;
    for page in index.pages {
        let Some(next) = offset.checked_add(page.len) else {
            return malformed("pages length overflows");
        };
        let Ok(digest) = <[u8; 32]>::try_from(page.digest) else {
            return malformed("a page digest is not 32 bytes");
        };
        ranges.push(offset..next);
        digests.push(digest);
        offset = next;
    }
    if offset - end != pack.pages_len {
        return malformed("pages length differs from the checkpoint's");
    }
    Ok(Parsed { digests, ranges })
}

/// The positions of the pages `pack` uses, which must be some of the pack's
/// `count` pages, and at least one.
pub(super) fn live(pack: &PackRef, count: usize) -> Result<RoaringBitmap> {
    let Ok(live) = RoaringBitmap::deserialize_from(&pack.live[..]) else {
        return malformed("pack bitmap does not decode");
    };
    match live.max() {
        None => malformed("a listed pack has no live page"),
        Some(max) if usize::try_from(max).is_ok_and(|max| max < count) => Ok(live),
        Some(_) => malformed("pack bitmap names a page the pack does not hold"),
    }
}

/// The root's pages, as (slot, position), from the runs: each run takes the
/// next `count` positions of `live[slot]`, in ascending order, and together
/// they take every position of every bitmap.
pub(super) fn order(live: &[RoaringBitmap], runs: &[Run]) -> Result<Vec<(usize, u32)>> {
    let total: u64 = live.iter().map(RoaringBitmap::len).sum();
    let mut next: Vec<_> = live.iter().map(RoaringBitmap::iter).collect();
    let mut order = Vec::with_capacity(usize::try_from(total).unwrap_or_default());
    for run in runs {
        let slot = usize::try_from(run.slot).unwrap_or(usize::MAX);
        let Some(positions) = next.get_mut(slot) else {
            return malformed("a run names no listed pack");
        };
        if run.count == 0 {
            return malformed("a run takes no page");
        }
        for _ in 0..run.count {
            let Some(position) = positions.next() else {
                return malformed("a run takes more pages than its pack's bitmap lists");
            };
            order.push((slot, position));
        }
    }
    if order.len() as u64 != total {
        return malformed("the runs leave pages of a pack's bitmap untaken");
    }
    Ok(order)
}

/// The checkpoint `object` holds, checked to list at most `MAX_PACKS` packs,
/// by strictly increasing commits no later than its own, with its own pack,
/// if it lists it, before the checkpoint.
pub(super) fn decode_checkpoint(object: &Bytes) -> Result<Checkpoint> {
    let len = object.len();
    if len < HEADER + TRAILER || &object[..8] != HEAD_MAGIC || &object[len - 8..] != TAIL_MAGIC {
        return malformed("no header or trailer");
    }
    let mut encoded_len = [0_u8; 8];
    encoded_len.copy_from_slice(&object[len - TRAILER..len - 8]);
    let end = len - TRAILER;
    let Some(start) = usize::try_from(u64::from_le_bytes(encoded_len))
        .ok()
        .and_then(|encoded_len| end.checked_sub(encoded_len))
    else {
        return malformed("checkpoint length exceeds the object");
    };
    let checkpoint = Checkpoint::decode(object.slice(start..end))?;
    // A reader reads every pack listed: the writer's bound is the reader's.
    if checkpoint.packs.len() > MAX_PACKS {
        return malformed("a checkpoint lists more than MAX_PACKS packs");
    }
    let commit = checkpoint.commit;
    let mut previous = None;
    for pack in &checkpoint.packs {
        if previous.is_some_and(|previous| pack.at <= previous) || pack.at > commit {
            return malformed("packs are not listed in commit order");
        }
        previous = Some(pack.at);
        if pack.at == commit && pack_end(pack)? > start as u64 {
            return malformed("own pack overlaps the checkpoint");
        }
    }
    Ok(checkpoint)
}

/// The encoded index of `pages`.
#[cfg(test)]
pub(super) fn encode_index(pages: &[Bytes]) -> Vec<u8> {
    encode_index_of(
        pages
            .iter()
            .map(|page| (blake3::hash(page).as_bytes().to_vec(), page.len() as u64)),
    )
}

/// The index of pages already named by digest and length, in order.
pub(super) fn encode_index_of(pages: impl Iterator<Item = (Vec<u8>, u64)>) -> Vec<u8> {
    Index {
        pages: pages
            .map(|(digest, len)| IndexEntry { digest, len })
            .collect(),
    }
    .encode_to_vec()
}

/// A checkpoint object: `index` (from [`encode_index`]) and the `pages` it
/// lists, then `checkpoint`.
pub(super) fn encode_object(index: &[u8], pages: &[Bytes], checkpoint: &Checkpoint) -> Vec<u8> {
    let encoded_len = checkpoint.encoded_len();
    let pages_len: usize = pages.iter().map(Bytes::len).sum();
    let mut object = Vec::with_capacity(HEADER + index.len() + pages_len + encoded_len + TRAILER);
    object.extend_from_slice(HEAD_MAGIC);
    object.extend_from_slice(&(index.len() as u64).to_le_bytes());
    object.extend_from_slice(index);
    for page in pages {
        object.extend_from_slice(page);
    }
    // Encoding into a `Vec` with the room reserved cannot fail.
    let _ = checkpoint.encode(&mut object);
    object.extend_from_slice(&(encoded_len as u64).to_le_bytes());
    object.extend_from_slice(TAIL_MAGIC);
    object
}

/// A pack the floor's checkpoint lists: its reference, its index, and the
/// positions the floor uses.
pub(super) struct FloorPack<'a> {
    pub pack: &'a PackRef,
    pub parsed: &'a Parsed,
    pub live: RoaringBitmap,
}

/// A page the new checkpoint's root has: its digest and length, and whether
/// the caller gave its bytes.
pub(super) struct Wanted<'a> {
    pub digest: &'a [u8],
    pub len: u64,
    pub has_bytes: bool,
}

/// Where a page of the new checkpoint comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Source {
    /// Written into the new object: the floor does not use it.
    Fresh,
    /// Kept where the floor uses it: in the floor's pack `slot`, at `position`.
    Keep { slot: usize, position: u32 },
    /// Written into the new object although the floor uses it, at `position`
    /// of its pack `slot`, from which it is read unless the caller gave its
    /// bytes.
    Repack {
        slot: usize,
        position: u32,
        reason: Repack,
    },
}

/// Why a page the floor uses is written again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Repack {
    /// Its pack would keep fewer than half its pages, or pages holding
    /// fewer than half its page bytes.
    Sparse,
    /// More than `MAX_PACKS - 1` packs would be kept, and its pack is one of
    /// the smallest.
    BeyondMaxPacks,
    /// It would come before a page kept ahead of it from the same pack.
    OrderBreak,
}

/// Where each of `pages` comes from, given the packs the floor lists. A page
/// the floor uses, with the same digest and length, is kept; any other is
/// written, from its bytes. A page the floor uses is written again instead
/// ([`Source::Repack`]) when:
/// - it would not follow the page kept before it from the same pack;
/// - its pack would keep fewer than half its pages ([`RoaringBitmap::len`]
///   against the index), or pages holding fewer than half its page bytes,
///   so a reader never fetches more than about twice the bytes it uses;
/// - more than `MAX_PACKS - 1` packs would be kept, which leaves no room for
///   the new object, and its pack is one of the smallest by the bytes it would
///   keep: as many as leave room, then each no larger than what the new object
///   already takes. A large pack stays, so a root is not written again whole
///   for a few changed pages.
///
/// It depends only on the floor's checkpoint and `pages`, so every attempt
/// at a commit on the same floor, by a version with this rule, writes the same
/// bytes.
pub(super) fn plan(floor: &[FloorPack<'_>], pages: &[Wanted<'_>]) -> Result<Vec<Source>> {
    let mut used: HashMap<&[u8; 32], (usize, u32, u64)> = HashMap::new();
    for (slot, pack) in floor.iter().enumerate() {
        for position in &pack.live {
            let Some((digest, range)) = pack.parsed.page(position) else {
                return malformed("pack bitmap names a page the pack does not hold");
            };
            used.entry(digest)
                .or_insert((slot, position, range.end - range.start));
        }
    }
    let mut last: Vec<Option<u32>> = vec![None; floor.len()];
    let mut sources = Vec::with_capacity(pages.len());
    for page in pages {
        let used = <&[u8; 32]>::try_from(page.digest)
            .ok()
            .and_then(|digest| used.get(digest));
        let source = match used {
            Some(&(slot, position, len)) if len == page.len => {
                if last[slot].is_some_and(|last| last >= position) {
                    Source::Repack {
                        slot,
                        position,
                        reason: Repack::OrderBreak,
                    }
                } else {
                    last[slot] = Some(position);
                    Source::Keep { slot, position }
                }
            }
            _ if page.has_bytes => Source::Fresh,
            _ => return malformed("a checkpoint page without bytes is not used by the floor"),
        };
        sources.push(source);
    }
    // The pages and bytes each pack would keep.
    let mut kept = vec![(0_usize, 0_u64); floor.len()];
    for source in &sources {
        if let Source::Keep { slot, position } = *source
            && let Some((_, range)) = floor[slot].parsed.page(position)
        {
            kept[slot].0 += 1;
            kept[slot].1 += range.end - range.start;
        }
    }
    let mut dense: Vec<usize> = (0..floor.len())
        .filter(|&slot| {
            let (pages, bytes) = kept[slot];
            pages > 0
                && pages * 2 >= floor[slot].parsed.count()
                && u128::from(bytes) * 2 >= u128::from(floor[slot].pack.pages_len)
        })
        .collect();
    let mut beyond = HashSet::new();
    if dense.len() >= MAX_PACKS {
        let stays: u64 = dense.iter().map(|&slot| kept[slot].1).sum();
        let mut written = pages.iter().map(|page| page.len).sum::<u64>() - stays;
        dense.sort_unstable_by_key(|&slot| Reverse(kept[slot].1));
        while let Some(&slot) = dense.last()
            && (dense.len() >= MAX_PACKS || kept[slot].1 <= written)
        {
            dense.pop();
            written += kept[slot].1;
            beyond.insert(slot);
        }
    }
    let dense: HashSet<usize> = dense.into_iter().collect();
    for source in &mut sources {
        if let Source::Keep { slot, position } = *source
            && !dense.contains(&slot)
        {
            let reason = if beyond.contains(&slot) {
                Repack::BeyondMaxPacks
            } else {
                Repack::Sparse
            };
            *source = Source::Repack {
                slot,
                position,
                reason,
            };
        }
    }
    Ok(sources)
}

/// The packs and runs of a checkpoint at `at` whose pages come from
/// `sources` ([`plan`]), the floor's packs being `floor`, and whose own
/// object holds `own` pages with index `own_index`.
pub(super) fn reference(
    at: u64,
    floor: &[FloorPack<'_>],
    sources: &[Source],
    own: &[Bytes],
    own_index: &[u8],
) -> Result<(Vec<PackRef>, Vec<Run>)> {
    let Ok(own_count) = u32::try_from(own.len()) else {
        return malformed("a checkpoint writes more pages than a pack can index");
    };
    // Kept floor packs keep their order; the new object, the newest, is last.
    let mut kept: Vec<Option<(usize, RoaringBitmap)>> = vec![None; floor.len()];
    for source in sources {
        if let Source::Keep { slot, position } = source {
            kept[*slot]
                .get_or_insert_with(|| (0, RoaringBitmap::new()))
                .1
                .insert(*position);
        }
    }
    let mut packs = Vec::new();
    for (slot, entry) in kept.iter_mut().enumerate() {
        if let Some((new_slot, live)) = entry {
            *new_slot = packs.len();
            packs.push(PackRef {
                at: floor[slot].pack.at,
                index_digest: floor[slot].pack.index_digest.clone(),
                index_len: floor[slot].pack.index_len,
                pages_len: floor[slot].pack.pages_len,
                live: serialize(live),
            });
        }
    }
    let own_slot = packs.len();
    if !own.is_empty() {
        let mut live = RoaringBitmap::new();
        live.insert_range(0..own_count);
        packs.push(PackRef {
            at,
            index_digest: blake3::hash(own_index).as_bytes().to_vec(),
            index_len: own_index.len() as u64,
            pages_len: own.iter().map(|page| page.len() as u64).sum(),
            live: serialize(&live),
        });
    }
    let mut runs: Vec<Run> = Vec::new();
    for source in sources {
        let slot = match source {
            Source::Keep { slot, .. } => kept[*slot].as_ref().map_or(own_slot, |(s, _)| *s),
            Source::Fresh | Source::Repack { .. } => own_slot,
        };
        // At most `MAX_PACKS` slots.
        let slot = u32::try_from(slot).unwrap_or(u32::MAX);
        match runs.last_mut() {
            Some(run) if run.slot == slot => run.count += 1,
            _ => runs.push(Run { slot, count: 1 }),
        }
    }
    Ok((packs, runs))
}

fn serialize(live: &RoaringBitmap) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(live.serialized_size());
    // Writing into a `Vec` cannot fail.
    let _ = live.serialize_into(&mut bytes);
    bytes
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "test positions and lengths are small"
)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// splitmix64: a seeded sequence, so a failure replays from its seed.
    struct Seq(u64);

    impl Seq {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n.max(1)
        }
    }

    /// The bytes of page `id`: distinct per id, of varying length, some empty.
    fn content(id: u32) -> Bytes {
        let len = (id as usize * 7) % 23;
        Bytes::from(
            std::iter::repeat_n(id.to_le_bytes(), len.div_ceil(4))
                .flatten()
                .take(len)
                .chain(id.to_be_bytes())
                .collect::<Vec<u8>>(),
        )
    }

    /// The root of the checkpoint in `objects` at `at`, as a reader rebuilds
    /// it, and the checkpoint.
    fn read(objects: &BTreeMap<u64, Bytes>, at: u64) -> (Bytes, Checkpoint) {
        let object = &objects[&at];
        let checkpoint = decode_checkpoint(object).expect("decode");
        let mut parsed = Vec::new();
        let mut live_sets = Vec::new();
        for pack in &checkpoint.packs {
            let holder = objects.get(&pack.at).expect("a listed pack is present");
            let index = parse_index(holder, pack).expect("index");
            live_sets.push(live(pack, index.count()).expect("live"));
            parsed.push(index);
        }
        let mut root = Vec::new();
        for (slot, position) in order(&live_sets, &checkpoint.runs).expect("order") {
            let range = &parsed[slot].ranges[position as usize];
            let holder = &objects[&checkpoint.packs[slot].at];
            let bytes = &holder[range.start as usize..range.end as usize];
            assert_eq!(
                blake3::hash(bytes).as_bytes()[..],
                parsed[slot].digests[position as usize][..]
            );
            root.extend_from_slice(bytes);
        }
        (root.into(), checkpoint)
    }

    /// Stage the checkpoint at `at` with `ids` on the floor `floor`, as the
    /// writer does, giving the bytes of the ids in `given`.
    fn stage(
        objects: &mut BTreeMap<u64, Bytes>,
        floor: Option<u64>,
        at: u64,
        ids: &[u32],
        given: &HashSet<u32>,
    ) -> (usize, Vec<Source>) {
        let checkpoint = floor.map(|floor| decode_checkpoint(&objects[&floor]).expect("floor"));
        let packs = checkpoint.as_ref().map_or(&[][..], |c| &c.packs[..]);
        let parsed: Vec<Parsed> = packs
            .iter()
            .map(|pack| parse_index(&objects[&pack.at], pack).expect("index"))
            .collect();
        let view: Vec<FloorPack<'_>> = packs
            .iter()
            .zip(&parsed)
            .map(|(pack, parsed)| FloorPack {
                pack,
                parsed,
                live: live(pack, parsed.count()).expect("live"),
            })
            .collect();
        let pages: Vec<Bytes> = ids.iter().map(|id| content(*id)).collect();
        let digests: Vec<Vec<u8>> = pages
            .iter()
            .map(|page| blake3::hash(page).as_bytes().to_vec())
            .collect();
        let wanted: Vec<Wanted<'_>> = ids
            .iter()
            .zip(&pages)
            .zip(&digests)
            .map(|((id, page), digest)| Wanted {
                digest,
                len: page.len() as u64,
                has_bytes: given.contains(id),
            })
            .collect();
        let sources = plan(&view, &wanted).expect("plan");
        let mut own = Vec::new();
        for ((id, page), source) in ids.iter().zip(&pages).zip(&sources) {
            match *source {
                Source::Keep { .. } => {}
                Source::Fresh => {
                    assert!(given.contains(id), "a fresh page has its bytes");
                    own.push(page.clone());
                }
                Source::Repack { slot, position, .. } => {
                    let range = &view[slot].parsed.ranges[position as usize];
                    let holder = &objects[&view[slot].pack.at];
                    own.push(holder.slice(range.start as usize..range.end as usize));
                }
            }
        }
        let index = encode_index(&own);
        let (packs, runs) = reference(at, &view, &sources, &own, &index).expect("reference");
        let checkpoint = Checkpoint {
            commit: at,
            packs,
            runs,
            ..Checkpoint::default()
        };
        let object = Bytes::from(encode_object(&index, &own, &checkpoint));
        objects.insert(at, object);
        (own.len(), sources)
    }

    /// A chain of checkpoints, each changing a seeded few of its floor's
    /// pages: inserting, deleting, reordering, and giving or withholding the
    /// bytes of unchanged pages. Each opens to exactly the pages it was
    /// staged with; lists at most `MAX_PACKS` objects, each older one with at
    /// least half its pages and half its page bytes used; and every object it lists is present when
    /// only the objects the floor lists are kept, as collection keeps them.
    #[test]
    fn a_chain_of_checkpoints_rebuilds_each_root() {
        let seed = std::env::var("PACK_SEED")
            .ok()
            .and_then(|seed| seed.parse().ok())
            .unwrap_or(0x5eed_0f9a_u64);
        println!("PACK_SEED={seed}");
        let mut reasons: HashMap<&str, usize> = HashMap::new();
        for run in 0..40_u64 {
            let mut seq = Seq(seed ^ run.wrapping_mul(0x2545_f491_4f6c_dd1d));
            let mut objects: BTreeMap<u64, Bytes> = BTreeMap::new();
            let mut ids: Vec<u32> = (0..seq.below(60) as u32).collect();
            let mut next_id = 1000_u32;
            let mut floor = None;
            for step in 1..=60_u64 {
                let at = step * 10;
                let mut changed = HashSet::new();
                for _ in 0..seq.below(6) {
                    match seq.below(4) {
                        0 if !ids.is_empty() => {
                            let i = seq.below(ids.len() as u64) as usize;
                            ids.remove(i);
                        }
                        1 if ids.len() > 1 => {
                            // Reorder: move one page elsewhere.
                            let from = seq.below(ids.len() as u64) as usize;
                            let id = ids.remove(from);
                            let to = seq.below(ids.len() as u64 + 1) as usize;
                            ids.insert(to, id);
                        }
                        _ => {
                            let to = seq.below(ids.len() as u64 + 1) as usize;
                            ids.insert(to, next_id);
                            changed.insert(next_id);
                            next_id += 1;
                        }
                    }
                }
                // The first checkpoint has no floor: every page needs its bytes.
                let given: HashSet<u32> = ids
                    .iter()
                    .copied()
                    .filter(|id| floor.is_none() || changed.contains(id) || seq.below(3) == 0)
                    .collect();
                let (_, sources) = stage(&mut objects, floor, at, &ids, &given);
                for source in &sources {
                    if let Source::Repack { reason, .. } = source {
                        *reasons
                            .entry(match reason {
                                Repack::Sparse => "sparse",
                                Repack::BeyondMaxPacks => "beyond MAX_PACKS",
                                Repack::OrderBreak => "order break",
                            })
                            .or_default() += 1;
                    }
                }
                // Collection at this floor keeps only the objects it lists.
                let (_, checkpoint) = read(&objects, at);
                let listed: HashSet<u64> = checkpoint.packs.iter().map(|p| p.at).collect();
                objects.retain(|object, _| *object == at || listed.contains(object));
                let (root, checkpoint) = read(&objects, at);
                let expected: Vec<u8> = ids.iter().flat_map(|id| content(*id)).collect();
                assert_eq!(root[..], expected[..], "seed {seed} run {run} step {step}");
                assert!(checkpoint.packs.len() <= MAX_PACKS, "seed {seed} run {run}");
                for pack in &checkpoint.packs {
                    let parsed = parse_index(&objects[&pack.at], pack).expect("index");
                    let count = parsed.count() as u64;
                    let live = live(pack, count as usize).expect("live");
                    let used = live.len();
                    let used_bytes: u64 = live
                        .iter()
                        .map(|position| {
                            let (_, range) = parsed.page(position).expect("page");
                            range.end - range.start
                        })
                        .sum();
                    assert!(
                        pack.at == at || (used * 2 >= count && used_bytes * 2 >= pack.pages_len),
                        "seed {seed} run {run} step {step}: {used} of {count} pages, \
                         {used_bytes} of {} bytes used",
                        pack.pages_len
                    );
                }
                floor = Some(at);
            }
        }
        println!("repacked by reason: {reasons:?}");
        assert_eq!(reasons.len(), 3, "every reason occurs: {reasons:?}");
    }

    /// The runs must take exactly the pages the bitmaps list: one that takes
    /// more, or leaves some, or names no pack, is refused.
    #[test]
    fn runs_take_exactly_the_listed_pages() {
        let mut a = RoaringBitmap::new();
        a.insert_range(0..3);
        let mut b = RoaringBitmap::new();
        b.insert(1);
        let live = [a, b];
        let run = |slot, count| Run { slot, count };
        assert_eq!(
            order(&live, &[run(0, 1), run(1, 1), run(0, 2)]).expect("order"),
            vec![(0, 0), (1, 1), (0, 1), (0, 2)]
        );
        for (runs, reason) in [
            (vec![run(0, 3)], "untaken"),
            (vec![run(0, 4), run(1, 1)], "more pages"),
            (vec![run(0, 3), run(2, 1)], "no listed pack"),
            (vec![run(0, 3), run(1, 0), run(1, 1)], "no page"),
        ] {
            let refused = order(&live, &runs).expect_err("refused");
            assert!(refused.to_string().contains(reason), "{refused}");
        }
    }

    /// A root of 2,000 pages that gains one page a checkpoint is not written
    /// again: 48 checkpoints write at most a tenth of it, their own pages
    /// included, and list at most `MAX_PACKS` objects.
    #[test]
    fn a_large_pack_stays_as_small_ones_are_merged() {
        const ROOT: u32 = 2_000;
        let mut objects = BTreeMap::new();
        let mut ids: Vec<u32> = (0..ROOT).collect();
        stage(&mut objects, None, 1, &ids, &ids.iter().copied().collect());
        let mut written = 0;
        for at in 2..=49_u64 {
            let new = ROOT + at as u32;
            ids.push(new);
            let (own, _) = stage(&mut objects, Some(at - 1), at, &ids, &HashSet::from([new]));
            written += own;
            let (root, checkpoint) = read(&objects, at);
            let expected: Vec<u8> = ids.iter().flat_map(|id| content(*id)).collect();
            assert_eq!(root[..], expected[..], "checkpoint {at}");
            assert!(checkpoint.packs.len() <= MAX_PACKS, "checkpoint {at}");
        }
        assert!(
            written <= ROOT as usize / 10,
            "{written} pages written for 48 new ones"
        );
    }

    /// With `MAX_PACKS` packs on the floor, the smallest is given up, and then
    /// each no larger than what the new object already takes, whatever their
    /// age; with one pack fewer, none is. A page the root repeats is written
    /// once more and counts as written.
    #[test]
    fn plan_gives_up_the_smallest_packs() {
        // One page a pack. The new page has 5 bytes.
        let given_up = |lens: &[usize], repeated: Option<usize>| -> Vec<usize> {
            let pages: Vec<Bytes> = lens
                .iter()
                .enumerate()
                .map(|(i, len)| Bytes::from(vec![i as u8; *len]))
                .collect();
            let digests: Vec<[u8; 32]> =
                pages.iter().map(|p| *blake3::hash(p).as_bytes()).collect();
            let mut live = RoaringBitmap::new();
            live.insert(0);
            let packs: Vec<(PackRef, Parsed)> = pages
                .iter()
                .enumerate()
                .map(|(i, page)| {
                    let own = std::slice::from_ref(page);
                    let index = encode_index(own);
                    let pack = PackRef {
                        at: i as u64 + 1,
                        index_digest: blake3::hash(&index).as_bytes().to_vec(),
                        index_len: index.len() as u64,
                        pages_len: page.len() as u64,
                        live: serialize(&live),
                    };
                    let object = encode_object(&index, own, &Checkpoint::default());
                    let parsed = parse_index(&object, &pack).expect("index");
                    (pack, parsed)
                })
                .collect();
            let view: Vec<FloorPack<'_>> = packs
                .iter()
                .map(|(pack, parsed)| FloorPack {
                    pack,
                    parsed,
                    live: live.clone(),
                })
                .collect();
            let mut wanted: Vec<Wanted<'_>> = digests
                .iter()
                .zip(&pages)
                .map(|(digest, page)| Wanted {
                    digest,
                    len: page.len() as u64,
                    has_bytes: false,
                })
                .collect();
            let new = blake3::hash(b"fresh");
            wanted.push(Wanted {
                digest: new.as_bytes(),
                len: 5,
                has_bytes: true,
            });
            wanted.extend(repeated.map(|slot| Wanted {
                digest: &digests[slot],
                len: pages[slot].len() as u64,
                has_bytes: false,
            }));
            let mut sources = plan(&view, &wanted).expect("plan");
            if let Some(slot) = repeated {
                let again = Source::Repack {
                    slot,
                    position: 0,
                    reason: Repack::OrderBreak,
                };
                assert_eq!(sources.pop(), Some(again));
            }
            sources
                .iter()
                .filter_map(|source| match source {
                    Source::Repack { slot, reason, .. } => {
                        assert_eq!(*reason, Repack::BeyondMaxPacks);
                        Some(*slot)
                    }
                    _ => None,
                })
                .collect()
        };
        let mut lens = [1_000; MAX_PACKS];
        // 7 leaves room and makes 12; 12 makes 24; 25 is larger.
        (lens[3], lens[9], lens[12]) = (12, 7, 25);
        assert_eq!(given_up(&lens, None), vec![3, 9]);
        // Nothing is no larger than 5 + 20: one leaves room.
        (lens[3], lens[9], lens[12]) = (26, 20, 27);
        assert_eq!(given_up(&lens, None), vec![9]);
        assert_eq!(given_up(&lens[1..], None), Vec::<usize>::new());
        // The repeated 20 is written beside the 5, then the pack's own.
        assert_eq!(given_up(&lens, Some(9)), vec![3, 9, 12]);
        // An empty page leaves room and takes none.
        lens[5] = 0;
        assert_eq!(given_up(&lens, None), vec![5]);
    }

    /// A pack is kept only while at least half its pages are used: a pack of
    /// four keeps two used pages and gives up one.
    #[test]
    fn plan_repacks_a_pack_used_less_than_half() {
        let pages: Vec<Bytes> = (0..4).map(content).collect();
        let index = encode_index(&pages);
        let mut all = RoaringBitmap::new();
        all.insert_range(0..4);
        let pack = PackRef {
            at: 1,
            index_digest: blake3::hash(&index).as_bytes().to_vec(),
            index_len: index.len() as u64,
            pages_len: pages.iter().map(|p| p.len() as u64).sum(),
            live: serialize(&all),
        };
        let object = encode_object(&index, &pages, &Checkpoint::default());
        let parsed = parse_index(&object, &pack).expect("index");
        let view = [FloorPack {
            pack: &pack,
            parsed: &parsed,
            live: all,
        }];
        let digests: Vec<Vec<u8>> = pages
            .iter()
            .map(|p| blake3::hash(p).as_bytes().to_vec())
            .collect();
        let wanted = |ids: &[usize]| -> Vec<Wanted<'_>> {
            ids.iter()
                .map(|&i| Wanted {
                    digest: &digests[i],
                    len: pages[i].len() as u64,
                    has_bytes: false,
                })
                .collect()
        };
        // Pages of 4, 11, 18 and 25 bytes: 2 and 3 are half the pages and
        // 43 of 58 bytes; 3 alone is a quarter of the pages.
        assert_eq!(
            plan(&view, &wanted(&[2, 3])).expect("plan"),
            vec![
                Source::Keep {
                    slot: 0,
                    position: 2
                },
                Source::Keep {
                    slot: 0,
                    position: 3
                }
            ]
        );
        assert_eq!(
            plan(&view, &wanted(&[3])).expect("plan"),
            vec![Source::Repack {
                slot: 0,
                position: 3,
                reason: Repack::Sparse
            }]
        );
    }

    /// A pack whose kept pages hold fewer than half its page bytes is written
    /// again even when most of its pages are kept: one large dead page is
    /// not fetched by every reader and kept forever.
    #[test]
    fn plan_repacks_a_pack_whose_kept_pages_hold_less_than_half_its_bytes() {
        let pages = vec![
            Bytes::from(vec![1_u8; 1000]),
            Bytes::from(vec![2_u8; 10]),
            Bytes::from(vec![3_u8; 10]),
        ];
        let index = encode_index(&pages);
        let mut all = RoaringBitmap::new();
        all.insert_range(0..3);
        let pack = PackRef {
            at: 1,
            index_digest: blake3::hash(&index).as_bytes().to_vec(),
            index_len: index.len() as u64,
            pages_len: 1020,
            live: serialize(&all),
        };
        let object = encode_object(&index, &pages, &Checkpoint::default());
        let parsed = parse_index(&object, &pack).expect("index");
        let view = [FloorPack {
            pack: &pack,
            parsed: &parsed,
            live: all,
        }];
        let digests: Vec<Vec<u8>> = pages
            .iter()
            .map(|p| blake3::hash(p).as_bytes().to_vec())
            .collect();
        let wanted = |ids: &[usize]| -> Vec<Wanted<'_>> {
            ids.iter()
                .map(|&i| Wanted {
                    digest: &digests[i],
                    len: pages[i].len() as u64,
                    has_bytes: false,
                })
                .collect()
        };
        assert_eq!(
            plan(&view, &wanted(&[1, 2])).expect("plan"),
            vec![
                Source::Repack {
                    slot: 0,
                    position: 1,
                    reason: Repack::Sparse
                },
                Source::Repack {
                    slot: 0,
                    position: 2,
                    reason: Repack::Sparse
                }
            ],
            "two of three pages, but 20 of 1020 bytes"
        );
        assert_eq!(
            plan(&view, &wanted(&[0, 1])).expect("plan"),
            vec![
                Source::Keep {
                    slot: 0,
                    position: 0
                },
                Source::Keep {
                    slot: 0,
                    position: 1
                }
            ],
            "two of three pages and 1010 of 1020 bytes"
        );
    }

    /// A reader reads every pack a checkpoint lists, so a checkpoint listing
    /// more than `MAX_PACKS` is refused, not read in full.
    #[test]
    fn decode_refuses_more_than_max_packs() {
        let listing = |count: u64| {
            let checkpoint = Checkpoint {
                commit: 100,
                packs: (1..=count)
                    .map(|at| PackRef {
                        at,
                        ..PackRef::default()
                    })
                    .collect(),
                ..Checkpoint::default()
            };
            Bytes::from(encode_object(&[], &[], &checkpoint))
        };
        let limit = MAX_PACKS as u64;
        assert_eq!(
            decode_checkpoint(&listing(limit))
                .expect("decode")
                .packs
                .len(),
            MAX_PACKS
        );
        let refused = decode_checkpoint(&listing(limit + 1)).expect_err("refused");
        assert!(refused.to_string().contains("MAX_PACKS"), "{refused}");
    }
}
