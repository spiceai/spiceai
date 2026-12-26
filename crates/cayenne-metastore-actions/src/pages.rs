// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A checkpoint root cut into pages, re-encoding only what changed.
//!
//! The root is [`crate::state_as_root`] as a run of items: its actions, with
//! each collection's entries one action apiece, so applying the items in order
//! rebuilds the same state. A page ends after an item with probability
//! `item bytes / target bytes`, drawn from the item's BLAKE3 hash, so the same
//! run of items always cuts into the same pages and a change perturbs only the
//! pages around it. Each page encodes a [`Record`] of its items, and the pages
//! concatenated decode as one record of every item.
//!
//! [`PageEncoder`] keeps, from the state it last encoded, each item's draw and
//! length and each page's digest. It finds the entries a collection changed
//! since then with `imbl`'s diff, which skips the subtrees two versions share,
//! so it encodes only changed items, and the items of pages they fall in.
use std::collections::{BTreeSet, HashMap};

use prost::Message;
use prost::encoding::{WireType, encode_key, encode_varint};

use crate::proto::{self as p, Action, action::Kind};
use crate::state::{DatasetState, SharedMap, TableState};

/// An item's identity within a root: its table, its collection and its key,
/// each length-prefixed so no two items share one.
type ItemKey = Vec<u8>;

#[derive(Clone, Copy)]
struct ItemInfo {
    draw: u32,
    len: u64,
    /// The BLAKE3 hash of its bytes.
    hash: [u8; 32],
}

struct PageInfo {
    last: ItemKey,
    count: usize,
    digest: Vec<u8>,
    len: u64,
}

/// A page of the root: its digest and length, and its bytes unless the state
/// this encoder last encoded had the same page.
pub struct EncodedPage {
    pub digest: Vec<u8>,
    pub len: u64,
    pub bytes: Option<Vec<u8>>,
}

/// Encodes a dataset's root as pages, keeping what it needs to encode the
/// next state's from what changed.
pub struct PageEncoder {
    target: u64,
    previous: Option<DatasetState>,
    items: HashMap<ItemKey, ItemInfo>,
    pages: HashMap<ItemKey, PageInfo>,
}

impl PageEncoder {
    #[must_use]
    pub fn new(target_bytes: u64) -> Self {
        Self {
            target: target_bytes.max(1),
            previous: None,
            items: HashMap::new(),
            pages: HashMap::new(),
        }
    }

    /// Forget the last state, so the next encoding writes every page.
    pub fn reset(&mut self) {
        *self = Self::new(self.target);
    }

    /// The pages of `state`'s root. A page without bytes is one the last
    /// encoded state had too.
    pub fn encode(&mut self, state: &DatasetState) -> Vec<EncodedPage> {
        let previous = self.previous.take();
        // Pass 1: each item's draw and length, encoding changed ones only.
        let mut walked: Vec<Walked> = Vec::new();
        walk(state, previous.as_ref(), &mut |key, clean, make| {
            let cached = self.items.get(key).copied();
            if clean && let Some(info) = cached {
                walked.push(Walked {
                    key: key.clone(),
                    info,
                    changed: false,
                    bytes: None,
                });
                return;
            }
            let bytes = make().encode_to_vec();
            let hash = *blake3::hash(&bytes).as_bytes();
            let mut first = [0_u8; 4];
            first.copy_from_slice(&hash[..4]);
            let info = ItemInfo {
                draw: u32::from_le_bytes(first),
                len: bytes.len() as u64,
                hash,
            };
            walked.push(Walked {
                key: key.clone(),
                info,
                changed: cached.is_none_or(|old| old.hash != hash),
                bytes: Some(bytes),
            });
        });
        // Cut: after an item with probability len / target.
        let mut cuts = Vec::new();
        let mut start = 0;
        for (i, item) in walked.iter().enumerate() {
            if u128::from(item.info.draw) * u128::from(self.target)
                < u128::from(item.info.len) << 32
            {
                cuts.push((start, i + 1));
                start = i + 1;
            }
        }
        if start < walked.len() || cuts.is_empty() {
            cuts.push((start, walked.len()));
        }
        // A page is the last state's page when every item is unchanged and
        // it spans the same first and last items and as many of them.
        let reused: Vec<Option<(Vec<u8>, u64)>> = cuts
            .iter()
            .map(|&(from, to)| {
                if from == to || walked[from..to].iter().any(|item| item.changed) {
                    return None;
                }
                let page = self.pages.get(&walked[from].key)?;
                (page.last == walked[to - 1].key && page.count == to - from)
                    .then(|| (page.digest.clone(), page.len))
            })
            .collect();
        // Pass 2: the bytes of unchanged items in pages that are not reused.
        let mut needed: BTreeSet<usize> = BTreeSet::new();
        for (&(from, to), reused) in cuts.iter().zip(&reused) {
            if reused.is_none() {
                needed.extend((from..to).filter(|&i| walked[i].bytes.is_none()));
            }
        }
        if !needed.is_empty() {
            let mut index = 0;
            walk(state, None, &mut |_, _, make| {
                if needed.contains(&index) {
                    walked[index].bytes = Some(make().encode_to_vec());
                }
                index += 1;
            });
        }
        let mut pages = Vec::with_capacity(cuts.len());
        let mut kept = HashMap::with_capacity(cuts.len());
        for (&(from, to), reused) in cuts.iter().zip(reused) {
            let page = if let Some((digest, len)) = reused {
                EncodedPage {
                    digest,
                    len,
                    bytes: None,
                }
            } else {
                let bytes = encode_page(&walked[from..to]);
                EncodedPage {
                    digest: blake3::hash(&bytes).as_bytes().to_vec(),
                    len: bytes.len() as u64,
                    bytes: Some(bytes),
                }
            };
            if from < to {
                kept.insert(
                    walked[from].key.clone(),
                    PageInfo {
                        last: walked[to - 1].key.clone(),
                        count: to - from,
                        digest: page.digest.clone(),
                        len: page.len,
                    },
                );
            }
            pages.push(page);
        }
        self.items = walked
            .into_iter()
            .map(|item| (item.key, item.info))
            .collect();
        self.pages = kept;
        self.previous = Some(state.clone());
        pages
    }
}

struct Walked {
    key: ItemKey,
    info: ItemInfo,
    /// Whether the item's bytes differ from the last state's.
    changed: bool,
    bytes: Option<Vec<u8>>,
}

/// The pages of `state`'s root, every one with its bytes.
#[must_use]
pub fn state_as_root_pages(state: &DatasetState, target_bytes: u64) -> Vec<Vec<u8>> {
    PageEncoder::new(target_bytes)
        .encode(state)
        .into_iter()
        .map(|page| page.bytes.unwrap_or_default())
        .collect()
}

/// A [`Record`] of the items, as `Record::encode_to_vec` writes it.
fn encode_page(items: &[Walked]) -> Vec<u8> {
    let len: usize = items
        .iter()
        .map(|item| item.bytes.as_ref().map_or(0, Vec::len) + 11)
        .sum();
    let mut out = Vec::with_capacity(len);
    for item in items {
        let bytes = item.bytes.as_deref().unwrap_or_default();
        encode_key(1, WireType::LengthDelimited, &mut out);
        encode_varint(bytes.len() as u64, &mut out);
        out.extend_from_slice(bytes);
    }
    out
}

/// Appends `part` length-prefixed, so a run of parts identifies an item.
fn push(key: &mut Vec<u8>, part: &[u8]) {
    encode_varint(part.len() as u64, key);
    key.extend_from_slice(part);
}

fn item_key(table: &str, section: u8, parts: &[&[u8]]) -> ItemKey {
    let mut key = Vec::with_capacity(table.len() + 16);
    push(&mut key, table.as_bytes());
    key.push(section);
    for part in parts {
        push(&mut key, part);
    }
    key
}

/// The keys of `new` that differ from `old`'s: all of them without `old`.
fn changed<K: Ord + Clone, V: PartialEq + Clone>(
    old: Option<&SharedMap<K, V>>,
    new: &SharedMap<K, V>,
) -> Option<BTreeSet<K>> {
    let old = old?;
    let mut keys = BTreeSet::new();
    for item in old.diff(new) {
        match item {
            imbl::ordmap::DiffItem::Add(k, _)
            | imbl::ordmap::DiffItem::Update { new: (k, _), .. } => {
                keys.insert(k.clone());
            }
            imbl::ordmap::DiffItem::Remove(..) => {}
        }
    }
    Some(keys)
}

type Visit<'v> = dyn FnMut(&ItemKey, bool, &dyn Fn() -> Action) + 'v;

/// Each collection entry of `new`, in the root's order, with whether `old`
/// held it unchanged.
fn entries<K: Ord + Clone, V: PartialEq + Clone>(
    visit: &mut Visit<'_>,
    old: Option<&SharedMap<K, V>>,
    new: &SharedMap<K, V>,
    key: impl Fn(&K) -> ItemKey,
    make: impl Fn(&K, &V) -> Action,
) {
    let changed = changed(old, new);
    for (k, v) in new {
        let clean = changed.as_ref().is_some_and(|keys| !keys.contains(k));
        visit(&key(k), clean, &|| make(k, v));
    }
}

/// Every item of `state`'s root, in order. An entry is clean when `previous`
/// held it with the same value; any other item is never clean.
fn walk(state: &DatasetState, previous: Option<&DatasetState>, visit: &mut Visit<'_>) {
    for (table_id, table) in &state.tables {
        let old = previous.and_then(|p| p.tables.get(table_id));
        walk_table(table_id, table, old, visit);
    }
    let old = previous.map(|p| &p.positions);
    entries(
        visit,
        old,
        &state.positions,
        |(source, partition)| item_key("", 1, &[source.as_bytes(), partition.as_bytes()]),
        |(source, partition), position| {
            Action::new(Kind::AdvanceSourcePosition(p::AdvanceSourcePosition {
                source: source.clone(),
                partition: partition.clone(),
                position: position.clone(),
                clear: false,
            }))
        },
    );
    let old = previous.map(|p| &p.prepared);
    entries(
        visit,
        old,
        &state.prepared,
        |txn| item_key("", 2, &[txn.as_bytes()]),
        |txn, prepared| {
            Action::new(Kind::Prepare(p::Prepare {
                txn: txn.clone(),
                footprint: prepared.footprint.iter().cloned().collect(),
                actions: prepared.actions.clone(),
            }))
        },
    );
}

/// One item that is not a collection entry: never clean.
fn single(visit: &mut Visit<'_>, table: &str, section: u8, make: &dyn Fn() -> Action) {
    visit(&item_key(table, section, &[]), false, make);
}

#[expect(
    clippy::too_many_lines,
    reason = "one block per collection, in the root's order"
)]
fn walk_table(t: &str, s: &TableState, old: Option<&TableState>, visit: &mut Visit<'_>) {
    let table = || t.to_string();
    single(visit, t, 0, &|| {
        Action::new(Kind::CreateTable(p::CreateTable {
            table_id: table(),
            name: s.name.clone(),
            path: s.path.clone(),
            path_is_relative: s.path_is_relative,
            schema: s.schema.clone(),
            primary_key_json: s.primary_key_json.clone(),
            on_conflict_json: s.on_conflict_json.clone(),
            partition_column: s.partition_column.clone(),
            vortex_config_json: s.vortex_config_json.clone(),
            current_snapshot_id: s.current_snapshot_id.clone(),
            seq: s.seq,
            snapshot_departures: s.snapshot_departures,
        }))
    });
    // Before any file, whose partition values are checked against it.
    if let Some(fields) = &s.partition_spec {
        single(visit, t, 1, &|| {
            Action::new(Kind::SetPartitionSpec(p::SetPartitionSpec {
                table_id: table(),
                fields: fields.to_vec(),
            }))
        });
    }
    entries(
        visit,
        old.map(|o| o.files.as_map()),
        s.files.as_map(),
        |(snapshot, path)| item_key(t, 2, &[snapshot.as_bytes(), path.as_bytes()]),
        |(snapshot, _), file| {
            Action::new(Kind::AddFiles(p::AddFiles {
                table_id: table(),
                snapshot_id: snapshot.to_string(),
                files: vec![(**file).clone()],
                upsert: false,
            }))
        },
    );
    entries(
        visit,
        old.map(|o| &o.groups),
        &s.groups,
        |snapshot| item_key(t, 3, &[snapshot.as_bytes()]),
        |snapshot, seq| {
            Action::new(Kind::SetGroup(p::SetGroup {
                table_id: table(),
                snapshot_id: snapshot.clone(),
                seq: *seq,
            }))
        },
    );
    // After the live snapshots, which they may not name.
    entries(
        visit,
        old.map(|o| &o.replaced),
        &s.replaced,
        |snapshot| item_key(t, 5, &[snapshot.as_bytes()]),
        |snapshot, delta| Action::new(Kind::SetSnapshotDelta(delta.to_proto(t, snapshot))),
    );
    if s.delete_files.is_empty() {
        single(visit, t, 6, &|| {
            Action::new(Kind::AddDeleteFiles(p::AddDeleteFiles {
                table_id: table(),
                files: Vec::new(),
            }))
        });
    } else {
        entries(
            visit,
            old.map(|o| &o.delete_files),
            &s.delete_files,
            |key| item_key(t, 6, &[key.as_bytes()]),
            |_, file| {
                crate::state::add_delete_files_action(
                    &table(),
                    vec![file.clone()],
                    file.inline.is_some(),
                )
            },
        );
    }
    if let Some(stat) = &s.stats {
        single(visit, t, 7, &|| {
            Action::new(Kind::SetTableStats(p::SetTableStats {
                table_id: table(),
                blob: Some(stat.blob.clone()),
                num_rows: stat.num_rows,
                ndv: stat.ndv.clone(),
                exact: stat.exact,
                sketched: Vec::new(),
            }))
        });
    }
    single(visit, t, 8, &|| {
        Action::new(Kind::AddColdFiles(p::AddColdFiles {
            table_id: table(),
            files: s.cold.values().cloned().collect(),
        }))
    });
    if let Some((snapshot, index)) = &s.pk_index {
        single(visit, t, 9, &|| {
            Action::new(Kind::SetPkIndex(p::SetPkIndex {
                table_id: table(),
                snapshot_id: snapshot.clone(),
                index: Some(index.clone()),
            }))
        });
    }
    // After every entry that makes a file live, data files and blobs alike: a
    // retired key is live nowhere. A key's item is the key and its size, so one held
    // before at the same size is clean.
    let retired_before = old.map(|o| &o.retired);
    for (key, size) in &s.retired {
        let clean = retired_before.is_some_and(|before| before.get(key) == Some(size));
        visit(&item_key(t, 10, &[key.as_bytes()]), clean, &|| {
            Action::new(Kind::RetireFiles(p::RetiredFiles {
                table_id: table(),
                files: vec![p::RetiredFile {
                    key: key.clone(),
                    size: *size,
                }],
            }))
        });
    }
    entries(
        visit,
        old.map(|o| &o.index_runs),
        &s.index_runs,
        |(key, name)| item_key(t, 11, &[key.as_bytes(), name.as_bytes()]),
        |(key, name), (rows, size)| {
            Action::new(Kind::AddIndexRun(p::IndexRun {
                table_id: table(),
                index_key: key.clone(),
                run_name: name.clone(),
                rows: *rows,
                size: *size,
            }))
        },
    );
    entries(
        visit,
        old.map(|o| &o.inlined_data),
        &s.inlined_data,
        |id| item_key(t, 12, &[id.as_bytes()]),
        |id, row| {
            Action::new(Kind::AddInlinedData(p::InlinedData {
                created_at: row.created_at.clone(),
                table_id: table(),
                id: id.clone(),
                partition_key: row.partition_key.clone(),
                payload: row.raw_payload.to_vec(),
                encoding: row.encoding,
                count: row.count,
                seq: row.seq,
            }))
        },
    );
    entries(
        visit,
        old.map(|o| &o.inlined_deletes),
        &s.inlined_deletes,
        |id| item_key(t, 13, &[id.as_bytes()]),
        |id, row| {
            Action::new(Kind::AddInlinedDelete(p::InlinedDelete {
                created_at: row.created_at.clone(),
                table_id: table(),
                id: id.clone(),
                payload: row.raw_payload.to_vec(),
                count: row.count,
                seq: row.seq,
                published: row.published,
                idempotent: false,
            }))
        },
    );
    let keys = |m: &SharedMap<Vec<u8>, i64>| {
        m.iter()
            .map(|(pk, seq)| p::PkSeq {
                pk: pk.clone(),
                seq: *seq,
            })
            .collect()
    };
    single(visit, t, 14, &|| {
        Action::new(Kind::AddInsertRecords(p::AddKeys {
            table_id: table(),
            keys: keys(&s.insert_records),
        }))
    });
    single(visit, t, 15, &|| {
        Action::new(Kind::MarkDirty(p::AddKeys {
            table_id: table(),
            keys: keys(&s.pending_write_back),
        }))
    });
    entries(
        visit,
        old.map(|o| &o.partitions),
        &s.partitions,
        |id| item_key(t, 16, &[id.as_bytes()]),
        |id, part| {
            Action::new(Kind::AddPartition(p::AddPartition {
                table_id: table(),
                partition_id: id.clone(),
                columns: part.columns.clone(),
                values: part.values.clone(),
                path: part.path.clone(),
                path_is_relative: part.path_is_relative,
                record_count: part.record_count,
                size: part.size,
            }))
        },
    );
    // After the files they name. A key's item is the key alone.
    let unsketched_before = old.map(|o| &o.unsketched);
    for key in &s.unsketched {
        let clean = unsketched_before.is_some_and(|before| before.contains(key));
        visit(&item_key(t, 17, &[key.as_bytes()]), clean, &|| {
            Action::new(Kind::MarkUnsketched(p::FileKeys {
                table_id: table(),
                keys: vec![key.clone()],
            }))
        });
    }
}
