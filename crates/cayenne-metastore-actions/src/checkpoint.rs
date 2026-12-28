// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Deterministic, replayable table checkpoints.
use crate::TableState;
use crate::proto::{self as p, Action, Record, action::Kind};

/// Actions that rebuild every collection of a table from an empty dataset.
/// Source positions belong to `DatasetState`, not to a table, so a per-table root
/// carries none; [`state_as_root`] adds them for a whole catalog.
#[must_use]
pub fn state_as_record(s: &TableState, table_id: &str) -> Record {
    let t = || table_id.to_string();
    let mut actions = vec![Action::new(Kind::CreateTable(p::CreateTable {
        table_id: t(),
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
    }))];
    // Before any file, whose partition values are checked against it.
    if let Some(fields) = &s.partition_spec {
        actions.push(Action::new(Kind::SetPartitionSpec(p::SetPartitionSpec {
            table_id: t(),
            fields: fields.to_vec(),
        })));
    }
    let mut snapshots = std::collections::BTreeMap::<&str, Vec<p::FileEntry>>::new();
    for ((snapshot, _), file) in &s.files {
        snapshots
            .entry(snapshot.as_ref())
            .or_default()
            .push((**file).clone());
    }
    for (snapshot, files) in snapshots {
        actions.push(Action::new(Kind::AddFiles(p::AddFiles {
            table_id: t(),
            snapshot_id: snapshot.to_string(),
            files,
            upsert: false,
        })));
    }
    for (snapshot, seq) in &s.groups {
        actions.push(Action::new(Kind::SetGroup(p::SetGroup {
            table_id: t(),
            snapshot_id: snapshot.clone(),
            seq: *seq,
        })));
    }
    // After the live snapshots, which they may not name.
    for (snapshot, delta) in &s.replaced {
        actions.push(Action::new(Kind::SetSnapshotDelta(
            delta.to_proto(table_id, snapshot),
        )));
    }
    let (inline, in_objects): (Vec<_>, Vec<_>) = s
        .delete_files
        .values()
        .cloned()
        .partition(|file| file.inline.is_some());
    actions.push(crate::state::add_delete_files_action(
        &t(),
        in_objects,
        false,
    ));
    if !inline.is_empty() {
        actions.push(crate::state::add_delete_files_action(&t(), inline, true));
    }
    if let Some(stat) = &s.stats {
        actions.push(Action::new(Kind::SetTableStats(p::SetTableStats {
            table_id: t(),
            blob: Some(stat.blob.clone()),
            num_rows: stat.num_rows,
            ndv: stat.ndv.clone(),
            exact: stat.exact,
            sketched: Vec::new(),
        })));
    }
    actions.push(Action::new(Kind::AddColdFiles(p::AddColdFiles {
        table_id: t(),
        files: s.cold.values().cloned().collect(),
    })));
    if let Some((snapshot, index)) = &s.pk_index {
        actions.push(Action::new(Kind::SetPkIndex(p::SetPkIndex {
            table_id: t(),
            snapshot_id: snapshot.clone(),
            index: Some(index.clone()),
        })));
    }
    // After every entry that makes a file live, data files and blobs alike: a
    // retired key is live nowhere.
    if !s.retired.is_empty() {
        actions.push(Action::new(Kind::RetireFiles(p::RetiredFiles {
            table_id: t(),
            files: s
                .retired
                .iter()
                .map(|(key, size)| p::RetiredFile {
                    key: key.clone(),
                    size: *size,
                })
                .collect(),
        })));
    }
    if !s.unsketched.is_empty() {
        actions.push(Action::new(Kind::MarkUnsketched(p::FileKeys {
            table_id: t(),
            keys: s.unsketched.iter().cloned().collect(),
        })));
    }
    for ((key, name), (rows, size)) in &s.index_runs {
        actions.push(Action::new(Kind::AddIndexRun(p::IndexRun {
            table_id: t(),
            index_key: key.clone(),
            run_name: name.clone(),
            rows: *rows,
            size: *size,
        })));
    }
    for (id, row) in &s.inlined_data {
        actions.push(Action::new(Kind::AddInlinedData(p::InlinedData {
            created_at: row.created_at.clone(),
            table_id: t(),
            id: id.clone(),
            partition_key: row.partition_key.clone(),
            payload: row.raw_payload.to_vec(),
            encoding: row.encoding,
            count: row.count,
            seq: row.seq,
        })));
    }
    for (id, row) in &s.inlined_deletes {
        actions.push(Action::new(Kind::AddInlinedDelete(p::InlinedDelete {
            created_at: row.created_at.clone(),
            table_id: t(),
            id: id.clone(),
            payload: row.raw_payload.to_vec(),
            count: row.count,
            seq: row.seq,
            published: row.published,
            idempotent: false,
        })));
    }
    let keys = |m: &crate::state::SharedMap<Vec<u8>, i64>| {
        m.iter()
            .map(|(pk, seq)| p::PkSeq {
                pk: pk.clone(),
                seq: *seq,
            })
            .collect()
    };
    actions.push(Action::new(Kind::AddInsertRecords(p::AddKeys {
        table_id: t(),
        keys: keys(&s.insert_records),
    })));
    actions.push(Action::new(Kind::MarkDirty(p::AddKeys {
        table_id: t(),
        keys: keys(&s.pending_write_back),
    })));
    for (id, part) in &s.partitions {
        actions.push(Action::new(Kind::AddPartition(p::AddPartition {
            table_id: t(),
            partition_id: id.clone(),
            columns: part.columns.clone(),
            values: part.values.clone(),
            path: part.path.clone(),
            path_is_relative: part.path_is_relative,
            record_count: part.record_count,
            size: part.size,
        })));
    }
    Record {
        committed_unix_ms: 0,
        actions,
    }
}

/// Actions that rebuild a whole catalog, every table and every source position,
/// from an empty dataset.
#[must_use]
pub fn state_as_root(state: &crate::DatasetState) -> Record {
    let mut actions = Vec::new();
    for (table_id, table) in &state.tables {
        actions.extend(state_as_record(table, table_id).actions);
    }
    for ((source, partition), position) in &state.positions {
        actions.push(Action::new(Kind::AdvanceSourcePosition(
            p::AdvanceSourcePosition {
                source: source.clone(),
                partition: partition.clone(),
                position: position.clone(),
                clear: false,
            },
        )));
    }
    for (txn, prepared) in &state.prepared {
        actions.push(Action::new(Kind::Prepare(p::Prepare {
            txn: txn.clone(),
            footprint: prepared.footprint.iter().cloned().collect(),
            actions: prepared.actions.clone(),
        })));
    }
    Record {
        committed_unix_ms: 0,
        actions,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pages::state_as_root_pages;
    use crate::state::{Inlined, InlinedDel, Partition, TableStats};
    use crate::{DatasetState, ObjRef};
    use std::sync::Arc;

    #[test]
    fn checkpoint_roundtrip() {
        let mut s = TableState {
            name: "table".into(),
            seq: 19,
            current_snapshot_id: "live".into(),
            schema: Some(ObjRef::named(b"schema", "blobs/schema".into())),
            ..TableState::default()
        };
        for snapshot in ["live", "old"] {
            s.files.insert(
                (snapshot.into(), "file".into()),
                Arc::new(p::FileEntry {
                    path: "file".into(),
                    rows: 2,
                    ..Default::default()
                }),
            );
            s.groups.insert(snapshot.into(), 7);
        }
        s.partition_spec = Some(Arc::from(
            [p::PartitionField {
                name: "hour".into(),
                expression: "date_trunc('hour', timestamp)".into(),
                column: "timestamp".into(),
            }]
            .as_slice(),
        ));
        s.files.insert(
            ("live".into(), "second".into()),
            Arc::new(p::FileEntry {
                path: "second".into(),
                rows: 0,
                partition: Some(p::PartitionValues {
                    values: vec!["v1.ts_ns.v31".into()],
                }),
                layout: Some(p::FileLayout {
                    columns: vec!["ts".into(), "Region".into()],
                    order: p::FileOrder::Hilbert as i32,
                }),
                ..Default::default()
            }),
        );
        s.delete_files.insert(
            "dv".into(),
            p::DvEntry {
                id: "dv".into(),
                path: "delete".into(),
                seq: 9,
                ..Default::default()
            },
        );
        // An inline vector: the checkpoint restates it with
        // `AddInlineDeleteFiles`, which refuses entries in objects.
        s.delete_files.insert(
            "dv-inline".into(),
            p::DvEntry {
                id: "dv-inline".into(),
                path: "inline:dv-inline".into(),
                seq: 9,
                count: 1,
                inline: Some(p::InlineDeletes {
                    encoding: p::InlineDeletesEncoding::SortedKeys as i32,
                    payload: vec![1, 7],
                }),
                ..Default::default()
            },
        );
        s.cold.insert(
            "url".into(),
            p::ColdEntry {
                url: "url".into(),
                bloom: Some(ObjRef::of(b"")),
                ..Default::default()
            },
        );
        s.stats = Some(TableStats {
            blob: ObjRef::named(b"stats", "blobs/stats".into()),
            num_rows: 4,
            ndv: None,
            exact: true,
        });
        s.pk_index = Some(("live".into(), ObjRef::named(b"index", "blobs/index".into())));
        s.index_runs
            .insert(("index".into(), "run".into()), (u64::MAX, 1));
        s.inlined_data.insert(
            "inline".into(),
            Inlined {
                created_at: String::new(),
                partition_key: Some("p".into()),
                payload: ObjRef::of(b"data"),
                raw_payload: b"data".as_slice().into(),
                encoding: crate::proto::InlineEncoding::ArrowIpcZstdFramed as i32,
                count: 1,
                seq: 10,
            },
        );
        s.inlined_deletes.insert(
            "del".into(),
            InlinedDel {
                created_at: String::new(),
                payload: ObjRef::of(b"del"),
                raw_payload: b"del".as_slice().into(),
                count: 1,
                seq: 11,
                published: true,
            },
        );
        s.retired.insert("merged/file".into(), 1_234);
        // Retired keys are paged one per item, so these keep the one-item
        // target above twenty pages.
        s.retired.insert("merged/other".into(), 0);
        s.retired.insert("merged/third".into(), 70_000_000_000);
        // Unsketched keys are paged one per item too.
        s.unsketched.insert("file".into());
        s.unsketched.insert("second".into());
        s.insert_records.insert(vec![1], 12);
        s.pending_write_back.insert(vec![2], 13);
        s.partitions.insert(
            "p".into(),
            Partition {
                columns: vec!["id".into()],
                values: vec!["1".into()],
                path: "p".into(),
                path_is_relative: true,
                record_count: 1,
                size: 2,
            },
        );
        // Through the wire format, as a reader replays it: an action kind or
        // field the decoder does not take would be lost or refused here.
        let bytes = prost::Message::encode_to_vec(&state_as_record(&s, "id"));
        let record = <Record as prost::Message>::decode(bytes.as_slice()).expect("decodes");
        let mut rebuilt = DatasetState::default();
        rebuilt.apply(&record).expect("checkpoint applies");
        assert_eq!(rebuilt.tables["id"], s);

        // Paged: the concatenated pages rebuild the same state, whatever the
        // page size: one item per page, a few per page, and one page.
        let mut whole = DatasetState::default();
        whole.tables.insert("id".into(), s.clone());
        for (target, at_least) in [(1, 20), (64, 2), (u64::MAX, 1)] {
            let pages = state_as_root_pages(&whole, target);
            assert!(
                pages.len() >= at_least,
                "{} pages at target {target}",
                pages.len()
            );
            let bytes: Vec<u8> = pages.concat();
            let record = <Record as prost::Message>::decode(bytes.as_slice()).expect("decodes");
            let mut rebuilt = DatasetState::default();
            rebuilt.apply(&record).expect("paged checkpoint applies");
            assert_eq!(rebuilt.tables["id"], s, "target {target}");
            assert_eq!(pages, state_as_root_pages(&whole, target), "deterministic");
        }
    }

    /// Column statistics carried in the record survive a checkpoint, whole
    /// or paged, with their bytes, and name no blob a record could retire.
    #[test]
    fn inline_column_statistics_survive_a_checkpoint() {
        let s = TableState {
            name: "table".into(),
            current_snapshot_id: "live".into(),
            stats: Some(TableStats {
                blob: ObjRef::carrying(b"column statistics"),
                num_rows: 4,
                ndv: Some(ObjRef::named(b"sketches", "blobs/sketches".into())),
                exact: true,
            }),
            ..TableState::default()
        };
        assert_eq!(
            s.blob_keys().collect::<Vec<_>>(),
            ["blobs/sketches"],
            "only the sketches are an object"
        );
        let bytes = prost::Message::encode_to_vec(&state_as_record(&s, "id"));
        let record = <Record as prost::Message>::decode(bytes.as_slice()).expect("decodes");
        let mut rebuilt = DatasetState::default();
        rebuilt.apply(&record).expect("checkpoint applies");
        assert_eq!(rebuilt.tables["id"], s);
        assert_eq!(
            rebuilt.tables["id"]
                .stats
                .as_ref()
                .and_then(|stats| stats.blob.inline.as_deref()),
            Some(b"column statistics".as_slice())
        );

        let mut whole = DatasetState::default();
        whole.tables.insert("id".into(), s.clone());
        let pages = state_as_root_pages(&whole, 1);
        let record =
            <Record as prost::Message>::decode(pages.concat().as_slice()).expect("decodes");
        let mut rebuilt = DatasetState::default();
        rebuilt.apply(&record).expect("paged checkpoint applies");
        assert_eq!(rebuilt.tables["id"], s, "paged");
    }
}
