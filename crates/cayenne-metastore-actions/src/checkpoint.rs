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
    use std::{collections::BTreeSet, sync::Arc};

    /// A table with an entry in every collection.
    fn full_table() -> TableState {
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
                    stats: Some(p::RecordedStats {
                        key_value_list: Some(p::KeyValueList {
                            column: "ScopeName".into(),
                            hashes: vec![7, 42],
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            );
            s.groups.insert(snapshot.into(), 7);
        }
        let gone = p::SnapshotDelta {
            successor: "live".into(),
            own: vec![p::FileEntry {
                path: "replaced".into(),
                rows: 3,
                ..Default::default()
            }],
            added: vec!["second".into()],
            range: Some(p::SeqRange { min: 1, max: 5 }),
            exceptions: vec![p::SeqRangeException {
                path: "file".into(),
                range: Some(p::SeqRange { min: 2, max: 3 }),
            }],
            generation: 1,
            ..Default::default()
        };
        s.replaced.insert(
            "gone".into(),
            Arc::new(crate::snapshots::SnapshotDelta::from_proto(&gone).expect("a delta")),
        );
        s.snapshot_departures = 1;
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
                format: p::DELETION_OBJECT_FORMAT.into(),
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
                format: p::INLINE_DELETION_FORMAT.into(),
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
                key_value_list: Some(p::KeyValueList {
                    column: "ScopeName".into(),
                    hashes: vec![1, u64::MAX],
                }),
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
        s
    }

    #[test]
    fn checkpoint_roundtrip() {
        let s = full_table();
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

    /// A checkpoint that states a live key retired is refused when it is read,
    /// whole or in pages, so no state holds one: a replace checks only the
    /// keys it makes live against the retired ones.
    #[test]
    fn a_checkpoint_with_a_live_key_retired_is_refused() {
        let table = full_table();
        let live = table.live_keys();
        assert!(live.contains("file") && live.contains("blobs/schema"));
        for key in live {
            let mut table = table.clone();
            table.retired.insert(key.clone(), 1);
            let whole = DatasetState {
                tables: std::iter::once(("id".to_string(), table)).collect(),
                ..DatasetState::default()
            };
            let pages: Vec<u8> = state_as_root_pages(&whole, 64).concat();
            for root in [state_as_root(&whole), decode(&pages)] {
                let refused = DatasetState::default().apply(&root);
                assert!(
                    matches!(&refused, Err(crate::ApplyError::Guard { action: "RetireFiles", guard, .. })
                        if *guard == format!("file {key} is not live")),
                    "{key}: {refused:?}"
                );
            }
        }
    }

    /// `bytes` as a length-delimited field at `tag`.
    fn field(tag: u32, bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        prost::encoding::bytes::encode(tag, &bytes.to_vec(), &mut out);
        out
    }

    /// A field no message has, as a later build might write it.
    fn unknown_field() -> Vec<u8> {
        field(1000, b"from a later build")
    }

    /// `record` encoded, with an unknown field in each action's message, in each
    /// action and in the record itself.
    fn with_unknown_fields(record: &Record) -> Vec<u8> {
        let mut out = unknown_field();
        for action in &record.actions {
            let bytes = prost::Message::encode_to_vec(action);
            let mut message = bytes.as_slice();
            let (kind, _) = prost::encoding::decode_key(&mut message).expect("the kind's tag");
            prost::encoding::decode_varint(&mut message).expect("its length");
            let message = field(kind, &[message, &unknown_field()].concat());
            out.extend(field(1, &[message, unknown_field()].concat()));
        }
        out
    }

    fn decode(bytes: &[u8]) -> Record {
        prost::Message::decode(bytes).expect("decodes")
    }

    /// Every message of the format drops a field it does not know, without an
    /// error. What a record applies, and the checkpoint after it, are then the
    /// same as without the field. A new message belongs in this list.
    #[test]
    fn every_message_drops_an_unknown_field() {
        type Recode = fn(&[u8]) -> Result<Vec<u8>, prost::DecodeError>;
        macro_rules! messages {
            ($($name:ident)+) => {
                [$((stringify!($name), (|bytes| {
                    <p::$name as prost::Message>::decode(bytes)
                        .map(|message| prost::Message::encode_to_vec(&message))
                }) as Recode)),+]
            };
        }
        let messages = messages![
            ObjRef FileEntry FileLayout PartitionValues PartitionField SetPartitionSpec RecordedStats
            KeyValueList DictionaryColumns DictionaryColumn DvEntry InlineDeletes ColdEntry PkSeq CreateTable
            TableRef SetSchema SetConfig SetCurrentSnapshot AdvanceSeq AddFiles RemoveBySnapshot
            FileKeys SnapshotDelta SeqRange SeqRangeException SetGroup RemoveGroups RetiredFiles
            RetiredFile ReplaceFiles
            AddDeleteFiles RemoveDeleteFiles SetTableStats AddColdFiles SetPkIndex IndexRun
            InlinedData UpdateInlinedData RemoveInlined InlinedDelete SetInlinedDeletesPublished
            AddKeys ClearInsertRecords AddPartition AdvanceSourcePosition Unconverted Prepare
            Resolve Intent Participant Decision Action Record
        ];

        let source = include_str!("proto.rs");
        let source = &source[..source.find("#[cfg(test)]").expect("the tests")];
        let declared: BTreeSet<&str> = source
            .lines()
            .filter_map(|line| {
                line.trim_start()
                    .strip_prefix("pub struct ")?
                    .split_whitespace()
                    .next()
            })
            .collect();
        let listed: BTreeSet<&str> = messages.iter().map(|(name, _)| *name).collect();
        assert_eq!(listed, declared, "the list holds every message of proto.rs");

        for (name, recode) in messages {
            assert_eq!(recode(&unknown_field()), Ok(Vec::new()), "{name}");
        }
    }

    /// An unknown field in any action of a checkpoint is gone from the next one.
    #[test]
    fn a_checkpoint_drops_unknown_fields() {
        let mut written = DatasetState::default();
        written.tables.insert("id".into(), full_table());
        let pages = state_as_root_pages(&written, 1);
        let later: Vec<u8> = pages
            .iter()
            .flat_map(|page| with_unknown_fields(&decode(page)))
            .collect();

        let mut state = DatasetState::default();
        state.apply(&decode(&later)).expect("applies");
        assert_eq!(state, written);
        assert_eq!(state_as_root_pages(&state, 1), pages);
    }

    /// Table `id` of `state` refuses `action` with `error`, alone and inside a
    /// [`p::Prepare`], and nothing of the record that holds it applies.
    fn assert_refused(state: &DatasetState, action: Action, error: &crate::ApplyError) {
        let advance = Action::new(Kind::AdvanceSeq(p::AdvanceSeq {
            table_id: "id".into(),
            to: 20,
        }));
        let record = Record {
            committed_unix_ms: 0,
            actions: vec![advance, action],
        };
        let mut after = state.clone();
        assert_eq!(after.apply(&record).as_ref(), Err(error));
        assert_eq!(&after, state, "applied nothing: {error}");

        let prepare = Record {
            committed_unix_ms: 0,
            actions: vec![Action::new(Kind::Prepare(p::Prepare {
                txn: "txn".into(),
                footprint: vec!["id".into()],
                actions: prost::Message::encode_to_vec(&record),
            }))],
        };
        assert_eq!(after.apply(&prepare).as_ref(), Err(error), "in a Prepare");
        assert_eq!(&after, state, "prepared nothing: {error}");
    }

    /// A removal whose `Select` value this build does not know is refused, alone
    /// and inside a [`p::Prepare`], and nothing of its record applies.
    #[test]
    fn an_unknown_selection_is_refused() {
        let table_id = || "id".to_string();
        let ids = || vec!["old".to_string()];
        let select = 3;
        let by_snapshot = |snapshot: &str| p::RemoveBySnapshot {
            table_id: table_id(),
            select,
            snapshot_ids: vec![snapshot.to_string()],
        };
        let inlined = || p::RemoveInlined {
            table_id: table_id(),
            select,
            ids: ids(),
        };
        let mut state = DatasetState::default();
        state.tables.insert("id".into(), full_table());
        for removal in [
            Kind::RemoveFiles(by_snapshot("old")),
            Kind::ForgetSnapshots(by_snapshot("gone")),
            Kind::RemoveGroups(p::RemoveGroups {
                table_id: table_id(),
                select,
                snapshot_ids: ids(),
                ..Default::default()
            }),
            Kind::RemoveDeleteFiles(p::RemoveDeleteFiles {
                table_id: table_id(),
                select,
                ids: ids(),
                ..Default::default()
            }),
            Kind::RemoveInlinedData(inlined()),
            Kind::RemoveInlinedDeletes(inlined()),
            Kind::SetInlinedDeletesPublished(p::SetInlinedDeletesPublished {
                table_id: table_id(),
                select,
                ids: ids(),
                ..Default::default()
            }),
        ] {
            let removal = Action::new(removal);
            let error = crate::ApplyError::UnknownSelect {
                action: removal.name(),
                table_id: table_id(),
                select,
            };
            assert_refused(&state, removal, &error);
        }
    }

    /// A deletion vector in a format this build does not know is refused, alone
    /// and inside a [`p::Prepare`], and nothing of its record applies.
    #[test]
    fn an_unknown_deletion_vector_format_is_refused() {
        let mut state = DatasetState::default();
        state.tables.insert("id".into(), full_table());
        for (inline, format) in [
            (false, "arrow_ipc_v2"),
            (false, p::INLINE_DELETION_FORMAT),
            (false, ""),
            (true, "inline_v2"),
            (true, p::DELETION_OBJECT_FORMAT),
        ] {
            let vector = p::DvEntry {
                id: "new".into(),
                path: "new".into(),
                format: format.into(),
                inline: inline.then(|| p::InlineDeletes {
                    encoding: p::InlineDeletesEncoding::SortedKeys as i32,
                    payload: vec![1, 7],
                }),
                ..Default::default()
            };
            let add = crate::state::add_delete_files_action("id", vec![vector], inline);
            let error = crate::ApplyError::UnknownDeletionFormat {
                action: add.name(),
                table_id: "id".into(),
                path: "new".into(),
                format: format.into(),
            };
            assert_refused(&state, add, &error);
        }
    }

    /// The actions of a [`p::Prepare`] stay encoded as they were written, so an
    /// unknown field in one lasts through checkpoints until its `Resolve`. An
    /// unknown action kind is refused, inside a `Prepare` as anywhere else.
    #[test]
    fn a_prepared_action_keeps_an_unknown_field_until_it_resolves() {
        let one = |kind| Record {
            committed_unix_ms: 0,
            actions: vec![Action::new(kind)],
        };
        let prepare = |actions| {
            one(Kind::Prepare(p::Prepare {
                txn: "txn".into(),
                footprint: vec!["id".into()],
                actions,
            }))
        };
        let holds_it = |state: &DatasetState| {
            let checkpoint = prost::Message::encode_to_vec(&state_as_root(state));
            let field = unknown_field();
            checkpoint.windows(field.len()).any(|bytes| bytes == field)
        };
        let mut state = DatasetState::default();
        state.tables.insert("id".into(), full_table());

        let no_kind = field(1, &unknown_field());
        assert_eq!(
            state.clone().apply(&decode(&no_kind)),
            Err(crate::ApplyError::EmptyAction)
        );
        assert!(state.clone().apply(&prepare(no_kind)).is_err());

        let advance = with_unknown_fields(&one(Kind::AdvanceSeq(p::AdvanceSeq {
            table_id: "id".into(),
            to: 20,
        })));
        state.apply(&prepare(advance)).expect("prepares");
        for _ in 0..2 {
            assert!(holds_it(&state), "the checkpoint keeps the field");
            let checkpoint = prost::Message::encode_to_vec(&state_as_root(&state));
            state = DatasetState::default();
            state.apply(&decode(&checkpoint)).expect("replays");
        }
        state
            .apply(&one(Kind::Resolve(p::Resolve {
                txn: "txn".into(),
                footprint: vec!["id".into()],
                commit: true,
            })))
            .expect("commits");
        assert_eq!(state.tables["id"].seq, 20);
        assert!(!holds_it(&state), "the next checkpoint drops it");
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
