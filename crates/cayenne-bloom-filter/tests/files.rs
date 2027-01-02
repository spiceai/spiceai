/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Files written with zone filters, read back: the rows of every equality and `IN`
//! filter are those of the source rows, and the zones that hold none are skipped.

#![expect(
    clippy::expect_used,
    reason = "a test helper fails the test it is called from"
)]

use std::future::ready;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cayenne_bloom_filter::{METADATA_KEY, ZONE_ROWS, layout_reader, with_zone_filters};
use futures::{StreamExt as _, stream};
use parquet::bloom_filter::Sbbf;
use vortex::VortexSessionDefault as _;
use vortex::array::arrays::{
    ChunkedArray, ConstantArray, PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex::array::builders::dict::dict_encode;
use vortex::array::stream::{ArrayStreamAdapter, ArrayStreamExt as _};
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, IntoArray as _, VortexSessionExecute as _};
use vortex::buffer::ByteBuffer;
use vortex::dtype::{DType, Nullability};
use vortex::expr::{Expression, and, eq, get_item, gt, in_list, list_contains, lit, or, root};
use vortex::file::{
    OpenOptionsSessionExt as _, VortexFile, VortexWriteOptions, WriteOptionsSessionExt as _,
    WriteStrategyBuilder,
};
use vortex::io::session::RuntimeSessionExt as _;
use vortex::io::{IoBuf, VortexWrite};
use vortex::layout::LayoutReaderRef;
use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex::mask::Mask;
use vortex::scalar::Scalar;
use vortex::session::VortexSession;

const ZONES: usize = 6;
const ROWS: usize = ZONES * ZONE_ROWS - 1_000;

fn session() -> VortexSession {
    VortexSession::default().with_tokio()
}

/// A number with no order between neighbouring rows, distinct for each.
fn mix(row: usize) -> u64 {
    (row as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

/// A number as if drawn at random for each row, which `mix` is not once reduced.
fn random(row: usize) -> u64 {
    let mixed = (mix(row) ^ (mix(row) >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^ (mixed >> 31)
}

fn column(name: &str, rows: usize) -> ArrayRef {
    let rows = 0..rows;
    match name {
        "id" => VarBinViewArray::from_iter_str(rows.map(|row| format!("{:032x}", mix(row))))
            .into_array(),
        "sparse_id" => VarBinViewArray::from_iter_nullable_str(
            rows.map(|row| (!row.is_multiple_of(3)).then(|| format!("{:016x}", mix(row)))),
        )
        .into_array(),
        "bytes" => {
            VarBinViewArray::from_iter_bin(rows.map(|row| mix(row).to_be_bytes())).into_array()
        }
        "unsigned" => PrimitiveArray::from_iter(rows.map(mix)).into_array(),
        "signed" => PrimitiveArray::from_option_iter(
            rows.map(|row| (!row.is_multiple_of(5)).then(|| mix(row).cast_signed())),
        )
        .into_array(),
        "narrow" => PrimitiveArray::from_iter(rows.map(|row| {
            i32::from_le_bytes([
                mix(row).to_le_bytes()[7],
                mix(row).to_le_bytes()[6],
                mix(row).to_le_bytes()[5],
                mix(row).to_le_bytes()[4],
            ])
        }))
        .into_array(),
        "ordered" => PrimitiveArray::from_iter(rows.map(|row| row as u64)).into_array(),
        "few" => {
            VarBinViewArray::from_iter_str(rows.map(|row| format!("pod-{}", random(row) % 500)))
                .into_array()
        }
        "trace" => VarBinViewArray::from_iter_str(rows.map(|row| id(row / 8))).into_array(),
        "long_trace" => VarBinViewArray::from_iter_str(rows.map(|row| id(row / 20))).into_array(),
        "scattered_trace" => {
            let trace = |row: usize| (row / 400) * 20 + row % 20;
            VarBinViewArray::from_iter_str(rows.map(|row| id(trace(row)))).into_array()
        }
        "busy_trace" => {
            VarBinViewArray::from_iter_str(rows.map(|row| id(busy_trace(row)))).into_array()
        }
        "mostly_empty" => VarBinViewArray::from_iter_str(rows.map(|row| {
            if row.is_multiple_of(3) {
                id(row)
            } else {
                String::new()
            }
        }))
        .into_array(),
        "braced" => {
            VarBinViewArray::from_iter_str(rows.map(|row| format!("{{{:032x}}}", mix(row))))
                .into_array()
        }
        "tagged" => VarBinViewArray::from_iter_bin(
            rows.map(|row| [&b"[\""[..], &mix(row).to_be_bytes()].concat()),
        )
        .into_array(),
        "user" => PrimitiveArray::from_iter(rows.map(|row| random(row) % 50_000)).into_array(),
        // Nanoseconds within an hour, or 0 where the time is not known.
        "time" => PrimitiveArray::from_iter(rows.map(|row| {
            if row.is_multiple_of(50) {
                0
            } else {
                1_800_000_000_000_000_000 + random(row) % 3_600_000_000_000
            }
        }))
        .into_array(),
        "series" => {
            PrimitiveArray::from_iter(rows.map(|row| random(row / ZONE_ROWS * 600 + row % 600)))
                .into_array()
        }
        "rare" => PrimitiveArray::from_option_iter(
            rows.map(|row| row.is_multiple_of(50).then(|| random(row))),
        )
        .into_array(),
        "pod_of_run" => VarBinViewArray::from_iter_str(
            rows.map(|row| format!("pod-{}", mix(row / 1_000) % 500)),
        )
        .into_array(),
        "late" => PrimitiveArray::from_iter(
            rows.map(|row| (row / 8 - if row.is_multiple_of(200) { row / 16 } else { 0 }) as u64),
        )
        .into_array(),
        "document" => {
            VarBinViewArray::from_iter_str(rows.map(|row| format!("{{\"id\":\"{:x}\"}}", mix(row))))
                .into_array()
        }
        "text" => VarBinViewArray::from_iter_str(rows.map(|row| format!("{:0200x}", mix(row))))
            .into_array(),
        "float" => {
            #[expect(clippy::cast_precision_loss, reason = "any float will do")]
            let values = rows.map(|row| mix(row) as f64);
            PrimitiveArray::from_iter(values).into_array()
        }
        other => panic!("no column '{other}'"),
    }
}

/// The trace of `row` when 1,000 are open at a time, each of about 20 rows.
fn busy_trace(row: usize) -> usize {
    let slot = usize::try_from(random(row) % 1_000).expect("small");
    // Each slot starts its next trace every 20,000 rows, at a row of its own.
    slot + 1_000 * ((row + slot * 20) / 20_000)
}

/// A file of `rows` rows of `names`, with filters for the columns that call for them.
async fn file_of(session: &VortexSession, names: &[&str], rows: usize) -> ByteBuffer {
    let table = StructArray::from_fields(
        &names
            .iter()
            .map(|name| (*name, column(name, rows)))
            .collect::<Vec<_>>(),
    )
    .expect("columns of one length");
    write(session, table, &[]).await
}

/// `table` as a file, with filters for its columns but those of `except`.
async fn write(session: &VortexSession, table: StructArray, except: &[&str]) -> ByteBuffer {
    let filters = with_zone_filters(
        WriteStrategyBuilder::from_session(session),
        except.iter().map(|name| (*name, None)),
    );
    write_as(filters.configure(session.write_options()), table).await
}

async fn write_as(options: VortexWriteOptions, table: StructArray) -> ByteBuffer {
    let mut file = Vec::new();
    options
        .write(&mut file, table.into_array().to_array_stream())
        .await
        .expect("write the file");
    ByteBuffer::from(file)
}

fn open(session: &VortexSession, file: &ByteBuffer) -> VortexFile {
    session
        .open_options()
        .open_buffer(file.clone())
        .expect("open")
}

/// The top-level columns of `file` that have filters.
fn filtered_columns(session: &VortexSession, file: &ByteBuffer) -> Vec<String> {
    cayenne_bloom_filter::filtered_columns(open(session, file).footer())
        .expect("filters")
        .iter()
        .map(ToString::to_string)
        .collect()
}

/// The rows of `file` a scan for `filter` returns, by the row number each holds in
/// `ordered`, and how many zones its pruning leaves.
async fn scan(
    session: &VortexSession,
    file: &ByteBuffer,
    filter: &Expression,
) -> (Vec<u64>, usize) {
    let file = open(session, file);
    let reader = layout_reader(&file).expect("reader");
    let rows = cayenne_bloom_filter::scan(&file)
        .expect("scan")
        .with_projection(
            get_item("ordered", root())
                .bind(file.dtype())
                .expect("bind"),
        )
        .with_filter(filter.bind(file.dtype()).expect("bind"))
        .into_array_stream()
        .expect("stream")
        .read_all()
        .await
        .expect("read")
        .execute::<PrimitiveArray>(&mut session.create_execution_ctx())
        .expect("row numbers");
    let bound = filter.bind(reader.dtype()).expect("bind");
    let rows_in_file = usize::try_from(reader.row_count()).expect("rows");
    let left = reader
        .pruning_evaluation(
            &(0..reader.row_count()),
            &bound,
            Mask::new_true(rows_in_file),
        )
        .expect("prune")
        .await
        .expect("prune");
    if !reader.can_prune_file(&bound).expect("file statistics") {
        // What a scan asks for each of its splits.
        let split = reader
            .split_pruning_evaluation(
                &(0..reader.row_count()),
                &bound,
                Mask::new_true(rows_in_file),
            )
            .expect("prune")
            .await
            .expect("prune");
        assert_eq!(split, left, "{filter}");
    }
    let zones = (0..rows_in_file)
        .step_by(ZONE_ROWS)
        .filter(|&row| left.value(row))
        .count();
    (rows.as_slice::<u64>().to_vec(), zones)
}

const FILTERED: [&str; 6] = ["id", "sparse_id", "bytes", "unsigned", "signed", "narrow"];

/// The first zone with values decides: identifiers and unordered integers and binary
/// values get filters, also when many rows in a row, or here and there, share one. An
/// ordered column does not, even with a few late values, nor do one of few values, long
/// text, JSON documents and floats, or any column of a file with less than one full zone.
#[tokio::test]
async fn filters_are_written_for_the_columns_worth_one() {
    let session = session();
    let filtered = [
        &FILTERED[..],
        &[
            "trace",
            "long_trace",
            "scattered_trace",
            "busy_trace",
            "mostly_empty",
            "braced",
            "tagged",
        ],
    ]
    .concat();
    let not = [
        "user",
        "time",
        "series",
        "rare",
        "ordered",
        "late",
        "few",
        "pod_of_run",
        "document",
        "text",
        "float",
    ];
    let names = [&filtered[..], &not].concat();
    let file = file_of(&session, &names, ROWS).await;
    assert_eq!(filtered_columns(&session, &file), filtered);
    let small = file_of(&session, &names, ZONE_ROWS - 1).await;
    assert_eq!(filtered_columns(&session, &small), Vec::<String>::new());

    // One zone shows only whether its second half has other values than its first. That
    // of "busy_trace" has mostly the same ones.
    let lone = file_of(&session, &names, ZONE_ROWS).await;
    let mut turned_over = filtered.clone();
    turned_over.retain(|&name| name != "busy_trace");
    assert_eq!(filtered_columns(&session, &lone), turned_over);

    let table =
        StructArray::from_fields(&[("id", column("id", ROWS)), ("bytes", column("bytes", ROWS))])
            .expect("columns of one length");
    let file = write(&session, table, &["id"]).await;
    assert_eq!(filtered_columns(&session, &file), ["bytes"]);
}

/// A column whose first segment of filters shows that the same values are in every zone
/// has none, and is stored as one without filters is. One whose values come and go over
/// a few zones has them.
#[tokio::test]
async fn a_long_column_is_judged_by_its_first_segment_of_zones() {
    let session = session();
    let rows = 40 * ZONE_ROWS + 7;
    let names = ["few", "busy_trace", "ordered"];
    let file = file_of(&session, &names, rows).await;
    assert_eq!(filtered_columns(&session, &file), ["busy_trace"]);

    let few = ["few", "ordered"];
    let table = StructArray::from_fields(&few.map(|name| (name, column(name, rows))))
        .expect("columns of one length");
    assert_eq!(
        file_of(&session, &few, rows).await,
        write(&session, table, &["few"]).await
    );

    let last = busy_trace(rows - 1);
    let expected: Vec<u64> = (0..rows)
        .filter(|&row| busy_trace(row) == last)
        .map(|row| row as u64)
        .collect();
    let lookup = eq(get_item("busy_trace", root()), lit(id(last)));
    let (found, zones) = scan(&session, &file, &lookup).await;
    assert_eq!(found, expected);
    assert!(zones <= 8, "{zones} of 41 zones left");

    let pod = eq(get_item("few", root()), lit("pod-7"));
    let expected: Vec<u64> = (0..rows)
        .filter(|&row| random(row) % 500 == 7)
        .map(|row| row as u64)
        .collect();
    assert_eq!(scan(&session, &file, &pod).await.0, expected);
}

/// The value of `row` in a filtered column as Parquet's plain encoding.
fn plain(name: &str, row: usize) -> Option<Vec<u8>> {
    let value = mix(row);
    match name {
        "id" => Some(format!("{value:032x}").into_bytes()),
        "sparse_id" => (!row.is_multiple_of(3)).then(|| format!("{value:016x}").into_bytes()),
        "bytes" => Some(value.to_be_bytes().to_vec()),
        "unsigned" => Some(value.to_le_bytes().to_vec()),
        "signed" => (!row.is_multiple_of(5)).then(|| value.to_le_bytes().to_vec()),
        "narrow" => Some(value.to_be_bytes()[..4].to_vec()),
        other => panic!("column '{other}' is not filtered"),
    }
}

/// The filter the `parquet` crate builds of each zone of a column.
fn parquet_filters(name: &str) -> Vec<Sbbf> {
    (0..ROWS)
        .step_by(ZONE_ROWS)
        .map(|zone| {
            let mut filter = Sbbf::new(&[0; ZONE_ROWS]);
            for value in (zone..ROWS.min(zone + ZONE_ROWS)).filter_map(|row| plain(name, row)) {
                filter.insert(value.as_slice());
            }
            filter
        })
        .collect()
}

/// A lookup of a value returns its row, whichever zone holds it, and reads no zone
/// that the `parquet` crate's filter of the zone excludes. One of an absent value
/// returns none.
#[tokio::test]
async fn an_equality_lookup_skips_the_zones_without_the_value() {
    let session = session();
    let names = [&FILTERED[..], &["ordered"]].concat();
    let file = file_of(&session, &names, ROWS).await;
    let ctx = &mut session.create_execution_ctx();
    for name in FILTERED {
        let values = column(name, ROWS);
        let filters = parquet_filters(name);
        let (mut lookups, mut may_hold) = (0, 0);
        for row in (1..ROWS).step_by(911) {
            let Some(value) = plain(name, row) else {
                continue;
            };
            let allowed = filters
                .iter()
                .filter(|filter| filter.check(value.as_slice()))
                .count();
            let expected: Vec<u64> = (0..ROWS)
                .filter(|&other| plain(name, other).as_ref() == Some(&value))
                .map(|row| row as u64)
                .collect();
            let value = values.execute_scalar(row, ctx).expect("value");
            let (rows, zones) =
                scan(&session, &file, &eq(get_item(name, root()), lit(value))).await;
            assert_eq!(rows, expected, "{name}: row {row}");
            assert!(
                (1..=allowed).contains(&zones),
                "{name}: row {row}: {zones} zones left, {allowed} may hold it"
            );
            lookups += 1;
            may_hold += allowed;
        }
        assert!(lookups > 30, "{name}: {lookups} lookups");
        assert!(
            may_hold < lookups * ZONES / 2,
            "{name}: {may_hold} zones may hold {lookups} values"
        );
    }
    let absent = eq(
        get_item("id", root()),
        lit(format!("{:032x}", mix(ROWS + 7))),
    );
    assert_eq!(scan(&session, &file, &absent).await.0, Vec::<u64>::new());
}

/// An `IN` list is looked up value by value; a NULL in it matches nothing, and a list
/// too long to look up returns its rows all the same.
#[tokio::test]
async fn an_in_list_skips_the_zones_without_any_of_its_values() {
    let session = session();
    let file = file_of(&session, &["id", "ordered"], ROWS).await;
    // A list's values are nullable only when one of them is NULL, as Cayenne's
    // conversion of an `IN` list has it.
    let list = |rows: &[Option<usize>], in_sql: bool| {
        let nullability = Nullability::from(rows.contains(&None));
        let values = rows.iter().map(|row| match row {
            Some(row) => Scalar::utf8(format!("{:032x}", mix(*row)), nullability),
            None => Scalar::null(DType::Utf8(nullability)),
        });
        let list = Scalar::list(
            DType::Utf8(nullability),
            values.collect::<Vec<_>>(),
            Nullability::Nullable,
        );
        if in_sql {
            in_list(get_item("id", root()), lit(list))
        } else {
            list_contains(lit(list), get_item("id", root()))
        }
    };

    let looked_for = [Some(5), Some(4 * ZONE_ROWS + 9), Some(ROWS + 3)];
    let allowed = parquet_filters("id")
        .iter()
        .filter(|filter| {
            looked_for
                .iter()
                .flatten()
                .any(|&row| filter.check(format!("{:032x}", mix(row)).as_bytes()))
        })
        .count();
    assert!(allowed < ZONES, "{allowed} zones may hold a value");
    for looked_for in [&looked_for[..], &[&looked_for[..], &[None]].concat()] {
        for in_sql in [true, false] {
            let (rows, zones) = scan(&session, &file, &list(looked_for, in_sql)).await;
            assert_eq!(rows, [5, 4 * ZONE_ROWS as u64 + 9]);
            assert_eq!(zones, allowed, "{looked_for:?} {in_sql}");
        }
    }

    let many: Vec<usize> = (0..ROWS).step_by(97).collect();
    let (rows, zones) = scan(
        &session,
        &file,
        &list(&many.iter().copied().map(Some).collect::<Vec<_>>(), true),
    )
    .await;
    assert_eq!(rows, many.iter().map(|&row| row as u64).collect::<Vec<_>>());
    assert_eq!(zones, ZONES);
}

/// The columns of a file with filters are stored as those of one without, and a reader
/// that does not look for the filters reads its rows.
#[tokio::test]
async fn a_reader_that_does_not_know_of_the_filters_reads_the_file() {
    let session = session();
    let table = |names: &[&str]| {
        let columns: Vec<_> = names
            .iter()
            .map(|name| (*name, column(name, ROWS)))
            .collect();
        StructArray::from_fields(&columns).expect("columns of one length")
    };
    let names = [&FILTERED[..], &["ordered", "few"]].concat();
    let with = write(&session, table(&names), &[]).await;
    assert_eq!(filtered_columns(&session, &with), FILTERED);
    let options = session
        .write_options()
        .with_strategy(WriteStrategyBuilder::from_session(&session).build());
    let without = write_as(options, table(&names)).await;
    let (with, without) = (open(&session, &with), open(&session, &without));
    let layout = |file: &VortexFile| file.footer().layout().display_tree().to_string();
    assert_eq!(layout(&with), layout(&without));

    let ids = async |file: &VortexFile| {
        file.scan()
            .expect("scan")
            .with_projection(
                get_item("ordered", root())
                    .bind(file.dtype())
                    .expect("bind"),
            )
            .with_filter(id_is(ZONE_ROWS + 9).bind(file.dtype()).expect("bind"))
            .into_array_stream()
            .expect("stream")
            .read_all()
            .await
            .expect("read")
            .execute::<PrimitiveArray>(&mut session.create_execution_ctx())
            .expect("row numbers")
            .as_slice::<u64>()
            .to_vec()
    };
    assert_eq!(ids(&with).await, [ZONE_ROWS as u64 + 9]);
    assert_eq!(ids(&without).await, [ZONE_ROWS as u64 + 9]);
}

/// A file that says it has filters and does not is an error, not a guess.
#[tokio::test]
async fn filters_that_are_not_where_the_footer_says_are_an_error() {
    let session = session();
    let table = StructArray::from_fields(&[("id", column("id", ROWS))]).expect("a column");
    let options = session
        .write_options()
        .with_metadata_segment(METADATA_KEY, ByteBuffer::from(vec![1]));
    let file = open(&session, &write_as(options, table).await);
    let error = layout_reader(&file).err().expect("no filters");
    assert!(
        error.to_string().contains("does not describe its filters"),
        "{error}"
    );
}

/// A filter of a column whose values are all NULL after its first zone, and a value
/// in the last, short zone.
#[tokio::test]
async fn empty_and_partial_zones_are_filtered_like_the_rest() {
    let session = session();
    let values = PrimitiveArray::from_option_iter(
        (0..ROWS).map(|row| (row < ZONE_ROWS || row == ROWS - 1).then(|| mix(row).cast_signed())),
    );
    let table = StructArray::try_new(
        ["value", "ordered"].into(),
        vec![values.into_array(), column("ordered", ROWS)],
        ROWS,
        Validity::NonNullable,
    )
    .expect("columns");
    let file = write(&session, table, &[]).await;
    assert_eq!(filtered_columns(&session, &file), ["value"]);
    for row in [0, ZONE_ROWS - 1, ROWS - 1] {
        let lookup = eq(
            get_item("value", root()),
            lit(Scalar::primitive(
                mix(row).cast_signed(),
                Nullability::Nullable,
            )),
        );
        let (rows, zones) = scan(&session, &file, &lookup).await;
        assert_eq!((rows, zones), (vec![row as u64], 1), "row {row}");
    }
}

fn id(row: usize) -> String {
    format!("{:032x}", mix(row))
}

fn id_is(row: usize) -> Expression {
    eq(get_item("id", root()), lit(id(row)))
}

/// Whichever chunks and encodings a column arrives in, its filters are of its zones.
#[tokio::test]
async fn a_column_of_any_chunks_and_encodings_is_filtered_by_zone() {
    let session = session();
    let ctx = &mut session.create_execution_ctx();
    let ids = column("id", ROWS);
    let repeated = 3 * ZONE_ROWS - 40..3 * ZONE_ROWS + 60;
    let mut chunks = Vec::new();
    let mut start = 0;
    for (turn, rows) in [1, 7_000, 9_001, 100, 20_000].iter().cycle().enumerate() {
        let end = ROWS.min(start + rows);
        for part in [
            start..end.min(repeated.start),
            start.max(repeated.start)..end.min(repeated.end),
            start.max(repeated.end)..end,
        ] {
            if part.is_empty() {
                continue;
            }
            let chunk = ids.slice(part.clone()).expect("slice");
            chunks.push(
                if part.start >= repeated.start && part.end <= repeated.end {
                    ConstantArray::new(id(ROWS + 1).as_str(), part.len()).into_array()
                } else if turn % 2 == 0 {
                    dict_encode(&chunk, ctx).expect("encode").into_array()
                } else {
                    chunk
                },
            );
        }
        start = end;
        if start == ROWS {
            break;
        }
    }
    let ids = ChunkedArray::from_iter(chunks).into_array();
    let table = StructArray::from_fields(&[("id", ids), ("ordered", column("ordered", ROWS))])
        .expect("columns of one length");
    let file = write(&session, table, &[]).await;
    assert_eq!(filtered_columns(&session, &file), ["id"]);

    for row in (0..ROWS).step_by(1_999).chain([ZONE_ROWS - 1, ZONE_ROWS]) {
        let (rows, zones) = scan(&session, &file, &id_is(row)).await;
        assert_eq!(rows, [row as u64]);
        assert!(zones < ZONES, "row {row}: {zones} zones left");
    }
    let (rows, _) = scan(&session, &file, &id_is(ROWS + 1)).await;
    assert_eq!(rows, repeated.map(|row| row as u64).collect::<Vec<_>>());
}

/// Zones that hold only NULLs do not decide; an empty string is a value.
#[tokio::test]
async fn a_column_is_judged_by_its_first_zone_with_values() {
    let session = session();
    let first = 2 * ZONE_ROWS + 10;
    let table = |nulls: usize, rows: usize| {
        let ids = VarBinViewArray::from_iter_nullable_str((0..rows).map(|row| match row {
            _ if row < nulls => None,
            _ if row == nulls => Some(String::new()),
            _ => Some(id(row)),
        }));
        StructArray::try_new(
            ["id", "ordered"].into(),
            vec![ids.into_array(), column("ordered", rows)],
            rows,
            Validity::NonNullable,
        )
        .expect("columns")
    };
    let file = write(&session, table(first, ROWS), &[]).await;
    assert_eq!(filtered_columns(&session, &file), ["id"]);
    let empty = eq(get_item("id", root()), lit(""));
    assert_eq!(scan(&session, &file, &empty).await.0, [first as u64]);
    let (rows, zones) = scan(&session, &file, &id_is(ROWS - 1)).await;
    assert_eq!(rows, [ROWS as u64 - 1]);
    assert!(zones <= ZONES - 2, "{zones} zones left, 2 have no values");

    let mostly_null = write(&session, table(17 * ZONE_ROWS, 20 * ZONE_ROWS), &[]).await;
    assert_eq!(
        filtered_columns(&session, &mostly_null),
        Vec::<String>::new()
    );
    let row = 18 * ZONE_ROWS;
    let (rows, _) = scan(&session, &mostly_null, &id_is(row)).await;
    assert_eq!(rows, [row as u64]);
}

/// A file that can be looked at while it is written.
#[derive(Clone, Default)]
struct Written(Arc<Mutex<Vec<u8>>>);

impl VortexWrite for Written {
    fn write_all<B: IoBuf>(&mut self, buffer: B) -> impl Future<Output = std::io::Result<B>> {
        self.0
            .lock()
            .expect("lock")
            .extend_from_slice(buffer.as_slice());
        ready(Ok(buffer))
    }

    fn flush(&mut self) -> impl Future<Output = std::io::Result<()>> {
        ready(Ok(()))
    }

    fn shutdown(&mut self) -> impl Future<Output = std::io::Result<()>> {
        ready(Ok(()))
    }
}

/// Writes 10 zones of `id`, NULL in all but the last, beside 4 MiB of random bytes a
/// zone, and returns the file and how much of it was written once the ninth zone was
/// asked for.
async fn written_before_the_last_zone(options: VortexWriteOptions) -> (ByteBuffer, usize) {
    const BODY_BYTES: usize = 512;
    let rows = 10 * ZONE_ROWS;
    let ids = VarBinViewArray::from_iter_nullable_str(
        (0..rows).map(|row| (row >= 9 * ZONE_ROWS).then(|| id(row))),
    );
    let body = VarBinViewArray::from_iter_bin((0..rows).map(|row| {
        (0..BODY_BYTES / 8)
            .flat_map(|word| (mix(row * BODY_BYTES + word) ^ (mix(word) >> 7)).to_le_bytes())
            .collect::<Vec<_>>()
    }));
    let table = StructArray::try_new(
        ["id", "body", "ordered"].into(),
        vec![ids.into_array(), body.into_array(), column("ordered", rows)],
        rows,
        Validity::NonNullable,
    )
    .expect("columns")
    .into_array();
    let file = Written::default();
    let before_the_last = Arc::new(Mutex::new(0));
    let (source, sink, seen) = (table.clone(), file.clone(), Arc::clone(&before_the_last));
    let batches = stream::iter(0..10).then(move |zone| {
        let batch = source.slice(zone * ZONE_ROWS..(zone + 1) * ZONE_ROWS);
        let (sink, seen) = (sink.clone(), Arc::clone(&seen));
        async move {
            // Writing goes on meanwhile, up to a time that a slow machine needs too.
            let enough = 8 * 1024 * 1024;
            for _ in 0..if zone == 9 { 10_000 } else { 0 } {
                let written = sink.0.lock().expect("lock").len();
                *seen.lock().expect("lock") = written;
                if written >= enough {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            batch
        }
    });
    options
        .write(
            file.clone(),
            ArrayStreamAdapter::new(table.dtype().clone(), batches),
        )
        .await
        .expect("write the file");
    let file = std::mem::take(&mut *file.0.lock().expect("lock"));
    let before_the_last = *before_the_last.lock().expect("lock");
    (ByteBuffer::from(file), before_the_last)
}

/// While a column that starts with NULLs waits for values to be judged by, the rows
/// before are written: the file does not stay in memory until then.
#[tokio::test]
async fn a_column_not_yet_judged_does_not_hold_back_the_others() {
    let session = session();
    let strategy = WriteStrategyBuilder::from_session(&session);
    let plain = session
        .write_options()
        .with_strategy(strategy.clone().build());
    let (_, without) = written_before_the_last_zone(plain).await;
    let filtered = with_zone_filters(strategy, []).configure(session.write_options());
    let (file, with) = written_before_the_last_zone(filtered).await;
    eprintln!("written before the last zone: {with} bytes, {without} without filters");
    assert!(
        without >= 8 * 1024 * 1024,
        "{without} bytes without filters"
    );
    assert!(with >= 8 * 1024 * 1024, "{with} bytes with filters");
    assert_eq!(filtered_columns(&session, &file), ["id"]);
    for row in [9 * ZONE_ROWS, 10 * ZONE_ROWS - 1] {
        assert_eq!(
            scan(&session, &file, &id_is(row)).await,
            (vec![row as u64], 1)
        );
    }
}

/// `AND` and `OR` of lookups of one column, and with what a filter cannot answer.
#[tokio::test]
async fn lookups_combine() {
    let session = session();
    let file = file_of(&session, &["id", "unsigned", "ordered"], ROWS).await;
    let (one, other) = (ZONE_ROWS + 3, 4 * ZONE_ROWS + 3);
    let after = |row: usize| gt(get_item("id", root()), lit(id(row)));
    let holding = |rows: &[usize]| {
        parquet_filters("id")
            .iter()
            .filter(|filter| rows.iter().any(|&row| filter.check(id(row).as_bytes())))
            .count()
    };

    let (rows, zones) = scan(&session, &file, &or(id_is(one), id_is(other))).await;
    assert_eq!(rows, [one as u64, other as u64]);
    assert_eq!(zones, holding(&[one, other]));

    let (rows, _) = scan(&session, &file, &and(id_is(one), id_is(other))).await;
    assert_eq!(rows, Vec::<u64>::new());

    let expected: Vec<u64> = (0..ROWS)
        .filter(|&row| row == one || id(row) > id(other))
        .map(|row| row as u64)
        .collect();
    let (rows, zones) = scan(&session, &file, &or(id_is(one), after(other))).await;
    assert_eq!(rows, expected);
    assert_eq!(zones, ZONES, "a filter cannot answer a range");

    let number_is = |row: usize| eq(get_item("unsigned", root()), lit(mix(row)));
    let both = and(id_is(one), number_is(one));
    let (rows, zones) = scan(&session, &file, &both).await;
    assert_eq!(rows, [one as u64]);
    assert!(zones <= holding(&[one]), "{zones} zones left");

    let numbers = parquet_filters("unsigned");
    let expected = parquet_filters("id")
        .iter()
        .zip(&numbers)
        .filter(|(ids, numbers)| {
            ids.check(id(one).as_bytes()) || numbers.check(mix(other).to_le_bytes().as_slice())
        })
        .count();
    let (rows, zones) = scan(&session, &file, &or(id_is(one), number_is(other))).await;
    assert_eq!(rows, [one as u64, other as u64]);
    assert_eq!(zones, expected);

    let unfiltered = eq(get_item("ordered", root()), lit(other as u64));
    let (rows, _) = scan(&session, &file, &or(id_is(one), unfiltered)).await;
    assert_eq!(rows, [one as u64, other as u64]);
}

/// Records which segments a reader asks for.
struct Recorded {
    source: Arc<dyn SegmentSource>,
    asked: Mutex<Vec<SegmentId>>,
}

impl SegmentSource for Recorded {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        self.asked.lock().expect("lock").push(id);
        self.source.request(id)
    }
}

/// A range filter reads no filters, and a lookup only those of the zones it has rows
/// left in, whether or not its rows start at a zone.
#[tokio::test]
async fn only_the_filters_a_lookup_needs_are_read() {
    let session = session();
    let rows = 40 * ZONE_ROWS;
    let file = open(&session, &file_of(&session, &["id", "ordered"], rows).await);
    // Two segments of filters for each of the two columns, and the end.
    let after = file.footer().segment_map().len() - 5;
    let lengths = file.footer().segment_map()[after..]
        .iter()
        .map(|segment| segment.length)
        .collect::<Vec<_>>();
    assert_eq!(lengths, [32 * 8_192, 8 * 8_192, 0, 0, 1]);
    let segments = [after, after + 1].map(|id| SegmentId::from(u32::try_from(id).expect("small")));

    let open = || {
        let source = Arc::new(Recorded {
            source: file.segment_source(),
            asked: Mutex::default(),
        });
        let file = file
            .clone()
            .with_segment_source(Arc::clone(&source) as Arc<dyn SegmentSource>);
        (source, layout_reader(&file).expect("reader"))
    };
    let prune_by = async |(source, reader): &(Arc<Recorded>, LayoutReaderRef),
                          filter: &Expression,
                          range: Range<usize>,
                          mask: Mask| {
        source.asked.lock().expect("lock").clear();
        let left = reader
            .pruning_evaluation(
                &(range.start as u64..range.end as u64),
                &filter.bind(reader.dtype()).expect("bind"),
                mask,
            )
            .expect("prune")
            .await
            .expect("prune");
        let asked = source.asked.lock().expect("lock").clone();
        let read: Vec<usize> = (0..segments.len())
            .filter(|&segment| asked.contains(&segments[segment]))
            .collect();
        (left, read)
    };
    let prune = async |filter: &Expression, range: Range<usize>, mask: Mask| {
        prune_by(&open(), filter, range, mask).await
    };

    let row = 35 * ZONE_ROWS + 5;
    let lookup = id_is(row);
    let all = Mask::new_true(rows);
    let (left, read) = prune(
        &gt(get_item("id", root()), lit(id(row))),
        0..rows,
        all.clone(),
    )
    .await;
    assert_eq!((left.true_count(), read), (rows, vec![]), "a range filter");

    let (whole, read) = prune(&lookup, 0..rows, all).await;
    assert_eq!(read, [0, 1]);
    assert!(whole.value(row) && whole.true_count() < rows / 4);

    for range in [
        33 * ZONE_ROWS - 100..36 * ZONE_ROWS + 100,
        row..row + 1,
        row - 5..rows - 1,
    ] {
        let mask = Mask::new_true(range.len());
        let (left, read) = prune(&lookup, range.clone(), mask).await;
        assert_eq!(left, whole.slice(range.clone()), "{range:?}");
        assert_eq!(read, [1], "{range:?}");
    }

    // Only the first zone has rows left.
    let first = Mask::from_indices(rows, [7]);
    let (left, read) = prune(&lookup, 0..rows, first).await;
    assert_eq!(left.true_count(), usize::from(whole.value(7)));
    assert_eq!(read, [0]);

    // A scan prunes split by split: a lookup reads a filter for the first of them.
    let reader = open();
    for lookup in [&lookup, &id_is(9)] {
        let whole = prune(lookup, 0..rows, Mask::new_true(rows)).await.0;
        for zone in 0..40 {
            let split = zone * ZONE_ROWS..(zone + 1) * ZONE_ROWS;
            let mask = Mask::new_true(ZONE_ROWS);
            let (left, read) = prune_by(&reader, lookup, split.clone(), mask).await;
            assert_eq!(left, whole.slice(split), "zone {zone}");
            let first: &[usize] = match zone {
                0 => &[0],
                32 => &[1],
                _ => &[],
            };
            assert_eq!(read, first, "zone {zone}");
        }
    }
}
