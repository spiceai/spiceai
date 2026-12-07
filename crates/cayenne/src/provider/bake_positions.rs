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

//! What a seq-prefix bake needs to know about one data file's dead rows,
//! read no further than it has to.
//!
//! A row can only be dead if the deletion index holds an entry for its key, so
//! the bake first attributes the index's keys to files by key range: it sorts
//! them once ([`TombstonedKeys`]) and checks each file's footer key range
//! against them. A file whose range holds no tombstoned key holds no dead row,
//! and its key columns are never read. That check is exact, unlike a bloom
//! filter: it can say a file may hold a dead row when none of the keys in its
//! range is one of its rows, never the reverse. Within a file it reads, every
//! chunk is still decoded, but the same check spares the per-row probe of each
//! chunk whose key range holds no tombstoned key.
//!
//! An `Int64` key is attributed by value. Any other key is attributed by the
//! order-preserving prefix of its row encoding that [`KeyDeletionIndex`] keeps
//! per entry ([`RowKeyId::prefix`]), against the range of encodings the file's
//! leading key column allows: the row encoding of a key starts with its leading
//! column's, and each column's encoding is prefix-free and compares bytewise in
//! value order, so every key whose leading column lies in `[min, max]` encodes
//! at or above the encoding of `min` and at or below that of `max` followed by
//! `0xFF` bytes, and so do the prefixes, which never decrease as the bytes grow.
//! A composite key is therefore attributed by its leading column alone.
//!
//! For the rows it does read, the verdict is the bake's own filter at the
//! input's threshold ([`is_pk_visible_i64`] or [`is_pk_visible_row_key`] over the
//! same encoding the filter probes), and positions come from `row_idx()`, so
//! they are the file's own row numbers whatever order the scan yields chunks
//! in.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, StructArray};
use arrow::datatypes::{DataType, Int64Type, UInt64Type};
use datafusion_common::stats::Precision;
use datafusion_common::{DataFusionError, Result, ScalarValue};
use futures::StreamExt;
use object_store::ObjectStore;
use vortex::VortexSessionDefault;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::dtype::Nullability;
use vortex::expr::{get_item, pack, root};
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::layout::layouts::row_idx::row_idx;
use vortex_session::VortexSession;

use super::delete::{InsertRecordHandling, is_pk_visible_i64, is_pk_visible_row_key};
use super::deletion_index::{DeletionIndex, KeyDeletionIndex, row_key_prefix};
use crate::row_converter::RowConverter;

const POSITION: &str = "p";

/// The keys, sorted, that the deletion index holds an entry for — `Int64`
/// values, or the prefixes of row-encoded keys: the attribution side of the
/// bake's dead-row check. A key with no entry is visible to every filter, so a
/// key range that holds none of these holds no dead row.
#[derive(Debug)]
pub(crate) struct TombstonedKeys<T> {
    sorted: Vec<T>,
}

impl<T> Default for TombstonedKeys<T> {
    fn default() -> Self {
        Self { sorted: Vec::new() }
    }
}

impl<T: Ord + Copy> TombstonedKeys<T> {
    fn of_keys(keys: impl Iterator<Item = T>) -> Self {
        let mut sorted: Vec<T> = keys.collect();
        sorted.sort_unstable();
        sorted.dedup();
        Self { sorted }
    }

    /// Whether any key in `[min, max]` is tombstoned.
    #[must_use]
    pub(crate) fn any_in(&self, min: T, max: T) -> bool {
        let first = self.sorted.partition_point(|key| *key < min);
        self.sorted.get(first).is_some_and(|key| *key <= max)
    }

    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.sorted.len()
    }
}

/// One primary key column as the bake reads it.
#[derive(Debug, Clone)]
pub(crate) struct KeyColumn {
    pub(crate) name: String,
    pub(crate) data_type: DataType,
}

/// What a bake attributes dead rows with: the input's tombstones, by key kind,
/// and their keys sorted once per bake.
pub(crate) enum BakeKeys {
    /// A single `Int64` key, attributed and probed by value.
    Int64 {
        column: String,
        tombstones: Arc<DeletionIndex>,
        keys: TombstonedKeys<i64>,
    },
    /// Any other key, probed by its row encoding and attributed by the
    /// encoding's prefix over the leading column's range.
    Row {
        columns: Vec<KeyColumn>,
        tombstones: Arc<KeyDeletionIndex>,
        keys: TombstonedKeys<u128>,
        /// The encoding the bake's filter probes with.
        converter: Arc<RowConverter>,
        /// The leading column's encoding, alone: the prefix of the full one.
        leading: RowConverter,
    },
}

impl BakeKeys {
    /// Attribution for a single `Int64` key named `column`.
    #[must_use]
    pub(crate) fn int64(column: String, tombstones: Arc<DeletionIndex>) -> Self {
        let keys = TombstonedKeys::of_keys(tombstones.keys_unfused());
        Self::Int64 {
            column,
            tombstones,
            keys,
        }
    }

    /// Attribution for a key of `columns` encoded by `converter`, whose leading
    /// column `leading` encodes alone.
    #[must_use]
    pub(crate) fn row(
        columns: Vec<KeyColumn>,
        tombstones: Arc<KeyDeletionIndex>,
        converter: Arc<RowConverter>,
        leading: RowConverter,
    ) -> Self {
        let keys = TombstonedKeys::of_keys(tombstones.key_prefixes_unfused());
        Self::Row {
            columns,
            tombstones,
            keys,
            converter,
            leading,
        }
    }

    /// The distinct tombstoned keys (or prefixes) attributed.
    #[must_use]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Int64 { keys, .. } => keys.len(),
            Self::Row { keys, .. } => keys.len(),
        }
    }

    /// Whether the footer of `vxf` proves it holds no tombstoned key.
    fn footer_clear(&self, vxf: &VortexFile) -> bool {
        match self {
            Self::Int64 { column, keys, .. } => {
                footer_int64_range(vxf, column).is_some_and(|(min, max)| !keys.any_in(min, max))
            }
            Self::Row {
                columns,
                keys,
                leading,
                ..
            } => columns.first().is_some_and(|column| {
                footer_prefix_range(vxf, column, leading)
                    .is_some_and(|(min, max)| !keys.any_in(min, max))
            }),
        }
    }

    /// Whether the footer of the file at `location` proves it holds no row
    /// whose key is tombstoned. `false` when its key range is unknown.
    ///
    /// # Errors
    ///
    /// When the file cannot be opened.
    pub(crate) async fn file_clear_of(
        &self,
        store: &Arc<dyn ObjectStore>,
        location: &object_store::path::Path,
    ) -> Result<bool> {
        let (_, vxf) = open(store, location).await?;
        Ok(self.footer_clear(&vxf))
    }

    /// The rows the file at `location` holds and the positions of those the
    /// bake's filter at `threshold` removes. Reads the key columns only when
    /// the footer's key range holds a tombstoned key, and probes the rows of
    /// only the chunks whose range does.
    ///
    /// # Errors
    ///
    /// When the file cannot be opened or read, a position does not fit in
    /// `u32`, or a key column does not read back as its type.
    pub(crate) async fn dead_positions(
        &self,
        store: &Arc<dyn ObjectStore>,
        location: &object_store::path::Path,
        threshold: i64,
    ) -> Result<DeadRows> {
        let external = |e| DataFusionError::External(Box::new(e));
        let (session, vxf) = open(store, location).await?;
        let rows = vxf.row_count();
        if self.footer_clear(&vxf) {
            return Ok(DeadRows {
                rows,
                dead: Vec::new(),
                key_read: false,
                key_runs: 0,
            });
        }
        let key_names: Vec<&str> = match self {
            Self::Int64 { column, .. } => vec![column.as_str()],
            Self::Row { columns, .. } => columns.iter().map(|c| c.name.as_str()).collect(),
        };
        let projection = pack(
            key_names
                .iter()
                .enumerate()
                .map(|(i, name)| (key_field(i), get_item(*name, root())))
                .chain(std::iter::once((POSITION.to_string(), row_idx()))),
            Nullability::NonNullable,
        );
        let mut chunks = vxf
            .scan()
            .map_err(external)?
            .with_projection(projection.bind(vxf.dtype()).map_err(external)?)
            .into_stream()
            .map_err(external)?;
        let mut dead = Vec::new();
        let mut rows_read = 0_u64;
        let mut order = Vec::new();
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk.map_err(external)?;
            if chunk.is_empty() {
                continue;
            }
            let mut ctx = session.create_execution_ctx();
            let array = session
                .arrow()
                .execute_arrow(chunk, None, &mut ctx)
                .map_err(external)?;
            let batch = array.as_struct_opt().ok_or_else(|| {
                DataFusionError::Internal(format!("{location}: key read back is not a struct"))
            })?;
            let positions = batch
                .column_by_name(POSITION)
                .ok_or_else(|| {
                    DataFusionError::Internal(format!("{location}: no position column"))
                })?
                .as_primitive_opt::<UInt64Type>()
                .ok_or_else(|| {
                    DataFusionError::Internal(format!("{location}: row_idx() is not UInt64"))
                })?;
            rows_read += positions.len() as u64;
            let first_position = positions.value(0);
            let mut push = |index: usize| -> Result<()> {
                let position = u32::try_from(positions.value(index)).map_err(|_| {
                    DataFusionError::Internal(format!(
                        "{location}: row position {} exceeds u32::MAX",
                        positions.value(index)
                    ))
                })?;
                dead.push(position);
                Ok(())
            };
            match self {
                Self::Int64 {
                    tombstones, keys, ..
                } => {
                    let read = key_column(batch, 0, &DataType::Int64, location)?;
                    let read = read.as_primitive::<Int64Type>();
                    // Nulls hold no place in the key order.
                    if let Some(run) =
                        ChunkOrder::of(first_position, read.iter().flatten().map(ordered_i64_bytes))
                    {
                        order.push(run);
                    }
                    // A chunk whose key range holds no tombstoned key holds no
                    // dead row.
                    if let (Some(min), Some(max)) =
                        (arrow::compute::min(read), arrow::compute::max(read))
                        && !keys.any_in(min, max)
                    {
                        continue;
                    }
                    for (index, key) in read.iter().enumerate() {
                        // A null key matches no tombstone, as in the filter.
                        let Some(key) = key else { continue };
                        if !is_pk_visible_i64(
                            key,
                            tombstones,
                            InsertRecordHandling::Ignore,
                            Some(threshold),
                        ) {
                            push(index)?;
                        }
                    }
                }
                Self::Row {
                    columns,
                    tombstones,
                    keys,
                    converter,
                    ..
                } => {
                    let read = columns
                        .iter()
                        .enumerate()
                        .map(|(i, column)| key_column(batch, i, &column.data_type, location))
                        .collect::<Result<Vec<_>>>()?;
                    // Every row encoded and probed, nulls included, as the
                    // filter does.
                    let encoded = converter.convert_columns(&read)?;
                    if let Some(run) =
                        ChunkOrder::of(first_position, encoded.iter().map(|row| row.data()))
                    {
                        order.push(run);
                    }
                    let range = encoded
                        .iter()
                        .map(|row| row_key_prefix(row.data(), 0))
                        .fold(None, |range: Option<(u128, u128)>, prefix| {
                            Some(range.map_or((prefix, prefix), |(min, max)| {
                                (min.min(prefix), max.max(prefix))
                            }))
                        });
                    if range.is_some_and(|(min, max)| !keys.any_in(min, max)) {
                        continue;
                    }
                    for (index, row) in encoded.iter().enumerate() {
                        if !is_pk_visible_row_key(
                            row.data(),
                            tombstones,
                            InsertRecordHandling::Ignore,
                            Some(threshold),
                        ) {
                            push(index)?;
                        }
                    }
                }
            }
        }
        if rows_read != rows {
            return Err(DataFusionError::Internal(format!(
                "{location}: read {rows_read} rows of the {rows} its footer records"
            )));
        }
        dead.sort_unstable();
        dead.dedup();
        Ok(DeadRows {
            rows,
            dead,
            key_read: true,
            key_runs: ChunkOrder::runs(order),
        })
    }
}

/// What the bake learned about one file.
#[derive(Debug, Default)]
pub(crate) struct DeadRows {
    /// Rows the file holds.
    pub(crate) rows: u64,
    /// Positions of the rows the bake's filter removes, ascending.
    pub(crate) dead: Vec<u32>,
    /// Whether the key columns were read; `false` when the footer's key range
    /// alone proved the file holds no dead row.
    pub(crate) key_read: bool,
    /// Ascending runs the file's keys form in row order, nulls left out; `0`
    /// when the keys were not read. A file the bake's writer produced holds one
    /// or two (it sorts in runs larger than a file); one written in arrival
    /// order holds about one per write it merged.
    pub(crate) key_runs: u64,
}

/// The key order of one chunk of a file: where it starts, its first and last
/// keys in an encoding that compares bytewise in key order, and how many times
/// a key is less than the one before it inside the chunk.
#[derive(Debug)]
struct ChunkOrder {
    first_position: u64,
    first: Vec<u8>,
    last: Vec<u8>,
    descents: u64,
}

impl ChunkOrder {
    /// The order of `keys`, read from position `first_position` on; `None`
    /// for no keys.
    fn of<K: AsRef<[u8]>>(first_position: u64, keys: impl IntoIterator<Item = K>) -> Option<Self> {
        let mut keys = keys.into_iter();
        let first = keys.next()?.as_ref().to_vec();
        let mut descents = 0;
        let mut last = first.clone();
        for key in keys {
            let key = key.as_ref();
            if key < last.as_slice() {
                descents += 1;
            }
            last.clear();
            last.extend_from_slice(key);
        }
        Some(Self {
            first_position,
            first,
            last,
            descents,
        })
    }

    /// Ascending runs the chunks' keys form in position order: one, plus one
    /// for every descent inside a chunk or between consecutive chunks. `0`
    /// for no chunks.
    fn runs(mut chunks: Vec<Self>) -> u64 {
        chunks.sort_unstable_by_key(|chunk| chunk.first_position);
        let between = chunks
            .windows(2)
            .filter(|pair| pair[1].first < pair[0].last)
            .count() as u64;
        let inside: u64 = chunks.iter().map(|chunk| chunk.descents).sum();
        if chunks.is_empty() {
            0
        } else {
            1 + between + inside
        }
    }
}

/// `key` as bytes that compare in the order of the integers.
fn ordered_i64_bytes(key: i64) -> [u8; 8] {
    (key.cast_unsigned() ^ (1 << 63)).to_be_bytes()
}

fn key_field(index: usize) -> String {
    format!("k{index}")
}

/// Key column `index` of `batch`, as `data_type`.
fn key_column(
    batch: &StructArray,
    index: usize,
    data_type: &DataType,
    location: &object_store::path::Path,
) -> Result<ArrayRef> {
    let column = batch
        .column_by_name(&key_field(index))
        .ok_or_else(|| DataFusionError::Internal(format!("{location}: no key column {index}")))?;
    Ok(if column.data_type() == data_type {
        Arc::clone(column)
    } else {
        arrow::compute::cast(column, data_type)?
    })
}

async fn open(
    store: &Arc<dyn ObjectStore>,
    location: &object_store::path::Path,
) -> Result<(VortexSession, VortexFile)> {
    let session = VortexSession::default();
    let vxf = session
        .open_options()
        .open_object_store(store, location.clone())
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok((session, vxf))
}

/// Bounds the footer of `vxf` records for column `name`, read as `data_type`,
/// and its null count: `min` at or below every non-null value and `max` at or
/// above. A bound is taken when exact, and for a string or binary column also
/// when inexact: the footer writes those as byte-bounded aggregates
/// (`BoundedMin`/`BoundedMax`), a truncation at or below the least value and
/// a successor at or above the greatest, and records an unknown bound as
/// absent. It never marks them exact, truncated or not.
fn footer_bounds(
    vxf: &VortexFile,
    name: &str,
    data_type: &DataType,
) -> Option<(ScalarValue, ScalarValue, Precision<usize>)> {
    let (set, dtype) = vortex_datafusion::column_stats(vxf.file_stats()?, name)?;
    let stats = crate::stats::stats_set_to_column_stats(&set, &dtype, Some(data_type));
    let bounded = matches!(
        dtype,
        vortex::dtype::DType::Utf8(_) | vortex::dtype::DType::Binary(_)
    );
    let bound = |value: &Precision<ScalarValue>| {
        let value = match value {
            Precision::Exact(value) => value,
            Precision::Inexact(value) if bounded => value,
            _ => return None,
        };
        value
            .cast_to(data_type)
            .ok()
            .filter(|value| !value.is_null())
    };
    Some((
        bound(&stats.min_value)?,
        bound(&stats.max_value)?,
        stats.null_count,
    ))
}

/// The `[min, max]` the footer of `vxf` records for its `Int64` key column,
/// when both bounds are exact.
fn footer_int64_range(vxf: &VortexFile, column: &str) -> Option<(i64, i64)> {
    match footer_bounds(vxf, column, &DataType::Int64)? {
        (ScalarValue::Int64(Some(min)), ScalarValue::Int64(Some(max)), _) => Some((min, max)),
        _ => None,
    }
}

/// The range of row-encoding prefixes a key whose leading column lies in the
/// footer's bounds for `column` can have, encoded by `leading`.
///
/// `None` — no attribution — when a bound is unknown, the column may hold a
/// null (its encoding lies outside the range of the values), or it is a float,
/// whose footer bounds leave out `NaN` and do not order zeros as the encoding
/// does.
fn footer_prefix_range(
    vxf: &VortexFile,
    column: &KeyColumn,
    leading: &RowConverter,
) -> Option<(u128, u128)> {
    if column.data_type.is_floating() {
        return None;
    }
    let (min, max, nulls) = footer_bounds(vxf, &column.name, &column.data_type)?;
    if nulls != Precision::Exact(0) {
        return None;
    }
    let bounds = ScalarValue::iter_to_array([min, max]).ok()?;
    let encoded = leading.convert_columns(&[bounds]).ok()?;
    let (low, high) = (encoded.row(0), encoded.row(1));
    // The lower bound encodes below the upper one for an ascending encoding
    // and above it for a descending one; the range covers both.
    Some((
        row_key_prefix(low.data(), 0x00).min(row_key_prefix(high.data(), 0x00)),
        row_key_prefix(low.data(), 0xFF).max(row_key_prefix(high.data(), 0xFF)),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::row_converter::SortField;

    fn chunk(first_position: u64, keys: &[i64]) -> ChunkOrder {
        ChunkOrder::of(first_position, keys.iter().copied().map(ordered_i64_bytes))
            .expect("test chunks hold keys")
    }

    /// A one-column Int64 file `k` holding `keys` in row order, written as
    /// Cayenne writes a file, in an in-memory store at `path`.
    async fn int64_file(
        store: &Arc<dyn ObjectStore>,
        path: &str,
        keys: &[i64],
    ) -> object_store::path::Path {
        use arrow::array::Int64Array;
        key_file(
            store,
            path,
            DataType::Int64,
            Arc::new(Int64Array::from(keys.to_vec())),
        )
        .await
    }

    /// A one-column file `k` of `data_type` holding `keys` in row order,
    /// written as Cayenne writes a file, in an in-memory store at `path`.
    async fn key_file(
        store: &Arc<dyn ObjectStore>,
        path: &str,
        data_type: DataType,
        keys: ArrayRef,
    ) -> object_store::path::Path {
        use arrow::array::RecordBatch;
        use arrow::datatypes::{Field, Schema};
        use object_store::ObjectStoreExt as _;
        use vortex::array::stream::ArrayStreamAdapter;
        use vortex::buffer::ByteBufferMut;
        use vortex::file::WriteOptionsSessionExt;

        let schema = Arc::new(Schema::new(vec![Field::new("k", data_type, false)]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![keys]).expect("batch");
        let session = crate::provider::delta_encoding::write_session();
        let arrow = session.arrow();
        let dtype = arrow.from_arrow_schema(&schema).expect("dtype");
        let chunk = arrow.from_arrow_record_batch(batch, &schema);
        drop(arrow);
        let mut file = ByteBufferMut::empty();
        session
            .write_options()
            .write(
                &mut file,
                ArrayStreamAdapter::new(dtype, futures::stream::iter([chunk])),
            )
            .await
            .expect("write");
        let location = object_store::path::Path::from(path);
        store
            .put(&location, bytes::Bytes::from(file.freeze().to_vec()).into())
            .await
            .expect("put");
        location
    }

    /// The bake reads a file's key runs from the file itself: one for keys
    /// written in order, one per writer for keys written interleaved, while the
    /// dead row it finds is the same row in both.
    #[tokio::test]
    async fn dead_positions_report_the_key_runs_of_the_file() {
        const WRITERS: i64 = 4;
        const PER_WRITER: i64 = 3_000;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let ordered: Vec<i64> = (0..WRITERS * PER_WRITER).collect();
        let interleaved: Vec<i64> = (0..WRITERS)
            .flat_map(|w| (0..PER_WRITER).map(move |j| w + WRITERS * j))
            .collect();
        let dead_key = 4_097;
        let tombstones = Arc::new(DeletionIndex::from_map(
            [(dead_key, 20)].into_iter().collect(),
        ));
        let keys = BakeKeys::int64("k".to_string(), tombstones);
        for (name, rows, runs) in [("ordered", &ordered, 1), ("interleaved", &interleaved, 4)] {
            let location = int64_file(&store, name, rows).await;
            let read = keys
                .dead_positions(&store, &location, 10)
                .await
                .expect("dead positions read");
            let position = rows
                .iter()
                .position(|key| *key == dead_key)
                .and_then(|p| u32::try_from(p).ok())
                .expect("the dead key is in the file");
            assert_eq!(read.rows, rows.len() as u64, "{name}");
            assert_eq!(
                read.dead,
                vec![position],
                "{name}: the tombstoned key's row"
            );
            assert!(read.key_read, "{name}");
            assert_eq!(read.key_runs, runs, "{name}");
        }
    }

    /// A string key longer than the footer keeps exact bounds for: the bounds
    /// the footer records are truncated and inexact, and the prefix range taken
    /// from them still holds every key of the file, so the file's tombstoned
    /// row is found, while a key past the file's range clears it unread.
    #[tokio::test]
    async fn long_string_keys_are_attributed_through_inexact_footer_bounds() {
        use arrow::array::StringArray;
        const ROWS: usize = 3_000;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let shared = "k".repeat(200);
        let keys: Vec<String> = (0..ROWS).map(|i| format!("{shared}{i:06}")).collect();
        let location = key_file(
            &store,
            "long_keys",
            DataType::Utf8,
            Arc::new(StringArray::from(keys.clone())),
        )
        .await;

        let (_, vxf) = open(&store, &location).await.expect("open");
        let (set, dtype) = vortex_datafusion::column_stats(vxf.file_stats().expect("stats"), "k")
            .expect("footer stats for k");
        let stats = crate::stats::stats_set_to_column_stats(&set, &dtype, Some(&DataType::Utf8));
        assert!(
            matches!(stats.min_value, Precision::Inexact(_))
                && matches!(stats.max_value, Precision::Inexact(_)),
            "precondition: the footer truncates bounds of {}-byte keys (min {:?}, max {:?})",
            keys[0].len(),
            stats.min_value,
            stats.max_value
        );

        let converter = RowConverter::new(vec![SortField::new(DataType::Utf8)]).expect("converter");
        let encode = |key: &str| -> Box<[u8]> {
            let rows = converter
                .convert_columns(&[Arc::new(StringArray::from(vec![key])) as ArrayRef])
                .expect("encode");
            rows.row(0).data().into()
        };
        let bake_keys = |tombstoned: &str| {
            BakeKeys::row(
                vec![KeyColumn {
                    name: "k".to_string(),
                    data_type: DataType::Utf8,
                }],
                Arc::new(KeyDeletionIndex::from_map(
                    [(encode(tombstoned), 20)].into_iter().collect(),
                )),
                Arc::new(
                    RowConverter::new(vec![SortField::new(DataType::Utf8)]).expect("converter"),
                ),
                RowConverter::new(vec![SortField::new(DataType::Utf8)]).expect("leading"),
            )
        };

        // The first and last keys sit at the truncated bounds; a middle one
        // shares their whole retained prefix.
        for dead in [0, ROWS / 2, ROWS - 1] {
            let keys_of = bake_keys(&keys[dead]);
            assert!(
                !keys_of
                    .file_clear_of(&store, &location)
                    .await
                    .expect("footer check"),
                "row {dead}: a file holding the tombstoned key is not cleared"
            );
            let read = keys_of
                .dead_positions(&store, &location, 10)
                .await
                .expect("dead positions read");
            assert_eq!(read.rows, ROWS as u64);
            assert!(read.key_read, "row {dead}");
            assert_eq!(
                read.dead,
                vec![u32::try_from(dead).expect("position")],
                "row {dead}: the tombstoned key's row"
            );
            assert_eq!(read.key_runs, 1, "row {dead}: sorted keys form one run");
        }

        let past = bake_keys(&"l".repeat(10));
        assert!(
            past.file_clear_of(&store, &location)
                .await
                .expect("footer check"),
            "a key past the file's range clears it"
        );
        let read = past
            .dead_positions(&store, &location, 10)
            .await
            .expect("dead positions read");
        assert!(!read.key_read && read.dead.is_empty());
    }

    #[test]
    fn key_runs_count_descents_inside_and_between_chunks_in_position_order() {
        assert_eq!(ChunkOrder::runs(Vec::new()), 0, "no chunks");
        assert!(ChunkOrder::of(0, std::iter::empty::<[u8; 8]>()).is_none());
        assert_eq!(
            ChunkOrder::runs(vec![chunk(0, &[-5, -1, 0, 3])]),
            1,
            "one ascending chunk"
        );
        assert_eq!(
            ChunkOrder::runs(vec![chunk(0, &[1, 1, 2])]),
            1,
            "equal keys continue a run"
        );
        // Chunks that arrive out of position order still make one run.
        assert_eq!(
            ChunkOrder::runs(vec![
                chunk(4, &[10, 11]),
                chunk(0, &[1, 2, 3, 4]),
                chunk(6, &[12])
            ]),
            1
        );
        assert_eq!(
            ChunkOrder::runs(vec![chunk(0, &[1, 5]), chunk(2, &[3, 6])]),
            2,
            "a chunk starting below the last key before it starts a run"
        );
        assert_eq!(
            ChunkOrder::runs(vec![chunk(0, &[3, 2, 1]), chunk(3, &[0])]),
            4,
            "every descent starts a run"
        );
        // Interleaved writes: keys congruent to each writer's index.
        let interleaved: Vec<i64> = (0..4)
            .flat_map(|w| (0..8).map(move |j| w + 4 * j))
            .collect();
        assert_eq!(ChunkOrder::runs(vec![chunk(0, &interleaved)]), 4);
        // The byte order is the integer order across the sign boundary.
        assert!(ordered_i64_bytes(i64::MIN) < ordered_i64_bytes(-1));
        assert!(ordered_i64_bytes(-1) < ordered_i64_bytes(0));
        assert!(ordered_i64_bytes(0) < ordered_i64_bytes(i64::MAX));
    }

    fn keys<T: Ord + Copy>(sorted: &[T]) -> TombstonedKeys<T> {
        TombstonedKeys {
            sorted: sorted.to_vec(),
        }
    }

    #[test]
    fn any_in_finds_keys_only_inside_the_range() {
        let keys = keys(&[-5_i64, 10, 20, 30]);
        assert!(keys.any_in(10, 10), "a range of one tombstoned key");
        assert!(keys.any_in(11, 20), "upper bound is inclusive");
        assert!(keys.any_in(-100, -5), "lower bound is inclusive");
        assert!(!keys.any_in(11, 19), "between two keys");
        assert!(!keys.any_in(31, i64::MAX), "above every key");
        assert!(!keys.any_in(i64::MIN, -6), "below every key");
    }

    #[test]
    fn any_in_on_no_keys_is_false() {
        assert!(!TombstonedKeys::<i64>::default().any_in(i64::MIN, i64::MAX));
    }

    /// The prefix bounds of a leading-column range hold the prefix of every
    /// full key whose leading value lies in it, for every key type the
    /// attribution takes, composite keys included. The model is a brute-force
    /// enumeration, not the attribution code.
    #[test]
    fn prefix_bounds_hold_every_key_with_a_leading_value_in_range() {
        use arrow::array::{Int32Array, Int64Array, StringArray};
        let strings: Vec<String> = [
            "",
            "a",
            "ab",
            "abc",
            "abcdefghijklmnop",
            "abcdefghijklmnopq",
            "abcdefghijklmnopqrstuvwxyz0123456789",
            "b",
            "zz",
            "\u{00e9}t\u{00e9}",
        ]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
        let leading_values: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(strings)),
            Arc::new(Int32Array::from(vec![
                i32::MIN,
                -7,
                -1,
                0,
                1,
                7,
                1 << 20,
                i32::MAX,
            ])),
            Arc::new(Int64Array::from(vec![
                i64::MIN,
                -300,
                -1,
                0,
                255,
                256,
                257,
                i64::MAX,
            ])),
        ];
        let tails: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![i64::MIN, 0, i64::MAX])),
            Arc::new(StringArray::from(vec![
                "",
                "m",
                "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
            ])),
        ];
        for values in &leading_values {
            let leading_type = values.data_type().clone();
            let leading = RowConverter::new(vec![SortField::new(leading_type.clone())])
                .expect("leading converter");
            let scalars: Vec<ScalarValue> = (0..values.len())
                .map(|i| ScalarValue::try_from_array(values, i).expect("scalar"))
                .collect();
            for tail in &tails {
                let full = RowConverter::new(vec![
                    SortField::new(leading_type.clone()),
                    SortField::new(tail.data_type().clone()),
                ])
                .expect("full converter");
                for (lo_index, lo) in scalars.iter().enumerate() {
                    for hi in &scalars {
                        if hi < lo {
                            continue;
                        }
                        let bounds =
                            ScalarValue::iter_to_array([lo.clone(), hi.clone()]).expect("bounds");
                        let encoded = leading.convert_columns(&[bounds]).expect("encode");
                        let low = row_key_prefix(encoded.row(0).data(), 0x00);
                        let high = row_key_prefix(encoded.row(1).data(), 0xFF);
                        for (value_index, value) in scalars.iter().enumerate() {
                            if value < lo || value > hi {
                                continue;
                            }
                            for t in 0..tail.len() {
                                let key = full
                                    .convert_columns(&[
                                        values.slice(value_index, 1),
                                        tail.slice(t, 1),
                                    ])
                                    .expect("encode key");
                                let prefix = row_key_prefix(key.row(0).data(), 0x00);
                                assert!(
                                    low <= prefix && prefix <= high,
                                    "{leading_type} key {value:?}/{t} outside bounds of [{lo:?} (#{lo_index}), {hi:?}]"
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}
