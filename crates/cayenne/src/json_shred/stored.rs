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

//! The JSON key columns a data file stores: per row, the text of the value
//! under one top-level key of one JSON column ([`super::top_level_value`]), after
//! the columns the file holds for the table.
//!
//! A write chooses them from the head of its own rows before its first file
//! starts, since a file's schema is fixed when its writer opens it. A string
//! column of the table is a JSON column for the write when nearly all of the
//! head's non-NULL values are JSON objects; its stored keys are the top-level
//! keys found in at least half of the head's rows, the most frequent first, at
//! most [`MAX_KEYS_PER_COLUMN`] of them. Every file of the write stores the same
//! keys, and another write may choose others: a scan reads each file's stored
//! values where it has them and computes them from the JSON column where it
//! does not, so the choice changes what a query costs, never what it returns.
//!
//! The stored values are exact for every row, whatever the choice: each is
//! [`super::top_level_value`] of the row's document, from one walk of the
//! document for all of a column's keys.
//!
//! A rewrite (a compaction, a merge, a move to the cold tier) does not compute
//! them again from the documents of the rows it reads. It picks its keys from
//! the files it reads ([`keys_to_carry`]) and has its scan read them with the
//! rows: a file's stored values where the file stores them, and the values
//! computed from the file's JSON column where it does not, the same values a scan
//! for a query reads. The write takes the columns its input carries
//! ([`CarriedJsonKeys`]) as its stored key columns for their JSON column, so the
//! values stay exact, row for row, whatever the rewrite drops, reorders or
//! merges, and only what no input file stores is computed.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::builder::{LargeStringBuilder, StringBuilder, StringViewBuilder};
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions};
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::common::{Result, exec_err};
use futures::{Stream, StreamExt};

use super::{
    JsonKeyColumn, for_each_top_level_key, hidden_column_name, is_json_text_type,
    is_shreddable_key, top_level_value_ranges,
};

/// Rows at the head of a write that choose its stored keys.
pub(crate) const SAMPLE_ROWS: usize = 8192;

/// Most keys a file stores for one JSON column.
pub(crate) const MAX_KEYS_PER_COLUMN: usize = 16;

/// Share, in percent, of a column's non-NULL sampled values that must be JSON
/// objects for the column to be treated as JSON.
const MIN_OBJECT_PERCENT: usize = 90;

/// Share, in percent, of the sampled rows a key must be found in to be stored.
const MIN_KEY_PERCENT: usize = 50;

/// Longest key, in bytes, a file stores a column for.
const MAX_KEY_BYTES: usize = 256;

/// Distinct keys counted per column while sampling; keys first seen after this
/// many are not counted.
const MAX_COUNTED_KEYS: usize = 16_384;

/// The JSON key columns every file of one write stores, after the write's own
/// columns.
#[derive(Debug)]
pub struct StoredJsonKeys {
    columns: Vec<StoredColumn>,
    fields: Vec<FieldRef>,
    /// The number of columns in the write's schema. A batch [`Self::append`]
    /// takes holds them first, then the key columns the input carries.
    write_columns: usize,
}

/// One JSON column's stored keys.
#[derive(Debug)]
struct StoredColumn {
    /// Index of the JSON column in the write's schema.
    source: usize,
    /// The JSON column's type in the write's schema, which its stored key
    /// columns take.
    data_type: DataType,
    keys: Vec<String>,
    /// Per key, where its values come from: the column at this index of the
    /// batch [`StoredJsonKeys::append`] takes, which the input carried, stored in
    /// the string type it was carried as; or `None` to compute them from the
    /// documents.
    carried: Vec<Option<(usize, DataType)>>,
}

/// The JSON key columns a write's input holds after the columns the write
/// writes: those a rewrite's scan read with its rows (see [`keys_to_carry`]).
///
/// A column is carried when the write's schema does not have it, its name is
/// exactly [`super::hidden_column_name`] of one of the write's JSON columns and a
/// key a write could store, under the current [`super::JSON_KEY_SEMANTICS_VERSION`],
/// and it is a string column. Such a column holds, per row,
/// [`super::top_level_value`] of that row's document: a scan names a column that
/// way only for those values ([`super::JsonKeyColumn`]). Any other column the
/// write's schema lacks is not carried, and the write drops it as it always has.
#[derive(Debug, Default)]
pub struct CarriedJsonKeys {
    columns: Vec<CarriedColumn>,
}

#[derive(Debug)]
struct CarriedColumn {
    /// Index of the column in the input.
    input: usize,
    /// Index of its JSON column in the write's schema.
    source: usize,
    key: String,
    field: FieldRef,
}

impl CarriedJsonKeys {
    /// The key columns `input_schema` carries for a write of `write_schema`
    /// whose JSON columns may be `candidates` ([`StoredJsonKeys::candidates`]).
    #[must_use]
    pub fn find(write_schema: &Schema, candidates: &[usize], input_schema: &Schema) -> Self {
        let prefixes: Vec<(usize, String)> = candidates
            .iter()
            .filter_map(|&source| {
                let name = write_schema.fields().get(source)?.name();
                Some((source, hidden_column_name(name, "")))
            })
            .collect();
        let mut columns: Vec<CarriedColumn> = Vec::new();
        for (input, field) in input_schema.fields().iter().enumerate() {
            if write_schema.field_with_name(field.name()).is_ok()
                || !is_json_text_type(field.data_type())
                || columns
                    .iter()
                    .any(|column| column.field.name() == field.name())
            {
                continue;
            }
            // The column's byte length is in the prefix, so at most one matches.
            let Some((source, key)) = prefixes.iter().find_map(|(source, prefix)| {
                field
                    .name()
                    .strip_prefix(prefix.as_str())
                    .map(|key| (*source, key))
            }) else {
                continue;
            };
            if !is_storable_key(key) {
                continue;
            }
            columns.push(CarriedColumn {
                input,
                source,
                key: key.to_string(),
                field: Arc::clone(field),
            });
        }
        Self { columns }
    }

    /// Whether the input carries no key column.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// `write_schema` followed by the carried columns: the schema of the batches
    /// [`Self::attach`] returns, and [`StoredJsonKeys::append`] takes.
    #[must_use]
    pub fn schema(&self, write_schema: &Schema) -> SchemaRef {
        let mut fields: Vec<FieldRef> = write_schema.fields().iter().cloned().collect();
        fields.extend(self.columns.iter().map(|column| Arc::clone(&column.field)));
        Arc::new(Schema::new_with_metadata(
            fields,
            write_schema.metadata().clone(),
        ))
    }

    /// `written`, the rows of `input` as the write's columns, followed by the
    /// columns `input` carries, under `schema` ([`Self::schema`]).
    ///
    /// # Errors
    ///
    /// When `input` does not hold the carried columns, or `written` holds other
    /// rows.
    pub fn attach(
        &self,
        written: &RecordBatch,
        input: &RecordBatch,
        schema: &SchemaRef,
    ) -> Result<RecordBatch> {
        let rows = written.num_rows();
        if input.num_rows() != rows {
            return exec_err!(
                "Cannot carry JSON key columns: the written batch has {rows} rows and the input batch {}",
                input.num_rows()
            );
        }
        let mut columns = written.columns().to_vec();
        for column in &self.columns {
            let carried = input
                .columns()
                .get(column.input)
                .filter(|_| {
                    input
                        .schema_ref()
                        .fields()
                        .get(column.input)
                        .is_some_and(|field| field.name() == column.field.name())
                })
                .ok_or_else(|| {
                    datafusion::error::DataFusionError::Execution(format!(
                        "Cannot carry JSON key column '{}': the input batch has no such column at index {}",
                        column.field.name(),
                        column.input
                    ))
                })?;
            columns.push(Arc::clone(carried));
        }
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?)
    }

    /// The `(JSON column, key)` pairs carried, in input order.
    #[must_use]
    pub fn keys(&self, write_schema: &Schema) -> Vec<(String, String)> {
        self.columns
            .iter()
            .map(|column| {
                (
                    write_schema.field(column.source).name().clone(),
                    column.key.clone(),
                )
            })
            .collect()
    }
}

/// The key columns a rewrite reads with its rows, so the files it writes store
/// them without computing them again from the documents: per JSON column of
/// `table_schema`, the keys its input files store under the current
/// [`super::JSON_KEY_SEMANTICS_VERSION`] for at least half of the rows those files
/// hold, the most rows first, then by key, at most [`MAX_KEYS_PER_COLUMN`].
/// `files` holds, per input data file, its row count and its schema.
///
/// It is a write's own rule ([`StoredJsonKeys::choose`]: a key found in at least
/// half of the rows) applied to its inputs as a whole, with each input file's
/// choice standing for its rows: a file stores a key only when the key was in
/// half of the rows its write sampled. Taken from the files, it carries every
/// key it can, and a key it stores is computed only for rows of a file that does
/// not store it. A JSON column none of whose keys the files store for half of
/// their rows gets none here, and the write chooses that column's keys from its
/// own first rows, computing them for every row.
///
/// A scan of the rewrite's input that reads these key columns returns each
/// file's stored values where it has them and computes them from the file's JSON
/// column where it does not, so the choice changes what the rewrite costs, never
/// what it stores.
pub(crate) fn keys_to_carry(
    table_schema: &Schema,
    files: &[(u64, SchemaRef)],
) -> Vec<JsonKeyColumn> {
    let total_rows: u64 = files.iter().map(|(rows, _)| *rows).sum();
    if total_rows == 0 {
        return Vec::new();
    }
    let min_percent = u128::try_from(MIN_KEY_PERCENT).unwrap_or(u128::MAX);
    let mut carried = Vec::new();
    for source in StoredJsonKeys::candidates(table_schema, table_schema) {
        let json_column = table_schema.field(source).name();
        let prefix = hidden_column_name(json_column, "");
        let mut stored_rows: HashMap<&str, u64> = HashMap::new();
        for (rows, schema) in files {
            for field in schema.fields() {
                let Some(key) = field.name().strip_prefix(prefix.as_str()) else {
                    continue;
                };
                if is_json_text_type(field.data_type())
                    && is_storable_key(key)
                    && table_schema.field_with_name(field.name()).is_err()
                {
                    let entry = stored_rows.entry(key).or_default();
                    *entry = entry.saturating_add(*rows);
                }
            }
        }
        let mut keys: Vec<(&str, u64)> = stored_rows
            .into_iter()
            .filter(|(_, rows)| u128::from(*rows) * 100 >= u128::from(total_rows) * min_percent)
            .collect();
        keys.sort_unstable_by(|(a, a_rows), (b, b_rows)| b_rows.cmp(a_rows).then(a.cmp(b)));
        keys.truncate(MAX_KEYS_PER_COLUMN);
        carried.extend(
            keys.into_iter()
                .filter_map(|(key, _)| JsonKeyColumn::new(source, json_column, key)),
        );
    }
    carried
}

/// Whether a write may store a column for `key`: not one the `json_get_*`
/// functions read as an array index, and not longer than [`MAX_KEY_BYTES`].
fn is_storable_key(key: &str) -> bool {
    key.len() <= MAX_KEY_BYTES && is_shreddable_key(key)
}

/// How often each key was found while sampling one column.
#[derive(Default)]
struct KeyCounts {
    rows: usize,
    non_null: usize,
    objects: usize,
    /// Per key: the rows it was found in, and the last row that counted it, so a
    /// duplicate key counts once per row.
    keys: HashMap<Box<str>, (usize, usize)>,
}

impl KeyCounts {
    fn observe(&mut self, document: Option<&str>) {
        let row = self.rows;
        self.rows += 1;
        let Some(document) = document else {
            return;
        };
        self.non_null += 1;
        let keys = &mut self.keys;
        let is_object = for_each_top_level_key(document, |key| {
            if let Some((rows, last)) = keys.get_mut(key) {
                if *last != row {
                    *rows += 1;
                    *last = row;
                }
            } else if keys.len() < MAX_COUNTED_KEYS {
                keys.insert(key.into(), (1, row));
            }
        });
        if is_object {
            self.objects += 1;
        }
    }

    /// The keys to store, most frequent first: none unless the column is JSON.
    fn chosen(self, json_column: &str, taken: &Schema) -> Vec<String> {
        if self.non_null == 0 || self.objects * 100 < self.non_null * MIN_OBJECT_PERCENT {
            return Vec::new();
        }
        let rows = self.rows;
        let mut keys: Vec<(Box<str>, usize)> = self
            .keys
            .into_iter()
            .map(|(key, (found, _))| (key, found))
            .filter(|(key, found)| {
                found * 100 >= rows * MIN_KEY_PERCENT
                    && is_storable_key(key)
                    && taken
                        .field_with_name(&hidden_column_name(json_column, key))
                        .is_err()
            })
            .collect();
        keys.sort_unstable_by(|(a, a_found), (b, b_found)| b_found.cmp(a_found).then(a.cmp(b)));
        keys.truncate(MAX_KEYS_PER_COLUMN);
        keys.into_iter().map(|(key, _)| key.into_string()).collect()
    }
}

impl StoredJsonKeys {
    /// The columns of `write_schema` that may be JSON: string columns the table
    /// (`table_schema`) has.
    #[must_use]
    pub fn candidates(write_schema: &Schema, table_schema: &Schema) -> Vec<usize> {
        write_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| {
                is_json_text_type(field.data_type())
                    && table_schema
                        .field_with_name(field.name())
                        .is_ok_and(|table_field| is_json_text_type(table_field.data_type()))
            })
            .map(|(index, _)| index)
            .collect()
    }

    /// The keys a write of `write_schema` stores for its `candidates`. `None`
    /// when it stores none.
    ///
    /// For a JSON column whose key columns the input carries, they are the
    /// carried keys, read from the input: a rewrite chose them from the files it
    /// reads ([`keys_to_carry`]). For any other, they are chosen from the first
    /// [`SAMPLE_ROWS`] rows of `head`, the write's first batches, which may then be
    /// empty when the input carries keys for every candidate.
    #[must_use]
    pub fn choose(
        write_schema: &Schema,
        candidates: &[usize],
        carried: &CarriedJsonKeys,
        head: &[RecordBatch],
    ) -> Option<Self> {
        let write_columns = write_schema.fields().len();
        let mut columns = Vec::new();
        let mut fields = Vec::new();
        for &source in candidates {
            let field = write_schema.fields().get(source)?;
            // A carried column keeps the string type it was carried as: every
            // string type is the same column in a file, and converting it would
            // only copy its values.
            let carried_keys: Vec<(String, usize, DataType)> = carried
                .columns
                .iter()
                .enumerate()
                .filter(|(_, column)| column.source == source)
                .map(|(position, column)| {
                    (
                        column.key.clone(),
                        write_columns + position,
                        column.field.data_type().clone(),
                    )
                })
                .collect();
            if !carried_keys.is_empty() {
                fields.extend(carried_keys.iter().map(|(key, _, data_type)| {
                    Arc::new(Field::new(
                        hidden_column_name(field.name(), key),
                        data_type.clone(),
                        true,
                    )) as FieldRef
                }));
                let (keys, carried): (Vec<String>, Vec<Option<(usize, DataType)>>) = carried_keys
                    .into_iter()
                    .map(|(key, index, data_type)| (key, Some((index, data_type))))
                    .unzip();
                columns.push(StoredColumn {
                    source,
                    data_type: field.data_type().clone(),
                    keys,
                    carried,
                });
                continue;
            }
            let mut counts = KeyCounts::default();
            for batch in head {
                if counts.rows >= SAMPLE_ROWS {
                    break;
                }
                let Some(json) = batch.column_by_name(field.name()) else {
                    continue;
                };
                let take = (SAMPLE_ROWS - counts.rows).min(json.len());
                let json = json.slice(0, take);
                match json.data_type() {
                    DataType::Utf8 => json
                        .as_string::<i32>()
                        .iter()
                        .for_each(|doc| counts.observe(doc)),
                    DataType::LargeUtf8 => json
                        .as_string::<i64>()
                        .iter()
                        .for_each(|doc| counts.observe(doc)),
                    DataType::Utf8View => json
                        .as_string_view()
                        .iter()
                        .for_each(|doc| counts.observe(doc)),
                    _ => {}
                }
            }
            let keys = counts.chosen(field.name(), write_schema);
            if keys.is_empty() {
                continue;
            }
            fields.extend(keys.iter().map(|key| {
                Arc::new(Field::new(
                    hidden_column_name(field.name(), key),
                    field.data_type().clone(),
                    true,
                )) as FieldRef
            }));
            let carried = vec![None; keys.len()];
            columns.push(StoredColumn {
                source,
                data_type: field.data_type().clone(),
                keys,
                carried,
            });
        }
        (!columns.is_empty()).then_some(Self {
            columns,
            fields,
            write_columns,
        })
    }

    /// The candidates of `candidates` whose keys a write chooses from its head:
    /// those for which `carried` holds no key column.
    #[must_use]
    pub fn sampled(candidates: &[usize], carried: &CarriedJsonKeys) -> Vec<usize> {
        candidates
            .iter()
            .copied()
            .filter(|&source| !carried.columns.iter().any(|column| column.source == source))
            .collect()
    }

    /// How many of the stored key columns are computed from the documents, and
    /// how many are carried from the input.
    #[must_use]
    pub fn computed_and_carried(&self) -> (usize, usize) {
        self.columns.iter().flat_map(|column| &column.carried).fold(
            (0, 0),
            |(computed, carried), source| match source {
                Some(_) => (computed, carried + 1),
                None => (computed + 1, carried),
            },
        )
    }

    /// `write_schema` followed by the stored key columns: the schema of each file.
    #[must_use]
    pub fn file_schema(&self, write_schema: &Schema) -> SchemaRef {
        let mut fields: Vec<FieldRef> = write_schema.fields().iter().cloned().collect();
        fields.extend(self.fields.iter().cloned());
        Arc::new(Schema::new_with_metadata(
            fields,
            write_schema.metadata().clone(),
        ))
    }

    /// The stored key columns' `(JSON column, key)` pairs, in file order.
    #[must_use]
    pub fn keys(&self, write_schema: &Schema) -> Vec<(String, String)> {
        self.columns
            .iter()
            .flat_map(|column| {
                let name = write_schema.field(column.source).name().clone();
                column
                    .keys
                    .iter()
                    .map(move |key| (name.clone(), key.clone()))
            })
            .collect()
    }

    /// The write's columns of `batch` followed by its stored key columns, under
    /// `file_schema` ([`Self::file_schema`]). `batch` holds rows of the write's
    /// schema, then the key columns the input carries, as
    /// [`CarriedJsonKeys::attach`] returns them (none when it carries none).
    ///
    /// # Errors
    ///
    /// When `batch` does not hold the write's JSON columns as strings, holds no
    /// carried column where one is expected, or the columns do not match
    /// `file_schema`.
    pub fn append(&self, batch: &RecordBatch, file_schema: &SchemaRef) -> Result<RecordBatch> {
        let rows = batch.num_rows();
        let Some(written) = batch.columns().get(..self.write_columns) else {
            return exec_err!(
                "Cannot store JSON key columns: the written rows have {} columns, not the write's {}",
                batch.num_columns(),
                self.write_columns
            );
        };
        let mut columns = written.to_vec();
        for column in &self.columns {
            let Some(json) = written.get(column.source) else {
                return exec_err!(
                    "Cannot store JSON key columns: the written rows have no column at index {}",
                    column.source
                );
            };
            columns.extend(column.values(json.as_ref(), batch)?);
        }
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(file_schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?)
    }
}

/// Builds one stored key column in the JSON column's own string type, copying
/// each value out of its document.
enum ValueBuilder {
    Utf8(StringBuilder),
    LargeUtf8(LargeStringBuilder),
    Utf8View(StringViewBuilder),
}

impl ValueBuilder {
    fn new(data_type: &DataType, rows: usize) -> Option<Self> {
        match data_type {
            DataType::Utf8 => Some(Self::Utf8(StringBuilder::with_capacity(rows, 0))),
            DataType::LargeUtf8 => {
                Some(Self::LargeUtf8(LargeStringBuilder::with_capacity(rows, 0)))
            }
            DataType::Utf8View => Some(Self::Utf8View(StringViewBuilder::with_capacity(rows))),
            _ => None,
        }
    }

    fn append(&mut self, value: Option<&str>) {
        match self {
            Self::Utf8(builder) => builder.append_option(value),
            Self::LargeUtf8(builder) => builder.append_option(value),
            Self::Utf8View(builder) => builder.append_option(value),
        }
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Utf8(mut builder) => Arc::new(builder.finish()),
            Self::LargeUtf8(mut builder) => Arc::new(builder.finish()),
            Self::Utf8View(mut builder) => Arc::new(builder.finish()),
        }
    }
}

impl StoredColumn {
    /// Per key, [`super::top_level_value`] of every document in `json`: the
    /// column of `batch` the input carried for the key, or computed from `json`,
    /// one walk of each document for every computed key.
    fn values(&self, json: &dyn Array, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
        let mut values = Vec::with_capacity(self.keys.len());
        let mut computed = self.computed(json)?.into_iter();
        for (key, carried) in self.keys.iter().zip(&self.carried) {
            let column = match carried {
                Some((index, data_type)) => {
                    let Some(column) = batch.columns().get(*index) else {
                        return exec_err!(
                            "Cannot store JSON key '{key}': the written rows carry no column at index {index}"
                        );
                    };
                    Self::carried_values(column, json.len(), data_type)?
                }
                None => computed.next().ok_or_else(|| {
                    datafusion::error::DataFusionError::Internal(format!(
                        "No computed values for JSON key '{key}'"
                    ))
                })?,
            };
            values.push(column);
        }
        Ok(values)
    }

    /// A carried key column as the stored column it becomes, of `data_type`
    /// (the type it was carried as), holding its own values and not the buffers
    /// of the documents they were cut from. The values are the carried ones,
    /// unchanged.
    fn carried_values(column: &ArrayRef, rows: usize, data_type: &DataType) -> Result<ArrayRef> {
        if column.len() != rows {
            return exec_err!(
                "Cannot store a carried JSON key column of {} rows beside {rows} documents",
                column.len()
            );
        }
        if !is_json_text_type(column.data_type()) {
            return exec_err!(
                "Cannot store a carried JSON key column of type {}",
                column.data_type()
            );
        }
        let values = if column.data_type() == data_type {
            Arc::clone(column)
        } else {
            arrow::compute::cast(column, data_type)?
        };
        // A view column computed in place points into the buffers of the
        // documents it was cut from; copy its values out when those buffers hold
        // much more than the values, so the file stores the values alone.
        Ok(match values.as_string_view_opt() {
            Some(views) => {
                let buffers: usize = views
                    .data_buffers()
                    .iter()
                    .map(arrow::buffer::Buffer::len)
                    .sum();
                if buffers > views.total_buffer_bytes_used().saturating_mul(2) {
                    Arc::new(views.gc())
                } else {
                    values
                }
            }
            None => values,
        })
    }

    /// Per key the input does not carry, [`super::top_level_value`] of every
    /// document in `json`, in key order.
    fn computed(&self, json: &dyn Array) -> Result<Vec<ArrayRef>> {
        let keys: Vec<&str> = self
            .keys
            .iter()
            .zip(&self.carried)
            .filter(|(_, carried)| carried.is_none())
            .map(|(key, _)| key.as_str())
            .collect();
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let rows = json.len();
        let Some(mut builders) = keys
            .iter()
            .map(|_| ValueBuilder::new(json.data_type(), rows))
            .collect::<Option<Vec<_>>>()
        else {
            return exec_err!(
                "Cannot store JSON key columns of a column of type {}",
                json.data_type()
            );
        };
        let mut found: Vec<Option<Range<usize>>> = vec![None; keys.len()];
        let mut store = |document: Option<&str>| match document {
            Some(document) => {
                top_level_value_ranges(document, &keys, &mut found);
                for (builder, range) in builders.iter_mut().zip(&found) {
                    builder.append(range.clone().and_then(|range| document.get(range)));
                }
            }
            None => builders.iter_mut().for_each(|builder| builder.append(None)),
        };
        match json.data_type() {
            DataType::Utf8 => json.as_string::<i32>().iter().for_each(&mut store),
            DataType::LargeUtf8 => json.as_string::<i64>().iter().for_each(&mut store),
            DataType::Utf8View => json.as_string_view().iter().for_each(&mut store),
            other => {
                return exec_err!("Cannot store JSON key columns of a column of type {other}");
            }
        }
        // Each value is a substring of its document, so a column built in the
        // documents' own type always fits it; one in another type is cast, which
        // fails rather than overflows.
        builders
            .into_iter()
            .map(|builder| {
                let values = builder.finish();
                if values.data_type() == &self.data_type {
                    Ok(values)
                } else {
                    Ok(arrow::compute::cast(&values, &self.data_type)?)
                }
            })
            .collect()
    }
}

/// Running totals of the key values a table's writes stored.
#[derive(Debug, Default)]
pub struct StoredKeyCounts {
    computed: AtomicU64,
    carried: AtomicU64,
}

impl StoredKeyCounts {
    /// Values (rows times key columns) computed from the written documents.
    #[must_use]
    pub fn computed(&self) -> u64 {
        self.computed.load(Ordering::Relaxed)
    }

    /// Values (rows times key columns) carried from the write's input.
    #[must_use]
    pub fn carried(&self) -> u64 {
        self.carried.load(Ordering::Relaxed)
    }
}

/// `batches` with each batch's stored key columns appended, computed off the
/// async runtime with up to `parallelism` batches in flight, in order. Adds the
/// values it stores to `counts`.
pub(crate) fn append_to_stream(
    batches: impl Stream<Item = Result<RecordBatch>> + Send + 'static,
    keys: Arc<StoredJsonKeys>,
    file_schema: SchemaRef,
    parallelism: usize,
    counts: Arc<StoredKeyCounts>,
) -> impl Stream<Item = Result<RecordBatch>> + Send + 'static {
    batches
        .map(move |batch| {
            let keys = Arc::clone(&keys);
            let file_schema = Arc::clone(&file_schema);
            let counts = Arc::clone(&counts);
            async move {
                let batch = batch?;
                tokio::task::spawn_blocking(move || {
                    let written = keys.append(&batch, &file_schema)?;
                    let rows = u64::try_from(batch.num_rows()).unwrap_or(u64::MAX);
                    let (computed, carried) = keys.computed_and_carried();
                    let values = |columns: usize| {
                        rows.saturating_mul(u64::try_from(columns).unwrap_or(u64::MAX))
                    };
                    counts
                        .computed
                        .fetch_add(values(computed), Ordering::Relaxed);
                    counts.carried.fetch_add(values(carried), Ordering::Relaxed);
                    Ok(written)
                })
                .await
                .map_err(|error| {
                    datafusion::error::DataFusionError::ExecutionJoin(Box::new(error))
                })?
            }
        })
        .buffered(parallelism.max(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::{Int64Array, StringArray, StringViewArray};

    use crate::json_shred::top_level_value;

    fn schema(extra: &[&str]) -> SchemaRef {
        let mut fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("attributes", DataType::Utf8, true),
            Field::new("body", DataType::Utf8, true),
        ];
        fields.extend(
            extra
                .iter()
                .map(|name| Field::new(*name, DataType::Utf8, true)),
        );
        Arc::new(Schema::new(fields))
    }

    fn batch(schema: &SchemaRef, attributes: &[Option<String>], body: &[&str]) -> RecordBatch {
        let rows = attributes.len();
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(
                0..i64::try_from(rows).expect("fits"),
            )),
            Arc::new(
                attributes
                    .iter()
                    .map(Option::as_deref)
                    .collect::<StringArray>(),
            ),
            Arc::new(body.iter().map(|b| Some(*b)).collect::<StringArray>()),
        ];
        for _ in 3..schema.fields().len() {
            columns.push(Arc::new(StringArray::from(vec![None::<&str>; rows])));
        }
        RecordBatch::try_new(Arc::clone(schema), columns).expect("batch")
    }

    /// The keys a write stores: found in at least half of the head's rows, the
    /// most frequent first, at most 16, never an integer-like key, never one
    /// whose column name a written column already has, and none for a column
    /// whose values are not nearly all JSON objects.
    #[test]
    fn a_write_stores_the_keys_found_in_half_its_rows() {
        let colliding = hidden_column_name("attributes", "taken");
        let schema = schema(&[&colliding]);
        // 100 rows: `always` in every object (written twice in some), `half` in
        // 50, `rare` in 49, an integer key and a key named like a written column
        // in every object, and with `k_keys`, 20 keys `k00`..`k19` in 94 down to
        // 75 rows. Five rows are not objects (95% of the non-NULL ones are), one
        // is NULL.
        let attributes = |k_keys: bool| -> Vec<Option<String>> {
            (0..100)
                .map(|row| {
                    if row == 0 {
                        return None;
                    }
                    if row < 6 {
                        return Some(format!("not an object {row}"));
                    }
                    let mut members = vec![
                        "\"always\": 1".to_string(),
                        "\"0\": \"index\"".to_string(),
                        "\"taken\": 2".to_string(),
                    ];
                    if row % 2 == 0 {
                        members.push("\"always\": \"again\"".to_string());
                    }
                    if row < 56 {
                        members.push("\"half\": [1]".to_string());
                    }
                    if row >= 51 {
                        members.push("\"rare\": {}".to_string());
                    }
                    for k in 0..20 {
                        if k_keys && row >= 6 + k {
                            members.push(format!("\"k{k:02}\": {k}"));
                        }
                    }
                    Some(format!("{{{}}}", members.join(", ")))
                })
                .collect()
        };
        let body: Vec<&str> = (0..100).map(|_| "plain text").collect();
        let candidates = StoredJsonKeys::candidates(&schema, &schema);
        assert_eq!(candidates, vec![1, 2, 3]);
        let chosen = |k_keys: bool| -> Vec<String> {
            let head = [batch(&schema, &attributes(k_keys), &body)];
            StoredJsonKeys::choose(&schema, &candidates, &CarriedJsonKeys::default(), &head)
                .expect("keys")
                .keys(&schema)
                .into_iter()
                .map(|(column, key)| {
                    assert_eq!(column, "attributes", "only the JSON column stores keys");
                    key
                })
                .collect()
        };
        // `half` (50 of 100 rows) qualifies; `rare` (49) does not.
        assert_eq!(
            chosen(false),
            vec!["always".to_string(), "half".to_string()]
        );
        // 22 keys qualify; the 16 most frequent are stored, ties by name.
        let mut expected = vec!["always".to_string()];
        expected.extend((0..15).map(|k| format!("k{k:02}")));
        assert_eq!(chosen(true), expected);

        // A column whose values are mostly not objects stores nothing.
        let mostly_text: Vec<Option<String>> = (0..100)
            .map(|row| {
                Some(if row < 89 {
                    "{\"a\": 1}".to_string()
                } else {
                    "text".to_string()
                })
            })
            .collect();
        assert!(
            StoredJsonKeys::choose(
                &schema,
                &candidates,
                &CarriedJsonKeys::default(),
                &[batch(&schema, &mostly_text, &body)]
            )
            .is_none(),
            "89% objects is not a JSON column"
        );
    }

    /// Each stored value is [`top_level_value`] of its row's document, NULL where
    /// it finds none, for every string type a JSON column can have.
    #[test]
    fn stored_values_are_each_row_s_top_level_value() {
        let documents = vec![
            Some(r#"{"k": "short", "v": 1}"#),
            Some(r#"{"v": [1, oops], "k": "after a malformed value"}"#),
            None,
            Some(r#"{"k": "a value longer than twelve bytes", "k": "dup"}"#),
            Some("[1, 2]"),
            Some(""),
            Some(r#"{"v": {"nested": true}}"#),
        ];
        let keys = ["k", "v"];
        for data_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let json: ArrayRef = match data_type {
                DataType::Utf8 => Arc::new(StringArray::from(documents.clone())),
                DataType::LargeUtf8 => {
                    Arc::new(arrow::array::LargeStringArray::from(documents.clone()))
                }
                _ => Arc::new(StringViewArray::from(documents.clone())),
            };
            let write_schema = Arc::new(Schema::new(vec![Field::new(
                "doc",
                data_type.clone(),
                true,
            )]));
            let stored = StoredJsonKeys {
                columns: vec![StoredColumn {
                    source: 0,
                    data_type: data_type.clone(),
                    keys: keys.iter().map(ToString::to_string).collect(),
                    carried: vec![None; keys.len()],
                }],
                write_columns: 1,
                fields: keys
                    .iter()
                    .map(|key| {
                        Arc::new(Field::new(
                            hidden_column_name("doc", key),
                            data_type.clone(),
                            true,
                        )) as FieldRef
                    })
                    .collect(),
            };
            let file_schema = stored.file_schema(&write_schema);
            let batch = RecordBatch::try_new(write_schema, vec![json]).expect("batch");
            let written = stored.append(&batch, &file_schema).expect("append");
            assert_eq!(written.schema(), file_schema);
            for (position, key) in keys.iter().enumerate() {
                let values = arrow::compute::cast(written.column(1 + position), &DataType::Utf8)
                    .expect("cast");
                let values = values.as_string::<i32>();
                let got: Vec<Option<&str>> = values.iter().collect();
                let expected: Vec<Option<&str>> = documents
                    .iter()
                    .map(|doc| doc.and_then(|doc| top_level_value(doc, key)))
                    .collect();
                assert_eq!(got, expected, "{data_type}: key {key}");
            }
        }
    }

    /// `keys` of `attributes`, as a file stores them.
    fn stored_keys(keys: &[String]) -> Vec<(&str, &str, DataType)> {
        keys.iter()
            .map(|key| ("attributes", key.as_str(), DataType::Utf8))
            .collect()
    }

    /// A rewrite carries the keys its input files store for at least half of
    /// their rows, the most rows first, then by key, at most 16 per column; it
    /// ignores a column stored under another semantics version, one that is not a
    /// string, one named like a table column, and an integer-like key.
    #[test]
    fn a_rewrite_carries_the_keys_its_files_store_for_half_their_rows() {
        let table = schema(&[]);
        let file = |stored: &[(&str, &str, DataType)]| -> SchemaRef {
            let mut fields: Vec<Field> = table
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect();
            fields.extend(stored.iter().map(|(column, key, data_type)| {
                Field::new(hidden_column_name(column, key), data_type.clone(), true)
            }));
            Arc::new(Schema::new(fields))
        };
        let utf8 = DataType::Utf8;
        let other_version = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("attributes", DataType::Utf8, true),
            Field::new(
                "__cayenne_json_key:v0:10:attributes:old",
                DataType::Utf8,
                true,
            ),
        ]));
        let files: Vec<(u64, SchemaRef)> = vec![
            // 600 rows: `a`, `b` and `c` of `attributes`, `p` of `body`.
            (
                600,
                file(&[
                    ("attributes", "a", utf8.clone()),
                    ("attributes", "b", utf8.clone()),
                    ("attributes", "c", DataType::Utf8View),
                    ("body", "p", utf8.clone()),
                    ("attributes", "0", utf8.clone()),
                    ("attributes", "int", DataType::Int64),
                ]),
            ),
            // 400 rows: `a`, `d` and, under another version, `old`.
            (
                400,
                file(&[
                    ("attributes", "a", utf8.clone()),
                    ("attributes", "d", utf8.clone()),
                ]),
            ),
            (1000, other_version),
        ];
        let carried = |files: &[(u64, SchemaRef)]| -> Vec<(String, String)> {
            keys_to_carry(&table, files)
                .into_iter()
                .map(|key| (key.source_name().to_string(), key.key().to_string()))
                .collect()
        };
        let pairs = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs
                .iter()
                .map(|(column, key)| ((*column).to_string(), (*key).to_string()))
                .collect()
        };
        // Of 2,000 rows, `a` is stored for 1,000, the others for fewer.
        assert_eq!(carried(&files), pairs(&[("attributes", "a")]));
        // Of the first two files' 1,000 rows: `a` for all, `b`, `c` and `p` for
        // 600, and `d` for 400.
        assert_eq!(
            carried(&files[..2]),
            pairs(&[
                ("attributes", "a"),
                ("attributes", "b"),
                ("attributes", "c"),
                ("body", "p")
            ])
        );
        // The 16 stored for the most rows, ties by key: of 20 rows, `k00`..`k16`
        // are stored for all, `k17`..`k19` for half.
        let many: Vec<String> = (0..20).map(|k| format!("k{k:02}")).collect();
        let wide: Vec<(u64, SchemaRef)> = vec![
            (10, file(&stored_keys(&many))),
            (10, file(&stored_keys(&many[..17]))),
        ];
        let expected: Vec<(String, String)> = many[..16]
            .iter()
            .map(|key| ("attributes".to_string(), key.clone()))
            .collect();
        assert_eq!(carried(&wide), expected);
        // A table column named like a key column is the table's data.
        let named_like_key = schema(&[&hidden_column_name("attributes", "a")]);
        assert!(
            keys_to_carry(&named_like_key, &files[..2])
                .iter()
                .all(|key| key.key() != "a")
        );
        // No rows, nothing to carry.
        assert_eq!(
            carried(&[(0, file(&[("attributes", "a", utf8)]))]),
            pairs(&[])
        );
    }

    /// A write takes the key columns its input carries as its stored columns,
    /// value for value, and computes the keys of every other JSON column from
    /// its documents. Each carried value differs from the one the document
    /// holds, so the test tells the two apart.
    #[test]
    fn a_write_stores_the_key_columns_its_input_carries() {
        let write_schema = schema(&[]);
        let rows = 4;
        let attributes: Vec<Option<String>> = vec![
            Some(r#"{"a": 1, "b": "x"}"#.to_string()),
            None,
            Some(r#"{"b": "y"}"#.to_string()),
            Some("[1]".to_string()),
        ];
        let body = [r#"{"p": 1}"#, r#"{"p": 2}"#, r#"{"p": 3}"#, r#"{"q": 4}"#];
        let written = batch(&write_schema, &attributes, &body);
        let carried_a: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some("carried-a-0"),
            None,
            Some("carried-a-2-longer-than-a-view"),
            Some("carried-a-3"),
        ]));
        let carried_b: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some("cb0"),
            Some("cb1"),
            None,
            None,
        ]));
        let input_schema = Arc::new(Schema::new(
            write_schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .chain([
                    // Not a key column: dropped, as any column the write lacks.
                    Field::new("unrelated", DataType::Utf8, true),
                    Field::new(
                        hidden_column_name("attributes", "a"),
                        DataType::Utf8View,
                        true,
                    ),
                    // Another version's name: not carried.
                    Field::new(
                        "__cayenne_json_key:v0:10:attributes:b",
                        DataType::Utf8,
                        true,
                    ),
                    Field::new(
                        hidden_column_name("attributes", "b"),
                        DataType::Utf8View,
                        true,
                    ),
                ])
                .collect::<Vec<_>>(),
        ));
        let mut columns = written.columns().to_vec();
        columns.push(Arc::new(StringArray::from(vec![Some("u"); rows])));
        columns.push(Arc::clone(&carried_a));
        columns.push(Arc::new(StringArray::from(vec![Some("v0"); rows])));
        columns.push(Arc::clone(&carried_b));
        let input = RecordBatch::try_new(Arc::clone(&input_schema), columns).expect("input");

        let candidates = StoredJsonKeys::candidates(&write_schema, &write_schema);
        let carried = CarriedJsonKeys::find(&write_schema, &candidates, &input_schema);
        assert_eq!(
            carried.keys(&write_schema),
            vec![
                ("attributes".to_string(), "a".to_string()),
                ("attributes".to_string(), "b".to_string())
            ]
        );
        assert_eq!(StoredJsonKeys::sampled(&candidates, &carried), vec![2]);
        // `body` stores `p`, chosen from the head; `attributes` its carried keys.
        let stored = StoredJsonKeys::choose(
            &write_schema,
            &candidates,
            &carried,
            std::slice::from_ref(&input),
        )
        .expect("keys");
        assert_eq!(
            stored.keys(&write_schema),
            vec![
                ("attributes".to_string(), "a".to_string()),
                ("attributes".to_string(), "b".to_string()),
                ("body".to_string(), "p".to_string())
            ]
        );
        assert_eq!(stored.computed_and_carried(), (1, 2));

        let carrying = carried
            .attach(&written, &input, &carried.schema(&write_schema))
            .expect("attach");
        let file_schema = stored.file_schema(&write_schema);
        let file = stored.append(&carrying, &file_schema).expect("append");
        assert_eq!(file.schema(), file_schema);
        for (index, column) in written.columns().iter().enumerate() {
            assert_eq!(file.column(index), column, "written column {index}");
        }
        let strings = |column: &ArrayRef| -> Vec<Option<String>> {
            let column = arrow::compute::cast(column, &DataType::Utf8).expect("cast");
            column
                .as_string::<i32>()
                .iter()
                .map(|value| value.map(ToString::to_string))
                .collect()
        };
        // Stored in the type it was carried as.
        assert_eq!(file.column(3).data_type(), &DataType::Utf8View);
        assert_eq!(file.column(5).data_type(), &DataType::Utf8);
        assert_eq!(strings(file.column(3)), strings(&carried_a));
        assert_eq!(strings(file.column(4)), strings(&carried_b));
        let expected_p: Vec<Option<String>> = body
            .iter()
            .map(|doc| top_level_value(doc, "p").map(ToString::to_string))
            .collect();
        assert_eq!(strings(file.column(5)), expected_p);

        // Rows the written batch lacks are an error, never misaligned values.
        let short = written.slice(0, 3);
        assert!(
            carried
                .attach(&short, &input, &carried.schema(&write_schema))
                .is_err(),
            "a written batch of other rows must not take the input's carried columns"
        );
    }
}
