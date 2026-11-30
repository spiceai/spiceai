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
//! A stored key whose sampled values are nearly all of one JSON type also stores
//! the answer of the function that reads that type ([`JsonAnswer`]): strings
//! `json_get_str`, integers `json_get_int`, other numbers `json_get_float`,
//! booleans `json_get_bool`. Each row's answer is the function's value function
//! over the row's stored text, so it equals the function over the row's document
//! whatever the row holds; the type only decides which function a query is
//! likely to ask, and so whether storing its answer pays. The key's text stays
//! stored beside its answer: every other function, a path after the key, and
//! another of the four functions read the text. A string answer takes about the
//! bytes of its key's text, and an integer, float or boolean answer is a
//! primitive column, which an append's light encoding leaves canonical until a
//! compaction's full encoding packs it.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::builder::{LargeStringBuilder, StringBuilder, StringViewBuilder};
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions};
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::common::{Result, exec_err};
use futures::{Stream, StreamExt};

use super::{
    JsonAnswer, for_each_top_level_key, hidden_answer_column_name, hidden_column_name,
    is_json_text_type, is_shreddable_key, top_level_value_ranges,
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

/// Share, in percent, of a stored key's sampled values (found, and not JSON
/// `null`) that must be of one JSON type for its function's answer to be stored.
const MIN_ANSWER_TYPE_PERCENT: usize = 90;

/// The JSON key columns every file of one write stores, after the write's own
/// columns.
#[derive(Debug)]
pub struct StoredJsonKeys {
    columns: Vec<StoredColumn>,
    fields: Vec<FieldRef>,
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
    /// The answers stored after the key columns, in file order: each the index
    /// in `keys` of the key it answers for, and the function.
    answers: Vec<(usize, JsonAnswer)>,
}

/// How a stored key's sampled values divide among JSON types, to choose the
/// answer it stores.
#[derive(Debug, Default)]
struct ValueTypes {
    strings: usize,
    integers: usize,
    /// Numbers with a fraction or an exponent.
    other_numbers: usize,
    booleans: usize,
    /// Objects, arrays, and texts that are not JSON.
    others: usize,
}

impl ValueTypes {
    /// Counts `text`, a key's value text, by its JSON type, read from its
    /// spelling. JSON `null` is not counted: every function answers it NULL.
    fn observe(&mut self, text: &str) {
        let bytes = text.as_bytes();
        match bytes.first() {
            Some(b'"') => self.strings += 1,
            Some(b'-' | b'0'..=b'9') => {
                if bytes.iter().any(|byte| matches!(byte, b'.' | b'e' | b'E')) {
                    self.other_numbers += 1;
                } else {
                    self.integers += 1;
                }
            }
            Some(b't' | b'f') => self.booleans += 1,
            Some(b'n') => {}
            _ => self.others += 1,
        }
    }

    /// The answer to store: the function reading the type at least
    /// [`MIN_ANSWER_TYPE_PERCENT`] of the counted values have, integers and other
    /// numbers together counting as numbers (`json_get_float`) when integers
    /// alone fall short. `None` without such a type.
    fn answer(&self) -> Option<JsonAnswer> {
        let counted =
            self.strings + self.integers + self.other_numbers + self.booleans + self.others;
        let dominant =
            |of_type: usize| counted > 0 && of_type * 100 >= counted * MIN_ANSWER_TYPE_PERCENT;
        if dominant(self.strings) {
            Some(JsonAnswer::Str)
        } else if dominant(self.integers) {
            Some(JsonAnswer::Int)
        } else if dominant(self.integers + self.other_numbers) {
            Some(JsonAnswer::Float)
        } else if dominant(self.booleans) {
            Some(JsonAnswer::Bool)
        } else {
            None
        }
    }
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
                    && key.len() <= MAX_KEY_BYTES
                    && is_shreddable_key(key)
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

/// Calls `on_document` with each of the first [`SAMPLE_ROWS`] values of the
/// column `name` in `head`, NULL included.
fn for_each_sampled_document(
    head: &[RecordBatch],
    name: &str,
    mut on_document: impl FnMut(Option<&str>),
) {
    let mut rows = 0;
    for batch in head {
        if rows >= SAMPLE_ROWS {
            break;
        }
        let Some(json) = batch.column_by_name(name) else {
            continue;
        };
        let take = (SAMPLE_ROWS - rows).min(json.len());
        rows += take;
        let json = json.slice(0, take);
        match json.data_type() {
            DataType::Utf8 => json.as_string::<i32>().iter().for_each(&mut on_document),
            DataType::LargeUtf8 => json.as_string::<i64>().iter().for_each(&mut on_document),
            DataType::Utf8View => json.as_string_view().iter().for_each(&mut on_document),
            _ => {}
        }
    }
}

/// Per key of `keys`, the JSON types of its values in the sampled documents of
/// column `name`: one walk of each document for every key.
fn sampled_value_types(head: &[RecordBatch], name: &str, keys: &[String]) -> Vec<ValueTypes> {
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut types: Vec<ValueTypes> = keys.iter().map(|_| ValueTypes::default()).collect();
    let mut found: Vec<Option<Range<usize>>> = vec![None; keys.len()];
    for_each_sampled_document(head, name, |document| {
        let Some(document) = document else {
            return;
        };
        top_level_value_ranges(document, &keys, &mut found);
        for (types, range) in types.iter_mut().zip(&found) {
            if let Some(text) = range.clone().and_then(|range| document.get(range)) {
                types.observe(text);
            }
        }
    });
    types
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

    /// The keys a write of `write_schema` stores for its `candidates`, chosen from
    /// the first [`SAMPLE_ROWS`] rows of `head`, its first batches, and the
    /// answers stored with them. `None` when it stores none.
    #[must_use]
    pub fn choose(
        write_schema: &Schema,
        candidates: &[usize],
        head: &[RecordBatch],
    ) -> Option<Self> {
        let mut columns = Vec::new();
        let mut key_fields = Vec::new();
        let mut answer_fields = Vec::new();
        for &source in candidates {
            let field = write_schema.fields().get(source)?;
            let mut counts = KeyCounts::default();
            for_each_sampled_document(head, field.name(), |doc| counts.observe(doc));
            let keys = counts.chosen(field.name(), write_schema);
            if keys.is_empty() {
                continue;
            }
            // A key's answer, typed as its function's result, unless the file
            // already has a column of the answer column's name.
            let mut answers = Vec::new();
            for (slot, types) in sampled_value_types(head, field.name(), &keys)
                .iter()
                .enumerate()
            {
                let Some(answer) = types.answer() else {
                    continue;
                };
                let name = hidden_answer_column_name(field.name(), &keys[slot], answer);
                if write_schema.field_with_name(&name).is_ok() {
                    continue;
                }
                let Ok(answer_field) = answer.return_field() else {
                    continue;
                };
                answer_fields
                    .push(Arc::new(answer_field.as_ref().clone().with_name(name)) as FieldRef);
                answers.push((slot, answer));
            }
            key_fields.extend(keys.iter().map(|key| {
                Arc::new(Field::new(
                    hidden_column_name(field.name(), key),
                    field.data_type().clone(),
                    true,
                )) as FieldRef
            }));
            columns.push(StoredColumn {
                source,
                data_type: field.data_type().clone(),
                keys,
                answers,
            });
        }
        // Every key column, then every answer column.
        key_fields.extend(answer_fields);
        (!columns.is_empty()).then_some(Self {
            columns,
            fields: key_fields,
        })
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

    /// The names of the stored key and answer columns, in file order: the
    /// columns [`Self::file_schema`] adds.
    pub fn column_names(&self) -> impl Iterator<Item = &str> {
        self.fields.iter().map(|field| field.name().as_str())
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

    /// The stored answer columns' `(JSON column, key, function)`, in file order.
    #[must_use]
    pub fn answers(&self, write_schema: &Schema) -> Vec<(String, String, JsonAnswer)> {
        self.columns
            .iter()
            .flat_map(|column| {
                let name = write_schema.field(column.source).name().clone();
                column
                    .answers
                    .iter()
                    .map(move |&(slot, answer)| (name.clone(), column.keys[slot].clone(), answer))
            })
            .collect()
    }

    /// The same stored keys without their answers: what a write stored before it
    /// stored answers. For benchmarks of what the answers cost.
    #[doc(hidden)]
    #[must_use]
    pub fn without_answers(&self) -> Self {
        let columns: Vec<StoredColumn> = self
            .columns
            .iter()
            .map(|column| StoredColumn {
                source: column.source,
                data_type: column.data_type.clone(),
                keys: column.keys.clone(),
                answers: Vec::new(),
            })
            .collect();
        let keys: usize = columns.iter().map(|column| column.keys.len()).sum();
        Self {
            columns,
            fields: self.fields[..keys].to_vec(),
        }
    }

    /// `batch` (rows of the write's schema) followed by its stored key columns,
    /// under `file_schema` ([`Self::file_schema`]).
    ///
    /// # Errors
    ///
    /// When `batch` does not hold the write's JSON columns as strings, or the
    /// columns do not match `file_schema`.
    pub fn append(&self, batch: &RecordBatch, file_schema: &SchemaRef) -> Result<RecordBatch> {
        let rows = batch.num_rows();
        let mut columns = batch.columns().to_vec();
        let mut answers = Vec::new();
        for column in &self.columns {
            let Some(json) = batch.columns().get(column.source) else {
                return exec_err!(
                    "Cannot store JSON key columns: the written rows have no column at index {}",
                    column.source
                );
            };
            let values = column.values(json.as_ref())?;
            // Each answer from its key's values, row for row.
            for &(slot, answer) in &column.answers {
                let Some(texts) = values.get(slot) else {
                    return exec_err!(
                        "Cannot store the answers of {}: no key column {slot}",
                        answer.function_name()
                    );
                };
                answers.push(answer.evaluate(texts)?);
            }
            columns.extend(values);
        }
        // Every key column, then every answer column, as `fields` lists them.
        columns.extend(answers);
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
    /// Per key, [`super::top_level_value`] of every document in `json`.
    fn values(&self, json: &dyn Array) -> Result<Vec<ArrayRef>> {
        let rows = json.len();
        let Some(mut builders) = self
            .keys
            .iter()
            .map(|_| ValueBuilder::new(json.data_type(), rows))
            .collect::<Option<Vec<_>>>()
        else {
            return exec_err!(
                "Cannot store JSON key columns of a column of type {}",
                json.data_type()
            );
        };
        let keys: Vec<&str> = self.keys.iter().map(String::as_str).collect();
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

/// `batches` with each batch's stored key columns appended, computed off the
/// async runtime with up to `parallelism` batches in flight, in order.
pub(crate) fn append_to_stream(
    batches: impl Stream<Item = Result<RecordBatch>> + Send + 'static,
    keys: Arc<StoredJsonKeys>,
    file_schema: SchemaRef,
    parallelism: usize,
) -> impl Stream<Item = Result<RecordBatch>> + Send + 'static {
    batches
        .map(move |batch| {
            let keys = Arc::clone(&keys);
            let file_schema = Arc::clone(&file_schema);
            async move {
                let batch = batch?;
                tokio::task::spawn_blocking(move || keys.append(&batch, &file_schema))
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
            StoredJsonKeys::choose(&schema, &candidates, &head)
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
            StoredJsonKeys::choose(&schema, &candidates, &[batch(&schema, &mostly_text, &body)])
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
                    answers: Vec::new(),
                }],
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

    /// A JSON column of 100 objects, each with every key of `members`: key name,
    /// then the value text of row `row`.
    fn objects(members: &[(&str, &dyn Fn(usize) -> String)]) -> Vec<Option<String>> {
        (0..100)
            .map(|row| {
                let members: Vec<String> = members
                    .iter()
                    .map(|(key, value)| format!("\"{key}\": {}", value(row)))
                    .collect();
                Some(format!("{{{}}}", members.join(", ")))
            })
            .collect()
    }

    /// A stored key stores the answer of the function reading the JSON type at
    /// least 90% of its sampled values (found, and not `null`) have: strings
    /// `json_get_str`, integers `json_get_int`, numbers with integers short of
    /// 90% `json_get_float`, booleans `json_get_bool`; a key with no such type
    /// stores none, and neither does one whose answer column's name the file
    /// already has.
    #[test]
    fn a_stored_key_stores_the_answer_its_values_type_asks_for() {
        let taken = hidden_answer_column_name("attributes", "taken", JsonAnswer::Int);
        let schema = schema(&[&taken]);
        let string = |row: usize| format!("\"v{row}\"");
        let int = |row: usize| row.to_string();
        let attributes = objects(&[
            // 91 strings, 9 integers.
            ("s", &|row| if row < 91 { string(row) } else { int(row) }),
            // 89 strings, 11 integers: neither type has 90%.
            ("s89", &|row| if row < 89 { string(row) } else { int(row) }),
            // 90 integers and 10 exponents: integers at exactly 90%.
            ("i", &|row| {
                if row < 90 {
                    int(row)
                } else {
                    "1e3".to_string()
                }
            }),
            // 50 integers, 45 decimals, 5 strings: 95% numbers.
            ("f", &|row| match row {
                0..50 => int(row),
                50..95 => format!("{row}.5"),
                _ => string(row),
            }),
            // 92 booleans and 8 nulls, which do not count.
            ("b", &|row| match row {
                0..8 => "null".to_string(),
                _ if row % 2 == 0 => "true".to_string(),
                _ => "false".to_string(),
            }),
            ("o", &|row| format!("{{\"x\": {row}}}")),
            ("n", &|_| "null".to_string()),
            // Integers, but the file already has a column of the answer's name.
            ("taken", &int),
        ]);
        let body: Vec<&str> = (0..100).map(|_| "plain text").collect();
        let candidates = StoredJsonKeys::candidates(&schema, &schema);
        let stored =
            StoredJsonKeys::choose(&schema, &candidates, &[batch(&schema, &attributes, &body)])
                .expect("keys");
        let answers: Vec<(String, JsonAnswer)> = stored
            .answers(&schema)
            .into_iter()
            .map(|(column, key, answer)| {
                assert_eq!(column, "attributes");
                (key, answer)
            })
            .collect();
        assert_eq!(
            answers,
            vec![
                ("b".to_string(), JsonAnswer::Bool),
                ("f".to_string(), JsonAnswer::Float),
                ("i".to_string(), JsonAnswer::Int),
                ("s".to_string(), JsonAnswer::Str),
            ]
        );
        // Every key column, then every answer column, typed as its function's result.
        let file_schema = stored.file_schema(&schema);
        let stored_names: Vec<(&str, &DataType)> = file_schema
            .fields()
            .iter()
            .skip(schema.fields().len())
            .map(|field| (field.name().as_str(), field.data_type()))
            .collect();
        let mut expected: Vec<(String, DataType)> = ["b", "f", "i", "n", "o", "s", "s89", "taken"]
            .iter()
            .map(|key| (hidden_column_name("attributes", key), DataType::Utf8))
            .collect();
        expected.extend(
            [
                ("b", JsonAnswer::Bool, DataType::Boolean),
                ("f", JsonAnswer::Float, DataType::Float64),
                ("i", JsonAnswer::Int, DataType::Int64),
                ("s", JsonAnswer::Str, DataType::Utf8),
            ]
            .map(|(key, answer, data_type)| {
                (
                    hidden_answer_column_name("attributes", key, answer),
                    data_type,
                )
            }),
        );
        assert_eq!(
            stored_names,
            expected
                .iter()
                .map(|(name, data_type)| (name.as_str(), data_type))
                .collect::<Vec<_>>()
        );
        assert_eq!(stored.without_answers().answers(&schema), Vec::new());
        assert_eq!(
            stored.without_answers().file_schema(&schema).fields().len(),
            schema.fields().len() + 8
        );
    }

    /// Each stored answer is its function's answer for the row's document, the
    /// `datafusion-functions-json` function itself called on the documents, for
    /// values of every type, malformed and duplicate values, non-objects and
    /// NULL, in every string type a JSON column can have.
    #[test]
    fn stored_answers_are_each_row_s_function_answer() {
        use datafusion::common::ScalarValue;
        use datafusion::common::config::ConfigOptions;
        use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs};

        let documents = vec![
            Some(r#"{"k": "short", "v": 1}"#),
            Some(r#"{"k": 404, "v": "12"}"#),
            Some(r#"{"k": "404", "v": 2.0}"#),
            Some(r#"{"v": [1, oops], "k": "after a malformed value"}"#),
            Some(r#"{"k": [1, oops], "v": 3}"#),
            None,
            Some(r#"{"k": "a value longer than twelve bytes", "k": "dup", "v": true}"#),
            Some(r#"{"k": "été \/", "v": "true"}"#),
            Some(r#"{"k": 1.5e3, "v": false}"#),
            Some(r#"{"k": null, "v": null}"#),
            Some(r#"{"k": 99999999999999999999, "v": -0}"#),
            Some("[1, 2]"),
            Some(""),
            Some(r#"{"v": {"nested": true}}"#),
        ];
        let keys = ["k", "v"];
        let originals = [
            (
                JsonAnswer::Str,
                datafusion_functions_json::udfs::json_get_str_udf(),
            ),
            (
                JsonAnswer::Int,
                datafusion_functions_json::udfs::json_get_int_udf(),
            ),
            (
                JsonAnswer::Float,
                datafusion_functions_json::udfs::json_get_float_udf(),
            ),
            (
                JsonAnswer::Bool,
                datafusion_functions_json::udfs::json_get_bool_udf(),
            ),
        ];
        let mut answered = 0;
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
            // Both keys store every answer, whatever their values' types.
            let all_answers: Vec<(usize, JsonAnswer)> = (0..keys.len())
                .flat_map(|slot| JsonAnswer::ALL.map(|answer| (slot, answer)))
                .collect();
            let mut fields: Vec<FieldRef> = keys
                .iter()
                .map(|key| {
                    Arc::new(Field::new(
                        hidden_column_name("doc", key),
                        data_type.clone(),
                        true,
                    )) as FieldRef
                })
                .collect();
            fields.extend(all_answers.iter().map(|&(slot, answer)| {
                Arc::new(
                    answer
                        .return_field()
                        .expect("field")
                        .as_ref()
                        .clone()
                        .with_name(hidden_answer_column_name("doc", keys[slot], answer)),
                ) as FieldRef
            }));
            let stored = StoredJsonKeys {
                columns: vec![StoredColumn {
                    source: 0,
                    data_type: data_type.clone(),
                    keys: keys.iter().map(ToString::to_string).collect(),
                    answers: all_answers.clone(),
                }],
                fields,
            };
            let file_schema = stored.file_schema(&write_schema);
            let batch = RecordBatch::try_new(write_schema, vec![Arc::clone(&json)]).expect("batch");
            let written = stored.append(&batch, &file_schema).expect("append");
            assert_eq!(written.schema(), file_schema);
            for (position, &(slot, answer)) in all_answers.iter().enumerate() {
                let got = written.column(1 + keys.len() + position);
                let (_, original) = originals
                    .iter()
                    .find(|(of, _)| *of == answer)
                    .expect("an original");
                let key = ScalarValue::Utf8(Some(keys[slot].to_string()));
                let arg_fields: Vec<FieldRef> = vec![
                    Arc::new(Field::new("doc", data_type.clone(), true)),
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                ];
                let return_field = original
                    .return_field_from_args(ReturnFieldArgs {
                        arg_fields: &arg_fields,
                        scalar_arguments: &[None, Some(&key)],
                    })
                    .expect("return field");
                let expected = original
                    .invoke_with_args(ScalarFunctionArgs {
                        args: vec![
                            ColumnarValue::Array(Arc::clone(&json)),
                            ColumnarValue::Scalar(key),
                        ],
                        arg_fields,
                        number_rows: json.len(),
                        return_field,
                        config_options: Arc::new(ConfigOptions::default()),
                    })
                    .expect("invoke")
                    .into_array(json.len())
                    .expect("array");
                assert_eq!(
                    got.as_ref(),
                    expected.as_ref(),
                    "{data_type}: {} of key {}",
                    answer.function_name(),
                    keys[slot]
                );
                answered += expected.len() - expected.null_count();
            }
        }
        assert!(answered >= 40, "only {answered} answers compared");
    }
}
