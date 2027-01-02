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

//! Exact extraction of the values under a JSON object's top-level keys, the
//! foundation of storing a JSON column's frequent keys as columns of their own.
//!
//! A query such as `json_get_str(attributes, 'url.path')` parses every row's whole
//! document to find one key. If the text of that key's value is stored beside the
//! document, the same query reads `json_get_str(url_path_value)` instead, a short
//! string that is often the same few values. That rewrite is exact only if
//! `f(document, key, rest...)` equals `f(value_text, rest...)` for every function
//! `f` it applies to and every document, which [`top_level_value`] guarantees by
//! walking the document the way those functions do:
//!
//! - the document must be an object; the first key equal to `key` in document
//!   order is the match, so a duplicate key later in the document is ignored;
//! - keys compare after their escapes are decoded, so `"url"` matches `url`;
//! - the walk stops at the match: whatever follows it, malformed or not, is not
//!   read, by the functions or here.
//!
//! The value text runs from the value's first byte to its last when it parses. When
//! it does not, the functions still read a prefix of it (`json_get_int(doc, 'k', 0)`
//! of `{"k": [1, oops]}` is `1`), so the text is then the rest of the document from
//! the value's first byte, from which they read exactly the same prefix.
//!
//! A key that parses as an integer is never extracted: those functions use such a
//! key as an index when the document is an array, which a top-level value cannot
//! reproduce.
//!
//! A file may also store, for a key whose values are nearly all of one JSON type,
//! the answer of the function that reads that type (`json_get_str` for strings,
//! `json_get_int` for integers, `json_get_float` for other numbers, `json_get_bool`
//! for booleans): [`JsonAnswer`]. A scan then reads `json_get_str(json, key)` for
//! that file's rows as a column, with nothing to evaluate per row. The answer is
//! the function's value function over the key's text, which equals the function
//! over the whole document for every row, so where a file has no stored answer the
//! scan computes it from the stored text or the JSON column instead, with the same
//! result.

mod adapter;
pub(crate) mod carried;
mod dictionary;
mod in_memory;
mod rewrite;
mod stored;
mod value;

use std::ops::Range;
use std::sync::{Arc, LazyLock};

use arrow::array::builder::{NullBufferBuilder, make_view};
use arrow::array::{
    Array, ArrayRef, AsArray, ByteView, RecordBatch, StringViewArray, StringViewBuilder,
};
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::{
    ColumnStatistics, Result, ScalarValue, exec_err, internal_datafusion_err, plan_err,
};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use jiter::{Jiter, Peek};

pub(crate) use adapter::{JsonKeyExprAdapterFactory, StoredReads};
pub(crate) use dictionary::{dictionary_columns, returned_as_dictionary, stores_dictionary};
pub(crate) use in_memory::{JsonKeyRows, JsonKeyRowsSource, KeptJsonKeys, reads_memory};
pub use rewrite::{CayenneJsonKeyRewrite, JsonKeyScanResolver, JsonKeyScanTable};
#[doc(hidden)]
pub use stored::StoredJsonKeys;
pub(crate) use stored::{SAMPLE_ROWS as STORED_KEYS_SAMPLE_ROWS, append_to_stream};
pub use value::JsonAnswer;

/// The text of the value under top-level `key` in `json`, as the `json_get_*`
/// functions find it; `None` when they find nothing: `json` is not an object, it
/// has no such key, or it fails to parse before the key is reached.
///
/// See the module documentation for why `f(json, key, rest...)` equals
/// `f(value, rest...)`, and why `key` must not parse as an integer.
#[must_use]
pub fn top_level_value<'j>(json: &'j str, key: &str) -> Option<&'j str> {
    top_level_value_range(json, key).and_then(|range| json.get(range))
}

/// Where [`top_level_value`] lies in `json`, as a byte range on char boundaries.
fn top_level_value_range(json: &str, key: &str) -> Option<Range<usize>> {
    debug_assert!(
        is_shreddable_key(key),
        "an integer key is an array index to json_get_*"
    );
    let mut jiter = Jiter::new(json.as_bytes());
    if jiter.peek().ok()? != Peek::Object {
        return None;
    }
    let mut next_key = jiter.known_object().ok()??;
    while next_key != key {
        jiter.next_skip().ok()?;
        next_key = jiter.next_key().ok()??;
    }
    let peek = jiter.peek().ok()?;
    let start = jiter.current_index();
    let end = match jiter.known_skip(peek) {
        Ok(()) => jiter.current_index(),
        Err(_) => json.len(),
    };
    // jiter stops on ASCII bytes, so both ends are on char boundaries; `get`
    // checks rather than trusts it.
    json.get(start..end).map(|_| start..end)
}

/// [`top_level_value_range`] of every one of `keys` (distinct, none parsing as an
/// integer) in `json`, from one walk of the document: `found[i]` for `keys[i]`.
///
/// The walk is the one [`top_level_value_range`] takes for each key, shared: it
/// stops where that walk would stop for every key not yet found. A key's first
/// match is its value; a later duplicate is skipped as any other member. A value
/// that fails to parse ends the walk, since every walk for a later key would have
/// to skip it, and its key's text is the rest of the document.
fn top_level_value_ranges(json: &str, keys: &[&str], found: &mut [Option<Range<usize>>]) {
    debug_assert_eq!(keys.len(), found.len(), "one slot per key");
    found.fill(None);
    let mut missing = keys.len();
    if missing == 0 {
        return;
    }
    let mut jiter = Jiter::new(json.as_bytes());
    if !matches!(jiter.peek(), Ok(Peek::Object)) {
        return;
    }
    let mut member = jiter.known_object();
    loop {
        let wanted = match member {
            Ok(Some(key)) => keys
                .iter()
                .position(|wanted| *wanted == key)
                .filter(|&slot| found[slot].is_none()),
            Ok(None) | Err(_) => return,
        };
        match wanted {
            Some(slot) => {
                let Ok(peek) = jiter.peek() else {
                    return;
                };
                let start = jiter.current_index();
                if jiter.known_skip(peek).is_err() {
                    found[slot] = json.get(start..).map(|_| start..json.len());
                    return;
                }
                let end = jiter.current_index();
                found[slot] = json.get(start..end).map(|_| start..end);
                missing -= 1;
                if missing == 0 {
                    return;
                }
            }
            None => {
                if jiter.next_skip().is_err() {
                    return;
                }
            }
        }
        member = jiter.next_key();
    }
}

/// Calls `on_key` with each distinct top-level key of `json` that
/// [`top_level_value`] finds a value for, in document order, and returns whether
/// `json` is an object whose every top-level member parsed.
fn for_each_top_level_key(json: &str, mut on_key: impl FnMut(&str)) -> bool {
    let mut jiter = Jiter::new(json.as_bytes());
    if !matches!(jiter.peek(), Ok(Peek::Object)) {
        return false;
    }
    let mut member = jiter.known_object();
    loop {
        match member {
            Ok(Some(key)) => on_key(key),
            Ok(None) => return true,
            Err(_) => return false,
        }
        if jiter.next_skip().is_err() {
            return false;
        }
        member = jiter.next_key();
    }
}

/// Prefix of the name of every column Cayenne derives from a JSON column's key:
/// the key's text ([`hidden_column_name`]) and a function's answer over it
/// ([`hidden_answer_column_name`]).
const JSON_KEY_COLUMN_PREFIX: &str = "__cayenne_json_key";

/// Prefix of the name a scan gives a table column it returns as a dictionary
/// ([`hidden_dictionary_column_name`]).
const DICTIONARY_COLUMN_PREFIX: &str = "__cayenne_dictionary";

/// The name a scan gives the string column `column` of its table when it returns
/// it as a dictionary ([`JsonKeyColumn::table_column_dictionary`]):
/// `__cayenne_dictionary:<length of the column name>:<column>`. No file stores a
/// column of this name; a file stores the column under its own.
#[must_use]
pub fn hidden_dictionary_column_name(column: &str) -> String {
    format!("{DICTIONARY_COLUMN_PREFIX}:{}:{column}", column.len())
}

/// The table column whose dictionary `name` is
/// ([`hidden_dictionary_column_name`]), or `None` for any other name.
#[must_use]
pub fn dictionary_column_source(name: &str) -> Option<&str> {
    let rest = name
        .strip_prefix(DICTIONARY_COLUMN_PREFIX)?
        .strip_prefix(':')?;
    let (length, column) = rest.split_once(':')?;
    (length.parse::<usize>().ok()? == column.len()).then_some(column)
}

/// The statistics of a column's values returned as a dictionary of
/// `dictionary_type` whose values are of the column's type, from `stats`, the
/// column's own, in a table of `num_rows` rows. Packing values into a dictionary
/// changes none of them, so the dictionary has the column's NULL and distinct
/// counts, its bounds as dictionary values (absent where a bound does not cast
/// to one), and the column's size in bytes as an estimate of its own. Its sum is
/// left absent, since a dictionary's values do not add as numbers. The counts
/// and bounds keep their precision only where the dictionary's keys index every
/// value a batch can hold ([`dictionary_keys_index_every_value`]): elsewhere
/// packing a batch can fail, and exact statistics would let the optimizer answer
/// a query from them that reading the column fails. These are the statistics
/// `DataFusion` gives the cast that packs the column into the dictionary.
#[must_use]
pub(crate) fn dictionary_column_statistics(
    stats: &ColumnStatistics,
    num_rows: &Precision<usize>,
    dictionary_type: &DataType,
) -> ColumnStatistics {
    let bound = |bound: &Precision<ScalarValue>| {
        bound
            .cast_to(dictionary_type)
            .ok()
            .filter(|cast| {
                cast.get_value()
                    .is_none_or(|value| value.data_type() == *dictionary_type)
            })
            .unwrap_or(Precision::Absent)
    };
    let statistics = ColumnStatistics {
        null_count: stats.null_count,
        distinct_count: stats.distinct_count,
        min_value: bound(&stats.min_value),
        max_value: bound(&stats.max_value),
        sum_value: Precision::Absent,
        byte_size: stats.byte_size.to_inexact(),
    };
    match dictionary_type {
        DataType::Dictionary(key_type, values)
            if !dictionary_keys_index_every_value(
                key_type,
                values,
                num_rows,
                &statistics.distinct_count,
            ) =>
        {
            statistics.to_inexact()
        }
        _ => statistics,
    }
}

/// Whether packing a column into a dictionary with `key_type` keys and `values`
/// values cannot run out of keys. A dictionary indexes as many distinct values
/// as its key type has non-negative values, and packing fails on a batch with
/// more. That cannot happen when the keys are 64 bits wide (no batch holds 2^63
/// values); when they are 32 bits wide and the values `Utf8` or `Binary`, whose
/// array holds at most 2^31 distinct values (every one but the empty value takes
/// at least one of its at most `i32::MAX` bytes); or when the column's exact row
/// count or exact distinct count is within the keys' range, since no batch holds
/// more distinct values than the column. `DataFusion` applies the same rule to
/// the cast.
fn dictionary_keys_index_every_value(
    key_type: &DataType,
    values: &DataType,
    num_rows: &Precision<usize>,
    distinct_count: &Precision<usize>,
) -> bool {
    let indexed: u64 = match key_type {
        DataType::Int8 => 1 << 7,
        DataType::UInt8 => 1 << 8,
        DataType::Int16 => 1 << 15,
        DataType::UInt16 => 1 << 16,
        DataType::Int32 => 1 << 31,
        DataType::UInt32 => 1 << 32,
        DataType::Int64 | DataType::UInt64 => return true,
        _ => return false,
    };
    if indexed >= 1 << 31 && matches!(values, DataType::Utf8 | DataType::Binary) {
        return true;
    }
    [num_rows, distinct_count].into_iter().any(|count| {
        matches!(count, Precision::Exact(count)
            if u64::try_from(*count).is_ok_and(|count| count <= indexed))
    })
}

/// Version of the rules a JSON key column's values follow: [`top_level_value`],
/// as proven against the `json_get_*` functions of the `datafusion-functions-json`
/// version Cayenne links. It is part of every key column's name
/// ([`hidden_column_name`]) and every answer column's
/// ([`hidden_answer_column_name`]), and a scan reads only a file's column of the
/// current name, so a file written under other rules has its values computed
/// again from its JSON column rather than read.
///
/// Bump it whenever [`top_level_value`] changes what it returns, or a
/// `datafusion-functions-json` or `jiter` upgrade changes an answer the
/// differential test `extracting_a_key_leaves_every_json_function_s_answer_unchanged`
/// compares (duplicate keys, malformed values, number spelling, ...). The test
/// `the_semantics_version_was_proven_against_the_linked_json_crates` fails when
/// either crate's locked version moves, to make that check happen.
pub(crate) const JSON_KEY_SEMANTICS_VERSION: u32 = 1;

/// Version of the answers a stored answer column holds: what `json_get_str`,
/// `json_get_int`, `json_get_float` and `json_get_bool` return for a key's text
/// ([`JsonAnswer`]). It is part of every answer column's name
/// ([`hidden_answer_column_name`]), beside [`JSON_KEY_SEMANTICS_VERSION`], so a file
/// whose answers were computed by functions that answered differently is computed
/// again rather than read, while its key text, which does not depend on what the
/// functions return, is still read.
///
/// Bump it whenever one of those functions answers a value's text differently: the
/// test `stored_answers_were_recorded_under_the_current_semantics_version` fails
/// when any of their answers over a fixed corpus of texts changes, and names the
/// fingerprint to record with the bumped version.
pub(crate) const JSON_ANSWER_SEMANTICS_VERSION: u32 = 1;

/// The name of the column holding [`top_level_value`] of `key` in JSON column
/// `json_column`: what a scan calls the column it derives, and what a data file
/// calls the column that stores those values for its rows. It carries
/// [`JSON_KEY_SEMANTICS_VERSION`], so a column stored under other rules has
/// another name.
///
/// Distinct `(json_column, key)` pairs never share a name: the column's byte
/// length precedes it, so where the column ends and the key starts is fixed.
#[must_use]
pub fn hidden_column_name(json_column: &str, key: &str) -> String {
    format!(
        "{JSON_KEY_COLUMN_PREFIX}:v{JSON_KEY_SEMANTICS_VERSION}:{}:{json_column}:{key}",
        json_column.len()
    )
}

/// The name of the column holding `answer`'s function over `key` of JSON column
/// `json_column`, `f(json_column, key)`: what a scan calls the column it derives,
/// and what a data file calls the column storing those answers for its rows:
/// `__cayenne_json_key:v<key rules>:<function>.v<answer rules>:<length of the
/// column name>:<column>:<key>`. It carries [`JSON_KEY_SEMANTICS_VERSION`] and
/// [`JSON_ANSWER_SEMANTICS_VERSION`], so an answer computed under other rules for
/// either has another name.
///
/// It never equals a [`hidden_column_name`], whose third segment is the column's
/// length, all digits, where this one's is a function name; distinct `(function,
/// json_column, key)` triples never share a name, as there.
#[must_use]
pub fn hidden_answer_column_name(json_column: &str, key: &str, answer: JsonAnswer) -> String {
    format!(
        "{JSON_KEY_COLUMN_PREFIX}:v{JSON_KEY_SEMANTICS_VERSION}:{}.v{JSON_ANSWER_SEMANTICS_VERSION}:{}:{json_column}:{key}",
        answer.function_name(),
        json_column.len()
    )
}

/// The first column `evolved` adds to `current` whose name a data file may give
/// a column it stores for a JSON key ([`hidden_column_name`],
/// [`hidden_answer_column_name`]), or `None`.
///
/// A file's stored columns are named in the table's own namespace, and a file
/// never stores one under the name of a column its table has when it is
/// written. A column the table gains later under such a name would be read, in
/// the files written before it, from the stored column of that name instead of
/// as NULL, so a table whose files store key columns refuses to gain one.
#[must_use]
pub fn added_stored_column_name<'s>(current: &Schema, evolved: &'s Schema) -> Option<&'s str> {
    evolved
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .find(|name| {
            name.strip_prefix(JSON_KEY_COLUMN_PREFIX)
                .is_some_and(|rest| rest.starts_with(':'))
                && current.field_with_name(name).is_err()
        })
}

/// Why a table whose files store JSON key columns cannot gain `column`
/// ([`added_stored_column_name`]): the clause a schema change's refusal ends with.
#[must_use]
pub fn stored_column_name_refusal(column: &str) -> String {
    format!(
        "column '{column}' starts with `{JSON_KEY_COLUMN_PREFIX}:`, a prefix Cayenne reserves for \
         the columns it stores for JSON keys. Rename the column in the source. \
         See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// A column a Cayenne scan derives from one of its table's JSON columns: per row,
/// the text of the value under one top-level key ([`top_level_value`]), as
/// `Utf8View`, NULL where the key is not found; or, with an [`JsonAnswer`], that
/// function's answer for the key, in the function's own result type, or for a
/// string answer the files store as a dictionary, as a dictionary of that type
/// ([`Self::as_dictionary`]).
///
/// Or a string column of the table itself, returned as a dictionary of its own
/// type ([`Self::table_column_dictionary`]): a scan hands over the dictionary a
/// file stores the column in without expanding it, so an aggregate grouping on
/// the column groups on the dictionary.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct JsonKeyColumn {
    /// Index of the JSON column (or, for a table column's dictionary, of that
    /// column) in the table's schema.
    source: usize,
    /// Name of the JSON column (or the table column), which the scan checks
    /// against its own schema.
    source_name: String,
    /// The top-level key; empty for a table column's dictionary.
    key: String,
    /// The function whose answer the column holds; `None` for the key's text and
    /// for a table column's dictionary.
    answer: Option<JsonAnswer>,
    /// Whether the column is the table column at `source` returned as a
    /// dictionary ([`Self::table_column_dictionary`]) rather than a value read
    /// from a JSON column.
    table_column: bool,
    name: String,
    /// The column's field in a scan's output.
    field: FieldRef,
}

impl JsonKeyColumn {
    /// The values of `key` in the JSON column `source_name` at `source`, or `None`
    /// for a key that parses as an integer (see [`is_shreddable_key`]).
    #[must_use]
    pub(crate) fn new(source: usize, source_name: &str, key: &str) -> Option<Self> {
        if !is_shreddable_key(key) {
            return None;
        }
        let name = hidden_column_name(source_name, key);
        Some(Self {
            source,
            source_name: source_name.to_string(),
            key: key.to_string(),
            answer: None,
            table_column: false,
            field: Arc::new(Field::new(&name, DataType::Utf8View, true)),
            name,
        })
    }

    /// The string column `field` at `source` of the table's schema, returned as a
    /// dictionary of its own type ([`stored_dictionary_type`]) under
    /// [`hidden_dictionary_column_name`], with the column's nullability; `None`
    /// for a column that is not a string column.
    ///
    /// A file that stores the column as a dictionary hands its codes and values to
    /// Arrow without expanding them; every other row is cast to the dictionary.
    /// Its values are the column's, so a cast back to the column's type gives the
    /// column's rows.
    #[must_use]
    pub(crate) fn table_column_dictionary(source: usize, field: &Field) -> Option<Self> {
        if !is_json_text_type(field.data_type()) {
            return None;
        }
        let name = hidden_dictionary_column_name(field.name());
        Some(Self {
            source,
            source_name: field.name().clone(),
            key: String::new(),
            answer: None,
            table_column: true,
            field: Arc::new(Field::new(
                &name,
                stored_dictionary_type(field.data_type().clone()),
                field.is_nullable(),
            )),
            name,
        })
    }

    /// `answer`'s function over `key` of the JSON column `source_name` at
    /// `source`, or `None` for a key that parses as an integer.
    #[must_use]
    pub(crate) fn answer(
        source: usize,
        source_name: &str,
        key: &str,
        answer: JsonAnswer,
    ) -> Option<Self> {
        if !is_shreddable_key(key) {
            return None;
        }
        let name = hidden_answer_column_name(source_name, key, answer);
        // The function's own result field, under the column's name.
        let field = answer
            .return_field()
            .ok()?
            .as_ref()
            .clone()
            .with_name(&name);
        Some(Self {
            source,
            source_name: source_name.to_string(),
            key: key.to_string(),
            answer: Some(answer),
            table_column: false,
            field: Arc::new(field),
            name,
        })
    }

    /// This answer column returned as a dictionary of its function's result type
    /// ([`stored_dictionary_type`]), for a `json_get_str` answer; `None` for any
    /// other column. A scan returns a file's stored dictionary as one without
    /// expanding it, and every other row cast to it.
    #[must_use]
    pub(crate) fn as_dictionary(&self) -> Option<Self> {
        if self.answer != Some(JsonAnswer::Str) || self.is_dictionary() {
            return None;
        }
        let values = self.field.data_type().clone();
        let field = self
            .field
            .as_ref()
            .clone()
            .with_data_type(stored_dictionary_type(values));
        Some(Self {
            field: Arc::new(field),
            ..self.clone()
        })
    }

    /// Whether the column is returned as a dictionary ([`Self::as_dictionary`],
    /// [`Self::table_column_dictionary`]).
    #[must_use]
    pub fn is_dictionary(&self) -> bool {
        matches!(self.field.data_type(), DataType::Dictionary(..))
    }

    /// The type of the column's values: its field's type, or the value type of a
    /// dictionary ([`Self::as_dictionary`]), which is the function's result type.
    #[must_use]
    pub fn value_type(&self) -> &DataType {
        match self.field.data_type() {
            DataType::Dictionary(_, values) => values,
            data_type => data_type,
        }
    }

    /// Index of the JSON column in the table's schema.
    #[must_use]
    pub fn source(&self) -> usize {
        self.source
    }

    /// Name of the JSON column.
    #[must_use]
    pub fn source_name(&self) -> &str {
        &self.source_name
    }

    /// The top-level key.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The column's name in a scan's output.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The name of the column a data file stores this column's values in: the
    /// table column itself for a table column's dictionary
    /// ([`Self::table_column_dictionary`]), otherwise [`Self::name`].
    #[must_use]
    pub fn stored_column(&self) -> &str {
        if self.table_column {
            &self.source_name
        } else {
            &self.name
        }
    }

    /// Whether the column is a table column returned as a dictionary
    /// ([`Self::table_column_dictionary`]).
    #[must_use]
    pub fn is_table_column(&self) -> bool {
        self.table_column
    }

    /// The column's field in a scan's output: `Utf8View` for the key's text, the
    /// function's own result field for an answer, and that field as a dictionary
    /// for an answer returned as one ([`Self::as_dictionary`]).
    #[must_use]
    pub fn field(&self) -> FieldRef {
        Arc::clone(&self.field)
    }

    /// Whether `schema` (a table's schema) holds this column's JSON column (or
    /// table column) at its index, as a string column.
    #[must_use]
    pub(crate) fn matches(&self, schema: &Schema) -> bool {
        schema.fields().get(self.source).is_some_and(|field| {
            field.name() == &self.source_name && is_json_text_type(field.data_type())
        })
    }

    /// `__cayenne_json_top_level_value(<json column>, '<key>')` over `schema`,
    /// where the JSON column is at [`Self::source`]; for an answer, its value
    /// function over that.
    fn computed(&self, schema: &Schema) -> Result<Arc<dyn PhysicalExpr>> {
        let json: Arc<dyn PhysicalExpr> = Arc::new(Column::new(&self.source_name, self.source));
        self.computed_from(json, schema, &Arc::new(ConfigOptions::default()))
    }

    /// This column computed from `json`, an expression over `schema` returning
    /// the JSON column's documents (for a table column's dictionary, the table
    /// column's values, which are cast to the dictionary).
    pub(crate) fn computed_from(
        &self,
        json: Arc<dyn PhysicalExpr>,
        schema: &Schema,
        config: &Arc<ConfigOptions>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        if self.table_column {
            return Ok(Arc::new(CastExpr::new(
                json,
                self.field.data_type().clone(),
                None,
            )));
        }
        let key: Arc<dyn PhysicalExpr> =
            Arc::new(Literal::new(ScalarValue::Utf8(Some(self.key.clone()))));
        let text: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            Arc::clone(&JSON_TOP_LEVEL_VALUE_UDF),
            vec![json, key],
            schema,
            Arc::clone(config),
        )?);
        let Some(answer) = self.answer else {
            return Ok(text);
        };
        let answer: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            answer.value_function(),
            vec![text],
            schema,
            Arc::clone(config),
        )?);
        // A scan declares the column with this column's field: the function's
        // result, or a dictionary of it, which the answer is cast to.
        let computed = answer.data_type(schema)?;
        if computed != *self.value_type() {
            return exec_err!(
                "Cannot compute JSON key column '{}': its function returns {computed}, not {}",
                self.name,
                self.value_type()
            );
        }
        if self.is_dictionary() {
            return Ok(Arc::new(CastExpr::new(
                answer,
                self.field.data_type().clone(),
                None,
            )));
        }
        Ok(answer)
    }

    /// Whether `other` holds the same values as this column, perhaps in another
    /// type (a dictionary of them).
    fn same_values(&self, other: &Self) -> bool {
        self.source == other.source
            && self.source_name == other.source_name
            && self.key == other.key
            && self.answer == other.answer
            && self.table_column == other.table_column
    }

    /// The column of `rows`, which hold every table column, this column's
    /// values are read from.
    fn source_in<'r>(&self, rows: &'r RecordBatch) -> Result<&'r ArrayRef> {
        let matches = rows
            .schema_ref()
            .fields()
            .get(self.source)
            .is_some_and(|field| field.name() == &self.source_name);
        let Some(column) = rows.columns().get(self.source).filter(|_| matches) else {
            return exec_err!(
                "Cannot read key '{}' of JSON column '{}': the in-memory rows have no such column at index {}",
                self.key,
                self.source_name,
                self.source
            );
        };
        Ok(column)
    }

    /// This column for the rows of `json`, a JSON column's documents (for a table
    /// column's dictionary, the table column's values).
    fn values(&self, json: &dyn Array) -> Result<ArrayRef> {
        if self.table_column {
            return Ok(arrow::compute::cast(json, self.field.data_type())?);
        }
        self.values_from_text(&top_level_values(json, &self.key)?)
    }

    /// The column of the text this answer column's function reads, its key's;
    /// `None` for a column that is not an answer.
    fn key_text(&self) -> Option<Self> {
        self.answer?;
        Self::new(self.source, &self.source_name, &self.key)
    }

    /// This column for rows whose key has the values `text`: `text` itself, or
    /// the answers of the function over it.
    fn values_from_text(&self, text: &ArrayRef) -> Result<ArrayRef> {
        let Some(answer) = self.answer else {
            return Ok(Arc::clone(text));
        };
        let answers = answer.evaluate(text)?;
        if answers.data_type() == self.field.data_type() {
            return Ok(answers);
        }
        Ok(arrow::compute::cast(&answers, self.field.data_type())?)
    }
}

/// The type a scan returns a string answer column in when the files it reads
/// store the answers as a dictionary: a dictionary of `values`, the function's
/// result type, with `UInt32` keys. Vortex stores a dictionary's codes as `u8` or
/// `u16`, which widen to these without a copy of any value; the keys are wider
/// than the codes because an aggregate grouping on the column holds every
/// distinct value of every file it reads in one dictionary, more than `u16` keys
/// can index.
#[must_use]
pub fn stored_dictionary_type(values: DataType) -> DataType {
    DataType::Dictionary(Box::new(DataType::UInt32), Box::new(values))
}

/// Whether a column of `data_type` can hold the JSON documents
/// [`top_level_value`] reads.
pub(crate) fn is_json_text_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
    )
}

/// A table whose scans can return [`JsonKeyColumn`]s after the table columns they
/// project: Cayenne, or a table that reads it in its place.
#[async_trait]
pub trait JsonKeyColumnScan: Send + Sync {
    /// Whether a scan planned now would return the key columns itself. When it
    /// would not, a rewrite to key columns only adds work: the caller computes
    /// them from the JSON columns.
    fn serves_json_keys(&self) -> bool;

    /// Whether every data file a scan planned now would read stores the column
    /// `key`'s values are read from ([`JsonKeyColumn::stored_column`]: a
    /// `json_get_str` answer column, or a string column of the table) as a
    /// dictionary, so the scan can return `key` as one
    /// ([`JsonKeyColumn::as_dictionary`], [`JsonKeyColumn::table_column_dictionary`])
    /// without expanding it. `false` when that is not known now: the scan then
    /// returns the column's own type. Either answer gives the same rows; it
    /// decides only what the scan and the plan above it spend.
    fn stores_dictionary(&self, key: &JsonKeyColumn) -> bool;

    /// Plans a scan whose output is the table columns `projection` selects, in
    /// that order, then one column per entry of `keys`, named and typed as
    /// [`JsonKeyColumn::field`]. `None` when this table cannot produce them now.
    ///
    /// # Errors
    ///
    /// Any error planning the scan.
    async fn scan_with_json_keys(
        &self,
        state: &dyn Session,
        projection: &[usize],
        keys: &[JsonKeyColumn],
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>>;
}

/// A reference to a table serves key columns as the table does, so a
/// [`JsonKeyScanResolver`] can hand back a table it found without owning it.
#[async_trait]
impl<T: JsonKeyColumnScan + ?Sized> JsonKeyColumnScan for &T {
    fn serves_json_keys(&self) -> bool {
        (**self).serves_json_keys()
    }

    fn stores_dictionary(&self, key: &JsonKeyColumn) -> bool {
        (**self).stores_dictionary(key)
    }

    async fn scan_with_json_keys(
        &self,
        state: &dyn Session,
        projection: &[usize],
        keys: &[JsonKeyColumn],
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        (**self)
            .scan_with_json_keys(state, projection, keys, filters, limit)
            .await
    }
}

/// `schema`'s fields selected by `projection`, then `keys`' fields.
pub(crate) fn schema_with_json_keys(
    schema: &Schema,
    projection: Option<&[usize]>,
    keys: &[JsonKeyColumn],
) -> Result<SchemaRef> {
    let mut fields: Vec<FieldRef> = match projection {
        Some(projection) => projection
            .iter()
            .map(|&index| {
                schema.fields().get(index).cloned().ok_or_else(|| {
                    internal_datafusion_err!(
                        "Projection index {index} is out of bounds for a schema of {} fields",
                        schema.fields().len()
                    )
                })
            })
            .collect::<Result<_>>()?,
        None => schema.fields().iter().cloned().collect(),
    };
    fields.extend(keys.iter().map(JsonKeyColumn::field));
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

/// The projection a file scan pushes into its source for `keys`: the columns of
/// `table_schema` (the source's table schema) that `projection` selects, then each
/// key column computed from its JSON column, then the `trailing` columns. The
/// scan's expression adapter ([`JsonKeyExprAdapterFactory`]) reads a file's stored
/// values in place of a computed key column when the file has them.
pub(crate) fn file_projection_with_json_keys(
    table_schema: &Schema,
    projection: &[usize],
    keys: &[JsonKeyColumn],
    trailing: &[usize],
) -> Result<ProjectionExprs> {
    let mut exprs: Vec<ProjectionExpr> = ProjectionExprs::from_indices(projection, table_schema)
        .iter()
        .cloned()
        .collect();
    for key in keys {
        if !key.matches(table_schema) {
            return exec_err!(
                "Cannot read key '{}' of JSON column '{}': the scanned table has no such string column at index {}",
                key.key,
                key.source_name,
                key.source
            );
        }
        exprs.push(ProjectionExpr::new(
            key.computed(table_schema)?,
            key.name.clone(),
        ));
    }
    exprs.extend(
        ProjectionExprs::from_indices(trailing, table_schema)
            .iter()
            .cloned(),
    );
    Ok(ProjectionExprs::new(exprs))
}

/// Whether `key` can be extracted with [`top_level_value`]: a key that parses as
/// an integer is an array index to the `json_get_*` functions.
#[must_use]
pub(crate) fn is_shreddable_key(key: &str) -> bool {
    key.parse::<isize>().is_err()
}

/// Name of [`JsonTopLevelValue`] in plans. Not registered with any session, so SQL
/// cannot call it: Cayenne builds it into the plans it rewrites.
pub(crate) const JSON_TOP_LEVEL_VALUE_NAME: &str = "__cayenne_json_top_level_value";

/// `__cayenne_json_top_level_value(json, key)`: [`top_level_value`] over a column,
/// as text the `json_get_*` functions read exactly as they read `key` in `json`.
/// `key` must be a non-NULL string literal that does not parse as an integer.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct JsonTopLevelValue;

static JSON_TOP_LEVEL_VALUE_SIGNATURE: LazyLock<Signature> = LazyLock::new(|| {
    Signature::one_of(
        [DataType::Utf8, DataType::Utf8View, DataType::LargeUtf8]
            .into_iter()
            .map(|json| TypeSignature::Exact(vec![json, DataType::Utf8]))
            .collect(),
        Volatility::Immutable,
    )
});

/// The shared [`ScalarUDF`] for [`JsonTopLevelValue`].
pub(crate) static JSON_TOP_LEVEL_VALUE_UDF: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(JsonTopLevelValue)));

impl ScalarUDFImpl for JsonTopLevelValue {
    fn name(&self) -> &str {
        JSON_TOP_LEVEL_VALUE_NAME
    }

    fn signature(&self) -> &Signature {
        &JSON_TOP_LEVEL_VALUE_SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8View)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [json, key] = args.args.as_slice() else {
            return exec_err!("{JSON_TOP_LEVEL_VALUE_NAME} takes a JSON column and a key");
        };
        let ColumnarValue::Scalar(ScalarValue::Utf8(Some(key))) = key else {
            return plan_err!(
                "{JSON_TOP_LEVEL_VALUE_NAME} takes its key as a non-NULL string literal"
            );
        };
        if !is_shreddable_key(key) {
            return plan_err!(
                "{JSON_TOP_LEVEL_VALUE_NAME} cannot extract key '{key}': a key that parses as an integer is an array index to the JSON functions"
            );
        }
        match json {
            ColumnarValue::Array(array) => {
                Ok(ColumnarValue::Array(top_level_values(array.as_ref(), key)?))
            }
            ColumnarValue::Scalar(scalar) => {
                let array = scalar.to_array_of_size(1)?;
                let values = top_level_values(array.as_ref(), key)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &values, 0,
                )?))
            }
        }
    }
}

/// [`top_level_value`] of every row of a string array, as a string view array.
fn top_level_values(json: &dyn Array, key: &str) -> Result<ArrayRef> {
    if let Some(views) = json.as_string_view_opt()
        && let Some(values) = top_level_values_in_place(views, key)
    {
        return Ok(Arc::new(values));
    }
    let mut out = StringViewBuilder::with_capacity(json.len());
    macro_rules! extract {
        ($array:expr) => {{
            for doc in $array.iter() {
                out.append_option(doc.and_then(|doc| top_level_value(doc, key)));
            }
        }};
    }
    match json.data_type() {
        DataType::Utf8 => extract!(json.as_string::<i32>()),
        DataType::LargeUtf8 => extract!(json.as_string::<i64>()),
        DataType::Utf8View => extract!(json.as_string_view()),
        other => {
            return exec_err!("{JSON_TOP_LEVEL_VALUE_NAME} takes a string column, not {other}");
        }
    }
    Ok(Arc::new(out.finish()))
}

/// [`top_level_values`] of a string view array without copying a value: each
/// value is a substring of its document, so its view points into the document's
/// own buffer. `None` when a value lies beyond what a view can address (an offset
/// past `u32::MAX`), and the caller copies instead.
fn top_level_values_in_place(json: &StringViewArray, key: &str) -> Option<StringViewArray> {
    let mut views: Vec<u128> = Vec::with_capacity(json.len());
    let mut nulls = NullBufferBuilder::new(json.len());
    for (row, &view) in json.views().iter().enumerate() {
        let document = (!json.is_null(row)).then(|| json.value(row));
        let Some((document, range)) = document
            .and_then(|document| top_level_value_range(document, key).map(|r| (document, r)))
        else {
            views.push(0);
            nulls.append_null();
            continue;
        };
        let value = document.get(range.clone())?.as_bytes();
        // A value longer than a view's inline capacity lies in a document longer
        // than that, which the view keeps in one of the array's data buffers.
        let value_view = if value.len() <= MAX_INLINE_VIEW_BYTES {
            make_view(value, 0, 0)
        } else {
            let view = ByteView::from(view);
            let offset = u64::from(view.offset).checked_add(u64::try_from(range.start).ok()?)?;
            make_view(value, view.buffer_index, u32::try_from(offset).ok()?)
        };
        views.push(value_view);
        nulls.append_non_null();
    }
    StringViewArray::try_new(views.into(), json.data_buffers().to_vec(), nulls.finish()).ok()
}

/// The longest string a view stores inline rather than in a data buffer.
const MAX_INLINE_VIEW_BYTES: usize = 12;

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;
    use arrow::datatypes::{Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use datafusion::execution::FunctionRegistry;
    use datafusion::prelude::SessionContext;

    /// A small seeded generator, so a failure names the seed that reproduces it.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            // xorshift64*
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }

        fn below(&mut self, n: usize) -> usize {
            usize::try_from(self.next() % u64::try_from(n).expect("n fits")).expect("fits")
        }

        fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[self.below(items.len())]
        }
    }

    /// Key spellings, including escaped forms of the keys the tests extract, so a
    /// match must compare decoded keys.
    const KEYS: [&str; 9] = [
        r#""a""#,
        r#""\u0061""#,
        r#""url.path""#,
        r#""url\u002epath""#,
        r#""dup""#,
        r#""ké""#,
        r#""k\u00e9""#,
        r#""b""#,
        r#""0""#,
    ];

    fn value(rng: &mut Rng, depth: u32) -> String {
        let choice = if depth > 2 {
            rng.below(8)
        } else {
            rng.below(11)
        };
        match choice {
            0 => r#""plain""#.to_string(),
            1 => r#""esc\"aped\\ é \n""#.to_string(),
            2 => (*rng.pick(&[
                "0",
                "-7",
                "200",
                "9223372036854775807",
                "9223372036854775808",
            ]))
            .to_string(),
            3 => (*rng.pick(&["1.5", "-0.0", "1e5", "2E-3", "1.0"])).to_string(),
            4 => "true".to_string(),
            5 => "false".to_string(),
            6 => "null".to_string(),
            7 => r#""/api/v1/items""#.to_string(),
            8 => {
                let n = rng.below(4);
                let items: Vec<String> = (0..n).map(|_| value(rng, depth + 1)).collect();
                format!("[{}]", items.join(", "))
            }
            _ => object(rng, depth + 1),
        }
    }

    fn object(rng: &mut Rng, depth: u32) -> String {
        let n = rng.below(5);
        let ws = *rng.pick(&["", " ", "\n\t "]);
        let members: Vec<String> = (0..n)
            .map(|_| format!("{ws}{}{ws}:{ws}{}", rng.pick(&KEYS), value(rng, depth)))
            .collect();
        format!("{{{}{ws}}}", members.join(","))
    }

    /// A document: usually an object, sometimes another JSON value, truncated, with
    /// garbage after it, or not JSON at all.
    fn document(rng: &mut Rng) -> Option<String> {
        let doc = match rng.below(20) {
            0 => return None,
            1 => String::new(),
            2 => value(rng, 0),
            3 => "not json".to_string(),
            4 => format!("{} trailing", object(rng, 0)),
            5 | 6 => {
                let full = object(rng, 0);
                let cut = rng.below(full.len() + 1);
                // Cut on a char boundary.
                let cut = (0..=cut)
                    .rev()
                    .find(|&i| full.is_char_boundary(i))
                    .unwrap_or(0);
                full[..cut].to_string()
            }
            7 => {
                // A malformed value inside an otherwise well-formed object.
                r#"{"a": [1, 2, oops], "url.path": "x"}"#.to_string()
            }
            _ => object(rng, 0),
        };
        Some(doc)
    }

    const EXTRACTED_KEYS: [&str; 5] = ["a", "url.path", "dup", "ké", "missing"];
    const FUNCTIONS: [&str; 9] = [
        "json_get_str",
        "json_get_int",
        "json_get_float",
        "json_get_bool",
        "json_get_json",
        "json_as_text",
        "json_length",
        "json_get",
        "json_get_array",
    ];
    const REST_PATHS: [&str; 5] = ["", ", 'a'", ", 0", ", 'a', 0", ", 'b'"];

    /// `f(document, key, rest...)` equals `f(top_level_value(document, key), rest...)`
    /// for every function, key and remaining path, over generated documents that
    /// include escaped and duplicate keys, nested and malformed values, non-object
    /// documents, truncated documents and trailing garbage.
    #[tokio::test]
    async fn extracting_a_key_leaves_every_json_function_s_answer_unchanged() {
        // Answers that are not NULL, per function: the comparison must not be
        // vacuous, two NULLs agree whatever the extraction did.
        let mut answered = std::collections::BTreeMap::<&str, usize>::new();
        for seed in [1_u64, 0x5eed, 20_261_127] {
            let mut rng = Rng(seed);
            let docs: Vec<Option<String>> = (0..1500).map(|_| document(&mut rng)).collect();
            let ctx = SessionContext::new();
            let mut ctx_state = ctx.state();
            datafusion_functions_json::register_all(&mut ctx_state)
                .expect("register json functions");
            let ctx = SessionContext::new_with_state(ctx_state);
            // Test-only: these functions are never registered outside Cayenne's plans.
            ctx.register_udf(ScalarUDF::clone(&JSON_TOP_LEVEL_VALUE_UDF));
            for f in FUNCTIONS {
                let function = ctx.udf(f).expect("a JSON function");
                let value = value::value_function_for(&function).expect("a value function");
                ctx.register_udf(ScalarUDF::clone(&value));
            }
            for key in EXTRACTED_KEYS {
                let values: StringArray = docs
                    .iter()
                    .map(|d| d.as_deref().and_then(|d| top_level_value(d, key)))
                    .collect();
                let docs_array: StringArray = docs.iter().map(Option::as_deref).collect();
                let schema = Arc::new(Schema::new(vec![
                    Field::new("doc", DataType::Utf8, true),
                    Field::new("val", DataType::Utf8, true),
                ]));
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(docs_array) as ArrayRef,
                        Arc::new(values) as ArrayRef,
                    ],
                )
                .expect("batch");
                let table = MemTable::try_new(schema, vec![vec![batch]]).expect("table");
                ctx.deregister_table("t").expect("deregister");
                ctx.register_table("t", Arc::new(table)).expect("register");
                for f in FUNCTIONS {
                    for rest in REST_PATHS {
                        // With no path left, the rewrite applies the function's value
                        // function to the key column instead.
                        let value_function = if rest.is_empty() {
                            format!(
                                "__cayenne_{f}(val) AS via_value_function, \
                                 __cayenne_{f}({JSON_TOP_LEVEL_VALUE_NAME}(arrow_cast(doc, 'Utf8View'), '{key}')) AS via_value_views"
                            )
                        } else {
                            "NULL AS via_value_function, NULL AS via_value_views".to_string()
                        };
                        let sql = format!(
                            "SELECT doc, {f}(doc, '{key}'{rest}) AS whole, {f}(val{rest}) AS extracted, \
                             {f}({JSON_TOP_LEVEL_VALUE_NAME}(doc, '{key}'){rest}) AS via_udf, \
                             {f}({JSON_TOP_LEVEL_VALUE_NAME}(arrow_cast(doc, 'Utf8View'), '{key}'){rest}) AS via_views, \
                             {value_function} \
                             FROM t"
                        );
                        let batches = ctx
                            .sql(&sql)
                            .await
                            .unwrap_or_else(|e| panic!("plan {sql}: {e}"))
                            .collect()
                            .await
                            .unwrap_or_else(|e| panic!("run {sql}: {e}"));
                        for b in &batches {
                            for row in 0..b.num_rows() {
                                let whole =
                                    ScalarValue::try_from_array(b.column(1), row).expect("whole");
                                let extracted = ScalarValue::try_from_array(b.column(2), row)
                                    .expect("extracted");
                                if !whole.is_null() {
                                    *answered.entry(f).or_default() += 1;
                                }
                                let via_udf =
                                    ScalarValue::try_from_array(b.column(3), row).expect("via_udf");
                                assert_eq!(
                                    whole, via_udf,
                                    "seed {seed}: {f}(doc, '{key}'{rest}) differs through {JSON_TOP_LEVEL_VALUE_NAME}"
                                );
                                // Over string views the values are views into the
                                // documents' own buffers rather than copies.
                                let via_views = ScalarValue::try_from_array(b.column(4), row)
                                    .expect("via_views");
                                assert_eq!(
                                    whole, via_views,
                                    "seed {seed}: {f}(doc, '{key}'{rest}) differs through {JSON_TOP_LEVEL_VALUE_NAME} over string views"
                                );
                                assert_eq!(
                                    whole,
                                    extracted,
                                    "seed {seed}: {f}(doc, '{key}'{rest}) differs from {f}(value{rest}) for doc {:?}",
                                    b.column(0).as_any().downcast_ref::<StringArray>().map(|a| {
                                        (!a.is_null(row)).then(|| a.value(row).to_string())
                                    })
                                );
                                if rest.is_empty() {
                                    for (column, via) in [(5, "key values"), (6, "key value views")]
                                    {
                                        assert_eq!(
                                            b.schema().field(column).data_type(),
                                            b.schema().field(1).data_type(),
                                            "seed {seed}: __cayenne_{f} over {via} returns another type"
                                        );
                                        let value =
                                            ScalarValue::try_from_array(b.column(column), row)
                                                .expect("value function");
                                        assert_eq!(
                                            whole,
                                            value,
                                            "seed {seed}: {f}(doc, '{key}') differs from __cayenne_{f} over {via} for doc {:?}",
                                            b.column(0).as_any().downcast_ref::<StringArray>().map(
                                                |a| {
                                                    (!a.is_null(row))
                                                        .then(|| a.value(row).to_string())
                                                }
                                            )
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        // Every function answered, many times over, so the comparisons were not vacuous.
        for f in FUNCTIONS {
            let n = answered.get(f).copied().unwrap_or(0);
            assert!(
                n >= 200,
                "{f} answered only {n} times: the documents exercise too little"
            );
        }
    }

    #[test]
    fn values_of_string_views_point_into_the_documents() {
        let documents = StringViewArray::from(vec![
            Some(r#"{"k": "short"}"#),
            Some(r#"{"other": 1, "k": "a value longer than twelve bytes", "z": 2}"#),
            None,
            Some(r#"{"k": 1}"#),
            Some("[1, 2, 3, 4, 5, 6, 7, 8, 9]"),
        ]);
        let values = top_level_values_in_place(&documents, "k").expect("views into the documents");
        let expected: Vec<Option<&str>> = vec![
            Some(r#""short""#),
            Some(r#""a value longer than twelve bytes""#),
            None,
            Some("1"),
            None,
        ];
        assert_eq!(values.iter().collect::<Vec<_>>(), expected);
        // No value was copied: the result holds the documents' buffers, and the
        // long value's view points into one of them.
        assert_eq!(values.data_buffers().len(), documents.data_buffers().len());
        for (value, document) in values
            .data_buffers()
            .iter()
            .zip(documents.data_buffers().iter())
        {
            assert_eq!(value.as_ptr(), document.as_ptr());
        }
    }

    #[test]
    fn the_value_is_the_first_match_after_decoding_keys() {
        let doc = r#"{"dup": 1, "url.path": "/a", "dup": 2, "x": {"y": [1, 2]}}"#;
        assert_eq!(top_level_value(doc, "dup"), Some("1"));
        assert_eq!(top_level_value(doc, "url.path"), Some(r#""/a""#));
        assert_eq!(top_level_value(doc, "x"), Some(r#"{"y": [1, 2]}"#));
        assert_eq!(top_level_value(doc, "missing"), None);
        assert_eq!(top_level_value(r#"["a"]"#, "a"), None);
        assert_eq!(top_level_value("", "a"), None);
        // A malformed value: the rest of the document, which the functions read a
        // prefix of exactly as they would in place.
        assert_eq!(
            top_level_value(r#"{"a": [1, oops], "b": 2}"#, "a"),
            Some(r#"[1, oops], "b": 2}"#)
        );
        assert!(!is_shreddable_key("0") && !is_shreddable_key("-3"));
        assert!(is_shreddable_key("url.path") && is_shreddable_key("0x1"));
    }

    /// The crates the current [`JSON_KEY_SEMANTICS_VERSION`] and the value
    /// functions' fast path were proven against by the differential tests, at the
    /// versions they ran with.
    const PROVEN_AGAINST: [(&str, &str); 2] =
        [("datafusion-functions-json", "0.56.0"), ("jiter", "0.17.0")];

    /// The workspace links exactly the versions of the JSON crates the stored key
    /// columns' rules were proven against. When one moves, the rules may no
    /// longer match what `json_get_*` returns, and a stored column written under
    /// the old ones would be read as if they still held.
    #[test]
    fn the_semantics_version_was_proven_against_the_linked_json_crates() {
        let lock_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../Cargo.lock");
        let lock = std::fs::read_to_string(lock_path).expect("read the workspace Cargo.lock");
        for (name, proven) in PROVEN_AGAINST {
            let locked: Vec<&str> = lock
                .split("[[package]]")
                .filter(|package| {
                    package
                        .lines()
                        .any(|line| line.trim() == format!("name = \"{name}\""))
                })
                .filter_map(|package| {
                    package.lines().find_map(|line| {
                        line.trim()
                            .strip_prefix("version = \"")
                            .and_then(|rest| rest.strip_suffix('"'))
                    })
                })
                .collect();
            assert_eq!(
                locked,
                vec![proven],
                "Cargo.lock pins {name} {locked:?}, but JSON_KEY_SEMANTICS_VERSION \
                 {JSON_KEY_SEMANTICS_VERSION} and the value functions were proven against \
                 {name} {proven}. Run `cargo test -p cayenne --lib json_shred` (the \
                 differential tests extracting_a_key_leaves_every_json_function_s_answer_unchanged \
                 and value_functions_answer_as_the_json_functions_do): if an extraction \
                 answer changed, fix top_level_value and bump JSON_KEY_SEMANTICS_VERSION in \
                 crates/cayenne/src/json_shred.rs, so files whose key columns were stored \
                 under the old rules are computed again rather than read; if a value \
                 function's answer changed, fix its fast path in json_shred/value.rs, and \
                 if json_get_str, json_get_int, json_get_float or json_get_bool answer a \
                 value differently, bump JSON_ANSWER_SEMANTICS_VERSION as \
                 stored_answers_were_recorded_under_the_current_semantics_version asks, so \
                 stored answers are computed again rather than read. Then record {name} \
                 at its new version in PROVEN_AGAINST."
            );
        }
    }

    /// One walk for many keys finds, for each, exactly what [`top_level_value`]
    /// finds for it alone: over generated documents with escaped, duplicate and
    /// non-ASCII keys, malformed and truncated values, non-objects and trailing
    /// garbage, and for key sets in every order, with keys present and absent.
    #[test]
    fn one_walk_for_many_keys_finds_each_key_s_value() {
        let candidates = ["a", "url.path", "dup", "ké", "b", "missing", "x"];
        let mut found_some = 0_usize;
        for seed in [3_u64, 0xfeed, 20_261_126] {
            let mut rng = Rng(seed);
            let docs: Vec<String> = (0..4000).filter_map(|_| document(&mut rng)).collect();
            for (row, doc) in docs.iter().enumerate() {
                // A different subset and order of the keys for each document.
                let mut keys: Vec<&str> = candidates
                    .iter()
                    .copied()
                    .filter(|_| rng.below(3) != 0)
                    .collect();
                for i in (1..keys.len()).rev() {
                    keys.swap(i, rng.below(i + 1));
                }
                let mut found = vec![Some(0..0); keys.len()];
                top_level_value_ranges(doc, &keys, &mut found);
                for (key, range) in keys.iter().zip(&found) {
                    let one_walk = range.clone().and_then(|range| doc.get(range));
                    assert_eq!(
                        one_walk,
                        top_level_value(doc, key),
                        "seed {seed}, document {row} {doc:?}, key {key:?} among {keys:?}"
                    );
                    found_some += usize::from(one_walk.is_some());
                }
            }
        }
        assert!(
            found_some > 5000,
            "only {found_some} values found: the documents exercise too little"
        );
    }

    /// [`dictionary_column_statistics`] gives the statistics `DataFusion` gives
    /// the cast that packs the column into the same dictionary: over key types
    /// that index every value and ones that do not, values whose arrays bound
    /// their distinct values and ones that do not, and exact, estimated and
    /// absent row and distinct counts.
    #[test]
    fn dictionary_column_statistics_are_datafusions_for_the_cast() {
        let counts = [
            Precision::Absent,
            Precision::Inexact(100),
            Precision::Exact(100),
            Precision::Exact(200),
            Precision::Exact(70_000),
        ];
        let (mut exact, mut estimated) = (0_usize, 0_usize);
        for values in [DataType::Utf8, DataType::Utf8View, DataType::LargeUtf8] {
            let bound = |text: &str| {
                ScalarValue::from(text)
                    .cast_to(&values)
                    .expect("a string casts to the column's type")
            };
            for key in [
                DataType::Int8,
                DataType::UInt8,
                DataType::Int16,
                DataType::UInt16,
                DataType::Int32,
                DataType::UInt32,
                DataType::Int64,
                DataType::UInt64,
            ] {
                let dictionary = DataType::Dictionary(Box::new(key), Box::new(values.clone()));
                let input_schema = Schema::new(vec![Field::new("c", values.clone(), true)]);
                let projection = ProjectionExprs::new(vec![ProjectionExpr::new(
                    Arc::new(CastExpr::new(
                        Arc::new(Column::new("c", 0)),
                        dictionary.clone(),
                        None,
                    )),
                    "d",
                )]);
                let output_schema = projection
                    .project_schema(&input_schema)
                    .expect("the cast projects");
                for num_rows in counts {
                    for distinct_count in counts {
                        for null_count in [Precision::Exact(3), Precision::Inexact(3)] {
                            let column = ColumnStatistics {
                                null_count,
                                distinct_count,
                                min_value: null_count.map(|_| bound("a")),
                                max_value: null_count.map(|_| bound("z")),
                                sum_value: Precision::Absent,
                                byte_size: Precision::Exact(4_096),
                            };
                            let mut datafusion = projection
                                .project_statistics_with_input_schema(
                                    datafusion::common::Statistics {
                                        num_rows,
                                        total_byte_size: Precision::Absent,
                                        column_statistics: vec![column.clone()],
                                    },
                                    &input_schema,
                                    &output_schema,
                                )
                                .expect("the cast's statistics project");
                            let datafusion = datafusion.column_statistics.remove(0);
                            let cayenne =
                                dictionary_column_statistics(&column, &num_rows, &dictionary);
                            assert_eq!(
                                cayenne, datafusion,
                                "{dictionary}: {num_rows:?} rows, {distinct_count:?} distinct, \
                                 {null_count:?} NULLs"
                            );
                            match cayenne.null_count {
                                Precision::Exact(_) => exact += 1,
                                _ => estimated += 1,
                            }
                        }
                    }
                }
            }
        }
        // Half the cases come in with an estimated NULL count, which stays one.
        assert_eq!(exact + estimated, 3 * 8 * 5 * 5 * 2);
        assert!(
            exact > 0 && estimated > exact,
            "both outcomes compared: {exact} exact, {estimated} estimated"
        );
    }
}
