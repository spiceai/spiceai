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

//! The partition key of a table in the object-native location.
//!
//! Such a table keeps its partitions in one table: every data file holds the
//! rows of exactly one value of the key, and its manifest entry records that
//! value (its *tag*), encoded one string per key field by
//! [`runtime_table_partition::creator::filename::encode_key`]. A file without a
//! tag may hold rows of any key.
//!
//! The writer computes a row's key with the key expressions; a scan skips a file
//! when its filters prove no row of the file can match ([`TagFilter`]). The two
//! must agree exactly, so both go through [`PartitionKey`]:
//!
//! - Each key value is cast to its field's declared type (the expression's type
//!   over the table's columns) before it is encoded, so a key computed over a
//!   column read as `Utf8View` and one computed over `Utf8` encode alike.
//! - A scan computes the keys a filter allows by evaluating the same expression
//!   over the table's own column type, the type the writer evaluated it over,
//!   for the filter's literals cast to that type without loss. A literal that
//!   does not cast exactly constrains nothing.
//! - A tag encoded under a type other than the field's declared type constrains
//!   nothing either, so a file written before a column was widened is read.
//!
//! Equality filters narrow the keys (`c = v`, `c IN (…)`, an `OR` of
//! equalities on one column, and the same on the key expression itself). Range
//! filters (`<`, `<=`, `>`, `>=`, `BETWEEN`) on the column of a
//! `date_trunc(unit, c)` key narrow it to the keys from `date_trunc(unit, low)`
//! to `date_trunc(unit, high)`, when `c` is a timestamp without a time zone or in
//! UTC: truncation is then monotonic, so every row in the range has a key there.
//! In another time zone, truncation follows local time, which repeats an hour
//! when clocks go back, so a later instant can truncate to an earlier key.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::common::DFSchema;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{BinaryExpr, ExprSchemable, Operator, expr::InList};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::Expr;
use datafusion::scalar::ScalarValue;
use datafusion_datasource::PartitionedFile;
use runtime_table_partition::creator::filename::encode_key;
use runtime_table_partition::expression::PartitionedBy;

use crate::metadata::PartitionSpecField;

/// One field of a partition key: the user's expression text, and the expression
/// it parsed to over the table's columns.
#[derive(Debug, Clone)]
pub struct PartitionKeyField {
    /// The key field's name, as `partition_by` names it.
    pub name: String,
    /// The expression as the user wrote it, which the table records.
    pub expression: String,
    /// `expression` parsed over the table's columns.
    pub expr: Expr,
}

impl PartitionKeyField {
    /// The field `partition_by` parsed to, recording `expression`, the text it
    /// was parsed from.
    #[must_use]
    pub fn new(partitioned_by: PartitionedBy, expression: String) -> Self {
        Self {
            name: partitioned_by.name,
            expression,
            expr: partitioned_by.expression,
        }
    }
}

/// A field planned for writing and pruning.
#[derive(Debug)]
struct PlannedField {
    field: PartitionKeyField,
    /// The single table column the expression reads.
    column: String,
    /// The expression's type over the table's columns.
    declared_type: DataType,
    /// Every encoded value of the declared type starts with this.
    tag_prefix: String,
    /// The expression planned over a schema of only its column, at the
    /// column's table type, to compute the keys of filter literals.
    over_column: Arc<dyn PhysicalExpr>,
    column_schema: SchemaRef,
    /// Whether the expression gives a row the same key wherever and whenever it
    /// is computed (see [`computes_keys_alike`]), so a key a filter implies is
    /// the key the writer recorded. A field that does not narrows no scan.
    narrows: bool,
    /// Whether the expression is `date_trunc(unit, column)` over a timestamp
    /// that truncates monotonically ([`truncates_monotonically`]), so a range
    /// of the column bounds the key.
    monotonic: bool,
}

/// Why [`PartitionKey::try_compute_for`] could not compute the key of a row.
#[derive(Debug)]
pub(crate) enum KeyFailure {
    /// The key column `column` could not be read at the table's type.
    Convert { column: String, cause: String },
    /// The key expression `expression`, as the table's `partition_by` writes
    /// it, failed on a row.
    Compute {
        expression: String,
        source: datafusion::error::DataFusionError,
    },
}

/// A table's partition key, planned over its schema.
#[derive(Debug)]
pub(crate) struct PartitionKey {
    fields: Vec<PlannedField>,
}

impl PartitionKey {
    /// Plan `fields` over `schema`.
    ///
    /// # Errors
    ///
    /// A message naming the field when its expression does not read exactly
    /// one column of `schema`, is volatile, or has a type whose values the
    /// manifest cannot record.
    pub(crate) fn try_new(fields: &[PartitionKeyField], schema: &Schema) -> Result<Self, String> {
        if fields.is_empty() {
            return Err("a partition key has at least one field".to_string());
        }
        let table_schema = DFSchema::try_from(schema.clone()).map_err(|e| e.to_string())?;
        let planned = fields
            .iter()
            .map(|field| plan_field(field, schema, &table_schema))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { fields: planned })
    }

    /// The key expressions, over the table's columns, in field order.
    pub(crate) fn write_exprs(&self) -> Vec<Expr> {
        self.fields
            .iter()
            .map(|field| field.field.expr.clone())
            .collect()
    }

    /// The key as the table records it.
    pub(crate) fn spec(&self) -> Vec<PartitionSpecField> {
        self.fields
            .iter()
            .map(|field| PartitionSpecField {
                name: field.field.name.clone(),
                expression: field.field.expression.clone(),
                column: field.column.clone(),
            })
            .collect()
    }

    /// Whether `stored`, the key a table records, tags files as this key does
    /// ([`crate::metadata::partition_specs_match`]).
    pub(crate) fn matches_spec(&self, stored: &[PartitionSpecField]) -> bool {
        crate::metadata::partition_specs_match(Some(stored), Some(&self.spec()))
    }

    /// `key`, one value per field as the writer computed it, in the encoding
    /// the manifest records. `None` when a value does not cast to its field's
    /// declared type or has no encoding: the file is then recorded untagged.
    pub(crate) fn encode(&self, key: &[ScalarValue]) -> Option<Vec<String>> {
        if key.len() != self.fields.len() {
            return None;
        }
        self.fields
            .iter()
            .zip(key)
            .map(|(field, value)| {
                let value = if value.data_type() == field.declared_type {
                    value.clone()
                } else {
                    value.cast_to(&field.declared_type).ok()?
                };
                encode_key(&value).ok()
            })
            .collect()
    }

    /// Whether the key of every row of `batches` can be computed, as the write
    /// that puts those rows in the table's files computes it.
    ///
    /// `false` when a key expression fails on a row (a division by zero, a time
    /// its type cannot hold), and for a batch that lacks a field's column or
    /// holds it at another type than the table's, which this does not judge. A
    /// field that is its column computes nothing, so it is not evaluated.
    pub(crate) fn computes_for(&self, batches: &[RecordBatch]) -> bool {
        self.fields
            .iter()
            .filter(|field| !matches!(field.field.expr, Expr::Column(_)))
            .all(|field| batches.iter().all(|batch| field.computes_for(batch)))
    }

    /// Computes the key of every row of `batches`, as the write that puts those
    /// rows in the table's files computes it, and reports why the first row it
    /// cannot compute fails.
    ///
    /// Unlike [`Self::computes_for`], it judges a batch that holds a field's
    /// column at another type than the table's, such as the string views an
    /// update reads: that column is converted as the write converts it, and no
    /// other column is. A batch that lacks the column is computed over nulls,
    /// which the write stores for a column its rows lack. A field that is its
    /// column computes nothing, so it is not evaluated.
    ///
    /// # Errors
    ///
    /// [`KeyFailure::Compute`] with a key expression's own error, and
    /// [`KeyFailure::Convert`] for a key column the table's type cannot hold.
    pub(crate) fn try_compute_for(
        &self,
        batches: &[RecordBatch],
    ) -> std::result::Result<(), KeyFailure> {
        for field in self
            .fields
            .iter()
            .filter(|field| !matches!(field.field.expr, Expr::Column(_)))
        {
            for batch in batches {
                field.try_compute_for(batch)?;
            }
        }
        Ok(())
    }

    /// Whether any field computes its key from its column, so
    /// [`Self::computes_for`] evaluates something.
    pub(crate) fn computes_any(&self) -> bool {
        self.fields
            .iter()
            .any(|field| !matches!(field.field.expr, Expr::Column(_)))
    }

    /// The tags a scan with `filters` (combined with `AND`) can find rows in.
    /// `None` when no filter narrows any field.
    pub(crate) fn tag_filter(&self, filters: &[Expr]) -> Option<TagFilter> {
        let mut allowed: Vec<Option<HashSet<String>>> = vec![None; self.fields.len()];
        let mut ranges: Vec<Option<KeyRange>> = vec![None; self.fields.len()];
        for filter in filters {
            for conjunct in split_conjunction(filter) {
                for (index, field) in self.fields.iter().enumerate() {
                    if let Some(keys) = field.allowed_keys(conjunct) {
                        allowed[index] = Some(match allowed[index].take() {
                            Some(previous) => previous.intersection(&keys).cloned().collect(),
                            None => keys,
                        });
                    }
                    if let Some(range) = field.key_range(conjunct) {
                        ranges[index] = Some(match ranges[index].take() {
                            Some(previous) => previous.intersect(&range),
                            None => range,
                        });
                    }
                }
            }
        }
        (allowed.iter().any(Option::is_some) || ranges.iter().any(Option::is_some)).then(|| {
            TagFilter {
                allowed,
                ranges,
                prefixes: self
                    .fields
                    .iter()
                    .map(|field| field.tag_prefix.clone())
                    .collect(),
            }
        })
    }
}

/// The key a table opened with `configured` partitions by, checked against
/// `stored`, the key the table records.
///
/// # Errors
///
/// [`super::Error::InvalidConfiguration`] when `configured` does not plan over
/// `schema`, and [`super::Error::PartitionKeyChanged`] when it is not the key
/// the table records (a table records its key when it is created, and never
/// changes it: its files are tagged with it).
pub(crate) fn resolve_stored_partition_key(
    table_name: &str,
    schema: &Schema,
    stored: Option<&[PartitionSpecField]>,
    configured: &[PartitionKeyField],
) -> super::Result<Option<PartitionKey>> {
    let key = if configured.is_empty() {
        None
    } else {
        Some(
            PartitionKey::try_new(configured, schema).map_err(|message| {
                super::Error::InvalidConfiguration {
                    table: table_name.to_string(),
                    message,
                }
            })?,
        )
    };
    let matches = match (&key, stored) {
        (None, None) => true,
        (Some(key), Some(stored)) => key.matches_spec(stored),
        _ => false,
    };
    if matches {
        return Ok(key);
    }
    // Named as a dataset writes them, as the refusal of a table in child tables
    // names its expressions.
    let entries = |spec: &[PartitionSpecField]| {
        spec.iter()
            .enumerate()
            .map(|(index, field)| {
                crate::metadata::partition_by_entry(index, &field.name, &field.expression)
            })
            .collect::<Vec<_>>()
    };
    Err(super::Error::PartitionKeyChanged {
        table: table_name.to_string(),
        stored: entries(stored.unwrap_or_default()),
        configured: entries(&key.as_ref().map(PartitionKey::spec).unwrap_or_default()),
    })
}

/// The partition key a data file's manifest entry records, carried on the file
/// a scan lists so the scan can skip it ([`TagFilter::excludes`]).
#[derive(Debug, Clone)]
pub(crate) struct FilePartitionTags(pub(crate) Arc<[String]>);

/// A listing's files grouped by the tags their manifest entries record, so a
/// scan tests each distinct key once and visits only the files of the keys its
/// filters allow.
#[derive(Debug, Default, Clone)]
pub(crate) struct TaggedListing {
    /// The positions in the listing of the files of each tag set. Shared with
    /// the index this one extends, except for the groups the extension touched.
    groups: HashMap<Arc<[String]>, Arc<Vec<usize>>>,
    /// The positions of the files without tags, which every scan visits.
    untagged: Arc<Vec<usize>>,
}

impl TaggedListing {
    pub(crate) fn new(files: &im::Vector<PartitionedFile>) -> Self {
        let mut index = Self::default();
        index.add(files, 0, false);
        index
    }

    /// The index of `files`, a listing whose files before `from` are, in order,
    /// the files this indexes: those groups are shared, and only the groups of
    /// the files from `from` on are copied. `None` when a file from `from` on
    /// is at a location another file of its group has, so the listing names it
    /// twice.
    pub(crate) fn extended(
        &self,
        files: &im::Vector<PartitionedFile>,
        from: usize,
    ) -> Option<Self> {
        let mut index = self.clone();
        index.add(files, from, true).then_some(index)
    }

    /// Adds `files` from `from` on to their groups; with `distinct`, false when
    /// one is at a location a file already in its group has.
    fn add(&mut self, files: &im::Vector<PartitionedFile>, from: usize, distinct: bool) -> bool {
        for position in from..files.len() {
            let file = &files[position];
            let group = match file.extensions.get::<FilePartitionTags>() {
                Some(tags) => self.groups.entry(Arc::clone(&tags.0)).or_default(),
                None => &mut self.untagged,
            };
            let location = &file.object_meta.location;
            if distinct
                && group
                    .iter()
                    .any(|&earlier| files[earlier].object_meta.location == *location)
            {
                return false;
            }
            Arc::make_mut(group).push(position);
        }
        true
    }

    /// The positions, in listing order, of the files whose tags `filter` does
    /// not exclude, and the number of files it excludes.
    pub(crate) fn candidates(&self, filter: &TagFilter) -> (Vec<usize>, usize) {
        let mut positions = self.untagged.as_ref().clone();
        let mut excluded = 0;
        for (tags, files) in &self.groups {
            if filter.excludes(tags) {
                excluded += files.len();
            } else {
                positions.extend_from_slice(files);
            }
        }
        positions.sort_unstable();
        (positions, excluded)
    }
}

/// The partition keys a scan's filters allow, per field.
#[derive(Debug, Clone)]
pub(crate) struct TagFilter {
    /// The encoded keys each field allows; `None` for a field no equality narrows.
    allowed: Vec<Option<HashSet<String>>>,
    /// The keys each field allows by range; `None` for a field no range narrows.
    ranges: Vec<Option<KeyRange>>,
    /// The encoding prefix of each field's declared type.
    prefixes: Vec<String>,
}

impl TagFilter {
    /// Whether no row of a file tagged `tags` can match the filters: some field
    /// the filters narrow has a tag they do not allow. A tag set of another
    /// shape, or a tag encoded under another type, proves nothing.
    pub(crate) fn excludes(&self, tags: &[String]) -> bool {
        if tags.len() != self.allowed.len() {
            return false;
        }
        self.allowed
            .iter()
            .zip(&self.ranges)
            .zip(&self.prefixes)
            .zip(tags)
            .any(|(((allowed, range), prefix), tag)| {
                let Some(encoded) = tag.strip_prefix(prefix.as_str()) else {
                    return false;
                };
                allowed.as_ref().is_some_and(|keys| !keys.contains(tag))
                    || range
                        .as_ref()
                        .is_some_and(|range| range.excludes(tag, encoded))
            })
    }
}

/// The keys of a `date_trunc` field a range filter allows: every key from
/// `lower` to `upper`, both inclusive, as the timestamp values of the field's
/// declared type. A missing bound leaves that side open.
#[derive(Debug, Clone)]
struct KeyRange {
    lower: Option<i64>,
    upper: Option<i64>,
    /// The field's declared type, which every tag the range tests encodes.
    key_type: DataType,
}

impl KeyRange {
    /// The keys both `self` and `other` allow.
    fn intersect(&self, other: &Self) -> Self {
        Self {
            lower: self.lower.max(other.lower),
            upper: match (self.upper, other.upper) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (bound, None) | (None, bound) => bound,
            },
            key_type: self.key_type.clone(),
        }
    }

    /// Whether the key `tag` encodes lies outside the range. `encoded` is `tag`
    /// after its type's prefix. A NULL key is outside every range: a range never
    /// selects a NULL. A tag that is not exactly the encoding of a key of
    /// [`Self::key_type`] proves nothing.
    fn excludes(&self, tag: &str, encoded: &str) -> bool {
        if !matches!(self.key_type, DataType::Timestamp(..)) {
            return false;
        }
        if encoded == "n" {
            return true;
        }
        let Some(key) = decode_timestamp(encoded) else {
            return false;
        };
        if encode_key(&timestamp_scalar(&self.key_type, Some(key)))
            .ok()
            .as_deref()
            != Some(tag)
        {
            return false;
        }
        self.lower.is_some_and(|lower| key < lower) || self.upper.is_some_and(|upper| key > upper)
    }
}

/// The value of a timestamp key from its encoding after the type prefix;
/// `None` when `encoded` is not a value's encoding.
fn decode_timestamp(encoded: &str) -> Option<i64> {
    let hex = encoded.strip_prefix('v')?;
    if hex.is_empty() || !hex.len().is_multiple_of(2) {
        return None;
    }
    let digits = (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(hex.get(at..at + 2)?, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    std::str::from_utf8(&digits).ok()?.parse().ok()
}

/// `value` as a scalar of `key_type`, a timestamp type.
fn timestamp_scalar(key_type: &DataType, value: Option<i64>) -> ScalarValue {
    match key_type {
        DataType::Timestamp(TimeUnit::Second, zone) => {
            ScalarValue::TimestampSecond(value, zone.clone())
        }
        DataType::Timestamp(TimeUnit::Millisecond, zone) => {
            ScalarValue::TimestampMillisecond(value, zone.clone())
        }
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            ScalarValue::TimestampMicrosecond(value, zone.clone())
        }
        DataType::Timestamp(TimeUnit::Nanosecond, zone) => {
            ScalarValue::TimestampNanosecond(value, zone.clone())
        }
        _ => ScalarValue::Null,
    }
}

/// The value of a non-NULL timestamp scalar.
fn timestamp_value(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::TimestampSecond(Some(value), _)
        | ScalarValue::TimestampMillisecond(Some(value), _)
        | ScalarValue::TimestampMicrosecond(Some(value), _)
        | ScalarValue::TimestampNanosecond(Some(value), _) => Some(*value),
        _ => None,
    }
}

/// The documentation a refused partition field's message links.
const PARTITIONING_DOCS: &str = "https://spiceai.org/docs/features/data-acceleration/partitioning";

/// The fix for a partition field whose type a key cannot hold.
const KEY_TYPE_FIX: &str = "Use an expression of an integer, boolean, string or timestamp type, \
    for example `date_trunc('day', ts)` rather than `CAST(ts AS DATE)`";

/// The message refusing partition `field`: `problem`, then `fix` and the
/// partitioning documentation.
fn refused_field(field: &PartitionKeyField, problem: &str, fix: &str) -> String {
    format!(
        "partition field '{}' ({}) {problem}. {fix}: {PARTITIONING_DOCS}",
        field.name, field.expression
    )
}

fn plan_field(
    field: &PartitionKeyField,
    schema: &Schema,
    table_schema: &DFSchema,
) -> Result<PlannedField, String> {
    let columns = field.expr.column_refs();
    let [column] = columns.into_iter().collect::<Vec<_>>()[..] else {
        return Err(refused_field(
            field,
            "must read exactly one column",
            "Write each `partition_by` expression over one column, for example `bucket(16, tenant)`",
        ));
    };
    if field.expr.is_volatile() {
        return Err(refused_field(
            field,
            "is volatile: a row's key must be the same every time it is computed",
            "Remove functions whose result changes between calls, such as `random()`",
        ));
    }
    let table_field = schema
        .field_with_name(column.name())
        .map_err(|_| {
            refused_field(
                field,
                &format!(
                    "reads column '{}', which the table does not have",
                    column.name()
                ),
                "Name a column of the dataset",
            )
        })?
        .clone();
    let declared_type = field.expr.get_type(table_schema).map_err(|e| {
        refused_field(
            field,
            &format!("has no type: {e}"),
            "Check the expression's functions and their arguments",
        )
    })?;
    let null = ScalarValue::try_from(&declared_type).map_err(|e| {
        refused_field(
            field,
            &format!("has type {declared_type}, which a partition key cannot hold: {e}"),
            KEY_TYPE_FIX,
        )
    })?;
    let null_tag = encode_key(&null).map_err(|e| {
        refused_field(
            field,
            &format!("has type {declared_type}, which a partition key cannot hold: {e}"),
            KEY_TYPE_FIX,
        )
    })?;
    let tag_prefix = null_tag
        .strip_suffix('n')
        .ok_or_else(|| {
            format!(
                "partition field '{}' encodes NULL as '{null_tag}'",
                field.name
            )
        })?
        .to_string();
    let column_schema = Arc::new(Schema::new(vec![Field::new(
        table_field.name(),
        table_field.data_type().clone(),
        true,
    )]));
    let column_df_schema =
        DFSchema::try_from(column_schema.as_ref().clone()).map_err(|e| e.to_string())?;
    let unqualified = field
        .expr
        .clone()
        .transform(|expr| {
            Ok(match expr {
                Expr::Column(column) => datafusion::common::tree_node::Transformed::yes(
                    Expr::Column(datafusion::common::Column::new_unqualified(column.name)),
                ),
                other => datafusion::common::tree_node::Transformed::no(other),
            })
        })
        .map_err(|e| e.to_string())?
        .data;
    let over_column = datafusion::physical_expr::create_physical_expr(
        &unqualified,
        &column_df_schema,
        &datafusion::execution::context::ExecutionProps::new(),
        &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default(),
    )
    .map_err(|e| {
        refused_field(
            field,
            &format!("cannot be planned: {e}"),
            "Check the expression's functions and their arguments",
        )
    })?;
    Ok(PlannedField {
        narrows: computes_keys_alike(&field.expr),
        monotonic: truncates_monotonically(&field.expr, table_field.data_type(), &declared_type),
        field: field.clone(),
        column: table_field.name().clone(),
        declared_type,
        tag_prefix,
        over_column,
        column_schema,
    })
}

use datafusion::common::tree_node::TreeNode as _;

impl PlannedField {
    /// The encoded keys `conjunct` allows for this field, or `None` when it does
    /// not narrow this field.
    fn allowed_keys(&self, conjunct: &Expr) -> Option<HashSet<String>> {
        if !self.narrows {
            return None;
        }
        if let Some(literals) = equality_literals(conjunct, &|expr| self.is_column(expr)) {
            return self.keys_of_column_values(&literals);
        }
        if let Some(literals) = equality_literals(conjunct, &|expr| *expr == self.field.expr) {
            return literals
                .iter()
                .map(|literal| {
                    let value = exact_cast(literal, &self.declared_type)?;
                    encode_key(&value).ok()
                })
                .collect();
        }
        None
    }

    /// The keys `conjunct`, a range of this field's column, allows, or `None`
    /// when it does not bound this field's key.
    fn key_range(&self, conjunct: &Expr) -> Option<KeyRange> {
        if !self.narrows || !self.monotonic {
            return None;
        }
        let (low, high) = range_literals(conjunct, &|expr| self.is_column(expr))?;
        let key = |literal: ScalarValue| {
            let mut keys = self.key_values_of_column_values(&[literal])?;
            timestamp_value(&keys.pop()?)
        };
        Some(KeyRange {
            lower: match low {
                Some(low) => Some(key(low)?),
                None => None,
            },
            upper: match high {
                Some(high) => Some(key(high)?),
                None => None,
            },
            key_type: self.declared_type.clone(),
        })
    }

    fn is_column(&self, expr: &Expr) -> bool {
        matches!(expr, Expr::Column(column) if column.name == self.column)
    }

    /// Whether this field's key can be computed for every row of `batch`. The
    /// file writer plans the expression with the execution properties
    /// [`plan_field`] planned it with, so over a column of the table's type
    /// both compute the same thing.
    fn computes_for(&self, batch: &RecordBatch) -> bool {
        if batch.num_rows() == 0 {
            return true;
        }
        let Some(column) = batch.column_by_name(&self.column) else {
            return false;
        };
        if column.data_type() != self.column_schema.field(0).data_type() {
            return false;
        }
        RecordBatch::try_new(Arc::clone(&self.column_schema), vec![Arc::clone(column)])
            .is_ok_and(|rows| self.over_column.evaluate(&rows).is_ok())
    }

    /// Computes this field's key for every row of `batch`, with its column
    /// converted to the table's type when the batch holds it at another.
    fn try_compute_for(&self, batch: &RecordBatch) -> std::result::Result<(), KeyFailure> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let rows =
            arrow_tools::record_batch::try_cast_to(batch.clone(), Arc::clone(&self.column_schema))
                .map_err(|error| KeyFailure::Convert {
                    column: self.column.clone(),
                    cause: error.to_string(),
                })?;
        self.over_column
            .evaluate(&rows)
            .map(drop)
            .map_err(|source| KeyFailure::Compute {
                expression: self.field.expression.clone(),
                source,
            })
    }

    /// The keys rows whose column holds one of `literals` have.
    fn keys_of_column_values(&self, literals: &[ScalarValue]) -> Option<HashSet<String>> {
        if !equality_is_identity(self.column_schema.field(0).data_type()) {
            return None;
        }
        self.key_values_of_column_values(literals)?
            .iter()
            .map(|key| encode_key(key).ok())
            .collect()
    }

    /// The keys, at the declared type, of rows whose column holds each of
    /// `literals`, in order; `None` when a literal does not cast exactly to the
    /// column's type or a key to the declared type.
    fn key_values_of_column_values(&self, literals: &[ScalarValue]) -> Option<Vec<ScalarValue>> {
        let column_type = self.column_schema.field(0).data_type();
        let values = literals
            .iter()
            .map(|literal| exact_cast(literal, column_type))
            .collect::<Option<Vec<_>>>()?;
        let array = ScalarValue::iter_to_array(values).ok()?;
        let rows = array.len();
        let batch = RecordBatch::try_new(Arc::clone(&self.column_schema), vec![array]).ok()?;
        let keys = self
            .over_column
            .evaluate(&batch)
            .ok()?
            .into_array(rows)
            .ok()?;
        (0..rows)
            .map(|row| {
                let key = ScalarValue::try_from_array(&keys, row).ok()?;
                exact_cast(&key, &self.declared_type)
            })
            .collect()
    }
}

/// Whether `expr` is `date_trunc(unit, column)` over a timestamp `column_type`
/// with no time zone or UTC, giving `declared_type`, a timestamp: such a key
/// never decreases as the column's value grows.
fn truncates_monotonically(expr: &Expr, column_type: &DataType, declared_type: &DataType) -> bool {
    let Expr::ScalarFunction(function) = expr else {
        return false;
    };
    function.func.name() == "date_trunc"
        && matches!(
            function.args.as_slice(),
            [
                Expr::Literal(
                    ScalarValue::Utf8(Some(_))
                        | ScalarValue::LargeUtf8(Some(_))
                        | ScalarValue::Utf8View(Some(_)),
                    _
                ),
                Expr::Column(_)
            ]
        )
        && is_utc_timestamp(column_type)
        && is_utc_timestamp(declared_type)
}

/// A timestamp without a time zone, or in UTC.
fn is_utc_timestamp(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Timestamp(_, zone)
            if zone.as_deref().is_none_or(|zone| matches!(zone, "UTC" | "+00:00" | "Z"))
    )
}

/// The inclusive bounds `expr` gives its subject, when `expr` is `subject` compared
/// with a literal by `<`, `<=`, `>` or `>=` (either way round), or `subject BETWEEN
/// low AND high`. A strict bound is returned as the value itself: a key range
/// that includes it still holds every key in the strict range.
fn range_literals(
    expr: &Expr,
    is_subject: &dyn Fn(&Expr) -> bool,
) -> Option<(Option<ScalarValue>, Option<ScalarValue>)> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let (op, literal) = match (left.as_ref(), right.as_ref()) {
                (subject, Expr::Literal(literal, _)) if is_subject(subject) => (*op, literal),
                (Expr::Literal(literal, _), subject) if is_subject(subject) => {
                    (op.swap()?, literal)
                }
                _ => return None,
            };
            match op {
                Operator::Gt | Operator::GtEq => Some((Some(literal.clone()), None)),
                Operator::Lt | Operator::LtEq => Some((None, Some(literal.clone()))),
                _ => None,
            }
        }
        Expr::Between(datafusion::logical_expr::Between {
            expr,
            negated: false,
            low,
            high,
        }) if is_subject(expr) => match (low.as_ref(), high.as_ref()) {
            (Expr::Literal(low, _), Expr::Literal(high, _)) => {
                Some((Some(low.clone()), Some(high.clone())))
            }
            _ => None,
        },
        _ => None,
    }
}

/// Functions whose result depends on their arguments alone: never on the time,
/// the session's settings (its time zone), or the process.
const FUNCTIONS_COMPUTED_ALIKE: &[&str] = &[
    "abs",
    "bucket",
    "date_bin",
    "date_part",
    "date_trunc",
    "left",
    "lower",
    "right",
    "substr",
    "upper",
];

/// Whether `expr` computes the same value from the same row wherever and
/// whenever it runs: its only functions are [`FUNCTIONS_COMPUTED_ALIKE`]. The
/// writer computes a row's key with the default session settings when it
/// writes; a scan computes a filter literal's key, or a query evaluates the key
/// expression itself, later and in its own session. An expression that reads
/// the clock (`now()`) or the session's time zone (`to_unixtime` of a zoneless
/// string) can give the same row another key there, so the key the filter
/// implies would skip a file holding a row it selects.
fn computes_keys_alike(expr: &Expr) -> bool {
    // The predicate never fails; were the walk to, the key would count as unlike.
    !expr
        .exists(|node| {
            Ok(match node {
                Expr::ScalarFunction(function) => {
                    function.func.signature().volatility
                        != datafusion::logical_expr::Volatility::Immutable
                        || !FUNCTIONS_COMPUTED_ALIKE.contains(&function.func.name())
                }
                Expr::ScalarVariable(..) => true,
                _ => false,
            })
        })
        .unwrap_or(true)
}

/// Whether two values of `data_type` that SQL equality calls equal are the same
/// value, so the key computed from a filter's literal is the key of every row
/// the filter selects. Floating point is not: `-0.0 = 0.0` is true, while an
/// expression over the value, such as its text, tells them apart. A type not
/// listed here proves nothing.
fn equality_is_identity(data_type: &DataType) -> bool {
    match data_type {
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => true,
        DataType::Dictionary(_, values) => equality_is_identity(values),
        _ => false,
    }
}

/// `literal` as a value of `data_type`, when it converts there and back
/// unchanged. A NULL literal never converts: an equality with NULL is never
/// true, and saying nothing about it is always safe.
fn exact_cast(literal: &ScalarValue, data_type: &DataType) -> Option<ScalarValue> {
    if literal.is_null() {
        return None;
    }
    if literal.data_type() == *data_type {
        return Some(literal.clone());
    }
    let cast = literal.cast_to(data_type).ok()?;
    if cast.is_null() {
        return None;
    }
    let back = cast.cast_to(&literal.data_type()).ok()?;
    (back == *literal).then_some(cast)
}

/// The literals `expr` requires its subject to equal, when `expr` is
/// `subject = literal` (either way round), `subject IN (literals…)`, or an `OR`
/// of those on the same subject.
fn equality_literals(expr: &Expr, is_subject: &dyn Fn(&Expr) -> bool) -> Option<Vec<ScalarValue>> {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => match (left.as_ref(), right.as_ref()) {
            (subject, Expr::Literal(literal, _)) | (Expr::Literal(literal, _), subject)
                if is_subject(subject) =>
            {
                Some(vec![literal.clone()])
            }
            _ => None,
        },
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) => {
            let mut literals = equality_literals(left, is_subject)?;
            literals.extend(equality_literals(right, is_subject)?);
            Some(literals)
        }
        Expr::InList(InList {
            expr,
            list,
            negated: false,
        }) if is_subject(expr) => list
            .iter()
            .map(|item| match item {
                Expr::Literal(literal, _) => Some(literal.clone()),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{col, in_list, lit};

    /// A table of `tenant` (strings) and `ts` (seconds), keyed by tenant and hour.
    fn tenant_hour() -> (Schema, PartitionKey) {
        let schema = Schema::new(vec![
            Field::new("tenant", DataType::Utf8, true),
            Field::new("ts", DataType::Int64, false),
            Field::new("score", DataType::Int32, true),
        ]);
        let key = PartitionKey::try_new(
            &[
                PartitionKeyField {
                    name: "tenant".to_string(),
                    expression: "tenant".to_string(),
                    expr: col("tenant"),
                },
                PartitionKeyField {
                    name: "hour".to_string(),
                    expression: "ts / 3600".to_string(),
                    expr: col("ts") / lit(3600_i64),
                },
            ],
            &schema,
        )
        .expect("the key plans");
        (schema, key)
    }

    fn tags(tenant: Option<&str>, hour: Option<i64>) -> Vec<String> {
        vec![
            encode_key(&ScalarValue::Utf8(tenant.map(str::to_string))).expect("tenant tag"),
            encode_key(&ScalarValue::Int64(hour)).expect("hour tag"),
        ]
    }

    /// Whether a scan with `filter` skips the file tagged `tags`; `None` when the
    /// filter narrows no field.
    fn skips(key: &PartitionKey, filter: Expr, tags: &[String]) -> Option<bool> {
        key.tag_filter(&[filter])
            .map(|tag_filter| tag_filter.excludes(tags))
    }

    #[test]
    fn a_filter_skips_exactly_the_files_whose_key_no_row_matching_it_has() {
        let (_, key) = tenant_hour();
        let a5 = tags(Some("a"), Some(5));
        let b5 = tags(Some("b"), Some(5));
        let a6 = tags(Some("a"), Some(6));
        let null5 = tags(None, Some(5));
        for (filter, expected, why) in [
            (
                col("tenant").eq(lit("a")),
                [false, true, false, true],
                "an equality on a key column",
            ),
            (
                lit("a").eq(col("tenant")),
                [false, true, false, true],
                "the literal on the left",
            ),
            (
                in_list(col("tenant"), vec![lit("a"), lit("b")], false),
                [false, false, false, true],
                "an IN list",
            ),
            (
                col("tenant").eq(lit("b")).or(col("tenant").eq(lit("c"))),
                [true, false, true, true],
                "an OR of equalities on one column",
            ),
            (
                (col("ts") / lit(3600_i64)).eq(lit(5_i64)),
                [false, false, true, false],
                "an equality on the key expression",
            ),
            (
                col("ts").eq(lit(5 * 3600_i64 + 59)),
                [false, false, true, false],
                "an equality on the column the key expression reads",
            ),
            (
                col("tenant")
                    .eq(lit("a"))
                    .and(col("ts").eq(lit(6 * 3600_i64))),
                [true, true, false, true],
                "a conjunction narrows each field",
            ),
            (
                col("tenant").eq(lit("a")).and(col("tenant").eq(lit("b"))),
                [true, true, true, true],
                "contradicting equalities allow no key",
            ),
        ] {
            let seen = [&a5, &b5, &a6, &null5].map(|tags| skips(&key, filter.clone(), tags));
            assert_eq!(seen, expected.map(Some), "{why}: {filter}");
        }
    }

    #[test]
    fn a_filter_that_proves_nothing_about_a_key_skips_no_file() {
        let (_, key) = tenant_hour();
        for (filter, why) in [
            (col("tenant").is_null(), "IS NULL is not an equality"),
            (
                col("tenant").eq(lit(ScalarValue::Utf8(None))),
                "an equality with NULL",
            ),
            (col("ts").gt(lit(5_i64)), "a range"),
            (
                in_list(col("tenant"), vec![lit("a")], true),
                "a negated IN list",
            ),
            (
                col("tenant").eq(lit("a")).or(col("ts").eq(lit(0_i64))),
                "an OR across two fields",
            ),
            (
                col("ts").eq(lit(18_000.5_f64)),
                "a literal the column's type cannot hold exactly",
            ),
            (
                col("score").eq(lit(1_i32)),
                "a column the key does not read",
            ),
            (
                (col("ts") / lit(60_i64)).eq(lit(5_i64)),
                "another expression over a key column",
            ),
        ] {
            assert_eq!(
                key.tag_filter(std::slice::from_ref(&filter)).map(|_| ()),
                None,
                "{why}: {filter}"
            );
        }
    }

    /// SQL equality on floating point is not identity (`-0.0 = 0.0`), so a filter
    /// on a float column proves nothing about a key computed from it; a filter on
    /// the key itself still does.
    #[test]
    fn a_filter_on_a_float_column_proves_nothing_about_its_key() {
        let schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
        let key = PartitionKey::try_new(
            &[PartitionKeyField {
                name: "f_text".to_string(),
                expression: "CAST(f AS VARCHAR)".to_string(),
                expr: datafusion::prelude::cast(col("f"), DataType::Utf8),
            }],
            &schema,
        )
        .expect("the key plans");
        let negative_zero =
            vec![encode_key(&ScalarValue::Utf8(Some("-0".to_string()))).expect("tag")];
        for filter in [
            col("f").eq(lit(0.0_f64)),
            col("f").eq(lit(-0.0_f64)),
            in_list(col("f"), vec![lit(0.0_f64), lit(1.5_f64)], false),
        ] {
            assert_eq!(
                key.tag_filter(std::slice::from_ref(&filter)).map(|_| ()),
                None,
                "{filter}"
            );
        }
        let on_key = datafusion::prelude::cast(col("f"), DataType::Utf8).eq(lit("0"));
        assert_eq!(
            skips(&key, on_key, &negative_zero),
            Some(true),
            "a filter on the key's text"
        );
    }

    /// A key whose expression reads the clock or the session's settings can give
    /// a row another key in a query than the writer recorded, so no filter on it
    /// narrows; a key of functions computed alike everywhere does.
    #[test]
    fn only_a_key_computed_alike_everywhere_narrows() {
        let schema = Schema::new(vec![
            Field::new("at", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
            Field::new(
                "ts",
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                false,
            ),
        ]);
        let narrows = |expression: &str, expr: Expr, filters: &[Expr]| {
            let key = PartitionKey::try_new(
                &[PartitionKeyField {
                    name: "k".to_string(),
                    expression: expression.to_string(),
                    expr,
                }],
                &schema,
            )
            .expect("the key plans");
            filters
                .iter()
                .map(|filter| key.tag_filter(std::slice::from_ref(filter)).is_some())
                .collect::<Vec<_>>()
        };
        let session_time_zone = datafusion::functions::expr_fn::to_unixtime(vec![col("at")]);
        assert_eq!(
            narrows(
                "to_unixtime(at)",
                session_time_zone.clone(),
                &[
                    col("at").eq(lit("2026-11-01T03:15:00")),
                    session_time_zone.eq(lit(5_i64))
                ]
            ),
            [false, false],
            "to_unixtime parses a zoneless string in the session's time zone"
        );
        let clock = col("id")
            + datafusion::prelude::cast(
                datafusion::functions::expr_fn::date_part(
                    lit("year"),
                    datafusion::functions::expr_fn::now(),
                ),
                DataType::Int64,
            );
        assert_eq!(
            narrows(
                "id + CAST(date_part('year', now()) AS BIGINT)",
                clock.clone(),
                &[col("id").eq(lit(5_i64)), clock.eq(lit(2031_i64))]
            ),
            [false, false],
            "now() reads the clock"
        );
        let hour = datafusion::functions::expr_fn::date_trunc(lit("hour"), col("ts"));
        assert_eq!(
            narrows(
                "date_trunc('hour', ts)",
                hour.clone(),
                &[
                    col("ts").eq(lit(ScalarValue::TimestampMicrosecond(
                        Some(3_600_000_001),
                        None
                    ))),
                    hour.eq(lit(ScalarValue::TimestampMicrosecond(
                        Some(3_600_000_000),
                        None
                    )))
                ]
            ),
            [true, true],
            "date_trunc depends on its arguments alone"
        );
    }

    /// A file at `name` whose manifest entry records `tags`, if any.
    fn tagged_file(name: &str, tags: Option<&[&str]>) -> PartitionedFile {
        let mut file = PartitionedFile::new(name.to_string(), 1);
        if let Some(tags) = tags {
            file.extensions.insert(FilePartitionTags(
                tags.iter().map(ToString::to_string).collect(),
            ));
        }
        file
    }

    /// The positions of the files `filter` lets a scan visit.
    fn visited(index: &TaggedListing, filter: &TagFilter) -> Vec<usize> {
        index.candidates(filter).0
    }

    /// An index extended by files it does not name copies only the groups they
    /// join, and visits what an index built from scratch visits.
    #[test]
    fn an_extended_index_shares_the_groups_no_new_file_joins() {
        let key = tenant_hour_trunc(Some("UTC"));
        let [h3, h4, h5] = [3, 4, 5].map(|hour| hour_tags(Some(hour)));
        let file = |name: &str, tags: &[String]| {
            tagged_file(
                name,
                Some(&tags.iter().map(String::as_str).collect::<Vec<_>>()),
            )
        };
        let first = im::vector![file("a", &h3), file("b", &h4), file("c", &h3)];
        let index = TaggedListing::new(&first);
        let mut grown = first.clone();
        grown.extend([file("d", &h4), file("e", &h5), tagged_file("f", None)]);
        let extended = index
            .extended(&grown, first.len())
            .expect("no file is named twice");

        let h3_key: Arc<[String]> = h3.into();
        assert!(
            Arc::ptr_eq(&index.groups[&h3_key], &extended.groups[&h3_key]),
            "hour 3 gained no file"
        );
        let filter = key
            .tag_filter(&[col("ts").gt_eq(at(4, 0))])
            .expect("a range");
        assert_eq!(visited(&extended, &filter), [1, 3, 4, 5]);
        assert_eq!(
            visited(&extended, &filter),
            visited(&TaggedListing::new(&grown), &filter),
            "an index built from scratch"
        );
        assert_eq!(
            visited(&index, &filter),
            [1],
            "the extended index is unchanged"
        );
    }

    /// A listing that would name a file twice is not indexed by extension.
    #[test]
    fn an_index_is_not_extended_by_a_file_it_names() {
        let tags = hour_tags(Some(3));
        let tags: Vec<&str> = tags.iter().map(String::as_str).collect();
        let first = im::vector![tagged_file("a", Some(&tags)), tagged_file("b", None)];
        let index = TaggedListing::new(&first);
        for (added, why) in [
            (
                vec![tagged_file("a", Some(&tags))],
                "a tagged file the listing names",
            ),
            (
                vec![tagged_file("b", None)],
                "an untagged file the listing names",
            ),
            (
                vec![tagged_file("c", Some(&tags)), tagged_file("c", Some(&tags))],
                "a file added twice",
            ),
        ] {
            let mut grown = first.clone();
            grown.extend(added);
            assert!(index.extended(&grown, first.len()).is_none(), "{why}");
        }
        let twice = im::vector![tagged_file("c", Some(&tags)), tagged_file("c", Some(&tags))];
        assert!(
            TaggedListing::default().extended(&twice, 0).is_none(),
            "a file added twice to an empty listing"
        );
    }

    /// A table of `tenant` and `ts` (microseconds in `zone`), keyed by tenant
    /// and `date_trunc('hour', ts)`.
    fn tenant_hour_trunc(zone: Option<&str>) -> PartitionKey {
        let schema = Schema::new(vec![
            Field::new("tenant", DataType::Utf8, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, zone.map(Arc::from)),
                true,
            ),
        ]);
        PartitionKey::try_new(
            &[
                PartitionKeyField {
                    name: "tenant".to_string(),
                    expression: "tenant".to_string(),
                    expr: col("tenant"),
                },
                PartitionKeyField {
                    name: "hour".to_string(),
                    expression: "date_trunc('hour', ts)".to_string(),
                    expr: datafusion::functions::expr_fn::date_trunc(lit("hour"), col("ts")),
                },
            ],
            &schema,
        )
        .expect("the key plans")
    }

    const HOUR_MICROS: i64 = 3_600_000_000;

    /// `hours` hours and `micros` microseconds after the epoch, in UTC.
    fn at(hours: i64, micros: i64) -> Expr {
        lit(ScalarValue::TimestampMicrosecond(
            Some(hours * HOUR_MICROS + micros),
            Some("UTC".into()),
        ))
    }

    /// The tags of a file of tenant `a` whose rows are in hour `hour` (`None`:
    /// rows whose time is NULL).
    fn hour_tags(hour: Option<i64>) -> Vec<String> {
        vec![
            encode_key(&ScalarValue::Utf8(Some("a".to_string()))).expect("tenant tag"),
            encode_key(&ScalarValue::TimestampMicrosecond(
                hour.map(|hour| hour * HOUR_MICROS),
                Some("UTC".into()),
            ))
            .expect("hour tag"),
        ]
    }

    /// Hours 3 to 7 and NULL. A range of the time column skips the files of the
    /// hours no time in it truncates to, and the files of NULL times, which no
    /// range selects; the expected hours follow from truncation alone.
    #[test]
    fn a_range_of_the_time_column_skips_the_hours_outside_it() {
        let key = tenant_hour_trunc(Some("UTC"));
        let files = [3, 4, 5, 6, 7].map(|hour| hour_tags(Some(hour)));
        let null_file = hour_tags(None);
        let ts = || col("ts");
        for (filter, read, why) in [
            (
                ts().gt_eq(at(5, 0)),
                [5, 6, 7].as_slice(),
                "a lower bound on an hour's start",
            ),
            (
                ts().gt_eq(at(5, 1)),
                &[5, 6, 7],
                "a lower bound inside an hour reads that hour",
            ),
            (ts().gt(at(5, 0)), &[5, 6, 7], "a strict lower bound"),
            (
                ts().gt(at(4, HOUR_MICROS - 1)),
                &[4, 5, 6, 7],
                "a strict bound on an hour's last instant",
            ),
            (
                ts().lt(at(5, 0)),
                &[3, 4, 5],
                "a strict upper bound on an hour's start reads that hour",
            ),
            (
                ts().lt_eq(at(4, HOUR_MICROS - 1)),
                &[3, 4],
                "an upper bound on an hour's last instant",
            ),
            (
                ts().lt_eq(at(5, 0)),
                &[3, 4, 5],
                "an upper bound on an hour's start",
            ),
            (
                ts().gt_eq(at(4, 30)).and(ts().lt(at(6, 0))),
                &[4, 5, 6],
                "two conjuncts bound both sides",
            ),
            (
                ts().between(at(4, 30), at(5, 30)),
                &[4, 5],
                "BETWEEN bounds both sides",
            ),
            (at(6, 0).lt_eq(ts()), &[6, 7], "the literal on the left"),
            (
                at(6, 0).gt(ts()),
                &[3, 4, 5, 6],
                "the literal on the left, upper",
            ),
            (
                ts().gt_eq(at(6, 0)).and(ts().lt(at(5, 0))),
                &[],
                "contradicting bounds read no hour",
            ),
            (ts().gt_eq(at(9, 0)), &[], "a bound past every hour"),
            (
                ts().gt_eq(at(4, 0)).and(ts().gt_eq(at(6, 0))),
                &[6, 7],
                "the tighter of two lower bounds",
            ),
        ] {
            let seen: Vec<i64> = [3, 4, 5, 6, 7]
                .into_iter()
                .zip(&files)
                .filter(|(_, tags)| skips(&key, filter.clone(), tags) == Some(false))
                .map(|(hour, _)| hour)
                .collect();
            assert_eq!(seen, read, "{why}: {filter}");
            assert_eq!(
                skips(&key, filter.clone(), &null_file),
                Some(true),
                "no range selects a NULL time: {filter}"
            );
        }
    }

    #[test]
    fn a_range_narrows_with_an_equality_on_another_field() {
        let key = tenant_hour_trunc(None);
        let filter = col("tenant").eq(lit("b")).and(col("ts").gt_eq(lit(
            ScalarValue::TimestampMicrosecond(Some(5 * HOUR_MICROS), None),
        )));
        let tags = |tenant: &str, hour: i64| {
            vec![
                encode_key(&ScalarValue::Utf8(Some(tenant.to_string()))).expect("tenant tag"),
                encode_key(&ScalarValue::TimestampMicrosecond(
                    Some(hour * HOUR_MICROS),
                    None,
                ))
                .expect("hour tag"),
            ]
        };
        assert_eq!(
            [tags("a", 6), tags("b", 4), tags("b", 6)].map(|tags| skips(
                &key,
                filter.clone(),
                &tags
            )),
            [Some(true), Some(true), Some(false)],
            "both fields narrow, on a timestamp without a time zone"
        );
    }

    /// A range narrows only a `date_trunc` key over a time that truncates
    /// monotonically, by a literal that is exactly a value of the column.
    #[test]
    fn a_range_that_proves_nothing_about_a_key_skips_no_file() {
        let key = tenant_hour_trunc(Some("UTC"));
        for (filter, why) in [
            (ts_not_between(), "NOT BETWEEN"),
            (
                col("ts").gt_eq(at(5, 0)).or(col("ts").lt(at(4, 0))),
                "an OR of ranges",
            ),
            (col("ts").not_eq(at(5, 0)), "an inequality"),
            (
                col("ts").gt_eq(lit(ScalarValue::TimestampNanosecond(
                    Some(5 * HOUR_MICROS * 1_000 + 1),
                    Some("UTC".into()),
                ))),
                "a literal the column's unit cannot hold exactly",
            ),
            (
                col("ts").gt_eq(lit(ScalarValue::TimestampMicrosecond(
                    None,
                    Some("UTC".into()),
                ))),
                "a NULL bound",
            ),
            (
                datafusion::functions::expr_fn::date_trunc(lit("hour"), col("ts")).gt_eq(at(5, 0)),
                "a range of the key expression",
            ),
            (
                datafusion::prelude::cast(col("ts"), DataType::Int64).gt_eq(lit(5_i64)),
                "a range of a cast of the column",
            ),
        ] {
            assert_eq!(
                key.tag_filter(std::slice::from_ref(&filter)).map(|_| ()),
                None,
                "{why}: {filter}"
            );
        }

        // In a zone whose clocks go back, a later instant can truncate to an
        // earlier local hour, so a range bounds no key there.
        let new_york = tenant_hour_trunc(Some("America/New_York"));
        let range = col("ts").gt_eq(lit(ScalarValue::TimestampMicrosecond(
            Some(5 * HOUR_MICROS),
            Some("America/New_York".into()),
        )));
        assert_eq!(
            new_york
                .tag_filter(std::slice::from_ref(&range))
                .map(|_| ()),
            None,
            "a time zone other than UTC"
        );

        // A key that is not a truncation is not monotonic in its column.
        let schema = Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        )]);
        let hour_of_day = PartitionKey::try_new(
            &[PartitionKeyField {
                name: "h".to_string(),
                expression: "CAST(date_part('hour', ts) AS BIGINT)".to_string(),
                expr: datafusion::prelude::cast(
                    datafusion::functions::expr_fn::date_part(lit("hour"), col("ts")),
                    DataType::Int64,
                ),
            }],
            &schema,
        )
        .expect("the key plans");
        let range = col("ts").gt_eq(lit(ScalarValue::TimestampMicrosecond(
            Some(5 * HOUR_MICROS),
            None,
        )));
        assert_eq!(
            hour_of_day
                .tag_filter(std::slice::from_ref(&range))
                .map(|_| ()),
            None,
            "date_part wraps around each day"
        );
    }

    fn ts_not_between() -> Expr {
        Expr::Between(datafusion::logical_expr::Between::new(
            Box::new(col("ts")),
            true,
            Box::new(at(4, 0)),
            Box::new(at(5, 0)),
        ))
    }

    /// A tag the range cannot read as a key of the field's type proves nothing:
    /// a file written before the column was widened, or a tag of another shape.
    #[test]
    fn a_range_reads_a_tag_it_cannot_decode() {
        let key = tenant_hour_trunc(Some("UTC"));
        let filter = col("ts").gt_eq(at(5, 0));
        let tenant = encode_key(&ScalarValue::Utf8(Some("a".to_string()))).expect("tenant tag");
        for (hour_tag, why) in [
            (
                encode_key(&ScalarValue::TimestampMillisecond(Some(0), None)).expect("tag"),
                "a key of another time unit",
            ),
            (
                encode_key(&ScalarValue::Int64(Some(0))).expect("tag"),
                "a key of another type",
            ),
            (
                "v1.ts_us.vZZ".to_string(),
                "a payload that is not hexadecimal",
            ),
            ("v1.ts_us.v3".to_string(), "a payload of odd length"),
            (
                "v1.ts_us.v2B31".to_string(),
                "a sign the writer never writes",
            ),
            ("v1.ts_us.v".to_string(), "an empty payload"),
            (
                "v1.ts_us.v3030".to_string(),
                "a number not encoded as the writer encodes it",
            ),
        ] {
            assert_eq!(
                skips(&key, filter.clone(), &[tenant.clone(), hour_tag.clone()]),
                Some(false),
                "{why}: {hour_tag}"
            );
        }
    }

    #[test]
    fn a_tag_of_another_type_or_shape_is_read() {
        let (_, key) = tenant_hour();
        let filter = col("ts").eq(lit(5 * 3600_i64));
        let other_type = vec![
            encode_key(&ScalarValue::Utf8(Some("a".to_string()))).expect("tenant tag"),
            encode_key(&ScalarValue::Int32(Some(9))).expect("hour tag of another type"),
        ];
        assert_eq!(
            skips(&key, filter.clone(), &other_type),
            Some(false),
            "another type"
        );
        assert_eq!(
            skips(&key, filter.clone(), &tags(Some("a"), Some(9))),
            Some(true),
            "the declared type, another key"
        );
        assert_eq!(
            skips(&key, filter, &tags(Some("a"), Some(9))[..1]),
            Some(false),
            "a tag set of another shape"
        );
    }

    #[test]
    fn a_key_is_encoded_at_its_declared_type() {
        let (_, key) = tenant_hour();
        assert_eq!(
            key.encode(&[
                ScalarValue::Utf8View(Some("a".to_string())),
                ScalarValue::Int32(Some(5)),
            ]),
            Some(tags(Some("a"), Some(5))),
            "a key computed over a view type or a narrower integer encodes as the declared type"
        );
        assert_eq!(
            key.encode(&[ScalarValue::Utf8(None), ScalarValue::Int64(Some(5))]),
            Some(tags(None, Some(5))),
            "a NULL key value is a key of its own"
        );
        assert_eq!(
            key.encode(&[ScalarValue::Utf8(Some("a".to_string()))]),
            None,
            "a key of another arity records no tag"
        );
    }

    #[test]
    fn a_key_field_reads_one_column_deterministically_at_an_encodable_type() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("d", DataType::Date32, false),
        ]);
        let field = |expression: &str, expr: Expr| PartitionKeyField {
            name: "k".to_string(),
            expression: expression.to_string(),
            expr,
        };
        for (field, refused_for) in [
            (
                field("a + b", col("a") + col("b")),
                "must read exactly one column",
            ),
            (field("1", lit(1_i64)), "must read exactly one column"),
            (field("c", col("c")), "which the table does not have"),
            (field("d", col("d")), "which a partition key cannot hold"),
            (
                field(
                    "a + random()",
                    col("a") + datafusion::functions::math::expr_fn::random(),
                ),
                "is volatile",
            ),
        ] {
            let error = PartitionKey::try_new(std::slice::from_ref(&field), &schema)
                .expect_err("the field is refused");
            assert!(error.contains(refused_for), "{}: {error}", field.expression);
            assert!(
                error.starts_with(&format!("partition field 'k' ({}) ", field.expression))
                    && error.ends_with(&format!(": {PARTITIONING_DOCS}")),
                "names the field and links the fix: {error}"
            );
        }
        assert!(
            PartitionKey::try_new(&[], &schema).is_err(),
            "a key has a field"
        );
    }

    #[test]
    fn a_stored_key_matches_however_its_expression_is_laid_out() {
        let (schema, key) = tenant_hour();
        let stored = |hour: &str| {
            vec![
                PartitionSpecField {
                    name: "renamed".to_string(),
                    expression: "tenant".to_string(),
                    column: "tenant".to_string(),
                },
                PartitionSpecField {
                    name: "hour".to_string(),
                    expression: hour.to_string(),
                    column: "ts".to_string(),
                },
            ]
        };
        assert!(
            key.matches_spec(&stored(" ts  /  3600 ")),
            "layout and names differ"
        );
        assert!(!key.matches_spec(&stored("ts / 60")), "another expression");
        assert!(
            key.matches_spec(&stored("ts/3600")),
            "operator spacing is layout"
        );
        assert!(
            key.matches_spec(&stored("ts /* hour */ / 3600")),
            "a comment is layout"
        );
        assert!(
            !key.matches_spec(&stored("ts -- / 3600")),
            "a line comment that swallows the divisor"
        );
        assert!(
            !key.matches_spec(&stored(" ts  /  3600 ")[..1]),
            "fewer fields"
        );
        assert!(matches!(
            resolve_stored_partition_key("t", &schema, None, &[]),
            Ok(None)
        ));
        let configured = [PartitionKeyField {
            name: "tenant".to_string(),
            expression: "tenant".to_string(),
            expr: col("tenant"),
        }];
        match resolve_stored_partition_key("t", &schema, None, &configured) {
            Err(super::super::Error::PartitionKeyChanged {
                stored, configured, ..
            }) => assert_eq!(
                (stored, configured),
                (Vec::<String>::new(), vec![r#""tenant""#.to_string()])
            ),
            other => panic!("an unpartitioned table refuses a key: {other:?}"),
        }
        match resolve_stored_partition_key("t", &schema, Some(&stored("ts / 3600")), &[]) {
            Err(super::super::Error::PartitionKeyChanged {
                stored, configured, ..
            }) => assert_eq!(
                (stored, configured),
                (
                    vec![
                        r#"{"renamed": "tenant"}"#.to_string(),
                        r#"{"hour": "ts / 3600"}"#.to_string()
                    ],
                    Vec::<String>::new()
                )
            ),
            other => panic!("a partitioned table refuses no key: {other:?}"),
        }
    }

    /// The rows an inline write may keep: those every key expression computes
    /// over. A field that is its column computes nothing.
    #[test]
    fn a_key_computes_for_the_rows_its_expressions_accept() {
        use arrow::array::{Int32Array, Int64Array, StringArray};

        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, true),
            Field::new("divisor", DataType::Int64, false),
        ]));
        let tenant = PartitionKeyField {
            name: "tenant".to_string(),
            expression: "tenant".to_string(),
            expr: col("tenant"),
        };
        let share = PartitionKeyField {
            name: "share".to_string(),
            expression: "1000 / divisor".to_string(),
            expr: lit(1000_i64) / col("divisor"),
        };
        let by_column =
            PartitionKey::try_new(std::slice::from_ref(&tenant), &schema).expect("plans");
        let computed = PartitionKey::try_new(&[tenant, share], &schema).expect("plans");
        let rows = |divisors: Vec<i64>| {
            let tenants: Vec<Option<&str>> = divisors.iter().map(|_| Some("a")).collect();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringArray::from(tenants)),
                    Arc::new(Int64Array::from(divisors)),
                ],
            )
            .expect("batch")
        };
        let narrow_divisor = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("tenant", DataType::Utf8, true),
                Field::new("divisor", DataType::Int32, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec![Some("a")])),
                Arc::new(Int32Array::from(vec![4])),
            ],
        )
        .expect("batch");
        let without_divisor = rows(vec![4])
            .project(&[0])
            .expect("the tenant column alone");

        assert_eq!(
            (by_column.computes_any(), computed.computes_any()),
            (false, true)
        );
        for (batches, expected, why) in [
            (vec![], true, "no rows"),
            (vec![rows(vec![])], true, "an empty batch"),
            (vec![rows(vec![1, 2, 5])], true, "every divisor divides"),
            (vec![rows(vec![1, 0, 5])], false, "one row divides by zero"),
            (
                vec![rows(vec![1, 2]), rows(vec![0])],
                false,
                "a later batch divides by zero",
            ),
            (
                vec![narrow_divisor.clone()],
                false,
                "the key column is not of the table's type",
            ),
            (
                vec![without_divisor.clone()],
                false,
                "the key column is missing",
            ),
        ] {
            assert_eq!(computed.computes_for(&batches), expected, "{why}");
        }
        // A key of columns alone evaluates nothing, whatever the rows hold.
        for batches in [
            vec![rows(vec![1, 0, 5])],
            vec![narrow_divisor],
            vec![without_divisor],
        ] {
            assert!(by_column.computes_for(&batches));
        }
    }

    /// A statement's replacement rows are judged with the cause of a failure,
    /// and at whatever type they hold the key column: a column the table's
    /// type holds is converted and computed, where an inline write
    /// ([`PartitionKey::computes_for`]) leaves such rows to the file write.
    #[test]
    fn a_key_reports_why_a_row_does_not_compute() {
        use arrow::array::{ArrayRef, Int32Array, Int64Array, StringArray};

        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, true),
            Field::new("divisor", DataType::Int64, false),
        ]));
        let tenant = PartitionKeyField {
            name: "tenant".to_string(),
            expression: "tenant".to_string(),
            expr: col("tenant"),
        };
        let share = PartitionKeyField {
            name: "share".to_string(),
            expression: "1000 / divisor".to_string(),
            expr: lit(1000_i64) / col("divisor"),
        };
        let by_column =
            PartitionKey::try_new(std::slice::from_ref(&tenant), &schema).expect("plans");
        let computed = PartitionKey::try_new(&[tenant, share], &schema).expect("plans");
        let rows = |divisor: ArrayRef| {
            let tenants: Vec<Option<&str>> = (0..divisor.len()).map(|_| Some("a")).collect();
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("tenant", DataType::Utf8, true),
                    Field::new("divisor", divisor.data_type().clone(), false),
                ])),
                vec![Arc::new(StringArray::from(tenants)), divisor],
            )
            .expect("batch")
        };
        let outcome =
            |key: &PartitionKey, batches: &[RecordBatch]| match key.try_compute_for(batches) {
                Ok(()) => "computes".to_string(),
                Err(KeyFailure::Compute { expression, source }) => {
                    format!("compute {expression}: {source}")
                }
                Err(KeyFailure::Convert { column, cause }) => format!("convert {column}: {cause}"),
            };

        for (divisor, expected, why) in [
            (
                Arc::new(Int64Array::from(vec![1, 2, 5])) as ArrayRef,
                "computes",
                "every divisor divides",
            ),
            (
                Arc::new(Int64Array::from(Vec::<i64>::new())),
                "computes",
                "no rows",
            ),
            (
                Arc::new(Int64Array::from(vec![1, 0, 5])),
                "compute 1000 / divisor: Arrow error: Divide by zero error",
                "one row divides by zero",
            ),
            (
                Arc::new(Int32Array::from(vec![4])),
                "computes",
                "a narrower column is converted to the table's type",
            ),
            (
                Arc::new(Int32Array::from(vec![4, 0])),
                "compute 1000 / divisor: Arrow error: Divide by zero error",
                "a converted column is computed too",
            ),
        ] {
            assert_eq!(outcome(&computed, &[rows(divisor)]), expected, "{why}");
        }
        let unreadable = outcome(
            &computed,
            &[rows(Arc::new(StringArray::from(vec![Some("four")])))],
        );
        assert!(
            unreadable.starts_with("convert divisor: "),
            "a column the table's type cannot hold is not converted: {unreadable}"
        );
        // A key of columns alone evaluates nothing, whatever the rows hold.
        assert_eq!(
            outcome(
                &by_column,
                &[rows(Arc::new(Int64Array::from(vec![1, 0, 5])))]
            ),
            "computes"
        );
    }
}
