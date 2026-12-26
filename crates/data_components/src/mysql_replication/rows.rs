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

//! Convert `MySQL` row values (binlog row images and snapshot rows) into the
//! canonical CDC [`ChangeBatch`] shape.
//!
//! Both sources deliver [`mysql_async::Value`]s: the binlog decoder produces
//! them from row images (via [`normalize_binlog_value`], which resolves
//! source-encoding quirks like ENUM indexes and SET bitmasks against the
//! table layout), and the snapshot path gets them straight from the binary
//! protocol. The [`FieldBuilder`]s here parse those values into the Arrow
//! types that the `MySQL` federated read provider declares for the same
//! columns, so CDC batches line up with the accelerator schema.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Decimal256Builder,
    Float32Builder, Float64Builder, Int8Builder, Int16Builder, Int32Builder, Int64Builder,
    LargeBinaryBuilder, LargeStringBuilder, ListArray, RecordBatch, StringArray, StringBuilder,
    StringDictionaryBuilder, StructArray, Time64NanosecondBuilder, TimestampMicrosecondBuilder,
    TimestampNanosecondBuilder, UInt8Builder, UInt16Builder, UInt32Builder, UInt64Builder,
};
use arrow::datatypes::{
    DataType, Field, Schema, SchemaRef, TimeUnit, UInt8Type, UInt16Type, UInt32Type,
};
use arrow_buffer::OffsetBuffer;
use arrow_buffer::i256;
use mysql_async::Value;
use mysql_async::binlog::value::BinlogValue;

use super::setup::SourceColumn;
use super::{DecodeSnafu, Error, Result};
use crate::cdc::{ChangeBatch, changes_schema};

/// One logical change decoded from the binlog (or synthesized by the
/// snapshot/truncate paths).
#[derive(Debug, Clone, PartialEq)]
pub struct DecodedChange {
    pub op: ChangeOp,
    /// Full row image in source column order ([`super::setup::TableLayout`]
    /// order). Empty for [`ChangeOp::Truncate`].
    pub row: Vec<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeOp {
    Create,
    Update,
    Delete,
    Truncate,
}

impl ChangeOp {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Create => "c",
            Self::Update => "u",
            Self::Delete => "d",
            Self::Truncate => "t",
        }
    }
}

/// Buffer collecting changes within a single source transaction.
pub struct TransactionBuffer {
    pub changes: Vec<DecodedChange>,
}

impl TransactionBuffer {
    #[must_use]
    pub fn new() -> Self {
        Self {
            changes: Vec::new(),
        }
    }

    pub fn push_insert(&mut self, row: Vec<Value>) {
        self.changes.push(DecodedChange {
            op: ChangeOp::Create,
            row,
        });
    }

    /// Buffer a binlog UPDATE.
    ///
    /// Accelerators apply [`ChangeOp::Update`] as an upsert keyed by the new
    /// primary key, so a primary-key change must also emit a delete for the
    /// old key; otherwise the old accelerated row is orphaned.
    pub fn push_update(&mut self, pk_source_indexes: &[usize], old: Vec<Value>, new: Vec<Value>) {
        let key_changed = pk_source_indexes
            .iter()
            .any(|idx| old.get(*idx) != new.get(*idx));
        if key_changed {
            self.changes.push(DecodedChange {
                op: ChangeOp::Delete,
                row: old,
            });
        }
        self.changes.push(DecodedChange {
            op: ChangeOp::Update,
            row: new,
        });
    }

    pub fn push_delete(&mut self, old: Vec<Value>) {
        self.changes.push(DecodedChange {
            op: ChangeOp::Delete,
            row: old,
        });
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }
}

/// A synthesized TRUNCATE change. Row payload is empty — the accelerator
/// path applies it as an unconditional delete-all.
#[must_use]
pub fn truncate_change() -> DecodedChange {
    DecodedChange {
        op: ChangeOp::Truncate,
        row: Vec::new(),
    }
}

impl Default for TransactionBuffer {
    fn default() -> Self {
        Self::new()
    }
}

/// Resolve source-encoding quirks in a binlog row-image value against its
/// column definition, producing the same [`Value`] shape the snapshot path
/// delivers:
///
///   - `ENUM` arrives as the 1-based variant index → the variant label
///     (index 0 is `MySQL`'s invalid-value sentinel, `''`).
///   - `SET` arrives as a little-endian member bitmask → the joined member
///     list (`'a,b'`).
///   - JSON arrives as raw `JSONB` → its JSON text (done by the
///     `BinlogValue → Value` conversion itself).
///   - A signed `MEDIUMINT` arrives zero-extended from three bytes → its
///     negative value (see `sign_extend_mediumint`).
///   - An `UNSIGNED` integer read as signed, because the table map carried no
///     signedness → its unsigned value (see `zero_extend_unsigned`).
///
/// Everything else passes through unchanged.
pub fn normalize_binlog_value(
    column: &SourceColumn,
    value: BinlogValue<'_>,
    signedness: TableMapSignedness,
) -> Result<Value> {
    if let Some(value) = sign_extend_mediumint(column, &value) {
        return Ok(value);
    }
    if signedness == TableMapSignedness::Absent
        && let Some(value) = zero_extend_unsigned(column, &value)
    {
        return Ok(value);
    }

    if let Some(variants) = &column.enum_variants
        && let BinlogValue::Value(Value::Int(index)) = &value
    {
        let index = *index;
        if index == 0 {
            // MySQL's empty-string sentinel for an invalid enum value.
            return Ok(Value::Bytes(Vec::new()));
        }
        let label = usize::try_from(index)
            .ok()
            .and_then(|i| variants.get(i - 1))
            .ok_or_else(|| Error::Decode {
                message: format!(
                    "ENUM index {index} out of range for column `{}` ({} variants). \
                     The source ENUM definition changed — restart the dataset to \
                     re-validate the schema.",
                    column.name,
                    variants.len()
                ),
            })?;
        return Ok(Value::Bytes(label.clone().into_bytes()));
    }

    if let Some(variants) = &column.set_variants
        && let BinlogValue::Value(Value::Bytes(mask_bytes)) = &value
    {
        if mask_bytes.len() > 8 {
            return DecodeSnafu {
                message: format!(
                    "SET bitmask for column `{}` is {} bytes (more than 64 members?)",
                    column.name,
                    mask_bytes.len()
                ),
            }
            .fail();
        }
        let mut mask: u64 = 0;
        for (i, b) in mask_bytes.iter().enumerate() {
            mask |= u64::from(*b) << (8 * i);
        }
        let mut members: Vec<&str> = Vec::new();
        for (i, variant) in variants.iter().enumerate() {
            if mask & (1 << i) != 0 {
                members.push(variant);
            }
        }
        return Ok(Value::Bytes(members.join(",").into_bytes()));
    }

    let value = Value::try_from(value).map_err(|e| Error::Decode {
        message: format!(
            "column `{}`: {e}. Partial JSON row images cannot be applied — set \
             `binlog_row_value_options = ''` on the source server.",
            column.name
        ),
    })?;
    Ok(pad_fixed_binary(column, value))
}

/// The width `n` of a `BINARY(n)` column, or `None` for any other type.
fn fixed_binary_width(column_type: &str) -> Option<usize> {
    let (name, rest) = column_type.trim().split_once('(')?;
    if !name.trim().eq_ignore_ascii_case("binary") {
        return None;
    }
    rest.split(')').next()?.trim().parse().ok()
}

/// Restore the trailing `0x00` padding of a `BINARY(n)` value.
///
/// The binlog row image drops trailing zero bytes of a `BINARY(n)` value, but
/// the snapshot and the server hold the full `n` bytes. Without the padding, a
/// key that ends in zero bytes differs between the two paths.
fn pad_fixed_binary(column: &SourceColumn, value: Value) -> Value {
    match (fixed_binary_width(&column.column_type), value) {
        (Some(width), Value::Bytes(mut bytes)) if bytes.len() < width => {
            bytes.resize(width, 0);
            Value::Bytes(bytes)
        }
        (_, value) => value,
    }
}

/// Whether a table map marks its numeric columns signed or unsigned.
///
/// The marks are optional metadata. `MariaDB` writes none by default
/// (`binlog_row_metadata = NO_LOG`), and neither does `MySQL` 5.7. Without
/// them, every integer in the table's row images is read as signed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableMapSignedness {
    Present,
    Absent,
}

/// Recover the sign of a `MEDIUMINT` row-image value, or `None` when `column`
/// is not a signed `MEDIUMINT`.
///
/// `MEDIUMINT` is stored in three bytes, and the row-image parser widens those
/// to 64 bits without sign extension, so `-8000000` arrives as `2^24 - 8000000`.
/// Signedness is only recoverable from the source column definition: the table
/// map carries it in optional metadata that a source can omit. A signed
/// `MEDIUMINT` cannot exceed `2^23 - 1`, so any value at or above `2^23` is a
/// negative one that lost its sign.
fn sign_extend_mediumint(column: &SourceColumn, value: &BinlogValue<'_>) -> Option<Value> {
    const SIGN_BIT: i64 = 1 << 23;
    const WIDTH: i64 = 1 << 24;
    const MEDIUMINT: &str = "mediumint";
    const UNSIGNED: &str = "unsigned";

    let ty = column.column_type.as_str();
    let is_mediumint = ty
        .get(..MEDIUMINT.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(MEDIUMINT));
    if !is_mediumint || contains_ignore_ascii_case(ty, UNSIGNED) {
        return None;
    }
    let raw = match value {
        BinlogValue::Value(Value::Int(v)) => *v,
        BinlogValue::Value(Value::UInt(v)) => i64::try_from(*v).ok()?,
        _ => return None,
    };
    (SIGN_BIT..WIDTH)
        .contains(&raw)
        .then(|| Value::Int(raw - WIDTH))
}

/// Recover the value of an `UNSIGNED` integer column from a table map without
/// signedness, or `None` when `column` is not an unsigned integer or the value
/// is not one its type's signed reading produces.
///
/// The row-image parser then reads every integer as signed, so a value at or
/// above the signed maximum arrives negative: `TINYINT UNSIGNED` 250 as -6. An
/// unsigned column holds no negative value, so a negative one is the same bits
/// read with the wrong sign. Only a table map without signedness may take this
/// path: one that marks the column signed sends a negative value that is one.
fn zero_extend_unsigned(column: &SourceColumn, value: &BinlogValue<'_>) -> Option<Value> {
    const UNSIGNED: &str = "unsigned";

    let BinlogValue::Value(Value::Int(raw)) = value else {
        return None;
    };
    if *raw >= 0 {
        return None;
    }
    let ty = column.column_type.as_str();
    let name_len = ty
        .bytes()
        .position(|b| !b.is_ascii_alphabetic())
        .unwrap_or(ty.len());
    let bits = match ty.get(..name_len) {
        Some(name) if name.eq_ignore_ascii_case("tinyint") => 8,
        Some(name) if name.eq_ignore_ascii_case("smallint") => 16,
        Some(name) if name.eq_ignore_ascii_case("mediumint") => 24,
        Some(name) if name.eq_ignore_ascii_case("int") => 32,
        Some(name) if name.eq_ignore_ascii_case("bigint") => 64,
        _ => return None,
    };
    if !contains_ignore_ascii_case(ty, UNSIGNED) || (bits < 64 && *raw < -(1 << (bits - 1))) {
        return None;
    }
    // Two's complement: the low `bits` bits of the signed value are the
    // unsigned value's bits.
    let unsigned = raw.cast_unsigned();
    Some(Value::UInt(if bits == 64 {
        unsigned
    } else {
        unsigned & ((1 << bits) - 1)
    }))
}

/// ASCII-case-insensitive substring test. `COLUMN_TYPE` casing is not
/// guaranteed, and this runs per value per row, so it avoids allocating.
fn contains_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    haystack
        .as_bytes()
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
}

/// Build a [`ChangeBatch`] from decoded changes, typing the `data` struct to
/// the accelerator's Arrow schema.
///
/// `column_map[i]` is the source row-image index for dataset field `i` (from
/// [`super::setup::TableLayout::column_map`]). `primary_keys` are the
/// dataset's declared PK column names, repeated into the batch's
/// `primary_keys` list column for every row.
///
/// **Nullability:** the `data` struct is built with every field nullable
/// regardless of the dataset schema's declared nullability, matching the
/// other CDC sources (see `postgres_replication::changes::build_change_batch`
/// for the full rationale) — zero-date coercion and TRUNCATE rows produce
/// nulls in otherwise non-null columns, and downstream casts re-tighten.
pub fn build_change_batch(
    dataset_schema: &SchemaRef,
    primary_keys: &[String],
    column_map: &[usize],
    changes: &[DecodedChange],
) -> Result<ChangeBatch> {
    build_change_batch_with(
        &ChangeBatchSchemas::new(dataset_schema),
        primary_keys,
        column_map,
        changes,
    )
}

/// A dataset's schema with the two schemas every one of its change batches is
/// built with: its fields all made nullable (see [`build_change_batch`]), and
/// the `op` / `primary_keys` / `data` wrapper around them. A member's schema
/// changes only when an `ALTER` widens a column, so these are derived once per
/// schema rather than once per batch — the streaming path builds a batch for
/// every committed source transaction that touches the table.
pub(super) struct ChangeBatchSchemas {
    dataset: SchemaRef,
    nullable: SchemaRef,
    wrapper: SchemaRef,
    /// Fixed-width Arrow bytes of one row of `dataset` (the coalescing estimate's
    /// per-row floor).
    per_row_fixed: usize,
}

impl ChangeBatchSchemas {
    pub(super) fn new(dataset_schema: &SchemaRef) -> Self {
        let nullable = nullable_clone(dataset_schema);
        let wrapper = Arc::new(changes_schema(&nullable));
        let per_row_fixed = dataset_schema
            .fields()
            .iter()
            .map(|f| super::changes::arrow_fixed_width(f.data_type()))
            .sum();
        Self {
            dataset: Arc::clone(dataset_schema),
            nullable,
            wrapper,
            per_row_fixed,
        }
    }

    /// The dataset's own (declared-nullability) schema.
    pub(super) fn dataset(&self) -> &SchemaRef {
        &self.dataset
    }

    /// Fixed-width Arrow bytes of one row of the dataset's schema.
    pub(super) fn per_row_fixed(&self) -> usize {
        self.per_row_fixed
    }
}

/// [`build_change_batch`] with the dataset's derived schemas supplied by the
/// caller (see [`ChangeBatchSchemas`]).
pub(super) fn build_change_batch_with(
    schemas: &ChangeBatchSchemas,
    primary_keys: &[String],
    column_map: &[usize],
    changes: &[DecodedChange],
) -> Result<ChangeBatch> {
    let num_rows = changes.len();
    let dataset_schema = &schemas.dataset;
    let nullable_schema = &schemas.nullable;

    let mut op_builder = StringBuilder::with_capacity(num_rows, num_rows * 2);
    let mut pk_offsets = Vec::<i32>::with_capacity(num_rows + 1);
    pk_offsets.push(0);
    let mut pk_values: Vec<&str> = Vec::with_capacity(num_rows.saturating_mul(primary_keys.len()));

    // Sized to this batch: a streaming batch is usually one source transaction's
    // rows for the table, far below the builders' default of 1 024 slots.
    let mut data_builders: Vec<FieldBuilder> = dataset_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(field_idx, f)| {
            let data_bytes = column_map.get(field_idx).map_or(0, |&source_idx| {
                variable_width_bytes(f.data_type(), changes, source_idx)
            });
            FieldBuilder::with_capacity(f.data_type(), num_rows, data_bytes)
        })
        .collect::<Result<Vec<_>>>()?;

    for change in changes {
        op_builder.append_value(change.op.as_str());
        pk_values.extend(primary_keys.iter().map(String::as_str));
        pk_offsets.push(i32::try_from(pk_values.len()).map_err(|e| Error::Decode {
            message: format!("too many primary keys: {e}"),
        })?);

        for (field_idx, source_idx) in column_map.iter().enumerate() {
            if change.op == ChangeOp::Truncate {
                data_builders[field_idx].append_null();
                continue;
            }
            let value = change.row.get(*source_idx).ok_or_else(|| Error::Decode {
                message: format!(
                    "row image has {} columns but dataset field #{field_idx} maps to source \
                     column #{source_idx} — the source table layout changed mid-stream. \
                     Restart the dataset to re-validate the schema.",
                    change.row.len()
                ),
            })?;
            data_builders[field_idx].append(value)?;
        }
    }

    let op_array: ArrayRef = Arc::new(op_builder.finish());
    let pk_field = Arc::new(Field::new("item", DataType::Utf8, false));
    let pk_list = ListArray::new(
        Arc::clone(&pk_field),
        OffsetBuffer::new(pk_offsets.into()),
        Arc::new(StringArray::from(pk_values)),
        None,
    );

    let data_columns: Vec<ArrayRef> = data_builders
        .into_iter()
        .map(FieldBuilder::finish)
        .collect();
    let data_struct = StructArray::new(nullable_schema.fields().clone(), data_columns, None);

    let record = RecordBatch::try_new(
        Arc::clone(&schemas.wrapper),
        vec![op_array, Arc::new(pk_list), Arc::new(data_struct)],
    )
    .map_err(|e| Error::SchemaMismatch {
        message: format!("failed to build change record batch: {e}"),
    })?;

    ChangeBatch::try_new(record).map_err(|e| Error::SchemaMismatch {
        message: format!("change batch validation failed: {e}"),
    })
}

/// Return a clone of `schema` where every field is marked nullable. See the
/// note on [`build_change_batch`].
pub(super) fn nullable_clone(schema: &SchemaRef) -> SchemaRef {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Per-field Arrow builder that accepts [`mysql_async::Value`]s and parses
/// them into the typed column.
///
/// Type coverage matches what `datafusion-table-providers`' `MySQL` provider
/// exposes via `read_provider()` — the dataset's Arrow schema flows through
/// that path, so mismatches here would fail `StructArray` validation.
pub(super) enum FieldBuilder {
    Utf8(StringBuilder),
    LargeUtf8(LargeStringBuilder),
    Binary(BinaryBuilder),
    LargeBinary(LargeBinaryBuilder),
    Bool(BooleanBuilder),
    Int8(Int8Builder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    UInt8(UInt8Builder),
    UInt16(UInt16Builder),
    UInt32(UInt32Builder),
    /// Also the target for `BIT(n)` columns, whose values arrive as raw
    /// big-endian bytes.
    UInt64(UInt64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Date32(Date32Builder),
    Time64Nanos(Time64NanosecondBuilder),
    TimestampMicros(TimestampMicrosecondBuilder),
    TimestampNanos(TimestampNanosecondBuilder),
    /// `Decimal128(precision, scale)`
    Decimal128(Decimal128Builder, u8, i8),
    /// `Decimal256(precision, scale)` — DECIMAL columns with precision > 38.
    Decimal256(Decimal256Builder, u8, i8),
    /// The `MySQL` provider maps ENUM columns to `Dictionary(UInt16, Utf8)`.
    /// Values arrive as the variant label (resolved from the binlog index by
    /// [`normalize_binlog_value`]).
    DictUtf8UInt8(StringDictionaryBuilder<UInt8Type>),
    DictUtf8UInt16(StringDictionaryBuilder<UInt16Type>),
    DictUtf8UInt32(StringDictionaryBuilder<UInt32Type>),
}

/// Most distinct values a dictionary column's builder reserves slots for up front.
const DICTIONARY_VALUE_SLOTS: usize = 256;

/// Bytes the values of a string, binary or dictionary column take in `changes`, so
/// its builder reserves what the batch needs rather than a per-value guess: `Bytes`
/// values by length, and other non-null values (rendered as text) at an estimated
/// 16 bytes. Zero for fixed-width types, which have no data buffer.
fn variable_width_bytes(
    data_type: &DataType,
    changes: &[DecodedChange],
    source_idx: usize,
) -> usize {
    let variable_width = matches!(
        data_type,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::Dictionary(..)
    );
    if !variable_width {
        return 0;
    }
    changes
        .iter()
        .filter_map(|change| change.row.get(source_idx))
        .map(|value| match value {
            Value::NULL => 0,
            Value::Bytes(bytes) => bytes.len(),
            _ => 16,
        })
        .fold(0, usize::saturating_add)
}

impl FieldBuilder {
    /// A builder with the Arrow builders' default capacity (1 024 values).
    #[cfg(test)]
    pub(super) fn new(data_type: &DataType) -> Result<Self> {
        Self::with_capacity(data_type, 1024, 1024 * 16)
    }

    /// A builder sized for `capacity` values, with `bytes` of string/binary data
    /// (see [`variable_width_bytes`]); the builders grow past either as needed.
    pub(super) fn with_capacity(
        data_type: &DataType,
        capacity: usize,
        bytes: usize,
    ) -> Result<Self> {
        // A dictionary stores each distinct value once, and a batch holds few.
        let dictionary_values = capacity.min(DICTIONARY_VALUE_SLOTS);
        let dictionary_bytes = bytes.min(dictionary_values.saturating_mul(16));
        Ok(match data_type {
            DataType::Utf8 => Self::Utf8(StringBuilder::with_capacity(capacity, bytes)),
            DataType::LargeUtf8 => {
                Self::LargeUtf8(LargeStringBuilder::with_capacity(capacity, bytes))
            }
            DataType::Binary => Self::Binary(BinaryBuilder::with_capacity(capacity, bytes)),
            DataType::LargeBinary => {
                Self::LargeBinary(LargeBinaryBuilder::with_capacity(capacity, bytes))
            }
            DataType::Boolean => Self::Bool(BooleanBuilder::with_capacity(capacity)),
            DataType::Int8 => Self::Int8(Int8Builder::with_capacity(capacity)),
            DataType::Int16 => Self::Int16(Int16Builder::with_capacity(capacity)),
            DataType::Int32 => Self::Int32(Int32Builder::with_capacity(capacity)),
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(capacity)),
            DataType::UInt8 => Self::UInt8(UInt8Builder::with_capacity(capacity)),
            DataType::UInt16 => Self::UInt16(UInt16Builder::with_capacity(capacity)),
            DataType::UInt32 => Self::UInt32(UInt32Builder::with_capacity(capacity)),
            DataType::UInt64 => Self::UInt64(UInt64Builder::with_capacity(capacity)),
            DataType::Float32 => Self::Float32(Float32Builder::with_capacity(capacity)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(capacity)),
            DataType::Date32 => Self::Date32(Date32Builder::with_capacity(capacity)),
            DataType::Time64(TimeUnit::Nanosecond) => {
                Self::Time64Nanos(Time64NanosecondBuilder::with_capacity(capacity))
            }
            DataType::Timestamp(TimeUnit::Microsecond, tz) => Self::TimestampMicros(
                TimestampMicrosecondBuilder::with_capacity(capacity)
                    .with_data_type(DataType::Timestamp(TimeUnit::Microsecond, tz.clone())),
            ),
            DataType::Timestamp(TimeUnit::Nanosecond, tz) => Self::TimestampNanos(
                TimestampNanosecondBuilder::with_capacity(capacity)
                    .with_data_type(DataType::Timestamp(TimeUnit::Nanosecond, tz.clone())),
            ),
            DataType::Decimal128(precision, scale) => Self::Decimal128(
                Decimal128Builder::with_capacity(capacity).with_data_type(data_type.clone()),
                *precision,
                *scale,
            ),
            DataType::Decimal256(precision, scale) => Self::Decimal256(
                Decimal256Builder::with_capacity(capacity).with_data_type(data_type.clone()),
                *precision,
                *scale,
            ),
            DataType::Dictionary(key, value) if **value == DataType::Utf8 => match **key {
                DataType::UInt8 => Self::DictUtf8UInt8(StringDictionaryBuilder::with_capacity(
                    capacity,
                    dictionary_values.min(usize::from(u8::MAX)),
                    dictionary_bytes,
                )),
                DataType::UInt16 => Self::DictUtf8UInt16(StringDictionaryBuilder::with_capacity(
                    capacity,
                    dictionary_values,
                    dictionary_bytes,
                )),
                DataType::UInt32 => Self::DictUtf8UInt32(StringDictionaryBuilder::with_capacity(
                    capacity,
                    dictionary_values,
                    dictionary_bytes,
                )),
                ref other => {
                    return DecodeSnafu {
                        message: format!(
                            "mysql_replication: unsupported dictionary key type {other} \
                             (only UInt8/UInt16/UInt32 keys with Utf8 values are supported)"
                        ),
                    }
                    .fail();
                }
            },
            other => {
                return DecodeSnafu {
                    message: format!(
                        "mysql_replication: unsupported Arrow data type in dataset schema: \
                         {other}. Exclude the column from the dataset schema or override its \
                         type via the dataset's `columns:` definition."
                    ),
                }
                .fail();
            }
        })
    }

    pub(super) fn append(&mut self, value: &Value) -> Result<()> {
        if matches!(value, Value::NULL) {
            self.append_null();
            return Ok(());
        }
        match self {
            Self::Utf8(b) => b.append_value(value_to_string(value)?),
            Self::LargeUtf8(b) => b.append_value(value_to_string(value)?),
            Self::Binary(b) => b.append_value(value_to_bytes(value)?),
            Self::LargeBinary(b) => b.append_value(value_to_bytes(value)?),
            Self::Bool(b) => b.append_value(value_to_bool(value)?),
            Self::Int8(b) => b.append_value(value_to_signed(value, "Int8")?),
            Self::Int16(b) => b.append_value(value_to_signed(value, "Int16")?),
            Self::Int32(b) => b.append_value(value_to_signed(value, "Int32")?),
            Self::Int64(b) => b.append_value(value_to_signed(value, "Int64")?),
            Self::UInt8(b) => b.append_value(value_to_unsigned(value, "UInt8")?),
            Self::UInt16(b) => b.append_value(value_to_unsigned(value, "UInt16")?),
            Self::UInt32(b) => b.append_value(value_to_unsigned(value, "UInt32")?),
            Self::UInt64(b) => b.append_value(value_to_unsigned(value, "UInt64")?),
            Self::Float32(b) => {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "FLOAT source columns arrive at f32 precision already; wider values \
                              reaching a user-declared Float32 column accept the truncation"
                )]
                let v = value_to_f64(value)? as f32;
                b.append_value(v);
            }
            Self::Float64(b) => b.append_value(value_to_f64(value)?),
            Self::Date32(b) => match value_to_date32(value)? {
                Some(days) => b.append_value(days),
                // MySQL zero-date sentinel — match the read provider's
                // default `zero_date_behavior: null`.
                None => b.append_null(),
            },
            Self::Time64Nanos(b) => b.append_value(value_to_time_nanos(value)?),
            Self::TimestampMicros(b) => match value_to_timestamp_micros(value)? {
                Some(micros) => b.append_value(micros),
                None => b.append_null(),
            },
            Self::TimestampNanos(b) => match value_to_timestamp_micros(value)? {
                Some(micros) => {
                    b.append_value(micros.checked_mul(1000).ok_or_else(|| Error::Decode {
                        message: format!("timestamp {micros}µs overflows nanoseconds"),
                    })?);
                }
                None => b.append_null(),
            },
            Self::Decimal128(b, precision, scale) => {
                let s = value_to_string(value)?;
                b.append_value(parse_decimal_to_i128(&s, *precision, *scale)?);
            }
            Self::Decimal256(b, precision, scale) => {
                let s = value_to_string(value)?;
                b.append_value(parse_decimal_to_i256(&s, *precision, *scale)?);
            }
            Self::DictUtf8UInt8(b) => {
                append_dict(b.append(value_to_string(value)?))?;
            }
            Self::DictUtf8UInt16(b) => {
                append_dict(b.append(value_to_string(value)?))?;
            }
            Self::DictUtf8UInt32(b) => {
                append_dict(b.append(value_to_string(value)?))?;
            }
        }
        Ok(())
    }

    pub(super) fn append_null(&mut self) {
        match self {
            Self::Utf8(b) => b.append_null(),
            Self::LargeUtf8(b) => b.append_null(),
            Self::Binary(b) => b.append_null(),
            Self::LargeBinary(b) => b.append_null(),
            Self::Bool(b) => b.append_null(),
            Self::Int8(b) => b.append_null(),
            Self::Int16(b) => b.append_null(),
            Self::Int32(b) => b.append_null(),
            Self::Int64(b) => b.append_null(),
            Self::UInt8(b) => b.append_null(),
            Self::UInt16(b) => b.append_null(),
            Self::UInt32(b) => b.append_null(),
            Self::UInt64(b) => b.append_null(),
            Self::Float32(b) => b.append_null(),
            Self::Float64(b) => b.append_null(),
            Self::Date32(b) => b.append_null(),
            Self::Time64Nanos(b) => b.append_null(),
            Self::TimestampMicros(b) => b.append_null(),
            Self::TimestampNanos(b) => b.append_null(),
            Self::Decimal128(b, _, _) => b.append_null(),
            Self::Decimal256(b, _, _) => b.append_null(),
            Self::DictUtf8UInt8(b) => b.append_null(),
            Self::DictUtf8UInt16(b) => b.append_null(),
            Self::DictUtf8UInt32(b) => b.append_null(),
        }
    }

    pub(super) fn finish(self) -> ArrayRef {
        match self {
            Self::Utf8(mut b) => Arc::new(b.finish()),
            Self::LargeUtf8(mut b) => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
            Self::LargeBinary(mut b) => Arc::new(b.finish()),
            Self::Bool(mut b) => Arc::new(b.finish()),
            Self::Int8(mut b) => Arc::new(b.finish()),
            Self::Int16(mut b) => Arc::new(b.finish()),
            Self::Int32(mut b) => Arc::new(b.finish()),
            Self::Int64(mut b) => Arc::new(b.finish()),
            Self::UInt8(mut b) => Arc::new(b.finish()),
            Self::UInt16(mut b) => Arc::new(b.finish()),
            Self::UInt32(mut b) => Arc::new(b.finish()),
            Self::UInt64(mut b) => Arc::new(b.finish()),
            Self::Float32(mut b) => Arc::new(b.finish()),
            Self::Float64(mut b) => Arc::new(b.finish()),
            Self::Date32(mut b) => Arc::new(b.finish()),
            Self::Time64Nanos(mut b) => Arc::new(b.finish()),
            Self::TimestampMicros(mut b) => Arc::new(b.finish()),
            Self::TimestampNanos(mut b) => Arc::new(b.finish()),
            Self::Decimal128(mut b, _, _) => Arc::new(b.finish()),
            Self::Decimal256(mut b, _, _) => Arc::new(b.finish()),
            Self::DictUtf8UInt8(mut b) => Arc::new(b.finish()),
            Self::DictUtf8UInt16(mut b) => Arc::new(b.finish()),
            Self::DictUtf8UInt32(mut b) => Arc::new(b.finish()),
        }
    }
}

fn append_dict<K>(result: std::result::Result<K, arrow::error::ArrowError>) -> Result<()> {
    result.map(|_| ()).map_err(|e| Error::Decode {
        message: format!("dictionary append: {e}"),
    })
}

/// Borrows string payloads straight out of `Value::Bytes` (the dominant case
/// — the Arrow builder copies once from the borrow); only the rare
/// numeric/temporal fallbacks for user-overridden text columns allocate.
fn value_to_string(value: &Value) -> Result<std::borrow::Cow<'_, str>> {
    use std::borrow::Cow;
    match value {
        Value::Bytes(bytes) => {
            std::str::from_utf8(bytes)
                .map(Cow::Borrowed)
                .map_err(|_| Error::Decode {
                    message: "non-UTF-8 bytes for a text column. Declare the column as a binary \
                          type (or exclude it from the dataset schema)."
                        .to_string(),
                })
        }
        Value::Int(v) => Ok(Cow::Owned(v.to_string())),
        Value::UInt(v) => Ok(Cow::Owned(v.to_string())),
        Value::Float(v) => Ok(Cow::Owned(v.to_string())),
        Value::Double(v) => Ok(Cow::Owned(v.to_string())),
        Value::Date(year, month, day, 0, 0, 0, 0) => {
            Ok(Cow::Owned(format!("{year:04}-{month:02}-{day:02}")))
        }
        Value::Date(year, month, day, hour, minute, second, micros) => Ok(Cow::Owned(format!(
            "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{micros:06}"
        ))),
        Value::Time(negative, days, hour, minute, second, micros) => {
            let sign = if *negative { "-" } else { "" };
            let hours = u32::from(*hour) + days * 24;
            Ok(Cow::Owned(format!(
                "{sign}{hours:02}:{minute:02}:{second:02}.{micros:06}"
            )))
        }
        Value::NULL => unreachable!("NULL handled by append()"),
    }
}

use crate::cdc::RedactedValue;

fn value_to_bytes(value: &Value) -> Result<&[u8]> {
    match value {
        Value::Bytes(bytes) => Ok(bytes),
        other => DecodeSnafu {
            message: format!("expected raw bytes for a binary column, got {other:?}"),
        }
        .fail(),
    }
}

fn value_to_bool(value: &Value) -> Result<bool> {
    match value {
        Value::Int(v) => Ok(*v != 0),
        Value::UInt(v) => Ok(*v != 0),
        Value::Bytes(b) => match std::str::from_utf8(b).map(str::trim) {
            Ok("0" | "false" | "FALSE") => Ok(false),
            Ok("1" | "true" | "TRUE") => Ok(true),
            _ => DecodeSnafu {
                message: format!("cannot interpret {:?} as boolean", RedactedValue(b.len())),
            }
            .fail(),
        },
        other => DecodeSnafu {
            message: format!("cannot interpret {other:?} as boolean"),
        }
        .fail(),
    }
}

fn value_to_signed<T>(value: &Value, target: &str) -> Result<T>
where
    T: TryFrom<i64> + TryFrom<u64> + TryFrom<i128> + std::str::FromStr,
{
    match value {
        Value::Int(v) => T::try_from(*v).map_err(|_| out_of_range(v, target)),
        Value::UInt(v) => T::try_from(*v).map_err(|_| out_of_range(v, target)),
        Value::Bytes(b) => std::str::from_utf8(b)
            .ok()
            .and_then(|s| s.trim().parse::<T>().ok())
            .ok_or_else(|| out_of_range(&RedactedValue(b.len()), target)),
        Value::Float(_) | Value::Double(_) => {
            exact_integer(value).ok_or_else(|| not_exact(value, target))
        }
        other => DecodeSnafu {
            message: format!("cannot interpret {other:?} as {target}"),
        }
        .fail(),
    }
}

/// The integer a `FLOAT` or `DOUBLE` value equals exactly, as `T`, or `None`
/// when it has a fraction, is not finite, or is outside `T`'s range. `-0.0`
/// becomes `0`, as every SQL cast to an integer does.
///
/// An integer column receives a float value when the source column's type
/// changed and the column kept its type (a primary key, or a policy that does
/// not evolve). A value it holds exactly is stored as that integer; any other
/// is refused, never rounded.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the float is integral and below 2^127 in magnitude, so `as i128` is exact"
)]
fn exact_integer<T: TryFrom<i128>>(value: &Value) -> Option<T> {
    let v = match value {
        Value::Float(v) => f64::from(*v),
        Value::Double(v) => *v,
        _ => return None,
    };
    if !(v.is_finite() && v.fract() == 0.0 && v.abs() < 2f64.powi(127)) {
        return None;
    }
    T::try_from(v as i128).ok()
}

fn not_exact(value: &Value, target: &str) -> Error {
    Error::Decode {
        message: format!(
            "value {value:?} cannot be stored exactly in dataset column type {target}, so the \
             change is refused rather than rounded. The source column's type changed to one \
             this column cannot hold: set `on_schema_change: sync_all_columns` and restart \
             Spice to register the new type. See: \
             https://spiceai.org/docs/features/data-acceleration"
        ),
    }
}

/// A value the dataset column's type cannot hold. The column was typed from the
/// source column, so the source column's type has changed since, and the
/// dataset keeps the type it registered.
fn out_of_range(value: &dyn std::fmt::Debug, target: &str) -> Error {
    Error::Decode {
        message: format!(
            "value {value:?} does not fit dataset column type {target}: the source column's \
             type changed after the acceleration was built, and the dataset keeps the type it \
             registered. To load the dataset with the new column type, remove the dataset's \
             acceleration data, including its saved binlog position, and restart Spice. A \
             dataset with `mysql_replication_initial_snapshot: disabled` or acceleration \
             snapshots needs a setting changed for that restart. See: \
             https://spiceai.org/docs/features/cdc/mysql-replication#column-type-changes"
        ),
    }
}

fn value_to_unsigned<T>(value: &Value, target: &str) -> Result<T>
where
    T: TryFrom<u64> + TryFrom<i128> + std::fmt::Debug,
{
    match value {
        Value::UInt(v) => T::try_from(*v).map_err(|_| out_of_range(v, target)),
        Value::Int(v) => u64::try_from(*v)
            .ok()
            .and_then(|unsigned| T::try_from(unsigned).ok())
            .ok_or_else(|| out_of_range(v, target)),
        // BIT(n) values arrive as raw big-endian bytes (up to 8).
        Value::Bytes(bytes) => {
            if bytes.len() > 8 {
                return DecodeSnafu {
                    message: format!("BIT value of {} bytes does not fit u64", bytes.len()),
                }
                .fail();
            }
            let mut acc: u64 = 0;
            for b in bytes {
                acc = (acc << 8) | u64::from(*b);
            }
            T::try_from(acc).map_err(|_| out_of_range(&acc, target))
        }
        Value::Float(_) | Value::Double(_) => {
            exact_integer(value).ok_or_else(|| not_exact(value, target))
        }
        other => DecodeSnafu {
            message: format!("cannot interpret {other:?} as {target}"),
        }
        .fail(),
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "u64/i64 → f64 for FLOAT/DOUBLE dataset columns is inherently lossy for \
              >2^53 values, matching MySQL's own float semantics"
)]
fn value_to_f64(value: &Value) -> Result<f64> {
    match value {
        Value::Float(v) => Ok(f64::from(*v)),
        Value::Double(v) => Ok(*v),
        Value::Int(v) => Ok(*v as f64),
        Value::UInt(v) => Ok(*v as f64),
        Value::Bytes(b) => std::str::from_utf8(b)
            .ok()
            .and_then(|s| s.trim().parse::<f64>().ok())
            .ok_or_else(|| Error::Decode {
                message: format!("cannot parse {:?} as a float", RedactedValue(b.len())),
            }),
        other => DecodeSnafu {
            message: format!("cannot interpret {other:?} as a float"),
        }
        .fail(),
    }
}

/// Days since the Unix epoch, or `None` for `MySQL`'s zero-date sentinel.
fn value_to_date32(value: &Value) -> Result<Option<i32>> {
    match value {
        // 0000-00-00 (or another out-of-range sentinel) yields None from
        // `from_ymd_opt` and coerces to NULL.
        Value::Date(y, m, d, _, _, _, _) => {
            Ok(
                chrono::NaiveDate::from_ymd_opt(i32::from(*y), u32::from(*m), u32::from(*d))
                    .map(days_since_epoch),
            )
        }
        Value::Bytes(b) => {
            let s = std::str::from_utf8(b).map_err(|_| Error::Decode {
                message: "non-UTF-8 bytes for a DATE column".to_string(),
            })?;
            let date = chrono::NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d").map_err(|e| {
                Error::Decode {
                    message: format!("DATE parse of {:?}: {e}", RedactedValue(s.len())),
                }
            })?;
            Ok(Some(days_since_epoch(date)))
        }
        other => DecodeSnafu {
            message: format!("cannot interpret {other:?} as a DATE"),
        }
        .fail(),
    }
}

fn days_since_epoch(date: chrono::NaiveDate) -> i32 {
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap_or_default();
    i32::try_from(date.signed_duration_since(epoch).num_days()).unwrap_or(i32::MAX)
}

fn value_to_time_nanos(value: &Value) -> Result<i64> {
    match value {
        Value::Time(neg, days, h, m, s, micro) => {
            if *neg {
                return DecodeSnafu {
                    message: "negative TIME values cannot be represented as Arrow Time64. \
                              Exclude the column or store the value as seconds."
                        .to_string(),
                }
                .fail();
            }
            let secs = i64::from(*days) * 86_400
                + i64::from(*h) * 3_600
                + i64::from(*m) * 60
                + i64::from(*s);
            Ok(secs * 1_000_000_000 + i64::from(*micro) * 1_000)
        }
        Value::Bytes(b) => {
            use chrono::Timelike;
            let s = std::str::from_utf8(b).map_err(|_| Error::Decode {
                message: "non-UTF-8 bytes for a TIME column".to_string(),
            })?;
            let t = chrono::NaiveTime::parse_from_str(s.trim(), "%H:%M:%S%.f").map_err(|e| {
                Error::Decode {
                    message: format!("TIME parse of {:?}: {e}", RedactedValue(s.len())),
                }
            })?;
            Ok(
                i64::from(t.num_seconds_from_midnight()) * 1_000_000_000
                    + i64::from(t.nanosecond()),
            )
        }
        other => DecodeSnafu {
            message: format!("cannot interpret {other:?} as a TIME"),
        }
        .fail(),
    }
}

/// Microseconds since the Unix epoch, or `None` for the zero-datetime
/// sentinel.
///
/// Accepts the three shapes `MySQL` delivers:
///   - `Value::Date` — DATETIME from the binlog and both DATETIME/TIMESTAMP
///     from the snapshot's binary protocol (TIMESTAMP already rendered in
///     the session time zone, which the snapshot pins to UTC).
///   - `Value::Bytes` of unix seconds (`"1699999999"` / `"1699999999.123456"`)
///     — TIMESTAMP from the binlog, which stores UTC seconds.
///   - `Value::Bytes` of a formatted datetime — defensive fallback.
fn value_to_timestamp_micros(value: &Value) -> Result<Option<i64>> {
    match value {
        Value::Date(year, month, day, hour, minute, second, micros) => {
            let Some(date) = chrono::NaiveDate::from_ymd_opt(
                i32::from(*year),
                u32::from(*month),
                u32::from(*day),
            ) else {
                return Ok(None); // zero-datetime sentinel
            };
            let time = chrono::NaiveTime::from_hms_micro_opt(
                u32::from(*hour),
                u32::from(*minute),
                u32::from(*second),
                *micros,
            )
            .ok_or_else(|| Error::Decode {
                message: format!("invalid time component {hour}:{minute}:{second}.{micros}"),
            })?;
            Ok(Some(date.and_time(time).and_utc().timestamp_micros()))
        }
        Value::Bytes(b) => {
            let s = std::str::from_utf8(b)
                .map_err(|_| Error::Decode {
                    message: "non-UTF-8 bytes for a TIMESTAMP column".to_string(),
                })?
                .trim();
            if s.contains('-') {
                // Formatted datetime fallback.
                let dt = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f").map_err(
                    |e| Error::Decode {
                        message: format!("TIMESTAMP parse of {:?}: {e}", RedactedValue(s.len())),
                    },
                )?;
                return Ok(Some(dt.and_utc().timestamp_micros()));
            }
            // Unix seconds with optional fractional part (binlog TIMESTAMP2).
            let (secs_str, frac_str) = match s.split_once('.') {
                Some((sec, frac)) => (sec, frac),
                None => (s, ""),
            };
            let secs: i64 = secs_str.parse().map_err(|e| Error::Decode {
                message: format!(
                    "TIMESTAMP unix-seconds parse of {:?}: {e}",
                    RedactedValue(s.len())
                ),
            })?;
            if secs == 0 && frac_str.is_empty() {
                // Zero-timestamp sentinel ('0000-00-00 00:00:00' stores as 0).
                return Ok(None);
            }
            let mut micros_frac: i64 = 0;
            if !frac_str.is_empty() {
                let padded = format!("{frac_str:0<6}");
                micros_frac =
                    padded
                        .get(..6)
                        .unwrap_or("0")
                        .parse()
                        .map_err(|e| Error::Decode {
                            message: format!("TIMESTAMP fraction parse '{s}': {e}"),
                        })?;
            }
            let micros = secs
                .checked_mul(1_000_000)
                .and_then(|v| v.checked_add(micros_frac))
                .ok_or_else(|| Error::Decode {
                    message: format!("TIMESTAMP '{s}' overflows microseconds"),
                })?;
            Ok(Some(micros))
        }
        other => DecodeSnafu {
            message: format!("cannot interpret {other:?} as a TIMESTAMP"),
        }
        .fail(),
    }
}

/// Parse a plain decimal string (`-123.45`) into an i128 scaled to the Arrow
/// column's declared scale. Binlog NEWDECIMAL values carry exactly the
/// column's scale, which matches the schema derived from the same column.
fn parse_decimal_to_i128(s: &str, precision: u8, scale: i8) -> Result<i128> {
    let digits = decimal_digits_at_scale(s, precision, scale)?;
    digits.parse::<i128>().map_err(|e| Error::Decode {
        message: format!("decimal '{s}' parse to i128: {e}"),
    })
}

fn parse_decimal_to_i256(s: &str, precision: u8, scale: i8) -> Result<i256> {
    let digits = decimal_digits_at_scale(s, precision, scale)?;
    i256::from_string(&digits).ok_or_else(|| Error::Decode {
        message: format!("decimal '{s}' parse to i256 failed"),
    })
}

/// Rescale a decimal string to `scale` fractional digits and return the
/// combined signed digit string (`-123.4` at scale 2 → `-12340`).
fn decimal_digits_at_scale(s: &str, precision: u8, scale: i8) -> Result<String> {
    let trimmed = s.trim();
    let (sign, rest) = match trimmed.strip_prefix('-') {
        Some(r) => ("-", r),
        None => ("", trimmed.trim_start_matches('+')),
    };
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((i, f)) => (i, f),
        None => (rest, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return DecodeSnafu {
            message: format!("empty decimal value '{s}'"),
        }
        .fail();
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return DecodeSnafu {
            message: format!("non-numeric decimal value {:?}", RedactedValue(s.len())),
        }
        .fail();
    }

    let target_scale = usize::try_from(scale.max(0)).unwrap_or(0);
    if frac_part.len() > target_scale {
        return DecodeSnafu {
            message: format!(
                "decimal value '{s}' has scale {} but dataset schema declares scale {scale}",
                frac_part.len()
            ),
        }
        .fail();
    }
    let mut frac = frac_part.to_string();
    while frac.len() < target_scale {
        frac.push('0');
    }

    let significant = int_part.trim_start_matches('0').len() + frac.len();
    if significant > usize::from(precision) {
        return DecodeSnafu {
            message: format!(
                "decimal value '{s}' exceeds declared precision {precision} (scale {scale})"
            ),
        }
        .fail();
    }

    Ok(format!("{sign}{int_part}{frac}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;

    /// A text value that fails to decode is never quoted in the error: row
    /// values can hold credentials, and binlog decode errors are logged.
    #[test]
    fn decode_errors_never_show_text_values() {
        const FAKE_SECRET: &str = "FAKE-api-key-do-not-log-0000";
        let text = Value::Bytes(FAKE_SECRET.as_bytes().to_vec());
        let errors = [
            value_to_bool(&text).expect_err("not a boolean"),
            value_to_signed::<i64>(&text, "Int64").expect_err("not an integer"),
            value_to_f64(&text).expect_err("not a float"),
            value_to_date32(&text).expect_err("not a date"),
            value_to_time_nanos(&text).expect_err("not a time"),
            value_to_timestamp_micros(&text).expect_err("not a timestamp"),
            value_to_timestamp_micros(&Value::Bytes(b"2026-FAKE-api-key".to_vec()))
                .expect_err("not a formatted timestamp"),
            parse_decimal_to_i128(FAKE_SECRET, 10, 2).expect_err("not a decimal"),
        ];
        for err in errors {
            for rendered in [err.to_string(), format!("{err:?}")] {
                assert!(!rendered.contains("FAKE"), "value leaked: {rendered}");
            }
        }
    }

    fn source_column(name: &str) -> SourceColumn {
        SourceColumn {
            name: name.to_string(),
            column_type: "varchar(255)".to_string(),
            enum_variants: None,
            set_variants: None,
            is_primary_key: false,
        }
    }

    #[test]
    fn an_integer_column_takes_a_float_value_only_when_it_is_exact() {
        assert_eq!(
            value_to_signed::<i32>(&Value::Double(2.0), "Int32").ok(),
            Some(2)
        );
        assert_eq!(
            value_to_signed::<i32>(&Value::Double(-0.0), "Int32").ok(),
            Some(0)
        );
        assert_eq!(
            value_to_signed::<i8>(&Value::Float(-128.0), "Int8").ok(),
            Some(-128)
        );
        assert_eq!(
            value_to_signed::<i64>(&Value::Double(-9_223_372_036_854_775_808.0), "Int64").ok(),
            Some(i64::MIN)
        );
        assert_eq!(
            value_to_unsigned::<u16>(&Value::Double(65_535.0), "UInt16").ok(),
            Some(65_535)
        );
        for refused in [
            Value::Double(1.5),
            Value::Double(f64::NAN),
            Value::Double(f64::INFINITY),
            Value::Double(3e9),
            Value::Double(9_223_372_036_854_775_808.0),
        ] {
            let error = value_to_signed::<i32>(&refused, "Int32")
                .expect_err("a value Int32 cannot hold exactly is refused");
            assert_eq!(
                error.to_string(),
                format!(
                    "binlog decode error: value {refused:?} cannot be stored exactly in dataset \
                     column type Int32, so the change is refused rather than rounded. The source \
                     column's type changed to one this column cannot hold: set `on_schema_change: \
                     sync_all_columns` and restart Spice to register the new type. See: \
                     https://spiceai.org/docs/features/data-acceleration"
                )
            );
        }
        assert_eq!(
            value_to_unsigned::<u32>(&Value::Double(-1.0), "UInt32").ok(),
            None
        );
        assert_eq!(
            value_to_unsigned::<u64>(&Value::Double(9_223_372_036_854_775_808.0), "UInt64").ok(),
            Some(1 << 63)
        );
    }

    /// A value outside its dataset column's type comes from a source column whose
    /// type changed, and the error names the reload that applies the new type.
    #[test]
    fn a_value_outside_its_column_type_names_the_reload() {
        for (column, value, change) in [
            (DataType::Int32, Value::Int(5_000_000_000), "INT to BIGINT"),
            (
                DataType::Int8,
                Value::UInt(200),
                "an UNSIGNED value in a signed column",
            ),
            (
                DataType::UInt32,
                Value::UInt(5_000_000_000),
                "INT UNSIGNED to BIGINT UNSIGNED",
            ),
            (
                DataType::UInt32,
                Value::Int(5_000_000_000),
                "INT UNSIGNED to BIGINT",
            ),
            (
                DataType::UInt32,
                Value::Int(-1),
                "a negative value after INT UNSIGNED to BIGINT",
            ),
        ] {
            let message = FieldBuilder::new(&column)
                .expect("builder")
                .append(&value)
                .expect_err(change)
                .to_string();
            assert!(
                message.contains("the source column's type changed")
                    && message.contains("remove the dataset's acceleration data"),
                "{change}: {message}"
            );
            assert!(!message.contains("UNSIGNED"), "{change}: {message}");
        }
    }

    #[test]
    fn normalizes_enum_index_to_label() {
        let mut col = source_column("size");
        col.enum_variants = Some(Arc::from(vec!["small".to_string(), "medium".to_string()]));
        let normalized = normalize_binlog_value(
            &col,
            BinlogValue::Value(Value::Int(2)),
            TableMapSignedness::Present,
        )
        .expect("valid index");
        assert_eq!(normalized, Value::Bytes(b"medium".to_vec()));

        // Index 0 is MySQL's invalid-enum sentinel — the empty string.
        let sentinel = normalize_binlog_value(
            &col,
            BinlogValue::Value(Value::Int(0)),
            TableMapSignedness::Present,
        )
        .expect("sentinel");
        assert_eq!(sentinel, Value::Bytes(Vec::new()));

        let err = normalize_binlog_value(
            &col,
            BinlogValue::Value(Value::Int(3)),
            TableMapSignedness::Present,
        )
        .expect_err("out of range index must error");
        assert!(err.to_string().contains("out of range"), "got: {err}");
    }

    #[test]
    fn pads_fixed_binary_to_its_declared_width() {
        let normalize = |column_type: &str, bytes: &[u8]| {
            let mut col = source_column("k");
            col.column_type = column_type.to_string();
            normalize_binlog_value(
                &col,
                BinlogValue::Value(Value::Bytes(bytes.to_vec())),
                TableMapSignedness::Present,
            )
            .expect("normalize")
        };
        assert_eq!(
            normalize("binary(4)", &[0, 0, 1]),
            Value::Bytes(vec![0, 0, 1, 0])
        );
        assert_eq!(normalize("BINARY(4)", &[1]), Value::Bytes(vec![1, 0, 0, 0]));
        assert_eq!(normalize("binary(2)", &[1, 2]), Value::Bytes(vec![1, 2]));
        // A variable-width column keeps its own length.
        assert_eq!(normalize("varbinary(4)", &[1]), Value::Bytes(vec![1]));
    }

    #[test]
    fn normalizes_set_bitmask_to_member_list() {
        let mut col = source_column("flags");
        col.set_variants = Some(Arc::from(vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
        ]));
        // bit 0 (a) + bit 2 (c)
        let normalized = normalize_binlog_value(
            &col,
            BinlogValue::Value(Value::Bytes(vec![0b101])),
            TableMapSignedness::Present,
        )
        .expect("valid mask");
        assert_eq!(normalized, Value::Bytes(b"a,c".to_vec()));

        let empty = normalize_binlog_value(
            &col,
            BinlogValue::Value(Value::Bytes(vec![0])),
            TableMapSignedness::Present,
        )
        .expect("empty mask");
        assert_eq!(empty, Value::Bytes(Vec::new()));
    }

    #[test]
    fn bit_bytes_fold_big_endian_into_u64() {
        let mut b = FieldBuilder::new(&DataType::UInt64).expect("builder");
        b.append(&Value::Bytes(vec![0x01, 0x00]))
            .expect("2-byte BIT");
        let arr = b.finish();
        let arr = arr
            .as_any()
            .downcast_ref::<arrow::array::UInt64Array>()
            .expect("u64 array");
        assert_eq!(arr.value(0), 256);
    }

    #[test]
    fn timestamp_accepts_binlog_unix_seconds_and_native_datetime() {
        let mut b =
            FieldBuilder::new(&DataType::Timestamp(TimeUnit::Microsecond, None)).expect("builder");
        // Binlog TIMESTAMP2 form: unix seconds string with fraction.
        b.append(&Value::Bytes(b"1700000000.250000".to_vec()))
            .expect("unix seconds");
        // Snapshot / DATETIME form.
        b.append(&Value::Date(2023, 11, 14, 22, 13, 20, 0))
            .expect("native datetime");
        // Zero-datetime sentinel coerces to NULL.
        b.append(&Value::Date(0, 0, 0, 0, 0, 0, 0))
            .expect("zero date");
        let arr = b.finish();
        let arr = arr
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .expect("ts array");
        assert_eq!(arr.value(0), 1_700_000_000_250_000);
        assert_eq!(arr.value(1), 1_700_000_000_000_000);
        assert!(arr.is_null(2));
    }

    #[test]
    fn date_zero_sentinel_is_null() {
        let mut b = FieldBuilder::new(&DataType::Date32).expect("builder");
        b.append(&Value::Date(2024, 3, 1, 0, 0, 0, 0))
            .expect("date");
        b.append(&Value::Date(0, 0, 0, 0, 0, 0, 0))
            .expect("zero date");
        let arr = b.finish();
        assert!(!arr.is_null(0));
        assert!(arr.is_null(1));
    }

    #[test]
    fn decimal_scales_and_validates() {
        assert_eq!(
            parse_decimal_to_i128("-123.4", 10, 2).expect("parses"),
            -12340
        );
        assert_eq!(parse_decimal_to_i128("0.01", 10, 2).expect("parses"), 1);
        let err = parse_decimal_to_i128("1.234", 10, 2).expect_err("scale overflow");
        assert!(err.to_string().contains("scale"), "got: {err}");
    }

    #[test]
    fn decimal256_handles_wide_values() {
        // 40 significant digits — beyond i128's decimal38 ceiling.
        let wide = "9".repeat(40);
        let v = parse_decimal_to_i256(&wide, 40, 0).expect("parses");
        assert_eq!(v.to_string(), wide);
    }

    #[test]
    fn negative_time_errors() {
        let mut b = FieldBuilder::new(&DataType::Time64(TimeUnit::Nanosecond)).expect("builder");
        let err = b
            .append(&Value::Time(true, 0, 1, 0, 0, 0))
            .expect_err("negative TIME unsupported");
        assert!(err.to_string().contains("negative TIME"), "got: {err}");
    }

    #[test]
    fn signed_mediumint_recovers_its_sign() {
        let mut column = source_column("c_medium");
        column.column_type = "mediumint(9)".to_string();

        // -8000000 reaches us as 2^24 - 8000000, and the boundaries either side
        // of the sign bit must land on MEDIUMINT's declared range.
        for (raw, expected) in [
            (8_777_216, -8_000_000),
            (8_388_608, -8_388_608),
            (16_777_215, -1),
        ] {
            let got = normalize_binlog_value(
                &column,
                BinlogValue::Value(Value::Int(raw)),
                TableMapSignedness::Present,
            )
            .expect("normalizes");
            assert_eq!(got, Value::Int(expected), "raw {raw}");
        }

        // Positives are already correct, and an unsigned column owns the whole
        // 24-bit range — neither may be rewritten.
        let got = normalize_binlog_value(
            &column,
            BinlogValue::Value(Value::Int(8_388_607)),
            TableMapSignedness::Present,
        )
        .expect("normalizes");
        assert_eq!(got, Value::Int(8_388_607));

        column.column_type = "mediumint(8) unsigned".to_string();
        let got = normalize_binlog_value(
            &column,
            BinlogValue::Value(Value::Int(16_777_215)),
            TableMapSignedness::Present,
        )
        .expect("normalizes");
        assert_eq!(got, Value::Int(16_777_215));

        // COLUMN_TYPE casing is not guaranteed. Missing the type would restore
        // the corruption; missing `unsigned` would invent it on a column that
        // legitimately owns the whole 24-bit range.
        column.column_type = "MEDIUMINT(9)".to_string();
        let got = normalize_binlog_value(
            &column,
            BinlogValue::Value(Value::Int(8_777_216)),
            TableMapSignedness::Present,
        )
        .expect("normalizes");
        assert_eq!(got, Value::Int(-8_000_000));

        column.column_type = "MEDIUMINT(8) UNSIGNED".to_string();
        let got = normalize_binlog_value(
            &column,
            BinlogValue::Value(Value::Int(16_777_215)),
            TableMapSignedness::Present,
        )
        .expect("normalizes");
        assert_eq!(got, Value::Int(16_777_215));
    }

    #[test]
    fn an_unsigned_integer_read_as_signed_recovers_its_value() {
        // From a table map without signedness, a value at or above its type's
        // signed maximum can arrive negative.
        let mut column = source_column("c_unsigned");
        let normalize = |column: &SourceColumn, value: Value, signedness| {
            normalize_binlog_value(column, BinlogValue::Value(value), signedness)
                .expect("normalizes")
        };
        for (column_type, raw, expected) in [
            ("tinyint(3) unsigned", -6, 250),
            ("tinyint unsigned", -128, 128),
            ("smallint unsigned", -536, 65_000),
            ("mediumint(8) unsigned", -777_216, 16_000_000),
            ("int(10) unsigned", -294_967_296, 4_000_000_000),
            ("INT UNSIGNED ZEROFILL", -1, 4_294_967_295),
            (
                "bigint(20) unsigned",
                -446_744_073_709_551_616,
                18_000_000_000_000_000_000,
            ),
            ("bigint unsigned", i64::MIN, 9_223_372_036_854_775_808),
        ] {
            column.column_type = column_type.to_string();
            let got = normalize(&column, Value::Int(raw), TableMapSignedness::Absent);
            assert_eq!(got, Value::UInt(expected), "{column_type} raw {raw}");
        }
        column.column_type = "tinyint(3) unsigned".to_string();
        let value = normalize(&column, Value::Int(-6), TableMapSignedness::Absent);
        assert_eq!(value_to_unsigned::<u8>(&value, "UInt8").ok(), Some(250));

        // Unchanged: a table map that marks signedness (its negative values
        // are negative), a signed or non-integer column, a value already
        // read as unsigned or below the signed maximum, and a negative value
        // outside the type's signed range.
        for (column_type, value, signedness) in [
            (
                "tinyint(3) unsigned",
                Value::Int(-6),
                TableMapSignedness::Present,
            ),
            ("int(11)", Value::Int(-5), TableMapSignedness::Absent),
            ("bigint", Value::Int(i64::MIN), TableMapSignedness::Absent),
            (
                "decimal(10,0) unsigned",
                Value::Int(-5),
                TableMapSignedness::Absent,
            ),
            ("int unsigned", Value::Int(5), TableMapSignedness::Absent),
            (
                "bigint unsigned",
                Value::UInt(u64::MAX),
                TableMapSignedness::Absent,
            ),
            (
                "tinyint unsigned",
                Value::Int(-129),
                TableMapSignedness::Absent,
            ),
        ] {
            column.column_type = column_type.to_string();
            let got = normalize(&column, value.clone(), signedness);
            assert_eq!(got, value, "{column_type} {signedness:?}");
        }
    }

    #[test]
    fn pk_change_update_emits_delete_then_update() {
        let mut txn = TransactionBuffer::new();
        // PK is source column 0.
        txn.push_update(
            &[0],
            vec![Value::Int(1), Value::Bytes(b"old".to_vec())],
            vec![Value::Int(2), Value::Bytes(b"new".to_vec())],
        );
        assert_eq!(txn.changes.len(), 2);
        assert_eq!(txn.changes[0].op, ChangeOp::Delete);
        assert_eq!(txn.changes[0].row[0], Value::Int(1));
        assert_eq!(txn.changes[1].op, ChangeOp::Update);
        assert_eq!(txn.changes[1].row[0], Value::Int(2));
    }

    #[test]
    fn same_pk_update_emits_single_update() {
        let mut txn = TransactionBuffer::new();
        txn.push_update(
            &[0],
            vec![Value::Int(1), Value::Bytes(b"old".to_vec())],
            vec![Value::Int(1), Value::Bytes(b"new".to_vec())],
        );
        assert_eq!(txn.changes.len(), 1);
        assert_eq!(txn.changes[0].op, ChangeOp::Update);
    }

    #[test]
    fn builds_change_batch_with_column_remapping() {
        use arrow::datatypes::Field;
        // Dataset declares (name, id) while the source layout is (id, name).
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("id", DataType::Int32, false),
        ]));
        let column_map = vec![1, 0];
        let changes = vec![
            DecodedChange {
                op: ChangeOp::Create,
                row: vec![Value::Int(7), Value::Bytes(b"seven".to_vec())],
            },
            DecodedChange {
                op: ChangeOp::Delete,
                row: vec![Value::Int(8), Value::Bytes(b"eight".to_vec())],
            },
        ];
        let batch = build_change_batch(&schema, &["id".to_string()], &column_map, &changes)
            .expect("batch builds");
        assert_eq!(batch.record.num_rows(), 2);
        assert_eq!(batch.primary_keys(0), vec!["id".to_string()]);
        let data = batch.data_batch();
        let names = data
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8");
        assert_eq!(names.value(0), "seven");
        let ids = data
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .expect("i32");
        assert_eq!(ids.value(0), 7);
        assert_eq!(ids.value(1), 8);
    }

    #[test]
    fn build_change_batch_memory_sized_to_row_count() {
        // Regression guard: the data-struct builders must be sized to the
        // transaction's row count. Default-capacity Arrow builders reserve
        // 1024 elements per column, so a 1-row change on a wide schema both
        // allocated and reported ~100 KB from `get_array_memory_size()`,
        // inflating the Cayenne mem-tier accounting by orders of magnitude.
        use arrow::datatypes::Field;
        let mut fields = vec![Field::new("id", DataType::Int64, false)];
        fields.extend((0..12).map(|i| Field::new(format!("v{i}"), DataType::Int64, true)));
        let schema: SchemaRef = Arc::new(Schema::new(fields));
        let column_map: Vec<usize> = (0..13).collect();
        let changes = vec![DecodedChange {
            op: ChangeOp::Create,
            row: (0..13).map(Value::Int).collect(),
        }];
        let batch = build_change_batch(&schema, &["id".to_string()], &column_map, &changes)
            .expect("batch builds");
        assert_eq!(batch.record.num_rows(), 1);
        let size = batch.record.get_array_memory_size();
        assert!(
            size < 16 * 1024,
            "1-row change batch reports {size} bytes; data builders are likely \
             no longer sized to num_rows (default-capacity Arrow builders \
             reserve 1024 elements per column)"
        );
    }

    #[test]
    fn change_batch_data_fields_are_nullable_whatever_the_dataset_declares() {
        use arrow::datatypes::Field;
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let changes = vec![DecodedChange {
            op: ChangeOp::Update,
            row: vec![Value::Int(1), Value::Bytes(b"one".to_vec())],
        }];
        let batch = build_change_batch(&schema, &["id".to_string()], &[0, 1], &changes)
            .expect("batch builds");
        let data = batch.data_batch();
        assert!(data.schema().fields().iter().all(|f| f.is_nullable()));
    }

    #[test]
    fn truncate_rows_build_as_all_null() {
        use arrow::datatypes::Field;
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let changes = vec![DecodedChange {
            op: ChangeOp::Truncate,
            row: Vec::new(),
        }];
        let batch = build_change_batch(&schema, &["id".to_string()], &[0], &changes)
            .expect("truncate batch builds");
        assert_eq!(batch.record.num_rows(), 1);
        assert!(matches!(batch.op(0), crate::cdc::ChangeOperation::Truncate));
    }
}
