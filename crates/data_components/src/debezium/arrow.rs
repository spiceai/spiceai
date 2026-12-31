/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use super::change_event::Field as ChangeEventField;
use crate::arrow::struct_builder::StructBuilder;
use arrow::{
    array::{
        ArrayBuilder, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
        Decimal256Builder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
        Int64Builder, ListBuilder, PrimitiveBuilder, RecordBatch, StringBuilder, StructArray,
        Time32MillisecondBuilder, Time64MicrosecondBuilder,
    },
    datatypes::{
        ArrowPrimitiveType, ArrowTimestampType, DataType, Field, Fields, Schema, TimeUnit,
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType, i256,
    },
};
use arrow_tools::decimal;
use base64::prelude::*;
use chrono::{DateTime, NaiveTime, Timelike, Utc};
use serde_json::Value as Json;
use snafu::prelude::*;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

pub mod changes;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Missing the parameters map for org.apache.kafka.connect.data.Decimal"))]
    MissingParametersForDecimal,

    #[snafu(display(
        "Missing the `connect.decimal.precision` parameter for org.apache.kafka.connect.data.Decimal"
    ))]
    MissingPrecisionForDecimal,

    #[snafu(display("Unable to parse precision value for decimal: {source}"))]
    UnableToParsePrecision { source: std::num::ParseIntError },

    #[snafu(display("Unable to parse scale value for decimal: {source}"))]
    UnableToParseScale { source: std::num::ParseIntError },

    #[snafu(display("Missing the `scale` parameter for org.apache.kafka.connect.data.Decimal"))]
    MissingScaleForDecimal,

    #[snafu(display("Missing the `items` field for array"))]
    MissingItemsForArray,

    #[snafu(display("Missing the required `field` name"))]
    MissingFieldName,

    /// The row is deliberately not carried or displayed: change events hold
    /// source data (including credentials) that must never reach logs.
    #[snafu(display(
        "Missing the required field '{field_name}' in a change event row. The row's values are not shown. Make the column nullable or resnapshot the source so every change event carries it"
    ))]
    MissingFieldInValue {
        field_name: String,
        value: RowNotShown,
    },

    #[snafu(display(
        "Missing field builder at index {data_struct_field_idx} in struct with schema {schema:?}"
    ))]
    MissingStructBuilder {
        data_struct_field_idx: usize,
        schema: Schema,
    },

    #[snafu(display("Failed to process Debezium data: internal type conversion error"))]
    DowncastBuilder,

    #[snafu(display("Invalid Debezium change event schema: {reason}"))]
    InvalidChangeEventSchema { reason: &'static str },

    #[snafu(display("Failed to decode base64-encoded column value: {source}"))]
    UnableToDecodeBase64 { source: base64::DecodeError },

    #[snafu(display("Decimal value is not 16 bytes. Got: {} bytes", value.len()))]
    Decimal128BytesNot16Bytes { value: Vec<u8> },

    /// A value its column cannot hold. Carries the kind of the value and never
    /// the value itself, so the message is safe to log.
    #[snafu(display("{}", column_type_mismatch_message(column, data_type, *found, *in_array)))]
    ColumnTypeMismatch {
        column: String,
        /// The column's declared type: for a value inside an array, the type
        /// of the whole column.
        data_type: DataType,
        found: UnexpectedValue,
        /// Whether the value is an element of the column's array.
        in_array: bool,
    },

    #[snafu(display(
        "column '{column}' is declared not nullable, but a change event carries null for it. \
        Send a value for the column, or declare the column nullable. \
        See: {INGEST_DOCS}"
    ))]
    NullInRequiredColumn { column: String },

    /// A delete that is applied by primary key does not carry the key.
    #[snafu(display(
        "column '{column}' is a primary key column, but a delete event carries no value for it in `before`. \
        A delete is applied by its primary key, so send every primary key column in `before`. \
        See: {INGEST_DOCS}"
    ))]
    DeleteKeyNotCarried { column: String },

    #[snafu(display(
        "Failed to ingest a change event: the value {value} of column '{column}' is outside the range of its type Timestamp({unit:?}). \
        Declare the column with a coarser time unit, such as `Timestamp(Microsecond, UTC)` for `timestamptz` or `Timestamp(Microsecond)` for `timestamp`. \
        See: https://spiceai.org/docs/components/data-connectors/debezium"
    ))]
    TimestampOutOfRange {
        column: String,
        value: serde_json::Value,
        unit: TimeUnit,
    },

    #[snafu(display(
        "Failed to ingest a change event: the value of column '{column}' is not a timestamp (found {found}). \
        Expected an ISO 8601 string or an integer. \
        See: https://spiceai.org/docs/components/data-connectors/debezium"
    ))]
    InvalidTimestampValue {
        column: String,
        /// The JSON kind of the value, never the value itself.
        found: &'static str,
    },

    #[snafu(display(
        "Failed to ingest a change event: column '{column}' has the Debezium type {semantic_type}, which is not an integer timestamp type. \
        Declare the column with a type that matches its source column. \
        See: https://spiceai.org/docs/components/data-connectors/debezium"
    ))]
    NotATimestamp {
        column: String,
        semantic_type: String,
    },

    #[snafu(display(
        "Failed to ingest a change event: column '{column}' has the Debezium type {semantic_type}, which is not an integer time type. \
        Declare the column with a type that matches its source column. \
        See: https://spiceai.org/docs/components/data-connectors/debezium"
    ))]
    NotATime {
        column: String,
        semantic_type: String,
    },

    #[snafu(display(
        "Failed to ingest a change event: the integer value {value} of column '{column}' has no Debezium timestamp type, so its unit is unknown. \
        Send change events with their schema, or declare the column with the unit of its values, such as `Timestamp(Microsecond)` or `Timestamp(Microsecond, UTC)`. \
        See: https://spiceai.org/docs/components/data-connectors/debezium"
    ))]
    UnknownTimestampUnit {
        column: String,
        value: serde_json::Value,
    },

    #[snafu(display("Data type {data_type} not supported yet"))]
    DataTypeNotSupported { data_type: DataType },

    #[snafu(display("List field {data_type} not supported yet"))]
    ListDataTypeNotSupported { data_type: DataType },

    #[snafu(display("Debezium field type {field_type} not supported yet"))]
    DebeziumFieldNotSupported { field_type: String },

    #[snafu(display("Unable to parse timestamp: {source}"))]
    UnableToParseTimestamp { source: chrono::ParseError },

    #[snafu(display("A deletion change was received without a 'before' field."))]
    DeleteOpWithoutBeforeField,

    #[snafu(display(
        "An update change without primary keys was received without a 'before' field. Configure Debezium to include the full before image for keyless updates."
    ))]
    UpdateOpWithoutBeforeField,

    #[snafu(display("Invalid decimal JSON: {reason}"))]
    InvalidDecimalJson { reason: String },

    #[snafu(display("Overflow during decimal parsing"))]
    VariableScaleDecimalParsingOverflow,

    #[snafu(display("Missing the `scale` parameter for VariableScaleDecimal"))]
    MissingScaleForVariableScaleDecimal,

    #[snafu(display("Missing the `value` parameter for VariableScaleDecimal"))]
    MissingValueForVariableScaleDecimal,

    #[snafu(display("VariableScaleDecimal expects either string or object, got: {actual_type}"))]
    UnsupportedTypeForVariableScaleDecimal { actual_type: String },

    #[snafu(display("scale must be integer"))]
    NonIntegerScaleForVariableScaleDecimal,

    #[snafu(display(
        "Failed to ingest a change event: decimal value {value} is too wide for the column's declared precision {precision}. \
        Widen the column's decimal precision in the source schema, or exclude the column. \
        See: https://spiceai.org/docs/components/data-connectors/debezium"
    ))]
    DecimalPrecisionExceeded { value: i256, precision: u8 },

    #[snafu(display(
        "Failed to ingest a change event: column '{column}' is declared with {scale} digits after the decimal point, but its value has more. \
        Declare the column with the scale of its source column, which is {source_scale}. \
        See: https://spiceai.org/docs/components/data-connectors/debezium"
    ))]
    DecimalScaleExceeded {
        column: String,
        scale: i8,
        source_scale: i8,
    },
}

/// Takes the place of a change event row in an error, keeping none of it.
///
/// Rows hold source data (including credentials) and errors are logged, so an
/// error built from a row (`value: row`) stores and prints nothing of it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RowNotShown;

impl From<serde_json::Value> for RowNotShown {
    fn from(_row: serde_json::Value) -> Self {
        Self
    }
}

impl std::fmt::Debug for RowNotShown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<row not shown>")
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// A stable, payload-free name for this decode failure.
    ///
    /// Log this, never [`Display`], when a change event is skipped: several
    /// variants embed the row or a field value in their message.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::MissingParametersForDecimal => "missing_parameters_for_decimal",
            Self::MissingPrecisionForDecimal => "missing_precision_for_decimal",
            Self::UnableToParsePrecision { .. } => "unable_to_parse_precision",
            Self::UnableToParseScale { .. } => "unable_to_parse_scale",
            Self::MissingScaleForDecimal => "missing_scale_for_decimal",
            Self::MissingItemsForArray => "missing_items_for_array",
            Self::MissingFieldName => "missing_field_name",
            Self::MissingFieldInValue { .. } => "missing_required_field",
            Self::MissingStructBuilder { .. } => "missing_struct_builder",
            Self::DowncastBuilder => "downcast_builder",
            Self::InvalidChangeEventSchema { .. } => "invalid_change_event_schema",
            Self::UnableToDecodeBase64 { .. } => "unable_to_decode_base64",
            Self::Decimal128BytesNot16Bytes { .. } => "decimal128_bytes_not_16_bytes",
            Self::ColumnTypeMismatch { .. } => "column_type_mismatch",
            Self::NullInRequiredColumn { .. } => "null_in_required_column",
            Self::DeleteKeyNotCarried { .. } => "delete_key_not_carried",
            Self::TimestampOutOfRange { .. } => "timestamp_out_of_range",
            Self::InvalidTimestampValue { .. } => "invalid_timestamp_value",
            Self::NotATimestamp { .. } => "not_a_timestamp",
            Self::NotATime { .. } => "not_a_time",
            Self::UnknownTimestampUnit { .. } => "unknown_timestamp_unit",
            Self::DataTypeNotSupported { .. } => "data_type_not_supported",
            Self::ListDataTypeNotSupported { .. } => "list_data_type_not_supported",
            Self::DebeziumFieldNotSupported { .. } => "debezium_field_not_supported",
            Self::UnableToParseTimestamp { .. } => "unable_to_parse_timestamp",
            Self::DeleteOpWithoutBeforeField => "delete_op_without_before_field",
            Self::UpdateOpWithoutBeforeField => "update_op_without_before_field",
            Self::InvalidDecimalJson { .. } => "invalid_decimal_json",
            Self::VariableScaleDecimalParsingOverflow => "variable_scale_decimal_parsing_overflow",
            Self::MissingScaleForVariableScaleDecimal => "missing_scale_for_variable_scale_decimal",
            Self::MissingValueForVariableScaleDecimal => "missing_value_for_variable_scale_decimal",
            Self::UnsupportedTypeForVariableScaleDecimal { .. } => {
                "unsupported_type_for_variable_scale_decimal"
            }
            Self::NonIntegerScaleForVariableScaleDecimal => {
                "non_integer_scale_for_variable_scale_decimal"
            }
            Self::DecimalPrecisionExceeded { .. } => "decimal_precision_exceeded",
            Self::DecimalScaleExceeded { .. } => "decimal_scale_exceeded",
        }
    }

    /// What to log as the cause when a change event is skipped: the
    /// [`kind`](Self::kind), followed for a value its column cannot hold by the
    /// column, its declared type and the kind of value received. Like the kind,
    /// it shows nothing of the row.
    #[must_use]
    pub fn skip_cause(&self) -> Cow<'static, str> {
        match self {
            Self::ColumnTypeMismatch {
                column,
                data_type,
                found,
                in_array,
            } => Cow::Owned(format!(
                "{}: {}",
                self.kind(),
                column_type_mismatch_cause(column, data_type, *found, *in_array)
            )),
            Self::NullInRequiredColumn { column } => Cow::Owned(format!(
                "{}: column '{column}' is declared not nullable, but a change event carries null for it",
                self.kind()
            )),
            Self::DeleteKeyNotCarried { column } => Cow::Owned(format!(
                "{}: column '{column}' is a primary key column, but a delete event carries no value for it in `before`",
                self.kind()
            )),
            _ => Cow::Borrowed(self.kind()),
        }
    }
}

/// Where the JSON form each column type is read from is documented.
const INGEST_DOCS: &str = "https://spiceai.org/docs/features/cdc/debezium-ingest";

/// What a change event carried where its column expects something else: the
/// kind of the value, never the value itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnexpectedValue {
    /// A value of a JSON type the column's type is not read from, named as it
    /// reads in a message: `a string`, `an integer`, `a non-integer number`.
    JsonType(&'static str),
    /// An integer outside the range of the column's integer type.
    IntegerOutOfRange,
    /// An integer that the column's floating-point type cannot hold exactly,
    /// and that is not the digits a float of that type prints as.
    InexactInteger,
    /// A number whose magnitude is beyond the column's floating-point type.
    NumberOutOfRange,
}

/// A column type as `columns[].type` accepts it and `DESCRIBE` prints it.
fn declared_type_name(data_type: &DataType) -> String {
    match data_type {
        DataType::List(item) => format!("List<{}>", declared_type_name(item.data_type())),
        DataType::Time32(unit) => format!("Time32({unit:?})"),
        DataType::Time64(unit) => format!("Time64({unit:?})"),
        other => other.to_string(),
    }
}

/// The type a mismatched value was read as: the column's, or its array's
/// element type for a value inside the array.
fn value_type(data_type: &DataType, in_array: bool) -> &DataType {
    match data_type {
        DataType::List(item) if in_array => item.data_type(),
        other => other,
    }
}

/// The JSON forms a value of `data_type` is read from.
fn expected_json(data_type: &DataType) -> String {
    match data_type {
        DataType::Utf8 => "a JSON string".to_string(),
        DataType::Int16 | DataType::Int32 | DataType::Int64 => format!(
            "a JSON integer within the range of `{}`",
            declared_type_name(data_type)
        ),
        DataType::Float32 | DataType::Float64 => "a JSON number".to_string(),
        DataType::Boolean => "`true` or `false`".to_string(),
        DataType::Decimal128(..) | DataType::Decimal256(..) => {
            "a JSON number, or a decimal as Debezium encodes it (a base64 string, or an object with `scale` and `value`)"
                .to_string()
        }
        DataType::Time32(_) => {
            "a JSON integer of milliseconds since midnight, from 0 to 86399999".to_string()
        }
        DataType::Time64(_) => {
            "a JSON integer of microseconds since midnight, or a time string such as `02:12:51.219026Z`"
                .to_string()
        }
        DataType::Date32 => "a JSON integer of days since 1970-01-01".to_string(),
        DataType::Binary => "a base64-encoded JSON string".to_string(),
        DataType::List(_) => "a JSON array".to_string(),
        other => format!("a value of type `{}`", declared_type_name(other)),
    }
}

/// The cause clause of [`Error::ColumnTypeMismatch`]: the column, its declared
/// type and the kind of value received.
fn column_type_mismatch_cause(
    column: &str,
    data_type: &DataType,
    found: UnexpectedValue,
    in_array: bool,
) -> String {
    let declared = declared_type_name(data_type);
    let read_as = declared_type_name(value_type(data_type, in_array));
    let carried = match found {
        UnexpectedValue::JsonType(kind) => kind.to_string(),
        UnexpectedValue::IntegerOutOfRange => {
            format!("an integer outside the range of `{read_as}`")
        }
        UnexpectedValue::InexactInteger => {
            format!("an integer that `{read_as}` cannot hold exactly")
        }
        UnexpectedValue::NumberOutOfRange => {
            format!("a number outside the range of `{read_as}`")
        }
    };
    let place = if in_array { "in its array" } else { "for it" };
    format!(
        "column '{column}' is declared `{declared}`, but a change event carries {carried} {place}"
    )
}

/// The message of [`Error::ColumnTypeMismatch`]: the cause, then what to send
/// instead. It follows the dataset name in the response to a push.
fn column_type_mismatch_message(
    column: &str,
    data_type: &DataType,
    found: UnexpectedValue,
    in_array: bool,
) -> String {
    let cause = column_type_mismatch_cause(column, data_type, found, in_array);
    let expected = expected_json(value_type(data_type, in_array));
    let place = if in_array {
        " in every element of the array"
    } else {
        ""
    };
    format!(
        "{cause}. Send {expected}{place}, or declare the column with the type of the values the source sends. See: {INGEST_DOCS}"
    )
}

pub fn convert_fields_to_arrow_schema(fields: Vec<&ChangeEventField>) -> Result<Schema> {
    let arrow_fields = fields
        .into_iter()
        .map(convert_to_arrow_field)
        .collect::<Result<Vec<Field>>>()?;

    Ok(Schema::new(arrow_fields))
}

pub fn to_record_batch(values: Vec<serde_json::Value>, schema: &Schema) -> Result<RecordBatch> {
    Ok(to_struct_array(values, schema)?.into())
}

pub fn to_struct_array(values: Vec<serde_json::Value>, schema: &Schema) -> Result<StructArray> {
    let mut struct_builder = StructBuilder::from_fields(schema.fields().clone(), values.len());

    for value in values {
        append_value_to_struct_builder(value, &mut struct_builder, &[])?;
    }

    Ok(struct_builder.finish())
}

/// What an event's row schema says about the source field of each column in
/// `fields` whose reading depends on it, looked up by name; `None` for every
/// other column and for a column the schema does not describe. Debezium lists
/// the row's fields in table order, so the same position is tried first.
///
/// - A date, timestamp or time column, or a list of them: the Debezium semantic type
///   of its source field, or of that array's elements, in `row_fields`, the
///   schema's `after` struct.
/// - A decimal column, or a list of them: the scale of the same source field,
///   which is not in the value itself, or its Connect type when a string from
///   it is text ([`is_decimal_text`]).
/// - A float column, or a list of floats: the Connect type of a source field
///   that is known to carry no float for it ([`source_type_that_is_no_float`]),
///   so [`append_float`] reads no string of it. A float is read from either
///   image of an event, so the field is looked up in `row_fields` and in
///   `before_fields`, the schema's `before` struct, and either one saying so
///   is enough.
pub(crate) fn column_source_types<'a>(
    fields: &Fields,
    row_fields: Option<&'a [ChangeEventField]>,
    before_fields: Option<&'a [ChangeEventField]>,
) -> Vec<Option<&'a str>> {
    if row_fields.is_none() && before_fields.is_none() {
        return Vec::new();
    }
    let source_field = |image: &'a [ChangeEventField], idx: usize, field: &Field| {
        let name = Some(field.name().as_str());
        image
            .get(idx)
            .filter(|f| f.field.as_deref() == name)
            .or_else(|| image.iter().find(|f| f.field.as_deref() == name))
    };
    fields
        .iter()
        .enumerate()
        .map(|(idx, field)| match field.data_type() {
            data_type if reads_units(data_type) => {
                column_source_type(source_field(row_fields?, idx, field)?, data_type)
            }
            data_type => [row_fields, before_fields]
                .into_iter()
                .flatten()
                .find_map(|image| column_source_type(source_field(image, idx, field)?, data_type)),
        })
        .collect()
}

/// What `source` says about a column of `data_type` that reads its values (see
/// [`column_source_types`]).
fn column_source_type<'a>(source: &'a ChangeEventField, data_type: &DataType) -> Option<&'a str> {
    if !reads_units(data_type) {
        return source_type_that_is_no_float(source, reads_floats(data_type)?);
    }
    match data_type {
        DataType::List(item) => column_source_type(source.items.as_deref()?, item.data_type()),
        DataType::Decimal128(..) | DataType::Decimal256(..) => {
            if is_decimal_text(&source.field_type) {
                return Some(&source.field_type);
            }
            source.parameters.as_ref()?.get("scale").map(String::as_str)
        }
        _ => source.name.as_deref(),
    }
}

/// Whether a string from a source field of this Connect type is text, which
/// Debezium sends for a decimal under `decimal.handling.mode=string` (`1234`)
/// and for a double that is not finite, and not the base64 of a decimal's
/// bytes. `1234` and `Infinity` are base64 too, of other numbers.
fn is_decimal_text(connect_type: &str) -> bool {
    matches!(connect_type, "string" | "float" | "double")
}

/// Whether a column of `data_type` reads numbers that count in a unit the
/// source field's type names (dates, timestamps, times of day and decimals),
/// or a list of them.
fn reads_units(data_type: &DataType) -> bool {
    match data_type {
        DataType::Date32
        | DataType::Timestamp(..)
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..) => true,
        DataType::List(item) => reads_units(item.data_type()),
        _ => false,
    }
}

/// Whether a column of `data_type` reads floats: `Some(false)` for a float
/// column, `Some(true)` for a list whose elements are floats.
fn reads_floats(data_type: &DataType) -> Option<bool> {
    match data_type {
        DataType::Float32 | DataType::Float64 => Some(false),
        DataType::List(item)
            if matches!(item.data_type(), DataType::Float32 | DataType::Float64) =>
        {
            Some(true)
        }
        _ => None,
    }
}

/// The Connect type of `source` when a schema that gives a field that type
/// says the field carries no float for a float column or, with `of_elements`,
/// no floats for a list of them.
///
/// A list reads the elements of a source array, so the type of the elements
/// is what counts, and an array that does not describe them says nothing. A
/// source field of any other Connect type, `float` and `double` included, is
/// no array and has no elements.
fn source_type_that_is_no_float(source: &ChangeEventField, of_elements: bool) -> Option<&str> {
    if !of_elements {
        return connect_type_that_is_no_float(source);
    }
    match source.field_type.as_str() {
        "array" => connect_type_that_is_no_float(source.items.as_deref()?),
        scalar @ ("float" | "double") => Some(scalar),
        _ => connect_type_that_is_no_float(source),
    }
}

/// The Connect type of `source` when it is one of the types Kafka Connect has
/// besides `float` and `double`. A type spelled any other way says nothing
/// here: the column is then read as it is from an event without a schema.
fn connect_type_that_is_no_float(source: &ChangeEventField) -> Option<&str> {
    let connect_type = source.field_type.as_str();
    matches!(
        connect_type,
        "int8"
            | "int16"
            | "int32"
            | "int64"
            | "boolean"
            | "string"
            | "bytes"
            | "array"
            | "map"
            | "struct"
    )
    .then_some(connect_type)
}

/// The value each column takes in a change event that does not carry it, by
/// column name: the source field of the table's event schema that declares a
/// default for the column. The field is kept with its default because a
/// default is read as a value of that field (see [`column_source_types`]).
pub type ColumnDefaults = HashMap<String, ChangeEventField>;

/// The declared non-null defaults of `fields`, a table's row schema.
///
/// `ALTER TABLE ... ADD COLUMN c ... NOT NULL DEFAULT d` rewrites no row, so a
/// row unchanged since keeps a change event without `c`, while the table's
/// schema, taken from the newest event, requires it. Postgres reads such a row
/// with `d`; replaying its older event uses the same value.
#[must_use]
pub fn column_defaults(fields: &[ChangeEventField]) -> ColumnDefaults {
    fields
        .iter()
        .filter_map(|field| {
            field.default.as_ref().filter(|d| !d.is_null())?;
            Some((field.field.clone()?, field.clone()))
        })
        .collect()
}

/// Appends one row to `builder`. `semantic_types` holds what the event's schema
/// says about the source field of each builder field (see
/// [`column_source_types`]); it is empty for an event without a schema.
pub fn append_value_to_struct_builder(
    value: serde_json::Value,
    builder: &mut StructBuilder,
    semantic_types: &[Option<&str>],
) -> Result<()> {
    append_value_to_struct_builder_with_defaults(
        value,
        builder,
        semantic_types,
        &ColumnDefaults::new(),
    )
}

/// [`append_value_to_struct_builder`], where a required column the event does
/// not carry takes its value from `defaults` (see [`column_defaults`]).
pub fn append_value_to_struct_builder_with_defaults(
    value: serde_json::Value,
    builder: &mut StructBuilder,
    semantic_types: &[Option<&str>],
    defaults: &ColumnDefaults,
) -> Result<()> {
    builder.append(true);
    let null_value = serde_json::Value::Null;
    let mut columns = RowColumns::new(&value);

    for (idx, field) in builder.fields().iter().enumerate() {
        // A column missing from the message predates it (schema evolution):
        // a nullable one is null, and a required one takes its declared default.
        let mut declared_by = None;
        let field_value = match columns.get(field.name()) {
            Some(v) => v,
            None if field.is_nullable() => &null_value,
            None => {
                declared_by = defaults.get(field.name());
                match declared_by.and_then(|source| source.default.as_ref()) {
                    Some(default) => default,
                    None => {
                        return MissingFieldInValueSnafu {
                            field_name: field.name().clone(),
                            value,
                        }
                        .fail();
                    }
                }
            }
        };

        // A default is a value of the field that declares it, so that field
        // says how to read it, as the event's schema does for a value the
        // event carries.
        let semantic_type = declared_by
            .and_then(|source| column_source_type(source, field.data_type()))
            .or_else(|| semantic_types.get(idx).copied().flatten());
        let field_builder = builder.field_builder_array(idx);

        append_field_value_to_builder::<false>(field_value, field, field_builder, semantic_type)?;
    }

    Ok(())
}

/// Finds the columns of a row by name, for names asked for in the table's
/// column order.
///
/// A change event carries its columns in the order of the table, so the column
/// asked for is usually the next one the row has not given yet, which one
/// comparison of names confirms. A column in any other place, and one the row
/// does not carry, is found as [`serde_json::Value::get`] finds it, so every
/// lookup returns what that would.
struct RowColumns<'a> {
    row: &'a Json,
    /// The entries of the row that no lookup has passed yet.
    unread: Option<serde_json::map::Iter<'a>>,
}

impl<'a> RowColumns<'a> {
    fn new(row: &'a Json) -> Self {
        Self {
            row,
            unread: row.as_object().map(serde_json::Map::iter),
        }
    }

    fn get(&mut self, name: &str) -> Option<&'a Json> {
        if let Some(unread) = &mut self.unread {
            for (key, value) in unread {
                if key == name {
                    return Some(value);
                }
            }
            // Every entry has been passed, so the rest are found by name.
            self.unread = None;
        }
        self.row.get(name)
    }
}

/// Checks that `before`, the image of a delete applied by primary key, gives
/// every column of `primary_key` a value. The key is what the delete acts on,
/// so it is never a NULL: that names no row.
///
/// The value is the one `before` carries. A required column that `before`
/// does not carry takes its declared default, as it does in every other
/// event (see [`append_value_to_struct_builder_with_defaults`]): an event from
/// before the column was added to the table carries no value for it, and the
/// rows of that time hold the default.
pub(crate) fn ensure_delete_has_its_key(
    before: &serde_json::Value,
    columns: &Fields,
    primary_key: &[String],
    defaults: &ColumnDefaults,
) -> Result<()> {
    for key in primary_key {
        let takes_its_default = || {
            defaults.contains_key(key)
                && columns
                    .iter()
                    .any(|column| column.name() == key && !column.is_nullable())
        };
        let has_a_value = match before.get(key) {
            Some(value) => !value.is_null(),
            None => takes_its_default(),
        };
        ensure!(has_a_value, DeleteKeyNotCarriedSnafu { column: key });
    }
    Ok(())
}

/// Appends one column value, refusing a value the column cannot hold.
///
/// Each column type is read from the JSON forms Debezium writes it in and from
/// nothing else: a value of another JSON type is an error, never a NULL, since
/// a NULL stored in its place is indistinguishable from one the source sent. A
/// JSON `null` is a NULL, which only a nullable column takes.
///
/// `IN_ARRAY` gives the elements of an array an instance of their own, so that
/// the one for columns has a single caller and is inlined into its row loop.
fn append_field_value_to_builder<const IN_ARRAY: bool>(
    field_value: &serde_json::Value,
    field: &Arc<Field>,
    builder: &mut dyn ArrayBuilder,
    semantic_type: Option<&str>,
) -> Result<()> {
    ensure!(
        field.is_nullable() || !field_value.is_null(),
        NullInRequiredColumnSnafu {
            column: field.name().as_str()
        }
    );
    let mismatch = |found| column_mismatch(field, found, false);

    match field.data_type() {
        DataType::Utf8 => {
            append_string(downcast_builder::<StringBuilder>(builder)?, field_value)
                .map_err(mismatch)?;
        }
        DataType::Int16 => {
            let int_builder = downcast_builder::<Int16Builder>(builder)?;
            append_number(int_builder, field_value, integer_value::<i16>).map_err(mismatch)?;
        }
        DataType::Int32 => {
            let int_builder = downcast_builder::<Int32Builder>(builder)?;
            append_number(int_builder, field_value, integer_value::<i32>).map_err(mismatch)?;
        }
        DataType::Int64 => {
            let int_builder = downcast_builder::<Int64Builder>(builder)?;
            append_number(int_builder, field_value, integer_value::<i64>).map_err(mismatch)?;
        }
        DataType::Float32 => {
            let float_builder = downcast_builder::<Float32Builder>(builder)?;
            append_float(float_builder, field_value, f32_value, semantic_type).map_err(mismatch)?;
        }
        DataType::Float64 => {
            let float_builder = downcast_builder::<Float64Builder>(builder)?;
            append_float(float_builder, field_value, f64_value, semantic_type).map_err(mismatch)?;
        }
        DataType::Boolean => {
            append_boolean(downcast_builder::<BooleanBuilder>(builder)?, field_value)
                .map_err(mismatch)?;
        }
        DataType::Decimal128(..) | DataType::Decimal256(..) => {
            append_decimal(builder, field_value, field, semantic_type, IN_ARRAY)?;
        }
        DataType::Timestamp(unit, _) => {
            let column = field.name().as_str();
            match unit {
                TimeUnit::Second => append_timestamp::<TimestampSecondType>(
                    field_value,
                    column,
                    semantic_type,
                    builder,
                )?,
                TimeUnit::Millisecond => append_timestamp::<TimestampMillisecondType>(
                    field_value,
                    column,
                    semantic_type,
                    builder,
                )?,
                TimeUnit::Microsecond => append_timestamp::<TimestampMicrosecondType>(
                    field_value,
                    column,
                    semantic_type,
                    builder,
                )?,
                TimeUnit::Nanosecond => append_timestamp::<TimestampNanosecondType>(
                    field_value,
                    column,
                    semantic_type,
                    builder,
                )?,
            }
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            append_time32(builder, field_value, field, semantic_type)?;
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let time_builder = downcast_builder::<Time64MicrosecondBuilder>(builder)?;
            if let Json::String(ts) = field_value {
                // ts is in the format "02:12:51.219026Z"
                let parsed_time: NaiveTime = NaiveTime::parse_from_str(ts, "%H:%M:%S%.fZ")
                    .context(UnableToParseTimestampSnafu)?;
                let microseconds: i64 = i64::from(parsed_time.num_seconds_from_midnight())
                    * 1_000_000
                    + i64::from(parsed_time.nanosecond() / 1_000);
                time_builder.append_value(microseconds);
            } else {
                time_builder.append_option(time_of_day(
                    field_value,
                    field,
                    semantic_type,
                    TimeUnit::Microsecond,
                )?);
            }
        }
        DataType::Date32 => {
            if let Some(found) = semantic_type.and_then(time_that_is_no_date)
                && field_value.is_number()
            {
                return Err(mismatch(UnexpectedValue::JsonType(found)));
            }
            let date_builder = downcast_builder::<Date32Builder>(builder)?;
            append_number(date_builder, field_value, integer_value::<i32>).map_err(mismatch)?;
        }
        DataType::List(item) => {
            let elements = match field_value {
                Json::Array(elements) => Some(elements),
                Json::Null => None,
                other => return Err(mismatch(UnexpectedValue::JsonType(json_kind(other)))),
            };
            match item.data_type() {
                DataType::Utf8 => {
                    append_array_value_to_list_builder::<StringBuilder>(
                        elements,
                        field,
                        item,
                        builder,
                        append_string,
                    )?;
                }
                DataType::Boolean => {
                    append_array_value_to_list_builder::<BooleanBuilder>(
                        elements,
                        field,
                        item,
                        builder,
                        append_boolean,
                    )?;
                }
                DataType::Int16 => {
                    append_array_value_to_list_builder::<Int16Builder>(
                        elements,
                        field,
                        item,
                        builder,
                        |int_builder, element| {
                            append_number(int_builder, element, integer_value::<i16>)
                        },
                    )?;
                }
                DataType::Int32 => {
                    append_array_value_to_list_builder::<Int32Builder>(
                        elements,
                        field,
                        item,
                        builder,
                        |int_builder, element| {
                            append_number(int_builder, element, integer_value::<i32>)
                        },
                    )?;
                }
                DataType::Int64 => {
                    append_array_value_to_list_builder::<Int64Builder>(
                        elements,
                        field,
                        item,
                        builder,
                        |int_builder, element| {
                            append_number(int_builder, element, integer_value::<i64>)
                        },
                    )?;
                }
                DataType::Float32 => {
                    append_array_value_to_list_builder::<Float32Builder>(
                        elements,
                        field,
                        item,
                        builder,
                        |float_builder, element| {
                            append_float(float_builder, element, f32_value, semantic_type)
                        },
                    )?;
                }
                DataType::Float64 => {
                    append_array_value_to_list_builder::<Float64Builder>(
                        elements,
                        field,
                        item,
                        builder,
                        |float_builder, element| {
                            append_float(float_builder, element, f64_value, semantic_type)
                        },
                    )?;
                }
                DataType::Date32
                | DataType::Time32(TimeUnit::Millisecond)
                | DataType::Time64(TimeUnit::Microsecond)
                | DataType::Timestamp(..)
                | DataType::Decimal128(..)
                | DataType::Decimal256(..)
                | DataType::Binary => {
                    append_array_of_column_values(elements, field, item, builder, semantic_type)?;
                }
                _ => {
                    ListDataTypeNotSupportedSnafu {
                        data_type: item.data_type().clone(),
                    }
                    .fail()?;
                }
            }
        }
        DataType::Binary => {
            let binary_builder = downcast_builder::<BinaryBuilder>(builder)?;
            match field_value {
                Json::String(encoded) => binary_builder.append_value(
                    BASE64_STANDARD
                        .decode(encoded)
                        .context(UnableToDecodeBase64Snafu)?,
                ),
                Json::Null => binary_builder.append_null(),
                other => return Err(mismatch(UnexpectedValue::JsonType(json_kind(other)))),
            }
        }
        _ => {
            DataTypeNotSupportedSnafu {
                data_type: field.data_type().clone(),
            }
            .fail()?;
        }
    }

    Ok(())
}

/// The error for a value `field` cannot hold; `in_array` when the value is an
/// element of the column's array.
#[cold]
pub(crate) fn column_mismatch(field: &Field, found: UnexpectedValue, in_array: bool) -> Error {
    Error::ColumnTypeMismatch {
        column: field.name().clone(),
        data_type: field.data_type().clone(),
        found,
        in_array,
    }
}

/// Appends a JSON string, or a NULL for a JSON `null`.
fn append_string(builder: &mut StringBuilder, value: &Json) -> Result<(), UnexpectedValue> {
    match value {
        Json::String(text) => builder.append_value(text),
        Json::Null => builder.append_null(),
        other => return Err(UnexpectedValue::JsonType(json_kind(other))),
    }
    Ok(())
}

/// Appends a JSON boolean, or a NULL for a JSON `null`.
fn append_boolean(builder: &mut BooleanBuilder, value: &Json) -> Result<(), UnexpectedValue> {
    match value {
        Json::Bool(flag) => builder.append_value(*flag),
        Json::Null => builder.append_null(),
        other => return Err(UnexpectedValue::JsonType(json_kind(other))),
    }
    Ok(())
}

/// Appends a JSON number as `convert` reads it, or a NULL for a JSON `null`.
fn append_number<T: ArrowPrimitiveType>(
    builder: &mut PrimitiveBuilder<T>,
    value: &Json,
    convert: impl Fn(&serde_json::Number) -> Result<T::Native, UnexpectedValue>,
) -> Result<(), UnexpectedValue> {
    match value {
        Json::Number(number) => builder.append_value(convert(number)?),
        Json::Null => builder.append_null(),
        other => return Err(UnexpectedValue::JsonType(json_kind(other))),
    }
    Ok(())
}

/// The floats that JSON has no number for, each with the string that names it.
///
/// Kafka Connect's JSON converter, which writes Debezium's change events,
/// writes a `float` or `double` that is not finite as one of these strings, and
/// the Avro path names an Avro `float` or `double` the same way
/// ([`non_finite_float_name`]). A float column, or an array of floats, reads
/// exactly these spellings as the value they name. This is the only string a
/// number column reads: every other one is refused like any other mismatch.
const NON_FINITE_FLOATS: [(&str, f32); 3] = [
    ("NaN", f32::NAN),
    ("Infinity", f32::INFINITY),
    ("-Infinity", f32::NEG_INFINITY),
];

/// The float `text` names, when it is one of [`NON_FINITE_FLOATS`].
pub(crate) fn non_finite_float(text: &str) -> Option<f32> {
    NON_FINITE_FLOATS
        .iter()
        .find(|(name, _)| *name == text)
        .map(|(_, value)| *value)
}

/// The string of [`NON_FINITE_FLOATS`] that names `value`, when `value` is not
/// finite.
pub(crate) fn non_finite_float_name(value: f64) -> Option<&'static str> {
    NON_FINITE_FLOATS
        .iter()
        .find(|(_, named)| {
            let named = f64::from(*named);
            named.to_bits() == value.to_bits() || (named.is_nan() && value.is_nan())
        })
        .map(|(name, _)| *name)
}

/// Appends a JSON number as `convert` reads it, one of [`NON_FINITE_FLOATS`] as
/// the float it names, or a NULL for a JSON `null`.
///
/// `not_a_float` is the Connect type the event's schema gives the source field
/// when that is not a float (see [`column_source_types`]). A string from such
/// a field is text or encoded bytes that only spell a float's name, so it is
/// refused like every other string.
fn append_float<T>(
    builder: &mut PrimitiveBuilder<T>,
    value: &Json,
    convert: impl Fn(&serde_json::Number) -> Result<T::Native, UnexpectedValue>,
    not_a_float: Option<&str>,
) -> Result<(), UnexpectedValue>
where
    T: ArrowPrimitiveType,
    T::Native: From<f32>,
{
    match value {
        Json::Number(number) => builder.append_value(convert(number)?),
        Json::Null => builder.append_null(),
        Json::String(text) => match non_finite_float(text).filter(|_| not_a_float.is_none()) {
            Some(non_finite) => builder.append_value(non_finite.into()),
            None => return Err(UnexpectedValue::JsonType(json_kind(value))),
        },
        other => return Err(UnexpectedValue::JsonType(json_kind(other))),
    }
    Ok(())
}

/// `number` as the integer type `I`. A number with a fraction or an exponent
/// is not an integer, whatever its value.
fn integer_value<I: TryFrom<i64>>(number: &serde_json::Number) -> Result<I, UnexpectedValue> {
    match number.as_i64() {
        Some(integer) => I::try_from(integer).map_err(|_| UnexpectedValue::IntegerOutOfRange),
        // An integer above `i64::MAX`, which no integer column holds.
        None if number.is_u64() => Err(UnexpectedValue::IntegerOutOfRange),
        None => Err(UnexpectedValue::JsonType(number_kind(number))),
    }
}

/// The significant bits of `magnitude`: the span from its highest set bit to
/// its lowest. A float holds an integer exactly when this fits its mantissa.
const fn significant_bits(magnitude: u64) -> u32 {
    if magnitude == 0 {
        0
    } else {
        magnitude.bit_width() - magnitude.trailing_zeros()
    }
}

/// The magnitude of `number` when it is written as an integer.
fn integer_magnitude(number: &serde_json::Number) -> Option<u64> {
    number
        .as_i64()
        .map(i64::unsigned_abs)
        .or_else(|| number.as_u64())
}

/// `number` as an `f64`. A number written with a fraction or an exponent is
/// the decimal rendering of a float and takes the nearest `f64`. An integer
/// converts when an `f64` holds it exactly, so the stored value equals the one
/// sent, or when it is the digits that `f64` prints as: JSON writers print a
/// large float as its shortest digits padded with zeros, `1234567890123456800`
/// for 1.2345678901234568e18, and those digits name that float. Any other
/// integer would be stored as a different number, and is refused.
fn f64_value(number: &serde_json::Number) -> Result<f64, UnexpectedValue> {
    let value = number.as_f64().ok_or(UnexpectedValue::NumberOutOfRange)?;
    if let Some(magnitude) = integer_magnitude(number)
        && significant_bits(magnitude) > f64::MANTISSA_DIGITS
        && value.to_string() != number.to_string()
    {
        return Err(UnexpectedValue::InexactInteger);
    }
    Ok(value)
}

/// `number` as an `f32`, by the rules of [`f64_value`] for an `f32`. The
/// digits an `f32` prints as when it is widened to an `f64` name it too: a
/// writer that holds every number as an `f64` prints the `f32` 1e18 as
/// `999999984306749400`. A number whose magnitude is beyond the largest `f32`
/// is refused.
fn f32_value(number: &serde_json::Number) -> Result<f32, UnexpectedValue> {
    let wide = number.as_f64().ok_or(UnexpectedValue::NumberOutOfRange)?;
    #[expect(
        clippy::cast_possible_truncation,
        reason = "rounding to the nearest f32 is the conversion; overflow is checked below"
    )]
    let narrow = wide as f32;
    if !narrow.is_finite() {
        return Err(UnexpectedValue::NumberOutOfRange);
    }
    if let Some(magnitude) = integer_magnitude(number)
        && significant_bits(magnitude) > f32::MANTISSA_DIGITS
    {
        let digits = number.to_string();
        let widened = f64::from(narrow);
        let printed_widened = widened.to_bits() == wide.to_bits() && wide.to_string() == digits;
        if narrow.to_string() != digits && !printed_widened {
            return Err(UnexpectedValue::InexactInteger);
        }
    }
    Ok(narrow)
}

/// Appends one array to the list column `field`, each element through
/// `append`, or a NULL when `elements` is `None`. A `null` element is a NULL
/// only when `item`, the array's element field, is nullable.
fn append_array_value_to_list_builder<T: ArrayBuilder>(
    elements: Option<&Vec<serde_json::Value>>,
    field: &Field,
    item: &Field,
    builder: &mut dyn ArrayBuilder,
    append: impl Fn(&mut T, &serde_json::Value) -> Result<(), UnexpectedValue>,
) -> Result<()> {
    let list_builder = downcast_builder::<ListBuilder<Box<dyn ArrayBuilder>>>(builder)?;
    let Some(elements) = elements else {
        list_builder.append_null();
        return Ok(());
    };

    let val_builder = downcast_builder::<T>(list_builder.values())?;

    for element in elements {
        if element.is_null() && !item.is_nullable() {
            return Err(column_mismatch(
                field,
                UnexpectedValue::JsonType(json_kind(element)),
                true,
            ));
        }
        append(val_builder, element).map_err(|found| column_mismatch(field, found, true))?;
    }

    list_builder.append(true);

    Ok(())
}

/// Appends one array to the list column `field`, each element as a column of
/// the element's type reads it, or a NULL when `elements` is `None`.
fn append_array_of_column_values(
    elements: Option<&Vec<Json>>,
    field: &Field,
    item: &Field,
    builder: &mut dyn ArrayBuilder,
    semantic_type: Option<&str>,
) -> Result<()> {
    let list_builder = downcast_builder::<ListBuilder<Box<dyn ArrayBuilder>>>(builder)?;
    let Some(elements) = elements else {
        list_builder.append_null();
        return Ok(());
    };

    // Named as the column, so that an error about an element names the column.
    let element_field = Arc::new(item.clone().with_name(field.name()));
    for element in elements {
        append_field_value_to_builder::<true>(
            element,
            &element_field,
            list_builder.values(),
            semantic_type,
        )
        .map_err(|err| match err {
            Error::ColumnTypeMismatch { found, .. } => column_mismatch(field, found, true),
            Error::NullInRequiredColumn { .. } => {
                column_mismatch(field, UnexpectedValue::JsonType(json_kind(element)), true)
            }
            other => other,
        })?;
    }
    list_builder.append(true);
    Ok(())
}

/// Appends a decimal, read at the scale its source field declares
/// (`source_scale`): a base64 string does not carry one. A string from a source
/// field of text is refused. A string with more
/// digits than the column's scale holds is refused, since two keys that differ
/// in those digits would become one. So is any other form in an array
/// (`exact`).
#[inline(never)]
fn append_decimal(
    builder: &mut dyn ArrayBuilder,
    value: &Json,
    field: &Field,
    source_scale: Option<&str>,
    exact: bool,
) -> Result<()> {
    let (DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale)) =
        field.data_type()
    else {
        return DataTypeNotSupportedSnafu {
            data_type: field.data_type().clone(),
        }
        .fail();
    };
    // A decimal is read from a number, a base64 string or a `{scale, value}`
    // object; the decimal parser reports a malformed one.
    if matches!(value, Json::Bool(_) | Json::Array(_)) {
        let found = UnexpectedValue::JsonType(json_kind(value));
        return Err(column_mismatch(field, found, false));
    }
    let wide = |value: &Json| {
        decimal::convert_json_to_decimal256(value, *precision, *scale).map_err(|err| match err {
            decimal::Error::InexactScale { src_scale, .. } => Error::DecimalScaleExceeded {
                column: field.name().clone(),
                scale: *scale,
                source_scale: src_scale,
            },
            other => decimal_error(other),
        })
    };

    let mut at_source_scale = None;
    if let (Json::String(unscaled), Some(source_scale)) = (value, source_scale) {
        if is_decimal_text(source_scale) {
            let found = UnexpectedValue::JsonType(json_kind(value));
            return Err(column_mismatch(field, found, false));
        }
        let source_scale: i8 = source_scale.parse().context(UnableToParseScaleSnafu)?;
        if source_scale != *scale {
            at_source_scale = Some(serde_json::json!({ "scale": source_scale, "value": unscaled }));
        }
    }
    let exact =
        at_source_scale.is_some() || exact && matches!(value, Json::Object(_) | Json::Number(_));
    let value = at_source_scale.as_ref().unwrap_or(value);

    if matches!(field.data_type(), DataType::Decimal256(..)) {
        downcast_builder::<Decimal256Builder>(builder)?.append_option(wide(value)?);
        return Ok(());
    }
    let value = if exact {
        // The source may write more than the 16 bytes of a `Decimal128` for a
        // value that fits one at the column's scale.
        wide(value)?
            .map(|value| {
                value
                    .to_i128()
                    .context(VariableScaleDecimalParsingOverflowSnafu)
            })
            .transpose()?
    } else {
        convert_json_to_decimal(value, *precision, *scale)?
    };
    downcast_builder::<Decimal128Builder>(builder)?.append_option(value);
    Ok(())
}

const MILLIS_PER_DAY: i32 = 86_400_000;

/// Appends a time of day in milliseconds, refusing one outside the day.
#[inline(never)]
fn append_time32(
    builder: &mut dyn ArrayBuilder,
    value: &Json,
    field: &Field,
    semantic_type: Option<&str>,
) -> Result<()> {
    let millis = time_of_day(value, field, semantic_type, TimeUnit::Millisecond)?
        .map(|millis| {
            i32::try_from(millis)
                .ok()
                .filter(|millis| (0..MILLIS_PER_DAY).contains(millis))
                .ok_or_else(|| column_mismatch(field, UnexpectedValue::IntegerOutOfRange, false))
        })
        .transpose()?;
    downcast_builder::<Time32MillisecondBuilder>(builder)?.append_option(millis);
    Ok(())
}

/// Reads an integer time of day in `unit`, from the unit its Debezium type
/// (`semantic_type`) names. An integer without one is already in `unit`.
fn time_of_day(
    value: &Json,
    field: &Field,
    semantic_type: Option<&str>,
    unit: TimeUnit,
) -> Result<Option<i64>> {
    let mismatch = |found| column_mismatch(field, found, false);
    let number = match value {
        Json::Null => return Ok(None),
        Json::Number(number) => number,
        other => return Err(mismatch(UnexpectedValue::JsonType(json_kind(other)))),
    };
    let source_unit = match semantic_type {
        None => unit,
        Some("io.debezium.time.Time" | "org.apache.kafka.connect.data.Time") => {
            TimeUnit::Millisecond
        }
        Some("io.debezium.time.MicroTime") => TimeUnit::Microsecond,
        Some("io.debezium.time.NanoTime") => TimeUnit::Nanosecond,
        Some(semantic_type) => {
            return NotATimeSnafu {
                column: field.name(),
                semantic_type,
            }
            .fail();
        }
    };
    let number = integer_value::<i64>(number).map_err(mismatch)?;
    convert_time_unit(number, source_unit, unit)
        .map(Some)
        .ok_or_else(|| mismatch(UnexpectedValue::IntegerOutOfRange))
}

/// Appends a Debezium timestamp value to a `T` builder.
///
/// A string is an ISO 8601 instant (`io.debezium.time.ZonedTimestamp`, always
/// in UTC). An integer counts from the Unix epoch in the unit its Debezium
/// semantic type (`semantic_type`) names, and is rejected when that type is not
/// a timestamp. An integer without a semantic type is read in the column's unit
/// for millisecond and microsecond columns, which keeps schemaless events
/// loading into those columns, and is rejected for second and nanosecond
/// columns.
fn append_timestamp<T: ArrowTimestampType>(
    value: &Json,
    column: &str,
    semantic_type: Option<&str>,
    builder: &mut dyn ArrayBuilder,
) -> Result<()> {
    let invalid = || InvalidTimestampValueSnafu {
        column,
        found: json_kind(value),
    };
    let converted = match value {
        Json::Null => None,
        Json::String(ts) => {
            let ts: DateTime<Utc> = ts.parse().ok().with_context(invalid)?;
            Some(
                T::from_datetime(ts).with_context(|| TimestampOutOfRangeSnafu {
                    column,
                    value: value.clone(),
                    unit: T::UNIT,
                })?,
            )
        }
        Json::Number(n) => {
            let out_of_range = || TimestampOutOfRangeSnafu {
                column,
                value: value.clone(),
                unit: T::UNIT,
            };
            let source_unit = match semantic_type {
                Some(name) => {
                    debezium_timestamp_unit(name).with_context(|| NotATimestampSnafu {
                        column,
                        semantic_type: name,
                    })?
                }
                None if matches!(T::UNIT, TimeUnit::Millisecond | TimeUnit::Microsecond) => T::UNIT,
                None => {
                    return UnknownTimestampUnitSnafu {
                        column,
                        value: value.clone(),
                    }
                    .fail();
                }
            };
            let n = match n.as_i64() {
                Some(n) => n,
                None if n.is_u64() => return out_of_range().fail(),
                None => return invalid().fail(),
            };
            Some(convert_time_unit(n, source_unit, T::UNIT).with_context(out_of_range)?)
        }
        _ => return invalid().fail(),
    };
    downcast_builder::<PrimitiveBuilder<T>>(builder)?.append_option(converted);
    Ok(())
}

/// The kind of a JSON value, for errors that must not show the value itself.
pub(crate) fn json_kind(value: &Json) -> &'static str {
    match value {
        Json::Null => "null",
        Json::Bool(_) => "a boolean",
        Json::Number(n) => number_kind(n),
        Json::String(_) => "a string",
        Json::Array(_) => "an array",
        Json::Object(_) => "an object",
    }
}

/// The kind of a JSON number: one written with a fraction or an exponent is
/// not an integer.
fn number_kind(number: &serde_json::Number) -> &'static str {
    if number.is_f64() {
        "a non-integer number"
    } else {
        "an integer"
    }
}

/// The unit of an integer-encoded Debezium timestamp semantic type.
fn debezium_timestamp_unit(semantic_type: &str) -> Option<TimeUnit> {
    match semantic_type {
        "io.debezium.time.Timestamp" | "org.apache.kafka.connect.data.Timestamp" => {
            Some(TimeUnit::Millisecond)
        }
        "io.debezium.time.MicroTimestamp" => Some(TimeUnit::Microsecond),
        "io.debezium.time.NanoTimestamp" => Some(TimeUnit::Nanosecond),
        _ => None,
    }
}

/// What an integer of this Debezium semantic type is, when it counts a time and
/// not the days of a date.
fn time_that_is_no_date(semantic_type: &str) -> Option<&'static str> {
    match semantic_type {
        "io.debezium.time.Time"
        | "io.debezium.time.MicroTime"
        | "io.debezium.time.NanoTime"
        | "org.apache.kafka.connect.data.Time" => Some("a time of day"),
        _ => debezium_timestamp_unit(semantic_type).map(|_| "a timestamp"),
    }
}

/// Converts a count of time between units, rounding toward negative infinity
/// like `chrono` does, and returning `None` on overflow.
pub(crate) fn convert_time_unit(value: i64, from: TimeUnit, to: TimeUnit) -> Option<i64> {
    const fn exponent(unit: TimeUnit) -> u32 {
        match unit {
            TimeUnit::Second => 0,
            TimeUnit::Millisecond => 3,
            TimeUnit::Microsecond => 6,
            TimeUnit::Nanosecond => 9,
        }
    }
    let (from, to) = (exponent(from), exponent(to));
    if to >= from {
        value.checked_mul(10_i64.pow(to - from))
    } else {
        Some(value.div_euclid(10_i64.pow(from - to)))
    }
}

pub(crate) fn downcast_builder<T: ArrayBuilder>(builder: &mut dyn ArrayBuilder) -> Result<&mut T> {
    let builder = builder
        .as_any_mut()
        .downcast_mut::<T>()
        .context(DowncastBuilderSnafu)?;
    Ok(builder)
}

/// Parse a decimal from a Debezium JSON field value.
/// Delegates to [`arrow_tools::decimal::convert_json_to_decimal`].
pub fn convert_json_to_decimal(v: &Json, precision: u8, target_scale: i8) -> Result<Option<i128>> {
    decimal::convert_json_to_decimal(v, precision, target_scale).map_err(decimal_error)
}

fn decimal_error(err: decimal::Error) -> Error {
    match err {
        decimal::Error::Overflow => Error::VariableScaleDecimalParsingOverflow,
        decimal::Error::Invalid { reason } => Error::InvalidDecimalJson { reason },
        decimal::Error::Base64Decode { source } => Error::UnableToDecodeBase64 { source },
        decimal::Error::BytesLength { value } => Error::Decimal128BytesNot16Bytes { value },
        decimal::Error::MissingScale => Error::MissingScaleForVariableScaleDecimal,
        decimal::Error::NonIntegerScale => Error::NonIntegerScaleForVariableScaleDecimal,
        decimal::Error::MissingValue => Error::MissingValueForVariableScaleDecimal,
        decimal::Error::UnsupportedType { actual_type } => {
            Error::UnsupportedTypeForVariableScaleDecimal {
                actual_type: actual_type.to_string(),
            }
        }
        decimal::Error::PrecisionExceeded { value, precision } => Error::DecimalPrecisionExceeded {
            value: i256::from_i128(value),
            precision,
        },
        decimal::Error::Precision256Exceeded { value, precision } => {
            Error::DecimalPrecisionExceeded { value, precision }
        }
        err @ decimal::Error::InexactScale { .. } => Error::InvalidDecimalJson {
            reason: err.to_string(),
        },
    }
}

fn convert_to_arrow_field(field: &ChangeEventField) -> Result<Field> {
    Ok(Field::new(
        field.field.as_deref().context(MissingFieldNameSnafu)?,
        convert_to_arrow_data_type(field)?,
        field.optional,
    ))
}

fn convert_to_arrow_data_type(field: &ChangeEventField) -> Result<DataType> {
    let data_type = match field.field_type.as_str() {
        "string" => match field.name.as_deref() {
            Some("io.debezium.time.ZonedTime") => DataType::Time64(TimeUnit::Microsecond),
            Some("io.debezium.time.ZonedTimestamp") => {
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            _ => DataType::Utf8,
        },
        "int16" => DataType::Int16,
        "int32" => match field.name.as_deref() {
            Some("io.debezium.time.Date") => DataType::Date32,
            Some("io.debezium.time.Time") => DataType::Time32(TimeUnit::Millisecond),
            Some("io.debezium.time.Timestamp") => DataType::Timestamp(TimeUnit::Millisecond, None),
            _ => DataType::Int32,
        },
        "int64" => match field.name.as_deref() {
            Some("io.debezium.time.MicroTime") => DataType::Time64(TimeUnit::Microsecond),
            Some("io.debezium.time.MicroTimestamp") => {
                DataType::Timestamp(TimeUnit::Microsecond, None)
            }
            _ => DataType::Int64,
        },
        "boolean" => DataType::Boolean,
        "float" => DataType::Float32,
        "double" => DataType::Float64,
        "bytes" => match field.name.as_deref() {
            Some("org.apache.kafka.connect.data.Decimal") => {
                let parameters = field
                    .parameters
                    .as_ref()
                    .context(MissingParametersForDecimalSnafu)?;

                let precision = parameters
                    .get("connect.decimal.precision")
                    .context(MissingPrecisionForDecimalSnafu)?
                    .parse::<u8>()
                    .context(UnableToParsePrecisionSnafu)?;
                let scale = parameters
                    .get("scale")
                    .context(MissingScaleForDecimalSnafu)?
                    .parse::<i8>()
                    .context(UnableToParseScaleSnafu)?;
                if precision <= 38 {
                    DataType::Decimal128(precision, scale)
                } else {
                    DataType::Decimal256(precision, scale)
                }
            }
            _ => DataType::Binary,
        },
        "array" => {
            let items = field.items.as_ref().context(MissingItemsForArraySnafu)?;
            let item_type = convert_to_arrow_data_type(items)?;
            DataType::List(Arc::new(Field::new("item", item_type, items.optional)))
        }
        "struct" => {
            match field.name.as_deref() {
                Some("io.debezium.data.VariableScaleDecimal") => {
                    // Variable length decimals where each value has its own scale.
                    // We picked these numbers to match with oracle and postgres default values.
                    DataType::Decimal128(38, 20)
                }
                _ => DebeziumFieldNotSupportedSnafu {
                    field_type: field.field_type.clone(),
                }
                .fail()?,
            }
        }
        _ => DebeziumFieldNotSupportedSnafu {
            field_type: field.field_type.clone(),
        }
        .fail()?,
    };

    Ok(data_type)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn i128_to_base64(n: i128) -> String {
        let bytes = n.to_be_bytes();
        BASE64_STANDARD.encode(bytes)
    }

    #[test]
    fn test_string_valid_no_scale() {
        let n: i128 = 12_345;
        let input = json!(i128_to_base64(n));
        let result = convert_json_to_decimal(&input, 38, 2);
        assert_eq!(result.ok().flatten(), Some(n));
    }

    #[test]
    fn test_object_valid_same_scale() {
        let n: i128 = 12_345;
        let input = json!({"scale": 2, "value": i128_to_base64(n)});
        let result = convert_json_to_decimal(&input, 38, 2);
        assert_eq!(result.ok().flatten(), Some(12_345));
    }

    #[test]
    fn test_object_rescale_up() {
        let n: i128 = 12345;
        let input = json!({"scale": 2, "value": i128_to_base64(n)});
        let result = convert_json_to_decimal(&input, 38, 4);
        assert_eq!(result.ok().flatten(), Some(1_234_500));
    }

    #[test]
    fn test_object_rescale_down() {
        let n: i128 = 1_234_500;
        let input = json!({"scale": 4, "value": i128_to_base64(n)});
        let result = convert_json_to_decimal(&input, 38, 2);
        assert_eq!(result.ok().flatten(), Some(12_345));
    }

    /// Every `arrow_tools` decimal error must surface as its own Debezium error: the Debezium
    /// message is what a CDC user sees for a malformed decimal value. The `arrow_tools` tests pin
    /// which inputs fail; this pins what each failure says once it reaches the Debezium reader.
    #[test]
    fn decimal_errors_map_to_their_debezium_messages() {
        let one = i128_to_base64(1);
        let seventeen_bytes = BASE64_STANDARD.encode([0_u8; 17]);
        let cases = [
            (
                "target scale below 0",
                json!(one),
                38,
                -1,
                "Invalid decimal JSON: target_scale must be in 0..=38",
            ),
            (
                "target scale above 38",
                json!(one),
                38,
                39,
                "Invalid decimal JSON: target_scale must be in 0..=38",
            ),
            (
                "decimal object without a scale",
                json!({"value": one}),
                38,
                2,
                "Missing the `scale` parameter for VariableScaleDecimal",
            ),
            (
                "decimal object with a non-integer scale",
                json!({"scale": "abc", "value": one}),
                38,
                2,
                "scale must be integer",
            ),
            (
                "decimal object without a value",
                json!({"scale": 2}),
                38,
                2,
                "Missing the `value` parameter for VariableScaleDecimal",
            ),
            (
                "boolean",
                json!(true),
                38,
                2,
                "VariableScaleDecimal expects either string or object, got: boolean",
            ),
            (
                "array",
                json!([1, 2, 3]),
                38,
                2,
                "VariableScaleDecimal expects either string or object, got: array",
            ),
            (
                "source scale 127 cannot be rescaled to 38",
                json!({"scale": 127, "value": one}),
                38,
                38,
                "Overflow during decimal parsing",
            ),
            (
                "value wider than 16 bytes",
                json!(seventeen_bytes),
                38,
                2,
                "Decimal value is not 16 bytes. Got: 17 bytes",
            ),
            (
                "value too wide for the declared precision",
                json!(i128_to_base64(12_345)),
                4,
                2,
                "Failed to ingest a change event: decimal value 12345 is too wide for the column's declared precision 4. Widen the column's decimal precision in the source schema, or exclude the column. See: https://spiceai.org/docs/components/data-connectors/debezium",
            ),
        ];

        for (case, input, precision, target_scale, expected) in cases {
            let err = convert_json_to_decimal(&input, precision, target_scale).expect_err(case);
            assert_eq!(err.to_string(), expected, "{case}");
        }

        // The decoder's own message is not ours to pin; the variant is.
        let err = convert_json_to_decimal(&json!("not base64!"), 38, 2)
            .expect_err("a value that is not base64 must be rejected");
        assert!(
            matches!(err, Error::UnableToDecodeBase64 { .. }),
            "a value that is not base64 must surface as a base64 decode error, got: {err:?}"
        );
    }

    // decimal.handling.mode=double — plain JSON numbers
    #[test]
    fn test_number_integer_value() {
        // 123 with scale 2 → 12300
        let input = json!(123);
        let result = convert_json_to_decimal(&input, 38, 2);
        assert_eq!(result.ok().flatten(), Some(12_300));
    }

    #[test]
    fn test_number_with_fractional_exact_scale() {
        // 123.45 with scale 2 → 12345
        let input = json!(123.45_f64);
        let result = convert_json_to_decimal(&input, 38, 2);
        assert_eq!(result.ok().flatten(), Some(12_345));
    }

    #[test]
    fn test_number_with_fractional_fewer_digits_than_scale() {
        // 123.4 with scale 2 → 12340
        let input = json!(123.4_f64);
        let result = convert_json_to_decimal(&input, 38, 2);
        assert_eq!(result.ok().flatten(), Some(12_340));
    }

    #[test]
    fn test_number_with_fractional_more_digits_than_scale() {
        // 123.456 with scale 2 → 12345 (truncated)
        let input = json!(123.456_f64);
        let result = convert_json_to_decimal(&input, 38, 2);
        assert_eq!(result.ok().flatten(), Some(12_345));
    }

    #[test]
    fn test_number_negative() {
        // -123.45 with scale 2 → -12345
        let input = json!(-123.45_f64);
        let result = convert_json_to_decimal(&input, 38, 2);
        assert_eq!(result.ok().flatten(), Some(-12_345));
    }

    #[test]
    fn test_number_zero() {
        let input = json!(0);
        let result = convert_json_to_decimal(&input, 38, 2);
        assert_eq!(result.ok().flatten(), Some(0));
    }

    #[test]
    fn test_plain_number_is_supported() {
        // A plain JSON number is valid: treat it as the unscaled value and
        // rescale to the target scale.  12345 at scale=2 → 1234500.
        let result = convert_json_to_decimal(&json!(12345_i64), 38, 2);
        assert_eq!(result.expect("number should be valid"), Some(1_234_500));
    }

    /// Decodes `value` into a single `Timestamp(unit, time_zone)` column named
    /// `at`, whose Debezium semantic type is `semantic_type` (`None` for a
    /// schemaless event), and returns the column's raw epoch value.
    fn decode_timestamp(
        value: &Json,
        unit: TimeUnit,
        time_zone: Option<&str>,
        semantic_type: Option<&str>,
    ) -> Result<Option<i64>> {
        use crate::arrow::struct_builder::StructBuilder;
        use arrow::array::{Array, AsArray};
        use arrow::datatypes::Int64Type;

        let data_type = DataType::Timestamp(unit, time_zone.map(Into::into));
        let schema = Schema::new(vec![Field::new("at", data_type.clone(), true)]);
        let semantic_types = [semantic_type];

        let mut builder = StructBuilder::from_fields(schema.fields().clone(), 1);
        append_value_to_struct_builder(json!({ "at": value }), &mut builder, &semantic_types)?;
        let batch: RecordBatch = builder.finish().into();
        assert_eq!(batch.column(0).data_type(), &data_type);
        let raw = arrow::compute::cast(batch.column(0), &DataType::Int64).expect("cast to Int64");
        let raw = raw.as_primitive::<Int64Type>();
        Ok(raw.is_valid(0).then(|| raw.value(0)))
    }

    /// Every Debezium timestamp encoding decodes into every declared timestamp
    /// unit, with or without a time zone. 2026-11-18T21:00:00.123456Z is
    /// `1_795_035_600_123_456` microseconds after the Unix epoch.
    #[test]
    fn timestamps_decode_into_every_declared_unit() {
        const ZONED: Option<&str> = Some("io.debezium.time.ZonedTimestamp");
        const MILLIS: Option<&str> = Some("io.debezium.time.Timestamp");
        const CONNECT_MILLIS: Option<&str> = Some("org.apache.kafka.connect.data.Timestamp");
        const MICROS: Option<&str> = Some("io.debezium.time.MicroTimestamp");
        const NANOS: Option<&str> = Some("io.debezium.time.NanoTimestamp");
        let iso = json!("2026-11-18T21:00:00.123456Z");
        let before_epoch = json!("1969-12-31T23:59:59.999999Z");
        let micros = json!(1_795_035_600_123_456_i64);

        let cases = [
            (
                &iso,
                TimeUnit::Nanosecond,
                Some("UTC"),
                ZONED,
                1_795_035_600_123_456_000,
            ),
            (
                &iso,
                TimeUnit::Nanosecond,
                None,
                ZONED,
                1_795_035_600_123_456_000,
            ),
            (
                &iso,
                TimeUnit::Microsecond,
                Some("UTC"),
                ZONED,
                1_795_035_600_123_456,
            ),
            (
                &iso,
                TimeUnit::Millisecond,
                Some("UTC"),
                ZONED,
                1_795_035_600_123,
            ),
            (&iso, TimeUnit::Second, Some("UTC"), ZONED, 1_795_035_600),
            (&iso, TimeUnit::Second, None, None, 1_795_035_600),
            (
                &json!("2026-11-18T23:00:00+02:00"),
                TimeUnit::Second,
                Some("UTC"),
                ZONED,
                1_795_035_600,
            ),
            // Sub-unit precision rounds toward negative infinity, before the epoch too.
            (
                &before_epoch,
                TimeUnit::Nanosecond,
                Some("UTC"),
                ZONED,
                -1_000,
            ),
            (&before_epoch, TimeUnit::Millisecond, Some("UTC"), ZONED, -1),
            (&before_epoch, TimeUnit::Second, None, ZONED, -1),
            (
                &micros,
                TimeUnit::Nanosecond,
                None,
                MICROS,
                1_795_035_600_123_456_000,
            ),
            (
                &micros,
                TimeUnit::Microsecond,
                None,
                MICROS,
                1_795_035_600_123_456,
            ),
            (
                &micros,
                TimeUnit::Millisecond,
                Some("UTC"),
                MICROS,
                1_795_035_600_123,
            ),
            (&micros, TimeUnit::Second, None, MICROS, 1_795_035_600),
            (&json!(-1), TimeUnit::Millisecond, None, MICROS, -1),
            (&json!(-1), TimeUnit::Nanosecond, None, MICROS, -1_000),
            (
                &json!(1_795_035_600_123_i64),
                TimeUnit::Nanosecond,
                None,
                MILLIS,
                1_795_035_600_123_000_000,
            ),
            (
                &json!(1_795_035_600_123_i64),
                TimeUnit::Microsecond,
                None,
                CONNECT_MILLIS,
                1_795_035_600_123_000,
            ),
            (
                &json!(1_795_035_600_123_456_789_i64),
                TimeUnit::Microsecond,
                None,
                NANOS,
                1_795_035_600_123_456,
            ),
            // Without a semantic type, an integer is in the unit of a millisecond
            // or microsecond column.
            (
                &micros,
                TimeUnit::Microsecond,
                None,
                None,
                1_795_035_600_123_456,
            ),
            (
                &json!(1_795_035_600_123_i64),
                TimeUnit::Millisecond,
                Some("UTC"),
                None,
                1_795_035_600_123,
            ),
        ];

        for (value, unit, time_zone, semantic_type, expected) in cases {
            let case = format!("{value} {semantic_type:?} into Timestamp({unit:?}, {time_zone:?})");
            let decoded = decode_timestamp(value, unit, time_zone, semantic_type)
                .unwrap_or_else(|e| panic!("{case}: {e}"));
            assert_eq!(decoded, Some(expected), "{case}");
        }

        assert_eq!(
            decode_timestamp(&Json::Null, TimeUnit::Nanosecond, Some("UTC"), ZONED)
                .expect("NULL decodes"),
            None
        );
    }

    /// A value the column cannot hold fails the change event and names the
    /// column, instead of loading a NULL or a wrapped value.
    #[test]
    fn timestamps_outside_the_declared_type_fail() {
        const MICROS: Option<&str> = Some("io.debezium.time.MicroTimestamp");
        const DOCS: &str = "See: https://spiceai.org/docs/components/data-connectors/debezium";
        let out_of_range = |value: &str| {
            format!(
                "Failed to ingest a change event: the value {value} of column 'at' is outside the range of its type Timestamp(Nanosecond). Declare the column with a coarser time unit, such as `Timestamp(Microsecond, UTC)` for `timestamptz` or `Timestamp(Microsecond)` for `timestamp`. {DOCS}"
            )
        };
        let not_a_timestamp = |found: &str| {
            format!(
                "Failed to ingest a change event: the value of column 'at' is not a timestamp (found {found}). Expected an ISO 8601 string or an integer. {DOCS}"
            )
        };
        let cases = [
            (
                json!("2262-04-12T00:00:00Z"),
                None,
                out_of_range("\"2262-04-12T00:00:00Z\""),
            ),
            (
                json!(9_300_000_000_000_000_i64),
                MICROS,
                out_of_range("9300000000000000"),
            ),
            (
                json!(u64::MAX),
                MICROS,
                out_of_range("18446744073709551615"),
            ),
            (json!("infinity"), None, not_a_timestamp("a string")),
            (json!(1.5), MICROS, not_a_timestamp("a non-integer number")),
            (json!(true), None, not_a_timestamp("a boolean")),
            // A day count is not an epoch offset in any timestamp unit.
            (
                json!(20_775),
                Some("io.debezium.time.Date"),
                format!(
                    "Failed to ingest a change event: column 'at' has the Debezium type io.debezium.time.Date, which is not an integer timestamp type. Declare the column with a type that matches its source column. {DOCS}"
                ),
            ),
            // Without a semantic type the unit of an integer is unknown, and a
            // nanosecond column rejects it.
            (
                json!(1_795_035_600_123_456_i64),
                None,
                format!(
                    "Failed to ingest a change event: the integer value 1795035600123456 of column 'at' has no Debezium timestamp type, so its unit is unknown. Send change events with their schema, or declare the column with the unit of its values, such as `Timestamp(Microsecond)` or `Timestamp(Microsecond, UTC)`. {DOCS}"
                ),
            ),
        ];

        for (value, semantic_type, expected) in cases {
            let err = decode_timestamp(&value, TimeUnit::Nanosecond, Some("UTC"), semantic_type)
                .expect_err(&format!("{value} must not decode"));
            assert_eq!(err.to_string(), expected, "{value}");
        }

        // A millisecond column reads integers without a semantic type in its own
        // unit, but still rejects a known non-timestamp type.
        let err = decode_timestamp(
            &json!(20_775),
            TimeUnit::Millisecond,
            None,
            Some("io.debezium.time.Date"),
        )
        .expect_err("a day count must not decode into a millisecond column");
        assert!(
            matches!(&err, Error::NotATimestamp { column, semantic_type }
                if column == "at" && semantic_type == "io.debezium.time.Date"),
            "got: {err:?}"
        );
    }

    #[test]
    fn test_append_value_missing_nullable_field_fills_null() {
        use crate::arrow::struct_builder::StructBuilder;
        use arrow::array::Array;

        // Schema with one required and one nullable field
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]);

        let mut builder = StructBuilder::from_fields(schema.fields().clone(), 1);

        // Message is missing the nullable "name" field
        let value = json!({"id": 42});
        let result = append_value_to_struct_builder(value, &mut builder, &[]);
        assert!(
            result.is_ok(),
            "Should succeed when nullable field is missing"
        );

        let struct_array = builder.finish();
        let record_batch: RecordBatch = struct_array.into();
        assert_eq!(record_batch.num_rows(), 1);

        let id_col = record_batch
            .column_by_name("id")
            .expect("id column should exist")
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .expect("id column should be Int32Array");
        assert_eq!(id_col.value(0), 42);

        let name_col = record_batch
            .column_by_name("name")
            .expect("name column should exist")
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("name column should be StringArray");
        assert!(name_col.is_null(0));
    }

    #[test]
    fn test_append_value_missing_required_field_fails() {
        use crate::arrow::struct_builder::StructBuilder;

        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("status", DataType::Utf8, false), // not nullable
        ]);

        let mut builder = StructBuilder::from_fields(schema.fields().clone(), 1);

        // Message is missing the required "status" field
        let value = json!({"id": 42});
        let err = append_value_to_struct_builder(value, &mut builder, &[])
            .expect_err("Should fail when required field is missing");
        assert!(
            matches!(&err, Error::MissingFieldInValue { field_name, .. } if field_name == "status"),
            "the missing non-nullable `status` column must be named, got: {err:?}"
        );
        assert_eq!(err.kind(), "missing_required_field");
        assert!(
            !err.kind().contains("42"),
            "kind must not carry the row or field values, got: {}",
            err.kind()
        );
    }

    /// A change event that fails to decode must never put the row's values in
    /// the error: rows carry source data such as API keys, and stream errors
    /// are logged verbatim. Only the column name may appear.
    #[test]
    fn decode_errors_never_show_row_values() {
        use crate::arrow::struct_builder::StructBuilder;

        const FAKE_SECRET: &str = "FAKE-api-key-do-not-log-0000";
        let schema = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("api_key", DataType::Utf8, false),
            Field::new("ip_allow_list_enabled", DataType::Boolean, false),
        ]);
        let mut builder = StructBuilder::from_fields(schema.fields().clone(), 1);
        let row = json!({"id": "app-1", "api_key": FAKE_SECRET, "api_key_2": FAKE_SECRET});
        let err = append_value_to_struct_builder(row, &mut builder, &[])
            .expect_err("a row without a required column must fail");
        for rendered in [err.to_string(), format!("{err:?}")] {
            assert!(
                !rendered.contains(FAKE_SECRET),
                "row value leaked: {rendered}"
            );
            assert!(rendered.contains("ip_allow_list_enabled"), "{rendered}");
        }

        let err = decode_timestamp(&json!(FAKE_SECRET), TimeUnit::Microsecond, None, None)
            .expect_err("a non-timestamp string must fail");
        for rendered in [err.to_string(), format!("{err:?}")] {
            assert!(
                !rendered.contains(FAKE_SECRET),
                "column value leaked: {rendered}"
            );
        }
        assert!(err.to_string().contains("column 'at'"), "{err}");
    }

    /// Decodes `value` into a single column named `Amount` of `data_type`.
    fn decode_column(data_type: &DataType, nullable: bool, value: &Json) -> Result<RecordBatch> {
        use crate::arrow::struct_builder::StructBuilder;

        let schema = Schema::new(vec![Field::new("Amount", data_type.clone(), nullable)]);
        let mut builder = StructBuilder::from_fields(schema.fields().clone(), 1);
        append_value_to_struct_builder(json!({ "Amount": value }), &mut builder, &[])?;
        Ok(builder.finish().into())
    }

    /// The mismatch `err` reports: the column, its declared type, what the
    /// event carried, and whether that was inside the column's array.
    fn mismatch_of(err: &Error) -> Option<(&str, &DataType, UnexpectedValue, bool)> {
        match err {
            Error::ColumnTypeMismatch {
                column,
                data_type,
                found,
                in_array,
            } => Some((column.as_str(), data_type, *found, *in_array)),
            _ => None,
        }
    }

    fn list_of(item: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("item", item, true)))
    }

    /// Regression test for #17751: a value whose JSON type the column is not
    /// read from was stored as NULL, so an update could erase a stored value.
    /// Every such value is an error that names the column, its declared type
    /// and the kind of value received.
    #[test]
    fn a_value_of_the_wrong_json_type_is_refused() {
        use UnexpectedValue::JsonType;

        let time = DataType::Time64(TimeUnit::Microsecond);
        let decimal = DataType::Decimal128(10, 2);
        let int_list = list_of(DataType::Int32);
        let cases = [
            (DataType::Float64, json!("75.25"), "a string"),
            (DataType::Float64, json!(true), "a boolean"),
            (DataType::Float64, json!([1.5]), "an array"),
            (DataType::Float64, json!({"v": 1.5}), "an object"),
            (DataType::Float32, json!("1.5"), "a string"),
            (DataType::Float32, json!(false), "a boolean"),
            (DataType::Int64, json!("7"), "a string"),
            (DataType::Int64, json!(7.5), "a non-integer number"),
            (DataType::Int64, json!(7.0), "a non-integer number"),
            (DataType::Int64, json!(true), "a boolean"),
            (DataType::Int32, json!("7"), "a string"),
            (DataType::Int32, json!(1e3), "a non-integer number"),
            (DataType::Int16, json!(1.5), "a non-integer number"),
            (DataType::Int16, json!([1]), "an array"),
            (DataType::Utf8, json!(7), "an integer"),
            (DataType::Utf8, json!(7.5), "a non-integer number"),
            (DataType::Utf8, json!(false), "a boolean"),
            (DataType::Utf8, json!({"a": 1}), "an object"),
            (DataType::Utf8, json!(["a"]), "an array"),
            (DataType::Boolean, json!(1), "an integer"),
            (DataType::Boolean, json!("true"), "a string"),
            (DataType::Date32, json!("2026-12-23"), "a string"),
            (DataType::Date32, json!(1.5), "a non-integer number"),
            (time.clone(), json!(true), "a boolean"),
            (time, json!(1.5), "a non-integer number"),
            (DataType::Binary, json!(7), "an integer"),
            (DataType::Binary, json!({"b": "AA=="}), "an object"),
            (decimal.clone(), json!(true), "a boolean"),
            (decimal, json!([1]), "an array"),
            (int_list.clone(), json!("1,2"), "a string"),
            (int_list.clone(), json!(7), "an integer"),
            (int_list, json!({"0": 1}), "an object"),
        ];
        for (data_type, value, found) in cases {
            let err = decode_column(&data_type, true, &value)
                .expect_err("a value of the wrong JSON type must not decode");
            assert_eq!(
                mismatch_of(&err),
                Some(("Amount", &data_type, JsonType(found), false)),
                "{value} into {data_type}: {err:?}"
            );
            assert_eq!(err.kind(), "column_type_mismatch");
        }
    }

    /// A number its column cannot hold is refused instead of being wrapped,
    /// rounded or stored as NULL: an integer outside the column's range, an
    /// integer a float column cannot hold exactly, and a number beyond `Float32`.
    #[test]
    fn a_number_its_column_cannot_hold_is_refused() {
        use UnexpectedValue::{InexactInteger, IntegerOutOfRange, NumberOutOfRange};

        let time = DataType::Time64(TimeUnit::Microsecond);
        let cases = [
            (DataType::Int16, json!(32_768), IntegerOutOfRange),
            (DataType::Int16, json!(-32_769), IntegerOutOfRange),
            (DataType::Int32, json!(2_147_483_648_i64), IntegerOutOfRange),
            (
                DataType::Int32,
                json!(-2_147_483_649_i64),
                IntegerOutOfRange,
            ),
            (
                DataType::Int64,
                json!(9_223_372_036_854_775_808_u64),
                IntegerOutOfRange,
            ),
            (
                DataType::Date32,
                json!(2_147_483_648_i64),
                IntegerOutOfRange,
            ),
            (
                time,
                json!(9_223_372_036_854_775_808_u64),
                IntegerOutOfRange,
            ),
            // 2^53 + 1 and its negation: the first integers an `f64` skips.
            (
                DataType::Float64,
                json!(9_007_199_254_740_993_i64),
                InexactInteger,
            ),
            (
                DataType::Float64,
                json!(-9_007_199_254_740_993_i64),
                InexactInteger,
            ),
            (DataType::Float64, json!(i64::MAX), InexactInteger),
            (DataType::Float64, json!(u64::MAX), InexactInteger),
            // 2^24 + 1: the first integer an `f32` skips.
            (DataType::Float32, json!(16_777_217), InexactInteger),
            (DataType::Float32, json!(-16_777_217), InexactInteger),
            (DataType::Float32, json!(1e39), NumberOutOfRange),
            (DataType::Float32, json!(-1e39), NumberOutOfRange),
        ];
        for (data_type, value, found) in &cases {
            let err = decode_column(data_type, true, value)
                .expect_err("a number the column cannot hold must not decode");
            assert_eq!(
                mismatch_of(&err),
                Some(("Amount", data_type, *found, false)),
                "{value} into {data_type}: {err:?}"
            );
        }
    }

    /// An array element is held to its array's element type like a column
    /// value: no element is stored as NULL, and an integer outside the element
    /// type's range is not wrapped into it (70000 as an `Int16` is 4464).
    #[test]
    fn an_array_element_of_the_wrong_type_is_refused() {
        use UnexpectedValue::{InexactInteger, IntegerOutOfRange, JsonType};

        let cases = [
            (DataType::Utf8, json!(["a", 7]), JsonType("an integer")),
            (DataType::Boolean, json!([true, 0]), JsonType("an integer")),
            (DataType::Int16, json!([1, 70_000]), IntegerOutOfRange),
            (DataType::Int16, json!([1, "2"]), JsonType("a string")),
            (
                DataType::Int32,
                json!([1, 2_147_483_648_i64]),
                IntegerOutOfRange,
            ),
            (DataType::Int32, json!([[1]]), JsonType("an array")),
            (
                DataType::Int64,
                json!([1.5]),
                JsonType("a non-integer number"),
            ),
            (DataType::Float32, json!(["x"]), JsonType("a string")),
            (DataType::Float32, json!([16_777_217]), InexactInteger),
            (DataType::Float64, json!([1.5, true]), JsonType("a boolean")),
        ];
        for (item, value, found) in cases {
            let data_type = list_of(item);
            let err = decode_column(&data_type, true, &value)
                .expect_err("an element of the wrong type must not decode");
            assert_eq!(
                mismatch_of(&err),
                Some(("Amount", &data_type, found, true)),
                "{value} into {data_type}: {err:?}"
            );
        }
    }

    /// Decodes `value`, which its column holds, into a nullable column and
    /// requires that it was stored: an expected `0`, `false` or empty string
    /// is then not met by a NULL.
    fn decode_value(data_type: &DataType, value: &Json) -> RecordBatch {
        use arrow::array::Array;

        let batch = decode_column(data_type, true, value)
            .unwrap_or_else(|err| panic!("{value} into {data_type}: {err}"));
        assert_eq!(batch.num_rows(), 1, "{value} into {data_type}");
        assert!(
            batch.column(0).is_valid(0),
            "{value} into {data_type} was stored as NULL"
        );
        batch
    }

    /// Values of the declared type decode to exactly the value sent. An
    /// integer is a valid value for a float column when the float holds it
    /// exactly, up to 2^53 for `Float64` and 2^24 for `Float32`.
    #[test]
    fn values_of_the_declared_type_decode_exactly() {
        use arrow::array::AsArray;
        use arrow::datatypes::{
            Date32Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
            Time64MicrosecondType,
        };

        let doubles = [
            (json!(75.25), 75.25_f64),
            (json!(75), 75.0),
            (json!(0), 0.0),
            (json!(-0.5), -0.5),
            (json!(9_007_199_254_740_992_i64), 9_007_199_254_740_992.0),
            (json!(-9_007_199_254_740_992_i64), -9_007_199_254_740_992.0),
            (json!(i64::MIN), -9_223_372_036_854_775_808.0),
            (json!(1_u64 << 63), 9_223_372_036_854_775_808.0),
            (json!(1e300), 1e300),
        ];
        for (value, expected) in &doubles {
            let batch = decode_value(&DataType::Float64, value);
            let stored = batch.column(0).as_primitive::<Float64Type>().value(0);
            assert_eq!(
                stored.to_bits(),
                expected.to_bits(),
                "{value} stored {stored}"
            );
        }

        let floats = [
            (json!(1.5), 1.5_f32),
            (json!(0.1), 0.1),
            (json!(7), 7.0),
            (json!(16_777_216), 16_777_216.0),
            (json!(-16_777_216), -16_777_216.0),
            (json!(3.402_823_5e38), f32::MAX),
        ];
        for (value, expected) in &floats {
            let batch = decode_value(&DataType::Float32, value);
            let stored = batch.column(0).as_primitive::<Float32Type>().value(0);
            assert_eq!(
                stored.to_bits(),
                expected.to_bits(),
                "{value} stored {stored}"
            );
        }

        for bound in [i64::MIN, -1, 0, i64::MAX] {
            let batch = decode_value(&DataType::Int64, &json!(bound));
            assert_eq!(batch.column(0).as_primitive::<Int64Type>().value(0), bound);
        }
        for bound in [i32::MIN, 0, i32::MAX] {
            let batch = decode_value(&DataType::Int32, &json!(bound));
            assert_eq!(batch.column(0).as_primitive::<Int32Type>().value(0), bound);
            let batch = decode_value(&DataType::Date32, &json!(bound));
            assert_eq!(batch.column(0).as_primitive::<Date32Type>().value(0), bound);
        }
        for bound in [i16::MIN, 0, i16::MAX] {
            let batch = decode_value(&DataType::Int16, &json!(bound));
            assert_eq!(batch.column(0).as_primitive::<Int16Type>().value(0), bound);
        }

        for text in ["75.25", ""] {
            let batch = decode_value(&DataType::Utf8, &json!(text));
            assert_eq!(batch.column(0).as_string::<i32>().value(0), text);
        }
        for flag in [true, false] {
            let batch = decode_value(&DataType::Boolean, &json!(flag));
            assert_eq!(batch.column(0).as_boolean().value(0), flag);
        }
        let batch = decode_value(&DataType::Binary, &json!("AAEC"));
        assert_eq!(batch.column(0).as_binary::<i32>().value(0), [0_u8, 1, 2]);

        let time = DataType::Time64(TimeUnit::Microsecond);
        for value in [json!(7_971_219_026_i64), json!("02:12:51.219026Z")] {
            let batch = decode_value(&time, &value);
            let stored = batch.column(0).as_primitive::<Time64MicrosecondType>();
            assert_eq!(stored.value(0), 7_971_219_026, "{value}");
        }

        let batch = decode_value(&list_of(DataType::Int16), &json!([1, null, -3]));
        let list = batch.column(0).as_list::<i32>().value(0);
        let elements = list.as_primitive::<Int16Type>();
        assert_eq!(
            elements.iter().collect::<Vec<_>>(),
            [Some(1), None, Some(-3)]
        );
    }

    /// A row's columns are found whatever their order, and whichever of them
    /// the row carries: every lookup returns the value `Value::get` returns.
    #[test]
    fn a_row_gives_each_column_get_would_whatever_the_order() {
        let rows = [
            json!({"a": 1, "b": 2, "c": 3, "d": 4}),
            json!({"d": 4, "c": 3, "b": 2, "a": 1}),
            json!({"b": 2, "d": 4, "a": 1, "c": 3}),
            json!({"a": 1, "x": 9, "b": 2, "y": 8, "c": 3, "z": 7, "d": 4}),
            json!({"a": 1, "c": 3}),
            json!({"c": 3, "a": 1}),
            json!({"x": 9}),
            json!({}),
            json!(null),
            json!(5),
            json!([{"a": 1}]),
            // A key written twice keeps its last value, in its first place.
            serde_json::from_str(r#"{"a": 1, "b": 2, "a": 10, "c": 3, "b": 20}"#)
                .expect("an object with repeated keys"),
        ];
        let orders: [&[&str]; 7] = [
            &["a", "b", "c", "d"],
            &["d", "c", "b", "a"],
            &["c", "a", "d", "b"],
            &["a", "a", "b", "b"],
            &["q", "a", "r", "d"],
            &["d"],
            &[],
        ];
        for row in &rows {
            for order in orders {
                let mut columns = RowColumns::new(row);
                for name in order {
                    let found = columns.get(name);
                    let expected = row.get(name);
                    assert_eq!(found, expected, "{name} of {row} asked in {order:?}");
                    assert_eq!(
                        found.map(std::ptr::from_ref),
                        expected.map(std::ptr::from_ref),
                        "{name} of {row} asked in {order:?}"
                    );
                }
            }
        }
    }

    /// The order of an event's columns does not change the row it decodes to,
    /// and neither does a column the table does not declare.
    #[test]
    fn a_row_decodes_the_same_whatever_the_order_of_its_columns() {
        let fields = Fields::from(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("amount", DataType::Float64, true),
            Field::new("paid", DataType::Boolean, true),
        ]);
        let decode = |text: &str| {
            let row: Json = serde_json::from_str(text).expect("a JSON row");
            let mut builder = StructBuilder::from_fields(fields.clone(), 1);
            append_value_to_struct_builder(row, &mut builder, &[]).expect("the row decodes");
            RecordBatch::from(builder.finish())
        };
        let in_order = decode(r#"{"id": 7, "name": "n", "amount": 1.5, "paid": true}"#);
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(std::slice::from_ref(&in_order))
                .expect("the row formats")
                .to_string(),
            "+----+------+--------+------+\n\
             | id | name | amount | paid |\n\
             +----+------+--------+------+\n\
             | 7  | n    | 1.5    | true |\n\
             +----+------+--------+------+"
        );
        for text in [
            r#"{"paid": true, "amount": 1.5, "name": "n", "id": 7}"#,
            r#"{"name": "n", "id": 7, "paid": true, "amount": 1.5}"#,
            r#"{"extra": [1], "id": 7, "other": null, "name": "n", "amount": 1.5, "last": {}, "paid": true}"#,
            r#"{"id": 1, "name": "n", "amount": 1.5, "paid": true, "id": 7}"#,
        ] {
            assert_eq!(decode(text), in_order, "{text}");
        }
        let without_two = decode(r#"{"paid": true, "id": 7}"#);
        assert_eq!(
            without_two,
            decode(r#"{"id": 7, "name": null, "amount": null, "paid": true}"#)
        );
        assert_eq!(without_two.column(1).null_count(), 1);
        assert_eq!(without_two.column(2).null_count(), 1);
    }

    /// The one string a number column reads: the three that name a float that
    /// is not finite, as Kafka Connect's JSON converter writes them. Everything
    /// about that rule is tested here.
    mod non_finite_floats {
        use super::*;
        use arrow::array::{Array, AsArray};
        use arrow::datatypes::{Float32Type, Float64Type};

        /// The strings, and the bits of the `f64` and `f32` each names. A NaN
        /// is compared as a NaN, since it has many bit patterns.
        const NAMED: [(&str, f64, f32); 3] = [
            ("NaN", f64::NAN, f32::NAN),
            ("Infinity", f64::INFINITY, f32::INFINITY),
            ("-Infinity", f64::NEG_INFINITY, f32::NEG_INFINITY),
        ];

        fn same_f64(stored: f64, expected: f64) -> bool {
            (stored.is_nan() && expected.is_nan()) || stored.to_bits() == expected.to_bits()
        }

        fn same_f32(stored: f32, expected: f32) -> bool {
            (stored.is_nan() && expected.is_nan()) || stored.to_bits() == expected.to_bits()
        }

        /// Regression test for #17751: a `float8` NaN arrives from a real
        /// connector as the string `"NaN"`, and the row must be stored with the
        /// float, never with a NULL and never refused.
        #[test]
        fn each_string_is_stored_as_the_float_it_names() {
            for (name, double, float) in NAMED {
                let batch = decode_value(&DataType::Float64, &json!(name));
                let stored = batch.column(0).as_primitive::<Float64Type>().value(0);
                assert!(same_f64(stored, double), "{name} stored {stored}");

                let batch = decode_value(&DataType::Float32, &json!(name));
                let stored = batch.column(0).as_primitive::<Float32Type>().value(0);
                assert!(same_f32(stored, float), "{name} stored {stored}");
            }
        }

        #[test]
        fn each_string_is_the_float_it_names_inside_an_array() {
            let batch = decode_value(
                &list_of(DataType::Float64),
                &json!(["NaN", 1.5, "Infinity", null, "-Infinity"]),
            );
            let list = batch.column(0).as_list::<i32>().value(0);
            let stored = list.as_primitive::<Float64Type>();
            assert_eq!(stored.len(), 5);
            assert!(stored.value(0).is_nan() && stored.is_valid(0));
            assert_eq!(stored.value(1).to_bits(), 1.5_f64.to_bits());
            assert_eq!(stored.value(2).to_bits(), f64::INFINITY.to_bits());
            assert!(stored.is_null(3));
            assert_eq!(stored.value(4).to_bits(), f64::NEG_INFINITY.to_bits());

            let batch = decode_value(
                &list_of(DataType::Float32),
                &json!(["-Infinity", "NaN", "Infinity"]),
            );
            let list = batch.column(0).as_list::<i32>().value(0);
            let stored = list.as_primitive::<Float32Type>();
            assert_eq!(stored.value(0).to_bits(), f32::NEG_INFINITY.to_bits());
            assert!(stored.value(1).is_nan() && stored.is_valid(1));
            assert_eq!(stored.value(2).to_bits(), f32::INFINITY.to_bits());
        }

        /// Only the exact spellings are read. Another spelling, a padded one or
        /// a number in a string is a string, and is refused as one.
        #[test]
        fn every_other_string_is_refused() {
            let refused = [
                "nan",
                "NAN",
                "Nan",
                "naN",
                "+NaN",
                "-NaN",
                "NaN ",
                " NaN",
                "NaN\n",
                "NaNQ",
                "inf",
                "Inf",
                "INF",
                "-inf",
                "+inf",
                "+Infinity",
                "infinity",
                "-infinity",
                "INFINITY",
                "-INFINITY",
                "Infinity ",
                " Infinity",
                "- Infinity",
                "--Infinity",
                "Infinit",
                "Infinityy",
                "∞",
                "-∞",
                "",
                " ",
                "null",
                "0",
                "1.5",
                "75.25",
                "1e999",
                "-1e999",
                "0x7ff8000000000000",
            ];
            for text in refused {
                for data_type in [DataType::Float64, DataType::Float32] {
                    let err = decode_column(&data_type, true, &json!(text))
                        .expect_err("a string that names no float must not decode");
                    assert_eq!(
                        mismatch_of(&err),
                        Some((
                            "Amount",
                            &data_type,
                            UnexpectedValue::JsonType("a string"),
                            false
                        )),
                        "{text:?} into {data_type}: {err:?}"
                    );
                    let list = list_of(data_type);
                    let err = decode_column(&list, true, &json!([1.5, text]))
                        .expect_err("a string that names no float must not decode in an array");
                    assert_eq!(
                        mismatch_of(&err),
                        Some(("Amount", &list, UnexpectedValue::JsonType("a string"), true)),
                        "{text:?} into {list}: {err:?}"
                    );
                }
            }
        }

        /// The strings name a float only where the column is a float. In an
        /// integer, boolean or date column they are strings; in a string column
        /// they are the text.
        #[test]
        fn the_strings_are_floats_only_in_a_float_column() {
            for (name, _, _) in NAMED {
                for data_type in [
                    DataType::Int16,
                    DataType::Int32,
                    DataType::Int64,
                    DataType::Boolean,
                    DataType::Date32,
                    list_of(DataType::Int64),
                ] {
                    let in_array = matches!(data_type, DataType::List(_));
                    let value = if in_array { json!([name]) } else { json!(name) };
                    let err = decode_column(&data_type, true, &value)
                        .expect_err("the string must not decode into a column that is not a float");
                    assert_eq!(
                        mismatch_of(&err),
                        Some((
                            "Amount",
                            &data_type,
                            UnexpectedValue::JsonType("a string"),
                            in_array
                        )),
                        "{name} into {data_type}: {err:?}"
                    );
                }
                let batch = decode_value(&DataType::Utf8, &json!(name));
                assert_eq!(batch.column(0).as_string::<i32>().value(0), name);
            }
        }

        /// The column `Amount` decoded from `value` with what `source`, the
        /// event schema's description of its source field, says about it. The
        /// row schema is tried with the field in the column's position and
        /// after another field, where it is found by name.
        fn decode_described(
            data_type: &DataType,
            source: &Json,
            value: &Json,
        ) -> Result<RecordBatch> {
            let other = json!({"field": "Other", "type": "string", "optional": true});
            let in_place = decode_with_row_schema(data_type, &json!([source]), value);
            let by_name = decode_with_row_schema(data_type, &json!([other, source]), value);
            assert_eq!(
                in_place.as_ref().map_err(ToString::to_string),
                by_name.as_ref().map_err(ToString::to_string),
                "{value} from {source}"
            );
            in_place
        }

        fn decode_with_row_schema(
            data_type: &DataType,
            row_schema: &Json,
            value: &Json,
        ) -> Result<RecordBatch> {
            use crate::arrow::struct_builder::StructBuilder;

            let row_fields: Vec<ChangeEventField> =
                serde_json::from_value(row_schema.clone()).expect("a row schema");
            let schema = Schema::new(vec![Field::new("Amount", data_type.clone(), true)]);
            let source_types = column_source_types(schema.fields(), Some(&row_fields), None);
            assert_eq!(
                source_types,
                column_source_types(schema.fields(), None, Some(&row_fields)),
                "a float column is described alike by either image's struct"
            );
            let mut builder = StructBuilder::from_fields(schema.fields().clone(), 1);
            append_value_to_struct_builder(
                json!({ "Amount": value }),
                &mut builder,
                &source_types,
            )?;
            Ok(builder.finish().into())
        }

        /// An event schema that says the source field is a float leaves the
        /// strings read. One that says it is anything else refuses them: the
        /// source has text that spells a float's name there, or `Decimal`
        /// bytes whose base64 form is `Infinity`, and no float.
        #[test]
        fn the_strings_are_floats_only_from_a_source_field_that_is_a_float() {
            let double = json!({"field": "Amount", "type": "double", "optional": true});
            let float = json!({"field": "Amount", "type": "float", "optional": true});
            let doubles = json!({"field": "Amount", "type": "array", "optional": true,
                "items": {"type": "double", "optional": true}});
            for (name, as_double, as_float) in NAMED {
                let batch = decode_described(&DataType::Float64, &double, &json!(name))
                    .expect("a double source field carries the string");
                let stored = batch.column(0).as_primitive::<Float64Type>().value(0);
                assert!(same_f64(stored, as_double), "{name} stored {stored}");

                let batch = decode_described(&DataType::Float32, &float, &json!(name))
                    .expect("a float source field carries the string");
                let stored = batch.column(0).as_primitive::<Float32Type>().value(0);
                assert!(same_f32(stored, as_float), "{name} stored {stored}");

                let batch = decode_described(&list_of(DataType::Float64), &doubles, &json!([name]))
                    .expect("an array of doubles carries the string");
                let list = batch.column(0).as_list::<i32>().value(0);
                let stored = list.as_primitive::<Float64Type>().value(0);
                assert!(
                    same_f64(stored, as_double),
                    "{name} stored {stored} in an array"
                );
            }

            let not_floats = [
                json!({"type": "int8", "optional": true}),
                json!({"type": "int16", "optional": true}),
                json!({"type": "int32", "optional": true}),
                json!({"type": "boolean", "optional": true}),
                json!({"type": "map", "optional": true}),
                json!({"type": "struct", "optional": true}),
                json!({"type": "string", "optional": true}),
                json!({"type": "bytes", "optional": true, "version": 1,
                    "name": "org.apache.kafka.connect.data.Decimal", "parameters": {"scale": "2"}}),
                json!({"type": "int64", "optional": true}),
            ];
            for not_float in &not_floats {
                let mut source = not_float.clone();
                source["field"] = json!("Amount");
                let sources = json!({"field": "Amount", "type": "array", "optional": true,
                    "items": not_float});
                for (name, _, _) in NAMED {
                    for data_type in [DataType::Float64, DataType::Float32] {
                        let err = decode_described(&data_type, &source, &json!(name))
                            .expect_err("a source field that is not a float carries no float");
                        assert_eq!(
                            mismatch_of(&err),
                            Some((
                                "Amount",
                                &data_type,
                                UnexpectedValue::JsonType("a string"),
                                false
                            )),
                            "{name} from {not_float} into {data_type}: {err:?}"
                        );

                        let list = list_of(data_type);
                        let err = decode_described(&list, &sources, &json!([1.5, name]))
                            .expect_err("an array of another type carries no float");
                        assert_eq!(
                            mismatch_of(&err),
                            Some(("Amount", &list, UnexpectedValue::JsonType("a string"), true)),
                            "{name} from an array of {not_float} into {list}: {err:?}"
                        );

                        // A source field that is no array, whatever it says of
                        // elements it does not have.
                        let mut contradictory = source.clone();
                        contradictory["items"] = json!({"type": "double", "optional": true});
                        for no_array in [&source, &contradictory] {
                            let err = decode_described(&list, no_array, &json!([1.5, name]))
                                .expect_err("a source field that is no array carries no floats");
                            assert_eq!(
                                mismatch_of(&err),
                                Some((
                                    "Amount",
                                    &list,
                                    UnexpectedValue::JsonType("a string"),
                                    true
                                )),
                                "{name} in an array from {no_array} into {list}: {err:?}"
                            );
                        }
                    }
                }
            }

            // A scalar float is no array of floats either, whatever elements
            // it claims to have.
            for scalar in ["float", "double"] {
                let source = json!({"field": "Amount", "type": scalar, "optional": true});
                let mut with_items = source.clone();
                with_items["items"] = json!({"type": "double", "optional": true});
                for no_array in [&source, &with_items] {
                    for data_type in [DataType::Float64, DataType::Float32] {
                        let list = list_of(data_type);
                        let err = decode_described(&list, no_array, &json!(["NaN"]))
                            .expect_err("a scalar source field carries no array of floats");
                        assert_eq!(
                            mismatch_of(&err),
                            Some(("Amount", &list, UnexpectedValue::JsonType("a string"), true)),
                            "from {no_array} into {list}: {err:?}"
                        );
                    }
                }
            }

            // An array whose elements the schema does not describe says nothing.
            let undescribed = json!({"field": "Amount", "type": "array", "optional": true});
            let list = list_of(DataType::Float64);
            let batch = decode_described(&list, &undescribed, &json!(["NaN"]))
                .expect("an array of undescribed elements is read as one without a schema");
            let stored = batch.column(0).as_list::<i32>().value(0);
            assert!(stored.as_primitive::<Float64Type>().value(0).is_nan());

            // A number from such a field is read by the rules of a float column.
            let integer = json!({"field": "Amount", "type": "int64", "optional": true});
            let batch = decode_described(&DataType::Float64, &integer, &json!(3))
                .expect("an integer the float holds exactly");
            let stored = batch.column(0).as_primitive::<Float64Type>().value(0);
            assert_eq!(stored.to_bits(), 3.0_f64.to_bits());

            // Nor does a type Kafka Connect does not have: a producer that
            // spells its types another way is read as one that sends none.
            for spelling in ["float64", "float32", "number", "DOUBLE", "ARRAY", ""] {
                let source = json!({"field": "Amount", "type": spelling, "optional": true});
                let batch = decode_described(&DataType::Float64, &source, &json!("NaN"))
                    .expect("a type that is not a Connect type says nothing");
                let stored = batch.column(0).as_primitive::<Float64Type>().value(0);
                assert!(stored.is_nan(), "{spelling}");

                let list = list_of(DataType::Float64);
                let batch = decode_described(&list, &source, &json!(["NaN"]))
                    .expect("a type that is not a Connect type says nothing of a list");
                let stored = batch.column(0).as_list::<i32>().value(0);
                assert!(
                    stored.as_primitive::<Float64Type>().value(0).is_nan(),
                    "{spelling} for a list"
                );
            }

            // A schema that does not describe the column says nothing about it.
            let other = json!({"field": "Other", "type": "string", "optional": true});
            let batch = decode_described(&DataType::Float64, &other, &json!("NaN"))
                .expect("the schema does not describe the column");
            assert!(
                batch
                    .column(0)
                    .as_primitive::<Float64Type>()
                    .value(0)
                    .is_nan()
            );
        }

        /// The Avro path writes a float that is not finite as the string a
        /// float column reads back, and writes no string for a finite one.
        #[test]
        fn a_float_is_named_by_the_string_that_reads_back_as_it() {
            for (name, double, float) in NAMED {
                assert_eq!(non_finite_float_name(double), Some(name));
                assert_eq!(non_finite_float_name(f64::from(float)), Some(name));
                let read_back = non_finite_float(name).expect("a named float");
                assert!(same_f32(read_back, float), "{name} read back {read_back}");
            }
            // A NaN with another sign or payload is still a NaN.
            assert_eq!(non_finite_float_name(-f64::NAN), Some("NaN"));
            assert_eq!(
                non_finite_float_name(f64::from_bits(0x7ff0_0000_0000_0001)),
                Some("NaN")
            );
            for finite in [0.0, -0.0, 1.5, f64::MAX, f64::MIN, f64::MIN_POSITIVE] {
                assert_eq!(non_finite_float_name(finite), None, "{finite}");
            }
        }
    }

    /// A `null` element is a NULL only in an array whose elements are
    /// nullable. In an array of required elements it is an error that names
    /// the column, instead of an array that cannot be built.
    #[test]
    fn a_null_element_is_refused_in_an_array_of_required_elements() {
        use arrow::array::AsArray;
        use arrow::datatypes::Int32Type;

        let required = DataType::List(Arc::new(Field::new("item", DataType::Int32, false)));
        let err = decode_column(&required, true, &json!([1, null]))
            .expect_err("null must not decode into a required element");
        assert_eq!(
            mismatch_of(&err),
            Some(("Amount", &required, UnexpectedValue::JsonType("null"), true)),
            "{err:?}"
        );
        assert_eq!(
            err.to_string(),
            "column 'Amount' is declared `List<Int32>`, but a change event carries null in its array. Send a JSON integer within the range of `Int32` in every element of the array, or declare the column with the type of the values the source sends. See: https://spiceai.org/docs/features/cdc/debezium-ingest"
        );

        let batch = decode_value(&required, &json!([1, 2]));
        let list = batch.column(0).as_list::<i32>().value(0);
        let elements = list.as_primitive::<Int32Type>();
        assert_eq!(elements.iter().collect::<Vec<_>>(), [Some(1), Some(2)]);
    }

    /// An integer that is the digits a float prints as is that float. JSON
    /// writers such as `JSON.stringify` and Go's `encoding/json` print a large
    /// float as its shortest digits padded with zeros, which is not the
    /// float's exact integer value but names no other float. An integer that
    /// a float would print differently is still refused.
    #[test]
    fn an_integer_a_float_prints_as_is_a_value_of_a_float_column() {
        use arrow::array::AsArray;
        use arrow::datatypes::{Float32Type, Float64Type};

        let doubles = [
            (
                json!(1_234_567_890_123_456_800_u64),
                1.234_567_890_123_456_8e18_f64,
            ),
            (
                json!(-1_234_567_890_123_456_800_i64),
                -1.234_567_890_123_456_8e18,
            ),
            (json!(9_007_199_254_740_994_i64), 9_007_199_254_740_994.0),
            (json!(1_u64 << 60), 1_152_921_504_606_846_976.0),
        ];
        for (value, expected) in &doubles {
            let batch = decode_value(&DataType::Float64, value);
            let stored = batch.column(0).as_primitive::<Float64Type>().value(0);
            assert_eq!(
                stored.to_bits(),
                expected.to_bits(),
                "{value} stored {stored}"
            );
        }
        let floats = [
            (json!(123_456_790), 1.234_567_9e8_f32),
            (json!(-123_456_790), -1.234_567_9e8),
            (json!(1_u64 << 40), 1_099_511_627_776.0),
            // The `f32` 1e18, widened to an `f64` and printed, as
            // `JSON.stringify(Math.fround(1e18))` prints it.
            (json!(999_999_984_306_749_400_u64), 1e18),
            (json!(-999_999_984_306_749_400_i64), -1e18),
        ];
        for (value, expected) in &floats {
            let batch = decode_value(&DataType::Float32, value);
            let stored = batch.column(0).as_primitive::<Float32Type>().value(0);
            assert_eq!(
                stored.to_bits(),
                expected.to_bits(),
                "{value} stored {stored}"
            );
        }

        // One more than each: the float holds a different number.
        let refused = [
            (DataType::Float64, json!(1_234_567_890_123_456_801_u64)),
            (DataType::Float64, json!(-1_234_567_890_123_456_801_i64)),
            (DataType::Float32, json!(123_456_791)),
            (DataType::Float32, json!(-123_456_791)),
            (DataType::Float32, json!(999_999_984_306_749_401_u64)),
            (DataType::Float32, json!(999_999_984_306_749_500_u64)),
        ];
        for (data_type, value) in &refused {
            let err = decode_column(data_type, true, value)
                .expect_err("an integer the float prints differently must not decode");
            assert_eq!(
                mismatch_of(&err),
                Some(("Amount", data_type, UnexpectedValue::InexactInteger, false)),
                "{value} into {data_type}: {err:?}"
            );
        }
    }

    /// What the exactness rule does not reach: `serde_json` reads an integer
    /// written beyond the 64-bit range as an `f64`, already rounded, so the
    /// decoder sees a number like one written with an exponent. An integer
    /// column refuses it, and a float column stores the nearest float.
    #[test]
    fn an_integer_beyond_64_bits_reaches_the_decoder_as_a_float() {
        use arrow::array::AsArray;
        use arrow::datatypes::Float64Type;

        // 2^64 + 1.
        let beyond: Json = serde_json::from_str("18446744073709551617").expect("a JSON number");
        let err = decode_column(&DataType::Int64, true, &beyond)
            .expect_err("no integer column holds 2^64 + 1");
        assert_eq!(
            mismatch_of(&err),
            Some((
                "Amount",
                &DataType::Int64,
                UnexpectedValue::JsonType("a non-integer number"),
                false
            )),
            "{err:?}"
        );
        let batch = decode_value(&DataType::Float64, &beyond);
        let stored = batch.column(0).as_primitive::<Float64Type>().value(0);
        assert_eq!(stored.to_bits(), 18_446_744_073_709_551_616.0_f64.to_bits());
    }

    /// An explicit JSON `null` is a NULL in a nullable column of every type.
    #[test]
    fn a_json_null_is_null_in_a_nullable_column() {
        use arrow::array::Array;

        for data_type in column_types() {
            let batch = decode_column(&data_type, true, &Json::Null)
                .unwrap_or_else(|err| panic!("null into nullable {data_type}: {err}"));
            assert_eq!(batch.num_rows(), 1, "{data_type}");
            assert!(batch.column(0).is_null(0), "{data_type}");
        }
    }

    /// A JSON `null` for a column declared not nullable is an error that names
    /// the column, for every type, instead of a batch that cannot be built.
    #[test]
    fn a_json_null_is_refused_in_a_required_column() {
        for data_type in column_types() {
            let err = decode_column(&data_type, false, &Json::Null)
                .expect_err("null must not decode into a required column");
            assert!(
                matches!(&err, Error::NullInRequiredColumn { column } if column == "Amount"),
                "{data_type}: {err:?}"
            );
            assert_eq!(err.kind(), "null_in_required_column");
        }
        let err = decode_column(&DataType::Int64, false, &Json::Null).expect_err("null");
        assert_eq!(
            err.to_string(),
            "column 'Amount' is declared not nullable, but a change event carries null for it. Send a value for the column, or declare the column nullable. See: https://spiceai.org/docs/features/cdc/debezium-ingest"
        );
        assert_eq!(
            err.skip_cause(),
            "null_in_required_column: column 'Amount' is declared not nullable, but a change event carries null for it"
        );
    }

    /// One of each column type the decoder reads.
    fn column_types() -> Vec<DataType> {
        vec![
            DataType::Utf8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::Float32,
            DataType::Float64,
            DataType::Boolean,
            DataType::Decimal128(10, 2),
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Time32(TimeUnit::Millisecond),
            DataType::Time64(TimeUnit::Microsecond),
            DataType::Date32,
            DataType::Binary,
            DataType::Decimal256(50, 10),
            list_of(DataType::Utf8),
            list_of(DataType::Int64),
            list_of(DataType::Date32),
            list_of(DataType::Time32(TimeUnit::Millisecond)),
            list_of(DataType::Time64(TimeUnit::Microsecond)),
            list_of(DataType::Timestamp(TimeUnit::Microsecond, None)),
            list_of(DataType::Decimal128(10, 2)),
            list_of(DataType::Decimal256(50, 10)),
            list_of(DataType::Binary),
        ]
    }

    /// The text a user reads when a value does not fit its column: the column,
    /// its declared type as `columns[].type` accepts it, the kind of value
    /// received, what to send instead, and where the forms are documented.
    #[test]
    fn column_type_mismatch_messages_name_the_column_both_types_and_the_fix() {
        use UnexpectedValue::{InexactInteger, IntegerOutOfRange, JsonType, NumberOutOfRange};

        const FIX: &str = "or declare the column with the type of the values the source sends. See: https://spiceai.org/docs/features/cdc/debezium-ingest";
        let time = DataType::Time64(TimeUnit::Microsecond);
        let scores = list_of(DataType::Int16);
        let cases = [
            (
                DataType::Float64,
                JsonType("a string"),
                false,
                "column 'Amount' is declared `Float64`, but a change event carries a string for it. Send a JSON number, ",
            ),
            (
                DataType::Float64,
                InexactInteger,
                false,
                "column 'Amount' is declared `Float64`, but a change event carries an integer that `Float64` cannot hold exactly for it. Send a JSON number, ",
            ),
            (
                DataType::Float32,
                NumberOutOfRange,
                false,
                "column 'Amount' is declared `Float32`, but a change event carries a number outside the range of `Float32` for it. Send a JSON number, ",
            ),
            (
                DataType::Int32,
                IntegerOutOfRange,
                false,
                "column 'Amount' is declared `Int32`, but a change event carries an integer outside the range of `Int32` for it. Send a JSON integer within the range of `Int32`, ",
            ),
            (
                DataType::Int64,
                JsonType("a non-integer number"),
                false,
                "column 'Amount' is declared `Int64`, but a change event carries a non-integer number for it. Send a JSON integer within the range of `Int64`, ",
            ),
            (
                DataType::Utf8,
                JsonType("an integer"),
                false,
                "column 'Amount' is declared `Utf8`, but a change event carries an integer for it. Send a JSON string, ",
            ),
            (
                DataType::Boolean,
                JsonType("an integer"),
                false,
                "column 'Amount' is declared `Boolean`, but a change event carries an integer for it. Send `true` or `false`, ",
            ),
            (
                DataType::Date32,
                JsonType("a string"),
                false,
                "column 'Amount' is declared `Date32`, but a change event carries a string for it. Send a JSON integer of days since 1970-01-01, ",
            ),
            (
                time,
                JsonType("a boolean"),
                false,
                "column 'Amount' is declared `Time64(Microsecond)`, but a change event carries a boolean for it. Send a JSON integer of microseconds since midnight, or a time string such as `02:12:51.219026Z`, ",
            ),
            (
                DataType::Binary,
                JsonType("an integer"),
                false,
                "column 'Amount' is declared `Binary`, but a change event carries an integer for it. Send a base64-encoded JSON string, ",
            ),
            (
                DataType::Decimal128(10, 2),
                JsonType("a boolean"),
                false,
                "column 'Amount' is declared `Decimal128(10, 2)`, but a change event carries a boolean for it. Send a JSON number, or a decimal as Debezium encodes it (a base64 string, or an object with `scale` and `value`), ",
            ),
            (
                scores.clone(),
                JsonType("a string"),
                false,
                "column 'Amount' is declared `List<Int16>`, but a change event carries a string for it. Send a JSON array, ",
            ),
            (
                scores.clone(),
                JsonType("a string"),
                true,
                "column 'Amount' is declared `List<Int16>`, but a change event carries a string in its array. Send a JSON integer within the range of `Int16` in every element of the array, ",
            ),
            (
                scores,
                IntegerOutOfRange,
                true,
                "column 'Amount' is declared `List<Int16>`, but a change event carries an integer outside the range of `Int16` in its array. Send a JSON integer within the range of `Int16` in every element of the array, ",
            ),
        ];
        for (data_type, found, in_array, expected) in cases {
            assert_eq!(
                column_type_mismatch_message("Amount", &data_type, found, in_array),
                format!("{expected}{FIX}")
            );
        }

        // The decoder's error carries that text, and the cause to log for a
        // skipped event is its first sentence behind the error kind.
        let err = decode_column(&DataType::Float64, true, &json!("75.25"))
            .expect_err("a string is not a Float64");
        assert_eq!(
            err.to_string(),
            format!(
                "column 'Amount' is declared `Float64`, but a change event carries a string for it. Send a JSON number, {FIX}"
            )
        );
        assert_eq!(
            err.skip_cause(),
            "column_type_mismatch: column 'Amount' is declared `Float64`, but a change event carries a string for it"
        );
    }

    /// A value its column cannot hold never appears in the error: not in the
    /// message, the debug form, or the cause logged for a skipped event.
    #[test]
    fn column_type_mismatch_errors_never_show_the_value() {
        const FAKE_SECRET: &str = "FAKE-api-key-do-not-log-0000";
        let cases = [
            (DataType::Float64, json!(FAKE_SECRET)),
            (DataType::Int64, json!(FAKE_SECRET)),
            (DataType::Boolean, json!(FAKE_SECRET)),
            (DataType::Utf8, json!({ "token": FAKE_SECRET })),
            (DataType::Utf8, json!([FAKE_SECRET])),
            (list_of(DataType::Int64), json!([1, FAKE_SECRET])),
            (list_of(DataType::Utf8), json!([{ "token": FAKE_SECRET }])),
        ];
        for (data_type, value) in &cases {
            let err = decode_column(data_type, true, value)
                .expect_err("a value of the wrong type must not decode");
            for rendered in [
                err.to_string(),
                format!("{err:?}"),
                err.skip_cause().into_owned(),
            ] {
                assert!(
                    !rendered.contains(FAKE_SECRET),
                    "column value leaked: {rendered}"
                );
                assert!(rendered.contains("Amount"), "{rendered}");
            }
        }
    }

    #[test]
    fn test_append_value_extra_fields_ignored() {
        use crate::arrow::struct_builder::StructBuilder;

        // Schema only has "id"
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);

        let mut builder = StructBuilder::from_fields(schema.fields().clone(), 1);

        // Message has extra field "removed_column" not in schema
        let value = json!({"id": 42, "removed_column": "old_value"});
        let result = append_value_to_struct_builder(value, &mut builder, &[]);
        assert!(result.is_ok(), "Extra fields in message should be ignored");

        let struct_array = builder.finish();
        let record_batch: RecordBatch = struct_array.into();
        assert_eq!(record_batch.num_rows(), 1);
        assert_eq!(record_batch.num_columns(), 1);
    }

    #[test]
    fn test_append_value_multiple_missing_nullable_fields() {
        use crate::arrow::struct_builder::StructBuilder;
        use arrow::array::Array;

        // Schema with multiple nullable fields added via schema evolution
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("age", DataType::Int64, true),
            Field::new("active", DataType::Boolean, true),
        ]);

        let mut builder = StructBuilder::from_fields(schema.fields().clone(), 2);

        // Old message with only "id" (before schema evolution)
        let old_value = json!({"id": 1});
        append_value_to_struct_builder(old_value, &mut builder, &[])
            .expect("old message should process successfully");

        // New message with all fields
        let new_value = json!({"id": 2, "name": "Alice", "age": 30, "active": true});
        append_value_to_struct_builder(new_value, &mut builder, &[])
            .expect("new message should process successfully");

        let struct_array = builder.finish();
        let record_batch: RecordBatch = struct_array.into();
        assert_eq!(record_batch.num_rows(), 2);

        // First row: id=1, rest null
        let id_col = record_batch
            .column_by_name("id")
            .expect("id column should exist")
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .expect("id column should be Int32Array");
        assert_eq!(id_col.value(0), 1);
        assert_eq!(id_col.value(1), 2);

        let name_col = record_batch
            .column_by_name("name")
            .expect("name column should exist")
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("name column should be StringArray");
        assert!(name_col.is_null(0));
        assert_eq!(name_col.value(1), "Alice");
    }

    /// Decodes `value` into the column that `declared`, or else the schema of
    /// `source`, gives it, as an event with that schema does.
    fn decode_from_source(
        source: Json,
        declared: Option<DataType>,
        value: &Json,
    ) -> Result<RecordBatch> {
        use crate::arrow::struct_builder::StructBuilder;

        let source: ChangeEventField = serde_json::from_value(source).expect("a source field");
        let schema = match declared {
            Some(data_type) => Schema::new(vec![Field::new("c", data_type, true)]),
            None => convert_fields_to_arrow_schema(vec![&source]).expect("a schema"),
        };
        let row_fields = [source];
        let source_types = column_source_types(schema.fields(), Some(&row_fields), None);
        let mut builder = StructBuilder::from_fields(schema.fields().clone(), 1);
        append_value_to_struct_builder(json!({ "c": value }), &mut builder, &source_types)?;
        Ok(builder.finish().into())
    }

    fn source(connect_type: &str, name: &str) -> Json {
        json!({"type": connect_type, "optional": true, "name": name, "field": "c"})
    }

    fn array_source(items: &Json) -> Json {
        json!({"type": "array", "optional": true, "items": items, "field": "c"})
    }

    /// Each column type the schema of an event is inferred as is one the
    /// decoder reads, alone and in an array.
    #[test]
    fn every_inferred_type_decodes() {
        let decimal = |precision: &str| {
            json!({
                "type": "bytes", "optional": true, "field": "c",
                "name": "org.apache.kafka.connect.data.Decimal",
                "parameters": {"scale": "2", "connect.decimal.precision": precision},
            })
        };
        // 12.34 at scale 2, and the text Arrow prints for each value.
        let bytes = BASE64_STANDARD.encode([0x04, 0xD2]);
        let cases = [
            (
                source("int32", "io.debezium.time.Time"),
                json!(45_296_789),
                "12:34:56.789",
            ),
            (
                source("int64", "io.debezium.time.MicroTime"),
                json!(45_296_789_012_i64),
                "12:34:56.789012",
            ),
            (
                source("int32", "io.debezium.time.Date"),
                json!(-1),
                "1969-12-31",
            ),
            (
                source("int64", "io.debezium.time.MicroTimestamp"),
                json!(-1),
                "1969-12-31T23:59:59.999999",
            ),
            (
                source("string", "io.debezium.time.ZonedTimestamp"),
                json!("1970-01-01T00:00:01Z"),
                "1970-01-01T00:00:01Z",
            ),
            (
                source("string", "io.debezium.time.ZonedTime"),
                json!("02:12:51.219026Z"),
                "02:12:51.219026",
            ),
            (decimal("10"), json!(bytes), "12.34"),
            (decimal("50"), json!(bytes), "12.34"),
            (
                json!({"type": "bytes", "optional": true, "field": "c"}),
                json!(bytes),
                "04d2",
            ),
        ];
        let print = |batch: &RecordBatch| {
            arrow::util::display::array_value_to_string(batch.column(0), 0).expect("printable")
        };
        for (field, value, expected) in cases {
            let batch = decode_from_source(field.clone(), None, &value)
                .unwrap_or_else(|err| panic!("{field}: {err}"));
            assert_eq!(print(&batch), expected, "{field}");

            let batch = decode_from_source(array_source(&field), None, &json!([value, null]))
                .unwrap_or_else(|err| panic!("array of {field}: {err}"));
            assert_eq!(print(&batch), format!("[{expected}, ]"), "array of {field}");
            for (value, expected) in [(json!([]), "[]"), (Json::Null, "")] {
                let batch = decode_from_source(array_source(&field), None, &value)
                    .unwrap_or_else(|err| panic!("array of {field}: {err}"));
                assert_eq!(print(&batch), expected, "array of {field}");
            }
        }
    }

    /// A time is converted from the unit of its Debezium type into the column's.
    #[test]
    fn a_time_is_read_in_the_unit_of_its_debezium_type() {
        use arrow::array::AsArray;
        use arrow::datatypes::{Time32MillisecondType, Time64MicrosecondType};

        let micros = DataType::Time64(TimeUnit::Microsecond);
        let millis = DataType::Time32(TimeUnit::Millisecond);
        for (connect_type, name, value, expected) in [
            (
                "int32",
                "io.debezium.time.Time",
                45_296_789_i64,
                45_296_789_000_i64,
            ),
            ("int32", "org.apache.kafka.connect.data.Time", 1, 1_000),
            (
                "int64",
                "io.debezium.time.MicroTime",
                45_296_789_012,
                45_296_789_012,
            ),
            (
                "int64",
                "io.debezium.time.NanoTime",
                45_296_789_012_999,
                45_296_789_012,
            ),
        ] {
            let field = source(connect_type, name);
            let batch =
                decode_from_source(field.clone(), Some(micros.clone()), &json!(value)).expect(name);
            assert_eq!(
                batch
                    .column(0)
                    .as_primitive::<Time64MicrosecondType>()
                    .value(0),
                expected,
                "{name}"
            );

            let batch =
                decode_from_source(field.clone(), Some(millis.clone()), &json!(value)).expect(name);
            assert_eq!(
                i64::from(
                    batch
                        .column(0)
                        .as_primitive::<Time32MillisecondType>()
                        .value(0)
                ),
                expected / 1_000,
                "{name}"
            );

            let batch = decode_from_source(
                array_source(&field),
                Some(list_of(micros.clone())),
                &json!([value]),
            )
            .expect(name);
            let list = batch.column(0).as_list::<i32>().value(0);
            assert_eq!(
                list.as_primitive::<Time64MicrosecondType>().value(0),
                expected,
                "array of {name}"
            );
        }

        let err = decode_from_source(
            source("int32", "io.debezium.time.Date"),
            Some(micros),
            &json!(1),
        )
        .expect_err("a date is not a time");
        assert_eq!(err.kind(), "not_a_time");
        for outside in [-1, 86_400_000] {
            let err = decode_column(&millis, true, &json!(outside)).expect_err("not a time of day");
            assert_eq!(
                mismatch_of(&err),
                Some(("Amount", &millis, UnexpectedValue::IntegerOutOfRange, false))
            );
        }
    }

    /// A base64 decimal carries no scale, so it is read at its source field's.
    #[test]
    fn a_decimal_is_read_at_the_scale_of_its_source() {
        let field = json!({
            "type": "bytes", "optional": true, "field": "c",
            "name": "org.apache.kafka.connect.data.Decimal",
            "parameters": {"scale": "4", "connect.decimal.precision": "20"},
        });
        // 12.3400 and 12.3456 at scale 4.
        let short = json!(BASE64_STANDARD.encode(123_400_i32.to_be_bytes()));
        let value = json!(BASE64_STANDARD.encode(123_456_i32.to_be_bytes()));
        for declared in [DataType::Decimal128(20, 2), DataType::Decimal256(50, 2)] {
            let batch = decode_from_source(field.clone(), Some(declared.clone()), &short)
                .expect("no digit is lost");
            let printed = arrow::util::display::array_value_to_string(batch.column(0), 0);
            assert_eq!(printed.expect("printable"), "12.34", "{declared}");
            let err = decode_from_source(field.clone(), Some(declared), &value)
                .expect_err("two digits would be lost");
            assert_eq!(
                err.to_string(),
                "Failed to ingest a change event: column 'c' is declared with 2 digits after the decimal point, but its value has more. Declare the column with the scale of its source column, which is 4. See: https://spiceai.org/docs/components/data-connectors/debezium"
            );
        }
        for (declared, expected) in [
            (DataType::Decimal128(20, 4), "12.3456"),
            (DataType::Decimal256(50, 10), "12.3456000000"),
        ] {
            let print = |batch: &RecordBatch| {
                arrow::util::display::array_value_to_string(batch.column(0), 0).expect("printable")
            };
            let batch =
                decode_from_source(field.clone(), Some(declared.clone()), &value).expect("decodes");
            assert_eq!(print(&batch), expected, "{declared}");
            let batch = decode_from_source(
                array_source(&field),
                Some(list_of(declared.clone())),
                &json!([value]),
            )
            .expect("decodes");
            assert_eq!(
                print(&batch),
                format!("[{expected}]"),
                "array of {declared}"
            );
        }
    }

    /// A time or a timestamp is not a count of days, so a date column refuses
    /// one, alone and in an array. A null of any type is a null.
    #[test]
    fn a_time_is_not_read_as_a_date() {
        for (name, expected) in [
            ("io.debezium.time.Date", None),
            ("org.apache.kafka.connect.data.Date", None),
            ("io.debezium.time.Time", Some("a time of day")),
            ("io.debezium.time.MicroTime", Some("a time of day")),
            ("io.debezium.time.Timestamp", Some("a timestamp")),
            ("io.debezium.time.NanoTimestamp", Some("a timestamp")),
        ] {
            let field = source("int32", name);
            let one = |value| decode_from_source(field.clone(), Some(DataType::Date32), &value);
            let many = |value| {
                let declared = Some(list_of(DataType::Date32));
                decode_from_source(array_source(&field), declared, &json!([value]))
            };
            let print = |batch: Result<RecordBatch>| {
                let batch = batch.expect("decodes");
                arrow::util::display::array_value_to_string(batch.column(0), 0).expect("printable")
            };
            match expected {
                None => {
                    assert_eq!(print(one(json!(1))), "1970-01-02", "{name}");
                    assert_eq!(print(many(json!(1))), "[1970-01-02]", "{name}");
                }
                Some(what) => {
                    for (result, place) in [
                        (one(json!(1)), " for it."),
                        (many(json!(1)), " in its array."),
                    ] {
                        let err = result.expect_err("no date").to_string();
                        assert!(err.contains(&format!("carries {what}{place}")), "{err}");
                    }
                }
            }
            assert_eq!(print(one(Json::Null)), "", "{name}");
        }
    }

    /// `1234` and `Infinity` are base64 of other numbers, so a string from a
    /// field whose Connect type is no decimal's is refused, not decoded. A
    /// number from the same field is read.
    #[test]
    fn text_is_not_read_as_the_bytes_of_a_decimal() {
        for (connect_type, text) in [("string", "1234"), ("double", "Infinity")] {
            let field = json!({"type": connect_type, "optional": true, "field": "c"});
            for declared in [DataType::Decimal128(20, 0), DataType::Decimal256(50, 0)] {
                let err = decode_from_source(field.clone(), Some(declared.clone()), &json!(text))
                    .expect_err("text is not base64");
                assert_eq!(
                    err.to_string(),
                    format!(
                        "column 'c' is declared `{declared}`, but a change event carries a string for it. Send a JSON number, or a decimal as Debezium encodes it (a base64 string, or an object with `scale` and `value`), or declare the column with the type of the values the source sends. See: https://spiceai.org/docs/features/cdc/debezium-ingest"
                    )
                );
                let err = decode_from_source(
                    array_source(&field),
                    Some(list_of(declared.clone())),
                    &json!([text]),
                )
                .expect_err("text is not base64");
                assert_eq!(err.kind(), "column_type_mismatch");
                let batch = decode_from_source(field.clone(), Some(declared), &json!(1234))
                    .expect("a number is read");
                let printed = arrow::util::display::array_value_to_string(batch.column(0), 0);
                assert_eq!(printed.expect("printable"), "1234");
            }
        }
    }

    /// `numeric(39, 38)` writes 2 in 17 bytes, more than a `Decimal128` holds,
    /// though a column of a smaller scale holds the value itself.
    #[test]
    fn a_decimal_wider_than_its_column_is_read_when_its_value_fits() {
        let field = json!({
            "type": "bytes", "optional": true, "field": "c",
            "name": "org.apache.kafka.connect.data.Decimal",
            "parameters": {"scale": "38", "connect.decimal.precision": "39"},
        });
        // From Python: `(n * 10**38).to_bytes(length, "big", signed=True)`.
        for (sent, expected) in [
            ("SztMqFqGxHoJiiJAAAAAAA==", "1"),
            ("AJZ2mVC1DYj0ExREgAAAAAA=", "2"),
            ("/2mJZq9K8ncL7Ou7gAAAAAA=", "-2"),
        ] {
            let sent = json!(sent);
            let declared = DataType::Decimal128(3, 0);
            let batch =
                decode_from_source(field.clone(), Some(declared.clone()), &sent).expect("fits");
            let printed = arrow::util::display::array_value_to_string(batch.column(0), 0);
            assert_eq!(printed.expect("printable"), expected);
            let batch = decode_from_source(
                array_source(&field),
                Some(list_of(declared)),
                &json!([sent]),
            )
            .expect("fits");
            let printed = arrow::util::display::array_value_to_string(batch.column(0), 0);
            assert_eq!(printed.expect("printable"), format!("[{expected}]"));
        }
        // One more than 2 * 10^38: the digit does not fit the column's scale.
        let err = decode_from_source(
            field,
            Some(DataType::Decimal128(3, 0)),
            &json!("AJZ2mVC1DYj0ExREgAAAAAE="),
        )
        .expect_err("a digit would be lost");
        assert_eq!(err.kind(), "decimal_scale_exceeded");
    }

    /// A `numeric[]` without a declared scale is inferred at 20 digits after the
    /// point. An element with more is refused, not truncated.
    #[test]
    fn an_array_element_of_a_variable_scale_is_exact() {
        let field = array_source(&json!({
            "type": "struct", "optional": true, "name": "io.debezium.data.VariableScaleDecimal",
        }));
        let one_at = |scale: i8| json!([{"scale": scale, "value": BASE64_STANDARD.encode([1])}]);
        for (scale, expected) in [
            (20, "[0.00000000000000000001]"),
            (0, "[1.00000000000000000000]"),
        ] {
            let batch = decode_from_source(field.clone(), None, &one_at(scale)).expect("exact");
            let printed = arrow::util::display::array_value_to_string(batch.column(0), 0);
            assert_eq!(printed.expect("printable"), expected);
        }
        let err = decode_from_source(field, None, &one_at(21)).expect_err("a digit would be lost");
        assert_eq!(err.kind(), "decimal_scale_exceeded");
    }

    /// Elements of an array of timestamps count in the unit the schema of the
    /// array's elements names, not in the declared column's.
    #[test]
    fn an_array_of_timestamps_is_read_in_the_unit_of_its_elements() {
        use arrow::array::AsArray;

        let field = array_source(&source("int64", "io.debezium.time.Timestamp"));
        let declared = list_of(DataType::Timestamp(TimeUnit::Microsecond, None));
        let batch = decode_from_source(field, Some(declared), &json!([1])).expect("decodes");
        let list = batch.column(0).as_list::<i32>().value(0);
        assert_eq!(
            list.as_primitive::<TimestampMicrosecondType>().value(0),
            1_000
        );
    }

    /// A column missing from an event takes its declared default, which counts
    /// in the unit of the field that declares it.
    #[test]
    fn a_default_time_is_read_in_the_unit_of_its_field() {
        use crate::arrow::struct_builder::StructBuilder;
        use arrow::array::AsArray;
        use arrow::datatypes::Time64MicrosecondType;

        let mut field = source("int32", "io.debezium.time.Time");
        field["optional"] = json!(false);
        field["default"] = json!(5);
        let field: ChangeEventField = serde_json::from_value(field).expect("a source field");
        let schema = Schema::new(vec![Field::new(
            "c",
            DataType::Time64(TimeUnit::Microsecond),
            false,
        )]);
        let mut builder = StructBuilder::from_fields(schema.fields().clone(), 1);
        append_value_to_struct_builder_with_defaults(
            json!({}),
            &mut builder,
            &[],
            &column_defaults(&[field]),
        )
        .expect("the default applies");
        let batch: RecordBatch = builder.finish().into();
        assert_eq!(
            batch
                .column(0)
                .as_primitive::<Time64MicrosecondType>()
                .value(0),
            5_000
        );
    }

    #[test]
    fn an_element_an_array_cannot_hold_names_the_column() {
        for (item, value, found) in [
            (
                DataType::Date32,
                json!(["x"]),
                UnexpectedValue::JsonType("a string"),
            ),
            (
                DataType::Time32(TimeUnit::Millisecond),
                json!([86_400_000]),
                UnexpectedValue::IntegerOutOfRange,
            ),
            (
                DataType::Binary,
                json!([1]),
                UnexpectedValue::JsonType("an integer"),
            ),
            (
                DataType::Decimal256(50, 10),
                json!([true]),
                UnexpectedValue::JsonType("a boolean"),
            ),
        ] {
            let data_type = list_of(item);
            let err = decode_column(&data_type, true, &value).expect_err("must not decode");
            assert_eq!(mismatch_of(&err), Some(("Amount", &data_type, found, true)));
        }
        let required = DataType::List(Arc::new(Field::new("item", DataType::Date32, false)));
        let err = decode_column(&required, true, &json!([null])).expect_err("a required element");
        assert_eq!(
            mismatch_of(&err),
            Some(("Amount", &required, UnexpectedValue::JsonType("null"), true))
        );
    }
}
