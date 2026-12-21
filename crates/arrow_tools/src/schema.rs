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

use std::{collections::HashMap, sync::Arc};

use arrow::array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use datafusion_common::DFSchema;
use snafu::prelude::*;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Expected and actual number of fields in the query result don't match: expected {expected}, received {actual}"
    ))]
    SchemaMismatchNumFields { expected: usize, actual: usize },

    #[snafu(display(
        "Query returned an unexpected data type for column {name}: expected {expected}, received {actual}. Is the column data type supported by the data accelerator (https://spiceai.org/docs/reference/datatypes)?"
    ))]
    SchemaMismatchDataType {
        name: String,
        expected: String,
        actual: String,
    },

    #[snafu(display(
        "Query returned an unexpected field name at position {position}: expected '{expected}', received '{actual}'"
    ))]
    SchemaMismatchFieldName {
        position: usize,
        expected: String,
        actual: String,
    },

    #[snafu(display("Failed to get field data type"))]
    UnableToGetFieldDataType {},
}

type Result<T, E = Error> = std::result::Result<T, E>;

/// Serializes an Arrow schema to the JSON form used for durable storage.
///
/// The encoding is Arrow's own serde representation. It is a **persisted format** —
/// CDC sidecar rows written by earlier runs must still parse — so it is pinned by
/// `schema_json_encoding_is_stable`, not free to change with a dependency bump.
///
/// This is the single implementation of that encoding: a CDC connector's sidecar
/// checkpoint records the schema it last read as JSON, and the connector and the
/// accelerator-side store must agree on the bytes or a restart reads a schema it
/// cannot parse. Callers wrap the error in their own type.
///
/// # Errors
///
/// Returns an error if the schema cannot be serialized to JSON.
pub fn schema_to_json(schema: &Schema) -> serde_json::Result<String> {
    serde_json::to_string(schema)
}

/// Parses a schema serialized by [`schema_to_json`].
///
/// # Errors
///
/// Returns an error if `json` is not a valid serialized Arrow schema.
pub fn schema_from_json(json: &str) -> serde_json::Result<Arc<Schema>> {
    serde_json::from_str(json).map(Arc::new)
}

/// Validates the fields between two Arrow schemas match, with a specific error about which field is mismatched.
///
/// # Errors
///
/// This function will return an error if the fields of the expected schema don't
/// match the fields of the actual schema.
pub fn verify_schema(
    expected: &arrow::datatypes::Fields,
    actual: &arrow::datatypes::Fields,
) -> Result<()> {
    if expected.len() != actual.len() {
        return SchemaMismatchNumFieldsSnafu {
            expected: expected.len(),
            actual: actual.len(),
        }
        .fail();
    }

    for idx in 0..expected.len() {
        let a = expected.get(idx).context(UnableToGetFieldDataTypeSnafu)?;
        let b = actual.get(idx).context(UnableToGetFieldDataTypeSnafu)?;

        // Verify field names match
        if a.name() != b.name() {
            return SchemaMismatchFieldNameSnafu {
                position: idx,
                expected: a.name(),
                actual: b.name(),
            }
            .fail();
        }

        let a_data_type = a.data_type();
        let b_data_type = b.data_type();

        // Parameterized queries will result in a schema mismatch because the
        // field type is unknown (and defaults to NULL) but once the query is
        // executed, a (likely) non-null value is produced
        if is_null_placeholder(a) || is_null_placeholder(b) {
            continue;
        }

        // Utf8View is semantically equivalent to Utf8 and LargeUtf8 — they differ
        // only in memory layout. Accept any combination of these string types so
        // that DoPut clients (ADBC, Flight) can send Utf8 data to Cayenne tables
        // that store columns as Utf8View.
        if is_utf8_family(a_data_type) && is_utf8_family(b_data_type) {
            continue;
        }

        if !DFSchema::datatype_is_semantically_equal(a_data_type, b_data_type) {
            return SchemaMismatchDataTypeSnafu {
                name: a.name(),
                expected: format!("{a_data_type}"),
                actual: format!("{b_data_type}"),
            }
            .fail();
        }
    }

    Ok(())
}

fn is_null_placeholder(field: &Arc<Field>) -> bool {
    let is_placeholder = field.name().starts_with('$') || field.name().starts_with('?');
    is_placeholder && field.data_type() == &DataType::Null
}

fn is_utf8_family(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

#[must_use]
pub fn expand_views_schema(schema: &Schema) -> Schema {
    let transformed_fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| {
            let new_type = match field.data_type() {
                DataType::Utf8View => DataType::LargeUtf8,
                DataType::BinaryView => DataType::LargeBinary,
                t => t.clone(),
            };
            if &new_type == field.data_type() {
                field.as_ref().clone()
            } else {
                field.as_ref().clone().with_data_type(new_type)
            }
        })
        .collect();

    Schema::new_with_metadata(transformed_fields, schema.metadata().clone())
}

/// Cast any columns whose type differs from the target schema (e.g. `Utf8View` → `LargeUtf8`).
///
/// Returns the batch unchanged if the column count differs from the target schema.
///
/// # Errors
///
/// Returns an [`arrow::error::ArrowError`] if casting a column to the target type fails.
pub fn cast_view_columns(
    batch: RecordBatch,
    target_schema: &Arc<Schema>,
) -> Result<RecordBatch, arrow::error::ArrowError> {
    if batch.num_columns() != target_schema.fields().len() {
        return Ok(batch);
    }

    if batch
        .schema()
        .fields()
        .iter()
        .zip(target_schema.fields().iter())
        .all(|(s, t)| s.data_type() == t.data_type())
    {
        return Ok(batch);
    }

    let columns = batch
        .columns()
        .iter()
        .zip(target_schema.fields().iter())
        .map(|(col, target_field)| {
            if col.data_type() == target_field.data_type() {
                Ok(Arc::clone(col))
            } else {
                arrow::compute::cast(col, target_field.data_type())
            }
        })
        .collect::<Result<Vec<_>, _>>()?;

    RecordBatch::try_new(Arc::clone(target_schema), columns)
}

/// Returns `true` if `schema` contains any `Dictionary`-encoded fields,
/// including inside nested container types (List, Struct, Map, etc.).
#[must_use]
pub fn has_dictionary_types(schema: &Schema) -> bool {
    schema
        .fields()
        .iter()
        .any(|f| data_type_contains_dictionary(f.data_type()))
}

/// Recursively checks whether a `DataType` contains any `Dictionary` encoding.
fn data_type_contains_dictionary(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, _) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => data_type_contains_dictionary(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| data_type_contains_dictionary(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_contains_dictionary(f.data_type())),
        DataType::RunEndEncoded(_, values_field) => {
            data_type_contains_dictionary(values_field.data_type())
        }
        _ => false,
    }
}

pub fn set_computed_columns_meta<S: ::std::hash::BuildHasher>(
    schema: &mut Schema,
    computed_columns_meta: &HashMap<String, Vec<String>, S>,
) {
    for (base_column, computed_columns) in computed_columns_meta {
        set_computed_columns_meta_for_base_column(schema, base_column, computed_columns);
    }
}

pub fn set_computed_columns_meta_for_base_column(
    schema: &mut Schema,
    base_column: &str,
    computed_columns: &[String],
) {
    schema.metadata.insert(
        format!("{base_column}_computed_columns"),
        computed_columns.join(","),
    );
}

#[must_use]
pub fn schema_meta_get_computed_columns(
    schema: &Schema,
    base_column: &str,
) -> Option<Vec<Arc<Field>>> {
    let key = format!("{base_column}_computed_columns");

    if let Some(computed_columns_str) = schema.metadata.get(&key) {
        let computed_column_names: Vec<&str> = computed_columns_str.split(',').collect();

        Some(
            schema
                .fields()
                .iter()
                .filter(|field| computed_column_names.contains(&field.name().as_str()))
                .cloned()
                .collect(),
        )
    } else {
        None
    }
}

/// Returns a string describing the difference between two schemas, if any.
#[must_use]
pub fn schema_difference(expected: &Schema, actual: &Schema) -> Option<String> {
    let mut differences = Vec::new();

    // Check for missing columns in actual schema
    for field in expected.fields() {
        if !actual.fields().iter().any(|f| f.name() == field.name()) {
            differences.push(format!("The column `{}` is missing", field.name()));
        }
    }

    // Check for extra columns in actual schema
    for field in actual.fields() {
        if !expected.fields().iter().any(|f| f.name() == field.name()) {
            differences.push(format!("The column `{}` is unexpected", field.name()));
        }
    }

    // Check for type mismatches in common columns
    for expected_field in expected.fields() {
        if let Some(actual_field) = actual
            .fields()
            .iter()
            .find(|f| f.name() == expected_field.name())
            && !DFSchema::datatype_is_semantically_equal(
                expected_field.data_type(),
                actual_field.data_type(),
            )
        {
            differences.push(format!(
                "The type of `{column_name}` changed from `{expected_type}` to `{actual_type}`",
                column_name = expected_field.name(),
                expected_type = expected_field.data_type(),
                actual_type = actual_field.data_type()
            ));
        }
    }

    if differences.is_empty() {
        None
    } else {
        Some(differences.join(". "))
    }
}

/// Returns a string describing how the schema an acceleration stores differs from the
/// source's, if it does.
///
/// [`schema_difference`] compares types with `DataFusion`'s semantic equality, which takes
/// any two timestamps as equal. A write into the stored schema casts each column to its
/// stored type, and a cast between a timestamp with a time zone and one without, or between
/// two units, changes or drops what the values mean. So a timestamp whose unit changed, or
/// that gained or lost a time zone, here is also a difference, nested ones included. A
/// change from one time zone to another keeps the same instants, and a cast between them
/// loses nothing, so it is none.
///
/// `engine_rewrites` are the acceleration engine's own rewrites of a source type it stores
/// differently, such as a nanosecond timestamp a table created by an older Cayenne keeps
/// in microseconds. A stored type that is the source's, or the engine's rewrite of it, is
/// no change of the source.
#[must_use]
pub fn stored_schema_difference(
    stored: &Schema,
    source: &Schema,
    engine_rewrites: crate::type_rewrite::TypeRewriteRules,
) -> Option<String> {
    let mut differences: Vec<String> = schema_difference(stored, source).into_iter().collect();
    for stored_field in stored.fields() {
        if let Some(source_field) = source
            .fields()
            .iter()
            .find(|f| f.name() == stored_field.name())
            && DFSchema::datatype_is_semantically_equal(
                stored_field.data_type(),
                source_field.data_type(),
            )
            && timestamps_differ(stored_field.data_type(), source_field.data_type())
            && timestamps_differ(
                stored_field.data_type(),
                &crate::type_rewrite::rewrite_data_type(source_field.data_type(), engine_rewrites),
            )
        {
            differences.push(format!(
                "The type of `{column_name}` changed from `{stored_type}` to `{source_type}`",
                column_name = stored_field.name(),
                stored_type = stored_field.data_type(),
                source_type = source_field.data_type()
            ));
        }
    }
    if differences.is_empty() {
        None
    } else {
        Some(differences.join(". "))
    }
}

/// Whether two types `DataFusion` takes as semantically equal hold a timestamp, at the
/// same place, whose unit differs or that has a time zone in one and none in the other.
fn timestamps_differ(left: &DataType, right: &DataType) -> bool {
    timestamps_differ_in(left, right, TimestampPart::UnitOrZonePresence)
}

/// What [`timestamps_differ_in`] compares of two timestamps.
#[derive(Clone, Copy)]
enum TimestampPart {
    UnitOrZonePresence,
    ZonePresence,
}

fn timestamps_differ_in(left: &DataType, right: &DataType, part: TimestampPart) -> bool {
    match (left, right) {
        (
            DataType::Timestamp(left_unit, left_zone),
            DataType::Timestamp(right_unit, right_zone),
        ) => {
            (matches!(part, TimestampPart::UnitOrZonePresence) && left_unit != right_unit)
                || left_zone.is_some() != right_zone.is_some()
        }
        (DataType::Dictionary(_, left), DataType::Dictionary(_, right)) => {
            timestamps_differ_in(left, right, part)
        }
        (DataType::RunEndEncoded(_, left), DataType::RunEndEncoded(_, right))
        | (DataType::List(left), DataType::List(right))
        | (DataType::LargeList(left), DataType::LargeList(right))
        | (DataType::ListView(left), DataType::ListView(right))
        | (DataType::LargeListView(left), DataType::LargeListView(right))
        | (DataType::FixedSizeList(left, _), DataType::FixedSizeList(right, _))
        | (DataType::Map(left, _), DataType::Map(right, _)) => {
            timestamps_differ_in(left.data_type(), right.data_type(), part)
        }
        (DataType::Struct(left), DataType::Struct(right)) => left
            .iter()
            .zip(right.iter())
            .any(|(left, right)| timestamps_differ_in(left.data_type(), right.data_type(), part)),
        (DataType::Union(left, _), DataType::Union(right, _)) => {
            left.iter()
                .zip(right.iter())
                .any(|((_, left), (_, right))| {
                    timestamps_differ_in(left.data_type(), right.data_type(), part)
                })
        }
        _ => false,
    }
}

/// The columns of `incoming` holding a timestamp, at any depth, with a time zone where the
/// same column of `stored` holds one without, or the other way round. A cast between the
/// two keeps the stored number and changes what it means: a wall-clock time becomes an
/// instant, or an instant a wall-clock time.
#[must_use]
pub fn zone_presence_changes(stored: &Schema, incoming: &Schema) -> Vec<String> {
    incoming
        .fields()
        .iter()
        .filter_map(|incoming_field| {
            let stored_field = stored.field_with_name(incoming_field.name()).ok()?;
            timestamps_differ_in(
                stored_field.data_type(),
                incoming_field.data_type(),
                TimestampPart::ZonePresence,
            )
            .then(|| incoming_field.name().clone())
        })
        .collect()
}

/// Returns associated `DataFusion` SQL type name for provided Arrow `DataType`.
/// `<https://datafusion.apache.org/user-guide/sql/data_types.html>`
#[must_use]
pub fn to_source_native_type_name(data_type: &DataType) -> &'static str {
    // For non-complex types, `to_string()` can be used to return type information, but for consistency and control over naming,
    // explicit matching and type names are used.
    match data_type {
        DataType::Null => "NULL",
        DataType::Boolean => "BOOLEAN",
        DataType::Int8 => "TINYINT",
        DataType::Int16 => "SMALLINT",
        DataType::Int32 => "INTEGER",
        DataType::Int64 => "BIGINT",
        DataType::UInt8 => "TINYINT UNSIGNED",
        DataType::UInt16 => "SMALLINT UNSIGNED",
        DataType::UInt32 => "INTEGER UNSIGNED",
        DataType::UInt64 => "BIGINT UNSIGNED",
        // There is no direct mapping for Float16 in DataFusion SQL, so we use REAL.
        DataType::Float16 | DataType::Float32 => "REAL",
        DataType::Float64 => "DOUBLE",
        DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => "DECIMAL",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "VARCHAR",
        DataType::Timestamp(_, _) => "TIMESTAMP",
        DataType::Date32 | DataType::Date64 => "DATE",
        DataType::Time32(_) | DataType::Time64(_) => "TIME",
        DataType::Interval(_) => "INTERVAL",
        DataType::Binary
        | DataType::FixedSizeBinary(_)
        | DataType::LargeBinary
        | DataType::BinaryView => "BYTEA",
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::FixedSizeList(_, _)
        | DataType::LargeListView(_)
        | DataType::ListView(_) => "ARRAY",

        DataType::Struct(_) => "STRUCT",
        // The following types are not durectly supported in SQL queries by DataFusion,
        // Clients must treat them as text or use custom logic to handle them.
        // `<https://github.com/apache/datafusion/blob/85eebcd25dfbe8e2d2d75d85b8683de8be4851e8/datafusion/sql/src/planner.rs#L720>`
        DataType::Map(_, _) => "MAP",
        DataType::Duration(_) => "DURATION",
        DataType::Union(_, _) => "UNION",
        DataType::Dictionary(_, _) => "DICTIONARY",
        DataType::RunEndEncoded(_, _) => "RUNENDENCODED",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};

    /// The schema JSON encoding is a persisted format: CDC connectors record the schema
    /// they last read into an accelerator sidecar row, and a later run has to parse what
    /// an earlier one wrote. Pin the exact bytes so an Arrow upgrade that changes the
    /// representation fails here rather than at a customer's restart.
    #[test]
    fn schema_json_encoding_is_stable() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]);

        assert_eq!(
            schema_to_json(&schema).expect("a plain schema serializes"),
            r#"{"fields":[{"name":"id","data_type":"Int32","nullable":false,"dict_id":0,"dict_is_ordered":false,"metadata":{}},{"name":"name","data_type":"Utf8","nullable":true,"dict_id":0,"dict_is_ordered":false,"metadata":{}}],"metadata":{}}"#
        );
    }

    #[test]
    fn schema_json_round_trips() {
        let schema = create_test_schema_with_embeddings();
        let json = schema_to_json(&schema).expect("schema serializes");
        let parsed = schema_from_json(&json).expect("its own output parses back");
        assert_eq!(*parsed, schema);
    }

    #[test]
    fn schema_from_json_rejects_a_non_schema() {
        let err = schema_from_json(r#"{"not":"a schema"}"#)
            .expect_err("an object that is not a serialized schema must not parse as one");
        // Well-formed JSON of the wrong shape is refused as data for lacking the schema's
        // `fields`, rather than as a syntax error or by defaulting to an empty schema.
        assert_eq!(err.classify(), serde_json::error::Category::Data);
        assert_eq!(
            err.to_string(),
            "missing field `fields` at line 1 column 18"
        );
    }

    fn create_test_schema_with_embeddings() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Float64, true),
            Field::new(
                "name_embedding",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, false)),
                        1536,
                    ),
                    false,
                ))),
                false,
            ),
            Field::new(
                "name_offset",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Int32, false)),
                        2,
                    ),
                    false,
                ))),
                false,
            ),
        ])
    }

    #[test]
    fn test_computed_columns_meta() {
        let mut schema = create_test_schema_with_embeddings();

        let mut computed_columns_meta = HashMap::new();
        computed_columns_meta.insert(
            "name".to_string(),
            vec!["name_embedding".to_string(), "name_offset".to_string()],
        );

        // Set metadata
        set_computed_columns_meta(&mut schema, &computed_columns_meta);

        // Retrieve computed columns metadata
        let computed_columns = schema_meta_get_computed_columns(&schema, "name")
            .expect("should return computed columns");

        assert_eq!(computed_columns.len(), 2);
        assert_eq!(computed_columns[0].name(), "name_embedding");
        assert_eq!(computed_columns[1].name(), "name_offset");
    }

    #[test]
    fn test_schema_difference() {
        let expected = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("age", DataType::Int32, true),
        ]);

        let actual = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("age", DataType::Utf8, true),
            Field::new("extra", DataType::Float64, false),
        ]);

        let diff = schema_difference(&expected, &actual);
        let Some(diff) = diff else {
            panic!("should return a string");
        };
        assert!(diff.contains("The column `name` is missing"));
        assert!(diff.contains("The column `extra` is unexpected"));
        assert!(diff.contains("The type of `age` changed from `Int32` to `Utf8`"));
    }

    #[test]
    fn test_schema_difference_nullability() {
        let expected = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);

        let actual = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]);

        let diff = schema_difference(&expected, &actual);
        assert!(diff.is_none());
    }

    #[test]
    fn test_schema_difference_identical() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);

        let diff = schema_difference(&schema, &schema);
        assert!(diff.is_none());
    }

    /// A stored timestamp and the source's differ when one has a time zone and the other
    /// none, or their units differ, at the top level or nested; a change of zone alone,
    /// `UTC` against `+00:00` or `Etc/UTC` against `Asia/Seoul`, keeps the instants and is no
    /// difference. `schema_difference` takes every pair as equal.
    #[test]
    fn a_stored_timestamp_differs_by_its_unit_or_by_having_a_zone() {
        use arrow_schema::TimeUnit;
        let ts = |unit, zone: Option<&str>| DataType::Timestamp(unit, zone.map(Into::into));
        let listed = |data_type| DataType::List(Arc::new(Field::new("item", data_type, true)));
        let one = |data_type| Schema::new(vec![Field::new("ts", data_type, true)]);
        let cases = [
            (
                ts(TimeUnit::Microsecond, None),
                ts(TimeUnit::Microsecond, Some("UTC")),
                true,
            ),
            (
                ts(TimeUnit::Microsecond, Some("UTC")),
                ts(TimeUnit::Microsecond, None),
                true,
            ),
            (
                ts(TimeUnit::Microsecond, None),
                ts(TimeUnit::Nanosecond, None),
                true,
            ),
            (
                ts(TimeUnit::Second, Some("UTC")),
                ts(TimeUnit::Millisecond, Some("UTC")),
                true,
            ),
            (
                listed(ts(TimeUnit::Microsecond, None)),
                listed(ts(TimeUnit::Microsecond, Some("UTC"))),
                true,
            ),
            (
                ts(TimeUnit::Microsecond, Some("UTC")),
                ts(TimeUnit::Microsecond, Some("+00:00")),
                false,
            ),
            (
                ts(TimeUnit::Nanosecond, Some("Etc/UTC")),
                ts(TimeUnit::Nanosecond, Some("Asia/Seoul")),
                false,
            ),
            (
                ts(TimeUnit::Microsecond, None),
                ts(TimeUnit::Microsecond, None),
                false,
            ),
            (
                listed(ts(TimeUnit::Microsecond, Some("UTC"))),
                listed(ts(TimeUnit::Microsecond, Some("+00:00"))),
                false,
            ),
        ];
        for (stored, source, differs) in cases {
            let (stored, source) = (one(stored), one(source));
            assert!(
                schema_difference(&stored, &source).is_none(),
                "{stored:?} against {source:?}"
            );
            let difference = stored_schema_difference(&stored, &source, &[]);
            assert_eq!(
                difference.is_some(),
                differs,
                "{stored:?} against {source:?}: {difference:?}"
            );
            if differs {
                assert_eq!(
                    difference.as_deref(),
                    Some(
                        format!(
                            "The type of `ts` changed from `{}` to `{}`",
                            stored.field(0).data_type(),
                            source.field(0).data_type()
                        )
                        .as_str()
                    )
                );
            }
        }
    }

    /// A table an older Cayenne created keeps a nanosecond source timestamp in microseconds,
    /// and its checkpoint records the stored type: that is the engine's rewrite, not a change
    /// of the source, so it is no difference under the engine's rules, zoned or not, nested
    /// too. A zone gained or lost is still one.
    /// Only a zone gained or lost, at any depth, changes what a stored timestamp means;
    /// a unit or a zone's name does not.
    #[test]
    fn a_zone_gained_or_lost_is_a_change_of_meaning() {
        use arrow_schema::TimeUnit;
        let ts = |unit, zone: Option<&str>| DataType::Timestamp(unit, zone.map(Into::into));
        let listed = |data_type| DataType::List(Arc::new(Field::new("item", data_type, true)));
        let stored = Schema::new(vec![
            Field::new("naive", ts(TimeUnit::Microsecond, None), true),
            Field::new("zoned", ts(TimeUnit::Microsecond, Some("UTC")), true),
            Field::new("nested", listed(ts(TimeUnit::Microsecond, None)), true),
            Field::new("unit", ts(TimeUnit::Microsecond, None), true),
            Field::new("renamed", ts(TimeUnit::Microsecond, Some("UTC")), true),
            Field::new("v", DataType::Float32, true),
        ]);
        let incoming = Schema::new(vec![
            Field::new("naive", ts(TimeUnit::Microsecond, Some("UTC")), true),
            Field::new("zoned", ts(TimeUnit::Microsecond, None), true),
            Field::new(
                "nested",
                listed(ts(TimeUnit::Microsecond, Some("+09:00"))),
                true,
            ),
            Field::new("unit", ts(TimeUnit::Nanosecond, None), true),
            Field::new("renamed", ts(TimeUnit::Microsecond, Some("+00:00")), true),
            Field::new("v", DataType::Float64, true),
            Field::new("added", ts(TimeUnit::Microsecond, Some("UTC")), true),
        ]);
        assert_eq!(
            zone_presence_changes(&stored, &incoming),
            vec![
                "naive".to_string(),
                "zoned".to_string(),
                "nested".to_string()
            ]
        );
        assert_eq!(
            zone_presence_changes(&stored, &stored),
            [] as [std::string::String; 0]
        );
    }

    #[test]
    fn a_stored_timestamp_the_engine_rewrote_is_no_difference() {
        use crate::type_rewrite::{TimestampToMicrosecond, TypeRewriteRules};
        use arrow_schema::TimeUnit;
        static RULES: TypeRewriteRules = &[&TimestampToMicrosecond];
        let ts = |unit, zone: Option<&str>| DataType::Timestamp(unit, zone.map(Into::into));
        let listed = |data_type| DataType::List(Arc::new(Field::new("item", data_type, true)));
        let one = |data_type| Schema::new(vec![Field::new("ts", data_type, true)]);
        let cases = [
            (
                ts(TimeUnit::Microsecond, Some("UTC")),
                ts(TimeUnit::Nanosecond, Some("UTC")),
                false,
            ),
            (
                ts(TimeUnit::Microsecond, None),
                ts(TimeUnit::Nanosecond, None),
                false,
            ),
            (
                listed(ts(TimeUnit::Microsecond, Some("UTC"))),
                listed(ts(TimeUnit::Nanosecond, Some("UTC"))),
                false,
            ),
            (
                ts(TimeUnit::Microsecond, None),
                ts(TimeUnit::Nanosecond, Some("UTC")),
                true,
            ),
            (
                ts(TimeUnit::Microsecond, Some("UTC")),
                ts(TimeUnit::Nanosecond, None),
                true,
            ),
        ];
        for (stored, source, differs) in cases {
            let (stored, source) = (one(stored), one(source));
            assert_eq!(
                stored_schema_difference(&stored, &source, RULES).is_some(),
                differs,
                "{stored:?} against {source:?}"
            );
            assert!(
                stored_schema_difference(&stored, &source, &[]).is_some(),
                "without the rules every pair differs: {stored:?} against {source:?}"
            );
        }
        // A table that keeps the unit its source reports, as one created now does,
        // stores the source's own type, which the rules would rewrite: no change. A
        // source whose unit changed from the stored one is one, rules or none.
        for (stored, source, differs) in [
            (
                ts(TimeUnit::Nanosecond, Some("UTC")),
                ts(TimeUnit::Nanosecond, Some("UTC")),
                false,
            ),
            (
                ts(TimeUnit::Nanosecond, None),
                ts(TimeUnit::Nanosecond, None),
                false,
            ),
            (
                listed(ts(TimeUnit::Nanosecond, Some("UTC"))),
                listed(ts(TimeUnit::Nanosecond, Some("UTC"))),
                false,
            ),
            (
                ts(TimeUnit::Nanosecond, Some("UTC")),
                ts(TimeUnit::Microsecond, Some("UTC")),
                true,
            ),
            (
                ts(TimeUnit::Millisecond, None),
                ts(TimeUnit::Second, None),
                true,
            ),
        ] {
            let (stored, source) = (one(stored), one(source));
            for rules in [RULES, &[]] {
                assert_eq!(
                    stored_schema_difference(&stored, &source, rules).is_some(),
                    differs,
                    "{stored:?} against {source:?}, {} rules",
                    rules.len()
                );
            }
        }
    }

    #[test]
    fn test_has_dictionary_types() {
        let no_dict_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]);
        assert!(!has_dictionary_types(&no_dict_schema));

        let dict_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "status",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
        ]);
        assert!(has_dictionary_types(&dict_schema));
    }

    #[test]
    fn test_has_dictionary_types_nested() {
        // Dictionary inside List
        let list_dict_schema = Schema::new(vec![Field::new(
            "tags",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ))),
            false,
        )]);
        assert!(has_dictionary_types(&list_dict_schema));

        // Dictionary inside Struct
        let struct_dict_schema = Schema::new(vec![Field::new(
            "record",
            DataType::Struct(
                vec![Field::new(
                    "status",
                    DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                    true,
                )]
                .into(),
            ),
            false,
        )]);
        assert!(has_dictionary_types(&struct_dict_schema));

        // No dictionary in nested types
        let no_dict_nested = Schema::new(vec![Field::new(
            "tags",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            false,
        )]);
        assert!(!has_dictionary_types(&no_dict_nested));
    }

    #[test]
    fn test_has_dictionary_types_in_union() {
        use arrow_schema::{UnionFields, UnionMode};

        let union_fields = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("int_val", DataType::Int32, false),
                Field::new(
                    "dict_val",
                    DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                    true,
                ),
            ],
        )
        .expect("union fields");
        let schema = Schema::new(vec![Field::new(
            "mixed",
            DataType::Union(union_fields, UnionMode::Dense),
            false,
        )]);
        assert!(has_dictionary_types(&schema));

        let no_dict_union = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("int_val", DataType::Int32, false),
                Field::new("str_val", DataType::Utf8, true),
            ],
        )
        .expect("union fields");
        let no_dict_schema = Schema::new(vec![Field::new(
            "mixed",
            DataType::Union(no_dict_union, UnionMode::Sparse),
            false,
        )]);
        assert!(!has_dictionary_types(&no_dict_schema));
    }

    #[test]
    fn test_has_dictionary_types_in_list_view() {
        let dict_schema = Schema::new(vec![Field::new(
            "tags",
            DataType::ListView(Arc::new(Field::new(
                "item",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ))),
            false,
        )]);
        assert!(has_dictionary_types(&dict_schema));

        let no_dict = Schema::new(vec![Field::new(
            "tags",
            DataType::ListView(Arc::new(Field::new("item", DataType::Utf8, true))),
            false,
        )]);
        assert!(!has_dictionary_types(&no_dict));
    }

    #[test]
    fn test_has_dictionary_types_in_run_end_encoded() {
        let dict_schema = Schema::new(vec![Field::new(
            "encoded",
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new(
                    "values",
                    DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                    true,
                )),
            ),
            false,
        )]);
        assert!(has_dictionary_types(&dict_schema));

        let no_dict = Schema::new(vec![Field::new(
            "encoded",
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new("values", DataType::Utf8, true)),
            ),
            false,
        )]);
        assert!(!has_dictionary_types(&no_dict));
    }

    #[test]
    fn test_expand_views_schema_preserves_metadata() {
        let field_metadata: HashMap<String, String> =
            [("logicalType".to_string(), "TEXT".to_string())]
                .into_iter()
                .collect();
        let schema_metadata: HashMap<String, String> =
            [("source".to_string(), "snowflake".to_string())]
                .into_iter()
                .collect();

        let schema = Schema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8View, false).with_metadata(field_metadata.clone()),
                Field::new("data", DataType::BinaryView, true),
                Field::new("unchanged", DataType::Float64, false)
                    .with_metadata(field_metadata.clone()),
            ],
            schema_metadata.clone(),
        );

        let expanded = expand_views_schema(&schema);

        assert_eq!(*expanded.field(1).data_type(), DataType::LargeUtf8);
        assert_eq!(expanded.field(1).metadata(), &field_metadata);
        assert_eq!(*expanded.field(2).data_type(), DataType::LargeBinary);
        assert_eq!(*expanded.field(3).data_type(), DataType::Float64);
        assert_eq!(expanded.field(3).metadata(), &field_metadata);
        assert_eq!(expanded.metadata(), &schema_metadata);
    }

    /// Guard for RUSTSEC-2026-0442 (fixed upstream in arrow 59.3.2,
    /// apache/arrow-rs#11740): a `RunEndEncoded` array whose logical length
    /// extends past the last run end must not validate. Without the fix,
    /// `build` returns Ok and a later value read indexes past the values child.
    #[test]
    fn run_end_encoded_past_last_run_is_rejected() {
        use arrow::array::ArrayData;

        let dt = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Float32, true)),
        );
        let runs = ArrayData::builder(DataType::Int32)
            .len(2)
            .add_buffer(vec![1_i32, 3].into())
            .build()
            .expect("run ends build");
        let values = ArrayData::builder(DataType::Float32)
            .len(2)
            .add_buffer(vec![1.5_f32, 2.5].into())
            .build()
            .expect("values build");

        let err = ArrayData::builder(dt)
            .len(4)
            .offset(0)
            .child_data(vec![runs, values])
            .build()
            .expect_err("offset+len past last run end must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("offset + length of array should be less or equal to last value"),
            "unexpected error: {msg}"
        );
    }

    mod cast_view_columns_tests {
        use super::*;
        use arrow::array::{
            Array, BinaryViewArray, Int32Array, LargeBinaryArray, LargeStringArray, RecordBatch,
            StringArray, StringViewArray,
        };

        fn schema(fields: Vec<(&str, DataType)>) -> Arc<Schema> {
            Arc::new(Schema::new(
                fields
                    .into_iter()
                    .map(|(name, dt)| Field::new(name, dt, true))
                    .collect::<Vec<_>>(),
            ))
        }

        #[test]
        fn noop_when_types_already_match() {
            let src = schema(vec![("id", DataType::Int32)]);
            let batch = RecordBatch::try_new(
                Arc::clone(&src),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )
            .expect("valid batch");

            let result = cast_view_columns(batch.clone(), &src).expect("cast should succeed");
            assert_eq!(result.schema(), batch.schema());
            assert_eq!(result.num_rows(), 3);
        }

        #[test]
        fn noop_when_column_count_differs() {
            let src = schema(vec![("id", DataType::Int32)]);
            let tgt = schema(vec![("id", DataType::Int32), ("name", DataType::LargeUtf8)]);
            let batch =
                RecordBatch::try_new(Arc::clone(&src), vec![Arc::new(Int32Array::from(vec![1]))])
                    .expect("valid batch");

            let result = cast_view_columns(batch.clone(), &tgt).expect("cast should succeed");
            assert_eq!(result.schema(), batch.schema());
        }

        #[test]
        fn utf8view_cast_to_large_utf8() {
            let src = schema(vec![("name", DataType::Utf8View)]);
            let tgt = schema(vec![("name", DataType::LargeUtf8)]);

            let batch = RecordBatch::try_new(
                Arc::clone(&src),
                vec![Arc::new(StringViewArray::from(vec!["hello", "world"]))],
            )
            .expect("valid batch");

            let result = cast_view_columns(batch, &tgt).expect("cast should succeed");
            assert_eq!(result.schema().field(0).data_type(), &DataType::LargeUtf8);

            let col = result
                .column(0)
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("LargeStringArray");
            assert_eq!(col.value(0), "hello");
            assert_eq!(col.value(1), "world");
        }

        #[test]
        fn binaryview_cast_to_large_binary() {
            let src = schema(vec![("data", DataType::BinaryView)]);
            let tgt = schema(vec![("data", DataType::LargeBinary)]);

            let batch = RecordBatch::try_new(
                Arc::clone(&src),
                vec![Arc::new(BinaryViewArray::from(vec![
                    b"foo".as_ref(),
                    b"bar".as_ref(),
                ]))],
            )
            .expect("valid batch");

            let result = cast_view_columns(batch, &tgt).expect("cast should succeed");
            assert_eq!(result.schema().field(0).data_type(), &DataType::LargeBinary);

            let col = result
                .column(0)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .expect("LargeBinaryArray");
            assert_eq!(col.value(0), b"foo");
            assert_eq!(col.value(1), b"bar");
        }

        #[test]
        fn mixed_batch_only_view_columns_cast() {
            let src = schema(vec![
                ("id", DataType::Int32),
                ("name", DataType::Utf8View),
                ("raw", DataType::BinaryView),
            ]);
            let tgt = schema(vec![
                ("id", DataType::Int32),
                ("name", DataType::LargeUtf8),
                ("raw", DataType::LargeBinary),
            ]);

            let batch = RecordBatch::try_new(
                Arc::clone(&src),
                vec![
                    Arc::new(Int32Array::from(vec![42])),
                    Arc::new(StringViewArray::from(vec!["alice"])),
                    Arc::new(BinaryViewArray::from(vec![b"bytes".as_ref()])),
                ],
            )
            .expect("valid batch");

            let result = cast_view_columns(batch, &tgt).expect("cast should succeed");
            assert_eq!(result.schema().field(0).data_type(), &DataType::Int32);
            assert_eq!(result.schema().field(1).data_type(), &DataType::LargeUtf8);
            assert_eq!(result.schema().field(2).data_type(), &DataType::LargeBinary);

            let ids = result
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32Array");
            assert_eq!(ids.value(0), 42);

            let names = result
                .column(1)
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("LargeStringArray");
            assert_eq!(names.value(0), "alice");
        }

        #[test]
        fn non_view_utf8_passthrough() {
            let src = schema(vec![("label", DataType::Utf8)]);
            let batch = RecordBatch::try_new(
                Arc::clone(&src),
                vec![Arc::new(StringArray::from(vec!["x"]))],
            )
            .expect("valid batch");

            let result = cast_view_columns(batch, &src).expect("cast should succeed");
            assert_eq!(result.schema().field(0).data_type(), &DataType::Utf8);
            assert_eq!(
                result
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("StringArray")
                    .value(0),
                "x"
            );
        }

        #[test]
        fn null_values_preserved_through_cast() {
            let src = schema(vec![("name", DataType::Utf8View)]);
            let tgt = schema(vec![("name", DataType::LargeUtf8)]);

            let arr: StringViewArray = vec![Some("hello"), None, Some("world")]
                .into_iter()
                .collect();
            let batch =
                RecordBatch::try_new(Arc::clone(&src), vec![Arc::new(arr)]).expect("valid batch");

            let result = cast_view_columns(batch, &tgt).expect("cast should succeed");
            let col = result
                .column(0)
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("LargeStringArray");
            assert_eq!(col.value(0), "hello");
            assert!(col.is_null(1));
            assert_eq!(col.value(2), "world");
        }
    }
}
