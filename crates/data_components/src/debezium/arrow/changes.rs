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

use crate::{
    arrow::struct_builder::StructBuilder,
    cdc::{ChangeBatch, changes_schema},
    debezium::{
        arrow::{ColumnDefaults, column_source_types, downcast_builder},
        change_event::{ChangeEvent, Op, Schema as DebeziumSchema},
    },
    schema_projection::SchemaProjection,
};
use arrow::{
    array::{ArrayBuilder, ListBuilder, RecordBatch, StringBuilder},
    datatypes::{Fields, Schema, SchemaRef},
};
use snafu::prelude::*;
use std::sync::Arc;

/// What an event's schema says about the source fields of the table's
/// timestamp and float columns (see [`column_source_types`]), resolved once
/// for each distinct event schema. Events with an identical schema share one
/// allocation (see `ChangeEvent::schema`), so consecutive events usually reuse
/// the last resolution without reading their schema.
#[derive(Default)]
struct SemanticTypes<'a> {
    resolved: bool,
    schema: Option<&'a Arc<DebeziumSchema>>,
    types: Vec<Option<&'a str>>,
}

impl<'a> SemanticTypes<'a> {
    fn for_event(&mut self, fields: &Fields, change: &'a ChangeEvent) -> &[Option<&'a str>] {
        let schema = change.schema.as_ref();
        let reusable = self.resolved
            && match (self.schema, schema) {
                (Some(resolved), Some(schema)) => Arc::ptr_eq(resolved, schema),
                (None, None) => true,
                _ => false,
            };
        if !reusable {
            self.types = column_source_types(fields, change.row_fields(), change.before_fields());
            self.schema = schema;
            self.resolved = true;
        }
        &self.types
    }
}

/// Converts a `ChangeEvent` into a `ChangeBatch`
pub fn to_change_batch(
    table_schema: &SchemaRef,
    primary_key: &[String],
    change: &ChangeEvent,
    projection: Option<&SchemaProjection>,
) -> super::Result<ChangeBatch> {
    to_change_batch_with_defaults(
        table_schema,
        primary_key,
        change,
        projection,
        &ColumnDefaults::new(),
    )
}

/// [`to_change_batch`], where a required column the event does not carry
/// takes its value from `defaults` (see [`super::column_defaults`]).
pub fn to_change_batch_with_defaults(
    table_schema: &SchemaRef,
    primary_key: &[String],
    change: &ChangeEvent,
    projection: Option<&SchemaProjection>,
    defaults: &ColumnDefaults,
) -> super::Result<ChangeBatch> {
    let schema = changes_schema(table_schema);
    let semantic_types = column_source_types(
        table_schema.fields(),
        change.row_fields(),
        change.before_fields(),
    );
    let mut struct_builder = StructBuilder::from_fields(schema.fields().clone(), 1);

    append_change_event(
        &mut struct_builder,
        &schema,
        primary_key,
        change,
        projection,
        &semantic_types,
        defaults,
    )?;

    let struct_array = struct_builder.finish();
    let record_batch: RecordBatch = struct_array.into();

    let Ok(change_batch) = ChangeBatch::try_new(record_batch) else {
        unreachable!(
            "We constructed the record batch with the correct schema, so this shouldn't fail"
        );
    };

    Ok(change_batch)
}

pub fn vector_to_change_batch(
    table_schema: &SchemaRef,
    primary_key: &[String],
    changes: &[&ChangeEvent],
    projection: Option<&SchemaProjection>,
) -> super::Result<ChangeBatch> {
    vector_to_change_batch_with_defaults(
        table_schema,
        primary_key,
        changes,
        projection,
        &ColumnDefaults::new(),
    )
}

/// [`vector_to_change_batch`], where a required column an event does not carry
/// takes its value from `defaults` (see [`super::column_defaults`]).
pub fn vector_to_change_batch_with_defaults(
    table_schema: &SchemaRef,
    primary_key: &[String],
    changes: &[&ChangeEvent],
    projection: Option<&SchemaProjection>,
    defaults: &ColumnDefaults,
) -> super::Result<ChangeBatch> {
    let schema = changes_schema(table_schema);
    let mut struct_builder = StructBuilder::from_fields(schema.fields().clone(), changes.len());
    let mut semantic_types = SemanticTypes::default();

    for change in changes {
        append_change_event(
            &mut struct_builder,
            &schema,
            primary_key,
            change,
            projection,
            semantic_types.for_event(table_schema.fields(), change),
            defaults,
        )?;
    }

    let struct_array = struct_builder.finish();
    let record_batch: RecordBatch = struct_array.into();

    let Ok(change_batch) = ChangeBatch::try_new(record_batch) else {
        unreachable!(
            "Record batch was constructed with the correct schema, so this shouldn't fail"
        );
    };

    Ok(change_batch)
}

fn append_change_event(
    struct_builder: &mut StructBuilder,
    schema: &Schema,
    primary_key: &[String],
    change: &ChangeEvent,
    projection: Option<&SchemaProjection>,
    semantic_types: &[Option<&str>],
    defaults: &ColumnDefaults,
) -> super::Result<()> {
    if primary_key.is_empty() && matches!(change.payload.op, Op::Update) {
        let before = change
            .payload
            .before
            .clone()
            .context(super::UpdateOpWithoutBeforeFieldSnafu)?;
        append_change_row(
            struct_builder,
            schema,
            primary_key,
            "d",
            before,
            semantic_types,
            projection,
            defaults,
        )?;
        append_change_row(
            struct_builder,
            schema,
            primary_key,
            "c",
            change.payload.after.clone(),
            semantic_types,
            projection,
            defaults,
        )?;
        return Ok(());
    }

    let op = change.payload.op.as_str();
    let change_data = match change.payload.op {
        Op::Delete => change
            .payload
            .before
            .clone()
            .context(super::DeleteOpWithoutBeforeFieldSnafu)?,
        _ => change.payload.after.clone(),
    };

    append_change_row(
        struct_builder,
        schema,
        primary_key,
        op,
        change_data,
        semantic_types,
        projection,
        defaults,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one per-row input of the change decoder"
)]
fn append_change_row(
    struct_builder: &mut StructBuilder,
    schema: &Schema,
    primary_key: &[String],
    op: &str,
    change_data: serde_json::Value,
    semantic_types: &[Option<&str>],
    projection: Option<&SchemaProjection>,
    defaults: &ColumnDefaults,
) -> super::Result<()> {
    struct_builder.append(true);
    // Apply JSON nesting: fold non-declared fields of the `before`/`after`
    // row into the catch-all column before Arrow conversion. Type-only
    // projections (no catch-all) leave the row unchanged.
    let change_data = match projection.filter(|p| p.has_catch_all()) {
        Some(projection) => projection.project_row(change_data),
        None => change_data,
    };
    let mut change_data = Some(change_data);

    for (idx, field) in schema.fields().iter().enumerate() {
        let field_builder = struct_builder.field_builder_array(idx);
        match field.name().as_str() {
            "op" => {
                let str_builder = downcast_builder::<StringBuilder>(field_builder)?;
                str_builder.append_value(op);
            }
            "primary_keys" => {
                let list_builder =
                    downcast_builder::<ListBuilder<Box<dyn ArrayBuilder>>>(field_builder)?;
                if primary_key.is_empty() {
                    list_builder.append(false);
                } else {
                    let str_builder = downcast_builder::<StringBuilder>(list_builder.values())?;
                    for key in primary_key {
                        str_builder.append_value(key);
                    }
                    list_builder.append(true);
                }
            }
            "data" => {
                let data_struct_builder = downcast_builder::<StructBuilder>(field_builder)?;
                let change_data =
                    change_data
                        .take()
                        .context(super::InvalidChangeEventSchemaSnafu {
                            reason: "data field appears more than once",
                        })?;
                // A delete applied by primary key acts on its key, so the
                // image must carry the key. Every other column of the image
                // is read too, like the row of any other event: an image the
                // table cannot read may be the image of another table, whose
                // key is not this one, so it never goes by its key alone.
                if op == Op::Delete.as_str() && !primary_key.is_empty() {
                    super::ensure_delete_has_its_key(
                        &change_data,
                        &data_struct_builder.fields(),
                        primary_key,
                        defaults,
                    )?;
                }
                super::append_value_to_struct_builder_with_defaults(
                    change_data,
                    data_struct_builder,
                    semantic_types,
                    defaults,
                )?;
            }
            _ => unreachable!("Unexpected field in changes schema {}", field.name()),
        }
    }

    ensure!(
        change_data.is_none(),
        super::InvalidChangeEventSchemaSnafu {
            reason: "data field is missing"
        }
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::debezium::arrow::Error;
    use crate::schema_projection::{ColumnSource, ProjectedColumn, SchemaProjection};
    use arrow::array::{Array, StringArray};
    use arrow::datatypes::{DataType, Field as ArrowField};
    use std::sync::Arc;

    fn change_event(after: &serde_json::Value) -> ChangeEvent {
        // Minimal Debezium create event; only `payload.after`/`op` matter here.
        let value = serde_json::json!({
            "schema": {"type": "struct", "fields": [], "optional": false, "name": "s"},
            "payload": {
                "before": null,
                "after": after.clone(),
                "source": {
                    "version": "x", "connector": "x", "name": "x", "ts_ms": 0,
                    "snapshot": "false", "db": "x", "table": "x"
                },
                "op": "c",
                "ts_ms": 0,
                "transaction": null
            }
        });
        serde_json::from_value(value).expect("valid change event")
    }

    /// The production failure: a change event missing a non-nullable column.
    /// The stream error that the refresh task logs (`Changes stream error for
    /// <dataset>: {err}`) must name the column and never the row's values.
    #[test]
    fn missing_column_stream_error_never_shows_row_values() {
        const FAKE_SECRET: &str = "FAKE-api-key-do-not-log-0000";
        let table_schema: SchemaRef = Arc::new(Schema::new(vec![
            ArrowField::new("id", DataType::Utf8, false),
            ArrowField::new("api_key", DataType::Utf8, false),
            ArrowField::new("ip_allow_list_enabled", DataType::Boolean, false),
        ]));
        let event = change_event(&serde_json::json!({
            "id": "app-1",
            "api_key": FAKE_SECRET,
            "api_key_2": FAKE_SECRET,
        }));
        let err = vector_to_change_batch(&table_schema, &["id".to_string()], &[&event], None)
            .expect_err("a row without a non-nullable column must fail");
        let err = crate::cdc::StreamError::Connector {
            connector: "Debezium",
            source: Box::new(err),
        };
        for rendered in [err.to_string(), format!("{err:?}")] {
            assert!(
                !rendered.contains(FAKE_SECRET),
                "row value leaked: {rendered}"
            );
            assert!(!rendered.contains("app-1"), "row value leaked: {rendered}");
            assert!(rendered.contains("ip_allow_list_enabled"), "{rendered}");
        }
    }

    /// A `json_object` catch-all column folds every non-declared `after` field
    /// into one sorted-JSON string column on the Debezium change path.
    #[test]
    fn json_nesting_folds_into_catch_all() {
        // Projected (exposed) data schema: declared `id` + catch-all `data`.
        let table_schema: SchemaRef = Arc::new(Schema::new(vec![
            ArrowField::new("id", DataType::Utf8, true),
            ArrowField::new("data", DataType::Utf8, true),
        ]));
        let projection = SchemaProjection::new(
            vec![
                ProjectedColumn {
                    output_name: "id".to_string(),
                    source: ColumnSource::Field,
                    declared_type: Some(DataType::Utf8),
                    nullable: true,
                },
                ProjectedColumn {
                    output_name: "data".to_string(),
                    source: ColumnSource::JsonObject,
                    declared_type: None,
                    nullable: true,
                },
            ],
            &["id".to_string()],
        )
        .expect("projection");

        let change = change_event(&serde_json::json!({
            "id": "row1",
            "zeta": 2,
            "alpha": 1
        }));

        let batch = to_change_batch(
            &table_schema,
            &["id".to_string()],
            &change,
            Some(&projection),
        )
        .expect("change batch");
        let data = batch.data(0);

        let id = data
            .column(data.schema().index_of("id").expect("id col"))
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("id utf8");
        assert_eq!(id.value(0), "row1");

        let catch_all = data
            .column(data.schema().index_of("data").expect("data col"))
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("data utf8");
        // non-declared fields, alphabetically sorted
        assert_eq!(catch_all.value(0), r#"{"alpha":1,"zeta":2}"#);
    }

    /// Table schema used by the CDC-semantics tests below. Both columns are
    /// nullable so a partial before-image still builds.
    fn orders_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            ArrowField::new("id", DataType::Int32, true),
            ArrowField::new("name", DataType::Utf8, true),
        ]))
    }

    /// A Debezium event with an explicit op and before/after images.
    fn event(op: &str, before: serde_json::Value, after: serde_json::Value) -> ChangeEvent {
        let mut value = serde_json::json!({"op": op, "ts_ms": 0});
        value["before"] = before;
        value["after"] = after;
        ChangeEvent::from_json_value(value).expect("valid change event")
    }

    fn id_of(batch: &arrow::array::RecordBatch) -> Option<i32> {
        let col = batch
            .column(batch.schema().index_of("id").expect("id col"))
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .expect("id is Int32");
        (!col.is_null(0)).then(|| col.value(0))
    }

    fn name_of(batch: &arrow::array::RecordBatch) -> Option<String> {
        let col = batch
            .column(batch.schema().index_of("name").expect("name col"))
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name is Utf8");
        (!col.is_null(0)).then(|| col.value(0).to_string())
    }

    /// A delete's row image lives in `before`; `after` is null. Reading the
    /// delete off `after` would emit an all-null key and delete the wrong row
    /// (or nothing at all).
    #[test]
    fn a_delete_row_carries_the_before_image() {
        let change = event(
            "d",
            serde_json::json!({"id": 1, "name": "old"}),
            serde_json::Value::Null,
        );

        for primary_key in [vec!["id".to_string()], vec![]] {
            let batch = to_change_batch(&orders_schema(), &primary_key, &change, None)
                .expect("change batch");

            assert_eq!(batch.record.num_rows(), 1);
            assert_eq!(batch.op(0).to_string(), "d");
            assert_eq!(batch.primary_keys(0), primary_key);
            let data = batch.data(0);
            assert_eq!(id_of(&data), Some(1));
            assert_eq!(name_of(&data), Some("old".to_string()));
        }
    }

    /// A table with a required key, and a required and a nullable column of
    /// each kind a delete's before image has been seen to carry.
    fn accounts_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("name", DataType::Utf8, false),
            ArrowField::new("balance", DataType::Float64, false),
            ArrowField::new("open", DataType::Boolean, false),
            ArrowField::new(
                "at",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
                false,
            ),
            ArrowField::new("price", DataType::Decimal128(10, 2), false),
            ArrowField::new(
                "tags",
                DataType::List(Arc::new(ArrowField::new("item", DataType::Utf8, true))),
                false,
            ),
            ArrowField::new("note", DataType::Utf8, true),
            ArrowField::new("ratio", DataType::Float32, true),
        ]))
    }

    /// Each column of a row of `batch` with its value as Arrow prints it, to
    /// compare every column of the row at once. A NULL prints as `NULL`.
    fn row_values(batch: &ChangeBatch, row: usize) -> Vec<(String, String)> {
        use arrow::util::display::{ArrayFormatter, FormatOptions};

        let data = batch.data(row);
        let options = FormatOptions::default().with_null("NULL");
        data.schema()
            .fields()
            .iter()
            .zip(data.columns())
            .map(|(field, column)| {
                let formatter =
                    ArrayFormatter::try_new(column.as_ref(), &options).expect("a formatter");
                (field.name().clone(), formatter.value(0).to_string())
            })
            .collect()
    }

    fn values(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(column, value)| ((*column).to_string(), (*value).to_string()))
            .collect()
    }

    /// What `change` decodes to as one event and as one of a batch: the row it
    /// carries, or the kind of error that refuses it.
    fn decoded_alone_and_in_a_batch(
        schema: &SchemaRef,
        pk: &[String],
        change: &ChangeEvent,
    ) -> [Result<Vec<(String, String)>, &'static str>; 2] {
        [
            to_change_batch(schema, pk, change, None),
            vector_to_change_batch(schema, pk, &[change], None),
        ]
        .map(|batch| {
            batch
                .map(|batch| row_values(&batch, 0))
                .map_err(|err| err.kind())
        })
    }

    /// A delete is read like any other event: its key, and every other column
    /// of its before image. An image with a value its column is not read from
    /// refuses the delete and never panics, whether the value is of the wrong
    /// type or a `null` for a required column. The delete does not go by its
    /// key alone: an image the table cannot read may be the image of another
    /// table, whose key is not this one.
    #[test]
    fn a_delete_whose_before_image_cannot_be_read_is_refused() {
        let schema = accounts_schema();
        let pk = ["id".to_string()];
        let before_images = [
            // A `null` for every required column.
            (
                serde_json::json!({"id": 7, "name": null, "balance": null, "open": null,
                    "at": null, "price": null, "tags": null, "note": null, "ratio": null}),
                "null_in_required_column",
            ),
            // A value of the wrong type in every other column.
            (
                serde_json::json!({"id": 7, "name": 5, "balance": "75.25", "open": "yes",
                    "at": "not a time", "price": true, "tags": "a,b", "note": {"a": 1},
                    "ratio": [1.5]}),
                "column_type_mismatch",
            ),
            // One value of the wrong type, in a nullable column, among values
            // that can be read.
            (
                serde_json::json!({"id": 7, "name": "n", "balance": 1.5, "open": true,
                    "at": "2026-12-23T06:00:00Z", "price": 12.5, "tags": ["a"], "note": 5,
                    "ratio": 0.5}),
                "column_type_mismatch",
            ),
            // An element of the wrong type inside an array.
            (
                serde_json::json!({"id": 7, "name": "n", "balance": 1.5, "open": true,
                    "at": "2026-12-23T06:00:00Z", "price": 12.5, "tags": ["a", 5], "note": null,
                    "ratio": null}),
                "column_type_mismatch",
            ),
        ];
        for (before, refusal) in before_images {
            let change = event("d", before.clone(), serde_json::Value::Null);
            assert_eq!(
                decoded_alone_and_in_a_batch(&schema, &pk, &change),
                [Err(refusal), Err(refusal)],
                "{before}"
            );
        }
    }

    /// The image a Debezium connector sent for `DELETE FROM ck WHERE version =
    /// 40000` after its source widened `version` to an integer and made the
    /// primary key `(id, version)`, read with the table's earlier schema, where
    /// `version` is a `smallint` and the key is `id`. The source still has the
    /// row `(7, 1)`, which a delete by `id` alone would remove, so the value
    /// `version` cannot hold must refuse the delete.
    #[test]
    fn a_delete_from_a_table_whose_key_changed_does_not_go_by_the_earlier_key() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("version", DataType::Int16, false),
        ]));
        let pk = ["id".to_string()];
        let change = event(
            "d",
            serde_json::json!({"id": 7, "version": 40000}),
            serde_json::Value::Null,
        );

        let err = to_change_batch(&schema, &pk, &change, None)
            .expect_err("a version its column cannot hold must refuse the delete");

        assert!(
            matches!(&err, Error::ColumnTypeMismatch { column, .. } if column == "version"),
            "{err:?}"
        );
        assert_eq!(
            decoded_alone_and_in_a_batch(&schema, &pk, &change),
            [Err("column_type_mismatch"), Err("column_type_mismatch")]
        );
        // A delete of a row this table holds is carried whole.
        let change = event(
            "d",
            serde_json::json!({"id": 8, "version": 2}),
            serde_json::Value::Null,
        );
        let row = values(&[("id", "8"), ("version", "2")]);
        assert_eq!(
            decoded_alone_and_in_a_batch(&schema, &pk, &change),
            [Ok(row.clone()), Ok(row)]
        );
    }

    /// A before image that can be read is carried whole: what a connector
    /// sends under the default replica identity (the key and a placeholder for
    /// each required column), and a row's values under `REPLICA IDENTITY
    /// FULL`, a float that is not finite among them.
    #[test]
    fn a_keyed_delete_whose_before_image_can_be_read_carries_it_whole() {
        let schema = accounts_schema();
        let pk = ["id".to_string()];
        let placeholders = serde_json::json!({"id": 8, "name": "", "balance": 0.0, "open": false,
            "at": "1970-01-01T00:00:00Z", "price": "AA==", "tags": [], "note": null,
            "ratio": null});
        let full = serde_json::json!({"id": 9, "name": "n", "balance": "NaN", "open": true,
            "at": "2026-12-23T06:00:00Z", "price": 12.5, "tags": ["a", null], "note": "x",
            "ratio": "-Infinity"});
        let [placeholders, full] =
            [placeholders, full].map(|before| event("d", before, serde_json::Value::Null));

        let batch = vector_to_change_batch(&schema, &pk, &[&placeholders, &full], None)
            .expect("two deletes decode");

        assert_eq!(batch.record.num_rows(), 2);
        for row in 0..2 {
            assert_eq!(batch.op(row).to_string(), "d");
            assert_eq!(batch.primary_keys(row), pk);
        }
        assert_eq!(
            row_values(&batch, 0),
            values(&[
                ("id", "8"),
                ("name", ""),
                ("balance", "0.0"),
                ("open", "false"),
                ("at", "1970-01-01T00:00:00"),
                ("price", "0.00"),
                ("tags", "[]"),
                ("note", "NULL"),
                ("ratio", "NULL"),
            ])
        );
        assert_eq!(
            row_values(&batch, 1),
            values(&[
                ("id", "9"),
                ("name", "n"),
                ("balance", "NaN"),
                ("open", "true"),
                ("at", "2026-12-23T06:00:00"),
                ("price", "12.50"),
                ("tags", "[a, NULL]"),
                ("note", "x"),
                ("ratio", "-inf"),
            ])
        );
        for (row, change) in [&placeholders, &full].into_iter().enumerate() {
            let alone = to_change_batch(&schema, &pk, change, None).expect("a delete decodes");
            assert_eq!(row_values(&alone, 0), row_values(&batch, row));
        }
    }

    /// A batch is refused by its first event that cannot be read. Here that
    /// is the delete, and not the create after it. Decoded alone, as an event
    /// read from Kafka is, each is refused by its own value.
    #[test]
    fn a_batch_is_refused_by_a_delete_whose_image_cannot_be_read() {
        let schema = accounts_schema();
        let pk = ["id".to_string()];
        let readable = event(
            "d",
            serde_json::json!({"id": 8, "name": "", "balance": 0.0, "open": false,
                "at": "1970-01-01T00:00:00Z", "price": "AA==", "tags": []}),
            serde_json::Value::Null,
        );
        let delete = event(
            "d",
            serde_json::json!({"id": 7, "name": 5, "balance": 0.0, "open": false,
                "at": "1970-01-01T00:00:00Z", "price": "AA==", "tags": []}),
            serde_json::Value::Null,
        );
        let create = event(
            "c",
            serde_json::Value::Null,
            serde_json::json!({"id": 8, "name": "n", "balance": "75.25", "open": true,
                "at": "2026-12-23T06:00:00Z", "price": 12.5, "tags": []}),
        );
        let refused_by = |result: crate::debezium::arrow::Result<ChangeBatch>| match result {
            Err(Error::ColumnTypeMismatch { column, .. }) => column,
            Err(other) => panic!("unexpected error: {other}"),
            Ok(batch) => panic!("decoded {} rows", batch.record.num_rows()),
        };

        assert_eq!(
            refused_by(vector_to_change_batch(
                &schema,
                &pk,
                &[&readable, &delete, &create],
                None
            )),
            "name"
        );
        assert_eq!(
            refused_by(to_change_batch(&schema, &pk, &delete, None)),
            "name"
        );
        assert_eq!(
            refused_by(to_change_batch(&schema, &pk, &create, None)),
            "balance"
        );
    }

    /// The key is what a delete acts on, so a key its column cannot hold
    /// refuses the delete: the wrong row, or no row, would be deleted.
    #[test]
    fn a_keyed_delete_whose_key_its_column_cannot_hold_is_refused() {
        let schema = accounts_schema();
        let pk = ["id".to_string()];
        let cases = [
            serde_json::json!({"id": "7", "name": "n"}),
            serde_json::json!({"id": 7.5, "name": "n"}),
            serde_json::json!({"id": 4_294_967_296_i64, "name": "n"}),
        ];
        for before in cases {
            let change = event("d", before.clone(), serde_json::Value::Null);
            let err = to_change_batch(&schema, &pk, &change, None)
                .expect_err("a delete whose key cannot be read must fail");
            assert!(
                matches!(&err, Error::ColumnTypeMismatch { column, .. } if column == "id"),
                "{before}: {err:?}"
            );
        }

        // Each column of a compound key is read.
        let pk = ["id".to_string(), "name".to_string()];
        let change = event(
            "d",
            serde_json::json!({"id": 7, "name": 5}),
            serde_json::Value::Null,
        );
        let err = to_change_batch(&schema, &pk, &change, None)
            .expect_err("a delete whose second key column cannot be read must fail");
        assert!(
            matches!(&err, Error::ColumnTypeMismatch { column, .. } if column == "name"),
            "{err:?}"
        );
    }

    /// No kind of key carries a delete alone. Every image here has a number
    /// for the text column `code`, and a key its column is read from.
    #[test]
    fn a_delete_whose_image_cannot_be_read_is_refused_whatever_its_key() {
        use arrow::datatypes::TimeUnit;

        for (key, sent) in [
            (DataType::Int16, serde_json::json!(7)),
            (
                DataType::Int64,
                serde_json::json!(9_007_199_254_740_993_i64),
            ),
            (DataType::Utf8, serde_json::json!("1.249")),
            (DataType::Boolean, serde_json::json!(true)),
            (DataType::Date32, serde_json::json!(19_900)),
            (DataType::Decimal128(10, 2), serde_json::json!(1.24)),
            (DataType::Float64, serde_json::json!(1.5)),
            (
                DataType::Timestamp(TimeUnit::Microsecond, None),
                serde_json::json!("2026-12-23T06:00:00Z"),
            ),
            (DataType::Binary, serde_json::json!("fA==")),
        ] {
            let schema: SchemaRef = Arc::new(Schema::new(vec![
                ArrowField::new("id", key.clone(), false),
                ArrowField::new("code", DataType::Utf8, true),
            ]));
            let change = event(
                "d",
                serde_json::json!({ "id": sent, "code": 7 }),
                serde_json::Value::Null,
            );
            let err = to_change_batch(&schema, &["id".to_string()], &change, None)
                .expect_err("a delete with a value its column cannot hold must fail");
            assert!(
                matches!(&err, Error::ColumnTypeMismatch { column, .. } if column == "code"),
                "{key}: {err:?}"
            );
        }
    }

    /// A delete applied by primary key names its row by the key, so its key
    /// is never a NULL. A key column that is null, or absent where the column
    /// would be NULL or has no default, refuses the delete, whether or not
    /// the rest of the image can be read. A required key column that is absent
    /// takes its declared default, as it does in a create: an event from
    /// before the column joined the table does not carry it, and the rows of
    /// that time hold the default.
    #[test]
    fn a_keyed_delete_that_does_not_carry_its_key_is_refused() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            ArrowField::new("id", DataType::Int64, true),
            ArrowField::new("region", DataType::Utf8, false),
            ArrowField::new("amount", DataType::Float64, true),
        ]));
        let declared: Vec<crate::debezium::change_event::Field> =
            serde_json::from_value(serde_json::json!([
                {"type": "int64", "optional": false, "default": 0, "field": "id"},
                {"type": "string", "optional": false, "default": "default", "field": "region"},
            ]))
            .expect("row fields");
        let defaults: ColumnDefaults = crate::debezium::arrow::column_defaults(&declared);
        let refusal = |pk: &[&str], before: serde_json::Value| {
            let pk: Vec<String> = pk.iter().map(ToString::to_string).collect();
            let change = event("d", before.clone(), serde_json::Value::Null);
            let err = to_change_batch_with_defaults(&schema, &pk, &change, None, &defaults)
                .expect_err("a delete that does not carry its key must fail");
            match err {
                Error::DeleteKeyNotCarried { column } => column,
                other => panic!("{before}: {other:?}"),
            }
        };

        for before in [
            // The rest of the image can be read.
            serde_json::json!({"region": "eu", "amount": 1.5}),
            serde_json::json!({"id": null, "region": "eu", "amount": 1.5}),
            // The rest of the image cannot be read either.
            serde_json::json!({"region": "eu", "amount": "wrong"}),
            serde_json::json!({"id": null, "region": 5, "amount": "wrong"}),
            serde_json::json!({}),
        ] {
            assert_eq!(refusal(&["id"], before), "id");
        }
        // Each column of a compound key, in the order of the key. `region` is
        // required: a null refuses the delete, and so does its absence when
        // it has no default.
        assert_eq!(
            refusal(
                &["id", "region"],
                serde_json::json!({"id": 7, "region": null})
            ),
            "region"
        );
        let compound = ["id".to_string(), "region".to_string()];
        let change = event("d", serde_json::json!({"id": 7}), serde_json::Value::Null);
        let err = to_change_batch(&schema, &compound, &change, None)
            .expect_err("a required key column without a default must be carried");
        assert!(
            matches!(&err, Error::DeleteKeyNotCarried { column } if column == "region"),
            "{err:?}"
        );
        // With its default, a create and a delete from before `region` joined
        // the table name the same row.
        for op in ["c", "d"] {
            let (before, after) = if op == "d" {
                (serde_json::json!({"id": 7}), serde_json::Value::Null)
            } else {
                (serde_json::Value::Null, serde_json::json!({"id": 7}))
            };
            let batch = to_change_batch_with_defaults(
                &schema,
                &compound,
                &event(op, before, after),
                None,
                &defaults,
            )
            .expect("an absent required key column takes its default");
            assert_eq!(
                row_values(&batch, 0),
                values(&[("id", "7"), ("region", "default"), ("amount", "NULL")]),
                "{op}"
            );
        }
        assert_eq!(
            refusal(
                &["id", "region"],
                serde_json::json!({"region": null, "amount": "wrong"})
            ),
            "id"
        );

        // The message names the column and what to send.
        let change = event(
            "d",
            serde_json::json!({"amount": 1.5}),
            serde_json::Value::Null,
        );
        let err = to_change_batch(&schema, &["id".to_string()], &change, None)
            .expect_err("a delete that does not carry its key must fail");
        assert_eq!(err.kind(), "delete_key_not_carried");
        assert_eq!(
            err.to_string(),
            "column 'id' is a primary key column, but a delete event carries no value for it in `before`. A delete is applied by its primary key, so send every primary key column in `before`. See: https://spiceai.org/docs/features/cdc/debezium-ingest"
        );
        assert_eq!(
            err.skip_cause(),
            "delete_key_not_carried: column 'id' is a primary key column, but a delete event carries no value for it in `before`"
        );

        // Another event's absent column still takes its default or a NULL.
        let pk = ["id".to_string()];
        let change = event("c", serde_json::Value::Null, serde_json::json!({"id": 7}));
        let batch = to_change_batch_with_defaults(&schema, &pk, &change, None, &defaults)
            .expect("a create takes the default of an absent required column");
        assert_eq!(
            row_values(&batch, 0),
            values(&[("id", "7"), ("region", "default"), ("amount", "NULL")])
        );
        // A delete that carries its key is still refused by a value of its
        // image that cannot be read, also when a key column it does not carry
        // takes its default.
        let change = event(
            "d",
            serde_json::json!({"id": 7, "amount": "wrong"}),
            serde_json::Value::Null,
        );
        for pk in [&pk[..], &compound[..]] {
            let err = to_change_batch_with_defaults(&schema, pk, &change, None, &defaults)
                .expect_err("the image cannot be read");
            assert!(
                matches!(&err, Error::ColumnTypeMismatch { column, .. } if column == "amount"),
                "{pk:?}: {err:?}"
            );
        }
    }

    /// Without a primary key a delete matches on the whole row, so every
    /// column of the before image is read and can refuse it.
    #[test]
    fn a_keyless_delete_reads_the_whole_before_image() {
        let change = event(
            "d",
            serde_json::json!({"id": 7, "name": 5}),
            serde_json::Value::Null,
        );
        let err = to_change_batch(&orders_schema(), &[], &change, None)
            .expect_err("a keyless delete with a value its column cannot hold must fail");
        assert_eq!(err.kind(), "column_type_mismatch", "{err}");
    }

    /// A keyed update is applied from its after image alone, so nothing in its
    /// before image can refuse it. A keyless update deletes the row its before
    /// image describes, so every column of that image is read.
    #[test]
    fn an_update_reads_its_before_image_only_without_a_primary_key() {
        let change = event(
            "u",
            serde_json::json!({"id": "wrong", "name": 5}),
            serde_json::json!({"id": 1, "name": "new"}),
        );

        let batch = to_change_batch(&orders_schema(), &["id".to_string()], &change, None)
            .expect("a keyed update does not read its before image");
        assert_eq!(batch.record.num_rows(), 1);
        assert_eq!(batch.op(0).to_string(), "u");
        let data = batch.data(0);
        assert_eq!(id_of(&data), Some(1));
        assert_eq!(name_of(&data), Some("new".to_string()));

        let err = to_change_batch(&orders_schema(), &[], &change, None)
            .expect_err("a keyless update with a before image its columns cannot hold must fail");
        assert_eq!(err.kind(), "column_type_mismatch", "{err}");
    }

    /// Without a before-image a delete has no key to delete by. Emitting an
    /// all-null row instead would silently drop the deletion.
    #[test]
    fn a_delete_without_a_before_image_is_an_error() {
        let change = event("d", serde_json::Value::Null, serde_json::Value::Null);

        let err = to_change_batch(&orders_schema(), &["id".to_string()], &change, None)
            .expect_err("a delete with no before image must fail");
        assert!(
            matches!(err, Error::DeleteOpWithoutBeforeField),
            "unexpected error: {err}"
        );
    }

    /// With a primary key the accelerator can locate the row itself, so an
    /// update stays a single `u` row built from the after-image.
    #[test]
    fn a_keyed_update_emits_one_row_from_the_after_image() {
        let change = event(
            "u",
            serde_json::json!({"id": 1, "name": "old"}),
            serde_json::json!({"id": 1, "name": "new"}),
        );

        let batch = to_change_batch(&orders_schema(), &["id".to_string()], &change, None)
            .expect("change batch");

        assert_eq!(batch.record.num_rows(), 1);
        assert_eq!(batch.op(0).to_string(), "u");
        let data = batch.data(0);
        assert_eq!(id_of(&data), Some(1));
        assert_eq!(name_of(&data), Some("new".to_string()));
    }

    /// Without a primary key there is no way to address the existing row, so
    /// an update becomes a delete of the exact old row followed by a create of
    /// the new one. Emitting only the create would duplicate the row.
    #[test]
    fn a_keyless_update_is_split_into_a_delete_of_before_and_a_create_of_after() {
        let change = event(
            "u",
            serde_json::json!({"id": 1, "name": "old"}),
            serde_json::json!({"id": 1, "name": "new"}),
        );

        let batch = to_change_batch(&orders_schema(), &[], &change, None).expect("change batch");

        assert_eq!(batch.record.num_rows(), 2, "one delete plus one create");
        assert_eq!(batch.op(0).to_string(), "d");
        assert_eq!(name_of(&batch.data(0)), Some("old".to_string()));
        assert_eq!(batch.op(1).to_string(), "c");
        assert_eq!(name_of(&batch.data(1)), Some("new".to_string()));
    }

    /// A keyless update needs the full before-image to build its delete leg.
    /// Falling back to the after-image would delete a row that never existed
    /// and leave the stale row behind.
    #[test]
    fn a_keyless_update_without_a_before_image_is_an_error() {
        let change = event(
            "u",
            serde_json::Value::Null,
            serde_json::json!({"id": 1, "name": "new"}),
        );

        let err = to_change_batch(&orders_schema(), &[], &change, None)
            .expect_err("a keyless update with no before image must fail");
        assert!(
            matches!(err, Error::UpdateOpWithoutBeforeField),
            "unexpected error: {err}"
        );
    }

    /// A keyed update keeps its before-image requirement scoped to the keyless
    /// path — the accelerator addresses the row by key, so no before-image is
    /// needed.
    #[test]
    fn a_keyed_update_does_not_require_a_before_image() {
        let change = event(
            "u",
            serde_json::Value::Null,
            serde_json::json!({"id": 1, "name": "new"}),
        );

        let batch = to_change_batch(&orders_schema(), &["id".to_string()], &change, None)
            .expect("change batch");
        assert_eq!(batch.record.num_rows(), 1);
        assert_eq!(batch.op(0).to_string(), "u");
    }

    #[test]
    fn a_snapshot_read_row_uses_the_after_image() {
        let change = event(
            "r",
            serde_json::Value::Null,
            serde_json::json!({"id": 5, "name": "snapshot"}),
        );

        let batch = to_change_batch(&orders_schema(), &["id".to_string()], &change, None)
            .expect("change batch");

        assert_eq!(batch.op(0).to_string(), "r");
        assert_eq!(id_of(&batch.data(0)), Some(5));
    }

    #[test]
    fn every_row_carries_the_declared_primary_key_names() {
        let change = event(
            "c",
            serde_json::Value::Null,
            serde_json::json!({"id": 1, "name": "a"}),
        );
        let keys = vec!["id".to_string(), "name".to_string()];

        let batch = to_change_batch(&orders_schema(), &keys, &change, None).expect("change batch");

        assert!(batch.has_primary_keys(0));
        assert_eq!(batch.primary_keys(0), keys);
    }

    /// A keyless row must report *no* primary keys, so the write path routes it
    /// down the keyless (full-row match) branch instead of keying on nothing.
    #[test]
    fn a_keyless_row_reports_no_primary_keys() {
        let change = event(
            "c",
            serde_json::Value::Null,
            serde_json::json!({"id": 1, "name": "a"}),
        );

        let batch = to_change_batch(&orders_schema(), &[], &change, None).expect("change batch");

        assert!(!batch.has_primary_keys(0));
        assert_eq!(batch.primary_keys(0), [] as [String; 0]);
    }

    /// CDC is order-sensitive: a create followed by a delete of the same key
    /// must not be reordered, or the row survives a deletion it should not.
    #[test]
    fn a_vector_of_events_keeps_its_order() {
        let schema = orders_schema();
        let keys = vec!["id".to_string()];
        let create = event(
            "c",
            serde_json::Value::Null,
            serde_json::json!({"id": 1, "name": "a"}),
        );
        let delete = event(
            "d",
            serde_json::json!({"id": 1, "name": "a"}),
            serde_json::Value::Null,
        );
        let recreate = event(
            "c",
            serde_json::Value::Null,
            serde_json::json!({"id": 1, "name": "b"}),
        );

        let batch = vector_to_change_batch(&schema, &keys, &[&create, &delete, &recreate], None)
            .expect("change batch");

        assert_eq!(batch.record.num_rows(), 3);
        let ops: Vec<String> = (0..3).map(|row| batch.op(row).to_string()).collect();
        assert_eq!(ops, vec!["c", "d", "c"]);
        assert_eq!(name_of(&batch.data(0)), Some("a".to_string()));
        assert_eq!(name_of(&batch.data(2)), Some("b".to_string()));
    }

    /// The keyless-update expansion also applies mid-vector, so a batch of N
    /// events can emit more than N rows.
    #[test]
    fn a_keyless_update_expands_to_two_rows_inside_a_vector() {
        let schema = orders_schema();
        let create = event(
            "c",
            serde_json::Value::Null,
            serde_json::json!({"id": 1, "name": "a"}),
        );
        let update = event(
            "u",
            serde_json::json!({"id": 1, "name": "a"}),
            serde_json::json!({"id": 1, "name": "b"}),
        );

        let batch =
            vector_to_change_batch(&schema, &[], &[&create, &update], None).expect("change batch");

        assert_eq!(batch.record.num_rows(), 3, "create + (delete, create)");
        let ops: Vec<String> = (0..3).map(|row| batch.op(row).to_string()).collect();
        assert_eq!(ops, vec!["c", "d", "c"]);
    }

    /// A column absent from the change event is filled with null rather than
    /// failing the batch — the source may add columns before the dataset schema
    /// is updated.
    #[test]
    fn a_column_missing_from_the_event_becomes_null() {
        let change = event("c", serde_json::Value::Null, serde_json::json!({"id": 1}));

        let batch = to_change_batch(&orders_schema(), &["id".to_string()], &change, None)
            .expect("change batch");

        let data = batch.data(0);
        assert_eq!(id_of(&data), Some(1));
        assert_eq!(name_of(&data), None, "absent column is null, not an error");
    }

    /// An explicit JSON null in the event becomes an Arrow null, preserving SQL
    /// NULL semantics through the CDC path.
    #[test]
    fn an_explicit_json_null_becomes_an_arrow_null() {
        let change = event(
            "c",
            serde_json::Value::Null,
            serde_json::json!({"id": 1, "name": null}),
        );

        let batch = to_change_batch(&orders_schema(), &["id".to_string()], &change, None)
            .expect("change batch");

        assert_eq!(name_of(&batch.data(0)), None);
    }

    /// A Debezium create event for `{id, at}` whose `at` field has the given
    /// semantic type.
    fn timestamp_event(id: i32, semantic_type: &str, at: i64) -> ChangeEvent {
        let row = serde_json::json!({"type": "struct", "optional": true, "fields": [
            {"type": "int32", "optional": false, "field": "id"},
            {"type": "int64", "optional": true, "name": semantic_type, "field": "at"},
        ]});
        let value = serde_json::json!({
            "schema": {"type": "struct", "optional": false, "fields": [
                {"field": "before", "type": "struct", "optional": true, "fields": row["fields"]},
                {"field": "after", "type": "struct", "optional": true, "fields": row["fields"]},
            ]},
            "payload": {"before": null, "after": {"id": id, "at": at}, "op": "c", "ts_ms": 0},
        });
        serde_json::from_value(value).expect("valid change event")
    }

    /// The semantic types resolved for one event schema are reused only for
    /// events with that schema: when the source changes a column from
    /// microseconds to milliseconds mid-batch, each event keeps its own unit.
    #[test]
    fn each_event_schema_in_a_batch_keeps_its_own_timestamp_unit() {
        const MICROS: &str = "io.debezium.time.MicroTimestamp";
        const MILLIS: &str = "io.debezium.time.Timestamp";
        let events = [
            timestamp_event(1, MICROS, 1_795_035_600_123_456),
            timestamp_event(2, MICROS, 1_795_035_600_123_457),
            timestamp_event(3, MILLIS, 1_795_035_600_124),
            timestamp_event(4, MICROS, 1_795_035_600_125_000),
        ];
        assert!(
            Arc::ptr_eq(
                events[0].schema.as_ref().expect("schema"),
                events[1].schema.as_ref().expect("schema")
            ),
            "consecutive events with an identical schema share it"
        );
        let table_schema: SchemaRef = Arc::new(Schema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new(
                "at",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
        ]));
        let refs: Vec<&ChangeEvent> = events.iter().collect();

        let batch = vector_to_change_batch(&table_schema, &["id".to_string()], &refs, None)
            .expect("change batch");

        let at: Vec<i64> = (0..events.len())
            .map(|row| {
                let data = batch.data(row);
                data.column(1)
                    .as_any()
                    .downcast_ref::<arrow::array::TimestampNanosecondArray>()
                    .expect("at is Timestamp(ns)")
                    .value(0)
            })
            .collect();
        assert_eq!(
            at,
            vec![
                1_795_035_600_123_456_000,
                1_795_035_600_123_457_000,
                1_795_035_600_124_000_000,
                1_795_035_600_125_000_000,
            ]
        );
    }

    const SECRET: &str = "s3cr3t-token-value";

    fn required_id_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![ArrowField::new(
            "id",
            DataType::Int32,
            false,
        )]))
    }

    /// HTTP ingest still uses [`vector_to_change_batch`]: one bad event fails the
    /// whole vector. The Kafka changes stream decodes per event instead.
    #[test]
    fn vector_to_change_batch_fails_the_whole_chunk_when_one_event_is_bad() {
        let schema = required_id_schema();
        let pk = ["id".to_string()];
        let valid = event("c", serde_json::Value::Null, serde_json::json!({"id": 1}));
        let bad = event(
            "c",
            serde_json::Value::Null,
            serde_json::json!({"secret": SECRET}),
        );
        let later = event("c", serde_json::Value::Null, serde_json::json!({"id": 3}));
        let err = vector_to_change_batch(&schema, &pk, &[&valid, &bad, &later], None)
            .expect_err("one bad event must fail the whole vector");
        assert_eq!(err.kind(), "missing_required_field");
    }

    #[test]
    fn decoding_each_event_keeps_valid_neighbors_of_a_bad_event() {
        let schema = required_id_schema();
        let pk = ["id".to_string()];
        let valid = event("c", serde_json::Value::Null, serde_json::json!({"id": 1}));
        let bad = event(
            "c",
            serde_json::Value::Null,
            serde_json::json!({"secret": SECRET}),
        );
        let later = event("c", serde_json::Value::Null, serde_json::json!({"id": 3}));

        let mut ids = Vec::new();
        let mut skipped_kind = None;
        for change in [&valid, &bad, &later] {
            match to_change_batch(&schema, &pk, change, None) {
                Ok(batch) => ids.push(id_of(&batch.data(0))),
                Err(err) => {
                    assert_eq!(err.kind(), "missing_required_field");
                    assert!(
                        !err.kind().contains(SECRET),
                        "kind must not carry the field value, got {}",
                        err.kind()
                    );
                    skipped_kind = Some(err.kind());
                }
            }
        }
        assert_eq!(ids, vec![Some(1), Some(3)]);
        assert_eq!(skipped_kind, Some("missing_required_field"));
    }

    /// A Debezium envelope for one `apps` row whose embedded row schema is
    /// `row_fields`, as a JSON-converter event carries it.
    fn apps_event(row_fields: &serde_json::Value, after: &serde_json::Value) -> ChangeEvent {
        let value = serde_json::json!({
            "schema": {"type": "struct", "optional": false, "fields": [
                {"field": "before", "type": "struct", "optional": true, "fields": row_fields},
                {"field": "after", "type": "struct", "optional": true, "fields": row_fields},
            ]},
            "payload": {"before": null, "after": after, "op": "u", "ts_ms": 0},
        });
        serde_json::from_value(value).expect("valid change event")
    }

    /// An event's own schema says whether a string in a float column names a
    /// float: `"NaN"` from a source field that is a `double` is stored as the
    /// float, and from one that is a `string` it is refused as text.
    #[test]
    fn a_float_name_is_read_by_what_the_event_schema_says_of_its_source_field() {
        use arrow::array::AsArray;

        let table: SchemaRef = Arc::new(Schema::new(vec![
            ArrowField::new("id", DataType::Int64, false),
            ArrowField::new("amount", DataType::Float64, true),
        ]));
        let pk = ["id".to_string()];
        let row_fields = |amount: &str| {
            serde_json::json!([
                {"type": "int64", "optional": false, "field": "id"},
                {"type": amount, "optional": true, "field": "amount"},
            ])
        };
        let after = serde_json::json!({"id": 1, "amount": "NaN"});

        let from_double = apps_event(&row_fields("double"), &after);
        let from_string = apps_event(&row_fields("string"), &after);
        let batch = vector_to_change_batch(&table, &pk, &[&from_double], None)
            .expect("a double source field carries the string");
        let stored = batch
            .data(0)
            .column(1)
            .as_primitive::<arrow::datatypes::Float64Type>()
            .clone();
        assert!(stored.value(0).is_nan() && stored.null_count() == 0);

        // Each event of a batch is read by its own schema.
        for events in [vec![&from_string], vec![&from_double, &from_string]] {
            let err = vector_to_change_batch(&table, &pk, &events, None)
                .expect_err("a string source field carries text");
            assert!(
                matches!(&err, Error::ColumnTypeMismatch { column, .. } if column == "amount"),
                "{err:?}"
            );
        }
    }

    /// A float is read from either image, so a float name is refused when
    /// either image's struct in the event's schema says the source field is
    /// not a float. Debezium declares one row struct for both images; an
    /// envelope from another producer may describe only `before`, or describe
    /// the two differently.
    #[test]
    fn a_float_name_is_refused_when_either_image_of_the_schema_says_no_float() {
        let table: SchemaRef = Arc::new(Schema::new(vec![
            ArrowField::new("id", DataType::Int64, false),
            ArrowField::new("amount", DataType::Float64, true),
        ]));
        let pk = ["id".to_string()];
        let image = |name: &str, amount: &str| {
            serde_json::json!({"field": name, "type": "struct", "optional": true, "fields": [
                {"type": "int64", "optional": false, "field": "id"},
                {"type": amount, "optional": true, "field": "amount"},
            ]})
        };
        let event = |images: &[serde_json::Value], op: &str| -> ChangeEvent {
            let row = serde_json::json!({"id": 1, "amount": "NaN"});
            let (before, after) = if op == "d" {
                (row, serde_json::Value::Null)
            } else {
                (serde_json::Value::Null, row)
            };
            serde_json::from_value(serde_json::json!({
                "schema": {"type": "struct", "optional": false, "fields": images},
                "payload": {"before": before, "after": after, "op": op, "ts_ms": 0},
            }))
            .expect("valid change event")
        };

        let floats = [
            vec![image("before", "double")],
            vec![image("after", "double")],
            vec![image("before", "double"), image("after", "double")],
        ];
        for images in &floats {
            for op in ["c", "d"] {
                let decoded = decoded_alone_and_in_a_batch(&table, &pk, &event(images, op));
                let row = Ok(values(&[("id", "1"), ("amount", "NaN")]));
                assert_eq!(decoded, [row.clone(), row], "{op} with {images:?}");
            }
        }

        let not_floats = [
            vec![image("before", "string")],
            vec![image("after", "string")],
            vec![image("before", "string"), image("after", "double")],
            vec![image("before", "double"), image("after", "string")],
        ];
        for images in &not_floats {
            for op in ["c", "d"] {
                let change = event(images, op);
                for err in [
                    to_change_batch(&table, &pk, &change, None)
                        .expect_err("one image says the source field is a string"),
                    vector_to_change_batch(&table, &pk, &[&change], None)
                        .expect_err("one image says the source field is a string"),
                ] {
                    assert!(
                        matches!(&err, Error::ColumnTypeMismatch { column, .. } if column == "amount"),
                        "{op} with {images:?}: {err:?}"
                    );
                }
            }
        }

        // Each event of a batch is read by its own schema, also when two
        // schemas differ only in their `before` struct.
        let read = event(&floats[2], "d");
        let refused = event(&not_floats[2], "d");
        for events in [vec![&read, &refused], vec![&refused, &read]] {
            let err = vector_to_change_batch(&table, &pk, &events, None)
                .expect_err("one event's before struct says the source field is a string");
            assert!(
                matches!(&err, Error::ColumnTypeMismatch { column, .. } if column == "amount"),
                "{err:?}"
            );
        }
        let batch = vector_to_change_batch(&table, &pk, &[&read, &read], None)
            .expect("both events' structs say the source field is a double");
        assert_eq!(
            row_values(&batch, 1),
            values(&[("id", "1"), ("amount", "NaN")])
        );

        // Nor does one event's schema refuse a float name in the next: a
        // number from a field the first schema calls a string is read, and
        // the second event is read by its own schema.
        let mut number = event(&not_floats[2], "d");
        number.payload.before = Some(serde_json::json!({"id": 2, "amount": 1.5}));
        let batch = vector_to_change_batch(&table, &pk, &[&number, &read], None)
            .expect("the second event's struct says the source field is a double");
        assert_eq!(
            row_values(&batch, 0),
            values(&[("id", "2"), ("amount", "1.5")])
        );
        assert_eq!(
            row_values(&batch, 1),
            values(&[("id", "1"), ("amount", "NaN")])
        );
    }

    /// `ALTER TABLE apps ADD COLUMN flag boolean NOT NULL DEFAULT false`
    /// rewrites no row, so a row unchanged since keeps its older change event,
    /// which has no `flag`. The table schema comes from the newest event, where
    /// `flag` is required and Debezium declares its default. Replaying the
    /// topic must give the old row the default, as Postgres does, instead of
    /// failing the batch that holds it.
    #[test]
    fn an_event_from_before_a_not_null_column_was_added_takes_its_default() {
        let old_fields = serde_json::json!([
            {"type": "int64", "optional": false, "field": "id"},
            {"type": "string", "optional": true, "field": "name"},
        ]);
        let new_fields = serde_json::json!([
            {"type": "int64", "optional": false, "field": "id"},
            {"type": "string", "optional": true, "field": "name"},
            {"type": "boolean", "optional": false, "default": false, "field": "flag"},
        ]);
        let old = apps_event(&old_fields, &serde_json::json!({"id": 1, "name": "old"}));
        let new = apps_event(
            &new_fields,
            &serde_json::json!({"id": 2, "name": "new", "flag": true}),
        );
        let row_fields = new.row_fields().expect("row fields");
        let table_schema: SchemaRef = Arc::new(
            crate::debezium::arrow::convert_fields_to_arrow_schema(row_fields.iter().collect())
                .expect("schema"),
        );
        assert!(
            !table_schema
                .field_with_name("flag")
                .expect("flag")
                .is_nullable(),
            "a NOT NULL column is a required Arrow field"
        );
        let defaults = crate::debezium::arrow::column_defaults(row_fields);

        let batch = vector_to_change_batch_with_defaults(
            &table_schema,
            &["id".to_string()],
            &[&old, &new],
            None,
            &defaults,
        )
        .expect("the older event decodes with the column's default");

        let flags: Vec<bool> = (0..2)
            .map(|row| {
                batch
                    .data(row)
                    .column(2)
                    .as_any()
                    .downcast_ref::<arrow::array::BooleanArray>()
                    .expect("flag is Boolean")
                    .value(0)
            })
            .collect();
        assert_eq!(flags, vec![false, true]);
    }

    /// A declared default is a value of the source field that declares it. An
    /// event from before a `NOT NULL` column was added takes the default, and
    /// a default that spells a float's name is that float only when the field
    /// is a float: the text default `'Infinity'` of a source string column is
    /// no float for a column the dataset declares `float64`, as the same text
    /// in an event is not.
    #[test]
    fn a_default_that_names_a_float_is_read_by_the_field_that_declares_it() {
        use arrow::array::AsArray;
        use arrow::datatypes::Float64Type;

        let table = |amount: DataType| -> SchemaRef {
            Arc::new(Schema::new(vec![
                ArrowField::new("id", DataType::Int64, false),
                ArrowField::new("amount", amount, false),
            ]))
        };
        let floats = DataType::List(Arc::new(ArrowField::new("item", DataType::Float64, true)));
        let old_fields = serde_json::json!([{"type": "int64", "optional": false, "field": "id"}]);
        let old = apps_event(&old_fields, &serde_json::json!({"id": 1}));
        let pk = ["id".to_string()];
        let decode = |amount: &DataType, declared: serde_json::Value| {
            let declared: Vec<crate::debezium::change_event::Field> =
                serde_json::from_value(serde_json::json!([declared])).expect("a row field");
            let defaults = crate::debezium::arrow::column_defaults(&declared);
            let schema = table(amount.clone());
            let alone = to_change_batch_with_defaults(&schema, &pk, &old, None, &defaults);
            let batched =
                vector_to_change_batch_with_defaults(&schema, &pk, &[&old], None, &defaults);
            assert_eq!(
                alone.as_ref().map(|_| ()).map_err(ToString::to_string),
                batched.as_ref().map(|_| ()).map_err(ToString::to_string),
                "one event alone and in a batch"
            );
            batched
        };

        for (source, read) in [
            ("double", true),
            ("float", true),
            ("string", false),
            ("bytes", false),
        ] {
            let declared = serde_json::json!(
                {"type": source, "optional": false, "default": "Infinity", "field": "amount"});
            let decoded = decode(&DataType::Float64, declared);
            if read {
                let batch = decoded.expect("the default of a float field");
                let stored = batch
                    .data(0)
                    .column(1)
                    .as_primitive::<Float64Type>()
                    .value(0);
                assert_eq!(stored.to_bits(), f64::INFINITY.to_bits(), "{source}");
            } else {
                let err = decoded.expect_err("the default of a field that is no float");
                assert!(
                    matches!(&err, Error::ColumnTypeMismatch { column, .. } if column == "amount"),
                    "{source}: {err:?}"
                );
            }
        }

        // The elements of a default array are read by the array's elements.
        for (items, read) in [("double", true), ("string", false)] {
            let declared = serde_json::json!({"type": "array", "optional": false,
                "items": {"type": items, "optional": true}, "default": ["NaN"], "field": "amount"});
            let decoded = decode(&floats, declared);
            if read {
                let batch = decoded.expect("the default of an array of floats");
                let stored = batch.data(0).column(1).as_list::<i32>().value(0);
                assert!(stored.as_primitive::<Float64Type>().value(0).is_nan());
            } else {
                let err = decoded.expect_err("the default of an array of strings");
                assert!(
                    matches!(&err, Error::ColumnTypeMismatch { column, .. } if column == "amount"),
                    "{err:?}"
                );
            }
        }

        // A text column keeps a text default that spells the name, and a
        // float column a default that is a number.
        let text = serde_json::json!(
            {"type": "string", "optional": false, "default": "Infinity", "field": "amount"});
        let batch = decode(&DataType::Utf8, text).expect("a text default of a text column");
        assert_eq!(
            row_values(&batch, 0),
            values(&[("id", "1"), ("amount", "Infinity")])
        );
        let number = serde_json::json!(
            {"type": "double", "optional": false, "default": 1.5, "field": "amount"});
        let batch = decode(&DataType::Float64, number).expect("a number default");
        assert_eq!(
            row_values(&batch, 0),
            values(&[("id", "1"), ("amount", "1.5")])
        );
    }

    /// The Kafka changes stream decodes each event on its own, so the
    /// per-event path must apply the same column defaults as the vector path.
    #[test]
    fn decoding_one_older_event_alone_takes_the_column_default() {
        let old_fields = serde_json::json!([
            {"type": "int64", "optional": false, "field": "id"},
        ]);
        let new_fields = serde_json::json!([
            {"type": "int64", "optional": false, "field": "id"},
            {"type": "boolean", "optional": false, "default": false, "field": "flag"},
        ]);
        let old = apps_event(&old_fields, &serde_json::json!({"id": 1}));
        let new = apps_event(&new_fields, &serde_json::json!({"id": 2, "flag": true}));
        let row_fields = new.row_fields().expect("row fields");
        let table_schema: SchemaRef = Arc::new(
            crate::debezium::arrow::convert_fields_to_arrow_schema(row_fields.iter().collect())
                .expect("schema"),
        );
        let defaults = crate::debezium::arrow::column_defaults(row_fields);
        let pk = ["id".to_string()];

        let err = to_change_batch(&table_schema, &pk, &old, None)
            .expect_err("without defaults the older event lacks a required column");
        assert_eq!(err.kind(), "missing_required_field");

        let batch = to_change_batch_with_defaults(&table_schema, &pk, &old, None, &defaults)
            .expect("the older event decodes with the column's default");
        let flag = batch
            .data(0)
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .expect("flag is Boolean")
            .value(0);
        assert!(!flag);
    }

    /// Without a declared default, a required column an event lacks is still
    /// an error: there is no value to give it.
    #[test]
    fn a_required_column_without_a_default_is_still_an_error() {
        let old_fields = serde_json::json!([
            {"type": "int64", "optional": false, "field": "id"},
        ]);
        let new_fields = serde_json::json!([
            {"type": "int64", "optional": false, "field": "id"},
            {"type": "boolean", "optional": false, "field": "flag"},
        ]);
        let old = apps_event(&old_fields, &serde_json::json!({"id": 1}));
        let new = apps_event(&new_fields, &serde_json::json!({"id": 2, "flag": true}));
        let row_fields = new.row_fields().expect("row fields");
        let table_schema: SchemaRef = Arc::new(
            crate::debezium::arrow::convert_fields_to_arrow_schema(row_fields.iter().collect())
                .expect("schema"),
        );
        let defaults = crate::debezium::arrow::column_defaults(row_fields);
        assert!(defaults.is_empty());

        let err = vector_to_change_batch_with_defaults(
            &table_schema,
            &["id".to_string()],
            &[&old, &new],
            None,
            &defaults,
        )
        .expect_err("no default to fill a required column");
        assert!(
            matches!(err, Error::MissingFieldInValue { ref field_name, .. } if field_name == "flag"),
            "got {err:?}"
        );
    }

    /// A nullable column an older event lacks stays null even when Debezium
    /// declares a default, as before.
    #[test]
    fn a_nullable_column_missing_from_an_older_event_stays_null() {
        let old_fields = serde_json::json!([
            {"type": "int64", "optional": false, "field": "id"},
        ]);
        let new_fields = serde_json::json!([
            {"type": "int64", "optional": false, "field": "id"},
            {"type": "int32", "optional": true, "default": 5, "field": "n"},
        ]);
        let old = apps_event(&old_fields, &serde_json::json!({"id": 1}));
        let new = apps_event(&new_fields, &serde_json::json!({"id": 2, "n": 7}));
        let row_fields = new.row_fields().expect("row fields");
        let table_schema: SchemaRef = Arc::new(
            crate::debezium::arrow::convert_fields_to_arrow_schema(row_fields.iter().collect())
                .expect("schema"),
        );
        let defaults = crate::debezium::arrow::column_defaults(row_fields);

        let batch = vector_to_change_batch_with_defaults(
            &table_schema,
            &["id".to_string()],
            &[&old, &new],
            None,
            &defaults,
        )
        .expect("change batch");
        assert!(batch.data(0).column(1).is_null(0));
        assert!(!batch.data(1).column(1).is_null(0));
    }
}
