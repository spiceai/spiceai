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

#![allow(clippy::missing_errors_doc)]

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryViewArray, FixedSizeListArray, GenericListArray, MapArray,
    RecordBatch, StringViewArray, StructArray, UInt32Array,
};
use arrow::compute::take_record_batch;
use arrow_json::writer::JsonArray;
use arrow_schema::{ArrowError, DataType};
use datafusion::execution::SendableRecordBatchStream;
use futures::StreamExt;
use schemars::{JsonSchema, schema_for};
use serde::Serialize;
use serde_json::Value;
use std::sync::Arc;

pub fn parameters<T: JsonSchema + Serialize>() -> Option<Value> {
    match serde_json::to_value(schema_for!(T)) {
        Ok(v) => Some(v),
        Err(e) => {
            tracing::error!("Unexpectedly cannot serialize schema: {e}",);
            None
        }
    }
}

/// [`parameters`], closed to arguments it does not declare (`additionalProperties: false`), for a
/// parameters type that cannot use `#[serde(deny_unknown_fields)]` (a type another one
/// flattens). Its tool rejects undeclared arguments with [`reject_unknown_arguments`].
#[must_use]
pub fn closed_parameters<T: JsonSchema + Serialize>() -> Option<Value> {
    let mut schema = parameters::<T>()?;
    if let Some(object) = schema.as_object_mut() {
        object.insert("additionalProperties".to_string(), Value::Bool(false));
    }
    Some(schema)
}

/// Fails when `arg`, a tool's arguments as a JSON object, holds a key that neither is a property
/// of the tool's parameter `schema` nor is in `aliases`.
///
/// An argument the tool does not know would otherwise be dropped without a word, and the call
/// would answer as though it had not been given: a misspelled filter returns unfiltered rows.
/// The error names each unknown argument and the ones the tool takes, so a model can retry.
pub fn reject_unknown_arguments(
    tool: &str,
    schema: Option<&Value>,
    arg: &str,
    aliases: &[&str],
) -> Result<(), String> {
    fn quote<'a>(names: impl Iterator<Item = &'a str>) -> String {
        names
            .map(|name| format!("`{name}`"))
            .collect::<Vec<_>>()
            .join(", ")
    }
    let Some(properties) = schema
        .and_then(|schema| schema.get("properties"))
        .and_then(Value::as_object)
    else {
        return Ok(());
    };
    // Anything but an object (an empty argument, `null`) is left to the tool's own parsing.
    let Ok(Value::Object(arguments)) = serde_json::from_str::<Value>(arg) else {
        return Ok(());
    };
    let unknown: Vec<&str> = arguments
        .keys()
        .map(String::as_str)
        .filter(|key| !properties.contains_key(*key) && !aliases.contains(key))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    Err(format!(
        "Tool `{tool}` does not take the argument(s) {unknown}, so it was not run. Its arguments are {known}.",
        unknown = quote(unknown.into_iter()),
        known = quote(properties.keys().map(String::as_str)),
    ))
}

/// Serialize record batches to a JSON string.
pub fn write_to_json_string(
    data: &[RecordBatch],
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let buf = Vec::new();
    let mut writer = arrow_json::WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, JsonArray>(buf);
    writer.write_batches(data.iter().collect::<Vec<&RecordBatch>>().as_slice())?;
    writer.finish()?;
    Ok(String::from_utf8(writer.into_inner())?)
}

/// Largest result, in bytes, a tool returns, built-in or MCP. A tool result is copied several
/// times on its way to the caller, so its size multiplies into peak memory.
pub const MAX_TOOL_RESULT_BYTES: usize = 16 * 1024 * 1024;

pub(crate) fn result_too_large(
    max_bytes: usize,
    fix: &str,
) -> Box<dyn std::error::Error + Send + Sync> {
    let limit = if max_bytes >= 1024 * 1024 {
        format!("{} MiB", max_bytes / (1024 * 1024))
    } else {
        format!("{} KiB", max_bytes / 1024)
    };
    format!("The result is larger than {limit}, the size limit for this request. {fix}").into()
}

/// Collects `stream` into batches. Stops reading and returns an error as soon as the rows of the
/// batches take more than `max_bytes` of memory.
pub async fn collect_batches_bounded(
    mut stream: SendableRecordBatchStream,
    max_bytes: usize,
) -> Result<Vec<RecordBatch>, Box<dyn std::error::Error + Send + Sync>> {
    let mut batches = Vec::new();
    let mut size = 0usize;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        size = size.saturating_add(rows_memory_size(&batch));
        if size > max_bytes {
            return Err(result_too_large(max_bytes, "Request fewer rows."));
        }
        batches.push(batch);
    }
    Ok(batches)
}

/// Memory that the rows of `batch` take. A batch sliced from a larger batch shares its buffers,
/// and `get_array_memory_size` counts those buffers in full.
pub(crate) fn rows_memory_size(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|c| {
            c.to_data()
                .get_slice_memory_size()
                .unwrap_or_else(|_| c.get_array_memory_size())
        })
        .sum()
}

/// Row `row` of `batch`, copied into a batch of its own: it holds only that row's memory, not
/// the buffers of the batch it was read in.
pub(crate) fn copy_row(batch: &RecordBatch, row: usize) -> Result<RecordBatch, ArrowError> {
    let index = UInt32Array::from(vec![u32::try_from(row).map_err(|_| {
        ArrowError::ComputeError("batch has more than u32::MAX rows".to_string())
    })?]);
    Ok(compact_views(take_record_batch(batch, &index)?))
}

/// `batch` with the values of its string and binary view columns, also those inside a struct or
/// a list, moved into buffers of their own. A view column otherwise keeps every buffer of the
/// batch it was read in, however few of its values are used.
pub(crate) fn compact_views(batch: RecordBatch) -> RecordBatch {
    let schema = batch.schema();
    let columns = batch.columns().iter().map(compact_array).collect();
    RecordBatch::try_new(schema, columns).unwrap_or(batch)
}

fn compact_array(array: &ArrayRef) -> ArrayRef {
    match array.data_type() {
        DataType::Utf8View => array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map_or_else(|| Arc::clone(array), |a| Arc::new(a.gc()) as ArrayRef),
        DataType::BinaryView => array
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .map_or_else(|| Arc::clone(array), |a| Arc::new(a.gc()) as ArrayRef),
        DataType::Struct(_) => {
            let array_struct = array.as_struct();
            StructArray::try_new(
                array_struct.fields().clone(),
                array_struct.columns().iter().map(compact_array).collect(),
                array_struct.nulls().cloned(),
            )
            .map_or_else(|_| Arc::clone(array), |a| Arc::new(a) as ArrayRef)
        }
        DataType::List(field) => {
            let list = array.as_list::<i32>();
            GenericListArray::<i32>::try_new(
                Arc::clone(field),
                list.offsets().clone(),
                compact_array(list.values()),
                list.nulls().cloned(),
            )
            .map_or_else(|_| Arc::clone(array), |a| Arc::new(a) as ArrayRef)
        }
        DataType::LargeList(field) => {
            let list = array.as_list::<i64>();
            GenericListArray::<i64>::try_new(
                Arc::clone(field),
                list.offsets().clone(),
                compact_array(list.values()),
                list.nulls().cloned(),
            )
            .map_or_else(|_| Arc::clone(array), |a| Arc::new(a) as ArrayRef)
        }
        DataType::FixedSizeList(field, size) => {
            let list = array.as_fixed_size_list();
            FixedSizeListArray::try_new(
                Arc::clone(field),
                *size,
                compact_array(list.values()),
                list.nulls().cloned(),
            )
            .map_or_else(|_| Arc::clone(array), |a| Arc::new(a) as ArrayRef)
        }
        DataType::Map(field, ordered) => {
            let map = array.as_map();
            let entries: ArrayRef = Arc::new(map.entries().clone());
            MapArray::try_new(
                Arc::clone(field),
                map.offsets().clone(),
                compact_array(&entries).as_struct().clone(),
                map.nulls().cloned(),
                *ordered,
            )
            .map_or_else(|_| Arc::clone(array), |a| Arc::new(a) as ArrayRef)
        }
        _ => Arc::clone(array),
    }
}

/// Memory a row made by [`copy_row`] holds. It is [`rows_memory_size`] and the value buffers of
/// its view columns, which that size leaves out; they belong to the row alone once it is copied.
pub(crate) fn copied_row_size(batch: &RecordBatch) -> usize {
    fn view_payload(data: &arrow::array::ArrayData) -> usize {
        let own = match data.data_type() {
            DataType::Utf8View | DataType::BinaryView => data
                .buffers()
                .iter()
                .skip(1)
                .map(arrow::buffer::Buffer::len)
                .sum(),
            _ => 0,
        };
        own + data.child_data().iter().map(view_payload).sum::<usize>()
    }
    rows_memory_size(batch)
        + batch
            .columns()
            .iter()
            .map(|c| view_payload(&c.to_data()))
            .sum::<usize>()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

    use super::*;

    #[test]
    fn a_copied_view_row_is_counted_with_its_values_and_holds_nothing_else() {
        use arrow::array::StructArray;
        use arrow_schema::Fields;

        let big = "y".repeat(1_000_000);
        let values: Vec<String> = (0..20).map(|i| format!("{big}{i}")).collect();
        let strings: ArrayRef = Arc::new(arrow::array::StringViewArray::from_iter_values(values));
        let field = Arc::new(Field::new("s", DataType::Utf8View, false));
        let nested: ArrayRef = Arc::new(StructArray::new(
            Fields::from(vec![Arc::clone(&field)]),
            vec![Arc::clone(&strings)],
            None,
        ));
        let item = Arc::new(Field::new("item", DataType::Utf8View, false));
        let fixed: ArrayRef = Arc::new(arrow::array::FixedSizeListArray::new(
            Arc::clone(&item),
            1,
            Arc::clone(&strings),
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8View, false),
            Field::new("n", nested.data_type().clone(), false),
            Field::new("f", fixed.data_type().clone(), false),
        ]));
        let batch =
            RecordBatch::try_new(schema, vec![strings, nested, fixed]).expect("valid batch");

        let copied = copy_row(&batch, 3).expect("row 3 copies");
        let size = copied_row_size(&copied);
        // The row's three 1 MB values, not the batch's 60 MB, and not just their 16-byte views.
        assert!((3_000_000..3_100_000).contains(&size), "{size}");
    }

    #[test]
    fn reject_unknown_arguments_names_the_unknown_and_the_known() {
        let schema = closed_parameters::<runtime_search::request::SearchRequestBaseJson>();
        assert_eq!(
            schema.as_ref().and_then(|s| s.get("additionalProperties")),
            Some(&Value::Bool(false))
        );
        let check =
            |arg: &str| reject_unknown_arguments("search", schema.as_ref(), arg, &["where_cond"]);

        check(r#"{"text":"x","where":"a = 1"}"#).expect("declared arguments");
        check(r#"{"text":"x","where_cond":"a = 1"}"#).expect("an alias");
        check("null").expect("no arguments is left to the tool");
        let err = check(r#"{"text":"x","filter":"a = 1","k":2}"#).expect_err("unknown arguments");
        assert!(err.contains("`filter`, `k`"), "{err}");
        assert!(err.contains("`where`"), "{err}");
    }

    fn batch(rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let ids: Vec<i64> = (0..i64::try_from(rows).unwrap_or(i64::MAX)).collect();
        let names: Vec<String> = ids.iter().map(|id| format!("row-{id}")).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .expect("valid batch")
    }

    fn stream(batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
        let schema = batches[0].schema();
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches.into_iter().map(Ok)),
        ))
    }

    #[tokio::test]
    async fn collected_batches_are_bounded() {
        let batches = vec![batch(100), batch(50)];
        let size: usize = batches.iter().map(rows_memory_size).sum();
        let collected = collect_batches_bounded(stream(batches.clone()), size)
            .await
            .expect("batches of exactly the limit are returned");
        assert_eq!(collected, batches);
        let e = collect_batches_bounded(stream(batches), size - 1)
            .await
            .expect_err("batches over the limit fail");
        assert!(e.to_string().contains("Request fewer rows"), "{e}");
    }

    #[test]
    fn the_limit_in_the_error_is_never_rounded_to_zero() {
        assert!(
            result_too_large(MAX_TOOL_RESULT_BYTES, "")
                .to_string()
                .contains("larger than 16 MiB")
        );
        assert!(
            result_too_large(MAX_TOOL_RESULT_BYTES / 100, "")
                .to_string()
                .contains("larger than 163 KiB")
        );
    }

    #[tokio::test]
    async fn a_few_rows_sliced_from_a_large_batch_are_not_charged_for_the_whole_batch() {
        let large = batch(100_000);
        let few = large.slice(0, 3);
        let collected = collect_batches_bounded(
            stream(vec![few.clone()]),
            large.get_array_memory_size() / 100,
        )
        .await
        .expect("three rows fit");
        assert_eq!(collected, vec![few]);
    }
}
