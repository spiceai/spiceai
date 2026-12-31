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

//! Per file, a scan reads a JSON key column from the values the file stores for
//! it, or computes it from the file's JSON column when the file stores none; and
//! an answer column from the answers the file stores for it, or computes it with
//! its function's value function over the key column, read or computed as above.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue};
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr_adapter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter, PhysicalExprAdapterFactory,
};
use datafusion::physical_plan::PhysicalExpr;

use super::value::JsonValueFunction;
use super::{JsonTopLevelValue, hidden_answer_column_name, hidden_column_name, is_json_text_type};

/// How many key columns scans read from files' stored columns rather than
/// computed, one per file and column.
#[derive(Debug, Default)]
pub(crate) struct StoredReads {
    /// Key columns read from a file's stored key text.
    pub(crate) values: AtomicU64,
    /// Answer columns read from a file's stored answers.
    pub(crate) answers: AtomicU64,
}

/// Adapts a file scan's expressions to each file, as `DataFusion`'s default
/// adapter does, after replacing what the file stores:
///
/// - every `<value function>(__cayenne_json_top_level_value(<column>, '<key>'))`
///   whose function's answer a file can store ([`super::JsonAnswer`]) with the
///   column the file stores those answers in, when it has one of the
///   expression's type; and such a call cast to a dictionary of its string type
///   (an answer column the scan returns as a dictionary) with that column cast
///   to the dictionary, which a scan reads from a dictionary-encoded column
///   without expanding it;
/// - every remaining `__cayenne_json_top_level_value(<column>, '<key>')` with the
///   column the file stores those values in, when it has one.
///
/// The first is the expression of an answer column, and also of a value function
/// over a key column that the plan pushed into the scan: either way the stored
/// answer is its value for every row.
///
/// A file stores them under [`hidden_answer_column_name`] and
/// [`hidden_column_name`], columns the table itself does not have; a column of
/// either name that is also the table's is the table's data and is never read in
/// place of the computed values. A file without such a column keeps the
/// computation: an answer the value function computes from the key column, which
/// the file may still store; a key column the extraction computes from the
/// file's JSON column.
#[derive(Debug)]
pub(crate) struct JsonKeyExprAdapterFactory {
    inner: Arc<dyn PhysicalExprAdapterFactory>,
    /// Counts each column read from a file's stored columns.
    stored_reads: Option<Arc<StoredReads>>,
}

impl JsonKeyExprAdapterFactory {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(DefaultPhysicalExprAdapterFactory),
            stored_reads: None,
        }
    }

    /// The factory, as a file scan configuration takes it.
    #[cfg(test)]
    pub(crate) fn shared() -> Arc<dyn PhysicalExprAdapterFactory> {
        Arc::new(Self::new())
    }

    /// [`Self::shared`], counting in `stored_reads` each key and answer column it
    /// reads from a file's stored columns.
    pub(crate) fn counting(stored_reads: Arc<StoredReads>) -> Arc<dyn PhysicalExprAdapterFactory> {
        Arc::new(Self {
            stored_reads: Some(stored_reads),
            ..Self::new()
        })
    }
}

impl PhysicalExprAdapterFactory for JsonKeyExprAdapterFactory {
    fn create(
        &self,
        logical_file_schema: SchemaRef,
        physical_file_schema: SchemaRef,
    ) -> Result<Arc<dyn PhysicalExprAdapter>> {
        Ok(Arc::new(JsonKeyExprAdapter {
            inner: self.inner.create(
                Arc::clone(&logical_file_schema),
                Arc::clone(&physical_file_schema),
            )?,
            logical_file_schema,
            physical_file_schema,
            stored_reads: self.stored_reads.clone(),
        }))
    }
}

#[derive(Debug)]
struct JsonKeyExprAdapter {
    inner: Arc<dyn PhysicalExprAdapter>,
    logical_file_schema: SchemaRef,
    physical_file_schema: SchemaRef,
    stored_reads: Option<Arc<StoredReads>>,
}

impl PhysicalExprAdapter for JsonKeyExprAdapter {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
        let expr = expr
            .transform_down(|expr| {
                // A stored answer replaces the whole call; without one, the key
                // column under it may still be stored.
                Ok(self
                    .stored_dictionary_answers(&expr)
                    .or_else(|| self.stored_answers(&expr))
                    .or_else(|| self.stored_values(&expr))
                    .map_or(Transformed::no(expr), |stored| {
                        Transformed::new(stored, true, TreeNodeRecursion::Jump)
                    }))
            })
            .data()?;
        // The stored columns are not in the logical schema; the default adapter
        // resolves such a column against the file's own schema.
        self.inner.rewrite(expr)
    }
}

impl JsonKeyExprAdapter {
    /// The file's stored values for `expr`, when `expr` computes a JSON key column
    /// and the file stores that column.
    fn stored_values(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Arc<dyn PhysicalExpr>> {
        let (json, key) = top_level_value_call(expr)?;
        let name = hidden_column_name(json, key);
        let (stored, data_type) = self.stored_column(&name)?;
        if !is_json_text_type(&data_type) {
            return None;
        }
        self.count(|reads| &reads.values);
        Some(if data_type == DataType::Utf8View {
            stored
        } else {
            Arc::new(CastExpr::new(stored, DataType::Utf8View, None))
        })
    }

    /// The file's stored answers for `expr`, cast to a dictionary, when `expr` is
    /// an answer column's computation cast to a dictionary of a string type and
    /// the file stores that function's answers for that key as a string. A scan
    /// that takes the cast reads a dictionary-encoded column straight into the
    /// dictionary.
    fn stored_dictionary_answers(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
    ) -> Option<Arc<dyn PhysicalExpr>> {
        let cast = expr.downcast_ref::<CastExpr>()?;
        let DataType::Dictionary(_, values) = cast.cast_type() else {
            return None;
        };
        if !is_json_text_type(values) {
            return None;
        }
        let (stored, data_type, expected) = self.stored_answer_column(cast.expr())?;
        if !is_json_text_type(&data_type) || **values != expected {
            return None;
        }
        self.count(|reads| &reads.answers);
        Some(Arc::new(CastExpr::new(
            stored,
            cast.cast_type().clone(),
            None,
        )))
    }

    /// The file's column storing the answers `expr` computes, with its type and
    /// the type `expr` returns, when `expr` computes an answer column (an answer's
    /// value function over a computed key column) and the file stores that
    /// function's answers for that key.
    fn stored_answer_column(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
    ) -> Option<(Arc<dyn PhysicalExpr>, DataType, DataType)> {
        let call = ScalarFunctionExpr::try_downcast_func::<JsonValueFunction>(expr.as_ref())?;
        let answer = call
            .fun()
            .inner()
            .downcast_ref::<JsonValueFunction>()?
            .answer()?;
        let [text] = call.args() else {
            return None;
        };
        let (json, key) = top_level_value_call(text)?;
        let name = hidden_answer_column_name(json, key, answer);
        let (stored, data_type) = self.stored_column(&name)?;
        Some((stored, data_type, call.return_type().clone()))
    }

    /// The file's stored answers for `expr`, when `expr` computes an answer column
    /// (an answer's value function over a computed key column) and the file stores
    /// that function's answers for that key in the type `expr` returns, or in
    /// another string type when `expr` returns a string.
    fn stored_answers(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Arc<dyn PhysicalExpr>> {
        let (stored, data_type, expected) = self.stored_answer_column(expr)?;
        let expected = &expected;
        let read = if data_type == *expected {
            stored
        } else if is_json_text_type(&data_type) && is_json_text_type(expected) {
            Arc::new(CastExpr::new(stored, expected.clone(), None))
        } else {
            return None;
        };
        self.count(|reads| &reads.answers);
        Some(read)
    }

    /// The file's column `name` and its type, when the file has it and the table
    /// does not: a table column of that name is the table's data.
    fn stored_column(&self, name: &str) -> Option<(Arc<dyn PhysicalExpr>, DataType)> {
        if self.logical_file_schema.field_with_name(name).is_ok() {
            return None;
        }
        let index = self.physical_file_schema.index_of(name).ok()?;
        let data_type = self.physical_file_schema.field(index).data_type().clone();
        Some((Arc::new(Column::new(name, index)), data_type))
    }

    fn count(&self, counter: impl Fn(&StoredReads) -> &AtomicU64) {
        if let Some(stored_reads) = &self.stored_reads {
            counter(stored_reads).fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Whether `expr` computes a JSON key column. [`JsonKeyExprAdapterFactory`]
/// changes no other expression.
pub(crate) fn computes_json_key(expr: &Arc<dyn PhysicalExpr>) -> bool {
    ScalarFunctionExpr::try_downcast_func::<JsonTopLevelValue>(expr.as_ref()).is_some()
        || expr.children().into_iter().any(computes_json_key)
}

/// The JSON column's name and the key of `expr`, when it is
/// `__cayenne_json_top_level_value(<column>, '<key>')`.
fn top_level_value_call(expr: &Arc<dyn PhysicalExpr>) -> Option<(&str, &str)> {
    let call = ScalarFunctionExpr::try_downcast_func::<JsonTopLevelValue>(expr.as_ref())?;
    let [json, key] = call.args() else {
        return None;
    };
    let json = json.downcast_ref::<Column>()?;
    let ScalarValue::Utf8(Some(key)) = key.downcast_ref::<Literal>()?.value() else {
        return None;
    };
    Some((json.name(), key.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{Field, Schema};
    use datafusion::datasource::file_format::FileFormat;
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::FileScanConfigBuilder;
    use datafusion::datasource::table_schema::TableSchema;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use vortex::VortexSessionDefault;
    use vortex_datafusion::{ProjectionPushdown, VortexFormat, VortexTableOptions};

    use crate::json_shred::{JsonKeyColumn, file_projection_with_json_keys};

    const STORED: &str = "__cayenne_json_key:v1:10:attributes:url.path";

    /// Writes `batch` as a Vortex file at `path`, returning its size.
    async fn write_vortex(path: &std::path::Path, batch: &RecordBatch) -> u64 {
        use vortex::array::stream::ArrayStreamAdapter;
        use vortex::arrow::ArrowSessionExt;
        use vortex::buffer::ByteBufferMut;
        use vortex::file::WriteOptionsSessionExt;

        let session = vortex_session::VortexSession::default();
        let schema = batch.schema();
        let arrow = session.arrow();
        let dtype = arrow.from_arrow_schema(&schema).expect("schema converts");
        let chunk = arrow.from_arrow_record_batch(batch.clone(), &schema);
        drop(arrow);
        let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter([chunk]));
        let mut file = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut file, stream)
            .await
            .expect("write the file");
        let file = file.freeze();
        let bytes: &[u8] = file.as_ref();
        tokio::fs::write(path, bytes).await.expect("store the file");
        u64::try_from(bytes.len()).expect("size fits")
    }

    fn documents() -> StringArray {
        StringArray::from(vec![
            Some(r#"{"url.path": "/a"}"#),
            Some(r#"{"url.path": "/a/longer/than/twelve/bytes"}"#),
            None,
            Some("[1]"),
        ])
    }

    /// `id` and the key column of a scan of both files under `table_schema`.
    async fn scan(
        dir: &std::path::Path,
        files: &[(&str, u64)],
        table_schema: &Arc<Schema>,
        pushdown: ProjectionPushdown,
    ) -> Vec<(i64, Option<String>)> {
        let ctx = SessionContext::new();
        let options = VortexTableOptions {
            projection_pushdown: pushdown,
            ..VortexTableOptions::default()
        };
        let format =
            VortexFormat::new_with_options(vortex_session::VortexSession::default(), options);
        let key = JsonKeyColumn::new(1, "attributes", "url.path").expect("a key");
        let projection =
            file_projection_with_json_keys(table_schema, &[0], &[key], &[]).expect("projection");
        let source = format
            .file_source(TableSchema::from(Arc::clone(table_schema)))
            .try_pushdown_projection(&projection)
            .expect("push the projection")
            .expect("the source takes expressions");
        let mut builder = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
            .with_expr_adapter(Some(JsonKeyExprAdapterFactory::shared()));
        for (name, size) in files {
            let path = object_store::path::Path::from_filesystem_path(dir.join(name))
                .expect("a filesystem path");
            builder = builder.with_file(PartitionedFile::new(path.to_string(), *size));
        }
        let plan = format
            .create_physical_plan(&ctx.state(), builder.build())
            .await
            .expect("plan the scan");
        let batches = collect(plan, ctx.task_ctx()).await.expect("run the scan");
        let mut rows = Vec::new();
        for batch in &batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ids");
            let values = batch.column(1).as_string_view();
            for row in 0..batch.num_rows() {
                rows.push((
                    ids.value(row),
                    (!values.is_null(row)).then(|| values.value(row).to_string()),
                ));
            }
        }
        rows.sort();
        rows
    }

    /// A file that stores a key's values is read for them; a file without them, a
    /// file that stores them under another version's rules, and any file when the
    /// table itself has a column of that name, is computed from.
    /// The stored values here differ from the computed ones on purpose, so the
    /// test can tell which a row came from.
    #[tokio::test]
    async fn a_file_s_stored_key_values_are_read_in_place_of_the_computed_ones() {
        let dir = tempfile::tempdir().expect("temp dir");
        let stored_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("attributes", DataType::Utf8, true),
            Field::new(STORED, DataType::Utf8, true),
        ]));
        let with_stored = RecordBatch::try_new(
            Arc::clone(&stored_schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(documents()),
                Arc::new(StringArray::from(vec![
                    Some("\"stored-1\""),
                    Some("\"stored-2-longer-than-twelve\""),
                    None,
                    Some("\"stored-4\""),
                ])),
            ],
        )
        .expect("batch");
        let plain = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("attributes", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![11, 12, 13, 14])),
                Arc::new(documents()),
            ],
        )
        .expect("batch");
        // Values stored under other extraction rules, named as those rules named
        // them: the unversioned name and an older version's.
        let old_rules = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("attributes", DataType::Utf8, true),
                Field::new(
                    "__cayenne_json_key:10:attributes:url.path",
                    DataType::Utf8,
                    true,
                ),
                Field::new(
                    "__cayenne_json_key:v0:10:attributes:url.path",
                    DataType::Utf8,
                    true,
                ),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![21, 22, 23, 24])),
                Arc::new(documents()),
                Arc::new(StringArray::from(vec![Some("\"old\""); 4])),
                Arc::new(StringArray::from(vec![Some("\"v0\""); 4])),
            ],
        )
        .expect("batch");
        let stored_size = write_vortex(&dir.path().join("stored.vortex"), &with_stored).await;
        let plain_size = write_vortex(&dir.path().join("plain.vortex"), &plain).await;
        let old_size = write_vortex(&dir.path().join("old_rules.vortex"), &old_rules).await;
        let files = [
            ("stored.vortex", stored_size),
            ("plain.vortex", plain_size),
            ("old_rules.vortex", old_size),
        ];

        let table = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("attributes", DataType::Utf8View, true),
        ]));
        let expected = vec![
            (1, Some("\"stored-1\"".to_string())),
            (2, Some("\"stored-2-longer-than-twelve\"".to_string())),
            (3, None),
            (4, Some("\"stored-4\"".to_string())),
            (11, Some("\"/a\"".to_string())),
            (12, Some("\"/a/longer/than/twelve/bytes\"".to_string())),
            (13, None),
            (14, None),
            // Stored under other rules: computed again, never read.
            (21, Some("\"/a\"".to_string())),
            (22, Some("\"/a/longer/than/twelve/bytes\"".to_string())),
            (23, None),
            (24, None),
        ];
        for pushdown in [ProjectionPushdown::Off, ProjectionPushdown::On] {
            assert_eq!(
                scan(dir.path(), &files, &table, pushdown).await,
                expected,
                "{pushdown:?}: a file's stored values answer for its rows"
            );
        }

        // A table column that happens to have the stored column's name is the
        // table's data, never the key's values.
        let named_like_stored = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("attributes", DataType::Utf8View, true),
            Field::new(STORED, DataType::Utf8View, true),
        ]));
        let computed = vec![
            (1, Some("\"/a\"".to_string())),
            (2, Some("\"/a/longer/than/twelve/bytes\"".to_string())),
            (3, None),
            (4, None),
            (11, Some("\"/a\"".to_string())),
            (12, Some("\"/a/longer/than/twelve/bytes\"".to_string())),
            (13, None),
            (14, None),
            (21, Some("\"/a\"".to_string())),
            (22, Some("\"/a/longer/than/twelve/bytes\"".to_string())),
            (23, None),
            (24, None),
        ];
        assert_eq!(
            scan(
                dir.path(),
                &files,
                &named_like_stored,
                ProjectionPushdown::Off
            )
            .await,
            computed
        );
    }

    /// `id` and `key`'s column, rendered, of a scan of `files` under
    /// `table_schema`, with what the scan read from stored columns.
    async fn scan_key(
        dir: &std::path::Path,
        files: &[(&str, u64)],
        table_schema: &Arc<Schema>,
        key: &JsonKeyColumn,
        pushdown: ProjectionPushdown,
    ) -> (Vec<(i64, Option<String>)>, DataType, Arc<StoredReads>) {
        use arrow::util::display::array_value_to_string;

        let ctx = SessionContext::new();
        let options = VortexTableOptions {
            projection_pushdown: pushdown,
            ..VortexTableOptions::default()
        };
        let format =
            VortexFormat::new_with_options(vortex_session::VortexSession::default(), options);
        let projection =
            file_projection_with_json_keys(table_schema, &[0], std::slice::from_ref(key), &[])
                .expect("projection");
        let source = format
            .file_source(TableSchema::from(Arc::clone(table_schema)))
            .try_pushdown_projection(&projection)
            .expect("push the projection")
            .expect("the source takes expressions");
        let reads = Arc::new(StoredReads::default());
        let mut builder = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
            .with_expr_adapter(Some(JsonKeyExprAdapterFactory::counting(Arc::clone(
                &reads,
            ))));
        for (name, size) in files {
            let path = object_store::path::Path::from_filesystem_path(dir.join(name))
                .expect("a filesystem path");
            builder = builder.with_file(PartitionedFile::new(path.to_string(), *size));
        }
        let plan = format
            .create_physical_plan(&ctx.state(), builder.build())
            .await
            .expect("plan the scan");
        let data_type = plan.schema().field(1).data_type().clone();
        let batches = collect(plan, ctx.task_ctx()).await.expect("run the scan");
        let mut rows = Vec::new();
        for batch in &batches {
            assert_eq!(
                batch.column(1).data_type(),
                &data_type,
                "one type per batch"
            );
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ids");
            for row in 0..batch.num_rows() {
                let value = batch.column(1);
                rows.push((
                    ids.value(row),
                    (!value.is_null(row))
                        .then(|| array_value_to_string(value, row).expect("render")),
                ));
            }
        }
        rows.sort();
        (rows, data_type, reads)
    }

    /// A file that stores a function's answers for a key is read for the answer
    /// column, in the function's result type; a file storing only the key's text
    /// answers with the value function over that text; a file storing neither is
    /// computed from. Answers stored under other rules' names, another function's
    /// answers, answers of another type than the function's, and a table column
    /// named like the answer column are never read. The stored answers and texts
    /// differ from the computed ones on purpose, so the test can tell which a row
    /// came from.
    #[tokio::test]
    async fn a_file_s_stored_answers_are_read_in_place_of_the_computed_ones() {
        use super::super::{JsonAnswer, hidden_answer_column_name};

        let dir = tempfile::tempdir().expect("temp dir");
        let int_answer = hidden_answer_column_name("attributes", "status", JsonAnswer::Int);
        let str_answer = hidden_answer_column_name("attributes", "status", JsonAnswer::Str);
        let text = hidden_column_name("attributes", "status");
        assert_eq!(
            int_answer,
            "__cayenne_json_key:v1:json_get_int.v1:10:attributes:status"
        );
        let documents = || {
            StringArray::from(vec![
                Some(r#"{"status": 200}"#),
                Some(r#"{"status": "404"}"#),
                None,
                Some("[1]"),
                Some(r#"{"status": 2.0, "x": 1}"#),
            ])
        };
        let ids = |first: i64| Int64Array::from((first..first + 5).collect::<Vec<_>>());
        let file = |name: &str, first: i64, extra: Vec<(String, DataType, ArrayRef)>| {
            let mut fields = vec![
                Field::new("id", DataType::Int64, false),
                Field::new("attributes", DataType::Utf8, true),
            ];
            let mut columns: Vec<ArrayRef> = vec![Arc::new(ids(first)), Arc::new(documents())];
            for (column, data_type, values) in extra {
                fields.push(Field::new(column, data_type, true));
                columns.push(values);
            }
            (
                name.to_string(),
                RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("batch"),
            )
        };
        let ints =
            |values: [Option<i64>; 5]| Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;
        let strings =
            |values: [Option<&str>; 5]| Arc::new(StringArray::from(values.to_vec())) as ArrayRef;
        let files = [
            // The int answers, and texts that would answer otherwise.
            file(
                "answers.vortex",
                1,
                vec![
                    (
                        text.clone(),
                        DataType::Utf8,
                        strings([Some("7"), Some("7"), None, None, Some("7")]),
                    ),
                    (
                        int_answer.clone(),
                        DataType::Int64,
                        ints([Some(1001), Some(1002), None, Some(1004), None]),
                    ),
                ],
            ),
            // Only the texts: the value function over them.
            file(
                "text_only.vortex",
                11,
                vec![(
                    text.clone(),
                    DataType::Utf8,
                    strings([Some("77"), Some("\"78\""), None, Some("{}"), Some("79.0")]),
                )],
            ),
            file("plain.vortex", 21, vec![]),
            // Answers under other rules, of another function, and of another type.
            file(
                "not_the_answer.vortex",
                31,
                vec![
                    (
                        "__cayenne_json_key:v1:json_get_int.v0:10:attributes:status".to_string(),
                        DataType::Int64,
                        ints([Some(-1); 5]),
                    ),
                    (
                        "__cayenne_json_key:v0:json_get_int.v1:10:attributes:status".to_string(),
                        DataType::Int64,
                        ints([Some(-2); 5]),
                    ),
                    (
                        "__cayenne_json_key:v2:json_get_int.v1:10:attributes:status".to_string(),
                        DataType::Int64,
                        ints([Some(-3); 5]),
                    ),
                    (
                        "__cayenne_json_key:v1:json_get_int.v2:10:attributes:status".to_string(),
                        DataType::Int64,
                        ints([Some(-4); 5]),
                    ),
                    (str_answer.clone(), DataType::Utf8, strings([Some("-5"); 5])),
                    (
                        hidden_answer_column_name("attributes", "status", JsonAnswer::Float),
                        DataType::Float64,
                        Arc::new(arrow::array::Float64Array::from(vec![Some(-6.0); 5])),
                    ),
                ],
            ),
            file(
                "wrong_type.vortex",
                41,
                vec![(int_answer.clone(), DataType::Utf8, strings([Some("-7"); 5]))],
            ),
        ];
        let mut written = Vec::new();
        for (name, batch) in &files {
            let size = write_vortex(&dir.path().join(name), batch).await;
            written.push((name.as_str(), size));
        }

        let table = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("attributes", DataType::Utf8View, true),
        ]));
        let int_key =
            JsonKeyColumn::answer(1, "attributes", "status", JsonAnswer::Int).expect("a key");
        // json_get_int of the documents: 200, '404' parsed, NULL, an array, 2.0.
        let computed = |first: i64| {
            vec![
                (first, Some("200".to_string())),
                (first + 1, Some("404".to_string())),
                (first + 2, None),
                (first + 3, None),
                (first + 4, Some("2".to_string())),
            ]
        };
        let mut expected = vec![
            (1, Some("1001".to_string())),
            (2, Some("1002".to_string())),
            (3, None),
            (4, Some("1004".to_string())),
            (5, None),
            // json_get_int of the stored texts.
            (11, Some("77".to_string())),
            (12, Some("78".to_string())),
            (13, None),
            (14, None),
            (15, Some("79".to_string())),
        ];
        expected.extend(computed(21));
        expected.extend(computed(31));
        expected.extend(computed(41));
        for pushdown in [ProjectionPushdown::Off, ProjectionPushdown::On] {
            let (rows, data_type, reads) =
                scan_key(dir.path(), &written, &table, &int_key, pushdown).await;
            assert_eq!(
                rows, expected,
                "{pushdown:?}: each file answers as it stores"
            );
            assert_eq!(data_type, DataType::Int64, "{pushdown:?}");
            assert_eq!(
                (
                    reads.answers.load(Ordering::Relaxed),
                    reads.values.load(Ordering::Relaxed)
                ),
                (1, 1),
                "{pushdown:?}: one file's answers and one file's texts are read"
            );
        }

        // json_get_str: the file storing its answers is read for them, cast from
        // the type the file reads strings in; every other file computes them,
        // the one storing the texts from its texts.
        let str_key =
            JsonKeyColumn::answer(1, "attributes", "status", JsonAnswer::Str).expect("a key");
        let mut expected = vec![
            (1, None),
            (2, None),
            (3, None),
            (4, None),
            (5, None),
            (11, None),
            (12, Some("78".to_string())),
            (13, None),
            (14, None),
            (15, None),
        ];
        for first in [21, 41] {
            expected.extend([
                (first, None),
                (first + 1, Some("404".to_string())),
                (first + 2, None),
                (first + 3, None),
                (first + 4, None),
            ]);
        }
        expected.extend((31..36).map(|id| (id, Some("-5".to_string()))));
        expected.sort();
        let (rows, data_type, reads) = scan_key(
            dir.path(),
            &written,
            &table,
            &str_key,
            ProjectionPushdown::On,
        )
        .await;
        assert_eq!(rows, expected, "json_get_str");
        assert_eq!(data_type, DataType::Utf8, "json_get_str's result type");
        assert_eq!(reads.answers.load(Ordering::Relaxed), 1);

        // Returned as a dictionary: the same answers, every file's rows in the
        // dictionary type, and the file storing them read for them.
        let dictionary_key = str_key.as_dictionary().expect("a string answer");
        for pushdown in [ProjectionPushdown::Off, ProjectionPushdown::On] {
            let (rows, data_type, reads) =
                scan_key(dir.path(), &written, &table, &dictionary_key, pushdown).await;
            assert_eq!(rows, expected, "{pushdown:?}: json_get_str as a dictionary");
            assert_eq!(
                data_type,
                super::super::stored_dictionary_type(DataType::Utf8),
                "{pushdown:?}"
            );
            assert_eq!(reads.answers.load(Ordering::Relaxed), 1, "{pushdown:?}");
        }

        // A table column named like the answer column is the table's data.
        let named_like_answer = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("attributes", DataType::Utf8View, true),
            Field::new(&int_answer, DataType::Int64, true),
        ]));
        let (rows, _, reads) = scan_key(
            dir.path(),
            &written,
            &named_like_answer,
            &int_key,
            ProjectionPushdown::On,
        )
        .await;
        // The texts are still the file's own: the first file's answer with them.
        let mut computed_everywhere: Vec<_> = [21, 31, 41].into_iter().flat_map(computed).collect();
        computed_everywhere.extend([
            (1, Some("7".to_string())),
            (2, Some("7".to_string())),
            (3, None),
            (4, None),
            (5, Some("7".to_string())),
            (11, Some("77".to_string())),
            (12, Some("78".to_string())),
            (13, None),
            (14, None),
            (15, Some("79".to_string())),
        ]);
        computed_everywhere.sort();
        assert_eq!(rows, computed_everywhere);
        assert_eq!(reads.answers.load(Ordering::Relaxed), 0);
    }

    /// A string answer a file stores as a dictionary layout is returned as that
    /// dictionary, not expanded and dictionary-encoded again: the first rows'
    /// batch carries the layout's whole dictionary, including the value only
    /// later rows use, which re-encoding that batch's strings would not.
    #[tokio::test]
    async fn a_stored_dictionary_is_returned_without_expanding_it() {
        use super::super::{JsonAnswer, hidden_answer_column_name, stored_dictionary_type};
        use arrow::array::DictionaryArray;
        use arrow::datatypes::UInt32Type;

        let dir = tempfile::tempdir().expect("temp dir");
        let rows = 3 * 8192;
        let answer = hidden_answer_column_name("attributes", "url.path", JsonAnswer::Str);
        // Rows of the first block hold "/a" and "/b"; rows after it only "/c".
        let paths: StringArray = (0..rows)
            .map(|row| {
                Some(if row >= 8192 {
                    "/c"
                } else if row % 2 == 0 {
                    "/a"
                } else {
                    "/b"
                })
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("attributes", DataType::Utf8, true),
                Field::new(&answer, DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    0..i64::try_from(rows).expect("rows"),
                )),
                Arc::new(StringArray::from(vec![Some("{}"); rows])),
                Arc::new(paths),
            ],
        )
        .expect("batch");
        let path = dir.path().join("dictionary.vortex");
        let size = write_vortex(&path, &batch).await;
        let footer_stores = {
            use vortex::file::OpenOptionsSessionExt;
            let bytes = tokio::fs::read(&path).await.expect("read");
            vortex_session::VortexSession::default()
                .open_options()
                .open_buffer(vortex::buffer::ByteBuffer::from(bytes))
                .expect("open")
                .footer()
                .clone()
        };
        assert!(
            super::super::stores_dictionary(&footer_stores, &answer),
            "precondition: the writer stores the paths as a dictionary layout"
        );

        let table = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("attributes", DataType::Utf8View, true),
        ]));
        let key = JsonKeyColumn::answer(1, "attributes", "url.path", JsonAnswer::Str)
            .and_then(|key| key.as_dictionary())
            .expect("a dictionary answer");
        let ctx = SessionContext::new();
        let format = VortexFormat::new_with_options(
            vortex_session::VortexSession::default(),
            VortexTableOptions {
                projection_pushdown: ProjectionPushdown::On,
                ..VortexTableOptions::default()
            },
        );
        let projection =
            file_projection_with_json_keys(&table, &[0], std::slice::from_ref(&key), &[])
                .expect("projection");
        let source = format
            .file_source(TableSchema::from(Arc::clone(&table)))
            .try_pushdown_projection(&projection)
            .expect("push the projection")
            .expect("the source takes expressions");
        let path = object_store::path::Path::from_filesystem_path(&path).expect("a path");
        let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
            .with_expr_adapter(Some(JsonKeyExprAdapterFactory::shared()))
            .with_file(PartitionedFile::new(path.to_string(), size))
            .build();
        let plan = format
            .create_physical_plan(&ctx.state(), config)
            .await
            .expect("plan the scan");
        assert_eq!(
            plan.schema().field(1).data_type(),
            &stored_dictionary_type(DataType::Utf8)
        );
        let batches = collect(plan, ctx.task_ctx()).await.expect("run the scan");
        let first = batches
            .iter()
            .find(|batch| {
                batch.num_rows() > 0
                    && batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .is_some_and(|ids| ids.value(0) == 0)
            })
            .expect("the first rows' batch");
        let dictionary = first
            .column(1)
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .expect("a dictionary");
        let used: std::collections::BTreeSet<u32> = dictionary.keys().iter().flatten().collect();
        assert_eq!(used.len(), 2, "the first rows use two of the paths");
        assert_eq!(
            dictionary.values().len(),
            3,
            "the batch carries the file's whole dictionary"
        );
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, rows);
    }

    /// A string column of the table a file stores as a dictionary layout is
    /// returned as that dictionary when the scan reads the column as one
    /// (`JsonKeyColumn::table_column_dictionary`): the first rows' batch carries
    /// the layout's whole dictionary, including the value only later rows use,
    /// which re-encoding that batch's strings would not; and every row, NULLs
    /// included, reads as the column does.
    #[tokio::test]
    async fn a_table_column_stored_as_a_dictionary_is_returned_without_expanding_it() {
        use super::super::stored_dictionary_type;
        use arrow::array::{Array, DictionaryArray, StringViewArray};
        use arrow::datatypes::UInt32Type;

        let dir = tempfile::tempdir().expect("temp dir");
        let rows: usize = 3 * 8192;
        // Rows of the first block hold "a", "b" and NULL; rows after it only "c".
        let services: StringArray = (0..rows)
            .map(|row| {
                if row >= 8192 {
                    Some("c")
                } else if row % 7 == 3 {
                    None
                } else if row % 2 == 0 {
                    Some("a")
                } else {
                    Some("b")
                }
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("service", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    0..i64::try_from(rows).expect("rows"),
                )),
                Arc::new(services.clone()),
            ],
        )
        .expect("batch");
        let path = dir.path().join("dictionary.vortex");
        let size = write_vortex(&path, &batch).await;
        let footer = {
            use vortex::file::OpenOptionsSessionExt;
            let bytes = tokio::fs::read(&path).await.expect("read");
            vortex_session::VortexSession::default()
                .open_options()
                .open_buffer(vortex::buffer::ByteBuffer::from(bytes))
                .expect("open")
                .footer()
                .clone()
        };
        assert!(
            super::super::stores_dictionary(&footer, "service"),
            "precondition: the writer stores the services as a dictionary layout"
        );

        // A Cayenne scan reads string columns as views.
        let service = Field::new("service", DataType::Utf8View, true);
        let table = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            service.clone(),
        ]));
        let key = JsonKeyColumn::table_column_dictionary(1, &service).expect("a string column");
        assert_eq!(key.stored_column(), "service");
        let ctx = SessionContext::new();
        let format = VortexFormat::new_with_options(
            vortex_session::VortexSession::default(),
            VortexTableOptions {
                projection_pushdown: ProjectionPushdown::On,
                ..VortexTableOptions::default()
            },
        );
        let projection =
            file_projection_with_json_keys(&table, &[0], std::slice::from_ref(&key), &[])
                .expect("projection");
        let source = format
            .file_source(TableSchema::from(Arc::clone(&table)))
            .try_pushdown_projection(&projection)
            .expect("push the projection")
            .expect("the source takes expressions");
        let path = object_store::path::Path::from_filesystem_path(&path).expect("a path");
        let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
            .with_expr_adapter(Some(JsonKeyExprAdapterFactory::shared()))
            .with_file(PartitionedFile::new(path.to_string(), size))
            .build();
        let plan = format
            .create_physical_plan(&ctx.state(), config)
            .await
            .expect("plan the scan");
        assert_eq!(
            plan.schema().field(1).data_type(),
            &stored_dictionary_type(DataType::Utf8View)
        );
        let batches = collect(plan, ctx.task_ctx()).await.expect("run the scan");
        let first = batches
            .iter()
            .find(|batch| {
                batch.num_rows() > 0
                    && batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .is_some_and(|ids| ids.value(0) == 0)
            })
            .expect("the first rows' batch");
        let dictionary = first
            .column(1)
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .expect("a dictionary");
        let values = dictionary
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("view values");
        let all: std::collections::BTreeSet<&str> = values.iter().flatten().collect();
        assert_eq!(
            all,
            ["a", "b", "c"].into_iter().collect(),
            "the batch carries the file's whole dictionary"
        );

        // Every row reads as the column: the scan's rows cast back, in id order.
        let mut read: Vec<(i64, Option<String>)> = Vec::new();
        for batch in &batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ids");
            let cast_back =
                arrow::compute::cast(batch.column(1), &DataType::Utf8).expect("cast back");
            let texts = cast_back
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("strings");
            for row in 0..batch.num_rows() {
                read.push((
                    ids.value(row),
                    texts.is_valid(row).then(|| texts.value(row).to_string()),
                ));
            }
        }
        read.sort();
        let expected: Vec<(i64, Option<String>)> = services
            .iter()
            .zip(0_i64..)
            .map(|(service, id)| (id, service.map(str::to_string)))
            .collect();
        assert_eq!(read, expected);
    }
}
