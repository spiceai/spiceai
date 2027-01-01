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

//! Hides the bounds of a Parquet footer that do not hold for every value of their column.
//!
//! The bounds of a float column leave `NaN` out, and no footer says that a `NaN` is there. A scan
//! that skips row groups or pages by them loses rows, because `DataFusion` compares `NaN` like any
//! other value.

use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::error::Result;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::basic::{LogicalType, SortOrder, Type as ParquetType};
use datafusion::parquet::errors::Result as ParquetResult;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::schema::types::ColumnDescriptor;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::FutureExt;
use futures::future::BoxFuture;

/// Whether a Parquet leaf column stores floats. Decided by the file, not by
/// the table: a file can store as `DOUBLE` a column that the table reads as
/// another type.
#[must_use]
pub fn is_float_leaf(column: &ColumnDescriptor) -> bool {
    matches!(
        column.physical_type(),
        ParquetType::FLOAT | ParquetType::DOUBLE
    ) || column.logical_type_ref() == Some(&LogicalType::Float16)
}

/// Whether a leaf column has bounds in another order than its type. The
/// deprecated `min` and `max`, all that a file of an old writer has, compare as
/// signed: "é" is less than "a", and 4294967295 is -1. For booleans both orders
/// are the same. `DataFusion` does not use such bounds of a row group either,
/// but it does use those that the page index has for unsigned integers.
#[must_use]
pub fn has_bounds_in_another_order(metadata: &ParquetMetaData, index: usize) -> bool {
    let column = metadata.file_metadata().schema_descr().column(index);
    column.sort_order() != SortOrder::SIGNED
        && column.physical_type() != ParquetType::BOOLEAN
        && metadata.row_groups().iter().any(|row_group| {
            let bounds = row_group.column(index).statistics();
            bounds.is_some_and(|bounds| {
                bounds.is_min_max_deprecated()
                    && (bounds.min_bytes_opt().is_some() || bounds.max_bytes_opt().is_some())
            })
        })
}

/// `metadata` without the statistics, column index and bloom filter of every
/// leaf that stores floats or has bounds in another order than its type, nested
/// ones included. Row-group, page, bloom and runtime pruning all take their
/// bounds from here, and keep what has none. With `columns` only the leaves
/// under these root columns lose their bounds.
fn hide_untrusted_bounds(
    metadata: Arc<ParquetMetaData>,
    columns: Option<&HashSet<String>>,
) -> ParquetResult<Arc<ParquetMetaData>> {
    let schema = metadata.file_metadata().schema_descr_ptr();
    let hidden: Vec<bool> = schema
        .columns()
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let name = column.path().parts().first();
            columns.is_none_or(|columns| name.is_some_and(|name| columns.contains(name)))
                && (is_float_leaf(column) || has_bounds_in_another_order(&metadata, index))
        })
        .collect();
    if !hidden.contains(&true) {
        return Ok(metadata);
    }
    let mut builder = Arc::unwrap_or_clone(metadata).into_builder();
    let row_groups = builder
        .take_row_groups()
        .into_iter()
        .map(|row_group| {
            let mut row_group = row_group.into_builder();
            let columns = row_group
                .take_columns()
                .into_iter()
                .zip(&hidden)
                .map(|(column, hidden)| {
                    if !hidden {
                        return Ok(column);
                    }
                    column
                        .into_builder()
                        .clear_statistics()
                        .set_column_index_offset(None)
                        .set_column_index_length(None)
                        .set_bloom_filter_offset(None)
                        .set_bloom_filter_length(None)
                        .build()
                })
                .collect::<ParquetResult<Vec<_>>>()?;
            row_group.set_column_metadata(columns).build()
        })
        .collect::<ParquetResult<Vec<_>>>()?;
    // A loaded page index still holds the hidden bounds. Without it the
    // reader loads the index again, from the offsets that are left.
    Ok(Arc::new(
        builder
            .set_row_groups(row_groups)
            .set_page_index(None)
            .build(),
    ))
}

/// Readers that apply [`hide_untrusted_bounds`] to every footer.
#[derive(Debug)]
pub struct BoundsHiddenReaderFactory {
    inner: Arc<dyn ParquetFileReaderFactory>,
    columns: Option<Arc<HashSet<String>>>,
}

impl BoundsHiddenReaderFactory {
    /// `columns` are the root columns whose bounds a scan can use, those of its filter. Without
    /// them the readers hide the untrusted bounds of every column.
    #[must_use]
    pub fn new(inner: Arc<dyn ParquetFileReaderFactory>, columns: Option<HashSet<String>>) -> Self {
        Self {
            inner,
            columns: columns.map(Arc::new),
        }
    }
}

impl ParquetFileReaderFactory for BoundsHiddenReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let inner = self.inner.create_reader(
            partition_index,
            partitioned_file,
            metadata_size_hint,
            metrics,
        )?;
        Ok(Box::new(BoundsHiddenReader {
            inner,
            columns: self.columns.clone(),
        }))
    }
}

struct BoundsHiddenReader {
    inner: Box<dyn AsyncFileReader + Send>,
    columns: Option<Arc<HashSet<String>>>,
}

impl AsyncFileReader for BoundsHiddenReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            let metadata = self.inner.get_metadata(options).await?;
            hide_untrusted_bounds(metadata, self.columns.as_deref())
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field};

    /// Only leaves that store floats lose their bounds, at any depth.
    #[test]
    fn hide_untrusted_bounds_covers_nested_and_half_precision_leaves() {
        use arrow::array::{
            ArrayRef, DictionaryArray, Float16Array, Float32Array, Float64Array, Int32Array,
            Int64Array, ListArray, RecordBatch, StructArray,
        };
        use arrow::datatypes::{Float32Type, Int32Type};
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::arrow::arrow_reader::ArrowReaderMetadata;
        use datafusion::parquet::file::metadata::PageIndexPolicy;
        use datafusion::parquet::file::properties::WriterProperties;

        let int = || Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
        let double = || Arc::new(Float64Array::from(vec![1.0, 2.0])) as ArrayRef;
        let half = Float32Array::from(vec![1.0, 2.0]);
        let half = arrow::compute::cast(&half, &DataType::Float16).expect("cast to Float16");
        assert!(half.as_any().is::<Float16Array>());
        let batch = RecordBatch::try_from_iter([
            ("int", int()),
            ("double", double()),
            ("half", half),
            (
                "list",
                Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>([
                    Some([Some(1.0)]),
                    Some([Some(2.0)]),
                ])) as ArrayRef,
            ),
            (
                "dict",
                Arc::new(
                    DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0, 1]), double())
                        .expect("dictionary"),
                ) as ArrayRef,
            ),
            (
                "s",
                Arc::new(StructArray::from(vec![
                    (
                        Arc::new(Field::new("f", DataType::Float64, false)),
                        double(),
                    ),
                    (Arc::new(Field::new("i", DataType::Int64, false)), int()),
                ])) as ArrayRef,
            ),
        ])
        .expect("valid batch");
        let properties = WriterProperties::builder()
            .set_bloom_filter_enabled(true)
            .build();
        let mut file = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut file, batch.schema(), Some(properties)).expect("writer");
        writer.write(&batch).expect("write parquet");
        writer.close().expect("close parquet");
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let footer = ArrowReaderMetadata::load(&Bytes::from(file), options).expect("read footer");
        assert!(
            footer
                .metadata()
                .page_index()
                .is_some_and(|index| index.has_column_indexes())
        );

        let bounded = |metadata: &ParquetMetaData| -> Vec<String> {
            metadata
                .row_group(0)
                .columns()
                .iter()
                .filter(|column| {
                    let bounds = [
                        column.statistics().is_some(),
                        column.column_index_offset().is_some(),
                        column.bloom_filter_offset().is_some(),
                    ];
                    assert!(
                        bounds.iter().all(|bound| *bound == bounds[0]),
                        "{} has some of its bounds: {bounds:?}",
                        column.column_path()
                    );
                    bounds[0]
                })
                .map(|column| column.column_path().string())
                .collect()
        };
        assert_eq!(bounded(footer.metadata()).len(), 7);
        let hide = |filter_columns: &[&str]| {
            let filter_columns = filter_columns.iter().map(|name| (*name).to_string());
            let filter_columns = filter_columns.collect();
            hide_untrusted_bounds(Arc::clone(footer.metadata()), Some(&filter_columns))
                .expect("hide bounds")
        };
        let all = hide(&["int", "double", "half", "list", "dict", "s"]);
        assert_eq!(bounded(&all), ["int", "s.i"]);
        assert!(
            all.page_index().is_none(),
            "a loaded index has the bounds of every page"
        );
        assert_eq!(bounded(&hide(&["s"])).len(), 6);
        let every_column = hide_untrusted_bounds(Arc::clone(footer.metadata()), None);
        assert_eq!(bounded(&every_column.expect("hide bounds")), ["int", "s.i"]);
        // A filter on no float column costs no copy of the footer.
        assert!(Arc::ptr_eq(&hide(&["int"]), footer.metadata()));
    }
}
