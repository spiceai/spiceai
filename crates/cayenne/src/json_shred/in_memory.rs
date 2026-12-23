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

//! [`JsonKeyColumn`]s of rows a table holds in memory, which store none.
//!
//! [`JsonKeyRowsSource`] computes them while the scan runs, batch by batch in
//! each of its partitions, so planning a query reads no document. Rows that
//! stay in memory between queries keep the columns computed for them
//! ([`KeptJsonKeys`]): the first scan that reads a key of a batch computes it
//! for the whole batch, and later scans reuse it.

use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions};
use arrow::datatypes::SchemaRef;
use arrow_tools::batch_bytes::RetainedBytes;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ColumnStatistics, Result, Statistics, exec_err};
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_plan::common::compute_record_batch_statistics;
use datafusion::physical_plan::coop::cooperative;
use datafusion::physical_plan::execution_plan::SchedulingType;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayFormatType, Partitioning, PhysicalExpr};
use datafusion_datasource::memory::MemorySourceConfig;
use datafusion_datasource::source::DataSource;
use futures::StreamExt;
use parking_lot::Mutex;

use super::JsonKeyColumn;

/// The bytes a batch's kept columns may hold however small the batch is, so a
/// batch of a few rows, whose columns are mostly allocation granularity, still
/// keeps the keys a query reads.
const MIN_KEPT_BYTES: usize = 4 * 1024;

/// The key columns of one batch of rows a table holds in memory, as a data file
/// stores them for its rows: the text of a key, and the answers of the functions
/// that read it, each for every row of the batch.
///
/// A column is computed when a scan first asks for it. The documents are read
/// once per key: the text found is kept beside the answers made from it, and the
/// answers of another function over the key are made from that text. A column
/// here always holds what [`JsonKeyColumn::values`] returns for the batch's
/// documents, and a scan reads the documents only for a column it does not
/// find here, whatever put the others there.
///
/// The columns of one batch hold at most as many bytes as the batch does, or
/// [`MIN_KEPT_BYTES`] for a smaller batch, not counting what they share with
/// it. So they add no more than the table's rows in memory take, plus that
/// floor for each batch, and the table bounds those rows by writing them to
/// files. Columns made by [`Self::counted_in`] a memory pool are counted
/// there too, and kept only while the pool has room for them. A column that
/// does not fit is computed for each scan that reads it.
#[derive(Default)]
pub(crate) struct KeptJsonKeys {
    /// Held while a column is computed, so scans that read one key of a batch
    /// at the same time compute it once. Never held across an `await`.
    columns: Mutex<Vec<KeptColumn>>,
    /// What `columns` hold beyond their batch, counted in a memory pool and
    /// returned to it when the columns drop. `None` counts nothing.
    memory: Option<MemoryReservation>,
    /// Rows whose documents were read to compute a column.
    #[cfg(test)]
    rows_read: std::sync::atomic::AtomicUsize,
}

#[derive(Clone)]
struct KeptColumn {
    key: JsonKeyColumn,
    values: ArrayRef,
}

impl KeptJsonKeys {
    /// No columns yet. What is kept later is counted in the pool `memory`
    /// counts in, and a column that pool refuses is not kept.
    pub(crate) fn counted_in(memory: &MemoryReservation) -> Self {
        Self {
            memory: Some(memory.new_empty()),
            ..Self::default()
        }
    }

    /// `key` for every row of `rows`, the batch these columns belong to.
    fn column(&self, key: &JsonKeyColumn, rows: &RecordBatch) -> Result<ArrayRef> {
        let mut columns = self.columns.lock();
        if let Some(at) = columns.iter().position(|held| held.key.same_values(key)) {
            let values = Arc::clone(&columns[at].values);
            if values.data_type() == key.field.data_type() {
                return Ok(values);
            }
            // The same values in another type: a scan returns an answer as a
            // dictionary while every file stores it as one, else as strings.
            // The type read last is the one kept, if it fits.
            let values = arrow::compute::cast(&values, key.field.data_type())?;
            let held = columns.remove(at);
            if !self.keep(&mut columns, key, &values, rows) {
                columns.insert(at, held);
            }
            return Ok(values);
        }
        // An answer is made from its key's text, which is what the documents
        // are read for; any other column is read from them as it is.
        let text_key = key.key_text();
        let read_key = text_key.as_ref().unwrap_or(key);
        let held_text = columns
            .iter()
            .find(|held| held.key.same_values(read_key))
            .map(|held| Arc::clone(&held.values));
        let read = if let Some(text) = &held_text {
            Arc::clone(text)
        } else {
            #[cfg(test)]
            self.rows_read
                .fetch_add(rows.num_rows(), std::sync::atomic::Ordering::Relaxed);
            let mut read = read_key.values(read_key.source_in(rows)?.as_ref())?;
            read.shrink_to_fit();
            read
        };
        if text_key.is_none() {
            self.keep(&mut columns, key, &read, rows);
            return Ok(read);
        }
        let mut answers = key.values_from_text(&read)?;
        answers.shrink_to_fit();
        // The answers first: they are what the next such query asks for.
        self.keep(&mut columns, key, &answers, rows);
        if held_text.is_none() {
            self.keep(&mut columns, read_key, &read, rows);
        }
        Ok(answers)
    }

    /// Adds `values` to `columns`, the columns kept here, if all of them then
    /// fit the batch's bound and the memory pool counts them, and says whether
    /// it did. The pool's count is left at what `columns` held when it did
    /// not.
    fn keep(
        &self,
        columns: &mut Vec<KeptColumn>,
        key: &JsonKeyColumn,
        values: &ArrayRef,
        rows: &RecordBatch,
    ) -> bool {
        let mut bytes = RetainedBytes::new();
        bytes.add(rows);
        let held_by_rows = bytes.buffer_bytes();
        for held in columns.iter() {
            bytes.add_array(held.values.as_ref());
        }
        bytes.add_array(values.as_ref());
        let held_by_columns = bytes.buffer_bytes().saturating_sub(held_by_rows);
        let fits = held_by_columns <= held_by_rows.max(MIN_KEPT_BYTES)
            && self
                .memory
                .as_ref()
                .is_none_or(|memory| memory.try_resize(held_by_columns).is_ok());
        if fits {
            columns.push(KeptColumn {
                key: key.clone(),
                values: Arc::clone(values),
            });
        }
        fits
    }

    /// The columns kept for `rows`, the rows of this batch that `selected`
    /// selects: those kept for the whole batch that fit the bound of `rows`.
    ///
    /// # Errors
    ///
    /// An error of the `arrow` kernel that selects the rows.
    pub(crate) fn of_selected_rows(
        &self,
        selected: &BooleanArray,
        rows: &RecordBatch,
    ) -> std::result::Result<Self, arrow::error::ArrowError> {
        let whole = self.columns.lock().clone();
        let of_selected = Self {
            memory: self.memory.as_ref().map(MemoryReservation::new_empty),
            ..Self::default()
        };
        let mut columns = Vec::with_capacity(whole.len());
        for column in whole {
            let values = arrow::compute::filter(column.values.as_ref(), selected)?;
            of_selected.keep(&mut columns, &column.key, &values, rows);
        }
        *of_selected.columns.lock() = columns;
        Ok(of_selected)
    }

    /// Adds what the kept columns hold to `bytes`.
    pub(crate) fn add_bytes_to(&self, bytes: &mut RetainedBytes) {
        for column in self.columns.lock().iter() {
            bytes.add_array(column.values.as_ref());
        }
    }

    /// How many rows' documents were read to compute a column, a row once per
    /// column.
    #[cfg(test)]
    pub(crate) fn rows_read(&self) -> usize {
        self.rows_read.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many columns are kept.
    #[cfg(test)]
    pub(crate) fn columns_kept(&self) -> usize {
        self.columns.lock().len()
    }
}

/// One batch of the rows a [`JsonKeyRowsSource`] returns.
#[derive(Clone)]
pub(crate) struct JsonKeyRows {
    /// The table columns the scan returns.
    pub(crate) projected: RecordBatch,
    /// The rows the key columns are read from, with every table column.
    pub(crate) rows: RecordBatch,
    /// Which of `rows` are in `projected`; `None` when all are.
    pub(crate) visible: Option<BooleanArray>,
    /// The columns kept for `rows`; `None` when nothing holds `rows` after the
    /// scan.
    pub(crate) kept: Option<Arc<KeptJsonKeys>>,
}

impl JsonKeyRows {
    /// `projected`, then one column per key of `keys`.
    fn with_keys(&self, keys: &[JsonKeyColumn], schema: &SchemaRef) -> Result<RecordBatch> {
        let mut columns = self.projected.columns().to_vec();
        for key in keys {
            let values = match &self.kept {
                Some(kept) => kept.column(key, &self.rows)?,
                None => key.values(key.source_in(&self.rows)?.as_ref())?,
            };
            columns.push(match &self.visible {
                Some(visible) => arrow::compute::filter(values.as_ref(), visible)?,
                None => values,
            });
        }
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(self.projected.num_rows())),
        )?)
    }
}

/// Returns rows a table holds in memory with key columns after the table
/// columns, each computed when the scan reads the batch it belongs to.
#[derive(Clone)]
pub(crate) struct JsonKeyRowsSource {
    partitions: Arc<[Vec<JsonKeyRows>]>,
    keys: Arc<[JsonKeyColumn]>,
    /// The table columns, then the key columns.
    schema: SchemaRef,
}

impl JsonKeyRowsSource {
    /// `schema` is the schema of the batches' `projected` columns followed by
    /// the fields of `keys`.
    pub(crate) fn new(
        partitions: Vec<Vec<JsonKeyRows>>,
        keys: &[JsonKeyColumn],
        schema: SchemaRef,
    ) -> Self {
        Self {
            partitions: partitions.into(),
            keys: keys.into(),
            schema,
        }
    }
}

/// Whether `source` returns rows held in memory rather than read from a file.
pub(crate) fn reads_memory(source: &dyn DataSource) -> bool {
    source.is::<MemorySourceConfig>()
        || source.is::<JsonKeyRowsSource>()
        || source.is::<crate::provider::selective_branch::SelectiveMemorySource>()
}

impl fmt::Debug for JsonKeyRowsSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JsonKeyRowsSource")
            .field("partitions", &self.partitions.len())
            .field("keys", &self.keys)
            .finish_non_exhaustive()
    }
}

impl DataSource for JsonKeyRowsSource {
    fn open(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some(batches) = self.partitions.get(partition).map(Vec::len) else {
            return exec_err!(
                "Cannot read partition {partition} of rows held in {} partitions",
                self.partitions.len()
            );
        };
        let source = self.clone();
        let stream = futures::stream::iter(0..batches).map(move |batch| {
            source.partitions[partition][batch].with_keys(&source.keys, &source.schema)
        });
        Ok(Box::pin(cooperative(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        ))))
    }

    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let names: Vec<&str> = self.keys.iter().map(JsonKeyColumn::name).collect();
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                let sizes: Vec<usize> = self.partitions.iter().map(Vec::len).collect();
                write!(
                    f,
                    "partitions={}, partition_sizes={sizes:?}, json_keys=[{}]",
                    sizes.len(),
                    names.join(", ")
                )
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "format=memory")?;
                writeln!(f, "json_keys={}", names.join(", "))
            }
        }
    }

    fn output_partitioning(&self) -> Partitioning {
        Partitioning::UnknownPartitioning(self.partitions.len())
    }

    fn eq_properties(&self) -> EquivalenceProperties {
        EquivalenceProperties::new(Arc::clone(&self.schema))
    }

    fn scheduling_type(&self) -> SchedulingType {
        SchedulingType::Cooperative
    }

    /// The statistics of the table columns; a key column's are unknown until it
    /// is computed.
    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        let partitions = match partition {
            Some(partition) => self.partitions.get(partition..=partition),
            None => Some(&self.partitions[..]),
        };
        let Some(partitions) = partitions else {
            return Ok(Arc::new(Statistics::new_unknown(&self.schema)));
        };
        let projected: Vec<Vec<RecordBatch>> = partitions
            .iter()
            .map(|batches| {
                batches
                    .iter()
                    .map(|batch| batch.projected.clone())
                    .collect()
            })
            .collect();
        let table_columns = self.schema.fields().len() - self.keys.len();
        let mut statistics = compute_record_batch_statistics(
            &projected,
            &self.schema,
            Some((0..table_columns).collect()),
        );
        statistics.total_byte_size = match statistics.total_byte_size {
            Precision::Exact(bytes) => Precision::Inexact(bytes),
            other => other,
        };
        statistics
            .column_statistics
            .resize(self.schema.fields().len(), ColumnStatistics::new_unknown());
        Ok(Arc::new(statistics))
    }

    fn with_fetch(&self, _limit: Option<usize>) -> Option<Arc<dyn DataSource>> {
        None
    }

    fn fetch(&self) -> Option<usize> {
        None
    }

    fn try_swapping_with_projection(
        &self,
        _projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn DataSource>>> {
        Ok(None)
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}
