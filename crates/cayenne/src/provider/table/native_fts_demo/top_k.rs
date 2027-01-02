// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! A bounded sort directly over native text matches. Keep only sort keys and
//! physical row addresses in `DataFusion`'s heap, and read the remaining projected
//! columns of the winners from the pinned view.

use std::fmt::{Display, Formatter};
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, RecordBatch, UInt32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type, UInt64Type};
use cayenne_text_search::query::FileMatches;
use datafusion::error::Result;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, lit};
use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, SendableRecordBatchStream,
};
use futures::TryStreamExt;
use roaring::RoaringBitmap;
use vortex::arrow::ArrowSessionExt;
use vortex_datafusion::SortedFileOrder;

use super::{
    MatchInputs, NativeMatchExec, OrderedHits, external, invalid, live_object, read_hit_rows,
};

/// Only the global top K may discard losers. Do not cross a filter, an inner
/// limit, a projection or any operator that can change a sort key or row set.
pub(crate) fn match_top_k(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    // A delegating wrapper may add work (for example, instrumentation)
    // which replacing its public downcast identity would silently discard.
    if plan.downcast_delegate().is_some() {
        return Ok(None);
    }
    let sort = if let Some(merge) = plan.downcast_ref::<SortPreservingMergeExec>() {
        let Some(sort) = merge.input().downcast_ref::<SortExec>() else {
            return Ok(None);
        };
        if merge.input().downcast_delegate().is_some()
            || !sort.preserve_partitioning()
            || merge.fetch() != sort.fetch()
            || merge.expr() != sort.expr()
        {
            return Ok(None);
        }
        sort
    } else if let Some(sort) = plan.downcast_ref::<SortExec>()
        && sort.input().output_partitioning().partition_count() == 1
    {
        sort
    } else {
        return Ok(None);
    };
    let cooperative = sort.input().downcast_ref::<CooperativeExec>();
    let input = cooperative.map_or(sort.input(), CooperativeExec::input);
    let (Some(fetch), Some(scan)) = (sort.fetch(), input.downcast_ref::<NativeMatchExec>()) else {
        return Ok(None);
    };
    if sort.input().downcast_delegate().is_some()
        || input.downcast_delegate().is_some()
        || !(1..=crate::optimizer_rules::ONE_HEAP_MAX_FETCH).contains(&fetch)
        || scan.inputs.limit.is_some()
        || scan.top_k.is_some()
    {
        return Ok(None);
    }
    // Only discard a pushed filter if the sort being replaced owns it.
    let produced = sort.dynamic_expressions_produced();
    if scan.pushed.iter().any(|filter| {
        !produced.iter().any(|expr| {
            expr.expression_id().is_some() && expr.expression_id() == filter.expression_id()
        })
    }) {
        return Ok(None);
    }
    let Some(top_k) = MatchTopK::new(scan, sort.expr(), fetch)? else {
        return Ok(None);
    };
    let Some(files) = scan.files_for(sort.expr()) else {
        return Ok(None);
    };
    let scan: Arc<dyn ExecutionPlan> = Arc::new(NativeMatchExec {
        inputs: Arc::clone(&scan.inputs),
        schema: Arc::clone(&scan.schema),
        files,
        pushed: Vec::new(),
        top_k: Some(Arc::new(top_k)),
        // One global heap returns exactly this plan's schema and ordering.
        cache: Arc::clone(plan.properties()),
    });
    Ok(Some(if cooperative.is_some() {
        Arc::new(CooperativeExec::new(scan))
    } else {
        scan
    }))
}

#[derive(Debug, Clone)]
pub(super) struct MatchTopK {
    pub(super) fetch: usize,
    /// Keys first, then any other columns needed for exact scan predicates.
    read: SchemaRef,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    /// Keys followed by a file index and physical row.
    candidates: SchemaRef,
    order: LexOrdering,
    /// Physical order that could justify keeping only a prefix or suffix.
    physical: Option<(SortedFileOrder, bool)>,
    deferred: SchemaRef,
    pub(super) metrics: ExecutionPlanMetricsSet,
    ordered_files: Count,
    candidate_rows: Count,
    hydrated_rows: Count,
}

impl Display for MatchTopK {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "top_k={}, order=[{}], deferred={:?}",
            self.fetch,
            self.order,
            self.deferred
                .fields()
                .iter()
                .map(|field| field.name())
                .collect::<Vec<_>>()
        )
    }
}

impl MatchTopK {
    fn new(scan: &NativeMatchExec, by: &LexOrdering, fetch: usize) -> Result<Option<Self>> {
        let mut keys = Vec::new();
        let mut order = Vec::new();
        for sort in by {
            let Some(column) = sort.expr.downcast_ref::<Column>() else {
                return Ok(None);
            };
            let field = scan.schema.field(column.index());
            if field.name() != column.name()
                || !crate::optimizer_rules::compares_as_it_sorts(field.data_type())
                || keys.iter().any(|f: &Field| f.name() == column.name())
            {
                return Ok(None);
            }
            order.push(PhysicalSortExpr::new(
                Arc::new(Column::new(column.name(), keys.len())),
                sort.options,
            ));
            keys.push(field.clone());
        }
        let Some(order) = LexOrdering::new(order) else {
            return Ok(None);
        };
        let deferred = Arc::new(Schema::new(
            scan.schema
                .fields()
                .iter()
                .filter(|field| !keys.contains(field.as_ref()))
                .cloned()
                .collect::<Vec<_>>(),
        ));
        let physical = scan.inputs.file_order.as_ref().and_then(|physical| {
            let reverse =
                physical.columns().first()?.options.descending != by.first().options.descending;
            if by.len() > physical.columns().len() {
                return None;
            }
            for ((sort, key), stored) in by.iter().zip(&keys).zip(physical.columns()) {
                if stored.name != *key.name()
                    || (stored.options.descending ^ reverse) != sort.options.descending
                    || (key.is_nullable()
                        && (stored.options.nulls_first ^ reverse) != sort.options.nulls_first)
                {
                    return None;
                }
            }
            Some((physical.clone(), reverse))
        });
        if deferred.fields().is_empty() && physical.is_none() {
            return Ok(None);
        }
        let mut fields = keys.clone();
        if let Some(predicate) = &scan.inputs.predicate {
            for column in collect_columns(predicate) {
                let field = scan.inputs.table_schema.field_with_name(column.name())?;
                if !fields.contains(field) {
                    fields.push(field.clone());
                }
            }
        }
        let read = Arc::new(Schema::new(fields));
        let predicate = scan
            .inputs
            .predicate
            .as_ref()
            .map(|expr| reassign_expr_columns(Arc::clone(expr), &read))
            .transpose()?;
        // Address columns are accessed by position, never by name.
        keys.push(Field::new("file", DataType::UInt64, false));
        keys.push(Field::new("row", DataType::UInt32, false));
        let metrics = ExecutionPlanMetricsSet::new();
        Ok(Some(Self {
            ordered_files: MetricBuilder::new(&metrics).counter("ordered_files", 0),
            candidate_rows: MetricBuilder::new(&metrics).counter("candidate_rows", 0),
            hydrated_rows: MetricBuilder::new(&metrics).counter("hydrated_rows", 0),
            fetch,
            read,
            predicate,
            candidates: Arc::new(Schema::new(keys)),
            order,
            physical,
            deferred,
            metrics,
        }))
    }

    pub(super) fn with_fresh_metrics(&self) -> Self {
        let metrics = ExecutionPlanMetricsSet::new();
        Self {
            ordered_files: MetricBuilder::new(&metrics).counter("ordered_files", 0),
            candidate_rows: MetricBuilder::new(&metrics).counter("candidate_rows", 0),
            hydrated_rows: MetricBuilder::new(&metrics).counter("hydrated_rows", 0),
            metrics,
            ..self.clone()
        }
    }

    pub(super) fn execute(
        self: &Arc<Self>,
        scan: &NativeMatchExec,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(invalid("Native text top K has one partition"));
        }
        // A separate heap and threshold per execution, even for a cached plan.
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            self.order
                .iter()
                .map(|sort| Arc::clone(&sort.expr))
                .collect(),
            lit(true),
        ));
        let keep = if context
            .session_config()
            .options()
            .optimizer
            .enable_topk_dynamic_filter_pushdown
        {
            scan.keep_check(&[Arc::clone(&filter) as Arc<dyn PhysicalExpr>])
        } else {
            scan.keep_check(&[])
        };
        let inputs = Arc::clone(&scan.inputs);
        let names = Arc::clone(&scan.files);
        // The bounded SortExec owns the heap and its metrics for this execution.
        let source = StreamingTableExec::try_new(
            Arc::clone(&self.candidates),
            vec![Arc::new(CandidatePartition {
                inputs: Arc::clone(&inputs),
                names: Arc::clone(&names),
                keep,
                top_k: Arc::clone(self),
            })],
            None,
            [],
            false,
            None,
        )?;
        let sort = SortExec::new(self.order.clone(), Arc::new(source))
            .with_fetch(Some(self.fetch))
            .with_dynamic_filter_expr(filter)?;
        let mut winners = sort.execute(0, context)?;
        let schema = Arc::clone(&scan.schema);
        let top_k = Arc::clone(self);
        let mut builder = RecordBatchReceiverStream::builder(Arc::clone(&schema), 2);
        let tx = builder.tx();
        builder.spawn(async move {
            while let Some(batch) = winners.try_next().await? {
                let output = top_k.hydrate(&inputs, &names, &schema, batch).await?;
                if tx.send(Ok(output)).await.is_err() {
                    break;
                }
            }
            Ok(())
        });
        Ok(builder.build())
    }

    /// Filtering and deleting rows preserves file order. If this file really
    /// has the requested order, only its first K surviving matches can win
    /// globally. The same argument applies to its last K for the reverse order.
    /// Equal keys are interchangeable. No ordering between files is assumed.
    async fn select(
        &self,
        inputs: &MatchInputs,
        id: u64,
        file: FileMatches,
        batch_size: usize,
        send: tokio::sync::mpsc::Sender<Result<RecordBatch>>,
    ) -> Result<()> {
        let object = live_object(&inputs.live, &file.file)?;
        let mut rows = file.rows;
        let mut reverse = None;
        if let Some((order, backwards)) = &self.physical
            && rows.len() > self.fetch as u64
        {
            let data = &inputs.data;
            let opened = data
                .format
                .open_file(&data.runtime_env, &data.store, &data.url, &object)
                .await?;
            if rows
                .max()
                .is_some_and(|row| u64::from(row) >= opened.row_count())
            {
                return Err(invalid("Native text hit points outside its Vortex file"));
            }
            if order.attested_by(opened.footer())
                && let Ok(schema) = data
                    .format
                    .session()
                    .arrow()
                    .to_arrow_schema(opened.dtype())
                && self.read.fields().iter().take(self.order.len()).all(|key| {
                    schema
                        .field_with_name(key.name())
                        .is_ok_and(|stored| stored.data_type() == key.data_type())
                })
            {
                reverse = Some(*backwards);
                self.ordered_files.add(1);
            }
        }
        if let Some(backwards) = reverse
            && self.predicate.is_none()
        {
            let excess = rows.len() - self.fetch as u64;
            if backwards {
                rows.remove_smallest(excess);
            } else {
                rows.remove_biggest(excess);
            }
        }
        // Even an unattested file with all rows matching reads only a
        // session batch of sort keys and predicate columns at a time.
        let mut hits = rows.into_iter();
        loop {
            let rows: RoaringBitmap = hits.by_ref().take(batch_size).collect();
            if rows.is_empty() {
                return Ok(());
            }
            let values =
                read_hit_rows(&inputs.data, &object, self.read.fields(), &self.read, &rows).await?;
            let mut columns = values.columns()[..self.order.len()].to_vec();
            columns.push(Arc::new(UInt64Array::from_value(id, values.num_rows())));
            columns.push(Arc::new(UInt32Array::from_iter_values(rows.iter())));
            let mut batch = RecordBatch::try_new(Arc::clone(&self.candidates), columns)?;
            if let Some(predicate) = &self.predicate {
                let mask = predicate.evaluate(&values)?.into_array(values.num_rows())?;
                let mask = mask
                    .as_boolean_opt()
                    .ok_or_else(|| invalid("Native text filter is not a boolean"))?;
                batch = arrow::compute::filter_record_batch(&batch, mask)?;
            }
            if let Some(backwards) = reverse
                && batch.num_rows() > self.fetch
            {
                let start = if backwards {
                    batch.num_rows() - self.fetch
                } else {
                    0
                };
                batch = batch.slice(start, self.fetch);
            }
            if batch.num_rows() > 0 && send.send(Ok(batch)).await.is_err() {
                return Ok(());
            }
        }
    }

    async fn hydrate(
        &self,
        inputs: &MatchInputs,
        names: &[String],
        schema: &SchemaRef,
        batch: RecordBatch,
    ) -> Result<RecordBatch> {
        let deferred = if self.deferred.fields().is_empty() {
            None
        } else {
            let files = batch.column(self.order.len()).as_primitive::<UInt64Type>();
            let rows = batch
                .column(self.order.len() + 1)
                .as_primitive::<UInt32Type>();
            let addresses = files
                .values()
                .iter()
                .zip(rows.values())
                .map(|(&file, &row)| {
                    let name = usize::try_from(file)
                        .ok()
                        .and_then(|id| names.get(id))
                        .ok_or_else(|| invalid("Native text winner has an unknown file"))?;
                    Ok((name.clone(), u64::from(row), ()))
                })
                .collect::<Result<Vec<_>>>()?;
            let hits = OrderedHits::new(addresses)?;
            let mut read = hits
                .read(
                    &inputs.data,
                    &inputs.live,
                    Arc::clone(&self.deferred),
                    inputs.hydrate_concurrency,
                    batch.num_rows(),
                )
                .await?;
            let Some((payload, _)) = read.pop() else {
                return Err(invalid("Native text winner lost its columns"));
            };
            if !read.is_empty() || payload.num_rows() != batch.num_rows() {
                return Err(invalid("Native text winner count changed during hydration"));
            }
            self.hydrated_rows.add(payload.num_rows());
            Some(payload)
        };
        let columns = schema
            .fields()
            .iter()
            .map(|field| {
                let array = if let Some(payload) = &deferred
                    && let Ok(column) = self.deferred.index_of(field.name())
                {
                    payload.column(column)
                } else {
                    batch.column(self.read.index_of(field.name())?)
                };
                Ok(Arc::clone(array))
            })
            .collect::<Result<Vec<ArrayRef>>>()?;
        Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
    }
}

/// One stream of sort keys and row addresses over the same pinned view used for hydration.
struct CandidatePartition {
    inputs: Arc<MatchInputs>,
    names: Arc<[String]>,
    keep: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    top_k: Arc<MatchTopK>,
}

impl std::fmt::Debug for CandidatePartition {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CandidatePartition")
            .field("files", &self.names.len())
            .finish_non_exhaustive()
    }
}

impl PartitionStream for CandidatePartition {
    fn schema(&self) -> &SchemaRef {
        &self.top_k.candidates
    }

    fn execute(&self, context: Arc<TaskContext>) -> SendableRecordBatchStream {
        let batch_size = context.session_config().batch_size();
        let inputs = Arc::clone(&self.inputs);
        let names = Arc::clone(&self.names);
        let keep = Arc::clone(&self.keep);
        let top_k = Arc::clone(&self.top_k);
        let mut builder = RecordBatchReceiverStream::builder(Arc::clone(&top_k.candidates), 2);
        let tx = builder.tx();
        builder.spawn(async move {
            let Some(plan) = &inputs.plan else {
                return Ok(());
            };
            let ids: std::collections::HashMap<_, _> = names
                .iter()
                .enumerate()
                .map(|(i, name)| (name.as_str(), i as u64))
                .collect();
            {
                let candidates = plan
                    .stream(
                        inputs.data.store.as_ref(),
                        &inputs.runs,
                        names.to_vec(),
                        keep,
                        inputs.read_concurrency,
                    )
                    .map_err(external)
                    .map_ok(|file| {
                        let id = ids.get(file.file.as_str()).copied();
                        let top_k = Arc::clone(&top_k);
                        let inputs = Arc::clone(&inputs);
                        // Backpressure each file independently, retaining at most
                        // one queued batch per reader regardless of the hit count.
                        let mut stream =
                            RecordBatchReceiverStream::builder(Arc::clone(&top_k.candidates), 1);
                        let send = stream.tx();
                        stream.spawn(async move {
                            let id =
                                id.ok_or_else(|| invalid("Native text match has an unknown file"))?;
                            top_k.select(&inputs, id, file, batch_size, send).await
                        });
                        stream.build()
                    })
                    .try_flatten_unordered(inputs.hydrate_concurrency);
                futures::pin_mut!(candidates);
                while let Some(batch) = candidates.try_next().await? {
                    top_k.candidate_rows.add(batch.num_rows());
                    if tx.send(Ok(batch)).await.is_err() {
                        break;
                    }
                    tokio::task::consume_budget().await;
                }
            }

            Ok(())
        });
        builder.build()
    }
}
