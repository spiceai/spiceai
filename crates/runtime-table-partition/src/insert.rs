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

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::array::{Array, UInt64Array};
use datafusion::arrow::compute;
use datafusion::catalog::TableProvider;
use datafusion::common::DFSchema;
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::ColumnarValue;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, Partitioning, PhysicalExpr, PlanProperties, execute_stream,
};
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use std::{collections::HashMap, sync::Arc};
use tokio::sync::RwLock;

use datafusion::{
    arrow::record_batch::RecordBatch,
    error::DataFusionError,
    execution::context::TaskContext,
    physical_plan::{ExecutionPlan, SendableRecordBatchStream},
    prelude::Expr,
};
use futures::stream::StreamExt;
use parking_lot::Mutex;
use std::fmt;
use tokio::sync::mpsc::{Receiver, Sender, channel};

use crate::Partition;
use crate::creator::PartitionCreator;
use crate::creator::filename::encode_composite_key;
use crate::expression::PartitionedBy;
use crate::provider::CompositePartitionKey;

/// Returns the schema that `DataFusion` expects from INSERT execution plans:
/// a single non-null `count: UInt64` field.
fn count_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "count",
        DataType::UInt64,
        false,
    )]))
}

#[derive(Debug)]
pub struct PartitionerExec {
    input: Arc<dyn ExecutionPlan>,
    creator: Arc<dyn PartitionCreator>,
    partitions: Arc<RwLock<HashMap<CompositePartitionKey, Partition>>>,
    /// The partition expressions. For hierarchical partitions (e.g., year/month),
    /// this contains multiple expressions in order.
    partition_by: Vec<PartitionedBy>,
    insert_op: InsertOp,
    /// The table's data schema, used internally for evaluating partition expressions.
    data_schema: SchemaRef,
    properties: Arc<PlanProperties>,
    output_schema: SchemaRef,
}

impl PartitionerExec {
    pub(crate) fn new(
        input: Arc<dyn ExecutionPlan>,
        partition_by: Vec<PartitionedBy>,
        creator: Arc<dyn PartitionCreator>,
        partitions: Arc<RwLock<HashMap<CompositePartitionKey, Partition>>>,
        insert_op: InsertOp,
        data_schema: SchemaRef,
    ) -> Self {
        let output_schema = count_schema();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            input,
            creator,
            partitions,
            partition_by,
            insert_op,
            data_schema,
            properties,
            output_schema,
        }
    }
}

impl DisplayAs for PartitionerExec {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        let partition_strs: Vec<_> = self
            .partition_by
            .iter()
            .map(|p| format!("{} AS {}", p.expression, p.name))
            .collect();
        write!(
            f,
            "{} (partition_by = [{}], insert_op = {})",
            self.name(),
            partition_strs.join(", "),
            self.insert_op
        )
    }
}

impl ExecutionPlan for PartitionerExec {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output_schema)
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        if children.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "{} requires exactly one child",
                self.name()
            )));
        }
        Ok(Arc::new(Self::new(
            Arc::clone(&children[0]),
            self.partition_by.clone(),
            Arc::clone(&self.creator),
            Arc::clone(&self.partitions),
            self.insert_op,
            Arc::clone(&self.data_schema),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        if partition != 0 {
            return Err(DataFusionError::Execution(
                "PartitionInsertExec only supports single partition".to_string(),
            ));
        }

        let output_schema = count_schema();

        let row_count_stream = {
            let schema = Arc::clone(&self.data_schema);
            let output_schema = Arc::clone(&output_schema);
            let input = Arc::clone(&self.input);
            // Create physical expressions for all partition columns
            let physical_exprs: Vec<Arc<dyn PhysicalExpr>> = self
                .partition_by
                .iter()
                .map(|p| create_physical_expr(&p.expression, Arc::clone(&schema)))
                .collect::<Result<Vec<_>, _>>()?;
            let creator = Arc::clone(&self.creator);
            let partition_providers = Arc::clone(&self.partitions);
            let insert_op = self.insert_op;

            futures::stream::once(async move {
                let session_config = context.session_config();
                let ctx = SessionContext::new_with_config(session_config.clone());
                let task_ctx = Arc::clone(&context);
                let mut incoming_stream = execute_stream(input, task_ctx)?;

                let mut row_count = 0;
                let mut partition_senders = HashMap::<String, Sender<PartitionInput>>::new();
                // Dropping the set, when this write fails or is cancelled, aborts every
                // partition's write; an input that closes without `End` fails it too.
                let mut handles = tokio::task::JoinSet::new();

                while let Some(batch) = incoming_stream.next().await {
                    let batch = batch?;
                    if batch.num_rows() == 0 {
                        continue;
                    }

                    // Partition the batch using all partition_by expressions
                    // into multiple batches based on composite keys
                    let batches = partition_batch_composite(&batch, &physical_exprs)?;

                    for (partition_key, (partition_values, batch)) in batches {
                        let tx = if let Some(tx) = partition_senders.get(&partition_key) {
                            tx.clone()
                        } else {
                            // spawn the insertion task for this partition
                            let (tx, rx) = channel(10);
                            partition_senders.insert(partition_key.clone(), tx.clone());

                            let providers = partition_providers.read().await;

                            // Get or init table provider
                            let new_provider =
                                if let Some(partition) = providers.get(&partition_key) {
                                    Arc::clone(&partition.table_provider)
                                } else {
                                    drop(providers);

                                    let partition = creator
                                        .create_partition(partition_values)
                                        .await
                                        .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                                    let new_provider = Arc::clone(&partition.table_provider);
                                    partition_providers
                                        .write()
                                        .await
                                        .insert(partition_key.clone(), partition);
                                    new_provider
                                };

                            let state = ctx.state();
                            let context = Arc::clone(&context);
                            let exec = PartitionInputExec::new(rx, Arc::clone(&schema));
                            handles.spawn(async move {
                                let plan = new_provider
                                    .insert_into(&state, Arc::new(exec), insert_op)
                                    .await?;

                                let mut stream = execute_stream(plan, context)?;
                                while let Some(batch) = stream.next().await {
                                    batch?;
                                }

                                Result::<(), DataFusionError>::Ok(())
                            });

                            tx
                        };

                        row_count += batch.num_rows();

                        tx.send(PartitionInput::Batch(batch)).await.map_err(|_| {
                            DataFusionError::Execution(
                                "failed to send a RecordBatch to a partition".into(),
                            )
                        })?;
                    }
                }

                // An overwrite replaces the whole table, so a partition the input
                // never reached is overwritten with nothing — otherwise its
                // previous rows stay visible. With an empty input, that is every
                // partition.
                if insert_op == InsertOp::Overwrite {
                    let unreached: Vec<Arc<dyn TableProvider>> = partition_providers
                        .read()
                        .await
                        .iter()
                        .filter(|(key, _)| !partition_senders.contains_key(key.as_str()))
                        .map(|(_, partition)| Arc::clone(&partition.table_provider))
                        .collect();
                    for provider in unreached {
                        // An input that ends at once.
                        let (tx, rx) = channel(1);
                        tx.send(PartitionInput::End).await.map_err(|_| {
                            DataFusionError::Execution(
                                "failed to end a partition's input".into(),
                            )
                        })?;
                        let state = ctx.state();
                        let context = Arc::clone(&context);
                        let exec = PartitionInputExec::new(rx, Arc::clone(&schema));
                        handles.spawn(async move {
                            let plan = provider
                                .insert_into(&state, Arc::new(exec), InsertOp::Overwrite)
                                .await?;
                            let mut stream = execute_stream(plan, context)?;
                            while let Some(batch) = stream.next().await {
                                batch?;
                            }
                            Result::<(), DataFusionError>::Ok(())
                        });
                    }
                }

                // The input ended: tell each partition, so its write can commit.
                for tx in partition_senders.into_values() {
                    tx.send(PartitionInput::End).await.map_err(|_| {
                        DataFusionError::Execution("failed to end a partition's input".into())
                    })?;
                }

                while let Some(joined) = handles.join_next().await {
                    match joined {
                        Ok(result) => result.map_err(|e| {
                            DataFusionError::Execution(format!(
                                "Failed to insert into partition: {e}"
                            ))
                        })?,
                        Err(e) => {
                            return Err(DataFusionError::Execution(format!(
                                "Failed to complete partition task: {e}"
                            )));
                        }
                    }
                }

                // Return the number of rows inserted
                let row_count = u64::try_from(row_count).map_err(|e| {
                    DataFusionError::Execution(format!(
                        "Number of rows inserted exceeded u64::MAX: {e}"
                    ))
                })?;
                let array = UInt64Array::from(vec![row_count]);
                Ok(RecordBatch::try_new(output_schema, vec![Arc::new(array)])?)
            })
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output_schema,
            row_count_stream,
        )))
    }

    fn name(&self) -> &'static str {
        "PartitionerExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
}

fn create_physical_expr(
    expr: &Expr,
    schema: SchemaRef,
) -> Result<Arc<dyn PhysicalExpr>, DataFusionError> {
    let input_dfschema = DFSchema::try_from(schema)?;
    let execution_props = ExecutionProps::new();
    datafusion::physical_expr::create_physical_expr(
        expr,
        &input_dfschema,
        &execution_props,
        &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default(),
    )
}

fn filter_batch_by_indices(
    batch: &RecordBatch,
    indices: &[usize],
) -> Result<RecordBatch, DataFusionError> {
    let indices_array = UInt64Array::from_iter_values(indices.iter().map(|&i| i as u64));
    let indices_array = Arc::new(indices_array) as Arc<dyn Array>;
    let columns = batch
        .columns()
        .iter()
        .map(|col| compute::take(col, &indices_array, None))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// What a partition's write receives from the partitioned write.
enum PartitionInput {
    Batch(RecordBatch),
    /// The input ended. A channel that closes without it fails the partition's
    /// write, so a partitioned write that fails or is cancelled publishes nothing.
    End,
}

struct PartitionInputExec {
    rx: Mutex<Option<Receiver<PartitionInput>>>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl PartitionInputExec {
    fn new(rx: Receiver<PartitionInput>, schema: SchemaRef) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));

        Self {
            rx: Mutex::new(Some(rx)),
            schema,
            properties,
        }
    }
}

impl fmt::Debug for PartitionInputExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionInsertExec")
            .field("properties", &self.properties)
            .finish_non_exhaustive()
    }
}

impl ExecutionPlan for PartitionInputExec {
    fn name(&self) -> &'static str {
        "PartitionInsertExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        Err(DataFusionError::Plan(format!(
            "{} expects no children",
            self.name()
        )))
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let rx = {
            let mut rx = self.rx.lock();
            match rx.take() {
                Some(rx) => rx,
                None => {
                    return Err(DataFusionError::Plan(format!(
                        "{} can only be executed once",
                        self.name()
                    )));
                }
            }
        };

        let batches = futures::stream::unfold(Some(rx), |rx| async move {
            let mut rx = rx?;
            match rx.recv().await {
                Some(PartitionInput::Batch(batch)) => Some((Ok(batch), Some(rx))),
                Some(PartitionInput::End) => None,
                None => Some((
                    Err(DataFusionError::Execution(
                        "The partitioned write stopped before its input ended, so this partition was not written".to_string(),
                    )),
                    None,
                )),
            }
        });
        let stream = RecordBatchStreamAdapter::new(Arc::clone(&self.schema), batches);
        Ok(Box::pin(stream))
    }
}

impl DisplayAs for PartitionInputExec {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }
}

/// Evaluate the `physical_expr` for each row in `batch`. A partition batch is
/// created for each unique value produced by evaluating the expression
/// containing the rows that produced that unique partition value.
///
/// This is a single-expression version for backward compatibility.
/// For multiple partition expressions, use [`partition_batch_composite`].
///
/// # Errors
/// Returns an error when the expressions cannot be evaluated, the batch cannot
/// be partitioned, Arrays cannot be created or the batch cannot be filtered.
pub fn partition_batch(
    batch: &RecordBatch,
    physical_expr: &dyn PhysicalExpr,
) -> Result<HashMap<String, (Vec<ScalarValue>, RecordBatch)>, DataFusionError> {
    // Evaluate the partition expression to get an array
    let column = physical_expr.evaluate(batch)?;
    let array = match column {
        ColumnarValue::Array(array) => array,
        ColumnarValue::Scalar(_) => {
            return Err(DataFusionError::Execution(
                "Invalid partition expression: expected array, got scalar".to_string(),
            ));
        }
    };

    // Use arrow's partition function
    let partitions = compute::partition(&[Arc::clone(&array)])?;
    let mut batches = HashMap::with_capacity(partitions.len());

    // Group indices by partition key
    let mut key_to_indices: HashMap<String, Vec<usize>> = HashMap::new();
    for partition in partitions.ranges() {
        let partition_value = ScalarValue::try_from_array(&array, partition.start)?;
        let partition_key = encode_composite_key(&[partition_value]).map_err(|e| {
            DataFusionError::Execution(format!("Failed to encode partition key: {e}"))
        })?;

        let value_indices = key_to_indices.entry(partition_key).or_default();
        partition.into_iter().for_each(|i| value_indices.push(i));
    }

    // Create batches for each partition
    for (partition_key, indices) in key_to_indices {
        if indices.is_empty() {
            continue;
        }

        let partition_value = ScalarValue::try_from_array(&array, indices[0])?;
        let new_batch = filter_batch_by_indices(batch, &indices)?;
        batches.insert(partition_key, (vec![partition_value], new_batch));
    }

    Ok(batches)
}

/// Evaluate multiple `physical_exprs` for each row in `batch`. A partition batch is
/// created for each unique combination of values produced by evaluating the expressions,
/// containing the rows that produced that unique combination.
///
/// For hierarchical partitions (e.g., year/month/day), this groups rows by their
/// composite partition key.
///
/// # Errors
/// Returns an error when the expressions cannot be evaluated, the batch cannot
/// be partitioned, Arrays cannot be created or the batch cannot be filtered.
pub fn partition_batch_composite(
    batch: &RecordBatch,
    physical_exprs: &[Arc<dyn PhysicalExpr>],
) -> Result<HashMap<String, (Vec<ScalarValue>, RecordBatch)>, DataFusionError> {
    if physical_exprs.is_empty() {
        return Err(DataFusionError::Execution(
            "At least one partition expression is required".to_string(),
        ));
    }

    // Evaluate all partition expressions to get arrays
    let arrays: Vec<Arc<dyn Array>> = physical_exprs
        .iter()
        .map(|expr| match expr.evaluate(batch) {
            Ok(ColumnarValue::Array(array)) => Ok(array),
            Ok(ColumnarValue::Scalar(_)) => Err(DataFusionError::Execution(
                "Invalid partition expression: expected array, got scalar".to_string(),
            )),
            Err(e) => {
                tracing::warn!("Failed to evaluate partition expression {}: {e}", expr);
                Err(e)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;

    // Use arrow's partition function with all arrays to group by composite key
    let partitions = compute::partition(&arrays)?;
    let mut batches = HashMap::with_capacity(partitions.len());

    // Group indices by composite partition key
    let mut key_to_indices: HashMap<String, Vec<usize>> = HashMap::new();
    for partition in partitions.ranges() {
        // Extract partition values for this partition (one value per expression)
        let partition_values: Vec<ScalarValue> = arrays
            .iter()
            .map(|array| ScalarValue::try_from_array(array, partition.start))
            .collect::<Result<Vec<_>, _>>()?;

        let partition_key = encode_composite_key(&partition_values).map_err(|e| {
            DataFusionError::Execution(format!("Failed to encode partition key: {e}"))
        })?;

        let value_indices = key_to_indices.entry(partition_key).or_default();
        partition.into_iter().for_each(|i| value_indices.push(i));
    }

    // Create batches for each partition
    for (partition_key, indices) in key_to_indices {
        if indices.is_empty() {
            continue;
        }

        // Extract partition values from the first index of this partition
        let partition_values: Vec<ScalarValue> = arrays
            .iter()
            .map(|array| ScalarValue::try_from_array(array, indices[0]))
            .collect::<Result<Vec<_>, _>>()?;

        let new_batch = filter_batch_by_indices(batch, &indices)?;
        batches.insert(partition_key, (partition_values, new_batch));
    }

    Ok(batches)
}

/// Strategy for handling custom insertion logic in partition tables
#[async_trait::async_trait]
pub trait InsertStrategy: Send + Sync + std::fmt::Debug {
    /// Handle the insertion with custom logic
    ///
    /// # Arguments
    /// * `input` - The input execution plan
    /// * `insert_op` - The insert operation (append/overwrite)
    /// * `context` - Access to partition context (creator, partitions, schema, etc.)
    ///
    /// # Returns
    /// An execution plan that handles the custom insertion
    async fn execute_insert(
        &self,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
        context: &PartitionContext,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError>;
}

/// Context information for custom insertion handlers
#[derive(Debug)]
pub struct PartitionContext {
    pub creator: Arc<dyn PartitionCreator>,
    /// The partition expressions. For hierarchical partitions (e.g., year/month),
    /// this contains multiple expressions in order.
    pub partition_by: Vec<PartitionedBy>,
    pub partitions: Arc<RwLock<HashMap<CompositePartitionKey, Partition>>>,
    pub schema: SchemaRef,
}

/// Default insertion strategy that uses the existing [`PartitionerExec`]
#[derive(Debug)]
pub struct DefaultInsertStrategy;

#[async_trait::async_trait]
impl InsertStrategy for DefaultInsertStrategy {
    async fn execute_insert(
        &self,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
        context: &PartitionContext,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        Ok(Arc::new(PartitionerExec::new(
            input,
            context.partition_by.clone(),
            Arc::clone(&context.creator),
            Arc::clone(&context.partitions),
            insert_op,
            Arc::clone(&context.schema),
        )))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::{
        arrow::array::record_batch,
        prelude::{col, lit},
    };

    use super::*;

    #[test]
    fn test_partition_batch_single() -> Result<(), DataFusionError> {
        let expr = col("region").eq(lit("us-east-1"));

        let batch = record_batch!(
            ("id", Int64, [1, 2, 3]),
            ("region", Utf8, ["us-east-1", "us-east-1", "us-east-1"])
        )?;

        let physical_expr = create_physical_expr(&expr, batch.schema())?;

        let partitions = partition_batch_composite(&batch, &[physical_expr])?;

        assert_eq!(partitions.len(), 1);

        for (partition_values, partitioned_batch) in partitions.into_values() {
            assert_eq!(partition_values.len(), 1);
            assert_eq!(partition_values[0], ScalarValue::Boolean(Some(true)));
            assert_eq!(batch, partitioned_batch);
        }

        Ok(())
    }

    #[test]
    fn test_partition_batch_multiple() -> Result<(), DataFusionError> {
        let expr = col("region").eq(lit("us-east-1"));

        let batch = record_batch!(
            ("id", Int64, [1, 2, 3, 4, 5, 6]),
            (
                "region",
                Utf8,
                [
                    "us-east-1",
                    "us-east-2",
                    "us-west-1",
                    "us-east-1",
                    "us-east-2",
                    "us-west-1"
                ]
            )
        )?;

        let physical_expr = create_physical_expr(&expr, batch.schema())?;

        let partitions = partition_batch_composite(&batch, &[physical_expr])?;

        assert_eq!(partitions.len(), 2);

        for (partition_values, partitioned_batch) in partitions.into_values() {
            assert_eq!(partition_values.len(), 1);
            if partition_values[0] == ScalarValue::Boolean(Some(true)) {
                assert_eq!(
                    record_batch!(
                        ("id", Int64, [1, 4]),
                        ("region", Utf8, ["us-east-1", "us-east-1"])
                    )?,
                    partitioned_batch
                );
            } else {
                assert_eq!(
                    record_batch!(
                        ("id", Int64, [2, 3, 5, 6]),
                        (
                            "region",
                            Utf8,
                            ["us-east-2", "us-west-1", "us-east-2", "us-west-1"]
                        )
                    )?,
                    partitioned_batch
                );
            }
        }

        Ok(())
    }

    #[test]
    fn test_partition_batch_composite() -> Result<(), DataFusionError> {
        // Test partitioning by multiple columns (year, month)
        let batch = record_batch!(
            ("id", Int64, [1, 2, 3, 4, 5, 6]),
            ("year", Int32, [2024, 2024, 2024, 2025, 2025, 2025]),
            ("month", Int32, [1, 1, 2, 1, 1, 2])
        )?;

        let year_expr = create_physical_expr(&col("year"), batch.schema())?;
        let month_expr = create_physical_expr(&col("month"), batch.schema())?;

        let partitions = partition_batch_composite(&batch, &[year_expr, month_expr])?;

        // Should have 4 partitions: (2024, 1), (2024, 2), (2025, 1), (2025, 2)
        assert_eq!(partitions.len(), 4);

        // Check that each partition has correct values
        for (key, (partition_values, partitioned_batch)) in &partitions {
            assert_eq!(partition_values.len(), 2, "Should have 2 partition values");

            let year = match &partition_values[0] {
                ScalarValue::Int32(Some(y)) => *y,
                _ => panic!("Expected Int32 for year"),
            };
            let month = match &partition_values[1] {
                ScalarValue::Int32(Some(m)) => *m,
                _ => panic!("Expected Int32 for month"),
            };

            // The composite key is the versioned, length-prefixed encoding of the
            // partition values (see `encode_composite_key`) — injective and
            // path-safe — not a slash-joined string. Assert it matches that
            // canonical encoding rather than pinning a brittle literal.
            assert_eq!(
                *key,
                crate::creator::filename::encode_composite_key(partition_values)
                    .expect("encode composite key")
            );

            // Verify row counts
            match (year, month) {
                (2024 | 2025, 1) => assert_eq!(partitioned_batch.num_rows(), 2),
                (2024 | 2025, 2) => assert_eq!(partitioned_batch.num_rows(), 1),
                _ => panic!("Unexpected partition: year={year}, month={month}"),
            }
        }

        Ok(())
    }
}
