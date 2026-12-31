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

use std::sync::Arc;

use arrow::{array::RecordBatch, datatypes::SchemaRef};
use async_stream::stream;
use async_trait::async_trait;
use datafusion::{
    common::tree_node::{TreeNode, TreeNodeRecursion},
    error::{DataFusionError, Result as DataFusionResult},
    execution::SendableRecordBatchStream,
    physical_plan::stream::RecordBatchStreamAdapter,
    sql::unparser::dialect::Dialect,
};
use datafusion_federation::sql::{SQLExecutor, SQLFederationProvider, SQLTableSource};
use datafusion_federation::{FederatedTableProviderAdaptor, FederatedTableSource};
use datafusion_table_providers::sql::sql_provider_datafusion::federation::holds_refused_array;
use futures::Stream;
use util::sql_string_literal::refuse_variable_reference;

use crate::function_support::{FunctionSupport, contains_unsupported_functions};
use crate::spark_connect::map_error_to_datafusion_err;
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan};

use super::{
    SparkConnect, SparkConnectTableProvider, dialect::spark_sql_dialect,
    pushdown::columns_combine_the_same,
};

impl SparkConnectTableProvider {
    fn create_federated_table_source(self: Arc<Self>) -> Arc<dyn FederatedTableSource> {
        let table_name = self.table_reference.clone();
        tracing::trace!(
            %self.table_reference,
            "create_federated_table_source"
        );
        let schema = Arc::clone(&self.schema);
        let fed_provider = Arc::new(SQLFederationProvider::new(self));
        Arc::new(SQLTableSource::new_with_schema(
            fed_provider,
            table_name,
            schema,
        ))
    }

    pub fn create_federated_table_provider(self: Arc<Self>) -> FederatedTableProviderAdaptor {
        let table_source = Self::create_federated_table_source(Arc::clone(&self));
        FederatedTableProviderAdaptor::new_with_provider(table_source, self)
    }
}

#[async_trait]
impl SQLExecutor for SparkConnectTableProvider {
    fn name(&self) -> &'static str {
        "SparkConnect"
    }

    fn compute_context(&self) -> Option<String> {
        Some(self.join_push_down_context.clone())
    }

    fn dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(spark_sql_dialect())
    }

    /// Refuses to federate a plan naming a function Spark cannot evaluate, so
    /// `DataFusion` runs it locally instead of unparsing it into the statement
    /// sent to Spark -- which answers `[UNRESOLVED_ROUTINE]` for every
    /// Spice-only UDF (#13664).
    ///
    /// Fails safe, as `SqlTable` does: a support check that itself errors is
    /// read as "unsupported", so a plan is never sent on the strength of a
    /// check that did not complete.
    fn can_execute_plan(&self, plan: &LogicalPlan) -> bool {
        spark_runs(plan, self.spark_connect.function_support())
    }

    fn execute(
        &self,
        query: &str,
        schema: SchemaRef,
        _filters: &[Arc<dyn datafusion::physical_plan::PhysicalExpr>],
    ) -> DataFusionResult<SendableRecordBatchStream> {
        refuse_variable_reference(query)?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            spark_query_to_stream(self.spark_connect.clone(), query.to_string()),
        )))
    }

    async fn table_names(&self) -> DataFusionResult<Vec<String>> {
        Err(DataFusionError::NotImplemented(
            "table inference not implemented".to_string(),
        ))
    }

    async fn get_table_schema(&self, table_name: &str) -> DataFusionResult<SchemaRef> {
        let table_name = table_name.to_string();
        self.spark_connect
            .with_session_retry(move |session| {
                let table_name = table_name.clone();
                async move {
                    Ok(session
                        .table(&table_name)?
                        .limit(0)
                        .collect()
                        .await?
                        .schema())
                }
            })
            .await
            .map_err(map_error_to_datafusion_err)
    }
}

/// Builds a record-batch stream for a federated SQL query, rerunning the query
/// against a freshly rebuilt session if the current one has gone stale/broken.
fn spark_query_to_stream(
    spark_connect: SparkConnect,
    query: String,
) -> impl Stream<Item = DataFusionResult<RecordBatch>> {
    stream! {
        let data = spark_connect
            .with_session_retry(|session| {
                let query = query.clone();
                async move { session.sql(&query).await?.collect().await }
            })
            .await
            .map_err(map_error_to_datafusion_err)?;
        yield (Ok(data))
    }
}

fn spark_runs(plan: &LogicalPlan, function_support: &FunctionSupport) -> bool {
    !contains_unsupported_functions(plan, function_support).unwrap_or(true)
        && !holds_refused_array(plan, &spark_sql_dialect())
        && inputs_combine_the_same(plan, function_support).unwrap_or(false)
}

/// The two sides of an equijoin are separate expressions of the plan, so the check of
/// each expression does not see that they are compared. The columns of a `UNION` are no
/// expressions, and get one type for all its inputs. Two more nodes are refused here, as
/// each holds only expressions that Spark takes elsewhere.
fn inputs_combine_the_same(
    plan: &LogicalPlan,
    function_support: &FunctionSupport,
) -> DataFusionResult<bool> {
    let mut same = true;
    plan.apply_with_subqueries(|node| {
        match node {
            LogicalPlan::Join(join) => {
                let scope = join.left.schema().join(join.right.schema())?;
                same = join.on.iter().all(|(left, right)| {
                    let compared = left.clone().eq(right.clone());
                    function_support.supports_expression(&compared, Some(&scope))
                });
            }
            LogicalPlan::Union(union) => {
                same = union.inputs.iter().enumerate().all(|(i, left)| {
                    union.inputs[i + 1..].iter().all(|right| {
                        let (left, right) = (left.schema().fields(), right.schema().fields());
                        left.iter().zip(right).all(|(left, right)| {
                            columns_combine_the_same(
                                left.data_type(),
                                right.data_type(),
                                function_support,
                            )
                        })
                    })
                });
            }
            // Spark has no `DISTINCT ON`.
            LogicalPlan::Distinct(Distinct::On(_)) => same = false,
            // Spark refuses `grouping` under a plain `GROUP BY`, where it is 0.
            LogicalPlan::Aggregate(aggregate) => {
                same = aggregate
                    .group_expr
                    .iter()
                    .any(|expr| matches!(expr, Expr::GroupingSet(_)))
                    || !aggregate.aggr_expr.iter().any(|expr| {
                        expr.exists(|expr| {
                            Ok(matches!(expr, Expr::AggregateFunction(call) if call.func.name() == "grouping"))
                        })
                        .unwrap_or(true)
                    });
            }
            _ => {}
        }
        Ok(if same {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    })?;
    Ok(same)
}

#[cfg(test)]
mod tests {
    use datafusion::error::Result as DataFusionResult;
    use datafusion::logical_expr::LogicalPlan;
    use datafusion::sql::unparser::Unparser;
    use util::sql_string_literal::refuse_variable_reference;
    use util::sql_string_literal::test_support::{
        UNICODE_QUOTE_LITERALS, assert_no_variable_reference_sent, assert_string_literals,
        read_spark, variable_reference_plans,
    };

    use super::{FunctionSupport, spark_runs, spark_sql_dialect};

    #[test]
    fn string_literals_read_back_as_their_value() {
        let dialect = spark_sql_dialect();
        let unparser = Unparser::new(&dialect);
        assert_string_literals(
            |expr| unparser.expr_to_sql(expr).expect("unparse").to_string(),
            "`c`",
            UNICODE_QUOTE_LITERALS,
            read_spark,
        );
    }

    /// Spark's `TIMESTAMP` holds an instant, and its grammar has no `TIMESTAMP WITH TIME ZONE`.
    #[test]
    fn a_timestamp_literal_with_a_zone_is_cast_to_timestamp() {
        use util::sql_string_literal::test_support::assert_zoned_timestamps_are_cast_to_timestamp;

        assert_zoned_timestamps_are_cast_to_timestamp(&spark_sql_dialect());
    }

    /// Federation unparses a plan with this dialect and `execute` checks the
    /// statement before it sends it.
    #[test]
    fn statements_holding_a_variable_reference_are_refused() {
        let dialect = spark_sql_dialect();
        let send = |plan: &LogicalPlan| -> DataFusionResult<String> {
            let sql = Unparser::new(&dialect).plan_to_sql(plan)?.to_string();
            refuse_variable_reference(&sql)?;
            Ok(sql)
        };
        let (refused, literal) = variable_reference_plans();
        for plan in &refused {
            assert_no_variable_reference_sent(send(plan));
        }
        send(&literal).expect("a string literal that holds ${ is sent");
    }

    /// Spark compares an integer with a text as integers, and Spice as texts.
    #[test]
    fn a_join_of_keys_of_two_types_is_not_sent() {
        use arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::JoinType;
        use datafusion::logical_expr::{LogicalPlanBuilder, table_scan};

        let schema = Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("n", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ]);
        let join = |key: &str| {
            let scan = |name| table_scan(Some(name), &schema, None);
            let right = scan("r").and_then(LogicalPlanBuilder::build)?;
            scan("l")?
                .join(right, JoinType::Inner, (vec!["l.k"], vec![key]), None)?
                .build()
        };
        let support = super::super::pushdown::function_support("UTC");
        assert!(!spark_runs(&join("r.s").expect("a join"), &support));
        assert!(spark_runs(&join("r.n").expect("a join"), &support));
    }

    /// Spark reads a text beside an integer as an integer, so `UNION` drops `'05'` for `5`.
    #[test]
    fn a_union_of_columns_of_two_types_is_not_sent() {
        use arrow::datatypes::{DataType, Field, Schema};
        use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder, Union, col, table_scan};
        use std::sync::Arc;

        let schema = Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("n", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ]);
        let union = |columns: [&str; 3]| {
            let inputs = columns.map(|column| {
                table_scan(Some("t"), &schema, None)
                    .and_then(|scan| scan.project([col(column).alias("x")]))
                    .and_then(LogicalPlanBuilder::build)
                    .map(Arc::new)
                    .expect("an input")
            });
            LogicalPlan::Union(Union::try_new_with_loose_types(inputs.to_vec()).expect("a union"))
        };
        let support = super::super::pushdown::function_support("UTC");
        assert!(spark_runs(&union(["k", "n", "k"]), &support));
        for columns in [["s", "k", "k"], ["k", "k", "s"]] {
            assert!(!spark_runs(&union(columns), &support), "{columns:?}");
        }
    }

    #[tokio::test]
    async fn grouping_of_a_plain_group_and_distinct_on_are_not_sent() {
        let context = datafusion::prelude::SessionContext::new();
        context
            .sql("CREATE TABLE e (id INT, v INT)")
            .await
            .expect("a table");
        let support = super::super::pushdown::function_support("UTC");
        for (sql, sent) in [
            ("SELECT v, grouping(v), count(*) FROM e GROUP BY v", false),
            (
                "SELECT v, grouping(v), count(*) FROM e GROUP BY ROLLUP (v)",
                true,
            ),
            ("SELECT v, count(*) FROM e GROUP BY v", true),
            (
                "SELECT DISTINCT ON (v) v, id FROM e ORDER BY v, id DESC",
                false,
            ),
            ("SELECT DISTINCT v FROM e", true),
        ] {
            let plan = context.state().create_logical_plan(sql).await.expect(sql);
            assert_eq!(spark_runs(&plan, &support), sent, "{sql}");
        }
    }

    /// Spark has `= ANY` only over a subquery, so Spice evaluates one over an array.
    #[test]
    fn array_comparison_is_not_sent() {
        use crate::sql_expr::test_plans;

        let support = FunctionSupport::new(None, None, None);
        assert!(!spark_runs(
            &test_plans::filtered(test_plans::eq_any()),
            &support
        ));
        assert!(spark_runs(
            &test_plans::filtered(test_plans::plain()),
            &support
        ));
    }
}
