/*
Copyright 2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! Real Flight round trips through the configured sidecar connector. The input
//! table and direct local evaluation are the round-trip oracle.

use std::{collections::HashMap, sync::Arc, time::Duration};

use app::AppBuilder;
use arrow::{
    array::{Int64Array, RecordBatch, StringArray},
    util::pretty::pretty_format_batches,
};
use data_components::flight::FlightFactory;
use datafusion::{
    common::TableReference, prelude::SessionContext, sql::unparser::dialect::DefaultDialect,
};
use flight_client::{Credentials, FlightClient};
use futures::TryStreamExt;
use runtime::{
    Runtime,
    config::{ClusterConfig, Config, Role},
    datafusion::query::QueryBuilder,
};
use runtime_auth::{FlightBasicAuth, api_key::ApiKeyAuth};
use secrecy::SecretString;
use spicepod::{
    component::{dataset::Dataset, runtime::ApiKey},
    param::Params,
};

use super::start_spice_test_app_with_metrics_port;
use crate::utils::test_request_context;

/// The upstream's only API key. The sidecar's datasets pass it explicitly, so
/// the connector never autoloads `spiceai_api_key` from the environment or a
/// `.env` file, where CI keeps a Spice Cloud key the upstream would reject.
const API_KEY: &str = "sidecar-roundtrip";

fn assert_same_rows(
    actual: &[RecordBatch],
    expected: &[RecordBatch],
    sql: &str,
) -> anyhow::Result<()> {
    assert_eq!(
        pretty_format_batches(actual)?.to_string(),
        pretty_format_batches(expected)?.to_string(),
        "{sql}"
    );
    Ok(())
}

async fn rows(runtime: &Arc<Runtime>, sql: &str) -> anyhow::Result<Vec<RecordBatch>> {
    Ok(QueryBuilder::new(sql, runtime.datafusion())
        .build()
        .run()
        .await?
        .into_record_batch_stream()
        .try_collect()
        .await?)
}

#[tokio::test]
async fn sidecar_substrait_connector_roundtrip() -> anyhow::Result<()> {
    test_request_context().scope(async {
        let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str(API_KEY)]))
            as Arc<dyn FlightBasicAuth + Send + Sync>;
        let (_channel, upstream, metrics_port) =
            start_spice_test_app_with_metrics_port(Some(auth), None, None, None).await?;
        let endpoint = format!("http://127.0.0.1:{}", metrics_port - 1);
        let input = RecordBatch::try_from_iter(vec![
            ("id", Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as arrow::array::ArrayRef),
            ("value", Arc::new(Int64Array::from(vec![Some(11), None, Some(-7), Some(0)]))),
            ("label", Arc::new(StringArray::from(vec![Some("雪"), Some(""), None, Some("x")]))),
        ])?;
        upstream.ctx.register_batch("remote_orders", input.clone())?;
        let shadow_add = datafusion::logical_expr::create_udf(
            "add", vec![arrow::datatypes::DataType::Int64; 2],
            arrow::datatypes::DataType::Int64,
            datafusion::logical_expr::Volatility::Immutable,
            Arc::new(|_| Ok(datafusion::logical_expr::ColumnarValue::Scalar(
                datafusion::common::ScalarValue::Int64(Some(-999)),
            ))),
        );
        upstream.ctx.register_udf(shadow_add);
        upstream.ctx.register_udf(datafusion::logical_expr::create_udf(
            "is_nan", vec![arrow::datatypes::DataType::Float64],
            arrow::datatypes::DataType::Boolean,
            datafusion::logical_expr::Volatility::Immutable,
            Arc::new(|_| Ok(datafusion::logical_expr::ColumnarValue::Scalar(
                datafusion::common::ScalarValue::Boolean(Some(true)),
            ))),
        ));
        let oracle = SessionContext::new();
        oracle.register_batch("orders", input.clone())?;
        oracle.register_batch("other_orders", input.clone())?;

        let mut app = AppBuilder::new("sidecar_roundtrip");
        for (prefix, name) in [("spice.ai", "orders"), ("spiceai", "other_orders")] {
            let mut dataset = Dataset::new(format!("{prefix}:remote_orders"), name.to_string());
            dataset.params = Some(Params::from_string_map(HashMap::from([
                ("spiceai_endpoint".to_string(), endpoint.clone()),
                ("spiceai_api_key".to_string(), API_KEY.to_string()),
            ])));
            app = app.with_dataset(dataset);
        }
        let sidecar = Arc::new(
            Runtime::builder()
                .with_app(app.build())
                .with_runtime_config(Config {
                    cluster: ClusterConfig::default().with_role(Role::Sidecar),
                    ..Config::default()
                })
                .build()
                .await,
        );
        assert_eq!(sidecar.role(), Role::Sidecar);
        tokio::time::timeout(Duration::from_secs(30), Arc::clone(&sidecar).load_components()).await?;
        assert_eq!(sidecar.datafusion().ctx.state().config().target_partitions(), 1);

        let local_function = datafusion::logical_expr::create_udf(
            "sidecar_roundtrip_identity",
            vec![arrow::datatypes::DataType::Int64],
            arrow::datatypes::DataType::Int64,
            datafusion::logical_expr::Volatility::Immutable,
            Arc::new(|arguments| Ok(arguments[0].clone())),
        );
        runtime_udfs_api::add_user_function("sidecar_roundtrip_identity");
        sidecar.datafusion().ctx.register_udf(local_function.clone());
        oracle.register_udf(local_function);

        let corpus = [
            "SELECT id, value, label FROM orders ORDER BY id",
            "SELECT id + CAST(1 AS BIGINT) AS n FROM orders ORDER BY id",
            "SELECT id, label FROM other_orders WHERE value IS NULL ORDER BY id",
            "SELECT id FROM orders WHERE value < 0 OR value = 0 ORDER BY id",
            "SELECT COUNT(*) AS n, COUNT(value) AS nn, SUM(value) AS total FROM orders",
            "SELECT label, SUM(value) AS total FROM orders GROUP BY label ORDER BY label NULLS FIRST",
            "SELECT l.id, l.label, r.value FROM orders l JOIN other_orders r ON l.id = r.id WHERE l.id > 1 ORDER BY l.id",
            "SELECT id FROM orders ORDER BY id DESC LIMIT 2 OFFSET 1",
            "SELECT id FROM orders WHERE id = 999",
            "SELECT id FROM orders WHERE value NOT IN (SELECT value FROM other_orders) ORDER BY id",
            "SELECT id FROM orders WHERE NOT (value IN (SELECT value FROM other_orders)) ORDER BY id",
            "SELECT id FROM orders WHERE value NOT IN (SELECT value FROM other_orders WHERE id < 0) ORDER BY id",
            "SELECT CASE WHEN value IS NULL THEN 99 ELSE value END AS v FROM orders ORDER BY id",
            "SELECT arrow_cast(label, 'Utf8View') AS label FROM orders ORDER BY id",
            "SELECT CAST(value AS DECIMAL(20, 3)) AS decimal_value FROM orders ORDER BY id",
            "SELECT make_array(id, value) AS numbers FROM orders ORDER BY id",
            "SELECT named_struct('key', id, 'value', label) AS nested FROM orders ORDER BY id",
            "SELECT map(make_array('key', 'value'), make_array(id, value)) AS attributes FROM orders ORDER BY id",
            "SELECT to_timestamp_seconds(id) AS ts FROM orders ORDER BY id",
            "SELECT id, isnan(CAST(id AS DOUBLE)) AS n FROM orders ORDER BY id",
            "SELECT id, log(CAST(2 AS DOUBLE), CAST(id AS DOUBLE)) AS n FROM orders WHERE id > 0 ORDER BY id",
            "SELECT sidecar_roundtrip_identity(value) AS value FROM orders ORDER BY id",
        ];
        for sql in corpus {
            let expected_frame = oracle.sql(sql).await?;
            let result = QueryBuilder::new(sql, sidecar.datafusion()).build().run().await?;
            assert_eq!(result.data.schema().as_ref(), expected_frame.schema().as_arrow(), "{sql}");
            let expected = expected_frame.collect().await?;
            let actual: Vec<RecordBatch> = result.into_record_batch_stream().try_collect().await?;
            assert_same_rows(&actual, &expected, sql)?;
            if let (Some(actual), Some(expected)) = (actual.first(), expected.first()) {
                assert_eq!(actual.schema(), expected.schema(), "{sql}");
            }
        }
        let unsupported = "SELECT id, value IN (SELECT value FROM other_orders) AS present FROM orders ORDER BY id";
        let oracle_error = oracle.sql(unsupported).await?.collect().await.expect_err("projection IN is unsupported");
        let remote_error = rows(&sidecar, unsupported).await.expect_err("projection IN is unsupported");
        assert!(oracle_error.to_string().contains("Physical plan does not support logical expression InSubquery"), "{oracle_error}");
        assert!(remote_error.to_string().contains("Physical plan does not support logical expression InSubquery"), "{remote_error}");

        let explained = rows(&sidecar,
            "EXPLAIN SELECT l.id FROM orders l JOIN other_orders r ON l.id = r.id").await?;
        let explain = pretty_format_batches(&explained)?.to_string();
        assert_eq!(explain.matches("SubstraitExec:").count(), 1, "{explain}");
        assert!(!explain.contains("FlightExec sql="), "{explain}");

        // An ordinary DataFusion session has no federation analyzer. Its scan
        // must still send a Substrait plan rather than taking the SQL path.
        let credentials = Credentials::new("", SecretString::from(API_KEY));
        let client = FlightClient::try_new(endpoint.into(), credentials, None, None).await?;
        #[expect(clippy::disallowed_methods, reason = "the test connects to a real Spice runtime")]
        let factory = FlightFactory::new("spice.ai", client, Arc::new(DefaultDialect {})).with_substrait(runtime_datafusion::analyzer_rule::coercion_rules().into());
        let provider = factory.table_provider(TableReference::bare("remote_orders")).await
            .map_err(anyhow::Error::from_boxed)?;
        let fallback = SessionContext::new();
        fallback.register_table("orders", provider)?;
        for sql in [
            "SELECT id FROM orders WHERE value IS NULL ORDER BY id",
            "SELECT COUNT(*) AS n FROM orders",
            "SELECT 1 AS constant FROM orders",
        ] {
            let actual = fallback.sql(sql).await?.collect().await?;
            let expected = oracle.sql(sql).await?.collect().await?;
            assert_same_rows(&actual, &expected, sql)?;
        }

        sidecar.shutdown().await;
        runtime_udfs_api::remove_user_function("sidecar_roundtrip_identity");
        Ok(())
    }).await
}

/// A float literal with more digits than a `Float64` holds compares with a
/// decimal by its SQL spelling. Substrait carries only the `Float64`, so the
/// sidecar evaluates that comparison itself: sent upstream, `4.0700000000000003`
/// would arrive as `4.07` and select the row holding 4.07.
#[tokio::test]
async fn a_lossy_float_literal_selects_the_row_its_spelling_names() -> anyhow::Result<()> {
    test_request_context()
        .scope(async {
            let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str(API_KEY)]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;
            let (_channel, upstream, metrics_port) =
                start_spice_test_app_with_metrics_port(Some(auth), None, None, None).await?;
            let endpoint = format!("http://127.0.0.1:{}", metrics_port - 1);
            // DECIMAL(38, 17): 4.07, 4.0700000000000003 and 4.06999999999999999.
            let prices = arrow::array::Decimal128Array::from(vec![
                407_000_000_000_000_000_i128,
                407_000_000_000_000_030,
                406_999_999_999_999_999,
            ])
            .with_precision_and_scale(38, 17)?;
            upstream.ctx.register_batch(
                "remote_prices",
                RecordBatch::try_from_iter(vec![
                    (
                        "id",
                        Arc::new(Int64Array::from(vec![1, 2, 3])) as arrow::array::ArrayRef,
                    ),
                    ("price", Arc::new(prices) as arrow::array::ArrayRef),
                ])?,
            )?;

            let mut dataset = Dataset::new("spice.ai:remote_prices", "prices".to_string());
            dataset.params = Some(Params::from_string_map(HashMap::from([
                ("spiceai_endpoint".to_string(), endpoint),
                ("spiceai_api_key".to_string(), API_KEY.to_string()),
            ])));
            let sidecar = Arc::new(
                Runtime::builder()
                    .with_app(
                        AppBuilder::new("sidecar_lossy_float")
                            .with_dataset(dataset)
                            .build(),
                    )
                    .with_runtime_config(Config {
                        cluster: ClusterConfig::default().with_role(Role::Sidecar),
                        ..Config::default()
                    })
                    .build()
                    .await,
            );
            tokio::time::timeout(
                Duration::from_secs(30),
                Arc::clone(&sidecar).load_components(),
            )
            .await?;

            // Expected ids follow from the stored decimals: only 4.07000000000000030
            // equals 4.0700000000000003, and only 4.07000000000000000 equals 4.07.
            // Every case is checked before failing, so each one shows its result.
            let mut failures = Vec::new();
            for (sql, expected, evaluated_upstream) in [
                (
                    "SELECT id FROM prices WHERE price = 4.0700000000000003 ORDER BY id",
                    vec![2_i64],
                    false,
                ),
                (
                    "SELECT id FROM prices WHERE price = 4.07 ORDER BY id",
                    vec![1],
                    true,
                ),
                (
                    "SELECT id FROM prices WHERE price IN (4.0700000000000003, 9.5) ORDER BY id",
                    vec![2],
                    false,
                ),
                (
                    "SELECT id FROM prices WHERE price IN (4.07, 9.5) ORDER BY id",
                    vec![1],
                    true,
                ),
                (
                    "SELECT id FROM prices WHERE price BETWEEN 4.0700000000000003 AND 4.08 ORDER BY id",
                    vec![2],
                    false,
                ),
            ] {
                let batches = rows(&sidecar, sql).await?;
                let ids: Vec<i64> = batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("id is Int64")
                            .values()
                            .to_vec()
                    })
                    .collect();
                if ids != expected {
                    failures.push(format!("{sql}: ids {ids:?}, expected {expected:?}"));
                }

                let explain =
                    pretty_format_batches(&rows(&sidecar, &format!("EXPLAIN {sql}")).await?)?
                        .to_string();
                if !explain.contains("SubstraitExec") {
                    failures.push(format!("{sql}: not federated\n{explain}"));
                }
                if explain.contains("FilterExec") == evaluated_upstream {
                    let expected_at = if evaluated_upstream {
                        "upstream"
                    } else {
                        "in the sidecar"
                    };
                    failures.push(format!(
                        "{sql}: predicate not evaluated {expected_at}\n{explain}"
                    ));
                }
            }
            assert!(failures.is_empty(), "{}", failures.join("\n\n"));

            sidecar.shutdown().await;
            Ok(())
        })
        .await
}

/// Where a sidecar query's window functions and aggregates are evaluated.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Evaluated {
    /// The whole query is one Substrait plan the upstream evaluates.
    Upstream,
    /// A window the Substrait encoding cannot carry stays in the sidecar.
    SidecarWindow,
    /// An aggregate the Substrait encoding cannot carry stays in the sidecar.
    SidecarAggregate,
}

/// A sidecar sends the upstream the plan its federation check accepted: coerced
/// to the types the upstream derives for the same query, and not optimized, so
/// no join the Substrait consumer cannot rebuild and no constant folded with
/// wrapping arithmetic reaches the upstream. A window whose clauses or frame
/// the encoding would drop stays in the sidecar. Regression test for #17362,
/// #17397, #17400, #17401, #17402 and #17403.
#[tokio::test]
async fn sidecar_sends_coerced_plans_and_keeps_unencodable_windows() -> anyhow::Result<()> {
    test_request_context()
        .scope(async {
            let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str(API_KEY)]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;
            let (_channel, upstream, metrics_port) =
                start_spice_test_app_with_metrics_port(Some(auth), None, None, None).await?;
            let endpoint = format!("http://127.0.0.1:{}", metrics_port - 1);
            let t = RecordBatch::try_from_iter(vec![
                ("id", Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])) as arrow::array::ArrayRef),
                (
                    "i",
                    Arc::new(Int64Array::from(vec![Some(5), Some(-3), None, Some(0), Some(7), Some(1)])),
                ),
                (
                    "k",
                    Arc::new(arrow::array::Int32Array::from(vec![
                        Some(1), Some(1), None, Some(10), None, Some(20),
                    ])),
                ),
                ("grp", Arc::new(StringArray::from(vec!["a", "a", "a", "b", "b", "b"]))),
            ])?;
            let u = RecordBatch::try_from_iter(vec![
                ("t_id", Arc::new(Int64Array::from(vec![1, 2, 2, 5])) as arrow::array::ArrayRef),
                ("label", Arc::new(StringArray::from(vec![Some("red"), Some("blue"), Some("red"), None]))),
            ])?;
            upstream.ctx.register_batch("remote_t", t.clone())?;
            upstream.ctx.register_batch("remote_u", u.clone())?;
            let oracle = SessionContext::new();
            oracle.register_batch("t", t)?;
            oracle.register_batch("u", u)?;

            let mut app = AppBuilder::new("sidecar_coerced_plans");
            for (remote, name) in [("remote_t", "t"), ("remote_u", "u")] {
                let mut dataset = Dataset::new(format!("spice.ai:{remote}"), name.to_string());
                dataset.params = Some(Params::from_string_map(HashMap::from([
                    ("spiceai_endpoint".to_string(), endpoint.clone()),
                    ("spiceai_api_key".to_string(), API_KEY.to_string()),
                ])));
                app = app.with_dataset(dataset);
            }
            let sidecar = Arc::new(
                Runtime::builder()
                    .with_app(app.build())
                    .with_runtime_config(Config {
                        cluster: ClusterConfig::default().with_role(Role::Sidecar),
                        ..Config::default()
                    })
                    .build()
                    .await,
            );
            tokio::time::timeout(Duration::from_secs(30), Arc::clone(&sidecar).load_components())
                .await?;

            // An aggregate registered on the sidecar alone.
            let user_sum = datafusion::logical_expr::create_udaf(
                "sidecar_user_sum",
                vec![arrow::datatypes::DataType::Int64],
                Arc::new(arrow::datatypes::DataType::Int64),
                datafusion::logical_expr::Volatility::Immutable,
                Arc::new(|_| Ok(Box::new(user_sum::Accumulator::default()))),
                Arc::new(vec![arrow::datatypes::DataType::Int64]),
            );
            runtime_udfs_api::add_user_function("sidecar_user_sum");
            sidecar.datafusion().ctx.register_udaf(user_sum.clone());
            oracle.register_udaf(user_sum);

            let mut failures = Vec::new();
            for (sql, evaluated) in [
                // #17400: optimized, these became joins the upstream could not decode.
                ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.label = 'red') ORDER BY id", Evaluated::Upstream),
                ("SELECT id FROM t WHERE id = ANY (SELECT t_id FROM u) ORDER BY id", Evaluated::Upstream),
                ("SELECT id FROM t WHERE id > ALL (SELECT t_id FROM u WHERE t_id < 3) ORDER BY id", Evaluated::Upstream),
                // #17402: the sidecar expected `Decimal(20, 0)`, the upstream sent `Decimal(21, 0)`,
                // which is what DataFusion computes once the plan is coerced.
                ("SELECT id, rank() OVER (ORDER BY id) + 1 AS x FROM t ORDER BY id", Evaluated::Upstream),
                // #17403: the sidecar's optimizer narrowed an uncoerced CASE to `Int32`.
                ("SELECT CASE WHEN c IS NULL THEN c ELSE m END AS x FROM (SELECT count(*) AS c, min(t_id) AS m FROM u INTERSECT SELECT count(*), min(t_id) FROM u) s", Evaluated::Upstream),
                // #17362: a ROWS offset decodes as the `UInt64` it is.
                ("SELECT id, sum(k) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) AS w FROM t ORDER BY id", Evaluated::Upstream),
                // #17362: a zero offset is refused by the upstream's decoder.
                ("SELECT id, sum(k) OVER (ORDER BY id ROWS BETWEEN 0 PRECEDING AND 1 FOLLOWING) AS w FROM t ORDER BY id", Evaluated::SidecarWindow),
                // #17362: a RANGE offset decodes as a `UInt64` and the upstream's frame covers
                // the whole partition, counting 6 where the query counts 2 or 1.
                ("SELECT id, count(*) OVER (ORDER BY k RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS w FROM t ORDER BY id", Evaluated::SidecarWindow),
                // #17362: clauses the encoding drops.
                ("SELECT id, sum(k) FILTER (WHERE k > 1) OVER (PARTITION BY grp) AS w FROM t ORDER BY id", Evaluated::SidecarWindow),
                ("SELECT id, count(DISTINCT k) OVER (PARTITION BY grp) AS w FROM t ORDER BY id", Evaluated::SidecarWindow),
                ("SELECT id, last_value(k) IGNORE NULLS OVER (ORDER BY id) AS w FROM t ORDER BY id", Evaluated::SidecarWindow),
                ("SELECT id, count(*) OVER (ORDER BY CAST(k AS DOUBLE) RANGE BETWEEN 2.5 PRECEDING AND CURRENT ROW) AS w FROM t ORDER BY id", Evaluated::SidecarWindow),
                // #17401: the upstream names both windows `row_number() ORDER BY [t.id …]`.
                ("SELECT id, r1, row_number() OVER (ORDER BY id) AS r2 FROM (SELECT id, row_number() OVER (ORDER BY id) AS r1 FROM t) s ORDER BY id", Evaluated::SidecarWindow),
                // #17401 through a subquery with no alias.
                ("SELECT id, r1, row_number() OVER (ORDER BY id) AS r2 FROM (SELECT id, row_number() OVER (ORDER BY id) AS r1 FROM t) ORDER BY id", Evaluated::SidecarWindow),
                // Substrait has no GROUPS frame, so the producer refuses one.
                ("SELECT id, count(*) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS w FROM t ORDER BY id", Evaluated::SidecarWindow),
                // A Substrait measure has no null treatment: `last_value` over `grp = 'a'`
                // is NULL respecting nulls and 1 ignoring them.
                ("SELECT grp, last_value(k ORDER BY id) IGNORE NULLS AS v FROM t GROUP BY grp ORDER BY grp", Evaluated::SidecarAggregate),
                // A user-registered aggregate exists only in the sidecar.
                ("SELECT grp, sidecar_user_sum(id) AS v FROM t GROUP BY grp ORDER BY grp", Evaluated::SidecarAggregate),
            ] {
                // The oracle's result batches, not its unanalyzed `DataFrame::schema`,
                // which predates coercion (`Decimal(20, 0)` for `rank() + 1`).
                let expected = oracle.sql(sql).await?.collect().await?;
                let expected_schema = expected
                    .first()
                    .map(|batch| batch.schema().as_ref().clone())
                    .expect("every query here returns rows");
                let actual = match rows(&sidecar, sql).await {
                    Ok(actual) => actual,
                    Err(error) => {
                        failures.push(format!("{sql}: {error}"));
                        continue;
                    }
                };
                if pretty_format_batches(&actual)?.to_string()
                    != pretty_format_batches(&expected)?.to_string()
                {
                    failures.push(format!(
                        "{sql}: rows\n{}\nexpected\n{}",
                        pretty_format_batches(&actual)?,
                        pretty_format_batches(&expected)?
                    ));
                }
                if let Some(batch) = actual.first()
                    && batch.schema().as_ref() != &expected_schema
                {
                    failures.push(format!(
                        "{sql}: schema {:?}, expected {:?}",
                        batch.schema(),
                        expected_schema
                    ));
                }
                let explain =
                    pretty_format_batches(&rows(&sidecar, &format!("EXPLAIN {sql}")).await?)?
                        .to_string();
                let physical = explain
                    .split("physical_plan")
                    .nth(1)
                    .unwrap_or_default();
                if !physical.contains("SubstraitExec") {
                    failures.push(format!("{sql}: nothing federated\n{explain}"));
                }
                let in_sidecar = match evaluated {
                    Evaluated::Upstream => {
                        !physical.contains("WindowAggExec") && !physical.contains("AggregateExec")
                    }
                    Evaluated::SidecarWindow => physical.contains("WindowAggExec"),
                    Evaluated::SidecarAggregate => physical.contains("AggregateExec"),
                };
                if !in_sidecar {
                    failures.push(format!("{sql}: not evaluated as {evaluated:?}\n{explain}"));
                }
            }

            // #17397: folded in the sidecar, `9223372036854775807 + 1` wrapped to
            // `i64::MIN` and the filter kept every row. The upstream checks it.
            let overflow = "SELECT id FROM t WHERE i > 9223372036854775807 + 1";
            match rows(&sidecar, overflow).await {
                Ok(batches) => failures.push(format!(
                    "{overflow}: answered\n{}",
                    pretty_format_batches(&batches)?
                )),
                Err(error) if !error.to_string().contains("Overflow") => {
                    failures.push(format!("{overflow}: {error}"));
                }
                Err(_) => {}
            }
            assert!(failures.is_empty(), "{}", failures.join("\n\n"));

            sidecar.shutdown().await;
            Ok(())
        })
        .await
}

/// A `spice.ai` dataset read by a runtime outside a sidecar federates SQL to
/// the runtime it reads. The SQL it writes drops an aggregate's `ORDER BY`,
/// so an ordered `array_agg`, `string_agg` or `first_value` is evaluated
/// locally rather than answered in the upstream's scan order. Regression test
/// for #17398.
#[tokio::test]
async fn a_spiceai_dataset_keeps_ordered_aggregates_local() -> anyhow::Result<()> {
    test_request_context()
        .scope(async {
            let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str(API_KEY)]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;
            let (_channel, upstream, metrics_port) =
                start_spice_test_app_with_metrics_port(Some(auth), None, None, None).await?;
            let endpoint = format!("http://127.0.0.1:{}", metrics_port - 1);
            // Rows out of `i` order, so an aggregate that loses its `ORDER BY`
            // answers in scan order and differs from the oracle.
            let t = RecordBatch::try_from_iter(vec![
                (
                    "id",
                    Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as arrow::array::ArrayRef,
                ),
                ("i", Arc::new(Int64Array::from(vec![30, 10, 20, 60]))),
                ("s", Arc::new(StringArray::from(vec!["c", "a", "b", "d"]))),
            ])?;
            upstream.ctx.register_batch("remote_t", t.clone())?;
            let oracle = SessionContext::new();
            oracle.register_batch("t", t)?;

            let mut dataset = Dataset::new("spice.ai:remote_t", "t".to_string());
            dataset.params = Some(Params::from_string_map(HashMap::from([
                ("spiceai_endpoint".to_string(), endpoint),
                ("spiceai_api_key".to_string(), API_KEY.to_string()),
            ])));
            let reader = Arc::new(
                Runtime::builder()
                    .with_app(
                        AppBuilder::new("spiceai_ordered_aggregates")
                            .with_dataset(dataset)
                            .build(),
                    )
                    .build()
                    .await,
            );
            assert_ne!(reader.role(), Role::Sidecar);
            tokio::time::timeout(
                Duration::from_secs(30),
                Arc::clone(&reader).load_components(),
            )
            .await?;
            // A function registered on the reader alone, which the runtime it
            // reads does not have.
            let reader_function = datafusion::logical_expr::create_udf(
                "spiceai_reader_only_identity",
                vec![arrow::datatypes::DataType::Int64],
                arrow::datatypes::DataType::Int64,
                datafusion::logical_expr::Volatility::Immutable,
                Arc::new(|arguments| Ok(arguments[0].clone())),
            );
            runtime_udfs_api::add_user_function("spiceai_reader_only_identity");
            reader
                .datafusion()
                .ctx
                .register_udf(reader_function.clone());
            oracle.register_udf(reader_function);
            // `embed` and asynchronous functions call the reader's own models.
            // These stand-ins exist on the reader alone, so a pushed call fails
            // on the runtime it reads.
            let reader_embed = datafusion::logical_expr::create_udf(
                "embed",
                vec![arrow::datatypes::DataType::Int64],
                arrow::datatypes::DataType::Int64,
                datafusion::logical_expr::Volatility::Immutable,
                Arc::new(|arguments| Ok(arguments[0].clone())),
            );
            reader.datafusion().ctx.register_udf(reader_embed.clone());
            oracle.register_udf(reader_embed);
            let reader_async = datafusion::logical_expr::async_udf::AsyncScalarUDF::new(Arc::new(
                reader_async::Identity::default(),
            ))
            .into_scalar_udf();
            reader.datafusion().ctx.register_udf(reader_async.clone());
            oracle.register_udf(reader_async);

            let mut failures = Vec::new();
            for (sql, local_aggregate) in [
                ("SELECT array_agg(i ORDER BY i) AS a FROM t", true),
                ("SELECT string_agg(s, '|' ORDER BY i) AS a FROM t", true),
                ("SELECT first_value(s ORDER BY i DESC) AS a FROM t", true),
                // Control: an aggregate with nothing to lose is still pushed down.
                ("SELECT sum(i) AS a FROM t", false),
                // The reader's own function is evaluated by the reader, in
                // the select list and in a filter.
                (
                    "SELECT sum(spiceai_reader_only_identity(i)) AS a FROM t",
                    true,
                ),
                (
                    "SELECT sum(i) AS a FROM t WHERE spiceai_reader_only_identity(i) > 15",
                    true,
                ),
                // A plan introspection function describes the reader's plan.
                (
                    "SELECT sum(i) AS a FROM t WHERE arrow_typeof(i) = 'Int64'",
                    true,
                ),
                // Model functions call the reader's models.
                ("SELECT sum(embed(i)) AS a FROM t", true),
                ("SELECT sum(i) AS a FROM t WHERE embed(i) > 15", true),
                (
                    "SELECT sum(spiceai_reader_async_identity(i)) AS a FROM t",
                    true,
                ),
            ] {
                let expected = oracle.sql(sql).await?.collect().await?;
                match rows(&reader, sql).await {
                    Ok(actual) => {
                        if pretty_format_batches(&actual)?.to_string()
                            != pretty_format_batches(&expected)?.to_string()
                        {
                            failures.push(format!(
                                "{sql}: rows\n{}\nexpected\n{}",
                                pretty_format_batches(&actual)?,
                                pretty_format_batches(&expected)?
                            ));
                        }
                    }
                    Err(error) => failures.push(format!("{sql}: {error}")),
                }
                let explain =
                    pretty_format_batches(&rows(&reader, &format!("EXPLAIN {sql}")).await?)?
                        .to_string();
                let physical = explain.split("physical_plan").nth(1).unwrap_or_default();
                if physical.contains("AggregateExec") != local_aggregate {
                    failures.push(format!(
                        "{sql}: aggregate evaluated {} the reader\n{explain}",
                        if local_aggregate { "outside" } else { "in" }
                    ));
                }
            }
            assert!(failures.is_empty(), "{}", failures.join("\n\n"));

            reader.shutdown().await;
            Ok(())
        })
        .await
}

/// A sum registered as a user aggregate, which no other runtime has.
mod user_sum {
    use arrow::array::{ArrayRef, Int64Array};
    use datafusion::{common::Result, scalar::ScalarValue};

    #[derive(Debug, Default)]
    pub(super) struct Accumulator(i64);

    impl datafusion::logical_expr::Accumulator for Accumulator {
        fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
            if let Some(array) = values[0].as_any().downcast_ref::<Int64Array>() {
                self.0 += arrow::compute::sum(array).unwrap_or(0);
            }
            Ok(())
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int64(Some(self.0)))
        }

        fn size(&self) -> usize {
            size_of_val(self)
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            Ok(vec![ScalarValue::Int64(Some(self.0))])
        }

        fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
            self.update_batch(states)
        }
    }
}

/// An asynchronous function registered on a reader alone, standing in for the
/// model functions (`ai`, `ai_if`, …) that call the reader's own models.
mod reader_async {
    use arrow::datatypes::DataType;
    use async_trait::async_trait;
    use datafusion::{
        common::{Result, exec_err},
        logical_expr::{
            ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
            async_udf::AsyncScalarUDFImpl,
        },
    };

    #[derive(Debug, PartialEq, Eq, Hash)]
    pub(super) struct Identity {
        signature: Signature,
    }

    impl Default for Identity {
        fn default() -> Self {
            Self {
                signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            }
        }
    }

    impl ScalarUDFImpl for Identity {
        fn name(&self) -> &'static str {
            "spiceai_reader_async_identity"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            exec_err!("spiceai_reader_async_identity is evaluated asynchronously")
        }
    }

    #[async_trait]
    impl AsyncScalarUDFImpl for Identity {
        async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(args.args[0].clone())
        }
    }
}

/// A Flight proxy in front of an upstream Spice runtime that counts the
/// Substrait tickets it forwards by kind, and plays an upstream of a chosen
/// [`ticket_proxy::Mode`]; the mode can change while it runs.
mod ticket_proxy {
    use std::{
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicU8, AtomicUsize, Ordering},
        },
    };

    use arrow_flight::{
        Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
        HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
        flight_service_client::FlightServiceClient,
        flight_service_server::{FlightService, FlightServiceServer},
        sql::{Any, CommandGetSqlInfo, CommandStatementSubstraitPlan, ProstMessageExt},
    };
    use flight_client::{
        parameterized_ticket::{
            PARAMETERIZED_SUBSTRAIT_PLAN_TYPE_URL, SQL_INFO_PARAMETERIZED_SUBSTRAIT,
        },
        traced_ticket::TRACED_TICKET_TYPE_URL,
    };
    use futures::{Stream, StreamExt};
    use prost::Message;
    use tonic::{Request, Response, Status, Streaming, transport::Channel};

    type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

    /// The upstream the proxy plays.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    #[repr(u8)]
    pub(super) enum Mode {
        /// The upstream as it is: it advertises and takes parameterized plans.
        Current = 0,
        /// An upstream that predates parameterized plans: its `GetSqlInfo`
        /// answer has no code 10,000, and it refuses the ticket as unknown.
        Old = 1,
        /// Advertises parameterized plans, then refuses them as unknown, as a
        /// rolling upgrade can when the probe reaches a new runtime and the
        /// query an old one.
        AdvertisesButRefuses = 2,
        /// Accepts the credential exchange and never answers it.
        StallHandshake = 3,
    }

    #[derive(Default)]
    pub(super) struct Counts {
        pub(super) parameterized: AtomicUsize,
        pub(super) plain: AtomicUsize,
        /// `GetSqlInfo` requests: the sidecar's capability probes.
        pub(super) probes: AtomicUsize,
        mode: AtomicU8,
    }

    impl Counts {
        pub(super) fn set_mode(&self, mode: Mode) {
            self.mode.store(mode as u8, Ordering::SeqCst);
        }

        fn mode(&self) -> Mode {
            match self.mode.load(Ordering::SeqCst) {
                0 => Mode::Current,
                1 => Mode::Old,
                2 => Mode::AdvertisesButRefuses,
                _ => Mode::StallHandshake,
            }
        }
    }

    impl Counts {
        pub(super) fn get(&self) -> (usize, usize) {
            (
                self.parameterized.load(Ordering::SeqCst),
                self.plain.load(Ordering::SeqCst),
            )
        }
    }

    struct Proxy {
        upstream: FlightServiceClient<Channel>,
        counts: Arc<Counts>,
    }

    /// Starts a proxy to `upstream` playing `mode`, and returns its endpoint
    /// and counts.
    pub(super) async fn start(upstream: &str, mode: Mode) -> anyhow::Result<(String, Arc<Counts>)> {
        let channel = Channel::from_shared(upstream.to_string())?
            .connect()
            .await?;
        let counts = Arc::new(Counts::default());
        counts.set_mode(mode);
        let proxy = Proxy {
            upstream: FlightServiceClient::new(channel),
            counts: Arc::clone(&counts),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(FlightServiceServer::new(proxy))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        Ok((endpoint, counts))
    }

    fn forward<T>(request: Request<T>) -> Request<T> {
        let (metadata, _, message) = request.into_parts();
        Request::from_parts(metadata, tonic::Extensions::default(), message)
    }

    fn boxed<T: Send + 'static>(response: Response<Streaming<T>>) -> Response<BoxStream<T>> {
        let (metadata, stream, extensions) = response.into_parts();
        Response::from_parts(metadata, stream.boxed(), extensions)
    }

    /// The `type_url` of the command a ticket carries, under any trace envelope.
    fn command_type(ticket: &Ticket) -> Option<String> {
        let any = Any::decode(ticket.ticket.clone()).ok()?;
        if any.type_url == TRACED_TICKET_TYPE_URL {
            return Any::decode(any.value.slice(32..))
                .ok()
                .map(|any| any.type_url);
        }
        Some(any.type_url)
    }

    #[tonic::async_trait]
    impl FlightService for Proxy {
        type HandshakeStream = BoxStream<HandshakeResponse>;
        type ListFlightsStream = BoxStream<FlightInfo>;
        type DoGetStream = BoxStream<FlightData>;
        type DoPutStream = BoxStream<PutResult>;
        type DoActionStream = BoxStream<arrow_flight::Result>;
        type ListActionsStream = BoxStream<ActionType>;
        type DoExchangeStream = BoxStream<FlightData>;

        async fn handshake(
            &self,
            request: Request<Streaming<HandshakeRequest>>,
        ) -> Result<Response<Self::HandshakeStream>, Status> {
            if self.counts.mode() == Mode::StallHandshake {
                std::future::pending::<()>().await;
            }
            let (metadata, _, stream) = request.into_parts();
            // The client sends one handshake message; forward what arrives.
            let messages: Vec<HandshakeRequest> = stream
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<_, _>>()?;
            let stream = futures::stream::iter(messages);
            let request = Request::from_parts(metadata, tonic::Extensions::default(), stream);
            Ok(boxed(self.upstream.clone().handshake(request).await?))
        }

        async fn list_flights(
            &self,
            request: Request<Criteria>,
        ) -> Result<Response<Self::ListFlightsStream>, Status> {
            Ok(boxed(
                self.upstream.clone().list_flights(forward(request)).await?,
            ))
        }

        async fn get_flight_info(
            &self,
            request: Request<FlightDescriptor>,
        ) -> Result<Response<FlightInfo>, Status> {
            let mut request = forward(request);
            if let Ok(any) = Any::decode(request.get_ref().cmd.clone())
                && let Ok(Some(_)) = any.unpack::<CommandGetSqlInfo>()
            {
                self.counts.probes.fetch_add(1, Ordering::SeqCst);
            }
            // An old upstream does not know code 10,000; the ticket the
            // upstream answers with carries the rewritten command.
            if self.counts.mode() == Mode::Old
                && let Ok(any) = Any::decode(request.get_ref().cmd.clone())
                && let Ok(Some(mut command)) = any.unpack::<CommandGetSqlInfo>()
            {
                command
                    .info
                    .retain(|code| *code != SQL_INFO_PARAMETERIZED_SUBSTRAIT);
                request.get_mut().cmd = command.as_any().encode_to_vec().into();
            }
            self.upstream.clone().get_flight_info(request).await
        }

        async fn poll_flight_info(
            &self,
            request: Request<FlightDescriptor>,
        ) -> Result<Response<PollInfo>, Status> {
            self.upstream
                .clone()
                .poll_flight_info(forward(request))
                .await
        }

        async fn get_schema(
            &self,
            request: Request<FlightDescriptor>,
        ) -> Result<Response<SchemaResult>, Status> {
            self.upstream.clone().get_schema(forward(request)).await
        }

        async fn do_get(
            &self,
            request: Request<Ticket>,
        ) -> Result<Response<Self::DoGetStream>, Status> {
            match command_type(request.get_ref()).as_deref() {
                Some(PARAMETERIZED_SUBSTRAIT_PLAN_TYPE_URL) => {
                    self.counts.parameterized.fetch_add(1, Ordering::SeqCst);
                    if self.counts.mode() != Mode::Current {
                        return Err(Status::unimplemented(format!(
                            "Unknown command type: {PARAMETERIZED_SUBSTRAIT_PLAN_TYPE_URL}"
                        )));
                    }
                }
                Some(url) if url == CommandStatementSubstraitPlan::type_url() => {
                    self.counts.plain.fetch_add(1, Ordering::SeqCst);
                }
                _ => {}
            }
            Ok(boxed(self.upstream.clone().do_get(forward(request)).await?))
        }

        async fn do_put(
            &self,
            _: Request<Streaming<FlightData>>,
        ) -> Result<Response<Self::DoPutStream>, Status> {
            Err(Status::unimplemented("do_put"))
        }

        async fn do_action(
            &self,
            request: Request<Action>,
        ) -> Result<Response<Self::DoActionStream>, Status> {
            Ok(boxed(
                self.upstream.clone().do_action(forward(request)).await?,
            ))
        }

        async fn list_actions(
            &self,
            request: Request<Empty>,
        ) -> Result<Response<Self::ListActionsStream>, Status> {
            Ok(boxed(
                self.upstream.clone().list_actions(forward(request)).await?,
            ))
        }

        async fn do_exchange(
            &self,
            _: Request<Streaming<FlightData>>,
        ) -> Result<Response<Self::DoExchangeStream>, Status> {
            Err(Status::unimplemented("do_exchange"))
        }
    }
}

/// An upstream serving `remote_lookups`, and the rows it holds.
async fn lookup_upstream() -> anyhow::Result<(String, RecordBatch)> {
    lookup_upstream_labelled(["雪", "", "", "x"]).await
}

/// [`lookup_upstream`] with the labels of ids 1 to 4 (id 3's is NULL).
async fn lookup_upstream_labelled(labels: [&str; 4]) -> anyhow::Result<(String, RecordBatch)> {
    let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str(API_KEY)]))
        as Arc<dyn FlightBasicAuth + Send + Sync>;
    let (_channel, upstream, metrics_port) =
        start_spice_test_app_with_metrics_port(Some(auth), None, None, None).await?;
    let input = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as arrow::array::ArrayRef,
        ),
        (
            "label",
            Arc::new(StringArray::from(vec![
                Some(labels[0]),
                Some(labels[1]),
                None,
                Some(labels[3]),
            ])),
        ),
        (
            "active",
            Arc::new(arrow::array::BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                Some(true),
            ])),
        ),
    ])?;
    upstream
        .ctx
        .register_batch("remote_lookups", input.clone())?;
    Ok((format!("http://127.0.0.1:{}", metrics_port - 1), input))
}

/// A sidecar with a `spice.ai:remote_lookups` dataset per `(name, endpoint)`,
/// and an oracle holding `input` under each name.
async fn lookup_sidecar(
    tables: &[(&str, &str)],
    input: &RecordBatch,
) -> anyhow::Result<(Arc<Runtime>, SessionContext)> {
    let oracle = SessionContext::new();
    let mut app = AppBuilder::new("sidecar_parameterized_lookups");
    for (name, endpoint) in tables {
        oracle.register_batch(*name, input.clone())?;
        let mut dataset = Dataset::new("spice.ai:remote_lookups".to_string(), (*name).to_string());
        dataset.params = Some(Params::from_string_map(HashMap::from([
            ("spiceai_endpoint".to_string(), (*endpoint).to_string()),
            ("spiceai_api_key".to_string(), API_KEY.to_string()),
        ])));
        app = app.with_dataset(dataset);
    }
    let sidecar = Arc::new(
        Runtime::builder()
            .with_app(app.build())
            .with_runtime_config(Config {
                cluster: ClusterConfig::default().with_role(Role::Sidecar),
                ..Config::default()
            })
            .build()
            .await,
    );
    tokio::time::timeout(
        Duration::from_secs(30),
        Arc::clone(&sidecar).load_components(),
    )
    .await?;
    Ok((sidecar, oracle))
}

async fn assert_lookup(
    sidecar: &Arc<Runtime>,
    oracle: &SessionContext,
    sql: &str,
) -> anyhow::Result<()> {
    let expected = oracle.sql(sql).await?.collect().await?;
    assert_same_rows(&rows(sidecar, sql).await?, &expected, sql)
}

/// Lookups that differ only in their key values plan one template per query
/// shape and bind each request's values to it, returning each value's own
/// rows. An upstream that advertises parameterized plans in `GetSqlInfo` is
/// sent every lookup as one; an upstream that does not is sent none. One that
/// advertises them and then refuses each as unknown has each lookup resent
/// with its values inlined, and is offered the next one parameterized again.
#[tokio::test]
async fn sidecar_lookups_bind_their_values_to_one_planned_template() -> anyhow::Result<()> {
    test_request_context()
        .scope(async {
            use ticket_proxy::Mode;
            let (upstream, input) = lookup_upstream().await?;
            let (current, current_counts) = ticket_proxy::start(&upstream, Mode::Current).await?;
            let (legacy, legacy_counts) = ticket_proxy::start(&upstream, Mode::Old).await?;
            let (refusing, refusing_counts) =
                ticket_proxy::start(&upstream, Mode::AdvertisesButRefuses).await?;
            let (sidecar, oracle) = lookup_sidecar(
                &[
                    ("lookups", &current),
                    ("legacy_lookups", &legacy),
                    ("refusing_lookups", &refusing),
                ],
                &input,
            )
            .await?;
            let stats = || sidecar.datafusion().federated_template_stats();
            let refused_before = data_components::flight::parameterized_plans_refused();

            // Each group is one query shape: the first lookup plans its template and
            // every other lookup binds its own values to it.
            let shapes: [&[&str]; 4] = [
                &[
                    "SELECT 1 AS present FROM {table} WHERE label = 'x' LIMIT 1",
                    "SELECT 1 AS present FROM {table} WHERE label = '雪' LIMIT 1",
                    "SELECT 1 AS present FROM {table} WHERE label = 'missing' LIMIT 1",
                ],
                &[
                    "SELECT label FROM {table} WHERE id = 2",
                    "SELECT label FROM {table} WHERE id = 3",
                ],
                &[
                    "SELECT id FROM {table} WHERE id IN (1, 4) ORDER BY id",
                    "SELECT id FROM {table} WHERE id IN (2, 3) ORDER BY id",
                ],
                &[
                    "SELECT id FROM {table} WHERE active = true ORDER BY id",
                    "SELECT id FROM {table} WHERE active = false ORDER BY id",
                ],
            ];
            let lookups: usize = shapes.iter().map(|shape| shape.len()).sum();
            for table in ["lookups", "legacy_lookups", "refusing_lookups"] {
                for shape in shapes {
                    let before = stats();
                    for sql in shape {
                        assert_lookup(&sidecar, &oracle, &sql.replace("{table}", table)).await?;
                    }
                    let after = stats();
                    assert_eq!(
                        (after.planned - before.planned, after.reused - before.reused),
                        (1, shape.len() as u64 - 1),
                        "{table}: {shape:?}"
                    );
                }
            }
            assert_eq!(
                current_counts.get(),
                (lookups, 0),
                "every lookup is sent parameterized"
            );
            assert_eq!(
                legacy_counts.get(),
                (0, lookups),
                "an upstream that does not advertise parameterized plans is sent none"
            );
            assert_eq!(
                refusing_counts.get(),
                (lookups, lookups),
                "every refused lookup is resent inlined, and the next offered parameterized again"
            );
            assert_eq!(
                data_components::flight::parameterized_plans_refused() - refused_before,
                lookups as u64,
                "each refusal is counted"
            );

            // A plan folding `now()` into a constant is never a template.
            let before = stats();
            let sql = "SELECT id FROM lookups WHERE id = 2 AND now() > to_timestamp(0)";
            assert_lookup(&sidecar, &oracle, sql).await?;
            assert_eq!(stats(), before, "{sql}");

            // An IN subquery is evaluated in the sidecar, so the shape plans as a
            // join of two Substrait leaves, not a template: it is planned once,
            // declined from then on, and never counted as reused.
            let before = stats();
            for id in [1, 4] {
                let sql = format!(
                    "SELECT id FROM lookups WHERE id = {id} AND label IN (SELECT label FROM lookups WHERE active = true)"
                );
                assert_lookup(&sidecar, &oracle, &sql).await?;
            }
            let after = stats();
            assert_eq!(
                (
                    after.planned - before.planned,
                    after.reused - before.reused,
                    after.declined - before.declined
                ),
                (1, 0, 1),
                "a shape that is not a template"
            );

            sidecar.shutdown().await;
            Ok(())
        })
        .await
}

/// What a probe found stands only until it expires: an upstream upgraded in
/// place to take parameterized plans is sent them once its earlier answer
/// expires, without a sidecar restart.
#[tokio::test]
async fn sidecar_probes_an_upgraded_upstream_again() -> anyhow::Result<()> {
    test_request_context()
        .scope(async {
            use ticket_proxy::Mode;
            // Other tests' upstreams are probed more often while this is set; that
            // changes no answer they get.
            data_components::flight::set_parameterized_probe_intervals_for_tests(
                data_components::flight::ParameterizedProbeIntervals {
                    answered: Duration::from_millis(300),
                    failed: Duration::from_millis(300),
                    timeout: Duration::from_secs(10),
                },
            );
            let (upstream, input) = lookup_upstream().await?;
            let (endpoint, counts) = ticket_proxy::start(&upstream, Mode::Old).await?;
            let (sidecar, oracle) = lookup_sidecar(&[("lookups", &endpoint)], &input).await?;

            assert_lookup(&sidecar, &oracle, "SELECT label FROM lookups WHERE id = 2").await?;
            assert_eq!(counts.get(), (0, 1), "an old upstream is sent a plain plan");

            counts.set_mode(Mode::Current);
            // Each lookup's text is new, so none is answered from the sidecar's
            // results cache without reaching the upstream.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
            let mut bound = 1000;
            while counts.get().0 == 0 {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the upgraded upstream was never sent a parameterized plan: {:?}",
                    counts.get()
                );
                bound += 1;
                assert_lookup(
                    &sidecar,
                    &oracle,
                    &format!("SELECT label FROM lookups WHERE id = 2 AND id < {bound}"),
                )
                .await?;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            sidecar.shutdown().await;
            Ok(())
        })
        .await
}

/// One upstream is probed once for all lookups, whatever trace each carries:
/// a lookup's trace headers say which request it is, not which upstream, so
/// they must not split the probe's answer.
#[tokio::test]
async fn differently_traced_lookups_share_one_probe() -> anyhow::Result<()> {
    use runtime_request_context::{Protocol, RequestContext};
    use ticket_proxy::Mode;
    let (upstream, input) = lookup_upstream().await?;
    let (endpoint, counts) = ticket_proxy::start(&upstream, Mode::Current).await?;
    let (sidecar, oracle) = test_request_context()
        .scope(lookup_sidecar(&[("lookups", &endpoint)], &input))
        .await?;
    let probes_before = counts.probes.load(std::sync::atomic::Ordering::SeqCst);
    for id in 1..=8_i64 {
        let traced = Arc::new(
            RequestContext::builder(Protocol::Internal)
                .with_client_trace_id(Some(format!("{id:032x}").into()))
                .build(),
        );
        traced
            .scope(assert_lookup(
                &sidecar,
                &oracle,
                &format!("SELECT label FROM lookups WHERE id = {id}"),
            ))
            .await?;
    }
    assert_eq!(counts.get(), (8, 0), "every lookup is sent parameterized");
    assert_eq!(
        counts.probes.load(std::sync::atomic::Ordering::SeqCst) - probes_before,
        1,
        "one probe answers every lookup to the same upstream"
    );
    sidecar.shutdown().await;
    Ok(())
}

/// Two plans that read the same table name, with the same schema, from two
/// different upstreams are two query shapes: a template planned for the first
/// upstream must never answer the second's lookup. Plans built from providers
/// (`QueryBuilder::from_plan`) name the table alike whichever upstream it
/// reads, and `TableScan` equality ignores the provider.
#[tokio::test]
async fn a_template_is_never_shared_between_upstreams() -> anyhow::Result<()> {
    test_request_context()
        .scope(async {
            use datafusion::{
                datasource::provider_as_source,
                logical_expr::{LogicalPlanBuilder, col, lit},
            };
            let (first, _) = lookup_upstream_labelled(["a-one", "a-two", "", "a-four"]).await?;
            let (second, _) = lookup_upstream_labelled(["b-one", "b-two", "", "b-four"]).await?;
            let empty = RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty()));
            let (sidecar, _) = lookup_sidecar(&[], &empty).await?;

            let lookup = |endpoint: String, id: i64| {
                let df = sidecar.datafusion();
                async move {
                    let credentials = Credentials::new("", SecretString::from(API_KEY));
                    let client =
                        FlightClient::try_new(endpoint.into(), credentials, None, None).await?;
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "the test connects to a real Spice runtime"
                    )]
                    let factory =
                        FlightFactory::new("spice.ai", client, Arc::new(DefaultDialect {}))
                            .with_substrait(
                                runtime_datafusion::analyzer_rule::coercion_rules().into(),
                            );
                    let provider = factory
                        .table_provider(TableReference::bare("remote_lookups"))
                        .await
                        .map_err(anyhow::Error::from_boxed)?;
                    let plan =
                        LogicalPlanBuilder::scan("lookups", provider_as_source(provider), None)?
                            .filter(col("id").eq(lit(id)))?
                            .project(vec![col("label")])?
                            .build()?;
                    let batches: Vec<RecordBatch> =
                        QueryBuilder::from_plan(plan, format!("lookup {id}"), df)
                            .build()
                            .run()
                            .await?
                            .into_record_batch_stream()
                            .try_collect()
                            .await?;
                    Ok::<_, anyhow::Error>(pretty_format_batches(&batches)?.to_string())
                }
            };
            let label =
                |label: &str| format!("+-------+\n| label |\n+-------+\n| {label} |\n+-------+");
            assert_eq!(lookup(first, 1).await?, label("a-one"));
            assert_eq!(lookup(second, 2).await?, label("b-two"));

            sidecar.shutdown().await;
            Ok(())
        })
        .await
}

/// A probe is bounded as a whole: an upstream that accepts the credential
/// exchange and never answers it is found not to take parameterized plans
/// within the probe timeout, and asked again once the failed-probe interval
/// passes.
#[tokio::test]
async fn a_probe_whose_handshake_stalls_fails_within_its_timeout() -> anyhow::Result<()> {
    test_request_context().scope(a_stalled_probe()).await
}

async fn a_stalled_probe() -> anyhow::Result<()> {
    use ticket_proxy::Mode;
    let (upstream, _) = lookup_upstream().await?;
    let (endpoint, counts) = ticket_proxy::start(&upstream, Mode::StallHandshake).await?;
    data_components::flight::set_parameterized_probe_intervals_for_tests(
        data_components::flight::ParameterizedProbeIntervals {
            answered: Duration::from_millis(300),
            failed: Duration::from_millis(300),
            timeout: Duration::from_millis(500),
        },
    );
    let credentials = Credentials::new("", SecretString::from(API_KEY));
    let client = FlightClient::try_new(endpoint.into(), credentials, None, None).await?;

    let probe = tokio::time::timeout(
        Duration::from_secs(5),
        data_components::flight::probe_takes_parameterized_plans_for_tests(&client),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the probe outlived its timeout"))?;
    assert!(!probe, "a stalled probe is a failed one");

    counts.set_mode(Mode::Current);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !data_components::flight::probe_takes_parameterized_plans_for_tests(&client).await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a failed probe was never retried"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

/// Concurrent lookups bound to one cached template each return their own key's
/// row: no execution shares another's values or node state.
#[tokio::test]
async fn concurrent_lookups_bound_to_one_template_keep_their_own_values() -> anyhow::Result<()> {
    test_request_context()
        .scope(async {
            let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str(API_KEY)]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;
            let (_channel, upstream, metrics_port) =
                start_spice_test_app_with_metrics_port(Some(auth), None, None, None).await?;
            let ids: Vec<i64> = (1..=64).collect();
            let input = RecordBatch::try_from_iter(vec![
                (
                    "id",
                    Arc::new(Int64Array::from(ids.clone())) as arrow::array::ArrayRef,
                ),
                (
                    "label",
                    Arc::new(StringArray::from(
                        ids.iter()
                            .map(|id| format!("label-{id}"))
                            .collect::<Vec<_>>(),
                    )),
                ),
            ])?;
            upstream
                .ctx
                .register_batch("remote_lookups", input.clone())?;
            let endpoint = format!("http://127.0.0.1:{}", metrics_port - 1);
            let (sidecar, _) = lookup_sidecar(&[("lookups", &endpoint)], &input).await?;
            let stats = || sidecar.datafusion().federated_template_stats();

            let lookup = |id: i64| {
                let sidecar = Arc::clone(&sidecar);
                test_request_context().scope(async move {
                    let batches = rows(
                        &sidecar,
                        &format!("SELECT label FROM lookups WHERE id = {id}"),
                    )
                    .await?;
                    let mut labels = Vec::new();
                    for batch in &batches {
                        for row in 0..batch.num_rows() {
                            labels.push(arrow::util::display::array_value_to_string(
                                batch.column(0),
                                row,
                            )?);
                        }
                    }
                    Ok::<_, anyhow::Error>((id, labels))
                })
            };
            lookup(1).await?;
            let before = stats();
            let answers =
                futures::future::try_join_all((2..=17).map(|id| tokio::spawn(lookup(id)))).await?;
            for answer in answers {
                let (id, labels) = answer?;
                assert_eq!(labels, vec![format!("label-{id}")], "id {id}");
            }
            let after = stats();
            assert_eq!(
                (after.planned - before.planned, after.reused - before.reused),
                (0, 16),
                "every lookup bound the one template"
            );

            sidecar.shutdown().await;
            Ok(())
        })
        .await
}
