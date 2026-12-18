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

use arrow::{
    array::TimestampNanosecondArray,
    datatypes::{DataType, TimeUnit},
};
use datafusion::execution::context::SessionContext;
use datafusion_table_providers::{
    UnsupportedTypeAction, postgres::DynPostgresConnectionPool,
    sql::sql_provider_datafusion::SqlTable,
};

use crate::{init_tracing, utils::test_request_context};

#[cfg(feature = "postgres")]
pub mod aggregate_clause_pushdown;
#[cfg(feature = "postgres")]
pub mod catalog;
#[cfg(feature = "postgres")]
pub mod catalog_changes;
#[cfg(feature = "postgres")]
pub mod comments;
pub mod common;
#[cfg(feature = "postgres")]
pub mod connection_slots;
#[cfg(feature = "postgres")]
pub mod derived_table_pushdown;
#[cfg(feature = "postgres")]
pub mod dml;
#[cfg(feature = "postgres")]
pub mod dml_differential;
#[cfg(feature = "postgres")]
pub mod numeric_scale;
#[cfg(feature = "postgres")]
pub mod previous_slot;
#[cfg(feature = "postgres")]
pub mod replication;
#[cfg(feature = "postgres")]
pub mod replication_shared;
#[cfg(feature = "postgres")]
pub mod replication_tpch;
#[cfg(feature = "postgres")]
pub mod replication_type_change;
#[cfg(feature = "postgres")]
pub mod schema_inference;
#[cfg(feature = "postgres")]
pub mod source_stopped;
#[cfg(feature = "postgres")]
pub mod timestamptz_pushdown;
#[cfg(feature = "postgres")]
pub mod write_back;
#[cfg(feature = "postgres")]
pub mod write_back_delivery;

#[tokio::test]
async fn test_postgres_types() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context().scope(async {
        let running_container = common::start_postgres_docker_container().await?;
        let port = usize::from(running_container.host_port(5432)?);

        let ctx = SessionContext::new();
        let pool = common::get_postgres_connection_pool(port, None).await?;
        let db_conn = pool
            .connect_direct()
            .await
            .expect("connection can be established");
        db_conn
            .conn
            .execute(
                "
    CREATE TABLE test (
        id UUID PRIMARY KEY,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    );",
                &[],
            )
            .await
            .expect("table is created");
        db_conn
            .conn
            .execute(
                "INSERT INTO test (id, created_at) VALUES ('5ea5a3ac-07a0-4d4d-b201-faff68d8356c', '2023-05-02 10:30:00-04:00');",
                &[],
            )
            .await.expect("inserted data");
        let sqltable_pool: Arc<DynPostgresConnectionPool> = Arc::new(pool);
        #[expect(
            clippy::disallowed_methods,
            reason = "the type round trip is what this test exercises, and its query names no function"
        )]
        let table = SqlTable::new("postgres", &sqltable_pool, "test", None)
            .await
            .expect("table can be created");
        ctx.register_table("test_datafusion", Arc::new(table))
            .expect("Table should be registered");
        let sql = "SELECT id, created_at FROM test_datafusion";
        let df = ctx
            .sql(sql)
            .await
            .expect("DataFrame can be created from query");
        let record_batch = df.collect().await.expect("RecordBatch can be collected");
        assert_eq!(record_batch.len(), 1);
        let record_batch = record_batch
            .first()
            .expect("At least 1 record batch is returned");
        assert_eq!(record_batch.num_rows(), 1);

        assert_eq!(
            DataType::Utf8,
            *record_batch.schema().fields()[0].data_type()
        );
        assert_eq!(
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            *record_batch.schema().fields()[1].data_type()
        );

        assert_eq!(
            "5ea5a3ac-07a0-4d4d-b201-faff68d8356c",
            record_batch.columns()[0]
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .expect("array can be cast")
                .value(0)
        );
        assert_eq!(
            1_683_037_800_000_000_000,
            record_batch.columns()[1]
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("array can be cast")
                .value(0)
        );

        running_container.cleanup().await;

        Ok(())
    }).await
}

#[tokio::test]
async fn test_postgres_unsupported_type_action() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let running_container = common::start_postgres_docker_container().await?;
            let port = usize::from(running_container.host_port(5432)?);

            let ctx = SessionContext::new();
            let pool =
                common::get_postgres_connection_pool(port, Some(UnsupportedTypeAction::Warn))
                    .await?;
            let db_conn = pool
                .connect_direct()
                .await
                .expect("connection can be established");
            db_conn
                .conn
                .execute(
                    "
CREATE TABLE test_jsonb (
    id INTEGER PRIMARY KEY,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    metadata JSONB
);",
                    &[],
                )
                .await
                .expect("table is created");

            let sqltable_pool: Arc<DynPostgresConnectionPool> = Arc::new(pool);
            #[expect(
                clippy::disallowed_methods,
                reason = "the type round trip is what this test exercises, and its query names no function"
            )]
            let table = SqlTable::new("postgres", &sqltable_pool, "test_jsonb", None)
                .await
                .expect("table can be created");
            ctx.register_table("test_datafusion", Arc::new(table))
                .expect("Table should be registered");
            let sql = "SELECT id, created_at FROM test_datafusion";
            let df = ctx
                .sql(sql)
                .await
                .expect("DataFrame can be created from query");
            let record_batch = df.collect().await.expect("RecordBatch can be collected");
            let num_rows = record_batch
                .iter()
                .map(arrow::array::RecordBatch::num_rows)
                .sum::<usize>();
            assert_eq!(num_rows, 0);

            running_container.cleanup().await;

            Ok(())
        })
        .await
}
