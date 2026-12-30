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
    datatypes::{DataType, Schema, TimeUnit},
};
use datafusion::{common::TableReference, execution::context::SessionContext};
use datafusion_table_providers::{
    UnsupportedTypeAction,
    postgres::{DynPostgresConnectionPool, PostgresTableFactory},
    sql::{
        db_connection_pool::postgrespool::PostgresConnectionPool, sql_provider_datafusion::SqlTable,
    },
};
use secrecy::SecretString;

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

/// A table reports each column as nullable or not as `PostgreSQL` declares it, in
/// its schema and in the batches a scan returns. `PostgreSQL` does not enforce the
/// `NOT NULL` of a foreign table, so its columns are nullable whatever it declares.
#[tokio::test]
async fn test_postgres_columns_take_the_declared_nullability() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = container.host_port(5432)?;
            let client = common::connect(port).await?;
            client
                .batch_execute(
                    "CREATE TABLE nullability (
                         id BIGINT PRIMARY KEY,
                         required_text TEXT NOT NULL,
                         optional_text TEXT,
                         required_numeric NUMERIC(10, 2) NOT NULL,
                         optional_numeric NUMERIC(10, 2),
                         required_ts TIMESTAMP NOT NULL,
                         optional_ts TIMESTAMP
                     );
                     INSERT INTO nullability VALUES
                         (1, 'a', NULL, 1.5, NULL, '2024-01-01 00:00:00', NULL);
                     CREATE EXTENSION postgres_fdw;
                     CREATE SERVER elsewhere FOREIGN DATA WRAPPER postgres_fdw;
                     CREATE FOREIGN TABLE unenforced (id BIGINT NOT NULL) SERVER elsewhere",
                )
                .await?;
            let declared = client
                .query(
                    "SELECT column_name::text, is_nullable = 'YES' \
                     FROM information_schema.columns \
                     WHERE table_name = 'nullability' ORDER BY ordinal_position",
                    &[],
                )
                .await?
                .iter()
                .map(|row| (row.get(0), row.get(1)))
                .collect::<Vec<(String, bool)>>();
            assert_eq!(declared.len(), 7);

            let pool =
                Arc::new(common::get_postgres_connection_pool(usize::from(port), None).await?);
            #[expect(
                clippy::disallowed_methods,
                reason = "test fixture: the reads name no function"
            )]
            let factory = PostgresTableFactory::new(pool);
            let provider = factory
                .table_provider(TableReference::bare("nullability"))
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let nullability = |schema: &Schema| {
                schema
                    .fields()
                    .iter()
                    .map(|field| (field.name().clone(), field.is_nullable()))
                    .collect::<Vec<_>>()
            };
            let table = nullability(&provider.schema());

            let batches = SessionContext::new()
                .read_table(provider)?
                .collect()
                .await?;
            assert_eq!(batches.len(), 1);
            let scan = nullability(&batches[0].schema());

            let foreign = factory
                .table_provider(TableReference::bare("unenforced"))
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            assert_eq!(
                (table, scan, nullability(&foreign.schema())),
                (declared.clone(), declared, vec![("id".to_string(), true)]),
                "the table, its scan and the foreign table"
            );

            container.cleanup().await;
            Ok(())
        })
        .await
}

/// `format_type` quotes the name of a type that is not in lower case.
#[tokio::test]
async fn test_postgres_reads_a_column_of_a_type_named_name() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = container.host_port(5432)?;
            common::connect(port)
                .await?
                .batch_execute(
                    r#"CREATE DOMAIN "Name" AS TEXT;
                       CREATE TABLE people (id INT, called "Name");
                       INSERT INTO people VALUES (1, 'Ada')"#,
                )
                .await?;
            let pool =
                Arc::new(common::get_postgres_connection_pool(usize::from(port), None).await?);
            #[expect(
                clippy::disallowed_methods,
                reason = "test fixture: the read names no function"
            )]
            let provider = PostgresTableFactory::new(pool)
                .table_provider(TableReference::bare("people"))
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let rows = SessionContext::new()
                .read_table(provider)?
                .collect()
                .await?;
            datafusion::assert_batches_eq!(
                [
                    "+----+--------+",
                    "| id | called |",
                    "+----+--------+",
                    "| 1  | Ada    |",
                    "+----+--------+"
                ],
                &rows
            );

            container.cleanup().await;
            Ok(())
        })
        .await
}

#[tokio::test]
async fn test_postgres_schema_error_holds_the_message_of_the_server() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = container.host_port(5432)?;
            common::connect(port)
                .await?
                .batch_execute(&format!(
                    "CREATE TABLE items (id INT); \
                     REVOKE SELECT ON pg_catalog.pg_enum FROM PUBLIC; \
                     CREATE ROLE reader LOGIN PASSWORD '{}'; GRANT SELECT ON items TO reader",
                    common::PG_PASSWORD
                ))
                .await?;

            let mut params = common::get_pg_params(usize::from(port));
            params.insert("pg_user".to_string(), SecretString::from("reader"));
            let pool = PostgresConnectionPool::new(params).await?;
            #[expect(clippy::disallowed_methods, reason = "test fixture: no table is read")]
            let error = PostgresTableFactory::new(Arc::new(pool))
                .table_provider(TableReference::bare("items"))
                .await
                .err()
                .map(|error| error.to_string());
            assert!(
                error
                    .as_ref()
                    .is_some_and(|error| error.contains("permission denied for table pg_enum")),
                "{error:?}"
            );

            container.cleanup().await;
            Ok(())
        })
        .await
}
