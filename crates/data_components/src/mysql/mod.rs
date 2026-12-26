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

pub mod pool;
pub mod provider;

use async_trait::async_trait;
use datafusion::{common::TableReference, datasource::TableProvider};
use datafusion_table_providers::mysql::MySQLTableFactory;
use std::sync::Arc;

use crate::Read;

#[async_trait]
impl Read for MySQLTableFactory {
    async fn table_provider(
        &self,
        table_reference: TableReference,
    ) -> Result<Arc<dyn TableProvider + 'static>, Box<dyn std::error::Error + Send + Sync>> {
        self.table_provider(table_reference).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion_table_providers::sql::arrow_sql_gen::mysql::{
        MysqlZeroDateBehavior, rows_to_arrow,
    };
    use mysql_async::{Column, Row, Value, consts::ColumnType};

    fn row(columns: &[(&str, ColumnType)], values: Vec<Value>) -> Row {
        let columns: Vec<Column> = columns
            .iter()
            .map(|(name, column_type)| Column::new(*column_type).with_name(name.as_bytes()))
            .collect();
        mysql_common::row::new_row(values, columns.into())
    }

    /// The columns of a pushed-down statement are read in the order the statement returns
    /// them. Their names are the server's: two of a join can be the same, and one without
    /// an alias is not the name in the plan.
    #[test]
    fn mysql_columns_keep_the_order_of_the_statement() {
        let long = ColumnType::MYSQL_TYPE_LONGLONG;
        let field = |name: &str| Field::new(name, DataType::Int64, true);
        for (names, planned) in [
            (["id", "id"], ["id", "id"]),
            (["b", "a"], ["a", "b"]),
            (["count(*)", "a"], ["count(Int64(1))", "a"]),
        ] {
            let rows = vec![row(
                &names.map(|name| (name, long)),
                vec![1.into(), 2.into()],
            )];
            let schema = Arc::new(Schema::new(planned.map(field).to_vec()));
            let batch = rows_to_arrow(rows, &Some(schema), MysqlZeroDateBehavior::default())
                .unwrap_or_else(|error| panic!("{names:?}: {error}"));
            let shown = pretty_format_batches(&[batch])
                .expect("a table")
                .to_string();
            let values: Vec<&str> = shown
                .lines()
                .nth(3)
                .expect("a row")
                .split_whitespace()
                .collect();
            assert_eq!(
                values,
                ["|", "1", "|", "2", "|"],
                "{names:?} read as {planned:?}"
            );
        }
    }

    /// A column of a type without an Arrow form is an error that names the type.
    #[test]
    fn a_mysql_column_without_an_arrow_form_is_an_error() {
        for (column_type, name) in [
            (ColumnType::MYSQL_TYPE_GEOMETRY, "MYSQL_TYPE_GEOMETRY"),
            (ColumnType::MYSQL_TYPE_VECTOR, "MYSQL_TYPE_VECTOR"),
        ] {
            let rows = vec![row(
                &[("shape", column_type)],
                vec![Value::Bytes(vec![0; 25])],
            )];
            let error = rows_to_arrow(rows, &None, MysqlZeroDateBehavior::default())
                .expect_err("the type has no Arrow form");
            assert!(error.to_string().contains(name), "{error}");
        }
    }
}
