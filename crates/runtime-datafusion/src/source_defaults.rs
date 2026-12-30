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

//! The column defaults a table's source applies to an `INSERT`.
//!
//! When an `INSERT` names no value for a column, the planner takes the default
//! from [`TableProvider::get_column_default`], and `NULL` if there is none. A
//! table in another engine can have defaults that Spice does not hold and often
//! cannot evaluate: a sequence, the current time, an identity or a generated
//! column. A provider that writes every column of each row stores `NULL` there,
//! where the engine's own `INSERT` stores the default.
//!
//! [`SourceDefaults`] answers such a column with an expression that does not
//! plan, so the statement is refused, naming the column, before a row is
//! written.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::TableProvider;
use datafusion::common::{Result, exec_err, plan_err};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::Expr;
use spice_table::{LayerWalk, SpiceTable, TableLayer};

/// How a source fills in a column that an `INSERT` leaves out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceDefault {
    /// A default, which a value in the `INSERT` replaces.
    Default,
    /// A value the source always computes, and accepts none for.
    Generated,
}

/// What a source says about which columns of a table it fills in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceDefaultColumns {
    Known(Vec<(String, SourceDefault)>),
    /// The source did not answer, so it may fill in any column.
    Unknown,
}

/// Why an `INSERT` may not leave a column out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Omitted {
    Fills(SourceDefault),
    Unknown,
}

/// Stacks [`SourceDefaults`] onto `provider`, the provider that writes
/// `dataset` to its source through `connector`.
#[must_use]
pub fn with_source_defaults(
    provider: Arc<dyn TableProvider>,
    dataset: &str,
    connector: &str,
    columns: SourceDefaultColumns,
) -> Arc<dyn TableProvider> {
    let columns: Vec<(String, Omitted)> = match columns {
        SourceDefaultColumns::Known(columns) => columns
            .into_iter()
            .map(|(column, fills)| (column, Omitted::Fills(fills)))
            .collect(),
        SourceDefaultColumns::Unknown => provider
            .schema()
            .fields()
            .iter()
            .map(|field| (field.name().clone(), Omitted::Unknown))
            .collect(),
    };
    if columns.is_empty() {
        return provider;
    }
    let refused = columns
        .into_iter()
        .map(|(column, omitted)| {
            let refusal = OmittedColumn {
                signature: Signature::nullary(Volatility::Volatile),
                message: omitted_column_message(dataset, connector, &column, omitted),
            };
            let default = Expr::ScalarFunction(ScalarFunction::new_udf(
                Arc::new(ScalarUDF::from(refusal)),
                vec![],
            ));
            (column, default)
        })
        .collect();
    SpiceTable::over(Arc::new(SourceDefaults { refused }), provider)
}

fn omitted_column_message(
    dataset: &str,
    connector: &str,
    column: &str,
    omitted: Omitted,
) -> String {
    let reason_and_fix = match omitted {
        Omitted::Fills(SourceDefault::Default) => format!(
            "and the source sets a default for it that Spice does not apply. Give '{column}' a value in the INSERT."
        ),
        Omitted::Fills(SourceDefault::Generated) => "which the source always generates and accepts no value for, and Spice sends the source a value for every column. Run the INSERT on the source.".to_string(),
        Omitted::Unknown => format!(
            "and Spice could not read whether the source sets a default for it. Give '{column}' a value in the INSERT."
        ),
    };
    format!(
        "Failed to insert into dataset '{dataset}' ({connector}): the INSERT gives no value for column '{column}', {reason_and_fix} See: https://spiceai.org/docs/reference/sql/dml#insert"
    )
}

/// Refuses an `INSERT` that leaves out a column the source sets a default for.
/// See the [module](self) documentation.
#[derive(Debug)]
pub struct SourceDefaults {
    refused: HashMap<String, Expr>,
}

impl TableLayer for SourceDefaults {
    fn route<'a>(
        &'a self,
        walk: LayerWalk,
        below: &'a Arc<dyn TableProvider>,
    ) -> Option<&'a Arc<dyn TableProvider>> {
        // Exhaustive on purpose: a wildcard would answer a future walk for this
        // layer without anyone deciding what it should say.
        match walk {
            LayerWalk::Read
            | LayerWalk::CdcDetection
            | LayerWalk::Source
            | LayerWalk::Write
            | LayerWalk::RetentionDelete
            | LayerWalk::Index
            | LayerWalk::Passthrough => Some(below),
        }
    }

    fn get_column_default<'a>(
        &'a self,
        below: &'a Arc<dyn TableProvider>,
        column: &str,
    ) -> Option<&'a Expr> {
        self.refused
            .get(column)
            .or_else(|| below.get_column_default(column))
    }
}

/// The default of a column an `INSERT` may not leave out. It has no type, so
/// the statement that would use it does not plan.
#[derive(Debug, Hash, Eq, PartialEq)]
struct OmittedColumn {
    signature: Signature,
    message: String,
}

impl ScalarUDFImpl for OmittedColumn {
    fn name(&self) -> &'static str {
        "source_default"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        plan_err!("{}", self.message)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("{}", self.message)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    use super::*;

    #[test]
    fn the_refusal_names_the_dataset_the_column_and_the_fix() {
        let message = |omitted| omitted_column_message("orders", "postgres", "created_at", omitted);
        assert_eq!(
            message(Omitted::Fills(SourceDefault::Default)),
            "Failed to insert into dataset 'orders' (postgres): the INSERT gives no value for column 'created_at', and the source sets a default for it that Spice does not apply. Give 'created_at' a value in the INSERT. See: https://spiceai.org/docs/reference/sql/dml#insert"
        );
        assert_eq!(
            message(Omitted::Fills(SourceDefault::Generated)),
            "Failed to insert into dataset 'orders' (postgres): the INSERT gives no value for column 'created_at', which the source always generates and accepts no value for, and Spice sends the source a value for every column. Run the INSERT on the source. See: https://spiceai.org/docs/reference/sql/dml#insert"
        );
        assert_eq!(
            message(Omitted::Unknown),
            "Failed to insert into dataset 'orders' (postgres): the INSERT gives no value for column 'created_at', and Spice could not read whether the source sets a default for it. Give 'created_at' a value in the INSERT. See: https://spiceai.org/docs/reference/sql/dml#insert"
        );
    }

    /// Plans `sql` against a table `t (id, name, n)` whose source sets the
    /// defaults `columns` says, and returns the planning error, if any.
    async fn plan_error(columns: SourceDefaultColumns, sql: &str) -> Option<String> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
        ]));
        let table: Arc<dyn TableProvider> =
            Arc::new(MemTable::try_new(schema, vec![vec![]]).expect("memtable should build"));
        let ctx = SessionContext::new();
        ctx.register_table("t", with_source_defaults(table, "t", "postgres", columns))
            .expect("table should register");
        ctx.state()
            .create_logical_plan(sql)
            .await
            .err()
            .map(|error| error.to_string())
    }

    #[tokio::test]
    async fn only_an_insert_that_omits_a_defaulted_column_is_refused() {
        let known = || {
            SourceDefaultColumns::Known(vec![
                ("n".to_string(), SourceDefault::Default),
                ("id".to_string(), SourceDefault::Generated),
            ])
        };

        for (sql, column, fills) in [
            (
                "INSERT INTO t (id, name) VALUES (1, 'a')",
                "n",
                SourceDefault::Default,
            ),
            (
                "INSERT INTO t (id, name) SELECT id, name FROM t",
                "n",
                SourceDefault::Default,
            ),
            (
                "INSERT INTO t (name, n) VALUES ('a', 2)",
                "id",
                SourceDefault::Generated,
            ),
        ] {
            let refused = plan_error(known(), sql)
                .await
                .expect("an INSERT that omits a column the source fills in must not plan");
            let message = omitted_column_message("t", "postgres", column, Omitted::Fills(fills));
            assert!(refused.ends_with(&message), "{sql}: {refused}");
        }

        // `name` has no default in the source, so leaving it out stores NULL
        // there too.
        assert_eq!(
            plan_error(known(), "INSERT INTO t (id, n) VALUES (1, 2)").await,
            None
        );
        assert_eq!(
            plan_error(known(), "INSERT INTO t VALUES (1, 'a', 2)").await,
            None
        );
        // An explicit NULL is a value.
        assert_eq!(
            plan_error(known(), "INSERT INTO t (id, name, n) VALUES (1, 'a', NULL)").await,
            None
        );
        assert_eq!(plan_error(known(), "SELECT id, name, n FROM t").await, None);
    }

    #[tokio::test]
    async fn every_omitted_column_is_refused_when_the_source_did_not_answer() {
        for (sql, column) in [
            ("INSERT INTO t (name, n) VALUES ('a', 2)", "id"),
            ("INSERT INTO t (id, n) VALUES (1, 2)", "name"),
            ("INSERT INTO t (id, name) VALUES (1, 'a')", "n"),
        ] {
            let refused = plan_error(SourceDefaultColumns::Unknown, sql)
                .await
                .expect("an INSERT that omits a column must not plan");
            let message = omitted_column_message("t", "postgres", column, Omitted::Unknown);
            assert!(refused.ends_with(&message), "{sql}: {refused}");
        }
        assert_eq!(
            plan_error(
                SourceDefaultColumns::Unknown,
                "INSERT INTO t VALUES (1, 'a', 2)"
            )
            .await,
            None
        );
    }

    #[tokio::test]
    async fn a_table_without_source_defaults_is_left_as_it_is() {
        assert_eq!(
            plan_error(
                SourceDefaultColumns::Known(Vec::new()),
                "INSERT INTO t (id) VALUES (1)"
            )
            .await,
            None
        );
    }
}
