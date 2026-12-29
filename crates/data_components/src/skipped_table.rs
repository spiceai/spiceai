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

//! The warning for a table a catalog selected but could not load.

use util::single_line;

/// A table or view that is absent from a catalog because loading it failed.
#[derive(Debug, Clone, Copy)]
pub struct SkippedTable<'a> {
    /// The source's name as users know it, such as `SQL Server`.
    pub source: &'a str,
    pub catalog: &'a str,
    pub schema: &'a str,
    pub table: &'a str,
    /// The source's page under `docs/components/data-connectors`.
    pub docs_page: &'a str,
}

impl SkippedTable<'_> {
    /// One line that names the table, what the user can no longer query, and the fix.
    #[must_use]
    pub fn warning(&self, cause: &str) -> String {
        let Self {
            source,
            catalog,
            schema,
            table,
            docs_page,
        } = self;
        let cause = cause.trim_end_matches('.');
        // The names come from the source, which may allow a newline in them.
        single_line(&format!(
            "{source} catalog '{catalog}' failed to load table '{schema}.{table}', so it is absent from the catalog and queries against '{catalog}.{schema}.{table}' will not resolve. It is retried on the next refresh. Cause: {cause}. Check that the account Spice connects with can read the table, that a view still refers to tables that exist, and that the column types are supported. To leave the table out, add it to the catalog's `exclude` patterns. Docs: https://spiceai.org/docs/components/data-connectors/{docs_page}"
        ))
        .into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::SkippedTable;

    #[test]
    fn warning_names_the_table_the_effect_and_the_fix_on_one_line() {
        let warning = SkippedTable {
            source: "MySQL",
            catalog: "my",
            schema: "sales",
            table: "Order\nLines",
            docs_page: "mysql",
        }
        .warning("ERROR 1356 (HY000):\nView 'sales.v' references invalid table(s).");
        assert_eq!(
            warning,
            "MySQL catalog 'my' failed to load table 'sales.Order Lines', so it is absent from the catalog and queries against 'my.sales.Order Lines' will not resolve. It is retried on the next refresh. Cause: ERROR 1356 (HY000): View 'sales.v' references invalid table(s). Check that the account Spice connects with can read the table, that a view still refers to tables that exist, and that the column types are supported. To leave the table out, add it to the catalog's `exclude` patterns. Docs: https://spiceai.org/docs/components/data-connectors/mysql"
        );
    }
}
