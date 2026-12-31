// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! A Vortex file's attestation that its rows are in one lexicographic order.
//!
//! A write that asks for it ([`super::VortexFormat::with_sorted_files`]) checks
//! every row of every file it writes against the order and records the order in
//! the file's footer, as a metadata segment whose key names the order. A file
//! whose rows are not in that order fails the write, so a file carries the key
//! only if every one of its rows was checked.
//!
//! A reader that finds the key in a file's footer may treat the file as one
//! sorted run: scan it alone in a partition and merge it with other runs rather
//! than sort it again. The footer is part of the immutable file, so the
//! attestation stays true wherever the file is linked, copied or listed, and a
//! file written without it (by a build that predates it, or by a write that
//! does not sort) is simply not a sorted run.

use std::fmt::Debug;
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion_common::Result as DFResult;
use datafusion_common::arrow::array::RecordBatch;
use datafusion_common::arrow::compute::SortOptions;
use datafusion_common::arrow::row::OwnedRow;
use datafusion_common::arrow::row::RowConverter;
use datafusion_common::arrow::row::SortField;
use datafusion_common::exec_datafusion_err;
use twox_hash::XxHash3_64;
use vortex::file::Footer;

/// An order a write holds the rows of each of its files in, and the footer key
/// that records it.
///
/// A file carries the key only if its write checked every one of its rows with
/// [`Self::checker`], so the key must change with anything that changes which
/// order that is.
pub trait FileRowOrder: Debug + Send + Sync {
    /// The footer metadata key that records the order, at most 64 bytes long.
    fn metadata_key(&self) -> &str;

    /// The metadata segment's contents, for a person reading the file. Readers
    /// decide on the key alone.
    fn describe(&self) -> String;

    /// A checker for the rows of one file of `schema`.
    ///
    /// # Errors
    ///
    /// Returns an error when rows of `schema` cannot be checked.
    fn checker(&self, schema: &Schema) -> DFResult<Box<dyn RowOrderChecker>>;
}

/// Checks that the rows of one file arrive in a [`FileRowOrder`].
pub trait RowOrderChecker: Send {
    /// Checks `batch`, the file's next rows, against the order and the rows
    /// before it.
    ///
    /// # Errors
    ///
    /// Returns an error when a row is out of order.
    fn check(&mut self, batch: &RecordBatch) -> DFResult<()>;
}

/// Prefix of the footer metadata key that records a file's sort order. The
/// version is part of the key, so a change to what the key attests uses a new
/// one and leaves files written under the old meaning unattested.
const SORTED_FILE_KEY_PREFIX: &str = "spice.sorted.v1.";

/// One column of a [`SortedFileOrder`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SortedColumn {
    /// Column name, as the write schema and every reader's schema name it.
    pub name: String,
    /// Direction and NULL placement.
    pub options: SortOptions,
}

/// A lexicographic order over named columns, and the footer key that attests a
/// file's rows are in it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SortedFileOrder {
    columns: Arc<[SortedColumn]>,
    metadata_key: Arc<str>,
}

impl SortedFileOrder {
    /// The order over `columns`, most significant first; `None` when empty.
    #[must_use]
    pub fn new(columns: Vec<SortedColumn>) -> Option<Self> {
        if columns.is_empty() {
            return None;
        }
        let metadata_key = Arc::from(metadata_key_for(&columns));
        Some(Self {
            columns: columns.into(),
            metadata_key,
        })
    }

    /// The order's columns, most significant first.
    #[must_use]
    pub fn columns(&self) -> &[SortedColumn] {
        &self.columns
    }

    /// The footer metadata key that attests this order.
    #[must_use]
    pub fn metadata_key(&self) -> &str {
        &self.metadata_key
    }
}

impl FileRowOrder for SortedFileOrder {
    fn metadata_key(&self) -> &str {
        &self.metadata_key
    }

    fn describe(&self) -> String {
        canonical(&self.columns)
    }

    fn checker(&self, schema: &Schema) -> DFResult<Box<dyn RowOrderChecker>> {
        Ok(Box::new(SortOrderVerifier::try_new(self, schema)?))
    }
}

/// Whether `footer` records the order whose [`FileRowOrder::metadata_key`] is
/// `metadata_key`.
pub(super) fn footer_records(footer: &Footer, metadata_key: &str) -> bool {
    footer.metadata_segment(metadata_key).is_some()
}

/// The canonical text of an order: one `name direction nulls` entry per column,
/// with the name length-prefixed so no name can run into the next entry.
fn canonical(columns: &[SortedColumn]) -> String {
    let mut text = String::new();
    for column in columns {
        let direction = if column.options.descending {
            "desc"
        } else {
            "asc"
        };
        let nulls = if column.options.nulls_first {
            "nulls_first"
        } else {
            "nulls_last"
        };
        // `<name length>:<name> <direction> <nulls>;`
        text.push_str(&column.name.len().to_string());
        text.push(':');
        text.push_str(&column.name);
        text.push(' ');
        text.push_str(direction);
        text.push(' ');
        text.push_str(nulls);
        text.push(';');
    }
    text
}

/// `SORTED_FILE_KEY_PREFIX` and a stable 64-bit hash of the canonical order. A
/// Vortex metadata key holds at most 64 bytes, too few for the column names
/// themselves.
fn metadata_key_for(columns: &[SortedColumn]) -> String {
    let hash = XxHash3_64::oneshot(canonical(columns).as_bytes());
    format!("{SORTED_FILE_KEY_PREFIX}{hash:016x}")
}

/// Checks that the rows of one file arrive in a [`SortedFileOrder`], across
/// every batch of the file. Rows with equal keys may arrive in any order.
pub(super) struct SortOrderVerifier {
    converter: RowConverter,
    indices: Vec<usize>,
    last: Option<OwnedRow>,
}

impl SortOrderVerifier {
    /// A verifier for files of `schema`; fails when a column of `order` is not
    /// in it or has a type the row format cannot compare.
    pub(super) fn try_new(order: &SortedFileOrder, schema: &Schema) -> DFResult<Self> {
        let mut indices = Vec::with_capacity(order.columns.len());
        let mut fields = Vec::with_capacity(order.columns.len());
        for column in order.columns.iter() {
            let index = schema.index_of(&column.name).map_err(|_| {
                exec_datafusion_err!(
                    "Failed to write a sorted file: the write has no column '{}' to sort by",
                    column.name
                )
            })?;
            indices.push(index);
            fields.push(SortField::new_with_options(
                schema.field(index).data_type().clone(),
                column.options,
            ));
        }
        Ok(Self {
            converter: RowConverter::new(fields)?,
            indices,
            last: None,
        })
    }
}

impl RowOrderChecker for SortOrderVerifier {
    /// An error names the first row out of order.
    fn check(&mut self, batch: &RecordBatch) -> DFResult<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let columns: Vec<_> = self
            .indices
            .iter()
            .map(|&index| Arc::clone(batch.column(index)))
            .collect();
        let rows = self.converter.convert_columns(&columns)?;
        if let Some(last) = &self.last
            && rows.row(0) < last.row()
        {
            return Err(exec_datafusion_err!(
                "Failed to write a sorted file: the first row of a batch sorts before the last row of the batch before it"
            ));
        }
        for index in 1..rows.num_rows() {
            if rows.row(index) < rows.row(index - 1) {
                return Err(exec_datafusion_err!(
                    "Failed to write a sorted file: row {index} of a batch sorts before row {}",
                    index - 1
                ));
            }
        }
        self.last = Some(rows.row(rows.num_rows() - 1).owned());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema};
    use datafusion_common::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion_common::arrow::compute::SortOptions;

    use super::{RowOrderChecker, SortOrderVerifier, SortedColumn, SortedFileOrder};

    fn order(columns: &[(&str, bool, bool)]) -> SortedFileOrder {
        SortedFileOrder::new(
            columns
                .iter()
                .map(|(name, descending, nulls_first)| SortedColumn {
                    name: (*name).to_string(),
                    options: SortOptions {
                        descending: *descending,
                        nulls_first: *nulls_first,
                    },
                })
                .collect(),
        )
        .expect("non-empty order")
    }

    fn batch(tenants: &[Option<&str>], ids: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, true),
            Field::new("id", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(tenants.to_vec())),
                Arc::new(Int64Array::from(ids.to_vec())),
            ],
        )
        .expect("batch")
    }

    #[test]
    fn the_key_names_the_columns_their_order_direction_and_nulls() {
        let base = order(&[("tenant", false, false), ("id", false, false)]);
        assert_eq!(
            base.metadata_key(),
            order(&[("tenant", false, false), ("id", false, false)]).metadata_key()
        );
        for other in [
            order(&[("id", false, false), ("tenant", false, false)]),
            order(&[("tenant", true, false), ("id", false, false)]),
            order(&[("tenant", false, true), ("id", false, false)]),
            order(&[("tenant", false, false)]),
            // A name that would run into the next entry without its length.
            order(&[("tenant:2 id", false, false)]),
        ] {
            assert_ne!(base.metadata_key(), other.metadata_key(), "{other:?}");
        }
        assert!(base.metadata_key().len() <= 64, "{}", base.metadata_key());
        assert!(SortedFileOrder::new(Vec::new()).is_none());
    }

    /// Files already written carry keys hashed from this text, so a change to
    /// it would make every such file read as unsorted. The expected text is the
    /// documented `<name length>:<name> <direction> <nulls>;` format.
    #[test]
    fn the_canonical_order_text_is_stable() {
        let columns = order(&[("tenant", false, false), ("id", true, true)]);
        assert_eq!(
            super::canonical(columns.columns()),
            "6:tenant asc nulls_last;2:id desc nulls_first;"
        );
    }

    #[test]
    fn rows_in_order_across_batches_pass_and_equal_keys_may_repeat() {
        let order = order(&[("tenant", false, false), ("id", false, false)]);
        let first = batch(&[Some("a"), Some("a"), Some("b")], &[1, 1, 0]);
        let mut verifier = SortOrderVerifier::try_new(&order, &first.schema()).expect("verifier");
        verifier.check(&first).expect("sorted batch");
        verifier
            .check(&batch(&[Some("b"), None, None], &[0, 2, 3]))
            .expect("continues the order; NULLs last");
        verifier.check(&batch(&[], &[])).expect("empty batch");
    }

    #[test]
    fn a_row_out_of_order_within_or_across_batches_fails() {
        let order = order(&[("tenant", false, false), ("id", false, false)]);
        let within = batch(&[Some("a"), Some("b"), Some("a")], &[1, 1, 2]);
        let mut verifier = SortOrderVerifier::try_new(&order, &within.schema()).expect("verifier");
        let error = verifier
            .check(&within)
            .expect_err("row 2 sorts before row 1");
        assert!(
            error
                .to_string()
                .contains("row 2 of a batch sorts before row 1"),
            "{error}"
        );

        let mut verifier = SortOrderVerifier::try_new(&order, &within.schema()).expect("verifier");
        verifier.check(&batch(&[Some("b")], &[5])).expect("one row");
        let error = verifier
            .check(&batch(&[Some("b")], &[4]))
            .expect_err("sorts before the previous batch");
        assert!(
            error.to_string().contains("first row of a batch"),
            "{error}"
        );
    }

    #[test]
    fn descending_and_nulls_first_follow_the_options() {
        let order = order(&[("tenant", true, true)]);
        let rows = batch(&[None, Some("b"), Some("a")], &[0, 0, 0]);
        let mut verifier = SortOrderVerifier::try_new(&order, &rows.schema()).expect("verifier");
        verifier.check(&rows).expect("descending, NULLs first");
        let mut verifier = SortOrderVerifier::try_new(&order, &rows.schema()).expect("verifier");
        let error = verifier
            .check(&batch(&[Some("a"), Some("b")], &[0, 0]))
            .expect_err("ascending under a descending order");
        assert!(error.to_string().contains("row 1"), "{error}");
    }

    #[test]
    fn a_missing_column_is_an_error() {
        let order = order(&[("missing", false, false)]);
        let rows = batch(&[Some("a")], &[0]);
        let error = SortOrderVerifier::try_new(&order, &rows.schema())
            .err()
            .expect("no such column");
        assert!(error.to_string().contains("no column 'missing'"), "{error}");
    }
}
