// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Narrows the struct columns a scan reads for `DataFusion` to the children its expressions use.
//!
//! The column keeps its name and the expressions do not change: `get_field` finds a child by name
//! and applies the nulls of every parent on its path, so it reads the same values from the
//! narrowed struct.

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::extension::EXTENSION_TYPE_NAME_KEY;
use datafusion_common::Result as DFResult;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_functions::core::getfield::GetFieldFunc;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_plan::expressions as df_expr;
use vortex::dtype::Nullability;
use vortex::expr::Expression;
use vortex::expr::get_item;
use vortex::expr::pack;

/// The paths `exprs` read below each column, by column index. An empty path reads the column
/// whole.
///
/// A path ends at the result of one `get_field` call: its type is fixed when the query is planned,
/// so a struct it returns must be whole.
pub(super) fn column_paths<'a>(
    exprs: impl IntoIterator<Item = &'a Arc<dyn PhysicalExpr>>,
) -> DFResult<BTreeMap<usize, Vec<Vec<String>>>> {
    let mut paths = BTreeMap::<usize, Vec<Vec<String>>>::new();
    for expr in exprs {
        expr.apply(|node| {
            if let Some((column, path)) = field_path(node) {
                paths.entry(column).or_default().push(path);
                // The path covers the column below this call.
                return Ok(TreeNodeRecursion::Jump);
            }
            if let Some(column) = node.downcast_ref::<df_expr::Column>() {
                paths.entry(column.index()).or_default().push(Vec::new());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    Ok(paths)
}

/// The column index and child names `expr` reads, if it is a `get_field` call on a column.
fn field_path(expr: &Arc<dyn PhysicalExpr>) -> Option<(usize, Vec<String>)> {
    let get_field = ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(expr.as_ref())?;
    let (source, keys) = get_field.args().split_first()?;
    let column = source.downcast_ref::<df_expr::Column>()?;
    let keys = keys
        .iter()
        .map(|key| {
            let key = key.downcast_ref::<df_expr::Literal>()?;
            key.value().try_as_str().flatten().map(str::to_owned)
        })
        .collect::<Option<Vec<_>>>()?;
    Some((column.index(), keys))
}

/// `read`, which reads `field`, narrowed to the children on `paths`.
///
/// A narrowed struct is not nullable: each child is read through its parent and carries the
/// parent's nulls.
pub(super) fn narrow(read: Expression, field: &Field, paths: &[&[String]]) -> Expression {
    let Some(children) = used_children(field, paths) else {
        return read;
    };
    let reads = children
        .into_iter()
        .map(|(child, rest)| {
            let name = child.name().clone();
            let child_read = narrow(get_item(name.clone(), read.clone()), child, &rest);
            (name, child_read)
        })
        .collect::<Vec<_>>();
    pack(reads, Nullability::NonNullable)
}

/// A child of a struct and the rest of each path that reads it.
type UsedChild<'a, 'p> = (&'a Field, Vec<&'p [String]>);

/// The children of `field` that `paths` read, each with the rest of its paths. `None` when the
/// field must be read whole: a path ends here, names no child, or `field` is not a plain struct
/// whose children have distinct names.
fn used_children<'a, 'p>(
    field: &'a Field,
    paths: &[&'p [String]],
) -> Option<Vec<UsedChild<'a, 'p>>> {
    let DataType::Struct(children) = field.data_type() else {
        return None;
    };
    if field.metadata().contains_key(EXTENSION_TYPE_NAME_KEY) {
        return None;
    }
    let mut used = BTreeMap::<usize, Vec<&[String]>>::new();
    for path in paths {
        let (name, rest) = path.split_first()?;
        let (index, _) = children.find(name)?;
        used.entry(index).or_default().push(rest);
    }
    let mut names = HashSet::with_capacity(children.len());
    if !children.iter().all(|child| names.insert(child.name())) {
        return None;
    }
    Some(
        used.into_iter()
            .map(|(index, rest)| (children[index].as_ref(), rest))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use anyhow::Context as _;
    use arrow_schema::Fields;
    use arrow_schema::Schema;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StructArray};
    use datafusion::arrow::buffer::NullBuffer;
    use datafusion::arrow::compute::concat_batches;
    use datafusion::prelude::SessionContext;
    use datafusion_physical_expr::projection::{ProjectionExpr, ProjectionExprs};
    use rstest::rstest;

    use super::*;
    use crate::common_tests::TestSessionContext;
    use crate::convert::exprs::{DefaultExpressionConvertor, ExpressionConvertor};

    /// `S { A, In { B, C } }`, with a null at every level and values below the null parents.
    fn rows() -> anyhow::Result<RecordBatch> {
        let ints = |start: i64| -> ArrayRef {
            Arc::new(Int64Array::from(vec![
                Some(start),
                None,
                Some(start + 2),
                Some(start + 3),
            ]))
        };
        let int = |name: &str| Field::new(name, DataType::Int64, true);
        let inner_fields = Fields::from(vec![int("B"), int("C")]);
        let inner = StructArray::new(
            inner_fields.clone(),
            vec![ints(10), ints(20)],
            Some(NullBuffer::from(vec![true, true, false, true])),
        );
        let outer_fields = Fields::from(vec![
            int("A"),
            Field::new("In", DataType::Struct(inner_fields), true),
        ]);
        let outer = StructArray::new(
            outer_fields.clone(),
            vec![ints(0), Arc::new(inner)],
            Some(NullBuffer::from(vec![true, true, true, false])),
        );
        let schema = Schema::new(vec![
            int("Id"),
            Field::new("S", DataType::Struct(outer_fields), true),
        ]);
        Ok(RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from_iter_values(0..4)),
                Arc::new(outer),
            ],
        )?)
    }

    #[rstest]
    #[tokio::test]
    async fn narrowed_structs_return_the_values_of_whole_ones(
        #[values(false, true)] pushdown: bool,
    ) -> anyhow::Result<()> {
        let ctx = TestSessionContext::new(pushdown).session;
        ctx.register_batch("source", rows()?)?;
        ctx.sql("COPY source TO '/t/1.vortex' STORED AS vortex")
            .await?
            .collect()
            .await?;
        ctx.sql("CREATE EXTERNAL TABLE t STORED AS vortex LOCATION '/t/'")
            .await?;
        let in_memory = SessionContext::new();
        in_memory.register_batch("t", rows()?)?;
        let read = async |ctx: &SessionContext, sql: &str| -> anyhow::Result<RecordBatch> {
            let batches = ctx.sql(sql).await?.collect().await?;
            let first = batches.first().context("the query returned no batch")?;
            for batch in &batches {
                assert_eq!(batch.schema(), first.schema(), "{sql}");
            }
            Ok(concat_batches(&first.schema(), &batches)?)
        };
        for select in [
            r#""S"['A']"#,
            r#""S"['In']['B'], "S"['In']['C']"#,
            r#""S"['A'] + 1, "S"['In']['C']"#,
            r#""S"['In']"#,
            r#""S"['In'], "S"['In']['B']"#,
            r#""S", "S"['A']"#,
            r#""S" IS NULL, "S"['In'] IS NULL, "S"['In']['B'] IS NULL"#,
        ] {
            let sql = format!(r#"SELECT "Id", {select} FROM t ORDER BY "Id""#);
            let expected = read(&in_memory, &sql).await?;
            assert_eq!(expected.num_rows(), 4, "{sql}");
            assert_eq!(read(&ctx, &sql).await?, expected, "{sql}");
        }
        Ok(())
    }

    #[rstest]
    #[case::child(r#""S"['A']"#, "pack(S: pack(A: $.S.A))")]
    #[case::whole(r#"concat("S"['A'], "S" IS NULL)"#, "pack(S: $.S)")]
    fn the_scan_reads_only_the_children_used(
        #[case] sql: &str,
        #[case] expected: &str,
    ) -> anyhow::Result<()> {
        let ctx = SessionContext::new();
        let schema = rows()?.schema();
        let df_schema = datafusion_common::DFSchema::try_from(Schema::clone(&schema))?;
        let expr = ctx.create_physical_expr(ctx.parse_sql_expr(sql, &df_schema)?, &df_schema)?;
        let projection = ProjectionExprs::new([ProjectionExpr::new(expr, "v")]);
        let scan = DefaultExpressionConvertor::default()
            .no_pushdown_projection(projection, &schema)?
            .scan_projection;
        assert_eq!(scan.to_string(), expected);
        Ok(())
    }

    #[test]
    fn a_struct_whose_children_cannot_be_told_apart_is_read_whole() {
        let int = |name: &str| Field::new(name, DataType::Int64, true);
        let of = |names: [&str; 2]| {
            let children = Fields::from(names.map(int).to_vec());
            Field::new("S", DataType::Struct(children), true)
        };
        let read = || get_item("S", vortex::expr::root());
        let path = ["A".to_owned()];
        let narrowed = |field: &Field| narrow(read(), field, &[&path]).to_string();

        assert_eq!(narrowed(&of(["A", "B"])), "pack(A: $.S.A)");
        assert_eq!(narrowed(&of(["A", "A"])), "$.S");
        assert_eq!(narrowed(&of(["a", "B"])), "$.S");
        let labelled = of(["A", "B"]).with_metadata(std::collections::HashMap::from([(
            EXTENSION_TYPE_NAME_KEY.to_owned(),
            "spice.test".to_owned(),
        )]));
        assert_eq!(narrowed(&labelled), "$.S");
    }
}
