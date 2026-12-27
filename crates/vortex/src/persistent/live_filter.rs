// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! A dynamic filter as a predicate the scan reads again while it scans a file.
//!
//! The opener reads a dynamic filter once, when it opens a file, and pushes what the filter says
//! then. A top-K has no threshold until its heap is full and tightens it as it reads, and a scan
//! partition opens its first file at once: that file is scanned with a filter that says nothing,
//! to its end. A filter on one column still ends such a file early once the file's statistics
//! rule it out. A top-K over several keys keeps the ties of its first key, which no statistics
//! rule out, so the file passes on every row.
//!
//! [`conjuncts`] hands the scan the filter itself, as a [`DynamicExpressionSource`]: each split
//! evaluates what the filter says at that time. It is handed over in two steps. The first is what
//! the filter says of its first input alone, which reads one column. The second is the whole of
//! it, which the scan evaluates on the rows the first left. Both are advisory: a row the filter
//! would drop and the scan passes on is dropped by the operator the filter came from.

use std::fmt::{Debug, Display, Formatter};
use std::sync::Arc;

use arrow_schema::{Field, Schema};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DataFusionError, ScalarValue};
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::{PhysicalExprRef, split_conjunction};
use datafusion_physical_plan::expressions as df_expr;
use parking_lot::Mutex;
use vortex::array::scalar_fn::fns::dynamic_expression::DynamicExpressionSource;
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::expr::{BoundExpression, Expression, and_collect, dynamic_expression, lit};

use super::opener::implied_single_column_bound;
use crate::convert::exprs::ExpressionConvertor;

/// The predicates that follow `filter`, a dynamic filter over columns of the file's `schema`,
/// while a file is scanned: the first input's alone, then the whole filter's. Empty when an
/// input is not a column of the file.
pub(super) fn conjuncts(
    convertor: &Arc<dyn ExpressionConvertor>,
    filter: &PhysicalExprRef,
    schema: &Schema,
) -> Vec<Expression> {
    let Some(inputs) = Inputs::of(convertor, filter, schema) else {
        return Vec::new();
    };
    let source = |keep: usize, first_only: bool| -> Arc<dyn DynamicExpressionSource> {
        Arc::new(Live {
            filter: Arc::clone(filter),
            convertor: Arc::clone(convertor),
            columns: inputs.columns[..keep].to_vec(),
            scope: Schema::new(inputs.fields[..keep].to_vec()),
            first_only,
            converted: Mutex::new(None),
        })
    };
    let first = dynamic_expression(source(1, true), inputs.exprs.first().cloned());
    if inputs.columns.len() == 1 {
        return vec![first];
    }
    let whole = dynamic_expression(source(inputs.columns.len(), false), inputs.exprs);
    vec![first, whole]
}

/// The columns a dynamic filter reads, in its own order: what the scan reads for it whatever the
/// filter says later.
struct Inputs {
    columns: Vec<df_expr::Column>,
    fields: Vec<Field>,
    exprs: Vec<Expression>,
}

impl Inputs {
    fn of(
        convertor: &Arc<dyn ExpressionConvertor>,
        filter: &PhysicalExprRef,
        schema: &Schema,
    ) -> Option<Self> {
        let mut inputs = Self {
            columns: Vec::new(),
            fields: Vec::new(),
            exprs: Vec::new(),
        };
        for (at, child) in filter.children().into_iter().enumerate() {
            let column = child.downcast_ref::<df_expr::Column>()?;
            let field = schema.fields().get(column.index())?;
            inputs.fields.push(Field::new(
                at.to_string(),
                field.data_type().clone(),
                field.is_nullable(),
            ));
            inputs.exprs.push(convertor.convert(child.as_ref()).ok()?);
            inputs.columns.push(column.clone());
        }
        (!inputs.columns.is_empty()).then_some(inputs)
    }
}

/// A dynamic filter, read at each evaluation. `columns` are the inputs its predicate may read,
/// which the predicate names by their place among them; `scope` has their types.
struct Live {
    filter: PhysicalExprRef,
    convertor: Arc<dyn ExpressionConvertor>,
    columns: Vec<df_expr::Column>,
    scope: Schema,
    first_only: bool,
    /// The filter's generation and its predicate then: `None` for a filter that keeps every row.
    converted: Mutex<Option<(u64, Option<Expression>)>>,
}

impl Debug for Live {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }
}

impl Display for Live {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let step = if self.first_only {
            "first input of "
        } else {
            ""
        };
        write!(f, "live({step}{})", self.filter)
    }
}

impl Live {
    /// The parts of the filter's current value this source evaluates: with `first_only`, what
    /// each conjunct says of the first input alone; otherwise every conjunct. A membership list
    /// is left out, as the opener leaves it out of what it pushes.
    fn parts(&self, current: &PhysicalExprRef) -> Vec<PhysicalExprRef> {
        let first = self.columns.first();
        let on_first = |expr: &PhysicalExprRef| {
            let columns = collect_columns(expr);
            columns.len() == 1 && columns.iter().next() == first
        };
        split_conjunction(current)
            .into_iter()
            .filter(|conjunct| !conjunct.is::<df_expr::InListExpr>() && !keeps_every_row(conjunct))
            .filter_map(|conjunct| {
                if !self.first_only || on_first(conjunct) {
                    return Some(Arc::clone(conjunct));
                }
                implied_single_column_bound(conjunct).filter(on_first)
            })
            .collect()
    }

    /// `part` with each input named by its place, as the scan hands the inputs over.
    fn by_place(&self, part: PhysicalExprRef) -> Option<PhysicalExprRef> {
        part.transform(|expr| {
            let Some(column) = expr.downcast_ref::<df_expr::Column>() else {
                return Ok(Transformed::no(expr));
            };
            let at = self
                .columns
                .iter()
                .position(|known| known == column)
                .ok_or_else(|| {
                    DataFusionError::Internal("a column that is not an input".to_string())
                })?;
            Ok(Transformed::yes(
                Arc::new(df_expr::Column::new(&at.to_string(), at)) as PhysicalExprRef,
            ))
        })
        .ok()
        .map(|renamed| renamed.data)
    }

    /// The filter's current value as a predicate over the inputs. `None` when it keeps every
    /// row: before a threshold exists, and for a part the scan cannot evaluate.
    fn predicate(&self) -> Option<Expression> {
        // Read before the value: a filter that advances in between is converted again at the
        // next call, under its new generation.
        let generation = self.filter.snapshot_generation();
        if let Some((at, predicate)) = self.converted.lock().as_ref()
            && *at == generation
        {
            return predicate.clone();
        }
        let dynamic = self
            .filter
            .downcast_ref::<df_expr::DynamicFilterPhysicalExpr>()?;
        let current = dynamic.current().ok()?;
        let parts = self
            .parts(&current)
            .into_iter()
            .filter_map(|part| self.by_place(part))
            .filter(|part| self.convertor.can_be_pushed_down(part, &self.scope))
            .filter_map(|part| self.convertor.convert_predicate(part.as_ref()).ok())
            .collect::<Vec<_>>();
        let predicate = and_collect(parts);
        *self.converted.lock() = Some((generation, predicate.clone()));
        predicate
    }
}

/// Whether `expr` is the literal `true`, as a top-K's filter is before it has a threshold.
fn keeps_every_row(expr: &PhysicalExprRef) -> bool {
    expr.downcast_ref::<df_expr::Literal>()
        .is_some_and(|literal| literal.value() == &ScalarValue::Boolean(Some(true)))
}

impl DynamicExpressionSource for Live {
    fn generation(&self) -> u64 {
        self.filter.snapshot_generation()
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        self.predicate().unwrap_or_else(|| lit(true)).bind(scope)
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::DataType;
    use datafusion::logical_expr::{col, lit as df_lit};
    use datafusion::physical_expr::planner::logical2physical;

    use super::*;
    use crate::convert::exprs::DefaultExpressionConvertor;

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("d", DataType::Int64, true),
            Field::new("t", DataType::Utf8, true),
        ])
    }

    /// A dynamic filter over `d` and `t` that keeps every row, as a top-K's before its heap is
    /// full.
    fn unset() -> Arc<df_expr::DynamicFilterPhysicalExpr> {
        let columns = schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                Arc::new(df_expr::Column::new(field.name(), index)) as PhysicalExprRef
            })
            .collect();
        Arc::new(df_expr::DynamicFilterPhysicalExpr::new(
            columns,
            Arc::new(df_expr::Literal::new(ScalarValue::Boolean(Some(true)))),
        ))
    }

    fn live(filter: &Arc<df_expr::DynamicFilterPhysicalExpr>, first_only: bool) -> Live {
        let schema = schema();
        let keep = if first_only { 1 } else { 2 };
        Live {
            filter: Arc::clone(filter) as PhysicalExprRef,
            convertor: Arc::new(DefaultExpressionConvertor::default()),
            columns: (0..keep)
                .map(|at| df_expr::Column::new(schema.field(at).name(), at))
                .collect(),
            scope: Schema::new(
                (0..keep)
                    .map(|at| {
                        Field::new(at.to_string(), schema.field(at).data_type().clone(), true)
                    })
                    .collect::<Vec<_>>(),
            ),
            first_only,
            converted: Mutex::new(None),
        }
    }

    fn text(live: &Live) -> Option<String> {
        live.predicate().map(|predicate| predicate.to_string())
    }

    /// A top-K over `d DESC, t` with the threshold (`d`, `t`).
    fn threshold(d: i64, t: &str) -> PhysicalExprRef {
        let tied = col("d").eq(df_lit(d));
        logical2physical(
            &col("d")
                .is_null()
                .or(col("d").gt(df_lit(d)))
                .or(tied.and(col("t").lt(df_lit(t)))),
            &schema(),
        )
    }

    #[test]
    fn a_filter_is_followed_from_no_threshold_to_each_tighter_one() {
        let filter = unset();
        let (first, whole) = (live(&filter, true), live(&filter, false));
        assert_eq!((text(&first), text(&whole)), (None, None));

        filter.update(threshold(5, "m")).expect("set a threshold");
        assert_eq!(
            text(&first).as_deref(),
            Some("((vortex.is_null($.0) or ($.0 > 5i64)) or ($.0 = 5i64))")
        );
        assert_eq!(
            text(&whole).as_deref(),
            Some("((vortex.is_null($.0) or ($.0 > 5i64)) or (($.0 = 5i64) and ($.1 < \"m\")))")
        );

        filter.update(threshold(9, "c")).expect("tighten it");
        assert_eq!(
            text(&first).as_deref(),
            Some("((vortex.is_null($.0) or ($.0 > 9i64)) or ($.0 = 9i64))")
        );
        assert_eq!(
            text(&whole).as_deref(),
            Some("((vortex.is_null($.0) or ($.0 > 9i64)) or (($.0 = 9i64) and ($.1 < \"c\")))")
        );
    }

    #[test]
    fn a_filter_on_one_column_is_one_step() {
        let filter: PhysicalExprRef = unset();
        let convertor: Arc<dyn ExpressionConvertor> =
            Arc::new(DefaultExpressionConvertor::default());
        assert_eq!(conjuncts(&convertor, &filter, &schema()).len(), 2);

        let one: PhysicalExprRef = Arc::new(df_expr::DynamicFilterPhysicalExpr::new(
            vec![Arc::new(df_expr::Column::new("d", 0)) as PhysicalExprRef],
            Arc::new(df_expr::Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        assert_eq!(conjuncts(&convertor, &one, &schema()).len(), 1);
    }

    #[test]
    fn a_membership_list_is_left_out_of_what_the_scan_follows() {
        let filter = unset();
        let bounds = col("d")
            .gt_eq(df_lit(3_i64))
            .and(col("d").lt_eq(df_lit(7_i64)));
        let members = col("d").in_list(vec![df_lit(3_i64), df_lit(7_i64)], false);
        filter
            .update(logical2physical(&bounds.and(members), &schema()))
            .expect("set the join's bounds and members");
        assert_eq!(
            text(&live(&filter, false)).as_deref(),
            Some("(($.0 >= 3i64) and ($.0 <= 7i64))")
        );
    }
}
