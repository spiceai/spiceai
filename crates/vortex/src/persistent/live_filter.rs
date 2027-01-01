// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! Follow the first key of a dynamic filter while a file is being scanned.
//!
//! The opener pushes the filter as it stands when the file opens. A top-K
//! operator may fill its heap later, or tighten its threshold as the scan
//! progresses. Let each split apply the latest bound on the first key without
//! reading the other keys just to evaluate the filter. Ties pass through to
//! the operator, which still compares every sort key.

use std::fmt::{Debug, Display, Formatter};
use std::sync::{Arc, Weak};

use arrow_schema::{Field, Schema, SchemaRef};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_physical_expr::{PhysicalExprRef, split_conjunction};
use datafusion_physical_plan::expressions as df_expr;
use parking_lot::{Mutex, MutexGuard};
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::expr::{BoundExpression, Expression, and_collect, dynamic_expression, lit};
use vortex::functions::dynamic_expression::DynamicExpressionSource;

use super::opener::{implied_single_column_bound, only_column_of};
use crate::convert::exprs::ExpressionConvertor;

/// `Vortex` compares dynamic expressions by source pointer. Share that source
/// across opens of one scan without keeping evicted bindings alive.
#[derive(Default)]
pub(super) struct Sources(Mutex<Vec<Weak<Live>>>);

impl Sources {
    pub(super) fn first_key_bound(
        &self,
        convertor: &Arc<dyn ExpressionConvertor>,
        filter: &PhysicalExprRef,
        schema: &SchemaRef,
    ) -> Option<Expression> {
        let live = Live::new(convertor, filter, schema)?;
        let input = convertor.convert(&live.column, schema).ok()?;
        Some(dynamic_expression(self.share(live), [input]))
    }

    fn share(&self, live: Live) -> Arc<Live> {
        // An open must use the same physical schema as the original conversion.
        // A `DataFusion` dynamic filter compares its shared update source and
        // mapped children. Equal current values alone can diverge at any time.
        let mut sources = self.0.lock();
        if let Some(source) = sources.iter().filter_map(Weak::upgrade).find(|other| {
            Arc::ptr_eq(&other.convertor, &live.convertor)
                && other.file_schema == live.file_schema
                && other.filter.eq(&live.filter)
        }) {
            return source;
        }
        sources.retain(|source| source.strong_count() != 0);
        let source = Arc::new(live);
        sources.push(Arc::downgrade(&source));
        source
    }
}

struct Live {
    filter: PhysicalExprRef,
    convertor: Arc<dyn ExpressionConvertor>,
    column: df_expr::Column,
    file_schema: SchemaRef,
    scope: Schema,
    cached: Mutex<Bound>,
}

/// `Vortex` caches the bound predicate by generation. Changes to later sort
/// keys can advance the `DataFusion` filter without changing this predicate.
#[derive(Default)]
struct Bound {
    seen: Option<u64>,
    generation: u64,
    predicate: Option<Expression>,
}

impl Debug for Live {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }
}

impl Display for Live {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "live(first input of {})", self.filter)
    }
}

impl Live {
    fn new(
        convertor: &Arc<dyn ExpressionConvertor>,
        filter: &PhysicalExprRef,
        schema: &SchemaRef,
    ) -> Option<Self> {
        let column = filter
            .children()
            .into_iter()
            .next()?
            .downcast_ref::<df_expr::Column>()?;
        let field = schema.fields().get(column.index())?;
        if field.name() != column.name() {
            return None;
        }
        Some(Self {
            filter: Arc::clone(filter),
            convertor: Arc::clone(convertor),
            column: column.clone(),
            file_schema: Arc::clone(schema),
            scope: Schema::new(vec![Field::new(
                "0",
                field.data_type().clone(),
                field.is_nullable(),
            )]),
            cached: Mutex::default(),
        })
    }

    /// A necessary condition on the first key, expressed over `Vortex`'s single input.
    /// As at file open, leave membership lists to the join.
    fn on_first_key(&self, part: &PhysicalExprRef) -> Option<Expression> {
        if part.is::<df_expr::InListExpr>() {
            return None;
        }
        let on_first = |expr: &PhysicalExprRef| only_column_of(expr).as_ref() == Some(&self.column);
        let bound = if on_first(part) {
            Arc::clone(part)
        } else {
            implied_single_column_bound(part).filter(on_first)?
        };
        let renamed = bound
            .transform(|expr| {
                if expr.is::<df_expr::Column>() {
                    Ok(Transformed::yes(
                        Arc::new(df_expr::Column::new("0", 0)) as PhysicalExprRef
                    ))
                } else {
                    Ok(Transformed::no(expr))
                }
            })
            .ok()?
            .data;
        if !self.convertor.can_be_pushed_down(&renamed, &self.scope) {
            return None;
        }
        self.convertor
            .convert_predicate(renamed.as_ref(), &self.scope)
            .ok()
    }

    /// An unavailable or untranslatable filter imposes no additional restriction.
    fn predicate(&self) -> Option<Expression> {
        let dynamic = self
            .filter
            .downcast_ref::<df_expr::DynamicFilterPhysicalExpr>()?;
        let current = dynamic.current().ok()?;
        and_collect(
            split_conjunction(&current)
                .into_iter()
                .filter_map(|part| self.on_first_key(part)),
        )
    }

    fn bound(&self) -> MutexGuard<'_, Bound> {
        // Serialize refreshes per source. Read the generation before the value so
        // an update racing the conversion is seen again on the next call.
        let mut cached = self.cached.lock();
        let generation = self.filter.snapshot_generation();
        if cached.seen != Some(generation) {
            let predicate = self.predicate();
            if predicate != cached.predicate {
                cached.predicate = predicate;
                cached.generation = generation;
            }
            cached.seen = Some(generation);
        }
        cached
    }
}

impl DynamicExpressionSource for Live {
    fn generation(&self) -> u64 {
        self.bound().generation
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let predicate = self.bound().predicate.clone();
        predicate.unwrap_or_else(|| lit(true)).bind(scope)
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::DataType;
    use datafusion::logical_expr::{col, lit as df_lit};
    use datafusion::physical_expr::planner::logical2physical;
    use datafusion_common::ScalarValue;

    use super::*;
    use crate::convert::exprs::DefaultExpressionConvertor;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("d", DataType::Int64, true),
            Field::new("t", DataType::Utf8, true),
        ]))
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

    fn live(filter: &Arc<df_expr::DynamicFilterPhysicalExpr>) -> Live {
        let convertor: Arc<dyn ExpressionConvertor> =
            Arc::new(DefaultExpressionConvertor::default());
        Live::new(
            &convertor,
            &(Arc::clone(filter) as PhysicalExprRef),
            &schema(),
        )
        .expect("the first key is a column of the file")
    }

    fn text(live: &Live) -> Option<String> {
        live.bound().predicate.as_ref().map(ToString::to_string)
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
        let first = live(&filter);
        assert_eq!(text(&first), None);

        filter.update(threshold(5, "m")).expect("set a threshold");
        assert_eq!(
            text(&first).as_deref(),
            Some("((vortex.is_null($.0) or ($.0 > 5i64)) or ($.0 = 5i64))")
        );

        filter.update(threshold(9, "c")).expect("tighten it");
        assert_eq!(
            text(&first).as_deref(),
            Some("((vortex.is_null($.0) or ($.0 > 9i64)) or ($.0 = 9i64))")
        );
    }

    #[test]
    fn tightening_only_the_tie_breaker_keeps_the_same_generation() {
        let filter = unset();
        let first = live(&filter);
        let empty = first.generation();
        filter.update(threshold(5, "m")).expect("set the bound");
        let five = first.generation();
        assert!(five > empty);
        filter
            .update(threshold(5, "c"))
            .expect("tighten the tie breaker");
        assert_eq!(first.generation(), five);
        filter
            .update(threshold(9, "b"))
            .expect("tighten the leading key");
        assert!(first.generation() > five);
        assert_eq!(
            text(&first).as_deref(),
            Some("((vortex.is_null($.0) or ($.0 > 9i64)) or ($.0 = 9i64))")
        );
    }

    #[test]
    fn live_bounds_distinguish_sources_and_column_types() {
        let sources = Sources::default();
        let filter: PhysicalExprRef = unset();
        let other: PhysicalExprRef = unset();
        let convertor: Arc<dyn ExpressionConvertor> =
            Arc::new(DefaultExpressionConvertor::default());
        let bound = |filter: &PhysicalExprRef, schema: &SchemaRef| {
            sources
                .first_key_bound(&convertor, filter, schema)
                .expect("leading key")
        };
        let start = std::sync::Barrier::new(2);
        let (original, same) = std::thread::scope(|workers| {
            let open = || {
                start.wait();
                bound(&filter, &schema())
            };
            let other_open = workers.spawn(open);
            (open(), other_open.join().expect("concurrent file open"))
        });
        assert_eq!(original, same);
        // Both filters currently accept all rows but can update independently.
        assert_ne!(original, bound(&other, &schema()));
        let narrow = Arc::new(Schema::new(vec![Field::new("d", DataType::Int32, true)]));
        assert_ne!(original, bound(&filter, &narrow));
        // Same leading key and mapping, different physical schema.
        let wider = Arc::new(Schema::new(vec![
            Field::new("d", DataType::Int64, true),
            Field::new("t", DataType::Utf8, true),
            Field::new("extra", DataType::Boolean, true),
        ]));
        assert_ne!(original, bound(&filter, &wider));
        let remapped = Arc::clone(&filter)
            .with_new_children(vec![
                Arc::new(df_expr::Column::new("d", 0)),
                Arc::new(df_expr::Literal::new(ScalarValue::Utf8(Some("a".into())))),
            ])
            .expect("map the tie breaker to a partition value");
        assert_ne!(original, bound(&remapped, &schema()));
        let other_convertor: Arc<dyn ExpressionConvertor> =
            Arc::new(DefaultExpressionConvertor::default());
        assert_ne!(
            original,
            sources
                .first_key_bound(&other_convertor, &filter, &schema())
                .expect("separate convertor")
        );
        let separate = Sources::default()
            .first_key_bound(&convertor, &filter, &schema())
            .expect("separate scan");
        assert_ne!(original, separate);

        let weak = Arc::downgrade(&filter);
        drop((filter, original, same, separate, remapped));
        assert!(
            weak.upgrade().is_none(),
            "the registry must not pin a filter"
        );
    }

    #[test]
    fn the_live_bound_reads_only_the_leading_column() {
        let filter: PhysicalExprRef = unset();
        let convertor: Arc<dyn ExpressionConvertor> =
            Arc::new(DefaultExpressionConvertor::default());
        let sources = Sources::default();
        let multi = sources
            .first_key_bound(&convertor, &filter, &schema())
            .expect("two keys");

        let one: PhysicalExprRef = Arc::new(df_expr::DynamicFilterPhysicalExpr::new(
            vec![Arc::new(df_expr::Column::new("d", 0)) as PhysicalExprRef],
            Arc::new(df_expr::Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        let single = sources
            .first_key_bound(&convertor, &one, &schema())
            .expect("one key");
        for bound in [multi, single] {
            assert_eq!(bound.children(), &[vortex::expr::col("d")]);
        }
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
            text(&live(&filter)).as_deref(),
            Some("(($.0 >= 3i64) and ($.0 <= 7i64))")
        );
    }
}
