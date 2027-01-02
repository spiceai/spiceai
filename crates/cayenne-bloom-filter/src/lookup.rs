/*
Copyright 2026 The Spice.ai OSS Authors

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

//! What a filter expression over a column looks for.

use vortex::error::VortexResult;
use vortex::expr::BoundExpression;
use vortex::functions::list_contains::{InList, ListContains};
use vortex::scalar::Scalar;
use vortex::scalar_fn::builtin::boolean::Boolean;
use vortex::scalar_fn::builtin::compare::Compare;
use vortex::scalar_fn::builtin::literal::Literal;
use vortex::scalar_fn::builtin::operators::{BooleanOperator, CompareMode, CompareOperator};

use crate::filter::{hash_scalar, is_supported, may_hold_any};

/// The most values of an `IN` list looked up in the filters. A filter wrongly
/// holds an absent value about once in 30, so it excludes a zone from a longer
/// list too seldom to be worth reading.
const MAX_LIST_VALUES: usize = 64;

/// What a zone must hold for an expression to be true of any of its rows.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Lookup {
    /// In the column whose filters start at a segment, one of the values these are the
    /// hashes of.
    AnyOf(u32, Vec<u64>),
    Both(Box<Lookup>, Box<Lookup>),
    Either(Box<Lookup>, Box<Lookup>),
}

impl Lookup {
    /// What `expr` needs of a zone, or `None` when the filters cannot tell. `filters`
    /// gives the first segment of the filters of a column that has any.
    pub(crate) fn of(
        expr: &BoundExpression,
        filters: &impl Fn(&BoundExpression) -> Option<u32>,
    ) -> VortexResult<Option<Self>> {
        if let Some(compare) = expr.as_opt::<Compare>() {
            let (left, right) = (expr.child(0), expr.child(1));
            let mode = compare.compare_mode();
            return match (left.as_opt::<Literal>(), right.as_opt::<Literal>()) {
                _ if compare.operator() != CompareOperator::Eq => Ok(None),
                (None, Some(value)) => any_of(left, [value], mode, filters),
                (Some(value), None) => any_of(right, [value], mode, filters),
                _ => Ok(None),
            };
        }
        if let Some(operator) = expr.as_opt::<Boolean>() {
            let left = Self::of(expr.child(0), filters)?;
            let right = Self::of(expr.child(1), filters)?;
            return Ok(match (operator, left, right) {
                (BooleanOperator::And, Some(left), Some(right)) => {
                    Some(Self::Both(left.into(), right.into()))
                }
                (BooleanOperator::And, left, right) => left.or(right),
                (BooleanOperator::Or, left, right) => left
                    .zip(right)
                    .map(|(left, right)| Self::Either(left.into(), right.into())),
            });
        }
        let membership = if let Some(mode) = expr.as_opt::<ListContains>() {
            Some((expr.child(0), expr.child(1), *mode))
        } else {
            expr.as_opt::<InList>()
                .map(|mode| (expr.child(1), expr.child(0), *mode))
        };
        if let Some((list, column, mode)) = membership
            && let Some(list) = list.as_opt::<Literal>()
            && let Some(values) = list.as_list_opt().and_then(|list| list.elements())
        {
            return any_of(column, &values, mode, filters);
        }
        Ok(None)
    }

    /// The columns it looks in, each by the first segment of its filters.
    pub(crate) fn columns(&self) -> Vec<u32> {
        match self {
            Self::AnyOf(column, _) => vec![*column],
            Self::Both(left, right) | Self::Either(left, right) => {
                let mut columns = [left.columns(), right.columns()].concat();
                columns.sort_unstable();
                columns.dedup();
                columns
            }
        }
    }

    /// Whether the zone `filter` gives the stored filter of each column of may hold a
    /// row the expression is true of.
    pub(crate) fn may_match<'a>(&self, filter: &impl Fn(u32) -> &'a [u8]) -> VortexResult<bool> {
        match self {
            Self::AnyOf(column, hashes) => may_hold_any(filter(*column), hashes),
            Self::Both(left, right) => Ok(left.may_match(filter)? && right.may_match(filter)?),
            Self::Either(left, right) => Ok(left.may_match(filter)? || right.may_match(filter)?),
        }
    }
}

/// `column` equal, as `mode` compares, to one of `values`; a NULL among them equals
/// nothing.
fn any_of<'a>(
    column: &BoundExpression,
    values: impl IntoIterator<Item = &'a Scalar>,
    mode: CompareMode,
    filters: &impl Fn(&BoundExpression) -> Option<u32>,
) -> VortexResult<Option<Lookup>> {
    let Some(first_segment) = filters(column).filter(|_| is_supported(column.dtype())) else {
        return Ok(None);
    };
    let mut hashes = Vec::new();
    for value in values {
        // Equal values must have equal bytes: the filters hold hashes of those.
        let by_bytes =
            mode.agrees_with_total_order(CompareOperator::Eq, column.dtype(), Some(value));
        if !by_bytes || !value.dtype().eq_ignore_nullability(column.dtype()) {
            return Ok(None);
        }
        hashes.extend(hash_scalar(value)?);
    }
    hashes.sort_unstable();
    hashes.dedup();
    let worth_reading = (1..=MAX_LIST_VALUES).contains(&hashes.len());
    Ok(worth_reading.then_some(Lookup::AnyOf(first_segment, hashes)))
}
