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

use std::num::NonZeroU32;

use vortex::error::VortexResult;
use vortex::expr::BoundExpression;
use vortex::scalar::Scalar;
use vortex::scalar_fn::fns::binary::Binary;
use vortex::scalar_fn::fns::list_contains::ListContains;
use vortex::scalar_fn::fns::literal::Literal;
use vortex::scalar_fn::fns::operators::Operator;

use crate::filter::{hash_scalar, is_supported, may_hold_any};

/// The most values of an `IN` list looked up in the filters. A filter wrongly
/// holds an absent value about once in 30, so it excludes a zone from a longer
/// list too seldom to be worth reading.
const MAX_LIST_VALUES: usize = 64;

/// What a zone must hold for an expression to be true of any of its rows.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Lookup {
    /// One of the values these are the hashes of.
    AnyOf(Vec<u64>),
    Both(Box<Lookup>, Box<Lookup>),
    Either(Box<Lookup>, Box<Lookup>),
}

impl Lookup {
    /// What `expr`, over a column, needs of a zone, or `None` when a filter cannot tell.
    pub(crate) fn of(expr: &BoundExpression) -> VortexResult<Option<Self>> {
        if let Some(operator) = expr.as_opt::<Binary>() {
            let (left, right) = (expr.child(0), expr.child(1));
            return match operator {
                Operator::Eq => match (left.as_opt::<Literal>(), right.as_opt::<Literal>()) {
                    (None, Some(value)) => any_of(left, [value]),
                    (Some(value), None) => any_of(right, [value]),
                    _ => Ok(None),
                },
                Operator::And => Ok(match (Self::of(left)?, Self::of(right)?) {
                    (Some(left), Some(right)) => Some(Self::Both(left.into(), right.into())),
                    (left, right) => left.or(right),
                }),
                Operator::Or => Ok(Self::of(left)?
                    .zip(Self::of(right)?)
                    .map(|(left, right)| Self::Either(left.into(), right.into()))),
                _ => Ok(None),
            };
        }
        if expr.is::<ListContains>()
            && let Some(list) = expr.child(0).as_opt::<Literal>()
            && let Some(values) = list.as_list_opt().and_then(|list| list.elements())
        {
            return any_of(expr.child(1), &values);
        }
        Ok(None)
    }

    /// Whether the zone whose stored filter is `filter`, of `blocks` blocks, may hold a
    /// row the expression is true of.
    pub(crate) fn may_match(&self, filter: &[u8], blocks: NonZeroU32) -> VortexResult<bool> {
        match self {
            Self::AnyOf(hashes) => may_hold_any(filter, blocks, hashes),
            Self::Both(left, right) => {
                Ok(left.may_match(filter, blocks)? && right.may_match(filter, blocks)?)
            }
            Self::Either(left, right) => {
                Ok(left.may_match(filter, blocks)? || right.may_match(filter, blocks)?)
            }
        }
    }
}

/// `column` equal to one of `values`; a NULL among them equals nothing.
fn any_of<'a>(
    column: &BoundExpression,
    values: impl IntoIterator<Item = &'a Scalar>,
) -> VortexResult<Option<Lookup>> {
    if !column.is_root() || !is_supported(column.dtype()) {
        return Ok(None);
    }
    let mut hashes = Vec::new();
    for value in values {
        if !value.dtype().eq_ignore_nullability(column.dtype()) {
            return Ok(None);
        }
        hashes.extend(hash_scalar(value)?);
    }
    hashes.sort_unstable();
    hashes.dedup();
    let worth_reading = (1..=MAX_LIST_VALUES).contains(&hashes.len());
    Ok(worth_reading.then_some(Lookup::AnyOf(hashes)))
}
