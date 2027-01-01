// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::Arc;
use std::sync::LazyLock;

use crate::convert::CONVERSION_SESSION;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::Schema;
use datafusion_common::Result as DFResult;
use datafusion_common::ScalarValue;
use datafusion_common::arrow::array::ArrayRef as ArrowArrayRef;
use datafusion_common::arrow::array::BooleanArray;
use datafusion_common::arrow::array::Decimal32Array;
use datafusion_common::arrow::array::Decimal64Array;
use datafusion_common::arrow::array::Decimal128Array;
use datafusion_common::arrow::array::Decimal256Array;
use datafusion_common::arrow::array::Float16Array;
use datafusion_common::arrow::array::Float32Array;
use datafusion_common::arrow::array::Float64Array;
use datafusion_common::arrow::array::Int8Array;
use datafusion_common::arrow::array::Int16Array;
use datafusion_common::arrow::array::Int32Array;
use datafusion_common::arrow::array::Int64Array;
use datafusion_common::arrow::array::UInt8Array;
use datafusion_common::arrow::array::UInt16Array;
use datafusion_common::arrow::array::UInt32Array;
use datafusion_common::arrow::array::UInt64Array;
use datafusion_common::arrow::compute::CastOptions;
use datafusion_common::arrow::compute::cast_with_options;
use datafusion_common::arrow::datatypes::i256;
use datafusion_common::exec_datafusion_err;
use datafusion_common::tree_node::TreeNode;
use datafusion_expr::Operator as DFOperator;
use datafusion_functions::core::coalesce::CoalesceFunc;
use datafusion_functions::core::getfield::GetFieldFunc;
use datafusion_functions::string::contains::ContainsFunc;
use datafusion_functions::string::ends_with::EndsWithFunc;
use datafusion_functions::string::lower::LowerFunc;
use datafusion_functions::unicode::strpos::StrposFunc;
use datafusion_functions_nested::length::ArrayLength;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_expr::projection::ProjectionExpr;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_plan::expressions as df_expr;
use itertools::Itertools;
use vortex::array::Canonical;
use vortex::array::IntoArray;
use vortex::array::VortexSessionExecute;
use vortex::array::arrays::ConstantArray;
use vortex::array::builtins::ArrayBuiltins;
use vortex::arrow::ArrowSessionExt;
use vortex::arrow::ExecuteArrowExt;
use vortex::dtype::DType;
use vortex::dtype::Nullability;
use vortex::dtype::PType;
use vortex::dtype::half::f16;
use vortex::error::VortexResult;
use vortex::expr::Expression;
use vortex::expr::and_collect;
use vortex::expr::cast;
use vortex::expr::fill_null;
use vortex::expr::get_item;
use vortex::expr::list_contains;
use vortex::expr::list_length;
use vortex::expr::lit;
use vortex::expr::lower;
use vortex::expr::not;
use vortex::expr::pack;
use vortex::expr::root;
use vortex::expr::strpos;
use vortex::expr::zip_expr;
use vortex::expr::{ScalarFnExprExt, and, binary, date_at_time, ext_storage, or};
use vortex::expr::{is_not_null, is_null};
use vortex::extension::datetime::{Time, TimeUnit};
use vortex::functions::like::Like;
use vortex::functions::like::LikeOptions;
use vortex::scalar::DecimalValue;
use vortex::scalar::NumericOperator;
use vortex::scalar::Scalar;
use vortex::scalar_fn::builtin::operators::{BinaryOperator, BooleanOperator, CompareOperator};
use vortex_utils::aliases::dash_map::DashMap;

use crate::convert::FromDataFusion;

/// Result of splitting a projection into Vortex expressions and leftover `DataFusion` projections.
pub struct ProcessedProjection {
    /// Projection expression evaluated by the Vortex scan.
    pub scan_projection: Expression,
    /// Projection expressions evaluated by `DataFusion` after the scan.
    pub leftover_projection: ProjectionExprs,
    /// Whether the scan evaluates the projection's expressions, rather than reading the raw
    /// columns they reference for `DataFusion` to evaluate.
    pub pushed_down: bool,
}

/// Tries to convert the expressions into a vortex conjunction. Will return `None` iff the input conjunction is empty.
pub(crate) fn make_vortex_predicate(
    expr_convertor: &dyn ExpressionConvertor,
    predicate: &[Arc<dyn PhysicalExpr>],
    schema: &Schema,
) -> DFResult<Option<Expression>> {
    let exprs: Vec<_> = predicate
        .iter()
        .map(|e| expr_convertor.convert_predicate(e.as_ref(), schema))
        .collect::<DFResult<_>>()?;

    Ok(and_collect(exprs))
}

/// Trait for converting `DataFusion` expressions to Vortex ones.
pub trait ExpressionConvertor: Send + Sync {
    /// Can an expression be pushed down given a specific schema
    fn can_be_pushed_down(&self, expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool;

    /// Try and convert a `DataFusion` [`PhysicalExpr`] into a Vortex [`Expression`]
    /// that evaluates to the same value, NULLs included, wherever it is used.
    ///
    /// # Errors
    ///
    /// Returns an error when the expression cannot be represented as a Vortex expression.
    fn convert(&self, expr: &dyn PhysicalExpr, schema: &Schema) -> DFResult<Expression>;

    /// Convert a filter predicate: an expression whose result only decides whether
    /// a row is kept, so a NULL result and a FALSE one mean the same thing. That
    /// freedom lets a convertor emit a cheaper expression than [`Self::convert`]
    /// where the two differ only in NULL versus FALSE. The default is
    /// [`Self::convert`], which is exact everywhere and therefore always correct.
    ///
    /// # Errors
    ///
    /// Returns an error when the expression cannot be represented as a Vortex expression.
    fn convert_predicate(&self, expr: &dyn PhysicalExpr, schema: &Schema) -> DFResult<Expression> {
        self.convert(expr, schema)
    }

    /// Push a projection into the Vortex scan, whole or not at all.
    ///
    /// When every expression converts, the scan evaluates them and `DataFusion` only renames its
    /// output. Otherwise the scan reads the raw columns they reference, as
    /// [`Self::no_pushdown_projection`] does. Pushing part of a projection would put the pushed
    /// expressions, named by their aliases, beside the raw columns the rest read, and an alias
    /// can share a column's name: `SELECT b AS a, abs(a)` read `abs(b)`.
    ///
    /// # Errors
    ///
    /// Returns an error when the projected expressions cannot be converted or mapped to the schemas.
    fn split_projection(
        &self,
        source_projection: ProjectionExprs,
        input_schema: &Schema,
        output_schema: &Schema,
    ) -> DFResult<ProcessedProjection>;

    /// Create a projection that reads only the required columns without pushing down
    /// any expressions. All projection logic is applied after the scan.
    ///
    /// # Errors
    ///
    /// Returns an error when the projection cannot be mapped to the input schema.
    fn no_pushdown_projection(
        &self,
        source_projection: ProjectionExprs,
        input_schema: &Schema,
    ) -> DFResult<ProcessedProjection> {
        // Get all unique column indices referenced by the projection
        let column_indices = source_projection.column_indices();

        // Create scan projection that reads the required columns
        let scan_columns: Vec<(String, Expression)> = column_indices
            .into_iter()
            .map(|idx| {
                let field = input_schema.field(idx);
                let name = field.name().clone();
                (name.clone(), get_item(name, root()))
            })
            .collect();

        Ok(ProcessedProjection {
            scan_projection: pack(scan_columns, Nullability::NonNullable),
            leftover_projection: source_projection,
            pushed_down: false,
        })
    }
}

/// The default [`ExpressionConvertor`].
#[derive(Default)]
pub struct DefaultExpressionConvertor {}

impl DefaultExpressionConvertor {
    /// Attempts to convert `DataFusion`'s `array_length` function (aliased as `list_length`) to
    /// Vortex `list_length`.
    ///
    /// Supports the single-argument form `array_length(arr)` and the equivalent two-argument
    /// form with an explicit first dimension `array_length(arr, 1)`.
    fn try_convert_array_length(
        &self,
        scalar_fn: &ScalarFunctionExpr,
        schema: &Schema,
    ) -> DFResult<Expression> {
        let Some(input) = array_length_input(scalar_fn) else {
            return Err(exec_datafusion_err!(
                "array_length pushdown supports only the one-argument form or an explicit first dimension"
            ));
        };

        let input = self.convert(input.as_ref(), schema)?;
        let nullability = if scalar_fn.nullable() {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        };
        // Match the DataFusion return field (UInt64, nullability from the list argument)
        // so a pushed `array_length` has the same type the plan already expects.
        let return_dtype = CONVERSION_SESSION
            .arrow()
            .from_arrow_datatype(scalar_fn.return_type(), nullability)
            .map_err(|e| {
                exec_datafusion_err!(
                    "Failed to convert array_length return type to a Vortex dtype: {e}"
                )
            })?;
        Ok(cast(list_length(input), return_dtype))
    }

    /// Attempts to convert a `DataFusion` `ScalarFunctionExpr` to a Vortex expression.
    fn try_convert_scalar_function(
        &self,
        scalar_fn: &ScalarFunctionExpr,
        schema: &Schema,
    ) -> DFResult<Expression> {
        if let Some(array_length_fn) =
            ScalarFunctionExpr::try_downcast_func::<ArrayLength>(scalar_fn)
        {
            return self.try_convert_array_length(array_length_fn, schema);
        }

        if let Some(get_field_fn) = ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(scalar_fn)
        {
            // DataFusion's GetFieldFunc flattens nested field access into a single call
            // with multiple field name arguments. For example, `outer.inner.leaf` becomes
            // get_field(Column("outer"), "inner", "leaf"). We build a chain of get_item
            // calls for each field name in the path.
            let (source_expr, field_names) = get_field_fn
                .args()
                .split_first()
                .ok_or_else(|| exec_datafusion_err!("get_field missing source expression"))?;

            let mut result = self.convert(source_expr.as_ref(), schema)?;
            for expr in field_names {
                let field_name = expr
                    .downcast_ref::<df_expr::Literal>()
                    .ok_or_else(|| exec_datafusion_err!("get_field field name must be a literal"))?
                    .value()
                    .try_as_str()
                    .flatten()
                    .ok_or_else(|| {
                        exec_datafusion_err!("get_field field name must be a UTF-8 string")
                    })?;
                result = get_item(field_name.to_string(), result);
            }
            return Ok(result);
        }

        if let Some(function) = text_function(scalar_fn)
            && has_text_arguments(scalar_fn, schema)
        {
            let convert = |arg: &Arc<dyn PhysicalExpr>| self.convert(arg.as_ref(), schema);
            return Ok(match function {
                TextFunction::Lower(input) => lower(convert(input)?),
                TextFunction::Strpos(input, needle) => {
                    let position = strpos(convert(input)?, convert(needle)?);
                    if scalar_fn.return_type() == &DataType::Int32 {
                        narrow_position(position, &input.data_type(schema)?, scalar_fn.nullable())
                    } else {
                        position
                    }
                }
                TextFunction::Coalesce(input, fallback) => {
                    fill_null(convert(input)?, lit(fallback.to_owned()))
                }
                TextFunction::Contains(input, needle) | TextFunction::EndsWith(input, needle) => {
                    // Escape backslashes too, so a trailing one cannot quote the wildcard.
                    let mut pattern = String::with_capacity(needle.len() + 2);
                    pattern.push('%');
                    for ch in needle.chars() {
                        if matches!(ch, '%' | '_' | '\\') {
                            pattern.push('\\');
                        }
                        pattern.push(ch);
                    }
                    if matches!(function, TextFunction::Contains(..)) {
                        pattern.push('%');
                    }
                    Like.new_expr(LikeOptions::default(), [convert(input)?, lit(pattern)])
                }
            });
        }

        Err(exec_datafusion_err!(
            "Unsupported ScalarFunctionExpr: {}",
            scalar_fn.name()
        ))
    }

    fn try_convert_case_expr(
        &self,
        case_expr: &df_expr::CaseExpr,
        schema: &Schema,
    ) -> DFResult<Expression> {
        let mut else_expr = if let Some(else_expr) = case_expr.else_expr() {
            self.convert(else_expr.as_ref(), schema)?
        } else {
            return Err(exec_datafusion_err!(
                "CASE expression without ELSE is not supported for pushdown"
            ));
        };

        if let Some(base_expr) = case_expr.expr() {
            // `DataFusion` matches a simple `CASE` operand against each `WHEN`
            // value by bits, `-0.0` and `0.0` apart as in Vortex, unlike its
            // `=` (see `compare_with_float_zero`).
            let base_expr = self.convert(base_expr.as_ref(), schema)?;
            for (when_expr, then_expr) in case_expr.when_then_expr().iter().rev() {
                let when_expr = self.convert(when_expr.as_ref(), schema)?;
                let then_expr = self.convert(then_expr.as_ref(), schema)?;
                else_expr = zip_expr(
                    binary(CompareOperator::Eq, base_expr.clone(), when_expr),
                    then_expr,
                    else_expr,
                );
            }
        } else {
            for (when_expr, then_expr) in case_expr.when_then_expr().iter().rev() {
                let when_expr = self.convert(when_expr.as_ref(), schema)?;
                let then_expr = self.convert(then_expr.as_ref(), schema)?;
                else_expr = zip_expr(when_expr, then_expr, else_expr);
            }
        }

        Ok(else_expr)
    }

    /// `left operator right` when one side is a floating-point zero literal,
    /// rewritten so it holds for exactly the rows `DataFusion` keeps; `None`
    /// for any other comparison, which converts as it is.
    ///
    /// `DataFusion` compares floats with `-0.0` and `0.0` equal (both operands
    /// have their zeros normalized first), while Vortex compares them by IEEE
    /// 754 total order, where `-0.0` sorts just below `0.0`. The two orders
    /// agree on every comparison with a non-zero value, so only a comparison
    /// with a zero needs both zeros spelled out. A comparison of two
    /// non-literal floats has no such rewrite and is not pushed down (see
    /// [`can_binary_be_pushed_down`]).
    fn compare_with_float_zero(
        &self,
        operator: CompareOperator,
        schema: &Schema,
        left: &Arc<dyn PhysicalExpr>,
        right: &Arc<dyn PhysicalExpr>,
    ) -> DFResult<Option<Expression>> {
        let (operand, operator) = if is_float_zero_literal(right) {
            (left, operator)
        } else if is_float_zero_literal(left) {
            // `0 < x` is `x > 0`.
            let swapped = match operator {
                CompareOperator::Lt => CompareOperator::Gt,
                CompareOperator::Lte => CompareOperator::Gte,
                CompareOperator::Gt => CompareOperator::Lt,
                CompareOperator::Gte => CompareOperator::Lte,
                other => other,
            };
            (right, swapped)
        } else {
            return Ok(None);
        };
        let zero = if is_float_zero_literal(right) {
            right
        } else {
            left
        };
        let Some((negative, positive)) = float_zeros(zero)? else {
            return Ok(None);
        };
        let operand = self.convert(operand.as_ref(), schema)?;
        let compare =
            |operator, zero: &Scalar| binary(operator, operand.clone(), lit(zero.clone()));
        Ok(Some(match operator {
            CompareOperator::Eq => or(
                compare(CompareOperator::Eq, &negative),
                compare(CompareOperator::Eq, &positive),
            ),
            CompareOperator::NotEq => and(
                compare(CompareOperator::NotEq, &negative),
                compare(CompareOperator::NotEq, &positive),
            ),
            CompareOperator::Lt => compare(CompareOperator::Lt, &negative),
            CompareOperator::Lte => compare(CompareOperator::Lte, &positive),
            CompareOperator::Gt => compare(CompareOperator::Gt, &positive),
            CompareOperator::Gte => compare(CompareOperator::Gte, &negative),
        }))
    }

    /// Converts an `IN` list, exactly or as a predicate (see [`InListUse`]).
    ///
    /// Vortex's `list_contains` answers FALSE where SQL answers NULL: when the
    /// value is NULL, and when the value matches nothing in a list that holds a
    /// NULL. As a predicate that is harmless for `IN`, since a filter drops the row
    /// either way, and `list_contains` alone keeps the zone-map pruning it enables.
    /// It is wrong everywhere else: negated, `x NOT IN (1, 2)` would keep a NULL
    /// `x`, and as a value, `x IN (1, 2)` would read FALSE instead of NULL.
    fn convert_in_list(
        &self,
        in_list: &df_expr::InListExpr,
        usage: InListUse,
        schema: &Schema,
    ) -> DFResult<Expression> {
        let value = self.convert(in_list.expr().as_ref(), schema)?;
        let list_elements: Vec<_> = in_list
            .list()
            .iter()
            .map(|e| {
                if let Some(lit) = e.downcast_ref::<df_expr::Literal>() {
                    Scalar::from_df(lit.value()).map_err(|e| {
                        exec_datafusion_err!(
                            "Failed to convert IN list literal to a Vortex scalar: {e}"
                        )
                    })
                } else {
                    Err(exec_datafusion_err!("Failed to cast sub-expression"))
                }
            })
            .try_collect()?;
        // `DataFusion` holds `-0.0` and `0.0` equal and Vortex does not (see
        // `compare_with_float_zero`), so a list holding one zero holds both.
        let mut list_elements = list_elements;
        for element in in_list.list() {
            if let Some((negative, positive)) = float_zeros(element)? {
                list_elements.extend([negative, positive]);
            }
        }

        let Some(first_element) = list_elements.first() else {
            return Ok(lit(Scalar::from(in_list.negated())));
        };

        // `Scalar::list` compares every element's dtype against the list's
        // element dtype including nullability, and panics on a mismatch —
        // inside the scan, so it surfaces as a panicked task rather than an
        // error a caller can report. DataFusion types a NULL in an `IN` list
        // as a nullable value of the list's type and the elements that carry
        // a value as non-nullable, so the first element's dtype describes the
        // whole list only when every element agrees with it: a list holding
        // both a NULL and a value does not, whichever comes first. Take the
        // dtype from an element that carries a value, widen it to hold the
        // nulls when there are any, and bring every element to it.
        let holds_a_null = list_elements.iter().any(Scalar::is_null);
        let element_dtype = list_elements
            .iter()
            .find(|element| !element.is_null())
            .unwrap_or(first_element)
            .dtype()
            .clone();
        let element_dtype = if holds_a_null {
            element_dtype.as_nullable()
        } else {
            element_dtype
        };

        let list_elements: Vec<Scalar> = list_elements
            .into_iter()
            .map(|element| {
                if element.dtype() == &element_dtype {
                    return Ok(element);
                }
                element.cast(&element_dtype).map_err(|e| {
                    exec_datafusion_err!(
                        "Failed to convert IN list literal to a Vortex scalar: {e}"
                    )
                })
            })
            .try_collect()?;

        let list = Scalar::list(element_dtype, list_elements, Nullability::Nullable);
        let contains = list_contains(lit(list), value.clone());

        match (usage, in_list.negated()) {
            (InListUse::Predicate, false) => Ok(contains),
            // SQL's `x NOT IN (…, NULL)` is FALSE or NULL for every row, so no
            // row passes; otherwise a NULL `x` is NULL and must not pass either.
            (InListUse::Predicate, true) if holds_a_null => Ok(lit(false)),
            (InListUse::Predicate, true) => Ok(and(is_not_null(value), not(contains))),
            (InListUse::Value, negated) => {
                let null = lit(Scalar::null(DType::Bool(Nullability::Nullable)));
                let exact = if holds_a_null {
                    // TRUE on a match and NULL otherwise, a NULL value included.
                    zip_expr(contains, lit(true), null)
                } else {
                    zip_expr(is_null(value), null, contains)
                };
                // `not` keeps NULL as NULL, as SQL's `NOT` does.
                Ok(if negated { not(exact) } else { exact })
            }
        }
    }
}

/// How an `IN` list's result is used, which decides how exactly it must follow
/// SQL's NULL semantics.
#[derive(Clone, Copy)]
enum InListUse {
    /// The result decides whether a row is kept, so NULL and FALSE mean the same.
    Predicate,
    /// The result is a value: a projection, or an operand of `NOT`, a comparison,
    /// `IS NULL`, a cast or `CASE`. NULL must stay NULL.
    Value,
}

impl ExpressionConvertor for DefaultExpressionConvertor {
    fn can_be_pushed_down(&self, expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
        can_be_pushed_down_impl(expr, schema)
    }

    fn convert(&self, df: &dyn PhysicalExpr, schema: &Schema) -> DFResult<Expression> {
        // TODO(joe): Don't return an error when we have an unsupported node, bubble up "TRUE" as in keep
        //  for that node, up to any `and` or `or` node.
        if let Some(binary_expr) = df.downcast_ref::<df_expr::BinaryExpr>() {
            let operator = try_operator_from_df(*binary_expr.op())?;
            if let BinaryOperator::Compare(op) = operator
                && let Some(compared) = self.compare_with_float_zero(
                    op,
                    schema,
                    binary_expr.left(),
                    binary_expr.right(),
                )?
            {
                return Ok(compared);
            }
            let left = self.convert(binary_expr.left().as_ref(), schema)?;
            let right = self.convert(binary_expr.right().as_ref(), schema)?;

            return Ok(binary(operator, left, right));
        }

        if let Some(col_expr) = df.downcast_ref::<df_expr::Column>() {
            return Ok(get_item(col_expr.name().to_owned(), root()));
        }

        if let Some(like) = df.downcast_ref::<df_expr::LikeExpr>() {
            let child = self.convert(like.expr().as_ref(), schema)?;
            let pattern = self.convert(like.pattern().as_ref(), schema)?;
            return Ok(Like.new_expr(
                LikeOptions {
                    negated: like.negated(),
                    case_insensitive: like.case_insensitive(),
                },
                [child, pattern],
            ));
        }

        if let Some(literal) = df.downcast_ref::<df_expr::Literal>() {
            let value = Scalar::from_df(literal.value()).map_err(|e| {
                exec_datafusion_err!("Failed to convert literal to a Vortex scalar: {e}")
            })?;
            return Ok(lit(value));
        }

        if let Some(cast_expr) = df.downcast_ref::<df_expr::CastExpr>() {
            let source = cast_expr.expr().data_type(schema)?;
            let child = self.convert(cast_expr.expr().as_ref(), schema)?;
            if source.is_temporal() {
                return match temporal_cast(cast_expr, &source) {
                    Some(TemporalCast::Identity) => Ok(child),
                    Some(TemporalCast::Storage) => Ok(ext_storage(child)),
                    Some(TemporalCast::Midnight(unit)) => Ok(date_at_midnight(child, unit)),
                    None => Err(exec_datafusion_err!(
                        "Couldn't convert DataFusion physical {df} expression to a vortex expression"
                    )),
                };
            }
            let cast_dtype = CONVERSION_SESSION
                .arrow()
                .from_arrow_datatype(cast_expr.cast_type(), Nullability::Nullable)
                .map_err(|e| {
                    exec_datafusion_err!("Failed to convert cast type to a Vortex dtype: {e}")
                })?;
            return Ok(cast(child, cast_dtype));
        }

        if let Some(is_null_expr) = df.downcast_ref::<df_expr::IsNullExpr>() {
            let arg = self.convert(is_null_expr.arg().as_ref(), schema)?;
            return Ok(is_null(arg));
        }

        if let Some(is_not_null_expr) = df.downcast_ref::<df_expr::IsNotNullExpr>() {
            let arg = self.convert(is_not_null_expr.arg().as_ref(), schema)?;
            // Emit native is_not_null (not `not(is_null(...))`): the negation
            // has no zone-map falsifier, but is_not_null does — this lights up
            // the AllNull/AllNonNull pruning rules so IS NOT NULL can skip zones.
            return Ok(is_not_null(arg));
        }

        if let Some(not_expr) = df.downcast_ref::<df_expr::NotExpr>() {
            // Boolean NOT. Vortex's `not` inverts the value bits while preserving
            // the validity buffer (NOT NULL = NULL), matching SQL three-valued
            // logic and DataFusion's `FilterExec`. DataFusion normalizes
            // `col = false`, `col != true`, and `NOT (a AND b)` fragments to a
            // `NotExpr` over a boolean operand, so this arm is what lets those
            // common boolean-flag filters push into the Vortex scan instead of
            // being row-evaluated above it.
            let arg = self.convert(not_expr.arg().as_ref(), schema)?;
            return Ok(not(arg));
        }

        if let Some(in_list) = df.downcast_ref::<df_expr::InListExpr>() {
            return self.convert_in_list(in_list, InListUse::Value, schema);
        }

        if let Some(dynamic_filter) = df.downcast_ref::<df_expr::DynamicFilterPhysicalExpr>() {
            let current = dynamic_filter.current()?;
            return self.convert(current.as_ref(), schema);
        }

        if let Some(scalar_fn) = df.downcast_ref::<ScalarFunctionExpr>() {
            return self.try_convert_scalar_function(scalar_fn, schema);
        }

        if let Some(case_expr) = df.downcast_ref::<df_expr::CaseExpr>() {
            return self.try_convert_case_expr(case_expr, schema);
        }

        Err(exec_datafusion_err!(
            "Couldn't convert DataFusion physical {df} expression to a vortex expression"
        ))
    }

    fn convert_predicate(&self, df: &dyn PhysicalExpr, schema: &Schema) -> DFResult<Expression> {
        // A predicate stays a predicate through `AND` and `OR`: with Kleene logic the
        // combined result is TRUE for exactly the rows it would be TRUE for if every
        // NULL operand were FALSE, so its operands may use the cheaper forms too.
        // Anything else (`NOT`, a comparison, `IS NULL`, a cast) observes the
        // difference, so below it the exact conversion applies.
        if let Some(binary_expr) = df.downcast_ref::<df_expr::BinaryExpr>()
            && matches!(binary_expr.op(), DFOperator::And | DFOperator::Or)
        {
            let left = self.convert_predicate(binary_expr.left().as_ref(), schema)?;
            let right = self.convert_predicate(binary_expr.right().as_ref(), schema)?;
            let operator = try_operator_from_df(*binary_expr.op())?;
            return Ok(binary(operator, left, right));
        }

        if let Some(in_list) = df.downcast_ref::<df_expr::InListExpr>() {
            return self.convert_in_list(in_list, InListUse::Predicate, schema);
        }

        if let Some(dynamic_filter) = df.downcast_ref::<df_expr::DynamicFilterPhysicalExpr>() {
            let current = dynamic_filter.current()?;
            return self.convert_predicate(current.as_ref(), schema);
        }

        self.convert(df, schema)
    }

    fn split_projection(
        &self,
        source_projection: ProjectionExprs,
        input_schema: &Schema,
        output_schema: &Schema,
    ) -> DFResult<ProcessedProjection> {
        let pushable = source_projection.iter().all(|projection_expr| {
            self.can_be_pushed_down(&projection_expr.expr, input_schema)
                && !contains_decimal_arithmetic(&projection_expr.expr, input_schema)
        });
        if !pushable {
            return self.no_pushdown_projection(source_projection, input_schema);
        }

        let mut scan_projection = vec![];
        let mut leftover_projection: Vec<ProjectionExpr> = vec![];

        for projection_expr in source_projection.iter() {
            scan_projection.push((
                projection_expr.alias.clone(),
                self.convert(projection_expr.expr.as_ref(), input_schema)?,
            ));
            leftover_projection.push(ProjectionExpr {
                expr: Arc::new(df_expr::Column::new_with_schema(
                    projection_expr.alias.as_str(),
                    output_schema,
                )?),
                alias: projection_expr.alias.clone(),
            });
        }

        Ok(ProcessedProjection {
            scan_projection: pack(scan_projection, Nullability::NonNullable),
            leftover_projection: leftover_projection.into(),
            pushed_down: true,
        })
    }
}

/// Whether `expr` does arithmetic over two decimal operands anywhere. `DataFusion` gives the
/// result a precision and scale of its own, and Vortex's need not match it, so a projected
/// value would change type.
fn contains_decimal_arithmetic(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    expr.exists(|node| {
        Ok(node
            .downcast_ref::<df_expr::BinaryExpr>()
            .is_some_and(|binary| {
                binary.op().is_numerical_operators()
                    && [binary.left(), binary.right()].iter().all(|operand| {
                        operand
                            .data_type(schema)
                            .is_ok_and(|data_type| is_decimal(&data_type))
                    })
            }))
    })
    .unwrap_or(true)
}

fn try_operator_from_df(value: DFOperator) -> DFResult<BinaryOperator> {
    match value {
        DFOperator::Eq => Ok(BinaryOperator::Compare(CompareOperator::Eq)),
        DFOperator::NotEq => Ok(BinaryOperator::Compare(CompareOperator::NotEq)),
        DFOperator::Lt => Ok(BinaryOperator::Compare(CompareOperator::Lt)),
        DFOperator::LtEq => Ok(BinaryOperator::Compare(CompareOperator::Lte)),
        DFOperator::Gt => Ok(BinaryOperator::Compare(CompareOperator::Gt)),
        DFOperator::GtEq => Ok(BinaryOperator::Compare(CompareOperator::Gte)),
        DFOperator::And => Ok(BinaryOperator::Boolean(BooleanOperator::And)),
        DFOperator::Or => Ok(BinaryOperator::Boolean(BooleanOperator::Or)),
        DFOperator::Plus => Ok(BinaryOperator::Numeric(NumericOperator::Add)),
        DFOperator::Minus => Ok(BinaryOperator::Numeric(NumericOperator::Sub)),
        DFOperator::Multiply => Ok(BinaryOperator::Numeric(NumericOperator::Mul)),
        DFOperator::Divide => Ok(BinaryOperator::Numeric(NumericOperator::Div)),
        DFOperator::IsDistinctFrom
        | DFOperator::IsNotDistinctFrom
        | DFOperator::RegexMatch
        | DFOperator::RegexIMatch
        | DFOperator::RegexNotMatch
        | DFOperator::RegexNotIMatch
        | DFOperator::LikeMatch
        | DFOperator::ILikeMatch
        | DFOperator::NotLikeMatch
        | DFOperator::NotILikeMatch
        | DFOperator::BitwiseAnd
        | DFOperator::BitwiseOr
        | DFOperator::BitwiseXor
        | DFOperator::BitwiseShiftRight
        | DFOperator::BitwiseShiftLeft
        | DFOperator::StringConcat
        | DFOperator::AtArrow
        | DFOperator::ArrowAt
        | DFOperator::Modulo
        | DFOperator::Arrow
        | DFOperator::LongArrow
        | DFOperator::HashArrow
        | DFOperator::HashLongArrow
        | DFOperator::AtAt
        | DFOperator::IntegerDivide
        | DFOperator::HashMinus
        | DFOperator::AtQuestion
        | DFOperator::Question
        | DFOperator::QuestionAnd
        | DFOperator::QuestionPipe
        | DFOperator::Colon => {
            tracing::debug!(operator = %value, "Can't pushdown binary_operator operator");
            Err(exec_datafusion_err!(
                "Unsupported datafusion operator {value}"
            ))
        }
    }
}

fn can_be_pushed_down_impl(df_expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    if contains_decimal_to_floating_cast(df_expr, schema) {
        tracing::debug!(%df_expr, "DataFusion expression contains decimal-to-floating cast and can't be pushed down");
        return false;
    }

    if contains_cast_vortex_cannot_evaluate(df_expr, schema) {
        tracing::debug!(%df_expr, "DataFusion expression contains a cast Vortex can't evaluate and can't be pushed down");
        return false;
    }

    if contains_an_expression_the_scan_evaluates_differently(df_expr, schema) {
        tracing::debug!(%df_expr, "DataFusion expression contains an expression the scan evaluates differently and can't be pushed down");
        return false;
    }

    let expr = df_expr;
    if let Some(binary) = expr.downcast_ref::<df_expr::BinaryExpr>() {
        can_binary_be_pushed_down(binary, schema)
    } else if let Some(col) = expr.downcast_ref::<df_expr::Column>() {
        schema
            .field_with_name(col.name())
            .is_ok_and(|field| supported_data_types(field.data_type()))
    } else if let Some(like) = expr.downcast_ref::<df_expr::LikeExpr>() {
        can_be_pushed_down_impl(like.expr(), schema)
            && can_be_pushed_down_impl(like.pattern(), schema)
    } else if let Some(lit) = expr.downcast_ref::<df_expr::Literal>() {
        supported_data_types(&lit.value().data_type())
    } else if let Some(cast_expr) = expr.downcast_ref::<df_expr::CastExpr>() {
        // CastExpr child must be an expression type that convert() can handle
        is_convertible_expr(cast_expr.expr())
    } else if let Some(is_null) = expr.downcast_ref::<df_expr::IsNullExpr>() {
        can_be_pushed_down_impl(is_null.arg(), schema)
    } else if let Some(is_not_null) = expr.downcast_ref::<df_expr::IsNotNullExpr>() {
        can_be_pushed_down_impl(is_not_null.arg(), schema)
    } else if let Some(not_expr) = expr.downcast_ref::<df_expr::NotExpr>() {
        can_be_pushed_down_impl(not_expr.arg(), schema)
    } else if let Some(in_list) = expr.downcast_ref::<df_expr::InListExpr>() {
        // `convert` builds a constant list, so every element has to be a literal: an
        // element that reads a column (`a IN (b, 4, 5)`) passes the element checks below
        // and then fails the scan.
        can_be_pushed_down_impl(in_list.expr(), schema)
            && in_list.list().iter().all(|e| {
                e.downcast_ref::<df_expr::Literal>().is_some() && can_be_pushed_down_impl(e, schema)
            })
    } else if let Some(scalar_fn) = expr.downcast_ref::<ScalarFunctionExpr>() {
        can_scalar_fn_be_pushed_down(scalar_fn, schema)
    } else if let Some(case_expr) = expr.downcast_ref::<df_expr::CaseExpr>() {
        can_case_be_pushed_down(case_expr, schema)
    } else if let Some(dynamic_filter) = expr.downcast_ref::<df_expr::DynamicFilterPhysicalExpr>() {
        match dynamic_filter.current() {
            Ok(current) => can_be_pushed_down_impl(&current, schema),
            Err(err) => {
                tracing::debug!(%err, "DataFusion dynamic filter current expression can't be read");
                false
            }
        }
    } else {
        tracing::debug!(%df_expr, "DataFusion expression can't be pushed down");
        false
    }
}

/// Checks if an expression type is one that `convert()` can handle.
/// This is less restrictive than `can_be_pushed_down` since it only checks
/// expression types, not data type support.
///
/// It is deliberately a conservative subset of `convert()`:
/// `DynamicFilterPhysicalExpr` is handled by `convert()` (via its
/// `current()` snapshot) but omitted here, because a `CAST` over a dynamic
/// filter is not a plan shape `DataFusion` produces. A conservative result
/// only forgoes a pushdown for such a (non-occurring) expression — it is never
/// incorrect.
fn is_convertible_expr(df_expr: &Arc<dyn PhysicalExpr>) -> bool {
    let expr = df_expr;

    // Expression types that convert() handles. Every wrapper convert() rewrites
    // must recurse into the children convert() will visit, and must enforce
    // convert()-specific restrictions (supported binary operators, literal-only
    // IN lists, UTF-8 get_field names, CASE with ELSE). Accepting a wrapper
    // whose child convert() cannot rewrite would let
    // `array_length(CASE WHEN upper(name) LIKE '%x%' THEN a ELSE b END)` pass
    // the pushdown gate and then fail at scan planning.
    expr.downcast_ref::<df_expr::BinaryExpr>()
        .is_some_and(|binary| {
            try_operator_from_df(*binary.op()).is_ok()
                && is_convertible_expr(binary.left())
                && is_convertible_expr(binary.right())
        })
        || expr.downcast_ref::<df_expr::Column>().is_some()
        || expr
            .downcast_ref::<df_expr::LikeExpr>()
            .is_some_and(|like| {
                is_convertible_expr(like.expr()) && is_convertible_expr(like.pattern())
            })
        || expr
            .downcast_ref::<df_expr::Literal>()
            .is_some_and(|literal| Scalar::from_df(literal.value()).is_ok())
        || expr
            .downcast_ref::<df_expr::CastExpr>()
            .is_some_and(|e| is_convertible_expr(e.expr()))
        || expr
            .downcast_ref::<df_expr::IsNullExpr>()
            .is_some_and(|e| is_convertible_expr(e.arg()))
        || expr
            .downcast_ref::<df_expr::IsNotNullExpr>()
            .is_some_and(|e| is_convertible_expr(e.arg()))
        || expr
            .downcast_ref::<df_expr::NotExpr>()
            .is_some_and(|n| is_convertible_expr(n.arg()))
        || expr
            .downcast_ref::<df_expr::InListExpr>()
            .is_some_and(is_convertible_in_list_expr)
        || expr
            .downcast_ref::<df_expr::CaseExpr>()
            .is_some_and(is_convertible_case_expr)
        || expr.downcast_ref::<ScalarFunctionExpr>().is_some_and(|sf| {
            is_convertible_get_field(sf)
                || is_convertible_array_length(sf)
                || (text_function(sf).is_some() && sf.args().iter().all(is_convertible_expr))
        })
}

/// Type-only convertibility check for `InListExpr`, matching `convert()`:
/// the haystack expression must be convertible, and every list value must be a
/// literal `Scalar::from_df` accepts. `convert()` rejects non-literal list
/// values (`Failed to cast sub-expression`), so accepting them here would break
/// the "accepted for pushdown => convertible" invariant.
fn is_convertible_in_list_expr(in_list: &df_expr::InListExpr) -> bool {
    is_convertible_expr(in_list.expr())
        && in_list.list().iter().all(|value| {
            value
                .downcast_ref::<df_expr::Literal>()
                .is_some_and(|literal| Scalar::from_df(literal.value()).is_ok())
        })
}

/// Type-only convertibility check for `get_field`, matching `convert()`:
/// the source expression must be convertible, and every field-name argument
/// must be a UTF-8 string literal.
fn is_convertible_get_field(scalar_fn: &ScalarFunctionExpr) -> bool {
    if ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(scalar_fn).is_none() {
        return false;
    }

    let Some((source, field_names)) = scalar_fn.args().split_first() else {
        return false;
    };

    is_convertible_expr(source)
        && field_names.iter().all(|field_name| {
            field_name
                .downcast_ref::<df_expr::Literal>()
                .and_then(|literal| literal.value().try_as_str().flatten())
                .is_some()
        })
}

/// Type-only convertibility check for a `CASE` expression, mirroring
/// [`DefaultExpressionConvertor::try_convert_case_expr`]: the expression must
/// have an `ELSE` branch (Vortex cannot represent a `CASE` without one, and
/// `convert` returns an error for it) and every sub-expression — the optional
/// base, each `WHEN`/`THEN`, and the `ELSE` — must itself be convertible.
/// `try_convert_case_expr` always converts the `ELSE` branch, so accepting a
/// `CASE` whose `ELSE` holds an unsupported expression would break the
/// "accepted for pushdown => convertible" invariant and fail at scan time.
/// Without this, a `CAST(CASE ... END)` over a non-elided type-changing cast
/// (e.g. `CAST(CASE ... END AS DOUBLE)`) is left in a `FilterExec` above the
/// scan even though `convert` could push it.
fn is_convertible_case_expr(case_expr: &df_expr::CaseExpr) -> bool {
    case_expr.else_expr().is_some_and(is_convertible_expr)
        && case_expr.expr().is_none_or(is_convertible_expr)
        && case_expr
            .when_then_expr()
            .iter()
            .all(|(when_expr, then_expr)| {
                is_convertible_expr(when_expr) && is_convertible_expr(then_expr)
            })
}

fn can_binary_be_pushed_down(binary: &df_expr::BinaryExpr, schema: &Schema) -> bool {
    let is_op_supported = try_operator_from_df(*binary.op()).is_ok();
    is_op_supported
        && !compares_two_float_expressions(*binary.op(), binary.left(), binary.right(), schema)
        && arithmetic_operands_share_a_type(binary, schema)
        && can_be_pushed_down_impl(binary.left(), schema)
        && can_be_pushed_down_impl(binary.right(), schema)
}

/// Whether an arithmetic expression's operands have one type, which Vortex arithmetic
/// requires. `DataFusion` multiplies a `DECIMAL(15, 2)` by a `DECIMAL(10, 0)` (or by the
/// literal `2`, typed `DECIMAL(20, 0)`) without casting either, and Vortex refuses to bind
/// that, which fails the scan rather than the predicate.
fn arithmetic_operands_share_a_type(binary: &df_expr::BinaryExpr, schema: &Schema) -> bool {
    if !binary.op().is_numerical_operators() {
        return true;
    }
    match (
        binary.left().data_type(schema),
        binary.right().data_type(schema),
    ) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

/// Whether `left op right` compares two floating-point operands neither of
/// which is a literal. Vortex orders `-0.0` below `0.0` and `DataFusion` holds
/// them equal, and with no literal to spell both zeros out (see
/// `compare_with_float_zero`), such a comparison is left to `DataFusion`.
fn compares_two_float_expressions(
    op: DFOperator,
    left: &Arc<dyn PhysicalExpr>,
    right: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> bool {
    matches!(
        op,
        DFOperator::Eq
            | DFOperator::NotEq
            | DFOperator::Lt
            | DFOperator::LtEq
            | DFOperator::Gt
            | DFOperator::GtEq
    ) && left.downcast_ref::<df_expr::Literal>().is_none()
        && right.downcast_ref::<df_expr::Literal>().is_none()
        && [left, right].iter().any(|operand| {
            operand
                .data_type(schema)
                .is_ok_and(|data_type| is_float(&data_type))
        })
}

fn is_float(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, value) => is_float(value),
        other => other.is_floating(),
    }
}

/// Whether `expr` is a literal `0.0` or `-0.0` of a floating-point type.
fn is_float_zero_literal(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<df_expr::Literal>()
        .is_some_and(|literal| float_zeros_of(literal.value()).is_some())
}

/// Both zeros of `value`'s type, negative first, when `value` is a
/// floating-point zero.
fn float_zeros_of(value: &ScalarValue) -> Option<(ScalarValue, ScalarValue)> {
    match value {
        ScalarValue::Float16(Some(v)) if *v == f16::ZERO => Some((
            ScalarValue::Float16(Some(f16::NEG_ZERO)),
            ScalarValue::Float16(Some(f16::ZERO)),
        )),
        ScalarValue::Float32(Some(v)) if *v == 0.0 => Some((
            ScalarValue::Float32(Some(-0.0)),
            ScalarValue::Float32(Some(0.0)),
        )),
        ScalarValue::Float64(Some(v)) if *v == 0.0 => Some((
            ScalarValue::Float64(Some(-0.0)),
            ScalarValue::Float64(Some(0.0)),
        )),
        ScalarValue::Dictionary(key, value) => float_zeros_of(value).map(|(negative, positive)| {
            (
                ScalarValue::Dictionary(key.clone(), Box::new(negative)),
                ScalarValue::Dictionary(key.clone(), Box::new(positive)),
            )
        }),
        _ => None,
    }
}

/// Both zeros of a floating-point zero literal's type as Vortex scalars,
/// negative first; `None` when `expr` is no such literal.
fn float_zeros(expr: &Arc<dyn PhysicalExpr>) -> DFResult<Option<(Scalar, Scalar)>> {
    let Some((negative, positive)) = expr
        .downcast_ref::<df_expr::Literal>()
        .and_then(|literal| float_zeros_of(literal.value()))
    else {
        return Ok(None);
    };
    let to_scalar = |value: &ScalarValue| {
        Scalar::from_df(value)
            .map_err(|e| exec_datafusion_err!("Failed to convert literal to a Vortex scalar: {e}"))
    };
    Ok(Some((to_scalar(&negative)?, to_scalar(&positive)?)))
}

fn contains_decimal_to_floating_cast(df_expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    let expr = df_expr;

    if let Some(cast) = expr.downcast_ref::<df_expr::CastExpr>() {
        let casts_to_floating = matches!(cast.cast_type(), DataType::Float32 | DataType::Float64);
        if casts_to_floating {
            let casts_from_decimal = cast
                .expr()
                .data_type(schema)
                .map_or(true, |data_type| is_decimal(&data_type));

            if casts_from_decimal {
                return true;
            }
        }
    }

    if let Some(dynamic_filter) = expr.downcast_ref::<df_expr::DynamicFilterPhysicalExpr>()
        && let Ok(current) = dynamic_filter.current()
        && contains_decimal_to_floating_cast(&current, schema)
    {
        return true;
    }

    df_expr
        .children()
        .into_iter()
        .any(|child| contains_decimal_to_floating_cast(child, schema))
}

/// Whether `df_expr` holds, anywhere, an expression the scan evaluates differently from
/// `DataFusion`: arithmetic over operands of different types, a comparison of two float
/// expressions, or a `CASE` with a branch `DataFusion` runs on some rows only and that can
/// fail. The arms of [`can_be_pushed_down_impl`] check these on the expressions they recurse
/// into, but the expression under a cast, and the argument of `array_length`, are checked only
/// for being convertible, so the whole tree is searched here. Without it
/// `CAST(CASE WHEN b <> 0 THEN 12 / b ELSE 0 END AS DOUBLE) = 6` reached the scan, which
/// evaluates every branch and divides by zero, and `CAST(f = g AS INT) = 1` dropped the rows
/// where `f` and `g` hold `-0.0` and `0.0`.
fn contains_an_expression_the_scan_evaluates_differently(
    df_expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> bool {
    // The structural check under CAST and array_length has no schema. Check
    // types here too, before accepting a binary argument as a UTF-8 string.
    if let Some(call) = df_expr.downcast_ref::<ScalarFunctionExpr>()
        && text_function(call).is_some()
        && !has_text_arguments(call, schema)
    {
        return true;
    }

    if let Some(binary) = df_expr.downcast_ref::<df_expr::BinaryExpr>()
        && (!arithmetic_operands_share_a_type(binary, schema)
            || compares_two_float_expressions(*binary.op(), binary.left(), binary.right(), schema))
    {
        return true;
    }

    if let Some(case_expr) = df_expr.downcast_ref::<df_expr::CaseExpr>()
        && case_has_a_conditional_branch_that_can_fail(case_expr, schema)
    {
        return true;
    }

    if let Some(dynamic_filter) = df_expr.downcast_ref::<df_expr::DynamicFilterPhysicalExpr>()
        && let Ok(current) = dynamic_filter.current()
        && contains_an_expression_the_scan_evaluates_differently(&current, schema)
    {
        return true;
    }

    df_expr
        .children()
        .into_iter()
        .any(|child| contains_an_expression_the_scan_evaluates_differently(child, schema))
}

enum TemporalCast {
    Identity,
    Storage,
    Midnight(TimeUnit),
}

fn temporal_cast(cast: &df_expr::CastExpr, source: &DataType) -> Option<TemporalCast> {
    use arrow_schema::TimeUnit as ArrowUnit;
    let unit = |unit: &ArrowUnit| match unit {
        ArrowUnit::Second => TimeUnit::Seconds,
        ArrowUnit::Millisecond => TimeUnit::Milliseconds,
        ArrowUnit::Microsecond => TimeUnit::Microseconds,
        ArrowUnit::Nanosecond => TimeUnit::Nanoseconds,
    };
    match (source, cast.cast_type()) {
        (from, to) if from == to => Some(TemporalCast::Identity),
        (DataType::Date32 | DataType::Time32(_), DataType::Int32)
        | (DataType::Timestamp(..) | DataType::Date64 | DataType::Time64(_), DataType::Int64) =>
            Some(TemporalCast::Storage),
        (DataType::Date32, DataType::Timestamp(to, None)) => Some(TemporalCast::Midnight(unit(to))),
        // Arrow preserves sub-day milliseconds. A column's extrema cannot prove every row is midnight.
        (DataType::Date64, DataType::Timestamp(to, None))
            if cast.expr().downcast_ref::<df_expr::Literal>().is_some_and(|literal|
                matches!(literal.value(), ScalarValue::Date64(Some(ms)) if ms % 86_400_000 == 0)) =>
            Some(TemporalCast::Midnight(unit(to))),
        _ => None,
    }
}

pub(crate) fn date_at_midnight(date: Expression, unit: TimeUnit) -> Expression {
    let midnight = Scalar::extension::<Time>(TimeUnit::Seconds, Scalar::from(0i32));
    date_at_time(date, lit(midnight), unit)
}

/// Whether `df_expr` holds a cast Vortex can't evaluate.
///
/// A static filter rarely carries a cast, because `DataFusion` unwraps it into the
/// literal. A join's dynamic filter on a coerced key does, and so does a `TopK` filter
/// pushed through a view's `CAST`.
fn contains_cast_vortex_cannot_evaluate(df_expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    if let Some(cast) = df_expr.downcast_ref::<df_expr::CastExpr>() {
        let evaluable = cast.expr().data_type(schema).is_ok_and(|source| {
            if source.is_temporal() {
                temporal_cast(cast, &source).is_some()
            } else {
                vortex_evaluates_cast(&source, cast.cast_type())
            }
        });
        if !evaluable {
            return true;
        }
    }

    if let Some(dynamic_filter) = df_expr.downcast_ref::<df_expr::DynamicFilterPhysicalExpr>()
        && let Ok(current) = dynamic_filter.current()
        && contains_cast_vortex_cannot_evaluate(&current, schema)
    {
        return true;
    }

    df_expr
        .children()
        .into_iter()
        .any(|child| contains_cast_vortex_cannot_evaluate(child, schema))
}

/// Whether Vortex casts a `source` value to `target`.
///
/// A pushed-down cast runs in the scan twice: on a column's rows, and on the min/max
/// statistics that prune zones. Each path has its own Vortex kernels, and a pair that
/// either lacks fails the query, so both are tried on one value of `source`. The answer
/// depends only on the two types, so it is computed once per pair.
fn vortex_evaluates_cast(source: &DataType, target: &DataType) -> bool {
    static EVALUATES: LazyLock<DashMap<(DataType, DataType), bool>> =
        LazyLock::new(DashMap::default);

    if let Some(evaluates) = EVALUATES.get(&(source.clone(), target.clone())) {
        return *evaluates;
    }
    let evaluates =
        probe_vortex_cast(source, target) && vortex_casts_extremes_like_arrow(source, target);
    EVALUATES.insert((source.clone(), target.clone()), evaluates);
    evaluates
}

fn probe_vortex_cast(source: &DataType, target: &DataType) -> bool {
    use DataType::{FixedSizeBinary, FixedSizeList, LargeList, List, Map, Struct};
    let field_cast = |from: &Field, to: &Field| {
        (to.is_nullable() || !from.is_nullable())
            && !(is_decimal(from.data_type()) && to.data_type().is_floating())
            && vortex_evaluates_cast(from.data_type(), to.data_type())
    };
    // A nested cast uses the generic kernel for each child, never a named temporal function.
    match (source, target) {
        (from, to) if from == to => return true,
        (FixedSizeBinary(_), _) | (_, FixedSizeBinary(_)) => return false,
        (from, to) if from.is_temporal() || to.is_temporal() => return false,
        (List(from) | LargeList(from), List(to) | LargeList(to)) => return field_cast(from, to),
        (FixedSizeList(from, n), FixedSizeList(to, m)) => return n == m && field_cast(from, to),
        (Map(from, sorted), Map(to, target_sorted)) => {
            return sorted == target_sorted && field_cast(from, to);
        }
        (Struct(from), Struct(to)) => {
            // The file adapter matches fields by name and fills missing nullable fields with NULL.
            return to.iter().all(|target_field| {
                from.find(target_field.name()).map_or_else(
                    || target_field.is_nullable(),
                    |(_, source_field)| field_cast(source_field, target_field),
                )
            });
        }
        (from, to) if from.is_nested() || to.is_nested() => return false,
        _ => {}
    }
    let arrow = CONVERSION_SESSION.arrow();
    let (Ok(source), Ok(target)) = (
        arrow.from_arrow_datatype(source, Nullability::Nullable),
        arrow.from_arrow_datatype(target, Nullability::Nullable),
    ) else {
        return false;
    };
    let value = match &source {
        DType::Null => Scalar::null(DType::Null),
        // One unit in the last place, so a cast that drops fractional digits has to round.
        DType::Decimal(decimal, nullability) => {
            Scalar::decimal(DecimalValue::I128(1), *decimal, *nullability)
        }
        DType::Bool(_)
        | DType::Primitive(..)
        | DType::Utf8(_)
        | DType::Binary(_)
        | DType::Extension(_) => Scalar::zero_value(&source),
        _ => return false,
    };

    if value.cast(&target).is_err() {
        return false;
    }

    let mut ctx = CONVERSION_SESSION.create_execution_ctx();
    ConstantArray::new(value, 1)
        .into_array()
        .execute::<Canonical>(&mut ctx)
        .and_then(|rows| rows.into_array().cast(target))
        .and_then(|cast| cast.execute::<Canonical>(&mut ctx))
        .is_ok()
}

/// Whether a `CASE` has a branch that `DataFusion` evaluates on some rows only and that can
/// fail.
///
/// `DataFusion` evaluates the first `WHEN` on every row, each `THEN` only on the rows its
/// `WHEN` selected, and each later `WHEN` and the `ELSE` only on the rows no earlier `WHEN`
/// did, so `CASE WHEN b <> 0 THEN 12 / b ELSE 0 END` never divides by zero. Vortex evaluates
/// every branch on every row, and fails the scan on the row the guard was written for. Such
/// a `CASE` stays above the scan.
fn case_has_a_conditional_branch_that_can_fail(
    case_expr: &df_expr::CaseExpr,
    schema: &Schema,
) -> bool {
    let when_then = case_expr.when_then_expr();
    let later_whens = when_then.iter().skip(1).map(|(when_expr, _)| when_expr);
    let thens = when_then.iter().map(|(_, then_expr)| then_expr);
    later_whens
        .chain(thens)
        .chain(case_expr.else_expr())
        .any(|branch| can_fail(branch, schema))
}

/// An unselected branch can still overflow on arithmetic, or on a date outside the timestamp range.
fn can_fail(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    expr.exists(|node| {
        if let Some(cast) = node.downcast_ref::<df_expr::CastExpr>() {
            return Ok(matches!(
                temporal_cast(cast, &cast.expr().data_type(schema)?),
                Some(TemporalCast::Midnight(
                    TimeUnit::Microseconds | TimeUnit::Nanoseconds
                ))
            ));
        }
        Ok(node
            .downcast_ref::<df_expr::BinaryExpr>()
            .is_some_and(|binary| {
                binary.op().is_numerical_operators()
                    && binary
                        .data_type(schema)
                        .is_ok_and(|data_type| data_type.is_integer() || is_decimal(&data_type))
            }))
    })
    .unwrap_or(true)
}

/// Whether Vortex casts the extreme values of `source` to `target` the way Arrow does.
///
/// Arrow's cast is the one `DataFusion` runs when a filter stays above the scan, so a
/// pushed-down cast has to give the same value for every value of the source type. A cast
/// Arrow refuses for some value, such as one out of the target's range, stays above the scan
/// even when Vortex refuses it too: Vortex may answer a comparison through the cast without
/// casting the value (`CAST(d AS BIGINT) > 0` over a `DECIMAL(19, 0)` of `10^19 - 1`
/// returned the row where `DataFusion` fails the query), so only a cast that cannot fail is
/// safe to push. Each extreme, and zero, is cast on its own, so one value's failure does not
/// hide another's answer. A non-numeric source type has no extremes to try and keeps the
/// answer [`probe_vortex_cast`] gives; a numeric one without them stays above the scan.
fn vortex_casts_extremes_like_arrow(source: &DataType, target: &DataType) -> bool {
    let Some(values) = extreme_values(source) else {
        return !source.is_numeric();
    };
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let field = Field::new("value", target.clone(), true);
    (0..values.len()).all(|index| {
        let value = values.slice(index, 1);
        let arrow = cast_with_options(&value, target, &options);
        let vortex = vortex_cast(&value, target, &field);
        match (arrow, vortex) {
            (Ok(arrow), Ok(vortex)) => arrow.as_ref() == vortex.as_ref(),
            _ => false,
        }
    })
}

/// Cast `value` to `target` in Vortex and export the result to Arrow as `field`.
fn vortex_cast(
    value: &ArrowArrayRef,
    target: &DataType,
    field: &Field,
) -> VortexResult<ArrowArrayRef> {
    let array = CONVERSION_SESSION
        .arrow()
        .from_arrow_array(Arc::clone(value), true)?;
    let target_dtype = CONVERSION_SESSION
        .arrow()
        .from_arrow_datatype(target, Nullability::Nullable)?;
    let mut ctx = CONVERSION_SESSION.create_execution_ctx();
    let cast = array
        .cast(target_dtype)?
        .execute::<Canonical>(&mut ctx)?
        .into_array();
    cast.execute_arrow(Some(field), &mut ctx)
}

/// The smallest and largest values of `source`, and zero, for the types whose casts can
/// overflow or lose a value.
fn extreme_values(source: &DataType) -> Option<ArrowArrayRef> {
    Some(match source {
        DataType::Boolean => Arc::new(BooleanArray::from(vec![false, true])),
        DataType::Int8 => Arc::new(Int8Array::from(vec![i8::MIN, 0, i8::MAX])),
        DataType::Int16 => Arc::new(Int16Array::from(vec![i16::MIN, 0, i16::MAX])),
        DataType::Int32 => Arc::new(Int32Array::from(vec![i32::MIN, 0, i32::MAX])),
        DataType::Int64 => Arc::new(Int64Array::from(vec![i64::MIN, 0, i64::MAX])),
        DataType::UInt8 => Arc::new(UInt8Array::from(vec![0, u8::MAX])),
        DataType::UInt16 => Arc::new(UInt16Array::from(vec![0, u16::MAX])),
        DataType::UInt32 => Arc::new(UInt32Array::from(vec![0, u32::MAX])),
        DataType::UInt64 => Arc::new(UInt64Array::from(vec![0, u64::MAX])),
        DataType::Float16 => Arc::new(Float16Array::from(vec![
            f16::MIN,
            f16::from_f32(0.0),
            f16::MAX,
        ])),
        DataType::Float32 => Arc::new(Float32Array::from(vec![f32::MIN, 0.0, f32::MAX])),
        DataType::Float64 => Arc::new(Float64Array::from(vec![f64::MIN, 0.0, f64::MAX])),
        DataType::Decimal32(precision, scale) => {
            let largest = 10_i32.checked_pow(u32::from(*precision))?.checked_sub(1)?;
            Arc::new(
                Decimal32Array::from(vec![-largest, 0, largest])
                    .with_precision_and_scale(*precision, *scale)
                    .ok()?,
            )
        }
        DataType::Decimal64(precision, scale) => {
            let largest = 10_i64.checked_pow(u32::from(*precision))?.checked_sub(1)?;
            Arc::new(
                Decimal64Array::from(vec![-largest, 0, largest])
                    .with_precision_and_scale(*precision, *scale)
                    .ok()?,
            )
        }
        DataType::Decimal128(precision, scale) => {
            let largest = 10_i128.checked_pow(u32::from(*precision))?.checked_sub(1)?;
            Arc::new(
                Decimal128Array::from(vec![-largest, 0, largest])
                    .with_precision_and_scale(*precision, *scale)
                    .ok()?,
            )
        }
        DataType::Decimal256(precision, scale) => {
            let largest = i256::from_i128(10)
                .checked_pow(u32::from(*precision))?
                .checked_sub(i256::ONE)?;
            Arc::new(
                Decimal256Array::from(vec![largest.wrapping_neg(), i256::ZERO, largest])
                    .with_precision_and_scale(*precision, *scale)
                    .ok()?,
            )
        }
        _ => return None,
    })
}

fn can_case_be_pushed_down(case_expr: &df_expr::CaseExpr, schema: &Schema) -> bool {
    !case_has_a_conditional_branch_that_can_fail(case_expr, schema)
        && case_expr
            .expr()
            .is_none_or(|base_expr| can_be_pushed_down_impl(base_expr, schema))
        && case_expr
            .when_then_expr()
            .iter()
            .all(|(when_expr, then_expr)| {
                can_be_pushed_down_impl(when_expr, schema)
                    && can_be_pushed_down_impl(then_expr, schema)
            })
        && case_expr
            .else_expr()
            .is_some_and(|else_expr| can_be_pushed_down_impl(else_expr, schema))
}

fn supported_data_types(dt: &DataType) -> bool {
    use DataType::{
        Binary, BinaryView, Boolean, Date32, Date64, Dictionary, LargeBinary, LargeUtf8, Time32,
        Time64, Timestamp, Utf8, Utf8View,
    };

    // For dictionary types, check if the value type is supported.
    if let Dictionary(_, value_type) = dt {
        return supported_data_types(value_type.as_ref());
    }

    let is_supported = dt.is_null()
        || dt.is_numeric()
        || matches!(
            dt,
            Boolean
                | Utf8
                | LargeUtf8
                | Utf8View
                | Binary
                | LargeBinary
                | BinaryView
                | Date32
                | Date64
                | Timestamp(_, _)
                | Time32(_)
                | Time64(_)
        );

    if !is_supported {
        tracing::debug!("DataFusion data type {dt:?} is not supported");
    }

    is_supported
}

fn narrow_position(position: Expression, input: &DataType, nullable: bool) -> Expression {
    // Utf8 offsets bound every position to i32. A single Utf8View can be
    // longer. DataFusion's conversion to i32 returns NULL on overflow.
    if *input == DataType::Utf8 {
        return cast(position, DType::Primitive(PType::I32, nullable.into()));
    }
    let fits = vortex::expr::lt_eq(position.clone(), lit(i64::from(i32::MAX)));
    cast(
        vortex::expr::case_when_no_else(fits, position),
        DType::Primitive(PType::I32, Nullability::Nullable),
    )
}

/// The same argument shapes must convert both directly and under a cast or CASE.
enum TextFunction<'a> {
    Lower(&'a Arc<dyn PhysicalExpr>),
    Strpos(&'a Arc<dyn PhysicalExpr>, &'a Arc<dyn PhysicalExpr>),
    Contains(&'a Arc<dyn PhysicalExpr>, &'a str),
    EndsWith(&'a Arc<dyn PhysicalExpr>, &'a str),
    Coalesce(&'a Arc<dyn PhysicalExpr>, &'a str),
}

fn text_function(call: &ScalarFunctionExpr) -> Option<TextFunction<'_>> {
    let udf = call.fun().inner();
    match call.args() {
        [input] if udf.is::<LowerFunc>() => Some(TextFunction::Lower(input)),
        [input, needle]
            if udf.is::<StrposFunc>()
                && matches!(call.return_type(), DataType::Int32 | DataType::Int64) =>
        {
            Some(TextFunction::Strpos(input, needle))
        }
        [input, literal] => {
            let value = literal
                .downcast_ref::<df_expr::Literal>()?
                .value()
                .try_as_str()??;
            if udf.is::<ContainsFunc>() {
                Some(TextFunction::Contains(input, value))
            } else if udf.is::<EndsWithFunc>() {
                Some(TextFunction::EndsWith(input, value))
            } else if udf.is::<CoalesceFunc>() {
                // SQL normally becomes CASE. A physical call can also arrive unsimplified.
                Some(TextFunction::Coalesce(input, value))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn has_text_arguments(call: &ScalarFunctionExpr, schema: &Schema) -> bool {
    call.args().iter().all(|arg| {
        arg.data_type(schema).is_ok_and(|ty| {
            ty.is_string() || matches!(ty, DataType::Dictionary(_, values) if values.is_string())
        })
        // Vortex stores a labeled column (`arrow.json`) as its own type, which these functions reject.
        && collect_columns(arg).iter().all(|column| {
            schema
                .field_with_name(column.name())
                .is_ok_and(|field| field.extension_type_name().is_none())
        })
    })
}

fn can_scalar_fn_be_pushed_down(scalar_fn: &ScalarFunctionExpr, schema: &Schema) -> bool {
    if ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(scalar_fn).is_some()
        || text_function(scalar_fn).is_some()
    {
        return scalar_fn
            .args()
            .iter()
            .all(|arg| can_be_pushed_down_impl(arg, schema));
    }

    ScalarFunctionExpr::try_downcast_func::<ArrayLength>(scalar_fn)
        .is_some_and(|array_length| can_array_length_be_pushed_down(array_length, schema))
}

fn can_array_length_be_pushed_down(scalar_fn: &ScalarFunctionExpr, schema: &Schema) -> bool {
    let Some(input) = array_length_input(scalar_fn) else {
        return false;
    };

    // The argument must resolve to a list type. We gate on the resolved data type rather than
    // `can_be_pushed_down_impl`, since list columns are intentionally rejected there. We still
    // require the argument to be a convertible expression (e.g. a column or struct field access).
    input.data_type(schema).as_ref().is_ok_and(|data_type| {
        matches!(
            data_type,
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)
        )
    }) && is_convertible_expr(input)
}

/// `true` when `convert()` can rewrite this `array_length` call to Vortex `list_length`.
/// Higher-dimension forms (`array_length(arr, n)` with `n != 1`) must be declined so a
/// `CAST(array_length(arr, 2) ...)` is not accepted for pushdown and then fail at scan time.
fn is_convertible_array_length(scalar_fn: &ScalarFunctionExpr) -> bool {
    ScalarFunctionExpr::try_downcast_func::<ArrayLength>(scalar_fn)
        .and_then(array_length_input)
        .is_some_and(is_convertible_expr)
}

/// Returns the list argument of an `array_length` call if the call is a form we can rewrite to
/// `list_length`: either the single-argument form `array_length(arr)`, or the two-argument form
/// with an explicit first dimension `array_length(arr, 1)`, which is equivalent. Higher
/// dimensions recurse into nested lists and are not supported.
fn array_length_input(scalar_fn: &ScalarFunctionExpr) -> Option<&Arc<dyn PhysicalExpr>> {
    match scalar_fn.args() {
        [input] => Some(input),
        [input, dimension] if is_dimension_one(dimension) => Some(input),
        _ => None,
    }
}

/// Returns true if `expr` is an `Int64` literal equal to 1. `DataFusion` coerces the `array_length`
/// dimension argument to `Int64`, so that is the only form we need to recognize; any other literal
/// simply isn't pushed down.
fn is_dimension_one(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<df_expr::Literal>()
        .is_some_and(|literal| matches!(literal.value(), ScalarValue::Int64(Some(1))))
}

// TODO(adam): Replace with `DataType::is_decimal` once its released.
fn is_decimal(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use arrow_schema::TimeUnit as ArrowTimeUnit;
    use datafusion_common::ScalarValue;
    use datafusion_common::config::ConfigOptions;
    use datafusion_expr::Operator as DFOperator;
    use datafusion_expr::ScalarUDF;
    use datafusion_physical_expr::PhysicalExpr;
    use datafusion_physical_plan::expressions as df_expr;
    use insta::assert_snapshot;
    use rstest::rstest;
    use vortex::VortexSessionDefault;
    use vortex::dtype::StructFields;
    use vortex::session::VortexSession;

    use super::*;
    use crate::common_tests::TestSessionContext;

    #[rstest::fixture]
    fn test_schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
            Field::new("active", DataType::Boolean, false),
            Field::new(
                "created_at",
                DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                true,
            ),
            Field::new(
                "unsupported_list",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
        ])
    }

    fn array_length_expr(
        args: Vec<Arc<dyn PhysicalExpr>>,
        schema: &Schema,
    ) -> Arc<dyn PhysicalExpr> {
        Arc::new(
            ScalarFunctionExpr::try_new(
                Arc::new(ScalarUDF::from(ArrayLength::new())),
                args,
                schema,
                Arc::new(ConfigOptions::new()),
            )
            .expect("array_length expression should be valid"),
        )
    }

    #[rstest]
    fn text_filters_view_position_overflow_is_null(
        #[values(true, false)] nullable: bool,
    ) -> anyhow::Result<()> {
        use vortex::expr::ArrayExprExt;
        // Model the output of strpos without allocating a multi-gigabyte string.
        let max = i64::from(i32::MAX);
        let mut values = vec![Some(max), Some(max + 1)];
        if nullable {
            values.push(None);
        }
        let positions = Arc::new(Int64Array::from(values)) as ArrowArrayRef;
        let expected = datafusion_common::arrow::compute::cast(&positions, &DataType::Int32)?;
        let session = VortexSession::default();
        let actual = session
            .arrow()
            .from_arrow_array(positions, nullable)?
            .apply(&narrow_position(root(), &DataType::Utf8View, nullable))?
            .execute_arrow(None, &mut session.create_execution_ctx())?;
        assert_eq!(actual.as_ref(), expected.as_ref());
        Ok(())
    }

    #[test]
    fn text_filters_unsimplified_coalesce() -> anyhow::Result<()> {
        use datafusion_common::arrow::array::{RecordBatch, StringArray};
        use vortex::expr::ArrayExprExt;
        let batch = RecordBatch::try_from_iter([(
            "Body",
            Arc::new(StringArray::from(vec![None, Some(""), Some("X")])) as ArrowArrayRef,
        )])?;
        let schema = batch.schema();
        let call = Arc::new(ScalarFunctionExpr::try_new(
            datafusion_functions::core::coalesce(),
            vec![df_expr::col("Body", &schema)?, df_expr::lit("fallback")],
            &schema,
            Arc::new(ConfigOptions::new()),
        )?) as Arc<dyn PhysicalExpr>;
        let expected = call.evaluate(&batch)?.into_array(batch.num_rows())?;
        let converter = DefaultExpressionConvertor::default();
        assert!(converter.can_be_pushed_down(&call, &schema));
        let expr = converter.convert(call.as_ref(), &schema)?;
        let session = VortexSession::default();
        let actual = session
            .arrow()
            .from_arrow_record_batch(batch, &schema)?
            .apply(&expr)?;
        assert_eq!(actual.dtype(), &DType::Utf8(Nullability::NonNullable));
        let field = call.return_field(&schema)?;
        let values = actual.execute_arrow(Some(&field), &mut session.create_execution_ctx())?;
        assert_eq!(values.as_ref(), expected.as_ref());
        Ok(())
    }

    fn upper_name_expr(schema: &Schema) -> Arc<dyn PhysicalExpr> {
        let name = Arc::new(df_expr::Column::new("name", 1)) as Arc<dyn PhysicalExpr>;
        Arc::new(
            ScalarFunctionExpr::try_new(
                datafusion_functions::string::upper(),
                vec![name],
                schema,
                Arc::new(ConfigOptions::new()),
            )
            .expect("upper(name) expression should be valid"),
        )
    }

    fn like_pattern(expr: Arc<dyn PhysicalExpr>, pattern: &str) -> Arc<dyn PhysicalExpr> {
        let pattern = Arc::new(df_expr::Literal::new(ScalarValue::Utf8(Some(
            pattern.to_string(),
        )))) as Arc<dyn PhysicalExpr>;
        Arc::new(df_expr::LikeExpr::new(false, false, expr, pattern))
    }

    #[test]
    fn test_make_vortex_predicate_empty() {
        let expr_convertor = DefaultExpressionConvertor::default();
        let result = make_vortex_predicate(&expr_convertor, &[], &test_schema())
            .expect("empty predicate conversion should succeed");
        assert!(result.is_none());
    }

    #[test]
    fn test_make_vortex_predicate_single() {
        let expr_convertor = DefaultExpressionConvertor::default();
        let col_expr = Arc::new(df_expr::Column::new("test", 0)) as Arc<dyn PhysicalExpr>;
        let result = make_vortex_predicate(&expr_convertor, &[col_expr], &test_schema())
            .expect("single predicate conversion should succeed")
            .expect("a non-empty conjunction converts to an expression");
        // A lone predicate is the converted column itself, not wrapped in a conjunction.
        assert_eq!(result.to_string(), get_item("test", root()).to_string());
    }

    #[test]
    fn test_make_vortex_predicate_multiple() {
        let expr_convertor = DefaultExpressionConvertor::default();
        let col1 = Arc::new(df_expr::Column::new("col1", 0)) as Arc<dyn PhysicalExpr>;
        let col2 = Arc::new(df_expr::Column::new("col2", 1)) as Arc<dyn PhysicalExpr>;
        let result = make_vortex_predicate(&expr_convertor, &[col1, col2], &test_schema())
            .expect("multiple predicate conversion should succeed")
            .expect("a non-empty conjunction converts to an expression");
        // Every predicate filters the scan, so the result is the AND of both columns.
        assert_eq!(
            result.to_string(),
            vortex::expr::and(get_item("col1", root()), get_item("col2", root())).to_string()
        );
    }

    #[rstest]
    #[case::eq(DFOperator::Eq, BinaryOperator::Compare(CompareOperator::Eq))]
    #[case::not_eq(DFOperator::NotEq, BinaryOperator::Compare(CompareOperator::NotEq))]
    #[case::lt(DFOperator::Lt, BinaryOperator::Compare(CompareOperator::Lt))]
    #[case::lte(DFOperator::LtEq, BinaryOperator::Compare(CompareOperator::Lte))]
    #[case::gt(DFOperator::Gt, BinaryOperator::Compare(CompareOperator::Gt))]
    #[case::gte(DFOperator::GtEq, BinaryOperator::Compare(CompareOperator::Gte))]
    #[case::and(DFOperator::And, BinaryOperator::Boolean(BooleanOperator::And))]
    #[case::or(DFOperator::Or, BinaryOperator::Boolean(BooleanOperator::Or))]
    #[case::plus(DFOperator::Plus, BinaryOperator::Numeric(NumericOperator::Add))]
    #[case::minus(DFOperator::Minus, BinaryOperator::Numeric(NumericOperator::Sub))]
    #[case::multiply(DFOperator::Multiply, BinaryOperator::Numeric(NumericOperator::Mul))]
    #[case::divide(DFOperator::Divide, BinaryOperator::Numeric(NumericOperator::Div))]
    fn test_operator_conversion_supported(
        #[case] df_op: DFOperator,
        #[case] expected_vortex_op: BinaryOperator,
    ) {
        let result = try_operator_from_df(df_op).expect("supported operator converts");
        assert_eq!(result, expected_vortex_op);
    }

    #[rstest]
    #[case::modulo(DFOperator::Modulo)]
    #[case::bitwise_and(DFOperator::BitwiseAnd)]
    #[case::regex_match(DFOperator::RegexMatch)]
    #[case::like_match(DFOperator::LikeMatch)]
    fn test_operator_conversion_unsupported(#[case] df_op: DFOperator) {
        let result = try_operator_from_df(df_op);
        assert!(result.is_err());
        assert!(
            result
                .expect_err("unsupported operator should fail to convert")
                .to_string()
                .contains("Unsupported datafusion operator")
        );
    }

    #[test]
    fn test_expr_from_df_column() {
        let col_expr = df_expr::Column::new("test_column", 0);
        let result = DefaultExpressionConvertor::default()
            .convert(&col_expr, &test_schema())
            .expect("column expression should convert");

        assert_snapshot!("expr_from_df_column", result.display_tree().to_string());
    }

    #[test]
    fn test_expr_from_df_literal() {
        let literal_expr = df_expr::Literal::new(ScalarValue::Int32(Some(42)));
        let result = DefaultExpressionConvertor::default()
            .convert(&literal_expr, &test_schema())
            .expect("literal expression should convert");

        assert_snapshot!("expr_from_df_literal", result.display_tree().to_string());
    }

    #[test]
    fn test_expr_from_df_binary() {
        let left = Arc::new(df_expr::Column::new("left", 0)) as Arc<dyn PhysicalExpr>;
        let right =
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(42)))) as Arc<dyn PhysicalExpr>;
        let binary_expr = df_expr::BinaryExpr::new(left, DFOperator::Eq, right);

        let result = DefaultExpressionConvertor::default()
            .convert(&binary_expr, &test_schema())
            .expect("binary expression should convert");

        assert_snapshot!("expr_from_df_binary", result.display_tree().to_string());
    }

    #[test]
    fn test_expr_from_dynamic_filter_in_list_uses_current_expression() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
        let column = Arc::new(df_expr::Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let values = vec![
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(3)))) as Arc<dyn PhysicalExpr>,
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(7)))) as Arc<dyn PhysicalExpr>,
        ];
        let in_list = Arc::new(
            df_expr::InListExpr::try_new(Arc::clone(&column), values, false, &schema)
                .expect("IN-list expression should be valid"),
        ) as Arc<dyn PhysicalExpr>;
        let dynamic_filter = df_expr::DynamicFilterPhysicalExpr::new(
            vec![column],
            Arc::new(df_expr::Literal::new(ScalarValue::Boolean(Some(true)))),
        );
        dynamic_filter
            .update(in_list)
            .expect("dynamic filter update should succeed");

        let result = DefaultExpressionConvertor::default()
            .convert(&dynamic_filter, &test_schema())
            .expect("dynamic IN-list should convert through its current expression");

        let display = result.display_tree().to_string();
        assert!(display.contains("vortex.list.contains"));
        assert!(display.contains("vortex.get_item(id)"));
    }

    #[test]
    fn test_in_list_conversion_produces_pruning_expression() {
        use vortex::expr::stats::rewrite::BoundExpressionPruneExt;

        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
        let column = Arc::new(df_expr::Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let values = vec![
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(3)))) as Arc<dyn PhysicalExpr>,
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(7)))) as Arc<dyn PhysicalExpr>,
        ];
        let in_list = df_expr::InListExpr::try_new(column, values, false, &schema)
            .expect("IN-list expression should be valid");

        // Filters convert as predicates, which keeps an IN list a bare
        // `list_contains`; that is what min/max pruning recognizes.
        let result = DefaultExpressionConvertor::default()
            .convert_predicate(&in_list, &test_schema())
            .expect("IN-list should convert to a Vortex expression");
        // The converted IN-list must be falsifiable from min/max statistics on `id`,
        // producing a pruning expression over the column's stats.
        let scope = DType::Struct(
            StructFields::new(
                ["id"].into(),
                vec![DType::Primitive(PType::I32, Nullability::NonNullable)],
            ),
            Nullability::NonNullable,
        );
        let session = VortexSession::default();
        let pruning_expr = result
            .bind(&scope)
            .expect("converted IN-list should bind to the scope")
            .falsify(&session)
            .expect("falsify should not error")
            .expect("converted IN-list should support min/max pruning");

        // The pruning expression must be derived from the min and max statistics of `id` —
        // that is what makes an IN-list prunable. Assert both stat references are present; a
        // weaker check (e.g. that the string merely contains "id") would pass even if the
        // expression were not actually using min/max stats.
        let pruning_display = pruning_expr.to_string();
        assert!(
            pruning_display.contains("stat($.id, vortex.min())"),
            "pruning expression should reference id's min statistic: {pruning_display}"
        );
        assert!(
            pruning_display.contains("stat($.id, vortex.max())"),
            "pruning expression should reference id's max statistic: {pruning_display}"
        );
    }

    fn nullable_in_list(values: Vec<Option<i32>>, negated: bool) -> df_expr::InListExpr {
        let schema = Schema::new(vec![Field::new("x", DataType::Int32, true)]);
        let column = Arc::new(df_expr::Column::new("x", 0)) as Arc<dyn PhysicalExpr>;
        let values = values
            .into_iter()
            .map(|value| {
                Arc::new(df_expr::Literal::new(ScalarValue::Int32(value))) as Arc<dyn PhysicalExpr>
            })
            .collect();
        df_expr::InListExpr::try_new(column, values, negated, &schema)
            .expect("IN-list expression should be valid")
    }

    #[test]
    fn test_in_list_value_conversion_keeps_null_for_a_null_value() {
        // As a value, `x IN (…)` must be NULL for a NULL `x`, which a bare
        // `list_contains` (FALSE) is not.
        let result = DefaultExpressionConvertor::default()
            .convert(
                &nullable_in_list(vec![Some(1), Some(2), Some(3), Some(4)], false),
                &test_schema(),
            )
            .expect("IN-list should convert to a Vortex expression");
        let display = result.display_tree().to_string();
        assert!(display.contains("vortex.list.contains"), "{display}");
        assert!(display.contains("vortex.is_null"), "{display}");
        assert!(display.contains("vortex.zip"), "{display}");
    }

    #[test]
    fn test_not_in_predicate_conversion_excludes_null_values() {
        // As a predicate, a NULL `x` must not pass `x NOT IN (…)`.
        let result = DefaultExpressionConvertor::default()
            .convert_predicate(
                &nullable_in_list(vec![Some(1), Some(2), Some(3), Some(4)], true),
                &test_schema(),
            )
            .expect("NOT IN list should convert to a Vortex expression");
        let display = result.display_tree().to_string();
        assert!(display.contains("vortex.is_not_null"), "{display}");
        assert!(display.contains("vortex.not"), "{display}");
        assert!(display.contains("vortex.list.contains"), "{display}");
    }

    #[test]
    fn test_not_in_predicate_with_a_null_in_the_list_keeps_no_row() {
        // `x NOT IN (1, NULL)` is FALSE or NULL for every row.
        let result = DefaultExpressionConvertor::default()
            .convert_predicate(&nullable_in_list(vec![Some(1), None], true), &test_schema())
            .expect("NOT IN list should convert to a Vortex expression");
        assert_eq!(result.to_string(), lit(false).to_string());
    }

    #[rstest]
    #[case::in_empty(false, "false")]
    #[case::not_in_empty(true, "true")]
    fn test_empty_in_list_conversion_produces_boolean_literal(
        #[case] negated: bool,
        #[case] expected_literal: &str,
    ) {
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
        let column = Arc::new(df_expr::Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let in_list = df_expr::InListExpr::try_new(column, vec![], negated, &schema)
            .expect("empty IN-list expression should be valid");

        let result = DefaultExpressionConvertor::default()
            .convert(&in_list, &test_schema())
            .expect("empty IN-list should convert to a boolean literal");

        let display = result.display_tree().to_string();
        assert!(display.contains("vortex.literal"));
        assert!(display.contains(expected_literal));
    }

    #[rstest]
    #[case::like_normal(false, false)]
    #[case::like_negated(true, false)]
    #[case::like_case_insensitive(false, true)]
    #[case::like_negated_case_insensitive(true, true)]
    fn test_expr_from_df_like(#[case] negated: bool, #[case] case_insensitive: bool) {
        let expr = Arc::new(df_expr::Column::new("text_col", 0)) as Arc<dyn PhysicalExpr>;
        let pattern = Arc::new(df_expr::Literal::new(ScalarValue::Utf8(Some(
            "test%".to_string(),
        )))) as Arc<dyn PhysicalExpr>;
        let like_expr = df_expr::LikeExpr::new(negated, case_insensitive, expr, pattern);

        let result = DefaultExpressionConvertor::default()
            .convert(&like_expr, &test_schema())
            .expect("like expression should convert");
        let like_opts = result.as_::<Like>();
        assert_eq!(
            like_opts,
            &LikeOptions {
                negated,
                case_insensitive
            }
        );
    }

    #[test]
    fn test_expr_from_df_not() {
        // `NOT (id = 42)` must convert to a Vortex `not` over the pushed comparison.
        let left = Arc::new(df_expr::Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let right =
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(42)))) as Arc<dyn PhysicalExpr>;
        let binary = Arc::new(df_expr::BinaryExpr::new(left, DFOperator::Eq, right));
        let not_expr = df_expr::NotExpr::new(binary);

        let result = DefaultExpressionConvertor::default()
            .convert(&not_expr, &test_schema())
            .expect("NOT expression should convert");

        let display = result.display_tree().to_string();
        assert!(
            display.contains("vortex.not"),
            "converted NOT must emit a vortex.not node: {display}"
        );
    }

    #[rstest]
    fn test_can_be_pushed_down_not_over_boolean_column(test_schema: Schema) {
        // `NOT active` where `active` is a supported boolean column pushes down.
        let active = Arc::new(df_expr::Column::new("active", 3)) as Arc<dyn PhysicalExpr>;
        let not_expr = Arc::new(df_expr::NotExpr::new(active)) as Arc<dyn PhysicalExpr>;

        assert!(can_be_pushed_down_impl(&not_expr, &test_schema));
    }

    #[rstest]
    fn test_can_be_pushed_down_not_unsupported_operand(test_schema: Schema) {
        // `NOT` over an unsupported-typed column must not push (the convertor
        // must never promise DataFusion a pushdown the scan can't honor).
        let list_col =
            Arc::new(df_expr::Column::new("unsupported_list", 5)) as Arc<dyn PhysicalExpr>;
        let not_expr = Arc::new(df_expr::NotExpr::new(list_col)) as Arc<dyn PhysicalExpr>;

        assert!(!can_be_pushed_down_impl(&not_expr, &test_schema));
    }

    #[test]
    fn test_expr_from_df_case_when_with_else() {
        let when_then_expr = vec![(
            Arc::new(df_expr::Column::new("active", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(df_expr::Literal::new(ScalarValue::Utf8(Some(
                "yes".to_string(),
            )))) as Arc<dyn PhysicalExpr>,
        )];
        let case_expr = df_expr::CaseExpr::try_new(
            None,
            when_then_expr,
            Some(Arc::new(df_expr::Literal::new(ScalarValue::Utf8(Some(
                "no".to_string(),
            )))) as Arc<dyn PhysicalExpr>),
        )
        .expect("CASE expression with ELSE should build");

        let result = DefaultExpressionConvertor::default()
            .convert(&case_expr, &test_schema())
            .expect("CASE expression with ELSE should convert");

        assert_snapshot!(
            "expr_from_df_case_when_with_else",
            result.display_tree().to_string()
        );
    }

    #[test]
    fn test_expr_from_df_case_when_without_else_not_pushable() {
        let when_then_expr = vec![(
            Arc::new(df_expr::Column::new("active", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(df_expr::Literal::new(ScalarValue::Utf8(Some(
                "yes".to_string(),
            )))) as Arc<dyn PhysicalExpr>,
        )];
        let case_expr = Arc::new(
            df_expr::CaseExpr::try_new(None, when_then_expr, None)
                .expect("CASE expression without ELSE should build"),
        ) as Arc<dyn PhysicalExpr>;

        let schema = Schema::new(vec![Field::new("active", DataType::Boolean, false)]);
        assert!(!can_be_pushed_down_impl(&case_expr, &schema));
    }

    #[test]
    fn test_cast_case_convertibility_requires_else() {
        // A CAST over a CASE is convertible (so `CAST(CASE ...)` can push) only
        // when the CASE has an ELSE branch — `convert` errors on a CASE without
        // one, so `is_convertible_expr` must decline it to preserve the
        // "accepted for pushdown => convertible" invariant.
        let when_then = vec![(
            Arc::new(df_expr::Column::new("active", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(df_expr::Literal::new(ScalarValue::Int64(Some(1)))) as Arc<dyn PhysicalExpr>,
        )];

        // CAST(CASE ... ELSE ... END AS DOUBLE): has an ELSE, so it is convertible.
        let pushable = Arc::new(df_expr::CastExpr::new(
            Arc::new(
                df_expr::CaseExpr::try_new(
                    None,
                    when_then.clone(),
                    Some(Arc::new(df_expr::Literal::new(ScalarValue::Int64(Some(0))))),
                )
                .expect("CASE with ELSE should build"),
            ),
            DataType::Float64,
            None,
        )) as Arc<dyn PhysicalExpr>;

        // CAST(CASE ... END AS DOUBLE) without ELSE: convert() can't represent it,
        // so is_convertible_expr must decline the whole cast.
        let declined = Arc::new(df_expr::CastExpr::new(
            Arc::new(
                df_expr::CaseExpr::try_new(None, when_then, None)
                    .expect("CASE without ELSE should build"),
            ),
            DataType::Float64,
            None,
        )) as Arc<dyn PhysicalExpr>;

        assert!(
            is_convertible_expr(&pushable),
            "CAST over a CASE with ELSE should be convertible"
        );
        assert!(
            !is_convertible_expr(&declined),
            "CAST over a CASE without ELSE must not be convertible"
        );
    }

    #[test]
    fn test_cast_case_convertibility_requires_convertible_else() {
        // The ELSE branch must itself be convertible: `try_convert_case_expr`
        // always converts the ELSE, so accepting a CASE whose ELSE holds an
        // unconvertible expression would break the "accepted for pushdown =>
        // convertible" invariant and fail inside `convert()` at scan time.
        //
        // Use a nested CASE *without* an ELSE as the outer ELSE branch: Vortex
        // can never represent an ELSE-less CASE (a permanent limitation, unlike
        // the evolving set of supported leaf expressions), so the outer CASE is
        // rejected precisely by the new ELSE-convertibility check. This keeps
        // the test valid no matter which leaf expressions `convert()` later
        // grows support for.
        let inner_case_without_else = Arc::new(
            df_expr::CaseExpr::try_new(
                None,
                vec![(
                    Arc::new(df_expr::Column::new("active", 0)) as Arc<dyn PhysicalExpr>,
                    Arc::new(df_expr::Literal::new(ScalarValue::Int64(Some(2))))
                        as Arc<dyn PhysicalExpr>,
                )],
                None,
            )
            .expect("inner CASE without ELSE should build"),
        ) as Arc<dyn PhysicalExpr>;

        let when_then = vec![(
            Arc::new(df_expr::Column::new("active", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(df_expr::Literal::new(ScalarValue::Int64(Some(1)))) as Arc<dyn PhysicalExpr>,
        )];

        // CAST(CASE ... ELSE (CASE ... /* no ELSE */) END AS DOUBLE): the outer
        // ELSE is not convertible, so the whole cast must be declined.
        let declined = Arc::new(df_expr::CastExpr::new(
            Arc::new(
                df_expr::CaseExpr::try_new(None, when_then, Some(inner_case_without_else))
                    .expect("outer CASE with ELSE should build"),
            ),
            DataType::Float64,
            None,
        )) as Arc<dyn PhysicalExpr>;

        assert!(
            !is_convertible_expr(&declined),
            "CAST over a CASE whose ELSE is not convertible must not be convertible"
        );
    }

    /// Which casts the pushdown gate lets into the scan: those Vortex evaluates on
    /// both a column's rows and its min/max statistics.
    #[rstest]
    #[case::timestamp_unit_change(
        DataType::Timestamp(ArrowTimeUnit::Millisecond, Some(Arc::from("UTC"))),
        DataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
        false
    )]
    #[case::timestamp_unit_change_same_timezone(
        DataType::Timestamp(ArrowTimeUnit::Millisecond, Some(Arc::from("UTC"))),
        DataType::Timestamp(ArrowTimeUnit::Nanosecond, Some(Arc::from("UTC"))),
        false
    )]
    #[case::timestamp_to_coarser_unit(
        DataType::Timestamp(ArrowTimeUnit::Millisecond, Some(Arc::from("UTC"))),
        DataType::Timestamp(ArrowTimeUnit::Second, Some(Arc::from("UTC"))),
        false
    )]
    #[case::timestamp_timezone_change(
        DataType::Timestamp(ArrowTimeUnit::Millisecond, Some(Arc::from("UTC"))),
        DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        false
    )]
    #[case::timestamp_to_date(
        DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        DataType::Date32,
        false
    )]
    #[case::timestamp_to_storage(
        DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        DataType::Int64,
        true
    )]
    #[case::date_to_storage(DataType::Date32, DataType::Int32, true)]
    #[case::date_to_wider_int(DataType::Date32, DataType::Int64, false)]
    #[case::int_to_timestamp(
        DataType::Int64,
        DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        false
    )]
    #[case::string_to_timestamp(
        DataType::Utf8,
        DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        false
    )]
    #[case::time_unit_change(
        DataType::Time32(ArrowTimeUnit::Millisecond),
        DataType::Time64(ArrowTimeUnit::Nanosecond),
        false
    )]
    #[case::timestamp_identity(
        DataType::Timestamp(ArrowTimeUnit::Millisecond, Some(Arc::from("UTC"))),
        DataType::Timestamp(ArrowTimeUnit::Millisecond, Some(Arc::from("UTC"))),
        true
    )]
    #[case::date_to_timestamp(
        DataType::Date32,
        DataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
        true
    )]
    #[case::int_widening(DataType::Int32, DataType::Int64, true)]
    #[case::int_to_float(DataType::Int64, DataType::Float64, true)]
    #[case::int_to_decimal(DataType::Int64, DataType::Decimal128(20, 0), true)]
    #[case::decimal_widening(DataType::Decimal128(19, 0), DataType::Decimal128(20, 0), true)]
    #[case::decimal_scale_up(DataType::Decimal128(10, 2), DataType::Decimal128(12, 4), true)]
    #[case::decimal_scale_down(DataType::Decimal128(10, 2), DataType::Decimal128(10, 0), false)]
    #[case::decimal_to_int(DataType::Decimal128(19, 0), DataType::Int64, false)]
    #[case::float_to_decimal(DataType::Float64, DataType::Decimal128(20, 0), false)]
    #[case::int64_to_string(DataType::Int64, DataType::Utf8, false)]
    #[case::int32_to_string_view(DataType::Int32, DataType::Utf8View, false)]
    #[case::string_to_int(DataType::Utf8, DataType::Int64, false)]
    #[case::string_to_decimal(DataType::Utf8, DataType::Decimal128(19, 0), false)]
    #[case::string_to_string_view(DataType::Utf8, DataType::Utf8View, true)]
    #[case::binary_to_string(DataType::Binary, DataType::Utf8, false)]
    // Vortex casts a boolean to an integer as Arrow does, for every value.
    #[case::bool_to_int(DataType::Boolean, DataType::Int32, true)]
    #[case::dictionary_to_string(
        DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
        DataType::Utf8,
        true
    )]
    // Narrow, wide and half-precision sources are probed at their extremes too.
    #[case::decimal32_to_int16(DataType::Decimal32(9, 0), DataType::Int16, false)]
    #[case::decimal64_to_int32(DataType::Decimal64(18, 0), DataType::Int32, false)]
    #[case::decimal256_to_int64(DataType::Decimal256(40, 0), DataType::Int64, false)]
    #[case::decimal256_widening(DataType::Decimal256(40, 0), DataType::Decimal256(41, 0), true)]
    #[case::float16_to_int8(DataType::Float16, DataType::Int8, false)]
    #[case::float16_to_float64(DataType::Float16, DataType::Float64, true)]
    // A list cast casts each element, so it is pushed exactly when its element cast is.
    #[case::list_int_to_float(
        list_of(DataType::Int32, true),
        list_of(DataType::Float64, true),
        true
    )]
    #[case::large_list_int_to_list_float(
        DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
        list_of(DataType::Float64, true),
        true
    )]
    #[case::list_bool_to_float(
        list_of(DataType::Boolean, true),
        list_of(DataType::Float64, true),
        true
    )]
    #[case::list_decimal_to_float(
        list_of(DataType::Decimal128(15, 2), true),
        list_of(DataType::Float64, true),
        false
    )]
    #[case::list_decimal_scale_down(
        list_of(DataType::Decimal128(10, 2), true),
        list_of(DataType::Decimal128(10, 0), true),
        false
    )]
    #[case::list_string_to_float(
        list_of(DataType::Utf8, true),
        list_of(DataType::Float64, true),
        false
    )]
    // Casting to non-null elements fails on a null element.
    #[case::list_to_non_null_elements(
        list_of(DataType::Int32, true),
        list_of(DataType::Int32, false),
        false
    )]
    // Vortex has no cast from a fixed-size list to a list.
    #[case::fixed_size_list_to_list(
        DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Int32, true)), 2),
        list_of(DataType::Float64, true),
        false
    )]
    #[case::date_to_zoned_timestamp(DataType::Date32, DataType::Timestamp(ArrowTimeUnit::Second, Some("UTC".into())), false)]
    #[case::date64_unknown_time_of_day(
        DataType::Date64,
        DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        false
    )]
    #[case::list_date_to_timestamp(
        list_of(DataType::Date32, true),
        list_of(DataType::Timestamp(ArrowTimeUnit::Second, None), true),
        false
    )]
    #[case::fixed_binary_to_binary(DataType::FixedSizeBinary(4), DataType::Binary, false)]
    #[case::nested_fixed_binary(
        nested_map(DataType::FixedSizeBinary(4)),
        nested_map(DataType::Binary),
        false
    )]
    #[case::nested_timestamp(
        nested_map(DataType::Timestamp(ArrowTimeUnit::Millisecond, None)),
        nested_map(DataType::Int64),
        false
    )]
    fn test_cast_pushdown(
        #[case] source: DataType,
        #[case] target: DataType,
        #[case] pushed: bool,
    ) {
        let schema = Schema::new(vec![Field::new("c", source, true)]);
        let cast = Arc::new(df_expr::CastExpr::new(
            Arc::new(df_expr::Column::new("c", 0)),
            target,
            None,
        )) as Arc<dyn PhysicalExpr>;
        let is_null =
            Arc::new(df_expr::IsNullExpr::new(Arc::clone(&cast))) as Arc<dyn PhysicalExpr>;
        let dynamic_filter = Arc::new(df_expr::DynamicFilterPhysicalExpr::new(
            vec![Arc::new(df_expr::Column::new("c", 0)) as Arc<dyn PhysicalExpr>],
            Arc::new(df_expr::Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        dynamic_filter
            .update(Arc::clone(&is_null))
            .expect("dynamic filter update should succeed");

        assert_eq!(can_be_pushed_down_impl(&is_null, &schema), pushed);
        assert_eq!(
            can_be_pushed_down_impl(&(dynamic_filter as Arc<dyn PhysicalExpr>), &schema),
            pushed
        );
    }

    #[test]
    fn date64_literals_must_be_whole_days() {
        for (ms, allowed) in [
            (-86_400_000, true),
            (-1, false),
            (0, true),
            (86_400_001, false),
        ] {
            let cast = df_expr::CastExpr::new(
                Arc::new(df_expr::Literal::new(ScalarValue::Date64(Some(ms)))),
                DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                None,
            );
            assert_eq!(
                matches!(
                    temporal_cast(&cast, &DataType::Date64),
                    Some(TemporalCast::Midnight(TimeUnit::Milliseconds))
                ),
                allowed,
                "{ms} milliseconds",
            );
        }
    }

    #[rstest]
    // Supported types
    #[case::null(DataType::Null, true)]
    #[case::boolean(DataType::Boolean, true)]
    #[case::int8(DataType::Int8, true)]
    #[case::int16(DataType::Int16, true)]
    #[case::int32(DataType::Int32, true)]
    #[case::int64(DataType::Int64, true)]
    #[case::uint8(DataType::UInt8, true)]
    #[case::uint16(DataType::UInt16, true)]
    #[case::uint32(DataType::UInt32, true)]
    #[case::uint64(DataType::UInt64, true)]
    #[case::float32(DataType::Float32, true)]
    #[case::float64(DataType::Float64, true)]
    #[case::utf8(DataType::Utf8, true)]
    #[case::utf8_view(DataType::Utf8View, true)]
    #[case::binary(DataType::Binary, true)]
    #[case::binary_view(DataType::BinaryView, true)]
    #[case::date32(DataType::Date32, true)]
    #[case::date64(DataType::Date64, true)]
    #[case::timestamp_ms(DataType::Timestamp(ArrowTimeUnit::Millisecond, None), true)]
    #[case::timestamp_us(
        DataType::Timestamp(ArrowTimeUnit::Microsecond, Some(Arc::from("UTC"))),
        true
    )]
    #[case::time32_s(DataType::Time32(ArrowTimeUnit::Second), true)]
    #[case::time64_ns(DataType::Time64(ArrowTimeUnit::Nanosecond), true)]
    // Unsupported types
    #[case::list(
        DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
        false
    )]
    #[case::struct_type(DataType::Struct(vec![Field::new("field", DataType::Int32, true)].into()
    ), false)]
    // Dictionary types - should be supported if value type is supported
    #[case::dict_utf8(
        DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
        true
    )]
    #[case::dict_int32(
        DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Int32)),
        true
    )]
    #[case::dict_unsupported(
        DataType::Dictionary(
            Box::new(DataType::UInt32),
            Box::new(DataType::List(Arc::new(Field::new("item", DataType::Int32, true))))
        ),
        false
    )]
    fn test_supported_data_types(#[case] data_type: DataType, #[case] expected: bool) {
        assert_eq!(supported_data_types(&data_type), expected);
    }

    #[rstest]
    fn test_can_be_pushed_down_column_supported(test_schema: Schema) {
        let col_expr = Arc::new(df_expr::Column::new("id", 0)) as Arc<dyn PhysicalExpr>;

        assert!(can_be_pushed_down_impl(&col_expr, &test_schema));
    }

    #[rstest]
    fn test_can_be_pushed_down_column_unsupported_type(test_schema: Schema) {
        let col_expr =
            Arc::new(df_expr::Column::new("unsupported_list", 5)) as Arc<dyn PhysicalExpr>;

        assert!(!can_be_pushed_down_impl(&col_expr, &test_schema));
    }

    #[rstest]
    fn test_can_be_pushed_down_column_not_found(test_schema: Schema) {
        let col_expr = Arc::new(df_expr::Column::new("nonexistent", 99)) as Arc<dyn PhysicalExpr>;

        assert!(!can_be_pushed_down_impl(&col_expr, &test_schema));
    }

    #[rstest]
    fn test_can_be_pushed_down_literal_supported(test_schema: Schema) {
        let lit_expr =
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(42)))) as Arc<dyn PhysicalExpr>;

        assert!(can_be_pushed_down_impl(&lit_expr, &test_schema));
    }

    #[rstest]
    fn test_can_be_pushed_down_literal_unsupported(test_schema: Schema) {
        // Use a simpler unsupported type - Duration is not supported
        let unsupported_literal = ScalarValue::DurationSecond(Some(42));
        let lit_expr =
            Arc::new(df_expr::Literal::new(unsupported_literal)) as Arc<dyn PhysicalExpr>;

        assert!(!can_be_pushed_down_impl(&lit_expr, &test_schema));
    }

    #[rstest]
    fn test_can_be_pushed_down_binary_supported(test_schema: Schema) {
        let left = Arc::new(df_expr::Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let right =
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(42)))) as Arc<dyn PhysicalExpr>;
        let binary_expr = Arc::new(df_expr::BinaryExpr::new(left, DFOperator::Eq, right))
            as Arc<dyn PhysicalExpr>;

        assert!(can_be_pushed_down_impl(&binary_expr, &test_schema));
    }

    /// A `List` of `element`, with the element field `DataFusion` names `item`.
    fn nested_map(value: DataType) -> DataType {
        let entries = Field::new_struct(
            "entries",
            vec![
                Field::new("Key", DataType::Int32, false),
                Field::new("Values", list_of(value, true), true),
            ],
            false,
        );
        DataType::Map(Arc::new(entries), false)
    }

    fn list_of(element: DataType, nullable: bool) -> DataType {
        DataType::List(Arc::new(Field::new_list_field(element, nullable)))
    }

    #[test]
    fn test_decimal_to_floating_cast_not_pushed_down() {
        let schema = Schema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(15, 2),
            true,
        )]);
        let amount = Arc::new(df_expr::Column::new("amount", 0)) as Arc<dyn PhysicalExpr>;
        let cast = Arc::new(df_expr::CastExpr::new(amount, DataType::Float64, None))
            as Arc<dyn PhysicalExpr>;
        let literal = Arc::new(df_expr::Literal::new(ScalarValue::Float64(Some(1.0))))
            as Arc<dyn PhysicalExpr>;
        let predicate = Arc::new(df_expr::BinaryExpr::new(cast, DFOperator::Lt, literal))
            as Arc<dyn PhysicalExpr>;

        assert!(!can_be_pushed_down_impl(&predicate, &schema));
    }

    #[test]
    fn test_decimal_to_decimal_predicate_can_be_pushed_down() {
        let schema = Schema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(15, 2),
            true,
        )]);
        let amount = Arc::new(df_expr::Column::new("amount", 0)) as Arc<dyn PhysicalExpr>;
        let literal = Arc::new(df_expr::Literal::new(ScalarValue::Decimal128(
            Some(100),
            15,
            2,
        ))) as Arc<dyn PhysicalExpr>;
        let predicate = Arc::new(df_expr::BinaryExpr::new(amount, DFOperator::Lt, literal))
            as Arc<dyn PhysicalExpr>;

        assert!(can_be_pushed_down_impl(&predicate, &schema));
    }

    #[test]
    fn test_dynamic_filter_decimal_to_floating_not_pushed_down() {
        let schema = Schema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(15, 2),
            true,
        )]);
        let amount = Arc::new(df_expr::Column::new("amount", 0)) as Arc<dyn PhysicalExpr>;
        let cast = Arc::new(df_expr::CastExpr::new(
            Arc::clone(&amount),
            DataType::Float64,
            None,
        ));
        let literal = Arc::new(df_expr::Literal::new(ScalarValue::Float64(Some(1.0))));
        let current = Arc::new(df_expr::BinaryExpr::new(cast, DFOperator::Lt, literal));
        let dynamic_filter = Arc::new(df_expr::DynamicFilterPhysicalExpr::new(
            vec![amount],
            current,
        )) as Arc<dyn PhysicalExpr>;

        assert!(!can_be_pushed_down_impl(&dynamic_filter, &schema));
    }

    #[rstest]
    fn test_can_be_pushed_down_binary_unsupported_operator(test_schema: Schema) {
        let left = Arc::new(df_expr::Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let right =
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(42)))) as Arc<dyn PhysicalExpr>;
        let binary_expr = Arc::new(df_expr::BinaryExpr::new(
            left,
            DFOperator::AtQuestion,
            right,
        )) as Arc<dyn PhysicalExpr>;

        assert!(!can_be_pushed_down_impl(&binary_expr, &test_schema));
    }

    #[rstest]
    fn test_can_be_pushed_down_binary_unsupported_operand(test_schema: Schema) {
        let left = Arc::new(df_expr::Column::new("unsupported_list", 5)) as Arc<dyn PhysicalExpr>;
        let right =
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(42)))) as Arc<dyn PhysicalExpr>;
        let binary_expr = Arc::new(df_expr::BinaryExpr::new(left, DFOperator::Eq, right))
            as Arc<dyn PhysicalExpr>;

        assert!(!can_be_pushed_down_impl(&binary_expr, &test_schema));
    }

    #[rstest]
    fn test_can_be_pushed_down_like_supported(test_schema: Schema) {
        let expr = Arc::new(df_expr::Column::new("name", 1)) as Arc<dyn PhysicalExpr>;
        let pattern = Arc::new(df_expr::Literal::new(ScalarValue::Utf8(Some(
            "test%".to_string(),
        )))) as Arc<dyn PhysicalExpr>;
        let like_expr =
            Arc::new(df_expr::LikeExpr::new(false, false, expr, pattern)) as Arc<dyn PhysicalExpr>;

        assert!(can_be_pushed_down_impl(&like_expr, &test_schema));
    }

    #[rstest]
    fn test_expr_from_df_array_length(test_schema: Schema) {
        let expr = Arc::new(df_expr::Column::new("tags", 6)) as Arc<dyn PhysicalExpr>;
        let array_length = array_length_expr(vec![expr], &test_schema);

        let result = DefaultExpressionConvertor::default()
            .convert(array_length.as_ref(), &test_schema)
            .expect("array_length should convert to vortex.list.length");

        assert_snapshot!(
            "expr_from_df_array_length",
            result.display_tree().to_string()
        );
    }

    #[rstest]
    fn test_expr_from_df_array_length_dimension_one(test_schema: Schema) {
        // `array_length(arr, 1)` is the first-dimension length, equivalent to `list_length`.
        let list = Arc::new(df_expr::Column::new("tags", 6)) as Arc<dyn PhysicalExpr>;
        let dimension =
            Arc::new(df_expr::Literal::new(ScalarValue::Int64(Some(1)))) as Arc<dyn PhysicalExpr>;
        let array_length = array_length_expr(vec![list, dimension], &test_schema);

        let result = DefaultExpressionConvertor::default()
            .convert(array_length.as_ref(), &test_schema)
            .expect("array_length(arr, 1) should convert to vortex.list.length");

        let display = result.display_tree().to_string();
        assert!(
            display.contains("vortex.list.length"),
            "array_length(arr, 1) must emit vortex.list.length: {display}"
        );
        assert!(
            display.contains("vortex.get_item(tags)"),
            "converted array_length must read the list column: {display}"
        );
    }

    #[rstest]
    fn test_expr_from_df_array_length_higher_dimension_errors(test_schema: Schema) {
        // Dimensions other than 1 recurse into nested lists, which `list_length` does not model.
        let list = Arc::new(df_expr::Column::new("tags", 6)) as Arc<dyn PhysicalExpr>;
        let dimension =
            Arc::new(df_expr::Literal::new(ScalarValue::Int64(Some(2)))) as Arc<dyn PhysicalExpr>;
        let array_length = array_length_expr(vec![list, dimension], &test_schema);

        let err = DefaultExpressionConvertor::default()
            .convert(array_length.as_ref(), &test_schema)
            .expect_err("array_length(arr, 2) must not convert");
        assert!(
            err.to_string()
                .contains("array_length pushdown supports only the one-argument form"),
            "unexpected convert error: {err}"
        );
    }

    #[rstest]
    fn test_cast_array_length_higher_dimension_not_convertible(test_schema: Schema) {
        // A CAST over `array_length(arr, 2)` must not be convertible: convert() errors on
        // that form, so accepting it for pushdown would fail at scan time.
        let list = Arc::new(df_expr::Column::new("tags", 6)) as Arc<dyn PhysicalExpr>;
        let dimension =
            Arc::new(df_expr::Literal::new(ScalarValue::Int64(Some(2)))) as Arc<dyn PhysicalExpr>;
        let array_length = array_length_expr(vec![list, dimension], &test_schema);
        let cast = Arc::new(df_expr::CastExpr::new(
            array_length,
            DataType::Float64,
            None,
        )) as Arc<dyn PhysicalExpr>;

        assert!(
            !is_convertible_expr(&cast),
            "CAST over array_length(arr, 2) must not be convertible"
        );
    }

    #[rstest]
    fn test_can_be_pushed_down_array_length_supported(test_schema: Schema) {
        let expr = Arc::new(df_expr::Column::new("tags", 6)) as Arc<dyn PhysicalExpr>;
        let array_length = array_length_expr(vec![expr], &test_schema);

        assert!(can_be_pushed_down_impl(&array_length, &test_schema));
    }

    #[rstest]
    fn test_can_be_pushed_down_array_length_unsupported_operand(test_schema: Schema) {
        // `array_length` over a non-list column cannot be pushed down.
        let expr = Arc::new(df_expr::Column::new("name", 1)) as Arc<dyn PhysicalExpr>;
        let array_length = Arc::new(ScalarFunctionExpr::new(
            "array_length",
            Arc::new(ScalarUDF::from(ArrayLength::new())),
            vec![expr],
            Arc::new(Field::new("array_length", DataType::UInt64, true)),
            Arc::new(ConfigOptions::new()),
        )) as Arc<dyn PhysicalExpr>;

        assert!(!can_be_pushed_down_impl(&array_length, &test_schema));
    }

    #[rstest]
    fn test_can_be_pushed_down_array_length_dimension_one_supported(test_schema: Schema) {
        // `array_length(arr, 1)` is the first-dimension length, equivalent to `list_length`.
        let list = Arc::new(df_expr::Column::new("tags", 6)) as Arc<dyn PhysicalExpr>;
        let dimension =
            Arc::new(df_expr::Literal::new(ScalarValue::Int64(Some(1)))) as Arc<dyn PhysicalExpr>;
        let array_length = array_length_expr(vec![list, dimension], &test_schema);

        assert!(can_be_pushed_down_impl(&array_length, &test_schema));
    }

    fn int32_list_literal(elements: &[i32]) -> Arc<dyn PhysicalExpr> {
        use datafusion_common::arrow::array::Int32Builder;
        use datafusion_common::arrow::array::ListBuilder;

        let mut builder = ListBuilder::new(Int32Builder::new());
        for element in elements {
            builder.values().append_value(*element);
        }
        builder.append(true);
        Arc::new(df_expr::Literal::new(ScalarValue::List(Arc::new(
            builder.finish(),
        ))))
    }

    #[rstest]
    fn test_array_length_case_with_list_literals_not_pushed_down(test_schema: Schema) {
        // `CASE WHEN active THEN [1, 2] ELSE [3] END` is list-typed and looks
        // convertible (literals + ELSE), but `Scalar::from_df` has no `List` arm.
        // Accepting it for pushdown would fail at scan planning instead of leaving
        // `array_length` above the scan.
        let when_then = vec![(
            Arc::new(df_expr::Column::new("active", 3)) as Arc<dyn PhysicalExpr>,
            int32_list_literal(&[1, 2]),
        )];
        let case_expr = Arc::new(
            df_expr::CaseExpr::try_new(None, when_then, Some(int32_list_literal(&[3])))
                .expect("CASE with list literals should build"),
        ) as Arc<dyn PhysicalExpr>;

        DefaultExpressionConvertor::default()
            .convert(case_expr.as_ref(), &test_schema)
            .expect_err("list literals must not convert to a Vortex scalar");

        let array_length = array_length_expr(vec![case_expr], &test_schema);
        assert!(
            !can_be_pushed_down_impl(&array_length, &test_schema),
            "array_length over a CASE of list literals must not be accepted for pushdown"
        );
    }

    #[rstest]
    fn test_array_length_case_with_regex_when_not_pushed_down(test_schema: Schema) {
        // `CASE WHEN CAST(id AS VARCHAR) ~ '^1$' THEN tags ELSE unsupported_list END`
        // is list-typed. convert() rejects RegexMatch, so the pushdown gate must
        // decline this CASE and leave array_length above the scan.
        let id = Arc::new(df_expr::Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let cast_id = Arc::new(df_expr::CastExpr::new(id, DataType::Utf8, None));
        let pattern = Arc::new(df_expr::Literal::new(ScalarValue::Utf8(Some(
            "^1$".to_string(),
        )))) as Arc<dyn PhysicalExpr>;
        let regex_when = Arc::new(df_expr::BinaryExpr::new(
            cast_id,
            DFOperator::RegexMatch,
            pattern,
        )) as Arc<dyn PhysicalExpr>;
        let then_list = Arc::new(df_expr::Column::new("tags", 6)) as Arc<dyn PhysicalExpr>;
        let else_list =
            Arc::new(df_expr::Column::new("unsupported_list", 5)) as Arc<dyn PhysicalExpr>;
        let case_expr = Arc::new(
            df_expr::CaseExpr::try_new(None, vec![(regex_when, then_list)], Some(else_list))
                .expect("CASE with regex WHEN should build"),
        ) as Arc<dyn PhysicalExpr>;

        DefaultExpressionConvertor::default()
            .convert(case_expr.as_ref(), &test_schema)
            .expect_err("RegexMatch WHEN must not convert to a Vortex expression");

        let array_length = array_length_expr(vec![case_expr], &test_schema);
        assert!(
            !can_be_pushed_down_impl(&array_length, &test_schema),
            "array_length over a CASE with RegexMatch WHEN must not be accepted for pushdown"
        );
    }

    #[rstest]
    fn test_array_length_case_with_unconvertible_like_when_not_pushed_down(test_schema: Schema) {
        // `CASE WHEN upper(name) LIKE '%x%' THEN tags ELSE unsupported_list END`
        // is list-typed. convert() rejects `upper`, so LikeExpr must recurse
        // into its children and decline — otherwise the pushdown gate accepts
        // the CASE and convert() fails at scan planning.
        let when = like_pattern(upper_name_expr(&test_schema), "%x%");
        let then_list = Arc::new(df_expr::Column::new("tags", 6)) as Arc<dyn PhysicalExpr>;
        let else_list =
            Arc::new(df_expr::Column::new("unsupported_list", 5)) as Arc<dyn PhysicalExpr>;
        let declined_case = Arc::new(
            df_expr::CaseExpr::try_new(None, vec![(when, then_list)], Some(else_list))
                .expect("CASE with upper(name) LIKE WHEN should build"),
        ) as Arc<dyn PhysicalExpr>;

        DefaultExpressionConvertor::default()
            .convert(declined_case.as_ref(), &test_schema)
            .expect_err("LIKE over upper(name) must not convert to a Vortex expression");

        assert!(
            !is_convertible_expr(&declined_case),
            "CASE WHEN upper(name) LIKE '%x%' must not be convertible"
        );

        let declined = array_length_expr(vec![declined_case], &test_schema);
        assert!(
            !is_convertible_expr(&declined),
            "array_length over a CASE with upper(name) LIKE WHEN must not be convertible"
        );
        assert!(
            !can_be_pushed_down_impl(&declined, &test_schema),
            "array_length over a CASE with upper(name) LIKE WHEN must not be accepted for pushdown"
        );

        // The same CASE with only convertible children still pushes down.
        let convertible_when = like_pattern(
            Arc::new(df_expr::Column::new("name", 1)) as Arc<dyn PhysicalExpr>,
            "%x%",
        );
        let convertible_then = Arc::new(df_expr::Column::new("tags", 6)) as Arc<dyn PhysicalExpr>;
        let convertible_else =
            Arc::new(df_expr::Column::new("unsupported_list", 5)) as Arc<dyn PhysicalExpr>;
        let convertible_case = Arc::new(
            df_expr::CaseExpr::try_new(
                None,
                vec![(convertible_when, convertible_then)],
                Some(convertible_else),
            )
            .expect("CASE with name LIKE WHEN should build"),
        ) as Arc<dyn PhysicalExpr>;

        assert!(
            is_convertible_expr(&convertible_case),
            "CASE WHEN name LIKE '%x%' with list columns must stay convertible"
        );

        let pushable = array_length_expr(vec![convertible_case], &test_schema);
        assert!(
            is_convertible_expr(&pushable),
            "array_length over a CASE with convertible LIKE WHEN must stay convertible"
        );
        assert!(
            can_be_pushed_down_impl(&pushable, &test_schema),
            "array_length over a CASE with convertible LIKE WHEN must still push down"
        );
    }

    #[test]
    fn test_in_list_non_literal_values_not_convertible() {
        // convert() only rewrites IN-list values that are literals. A column
        // value must decline convertibility so pushdown falls back to DataFusion.
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("other", DataType::Int32, false),
        ]);
        let expr = Arc::new(df_expr::Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let non_literal = Arc::new(df_expr::Column::new("other", 1)) as Arc<dyn PhysicalExpr>;
        let declined = Arc::new(
            df_expr::InListExpr::try_new(Arc::clone(&expr), vec![non_literal], false, &schema)
                .expect("IN-list with a column value should build"),
        ) as Arc<dyn PhysicalExpr>;

        DefaultExpressionConvertor::default()
            .convert(declined.as_ref(), &test_schema())
            .expect_err("non-literal IN list values must not convert");

        assert!(
            !is_convertible_expr(&declined),
            "IN list with a non-literal value must not be convertible"
        );

        let literal_values = vec![
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(1)))) as Arc<dyn PhysicalExpr>,
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(2)))) as Arc<dyn PhysicalExpr>,
        ];
        let convertible = Arc::new(
            df_expr::InListExpr::try_new(expr, literal_values, false, &schema)
                .expect("IN-list with literal values should build"),
        ) as Arc<dyn PhysicalExpr>;

        assert!(
            is_convertible_expr(&convertible),
            "IN list with only convertible literals must stay convertible"
        );
    }

    #[rstest]
    fn test_can_be_pushed_down_array_length_higher_dimension_not_supported(test_schema: Schema) {
        // Dimensions other than 1 recurse into nested lists, which `list_length` does not model,
        // so they must not be pushed down.
        let list = Arc::new(df_expr::Column::new("tags", 6)) as Arc<dyn PhysicalExpr>;
        let dimension =
            Arc::new(df_expr::Literal::new(ScalarValue::Int64(Some(2)))) as Arc<dyn PhysicalExpr>;
        let array_length = array_length_expr(vec![list, dimension], &test_schema);

        assert!(!can_be_pushed_down_impl(&array_length, &test_schema));
    }

    #[rstest]
    fn test_can_be_pushed_down_like_unsupported_operand(test_schema: Schema) {
        let expr = Arc::new(df_expr::Column::new("unsupported_list", 5)) as Arc<dyn PhysicalExpr>;
        let pattern = Arc::new(df_expr::Literal::new(ScalarValue::Utf8(Some(
            "test%".to_string(),
        )))) as Arc<dyn PhysicalExpr>;
        let like_expr =
            Arc::new(df_expr::LikeExpr::new(false, false, expr, pattern)) as Arc<dyn PhysicalExpr>;

        assert!(!can_be_pushed_down_impl(&like_expr, &test_schema));
    }

    /// The values of the single column `sql` returns, rendered as text.
    async fn single_column_as_text(
        ctx: &TestSessionContext,
        sql: &str,
    ) -> anyhow::Result<Vec<Option<String>>> {
        let batches = ctx.session.sql(sql).await?.collect().await?;
        let mut values = Vec::new();
        for batch in &batches {
            anyhow::ensure!(
                batch.num_columns() == 1,
                "expected one column from `{sql}`, got {}",
                batch.num_columns()
            );
            let text = datafusion::arrow::compute::cast(batch.column(0), &DataType::Utf8)?;
            let text = text
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .ok_or_else(|| anyhow::anyhow!("a cast to Utf8 must yield a StringArray"))?;
            values.extend(text.iter().map(|value| value.map(str::to_string)));
        }
        Ok(values)
    }

    /// Writes a one-row file with `id = 1` and checks every shape of an
    /// integer-to-string cast over it returns that one row: the cast as an aliased
    /// projection under a filter, the cast inside the filter, and the bare cast
    /// projection that, with projection pushdown, is evaluated by the Vortex scan.
    async fn assert_cast_int_to_string_results(ctx: &TestSessionContext) -> anyhow::Result<()> {
        ctx.session
            .sql(r#"copy (select 1 as id) to 'example.vortex'"#)
            .await?
            .collect()
            .await?;

        assert_eq!(
            single_column_as_text(
                ctx,
                r#"select cast(id as string) as sid from 'example.vortex' where id > 0"#
            )
            .await?,
            vec![Some("1".to_string())]
        );
        assert_eq!(
            single_column_as_text(
                ctx,
                r#"select id from 'example.vortex' where cast (id as string) == '1'"#
            )
            .await?,
            vec![Some("1".to_string())]
        );
        assert_eq!(
            single_column_as_text(ctx, r#"select cast(id as string) from 'example.vortex'"#)
                .await?,
            vec![Some("1".to_string())]
        );
        Ok(())
    }

    // https://github.com/vortex-data/vortex/issues/6211
    #[tokio::test]
    async fn test_cast_int_to_string() -> anyhow::Result<()> {
        // Projection pushdown off (the format's default): the casts run above the scan.
        assert_cast_int_to_string_results(&TestSessionContext::default()).await
    }
}
