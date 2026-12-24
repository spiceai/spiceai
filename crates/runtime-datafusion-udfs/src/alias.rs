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

use std::hash::Hash;
use std::sync::Arc;

use arrow::datatypes::DataType;
use arrow_schema::FieldRef;
use datafusion::logical_expr::ReturnFieldArgs;
use datafusion::{
    common::{Result as DataFusionResult, ScalarValue},
    logical_expr::{
        ColumnarValue, Documentation, ScalarFunctionArgs, ScalarUDFImpl, Signature,
        interval_arithmetic::Interval,
        simplify::{ExprSimplifyResult, SimplifyContext},
        sort_properties::{ExprProperties, SortProperties},
    },
    prelude::Expr,
};

/// Aliases an existing Scalar UDF to a new name.
#[derive(Debug, Hash, Eq, PartialEq)]
pub struct ScalarUDFAlias<T: ScalarUDFImpl + PartialEq + Eq + Hash + 'static> {
    scalar_udf: Arc<T>,
    alias: &'static str,
}

impl<T: ScalarUDFImpl + PartialEq + Eq + Hash + 'static> ScalarUDFAlias<T> {
    #[must_use]
    pub fn new(scalar_udf: Arc<T>, alias: &'static str) -> Self {
        Self { scalar_udf, alias }
    }
}

impl<T: ScalarUDFImpl + PartialEq + Eq + Hash + 'static> ScalarUDFImpl for ScalarUDFAlias<T> {
    fn name(&self) -> &'static str {
        self.alias
    }

    fn signature(&self) -> &Signature {
        self.scalar_udf.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> DataFusionResult<DataType> {
        self.scalar_udf.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DataFusionResult<FieldRef> {
        self.scalar_udf.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DataFusionResult<ColumnarValue> {
        self.scalar_udf.invoke_with_args(args)
    }

    fn should_evaluate_const(&self, args: &[&ScalarValue]) -> bool {
        self.scalar_udf.should_evaluate_const(args)
    }

    fn aliases(&self) -> &[String] {
        self.scalar_udf.aliases()
    }

    fn simplify(
        &self,
        args: Vec<Expr>,
        info: &SimplifyContext,
    ) -> DataFusionResult<ExprSimplifyResult> {
        self.scalar_udf.simplify(args, info)
    }

    fn short_circuits(&self) -> bool {
        self.scalar_udf.short_circuits()
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> DataFusionResult<Interval> {
        self.scalar_udf.evaluate_bounds(input)
    }

    fn propagate_constraints(
        &self,
        interval: &Interval,
        inputs: &[&Interval],
    ) -> DataFusionResult<Option<Vec<Interval>>> {
        self.scalar_udf.propagate_constraints(interval, inputs)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> DataFusionResult<SortProperties> {
        self.scalar_udf.output_ordering(inputs)
    }

    fn supports_range_key_locality_analysis(
        &self,
        argument_types: &[DataType],
        literal_arguments: &[Option<&ScalarValue>],
    ) -> bool {
        self.scalar_udf
            .supports_range_key_locality_analysis(argument_types, literal_arguments)
    }

    fn preserves_lex_ordering(&self, inputs: &[ExprProperties]) -> DataFusionResult<bool> {
        self.scalar_udf.preserves_lex_ordering(inputs)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DataFusionResult<Vec<DataType>> {
        self.scalar_udf.coerce_types(arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.scalar_udf.documentation()
    }
}
