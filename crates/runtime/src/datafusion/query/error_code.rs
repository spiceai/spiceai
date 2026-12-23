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

use datafusion::error::DataFusionError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErrorCode {
    SyntaxError,
    QueryPlanningError,
    QueryExecutionError,
    /// The query was refused because it could not be given the memory it asked
    /// for — `runtime.query.memory_limit` (or a pool carved out of it) was
    /// exhausted.
    ///
    /// Kept distinct from [`ErrorCode::InternalError`] because the two need
    /// opposite responses: this one says the deployment needs more memory or
    /// fewer partitions, and an operator has to be able to alert on it without
    /// also alerting on runtime bugs.
    ResourcesExhausted,
    InternalError,
}

impl std::fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ErrorCode::SyntaxError => write!(f, "SyntaxError"),
            ErrorCode::QueryPlanningError => write!(f, "QueryPlanningError"),
            ErrorCode::QueryExecutionError => write!(f, "QueryExecutionError"),
            ErrorCode::ResourcesExhausted => write!(f, "ResourcesExhausted"),
            ErrorCode::InternalError => write!(f, "InternalError"),
        }
    }
}

impl From<&ErrorCode> for i8 {
    fn from(code: &ErrorCode) -> Self {
        match code {
            ErrorCode::SyntaxError => -10,
            ErrorCode::QueryPlanningError => -20,
            ErrorCode::QueryExecutionError => -30,
            ErrorCode::ResourcesExhausted => -40,
            ErrorCode::InternalError => -120,
        }
    }
}

impl From<&DataFusionError> for ErrorCode {
    fn from(error: &DataFusionError) -> Self {
        // A dataset the query reads changed schema while the query was planned: refused
        // before any row was returned, whether the planner or a scan found the change,
        // and planning the query again answers it.
        if runtime_datafusion::error::schema_changed_while_planning(error).is_some() {
            return ErrorCode::QueryPlanningError;
        }
        match error {
            DataFusionError::SQL(..) => ErrorCode::SyntaxError,
            DataFusionError::Plan(..) | DataFusionError::SchemaError(..) => {
                ErrorCode::QueryPlanningError
            }
            // Refused while planning which requests to send: a planning error, as it was
            // when it was reported as one.
            DataFusionError::External(e)
                if data_components::refusal::is_request_bound_refusal(e.as_ref()) =>
            {
                ErrorCode::QueryPlanningError
            }
            DataFusionError::ObjectStore(..)
            | DataFusionError::External(..)
            | DataFusionError::Execution(..) => ErrorCode::QueryExecutionError,
            DataFusionError::ResourcesExhausted(..) => ErrorCode::ResourcesExhausted,
            // The SQL planner attaches a diagnostic to the errors it reports
            // against the query text — an unknown column, a bad cast — and the
            // wrapped error says what kind of failure it is.
            DataFusionError::Context(_, err) | DataFusionError::Diagnostic(_, err) => {
                ErrorCode::from(err.as_ref())
            }
            // Several errors from one query: the first decides, as for the
            // status a Flight client is sent.
            DataFusionError::Collection(errors) => errors
                .first()
                .map_or(ErrorCode::InternalError, ErrorCode::from),
            // A join wraps its build-side failure in `Shared` before handing it
            // to each probe partition (datafusion physical-plan joins/utils.rs).
            // Without this arm a join's memory refusal is `InternalError`.
            DataFusionError::Shared(err) => ErrorCode::from(err.as_ref()),
            _ => ErrorCode::InternalError,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ErrorCode;
    use datafusion::error::DataFusionError;
    use std::sync::Arc;

    /// A memory-pool refusal must not be labelled `InternalError`: that is the
    /// label for "spiced has a bug", and conflating the two leaves an operator
    /// unable to alert on capacity without also alerting on bugs.
    #[test]
    fn resources_exhausted_is_not_an_internal_error() {
        let err = DataFusionError::ResourcesExhausted(
            "Additional allocation failed for HashJoinInput[135]".to_string(),
        );

        assert_eq!(ErrorCode::from(&err), ErrorCode::ResourcesExhausted);
        assert_eq!(ErrorCode::from(&err).to_string(), "ResourcesExhausted");
    }

    /// Execution wraps the pool error in a `Context` often enough that the
    /// recursion has to keep working for the new arm.
    #[test]
    fn resources_exhausted_is_found_through_context() {
        let err = DataFusionError::Context(
            "Join Error".to_string(),
            Box::new(DataFusionError::ResourcesExhausted(
                "out of memory".to_string(),
            )),
        );

        assert_eq!(ErrorCode::from(&err), ErrorCode::ResourcesExhausted);
    }

    /// A join's build-side refusal reaches the runtime wrapped in `Shared`, and
    /// must classify the same as a bare one.
    #[test]
    fn resources_exhausted_is_found_through_shared() {
        let err = DataFusionError::Shared(Arc::new(DataFusionError::ResourcesExhausted(
            "Additional allocation failed for HashJoinInput[135]".to_string(),
        )));

        assert_eq!(ErrorCode::from(&err), ErrorCode::ResourcesExhausted);
    }

    /// `Shared` and `Context` nest in both orders, so the recursion has to
    /// survive either.
    #[test]
    fn resources_exhausted_is_found_through_shared_and_context() {
        let shared_in_context = DataFusionError::Context(
            "Join Error".to_string(),
            Box::new(DataFusionError::Shared(Arc::new(
                DataFusionError::ResourcesExhausted("out of memory".to_string()),
            ))),
        );
        assert_eq!(
            ErrorCode::from(&shared_in_context),
            ErrorCode::ResourcesExhausted
        );

        let context_in_shared = DataFusionError::Shared(Arc::new(DataFusionError::Context(
            "Join Error".to_string(),
            Box::new(DataFusionError::ResourcesExhausted(
                "out of memory".to_string(),
            )),
        )));
        assert_eq!(
            ErrorCode::from(&context_in_shared),
            ErrorCode::ResourcesExhausted
        );
    }

    /// Unwrapping `Shared` must not flatten every shared failure to one code.
    #[test]
    fn shared_preserves_the_inner_code() {
        assert_eq!(
            ErrorCode::from(&DataFusionError::Shared(Arc::new(
                DataFusionError::Execution("boom".to_string())
            ))),
            ErrorCode::QueryExecutionError
        );
        assert_eq!(
            ErrorCode::from(&DataFusionError::Shared(Arc::new(
                DataFusionError::Internal("bug".to_string())
            ))),
            ErrorCode::InternalError
        );
    }

    /// The codes are a stable external surface, so a new variant must not
    /// renumber the existing ones.
    #[test]
    fn error_codes_are_stable_and_distinct() {
        assert_eq!(i8::from(&ErrorCode::SyntaxError), -10);
        assert_eq!(i8::from(&ErrorCode::QueryPlanningError), -20);
        assert_eq!(i8::from(&ErrorCode::QueryExecutionError), -30);
        assert_eq!(i8::from(&ErrorCode::ResourcesExhausted), -40);
        assert_eq!(i8::from(&ErrorCode::InternalError), -120);
    }

    /// The planner reports an unknown column as a `SchemaError` wrapped in a
    /// `Diagnostic`. That is the client's query to fix, not a runtime bug: as
    /// `InternalError` it would be logged as a warning under
    /// `runtime.query.log_errors: execution`, which exists to leave those out.
    #[tokio::test]
    async fn a_planner_error_with_a_diagnostic_is_a_planning_error() {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.sql("CREATE TABLE trips (id INT, city VARCHAR)")
            .await
            .expect("create the table");
        let err = ctx
            .sql("SELECT nope FROM trips")
            .await
            .expect_err("an unknown column fails to plan");

        assert!(
            matches!(err, DataFusionError::Diagnostic(..)),
            "the planner wraps the error in a diagnostic: {err:?}"
        );
        assert_eq!(ErrorCode::from(&err), ErrorCode::QueryPlanningError);
    }

    #[test]
    fn a_collection_of_errors_is_classified_by_its_first() {
        let err = DataFusionError::Collection(vec![
            DataFusionError::Plan("bad plan".to_string()),
            DataFusionError::Internal("bug".to_string()),
        ]);
        assert_eq!(ErrorCode::from(&err), ErrorCode::QueryPlanningError);
        assert_eq!(
            ErrorCode::from(&DataFusionError::Collection(vec![])),
            ErrorCode::InternalError
        );
    }

    /// The variants the new arm sits between must keep their classification.
    #[test]
    fn other_errors_keep_their_codes() {
        assert_eq!(
            ErrorCode::from(&DataFusionError::Plan("bad plan".to_string())),
            ErrorCode::QueryPlanningError
        );
        assert_eq!(
            ErrorCode::from(&DataFusionError::Execution("boom".to_string())),
            ErrorCode::QueryExecutionError
        );
        assert_eq!(
            ErrorCode::from(&DataFusionError::Internal("bug".to_string())),
            ErrorCode::InternalError
        );
    }

    /// A query over an HTTP dataset's request bound is refused while planning which
    /// requests to send, so it keeps the planning code it had as a `Plan` error, by
    /// its type and however it is wrapped. Other external errors keep theirs.
    #[test]
    fn a_request_bound_refusal_is_a_planning_error() {
        let bound = DataFusionError::Context(
            "scan".to_string(),
            Box::new(DataFusionError::External(Box::new(
                data_components::http::provider::Error::TooManyRequests {
                    message: "a reworded request-bound refusal".to_string(),
                },
            ))),
        );
        assert_eq!(ErrorCode::from(&bound), ErrorCode::QueryPlanningError);
        assert_eq!(
            ErrorCode::from(&DataFusionError::External(Box::new(std::io::Error::other(
                "set `max_request_partitions`"
            )))),
            ErrorCode::QueryExecutionError
        );
    }

    /// A query refused because a dataset it reads changed schema while it was planned
    /// returned no rows and runs once planned again, so it has the planning code whether
    /// the planner or a scan found the change, however it is wrapped. The same text
    /// without the type is not this refusal.
    #[test]
    fn a_schema_change_while_planning_is_a_planning_error() {
        use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use runtime_datafusion::error::{
            PlannedColumnChange, PlannedSchemaChanged, ScanSchemaChanged,
        };

        let planned = DataFusionError::External(Box::new(PlannedSchemaChanged {
            table: "t".to_string(),
            column: "c9".to_string(),
            change: PlannedColumnChange::Added,
        }));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        )]));
        let scanned = DataFusionError::Context(
            "scan".to_string(),
            Box::new(DataFusionError::Shared(Arc::new(
                DataFusionError::External(Box::new(ScanSchemaChanged {
                    table: "ev".to_string(),
                    column: "ts".to_string(),
                    old_type: DataType::Timestamp(TimeUnit::Microsecond, None),
                    new_type: DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    old_nullable: true,
                    new_nullable: true,
                    planned: Arc::clone(&schema),
                    captured: schema,
                    origin: None,
                })),
            ))),
        );
        assert_eq!(ErrorCode::from(&planned), ErrorCode::QueryPlanningError);
        assert_eq!(ErrorCode::from(&scanned), ErrorCode::QueryPlanningError);
        assert_eq!(
            ErrorCode::from(&DataFusionError::External(Box::new(std::io::Error::other(
                planned.to_string()
            )))),
            ErrorCode::QueryExecutionError
        );
    }
}
