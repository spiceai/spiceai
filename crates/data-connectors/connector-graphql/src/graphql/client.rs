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

use runtime_rate_control::{RateController, RequestOutcome};
use token_provider::TokenProvider;
use tokio::sync::Semaphore;
use {crate::graphql::InvalidPaginationRegexSnafu, data_components::rate_limit::RateLimiter};

use super::{
    ArrowInternalSnafu, Error, ErrorChecker, PAGE_RETRY_MAX_ATTEMPTS, RefusalKind,
    ReqwestInternalSnafu, Result, error_retry_after, is_gateway_error, is_retriable_error,
    response::{
        ResponseBodyFormat, classify_response_body, json_parse_failure_detail,
        retry_after_from_headers, unexpected_response_error,
    },
    should_shrink_page_size,
};
use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Schema, SchemaRef},
    error::ArrowError,
    json::{ReaderBuilder, reader::infer_json_schema_from_iterator},
};
use data_connector_api::declared_types::with_declared_types;
use graphql_parser::query::{
    Definition, Document, Field, InlineFragment, OperationDefinition, Query, Selection,
    SelectionSet, Text, parse_query,
};
use regex::Regex;
use reqwest::{RequestBuilder, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use snafu::ResultExt;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::{cmp::min, fmt::Display, io::Cursor, sync::Arc, time::Instant};
use util::fibonacci_backoff::FibonacciBackoffBuilder;
use util::{RetryError, retry};

use url::Url;

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::{error::DataFusionError, physical_plan::stream::RecordBatchReceiverStream};
use futures::future::try_join_all;

pub enum Auth {
    Basic(String, Option<String>),
    Bearer(Arc<dyn TokenProvider>),
    CustomHeader(reqwest::header::HeaderName, Arc<dyn TokenProvider>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum DuplicateBehavior {
    Error,
}

/// Fallback page size used by the gateway-error shrink path when the query
/// has no declared pagination argument. In practice this should never be hit
/// because the shrink path is only entered for paginated queries, but it
/// provides a safe upper bound if it ever is.
const GATEWAY_SHRINK_DEFAULT_PAGE_SIZE: usize = 100;

/// Absolute lower bound the gateway-error shrink path will apply. GitHub's
/// GraphQL API requires a pagination value of at least 1.
const GATEWAY_SHRINK_MIN_PAGE_SIZE: usize = 1;

/// Returns the next smaller page size along a reverse-Fibonacci sequence.
///
/// Mapping highest-to-lowest: `100 -> 55 -> 34 -> 21 -> 13 -> 8 -> 5 -> 3 -> 2 -> 1`.
///
/// A size that sits just above a rung (a configured page of 25, whose next
/// rung is 21) does not take that tiny step. The retry would ask for almost
/// the same page, and an upstream that already failed it fails again. Every
/// step removes at least a fifth of the page. Values at or below the minimum
/// stay at the minimum.
#[must_use]
fn reverse_fibonacci_shrink(current: usize) -> usize {
    // Reverse-Fibonacci ladder (descending).
    const LADDER: [usize; 10] = [100, 55, 34, 21, 13, 8, 5, 3, 2, 1];

    let mut candidate = GATEWAY_SHRINK_MIN_PAGE_SIZE;
    for &step in &LADDER {
        if step < current {
            candidate = step;
            // `step * 5 <= current * 4` is "at least a 20% cut".
            if step.saturating_mul(5) <= current.saturating_mul(4) {
                return step;
            }
        }
    }
    candidate
}

pub(crate) type UnnestHandler = Box<dyn Fn(&Value) -> Result<Vec<Value>> + Send + Sync>;

/// Nodes already emitted for this nested connection before a follow-up page.
/// Stamped on each follow-up connection so fan-out can tell a short last page
/// (prior pages already counted) from a truncated first page that claimed
/// `hasNextPage: false`. GitHub never sends this key.
pub const NESTED_DELIVERED_BEFORE_KEY: &str = "__spice_delivered_before";

pub enum UnnestBehavior {
    Depth(usize),
    Custom(UnnestHandler),
}

/// Follow-up pages for a connection nested under a GraphQL `node(id:)` parent.
///
/// GitHub (and similar APIs) cap a nested `first:` at 100 and will not paginate
/// that connection inside the parent list query. When `pageInfo.hasNextPage` is
/// set, the client fetches the remaining child pages one parent at a time so
/// the scan stays complete without re-reading every sibling.
#[derive(Debug, Clone)]
pub struct NestedConnectionPager {
    /// Response key of the nested connection, e.g. `reviews`.
    pub connection_key: &'static str,
    /// Parent field holding the GraphQL node id, e.g. `pull_request_id`.
    pub parent_id_key: &'static str,
    /// GraphQL type used in `... on Type`.
    pub type_condition: &'static str,
    /// Selection set inside `nodes { ... }` of a follow-up page.
    pub node_selection: &'static str,
    /// `first:` of each follow-up page. Must be the API's nested-connection max.
    pub page_size: u32,
}

impl NestedConnectionPager {
    fn next_page_query(&self, node_id: &str, cursor: &str) -> String {
        format!(
            r#"{{
                node(id: "{id}") {{
                    ... on {ty} {{
                        {conn}(first: {n}, after: "{cursor}") {{
                            pageInfo {{
                                hasNextPage
                                endCursor
                            }}
                            totalCount
                            nodes {{
                                {fields}
                            }}
                        }}
                    }}
                }}
            }}"#,
            id = escape_graphql_string(node_id),
            ty = self.type_condition,
            conn = self.connection_key,
            n = self.page_size,
            cursor = escape_graphql_string(cursor),
            fields = self.node_selection,
        )
    }
}

fn escape_graphql_string(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

/// Cursor pages to follow before calling it a loop, for an outer connection or a
/// nested one. A server that never clears `hasNextPage` must not hang the scan.
const MAX_PAGINATION_ITERATIONS: usize = 1000;

fn nested_connection<'a>(parent: &'a Value, pager: &NestedConnectionPager) -> Option<&'a Value> {
    parent.get(pager.connection_key)
}

fn nested_page_info<'a>(connection: &'a Value, field: &str) -> Option<&'a Value> {
    connection.get("pageInfo").and_then(|info| info.get(field))
}

fn nested_has_next(connection: &Value) -> bool {
    nested_page_info(connection, "hasNextPage")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

fn nested_end_cursor(connection: &Value) -> Option<&str> {
    nested_page_info(connection, "endCursor")
        .and_then(Value::as_str)
        .filter(|cursor| !cursor.is_empty())
}

fn nested_node_count(connection: &Value) -> usize {
    connection
        .get("nodes")
        .and_then(Value::as_array)
        .map_or(0, Vec::len)
}

impl std::fmt::Debug for UnnestBehavior {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UnnestBehavior::Depth(depth) => write!(f, "Depth({depth})"),
            UnnestBehavior::Custom(_) => write!(f, "Custom"),
        }
    }
}

#[derive(Debug)]
pub struct UnnestParameters {
    behavior: UnnestBehavior,
    duplicate_behavior: DuplicateBehavior,
}

/// [`PageInfo`] for pagination, following the [GraphQL Cursor Connections Specification](https://relay.dev/graphql/connections.htm#sec-undefined.PageInfo).
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PageInfo {
    #[serde(default)]
    pub has_next_page: bool,

    #[serde(default)]
    pub has_previous_page: bool,
    pub start_cursor: Option<String>,
    pub end_cursor: Option<String>,
}

impl PageInfo {
    /// Based on the pagination, returns the appropriate cursor.
    ///
    /// Example:
    /// ```rust
    /// use serde_json;
    /// use connector_graphql::graphql::client::PageInfo;
    ///
    /// let info = serde_json::from_str(r#"{"hasNextPage": true, "endCursor": "cursor_abc"}"#).unwrap();
    /// assert_eq!(
    ///  info.cursor_from_pagination(&PaginationArgument::First(10)),
    ///  Some("cursor_abc".to_string())
    /// );
    ///
    /// assert_eq!(
    ///  info.cursor_from_pagination(&PaginationArgument::Last(10)),
    ///  None
    /// );
    /// ```
    fn cursor_from_pagination(&self, arg: &PaginationArgument) -> Option<String> {
        match arg {
            PaginationArgument::First(_) => {
                if self.has_next_page {
                    self.end_cursor.clone()
                } else {
                    None
                }
            }
            PaginationArgument::Last(_) => {
                if self.has_previous_page {
                    self.start_cursor.clone()
                } else {
                    None
                }
            }
        }
    }
}

/// Why a page that says more rows follow gives no way to request them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PaginationStall {
    /// The page's cursor is absent, null, empty, or not a string.
    NoCursor,
    /// The page's cursor is the one it was itself requested with.
    RepeatedCursor,
}

impl std::fmt::Display for PaginationStall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            PaginationStall::NoCursor => "returned no cursor to request them with",
            PaginationStall::RepeatedCursor => "returned the cursor it had just been sent",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PaginationArgument {
    /// paginating via `fn(first: usize, after: String)`
    First(usize),
    /// paginating via `fn(last: usize, before: String)`
    Last(usize),
}

impl std::fmt::Display for PaginationArgument {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PaginationArgument::First(z) => write!(f, "first: {z}"),
            PaginationArgument::Last(z) => write!(f, "last: {z}"),
        }
    }
}

impl PaginationArgument {
    /// Formats the pagination arguments to be inserted into a Graphql variable.
    /// The cursor is opaque server data, so it is escaped into the string literal.
    ///
    /// Example:
    /// ```rust
    /// use connector_graphql::graphql::client::PaginationArgument;
    /// assert_eq!(
    ///   PaginationArgument::Last(10).format_arguments(None),
    ///   "last: 10"
    /// );
    /// assert_eq!(
    ///   PaginationArgument::First(10).format_arguments(Some("cursor_abc".to_string())),
    ///   "first: 10, after: \"cursor_abc\""
    /// );
    /// ```
    fn format_arguments(&self, cursor: Option<String>) -> String {
        match (self, cursor.map(|c| escape_graphql_string(&c))) {
            (PaginationArgument::First(z), Some(c)) => {
                format!(r#"first: {z}, after: "{c}""#)
            }
            (PaginationArgument::First(z), None) => {
                format!("first: {z}")
            }
            (PaginationArgument::Last(z), Some(c)) => {
                format!("last: {z}, before: \"{c}\"")
            }
            (PaginationArgument::Last(z), None) => {
                format!("last: {z}")
            }
        }
    }

    fn with_limit(&self, limit: usize) -> Self {
        match self {
            PaginationArgument::First(z) => PaginationArgument::First(min(*z, limit)),
            PaginationArgument::Last(z) => PaginationArgument::Last(min(*z, limit)),
        }
    }

    fn size(&self) -> usize {
        match self {
            PaginationArgument::First(z) | PaginationArgument::Last(z) => *z,
        }
    }

    /// Validates that a `pageInfo` field is valid for [`PaginationArgument`].
    fn validate_page_info<'a, T: Text<'a>>(&self, f: &Field<'a, T>) -> Result<(), String> {
        let mut has_next_page = false;
        let mut has_previous_page = false;
        let mut start_cursor = false;
        let mut end_cursor = false;

        // Find which values are present in the pageInfo field
        f.selection_set.items.iter().for_each(|s| {
            if let Selection::Field(f) = s {
                match f.name.as_ref() {
                    "hasNextPage" => has_next_page = true,
                    "hasPreviousPage" => has_previous_page = true,
                    "startCursor" => start_cursor = true,
                    "endCursor" => end_cursor = true,
                    _ => (),
                }
            }
        });

        // Check present fields are consistent with the pagination argument.
        match &self {
            PaginationArgument::First(_) => {
                if !has_next_page || !end_cursor {
                    return Err("'pageInfo' field needs both 'hasNextPage' and 'endCursor' for forward pagination.".to_string());
                }
                Ok(())
            }
            PaginationArgument::Last(_) => {
                if !has_previous_page || !start_cursor {
                    return Err("'pageInfo' field needs both 'hasPreviousPage' and 'startCursor' for backward pagination.".to_string());
                }
                Ok(())
            }
        }
    }
}

/// Try to convert a [`Field`] into a [`PaginationArgument`]. Assumes the field has a valid pagination
/// argument with one of the following arguments: `first`, `last`.
impl<'a, T: Text<'a>> TryInto<PaginationArgument> for &Field<'a, T> {
    type Error = String;

    fn try_into(self) -> std::result::Result<PaginationArgument, Self::Error> {
        let pag_arg_opt = self.arguments.iter().find_map(|(arg, v)| {
            let z = match v {
                graphql_parser::query::Value::Int(z) => z.as_i64(),
                _ => None,
            }?;

            let n: usize = z.try_into().ok()?;

            match arg.as_ref() {
                "first" => Some(PaginationArgument::First(n)),
                "last" => Some(PaginationArgument::Last(n)),
                _ => None,
            }
        });
        match pag_arg_opt {
            Some(page_arg) => Ok(page_arg),
            None => Err("Invalid pagination argument".to_string()),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
struct FieldArgument {
    name: String,
    value: String,
}

impl Display for FieldArgument {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{name}: {value}", name = self.name, value = self.value)
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct PaginationParameters {
    resource_name: String,
    pub pagination_argument: PaginationArgument,
    other_arguments: Vec<FieldArgument>,
    page_info_path: Option<String>,
}

struct FieldArguments {
    args: String,
}

impl PaginationParameters {
    #[must_use]
    fn parameters_string(
        &self,
        limit: Option<usize>,
        cursor: Option<String>,
        page_size_override: Option<usize>,
    ) -> FieldArguments {
        // Apply the page size override (if any) BEFORE the user-visible limit so we
        // never ask for more rows per page than `page_size_override`, even when the
        // caller's remaining `limit` is larger.
        //
        // Clamp the page-size-override path to a minimum of 1 (GitHub GraphQL and
        // most connection-style APIs reject `first: 0` / `last: 0`), but never
        // clamp an explicit user-provided `limit` — in particular, `Some(0)`
        // must be preserved to honor `LIMIT 0` semantics rather than silently
        // fetching a row.
        let effective_limit = match (limit, page_size_override) {
            (Some(0), _) => Some(0),
            (Some(l), Some(p)) => Some(std::cmp::max(std::cmp::min(l, p), 1)),
            (Some(l), None) => Some(l),
            (None, Some(p)) => Some(std::cmp::max(p, 1)),
            (None, None) => None,
        };

        let pagination_argument = self
            .pagination_argument
            .with_limit(effective_limit.unwrap_or(usize::MAX));

        if self.other_arguments.is_empty() {
            FieldArguments {
                args: pagination_argument.format_arguments(cursor),
            }
        } else {
            let mut args = self
                .other_arguments
                .iter()
                .map(std::string::ToString::to_string)
                .collect::<Vec<String>>();

            tracing::debug!("GraphQL found other arguments: {}", args.join(", "));

            args.push(pagination_argument.format_arguments(cursor));

            let args = args.join(", ");

            FieldArguments { args }
        }
    }
}

impl PaginationParameters {
    /// Parses the GraphQL query and returns the appropriate [`PaginationParameters`] if the query
    /// contains a `pageInfo` field (and therefore involved pagination). Alongside the parameters,
    /// it also infers the standard JSON pointer to the paginated data as expected when
    /// [streaming over HTTP](https://graphql.org/learn/serving-over-http/#response).
    ///
    /// If the query does not contain a `pageInfo` field, it returns `None` and cannot infer the JSON pointer.
    ///
    /// The GraphQL query should be the only other field at the depth of the `pageInfo` field.
    ///
    /// ### Example:
    ///
    /// **Valid**:
    /// ```graphql
    /// query {
    ///    users(first: 10) {
    ///      node {
    ///        id
    ///        name
    ///        email
    ///      }
    ///      pageInfo {
    ///        hasNextPage
    ///        endCursor
    ///      }
    ///    }
    /// }
    /// ```
    ///
    /// **Invalid**:
    /// ```graphql
    /// query {
    ///    users(first: 10) {
    ///      node {
    ///        id
    ///        name
    ///        email
    ///      }
    ///      edges {
    ///        friends {
    ///          id
    ///          name
    ///      }
    ///      pageInfo {
    ///        hasNextPage
    ///        endCursor
    ///      }
    ///    }
    /// }
    /// ```
    ///
    /// A user must explicitly provider the JSON pointer for the latter example (e.g. when calling [`GraphQLClient::new`]).
    ///
    #[must_use]
    pub fn parse(ast: &Document<'_, String>) -> (Option<Self>, Option<String>) {
        // Start traversing the query's operation definitions
        for def in ast.definitions.clone() {
            let selections = match def {
                Definition::Operation(OperationDefinition::Query(Query {
                    selection_set, ..
                })) => selection_set.items,
                Definition::Operation(OperationDefinition::SelectionSet(SelectionSet {
                    items,
                    ..
                })) => items,
                _ => continue,
            };

            if let (Some(found_path), inferred_json_pointer) =
                Self::find_in_selection_set(&selections, "", None)
            {
                return (Some(found_path), inferred_json_pointer);
            }
        }
        (None, None)
    }

    // Recursive function to traverse the AST and find the pageInfo field
    fn find_in_selection_set<'a, T: Text<'a> + std::fmt::Debug>(
        selections: &[Selection<'a, T>],
        current_path: &str,
        parent_field: Option<&Field<'a, T>>,
    ) -> (Option<PaginationParameters>, Option<String>) {
        tracing::trace!("For PaginationParameters, searching json_pointer path: {current_path}");
        for selection in selections {
            match selection {
                graphql_parser::query::Selection::FragmentSpread(_) => {}
                graphql_parser::query::Selection::InlineFragment(InlineFragment {
                    selection_set,
                    ..
                }) => {
                    if let (Some(solution), inferred_json_pointer) = Self::find_in_selection_set(
                        &selection_set.items,
                        current_path,
                        parent_field,
                    ) {
                        return (Some(solution), inferred_json_pointer);
                    }
                }
                graphql_parser::query::Selection::Field(field) => {
                    let field_name = field.name.as_ref();
                    // Use alias when present — the JSON response uses aliases as keys.
                    let response_key = field
                        .alias
                        .as_ref()
                        .map_or_else(|| field_name, |a| a.as_ref());
                    let new_path = format!("{current_path}/{response_key}");

                    // End of recursion, `pageInfo` field found
                    if field_name == "pageInfo" {
                        tracing::debug!("For PaginationParameters, found `pageInfo` at {new_path}");
                        let Some(parent_field) = parent_field else {
                            tracing::warn!("Invalid parent field");
                            return (None, None);
                        };

                        // Find the JSON pointer to the data field next to the `pageInfo` field.
                        let data_field = selections.iter().find_map(|s| match s {
                            Selection::Field(f) => {
                                if f.name == "pageInfo".into() {
                                    None
                                } else {
                                    Some(f)
                                }
                            }
                            _ => None,
                        });

                        if data_field.is_none() {
                            tracing::debug!(
                                "No appropriate data field found next to pageInfo field."
                            );
                        }

                        let json_pointer = data_field.map(|f| {
                            let key = f
                                .alias
                                .as_ref()
                                .map_or_else(|| f.name.as_ref(), |a| a.as_ref());
                            format!("/data{current_path}/{key}")
                        });

                        let pagination_argument =
                            match TryInto::<PaginationArgument>::try_into(parent_field) {
                                Ok(pagination_argument) => pagination_argument,
                                Err(e) => {
                                    tracing::warn!("Invalid pagination argument from field: {e}");
                                    return (None, None);
                                }
                            };

                        tracing::debug!("pagination_argument: {pagination_argument}");

                        let other_arguments = parent_field
                            .arguments
                            .iter()
                            .filter_map(|(k, v)| match k.as_ref() {
                                "first" | "last" | "after" | "before" => None,
                                _ => Some(FieldArgument {
                                    name: k.as_ref().to_string(),
                                    value: v.to_string(),
                                }),
                            })
                            .collect();

                        // Check [`PaginationArgument`] and `pageInfo` fields are consistent.
                        if let Err(e) = pagination_argument.validate_page_info(field) {
                            tracing::warn!(
                                "GraphQL query has pagination specified ({pagination_argument}), but invalid pagination fields: {e}"
                            );
                            return (None, None);
                        }

                        return (
                            Some(PaginationParameters {
                                resource_name: parent_field.name.as_ref().to_string(),
                                page_info_path: Some(new_path),
                                pagination_argument,
                                other_arguments,
                            }),
                            json_pointer,
                        );
                    }

                    // Recurse into nested selection sets
                    if let (Some(solution), inferred_json_pointer) = Self::find_in_selection_set(
                        &field.selection_set.items,
                        &new_path,
                        Some(field),
                    ) {
                        return (Some(solution), inferred_json_pointer);
                    }
                }
            }
        }
        (None, None)
    }

    fn apply(
        &self,
        query: &str,
        limit: Option<usize>,
        cursor: Option<String>,
        page_size_override: Option<usize>,
    ) -> Result<String> {
        let pattern = format!(r"{}\s*\(.*\)", self.resource_name);
        let regex = Regex::new(&pattern).context(InvalidPaginationRegexSnafu {
            resource_name: self.resource_name.clone(),
        })?;

        let arguments = self.parameters_string(limit, cursor, page_size_override);

        let new_query = regex.replace(
            query,
            format!(
                "{resource_name} ({arguments})",
                arguments = arguments.args,
                resource_name = self.resource_name,
            ),
        );

        Ok(new_query.to_string())
    }

    fn get_next_cursor_from_response(&self, response: &Value) -> Option<String> {
        let Some(page_info_path) = &self.page_info_path else {
            return None;
        };

        let page_info: PageInfo = response
            .pointer(&format!("/data{page_info_path}"))
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .ok()
            .flatten()?;

        page_info.cursor_from_pagination(&self.pagination_argument)
    }

    /// Whether the page says more rows follow it, in the direction the query pages.
    ///
    /// Read apart from the cursor, so that a `pageInfo` whose cursor cannot be used is told
    /// from one that ends the pages.
    fn more_rows_follow(&self, response: &Value) -> bool {
        let flag = match self.pagination_argument {
            PaginationArgument::First(_) => "hasNextPage",
            PaginationArgument::Last(_) => "hasPreviousPage",
        };
        self.page_info_path
            .as_ref()
            .and_then(|path| response.pointer(&format!("/data{path}/{flag}")))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    /// The cursor of the page after this one, or why there is none though more rows follow.
    /// `requested` is the cursor this page was requested with.
    fn next_page(
        &self,
        response: &Value,
        requested: Option<&str>,
    ) -> (Option<String>, Option<PaginationStall>) {
        let next = self
            .get_next_cursor_from_response(response)
            .filter(|cursor| !cursor.is_empty());
        match next {
            Some(next) if requested == Some(next.as_str()) => {
                (None, Some(PaginationStall::RepeatedCursor))
            }
            Some(next) => (Some(next), None),
            None if self.more_rows_follow(response) => (None, Some(PaginationStall::NoCursor)),
            None => (None, None),
        }
    }
}

fn unnest_json_object_duplicate_columns(
    new_object: &mut Map<String, Value>,
    key: String,
    duplicate_behavior: &DuplicateBehavior,
) -> Result<String> {
    match duplicate_behavior {
        DuplicateBehavior::Error => {
            if new_object.contains_key(&key) {
                return Err(Error::InvalidObjectAccess {
                    message: format!("Column '{key}' already exists in the object."),
                });
            }

            Ok(key)
        }
    }
}

pub fn unnest_json_object_to_depth(
    object: Value,
    depth: usize,
    duplicate_behavior: &DuplicateBehavior,
) -> Result<Vec<Value>> {
    match object {
        Value::Object(mut new_object) => {
            // setup some loop controls
            let mut depth_counter = 0;

            loop {
                if depth_counter >= depth {
                    break; // break if we've hit the unnest depth limit
                }

                // Move nested object entries up into the root; drop the parent keys.
                let mut additions = Vec::new();
                let mut remaining = Map::with_capacity(new_object.len());

                for (key, value) in new_object {
                    match value {
                        Value::Object(inner_obj) => {
                            additions.reserve(inner_obj.len());
                            for (inner_key, inner_value) in inner_obj {
                                additions.push((inner_key, inner_value));
                            }
                        }
                        other => {
                            remaining.insert(key, other);
                        }
                    }
                }

                new_object = remaining;

                if additions.is_empty() {
                    break; // break if there's nothing else to do
                }

                // add the staged additions back to the root object
                for (key, value) in additions {
                    let new_key = unnest_json_object_duplicate_columns(
                        &mut new_object,
                        key,
                        duplicate_behavior,
                    )?;

                    new_object.insert(new_key, value);
                }

                // increment the depth counter
                depth_counter += 1;
            }

            Ok(vec![Value::Object(new_object)])
        }
        Value::Array(arr) => Ok(arr),
        other => Err(Error::InvalidObjectAccess {
            // unnesting any other type is invalid
            message: format!("Unsupported unnest type: {}", json_type_name(&other)),
        }),
    }
}

fn unnest_json_object(unnest_parameters: &UnnestParameters, object: Value) -> Result<Vec<Value>> {
    match unnest_parameters.behavior {
        UnnestBehavior::Depth(depth) => {
            unnest_json_object_to_depth(object, depth, &unnest_parameters.duplicate_behavior)
        }
        UnnestBehavior::Custom(ref func) => func(&object),
    }
}

fn unnest_json_objects(
    unnest_parameters: &UnnestParameters,
    objects: Vec<Value>,
) -> Result<Vec<Value>> {
    Ok(objects
        .into_iter()
        .map(|obj| unnest_json_object(unnest_parameters, obj))
        .collect::<Result<Vec<Vec<_>>>>()?
        .into_iter()
        .flatten()
        .collect())
}

pub struct GraphQLClient {
    client: reqwest::Client,
    /// The egress policy requests follow their redirects under, and whether a redirect may
    /// leave the endpoint's origin; see [`GraphQLClient::with_egress`].
    egress: http_egress::Egress,
    on_origin_change: http_egress::OnOriginChange,
    /// The query memory pool every response body is charged to while it is held.
    memory_pool: Arc<dyn MemoryPool>,
    /// The dataset this client reads for, which a refused response names.
    dataset: Option<Arc<str>>,
    /// The connector whose documentation page a refused response links.
    connector: &'static str,
    endpoint: Url,
    pub(crate) json_pointer: Option<Arc<str>>,
    unnest_parameters: UnnestParameters,
    auth: Option<Auth>,
    schema: Option<SchemaRef>,
    /// The types the dataset declares for its columns, applied to an inferred schema.
    declared_types: Option<SchemaRef>,
    rate_limiter: Option<Arc<dyn RateLimiter>>,
    rate_controller: Option<Arc<RateController>>,
    semaphore: Option<Arc<Semaphore>>,
    nested_pager: Option<NestedConnectionPager>,
}

#[derive(Clone)]
pub struct GraphQLQuery {
    _source_query: Arc<str>,
    ast: Document<'static, String>,
    pub json_pointer: Option<Arc<str>>,
    pub pagination_parameters: Option<PaginationParameters>,
}

impl TryFrom<Arc<str>> for GraphQLQuery {
    type Error = super::Error;

    fn try_from(query: Arc<str>) -> Result<Self, self::Error> {
        // Validate query is not empty or whitespace only
        if query.trim().is_empty() {
            tracing::debug!("GraphQL query validation failed: Query is empty");
            return Err(super::Error::InvalidGraphQLQuery {
                message: "Query cannot be empty".to_string(),
                line: 0,
                column: 0,
                query: query.to_string(),
            });
        }

        // SAFETY: We're transmuting the lifetime to 'static and this is safe because:
        // 1. The reference won't outlive the GraphQLQuery struct and we don't give it out as a static reference
        // 2. The source Arc is kept alive as long as the GraphQLQuery exists
        // 3. Arc guarantees the data remains at the same address
        //
        // This wouldn't be required if Rust had proper support for self-referencing structs.
        let query_ref: &'static str = unsafe { std::mem::transmute::<&str, &'static str>(&query) };

        let ast = parse_query::<String>(query_ref).map_err(|_| {
            tracing::debug!("GraphQL query parse failed. Query:\n{query}");
            super::Error::InvalidGraphQLQuery {
                message: "Failed to parse GraphQL query".to_string(),
                line: 0,
                column: 0,
                query: query.to_string(),
            }
        })?;

        let (pagination_parameters, json_pointer) = PaginationParameters::parse(&ast);

        Ok(Self {
            _source_query: query,
            ast,
            json_pointer: json_pointer.map(Arc::from),
            pagination_parameters,
        })
    }
}

impl GraphQLQuery {
    #[must_use]
    pub fn with_json_pointer(mut self, json_pointer: Arc<str>) -> Self {
        // Validate JSON pointer format (should start with / or be empty)
        if !json_pointer.is_empty() && !json_pointer.starts_with('/') {
            tracing::warn!("JSON pointer '{}' should start with '/'.", json_pointer);
        }
        self.json_pointer = Some(json_pointer);
        self
    }

    pub fn to_string(&self, limit: Option<usize>, cursor: Option<String>) -> Result<String> {
        self.to_string_with_page_size(limit, cursor, None)
    }

    /// Render the query to a string, optionally overriding the per-page size
    /// of the top-level paginated connection.
    ///
    /// `page_size_override` clamps the effective `first:` / `last:` value so
    /// that a single page never requests more than `page_size_override` rows.
    /// Unlike `limit`, it does not bound the total number of rows returned
    /// across all pages; cursor-driven pagination still continues normally.
    pub fn to_string_with_page_size(
        &self,
        limit: Option<usize>,
        cursor: Option<String>,
        page_size_override: Option<usize>,
    ) -> Result<String> {
        let query = self.ast.to_string();

        Ok(
            if let Some(pagination_parameters) = &self.pagination_parameters {
                pagination_parameters.apply(&query, limit, cursor, page_size_override)?
            } else {
                query
            },
        )
    }

    #[must_use]
    pub fn limit_reached(&self, limit: Option<usize>, record_count: usize) -> bool {
        if let Some(limit) = limit {
            record_count >= limit
        } else {
            false
        }
    }

    #[must_use]
    pub fn ast(&self) -> &Document<'_, String> {
        // SAFETY: We can safely transmute back to a shorter lifetime
        unsafe {
            std::mem::transmute::<&Document<'static, String>, &Document<'_, String>>(&self.ast)
        }
    }

    #[must_use]
    pub fn ast_mut(&mut self) -> &mut Document<'_, String> {
        // SAFETY: We can safely transmute back to a shorter lifetime
        unsafe {
            std::mem::transmute::<&mut Document<'static, String>, &mut Document<'_, String>>(
                &mut self.ast,
            )
        }
    }
}

#[derive(Debug)]
pub(crate) struct GraphQLQueryResult {
    pub(crate) records: Vec<RecordBatch>,
    limit_reached: bool,
    pub(crate) schema: SchemaRef,
    cursor: Option<String>,
    /// Set when more rows follow this page but cannot be requested. The scan fails unless
    /// the rows it has already satisfy its limit.
    stall: Option<PaginationStall>,
}

impl GraphQLClient {
    /// Feed a request outcome to the origin's adaptive rate controller. A no-op
    /// when the origin has no rate limit configured.
    fn record_adaptive_outcome(&self, outcome: RequestOutcome) {
        if let Some(rate_controller) = &self.rate_controller {
            rate_controller.record_outcome(outcome);
        }
    }

    #[expect(clippy::too_many_arguments)]
    pub fn new(
        client: reqwest::Client,
        memory_pool: Arc<dyn MemoryPool>,
        endpoint: Url,
        json_pointer: Option<&str>,
        token: Option<Arc<dyn TokenProvider>>,
        user: Option<String>,
        pass: Option<String>,
        unnest_behavior: UnnestBehavior,
        schema: Option<SchemaRef>,
        rate_limiter: Option<Arc<dyn RateLimiter>>,
        rate_controller: Option<Arc<RateController>>,
        semaphore: Option<Arc<Semaphore>>,
        auth_header: Option<reqwest::header::HeaderName>,
    ) -> Result<Self> {
        // Validate unnest depth to prevent excessive recursion
        if let UnnestBehavior::Depth(depth) = &unnest_behavior
            && *depth > 50
        {
            return Err(Error::InvalidObjectAccess {
                message: format!("Unnest depth of {depth} exceeds maximum allowed depth of 50"),
            });
        }

        let auth = match (auth_header, token, user, pass) {
            // Custom header with token takes precedence when both are configured
            (Some(header_name), Some(token), _, _) => Some(Auth::CustomHeader(header_name, token)),
            // Bearer token without custom header
            (None, Some(token), _, _) => Some(Auth::Bearer(token)),
            // When no token is available but a username is provided, use Basic auth
            // regardless of whether a custom auth header was configured
            (Some(_), None, Some(user), pass) => {
                tracing::warn!(
                    "Custom auth header is configured without an auth token; falling back to Basic auth"
                );
                Some(Auth::Basic(user, pass))
            }
            (_, None, Some(user), pass) => Some(Auth::Basic(user, pass)),
            // Custom auth header configured without any credentials
            (Some(_), None, None, _) => {
                tracing::warn!(
                    "Custom auth header is configured but no credentials are provided; requests will be unauthenticated"
                );
                None
            }
            // No authentication configured
            _ => None,
        };

        let unnest_parameters = UnnestParameters {
            behavior: unnest_behavior,
            duplicate_behavior: DuplicateBehavior::Error,
        };

        let json_pointer = json_pointer.map(|p| {
            // Validate JSON pointer format
            if !p.is_empty() && !p.starts_with('/') {
                tracing::warn!("JSON pointer '{}' should start with '/'.", p);
            }
            Arc::from(p)
        });

        Ok(Self {
            client,
            egress: http_egress::Egress::default(),
            on_origin_change: http_egress::OnOriginChange::Follow,
            memory_pool,
            dataset: None,
            connector: "graphql",
            endpoint,
            json_pointer,
            unnest_parameters,
            auth,
            schema,
            declared_types: None,
            rate_limiter,
            rate_controller,
            semaphore,
            nested_pager: None,
        })
    }

    /// Follow redirects under `egress`, the state the client's resolver was built with by
    /// [`http_egress::configure`]. Every request is sent through [`http_egress::send`], so the
    /// configured credentials reach only the endpoint's origin, and with
    /// [`http_egress::OnOriginChange::Refuse`] a redirect that leaves it fails the request; with
    /// a client that follows redirects itself, `send` sees no redirect to apply the policy to.
    #[must_use]
    pub(crate) fn with_egress(
        mut self,
        egress: http_egress::Egress,
        on_origin_change: http_egress::OnOriginChange,
    ) -> Self {
        self.egress = egress;
        self.on_origin_change = on_origin_change;
        self
    }

    /// The error for a response body that could not be read: a failed read is reported as
    /// before, and a refused or undecodable body names the endpoint's origin.
    fn response_body_error(&self, source: http_body_limit::Error) -> Error {
        match source {
            http_body_limit::Error::Read { source } => Error::ReqwestInternal { source },
            source => Error::ResponseBody {
                endpoint: self.endpoint.origin().ascii_serialization(),
                dataset: self.dataset_label(),
                connector: self.connector,
                source,
            },
        }
    }

    /// `dataset 'name'`, or `this dataset` when the client has no dataset name.
    fn dataset_label(&self) -> String {
        self.dataset.as_deref().map_or_else(
            || "this dataset".to_string(),
            |name| format!("dataset '{name}'"),
        )
    }

    /// The error a scan reports for a failed page: a response refused as a compression bomb
    /// keeps its type, so callers classify it as a refusal of the data (see
    /// `data_components::refusal`); any other failure keeps its message, after the dataset's
    /// name when the message does not give it.
    fn scan_error(&self, error: Error) -> DataFusionError {
        if data_components::refusal::is_compression_refusal(&error) {
            return DataFusionError::External(Box::new(error));
        }
        DataFusionError::Execution(match error {
            Error::ResponseBody { .. } | Error::IncompletePages { .. } => error.to_string(),
            error => format!(
                "Failed to query {} ({}). {error}",
                self.dataset_label(),
                self.connector
            ),
        })
    }

    #[must_use]
    pub(crate) fn with_source(
        mut self,
        dataset: Option<Arc<str>>,
        connector: &'static str,
    ) -> Self {
        self.dataset = dataset;
        self.connector = connector;
        self
    }

    #[must_use]
    pub(crate) fn with_nested_pager(mut self, pager: Option<NestedConnectionPager>) -> Self {
        self.nested_pager = pager;
        self
    }

    #[must_use]
    pub(crate) fn with_declared_types(mut self, declared_types: Option<SchemaRef>) -> Self {
        self.declared_types = declared_types;
        self
    }

    /// Resolve the schema a page's rows are parsed with: per-query override, then the schema
    /// configured on the client, then inference from the rows themselves with the dataset's
    /// declared types applied.
    ///
    /// An empty `rows` means there is nothing to infer from, so the last step yields an empty
    /// schema rather than guessing one.
    fn json_schema(
        &self,
        schema_override: Option<&SchemaRef>,
        rows: &[Value],
    ) -> Result<SchemaRef> {
        if let Some(schema) = schema_override.or(self.schema.as_ref()) {
            return Ok(Arc::clone(schema));
        }

        if rows.is_empty() {
            tracing::debug!("Cannot infer schema from empty array, using empty schema");
            return Ok(Arc::new(arrow::datatypes::Schema::empty()));
        }

        // Arrow's inference error quotes the values it could not reconcile, so only a
        // structural description of the records is reported.
        let inferred =
            infer_json_schema_from_iterator(rows.iter().map(Result::Ok)).map_err(|_| {
                Error::RecordSchemaMismatch {
                    message: schema_inference_failure_message(rows),
                }
            })?;
        Ok(with_declared_types(
            Arc::new(inferred),
            self.declared_types.as_deref(),
        ))
    }

    /// The error for a response row that does not decode into `Self`'s schema. A type taken
    /// from the first response is only as wide as the values it held, which the dataset can
    /// widen; a configured schema is not the user's to change.
    ///
    /// `diagnosis` names the field and the types (see [`record_schema_mismatch_message`]).
    /// Arrow's own decode error quotes the value that failed, so it is not part of either
    /// error.
    fn row_decode_error(&self, diagnosis: String) -> Error {
        if self.schema.is_some() {
            return Error::RecordSchemaMismatch { message: diagnosis };
        }
        Error::ValueDoesNotFitColumn {
            dataset: self.dataset_label(),
            message: diagnosis,
        }
    }

    #[must_use]
    pub(crate) fn configured_schema(&self) -> Option<SchemaRef> {
        self.schema.as_ref().map(Arc::clone)
    }

    pub(crate) async fn execute(
        &self,
        query: &GraphQLQuery,
        schema: Option<SchemaRef>,
        limit: Option<usize>,
        cursor: Option<String>,
        error_checker: Option<ErrorChecker>,
        query_cost: Option<u32>,
    ) -> Result<GraphQLQueryResult> {
        Self::execute_with_retry(
            self,
            query,
            schema,
            limit,
            cursor,
            error_checker,
            query_cost,
        )
        .await
    }

    /// Runs a query for its error signal alone and discards the payload.
    ///
    /// A health check asks one question: does the resource exist, and can these
    /// credentials see it. Its response is a probe — an id and a name — not a
    /// row, so parsing it with the table's schema and unnest can only invent
    /// failures. The probe carries none of the columns the table declares, and
    /// one the table declares non-null then reads back as an unmasked null,
    /// failing a dataset whose data is fine. Every check that answers the
    /// health question runs before the payload is parsed, so stopping there is
    /// the whole check.
    pub(crate) async fn execute_health_check(
        &self,
        query: &GraphQLQuery,
        error_checker: Option<ErrorChecker>,
    ) -> Result<()> {
        let response = self
            .fetch_checked_with_retry(query, error_checker, None, None, false)
            .await?;

        check_health_payload(self.resolve_json_pointer(query)?, &response)
    }

    #[expect(clippy::too_many_arguments)]
    async fn execute_inner(
        &self,
        query: &GraphQLQuery,
        schema: Option<SchemaRef>,
        limit: Option<usize>,
        cursor: Option<String>,
        error_checker: Option<ErrorChecker>,
        query_cost: Option<u32>,
        close_connection: bool,
        page_size_override: Option<usize>,
    ) -> Result<GraphQLQueryResult> {
        let response = self
            .fetch_checked(
                query,
                limit,
                cursor.as_deref(),
                error_checker.clone(),
                query_cost,
                close_connection,
                page_size_override,
            )
            .await?;

        self.process_response(
            query,
            schema.as_ref(),
            limit,
            cursor.as_deref(),
            &response,
            error_checker,
            query_cost,
        )
        .await
    }

    /// Sends one query and returns its decoded response once every check that can
    /// fail the request as a whole has passed: the HTTP status, the GraphQL
    /// `errors` array, and the connector's own error checker.
    ///
    /// Split from [`Self::execute_inner`] because a health check wants exactly
    /// this and nothing after it — see [`Self::execute_health_check`].
    #[expect(clippy::too_many_arguments)]
    async fn fetch_checked(
        &self,
        query: &GraphQLQuery,
        limit: Option<usize>,
        cursor: Option<&str>,
        error_checker: Option<ErrorChecker>,
        query_cost: Option<u32>,
        close_connection: bool,
        page_size_override: Option<usize>,
    ) -> Result<serde_json::Value> {
        // Validate cursor if present
        if let Some(cursor_val) = cursor {
            if cursor_val.is_empty() {
                tracing::warn!("Empty cursor provided, this may cause unexpected behavior");
            }
            if cursor_val.len() > 10000 {
                return Err(Error::InvalidObjectAccess {
                    message: format!(
                        "Cursor is too long ({} bytes). This may indicate a malformed cursor.",
                        cursor_val.len()
                    ),
                });
            }
        }

        // Check rate limit before executing the query
        let github_rate_limit_started = Instant::now();
        if let Some(rate_limiter) = &self.rate_limiter {
            rate_limiter
                .check_rate_limit()
                .await
                .map_err(|e| Error::RateLimited {
                    message: format!("{e}"),
                    retry_after: None,
                })?;
        }
        let github_rate_limit_wait = github_rate_limit_started.elapsed();

        let weighted_limiter_started = Instant::now();
        let rate_controller_permit = if let Some(rate_controller) = &self.rate_controller {
            Some(
                rate_controller
                    .acquire_weighted_opt(query_cost)
                    .await
                    .map_err(|e| Error::RateLimited {
                        message: format!("{e}"),
                        retry_after: None,
                    })?,
            )
        } else {
            None
        };
        let weighted_limiter_wait = weighted_limiter_started.elapsed();

        let query_string = query.to_string_with_page_size(
            limit,
            cursor.map(ToString::to_string),
            page_size_override,
        )?;

        // Validate query string is not empty
        if query_string.trim().is_empty() {
            tracing::debug!("GraphQL query validation failed: Generated query string is empty");
            return Err(Error::InvalidGraphQLQuery {
                message: "Generated query string is empty".to_string(),
                line: 0,
                column: 0,
                query: query_string,
            });
        }

        let body = format!(r#"{{"query": {}}}"#, json!(query_string));

        // Keep `self.client` on every attempt. Replacing it with a default
        // `Client` drops `Content-Type`, timeouts, compression, and proxy/TLS
        // (GitHub's client sets those at connector-github/src/lib.rs). The
        // GraphQL body is always JSON, so set that header here rather than
        // relying on `default_headers`. After a broken stream, `Connection:
        // close` asks the pool not to reuse this connection.
        let mut request = self
            .client
            .post(self.endpoint.clone())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
        if close_connection {
            request = request.header(reqwest::header::CONNECTION, "close");
        }
        request = request_with_auth(request, self.auth.as_ref());

        // Replace separated semaphore with RateController semaphore: https://github.com/spiceai/spiceai/issues/8636
        let semaphore_started = Instant::now();
        let permit = if let Some(semaphore) = &self.semaphore {
            Some(
                semaphore
                    .acquire()
                    .await
                    .map_err(|e| Error::InternalError {
                        message: e.to_string(),
                    })?,
            )
        } else {
            None
        };
        let semaphore_wait = semaphore_started.elapsed();

        let http_started = Instant::now();
        // A transport/timeout/connection error is a failure signal for adaptive
        // rate control: the origin is unreachable or too slow, so admit fewer
        // requests until it recovers.
        let request = request.build().context(ReqwestInternalSnafu)?;
        let response =
            http_egress::send(&self.client, request, &self.egress, self.on_origin_change)
                .await
                .map_err(|error| match error {
                    http_egress::SendError::Http { source } => {
                        self.record_adaptive_outcome(RequestOutcome::Failure);
                        Error::ReqwestInternal { source }
                    }
                    http_egress::SendError::Redirect { source } => Error::RedirectRefused {
                        endpoint: self.endpoint.origin().ascii_serialization(),
                        source,
                    },
                })?;

        if let Some(permit) = permit {
            drop(permit);
        }

        if let Some(rate_controller_permit) = rate_controller_permit {
            drop(rate_controller_permit);
        }

        let response_headers = response.headers().clone();

        // Update rate limiter with response headers
        if let Some(rate_limiter) = &self.rate_limiter {
            rate_limiter.update_from_headers(&response_headers).await;
        }

        let status = response.status();
        let content_type = response_headers
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(ToString::to_string);
        let content_length = response.content_length();
        let content_encoding = response_headers
            .get(reqwest::header::CONTENT_ENCODING)
            .and_then(|value| value.to_str().ok())
            .map(ToString::to_string);
        let retry_after = retry_after_from_headers(&response_headers);

        // Feed the response outcome to adaptive rate control, matching the HTTP
        // provider's classification: a retryable status (408/429/5xx) is a failure
        // signal; a 2xx is a success; any other status (a non-retryable 4xx such as
        // 401/403/404) is discarded — the origin answered promptly, but the failure
        // is a client/auth/config condition that throttling cannot remediate.
        if data_components::resilient_http::status_is_retryable(status) {
            self.record_adaptive_outcome(RequestOutcome::Failure);
        } else if status.is_success() {
            self.record_adaptive_outcome(RequestOutcome::Success);
        }

        // Read the raw body first so we can classify it before JSON decoding. The client
        // decodes compressed bodies itself, so one that expands past what real data
        // compresses to is refused as a compression bomb as it decodes; and the body is
        // charged, as decompressed, to the query memory pool as it is read and while it is
        // held below, so a response the pool cannot hold is refused instead of exhausting
        // the process.
        let reservation = MemoryConsumer::new(format!(
            "GraphQL response from {}",
            self.endpoint.origin().ascii_serialization()
        ))
        .register(&self.memory_pool);
        let decoded_here = http_body_limit::Encoding::of(&response_headers).is_some();
        let response_bytes =
            http_body_limit::read_bytes(response, http_body_limit::Limit::Reserve(&reservation))
                .await
                .map_err(|source| self.response_body_error(source))?;
        let http_elapsed = http_started.elapsed();
        // The text is a second copy of the body, and longer than it where a byte is not
        // valid UTF-8, so it is charged at its exact length before it is made.
        let response_text = http_body_limit::utf8_lossy(&response_bytes, &reservation)
            .map_err(|source| self.response_body_error(source))?;
        // A body decoded here, as one `reqwest` decoded transparently would, carries no
        // length or encoding the classification below should compare it against.
        let (content_length, content_encoding) = if decoded_here {
            (None, None)
        } else {
            (content_length, content_encoding)
        };

        let header = |name: &str| response_headers.get(name).and_then(|v| v.to_str().ok());
        tracing::debug!(
            endpoint = %self.endpoint,
            query_cost,
            page_size_override,
            has_cursor = cursor.is_some(),
            github_rate_limit_wait_ms = github_rate_limit_wait.as_millis(),
            weighted_limiter_wait_ms = weighted_limiter_wait.as_millis(),
            semaphore_wait_ms = semaphore_wait.as_millis(),
            http_ms = http_elapsed.as_millis(),
            response_bytes = response_bytes.len(),
            http_status = status.as_u16(),
            content_type = content_type.as_deref(),
            ratelimit_limit = header("x-ratelimit-limit"),
            ratelimit_remaining = header("x-ratelimit-remaining"),
            ratelimit_used = header("x-ratelimit-used"),
            ratelimit_resource = header("x-ratelimit-resource"),
            ratelimit_reset = header("x-ratelimit-reset"),
            "GraphQL page fetch"
        );

        let format = classify_response_body(
            content_type.as_deref(),
            &response_bytes,
            content_length,
            content_encoding.as_deref(),
        );

        if format != ResponseBodyFormat::Json {
            return Err(unexpected_response_error(
                status,
                format,
                &response_text,
                retry_after,
            ));
        }

        let response: serde_json::Value =
            serde_json::from_str(&response_text).map_err(|source| {
                let preview = json_error_preview(&response_text, &source);
                tracing::debug!("GraphQL response was not valid JSON (HTTP {status}): {source}");
                Error::JsonDecodeError {
                    status,
                    detail: json_parse_failure_detail(status, &source),
                    response_preview: preview,
                    retry_after,
                }
            })?;

        // The structure, never the values: a page holds the records the dataset's
        // credentials can read, and the log reaches a wider audience than the dataset.
        // Per-page timing lives on the `GraphQL page fetch` line above.
        tracing::trace!("GraphQL response structure: {}", json_shape(&response));

        // Check for errors before processing data
        handle_http_error(status, &response, retry_after)?;
        handle_graphql_query_error(&response, &query_string)?;

        // Custom error checker (e.g., for GitHub rate limits)
        error_checker
            .map(|p| p(&response_headers, &response))
            .transpose()?;

        Ok(response)
    }

    /// Same retry policy as [`Self::execute_with_retry`], but stops after the
    /// HTTP + GraphQL checks — it does not run [`Self::process_response`].
    /// Nested overflow pages need that split: they assemble a synthetic parent
    /// from the connection JSON themselves, and routing them through
    /// `execute_with_retry` would recurse into nested pagination.
    ///
    /// With `shrink_page_size`, an upstream backend error shrinks `first:` for
    /// the next attempt while `cursor` keeps the page's `after:`; the health
    /// check sends its query unchanged.
    async fn fetch_checked_with_retry(
        &self,
        query: &GraphQLQuery,
        error_checker: Option<ErrorChecker>,
        query_cost: Option<u32>,
        cursor: Option<String>,
        shrink_page_size: bool,
    ) -> Result<serde_json::Value> {
        let backoff = FibonacciBackoffBuilder::new()
            .max_retries(Some(PAGE_RETRY_MAX_ATTEMPTS as usize))
            .build();

        let close_connection = Arc::new(AtomicBool::new(false));
        let attempts = Arc::new(AtomicU32::new(0));
        let page_size_override: Arc<std::sync::Mutex<Option<usize>>> =
            Arc::new(std::sync::Mutex::new(None));

        retry(backoff, || {
            let error_checker = error_checker.clone();
            let cursor = cursor.clone();
            let should_close = close_connection.swap(false, Ordering::Relaxed);
            let close_conn = Arc::clone(&close_connection);
            let page_size_override_current = {
                let guard = page_size_override
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *guard
            };
            let page_size_override_ref = Arc::clone(&page_size_override);
            let attempt = attempts.fetch_add(1, Ordering::Relaxed);

            async move {
                self.fetch_checked(
                    query,
                    None,
                    cursor.as_deref(),
                    error_checker,
                    query_cost,
                    should_close,
                    page_size_override_current,
                )
                .await
                .map_err(|e| {
                    map_retriable_error(
                        e,
                        &self.dataset_label(),
                        &close_conn,
                        shrink_page_size.then_some(&page_size_override_ref),
                        query,
                        attempt,
                    )
                })
            }
        })
        .await
    }

    /// The result for a page that yielded no rows, keeping whichever schema the table is
    /// configured with so an empty page cannot narrow it.
    ///
    /// Every early exit out of [`Self::process_response`] goes through here: the schema a rowless
    /// page reports is the one rule they must agree on, so it lives in one place.
    fn empty_page(
        &self,
        schema: Option<&SchemaRef>,
        cursor: Option<String>,
        stall: Option<PaginationStall>,
    ) -> Result<GraphQLQueryResult> {
        Ok(GraphQLQueryResult {
            records: vec![],
            limit_reached: false,
            // No rows to infer from, so this resolves to the override or the configured schema.
            schema: self.json_schema(schema, &[])?,
            cursor,
            stall,
        })
    }

    /// The data path a response is read at: the query's own pointer, else the one
    /// configured on the client. Both the row path and the health check resolve it
    /// here so they cannot drift.
    fn resolve_json_pointer<'a>(&'a self, query: &'a GraphQLQuery) -> Result<&'a str> {
        let json_pointer = query
            .json_pointer
            .as_ref()
            .or(self.json_pointer.as_ref())
            .ok_or(Error::NoJsonPointerFound {})?;

        // Validate JSON pointer is not empty
        if json_pointer.is_empty() {
            return Err(Error::InvalidJsonPointer {
                pointer: String::new(),
                found: String::new(),
            });
        }

        Ok(json_pointer)
    }

    /// Remaining nested-connection pages for parents whose first page was truncated.
    ///
    /// Each overflow parent is fetched independently so two truncated children
    /// on one outer page do not serialize. Pages of one parent stay sequential
    /// because GitHub's `after:` cursor requires the previous page.
    async fn fetch_nested_overflow_pages(
        &self,
        parents: &[Value],
        pager: &NestedConnectionPager,
        error_checker: Option<ErrorChecker>,
        query_cost: Option<u32>,
    ) -> Result<Vec<Value>> {
        let fetches = parents.iter().filter_map(|parent| {
            nested_connection(parent, pager)
                .filter(|connection| nested_has_next(connection))
                .map(|_| {
                    self.fetch_remaining_nested_pages(
                        parent,
                        pager,
                        error_checker.clone(),
                        query_cost,
                    )
                })
        });

        let extra_parents = try_join_all(fetches).await?;
        Ok(extra_parents.into_iter().flatten().collect())
    }

    async fn fetch_remaining_nested_pages(
        &self,
        parent: &Value,
        pager: &NestedConnectionPager,
        error_checker: Option<ErrorChecker>,
        query_cost: Option<u32>,
    ) -> Result<Vec<Value>> {
        let Some(connection) = nested_connection(parent, pager) else {
            return Ok(Vec::new());
        };
        let Some(cursor) = nested_end_cursor(connection) else {
            return Err(Error::InvalidObjectAccess {
                message: format!(
                    "Nested connection '{}' reported more pages but no endCursor.",
                    pager.connection_key
                ),
            });
        };
        let Some(parent_id) = parent.get(pager.parent_id_key).and_then(Value::as_str) else {
            return Err(Error::InvalidObjectAccess {
                message: format!(
                    "Nested connection '{}' needs parent id field '{}'.",
                    pager.connection_key, pager.parent_id_key
                ),
            });
        };

        // The parent's own fields, without the first page this loop replaces on
        // every iteration.
        let mut parent_fields = parent.as_object().cloned().unwrap_or_default();
        parent_fields.remove(pager.connection_key);

        let mut extras = Vec::new();
        let mut cursor = cursor.to_string();
        let mut delivered = nested_connection(parent, pager).map_or(0, nested_node_count);
        for _ in 0..MAX_PAGINATION_ITERATIONS {
            let query: GraphQLQuery =
                Arc::<str>::from(pager.next_page_query(parent_id, &cursor)).try_into()?;
            // Keep `pagination_parameters` so a gateway retry can shrink
            // `first:` while `fetch_checked_with_retry` passes this page's
            // `after:` cursor (clearing parameters made shrink a no-op).
            let mut response = self
                .fetch_checked_with_retry(
                    &query,
                    error_checker.clone(),
                    query_cost,
                    Some(cursor.clone()),
                    true,
                )
                .await?;

            let next_connection = response
                .get_mut("data")
                .and_then(|data| data.get_mut("node"))
                .and_then(|node| node.get_mut(pager.connection_key))
                .map(Value::take);
            let Some(mut next_connection) = next_connection else {
                return Err(Error::InvalidObjectAccess {
                    message: format!(
                        "Follow-up page for '{}' returned no connection.",
                        pager.connection_key
                    ),
                });
            };

            if let Some(connection) = next_connection.as_object_mut() {
                connection.insert(NESTED_DELIVERED_BEFORE_KEY.to_string(), json!(delivered));
            }

            let has_next = nested_has_next(&next_connection);
            let next_cursor = nested_end_cursor(&next_connection).map(str::to_string);
            delivered = delivered.saturating_add(nested_node_count(&next_connection));

            let mut synthetic = parent_fields.clone();
            synthetic.insert(pager.connection_key.to_string(), next_connection);
            extras.push(Value::Object(synthetic));

            if !has_next {
                return Ok(extras);
            }
            let next_cursor = next_cursor.ok_or_else(|| Error::InvalidObjectAccess {
                message: format!(
                    "Follow-up page for '{}' was truncated without an endCursor.",
                    pager.connection_key
                ),
            })?;
            // Fail immediately, as outer pagination does: looping until
            // MAX_PAGINATION_ITERATIONS would spend ~1,000 API requests on one
            // malformed page.
            if next_cursor == cursor {
                return Err(Error::InvalidObjectAccess {
                    message: format!(
                        "Follow-up page for '{}' returned the same endCursor, so pagination cannot continue.",
                        pager.connection_key
                    ),
                });
            }
            cursor = next_cursor;
        }

        Err(Error::InvalidObjectAccess {
            message: format!(
                "Nested connection '{}' exceeded {MAX_PAGINATION_ITERATIONS} follow-up pages.",
                pager.connection_key
            ),
        })
    }

    /// Turn a decoded GraphQL response body into record batches, resolving the schema each page is
    /// parsed with. Split out from `execute_inner` so the page-shape handling — null payload, empty
    /// page, repeated cursor — is reachable without an HTTP round trip.
    #[expect(clippy::too_many_arguments)]
    async fn process_response(
        &self,
        query: &GraphQLQuery,
        schema: Option<&SchemaRef>,
        limit: Option<usize>,
        cursor: Option<&str>,
        response: &serde_json::Value,
        error_checker: Option<ErrorChecker>,
        query_cost: Option<u32>,
    ) -> Result<GraphQLQueryResult> {
        let json_pointer = self.resolve_json_pointer(query)?;

        let extracted_data = response
            .pointer(json_pointer)
            .ok_or_else(|| {
                // The response holds the records the dataset's credentials can read, so the error
                // describes it by structure and gives each reported error's bounded message.
                // `null` and `[]` report no error, and an array of errors has already failed the
                // request, so this is an `errors` in some other shape.
                match graphql_errors_summary(response) {
                    Some(errors) => Error::ErrorsWithoutData { errors },
                    None => Error::InvalidJsonPointer {
                        pointer: json_pointer.to_string(),
                        found: unresolved_pointer_location(json_pointer, response),
                    },
                }
            })?
            .to_owned();

        let (next_cursor, stall) = query
            .pagination_parameters
            .as_ref()
            .map_or((None, None), |pages| pages.next_page(response, cursor));

        // An endpoint that repeats the cursor may have ignored it and sent the same page again,
        // so this page's rows are not used: a `LIMIT` they filled would return duplicates.
        if stall == Some(PaginationStall::RepeatedCursor) {
            return self.empty_page(schema, None, stall);
        }

        // Handle null data explicitly
        if extracted_data.is_null() {
            tracing::debug!("Extracted data at pointer '{json_pointer}' is null");
            return self.empty_page(schema, next_cursor, stall);
        }

        let mut unwrapped = match extracted_data {
            Value::Array(val) => Ok(val),
            obj @ Value::Object(_) => Ok(vec![obj]),
            other => Err(Error::InvalidObjectAccess {
                message: format!(
                    "The data at '{json_pointer}' is {}, not an object or an array of objects. Set the dataset's `json_pointer` to the path of the rows in the response.",
                    json_type_name(&other)
                ),
            }),
        }?;

        // Validate we have data to process
        if unwrapped.is_empty() {
            tracing::debug!("No data to process after extraction");
            return self.empty_page(schema, next_cursor, stall);
        }

        if let Some(pager) = &self.nested_pager {
            let extra_parents = self
                .fetch_nested_overflow_pages(&unwrapped, pager, error_checker, query_cost)
                .await?;
            unwrapped.extend(extra_parents);
        }

        unwrapped = match self.unnest_parameters.behavior {
            UnnestBehavior::Depth(0) => unwrapped,
            UnnestBehavior::Depth(_) | UnnestBehavior::Custom(_) => {
                unnest_json_objects(&self.unnest_parameters, unwrapped)?
            }
        };

        let schema = self.json_schema(schema, &unwrapped)?;

        let mut res = vec![];
        for v in unwrapped {
            let buf = v.to_string();

            // Validate JSON is not too large
            if buf.len() > 100_000_000 {
                tracing::warn!(
                    "JSON object is very large ({} bytes), this may cause memory issues",
                    buf.len()
                );
            }

            let batch_result = ReaderBuilder::new(Arc::clone(&schema))
                .with_batch_size(1024)
                .build(Cursor::new(buf.as_bytes()))
                .context(ArrowInternalSnafu)?
                .collect::<Result<Vec<_>, _>>();

            match batch_result {
                Ok(batch) => res.extend(batch),
                Err(e) => {
                    // Arrow's decode error quotes the value that failed, which can be any
                    // subtree of the record, so its text reaches neither the log nor the
                    // returned error. The diagnosis names the field and the types instead.
                    let diagnosis = record_schema_mismatch_message(&e, &v, &schema);

                    // Check if there are errors in the original response that might explain the schema mismatch
                    let error_context = if let Some(errors) = graphql_errors_summary(response) {
                        format!(
                            "The API returned errors: {errors}. This may have caused the data schema to be incomplete or malformed."
                        )
                    } else {
                        "The response data does not match the expected schema. This may indicate an API error or unexpected response format.".to_string()
                    };

                    tracing::error!(
                        "Failed to read a row of the GraphQL response for {}: {diagnosis} {error_context} Structure of the failing record: {}",
                        self.dataset_label(),
                        json_shape(&v)
                    );
                    tracing::debug!("The row is read with schema {schema:?}");

                    return Err(self.row_decode_error(diagnosis));
                }
            }
        }

        // A `LIMIT` is a row count, so this page is measured in rows. One JSON object
        // currently yields one single-row batch, which is why `res.len()` agreed; nothing
        // holds that, and the paginated scan debits its remaining limit in rows.
        let page_rows: usize = res.iter().map(RecordBatch::num_rows).sum();
        let limit_reached = query.limit_reached(limit, page_rows);

        Ok(GraphQLQueryResult {
            records: res,
            limit_reached,
            schema: Arc::clone(&schema),
            cursor: next_cursor,
            stall,
        })
    }

    #[must_use]
    pub fn execute_paginated(
        self: Arc<Self>,
        query: GraphQLQuery,
        gql_schema: SchemaRef,
        table_schema: SchemaRef,
        limit: Option<usize>,
        error_checker: Option<ErrorChecker>,
        query_cost: Option<u32>,
    ) -> SendableRecordBatchStream {
        let mut builder = RecordBatchReceiverStream::builder(table_schema, 2);
        let tx = builder.tx();

        // Spawn the task that will fetch and send the GraphQL record batches
        builder.spawn(async move {
            let scan_started = Instant::now();
            let mut total_rows = 0usize;

            // Track pagination iterations to prevent infinite loops
            let mut pagination_count = 0;

            // Execute initial page with retry
            let mut result = Self::execute_with_retry(
                &self,
                &query,
                Some(Arc::clone(&gql_schema)),
                limit,
                None,
                error_checker.clone(),
                query_cost,
            )
            .await
            .map_err(|e| self.scan_error(e))?;

            let first_page_rows: usize = result.records.iter().map(RecordBatch::num_rows).sum();
            total_rows += first_page_rows;
            tracing::debug!(
                page = 0,
                page_rows = first_page_rows,
                total_rows,
                has_next = result.cursor.is_some(),
                query_cost,
                elapsed_ms = scan_started.elapsed().as_millis(),
                "GraphQL page"
            );

            for batch in result.records {
                tx.send(Ok(batch)).await.map_err(|_| {
                    DataFusionError::Execution("Failed to send record batch".to_string())
                })?;
            }

            if result.limit_reached {
                tracing::debug!(
                    pages = 1,
                    total_rows,
                    elapsed_ms = scan_started.elapsed().as_millis(),
                    "GraphQL scan complete"
                );
                return Ok(());
            }

            while let Some(next_cursor_val) = result.cursor {
                pagination_count += 1;

                // Prevent infinite pagination loops
                if pagination_count > MAX_PAGINATION_ITERATIONS {
                    tracing::error!(
                        "Maximum pagination iterations ({}) exceeded, stopping pagination",
                        MAX_PAGINATION_ITERATIONS
                    );
                    return Err(DataFusionError::Execution(format!(
                        "Maximum pagination iterations ({MAX_PAGINATION_ITERATIONS}) exceeded"
                    )));
                }

                // What the next page may still ask for: the rows the caller wanted, less
                // the rows already emitted. Never less the page size the query declares —
                // a gateway-error retry shrinks the page below that size, and a
                // connection-style API may return a short page of its own accord, so the
                // declared size retires rows the scan never fetched (#14308).
                let remaining_limit = match limit {
                    Some(requested) => {
                        let remaining = requested.saturating_sub(total_rows);

                        // Stop if limit is exhausted
                        if remaining == 0 {
                            break;
                        }

                        Some(remaining)
                    }
                    None => None,
                };

                // Execute subsequent pages with retry
                result = Self::execute_with_retry(
                    &self,
                    &query,
                    Some(Arc::clone(&gql_schema)),
                    remaining_limit,
                    Some(next_cursor_val),
                    error_checker.clone(),
                    query_cost,
                )
                .await
                .map_err(|e| self.scan_error(e))?;

                let page_rows: usize = result.records.iter().map(RecordBatch::num_rows).sum();
                total_rows += page_rows;
                tracing::debug!(
                    page = pagination_count,
                    page_rows,
                    total_rows,
                    has_next = result.cursor.is_some(),
                    query_cost,
                    elapsed_ms = scan_started.elapsed().as_millis(),
                    "GraphQL page"
                );

                for batch in result.records {
                    tx.send(Ok(batch)).await.map_err(|_| {
                        DataFusionError::Execution("Failed to send record batch".to_string())
                    })?;
                }

                if result.limit_reached {
                    break;
                }
            }

            if let Some(stall) = result.stall
                && limit.is_none_or(|requested| total_rows < requested)
            {
                return Err(self.scan_error(Error::IncompletePages {
                    dataset: self.dataset_label(),
                    connector: self.connector,
                    rows: total_rows,
                    stall,
                }));
            }
            tracing::debug!(
                pages = pagination_count + 1,
                total_rows,
                elapsed_ms = scan_started.elapsed().as_millis(),
                "GraphQL scan complete"
            );
            Ok(())
        });

        builder.build()
    }

    /// Executes a GraphQL query with page-level retry for transient errors.
    ///
    /// Note: Rate limit handling (waiting until reset time) is done proactively by the
    /// `RateLimiter` trait via `check_rate_limit()` before each request.
    ///
    /// On an upstream backend error the next retry is sent with a smaller
    /// per-page size, shrinking along a reverse-Fibonacci sequence. A 502 from
    /// an upstream proxy commonly means the GitHub GraphQL backend timed out
    /// while resolving an oversized query; requesting a smaller page gives the
    /// backend a chance to complete within its per-request deadline instead of
    /// replaying the exact same failing query. GitHub reports the same timeout
    /// as HTTP 200 with an "internal error" message, which reaches this path as
    /// an inferred `InvalidCredentialsOrPermissions`; see
    /// `should_shrink_page_size`.
    async fn execute_with_retry(
        client: &Self,
        query: &GraphQLQuery,
        schema: Option<SchemaRef>,
        limit: Option<usize>,
        cursor: Option<String>,
        error_checker: Option<ErrorChecker>,
        query_cost: Option<u32>,
    ) -> Result<GraphQLQueryResult> {
        let backoff = FibonacciBackoffBuilder::new()
            .max_retries(Some(PAGE_RETRY_MAX_ATTEMPTS as usize))
            .build();

        let close_connection = Arc::new(AtomicBool::new(false));
        let attempts = Arc::new(AtomicU32::new(0));

        // Seed the shrink sequence with the query's declared page size (if any).
        // `None` means "no override" for the first attempt; the query's own
        // hard-coded `first:` value is used. On the first gateway error we seed
        // the override from `pagination_argument.size()` and then reverse-Fib
        // downward on subsequent gateway errors.
        let page_size_override: Arc<std::sync::Mutex<Option<usize>>> =
            Arc::new(std::sync::Mutex::new(None));

        retry(backoff, || {
            let schema = schema.clone();
            let cursor = cursor.clone();
            let error_checker = error_checker.clone();
            let should_close = close_connection.swap(false, Ordering::Relaxed);
            let close_conn = Arc::clone(&close_connection);
            let page_size_override_current = {
                let guard = page_size_override
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *guard
            };
            let page_size_override_ref = Arc::clone(&page_size_override);
            let attempt = attempts.fetch_add(1, Ordering::Relaxed);

            async move {
                client
                    .execute_inner(
                        query,
                        schema,
                        limit,
                        cursor,
                        error_checker,
                        query_cost,
                        should_close,
                        page_size_override_current,
                    )
                    .await
                    .map_err(|e| {
                        map_retriable_error(
                            e,
                            &client.dataset_label(),
                            &close_conn,
                            Some(&page_size_override_ref),
                            query,
                            attempt,
                        )
                    })
            }
        })
        .await
    }
}

/// Classify a page-fetch error for the retry loop. A retry that is still
/// inside the budget is info: the refresh continues, and a warning here is
/// an incident the operator does not have. The budget running out is a
/// warning. Empty/truncated HTTP 200 and gateway statuses also close the
/// pooled connection for the next attempt.
fn map_retriable_error(
    e: Error,
    dataset: &str,
    close_conn: &Arc<AtomicBool>,
    page_size_override: Option<&Arc<std::sync::Mutex<Option<usize>>>>,
    query: &GraphQLQuery,
    attempt: u32,
) -> RetryError<Error> {
    if !is_retriable_error(&e) {
        return RetryError::permanent(e);
    }

    // `Retry-After` (including `0`) must not bypass the page-retry budget: the
    // backoff crate does not count a `Some(retry_after)` delay against
    // `max_retries`, so an upstream that always sends `Retry-After` would loop.
    if attempt >= PAGE_RETRY_MAX_ATTEMPTS {
        tracing::warn!(
            "Failed to fetch a page of {dataset} after {PAGE_RETRY_MAX_ATTEMPTS} retries: {e}"
        );
        return RetryError::permanent(e);
    }

    if matches!(
        &e,
        Error::JsonDecodeError { status, .. } if status.is_success()
    ) || matches!(
        &e,
        Error::UnexpectedResponse {
            status,
            format: ResponseBodyFormat::Empty | ResponseBodyFormat::Incomplete,
            ..
        } if status.is_success()
    ) {
        // Truncated or empty HTTP 200: the pooled connection is likely
        // half-closed. Retry on a new TCP stream.
        close_conn.store(true, Ordering::Relaxed);
    }
    if is_gateway_error(&e) {
        close_conn.store(true, Ordering::Relaxed);
    }
    let shrunk = if let Some(page_size_override_ref) = page_size_override
        && should_shrink_page_size(&e)
    {
        // Shrink the per-page size for the next retry. Seed from the
        // query's declared page size on the first gateway error, then
        // reverse-Fib.
        let mut guard = page_size_override_ref
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let current = guard.unwrap_or_else(|| {
            query
                .pagination_parameters
                .as_ref()
                .map_or(GATEWAY_SHRINK_DEFAULT_PAGE_SIZE, |p| {
                    p.pagination_argument.size()
                })
        });
        let next = reverse_fibonacci_shrink(current);
        *guard = Some(next);
        (next < current).then_some((current, next))
    } else {
        None
    };
    if let Some((current, next)) = shrunk {
        tracing::info!(
            "Failed to fetch a page of {dataset}, so Spice will retry with a smaller page ({current} -> {next}): {e}"
        );
    } else {
        tracing::info!("Failed to fetch a page of {dataset}, will retry: {e}");
    }
    match error_retry_after(&e) {
        Some(retry_after) => RetryError::Transient {
            err: e,
            retry_after: Some(retry_after),
        },
        None => RetryError::transient(e),
    }
}

/// The health check's claim on the payload: the data path the query declares has
/// to be present, and it has to name something.
///
/// The two ways it can fail are different faults and are reported as such. A path
/// that does not resolve means the query and the pointer disagree — a
/// misconfiguration no response will ever fix. A path that resolves to `null` is
/// the API answering "no such resource", and it has to fail here: the row query
/// reads a null payload as an empty page, so a name that does not exist would
/// otherwise attach as a valid, permanently empty dataset instead of telling the
/// user their path is wrong.
fn check_health_payload(json_pointer: &str, response: &Value) -> Result<()> {
    match response.pointer(json_pointer) {
        Some(Value::Null) => {
            tracing::debug!("Health check resolved '{json_pointer}' to null.");

            Err(Error::ResourceNotFound {
                message: "The API answered with no such resource. Verify every name in the dataset's 'from' path exists and the credentials can see it. For details, visit: https://spiceai.org/docs/components/data-connectors/graphql".to_string(),
            })
        }
        Some(_) => Ok(()),
        None => Err(Error::InvalidJsonPointer {
            pointer: json_pointer.to_string(),
            found: unresolved_pointer_location(json_pointer, response),
        }),
    }
}

fn request_with_auth(request_builder: RequestBuilder, auth: Option<&Auth>) -> RequestBuilder {
    match auth {
        Some(Auth::Basic(user, pass)) => request_builder.basic_auth(user, pass.clone()),
        Some(Auth::Bearer(token_provider)) => {
            request_builder.bearer_auth(token_provider.get_token())
        }
        Some(Auth::CustomHeader(header_name, token_provider)) => {
            request_builder.header(header_name.clone(), token_provider.get_token())
        }
        _ => request_builder,
    }
}

fn handle_http_error(
    status: StatusCode,
    response: &Value,
    retry_after: Option<std::time::Duration>,
) -> Result<()> {
    if status.is_client_error() | status.is_server_error() {
        let message = [
            &response["message"],
            &response["error"]["message"],
            &response["errors"][0]["message"],
        ]
        .iter()
        .map(|x| x.as_str())
        .find(Option::is_some)
        .flatten()
        .unwrap_or("No message provided")
        .to_string();

        let message_lower = message.to_ascii_lowercase();

        if status == StatusCode::TOO_MANY_REQUESTS || message_lower.contains("rate limit") {
            return Err(Error::RateLimited {
                message: format!(
                    "The API rate limited the request (HTTP {status}). Retry later or reduce request concurrency. Details: {message}"
                ),
                retry_after,
            });
        }

        return match status {
            StatusCode::UNAUTHORIZED => Err(Error::InvalidCredentialsOrPermissions {
                message: format!(
                    "The API failed with status code {status}. Verify the provided credentials are correct. Details: {message}"
                ),
                kind: RefusalKind::Explicit,
            }),
            StatusCode::FORBIDDEN => Err(Error::InvalidCredentialsOrPermissions {
                message: format!(
                    "The API failed with status code {status}. Verify the provided credentials have the necessary permissions. Details: {message}"
                ),
                kind: RefusalKind::Explicit,
            }),
            StatusCode::GATEWAY_TIMEOUT | StatusCode::REQUEST_TIMEOUT => {
                Err(Error::InvalidReqwestStatus {
                    status,
                    message: format!(
                        "The API request timed out (HTTP {status}). This is often a transient issue. The data refresh will be retried automatically. If the problem persists, consider reducing query complexity or page size. Details: {message}"
                    ),
                    retry_after,
                })
            }
            StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => {
                Err(Error::InvalidReqwestStatus {
                    status,
                    message: format!(
                        "The API service is temporarily unavailable (HTTP {status}). This is often a transient issue. The data refresh will be retried automatically. Details: {message}"
                    ),
                    retry_after,
                })
            }
            _ if status.is_server_error() => Err(Error::InvalidReqwestStatus {
                status,
                message: format!(
                    "The API server returned an error (HTTP {status}). This may be a transient issue. The data refresh will be retried automatically. Details: {message}"
                ),
                retry_after,
            }),
            _ => Err(Error::InvalidReqwestStatus {
                status,
                message,
                retry_after,
            }),
        };
    }
    Ok(())
}

/// Whether a GraphQL `errors` entry says the query itself is wrong, as opposed
/// to the server failing to run it.
///
/// A validation-style `extensions.code` always means the query is wrong. An
/// error with a source location points into the query, so it is too, unless
/// the code names a transient server failure. Anything else (a bare message,
/// an execution-time failure) is treated as transient.
fn is_query_error(has_location: bool, code: Option<&str>) -> bool {
    const QUERY_CODES: &[&str] = &[
        "GRAPHQL_VALIDATION_FAILED",
        "GRAPHQL_PARSE_FAILED",
        "BAD_USER_INPUT",
        "BAD_REQUEST",
        "PERSISTED_QUERY_NOT_FOUND",
        "PERSISTED_QUERY_NOT_SUPPORTED",
    ];
    const TRANSIENT_CODES: &[&str] = &[
        "INTERNAL_SERVER_ERROR",
        "SERVICE_UNAVAILABLE",
        "TIMEOUT",
        "GATEWAY_TIMEOUT",
        "UPSTREAM_ERROR",
    ];
    match code {
        Some(code) if QUERY_CODES.iter().any(|c| c.eq_ignore_ascii_case(code)) => true,
        Some(code) if TRANSIENT_CODES.iter().any(|c| c.eq_ignore_ascii_case(code)) => false,
        _ => has_location,
    }
}

/// An explicit credential or permission refusal named by the API.
fn is_refusal_code(code: Option<&str>) -> bool {
    code.is_some_and(|c| {
        ["UNAUTHENTICATED", "FORBIDDEN", "UNAUTHORIZED"]
            .iter()
            .any(|r| r.eq_ignore_ascii_case(c))
    })
}

/// The identifier that classified the entry as a refusal, for the operator
/// message. Prefer `extensions.code` when it is a refusal; otherwise `type`.
fn refusal_label<'a>(error_code: Option<&'a str>, error_type: Option<&'a str>) -> Option<&'a str> {
    if is_refusal_code(error_code) {
        error_code
    } else if is_refusal_code(error_type) {
        error_type
    } else {
        None
    }
}

fn error_code_and_type(entry: &Value) -> (Option<&str>, Option<&str>) {
    let code = entry
        .get("extensions")
        .and_then(|e| e.get("code"))
        .and_then(|c| c.as_str());
    let error_type = entry.get("type").and_then(|t| t.as_str());
    (code, error_type)
}

/// A failure the API named: a validation-style `extensions.code`, a refusal
/// named by `code` or `type`, or a `NOT_FOUND` type. Locations alone do not
/// count — GitHub's ambiguous internal-error message can carry a location and
/// still be a timeout.
fn is_named_permanent_entry(entry: &Value) -> bool {
    let (code, error_type) = error_code_and_type(entry);
    is_query_error(false, code)
        || is_refusal_code(code)
        || is_refusal_code(error_type)
        || error_type.is_some_and(|t| t.eq_ignore_ascii_case("not_found"))
}

/// Whether a GraphQL `errors` entry is a failure no retry clears, as
/// `handle_graphql_query_error` classifies it: a problem with the query, an
/// explicit credential refusal named by `extensions.code` or by the top-level
/// `type`, or a `NOT_FOUND` type.
fn is_permanent_entry(entry: &Value) -> bool {
    let has_location = entry
        .get("locations")
        .and_then(|l| l.as_array())
        .is_some_and(|l| !l.is_empty());
    let (code, _) = error_code_and_type(entry);
    is_named_permanent_entry(entry) || is_query_error(has_location, code)
}

fn handle_graphql_query_error(response: &Value, query: &str) -> Result<()> {
    // Check if there are any errors in the response
    if let Some(errors) = response.get("errors") {
        if let Some(errors_array) = errors.as_array() {
            if errors_array.is_empty() {
                return Ok(());
            }

            // GitHub sends "Something went wrong while executing your query" for
            // two different causes, and the message alone cannot tell them apart:
            // a backend timeout on a query that is too expensive, and a GitHub
            // defect where missing Projects v2 access gives an internal error
            // instead of an authorization error. The timeout is the common case,
            // so the error is not an explicit deny: the caller retries it with a
            // smaller page. A named permanent diagnostic on the same body still
            // wins — the message must not hide a FORBIDDEN, NOT_FOUND, or
            // validation code, even when it appears on an earlier entry.
            if !errors_array.iter().any(is_named_permanent_entry) {
                for error in errors_array {
                    if let Some(message) = error.get("message").and_then(|m| m.as_str())
                        && message.contains("Something went wrong while executing your query")
                    {
                        tracing::debug!(
                            "Detected GitHub 'Something went wrong' error, treating it as a transient backend failure: {}",
                            message
                        );
                        return Err(Error::InvalidCredentialsOrPermissions {
                            message: "GitHub returned an internal error. The query is usually too expensive for the GitHub backend to complete in time; the request will be retried with a smaller page. If the error persists, verify the GitHub App has permission to access the requested resource.".to_string(),
                            kind: RefusalKind::Inferred,
                        });
                    }
                }
            }
        } else if errors.is_null() {
            return Ok(());
        }
    } else {
        return Ok(());
    }

    // Safely access the first error with bounds checking
    // Prefer a named permanent diagnostic (refusal, validation code, NOT_FOUND)
    // over a location-only query error, and either over an earlier bare
    // message, so one transient-looking entry cannot hide a failure no retry
    // clears. GitHub's internal-error message can carry a location and still
    // be a timeout.
    let graphql_error = response
        .get("errors")
        .and_then(|e| e.as_array())
        .and_then(|arr| {
            arr.iter()
                .find(|entry| is_named_permanent_entry(entry))
                .or_else(|| arr.iter().find(|entry| is_permanent_entry(entry)))
                .or_else(|| arr.first())
        })
        .unwrap_or(&Value::Null);

    if !graphql_error.is_null() {
        let line = graphql_error
            .get("locations")
            .and_then(|l| l.as_array())
            .and_then(|arr| arr.first())
            .and_then(|loc| loc.get("line"))
            .and_then(serde_json::Value::as_u64);

        let column = graphql_error
            .get("locations")
            .and_then(|l| l.as_array())
            .and_then(|arr| arr.first())
            .and_then(|loc| loc.get("column"))
            .and_then(serde_json::Value::as_u64);

        let error_type = graphql_error.get("type").and_then(|t| t.as_str());

        let location = match (line, column) {
            (Some(line), Some(column)) => Some((
                usize::try_from(line).unwrap_or_default(),
                usize::try_from(column).unwrap_or_default(),
            )),
            _ => None,
        };

        let message = graphql_error["message"]
            .as_str()
            .unwrap_or_default()
            .split(" at [")
            .next()
            .unwrap_or_default()
            .to_string();

        let error_code = graphql_error
            .get("extensions")
            .and_then(|e| e.get("code"))
            .and_then(|c| c.as_str());

        if let Some(label) = refusal_label(error_code, error_type) {
            return Err(Error::InvalidCredentialsOrPermissions {
                message: format!(
                    "The API refused the request ({label}). Verify the credentials have the necessary permissions. {message}"
                ),
                kind: RefusalKind::Explicit,
            });
        }

        if let Some(error_type) = error_type {
            if error_type.to_lowercase() == "forbidden" {
                return Err(Error::InvalidCredentialsOrPermissions {
                    message: format!(
                        "The API returned a 'FORBIDDEN' error. Verify the credentials have the necessary permissions. {message}"
                    ),
                    kind: RefusalKind::Explicit,
                });
            }
            if error_type.to_lowercase() == "not_found" {
                return Err(Error::ResourceNotFound {
                    message: format!(
                        "The API returned a 'NOT_FOUND' error. Verify the requested resource exists and is accessible. {message}"
                    ),
                });
            }
        }

        if !is_query_error(location.is_some(), error_code) {
            tracing::debug!("GraphQL error without a query location: {message}");
            return Err(Error::ServerReportedError { message });
        }

        return if let Some((line, column)) = location {
            tracing::debug!(
                "GraphQL error at line {line}, column {column}: {message}\nQuery:\n{}",
                format_query_with_context(query, line, column)
            );
            Err(Error::InvalidGraphQLQuery {
                message,
                line,
                column,
                query: format_query_with_context(query, line, column),
            })
        } else {
            tracing::debug!("GraphQL error: {message}\nQuery:\n{}", query.to_string());
            Err(Error::InvalidGraphQLQuery {
                message,
                line: 0,
                column: 0,
                query: query.to_string(),
            })
        };
    }
    Ok(())
}

/// Most fields of an object that [`json_shape`] names, and the longest field
/// name any diagnostic prints.
const JSON_SHAPE_MAX_FIELDS: usize = 32;
const JSON_SHAPE_MAX_FIELD_NAME_CHARS: usize = 64;

/// Most `errors` entries, and characters of each entry's message, that
/// [`graphql_errors_summary`] reports.
const GRAPHQL_ERRORS_MAX_ENTRIES: usize = 3;
const GRAPHQL_ERRORS_MAX_MESSAGE_CHARS: usize = 200;

/// Whether a field name is one diagnostics may print: a GraphQL name
/// (`[_A-Za-z][_0-9A-Za-z]*`) of at most [`JSON_SHAPE_MAX_FIELD_NAME_CHARS`]
/// characters. Other keys can be data (a map keyed by email address, say) or
/// hold control characters that would forge log lines, so they are only counted.
fn is_graphql_name(name: &str) -> bool {
    let mut chars = name.chars();
    name.len() <= JSON_SHAPE_MAX_FIELD_NAME_CHARS
        && chars
            .next()
            .is_some_and(|c| c == '_' || c.is_ascii_alphabetic())
        && chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
}

/// The response's top-level `errors` member for an error message, or `None` when
/// it is absent, `null` or empty. Only each entry's `message` is used, escaped
/// and bounded, for at most [`GRAPHQL_ERRORS_MAX_ENTRIES`] entries. An `errors`
/// member that is one string is the API's message, and is escaped and bounded as
/// an entry's is; one of any other type is described by its structure.
fn graphql_errors_summary(response: &Value) -> Option<String> {
    let errors = response.get("errors")?;
    let entries = match errors {
        Value::Null => return None,
        Value::Array(entries) if entries.is_empty() => return None,
        Value::Array(entries) => entries,
        Value::String(message) => return Some(bounded_error_message(message)),
        other => return Some(json_shape(other)),
    };
    let mut parts: Vec<String> = entries
        .iter()
        .take(GRAPHQL_ERRORS_MAX_ENTRIES)
        .map(|entry| match entry.get("message").and_then(Value::as_str) {
            Some(message) => bounded_error_message(message),
            None => "an entry without a message".to_string(),
        })
        .collect();
    if entries.len() > GRAPHQL_ERRORS_MAX_ENTRIES {
        parts.push(format!(
            "... {} more",
            entries.len() - GRAPHQL_ERRORS_MAX_ENTRIES
        ));
    }
    Some(parts.join("; "))
}

/// An error message the API reported, escaped, quoted, and cut to
/// [`GRAPHQL_ERRORS_MAX_MESSAGE_CHARS`] characters.
fn bounded_error_message(message: &str) -> String {
    let bounded: String = message
        .chars()
        .take(GRAPHQL_ERRORS_MAX_MESSAGE_CHARS)
        .collect();
    let ellipsis = if message
        .chars()
        .nth(GRAPHQL_ERRORS_MAX_MESSAGE_CHARS)
        .is_some()
    {
        "..."
    } else {
        ""
    };
    format!("{bounded:?}{ellipsis}")
}

/// A column type for diagnostics. A nested type is named by its JSON
/// counterpart, because its display lists child field names, which can be data.
fn column_type_name(data_type: &DataType) -> String {
    match data_type {
        DataType::Struct(_) | DataType::Map(..) => "object".to_string(),
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::FixedSizeList(..)
        | DataType::ListView(_)
        | DataType::LargeListView(_) => "array".to_string(),
        other if other.is_nested() => "a nested type".to_string(),
        other => other.to_string(),
    }
}

/// Why a record failed to decode into the table's schema, from Arrow's decode
/// error, the record and the schema, without the record's values.
///
/// Arrow names the field path in its error ("whilst decoding field 'a': whilst
/// decoding field 'b': ..."), then quotes the offending value. Only the path is
/// read, and each segment is confirmed against the schema before it is used, so
/// nothing from the error text is printed; the JSON type found and the column
/// type expected come from the record and the schema.
fn record_schema_mismatch_message(error: &ArrowError, record: &Value, schema: &Schema) -> String {
    let mut text = match error {
        ArrowError::JsonError(text) => text.as_str(),
        _ => "",
    };
    let mut names: Vec<&str> = Vec::new();
    while let Some(rest) = text.strip_prefix("whilst decoding field '") {
        let Some(end) = rest.find("': ") else {
            break;
        };
        names.push(&rest[..end]);
        text = &rest[end + 3..];
    }

    let mut fields = schema.fields();
    let mut value = Some(record);
    let mut path: Vec<&str> = Vec::new();
    let mut expected: Option<&DataType> = None;
    for name in names {
        let Some(field) = fields.iter().find(|field| field.name() == name) else {
            break;
        };
        path.push(field.name().as_str());
        expected = Some(field.data_type());
        value = value.and_then(|value| value.get(name));
        let DataType::Struct(children) = field.data_type() else {
            break;
        };
        fields = children;
    }

    let Some(expected) = expected else {
        return "A record in the response does not match the table's schema.".to_string();
    };
    let field = if path.iter().all(|name| is_graphql_name(name)) {
        format!("field '{}'", path.join("."))
    } else {
        "a field".to_string()
    };
    let found = value.map_or("no value", json_type_name);
    format!(
        "A record's {field} is {found}, which does not fit the table's column type {}. Check whether the API's response changed since the dataset was loaded.",
        column_type_name(expected)
    )
}

/// Why no table schema could be inferred from a page's records, by structure:
/// a record that is not an object, or a top-level field that is an object in one
/// record and an array or scalar in another.
fn schema_inference_failure_message(records: &[Value]) -> String {
    /// The kind of value schema inference cannot combine across records.
    fn kind(value: &Value) -> Option<&'static str> {
        match value {
            Value::Null => None,
            Value::Object(_) => Some("object"),
            Value::Array(_) => Some("array"),
            _ => Some("scalar"),
        }
    }

    if let Some((index, record)) = records
        .iter()
        .enumerate()
        .find(|(_, record)| !record.is_object())
    {
        return format!(
            "Record {index} at the dataset's `json_pointer` is {}, not an object, so no table schema can be inferred. Set the dataset's `json_pointer` to the path of the rows in the response.",
            json_type_name(record)
        );
    }

    let mut first_kind: std::collections::HashMap<&str, &'static str> =
        std::collections::HashMap::new();
    for fields in records.iter().filter_map(Value::as_object) {
        for (name, value) in fields {
            let Some(found) = kind(value) else {
                continue;
            };
            let seen = *first_kind.entry(name.as_str()).or_insert(found);
            if seen != found {
                let field = if is_graphql_name(name) {
                    format!("field '{name}'")
                } else {
                    "a field".to_string()
                };
                return format!(
                    "No table schema can be inferred from the response: {field} is {seen} in one record and {found} in another."
                );
            }
        }
    }
    "No table schema can be inferred from the response: a nested field has JSON types that cannot be combined into one column type.".to_string()
}

/// The JSON type of a value, as diagnostics name it.
fn json_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// The structure of a JSON value for logs and errors: its type, an array's
/// length, and an object's field names with each field's type, bounded in
/// size. Never the values: a GraphQL response holds the records the dataset's
/// credentials can read, and logs and errors reach a wider audience than the
/// dataset does.
fn json_shape(value: &Value) -> String {
    match value {
        Value::Object(fields) => {
            // Only GraphQL names are printed (see `is_graphql_name`); other keys,
            // and fields past the cap, are counted.
            let mut parts: Vec<String> = Vec::new();
            let mut more = 0usize;
            for (name, field) in fields {
                if parts.len() < JSON_SHAPE_MAX_FIELDS && is_graphql_name(name) {
                    parts.push(format!("{name}: {}", json_type_name(field)));
                } else {
                    more += 1;
                }
            }
            if more > 0 {
                parts.push(format!("... {more} more"));
            }
            format!("object {{{}}}", parts.join(", "))
        }
        Value::Array(items) => format!("array of {} items", items.len()),
        other => json_type_name(other).to_string(),
    }
}

/// Where a response stops matching a `json_pointer` that does not resolve in it: the
/// longest prefix of the pointer that does resolve, and the structure found there
/// (see [`json_shape`]), so the user can see where the response and the configuration
/// part ways without the response's data.
fn unresolved_pointer_location(json_pointer: &str, response: &Value) -> String {
    let mut resolved = "";
    if json_pointer.starts_with('/') {
        for (end, _) in json_pointer
            .match_indices('/')
            .skip(1)
            .chain(std::iter::once((json_pointer.len(), "")))
        {
            let prefix = &json_pointer[..end];
            if response.pointer(prefix).is_none() {
                break;
            }
            resolved = prefix;
        }
    }
    let at = response.pointer(resolved).unwrap_or(response);
    let location = if resolved.is_empty() {
        "The response is".to_string()
    } else {
        format!("The response ends at '{resolved}', which is")
    };
    format!("{location} {}.", json_shape(at))
}

/// Characters kept from the start of a body, and on each side of the parse
/// failure, in a JSON decode preview.
const JSON_PREVIEW_HEAD: usize = 512;
const JSON_PREVIEW_CONTEXT: usize = 512;

/// Largest byte index `<= idx` that starts a character.
fn floor_char_boundary(text: &str, idx: usize) -> usize {
    let mut idx = idx.min(text.len());
    while idx > 0 && !text.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

/// Byte offset in `text` of the 1-based `line`/`column` a `serde_json` error
/// reports.
fn json_error_offset(text: &str, line: usize, column: usize) -> usize {
    let line_start = if line <= 1 {
        0
    } else {
        text.match_indices('\n')
            .nth(line - 2)
            .map_or(text.len(), |(idx, _)| idx + 1)
    };
    let rest = &text[line_start..];
    let column_offset = rest
        .char_indices()
        .nth(column.saturating_sub(1))
        .map_or(rest.len(), |(idx, _)| idx);
    line_start + column_offset
}

/// Preview of a body that failed to parse as JSON: the head, plus the bytes
/// around the parse failure. A paginated GraphQL page can fail hundreds of
/// kilobytes in, where a head-only preview never shows the offending bytes.
fn json_error_preview(text: &str, err: &serde_json::Error) -> String {
    let head_end = floor_char_boundary(text, JSON_PREVIEW_HEAD);
    let offset = json_error_offset(text, err.line(), err.column());
    let context_start = floor_char_boundary(text, offset.saturating_sub(JSON_PREVIEW_CONTEXT));
    let context_end = floor_char_boundary(text, offset.saturating_add(JSON_PREVIEW_CONTEXT));

    if context_start <= head_end {
        // The failure is at or near the head: one contiguous slice shows both.
        return format!(
            "[{} bytes total, parse failure at byte {offset}]\n{}",
            text.len(),
            &text[..context_end.max(head_end)]
        );
    }

    format!(
        "[{} bytes total, parse failure at byte {offset}]\n{}\n...[{} bytes omitted]...\n{}",
        text.len(),
        &text[..head_end],
        context_start - head_end,
        &text[context_start..context_end]
    )
}

fn format_query_with_context(query: &str, line: usize, column: usize) -> String {
    if line == 0 || column == 0 {
        return query.to_string();
    }
    let query_lines: Vec<&str> = query.split('\n').collect();
    let error_line = query_lines.get(line - 1).unwrap_or(&"");
    let marker = " ".repeat(column - 1) + "^";
    if line > 1 {
        format!(
            "{:>4} | {}\n{:>4} | {}\n{:>4} | {}",
            line - 1,
            query_lines[line - 2],
            line,
            error_line,
            "",
            marker
        )
    } else {
        format!("{:>4} | {}\n{:>4} | {}", line, error_line, "", marker)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use reqwest::StatusCode;
    use serde_json::Value;
    use url::Url;

    use crate::graphql::client::GraphQLQuery;

    use super::{DuplicateBehavior, PaginationParameters, UnnestBehavior, handle_http_error};

    mod json_error_preview {
        use crate::graphql::client::{JSON_PREVIEW_HEAD, json_error_preview};

        fn parse_error(text: &str) -> serde_json::Error {
            serde_json::from_str::<serde_json::Value>(text)
                .expect_err("the body is expected to be invalid JSON")
        }

        /// A truncated page fails far past the head, so the preview has to carry
        /// the bytes where parsing stopped.
        #[test]
        fn shows_the_bytes_at_a_far_parse_failure() {
            let body = format!(
                "{{\"data\":{{\"filler\":\"{}\",\"tail\":\"cut here",
                "x".repeat(4096)
            );
            let preview = json_error_preview(&body, &parse_error(&body));

            assert!(preview.contains("cut here"), "preview: {preview}");
            assert!(preview.contains("{\"data\":"), "preview: {preview}");
            assert!(preview.contains("bytes omitted"), "preview: {preview}");
            assert!(preview.len() < body.len(), "preview: {preview}");
        }

        /// A short body is shown whole, with no omission marker.
        #[test]
        fn shows_a_short_body_whole() {
            let body = "{\"data\": oops}";
            let preview = json_error_preview(body, &parse_error(body));

            assert!(preview.contains(body), "preview: {preview}");
            assert!(!preview.contains("bytes omitted"), "preview: {preview}");
        }

        /// A failure inside the head window keeps one contiguous slice.
        #[test]
        fn keeps_one_slice_when_the_failure_is_in_the_head() {
            let body = format!("{{\"a\":\"{}\", oops}}", "y".repeat(JSON_PREVIEW_HEAD / 2));
            let preview = json_error_preview(&body, &parse_error(&body));

            assert!(!preview.contains("bytes omitted"), "preview: {preview}");
            assert!(preview.contains("oops"), "preview: {preview}");
        }

        /// Multi-byte characters must not panic the slicing.
        #[test]
        fn handles_multi_byte_characters() {
            let body = format!("{{\"a\":\"{}\", oops}}", "\u{00e9}".repeat(2048));
            let preview = json_error_preview(&body, &parse_error(&body));

            assert!(preview.contains("bytes total"), "preview: {preview}");
        }
    }

    mod health_check_payload {
        use serde_json::json;

        use crate::graphql::client::check_health_payload;

        /// The probe carries whatever the health-check query asked for, which is
        /// never the table's row shape. All the check asks is that the path the
        /// query declares is there.
        #[test]
        fn a_probe_that_resolves_passes() {
            check_health_payload(
                "/data/healthCheckProbe",
                &json!({"data": {"healthCheckProbe": {"id": "ORG_1", "login": "spiceai"}}}),
            )
            .expect("a resolved probe is a healthy resource");
        }

        /// A `null` there is the API answering "no such resource", and it has to
        /// fail here: the row path reads a null payload as an empty page, so a
        /// name that does not exist would otherwise attach as a valid,
        /// permanently empty dataset.
        #[test]
        fn a_null_probe_is_a_resource_that_does_not_exist() {
            let err = check_health_payload(
                "/data/healthCheckProbe",
                &json!({"data": {"healthCheckProbe": null}}),
            )
            .expect_err("a name that resolves to nothing is not a healthy dataset");

            assert!(
                matches!(err, super::super::Error::ResourceNotFound { .. }),
                "a missing resource is reported as such, not as a pointer fault: {err}"
            );
        }

        /// A path that does not resolve means the query and the pointer disagree,
        /// which no response will fix. The message names the path, the fix, and where
        /// the response ends, by structure and without its values.
        #[test]
        fn a_pointer_the_query_does_not_answer_fails() {
            let err = check_health_payload(
                "/data/healthCheckProbe",
                &json!({"data": {"somethingElse": {"id": "ORG_1"}}}),
            )
            .expect_err("a pointer the query does not answer is a misconfiguration");

            assert_eq!(
                err.to_string(),
                "The GraphQL response has no data at '/data/healthCheckProbe'. Set `json_pointer` to the path of the rows in the response, for example `/data/items`. The response ends at '/data', which is object {somethingElse: object}. See: https://spiceai.org/docs/components/data-connectors/graphql"
            );
        }

        /// With no response to describe, the message goes from the fix to the link.
        #[test]
        fn a_pointer_error_without_a_response_describes_none() {
            let err = super::super::Error::InvalidJsonPointer {
                pointer: "/data/items".to_string(),
                found: String::new(),
            };

            assert_eq!(
                err.to_string(),
                "The GraphQL response has no data at '/data/items'. Set `json_pointer` to the path of the rows in the response, for example `/data/items`. See: https://spiceai.org/docs/components/data-connectors/graphql"
            );
        }
    }

    /// Diagnostics describe a response by its structure: a response holds the
    /// records the dataset's credentials can read, and the values must not
    /// reach logs or errors.
    mod response_structure {
        use serde_json::json;

        use crate::graphql::client::{
            JSON_SHAPE_MAX_FIELDS, graphql_errors_summary, json_shape,
            record_schema_mismatch_message, schema_inference_failure_message,
            unresolved_pointer_location,
        };

        #[test]
        fn an_unresolved_pointer_names_where_the_response_ends_without_its_values() {
            let response = json!({
                "data": {
                    "other": [{"id": 1, "ssn": "CANARY-ROW"}],
                    "owner": "CANARY-SIBLING"
                }
            });

            assert_eq!(
                unresolved_pointer_location("/data/items/0", &response),
                "The response ends at '/data', which is object {other: array, owner: string}."
            );
        }

        #[test]
        fn a_pointer_that_resolves_nothing_describes_the_whole_response() {
            let response = json!({"errors": "CANARY", "extensions": {"cost": 1}});

            assert_eq!(
                unresolved_pointer_location("/data", &response),
                "The response is object {errors: string, extensions: object}."
            );
        }

        #[test]
        fn a_wide_object_names_a_bounded_number_of_fields() {
            let fields: serde_json::Map<String, serde_json::Value> = (0..JSON_SHAPE_MAX_FIELDS + 3)
                .map(|i| (format!("f{i:03}"), json!("CANARY")))
                .collect();
            let shape = json_shape(&serde_json::Value::Object(fields));

            assert!(
                shape.ends_with(", f031: string, ... 3 more}"),
                "the first {JSON_SHAPE_MAX_FIELDS} fields are named and the rest counted: {shape}"
            );
            assert!(
                !shape.contains("f032"),
                "fields past the cap are not named: {shape}"
            );
            assert!(!shape.contains("CANARY"), "values are never shown: {shape}");
        }

        #[test]
        fn scalars_and_arrays_are_named_by_type() {
            assert_eq!(json_shape(&json!("CANARY")), "string");
            assert_eq!(json_shape(&json!([1, 2, 3])), "array of 3 items");
            assert_eq!(json_shape(&json!(null)), "null");
        }

        #[test]
        fn keys_that_are_not_graphql_names_are_counted_not_printed() {
            let shape = json_shape(&json!({
                "other": [1],
                "CANARY-KEY-alice@example.com": {"id": 1},
                "evil\n2026-01-01T00:00:00Z ERROR runtime: FORGED": 1
            }));

            assert_eq!(shape, "object {other: array, ... 2 more}");
        }

        /// Decode `record` into the schema inferred from `loaded`, as a page after
        /// the first is decoded, and return Arrow's real decode error.
        fn decode_error(
            loaded: &serde_json::Value,
            record: &serde_json::Value,
        ) -> (arrow::error::ArrowError, arrow::datatypes::Schema) {
            let schema =
                arrow::json::reader::infer_json_schema_from_iterator(std::iter::once(Ok::<
                    _,
                    arrow::error::ArrowError,
                >(
                    loaded
                )))
                .expect("the loaded record infers a schema");
            let buf = record.to_string();
            let error = arrow::json::ReaderBuilder::new(std::sync::Arc::new(schema.clone()))
                .build(std::io::Cursor::new(buf.as_bytes()))
                .expect("the reader builds")
                .collect::<Result<Vec<_>, _>>()
                .expect_err("the record does not fit the schema");
            (error, schema)
        }

        #[test]
        fn a_schema_mismatch_names_the_field_and_types_without_the_value() {
            let loaded = json!({"id": 1, "note": "ok", "profile": {"city": "ok"}});
            let cases = [
                (
                    json!({"id": "CANARY-STRING", "note": "CANARY-NOTE"}),
                    "A record's field 'id' is string, which does not fit the table's column type Int64.",
                ),
                (
                    json!({"id": {"ssn": "CANARY-SSN", "cards": ["CANARY-CARD"]}}),
                    "A record's field 'id' is object, which does not fit the table's column type Int64.",
                ),
                (
                    json!({"id": [{"ssn": "CANARY-SSN"}]}),
                    "A record's field 'id' is array, which does not fit the table's column type Int64.",
                ),
                (
                    json!({"id": 1, "profile": "CANARY-PROFILE"}),
                    "A record's field 'profile' is string, which does not fit the table's column type object.",
                ),
                (
                    json!({"id": 1, "profile": {"city": {"zip": "CANARY-ZIP"}}}),
                    "A record's field 'profile.city' is object, which does not fit the table's column type Utf8.",
                ),
            ];
            for (record, expected) in cases {
                let (error, schema) = decode_error(&loaded, &record);
                assert!(
                    error.to_string().contains("CANARY"),
                    "Arrow's own error quotes the value, which is why it is not used: {error}"
                );
                let message = record_schema_mismatch_message(&error, &record, &schema);
                assert!(
                    message.starts_with(expected),
                    "for {record}: expected {expected:?}, got {message:?}"
                );
                assert!(
                    !message.contains("CANARY"),
                    "values are never shown: {message}"
                );
            }
        }

        #[test]
        fn graphql_errors_are_summarised_by_bounded_messages() {
            let long = "x".repeat(1000);
            let response = json!({"errors": [
                {"message": "first\nline", "extensions": {"value": "CANARY-EXT"}},
                {"path": ["CANARY-PATH"]},
                {"message": long},
                {"message": "CANARY-FOURTH"}
            ]});
            let summary = graphql_errors_summary(&response).expect("errors are present");

            assert!(summary.starts_with("\"first\\nline\"; an entry without a message; \"xxx"));
            assert!(summary.ends_with("...; ... 1 more"), "{summary}");
            assert!(!summary.contains("CANARY"), "{summary}");
            assert!(!summary.contains('\n'), "{summary}");

            assert_eq!(graphql_errors_summary(&json!({"errors": []})), None);
            assert_eq!(graphql_errors_summary(&json!({"errors": null})), None);
            assert_eq!(
                graphql_errors_summary(&json!({"errors": {"CANARY-KEY-a@b": "CANARY"}})),
                Some("object {... 1 more}".to_string())
            );
        }

        /// An `errors` member that is one string is the API's message: it is shown as an
        /// entry's message is, escaped and bounded.
        #[test]
        fn a_string_of_errors_is_shown_as_a_bounded_message() {
            assert_eq!(
                graphql_errors_summary(&json!({"errors": "Rate limit\nexceeded"})),
                Some("\"Rate limit\\nexceeded\"".to_string())
            );
            let long = "x".repeat(1000);
            assert_eq!(
                graphql_errors_summary(&json!({"errors": long})),
                Some(format!("\"{}\"...", "x".repeat(200)))
            );
        }

        #[test]
        fn a_schema_inference_failure_describes_records_by_structure() {
            assert_eq!(
                schema_inference_failure_message(&[json!({"id": 1}), json!("CANARY")]),
                "Record 1 at the dataset's `json_pointer` is string, not an object, so no table schema can be inferred. Set the dataset's `json_pointer` to the path of the rows in the response."
            );

            let records = [json!({"id": 1}), json!({"id": {"ssn": "CANARY"}})];
            assert!(
                arrow::json::reader::infer_json_schema_from_iterator(
                    records.iter().map(Ok::<_, arrow::error::ArrowError>)
                )
                .is_err(),
                "Arrow cannot combine a scalar and an object"
            );
            assert_eq!(
                schema_inference_failure_message(&records),
                "No table schema can be inferred from the response: field 'id' is scalar in one record and object in another."
            );
        }
    }

    /// A byte that is not valid UTF-8 becomes U+FFFD, three bytes of text. The body and
    /// its text are held together while the response is parsed, so a response needs
    /// room in the query memory pool for both.
    mod response_text_memory {
        use std::sync::Arc;

        use arrow::array::StringArray;
        use arrow::datatypes::{DataType, Field, Schema};
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        use url::Url;
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        use crate::graphql::builder::GraphQLClientBuilder;
        use crate::graphql::client::{GraphQLQuery, UnnestBehavior};

        const INVALID: usize = 1024 * 1024;

        async fn fetch(server: &MockServer, limit: usize) -> (Result<String, String>, usize) {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
            let client = GraphQLClientBuilder::new(
                Url::parse(&format!("{}/graphql", server.uri())).expect("valid URL"),
                UnnestBehavior::Depth(0),
            )
            .with_json_pointer(Some("/data/items"))
            .with_schema(Some(Arc::new(Schema::new(vec![Field::new(
                "id",
                DataType::Utf8,
                true,
            )]))))
            .build(reqwest::Client::builder(), Arc::clone(&pool))
            .expect("client to build");
            let query = GraphQLQuery::try_from(Arc::<str>::from("query { items { id } }"))
                .expect("query to parse")
                .with_json_pointer(Arc::from("/data/items"));
            let result = client
                .execute(&query, None, None, None, None, None)
                .await
                .map_err(|error| error.to_string())
                .map(|result| {
                    let batch = result.records.first().expect("one batch");
                    batch
                        .column_by_name("id")
                        .expect("the id column")
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .expect("a string column")
                        .value(0)
                        .to_string()
                });
            (result, pool.reserved())
        }

        #[tokio::test]
        async fn a_body_whose_text_outgrows_it_is_held_to_the_pool() {
            let mut body = br#"{"data":{"items":[{"id":""#.to_vec();
            body.extend(std::iter::repeat_n(0xff_u8, INVALID));
            body.extend_from_slice(br#""}]}}"#);
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "application/json")
                        .set_body_bytes(body.clone()),
                )
                .mount(&server)
                .await;
            // The text is the body with each invalid byte three bytes long.
            let text = body.len() + 2 * INVALID;

            for limit in [3 * INVALID, body.len() + text - 1] {
                match fetch(&server, limit).await {
                    (Ok(id), _) => panic!(
                        "a {}-byte body whose text is {text} bytes was parsed under a \
                         {limit}-byte limit (its id alone is {} bytes)",
                        body.len(),
                        id.len()
                    ),
                    (Err(message), reserved) => {
                        assert!(
                            message.contains(
                                "holding the decoded data would pass the query memory limit"
                            ),
                            "{message}"
                        );
                        assert_eq!(reserved, 0, "a refused response holds nothing");
                    }
                }
            }

            let (id, _) = fetch(&server, body.len() + text).await;
            assert_eq!(
                id.expect("a pool with room for the body and its text parses it"),
                "\u{FFFD}".repeat(INVALID)
            );
        }
    }

    /// The nested-pagination path end to end over a mock server: an outer page
    /// whose child connection is truncated, the `node(id:)` follow-ups, and the
    /// terminal page. The live full-history tests are `#[ignore]`, so without
    /// this nothing guards the feature in CI.
    mod nested_pagination {
        use std::sync::Arc;

        use arrow::array::{Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use serde_json::{Value, json};
        use url::Url;
        use wiremock::matchers::{body_string_contains, method};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        use crate::graphql::builder::GraphQLClientBuilder;
        use crate::graphql::client::{
            GraphQLQuery, NestedConnectionPager, UnnestBehavior, UnnestHandler,
        };

        const OUTER_QUERY: &str = "query { view(first: 10) {
            nodes { id reviews(first: 2) { totalCount pageInfo { hasNextPage endCursor } nodes { id } } }
            pageInfo { hasNextPage endCursor }
        } }";

        fn reviews_page(nodes: &[&str], has_next: bool, end_cursor: &str) -> Value {
            json!({
                "totalCount": 5,
                "pageInfo": {"hasNextPage": has_next, "endCursor": end_cursor},
                "nodes": nodes.iter().map(|id| json!({"id": id})).collect::<Vec<_>>(),
            })
        }

        #[tokio::test]
        async fn follow_up_pages_emit_every_child_once_and_request_cursors_in_order() {
            let server = MockServer::start().await;

            // Most specific first: the follow-ups are keyed on their cursor.
            Mock::given(method("POST"))
                .and(body_string_contains(r#"after: \"c2\""#))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"node": {"reviews": reviews_page(&["R5"], false, "c3")}}
                })))
                .mount(&server)
                .await;

            Mock::given(method("POST"))
                .and(body_string_contains(r#"after: \"c1\""#))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"node": {"reviews": reviews_page(&["R3", "R4"], true, "c2")}}
                })))
                .mount(&server)
                .await;

            Mock::given(method("POST"))
                .and(body_string_contains("view(first: 10)"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"view": {
                        "nodes": [{"id": "PR_1", "reviews": reviews_page(&["R1", "R2"], true, "c1")}],
                        "pageInfo": {"hasNextPage": false, "endCursor": Value::Null},
                    }}
                })))
                .mount(&server)
                .await;

            // Flatten each parent into one row per review, the way the GitHub
            // connector's fan-out does, so every child is countable.
            let unnest_reviews: UnnestHandler = Box::new(|parent: &Value| {
                Ok(parent
                    .get("reviews")
                    .and_then(|c| c.get("nodes"))
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default())
            });

            let client = GraphQLClientBuilder::new(
                Url::parse(&format!("{}/graphql", server.uri())).expect("valid URL"),
                UnnestBehavior::Custom(unnest_reviews),
            )
            .with_json_pointer(Some("/data/view/nodes"))
            .with_schema(Some(Arc::new(Schema::new(vec![Field::new(
                "id",
                DataType::Utf8,
                true,
            )]))))
            .with_nested_pager(Some(NestedConnectionPager {
                connection_key: "reviews",
                parent_id_key: "id",
                type_condition: "PullRequest",
                node_selection: "id",
                page_size: 2,
            }))
            .build(
                reqwest::Client::builder(),
                std::sync::Arc::new(
                    datafusion::execution::memory_pool::UnboundedMemoryPool::default(),
                ),
            )
            .expect("client to build");

            // The provider normally stamps the client's pointer onto the query;
            // inference would otherwise walk into the nested connection.
            let query = GraphQLQuery::try_from(Arc::<str>::from(OUTER_QUERY))
                .expect("query to parse")
                .with_json_pointer(Arc::from("/data/view/nodes"));
            let result = client
                .execute(&query, None, None, None, None, None)
                .await
                .expect("the nested connection to be completed");

            let mut ids: Vec<String> = Vec::new();
            for batch in &result.records {
                let column = batch
                    .column_by_name("id")
                    .expect("the id column")
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("id to be a string column");
                for i in 0..column.len() {
                    ids.push(column.value(i).to_string());
                }
            }

            assert_eq!(
                ids,
                vec!["R1", "R2", "R3", "R4", "R5"],
                "every child of the truncated connection must be emitted exactly once"
            );

            // `after:` forces the pages of one parent to be sequential.
            let bodies: Vec<String> = server
                .received_requests()
                .await
                .expect("recorded requests")
                .iter()
                .map(|r| String::from_utf8_lossy(&r.body).to_string())
                .collect();
            let cursor_order: Vec<&str> = bodies
                .iter()
                .filter_map(|b| {
                    if b.contains(r#"after: \"c1\""#) {
                        Some("c1")
                    } else if b.contains(r#"after: \"c2\""#) {
                        Some("c2")
                    } else {
                        None
                    }
                })
                .collect();
            assert_eq!(
                cursor_order,
                vec!["c1", "c2"],
                "follow-up pages of one parent must be requested in cursor order"
            );
        }

        /// Nested overflow pages go through the same retry policy as outer
        /// pages. A 403 `rate limit` on the first `after:` follow-up must not
        /// abort the scan; the next attempt completes the connection.
        #[tokio::test]
        async fn a_transient_rate_limit_on_a_nested_page_is_retried() {
            let server = MockServer::start().await;

            Mock::given(method("POST"))
                .and(body_string_contains(r#"after: \"c2\""#))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"node": {"reviews": reviews_page(&["R5"], false, "c3")}}
                })))
                .mount(&server)
                .await;

            Mock::given(method("POST"))
                .and(body_string_contains(r#"after: \"c1\""#))
                .respond_with(ResponseTemplate::new(403).set_body_json(json!({
                    "message": "API rate limit exceeded for user"
                })))
                .up_to_n_times(1)
                .mount(&server)
                .await;

            Mock::given(method("POST"))
                .and(body_string_contains(r#"after: \"c1\""#))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"node": {"reviews": reviews_page(&["R3", "R4"], true, "c2")}}
                })))
                .mount(&server)
                .await;

            Mock::given(method("POST"))
                .and(body_string_contains("view(first: 10)"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"view": {
                        "nodes": [{"id": "PR_1", "reviews": reviews_page(&["R1", "R2"], true, "c1")}],
                        "pageInfo": {"hasNextPage": false, "endCursor": Value::Null},
                    }}
                })))
                .mount(&server)
                .await;

            let unnest_reviews: UnnestHandler = Box::new(|parent: &Value| {
                Ok(parent
                    .get("reviews")
                    .and_then(|c| c.get("nodes"))
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default())
            });

            let client = GraphQLClientBuilder::new(
                Url::parse(&format!("{}/graphql", server.uri())).expect("valid URL"),
                UnnestBehavior::Custom(unnest_reviews),
            )
            .with_json_pointer(Some("/data/view/nodes"))
            .with_schema(Some(Arc::new(Schema::new(vec![Field::new(
                "id",
                DataType::Utf8,
                true,
            )]))))
            .with_nested_pager(Some(NestedConnectionPager {
                connection_key: "reviews",
                parent_id_key: "id",
                type_condition: "PullRequest",
                node_selection: "id",
                page_size: 2,
            }))
            .build(
                reqwest::Client::builder(),
                std::sync::Arc::new(
                    datafusion::execution::memory_pool::UnboundedMemoryPool::default(),
                ),
            )
            .expect("client to build");

            let query = GraphQLQuery::try_from(Arc::<str>::from(OUTER_QUERY))
                .expect("query to parse")
                .with_json_pointer(Arc::from("/data/view/nodes"));
            let result = client
                .execute(&query, None, None, None, None, None)
                .await
                .expect("a retried nested page must complete the connection");

            let mut ids: Vec<String> = Vec::new();
            for batch in &result.records {
                let column = batch
                    .column_by_name("id")
                    .expect("the id column")
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("id to be a string column");
                for i in 0..column.len() {
                    ids.push(column.value(i).to_string());
                }
            }

            assert_eq!(
                ids,
                vec!["R1", "R2", "R3", "R4", "R5"],
                "the scan must emit every child after retrying the rate-limited nested page"
            );

            let c1_attempts = server
                .received_requests()
                .await
                .expect("recorded requests")
                .iter()
                .filter(|r| String::from_utf8_lossy(&r.body).contains(r#"after: \"c1\""#))
                .count();
            assert!(
                c1_attempts >= 2,
                "the rate-limited nested page must be requested again, got {c1_attempts}"
            );
            let outer_requests = server
                .received_requests()
                .await
                .expect("recorded requests")
                .iter()
                .filter(|r| String::from_utf8_lossy(&r.body).contains("view(first: 10)"))
                .count();
            assert_eq!(
                outer_requests, 1,
                "retrying a nested page must not refetch the outer page, got {outer_requests}"
            );
        }

        /// A follow-up page that repeats its `endCursor` must fail immediately.
        /// Outer pagination already stops on a repeated cursor; without this
        /// guard the nested loop would issue ~1,000 identical `after:` requests.
        #[tokio::test]
        async fn a_repeated_nested_cursor_fails_without_spinning() {
            let server = MockServer::start().await;

            Mock::given(method("POST"))
                .and(body_string_contains(r#"after: \"c1\""#))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"node": {"reviews": reviews_page(&["R3", "R4"], true, "c1")}}
                })))
                .mount(&server)
                .await;

            Mock::given(method("POST"))
                .and(body_string_contains("view(first: 10)"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"view": {
                        "nodes": [{"id": "PR_1", "reviews": reviews_page(&["R1", "R2"], true, "c1")}],
                        "pageInfo": {"hasNextPage": false, "endCursor": Value::Null},
                    }}
                })))
                .mount(&server)
                .await;

            let unnest_reviews: UnnestHandler = Box::new(|parent: &Value| {
                Ok(parent
                    .get("reviews")
                    .and_then(|c| c.get("nodes"))
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default())
            });

            let client = GraphQLClientBuilder::new(
                Url::parse(&format!("{}/graphql", server.uri())).expect("valid URL"),
                UnnestBehavior::Custom(unnest_reviews),
            )
            .with_json_pointer(Some("/data/view/nodes"))
            .with_schema(Some(Arc::new(Schema::new(vec![Field::new(
                "id",
                DataType::Utf8,
                true,
            )]))))
            .with_nested_pager(Some(NestedConnectionPager {
                connection_key: "reviews",
                parent_id_key: "id",
                type_condition: "PullRequest",
                node_selection: "id",
                page_size: 2,
            }))
            .build(
                reqwest::Client::builder(),
                std::sync::Arc::new(
                    datafusion::execution::memory_pool::UnboundedMemoryPool::default(),
                ),
            )
            .expect("client to build");

            let query = GraphQLQuery::try_from(Arc::<str>::from(OUTER_QUERY))
                .expect("query to parse")
                .with_json_pointer(Arc::from("/data/view/nodes"));
            let error = client
                .execute(&query, None, None, None, None, None)
                .await
                .expect_err("a repeated nested cursor must fail the scan");
            assert!(
                error.to_string().contains("same endCursor"),
                "the error must name the repeated cursor, got: {error}"
            );

            let c1_attempts = server
                .received_requests()
                .await
                .expect("recorded requests")
                .iter()
                .filter(|r| String::from_utf8_lossy(&r.body).contains(r#"after: \"c1\""#))
                .count();
            assert_eq!(
                c1_attempts, 1,
                "a repeated cursor must not be requested again, got {c1_attempts}"
            );
        }

        #[test]
        fn nested_follow_up_query_parses_pagination_so_gateway_shrink_keeps_after() {
            let pager = NestedConnectionPager {
                connection_key: "reviews",
                parent_id_key: "id",
                type_condition: "PullRequest",
                node_selection: "id",
                page_size: 100,
            };
            let query: GraphQLQuery = Arc::<str>::from(pager.next_page_query("PR_1", "c1"))
                .try_into()
                .expect("follow-up query to parse");
            assert!(
                query.pagination_parameters.is_some(),
                "nested follow-up must parse first/after so shrink can rewrite first"
            );

            let rewritten = query
                .to_string_with_page_size(None, Some("c1".to_string()), Some(25))
                .expect("page-size rewrite");
            assert!(
                rewritten.contains("first: 25"),
                "gateway shrink must rewrite first:, got {rewritten}"
            );
            assert!(
                rewritten.contains(r#"after: "c1""#),
                "gateway shrink must keep the nested after cursor, got {rewritten}"
            );
        }

        /// A nested `endCursor` is opaque server data: a quote or backslash in it
        /// must reach the follow-up query escaped, or the query is invalid GraphQL.
        #[tokio::test]
        async fn a_nested_cursor_with_quotes_is_sent_escaped() {
            let server = MockServer::start().await;
            let cursor = r#"cur"so\r"#;

            Mock::given(method("POST"))
                .and(body_string_contains("node(id:"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"node": {"reviews": reviews_page(&["R3"], false, "c2")}}
                })))
                .mount(&server)
                .await;

            Mock::given(method("POST"))
                .and(body_string_contains("view(first: 10)"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"view": {
                        "nodes": [{"id": "PR_1", "reviews": reviews_page(&["R1", "R2"], true, cursor)}],
                        "pageInfo": {"hasNextPage": false, "endCursor": Value::Null},
                    }}
                })))
                .mount(&server)
                .await;

            let unnest_reviews: UnnestHandler = Box::new(|parent: &Value| {
                Ok(parent
                    .get("reviews")
                    .and_then(|c| c.get("nodes"))
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default())
            });

            let client = GraphQLClientBuilder::new(
                Url::parse(&format!("{}/graphql", server.uri())).expect("valid URL"),
                UnnestBehavior::Custom(unnest_reviews),
            )
            .with_json_pointer(Some("/data/view/nodes"))
            .with_schema(Some(Arc::new(Schema::new(vec![Field::new(
                "id",
                DataType::Utf8,
                true,
            )]))))
            .with_nested_pager(Some(NestedConnectionPager {
                connection_key: "reviews",
                parent_id_key: "id",
                type_condition: "PullRequest",
                node_selection: "id",
                page_size: 2,
            }))
            .build(
                reqwest::Client::builder(),
                std::sync::Arc::new(
                    datafusion::execution::memory_pool::UnboundedMemoryPool::default(),
                ),
            )
            .expect("client to build");

            let query = GraphQLQuery::try_from(Arc::<str>::from(OUTER_QUERY))
                .expect("query to parse")
                .with_json_pointer(Arc::from("/data/view/nodes"));
            client
                .execute(&query, None, None, None, None, None)
                .await
                .expect("the follow-up page must complete the connection");

            let follow_up: Vec<String> = server
                .received_requests()
                .await
                .expect("recorded requests")
                .iter()
                .filter_map(|r| serde_json::from_slice::<Value>(&r.body).ok())
                .filter_map(|body| {
                    body.get("query")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
                .filter(|q| q.contains("node(id:"))
                .collect();
            assert_eq!(
                follow_up.len(),
                1,
                "one follow-up request, got {follow_up:?}"
            );
            assert!(
                follow_up[0].contains(r#"after: "cur\"so\\r""#),
                "the cursor must be escaped in the follow-up query, got {}",
                follow_up[0]
            );
        }

        /// A 502 on a nested follow-up must retry with a smaller `first:` and
        /// the same `after:` cursor, not resend the original page size.
        #[tokio::test]
        async fn a_gateway_error_on_a_nested_page_retries_with_a_smaller_first() {
            let server = MockServer::start().await;

            Mock::given(method("POST"))
                .and(body_string_contains(r#"after: \"c1\""#))
                .respond_with(ResponseTemplate::new(502).set_body_string("Bad Gateway"))
                .up_to_n_times(1)
                .mount(&server)
                .await;

            Mock::given(method("POST"))
                .and(body_string_contains(r#"after: \"c1\""#))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"node": {"reviews": reviews_page(&["R3", "R4", "R5"], false, "c2")}}
                })))
                .mount(&server)
                .await;

            Mock::given(method("POST"))
                .and(body_string_contains("view(first: 10)"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"view": {
                        "nodes": [{"id": "PR_1", "reviews": reviews_page(&["R1", "R2"], true, "c1")}],
                        "pageInfo": {"hasNextPage": false, "endCursor": Value::Null},
                    }}
                })))
                .mount(&server)
                .await;

            let unnest_reviews: UnnestHandler = Box::new(|parent: &Value| {
                Ok(parent
                    .get("reviews")
                    .and_then(|c| c.get("nodes"))
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default())
            });

            let client = GraphQLClientBuilder::new(
                Url::parse(&format!("{}/graphql", server.uri())).expect("valid URL"),
                UnnestBehavior::Custom(unnest_reviews),
            )
            .with_json_pointer(Some("/data/view/nodes"))
            .with_schema(Some(Arc::new(Schema::new(vec![Field::new(
                "id",
                DataType::Utf8,
                true,
            )]))))
            .with_nested_pager(Some(NestedConnectionPager {
                connection_key: "reviews",
                parent_id_key: "id",
                type_condition: "PullRequest",
                node_selection: "id",
                page_size: 2,
            }))
            .build(
                reqwest::Client::builder(),
                std::sync::Arc::new(
                    datafusion::execution::memory_pool::UnboundedMemoryPool::default(),
                ),
            )
            .expect("client to build");

            let query = GraphQLQuery::try_from(Arc::<str>::from(OUTER_QUERY))
                .expect("query to parse")
                .with_json_pointer(Arc::from("/data/view/nodes"));
            client
                .execute(&query, None, None, None, None, None)
                .await
                .expect("a shrunken nested retry must complete the connection");

            let c1_bodies: Vec<String> = server
                .received_requests()
                .await
                .expect("recorded requests")
                .iter()
                .filter(|r| String::from_utf8_lossy(&r.body).contains(r#"after: \"c1\""#))
                .map(|r| String::from_utf8_lossy(&r.body).into_owned())
                .collect();
            assert_eq!(
                c1_bodies.len(),
                2,
                "gateway retry must send the nested page twice, got {}",
                c1_bodies.len()
            );
            assert!(
                c1_bodies[0].contains("first: 2"),
                "first attempt uses the pager page size, got {}",
                c1_bodies[0]
            );
            assert!(
                c1_bodies[1].contains("first: 1") && c1_bodies[1].contains(r#"after: \"c1\""#),
                "retry must shrink first: and keep after:, got {}",
                c1_bodies[1]
            );
        }
    }

    mod empty_page_schema {
        use std::sync::Arc;

        use arrow::array::RecordBatch;
        use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
        use serde_json::json;
        use url::Url;

        use crate::graphql::builder::GraphQLClientBuilder;
        use crate::graphql::client::{
            GraphQLClient, GraphQLQuery, GraphQLQueryResult, PaginationStall, UnnestBehavior,
        };

        const UNPAGINATED_QUERY: &str = "query { view { nodes { id } } }";
        const PAGINATED_QUERY: &str =
            "query { view(first: 10) { nodes { id } pageInfo { hasNextPage endCursor } } }";

        fn configured_schema() -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, true),
                Field::new("title", DataType::Utf8, true),
            ]))
        }

        fn client_with_schema(schema: Option<SchemaRef>) -> GraphQLClient {
            GraphQLClientBuilder::new(
                Url::parse("https://example.com/graphql").expect("valid URL"),
                UnnestBehavior::Depth(0),
            )
            .with_json_pointer(Some("/data/view/nodes"))
            .with_schema(schema)
            .build(
                reqwest::Client::builder(),
                std::sync::Arc::new(
                    datafusion::execution::memory_pool::UnboundedMemoryPool::default(),
                ),
            )
            .expect("client to build")
        }

        fn process(
            client: &GraphQLClient,
            query_str: &str,
            schema_override: Option<&SchemaRef>,
            cursor: Option<&str>,
            response: &serde_json::Value,
        ) -> GraphQLQueryResult {
            let query =
                GraphQLQuery::try_from(Arc::<str>::from(query_str)).expect("query to parse");

            futures::executor::block_on(client.process_response(
                &query,
                schema_override,
                None,
                cursor,
                response,
                None,
                None,
            ))
            .expect("an empty page is a valid response, not an error")
        }

        /// Regression test for #13004: a first page with no rows must not discard the configured
        /// schema, or preflight builds the table from `Schema::empty()` and the dataset fails to
        /// connect.
        #[test]
        fn empty_page_keeps_the_configured_schema() {
            let schema = configured_schema();
            let client = client_with_schema(Some(Arc::clone(&schema)));

            let result = process(
                &client,
                UNPAGINATED_QUERY,
                None,
                None,
                &json!({"data": {"view": {"nodes": []}}}),
            );

            assert!(result.records.is_empty(), "an empty page yields no rows");
            assert_eq!(result.schema, schema);
        }

        /// A null payload is the same shape as an empty page: GitHub returns `nodes: null` rather
        /// than `[]` for some resources.
        #[test]
        fn null_payload_keeps_the_configured_schema() {
            let schema = configured_schema();
            let client = client_with_schema(Some(Arc::clone(&schema)));

            let result = process(
                &client,
                UNPAGINATED_QUERY,
                None,
                None,
                &json!({"data": {"view": {"nodes": null}}}),
            );

            assert_eq!(result.records, [] as [RecordBatch; 0]);
            assert_eq!(result.schema, schema);
        }

        /// A page that says more rows follow, but gives no usable cursor for them, reports the
        /// stall, or the scan would end short as a success. Its rows count, unless it repeats the
        /// cursor it was requested with: it may then be the previous page again.
        #[test]
        fn a_page_without_a_usable_next_cursor_reports_the_stall() {
            let schema = configured_schema();
            let client = client_with_schema(Some(Arc::clone(&schema)));
            let page = |page_info: serde_json::Value, nodes: serde_json::Value| {
                let result = process(
                    &client,
                    PAGINATED_QUERY,
                    None,
                    Some("cursor-1"),
                    &json!({"data": {"view": {"nodes": nodes, "pageInfo": page_info}}}),
                );
                assert_eq!(result.schema, schema);
                let rows: usize = result.records.iter().map(RecordBatch::num_rows).sum();
                (rows, result.cursor, result.stall)
            };
            let one = || json!([{"id": "1", "title": "a"}]);
            let next = || Some("cursor-2".to_string());
            let no_cursor = Some(PaginationStall::NoCursor);

            for (page_info, nodes, expected) in [
                (
                    json!({"hasNextPage": true, "endCursor": "cursor-1"}),
                    one(),
                    (0, None, Some(PaginationStall::RepeatedCursor)),
                ),
                (
                    json!({"hasNextPage": true, "endCursor": null}),
                    one(),
                    (1, None, no_cursor),
                ),
                (
                    json!({"hasNextPage": true, "endCursor": ""}),
                    one(),
                    (1, None, no_cursor),
                ),
                (
                    json!({"hasNextPage": true, "endCursor": 7}),
                    one(),
                    (1, None, no_cursor),
                ),
                (
                    json!({"hasNextPage": true}),
                    json!([]),
                    (0, None, no_cursor),
                ),
                (
                    json!({"hasNextPage": true}),
                    json!(null),
                    (0, None, no_cursor),
                ),
                // Pages that can go on, with and without rows of their own.
                (
                    json!({"hasNextPage": true, "endCursor": "cursor-2"}),
                    one(),
                    (1, next(), None),
                ),
                (
                    json!({"hasNextPage": true, "endCursor": "cursor-2"}),
                    json!([]),
                    (0, next(), None),
                ),
                (
                    json!({"hasNextPage": true, "endCursor": "cursor-2"}),
                    json!(null),
                    (0, next(), None),
                ),
                // The last page, whatever its cursor.
                (
                    json!({"hasNextPage": false, "endCursor": "cursor-1"}),
                    one(),
                    (1, None, None),
                ),
                (
                    json!({"hasNextPage": false, "endCursor": null}),
                    one(),
                    (1, None, None),
                ),
                (json!(null), json!(null), (0, None, None)),
            ] {
                assert_eq!(
                    page(page_info.clone(), nodes),
                    expected,
                    "pageInfo {page_info}"
                );
            }
        }

        /// A per-query schema override outranks the client's configured schema on an empty page,
        /// matching the precedence a non-empty page already used.
        #[test]
        fn schema_override_outranks_the_configured_schema_on_an_empty_page() {
            let override_schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
                "only_field",
                DataType::Int64,
                true,
            )]));
            let client = client_with_schema(Some(configured_schema()));

            let result = process(
                &client,
                UNPAGINATED_QUERY,
                Some(&override_schema),
                None,
                &json!({"data": {"view": {"nodes": []}}}),
            );

            assert_eq!(result.schema, override_schema);
        }

        /// With nothing configured there is still nothing to infer from, so an empty page keeps
        /// reporting an empty schema.
        #[test]
        fn empty_page_without_a_configured_schema_stays_empty() {
            let client = client_with_schema(None);

            let result = process(
                &client,
                UNPAGINATED_QUERY,
                None,
                None,
                &json!({"data": {"view": {"nodes": []}}}),
            );

            assert_eq!(result.schema.fields().len(), 0);
        }

        /// A page that does have rows is unaffected: the configured schema is what its batches are
        /// parsed with.
        #[test]
        fn non_empty_page_still_parses_with_the_configured_schema() {
            let schema = configured_schema();
            let client = client_with_schema(Some(Arc::clone(&schema)));

            let result = process(
                &client,
                UNPAGINATED_QUERY,
                None,
                None,
                &json!({"data": {"view": {"nodes": [{"id": "1", "title": "a"}]}}}),
            );

            assert_eq!(result.schema, schema);
            assert_eq!(
                result
                    .records
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum::<usize>(),
                1
            );
        }
    }

    mod nested_connection_pager {
        use std::sync::Arc;

        use crate::graphql::client::{GraphQLQuery, NestedConnectionPager};

        fn pager() -> NestedConnectionPager {
            NestedConnectionPager {
                connection_key: "reviews",
                parent_id_key: "pull_request_id",
                type_condition: "PullRequest",
                node_selection: "id\nstate",
                page_size: 100,
            }
        }

        #[test]
        fn follow_up_query_parses_and_keeps_the_after_cursor() {
            let query_str = pager().next_page_query("PR_1", "Y3Vyc29y");
            let mut query = GraphQLQuery::try_from(Arc::<str>::from(query_str.as_str()))
                .expect("follow-up query must parse");
            query.pagination_parameters = None;
            let rendered = query
                .to_string_with_page_size(None, None, None)
                .expect("follow-up query must render");

            assert!(
                rendered.contains("after:") && rendered.contains("Y3Vyc29y"),
                "clearing pagination_parameters must keep the after cursor, got:\n{rendered}"
            );
            assert!(rendered.contains("... on PullRequest") || rendered.contains("PullRequest"));
        }

        #[test]
        fn follow_up_query_escapes_quotes_in_ids_and_cursors() {
            let query_str = pager().next_page_query(r#"id"x"#, r#"cur"sor"#);
            assert!(
                query_str.contains(r#"id\"x"#) && query_str.contains(r#"cur\"sor"#),
                "quotes in node ids and cursors must be escaped, got:\n{query_str}"
            );
            GraphQLQuery::try_from(Arc::<str>::from(query_str.as_str()))
                .expect("escaped follow-up query must parse");
        }
    }

    struct TestPaginationParseCase {
        name: &'static str,
        query: &'static str,
        expected: (Option<PaginationParameters>, Option<String>),
    }

    #[test]
    #[expect(clippy::needless_raw_string_hashes)]
    fn test_pagination_parse() {
        let test_cases = vec![
            TestPaginationParseCase {
                name: "Basic query with pageInfo",
                query: r#"
                    query {
                        users(first: 10) {
                            pageInfo {
                                hasNextPage
                                endCursor
                            }
                        }
                    }
                "#,
                expected: (
                    Some(PaginationParameters {
                        resource_name: "users".to_owned(),
                        pagination_argument: super::PaginationArgument::First(10),
                        page_info_path: Some("/users/pageInfo".into()),
                        other_arguments: vec![],
                    }),
                    None,
                ),
            },
            TestPaginationParseCase {
                name: "Query with reversed pageInfo fields",
                query: r#"
                    query {
                        users(first: 10) {
                            pageInfo {
                                endCursor
                                hasNextPage
                            }
                        }
                    }
                "#,
                expected: (
                    Some(PaginationParameters {
                        resource_name: "users".to_owned(),
                        pagination_argument: super::PaginationArgument::First(10),
                        page_info_path: Some("/users/pageInfo".into()),
                        other_arguments: vec![],
                    }),
                    None,
                ),
            },
            TestPaginationParseCase {
                name: "Query without pageInfo",
                query: r#"
                    query {
                        users(first: 10) {
                            name
                        }
                    }
                "#,
                expected: (None, None),
            },
            TestPaginationParseCase {
                name: "Nested query with pageInfo",
                query: r#"
                    query {
                        paginatedUsers(first: 2) {
                            users {
                                id
                                name
                                posts {
                                    id
                                    title
                                    content
                                }
                            }
                            pageInfo {
                                hasNextPage
                                endCursor
                            }
                        }
                    }
                "#,
                expected: (
                    Some(PaginationParameters {
                        resource_name: "paginatedUsers".to_owned(),
                        pagination_argument: super::PaginationArgument::First(2),
                        page_info_path: Some("/paginatedUsers/pageInfo".to_owned()),
                        other_arguments: vec![],
                    }),
                    Some("/data/paginatedUsers/users".into()),
                ),
            },
            TestPaginationParseCase {
                name: "Pagination with other fields",
                query: r#"
                    query {
                        paginatedUsers(first: 2, some_field: "value", integer_field: 10, boolean_field: true) {
                            users {
                                id
                                name
                                posts {
                                    id
                                    title
                                    content
                                }
                            }
                            pageInfo {
                                hasNextPage
                                endCursor
                            }
                        }
                    }
                "#,
                expected: (
                    Some(PaginationParameters {
                        resource_name: "paginatedUsers".to_owned(),
                        pagination_argument: super::PaginationArgument::First(2),
                        page_info_path: Some("/paginatedUsers/pageInfo".to_owned()),
                        other_arguments: vec![
                            super::FieldArgument {
                                name: "some_field".to_owned(),
                                value: r#""value""#.to_owned(),
                            },
                            super::FieldArgument {
                                name: "integer_field".to_owned(),
                                value: "10".to_owned(),
                            },
                            super::FieldArgument {
                                name: "boolean_field".to_owned(),
                                value: "true".to_owned(),
                            },
                        ],
                    }),
                    Some("/data/paginatedUsers/users".into()),
                ),
            },
            TestPaginationParseCase {
                name: "Aliased field with pageInfo uses alias in path",
                query: r#"
                    query {
                        repository(owner: "org", name: "repo") {
                            selected_ref: defaultBranchRef {
                                target {
                                    ... on Commit {
                                        history(first: 100) {
                                            pageInfo {
                                                hasNextPage
                                                endCursor
                                            }
                                            nodes {
                                                oid
                                                message
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                "#,
                expected: (
                    Some(PaginationParameters {
                        resource_name: "history".to_owned(),
                        pagination_argument: super::PaginationArgument::First(100),
                        page_info_path: Some(
                            "/repository/selected_ref/target/history/pageInfo".to_owned(),
                        ),
                        other_arguments: vec![],
                    }),
                    Some("/data/repository/selected_ref/target/history/nodes".into()),
                ),
            },
        ];

        for case in test_cases {
            let query = GraphQLQuery::try_from(Arc::from(case.query)).expect("Should parse query");
            let result = PaginationParameters::parse(&query.ast);
            assert_eq!(result, case.expected, "Failed test case: {}", case.name);
        }
    }

    #[test]
    fn test_pagination_apply() {
        let query = r"query {
            users(first: 10) {
                name
                pageInfo {
                    hasNextPage
                    endCursor
                }
            }
        }";

        let query = GraphQLQuery::try_from(Arc::from(query)).expect("Should parse query");
        let (pagination_parameters_opt, _) = PaginationParameters::parse(&query.ast);
        pagination_parameters_opt.expect("Should get pagination params");
        let new_query = query
            .to_string(None, Some("new_cursor".to_string()))
            .expect("Should build query");
        let expected_query = r#"query {
  users (first: 10, after: "new_cursor") {
    name
    pageInfo {
      hasNextPage
      endCursor
    }
  }
}
"#;
        assert_eq!(new_query, expected_query);

        let query = r#"query {
            users(after: "user_cursor", first: 10) {
                name
                pageInfo {
                    hasNextPage
                    endCursor
                }
            }
        }"#;

        let query = GraphQLQuery::try_from(Arc::from(query)).expect("Should parse query");
        let (pagination_parameters_opt, _) = PaginationParameters::parse(&query.ast);
        pagination_parameters_opt.expect("Should get pagination params");
        let new_query = query
            .to_string(None, Some("new_cursor".to_string()))
            .expect("Should build query");
        let expected_query = r#"query {
  users (first: 10, after: "new_cursor") {
    name
    pageInfo {
      hasNextPage
      endCursor
    }
  }
}
"#;
        assert_eq!(new_query, expected_query);

        let query = r"query {
            users(first: 10) {
                name
                pageInfo {
                    hasNextPage
                    endCursor
                }
            }
        }";

        let query = GraphQLQuery::try_from(Arc::from(query)).expect("Should parse query");
        let (pagination_parameters_opt, _) = PaginationParameters::parse(&query.ast);
        pagination_parameters_opt.expect("Should get pagination params");
        let new_query = query
            .to_string(Some(5), Some("new_cursor".to_string()))
            .expect("Should build query");
        let expected_query = r#"query {
  users (first: 5, after: "new_cursor") {
    name
    pageInfo {
      hasNextPage
      endCursor
    }
  }
}
"#;
        assert_eq!(new_query, expected_query);
    }

    #[test]
    fn test_page_size_override_reduces_first_below_query_default() {
        // Page size override should reduce a hard-coded `first: 100` down to 25
        // without requiring the caller to pass a `limit`.
        let query = r"query {
            users(first: 100) {
                name
                pageInfo {
                    hasNextPage
                    endCursor
                }
            }
        }";

        let query = GraphQLQuery::try_from(Arc::from(query)).expect("Should parse query");
        let new_query = query
            .to_string_with_page_size(None, None, Some(25))
            .expect("Should build query");
        assert!(
            new_query.contains("first: 25"),
            "Expected first: 25, got: {new_query}"
        );
        assert!(
            !new_query.contains("first: 100"),
            "Expected first: 100 to be replaced, got: {new_query}"
        );
    }

    #[test]
    fn test_page_size_override_does_not_exceed_limit() {
        // When both a limit and an override are given, the smaller wins.
        let query = r"query {
            users(first: 100) {
                name
                pageInfo {
                    hasNextPage
                    endCursor
                }
            }
        }";

        let query = GraphQLQuery::try_from(Arc::from(query)).expect("Should parse query");
        let new_query = query
            .to_string_with_page_size(Some(10), None, Some(50))
            .expect("Should build query");
        assert!(
            new_query.contains("first: 10"),
            "limit should win over override when smaller; got: {new_query}"
        );
    }

    #[test]
    fn test_reverse_fibonacci_shrink() {
        use super::reverse_fibonacci_shrink;

        // Exact ladder steps should descend to the next smaller step.
        assert_eq!(reverse_fibonacci_shrink(100), 55);
        assert_eq!(reverse_fibonacci_shrink(55), 34);
        assert_eq!(reverse_fibonacci_shrink(34), 21);
        assert_eq!(reverse_fibonacci_shrink(21), 13);
        assert_eq!(reverse_fibonacci_shrink(13), 8);
        assert_eq!(reverse_fibonacci_shrink(8), 5);
        assert_eq!(reverse_fibonacci_shrink(5), 3);
        assert_eq!(reverse_fibonacci_shrink(3), 2);
        assert_eq!(reverse_fibonacci_shrink(2), 1);
        assert_eq!(reverse_fibonacci_shrink(1), 1);
        assert_eq!(reverse_fibonacci_shrink(0), 1);

        // A size just above a rung skips that rung so the retry is actually smaller.
        assert_eq!(reverse_fibonacci_shrink(200), 100);
        assert_eq!(reverse_fibonacci_shrink(60), 34);
        assert_eq!(reverse_fibonacci_shrink(25), 13);
        assert_eq!(reverse_fibonacci_shrink(22), 13);
        assert_eq!(reverse_fibonacci_shrink(10), 8);
    }

    #[test]
    fn test_pagination_get_next_cursor_from_response() {
        // Forward cursor, with next page
        let query = r"query {
            users(first: 10) {
                name
                pageInfo {
                    hasNextPage
                    endCursor
                }
            }
        }";

        let query = GraphQLQuery::try_from(Arc::from(query)).expect("Should parse query");
        let (pagination_parameters_opt, _) = PaginationParameters::parse(&query.ast);
        let pagination_parameters =
            pagination_parameters_opt.expect("Failed to get pagination params");

        let response = serde_json::from_str(
            r#"{
            "data": {
                "users": {
                    "pageInfo": {
                        "hasNextPage": true,
                        "endCursor": "new_cursor"
                    }
                }
            }
        }"#,
        )
        .expect("Invalid json");

        let next_cursor = pagination_parameters.get_next_cursor_from_response(&response);
        assert_eq!(
            next_cursor,
            Some("new_cursor".to_string()),
            "Expected next cursor to be new_cursor"
        );

        // Backwards cursor, with previous page
        let query = r"query {
            users(last: 10) {
                name
                pageInfo {
                    hasPreviousPage
                    startCursor
                }
            }
        }";

        let query = GraphQLQuery::try_from(Arc::from(query)).expect("Should parse query");
        let (pagination_parameters_opt, _) = PaginationParameters::parse(&query.ast);
        let pagination_parameters =
            pagination_parameters_opt.expect("Failed to get pagination params");

        let response = serde_json::from_str(
            r#"{
            "data": {
                "users": {
                    "pageInfo": {
                        "hasPreviousPage": true,
                        "startCursor": "new_cursor"
                    }
                }
            }
        }"#,
        )
        .expect("Invalid json");

        let next_cursor = pagination_parameters.get_next_cursor_from_response(&response);
        assert_eq!(
            next_cursor,
            Some("new_cursor".to_string()),
            "Expected next cursor to be new_cursor"
        );

        // Backwards cursor, no pagination left
        let response = serde_json::from_str(
            r#"{
            "data": {
                "users": {

                }
            }
        }"#,
        )
        .expect("Invalid json");
        let next_cursor = pagination_parameters.get_next_cursor_from_response(&response);
        assert_eq!(next_cursor, None, "Should be None if no value returned");
    }

    #[test]
    fn test_handle_http_error() {
        let message = "test message";
        let response = serde_json::from_str(&format!(r#"{{"message": "{message}"}}"#))
            .expect("Failed to consturuct json");
        let status = StatusCode::BAD_REQUEST;
        let result = handle_http_error(status, &response, None);
        match result {
            Ok(()) => panic!("Expected error"),
            Err(e) => {
                assert!(e.to_string().contains(message));
            }
        }

        let response =
            serde_json::from_str(&format!(r#"{{ "error": {{"message": "{message}"}} }}"#))
                .expect("Failed to consturuct json");
        let status = StatusCode::BAD_REQUEST;
        let result = handle_http_error(status, &response, None);
        match result {
            Ok(()) => panic!("Expected error"),
            Err(e) => {
                assert!(e.to_string().contains(message));
            }
        }

        let response =
            serde_json::from_str(&format!(r#"{{ "errors": [{{"message": "{message}"}}] }}"#))
                .expect("Failed to consturuct json");
        let status = StatusCode::BAD_REQUEST;
        let result = handle_http_error(status, &response, None);
        match result {
            Ok(()) => panic!("Expected error"),
            Err(e) => {
                assert!(e.to_string().contains(message));
            }
        }

        let rate_limited_response =
            serde_json::from_str(r#"{"message": "API rate limit exceeded for user"}"#)
                .expect("Failed to construct json");
        let rate_limited_result =
            handle_http_error(StatusCode::FORBIDDEN, &rate_limited_response, None);
        match rate_limited_result {
            Ok(()) => panic!("Expected rate-limited error"),
            Err(super::Error::RateLimited { message, .. }) => {
                assert!(message.contains("rate limited"));
                assert!(message.contains("HTTP 403"));
            }
            Err(other) => panic!("Expected rate-limited error, got {other}"),
        }

        let retry_after_429 = handle_http_error(
            StatusCode::TOO_MANY_REQUESTS,
            &serde_json::from_str(r#"{"message":"slow down"}"#).expect("json"),
            Some(std::time::Duration::from_secs(120)),
        );
        match retry_after_429 {
            Err(super::Error::RateLimited { retry_after, .. }) => {
                assert_eq!(retry_after, Some(std::time::Duration::from_secs(120)));
            }
            other => panic!("expected RateLimited with Retry-After, got {other:?}"),
        }
    }

    #[test]
    fn test_json_object_unnesting() {
        let unnest_parameters = super::UnnestParameters {
            behavior: UnnestBehavior::Depth(100),
            duplicate_behavior: DuplicateBehavior::Error,
        };
        let object = serde_json::from_str(r#"{"a": {"b": 1}}"#).expect("Valid json");
        let result =
            super::unnest_json_object(&unnest_parameters, object).expect("To unnest JSON object");
        assert_eq!(result.len(), 1);

        let obj = result.first().expect("To get first unnested object");
        assert_eq!(
            obj,
            &Value::Object(serde_json::Map::from_iter(vec![(
                "b".to_string(),
                Value::Number(1.into())
            )]))
        );

        let unnest_parameters = super::UnnestParameters {
            behavior: UnnestBehavior::Depth(100),
            duplicate_behavior: DuplicateBehavior::Error,
        };
        let object =
            serde_json::from_str(r#"{"a": {"b": {"c": {"d": "1"}}}}"#).expect("Valid json");
        let result =
            super::unnest_json_object(&unnest_parameters, object).expect("To unnest JSON object");
        assert_eq!(result.len(), 1);

        let obj = result.first().expect("To get first unnested object");
        assert_eq!(
            obj,
            &Value::Object(serde_json::Map::from_iter(vec![(
                "d".to_string(),
                Value::String("1".to_string())
            )]))
        );
    }

    #[test]
    fn test_json_object_unnesting_respects_unnest_depth() {
        let unnest_parameters = super::UnnestParameters {
            behavior: UnnestBehavior::Depth(0),
            duplicate_behavior: DuplicateBehavior::Error,
        };
        let object = serde_json::from_str(r#"{"a": {"b": 1}}"#).expect("Valid json");
        let result =
            super::unnest_json_object(&unnest_parameters, object).expect("To unnest JSON object");
        assert_eq!(result.len(), 1);

        let obj = result.first().expect("To get first unnested object");
        assert_eq!(
            obj,
            &Value::Object(serde_json::Map::from_iter(vec![(
                "a".to_string(),
                Value::Object(serde_json::Map::from_iter(vec![(
                    "b".to_string(),
                    Value::Number(1.into())
                )]))
            )]))
        );

        let unnest_parameters = super::UnnestParameters {
            behavior: UnnestBehavior::Depth(1),
            duplicate_behavior: DuplicateBehavior::Error,
        };
        let object =
            serde_json::from_str(r#"{"a": {"b": {"c": {"d": "1"}}}}"#).expect("Valid json");
        let result =
            super::unnest_json_object(&unnest_parameters, object).expect("To unnest JSON object");
        assert_eq!(result.len(), 1);

        let obj = result.first().expect("To get first unnested object");
        assert_eq!(
            obj,
            &Value::Object(serde_json::Map::from_iter(vec![(
                "b".to_string(),
                Value::Object(serde_json::Map::from_iter(vec![(
                    "c".to_string(),
                    Value::Object(serde_json::Map::from_iter(vec![(
                        "d".to_string(),
                        Value::String("1".to_string())
                    )]))
                )]))
            )]))
        );
    }

    #[test]
    fn test_json_array_unnesting() {
        let unnest_parameters = super::UnnestParameters {
            behavior: UnnestBehavior::Depth(100),
            duplicate_behavior: DuplicateBehavior::Error,
        };
        let object = serde_json::from_str("[1, 2, 3]").expect("Valid json");
        let result =
            super::unnest_json_object(&unnest_parameters, object).expect("To unnest json array");
        assert_eq!(result.len(), 3);

        let obj = result.first().expect("To get first unnested object");
        assert_eq!(obj, &Value::Number(1.into()));

        let obj = result.get(1).expect("To get second unnested object");
        assert_eq!(obj, &Value::Number(2.into()));

        let obj = result.get(2).expect("To get third unnested object");
        assert_eq!(obj, &Value::Number(3.into()));
    }

    #[test]
    fn test_unnesting_duplicate_column_names_errors() {
        let unnest_parameters = super::UnnestParameters {
            behavior: UnnestBehavior::Depth(100),
            duplicate_behavior: DuplicateBehavior::Error,
        };
        let object = serde_json::from_str(r#"{"a": 1, "c": {"b": {"a": 2}}}"#).expect("Valid json");
        let result = super::unnest_json_object(&unnest_parameters, object);

        assert!(result.is_err());

        let err = result.expect_err("Failed to unnest JSON object");
        assert_eq!(
            err.to_string(),
            "Invalid GraphQL object access: Column 'a' already exists in the object."
        );
    }

    #[test]
    fn test_custom_unnesting_behavior_success() {
        // Takes any array values and creates a new object with keys as the array items and values as the original key.
        // Leaves any keys with values that aren't arrays as is
        fn custom_unnester(obj: &Value) -> super::super::Result<Vec<Value>> {
            if let Value::Object(map) = obj {
                let mut result = vec![];
                let mut resulting_map = serde_json::Map::new();
                for (key, value) in map {
                    if let Value::Array(arr) = value {
                        for item in arr {
                            resulting_map.insert(item.clone().to_string(), key.clone().into());
                        }
                    } else {
                        resulting_map.insert(key.clone(), value.clone());
                    }
                }
                result.push(Value::Object(resulting_map));
                Ok(result)
            } else {
                Err(super::Error::InvalidObjectAccess {
                    message: "Expected an object".to_string(),
                })
            }
        }

        let unnest_parameters = super::UnnestParameters {
            behavior: UnnestBehavior::Custom(Box::new(custom_unnester)),
            duplicate_behavior: DuplicateBehavior::Error,
        };

        let object: Value =
            serde_json::from_str(r#"{"a": [1, 2], "b": {"c": [3, 4]}}"#).expect("Valid json");

        let result = super::unnest_json_object(&unnest_parameters, object)
            .expect("To unnest JSON object with custom behavior");

        assert_eq!(result.len(), 1);
        let obj = result.first().expect("To get first unnested object");
        assert!(
            matches!(obj, Value::Object(ob) if ob.contains_key("1") && ob.contains_key("b") && ob.contains_key("2"))
        );
        assert_eq!(obj.get("1"), Some(&Value::String("a".to_string())));
        assert_eq!(obj.get("2"), Some(&Value::String("a".to_string())));
    }

    #[test]
    fn test_auth_custom_header_with_token() {
        let token = Arc::new(token_provider::StaticTokenProvider::new(
            secrecy::SecretString::from("my_secret"),
        )) as Arc<dyn token_provider::TokenProvider>;
        let header = reqwest::header::HeaderName::from_static("x-shopify-access-token");

        let client = super::GraphQLClient::new(
            reqwest::Client::new(),
            std::sync::Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default()),
            Url::parse("https://example.com/graphql").expect("valid url"),
            Some("/data"),
            Some(token),
            None,
            None,
            UnnestBehavior::Depth(0),
            None,
            None,
            None,
            None,
            Some(header),
        )
        .expect("Should create client");

        assert!(
            matches!(&client.auth, Some(super::Auth::CustomHeader(name, _)) if name.as_str() == "x-shopify-access-token"),
            "Expected CustomHeader auth, got {:?}",
            client.auth.as_ref().map(|a| match a {
                super::Auth::Basic(_, _) => "Basic",
                super::Auth::Bearer(_) => "Bearer",
                super::Auth::CustomHeader(_, _) => "CustomHeader",
            })
        );
    }

    #[test]
    fn test_auth_bearer_without_custom_header() {
        let token = Arc::new(token_provider::StaticTokenProvider::new(
            secrecy::SecretString::from("my_secret"),
        )) as Arc<dyn token_provider::TokenProvider>;

        let client = super::GraphQLClient::new(
            reqwest::Client::new(),
            std::sync::Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default()),
            Url::parse("https://example.com/graphql").expect("valid url"),
            None,
            Some(token),
            None,
            None,
            UnnestBehavior::Depth(0),
            None,
            None,
            None,
            None,
            None,
        )
        .expect("Should create client");

        assert!(
            matches!(&client.auth, Some(super::Auth::Bearer(_))),
            "Expected Bearer auth"
        );
    }

    #[test]
    fn test_auth_basic_when_no_token() {
        let client = super::GraphQLClient::new(
            reqwest::Client::new(),
            std::sync::Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default()),
            Url::parse("https://example.com/graphql").expect("valid url"),
            None,
            None,
            Some("user".to_string()),
            Some("pass".to_string()),
            UnnestBehavior::Depth(0),
            None,
            None,
            None,
            None,
            None,
        )
        .expect("Should create client");

        assert!(
            matches!(&client.auth, Some(super::Auth::Basic(u, Some(p))) if u == "user" && p == "pass"),
            "Expected Basic auth with user and pass"
        );
    }

    #[test]
    fn test_auth_basic_fallback_when_auth_header_set_without_token() {
        let header = reqwest::header::HeaderName::from_static("x-custom");

        let client = super::GraphQLClient::new(
            reqwest::Client::new(),
            std::sync::Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default()),
            Url::parse("https://example.com/graphql").expect("valid url"),
            None,
            None,
            Some("user".to_string()),
            None,
            UnnestBehavior::Depth(0),
            None,
            None,
            None,
            None,
            Some(header),
        )
        .expect("Should create client");

        assert!(
            matches!(&client.auth, Some(super::Auth::Basic(u, None)) if u == "user"),
            "Expected Basic auth fallback when auth_header is set but token is missing"
        );
    }

    #[test]
    fn test_auth_header_without_credentials_warns_and_returns_none() {
        let header = reqwest::header::HeaderName::from_static("x-custom");

        let client = super::GraphQLClient::new(
            reqwest::Client::new(),
            std::sync::Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default()),
            Url::parse("https://example.com/graphql").expect("valid url"),
            None,
            None,
            None,
            None,
            UnnestBehavior::Depth(0),
            None,
            None,
            None,
            None,
            Some(header),
        )
        .expect("Should create client");

        assert!(
            client.auth.is_none(),
            "Expected no auth when auth_header is set but no token or user"
        );
    }

    #[test]
    fn test_auth_none_when_nothing_set() {
        let client = super::GraphQLClient::new(
            reqwest::Client::new(),
            std::sync::Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default()),
            Url::parse("https://example.com/graphql").expect("valid url"),
            None,
            None,
            None,
            None,
            UnnestBehavior::Depth(0),
            None,
            None,
            None,
            None,
            None,
        )
        .expect("Should create client");

        assert!(client.auth.is_none(), "Expected no auth");
    }

    #[test]
    fn test_request_with_auth_custom_header() {
        let token = Arc::new(token_provider::StaticTokenProvider::new(
            secrecy::SecretString::from("secret_token_value"),
        )) as Arc<dyn token_provider::TokenProvider>;
        let header = reqwest::header::HeaderName::from_static("x-api-key");
        let auth = super::Auth::CustomHeader(header, token);

        let client = reqwest::Client::new();
        let request_builder = client.post("https://example.com/graphql");
        let request_builder = super::request_with_auth(request_builder, Some(&auth));
        let request = request_builder.build().expect("Should build request");

        assert_eq!(
            request
                .headers()
                .get("x-api-key")
                .expect("Should have x-api-key header")
                .to_str()
                .expect("valid str"),
            "secret_token_value"
        );
    }

    #[test]
    fn test_request_with_auth_bearer() {
        let token = Arc::new(token_provider::StaticTokenProvider::new(
            secrecy::SecretString::from("bearer_token"),
        )) as Arc<dyn token_provider::TokenProvider>;
        let auth = super::Auth::Bearer(token);

        let client = reqwest::Client::new();
        let request_builder = client.post("https://example.com/graphql");
        let request_builder = super::request_with_auth(request_builder, Some(&auth));
        let request = request_builder.build().expect("Should build request");

        assert_eq!(
            request
                .headers()
                .get("authorization")
                .expect("Should have authorization header")
                .to_str()
                .expect("valid str"),
            "Bearer bearer_token"
        );
    }

    #[test]
    fn test_request_with_auth_basic() {
        let auth = super::Auth::Basic("user".to_string(), Some("pass".to_string()));

        let client = reqwest::Client::new();
        let request_builder = client.post("https://example.com/graphql");
        let request_builder = super::request_with_auth(request_builder, Some(&auth));
        let request = request_builder.build().expect("Should build request");

        let auth_header = request
            .headers()
            .get("authorization")
            .expect("Should have authorization header")
            .to_str()
            .expect("valid str");
        assert!(
            auth_header.starts_with("Basic "),
            "Expected Basic auth header, got: {auth_header}"
        );
    }

    #[test]
    fn test_request_with_auth_none() {
        let client = reqwest::Client::new();
        let request_builder = client.post("https://example.com/graphql");
        let request_builder = super::request_with_auth(request_builder, None);
        let request = request_builder.build().expect("Should build request");

        assert!(
            request.headers().get("authorization").is_none(),
            "Expected no authorization header"
        );
    }

    // -----------------------------------------------------------------------
    // format_query_with_context regression tests
    // -----------------------------------------------------------------------

    #[test]
    fn format_query_with_context_zero_line_does_not_panic() {
        let query = "{ users { name } }";
        // line=0 or column=0 should not panic, just return the raw query
        let result = super::format_query_with_context(query, 0, 1);
        assert_eq!(result, query);
    }

    #[test]
    fn format_query_with_context_zero_column_does_not_panic() {
        let query = "{ users { name } }";
        let result = super::format_query_with_context(query, 1, 0);
        assert_eq!(result, query);
    }

    #[test]
    fn format_query_with_context_valid_position() {
        let query = "{\n  users {\n    name\n  }\n}";
        let result = super::format_query_with_context(query, 2, 3);
        assert!(result.contains("  users {"), "should show the error line");
        assert!(result.contains('^'), "should show the caret marker");
    }

    /// A page can carry fewer rows than the query's declared page size — a
    /// gateway-error retry shrinks it, and a connection-style API may short one
    /// of its own accord. The remaining-`LIMIT` counter has to follow the rows
    /// that actually arrived: debiting the declared size retires rows the scan
    /// never fetched, so it ends early and answers short while reporting success
    /// (regression tests for #14308).
    mod limit_accounting {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        use arrow::array::RecordBatch;
        use arrow::datatypes::{DataType, Field, Schema};
        use datafusion::catalog::TableProvider;
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;
        use serde_json::{Value, json};
        use url::Url;
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

        use crate::graphql::builder::GraphQLClientBuilder;
        use crate::graphql::client::{GraphQLQuery, UnnestBehavior};
        use crate::graphql::provider::GraphQLTableProviderBuilder;

        /// The page size the query declares, and the one the shrink ladder is
        /// seeded from: `100 -> 55` on the first gateway error.
        const DECLARED_PAGE_SIZE: usize = 100;
        /// Rows the endpoint can serve — far more than the requested limit, so
        /// a short answer is never end-of-data.
        const SOURCE_ROWS: usize = 500;
        /// The `LIMIT` from the failing CI query.
        const REQUESTED_LIMIT: usize = 125;

        /// Built from `DECLARED_PAGE_SIZE` so the size the query declares and the
        /// size the assertions talk about cannot drift apart.
        fn query() -> String {
            format!(
                "query {{ commits(first: {DECLARED_PAGE_SIZE}) {{
            pageInfo {{ hasNextPage endCursor }}
            nodes {{ id }}
        }} }}"
            )
        }

        /// A connection-style endpoint: it serves the `first:` each request
        /// asks for — capped by `page_cap`, the way an API free to short a page
        /// does — hands back a cursor while rows remain, and can fail its very
        /// first request with a 502 so the client shrinks its page size once,
        /// the sequence logged in the run this issue was filed from.
        struct Connection {
            gateway_error_pending: AtomicBool,
            source_rows: usize,
            page_cap: Option<usize>,
        }

        impl Connection {
            fn new(source_rows: usize) -> Self {
                Self {
                    gateway_error_pending: AtomicBool::new(false),
                    source_rows,
                    page_cap: None,
                }
            }

            fn with_one_gateway_error(self) -> Self {
                self.gateway_error_pending.store(true, Ordering::SeqCst);
                self
            }

            fn with_page_cap(mut self, cap: usize) -> Self {
                self.page_cap = Some(cap);
                self
            }

            /// The page this request asks for: the `first:` the client rendered, read
            /// back with the same parser the client builds the query from, and the
            /// offset its `after:` cursor names.
            fn page_request(query: &str) -> (usize, usize) {
                let first = GraphQLQuery::try_from(Arc::<str>::from(query))
                    .expect("the client always sends a parseable query")
                    .pagination_parameters
                    .expect("the client always names a page size")
                    .pagination_argument
                    .size();

                // Cursors are this endpoint's own, minted below as `c{offset}`; the
                // query parser drops `after:`, so read it off the rendered document.
                let offset = query
                    .split_once("after: \"c")
                    .and_then(|(_, rest)| rest.split_once('"'))
                    .and_then(|(digits, _)| digits.parse::<usize>().ok())
                    .unwrap_or(0);

                (first, offset)
            }
        }

        impl Respond for Connection {
            fn respond(&self, request: &Request) -> ResponseTemplate {
                if self.gateway_error_pending.swap(false, Ordering::SeqCst) {
                    return ResponseTemplate::new(502).set_body_string("<html>Bad gateway</html>");
                }

                let body: Value =
                    serde_json::from_slice(&request.body).expect("a JSON request body");
                let query = body
                    .get("query")
                    .and_then(Value::as_str)
                    .expect("the request carries its query");

                let (first, offset) = Self::page_request(query);
                let wanted = self.page_cap.map_or(first, |cap| std::cmp::min(first, cap));
                let served = std::cmp::min(wanted, self.source_rows.saturating_sub(offset));
                let next = offset + served;
                let nodes: Vec<Value> = (offset..next)
                    .map(|i| json!({"id": format!("r{i}")}))
                    .collect();

                ResponseTemplate::new(200).set_body_json(json!({"data": {"commits": {
                    "pageInfo": {
                        "hasNextPage": next < self.source_rows,
                        "endCursor": format!("c{next}"),
                    },
                    "nodes": nodes,
                }}}))
            }
        }

        /// Runs `QUERY` against `endpoint` through the table provider, the way a
        /// `SELECT … LIMIT n` reaches it, and returns the rows it answered with.
        async fn scan_rows(endpoint: Connection, limit: Option<usize>) -> (usize, usize) {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(endpoint)
                .mount(&server)
                .await;

            let client = GraphQLClientBuilder::new(
                Url::parse(&format!("{}/graphql", server.uri())).expect("valid URL"),
                UnnestBehavior::Depth(0),
            )
            .with_json_pointer(Some("/data/commits/nodes"))
            .with_schema(Some(Arc::new(Schema::new(vec![Field::new(
                "id",
                DataType::Utf8,
                true,
            )]))))
            .build(
                reqwest::Client::builder(),
                std::sync::Arc::new(
                    datafusion::execution::memory_pool::UnboundedMemoryPool::default(),
                ),
            )
            .expect("client to build");

            let provider = GraphQLTableProviderBuilder::new(client)
                .build_without_validation(&query())
                .expect("provider to build without validation");

            let ctx = SessionContext::new();
            let plan = provider
                .scan(&ctx.state(), None, &[], limit)
                .await
                .expect("scan to plan");
            let batches: Vec<RecordBatch> = collect(plan, ctx.task_ctx())
                .await
                .expect("the scan to succeed");

            let requests = server
                .received_requests()
                .await
                .expect("recorded requests")
                .len();

            (batches.iter().map(RecordBatch::num_rows).sum(), requests)
        }

        /// The reported failure: one 502 shrinks the page 100 -> 55, and the scan
        /// stops 45 rows short of the `LIMIT` with a successful result.
        #[tokio::test]
        async fn a_limit_spanning_a_shrunk_page_returns_every_requested_row() {
            let (rows, _) = scan_rows(
                Connection::new(SOURCE_ROWS).with_one_gateway_error(),
                Some(REQUESTED_LIMIT),
            )
            .await;

            assert_eq!(
                rows, REQUESTED_LIMIT,
                "a source holding {SOURCE_ROWS} rows must answer LIMIT {REQUESTED_LIMIT} in full; \
                 a page shrunk below the declared size of {DECLARED_PAGE_SIZE} must not retire \
                 rows the scan never fetched"
            );
        }

        /// The shrink makes it systematic, but the defect is the accounting, so a
        /// short page over-debits with no error anywhere in sight.
        #[tokio::test]
        async fn a_short_page_with_no_gateway_error_still_answers_the_limit() {
            let (rows, _) = scan_rows(
                Connection::new(SOURCE_ROWS).with_page_cap(40),
                Some(REQUESTED_LIMIT),
            )
            .await;

            assert_eq!(
                rows, REQUESTED_LIMIT,
                "an endpoint that serves 40 rows per page still owes every one of the \
                 {REQUESTED_LIMIT} requested rows"
            );
        }

        /// The counter must not run the other way either: a limit inside a
        /// single page still costs exactly one request.
        #[tokio::test]
        async fn a_limit_inside_one_page_stops_after_one_request() {
            let (rows, requests) = scan_rows(Connection::new(SOURCE_ROWS), Some(10)).await;

            assert_eq!(rows, 10, "LIMIT 10 is answered by the first page");
            assert_eq!(
                requests, 1,
                "a limit the first page already satisfies must not fetch another page"
            );
        }

        /// A source with fewer rows than the limit is end-of-data, not a short
        /// page: the scan ends when the cursor does, with what exists.
        #[tokio::test]
        async fn a_source_smaller_than_the_limit_ends_the_scan() {
            let (rows, _) = scan_rows(Connection::new(30), Some(REQUESTED_LIMIT)).await;

            assert_eq!(
                rows, 30,
                "a scan that runs out of rows answers with the rows there are"
            );
        }
    }

    /// Non-JSON and empty GraphQL HTTP bodies: classify before decode, retry
    /// gateway / empty-200 failures, and keep JSON error payloads on 4xx.
    mod non_json_responses {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};

        use arrow::datatypes::{DataType, Field, Schema};
        use serde_json::json;
        use url::Url;
        use wiremock::matchers::{header, method};
        use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

        use crate::graphql::Error;
        use crate::graphql::builder::GraphQLClientBuilder;
        use crate::graphql::client::{
            GraphQLClient, GraphQLQuery, GraphQLQueryResult, UnnestBehavior,
        };
        use crate::graphql::response::ResponseBodyFormat;

        const QUERY: &str = "query { users { id } }";
        const JSON_POINTER: &str = "/data/users";

        fn users_payload() -> serde_json::Value {
            json!({"data": {"users": [{"id": "1"}]}})
        }

        fn query() -> GraphQLQuery {
            GraphQLQuery::try_from(Arc::<str>::from(QUERY)).expect("query to parse")
        }

        fn client(server: &MockServer) -> GraphQLClient {
            GraphQLClientBuilder::new(
                Url::parse(&format!("{}/graphql", server.uri())).expect("valid URL"),
                UnnestBehavior::Depth(0),
            )
            .with_json_pointer(Some(JSON_POINTER))
            .with_schema(Some(Arc::new(Schema::new(vec![Field::new(
                "id",
                DataType::Utf8,
                true,
            )]))))
            .build(
                reqwest::Client::builder(),
                std::sync::Arc::new(
                    datafusion::execution::memory_pool::UnboundedMemoryPool::default(),
                ),
            )
            .expect("client to build")
        }

        async fn execute_once(graphql_client: &GraphQLClient) -> Result<GraphQLQueryResult, Error> {
            graphql_client
                .execute_inner(&query(), None, None, None, None, None, false, None)
                .await
        }

        async fn execute_with_retries(
            graphql_client: &GraphQLClient,
        ) -> Result<GraphQLQueryResult, Error> {
            GraphQLClient::execute_with_retry(
                graphql_client,
                &query(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
        }

        /// One 502 HTML page from a proxy: typed HTML error, retryable, no JSON-decode wording.
        #[tokio::test]
        async fn html_502_is_typed_retryable_unexpected_response() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(
                    ResponseTemplate::new(502)
                        .insert_header("content-type", "text/html")
                        .set_body_string(
                            "<html><head><title>502 Bad Gateway</title></head>\
                             <body><center><h1>502 Bad Gateway</h1></center>\
                             <hr><center>nginx</center></body></html>",
                        ),
                )
                .mount(&server)
                .await;

            let err = execute_once(&client(&server))
                .await
                .expect_err("HTML 502 must not be decoded as JSON");

            match &err {
                Error::UnexpectedResponse {
                    status,
                    format,
                    preview,
                    message,
                    ..
                } => {
                    assert_eq!(*status, reqwest::StatusCode::BAD_GATEWAY);
                    assert_eq!(*format, ResponseBodyFormat::Html);
                    assert!(
                        preview.contains("502 Bad Gateway"),
                        "sanitized preview: {preview}"
                    );
                    assert!(
                        !preview.contains('<'),
                        "HTML tags must be stripped: {preview}"
                    );
                    assert!(
                        message.contains("HTML") && message.contains("502"),
                        "typed error names status and format: {message}"
                    );
                }
                other => panic!("expected UnexpectedResponse, got: {other:?}"),
            }

            let displayed = err.to_string();
            assert!(
                !displayed.contains("Failed to decode response body as JSON"),
                "displayed: {displayed}"
            );
            assert!(crate::graphql::is_retriable_error(&err));
        }

        /// Empty 503 with Retry-After: 0 retries immediately, then the JSON page succeeds.
        #[tokio::test]
        async fn empty_503_with_retry_after_then_succeeds() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(FailThenSucceed {
                    remaining_failures: AtomicU32::new(1),
                    failure: ResponseTemplate::new(503)
                        .insert_header("Retry-After", "0")
                        .set_body_string(""),
                    success: ResponseTemplate::new(200)
                        .insert_header("content-type", "application/json")
                        .set_body_json(users_payload()),
                })
                .mount(&server)
                .await;

            execute_with_retries(&client(&server))
                .await
                .expect("empty 503 with Retry-After must retry and then succeed");

            let requests = server
                .received_requests()
                .await
                .expect("recorded requests")
                .len();
            assert_eq!(requests, 2, "one 503 then one successful JSON page");
        }

        /// JSON HTTP 429 keeps `Retry-After` and retries, then succeeds.
        #[tokio::test]
        async fn json_429_with_retry_after_then_succeeds() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(FailThenSucceed {
                    remaining_failures: AtomicU32::new(1),
                    failure: ResponseTemplate::new(429)
                        .insert_header("Retry-After", "0")
                        .insert_header("content-type", "application/json")
                        .set_body_json(json!({"message": "API rate limit exceeded"})),
                    success: ResponseTemplate::new(200)
                        .insert_header("content-type", "application/json")
                        .set_body_json(users_payload()),
                })
                .mount(&server)
                .await;

            execute_with_retries(&client(&server))
                .await
                .expect("JSON 429 with Retry-After must retry and then succeed");

            let requests = server
                .received_requests()
                .await
                .expect("recorded requests")
                .len();
            assert_eq!(requests, 2, "one JSON 429 then one successful JSON page");
        }

        /// GraphQL JSON errors on HTTP 400 are parsed and surfaced, not retried.
        #[tokio::test]
        async fn json_errors_on_400_are_surfaced() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(
                    ResponseTemplate::new(400)
                        .insert_header("content-type", "application/json")
                        .set_body_json(json!({
                            "errors": [{
                                "message": "Cannot query field \"foo\" on type \"Query\"",
                                "locations": [{"line": 1, "column": 9}]
                            }]
                        })),
                )
                .mount(&server)
                .await;

            let err = execute_once(&client(&server))
                .await
                .expect_err("GraphQL errors on 400 must surface");

            let displayed = err.to_string();
            assert!(
                displayed.contains("Cannot query field \"foo\""),
                "GraphQL error must be surfaced: {displayed}"
            );
            assert!(!displayed.contains("Failed to decode response body as JSON"));
            assert!(
                !crate::graphql::is_retriable_error(&err),
                "a 400 GraphQL error is not retried"
            );
        }

        /// HTML on HTTP 200 is a wrong URL / login page: clear error, not retryable.
        #[tokio::test]
        async fn html_on_200_is_not_an_upstream_error() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "text/html")
                        .set_body_string("<html><body>Sign in to continue</body></html>"),
                )
                .mount(&server)
                .await;

            let err = execute_once(&client(&server))
                .await
                .expect_err("HTML 200 must not be decoded as JSON");

            let displayed = err.to_string();
            assert!(
                displayed.contains("HTML instead of JSON"),
                "displayed: {displayed}"
            );
            assert!(displayed.contains("URL") || displayed.contains("redirect"));
            assert!(!displayed.contains("upstream server returned an error"));
            assert!(!displayed.contains("Failed to decode response body as JSON"));
            assert!(!crate::graphql::is_retriable_error(&err));
        }

        /// HTML HTTP 403 is a permission denial: not retried.
        #[tokio::test]
        async fn html_403_is_not_retried() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(
                    ResponseTemplate::new(403)
                        .insert_header("content-type", "text/html")
                        .set_body_string("<html><body>Request forbidden</body></html>"),
                )
                .mount(&server)
                .await;

            let err = execute_with_retries(&client(&server))
                .await
                .expect_err("HTML 403 must fail without retrying");

            let displayed = err.to_string();
            assert!(displayed.contains("HTML"), "displayed: {displayed}");
            assert!(displayed.contains("403"), "displayed: {displayed}");
            assert!(!displayed.contains("Failed to decode response body as JSON"));
            assert!(!crate::graphql::is_retriable_error(&err));

            let requests = server
                .received_requests()
                .await
                .expect("recorded requests")
                .len();
            assert_eq!(requests, 1, "a permission denial must not be retried");
        }

        /// A JSON GraphQL body with no Content-Type still decodes.
        #[tokio::test]
        async fn json_body_without_content_type_succeeds() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(
                    // `set_body_bytes` omits Content-Type; `set_body_string` would
                    // advertise `text/plain` and hide the missing-header path.
                    ResponseTemplate::new(200)
                        .set_body_bytes(br#"{"data":{"users":[{"id":"1"}]}}"#),
                )
                .mount(&server)
                .await;

            let result = execute_once(&client(&server))
                .await
                .expect("JSON without Content-Type must still parse");
            assert_eq!(
                result
                    .records
                    .iter()
                    .map(arrow::array::RecordBatch::num_rows)
                    .sum::<usize>(),
                1
            );
        }

        /// `application/graphql-response+json` is a JSON GraphQL payload.
        #[tokio::test]
        async fn graphql_response_json_on_200_succeeds() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "application/graphql-response+json")
                        .set_body_json(users_payload()),
                )
                .mount(&server)
                .await;

            let result = execute_once(&client(&server))
                .await
                .expect("graphql-response+json on 200 must parse");
            assert_eq!(
                result
                    .records
                    .iter()
                    .map(arrow::array::RecordBatch::num_rows)
                    .sum::<usize>(),
                1
            );
        }

        /// GitHub's GraphQL API intermittently returns an empty HTTP 200; retry then succeed.
        /// The retry must keep `Content-Type: application/json` (a default
        /// replacement client would omit it and get HTTP 415).
        #[tokio::test]
        async fn empty_200_retries_then_succeeds() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(header("content-type", "application/json"))
                .respond_with(FailThenSucceed {
                    remaining_failures: AtomicU32::new(1),
                    failure: ResponseTemplate::new(200)
                        .insert_header("Retry-After", "0")
                        .set_body_string(""),
                    success: ResponseTemplate::new(200)
                        .insert_header("content-type", "application/json")
                        .set_body_json(users_payload()),
                })
                .mount(&server)
                .await;

            execute_with_retries(&client(&server))
                .await
                .expect("empty HTTP 200 must retry and then succeed");

            let requests = server
                .received_requests()
                .await
                .expect("recorded requests")
                .len();
            assert_eq!(requests, 2, "one empty 200 then one successful JSON page");
        }

        /// After the page-retry budget is spent, the empty-200 message is the one the user sees.
        #[tokio::test]
        async fn empty_200_retries_exhausted() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("Retry-After", "0")
                        .set_body_string(""),
                )
                .mount(&server)
                .await;

            let err = execute_with_retries(&client(&server))
                .await
                .expect_err("empty 200 must fail after retries are exhausted");

            let displayed = err.to_string();
            assert_eq!(
                displayed,
                "upstream returned an empty response body (HTTP 200)"
            );
            assert!(!displayed.contains("upstream server returned an error"));
            assert!(!displayed.contains("Failed to decode response body as JSON"));

            let requests = server
                .received_requests()
                .await
                .expect("recorded requests")
                .len();
            // Initial attempt + PAGE_RETRY_MAX_ATTEMPTS retries.
            assert_eq!(
                requests,
                1 + crate::graphql::PAGE_RETRY_MAX_ATTEMPTS as usize
            );
        }

        struct FailThenSucceed {
            remaining_failures: AtomicU32,
            failure: ResponseTemplate,
            success: ResponseTemplate,
        }

        impl Respond for FailThenSucceed {
            fn respond(&self, _request: &Request) -> ResponseTemplate {
                if self
                    .remaining_failures
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                        left.checked_sub(1)
                    })
                    .is_ok()
                {
                    return self.failure.clone();
                }
                self.success.clone()
            }
        }
    }
}

#[cfg(test)]
mod graphql_errors_classification_tests {
    use super::{handle_graphql_query_error, is_query_error};
    use crate::graphql::{Error, is_retriable_error};
    use serde_json::json;

    fn classify(body: &serde_json::Value) -> Error {
        handle_graphql_query_error(body, "{ items { id } }").expect_err("errors[] must fail")
    }

    #[test]
    fn errors_without_location_are_retriable() {
        let err = classify(&json!({
            "data": null,
            "errors": [{"message": "upstream timeout, please retry"}]
        }));
        assert!(matches!(err, Error::ServerReportedError { .. }), "{err:?}");
        assert!(is_retriable_error(&err));
        assert!(err.to_string().contains("upstream timeout, please retry"));
    }

    #[test]
    fn transient_code_with_location_is_retriable() {
        let err = classify(&json!({
            "errors": [{
                "message": "backend unavailable",
                "locations": [{"line": 1, "column": 3}],
                "extensions": {"code": "SERVICE_UNAVAILABLE"}
            }]
        }));
        assert!(is_retriable_error(&err), "{err:?}");
    }

    #[test]
    fn errors_with_location_fail_clearly() {
        let err = classify(&json!({
            "errors": [{
                "message": "Cannot query field \"bogus\" on type \"Query\".",
                "locations": [{"line": 1, "column": 3}]
            }]
        }));
        assert!(matches!(err, Error::InvalidGraphQLQuery { .. }), "{err:?}");
        assert!(!is_retriable_error(&err));
        assert!(err.to_string().contains("Cannot query field"));
    }

    #[test]
    fn validation_codes_fail_clearly_even_without_location() {
        for code in [
            "GRAPHQL_VALIDATION_FAILED",
            "GRAPHQL_PARSE_FAILED",
            "BAD_USER_INPUT",
        ] {
            let err = classify(&json!({
                "errors": [{"message": "bad query", "extensions": {"code": code}}]
            }));
            assert!(
                matches!(err, Error::InvalidGraphQLQuery { .. }),
                "{code}: {err:?}"
            );
            assert!(!is_retriable_error(&err));
        }
    }

    #[test]
    fn refusal_codes_are_permanent_without_location() {
        for code in ["UNAUTHENTICATED", "FORBIDDEN"] {
            let err = classify(&json!({
                "errors": [{"message": "nope", "extensions": {"code": code}}]
            }));
            assert!(
                matches!(err, Error::InvalidCredentialsOrPermissions { .. }),
                "{code}: {err:?}"
            );
            assert!(!is_retriable_error(&err));
        }
    }

    #[test]
    fn later_validation_error_is_not_hidden_by_a_bare_first_entry() {
        let err = classify(&json!({
            "errors": [
                {"message": "upstream timeout"},
                {"message": "bad field", "extensions": {"code": "GRAPHQL_VALIDATION_FAILED"}}
            ]
        }));
        assert!(matches!(err, Error::InvalidGraphQLQuery { .. }), "{err:?}");
        assert!(err.to_string().contains("bad field"));
    }

    #[test]
    fn later_type_refusal_is_not_hidden_by_a_bare_first_entry() {
        let err = classify(&json!({
            "errors": [
                {"message": "upstream timeout"},
                {"message": "access denied", "type": "FORBIDDEN"}
            ]
        }));
        assert!(
            matches!(err, Error::InvalidCredentialsOrPermissions { .. }),
            "{err:?}"
        );
        assert!(!is_retriable_error(&err));
        assert!(err.to_string().contains("access denied"));
    }

    #[test]
    fn later_not_found_type_is_not_hidden_by_a_bare_first_entry() {
        let err = classify(&json!({
            "errors": [
                {"message": "upstream timeout"},
                {"message": "no such repository", "type": "NOT_FOUND"}
            ]
        }));
        assert!(matches!(err, Error::ResourceNotFound { .. }), "{err:?}");
        assert!(!is_retriable_error(&err));
        assert!(err.to_string().contains("no such repository"));
    }

    #[test]
    fn classification_table() {
        assert!(!is_query_error(false, None));
        assert!(is_query_error(true, None));
        assert!(!is_query_error(true, Some("INTERNAL_SERVER_ERROR")));
        assert!(is_query_error(false, Some("graphql_validation_failed")));
    }

    /// An ambiguous GitHub backend message is retriable even when it carries a
    /// source location, because the same wording is used for a timeout.
    #[test]
    fn github_internal_error_message_with_locations_stays_retriable() {
        let err = classify(&json!({
            "errors": [{
                "message": "Something went wrong while executing your query.",
                "locations": [{"line": 1, "column": 1}]
            }]
        }));
        assert!(
            matches!(
                err,
                Error::InvalidCredentialsOrPermissions {
                    kind: crate::graphql::RefusalKind::Inferred,
                    ..
                }
            ),
            "{err:?}"
        );
        assert!(is_retriable_error(&err), "{err:?}");
    }

    /// A later named refusal is not hidden by GitHub's ambiguous internal-error
    /// message, including when that message carries a source location.
    #[test]
    fn github_internal_error_message_with_locations_does_not_hide_a_later_type_refusal() {
        let err = classify(&json!({
            "errors": [
                {
                    "message": "Something went wrong while executing your query.",
                    "locations": [{"line": 1, "column": 1}]
                },
                {"message": "access denied", "type": "FORBIDDEN"}
            ]
        }));
        assert!(
            matches!(
                err,
                Error::InvalidCredentialsOrPermissions {
                    kind: crate::graphql::RefusalKind::Explicit,
                    ..
                }
            ),
            "{err:?}"
        );
        assert!(!is_retriable_error(&err), "{err:?}");
        assert!(err.to_string().contains("access denied"), "{err}");
    }

    /// A later named refusal is not hidden by GitHub's ambiguous internal-error
    /// message.
    #[test]
    fn github_internal_error_message_does_not_hide_a_later_type_refusal() {
        let err = classify(&json!({
            "errors": [
                {"message": "Something went wrong while executing your query."},
                {"message": "access denied", "type": "FORBIDDEN"}
            ]
        }));
        assert!(
            matches!(
                err,
                Error::InvalidCredentialsOrPermissions {
                    kind: crate::graphql::RefusalKind::Explicit,
                    ..
                }
            ),
            "{err:?}"
        );
        assert!(!is_retriable_error(&err), "{err:?}");
        assert!(err.to_string().contains("access denied"), "{err}");
    }

    /// A later validation code is not hidden by the same GitHub message.
    #[test]
    fn github_internal_error_message_does_not_hide_a_later_validation_code() {
        let err = classify(&json!({
            "errors": [
                {"message": "Something went wrong while executing your query."},
                {"message": "bad field", "extensions": {"code": "GRAPHQL_VALIDATION_FAILED"}}
            ]
        }));
        assert!(matches!(err, Error::InvalidGraphQLQuery { .. }), "{err:?}");
        assert!(!is_retriable_error(&err), "{err:?}");
        assert!(err.to_string().contains("bad field"), "{err}");
    }

    /// A refusal code on the same entry as the GitHub message is still an
    /// explicit refusal, not an inferred timeout.
    #[test]
    fn github_internal_error_message_with_a_refusal_code_on_the_same_entry_is_permanent() {
        let err = classify(&json!({
            "errors": [{
                "message": "Something went wrong while executing your query.",
                "extensions": {"code": "FORBIDDEN"}
            }]
        }));
        assert!(
            matches!(
                err,
                Error::InvalidCredentialsOrPermissions {
                    kind: crate::graphql::RefusalKind::Explicit,
                    ..
                }
            ),
            "{err:?}"
        );
        assert!(!is_retriable_error(&err), "{err:?}");
    }

    /// A refusal named by `type` is the label the operator sees, even when
    /// `extensions.code` names a transient failure on the same entry.
    #[test]
    fn refusal_message_uses_the_type_when_the_code_is_not_a_refusal() {
        let err = classify(&json!({
            "errors": [{
                "message": "access denied",
                "type": "FORBIDDEN",
                "extensions": {"code": "INTERNAL_SERVER_ERROR"}
            }]
        }));
        assert!(
            matches!(
                err,
                Error::InvalidCredentialsOrPermissions {
                    kind: crate::graphql::RefusalKind::Explicit,
                    ..
                }
            ),
            "{err:?}"
        );
        assert!(!is_retriable_error(&err), "{err:?}");
        let text = err.to_string();
        assert!(text.contains("FORBIDDEN"), "{text}");
        assert!(!text.contains("INTERNAL_SERVER_ERROR"), "{text}");
    }
}
