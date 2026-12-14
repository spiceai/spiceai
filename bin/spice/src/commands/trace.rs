/*
Copyright 2024-2026 The Spice.ai OSS Authors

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

//! `spice trace` command - Return traces for operations in Spice.

use crate::RuntimeContext;
use crate::error::{InvalidArgumentSnafu, InvalidResponseSnafu, Result};
use crate::output::TableOutput;
use chrono::{DateTime, Utc};
use clap::{Args, ValueEnum};
use serde::{Deserialize, Serialize};
use snafu::ensure;
use std::collections::{HashMap, HashSet};

/// Supported trace task types.
const SUPPORTED_TRACE_TASKS: &[&str] = &[
    "ai",
    "ai_chat",
    "acceleration_refresh",
    "ai_completion",
    "nsql",
    "sql_query",
    "tool_use::search",
    "tool_use::list_datasets",
    "tool_use::load_memory",
    "tool_use::sample_data",
    "tool_use::sql",
    "tool_use::store_memory",
    "tool_use::table_schema",
    "search",
    "scheduled_worker",
    "text_embed",
];

/// Output format for trace command.
#[derive(Debug, Clone, Copy, Default, ValueEnum)]
pub enum OutputFormat {
    /// Display results as a table (default)
    #[default]
    Table,
    /// Output results as pretty-printed JSON
    Json,
    /// Output the SQL query that would be executed
    Sql,
}

/// Arguments for the `trace` command.
#[derive(Args, Debug)]
#[command(
    about = "Return a user friendly trace into an operation that occurred in Spice",
    long_about = format!(
        "Return a user friendly trace into an operation that occurred in Spice\n\n\
        Available operations:\n  {}",
        SUPPORTED_TRACE_TASKS.join(", ")
    )
)]
pub struct TraceArgs {
    /// The task type to trace
    pub task: String,

    /// Return the trace with the given id
    #[arg(long)]
    pub id: Option<String>,

    /// Return the trace with the given trace id
    #[arg(long)]
    pub trace_id: Option<String>,

    /// Include input data in the trace
    #[arg(long)]
    pub include_input: bool,

    /// Include output data in the trace
    #[arg(long)]
    pub include_output: bool,

    /// Truncate input/output data (default 80 when set without value)
    #[arg(long, num_args = 0..=1, default_missing_value = "80")]
    pub truncate: Option<usize>,

    /// Output format
    #[arg(long, short = 'o', value_enum, default_value = "table")]
    pub output: OutputFormat,
}

/// Task history record from the runtime.
#[derive(Debug, Deserialize, Serialize)]
struct TaskHistory {
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    task: String,
    input: String,
    captured_output: Option<String>,
    start_time: DateTime<Utc>,
    end_time: DateTime<Utc>,
    execution_duration_ms: f64,
    error_message: Option<String>,
    labels: HashMap<String, String>,
}

/// Tree node for trace hierarchy.
struct TreeNode {
    task_history: TaskHistory,
    children: Vec<TreeNode>,
}

/// Row for display with tree prefix.
struct TaskHistoryRow {
    tree: String,
    task: TaskHistory,
}

/// Execute the `trace` command.
///
/// # Errors
///
/// Returns an error if the task type is invalid or the API request fails.
pub async fn execute(ctx: &RuntimeContext, args: &TraceArgs) -> Result<()> {
    // Validate task type
    ensure!(
        is_valid_trace_task(&args.task),
        InvalidArgumentSnafu {
            message: format!(
                "invalid trace type '{}'. Available: {}",
                args.task,
                SUPPORTED_TRACE_TASKS.join(", ")
            )
        }
    );

    // Build the SQL query filter
    let filter = get_trace_filter(&args.task, args.id.as_deref(), args.trace_id.as_deref());
    let sql_query =
        format!("SELECT * FROM runtime.task_history WHERE {filter} ORDER BY start_time asc");

    // If SQL output requested, just print the query
    if matches!(args.output, OutputFormat::Sql) {
        println!("{sql_query}");
        return Ok(());
    }

    // Execute SQL query
    let traces = sql_request_to_traces(ctx, &sql_query).await?;

    if traces.is_empty() {
        eprintln!("Error: No events found");
        return Ok(());
    }

    // JSON output: emit raw trace records
    if matches!(args.output, OutputFormat::Json) {
        return crate::output::write_json(&traces);
    }

    // Build tree and display
    let rows = tree_rows_from_traces(traces);
    display_trace_table(
        &rows,
        args.include_input,
        args.include_output,
        args.truncate,
    );

    Ok(())
}

fn is_valid_trace_task(task: &str) -> bool {
    // Built-in task types are matched exactly. Custom and MCP-proxied tools are recorded
    // dynamically in task_history as `tool_use::<tool>` or, for a catalog-qualified tool,
    // `tool_use::<server>__<tool>` (via the `task_override` label emitted in runtime-tools),
    // so the static allowlist can never enumerate them. Accept any `tool_use::`-prefixed
    // task with a non-empty suffix — which also keeps rows written under the pre-#11629
    // `<server>/<tool>` spelling traceable. The SQL filter already quotes the value via
    // `quote_sql_string`, so this does not introduce injection.
    // See https://github.com/spiceai/spiceai/issues/10995.
    SUPPORTED_TRACE_TASKS.contains(&task)
        || task
            .strip_prefix("tool_use::")
            .is_some_and(|suffix| !suffix.is_empty())
}

/// Quote a SQL string value (escape single quotes).
fn quote_sql_string(s: &str) -> String {
    let escaped = s.replace('\'', "''");
    format!("'{escaped}'")
}

/// Build the SQL filter based on provided arguments.
fn get_trace_filter(task: &str, id: Option<&str>, trace_id: Option<&str>) -> String {
    if let Some(id) = id {
        format!(
            "trace_id=(SELECT trace_id from runtime.task_history where labels.id={})",
            quote_sql_string(id)
        )
    } else if let Some(trace_id) = trace_id {
        format!("trace_id={}", quote_sql_string(trace_id))
    } else {
        // Use last trace by default
        format!(
            "trace_id=(SELECT trace_id from runtime.task_history where task={} order by start_time desc limit 1)",
            quote_sql_string(task)
        )
    }
}

/// Execute SQL query and parse results into `TaskHistory` records.
///
/// # Errors
///
/// Returns an error if the HTTP request fails or the response cannot be parsed.
async fn sql_request_to_traces(ctx: &RuntimeContext, sql: &str) -> Result<Vec<TaskHistory>> {
    let url = format!("{}/v1/sql", ctx.http_endpoint());

    let mut request = ctx
        .http_client()
        .post(&url)
        .header("Content-Type", "text/plain")
        .header("Accept", "application/json")
        .body(sql.to_string());

    for (key, value) in ctx.get_headers() {
        request = request.header(&key, &value);
    }

    let response = request
        .send()
        .await
        .map_err(|e| crate::error::Error::ConnectionFailed {
            endpoint: url.clone(),
            source: e,
        })?;

    // Check for authentication errors (401/403) before other status handling
    if response.status() == reqwest::StatusCode::UNAUTHORIZED
        || response.status() == reqwest::StatusCode::FORBIDDEN
    {
        return Err(crate::error::UnauthorizedSnafu.build());
    }

    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();

        // Special case for task_history disabled
        if text.contains("table 'spice.runtime.task_history' not found") {
            eprintln!(
                "Trace functionality requires task history, which is disabled. Set `runtime.task_history: true` in the Spicepod YAML file and retry. Details: https://spiceai.org/docs/reference/spicepod/runtime#runtimetask_history"
            );
            return Ok(vec![]);
        }

        return Err(InvalidResponseSnafu {
            message: format!("SQL request failed with status {status}: {text}"),
        }
        .build());
    }

    let text = response.text().await.map_err(|e| {
        InvalidResponseSnafu {
            message: format!("Failed to read response: {e}"),
        }
        .build()
    })?;

    if text.is_empty() {
        return Ok(vec![]);
    }

    serde_json::from_str(&text).map_err(|e| {
        InvalidResponseSnafu {
            message: format!("Failed to parse response: {e}"),
        }
        .build()
    })
}

/// Recursively build a tree node from the node map.
fn build_tree_node(
    span_id: &str,
    node_map: &mut HashMap<String, TreeNode>,
    children_by_parent: &HashMap<String, Vec<String>>,
) -> Option<TreeNode> {
    let mut node = node_map.remove(span_id)?;

    if let Some(child_ids) = children_by_parent.get(span_id) {
        let mut children: Vec<TreeNode> = child_ids
            .iter()
            .filter_map(|child_id| build_tree_node(child_id, node_map, children_by_parent))
            .collect();

        sort_by_start_time(&mut children);
        node.children = children;
    }

    Some(node)
}

fn sort_by_start_time(nodes: &mut [TreeNode]) {
    nodes.sort_by(|a, b| {
        (a.task_history.start_time, &a.task_history.span_id)
            .cmp(&(b.task_history.start_time, &b.task_history.span_id))
    });
}

/// Build the trees of a trace from its `TaskHistory` entries, ordered by start
/// time. A tree's root is an entry whose parent is not in the trace: it has no
/// parent, or its parent is the caller's span from the request's `traceparent`.
fn build_trace_trees(tasks: Vec<TaskHistory>) -> Vec<TreeNode> {
    let span_ids: HashSet<String> = tasks.iter().map(|task| task.span_id.clone()).collect();
    let mut root_span_ids = Vec::new();
    let mut children_by_parent: HashMap<String, Vec<String>> = HashMap::new();
    for task in &tasks {
        match &task.parent_span_id {
            Some(parent_id) if span_ids.contains(parent_id) => children_by_parent
                .entry(parent_id.clone())
                .or_default()
                .push(task.span_id.clone()),
            _ => root_span_ids.push(task.span_id.clone()),
        }
    }

    let mut node_map: HashMap<String, TreeNode> = tasks
        .into_iter()
        .map(|task| {
            (
                task.span_id.clone(),
                TreeNode {
                    task_history: task,
                    children: Vec::new(),
                },
            )
        })
        .collect();

    let mut trees: Vec<TreeNode> = root_span_ids
        .iter()
        .filter_map(|root_id| build_tree_node(root_id, &mut node_map, &children_by_parent))
        .collect();
    sort_by_start_time(&mut trees);
    trees
}

/// Convert the trace's trees to display rows with tree formatting.
fn tree_rows_from_traces(traces: Vec<TaskHistory>) -> Vec<TaskHistoryRow> {
    let mut rows = Vec::new();
    for tree in build_trace_trees(traces) {
        recurse_through_tree(&mut rows, &tree, "", true);
    }
    rows
}

/// Recursively traverse tree and build formatted rows.
fn recurse_through_tree(
    rows: &mut Vec<TaskHistoryRow>,
    node: &TreeNode,
    indent: &str,
    is_last: bool,
) {
    let connector = if indent.is_empty() {
        ""
    } else if is_last {
        "└── "
    } else {
        "├── "
    };

    rows.push(TaskHistoryRow {
        tree: format!("{indent}{connector}{}", node.task_history.task),
        task: TaskHistory {
            trace_id: node.task_history.trace_id.clone(),
            span_id: node.task_history.span_id.clone(),
            parent_span_id: node.task_history.parent_span_id.clone(),
            task: node.task_history.task.clone(),
            input: node.task_history.input.clone(),
            captured_output: node.task_history.captured_output.clone(),
            start_time: node.task_history.start_time,
            end_time: node.task_history.end_time,
            execution_duration_ms: node.task_history.execution_duration_ms,
            error_message: node.task_history.error_message.clone(),
            labels: node.task_history.labels.clone(),
        },
    });

    let new_indent = if is_last {
        format!("{indent}  ")
    } else {
        format!("{indent}│ ")
    };

    for (i, child) in node.children.iter().enumerate() {
        let child_is_last = i == node.children.len() - 1;
        recurse_through_tree(rows, child, &new_indent, child_is_last);
    }
}

/// Display trace results as a table.
fn display_trace_table(
    rows: &[TaskHistoryRow],
    include_input: bool,
    include_output: bool,
    truncate: Option<usize>,
) {
    let mut headers = vec!["Tree", "Status", "Duration", "Span ID"];

    if include_input {
        headers.push("Input");
    }
    if include_output {
        headers.push("Output");
    }

    let mut table = TableOutput::new(headers);

    for row in rows {
        let status = if row.task.error_message.is_none()
            || row
                .task
                .error_message
                .as_ref()
                .is_some_and(String::is_empty)
        {
            "OK".to_string()
        } else {
            "ERR".to_string()
        };

        let duration = format!("{:>8.2}ms", row.task.execution_duration_ms);

        let mut values = vec![row.tree.clone(), status, duration, row.task.span_id.clone()];

        if include_input {
            let input = truncate_string(&row.task.input, truncate);
            values.push(input);
        }

        if include_output {
            let output = row
                .task
                .captured_output
                .as_ref()
                .map_or_else(|| "<empty>".to_string(), |o| truncate_string(o, truncate));
            values.push(output);
        }

        table.add_row(values);
    }

    println!("{table}");
}

/// Truncate a string with an indicator of how many characters were omitted.
fn truncate_string(s: &str, max_len: Option<usize>) -> String {
    if s.is_empty() {
        return "<empty>".to_string();
    }

    match max_len.and_then(|max| s.char_indices().nth(max)) {
        Some((end, _)) => {
            let omitted = s[end..].chars().count();
            format!("{}... ({omitted} characters omitted)", &s[..end])
        }
        None => s.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn built_in_trace_tasks_are_valid() {
        for task in SUPPORTED_TRACE_TASKS {
            assert!(is_valid_trace_task(task), "expected '{task}' to be valid");
        }
    }

    #[test]
    fn dynamic_mcp_tool_use_tasks_are_valid() {
        // Regression for https://github.com/spiceai/spiceai/issues/10995: MCP and other
        // custom tools are recorded with dynamic `tool_use::<server>__<tool>` task names.
        assert!(is_valid_trace_task("tool_use::github__search_code"));
        assert!(is_valid_trace_task("tool_use::my_catalog__my_tool"));
        // A custom tool without a server segment is also valid.
        assert!(is_valid_trace_task("tool_use::custom_tool"));
        // Rows written before #13338 carry the `<server>/<tool>` spelling and must stay
        // traceable — the fix changed what the runtime writes, not what history holds.
        assert!(is_valid_trace_task("tool_use::github/search_code"));
    }

    #[test]
    fn invalid_trace_tasks_are_rejected() {
        assert!(!is_valid_trace_task("bogus"));
        assert!(!is_valid_trace_task(""));
        // The bare prefix with no tool suffix is not a real task name.
        assert!(!is_valid_trace_task("tool_use::"));
    }

    #[test]
    fn truncation_counts_characters_not_bytes() {
        assert_eq!(
            truncate_string("héllo wörld", Some(2)),
            "hé... (9 characters omitted)"
        );
        assert_eq!(truncate_string("héllo", Some(5)), "héllo");
        assert_eq!(
            truncate_string("hello", Some(2)),
            "he... (3 characters omitted)"
        );
    }

    #[derive(clap::Parser)]
    struct TraceCommand {
        #[command(flatten)]
        args: TraceArgs,
    }

    #[test]
    fn truncate_without_a_value_keeps_80_characters() {
        use clap::Parser;
        let truncate = |argv: &[&str]| {
            TraceCommand::try_parse_from(argv)
                .map(|command| command.args.truncate)
                .map_err(|error| error.to_string())
        };
        assert_eq!(
            truncate(&["trace", "sql_query", "--truncate"]),
            Ok(Some(80))
        );
        assert_eq!(
            truncate(&["trace", "sql_query", "--truncate", "10"]),
            Ok(Some(10))
        );
        assert_eq!(truncate(&["trace", "sql_query"]), Ok(None));
    }

    fn task(span_id: &str, parent_span_id: Option<&str>, task: &str, start_ms: i64) -> TaskHistory {
        let start_time = DateTime::from_timestamp_millis(start_ms).expect("valid timestamp");
        TaskHistory {
            trace_id: "4bf92f3577b34da6a3ce929d0e0e4736".to_string(),
            span_id: span_id.to_string(),
            parent_span_id: parent_span_id.map(str::to_string),
            task: task.to_string(),
            input: String::new(),
            captured_output: None,
            start_time,
            end_time: start_time,
            execution_duration_ms: 0.0,
            error_message: None,
            labels: HashMap::new(),
        }
    }

    fn tree(tasks: Vec<TaskHistory>) -> Vec<String> {
        tree_rows_from_traces(tasks)
            .into_iter()
            .map(|row| row.tree)
            .collect()
    }

    #[test]
    fn each_task_shows_under_its_parent() {
        let rows = tree(vec![
            task("chat", None, "ai_chat", 0),
            task("completion", Some("chat"), "ai_completion", 3),
            task("tool", Some("chat"), "tool_use::sql", 1),
            task("query", Some("tool"), "sql_query", 2),
        ]);
        assert_eq!(
            rows,
            [
                "ai_chat",
                "  ├── tool_use::sql",
                "  │ └── sql_query",
                "  └── ai_completion"
            ]
        );
    }

    /// A request that sent a `traceparent` records the caller's span, which task
    /// history does not hold, as the parent of its root.
    #[test]
    fn a_root_whose_parent_is_the_callers_span_shows() {
        let rows = tree(vec![
            task("chat", Some("caller"), "ai_chat", 0),
            task("completion", Some("chat"), "ai_completion", 1),
        ]);
        assert_eq!(rows, ["ai_chat", "  └── ai_completion"]);
    }

    #[test]
    fn requests_that_sent_one_trace_id_show_in_start_order() {
        let rows = tree(vec![
            task("second", Some("caller"), "sql_query", 5),
            task("first", Some("caller"), "ai_chat", 1),
            task("completion", Some("first"), "ai_completion", 2),
        ]);
        assert_eq!(rows, ["ai_chat", "  └── ai_completion", "sql_query"]);
    }

    #[test]
    fn dynamic_tool_task_produces_quoted_sql_filter() {
        // The dynamic name must flow through unchanged and be single-quoted so it is a
        // literal (not injected) in the generated SQL.
        let filter = get_trace_filter("tool_use::github__search_code", None, None);
        assert!(
            filter.contains("task='tool_use::github__search_code'"),
            "got: {filter}"
        );
    }
}
