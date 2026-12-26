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

use arrow::util::pretty::pretty_format_batches;
use futures::StreamExt;
use std::collections::HashMap;
use std::fmt;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, LazyLock};
use std::time::SystemTime;

use opentelemetry::{KeyValue, Value, trace::SpanId};
use opentelemetry_sdk::{
    Resource,
    error::{OTelSdkError, OTelSdkResult},
    trace::{SpanData, SpanExporter},
};
use spicepod::component::runtime::{
    TaskHistoryCapturedContext, TaskHistoryCapturedOutput, TaskHistoryCapturedPlan,
    ZeroDataRetention,
};

use runtime_query_engine::query_engine::{QueryEngine, QueryRequest};

use super::{TaskSpan, correlation::TRACE_JOIN_ANCHOR};

/// Label key used to identify plan capture spans in OpenTelemetry traces.
/// This is used to override the default behavior of `captured_output` processing to ensure that
/// plan capture spans always retain their output.
const PLAN_CAPTURE_LABEL: &str = "plan_capture";
const REDACTED_TASK_HISTORY_VALUE: &str = "[redacted]";
static REDACTED_TASK_HISTORY_VALUE_ARC: LazyLock<Arc<str>> =
    LazyLock::new(|| REDACTED_TASK_HISTORY_VALUE.into());
const TRUNCATED_TASK_HISTORY_CONTEXT_CHARS: usize = 4096;
pub(super) const TRUNCATED_TASK_HISTORY_CONTEXT_SUFFIX: &str = "...[truncated]";

macro_rules! extract_attr {
    ($span:expr, $key:expr) => {
        $span.events.iter().find_map(|event| {
            let event_attr_idx = event
                .attributes
                .iter()
                .position(|kv| kv.key.as_str() == $key)?;
            Some(event.attributes[event_attr_idx].value.as_str().into())
        })
    };
}

/// Hook for rewriting an `OTel` [`SpanData`] before the `task_history`
/// exporter converts it to a row. Implementors can adjust timestamps,
/// inject attributes, redact fields, etc. Transforms run in registration
/// order, so later transforms observe the effects of earlier ones.
///
/// Implementations should be cheap (each runs per span per export batch)
/// and should be no-ops for spans they don't recognize.
pub trait SpanTransform: Send + Sync {
    fn transform(&self, span: &mut SpanData);
}

/// Hook expressing a retention dependency between spans in a batch.
///
/// When a rule returns `Some(parent_id)` for a span, the span is kept
/// iff the span with `parent_id` was kept by the exporter's base rules
/// (the `PLAN_CAPTURE_LABEL` short-circuit and the `min_sql_duration_ms`
/// filter). Returning `None` leaves the span subject to base rules on
/// its own merits.
///
/// Rules are evaluated in registration order; the first rule returning
/// `Some` wins. This expresses cases like "a child summary span should
/// be written if and only if its parent query span is also written" —
/// without baking that policy into the exporter itself.
pub trait SpanRetention: Send + Sync {
    fn parent_dependency(&self, span: &TaskSpan) -> Option<Arc<str>>;
}

#[derive(Clone)]
pub struct TaskHistoryExporter {
    df: Arc<dyn QueryEngine>,
    captured_output: TaskHistoryCapturedOutput,
    captured_context: TaskHistoryCapturedContext,
    min_sql_duration_ms: Option<f64>,
    captured_plan: TaskHistoryCapturedPlan,
    min_plan_duration_ms: Option<f64>,
    /// The node ID (advertise address) for this node.
    /// Only populated in cluster mode.
    node_id: Option<Arc<str>>,
    /// Span transforms applied to each `SpanData` before it is converted
    /// to a row. See [`SpanTransform`]. Transforms run in registration
    /// order.
    transforms: Vec<Arc<dyn SpanTransform>>,
    /// Retention dependency rules consulted during the batch retention
    /// decision. See [`SpanRetention`].
    retentions: Vec<Arc<dyn SpanRetention>>,
    /// Under `runtime.zero_data_retention: enabled`, a row keeps metadata only: see [`redact_for_zero_retention`].
    zero_data_retention: bool,
}

impl Debug for TaskHistoryExporter {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskHistoryExporter").finish()
    }
}

impl TaskHistoryExporter {
    pub fn new(
        df: Arc<dyn QueryEngine>,
        captured_output: TaskHistoryCapturedOutput,
        captured_context: TaskHistoryCapturedContext,
        min_sql_duration_ms: Option<f64>,
        captured_plan: TaskHistoryCapturedPlan,
        min_plan_duration_ms: Option<f64>,
        node_id: Option<Arc<str>>,
    ) -> Self {
        Self {
            df,
            captured_output,
            captured_context,
            min_sql_duration_ms,
            captured_plan,
            min_plan_duration_ms,
            node_id,
            transforms: Vec::new(),
            retentions: Vec::new(),
            zero_data_retention: false,
        }
    }

    #[must_use]
    pub fn with_zero_data_retention(mut self, zero_data_retention: ZeroDataRetention) -> Self {
        self.zero_data_retention = zero_data_retention.is_enabled();
        self
    }

    /// `value` as this exporter stores it for `task`: `[redacted]` for every task under zero
    /// retention, otherwise as `captured_context` says.
    fn shape_content(&self, task: &str, value: Arc<str>) -> Arc<str> {
        if self.zero_data_retention {
            return redact_for_zero_retention(value);
        }
        Self::process_context_payload(&self.captured_context, task, value)
    }

    /// Append a [`SpanTransform`] that will run on every `SpanData`
    /// processed by this exporter, before conversion to a row.
    ///
    /// Transforms run in the order they were registered. Returns `self`
    /// so the call is chainable on a freshly-built exporter.
    #[must_use]
    pub fn with_transform(mut self, transform: Arc<dyn SpanTransform>) -> Self {
        self.transforms.push(transform);
        self
    }

    /// Append a [`SpanRetention`] rule consulted when deciding which
    /// spans in a batch to write. Rules can declare that a span depends
    /// on another span being retained (e.g., a child summary on its
    /// parent query); they run in registration order, first match wins.
    #[must_use]
    pub fn with_retention(mut self, retention: Arc<dyn SpanRetention>) -> Self {
        self.retentions.push(retention);
        self
    }

    /// Exporter's intrinsic retention rule. A span is kept by base
    /// rules if it carries the plan-capture label (already filtered by
    /// `min_plan_duration_ms` at emission time) or if it passes the
    /// `min_sql_duration_ms` cutoff.
    fn passes_base_retention(span: &TaskSpan, min_sql_duration_ms: Option<f64>) -> bool {
        if span.labels.contains_key(PLAN_CAPTURE_LABEL) {
            return true;
        }
        min_sql_duration_ms.is_none_or(|min| span.execution_duration_ms >= min)
    }

    /// The output stored for `task`: a captured plan whole, otherwise as `captured_output` says.
    /// Under `truncated`, the output of a task outside `captured_context` is cut to
    /// [`TRUNCATED_TASK_HISTORY_CONTEXT_CHARS`]; `captured_context` shapes the output of the other
    /// tasks.
    fn process_output(
        captured_output: &TaskHistoryCapturedOutput,
        task: &str,
        output: Arc<str>,
        force_capture: bool,
    ) -> Arc<str> {
        if force_capture {
            return output;
        }

        match captured_output {
            TaskHistoryCapturedOutput::None => "".into(),
            TaskHistoryCapturedOutput::Truncated if Self::is_context_task(task) => output,
            TaskHistoryCapturedOutput::Truncated => Self::truncate_context_payload(output),
        }
    }

    /// The message of the span's first `ERROR` event, cut to
    /// [`TRUNCATED_TASK_HISTORY_CONTEXT_CHARS`]: an error can quote a value the task computed, so
    /// a short query could otherwise store an error of any size.
    fn error_message(events: &[opentelemetry::trace::Event]) -> Option<Arc<str>> {
        events
            .iter()
            .find(|event| is_error_event(event))
            .map(|event| Self::truncate_context_payload(event.name.clone().into()))
    }

    /// Whether `task`'s `input` and `captured_output` can carry user or model
    /// content (a prompt, a search query, tool arguments, retrieved rows), and
    /// so are shaped by `captured_context`.
    ///
    /// This lists the tasks that cannot, and treats every other task as one
    /// that can. A task added later that records a prompt is then redacted
    /// under `captured_context: redacted` without anyone having to remember to
    /// list it here; forgetting to list a task that carries no content costs
    /// only a `[redacted]` or truncated identifier.
    fn is_context_task(task: &str) -> bool {
        !matches!(
            task,
            // SQL text, and the plans and statements derived from it, are
            // outside `captured_context`.
            "sql_query"
                | "plan"
                | "ballista_stage"
                | "databricks_execute_statement"
                | "databricks_poll_statement"
                | "databricks_get_schema"
                // Work the runtime starts on a component the Spicepod names,
                // recorded under that name, a fixed string, or a count.
                | "health"
                | "acceleration_refresh"
                | "accelerated_schema_evolution"
                | "test_connectivity"
                | "ai_decide"
                | "cluster::expand_secret"
                | "uc_get_catalog"
                | "uc_get_effective_permissions"
                | "uc_get_table"
                | "uc_list_schemas"
                | "uc_list_tables"
                | "uc_temporary_table_credentials"
        )
    }

    fn process_context_payload(
        captured_context: &TaskHistoryCapturedContext,
        task: &str,
        value: Arc<str>,
    ) -> Arc<str> {
        if value.is_empty() || !Self::is_context_task(task) {
            return value;
        }

        match captured_context {
            TaskHistoryCapturedContext::Redacted => Arc::clone(&REDACTED_TASK_HISTORY_VALUE_ARC),
            TaskHistoryCapturedContext::Truncated => Self::truncate_context_payload(value),
            TaskHistoryCapturedContext::Full => value,
        }
    }

    fn truncate_context_payload(value: Arc<str>) -> Arc<str> {
        let Some((truncate_at, _)) = value
            .char_indices()
            .nth(TRUNCATED_TASK_HISTORY_CONTEXT_CHARS)
        else {
            return value;
        };

        let truncated_value = &value[..truncate_at];
        format!("{truncated_value}{TRUNCATED_TASK_HISTORY_CONTEXT_SUFFIX}").into()
    }

    fn is_valid_span_id(span_id: &Arc<str>) -> bool {
        span_id.len() == 16 && span_id.chars().all(|c| c.is_ascii_hexdigit())
    }

    /// Captures query plans for spans that meet the threshold.
    ///
    /// Only used for `TaskHistoryCapturedPlan::Explain` (plan-only, no body
    /// execution). `ExplainAnalyze` is captured at query completion from the
    /// executed plan — see `datafusion::query::plan_capture`.
    ///
    /// Writes the `plan` row via [`TaskSpan::write`] rather than tracing
    /// instrumentation. The async `BatchSpanProcessor` + `TokioCurrentThread`
    /// test harness runs export on a dedicated worker thread that does not
    /// see the test's thread-local subscriber, so a tracing-emitted `plan`
    /// span would never reach this exporter.
    ///
    /// Called from a `tokio::spawn` after the parent batch is written so
    /// `EXPLAIN` does not block span export throughput.
    async fn capture_plans_async(
        df: Arc<dyn QueryEngine>,
        spans: Vec<TaskSpan>,
        captured_plan: TaskHistoryCapturedPlan,
        _min_plan_duration_ms: Option<f64>,
    ) {
        for span in spans {
            let explain_query = match captured_plan {
                TaskHistoryCapturedPlan::None | TaskHistoryCapturedPlan::ExplainAnalyze => {
                    // ExplainAnalyze is handled at execution time in plan_capture.
                    continue;
                }
                TaskHistoryCapturedPlan::Explain => {
                    format!("EXPLAIN {}", span.input.as_ref())
                }
            };

            let start_time = SystemTime::now();
            match df.execute_query(QueryRequest::new(&explain_query)).await {
                Ok(mut result) => {
                    let mut batches = Vec::new();
                    let mut read_failed = false;
                    while let Some(batch) = result.next().await {
                        match batch {
                            Ok(b) => batches.push(b),
                            Err(e) => {
                                tracing::debug!(
                                    "Failed to read EXPLAIN result batch for span_id {}: {}",
                                    span.span_id,
                                    e
                                );
                                read_failed = true;
                                break;
                            }
                        }
                    }
                    if read_failed {
                        continue;
                    }

                    let output = match pretty_format_batches(&batches) {
                        Ok(formatted) => formatted.to_string(),
                        Err(e) => {
                            tracing::debug!(
                                "Failed to format EXPLAIN output for span_id {}: {}",
                                span.span_id,
                                e
                            );
                            continue;
                        }
                    };

                    let end_time = SystemTime::now();
                    let execution_duration_ms = end_time
                        .duration_since(start_time)
                        .map_or(0.0, |d| d.as_secs_f64() * 1000.0);

                    // Inherit parent correlation (labels, distributed parent,
                    // client trace override) so Explain re-plan rows stay on
                    // the same trace / job filters as the sql_query.
                    let mut labels = span.labels.clone();
                    labels.insert(Arc::from(PLAN_CAPTURE_LABEL), Arc::from("true"));
                    labels.insert(Arc::from("runtime_query"), Arc::from("true"));

                    let plan_task = TaskSpan {
                        trace_id: Arc::clone(&span.trace_id),
                        trace_id_override: span.trace_id_override.clone(),
                        span_id: Arc::from(format!("{:016x}", rand::random::<u64>())),
                        parent_span_id: Some(Arc::clone(&span.span_id)),
                        distributed_parent_id: span.distributed_parent_id.clone(),
                        task: Arc::from("plan"),
                        input: Arc::from(explain_query),
                        captured_output: Some(Arc::from(output)),
                        start_time,
                        end_time,
                        execution_duration_ms,
                        error_message: None,
                        labels,
                        node_id: span.node_id.clone(),
                    };

                    if let Err(e) = TaskSpan::write(Arc::clone(&df), vec![plan_task]).await {
                        tracing::debug!(
                            "Failed to write plan span for parent span_id {}: {e}",
                            span.span_id
                        );
                    }
                }
                Err(e) => {
                    tracing::debug!(
                        "Failed to run EXPLAIN query for span_id {}: {}",
                        span.span_id,
                        e
                    );
                }
            }
        }
    }

    fn span_to_task_span(&self, mut span: SpanData) -> TaskSpan {
        for transform in &self.transforms {
            transform.transform(&mut span);
        }
        let trace_id: Arc<str> = span.span_context.trace_id().to_string().into();
        let span_id: Arc<str> = span.span_context.span_id().to_string().into();
        // A task that joined a trace the client holds, without a span of that
        // trace to be the child of, is anchored on `TRACE_JOIN_ANCHOR`, which
        // names no task.
        // Reporting it as the parent would point the column at a row that is
        // never written. Such a task *is* the trace root as far as this table
        // is concerned.
        let parent_span_id: Option<Arc<str>> =
            if span.parent_span_id == SpanId::INVALID || span.parent_span_id == TRACE_JOIN_ANCHOR {
                None
            } else {
                Some(span.parent_span_id.to_string().into())
            };
        let task: Arc<str> = extract_attr!(span, "task_override").unwrap_or(span.name.into());
        let input: Arc<str> = self.shape_content(
            task.as_ref(),
            span.attributes
                .iter()
                .position(|kv| kv.key.as_str() == "input")
                .map_or_else(
                    || "".into(),
                    |idx| span.attributes[idx].value.as_str().into(),
                ),
        );

        // Validated the same way the header that supplies it is, so one id is
        // not accepted at the door and rejected here (or vice versa).
        let trace_id_override: Option<Arc<str>> =
            extract_attr!(span, "trace_id").and_then(|trace_id: Arc<str>| {
                let normalized = runtime_request_context::normalize_trace_id(&trace_id);
                if normalized.is_none() {
                    tracing::warn!("User provided 'trace_id'='{trace_id}' is invalid. Expected 32 hexadecimal characters, not all zero.");
                }
                normalized
            });

        let distributed_parent_id: Option<Arc<str>> =
            extract_attr!(span, "parent_id").and_then(|parent_id: Arc<str>| {
                if Self::is_valid_span_id(&parent_id) {
                    return Some(parent_id);
                }
                tracing::warn!("User provided 'parent_id'='{parent_id}' is an invalid span id. Expected 16 hexadecimal characters.");
                None
            });

        let start_time = span.start_time;
        let end_time = span.end_time;
        let execution_duration_ms = end_time
            .duration_since(start_time)
            .map_or(0.0, |duration| duration.as_secs_f64() * 1000.0);
        let error_message = Self::error_message(&span.events).map(|message| {
            if self.zero_data_retention {
                redact_for_zero_retention(message)
            } else {
                message
            }
        });
        let keeps_label = |key: &str| {
            filter_event_keys(key)
                && !(self.zero_data_retention && ZERO_RETENTION_LABELS.contains(&key))
        };
        let mut labels: HashMap<Arc<str>, Arc<str>> = span
            .attributes
            .iter()
            .filter(|kv| keeps_label(kv.key.as_str()))
            .map(|kv| (kv.key.as_str().into(), kv.value.as_str().into()))
            .collect();

        let event_labels: HashMap<Arc<str>, Arc<str>> = span
            .events
            .iter()
            .filter(|event| event.name == "labels")
            .flat_map(|event| {
                event
                    .attributes
                    .iter()
                    .filter(|kv| keeps_label(kv.key.as_str()))
                    .map(|kv| (kv.key.as_str().into(), kv.value.as_str().into()))
            })
            .collect();

        labels.extend(event_labels);

        let runtime_query = span.attributes.iter().any(|kv| {
            kv.key.as_str() == "runtime_query"
                && matches!(kv.value, opentelemetry::Value::Bool(true))
        });
        if runtime_query {
            labels.insert("runtime_query".into(), "true".into());
        }

        let plan_capture = span.attributes.iter().any(|kv| {
            kv.key.as_str() == PLAN_CAPTURE_LABEL
                && matches!(kv.value, opentelemetry::Value::Bool(true))
        });
        if plan_capture {
            labels.insert(PLAN_CAPTURE_LABEL.into(), "true".into());
        }

        let captured_output: Option<Arc<str>> = extract_attr!(span, "captured_output")
            .map(|output| {
                Self::process_output(&self.captured_output, task.as_ref(), output, plan_capture)
            })
            .map(|output| self.shape_content(task.as_ref(), output));

        // Remove trace_id and parent_id from `labels`, if they exist (no issue if they don't).
        labels.remove(&Into::<Arc<str>>::into("trace_id"));
        labels.remove(&Into::<Arc<str>>::into("parent_id"));

        TaskSpan {
            trace_id,
            trace_id_override,
            span_id,
            parent_span_id,
            distributed_parent_id,
            task,
            input,
            captured_output,
            start_time,
            end_time,
            execution_duration_ms,
            error_message,
            labels,
            node_id: self.node_id.clone(),
        }
    }
}

impl SpanExporter for TaskHistoryExporter {
    fn export(
        &self,
        batch: Vec<SpanData>,
    ) -> impl std::future::Future<Output = OTelSdkResult> + Send {
        let min_sql_duration_ms = self.min_sql_duration_ms;
        let captured_plan = self.captured_plan.clone();
        let min_plan_duration_ms = self.min_plan_duration_ms;
        let df = Arc::clone(&self.df);

        let candidates: Vec<TaskSpan> = batch
            .into_iter()
            .map(|span| self.span_to_task_span(span))
            .collect();

        // Compute the set of spans that pass the exporter's base
        // retention rules: anything explicitly tagged for plan capture,
        // or anything passing the `min_sql_duration_ms` filter. Stored
        // by span id so dependency rules can ask "was my parent kept?".
        let base_retained_ids: std::collections::HashSet<Arc<str>> = candidates
            .iter()
            .filter(|task_span| Self::passes_base_retention(task_span, min_sql_duration_ms))
            .map(|task_span| Arc::clone(&task_span.span_id))
            .collect();

        let retentions = self.retentions.clone();
        let should_include = |task_span: &TaskSpan| {
            // Spans with an explicit parent dependency (e.g.,
            // `ballista_stage` rows on their parent query) inherit that
            // parent's decision; otherwise they would be orphans whose
            // `parent_span_id` references a row that was never written.
            for rule in &retentions {
                if let Some(parent_id) = rule.parent_dependency(task_span) {
                    return base_retained_ids.contains(&parent_id);
                }
            }
            base_retained_ids.contains(&task_span.span_id)
        };
        let spans: Vec<TaskSpan> = candidates.into_iter().filter(should_include).collect();

        async move {
            // ExplainAnalyze is captured at execution time (see
            // `datafusion::query::plan_capture`); only the Explain
            // (plan-only) path still re-plans in the background here.
            if !matches!(captured_plan, TaskHistoryCapturedPlan::Explain) {
                return TaskSpan::write(Arc::clone(&df), spans)
                    .await
                    .map_err(|e| OTelSdkError::InternalFailure(e.to_string()));
            }

            // Filter spans that need plan capture before cloning
            let should_capture_plan = |span: &TaskSpan| {
                crate::datafusion::query::plan_capture::should_capture_explain_plan(
                    span.task.as_ref(),
                    span.input.as_ref(),
                    span.execution_duration_ms,
                    min_plan_duration_ms,
                )
            };

            // Clone only the spans that need plan capture
            let spans_for_plan: Vec<TaskSpan> = spans
                .iter()
                .filter(|s| should_capture_plan(s))
                .cloned()
                .collect();

            // Write all spans first
            TaskSpan::write(Arc::clone(&df), spans)
                .await
                .map_err(|e| OTelSdkError::InternalFailure(e.to_string()))?;

            // Spawn Explain re-plan so export stays non-blocking. Plan rows are
            // written via `TaskSpan::write` (not tracing), so the worker thread
            // does not need the test's thread-local subscriber.
            if !spans_for_plan.is_empty() {
                let df_clone = Arc::clone(&df);
                let num_spans = spans_for_plan.len();
                tokio::spawn(async move {
                    Self::capture_plans_async(
                        df_clone,
                        spans_for_plan,
                        captured_plan,
                        min_plan_duration_ms,
                    )
                    .await;
                    tracing::trace!("Plan capture completed successfully for {num_spans} queries");
                });
            }

            Ok(())
        }
    }
}

/// Whether `event` reports an error: its name is the error's message.
fn is_error_event(event: &opentelemetry::trace::Event) -> bool {
    event
        .attributes
        .iter()
        .any(|kv| kv.key.as_str() == "level" && kv.value.as_str() == "ERROR")
}

/// The span and event attributes that hold what a task was given or produced: the `input` and
/// `captured_output` that fill the columns of the same names, and the [`SENSITIVE_LABELS`] the
/// `task_history` table leaves out.
fn is_context_key(key: &str) -> bool {
    matches!(key, "input" | "captured_output") || SENSITIVE_LABELS.contains(&key)
}

/// A [`SpanExporter`] that shapes the content of each span as `captured_context` says, in the
/// same way the `task_history` table does, before it hands the batch to `E`.
///
/// The `task_history` exporter shapes content when it converts a span to a row, so a span sent
/// to any other exporter (Zipkin, OTLP) would carry the prompts, search queries and model
/// output that `captured_context` is set to keep out. Wrap every such exporter in this one.
/// A task outside `captured_context` (SQL text, plans) is passed on as it is, as in the table.
#[derive(Debug)]
pub struct ContextShapedSpanExporter<E> {
    exporter: E,
    captured_context: TaskHistoryCapturedContext,
    zero_data_retention: bool,
}

impl<E: SpanExporter> ContextShapedSpanExporter<E> {
    pub fn new(exporter: E, captured_context: TaskHistoryCapturedContext) -> Self {
        Self {
            exporter,
            captured_context,
            zero_data_retention: false,
        }
    }

    #[must_use]
    pub fn with_zero_data_retention(mut self, zero_data_retention: ZeroDataRetention) -> Self {
        self.zero_data_retention = zero_data_retention.is_enabled();
        self
    }

    /// Under zero retention a span keeps its name, timing and status: every content attribute
    /// and error message is `[redacted]`, whatever the task.
    fn shape_zero_retention(span: &mut SpanData) {
        for event in span
            .events
            .events
            .iter_mut()
            .filter(|event| is_error_event(event))
        {
            event.name = REDACTED_TASK_HISTORY_VALUE.into();
        }
        let redact = |attributes: &mut [KeyValue]| {
            for kv in attributes.iter_mut().filter(|kv| {
                is_context_key(kv.key.as_str()) || ZERO_RETENTION_LABELS.contains(&kv.key.as_str())
            }) {
                let value: Arc<str> = kv.value.as_str().into();
                if !value.is_empty() {
                    kv.value = Value::String(REDACTED_TASK_HISTORY_VALUE.into());
                }
            }
        };
        redact(&mut span.attributes);
        for event in &mut span.events.events {
            redact(&mut event.attributes);
        }
    }

    fn shape(captured_context: &TaskHistoryCapturedContext, span: &mut SpanData) {
        // An error's message is cut as the table cuts it, whatever `captured_context` is: the
        // message can quote a value the task computed.
        for event in span
            .events
            .events
            .iter_mut()
            .filter(|event| is_error_event(event))
        {
            let message = TaskHistoryExporter::truncate_context_payload(event.name.as_ref().into());
            if message.as_ref() != event.name.as_ref() {
                event.name = message.as_ref().to_owned().into();
            }
        }
        if matches!(captured_context, TaskHistoryCapturedContext::Full) {
            return;
        }
        let task: Arc<str> =
            extract_attr!(span, "task_override").unwrap_or_else(|| span.name.as_ref().into());
        Self::shape_attributes(captured_context, &task, &mut span.attributes);
        for event in &mut span.events.events {
            Self::shape_attributes(captured_context, &task, &mut event.attributes);
        }
    }

    fn shape_attributes(
        captured_context: &TaskHistoryCapturedContext,
        task: &str,
        attributes: &mut [KeyValue],
    ) {
        for kv in attributes
            .iter_mut()
            .filter(|kv| is_context_key(kv.key.as_str()))
        {
            let value: Arc<str> = kv.value.as_str().into();
            let shaped = TaskHistoryExporter::process_context_payload(
                captured_context,
                task,
                Arc::clone(&value),
            );
            if shaped != value {
                kv.value = Value::String(shaped.as_ref().to_owned().into());
            }
        }
    }
}

impl<E: SpanExporter> SpanExporter for ContextShapedSpanExporter<E> {
    fn export(
        &self,
        mut batch: Vec<SpanData>,
    ) -> impl std::future::Future<Output = OTelSdkResult> + Send {
        for span in &mut batch {
            if self.zero_data_retention {
                Self::shape_zero_retention(span);
            } else {
                Self::shape(&self.captured_context, span);
            }
        }
        self.exporter.export(batch)
    }

    fn shutdown_with_timeout(&self, timeout: std::time::Duration) -> OTelSdkResult {
        self.exporter.shutdown_with_timeout(timeout)
    }

    fn shutdown(&self) -> OTelSdkResult {
        self.exporter.shutdown()
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.exporter.force_flush()
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.exporter.set_resource(resource);
    }
}

const AUTOGENERATED_LABELS: [&str; 12] = [
    "thread.id",
    "code.namespace",
    "code.lineno",
    "idle_ns",
    "busy_ns",
    "runtime_query",
    "plan_capture",
    "target",
    "code.filepath",
    "level",
    "thread.name",
    "input",
];

const SENSITIVE_LABELS: [&str; 2] = ["prompt", "metadata"];

/// Labels that can carry request data and are kept out under `runtime.zero_data_retention: enabled`:
/// the end-user identifier a client sends, and the SQL of a refresh.
const ZERO_RETENTION_LABELS: [&str; 2] = ["user", "sql"];

/// `[redacted]` in place of any content, so a row still shows that a value or an error was there.
fn redact_for_zero_retention(value: Arc<str>) -> Arc<str> {
    if value.is_empty() {
        value
    } else {
        Arc::clone(&REDACTED_TASK_HISTORY_VALUE_ARC)
    }
}

/// Filters out auto-generated attributes by the tracing/OpenTelemetry instrumentation appearing as labels
fn filter_event_keys(event_key: &str) -> bool {
    !AUTOGENERATED_LABELS.contains(&event_key) && !SENSITIVE_LABELS.contains(&event_key)
}

#[cfg(test)]
mod tests {
    use super::{
        ContextShapedSpanExporter, REDACTED_TASK_HISTORY_VALUE,
        TRUNCATED_TASK_HISTORY_CONTEXT_CHARS, TRUNCATED_TASK_HISTORY_CONTEXT_SUFFIX,
        TaskHistoryExporter,
    };
    use opentelemetry::trace::{
        Event, SpanContext, SpanId, SpanKind, Status, TraceFlags, TraceId, TraceState,
    };
    use opentelemetry::{InstrumentationScope, KeyValue};
    use opentelemetry_sdk::{
        error::OTelSdkResult,
        trace::{SpanData, SpanEvents, SpanExporter, SpanLinks},
    };
    use runtime_query_engine::query_engine::QueryEngine;
    use spicepod::component::runtime::{
        TaskHistoryCapturedContext, TaskHistoryCapturedOutput, TaskHistoryCapturedPlan,
        ZeroDataRetention,
    };
    use std::sync::Arc;
    use std::time::SystemTime;

    #[test]
    fn truncated_output_is_cut_outside_captured_context() {
        let long: Arc<str> = "x".repeat(2 * TRUNCATED_TASK_HISTORY_CONTEXT_CHARS).into();
        let output = |task: &str, force_capture: bool| {
            TaskHistoryExporter::process_output(
                &TaskHistoryCapturedOutput::Truncated,
                task,
                Arc::clone(&long),
                force_capture,
            )
        };

        assert_eq!(
            output("sql_query", false),
            Arc::<str>::from(format!(
                "{}{TRUNCATED_TASK_HISTORY_CONTEXT_SUFFIX}",
                &long[..TRUNCATED_TASK_HISTORY_CONTEXT_CHARS]
            ))
        );
        assert_eq!(output("sql_query", true), long, "a captured plan is kept");
        assert_eq!(
            output("ai_chat", false),
            long,
            "`captured_context` shapes the output of a context task"
        );
    }

    #[test]
    fn error_messages_are_cut_to_the_context_length() {
        use opentelemetry::{KeyValue, trace::Event};

        let error_event = |message: String| {
            vec![Event::new(
                message,
                std::time::SystemTime::UNIX_EPOCH,
                vec![KeyValue::new("level", "ERROR")],
                0,
            )]
        };

        // An error that quotes a long computed value.
        let quoted = "x".repeat(10 * TRUNCATED_TASK_HISTORY_CONTEXT_CHARS);
        assert_eq!(
            TaskHistoryExporter::error_message(&error_event(format!(
                "Cannot cast string '{quoted}' to value of Int32 type"
            ))),
            Some(Arc::<str>::from(format!(
                "Cannot cast string '{}{TRUNCATED_TASK_HISTORY_CONTEXT_SUFFIX}",
                &quoted[..TRUNCATED_TASK_HISTORY_CONTEXT_CHARS - "Cannot cast string '".len()]
            )))
        );
        assert_eq!(
            TaskHistoryExporter::error_message(&error_event("table not found".to_string())),
            Some(Arc::<str>::from("table not found"))
        );
    }

    #[test]
    fn process_context_payload_truncates_context_by_default() {
        let payload: Arc<str> =
            format!("{}z", "a".repeat(TRUNCATED_TASK_HISTORY_CONTEXT_CHARS)).into();

        assert_eq!(
            TaskHistoryExporter::process_context_payload(
                &TaskHistoryCapturedContext::Truncated,
                "nsql",
                payload,
            ),
            Arc::<str>::from(format!(
                "{}{TRUNCATED_TASK_HISTORY_CONTEXT_SUFFIX}",
                "a".repeat(TRUNCATED_TASK_HISTORY_CONTEXT_CHARS)
            ))
        );
    }

    #[test]
    fn process_context_payload_preserves_full_context() {
        let payload: Arc<str> =
            format!("{}z", "a".repeat(TRUNCATED_TASK_HISTORY_CONTEXT_CHARS)).into();

        assert_eq!(
            TaskHistoryExporter::process_context_payload(
                &TaskHistoryCapturedContext::Full,
                "nsql",
                Arc::clone(&payload),
            ),
            payload
        );
    }

    #[test]
    fn process_context_payload_redacts_context_when_configured() {
        assert_eq!(
            TaskHistoryExporter::process_context_payload(
                &TaskHistoryCapturedContext::Redacted,
                "tool_use::table_schema",
                "{}".into(),
            ),
            Arc::<str>::from(REDACTED_TASK_HISTORY_VALUE)
        );
    }

    /// SQL text, plans and runtime-chosen identifiers are outside
    /// `captured_context`: kept whole under `redacted`, and not cut at 4096
    /// characters under the default `truncated`, which would break a plan.
    #[test]
    fn process_context_payload_preserves_non_context_tasks() {
        let long: Arc<str> = "x".repeat(TRUNCATED_TASK_HISTORY_CONTEXT_CHARS + 1).into();
        for task in [
            "sql_query",
            "plan",
            "ballista_stage",
            "databricks_execute_statement",
            "acceleration_refresh",
            "health",
        ] {
            for mode in [
                TaskHistoryCapturedContext::Redacted,
                TaskHistoryCapturedContext::Truncated,
            ] {
                assert_eq!(
                    TaskHistoryExporter::process_context_payload(&mode, task, Arc::clone(&long)),
                    long,
                    "task '{task}' must keep its payload under {mode:?}"
                );
            }
        }
    }

    /// The `ai()` SQL function records its prompt and `rerank()` its search
    /// query, so both are redacted like every other prompt and search payload,
    /// and so is a task this exporter has never heard of.
    #[test]
    fn process_context_payload_redacts_sql_function_prompts_and_unknown_tasks() {
        for (task, payload) in [
            ("ai", "ai('customer-secret', 'model')"),
            ("rerank", "customer-secret"),
            ("some_future_task", "customer-secret"),
        ] {
            assert_eq!(
                TaskHistoryExporter::process_context_payload(
                    &TaskHistoryCapturedContext::Redacted,
                    task,
                    payload.into(),
                ),
                Arc::<str>::from(REDACTED_TASK_HISTORY_VALUE),
                "task '{task}' must not reach task history unredacted"
            );
        }
    }

    #[test]
    fn filter_event_keys_omits_sensitive_labels() {
        assert!(!super::filter_event_keys("prompt"));
        assert!(!super::filter_event_keys("metadata"));
    }
    /// `ai_decision` carries the caller's `input` in its `input`, so it must be
    /// redacted and truncated like every other inference task.
    #[test]
    fn process_context_payload_redacts_evaluation_context() {
        let payload: Arc<str> = Arc::from(r#"{"state":"customer-secret"}"#);
        assert_eq!(
            TaskHistoryExporter::process_context_payload(
                &TaskHistoryCapturedContext::Redacted,
                "ai_decision",
                payload,
            ),
            Arc::<str>::from(REDACTED_TASK_HISTORY_VALUE),
            "an evaluation request must not reach task history unredacted"
        );
    }

    /// Records the batches a [`ContextShapedSpanExporter`] hands on.
    #[derive(Debug, Clone, Default)]
    struct Recording(Arc<std::sync::Mutex<Vec<SpanData>>>);

    impl SpanExporter for Recording {
        fn export(
            &self,
            batch: Vec<SpanData>,
        ) -> impl std::future::Future<Output = OTelSdkResult> + Send {
            self.0.lock().expect("lock").extend(batch);
            async { Ok(()) }
        }
    }

    fn span(name: &'static str, input: &str, captured_output: &str) -> SpanData {
        let event_attributes = vec![KeyValue::new(
            "captured_output",
            captured_output.to_string(),
        )];
        let mut events = SpanEvents::default();
        events.events = vec![Event::new(
            "event",
            SystemTime::UNIX_EPOCH,
            event_attributes,
            0,
        )];
        SpanData {
            span_context: SpanContext::new(
                TraceId::from(1),
                SpanId::from(1),
                TraceFlags::SAMPLED,
                false,
                TraceState::default(),
            ),
            parent_span_id: SpanId::INVALID,
            parent_span_is_remote: false,
            span_kind: SpanKind::Internal,
            name: name.into(),
            start_time: SystemTime::UNIX_EPOCH,
            end_time: SystemTime::UNIX_EPOCH,
            attributes: vec![
                KeyValue::new("input", input.to_string()),
                KeyValue::new("model", "gpt"),
                KeyValue::new("prompt", input.to_string()),
            ],
            dropped_attributes_count: 0,
            events,
            links: SpanLinks::default(),
            status: Status::Unset,
            instrumentation_scope: InstrumentationScope::builder("test").build(),
        }
    }

    async fn exported(captured_context: TaskHistoryCapturedContext, span: SpanData) -> SpanData {
        let recording = Recording::default();
        ContextShapedSpanExporter::new(recording.clone(), captured_context)
            .export(vec![span])
            .await
            .expect("export");
        recording.0.lock().expect("lock").remove(0)
    }

    fn attribute(attributes: &[KeyValue], key: &str) -> String {
        attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map_or_else(
                || panic!("no attribute '{key}'"),
                |kv| kv.value.as_str().into_owned(),
            )
    }

    /// Under `redacted` a span sent to another exporter holds neither a prompt nor the model's
    /// output: not in its attributes, and not in its events (which OTLP exports whole).
    #[tokio::test]
    async fn a_redacted_span_exports_no_prompt_or_output() {
        let span = exported(
            TaskHistoryCapturedContext::Redacted,
            span("ai", "ai('secret-value', 'model')", "secret-value-reply"),
        )
        .await;

        for key in ["input", "prompt"] {
            assert_eq!(
                attribute(&span.attributes, key),
                REDACTED_TASK_HISTORY_VALUE
            );
        }
        assert_eq!(
            attribute(&span.events.events[0].attributes, "captured_output"),
            REDACTED_TASK_HISTORY_VALUE
        );
        assert_eq!(attribute(&span.attributes, "model"), "gpt", "not content");
        assert!(
            !format!("{span:?}").contains("secret-value"),
            "no content may survive in {span:?}"
        );
    }

    fn with_content(mut span: SpanData) -> SpanData {
        span.attributes
            .push(KeyValue::new("user", "end-user@example.com"));
        span.attributes
            .push(KeyValue::new("sql", "SELECT 'secret-value'"));
        span.events.events.push(Event::new(
            "failed on secret-value",
            SystemTime::UNIX_EPOCH,
            vec![KeyValue::new("level", "ERROR")],
            0,
        ));
        span
    }

    const TASKS_OUTSIDE_CAPTURED_CONTEXT: [&str; 4] =
        ["sql_query", "plan", "ballista_stage", "ai_decide"];

    /// Under zero retention a row keeps metadata only, for every task type: SQL and plans
    /// included, which `captured_context` does not cover.
    #[tokio::test]
    async fn a_zero_retention_row_keeps_no_content_for_any_task() {
        let df: Arc<dyn QueryEngine> = Arc::new(
            crate::datafusion::builder::DataFusionBuilder::new(
                runtime_status::RuntimeStatus::new(),
                Arc::new(crate::dataaccelerator::AcceleratorEngineRegistry::default()),
                tokio::runtime::Handle::current(),
            )
            .build(),
        );
        let exporter = TaskHistoryExporter::new(
            df,
            TaskHistoryCapturedOutput::Truncated,
            TaskHistoryCapturedContext::Full,
            None,
            TaskHistoryCapturedPlan::None,
            None,
            None,
        )
        .with_zero_data_retention(ZeroDataRetention::Enabled);

        for task in TASKS_OUTSIDE_CAPTURED_CONTEXT
            .into_iter()
            .chain(["ai", "ai_completion"])
        {
            let row = exporter.span_to_task_span(with_content(span(
                task,
                "SELECT ai('secret-value')",
                "secret-value-reply",
            )));

            assert_eq!(row.input.as_ref(), REDACTED_TASK_HISTORY_VALUE, "{task}");
            assert_eq!(
                row.error_message.as_deref(),
                Some(REDACTED_TASK_HISTORY_VALUE),
                "{task}: an error is recorded without its text"
            );
            assert_eq!(
                row.labels.get("model").map(AsRef::as_ref),
                Some("gpt"),
                "{task}"
            );
            for key in ["user", "sql", "prompt"] {
                assert!(!row.labels.contains_key(key), "{task}: label {key}");
            }
            let kept = format!(
                "{:?} {:?} {:?} {:?}",
                row.input, row.captured_output, row.error_message, row.labels
            );
            assert!(
                !kept.contains("secret-value"),
                "{task}: no content may survive in {kept}"
            );
        }
    }

    #[tokio::test]
    async fn a_standard_row_keeps_sql_text_as_before() {
        let df: Arc<dyn QueryEngine> = Arc::new(
            crate::datafusion::builder::DataFusionBuilder::new(
                runtime_status::RuntimeStatus::new(),
                Arc::new(crate::dataaccelerator::AcceleratorEngineRegistry::default()),
                tokio::runtime::Handle::current(),
            )
            .build(),
        );
        let exporter = TaskHistoryExporter::new(
            df,
            TaskHistoryCapturedOutput::None,
            TaskHistoryCapturedContext::Redacted,
            None,
            TaskHistoryCapturedPlan::None,
            None,
            None,
        );
        let row = exporter.span_to_task_span(span("sql_query", "SELECT 1", ""));
        assert_eq!(row.input.as_ref(), "SELECT 1");
    }

    /// Under zero retention a span sent to another exporter keeps no content for any task.
    #[tokio::test]
    async fn a_zero_retention_span_exports_no_content_for_any_task() {
        for task in TASKS_OUTSIDE_CAPTURED_CONTEXT.into_iter().chain(["ai"]) {
            let recording = Recording::default();
            ContextShapedSpanExporter::new(recording.clone(), TaskHistoryCapturedContext::Full)
                .with_zero_data_retention(ZeroDataRetention::Enabled)
                .export(vec![with_content(span(
                    task,
                    "SELECT ai('secret-value')",
                    "secret-value-reply",
                ))])
                .await
                .expect("export");
            let span = recording.0.lock().expect("lock").remove(0);

            for key in ["input", "prompt", "user", "sql"] {
                assert_eq!(
                    attribute(&span.attributes, key),
                    REDACTED_TASK_HISTORY_VALUE,
                    "{task}: {key}"
                );
            }
            assert_eq!(attribute(&span.attributes, "model"), "gpt", "{task}");
            assert!(
                !format!("{span:?}").contains("secret-value"),
                "{task}: no content may survive in {span:?}"
            );
        }
    }

    /// An error's message is cut to the length the table cuts it to, under every setting.
    #[tokio::test]
    async fn an_exported_error_message_is_cut_as_the_table_cuts_it() {
        let long = "x".repeat(2 * TRUNCATED_TASK_HISTORY_CONTEXT_CHARS);
        for captured_context in [
            TaskHistoryCapturedContext::Redacted,
            TaskHistoryCapturedContext::Truncated,
            TaskHistoryCapturedContext::Full,
        ] {
            let mut with_error = span("ai", "input", "");
            with_error.events.events.push(Event::new(
                long.clone(),
                SystemTime::UNIX_EPOCH,
                vec![KeyValue::new("level", "ERROR")],
                0,
            ));
            with_error.events.events.push(Event::new(
                "short message",
                SystemTime::UNIX_EPOCH,
                vec![KeyValue::new("level", "INFO")],
                0,
            ));

            let exported = exported(captured_context.clone(), with_error).await;

            let cut = &exported.events.events[1].name;
            assert!(
                cut.ends_with(TRUNCATED_TASK_HISTORY_CONTEXT_SUFFIX),
                "{captured_context:?}: {cut}"
            );
            assert!(cut.len() < long.len());
            assert_eq!(exported.events.events[2].name, "short message");
        }
    }

    /// SQL text is outside `captured_context`, as in the `task_history` table.
    #[tokio::test]
    async fn a_redacted_span_exports_the_sql_text_whole() {
        let span = exported(
            TaskHistoryCapturedContext::Redacted,
            span("sql_query", "SELECT 1", "rows"),
        )
        .await;
        assert_eq!(attribute(&span.attributes, "input"), "SELECT 1");
    }

    #[tokio::test]
    async fn a_truncated_span_is_cut_and_a_full_span_is_not() {
        let long = "x".repeat(2 * TRUNCATED_TASK_HISTORY_CONTEXT_CHARS);

        let truncated =
            exported(TaskHistoryCapturedContext::Truncated, span("ai", &long, "")).await;
        let input = attribute(&truncated.attributes, "input");
        assert!(input.ends_with(TRUNCATED_TASK_HISTORY_CONTEXT_SUFFIX));
        assert!(input.len() < long.len());

        let full = exported(TaskHistoryCapturedContext::Full, span("ai", &long, "")).await;
        assert_eq!(attribute(&full.attributes, "input"), long);
    }
}
