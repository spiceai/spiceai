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
#![allow(clippy::missing_errors_doc)]

//! `rerank(input, model => 'name', document => 'col', ...)` — a UDTF that
//! reorders a scored result set by a reranker model's relevance judgements.
//!
//! Accepts either a scored search result (nested `vector_search`,
//! `text_search`, or `rrf` invocation) or a bare table reference. When the
//! input is a nested search UDTF, the query string is auto-propagated to the
//! reranker; otherwise the caller must pass `query => '...'` explicitly.
//!
//! Model resolution, in order:
//!  1. `rerankers` store — native cross-encoder providers (Cohere, Voyage,
//!     Jina, TEI, HTTP).
//!  2. A model with a native decisions API (`TypeSafe` Jev, `OpenAI`
//!     `gpt-6-luna`) reranks via decisions: [`llms::rerank::EvaluateRerank`].
//!  3. Any other chat model reranks via chat: [`llms::rerank::LlmRerank`] with
//!     a built-in listwise prompt template.
//!
//! Every chat model is also in the `evaluate_models` store, through a chat
//! adapter, so (2) asks [`ModelCapabilities::decisions`] which models answer
//! decisions natively. `via => 'chat' | 'decisions'` forces one path, and
//! `prompt_template => ...` implies `via => 'chat'` because only chat uses a
//! prompt template. `strategy => ...` applies to (2) and (3); native
//! rerankers ignore it.
//!
//! Output schema: `schema(input) ∪ {rerank_score}` (after dropping the input's
//! `_score`/`_fused_score` to avoid confusion). Rows are sorted by
//! `rerank_score DESC` and limited to the requested `limit` (or all rows).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, LazyLock, Weak};

use arrow::array::{Array, ArrayRef, Float32Array, LargeStringArray, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableFunctionImpl, TableProvider};
use datafusion::common::TableReference;
use datafusion::common::{Column, exec_err};
use datafusion::datasource::{DefaultTableSource, TableType};
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{ColumnarValue, DocSection, Documentation, Signature, Volatility};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::expressions::Column as PhysicalColumn;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties,
};
use datafusion::prelude::Expr;
use datafusion::scalar::ScalarValue;
use datafusion_expr::TableProviderFilterPushDown;
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{LogicalPlanBuilder, ScalarFunctionArgs, ScalarUDFImpl};
use futures::TryStreamExt;
use llms::chat::Chat;
use llms::evaluate::{Evaluate, EvaluateModelStore};
use llms::rerank::{EvaluateRerank, LlmRerank, LlmStrategy, Rerank, RerankerModelStore};
use model_capabilities::{
    Capability, CapabilityStore, DecisionsBackend, ModelCapabilities, Refusal, require,
};
use runtime_query_engine::query_engine::QueryEngine;
use tokio::sync::RwLock;
use tracing::Instrument;

use crate::rrf::{RRF_FUSED_SCORE_COLUMN_NAME, RRF_UDF_NAME};
use crate::udtf::{TEXT_SEARCH_UDTF_NAME, VECTOR_SEARCH_UDTF_NAME, table_ref_from_column_expr};

pub const SPICE_DEFAULT_CATALOG: &str = "spice";
pub const SPICE_DEFAULT_SCHEMA: &str = "public";

pub type ChatModelStore = HashMap<String, Arc<dyn Chat>>;

pub static RERANK_UDTF_NAME: &str = "rerank";
runtime_udfs_api::register_spice_function!(RERANK_SPICE_FUNCTION, RERANK_UDTF_NAME);

/// Signature accepts a variadic positional input plus named arguments.
/// Parameter names are declared so `DataFusion` v51+ named-arg syntax works.
pub static RERANK_SIGNATURE: LazyLock<Signature> = LazyLock::new(|| {
    let param_names = vec![
        "input".to_string(),
        "model".to_string(),
        "document".to_string(),
        "query".to_string(),
        "limit".to_string(),
        "strategy".to_string(),
        "prompt_template".to_string(),
        "via".to_string(),
    ];
    match Signature::user_defined(Volatility::Volatile).with_parameter_names(param_names) {
        Ok(sig) => sig,
        Err(_) => Signature::variadic_any(Volatility::Volatile),
    }
});

static RERANK_DOCUMENTATION: LazyLock<Documentation> = LazyLock::new(|| Documentation {
    doc_section: DocSection::default(),
    description: "Re-ranks search results or table rows using a configured reranker model."
        .to_string(),
    syntax_example:
        "rerank(input, model => 'model_name', document => 'column_name'[, query => 'query text'])"
            .to_string(),
    sql_example: None,
    arguments: Some(vec![
        (
            "input".to_string(),
            "A table reference or nested text_search, vector_search, or rrf invocation."
                .to_string(),
        ),
        (
            "model".to_string(),
            "Configured reranker, decision or chat model name.".to_string(),
        ),
        (
            "document".to_string(),
            "Column containing the text to rerank.".to_string(),
        ),
        (
            "query".to_string(),
            "Query text; auto-propagated from nested search inputs when possible.".to_string(),
        ),
        (
            "limit".to_string(),
            "Optional maximum number of reranked rows returned.".to_string(),
        ),
        (
            "strategy".to_string(),
            "Optional reranking strategy for compatible models.".to_string(),
        ),
        (
            "prompt_template".to_string(),
            "Optional prompt template when reranking with a chat model. Implies via => 'chat'."
                .to_string(),
        ),
        (
            "via".to_string(),
            "Optional 'chat' or 'decisions'. Default: decisions if native, else chat.".to_string(),
        ),
    ]),
    alternative_syntax: None,
    related_udfs: Some(vec![
        "text_search".to_string(),
        "vector_search".to_string(),
        "rrf".to_string(),
    ]),
});

/// Output column for reranker scores. Chosen distinct from `_score` /
/// `_fused_score` so downstream callers can tell which stage produced which
/// score. The reranker output drops the upstream score columns and keeps only
/// `rerank_score` — the fresh relevance judgement is what matters.
pub const RERANK_SCORE_COLUMN: &str = "rerank_score";

/// Upper bound on the number of candidate rows a single `rerank()` invocation
/// will score. Guards the bare-table path (`FROM rerank(tbl, ...)`) against
/// accidentally dispatching tens of thousands of remote LLM calls, and acts as
/// a defensive ceiling for nested search UDTFs whose `limit =>` isn't set.
/// The rerank's own `limit =>` governs output size only — it intentionally does
/// not shrink the candidate pool, so the recall-then-rerank workflow can pass
/// a larger inner `limit =>` and a smaller outer `limit =>`.
const DEFAULT_MAX_CANDIDATES: usize = 1000;

/// Parsed form of a `rerank(...)` invocation, with auto-propagation resolved.
#[derive(Debug, Clone)]
pub struct RerankTableFuncArgs {
    /// The input provider expression (either a nested search UDTF call or a
    /// table reference). Resolution happens lazily in `TableFunctionImpl::call`
    /// so parse errors surface independently of table-existence errors.
    pub input: RerankInput,
    /// Reranker model name. Optional when exactly one model is registered.
    pub model: Option<String>,
    /// Column containing the text to score. Required.
    pub document: String,
    /// Query string. Auto-propagated from a nested search UDTF if omitted.
    pub query: Option<String>,
    /// Max rows to return.
    pub limit: Option<usize>,
    /// Strategy for chat and evaluation models used as rerankers (ignored by
    /// native rerankers).
    pub strategy: Option<LlmStrategy>,
    /// Whether a non-native reranker scores via chat or decisions.
    pub path: RerankPath,
}

/// How a model that is not a native reranker scores candidates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RerankVia {
    /// An LLM-as-judge prompt sent as a chat completion ([`LlmRerank`]).
    Chat,
    /// Relevance questions to an evaluation model ([`EvaluateRerank`]): one `noul` per
    /// candidate (pointwise), or one `choice` over all candidates (listwise).
    Decisions,
}

impl RerankVia {
    fn parse(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "chat" => Ok(Self::Chat),
            "decisions" | "decision" => Ok(Self::Decisions),
            other => Err(format!(
                "{RERANK_UDTF_NAME}: unknown via '{other}'. Expected 'chat' or 'decisions'."
            )),
        }
    }
}

impl std::fmt::Display for RerankVia {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Chat => "chat",
            Self::Decisions => "decisions",
        })
    }
}

/// The `via => ...` and `prompt_template => ...` arguments of one call. A
/// prompt template exists only on the chat path, because the decisions
/// question text is fixed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum RerankPath {
    /// Decisions for a model with a native decisions API, else chat.
    #[default]
    Auto,
    /// Chat, with an optional override of the built-in prompt template.
    Chat { prompt_template: Option<String> },
    /// Decisions, also for a chat model that answers them through its chat adapter.
    Decisions,
}

impl RerankPath {
    fn parse(via: Option<RerankVia>, prompt_template: Option<String>) -> Result<Self, String> {
        match (via, prompt_template) {
            (None, None) => Ok(Self::Auto),
            (None | Some(RerankVia::Chat), prompt_template) => Ok(Self::Chat { prompt_template }),
            (Some(RerankVia::Decisions), None) => Ok(Self::Decisions),
            (Some(RerankVia::Decisions), Some(_)) => Err(format!(
                "{RERANK_UDTF_NAME}: 'prompt_template' applies only to via => 'chat'; the decisions path asks a fixed relevance question."
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub enum RerankInput {
    /// Nested UDTF call (`vector_search`, `text_search`, or `rrf`). Stored as
    /// the raw `ScalarFunction` expression so we can delegate to the session's
    /// table-function registry — same mechanism `rrf` uses for its children.
    NestedUdtf(ScalarFunction),
    /// Bare table reference.
    Table(TableReference),
}

/// Scan `input_expr` for a query string we can reuse as the reranker query.
///
/// The traversal matches the nesting rules `rerank` accepts: one level for
/// search UDTFs, an additional level through `rrf`. For `vector_search`, the
/// 2nd positional slot may be a plain `Utf8` literal (single-query) or a
/// `make_array(...)` / `List` literal (multi-query / late-interaction); in
/// both cases we pick the first string. Anything else returns `None` and the
/// caller must supply `query => '...'` explicitly.
fn extract_query_literal(input_expr: &Expr) -> Option<String> {
    let Expr::ScalarFunction(sf) = input_expr else {
        return None;
    };
    match sf.func.name() {
        name if name == VECTOR_SEARCH_UDTF_NAME || name == TEXT_SEARCH_UDTF_NAME => {
            // Skip named args (carrying spice.parameter_name metadata) when
            // counting positional slots so `vector_search(docs, 'q',
            // distance_metric => 'l2')` still surfaces `q` at the 2nd slot.
            let mut positional = sf.args.iter().filter(|a| !is_named_arg(a));
            let _tbl = positional.next()?;
            extract_first_utf8(positional.next()?)
        }
        name if name == RRF_UDF_NAME => {
            // rrf: find the first inner scalar-function and recurse. Alias
            // wrappers (DataFusion v51+ for named args) are unwrapped first.
            for arg in &sf.args {
                let unwrapped = match arg {
                    Expr::Alias(a) => a.expr.as_ref(),
                    other => other,
                };
                if matches!(unwrapped, Expr::ScalarFunction(_))
                    && let Some(q) = extract_query_literal(unwrapped)
                {
                    return Some(q);
                }
            }
            None
        }
        _ => None,
    }
}

/// Extract the first string from a query argument. Handles the single-string
/// form (`'q'`), the `make_array(...)` form (SQL `ARRAY[...]`), and the
/// `ScalarValue::List` form that a literal array parses into. For multi-query
/// arrays we pick the first element — the reranker needs a single query and
/// the first query is the semantically primary one (matching how
/// `VectorSearchTableFuncArgs.query` is populated).
fn extract_first_utf8(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Literal(ScalarValue::Utf8(Some(q)), _) => Some(q.clone()),
        Expr::ScalarFunction(inner) if inner.func.name().eq_ignore_ascii_case("make_array") => {
            inner.args.iter().find_map(|a| match a {
                Expr::Literal(ScalarValue::Utf8(Some(q)), _) => Some(q.clone()),
                _ => None,
            })
        }
        Expr::Literal(ScalarValue::List(arr), _) => {
            if arr.is_empty() {
                return None;
            }
            let inner = arr.value(0);
            let strings = inner.as_any().downcast_ref::<StringArray>()?;
            if strings.is_empty() || strings.is_null(0) {
                None
            } else {
                Some(strings.value(0).to_string())
            }
        }
        _ => None,
    }
}

fn is_named_arg(e: &Expr) -> bool {
    match e {
        Expr::Literal(_, Some(meta)) => meta.inner().contains_key("spice.parameter_name"),
        Expr::Alias(alias) => alias
            .metadata
            .as_ref()
            .is_some_and(|m| m.inner().contains_key("spice.parameter_name")),
        _ => false,
    }
}

fn named_param(e: &Expr) -> Option<(&str, &Expr)> {
    match e {
        Expr::Literal(_, Some(meta)) => meta
            .inner()
            .get("spice.parameter_name")
            .map(|n| (n.as_str(), e)),
        Expr::Alias(alias) => alias
            .metadata
            .as_ref()
            .and_then(|m| m.inner().get("spice.parameter_name"))
            .map(|n| (n.as_str(), alias.expr.as_ref())),
        _ => None,
    }
}

fn parse_limit_scalar(scalar: &ScalarValue) -> DataFusionResult<usize> {
    match scalar {
        ScalarValue::Int64(Some(v)) => usize::try_from(*v).map_err(|_| {
            DataFusionError::Plan(format!(
                "{RERANK_UDTF_NAME}: limit value {v} is out of range (must be non-negative)."
            ))
        }),
        ScalarValue::UInt64(Some(v)) => usize::try_from(*v).map_err(|_| {
            DataFusionError::Plan(format!(
                "{RERANK_UDTF_NAME}: limit value {v} exceeds usize range."
            ))
        }),
        ScalarValue::Int32(Some(v)) => usize::try_from(*v).map_err(|_| {
            DataFusionError::Plan(format!(
                "{RERANK_UDTF_NAME}: limit value {v} is out of range (must be non-negative)."
            ))
        }),
        ScalarValue::UInt32(Some(v)) => Ok(*v as usize),
        _ => Err(DataFusionError::Plan(format!(
            "{RERANK_UDTF_NAME}: 'limit' must be a non-negative integer, got: {scalar}"
        ))),
    }
}

impl RerankTableFuncArgs {
    pub fn from_udtf_args(args: &[Expr]) -> DataFusionResult<Self> {
        let mut named: HashMap<&str, &Expr> = HashMap::new();
        let mut positional: Vec<&Expr> = Vec::with_capacity(args.len());
        for a in args {
            if let Some((name, inner)) = named_param(a) {
                named.insert(name, inner);
            } else {
                positional.push(a);
            }
        }

        let input_expr = positional.first().ok_or_else(|| {
            DataFusionError::Plan(format!(
                "{RERANK_UDTF_NAME} requires an input as the first argument (a search result or table reference)."
            ))
        })?;
        // Reject extra positional args. Every optional parameter uses named
        // syntax (`document => ...`, `model => ...`, etc.); a second
        // positional slot means the caller misspelled a param name or forgot
        // the `=>` — silently dropping it would produce confusingly wrong
        // results. Fail fast with the list of recognized named args.
        if positional.len() > 1 {
            return Err(DataFusionError::Plan(format!(
                "{RERANK_UDTF_NAME} only accepts one positional argument (the input); additional parameters must be named. Got {} positional arg(s). Recognized named args: model, document, query, limit, strategy, prompt_template, via.",
                positional.len()
            )));
        }

        let (input, auto_query) = match input_expr {
            Expr::ScalarFunction(sf) => {
                let q = extract_query_literal(input_expr);
                (RerankInput::NestedUdtf(sf.clone()), q)
            }
            Expr::Column(c) => {
                let tbl_ref = table_ref_from_column_expr(c)
                    .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
                    .into();
                (RerankInput::Table(tbl_ref), None)
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "{RERANK_UDTF_NAME}: first argument must be a search UDTF call (e.g. vector_search, text_search, rrf) or a table reference, got: {other:?}"
                )));
            }
        };

        let model = extract_string_named(&named, "model")?;
        let document = extract_string_named(&named, "document")?.ok_or_else(|| {
            DataFusionError::Plan(format!(
                "{RERANK_UDTF_NAME}: 'document => <column>' is required (the text column to score against the query)."
            ))
        })?;
        let query_override = extract_string_named(&named, "query")?;
        let query = query_override.or(auto_query);

        let limit = match named.get("limit") {
            Some(Expr::Literal(scalar, _)) => Some(parse_limit_scalar(scalar)?),
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "{RERANK_UDTF_NAME}: 'limit' must be a literal integer, got: {other:?}"
                )));
            }
            None => None,
        };

        let strategy = match extract_string_named(&named, "strategy")? {
            Some(s) => Some(LlmStrategy::parse(&s).map_err(DataFusionError::Plan)?),
            None => None,
        };

        let via = match extract_string_named(&named, "via")? {
            Some(s) => Some(RerankVia::parse(&s).map_err(DataFusionError::Plan)?),
            None => None,
        };
        let prompt_template = extract_string_named(&named, "prompt_template")?;
        let path = RerankPath::parse(via, prompt_template).map_err(DataFusionError::Plan)?;

        Ok(Self {
            input,
            model,
            document,
            query,
            limit,
            strategy,
            path,
        })
    }
}

/// A named string argument. A present argument of any other kind is an
/// error, so it is never silently dropped.
fn extract_string_named(
    named: &HashMap<&str, &Expr>,
    key: &str,
) -> DataFusionResult<Option<String>> {
    match named.get(key) {
        None => Ok(None),
        Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _)) => Ok(Some(s.clone())),
        // `column` / `strategy` accept identifiers too (`document => content`),
        // which the Spice DataFusion fork wraps as an Expr::Column under the
        // named-arg metadata.
        Some(Expr::Column(Column { name, .. })) => Ok(Some(name.clone())),
        Some(other) => Err(DataFusionError::Plan(format!(
            "{RERANK_UDTF_NAME}: '{key}' must be a string literal or identifier, got: {other}"
        ))),
    }
}

/// The stores a `rerank(model => ...)` name resolves against.
#[derive(Clone)]
pub struct RerankModelStores {
    pub rerankers: Arc<RwLock<RerankerModelStore>>,
    pub chat_models: Arc<RwLock<ChatModelStore>>,
    pub evaluate_models: Arc<RwLock<EvaluateModelStore>>,
    pub capabilities: Arc<RwLock<CapabilityStore>>,
}

impl RerankModelStores {
    /// Every resolvable model name. A set, because each chat model is also
    /// registered as an evaluation model.
    async fn names(&self) -> BTreeSet<String> {
        let mut names: BTreeSet<String> = self.rerankers.read().await.keys().cloned().collect();
        names.extend(self.chat_models.read().await.keys().cloned());
        names.extend(self.evaluate_models.read().await.keys().cloned());
        names
    }

    /// Native reranker, else the adapter for the path in `args.path`. Under
    /// [`RerankPath::Auto`], a model with a native decisions API (such as
    /// `gpt-6-luna`) reranks via decisions, and any other model via chat; each
    /// falls back to the other path when it has no handler for the first.
    async fn resolve(
        &self,
        name: &str,
        args: &RerankTableFuncArgs,
    ) -> DataFusionResult<Arc<dyn Rerank>> {
        if let Some(rr) = self.rerankers.read().await.get(name) {
            if args.path != RerankPath::Auto {
                return Err(DataFusionError::Plan(format!(
                    "{RERANK_UDTF_NAME}: model '{name}' is a native reranker; 'via' and 'prompt_template' apply only to decision and chat models."
                )));
            }
            return Ok(Arc::clone(rr));
        }
        let capabilities = self.capabilities.read().await;
        let chat_models = self.chat_models.read().await;
        let evaluate_models = self.evaluate_models.read().await;

        let build = |via: RerankVia| -> Result<Arc<dyn Rerank>, Refusal> {
            match via {
                RerankVia::Chat => {
                    let chat = require(&capabilities, &*chat_models, name, Capability::Chat)?;
                    let mut adapter = LlmRerank::new(name, chat);
                    if let Some(strategy) = args.strategy {
                        adapter = adapter.with_strategy(strategy);
                    }
                    if let RerankPath::Chat {
                        prompt_template: Some(tpl),
                    } = &args.path
                    {
                        adapter = adapter.with_prompt_template(Some(tpl.clone()));
                    }
                    Ok(Arc::new(adapter) as Arc<dyn Rerank>)
                }
                RerankVia::Decisions => {
                    let evaluator: Arc<dyn Evaluate> = require(
                        &capabilities,
                        &*evaluate_models,
                        name,
                        Capability::Decisions,
                    )?;
                    let mut adapter = EvaluateRerank::new(name, evaluator);
                    if let Some(strategy) = args.strategy {
                        adapter = adapter.with_strategy(strategy);
                    }
                    Ok(Arc::new(adapter) as Arc<dyn Rerank>)
                }
            }
        };

        let native_decisions = capabilities
            .get(name)
            .and_then(ModelCapabilities::decisions)
            == Some(DecisionsBackend::Native);
        let (first, fallback) = match &args.path {
            RerankPath::Auto if native_decisions => (RerankVia::Decisions, Some(RerankVia::Chat)),
            RerankPath::Auto => (RerankVia::Chat, Some(RerankVia::Decisions)),
            RerankPath::Chat { .. } => (RerankVia::Chat, None),
            RerankPath::Decisions => (RerankVia::Decisions, None),
        };
        match build(first) {
            Ok(reranker) => Ok(reranker),
            Err(refusal) => match fallback.map(build) {
                Some(Ok(reranker)) => Ok(reranker),
                _ => Err(refusal_error(name, first, &refusal)),
            },
        }
    }
}

/// The plan error for a model with no handler for the `via` path.
fn refusal_error(name: &str, via: RerankVia, refusal: &Refusal) -> DataFusionError {
    DataFusionError::Plan(match refusal {
        Refusal::NotFound => format!(
            "{RERANK_UDTF_NAME}: model '{name}' not found in rerankers, chat models, or evaluation models."
        ),
        Refusal::Unavailable => format!(
            "{RERANK_UDTF_NAME}: model '{name}' cannot rerank via {via} because it is not ready. Check the model's status."
        ),
        Refusal::Unsupported(_) => match via {
            RerankVia::Chat => format!(
                "{RERANK_UDTF_NAME}: model '{name}' has no chat completions, so it cannot rerank via chat or use 'prompt_template'. Remove 'via' and 'prompt_template' to rerank via decisions."
            ),
            RerankVia::Decisions => format!(
                "{RERANK_UDTF_NAME}: model '{name}' cannot answer decisions, so it cannot rerank via decisions."
            ),
        },
    })
}

/// The UDTF scaffold. Analogous to [`VectorSearchTableFunc`] — holds a weak
/// reference to the [`QueryEngine`] instance plus the model stores needed to
/// resolve the requested reranker at scan time.
#[derive(Clone)]
pub struct RerankTableFunc {
    df: Weak<dyn QueryEngine>,
    df_ptr: u64,
    models: RerankModelStores,
}

impl std::fmt::Debug for RerankTableFunc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RerankTableFunc")
            .field("df_ptr", &self.df_ptr)
            .finish_non_exhaustive()
    }
}

impl PartialEq for RerankTableFunc {
    fn eq(&self, other: &Self) -> bool {
        self.df_ptr == other.df_ptr
    }
}

impl Eq for RerankTableFunc {}

impl std::hash::Hash for RerankTableFunc {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.df_ptr.hash(state);
    }
}

impl RerankTableFunc {
    #[must_use]
    pub fn new(df: Weak<dyn QueryEngine>, models: RerankModelStores) -> Self {
        let df_ptr = df.as_ptr().addr() as u64;
        Self { df, df_ptr, models }
    }

    fn scalar_invocation_error<T>() -> DataFusionResult<T> {
        exec_err!("{RERANK_UDTF_NAME} does not support scalar invocation.")
    }
}

impl TableFunctionImpl for RerankTableFunc {
    /// A model scores the rows, so two calls can order them differently.
    fn volatility(&self) -> Volatility {
        Volatility::Volatile
    }

    /// Reranks once for each row of a `LATERAL` input whose arguments read its columns, as in
    /// `rerank(docs, query => q.term, ...)`. A nested search call takes literal arguments only.
    /// A row with a NULL argument gives no rows.
    fn bind_with_input(
        &self,
        args: datafusion::catalog::TableFunctionArgs,
        input: &datafusion::common::DFSchema,
    ) -> datafusion::common::Result<
        Option<datafusion::physical_plan::table_function::TableFunctionBinding>,
    > {
        runtime_datafusion_udfs::lateral::bind_per_row(
            RERANK_UDTF_NAME,
            Arc::new(self.clone()),
            &args,
            input,
            runtime_datafusion_udfs::lateral::NullRows::Skip,
        )
    }

    #[expect(deprecated)] // DF54: TableFunctionImpl::call deferred (needs Session); see follow-up
    fn call(&self, args: &[Expr]) -> DataFusionResult<Arc<dyn TableProvider>> {
        let parsed = RerankTableFuncArgs::from_udtf_args(args)?;

        let df = self.df.upgrade().ok_or_else(|| {
            DataFusionError::Plan(format!(
                "{RERANK_UDTF_NAME}: DataFusion instance has been dropped."
            ))
        })?;

        // Resolve the input to a concrete TableProvider. For nested UDTFs,
        // delegate to the session's table-function registry — exactly how
        // `rrf` composes its children, so any future search UDTF is picked up
        // for free.
        let input_is_nested = matches!(&parsed.input, RerankInput::NestedUdtf(_));
        let input_provider: Arc<dyn TableProvider> = match &parsed.input {
            RerankInput::NestedUdtf(sf) => df
                .session_context()
                .table_function(sf.func.name())
                .and_then(|udtf| udtf.create_table_provider(&sf.args))?,
            RerankInput::Table(tbl) => df.get_table_sync(tbl).ok_or_else(|| {
                DataFusionError::Plan(format!("{RERANK_UDTF_NAME}: table '{tbl}' does not exist."))
            })?,
        };

        Ok(Arc::new(RerankUDTFProvider {
            args: parsed,
            input: input_provider,
            input_is_nested,
            models: self.models.clone(),
        }))
    }
}

/// Scalar stub so `rerank(...)` can nest inside other UDTFs (same trick
/// `vector_search`/`text_search`/`rrf` use for their scalar projection).
impl ScalarUDFImpl for RerankTableFunc {
    fn name(&self) -> &str {
        RERANK_UDTF_NAME
    }
    fn signature(&self) -> &Signature {
        &RERANK_SIGNATURE
    }
    fn documentation(&self) -> Option<&Documentation> {
        Some(&*RERANK_DOCUMENTATION)
    }
    fn return_type(&self, _arg_types: &[DataType]) -> DataFusionResult<DataType> {
        Self::scalar_invocation_error()
    }
    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DataFusionResult<ColumnarValue> {
        Self::scalar_invocation_error()
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> DataFusionResult<Vec<DataType>> {
        Ok(arg_types.to_vec())
    }
}

/// Materialization provider: scans the input, calls the reranker, and returns
/// an in-memory table sorted by `rerank_score DESC`. Materialization is the
/// right boundary for reranking — callers have already narrowed candidates
/// with a recall stage, and rerankers need to see the full candidate set
/// (listwise) or issue one call per candidate (pointwise).
pub struct RerankUDTFProvider {
    args: RerankTableFuncArgs,
    input: Arc<dyn TableProvider>,
    /// True when `args.input` was a nested search UDTF (`vector_search`,
    /// `text_search`, `rrf`). The UDTF already caps its own output via its
    /// `limit` argument, so we let it decide the candidate pool size rather
    /// than pushing the rerank's `limit` (which is an *output* cap) into the
    /// inner scan. Bare-table inputs have no such cap, so we apply
    /// `DEFAULT_MAX_CANDIDATES` defensively.
    input_is_nested: bool,
    models: RerankModelStores,
}

impl std::fmt::Debug for RerankUDTFProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RerankUDTFProvider")
            .field("args", &self.args)
            .finish_non_exhaustive()
    }
}

impl RerankUDTFProvider {
    /// Build the output schema: input schema, minus `_score` / `_fused_score`
    /// (they'd be confusing alongside `rerank_score`), plus `rerank_score`.
    fn output_schema(input: &SchemaRef) -> SchemaRef {
        let mut fields: Vec<Field> = input
            .fields()
            .iter()
            .filter(|f| f.name() != "_score" && f.name() != RRF_FUSED_SCORE_COLUMN_NAME)
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new(RERANK_SCORE_COLUMN, DataType::Float32, false));
        Arc::new(Schema::new(fields))
    }

    /// Build projection expressions that keep only the columns `RerankExec`
    /// needs: the document column plus any caller-projected output columns
    /// (excluding `rerank_score`, which is computed later).
    fn rerank_projection_exprs(
        projection: &[usize],
        document: &str,
        output_schema: &SchemaRef,
        available: &datafusion::common::DFSchema,
    ) -> Vec<Expr> {
        let mut needed: HashSet<&str> = HashSet::new();
        needed.insert(document);
        for &idx in projection {
            let name = output_schema.field(idx).name();
            if name != RERANK_SCORE_COLUMN {
                needed.insert(name.as_str());
            }
        }
        available
            .fields()
            .iter()
            .filter(|f| needed.contains(f.name().as_str()))
            .map(|f| Expr::Column(Column::new_unqualified(f.name().clone())))
            .collect()
    }

    /// Pick the reranker model to use: the named one, or the only one registered.
    async fn resolve_reranker(&self) -> DataFusionResult<Arc<dyn Rerank>> {
        let name = if let Some(name) = &self.args.model {
            name.clone()
        } else {
            let mut names = self.models.names().await.into_iter();
            match (names.next(), names.next()) {
                (Some(only), None) => only,
                (None, _) => {
                    return Err(DataFusionError::Plan(format!(
                        "{RERANK_UDTF_NAME}: no rerankers, chat models, or evaluation models configured. Add one to your Spicepod and reference it via `model => '<name>'`."
                    )));
                }
                (Some(_), Some(_)) => {
                    return Err(DataFusionError::Plan(format!(
                        "{RERANK_UDTF_NAME}: multiple models configured. Specify which with `model => '<name>'`."
                    )));
                }
            }
        };
        self.models.resolve(&name, &self.args).await
    }

    /// Extract the configured document column from a record batch. Returns a
    /// vector aligned with the batch rows — `None` for NULL cells so the
    /// caller can skip them in the reranker call and preserve NULL semantics
    /// instead of silently turning NULL into `""`.
    ///
    /// Chunked/list-typed columns aren't supported: the nested search UDTF
    /// handles chunking internally, so by the time results reach `rerank` the
    /// document column is scalar.
    fn extract_documents(
        batch: &RecordBatch,
        document_col: &str,
    ) -> DataFusionResult<Vec<Option<String>>> {
        let idx = batch.schema().index_of(document_col).map_err(|_| {
            DataFusionError::Plan(format!(
                "{RERANK_UDTF_NAME}: document column '{document_col}' not found in input schema. Available columns: {}.",
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
        })?;
        let col = batch.column(idx);
        if let Some(strings) = col.as_any().downcast_ref::<StringArray>() {
            return Ok((0..strings.len())
                .map(|i| {
                    if strings.is_null(i) {
                        None
                    } else {
                        Some(strings.value(i).to_string())
                    }
                })
                .collect());
        }
        if let Some(strings) = col.as_any().downcast_ref::<LargeStringArray>() {
            return Ok((0..strings.len())
                .map(|i| {
                    if strings.is_null(i) {
                        None
                    } else {
                        Some(strings.value(i).to_string())
                    }
                })
                .collect());
        }
        Err(DataFusionError::Plan(format!(
            "{RERANK_UDTF_NAME}: document column '{document_col}' must be Utf8 or LargeUtf8, got {:?}.",
            col.data_type()
        )))
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl TableProvider for RerankUDTFProvider {
    fn schema(&self) -> SchemaRef {
        Self::output_schema(&self.input.schema())
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    /// The scan takes no offset, so an `OFFSET` stays above it.
    fn supports_skip_pushdown(&self) -> bool {
        false
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        // `rerank_score` is computed by the reranker and cannot be pushed
        // down. All other filters reference base columns that exist in the
        // inner provider's schema — we apply them via `LogicalPlanBuilder`
        // in `scan()`, so DataFusion's optimizer will push them into the
        // inner provider or add a FilterExec internally as needed.
        Ok(filters
            .iter()
            .map(|f| {
                let refs_computed = f
                    .column_refs()
                    .iter()
                    .any(|c| c.name() == RERANK_SCORE_COLUMN);

                if refs_computed {
                    TableProviderFilterPushDown::Unsupported
                } else {
                    TableProviderFilterPushDown::Exact
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let query = self.args.query.clone().ok_or_else(|| {
            DataFusionError::Plan(format!(
                "{RERANK_UDTF_NAME}: query string is required. Either pass a nested search UDTF (e.g. vector_search/text_search/rrf) whose query we can auto-propagate, or set `query => '<text>'` explicitly."
            ))
        })?;

        let reranker = self.resolve_reranker().await?;

        let full_output_schema = self.schema();

        // Wrap in a LogicalPlan so DataFusion's optimizer can push filters
        // into the provider and add a FilterExec for unsupported ones.
        let source = Arc::new(DefaultTableSource::new(Arc::clone(&self.input)));
        let mut builder = LogicalPlanBuilder::scan("__rerank_candidates", source, None)?;

        if let Some(f) = filters.iter().cloned().reduce(Expr::and) {
            builder = builder.filter(f)?;
        }

        // Cap the candidate pool for bare-table inputs. Nested search UDTFs
        // manage their own candidate pool via their `limit =>` argument.
        if !self.input_is_nested {
            builder = builder.limit(0, Some(DEFAULT_MAX_CANDIDATES))?;
        }

        // Project to only the columns RerankExec needs: the document column
        // plus any output columns the caller requested. The optimizer will
        // automatically include filter columns in the scan.
        if let Some(proj) = projection {
            let exprs = Self::rerank_projection_exprs(
                proj,
                &self.args.document,
                &full_output_schema,
                builder.schema().as_ref(),
            );
            builder = builder.project(exprs)?;
        }

        let logical_plan = builder.build()?;
        let input_plan = state.create_physical_plan(&logical_plan).await?;

        // Use the actual physical plan's schema — may be reduced by projection
        // pushdown. Compute output schema from the reduced input so RerankExec's
        // output matches what it actually produces.
        let actual_input_schema = input_plan.schema();
        let output_schema = Self::output_schema(&actual_input_schema);

        // Effective output limit: the smaller of the rerank `limit =>` arg and
        // DataFusion's pushed-down LIMIT. Either may be None (= unlimited).
        let effective_limit = match (self.args.limit, limit) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (some, None) | (None, some) => some,
        };

        let rerank_exec: Arc<dyn ExecutionPlan> = Arc::new(RerankExec::new(
            input_plan,
            Arc::clone(&output_schema),
            actual_input_schema,
            query,
            self.args.document.clone(),
            reranker,
            effective_limit,
            self.input_is_nested,
        ));

        // Remap projection indices from the full output schema to the reduced
        // output schema. DataFusion passes indices based on `self.schema()`
        // (the full output), but RerankExec now produces a subset.
        if let Some(proj) = projection {
            let proj_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = proj
                .iter()
                .map(|&idx| {
                    let name = full_output_schema.field(idx).name().clone();
                    let reduced_idx = output_schema
                        .index_of(&name)
                        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                    Ok((
                        Arc::new(PhysicalColumn::new(&name, reduced_idx)) as Arc<dyn PhysicalExpr>,
                        name,
                    ))
                })
                .collect::<DataFusionResult<Vec<_>>>()?;
            return Ok(Arc::new(ProjectionExec::try_new(proj_exprs, rerank_exec)?));
        }

        Ok(rerank_exec)
    }

    fn constraints(&self) -> Option<&datafusion::common::Constraints> {
        None
    }

    fn get_table_definition(&self) -> Option<&str> {
        None
    }

    fn get_logical_plan(
        &self,
    ) -> Option<std::borrow::Cow<'_, datafusion::logical_expr::LogicalPlan>> {
        None
    }

    fn get_column_default(&self, _column: &str) -> Option<&Expr> {
        None
    }

    async fn scan_with_args<'a>(
        &self,
        state: &dyn datafusion::catalog::Session,
        args: datafusion::catalog::ScanArgs<'a>,
    ) -> DataFusionResult<datafusion::catalog::ScanResult> {
        let filters = args.filters().unwrap_or(&[]);
        let projection = args.projection();
        let limit = args.limit();
        let plan = self.scan(state, projection, filters, limit).await?;
        Ok(datafusion::catalog::ScanResult::new(plan))
    }

    fn statistics(&self) -> Option<datafusion::common::Statistics> {
        None
    }

    async fn insert_into(
        &self,
        _state: &dyn datafusion::catalog::Session,
        _input: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        _insert_op: datafusion::logical_expr::dml::InsertOp,
    ) -> DataFusionResult<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        Err(DataFusionError::NotImplemented(
            "RerankUDTFProvider does not support insert_into".to_string(),
        ))
    }

    async fn delete_from(
        &self,
        _state: &dyn datafusion::catalog::Session,
        _filters: Vec<Expr>,
    ) -> DataFusionResult<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        Err(DataFusionError::NotImplemented(
            "RerankUDTFProvider does not support delete_from".to_string(),
        ))
    }

    async fn update(
        &self,
        _state: &dyn datafusion::catalog::Session,
        _assignments: Vec<(String, Expr)>,
        _filters: Vec<Expr>,
    ) -> DataFusionResult<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        Err(DataFusionError::NotImplemented(
            "RerankUDTFProvider does not support update".to_string(),
        ))
    }

    async fn truncate(
        &self,
        _state: &dyn datafusion::catalog::Session,
    ) -> DataFusionResult<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        Err(DataFusionError::NotImplemented(
            "RerankUDTFProvider does not support truncate".to_string(),
        ))
    }

    async fn merge_into(
        &self,
        _state: &dyn datafusion::catalog::Session,
        _source: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        _merge_schema: datafusion::common::DFSchemaRef,
        _on: Expr,
        _clauses: Vec<datafusion::logical_expr::dml::MergeIntoClause>,
    ) -> DataFusionResult<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        Err(DataFusionError::NotImplemented(
            "RerankUDTFProvider does not support merge_into".to_string(),
        ))
    }
}

// ---------------------------------------------------------------------------
// RerankExec — deferred physical plan
// ---------------------------------------------------------------------------

/// Physical execution node that defers reranker API calls to `execute()` time.
///
/// At plan time (`TableProvider::scan`) only the *input* plan is built and
/// optimized; the actual data materialization + reranker invocation happens
/// when the query engine calls `execute()`. This makes `EXPLAIN` instant and
/// allows `DataFusion`'s optimizer to push filters/limits into the inner plan.
struct RerankExec {
    /// Optimized child plan that produces the candidate rows.
    input: Arc<dyn ExecutionPlan>,
    /// Output schema (base columns minus `_score`/`_fused_score`, plus `rerank_score`).
    output_schema: SchemaRef,
    /// Schema of the raw input (before column dropping).
    input_schema: SchemaRef,
    /// The query string passed to the reranker.
    query: String,
    /// Column name containing the document text to score.
    document: String,
    /// Resolved reranker model.
    reranker: Arc<dyn Rerank>,
    /// User-supplied output limit (caps output after sorting by `rerank_score`).
    rerank_limit: Option<usize>,
    /// Whether the input is a nested search UDTF (affects defensive cap).
    input_is_nested: bool,
    /// Cached plan properties.
    properties: Arc<PlanProperties>,
}

impl RerankExec {
    #[expect(clippy::too_many_arguments)]
    fn new(
        input: Arc<dyn ExecutionPlan>,
        output_schema: SchemaRef,
        input_schema: SchemaRef,
        query: String,
        document: String,
        reranker: Arc<dyn Rerank>,
        rerank_limit: Option<usize>,
        input_is_nested: bool,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            datafusion::physical_expr::Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            input,
            output_schema,
            input_schema,
            query,
            document,
            reranker,
            rerank_limit,
            input_is_nested,
            properties,
        }
    }
}

impl std::fmt::Debug for RerankExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RerankExec")
            .field("query", &self.query)
            .field("document", &self.document)
            .field("rerank_limit", &self.rerank_limit)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for RerankExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                let model = self.reranker.model_name().unwrap_or("unknown");
                write!(
                    f,
                    "RerankExec: model={model}, document={}, limit={:?}",
                    self.document, self.rerank_limit,
                )
            }
        }
    }
}

impl ExecutionPlan for RerankExec {
    fn name(&self) -> &'static str {
        "RerankExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(format!(
                "RerankExec expected 1 child, got {}",
                children.len()
            )));
        }
        Ok(Arc::new(Self::new(
            Arc::clone(&children[0]),
            Arc::clone(&self.output_schema),
            Arc::clone(&self.input_schema),
            self.query.clone(),
            self.document.clone(),
            Arc::clone(&self.reranker),
            self.rerank_limit,
            self.input_is_nested,
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Execution(format!(
                "RerankExec only supports 1 partition, got partition {partition}"
            )));
        }
        let input = Arc::clone(&self.input);
        let output_schema = Arc::clone(&self.output_schema);
        let input_schema = Arc::clone(&self.input_schema);
        let query = self.query.clone();
        let document = self.document.clone();
        let reranker = Arc::clone(&self.reranker);
        let rerank_limit = self.rerank_limit;
        let input_is_nested = self.input_is_nested;
        let model_name = self.reranker.model_name().unwrap_or("unknown").to_string();

        let stream = futures::stream::once(async move {
            // 1. Execute the child plan and collect candidate batches.
            tracing::debug!(document = %document, "RerankExec: collecting candidate batches..");
            let child_stream = datafusion::physical_plan::execute_stream(input, context)?;
            let mut batches: Vec<RecordBatch> = child_stream.try_collect().await?;

            // Defensive hard cap on materialized candidates.
            let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
            if !input_is_nested && total > DEFAULT_MAX_CANDIDATES {
                batches = truncate_batches(batches, DEFAULT_MAX_CANDIDATES);
            }

            tracing::debug!(candidates = total, document = %document, "RerankExec: collected candidate batches");

            // Start the task_history span after candidate collection so `execution_duration_ms` measures only
            // the reranker work (extract docs → API call → sort), not the child plan execution which has its own traces.
            let span = tracing::span!(target: "task_history", tracing::Level::INFO, "rerank", input = %query);
            async {
            tracing::info!(target: "task_history", model = %model_name, document = %document, candidates = total, "labels");

            // 2. Concatenate into a single batch for the reranker.
            let concatenated = if batches.is_empty() {
                RecordBatch::new_empty(Arc::clone(&input_schema))
            } else {
                arrow::compute::concat_batches(&input_schema, batches.iter())
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
            };

            // 3. Extract document texts, skipping NULLs.
            let docs_opt = RerankUDTFProvider::extract_documents(&concatenated, &document)?;
            let (non_null_indices, non_null_docs): (Vec<usize>, Vec<String>) = docs_opt
                .iter()
                .enumerate()
                .filter_map(|(i, d)| d.as_ref().map(|s| (i, s.clone())))
                .unzip();

            // 4. Call the reranker.
            tracing::debug!(
                non_null = non_null_docs.len(),
                "RerankExec: calling reranker"
            );
            let non_null_scores = if non_null_docs.is_empty() {
                Vec::new()
            } else {
                reranker
                    .rerank(&query, &non_null_docs)
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
            };

            tracing::debug!(
                scores = non_null_scores.len(),
                "RerankExec: reranker returned candidate scores"
            );

            if non_null_scores.len() != non_null_docs.len() {
                return Err(DataFusionError::Execution(format!(
                    "{RERANK_UDTF_NAME}: reranker returned {} scores for {} documents.",
                    non_null_scores.len(),
                    non_null_docs.len()
                )));
            }

            // 5. Scatter scores. NULL rows keep `NEG_INFINITY` so they always
            // sort below every scored document, even when a reranker
            // (e.g. a cross-encoder) returns negative relevance scores.
            let mut scores = vec![f32::NEG_INFINITY; docs_opt.len()];
            for (idx, score) in non_null_indices.iter().zip(non_null_scores.iter()) {
                scores[*idx] = *score;
            }

            // 6. Build output batch: drop _score/_fused_score, append rerank_score.
            let keep_cols: Vec<usize> = input_schema
                .fields()
                .iter()
                .enumerate()
                .filter_map(|(i, f)| {
                    if f.name() == "_score" || f.name() == RRF_FUSED_SCORE_COLUMN_NAME {
                        None
                    } else {
                        Some(i)
                    }
                })
                .collect();
            let mut columns: Vec<ArrayRef> = keep_cols
                .iter()
                .map(|&i| Arc::clone(concatenated.column(i)))
                .collect();
            columns.push(Arc::new(Float32Array::from(scores)) as ArrayRef);

            let unsorted = RecordBatch::try_new(Arc::clone(&output_schema), columns)?;

            // 7. Sort by rerank_score DESC, apply output limit.
            sort_by_rerank_score_desc(&unsorted, rerank_limit)
                .inspect(|batch| {
                    tracing::info!(target: "task_history", rows_produced = batch.num_rows(), "labels");
                    let preview = batch.slice(0, batch.num_rows().min(3));
                    let captured_output = search::aggregation::write_to_json_string(&[preview]).unwrap_or_default();
                    tracing::info!(target: "task_history", captured_output = %captured_output);
                })
                .inspect_err(|e| {
                    tracing::error!(target: "task_history", "{e}");
                })
            }.instrument(span).await
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.output_schema),
            stream,
        )))
    }
}

/// Keep only the first `limit` rows across a sequence of batches. Drops
/// whole batches once the budget is exhausted, and slices the last partial
/// batch. Used as a defensive hard cap when the input provider doesn't honor
/// a pushed-down scan limit.
fn truncate_batches(batches: Vec<RecordBatch>, limit: usize) -> Vec<RecordBatch> {
    let mut remaining = limit;
    let mut out = Vec::with_capacity(batches.len());
    for batch in batches {
        if remaining == 0 {
            break;
        }
        let n = batch.num_rows();
        if n <= remaining {
            remaining -= n;
            out.push(batch);
        } else {
            out.push(batch.slice(0, remaining));
            remaining = 0;
        }
    }
    out
}

fn sort_by_rerank_score_desc(
    batch: &RecordBatch,
    limit: Option<usize>,
) -> DataFusionResult<RecordBatch> {
    use arrow::compute::{SortOptions, sort_to_indices, take};

    let score_idx = batch
        .schema()
        .index_of(RERANK_SCORE_COLUMN)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

    let indices = sort_to_indices(
        batch.column(score_idx),
        Some(SortOptions {
            descending: true,
            nulls_first: false,
        }),
        limit,
    )
    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

    let sorted_columns: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(|c| {
            take(c, &indices, None).map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
        })
        .collect::<DataFusionResult<Vec<_>>>()?;

    RecordBatch::try_new(batch.schema(), sorted_columns)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rrf;
    use arrow::array::{Float32Array, StringArray};
    use arrow::util::pretty::pretty_format_batches;
    use async_trait::async_trait;
    use datafusion::catalog::TableProvider;
    use datafusion::common::TableReference;
    use datafusion::logical_expr::expr::FieldMetadata;
    use datafusion::logical_expr::{Volatility, create_udf};
    use datafusion::prelude::SessionContext;
    use runtime_query_engine::query_engine::QueryEngine;
    use runtime_request_context::{Protocol, RequestContext};
    use std::collections::BTreeMap;
    use std::sync::Arc;

    /// A test-specific `QueryEngine` that wraps both a `SessionContext` and a `HashMap` of tables.
    /// Supports both sync and async table lookups.
    struct TestQueryEngine {
        ctx: Arc<SessionContext>,
        tables: std::sync::Arc<
            std::sync::RwLock<std::collections::HashMap<String, Arc<dyn TableProvider>>>,
        >,
    }

    impl std::fmt::Debug for TestQueryEngine {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("TestQueryEngine")
                .field("tables", &"<tables>")
                .finish_non_exhaustive()
        }
    }

    impl TestQueryEngine {
        fn new(ctx: Arc<SessionContext>) -> Self {
            Self {
                ctx,
                tables: std::sync::Arc::new(std::sync::RwLock::new(
                    std::collections::HashMap::new(),
                )),
            }
        }

        fn register_table(&self, name: &str, provider: Arc<dyn TableProvider>) {
            self.tables
                .write()
                .expect("lock not poisoned")
                .insert(name.to_string(), provider);
        }
    }

    #[async_trait]
    impl QueryEngine for TestQueryEngine {
        fn session_context(&self) -> &Arc<SessionContext> {
            &self.ctx
        }

        async fn get_table(&self, table_ref: &TableReference) -> Option<Arc<dyn TableProvider>> {
            // First try the HashMap
            let table_name = table_ref.table();
            if let Some(provider) = self
                .tables
                .read()
                .expect("lock not poisoned")
                .get(table_name)
            {
                return Some(Arc::clone(provider));
            }
            // Fall back to SessionContext
            self.ctx.table_provider(table_ref.clone()).await.ok()
        }

        fn get_table_sync(&self, table_ref: &TableReference) -> Option<Arc<dyn TableProvider>> {
            // Try the HashMap first (synchronous)
            let table_name = table_ref.table();
            self.tables
                .read()
                .expect("lock not poisoned")
                .get(table_name)
                .map(Arc::clone)
        }

        fn table_exists(&self, table_ref: &TableReference) -> bool {
            let table_name = table_ref.table();
            self.tables
                .read()
                .expect("lock not poisoned")
                .contains_key(table_name)
                || self.ctx.table_exist(table_ref.clone()).unwrap_or(false)
        }

        async fn get_arrow_schema(
            &self,
            table_ref: TableReference,
        ) -> runtime_query_engine::query_engine::Result<arrow_schema::Schema> {
            Ok(self
                .get_table(&table_ref)
                .await
                .ok_or_else(|| runtime_query_engine::query_engine::Error::GetSchema {
                    table_ref: table_ref.to_string(),
                    source: datafusion::error::DataFusionError::Plan(format!(
                        "Table '{table_ref}' not found"
                    )),
                })?
                .schema()
                .as_ref()
                .clone())
        }

        fn get_user_table_names(&self) -> Vec<TableReference> {
            let mut names: Vec<TableReference> = self
                .tables
                .read()
                .expect("lock not poisoned")
                .keys()
                .map(|name: &String| TableReference::bare(name.clone()))
                .collect();
            // Also get names from SessionContext
            if let Some(default_catalog) = self.ctx.catalog_names().first()
                && let Some(catalog) = self.ctx.catalog(default_catalog)
            {
                for schema_name in catalog.schema_names() {
                    if let Some(schema) = catalog.schema(&schema_name) {
                        for table_name in schema.table_names() {
                            names.push(TableReference::bare(table_name));
                        }
                    }
                }
            }
            names
        }

        async fn execute_query(
            &self,
            _request: runtime_query_engine::query_engine::QueryRequest,
        ) -> runtime_query_engine::query_engine::Result<
            datafusion::execution::SendableRecordBatchStream,
        > {
            unimplemented!("execute_query not needed for rerank tests")
        }

        fn get_public_table_names(
            &self,
        ) -> runtime_query_engine::query_engine::Result<Vec<String>> {
            Ok(vec![])
        }

        fn is_writable(&self, _table_ref: &TableReference) -> bool {
            false
        }

        fn is_path_catalog_writable(&self, _table_ref: &TableReference) -> bool {
            false
        }

        async fn execute_plan(
            &self,
            _plan: datafusion::logical_expr::LogicalPlan,
        ) -> runtime_query_engine::query_engine::Result<
            datafusion::execution::SendableRecordBatchStream,
        > {
            unimplemented!("execute_plan not needed for rerank tests")
        }

        async fn write_data(
            &self,
            _table_ref: &TableReference,
            _schema: std::sync::Arc<arrow_schema::Schema>,
            _data: Vec<arrow::record_batch::RecordBatch>,
            _update_type: runtime_query_engine::query_engine::UpdateType,
        ) -> runtime_query_engine::query_engine::Result<()> {
            unimplemented!("write_data not needed for rerank tests")
        }
    }

    fn lit_utf8(s: &str) -> Expr {
        Expr::Literal(ScalarValue::Utf8(Some(s.to_string())), None)
    }

    fn named_lit_utf8(name: &str, value: &str) -> Expr {
        let meta = FieldMetadata::new(BTreeMap::from([(
            "spice.parameter_name".to_string(),
            name.to_string(),
        )]));
        Expr::Literal(ScalarValue::Utf8(Some(value.to_string())), Some(meta))
    }

    fn stub_udf(name: &str) -> Arc<datafusion::logical_expr::ScalarUDF> {
        Arc::new(create_udf(
            name,
            vec![],
            DataType::Utf8,
            Volatility::Stable,
            Arc::new(|_| Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some("x".into()))))),
        ))
    }

    fn vector_search_call(query: &str) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            stub_udf(VECTOR_SEARCH_UDTF_NAME),
            vec![
                Expr::Column(Column::new_unqualified("docs")),
                lit_utf8(query),
            ],
        ))
    }

    fn text_search_call(query: &str) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            stub_udf(TEXT_SEARCH_UDTF_NAME),
            vec![
                Expr::Column(Column::new_unqualified("docs")),
                lit_utf8(query),
            ],
        ))
    }

    fn rrf_call(children: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(stub_udf(RRF_UDF_NAME), children))
    }

    #[test]
    fn extract_query_from_vector_search() {
        let q = extract_query_literal(&vector_search_call("ocelots"));
        assert_eq!(q.as_deref(), Some("ocelots"));
    }

    #[test]
    fn extract_query_from_text_search() {
        let q = extract_query_literal(&text_search_call("ferrets"));
        assert_eq!(q.as_deref(), Some("ferrets"));
    }

    #[test]
    fn extract_query_from_rrf_uses_first_child() {
        let q = extract_query_literal(&rrf_call(vec![
            vector_search_call("badgers"),
            text_search_call("badgers"),
        ]));
        assert_eq!(q.as_deref(), Some("badgers"));
    }

    #[test]
    fn extract_query_skips_named_args_in_vector_search() {
        // vector_search(docs, distance_metric => 'l2', 'pangolins')
        // — named arg lands at index 1 in the raw arg list, but the query
        // is still the Utf8 literal at the 2nd positional slot.
        let named = named_lit_utf8("distance_metric", "l2");
        let expr = Expr::ScalarFunction(ScalarFunction::new_udf(
            stub_udf(VECTOR_SEARCH_UDTF_NAME),
            vec![
                Expr::Column(Column::new_unqualified("docs")),
                named,
                lit_utf8("pangolins"),
            ],
        ));
        assert_eq!(extract_query_literal(&expr).as_deref(), Some("pangolins"));
    }

    #[test]
    fn extract_query_returns_none_for_non_search_call() {
        let unknown = Expr::ScalarFunction(ScalarFunction::new_udf(
            stub_udf("some_other_fn"),
            vec![lit_utf8("x")],
        ));
        assert_eq!(extract_query_literal(&unknown), None);
    }

    #[test]
    fn extract_query_returns_none_for_column_ref() {
        let col = Expr::Column(Column::new_unqualified("docs"));
        assert_eq!(extract_query_literal(&col), None);
    }

    #[test]
    fn parse_args_rejects_non_string_named_args() {
        // `model => 5` or `query => k` that did not plan to a string must
        // fail, not silently fall back to the default model or auto query.
        for key in [
            "model",
            "query",
            "strategy",
            "via",
            "prompt_template",
            "document",
        ] {
            let meta = FieldMetadata::new(BTreeMap::from([(
                "spice.parameter_name".to_string(),
                key.to_string(),
            )]));
            let mut args = vec![
                vector_search_call("q"),
                Expr::Literal(ScalarValue::Int64(Some(5)), Some(meta)),
            ];
            if key != "document" {
                args.push(named_lit_utf8("document", "content"));
            }
            let err = RerankTableFuncArgs::from_udtf_args(&args)
                .expect_err("non-string named arg should be rejected");
            assert!(
                err.to_string()
                    .contains(&format!("'{key}' must be a string literal or identifier")),
                "unexpected error for {key}: {err}"
            );
        }
    }

    #[test]
    fn parse_args_requires_document() {
        let args = vec![vector_search_call("q"), named_lit_utf8("model", "my_model")];
        let err =
            RerankTableFuncArgs::from_udtf_args(&args).expect_err("must require document column");
        assert!(err.to_string().contains("'document =>"));
    }

    #[test]
    fn parse_args_auto_propagates_query() {
        let args = vec![
            vector_search_call("llamas"),
            named_lit_utf8("document", "content"),
            named_lit_utf8("model", "my_model"),
        ];
        let parsed = RerankTableFuncArgs::from_udtf_args(&args).expect("parse ok");
        assert_eq!(parsed.query.as_deref(), Some("llamas"));
        assert_eq!(parsed.model.as_deref(), Some("my_model"));
        assert_eq!(parsed.document, "content");
    }

    #[test]
    fn parse_args_explicit_query_overrides_auto() {
        let args = vec![
            vector_search_call("auto_query"),
            named_lit_utf8("document", "content"),
            named_lit_utf8("query", "explicit_query"),
        ];
        let parsed = RerankTableFuncArgs::from_udtf_args(&args).expect("parse ok");
        assert_eq!(parsed.query.as_deref(), Some("explicit_query"));
    }

    #[test]
    fn parse_args_bare_table_needs_explicit_query_at_scan() {
        // A bare Column is a valid input, but `query` stays None until
        // explicitly provided. Scan-time enforcement is where the error
        // surfaces; parse-time just records what we have.
        let args = vec![
            Expr::Column(Column::new_unqualified("tickets")),
            named_lit_utf8("document", "body"),
        ];
        let parsed = RerankTableFuncArgs::from_udtf_args(&args).expect("parse ok");
        assert!(matches!(parsed.input, RerankInput::Table(_)));
        assert_eq!(parsed.query, None);
    }

    #[test]
    fn parse_args_parses_strategy() {
        let args = vec![
            vector_search_call("q"),
            named_lit_utf8("document", "content"),
            named_lit_utf8("strategy", "pointwise"),
        ];
        let parsed = RerankTableFuncArgs::from_udtf_args(&args).expect("parse ok");
        assert_eq!(parsed.strategy, Some(LlmStrategy::Pointwise));
    }

    fn parse_path(extra: &[(&str, &str)]) -> DataFusionResult<RerankPath> {
        let mut args = vec![
            vector_search_call("q"),
            named_lit_utf8("document", "content"),
        ];
        args.extend(extra.iter().map(|(k, v)| named_lit_utf8(k, v)));
        RerankTableFuncArgs::from_udtf_args(&args).map(|parsed| parsed.path)
    }

    #[test]
    fn parse_args_path_defaults_to_auto() {
        assert_eq!(parse_path(&[]).expect("parse ok"), RerankPath::Auto);
    }

    #[test]
    fn parse_args_parses_via() {
        assert_eq!(
            parse_path(&[("via", "chat")]).expect("parse ok"),
            RerankPath::Chat {
                prompt_template: None
            }
        );
        assert_eq!(
            parse_path(&[("via", "Decisions")]).expect("parse ok"),
            RerankPath::Decisions
        );
        parse_path(&[("via", "cross_encoder")]).expect_err("unknown via must error");
    }

    /// Only the chat path uses a prompt template, so a template selects it.
    #[test]
    fn parse_args_prompt_template_implies_chat() {
        let template = Some("Q: {query} D: {documents}".to_string());
        assert_eq!(
            parse_path(&[("prompt_template", "Q: {query} D: {documents}")]).expect("parse ok"),
            RerankPath::Chat {
                prompt_template: template.clone()
            }
        );
        assert_eq!(
            parse_path(&[
                ("via", "chat"),
                ("prompt_template", "Q: {query} D: {documents}")
            ])
            .expect("parse ok"),
            RerankPath::Chat {
                prompt_template: template
            }
        );
    }

    #[test]
    fn parse_args_rejects_prompt_template_via_decisions() {
        let err = parse_path(&[("via", "decisions"), ("prompt_template", "{query}")])
            .expect_err("a template cannot apply to decisions");
        assert!(err.to_string().contains("prompt_template"), "{err}");
    }

    #[test]
    fn parse_args_parses_limit() {
        let meta = FieldMetadata::new(BTreeMap::from([(
            "spice.parameter_name".to_string(),
            "limit".to_string(),
        )]));
        let args = vec![
            vector_search_call("q"),
            named_lit_utf8("document", "content"),
            Expr::Literal(ScalarValue::UInt64(Some(10)), Some(meta)),
        ];
        let parsed = RerankTableFuncArgs::from_udtf_args(&args).expect("parse ok");
        assert_eq!(parsed.limit, Some(10));
    }

    #[test]
    fn output_schema_drops_score_columns_and_adds_rerank_score() {
        let input_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("content", DataType::Utf8, false),
            Field::new("_score", DataType::Float32, true),
            // RRF emits its fused score as `_fused_score` (see
            // `RRF_FUSED_SCORE_COLUMN_NAME`); the UDTF must drop it alongside
            // `_score` so downstream rows only see `rerank_score`.
            Field::new(RRF_FUSED_SCORE_COLUMN_NAME, DataType::Float64, true),
        ]));
        let out = RerankUDTFProvider::output_schema(&input_schema);
        let names: Vec<&str> = out.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["id", "content", RERANK_SCORE_COLUMN]);
    }

    #[test]
    fn sort_by_rerank_score_orders_desc_and_applies_limit() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new(RERANK_SCORE_COLUMN, DataType::Float32, false),
        ]));
        let ids = Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef;
        let scores = Arc::new(Float32Array::from(vec![0.1, 0.9, 0.5])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![ids, scores]).expect("batch");

        let sorted = sort_by_rerank_score_desc(&batch, Some(2)).expect("sort");
        assert_eq!(sorted.num_rows(), 2);
        let id_col = sorted
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("strings");
        assert_eq!(id_col.value(0), "b");
        assert_eq!(id_col.value(1), "c");
    }

    #[test]
    fn parse_args_rejects_extra_positional_args() {
        // `rerank(vs, 'not_named', document => 'content')` — the second
        // positional looks like a typoed/forgotten `=>`; silently dropping it
        // would produce misleading output. Fail fast.
        let args = vec![
            vector_search_call("q"),
            lit_utf8("not_named"),
            named_lit_utf8("document", "content"),
        ];
        let err = RerankTableFuncArgs::from_udtf_args(&args)
            .expect_err("extra positional arg should be rejected");
        assert!(
            err.to_string()
                .contains("only accepts one positional argument"),
            "got: {err}"
        );
    }

    #[test]
    fn extract_query_handles_make_array() {
        // `vector_search(docs, make_array('a', 'b'))` — multi-query path;
        // auto-propagation should pick the first string.
        use datafusion::functions_nested::make_array::make_array_udf;
        let make_array = make_array_udf();
        let multi_query = Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::clone(&make_array),
            vec![lit_utf8("red"), lit_utf8("round")],
        ));
        let expr = Expr::ScalarFunction(ScalarFunction::new_udf(
            stub_udf(VECTOR_SEARCH_UDTF_NAME),
            vec![Expr::Column(Column::new_unqualified("docs")), multi_query],
        ));
        assert_eq!(extract_query_literal(&expr).as_deref(), Some("red"));
    }

    #[test]
    fn extract_query_handles_list_literal() {
        // SQL `ARRAY['a', 'b']` parses as ScalarValue::List.
        use arrow::datatypes::DataType as ArrowDataType;
        let scalars = vec![
            ScalarValue::Utf8(Some("climate".to_string())),
            ScalarValue::Utf8(Some("economy".to_string())),
        ];
        let arr = ScalarValue::new_list_nullable(&scalars, &ArrowDataType::Utf8);
        let multi_query = Expr::Literal(ScalarValue::List(arr), None);
        let expr = Expr::ScalarFunction(ScalarFunction::new_udf(
            stub_udf(VECTOR_SEARCH_UDTF_NAME),
            vec![Expr::Column(Column::new_unqualified("docs")), multi_query],
        ));
        assert_eq!(extract_query_literal(&expr).as_deref(), Some("climate"));
    }

    #[test]
    fn extract_documents_preserves_nulls() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "content",
            DataType::Utf8,
            true,
        )]));
        let col = Arc::new(StringArray::from(vec![Some("hello"), None, Some("world")])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![col]).expect("batch");
        let docs = RerankUDTFProvider::extract_documents(&batch, "content").expect("extract");
        assert_eq!(docs.len(), 3);
        assert_eq!(docs[0].as_deref(), Some("hello"));
        assert!(
            docs[1].is_none(),
            "NULL row must stay None, not become an empty string"
        );
        assert_eq!(docs[2].as_deref(), Some("world"));
    }

    #[test]
    fn truncate_batches_caps_at_limit() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("x", DataType::Utf8, false)]));
        let batch = |vals: &[&str]| -> RecordBatch {
            let col = Arc::new(StringArray::from(vals.to_vec())) as ArrayRef;
            RecordBatch::try_new(Arc::clone(&schema), vec![col]).expect("batch")
        };

        // Two 3-row batches, cap at 4 rows → first batch fully, second sliced
        // to one row, total 4.
        let out = truncate_batches(vec![batch(&["a", "b", "c"]), batch(&["d", "e", "f"])], 4);
        let total: usize = out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 4);
        assert_eq!(out[0].num_rows(), 3);
        assert_eq!(out[1].num_rows(), 1);

        // Cap at 0 → no batches returned.
        let none = truncate_batches(vec![batch(&["a"])], 0);
        assert_eq!(none, [] as [RecordBatch; 0]);

        // Cap ≥ total → all batches returned unchanged.
        let all = truncate_batches(vec![batch(&["a"]), batch(&["b"])], 10);
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].num_rows(), 1);
        assert_eq!(all[1].num_rows(), 1);
    }

    #[test]
    fn null_rows_sort_below_negative_scores() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new(RERANK_SCORE_COLUMN, DataType::Float32, false),
        ]));
        let ids = Arc::new(StringArray::from(vec![
            "valid_neg",
            "null_row",
            "valid_pos",
        ])) as ArrayRef;
        let scores = Arc::new(Float32Array::from(vec![-0.5, f32::NEG_INFINITY, 0.3])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![ids, scores]).expect("batch");

        let sorted = sort_by_rerank_score_desc(&batch, None).expect("sort");
        let id_col = sorted
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("strings");
        assert_eq!(id_col.value(0), "valid_pos");
        assert_eq!(id_col.value(1), "valid_neg");
        assert_eq!(
            id_col.value(2),
            "null_row",
            "NULL rows must sort last even with negative reranker scores"
        );
    }

    /// Deterministic reranker for tests. Returns pre-configured scores in order, sliced to `documents.len()`.
    #[derive(Debug)]
    struct MockRerank {
        scores: Vec<f32>,
    }

    #[async_trait]
    impl llms::rerank::Rerank for MockRerank {
        async fn rerank(
            &self,
            _query: &str,
            documents: &[String],
        ) -> llms::rerank::Result<Vec<f32>> {
            Ok(self.scores[..documents.len()].to_vec())
        }

        fn model_name(&self) -> Option<&str> {
            Some("mock_reranker")
        }
    }

    fn make_rerank_session() -> (Arc<SessionContext>, RerankModelStores, Arc<TestQueryEngine>) {
        // Use PostgreSQL dialect so that `name => value` named args in UDTF
        // calls are parsed as `FunctionArg::ExprNamed`, which is the variant
        // handled by the Spice DataFusion fork's UDTF relation planner. The
        // default GenericDialect produces `FunctionArg::Named` instead, which
        // hits the unhandled fallback and returns a plan error.
        let mut config = datafusion::prelude::SessionConfig::new();
        config.options_mut().sql_parser.dialect = datafusion::common::config::Dialect::PostgreSQL;
        // Pin target_partitions so EXPLAIN snapshots are deterministic across
        // machines. Without this it defaults to num_cpus, making the
        // `RepartitionExec: RoundRobinBatch(N)` count vary by runner core count
        // and flake the `filter_pushdown_explain` snapshot in CI.
        config.options_mut().execution.target_partitions = 3;
        let ctx = Arc::new(SessionContext::new_with_config(config));
        ctx.state().config_mut().set_extension(Arc::new(
            RequestContext::builder(Protocol::Internal).build(),
        ));

        // Register RRF
        ctx.register_udf(rrf::ReciprocalRankFusion::from_ctx(&ctx).into());
        ctx.register_udtf(
            rrf::RRF_UDF_NAME,
            Arc::new(rrf::ReciprocalRankFusion::from_ctx(&ctx)),
        );

        let models = RerankModelStores {
            rerankers: Arc::new(RwLock::new(HashMap::new())),
            chat_models: Arc::new(RwLock::new(HashMap::new())),
            evaluate_models: Arc::new(RwLock::new(HashMap::new())),
            capabilities: Arc::new(RwLock::new(HashMap::new())),
        };

        // Register rerank UDTF. Use our TestQueryEngine which supports both sync and async
        // table lookups.
        let test_engine = Arc::new(TestQueryEngine::new(Arc::clone(&ctx)));
        let weak_ctx: std::sync::Weak<dyn QueryEngine> =
            Arc::downgrade(&(Arc::clone(&test_engine) as Arc<dyn QueryEngine>));

        ctx.register_udf(
            RerankTableFunc::new(std::sync::Weak::clone(&weak_ctx), models.clone()).into(),
        );
        ctx.register_udtf(
            RERANK_UDTF_NAME,
            Arc::new(RerankTableFunc::new(weak_ctx, models.clone())),
        );

        (ctx, models, test_engine)
    }

    /// Register a small test table and insert a mock reranker.
    async fn setup_test_table(
        ctx: &SessionContext,
        rerankers: &Arc<RwLock<llms::rerank::RerankerModelStore>>,
        scores: Vec<f32>,
    ) -> DataFusionResult<()> {
        ctx.sql(
            "CREATE TABLE test_docs AS SELECT * FROM (VALUES
                (1, 'great battery life and performance', 'electronics'),
                (2, 'terrible battery drains fast', 'electronics'),
                (3, 'amazing screen quality', 'displays'),
                (4, 'average product nothing special', 'general'),
                (5, 'best purchase ever made', 'general')
            ) AS t(id, content, category)",
        )
        .await?;

        let mock: Arc<dyn llms::rerank::Rerank> = Arc::new(MockRerank { scores });
        rerankers
            .write()
            .await
            .insert("mock_reranker".to_string(), mock);

        Ok(())
    }

    macro_rules! execute_query {
        ($ctx:expr, $sql:expr) => {{
            let df = $ctx.sql($sql).await.expect("query must parse");
            df.collect().await
        }};
    }

    async fn query_snapshot(ctx: &SessionContext, sql: &str) -> String {
        let batches = execute_query!(ctx, sql).expect("query must succeed");
        pretty_format_batches(&batches)
            .expect("format query result")
            .to_string()
    }

    async fn explain_query_snapshot(ctx: &SessionContext, sql: &str) -> String {
        query_snapshot(ctx, &format!("EXPLAIN {sql}")).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_bare_table_ordering_and_limit() -> DataFusionResult<()> {
        let (ctx, models, test_engine) = make_rerank_session();
        setup_test_table(&ctx, &models.rerankers, vec![0.1, 0.9, 0.5, 0.3, 0.7]).await?;

        // Register the table with TestQueryEngine for sync lookups
        if let Ok(provider) = ctx.table_provider(TableReference::bare("test_docs")).await {
            test_engine.register_table("test_docs", provider);
        }

        let sql = "SELECT id, rerank_score FROM rerank(test_docs, document => 'content', query => 'battery', model => 'mock_reranker', limit => 3)";

        insta::assert_snapshot!(
            "bare_table_explain",
            explain_query_snapshot(&ctx, sql).await
        );
        insta::assert_snapshot!("bare_table_result", query_snapshot(&ctx, sql).await);

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_filter_pushdown_reduces_candidates() -> DataFusionResult<()> {
        let (ctx, models, test_engine) = make_rerank_session();
        // 5 scores but only 2 rows match category='electronics' (ids 1,2).
        // MockRerank returns scores in positional order of the filtered input.
        setup_test_table(&ctx, &models.rerankers, vec![0.4, 0.8, 0.0, 0.0, 0.0]).await?;

        // Register the table with TestQueryEngine for sync lookups
        if let Ok(provider) = ctx.table_provider(TableReference::bare("test_docs")).await {
            test_engine.register_table("test_docs", provider);
        }

        let sql = "SELECT id, rerank_score FROM rerank(test_docs, document => 'content', query => 'battery', model => 'mock_reranker') WHERE category = 'electronics'";

        insta::assert_snapshot!(
            "filter_pushdown_explain",
            explain_query_snapshot(&ctx, sql).await
        );
        insta::assert_snapshot!("filter_pushdown_result", query_snapshot(&ctx, sql).await);

        Ok(())
    }

    /// Evaluation model that scores each document from a fixed document → score
    /// table, and counts the requests it receives. A `noul` question gets the score;
    /// a `choice` question over document ids gets the scores normalized to sum to 1,
    /// which keeps the same order.
    #[derive(Debug, Default)]
    struct MockEvaluate {
        requests: std::sync::atomic::AtomicUsize,
    }

    impl MockEvaluate {
        fn score(document: &str) -> f64 {
            match document {
                "great battery life and performance" => 0.9,
                "best purchase ever made" => 0.5,
                "average product nothing special" => 0.3,
                "terrible battery drains fast" => 0.2,
                _ => 0.1,
            }
        }
    }

    #[async_trait]
    impl Evaluate for MockEvaluate {
        async fn evaluate(
            &self,
            request: llms::evaluate::EvaluateRequest,
        ) -> llms::evaluate::Result<llms::evaluate::EvaluateResponse> {
            use llms::evaluate::{Answer, Question};

            self.requests
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let llms::evaluate::EvaluateState::Object(state) = &request.state else {
                panic!("rerank sends an object state");
            };
            // Pointwise sends `document` with a noul; listwise sends `documents` keyed by
            // the options of one choice.
            let answers = request
                .questions
                .iter()
                .map(|(id, question)| {
                    let answer = if let Question::Choice { criteria, .. } = question {
                        let documents = state.get("documents").expect("listwise documents");
                        let scores: std::collections::BTreeMap<String, f64> = criteria
                            .keys()
                            .map(|option| {
                                let document = documents[option.as_str()]
                                    .as_str()
                                    .expect("a document for each option");
                                (option.clone(), Self::score(document))
                            })
                            .collect();
                        let total: f64 = scores.values().sum();
                        let probabilities: std::collections::BTreeMap<String, f64> = scores
                            .into_iter()
                            .map(|(option, score)| (option, score / total))
                            .collect();
                        let choice = probabilities
                            .iter()
                            .max_by(|a, b| a.1.total_cmp(b.1))
                            .map(|(option, _)| option.clone())
                            .expect("at least one option");
                        Answer::Choice {
                            choice,
                            probabilities,
                            confidence: 0.5,
                        }
                    } else {
                        let document = state
                            .get("document")
                            .and_then(serde_json::Value::as_str)
                            .expect("a pointwise document");
                        Answer::Noul {
                            noul: Self::score(document),
                        }
                    };
                    (id.clone(), answer)
                })
                .collect();
            Ok(llms::evaluate::EvaluateResponse {
                model: "mock".into(),
                answers,
                usage: None,
            })
        }

        async fn health(&self) -> llms::evaluate::Result<()> {
            Ok(())
        }
    }

    /// Reranks `test_docs` with the evaluation model `jev`, passing `strategy_arg`
    /// verbatim. Returns the ids in output order and the number of model requests.
    async fn rerank_with_evaluate_model(strategy_arg: &str) -> (Vec<i64>, usize) {
        let (ctx, models, test_engine) = make_rerank_session();
        setup_test_table(&ctx, &models.rerankers, vec![])
            .await
            .expect("test table");
        if let Ok(provider) = ctx.table_provider(TableReference::bare("test_docs")).await {
            test_engine.register_table("test_docs", provider);
        }
        let mock = Arc::new(MockEvaluate::default());
        models
            .evaluate_models
            .write()
            .await
            .insert("jev".to_string(), Arc::clone(&mock) as Arc<dyn Evaluate>);

        let sql = format!(
            "SELECT id FROM rerank(test_docs, document => 'content', query => 'battery', model => 'jev'{strategy_arg})"
        );
        let batches = execute_query!(ctx, &sql).expect("query must succeed");
        let ids = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .expect("int64 ids")
                    .values()
                    .to_vec()
            })
            .collect();
        (ids, mock.requests.load(std::sync::atomic::Ordering::SeqCst))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_evaluate_model_listwise_sends_one_request() {
        let (ids, requests) = rerank_with_evaluate_model(", strategy => 'listwise'").await;
        assert_eq!(ids, vec![1, 5, 4, 2, 3]);
        assert_eq!(requests, 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_evaluate_model_pointwise_sends_one_request_per_row() {
        let (ids, requests) = rerank_with_evaluate_model(", strategy => 'pointwise'").await;
        assert_eq!(ids, vec![1, 5, 4, 2, 3]);
        assert_eq!(requests, 5);
    }

    /// Without `strategy =>`, an evaluation model reranks pointwise.
    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_evaluate_model_defaults_to_pointwise() {
        let (ids, requests) = rerank_with_evaluate_model("").await;
        assert_eq!(ids, vec![1, 5, 4, 2, 3]);
        assert_eq!(requests, 5);
    }

    /// Chat model that answers a listwise rerank prompt with `1 - score` from
    /// [`MockEvaluate`], so the two paths order rows differently. Records the prompts.
    #[derive(Debug, Default)]
    struct MockChat {
        prompts: std::sync::Mutex<Vec<String>>,
    }

    impl MockChat {
        const DOCUMENTS: [&str; 5] = [
            "great battery life and performance",
            "terrible battery drains fast",
            "amazing screen quality",
            "average product nothing special",
            "best purchase ever made",
        ];

        fn requests(&self) -> usize {
            self.prompts.lock().expect("prompts lock").len()
        }

        /// Finds each document as `N. <document>` in the prompt and scores it by id.
        fn listwise_answer(prompt: &str) -> String {
            let entries: Vec<String> = Self::DOCUMENTS
                .iter()
                .filter_map(|document| {
                    let at = prompt.find(&format!(". {document}"))?;
                    let id: String = prompt[..at]
                        .chars()
                        .rev()
                        .take_while(char::is_ascii_digit)
                        .collect::<String>()
                        .chars()
                        .rev()
                        .collect();
                    let score = 1.0 - MockEvaluate::score(document);
                    Some(format!(r#"{{"id":{id},"score":{score}}}"#))
                })
                .collect();
            format!("[{}]", entries.join(","))
        }
    }

    #[async_trait]
    impl Chat for MockChat {
        fn as_sql(&self) -> Option<&dyn llms::chat::nsql::SqlGeneration> {
            None
        }

        async fn run(&self, prompt: String) -> llms::chat::Result<Option<String>> {
            let answer = Self::listwise_answer(&prompt);
            self.prompts.lock().expect("prompts lock").push(prompt);
            Ok(Some(answer))
        }
    }

    /// Row order when [`MockChat`] scores `test_docs`.
    const CHAT_ORDER: [i64; 5] = [3, 2, 4, 5, 1];
    /// Row order when [`MockEvaluate`] scores `test_docs`.
    const DECISIONS_ORDER: [i64; 5] = [1, 5, 4, 2, 3];

    /// A session with one model named `name`, loaded as the runtime loads `from`:
    /// a chat handler when the provider has chat, and an evaluation handler for
    /// every model that answers decisions (natively or through chat).
    struct ModelFixture {
        ctx: Arc<SessionContext>,
        models: RerankModelStores,
        chat: Arc<MockChat>,
        evaluate: Arc<MockEvaluate>,
        // The rerank UDTF holds the engine weakly; it must outlive each query.
        _engine: Arc<TestQueryEngine>,
    }

    impl ModelFixture {
        async fn new(from: &str, name: &str) -> Self {
            let (ctx, models, test_engine) = make_rerank_session();
            setup_test_table(&ctx, &models.rerankers, vec![0.0; 5])
                .await
                .expect("test table");
            if let Ok(provider) = ctx.table_provider(TableReference::bare("test_docs")).await {
                test_engine.register_table("test_docs", provider);
            }
            // `setup_test_table` registers a native reranker; this fixture tests
            // one model only, so auto-pick can find it.
            models.rerankers.write().await.clear();

            let capabilities =
                ModelCapabilities::of(&spicepod::component::model::Model::new(from, name))
                    .expect("a known provider");
            let chat = Arc::new(MockChat::default());
            let evaluate = Arc::new(MockEvaluate::default());
            if capabilities.has(Capability::Chat) {
                models
                    .chat_models
                    .write()
                    .await
                    .insert(name.to_string(), Arc::clone(&chat) as Arc<dyn Chat>);
            }
            if capabilities.has(Capability::Decisions) {
                models
                    .evaluate_models
                    .write()
                    .await
                    .insert(name.to_string(), Arc::clone(&evaluate) as Arc<dyn Evaluate>);
            }
            models
                .capabilities
                .write()
                .await
                .insert(name.to_string(), capabilities);
            Self {
                ctx,
                models,
                chat,
                evaluate,
                _engine: test_engine,
            }
        }

        /// Runs `rerank(test_docs, ...{args})` and returns the ids in output order.
        async fn rerank(&self, args: &str) -> DataFusionResult<Vec<i64>> {
            let sql = format!(
                "SELECT id FROM rerank(test_docs, document => 'content', query => 'battery'{args})"
            );
            let batches = self.ctx.sql(&sql).await?.collect().await?;
            Ok(batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::Int64Array>()
                        .expect("int64 ids")
                        .values()
                        .to_vec()
                })
                .collect())
        }

        fn requests(&self) -> (usize, usize) {
            (
                self.chat.requests(),
                self.evaluate
                    .requests
                    .load(std::sync::atomic::Ordering::SeqCst),
            )
        }
    }

    /// A model with a native decisions API reranks via decisions (pointwise by
    /// default), although it also has chat.
    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_native_decision_model_uses_decisions() {
        let fixture = ModelFixture::new("openai:gpt-6-luna", "luna").await;
        let ids = fixture.rerank(", model => 'luna'").await.expect("rerank");
        assert_eq!(ids, DECISIONS_ORDER);
        assert_eq!(fixture.requests(), (0, 5));
    }

    /// A chat model answers decisions only through its chat adapter, so it
    /// keeps the chat path (listwise by default).
    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_chat_model_uses_chat() {
        let fixture = ModelFixture::new("openai:gpt-4o-mini", "mini").await;
        let ids = fixture.rerank(", model => 'mini'").await.expect("rerank");
        assert_eq!(ids, CHAT_ORDER);
        assert_eq!(fixture.requests(), (1, 0));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_via_chat_overrides_native_decisions() {
        let fixture = ModelFixture::new("openai:gpt-6-luna", "luna").await;
        let ids = fixture
            .rerank(", model => 'luna', via => 'chat'")
            .await
            .expect("rerank");
        assert_eq!(ids, CHAT_ORDER);
        assert_eq!(fixture.requests(), (1, 0));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_via_decisions_uses_chat_adapter_evaluator() {
        let fixture = ModelFixture::new("openai:gpt-4o-mini", "mini").await;
        let ids = fixture
            .rerank(", model => 'mini', via => 'decisions', strategy => 'listwise'")
            .await
            .expect("rerank");
        assert_eq!(ids, DECISIONS_ORDER);
        assert_eq!(fixture.requests(), (0, 1));
    }

    /// `prompt_template` selects the chat path, the only one that uses it.
    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_prompt_template_selects_chat_for_native_decision_model() {
        let fixture = ModelFixture::new("openai:gpt-6-luna", "luna").await;
        let ids = fixture
            .rerank(", model => 'luna', prompt_template => 'CUSTOM {query} {documents}'")
            .await
            .expect("rerank");
        assert_eq!(ids, CHAT_ORDER);
        assert_eq!(fixture.requests(), (1, 0));
        let prompts = fixture.chat.prompts.lock().expect("prompts lock");
        assert!(prompts[0].starts_with("CUSTOM battery"), "{}", prompts[0]);
    }

    /// A decisions-only model cannot use a prompt template, and says so instead
    /// of ignoring it.
    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_prompt_template_errors_for_decisions_only_model() {
        let fixture = ModelFixture::new("typesafe:jev", "jev").await;
        let err = fixture
            .rerank(", model => 'jev', prompt_template => '{query} {documents}'")
            .await
            .expect_err("jev has no chat");
        assert!(err.to_string().contains("no chat completions"), "{err}");
        assert_eq!(fixture.requests(), (0, 0));
    }

    /// Without `model =>`, the only model is picked, and still reranks via its
    /// native decisions API. It is counted once, although it is in both stores.
    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_auto_pick_counts_a_model_once() {
        let fixture = ModelFixture::new("openai:gpt-6-luna", "luna").await;
        let ids = fixture.rerank("").await.expect("rerank");
        assert_eq!(ids, DECISIONS_ORDER);
        assert_eq!(fixture.requests(), (0, 5));
    }

    /// A native reranker with the same name wins over a decision or chat model,
    /// and rejects the arguments that only those paths use.
    #[tokio::test(flavor = "multi_thread")]
    async fn rerank_native_reranker_is_first() {
        let fixture = ModelFixture::new("openai:gpt-6-luna", "luna").await;
        let native: Arc<dyn llms::rerank::Rerank> = Arc::new(MockRerank {
            scores: vec![0.5, 0.4, 0.3, 0.2, 0.1],
        });
        fixture
            .models
            .rerankers
            .write()
            .await
            .insert("luna".to_string(), native);

        let ids = fixture.rerank(", model => 'luna'").await.expect("rerank");
        assert_eq!(ids, vec![1, 2, 3, 4, 5]);
        assert_eq!(fixture.requests(), (0, 0));

        let err = fixture
            .rerank(", model => 'luna', via => 'chat'")
            .await
            .expect_err("via does not apply to a native reranker");
        assert!(err.to_string().contains("native reranker"), "{err}");
    }
}
