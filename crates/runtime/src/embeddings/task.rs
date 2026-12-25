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

use std::{collections::HashMap, hash::DefaultHasher, sync::Arc, time::Instant};

use async_openai::types::embeddings::{
    CreateEmbeddingRequest, CreateEmbeddingResponse, EmbeddingInput, EncodingFormat,
};
use async_trait::async_trait;
use cache::key::CacheKey;
use chunking::{Chunker, ChunkingConfig};
use llms::embeddings::{Embed, Error as EmbedError, Result as EmbedResult, get_or_infer_size};
use parking_lot::Mutex;
use runtime_request_context::{AsyncMarker, RequestContext};
use tokio::sync::OnceCell;
use tokio_util::task::AbortOnDropHandle;
use tracing::{Instrument, Span};

use super::metrics::{handle_metrics, request_labels, simple_labels};

type InFlightEmbedCell = Arc<OnceCell<std::sync::Arc<Vec<Vec<f32>>>>>;
type InFlightEmbedMap = Arc<Mutex<HashMap<u64, InFlightEmbedCell>>>;

#[derive(Debug)]
pub struct TaskEmbed {
    name: String,
    inner: Arc<dyn Embed>,
    vector_size: i32,
    in_flight_embed_requests: InFlightEmbedMap,
}

impl TaskEmbed {
    pub async fn new(name: &str, inner: Arc<dyn Embed>) -> EmbedResult<Self> {
        let size = get_or_infer_size(&inner).await?;
        Ok(Self {
            name: name.to_string(),
            inner,
            vector_size: size,
            in_flight_embed_requests: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn in_flight_embed_key(&self, input: &EmbeddingInput) -> u64 {
        CacheKey::from((self.name.as_str(), input))
            .as_raw_key(DefaultHasher::new())
            .as_u64()
    }

    async fn embed_with_coalescing(
        &self,
        input: EmbeddingInput,
    ) -> EmbedResult<std::sync::Arc<Vec<Vec<f32>>>> {
        let raw_key = self.in_flight_embed_key(&input);
        let cell: InFlightEmbedCell = {
            let mut in_flight = self.in_flight_embed_requests.lock();
            Arc::clone(
                in_flight
                    .entry(raw_key)
                    .or_insert_with(|| Arc::new(OnceCell::new())),
            )
        };

        let result = cell
            .get_or_try_init(|| request(Arc::clone(&self.inner), input.clone()))
            .await
            .cloned();

        let mut in_flight = self.in_flight_embed_requests.lock();
        if in_flight
            .get(&raw_key)
            .is_some_and(|current| Arc::ptr_eq(current, &cell))
        {
            in_flight.remove(&raw_key);
        }

        result
    }

    /// Runs `request` and records it in the metrics and the task history, where `input_text` is its
    /// input.
    async fn recorded(
        &self,
        num_items: usize,
        input_text: String,
        request: impl Future<Output = EmbedResult<std::sync::Arc<Vec<Vec<f32>>>>>,
    ) -> EmbedResult<std::sync::Arc<Vec<Vec<f32>>>> {
        let request_context = RequestContext::current(AsyncMarker::new().await);
        telemetry::track_text_embedding(&request_context.to_dimensions());

        let start = std::time::Instant::now();
        let span = tracing::span!(target: "task_history", tracing::Level::INFO, "text_embed", input = input_text);

        let result = match request.instrument(span.clone()).await {
            Ok(response) => {
                tracing::info!(target: "task_history", parent: &span, outputs_produced = response.len(), "labels");
                Ok(response)
            }
            Err(e) => {
                tracing::error!(target: "task_history", parent: &span, "{e}");
                Err(e)
            }
        };

        tracing::debug!(
            "Embedded {num_items} records in {duration:?} using {name}",
            duration = start.elapsed(),
            name = self.name
        );

        handle_metrics(
            start.elapsed(),
            result.is_err(),
            &simple_labels(self.name.as_str(), &EncodingFormat::default()),
        );
        result
    }
}

/// Asks `model` to embed `input`, in a task of its own for a model that has no sync path.
///
/// Such a model can limit how many requests run at once. [`Embed::embed_sync`] blocks the thread
/// of the task that calls it, and that task can hold other requests. In a task of its own, each of
/// them still finishes and gives its place to the next.
/// Dropping the returned future cancels the request.
async fn request(
    model: Arc<dyn Embed>,
    input: EmbeddingInput,
) -> EmbedResult<std::sync::Arc<Vec<Vec<f32>>>> {
    if model.supports_sync_embeddings() {
        return model.embed(input).await;
    }
    let task = AbortOnDropHandle::new(RequestContext::spawn_current(
        async move { model.embed(input).await }.instrument(Span::current()),
    ));
    match task.await {
        Ok(result) => result,
        Err(e) => match e.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            // The runtime is shutting down.
            Err(e) => Err(EmbedError::FailedToCreateEmbedding { source: e.into() }),
        },
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl Embed for TaskEmbed {
    async fn embed<'b>(
        &'b self,
        input: EmbeddingInput,
    ) -> EmbedResult<std::sync::Arc<Vec<Vec<f32>>>> {
        self.recorded(
            num_items(&input),
            to_truncated_string(&input),
            self.embed_with_coalescing(input),
        )
        .await
    }

    async fn health<'b>(&'b self) -> EmbedResult<()> {
        self.inner.health().await
    }

    fn model_name(&self) -> Option<&str> {
        Some(self.name.as_str())
    }

    fn embedding_input_cache_key<'a>(&'a self, input: &'a EmbeddingInput) -> Option<CacheKey<'a>> {
        Some((self.name.as_str(), input).into())
    }

    fn size(&self) -> i32 {
        self.vector_size
    }

    fn chunker(&self, cfg: &ChunkingConfig) -> EmbedResult<Arc<dyn Chunker>> {
        self.inner.chunker(cfg)
    }

    fn supports_sync_embeddings(&self) -> bool {
        self.inner.supports_sync_embeddings()
    }

    fn parallelism(&self) -> Option<usize> {
        self.inner.parallelism()
    }

    fn embed_sync(&self, input: EmbeddingInput) -> EmbedResult<std::sync::Arc<Vec<Vec<f32>>>> {
        // A model with a sync path of its own computes in process, and these calls are not recorded.
        if self.inner.supports_sync_embeddings() {
            return self.inner.embed_sync(input);
        }
        // Not coalesced: this blocks its thread, and the request it would wait for may belong to
        // the task it blocks, which then could never finish it.
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(self.recorded(
                num_items(&input),
                to_truncated_string(&input),
                self.inner.embed(input),
            ))
        })
    }

    async fn embed_request<'b>(
        &'b self,
        req: CreateEmbeddingRequest,
    ) -> EmbedResult<std::sync::Arc<CreateEmbeddingResponse>> {
        let request_context = RequestContext::current(AsyncMarker::new().await);
        telemetry::track_text_embedding(&request_context.to_dimensions());

        let start = Instant::now();
        let span = tracing::span!(target: "task_history", tracing::Level::INFO, "text_embed", input = to_truncated_string(&req.input));

        add_request_labels_to_span(&req, &span);
        let metric_labels = request_labels(&req);
        let result = match self.inner.embed_request(req).instrument(span.clone()).await {
            Ok(response) => {
                tracing::info!(target: "task_history", parent: &span, outputs_produced = response.data.len(), "labels");
                Ok(response)
            }
            Err(e) => {
                tracing::error!(target: "task_history", parent: &span, "{e}");
                Err(e)
            }
        };
        handle_metrics(start.elapsed(), result.is_err(), &metric_labels);
        result
    }

    fn cache(
        &self,
    ) -> Option<
        std::sync::Arc<
            dyn cache::CacheProvider<cache::result::embeddings::CachedEmbeddingResult>
                + Send
                + Sync,
        >,
    > {
        self.inner.cache()
    }

    async fn get_cached_embed(
        &self,
        key: CacheKey<'_>,
    ) -> Option<std::sync::Arc<cache::result::embeddings::CachedEmbeddingResult>> {
        self.inner.get_cached_embed(key).await
    }

    async fn put_cached_embed(
        &self,
        key: CacheKey<'_>,
        value: cache::result::embeddings::CachedEmbeddingResult,
    ) {
        self.inner.put_cached_embed(key, value).await;
    }
}

fn num_items(input: &EmbeddingInput) -> usize {
    match input {
        EmbeddingInput::StringArray(arr) => arr.len(),
        EmbeddingInput::ArrayOfIntegerArray(arr) => arr.len(),
        EmbeddingInput::String(_) => 1,
        EmbeddingInput::IntegerArray(arr) => arr.len(),
    }
}

fn add_request_labels_to_span(req: &CreateEmbeddingRequest, span: &Span) {
    let _guard = span.enter();
    tracing::info!(target: "task_history", model = req.model, "labels");

    if let Some(encoding_format) = &req.encoding_format {
        let encoding_format_str = match encoding_format {
            async_openai::types::embeddings::EncodingFormat::Base64 => "base64",
            async_openai::types::embeddings::EncodingFormat::Float => "float",
        };
        tracing::info!(target: "task_history", encoding_format = %encoding_format_str, "labels");
    }
    if let Some(user) = &req.user {
        tracing::info!(target: "task_history", user = %user, "labels");
    }

    if let Some(dims) = req.dimensions {
        tracing::info!(target: "task_history", dimensions = %dims, "labels");
    }
}

#[must_use]
pub fn to_truncated_string(input: &EmbeddingInput) -> String {
    match input {
        EmbeddingInput::String(s) => serde_json::to_string(&s).unwrap_or_default(),
        EmbeddingInput::StringArray(arr) => format_array(arr),
        EmbeddingInput::IntegerArray(arr) => serde_json::to_string(&arr).unwrap_or_default(),
        EmbeddingInput::ArrayOfIntegerArray(arrs) => format_array(arrs),
    }
}

const TRUNCATE_LIMIT: usize = 3;

/// Formats arrays for tracing/logging, showing up to 3 items, followed by `...` if there are more.
fn format_array<T: serde::Serialize>(arr: &[T]) -> String {
    let mut parts = Vec::new();
    for (i, v) in arr.iter().enumerate() {
        if i >= TRUNCATE_LIMIT {
            parts.push("...".to_string());
            break;
        }
        parts.push(serde_json::to_string(v).unwrap_or_default());
    }
    format!("[{}]", parts.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[derive(Debug)]
    struct CountingEmbed {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Embed for CountingEmbed {
        async fn embed(
            &self,
            _input: EmbeddingInput,
        ) -> EmbedResult<std::sync::Arc<Vec<Vec<f32>>>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok(std::sync::Arc::new(vec![vec![1.0, 2.0]]))
        }

        fn size(&self) -> i32 {
            2
        }
    }

    #[test]
    fn test_string() {
        let input = EmbeddingInput::String("hello".into());
        assert_eq!(to_truncated_string(&input), r#""hello""#);
    }

    #[test]
    fn test_string_array_under_limit() {
        let input = EmbeddingInput::StringArray(vec!["a".into(), "b".into(), "c".into()]);
        assert_eq!(to_truncated_string(&input), r#"["a","b","c"]"#);
    }

    #[test]
    fn test_string_array_over_limit() {
        let input =
            EmbeddingInput::StringArray(vec!["a".into(), "b".into(), "c".into(), "d".into()]);
        assert_eq!(to_truncated_string(&input), r#"["a","b","c",...]"#);
    }

    #[test]
    fn test_integer_array_under_limit() {
        let input = EmbeddingInput::IntegerArray(vec![1, 2]);
        assert_eq!(to_truncated_string(&input), "[1,2]");
    }

    #[test]
    fn test_integer_array_over_limit() {
        let input = EmbeddingInput::IntegerArray(vec![1, 2, 3, 4]);
        assert_eq!(to_truncated_string(&input), "[1,2,3,4]");
    }

    #[test]
    fn test_array_of_integer_array_under_limit() {
        let input = EmbeddingInput::ArrayOfIntegerArray(vec![vec![1, 2], vec![3, 4]]);
        assert_eq!(to_truncated_string(&input), "[[1,2],[3,4]]");
    }

    #[test]
    fn test_array_of_integer_array_over_limit() {
        let input = EmbeddingInput::ArrayOfIntegerArray(vec![vec![1], vec![2], vec![3], vec![4]]);
        assert_eq!(to_truncated_string(&input), "[[1],[2],[3],...]");
    }

    #[tokio::test]
    async fn identical_concurrent_embeds_are_coalesced() {
        let calls = Arc::new(AtomicUsize::new(0));
        let task_embed = TaskEmbed::new(
            "test_model",
            Arc::new(CountingEmbed {
                calls: Arc::clone(&calls),
            }),
        )
        .await
        .expect("task embed should initialize");

        let input = EmbeddingInput::String("same query".to_string());
        let (left, right) = tokio::join!(
            task_embed.embed(input.clone()),
            task_embed.embed(input.clone())
        );

        let left = left.expect("left embed should succeed");
        let right = right.expect("right embed should succeed");
        // One upstream call, and the caller that waited on it gets its result
        // too, not an empty or different vector.
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(*left, vec![vec![1.0, 2.0]]);
        assert_eq!(*right, vec![vec![1.0, 2.0]]);

        // Coalescing spans only requests in flight together: once both have
        // finished, the same input goes upstream again instead of being served
        // the earlier result.
        let again = task_embed
            .embed(input)
            .await
            .expect("a later embed should succeed");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(*again, vec![vec![1.0, 2.0]]);
    }

    /// Answers its first request once `release` is notified, and every other one at once.
    #[derive(Debug)]
    struct FirstWaitsEmbed {
        calls: Arc<AtomicUsize>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl Embed for FirstWaitsEmbed {
        async fn embed(
            &self,
            _input: EmbeddingInput,
        ) -> EmbedResult<std::sync::Arc<Vec<Vec<f32>>>> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.release.notified().await;
            }
            Ok(std::sync::Arc::new(vec![vec![1.0, 2.0]]))
        }

        fn size(&self) -> i32 {
            2
        }
    }

    /// Runs `test` on a runtime in a thread of its own, because a blocked call cannot be cancelled,
    /// and fails if it does not finish.
    fn finishes<F>(test: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .expect("a runtime")
                // On the only worker, as a query is, so blocking it must hand the others' work on.
                .block_on(async { tokio::spawn(test).await })
                .expect("the test should not panic");
            let _ = done.send(());
        });
        finished
            .recv_timeout(Duration::from_secs(30))
            .expect("the test should finish without an error or a hang");
    }

    /// `embed_sync` blocks its thread, so it must not wait for a request that only the task it
    /// blocks can finish.
    #[test]
    fn a_sync_embed_does_not_wait_for_its_own_tasks_request() {
        finishes(async {
            let calls = Arc::new(AtomicUsize::new(0));
            let release = Arc::new(tokio::sync::Notify::new());
            let task_embed = TaskEmbed::new(
                "test_model",
                Arc::new(FirstWaitsEmbed {
                    calls: Arc::clone(&calls),
                    release: Arc::clone(&release),
                }),
            )
            .await
            .expect("task embed should initialize");
            let input = EmbeddingInput::String("same query".to_string());

            let mut in_flight = Box::pin(task_embed.embed(input.clone()));
            assert!(futures::poll!(&mut in_flight).is_pending());
            while calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }

            let sync = task_embed.embed_sync(input).expect("sync embed");
            assert_eq!(*sync, vec![vec![1.0, 2.0]]);
            assert_eq!(calls.load(Ordering::SeqCst), 2);

            release.notify_one();
            let first = in_flight.await.expect("the first embed");
            assert_eq!(*first, vec![vec![1.0, 2.0]]);
        });
    }

    /// Runs one request at a time, as a provider with a concurrency limit of one does.
    #[derive(Debug)]
    struct OneAtATimeEmbed {
        permit: tokio::sync::Semaphore,
    }

    #[async_trait]
    impl Embed for OneAtATimeEmbed {
        async fn embed(&self, input: EmbeddingInput) -> EmbedResult<std::sync::Arc<Vec<Vec<f32>>>> {
            let _permit = self.permit.acquire().await.expect("the limit stays open");
            tokio::time::sleep(Duration::from_millis(50)).await;
            let first = matches!(&input, EmbeddingInput::String(text) if text == "first");
            Ok(std::sync::Arc::new(vec![vec![if first {
                1.0
            } else {
                2.0
            }]]))
        }

        fn size(&self) -> i32 {
            1
        }
    }

    /// A request finishes, and gives its place to the next one, while the task that waits for it
    /// is blocked.
    #[test]
    fn a_request_finishes_while_its_task_is_blocked() {
        finishes(async {
            let task_embed = TaskEmbed::new(
                "test_model",
                Arc::new(OneAtATimeEmbed {
                    permit: tokio::sync::Semaphore::new(1),
                }),
            )
            .await
            .expect("task embed should initialize");

            let mut in_flight = Box::pin(task_embed.embed(EmbeddingInput::String("first".into())));
            assert!(futures::poll!(&mut in_flight).is_pending());

            let sync = task_embed
                .embed_sync(EmbeddingInput::String("second".into()))
                .expect("sync embed");
            assert_eq!(*sync, vec![vec![2.0]]);
            let first = in_flight.await.expect("the first embed");
            assert_eq!(*first, vec![vec![1.0]]);
        });
    }
}
