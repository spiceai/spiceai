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

//! Metrics of the requests each feature makes to its state location, of the
//! bytes it reads and writes there, of the conditional writes the store refuses
//! because another writer changed the object first, and of the objects cleanup
//! deletes.

use std::fmt::{Display, Formatter};
use std::ops::Range;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error as ObjectStoreError, GetOptions, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, UploadPart,
};
use object_store_occ::{is_probe_object, refused_as_conflict};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter};
use telemetry::DURATION_MS_HISTOGRAM_BUCKETS;

use crate::StateFeature;

static METRICS: OnceLock<StateStoreMetrics> = OnceLock::new();

/// Creates the state-store instruments from the global meter provider and
/// publishes the counters at zero for every feature an instance always has.
/// Requests made before this runs are not recorded, so call it once the
/// provider is installed.
pub fn init() {
    METRICS
        .get_or_init(|| StateStoreMetrics::new(&opentelemetry::global::meter("state_store")))
        .publish_counters_at_zero();
}

/// Records that cleanup deleted `objects` objects of `feature`'s state.
pub fn record_cleanup_deleted(feature: StateFeature, objects: usize) {
    if let (Some(metrics), Some(label)) = (METRICS.get(), feature.metric_label()) {
        metrics.record_cleanup_deleted(label, objects);
    }
}

/// `store` with its requests counted in the `state_store_*` metrics under `feature`.
///
/// A feature whose counters wait until it is used
/// ([`StateFeature::publishes_counters_when_used`]) publishes them at zero here.
#[must_use]
pub fn metered(store: Arc<dyn ObjectStore>, feature: StateFeature) -> Arc<dyn ObjectStore> {
    if feature.metric_label().is_none() {
        return store;
    }
    match MeteredStore::new(store, feature, Metrics::Global) {
        Ok(metered) => Arc::new(metered),
        Err(store) => store,
    }
}

/// The kind of a request, the `operation` label.
#[derive(Debug, Clone, Copy)]
enum Operation {
    Read,
    ConditionalWrite,
    Write,
    List,
    Delete,
}

impl Operation {
    fn label(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::ConditionalWrite => "conditional_write",
            Self::Write => "write",
            Self::List => "list",
            Self::Delete => "delete",
        }
    }

    fn of_put(mode: &PutMode) -> Self {
        match mode {
            PutMode::Overwrite => Self::Write,
            PutMode::Create | PutMode::Update(_) => Self::ConditionalWrite,
        }
    }
}

#[derive(Debug)]
struct StateStoreMetrics {
    request_duration_ms: Histogram<f64>,
    read_bytes: Counter<u64>,
    write_bytes: Counter<u64>,
    conflicts: Counter<u64>,
    cleanup_deleted: Counter<u64>,
}

impl StateStoreMetrics {
    fn new(meter: &Meter) -> Self {
        Self {
            request_duration_ms: meter
                .f64_histogram("state_store_request_duration_ms")
                .with_description(
                    "Time in milliseconds a feature waited for the state location to answer each request.",
                )
                .with_unit("ms")
                .with_boundaries(DURATION_MS_HISTOGRAM_BUCKETS.to_vec())
                .build(),
            read_bytes: meter
                .u64_counter("state_store_read_bytes_total")
                .with_description(
                    "Object bytes a feature read from the state location.",
                )
                .with_unit("By")
                .build(),
            write_bytes: meter
                .u64_counter("state_store_write_bytes_total")
                .with_description(
                    "Bytes of the objects and multipart upload parts the state location stored for a feature.",
                )
                .with_unit("By")
                .build(),
            conflicts: meter
                .u64_counter("state_store_conflicts_total")
                .with_description(
                    "Conditional writes to the state location that the store refused because another writer created or changed the object first.",
                )
                .build(),
            cleanup_deleted: meter
                .u64_counter("state_store_cleanup_deleted_total")
                .with_description(
                    "Objects that cleanup deleted from the state location because no instance needs them.",
                )
                .build(),
        }
    }

    /// Publishes the counters at zero for every metered feature, except those that
    /// publish them only once they are used.
    fn publish_counters_at_zero(&self) {
        for feature in StateFeature::ALL
            .into_iter()
            .filter(|feature| !feature.publishes_counters_when_used())
        {
            self.publish_feature_counters_at_zero(feature);
        }
    }

    /// Publishes the byte counters at zero for `feature`, and its conflict and
    /// cleanup counters when it has them.
    fn publish_feature_counters_at_zero(&self, feature: StateFeature) {
        let Some(label) = feature.metric_label() else {
            return;
        };
        let labels = feature_labels(label);
        self.read_bytes.add(0, &labels);
        self.write_bytes.add(0, &labels);
        if feature.has_conflict_and_cleanup_counters() {
            self.conflicts.add(0, &labels);
            self.cleanup_deleted.add(0, &labels);
        }
    }

    fn record_read(&self, feature: &'static str, bytes: u64) {
        self.read_bytes.add(bytes, &feature_labels(feature));
    }

    fn record_write(&self, feature: &'static str, bytes: u64) {
        self.write_bytes.add(bytes, &feature_labels(feature));
    }

    fn record_request(&self, feature: &'static str, operation: Operation, started: Instant) {
        self.request_duration_ms.record(
            started.elapsed().as_secs_f64() * 1000.0,
            &[
                KeyValue::new("feature", feature),
                KeyValue::new("operation", operation.label()),
            ],
        );
    }

    fn record_conflict(&self, feature: &'static str) {
        self.conflicts.add(1, &feature_labels(feature));
    }

    fn record_cleanup_deleted(&self, feature: &'static str, objects: usize) {
        self.cleanup_deleted.add(
            u64::try_from(objects).unwrap_or(u64::MAX),
            &feature_labels(feature),
        );
    }
}

fn feature_labels(feature: &'static str) -> [KeyValue; 1] {
    [KeyValue::new("feature", feature)]
}

/// The instruments a [`MeteredStore`] records into.
#[derive(Debug, Clone, Copy)]
enum Metrics {
    /// The instruments [`init`] creates. Nothing is recorded before it runs.
    Global,
    #[cfg(test)]
    Fixed(&'static StateStoreMetrics),
}

impl Metrics {
    fn get(self) -> Option<&'static StateStoreMetrics> {
        match self {
            Self::Global => METRICS.get(),
            #[cfg(test)]
            Self::Fixed(metrics) => Some(metrics),
        }
    }
}

/// One request in flight, recorded by [`Request::finish`].
#[derive(Debug, Clone, Copy)]
struct Request {
    feature: &'static str,
    operation: Operation,
    metrics: Metrics,
    started: Instant,
}

impl Request {
    fn finish(self) {
        if let Some(metrics) = self.metrics.get() {
            metrics.record_request(self.feature, self.operation, self.started);
        }
    }
}

/// A store that measures every request a feature makes to its state location.
/// A request takes until the store answers: a read until the response starts,
/// a list or delete stream until it ends or is dropped, a multipart upload
/// until it completes or aborts.
///
/// It also counts the object bytes the feature reads and writes. A read counts
/// each chunk of its response as the reader takes it, so a response dropped or
/// failed part way counts only the chunks taken before. A read the store answers
/// with a local file counts its whole range when it returns, since the reader
/// reads the file itself. `get_ranges` counts the bytes it returns; a store that
/// reads ranges close together in one request, as S3 does, also transfers the
/// gaps between them, which are not counted. A put counts its payload, and a
/// multipart upload each part, once the store has stored it, so an upload that
/// aborts counts the parts stored before it; a put or part the store refuses or
/// fails counts nothing. A `head`, list, copy or rename moves no object bytes
/// through the feature and counts nothing.
#[derive(Debug)]
struct MeteredStore {
    inner: Arc<dyn ObjectStore>,
    /// The `feature` label.
    feature: &'static str,
    metrics: Metrics,
}

impl MeteredStore {
    /// `inner` measured under `feature`, or `inner` back when the feature has no
    /// metric label.
    fn new(
        inner: Arc<dyn ObjectStore>,
        feature: StateFeature,
        metrics: Metrics,
    ) -> Result<Self, Arc<dyn ObjectStore>> {
        let Some(label) = feature.metric_label() else {
            return Err(inner);
        };
        if feature.publishes_counters_when_used()
            && let Some(metrics) = metrics.get()
        {
            metrics.publish_feature_counters_at_zero(feature);
        }
        Ok(Self {
            inner,
            feature: label,
            metrics,
        })
    }

    fn start(&self, operation: Operation) -> Request {
        Request {
            feature: self.feature,
            operation,
            metrics: self.metrics,
            started: Instant::now(),
        }
    }

    fn timed<T: Send + 'static>(
        &self,
        operation: Operation,
        stream: BoxStream<'static, T>,
    ) -> BoxStream<'static, T> {
        TimedStream {
            inner: stream,
            request: Some(self.start(operation)),
        }
        .boxed()
    }

    /// `result` with its object bytes counted: a stream's chunks as the reader
    /// takes them, a local file's range now.
    fn counted(&self, result: GetResult) -> GetResult {
        let Some(metrics) = self.metrics.get() else {
            return result;
        };
        let GetResult {
            payload,
            meta,
            range,
            attributes,
            extensions,
        } = result;
        let payload = match payload {
            GetResultPayload::Stream(stream) => GetResultPayload::Stream(
                CountedRead {
                    inner: stream,
                    feature: self.feature,
                    metrics,
                }
                .boxed(),
            ),
            GetResultPayload::File(file, path) => {
                metrics.record_read(self.feature, range.end - range.start);
                GetResultPayload::File(file, path)
            }
        };
        GetResult {
            payload,
            meta,
            range,
            attributes,
            extensions,
        }
    }
}

impl Display for MeteredStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl ObjectStore for MeteredStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult, ObjectStoreError> {
        let mode = opts.mode.clone();
        let bytes = payload.content_length() as u64;
        let request = self.start(Operation::of_put(&mode));
        let result = self.inner.put_opts(location, payload, opts).await;
        request.finish();
        if let Some(metrics) = self.metrics.get() {
            match &result {
                Ok(_) => metrics.record_write(self.feature, bytes),
                Err(err) if refused_as_conflict(&mode, err) && !is_probe_object(location) => {
                    metrics.record_conflict(self.feature);
                }
                Err(_) => {}
            }
        }
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>, ObjectStoreError> {
        let request = self.start(Operation::Write);
        match self.inner.put_multipart_opts(location, opts).await {
            Ok(upload) => Ok(Box::new(MeteredUpload {
                inner: upload,
                request: Some(request),
                feature: self.feature,
                metrics: self.metrics,
            })),
            Err(err) => {
                request.finish();
                Err(err)
            }
        }
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> Result<GetResult, ObjectStoreError> {
        let head = options.head;
        let request = self.start(Operation::Read);
        let result = self.inner.get_opts(location, options).await;
        request.finish();
        match result {
            Ok(result) if !head => Ok(self.counted(result)),
            result => result,
        }
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>, ObjectStoreError> {
        let request = self.start(Operation::Read);
        let result = self.inner.get_ranges(location, ranges).await;
        request.finish();
        if let (Ok(ranges), Some(metrics)) = (&result, self.metrics.get()) {
            let bytes = ranges.iter().map(|bytes| bytes.len() as u64).sum();
            metrics.record_read(self.feature, bytes);
        }
        result
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path, ObjectStoreError>>,
    ) -> BoxStream<'static, Result<Path, ObjectStoreError>> {
        self.timed(Operation::Delete, self.inner.delete_stream(locations))
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, Result<ObjectMeta, ObjectStoreError>> {
        self.timed(Operation::List, self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta, ObjectStoreError>> {
        self.timed(Operation::List, self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> Result<ListResult, ObjectStoreError> {
        let request = self.start(Operation::List);
        let result = self.inner.list_with_delimiter(prefix).await;
        request.finish();
        result
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> Result<(), ObjectStoreError> {
        let request = self.start(Operation::Write);
        let result = self.inner.copy_opts(from, to, options).await;
        request.finish();
        result
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> Result<(), ObjectStoreError> {
        let request = self.start(Operation::Write);
        let result = self.inner.rename_opts(from, to, options).await;
        request.finish();
        result
    }
}

/// A stream that records its request once it ends or is dropped.
struct TimedStream<T> {
    inner: BoxStream<'static, T>,
    request: Option<Request>,
}

impl<T> Stream for TimedStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let polled = self.inner.poll_next_unpin(cx);
        if matches!(polled, Poll::Ready(None))
            && let Some(request) = self.request.take()
        {
            request.finish();
        }
        polled
    }
}

impl<T> Drop for TimedStream<T> {
    fn drop(&mut self) {
        if let Some(request) = self.request.take() {
            request.finish();
        }
    }
}

/// A read's response that counts each chunk the reader takes.
struct CountedRead {
    inner: BoxStream<'static, Result<Bytes, ObjectStoreError>>,
    feature: &'static str,
    metrics: &'static StateStoreMetrics,
}

impl Stream for CountedRead {
    type Item = Result<Bytes, ObjectStoreError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = self.inner.poll_next_unpin(cx);
        if let Poll::Ready(Some(Ok(chunk))) = &polled {
            self.metrics.record_read(self.feature, chunk.len() as u64);
        }
        polled
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

/// A multipart upload that counts each part the store stores and records its
/// request once it completes or aborts.
#[derive(Debug)]
struct MeteredUpload {
    inner: Box<dyn MultipartUpload>,
    request: Option<Request>,
    feature: &'static str,
    metrics: Metrics,
}

impl MeteredUpload {
    fn finish(&mut self) {
        if let Some(request) = self.request.take() {
            request.finish();
        }
    }
}

#[async_trait]
impl MultipartUpload for MeteredUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let bytes = data.content_length() as u64;
        let part = self.inner.put_part(data);
        let Some(metrics) = self.metrics.get() else {
            return part;
        };
        let feature = self.feature;
        Box::pin(async move {
            part.await?;
            metrics.record_write(feature, bytes);
            Ok(())
        })
    }

    async fn complete(&mut self) -> Result<PutResult, ObjectStoreError> {
        let result = self.inner.complete().await;
        self.finish();
        result
    }

    async fn abort(&mut self) -> Result<(), ObjectStoreError> {
        let result = self.inner.abort().await;
        self.finish();
        result
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, UpdateVersion};
    use object_store_occ::probe_conditional_writes;
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::SdkMeterProvider;
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
    use opentelemetry_sdk::metrics::reader::MetricReader;
    use telemetry::reader::InitialReader;

    use super::*;

    /// State-store instruments on their own provider, so tests running in
    /// parallel do not share series.
    struct Recorded {
        reader: InitialReader,
        _provider: SdkMeterProvider,
        metrics: &'static StateStoreMetrics,
    }

    impl Recorded {
        fn new() -> Self {
            let reader = InitialReader::new();
            let provider = SdkMeterProvider::builder()
                .with_reader(reader.clone())
                .build();
            let metrics = Box::leak(Box::new(StateStoreMetrics::new(
                &provider.meter("state_store"),
            )));
            Self {
                reader,
                _provider: provider,
                metrics,
            }
        }

        /// [`Recorded::new`] with the counters published at zero, as [`init`] does.
        fn published() -> Self {
            let recorded = Self::new();
            recorded.metrics.publish_counters_at_zero();
            recorded
        }

        fn store(&self, feature: StateFeature) -> MeteredStore {
            self.store_over(Arc::new(InMemory::new()), feature)
        }

        fn store_over(&self, inner: Arc<dyn ObjectStore>, feature: StateFeature) -> MeteredStore {
            MeteredStore::new(inner, feature, Metrics::Fixed(self.metrics))
                .unwrap_or_else(|_| panic!("{feature:?} is a metered feature"))
        }

        fn read_bytes(&self, feature: &str) -> Option<u64> {
            self.series()
                .get(&format!(
                    "state_store_read_bytes_total{{feature={feature}}}"
                ))
                .copied()
        }

        fn write_bytes(&self, feature: &str) -> Option<u64> {
            self.series()
                .get(&format!(
                    "state_store_write_bytes_total{{feature={feature}}}"
                ))
                .copied()
        }

        /// Every series as `name{label=value,...}` to its value: a counter's sum,
        /// or a histogram's sample count.
        fn series(&self) -> BTreeMap<String, u64> {
            let mut collected = ResourceMetrics::default();
            self.reader
                .collect(&mut collected)
                .expect("collect the state-store metrics");
            let mut series = BTreeMap::new();
            for metric in collected
                .scope_metrics()
                .flat_map(opentelemetry_sdk::metrics::data::ScopeMetrics::metrics)
            {
                let name = |attributes: Vec<&KeyValue>| {
                    let mut labels: Vec<String> = attributes
                        .iter()
                        .map(|kv| format!("{}={}", kv.key.as_str(), kv.value.as_str()))
                        .collect();
                    labels.sort();
                    format!("{}{{{}}}", metric.name(), labels.join(","))
                };
                match metric.data() {
                    AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                        for point in sum.data_points() {
                            series.insert(name(point.attributes().collect()), point.value());
                        }
                    }
                    AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
                        for point in histogram.data_points() {
                            series.insert(name(point.attributes().collect()), point.count());
                        }
                    }
                    _ => {}
                }
            }
            series
        }
    }

    fn requests(feature: &str, operation: &str) -> String {
        format!("state_store_request_duration_ms{{feature={feature},operation={operation}}}")
    }

    #[tokio::test]
    async fn cayenne_data_has_requests_but_no_conflict_or_cleanup_series() {
        let recorded = Recorded::published();
        let store = recorded.store(StateFeature::CayenneData);
        store
            .put(
                &Path::from("d/data/t/s/f.vortex"),
                PutPayload::from_static(b"x"),
            )
            .await
            .expect("put a data file");

        let mut expected = BTreeMap::new();
        for feature in [
            "scheduler",
            "rate_control",
            "results_cache_warmup",
            "snapshots",
        ] {
            for counter in [
                "state_store_read_bytes_total",
                "state_store_write_bytes_total",
                "state_store_conflicts_total",
                "state_store_cleanup_deleted_total",
            ] {
                expected.insert(format!("{counter}{{feature={feature}}}"), 0);
            }
        }
        expected.insert(requests("cayenne_data", "write"), 1);
        expected.insert(
            "state_store_read_bytes_total{feature=cayenne_data}".to_string(),
            0,
        );
        expected.insert(
            "state_store_write_bytes_total{feature=cayenne_data}".to_string(),
            1,
        );
        assert_eq!(recorded.series(), expected);
    }

    /// An in-memory store that answers each read with its bytes in chunks of
    /// `chunk` bytes, the response failing after `fail_after` chunks, and fails
    /// every multipart upload part when `fail_parts` is set.
    #[derive(Debug)]
    struct ChunkedStore {
        inner: InMemory,
        chunk: usize,
        fail_after: Option<usize>,
        fail_parts: bool,
    }

    impl ChunkedStore {
        fn new(chunk: usize) -> Self {
            Self {
                inner: InMemory::new(),
                chunk,
                fail_after: None,
                fail_parts: false,
            }
        }
    }

    impl Display for ChunkedStore {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "ChunkedStore({})", self.chunk)
        }
    }

    fn refused(what: &str) -> ObjectStoreError {
        ObjectStoreError::Generic {
            store: "ChunkedStore",
            source: what.to_string().into(),
        }
    }

    #[async_trait]
    impl ObjectStore for ChunkedStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> Result<PutResult, ObjectStoreError> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>, ObjectStoreError> {
            let upload = self.inner.put_multipart_opts(location, opts).await?;
            if self.fail_parts {
                Ok(Box::new(FailingParts(upload)))
            } else {
                Ok(upload)
            }
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> Result<GetResult, ObjectStoreError> {
            let result = self.inner.get_opts(location, options).await?;
            let meta = result.meta.clone();
            let range = result.range.clone();
            let attributes = result.attributes.clone();
            let extensions = result.extensions.clone();
            let bytes = result.bytes().await?;
            let mut chunks: Vec<Result<Bytes, ObjectStoreError>> = (0..bytes.len())
                .step_by(self.chunk)
                .map(|start| Ok(bytes.slice(start..(start + self.chunk).min(bytes.len()))))
                .collect();
            if let Some(fail_after) = self.fail_after {
                chunks.truncate(fail_after);
                chunks.push(Err(refused("the connection was reset")));
            }
            Ok(GetResult {
                payload: GetResultPayload::Stream(futures::stream::iter(chunks).boxed()),
                meta,
                range,
                attributes,
                extensions,
            })
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, Result<Path, ObjectStoreError>>,
        ) -> BoxStream<'static, Result<Path, ObjectStoreError>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, Result<ObjectMeta, ObjectStoreError>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> Result<ListResult, ObjectStoreError> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> Result<(), ObjectStoreError> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[derive(Debug)]
    struct FailingParts(Box<dyn MultipartUpload>);

    #[async_trait]
    impl MultipartUpload for FailingParts {
        fn put_part(&mut self, _data: PutPayload) -> UploadPart {
            Box::pin(futures::future::ready(Err(refused("the part was refused"))))
        }

        async fn complete(&mut self) -> Result<PutResult, ObjectStoreError> {
            self.0.complete().await
        }

        async fn abort(&mut self) -> Result<(), ObjectStoreError> {
            self.0.abort().await
        }
    }

    /// 1,000 bytes, each its offset modulo 251, so a read of the wrong range
    /// returns different bytes.
    fn object_bytes() -> Vec<u8> {
        (0..1000_u32)
            .map(|i| u8::try_from(i % 251).expect("below 251"))
            .collect()
    }

    fn object() -> PutPayload {
        PutPayload::from(object_bytes())
    }

    #[tokio::test]
    async fn each_read_counts_the_bytes_it_returns() {
        let recorded = Recorded::published();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("snapshots/a/b.parquet");
        inner.put(&path, object()).await.expect("put the object");
        let store = recorded.store_over(inner, StateFeature::Snapshots);
        assert_eq!(recorded.read_bytes("snapshots"), Some(0));

        let whole = store.get(&path).await.expect("get").bytes().await;
        assert_eq!(whole.expect("read the object").len(), 1000);
        assert_eq!(recorded.read_bytes("snapshots"), Some(1000));

        let range = store.get_range(&path, 100..350).await.expect("get_range");
        assert_eq!(range, object_bytes()[100..350]);
        assert_eq!(recorded.read_bytes("snapshots"), Some(1250));
        assert_eq!(
            recorded.write_bytes("snapshots"),
            Some(0),
            "reads write nothing"
        );
    }

    #[tokio::test]
    async fn get_ranges_counts_the_bytes_it_returns() {
        let recorded = Recorded::published();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("snapshots/a/b.parquet");
        inner.put(&path, object()).await.expect("put the object");
        let store = recorded.store_over(inner, StateFeature::Snapshots);

        // The last range runs 10 bytes past the end of the 1000-byte object, so
        // the store returns 10 bytes for it, not the 20 asked for.
        let ranges = [0..10, 5..15, 500..600, 990..1010];
        let got = store.get_ranges(&path, &ranges).await.expect("get_ranges");
        let bytes = object_bytes();
        let expected = [
            &bytes[0..10],
            &bytes[5..15],
            &bytes[500..600],
            &bytes[990..],
        ];
        assert_eq!(got.iter().map(AsRef::as_ref).collect::<Vec<_>>(), expected);
        assert_eq!(recorded.read_bytes("snapshots"), Some(10 + 10 + 100 + 10));
    }

    /// The meter passes `get_ranges` to the store, so the caller gets the
    /// store's own answer where stores differ: a range past the end, an empty
    /// range, no ranges for a missing object.
    #[tokio::test]
    async fn get_ranges_answers_as_the_store_does() {
        let recorded = Recorded::published();
        let dir = tempfile::tempdir().expect("create a directory");
        let inner = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(dir.path())
                .expect("open the directory"),
        );
        let path = Path::from("rate-control/pod/origin.json");
        inner.put(&path, object()).await.expect("put the object");
        let store = recorded.store_over(Arc::clone(&inner) as _, StateFeature::RateControl);

        let missing = Path::from("rate-control/pod/missing.json");
        let empty = 5..5;
        let cases: [(&Path, &[Range<u64>]); 5] = [
            (&path, &[0..10, 1010..1020]),
            (&path, &[0..10, 995..1005]),
            (&path, std::slice::from_ref(&empty)),
            (&path, &[]),
            (&missing, &[]),
        ];
        for (location, ranges) in cases {
            let direct = inner.get_ranges(location, ranges).await;
            let metered = store.get_ranges(location, ranges).await;
            let same = match (&direct, &metered) {
                (Ok(direct), Ok(metered)) => direct == metered,
                (Err(direct), Err(metered)) => direct.to_string() == metered.to_string(),
                _ => false,
            };
            assert!(
                same,
                "{location} {ranges:?}: the store answers {direct:?}, the meter {metered:?}"
            );
        }
        assert_eq!(
            recorded.read_bytes("rate_control"),
            Some(0),
            "none of these returns a byte"
        );
    }

    #[tokio::test]
    async fn a_streamed_read_counts_each_chunk_as_the_reader_takes_it() {
        let recorded = Recorded::published();
        let inner = Arc::new(ChunkedStore::new(300));
        let path = Path::from("scheduler/results/chunk.arrow");
        inner.put(&path, object()).await.expect("put the object");
        let store = recorded.store_over(inner, StateFeature::Scheduler);

        let mut stream = store.get(&path).await.expect("get").into_stream();
        assert_eq!(
            recorded.read_bytes("scheduler"),
            Some(0),
            "nothing taken yet"
        );
        let mut taken = Vec::new();
        while let Some(chunk) = stream.try_next().await.expect("read a chunk") {
            taken.push(chunk.len());
            assert_eq!(
                recorded.read_bytes("scheduler"),
                Some(taken.iter().sum::<usize>() as u64)
            );
        }
        assert_eq!(taken, [300, 300, 300, 100]);
    }

    #[tokio::test]
    async fn a_read_dropped_early_counts_only_the_chunks_taken() {
        let recorded = Recorded::published();
        let inner = Arc::new(ChunkedStore::new(300));
        let path = Path::from("scheduler/results/chunk.arrow");
        inner.put(&path, object()).await.expect("put the object");
        let store = recorded.store_over(inner, StateFeature::Scheduler);

        let mut stream = store.get(&path).await.expect("get").into_stream();
        for _ in 0..2 {
            stream.try_next().await.expect("read a chunk");
        }
        drop(stream);
        assert_eq!(recorded.read_bytes("scheduler"), Some(600));
    }

    #[tokio::test]
    async fn a_read_that_fails_part_way_counts_the_chunks_before_the_failure() {
        let recorded = Recorded::published();
        let inner = Arc::new(ChunkedStore {
            fail_after: Some(1),
            ..ChunkedStore::new(300)
        });
        let path = Path::from("scheduler/results/chunk.arrow");
        inner.put(&path, object()).await.expect("put the object");
        let store = recorded.store_over(inner, StateFeature::Scheduler);

        store
            .get(&path)
            .await
            .expect("get")
            .bytes()
            .await
            .expect_err("the response fails after its first chunk");
        assert_eq!(recorded.read_bytes("scheduler"), Some(300));
    }

    /// A local location answers a read with the file, which the reader reads
    /// itself: the read counts the range it returns. It answers a head with the
    /// whole file too, and the head counts nothing.
    #[tokio::test]
    async fn a_local_file_read_counts_its_range() {
        let recorded = Recorded::published();
        let dir = tempfile::tempdir().expect("create a directory");
        let inner = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(dir.path())
                .expect("open the directory"),
        );
        let path = Path::from("rate-control/pod/origin.json");
        inner.put(&path, object()).await.expect("put the object");
        let store = recorded.store_over(inner, StateFeature::RateControl);

        let got = store.get(&path).await.expect("get");
        assert!(matches!(got.payload, GetResultPayload::File(..)));
        assert_eq!(got.bytes().await.expect("read the file").len(), 1000);
        assert_eq!(
            store
                .get_range(&path, 10..20)
                .await
                .expect("get_range")
                .len(),
            10
        );
        let ranges = store
            .get_ranges(&path, &[0..10, 20..30])
            .await
            .expect("get_ranges");
        assert_eq!(
            ranges.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
            [&object_bytes()[0..10], &object_bytes()[20..30]]
        );
        store.head(&path).await.expect("head");
        assert_eq!(recorded.read_bytes("rate_control"), Some(1000 + 10 + 20));
    }

    #[tokio::test]
    async fn a_write_counts_its_payload_once_the_store_stores_it() {
        let recorded = Recorded::published();
        let store = recorded.store(StateFeature::RateControl);
        let path = Path::from("rate-control/pod/origin.json");

        store
            .put_opts(&path, object(), PutMode::Create.into())
            .await
            .expect("create");
        assert_eq!(recorded.write_bytes("rate_control"), Some(1000));
        store
            .put_opts(&path, "refused".into(), PutMode::Create.into())
            .await
            .expect_err("the object exists");
        assert_eq!(
            recorded.write_bytes("rate_control"),
            Some(1000),
            "a refused write stores nothing"
        );
        store.put(&path, "1234567".into()).await.expect("overwrite");
        assert_eq!(recorded.write_bytes("rate_control"), Some(1007));
        store
            .copy(&path, &Path::from("rate-control/pod/copy.json"))
            .await
            .expect("copy");
        assert_eq!(
            recorded.write_bytes("rate_control"),
            Some(1007),
            "a copy sends no bytes"
        );
        assert_eq!(
            recorded.read_bytes("rate_control"),
            Some(0),
            "writes read nothing"
        );
    }

    #[tokio::test]
    async fn a_multipart_upload_counts_each_part_the_store_stores() {
        let recorded = Recorded::published();
        let store = recorded.store(StateFeature::Snapshots);
        let path = Path::from("snapshots/a/b.parquet");

        let mut upload = store.put_multipart(&path).await.expect("start upload");
        upload.put_part(object()).await.expect("first part");
        assert_eq!(recorded.write_bytes("snapshots"), Some(1000));
        let second = upload.put_part("tail".into());
        assert_eq!(
            recorded.write_bytes("snapshots"),
            Some(1000),
            "a part counts once it is stored, not when it is handed over"
        );
        second.await.expect("second part");
        upload.complete().await.expect("complete");
        assert_eq!(recorded.write_bytes("snapshots"), Some(1004));
        assert_eq!(store.head(&path).await.expect("head").size, 1004);

        let failing = recorded.store_over(
            Arc::new(ChunkedStore {
                fail_parts: true,
                ..ChunkedStore::new(1)
            }),
            StateFeature::Snapshots,
        );
        let mut upload = failing.put_multipart(&path).await.expect("start upload");
        upload
            .put_part(object())
            .await
            .expect_err("the store refuses the part");
        upload.abort().await.expect("abort");
        assert_eq!(
            recorded.write_bytes("snapshots"),
            Some(1004),
            "a part the store refuses counts nothing"
        );
    }

    #[tokio::test]
    async fn every_request_is_recorded_by_feature_and_operation() {
        let recorded = Recorded::new();
        let store = recorded.store(StateFeature::Scheduler);
        let path = Path::from("cluster/cluster.json");

        store
            .put_opts(&path, "{}".into(), PutMode::Create.into())
            .await
            .expect("create");
        store.put(&path, "{}".into()).await.expect("overwrite");
        store.get(&path).await.expect("get");
        store.head(&path).await.expect("head");
        let listed: Vec<ObjectMeta> = store.list(None).try_collect().await.expect("list");
        assert_eq!(listed.len(), 1);
        store.list_with_delimiter(None).await.expect("list");
        let mut upload = store
            .put_multipart(&Path::from("cluster/upload.bin"))
            .await
            .expect("start upload");
        upload.put_part("part".into()).await.expect("upload part");
        upload.complete().await.expect("complete upload");
        store.delete(&path).await.expect("delete");

        let series = recorded.series();
        assert_eq!(
            series.get(&requests("scheduler", "conditional_write")),
            Some(&1)
        );
        assert_eq!(series.get(&requests("scheduler", "write")), Some(&2));
        assert_eq!(series.get(&requests("scheduler", "read")), Some(&2));
        assert_eq!(series.get(&requests("scheduler", "list")), Some(&2));
        assert_eq!(series.get(&requests("scheduler", "delete")), Some(&1));
    }

    #[tokio::test]
    async fn a_conditional_write_refused_for_another_writer_counts_one_conflict() {
        let recorded = Recorded::new();
        let store = recorded.store(StateFeature::RateControl);
        let path = Path::from("rate-control/pod/origin.json");
        let conflicts = || {
            recorded
                .series()
                .get("state_store_conflicts_total{feature=rate_control}")
                .copied()
        };

        let first = store
            .put_opts(&path, "1".into(), PutMode::Create.into())
            .await
            .expect("create");
        let read = UpdateVersion::from(first);
        store
            .put_opts(&path, "2".into(), PutMode::Update(read.clone()).into())
            .await
            .expect("update at the version read");
        assert_eq!(conflicts(), None, "writes that land are not conflicts");

        store
            .put_opts(&path, "3".into(), PutMode::Create.into())
            .await
            .expect_err("the object exists");
        assert_eq!(conflicts(), Some(1));
        store
            .put_opts(&path, "4".into(), PutMode::Update(read).into())
            .await
            .expect_err("another writer changed the object");
        assert_eq!(conflicts(), Some(2));

        let support = probe_conditional_writes(&store, &Path::from("rate-control")).await;
        assert!(support.is_enforced(), "the probe sees its writes refused");
        assert_eq!(
            conflicts(),
            Some(2),
            "the probe's refused writes are not conflicts"
        );
    }

    #[test]
    fn the_counters_are_published_at_zero_for_every_metered_feature() {
        let recorded = Recorded::published();

        let series = recorded.series();
        for label in [
            "scheduler",
            "rate_control",
            "results_cache_warmup",
            "snapshots",
        ] {
            for counter in [
                "state_store_read_bytes_total",
                "state_store_write_bytes_total",
                "state_store_conflicts_total",
                "state_store_cleanup_deleted_total",
            ] {
                assert_eq!(
                    series.get(&format!("{counter}{{feature={label}}}")),
                    Some(&0),
                    "{counter} for {label}"
                );
            }
        }
        assert_eq!(
            series.len(),
            16,
            "no series for an unmetered feature, nor for the Cayenne metastore or data files before their store is opened"
        );
    }

    /// The Cayenne metastore and data files are in the state location only when
    /// the object-native metastore is opened there (`runtime.params.cayenne_vnext`):
    /// until then their counters are not applicable and have no series, and opening
    /// each one's store publishes its counters at zero.
    #[test]
    fn the_cayenne_counters_appear_when_their_store_is_opened() {
        let counters = |series: &BTreeMap<String, u64>| {
            [
                "state_store_read_bytes_total{feature=cayenne_metastore}",
                "state_store_write_bytes_total{feature=cayenne_metastore}",
                "state_store_conflicts_total{feature=cayenne_metastore}",
                "state_store_cleanup_deleted_total{feature=cayenne_metastore}",
                "state_store_read_bytes_total{feature=cayenne_data}",
                "state_store_write_bytes_total{feature=cayenne_data}",
                "state_store_conflicts_total{feature=cayenne_data}",
                "state_store_cleanup_deleted_total{feature=cayenne_data}",
            ]
            .map(|name| series.get(name).copied())
        };
        let recorded = Recorded::published();
        let before = counters(&recorded.series());

        let _metastore = recorded.store(StateFeature::CayenneMetastore);
        let with_metastore = counters(&recorded.series());
        let _data = recorded.store(StateFeature::CayenneData);
        let with_data = counters(&recorded.series());

        assert_eq!(before, [None; 8]);
        assert_eq!(
            with_metastore,
            [Some(0), Some(0), Some(0), Some(0), None, None, None, None]
        );
        assert_eq!(
            with_data,
            [
                Some(0),
                Some(0),
                Some(0),
                Some(0),
                Some(0),
                Some(0),
                None,
                None
            ],
            "data files have no conflict or cleanup counters"
        );
    }

    #[test]
    fn the_startup_check_store_is_not_metered() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let built = metered(Arc::clone(&store), StateFeature::StartupCheck);
        assert!(Arc::ptr_eq(&built, &store));
    }

    #[test]
    fn cleanup_deletes_add_to_their_feature() {
        let recorded = Recorded::new();
        recorded.metrics.record_cleanup_deleted("snapshots", 3);
        recorded.metrics.record_cleanup_deleted("snapshots", 2);

        let series = recorded.series();
        assert_eq!(
            series.get("state_store_cleanup_deleted_total{feature=snapshots}"),
            Some(&5)
        );
        assert_eq!(
            series.get("state_store_cleanup_deleted_total{feature=scheduler}"),
            None
        );
    }
}
