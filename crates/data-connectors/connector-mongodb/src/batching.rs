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

//! Groups `MongoDB` Change Stream events into batches bounded by event count,
//! retained bytes, and time.
//!
//! Every event in a batch stays in memory until the whole batch is converted to
//! one Arrow change batch, and the conversion allocates alongside the retained
//! documents. Source writers control document sizes (updates carry the full
//! post-image), so a count and time bound alone lets a burst of large documents
//! hold up to `count × 16 MiB` of BSON plus its Arrow copy before any
//! downstream memory admission runs. The byte bound caps that per batch.

use futures::{Stream, StreamExt};
use mongodb::{
    bson::{Bson, Document},
    change_stream::event::ChangeStreamEvent,
};
use std::{mem::size_of, pin::Pin, time::Duration};
use tokio::time::Instant;

/// Most estimated retained bytes ([`change_event_retained_bytes`]) of the events
/// grouped into one batch before it is converted. An event that alone exceeds it
/// forms a batch on its own (`MongoDB` caps one change event at 16 MiB on the wire).
pub(crate) const CHANGE_STREAM_BATCH_MAX_BYTES: usize = 32 * 1024 * 1024;

/// In-memory cost of one document field beyond its heap-allocated payload: the
/// key `String`, the `Bson` value, and the ordered-map hash slot.
const FIELD_OVERHEAD_BYTES: usize = size_of::<String>() + size_of::<Bson>() + size_of::<usize>();

/// In-memory cost of one array element beyond its heap-allocated payload.
const ARRAY_ELEMENT_OVERHEAD_BYTES: usize = size_of::<Bson>();

/// In-memory cost of one change event beyond its documents: the resume token,
/// namespace, and the other fixed fields.
const EVENT_OVERHEAD_BYTES: usize = size_of::<ChangeStreamEvent<Document>>() + 256;

/// Limits for [`bounded_chunks`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct ChunkLimits {
    /// Most items in one chunk.
    pub items: usize,
    /// Most summed item sizes in one chunk, unless a single item exceeds it.
    pub bytes: usize,
    /// Longest a chunk waits for more items after its first one.
    pub duration: Duration,
}

struct ChunkState<S, T> {
    stream: Pin<Box<S>>,
    /// An item taken from `stream` that would have pushed the previous chunk over
    /// [`ChunkLimits::bytes`]; it starts the next chunk, preserving source order.
    carry: Option<(T, usize, Instant)>,
    done: bool,
}

/// Groups `stream` into chunks in source order. A chunk closes when it holds
/// `limits.items` items, when adding the next item would push the summed `item_size`
/// past `limits.bytes` (that item starts the next chunk), when `limits.duration` has
/// passed since the chunk started, or when the stream ends. An item whose size
/// alone exceeds `limits.bytes` forms a chunk on its own. Every item is yielded
/// exactly once, and no chunk is empty.
pub(crate) fn bounded_chunks<S, T, F>(
    stream: S,
    limits: ChunkLimits,
    item_size: F,
) -> impl Stream<Item = Vec<T>>
where
    S: Stream<Item = T>,
    F: Fn(&T) -> usize + Copy,
{
    let state = ChunkState {
        stream: Box::pin(stream),
        carry: None,
        done: false,
    };
    futures::stream::unfold(state, move |mut state| async move {
        let (first, mut bytes, received_at) = match state.carry.take() {
            Some(item) => item,
            None if state.done => return None,
            None => {
                let item = state.stream.next().await?;
                let received_at = Instant::now();
                let bytes = item_size(&item);
                (item, bytes, received_at)
            }
        };
        // `None` when the duration is too large to represent as a deadline, which
        // means the chunk never closes on time.
        let deadline = received_at.checked_add(limits.duration);
        let mut chunk = vec![first];

        while !state.done
            && chunk.len() < limits.items
            && bytes < limits.bytes
            && deadline.is_none_or(|deadline| Instant::now() < deadline)
        {
            let next = match deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, state.stream.next()).await,
                None => Ok(state.stream.next().await),
            };
            match next {
                Ok(Some(item)) => {
                    let received_at = Instant::now();
                    let item_bytes = item_size(&item);
                    let total = bytes.saturating_add(item_bytes);
                    if total > limits.bytes {
                        state.carry = Some((item, item_bytes, received_at));
                        break;
                    }
                    bytes = total;
                    chunk.push(item);
                }
                Ok(None) => state.done = true,
                Err(_elapsed) => break,
            }
        }

        Some((chunk, state))
    })
}

/// Estimated bytes one change event holds in memory while it waits in a batch:
/// its documents (post-image, pre-image, document key, and updated fields) plus
/// fixed per-event overhead. A driver error holds no documents and counts as 0.
pub(crate) fn change_event_retained_bytes(
    event: &mongodb::error::Result<ChangeStreamEvent<Document>>,
) -> usize {
    let Ok(event) = event else {
        return 0;
    };

    let mut bytes = EVENT_OVERHEAD_BYTES;
    for document in [
        event.full_document.as_ref(),
        event.full_document_before_change.as_ref(),
        event.document_key.as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        bytes = bytes.saturating_add(document_retained_bytes(document));
    }

    if let Some(update) = &event.update_description {
        bytes = bytes.saturating_add(document_retained_bytes(&update.updated_fields));
        for field in &update.removed_fields {
            bytes = bytes
                .saturating_add(size_of::<String>())
                .saturating_add(field.len());
        }
        if let Some(arrays) = &update.truncated_arrays {
            for array in arrays {
                bytes = bytes
                    .saturating_add(size_of::<String>() + size_of::<i32>())
                    .saturating_add(array.field.len());
            }
        }
        if let Some(paths) = &update.disambiguated_paths {
            bytes = bytes.saturating_add(document_retained_bytes(paths));
        }
    }

    bytes
}

/// Estimated bytes `document` holds in memory: field keys and string, binary,
/// and code payloads, plus per-field and per-element overhead. Walks nested
/// documents and arrays with an explicit stack, so nesting depth cannot exhaust
/// the thread stack.
pub(crate) fn document_retained_bytes(document: &Document) -> usize {
    let mut bytes = size_of::<Document>();
    let mut documents: Vec<&Document> = vec![document];
    let mut values: Vec<&Bson> = Vec::new();

    loop {
        if let Some(document) = documents.pop() {
            for (key, value) in document {
                bytes = bytes
                    .saturating_add(FIELD_OVERHEAD_BYTES)
                    .saturating_add(key.len());
                values.push(value);
            }
            continue;
        }

        let Some(value) = values.pop() else {
            break;
        };
        let payload = match value {
            Bson::String(text) | Bson::JavaScriptCode(text) | Bson::Symbol(text) => text.len(),
            Bson::Binary(binary) => binary.bytes.len(),
            Bson::RegularExpression(regex) => {
                regex.pattern.len().saturating_add(regex.options.len())
            }
            Bson::Document(nested) => {
                documents.push(nested);
                size_of::<Document>()
            }
            Bson::JavaScriptCodeWithScope(code) => {
                documents.push(&code.scope);
                code.code.len().saturating_add(size_of::<Document>())
            }
            Bson::Array(elements) => {
                values.extend(elements.iter());
                elements
                    .capacity()
                    .saturating_mul(ARRAY_ELEMENT_OVERHEAD_BYTES)
            }
            // Fixed-size values live inline in the `Bson` counted with their field
            // or array element.
            _ => 0,
        };
        bytes = bytes.saturating_add(payload);
    }

    bytes
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::doc;

    const NO_DEADLINE: Duration = Duration::from_secs(3600);

    async fn chunk_sizes(items: Vec<usize>, limits: ChunkLimits) -> Vec<Vec<usize>> {
        bounded_chunks(futures::stream::iter(items), limits, |size: &usize| *size)
            .collect()
            .await
    }

    #[tokio::test]
    async fn byte_budget_splits_before_the_item_that_would_exceed_it() {
        let chunks = chunk_sizes(
            vec![10, 10, 10, 10, 5],
            ChunkLimits {
                items: 1000,
                bytes: 25,
                duration: NO_DEADLINE,
            },
        )
        .await;
        assert_eq!(chunks, vec![vec![10, 10], vec![10, 10, 5]]);
    }

    #[tokio::test]
    async fn byte_budget_is_inclusive() {
        let chunks = chunk_sizes(
            vec![10, 15, 1],
            ChunkLimits {
                items: 1000,
                bytes: 25,
                duration: NO_DEADLINE,
            },
        )
        .await;
        assert_eq!(chunks, vec![vec![10, 15], vec![1]]);
    }

    #[tokio::test]
    async fn oversized_item_forms_its_own_chunk() {
        let chunks = chunk_sizes(
            vec![5, 100, 5, 5],
            ChunkLimits {
                items: 1000,
                bytes: 25,
                duration: NO_DEADLINE,
            },
        )
        .await;
        assert_eq!(chunks, vec![vec![5], vec![100], vec![5, 5]]);
    }

    #[tokio::test]
    async fn item_count_limit_still_applies() {
        let chunks = chunk_sizes(
            vec![1, 1, 1, 1, 1],
            ChunkLimits {
                items: 2,
                bytes: 1000,
                duration: NO_DEADLINE,
            },
        )
        .await;
        assert_eq!(chunks, vec![vec![1, 1], vec![1, 1], vec![1]]);
    }

    #[tokio::test]
    async fn empty_stream_yields_no_chunks() {
        let chunks = chunk_sizes(
            Vec::new(),
            ChunkLimits {
                items: 10,
                bytes: 10,
                duration: NO_DEADLINE,
            },
        )
        .await;
        assert!(chunks.is_empty(), "expected no chunks, got {chunks:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn chunk_closes_after_max_duration_without_more_items() {
        let stream = futures::stream::iter(vec![7usize]).chain(futures::stream::pending());
        let mut chunks = Box::pin(bounded_chunks(
            stream,
            ChunkLimits {
                items: 1000,
                bytes: 1000,
                duration: Duration::from_secs(1),
            },
            |size: &usize| *size,
        ));
        let first = chunks.next().await;
        assert_eq!(first, Some(vec![7]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_carried_event_keeps_its_deadline_while_the_previous_batch_is_consumed() {
        use futures::FutureExt;

        let stream = futures::stream::iter([7_usize, 8]).chain(futures::stream::pending());
        let mut chunks = Box::pin(bounded_chunks(
            stream,
            ChunkLimits {
                items: 10,
                bytes: 10,
                duration: Duration::from_secs(1),
            },
            |size: &usize| *size,
        ));
        assert_eq!(chunks.next().await, Some(vec![7]));

        tokio::time::advance(Duration::from_secs(1)).await;

        assert_eq!(chunks.next().now_or_never(), Some(Some(vec![8])));
    }

    #[tokio::test]
    async fn duration_too_large_for_a_deadline_still_chunks() {
        let chunks = chunk_sizes(
            vec![3, 3, 3],
            ChunkLimits {
                items: 2,
                bytes: 1000,
                duration: Duration::MAX,
            },
        )
        .await;
        assert_eq!(chunks, vec![vec![3, 3], vec![3]]);
    }

    /// Seeded sweep: every item comes out exactly once, in order, and every chunk
    /// respects both limits unless it is a single oversized item.
    #[tokio::test]
    async fn seeded_sweep_preserves_items_and_bounds_every_chunk() {
        let seed: u64 = 0x5eed_2026;
        eprintln!("bounded_chunks sweep seed: {seed:#x}");
        let mut state = seed;
        let mut next = move || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            usize::try_from(state >> 33).expect("31-bit value fits in usize")
        };

        for _ in 0..200 {
            let max_bytes = 1 + next() % 64;
            let max_items = 1 + next() % 8;
            let len = next() % 40;
            let items: Vec<usize> = (0..len).map(|_| next() % 80).collect();

            let chunks = chunk_sizes(
                items.clone(),
                ChunkLimits {
                    items: max_items,
                    bytes: max_bytes,
                    duration: NO_DEADLINE,
                },
            )
            .await;

            let flattened: Vec<usize> = chunks.iter().flatten().copied().collect();
            assert_eq!(flattened, items, "items lost, duplicated, or reordered");
            for chunk in &chunks {
                assert!(!chunk.is_empty(), "empty chunk in {chunks:?}");
                assert!(
                    chunk.len() <= max_items,
                    "chunk {chunk:?} over {max_items} items"
                );
                let total: usize = chunk.iter().sum();
                assert!(
                    total <= max_bytes || chunk.len() == 1,
                    "chunk {chunk:?} sums to {total}, over {max_bytes} bytes"
                );
            }
        }
    }

    #[test]
    fn document_estimate_counts_payloads_at_any_depth() {
        let payload = "x".repeat(1024 * 1024);
        let flat = doc! { "_id": 1, "body": payload.clone() };
        let nested = doc! {
            "_id": 1,
            "a": { "b": [ { "c": [ payload.clone(), payload.clone() ] } ] },
        };

        let flat_bytes = document_retained_bytes(&flat);
        let nested_bytes = document_retained_bytes(&nested);
        assert!(
            flat_bytes >= payload.len(),
            "flat estimate {flat_bytes} below its {} byte payload",
            payload.len()
        );
        assert!(
            nested_bytes >= 2 * payload.len(),
            "nested estimate {nested_bytes} below its {} byte payload",
            2 * payload.len()
        );
    }

    #[test]
    fn document_estimate_counts_per_field_overhead() {
        let mut many_fields = Document::new();
        for i in 0..10_000 {
            many_fields.insert(format!("f{i}"), i);
        }
        let bytes = document_retained_bytes(&many_fields);
        assert!(
            bytes >= 10_000 * FIELD_OVERHEAD_BYTES,
            "estimate {bytes} ignores per-field overhead for 10000 fields"
        );
    }
}
