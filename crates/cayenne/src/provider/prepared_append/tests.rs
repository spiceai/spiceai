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

use super::*;
use arrow::array::{DictionaryArray, Int64Array, StringArray};
use arrow::datatypes::{Field, Int32Type, Schema, SchemaRef};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
    ]))
}

/// A batch large enough to be compressed, over buffers of its own.
fn batch(rows: i64, seed: i64) -> RecordBatch {
    let keys = Int64Array::from_iter_values((0..rows).map(|i| i + seed));
    let values = StringArray::from_iter_values(
        (0..rows).map(|i| format!("record {i} of seed {seed}, with text to compress")),
    );
    RecordBatch::try_new(schema(), vec![Arc::new(keys), Arc::new(values)])
        .expect("the test batch matches its schema")
}

/// A seeded generator, so a failure names the seed that reproduces it.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// A batch of `rows` rows from `rng`: keys, and text values of varied length,
/// some of them null.
fn random_batch(rng: &mut Lcg, rows: usize) -> RecordBatch {
    let keys = Int64Array::from_iter_values(
        (0..rows)
            .map(|_| i64::try_from(rng.next()).expect("a 31-bit value fits an i64") - (1 << 30)),
    );
    let values = StringArray::from_iter((0..rows).map(|_| {
        (rng.below(10) != 0).then(|| {
            let words = rng.below(12);
            (0..words)
                .map(|w| format!("w{w}-{}", rng.below(1_000)))
                .collect::<Vec<_>>()
                .join(" ")
        })
    }));
    RecordBatch::try_new(schema(), vec![Arc::new(keys), Arc::new(values)])
        .expect("the test batch matches its schema")
}

/// The batches an IPC stream holds.
fn decode(ipc: &[u8]) -> Vec<RecordBatch> {
    arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(ipc), None)
        .expect("the stored stream opens")
        .collect::<Result<Vec<_>, _>>()
        .expect("the stored stream decodes")
}

/// The stream a stored payload holds, read as the encoding it records.
fn stream(payload: &inline_payload::Stored) -> Vec<u8> {
    inline_payload::ipc_stream(payload.encoding, &payload.bytes)
        .expect("the payload reads back")
        .into_owned()
}

/// Whether `batches` are still registered (other tests register their own,
/// so the registry is not asserted empty).
fn registered(batches: &[RecordBatch]) -> bool {
    PENDING
        .lock()
        .iter()
        .any(|entry| same_batches(&entry.inputs, batches))
}

fn concat(batches: &[RecordBatch]) -> RecordBatch {
    arrow::compute::concat_batches(&schema(), batches).expect("the batches concatenate")
}

#[tokio::test]
async fn a_finished_job_hands_the_write_the_stream_the_write_would_store() {
    let batches = vec![batch(20_000, 1), batch(5_000, 2)];
    begin(&batches).run();
    let prepared = take(&batches)
        .await
        .expect("a finished job's payload is taken");
    let coalesced = concat(&batches);
    let ipc = super::super::table::serialize_batches_to_ipc(std::slice::from_ref(&coalesced))
        .expect("the test batch encodes");
    assert!(inline_payload::worth_compressing(ipc.len()));
    assert_eq!(prepared.ipc_len, ipc.len());
    assert_eq!(prepared.batches, vec![coalesced]);
    assert_eq!(
        prepared.payload.encoding,
        inline_payload::Encoding::ArrowIpcZstdFramed
    );
    assert_eq!(stream(&prepared.payload), ipc);
}

#[test]
fn the_encoding_is_the_writes_cut_at_its_schema_message_and_end_marker() {
    let batches = vec![batch(3_000, 5)];
    let (ipc, lead_end, middle_end) = encode(&batches).expect("the test batch encodes");
    assert_eq!(
        ipc,
        super::super::table::serialize_batches_to_ipc(&batches).expect("the test batch encodes")
    );
    assert_eq!(&ipc[middle_end..], &[0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0]);
    // A stream of no batches is the schema message and the marker alone.
    let mut schema_only = Vec::new();
    {
        let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut schema_only, &schema())
            .expect("the schema encodes");
        writer.finish().expect("the schema-only stream finishes");
    }
    assert_eq!(&schema_only[..schema_only.len() - 8], &ipc[..lead_end]);
}

/// Both encoders write the stream into the room `ipc_stream_capacity` makes for it, without
/// growing it, for one batch and several, nulls, a dictionary, a slice and an empty batch; and
/// a slice of a large batch gets room for its own rows, not for its parent's buffers.
#[test]
fn the_stream_is_written_into_the_room_made_for_it() {
    let capacity = super::super::table::ipc_stream_capacity;
    let big = batch(100_000, 3);
    let dictionary_schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        false,
    )]));
    let strings: Vec<String> = (0..40_000)
        .map(|i| format!("value {} of a dictionary", i % 997))
        .collect();
    let dictionary: DictionaryArray<Int32Type> = strings.iter().map(String::as_str).collect();
    let dictionary = RecordBatch::try_new(dictionary_schema, vec![Arc::new(dictionary)])
        .expect("the dictionary batch matches its schema");
    let cases = [
        ("one batch", vec![batch(3_000, 5)]),
        ("two batches", vec![batch(20_000, 1), batch(5_000, 2)]),
        ("nulls", vec![random_batch(&mut Lcg(7), 4_000)]),
        ("a dictionary", vec![dictionary]),
        ("a slice", vec![big.slice(50_000, 10)]),
        ("an empty batch", vec![batch(0, 0)]),
    ];
    for (name, batches) in &cases {
        let room = capacity(batches);
        let written = super::super::table::serialize_batches_to_ipc(batches)
            .expect("the test batches encode");
        assert!(
            written.len() <= room,
            "{name}: a {}-byte stream in room for {room}",
            written.len()
        );
        assert_eq!(written.capacity(), room, "{name}: the write's stream grew");
        let (encoded, _, _) = encode(batches).expect("the test batches encode");
        assert_eq!(encoded, written, "{name}: the encodings differ");
        assert_eq!(encoded.capacity(), room, "{name}: the prepared stream grew");
    }
    let slice = [big.slice(50_000, 10)];
    assert!(
        capacity(&slice) < 32 * 1024,
        "a 10-row slice of a 100,000-row batch gets room for {} bytes",
        capacity(&slice)
    );
}

#[tokio::test]
async fn the_write_claims_a_job_that_has_not_started_and_the_job_then_does_nothing() {
    let batches = vec![batch(20_000, 3)];
    let job = begin(&batches);
    let slot = Arc::clone(&job.slot);
    assert!(take(&batches).await.is_none());
    job.run();
    assert!(matches!(*slot.state.lock(), SlotState::Claimed));
}

#[tokio::test]
async fn equal_batches_over_other_buffers_find_nothing() {
    let batches = vec![batch(20_000, 4)];
    begin(&batches).run();
    assert!(take(&[batch(20_000, 4)]).await.is_none());
    assert!(take(&batches).await.is_some());
}

/// The differential: a write handed several appends' batches in a row stores,
/// from their joined payloads, the rows the write would store by encoding them
/// itself, in the write's order, whatever order the appends registered in.
#[tokio::test]
async fn a_write_of_several_appends_stores_their_rows_in_the_writes_order() {
    for seed in 0..200_u64 {
        let mut rng = Lcg(seed);
        let appends: Vec<Vec<RecordBatch>> = (0..2 + rng.below(5))
            .map(|_| {
                (0..=rng.below(3))
                    .map(|_| {
                        let rows = 1_500 + usize::try_from(rng.below(6_000)).expect("rows");
                        random_batch(&mut rng, rows)
                    })
                    .collect()
            })
            .collect();
        // Register (and finish) them in a seeded order other than the write's.
        let mut order: Vec<usize> = (0..appends.len()).collect();
        for i in (1..order.len()).rev() {
            let j = usize::try_from(rng.below(u64::try_from(i + 1).expect("i"))).expect("j");
            order.swap(i, j);
        }
        for &i in &order {
            begin(&appends[i]).run();
        }
        let written: Vec<RecordBatch> = appends.iter().flatten().cloned().collect();
        let prepared = take(&written)
            .await
            .unwrap_or_else(|| panic!("seed {seed}: the joined payload is taken"));

        let stored = stream(&prepared.payload);
        assert_eq!(prepared.ipc_len, stored.len(), "seed {seed}: stream length");
        let decoded = decode(&stored);
        assert_eq!(
            decoded, prepared.batches,
            "seed {seed}: the cache's batches are the entry's"
        );
        assert_eq!(
            decoded.len(),
            appends.len(),
            "seed {seed}: one record batch per append"
        );
        // The write's own path: every batch concatenated, encoded, decoded back.
        let own = super::super::table::serialize_batches_to_ipc(&[concat(&written)])
            .expect("the write's batches encode");
        assert_eq!(
            concat(&decoded),
            concat(&decode(&own)),
            "seed {seed}: the rows the write would store"
        );
        assert!(
            appends.iter().all(|append| !registered(append)),
            "seed {seed}: every append taken"
        );
    }
}

#[tokio::test]
async fn a_write_whose_appends_have_not_all_finished_does_the_work_itself() {
    let first = vec![batch(20_000, 10)];
    let second = vec![batch(20_000, 11)];
    begin(&first).run();
    let job = begin(&second);
    let slot = Arc::clone(&job.slot);
    let written: Vec<RecordBatch> = first.iter().chain(&second).cloned().collect();
    assert!(take(&written).await.is_none());
    job.run();
    assert!(matches!(*slot.state.lock(), SlotState::Claimed));
    assert!(!registered(&first) && !registered(&second));
}

#[tokio::test]
async fn appends_that_cover_a_write_only_in_part_are_left_registered() {
    let registered = vec![batch(20_000, 20)];
    let unregistered = vec![batch(20_000, 21)];
    begin(&registered).run();
    let written: Vec<RecordBatch> = registered.iter().chain(&unregistered).cloned().collect();
    assert!(take(&written).await.is_none());
    assert!(take(&registered).await.is_some());
}

#[tokio::test]
async fn appends_with_a_dictionary_column_are_not_joined() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        false,
    )]));
    let dictionary_batch = |seed: i64| {
        let strings: Vec<String> = (0..40_000)
            .map(|i| format!("value {} of seed {seed}", i % 997))
            .collect();
        let values: DictionaryArray<Int32Type> = strings.iter().map(String::as_str).collect();
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)])
            .expect("the dictionary batch matches its schema")
    };
    let first = vec![dictionary_batch(30)];
    let second = vec![dictionary_batch(31)];
    begin(&first).run();
    begin(&second).run();
    let written: Vec<RecordBatch> = first.iter().chain(&second).cloned().collect();
    assert!(take(&written).await.is_none());
    assert!(!registered(&first) && !registered(&second));
}
