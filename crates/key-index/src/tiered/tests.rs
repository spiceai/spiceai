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

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::StringArray;
use arrow_schema::DataType;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::*;
use crate::KeyField;
use crate::test_support::{column, encoded, encoder, run_of, word};

/// Model: key -> set of (file, position) rows in live files.
#[derive(Default)]
struct Model {
    rows: BTreeMap<i64, BTreeSet<(String, u64)>>,
}

fn check(index: &TieredIndex, model: &Model, live: &BTreeSet<String>, keys: i64) {
    let view = index.view();
    // The batched lookup returns exactly the per-key candidates, for keys
    // in no particular order, with a duplicate and a missing key.
    let mut batch: Vec<i64> = (0..keys).rev().collect();
    batch.push(keys / 2);
    batch.push(keys + 7);
    let encoded_batch: Vec<Vec<u8>> = batch.iter().map(|&k| encoded(k)).collect();
    let borrowed: Vec<&[u8]> = encoded_batch.iter().map(Vec::as_slice).collect();
    let mut batched: Vec<Vec<String>> = vec![Vec::new(); batch.len()];
    view.candidates_batch(&borrowed, |i, candidate| {
        batched[i].push(format!("{candidate:?}"));
    });
    for (i, key) in borrowed.iter().enumerate() {
        let mut single = Vec::new();
        view.candidates(key, |candidate| single.push(format!("{candidate:?}")));
        let (mut a, mut b) = (batched[i].clone(), single);
        a.sort();
        b.sort();
        assert_eq!(a, b, "batched candidates of key {}", batch[i]);
    }
    for k in 0..keys {
        let mut files = BTreeSet::new();
        view.candidates(&encoded(k), |Candidate { file, position }| {
            // A reader discards candidates of files it does not scan.
            if live.contains(file) {
                assert!(
                    files.insert((file.to_string(), position)),
                    "duplicate candidate"
                );
            }
        });
        assert_eq!(
            files,
            model.rows.get(&k).cloned().unwrap_or_default(),
            "file rows of key {k}"
        );
    }
}

/// A large run — rows arriving shuffled, in uneven batches, across
/// files, with repeated keys — answers every key exactly as a model of
/// the rows does.
#[test]
fn a_large_run_matches_a_model() {
    let mut rng = StdRng::seed_from_u64(0x5E6_3E27);
    let rows = 7 * 65_536 + 123;
    let mut builder = RunBuilder::new(encoder());
    let mut model: BTreeMap<i64, BTreeSet<(String, u64)>> = BTreeMap::new();
    let mut written = 0;
    let mut file_no = 0;
    while written < rows {
        let file = format!("f{file_no}.vortex");
        let batch = rng.random_range(1..=2 * 65_536).min(rows - written);
        let keys: Vec<i64> = (0..batch).map(|_| rng.random_range(0..5_000)).collect();
        for (row, &key) in keys.iter().enumerate() {
            model
                .entry(key)
                .or_default()
                .insert((file.clone(), row as u64));
        }
        builder.add_batch(&file, 0, &column(&keys)).expect("batch");
        written += batch;
        file_no += 1;
    }
    let run = builder.finish().expect("run");
    assert_eq!(run.len(), rows);
    for key in -1..5_001 {
        let mut found = BTreeSet::new();
        run.lookup(word(key), |file, position| {
            assert!(
                found.insert((file.to_string(), position)),
                "key {key} repeated a row"
            );
        });
        assert_eq!(found, model.remove(&key).unwrap_or_default(), "key {key}");
    }
}

/// Keys that share a word get each other's rows as candidates, never
/// fewer than their own: with 2-bit words, 100 keys share 4 words.
#[test]
fn keys_sharing_a_word_get_a_superset_of_their_rows() {
    let colliding = || encoder().with_word_bits(2);
    let keys: Vec<i64> = (0..100).flat_map(|k| [k, k]).collect();
    let index = TieredIndex::new(colliding());
    let mut builder = RunBuilder::new(colliding());
    builder.add_batch("f", 0, &column(&keys)).expect("add");
    index.publish(vec![builder.finish().expect("finish")], &[]);
    let mut extra = 0;
    for key in 0..100_i64 {
        let own: BTreeSet<u64> = keys
            .iter()
            .enumerate()
            .filter(|&(_, &k)| k == key)
            .map(|(position, _)| position as u64)
            .collect();
        let mut got = BTreeSet::new();
        index.candidates(&encoded(key), |Candidate { position, .. }| {
            got.insert(position);
        });
        assert!(own.is_subset(&got), "key {key} lost its own rows");
        extra += got.len() - own.len();
    }
    assert!(extra > 0, "2-bit words must collide");
}

/// A key's only row, at a position whose posting does not fit a slot's
/// 31 bits, is kept in the postings instead, and found exactly.
#[test]
fn a_lone_posting_too_wide_for_its_slot_is_found() {
    let wide = 1_u64 << 33;
    for position in [0, (1 << 31) - 1, 1 << 31, wide] {
        let mut builder = RunBuilder::new(encoder());
        builder
            .add_batch_at("f", &[position], &column(&[42]))
            .expect("add");
        let run = builder.finish().expect("finish");
        let mut found = Vec::new();
        run.lookup(word(42), |_, position| found.push(position));
        assert_eq!(found, vec![position]);
        let restored = IndexRun::from_bytes(&run.to_bytes()).expect("round trip");
        let mut found = Vec::new();
        restored.lookup(word(42), |_, position| found.push(position));
        assert_eq!(found, vec![position], "after a round trip");
    }
}

/// A run over `keys`, all in `file`.
/// The filter counts distinct keys, not inserts: runs over keys it holds
/// already (a rewrite's run over the rows it compacted, a batch of
/// updates) never make it due for a rebuild, while new keys past twice
/// its size and keys mostly retired do. A publish never rebuilds it.
#[test]
fn the_filter_is_rebuilt_for_new_or_retired_keys_not_repeated_ones() {
    let keys: Vec<i64> = (0..1_000).collect();
    let index = TieredIndex::new(encoder());
    index.publish(vec![run_of("a", &keys)], &[]);
    for file in ["b", "c", "d"] {
        index.publish(vec![run_of(file, &keys)], &[]);
    }
    assert!(
        !index.filter_overfull(),
        "republishing the same keys must not make the filter overfull"
    );

    let grown = TieredIndex::new(encoder());
    grown.publish(vec![run_of("a", &keys)], &[]);
    let more: Vec<i64> = (1_000..3_500).collect();
    grown.publish(vec![run_of("b", &more)], &[]);
    assert!(grown.filter_overfull(), "3.5x the keys it was sized for");
    let before = Arc::as_ptr(&grown.layers.load().filter);
    grown.publish(vec![run_of("c", &[10_000])], &[]);
    assert_eq!(
        Arc::as_ptr(&grown.layers.load().filter),
        before,
        "a publish must not rebuild the filter"
    );
    assert!(grown.rebuild_overfull_filter());
    assert!(!grown.filter_overfull());

    // With no other run left, retiring every file hands the next publish
    // a fresh filter; here a small run stays live alongside.
    let retired = TieredIndex::new(encoder());
    retired.publish(vec![run_of("a", &keys), run_of("c", &[7_000])], &[]);
    retired.publish(vec![run_of("b", &[5_000, 5_001])], &["a"]);
    assert!(
        retired.filter_overfull(),
        "a filter of mostly retired keys is due for a rebuild"
    );
    assert!(retired.rebuild_overfull_filter());
    assert!(!retired.filter_overfull());
    // Still answers for the live keys after the rebuild.
    let mut found = 0;
    retired.view().candidates(&encoded(5_001), |_| found += 1);
    assert_eq!(found, 1);
}

/// Memory set aside for the runs when they are published covers the larger filter
/// a later rebuild makes, so rebuilding never takes more than was set aside.
#[test]
fn reported_bytes_cover_a_rebuilt_filter() {
    let index = TieredIndex::new(encoder());
    let mut admitted = 0;
    for (file, keys) in [("a", 0..1_000), ("b", 1_000..9_000), ("c", 9_000..9_100)] {
        let run = run_of(file, &keys.collect::<Vec<i64>>());
        admitted += run.published_heap_bytes();
        index.publish(vec![run], &[]);
        assert!(index.view().run_heap_bytes() <= admitted);
    }
    let reported = index.view().run_heap_bytes();
    let filter = index.layers.load().filter.filter.memory_usage_bytes();
    assert!(index.rebuild_overfull_filter());
    let rebuilt = index.layers.load().filter.filter.memory_usage_bytes();
    assert!(rebuilt > filter, "fixture: the rebuilt filter is larger");
    assert_eq!(index.view().run_heap_bytes(), reported);
}

/// How many candidate rows the index returns for each of `keys`.
fn candidate_counts(index: &TieredIndex, keys: &[i64]) -> Vec<usize> {
    let view = index.view();
    keys.iter()
        .map(|&key| {
            let mut found = 0;
            view.candidates(&encoded(key), |_| found += 1);
            found
        })
        .collect()
}

/// The loaded runs' keys are hashed during preparation. Adoption only
/// publishes the runs and their coverage, even when there is no live filter.
#[test]
fn followed_adoption_does_not_process_loaded_keys() {
    let index = TieredIndex::new(encoder());
    let keys: Vec<i64> = (0..1_000).collect();
    let runs = vec![run_of("loaded", &keys)];
    let live = HashSet::from(["loaded"]);

    TABLE_FILTER_KEYS_PROCESSED.set(0);
    let prepared = index.prepare_followed(runs, &live);
    assert_eq!(TABLE_FILTER_KEYS_PROCESSED.get(), keys.len());
    assert_eq!(index.view().runs(), 0);

    TABLE_FILTER_KEYS_PROCESSED.set(0);
    index.reconcile_followed(&live);
    index.publish_prepared_followed(prepared, &live);
    assert_eq!(
        TABLE_FILTER_KEYS_PROCESSED.get(),
        0,
        "adoption must not hash loaded keys"
    );
    assert_eq!(candidate_counts(&index, &keys), vec![1; keys.len()]);
}

/// Runtime builds that win publication during the load still own their files,
/// and a fresh prepared filter must accept their keys as well.
#[test]
fn followed_adoption_keeps_concurrent_coverage() {
    let index = TieredIndex::new(encoder());
    index.publish_visible(vec![run_of("retired", &[1])], &HashSet::from(["retired"]));

    let live = HashSet::from(["local", "local_only", "loaded", "next"]);
    let mut builder = RunBuilder::new(encoder());
    builder.add_batch("local", 0, &column(&[2])).expect("local");
    builder
        .add_batch("loaded", 0, &column(&[3]))
        .expect("loaded");
    let prepared = index.prepare_followed(vec![builder.finish().expect("run")], &live);

    let mut local = RunBuilder::new(encoder());
    local.add_batch("local", 0, &column(&[2])).expect("local");
    local
        .add_batch("local_only", 0, &column(&[4]))
        .expect("local only");
    index.publish_visible(vec![local.finish().expect("run")], &live);
    TABLE_FILTER_KEYS_PROCESSED.set(0);
    index.reconcile_followed(&live);
    index.publish_prepared_followed(prepared, &live);
    assert_eq!(candidate_counts(&index, &[1, 2, 3, 4]), [0, 1, 1, 1]);
    assert_eq!(TABLE_FILTER_KEYS_PROCESSED.get(), 2, "only the local run");
    assert_eq!(index.view().runs(), 2);

    let next: Vec<i64> = (5..1_005).collect();
    TABLE_FILTER_KEYS_PROCESSED.set(0);
    let prepared = index.prepare_followed(vec![run_of("next", &next)], &live);
    assert_eq!(TABLE_FILTER_KEYS_PROCESSED.get(), next.len());
    assert!(index.filter_overfull());
    TABLE_FILTER_KEYS_PROCESSED.set(0);
    index.reconcile_followed(&live);
    index.publish_prepared_followed(prepared, &live);
    assert_eq!(TABLE_FILTER_KEYS_PROCESSED.get(), 0);
    assert_eq!(candidate_counts(&index, &next), vec![1; next.len()]);
    assert_eq!(candidate_counts(&index, &[1, 2, 3, 4]), [0, 1, 1, 1]);
}

/// A run whose keys `prefill` put into the filter before its publication is
/// found key by key once published, and the publication leaves that filter in
/// place rather than inserting the keys again.
#[test]
fn a_prefilled_publication_finds_every_key() {
    let index = TieredIndex::new(encoder());
    let first: Vec<i64> = (0..1_000).collect();
    index.publish(vec![run_of("a", &first)], &[]);
    let next: Vec<i64> = (5_000..5_400).collect();
    let run = run_of("b", &next);
    let prefilled = index.prefill(std::slice::from_ref(&run));
    let filter = Arc::as_ptr(&index.layers.load().filter);
    index.publish_prefilled(vec![run], &[], &prefilled);
    assert_eq!(
        Arc::as_ptr(&index.layers.load().filter),
        filter,
        "the publication keeps the filter the keys were prefilled into"
    );
    assert_eq!(candidate_counts(&index, &next), vec![1; next.len()]);
    assert_eq!(candidate_counts(&index, &first), vec![1; first.len()]);
    let live: HashSet<&str> = ["a", "b", "c"].into_iter().collect();
    let visible: Vec<i64> = (9_000..9_100).collect();
    let run = run_of("c", &visible);
    let prefilled = index.prefill(std::slice::from_ref(&run));
    index.publish_visible_prefilled(vec![run], &live, &prefilled);
    assert_eq!(candidate_counts(&index, &visible), vec![1; visible.len()]);
}

/// A filter replaced between `prefill` and the publication (an overfull one
/// rebuilt over the published runs, which do not hold the new run yet) does not
/// hold the prefilled keys, so the publication inserts them into the new one:
/// no key of a published run is ever rejected by the filter.
#[test]
fn a_filter_replaced_after_prefill_still_holds_the_published_keys() {
    let index = TieredIndex::new(encoder());
    index.publish(vec![run_of("a", &(0..1_000).collect::<Vec<i64>>())], &[]);
    index.publish(
        vec![run_of("b", &(1_000..3_500).collect::<Vec<i64>>())],
        &[],
    );
    assert!(
        index.filter_overfull(),
        "fixture: 3.5x the keys it was sized for"
    );
    let next: Vec<i64> = (20_000..20_300).collect();
    let run = run_of("c", &next);
    let prefilled = index.prefill(std::slice::from_ref(&run));
    let prefilled_into = Arc::as_ptr(&index.layers.load().filter);
    assert!(
        index.rebuild_overfull_filter(),
        "fixture: the filter is rebuilt"
    );
    assert_ne!(
        Arc::as_ptr(&index.layers.load().filter),
        prefilled_into,
        "fixture: the rebuild replaced the prefilled filter"
    );
    index.publish_prefilled(vec![run], &[], &prefilled);
    assert_eq!(candidate_counts(&index, &next), vec![1; next.len()]);
}

/// Merging runs of hashed (string) keys, some keys in several runs, from
/// single- and multi-file runs with retired files, keeps exactly the live
/// rows, under each row's word.
#[test]
fn merging_runs_keeps_every_live_row() {
    let string_encoder =
        || KeyEncoder::new(vec![KeyField::new(DataType::Utf8, false)]).expect("utf8 key");
    let key_of = |k: u64| format!("service-{k:04}");
    let mut state = 0x2545_F491_4F6C_DD1D_u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let index = TieredIndex::new(string_encoder());
    let mut model: Vec<(u64, String, u64)> = Vec::new();
    let mut runs = Vec::new();
    for run_no in 0..6 {
        let mut builder = RunBuilder::new(string_encoder());
        // Runs 0 and 1 span two files each; the rest one file.
        let files = if run_no < 2 { 2 } else { 1 };
        for file_no in 0..files {
            let file = format!("r{run_no}f{file_no}");
            let keys: Vec<String> = (0..200).map(|_| key_of(next() % 300)).collect();
            let columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from(keys.clone()))];
            builder.add_batch(&file, 0, &columns).expect("add");
            let bound_columns = columns.clone();
            let encoder = string_encoder();
            let bound = encoder.bind(&bound_columns).expect("bind");
            for (position, _) in keys.iter().enumerate() {
                let mut key_bytes = Vec::new();
                bound.encode_row(position, &mut key_bytes);
                model.push((encoder.key_word(&key_bytes), file.clone(), position as u64));
            }
        }
        runs.push(builder.finish().expect("finish"));
    }
    index.publish(runs, &[]);
    // Retire one file of a two-file run, and all of a one-file run.
    index.publish(vec![], &["r0f1", "r3f0"]);
    model.retain(|(_, file, _)| file != "r0f1" && file != "r3f0");
    model.sort();
    assert!(index.merge_all().expect("merge"));
    let runs = index.view().run_list();
    assert_eq!(runs.len(), 1);
    let mut got: Vec<(u64, String, u64)> = Vec::new();
    // The merge drops the rows of retired files, so every row is live.
    runs[0].for_each_row(|word, file, position| {
        got.push((word, file.to_string(), position));
    });
    got.sort();
    assert_eq!(got, model);
}

/// `publish` keeps every run it is given, one over no files included, while
/// `publish_visible` drops a run none of whose files is live.
#[test]
fn publish_keeps_every_run_and_publish_visible_only_live_ones() {
    let index = TieredIndex::new(encoder());
    index.publish(
        vec![RunBuilder::new(encoder()).finish().expect("empty run")],
        &[],
    );
    assert_eq!(index.view().runs(), 1, "a run over no files is kept");
    let live: HashSet<&str> = HashSet::new();
    index.publish_visible(
        vec![
            RunBuilder::new(encoder()).finish().expect("empty run"),
            run_of("gone", &[1]),
        ],
        &live,
    );
    assert_eq!(index.view().runs(), 1, "runs with no live file are dropped");
}

/// Rows at explicit positions (a read-back) index exactly like the same
/// rows at contiguous ones (a write); a file declared with no indexed row
/// is still covered; retiring a file ends its coverage.
#[test]
fn explicit_positions_and_coverage() {
    let keys: Vec<i64> = (0..100).map(|k| k % 17).collect();
    let mut written = RunBuilder::new(encoder());
    written
        .add_batch("a", 0, &column(&keys[..60]))
        .expect("add");
    written
        .add_batch("a", 60, &column(&keys[60..]))
        .expect("add");
    let mut read_back = RunBuilder::new(encoder());
    // A read-back returns the same rows in another order.
    let order: Vec<usize> = (0..100).rev().collect();
    let shuffled: Vec<i64> = order.iter().map(|&i| keys[i]).collect();
    let positions: Vec<u64> = order.iter().map(|&i| i as u64).collect();
    read_back
        .add_batch_at("a", &positions, &column(&shuffled))
        .expect("add");
    read_back.add_file("empty").expect("declare");
    assert!(matches!(
        read_back.add_batch_at("a", &positions[..3], &column(&shuffled)),
        Err(Error::PositionCount {
            rows: 100,
            positions: 3
        })
    ));
    let (written, read_back) = (TieredIndex::new(encoder()), {
        let index = TieredIndex::new(encoder());
        index.publish(vec![read_back.finish().expect("run")], &[]);
        index
    });
    written.publish(vec![run_of("a", &keys)], &[]);
    for k in 0..20 {
        let collect = |index: &TieredIndex| {
            let mut rows = Vec::new();
            index.candidates(&encoded(k), |c| rows.push(format!("{c:?}")));
            rows.sort();
            rows
        };
        assert_eq!(collect(&written), collect(&read_back), "key {k}");
    }
    let view = read_back.view();
    assert!(view.covers("a") && view.covers("empty") && !view.covers("b"));
    read_back.publish(Vec::new(), &["empty"]);
    assert!(read_back.view().covers("a") && !read_back.view().covers("empty"));
    assert!(
        view.covers("empty"),
        "a view keeps the coverage it was taken with"
    );
}

/// `finish` indexes exactly the rows added, in word order, for shuffled,
/// clustered, descending and duplicate-heavy input.
#[test]
fn a_run_holds_every_row_in_word_order() {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let shuffled: Vec<i64> = (0..3_000)
        .map(|_| (next() % 100_000).cast_signed())
        .collect();
    let duplicates: Vec<i64> = (0..3_000).map(|_| (next() % 7).cast_signed()).collect();
    for (name, keys) in [
        ("shuffled", shuffled),
        ("clustered", (0..3_000).collect::<Vec<i64>>()),
        ("descending", (0..3_000).rev().collect()),
        ("duplicates", duplicates),
    ] {
        let mut builder = RunBuilder::new(encoder());
        for (batch, chunk) in keys.chunks(97).enumerate() {
            builder
                .add_batch("f", (batch * 97) as u64, &column(chunk))
                .expect("add");
        }
        let run = builder.finish().expect("finish");
        let mut got: Vec<(u64, u64)> = Vec::new();
        run.for_each_row(|word, _, position| got.push((word, position)));
        let mut expected: Vec<(u64, u64)> = keys
            .iter()
            .enumerate()
            .map(|(position, &key)| (word(key), position as u64))
            .collect();
        expected.sort_unstable();
        assert_eq!(got, expected, "{name}");
    }
}

#[test]
fn writes_and_compactions_match_a_model() {
    const KEYS: i64 = 50;
    for seed in 0..20 {
        let mut rng = StdRng::seed_from_u64(seed);
        let index = TieredIndex::new(encoder());
        let mut model = Model::default();
        let mut live: BTreeSet<String> = BTreeSet::new();
        let mut next_file = 0;
        for _ in 0..60 {
            match rng.random_range(0..7) {
                // A write produces files and a run.
                0..=3 | 6 => {
                    let mut builder = RunBuilder::new(encoder());
                    let mut keys: Vec<i64> = (0..rng.random_range(0..40))
                        .map(|_| rng.random_range(0..KEYS))
                        .collect();
                    for _ in 0..rng.random_range(1..4) {
                        let file = format!("f{next_file}");
                        next_file += 1;
                        let take = keys.len().min(rng.random_range(0..30));
                        let batch: Vec<i64> = keys.drain(..take).collect();
                        builder
                            .add_batch(&file, 0, &column(&batch))
                            .expect("add batch");
                        for (position, &k) in (0_u64..).zip(&batch) {
                            model
                                .rows
                                .entry(k)
                                .or_default()
                                .insert((file.clone(), position));
                        }
                        live.insert(file);
                    }
                    // Anything left over goes into one last file.
                    let file = format!("f{next_file}");
                    next_file += 1;
                    builder
                        .add_batch(&file, 0, &column(&keys))
                        .expect("add batch");
                    for (position, &k) in (0_u64..).zip(&keys) {
                        model
                            .rows
                            .entry(k)
                            .or_default()
                            .insert((file.clone(), position));
                    }
                    live.insert(file);
                    index.publish(vec![builder.finish().expect("run")], &[]);
                }
                // Background run maintenance.
                4 => while index.merge_step().expect("merge") {},
                // A compaction rewrites some live files into one new file.
                _ => {
                    let victims: Vec<String> = live
                        .iter()
                        .filter(|_| rng.random_bool(0.4))
                        .cloned()
                        .collect();
                    // The victims' rows leave the live set; the rewritten
                    // file below holds new rows of its own.
                    for rows in model.rows.values_mut() {
                        rows.retain(|(file, _)| !victims.contains(file));
                    }
                    for victim in &victims {
                        live.remove(victim);
                    }
                    let file = format!("f{next_file}");
                    next_file += 1;
                    let rewritten: Vec<i64> = (0..rng.random_range(0..30))
                        .map(|_| rng.random_range(0..KEYS))
                        .collect();
                    let mut builder = RunBuilder::new(encoder());
                    builder
                        .add_batch(&file, 0, &column(&rewritten))
                        .expect("add batch");
                    for (position, &k) in (0_u64..).zip(&rewritten) {
                        model
                            .rows
                            .entry(k)
                            .or_default()
                            .insert((file.clone(), position));
                    }
                    live.insert(file);
                    let retired: Vec<&str> = victims.iter().map(String::as_str).collect();
                    index.publish(vec![builder.finish().expect("run")], &retired);
                }
            }
            check(&index, &model, &live, KEYS);
        }
    }
}

#[test]
fn a_run_is_retired_only_when_all_its_files_are() {
    let index = TieredIndex::new(encoder());
    let mut builder = RunBuilder::new(encoder());
    builder.add_batch("a", 0, &column(&[1, 2])).expect("a");
    builder.add_batch("b", 0, &column(&[1])).expect("b");
    index.publish(vec![builder.finish().expect("run")], &[]);
    index.publish(Vec::new(), &["a"]);
    assert_eq!(index.view().runs(), 1, "b is still live");
    index.publish(Vec::new(), &["b"]);
    assert_eq!(index.view().runs(), 0);
}

#[test]
fn a_followed_run_covers_a_file_that_becomes_live_later() {
    let index = TieredIndex::new(encoder());
    let mut builder = RunBuilder::new(encoder());
    for file in ["a", "b"] {
        builder.add_batch(file, 0, &column(&[37])).expect("batch");
    }
    let merged = builder.finish().expect("run");
    index.publish_followed(vec![merged], &HashSet::from(["a"]));
    let previous = index.view();
    let candidates = |view: &IndexView| {
        let mut candidates = Vec::new();
        view.candidates(&encoded(37), |row| {
            candidates.push((row.file.to_string(), row.position));
        });
        candidates.sort_unstable();
        candidates
    };
    assert_eq!(candidates(&previous), [("a".to_string(), 0)]);
    assert!(index.reconcile_followed(&HashSet::from(["a", "b"])));
    assert_eq!(
        candidates(&index.view()),
        [("a".to_string(), 0), ("b".to_string(), 0)]
    );
    assert_eq!(candidates(&previous), [("a".to_string(), 0)]);
}

#[test]
fn reconcile_retires_files_seen_live_and_then_gone() {
    let index = TieredIndex::new(encoder());
    index.publish(vec![run_of("a", &[1]), run_of("b", &[2])], &[]);
    let live = |names: &[&'static str]| {
        names
            .iter()
            .copied()
            .collect::<std::collections::HashSet<&str>>()
    };
    // `b` is written but not visible yet: never seen, so kept.
    assert_eq!(index.reconcile(&live(&["a"])), 0);
    assert_eq!(index.view().runs(), 2);
    // Both visible, then a refresh replaces them with `c`.
    assert_eq!(index.reconcile(&live(&["a", "b"])), 0);
    index.publish(vec![run_of("c", &[3])], &[]);
    assert_eq!(index.reconcile(&live(&["c"])), 2);
    let view = index.view();
    assert_eq!(view.runs(), 1);
    let mut found = Vec::new();
    for k in 1..=3 {
        view.candidates(&encoded(k), |c| found.push((k, format!("{c:?}"))));
    }
    assert_eq!(found.len(), 1, "only c's key remains: {found:?}");
    // Unchanged file sets change nothing.
    assert_eq!(index.reconcile(&live(&["c"])), 0);
}

#[test]
fn publish_visible_retires_files_already_gone() {
    let index = TieredIndex::new(encoder());
    let mut builder = RunBuilder::new(encoder());
    builder.add_batch("a", 0, &column(&[1])).expect("batch");
    builder.add_batch("b", 0, &column(&[2])).expect("batch");
    let live = |names: &[&'static str]| names.iter().copied().collect::<HashSet<&str>>();
    // `b` was compacted away before the run was published.
    index.publish_visible(vec![builder.finish().expect("run")], &live(&["a", "c"]));
    let view = index.view();
    assert!(view.covers("a"));
    assert!(
        !view.covers("b"),
        "a file gone before publish is never covered"
    );
    // `a` was seen at publish, so leaving the set retires it and drops the run.
    assert_eq!(index.reconcile(&live(&["c"])), 1);
    assert_eq!(index.view().runs(), 0);
    // A run with no live file is not published at all.
    index.publish_visible(vec![run_of("d", &[4])], &live(&["c"]));
    assert_eq!(index.view().runs(), 0);
}

#[test]
fn unseen_files_are_retired_after_the_grace() {
    let index = TieredIndex::new(encoder());
    let mut builder = RunBuilder::new(encoder());
    builder.add_batch("never", 0, &column(&[1])).expect("batch");
    index.publish(vec![builder.finish().expect("run")], &[]);
    let live: HashSet<&str> = std::iter::once("other").collect();
    for _ in 1..UNSEEN_GRACE {
        assert_eq!(index.reconcile(&live), 0);
        assert!(index.view().covers("never"), "kept within the grace");
    }
    assert_eq!(index.reconcile(&live), 1);
    assert_eq!(index.view().runs(), 0);
}

#[test]
fn rejects_positions_beyond_forty_bits() {
    let mut builder = RunBuilder::new(encoder());
    assert!(matches!(
        builder.add_batch("a", POSITION_MASK, &column(&[1, 2])),
        Err(Error::Position { .. })
    ));
    builder
        .add_batch("a", POSITION_MASK, &column(&[1]))
        .expect("the largest position is accepted");
    // A first position so large that adding the row count overflows is
    // refused, not wrapped into range.
    assert!(matches!(
        builder.add_batch("a", u64::MAX, &column(&[1, 2])),
        Err(Error::Position {
            position: u64::MAX,
            ..
        })
    ));
    // A refused batch adds no file, so a run cannot claim to cover a
    // file whose rows it does not hold.
    let mut refused = RunBuilder::new(encoder());
    assert!(
        refused
            .add_batch("b", POSITION_MASK, &column(&[1, 2]))
            .is_err()
    );
    assert!(
        refused.files().is_empty(),
        "a refused batch's file is registered: {:?}",
        refused.files()
    );
}

mod merge {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use arrow_array::Int64Array;
    use parking_lot::Mutex;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::super::*;
    use crate::test_support::{encoded, encoder};

    fn visible(view: &IndexView, k: i64) -> bool {
        let mut found = false;
        view.candidates(&encoded(k), |_| found = true);
        found
    }

    /// A merger loops while a writer publishes one-key runs and retires some
    /// of their files. A key whose file was never retired stays visible in
    /// every view, and at the end exactly those keys are.
    #[test]
    fn merges_racing_writes_and_retirements_keep_live_rows_only() {
        const RUNS: usize = 1_500;
        let index = TieredIndex::new(encoder());
        let committed = AtomicUsize::new(0);
        let retired: Mutex<BTreeSet<usize>> = Mutex::new(BTreeSet::new());
        let stop = AtomicBool::new(false);
        let merges = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    if index.merge_step().expect("merge") {
                        merges.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
            for reader in 0..3 {
                let (index, committed, retired, stop) = (&index, &committed, &retired, &stop);
                scope.spawn(move || {
                    let mut rng = StdRng::seed_from_u64(reader);
                    while !stop.load(Ordering::Relaxed) {
                        let upto = committed.load(Ordering::Acquire);
                        if upto == 0 {
                            continue;
                        }
                        let k = rng.random_range(0..upto);
                        // Retirements only happen to keys below `upto`; check
                        // the set before taking the view, so a key seen as
                        // unretired was unretired when the view was taken.
                        if retired.lock().contains(&k) {
                            continue;
                        }
                        let view = index.view();
                        if !retired.lock().contains(&k) {
                            assert!(
                                visible(&view, i64::try_from(k).expect("key")),
                                "live key {k} lost"
                            );
                        }
                    }
                });
            }
            let mut rng = StdRng::seed_from_u64(99);
            for r in 0..RUNS {
                let mut builder = RunBuilder::new(encoder());
                let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![
                    i64::try_from(r).expect("key"),
                ]))];
                builder
                    .add_batch(&format!("f{r}"), 0, &columns)
                    .expect("batch");
                index.publish(vec![builder.finish().expect("run")], &[]);
                committed.store(r + 1, Ordering::Release);
                if r > 0 && rng.random_bool(0.3) {
                    let victim = rng.random_range(0..r);
                    let newly = retired.lock().insert(victim);
                    if newly {
                        index.publish(Vec::new(), &[&format!("f{victim}")]);
                    }
                }
            }
            stop.store(true, Ordering::Relaxed);
        });
        assert!(merges.load(Ordering::Relaxed) > 20, "the merger barely ran");
        while index.merge_step().expect("merge") {}
        let view = index.view();
        let retired = retired.into_inner();
        for r in 0..RUNS {
            assert_eq!(
                visible(&view, i64::try_from(r).expect("key")),
                !retired.contains(&r),
                "key {r}"
            );
        }
        assert!(
            view.runs() < 40,
            "{} runs remain after merging",
            view.runs()
        );
    }
}

/// A run holds the words of the encoder that built it. A nullable field encodes
/// each value behind a validity byte, so the same string has another word under
/// a `NOT NULL` field: a run built while the column was `NOT NULL` and
/// published into an index of the column made nullable would cover its files
/// while matching none of their keys, and a lookup would miss their rows. Such
/// a run, persisted and read back, is refused, its files are left uncovered so
/// a reader scans them, and a run of the index's own encoding is published.
#[test]
fn a_run_of_another_encoding_is_not_published() {
    let utf8 = |nullable| {
        KeyEncoder::new(vec![KeyField::new(DataType::Utf8, nullable)]).expect("utf8 key")
    };
    let (strict, nullable) = (utf8(false), utf8(true));
    assert_eq!(strict.word_identity(), utf8(false).word_identity());
    assert_ne!(strict.word_identity(), nullable.word_identity());
    let int64 = KeyEncoder::new(vec![KeyField::new(DataType::Int64, false)]).expect("int64 key");
    let exact = int64.word_identity();
    assert_ne!(
        exact,
        int64.with_word_bits(64).word_identity(),
        "an encoder giving keys their own bytes and one hashing them must differ"
    );
    let columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec!["a", "b"]))];
    let run = |encoder: &KeyEncoder, file: &str| {
        let mut builder = RunBuilder::new(encoder.clone());
        builder.add_batch(file, 0, &columns).expect("add");
        IndexRun::from_bytes(&builder.finish().expect("finish").to_bytes()).expect("round trip")
    };
    let stale = run(&strict, "stale");
    assert_eq!(stale.encoding(), strict.word_identity());

    let index = TieredIndex::new(nullable.clone());
    index.publish(vec![stale], &[]);
    assert!(
        !index.view().covers("stale"),
        "a run of another encoding must not cover its files"
    );
    index.publish(vec![run(&nullable, "own")], &[]);
    assert!(index.view().covers("own"));
    let bound = nullable.bind(&columns).expect("bind");
    let mut key = Vec::new();
    bound.encode_row(0, &mut key);
    let mut found = Vec::new();
    index.candidates(&key, |candidate| {
        found.push((candidate.file.to_string(), candidate.position));
    });
    assert_eq!(found, vec![("own".to_string(), 0)]);
}

/// Each live file is covered by one run, so a lookup returns each of its rows
/// once. A run over a file another live run already covers (a write's run and
/// a read-back of the same file, both finishing) is not published, whether
/// that run was published before or alongside it; a run with any such file is
/// refused whole, so its other files stay uncovered and are read in full.
#[test]
fn a_file_is_covered_by_one_run_only() {
    let candidates = |index: &TieredIndex, key: i64| {
        let mut found = Vec::new();
        index.candidates(&encoded(key), |candidate| {
            found.push((candidate.file.to_string(), candidate.position));
        });
        found
    };
    let one = vec![("same".to_string(), 0)];

    let index = TieredIndex::new(encoder());
    index.publish(vec![run_of("same", &[11])], &[]);
    index.publish(vec![run_of("same", &[11])], &[]);
    assert_eq!(candidates(&index, 11), one, "published one after the other");
    assert_eq!(index.view().runs(), 1);

    let index = TieredIndex::new(encoder());
    index.publish(vec![run_of("same", &[11]), run_of("same", &[11])], &[]);
    assert_eq!(candidates(&index, 11), one, "published together");

    let index = TieredIndex::new(encoder());
    index.publish(vec![run_of("same", &[11])], &[]);
    let mut overlapping = RunBuilder::new(encoder());
    overlapping
        .add_batch("same", 0, &column(&[11]))
        .expect("add");
    overlapping
        .add_batch("other", 0, &column(&[12]))
        .expect("add");
    index.publish(vec![overlapping.finish().expect("finish")], &[]);
    assert_eq!(candidates(&index, 11), one, "a partly overlapping run");
    assert!(
        !index.view().covers("other"),
        "a refused run's other files stay uncovered"
    );
}

/// A merge keeps only the files still live when it starts. A file retired
/// from one run can be covered again by a later run (a write that becomes
/// visible after its grace ran out, then indexed by a read-back), and a merged
/// run naming it twice would be one its own reader rejects.
#[test]
fn a_merge_drops_retired_files_from_the_merged_run() {
    let index = TieredIndex::new(encoder());
    let mut builder = RunBuilder::new(encoder());
    builder.add_batch("same", 0, &column(&[11])).expect("add");
    builder.add_batch("keep", 0, &column(&[12])).expect("add");
    index.publish(vec![builder.finish().expect("finish")], &[]);
    index.publish(vec![], &["same"]);
    index.publish(vec![run_of("same", &[13])], &[]);
    assert!(index.merge_all().expect("merge"));
    let runs = index.view().run_list();
    assert_eq!(runs.len(), 1);
    let merged = &runs[0];
    let mut names: Vec<&str> = merged.files().iter().map(AsRef::as_ref).collect();
    names.sort_unstable();
    assert_eq!(names, vec!["keep", "same"], "the retired file is not kept");
    let restored = IndexRun::from_bytes(&merged.to_bytes()).expect("the merged run reads back");
    assert_eq!(restored.len(), merged.len());
    let found = |key: i64| {
        let mut found = Vec::new();
        index.candidates(&encoded(key), |candidate| {
            found.push((candidate.file.to_string(), candidate.position));
        });
        found
    };
    assert_eq!(
        found(11),
        Vec::<(String, u64)>::new(),
        "a retired file's row"
    );
    assert_eq!(found(12), vec![("keep".to_string(), 0)]);
    assert_eq!(found(13), vec![("same".to_string(), 0)]);
}

/// A budget that answers as it is told and records what it was asked: the
/// bytes, and for a reservation how many runs the index held at the time.
struct Asked<'a> {
    index: &'a TieredIndex,
    largest: usize,
    reserve: bool,
    reserved: Vec<(usize, usize)>,
}

impl<'a> Asked<'a> {
    fn answering(index: &'a TieredIndex, reserve: bool) -> Self {
        Self {
            index,
            largest: usize::MAX,
            reserve,
            reserved: Vec::new(),
        }
    }

    /// A budget that reserves what it is asked, for merges of runs that keep
    /// at most `largest` bytes between them.
    fn bounded(index: &'a TieredIndex, largest: usize) -> Self {
        Self {
            largest,
            ..Self::answering(index, true)
        }
    }
}

impl MergeBudget for Asked<'_> {
    fn largest(&self) -> usize {
        self.largest
    }

    fn reserve(&mut self, bytes: usize) -> bool {
        self.reserved.push((bytes, self.index.view().runs()));
        self.reserve
    }
}

/// Every row of `runs`' files in `live`, as `(word, file, position)`, sorted.
fn live_rows(runs: &[Arc<IndexRun>], live: &BTreeSet<&str>) -> Vec<(u64, String, u64)> {
    let mut rows = Vec::new();
    for run in runs {
        run.for_each_row(|word, file, position| {
            if live.contains(file) {
                rows.push((word, file.to_string(), position));
            }
        });
    }
    rows.sort();
    rows
}

/// A merge step asks its budget once it has counted the merged run, with
/// exactly that run's bytes, while its sources are still in the index.
/// Refused, the index keeps exactly the runs it had.
#[test]
fn a_merge_step_merges_only_when_its_budget_reserves_its_run() {
    let index = TieredIndex::new(encoder());
    // Three keys of each run are its own; 100 and 101 are in all four, so
    // the merged run holds fewer words than its sources do.
    let runs: Vec<IndexRun> = (0..4_i64)
        .map(|run| {
            run_of(
                &format!("f{run}"),
                &[run * 10, run * 10 + 1, run * 10 + 2, 100, 101, 100],
            )
        })
        .collect();
    let source_bytes: usize = runs.iter().map(IndexRun::heap_bytes).sum();
    index.publish(runs, &[]);
    let before = index.view().run_list();
    let unchanged = |what: &str| {
        let after = index.view().run_list();
        assert_eq!(after.len(), 4, "{what}");
        assert!(
            before.iter().zip(&after).all(|(a, b)| Arc::ptr_eq(a, b)),
            "{what}: the same four runs"
        );
    };

    let mut unreserved = Asked::answering(&index, false);
    assert!(
        !index.merge_step_within(&mut unreserved).expect("no error"),
        "a step whose run was not reserved did nothing"
    );
    let [(merged_bytes, 4)] = unreserved.reserved[..] else {
        panic!(
            "one reservation, asked with the four runs in place: {:?}",
            unreserved.reserved
        );
    };
    assert!(
        merged_bytes < source_bytes,
        "the merged run stores the shared keys once: {merged_bytes} of {source_bytes} bytes"
    );
    unchanged("not reserved");

    let mut granted = Asked::answering(&index, true);
    assert!(index.merge_step_within(&mut granted).expect("merge"));
    assert_eq!(
        granted.reserved,
        [(merged_bytes, 4)],
        "the same count, asked before the merged run replaced its sources"
    );
    let merged = index.view().run_list();
    assert_eq!(merged.len(), 1);
    assert_eq!(
        merged[0].heap_bytes(),
        merged_bytes,
        "the merged run takes exactly the bytes that were reserved for it"
    );
    let live: BTreeSet<&str> = ["f0", "f1", "f2", "f3"].into();
    assert_eq!(live_rows(&merged, &live), live_rows(&before, &live));
    for key in [0, 12, 21, 32, 100, 101] {
        let mut found = Vec::new();
        index.candidates(&encoded(key), |candidate| {
            found.push((candidate.file.to_string(), candidate.position));
        });
        found.sort();
        let expected: Vec<(String, u64)> = match key {
            100 => (0..4)
                .flat_map(|run| [(format!("f{run}"), 3), (format!("f{run}"), 5)])
                .collect(),
            101 => (0..4).map(|run| (format!("f{run}"), 4)).collect(),
            _ => vec![(
                format!("f{}", key / 10),
                u64::try_from(key % 10).expect("a row"),
            )],
        };
        assert_eq!(found, expected, "key {key}");
    }
}

/// `runs` runs of `files` files each, fifty keys a file: file `f` of run `r`
/// is named `r{r}f{f}`, and no two files share a key.
fn runs_of_files(runs: i64, files: i64) -> Vec<IndexRun> {
    (0..runs)
        .map(|run| {
            let mut builder = RunBuilder::new(encoder());
            for file in 0..files {
                let keys: Vec<i64> = (0..50).map(|key| run * 1_000 + file * 100 + key).collect();
                builder
                    .add_batch(&format!("r{run}f{file}"), 0, &column(&keys))
                    .expect("add");
            }
            builder.finish().expect("finish")
        })
        .collect()
}

/// A budget with `free` bytes of room, which records what it was asked.
struct Room {
    free: usize,
    reserved: Vec<usize>,
}

impl Room {
    fn of(free: usize) -> Self {
        Self {
            free,
            reserved: Vec::new(),
        }
    }
}

impl MergeBudget for Room {
    fn largest(&self) -> usize {
        usize::MAX
    }

    fn reserve(&mut self, bytes: usize) -> bool {
        self.reserved.push(bytes);
        bytes <= self.free
    }
}

/// The run of `runs` that names exactly `files`.
fn run_over<'a>(runs: &'a [Arc<IndexRun>], files: &[&str]) -> &'a Arc<IndexRun> {
    runs.iter()
        .find(|run| {
            run.files()
                .iter()
                .map(AsRef::as_ref)
                .eq(files.iter().copied())
        })
        .unwrap_or_else(|| panic!("no run over {files:?}"))
}

/// With no merge due, a run that has lost at least a quarter of its rows is
/// rewritten alone without them: the one that gives the most back first,
/// each reserved at exactly its new size. A run that lost fewer is left as it
/// is.
#[test]
fn a_run_that_lost_a_quarter_of_its_rows_is_rewritten_without_them() {
    let index = TieredIndex::new(encoder());
    index.publish(runs_of_files(3, 5), &[]);
    let before = index.view().run_list();
    // Of five files of fifty rows each, the first run loses two, the second
    // three, the third one.
    index.publish(vec![], &["r0f0", "r0f1", "r1f0", "r1f1", "r1f3", "r2f2"]);
    let live: BTreeSet<&str> = [
        "r0f2", "r0f3", "r0f4", "r1f2", "r1f4", "r2f0", "r2f1", "r2f3", "r2f4",
    ]
    .into();
    let rows = live_rows(&before, &live);
    assert_eq!(rows.len(), 450, "fifty rows of each of the nine live files");
    assert!(index.rewrite_due());

    let mut asked = Asked::answering(&index, true);
    assert!(index.merge_step_within(&mut asked).expect("rewrite"));
    assert!(index.rewrite_step_within(&mut asked).expect("rewrite"));
    assert!(
        !index.rewrite_due(),
        "no run is left that lost a quarter of its rows"
    );
    assert!(
        !index.merge_step_within(&mut asked).expect("no error"),
        "the run that lost one file of five is left as it is"
    );
    assert!(!index.rewrite_step_within(&mut asked).expect("no error"));

    let after = index.view().run_list();
    assert_eq!(after.len(), 3);
    assert!(
        Arc::ptr_eq(
            run_over(&after, &["r2f0", "r2f1", "r2f2", "r2f3", "r2f4"]),
            &before[2]
        ),
        "the third run is the same run"
    );
    assert_eq!(
        asked.reserved,
        [
            (run_over(&after, &["r1f2", "r1f4"]).heap_bytes(), 3),
            (run_over(&after, &["r0f2", "r0f3", "r0f4"]).heap_bytes(), 3),
        ],
        "the run that lost three of its five files first, each at exactly its new size, and \
         nothing asked for the third"
    );
    assert_eq!(
        live_rows(&after, &live),
        rows,
        "every live row, and no other"
    );
    for files in [&["r1f2", "r1f4"][..], &["r0f2", "r0f3", "r0f4"][..]] {
        let run = run_over(&after, files);
        assert_eq!(run.len(), 50 * files.len(), "fifty rows a file");
        let restored = IndexRun::from_bytes(&run.to_bytes()).expect("a rewritten run reads back");
        assert_eq!(restored.to_bytes(), run.to_bytes());
    }
}

/// A merge the budget has no room for gives way to the rewrite of a run
/// that lost half its files, which takes less; with room, the merge is made
/// from the count kept when it was refused, and keeps every live row.
#[test]
fn a_merge_without_room_gives_way_to_a_rewrite() {
    let index = TieredIndex::new(encoder());
    let runs = runs_of_files(4, 4);
    let one_run = runs[1].heap_bytes();
    index.publish(runs, &[]);
    let before = index.view().run_list();
    // The first run loses three of its four files.
    index.publish(vec![], &["r0f0", "r0f1", "r0f2"]);
    let live: BTreeSet<&str> = (0..4)
        .flat_map(|run| (0..4).map(move |file| (run, file)))
        .filter(|&(run, file)| run != 0 || file == 3)
        .map(|(run, file)| before[run].files()[file].as_ref())
        .collect();
    let rows = live_rows(&before, &live);
    assert_eq!(
        rows.len(),
        650,
        "fifty rows of each of the thirteen live files"
    );

    // Room for one whole run: less than the merge of four, more than the
    // quarter the first run keeps.
    let mut tight = Room::of(one_run);
    assert!(index.merge_step_within(&mut tight).expect("rewrite"));
    let rewritten = index.view().run_list();
    assert_eq!(rewritten.len(), 4, "no merge was made");
    let small = run_over(&rewritten, &["r0f3"]);
    assert_eq!(small.len(), 50, "the fifty rows of the file it keeps");
    let [merge, rewrite] = tight.reserved[..] else {
        panic!("the merge, then the rewrite: {:?}", tight.reserved);
    };
    assert!(merge > one_run, "the merge of {merge} bytes had no room");
    assert_eq!(rewrite, small.heap_bytes(), "the rewrite at its exact size");
    assert_eq!(live_rows(&rewritten, &live), rows);

    assert!(
        !index.merge_step_within(&mut tight).expect("no error"),
        "still no room for the merge, and nothing left to rewrite"
    );
    let [_, _, merge_again] = tight.reserved[..] else {
        panic!("only the merge was asked for: {:?}", tight.reserved);
    };
    assert!(merge_again > one_run);
    assert_eq!(index.view().runs(), 4);

    let mut roomy = Room::of(usize::MAX);
    assert!(index.merge_step_within(&mut roomy).expect("merge"));
    let merged = index.view().run_list();
    assert_eq!(merged.len(), 1);
    assert_eq!(
        roomy.reserved,
        [merge_again],
        "the count kept from the refusal"
    );
    assert_eq!(merged[0].heap_bytes(), merge_again, "and it is exact");
    assert_eq!(
        live_rows(&merged, &live),
        rows,
        "every live row, and no other"
    );
}

/// A run over `files`, each `(name, keys)`: one row per key, at the position
/// the key is given at.
fn run_of_keys(files: &[(&str, Vec<i64>)]) -> IndexRun {
    let mut builder = RunBuilder::new(encoder());
    for (file, keys) in files {
        builder.add_batch(file, 0, &column(keys)).expect("add");
    }
    builder.finish().expect("finish")
}

/// The rows of each of `run`'s files, counted by reading every row.
fn rows_by_file(run: &IndexRun) -> Vec<u64> {
    let mut rows = vec![0_u64; run.files().len()];
    run.for_each_row(|_, file, _| {
        let at = run
            .files()
            .iter()
            .position(|name| &**name == file)
            .expect("one of the run's files");
        rows[at] += 1;
    });
    rows
}

/// A run knows the rows of each of its files however it was made: built,
/// read back (counted when first asked), merged without a retired file, or
/// rewritten without one. A merge or a rewrite weighs the run's retired files
/// by them.
#[test]
fn a_run_counts_the_rows_of_each_file() {
    // Files of 300, 7 and 40 rows; `b`'s keys are all `a`'s too, so their
    // words hold rows of both files.
    let built = run_of_keys(&[
        ("a", (0..300).collect()),
        ("b", (0..7).collect()),
        ("c", (1_000..1_040).collect()),
    ]);
    assert_eq!(built.counted_file_rows(), Some(&[300, 7, 40][..]));
    assert_eq!(rows_by_file(&built), [300, 7, 40]);
    let read_back = IndexRun::from_bytes(&built.to_bytes()).expect("reads back");
    assert_eq!(
        read_back.counted_file_rows(),
        None,
        "reading a run back does not count it"
    );
    assert_eq!(read_back.heap_bytes(), built.heap_bytes());
    assert_eq!(read_back.file_rows(), [300, 7, 40]);
    assert_eq!(read_back.counted_file_rows(), Some(&[300, 7, 40][..]));
    assert_eq!(read_back.heap_bytes(), built.heap_bytes());

    let index = TieredIndex::new(encoder());
    let other = run_of_keys(&[("d", (0..11).collect()), ("e", (500..520).collect())]);
    index.publish(vec![built, other], &[]);
    index.publish(vec![], &["a", "d"]);
    assert!(index.merge_all().expect("merge"));
    let [merged] = &index.view().run_list()[..] else {
        panic!("one run");
    };
    assert_eq!(merged.files().len(), 3);
    assert_eq!(
        merged.counted_file_rows(),
        Some(&[7, 40, 20][..]),
        "b, c and e keep every row"
    );
    assert_eq!(rows_by_file(merged), [7, 40, 20]);

    // `c` and `e` retire: 60 of the run's 67 rows.
    index.publish(vec![], &["c", "e"]);
    assert!(
        index
            .rewrite_step_within(&mut Asked::answering(&index, true))
            .expect("rewrite")
    );
    let [rewritten] = &index.view().run_list()[..] else {
        panic!("one run");
    };
    assert_eq!(rewritten.counted_file_rows(), Some(&[7][..]));
    assert_eq!(rows_by_file(rewritten), [7]);
}

/// The bytes of each of `index`'s runs, by the run's first file.
fn run_bytes(index: &TieredIndex) -> BTreeMap<String, Vec<u8>> {
    index
        .view()
        .run_list()
        .iter()
        .map(|run| (run.files()[0].to_string(), run.to_bytes()))
        .collect()
}

/// The first file of each of `index`'s runs that has the rows of each of its
/// files counted.
fn counted(index: &TieredIndex) -> Vec<String> {
    let mut counted: Vec<String> = index
        .view()
        .run_list()
        .iter()
        .filter(|run| run.counted_file_rows().is_some())
        .map(|run| run.files()[0].to_string())
        .collect();
    counted.sort();
    counted
}

/// Runs read back are not counted when they are read, published or looked
/// at: only a merge or a rewrite step counts one, and only one that has lost
/// a file. The steps then choose exactly as they do for the same runs built
/// in place, whose rows were counted as they were written.
#[test]
fn runs_read_back_are_counted_by_a_step_and_merge_and_rewrite_as_built_ones_do() {
    // Three runs: of files with 300, 7 and 40 rows; of 11 and 20; of 50.
    let runs = || {
        vec![
            run_of_keys(&[
                ("a", (0..300).collect()),
                ("b", (0..7).collect()),
                ("c", (1_000..1_040).collect()),
            ]),
            run_of_keys(&[("d", (0..11).collect()), ("e", (500..520).collect())]),
            run_of_keys(&[("f", (2_000..2_050).collect())]),
        ]
    };
    let built = TieredIndex::new(encoder());
    built.publish(runs(), &[]);
    let read_back = TieredIndex::new(encoder());
    read_back.publish(
        runs()
            .iter()
            .map(|run| IndexRun::from_bytes(&run.to_bytes()).expect("reads back"))
            .collect(),
        &[],
    );
    assert_eq!(counted(&built), ["a", "d", "f"]);
    assert_eq!(counted(&read_back), [""; 0]);

    // With every file live there is nothing to weigh: no step is due, a
    // step does nothing, and no run is read to be counted.
    for index in [&built, &read_back] {
        assert!(!index.rewrite_due());
        assert!(!index.merge_due(usize::MAX));
        assert!(
            !index
                .rewrite_step_within(&mut Asked::answering(index, true))
                .expect("rewrite")
        );
    }
    assert_eq!(counted(&read_back), [""; 0]);

    // `b` retires: 7 of the first run's 347 rows, far short of a quarter.
    // Built, the run is known not to be due. Read back, what it lost is not
    // known until a step counts it, so a step is due; the step counts that
    // run alone, rewrites nothing, and no step is due afterwards.
    for index in [&built, &read_back] {
        index.publish(vec![], &["b"]);
    }
    assert!(!built.rewrite_due());
    assert!(!built.merge_due(usize::MAX));
    assert!(read_back.rewrite_due(), "a step has to count the run");
    assert!(
        read_back.merge_due(usize::MAX),
        "a step has to count the run"
    );
    for index in [&built, &read_back] {
        assert!(
            !index
                .rewrite_step_within(&mut Asked::answering(index, true))
                .expect("rewrite")
        );
        assert!(!index.rewrite_due());
        assert!(!index.merge_due(usize::MAX));
    }
    assert_eq!(counted(&read_back), ["a"]);
    assert_eq!(run_bytes(&read_back), run_bytes(&built));

    // `e` retires: 20 of the second run's 31 rows. Both indexes rewrite
    // that run, to the same bytes, and leave the third as it was read.
    for index in [&built, &read_back] {
        index.publish(vec![], &["e"]);
        assert!(index.rewrite_due());
        assert!(
            index
                .rewrite_step_within(&mut Asked::answering(index, true))
                .expect("rewrite")
        );
        assert!(!index.rewrite_due());
    }
    let files = |index: &TieredIndex| -> BTreeSet<Vec<String>> {
        index
            .view()
            .run_list()
            .iter()
            .map(|run| run.files().iter().map(ToString::to_string).collect())
            .collect()
    };
    let expected: BTreeSet<Vec<String>> = [vec!["a", "b", "c"], vec!["d"], vec!["f"]]
        .into_iter()
        .map(|run| run.into_iter().map(String::from).collect())
        .collect();
    assert_eq!(files(&read_back), expected);
    assert_eq!(files(&built), expected);
    assert_eq!(run_bytes(&read_back), run_bytes(&built));
    assert_eq!(counted(&read_back), ["a", "d"], "`f`'s run lost nothing");

    // A merge of every run counts the runs it reads, and the two indexes
    // end on the same run.
    for index in [&built, &read_back] {
        assert!(index.merge_all().expect("merge all"));
    }
    assert_eq!(run_bytes(&read_back), run_bytes(&built));
    let [merged] = &read_back.view().run_list()[..] else {
        panic!("one run");
    };
    assert_eq!(
        merged.counted_file_rows().map(<[u64]>::to_vec),
        Some(rows_by_file(merged))
    );
    let by_file: BTreeMap<String, u64> = merged
        .files()
        .iter()
        .map(ToString::to_string)
        .zip(merged.file_rows().iter().copied())
        .collect();
    let expected: BTreeMap<String, u64> = [("a", 300), ("c", 40), ("d", 11), ("f", 50)]
        .into_iter()
        .map(|(file, rows)| (file.to_string(), rows))
        .collect();
    assert_eq!(by_file, expected, "each kept file keeps every row");
}

/// A merge step counts a run read back that has lost a file, as a rewrite
/// step does, whether the file retired after the run was published or was
/// already gone when it was: the step that finds nothing to merge or rewrite
/// asks its budget for nothing, and no step is due after it.
#[test]
fn a_merge_step_counts_a_run_read_back_that_lost_a_file() {
    let read_back = || {
        let built = run_of_keys(&[
            ("a", (0..300).collect()),
            ("b", (0..7).collect()),
            ("c", (1_000..1_040).collect()),
        ]);
        IndexRun::from_bytes(&built.to_bytes()).expect("reads back")
    };
    let live = |names: &[&'static str]| names.iter().copied().collect::<HashSet<&str>>();
    let retired_later = TieredIndex::new(encoder());
    retired_later.publish(vec![read_back()], &[]);
    retired_later.publish(vec![], &["b"]);
    // `b` was compacted away before the run was published.
    let gone_at_publish = TieredIndex::new(encoder());
    gone_at_publish.publish_visible(vec![read_back()], &live(&["a", "c"]));

    for index in [&retired_later, &gone_at_publish] {
        assert!(!index.view().covers("b"));
        // Kept out of the step: a filter rebuild is a step's work too.
        while index.rebuild_overfull_filter() {}
        assert_eq!(counted(index), [""; 0]);
        assert!(index.rewrite_due(), "a step has to count the run");
        assert!(index.merge_due(usize::MAX), "a step has to count the run");

        // 7 of the run's 347 rows are retired: nothing to merge or rewrite.
        let mut budget = Asked::answering(index, true);
        assert!(!index.merge_step_within(&mut budget).expect("merge step"));
        assert_eq!(budget.reserved, [], "nothing was built, so nothing asked");
        let [run] = &index.view().run_list()[..] else {
            panic!("one run");
        };
        assert_eq!(run.counted_file_rows(), Some(&[300, 7, 40][..]));
        assert!(!index.rewrite_due());
        assert!(!index.merge_due(usize::MAX));
    }

    // `a` leaves the files a reader sees: 307 of the 347 rows are retired
    // now, and the merge step, with no merge to make, rewrites the run.
    assert_eq!(gone_at_publish.reconcile(&live(&["c"])), 1);
    assert!(gone_at_publish.rewrite_due());
    let mut budget = Asked::answering(&gone_at_publish, true);
    assert!(
        gone_at_publish
            .merge_step_within(&mut budget)
            .expect("merge step")
    );
    assert_eq!(budget.reserved.len(), 1, "the rewritten run was reserved");
    let [rewritten] = &gone_at_publish.view().run_list()[..] else {
        panic!("one run");
    };
    assert_eq!(rewritten.files().len(), 1);
    assert_eq!(&*rewritten.files()[0], "c");
    assert_eq!(rewritten.counted_file_rows(), Some(&[40][..]));
    assert_eq!(rows_by_file(rewritten), [40]);
    assert!(!gone_at_publish.rewrite_due());
}

/// A run is rewritten for the rows it lost, not the files: with three small
/// files of four retired it keeps most of its rows and is left as it is, and
/// with only its one large file retired it is rewritten without it.
#[test]
fn a_rewrite_weighs_retired_files_by_their_rows() {
    let files = || {
        run_of_keys(&[
            ("large", (0..900).collect()),
            ("s0", (1_000..1_010).collect()),
            ("s1", (2_000..2_010).collect()),
            ("s2", (3_000..3_010).collect()),
        ])
    };
    // Three of four files, thirty of 930 rows.
    let index = TieredIndex::new(encoder());
    index.publish(vec![files()], &[]);
    let before = index.view().run_list();
    index.publish(vec![], &["s0", "s1", "s2"]);
    assert!(!index.rewrite_due());
    let mut asked = Asked::answering(&index, true);
    assert!(!index.rewrite_step_within(&mut asked).expect("no error"));
    assert!(!index.merge_step_within(&mut asked).expect("no error"));
    assert_eq!(asked.reserved, [], "nothing was counted or asked for");
    assert!(Arc::ptr_eq(&index.view().run_list()[0], &before[0]));

    // One of four files, 900 of 930 rows.
    let index = TieredIndex::new(encoder());
    index.publish(vec![files()], &[]);
    let before = index.view().run_list();
    index.publish(vec![], &["large"]);
    let live: BTreeSet<&str> = ["s0", "s1", "s2"].into();
    let rows = live_rows(&before, &live);
    assert_eq!(rows.len(), 30);
    assert!(index.rewrite_due());
    // A bound is on merges: it does not prevent a rewrite.
    let mut asked = Asked::bounded(&index, 0);
    assert!(index.rewrite_step_within(&mut asked).expect("rewrite"));
    let after = index.view().run_list();
    let [rewritten] = &after[..] else {
        panic!("one run");
    };
    assert_eq!(asked.reserved, [(rewritten.heap_bytes(), 1)]);
    assert!(rewritten.heap_bytes() * 4 < before[0].heap_bytes());
    assert_eq!(
        live_rows(&after, &live),
        rows,
        "every live row, and no other"
    );
    assert!(!index.rewrite_due());

    // Exactly a quarter of the rows: 225 of 900.
    let index = TieredIndex::new(encoder());
    index.publish(
        vec![run_of_keys(&[
            ("x", (0..675).collect()),
            ("y", (1_000..1_224).collect()),
            ("z", vec![5_000]),
        ])],
        &[],
    );
    index.publish(vec![], &["y"]);
    assert!(!index.rewrite_due(), "224 of 900 rows");
    index.publish(vec![], &["z"]);
    assert!(index.rewrite_due(), "225 of 900 rows");
}

/// Four runs of the test below: each two files of `distinct` rows of keys of
/// their own, and a file of `repeated` rows of one key. A row of the third
/// file takes far fewer bytes than a row of the others.
fn runs_of_unequal_rows(distinct: i64, repeated: usize) -> Vec<IndexRun> {
    (0..4_i64)
        .map(|run| {
            let mut builder = RunBuilder::new(encoder());
            for (file, name) in [(0, "a"), (1, "b")] {
                let keys: Vec<i64> = (0..distinct)
                    .map(|key| run * 1_000_000 + file * 100_000 + key)
                    .collect();
                builder
                    .add_batch(&format!("r{run}{name}"), 0, &column(&keys))
                    .expect("add");
            }
            let one = vec![run * 1_000_000 + 999_999; repeated];
            builder
                .add_batch(&format!("r{run}one"), 0, &column(&one))
                .expect("add");
            builder.finish().expect("finish")
        })
        .collect()
}

/// The bound is on the run a merge makes, counted, not on the estimate the
/// runs are picked by. Runs whose retired rows are small ones keep more bytes
/// than their share of rows says: their merge is picked, counted, found over
/// the bound and not made, the budget is not asked, and the merge is not due
/// again while the runs stay as they are, whatever is merged below them.
/// With the bound at the counted run's bytes the merge is made.
#[test]
fn a_merge_whose_counted_run_is_over_the_bound_is_not_made() {
    // Runs of 21,001 rows, a tier above the smallest.
    const DISTINCT: i64 = 9_000;
    const REPEATED: usize = 3_001;
    const ROWS: usize = 21_001;
    assert_eq!(tier(ROWS), 1);
    let retired = ["r0one", "r1one", "r2one", "r3one"];
    let index_of_the_runs = || {
        let index = TieredIndex::new(encoder());
        index.publish(runs_of_unequal_rows(DISTINCT, REPEATED), &[]);
        let before = index.view().run_list();
        assert!(before.iter().all(|run| run.len() == ROWS));
        index.publish(vec![], &retired);
        (index, before)
    };
    // The merged run of the four runs without their files of one key.
    let exact = {
        let (index, _) = index_of_the_runs();
        assert!(index.merge_all().expect("merge"));
        index.view().run_list()[0].heap_bytes()
    };

    // A third of each run's files and a seventh of its rows are retired, and
    // far less of its bytes: no run is rewritten.
    let (index, before) = index_of_the_runs();
    assert!(!index.rewrite_due());
    let bound = exact - 1;
    assert!(index.merge_due(bound), "picked by the estimate");
    let mut asked = Asked::bounded(&index, bound);
    assert!(
        !index.merge_step_within(&mut asked).expect("no error"),
        "a merge whose run is over the bound is not made"
    );
    assert_eq!(asked.reserved, [], "the budget is not asked for it");
    assert!(!index.merge_due(bound), "counted: it is not due");
    assert!(!index.merge_step_within(&mut asked).expect("no error"));

    // Four small runs are written and merged below them. The count of the
    // large runs is kept: their merge is still not due, and nothing reads
    // them again.
    let small: Vec<IndexRun> = (0..4_i64)
        .map(|run| {
            let keys: Vec<i64> = (0..10).map(|key| 9_000_000 + run * 100 + key).collect();
            run_of_keys(&[(&format!("s{run}"), keys)])
        })
        .collect();
    index.publish(small, &[]);
    assert!(index.merge_due(bound), "the small runs");
    assert!(index.merge_step_within(&mut asked).expect("merge"));
    // Asked once, with the index's eight runs in place.
    let [(small_bytes, 8)] = asked.reserved[..] else {
        panic!("one merge, of the small runs: {:?}", asked.reserved);
    };
    assert!(small_bytes < bound / 16);
    assert!(
        !index.merge_due(bound),
        "the large runs' count outlives a merge of other runs"
    );
    assert!(!index.merge_step_within(&mut asked).expect("no error"));
    assert_eq!(
        asked.reserved,
        [(small_bytes, 8)],
        "and nothing more is asked"
    );
    for then in &before {
        assert!(
            index
                .view()
                .run_list()
                .iter()
                .any(|now| Arc::ptr_eq(now, then)),
            "every large run is the same run"
        );
    }
    assert!(index.merge_due(exact), "a larger bound asks again");

    let mut asked = Asked::bounded(&index, exact);
    assert!(index.merge_step_within(&mut asked).expect("merge"));
    assert_eq!(asked.reserved, [(exact, 5)]);
    let after = index.view().run_list();
    assert_eq!(
        after.len(),
        2,
        "the merged large runs and the merged small ones"
    );
    assert!(after.iter().any(|run| run.heap_bytes() == exact));
    let live: BTreeSet<&str> = ["r0a", "r0b", "r1a", "r1b", "r2a", "r2b", "r3a", "r3b"].into();
    assert_eq!(live_rows(&after, &live), live_rows(&before, &live));
    assert_eq!(live_rows(&after, &live).len(), 72_000);

    // The runs are picked by what their rows say they keep, to the byte:
    // each run's bytes less its retired rows' share of them, rounded up. A
    // bound under that picks nothing, so nothing is read to be counted.
    let (index, before) = index_of_the_runs();
    let estimate: usize = before
        .iter()
        .map(|run| run.heap_bytes() - (run.heap_bytes() * REPEATED).div_ceil(ROWS))
        .sum();
    assert!(
        before
            .iter()
            .any(|run| !(run.heap_bytes() * REPEATED).is_multiple_of(ROWS)),
        "premise: the share is not a whole number of bytes"
    );
    assert!(
        estimate < exact - 1,
        "premise: the estimate of {estimate} bytes is under the {exact} the run takes"
    );
    assert!(!index.merge_due(estimate - 1));
    assert!(index.merge_due(estimate));
    assert!(
        index.merging.lock().merge.is_none(),
        "nothing is counted yet"
    );
}

/// With a bound, the runs an index holds grow with what it holds, not with
/// the number of writes: the smallest runs of a tier keep merging while their
/// merge is within the bound, so at most three runs of the tier that can no
/// longer merge hold a quarter of the bound or less. No merge makes a run
/// over the bound, and every row stays reachable.
#[test]
fn the_runs_of_a_bounded_index_grow_with_its_size_not_its_writes() {
    let index = TieredIndex::new(encoder());
    let write = |file: i64| {
        let keys: Vec<i64> = (0..64).map(|key| file * 1_000 + key).collect();
        run_of_keys(&[(&format!("w{file}"), keys)])
    };
    // Room for the merge of about thirty-two writes.
    let bound = {
        let index = TieredIndex::new(encoder());
        index.publish((0..16).map(write).collect(), &[]);
        assert!(index.merge_all().expect("merge"));
        index.view().run_list()[0].heap_bytes() * 2
    };

    let mut most = 0;
    for file in 0..200 {
        index.publish(vec![write(file)], &[]);
        let mut asked = Asked::bounded(&index, bound);
        while index.merge_step_within(&mut asked).expect("merge") {}
        assert!(asked.reserved.iter().all(|&(bytes, _)| bytes <= bound));
        most = most.max(index.view().runs());
    }
    let runs = index.view().run_list();
    assert!(runs.iter().all(|run| run.heap_bytes() <= bound));
    let mut writes: Vec<usize> = runs.iter().map(|run| run.len() / 64).collect();
    writes.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(
        writes,
        [31, 31, 31, 31, 31, 31, 13, 1],
        "200 writes in eight runs, six of them as large as the bound allows"
    );
    assert_eq!(most, 9, "the six full runs, and three that can still merge");
    let small = runs
        .iter()
        .filter(|run| run.heap_bytes() <= bound / MERGE_FANOUT)
        .count();
    assert_eq!(small, 1, "runs of a quarter of the bound or less");
    let mut rows = 0;
    for run in &runs {
        run.for_each_row(|_, _, _| rows += 1);
    }
    assert_eq!(rows, 200 * 64);
}

/// Runs that keep more than the budget's bound between them are left apart,
/// and the budget is not asked for them. The bound is on what the runs keep
/// (their bytes by their share of live files), a lower tier under it is
/// still merged, and it does not bound the rewrite of one run.
#[test]
fn a_merge_of_runs_that_keep_more_than_the_bound_is_not_made() {
    let index = TieredIndex::new(encoder());
    // Four runs of the second size tier, two files each.
    let per_file = i64::try_from(SMALLEST_TIER_ROWS / 2).expect("small") + 8;
    let large: Vec<IndexRun> = (0..4_i64)
        .map(|run| {
            let mut builder = RunBuilder::new(encoder());
            for file in 0..2_i64 {
                let first = 1_000_000 * (run + 1) + 100_000 * file;
                let keys: Vec<i64> = (first..first + per_file).collect();
                builder
                    .add_batch(&format!("b{run}f{file}"), 0, &column(&keys))
                    .expect("add");
            }
            builder.finish().expect("finish")
        })
        .collect();
    let bytes: Vec<usize> = large.iter().map(IndexRun::heap_bytes).collect();
    let kept: usize = bytes.iter().sum();
    index.publish(large, &[]);
    assert!(index.merge_due(kept), "four runs that keep {kept} bytes");
    assert!(!index.merge_due(kept - 1), "one byte under what they keep");

    let mut bounded = Asked::bounded(&index, kept - 1);
    assert!(!index.merge_step_within(&mut bounded).expect("no error"));
    assert_eq!(bounded.reserved, [], "and the budget was not asked");
    assert_eq!(index.view().runs(), 4);

    // Four runs of the first tier: these are merged, and then nothing is.
    index.publish(runs_of_files(4, 1), &[]);
    assert!(
        index.merge_due(kept - 1),
        "the lower tier is under the bound"
    );
    assert!(index.merge_step_within(&mut bounded).expect("merge"));
    assert_eq!(index.view().runs(), 5, "the four small runs are one");
    assert_eq!(bounded.reserved.len(), 1);
    assert!(!index.merge_due(kept - 1));
    assert!(!index.merge_step_within(&mut bounded).expect("no error"));
    assert_eq!(bounded.reserved.len(), 1, "the budget was not asked again");

    // The first file of each large run retires: what they keep halves.
    let before = index.view().run_list();
    index.publish(vec![], &["b0f0", "b1f0", "b2f0", "b3f0"]);
    let live: BTreeSet<&str> = ["b0f1", "b1f1", "b2f1", "b3f1"].into();
    let rows = live_rows(&before, &live);
    assert_eq!(rows.len(), 4 * usize::try_from(per_file).expect("small"));
    let halved: usize = bytes.iter().map(|bytes| bytes / 2 + bytes % 2).sum();
    assert!(index.merge_due(halved), "the runs keep {halved} bytes now");
    assert!(!index.merge_due(halved - 1));

    // Under the bound still, no merge is made; a run that lost half its
    // files is rewritten alone, which the bound does not prevent.
    let mut under = Asked::bounded(&index, halved - 1);
    assert!(index.merge_step_within(&mut under).expect("rewrite"));
    assert_eq!(index.view().runs(), 5, "a rewrite, not a merge");
    let [(rewritten, 5)] = under.reserved[..] else {
        panic!("one rewrite: {:?}", under.reserved);
    };
    assert!(
        rewritten < bytes[0],
        "the rewritten run of {rewritten} bytes holds one file of two"
    );

    let mut at = Asked::bounded(&index, halved);
    while index.rewrite_due() {
        assert!(index.rewrite_step_within(&mut at).expect("rewrite"));
    }
    assert!(index.merge_step_within(&mut at).expect("merge"));
    let after = index.view().run_list();
    assert_eq!(after.len(), 2, "the four large runs are one");
    assert_eq!(
        live_rows(&after, &live),
        rows,
        "every live row, and no other"
    );
}

/// The count of a merge that was not made is kept and asked with again, for
/// as long as the merge is of the same runs with the same files live; once a
/// source changes, the merge is counted again.
#[test]
fn a_merge_that_was_not_made_keeps_its_count_until_its_sources_change() {
    let index = TieredIndex::new(encoder());
    index.publish(runs_of_files(4, 5), &[]);
    let files: Vec<Arc<str>> = index
        .view()
        .run_list()
        .iter()
        .flat_map(|run| run.files().to_vec())
        .collect();

    let mut refusing = Asked::answering(&index, false);
    assert!(!index.merge_step_within(&mut refusing).expect("no error"));
    let [(counted, 4)] = refusing.reserved[..] else {
        panic!("one reservation: {:?}", refusing.reserved);
    };
    // Mark the kept count, so that asking with it can be told from counting
    // again: one word more than the merge holds.
    let marked = {
        let mut planned = index.merging.lock();
        let kept = planned.merge.as_mut().expect("the count is kept");
        assert_eq!(kept.size.heap_bytes(&files), counted);
        kept.size.words += 1;
        kept.size.heap_bytes(&files)
    };
    assert_ne!(marked, counted);
    assert!(!index.merge_step_within(&mut refusing).expect("no error"));
    assert_eq!(
        refusing.reserved,
        [(counted, 4), (marked, 4)],
        "asked with the kept count, not a new one"
    );
    assert!(index.merging.lock().merge.is_some(), "and it is kept again");

    // One file of one source retires, a fifth of its rows, so the run is not
    // rewritten alone: the kept count is of other sources.
    index.publish(vec![], &["r3f4"]);
    assert!(!index.rewrite_due());
    assert!(!index.merge_step_within(&mut refusing).expect("no error"));
    let [_, _, (recounted, 4)] = refusing.reserved[..] else {
        panic!("a third reservation: {:?}", refusing.reserved);
    };
    assert!(
        recounted < counted,
        "counted again without the retired file's fifty keys: {recounted} of {counted} bytes"
    );
    let mut granting = Asked::answering(&index, true);
    assert!(index.merge_step_within(&mut granting).expect("merge"));
    let merged = index.view().run_list();
    assert_eq!(granting.reserved, [(recounted, 4)]);
    assert_eq!(merged[0].heap_bytes(), recounted, "the true count");
    assert_eq!(merged[0].len(), 950, "fifty rows of each of nineteen files");
    assert!(
        index.merging.lock().merge.is_none(),
        "a merge made keeps no count"
    );
}

/// A merged run can hold more bytes than the runs it replaces: a row's
/// posting counts its file among the run's files, so in a run of more files
/// the gaps between one key's rows take more bytes. Counting the run before
/// it is built is what makes the reservation exact either way.
#[test]
fn a_merged_run_larger_than_its_sources_is_still_reserved_exactly() {
    let index = TieredIndex::new(encoder());
    // In each of four one-file runs, one key holds every 40th row of 4,000.
    // Alone in its file a gap of 40 rows takes one byte; among four files it
    // is 160 and takes two.
    let runs: Vec<IndexRun> = (0..4_i64)
        .map(|run| {
            let keys: Vec<i64> = (0..4_000_i64)
                .map(|row| {
                    if row % 40 == 0 {
                        run
                    } else {
                        1_000_000 * (run + 1) + row
                    }
                })
                .collect();
            run_of(&format!("f{run}"), &keys)
        })
        .collect();
    let source_bytes: usize = runs.iter().map(IndexRun::heap_bytes).sum();
    index.publish(runs, &[]);

    let mut asked = Asked::answering(&index, true);
    assert!(index.merge_step_within(&mut asked).expect("merge"));
    let merged = index.view().run_list();
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].len(), 16_000, "every row");
    assert_eq!(
        asked.reserved,
        [(merged[0].heap_bytes(), 4)],
        "exactly the merged run"
    );
    assert!(
        merged[0].heap_bytes() > source_bytes,
        "the merged run is the larger: {} bytes of {source_bytes}",
        merged[0].heap_bytes()
    );
}

/// A merge of runs whose keys repeat, within a run and across runs, with one
/// file retired: every key's rows come from several runs, interleaved, and
/// one source is read without the rows of its retired file. The merged run
/// holds exactly the live rows; it takes exactly the bytes counted for it,
/// in vectors allocated once at that size; and it reads back from its bytes
/// with the same rows.
#[test]
fn a_merge_of_repeated_keys_is_counted_exactly_and_keeps_every_live_row() {
    const KEYS: i64 = 1_000;
    const FILE_ROWS: i64 = 150_000;
    let index = TieredIndex::new(encoder());
    let mut runs = Vec::new();
    for run in 0..4_i64 {
        let mut builder = RunBuilder::new(encoder());
        for file in 0..2_i64 {
            // Each run starts its keys elsewhere, so a key's rows differ in
            // position from run to run.
            let keys: Vec<i64> = (0..FILE_ROWS)
                .map(|row| (row * 7 + run * 13 + file) % KEYS)
                .collect();
            builder
                .add_batch(&format!("r{run}f{file}"), 0, &column(&keys))
                .expect("add batch");
        }
        runs.push(builder.finish().expect("run"));
    }
    index.publish(runs, &[]);
    index.publish(vec![], &["r2f0"]);
    let before = index.view().run_list();
    let live: BTreeSet<&str> = ["r0f0", "r0f1", "r1f0", "r1f1", "r2f1", "r3f0", "r3f1"].into();
    let expected = live_rows(&before, &live);
    assert_eq!(expected.len(), 7 * 150_000);

    // The merge itself, as a step runs it over the runs it picks, in its
    // order (a file's id in the merged run follows from it, and so do the
    // bytes its rows take): counted, then written.
    let layers = index.layers.load_full();
    let picked = pick_merge(&layers.runs).expect("four runs of one tier");
    let sources: Vec<&RunEntry> = picked.iter().map(|&i| &layers.runs[i]).collect();
    let plan = MergePlan::new(&sources).expect("plan");
    let size = plan.size().expect("size");
    assert_eq!(size.words, 1_000);
    assert_eq!(size.rows, expected.len());
    let mut writer = RunWriter::sized(index.encoder().word_identity(), &size);
    let allocated = (
        writer.words.as_ptr(),
        writer.slots.as_ptr(),
        writer.postings.as_ptr(),
    );
    plan.feed(&mut writer).expect("write");
    assert_eq!(writer.size(), size, "the run written is the run counted");
    assert_eq!(
        (
            writer.words.as_ptr(),
            writer.slots.as_ptr(),
            writer.postings.as_ptr()
        ),
        allocated,
        "no vector was moved to grow"
    );
    assert_eq!(
        (
            writer.words.capacity(),
            writer.slots.capacity(),
            writer.postings.capacity()
        ),
        (size.words, size.words, size.postings.0),
        "each vector holds what it was allocated for, and no more"
    );
    assert!(
        size.postings.0 > 1 << 20,
        "the posting lists are most of the run: {} bytes",
        size.postings.0
    );

    let mut asked = Asked::answering(&index, true);
    assert!(index.merge_step_within(&mut asked).expect("merge"));
    let merged = index.view().run_list();
    assert_eq!(merged.len(), 1);
    assert_eq!(
        asked.reserved,
        [(merged[0].heap_bytes(), 4)],
        "exactly the merged run's bytes were reserved"
    );
    assert_eq!(merged[0].heap_bytes(), size.heap_bytes(merged[0].files()));
    assert!(
        live_rows(&merged, &live) == expected,
        "the live rows, and no other"
    );
    let mut names: Vec<&str> = merged[0].files().iter().map(AsRef::as_ref).collect();
    names.sort_unstable();
    assert_eq!(names, live.iter().copied().collect::<Vec<_>>());
    let restored =
        Arc::new(IndexRun::from_bytes(&merged[0].to_bytes()).expect("the merged run reads back"));
    assert!(
        live_rows(&[restored], &live) == expected,
        "the run read back from its bytes holds the same rows"
    );
}

/// A run asked to store one key's rows out of order, twice, or miscounted
/// refuses: stored so, a lookup would miss rows.
#[test]
fn a_word_whose_rows_are_out_of_order_or_miscounted_is_refused() {
    let refused = |count: usize, postings: &[u64]| {
        let mut writer = RunWriter::with_capacity(0, 1);
        let mut size = RunSize::default();
        let written = writer.word(7, count, postings.iter().copied());
        let counted = size.word(7, count, postings.iter().copied());
        assert_eq!(
            written.is_ok(),
            counted.is_ok(),
            "counting and writing agree on {postings:?}"
        );
        matches!(written, Err(Error::Disordered))
    };
    assert!(refused(2, &[9, 4]), "descending");
    assert!(refused(2, &[4, 4]), "one row twice");
    assert!(refused(3, &[4, 9]), "fewer rows than counted");
    assert!(refused(1, &[4, 9]), "more rows than counted, in a slot");
    assert!(refused(2, &[4, 9, 11]), "more rows than counted, in a list");
    assert!(refused(1, &[]), "no row");
    assert!(!refused(2, &[4, 9]));
    assert!(!refused(1, &[4]));
}

mod persist {
    use std::collections::BTreeMap;

    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use arrow_schema::DataType;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::super::*;
    use crate::KeyField;
    use crate::persist::Error;

    fn run(rng: &mut StdRng, rows: usize) -> IndexRun {
        let encoder = KeyEncoder::new(vec![
            KeyField::new(DataType::Int64, true),
            KeyField::new(DataType::Utf8, false),
        ])
        .expect("key types");
        let mut builder = RunBuilder::new(encoder);
        for file in 0..3 {
            let ids: Int64Array = (0..rows)
                .map(|_| rng.random_bool(0.9).then(|| rng.random_range(0..200_i64)))
                .collect();
            let names: StringArray = (0..rows)
                .map(|_| Some(["", "a", "a\0", "ab"][rng.random_range(0..4)]))
                .collect();
            let columns: Vec<ArrayRef> = vec![Arc::new(ids), Arc::new(names)];
            builder
                .add_batch(&format!("f{file}.vortex"), 0, &columns)
                .expect("add");
        }
        builder.finish().expect("finish")
    }

    fn contents(run: &IndexRun) -> BTreeMap<u64, Vec<(String, u64)>> {
        let mut out: BTreeMap<u64, Vec<(String, u64)>> = BTreeMap::new();
        run.for_each_row(|word, file, position| {
            out.entry(word)
                .or_default()
                .push((file.to_string(), position));
        });
        out
    }

    #[test]
    fn runs_round_trip_through_bytes() {
        let mut rng = StdRng::seed_from_u64(7);
        for rows in [0, 1, 50, 5_000] {
            let original = run(&mut rng, rows);
            let bytes = original.to_bytes();
            let restored = IndexRun::from_bytes(&bytes).expect("round trip");
            assert_eq!(contents(&original), contents(&restored), "{rows} rows");
            assert_eq!(restored.files(), original.files());
            // Lookups (filter included) answer the same.
            for (word, rows) in contents(&original) {
                let mut got = Vec::new();
                restored.lookup(word, |file, position| {
                    got.push((file.to_string(), position));
                });
                assert_eq!(got, rows);
            }
        }
    }

    #[test]
    fn corrupt_or_truncated_bytes_are_rejected() {
        let mut rng = StdRng::seed_from_u64(8);
        let bytes = run(&mut rng, 2_000).to_bytes();
        for at in [0, 5, 13, bytes.len() / 2, bytes.len() - 9, bytes.len() - 1] {
            let mut flipped = bytes.clone();
            flipped[at] ^= 0x10;
            assert!(
                IndexRun::from_bytes(&flipped).is_err(),
                "flip at {at} accepted"
            );
        }
        for len in [0, 10, 19, bytes.len() / 3, bytes.len() - 1] {
            assert!(
                IndexRun::from_bytes(&bytes[..len]).is_err(),
                "truncation to {len} accepted"
            );
        }
        // A run of another format version is rejected, not misread.
        let mut other = run(&mut rng, 10).to_bytes();
        other[4..8].copy_from_slice(&(crate::persist::VERSION + 1).to_le_bytes());
        assert_eq!(
            IndexRun::from_bytes(&other).err(),
            Some(Error::Format {
                kind: crate::persist::KIND_RUN
            })
        );
    }

    /// The bytes of a run over `files` built from these parts, sealed with a
    /// valid checksum, as a writer bug or a crafted file could leave them.
    fn sealed(
        files: &[&str],
        words: Vec<u64>,
        slots: Vec<u32>,
        postings: Vec<u8>,
        rows: usize,
    ) -> Vec<u8> {
        let files: Vec<Arc<str>> = files.iter().map(|&file| Arc::from(file)).collect();
        // The rows of each file are not stored, and these parts may be
        // damaged, so that nothing could count them.
        IndexRun::from_parts(
            0,
            files.into(),
            words.into(),
            slots.into(),
            postings.into(),
            rows,
            None,
        )
        .to_bytes()
    }

    /// A run of file `a` whose only word has `postings` as its posting stream.
    fn sealed_with_postings(postings: Vec<u8>, rows: usize) -> Vec<u8> {
        sealed(
            &["a"],
            vec![7],
            vec![word_proof::offset_slot(0)],
            postings,
            rows,
        )
    }

    fn varints(values: &[u64]) -> Vec<u8> {
        let mut out = Vec::new();
        for &value in values {
            varint::put(&mut out, value);
        }
        out
    }

    /// A posting stream that passes the checksum but would overflow, end
    /// early, repeat a posting or disagree with the row count is rejected: a
    /// lookup over it would panic, or skip rows after the damage.
    #[test]
    fn a_run_whose_postings_do_not_decode_in_full_is_rejected() {
        let intact = sealed_with_postings(varints(&[2, 0, 5]), 2);
        let run = IndexRun::from_bytes(&intact).expect("an intact stream loads");
        let mut got = Vec::new();
        run.lookup(7, |file, position| got.push((file.to_string(), position)));
        assert_eq!(got, vec![("a".to_string(), 0), ("a".to_string(), 5)]);

        for (what, postings, rows) in [
            ("overflowing deltas", varints(&[2, u64::MAX, 5]), 2),
            ("a count past the bytes", varints(&[3, 0, 5]), 3),
            ("a repeated posting", varints(&[2, 4, 0]), 2),
            ("a zero count", varints(&[0]), 0),
            ("a wrong row count", varints(&[2, 0, 5]), 3),
            ("a position past 40 bits", varints(&[2, 0, 1 << 41]), 2),
        ] {
            assert_eq!(
                IndexRun::from_bytes(&sealed_with_postings(postings, rows)).err(),
                Some(Error::Corrupt),
                "{what} accepted"
            );
        }
    }

    /// A run with rows but no files is rejected: its postings name a file it
    /// does not have, so it would report rows that no lookup can return.
    #[test]
    fn a_run_with_rows_but_no_files_is_rejected() {
        for slot in [word_proof::lone_slot(0), word_proof::offset_slot(0)] {
            let postings = if word_proof::slot_is_lone(slot) {
                Vec::new()
            } else {
                varints(&[1, 0])
            };
            let bytes = sealed(&[], vec![7], vec![slot], postings, 1);
            assert_eq!(IndexRun::from_bytes(&bytes).err(), Some(Error::Corrupt));
        }
        assert!(
            IndexRun::from_bytes(&sealed(&[], Vec::new(), Vec::new(), Vec::new(), 0)).is_ok(),
            "a run of no rows and no files loads"
        );
    }

    /// A run that names one file twice is rejected: its postings could reach
    /// one row through both names, and a lookup would return the row twice.
    #[test]
    fn a_run_naming_a_file_twice_is_rejected() {
        // Postings 0 and 1 are row 0 of file 0 and row 0 of file 1, both
        // `same`.
        let bytes = sealed(
            &["same", "same"],
            vec![7],
            vec![word_proof::offset_slot(0)],
            varints(&[2, 0, 1]),
            2,
        );
        assert_eq!(IndexRun::from_bytes(&bytes).err(), Some(Error::Corrupt));
        let distinct = sealed(
            &["a", "b"],
            vec![7],
            vec![word_proof::offset_slot(0)],
            varints(&[2, 0, 1]),
            2,
        );
        assert!(
            IndexRun::from_bytes(&distinct).is_ok(),
            "distinct names load"
        );
    }

    /// A run naming more files than [`MAX_RUN_FILES`] is rejected: no builder
    /// writes one, and a merge involving it could never be built.
    #[test]
    fn a_run_naming_too_many_files_is_rejected() {
        // A run of no rows over `files` distinct files, written as `to_bytes`
        // writes one.
        let run_over = |files: usize| {
            let mut out = Vec::new();
            crate::persist::header(&mut out, crate::persist::KIND_RUN);
            out.extend_from_slice(&0_u64.to_le_bytes());
            out.extend_from_slice(&u32::try_from(files).expect("fits").to_le_bytes());
            for file in 0..files {
                let name = file.to_string();
                out.extend_from_slice(&u32::try_from(name.len()).expect("fits").to_le_bytes());
                out.extend_from_slice(name.as_bytes());
            }
            out.extend_from_slice(&0_u64.to_le_bytes()); // rows
            out.extend_from_slice(&0_u64.to_le_bytes()); // words
            out.extend_from_slice(&0_u64.to_le_bytes()); // postings
            crate::persist::seal(&mut out);
            out
        };
        assert_eq!(
            IndexRun::from_bytes(&run_over(MAX_RUN_FILES + 1)).err(),
            Some(Error::Corrupt)
        );
        assert!(
            IndexRun::from_bytes(&run_over(2)).is_ok(),
            "a run within the limit loads"
        );
    }

    /// Two words whose slots share one posting stream, leaving the stream of
    /// the second unreferenced, are rejected even when the row count adds
    /// up: the second word's lookups would read the first's rows and miss
    /// its own.
    #[test]
    fn a_run_whose_words_share_a_posting_stream_is_rejected() {
        let mut postings = varints(&[2, 0, 5]);
        let second = u32::try_from(postings.len()).expect("small");
        postings.extend(varints(&[2, 1, 2]));
        let sealed = |slots: Vec<u32>, rows: usize| {
            sealed(&["a"], vec![7, 9], slots, postings.clone(), rows)
        };
        let intact = IndexRun::from_bytes(&sealed(
            vec![word_proof::offset_slot(0), word_proof::offset_slot(second)],
            4,
        ))
        .expect("streams laid out in word order load");
        let mut got = Vec::new();
        intact.lookup(9, |file, position| got.push((file.to_string(), position)));
        assert_eq!(got, vec![("a".to_string(), 1), ("a".to_string(), 3)]);

        let shared = sealed(
            vec![word_proof::offset_slot(0), word_proof::offset_slot(0)],
            4,
        );
        assert_eq!(IndexRun::from_bytes(&shared).err(), Some(Error::Corrupt));
    }

    /// The persisted bytes of runs a fixed workload builds and merges, as
    /// `(length, digest)`. A change to how runs are built, merged or written
    /// that alters a single byte fails here; the format itself is versioned
    /// by [`crate::persist::VERSION`], which this test does not replace.
    #[test]
    fn run_bytes_are_pinned() {
        let digest = |run: &IndexRun| {
            let bytes = run.to_bytes();
            (bytes.len(), hash_index::hash_key_bytes_oneshot(&bytes))
        };
        let mut rng = StdRng::seed_from_u64(0xB17E5);
        // Three files of a nullable compound key with escaped strings.
        let compound = run(&mut rng, 5_000);
        let empty = run(&mut rng, 0);

        // Exact words, repeated keys across files, explicit positions with a
        // repeated row and one too wide for a slot, and a file with no row.
        let int = KeyEncoder::new(vec![KeyField::new(DataType::Int64, false)]).expect("int64");
        let int_column =
            |keys: Vec<i64>| -> Vec<ArrayRef> { vec![Arc::new(Int64Array::from(keys))] };
        let mut builder = RunBuilder::new(int);
        for file in 0..4 {
            let keys: Vec<i64> = (0..3_000).map(|_| rng.random_range(0..2_000)).collect();
            builder
                .add_batch(
                    &format!("i{file}"),
                    rng.random_range(0..1_000),
                    &int_column(keys),
                )
                .expect("add");
        }
        builder
            .add_batch_at("g", &[5, 5, 1 << 33, 9], &int_column(vec![1, 1, 2, 3]))
            .expect("add at");
        builder.add_file("empty").expect("file");
        let exact = builder.finish().expect("finish");

        // Hashed words merged from single- and multi-file runs, one with a
        // retired file and one with every file live.
        let utf8 = KeyEncoder::new(vec![KeyField::new(DataType::Utf8, false)]).expect("utf8");
        let index = TieredIndex::new(utf8.clone());
        let mut runs = Vec::new();
        for run_no in 0..7 {
            let mut builder = RunBuilder::new(utf8.clone());
            for file_no in 0..if run_no < 2 { 2 } else { 1 } {
                let keys: Vec<String> = (0..400)
                    .map(|_| format!("svc\0{}", rng.random_range(0..600)))
                    .collect();
                let columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from(keys))];
                builder
                    .add_batch(&format!("r{run_no}f{file_no}"), 0, &columns)
                    .expect("add");
            }
            runs.push(builder.finish().expect("finish"));
        }
        index.publish(runs, &[]);
        index.publish(vec![], &["r0f1", "r4f0"]);
        assert!(index.merge_all().expect("merge"));
        let merged = index.view().run_list();
        assert_eq!(merged.len(), 1);

        assert_eq!(
            [
                digest(&compound),
                digest(&empty),
                digest(&exact),
                digest(&merged[0])
            ],
            [
                (35_592, 0xB56C_576B_EAC6_1324),
                (95, 0xCBA3_9660_1670_7D8D),
                (49_423, 0xF5F8_EEA9_AF2A_AA0E),
                (12_673, 0xA17C_D5CB_4945_D384),
            ]
        );
    }

    /// Words out of order, or offsets that do not span the postings, are
    /// rejected even under a valid checksum: a run read out of order would
    /// miss rows.
    #[test]
    fn a_run_with_unordered_words_is_rejected() {
        let mut rng = StdRng::seed_from_u64(9);
        let mut original = run(&mut rng, 500);
        original.words.swap(0, 1);
        assert_eq!(
            IndexRun::from_bytes(&original.to_bytes()).err(),
            Some(Error::Corrupt)
        );
    }
}

/// A run file's first bytes give the files and row count its name is derived
/// from: read from the whole file, and from every prefix long enough to hold
/// them, they name the file, for this format version or an earlier one. A shorter
/// prefix asks for more, and bytes that are not a run file are refused.
#[test]
fn a_run_files_first_bytes_name_its_files_and_rows() {
    let mut builder = RunBuilder::new(encoder());
    builder
        .add_batch("0193aaaa_00000.vortex", 0, &column(&[1, 2, 3]))
        .expect("add");
    builder
        .add_batch("0193bbbb_00001.vortex", 0, &column(&[4, 5]))
        .expect("add");
    let run = builder.finish().expect("finish");
    let bytes = run.to_bytes();
    let expected = RunDescriptor {
        files: vec![
            "0193aaaa_00000.vortex".to_string(),
            "0193bbbb_00001.vortex".to_string(),
        ],
        rows: 5,
    };
    // header 12 | encoding 8 | count 4 | (4 + 21) * 2 | rows 8
    let needed = 12 + 8 + 4 + (4 + 21) * 2 + 8;
    for len in [needed, needed + 1, bytes.len()] {
        let described = IndexRun::describe(&bytes[..len]).expect("a run file");
        assert_eq!(described.as_ref(), Some(&expected), "prefix of {len} bytes");
        assert_eq!(expected.file_name(), run.file_name());
    }
    for len in [0, 12, needed - 1] {
        assert_eq!(
            IndexRun::describe(&bytes[..len]).expect("a run file's start"),
            None,
            "prefix of {len} bytes"
        );
    }
    // A run file of an earlier format version, as an earlier release writes,
    // is described the same way: its start keeps one layout across versions.
    let mut earlier = bytes.clone();
    earlier[4..8].copy_from_slice(&(crate::persist::VERSION - 1).to_le_bytes());
    assert_eq!(
        IndexRun::describe(&earlier).expect("a run file of an earlier version"),
        Some(expected.clone()),
    );
    assert!(
        IndexRun::from_bytes(&earlier).is_err(),
        "but only this version is loaded"
    );
    // One of a later version is refused: what its names mean is that release's.
    let mut later = bytes.clone();
    later[4..8].copy_from_slice(&(crate::persist::VERSION + 1).to_le_bytes());
    assert!(IndexRun::describe(&later).is_err(), "a later version");
    let mut other = bytes.clone();
    other[0] ^= 1;
    assert!(IndexRun::describe(&other).is_err(), "not a run file");
    let mut other_kind = bytes;
    other_kind[8] ^= 1;
    assert!(
        IndexRun::describe(&other_kind).is_err(),
        "not a run: another kind of index file"
    );
    // The name changes with the files and with the row count.
    let renamed = RunDescriptor {
        rows: 6,
        ..expected
    };
    assert_ne!(renamed.file_name(), run.file_name());
}

/// A run file whose file list claims a name longer than any object key is
/// refused from its first bytes, rather than asking for more of the file: a
/// corrupt length could otherwise have a reader fetch the whole object.
#[test]
fn a_run_files_start_with_an_impossible_name_length_is_refused() {
    let mut builder = RunBuilder::new(encoder());
    builder
        .add_batch("0193aaaa_00000.vortex", 0, &column(&[1]))
        .expect("add");
    let mut bytes = builder.finish().expect("finish").to_bytes();
    // header 12 | encoding 8 | count 4 | then the first name's length.
    bytes[24..28].copy_from_slice(&(1_u32 << 30).to_le_bytes());
    assert_eq!(
        IndexRun::describe(&bytes[..64]),
        Err(crate::persist::Error::Corrupt),
        "a name longer than any object key is corrupt"
    );
}

/// A caller's budget stops enumeration inside a repeated-key posting list.
#[test]
fn candidate_visitor_can_stop_and_resume_with_a_new_probe() {
    let index = TieredIndex::new(encoder());
    let mut builder = RunBuilder::new(encoder());
    builder
        .add_batch("repeated.vortex", 0, &column(&[7; 128]))
        .expect("batch");
    let run = builder.finish().expect("run");
    index.publish(vec![run], &[]);
    let view = index.view();
    let mut visited = Vec::new();
    let result = view.try_candidates(&encoded(7), |candidate| {
        visited.push(candidate.position);
        if visited.len() == 3 {
            std::ops::ControlFlow::Break(())
        } else {
            std::ops::ControlFlow::Continue(())
        }
    });
    assert!(result.is_break());
    assert_eq!(visited, vec![0, 1, 2]);
    let mut all = Vec::new();
    view.candidates(&encoded(7), |candidate| all.push(candidate.position));
    assert_eq!(all, (0..128).collect::<Vec<_>>());
}
