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

use std::collections::BTreeMap;

use arrow_array::{ArrayRef, StringArray, UInt64Array};
use arrow_schema::DataType;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::*;
use crate::test_support::{INDEX, encode_rows, run_of, word};
use crate::tiered::{PageCache, RunBuilder};
use crate::{KeyEncoder, KeyField};

fn write(run: &IndexRun) -> (PagedRun, Vec<u8>) {
    run.write_paged(INDEX, Vec::new()).expect("write")
}

/// Opens a file as a reader does: its footer, then its trailer.
fn open(file: &[u8]) -> persist::Result<PagedRun> {
    let tail = &file[file.len().saturating_sub(PagedRun::footer_len())..];
    let trailer = PagedRun::trailer_bytes(file.len() as u64, tail)?;
    PagedRun::open(&file[index(trailer.start)..], INDEX)
}

fn index(at: u64) -> usize {
    usize::try_from(at).expect("fits")
}

fn read<'f>(run: &PagedRun, file: &'f [u8], page: PageId) -> &'f [u8] {
    let bytes = run.page_bytes(page).expect("a page of the run");
    &file[index(bytes.start)..index(bytes.end)]
}

/// Loads what `words` need until nothing is, and returns the pages read.
fn load(run: &PagedRun, file: &[u8], words: &[u64], pages: &mut Pages) -> Vec<PageId> {
    let mut loaded = Vec::new();
    for _ in 0..2 {
        for page in run.needed(words, pages) {
            let contents = run
                .decode_page(page, read(run, file, page))
                .expect("intact page");
            pages.insert(page, Arc::new(contents));
            loaded.push(page);
        }
    }
    assert!(run.needed(words, pages).is_empty(), "two rounds suffice");
    loaded
}

fn paged_rows(run: &PagedRun, pages: &Pages, word: u64) -> Vec<(String, u64)> {
    let mut rows = Vec::new();
    let flow = run
        .rows(word, pages, |file, position| {
            rows.push((run.files()[file].to_string(), position));
            ControlFlow::Continue(())
        })
        .expect("pages loaded");
    assert!(flow.is_continue());
    rows
}

fn resident_rows(run: &IndexRun, word: u64) -> Vec<(String, u64)> {
    let mut rows = Vec::new();
    run.lookup(word, |file, position| {
        rows.push((file.to_string(), position));
    });
    rows
}

fn all_pages(run: &PagedRun) -> Vec<PageId> {
    (0..page_number(run.filter_pages.len()))
        .map(PageId::Filter)
        .chain((0..page_number(run.key_pages.len())).map(PageId::Keys))
        .collect()
}

/// `(time, series)` keys as a metrics table has them, hashed to words.
fn metric_encoder() -> KeyEncoder {
    KeyEncoder::new(vec![
        KeyField::new(DataType::UInt64, false),
        KeyField::new(DataType::UInt64, false),
    ])
    .expect("metric key")
}

fn metric_columns(rows: std::ops::Range<u64>) -> Vec<ArrayRef> {
    let times = rows.clone().map(|row| 1_700_000_000_000 + row / 50);
    let series = rows.map(|row| (row % 50).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    vec![
        Arc::new(UInt64Array::from_iter_values(times)),
        Arc::new(UInt64Array::from_iter_values(series)),
    ]
}

fn metric_run(file: &str, rows: std::ops::Range<u64>) -> (IndexRun, KeyRange, Vec<u64>) {
    let encoder = metric_encoder();
    let columns = metric_columns(rows);
    let keys = encode_rows(&encoder, &columns);
    let mut builder = RunBuilder::new(encoder.clone());
    builder.add_batch(file, 0, &columns).expect("add");
    let range = KeyRange {
        min: keys.iter().min().expect("rows").clone().into(),
        max: keys.iter().max().expect("rows").clone().into(),
    };
    let words = keys.iter().map(|key| encoder.key_word(key)).collect();
    (builder.finish().expect("finish"), range, words)
}

/// A paged run answers every key, held or not, as the resident run it was
/// written from: sizes around the page and filter boundaries, over several
/// files, with keys of one row and of many.
#[test]
fn a_paged_run_answers_as_the_resident_one() {
    let mut rng = StdRng::seed_from_u64(0x9A6E);
    let filter = WORDS_PER_PAGE * KEY_PAGES_PER_FILTER;
    for rows in [
        0,
        1,
        WORDS_PER_PAGE - 1,
        WORDS_PER_PAGE,
        WORDS_PER_PAGE + 1,
        filter,
        filter + 1,
        3 * filter + 77,
    ] {
        for distinct in [rows, rows / 7] {
            let distinct = i64::try_from(distinct.max(1)).expect("small");
            let mut builder = RunBuilder::new(crate::test_support::encoder());
            for file in ["a", "b", "c"] {
                let keys: Vec<i64> = (0..rows.div_ceil(3))
                    .map(|_| rng.random_range(0..distinct) * 3 - distinct)
                    .collect();
                builder
                    .add_batch(file, 0, &crate::test_support::column(&keys))
                    .expect("add");
            }
            let run = builder.finish().expect("finish");
            let (written, file) = write(&run);
            let opened = open(&file).expect("open");
            assert_eq!(opened.trailer(), written.trailer(), "as written");
            assert_eq!(
                (opened.len(), opened.encoding()),
                (run.len(), run.encoding())
            );

            let words: Vec<u64> = (-distinct - 5..2 * distinct + 5).map(word).collect();
            let mut pages = Pages::new();
            load(&opened, &file, &words, &mut pages);
            for &word in &words {
                assert_eq!(
                    paged_rows(&opened, &pages, word),
                    resident_rows(&run, word),
                    "word {word:#x} of {rows} rows, {distinct} keys"
                );
            }
        }
    }
}

/// Hashed composite keys, and string keys.
#[test]
fn a_paged_run_answers_hashed_keys() {
    let (run, range, words) = metric_run("m", 0..40_000);
    let (_, file) = write(&run);
    let opened = open(&file).expect("open");
    assert_eq!(opened.key_range(), Some(&range));
    let mut pages = Pages::new();
    load(&opened, &file, &words, &mut pages);
    for (row, &word) in words.iter().enumerate() {
        assert!(paged_rows(&opened, &pages, word).contains(&("m".into(), row as u64)));
    }

    let encoder = KeyEncoder::new(vec![KeyField::new(DataType::Utf8, false)]).expect("key");
    let names: Vec<String> = (0..5_000).map(|key| format!("key-{}", key % 900)).collect();
    let columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from(names))];
    let mut builder = RunBuilder::new(encoder.clone());
    builder.add_batch("s", 0, &columns).expect("add");
    let run = builder.finish().expect("finish");
    let (_, file) = write(&run);
    let opened = open(&file).expect("open");
    let words: Vec<u64> = encode_rows(&encoder, &columns)
        .iter()
        .map(|key| encoder.key_word(key))
        .collect();
    let mut pages = Pages::new();
    load(&opened, &file, &words, &mut pages);
    for &word in &words {
        assert_eq!(paged_rows(&opened, &pages, word), resident_rows(&run, word));
    }
}

/// Whatever pages are missing, a held key is never reported as absent: the
/// lookup either finds its rows or names the page it lacks.
#[test]
fn a_missing_page_is_an_error_and_never_an_absent_key() {
    let keys: Vec<i64> = (0..20_000).collect();
    let run = run_of("f", &keys);
    let (opened, file) = write(&run);
    let words: Vec<u64> = keys.iter().map(|&key| word(key)).collect();
    let mut full = Pages::new();
    load(&opened, &file, &words, &mut full);
    let mut missed = 0;
    for gone in all_pages(&opened) {
        let mut pages = full.clone();
        pages.remove(&gone);
        for &word in words.iter().step_by(97) {
            let mut found = 0;
            match opened.rows(word, &pages, |_, _| {
                found += 1;
                ControlFlow::Continue(())
            }) {
                Ok(_) => assert_eq!(found, 1),
                Err(MissingPage { page, .. }) => {
                    assert_eq!((page, found), (gone, 0));
                    missed += 1;
                }
            }
        }
    }
    assert!(missed > 0, "some lookups needed the missing pages");
}

/// Every changed byte of a page or of the trailer is refused, and so is every
/// truncation and a page read from another place.
#[test]
fn damaged_bytes_are_refused() {
    let keys: Vec<i64> = (0..1_500).chain(0..40).collect();
    let (opened, file) = write(&run_of("f", &keys));
    let pages = all_pages(&opened);
    for &page in &pages {
        let intact = read(&opened, &file, page);
        opened.decode_page(page, intact).expect("intact");
        for at in 0..intact.len() {
            let mut damaged = intact.to_vec();
            damaged[at] ^= 0x10;
            assert!(opened.decode_page(page, &damaged).is_err(), "{page:?} {at}");
        }
        assert_eq!(
            opened.decode_page(page, &intact[1..]).map(|_| ()),
            Err(persist::Error::Truncated)
        );
        for &other in pages.iter().filter(|&&other| other != page) {
            assert!(
                opened
                    .decode_page(page, read(&opened, &file, other))
                    .is_err(),
                "{other:?} given as {page:?}"
            );
        }
    }
    let tail = &file[file.len() - PagedRun::footer_len()..];
    let trailer = PagedRun::trailer_bytes(file.len() as u64, tail).expect("footer");
    for at in index(trailer.start)..file.len() {
        let mut damaged = file.clone();
        damaged[at] ^= 0x10;
        assert!(open(&damaged).is_err(), "trailer byte {at}");
    }
    for len in (0..file.len()).step_by(13) {
        assert!(open(&file[..len]).is_err(), "truncated to {len}");
    }
}

/// Another process can tell which data files a paged run covers from its
/// first bytes, as for a resident run.
#[test]
fn a_paged_run_is_described_by_its_first_bytes() {
    let run = run_of("data.vortex", &[3, 1, 2]);
    let (_, file) = write(&run);
    let described = PagedRun::describe(&file).expect("describe").expect("whole");
    assert_eq!(
        (described.files.clone(), described.rows),
        (vec!["data.vortex".to_string()], 3)
    );
    assert!(PagedRun::is_name_of(
        &open(&file).expect("open").file_name(7),
        &described
    ));
    assert!(!PagedRun::is_name_of(&run.file_name(), &described));
    assert!(
        IndexRun::from_bytes(&file).is_err(),
        "a paged run is never read as a resident one"
    );
}

/// The span of a run's keys admits every key it holds, and turns away all
/// keys of later and earlier times.
#[test]
fn a_time_span_turns_away_other_times() {
    let (run, _, _) = metric_run("m", 10_000..20_000);
    let (opened, _) = write(&run);
    let encoder = metric_encoder();
    let held = |rows| {
        encode_rows(&encoder, &metric_columns(rows))
            .iter()
            .filter(|key| opened.may_hold(key))
            .count()
    };
    assert_eq!(held(10_000..20_000), 10_000);
    assert_eq!(held(0..10_000), 0);
    assert_eq!(held(20_000..30_000), 0);
    // A run read back from its words does not know its keys, so it turns away
    // none, and neither does a run merged from it.
    let reread = IndexRun::from_bytes(&run.to_bytes()).expect("read back");
    assert!(write(&reread).0.may_hold(b"anything"));
}

/// New keys read filter pages and almost no key page. A cache of half the run
/// serves lookups and stays in bounds; one too small for the filters alone
/// serves none. Either way the answers are the resident run's.
#[test]
fn new_keys_read_filters_only_and_a_small_cache_answers_alike() {
    let (run, _, words) = metric_run("m", 0..400_000);
    let (opened, file) = write(&run);
    let new: Vec<u64> = encode_rows(&metric_encoder(), &metric_columns(400_000..420_000))
        .iter()
        .map(|key| metric_encoder().key_word(key))
        .collect();
    let read = load(&opened, &file, &new, &mut Pages::new());
    let key_pages = read
        .iter()
        .filter(|page| matches!(page, PageId::Keys(_)))
        .count();
    assert!(
        key_pages <= new.len() / 200,
        "{key_pages} key pages read for {} new keys",
        new.len()
    );

    let mut rng = StdRng::seed_from_u64(7);
    for limit in [file.len() / 2, file.len() / 20] {
        let cache = PageCache::new(limit);
        for _ in 0..200 {
            let batch: Vec<u64> = (0..50)
                .map(|_| words[rng.random_range(0..words.len())])
                .collect();
            let mut pages = Pages::new();
            for _ in 0..2 {
                for page in opened.needed(&batch, &pages) {
                    let contents = cache.get(opened.id(), page).unwrap_or_else(|| {
                        let decoded = opened
                            .decode_page(page, self::read(&opened, &file, page))
                            .expect("intact");
                        let contents = Arc::new(decoded);
                        cache.insert(&contents);
                        contents
                    });
                    pages.insert(page, contents);
                }
            }
            for &word in &batch {
                assert_eq!(paged_rows(&opened, &pages, word), resident_rows(&run, word));
            }
            assert!(cache.bytes() <= limit);
        }
        let (hits, misses) = cache.hits_and_misses();
        assert!(
            limit < file.len() / 2 || hits > misses,
            "{hits} hits, {misses} misses in a cache of {limit} bytes"
        );
    }
}

/// What a run keeps in memory per row, resident and paged, printed for a
/// metrics key; the paged part stays under a tenth of a byte.
#[test]
fn a_paged_run_keeps_under_a_tenth_of_a_byte_per_row() {
    let (run, _, _) = metric_run("m", 0..1_000_000);
    let (opened, file) = write(&run);
    #[expect(clippy::cast_precision_loss, reason = "a printed ratio")]
    let per_row = |bytes: usize| bytes as f64 / 1e6;
    println!(
        "bytes per row: resident {:.3}, paged {:.3}, file {:.3}",
        per_row(run.published_heap_bytes()),
        per_row(opened.heap_bytes()),
        per_row(file.len()),
    );
    assert!(opened.heap_bytes() < 100_000);
}

/// Rows of a word keep their order across a page's posting lists.
#[test]
fn a_key_of_many_rows_keeps_them_all() {
    let keys: Vec<i64> = (0..30_000).map(|row| row % 3).collect();
    let run = run_of("f", &keys);
    let (opened, file) = write(&run);
    let words = [word(0), word(1), word(2)];
    let mut pages = Pages::new();
    load(&opened, &file, &words, &mut pages);
    let mut by_word = BTreeMap::new();
    for word in words {
        by_word.insert(word, paged_rows(&opened, &pages, word).len());
    }
    assert_eq!(by_word.into_values().collect::<Vec<_>>(), [10_000; 3]);
}

/// Every row a run holds, as `(word, file, position)`.
fn every_row(run: &PagedRun, file: &[u8]) -> Vec<(u64, String, u64)> {
    let mut rows = Vec::new();
    for page in all_pages(run) {
        let Contents::Keys { words, .. } = run
            .decode_page(page, read(run, file, page))
            .expect("intact")
            .contents
        else {
            continue;
        };
        let mut pages = Pages::new();
        load(run, file, &words, &mut pages);
        for &word in &words {
            for (file, position) in paged_rows(run, &pages, word) {
                rows.push((word, file, position));
            }
        }
    }
    rows
}

/// A merge of paged and resident runs, some of whose files are gone, holds
/// exactly the rows of the files that stay, as the in-memory merge does, and
/// reads each source's key pages once and in order.
#[test]
fn a_merge_keeps_every_live_row_and_reads_each_page_once() {
    let mut rng = StdRng::seed_from_u64(0x3E27);
    for (rows, distinct) in [(0, 1), (300, 40), (9_000, 9_000), (20_000, 700)] {
        let runs: Vec<IndexRun> = (0..4)
            .map(|run| {
                let mut builder = RunBuilder::new(crate::test_support::encoder());
                for file in 0..3 {
                    let keys: Vec<i64> = (0..rows / 3)
                        .map(|_| rng.random_range(0..distinct))
                        .collect();
                    builder
                        .add_batch(
                            &format!("r{run}f{file}"),
                            0,
                            &crate::test_support::column(&keys),
                        )
                        .expect("add");
                }
                builder.finish().expect("finish")
            })
            .collect();
        let written: Vec<_> = runs.iter().map(write).collect();
        // The last run stays in memory; the second loses every file.
        let live = [
            [true, false, true],
            [false, false, false],
            [true, true, true],
            [false, true, true],
        ];
        let sources: Vec<MergeSource<'_>> = (0..4)
            .map(|i| match i {
                3 => MergeSource::resident(&runs[3], &live[3]),
                _ => MergeSource::paged(&written[i].0, &live[i]),
            })
            .collect();
        let mut reads: Vec<(usize, PageId)> = Vec::new();
        let (merged, file) = merge_to_paged(
            INDEX,
            &sources,
            |i, page| {
                reads.push((i, page));
                Ok(read(&written[i].0, &written[i].1, page).to_vec())
            },
            Vec::new(),
        )
        .expect("merge");

        let mut expected: Vec<(u64, String, u64)> = Vec::new();
        for (run, live) in runs.iter().zip(&live) {
            run.for_each_row(|word, file, position| {
                let at = run.files().iter().position(|name| &**name == file);
                if live[at.expect("a file of the run")] {
                    expected.push((word, file.to_string(), position));
                }
            });
        }
        let reopened = open(&file).expect("open");
        let mut found = every_row(&reopened, &file);
        expected.sort();
        found.sort();
        assert_eq!(found, expected, "{rows} rows of {distinct} keys");
        assert_eq!(merged.len(), expected.len());
        for (i, (source, _)) in written.iter().enumerate().take(3) {
            let read: Vec<PageId> = reads
                .iter()
                .filter(|(from, _)| *from == i)
                .map(|(_, page)| *page)
                .collect();
            let count = if live[i].contains(&true) {
                source.key_pages.len()
            } else {
                0
            };
            let all = (0..page_number(count)).map(PageId::Keys);
            assert_eq!(read, all.collect::<Vec<_>>(), "source {i}");
        }
        // The merged span admits every key kept.
        let held: BTreeSet<u64> = found.iter().map(|(word, _, _)| *word).collect();
        let mut admitted = 0;
        for key in (0..distinct).filter(|&key| held.contains(&word(key))) {
            assert!(reopened.may_hold(&crate::test_support::encoded(key)));
            admitted += 1;
        }
        assert_eq!(admitted, held.len());
    }
}

/// A merge that meets a damaged or unreadable page fails: it never writes a
/// run without that page's rows.
#[test]
fn a_merge_fails_on_a_page_it_cannot_read() {
    let keys: Vec<i64> = (0..3_000).collect();
    let (run, file) = write(&run_of("f", &keys));
    for bad in 0..page_number(run.key_pages.len()) {
        for damaged in [true, false] {
            let merged = merge_to_paged(
                INDEX,
                &[MergeSource::paged(&run, &[true])],
                |_, page| {
                    let mut bytes = read(&run, &file, page).to_vec();
                    if page == PageId::Keys(bad) {
                        if !damaged {
                            return Err(persist::Error::Truncated);
                        }
                        bytes[20] ^= 1;
                    }
                    Ok(bytes)
                },
                Vec::new(),
            );
            assert!(
                matches!(merged, Err(crate::tiered::Error::Read { .. })),
                "page {bad}"
            );
        }
    }
}

/// Runs of different key encodings are not merged: their words mean different
/// keys.
#[test]
fn a_merge_refuses_runs_of_another_encoding() {
    let (metrics, _, _) = metric_run("m", 0..10);
    let integers = run_of("i", &[1, 2]);
    let merged = merge_to_paged(
        INDEX,
        &[
            MergeSource::resident(&metrics, &[true]),
            MergeSource::resident(&integers, &[true]),
        ],
        |_, _| Err(persist::Error::Corrupt),
        Vec::new(),
    );
    assert!(matches!(merged, Err(crate::tiered::Error::Disordered)));
}

/// The span of long keys is cut and admits them all.
#[test]
fn long_keys_are_within_a_cut_span() {
    let encoder = KeyEncoder::new(vec![KeyField::new(DataType::Utf8, false)]).expect("key");
    let long = ["a", "b", "c"].map(|key| key.repeat(500));
    let columns =
        |keys: &[String]| -> Vec<ArrayRef> { vec![Arc::new(StringArray::from(keys.to_vec()))] };
    let held = columns(&long[1..2]);
    let mut builder = RunBuilder::new(encoder.clone());
    builder.add_batch("s", 0, &held).expect("add");
    let (run, _) = write(&builder.finish().expect("finish"));
    let range = run.key_range().expect("a span");
    assert_eq!((range.min.len(), range.max.len()), (64, 64));
    let admitted: Vec<bool> = encode_rows(&encoder, &columns(&long))
        .iter()
        .map(|key| run.may_hold(key))
        .collect();
    assert_eq!(admitted, [false, true, false]);
}

/// Keys of many rows, alone and beside others, split over pages: every row is
/// found, a lookup stops where its caller does, and a merge keeps them all.
#[test]
fn keys_split_over_pages_keep_every_row() {
    let max = MAX_PAGE_ROWS;
    for counts in [
        vec![max],
        vec![max + 1],
        vec![3 * max],
        vec![5, 2 * max + 3, 1, max - 1, 2, 3 * max, 4],
    ] {
        let keys: Vec<i64> = (0..)
            .zip(&counts)
            .flat_map(|(key, &count)| std::iter::repeat_n(key, count))
            .collect();
        let runs = [run_of("f", &keys), run_of("g", &keys)];
        let written = runs.each_ref().map(write);
        let live = [true];
        let merged = merge_to_paged(
            INDEX,
            &written
                .each_ref()
                .map(|(run, _)| MergeSource::paged(run, &live)),
            |i, page| Ok(read(&written[i].0, &written[i].1, page).to_vec()),
            Vec::new(),
        )
        .expect("merge");
        for (run, files) in [(&written[0], 1), (&merged, 2)] {
            let reopened = open(&run.1).expect("open");
            for (key, &count) in (0..).zip(&counts) {
                let word = word(key);
                let mut pages = Pages::new();
                load(&reopened, &run.1, &[word], &mut pages);
                let mut rows = paged_rows(&reopened, &pages, word);
                rows.sort();
                rows.dedup();
                assert_eq!(rows.len(), count * files, "key {key} of {counts:?}");
                let mut seen = 0;
                let flow = reopened.rows(word, &pages, |_, _| {
                    seen += 1;
                    ControlFlow::Break(())
                });
                assert_eq!((flow, seen), (Ok(ControlFlow::Break(())), 1));
                let last = pages
                    .keys()
                    .filter(|id| matches!(id, PageId::Keys(_)))
                    .max();
                pages.remove(&last.copied().expect("a key page"));
                let missing = reopened.rows(word, &pages, |_, _| unreachable!("incomplete"));
                assert!(matches!(missing, Err(MissingPage { .. })));
            }
        }
    }
}

/// A trailer of another format version is refused as such, not as damaged.
#[test]
fn another_format_version_is_refused() {
    let (_, mut file) = write(&run_of("f", &[1]));
    let size = file.len();
    let tail = &file[size - PagedRun::footer_len()..];
    let trailer = PagedRun::trailer_bytes(size as u64, tail).expect("footer");
    let (start, end) = (index(trailer.start), size - FOOTER_BYTES);
    file[start + 4] += 1;
    let checksum = hash_index::hash_key_bytes_oneshot(&file[start..end]);
    file[end + 16..end + 24].copy_from_slice(&checksum.to_le_bytes());
    assert!(matches!(open(&file), Err(persist::Error::Format { .. })));
}

/// Two sources that both keep a file are refused: its rows would be stored
/// twice.
#[test]
fn a_merge_refuses_a_file_kept_twice() {
    let run = run_of("f", &[1]);
    let source = MergeSource::resident(&run, &[true]);
    let merged = merge_to_paged(
        INDEX,
        &[source, source],
        |_, _| Err(persist::Error::Corrupt),
        Vec::new(),
    );
    assert!(matches!(merged, Err(crate::tiered::Error::Disordered)));
}

/// `run`'s trailer as a file that ends with it.
fn reopen_forged(run: &PagedRun) -> persist::Result<PagedRun> {
    let mut trailer = run.trailer();
    let len = trailer.len() as u64;
    let checksum = hash_index::hash_key_bytes_oneshot(&trailer);
    for part in [1 << 40, len, checksum] {
        trailer.extend_from_slice(&u64::to_le_bytes(part));
    }
    trailer.extend_from_slice(&FOOTER_MAGIC.to_le_bytes());
    PagedRun::open(&trailer, INDEX)
}

/// A trailer that would let a run miss its own keys is refused.
#[test]
fn a_trailer_that_hides_rows_is_refused() {
    let forged = || write(&run_of("f", &[1, 2])).0;
    reopen_forged(&forged()).expect("as written");
    let mut no_pages = forged();
    no_pages.first_words = Box::default();
    no_pages.key_pages = Box::default();
    no_pages.filter_pages = Box::default();
    assert_eq!(
        reopen_forged(&no_pages).err(),
        Some(persist::Error::Corrupt)
    );
    let mut long_span = forged();
    long_span.range = Some(KeyRange {
        min: vec![1; 65].into(),
        max: vec![2; 65].into(),
    });
    assert_eq!(
        reopen_forged(&long_span).err(),
        Some(persist::Error::Corrupt)
    );
}

/// A rewrite that keeps few of a key's rows gathers them from all its pages
/// into as few as hold them.
#[test]
fn a_rewrite_gathers_the_rows_left_of_a_split_key() {
    let mut builder = RunBuilder::new(crate::test_support::encoder());
    let column = |rows| crate::test_support::column(&vec![5; rows]);
    let rows = 3 * MAX_PAGE_ROWS;
    builder.add_batch("a", 0, &column(rows)).expect("add");
    let kept: Vec<u64> = (0..rows as u64).step_by(100).collect();
    builder
        .add_batch_at("b", &kept, &column(kept.len()))
        .expect("add");
    let (run, file) = write(&builder.finish().expect("finish"));
    assert!(run.key_pages.len() >= 4);
    let (merged, merged_file) = merge_to_paged(
        INDEX,
        &[MergeSource::paged(&run, &[false, true])],
        |_, page| Ok(read(&run, &file, page).to_vec()),
        Vec::new(),
    )
    .expect("rewrite");
    assert_eq!(merged.key_pages.len(), 1);
    let mut positions: Vec<u64> = every_row(&merged, &merged_file)
        .into_iter()
        .map(|(_, _, position)| position)
        .collect();
    positions.sort_unstable();
    assert_eq!(positions, kept);
}

/// Two indexes over the same file whose keys have one type: a run of one is
/// not opened as the other's, and they are not merged.
#[test]
fn a_run_of_another_index_is_refused() {
    let run = run_of("f", &[7]);
    let (own, file) = write(&run);
    let (other, _) = run_of("g", &[9])
        .write_paged(INDEX + 1, Vec::new())
        .expect("write");
    let tail = &file[file.len() - PagedRun::footer_len()..];
    let trailer = PagedRun::trailer_bytes(file.len() as u64, tail).expect("footer");
    let trailer = &file[index(trailer.start)..];
    assert_eq!(PagedRun::open(trailer, INDEX).expect("open").index(), INDEX);
    assert_eq!(
        PagedRun::open(trailer, INDEX + 1).err(),
        Some(persist::Error::OtherIndex)
    );
    let live = [true];
    let merged = merge_to_paged(
        INDEX,
        &[
            MergeSource::paged(&own, &live),
            MergeSource::paged(&other, &live),
        ],
        |_, _| Err(persist::Error::Corrupt),
        Vec::new(),
    );
    assert!(matches!(merged, Err(crate::tiered::Error::Disordered)));
}
