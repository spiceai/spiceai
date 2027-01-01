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

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::*;
use crate::test_support::{INDEX, column, encoded, encoder, run_of};
use crate::tiered::{PageCache, RunBuilder, UNSEEN_GRACE};

/// Paged runs' files by [`PagedRun::id`], and the cache their pages go to.
struct Disk {
    files: HashMap<u64, Vec<u8>>,
    cache: Arc<PageCache>,
}

impl Disk {
    fn new(cache: &Arc<PageCache>) -> Self {
        Self {
            files: HashMap::new(),
            cache: Arc::clone(cache),
        }
    }

    fn bytes(&self, run: &PagedRun, page: PageId) -> &[u8] {
        let bytes = run.page_bytes(page).expect("a page of the run");
        let at = |offset| usize::try_from(offset).expect("fits");
        &self.files[&run.id()][at(bytes.start)..at(bytes.end)]
    }

    fn page_out(&mut self, index: &TieredIndex, run: &Arc<IndexRun>) -> bool {
        let (paged, file) = run.write_paged(INDEX, Vec::new()).expect("write");
        self.files.insert(paged.id(), file);
        index.page_out(run, paged)
    }

    fn load(&self, view: &IndexView, keys: &[&[u8]]) -> LoadedPages {
        let mut pages = LoadedPages::new();
        for _ in 0..2 {
            for (run, needed) in view.needed_pages(keys, &pages) {
                for id in needed {
                    let page = self.cache.get(run.id(), id).unwrap_or_else(|| {
                        let page = run.decode_page(id, self.bytes(&run, id)).expect("intact");
                        let page = Arc::new(page);
                        self.cache.insert(&page);
                        page
                    });
                    hold_page(&mut pages, page);
                }
            }
        }
        assert_eq!(view.needed_pages(keys, &pages).len(), 0);
        pages
    }

    fn merge(&mut self, index: &TieredIndex, merge: &PagedMerge) -> bool {
        let (merged, file) = merge
            .write(|run, page| Ok(self.bytes(run, page).to_vec()), Vec::new())
            .expect("merge");
        self.files.insert(merged.id(), file);
        index.publish_paged_merge(merge, merged)
    }

    /// Every row of `key`, from resident and paged runs.
    fn rows(&self, view: &IndexView, key: i64) -> Vec<(String, u64)> {
        let key = encoded(key);
        let pages = self.load(view, &[&key]);
        let mut rows = Vec::new();
        let mut push = |candidate: Candidate<'_>| {
            rows.push((candidate.file.to_string(), candidate.position));
            ControlFlow::Continue(())
        };
        assert!(view.try_candidates(&key, &mut push).is_continue());
        assert!(
            view.try_paged_candidates(&key, &pages, &mut push)
                .expect("loaded")
                .is_continue()
        );
        rows.sort();
        rows
    }
}

fn cache() -> Arc<PageCache> {
    Arc::new(PageCache::new(1 << 20))
}

fn covered(view: &IndexView, file: &str) -> (bool, bool) {
    (view.covers(file), view.covers_paged(file))
}

/// Random publications, retirements, page-outs and merges, on two tables with
/// the same file names and keys that share one small cache, against a model of
/// which rows are live. Every step checks that each live file is covered
/// exactly once.
#[test]
fn two_tables_sharing_a_cache_answer_as_their_models() {
    let shared = Arc::new(PageCache::new(64 << 10));
    let mut rng = StdRng::seed_from_u64(0x9A6E_0002);
    let mut tables: Vec<_> = (0..2)
        .map(|_| {
            let model: HashMap<String, Vec<i64>> = HashMap::new();
            (TieredIndex::new(encoder()), Disk::new(&shared), model)
        })
        .collect();
    let (mut paged_out, mut merged) = (0, 0);
    for step in 0..400 {
        let (index, disk, model) = &mut tables[step % 2];
        match rng.random_range(0..10) {
            0..=4 => {
                let mut builder = RunBuilder::new(encoder());
                for file in 0..2 {
                    let name = format!("s{}f{file}", step / 2);
                    let keys: Vec<i64> = (0..rng.random_range(1..60))
                        .map(|_| rng.random_range(0..200))
                        .collect();
                    builder.add_batch(&name, 0, &column(&keys)).expect("add");
                    model.insert(name, keys);
                }
                index.publish(vec![builder.finish().expect("finish")], &[]);
            }
            5 => {
                let gone: Vec<String> = model
                    .keys()
                    .filter(|_| rng.random_range(0..6) == 0)
                    .cloned()
                    .collect();
                let gone: Vec<&str> = gone.iter().map(String::as_str).collect();
                index.publish(Vec::new(), &gone);
                for file in &gone {
                    model.remove(*file);
                }
            }
            6 | 7 => {
                for run in index.view().run_list() {
                    assert!(disk.page_out(index, &run));
                    paged_out += 1;
                }
            }
            8 => {
                index.merge_step().expect("resident merge");
            }
            _ => {
                if let Some(merge) = index.paged_merge(usize::MAX) {
                    assert!(disk.merge(index, &merge));
                    merged += 1;
                }
            }
        }
        let view = index.view();
        for file in model.keys() {
            let (resident, paged) = covered(&view, file);
            assert!(resident ^ paged, "step {step}: {file} covered once");
        }
        for _ in 0..8 {
            let key = rng.random_range(0..210);
            let mut expected: Vec<(String, u64)> = model
                .iter()
                .flat_map(|(file, keys)| {
                    (0_u64..)
                        .zip(keys)
                        .filter(|&(_, &held)| held == key)
                        .map(|(position, _)| (file.clone(), position))
                })
                .collect();
            expected.sort();
            assert_eq!(disk.rows(&view, key), expected, "step {step}, key {key}");
        }
    }
    assert!(
        paged_out > 20 && merged > 5,
        "{paged_out} paged, {merged} merged"
    );
}

/// A caller that does not load pages never takes a paged file's silence for
/// an answer: the file is not covered for it, and a lookup without its pages
/// is an error.
#[test]
fn a_paged_file_is_not_covered_for_a_caller_without_pages() {
    let index = TieredIndex::new(encoder());
    index.publish(vec![run_of("f", &[1, 2, 3])], &[]);
    let before = index.view();
    let mut disk = Disk::new(&cache());
    assert!(disk.page_out(&index, &before.run_list()[0]));
    let after = index.view();
    assert_eq!(
        covered(&before, "f"),
        (true, false),
        "a held view is unchanged"
    );
    assert_eq!(covered(&after, "f"), (false, true));
    assert_eq!(after.run_list().len(), 0);
    let held = after.try_paged_candidates(&encoded(2), &LoadedPages::new(), |_| {
        ControlFlow::Continue(())
    });
    held.expect_err("its page is not loaded");
    assert_eq!(disk.rows(&after, 2), [("f".to_string(), 1)]);
}

/// A file retired while its run is being written out, or while a merge reads
/// it, stays retired afterwards.
#[test]
fn a_file_retired_meanwhile_stays_retired() {
    let index = TieredIndex::new(encoder());
    let mut builder = RunBuilder::new(encoder());
    for file in ["a", "b"] {
        builder.add_batch(file, 0, &column(&[7])).expect("add");
    }
    index.publish(vec![builder.finish().expect("finish")], &[]);
    let mut disk = Disk::new(&cache());
    let run = Arc::clone(&index.view().run_list()[0]);
    index.publish(Vec::new(), &["a"]);
    assert!(disk.page_out(&index, &run));
    assert_eq!(disk.rows(&index.view(), 7), [("b".to_string(), 0)]);
    assert!(!disk.page_out(&index, &run), "already paged out");

    for files in [["c", "c2"], ["d", "d2"], ["e", "e2"]] {
        let mut builder = RunBuilder::new(encoder());
        for file in files {
            builder.add_batch(file, 0, &column(&[7])).expect("add");
        }
        index.publish(vec![builder.finish().expect("finish")], &[]);
        let run = Arc::clone(&index.view().run_list()[0]);
        assert!(disk.page_out(&index, &run));
    }
    let merge = index.paged_merge(usize::MAX).expect("four runs of a tier");
    // "b" takes its whole run with it; the run of "c" keeps "c2".
    index.publish(Vec::new(), &["c", "b"]);
    assert!(disk.merge(&index, &merge));
    let view = index.view();
    assert_eq!(view.paged_runs().count(), 1);
    let live = ["c2", "d", "d2", "e", "e2"].map(|file| (file.to_string(), 0));
    assert_eq!(disk.rows(&view, 7), live);
    assert_eq!(covered(&view, "c"), (false, false));
    assert!(!disk.merge(&index, &merge), "its sources were replaced");
    assert_eq!(disk.rows(&index.view(), 7), live, "no row is doubled");
}

/// New data for a file a paged run covers is refused, as it is for a resident
/// run, and a reconcile retires a paged run's files.
#[test]
fn paged_files_are_covered_and_reconciled_as_resident_ones() {
    let index = TieredIndex::new(encoder());
    index.publish_visible(vec![run_of("f", &[1])], &HashSet::from(["f"]));
    let mut disk = Disk::new(&cache());
    let run = Arc::clone(&index.view().run_list()[0]);
    assert!(disk.page_out(&index, &run));
    index.publish(vec![run_of("f", &[1])], &[]);
    assert_eq!(disk.rows(&index.view(), 1).len(), 1);
    assert_eq!(index.reconcile(&HashSet::from(["f"])), 0);
    assert_eq!(index.reconcile(&HashSet::new()), 1);
    assert_eq!(index.view().paged_runs().count(), 0);
}

/// Runs opened from storage are published for the files still visible, and a
/// file already covered keeps its run.
#[test]
fn opened_runs_are_published_for_visible_files_only() {
    let index = TieredIndex::new(encoder());
    let mut disk = Disk::new(&cache());
    index.publish(vec![run_of("held", &[5])], &[]);
    let mut opened = Vec::new();
    for files in [["held", "new"], ["gone", "gone2"]] {
        let mut builder = RunBuilder::new(encoder());
        for file in files {
            builder.add_batch(file, 0, &column(&[5])).expect("add");
        }
        let run = builder.finish().expect("finish");
        let (paged, file) = run.write_paged(INDEX, Vec::new()).expect("write");
        disk.files.insert(paged.id(), file);
        opened.push(paged);
    }
    assert_eq!(
        index.publish_paged(opened, &HashSet::from(["held", "new"])),
        1
    );
    let view = index.view();
    assert_eq!(
        disk.rows(&view, 5),
        [("held".to_string(), 0), ("new".to_string(), 0)]
    );
    assert_eq!(covered(&view, "held"), (false, true), "taken over");
    assert_eq!(covered(&view, "new"), (false, true));
}

/// A key outside a run's span needs none of its pages, and a merge past the
/// row bound is not picked.
#[test]
fn other_times_need_no_page_and_large_runs_stay_apart() {
    let index = TieredIndex::new(encoder());
    let mut disk = Disk::new(&cache());
    for part in 0..4_i64 {
        let keys: Vec<i64> = (part * 100..part * 100 + 100).collect();
        index.publish(vec![run_of(&format!("t{part}"), &keys)], &[]);
        let run = Arc::clone(&index.view().run_list()[0]);
        assert!(disk.page_out(&index, &run));
    }
    let view = index.view();
    let needed = view.needed_pages(&[&encoded(250)], &LoadedPages::new());
    assert_eq!(needed.len(), 1);
    assert_eq!(&*needed[0].0.files()[0], "t2");
    let later = view.needed_pages(&[&encoded(4_000)], &LoadedPages::new());
    assert_eq!(later.len(), 0);
    assert!(index.paged_merge(399).is_none());
    assert!(index.paged_merge(400).is_some());
}

fn two_file_run(keys: [&[i64]; 2]) -> IndexRun {
    let mut builder = RunBuilder::new(encoder());
    for (file, keys) in ["a", "b"].into_iter().zip(keys) {
        builder.add_batch(file, 0, &column(keys)).expect("add");
    }
    builder.finish().expect("finish")
}

/// Two indexes of one key type over the same file: the paged form of one's run
/// is not taken for the other's.
#[test]
fn another_indexs_paged_run_is_refused() {
    let index = TieredIndex::new(encoder());
    index.publish(vec![run_of("f", &[7])], &[]);
    let run = Arc::clone(&index.view().run_list()[0]);
    let (other, _) = run_of("f", &[9])
        .write_paged(INDEX, Vec::new())
        .expect("write");
    assert!(!index.page_out(&run, other));
    assert!(index.view().covers("f"));
}

/// A page of another run is never searched for this run's keys.
#[test]
fn another_runs_page_is_not_an_answer() {
    let index = TieredIndex::new(encoder());
    let mut disk = Disk::new(&cache());
    index.publish(vec![run_of("f", &[7])], &[]);
    let run = Arc::clone(&index.view().run_list()[0]);
    assert!(disk.page_out(&index, &run));
    let view = index.view();
    let key = encoded(7);
    let mut pages = disk.load(&view, &[&key]);
    let (other, file) = run_of("f", &[9])
        .write_paged(INDEX, Vec::new())
        .expect("write");
    let at = other.page_bytes(PageId::Keys(0)).expect("page");
    let at = usize::try_from(at.start).expect("fits")..usize::try_from(at.end).expect("fits");
    let page = other
        .decode_page(PageId::Keys(0), &file[at])
        .expect("intact");
    let id = view.paged_runs().next().expect("paged").id();
    let held = pages.get_mut(&id).expect("its pages");
    held.insert(PageId::Keys(0), Arc::new(page));
    let mut found = 0;
    let answer = view.try_paged_candidates(&key, &pages, |_| {
        found += 1;
        ControlFlow::Continue(())
    });
    assert!(answer.is_err() || found == 1, "{answer:?}, {found} rows");
}

/// What stays in memory for paged runs is counted.
#[test]
fn paged_runs_are_counted_in_heap_bytes() {
    let index = TieredIndex::new(encoder());
    let mut disk = Disk::new(&cache());
    index.publish(vec![run_of("f", &(0..50_000).collect::<Vec<_>>())], &[]);
    let run = Arc::clone(&index.view().run_list()[0]);
    assert!(disk.page_out(&index, &run));
    let view = index.view();
    let kept: usize = view.paged_runs().map(|run| run.heap_bytes()).sum();
    assert!(
        view.run_heap_bytes() >= kept,
        "{} < {kept}",
        view.run_heap_bytes()
    );
}

/// A file that becomes visible again while a merge leaves it out stays
/// covered.
#[test]
fn a_file_revived_during_a_paged_merge_stays_covered() {
    let index = TieredIndex::new(encoder());
    let mut disk = Disk::new(&cache());
    index.publish_visible(vec![two_file_run([&[1], &[2]])], &HashSet::from(["a", "b"]));
    let run = Arc::clone(&index.view().run_list()[0]);
    assert!(disk.page_out(&index, &run));
    index.reconcile_followed(&HashSet::from(["a"]));
    let merge = index
        .paged_merge(usize::MAX)
        .expect("half its rows are retired");
    index.reconcile_followed(&HashSet::from(["a", "b"]));
    assert_eq!(covered(&index.view(), "b"), (false, true));
    disk.merge(&index, &merge);
    assert_eq!(covered(&index.view(), "b"), (false, true));
}

/// Runs a closure when a merge asks for memory, which is after it read its
/// sources and before it publishes.
struct During<F>(F);

impl<F: FnMut()> crate::tiered::MergeBudget for During<F> {
    fn largest(&self) -> usize {
        usize::MAX
    }
    fn reserve(&mut self, _bytes: usize) -> bool {
        (self.0)();
        true
    }
}

/// The same for the merge of runs in memory.
#[test]
fn a_file_revived_during_a_resident_merge_stays_covered() {
    let index = TieredIndex::new(encoder());
    index.publish_visible(vec![two_file_run([&[1], &[2]])], &HashSet::from(["a", "b"]));
    index.reconcile_followed(&HashSet::from(["a"]));
    index
        .merge_step_within(&mut During(|| {
            index.reconcile_followed(&HashSet::from(["a", "b"]));
        }))
        .expect("rewrite");
    assert!(index.view().covers("b"));
}

/// A run paged out while a resident merge reads it is not kept in memory by
/// the merged run too.
#[test]
fn a_run_paged_out_during_a_resident_merge_leaves_memory() {
    let index = TieredIndex::new(encoder());
    let mut disk = Disk::new(&cache());
    for file in ["c", "d", "e", "f"] {
        index.publish(vec![run_of(file, &[1, 2, 3])], &[]);
    }
    let run = Arc::clone(&index.view().run_list()[0]);
    index
        .merge_step_within(&mut During(|| {
            assert!(disk.page_out(&index, &run));
        }))
        .expect("merge");
    let view = index.view();
    assert_eq!(disk.rows(&view, 1).len(), 4);
    for resident in view.run_list() {
        for file in resident.files() {
            assert!(view.covers(file), "{file} is held in memory and not used");
        }
    }
}

/// A resident run's file and a paged one's over the same data are different
/// objects.
#[test]
fn a_paged_runs_file_has_its_own_name() {
    let run = run_of("f", &[1, 2]);
    let (paged, file) = run.write_paged(INDEX, Vec::new()).expect("write");
    assert_ne!(paged.file_name(1), run.file_name());
    IndexRun::describe(&file).expect_err("not a resident run's file");
}

/// One key of many rows does not make a page of all of them.
#[test]
fn a_key_of_many_rows_does_not_make_a_large_page() {
    let (run, _) = run_of("f", &vec![5; 1_000_000])
        .write_paged(INDEX, Vec::new())
        .expect("write");
    let page = run.page_bytes(PageId::Keys(0)).expect("page");
    assert!(
        page.end - page.start <= 256 << 10,
        "{} bytes",
        page.end - page.start
    );
}

/// A replica takes a merged run in place of the runs it was made of, and keeps
/// a run that covers more than the one offered.
#[test]
fn a_replica_follows_the_writers_merge() {
    let (writer, replica) = (TieredIndex::new(encoder()), TieredIndex::new(encoder()));
    let shared = cache();
    let (mut disk, mut remote) = (Disk::new(&shared), Disk::new(&shared));
    let mut live: HashSet<&str> = HashSet::new();
    let open = |file: &[u8]| {
        let tail = &file[file.len() - PagedRun::footer_len()..];
        let trailer = PagedRun::trailer_bytes(file.len() as u64, tail).expect("footer");
        PagedRun::open(
            &file[usize::try_from(trailer.start).expect("fits")..],
            INDEX,
        )
        .expect("open")
    };
    let mut follow = |file: &Vec<u8>, live: &HashSet<&str>| {
        let run = open(file);
        remote.files.insert(run.id(), file.clone());
        let published = replica.publish_paged(vec![run], live);
        let rows = remote.rows(&replica.view(), 7);
        (published, rows, replica.view().paged_runs().count())
    };
    let mut files = Vec::new();
    for name in ["a", "b", "c", "d"] {
        live.insert(name);
        writer.publish(vec![run_of(name, &[7])], &[]);
        assert!(disk.page_out(&writer, &writer.view().run_list()[0]));
        let id = writer.view().paged_runs().last().expect("paged").id();
        files.push(disk.files[&id].clone());
        follow(&files[files.len() - 1], &live);
    }
    let merge = writer.paged_merge(usize::MAX).expect("four runs");
    assert!(disk.merge(&writer, &merge));
    let id = writer.view().paged_runs().next().expect("merged").id();
    let expected = disk.rows(&writer.view(), 7);
    assert_eq!(expected.len(), 4);
    assert_eq!(follow(&disk.files[&id], &live), (1, expected.clone(), 1));
    assert_eq!(
        follow(&files[0], &live),
        (0, expected, 1),
        "a source is stale"
    );
}

/// Lookups on many threads, while others publish, page out, merge in memory
/// and on disk, and retire, always find each lasting row once, and never one
/// of a file retired before the lookup's view.
#[test]
fn lookups_stay_exact_while_the_index_changes() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let index = TieredIndex::new(encoder());
    let disk = parking_lot::RwLock::new(Disk::new(&Arc::new(PageCache::new(32 << 10))));
    // Round `r` publishes "k{r}", which stays, and "t{r}", retired soon after.
    let (published, retired) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let done = AtomicBool::new(false);
    let checks = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    for run in index.view().run_list() {
                        let (paged, file) = run.write_paged(INDEX, Vec::new()).expect("write");
                        disk.write().files.insert(paged.id(), file);
                        index.page_out(&run, paged);
                    }
                    std::thread::yield_now();
                }
            });
            scope.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    index.merge_step().expect("resident merge");
                    if let Some(merge) = index.paged_merge(usize::MAX) {
                        let (merged, file) = {
                            let disk = disk.read();
                            let read = |run: &PagedRun, page| Ok(disk.bytes(run, page).to_vec());
                            merge.write(read, Vec::new()).expect("merge")
                        };
                        disk.write().files.insert(merged.id(), file);
                        index.publish_paged_merge(&merge, merged);
                    }
                    std::thread::yield_now();
                }
            });
        }
        for seed in 0..2 {
            let (index, disk, done) = (&index, &disk, &done);
            let (published, retired, checks) = (&published, &retired, &checks);
            scope.spawn(move || {
                let mut rng = StdRng::seed_from_u64(seed);
                while !done.load(Ordering::Acquire) {
                    let rounds = published.load(Ordering::Acquire);
                    let gone = retired.load(Ordering::Acquire);
                    let view = index.view();
                    let rows = disk.read().rows(&view, rng.random_range(0..20));
                    for round in 0..rounds {
                        let name = format!("k{round}");
                        let count = rows.iter().filter(|(file, _)| *file == name).count();
                        assert_eq!(count, 1, "round {round} of {rounds}: {rows:?}");
                    }
                    for round in 0..gone {
                        assert!(!rows.iter().any(|(file, _)| *file == format!("t{round}")));
                    }
                    checks.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        let keys: Vec<i64> = (0..20).collect();
        for round in 0..150 {
            let mut builder = RunBuilder::new(encoder());
            for file in [format!("k{round}"), format!("t{round}")] {
                builder.add_batch(&file, 0, &column(&keys)).expect("add");
            }
            index.publish(vec![builder.finish().expect("finish")], &[]);
            published.store(round + 1, Ordering::Release);
            if round >= 3 {
                index.publish(Vec::new(), &[&format!("t{}", round - 3)]);
                retired.store(round - 2, Ordering::Release);
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        done.store(true, Ordering::Release);
    });
    assert!(checks.load(Ordering::Relaxed) > 20);
    assert!(index.view().paged_runs().count() < 150, "runs were merged");
}

/// Large runs at the low end of a tier do not keep the smaller ones after
/// them from merging.
#[test]
fn large_runs_do_not_hold_up_smaller_ones() {
    let index = TieredIndex::new(encoder());
    let mut disk = Disk::new(&cache());
    let mut next = 0;
    for (at, rows) in [600, 600, 600, 600, 300, 300, 300, 300]
        .into_iter()
        .enumerate()
    {
        let keys: Vec<i64> = (next..next + rows).collect();
        next += rows;
        index.publish(vec![run_of(&format!("f{at}"), &keys)], &[]);
        assert!(disk.page_out(&index, &index.view().run_list()[0]));
    }
    let merge = index.paged_merge(1_400).expect("the four of 300 rows");
    assert_eq!(merge.runs().map(|run| run.len()).sum::<usize>(), 1_200);
}

/// Of two runs over the same live files the one without retired rows is kept,
/// in whichever order they come, and one offered again changes nothing.
#[test]
fn a_run_with_retired_rows_does_not_replace_its_rewrite() {
    let write = |files: &[&str]| {
        let mut builder = RunBuilder::new(encoder());
        for file in files {
            builder.add_batch(file, 0, &column(&[1])).expect("add");
        }
        let run = builder.finish().expect("finish");
        run.write_paged(INDEX, Vec::new()).expect("write").0
    };
    let live = HashSet::from(["a", "b"]);
    for order in [[2, 4], [4, 2]] {
        let index = TieredIndex::new(encoder());
        for files in order {
            index.publish_paged(vec![write(&["a", "b", "x", "y"][..files])], &live);
        }
        let kept = Arc::clone(index.view().paged_runs().next().expect("paged"));
        assert_eq!(kept.files().len(), 2, "{order:?}");
        assert_eq!(index.publish_paged(vec![write(&["a", "b"])], &live), 0);
        assert!(Arc::ptr_eq(
            &kept,
            index.view().paged_runs().next().expect("paged")
        ));
    }
}

/// A run published before its write is visible stays through the reconciles
/// that do not see it yet, and one that cannot be read any more is let go
/// without its files being taken from the run that replaced it.
#[test]
fn pending_and_unreadable_paged_runs() {
    let write = |file: &str| {
        let run = run_of(file, &[7]);
        run.write_paged(INDEX, Vec::new()).expect("write").0
    };
    let index = TieredIndex::new(encoder());
    assert_eq!(index.publish_paged_pending(vec![write("a"), write("a")]), 1);
    assert_eq!(index.reconcile(&HashSet::new()), 0);
    assert_eq!(covered(&index.view(), "a"), (false, true));
    index.reconcile(&HashSet::from(["a"]));

    let stale = Arc::clone(index.view().paged_runs().next().expect("paged"));
    assert!(index.drop_paged_run(&stale));
    assert_eq!(covered(&index.view(), "a"), (false, false));
    assert_eq!(
        index.publish_paged(vec![write("a")], &HashSet::from(["a"])),
        1
    );
    assert!(!index.drop_paged_run(&stale));
    assert_eq!(covered(&index.view(), "a"), (false, true));
}

/// A replica that holds a run in memory takes the paged form the writer
/// replaced it with, once.
#[test]
fn a_replica_follows_the_writers_page_out() {
    let live = HashSet::from(["f"]);
    let run = run_of("f", &[1, 2]);
    let write = || run.write_paged(INDEX, Vec::new()).expect("write").0;
    let index = TieredIndex::new(encoder());
    index.publish_visible(vec![run_of("f", &[1, 2])], &live);
    assert_eq!(index.publish_paged(vec![write()], &live), 1);
    assert_eq!(index.view().run_list().len(), 0);
    assert_eq!(covered(&index.view(), "f"), (false, true));
    assert_eq!(index.publish_paged(vec![write()], &live), 0);
}

/// What replaces a resident run can be the run as its file reads back, and not
/// one opened from another file, even over the same data files.
#[test]
fn a_run_opened_from_its_file_is_paged_out() {
    let live = HashSet::from(["f"]);
    let index = TieredIndex::new(encoder());
    index.publish_visible(vec![run_of("f", &[1, 2])], &live);
    let run = index.view().run_list().remove(0);
    let open = |run: &IndexRun| {
        let (written, file) = run.write_paged(INDEX, Vec::new()).expect("write");
        let tail = &file[file.len() - PagedRun::footer_len()..];
        let trailer = PagedRun::trailer_bytes(file.len() as u64, tail).expect("footer");
        let start = usize::try_from(trailer.start).expect("fits");
        let opened = PagedRun::open(&file[start..], INDEX).expect("open");
        (written, opened)
    };
    let (written, mut opened) = open(&run);
    let (_, mut other) = open(&run_of("f", &[1, 3]));
    assert!(!other.stand_in_for(&written));
    assert!(!index.page_out(&run, other));
    assert!(opened.stand_in_for(&written));
    assert!(index.page_out(&run, opened));
    assert_eq!(covered(&index.view(), "f"), (false, true));
}

/// Only runs whose write is visible are offered for paging out, and a retired
/// file does not hold back the rest of its run.
#[test]
fn a_pending_run_is_not_settled() {
    let index = TieredIndex::new(encoder());
    let settled = || {
        let view = index.view();
        (view.settled_runs().map(|run| run.files()[0].to_string())).collect::<Vec<_>>()
    };
    index.publish(vec![two_file_run([&[1], &[2]])], &[]);
    assert_eq!(settled().len(), 0);
    let first = index.view().run_list()[0].files()[0].to_string();
    index.reconcile(&HashSet::from([&*first]));
    assert_eq!(settled().len(), 0);
    for _ in 0..UNSEEN_GRACE {
        index.reconcile(&HashSet::from([&*first]));
    }
    assert_eq!(settled(), [first]);
}

/// A run's file guard goes when the last of its holders does: the index, a
/// view taken before the run was let go, or a merge that reads it.
#[test]
fn a_files_guard_outlives_every_reader() {
    let live = HashSet::from(["a", "b", "c", "d"]);
    let index = TieredIndex::new(encoder());
    let guard: Arc<dyn std::any::Any + Send + Sync> = Arc::new(());
    for file in ["a", "b", "c", "d"] {
        let run = run_of(file, &[7]);
        let paged = run.write_paged(INDEX, Vec::new()).expect("write").0;
        let paged = paged.with_attached(Arc::clone(&guard));
        assert!(paged.attached().is_some());
        assert_eq!(index.publish_paged(vec![paged], &live), 1);
    }
    assert_eq!(Arc::strong_count(&guard), 5);
    let view = index.view();
    let merge = index.paged_merge(usize::MAX).expect("four runs");
    index.reconcile(&HashSet::new());
    assert_eq!(covered(&index.view(), "a"), (false, false));
    assert_eq!(Arc::strong_count(&guard), 5);
    drop(view);
    assert_eq!(Arc::strong_count(&guard), 5);
    drop(merge);
    assert_eq!(Arc::strong_count(&guard), 1);
}

/// A replica holds the paged runs its writer registers, whichever order they
/// arrive in, and covers each file once.
#[test]
fn a_replica_holds_the_registered_paged_runs() {
    let write = |run: &IndexRun| run.write_paged(INDEX, Vec::new()).expect("write").0;
    let index = TieredIndex::new(encoder());
    let live = HashSet::from(["a", "b", "c"]);
    let covers = |file| covered(&index.view(), file);
    index.publish_visible(vec![run_of("a", &[1]), run_of("c", &[3])], &live);

    let [a, b] = ["a", "b"].map(|file| write(&run_of(file, &[1])));
    let sources = [a.id(), b.id()];
    assert_eq!(index.follow_paged(vec![a, b], |_| true, &live).len(), 0);
    assert_eq!(covers("a"), (false, true), "a paged run owns its file");
    assert_eq!(covers("c"), (true, false));

    let merged = write(&two_file_run([&[1], &[1]]));
    let id = merged.id();
    let left = index.follow_paged(vec![merged], |_| true, &live);
    let left: HashSet<u64> = left.iter().map(|run| run.id()).collect();
    assert_eq!(
        left,
        HashSet::from(sources),
        "the merged run stands for both"
    );
    assert_eq!(index.view().paged_runs().count(), 1);

    let stale = index.follow_paged(vec![write(&run_of("a", &[1]))], |_| true, &live);
    assert_eq!(stale.len(), 1);
    assert_eq!((covers("a"), covers("b")), ((false, true), (false, true)));

    let left = index.follow_paged(vec![write(&run_of("a", &[1]))], |run| run.id() != id, &live);
    assert_eq!(left.len(), 1, "an unregistered run goes");
    assert_eq!((covers("a"), covers("b")), ((false, true), (false, false)));

    assert_eq!(index.retain_paged(|_| false).len(), 1);
    assert_eq!((covers("a"), covers("c")), ((false, false), (true, false)));
}
