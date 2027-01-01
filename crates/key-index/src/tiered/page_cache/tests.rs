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
use crate::test_support::{INDEX, run_of, word};
use crate::tiered::{PagedRun, Pages};

/// A decoded key page, all of one size.
fn page() -> Arc<Page> {
    let keys: Vec<i64> = (0..512).collect();
    let (run, file) = run_of("f", &keys)
        .write_paged(INDEX, Vec::new())
        .expect("write");
    Arc::new(decode(&run, &file, PageId::Keys(0)))
}

/// `page` as page `at` of run `run`.
fn as_page(page: &Page, run: u64, at: u32) -> Arc<Page> {
    Arc::new(page.renamed(run, PageId::Keys(at)))
}

fn decode(run: &PagedRun, file: &[u8], page: PageId) -> Page {
    let bytes = run.page_bytes(page).expect("page");
    let bytes =
        usize::try_from(bytes.start).expect("fits")..usize::try_from(bytes.end).expect("fits");
    run.decode_page(page, &file[bytes]).expect("intact")
}

/// A cache of `pages` pages.
fn cache_of(pages: usize) -> (PageCache, Arc<Page>) {
    let page = page();
    let cache = PageCache::new(cost(&page) * pages);
    assert_eq!(cache.shards.len(), 1);
    (cache, page)
}

fn held(cache: &PageCache, run: u64, pages: std::ops::Range<u32>) -> Vec<u32> {
    let shard = cache.shards[0].lock();
    pages
        .filter(|&at| {
            let key = (run, PageId::Keys(at));
            shard.probation.contains(&key) || shard.protected.contains(&key)
        })
        .collect()
}

#[test]
fn the_least_recently_used_page_goes_first_and_the_bound_holds() {
    let (cache, page) = cache_of(10);
    for at in 0..25 {
        cache.insert(&as_page(&page, 1, at));
        assert!(cache.bytes() <= cost(&page) * 10);
    }
    assert_eq!(held(&cache, 1, 0..25), (15..25).collect::<Vec<_>>());
}

/// Pages used twice survive a pass over ten times the cache.
#[test]
fn one_pass_over_many_pages_keeps_the_pages_in_use() {
    let (cache, page) = cache_of(10);
    for at in 0..5 {
        cache.insert(&as_page(&page, 1, at));
        assert!(cache.get(1, PageId::Keys(at)).is_some());
    }
    for at in 0..100 {
        cache.insert(&as_page(&page, 2, at));
    }
    assert_eq!(held(&cache, 1, 0..5), (0..5).collect::<Vec<_>>());
    assert_eq!(cache.bytes(), cost(&page) * 10);
}

/// Protected pages do not fill the cache, so what is newly in use can enter
/// and an old working set leaves.
#[test]
fn a_new_working_set_replaces_the_old_one() {
    let (cache, page) = cache_of(10);
    for run in 1..=2 {
        for _ in 0..4 {
            for at in 0..8 {
                if cache.get(run, PageId::Keys(at)).is_none() {
                    cache.insert(&as_page(&page, run, at));
                }
            }
        }
    }
    assert!(
        held(&cache, 2, 0..8).len() >= 6,
        "{:?}",
        held(&cache, 2, 0..8)
    );
}

#[test]
fn a_forgotten_run_frees_its_pages_and_no_other() {
    let (cache, page) = cache_of(10);
    for run in 1..=2 {
        for at in 0..4 {
            cache.insert(&as_page(&page, run, at));
        }
        assert!(cache.get(run, PageId::Keys(0)).is_some());
    }
    cache.forget_run(1);
    assert_eq!(cache.bytes(), cost(&page) * 4);
    assert_eq!(held(&cache, 2, 0..4), (0..4).collect::<Vec<_>>());
    assert!(cache.get(1, PageId::Keys(0)).is_none());
}

/// Two runs over the same keys never answer from each other's pages, even
/// when the first is gone and opened again.
#[test]
fn runs_sharing_a_cache_keep_their_pages_apart() {
    let files: Vec<(PagedRun, Vec<u8>)> = ["a", "b"]
        .iter()
        .enumerate()
        .map(|(at, file)| {
            let skip = i64::try_from(at).expect("small");
            let keys: Vec<i64> = (skip..600 + skip).collect();
            run_of(file, &keys)
                .write_paged(INDEX, Vec::new())
                .expect("write")
        })
        .collect();
    let cache = PageCache::new(1 << 20);
    for _ in 0..3 {
        for (at, (run, file)) in files.iter().enumerate() {
            let mut pages = Pages::new();
            for _ in 0..2 {
                for id in run.needed(&[word(300)], &pages) {
                    let page = cache.get(run.id(), id).unwrap_or_else(|| {
                        let page = Arc::new(decode(run, file, id));
                        cache.insert(&page);
                        page
                    });
                    pages.insert(id, page);
                }
            }
            let mut rows = Vec::new();
            let flow = run
                .rows(word(300), &pages, |_, position| {
                    rows.push(position);
                    std::ops::ControlFlow::Continue(())
                })
                .expect("loaded");
            assert!(flow.is_continue());
            assert_eq!(rows, [300 - at as u64]);
        }
    }
    assert_ne!(files[0].0.id(), files[1].0.id());
    assert!(cache.hits_and_misses().0 > 0);
}

/// A page larger than the cache is not kept and pushes nothing out.
#[test]
fn a_page_past_the_bound_is_not_kept() {
    let page = page();
    let cache = PageCache::new(cost(&page) - 1);
    cache.insert(&as_page(&page, 1, 0));
    assert_eq!(cache.bytes(), 0);
}

/// A forgotten run leaves no trace among the remembered keys.
#[test]
fn a_forgotten_run_is_not_remembered() {
    let (cache, page) = cache_of(10);
    for at in 0..20 {
        cache.insert(&as_page(&page, 1, at));
    }
    cache.forget_run(1);
    assert_eq!(cache.shards[0].lock().gone.len(), 0);
}

/// Using a page nearly as large as the cache leaves the protected ones
/// protected.
#[test]
fn a_page_past_the_protected_part_displaces_no_protected_page() {
    let (run, file) = run_of("f", &[1])
        .write_paged(INDEX, Vec::new())
        .expect("write");
    let small = Arc::new(decode(&run, &file, PageId::Keys(0)));
    let keys: Vec<i64> = (0..512).flat_map(|key| [key; 16]).collect();
    let (run, file) = run_of("f", &keys)
        .write_paged(INDEX, Vec::new())
        .expect("write");
    let large = Arc::new(decode(&run, &file, PageId::Keys(0)));
    let limit = cost(&large) + cost(&small) + 100;
    let cache = PageCache::new(limit);
    assert!(
        cost(&large) > protected_limit(limit),
        "the page is too small to tell"
    );
    cache.insert(&as_page(&small, 1, 0));
    assert!(cache.get(1, PageId::Keys(0)).is_some());
    cache.insert(&large);
    assert!(cache.get(run.id(), PageId::Keys(0)).is_some());
    let shard = cache.shards[0].lock();
    assert!(shard.protected.contains(&(1, PageId::Keys(0))));
}

/// Shrinking lets go of pages at once and holds for what is read next.
#[test]
fn a_smaller_limit_holds_at_once() {
    let (cache, page) = cache_of(10);
    for at in 0..10 {
        cache.insert(&as_page(&page, 1, at));
    }
    cache.resize(cost(&page) * 3);
    assert_eq!(cache.bytes(), cost(&page) * 3);
    cache.insert(&as_page(&page, 1, 20));
    assert_eq!(cache.bytes(), cost(&page) * 3);
}

/// Pages protected under a larger limit make room for what is read next.
#[test]
fn a_smaller_limit_keeps_new_pages() {
    let (cache, page) = cache_of(10);
    for _ in 0..2 {
        for at in 0..8 {
            cache.insert(&as_page(&page, 1, at));
            let _ = cache.get(1, PageId::Keys(at));
        }
    }
    assert_eq!(
        cache.shards[0].lock().probation_bytes,
        0,
        "all are protected"
    );
    cache.resize(cost(&page));
    for at in 20..25 {
        cache.insert(&as_page(&page, 1, at));
        assert!(cache.get(1, PageId::Keys(at)).is_some(), "page {at}");
    }
}

/// Over many shards and threads, the bound holds and a forgotten run is gone
/// from all of them.
#[test]
fn many_threads_share_a_sharded_cache() {
    let page = page();
    let limit = 16 << 20;
    let cache = PageCache::new(limit);
    assert!(cache.shards.len() > 1);
    std::thread::scope(|scope| {
        for run in 1..=4 {
            let (cache, page) = (&cache, &page);
            scope.spawn(move || {
                for at in 0..2_000 {
                    cache.insert(&as_page(page, run, at));
                    if let Some(found) = cache.get(run, PageId::Keys(at / 2)) {
                        assert_eq!((found.run(), found.id()), (run, PageId::Keys(at / 2)));
                    }
                    assert!(cache.bytes() <= limit);
                }
            });
        }
    });
    let used = cache
        .shards
        .iter()
        .filter(|shard| !shard.lock().probation.is_empty());
    assert_eq!(used.count(), cache.shards.len());
    cache.forget_run(1);
    for at in 0..2_000 {
        assert!(cache.get(1, PageId::Keys(at)).is_none());
    }
    assert!(cache.bytes() > 0);
}

/// Forgetting the run that holds the cache lets go of the keys remembered in
/// proportion to it.
#[test]
fn remembered_keys_shrink_with_the_cache() {
    let (cache, page) = cache_of(10);
    for (run, pages) in [(2, 20), (1, 10)] {
        for at in 0..pages {
            cache.insert(&as_page(&page, run, at));
        }
    }
    cache.forget_run(1);
    let shard = cache.shards[0].lock();
    assert!(shard.gone.len() <= shard.probation.len() + shard.protected.len());
}

/// Whatever resizes and lookups run at once, the last limit holds.
#[test]
fn concurrent_resizes_leave_the_cache_within_its_limit() {
    let (cache, page) = cache_of(40);
    for _ in 0..200 {
        std::thread::scope(|scope| {
            for pages in [3, 40] {
                let (cache, page) = (&cache, &page);
                scope.spawn(move || {
                    for at in 0..20 {
                        cache.resize(cost(page) * pages);
                        cache.insert(&as_page(page, 1, at));
                        let _ = cache.get(1, PageId::Keys(at));
                    }
                });
            }
        });
        let limit = cache.shard_limit.load(Ordering::Relaxed);
        assert!(cache.bytes() <= limit, "{} over {limit}", cache.bytes());
    }
}

/// A cache that starts with no memory keeps nothing, and is split over shards
/// once it is given some.
#[test]
fn a_cache_grows_from_nothing_over_many_shards() {
    let page = page();
    let cache = PageCache::growing(0, 64 << 20);
    let fill = || {
        for at in 0..1_000 {
            cache.insert(&as_page(&page, 1, at));
        }
    };
    fill();
    assert_eq!(cache.bytes(), 0);
    assert_eq!(cache.shards.len(), MAX_SHARDS);
    let limit = cost(&page) * 160;
    cache.resize(limit);
    fill();
    assert!(cache.bytes() <= limit && cache.bytes() > limit / 2);
}
