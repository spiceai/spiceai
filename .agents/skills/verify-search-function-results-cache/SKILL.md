---
name: verify-search-function-results-cache
description: Verify that an accelerated refresh evicts cached SQL results read through text_search or vector_search, as it evicts /v1/search results, while plain SQL over the dataset keeps its sql_results item_ttl.
---

# Verify search-function SQL results follow a refresh

## When to use

After changing the SQL results cache's table tracking or invalidation
(`crates/cache/src/lib.rs` `Caching::invalidate_for_refresh`,
`crates/cache/src/utils.rs` `with_search_function_dependencies`), the search table
functions' providers (`SearchQueryProvider::udtf_source`, the `vector_search`
providers in `crates/runtime/src/embeddings/udtf.rs`), or how a refresh reaches the
caches.

## Steps

1. Build `spiced` with the change. `--no-default-features` is enough: Cayenne and
   full-text search are always built in.
2. Run `.agents/skills/verify-search-function-results-cache/repro.sh <spiced> <empty-work-dir>`.
   It starts a fresh runtime on ports 18910-18912 with a fresh Cayenne `docs` dataset
   (`sql_results.item_ttl: 60s`), caches each query, refreshes `docs` so doc 5 contains
   `zulu`, and repeats the queries.
3. Run it twice, each from a fresh work dir.
4. Automated coverage: `cargo test -p cache --lib -- search_function refresh_`.

## Pass / fail

- Pass, after the refresh:
  - `search after refresh` is `MISS [{"id":5}]`.
  - `sql text_search after` is `MISS [{"id":5}]`, and `sql text_search again` is `HIT [{"id":5}]`.
  - `sql subquery after` is `MISS [{"n":1}]`.
  - `sql plain after (TTL)` stays `HIT [{"n":0}]`: a refresh does not evict SQL that
    only scans the dataset (documented `item_ttl` behavior).
  - `sql rrf ...` reports no cache status: `rrf` is never cached.
- Fail: `sql text_search after` is `HIT []` (the pre-refresh result, until `item_ttl`).
- Known gap: a `LATERAL` search (`sql lateral ...`) is not evicted by a refresh, because
  the bound function does not expose its table.
