---
name: verify-search-limit-and-ties
description: Drive real `spiced` starts over HTTP to prove `POST /v1/search` returns every requested result up to the 10,000 limit and that rows tied on score at a search's `limit` cutoff are the same on every fresh start. Use when changing search candidate limits, `CandidateGeneration`, the RRF aggregation or `rrf()` ranking, `vector_search` ordering, or how full-text hits are ranked in `crates/search/src/generation/text_search`.
---

# Verify search limits and tie-breaking against running `spiced`

Two contracts, both only visible on a real runtime:

1. **No silent cap.** `/v1/search` accepts `limit` from 1 to 10,000 per dataset. Its hybrid pipeline asks each candidate generator (`vector_search`, `text_search`) for a candidate pool; a generator called without a `limit` returns its own default of 1,000 rows, which capped every response at 1,000 with no error.
2. **Deterministic ties.** A search orders by score, then primary key. Tantivy alone breaks score ties by `DocAddress` (the segment a document was written to), which differs between index builds of the same data, so which tied rows made the `limit` cutoff changed on every start. `rrf()` and the `/v1/search` fusion ranked tied candidates in arrival order for the same reason.

A unit test cannot show either: the cap comes from the wiring between `/v1/search` and the SQL search functions, and the tie nondeterminism from multi-threaded index builds. This skill is the pstack-style proof.

## Build

`/v1/search` needs the `models` feature (default features include it).

```bash
CARGO_TARGET_DIR=/var/tmp/spiceai-target cargo build -p spiced -j 3
```

For a before/after, build the base commit in a separate worktree and keep both binaries; do not switch the candidate checkout.

## Run

```bash
.agents/skills/verify-search-limit-and-ties/helpers/verify-search-limit-and-ties.sh /var/tmp/spiceai-target/debug/spiced 6
```

The helper needs network access to the public `s3://spice-datasets-gjezag77s0hu/tpch/supplier/` (10,000 TPC-H suppliers, pinned in `.github/ci-cache/demo-datasets.json`) and to Hugging Face for `model2vec:minishlab/potion-base-8M`. For each start it:

1. Writes a Spicepod in a fresh `mktemp -d`: Cayenne `mode: file`, full-text search (`index_store: file`) and embeddings on `s_comment`, primary key `s_suppkey`. Every start rebuilds the index from scratch.
2. Refuses to run if something already answers on `HTTP_PORT` (default 18593), starts only this `spiced`, waits for `/v1/ready`, and stops the pid it started (never `pkill`). `KEEP=1` keeps the work directories.
3. Prints, per start: `text_search(supplier, 'notornis', s_comment, 5)` ids (8 rows tie at one BM25 score for the last 4 slots), the same without `ORDER BY`, `count(*)` and top 20 of `rrf(vector_search(..., 50), text_search(..., 50))`, and the sorted ids of `/v1/search` with `limit: 5`.
4. On the first start only, prints `/v1/search` result counts for `limit` 999, 1000, 1001, 5000, 10000 and 10001 (`dolphins`, which every row matches through the vector leg), for `regular` at 1001/5000/10000, and `vector_search` counts at the same limits as the SQL reference.
5. Prints a `summary` line with the number of distinct results per query across starts.

## Expected

| line | base (bug) | fixed |
|---|---|---|
| `v1_search_limit=1001/5000/10000` | `200 1000` | `200 1001` / `200 5000` / `200 10000` |
| `v1_search_limit=10001` | `400` naming the maximum 10000 | same `400` |
| `summary text_search_notornis_5` | more than 1 (often 6 of 6) | `1` |
| `summary rrf_count` / `rrf_top20` | more than 1 | `1` |
| `summary v1_search_notornis_5` | `1` (the vector leg dominates) | `1` |

## Proof

Run the helper against the base binary and the candidate, and paste both outputs into the PR: the `v1_search_limit` lines and the `summary` line are the before/after. A compile or the unit tests alone are not proof.
