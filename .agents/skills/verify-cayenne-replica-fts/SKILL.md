---
name: verify-cayenne-replica-fts
description: Drive two `spiced` processes on one file:// state location to prove a Cayenne replica answers text_search and POST /v1/search with the same hits as the writer (object-native replicas; sidecar FTS).
---

# Verify Cayenne replica full-text search

## When to use

After changing replica index follow, `wait_for_writer_load`, `Index::follows_committed_accelerator`, or object-native Cayenne replicas, confirm a replica does not return HTTP 200 with empty `text_search` / `/v1/search` while `count(*)` is full.

A compile, `cargo test`, or an in-process runtime test is not this proof: `SPICE_INSTANCE_ID` is process-global, so writer and replica must be two processes.

## Build

File connector, Cayenne, and `text_search` are always linked. `POST /v1/search` is only registered when `spiced` is built with the `models` feature. Default `spiced` features include it.

```bash
CC=cc CXX=g++ cargo build -p spiced
```

The binary is `target/debug/spiced`. For a before/after, build trunk in a separate worktree (or a separate `CARGO_TARGET_DIR`) — do not switch this checkout off the candidate branch.

## Run

```bash
.agents/skills/verify-cayenne-replica-fts/helpers/verify-cayenne-replica-fts.sh target/debug/spiced
```

The helper:

1. Writes a six-row CSV (`id`, `body`; ids 1, 3, 4 contain `apple`) and a Spicepod with `cayenne_vnext: enabled`, `runtime.state.location: file://…/`, Cayenne `mode: file` full refresh, and FTS on `body`, under a fresh `mktemp -d` on `/tmp` (override with `WORK_DIR`, which must be empty or new). `WORK_DIR` must be on a filesystem that supports hard links — the `file://` state store uses them for conditional puts. `/tmp` on ext4 works; a FUSE artifact mount often returns `Operation not permitted`.
2. Starts the writer (`SPICE_INSTANCE_ID=w`) then the replica (`SPICE_INSTANCE_ID=r`) on distinct ports. Refuses to run if anything already answers on those ports. Logs to `$WORK_DIR/{writer,replica}.log`.
3. Prints `git_head` and binary identity, then:
   - writer `count(*)` and `text_search` ids
   - replica `count(*)` and `text_search` ids at +5 s after replica `/v1/ready`
   - the same after a writer refresh that deletes id 1 and inserts id 7 (`apple cider`), at +5 s
   - replica `POST /v1/search` result length at both checkpoints
4. Stops the pids it started (never `pkill`) and removes the work directory it created unless `KEEP=1`. A `WORK_DIR` you pass is never removed.

Run twice on the same binary for two clean runs. A passing binary shows replica ids `1,3,4` at +5 s and `3,4,7` after the writer refresh, matching the writer, with `/v1/search` length 3. A regression shows replica `text_search` ids empty (and `/v1/search` length 0) while `count(*)` is 6.

## Pass / fail

- Pass: replica `text_search` and `/v1/search` match the writer at +5 s and after a writer refresh; `count(*)` is 6 on both.
- Fail: replica `count(*)` is 6 (or 6 after refresh) but `text_search` / `/v1/search` return `[]` with HTTP 200.
