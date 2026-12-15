---
name: verify-refresh-request-body
description: Drive a real `spiced` over HTTP to prove how `POST /v1/datasets/{name}/acceleration/refresh` (and any other route using the shared `OptionalJson` extractor) treats its optional JSON body across header shapes - no body, an empty body with a JSON or form `Content-Type`, whitespace, `{}`, valid overrides, a JSON body under a form `Content-Type`, malformed JSON, and an unknown `refresh_mode`. Use when changing `crates/runtime-http/src/optional_json.rs`, the refresh handler, or HTTP body extraction.
---

# Verify the refresh request body

Unit tests in `crates/runtime-http/src/optional_json.rs` cover the extractor alone. This skill proves the route a user calls, on a built `spiced`, the way curl, the SDKs, and a proxy that adds `Content-Type: application/json` to a body-less POST call it.

## Build

```bash
CC=cc CXX=g++ cargo build -p spiced --no-default-features
```

The file connector and Cayenne acceleration are always linked, so no network or extra features are needed.

## Run

```bash
.agents/skills/verify-refresh-request-body/helpers/verify-refresh-body.sh target/debug/spiced
```

The helper:

1. Seeds a local CSV and a Cayenne-accelerated `file:` dataset `events` under a fresh `mktemp -d` work directory (override with `WORK_DIR`, which must be empty or new).
2. Refuses to run if anything already answers on `HTTP_ADDR`, then starts only this `spiced` on `HTTP_ADDR` (default `127.0.0.1:18391`) plus side ports, logging to `$WORK_DIR/spiced.log`, and records its pid. It then requires that `spiced` to hold the listening socket on `HTTP_ADDR` (`/proc/net/tcp` on Linux, `lsof` on macOS) once it is ready, and again after the last request; otherwise it exits 1, because another process answered. `HTTP_ADDR` must be one IPv4 address and port.
3. Waits for `GET /v1/ready` to answer a whole HTTP 200 `ready` (90s timeout) while that `spiced` still runs (bash still lists it as its own unreaped child, so its pid cannot name another process). An open port, or an answer cut off before its end, is not ready.
4. Sends each body shape and prints one line per case: `case | HTTP status | body`. It then exits 1, naming each case, if any status differs from the table below.
5. Stops the pid it started (never `pkill`), with `TERM` and then `KILL` if it still runs 10 s later, each only while bash still lists it as its own unreaped child, and removes the work directory it created unless `KEEP=1`, or the run started `spiced` and did not pass (it failed or was interrupted); such a run keeps it and prints its path. One still running 5 s after `KILL` is left, with its work directory, and named in a warning, and the run fails: it exits 1, or with its own status if it had already failed. A `WORK_DIR` you pass is never removed.

To point it at an already-running instance, pass `--url http://host:port` instead of a binary; it then skips launch and teardown. Use a dataset name with `DATASET=` if it is not `events`.

## Expected after the `OptionalJson` fix

| case | expected |
|---|---|
| no body, no Content-Type | 201 |
| empty body, `Content-Type: application/json` | 201 |
| empty body, `Content-Type: application/x-www-form-urlencoded` | 201 |
| whitespace body, `Content-Type: application/json` | 201 |
| `{}` | 201 |
| `{"refresh_mode":"full"}` | 201 |
| `{"refresh_mode":"bogus"}` under `application/x-www-form-urlencoded` (`curl -d`) | 415, unchanged: a form or `text/plain` body is a cross-site simple request and must not carry overrides |
| `{"refresh_mode":"bogus"}` with no `Content-Type` | 201, unchanged: the body is ignored, as `Option<Json<T>>` did |
| malformed JSON `{not json` | 400 `Failed to parse the request body as JSON` |
| `{"refresh_mode":"bogus"}` | 422, with a body that names `refresh_mode 'bogus'`; runtimes before #15876, such as v2.4.3, name it in serde's words, `` unknown variant `bogus`, expected one of `disabled` `` |

Before the fix, the empty and whitespace bodies with `Content-Type: application/json` return 400 `Failed to parse the request body as JSON: EOF while parsing a value at line 1 column 0`, and an empty body under a form `Content-Type` returns 415. Every other row is unchanged by the fix.

## Proof

Run the helper against the binary built before the change and the one after, and keep both outputs: the one before exits 1 and names the cases the fix changes, and the one after exits 0. A compile or the unit tests alone are not proof.
