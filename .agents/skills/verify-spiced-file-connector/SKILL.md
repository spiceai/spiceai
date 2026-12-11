---
name: verify-spiced-file-connector
description: Drive a real `spiced` file-connector spicepod over HTTP SQL to prove CSV/TSV header name-binding and JSON/NDJSON schema-mismatch behavior (reorder, rename, restore) on federated and accelerated datasets. Use when changing file-connector formats, CSV header projection, or file schema-drift handling.
---

# Verify `spiced` file-connector datasets

This skill drives a built `spiced` the way a user does: a file-connector spicepod, HTTP SQL, `/v1/ready`, `/v1/datasets`, and on-demand acceleration refresh. It does not treat unit tests or a compile as proof.

## Launch

Build a slim runtime (file connector and Cayenne acceleration are always linked; extra connectors are not needed):

```bash
CC=cc CXX=g++ cargo build -p spiced --no-default-features
```

The binary is `target/debug/spiced`.

Create an isolated work directory (never the repo root, never a shared `.spice/`). `seed` and `launch` refuse a directory that is not empty unless an earlier `seed` or `launch` made it (each marks the directory it takes with `.verify-spiced-file-connector`), `drive` runs only in a marked directory, and `cleanup` reads run files, signals, and deletes `.spice/` only there:

```bash
WORK_DIR="${WORK_DIR:-/tmp/spice-file-connector-verify}"
HTTP_ADDR="${HTTP_ADDR:-127.0.0.1:18090}"
FLIGHT_ADDR="${FLIGHT_ADDR:-127.0.0.1:15051}"
METRICS_ADDR="${METRICS_ADDR:-127.0.0.1:19090}"
EVIDENCE_DIR="${EVIDENCE_DIR:-/tmp/spice-file-connector-evidence}"
```

Seed `spicepod.yaml` plus `data/events.csv` and `data/events.jsonl` with the helper (it writes the baseline files and the pod):

```bash
.agents/skills/verify-spiced-file-connector/helpers/verify-file-connector.sh seed --work "$WORK_DIR"
```

Start only this instance, with logs and a pidfile under `$WORK_DIR`:

```bash
.agents/skills/verify-spiced-file-connector/helpers/verify-file-connector.sh launch \
  --spiced target/debug/spiced \
  --work "$WORK_DIR" \
  --http "$HTTP_ADDR" \
  --flight "$FLIGHT_ADDR" \
  --metrics "$METRICS_ADDR"
```

`--spiced` and `--work` may be relative to the caller's directory. The helper canonicalizes both to absolute paths before changing to `$WORK_DIR` (so `logfile` / `pidfile` do not become `$WORK_DIR/$WORK_DIR/...`), and writes the binary path to `$WORK_DIR/spiced.binary`.

A second `launch` on the same `--work` is refused when that directory still tracks a live process (`spiced.pid` plus `spiced.identity` still match pid, executable, and starttime), or when `spiced.pid` cannot be read or names no pid (a `spiced` from that launch holds `spiced.log` open, so `lsof` finds it), or names a running pid that cannot be told from the launched one: no identity names it (a launch stopped before writing one), or its start time or executable cannot be read. A launch that fails before it has written `spiced.pid` and `spiced.identity` stops the `spiced` it started. The start time decides: a pid with another start time is another process. One with the recorded start time but another executable cannot be told apart (a binary replaced on disk after launch, which Linux reports as `PATH (deleted)`, still matches). `launch` and `cleanup` take a lock on the work dir, and a second one on the same dir refuses instead of waiting; if a helper was killed while it held the lock, the refusal names `$WORK_DIR/.helper.lock`, to remove once no `launch` or `cleanup` runs there. Launch refuses before starting `spiced` when `--http` is not one IPv4 address and port other than `0.0.0.0`, or when process start times cannot be read (`/proc/PID/stat`, or `ps -o lstart`). The existing log, pidfile, and identity stay in place so `cleanup` can still stop the first instance. A dead or recycled PID may relaunch.

Exact process command the helper runs (cwd is `$WORK_DIR`, so `file:` paths resolve; `$SPICED` is already absolute):

```bash
cd "$WORK_DIR"
"$SPICED" --telemetry-enabled=false \
  --http "$HTTP_ADDR" --flight "$FLIGHT_ADDR" --metrics "$METRICS_ADDR" \
  .
```

The seeded spicepod uses absolute `file:` paths under `$WORK_DIR/data`.

**Ready is `/v1/ready`, not an open port.** Poll `GET http://$HTTP_ADDR/v1/ready` until the status is `200` and the body is `ready` (timeout 90s). A `503`/`not ready` means datasets have not finished loading. After a later refresh failure `/v1/ready` may return `503` again; that is expected and is not a launch failure.

Teardown is `cleanup` below. Do not `pkill -f spiced`.

## Doctor

Read-only check that this instance is the one the run started and is worth driving:

```bash
.agents/skills/verify-spiced-file-connector/helpers/verify-file-connector.sh doctor \
  --work "$WORK_DIR" \
  --http "$HTTP_ADDR" \
  --spiced target/debug/spiced
```

Doctor requires all of:

- `$WORK_DIR/spiced.identity` still names the pid in `$WORK_DIR/spiced.pid` (pid, executable, and start time: `/proc/<pid>` on Linux, `ps` and `lsof` without procfs). A missing identity, a reused PID, or a starttime/exe mismatch is refused even when `--spiced` is omitted
- when `--spiced` is supplied, that path must be the same executable the identity recorded
- that pid holds the listening socket on `--http` (`/proc/net/tcp` on Linux, `lsof` on macOS), which must be one IPv4 address and port. `launch` checks this once `/v1/ready` answers, and `drive` before it starts and after it ends, when the record must still name the process `drive` started with; a `drive` that fails the second check writes `rejected=` to `summary.txt` and exits 1
- `GET /v1/ready` is reachable (200 `ready` on a clean launch; after an expected Error the helper reports the 503 and still requires HTTP). A transport failure is refused.
- `GET /v1/datasets?status=true` lists `csv_fed`, `csv_acc`, `json_fed`, `json_acc`, `json_array_fed`, `json_array_acc`, `json_ptr_fed`, `json_ptr_acc`

Do not drive an instance that doctor did not start.

## Drive

HTTP SQL is the harness. `POST /v1/sql` with `Content-Type: text/plain` and `Accept: application/json`. Aliased sums are the observable:

```sql
SELECT sum(amount_cents) AS amount_cents, sum(user_id) AS user_id FROM <dataset>
```

On-demand refresh: after rewriting the source files, read a cutoff from the `spiced` clock (`SELECT CAST(now() AS BIGINT)`, nanoseconds) and capture a completion marker (status, `last_refresh`, `error_message`, and the count of `runtime.task_history` `acceleration_refresh` rows for the dataset whose `start_time` is at or after the cutoff) first, then `POST /v1/datasets/<name>/acceleration/refresh`. A transport error, a non-2xx, or an invalid `/v1/datasets` or task-history count fails before the POST — an incomplete marker is never compared, so leftover `Ready` cannot look newer than an empty baseline. A transport error or a non-2xx refresh POST is a failure: write the status/body artifacts, then stop. Do not wait for a leftover `Ready` or an older task-history row. After a 2xx POST, poll until a *new* completion: a terminal status plus a new task-history row that started at or after the cutoff (a row is written when a refresh ends, success or failure, so the seeded accelerated datasets set `refresh_retry_max_attempts: 1`: a failed refresh that kept retrying would write no row until its retries ran out). A refresh that started before the cutoff is not completion, even when its row, `last_refresh`, or `error_message` appears after the baseline, because it may have read the files from before the rewrite. A refresh that started at or after the cutoff counts whatever started it, because it read the rewritten files; the requested refresh may still run after it, against the same files. A leftover `Ready` or `Error` from before the POST is not completion. Keep the same marker checks on every poll.

The mapped journeys are in `features/`. Drive them with:

```bash
.agents/skills/verify-spiced-file-connector/helpers/verify-file-connector.sh drive \
  --work "$WORK_DIR" \
  --http "$HTTP_ADDR" \
  --evidence "$EVIDENCE_DIR" \
  --label "$LABEL"
```

`$LABEL` is one plain name (letters, digits, `.`, `_`, `-`) such as `baseline` or `candidate`; any other is refused. It names the binary. `drive` writes into `$EVIDENCE_DIR/$LABEL/` only when that directory is new, and claims it by creating it once it has checked the launched `spiced`, so it holds one run (of two drives given one label at once, one fails) and `drive` removes no file; to drive a label again, move its directory aside or pick another label. The helper writes, then queries, for baseline → reorder → rename → restore → empty-JSON on CSV, JSONL, `file_format: json` (array), and `json_pointer`, federated and accelerated. Federated reads see the file immediately. Accelerated reads see it only after refresh. Emptying the JSON sources (`[]` / `{"data":[]}` / blank JSONL) must clear the JSON accelerations; CSV stays populated. An unregistered JSON key that changes type after registration is not in this HTTP drive; prove it with `create_listing_table_allows_json_unregistered_field_type_change_on_refresh`. A flattened object that becomes null is not in this HTTP drive; prove it with `json_refresh_allows_a_flattened_object_that_becomes_null` and `create_listing_table_allows_json_flatten_null_parent_refresh`. A mid-scan CSV replacement is not in this HTTP drive; prove it with `replacing_the_object_between_header_and_data_reads_fails_the_scan`.

## Evidence

Proof lives under `$EVIDENCE_DIR`, which each command passes to the helper as `--evidence` (the helper has no default). Cleanup must not delete it.

Each label writes:

- `spicepod.yaml` and the source files at each step
- `sql-<step>-<dataset>.json` — the exact `POST /v1/sql` body and response
- `datasets-<step>.json` — `GET /v1/datasets?status=true`
- `refresh-<step>-<dataset>.{status,body}` — refresh HTTP status and body
- `ready-<step>.txt` — `/v1/ready` status and body
- `spiced.log` — stdout/stderr, including `WARN` / refresh-error lines that name `'amount_cents'`
- `summary.txt` — `binary_version` and `binary_allocator` from the running `spiced`'s own startup line, recorded at launch (the allocator is `default` when the line names none; a caller's `SPICED_LOG` cannot hide that line), then one line per step with sums and dataset status

Standards:

- Drive the shipped binary over HTTP. A unit test is not evidence.
- A SQL transport failure, a non-2xx `/v1/sql` response, a body that is not JSON, or a row missing `amount_cents` / `user_id` fails `drive` / `compare`. Valid SQL `NULL` sums (`null,null`) stay accepted. Response artifacts are still written.
- A failed baseline completion marker (transport, non-2xx, or invalid `/v1/datasets` / task-history count) fails `drive` / `compare` before the refresh POST. An incomplete marker is never compared.
- A refresh transport failure or a non-2xx `POST /v1/datasets/<name>/acceleration/refresh` fails `drive` / `compare` before polling. Status and body artifacts are still written.
- A doctor `/v1/ready` transport failure is refused. HTTP 503 after an expected refresh Error is still HTTP and is accepted.
- Capture the action (file rewrite, refresh POST) and the resulting sums/status/log, not only the last query.
- Re-run from a clean work dir. The helper is deterministic: same files, same SQL, same endpoints.
- Compare a baseline built without the fix with the candidate, using the same helper so the numbers are from the same recipe. Trunk has the fix (#15454), so a trunk build is a candidate, not a baseline.

Baseline vs candidate in one shot (builds are the caller's job; the baseline is built from a commit before #15454):

```bash
.agents/skills/verify-spiced-file-connector/helpers/verify-file-connector.sh compare \
  --baseline-spiced /path/to/spiced-baseline \
  --candidate-spiced /path/to/spiced-candidate \
  --evidence "$EVIDENCE_DIR"
```

`compare` writes into a new `$EVIDENCE_DIR/compare.XXXXXX/` (`baseline/`, `candidate/`, `COMPARE.md`) and prints its path. Each side runs in a background subshell, on its own free ports. An `EXIT` trap installed before launch always runs `cleanup` for that side, so a readiness, doctor, or refresh failure still stops the runtime. The original failure status is preserved. If verification succeeds and cleanup fails, the helper reports the cleanup failure and exits with that status. `drive` copies each side's log into the evidence. A `spiced` that cleanup could not stop from the run files (a pid file it could not use) is stopped from the side's own launch record, and the side fails. A `compare` that passes removes the work dirs it created (`/tmp/spice-file-connector-<label>.*`) as it exits; one that fails or is interrupted (a signal), or any run with `KEEP=1`, keeps them and prints their paths. A signal to `compare` is passed to the running side as `TERM`: the side stops what it launched, a further signal does not cut its cleanup short, and `compare` then exits with the signal's status. A side still running 120 s after the signal (stopped, or blocked) is left running: `compare` exits, keeps its work dir, and names it, the side's pid and its output files, for `cleanup` once the side has exited. Each side writes its output to two files beside its work dir (`<work>-output.*/stdout` and `stderr`), which `compare` copies to its own output as the side runs, so a process the side leaves behind never holds `compare`'s output open. `compare` writes its own lines the same way, from a child, so a caller that stops reading delays them but a signal still ends `compare`, and a closed or abandoned output changes neither its status nor its evidence. Its errors are written the same way, each waiting at most 2 s. What it says about work, processes, or output it leaves behind also goes to `notes.txt` in its evidence directory, so it is not lost with its stderr; output it could not copy, or whose copy failed (as when the reader has gone), stays in the side's output files, which it keeps and names. Its own shell's stderr, where bash writes notices of its own (such as for a child a signal killed), goes to a file it names at exit when the file holds anything: `shell-stderr.txt` in the evidence directory. A signal that arrives while a child is being started waits until its pid is recorded, so the stop finds it.

## Cleanup

```bash
.agents/skills/verify-spiced-file-connector/helpers/verify-file-connector.sh cleanup --work "$WORK_DIR"
```

Reads run files and signals only in a directory with this helper's mark: the other helpers write files with the same names, so a `spiced.pid` in an unmarked directory makes cleanup fail and leave it (for a directory an older version of this helper launched, add the mark with `touch $WORK_DIR/.verify-spiced-file-connector`, then run cleanup again). Sends `TERM` (then `KILL` if needed) only to the pid in `$WORK_DIR/spiced.pid` when `$WORK_DIR/spiced.identity` still names that same process (pid, executable, and start time, as above). An unreaped zombie (state `Z`) is stopped: `kill -0` still succeeds, but its executable is gone, so cleanup treats `Z` as gone instead of an ownership change. An unreadable process state is not treated as terminated. A pid counts as exited only when no process has it (or it is a zombie): `kill -0` also fails for a process this user may not signal. A `spiced.pid` that names no pid makes cleanup fail and keep the run files: a `spiced` from that launch holds `spiced.log` open, so find it with `lsof`, stop it, and remove the file. Refuses to signal, and keeps the run files, when ownership cannot be established. Removes the work dir's runtime scratch (pidfile, identity, `.spice/`). Leaves `$EVIDENCE_DIR` untouched. A run file cleanup reads (`spiced.pid`, `spiced.identity`, `spiced.binary`) that is not a regular file (a FIFO, a device, a symlink) is refused unread, because reading a FIFO would block cleanup: a `spiced` from that launch holds `spiced.log` open, so find it with `lsof`, stop it, then remove the file. With `spiced.pid` gone, cleanup stops the `spiced` that `spiced.identity` names. If the pid still runs after `KILL`, cleanup fails and keeps its run files, so it can be run again.

## Helpers

`helpers/verify-file-connector.sh` is executable. Subcommands: `seed`, `launch`, `doctor`, `drive`, `cleanup`, `compare`. Pass `--help` for flags.

## Feature map

See `features/README.md`. Seeded journeys: CSV, JSONL, `file_format: json`, and `json_pointer` reorder / rename / restore. Both federated and accelerated. An unregistered JSON key that changes type after registration is proven by `create_listing_table_allows_json_unregistered_field_type_change_on_refresh`. A flattened object that becomes null (`user` → `null` with registered `user.name`) is proven by `json_refresh_allows_a_flattened_object_that_becomes_null` and `create_listing_table_allows_json_flatten_null_parent_refresh`. A mid-scan CSV object replacement is proven by `replacing_the_object_between_header_and_data_reads_fails_the_scan`. An ETag pins with If-Match only (`pin_with_etag_does_not_send_version`); the cluster codec restores that ETag via `FileGeneration`.
