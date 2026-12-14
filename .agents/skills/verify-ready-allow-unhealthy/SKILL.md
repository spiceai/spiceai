---
name: verify-ready-allow-unhealthy
description: Drive a real `spiced` over HTTP to prove `/v1/ready?allow_unhealthy=true` stays ready while a never-loaded dataset retries after its first failure, while plain `/v1/ready` stays 503 and a first-attempt Refreshing dataset still blocks. Use when changing `RuntimeStatus::is_ready_allowing_unhealthy` or the `/v1/ready` handler.
---

# Verify `/v1/ready?allow_unhealthy=true` retry stickiness

Unit tests in `crates/runtime-status` and `crates/runtime-http/src/v1/ready.rs` cover the status tracker. This skill proves the probe a Kubernetes readiness check calls, on a built `spiced`, with a healthy local dataset plus a dataset whose first load fails and retries.

Do not treat unit tests or a compile as proof. A claim of before/after needs the same helper on a baseline built without the fix and on the candidate, with each build's commit SHA recorded next to its output. Trunk has the fix (#16885), so a trunk build is a candidate, not a baseline.

## Build

```bash
CC=cc CXX=g++ cargo build -p spiced --no-default-features
```

The file and HTTP connectors and the Cayenne accelerator are always linked. Extra connectors are not needed.

## Loop

### 1. Launch

```bash
WORK_DIR="${WORK_DIR:-/tmp/spice-ready-allow-unhealthy}"
HTTP_ADDR="${HTTP_ADDR:-127.0.0.1:18490}"
FLIGHT_ADDR="${FLIGHT_ADDR:-127.0.0.1:15451}"
METRICS_ADDR="${METRICS_ADDR:-127.0.0.1:19490}"
EVIDENCE_DIR="${EVIDENCE_DIR:-/tmp/spice-ready-allow-unhealthy-evidence}"

.agents/skills/verify-ready-allow-unhealthy/helpers/verify-ready-allow-unhealthy.sh seed --work "$WORK_DIR"

.agents/skills/verify-ready-allow-unhealthy/helpers/verify-ready-allow-unhealthy.sh launch \
  --spiced target/debug/spiced \
  --work "$WORK_DIR" \
  --http "$HTTP_ADDR" \
  --flight "$FLIGHT_ADDR" \
  --metrics "$METRICS_ADDR"
```

The seeded spicepod has:

- `nation` — local CSV, should reach `Ready`
- `missing` — HTTP CSV whose first GET succeeds (schema) and later GETs hang then return 500, Cayenne-accelerated, so the first refresh fails and retries (`Error` ↔ `Refreshing`) without a remote bucket

Bind HTTP/Flight/metrics to ephemeral localhost ports when running two binaries at once. Capture stdout/stderr to `$WORK_DIR/spiced.log`. Record the pid.

Never `pkill -f`. Ready is not an open port: launch succeeds when `spiced` has logged binding `--http`, `GET /health` answers, the launched pid runs the binary given as `--spiced`, and that pid holds the listening socket (`/proc/net/tcp` on Linux, `lsof` on macOS). `--http` is one IPv4 address and port (`127.0.0.1:18490`), the form `spiced` logs; `0.0.0.0` is refused, because another process could answer on a more specific address of the same port. Requests skip proxies and `~/.curlrc` (`curl -q --noproxy '*'`). Pass the `spiced` binary itself (a symlink or hard link to it works), not a wrapper script: launch stops a process running anything else and fails. A launch that fails stops the source and `spiced` it started, so nothing is left to clean up. Launch refuses before starting anything when process start times cannot be read (`/proc/PID/stat`, or `ps -o lstart`): every later check tells the launched processes from a reused pid by them. It records each pid before that process's identity, so a launch stopped between the two leaves a pid that `cleanup` finds and refuses to signal. A pid file from an earlier launch that cannot be read, or names no pid, makes `launch` refuse and `cleanup` fail, keeping the run files: a process from that launch holds its log open (`spiced.log`, `source.log`), so find it with `lsof`, stop it, and remove the pid file. A launch that fails stops what it started, including a child whose start time it could not read while that child is still its own. `seed` refuses a directory that is not empty unless an earlier `seed` made it (it marks one with `.verify-ready-allow-unhealthy`), `launch` runs only in a directory `seed` made, and `cleanup` deletes `.spice/` only there. The source's request log goes to `$WORK_DIR/source.log`, so `launch` can be piped. Plain `/v1/ready` is expected to stay `503` for this spicepod.

### 2. Doctor

```bash
.agents/skills/verify-ready-allow-unhealthy/helpers/verify-ready-allow-unhealthy.sh doctor \
  --work "$WORK_DIR" \
  --http "$HTTP_ADDR" \
  --spiced target/debug/spiced
```

Doctor requires `--http` to be the address a completed `launch` recorded, and the pid/identity to match and that pid to hold the listening socket before and after its requests (then every answer in between came from it), `/health` answering 200, `/v1/ready` answering 200 or 503, and `GET /v1/datasets?status=true` listing `nation` and `missing`. Every answer must arrive whole within 2 s: a status whose body did not is not an answer.

### 3. Drive

Poll once a second:

- `GET /v1/ready`
- `GET /v1/ready?allow_unhealthy=true`
- `GET /v1/datasets?status=true` (dataset `status` values)

```bash
.agents/skills/verify-ready-allow-unhealthy/helpers/verify-ready-allow-unhealthy.sh poll \
  --work "$WORK_DIR" \
  --http "$HTTP_ADDR" \
  --evidence "$EVIDENCE_DIR" \
  --label "$LABEL" \
  --seconds 330
```

`$LABEL` is one plain name (letters, digits, `.`, `_`, `-`) such as `baseline` or `candidate`; any other is refused. It names the binary. `--seconds` is a whole number from 1 to 999999, and the poll takes at least one sample. `--http` must be the address a completed `launch` recorded. The poll fails unless the launched `spiced` is the same process, holding the listening socket, when it starts and ends; its samples are then kept as `poll.rejected.csv`, not `poll.csv`, and its `summary.txt` stays empty. Default `--seconds` is 60; a flip-count claim needs 5+ minutes (330s) on the same spicepod before and after the change.

### 4. Evidence

Proof lives under `$EVIDENCE_DIR`, which each command passes to the helper as `--evidence` (the helper has no default). Cleanup must not delete it.

Each label writes:

- `spicepod.yaml` and `data/nation.csv`
- `poll.csv` — one row per second: unix time, plain code, allow_unhealthy code, nation status, missing status. A `/v1/ready` probe whose answer did not arrive whole within 2 s is recorded as `curl_exit_N`, counted in `plain_failed` or `allow_unhealthy_failed`, and skipped when counting flips. The dataset statuses come from a separate `GET /v1/datasets?status=true` in the same sample, and are `unreadable` when that request does not answer a whole 200 within 2 s.
- `summary.txt` — `helper_git_head` (the helper checkout, not the binary), `binary_version` and `binary_allocator` (from the running `spiced`'s own startup line, recorded at launch; the allocator is `default` when the line names none), duration, flip counts, status timeline. `poll` writes only into a new `$EVIDENCE_DIR/$LABEL/`, and claims it by creating it once it has checked the launched `spiced`, so it holds one poll (of two polls given one label at once, one fails) and `poll` removes no file; to poll a label again, move its directory aside or pick another label.
- `spiced.log` and `source.log` — for a `compare` side that passed, copied once their processes have exited (a failed side keeps them in its work dir)

Expected after the sticky-failure fix:

| probe | expected |
|---|---|
| `GET /v1/ready` | 503 every sample |
| `GET /v1/ready?allow_unhealthy=true` | 503 while `missing` is still on its first attempt (`Refreshing` before any `Error`); 200 from the first `Error` onward, including later `Refreshing` retries (0 flips after that) |
| `missing` dataset status | still `Error` / `Refreshing` as today |

Before the fix, `allow_unhealthy` is 503 on first-attempt `Refreshing`, 200 on `Error`, then 503 again on each retry `Refreshing`. A first-attempt `Refreshing` dataset (no failure yet) must still keep `allow_unhealthy` at 503.

Baseline vs candidate in one shot (builds are the caller's job; the baseline is built from a commit before #16885):

```bash
.agents/skills/verify-ready-allow-unhealthy/helpers/verify-ready-allow-unhealthy.sh compare \
  --baseline-spiced /path/to/spiced-baseline \
  --candidate-spiced /path/to/spiced-candidate \
  --evidence "$EVIDENCE_DIR" \
  --seconds 330
```

`compare` writes into a new `$EVIDENCE_DIR/compare.XXXXXX/` (`baseline/`, `candidate/`) and prints its path. Each side runs in a background subshell with its own work dir and free ports. An `EXIT` trap installed before launch always runs `cleanup` for that side. `poll` copies the side's spicepod and data into the evidence, and a side that passed has its `EXIT` trap copy `spiced.log` and `source.log` once cleanup has stopped their processes, so when both sides pass with nothing left running, `compare` removes their work dirs (`/tmp/spice-ready-allow-unhealthy-<label>-*`) at exit; after any failure, an interruption (a signal), or with `KEEP=1`, it keeps both and prints their paths. A signal to `compare` is passed to the running side as `TERM`: the side stops what it launched, a further signal does not cut its cleanup short, and `compare` then exits with the signal's status. A side still running 120 s after the signal (stopped, or blocked) is left running: `compare` exits, keeps its work dir, and names it, the side's pid and its output files, for `cleanup` once the side has exited. Each side writes its output to two files beside its work dir (`<work>-output.*/stdout` and `stderr`), which `compare` copies to its own output as the side runs, so a process the side leaves behind never holds `compare`'s output open. `compare` writes its own lines the same way, from a child, so a caller that stops reading delays them but a signal still ends `compare`, and a closed or abandoned output changes neither its status nor its evidence. Its errors are written the same way, each waiting at most 2 s. What it says about work, processes, or output it leaves behind also goes to `notes.txt` in its evidence directory, so it is not lost with its stderr; output it could not copy, or whose copy failed (as when the reader has gone), stays in the side's output files, which it keeps and names. Its own shell's stderr, where bash writes notices of its own (such as for a child a signal killed), goes to a file it names at exit when the file holds anything: `shell-stderr.txt` in the evidence directory. A signal that arrives while a child is being started waits until its pid is recorded, so the stop finds it. A process a side launched that cleanup could not stop from the run files (a pid file it could not use) is stopped from the side's own launch record, and the side fails.

### 5. Cleanup

```bash
.agents/skills/verify-ready-allow-unhealthy/helpers/verify-ready-allow-unhealthy.sh cleanup --work "$WORK_DIR"
```

Stops the two processes `launch` started, `spiced` and the failing source server. It reads run files and signals only in a directory with this helper's mark: the other helpers write files with the same names, so a `spiced.pid` or `source.pid` in an unmarked directory makes cleanup fail and leave it (for a directory an older version of this helper launched, add the mark with `touch $WORK_DIR/.verify-ready-allow-unhealthy`, then run cleanup again). Each gets `TERM`, then `KILL` if it is still running, and only while its pid, executable and start time match what `launch` recorded; the match is checked again before `KILL`. A process that already exited is reported as such and not signalled. A pid counts as exited only when no process has it (or it is a zombie): `kill -0` also fails for a process this user may not signal. The start time decides: a pid with another start time is another process, and is not signalled. One with the recorded start time but another executable cannot be told apart, so it counts as unreadable (a binary replaced on disk after launch, which Linux reports as `PATH (deleted)`, still matches). If one is still running 5 s after `KILL`, or its identity cannot be read, cleanup fails and keeps its run files, so it can be run again; `compare` then fails too. A `launch` that fails stops what it started the same way, and keeps the run files of a process it cannot account for. Leaves `$EVIDENCE_DIR` untouched. A pid or identity file that is not a regular file (a FIFO, a device, a symlink) is refused unread, because reading a FIFO would block cleanup: cleanup still stops the other process, then fails and keeps the run files of the one it could not read. That process holds its log open (`spiced.log`, `source.log`), so find it with `lsof`, stop it, then remove the file. With a pid file gone, cleanup stops the process its identity file names.

`launch` and `cleanup` take a lock on the work dir, and a second one on the same dir refuses instead of waiting. If a helper was killed while it held the lock, the refusal names `$WORK_DIR/.helper.lock`; remove it once no `launch` or `cleanup` is running there.

## Helpers

`helpers/verify-ready-allow-unhealthy.sh` is executable. Subcommands: `seed`, `launch`, `doctor`, `poll`, `cleanup`, `compare`. Pass `--help` for flags.
