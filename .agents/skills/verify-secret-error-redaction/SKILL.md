---
name: verify-secret-error-redaction
description: Drive a real `spiced` S3 dataset with a fake access key so `/v1/datasets?status=true` and runtime logs can be grepped for the key. Use when changing secret redaction in dataset/catalog errors, S3 error-body stripping, or `/v1/datasets` error_message.
---

# Verify secret values stay out of dataset errors

This skill drives a built `spiced` the way a user does: an S3 dataset whose `s3_key` comes from the env secret store, `GET /v1/datasets?status=true`, and a grep of `spiced` logs for the fake access key. It does not treat unit tests or a compile as proof.

The canary is the fake access key `AKIAMINREPRO0000TEST`. Print it in evidence. Never print a real secret.

## Build

S3 is always linked. A slim runtime is enough:

```bash
CC=cc CXX=g++ cargo build -p spiced --no-default-features
```

The binary is `target/debug/spiced`.

## Loop

### 1. Seed and launch

```bash
WORK_DIR="${WORK_DIR:-/tmp/spice-secret-error-redaction}"
HTTP_ADDR="${HTTP_ADDR:-127.0.0.1:18190}"
FLIGHT_ADDR="${FLIGHT_ADDR:-127.0.0.1:15151}"
METRICS_ADDR="${METRICS_ADDR:-127.0.0.1:19190}"
EVIDENCE_DIR="${EVIDENCE_DIR:-/tmp/spice-secret-error-redaction-evidence}"

.agents/skills/verify-secret-error-redaction/helpers/verify-secret-error-redaction.sh seed --work "$WORK_DIR"

.agents/skills/verify-secret-error-redaction/helpers/verify-secret-error-redaction.sh launch \
  --spiced target/debug/spiced \
  --work "$WORK_DIR" \
  --http "$HTTP_ADDR" \
  --flight "$FLIGHT_ADDR" \
  --metrics "$METRICS_ADDR"
```

The seeded spicepod has one dataset:

- `from: s3://spice-datasets-gjezag77s0hu/tpch/nation/`
- `params.file_format: parquet`
- `params.s3_auth: key`
- `params.s3_key: ${secrets:MIN_S3_KEY}`
- `params.s3_secret: ${secrets:MIN_S3_SECRET}`
- `params.s3_region: us-east-1`

Launch exports `MIN_S3_KEY=AKIAMINREPRO0000TEST` and a fake `MIN_S3_SECRET` into the process environment. S3 returns 403 `InvalidAccessKeyId`; the object-store error wraps the XML body.

Ready is not an open port. Launch succeeds when `GET /health` is `200`. `/v1/ready` stays `503` because the dataset never becomes Ready. Launch then polls `GET /v1/datasets?status=true` until `nation` has an `error_message` (timeout 90s).

Launch refuses before starting `spiced` when `--http` is not one IPv4 address and port other than `0.0.0.0`, when process start times cannot be read (`/proc/PID/stat`, or `ps -o lstart`), or when the work dir is not empty and an earlier `seed` did not make it (`seed` marks one with `.verify-secret-error-redaction`), or when the work dir's `spiced.pid` cannot be read or names no pid (a `spiced` from that launch holds `spiced.log` open, so `lsof` finds it), or names a running pid it cannot tell from the launched one (no identity names it, or its start time or executable cannot be read). A launch that fails before it has written `spiced.pid` and `spiced.identity` stops the `spiced` it started. `launch` and `cleanup` take a lock on the work dir, and a second one on the same dir refuses instead of waiting; if a helper was killed while it held the lock, the refusal names `$WORK_DIR/.helper.lock`, to remove once no `launch` or `cleanup` runs there.

Never `pkill -f`. Teardown is `cleanup`.

### 2. Doctor

```bash
.agents/skills/verify-secret-error-redaction/helpers/verify-secret-error-redaction.sh doctor \
  --work "$WORK_DIR" \
  --http "$HTTP_ADDR" \
  --spiced target/debug/spiced
```

Doctor requires the pid/identity still match, that pid to hold the listening socket on `--http` (`/proc/net/tcp` on Linux, `lsof` on macOS), `/health` reachable, and `GET /v1/datasets?status=true` listing `nation` with a non-empty `error_message`. `launch` checks the socket once `/health` answers and after the error appears, and `drive` before and after it reads the status and after it scans the log, each time requiring the process `drive` started with; a `drive` that fails the last check writes `rejected=` to `$EVIDENCE_DIR/$LABEL/summary.txt` and exits 1. `--http` must be one IPv4 address and port.

### 3. Drive

```bash
.agents/skills/verify-secret-error-redaction/helpers/verify-secret-error-redaction.sh drive \
  --work "$WORK_DIR" \
  --http "$HTTP_ADDR" \
  --evidence "$EVIDENCE_DIR" \
  --label "$LABEL"
```

`$LABEL` is one plain name (letters, digits, `.`, `_`, `-`) such as `baseline` or `candidate`; any other is refused. It names the binary. `drive` writes into `$EVIDENCE_DIR/$LABEL/` only when that directory is new, and claims it by creating it once it has checked the launched `spiced`, so it holds one run (of two drives given one label at once, one fails) and `drive` removes no file; to drive a label again, move its directory aside or pick another label. It writes:

- `$EVIDENCE_DIR/$LABEL/datasets.json` — `GET /v1/datasets?status=true`
- `$EVIDENCE_DIR/$LABEL/spiced.log` — the copy of `spiced.log` that was scanned
- `$EVIDENCE_DIR/$LABEL/log-grep.txt` — grep of that copy: `log_matches` (lines with `AKIAMINREPRO0000TEST`, then those lines) and `log_error_lines` (lines naming `InvalidAccessKeyId`). A missing, empty, or unreadable log stops `drive`. `drive` reads the log as it stands while `spiced` runs, so a line written later is not covered; `check` and `compare` stop `spiced` first and read its final log.
- `$EVIDENCE_DIR/$LABEL/summary.txt` — whether the canary appears in the status body and in the log

A build with the redaction keeps the canary out of both while `error_message` still names `InvalidAccessKeyId`. A build without it (from before #16961) shows the canary in `error_message` and in log lines.

### 4. Cleanup

```bash
.agents/skills/verify-secret-error-redaction/helpers/verify-secret-error-redaction.sh cleanup --work "$WORK_DIR"
```

Reads run files and signals only in a directory with this helper's mark: the other helpers write files with the same names, so a `spiced.pid` in an unmarked directory makes cleanup fail and leave it (for a directory an older version of this helper launched, add the mark with `touch $WORK_DIR/.verify-secret-error-redaction`, then run cleanup again). Sends `TERM` to the recorded pid, waits, then `KILL` if needed, each only while the pid's executable and start time match the launch record. A pid counts as exited only when no process has it (or it is a zombie): `kill -0` also fails for a process this user may not signal. The start time decides: a pid with another start time is another process. One with the recorded start time but another executable cannot be told apart (a binary replaced on disk after launch, which Linux reports as `PATH (deleted)`, still matches). A pid whose identity cannot be read is not signalled, and its run files stay. A `spiced.pid` that names no pid makes cleanup fail and keep the run files: a `spiced` from that launch holds `spiced.log` open, so find it with `lsof`, stop it, and remove the file. A run file cleanup reads (`spiced.pid`, `spiced.identity`, `spiced.binary`) that is not a regular file (a FIFO, a device, a symlink) is refused unread, because reading a FIFO would block cleanup: a `spiced` from that launch holds `spiced.log` open, so find it with `lsof`, stop it, then remove the file. With `spiced.pid` gone, cleanup stops the `spiced` that `spiced.identity` names. Does not `pkill -f`.

## Check one binary

```bash
.agents/skills/verify-secret-error-redaction/helpers/verify-secret-error-redaction.sh check \
  --spiced target/debug/spiced \
  --evidence "$EVIDENCE_DIR"
```

`check` launches the binary in its own work directory on free ports, captures the status, stops `spiced` and waits up to 30 s for it to exit, then reads its final log. A `spiced` that had to be killed, or that exited with a status other than 0 (a clean shutdown exits 0), fails the check, because its log may end before what it was writing. So does a run whose `spiced.pid` no longer names the launched `spiced`, or cannot be used, when cleanup runs; that `spiced` is then stopped from the launch's own record. It requires that `error_message` and the log both name `InvalidAccessKeyId` (so the S3 error that carries the key was reached and logged) and that neither the status JSON nor the log contains `AKIAMINREPRO0000TEST`. It exits non-zero with the reason otherwise. Each run writes its files to a new `$EVIDENCE_DIR/check.XXXXXX/` directory, named on the last line, so runs that share `$EVIDENCE_DIR` cannot overwrite each other. Record the binary's commit SHA next to the output.

## Before / after

The redaction is on trunk, so a before/after needs a baseline built without it, such as one from the commit before #16961:

```bash
.agents/skills/verify-secret-error-redaction/helpers/verify-secret-error-redaction.sh compare \
  --baseline-spiced /path/to/spiced-without-redaction \
  --candidate-spiced target/debug/spiced \
  --evidence "$EVIDENCE_DIR"
```

`compare` runs both binaries the way `check` does, into a new `$EVIDENCE_DIR/compare.XXXXXX/`, and applies the same checks to the candidate. The evidence keeps each side's scanned log. A `check` or `compare` that passes, verdict included, removes the work dirs it created (`/tmp/spice-secret-error-redaction-<label>.*`) as it exits; one that fails or is interrupted (a signal), or any run with `KEEP=1`, keeps them and prints their paths. A signal to `compare` (or `check`) is passed to the running side as `TERM`: the side stops what it launched, a further signal does not cut its cleanup short, and `compare` then exits with the signal's status. A side still running 120 s after the signal (stopped, or blocked) is left running: `compare` exits, keeps its work dir, and names it, the side's pid and its output files, for `cleanup` once the side has exited. Each side writes its output to two files beside its work dir (`<work>-output.*/stdout` and `stderr`), which `compare` copies to its own output as the side runs, so a process the side leaves behind never holds `compare`'s output open. `compare` writes its own lines the same way, from a child, so a caller that stops reading delays them but a signal still ends `compare`, and a closed or abandoned output changes neither its status nor its evidence. Its errors are written the same way, each waiting at most 2 s. What it says about work, processes, or output it leaves behind also goes to `notes.txt` in its evidence directory, so it is not lost with its stderr; output it could not copy, or whose copy failed (as when the reader has gone), stays in the side's output files, which it keeps and names. Its own shell's stderr, where bash writes notices of its own (such as for a child a signal killed), goes to a file it names at exit when the file holds anything: `shell-stderr.txt` in the evidence directory. `check` and `compare` also keep their verdict in `verdict.txt` there. A signal that arrives while `spiced` is being started waits until its pid is recorded, so the stop finds it. The baseline must reach `InvalidAccessKeyId` and leak the canary in both the status JSON and the log (`log_matches` above 0), or it is not a build without the redaction.

The live harness is `InvalidAccessKeyId`. `SignatureDoesNotMatch` (including `<SignatureProvided>`), a GCS 401 that echoes `service_account_key`, HTTP 401, and a connection-string parse error are covered by unit tests in `redact`, `runtime-object-store` (`RedactedErrors` / `redact_error`), `runtime-parameters`, `data-connector-types`, and `connector-gcs`. The object-store wrap is `build_s3_object_store` and `build_gcs_object_store`.
