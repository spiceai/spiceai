---
name: verify-cayenne-writer-identity
description: Drive two real `spiced` processes against one Cayenne file-mode dataset on a shared `runtime.state.location` to prove only one writer is elected when `SPICE_INSTANCE_ID` is unset (both fall back to `HOSTNAME`), that the replica logs the duplicate-identity error, and that distinct ids keep a stable writer with zero replica source loads. Use when changing `object_store_occ::lease::plan`, Cayenne writer leases, or instance identity.
---

# Verify Cayenne writer identity (duplicate `SPICE_INSTANCE_ID`)

Unit tests in `crates/object_store_occ/src/lease.rs`, `crates/cayenne`, and `crates/runtime-acceleration` cover `plan()` and the catalog. This skill proves the shipped `spiced` path: two processes, one Spicepod, one `file://` (or S3-compatible) state location, HTTP SQL, logs, and the lease object.

Do not treat unit tests or a compile as proof. A claim of before/after needs the same helper on trunk and on the branch, with the commit SHA recorded next to the output.

## Build

```bash
CC=cc CXX=g++ cargo build -p spiced --no-default-features
```

The file connector and the Cayenne accelerator are always linked. Extra connectors are not needed for `file://`. `s3://` state uses the always-linked object-store client.

The binary is `target/debug/spiced`.

## Loop

### 1. Seed

```bash
WORK_DIR="${WORK_DIR:-/tmp/spice-cayenne-writer-identity}"
.agents/skills/verify-cayenne-writer-identity/helpers/verify-cayenne-writer-identity.sh seed \
  --work "$WORK_DIR" \
  --backend file
```

The seeded spicepod has:

- `runtime.params.cayenne_vnext: enabled`
- `runtime.state.location: file://$WORK_DIR/state/`
- dataset `t` — local CSV, Cayenne `mode: file`, `refresh_mode: append`, `primary_key: id`, `refresh_check_interval: 5s`

`--backend s3` writes an `s3://` location against a local S3-compatible endpoint (MinIO). The helper starts MinIO only when `docker` can pull `minio/minio`; otherwise it refuses that backend.

### 2. Launch a pair

```bash
.agents/skills/verify-cayenne-writer-identity/helpers/verify-cayenne-writer-identity.sh launch-pair \
  --spiced target/debug/spiced \
  --work "$WORK_DIR" \
  --ids unset \
  --stagger 8
```

`--ids unset` runs `env -u SPICE_INSTANCE_ID` and sets `HOSTNAME=verify-cayenne-writer-identity` so both processes share one identity. `--ids distinct` sets `SPICE_INSTANCE_ID=writer-a` and `writer-b`.

Instance A binds HTTP/Flight/metrics first; instance B uses the next free localhost ports. `--stagger` is seconds after A is ready before B starts (the newcomer must not take a live lease immediately). Capture stdout/stderr to `$WORK_DIR/{a,b}/spiced.log`. Record each pid and `/proc/<pid>/exe`+starttime identity.

Never `pkill -f`. Ready is `GET /v1/ready` returning 200 `ready`.

### 3. Doctor

```bash
.agents/skills/verify-cayenne-writer-identity/helpers/verify-cayenne-writer-identity.sh doctor \
  --work "$WORK_DIR" \
  --spiced target/debug/spiced
```

Doctor requires both pid/identity records still match, `/health` reachable, `/v1/ready` 200, and `GET /v1/datasets?status=true` listing `t` on both.

### 4. Drive

```bash
.agents/skills/verify-cayenne-writer-identity/helpers/verify-cayenne-writer-identity.sh poll \
  --work "$WORK_DIR" \
  --evidence "$EVIDENCE_DIR" \
  --label "$LABEL" \
  --seconds 75
```

`$LABEL` is `trunk-unset-1`, `branch-unset-1`, `branch-distinct`, and so on. Default `--seconds` is 75.

Every two seconds during the polling window the helper copies every dataset `writer.json` lease record into `leases.csv`: from the local state directory, or, with `--backend s3`, fetched from the MinIO bucket. A run that collects no lease sample fails.

Once the window ends, it takes these aggregate observations once:

- counts `Dataset 't' (cayenne) is now written by this instance` in each log
- counts `Another running instance uses SPICE_INSTANCE_ID` in each log
- queries `runtime.task_history` `acceleration_refresh` rows for `t` on each HTTP port; a failed or non-numeric answer fails the run rather than counting as zero

`poll` judges the pair with the `--ids`, `--stagger`, and `--backend` that `seed` and `launch-pair` saved under `$WORK_DIR`, unless you pass them.

### 5. Evidence

Proof lives under `$EVIDENCE_DIR` (default `/opt/cursor/artifacts/verify-cayenne-writer-identity/`). Cleanup must not delete it.

Each label writes:

- `spicepod.yaml`
- `a.spiced.log` / `b.spiced.log`
- `leases.csv` — unix time, path, generation, holder_identity, holder_process
- `summary.txt` — SHA, binary version, ids mode, writer counts, duplicate-identity counts, generation uniqueness, holder_process uniqueness, refresh counts, `result=pass|fail`
- `judge.txt` — the expected vs observed checks

Expected after the same-identity-other-process fix, `--ids unset`:

| check | expected |
|---|---|
| `Dataset 't' (cayenne) is now written by this instance` | not both instances (the first holder of an empty location does not log a takeover) |
| `acceleration_refresh` for `t` | exactly one instance, at least once; the other 0 |
| lease `generation` after B is up | a single value (does not increment as they trade) |
| `holder_process` after B is up | a single value |
| duplicate-identity error | the replica logs it; it names `SPICE_INSTANCE_ID` |
| newcomer (`--stagger` 8 or 40) | stands by; does not take the lease while A renews |

Give each process its own `SPICE_CONFIG_DIR` (the helper uses `$WORK/{a,b}`) so the per-directory runtime lock does not refuse the second start. The Spicepod and `runtime.state.location` stay shared.

Expected `--ids distinct`:

| check | expected |
|---|---|
| writer of `t` | exactly one instance refreshes |
| `acceleration_refresh` for `t` | the replica has 0; the writer has at least 1 |
| duplicate-identity error | absent |

Before the fix (`--ids unset` on trunk): both logs repeat the writer line, both refresh, `holder_process` flips, `generation` stays 1, and nothing logs a duplicate identity.

A trial is `result=error` (exit 2), not a pass, when `--ids` is neither `unset` nor `distinct`, when no polling iteration may lack a valid dataset lease observation (one early row with empty later polls is an error), and when no valid dataset lease sample was collected at all, for either `--ids`. Both modes also require one stable generation and one stable holder process. `--expect fail` (the trunk negative control) holds only when `summary.txt` records `dual_writer_signature=yes`: both processes refreshing, or more than one writer generation or holder process. A failed check that is not that regression, for example a single writer that lacks the duplicate-identity error, exits 1.

`self-test.sh` runs the judge and `compare` against stubbed instances, with no `spiced`.

Trunk vs branch:

```bash
.agents/skills/verify-cayenne-writer-identity/helpers/verify-cayenne-writer-identity.sh compare \
  --trunk-spiced /path/to/spiced-trunk \
  --branch-spiced /path/to/spiced-branch \
  --evidence /opt/cursor/artifacts/verify-cayenne-writer-identity \
  --seconds 75
```

`compare` runs two `--ids unset` file:// trials on each binary, one `--ids distinct` file:// trial on each, and one `--ids unset --stagger 40` trial on the branch. An `EXIT` trap installed before launch always runs `cleanup` for that work directory.

`--backend s3` is optional on `run`; `compare` tries one branch S3 trial and records `not run` when Docker or MinIO cannot start (it does not abort the file:// trials).

### 6. Cleanup

```bash
.agents/skills/verify-cayenne-writer-identity/helpers/verify-cayenne-writer-identity.sh cleanup --work "$WORK_DIR"
```

Sends `TERM` (then `KILL` if needed) only to the pids in `$WORK_DIR/{a,b}/spiced.pid` whose identity still matches. Leaves `$EVIDENCE_DIR` untouched.

## Helpers

`helpers/verify-cayenne-writer-identity.sh` is executable. Subcommands: `seed`, `launch-pair`, `doctor`, `poll`, `run`, `cleanup`, `compare`. Pass `--help` for flags.

Keep one-off harnesses out of the repo; this skill is the durable loop.
