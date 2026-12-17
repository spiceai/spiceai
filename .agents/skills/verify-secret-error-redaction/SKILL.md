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

Never `pkill -f`. Teardown is `cleanup`.

### 2. Doctor

```bash
.agents/skills/verify-secret-error-redaction/helpers/verify-secret-error-redaction.sh doctor \
  --work "$WORK_DIR" \
  --http "$HTTP_ADDR" \
  --spiced target/debug/spiced
```

Doctor requires the pid/identity still match, `/health` reachable, and `GET /v1/datasets?status=true` listing `nation` with a non-empty `error_message`.

### 3. Drive

```bash
.agents/skills/verify-secret-error-redaction/helpers/verify-secret-error-redaction.sh drive \
  --work "$WORK_DIR" \
  --http "$HTTP_ADDR" \
  --evidence "$EVIDENCE_DIR" \
  --label "$LABEL"
```

`$LABEL` is `trunk` or `branch`. Drive writes:

- `$EVIDENCE_DIR/$LABEL-datasets.json` — `GET /v1/datasets?status=true`
- `$EVIDENCE_DIR/$LABEL-log-grep.txt` — grep of `spiced.log` for `AKIAMINREPRO0000TEST` (count and matching lines)
- `$EVIDENCE_DIR/$LABEL-summary.txt` — whether the canary appears in the status body and in the log

On trunk the canary appears in `error_message` and in log lines. On the branch it must appear in neither.

### 4. Cleanup

```bash
.agents/skills/verify-secret-error-redaction/helpers/verify-secret-error-redaction.sh cleanup --work "$WORK_DIR"
```

Sends `TERM` to the recorded pid, waits, then `KILL` if needed. Does not `pkill -f`.

## Before / after

A claim of before/after needs the same helper on trunk and on the branch, with the commit SHA recorded next to the output. Bind HTTP/Flight/metrics to different localhost ports when two binaries run at once.

```bash
.agents/skills/verify-secret-error-redaction/helpers/verify-secret-error-redaction.sh compare \
  --trunk-spiced /tmp/spiced-trunk \
  --branch-spiced target/debug/spiced \
  --evidence /opt/cursor/artifacts
```

`compare` launches each binary in its own work directory, drives, then checks: trunk's datasets JSON and log grep contain `AKIAMINREPRO0000TEST`; the branch's contain none.

The live harness is `InvalidAccessKeyId`. `SignatureDoesNotMatch` (including `<SignatureProvided>`), a GCS 401 that echoes `service_account_key`, HTTP 401, and a connection-string parse error are covered by unit tests in `redact`, `runtime-object-store` (`RedactedErrors` / `redact_error`), `runtime-parameters`, `data-connector-types`, and `connector-gcs`. The object-store wrap is `build_s3_object_store` and `build_gcs_object_store`.
