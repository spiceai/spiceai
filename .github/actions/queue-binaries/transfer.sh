#!/usr/bin/env bash
# Copyright 2026 The Spice.ai OSS Authors
set -euo pipefail
set -f
fail() { echo "::error::$*"; exit 1; }
[[ "$GITHUB_EVENT_NAME" == merge_group && "$CI_STORE_PREFIX" == untrusted/* && -n "$ENDPOINT" ]] ||
  fail "Expected a merge group, its isolated prefix and a store endpoint"
[[ "$OPERATION" == put || "$OPERATION" == get || "$RUNNER_OS/$OPERATION" == macOS/delete ]] ||
  fail "Invalid queue transfer operation"
scripts="$GITHUB_ACTION_PATH/../../scripts"
tmp=$(mktemp -d "${RUNNER_TEMP:?}/transfer.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
case "$RUNNER_OS" in
  Linux)
    # Keep the alias and its credentials private to this step.
    bash "$scripts/fetch_pinned.sh" mc "$tmp/mc" linux-amd64
    chmod 700 "$tmp/mc"
    export PATH="$tmp:$PATH"
    host="${ENDPOINT%%://*}://${ACCESS_KEY:?}:${SECRET_KEY:?}:${SESSION_TOKEN:?}@${ENDPOINT#*://}"
    mc_copy() {
      env "MC_HOST_spice-minio=$host" bash "$scripts/mc_cp.sh" "$@"
    }
    checksum() { sha256sum "$1" | cut -d' ' -f1; }
    ;;
  macOS)
    checksum() { shasum -a 256 "$1" | cut -d' ' -f1; }
    proxy() { curl --fail --silent --show-error --max-time 300 --retry 2 --retry-max-time 300 "$@"; }
    ;;
  *) exit 1 ;;
esac

# GitHub preserves successful producers' outputs when rerunning just failed jobs.
# Include the digest in the key so a rebuild cannot overwrite a different binary.
for name in ${BINARIES:?}; do
  case "$name" in
    spiced) src=spiced; dest=build/spiced; digest=$SPICED_SHA ;;
    spice)
      src=spice
      if [[ "$RUNNER_OS" == Linux ]]; then src="$RUNNER_TEMP/cli/spice"; fi
      dest=build/spice
      digest=$SPICE_SHA ;;
    testoperator) src="$RUNNER_TEMP/spicescript-bin/testoperator"; dest=$src; digest=$TESTOPERATOR_SHA ;;
    *) echo "::error::Unknown E2E binary $name"; exit 1 ;;
  esac
  if [[ "$OPERATION" == put ]]; then
    [[ -s "$src" ]] || fail "Missing or empty binary $src"
    digest=$(checksum "$src")
    gzip -1c "$src" > "$tmp/file.gz"
  fi
  if ! [[ "$digest" =~ ^[0-9a-f]{64}$ ]]; then
    echo "::error::Missing or invalid SHA-256 for $name from its build job"
    exit 1
  fi
  key="artifacts/${CI_STORE_PREFIX}e2e/${GITHUB_RUN_ID:?}/$RUNNER_OS/$digest/$name.gz"
  case "$RUNNER_OS/$OPERATION" in
    Linux/put) mc_copy "$tmp/file.gz" "spice-minio/$key" ;;
    Linux/get) mc_copy "spice-minio/$key" "$tmp/file.gz" ;;
    macOS/put) proxy --upload-file "$tmp/file.gz" "$ENDPOINT/$key" ;;
    macOS/delete)
      # The tests already succeeded. A partial cleanup cannot be rerun by
      # retrying just the test job, since some of its inputs are gone.
      proxy -X DELETE "$ENDPOINT/$key" || echo "::warning::Could not delete $key"
      continue ;;
    macOS/get) bash "$scripts/spiceio_get.sh" "$ENDPOINT" "s3://$key" "$tmp/file.gz" ;;
  esac
  if [[ "$OPERATION" == put ]]; then
    echo "$name=$digest" >> "$GITHUB_OUTPUT"
  else
    gzip -dc "$tmp/file.gz" > "$tmp/$name"
    if [[ ! -s "$tmp/$name" || "$(checksum "$tmp/$name")" != "$digest" ]]; then
      echo "::error::SHA-256 mismatch for $name from this run's build"
      exit 1
    fi
    mkdir -p "$(dirname "$dest")"
    mv "$tmp/$name" "$dest"
  fi
done
