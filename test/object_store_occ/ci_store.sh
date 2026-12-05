#!/usr/bin/env bash
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Runs the WAL end-to-end suite against one store on a CI runner: installs and
# starts the store, creates the bucket, runs `s3_integration` and the process
# histories, then stops the store and keeps its log with the histories.
#
# .github/workflows/object_store_wal.yml runs one job per OS and calls this once
# per store in that job, so each store's server, endpoint, bucket prefix and
# artifacts stay inside this process and cannot leak into the next store's run.
#
# Usage: ci_store.sh disk|minio|rustfs|spiceio|spiceio-purge
#
# `spiceio-purge` removes what a spiceio run left on the shared NAS when that run
# was cut off (cancelled or timed out) before its own cleanup finished. The
# workflow runs it in an `always()` step; it does nothing when no run left a
# purge pending.
#
# Reads from the job: RUNNER_OS, RUNNER_TEMP, WAL_RUN (unique per run attempt),
# WAL_BUCKET, the AWS_* client settings, REDIS_PORT on Linux, and the
# SPICEIO_SMB_* connection settings for spiceio. Expects the oracles' Python on
# PATH and target/debug/examples/wal_test_driver already built.
set -euo pipefail

store=${1:?usage: ci_store.sh disk|minio|rustfs|spiceio|spiceio-purge}
purge_only=false
if [ "$store" = spiceio-purge ]; then
  store=spiceio
  purge_only=true
fi
case "$store" in
  disk | minio | rustfs) ;;
  spiceio)
    # spiceio fronts an SMB share through macOS CommonCrypto.
    if [ "${RUNNER_OS:?}" != macOS ]; then
      echo "::error::spiceio runs only on macOS, not on $RUNNER_OS."
      exit 2
    fi
    ;;
  *)
    echo "::error::Unknown WAL store '$store'; expected disk, minio, rustfs, spiceio or spiceio-purge."
    exit 2
    ;;
esac
: "${RUNNER_OS:?}" "${RUNNER_TEMP:?}" "${WAL_RUN:?}" "${WAL_BUCKET:?}"

# Only the spiceio server gets the SMB password: unexported, it never reaches
# cargo, the build scripts it runs, the tests or the harness.
smb_pass=${SPICEIO_SMB_PASS-}
unset SPICEIO_SMB_PASS

driver=target/debug/examples/wal_test_driver
artifacts=wal-e2e-artifacts/$store
# A WAL namespace is never reused, and spiceio's share outlives the job.
prefix=object_store_wal/$WAL_RUN/$store
dir=$RUNNER_TEMP/wal-$store
container=wal-$store-$WAL_RUN
server_pid=''
server_log=$dir/server.log
if [ "$purge_only" = true ]; then
  # A fresh log: the cut-off run's log still names the address it listened on.
  server_log=$dir/purge-server.log
fi
started_container=false
endpoint=''
# Present from spiceio's start until its objects are purged, so a run cut off in
# between leaves the purge to `spiceio-purge`. It lives in the job's temporary
# directory, so it covers a step cut off within the job, not a lost runner.
purge_pending=$dir/purge-pending
mkdir -p "$dir"

# The long-running command `interruptible` started, if one is running.
child=''

# Runs a command in the background and waits for it, so a signal interrupts the
# wait at once instead of after the command finishes, and cleanup stops it. Job
# control gives the command its own process group, so cleanup reaches every
# process it started, however deep.
interruptible() {
  set -m
  "$@" &
  child=$!
  set +m
  local status=0
  wait "$child" || status=$?
  child=''
  return "$status"
}

cleanup() {
  local status=$?
  set +e
  # A second signal must not cut the purge or the shutdown short.
  trap '' INT TERM
  # Stop a command a signal interrupted, and every process it started, before
  # anything they write to is purged or shut down.
  if [ -n "$child" ]; then
    kill -TERM -- "-$child" 2> /dev/null
    for _ in $(seq 1 20); do
      kill -0 -- "-$child" 2> /dev/null || break
      sleep 0.5
    done
    kill -KILL -- "-$child" 2> /dev/null
    wait "$child" 2> /dev/null
  fi
  # The WAL keeps no garbage collector, and the share is shared. spiceio keeps
  # its per-key lock records by design; only the objects are removed.
  if [ "$store" = spiceio ] && [ -n "$endpoint" ] && [ -e "$purge_pending" ]; then
    if AWS_ENDPOINT=$endpoint "$driver" --purge "s3://$WAL_BUCKET/$prefix"; then
      rm -f "$purge_pending"
    else
      echo "::error::Could not remove this run's objects under s3://$WAL_BUCKET/$prefix from the spiceio share."
      [ "$status" -ne 0 ] || status=1
    fi
  fi
  if [ "$started_container" = true ]; then
    docker logs "$container" > "$server_log" 2>&1
    docker rm -f "$container" > /dev/null 2>&1
  fi
  if [ -n "$server_pid" ]; then
    kill "$server_pid" 2> /dev/null
  fi
  if [ "$store" != disk ]; then
    mkdir -p "$artifacts"
    cp "$server_log" "$artifacts/$(basename "$server_log")" 2> /dev/null
    if [ "$status" -ne 0 ]; then
      echo "::group::Last 200 lines of the $store log"
      tail -n 200 "$server_log" 2> /dev/null || echo "No $store log was captured."
      echo "::endgroup::"
    fi
  fi
  exit "$status"
}
trap cleanup EXIT
# A cancelled or timed-out step is signalled first; exiting runs the cleanup.
trap 'exit 130' INT
trap 'exit 143' TERM

server_running() {
  if [ -n "$server_pid" ]; then
    kill -0 "$server_pid" 2> /dev/null
  else
    interruptible docker container inspect --format '{{.State.Running}}' "$container" \
      > "$dir/running" 2> /dev/null || return 1
    [ "$(cat "$dir/running")" = true ]
  fi
}

start_in_container() {
  local image
  # Armed before `docker run`: a signal can arrive after Docker creates the
  # container and before the command returns.
  started_container=true
  case "$store" in
    # MinIO no longer publishes images or binaries. Chainguard builds the
    # upstream source (this is its 2026-10-10 build) and runs it as a user
    # that cannot create /data.
    minio)
      image=cgr.dev/chainguard/minio@sha256:7df55d002b698e4494a131b848dd553361bbe58b7e19f62d9623c29af1ba9ccf
      interruptible docker run -d --name "$container" --user 0:0 --publish 127.0.0.1::9000 \
        -e MINIO_ROOT_USER="$AWS_ACCESS_KEY_ID" -e MINIO_ROOT_PASSWORD="$AWS_SECRET_ACCESS_KEY" \
        -e MINIO_BROWSER=off "$image" server /data
      ;;
    rustfs)
      image=rustfs/rustfs:1.0.1@sha256:1803faef57627e2d9c2e7d89d655d712ddded5389040054987163043fecb6a3c
      interruptible docker run -d --name "$container" --publish 127.0.0.1::9000 \
        -e RUSTFS_ACCESS_KEY="$AWS_ACCESS_KEY_ID" -e RUSTFS_SECRET_KEY="$AWS_SECRET_ACCESS_KEY" \
        "$image" /data
      ;;
  esac
  interruptible docker exec "$container" "$store" --version ||
    echo "::warning::Could not read the $store version from $image."
  local port
  interruptible docker port "$container" 9000/tcp > "$dir/port"
  port=$(head -n 1 "$dir/port" | sed 's/.*://')
  endpoint=http://127.0.0.1:${port:?no published port for the $store container}
}

# Prints the version, SHA-256 and URL that .github/ci-cache/pins.json pins for a
# server download.
pin() {
  python3 - "$1" << 'PY'
import json, sys
pin = json.load(open(".github/ci-cache/pins.json"))["wal-e2e-stores"][sys.argv[1]]
print(pin["version"], pin["sha256"], pin["url"].format(version=pin["version"]))
PY
}

install_on_host() {
  # A self-hosted Mac outlives the job, so downloads, and the MinIO build, are kept
  # on the host for the next job there. Several runner instances share each host,
  # so every write lands under a temporary name and is renamed into place.
  if [ -z "${CI_CACHE_DIR:-}" ] && [ "${RUNNER_ENV:-}" = self-hosted ]; then
    export CI_CACHE_DIR="$HOME/Library/Caches/spice-ci/downloads"
  fi
  local version sha256 url
  case "$store" in
    # MinIO no longer publishes binaries. This builds the final community
    # release, RELEASE.2025-10-15T17-29-55Z, the way MinIO built its own
    # releases: without cgo. Homebrew's bottles use cgo, which compiles in
    # go-m1cpu's initializer. That reads Apple Silicon power-manager
    # properties through IOKit, and on a Mac that lacks one it
    # dereferences null, so the server dies with SIGSEGV before it starts.
    minio)
      local commit=9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a
      read -r version sha256 url < <(pin go)
      : "${sha256:?.github/ci-cache/pins.json pins no go download}"
      local built=''
      if [ -n "${CI_CACHE_DIR:-}" ]; then
        built="$CI_CACHE_DIR/minio-$commit-go$version-$(uname -m)"
      fi
      # The build's version line names the commit it was built from, so a cached
      # copy of another build is never used.
      local cached_version=''
      if [ -n "$built" ] && [ -x "$built" ]; then
        cached_version=$("$built" --version 2> /dev/null) || cached_version=''
      fi
      if [[ "$cached_version" == *"commit-id=$commit"* ]]; then
        cp "$built" "$dir/minio"
        echo "Using the MinIO build cached at $built."
      else
        # The toolchain MinIO's go.mod names for that release.
        interruptible bash .github/scripts/cached_fetch.sh "$sha256" "$dir/go.tar.gz" "$url"
        tar -xzf "$dir/go.tar.gz" -C "$dir"
        # The build downloads about 250 modules from proxy.golang.org, and a reset
        # connection fails it. Modules that arrived stay in GOMODCACHE, so a retry
        # fetches only the rest; go checks every module against its checksum.
        local attempt=1
        until interruptible env GOBIN="$dir" GOMODCACHE="$dir/go-mod" GOCACHE="$dir/go-build" GOFLAGS=-modcacherw \
          GOTOOLCHAIN=local CGO_ENABLED=0 "$dir/go/bin/go" install -tags kqueue -trimpath -ldflags "-s -w \
          -X github.com/minio/minio/cmd.Version=2025-10-15T17:29:55Z \
          -X github.com/minio/minio/cmd.ReleaseTag=RELEASE.2025-10-15T17-29-55Z \
          -X github.com/minio/minio/cmd.CommitID=$commit \
          -X github.com/minio/minio/cmd.ShortCommitID=${commit:0:12} \
          -X github.com/minio/minio/cmd.CopyrightYear=2025" \
          "github.com/minio/minio@$commit"; do
          if [ "$attempt" -ge 4 ]; then
            echo "::error::Could not build MinIO at $commit after $attempt attempts; the last error is above."
            exit 1
          fi
          echo "::warning::Building MinIO failed on attempt $attempt of 4; retrying in $((attempt * 10)) seconds."
          sleep $((attempt * 10))
          attempt=$((attempt + 1))
        done
        # The toolchain and the module and build caches take over 2 GB on a
        # shared Mac.
        rm -rf "$dir/go" "$dir/go.tar.gz" "$dir/go-mod" "$dir/go-build"
        if [ -n "$built" ]; then
          { mkdir -p "$(dirname "$built")" && cp "$dir/minio" "$built.$$" && mv -f "$built.$$" "$built"; } ||
            echo "::warning::Could not keep the MinIO build at $built for the next job."
        fi
      fi
      ;;
    rustfs)
      read -r version sha256 url < <(pin rustfs)
      : "${sha256:?.github/ci-cache/pins.json pins no rustfs download}"
      interruptible bash .github/scripts/cached_fetch.sh "$sha256" "$dir/rustfs.zip" "$url"
      unzip -q -o "$dir/rustfs.zip" rustfs -d "$dir"
      ;;
  esac
  "$dir/$store" --version
}

start_on_host() {
  mkdir -p "$dir/data"
  # Several runner instances share each Mac. Port 0 has the kernel pick a free
  # port as the server binds it, so no other process can take the port in
  # between, and RustFS's console, on a fixed port, stays off.
  case "$store" in
    minio)
      MINIO_ROOT_USER="$AWS_ACCESS_KEY_ID" MINIO_ROOT_PASSWORD="$AWS_SECRET_ACCESS_KEY" MINIO_BROWSER=off \
        "$dir/minio" server "$dir/data" --address 127.0.0.1:0 > "$server_log" 2>&1 &
      ;;
    rustfs)
      RUSTFS_ACCESS_KEY="$AWS_ACCESS_KEY_ID" RUSTFS_SECRET_KEY="$AWS_SECRET_ACCESS_KEY" RUSTFS_CONSOLE_ENABLE=false \
        "$dir/rustfs" server --address 127.0.0.1:0 "$dir/data" > "$server_log" 2>&1 &
      ;;
  esac
  server_pid=$!
  local port=''
  for _ in $(seq 1 30); do
    port=$(lsof -nP -a -p "$server_pid" -iTCP@127.0.0.1 -sTCP:LISTEN -Fn 2> /dev/null | sed -n 's/^n127\.0\.0\.1://p' | head -n 1) || true
    if [ -n "$port" ] || ! kill -0 "$server_pid" 2> /dev/null; then
      break
    fi
    sleep 1
  done
  if [ -z "$port" ]; then
    echo "::error::$store was not listening on 127.0.0.1 within 30 seconds; its log is printed below."
    exit 1
  fi
  endpoint=http://127.0.0.1:$port
}

create_bucket() {
  # The server accepts connections before its S3 API answers, so the first
  # signed request that succeeds is also the readiness check. Each request is
  # bounded and interruptible, and writes its status to a file, so a signal
  # never waits on a stalled request.
  local code=000
  local deadline=$((SECONDS + 60))
  while [ "$SECONDS" -lt "$deadline" ]; do
    interruptible curl -sS --max-time 5 -o "$dir/create-bucket.xml" -w '%{http_code}' -X PUT \
      --aws-sigv4 "aws:amz:$AWS_REGION:s3" --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" \
      -H 'x-amz-content-sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855' \
      "$endpoint/$WAL_BUCKET" > "$dir/create-bucket.code" || true
    code=$(cat "$dir/create-bucket.code" 2> /dev/null) || code=000
    if [ "$code" = 200 ]; then
      return 0
    fi
    # A server that has exited would otherwise be waited out here.
    if ! server_running; then
      echo "::error::$store exited before it created bucket '$WAL_BUCKET' at $endpoint; its log is printed below."
      exit 1
    fi
    sleep 1
  done
  echo "::error::$store did not create bucket '$WAL_BUCKET' at $endpoint within 60 seconds; the last answer was HTTP $code."
  cat "$dir/create-bucket.xml" 2> /dev/null
  # The body has no trailing newline, and a workflow command must start a line.
  echo
  exit 1
}

start_spiceio() {
  # Conditional writes need spiceio's strict prefixes (spiceai/spiceio#50),
  # which no spiceio release carries yet, so this builds the commit that added them.
  interruptible cargo install --locked --git https://github.com/spiceai/spiceio --rev 35977eac95098f348bb93bde6fc7beb498725a04 \
    --root "$dir/install" spiceio
  # spiceio refuses a conditional write outside a strict prefix. Write-back and
  # the machine-wide spill suit a cache; a WAL acknowledgement must mean the NAS
  # has the object. It moves to the next port when the bind port is taken.
  SPICEIO_BUCKET=$WAL_BUCKET \
    SPICEIO_BIND=127.0.0.1:8333 \
    SPICEIO_SMB_CONNECTIONS=8 \
    SPICEIO_STRICT_PREFIXES=object_store_wal/ \
    SPICEIO_WRITE_BACK=0 \
    SPICEIO_SPILL_DIR=off \
    SPICEIO_LOG_FILE=$server_log \
    SPICEIO_SMB_PASS=$smb_pass \
    "$dir/install/bin/spiceio" > "$dir/spiceio.out" 2>&1 &
  server_pid=$!
  # spiceio binds first and answers 503 until the share is connected, then logs
  # the address it settled on.
  for _ in $(seq 1 150); do
    endpoint=$(sed -n 's/.*ready, listening on \(http:[^ ]*\).*/\1/p' "$server_log" 2> /dev/null | tail -n 1) || true
    if [ -n "$endpoint" ]; then
      return 0
    fi
    if ! kill -0 "$server_pid" 2> /dev/null; then
      break
    fi
    sleep 1
  done
  echo "::error::spiceio did not connect to the SMB share within 150 seconds."
  cat "$dir/spiceio.out" 2> /dev/null
  exit 1
}

case "$store" in
  minio | rustfs)
    if [ "$RUNNER_OS" = Linux ]; then
      start_in_container
    else
      install_on_host
      start_on_host
    fi
    create_bucket
    ;;
  spiceio)
    if [ "$purge_only" = true ]; then
      if [ ! -e "$purge_pending" ]; then
        echo "No spiceio run left objects to purge."
        exit 0
      fi
      echo "A spiceio run was cut off before it purged its objects; purging them now."
      start_spiceio
      # cleanup purges and clears the marker.
      exit 0
    fi
    start_spiceio
    : > "$purge_pending"
    ;;
esac

args=(--driver "$driver" --artifacts "$artifacts" --slatedb)
if [ "$store" != disk ]; then
  export AWS_ENDPOINT=$endpoint
  echo "OCC primitives against $store"
  interruptible env AWS_S3_BUCKET="$WAL_BUCKET" AWS_S3_PREFIX="$prefix/s3_integration" \
    cargo test --locked --profile dev -p object_store_occ --test integration -- --nocapture s3_integration::
  args+=(--store "s3://$WAL_BUCKET/$prefix/e2e")
fi
if [ "$RUNNER_OS" = Linux ]; then
  args+=(--redis-url "redis://127.0.0.1:${REDIS_PORT:?Redis service port missing}/0")
fi
echo "Process histories against $store"
interruptible python test/object_store_occ/e2e.py "${args[@]}"
