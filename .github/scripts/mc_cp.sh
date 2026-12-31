#!/usr/bin/env bash
# Copy or probe one object with `mc cp` or `mc stat`, retrying only failures of the object store's
# transport.
#
# The CI object store answering 5xx, or a connection that times out or drops,
# says nothing about the change under test, yet a bare `mc cp` turns it into a
# failed job (and, for a required job in the merge queue, a removed entry). Any
# other error, such as a missing object, a denied request or expired
# credentials, fails at once: retrying it cannot succeed and only hides the
# real message.
#
# Usage: bash .github/scripts/mc_cp.sh SOURCE TARGET
#        bash .github/scripts/mc_cp.sh --stat SOURCE
# A stat returns 0 for a hit, 3 only for a missing object, 1 for other
# store failures and 2 for invalid arguments. Copies keep mc's failure code.
# MC_CP_ATTEMPTS (default 4) and MC_CP_DELAY_SECONDS (default 10, doubled after
# each failed attempt) bound the retries.
set -euo pipefail

attempts="${MC_CP_ATTEMPTS:-4}"
first_delay="${MC_CP_DELAY_SECONDS:-10}"
if ! [[ "$attempts" =~ ^[1-9][0-9]*$ ]]; then
  echo "::error::MC_CP_ATTEMPTS must be a whole number of at least 1, got '$attempts'."
  exit 2
fi
if ! [[ "$first_delay" =~ ^[0-9]+$ ]]; then
  echo "::error::MC_CP_DELAY_SECONDS must be a whole number, got '$first_delay'."
  exit 2
fi
if [ "$#" -ne 2 ]; then
  echo "::error::mc_cp.sh needs exactly two arguments, SOURCE and TARGET or --stat and SOURCE, got $#."
  exit 2
fi
operation=cp
if [[ "$1" == --stat ]]; then
  operation=stat
  shift
fi
source_path="$1"

# The messages mc prints when the store or the network failed, not the request:
# an HTTP 5xx status with its reason phrase; the S3 error message the store
# returns with a 5xx, which is what mc prints when an upload fails
# (InternalError, ServiceUnavailable and SlowDown, in MinIO's and Amazon S3's
# wording); MinIO's own "starting" error; a timeout; or a connection the peer
# dropped or refused. The status code alone is not enough, because object keys
# can contain digits.
transient='5(00 Internal Server Error|02 Bad Gateway|03 Service Unavailable|04 Gateway Time-?out)|We encountered an internal error|The service is unavailable|Service is unable to handle request|[Rr]educe your request rate|Server not initialized|TLS handshake timeout|i/o timeout|connection reset by peer|connection refused|unexpected EOF|context deadline exceeded|net/http: request canceled|: EOF[.]?$|broken pipe|[Tt]emporary failure in name resolution|429 Too Many Requests'

log="$(mktemp)"
trap 'rm -f "$log"' EXIT

delay="$first_delay"
for ((attempt = 1; ; attempt++)); do
  # Stream mc's output to the job log as it runs, and keep a copy to classify a failure.
  status=0
  mc "$operation" "$@" 2>&1 | tee "$log" || status=$?
  [ "$status" -eq 0 ] && exit 0
  if [[ "$operation" == stat ]]; then
    # mc can print an authorization error followed by "Object does not exist".
    # Only a standalone missing-object diagnostic permits trying an older build.
    if [[ $(cat "$log") == "mc: <ERROR> Unable to stat \`$source_path\`. Object does not exist." ]]; then
      exit 3
    fi
    status=1
  fi
  # An object key in backticks can itself contain e.g. "broken pipe".
  if ! sed 's/`[^`]*`//g' "$log" | grep -E "$transient" >/dev/null; then
    echo "::error::mc $operation $source_path failed (exit $status), and the error is not an object store or network failure, so it was not retried."
    exit "$status"
  fi
  if [ "$attempt" -ge "$attempts" ]; then
    echo "::error::mc $operation $source_path failed $attempt times with an object store or network error. The store may be down; re-run the job once it recovers."
    exit "$status"
  fi
  echo "::warning::mc $operation $source_path failed with an object store or network error (attempt $attempt of $attempts); retrying in ${delay}s."
  sleep "$delay"
  delay=$((delay * 2))
done
