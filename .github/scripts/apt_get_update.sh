#!/usr/bin/env bash
# Refreshes apt's package indexes, and retries while the mirrors are mid-sync.
#
# A mirror caught mid-sync serves an index whose size or hash does not match
# its Release file ("File has unexpected size ... Mirror sync in progress?").
# Every mirror that configure-apt fails over to can be behind the same publish
# at once, and apt's own retries run without a delay, so they all fail within a
# second. This retries the whole update with backoff instead. --error-on=any
# fails an update that did not refresh every index, a transient network error
# included, so a job never installs from indexes the update left stale.
set -euo pipefail

delays=(30 60 120 240 300)
attempts=$((${#delays[@]} + 1))
attempt=1
until sudo apt-get update --error-on=any; do
  if [ "$attempt" -eq "$attempts" ]; then
    echo "::error::apt-get update failed ${attempts} times; an apt mirror is still unreachable or serving indexes that do not match their Release file."
    exit 100
  fi
  delay=${delays[$((attempt - 1))]}
  echo "::warning::apt-get update failed (attempt ${attempt} of ${attempts}); retrying in ${delay}s."
  sleep "$delay"
  attempt=$((attempt + 1))
done
