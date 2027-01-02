#!/usr/bin/env bash
#
# Print the compiler cache's statistics after a build, and say so when they do not
# describe it. Always exits 0: it reports on the cache and decides nothing.
#
# `sccache --show-stats` exits 0 with empty counters when no server answers, and a build
# whose server was lost compiled without the cache from then on
# (`SCCACHE_IGNORE_SERVER_IO_ERROR`), so a hit rate read from this output alone would
# hide both.
#
# Usage: show_compiler_cache_stats.sh

set -uo pipefail

if ! output=$(sccache --show-stats 2>&1); then
  echo "$output"
  echo "::warning::sccache --show-stats failed, so the cache server is not answering either. Read a build failure in this job as a possible cache-backend outage rather than a code failure."
  exit 0
fi
echo "$output"
if grep -q 'no server responded' <<<"$output"; then
  echo "::warning::The compiler cache server was gone by the end of the build, so the counters above are empty and part of this build compiled without the cache."
fi
exit 0
