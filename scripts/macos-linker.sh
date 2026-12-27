#!/bin/bash
# Links with `cc`, and links again with the Rust toolchain's LLD when Apple's
# `ld` aborts on an internal assertion.
# See https://github.com/spiceai/spiceai/issues/14794
set -u

log=$(mktemp "${TMPDIR:-/tmp}/macos-linker.XXXXXX") || exit 1
trap 'rm -f "$log"' EXIT

cc "$@" 2>"$log"
status=$?

if [[ $status -ne 0 ]] && grep -q '^ld: Assertion failed:' "$log"; then
  # Each abort leaves a copy of every input, several GiB for a large binary.
  snapshot=$(sed -n 's/^ld snapshot written at \(.*\)$/\1/p' "$log")
  [[ "$snapshot" == /tmp/*.ld-snapshot ]] && rm -rf "$snapshot"
  sysroot=$("${RUSTC:-rustc}" --print sysroot)
  for lld in "$sysroot"/lib/rustlib/*-apple-darwin/bin/gcc-ld/ld64.lld; do
    if [[ -x "$lld" ]]; then
      grep '^ld: Assertion failed:' "$log" >&2
      echo "macos-linker: ld aborted, linking with $lld" >&2
      cc "$@" "-fuse-ld=$lld"
      exit $?
    fi
  done
fi

cat "$log" >&2
exit "$status"
