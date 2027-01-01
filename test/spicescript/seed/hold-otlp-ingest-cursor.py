#!/usr/bin/env python3
"""Hold an OTLP ingest cursor's shared lock across a writer restart."""

import fcntl
import pathlib
import subprocess
import sys
import time


mode = sys.argv[1]
root = pathlib.Path(sys.argv[2])
datasets = list((root / "cayenne/v1/datasets").glob("otel_logs-*"))
if len(datasets) != 1:
    raise SystemExit(f"expected one otel_logs dataset, got {len(datasets)}")
wal = datasets[0] / "ingest-wal"
ready = root / "cursor-lock-ready"
release = root / "cursor-lock-release"


def until(predicate, description, timeout=10):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise SystemExit(f"timed out waiting for {description}")
        time.sleep(0.005)


if mode == "start":
    ready.unlink(missing_ok=True)
    release.unlink(missing_ok=True)
    subprocess.Popen(
        [sys.executable, __file__, "hold", str(root)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    until(ready.exists, "cursor lock")
elif mode == "hold":
    with (wal / "SNAPSHOT").open("rb") as cursor:
        fcntl.flock(cursor, fcntl.LOCK_SH)
        ready.touch()
        # Takeover can span a lease expiry and multiple writer open attempts.
        until(release.exists, "release signal", timeout=60)
elif mode == "wait-failed-claim":
    def writer_has_directory():
        with (wal / "LOCK").open("rb") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            fcntl.flock(lock, fcntl.LOCK_UN)
            return False

    for claim in range(3):
        until(writer_has_directory, f"writer's failed cursor claim {claim + 1}")
        until(
            lambda: not writer_has_directory(),
            f"failed claim {claim + 1} to release the directory",
        )
elif mode == "release":
    release.touch()
else:
    raise SystemExit(f"unknown mode: {mode}")
