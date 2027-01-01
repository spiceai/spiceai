#!/usr/bin/env python3
"""Move an isolated scenario's OTLP ingest log out of or into its state root."""

import pathlib
import sys


root = pathlib.Path(sys.argv[1])
direction = sys.argv[2]
datasets = list((root / "cayenne/v1/datasets").glob("otel_logs-*"))
if len(datasets) != 1:
    raise SystemExit(f"expected one otel_logs dataset, got {len(datasets)}")
live = datasets[0] / "ingest-wal"
saved = root / "saved-ingest-wal"
if direction == "out":
    live.rename(saved)
elif direction == "decoy":
    live.mkdir()
    (live / "saved.seg").touch()
elif direction == "in":
    if live.exists():
        entries = list(live.iterdir())
        unexpected = [entry.name for entry in entries if entry.name not in {"LOCK", "saved.seg"}]
        if unexpected:
            raise SystemExit(f"refusing to remove files from replacement log: {unexpected}")
        for entry in entries:
            entry.unlink()
        live.rmdir()
    saved.rename(live)
else:
    raise SystemExit(f"unknown direction: {direction}")
