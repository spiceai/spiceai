#!/usr/bin/env python3
"""Make a scenario's Cayenne data directories read-only during an UPDATE."""

import json
import stat
import sys
from pathlib import Path


instance = Path(sys.argv[1])
action = sys.argv[2]
record = instance / "data-directory-modes.json"

if action == "block":
    roots = list((instance / "state/cayenne/v1/datasets").glob("otel_logs-*/data"))
    if len(roots) != 1:
        raise SystemExit(f"expected one otel_logs data directory, found {len(roots)}")
    directories = [roots[0], *(p for p in roots[0].rglob("*") if p.is_dir())]
    modes = {str(path): stat.S_IMODE(path.stat().st_mode) for path in directories}
    record.write_text(json.dumps(modes))
    for path in reversed(directories):
        path.chmod(0o500)
elif action == "restore":
    modes = json.loads(record.read_text())
    for path, mode in modes.items():
        Path(path).chmod(mode)
    record.unlink()
else:
    raise SystemExit("expected block or restore")
