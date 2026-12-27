#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Exercise the time filters of a built spiced with generated Parquet sources.

uv run --with pyarrow test/scripts/retention_time_filters.py target/debug/spiced
For the postgres-accel feature also pass --pg-bin /path/to/postgresql/bin.
"""

import argparse
import contextlib
import datetime as dt
import json
import socket
import subprocess as sp
import tempfile
import time
from pathlib import Path
from urllib.request import Request, urlopen

import pyarrow as pa
import pyarrow.parquet as pq

TODAY = dt.datetime.now(dt.UTC).date()
ENGINES = ("cayenne", "arrow", "duckdb", "sqlite", "turso")


def day(age):
    return TODAY - dt.timedelta(days=age)


def source(folder, name, kind, step=0):
    # The fixed IDs below, rather than a second timestamp parser, are the oracle.
    if kind == "odd":
        values = [
            None,
            "",
            "unknown",
            str(day(3)),
            f"{day(2)} 12:30:00",
            f"{day(2)}T13:14:15+02:00",
            f"{day(400)}T00:00:00Z",
        ]
    elif kind == "incoming":
        values = [f"{day(5)}T00:00:00Z"]
        if step:
            values.extend(
                [
                    None,
                    "",
                    "unknown",
                    str(day(3)),
                    f"{day(2)} 12:30:00",
                    f"{day(2)}T13:14:15+02:00",
                    str(day(9)),
                ]
            )
    else:
        dates = [day(400), day(4), day(3), day(2), day(1)][: 3 + step]
        values = {
            "iso": [f"{d}T01:00:00.000Z" for d in dates],
            "basic": [d.strftime("%Y%m%d") for d in dates],
            "date": dates,
            "timestamp": [dt.datetime.combine(d, dt.time(1)) for d in dates],
        }[kind]
    ids = list(range(1, len(values) + 1))
    table = pa.table({"id": ids, "region": [str(i % 2) for i in ids], "et": values})
    # Date batches rotate daily. ISO text sources repeat the prior rows,
    # exercising deduplication as well as the comparison on each append.
    if kind == "date" and step:
        table = table.slice(len(ids) - 1)
    pq.write_table(table, folder / "new.parquet")
    (folder / "new.parquet").replace(folder / f"{name}.parquet")


def dataset(folder, name, engine, kind, policy, layout, pg_port):
    fmt = kind if kind in ("date", "timestamp") else "iso8601"
    options = {
        "engine": engine,
        "enabled": True,
        "refresh_mode": "append" if policy == "append" else "full",
        "refresh_check_interval": "24h",
    }
    if engine == "postgres":
        options["params"] = {
            "pg_host": "127.0.0.1",
            "pg_port": str(pg_port),
            "pg_user": "tester",
            "pg_pass": "local",
            "pg_db": "postgres",
            "pg_sslmode": "disable",
        }
    elif engine != "arrow":
        options["mode"] = "file"
    if engine == "cayenne":
        options["params"] = {"cayenne_inline_max_rows": "0"}
    if layout == "key":
        # A composite key exercises compact retention without making et
        # order versions of the same key (an independent timestamp cast).
        options["primary_key"] = (
            "(id, et)" if engine == "cayenne" and kind == "basic" else "id"
        )
    if layout == "partition":
        options["partition_by"] = ["region"]
    if policy in ("period", "sql"):
        options.update(retention_check_enabled=True, retention_check_interval="1s")
        if policy == "period":
            # Load the old row so the engine must actually perform retention.
            options["retention_period"] = "7d"
            if kind != "odd":  # A separate window filters out NULL before retention.
                options["refresh_data_window"] = "730d"
        else:
            options["retention_sql"] = f"DELETE FROM {name} WHERE id = 1"
    if policy == "window":
        options["refresh_data_window"] = "7d"
    return {
        "from": f"file:{folder}/{name}.parquet",
        "name": name,
        "time_column": "et",
        "time_format": fmt,
        "acceleration": options,
    }


def ports(n):
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(n)]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]


@contextlib.contextmanager
def postgres(folder, pg_bin):
    if not pg_bin:
        yield None
        return
    (port,) = ports(1)
    data = folder / "pg"
    sp.run(
        [
            pg_bin / "initdb",
            "-D",
            data,
            "-U",
            "tester",
            "-A",
            "trust",
            "--no-locale",
            "-E",
            "UTF8",
        ],
        stdout=sp.DEVNULL,
        check=True,
    )
    ctl = [pg_bin / "pg_ctl", "-D", data, "-w"]
    sp.run(
        [
            *ctl,
            "-l",
            folder / "pg.log",
            "-o",
            f"-k {folder} -h 127.0.0.1 -p {port} -c max_connections=320",
            "start",
        ],
        check=True,
    )
    try:
        yield port
    finally:
        sp.run([*ctl, "-m", "fast", "stop"], check=True)


def call(port, path, body=None):
    headers = {
        "Cache-Control": "no-cache",
        "Accept": "application/json",
        "Content-Type": "text/plain" if path == "sql" else "application/json",
    }
    req = Request(f"http://127.0.0.1:{port}/v1/{path}", data=body, headers=headers)
    with urlopen(req, timeout=5) as response:
        return response.read()


def check_rows(port, name, expected):
    query = f"SELECT id FROM {name} ORDER BY id"
    deadline = time.monotonic() + 10
    while True:
        rows = json.loads(call(port, "sql", query.encode()))
        got = [row["id"] for row in rows]
        if got == expected:
            break
        if time.monotonic() >= deadline:
            raise AssertionError(f"{name}: expected {expected}, got {got}")
        time.sleep(0.1)
    limited = json.loads(call(port, "sql", f"SELECT id FROM {name} LIMIT 2".encode()))
    ids = [row["id"] for row in limited]
    assert len(ids) == len(set(ids)) == min(2, len(expected)), (name, ids)
    assert set(ids).issubset(expected), (name, ids)


def run(binary, folder, engine, layout, pg_port):
    folder.mkdir()
    cases = {
        f"r_{layout}_{kind}_{policy}": (kind, policy)
        for kind in ("iso", "basic", "date", "timestamp")
        for policy in ("period", "sql", "append", "window")
    }
    if layout == "plain":
        cases["r_incoming"] = ("incoming", "append")
        for policy in ("full", "window", "append", "period"):
            cases[f"r_odd_{policy}"] = ("odd", policy)
    if layout == "key" and engine != "cayenne":
        cases = {"r_basic_key": ("basic", "append")}
    tables = []
    for name, (kind, policy) in cases.items():
        source(folder, name, kind)
        tables.append(dataset(folder, name, engine, kind, policy, layout, pg_port))
    pod = {
        "version": "v1",
        "kind": "Spicepod",
        "name": "time_filters",
        "datasets": tables,
    }
    (folder / "spicepod.yaml").write_text(json.dumps(pod))
    port, flight, metrics, otel = ports(4)
    cmd = [
        binary,
        "--http",
        f"127.0.0.1:{port}",
        "--flight",
        f"127.0.0.1:{flight}",
        "--metrics",
        f"127.0.0.1:{metrics}",
        "--open_telemetry",
        f"127.0.0.1:{otel}",
    ]
    log = folder / "spiced.log"
    with (
        log.open("wb") as out,
        sp.Popen(cmd, cwd=folder, stdout=out, stderr=sp.STDOUT) as proc,
    ):
        try:
            deadline = time.monotonic() + 30
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    if call(port, "ready").strip() == b"ready":
                        break
                except OSError:
                    pass
                time.sleep(0.1)
            else:
                lines = log.read_text().splitlines()
                errors = [line for line in lines if "ERROR" in line]
                raise AssertionError((errors or lines[-5:])[:3])
            for name, (kind, policy) in cases.items():
                if kind == "incoming":
                    expected = [1]
                elif kind == "odd":
                    expected = {"window": [3, 4, 5, 6], "period": [1, 3, 4, 5, 6]}.get(
                        policy, list(range(1, 8))
                    )
                else:
                    expected = [1, 2, 3] if policy == "append" else [2, 3]
                check_rows(port, name, expected)
            for step in (1, 2):
                for name, (kind, policy) in cases.items():
                    if (
                        policy != "append"
                        or kind == "odd"
                        or (kind == "incoming" and step == 2)
                    ):
                        continue
                    source(folder, name, kind, step)
                    call(port, f"datasets/{name}/acceleration/refresh", b"{}")
                    expected = (
                        [1, 4, 5, 6, 7]
                        if kind == "incoming"
                        else list(range(1, 4 + step))
                    )
                    check_rows(port, name, expected)
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=30)
                except sp.TimeoutExpired:
                    proc.kill()
                    raise
    errors = [line for line in log.read_text().splitlines() if "ERROR" in line]
    assert not errors, errors[:2]
    print(engine, layout, len(cases), "passed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("spiced", type=Path)
    parser.add_argument("--pg-bin", type=Path)
    parser.add_argument("--engine", choices=(*ENGINES, "postgres"))
    args = parser.parse_args()
    engines = (
        [args.engine]
        if args.engine
        else [*ENGINES] + (["postgres"] if args.pg_bin else [])
    )
    if "postgres" in engines and not args.pg_bin:
        parser.error("postgres requires --pg-bin")
    for engine in engines:
        layouts = ["plain"]
        if engine in ("cayenne", "duckdb", "sqlite"):
            layouts.append("key")
        if engine == "cayenne":
            layouts.append("partition")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with postgres(
                root, args.pg_bin if engine == "postgres" else None
            ) as pg_port:
                for layout in layouts:
                    run(args.spiced.resolve(), root / layout, engine, layout, pg_port)


if __name__ == "__main__":
    main()
