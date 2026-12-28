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
            f"-k {folder} -h 127.0.0.1 -p {port} -c max_connections=320 -c log_statement=all",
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
    with serve(binary, folder, tables) as port:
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
                    [1, 4, 5, 6, 7] if kind == "incoming" else list(range(1, 4 + step))
                )
                check_rows(port, name, expected)
    print(engine, layout, len(cases), "passed", flush=True)


@contextlib.contextmanager
def serve(binary, folder, tables):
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
            yield port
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


def check_append_text(binary, folder, engine):
    mark = "2025-12-20T12:00:00.100Z"
    texts = [
        mark,
        "2025-12-20T10:00:00-05:00",
        "2025-12-20T12:01:00+05:30",
        "2025-12-20T12:00:00.09Z",
        "2025-12-20T12:00:00.1Z",
        "2025-12-20T12:00:00.100Z",
        "2025-12-20T12:00:00.123456Z",
        "2025-12-20T12:00:01",
        "2025-12-20T12:00:01Z",
        "2025-12-20T12:00:00Z",
        "2025-12-20T12:00:00.099999Z",
    ]
    # Keep the same first row in the source. An append compares whole rows.
    midnight = ["2025-12-20T23:59:59.9Z", "2025-12-21T00:00:00Z"]
    mixed = ["2025-12-20T103000Z", "2025-12-20T11:00:00Z"]

    def write(name, values):
        table = pa.table({"id": list(range(1, len(values) + 1)), "et": values})
        pq.write_table(table, folder / "new.parquet")
        (folder / "new.parquet").replace(folder / f"{name}.parquet")

    folder.mkdir()
    tables = []
    for name, values in [
        ("offsets", texts[:1]),
        ("midnight", midnight[:1]),
        ("overlap", mixed),
    ]:
        write(name, values)
        table = dataset(folder, name, engine, "iso", "append", "plain", None)
        if name == "overlap":
            table["acceleration"]["refresh_append_overlap"] = "1h"
        tables.append(table)
    with serve(binary, folder, tables) as port:
        for name, values in [("offsets", texts), ("midnight", midnight)]:
            check_rows(port, name, [1])
            write(name, values)
            call(port, f"datasets/{name}/acceleration/refresh", b"{}")
            # These are the IDs returned by 2.4.5. The bound compares
            # ISO spellings, so the later instant at -05:00 is absent.
            expected = [1, 3, 5, 6, 7, 8, 9, 10] if name == "offsets" else [1, 2]
            check_rows(port, name, expected)
        for i in range(1, 4):
            mixed.append(f"2025-12-20T11:0{i}:00Z")
            write("overlap", mixed)
            call(port, "datasets/overlap/acceleration/refresh", b"{}")
            check_rows(port, "overlap", list(range(1, len(mixed) + 1)))
    print(
        engine,
        "text offsets, fractions, midnight and three overlap appends passed",
        flush=True,
    )


def check_source_filters(binary, folder, pg_bin):
    # Match the WHERE clause actually submitted to PostgreSQL, before
    # DataFusion's residual and append deduplication discard any rows.
    with postgres(folder, pg_bin) as db:

        def psql(sql):
            return sp.check_output(
                [
                    pg_bin / "psql",
                    "-XAtq",
                    "-h",
                    "127.0.0.1",
                    "-U",
                    "tester",
                    "-p",
                    str(db),
                    "-d",
                    "postgres",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-c",
                    sql,
                ],
                text=True,
            ).strip()

        psql("""CREATE TABLE history(id bigint PRIMARY KEY, et text);
                INSERT INTO history SELECT i, to_char(timestamp '2025-12-20 01:00:00' +
                    i * interval '0.5 seconds', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
                    FROM generate_series(1,100000) i;
                CREATE TABLE dated(id int, et timestamp);
                INSERT INTO dated VALUES (1, now()), (2, now() - interval '2 years');
                CREATE TABLE textual(id int, et text);
                INSERT INTO textual SELECT id, to_char(et, 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') FROM dated;""")
        tables = []
        for name in ("history", "dated", "textual"):
            options = {"enabled": True, "refresh_check_interval": "24h"}
            if name == "history":
                options.update(engine="duckdb", refresh_mode="append")
            else:
                options.update(
                    engine="cayenne",
                    mode="file",
                    refresh_mode="full",
                    on_zero_results="use_source",
                    retention_period="7d",
                    retention_check_enabled=True,
                    retention_check_interval="24h",
                )
            tables.append(
                {
                    "from": f"postgres:public.{name}",
                    "name": f"local_{name}",
                    "params": {
                        "pg_host": "127.0.0.1",
                        "pg_port": str(db),
                        "pg_user": "tester",
                        "pg_pass": "local",
                        "pg_db": "postgres",
                        "pg_sslmode": "disable",
                    },
                    "time_column": "et",
                    "time_format": "timestamp" if name == "dated" else "iso8601",
                    "acceleration": options,
                }
            )
        log = folder / "pg.log"
        with serve(binary, folder, tables) as port:

            def count():
                return json.loads(
                    call(port, "sql", b"SELECT count(*) AS n FROM local_history")
                )[0]["n"]

            assert count() == 100000
            psql("""INSERT INTO history VALUES (100001,'2025-12-20T20:00:00.000Z');
                    INSERT INTO dated VALUES (3,now());
                    INSERT INTO textual VALUES (3,to_char(now(),'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'));""")
            pos = log.stat().st_size
            call(port, "datasets/local_history/acceleration/refresh", b"{}")
            deadline = time.monotonic() + 20
            while count() != 100001:
                assert time.monotonic() < deadline, "append did not finish"
                time.sleep(0.1)
            for name in ("dated", "textual"):
                rows = json.loads(
                    call(
                        port,
                        "sql",
                        f"SELECT id FROM local_{name} WHERE id >= 2".encode(),
                    )
                )
                assert rows == [{"id": 3}], (name, rows)
            statements = log.read_bytes()[pos:].decode().splitlines()
            for name in ("dated", "textual", "history"):
                query = next(
                    line
                    for line in reversed(statements)
                    if f'FROM "public"."{name}"' in line and "SELECT " in line
                )
                where = query.partition(" WHERE ")[2]
                assert '"et"' in where and "regexp_replace" not in where.lower(), query
                if name == "history":
                    # The millisecond watermark sorts just above its
                    # nanosecond spelling. It and the new row should pass.
                    assert psql("SELECT count(*) FROM history WHERE " + where) == "2", (
                        query
                    )
                else:
                    assert '"et" <' in where, query
    print(
        "PostgreSQL returned two rows for append, both fallback cutoffs pushed",
        flush=True,
    )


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
            if engine in ("duckdb", "cayenne"):
                check_append_text(args.spiced.resolve(), root / "text", engine)
            if engine == "duckdb" and args.pg_bin:
                check_source_filters(args.spiced.resolve(), root, args.pg_bin)
            with postgres(
                root, args.pg_bin if engine == "postgres" else None
            ) as pg_port:
                for layout in layouts:
                    run(args.spiced.resolve(), root / layout, engine, layout, pg_port)


if __name__ == "__main__":
    main()
