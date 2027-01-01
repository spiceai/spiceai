"""Record an HTTP UPDATE outcome, optionally keeping its client active until a crash."""

import sqlite3
import socket
import os
import subprocess
import sys
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


db_path, port = sys.argv[1:3]
table = sys.argv[3] if len(sys.argv) > 3 else "otel_logs"
mode = sys.argv[4] if len(sys.argv) > 4 else "sync"
if mode == "background":
    with sqlite3.connect(db_path) as database:
        database.execute("CREATE TABLE request_outcome (outcome TEXT NOT NULL)")
        database.execute("INSERT INTO request_outcome VALUES ('pending')")
    subprocess.Popen(
        [sys.executable, os.path.abspath(__file__), db_path, port, table, "worker"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        close_fds=True,
    )
    sys.exit(0)
request = Request(
    f"http://127.0.0.1:{port}/v1/sql",
    data=f"UPDATE {table} SET body = body || body WHERE body = body".encode(),
    method="POST",
)


def http_outcome(response, status):
    try:
        return f"http:{status}:{response.read().decode()}"
    except (TimeoutError, socket.timeout):
        return f"http:{status}:body-timeout"


try:
    with urlopen(request, timeout=60 if mode == "worker" else 1) as response:
        outcome = http_outcome(response, response.status)
except (TimeoutError, socket.timeout):
    outcome = "timeout"
except HTTPError as error:
    outcome = http_outcome(error, error.code)
except ConnectionError as error:
    outcome = f"transport:{type(error).__name__}:{error}"
except URLError as error:
    outcome = (
        "timeout"
        if isinstance(error.reason, (TimeoutError, socket.timeout))
        else f"transport:{type(error.reason).__name__}:{error.reason}"
    )
except Exception as error:
    outcome = f"{type(error).__name__}:{error}"

with sqlite3.connect(db_path) as database:
    if mode == "worker":
        database.execute("UPDATE request_outcome SET outcome = ?", (outcome,))
    else:
        database.execute("CREATE TABLE request_outcome (outcome TEXT NOT NULL)")
        database.execute("INSERT INTO request_outcome VALUES (?)", (outcome,))
