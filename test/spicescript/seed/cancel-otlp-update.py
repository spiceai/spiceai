"""Record the outcome of an HTTP UPDATE whose client disconnects after one second."""

import sqlite3
import socket
import sys
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


db_path, port = sys.argv[1:3]
request = Request(
    f"http://127.0.0.1:{port}/v1/sql",
    data=b"UPDATE otel_logs SET body = body || body WHERE body = body",
    method="POST",
)
try:
    with urlopen(request, timeout=1) as response:
        outcome = f"http:{response.status}:{response.read().decode()}"
except (TimeoutError, socket.timeout):
    outcome = "timeout"
except HTTPError as error:
    outcome = f"http:{error.code}:{error.read().decode()}"
except URLError as error:
    outcome = f"transport:{error.reason}"
except Exception as error:
    outcome = f"{type(error).__name__}:{error}"

with sqlite3.connect(db_path) as database:
    database.execute("CREATE TABLE request_outcome (outcome TEXT NOT NULL)")
    database.execute("INSERT INTO request_outcome VALUES (?)", (outcome,))
