"""Record whether a log export is acknowledged while UPDATE holds admission."""

import json
import socket
import sqlite3
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


db_path, port = sys.argv[1:3]
payload = {
    "resourceLogs": [
        {
            "scopeLogs": [
                {
                    "logRecords": [
                        {
                            "timeUnixNano": str(time.time_ns()),
                            "body": {"stringValue": "log/gate/1/0"},
                        }
                    ]
                }
            ]
        }
    ]
}
request = Request(
    f"http://127.0.0.1:{port}/v1/logs",
    data=json.dumps(payload).encode(),
    headers={"Content-Type": "application/json"},
    method="POST",
)


def http_outcome(response, status):
    try:
        return f"http:{status}:{response.read().decode()}"
    except (TimeoutError, socket.timeout):
        return f"http:{status}:body-timeout"


try:
    with urlopen(request, timeout=1) as response:
        outcome = http_outcome(response, response.status)
except (TimeoutError, socket.timeout):
    outcome = "timeout"
except HTTPError as error:
    outcome = http_outcome(error, error.code)
except URLError as error:
    outcome = f"transport:{error.reason}"
except Exception as error:
    outcome = f"{type(error).__name__}:{error}"

with sqlite3.connect(db_path) as database:
    database.execute("CREATE TABLE gate_probe (outcome TEXT NOT NULL)")
    database.execute("INSERT INTO gate_probe VALUES (?)", (outcome,))
