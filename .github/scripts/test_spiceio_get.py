#!/usr/bin/env python3
"""Exercise the pinned AWS CLI against a local S3 endpoint with interrupted downloads."""

import http.server
import os
import re
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("spiceio_get.sh")
# Cross the multipart threshold with distinct bytes in each part.
BODY = b"A" * (8 * 1024 * 1024) + b"B" * 1329


class SpiceIOTest(unittest.TestCase):
    def test_unsigned_download_recovers_from_transport_errors_only(self):
        for failure in ("truncated", "503", "403", "persistent"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                requests = []
                body = BODY if failure == "truncated" else BODY[:1024]

                class Handler(http.server.BaseHTTPRequestHandler):
                    def respond(self):
                        byte_range = self.headers.get("Range")
                        requests.append((self.command, self.path, self.headers.get("Authorization"), byte_range))
                        first_get = self.command == "GET" and len(requests) == 2
                        code = 200
                        part = body
                        if failure == "403":
                            code = 403
                        elif failure == "503" and first_get:
                            code = 503
                        elif byte_range:
                            match = re.fullmatch(r"bytes=(\d+)-(\d*)", byte_range)
                            start = int(match[1])
                            end = int(match[2]) if match[2] else len(body) - 1
                            code = 206
                            part = body[start:end + 1]
                        self.send_response(code)
                        if code == 206:
                            self.send_header("Content-Range", f"bytes {start}-{end}/{len(body)}")
                        self.send_header("Content-Length", str(len(part) if code < 300 else 0))
                        self.send_header("Last-Modified", "Tue, 29 Dec 2026 12:00:00 GMT")
                        self.send_header("ETag", '"test"')
                        self.end_headers()
                        if self.command == "GET" and code < 300:
                            cut = failure == "persistent" or (failure == "truncated" and first_get)
                            self.wfile.write(part[:7] if cut else part)

                    do_HEAD = do_GET = respond

                with http.server.HTTPServer(("127.0.0.1", 0), Handler) as server:
                    thread = threading.Thread(target=server.serve_forever, args=(0.05,))
                    thread.start()
                    try:
                        endpoint = f"http://127.0.0.1:{server.server_port}/"
                        dest = Path(tmp) / "archive"
                        dest.write_bytes(b"previous")
                        proxy = "http://127.0.0.1:1"
                        env = dict(os.environ, HTTP_PROXY=proxy, http_proxy=proxy, NO_PROXY="", no_proxy="",
                                   AWS_ACCESS_KEY_ID="unused", AWS_SECRET_ACCESS_KEY="unused")
                        result = subprocess.run(
                            ["bash", str(SCRIPT), endpoint, "s3://build/run/archive", str(dest)],
                            capture_output=True, text=True, timeout=45, env=env,
                        )
                    finally:
                        server.shutdown()
                        thread.join()
                failed = failure in ("403", "persistent")
                self.assertEqual(result.returncode, 1 if failed else 0, result.stdout + result.stderr)
                self.assertEqual(dest.read_bytes(), b"previous" if failed else body)
                gets = {"truncated": 3, "503": 2, "403": 0, "persistent": 4}[failure]
                self.assertEqual([r[:3] for r in requests],
                                 [(method, "/build/run/archive", None) for method in ["HEAD"] + ["GET"] * gets])
                if failure == "truncated":
                    ranges = [r[3] for r in requests[1:]]
                    self.assertEqual(set(ranges), {"bytes=0-8388607", f"bytes=8388608-{len(body) - 1}"})
                    self.assertEqual(ranges.count(ranges[0]), 2)


if __name__ == "__main__":
    unittest.main()
