#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
"""Tests for verify_demo_datasets.py, run against a local server that stands in for the bucket.

Each test copies the script and a manifest into a temporary git repository, serves objects
from memory over HTTP, and runs the script as CI does.
"""

import hashlib
import http.server
import importlib.util
import json
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / ".github" / "scripts" / "verify_demo_datasets.py"


def parquet(rows: int) -> bytes:
    """A Parquet file with only a footer: version, one schema element, num_rows, no row groups."""
    zigzag = rows << 1
    varint = bytearray()
    while zigzag > 0x7F:
        varint.append((zigzag & 0x7F) | 0x80)
        zigzag >>= 7
    varint.append(zigzag)
    footer = b"\x15\x02" + b"\x19\x1c" + b"\x48\x0cschema_field\x00" + b"\x16" + bytes(varint) + b"\x19\x0c" + b"\x00"
    return b"PAR1" + footer + len(footer).to_bytes(4, "little") + b"PAR1"


class Bucket(http.server.BaseHTTPRequestHandler):
    objects: dict = {}
    page = 2
    cut: set = set()

    def log_message(self, *args):
        pass

    def do_GET(self):
        url = urllib.parse.urlparse(self.path)
        query = urllib.parse.parse_qs(url.query)
        if url.path == "/":
            prefix = query.get("prefix", [""])[0]
            keys = sorted(k for k in self.objects if k.startswith(prefix))
            start = int(query.get("continuation-token", ["0"])[0])
            page = keys[start : start + self.page]
            more = start + self.page < len(keys)
            body = "<ListBucketResult xmlns='http://s3.amazonaws.com/doc/2006-03-01/'>"
            body += f"<IsTruncated>{str(more).lower()}</IsTruncated>"
            if more:
                body += f"<NextContinuationToken>{start + self.page}</NextContinuationToken>"
            for key in page:
                etag = hashlib.md5(self.objects[key]).hexdigest()
                body += f"<Contents><Key>{key}</Key><ETag>&quot;{etag}&quot;</ETag><Size>{len(self.objects[key])}</Size></Contents>"
            body += "</ListBucketResult>"
            self.reply(200, body.encode())
        elif urllib.parse.unquote(url.path[1:]) in self.objects:
            body = self.objects[urllib.parse.unquote(url.path[1:])]
            if urllib.parse.unquote(url.path[1:]) in self.cut:
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body[: len(body) // 2])
                self.wfile.flush()
                self.close_connection = True
                return
            self.reply(200, body)
        else:
            self.reply(404, b"<Error><Code>NoSuchKey</Code></Error>")

    def reply(self, status, body):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class VerifyDemoDatasetsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        (self.tmp / ".github/scripts").mkdir(parents=True)
        (self.tmp / ".github/ci-cache").mkdir(parents=True)
        shutil.copy(SCRIPT, self.tmp / ".github/scripts/verify_demo_datasets.py")
        self.good = {
            "tpch/nation/part-0.parquet": parquet(10),
            "tpch/nation/part-1.parquet": parquet(15),
            "tpch/nation/part-2.parquet": parquet(3),
            "taxi_trips/a.parquet": parquet(7),
        }
        Bucket.objects = dict(self.good)
        Bucket.cut = set()
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Bucket)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.manifest = {
            "version": 1,
            "bucket": "demo-bucket",
            "endpoint": "https://demo-bucket.s3.amazonaws.com",
            "retired_buckets": ["spiceai-demo-datasets"],
            "scope": ["taxi_trips/", "tpch/"],
            "datasets": {
                "tpch/nation": self.dataset("tpch/nation", 28, "authoritative"),
                "taxi_trips": self.dataset("taxi_trips", None, "authoritative"),
            },
        }
        self.write_manifest()

    def dataset(self, name, rows, source):
        keys = sorted(k for k in self.good if k.startswith(name + "/"))
        return {
            "prefix": name + "/",
            "expected_rows": rows,
            "pin_source": source,
            "objects": [{"key": k, "size": len(self.good[k]), "sha256": sha(self.good[k])} for k in keys],
        }

    def write_manifest(self):
        (self.tmp / ".github/ci-cache/demo-datasets.json").write_text(json.dumps(self.manifest))

    def run_script(self, *args, files=None):
        subprocess.run(["git", "init", "-q"], cwd=self.tmp, check=True)
        for name, text in (files or {}).items():
            (self.tmp / name).parent.mkdir(parents=True, exist_ok=True)
            (self.tmp / name).write_text(text)
        subprocess.run(["git", "add", "-A"], cwd=self.tmp, check=True)
        env = {"PATH": "/usr/bin:/bin:/usr/local/bin", "DEMO_DATASETS_ENDPOINT": f"http://127.0.0.1:{self.server.server_port}"}
        return subprocess.run(
            [sys.executable, str(self.tmp / ".github/scripts/verify_demo_datasets.py"), *args],
            capture_output=True, text=True, check=False, env=env,
        )

    def test_matching_bucket_passes_across_listing_pages(self):
        result = self.run_script("verify")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("All 2 dataset(s) match their pins.", result.stdout)

    def test_modified_object_of_the_same_size_fails_with_both_hashes(self):
        key = "tpch/nation/part-0.parquet"
        Bucket.objects[key] = b"X" + self.good[key][1:]
        result = self.run_script("verify", "--dataset", "tpch/nation")
        self.assertEqual(result.returncode, 1)
        self.assertIn(f"{key} has sha256 {sha(Bucket.objects[key])}, pinned {sha(self.good[key])}", result.stdout)
        self.assertIn("Nothing fell back to another copy.", result.stdout)

    def test_truncated_object_fails_on_size(self):
        key = "tpch/nation/part-1.parquet"
        Bucket.objects[key] = self.good[key][:-3]
        result = self.run_script("verify", "--dataset", "tpch/nation")
        self.assertEqual(result.returncode, 1)
        self.assertIn(f"{key} is {len(self.good[key]) - 3} bytes, pinned {len(self.good[key])}", result.stdout)

    def test_extra_object_under_a_pinned_prefix_fails(self):
        Bucket.objects["tpch/nation/extra.parquet"] = parquet(1)
        result = self.run_script("verify", "--dataset", "tpch/nation")
        self.assertEqual(result.returncode, 1)
        self.assertIn("the bucket serves tpch/nation/extra.parquet, which is not pinned", result.stdout)

    def test_a_body_that_ends_early_fails_after_retries(self):
        Bucket.cut = {"tpch/nation/part-0.parquet"}
        result = self.run_script("verify", "--dataset", "tpch/nation")
        self.assertEqual(result.returncode, 1)
        self.assertIn("tpch/nation/part-0.parquet downloaded", result.stdout)
        self.assertIn("bytes, pinned", result.stdout)

    def test_missing_object_fails(self):
        del Bucket.objects["tpch/nation/part-2.parquet"]
        result = self.run_script("verify", "--dataset", "tpch/nation")
        self.assertEqual(result.returncode, 1)
        self.assertIn("pinned object tpch/nation/part-2.parquet is missing", result.stdout)

    def test_missing_bucket_fails_and_does_not_pass(self):
        Bucket.objects = {}
        result = self.run_script("verify", "--dataset", "taxi_trips")
        self.assertEqual(result.returncode, 1)
        self.assertIn("pinned object taxi_trips/a.parquet is missing", result.stdout)

    def test_unpinned_dataset_fails_closed(self):
        self.manifest["datasets"]["tpch/nation"].update(pin_source="unpinned", objects=[])
        self.write_manifest()
        result = self.run_script("verify", "--dataset", "tpch/nation")
        self.assertEqual(result.returncode, 1)
        self.assertIn("tpch/nation is not pinned", result.stdout)

    def test_only_the_named_datasets_are_checked(self):
        Bucket.objects["tpch/nation/part-0.parquet"] = b"tampered"
        result = self.run_script("verify", "--dataset", "taxi_trips")
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_spicepod_selects_the_datasets_it_reads(self):
        Bucket.objects["tpch/nation/part-0.parquet"] = b"tampered"
        pod = "datasets:\n  - from: s3://demo-bucket/taxi_trips/\n"
        (self.tmp / "pod.yaml").write_text(pod)
        result = self.run_script("verify", "--spicepod", str(self.tmp / "pod.yaml"))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("taxi_trips: verified", result.stdout)
        self.assertNotIn("tpch/nation", result.stdout)

    def test_spicepod_reading_nothing_from_the_bucket_verifies_nothing(self):
        Bucket.objects = {}
        (self.tmp / "pod.yaml").write_text("datasets:\n  - from: s3://other-bucket/x/\n")
        result = self.run_script("verify", "--spicepod", str(self.tmp / "pod.yaml"))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("nothing to verify", result.stdout)

    def test_spicepod_reading_the_bucket_by_https_resolves_to_its_dataset(self):
        Bucket.objects["tpch/nation/part-0.parquet"] = b"tampered"
        pod = "from: https://demo-bucket.s3.us-west-2.amazonaws.com/tpch/nation/\n"
        (self.tmp / "pod.yaml").write_text(pod)
        result = self.run_script("verify", "--spicepod", str(self.tmp / "pod.yaml"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("tpch/nation: FAILED", result.stdout)

    def test_spicepod_naming_the_bucket_in_an_unreadable_form_fails(self):
        (self.tmp / "pod.yaml").write_text("from: s3://demo-bucket\n")
        result = self.run_script("verify", "--spicepod", str(self.tmp / "pod.yaml"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("in a form this check cannot resolve", result.stdout)

    def test_spicepod_with_ref_or_dependencies_fails_rather_than_reading_nothing(self):
        (self.tmp / "pod.yaml").write_text("dependencies:\n  - other/pod\n")
        result = self.run_script("verify", "--spicepod", str(self.tmp / "pod.yaml"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("uses ref or dependencies", result.stdout)

    def test_spicepod_ref_in_flow_or_quoted_form_also_fails(self):
        for text in ("datasets:\n  - {ref: datasets/taxi}\n", "'dependencies': [a]\n", '"ref": x\n'):
            (self.tmp / "pod.yaml").write_text(text)
            result = self.run_script("verify", "--spicepod", str(self.tmp / "pod.yaml"))
            self.assertEqual(result.returncode, 1, text)
            self.assertIn("uses ref or dependencies", result.stdout)

    def test_lint_covers_https_references(self):
        files = {"crates/t.rs": "\"https://demo-bucket.s3.amazonaws.com/tpch/orders/\" \"https://s3.us-west-2.amazonaws.com/demo-bucket/tpch/nation/\""}
        result = self.run_script("lint", files=files)
        self.assertEqual(result.returncode, 1)
        self.assertIn("reads https://demo-bucket.s3.amazonaws.com/tpch/orders/", result.stdout)
        self.assertNotIn("tpch/nation", result.stdout)

    def test_spicepod_reading_an_unpinned_path_fails(self):
        (self.tmp / "pod.yaml").write_text("from: s3://demo-bucket/tpch/orders/\n")
        result = self.run_script("verify", "--spicepod", str(self.tmp / "pod.yaml"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("which no dataset", result.stdout)

    def test_lint_fails_on_an_uncovered_reference_and_names_the_line(self):
        files = {"crates/t.rs": "let a = 1;\nlet b = \"s3://demo-bucket/tpch/orders/\";\n"}
        result = self.run_script("lint", files=files)
        self.assertEqual(result.returncode, 1)
        self.assertIn("crates/t.rs:2 reads s3://demo-bucket/tpch/orders/", result.stdout)

    def test_lint_accepts_covered_and_formatted_references(self):
        files = {"crates/t.rs": "\"s3://demo-bucket/tpch/nation/\" format!(\"s3://demo-bucket/tpch/{name}/\") \"s3://demo-bucket/tpch/nation\" \"s3://demo-bucket/tpch/nation/part-0.parquet\""}
        result = self.run_script("lint", files=files)
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_lint_rejects_a_malformed_pin(self):
        self.manifest["datasets"]["tpch/nation"]["objects"][0]["sha256"] = "ABC"
        self.write_manifest()
        result = self.run_script("lint")
        self.assertEqual(result.returncode, 1)
        self.assertIn("not a lowercase hex SHA-256", result.stdout)

    def test_pin_refuses_without_the_accept_source_flag(self):
        result = self.run_script("pin")
        self.assertEqual(result.returncode, 2)
        self.assertIn("Refusing to pin", result.stdout)

    def test_pin_refuses_when_rows_disagree_with_the_independent_source(self):
        self.manifest["datasets"]["tpch/nation"]["expected_rows"] = 25
        self.write_manifest()
        result = self.run_script("pin", "--dataset", "tpch/nation", "--accept-source")
        self.assertEqual(result.returncode, 1)
        self.assertIn("hold 28 rows, but the independent source says 25. Not pinning.", result.stdout)

    def test_pin_writes_what_verify_then_accepts(self):
        self.manifest["datasets"]["tpch/nation"].update(pin_source="unpinned", objects=[])
        self.write_manifest()
        pinned = self.run_script("pin", "--dataset", "tpch/nation", "--accept-source")
        self.assertEqual(pinned.returncode, 0, pinned.stdout + pinned.stderr)
        written = json.loads((self.tmp / ".github/ci-cache/demo-datasets.json").read_text())
        self.assertEqual(written["datasets"]["tpch/nation"]["pin_source"], "authoritative")
        self.assertEqual(written["datasets"]["tpch/nation"]["pinned_rows"], 28)
        self.assertEqual(self.run_script("verify", "--dataset", "tpch/nation").returncode, 0)

    def test_zero_byte_folder_placeholders_are_ignored(self):
        Bucket.objects["tpch/nation/"] = b""
        result = self.run_script("verify", "--dataset", "tpch/nation")
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_verify_prints_no_warning(self):
        result = self.run_script("verify")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertNotIn("::warning::", result.stdout)

    def test_lint_fails_on_any_mention_of_a_retired_bucket(self):
        files = {
            "crates/t.rs": "let a = 1;\nlet b = \"s3://spiceai-demo-datasets/tpch/nation/\";\n",
            "test/pod.yaml": "from: https://spiceai-demo-datasets.s3.amazonaws.com/taxi_trips/2024/\n",
            "README.md": "The data used to live in spiceai-demo-datasets.\n",
        }
        result = self.run_script("lint", files=files)
        self.assertEqual(result.returncode, 1)
        self.assertIn("crates/t.rs:2 names spiceai-demo-datasets, a retired bucket that is permanently empty", result.stdout)
        self.assertIn("test/pod.yaml:1 names spiceai-demo-datasets", result.stdout)
        self.assertIn("README.md:1 names spiceai-demo-datasets", result.stdout)
        self.assertNotIn("well formed", result.stdout)

    def test_lint_retired_bucket_check_ignores_longer_names_and_release_notes(self):
        files = {
            "crates/t.rs": "\"s3://spiceai-demo-datasets-v2/x/\" \"s3://my.spiceai-demo-datasets/x/\"",
            "docs/release_notes/v1.md": "from: s3://spiceai-demo-datasets/taxi_trips/2024/\n",
        }
        result = self.run_script("lint", files=files)
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_spicepod_naming_a_retired_bucket_fails(self):
        (self.tmp / "pod.yaml").write_text("from: s3://spiceai-demo-datasets/tpch/nation/\n")
        result = self.run_script("verify", "--spicepod", str(self.tmp / "pod.yaml"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("a retired bucket that is permanently empty", result.stdout)

    def test_references_outside_the_scope_are_not_checked(self):
        files = {"crates/t.rs": "\"s3://demo-bucket/clickbench/hits.parquet\" \"s3://demo-bucket/taxi_trips_2024_partitioned/\""}
        self.assertEqual(self.run_script("lint", files=files).returncode, 0)
        Bucket.objects = {}
        (self.tmp / "pod.yaml").write_text("from: s3://demo-bucket/clickbench/hits.parquet\n")
        result = self.run_script("verify", "--spicepod", str(self.tmp / "pod.yaml"))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("outside the pinned prefixes (taxi_trips/, tpch/); not verified", result.stdout)

    def test_lint_rejects_a_retired_bucket_that_is_the_manifest_bucket_or_a_dataset_out_of_scope(self):
        self.manifest["retired_buckets"].append("demo-bucket")
        self.manifest["scope"] = ["tpch/"]
        self.write_manifest()
        result = self.run_script("lint")
        self.assertEqual(result.returncode, 1)
        self.assertIn("bucket is also listed in retired_buckets", result.stdout)
        self.assertIn("datasets.taxi_trips is outside every scope prefix", result.stdout)

    def test_pin_takes_only_the_suffix_and_records_where_it_came_from(self):
        self.manifest["datasets"]["tpch/nation"].update(pin_source="unpinned", objects=[])
        self.write_manifest()
        Bucket.objects["tpch/nation/part-0.csv"] = b"1,2,3"
        pinned = self.run_script(
            "pin", "--dataset", "tpch/nation", "--accept-source", "--suffix", ".parquet",
            "--note", "copy dated 2026-11-20",
        )
        self.assertEqual(pinned.returncode, 0, pinned.stdout + pinned.stderr)
        written = json.loads((self.tmp / ".github/ci-cache/demo-datasets.json").read_text())["datasets"]["tpch/nation"]
        self.assertEqual(written["pin_source"], "authoritative")
        self.assertEqual(written["pin_note"], "copy dated 2026-11-20")
        self.assertEqual(sorted(o["key"] for o in written["objects"]), sorted(k for k in self.good if k.startswith("tpch/nation/")))
        # The csv was left out of the pins, so a bucket that serves it fails verification.
        result = self.run_script("verify", "--dataset", "tpch/nation")
        self.assertEqual(result.returncode, 1)
        self.assertIn("the bucket serves tpch/nation/part-0.csv, which is not pinned", result.stdout)

    def test_references_follow_the_bucket_the_manifest_pins(self):
        self.manifest["bucket"] = "other-bucket"
        self.write_manifest()
        files = {"crates/t.rs": "\"s3://demo-bucket/tpch/orders/\" \"s3://other-bucket/tpch/orders/\""}
        result = self.run_script("lint", files=files)
        self.assertEqual(result.returncode, 1)
        self.assertIn("crates/t.rs:1 reads s3://other-bucket/tpch/orders/", result.stdout)
        self.assertNotIn("demo-bucket", result.stdout)

    def with_csv(self):
        """tpch/nation also serves a csv the tests do not read: pinned by size, sha256 and ETag."""
        csv = b"1,ALGERIA\n2,ARGENTINA\n"
        self.good["tpch/nation/nation.csv"] = csv
        Bucket.objects["tpch/nation/nation.csv"] = csv
        dataset = self.manifest["datasets"]["tpch/nation"]
        dataset["read_suffix"] = ".parquet"
        dataset["objects"].append(
            {"key": "tpch/nation/nation.csv", "size": len(csv), "sha256": sha(csv), "etag": hashlib.md5(csv).hexdigest()}
        )
        self.write_manifest()
        return csv

    def test_objects_outside_read_suffix_are_matched_on_etag_not_downloaded(self):
        self.with_csv()
        Bucket.cut = {"tpch/nation/nation.csv"}  # a download of it would end early and fail
        result = self.run_script("verify", "--dataset", "tpch/nation")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("4 objects", result.stdout)
        self.assertIn("3 objects", result.stdout)
        result = self.run_script("verify", "--dataset", "tpch/nation", "--all-objects")
        self.assertEqual(result.returncode, 1)
        self.assertIn("tpch/nation/nation.csv downloaded", result.stdout)

    def test_a_changed_object_outside_read_suffix_fails_on_etag(self):
        csv = self.with_csv()
        Bucket.objects["tpch/nation/nation.csv"] = b"X" + csv[1:]
        result = self.run_script("verify", "--dataset", "tpch/nation")
        self.assertEqual(result.returncode, 1)
        self.assertIn("tpch/nation/nation.csv has ETag", result.stdout)
        self.assertIn("The bucket serves a different object.", result.stdout)

    def test_an_unpinned_object_outside_read_suffix_still_fails(self):
        self.with_csv()
        Bucket.objects["tpch/nation/extra.csv"] = b"9,X\n"
        result = self.run_script("verify", "--dataset", "tpch/nation")
        self.assertEqual(result.returncode, 1)
        self.assertIn("the bucket serves tpch/nation/extra.csv, which is not pinned", result.stdout)

    def test_lint_requires_an_etag_for_objects_that_are_not_downloaded(self):
        self.with_csv()
        del self.manifest["datasets"]["tpch/nation"]["objects"][-1]["etag"]
        self.write_manifest()
        result = self.run_script("lint")
        self.assertEqual(result.returncode, 1)
        self.assertIn("'tpch/nation/nation.csv' is not downloaded on each run (read_suffix is '.parquet'), so it needs an etag", result.stdout)

    def test_pin_records_the_etag(self):
        self.manifest["datasets"]["tpch/nation"].update(pin_source="unpinned", objects=[])
        self.write_manifest()
        self.assertEqual(self.run_script("pin", "--dataset", "tpch/nation", "--accept-source").returncode, 0)
        written = json.loads((self.tmp / ".github/ci-cache/demo-datasets.json").read_text())["datasets"]["tpch/nation"]
        key = "tpch/nation/part-0.parquet"
        self.assertEqual(next(o for o in written["objects"] if o["key"] == key)["etag"], hashlib.md5(self.good[key]).hexdigest())

    def test_parquet_rows_reads_large_counts(self):
        spec = importlib.util.spec_from_file_location("verify_demo_datasets", SCRIPT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        path = self.tmp / "big.parquet"
        for rows in (1, 63, 64, 6001215, 2**40):
            path.write_bytes(parquet(rows))
            self.assertEqual(module.parquet_rows(path), rows)


if __name__ == "__main__":
    unittest.main()
