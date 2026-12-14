#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Fail CI closed on the test datasets it loads from the public demo datasets bucket.
#
# The bucket is public and nothing in this repository controls what it serves. Tests that
# read it with s3://<bucket>/... would trust whatever answers under that name. This script
# checks the bucket against .github/ci-cache/demo-datasets.json, the one place the expected
# objects are pinned (key, size, SHA-256), and fails the job on any difference:
# a missing, extra, resized or modified object, an unpinned dataset, or a bucket that cannot
# be listed. It has no fallback: it never substitutes a cached or older copy.
#
#   verify_demo_datasets.py verify [--dataset tpch/nation ...] [--spicepod FILE ...] [--all-objects]
#       List the named datasets (all by default; --spicepod names the datasets a spicepod reads)
#       and compare every object's size and ETag with the manifest; download the objects the
#       tests read (read_suffix) and compare their SHA-256. --all-objects downloads every object.
#       Exit 1 on any mismatch, including an object under the prefix that is not pinned.
#   verify_demo_datasets.py lint
#       Offline. Check the manifest is well formed, that every reference in the repository to
#       a path under one of the manifest's scope prefixes is covered by a pinned dataset, and
#       that nothing names a retired bucket (one that is permanently empty).
#   verify_demo_datasets.py pin --accept-source [--dataset tpch/nation ...] [--suffix .parquet]
#                               [--note TEXT]
#       Rewrite the pins from what the endpoint serves now (DEMO_DATASETS_ENDPOINT, else the
#       manifest's). Refuses to pin a dataset whose Parquet row count differs from the
#       independently sourced expected_rows.
#
# DEMO_DATASETS_ENDPOINT overrides the manifest's endpoint (the script's own tests use it).

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import http.client
import json
import os
import re
import struct
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = ROOT / ".github" / "ci-cache" / "demo-datasets.json"
SHA256 = re.compile(r"[0-9a-f]{64}")
ETAG = re.compile(r"[0-9a-f]{32}(?:-[0-9]+)?")
# authoritative: taken from the manifest's bucket, where the demo datasets live.
PIN_SOURCES = {"authoritative", "unpinned"}
BUCKET_NAME = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
TRANSIENT_STATUS = {408, 429, 500, 502, 503, 504}
ATTEMPTS = 3
CHUNK = 1 << 20
# Files that name the bucket without reading it: the manifest, this script and its tests.
SELF = {
    ".github/ci-cache/demo-datasets.json",
    ".github/scripts/verify_demo_datasets.py",
    ".github/scripts/test_verify_demo_datasets.py",
}


class Failure(Exception):
    """One reason the bucket cannot be trusted. Printed as an error annotation."""


def fail(message: str) -> None:
    print(f"::error::{message}", flush=True)


def load_manifest(path: Path) -> dict:
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError) as err:
        raise SystemExit(f"::error::Cannot read the pinned demo datasets at {path}: {err}")


def lint_manifest(manifest: dict) -> list[str]:
    """Structure only: it needs no network. Unpinned datasets are reported by verify, not here."""
    errors = []
    if manifest.get("version") != 1:
        errors.append("version must be 1.")
    if not BUCKET_NAME.fullmatch(str(manifest.get("bucket", ""))):
        errors.append("bucket is not a bucket name.")
    retired = manifest.get("retired_buckets", [])
    if not isinstance(retired, list) or not all(BUCKET_NAME.fullmatch(str(b)) for b in retired):
        errors.append("retired_buckets must be a list of bucket names.")
    elif manifest.get("bucket") in retired:
        errors.append("bucket is also listed in retired_buckets.")
    scope = manifest.get("scope")
    if not isinstance(scope, list) or not scope or not all(isinstance(p, str) and p.endswith("/") and p != "/" for p in scope):
        errors.append("scope must list at least one prefix ending in '/'.")
        scope = []
    if not str(manifest.get("endpoint", "")).startswith("https://"):
        errors.append("endpoint must be an https:// URL.")
    datasets = manifest.get("datasets")
    if not isinstance(datasets, dict) or not datasets:
        errors.append("datasets must name at least one dataset.")
        return errors
    for name, dataset in datasets.items():
        where = f"datasets.{name}"
        prefix = dataset.get("prefix", "")
        if prefix != name + "/":
            errors.append(f"{where}.prefix must be '{name}/', got '{prefix}'.")
        if scope and not any(prefix.startswith(p) for p in scope):
            errors.append(f"{where} is outside every scope prefix, so lint would not hold references to it.")
        if dataset.get("pin_source") not in PIN_SOURCES:
            errors.append(f"{where}.pin_source must be one of {', '.join(sorted(PIN_SOURCES))}.")
        rows = dataset.get("expected_rows")
        if rows is not None and not (isinstance(rows, int) and rows > 0):
            errors.append(f"{where}.expected_rows must be a positive integer or null.")
        objects = dataset.get("objects", [])
        if dataset.get("pin_source") != "unpinned" and not objects:
            errors.append(f"{where} is marked pinned but lists no objects.")
        if dataset.get("pin_source") == "unpinned" and objects:
            errors.append(f"{where} lists objects but is marked unpinned.")
        suffix = dataset.get("read_suffix")
        if suffix is not None and not (isinstance(suffix, str) and suffix.startswith(".")):
            errors.append(f"{where}.read_suffix must be a file extension such as '.parquet'.")
        keys = [obj.get("key") for obj in objects]
        if len(set(keys)) != len(keys):
            errors.append(f"{where} lists an object twice.")
        for obj in objects:
            key = obj.get("key", "")
            if not key.startswith(prefix) or key == prefix:
                errors.append(f"{where}: key '{key}' is not an object under '{prefix}'.")
            if not isinstance(obj.get("size"), int) or obj["size"] < 0:
                errors.append(f"{where}: '{key}' has no whole-number size.")
            if not SHA256.fullmatch(str(obj.get("sha256", ""))):
                errors.append(f"{where}: '{key}' sha256 is not a lowercase hex SHA-256.")
            if "etag" in obj and not ETAG.fullmatch(str(obj["etag"])):
                errors.append(f"{where}: '{key}' etag is not an S3 ETag.")
            if isinstance(suffix, str) and not str(key).endswith(suffix) and "etag" not in obj:
                errors.append(
                    f"{where}: '{key}' is not downloaded on each run (read_suffix is '{suffix}'), so it needs an etag."
                )
    return errors


def reference_pattern(manifest: dict) -> re.Pattern:
    """A URL into the pinned bucket: s3://, s3a://, or the virtual-host or path style https:// forms."""
    bucket = re.escape(manifest["bucket"])
    aws = r"s3[.a-z0-9-]*\.amazonaws\.com"
    return re.compile(
        rf"(?:s3a?://{bucket}|https?://{bucket}\.{aws}|https?://{aws}/{bucket})/([^\s\"'<>)\]#`]*)"
    )


def retired_pattern(manifest: dict) -> re.Pattern | None:
    """Any mention of a retired bucket's name, as a URL host, URL path or plain text."""
    retired = manifest.get("retired_buckets", [])
    if not retired:
        return None
    names = "|".join(re.escape(b) for b in retired)
    return re.compile(rf"(?<![A-Za-z0-9.-])(?:{names})(?![A-Za-z0-9-])")


def in_scope(manifest: dict, path: str) -> bool:
    """Whether a path under the bucket falls under a prefix the manifest is responsible for.

    A format string counts when its fixed part could reach a scope prefix (tpch/{name}/ does,
    and so does one with no fixed part at all): lint cannot tell what it reads, so it must
    resolve to pinned datasets or fail.
    """
    if "{" in path:
        fixed = path.split("{", 1)[0]
        return any(p.startswith(fixed) or fixed.startswith(p) for p in manifest["scope"])
    return any((path + "/").startswith(p) for p in manifest["scope"])


def resolve_reference(manifest: dict, path: str) -> list[str]:
    """The datasets a path under the bucket reads, or [] when no pinned dataset covers it."""
    datasets = manifest["datasets"]
    if "{" in path:
        # A format string such as tpch/{name}/: every dataset below the fixed part.
        fixed = path.split("{", 1)[0]
        return [n for n, d in datasets.items() if d["prefix"].startswith(fixed)] if fixed else []
    # tpch/nation, tpch/nation/ and tpch/nation/nation.parquet all read the dataset tpch/nation.
    return [n for n, d in datasets.items() if (path + "/").startswith(d["prefix"])]


def tracked_files() -> list[Path]:
    out = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", "-z"], capture_output=True, check=True
    ).stdout.decode()
    return [ROOT / name for name in out.split("\0") if name]


def lint_references(manifest: dict) -> list[str]:
    errors = []
    retired = retired_pattern(manifest)
    for path in tracked_files():
        rel = path.relative_to(ROOT).as_posix()
        # Release notes record what shipped; they are not read by a test.
        if rel.startswith("docs/release_notes/") or rel in SELF:
            continue
        try:
            text = path.read_text()
        except (OSError, UnicodeDecodeError):
            continue
        for match in retired.finditer(text) if retired else ():
            line = text.count("\n", 0, match.start()) + 1
            errors.append(
                f"{rel}:{line} names {match.group(0)}, a retired bucket that is permanently empty. "
                f"Read s3://{manifest['bucket']}/ instead, through a dataset pinned in "
                ".github/ci-cache/demo-datasets.json."
            )
        for match in reference_pattern(manifest).finditer(text):
            if in_scope(manifest, match.group(1)) and not resolve_reference(manifest, match.group(1)):
                line = text.count("\n", 0, match.start()) + 1
                errors.append(
                    f"{rel}:{line} reads {match.group(0)}, which no dataset "
                    "in .github/ci-cache/demo-datasets.json pins. Add it with the pin command, or CI "
                    "would load it unverified."
                )
    return errors


def spicepod_datasets(manifest: dict, spicepod: Path) -> list[str]:
    text = spicepod.read_text()
    # This reads the file's text, not the configuration spiced resolves from it. Refuse what it
    # cannot see through, rather than report a Spicepod that reads the bucket as one that does not.
    # Any spelling of the key counts (block or flow mapping, quoted or not): a false alarm costs a
    # failed job and a look, a miss reads the bucket unverified.
    if re.search(r"""(?<![\w-])["']?(?:ref|dependencies)["']?\s*:""", text):
        raise Failure(f"{spicepod} uses ref or dependencies, which this check cannot follow to the datasets they add.")
    retired = retired_pattern(manifest)
    if retired and (match := retired.search(text)):
        raise Failure(f"{spicepod} names {match.group(0)}, a retired bucket that is permanently empty.")
    pattern = reference_pattern(manifest)
    found_urls = len(pattern.findall(text))
    if text.count(manifest["bucket"]) > found_urls:
        raise Failure(
            f"{spicepod} names the bucket {manifest['bucket']} in a form this check cannot resolve to a pinned "
            "dataset, so it cannot say what the Spicepod reads."
        )
    names = []
    for match in pattern.finditer(text):
        if not in_scope(manifest, match.group(1)):
            print(f"{spicepod} reads {match.group(0)}, outside the pinned prefixes ({', '.join(manifest['scope'])}); not verified.")
            continue
        found = resolve_reference(manifest, match.group(1))
        if not found:
            raise Failure(
                f"{spicepod} reads {match.group(0)}, which no dataset in "
                f"{MANIFEST.relative_to(ROOT)} pins."
            )
        names += found
    return sorted(set(names))


def endpoint(manifest: dict) -> str:
    return os.environ.get("DEMO_DATASETS_ENDPOINT") or manifest["endpoint"]


def get(url: str):
    """Open url, retrying only what a retry can fix: a network error or a 408/429/5xx answer."""
    last = None
    for attempt in range(ATTEMPTS):
        try:
            return urllib.request.urlopen(url, timeout=60)
        except urllib.error.HTTPError as err:
            if err.code not in TRANSIENT_STATUS:
                body = err.read(300).decode("utf-8", "replace").strip()
                raise Failure(f"GET {url} answered HTTP {err.code}: {body}")
            last = f"HTTP {err.code}"
        except (urllib.error.URLError, TimeoutError, ConnectionError) as err:
            last = str(err)
        time.sleep(2 ** attempt)
    raise Failure(f"GET {url} failed {ATTEMPTS} times, last error: {last}")


def list_objects(base: str, prefix: str) -> dict[str, tuple[int, str]]:
    """Every object under prefix, as key: (size, ETag without quotes)."""
    found: dict[str, tuple[int, str]] = {}
    token = None
    while True:
        query = {"list-type": "2", "prefix": prefix}
        if token:
            query["continuation-token"] = token
        with get(f"{base}/?{urllib.parse.urlencode(query)}") as response:
            root = ET.fromstring(response.read())
        if not root.tag.endswith("ListBucketResult"):
            raise Failure(f"Listing {prefix} did not return a ListBucketResult (got <{root.tag}>).")
        ns = root.tag[: root.tag.index("}") + 1] if root.tag.startswith("{") else ""
        for contents in root.findall(f"{ns}Contents"):
            key, size = contents.findtext(f"{ns}Key", ""), int(contents.findtext(f"{ns}Size", "-1"))
            # A folder placeholder made by the console holds no bytes and no test can read it.
            if not (key.endswith("/") and size == 0):
                found[key] = (size, contents.findtext(f"{ns}ETag", "").strip('"'))
        if root.findtext(f"{ns}IsTruncated") != "true":
            return found
        token = root.findtext(f"{ns}NextContinuationToken")
        if not token:
            raise Failure(f"Listing {prefix} is truncated but gave no continuation token.")


def hash_object(base: str, key: str, expected_size: int, sink=None) -> tuple[int, str]:
    """Download key, stop at one byte past the pinned size, and return (size, sha256)."""
    digest = hashlib.sha256()
    total = 0
    with get(f"{base}/{urllib.parse.quote(key)}") as response:
        while chunk := response.read(CHUNK):
            total += len(chunk)
            if total > expected_size:
                return total, "(stopped: larger than pinned)"
            digest.update(chunk)
            if sink:
                sink.write(chunk)
    return total, digest.hexdigest()


def verify_dataset(base: str, name: str, dataset: dict, all_objects: bool = False) -> list[str]:
    errors = []
    pinned = {obj["key"]: obj for obj in dataset.get("objects", [])}
    if dataset["pin_source"] == "unpinned" or not pinned:
        return [
            f"{name} is not pinned in {MANIFEST.relative_to(ROOT)}, so its content cannot be verified. "
            "Pin it with the pin command (see .github/ci-cache/README.md)."
        ]
    try:
        listed = list_objects(base, dataset["prefix"])
    except Failure as err:
        return [f"{name}: {err}"]
    for key in sorted(set(listed) - set(pinned)):
        errors.append(f"{name}: the bucket serves {key}, which is not pinned; the test would load it.")
    for key in sorted(set(pinned) - set(listed)):
        errors.append(f"{name}: pinned object {key} is missing from the bucket.")
    for key in sorted(set(pinned) & set(listed)):
        size, etag = listed[key]
        if size != pinned[key]["size"]:
            errors.append(f"{name}: {key} is {size} bytes, pinned {pinned[key]['size']}.")
        elif "etag" in pinned[key] and etag != pinned[key]["etag"]:
            errors.append(f"{name}: {key} has ETag {etag}, pinned {pinned[key]['etag']}. The bucket serves a different object.")
    if errors:
        return errors
    # Download what the tests read; the rest was matched on size and ETag above.
    suffix = dataset.get("read_suffix")
    to_hash = [o for o in pinned.values() if all_objects or not suffix or o["key"].endswith(suffix)]

    def check(obj: dict) -> str | None:
        for attempt in range(ATTEMPTS):
            try:
                size, sha = hash_object(base, obj["key"], obj["size"])
                if size < obj["size"] and attempt < ATTEMPTS - 1:
                    time.sleep(2**attempt)  # a body that ended early may be a dropped connection
                    continue
                break
            except Failure as err:
                return f"{name}: {err}"
            except (OSError, http.client.HTTPException) as err:
                # The connection broke part way through the body; the status line was fine.
                if attempt == ATTEMPTS - 1:
                    return f"{name}: downloading {obj['key']} failed {ATTEMPTS} times, last error: {err}"
                time.sleep(2**attempt)
        if size != obj["size"]:
            return f"{name}: {obj['key']} downloaded {size} bytes, pinned {obj['size']}."
        if sha != obj["sha256"]:
            return (
                f"{name}: {obj['key']} has sha256 {sha}, pinned {obj['sha256']}. "
                "The bucket serves different bytes than were pinned."
            )
        return None

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        errors += [e for e in pool.map(check, to_hash) if e]
    return errors


def command_verify(args) -> int:
    manifest = load_manifest(MANIFEST)
    problems = lint_manifest(manifest)
    if problems:
        for problem in problems:
            fail(f"demo-datasets.json: {problem}")
        return 1
    names = list(args.dataset)
    try:
        for spicepod in args.spicepod:
            names += spicepod_datasets(manifest, Path(spicepod))
    except Failure as err:
        fail(str(err))
        return 1
    if not names and not args.spicepod:
        names = sorted(manifest["datasets"])
    names = sorted(set(names))
    if not names:
        print("The spicepod(s) read nothing from the bucket; nothing to verify.")
        return 0
    unknown = [n for n in names if n not in manifest["datasets"]]
    if unknown:
        fail(f"No pinned dataset named {', '.join(unknown)}. Known: {', '.join(sorted(manifest['datasets']))}.")
        return 1
    base = endpoint(manifest).rstrip("/")
    errors = []
    for name in names:
        found = verify_dataset(base, name, manifest["datasets"][name], args.all_objects)
        errors += found
        objects = manifest["datasets"][name].get("objects", [])
        suffix = manifest["datasets"][name].get("read_suffix")
        hashed = [o for o in objects if args.all_objects or not suffix or o["key"].endswith(suffix)]
        print(
            f"{name}: {'FAILED' if found else 'verified'} ({len(objects)} objects, {sum(o['size'] for o in objects)} bytes "
            f"pinned; {len(hashed)} objects, {sum(o['size'] for o in hashed)} bytes downloaded and hashed)",
            flush=True,
        )
    for error in errors:
        fail(error)
    if errors:
        print(
            f"::error::{len(errors)} problem(s) with s3://{manifest['bucket']}. The test datasets are not "
            "what was pinned, so no test may read them. Nothing fell back to another copy.",
            flush=True,
        )
        return 1
    print(f"All {len(names)} dataset(s) match their pins.")
    return 0


def command_lint(args) -> int:
    manifest = load_manifest(MANIFEST)
    errors = lint_manifest(manifest)
    if not errors:
        errors = lint_references(manifest)
    for error in errors:
        fail(error)
    if not errors:
        print(
            f"demo-datasets.json is well formed, every reference under {', '.join(manifest['scope'])} in "
            f"s3://{manifest['bucket']} is pinned, and nothing names a retired bucket."
        )
    return 1 if errors else 0


def parquet_rows(path: Path) -> int:
    """num_rows from the Parquet footer (Thrift compact protocol), without a Parquet library."""
    data = path.read_bytes()
    if data[:4] != b"PAR1" or data[-4:] != b"PAR1":
        raise Failure(f"{path.name} is not a Parquet file (no PAR1 magic).")
    (length,) = struct.unpack("<I", data[-8:-4])
    footer, pos = data[-8 - length : -8], 0

    def varint() -> int:
        nonlocal pos
        shift = value = 0
        while True:
            byte = footer[pos]
            pos += 1
            value |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return value
            shift += 7

    def skip(kind: int) -> None:
        nonlocal pos
        if kind in (1, 2):
            return
        if kind == 3:
            pos += 1
        elif kind in (4, 5, 6):
            varint()
        elif kind == 7:
            pos += 8
        elif kind == 8:
            length = varint()
            pos += length
        elif kind in (9, 10):
            head = footer[pos]
            pos += 1
            size = head >> 4 if head >> 4 != 15 else varint()
            for _ in range(size):
                skip(head & 0x0F if head & 0x0F not in (1, 2) else 3)
        elif kind == 11:
            size = varint()
            if size:
                kv = footer[pos]
                pos += 1
                for _ in range(size):
                    skip(kv >> 4)
                    skip(kv & 0x0F)
        elif kind == 12:
            skip_struct()
        else:
            raise Failure("Unreadable Parquet footer.")

    def skip_struct() -> None:
        nonlocal pos
        while footer[pos] != 0:
            head = footer[pos]
            pos += 1
            if not head >> 4:
                varint()
            skip(head & 0x0F)
        pos += 1

    field = 0
    while footer[pos] != 0:
        head = footer[pos]
        pos += 1
        delta, kind = head >> 4, head & 0x0F
        if delta:
            field += delta
        else:
            raw = varint()
            field = (raw >> 1) ^ -(raw & 1)
        if field == 3 and kind == 6:
            raw = varint()
            return (raw >> 1) ^ -(raw & 1)
        skip(kind)
    raise Failure("The Parquet footer has no num_rows.")


def command_pin(args) -> int:
    if not args.accept_source:
        fail(
            "Refusing to pin: this rewrites the manifest from whatever the endpoint serves now. Pass "
            "--accept-source once you have decided that what it serves is what the tests should read."
        )
        return 2
    manifest = load_manifest(MANIFEST)
    base = endpoint(manifest).rstrip("/")
    names = sorted(set(args.dataset)) or sorted(manifest["datasets"])
    for name in names:
        dataset = manifest["datasets"][name]
        listed = {k: v for k, v in list_objects(base, dataset["prefix"]).items() if k.endswith(args.suffix)}
        if not listed:
            fail(f"{name}: the bucket lists no objects under {dataset['prefix']}.")
            return 1
        objects, rows = [], 0
        for key in sorted(listed):
            with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:
                size, sha = hash_object(base, key, listed[key][0], tmp)
                tmp.flush()
                if key.endswith(".parquet"):
                    rows += parquet_rows(Path(tmp.name))
            obj = {"key": key, "size": size, "sha256": sha}
            if listed[key][1]:
                obj["etag"] = listed[key][1]
            objects.append(obj)
        expected = dataset.get("expected_rows")
        if expected is not None and rows != expected:
            fail(
                f"{name}: the bucket's Parquet files hold {rows} rows, but the independent source says "
                f"{expected}. Not pinning."
            )
            return 1
        dataset["objects"] = objects
        dataset["pin_source"] = "authoritative"
        dataset["pinned_rows"] = rows
        if args.note:
            dataset["pin_note"] = args.note
        print(f"{name}: pinned {len(objects)} object(s), {rows} rows.")
    MANIFEST.write_text(json.dumps(manifest, indent=2) + "\n")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("verify", "pin"):
        p = sub.add_parser(name)
        p.add_argument("--dataset", action="append", default=[], metavar="NAME")
        if name == "verify":
            p.add_argument("--spicepod", action="append", default=[], metavar="FILE")
            p.add_argument("--all-objects", action="store_true", help="download and hash every object, not only read_suffix")
        else:
            p.add_argument("--accept-source", action="store_true")
            p.add_argument("--suffix", default="", help="pin only objects whose key ends with this, such as .parquet")
            p.add_argument("--note", default="", help="where the pin came from, recorded as pin_note")
    sub.add_parser("lint")
    args = parser.parse_args()
    return {"verify": command_verify, "lint": command_lint, "pin": command_pin}[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
