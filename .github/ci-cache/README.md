# CI download cache

CI jobs on the self-hosted pools download the same files many times a day: the Rust
toolchain on every fresh runner pod, and release binaries such as cargo-deny. Each of
those downloads can fail for reasons that have nothing to do with the change under test.
`.github/scripts/cached_fetch.sh` fetches a file whose SHA-256 is pinned here, trying in
order:

1. `CI_CACHE_DIR`, a directory on the runner's host that outlives the job. Used on the
   self-hosted Macs, which keep their disks between jobs.
2. `CI_CACHE_URL`, the `ci-cache` bucket of the CI object store, read anonymously over
   HTTP at `<CI_CACHE_URL>/sha256/<sha256>`. Two attempts (one retry); a 404 is a miss
   and is not retried. Only runners inside the cluster reach it, and no credentials are
   needed.
3. The file's source, such as a GitHub release or static.rust-lang.org. Four attempts
   (three retries), retrying only network errors and 408, 429 and 5xx answers.

Every copy, from any tier, is checked against its pin before it is used. A cached copy
with the wrong bytes is a miss, so a damaged or tampered entry costs a download from the
source and nothing more. A source copy with the wrong bytes fails the job, because the pin
and the source disagree.

## What is pinned

`pins.json` holds:

- **`rust`**: the SHA-256 of the channel manifest of each toolchain `rust-toolchain.toml`
  uses. The manifest pins every component's hash in turn, so one pin covers the
  toolchain. `.github/scripts/rust_dist_mirror.py` fetches the manifest and the
  `components` for a host and lays them out as a local mirror. `setup-rust` installs from
  that mirror with `RUSTUP_DIST_SERVER=file://…`, and rustup checks each component's hash
  again. If the mirror cannot be built, `setup-rust` installs from static.rust-lang.org as
  before.
- **`cargo-deny`**: the release archive for each target, installed by the
  `install-cargo-deny` action.
- **`sccache`**: the Linux release archive, installed by the `setup-sccache` action.
- **`pdfium`**: the PDFium archive that the build script of `liteparse-pdfium-sys`
  downloads, for each Linux target. The `setup-pdfium` action unpacks it into that build
  script's cache directory, so the build does not download it. The build script names its
  release in its source (`PDFIUM_RELEASE_TAG` in `build.rs`), so `crate_version` records
  the crate version the pin was taken from. When `Cargo.lock` holds another version, the
  action warns and leaves the download to the build script; move `tag`, `crate_version`
  and the hashes together, taking each hash from the asset's digest on the release.
- **`wal-e2e-stores`**: the servers `test/object_store_occ/ci_store.sh` runs on the
  self-hosted Macs for the WAL E2E workflow: the RustFS release binary, and the Go
  toolchain that builds MinIO, which publishes no binary. The MinIO build itself is kept
  on each Mac, named by its commit and Go version.

## How the cache is filled

By the jobs that use it. When the bucket answers that it lacks a file (404) or holds the
wrong bytes, the job downloads the file from its source, checks it against the pin, and
writes it back with an anonymous `PUT`, so the next job reads it from the bucket. The write
is best-effort: one try, and a failure is a warning. Nothing is written when the bucket
could not be reached or refused the read. Objects expire 30 days after they are written,
which drops files no pin names any more; a file still in use is written again by the next
job that misses it.

Anyone who can reach the bucket can write to it. That is safe because no reader uses bytes
that do not match its pin, and a reader that finds wrong bytes replaces them with the
verified download.

## Adding a file

1. Add its pin to `pins.json`. Take the SHA-256 from the publisher's checksum file and
   check it against a download.
2. Fetch it with `bash .github/scripts/cached_fetch.sh <sha256> <dest> <source url>`.

A workflow opts in by setting `CI_CACHE_URL` in its top-level `env`, as the workflows that
run `setup-rust` on `spiceai-dev-runners` do:

```yaml
env:
  CI_CACHE_URL: ${{ vars.TEST_MINIO_ENDPOINT && format('{0}/ci-cache', vars.TEST_MINIO_ENDPOINT) || '' }}
```

## Bumping the Rust toolchain

`rust-toolchain.toml` and `pins.json` change together: `check_ci_cache_pins.py` (run by
`workflow_yaml_check.yml`) fails a toolchain without a manifest pin. The pin is the line

```sh
curl -fsSL https://static.rust-lang.org/dist/channel-rust-<version>.toml.sha256
```

prints. Drop toolchains nothing uses any more.

## Demo datasets (`demo-datasets.json`)

Tests read TPC-H (`tpch/<table>/`) and the January 2024 taxi trips (`taxi_trips_2024_partitioned/`)
from the public demo datasets bucket named in `demo-datasets.json`. Nothing in this repository controls what that
bucket serves, so CI checks it against `demo-datasets.json` before any test reads it, and
fails the job when anything differs. This is separate from the cache above: nothing here
falls back to a cached or older copy.

`demo-datasets.json` is the one place the pins live, and the one place to change if the
tests move to another bucket. At the top level:

- **`bucket`** and **`endpoint`**: where the demo datasets live.
- **`retired_buckets`**: buckets the datasets used to live in and that are now permanently
  empty. `lint` fails on any mention of one, in any form (`s3://`, `s3a://`, an https host
  or path, or plain text), outside `docs/release_notes/`, which records what shipped.
- **`scope`**: the prefixes of `bucket` this manifest is responsible for. `lint` fails a
  reference under one of them that no pinned dataset covers. References to other prefixes
  of the bucket are not checked here.

Per dataset:

- **`objects`**: every object under the prefix, with `key`, `size`, `sha256` and the S3
  `etag`. The verifier lists the prefix and fails on a missing, extra, resized or re-uploaded
  (different ETag) object. It then downloads the objects the tests read and fails on a size
  or SHA-256 difference. An extra object matters because a dataset reads the whole prefix.
  Zero-byte folder placeholders are ignored.
- **`read_suffix`**: the extension of the files the tests read (`.parquet`). Only those are
  downloaded and hashed on each run. Other objects under the prefix (the TPC-H `.csv` files)
  are pinned all the same and checked on size and ETag from the listing. `verify
  --all-objects` downloads and hashes every object. Without `read_suffix`, every object is
  downloaded.
- **`pin_source`**: `authoritative` (taken from `bucket`) or `unpinned` (no pin yet:
  `verify` fails it, so a dataset cannot be read before it is pinned).
- **`expected_rows`** and **`expected_rows_source`**: the Parquet row count from a source
  other than the bucket, when there is one. `pin` refuses to write pins whose files hold a
  different count.
- **`pinned_rows`** and **`pin_note`**: what `pin` found, and where the pin came from.

The TPC-H prefixes also serve a `.csv` beside each `.parquet` (about 1.1 GB in all, mostly
`lineitem.csv`). No test reads them (the datasets use `file_format: parquet`). They are pinned
with everything else, so an unpinned or changed object still fails, but they are not downloaded
on each run.

`.github/scripts/verify_demo_datasets.py` has three commands:

```sh
# CI: list and download the datasets (all by default) and compare them with the pins.
python3 .github/scripts/verify_demo_datasets.py verify [--dataset tpch/nation] [--spicepod spicepod.yaml]
# CI (workflow_yaml_check.yml): offline. The manifest is well formed, every reference under a
# scope prefix is covered by a pinned dataset, and nothing names a retired bucket.
python3 .github/scripts/verify_demo_datasets.py lint
# By hand: pin what an endpoint serves now. DEMO_DATASETS_ENDPOINT picks the endpoint
# (default: the manifest's).
python3 .github/scripts/verify_demo_datasets.py pin --accept-source \
  [--dataset tpch/nation] [--suffix .parquet] [--note "where this came from"]
```

`verify` runs, before the tests read the bucket, in `integration.yml` (all datasets),
`integration_models.yml` (`taxi_trips_2024_partitioned`), the model jobs of `e2e_test_ci.yml` (what the
Spicepod reads) and `testoperator_run_texttosql.yml` (what the Spicepod reads). The tests
read the bucket again afterwards, so the check narrows the window for a changed object rather
than closing it.

Adding a dataset or a new prefix: add it under a `scope` prefix (or add the prefix to
`scope`), run `pin`, and check the result. `lint` fails any reference in scope that no pinned
dataset covers.
