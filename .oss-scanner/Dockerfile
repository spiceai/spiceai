# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The image Anthropic's OSS Scanner (https://github.com/anthropics/oss-scanner)
# audits Spice in. The scanner clones this repository and builds this file with
# the checkout as the build context:
#
#   docker build -f .oss-scanner/Dockerfile .
#
# The build has the network, 16 CPUs, 64 GB of memory and 45 minutes. The audit
# that follows runs in the finished image on 2 CPUs and 8 GB with no network, so
# the toolchain, every crate in Cargo.lock, the built binaries and their build
# artifacts all stay in the image, and the checkout stays at /src.
# .oss-scanner/threat_model.md tells the scanner how to use what is built here.

# Carries rustup and cargo. The toolchain itself is the one rust-toolchain.toml
# pins, installed below, so a toolchain bump needs no change here.
FROM rust:1.100.1-slim-trixie@sha256:bdf548b9314415469f081d13981d641e7720fb716ca288af2006993cdf8fd819

ARG DEBIAN_FRONTEND=noninteractive

# Set before anything is compiled, so that the build and the audit run cargo in
# the same environment. LIBDUCKDB_CACHE_DIR is where scripts/libduckdb.py, and
# the repository's scripts and tests that call it, keep the DuckDB library. The
# PDFIUM paths name the PDFium that .oss-scanner/install-pdfium unpacks below.
ENV LIBDUCKDB_CACHE_DIR=/opt/libduckdb \
    PATH=/src/target/debug:$PATH \
    PDFIUM_INCLUDE_PATH=/opt/pdfium/include \
    PDFIUM_LIB_PATH=/opt/pdfium/lib \
    RUST_BACKTRACE=1

# What the workspace needs to build (the list in the repository's Dockerfile,
# plus libprotobuf-dev for the well-known .proto files, which that build gets as
# a recommended package), and what an audit needs to drive the result.
RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential ca-certificates clang cmake curl git jq libclang-dev \
      libprotobuf-dev libsqlite3-dev libssl-dev lld pkg-config procps \
      protobuf-compiler python3 python3-venv unixodbc-dev \
    && rm -rf /var/lib/apt/lists/*

COPY . /src
WORKDIR /src

# For a crate whose build script names no inputs of its own (`runtime` is one),
# cargo records the modification time of the crate's newest file, to the
# nanosecond. An image layer keeps whole seconds, so in the finished image such
# a crate would look changed and compile again, with everything that depends on
# it. Whole-second times from the start keep what is built here reusable.
RUN find . -path ./.git -prune -o -exec touch -h -d "@$(date +%s)" {} +

# The profile settings for a scan, and the multi-threaded compiler front end
# for workspace crates. They go into cargo's home so that every later cargo
# command in the image builds the same way and reuses what is built here.
RUN install -m 0755 .oss-scanner/rustc-workspace-wrapper /usr/local/bin/rustc-workspace-wrapper \
    && install -m 0644 .oss-scanner/cargo-config.toml "$CARGO_HOME/config.toml"

# The toolchain rust-toolchain.toml pins, also made the default so that cargo
# works outside /src.
RUN rustup toolchain install \
    && toolchain="$(rustup show active-toolchain)" \
    && rustup default "${toolchain%% *}" \
    && rustc --version && cargo --version

# PDFium, which the document parser loads at runtime to read PDF files: the
# release crates/document_parse/src/pdfium.rs pins, checked against the SHA-256
# recorded there. It has to be in place before the build, which binds to it.
RUN .oss-scanner/install-pdfium /opt/pdfium

# Every crate in Cargo.lock, so that any later cargo command finds its
# dependencies without the network. A dropped connection is retried; cargo
# keeps what it already has.
RUN for attempt in 1 2 3; do \
      CARGO_NET_GIT_FETCH_WITH_CLI=true cargo fetch --locked && exit 0; \
      sleep 10; \
    done; \
    exit 1

# `spiced` and the `spice` CLI with their default features, as released, in
# cargo's default profile as .oss-scanner/cargo-config.toml sets it. One cargo
# command builds both, so they share every dependency.
RUN cargo build --locked -p spiced -p spice

# The unit tests .oss-scanner/unit-tests runs, compiled now so that an audit
# starts them in seconds.
RUN .oss-scanner/unit-tests --no-run

# libduckdb, which `duckdb:` and `ducklake:` datasets load by name at runtime:
# the release test/duckdb_versions.json lists as the default, checked against
# the SHA-256 recorded there. Then the DuckDB extensions `spiced` asks for with
# those datasets, which DuckDB would otherwise download on first use.
RUN libduckdb_dir="$(python3 scripts/libduckdb.py)" \
    && ln -s "$libduckdb_dir/libduckdb.so" /usr/local/lib/libduckdb.so \
    && ldconfig \
    && .oss-scanner/install-duckdb-extension icu ducklake httpfs

# Arrow Flight and Flight SQL clients for Python (pyarrow, ADBC), from the
# hash-locked requirements of the repository's own Flight SQL test.
RUN python3 -m venv /opt/flight-client \
    && /opt/flight-client/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: \
         -r test/adbc/python/requirements.txt

# From here on cargo downloads nothing, as in the audit.
ENV CARGO_NET_OFFLINE=true

# A build that leaves this image must start the binaries and pass the unit tests.
RUN spiced --version && spice --version && .oss-scanner/unit-tests
