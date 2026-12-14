#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
"""Write the first N rows of searchbench's `otel_logs` corpus to a local Parquet file.

searchbench (https://github.com/quickwit-oss/searchbench) keeps its corpus in a public S3 bucket.
`part_000.parquet` is about 41 GB, so this reads only the row groups it needs. The output feeds
the spicepods in test/spicepods/scenario/sf1/search/hippodrome/, for example:

    scripts/searchbench_slice_otel_logs.py --rows 1000000 --out .data/otel_logs_1m/part_000.parquet
"""

import argparse
import sys
from pathlib import Path

import pyarrow.fs as pafs
import pyarrow.parquet as pq

SOURCE = "public-pme/text_bench/part_000.parquet"
REGION = "eu-west-3"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rows", type=int, required=True, help="number of rows to keep")
    parser.add_argument("--out", type=Path, required=True, help="output Parquet file")
    args = parser.parse_args()

    source = pq.ParquetFile(SOURCE, filesystem=pafs.S3FileSystem(anonymous=True, region=REGION))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    with pq.ParquetWriter(args.out, source.schema_arrow, compression="zstd") as writer:
        for group in range(source.num_row_groups):
            if written >= args.rows:
                break
            table = source.read_row_group(group)
            table = table.slice(0, min(table.num_rows, args.rows - written))
            writer.write_table(table)
            written += table.num_rows
    print(f"wrote {written} rows to {args.out}", file=sys.stderr)


if __name__ == "__main__":
    main()
