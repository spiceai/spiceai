#!/usr/bin/env python3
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

"""Writes `sidecar-types-nested.parquet` for `sidecar-types.yaml`.

PostgreSQL has no MAP or dictionary-encoded columns, so the script reads these
nested and dictionary columns from a Parquet file. pyarrow keeps the Arrow
schema in the file, so a reader gets the dictionary type back, not plain text.

Each column has a NULL, an empty value (where the type has one) and values
with NULLs inside them.

    python3 test/spicescript/seed/sidecar-types-nested.py
"""

from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


@dataclass
class Row:
    id: int
    m: list[tuple[str, int | None]] | None
    st: dict | None
    l: list[int | None] | None
    ll: list[list[int | None] | None] | None
    dct: str | None


ROWS = [
    Row(1, [("a", 1), ("b", None)], {"a": 1, "b": "x"}, [1, None, 3], [[1, 2], None, []], "red"),
    Row(2, [], {"a": None, "b": None}, [], [], "green"),
    Row(3, None, None, None, None, None),
    Row(4, [("k", -9223372036854775808)], {"a": -2147483648, "b": "émoji 🦀"}, [9223372036854775807], [[None]], "red"),
    Row(5, [("z", 0), ("a", 2)], {"a": 2147483647, "b": ""}, [None], [[3], [4, 5]], "blue"),
]

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("m", pa.map_(pa.string(), pa.int64())),
        pa.field("st", pa.struct([pa.field("a", pa.int32()), pa.field("b", pa.string())])),
        pa.field("l", pa.list_(pa.int64())),
        pa.field("ll", pa.list_(pa.list_(pa.int64()))),
        pa.field("dct", pa.dictionary(pa.int32(), pa.string())),
    ]
)


def main() -> None:
    columns = {
        "id": [r.id for r in ROWS],
        "m": [r.m for r in ROWS],
        "st": [r.st for r in ROWS],
        "l": [r.l for r in ROWS],
        "ll": [r.ll for r in ROWS],
        "dct": [r.dct for r in ROWS],
    }
    table = pa.Table.from_pydict(columns, schema=SCHEMA)
    out = Path(__file__).with_suffix(".parquet")
    pq.write_table(table, out, store_schema=True)


if __name__ == "__main__":
    main()
