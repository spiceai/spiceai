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

"""Writes the files under `parquet-footers/` for `parquet-file-statistics.yaml`.

The scripts' DuckDB writes neither a sort order into a footer nor a footer that
lacks a minimum, a maximum or a null count, all of which the format allows.

    python3 test/spicescript/seed/parquet-footers.py
"""

import datetime as dt
import json
import struct
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).parent / "parquet-footers"


def write(name: str, columns: dict, **options) -> Path:
    path = ROOT / name
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table(columns), path, **options)
    return path


def replace_in_footer(path: Path, old: bytes, new: bytes) -> None:
    data = path.read_bytes()
    size = struct.unpack("<I", data[-8:-4])[0]
    footer = data[-8 - size : -8]
    assert footer.count(old) == 1
    footer = footer.replace(old, new)
    path.write_bytes(
        data[: -8 - size] + footer + struct.pack("<I", len(footer)) + b"PAR1"
    )


def bound(value: int) -> bytes:
    """The Thrift bytes of a 64-bit minimum or maximum, one field after the last."""
    return b"\x18\x08" + struct.pack("<q", value)


def int64(*values: int | None) -> pa.Array:
    return pa.array(values, pa.int64())


# The second file stores `b` as another type, and has the smallest and largest value.
write("mixed/0.parquet", {"id": int64(1, 2), "b": int64(10, 20)})
write("mixed/1.parquet", {"id": int64(3, 4), "b": pa.array([5, 200], pa.int32())})

# Each file is sorted, NULL last, and says so. The files under `sorted/` store
# `b` as another type than the table, and the last one has the smallest values.
order = [pq.SortingColumn(0, nulls_first=False)]
for i in range(8):
    write(f"nulls/{i}.parquet", {"b": int64(i, None)}, sorting_columns=order)
    values = pa.array([14 - 2 * i, 15 - 2 * i], pa.int32())
    write(f"sorted/{i}.parquet", {"b": values}, sorting_columns=order)

# The second row group has a null count but no minimum and maximum.
path = write("no-bounds.parquet", {"b": int64(10, 20, 5, 200)}, row_group_size=2)
replace_in_footer(
    path,
    bound(200) + bound(5) + b"\x16\x00\x28" + bound(200)[1:] + bound(5) + b"\x11\x11\x00",
    b"\x36\x00\x00",
)

# The column has a minimum and a maximum but no null count.
path = write("no-null-count.parquet", {"b": int64(10, 20, None)})
replace_in_footer(
    path, bound(20) + bound(10) + b"\x16\x02\x28", bound(20) + bound(10) + b"\x38"
)

# Each row group is sorted and says so, but the second does not follow the first.
write(
    "row-groups.parquet",
    {"b": int64(1, 4, 2, 3)},
    row_group_size=2,
    sorting_columns=[pq.SortingColumn(0)],
)

def sign_bounds(path: Path, low: bytes, high: bytes) -> None:
    """Move the bounds to the deprecated fields, which compare as signed."""
    low, high = (b"\x18" + bytes([len(value)]) + value for value in (low, high))
    replace_in_footer(
        path,
        b"\x36\x00\x28" + high[1:] + low + b"\x11\x11\x00",
        low + high + b"\x16\x00\x00",
    )


# As signed, "\u00e9" is less than "a", and 4294967295 is -1.
strings = pa.array(["a", "\u00e9"])
path = write(
    "signed-bounds.parquet",
    {"s": strings, "u": pa.array([1, 4294967295], pa.uint32())},
)
sign_bounds(path, "a".encode(), "\u00e9".encode())
sign_bounds(path, struct.pack("<I", 1), struct.pack("<I", 4294967295))

# The same strings in a Delta Lake table, whose log has no statistics.
path = write("signed-delta/0.parquet", {"s": strings})
sign_bounds(path, "a".encode(), "\u00e9".encode())
field = {"name": "s", "type": "string", "nullable": True, "metadata": {}}
schema = json.dumps({"type": "struct", "fields": [field]})
log = path.parent / "_delta_log" / "00000000000000000000.json"
log.parent.mkdir(exist_ok=True)
actions = [
    {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
    {
        "metaData": {
            "id": "signed-delta",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema,
            "partitionColumns": [],
            "configuration": {},
        }
    },
    {
        "add": {
            "path": path.name,
            "partitionValues": {},
            "size": path.stat().st_size,
            "modificationTime": 0,
            "dataChange": True,
        }
    },
]
log.write_text("".join(json.dumps(action) + "\n" for action in actions))

# Timestamps without a time zone.
hours = [dt.datetime(2025, 1, 1, hour) for hour in (10, 12)]
write("zones.parquet", {"id": int64(1, 2), "ts": pa.array(hours, pa.timestamp("us"))})
