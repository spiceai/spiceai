#!/usr/bin/env bash
# Load TPC-H .tbl files, of any scale factor, into a ClickHouse container.
#
# Usage: CLICKHOUSE_USER=... CLICKHOUSE_PASSWORD=... load_tpch.sh CONTAINER DB_NAME DATA_DIR
# DATA_DIR holds the files `make tpch-fleet-gen` or `make tpch-gen` writes.
set -euo pipefail

if [ "$#" -ne 3 ]; then
  echo "Usage: load_tpch.sh CONTAINER DB_NAME DATA_DIR" >&2
  exit 2
fi
container="$1"
db="$2"
data="$3"
here="$(cd "$(dirname "$0")" && pwd)"
# The name is spliced into SQL below.
if ! [[ "$db" =~ ^[A-Za-z0-9_]+$ ]]; then
  echo "DB_NAME must be letters, digits and underscores, got '$db'." >&2
  exit 2
fi
: "${CLICKHOUSE_USER:?CLICKHOUSE_USER is not set}"
: "${CLICKHOUSE_PASSWORD:?CLICKHOUSE_PASSWORD is not set}"
export CLICKHOUSE_USER CLICKHOUSE_PASSWORD

client() {
  docker exec -i -e CLICKHOUSE_USER -e CLICKHOUSE_PASSWORD "$container" clickhouse-client "$@"
}

echo "Creating database $db"
client --multiquery --query "DROP DATABASE IF EXISTS $db SYNC; CREATE DATABASE $db;"
client --database "$db" --multiquery < "$here/tpch.sql"

for table in region nation customer supplier part partsupp orders lineitem; do
  # ClickHouse's CSV reader accepts the '|' dbgen ends every row with. It trims unquoted text by
  # default, and dbgen's comments can start or end with a space.
  client --database "$db" --format_csv_delimiter '|' --input_format_csv_trim_whitespaces 0 \
    --query "INSERT INTO $table FORMAT CSV" < "$data/$table.tbl"
  # Rows, and bytes of the comment column, which is the last one of every table.
  expected="$(LC_ALL=C awk -F'|' '{ n += length($(NF - 1)) } END { printf "%d %d", NR, n }' "$data/$table.tbl")"
  loaded="$(client --database "$db" --format TSV \
    --query "SELECT count(), sum(length(COLUMNS('_comment\$'))) FROM $table" | tr '\t' ' ')"
  if [ "$loaded" != "$expected" ] || [ "${loaded%% *}" = 0 ]; then
    echo "$table holds '$loaded' (rows, comment bytes) after the load, but $table.tbl has '$expected'." >&2
    exit 1
  fi
  echo "Loaded $table: ${loaded%% *} rows"
done
echo "$db is ready."
