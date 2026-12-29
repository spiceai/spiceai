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
  # ClickHouse's CSV reader accepts the '|' dbgen ends every row with.
  client --database "$db" --format_csv_delimiter '|' --query "INSERT INTO $table FORMAT CSV" \
    < "$data/$table.tbl"
  expected="$(wc -l < "$data/$table.tbl" | tr -d '[:space:]')"
  loaded="$(client --database "$db" --query "SELECT count() FROM $table" | tr -d '[:space:]')"
  if [ "$loaded" != "$expected" ] || [ "$loaded" = 0 ]; then
    echo "$table holds $loaded rows after the load, but $table.tbl has $expected." >&2
    exit 1
  fi
  echo "Loaded $table: $loaded rows"
done
echo "$db is ready."
