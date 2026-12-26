#!/usr/bin/env bash
# Load TPC-DS data written by dsdgen into a SQL Server container.
#
# Usage: MSSQL_SA_PASSWORD=... load.sh CONTAINER DB_NAME TPCDS_KIT_TOOLS_DIR DATA_DIR
# DATA_DIR holds dsdgen's .dat files on the host, and is mounted at /data in CONTAINER.
set -euo pipefail

if [ "$#" -ne 4 ]; then
  echo "Usage: load.sh CONTAINER DB_NAME TPCDS_KIT_TOOLS_DIR DATA_DIR" >&2
  exit 2
fi
container="$1"
db="$2"
kit="$3"
data="$4"
here="$(cd "$(dirname "$0")" && pwd)"
# The name is spliced into T-SQL below.
if ! [[ "$db" =~ ^[A-Za-z0-9_]+$ ]]; then
  echo "DB_NAME must be letters, digits and underscores, got '$db'." >&2
  exit 2
fi
: "${MSSQL_SA_PASSWORD:?MSSQL_SA_PASSWORD is not set}"

sqlcmd() {
  SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" docker exec -i -e SQLCMDPASSWORD "$container" \
    /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -b -I -h -1 -W "$@"
}

tables="call_center catalog_page catalog_returns catalog_sales customer customer_address
customer_demographics date_dim household_demographics income_band inventory item promotion reason
ship_mode store store_returns store_sales time_dim warehouse web_page web_returns web_sales web_site"

# A binary collation compares and sorts strings by code point, as Spice does. SQL Server's
# default collation ignores case.
echo "Creating database $db"
sqlcmd -d master -Q "
  IF DB_ID(N'$db') IS NOT NULL DROP DATABASE [$db];
  CREATE DATABASE [$db] COLLATE Latin1_General_100_BIN2;
  ALTER DATABASE [$db] SET RECOVERY SIMPLE;"
{ cat "$kit/tpcds.sql"; printf '\nGO\n'; } | sqlcmd -d "$db"

for table in $tables; do
  # dsdgen ends every row with a '|'.
  sed 's/|$//' "$data/$table.dat" > "$data/$table.load"
  # MAXERRORS defaults to 10, which drops up to 10 unreadable rows without an error.
  sqlcmd -d "$db" -Q "SET NOCOUNT ON; BULK INSERT [$table] FROM '/data/$table.load'
    WITH (FIELDTERMINATOR = '|', ROWTERMINATOR = '0x0a', CODEPAGE = '65001', MAXERRORS = 0, TABLOCK);"
  expected="$(wc -l < "$data/$table.load" | tr -d '[:space:]')"
  loaded="$(sqlcmd -d "$db" -Q "SET NOCOUNT ON; SELECT COUNT_BIG(*) FROM [$table];" | tr -d '[:space:]')"
  if [ "$loaded" != "$expected" ]; then
    echo "$table holds $loaded rows after the load, but dsdgen wrote $expected." >&2
    exit 1
  fi
  rm "$data/$table.load"
  echo "Loaded $table: $loaded rows"
done

echo "Creating indexes and statistics"
{ sed -e 's/IF NOT EXISTS //' -e 's/public\.//' "$here/../tpcds_index.sql"; printf '\nGO\n'; } | sqlcmd -d "$db"
sqlcmd -d "$db" -Q "EXEC sp_updatestats;" > /dev/null
echo "$db is ready."
