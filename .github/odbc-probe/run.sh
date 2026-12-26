#!/usr/bin/env bash
# Runs inside a container: installs three databases with their ODBC drivers, then probe.py.
set -uo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq unixodbc odbc-postgresql libsqliteodbc odbc-mariadb postgresql mariadb-server sqlite3 python3 curl ca-certificates procps >/tmp/apt.log 2>&1 || { tail -30 /tmp/apt.log; exit 1; }
apt-get install -y -qq '^libnfs[0-9]+.*$' >/dev/null 2>&1 || true
echo "== versions"; dpkg-query -W unixodbc odbc-postgresql libsqliteodbc odbc-mariadb postgresql mariadb-server sqlite3; cat /etc/odbcinst.ini
ldd /probe/spiced | grep 'not found' && exit 1
/probe/spiced --version
service postgresql start; service mariadb start || (mysqld_safe >/tmp/maria.log 2>&1 &)
for _ in $(seq 60); do mariadb -e 'select 1' >/dev/null 2>&1 && su postgres -c 'pg_isready -q' && break; sleep 1; done
timeout 1500 python3 /probe/probe.py
