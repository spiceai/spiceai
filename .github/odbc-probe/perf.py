"""Times the same queries through two spiced builds (/probe/base, /probe/fix), in the order base, fix, fix, base."""
import json, os, re, subprocess, time, urllib.request
def sh(c, i=None): return subprocess.run(c, input=i, text=True, capture_output=True, shell=isinstance(c, str)).stdout.strip()
sh(["su", "postgres", "-c", "psql -qc \"create role u login password 'p'\" -c 'create database probe owner u'"])
sh(["mariadb", "-e", "create database probe; create user u@'127.0.0.1' identified by 'p'; grant all on *.* to u@'127.0.0.1'; create user u@localhost identified by 'p'; grant all on *.* to u@localhost"])
ROWS = "create table small (id int, name varchar(20)); insert into small values (1,'x'),(2,'y'),(3,null);"
sh(["su", "postgres", "-c", "psql -q -d probe"], ROWS + "create table big as select g::int id, g::bigint v, md5(g::text)::varchar(40) s from generate_series(1,1000000) g; grant all on all tables in schema public to u;")
sh(["mariadb", "probe"], ROWS)
os.makedirs("/tmp/w"); sh(["sqlite3", "/tmp/w/p.db"], ROWS)
CS = {"p": "Driver={PostgreSQL Unicode};Server=127.0.0.1;Port=5432;Database=probe;Uid=u;Pwd=p", "m": "Driver={MariaDB Unicode};Server=127.0.0.1;Port=3306;Database=probe;Uid=u;Pwd=p", "l": "Driver={SQLite3};Database=/tmp/w/p.db"}
pod = "version: v1\nkind: Spicepod\nname: perf\nruntime:\n  caching:\n    sql_results:\n      enabled: false\ndatasets:\n"
for n, t, e in (("p_small", "small", "p"), ("m_small", "small", "m"), ("l_small", "small", "l"), ("p_big", "big", "p")):
    pod += "  - from: odbc:%s\n    name: %s\n    params:\n      odbc_connection_string: %s\n" % (t, n, json.dumps(CS[e]))
open("/tmp/w/spicepod.yaml", "w").write(pod); os.chdir("/tmp/w")
def q(s): return json.loads(urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:8090/v1/sql", data=s.encode(), headers={"Content-Type": "text/plain", "Cache-Control": "no-cache"}), timeout=60).read())
QS = (("p_small", 1500, "select * from p_small order by id", 3), ("m_small", 1500, "select * from m_small order by id", 3), ("l_small", 1500, "select * from l_small order by id", 3), ("p_big, 1,000,000 rows", 20, "select count(distinct id) n, max(v) v, max(length(s || cast(id as varchar))) l from p_big", 1))
for arm in ("base", "fix", "fix", "base"):
    print("== arm", arm, sh(["/probe/" + arm, "--version"]))
    log = open("spiced.log", "w"); sp = subprocess.Popen(["/probe/" + arm, "--http", "127.0.0.1:8090", "--flight", "127.0.0.1:50051", "--metrics", "127.0.0.1:9090"], stdout=log, stderr=log)
    for _ in range(90):
        time.sleep(1)
        try:
            if all(q(s) for _, _, s, _ in QS): break
        except Exception: pass
    for name, n, s, rows in QS:
        for _ in range(min(n, 100)): q(s)
        ts = []
        for _ in range(n):
            t = time.perf_counter(); r = q(s); ts.append((time.perf_counter() - t) * 1000); assert len(r) == rows, r
        ts.sort(); print("%-22s n=%d %s max %.2f ms" % (name, n, "P99 %.2f ms" % ts[int(n * .99) - 1] if n >= 1000 else "", ts[-1]), json.dumps(r) if rows == 1 else "", flush=True)
    sp.terminate(); sp.wait(); time.sleep(2)
