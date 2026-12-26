"""Times the same queries through two spiced builds (/probe/base, /probe/fix), in the order base, fix, fix, base, twice."""
import json, os, re, subprocess, time, urllib.request
def sh(c, i=None): return subprocess.run(c, input=i, text=True, capture_output=True, shell=isinstance(c, str)).stdout.strip()
sh(["su", "postgres", "-c", "psql -qc \"create role u login password 'p'\" -c 'create database probe owner u'"])
sh(["mariadb", "-e", "create database probe; create user u@'127.0.0.1' identified by 'p'; grant all on *.* to u@'127.0.0.1'; create user u@localhost identified by 'p'; grant all on *.* to u@localhost"])
ROWS = "create table small (id int, name varchar(20)); insert into small values (1,'x'),(2,'y'),(3,null);"
sh(["su", "postgres", "-c", "psql -q -d probe"], ROWS + "create table big as select g::int id, g::bigint v, md5(g::text)::varchar(40) s from generate_series(1,1000000) g; create table mid as select * from big where id <= 200000; grant all on all tables in schema public to u;")
sh(["mariadb", "probe"], ROWS)
os.makedirs("/tmp/w"); sh(["sqlite3", "/tmp/w/p.db"], ROWS)
CS = {"p": "Driver={PostgreSQL Unicode};Server=127.0.0.1;Port=5432;Database=probe;Uid=u;Pwd=p", "m": "Driver={MariaDB Unicode};Server=127.0.0.1;Port=3306;Database=probe;Uid=u;Pwd=p", "l": "Driver={SQLite3};Database=/tmp/w/p.db"}
pod = "version: v1\nkind: Spicepod\nname: perf\nruntime:\n  caching:\n    sql_results:\n      enabled: false\ndatasets:\n"
for n, t, e in (("p_small", "small", "p"), ("m_small", "small", "m"), ("l_small", "small", "l"), ("p_mid", "mid", "p"), ("p_big", "big", "p")):
    pod += "  - from: odbc:%s\n    name: %s\n    params:\n      odbc_connection_string: %s\n" % (t, n, json.dumps(CS[e]))
open("/tmp/w/spicepod.yaml", "w").write(pod); os.chdir("/tmp/w")
ARMS = (("base", "base", 0), ("base again", "base", 1), ("fix", "fix", 2))
def q(i, s): return json.loads(urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:%d/v1/sql" % (8090 + i), data=s.encode(), headers={"Content-Type": "text/plain", "Cache-Control": "no-cache"}), timeout=60).read())
SQL = "select count(distinct id) n, max(v) v, max(length(s || cast(id as varchar))) l from "
for arm, exe, i in ARMS:
    print("arm", arm, sh(["/probe/" + exe, "--version"]))
    d = "/tmp/w%d" % i; os.makedirs(d); open(d + "/spicepod.yaml", "w").write(pod); log = open(d + "/log", "w")
    subprocess.Popen(["/probe/" + exe, "--http", "127.0.0.1:%d" % (8090 + i), "--flight", "127.0.0.1:%d" % (50051 + 10 * i), "--metrics", "127.0.0.1:%d" % (9190 + i)], stdout=log, stderr=log, cwd=d)
for _, _, i in ARMS:
    for _ in range(90):
        time.sleep(1)
        try: q(i, SQL + "p_mid"); q(i, SQL + "p_big"); break
        except Exception: pass
for name, n in (("p_mid", 1200), ("p_big", 150)):
    ts = {a[0]: [] for a in ARMS}
    for _ in range(10):
        for _, _, i in ARMS: q(i, SQL + name)
    for k in range(n):
        for j in range(3):
            arm, _, i = ARMS[(k + j) % 3]; t = time.perf_counter(); r = q(i, SQL + name); ts[arm].append((time.perf_counter() - t) * 1000)
            assert r[0]["n"] == (200000 if name == "p_mid" else 1000000), r
    for arm, v in ts.items():
        v.sort(); print("%s %-10s n=%d %s max %.1f ms" % (name, arm, n, "P99 %.1f ms" % v[int(n * .99) - 1] if n >= 1000 else "P90 %.1f ms" % v[int(n * .9) - 1], v[-1]), flush=True)
