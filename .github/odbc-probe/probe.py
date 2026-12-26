"""Reads one table per source type through spiced's ODBC connector and prints it beside the source CLI's own answer."""
import json, os, re, signal, subprocess, threading, time, urllib.request

W = "/tmp/w"; os.makedirs(W, exist_ok=True); os.chdir(W)
def sh(cmd, inp=None):
    r = subprocess.run(cmd, input=inp, capture_output=True, text=True, shell=isinstance(cmd, str))
    return (r.stdout + (("ERR " + r.stderr) if r.returncode else "")).strip()
def pg(sql): return sh(["su", "postgres", "-c", "psql -qAtX -v ON_ERROR_STOP=1 -d probe"], sql)
def my(sql): return sh(["mariadb", "-N", "-B", "--default-character-set=utf8mb4", "probe"], sql)
def lite(sql): return sh(["sqlite3", W + "/p.db"], sql)

sh(["su", "postgres", "-c", "psql -qc \"create role u login password 'p'\" -c 'create database probe owner u'"])
open("/etc/odbc.ini", "w").write("[probe]\nDriver=PostgreSQL Unicode\nServername=127.0.0.1\nPort=5432\nDatabase=probe\n")
sh(["mariadb", "-e", "create database probe character set utf8mb4; create user u@'127.0.0.1' identified by 'p'; grant all on *.* to u@'127.0.0.1'; create user u@localhost identified by 'p'; grant all on *.* to u@localhost; flush privileges"])
PG = "Driver={PostgreSQL Unicode};Server=127.0.0.1;Port=5432;Database=probe;Uid=u;Pwd=p"
MY = "Driver={MariaDB Unicode};Server=127.0.0.1;Port=3306;Database=probe;Uid=u;Pwd=p"
LI = "Driver={SQLite3};Database=" + W + "/p.db"
QL = {"p": pg, "m": my, "l": lite}; CS = {"p": PG, "m": MY, "l": LI}

long = lambda n: "repeat('x',%d)" % n
P = {
 "smallint": ("smallint", ["-32768", "32767"]), "integer": ("integer", ["-2147483648", "2147483647"]),
 "bigint": ("bigint", ["-9223372036854775808", "9223372036854775807"]),
 "numeric_10_2": ("numeric(10,2)", ["12345678.91", "-0.01"]),
 "numeric_38_10": ("numeric(38,10)", ["1234567890123456789012345678.0123456789"]),
 "numeric_plain": ("numeric", ["0.1234567891", "123456789012345678901234567890.5"]),
 "numeric_50_5": ("numeric(50,5)", ["1234567890123456789012345678901234567890.12345"]),
 "real": ("real", ["1.5", "3.4e38"]), "double": ("double precision", ["0.1", "123456789.123", "1.7976931348623157e308"]),
 "float8_big": ("double precision", ["16777217"]), "numeric_digits": ("numeric", ["0.1234567891", "2.5"]),
 "money": ("money", ["123456789.12"]), "boolean": ("boolean", ["true", "false"]),
 "char_5": ("char(5)", ["'ab'"]), "varchar_20": ("varchar(20)", ["'é漢字😀'", "''"]),
 "varchar_plain": ("varchar", ["'abc'"]), "text": ("text", ["'é漢字😀'", "''", "'a'||chr(10)||'b'"]),
 "varchar_300": ("varchar(300)", [long(300)]),
 "text_8190": ("text", [long(8190)]), "text_8191": ("text", [long(8191)]), "text_100k": ("text", [long(100000)]),
 "bytea": ("bytea", ["'\\x00ff10'"]), "bytea_100k": ("bytea", ["decode(repeat('ab',100000),'hex')"]),
 "date": ("date", ["'2024-02-29'", "'0001-01-01'", "'9999-12-31'"]),
 "time": ("time", ["'23:59:59.123456'"]), "timetz": ("timetz", ["'23:59:59+02'"]),
 "timestamp": ("timestamp", ["'2024-02-29 23:59:59.123456'"]), "timestamp_0": ("timestamp(0)", ["'2024-02-29 23:59:59'"]),
 "timestamp_9999": ("timestamp", ["'9999-12-31 00:00:00'"]), "timestamp_0001": ("timestamp", ["'0001-01-01 00:00:00'"]),
 "timestamptz": ("timestamptz", ["'2024-02-29 23:59:59.5+05'"]), "interval": ("interval", ["'1 mon 2 days 03:04:05'"]),
 "uuid": ("uuid", ["'00000000-0000-0000-0000-0000000000ff'"]), "json": ("json", ["'{\"a\":1}'"]), "jsonb": ("jsonb", ["'{\"a\":1}'"]),
 "int_array": ("int[]", ["'{1,2}'"]), "enum": ("mood", ["'ok'"]), "inet": ("inet", ["'10.0.0.1'"]), "xml": ("xml", ["'<a/>'"]),
}
M = {
 "tinyint": ("tinyint", ["-128", "127"]), "tinyint_u": ("tinyint unsigned", ["255"]), "smallint_u": ("smallint unsigned", ["65535"]),
 "int": ("int", ["-2147483648"]), "int_u": ("int unsigned", ["1", "4294967295"]), "mediumint": ("mediumint", ["-8388608"]),
 "bigint": ("bigint", ["-9223372036854775808"]), "bigint_u": ("bigint unsigned", ["1", "18446744073709551615"]),
 "decimal_10_2": ("decimal(10,2)", ["12345678.91"]), "decimal_38_10": ("decimal(38,10)", ["1234567890123456789012345678.0123456789"]),
 "decimal_65_0": ("decimal(65,0)", ["12345678901234567890123456789012345678901234567890"]),
 "float": ("float", ["1.5"]), "double": ("double", ["0.1"]), "boolean": ("boolean", ["true"]), "bit_1": ("bit(1)", ["b'1'","b'0'"]), "bit_8": ("bit(8)", ["b'10101010'"]),
 "char_5": ("char(5)", ["'ab'"]), "varchar_20": ("varchar(20)", ["'é漢字😀'", "''"]), "text": ("text", ["'é漢字😀'"]),
 "longtext": ("longtext", ["'abc'"]), "text_60k": ("text", [long(60000)]), "longtext_100k": ("longtext", [long(100000)]),
 "binary_4": ("binary(4)", ["x'00ff'"]), "varbinary_8": ("varbinary(8)", ["x'00ff10'"]), "blob": ("blob", ["x'00ff10'"]), "longblob": ("longblob", ["x'00ff10'"]),
 "date": ("date", ["'2024-02-29'", "'9999-12-31'"]), "time": ("time", ["'23:59:59'"]), "time_over24": ("time", ["'100:00:00'"]), "time_6": ("time(6)", ["'23:59:59.123456'"]),
 "datetime": ("datetime", ["'2024-02-29 23:59:59'"]), "datetime_6": ("datetime(6)", ["'2024-02-29 23:59:59.123456'"]),
 "datetime_9999": ("datetime", ["'9999-12-31 00:00:00'"]), "timestamp_6": ("timestamp(6) null", ["'2024-02-29 23:59:59.5'"]), "year": ("year", ["2024"]),
 "json": ("json", ["'{\"a\":1}'"]), "enum": ("enum('a','b')", ["'b'"]), "set": ("set('a','b')", ["'a,b'"]),
}
L = {
 "integer": ("integer", ["9223372036854775807"]), "int": ("int", ["1", "3000000000"]), "smallint": ("smallint", ["70000"]), "blob_300": ("blob", ["zeroblob(300)"]), "bigint": ("bigint", ["9223372036854775807"]), "real": ("real", ["0.1"]),
 "text": ("text", ["'é漢字😀'", "''"]), "text_100k": ("text", ["replace(hex(zeroblob(50000)),'0','x')"]), "varchar_5": ("varchar(5)", ["'longer than five'"]),
 "blob": ("blob", ["x'00ff10'"]), "date": ("date", ["'2024-02-29'"]), "datetime": ("datetime", ["'2024-02-29 23:59:59.123'"]), "timestamp": ("timestamp", ["'2024-02-29 23:59:59.123'"]),
 "timestamp_ns": ("timestamp", ["'2024-02-29 23:59:59.123456789'"]), "timestamp_9999": ("timestamp", ["'9999-12-31 00:00:00'"]), "time": ("time", ["'23:59:59'"]), "decimal_10_2": ("decimal(10,2)", ["12.34"]), "numeric": ("numeric", ["12.34"]), "boolean": ("boolean", ["1"]), "text_in_int": ("integer", ["'abc'"]), "untyped": ("", ["1.5", "'abc'"]),
}
pg("create type mood as enum('ok','bad')")
DS = []
def add(name, frm, cs, extra=None):
    d = ["  - from: odbc:" + frm, "    name: " + name, "    params:", "      odbc_connection_string: " + json.dumps(cs)]
    for k, v in (extra or {}).items(): d.append("      %s: %s" % (k, v))
    DS.append("\n".join(d))
problems = []
for e, T in (("p", P), ("m", M), ("l", L)):
    for k, (t, vals) in T.items():
        n = "%s_%s" % (e, k)
        out = QL[e]("create table t_%s (id int, v %s); insert into t_%s values (0,null)%s;" % (k, t, k, "".join(",(%d,%s)" % (i + 1, v) for i, v in enumerate(vals))))
        if "ERR" in out: problems.append((n, out))
        add(n, "t_" + k, CS[e])
print("setup problems:", problems)
for e, own in (("p", "alter table %s owner to u;"), ("m", ""), ("l", "")):
    big = {"p": "insert into big select g, repeat('y',200) from generate_series(1,2000000) g;", "m": "insert into big select seq, repeat('y',200) from seq_1_to_200000;", "l": "with recursive g(i) as (select 1 union all select i+1 from g where i<200000) insert into big select i, 'y' from g;"}[e]
    QL[e]("create table big (id int, v varchar(200));" + big)
    QL[e]("create table a (id int, name varchar(20)); insert into a values (1,'x'),(2,'y'),(3,null); create table b (id int, a_id int); insert into b values (10,1),(11,2),(12,null); create table empty_t (id int, v varchar(5));")
    for t in ("big", "a", "b", "empty_t"): add(e + "_" + t, t, CS[e])
pg('create table "MixedCase" ("Id" int, "lower" int, "UPPER" int); insert into "MixedCase" values (1,2,3); create schema s2; create table s2.t (id int); insert into s2.t values (7);')
pg("create table wide (%s); insert into wide values (%s);" % (",".join("c%d int" % i for i in range(1600)), ",".join(str(i) for i in range(1600))))
my("create table wide (%s); insert into wide values (%s);" % (",".join("c%d int" % i for i in range(1000)), ",".join(str(i) for i in range(1000))))
pg("grant all on all tables in schema public to u; grant usage on schema s2 to u; grant all on all tables in schema s2 to u;")
add("p_wide", "wide", PG); add("m_wide", "wide", MY); add("p_mixed", '"MixedCase"', PG); add("p_schema", "s2.t", PG)
add("p_cap", "t_text_100k", PG, {"odbc_max_text_size": 10}); add("p_cap_ok", "t_text_100k", PG, {"odbc_max_text_size": 200000}); add("p_drvmax", "t_text_100k", PG + ";MaxLongVarcharSize=200000")
add("p_small_batch", "big", PG, {"odbc_max_num_rows_per_batch": 100})
add("w_numeric_varchar", "t_numeric_digits", PG + ";NumericAs=12"); add("w_bytea_long", "t_bytea", PG + ";ByteaAsLongVarBinary=1"); add("w_bytea_size", "t_bytea", PG, {"odbc_max_binary_size": 1000000})
add("w_longtext", "t_longtext_100k", MY, {"odbc_max_text_size": 1000000}); add("w_longblob", "t_longblob", MY, {"odbc_max_binary_size": 1000000}); add("w_json", "t_json", MY, {"odbc_max_text_size": 1000000})
my("create view v_bit as select id, cast(v as unsigned) v from t_bit_1"); add("w_bit", "v_bit", MY)
pg("create view v_double as select id, v::numeric(30,10) v from t_double where v < 1e18 or v is null; grant select on v_double to u"); add("w_double", "v_double", PG)
my("create view v_bigint_u as select id, cast(v as decimal(20,0)) v from t_bigint_u; create view v_time as select id, cast(v as char) v from t_time_over24"); add("w_bigint_u", "v_bigint_u", MY); add("w_time", "v_time", MY)
lite("create view v_blob as select id, hex(v) v from t_blob; create view v_blob_300 as select id, hex(v) v from t_blob_300"); add("w_blob", "v_blob", LI); add("w_blob_300", "v_blob_300", LI)
add("w_utc", "t_timestamptz", PG + ";ConnSettings=SET timezone TO 'UTC'"); add("f_dsn_dialect", "a", "DSN=probe;Uid=u;Pwd=p", {"sql_dialect": "postgresql"})
add("w_tz", "t_timestamptz", PG + ";ConnSettings=SET timezone TO 'America/New_York'")
DS.append(DS[[i for i, d in enumerate(DS) if "name: m_int_u\n" in d][0]].replace("name: m_int_u", "name: acc_int_u") + "\n    acceleration:\n      enabled: true")
add("f_missing_table", "nope", PG); add("f_bad_password", "a", PG.replace("Pwd=p", "Pwd=hunter2secret")); add("f_refused", "a", PG.replace("5432", "5999"))
add("f_unknown_host", "a", PG.replace("127.0.0.1", "no-such-host.invalid")); add("f_no_driver", "a", PG.replace("PostgreSQL Unicode", "Nope"))
add("f_dsn_only", "a", "DSN=probe;Uid=u;Pwd=p"); add("f_space_driver", "a", PG.replace("Driver=", "Uid=u; Driver="))
add("f_path_driver", "a", PG.replace("PostgreSQL Unicode", "/usr/lib/x/psqlodbcw.so")); add("f_bad_dialect", "a", PG, {"sql_dialect": "oracle"})
add("f_zero", "a", PG, {"odbc_max_num_rows_per_batch": 0})
open("spicepod.yaml", "w").write("version: v1\nkind: Spicepod\nname: probe\ndatasets:\n" + "\n".join(DS) + "\n")
log = open("spiced.log", "w")
sp = subprocess.Popen(["/probe/spiced", "--http", "127.0.0.1:8090", "--flight", "127.0.0.1:50051", "--metrics", "127.0.0.1:9090"], stdout=log, stderr=log, env={**os.environ, "TZ": "UTC", "NO_COLOR": "1"})
def q(sql, t=60):
    r = urllib.request.Request("http://127.0.0.1:8090/v1/sql", data=sql.encode(), headers={"Content-Type": "text/plain", "Cache-Control": "no-cache"})
    try: return json.loads(urllib.request.urlopen(r, timeout=t).read())
    except urllib.error.HTTPError as x: return "HTTP %d %s" % (x.code, x.read().decode()[:600])
    except Exception as x: return "EXC %r" % x
def logtext(): return re.sub(r"\x1b\[[0-9;]*m", "", open("spiced.log").read())
for _ in range(90):
    time.sleep(1)
    if "p_a" in str(q("select table_name from information_schema.tables where table_name='p_a'")) and "f_zero" in logtext(): break
time.sleep(15)
def short(x, n=420): x = str(x); return x if len(x) <= n else x[:n] + "…(%d chars)" % len(x)
print("\n== TYPES")
for e, T in (("p", P), ("m", M), ("l", L)):
    for k, (t, _) in T.items():
        n = "%s_%s" % (e, k)
        cast = {"p": "v::text", "m": "if(v is null,null,v)", "l": "v"}[e]
        if k in ("blob", "longblob", "binary_4", "varbinary_8", "bit_1", "bit_8") and e != "p": cast = "hex(v)"
        big = "k" in k.split("_")[-1] or k in ("text_8190", "text_8191", "varchar_300")
        src = QL[e]("select id, %s from t_%s order by id;" % ("length(v)" if big else cast, k))
        rows = q("select id, %s as v from %s order by id" % ("octet_length(v)" if big else "v", n))
        ty = q("select arrow_typeof(v) as t from %s limit 1" % n)
        ty = ty[0]["t"] if isinstance(ty, list) and ty else short(ty, 200)
        print("%s | %s | %s\n    source: %s\n    spice:  %s" % (n, t, ty, short(src.replace("\n", " ; ")), short(json.dumps([r.get("v") for r in rows], ensure_ascii=False) if isinstance(rows, list) else rows)))
        if isinstance(rows, str):
            for line in [x for x in logtext().splitlines() if n in x][:1]: print("    log:", short(line))
print("\n== FILTERS AND JOINS")
for e in "pml":
    for s in ("select * from %s_a order by id", "select count(*) n from %s_empty_t", "select a.id, b.id as bid from %s_a a join %s_b b on a.id=b.a_id order by 1", "select name, count(*) n from %s_a group by name order by name nulls last"):
        sql = s.replace("%s", e); print(sql, "->", short(q(sql)))
        ex = q("explain " + sql)
        if isinstance(ex, list): print("   plan:", short(re.sub(r"\s+", " ", " ".join(r["plan"] for r in ex if r["plan_type"] == "physical_plan")), 700))
for s in ("select * from p_int_u", "select id from m_int_u where v > 5", "select id from m_bigint_u where v = 1", "select count(*) n from p_a a join m_a b on a.id=b.id", "select sum(v) s from p_numeric_plain where id=1", "select id from p_numeric_plain where v = 0.1234567891",
          "select id from p_timestamptz where v = timestamp '2024-02-29 18:59:59.5'", "select id from p_timestamptz where v >= timestamptz '2024-02-29T18:59:59.5Z'", "select * from p_mixed", 'select "Id" from p_mixed where "UPPER"=3', "select * from p_schema", "select id from l_date where v = date '2024-02-29'",
          "select octet_length(v) n from p_cap where id=1", "select octet_length(v) n from p_cap_ok where id=1", "select octet_length(v) n from p_drvmax where id=1", "select c0, c1599 from p_wide", "select c999 from m_wide"): print(s, "->", short(q(s)))
for s in ("select id from m_int_u where v = 4294967295", "select id from m_int_u where v+0 = 4294967295", "select max(v) m, sum(v) s from m_int_u", "select id from m_bigint_u where v = 18446744073709551615", "select max(v) m from m_bigint_u", "select cast(v as varchar) c from m_bigint_u order by id",
          "select id from p_double where v = 123456789.123", "select sum(v) s from p_double where id < 3", "select cast(v as varchar) c from p_numeric_digits order by id", "select cast(v as varchar) c from w_numeric_varchar order by id", "select id, v from w_bytea_long order by id", "select id, v from w_bytea_size order by id",
          "select id, octet_length(v) n from w_longtext order by id", "select id, v from w_longblob order by id", "select id, v from w_json order by id", "select id, v from w_bit order by id", "select id, v from w_tz order by id", "select id, v from w_utc order by id", "select id, v from w_double order by id", "select id, cast(v as varchar) v from w_bigint_u order by id", "select id, v from w_time order by id", "select id, v from w_blob order by id", "select id, octet_length(v) n from w_blob_300 order by id", "select id, v from f_dsn_dialect", "select id, v from acc_int_u order by id", "select id from l_int where v = 3000000000", "select sum(v) s from l_int", "select id, v from l_int where v > 5",
          "select id, v from l_datetime order by id", "select id, octet_length(cast(v as varchar)) n from l_blob_300 order by id"): print(s, "->", short(q(s)))
for t in ("p_wide", "m_wide"): r = q("select * from " + t); print(t, "columns", len(r[0]) if isinstance(r, list) else short(r))
print("\n== FAILURES (startup log, first line per dataset)")
lt = logtext()
for f in re.findall(r"name: (f_\w+)", open("spicepod.yaml").read()):
    ls = [x for x in lt.splitlines() if re.search(r"\b%s\b" % f, x)]; print(f, "lines=%d" % len(ls)); [print("   ", short(x, 700)) for x in ls[:2]]
[print("  retry:", x[:200]) for x in lt.splitlines() if "f_refused" in x or "f_dsn_dialect" in x]
print("password in log:", "hunter2secret" in lt)
print("\n== WARN/ERROR lines naming no dataset"); seen = set()
for x in lt.splitlines():
    if re.search(r"WARN|ERROR", x) and not re.search(r"\b[pmlf]_\w+", x):
        k = re.sub(r"trace_id=\w+", "trace_id=*", re.sub(r"^\S+\s+", "", x))
        if k not in seen: seen.add(k); print("   ", short(k, 300))
print("\n== CONNECTIONS (50 concurrent)")
peak = [0]; stop = []
def watch():
    while not stop:
        try: peak[0] = max(peak[0], int(pg("select count(*) from pg_stat_activity where usename='u'")))
        except ValueError: pass
print("idle connections before:", pg("select count(*) from pg_stat_activity where usename='u'"))
w = threading.Thread(target=watch); w.start(); res = []
ts = [threading.Thread(target=lambda: res.append(q("select count(*) n from p_big where v like '%z%'", 120))) for _ in range(150)]
[t.start() for t in ts]; [t.join() for t in ts]; stop.append(1); w.join()
bad = [r for r in res if isinstance(r, str)]; print("150 at once: ok", len(res) - len(bad), "failed", len(bad), "peak connections", peak[0], "max_connections", pg("show max_connections")); print("  first failure:", short(bad[0], 500) if bad else None)
time.sleep(3); print("connections after:", pg("select count(*) from pg_stat_activity where usename='u'"))
print("\n== MEMORY")
rss = lambda k="VmRSS": int(re.search(k + r":\s+(\d+)", open("/proc/%d/status" % sp.pid).read()).group(1)) // 1024
print("table size", pg("select pg_size_pretty(pg_total_relation_size('big'))"), "rss before", rss())
for d in ("p_small_batch", "p_big"):
    m = [0]; done = []
    def mem():
        while not done: m[0] = max(m[0], rss()); time.sleep(0.05)
    t = threading.Thread(target=mem); t.start(); t0 = time.time()
    r = q("select count(distinct id) n, sum(length(v || cast(random() as text))) > 0 as p from %s" % d, 300); done.append(1); t.join(); print(d, short(r), "peak rss MB", m[0], "seconds %.1f" % (time.time() - t0))
print("\n== OUTAGE")
hung = []
def sel(): t0 = time.time(); r = q("select * from p_a order by id", 60); return "%.1fs %s" % (time.time() - t0, short(r, 500))
print("before:", sel()); sh("service postgresql stop"); print("stopped:", sel()); print("stopped again:", sel()); sh("service postgresql start"); time.sleep(3); print("restarted 1:", sel()); print("restarted 2:", sel())
box = []; t = threading.Thread(target=lambda: box.append(q("select sum(length(v||cast(random() as text))) n from p_big", 120))); t.start(); time.sleep(0.7); sh("su postgres -c \"psql -qc \\\"select pg_terminate_backend(pid) from pg_stat_activity where usename='u'\\\"\""); t.join(); print("backend killed mid-query:", short(box[0], 500))
print("m_a still answers:", short(q("select count(*) n from m_a")))
print("\n== STALL (PostgreSQL paused; admission unlimited, so only threads can block)")
sp.terminate(); sp.wait()
pod = open("spicepod.yaml").read()
keep = [d for d in DS if re.search(r"name: (p_a|m_a)\n", d)]
def ask(name, f):
    t0 = time.time(); r = short(f(), 160); print("   %s: %s %.1fs" % (name, r, time.time() - t0))
def health():
    try: return urllib.request.urlopen("http://127.0.0.1:8090/health", timeout=10).read().decode().strip()
    except Exception as x: return repr(x)
for waiting in (0, 40):
    os.makedirs("/tmp/s%d" % waiting); os.chdir("/tmp/s%d" % waiting)
    open("spicepod.yaml", "w").write("version: v1\nkind: Spicepod\nname: stall\nruntime:\n  query:\n    max_concurrent_queries: 0\ndatasets:\n" + "\n".join(keep) + "\n")
    log = open("spiced.log", "w")
    sp = subprocess.Popen(["/probe/spiced", "--http", "127.0.0.1:8090", "--flight", "127.0.0.1:50051", "--metrics", "127.0.0.1:9090"], stdout=log, stderr=log, env={**os.environ, "NO_COLOR": "1"})
    for _ in range(60):
        time.sleep(1)
        if isinstance(q("select count(*) n from p_a", 5), list) and isinstance(q("select count(*) n from m_a", 5), list): break
    pids = [int(p) for p in sh("pgrep -u postgres").split()]; [os.kill(p, signal.SIGSTOP) for p in pids]
    ts = [threading.Thread(target=lambda: q("select * from p_a", 25)) for _ in range(waiting)]; [t.start() for t in ts]; time.sleep(3)
    print("waiting queries: %d, threads of spiced: %s" % (waiting, sh("ls /proc/%d/task | wc -l" % sp.pid)))
    ask("health", health); ask("select 1", lambda: q("select 1 as x", 10)); ask("MariaDB dataset", lambda: q("select count(*) n from m_a", 10))
    [os.kill(p, signal.SIGCONT) for p in pids]; [t.join() for t in ts]; time.sleep(2); ask("after resuming, PostgreSQL dataset", lambda: q("select count(*) n from p_a", 20))
    if waiting == 0: sp.terminate(); sp.wait()
print("\n== METRICS naming odbc"); m = urllib.request.urlopen("http://127.0.0.1:9090/metrics", timeout=10).read().decode(); print(sorted({x.split("{")[0].split(" ")[0] for x in m.splitlines() if "odbc" in x.lower()}))
print("spiced alive:", sp.poll() is None); sp.terminate()
