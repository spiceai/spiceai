-- Queries over `t`, a PostgreSQL CDC dataset whose primary key columns are a
-- type under test. `i` is a plain column that names the row's key, so the
-- answers can be checked without ordering on `k`, whose order differs between
-- PostgreSQL's collation and Spice's for some types.

SELECT count(*) AS n FROM t;
SELECT i, k, c, n, v FROM t;
SELECT count(DISTINCT k) AS keys, count(DISTINCT i) AS ids FROM t;
SELECT c, count(*) AS cnt, sum(n) AS s FROM t GROUP BY c;
SELECT n, count(*) AS cnt, min(i) AS lo, max(i) AS hi FROM t GROUP BY n;
SELECT count(*) AS nulls FROM t WHERE v IS NULL;
SELECT i, k FROM t WHERE i % 5 = 0 ORDER BY i;
SELECT i, k, c FROM t WHERE i IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 100001, 100002, 100005, 100010) ORDER BY i;
SELECT i, n, v FROM t WHERE n = 3 ORDER BY i;
SELECT sum(i) AS s FROM t;
SELECT min(i) AS lo, max(i) AS hi, count(*) AS n FROM t WHERE i >= 100000;
SELECT count(*) AS n FROM t WHERE i < 100000;
-- Equality and membership on the key.
SELECT i FROM t WHERE k = (SELECT k FROM t WHERE i = (SELECT min(i) FROM t));
SELECT i FROM t WHERE k = (SELECT k FROM t WHERE i = (SELECT max(i) FROM t));
SELECT count(*) AS n FROM t WHERE k IN (SELECT k FROM t WHERE i % 2 = 0);
SELECT count(*) AS n FROM t WHERE k NOT IN (SELECT k FROM t WHERE i % 3 = 0);
SELECT count(*) AS n FROM t a JOIN t b ON a.k = b.k;
SELECT count(*) AS n FROM t a JOIN t b ON a.k = b.k AND a.c = b.c;
SELECT a.c, count(*) AS n FROM t a JOIN t b ON a.k = b.k GROUP BY a.c;
SELECT count(*) AS n FROM t WHERE k IS NOT NULL AND c IS NOT NULL;
SELECT n, count(*) AS cnt FROM t GROUP BY n HAVING count(*) > 1;
SELECT c, n, count(*) AS cnt FROM t GROUP BY c, n;
SELECT count(*) AS n FROM t WHERE n < 0;
SELECT i, v FROM t WHERE v ~ '^(v|uv|back|txn|down|again)' ORDER BY i;
