-- Queries over `m`, a PostgreSQL CDC dataset whose maintained aggregates run
-- over NULLs, decimals, floats, negative and extreme values, and NULL group
-- keys. Every answer is PostgreSQL's.

SELECT count(*) AS n FROM m;
SELECT count(*) AS n, count(d) AS d, count(f) AS f, count(s) AS s, count(g) AS g FROM m;
SELECT g, count(*) AS cnt, count(d) AS cd, sum(d) AS sd, min(d) AS lo, max(d) AS hi, avg(d) AS ad FROM m GROUP BY g;
SELECT g, count(*) AS cnt, sum(s) AS ss, min(s) AS lo, max(s) AS hi FROM m GROUP BY g;
SELECT g, sum(f) AS sf, avg(f) AS af FROM m GROUP BY g;
SELECT g, sum(b) AS sb, min(b) AS lo, max(b) AS hi FROM m GROUP BY g;
SELECT g, count(*) AS cnt FROM m WHERE d > 0 GROUP BY g;
SELECT g, sum(d) AS sd, count(*) AS cnt FROM m WHERE d > 0 GROUP BY g;
SELECT s, count(*) AS cnt, sum(d) AS sd FROM m GROUP BY s;
SELECT g IS NULL AS no_group, count(*) AS cnt, sum(d) AS sd FROM m GROUP BY g IS NULL;
SELECT count(*) AS n FROM m WHERE g IS NULL;
SELECT count(*) AS n FROM m WHERE d IS NULL;
SELECT min(d) AS lo, max(d) AS hi, sum(d) AS sd, avg(d) AS ad FROM m;
SELECT min(s) AS lo, max(s) AS hi, sum(s) AS ss FROM m;
SELECT min(b) AS lo, max(b) AS hi FROM m;
SELECT id, g, d, f, s, b FROM m WHERE id IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 90000001, 90000002, 90000003) ORDER BY id;
SELECT g, count(*) AS cnt FROM m GROUP BY g HAVING count(*) >= 1;
SELECT g, min(id) AS lo, max(id) AS hi FROM m GROUP BY g;
