-- Query shapes a federated SQL source answers whole: each must reach the
-- source as one statement carrying the shape (the fragments leave out
-- identifier quoting, which differs by source), and answer as the oracle.

-- A filter, and only the columns read.
-- sends federated: > 10
-- sends adbc: > 10
-- keeps federated: big
-- keeps adbc: big
SELECT id, i FROM t WHERE i > 10;
-- keeps federated: WHERE
-- keeps adbc: WHERE
-- keeps federated: big
-- keeps adbc: big
SELECT id FROM t;
-- A limit, alone and under ORDER BY, with OFFSET. The sort names its NULL
-- placement, which both sources can state: MySQL cannot place NULLs first in a
-- descending sort, so Spice keeps `ORDER BY f DESC` (NULLS FIRST) local there.
-- sends federated: LIMIT 5
-- sends adbc: LIMIT 5
SELECT count(*) AS n FROM (SELECT id, s FROM t LIMIT 5) AS l;
-- sends federated: ORDER BY
-- sends adbc: ORDER BY
-- sends federated: LIMIT 7
-- sends adbc: LIMIT 7
SELECT id, f FROM t ORDER BY f DESC NULLS LAST, id LIMIT 7;
-- sends federated: LIMIT 5 OFFSET 10
-- sends adbc: LIMIT 5 OFFSET 10
SELECT id FROM t ORDER BY id LIMIT 5 OFFSET 10;
-- Aggregates.
-- sends federated: GROUP BY
-- sends adbc: GROUP BY
-- sends federated: sum(
-- sends adbc: sum(
SELECT s, count(*) AS n, sum(i) AS si FROM t GROUP BY s;
-- sends federated: count(1)
-- sends adbc: count(1)
-- keeps federated: id
-- keeps adbc: id
SELECT count(*) AS n FROM t;
-- sends federated: DISTINCT
-- sends adbc: DISTINCT
SELECT DISTINCT s FROM t;
-- A join of two tables of the same source, and a subquery.
-- sends federated: INNER JOIN
-- sends adbc: INNER JOIN
-- sends federated: = 'red'
-- sends adbc: = 'red'
SELECT t.id, u.label FROM t JOIN u ON t.id = u.t_id WHERE u.label = 'red';
-- sends federated: IN (SELECT
-- sends adbc: IN (SELECT
SELECT id FROM t WHERE id IN (SELECT t_id FROM u WHERE label = 'blue');
-- Expressions.
-- sends federated: CASE WHEN
-- sends adbc: CASE WHEN
SELECT id, CASE WHEN i > 0 THEN 'pos' WHEN i < 0 THEN 'neg' ELSE 'zero' END AS sign FROM t;
-- sends federated: LIKE 'a%'
-- sends adbc: LIKE 'a%'
SELECT id FROM t WHERE s LIKE 'a%';
-- sends federated: 2024-07-01
-- sends adbc: 2024-07-01
SELECT id FROM t WHERE dt >= DATE '2024-06-01' AND dt < DATE '2024-07-01';
-- sends federated: IS NULL
-- sends adbc: IS NULL
SELECT id FROM t WHERE i IS NULL;
-- sends federated: BETWEEN -5 AND 5
-- sends adbc: BETWEEN -5 AND 5
SELECT id FROM t WHERE i BETWEEN -5 AND 5 AND s IS NOT NULL;
-- A window function.
-- sends federated: row_number() OVER (PARTITION BY
-- sends adbc: row_number() OVER (PARTITION BY
SELECT id, row_number() OVER (PARTITION BY s ORDER BY id) AS rn FROM t;
-- round of a cast to a decimal rounds the cast value: PostgreSQL is sent the
-- cast as written, so 1.45 rounds to one place (1.5) and then to 2, not to 1.
-- MySQL rounds a float to a decimal by its shortest text, so Spice makes the cast there.
-- sends backend=postgres&federated: round(
-- sends backend=duckdb&federated: round(
-- sends backend=ducklake&federated: round(
-- sends adbc: round(
-- keeps backend=mysql: round(
-- sends backend=postgres&federated: DECIMAL(10,1)
-- sends backend=duckdb&federated: DECIMAL(10,1)
-- sends backend=ducklake&federated: DECIMAL(10,1)
-- sends adbc: DECIMAL(10,1)
-- keeps backend=mysql: DECIMAL(10,1)
SELECT id, round(CAST(f AS DECIMAL(10,1)), 0) AS r FROM t;
