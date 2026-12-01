-- DuckDB connector SQL semantics, including numeric and NULL boundaries.
-- Expected rows come from the standalone DuckDB CLI.

SELECT id FROM diff_items WHERE grp = 2;

SELECT id FROM diff_items WHERE grp <> 2;

SELECT id FROM diff_items WHERE grp IS NULL;

SELECT id FROM diff_items WHERE grp IS NOT NULL;

SELECT id FROM diff_items WHERE grp IN (1, 3);

SELECT id FROM diff_items WHERE grp NOT IN (1, 3);

-- expect-empty
SELECT id FROM diff_items WHERE grp NOT IN (1, NULL);

SELECT id FROM diff_items WHERE grp BETWEEN 2 AND 4;

SELECT id FROM diff_items WHERE grp IS DISTINCT FROM 2;

SELECT id FROM diff_items WHERE grp IS NOT DISTINCT FROM NULL;

SELECT id FROM diff_items WHERE NOT (grp = 1 OR grp IS NULL);

SELECT id FROM diff_items WHERE (grp = 1 OR qty > 10) AND name IS NOT NULL;

SELECT id FROM diff_items WHERE COALESCE(grp, -1) = -1;

SELECT id FROM diff_items WHERE CASE WHEN grp > 2 THEN 'hi' ELSE 'lo' END = 'lo';

SELECT id FROM diff_items WHERE qty > 0;

SELECT id FROM diff_items WHERE qty >= 9223372036854775807;

SELECT id FROM diff_items WHERE qty < -9223372036854775807;

SELECT id FROM diff_items WHERE qty = 2147483648;

SELECT id FROM diff_items WHERE qty < -2147483648;

SELECT id FROM diff_items WHERE qty % 2 = 1;

SELECT id FROM diff_items WHERE qty % 2 = -1;

-- oracle-sql: SELECT id FROM diff_items WHERE grp // 2 = 1
SELECT id FROM diff_items WHERE grp / 2 = 1;

-- oracle-sql: SELECT id, qty // 4 FROM diff_items WHERE qty BETWEEN -100 AND 100
SELECT id, qty / 4 FROM diff_items WHERE qty BETWEEN -100 AND 100;

SELECT id, qty + 1 FROM diff_items WHERE qty BETWEEN -100 AND 100;

SELECT id, abs(qty) FROM diff_items WHERE qty > -100 AND qty < 100;

SELECT id FROM diff_items WHERE name = 'apple';

SELECT id FROM diff_items WHERE name = '';

SELECT id FROM diff_items WHERE name <> 'apple';

SELECT id FROM diff_items WHERE name > 'a';

SELECT id FROM diff_items WHERE name < 'B';

SELECT id FROM diff_items WHERE name LIKE 'a%';

SELECT id FROM diff_items WHERE name LIKE 'a_b';

SELECT id FROM diff_items WHERE name NOT LIKE '%a%';

SELECT id FROM diff_items WHERE name ILIKE 'APPLE';

SELECT id FROM diff_items WHERE name LIKE '%''%';

SELECT id FROM diff_items WHERE upper(name) = 'ZETA';

SELECT id FROM diff_items WHERE lower(name) = 'apple';

SELECT id FROM diff_items WHERE trim(name) = 'padded';

SELECT id FROM diff_items WHERE length(name) > 5;

SELECT id, length(name) FROM diff_items;

SELECT id, name FROM diff_items;

SELECT id, substr(name, 2, 3) FROM diff_items;

SELECT id, strpos(name, 'a') FROM diff_items;

SELECT id, name || '-' || CAST(grp AS VARCHAR) FROM diff_items;

SELECT min(name), max(name) FROM diff_items;

SELECT grp, min(name), max(name) FROM diff_items GROUP BY grp;

SELECT name, count(*) FROM diff_items GROUP BY name;

SELECT id FROM diff_items WHERE price > 2.00;

SELECT id FROM diff_items WHERE price = 1.5;

SELECT id FROM diff_items WHERE price < 0;

SELECT id FROM diff_items WHERE price >= 99999999.99;

SELECT id, CAST(price AS VARCHAR) FROM diff_items;

SELECT CAST(sum(price) AS VARCHAR) FROM diff_items;

SELECT grp, CAST(sum(price) AS VARCHAR) FROM diff_items GROUP BY grp;

SELECT id FROM diff_items WHERE score > 0;

SELECT id FROM diff_items WHERE score < 0;

SELECT id FROM diff_items WHERE score = 0;

SELECT id FROM diff_items WHERE score = 3.0;

SELECT id FROM diff_items WHERE score BETWEEN -10 AND 10;

SELECT id FROM diff_items WHERE isnan(score);

SELECT id FROM diff_items WHERE score IS NULL;

-- comparison: exact
SELECT id, score FROM diff_items;

-- comparison: exact
SELECT id, score * 2 FROM diff_items WHERE score BETWEEN -10 AND 10;

SELECT id FROM diff_items WHERE flag;

SELECT id FROM diff_items WHERE NOT flag;

SELECT id FROM diff_items WHERE flag IS NOT TRUE;

SELECT id FROM diff_items WHERE flag IS DISTINCT FROM true;

SELECT id, CASE WHEN flag THEN 1 WHEN NOT flag THEN 0 END FROM diff_items;

SELECT id FROM diff_items WHERE d >= DATE '2024-01-01';

SELECT id FROM diff_items WHERE d BETWEEN DATE '2024-02-01' AND DATE '2024-02-29';

SELECT id FROM diff_items WHERE d < DATE '2000-01-01';

SELECT id, CAST(d AS VARCHAR) FROM diff_items;

SELECT id, d, ts FROM diff_items;

SELECT id FROM diff_items WHERE ts > TIMESTAMP '2024-02-29 12:30:00';

SELECT id FROM diff_items WHERE ts >= TIMESTAMP '2024-02-29 12:30:00.5';

SELECT id FROM diff_items WHERE ts < TIMESTAMP '2000-01-01 00:00:00';

SELECT id FROM diff_items WHERE ts > TIMESTAMP '1999-12-31 23:59:59.999998';

SELECT id FROM diff_items WHERE ts IS NULL;

SELECT count(*), count(grp), count(DISTINCT grp), sum(grp), min(grp), max(grp), count(name), count(DISTINCT name) FROM diff_items;

SELECT grp, count(*), sum(qty) FROM diff_items WHERE qty BETWEEN -100 AND 100 GROUP BY grp;

SELECT grp, count(*) FROM diff_items GROUP BY grp HAVING count(*) > 1;

SELECT DISTINCT grp FROM diff_items;

SELECT count(*) FROM diff_items WHERE name IS NULL;

SELECT min(qty), max(qty), min(d), max(d), min(ts), max(ts) FROM diff_items;

SELECT count(*) FROM diff_items WHERE grp > 100;

-- expect-empty
SELECT grp, count(*) FROM diff_items WHERE grp > 100 GROUP BY grp;

SELECT id, qty FROM diff_items ORDER BY qty DESC NULLS LAST, id;

SELECT id, qty FROM diff_items ORDER BY qty ASC NULLS FIRST, id;

SELECT id, grp FROM diff_items ORDER BY grp ASC NULLS FIRST, id LIMIT 5;

SELECT id, grp FROM diff_items ORDER BY grp DESC NULLS LAST, id DESC LIMIT 5;

-- comparison: exact
SELECT id, price FROM diff_items ORDER BY price DESC NULLS FIRST, id LIMIT 4;

SELECT id, ts FROM diff_items ORDER BY ts ASC NULLS LAST, id LIMIT 6;

SELECT id, name FROM diff_items ORDER BY name ASC NULLS FIRST, id;

SELECT id, name FROM diff_items ORDER BY name DESC NULLS LAST, id LIMIT 7;

SELECT id FROM diff_items ORDER BY id LIMIT 3 OFFSET 2;

SELECT id, name FROM diff_items WHERE name IS NOT NULL ORDER BY id DESC LIMIT 4;

SELECT id FROM diff_items WHERE grp IN (SELECT grp FROM diff_regions);

SELECT id FROM diff_items WHERE grp NOT IN (SELECT grp FROM diff_regions WHERE grp IS NOT NULL);

SELECT id FROM diff_items i WHERE EXISTS (SELECT 1 FROM diff_regions r WHERE r.grp = i.grp);

SELECT i.id, r.region FROM diff_items i JOIN diff_regions r ON i.grp = r.grp;

SELECT i.id, r.region FROM diff_items i LEFT JOIN diff_regions r ON i.grp = r.grp;

SELECT i.id, r.region FROM diff_items i RIGHT JOIN diff_regions r ON i.grp = r.grp;

SELECT i.id, r.region FROM diff_items i FULL JOIN diff_regions r ON i.grp = r.grp;

SELECT r.region, count(i.id) FROM diff_regions r LEFT JOIN diff_items i ON i.grp = r.grp GROUP BY r.region;

SELECT grp FROM diff_items UNION SELECT grp FROM diff_regions;

SELECT grp FROM diff_items UNION ALL SELECT grp FROM diff_regions;

SELECT grp FROM diff_items INTERSECT SELECT grp FROM diff_regions;

SELECT grp FROM diff_items EXCEPT SELECT grp FROM diff_regions;

SELECT id, row_number() OVER (PARTITION BY grp ORDER BY id) FROM diff_items;

SELECT id, sum(qty) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM diff_items WHERE qty BETWEEN -100 AND 100;

SELECT id, count(*) OVER (PARTITION BY grp) FROM diff_items;
