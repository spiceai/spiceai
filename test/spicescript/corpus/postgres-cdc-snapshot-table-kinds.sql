SELECT count(*) AS n, sum(id) AS si FROM part_range;
SELECT id, d, v FROM part_range;
SELECT count(*) AS n, sum(id) AS si FROM part_hash;
SELECT id, v FROM part_hash;
-- oracle-sql: SELECT id, v FROM app.orders
SELECT id, v FROM app_orders;
-- oracle-sql: SELECT id, "select", "group", "user" FROM "order"
SELECT id, "select", "group", "user" FROM reserved_table;
-- oracle-sql: SELECT id, "a column", "Another Column" FROM "table with spaces"
SELECT id, "a column", "Another Column" FROM spaced_table;
-- oracle-sql: SELECT id, c1, c2, c250, c499, c500 FROM wide500
SELECT id, c1, c2, c250, c499, c500 FROM wide500;
-- oracle-sql: SELECT count(*) AS n, sum(c1 + c250 + c500) AS s FROM wide500
SELECT count(*) AS n, sum(c1 + c250 + c500) AS s FROM wide500;
SELECT count(*) AS n, sum(v) AS sv, count(DISTINCT k) AS ks FROM two_million;
SELECT k, count(*) AS n, sum(v) AS sv FROM two_million GROUP BY k;
SELECT id, k, v FROM two_million WHERE id <= 2000 OR id > 9999000;
