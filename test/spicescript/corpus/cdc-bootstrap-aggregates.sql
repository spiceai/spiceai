-- Queries over `orders` and `lines`, two PostgreSQL CDC datasets whose Cayenne
-- accelerations keep maintained aggregates. Every answer is PostgreSQL's,
-- whether or not a query matches a maintained grouping, and whatever the rows
-- went through: a bulk first load, inserts, updates, key changes, deletes, a
-- truncate, a restart or a kill.

SELECT count(*) AS n FROM orders;
SELECT count(*) AS n FROM lines;
SELECT min(id) AS lo, max(id) AS hi, count(DISTINCT id) AS ids FROM orders;
SELECT sum(amount) AS s, min(amount) AS lo, max(amount) AS hi, avg(amount) AS a, count(*) AS n FROM orders;
-- The groupings the dataset maintains, in the shapes a rewrite matches.
SELECT customer_id, MIN(amount) AS min_a, MAX(amount) AS max_a, SUM(amount) AS sum_a, COUNT(*) AS cnt FROM orders GROUP BY customer_id;
SELECT customer_id, MAX(amount) AS max_a FROM orders GROUP BY customer_id;
SELECT customer_id, MIN(amount) AS min_a FROM orders GROUP BY customer_id;
SELECT customer_id, AVG(amount) AS avg_a FROM orders GROUP BY customer_id;
SELECT customer_id, SUM(amount) AS sum_a, COUNT(*) AS cnt FROM orders GROUP BY customer_id;
SELECT region, SUM(amount) AS sum_a, COUNT(*) AS cnt FROM orders WHERE amount > 50 GROUP BY region;
SELECT region, COUNT(*) AS cnt FROM orders WHERE amount > 50 GROUP BY region;
-- Groupings that nothing maintains, or that differ from one that is.
SELECT region, MIN(amount) AS min_a FROM orders GROUP BY region;
SELECT region, SUM(amount) AS sum_a FROM orders WHERE amount > 10 GROUP BY region;
SELECT customer_id, MIN(amount) AS min_a FROM orders WHERE region = 'eu' GROUP BY customer_id;
SELECT region, customer_id, SUM(amount) AS sum_a, COUNT(*) AS cnt FROM orders GROUP BY region, customer_id;
SELECT placed, SUM(amount) AS sum_a, COUNT(*) AS cnt FROM orders GROUP BY placed;
SELECT placed, MIN(amount) AS min_a, MAX(amount) AS max_a FROM orders GROUP BY placed;
SELECT customer_id, MIN(placed) AS first_day, MAX(placed) AS last_day FROM orders GROUP BY customer_id;
SELECT customer_id, MAX(amount) - MIN(amount) AS spread FROM orders GROUP BY customer_id;
SELECT customer_id, SUM(amount) AS s FROM orders GROUP BY customer_id HAVING SUM(amount) > 100;
SELECT region, count(*) FILTER (WHERE amount > 50) AS big, count(*) AS total FROM orders GROUP BY region;
SELECT customer_id, SUM(amount) AS s FROM orders WHERE amount > 50 GROUP BY customer_id;
SELECT region, AVG(amount) AS a FROM orders WHERE amount > 50 GROUP BY region;
SELECT amount, count(*) AS n FROM orders GROUP BY amount;
SELECT customer_id, sum(amount) AS s FROM orders GROUP BY customer_id ORDER BY s DESC, customer_id LIMIT 5;
SELECT count(DISTINCT customer_id) AS customers, count(DISTINCT region) AS regions FROM orders;
-- Point and range reads.
SELECT id, customer_id, region, amount FROM orders WHERE id IN (1, 2, 3, 7, 11, 22, 53, 106, 200, 1000001, 5000053) ORDER BY id;
SELECT count(*) AS n FROM orders WHERE placed >= DATE '2024-02-01';
SELECT region, sum(amount) AS s FROM orders WHERE placed < DATE '2024-07-05' GROUP BY region;
SELECT sum(amount) AS s FROM orders WHERE customer_id = 3;
-- The second dataset, with its own maintained groupings, and a join across both.
SELECT sku, SUM(qty) AS q, SUM(price) AS p, COUNT(*) AS cnt FROM lines GROUP BY sku;
SELECT order_id, MAX(price) AS hi, MIN(price) AS lo FROM lines GROUP BY order_id;
SELECT sku, AVG(price) AS a FROM lines GROUP BY sku;
SELECT o.region, sum(l.qty) AS q, count(*) AS n FROM orders o JOIN lines l ON l.order_id = o.id GROUP BY o.region;
