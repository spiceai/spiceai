-- Queries over remote Spice datasets, read through both connector spellings:
-- `a_*` are `spice.ai:` datasets and `b_*` are `spiceai:` datasets over the
-- same upstream tables. sidecar-default-compat.yaml runs them under every
-- role. PostgreSQL has views of the same names, so it answers each query as
-- written.

-- Point lookups, filters and a miss.
SELECT id, customer_id, amount, status, placed FROM a_orders WHERE id = 1234;
SELECT id, customer_id, amount, status, placed FROM b_orders WHERE id = 1234;
SELECT id, amount FROM a_orders WHERE customer_id = 7 AND amount > 100;
SELECT id, amount FROM b_orders WHERE customer_id = 7 AND amount > 100;
-- expect-empty
SELECT amount FROM a_orders WHERE id = -1;
-- expect-empty
SELECT amount FROM b_orders WHERE id = -1;

-- Aggregates, NULL groups included.
SELECT status, count(*) AS n, sum(amount) AS total, min(placed) AS first_placed FROM a_orders GROUP BY status;
SELECT status, count(*) AS n, sum(amount) AS total, min(placed) AS first_placed FROM b_orders GROUP BY status;
SELECT region, count(*) AS n, count(tier) AS with_tier FROM a_customers GROUP BY region;
SELECT region, count(*) AS n, count(tier) AS with_tier FROM b_customers GROUP BY region;

-- Joins in one spelling, and across the two spellings.
SELECT c.region, count(*) AS n, sum(o.amount) AS total FROM a_orders o JOIN a_customers c ON o.customer_id = c.id GROUP BY c.region;
SELECT c.region, count(*) AS n, sum(o.amount) AS total FROM b_orders o JOIN b_customers c ON o.customer_id = c.id GROUP BY c.region;
SELECT count(*) AS n, count(c.id) AS matched FROM a_orders o LEFT JOIN b_customers c ON o.customer_id = c.id;

-- Top-k with every tie broken.
SELECT id, amount FROM a_orders ORDER BY amount DESC, id ASC LIMIT 10;
SELECT id, amount FROM b_orders ORDER BY amount DESC, id ASC LIMIT 10;

-- NOT IN over a column with NULLs: a NULL-aware anti join, which a sidecar
-- runs itself over the scans it reads from the upstream.
SELECT count(*) AS n FROM a_customers WHERE id NOT IN (SELECT customer_id FROM a_orders);
SELECT count(*) AS n FROM b_customers WHERE id NOT IN (SELECT customer_id FROM b_orders WHERE customer_id IS NOT NULL);
