-- Queries over remote Spice datasets, read through both connector spellings:
-- `a_*` are `spice.ai:` datasets and `b_*` are `spiceai:` datasets over the
-- same upstream tables. sidecar-default-compat.yaml runs them under every
-- role. PostgreSQL has views of the same names, so it answers each query as
-- written. corpus/sidecar.sql (sidecar-cluster.yaml) has the common point
-- lookups, aggregates, joins and top-k queries; these add the shapes it does
-- not have.

-- A filter with two conditions.
SELECT id, amount FROM b_orders WHERE customer_id = 7 AND amount > 100;

-- An aggregate over decimal and date columns.
SELECT status, count(*) AS n, sum(amount) AS total, min(placed) AS first_placed FROM a_orders GROUP BY status;

-- A join across the two spellings; unmatched and NULL keys stay in a left join.
SELECT count(*) AS n, count(c.id) AS matched FROM a_orders o LEFT JOIN b_customers c ON o.customer_id = c.id;

-- Top-k with every tie broken.
SELECT id, amount FROM b_orders ORDER BY amount DESC, id ASC LIMIT 10;

-- NOT IN over a column with NULLs: a NULL-aware anti join, which a sidecar
-- runs itself over the scans it reads from the upstream.
SELECT count(*) AS n FROM a_customers WHERE id NOT IN (SELECT customer_id FROM a_orders);
