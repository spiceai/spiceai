-- Operators and aggregates whose SQL means something else on some backends,
-- answered with DataFusion's semantics. The reference is PostgreSQL, which
-- shares those semantics or is given its own spelling (`-- oracle-sql:`).
-- Same rules as pushdown.sql otherwise: no collation-dependent comparison and
-- ORDER BY only on non-null unique keys.

-- `||` concatenates, and is NULL when either side is (#16225).
SELECT id, s || 'x' FROM t;
SELECT id, coalesce(s, '') || ', ' || coalesce(s, '') FROM t;
SELECT id, 'n' || id FROM t WHERE id < 50;
SELECT id FROM t WHERE s || '!' = 'banana!';
SELECT id FROM t WHERE char_length(s || s) = 10;

-- Integer `/` truncates toward zero and `%` keeps the dividend's sign (#16226).
SELECT id, a / 3, a % 3, a / -2, a % -2 FROM w;
SELECT id, a / -1, a % -1 FROM w;
SELECT id, c / 3, c % 7, c / -4 FROM w;
SELECT id, a / k, a % k FROM w WHERE k <> 0;
SELECT id, c / k FROM w WHERE k <> 0;
SELECT id FROM w WHERE CASE WHEN k <> 0 THEN a / k END > 1;
SELECT id FROM w WHERE CASE WHEN k > 0 THEN a / k ELSE NULL END > 1.2;
SELECT id FROM w WHERE c / 1000000000000000000 > 1;
SELECT a / 4, count(*) FROM w GROUP BY a / 4;
SELECT id, a / k / 3.0 * 100 FROM w WHERE k <> 0;
-- A float literal divides as a float.
SELECT id, a / 30000.0, a * 0.25 FROM w;
-- A decimal quotient keeps 4 more digits of scale than the dividend, truncated.
-- The text compares every digit, which the float tolerance would not.
SELECT id, dd / e FROM w;
-- oracle-sql: SELECT id, CAST(trunc(dd / e, 6) AS text) FROM w
SELECT id, CAST(dd / e AS VARCHAR) FROM w;

-- `stddev` and `var` are the sample figures; a sample figure over one row,
-- and every figure over no rows, is NULL (#16227).
SELECT g, stddev(x), stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) FROM w GROUP BY g;
-- oracle-sql: SELECT g, variance(x), variance(x), var_pop(x), stddev_samp(a), variance(a) FROM w GROUP BY g
SELECT g, var(x), var_sample(x), var_population(x), stddev(a), var(a) FROM w GROUP BY g;
SELECT stddev(x), stddev_pop(x), var_samp(x), var_pop(x) FROM w;
SELECT stddev(f), stddev_pop(f), var_samp(f), var_pop(f) FROM t WHERE id < 0;
SELECT id, stddev(x) OVER (PARTITION BY g), var_samp(x) OVER (PARTITION BY g) FROM w;
SELECT id, stddev_pop(x) OVER (PARTITION BY g), var_pop(x) OVER (PARTITION BY g) FROM w;
SELECT g, stddev(DISTINCT x), var_samp(DISTINCT x), stddev_pop(DISTINCT x), var_pop(DISTINCT x) FROM w GROUP BY g;
-- Two DISTINCT arguments keep `SingleDistinctToGroupBy` from rewriting the
-- DISTINCTs into a GROUP BY, so `bit_xor(DISTINCT a)` runs on its distinct
-- accumulator wherever it is computed locally.
SELECT g, bit_xor(DISTINCT a), count(DISTINCT k), sum(DISTINCT a) FROM w GROUP BY g;
-- PostgreSQL has no DISTINCT in a window function.
-- oracle-sql: SELECT w.id, d.n FROM w JOIN (SELECT g, count(DISTINCT x) AS n FROM w GROUP BY g) AS d ON w.g = d.g
SELECT id, count(DISTINCT x) OVER (PARTITION BY g) FROM w;

-- A float constant compared with a decimal compares as a decimal: the decimal
-- its literal spells, or its float value rounded to the comparison's scale, so
-- `0.06 + 0.01` is 0.07 and not the double 0.06999999999999999.
SELECT id FROM q WHERE disc BETWEEN 0.06 - 0.01 AND 0.06 + 0.01;
SELECT id FROM q WHERE disc = 0.1 + 0.2 - 0.23;
SELECT id FROM q WHERE disc IN (0.05, 0.03 + 0.04);
SELECT id FROM q WHERE 0.06 + 0.01 <= disc;
SELECT id FROM q WHERE disc <> 0.07;
-- Beside a decimal of a larger scale, the float constant still rounds at the
-- scale of its own comparison with the column: rounded at scale 20, the double
-- `0.06 + 0.01` would stay below 0.07 and `0.1 - 0.03` above it.
SELECT id FROM q WHERE disc BETWEEN CAST(0 AS DECIMAL(38, 20)) AND 0.06 + 0.01;
SELECT id FROM q WHERE disc BETWEEN 0.1 - 0.03 AND CAST(1 AS DECIMAL(38, 20));
SELECT id FROM q WHERE disc IN (CAST(0 AS DECIMAL(38, 20)), 0.06 + 0.01);

-- Two minus signs are sent with a parenthesis between them: `--` starts a comment
-- in the source's SQL and dropped the rest of the line. `default`: a
-- sidecar sends no SQL to a source.
-- sends backend=postgres&default: -(-
SELECT id, -(-a) FROM w;
-- sends backend=postgres&default: -(-
SELECT id FROM w WHERE -(-a) > 15;
SELECT id FROM w WHERE -(-a) > 15 AND p <> 'abc';
SELECT id, -(-(-a)), -(-c) FROM w WHERE -(-k) < 0;

-- An alias that holds a quote character reaches the source unchanged: each
-- quote is doubled inside the quoted identifier.
SELECT id, a AS "x""y", a AS "it's", k AS "a\""b" FROM w;
SELECT id, "x""y" FROM (SELECT id, a AS "x""y" FROM w) AS s WHERE "x""y" > 10;
SELECT id, "it's" FROM (SELECT id, k AS "it's" FROM w) AS s WHERE "it's" < 0;
SELECT "a\""b", count(*) FROM (SELECT k AS "a\""b" FROM w) AS s GROUP BY "a\""b";

-- SIMILAR TO is the SQL standard's match of the whole value (`_`, `%`, `|`,
-- groups, a literal `.`), computed by Spice: DuckDB's unparsed form was a LIKE.
-- plan-has backend=duckdb: ~ ^(?:
-- keeps backend=duckdb: LIKE
SELECT id FROM w WHERE p SIMILAR TO 'b%';
SELECT id FROM w WHERE p SIMILAR TO 'a(_|b)c';
SELECT id FROM w WHERE p SIMILAR TO '(a|b)[b-d]%';
SELECT id FROM w WHERE p SIMILAR TO 'b.x';
SELECT id FROM w WHERE p NOT SIMILAR TO '%c';
-- A backslash in a LIKE pattern escapes the next character, without ESCAPE;
-- DuckDB reads it literally, so such a pattern is computed by Spice there.
-- keeps backend=duckdb: LIKE
SELECT id FROM w WHERE p LIKE 'a\%c';
SELECT id FROM w WHERE p LIKE 'a\_c';
SELECT id FROM w WHERE p LIKE 'a\\%';
SELECT id FROM w WHERE p NOT LIKE '%\\';
SELECT id FROM w WHERE p LIKE 'a_c';
-- oracle-sql: SELECT id, cardinality(ARRAY[a, k, g]) FROM w
SELECT id, cardinality(make_array(a, k, g)) FROM w;

-- A decimal quotient is exact to its scale. DuckDB divides a decimal as a
-- DOUBLE, so the division is computed by Spice there.
-- oracle-sql: SELECT id, CAST(trunc(dd / 7, 6) AS text) FROM w
-- keeps backend=duckdb: / 7
SELECT id, CAST(dd / 7 AS VARCHAR) FROM w;
-- oracle-sql: SELECT id, CAST(trunc(CAST(big AS numeric(38, 20)) / 7, 14) AS text) FROM t
-- keeps backend=duckdb: / 7
SELECT id, CAST(CAST(big AS DECIMAL(38, 10)) / 7 AS VARCHAR) FROM t;
-- oracle-sql: SELECT id, CAST(trunc(CAST(big AS numeric(38, 20)) / d, 14) AS text) FROM t WHERE d <> 0
SELECT id, CAST(CAST(big AS DECIMAL(38, 10)) / CAST(d AS DECIMAL(38, 10)) AS VARCHAR) FROM t WHERE d <> 0;
