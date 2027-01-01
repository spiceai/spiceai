-- PostgreSQL has its own format language.
-- oracle-sql: SELECT id, to_char(ts, 'YYYY-MM-DD') FROM t
-- keeps federated: to_char
SELECT id, to_char(ts, '%Y-%m-%d') FROM t;

-- oracle-sql: SELECT id FROM t WHERE to_char(ts, 'YYYY') = '2024'
-- keeps federated: to_char
SELECT id FROM t WHERE to_char(ts, '%Y') = '2024';

-- oracle-sql: SELECT id, CAST(floor(extract(epoch FROM ts)) AS bigint) FROM t
-- keeps federated: to_unixtime
SELECT id, to_unixtime(ts) FROM t;

-- PostgreSQL's concat skips a NULL argument.
-- oracle-sql: SELECT id, s || '-x' FROM t
-- keeps federated: concat
SELECT id, concat(s, '-x') FROM t;

-- `\b` is a backspace in PostgreSQL, and `.` matches a newline.
-- oracle-sql: SELECT id FROM t WHERE s ~ '\yfoo\y'
-- keeps federated: foo
SELECT id FROM t WHERE s ~ '\bfoo\b';

-- oracle-sql: SELECT id FROM t WHERE s ~* '\yfoo\y'
-- keeps federated: foo
SELECT id FROM t WHERE s ~* '\bfoo\b';

-- oracle-sql: SELECT id FROM t WHERE s !~ '\yfoo\y'
-- keeps federated: foo
SELECT id FROM t WHERE s !~ '\bfoo\b';

-- oracle-sql: SELECT id, s ~ 'a[^\n]b' FROM t
-- keeps federated: a.b
SELECT id, regexp_like(s, 'a.b') FROM t;

-- oracle-sql: SELECT id, regexp_replace(s, '(o+)', '<\1>') FROM t
-- keeps federated: regexp_replace
SELECT id, regexp_replace(s, '(o+)', '<$1>') FROM t;

-- oracle-sql: SELECT id, encode(convert_to(s, 'UTF8'), 'hex') FROM t
-- keeps federated: encode
SELECT id, encode(s, 'hex') FROM t;

-- oracle-sql: SELECT id, encode(sha256(convert_to(s, 'UTF8')), 'hex') FROM t
-- keeps federated: sha256
SELECT id, encode(sha256(s), 'hex') FROM t;

-- oracle-sql: SELECT id, coalesce(i, 0) FROM t
-- keeps federated: nvl
SELECT id, nvl(i, 0) FROM t;

-- oracle-sql: SELECT id, CAST(sign(f) AS double precision) FROM t
-- keeps federated: signum
SELECT id, signum(f) FROM t;

-- oracle-sql: SELECT id, CAST(trunc(CAST(f AS numeric), 1) AS double precision) FROM t
-- keeps federated: trunc
SELECT id, trunc(f, 1) FROM t;

-- PostgreSQL rounds a float in decimal, to 0.29. The float nearest 0.285 is below it.
-- oracle-sql: SELECT id, CAST(0.28 AS double precision) FROM t WHERE id = 5
-- keeps federated: round
SELECT id, round(f, 2) FROM t WHERE id = 5;

-- oracle-sql: SELECT count(*) FROM t WHERE id = 1 AND 0.49999999999999994 < 0.5
-- keeps federated: round
SELECT count(*) FROM t WHERE id = 1 AND round(f * 0 + 0.49999999999999994) = 0;

-- The minutes of a difference are all of them, not the minutes within the hour.
-- oracle-sql: SELECT id FROM t WHERE extract(epoch FROM ts - timestamp '2024-03-15') / 60 >= 60
-- keeps federated: date_part
SELECT id FROM t WHERE date_part('minute', ts - timestamp '2024-03-15 00:00:00') >= 60;

-- oracle-sql: SELECT id, date_bin('15 minutes', ts, timestamp '1970-01-01') FROM t
-- keeps federated: date_bin
SELECT id, date_bin(INTERVAL '15 minutes', ts) FROM t;

-- PostgreSQL's date_part keeps the fraction of a second, and is not an integer.
-- oracle-sql: SELECT id FROM t WHERE floor(date_part('second', ts)) = 56
-- keeps federated: date_part
SELECT id FROM t WHERE date_part('second', ts) = 56;

-- oracle-sql: SELECT id FROM t WHERE floor(date_part('year', ts) / 4) * 4 = date_part('year', ts)
-- keeps federated: date_part
SELECT id FROM t WHERE date_part('year', ts) / 4 * 4 = date_part('year', ts);

-- oracle-sql: SELECT id FROM t WHERE floor((date_part('year', ts) + 1) / 4) = 506
-- keeps federated: date_part
SELECT id FROM t WHERE (date_part('year', ts) + 1) / 4 = 506;

-- oracle-sql: SELECT div(CAST(date_part('year', ts) AS numeric), 4) = 505, count(*) FROM t WHERE id = 4 GROUP BY date_part('year', ts)
-- keeps federated: / 4
SELECT date_part('year', ts) / 4 = 505, count(*) FROM t WHERE id = 4 GROUP BY date_part('year', ts);

-- The sum of a bigint is a numeric in PostgreSQL.
-- oracle-sql: SELECT "Grp", div(sum(i), 2) * 2 = sum(i) FROM t GROUP BY "Grp"
-- keeps federated: / 2
SELECT "Grp", sum(i) / 2 * 2 = sum(i) FROM t GROUP BY "Grp";

-- oracle-sql: SELECT id, div(sum(i) OVER (ORDER BY id), 2) * 2 = sum(i) OVER (ORDER BY id) FROM t
-- keeps federated: / 2
SELECT id, sum(i) OVER (ORDER BY id) / 2 * 2 = sum(i) OVER (ORDER BY id) FROM t;

-- oracle-sql: SELECT id FROM t WHERE i / 2 = 2
-- keeps federated: round
SELECT id FROM t WHERE round(i, 0) / 2 = 2;

-- oracle-sql: SELECT id, to_hex(CAST(-id AS bigint)) FROM t
-- keeps federated: to_hex
SELECT id, to_hex(0 - id) FROM t;

-- oracle-sql: SELECT id, to_hex(CAST(-id AS bigint)) FROM t
-- keeps federated: to_hex
SELECT id, to_hex(-id) FROM t;

-- oracle-sql: SELECT count(*) FROM t WHERE i IS NOT NULL AND s IS NOT NULL
-- keeps federated: count
SELECT count(i, s) FROM t;

-- oracle-sql: SELECT id, count(CASE WHEN s IS NOT NULL THEN i END) OVER (PARTITION BY "Grp") FROM t
-- keeps federated: count
SELECT id, count(i, s) OVER (PARTITION BY "Grp") FROM t;

-- PostgreSQL's percentile_cont needs WITHIN GROUP, and does not run over a window.
-- oracle-sql: SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY f) FROM t
-- keeps federated: percentile_cont
SELECT percentile_cont(f, 0.5) FROM t;

-- oracle-sql: SELECT id, (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY f) FROM t) FROM t
-- keeps federated: percentile_cont
SELECT id, percentile_cont(f, 0.5) OVER () FROM t;

-- PostgreSQL takes only a positive position. -1 is the last row of the frame.
-- oracle-sql: SELECT id, last_value(i) OVER (ORDER BY id) FROM t
-- keeps federated: nth_value
SELECT id, nth_value(i, -1) OVER (ORDER BY id) FROM t;

-- oracle-sql: SELECT id, date_trunc('quarter', ts) FROM t
-- keeps federated: date_trunc
SELECT id, date_trunc('quarters', ts) FROM t;

-- oracle-sql: SELECT id, date_trunc('month', ts) FROM t
-- keeps federated: date_bin
SELECT id, date_bin(INTERVAL '1 month', ts, TIMESTAMP '1970-01-01') FROM t;

-- PostgreSQL drops the fraction of a microsecond from a stride. A bin of 2400 ns starts before the row's time.
-- oracle-sql: SELECT true
-- keeps federated: date_bin
SELECT date_bin(INTERVAL '0.0000024 seconds', ts, TIMESTAMP '1970-01-01') < ts FROM t WHERE id = 5;

-- PostgreSQL has none of these aggregates.
-- oracle-sql: SELECT "Grp", count(DISTINCT i) FROM t GROUP BY "Grp"
-- keeps federated: approx_distinct
SELECT "Grp", approx_distinct(i) FROM t GROUP BY "Grp";

-- oracle-sql: SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY f) FROM t
-- keeps federated: median
SELECT median(f) FROM t;

-- oracle-sql: SELECT max(i) FROM t WHERE id = 4
-- keeps federated: first_value
SELECT first_value(i) FROM t WHERE id = 4;

-- Both engines evaluate these alike, so PostgreSQL is still sent them.
-- sends federated: date_trunc
SELECT date_trunc('month', ts) AS m, count(*), sum(i) FROM t GROUP BY date_trunc('month', ts);

-- sends federated: date_part
SELECT id, date_part('year', ts) FROM t;

-- oracle-sql: SELECT id, to_timestamp(i) AT TIME ZONE 'UTC' FROM t WHERE to_timestamp(i) > '1970-01-01 00:00:10+00'
-- sends federated: to_timestamp
SELECT id, to_timestamp(i) FROM t WHERE to_timestamp(i) > '1970-01-01 00:00:10';

-- sends federated: to_hex
SELECT id, to_hex(i) FROM t;

-- sends federated: upper
SELECT id FROM t WHERE upper(s) = 'FOO';

-- sends federated: substr
SELECT id, substr(s, 2, 3) FROM t;

-- sends federated: btrim
SELECT id, trim(s) FROM t;

-- sends federated: replace
SELECT id, replace(s, 'o', '0') FROM t;

-- sends federated: abs
SELECT id, abs(i) FROM t WHERE abs(i) > 5;

-- oracle-sql: SELECT id, i FROM t
-- sends federated: round
SELECT id, round(i, 2) FROM t;

-- sends federated: LIKE
SELECT id FROM t WHERE s LIKE '%foo%';

-- sends federated: stddev
SELECT "Grp", stddev(f), min(s), max(ts), avg(f) FROM t GROUP BY "Grp";

-- sends federated: OVER
SELECT id, first_value(i) OVER (PARTITION BY "Grp" ORDER BY id), sum(i) OVER (PARTITION BY "Grp" ORDER BY id) FROM t;

-- sends federated: percentile_cont
SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY f) FROM t;

-- sends federated: nth_value
SELECT id, nth_value(i, 2) OVER (ORDER BY id) FROM t;

-- sends federated: date_bin
SELECT id, date_bin(INTERVAL '15 minutes', ts, TIMESTAMP '1970-01-01') FROM t;

-- sends federated: date_trunc
SELECT id, date_trunc('hours', ts) FROM t;

-- PostgreSQL has no date_part or date_trunc over text.
-- oracle-sql: SELECT id, CAST(date_part('month', ts) AS int) FROM t
-- keeps federated: date_part
SELECT id, date_part('month', CAST(ts AS VARCHAR)) FROM t;

-- oracle-sql: SELECT id, date_trunc('month', ts) FROM t
-- keeps federated: date_trunc
SELECT id, date_trunc('month', CAST(ts AS VARCHAR)) FROM t;
