-- MySQL counts a start below 1 from the end, and answers '' for 0.
-- oracle-sql: SELECT id, left(s, 1) FROM t
-- keeps federated: substr
SELECT id, substr(s, 0, 2) FROM t;

-- oracle-sql: SELECT id, left(s, 1) FROM t
-- keeps federated: substr
SELECT id, substr(s, -1, 3) FROM t;

-- Rows 2 and 4 start with one of the letters, on both sides of the bound MySQL is sent.
-- oracle-sql: SELECT id FROM t WHERE id = 2
-- sends federated: < 3
SELECT id FROM t WHERE substr(s, -1, 3) IN ('f', 'F') AND id < 3;

-- oracle-sql: SELECT id, CASE WHEN i > 3 THEN substr(s, 5) ELSE s END FROM t WHERE id IN (1, 2)
-- keeps federated: substr
SELECT id, substr(s, i) FROM t WHERE id IN (1, 2);

-- A negative count drops characters from the other end.
-- oracle-sql: SELECT id, substr(s, 1, char_length(s) - 1) FROM t
-- keeps federated: left
SELECT id, left(s, -1) FROM t;

-- oracle-sql: SELECT id, substr(s, 2) FROM t
-- keeps federated: right
SELECT id, right(s, -1) FROM t;

-- MySQL answers NULL when any argument is.
-- oracle-sql: SELECT id, CASE WHEN i > 3 THEN i ELSE 3 END FROM t
-- keeps federated: greatest
SELECT id, greatest(i, 3) FROM t;

-- oracle-sql: SELECT id FROM t WHERE i >= 3 OR i IS NULL
-- keeps federated: least
SELECT id FROM t WHERE least(i, 3) = 3;

-- One-argument log is base 10, and the natural logarithm in MySQL.
-- oracle-sql: SELECT id, log10(f) FROM t WHERE f > 0
-- keeps federated: log
SELECT id, log(f) FROM t WHERE f > 0;

-- MySQL rounds a tie in a DOUBLE to the even number.
-- oracle-sql: SELECT id, 3 FROM t WHERE id = 1
-- keeps federated: round
SELECT id, round(f) FROM t WHERE id = 1;

-- oracle-sql: SELECT id, CASE WHEN id = 5 THEN 233 ELSE ascii(s) END FROM t
-- keeps federated: ascii
SELECT id, ascii(s) FROM t;

-- MySQL matches in the column's collation, which ignores case.
-- oracle-sql: SELECT id, regexp_like(s, 'fo+', 'c') FROM t
-- keeps federated: regexp_like
SELECT id, CAST(regexp_like(s, 'fo+') AS INT) FROM t;

-- oracle-sql: SELECT id FROM t WHERE regexp_like(s, '^fo+[a-z]', 'c')
-- keeps federated: fo+
SELECT id FROM t WHERE s ~ '^fo+[a-z]';

-- oracle-sql: SELECT id FROM t WHERE regexp_like(s, '^fo+', 'i')
-- keeps federated: fo+
SELECT id FROM t WHERE s ~* '^fo+';

-- oracle-sql: SELECT id FROM t WHERE lower(s) LIKE '%foo%'
-- keeps federated: %FOO%
SELECT id FROM t WHERE s ILIKE '%FOO%';

-- oracle-sql: SELECT id, CASE WHEN CAST(s AS BINARY) = 'FOO' THEN NULL ELSE s END FROM t
-- keeps federated: nullif
SELECT id, nullif(s, 'FOO') FROM t;

-- MySQL subtracts two timestamps as numbers.
-- oracle-sql: SELECT id, CAST(truncate(timestampdiff(MICROSECOND, '2000-01-01', ts) / 86400000000, 0) AS SIGNED) FROM t
-- keeps federated: DAY FROM
SELECT id, date_part('day', ts - TIMESTAMP '2000-01-01') FROM t;

-- MySQL has no function of these names.
-- oracle-sql: SELECT id, date_format(ts, '%Y-%m-%d') FROM t
-- keeps federated: to_char
SELECT id, to_char(ts, '%Y-%m-%d') FROM t;

-- oracle-sql: SELECT CAST(date_format(ts, '%Y-%m-01') AS DATETIME) AS m, count(*) FROM t GROUP BY m
-- keeps federated: date_trunc
SELECT date_trunc('month', ts) AS m, count(*) FROM t GROUP BY date_trunc('month', ts);

-- oracle-sql: SELECT id FROM t WHERE year(ts) = 2024
-- keeps federated: date_trunc
SELECT id FROM t WHERE date_trunc('year', ts) = TIMESTAMP '2024-01-01';

-- oracle-sql: SELECT id, dayofweek(ts) - 1, dayofyear(ts), quarter(ts), week(ts, 3) FROM t
-- keeps federated: date_part
SELECT id, date_part('dow', ts), date_part('doy', ts), date_part('quarter', ts), date_part('week', ts) FROM t;

-- oracle-sql: SELECT id, floor(unix_timestamp(ts)) FROM t WHERE id <> 2
-- keeps federated: to_unixtime
SELECT id, to_unixtime(ts) FROM t WHERE id <> 2;

-- oracle-sql: SELECT id, instr(s, 'oo') FROM t
-- keeps federated: strpos
SELECT id, strpos(s, 'oo') FROM t;

-- oracle-sql: SELECT id, CASE WHEN s IS NOT NULL THEN CAST(left(s, 1) AS BINARY) = 'f' END FROM t
-- keeps federated: starts_with
SELECT id, CAST(starts_with(s, 'f') AS INT) FROM t;

-- oracle-sql: SELECT id, sha2(s, 256) FROM t
-- keeps federated: sha256
SELECT id, encode(sha256(s), 'hex') FROM t;

-- oracle-sql: SELECT id, ifnull(i, 0) FROM t
-- keeps federated: nvl
SELECT id, nvl(i, 0) FROM t;

-- oracle-sql: SELECT id, truncate(d, 1) FROM t
-- keeps federated: trunc
SELECT id, trunc(d, 1) FROM t;

-- any_value is not an aggregate in MySQL, which answered a row for each row of the table.
-- oracle-sql: SELECT 1
SELECT count(*) FROM (SELECT any_value(grp) FROM t);

-- keeps federated: any_value
-- oracle-sql: SELECT grp, grp FROM t GROUP BY grp
SELECT grp, any_value(grp) FROM t GROUP BY grp;

-- oracle-sql: SELECT grp, CASE WHEN count(i) = 0 THEN NULL ELSE CAST(bit_or(i) AS SIGNED) END FROM t GROUP BY grp
-- keeps federated: bit_or
SELECT grp, bit_or(i) FROM t GROUP BY grp;

-- oracle-sql: SELECT count(CASE WHEN s IS NOT NULL THEN i END) FROM t
-- keeps federated: count
SELECT count(i, s) FROM t;

-- oracle-sql: SELECT grp, sum(CASE WHEN id > 1 THEN i END) FROM t GROUP BY grp
-- keeps federated: sum
SELECT grp, sum(i) FILTER (WHERE id > 1) FROM t GROUP BY grp;

-- MySQL has no CUBE.
-- oracle-sql: SELECT grp, sum(i) FROM t GROUP BY grp UNION ALL SELECT NULL, sum(i) FROM t
-- keeps federated: CUBE
SELECT grp, sum(i) FROM t GROUP BY CUBE (grp);

-- keeps federated: ROLLUP
SELECT grp, grouping(grp), sum(i) FROM t GROUP BY ROLLUP (grp);

-- oracle-sql: SELECT id, lead(i) OVER (ORDER BY id) FROM t
-- keeps federated: lag
SELECT id, lag(i, -1) OVER (ORDER BY id) FROM t;

-- oracle-sql: SELECT id, sum(CASE WHEN id > 1 THEN i END) OVER (ORDER BY id) FROM t
-- keeps federated: sum
SELECT id, sum(i) FILTER (WHERE id > 1) OVER (ORDER BY id) FROM t;

-- What both evaluate alike is still sent.
-- sends federated: substr
SELECT id, substr(s, 2, 3) FROM t;

-- sends federated: upper
SELECT id FROM t WHERE upper(s) = 'FOO' AND id = 4;

-- oracle-sql: SELECT year(ts) AS y, count(*), sum(i) FROM t GROUP BY year(ts)
-- sends federated: EXTRACT
SELECT date_part('year', ts) AS y, count(*), sum(i) FROM t GROUP BY date_part('year', ts);

-- sends federated: round
SELECT id, round(d, 2) FROM t;

-- sends federated: concat
SELECT id, concat(s, '-', i) FROM t;

-- oracle-sql: SELECT grp, stddev_samp(f), avg(i), min(i) FROM t GROUP BY grp
-- sends federated: stddev_samp
SELECT grp, stddev(f), avg(i), min(i) FROM t GROUP BY grp;

-- sends federated: lag
SELECT id, lag(i, 1, 0) OVER (ORDER BY id), row_number() OVER (ORDER BY id) FROM t;

-- MySQL's bitwise operators answer an unsigned number.
-- oracle-sql: SELECT id, CAST(floor(i / 2) AS SIGNED) FROM t
-- keeps federated: >> 1
SELECT id, i >> 1 FROM t;

-- MySQL writes a timestamp and a float as other text.
-- oracle-sql: SELECT id, date_format(ts, '%Y-%m-%dT%H:%i:%s') FROM t WHERE id IN (3, 5)
-- keeps federated: CAST
SELECT id, CAST(ts AS VARCHAR) FROM t WHERE id IN (3, 5);

-- oracle-sql: SELECT id, CASE WHEN f = 0 THEN concat(s, '0.0') ELSE concat(s, f) END FROM t
-- keeps federated: concat
SELECT id, concat(s, f) FROM t;

-- MySQL picks the largest text by the column's collation.
-- oracle-sql: SELECT s FROM t WHERE id = 5
-- keeps federated: max
SELECT max(s) FROM t;

-- MySQL's arithmetic on an unsigned number is unsigned, and fails below 0.
-- oracle-sql: SELECT id, CAST(u AS DECIMAL(20)) - 100 FROM t
SELECT id, u - 100 FROM t;

-- Spice divides a BIGINT UNSIGNED as a decimal.
-- oracle-sql: SELECT id, u / 2.0 FROM t
-- keeps federated: 2
SELECT id, u / 2 FROM t;

-- oracle-sql: SELECT id, id / 2.0 FROM t
-- keeps federated: / 2
SELECT id, row_number() OVER (ORDER BY id) / 2 FROM t;

-- oracle-sql: SELECT id, datediff(dt, '2000-01-01') FROM t
-- keeps federated: 2000-01-01
SELECT id, dt - DATE '2000-01-01' FROM t;

-- A number added to a date is days in Spice, and part of a number such as 20231231 in MySQL.
-- oracle-sql: SELECT id, dt + INTERVAL 1 DAY FROM t
-- keeps federated: + 1
SELECT id, dt + 1 FROM t;

-- MySQL has no GROUPS frame.
-- oracle-sql: SELECT id, CASE WHEN id = 1 THEN 1 ELSE 2 END FROM t
-- keeps federated: GROUPS
SELECT id, count(*) OVER (ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t;

-- keeps federated: grouping(
SELECT grp, id, grouping(grp, id), count(*) FROM t GROUP BY ROLLUP (grp, id);

-- MySQL counts the bytes of the column's character set, latin1 here. Spice reads the text as UTF-8.
-- oracle-sql: SELECT id, length(convert(l USING utf8mb4)) FROM t
-- keeps federated: octet_length
SELECT id, octet_length(l) FROM t;

-- ceil and floor of an integer are floats in Spice, which has no 2^53 + 1.
-- oracle-sql: SELECT id FROM t WHERE id = 1 AND 1 = 0
-- expect-empty
SELECT id FROM t WHERE ceil(9007199254740992 + id) > 9007199254740992 AND id = 1;

-- A date cast to a number is the days since 1970 in Spice, and 20240315 in MySQL.
-- oracle-sql: SELECT id, datediff(dt, '1970-01-01') FROM t
-- keeps federated: CAST
SELECT id, CAST(dt AS INT) FROM t;

-- A DATE holds whole days in Spice, and becomes the day before at 23:59:59 in MySQL.
-- oracle-sql: SELECT id FROM t WHERE year(dt) = 2024
-- keeps federated: SECOND
SELECT id FROM t WHERE date_part('year', dt - INTERVAL '1 second') = 2024;

-- MySQL writes a boolean as 1.
-- oracle-sql: SELECT id, CASE WHEN s IS NULL THEN 'eurt' ELSE 'eslaf' END FROM t
-- keeps federated: reverse
SELECT id, reverse(s IS NULL) FROM t;

-- sends federated: round
SELECT id, round(9007199254740992 + id), round(i, -1) FROM t;

-- oracle-sql: SELECT id FROM t WHERE dt + INTERVAL 1 MONTH > DATE '2024-02-01'
-- sends federated: INTERVAL
SELECT id FROM t WHERE dt + INTERVAL '1 month' > DATE '2024-02-01';

-- A number cast to a date is days since 1970 in Spice, and 830905 is 1983-09-05 in MySQL.
-- oracle-sql: SELECT id, DATE '1970-01-01' + INTERVAL id DAY FROM t
-- keeps federated: CAST
SELECT id, CAST(id AS DATE) AS day FROM t;

-- The result of & is unsigned in MySQL, where 0 - 4 is an error.
-- oracle-sql: SELECT id, CAST(i & 3 AS SIGNED) - 4 FROM t
-- keeps federated: &
SELECT id, (i & 3) - 4 FROM t;

-- oracle-sql: SELECT id, CASE WHEN i BETWEEN -214748 AND 214748 THEN i * 10000 END FROM t
-- keeps federated: TRY_CAST
SELECT id, TRY_CAST(i * 10000 AS INT) FROM t;

-- A time of day starts again at midnight in Spice, and is 24:00:00 in MySQL.
-- oracle-sql: SELECT id FROM t WHERE tm = '23:59:59'
-- keeps federated: INTERVAL
SELECT id FROM t WHERE tm + INTERVAL '1 second' < tm;

-- A number is days since 1970 in Spice, also in a constant.
-- oracle-sql: SELECT id FROM t WHERE dt IS NOT NULL
-- keeps federated: 830905
SELECT id FROM t WHERE dt < CAST(830905 AS DATE);

-- The remainder of an unsigned number is unsigned in MySQL.
-- oracle-sql: SELECT id, CAST(u % 2 AS SIGNED) - 1 FROM t
-- keeps federated: % 2
SELECT id, (u % 2) - 1 FROM t;

-- oracle-sql: SELECT id, CASE WHEN id = 1 THEN 1 ELSE 2 END FROM t
-- keeps federated: PRECEDING
SELECT id, count(*) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t;

-- oracle-sql: SELECT id, id FROM t
-- keeps federated: SMALLINT
SELECT id, CAST(id AS SMALLINT) AS n FROM t;

-- MySQL rounds to fewer digits, and Spice goes toward 1970, also from before it.
-- oracle-sql: SELECT id, year(ts) FROM t
-- keeps federated: DATETIME(3)
SELECT id, date_part('year', CAST(ts AS TIMESTAMP(3))) FROM t;

-- oracle-sql: SELECT id, CAST(ts AS TIME(6)) AS x FROM t
-- keeps federated: TIME
SELECT id, CAST(ts AS TIME) AS x FROM t;

-- oracle-sql: SELECT id, CAST(id AS DECIMAL(38, 30)) AS x FROM t
-- keeps federated: DECIMAL
SELECT id, CAST(id AS DECIMAL(38, 31)) AS x FROM t;

-- The total of a ROLLUP over no rows is a row in Spice.
-- oracle-sql: SELECT NULL AS grp, count(*) AS n FROM t WHERE id > 100
-- keeps federated: ROLLUP
SELECT grp, count(*) AS n FROM t WHERE id > 100 GROUP BY ROLLUP (grp);

-- oracle-sql: SELECT id, dt + INTERVAL 1 MONTH + INTERVAL 1 DAY FROM t
-- keeps federated: INTERVAL
SELECT id, dt + INTERVAL '1 month 1 day' FROM t;

-- sends federated: lead(
SELECT id, lead(d, 1, 7) OVER (ORDER BY id) AS x FROM t;
