-- Every row of each CDC dataset keyed on an edge value, as PostgreSQL holds it.

SELECT k, i, v FROM k_text;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_text;
SELECT k, i, v FROM k_bpchar;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_bpchar;
SELECT k, i, v FROM k_numeric;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_numeric;
SELECT k, i, v FROM k_numeric4;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_numeric4;
SELECT k, i, v FROM k_int8;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_int8;
SELECT k, i, v FROM k_int2;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_int2;
SELECT k, i, v FROM k_date;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_date;
SELECT k, i, v FROM k_ts;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_ts;
SELECT k, i, v FROM k_tstz;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_tstz;
SELECT k, i, v FROM k_time;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_time;
SELECT k, i, v FROM k_uuid;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_uuid;
SELECT k, i, v FROM k_bytea;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_bytea;
SELECT k, i, v FROM k_bool;
SELECT count(*) AS n, count(DISTINCT k) AS keys, sum(i) AS si FROM k_bool;
