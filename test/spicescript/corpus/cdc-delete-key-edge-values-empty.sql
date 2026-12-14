-- Every dataset is empty once every row is deleted.
SELECT count(*) AS n FROM k_text;
SELECT count(*) AS n FROM k_bpchar;
SELECT count(*) AS n FROM k_numeric;
SELECT count(*) AS n FROM k_numeric4;
SELECT count(*) AS n FROM k_int8;
SELECT count(*) AS n FROM k_int2;
SELECT count(*) AS n FROM k_date;
SELECT count(*) AS n FROM k_ts;
SELECT count(*) AS n FROM k_tstz;
SELECT count(*) AS n FROM k_time;
SELECT count(*) AS n FROM k_uuid;
SELECT count(*) AS n FROM k_bytea;
SELECT count(*) AS n FROM k_bool;
