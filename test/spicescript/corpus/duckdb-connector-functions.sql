-- Binary literal syntax differs: DuckDB X'ff' is text, not a BLOB.
-- oracle-sql: SELECT id FROM blobs WHERE b = from_hex('ff') ORDER BY id
-- keeps federated: X'
SELECT id FROM blobs WHERE b = X'ff' ORDER BY id;
-- oracle-sql: SELECT id FROM blobs WHERE b = from_hex('') ORDER BY id
-- keeps federated: X'
SELECT id FROM blobs WHERE b = X'' ORDER BY id;
-- oracle-sql: SELECT id FROM blobs WHERE b = from_hex('0041c3a9') ORDER BY id
-- keeps federated: X'
SELECT id FROM blobs WHERE b = X'0041c3a9' ORDER BY id;
-- oracle-sql: SELECT id FROM blobs WHERE b <> from_hex('ff') ORDER BY id
-- keeps federated: X'
SELECT id FROM blobs WHERE b <> X'ff' ORDER BY id;
-- oracle-sql: SELECT id FROM blobs WHERE b IN (from_hex('ff'), from_hex('')) ORDER BY id
-- keeps federated: X'
SELECT id FROM blobs WHERE b IN (X'ff', X'') ORDER BY id;
-- oracle-sql: SELECT id FROM blobs WHERE b >= from_hex('78') ORDER BY id
-- keeps federated: X'
SELECT id FROM blobs WHERE b >= X'78' ORDER BY id;
-- oracle-sql: SELECT id FROM blobs WHERE b = CAST('xff' AS BLOB) ORDER BY id
-- keeps federated: X'
SELECT id FROM blobs WHERE b = CAST('xff' AS BYTEA) ORDER BY id;
-- keeps federated: X'
SELECT id FROM blobs WHERE b IS NULL ORDER BY id;
-- oracle-sql: SELECT id, b = from_hex('ff') AS is_ff, '0x' || hex(from_hex('00ff')) AS literal FROM blobs ORDER BY id
-- keeps federated: X'
SELECT id, b = X'ff' AS is_ff, X'00ff' AS literal FROM blobs ORDER BY id;

-- Spice JSON UDFs stay local; the oracle uses DuckDB's independent parser.
-- oracle-sql: SELECT json_extract_string(data, '$.name') AS name FROM json_test ORDER BY id
-- keeps federated: json_get_str
SELECT json_get_str(data, 'name') AS name FROM json_test ORDER BY id;
-- oracle-sql: SELECT CAST(json_extract(data, '$.age') AS BIGINT) AS age FROM json_test ORDER BY id
-- keeps federated: json_get_int
SELECT json_get_int(data, 'age') AS age FROM json_test ORDER BY id;
-- oracle-sql: SELECT CAST(json_extract(data, '$.score') AS DOUBLE) AS score FROM json_test ORDER BY id
-- keeps federated: json_get_float
SELECT json_get_float(data, 'score') AS score FROM json_test ORDER BY id;
-- oracle-sql: SELECT CAST(json_extract(data, '$.active') AS BOOLEAN) AS active FROM json_test ORDER BY id
-- keeps federated: json_get_bool
SELECT json_get_bool(data, 'active') AS active FROM json_test ORDER BY id;
-- oracle-sql: SELECT json_exists(data, '$.name') AS has_name FROM json_test ORDER BY id
-- keeps federated: json_contains
SELECT json_contains(data, 'name') AS has_name FROM json_test ORDER BY id;
-- oracle-sql: SELECT json_extract_string(data, '$.name') AS name_text FROM json_test ORDER BY id
-- keeps federated: json_as_text
SELECT json_as_text(data, 'name') AS name_text FROM json_test ORDER BY id;
-- oracle-sql: SELECT json_array_length(data, '$.tags') AS tag_count FROM json_test ORDER BY id
-- keeps federated: json_length
SELECT json_length(data, 'tags') AS tag_count FROM json_test ORDER BY id;
-- oracle-sql: SELECT id FROM json_test WHERE json_extract_string(data, '$.name') = 'alice'
-- keeps federated: json_get_str
SELECT id FROM json_test WHERE json_get_str(data, 'name') = 'alice';

-- regexp_* spellings and flag defaults are stated explicitly for the CLI.
-- oracle-sql: SELECT region FROM regions WHERE regexp_matches(region, 'A.*A')
-- sends federated: regexp_matches
-- plan-lacks federated: FilterExec
SELECT region FROM regions WHERE regexp_like(region, 'A.*A');
-- expect-empty
-- oracle-sql: SELECT region FROM regions WHERE regexp_matches(region, 'america')
-- sends federated: regexp_matches
-- plan-lacks federated: FilterExec
SELECT region FROM regions WHERE regexp_like(region, 'america');
-- oracle-sql: SELECT region FROM regions WHERE regexp_matches(region, 'america', 'i')
-- keeps federated: ILIKE
-- plan-has federated: FilterExec
SELECT region FROM regions WHERE regexp_like(region, 'america', 'i');
-- oracle-sql: SELECT CASE WHEN regexp_matches(region, 'AMERICA') THEN ['AMERICA'] END FROM regions
-- keeps federated: regexp_match
-- plan-has federated: ProjectionExec
SELECT regexp_match(region, 'AMERICA') FROM regions;
-- oracle-sql: SELECT CASE WHEN region IS NULL THEN NULL ELSE len(regexp_extract_all(region, 'AMERICA')) END FROM regions
-- sends federated: len(regexp_extract_all
SELECT regexp_count(region, 'AMERICA') FROM regions;
-- oracle-sql: SELECT regexp_replace(region, 'AMERICA', 'AUSTRALIA', 'g') FROM regions
-- sends federated: regexp_replace(
SELECT regexp_replace(region, 'AMERICA', 'AUSTRALIA') FROM regions;
-- oracle-sql: SELECT regexp_replace(region, 'america', 'australia', 'i') FROM regions
-- keeps federated: regexp_replace
-- plan-has federated: ProjectionExec
SELECT regexp_replace(region, 'america', 'australia', 'i') FROM regions;
