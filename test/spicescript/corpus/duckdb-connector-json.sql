-- Spice JSON UDFs stay local; the oracle uses DuckDB's independent parser.
-- oracle-sql: SELECT json_extract_string(data, '$.name') AS name FROM json_test ORDER BY id
-- keeps federated: json_get_str
-- plan-has federated: ProjectionExec
SELECT json_get_str(data, 'name') AS name FROM json_test ORDER BY id;
-- oracle-sql: SELECT CAST(json_extract(data, '$.age') AS BIGINT) AS age FROM json_test ORDER BY id
-- keeps federated: json_get_int
-- plan-has federated: ProjectionExec
SELECT json_get_int(data, 'age') AS age FROM json_test ORDER BY id;
-- oracle-sql: SELECT CAST(json_extract(data, '$.score') AS DOUBLE) AS score FROM json_test ORDER BY id
-- keeps federated: json_get_float
-- plan-has federated: ProjectionExec
SELECT json_get_float(data, 'score') AS score FROM json_test ORDER BY id;
-- oracle-sql: SELECT CAST(json_extract(data, '$.active') AS BOOLEAN) AS active FROM json_test ORDER BY id
-- keeps federated: json_get_bool
-- plan-has federated: ProjectionExec
SELECT json_get_bool(data, 'active') AS active FROM json_test ORDER BY id;
-- oracle-sql: SELECT json_exists(data, '$.name') AS has_name FROM json_test ORDER BY id
-- keeps federated: json_contains
-- plan-has federated: ProjectionExec
SELECT json_contains(data, 'name') AS has_name FROM json_test ORDER BY id;
-- oracle-sql: SELECT json_extract_string(data, '$.name') AS name_text FROM json_test ORDER BY id
-- keeps federated: json_as_text
-- plan-has federated: ProjectionExec
SELECT json_as_text(data, 'name') AS name_text FROM json_test ORDER BY id;
-- oracle-sql: SELECT json_array_length(data, '$.tags') AS tag_count FROM json_test ORDER BY id
-- keeps federated: json_length
-- plan-has federated: ProjectionExec
SELECT json_length(data, 'tags') AS tag_count FROM json_test ORDER BY id;
-- oracle-sql: SELECT id FROM json_test WHERE json_extract_string(data, '$.name') = 'alice'
-- keeps federated: json_get_str
-- plan-has federated: FilterExec
SELECT id FROM json_test WHERE json_get_str(data, 'name') = 'alice';
