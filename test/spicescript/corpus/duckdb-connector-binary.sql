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
