-- Matches and BM25 scores over generated rows that appends, newer copies of
-- a key, and retention change. `has`, `phrase` and `bm25` are the DuckDB
-- macros the script that runs this corpus creates over the rows `docs`
-- should hold. Every query matches rows at every step of that script. Each
-- passes a limit above any match count: the default limit is not under test.

-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'apple')
SELECT "DocId" FROM text_search(docs, 'apple', 10000);
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'tart') AND NOT has("Body", 'apple')
SELECT "DocId" FROM text_search(docs, 'tart -apple', 10000);
-- oracle-sql: SELECT "DocId" FROM docs WHERE phrase("Body", 'apple pie')
SELECT "DocId" FROM text_search(docs, '"apple pie"', 10000);
-- oracle-sql: SELECT count(*) FROM docs WHERE has("Body", 'rye') OR has("Body", 'bread')
SELECT count(*) FROM text_search(docs, 'rye OR bread', 10000);
-- oracle-sql: SELECT id, score FROM bm25('tart')
SELECT "DocId", "_score" FROM text_search(docs, 'tart', 10000);
-- Each row's two term scores summed (`bm25or`), row by row: a table without
-- a key can hold several rows of one `DocId`.
-- oracle-sql: SELECT id, score FROM bm25or('apple', '2')
SELECT "DocId", "_score" FROM text_search(docs, 'apple 2', 10000);
