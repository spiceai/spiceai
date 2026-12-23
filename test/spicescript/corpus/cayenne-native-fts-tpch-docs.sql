-- Full-text search over TPC-H order comments held as `docs`, for scripts
-- that write them to a dataset (`cayenne-native-fts-compaction.yaml`). The
-- same queries as `cayenne-native-fts-tpch.sql`; `has`, `phrase` and `bm25`
-- are the DuckDB macros those scripts create over the rows `docs` should hold.

-- Terms, phrases and Boolean queries: the rows each matches.
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'furiously')
SELECT "DocId" FROM text_search(docs, 'furiously');
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'theodolites')
SELECT "DocId" FROM text_search(docs, 'theodolites');
-- oracle-sql: SELECT "DocId" FROM docs WHERE phrase("Body", 'final deposits')
SELECT "DocId" FROM text_search(docs, '"final deposits"');
-- oracle-sql: SELECT "DocId" FROM docs WHERE phrase("Body", 'pinto beans')
SELECT "DocId" FROM text_search(docs, '"pinto beans"');
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'furiously') AND has("Body", 'ironic')
SELECT "DocId" FROM text_search(docs, 'furiously AND ironic');
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'foxes') AND NOT has("Body", 'slyly')
SELECT "DocId" FROM text_search(docs, 'foxes -slyly');
-- oracle-sql: SELECT "DocId" FROM docs WHERE (has("Body", 'pinto') OR has("Body", 'beans')) AND has("Body", 'sleep')
SELECT "DocId" FROM text_search(docs, '(pinto OR beans) AND sleep');
-- oracle-sql: SELECT count(*) FROM docs WHERE has("Body", 'regular') OR has("Body", 'express')
SELECT count(*) FROM text_search(docs, 'regular express');

-- Every matching row's score, and the best ten.
-- oracle-sql: SELECT id, score FROM bm25('furiously')
SELECT "DocId", "_score" FROM text_search(docs, 'furiously');
-- oracle-sql: SELECT id, score FROM bm25('theodolites')
SELECT "DocId", "_score" FROM text_search(docs, 'theodolites');
-- oracle-sql: SELECT id, sum(score) FROM (SELECT * FROM bm25('furiously') UNION ALL SELECT * FROM bm25('ironic')) GROUP BY id
SELECT "DocId", "_score" FROM text_search(docs, 'furiously ironic');
-- oracle-sql: SELECT id, sum(score) FROM (SELECT * FROM bm25('furiously') UNION ALL SELECT * FROM bm25('ironic')) GROUP BY id HAVING count(*) = 2
SELECT "DocId", "_score" FROM text_search(docs, 'furiously AND ironic');
-- The best ten scores: rows with equal scores at the cutoff may be either.
-- oracle-sql: SELECT score FROM bm25('deposits') ORDER BY score DESC LIMIT 10
SELECT "_score" FROM text_search(docs, 'deposits', 10) ORDER BY "_score" DESC LIMIT 10;
