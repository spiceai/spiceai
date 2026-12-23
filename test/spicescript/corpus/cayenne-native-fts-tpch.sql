-- Full-text search over TPC-H order comments (`comments`, from `dbgen`),
-- about 15,000 rows of up to 79 bytes at scale 0.01. Matches are checked
-- with the `has`/`phrase` macros and scores with `bm25c`, the specified BM25
-- with Tantivy's length steps, all in DuckDB over the same rows (see the
-- script that runs this corpus).

-- Terms, phrases and Boolean queries: the rows each matches.
-- oracle-sql: SELECT "DocId" FROM comments WHERE has("Body", 'furiously')
SELECT "DocId" FROM text_search(comments, 'furiously');
-- oracle-sql: SELECT "DocId" FROM comments WHERE has("Body", 'theodolites')
SELECT "DocId" FROM text_search(comments, 'theodolites');
-- oracle-sql: SELECT "DocId" FROM comments WHERE phrase("Body", 'final deposits')
SELECT "DocId" FROM text_search(comments, '"final deposits"');
-- oracle-sql: SELECT "DocId" FROM comments WHERE phrase("Body", 'pinto beans')
SELECT "DocId" FROM text_search(comments, '"pinto beans"');
-- oracle-sql: SELECT "DocId" FROM comments WHERE has("Body", 'furiously') AND has("Body", 'ironic')
SELECT "DocId" FROM text_search(comments, 'furiously AND ironic');
-- oracle-sql: SELECT "DocId" FROM comments WHERE has("Body", 'foxes') AND NOT has("Body", 'slyly')
SELECT "DocId" FROM text_search(comments, 'foxes -slyly');
-- oracle-sql: SELECT "DocId" FROM comments WHERE (has("Body", 'pinto') OR has("Body", 'beans')) AND has("Body", 'sleep')
SELECT "DocId" FROM text_search(comments, '(pinto OR beans) AND sleep');
-- oracle-sql: SELECT count(*) FROM comments WHERE has("Body", 'regular') OR has("Body", 'express')
SELECT count(*) FROM text_search(comments, 'regular express');

-- Every matching row's score, and the best ten.
-- oracle-sql: SELECT id, score FROM bm25c('furiously')
SELECT "DocId", "_score" FROM text_search(comments, 'furiously');
-- oracle-sql: SELECT id, score FROM bm25c('theodolites')
SELECT "DocId", "_score" FROM text_search(comments, 'theodolites');
-- oracle-sql: SELECT id, sum(score) FROM (SELECT * FROM bm25c('furiously') UNION ALL SELECT * FROM bm25c('ironic')) GROUP BY id
SELECT "DocId", "_score" FROM text_search(comments, 'furiously ironic');
-- oracle-sql: SELECT id, sum(score) FROM (SELECT * FROM bm25c('furiously') UNION ALL SELECT * FROM bm25c('ironic')) GROUP BY id HAVING count(*) = 2
SELECT "DocId", "_score" FROM text_search(comments, 'furiously AND ironic');
-- The best ten scores: rows with equal scores at the cutoff may be either.
-- oracle-sql: SELECT score FROM bm25c('deposits') ORDER BY score DESC LIMIT 10
SELECT "_score" FROM text_search(comments, 'deposits', 10) ORDER BY "_score" DESC LIMIT 10;
