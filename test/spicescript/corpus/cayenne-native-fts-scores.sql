-- BM25 scores of the native Cayenne full-text index. The oracle is DuckDB's
-- `bm25` macro (`cayenne-native-fts.yaml`), written from the formula the
-- index specifies (#17498) and not from the code under test: Tantivy's BM25
-- (k1 = 1.2, b = 0.75, idf = ln(1 + (N - df + 0.5) / (df + 0.5))) with field
-- length in UTF-8 bytes, where N, df and the average length are over every
-- live row of the dataset; a row's own length is rounded down to Tantivy's
-- length steps (`qlen`). Scores compare within 0.1%.

-- One term: each matching row with its score.
-- oracle-sql: SELECT id, score FROM bm25('apple')
SELECT "DocId", "_score" FROM text_search(docs, 'apple');
-- oracle-sql: SELECT id, score FROM bm25('tart')
SELECT "DocId", "_score" FROM text_search(docs, 'tart');
-- oracle-sql: SELECT id, score FROM bm25('pie')
SELECT "DocId", "_score" FROM text_search(docs, 'pie');

-- Either term: the sum of the scores of the terms a row holds.
-- oracle-sql: SELECT id, sum(score) FROM (SELECT * FROM bm25('apple') UNION ALL SELECT * FROM bm25('tart')) GROUP BY id
SELECT "DocId", "_score" FROM text_search(docs, 'apple tart');
-- Both terms: the same sum, over the rows that hold both.
-- oracle-sql: SELECT id, sum(score) FROM (SELECT * FROM bm25('apple') UNION ALL SELECT * FROM bm25('tart')) GROUP BY id HAVING count(*) = 2
SELECT "DocId", "_score" FROM text_search(docs, 'apple AND tart');

-- The limit argument keeps the best-scored rows. Rows with equal scores at
-- the cutoff may be either, so these compare the scores kept.
-- oracle-sql: SELECT score FROM bm25('apple') ORDER BY score DESC LIMIT 3
SELECT "_score" FROM text_search(docs, 'apple', 3) ORDER BY "_score" DESC LIMIT 3;
-- oracle-sql: SELECT score FROM bm25('tart') ORDER BY score DESC LIMIT 2
SELECT "_score" FROM text_search(docs, 'tart', 2) ORDER BY "_score" DESC LIMIT 2;
