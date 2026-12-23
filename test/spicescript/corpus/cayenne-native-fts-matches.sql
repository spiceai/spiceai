-- Which rows a full-text query over `docs."Body"` matches. Every place must
-- agree with DuckDB reading the same CSV file, where the macros
-- `cayenne-native-fts.yaml` creates tokenize as Tantivy's simple tokenizer
-- with lower-casing does: split on every character that is not a letter or
-- a digit, then lower-case.

-- One term, in any case.
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'apple') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, 'apple') ORDER BY "DocId";
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'apple') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, 'APPLE') ORDER BY "DocId";
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'pie') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, 'pie') ORDER BY "DocId";
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'tart') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, 'tart') ORDER BY "DocId";

-- Non-ASCII letters and digits are terms too.
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'café') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, 'Café') ORDER BY "DocId";
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", '2') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, '2') ORDER BY "DocId";

-- Either term (the default), both terms, and one without the other.
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'apple') OR has("Body", 'tart') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, 'apple tart') ORDER BY "DocId";
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'apple') AND has("Body", 'tart') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, 'apple AND tart') ORDER BY "DocId";
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'apple') AND has("Body", 'tart') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, '+apple +tart') ORDER BY "DocId";
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'apple') AND NOT has("Body", 'pie') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, 'apple -pie') ORDER BY "DocId";
-- oracle-sql: SELECT "DocId" FROM docs WHERE has("Body", 'apple') AND NOT has("Body", 'pie') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, 'apple AND NOT pie') ORDER BY "DocId";
-- oracle-sql: SELECT "DocId" FROM docs WHERE (has("Body", 'apple') OR has("Body", 'pear')) AND has("Body", 'tart') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, '(apple OR pear) AND tart') ORDER BY "DocId";

-- Phrases: the terms next to each other, in order. Punctuation between them
-- is no term, so `apple-pie` holds the phrase `apple pie`.
-- oracle-sql: SELECT "DocId" FROM docs WHERE phrase("Body", 'apple pie') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, '"apple pie"') ORDER BY "DocId";
-- oracle-sql: SELECT "DocId" FROM docs WHERE phrase("Body", 'apple tart') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, '"apple tart"') ORDER BY "DocId";
-- oracle-sql: SELECT "DocId" FROM docs WHERE phrase("Body", 'tart apple') ORDER BY "DocId"
SELECT "DocId" FROM text_search(docs, '"tart apple"') ORDER BY "DocId";

-- Every row a query matches, counted, and the whole row read back.
-- oracle-sql: SELECT count(*) FROM docs WHERE has("Body", 'apple')
SELECT count(*) FROM text_search(docs, 'apple');
-- oracle-sql: SELECT "DocId", "Body" FROM docs WHERE has("Body", 'tart') ORDER BY "DocId"
SELECT "DocId", "Body" FROM text_search(docs, 'tart') ORDER BY "DocId";
