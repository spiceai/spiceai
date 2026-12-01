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
