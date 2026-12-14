-- oracle-sql: SELECT id FROM diff_items WHERE name LIKE 'a\_b' ESCAPE '\'
SELECT id FROM diff_items WHERE name LIKE 'a\_b';

-- oracle-sql: SELECT id FROM diff_items WHERE name LIKE 'a\%b' ESCAPE '\'
SELECT id FROM diff_items WHERE name LIKE 'a\%b';

-- oracle-sql: SELECT id FROM diff_items WHERE name LIKE '%\\%' ESCAPE '\'
SELECT id FROM diff_items WHERE name LIKE '%\\%';
