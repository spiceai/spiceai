-- Partitioned accelerations answer as PostgreSQL does, and a filter on a
-- partition expression scans fewer partitions. With the SQLite metastore,
-- Cayenne plans one scan per partition it reads; with the object-native
-- metastore, one scan whose `files_scanned` counts the files it reads after
-- key pruning and the files' statistics, one file per key for these tables.
-- `plan-count` pins how many it reads at each place.
-- `files_scanned=1` is also the start of `files_scanned=10`, 11 and 12, so the
-- date partitioning's one-file reads also lack those. (A filter `IS NULL` on a
-- partition key still reads every partition.)
-- plan-count cayenne-bucket: 4 CayenneAccelerationExec
-- plan-count cayenne-multi: 9 CayenneAccelerationExec
-- plan-count cayenne-name: 4 CayenneAccelerationExec
-- plan-count cayenne-date: 12 CayenneAccelerationExec
-- plan-count cayenne-month: 12 CayenneAccelerationExec
-- plan-count cayenne-user-month: 4 CayenneAccelerationExec
-- plan-count object-native-bucket: 1 files_scanned=4
-- plan-count object-native-multi: 1 files_scanned=9
-- plan-count object-native-name: 1 files_scanned=4
-- plan-count object-native-date: 1 files_scanned=12
-- plan-count object-native-month: 1 files_scanned=12
SELECT * FROM t;
SELECT count(*) FROM t;
-- With two key expressions, `id = 1` keeps the three keys of one id bucket.
-- The object-native scan reads one of their files: no other file of that
-- bucket holds an id as low as 1, so the files' statistics rule them out.
-- plan-count cayenne-bucket: 1 CayenneAccelerationExec
-- plan-count cayenne-multi: 3 CayenneAccelerationExec
-- plan-count object-native-bucket: 1 files_scanned=1
-- plan-count object-native-multi: 1 files_scanned=1
SELECT * FROM t WHERE id = 1;
-- An id inside every file's range: the statistics rule none of the three out.
-- plan-count cayenne-multi: 3 CayenneAccelerationExec
-- plan-count object-native-multi: 1 files_scanned=3
SELECT * FROM t WHERE id = 2001;
-- plan-count cayenne-bucket: 2 CayenneAccelerationExec
-- plan-count object-native-bucket: 1 files_scanned=2
SELECT * FROM t WHERE id IN (1, 5, 999);
SELECT id FROM t WHERE id >= 3995;
SELECT id FROM t WHERE score > 95;
SELECT id FROM t WHERE score IS NULL;
SELECT id FROM t WHERE name IS NULL;
-- plan-count cayenne-name: 1 CayenneAccelerationExec
-- plan-count object-native-name: 1 files_scanned=1
SELECT id FROM t WHERE name = 'name3';
SELECT id FROM t WHERE name IS NOT NULL AND id < 60;
SELECT id, amount FROM t WHERE order_date >= DATE '2024-03-01' AND order_date < DATE '2024-04-01';
-- plan-count cayenne-date: 1 CayenneAccelerationExec
-- plan-count cayenne-month: 1 CayenneAccelerationExec
-- plan-count object-native-date: 1 files_scanned=1
-- plan-lacks object-native-date: files_scanned=10
-- plan-lacks object-native-date: files_scanned=11
-- plan-lacks object-native-date: files_scanned=12
-- plan-count object-native-month: 1 files_scanned=1
-- plan-lacks object-native-month: files_scanned=10
-- plan-lacks object-native-month: files_scanned=11
-- plan-lacks object-native-month: files_scanned=12
SELECT id FROM t WHERE date_part('month', order_date) = 3;
-- plan-count cayenne-bucket: 1 CayenneAccelerationExec
-- plan-count cayenne-multi: 1 CayenneAccelerationExec
-- plan-count object-native-bucket: 1 files_scanned=1
-- plan-count object-native-multi: 1 files_scanned=1
SELECT id FROM t WHERE id = 7 AND score = 7;
SELECT city, count(*), sum(amount) FROM t GROUP BY city;
-- expect-empty
SELECT id, name, city FROM t WHERE id = 999999;
