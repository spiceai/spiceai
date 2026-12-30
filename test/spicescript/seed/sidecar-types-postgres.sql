-- Tables for sidecar-types.yaml. Row 1 of types_t is NULL in every nullable
-- column; the other rows hold ordinary values of each type, and the limits of
-- the negative-scale `n_neg`. The limits of the other types (integers,
-- 38-digit decimals, doubles, multibyte text, bytes, times before the epoch)
-- are in edge-values.yaml, which its `cluster-sidecar` variant sends through
-- a sidecar.
CREATE TABLE types_t (
  id int PRIMARY KEY,
  i16 smallint,
  i32 int,
  i64 bigint,
  n38 numeric(38, 10),
  n38_0 numeric(38, 0),
  n5_2 numeric(5, 2),
  n_neg numeric(5, -2),
  f8 double precision,
  b boolean,
  t text,
  vc varchar(20),
  ts timestamp,
  tstz timestamptz,
  d date,
  by bytea
);
INSERT INTO types_t VALUES
  (1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
  (2, -2, -20, -200, -12.5, -125, -1.25, -9999900, -2.5, false, '', '', '1970-01-01 00:00:00',
   '1970-01-01 00:00:00+00', '1970-01-01', '\x'),
  (3, 3, 30, 300, 33.3333333333, 333, 3.33, 9999900, 3.25, true, 'three', 'iii',
   '2030-03-03 03:03:03.000003', '2030-03-03 03:03:03+00', '2030-03-03', '\x0303'),
  (4, 0, 0, 0, 0.0000000001, 0, 0.01, 0, 0, true, 'O''Brien "quoted" \ back', 'tab	here',
   '1970-01-01 00:00:00', '1970-01-01 05:30:00+05:30', '1970-01-01', '\xdeadbeef'),
  (5, -1, -1, -1, -0.0000000001, -1, -0.01, -100, -0.0, false, 'line1
line2', NULL, '2024-02-29 12:34:56.123456', '2024-06-30 23:59:59-07', '2024-02-29', '\x00'),
  (6, 1, 1, 1, 12345.6789012345, 1234567890, 123.45, 12300, 1.5, true,
   'six', 'x', '2000-01-01 00:00:00', '2000-01-01 00:00:00+14', '2000-01-01', '\x0102');

-- Intervals, which Cayenne does not accelerate, in a table of their own.
CREATE TABLE iv_t (id int PRIMARY KEY, iv interval);
INSERT INTO iv_t VALUES (1, NULL), (2, '-178000000 years'), (3, '178000000 years'),
  (4, '1 year 2 mons 3 days 04:05:06.789'), (5, '-1 days -00:00:01'), (6, '00:00:00.000001');

-- A table and columns whose names need quoting.
CREATE TABLE "Mixed Case Table" ("Id" int PRIMARY KEY, "Col With Space" text, "camelCol" int, "émoji 🦀" text);
INSERT INTO "Mixed Case Table" VALUES (1, 'one', 10, 'crab'), (2, NULL, 20, NULL), (3, 'three', NULL, '🦀');
