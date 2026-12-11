-- Boundary values for sidecar-types.yaml. Row 1 is NULL in every nullable
-- column; the other rows hold the edges of each type. Timestamps stay inside
-- what a nanosecond timestamp holds, and after 1970: PostgreSQL federation
-- fails outside that range on a server too (known-failing/federation-postgres).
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
  (2, -32768, -2147483648, -9223372036854775808,
   -9999999999999999999999999999.9999999999, -99999999999999999999999999999999999999, -999.99, -9999900,
   -1.7976931348623157e308, false, '', '', '1970-01-01 00:00:00', '1970-01-01 00:00:00+00', '0001-01-01',
   '\x'),
  (3, 32767, 2147483647, 9223372036854775807,
   9999999999999999999999999999.9999999999, 99999999999999999999999999999999999999, 999.99, 9999900,
   1.7976931348623157e308, true, 'naïve café 日本語 🦀👨‍👩‍👧', 'ünïcödé 🎉', '2262-04-10 23:59:59.999999',
   '2262-04-10 23:59:59.999999+00', '9999-12-31', '\x00ff7f80'),
  (4, 0, 0, 0, 0.0000000001, 0, 0.01, 0, 0, true, 'O''Brien "quoted" \ back', 'tab	here',
   '1970-01-01 00:00:00', '1970-01-01 05:30:00+05:30', '1970-01-01', '\xdeadbeef'),
  (5, -1, -1, -1, -0.0000000001, -1, -0.01, -100, -0.0, false, 'line1
line2', NULL, '2024-02-29 12:34:56.123456', '2024-06-30 23:59:59-07', '2024-02-29', '\x00'),
  (6, 1, 1, 1, 12345678901234567890.1234567890, 12345678901234567890123456789012345678, 123.45, 12300, 1e-300, true,
   'zero‍width​joiner', 'x', '2000-01-01 00:00:00', '2000-01-01 00:00:00+14', '2000-01-01', '\x0102');

-- Intervals, which Cayenne does not accelerate, in a table of their own.
CREATE TABLE iv_t (id int PRIMARY KEY, iv interval);
INSERT INTO iv_t VALUES (1, NULL), (2, '-178000000 years'), (3, '178000000 years'),
  (4, '1 year 2 mons 3 days 04:05:06.789'), (5, '-1 days -00:00:01'), (6, '00:00:00.000001');

-- Two rows whose bigint sum is past the bigint range, and one that returns it.
CREATE TABLE overflow_t (id int PRIMARY KEY, v bigint);
INSERT INTO overflow_t VALUES (1, 9223372036854775807), (2, 1), (3, -1);

-- A table and columns whose names need quoting.
CREATE TABLE "Mixed Case Table" ("Id" int PRIMARY KEY, "Col With Space" text, "camelCol" int, "émoji 🦀" text);
INSERT INTO "Mixed Case Table" VALUES (1, 'one', 10, 'crab'), (2, NULL, 20, NULL), (3, 'three', NULL, '🦀');

-- Changed by ALTER TABLE while Spice runs.
CREATE TABLE drift (id int PRIMARY KEY, a text);
INSERT INTO drift VALUES (1, 'x'), (2, 'y');
