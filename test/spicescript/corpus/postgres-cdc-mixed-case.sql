-- oracle-sql: SELECT count(*) AS n FROM "Orders"
SELECT count(*) AS n FROM orders_mc;
-- oracle-sql: SELECT "Id", "CustomerId", "Region", "Amount", "PlacedAt" FROM "Orders"
SELECT "Id", "CustomerId", "Region", "Amount", "PlacedAt" FROM orders_mc;
-- oracle-sql: SELECT "Region", SUM("Amount") AS s, MIN("Amount") AS lo, MAX("Amount") AS hi, COUNT(*) AS n FROM "Orders" GROUP BY "Region"
SELECT "Region", SUM("Amount") AS s, MIN("Amount") AS lo, MAX("Amount") AS hi, COUNT(*) AS n FROM orders_mc GROUP BY "Region";
-- oracle-sql: SELECT "CustomerId", SUM("Amount") AS s FROM "Orders" GROUP BY "CustomerId"
SELECT "CustomerId", SUM("Amount") AS s FROM orders_mc GROUP BY "CustomerId";
-- oracle-sql: SELECT count(*) AS n FROM "Shipments"
SELECT count(*) AS n FROM shipments_mc;
-- oracle-sql: SELECT "ShipDay", "ShipAt", "Note" FROM "Shipments"
SELECT "ShipDay", "ShipAt", "Note" FROM shipments_mc;
-- oracle-sql: SELECT "ShipDay", count(*) AS n FROM "Shipments" GROUP BY "ShipDay"
SELECT "ShipDay", count(*) AS n FROM shipments_mc GROUP BY "ShipDay";
