#!/usr/bin/env python3
"""check_result_schema.py <grpc uri> <cases.json>

Runs each case through Python ADBC Flight SQL. ADBC fails a query whose GetFlightInfo schema
differs from its DoGet stream schema ("endpoint 0 returned inconsistent schema"). A case with
"params" is prepared, bound and executed; one without runs as a plain statement.
Exits 1 if any case errors or returns a row count other than its "rows".
"""
import json
import sys
import warnings

import adbc_driver_flightsql.dbapi as flightsql

warnings.filterwarnings("ignore")


def main() -> int:
    uri, cases_path = sys.argv[1], sys.argv[2]
    with open(cases_path) as f:
        cases = json.load(f)
    failed = 0
    with flightsql.connect(uri) as conn:
        cur = conn.cursor()
        for case in cases:
            sql, params, want = case["sql"], case.get("params"), case.get("rows")
            try:
                if params is None:
                    cur.execute(sql)
                else:
                    cur.execute(sql, tuple(params))
                table = cur.fetch_arrow_table()
                schema = str(table.schema).replace("\n", " | ")
                if want is not None and table.num_rows != want:
                    failed += 1
                    print(f"ERR rows={table.num_rows}, expected {want} schema={schema}")
                else:
                    print(f"OK rows={table.num_rows} schema={schema}")
            except Exception as e:  # noqa: BLE001 - report every failure, keep going
                failed += 1
                print("ERR", str(e).replace("\n", " | ")[:500])
            print(f"  sql: {sql}" + (f"  params: {params}" if params is not None else ""))
    print(f"{len(cases) - failed}/{len(cases)} cases OK")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
