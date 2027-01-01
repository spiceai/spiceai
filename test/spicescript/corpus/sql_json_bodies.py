#!/usr/bin/env python3
"""Generate local/sql-json-bodies.yaml: the `/v1/sql` request body rules.

JSON is chosen by the media type and subtype of Content-Type, whatever its case
and parameters; any other type is SQL text. A JSON body needs `sql`, and its
`parameters` may be absent, null, an array (positional `$n`) or an object
(named `:name`), with scalar values.
"""
import json, pathlib

JSON_OK = [
    'application/json', 'application/json; charset=utf-8', 'application/json;charset=UTF-8',
    'Application/JSON', 'APPLICATION/JSON; CHARSET=UTF-8', 'application/json ; charset=utf-8',
    'application/json;', 'application/json; boundary=x',
]
SQL_TEXT = ['text/plain', 'text/plain; charset=utf-8', 'text/html', 'application/octet-stream',
            'application/x-www-form-urlencoded', 'application/sql', 'text/x-sql']
J = '{"sql": "SELECT 1 AS one"}'

def q(s):  # a YAML double-quoted scalar (JSON escapes are valid)
    return json.dumps(s, ensure_ascii=False)

def step(body, ct, status, extra=''):
    hdr = f", headers: {{ content-type: {q(ct)} }}" if ct is not None else ''
    return f"  - http: {{ method: POST, path: /v1/sql, body: {q(body)}{hdr} }}\n    expect: {{ status: {status}{extra} }}\n"

out = []
out.append("\n  # JSON by media type, in any case and with any parameters.\n")
for ct in JSON_OK:
    out.append(step(J, ct, 200, ", body-contains: '\"one\":1'"))
out.append("\n  # Any other media type is SQL text, so a JSON object is not valid SQL.\n")
for ct in SQL_TEXT:
    out.append(step(J, ct, 400, ", body-contains: ParserError"))
out.append("  - http: { method: POST, path: /v1/sql, body: 'SELECT 1 AS one' }\n    expect: { status: 200, body-contains: '\"one\":1' }\n")
for ct in SQL_TEXT:
    out.append(step('SELECT 1 AS one', ct, 200, ", body-contains: '\"one\":1'"))

BODIES = [
    ('sql only', '{"sql": "select 1 as one"}', 200, '"one":1'),
    ('parameters null', '{"sql": "select 1 as one", "parameters": null}', 200, '"one":1'),
    ('parameters empty array', '{"sql": "select 1 as one", "parameters": []}', 200, '"one":1'),
    ('parameters empty object', '{"sql": "select 1 as one", "parameters": {}}', 200, '"one":1'),
    ('positional integer', '{"sql": "select $1 as v", "parameters": [7]}', 200, '"v":7'),
    ('named integer', '{"sql": "select :a as v", "parameters": {"a": 7}}', 200, '"v":7'),
    ('positional string', '{"sql": "select $1 as v", "parameters": ["x"]}', 200, '"v":"x"'),
    ('positional boolean and null', '{"sql": "select $1 as a, $2 as b", "parameters": [true, null]}', 200, '"a":true,"b":null'),
    ('positional float', '{"sql": "select $1 as v", "parameters": [1.5]}', 200, '"v":1.5'),
    ('largest signed integer', '{"sql": "select $1 as v", "parameters": [9223372036854775807]}', 200, '"v":9223372036854775807'),
    ('smallest signed integer', '{"sql": "select $1 as v", "parameters": [-9223372036854775808]}', 200, '"v":-9223372036854775808'),
    ('unicode raw', '{"sql": "select \'日本\' as v"}', 200, '"v":"日本"'),
    ('unicode escape', '{"sql": "select \\u0027x\\u0027 as v"}', 200, '"v":"x"'),
    ('unknown field ignored', '{"sql": "select 1 as one", "foo": 1}', 200, '"one":1'),
    ('trailing newline', '{"sql": "select 1 as one"}\n', 200, '"one":1'),
    ('leading whitespace', '  {"sql": "select 1 as one"}', 200, '"one":1'),
    ('too few parameters', '{"sql": "select $1 as a, $2 as b", "parameters": [1]}', 400, 'No value found for placeholder'),
    ('nested array parameter', '{"sql": "select $1 as v", "parameters": [[1, 2]]}', 400, 'Nested arrays or objects'),
    ('nested object parameter', '{"sql": "select $1 as v", "parameters": [{"a": 1}]}', 400, 'Nested arrays or objects'),
    ('parameters a string', '{"sql": "select 1", "parameters": "x"}', 400, 'Parameters must be a JSON array or an object'),
    ('parameters a number', '{"sql": "select 1", "parameters": 5}', 400, 'Parameters must be a JSON array or an object'),
    ('missing sql', '{"parameters": [1]}', 400, 'missing field `sql`'),
    ('sql null', '{"sql": null}', 400, 'expected a string'),
    ('sql a number', '{"sql": 5}', 400, 'expected a string'),
    ('sql an array', '{"sql": ["select 1"]}', 400, 'expected a string'),
    ('empty sql', '{"sql": ""}', 400, 'No SQL statements'),
    ('blank sql', '{"sql": "   "}', 400, 'No SQL statements'),
    ('duplicate sql field', '{"sql": "select 1 as a", "sql": "select 2 as a"}', 400, 'duplicate field'),
    ('empty object', '{}', 400, 'missing field `sql`'),
    ('empty body', '', 400, 'Invalid JSON'),
    ('trailing garbage', '{"sql": "select 1 as one"} xyz', 400, 'trailing characters'),
    ('two statements', '{"sql": "select 1 as a; select 2 as b"}', 400, 'single SQL statement'),
    ('number out of range', '{"sql": "select $1 as v", "parameters": [1e400]}', 400, 'number out of range'),
]
out.append("\n  # JSON body shapes.\n")
for name, body, status, contains in BODIES:
    out.append(f"  # {name}\n")
    out.append(step(body, 'application/json', status, f", body-contains: {q(contains)}"))
out.append("\n  # The same parameterized query with the charset form of the type.\n")
out.append(step('{"sql": "select $1 as v", "parameters": [41]}', 'application/json; charset=utf-8', 200, ", body-contains: '\"v\":41'"))
out.append(step('{"sql": "select :n + 1 as v", "parameters": {"n": 41}}', 'Application/JSON', 200, ", body-contains: '\"v\":42'"))

head = '''name: sql-json-bodies
duration: 20s
tags: [long]
description: >
  `POST /v1/sql` takes JSON when Content-Type's media type and subtype are
  `application/json`, whatever their case or parameters (a charset, a boundary,
  spaces, a trailing semicolon), and SQL text for every other type, including
  `text/plain`, `text/html`, `application/octet-stream` and a form type. A JSON
  body needs a string `sql`; `parameters` may be absent, null, an empty array
  or object, an array of scalars for `$n` or an object of scalars for `:name`,
  and keeps booleans, nulls, strings, floats and 64-bit signed integers exact.
  A missing, null, non-string, empty or duplicated `sql`, nested parameter
  values, a string or number as `parameters`, too few parameters, two
  statements, trailing text and a number out of range are each a 400 that
  names the fault.

spicepod:
  version: v1
  kind: Spicepod
  name: sql-json-bodies

steps:
  - start: {}
'''
path = pathlib.Path(__file__).resolve().parent.parent / 'local' / 'sql-json-bodies.yaml'
path.write_text(head + ''.join(out))
print('wrote', path)
