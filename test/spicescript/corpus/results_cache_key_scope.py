#!/usr/bin/env python3
"""Generate local/results-cache-key-scope.yaml.

Which requests share a results-cache entry, as each key mode defines it:
  plan   : the logical plan and the bound parameters (whitespace, case and a
           trailing semicolon do not matter);
  sql    : the raw SQL text and the bound parameters;
  client : the `Spice-Cache-Key` value, the raw SQL text and the bound parameters
           (the key never stands for the whole request).
Every request is a MISS unless an earlier request in its case shares its entry.
"""
import json, pathlib

MODES = ['plan', 'sql', 'client']
CLIENT_KEY = 'scope-k'
KEY128 = 'k' * 128
KEY129 = 'k' * 129


def sql_step(mode, body, params, status, header=None, extra_headers=None):
    hdrs = {}
    if mode == 'client' and header is not False:
        hdrs['Spice-Cache-Key'] = header or CLIENT_KEY
    if extra_headers:
        hdrs.update(extra_headers)
    if params is not None:
        hdrs['content-type'] = 'application/json'
        payload = json.dumps({'sql': body, 'parameters': params})
    else:
        payload = body
    h = ''
    if hdrs:
        h = ', headers: { ' + ', '.join(f'{k}: {v}' for k, v in hdrs.items()) + ' }'
    return (f"  - http: {{ path: /v1/sql, body: {payload!r}{h} }}\n"
            f"    expect: {{ status: 200, headers: {{ results-cache-status: {status} }} }}\n"
            f"    only: {mode}\n")


CASES = []  # (title, [(body, params, {mode: status})])

def case(title, *reqs):
    CASES.append((title, reqs))

A = lambda k: f"SELECT count(*) + {k} AS n FROM v"
ALL = lambda s: {m: s for m in MODES}
case('the same request again', (A(1), None, ALL('MISS')), (A(1), None, ALL('HIT')))
case('whitespace and case', (A(2), None, ALL('MISS')),
     ('select   count(*) + 2   as n    from   v', None, {'plan': 'HIT', 'sql': 'MISS', 'client': 'MISS'}))
case('a trailing semicolon', (A(3), None, ALL('MISS')), (A(3) + ';', None, {'plan': 'HIT', 'sql': 'MISS', 'client': 'MISS'}))
case('a comment', (A(4), None, ALL('MISS')),
     ('SELECT count(*) /* c */ + 4 AS n FROM v', None, {'plan': 'HIT', 'sql': 'MISS', 'client': 'MISS'}))
case('another table', (A(5), None, ALL('MISS')), (A(5).replace('FROM v', 'FROM w'), None, ALL('MISS')),
     (A(5), None, ALL('HIT')), (A(5).replace('FROM v', 'FROM w'), None, ALL('HIT')))
P = lambda k: f"SELECT $1 + {k} AS v"
case('another parameter value', (P(6), [7], ALL('MISS')), (P(6), [8], ALL('MISS')), (P(6), [7], ALL('HIT')), (P(6), [8], ALL('HIT')))
case('parameter types', (P(7), [1], ALL('MISS')), (P(7), [1.5], ALL('MISS')), (P(7), [2], ALL('MISS')),
     (P(7), [1], ALL('HIT')), (P(7), [1.5], ALL('HIT')))
Q = "SELECT $1 AS v"
case('parameter kinds of one value', (Q, [1], ALL('MISS')), (Q, [1.0], ALL('MISS')), (Q, ['1'], ALL('MISS')),
     (Q, [True], ALL('MISS')), (Q, [None], ALL('MISS')), (Q, [1], ALL('HIT')), (Q, [1.0], ALL('HIT')),
     (Q, ['1'], ALL('HIT')), (Q, [True], ALL('HIT')), (Q, [None], ALL('HIT')))
case('two parameters in the other order', ('SELECT $1 AS a, $2 AS b', [1, 2], ALL('MISS')),
     ('SELECT $1 AS a, $2 AS b', [2, 1], ALL('MISS')), ('SELECT $1 AS a, $2 AS b', [1, 2], ALL('HIT')))
case('a literal and a parameter (one plan, two texts)', ('SELECT 77 AS v', None, ALL('MISS')), (Q, [77], {'plan': 'HIT', 'sql': 'MISS', 'client': 'MISS'}),
     ('SELECT 77 AS v', None, ALL('HIT')))
case('a limit', ('SELECT id FROM v ORDER BY id LIMIT 1', None, ALL('MISS')), ('SELECT id FROM v ORDER BY id LIMIT 2', None, ALL('MISS')),
     ('SELECT id FROM v ORDER BY id LIMIT 1', None, ALL('HIT')))

HEAD = '''name: results-cache-key-scope
duration: 60s
tags: [long]
description: >
  Which requests share a results-cache entry, for each key mode. Under the plan
  key a query shares its entry with the same query in other whitespace and
  case, with a trailing semicolon or a comment; under the SQL key and under a
  client `Spice-Cache-Key` it does not (the client key is an extra partition and
  never the whole key). In every mode the bound parameter values and their
  types, another table, another limit, and a literal in place of a parameter
  each have an entry of their own. A client key is case-sensitive; a key of 128
  word characters or dashes is a partition of its own, while one of 129, or
  with another character, is ignored and the request uses the shared entry.

variants:
  plan: {}
  sql: { spicepod: { runtime: { caching: { sql_results: { cache_key_type: sql } } } } }
  client: {}

spicepod:
  version: v1
  kind: Spicepod
  name: results-cache-key-scope
  runtime:
    caching:
      sql_results:
        enabled: true
        item_ttl: 120s
  views:
    - name: v
      sql: SELECT * FROM (VALUES (1), (2), (3)) AS t(id)
    - name: w
      sql: SELECT * FROM (VALUES (10), (20)) AS t(id)

steps:
  - start: {}
'''

out = []
for title, reqs in CASES:
    out.append(f"\n  # {title[0].upper() + title[1:]}.\n")
    for body, params, st in reqs:
        for mode in MODES:
            out.append(sql_step(mode, body, params, st[mode]))

# The client key's own rules (client variant only).
rules = ["\n  # The client key: case-sensitive, 128 characters at most, word characters and dashes.\n"]
base = A(100)
# an entry with no key at all
rules.append(f"  - http: {{ path: /v1/sql, body: {base!r} }}\n    expect: {{ status: 200, headers: {{ results-cache-status: MISS }} }}\n    only: client\n")
for key, first, second, note in [
    ('scope-k', 'MISS', 'HIT', 'a valid key is a partition of its own'),
    ('Scope-K', 'MISS', 'HIT', 'keys are case-sensitive'),
    ('scope_k-1', 'MISS', 'HIT', 'underscores and digits are allowed'),
    (KEY128, 'MISS', 'HIT', '128 characters are allowed'),
    (KEY129, 'HIT', 'HIT', 'a key of 129 characters is ignored: the unkeyed entry serves it'),
    ('a.b', 'HIT', 'HIT', 'a dot is not allowed, so the key is ignored'),
    ('a:b', 'HIT', 'HIT', 'a colon is not allowed, so the key is ignored'),
    ('a b', 'HIT', 'HIT', 'a space is not allowed, so the key is ignored'),
    ('a$$', 'HIT', 'HIT', 'a dollar sign is not allowed, so the key is ignored'),
]:
    rules.append(f"  # {note}.\n")
    for st in (first, second):
        rules.append(f"  - http: {{ path: /v1/sql, body: {base!r}, headers: {{ Spice-Cache-Key: '{key}' }} }}\n"
                     f"    expect: {{ status: 200, headers: {{ results-cache-status: {st} }} }}\n    only: client\n")
# two different valid keys share nothing, and the unkeyed entry is not theirs
text = HEAD + ''.join(out) + ''.join(rules)
path = pathlib.Path(__file__).resolve().parent.parent / 'local' / 'results-cache-key-scope.yaml'
path.write_text(text)
print('wrote', path)
