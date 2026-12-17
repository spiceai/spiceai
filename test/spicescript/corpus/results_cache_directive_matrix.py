#!/usr/bin/env python3
"""Generate local/results-cache-directive-matrix.yaml.

The expected answer for each request comes from RFC 9111 and from the cache's
own rules, not from running it: with `item_ttl` T and a stale-while-revalidate
window S, an entry of age a is served

  no directive, only-if-cached : fresh (HIT) for a < T, STALE for T <= a < T+S,
                                 else a miss (or 504 under only-if-cached);
  min-fresh=N                  : HIT for a < T-N, else a miss, never STALE;
  max-stale=N                  : like no directive, but the stale part ends at
                                 T+min(N, S); a bare max-stale allows all of S;
  no-cache                     : always BYPASS.

With no stale-while-revalidate window the stale part is empty.
"""
import itertools, pathlib, textwrap

T, S = 4, 6
AGES = [0.5, 2, 3.5, 5.5, 8.5, 11.5]
DIRECTIVES = ['', 'only-if-cached', 'min-fresh=1', 'min-fresh=3', 'min-fresh=5',
              'max-stale=0', 'max-stale=3', 'max-stale=100', 'max-stale', 'no-cache']


def expect(directive, age, swr):
    window = S if swr else 0
    if directive == 'no-cache':
        return 'BYPASS'
    if directive in ('', 'only-if-cached'):
        if age < T:
            return 'HIT'
        if age < T + window:
            return 'STALE'
        return '504' if directive else 'MISS'
    if directive.startswith('min-fresh='):
        return 'HIT' if age < T - int(directive.split('=')[1]) else 'MISS'
    if directive == 'max-stale':
        limit = T + window
    else:
        limit = T + min(int(directive.split('=')[1]), window)
    if age < T:
        return 'HIT'
    return 'STALE' if age < limit else 'MISS'


def step(sql_k, directive, status):
    headers = f", headers: {{ Cache-Control: {directive} }}" if directive else ''
    body = f"SELECT count(*) + {sql_k} AS n FROM v"
    if status == '504':
        exp = "{ status: 504, lacks-headers: [results-cache-status] }"
    else:
        exp = f"{{ status: 200, headers: {{ results-cache-status: {status} }}, body-contains: '\"n\":{3 + sql_k}' }}"
    return f"  - http: {{ path: /v1/sql, body: {body!r}{headers} }}\n    expect: {exp}\n"


def build():
    out = []
    k = 1000
    for age in AGES:
        out.append(f"\n  # Entries made now are probed when each is {age} s old.\n")
        entries = {}
        for d in DIRECTIVES:
            k += 1
            entries[d] = k
            out.append(f"  - http: {{ path: /v1/sql, body: 'SELECT count(*) + {k} AS n FROM v' }}\n"
                       f"    expect: {{ status: 200, headers: {{ results-cache-status: MISS }} }}\n")
        out.append(f"  - sleep: {int(age * 1000)}ms\n")
        for d in DIRECTIVES:
            out.append('SWR:' + str(entries[d]) + ':' + d + '\n')
    return ''.join(out)


HEAD = '''name: results-cache-directive-matrix
duration: 400s
tags: [long]
description: >
  The SQL results cache answers each request Cache-Control directive (none,
  only-if-cached, min-fresh=1, 3 and 5, max-stale=0, 3, 100 and without a
  value, and no-cache) for an entry of each age (0.5, 2, 3.5, 5.5, 8.5 and 11.5
  s, against an item_ttl of 4 s) as RFC 9111 and the cache's rules say: a fresh
  entry is a HIT, one past item_ttl and inside the stale-while-revalidate
  window is STALE unless min-fresh forbids it, an expired one is a MISS (a 504
  under only-if-cached), min-fresh=N serves only an entry still fresh for N
  more seconds, max-stale=N ends the stale part at item_ttl plus N (at most
  the window), and no-cache is BYPASS at every age. With no window there is
  no stale part. Keyed by the plan and by the SQL text.

variants:
  plan-key-window: {}
  sql-key-window: { spicepod: { runtime: { caching: { sql_results: { cache_key_type: sql } } } } }
  plan-key-no-window: { spicepod: { runtime: { caching: { sql_results: { stale_while_revalidate_ttl: null } } } } }

spicepod:
  version: v1
  kind: Spicepod
  name: results-cache-directive-matrix
  runtime:
    caching:
      sql_results:
        enabled: true
        item_ttl: 4s
        stale_while_revalidate_ttl: 6s
  views:
    - name: v
      sql: SELECT * FROM (VALUES (1), (2), (3)) AS t(id)

steps:
  - start: {}
'''

body = build()
final = []
for line in body.splitlines(keepends=True):
    if line.startswith('SWR:'):
        _, kk, d = line.strip().split(':', 2)
        age = None
        final.append(('SWR', int(kk), d))
    else:
        final.append(line)
# Render the probe steps for both window settings: a step is emitted once per
# variant family with `only:`.
text = []
age_index = -1
for item in final:
    if isinstance(item, tuple):
        _, kk, d = item
        # find this entry's age: ages are consumed in blocks of len(DIRECTIVES)
        pass
    text.append(item)
# second pass: assign ages by order
out = []
count = 0
for item in final:
    if isinstance(item, tuple):
        _, kk, d = item
        age = AGES[count // len(DIRECTIVES)]
        count += 1
        for swr, only in ((True, '[plan-key-window, sql-key-window]'), (False, 'plan-key-no-window')):
            s = step(kk, d, expect(d, age, swr)).rstrip('\n') + f"\n    only: {only}\n"
            out.append(s)
    else:
        out.append(item)

path = pathlib.Path(__file__).resolve().parent.parent / 'local' / 'results-cache-directive-matrix.yaml'
path.parent.mkdir(exist_ok=True)
path.write_text(HEAD + ''.join(out))
print('wrote', path, len(out), 'chunks')
