"""Collect query strings that tantivy's tests pass to query-parsing helpers."""
import json, re, sys
from dataclasses import dataclass, asdict
from pathlib import Path

CALLS = re.compile(r'\b(parse_query(?:_lenient)?|parse_query_to_logical_ast|test_parse_query_to_ast_helper'
                   r'|test_is_parse_err|test_parse_query_to_logical_ast_helper(?:_with_default_fields)?'
                   r'|test_query_to_logical_ast_with_default_conjunction|parse_to_logical_ast)\s*\(')

@dataclass
class Found:
    query: str
    file: str
    line: int
    helper: str

def string_literal(src: str, i: int):
    """Parse a Rust string literal starting at src[i]; return (value, end) or None."""
    m = re.match(r'r(#*)"', src[i:])
    if m:
        hashes = m.group(1)
        start = i + m.end()
        end = src.index('"' + hashes, start)
        return src[start:end], end + 1 + len(hashes)
    if src[i] != '"':
        return None
    out, j = [], i + 1
    esc = {'n': '\n', 't': '\t', 'r': '\r', '0': '\0', '\\': '\\', '"': '"', "'": "'"}
    while src[j] != '"':
        if src[j] == '\\':
            c = src[j + 1]
            if c in esc:
                out.append(esc[c]); j += 2
            elif c == '\n':  # line continuation
                j += 2
                while src[j] in ' \t\n': j += 1
            elif c == 'u':
                k = src.index('}', j); out.append(chr(int(src[j + 3:k], 16))); j = k + 1
            elif c == 'x':
                out.append(chr(int(src[j + 2:j + 4], 16))); j += 4
            else:
                raise ValueError(f'escape {c!r}')
        else:
            out.append(src[j]); j += 1
    return ''.join(out), j + 1

found: list[Found] = []
for root in sys.argv[1:]:
    for path in Path(root).rglob('*.rs'):
        src = path.read_text()
        for m in CALLS.finditer(src):
            if src[max(0, m.start() - 3):m.start()].endswith('fn '):
                continue  # definition, not a call
            j = m.end()
            while src[j] in ' \t\n': j += 1
            # Skip a leading receiver-like arg such as `&parser,` is rare; only literal first args count.
            lit = string_literal(src, j)
            if lit is None:
                continue
            found.append(Found(lit[0], str(path), src.count('\n', 0, m.start()) + 1, m.group(1)))

seen, unique = set(), []
for f in found:
    if f.query not in seen:
        seen.add(f.query); unique.append(f)
json.dump([asdict(f) for f in unique], sys.stdout, indent=1, ensure_ascii=False)
print(f'{len(found)} calls, {len(unique)} unique queries', file=sys.stderr)
