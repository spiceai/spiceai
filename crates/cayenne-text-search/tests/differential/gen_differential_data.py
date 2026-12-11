"""Generate Rust data (queries + corpus) for the tantivy differential test."""
import json, re, sys
from dataclasses import dataclass

@dataclass
class Case:
    query: str
    source: str  # "file:line"

def rust_str(s: str) -> str:
    n = 1
    while '"' + '#' * n in s:
        n += 1
    return 'r' + '#' * n + '"' + s + '"' + '#' * n

FIELD = re.compile(r'(?:(?<=^)|(?<=[\s(+\-]))([A-Za-z_][\w.\\]*)(?=:)')

def normalize_fields(q: str) -> str:
    out, in_quote = [], False
    i = 0
    # Rewrite field names outside double quotes only.
    parts = re.split(r'("(?:[^"\\]|\\.)*")', q)
    return ''.join(p if p.startswith('"') else FIELD.sub('body', p) for p in parts)

def words(q: str) -> list[str]:
    return re.findall(r'[A-Za-z0-9]+', q.lower())

found = json.load(open(sys.argv[1]))
def source(path: str) -> str:
    for root in ("tantivy-0.26.1/", "vendor/tantivy-query-grammar/"):
        if root in path:
            return root + path.split(root, 1)[1]
    raise ValueError(path)

cases = [Case(f['query'], f"{source(f['file'])}:{f['line']}") for f in found]
seen, normalized = {c.query for c in cases}, []
for c in cases:
    n = normalize_fields(c.query)
    if n not in seen:
        seen.add(n)
        normalized.append(Case(n, c.source + " (fields renamed to body)"))

corpus, docs = [], set()
def add(doc: str):
    if doc and doc not in docs:
        docs.add(doc); corpus.append(doc)
for c in cases:
    w = words(c.query)
    add(' '.join(w)); add(' '.join(reversed(w)))
    add(' '.join(w[::2]))
for doc in ["the quick brown fox", "hello happy tax", "sea whale", "a b c d e", "b a", "a x b", "title body text"]:
    add(doc)

print("// Query strings from the tests and examples of Tantivy 0.26.1 (MIT) and of\n// vendor/tantivy-query-grammar, with a corpus built from their words.\n// Regenerate with extract_queries.py and gen_differential_data.py in this directory.")
print("pub const QUERIES: &[(&str, &str)] = &[")
for c in cases + normalized:
    print(f"    ({rust_str(c.query)}, {rust_str(c.source)}),")
print("];")
print("pub const CORPUS: &[&str] = &[")
for d in corpus:
    print(f"    {rust_str(d)},")
print("];")
print(f"{len(cases)} raw + {len(normalized)} renamed queries, {len(corpus)} docs", file=sys.stderr)
