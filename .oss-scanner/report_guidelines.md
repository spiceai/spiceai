# How we would like reports written

## Layout and length

One finding per report, and one root cause per finding. Keep it to about a page, with these sections in this order:

1. Summary: two or three sentences saying what an attacker can do and from which position.
2. Affected: the commit that was scanned, the crate, and the files and line numbers.
3. Attacker and preconditions: which attacker from `.oss-scanner/threat_model.md` this is (unauthenticated client, client with a read-only or read-write API key, cluster peer, content of a configured source, model output), and every Spicepod setting or build feature the finding depends on.
4. Reproduction.
5. Impact, with the severity and the line of the scale in `.oss-scanner/threat_model.md` that gives it.
6. Suggested fix.

## What every report should state

- A reproduction against the built `spiced`, not only a path through the code: the `spicepod.yaml`, the exact commands, and the output they printed, pasted as it was. A finding that was read from the code or shown only in a unit test, and not reproduced against a running `spiced`, must say "Unverified, code inspection only" in its summary.
- Whether it holds in the default configuration. If it does not, name the setting that enables it.
- Which protocols were tried (HTTP, Flight, Flight SQL, MCP, OTLP, the cluster port) and which are affected. The public protocols are meant to enforce the same API keys and the same read-only and read-write distinction (the cluster port uses mutual TLS instead), so say when one differs.
- The behaviour that was expected and where that expectation comes from: the documentation, or a numbered threat in `docs/threat_models/`.
- For a crash: the backtrace (`RUST_BACKTRACE=1`), and whether the process exits or only the one request fails. The scanned build has debug assertions and overflow checks on and a release build does not, so when the crash is one of those, say what a release build does at that point.
- For a flaw in a dependency or a fork: the crate and the version or revision in `Cargo.lock`, the path by which `spiced` reaches it, and whether the upstream project is affected too.
- What was not tested.

## Style

- Start the title with the crate or component: `runtime-http: ...`.
- Markdown, with commands and output in fenced code blocks. No tables.
- Plain statements. Do not call something confirmed, exploitable or critical unless the reproduction in the report shows it.
- Leave credentials and key material out of the report, including test fixtures.
