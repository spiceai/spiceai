# GitHub connector tests

The E2E job runs a local API fixture on every change. The fixture runs the
real `spiced` binary against ten federated and accelerated datasets. It needs
Python 3 and no GitHub credentials:

```sh
python3 test/github/test_connector.py --spiced target/debug/spiced \
  --artifacts /tmp/github-connector-results --repeat 3
```

Each iteration uses its own API server, runtime ports, and application directory.
The fixture rejects a full-page registration probe with GitHub's resource-limit
error. It checks exact keys across 125 parents, pagination, SQL LIMIT pushdown,
NULL filtering, and a reviews dataset whose first parent has no reviews. Nested
connection limits must stay intact, and a PR with 26 commits must keep that
total even when its hash list contains only 25 entries. Runtime logs, API requests,
and actual SQL rows are saved under the artifact directory, including on failure.
Pass a fresh artifact directory on each invocation.

The live smoke test uses `github-cayenne-smoke.yaml` in this directory. It accelerates
five rows per GraphQL dataset and the README from the `v1.0.0` tag. `check_live.py`
requires exact row counts, populated unique keys, and downloaded file content.
Readiness is polled with a deadline; a fixed startup delay is not used.

The tests that call the live GitHub API, the live smoke test and all Rust
GitHub integration tests, live in `.github/workflows/integration_github.yml`.
The Rust tests run serially in its **GitHub Connector Integration Tests** job,
outside the three general integration partitions. Both of its jobs share a
queued workflow concurrency group because GitHub quotas span processes and runs.
They run on every `trunk_tests.yml` run, so a failure counts toward Trunk
Health, and in the merge queue only for a change to the paths in
`github_changes` (the connector, `connector-graphql`, the GitHub App token
and object-store code, these tests and their snapshots, and the workflow
itself). Failed tests are not rerun by nextest; HTTP retries remain the
connector's responsibility.

Both live CI jobs explicitly request `contents: write` for `GITHUB_TOKEN`.
GitHub's GraphQL `repository.stargazers` read requires it: the
[permission reproduction](https://github.com/spiceai/spiceai/actions/runs/34186688336)
returns `FORBIDDEN` with `contents: read` (and with `read-all`), and one row with
`contents: write`. Removing `email` from the query does not change that result.
Checkout does not persist the token. Organization tests use a token from a
separate App, whose key stays in Azure Key Vault.

`check_permissions.py` verifies the full one-row stargazers selection before
the live tests start. HTTP-success responses containing GraphQL errors fail;
authentication and permission errors are not retried. Transient transport
failures, including disconnected and truncated responses, and server/rate-limit
failures get at most three attempts with a 60-second
retry budget and a 15-second socket timeout; the CI step has a two-minute hard
timeout. A rate-limit delay beyond the budget fails explicitly without retrying
early, including GitHub's one-minute minimum when no timing headers are given.
The uploaded `permissions.json` records errors and row counts, without
tokens or profile fields. Its CLI is tested against a local HTTP server:

```sh
python3 -m unittest discover -s test/github -p test_permissions.py -v
GITHUB_TOKEN=... python3 test/github/check_permissions.py --artifacts /tmp/github-api-results
```

For local integration testing, supply `GITHUB_TOKEN` and `GITHUB_ORG_TOKEN`
through the environment or the runtime's dotenv secret store. Set
`SPICE_GITHUB_TEST_REQUIRED=1` to fail on missing credentials, as CI does. Keep the same package selection and features as your existing build.
An OAuth token or classic personal access token also needs `read:user` or
`user:email` for the requested user email fields, and `read:org` for organization
membership. Repository access alone is insufficient for the full suite.

```sh
SPICE_GITHUB_TEST_REQUIRED=1 cargo nextest run -p runtime --test integration \
  --test-threads 1 -E 'test(/^github::/)'
```

Live tests check schemas and data invariants. Mutable workflow names and rows
are not snapshot fixtures. External service outages can still fail the live
checks; the local fixture provides a reproducible regression check during one.
