# CI Sign-off (developer attestation)

Spice runs the fast quality checks on the **developer's machine**, not on every
pull-request push. You run one command locally to attest your change, and a
single lightweight check — **Attestation** — validates it on the PR (only the
`enforce-pull-with-spice` PR-hygiene check runs alongside it). The heavy, full
test suite then runs **once in the merge queue**, on the actual merged result,
as the required gate.

This is our take on 37signals' [move of CI back to developer
machines](https://world.hey.com/dhh/we-re-moving-continuous-integration-back-to-developer-machines-3ac6c611),
built on the same mechanism as their open-source
[`basecamp/gh-signoff`](https://github.com/basecamp/gh-signoff). The difference:
their sign-off is the whole gate; ours only gates *entry* to the merge queue, so
the full suite still runs on the merged code before it can reach `trunk`.

## Why

Previously every PR push ran the whole suite — lint, build, unit tests,
integration tests, E2E — and then the merge queue ran much of it *again* on
merge. That is slow feedback and a lot of duplicated CI. With sign-off:

- **Fast local feedback.** `make signoff` target-lints changed crates first,
  then runs full lint + unit tests on your hardware — faster fail-first than a
  remote runner, and faster than workspace lint alone when a change is wrong.
- **No duplicated CI.** The full suite runs once, in the queue, on the merged
  commit — not on every push and again on merge.
- **Same safety.** Nothing reaches `trunk` without the full suite passing on the
  exact commit that will be merged.

## The flow

```
        ┌── you ───────────────┐      ┌── GitHub ──────────────────────────────┐
        │                      │      │                                        │
  edit → commit → push → make signoff │→ Attestation check ─(green + review)─┐  │
        │        (lint+test, posts    │  (validates the sign-off on the PR)  │  │
        │         a `signoff` status) │                                      ▼  │
        │                      │      │                              merge queue │
        │                      │      │                  full suite runs on the  │
        │                      │      │                  merged result (required)│
        │                      │      │                                      │   │
        │                      │      │                          all green → merge to trunk
        └──────────────────────┘      └────────────────────────────────────────┘
```

## For contributors

### Sign off on your change

From a clean Git checkout or JJ workspace, with your branch/bookmark pushed
and up to date:

```bash
make signoff          # targeted crate lint + tests → full lint + unit tests, then attests
```

`make signoff` first diffs the branch against `trunk` and against its base: the
base branch of the open pull request whose head is the commit you sign off,
when Attestation runs for that base (`trunk`, `release-*`, `release/*`,
`feature-*`). With no such pull request yet, or a stacked pull request into
another branch, the base is `trunk`. If neither diff has
Rust-affecting files ([the list below](#branches-with-no-rust-changes-are-fast-tracked)),
Rust lint/build/unit tests are skipped and the sign-off status is
still posted (docs/YAML-only changes — and for a branch in this
repository **Attestation** fast-tracks the PR anyway, so you don't need to run
this at all; the fast-track is same-repo only, so a docs-only PR from a fork
still needs a maintainer sign-off). The status names the bases it compared
against (`no Rust changes vs trunk or release/2.4 (lint/test skipped)`), and
Attestation rejects a skipped sign-off once the pull request's base is not one
of them, for example after a retarget: sign off again on the pushed HEAD.
A sign-off that attests without running the checks (`--no-verify`) names the
base it was signed for (`(checks not run, base trunk)`), and Attestation
rejects it the same way, because after a retarget the pull request can hold
changes the signer never saw. A status that names neither the checks it ran
nor a base, such as a `--no-verify` sign-off from before statuses named one,
is rejected too.
Otherwise it maps changed files to workspace
crates and runs, in order:

1. `make lint-rust PACKAGES="…" FEATURES="…"` — lint the crates you touched
2. `make nextest-packages PACKAGES="…" FEATURES="…"` — their unit tests
3. `make lint-rust` — the full workspace lint
4. `make nextest verify-cli` — all unit tests, then assert the `spice` binary exists.
   The slowest tests are left to `trunk_tests.yml` (see *Trunk Health*); run them
   with `make nextest-post-merge`.
   A target this checkout's `Makefile` does not define is skipped with a warning
   that names the target and the branch; the targets it does define still run,
   and a failure in one of those still fails the gate.

Steps 1-2 exist to fail fast: a lint or test failure in the crate you edited is
the likeliest outcome, and step 3 is by far the longest, so covering your own
crates first turns a late failure into an early one.
`SIGNOFF_SKIP_TARGETED_LINT=1` and `SIGNOFF_SKIP_TARGETED_TESTS=1` opt out.
Remote sign-off sets both: fail-fast is worth an extra resolve of the changed
crates' graph only while someone is watching the output, and nobody watches a
self-hosted runner — dispatch `signoff.yml` with `run_targeted_prechecks=true`
to get them back.

**The scoped steps build each crate the way the workspace builds it.** The
features come from a `cargo metadata` resolve of the whole workspace with the
gate's feature set,
package-qualified (`runtime/debezium,…`), rather than from the crate's own
defaults. A scoped crate's own defaults can omit capabilities enabled by its
workspace consumers. `RUST_GATE_FEATURES` in the Makefile defines the features
shared by full lint, nextest, CLI verification, and this metadata resolve. It
includes the Cayenne DuckDB differential tests and HTTP/Wasm function features.
If `cargo metadata` or `python3` is unavailable the targeted steps fall back to
package defaults; the full workspace gate still runs.

Nextest's test build also builds the CLI. `verify-cli` checks cargo's emitted
artifacts and executes the CLI, using the same selection, features, and profile.
The merge queue's required `E2E Test CI` separately builds the CLI and `spiced`
in the release profile, on Linux x86_64 and macOS aarch64, and runs its tests
against those binaries.

Sign-off clears inherited Make flags and nextest filters, profile, retry, and
empty-suite overrides before invoking the gate. A focused `make nextest` remains
available for development, but cannot silently narrow a sign-off. The default
nextest policy retries failures **three times**; the zero-retry correctness
overrides remain in force. A test that succeeds on a permitted retry still passes.

On success it posts a `signoff` commit status on your current `HEAD`. If the
**Attestation** check already ran and failed before the sign-off existed, the
script re-runs that job via the `gh` CLI so it turns green without you having
to open or refresh the PR. (If no run is found yet — e.g. before the PR's
first CI run — or the rerun call fails, it falls back to prompting you to
open/refresh the PR yourself.) That, together with a review, lets a
maintainer add the PR to the merge queue.

The refresh only fires while the commit it signed off is **still the head of an open
PR**. If you pushed while a long sign-off was running, it says so, names the heads
of every open PR that contains the commit, and refreshes nothing:

```
  1111111111aa is not the head of any open PR that contains it (PR heads: 2222222222bb) — not refreshing 'Attestation'.
```

That is deliberate. `pr.yml`'s concurrency group resolves its SHA term to the
literal `any-sha` on a `pull_request` event, so every attempt for a PR shares one
group — re-running the old commit's run would cancel the current head's in-flight
one, and a re-run evaluates its *original* event payload, so the verdict it
published would be for the superseded commit. The stale sign-off had nothing to
propagate anyway (its status is on a commit no longer under review), so skipping
loses nothing. Sign off again on the new head.

The sign-off is normally bound to the **exact commit** you pushed. If you push a
code change, the old sign-off no longer applies and you must run `make signoff`
again. The only exception is merging the PR's base branch. **Attestation** walks
up to 100 successive merge commits on the first-parent chain to find a sign-off.
`HEAD` must merge the current base commit, each older merged base must appear in
order on the current base branch's first-parent history, and every merge tree
must exactly match Git's conflict-free automatic result. A conflict resolution,
amended merge, octopus merge, or merge from another branch still requires a new
sign-off.
`scripts/signoff status` reports only a commit's own status; the inheritance
check runs in the PR's **Attestation** workflow.

A completed sign-off that **failed**, locally or remotely, posts a failure on
`HEAD` and refreshes **Attestation**, replacing any previous success. **Attestation**
rejects it before anything else, so an earlier sign-off cannot be inherited past
it and the fast-track paths below cannot route around it: a merge of the base
can be textually clean and still be semantically broken, and a sign-off run
against the merge is exactly what finds that out. Fix what it reported and run
`make signoff` again — the new status replaces the failed one. A `pending`
status is not a verdict and does not block inheritance.

### Fill in the Evidence section

Every PR that needs a sign-off also needs evidence in its description, in the
`🧪 Evidence` section of [the PR template](../../.github/PULL_REQUEST_TEMPLATE.md)
(the rule is *Evidence* in [`AGENTS.md`](../../AGENTS.md)). So does a PR the
no-Rust fast-track covers that changes the check itself: `pr_evidence.mjs`,
`bot_pr_evidence.sh`, their tests, the workflows that run those tests, `pr.yml`,
the PR template, `AGENTS.md`, or `.github/evals/`. **Attestation** checks it with `.github/scripts/pr_evidence.mjs`
from a checkout of the default branch's tip, which it resolves first and
verifies exactly before importing, so a PR into an older release branch is
judged by the current rule:

- The description has one Evidence section (a heading that is just
  "Evidence"; heading-shaped lines inside pasted output don't count), and it
  says more than the template comment.
- Each entry names one commit from this PR, on a line outside its output, and
  carries that output: a fenced block under it with output beyond its `$ `
  lines, or a link to a run of this repository's workflows that ran at that
  commit and executed (it concluded success or failure, with a job that ran
  steps; checked through the API). Other links, uploads, gists and checks pages are not output: paste an
  excerpt in a fenced block.
- Every check marked not run, anywhere in the description, gives a real reason
  (`Not run — <reason>`, not the placeholder and not "TODO").
- Every entry is current: no later commit changes a file the sign-off covers
  (the same list as [the no-Rust fast-track](#branches-with-no-rust-changes-are-fast-tracked),
  checked by old and new path) or anything under `test/`, unless newer entries
  re-run every command it ran. An entry's commands are the `$ ` lines in its
  pasted output that are followed by output of their own, compared as written. That is the before-and-after pattern: the
  failing run at an older commit, the same command passing at the head. A newer
  run of a different check, or of only some of the commands, refreshes nothing.
  A merge of the base counts only for files it changes against both parents:
  files both sides touched, or edited while merging. Any other merge counts for
  everything it brings in. Evidence at the head is current by definition,
  however many commits the PR has.

It checks form, not truth: whether the output shows what the PR claims is for
review. Editing the description re-runs **Attestation**. The fast-tracks skip
the check for the same reason they skip the sign-off, except as above. There is
no warning period: the check fails a PR from the moment it reaches the default
branch. A PR whose **Attestation** last ran before then stays green until its
next event, and re-running that run does not help: a re-run keeps the run's
original workflow file, which has no evidence step. So once the check lands, a
maintainer gives each open PR a fresh event (editing its description is
enough), and removes and re-adds any PR already in the merge queue, whose entry
rests on the earlier green check. A Git or API error while verifying the checker
fails the check rather than skipping it, and a default branch without the module
fails every PR except the one that introduced the check.

Like the rest of **Attestation**, the check runs the workflow file from the PR's
merge commit, as every `pull_request` workflow does, so a PR that edits `pr.yml`
can change what it checks, and a PR that changes `pr_evidence.mjs` is judged by
the copy already on the default branch, not by its own. Code-owner review of
those changes guards both: running a PR's own checker inside **Attestation** would
put the PR's code in the job that decides it.

Workflows that open PRs with generated commits (snapshot and schema updates)
write the section with `.github/scripts/bot_pr_evidence.sh`: an entry naming the
generated commit and linking the run, with the workload's command in a fenced
block. They key each branch, and so each PR, on one workload (query set, scale,
Spicepod and query options), and run one at a time per workload, so the helper
replaces the section on every run. The helper writes only while its commit is
the PR's head, reads the description back, and fails its run, before the held
runs are released, if its entry is gone or the head moved while it wrote. When a maintainer adds
commits to such a PR, or to a Dependabot bump that has left its fast-track, they
add an entry for their own run, as for any other PR.

### Reverts are fast-tracked

A pull request that only reverts commits already on the base branch passes
**Attestation** automatically — no local `make signoff` needed. Undoing a change
that already landed (and so already passed the full suite on its way in) is
low-risk, and the merge queue still re-runs the whole suite on the merged
result before it can reach `trunk`.

The **Attestation** workflow fast-tracks a PR when **all** of the following hold:

- Every commit the PR introduces is a Git revert — it carries the
  `This reverts commit <sha>.` footer that `git revert` writes. A single
  non-revert commit disqualifies the PR and it needs a normal sign-off.
- Each reverted commit is already on the base branch (an ancestor of the base
  tip). You can't fast-track "reverting" something that never merged.
- The PR is from the same repository, not a fork. Fork contributors can't
  self-sign-off anyway (posting a status needs write access), so a fork revert
  still takes a maintainer sign-off — this keeps the trusted-committer boundary.

To fast-track, just open the revert PR the normal way (e.g. `git revert <sha>`
keeps the footer intact); the check passes on its own. If you amend a revert
with extra changes, or squash the footer out of the message, it falls back to
requiring a sign-off.

### Branches with no Rust changes are fast-tracked

A pull request whose diff contains no Rust-affecting path passes **Attestation**
automatically. Those are exactly the branches `make signoff` skips every Rust
check for, so requiring it would attest a run that did no work. Docs, workflow
YAML, and spicepods land here. Renames are checked on both sides, so moving a
`.rs` file to a non-Rust path still requires a sign-off, and a diff at GitHub's
3000-file listing cap is treated as unknown rather than assumed clean. Same-repo
only, like the other fast-tracks.

Rust-affecting means Rust sources, the Cargo/toolchain config, **and the config
files the gate itself reads**:

- Every file under `crates/`, `bin/`, `tools/`, and `vendor/`, including test
  fixtures and build inputs; `*.rs`, `*.snap`, and `*.proto` elsewhere
- Files outside those trees that a Rust source names by a relative path —
  compiled in with `include_bytes!`/`include_str!` or opened by a test — such
  as the `test/tls/` PEM files, one of which a `runtime-tls` unit test pins by
  SHA-256
- `Cargo.toml`, `Cargo.lock`, `rust-toolchain[.toml]`, `.cargo/`, and `version.txt`
- `clippy.toml` (the config `make lint-rust` reads); `[.]rustfmt.toml`
- `.config/nextest.toml` — retries, slow-test timeouts, test groups
- `layers.toml`, `scripts/check_crate_layers.py`,
  `scripts/check_rust_gate_paths.py`, and
  `scripts/check_module_reachability.py` — the no-compile guards it runs — and
  `scripts/rust_guard_common.py`, the helpers those guards import
- the root `Makefile` — it holds every `-Dclippy::…` flag the gate enforces

The merge queue still runs the full suite on the merged result — its
`check_changes` gate applies the same reasoning there.

Three lists encode that set: `RUST_AFFECTING_PATH_PATTERN` in `scripts/signoff`,
`rustAffecting` in `.github/workflows/pr.yml` (which must classify the same
paths), and the `code_changes` filter in `.github/actions/check-code-changes`
(a deliberate superset — it is the shared "did any code change" default, so it
also gates integration and E2E, and it only has to *cover* the set). A path
missing from all three lands on trunk having never been linted, built, or
tested, so `make lint-rust` runs `scripts/check_rust_gate_paths.py`. It derives
what must be gated from what the `lint-rust` recipe reads (including the
`scripts/` modules its guards import), from the tracked config-file names, from
tracked sources, fixtures, and build inputs, and from the `../` path literals in
Rust sources that reach outside the source trees — rather than from a list
someone has to remember — and fails when the three drift. Change them together.

Deriving from the tracked sources is what catches a whole source *tree* going
ungated, which the config-file derivation cannot see: top-level `vendor/` holds
Rust compiled into the workspace through a `[patch.crates-io]` entry, and it
matched no `code_changes` glob, so a PR confined to it had the merge queue
report `Rust Lint` and `Build and Test` green having run zero steps
([#13120](https://github.com/spiceai/spiceai/issues/13120)). The derivation
itself is pinned by `scripts/test_check_rust_gate_paths.py`, which `lint-rust`
runs first — a clean tree exercises only the shapes it happens to contain.

### The unreachable-module guard

`make lint-rust` also runs `scripts/check_module_reachability.py`, which fails
when a file under a workspace crate's `src/`, `tests/`, `benches/` or
`examples/` is not reachable through `mod` declarations from any of that
crate's targets. Such a file compiles into nothing, so
`cargo build`, `cargo clippy`, `cargo fmt --all` and `cargo test` are all silent
about it — it looks like source and ships nothing. Four stale trees had
accumulated this way, together holding ~2,200 lines and 26 tests that had never
run ([#12735](https://github.com/spiceai/spiceai/issues/12735),
[#12737](https://github.com/spiceai/spiceai/issues/12737)).

Roots are every target `cargo metadata` lists — library, binaries, tests,
benches and examples — so auto-discovered targets, `autotests = false`, and a
`path = "…"` target override are all honoured without the script parsing
manifests. That is what catches a test that silently runs nothing: a top-level
`tests/*.rs` that a crate with `autotests = false` never declares, or a file in
a `tests/` subdirectory no `mod` reaches (see
[`integration_test_layout.md`](integration_test_layout.md)).

The walk handles the cases a regex over `mod` alone gets wrong — `#[path = "…"]`
redirects (a file loaded this way owns its directory, like `mod.rs`), every
target root owning its directory whatever it is named, a file compiled both as
a root and as another target's module (walked in each context), declarations
behind `#[cfg(…)]` (still declarations), inline `mod x { … }` nesting, and
`mod` tokens inside comments and string literals.
`scripts/test_check_module_reachability.py` covers each one.

### Dependabot bumps are fast-tracked

A Dependabot pull request that is still exactly the one commit Dependabot pushed
passes **Attestation** automatically — no local `make signoff` needed, so it can
go straight into the merge queue on review. There is no human-authored change to
attest, and the merge queue still runs the whole suite on the merged result
before it can reach `trunk`.

The **Attestation** workflow fast-tracks a PR when **all** of the following hold:

- Dependabot opened the pull request (`dependabot[bot]`).
- The PR introduces exactly one commit.
- That commit is attributed to the `dependabot[bot]` account, was committed by
  GitHub itself (its `web-flow` identity, `noreply@github.com`), and carries a
  verified signature. All three matter: Dependabot's branches live in this
  repository, so anyone with write access can push over them, and an author line
  is plain commit metadata that anyone can write. Signature verification attests
  the *committer*, not the author — so a person with a registered signing key
  could sign a commit they authored under Dependabot's name and have it verify.
  What they cannot do is claim GitHub's own committer identity, which Dependabot
  gets because its commits are created through GitHub's API.
- The PR is from the same repository, not a fork (Dependabot's branches always
  are — this keeps the trusted-committer boundary the same as for reverts).

**A bump that needs a fix needs a sign-off.** If the merge queue rejects the
bump and you push a commit to make it build — or merge the base branch into the
branch — the PR has more than Dependabot's one commit and falls back to
requiring `make signoff` like any other change. (Dependabot rebases its own
branch rather than merging, so routine base updates keep it at a single commit.)

Options:

```bash
scripts/signoff -f            # sign off even with an uncommitted/unpushed tree
scripts/signoff --no-verify   # attest without running the checks (honor system), for the PR's base
scripts/signoff --note TEXT   # add TEXT to the description (with --no-verify: where the checks ran)
scripts/signoff verify        # run the checks on HEAD, post no status (HEAD need not be pushed)
scripts/signoff status        # does HEAD have its own sign-off?
scripts/signoff --help        # full usage
```

### Sign off several PRs with one run (`scripts/signoff-batch`)

A full sign-off takes hours. `scripts/signoff-batch` runs the checks once for a
set of PRs, and then attests each PR:

```
  trunk T ──┬── #a + T ──┐
            ├── #b + T ──┼──▶ batch = T + #a' + #b' + #c' ──▶ scripts/signoff verify
            └── #c + T ──┘                                         │
                                                         pass ─────┴───── fail
                                                           │                │
                            push each #x' (no force push), │                │ push nothing; name the
                            then signoff -f --no-verify    ▼                ▼ PRs that change the
                            --note "... in batch with ..."                    failing crates
```

```bash
scripts/signoff-batch 15040 15041 '#15047'   # merged in this order
scripts/signoff-batch --plan 15040 15041     # build and check out the batch, then stop
```

1. The script pins `trunk` to one commit, T, and merges T into each PR head. These
   merges are local until the checks pass.
2. It merges the updated heads onto T, in the order given. A conflict with
   `trunk`, or between two PRs, stops the run and names the files and PRs.
3. It runs `scripts/signoff verify` on the batch, in a worktree that later runs
   reuse, so the build cache stays warm. The default worktree is
   `<checkout>-signoff-batch`; set `--worktree` or `SIGNOFF_BATCH_WORKTREE` to
   change it. The log goes to `.git/signoff-batch/<batch>.log`.
4. If the checks pass, the script asks for confirmation (skip it with `--yes`).
   Then it pushes each head and attests it. The description names the other PRs
   in the batch. A head that already had `trunk` is pushed too. Each push is
   leased on the head the batch checked, so it is rejected if the branch moved
   or was deleted during the run, and the script does not attest that PR.

If the checks fail, the script pushes and attests nothing. It reads the log for
crates that did not compile or had failing tests, and lists the PRs that change
each crate or one of its workspace dependencies. The batch stays checked out, so
you can inspect it or run the batch again without a suspect PR.

A passing batch does not prove that each PR passes alone, because one PR can
depend on another PR in the batch. The engineer who chooses the batch is
responsible for that. The merge queue still runs the full suite on each PR
before it reaches `trunk`.

### Remote sign-off (self-hosted runner)

When you can't (or don't want to) run the checks on your machine, dispatch the
**Remote Sign-off** GitHub Actions workflow on a self-hosted runner:

```bash
make signoff-remote                 # current branch; prints the command that watches the run
# equivalent to:
gh workflow run signoff.yml -f branch=<your-branch>   # prints the created run's URL
gh run watch <run-id>                                  # the number that URL ends in
```

Sign-off runs only where it is accountable: your machine, your own Amber box
(below), or the Actions runner. It deliberately never SSHes into ad-hoc hosts —
the LAN lab boxes double as benchmark machines, and a workspace build there
mid-run silently corrupts the measurement.

The Actions workflow:

0. Resolves the dispatch input to a commit, in a small GitHub-hosted `resolve`
   job, so the sign-off job can key its concurrency group on that commit
1. Checks out your branch (full history) and fetches `trunk`
2. Skips Rust checks when the branch has no Rust-affecting files. The targeted
   pre-lint and unit tests are off here (`run_targeted_prechecks` turns them on,
   with the GitHub compare API as a fallback when merge-base isn't available)
3. Runs full `make lint-rust` + `make nextest verify-cli` when Rust is affected.
   A target the checked-out `Makefile` does not define is skipped with a warning
   naming the target and the branch; remaining targets still run.
4. Posts pending → success/failure `signoff` statuses (skipping the pending when
   the commit is already signed off), then re-runs **Attestation** if needed

The checks run under a 353-minute budget, inside a 358-minute job budget, so a
run that overruns fails as a failed step rather than being terminated at the
runner pool's ~360-minute wall (which reports as `cancelled`, with no failed
step and no chance to clean up). A run that ends without a verdict leaves the
commit at `pending` either way, and never at a failure. Where the two endings
differ is only which status the handler finds:

| Ending | Handler | Effect |
| --- | --- | --- |
| Budget expired, runner died | `Resolve an incomplete sign-off` → `clear-pending` | Restates the `pending`, replacing the "in progress" wording with why the run ended |
| Externally cancelled, evicted by a re-dispatch | `Correct the sign-off status…` → `correct-cancelled` | Repairs a `failure`/`error` into `pending`; leaves an already-`pending` status as it is |

Either way, re-dispatch against the same HEAD to try again.

The state stays `pending` because nothing judged the diff. `failure` is the one
state that reads as a code failure: `pr.yml` rejects it, **Attestation** rejects it
on the head commit ([#12362](https://github.com/spiceai/spiceai/issues/12362)), and
a red `signoff` never self-clears, so the commit stays disqualified until someone
re-dispatches by hand ([#12741](https://github.com/spiceai/spiceai/issues/12741)).

`pr.yml` does not reject a `pending` — it is not a verdict — so Attestation decides
on its own terms rather than being forced red by a dead run. For an ordinary head
that means red, because HEAD really is not signed off, pointing at re-running
sign-off instead of at a defect in the diff. A head that `pr.yml` already clears —
a fast-tracked one, or one whose inheritance chain of verified base merges reaches
a `success` — stays green, which is the same latitude a cancelled run has always had.

A dormant `pending` is still distinguishable from a live one: `scripts/signoff
status` reports any non-success as not signed off, and `scripts/signoff mine` takes
its ⟳ from the in-flight run list, not from the status.

That restatement is the workflow's job, not the dying script's. Being signalled is
how a run learns its budget expired: `run_checks` returns `make`'s status and bash
reports a killed child as 128+N, so the script classifies that as reaching **no
verdict** and publishes nothing at all, saying why in its step summary. Treating it
as a check result instead would assert a code failure nothing established — on a
suite the log shows still passing, and over a `signoff=success` an earlier run may
already have earned ([#12518](https://github.com/spiceai/spiceai/issues/12518),
[#12520](https://github.com/spiceai/spiceai/issues/12520)). Declining to write is
what leaves the `pending` for `Resolve an incomplete sign-off` to describe honestly,
and leaves an existing success alone. The correction handlers cannot cover this case
after the fact: both are gated on `cancelled()`, and a budget expiry is a *failed*
step by the design above.

A status of 128+N is how that reads only when `make` dies *of* the signal. A
cancellation signals the whole process group, and a recipe line that handles it
can return an ordinary small status instead — indistinguishable, by status alone,
from a recipe that genuinely failed, which is how a cancelled run came to publish
"Sign-off checks failed" about a branch nothing judged
([#12710](https://github.com/spiceai/spiceai/issues/12710)). So a remote run also
traps `INT`/`TERM`/`HUP` for the duration of the checks and records that it was
signalled; classification reads the recorded signal *or* the 128+N status, and
either one means no verdict. The trap is armed on remote runs only, and only once
there is a `pending` on the commit to explain — a local `make signoff` keeps the
Ctrl-C that stops it.

Only one sign-off runs per commit. Both dispatch forms — `-f branch=<branch>` and
`-f pr_number=<N>` — resolve to the same commit before the sign-off job starts,
and its concurrency group is keyed on that commit, so a second dispatch for a
commit already being signed off evicts the first rather than duplicating 1-4
hours of identical work and racing it for the `signoff` status (#12472). Two open
PRs that happen to share a head commit collapse into one run for the same reason.
Dispatching after the branch tip has *moved* is a different commit, so it starts
a fresh run (and the branch-keyed group evicts the run on the stale commit).

Re-dispatching against a HEAD that is *already* signed off leaves that success in
place: the run skips the in-progress `pending` and only replaces the status once
it has a verdict of its own, so a run that never finishes cannot cost you an
attestation. `mine` still shows ⟳ while it runs — that comes from the run list,
not the commit status.

A re-dispatch that *does* fail posts `signoff=failure` and then re-runs
**Attestation** so the required check reflects that verdict. The status alone
would not close the gate — **Attestation** is the required check and `pr.yml`
does not run on commit-status changes — so the failure path forces the re-run
even when the check is already green, which is the one case the success path
deliberately skips. If the status post itself fails, the run says so and leaves
**Attestation** showing the previous sign-off; re-dispatch or push to move it.

One case the re-run cannot cover, reported by the run rather than hidden: an
**Attestation** run that is still in flight may already have read the status
this verdict replaced, so it can finish green and needs re-running by hand. A
HEAD that only merges the base branch cannot inherit past the failure, because
**Attestation** rejects a failed sign-off on HEAD before it looks for one to
inherit.

A branch whose sign-off keeps running out of budget is contending for the pool
rather than doing anything wrong. Remote runs already skip the branch-scoped
pre-checks; `-f run_targeted_prechecks=true` adds them back at the cost of a
longer run.

Requires write access to the repository (same as local sign-off — fork
contributors still need a maintainer to sign off). The lab SSH path also needs
SSH key access to the host and `gh` auth on that machine.

### Sign-off in your own Amber box (`make signoff-amber`)

When your machine is busy and you'd rather not wait for the runner pool, run the
checks in an Amber box and attest from your machine:

```bash
make signoff-amber                      # the pushed HEAD; follows the run, then attests
scripts/signoff-amber --detach          # start it and return
scripts/signoff-amber --targeted        # also run the targeted pre-lint and unit tests
scripts/signoff-amber attach [ID]       # follow this worktree's last run (or ID), then attest
scripts/signoff-amber status            # the boxes, their free disk, who holds each lease, the last run
scripts/signoff-amber stop [ID]         # stop this worktree's last run (or ID); posts nothing
scripts/signoff-amber clear BOX         # delete an idle box's target/ (its next run builds from cold)
```

It needs `gh` (logged in), `jq`, and `amber-cli` with your Amber key
(`~/.amber/door` and the key file it names), and **a box with at least 100 GiB
of disk**. A full gate measured 84 GiB on the box's disk: a 72 GiB `target/`
plus the OS, toolchain, and caches. A smaller box is refused before any check
runs. If your Amber service has no template that large, use
`make signoff-remote`.

How it works:

1. **A pool of boxes, not one per folder.** The script talks to `amber-cli`
   directly and runs in the boxes labeled `role=spiceai-signoff`. It creates them
   from the service's largest `claude-code-build-*` template
   (`SIGNOFF_AMBER_TEMPLATE` overrides). The folder-level `amber` command makes a
   box per directory and copies the folder up, so the script never uses it.
   Every worktree, and every machine on the same Amber account, shares the pool.
   - **Which box a run uses.** The warmest free box for the commit: each box
     records the commit its `target/` was last built for (or is being built
     for, while a run holds its lease), and the launcher counts the workspace
     packages a build of the new commit would rebuild there: those whose files
     changed, those whose dependencies moved in `Cargo.lock`, and every
     workspace package depending on one (all of them when the root manifest,
     toolchain or cargo config changed). Fewest wins. What a box last built
     decides it, not which branch ran there, since a workspace package rebuilds
     in place. Boxes with no record, and ties, go in an order hashed from the
     branch and the box (rendezvous hashing).
   - **When every box is busy,** the pool adds a box if it may grow, or the
     run waits for the busy box warmest for the commit. The new box is a fork
     of the pool's oldest box: Amber copies its disk in seconds, so the new
     box starts with a warm build instead of building from cold (about 1¾
     hours on 4 vCPU, against about 15 minutes warm). The source is usually mid-build, so the
     copy's first run drops the cargo fingerprints that unfinished build wrote,
     and rebuilds what it touched; a run killed mid-build is handled the same
     way. Only the first box, or a fork Amber refuses, comes from the template
     and builds from cold. When Amber cannot
     add a box (the account's limit, or no room on its server), the run waits
     too, and says why. A box that does not answer is skipped, and the pool
     does not grow while one is down, since it may be back in a moment.
   - **How large it may grow.** By default (`SIGNOFF_AMBER_BOXES=auto`) the pool
     grows to two boxes, so two sign-offs run at once without taking every box
     the account allows. It grows only into the account's spare boxes (its box
     limit less every box it has), so it never takes a box you use for
     something else.
     `SIGNOFF_AMBER_BOXES=N` sets the pool to N boxes: runs use only the oldest
     N, and it grows to N. `SIGNOFF_AMBER_BOX=<id>` runs
     everything in one box you already have.
2. **The full gate only, by default.** As on the Remote Sign-off workflow, the
   targeted `make lint-rust PACKAGES=…` and `make nextest-packages` steps are
   off. The full gate checks everything they check; they only report a failure
   in the changed crates sooner. They cost a second build of those crates under
   their own feature set, which in a shared box also costs disk. `--targeted`
   turns them back on.
3. **One warm checkout per box, kept within its disk.** Every run checks out
   the pushed SHA in `~/spiceai-signoff` in its box and keeps `target/` between
   runs. A workspace crate rebuilds in place, but a change to `Cargo.lock` or
   to the resolved features gives the affected crates new build outputs beside
   the old ones (a DataFusion fork-pin move re-keys about 58 GiB), so without
   upkeep one gate's 72 GiB `target/` fills the disk within a few runs. The
   run keeps it bounded:
   - **Before the build,** it deletes the build outputs this build cannot
     reuse: those of packages whose `Cargo.lock` entry or features changed since
     the last build, and everything built on them, found by walking cargo's
     own fingerprint graph (so build scripts and dev-dependencies are followed
     exactly).
   - **A free-space floor.** If the disk still lacks the room the build needs
     (20 GiB plus what eviction freed, or 85 GiB from cold), it clears
     `target/`; if even that is not enough, it refuses with no verdict. A
     change to the toolchain or the build profile clears `target/` too.
   - **After a passing run,** it deletes the build outputs that run never read
     (it resets their access times before the build), as long as at least half
     of them were read, which rules out a build that skipped most of the work.
   - **A disk that filled mid-run** (under 2 GiB free at a sample taken every
     2 s, or under 5 GiB when `verify` blamed the disk) gives no verdict, so
     nothing is posted: it is the box's failure, not the branch's.

   `status` shows each box's free disk, and `clear BOX` deletes an idle box's
   `target/` by hand.

   To do the same in local worktrees, run `scripts/prune-target [WORKTREE...]`
   (or `--all`; `--dry-run` only reports). It has no sign-off run to learn from,
   so it keeps the last build of each configuration, with everything that build
   was made from, and deletes the older copies. `--max-size GIB` then drops the
   builds used longest ago until each `target/` fits. It skips a
   `target/` that cargo is building in.
4. **A lease per box.** A run takes an exclusive `flock` in its box before it touches the
   checkout. The checks hold it too, so it stays held for as long as anything
   that can touch the checkout is alive, even if the run's own shell dies. A run
   that finds its box held goes to the next free box in its order. A launch
   reserves the box it chose until its run takes the lease, so two launches a
   moment apart do not both choose the same free box. A reservation names its
   box, so one a new box copied from its source is dropped. A run that
   waits for a box (every box busy, the pool at its limit) does so on that box's
   lease (`--no-wait` refuses instead). `status` names each box's holder. `stop`
   ends a run and everything it started, which releases the lease.
5. **Detached.** The run is started with `amber box exec --detach`, so it does not
   depend on your terminal or the connection. The script follows the run's log
   file and, if the stream drops, reconnects from the byte it reached. Amber
   closes a stream that has been silent for 120 s, so the follow sends a
   keepalive. Ctrl-C, or closing the terminal, stops only the follow.
6. **Set up without root.** The box may run commands with "no new privileges", so
   the run sets up what the gate assumes without `sudo`:
   - `cargo-nextest`, at the version `.github/actions/setup-nextest` pins;
   - unixodbc, unpacked under `$HOME`;
   - `localhost.`, through nss_wrapper when the box's resolver doesn't answer it.

   It also sets `CARGO_INCREMENTAL=0`, as CI does, and unsets the model-gateway
   credentials the box puts in every command's environment. A missing tool ends
   the run before `verify`, with no verdict.
7. **Attested here.** The box runs `scripts/signoff verify --verdict-file`, and
   your machine posts that verdict with `scripts/signoff attest … --via amber`,
   using your `gh` login. The box holds no GitHub credentials: it clones the
   public repository anonymously. Only a run that finished posts, and only for
   the commit it was started for:
   - A failed verdict posts `failure` and refreshes **Attestation**, as
     `make signoff` does.
   - `stop`, the run's time limit, or a box restart leave the status as it was.
   - So does a run that couldn't record its verdict.

   The status reads `Signed off by <you> via amber — lint+test passed in <N>s —
   run <id>`. The full log is saved under
   `~/.local/state/spiceai-signoff-amber/runs/<id>/`.

`attach`, `stop` and `status` default to the last run started from the current
worktree. When this worktree has no runs, `attach` and `stop` refuse and name the
machine's last run, so they never act on another worktree's run by accident.

A commit whose `scripts/signoff` predates this tool still works, in two cases.
If its `scripts/signoff` has no `verify --verdict-file`, the box takes the
verdict from the exit status:
- a pass counts only with the script's own `✓ Verified` line, whose summary the
  status repeats;
- a signal, or a pass without that line, posts nothing;
- anything else counts as a failure.

If its `scripts/signoff` still uses process substitution, which needs a
`/dev/fd` the box doesn't have, the run is refused before `verify`. Merge
`trunk` and sign off again.

### A cancelled Remote Sign-off is not a failed one

`signoff.yml` cancels in progress at two levels: the workflow's concurrency group
is keyed on the dispatch input (`signoff-<pr|branch>`), and the sign-off job's on
the commit that input resolves to (`signoff-commit-<sha>`). So re-dispatching
sign-off for a branch cancels the run before it, and so does dispatching
`-f pr_number=<N>` for a commit a `-f branch=<branch>` run is already signing off,
or the other way round. A cancelled job is
killed by signal, and a run that was signalled judged nothing — so it must publish
no verdict at all, in either direction: not the `failure` that says the branch's
checks failed, and not the `success` that would clear a branch whose checks were
cut short.

**The run declines the verdict itself.** That is the first and load-bearing layer:
the script traps `INT`/`TERM`/`HUP` for the duration of the checks, and a recorded
signal — or a 128+N status from a `make` that died of one — classifies the run as
`signalled`, which publishes no status and leaves the `pending` it posted on its
way in. Deciding in-process is what makes the decision reliable, because the script
is the one party that observes the signal unambiguously: by exit status alone, a
`make` that trapped the cancellation and returned a small status is
indistinguishable from a recipe that genuinely failed, and reading it as one is how
a cancelled run published "Sign-off checks failed" about a branch nothing judged
([#12710](https://github.com/spiceai/spiceai/issues/12710)).

A cancellation does not have to reach the script as a signal, though. The runner can
end the `Sign off` step by stopping the step's shell alone. The script and the build
under it then run on while the job goes through its remaining steps, the correction
below among them, and are reaped only when the job is torn down, a compiler first.
`make` returns a small status in between, with no signal anywhere near the script,
and a run that read it as a check failure published `signoff=failure` over a
`success` a local sign-off had earned on the same commit a few seconds earlier,
after the correction step had already found that `success` and left it alone. So
before it publishes, a remote run also checks that the process that started it is
still its parent. When it is not, the step has ended, and the run publishes no
verdict in either direction, whatever `make` returned. The first reading that finds
the step ended is kept for the rest of the run, because the teardown that follows can
leave the process table unreadable, and a reading that cannot be taken at all leaves
the verdict to the other readings and says so in the run's debug output. A local run
has no step to outlive, so the check is inert there. The check depends on the step
starting the script directly (`run: .trusted-ci/signoff -f`): a wrapper between the two
would be the script's parent and would outlive the step with it.
`scripts/test_signoff_disk_guard.sh` stages the cancelled step with real processes and
pins that line of the workflow.

`make signoff-remote` dispatches on the branch it signs off, so the script a remote run
executes is that branch's own copy (see the trusted helpers below). A branch cut before
this check existed has it once it merges `trunk`; until then, cancelling its remote
sign-off after a local one has passed can still leave `signoff=failure` on the commit,
and a fresh sign-off repairs it.

**The correction step is the backstop.** A run cannot always decline for itself: a
`SIGKILL` runs no handler, and the script can be killed in the window between
`run_checks` returning and the decline being reached — as can an older run, or a
racing one in the other concurrency group. So when the job ends cancelled the
workflow still runs:

```bash
scripts/signoff correct-cancelled [<sha>] [<owner/repo>]
```

which rewrites a `failure`/`error` left by any of those to `pending` — not
`success`, because HEAD really is not signed off, and not `error`, because
`pending` is the state Attestation already describes as "re-dispatch sign-off"
rather than as a defect in the diff. On a run that declined for itself there is
nothing to rewrite, and the step says so and exits.

**It rewrites only `failure` and `error`.** A cancelled run can find a legitimate
`success` on the commit two ways, and overwriting either would throw away checks
that passed and cost another 1-4 hour run:

- Its own `Sign off` step completed, and the cancel signal landed in the window
  before the correction ran.
- An earlier run had already signed the same commit off. Runs for one commit
  share the sign-off job's commit-keyed group whichever input dispatched them, so
  they cancel each other rather than overlap; but a re-dispatch for a commit that
  is already signed off can itself be cancelled, and it then finds that `success`.

**It reads until the commit stops changing.** The `if: cancelled()` step starts
when the `Sign off` step is *marked* cancelled, which is before that step's
process has finished writing: on one run the handler read `pending`, correctly
declined, and the `failure` it existed to withdraw was posted four seconds later,
leaving nothing that could take it back
([#12710](https://github.com/spiceai/spiceai/issues/12710)). So a `pending` — the
state a run posts on its way in, and so the one a late verdict overwrites — is
re-read for ~15s before the commit is treated as settled. The other states return
at once: a `failure`/`error` is already the verdict being withdrawn, a `success`
is settled and must not be second-guessed, and an unset context means no run got
as far as posting anything. Waiting is not licence to write — a `success` that
appears late is still left alone.

A read failure is likewise not treated as "no status" — that would license the
overwrite the guard exists to prevent. Every path exits 0, so the correction can
never add a second failure to a job that was already cancelled.

If you see `signoff=pending` with "Remote sign-off was cancelled", nothing is
wrong with the branch: dispatch sign-off again. `scripts/test_signoff_cancelled_correction.sh`
covers both directions.

The correction runs through `.trusted-ci/signoff`, so it can only work if that copy
understands the subcommand the workflow calls. Both trusted helpers are therefore read
out of the object database at the workflow file's own commit (`github.sha`) rather than
copied from the checked-out tree — the tree is the *branch under test*, which for a
branch older than the helper is a script the workflow's own call sites have outrun. That
is what left cancelled runs on older branches with a `signoff=failure` they could not
withdraw (#12657). One consequence worth knowing: a branch that changes `scripts/signoff`
or `.github/actions/**` is still signed off with the dispatch ref's version of them. To
exercise a branch's own helper changes, dispatch on that branch —
`gh workflow run signoff.yml --ref <branch> -f branch=<branch>` — which puts the workflow
and the helpers on the same commit again. `scripts/test_signoff_trusted_helpers.sh` covers
the extraction.

### Jujutsu workspaces

`make signoff` also works in non-colocated JJ workspaces (where there is a
`.jj` directory but no `.git` directory). Commit/bookmark your change and push
it normally before signing off:

```bash
jj commit -m "describe the change"
jj bookmark set my-branch -r @-
jj git push --bookmark my-branch
make signoff
```

After `jj commit`, JJ normally leaves an empty working-copy commit (`@`) on top
of the bookmarked commit. The sign-off tool recognizes that layout and attests
the pushed parent (`@-`). If `@` itself is bookmarked and pushed, it attests `@`
instead. In either case, the selected commit must exactly match a bookmark tip
on the configured remote.

The JJ remote defaults to `origin`. Set `SIGNOFF_REMOTE=<remote>` when the PR
branch is pushed elsewhere. Colocated JJ repositories continue to use the Git
path, so existing Git behavior is unchanged.

### "No developer sign-off found for &lt;sha&gt;"

The Attestation check couldn't find an applicable green `signoff` status. It
checks the PR's head commit first, then walks backward through clean, unmodified
base merges on the first-parent chain. Make sure the commit under review is
pushed, then run `make signoff` again. Any new code or manual merge resolution
needs a fresh sign-off.

### "The PR description's Evidence section is incomplete"

**Attestation** lists what is missing from the description's Evidence section
(see [Fill in the Evidence section](#fill-in-the-evidence-section)). Most often
the evidence names an older commit and a later push changed shipped code:
re-run the check at the new head and put that SHA in the section. Editing the
description re-runs the check; you don't need to push.

### "Runner out of disk — checks did not complete"

The sign-off runner's work volume filled up, so the run stopped before finishing
its judgement of your branch. **Re-dispatch it.** If it recurs on the same
runner, that machine needs space reclaimed — `target/` is shared across every
branch that pool signs off, so it grows without bound. If instead it follows
*your branch* from runner to runner, suspect the diff: a new build script,
a dependency bump, or a feature expansion can consume the volume by itself.

Sign-off refuses to start when the volume has less than 25 GiB free, and a run
whose build reports running out of disk is reported as an infrastructure failure
rather than a check failure. Without that, the failure is nearly impossible to
read correctly: the linker dies with `errno=28` thousands of lines after nextest
has already reported every test passing, on a crate the branch never touched,
with no `-->` source pointer anywhere in the log.

The floor is checked twice: once as the job's first step after checkout
(`scripts/signoff preflight-disk`), so an already-full runner is turned away
before the toolchain setup rather than after it, and again inside the run. A stop
at the early step has no commit status to explain itself — the `pending` status is
posted later — so it annotates the run instead.

A remote run watches its own build output for that error, and a watched run's
verdict is final **in both directions**. It has to be: by the time anything
measures free space again, cargo has unlinked the partial binaries it was
writing and the volume can look healthy — and conversely, on a shared pool
another run can drag the volume under any threshold while your branch is failing
for its own reasons. Measured free space is consulted only when nothing watched,
which is how a local run gets a classification at all. The verdict resets per
build step, so only the step that actually failed speaks.

"Final in both directions" applies only to a watcher that actually reported. The
watcher exits with a reserved status to say it saw the error, so a watcher that
exits any *other* non-zero way — no `awk` on the runner, a signal — is a watcher
that reached no verdict rather than one that saw nothing. That disarms the watch
and hands classification back to the free-space backstop; treating its silence as
"not disk" would blame the branch for the volume just as surely as the unwritable
marker did.

Classification's highest-ranked answer sits above every other signal: a run that
was *signalled* judged nothing at all, where the disk and cache cases all describe
a `make` that returned. That ordering matters when a budget expires on a tight
volume — calling it disk would send you to reclaim space that was never the
problem. See the budget paragraph above for what a signalled run publishes, and
the cache section below for the fourth answer.

The watch keeps its answer in a shell variable, not a file. Recording it on disk
needed an allocation at the one moment allocation is failing — and on macOS
`$TMPDIR` and the workspace are usually the same APFS container, so there was no
reliably writable place to put it. An unwritable marker read as "not a disk
failure", which blamed the branch for the volume.

Set `SIGNOFF_MIN_FREE_GIB` to change the floor. Locally both checks only warn and
the output is not watched — your own disk is yours to manage.


### "Cargo.lock does not match the manifests"

Sign-off asks cargo, before it compiles anything, whether `Cargo.lock` still
describes the workspace manifests — `cargo metadata --locked`, which is cargo's own
resolution with permission to write the lockfile withheld. If it would have to write
one, the branch is not evaluated and the status says so.

**Run `cargo update --workspace`, commit the regenerated `Cargo.lock`, and push.**
Not "run any cargo command": `cargo fmt` and `cargo --version` resolve nothing, and
anything run under `--locked` is refused for this very reason.

`pr.yml`'s `Build and Test` runs the same check, as
`scripts/signoff preflight-lockfile`, immediately after the toolchain setup — one
implementation rather than two, for the reason two copies of a guard always drift.
It answers there in about ten seconds, against the same question that job otherwise
asks in its *last* step, after the whole suite has run. On 2026-08-26 that cost 13
merge-queue branches the better part of an hour each, and the report was the single
line `Update Cargo.lock`
([#13598](https://github.com/spiceai/spiceai/issues/13598)).

The queue is also where this shape of staleness is born: one PR changes a version in
`[workspace.package]` while another adds or renames a member, git merges both
cleanly because they touch different regions of the lockfile, and the combination is
stale. Neither author can see it on their own PR, where `Attestation` is the only
job that runs — so the sign-off gate is the first place anyone can be told.

A missing lockfile reports the same way. That is cargo's own reading of `--locked`,
and it matters here because `git diff` cannot see one: a branch that deletes
`Cargo.lock` and lets the first cargo command recreate it has an *untracked* file,
which a diff-based check passes.

Two deliberate asymmetries:

- **An unrecognised cargo failure is not a verdict.** An unreachable registry or a
  manifest cargo cannot parse warns and passes; reporting it as a stale lockfile
  would send you to regenerate a file that was never the problem. The full gate
  reports the real cause minutes later with better context.
- **Because of that, the lockfile is re-checked after the gate runs.** `lint-rust`
  and `nextest` invoke cargo *without* `--locked`, so on a failure the preflight
  could not read, cargo brings the lockfile up to date on its way past. Without the
  second look, the run would post `signoff=success` for a HEAD whose committed
  lockfile does not describe it. The comparison is against a snapshot taken before
  the checks, so `scripts/signoff -f` on a tree already carrying lockfile edits is
  judged on what *this run* changed.

The guard's own wording is checked against the pinned toolchain rather than assumed:
`scripts/test_signoff_disk_guard.sh` builds a one-crate fixture whose lockfile
really is stale and asserts that cargo's refusal is still recognised, so a reworded
diagnostic after a channel bump fails a test instead of silently retiring the check.

### "Compiler cache unreachable — checks did not complete"

The pool's runners compile through `sccache` (`RUSTC_WRAPPER`, configured by
`.github/actions/setup-sccache`) against an S3-compatible endpoint on the host.
When that endpoint stops answering, sccache's server cannot start and *every*
`rustc` invocation from that moment on dies before compiling anything:

```
sccache: error: Server startup failed: cache storage failed to read: …
  error sending request for url (http://127.0.0.1:8333/sccache/…/.sccache_check):
  tcp connect error: Connection refused (os error 61)
error: process didn't exit successfully: `sccache …/rustc -vV` (exit status: 2)
```

**Re-dispatch it.** Your branch was never compiled, so nothing in that run is a
statement about it. If it recurs on the same runner, that machine's sccache
storage service is what needs attention.

The same watcher that reads the out-of-disk signature reads this one, so the same
rules apply: only sccache's own `error:` channel counts (a build that merely
*mentions* sccache and then fails to compile is still a check failure), the
verdict is only worth something on a run that armed the watch, and disk outranks
cache when both appear — a volume at zero can break the cache endpoint too, and
reclaiming space is then the remedy that fixes both. Unlike disk there is no
after-the-fact backstop: the endpoint may well be answering again by the time the
run ends, so the only evidence is what the build said while it was failing.

### "Compiler subprocess crashed — checks did not complete"

The compiler driver can lose a subprocess to a signal — a crash in `ld` itself,
the kernel killing it for memory, or the driver's own frontend going down the
same way — and reports it in its own words, with a crash snapshot beside them;
cargo then stops the build at that crate:

```
clang: error: unable to execute command: Segmentation fault: 11
clang: error: linker command failed due to signal (use -v to see invocation)
clang: note: diagnostic msg: /var/folders/…/T/linker-crash-122a1e
error: could not compile `cayenne` (test "result_correctness_vs_sqlite_test") due to 1 previous error
```

The driver words a crash in its own frontend the same way, so the status names
the class rather than the tool:

```
clang: error: unable to execute command: Segmentation fault: 11
clang: error: clang frontend command failed due to signal (use -v to see invocation)
error: could not compile `spiced` (lib) due to 1 previous error
```

**Re-dispatch it.** The artifact being produced never appeared, so the sign-off
stopped there: whatever passed before it stands (the run above had already cleared
lint), and nothing after it ran. None of that is a statement about your branch.
The hedge is the same as for an unloadable test binary: if it recurs on this
branch alone, or names a crate whose build this branch changes — a new build
script, a dependency whose objects the linker cannot digest — the diff is worth
suspecting.

The same watcher reads this signature, and both halves are required: the
compiler driver reporting a signal under its own `<driver>: error:` prefix at the
start of the line (`clang`, `cc`, `gcc`, `g++`, `collect2` and their C++ spellings;
`collect2` says `fatal error:`),
*and* cargo's `could not compile` line. This repo's own suites assert on error
strings, so a test that quotes the driver's wording and then fails stays a
verdict about the branch; a `compile_error!` or build script whose text reads
like a crash — prefix included — lands behind rustc's own `error:` rather than at
the start of the line, and stays one too; and cargo's line alone is every
ordinary compile error. Disk,
cache, and an unloadable artifact all outrank it when they appear alongside,
because each of those names a cause with its own remedy where this one only
names the symptom.

### External contributors (forks)

Posting a commit status requires write access to this repository, so
contributors working from a fork can't sign off on their own PR. A maintainer
reviews the change and signs off on your behalf (or pushes a small follow-up and
signs off). This mirrors the trusted-committer model — the full suite in the
merge queue is still the real gate.

## Trunk Health

Some tests run after merge rather than in the merge queue: `trunk_tests.yml`
runs the comprehensive set on `trunk` every 12 hours. That includes the nextest
tests the gate leaves out (`NEXTEST_POST_MERGE_FILTER` in the `Makefile`, run by
`make nextest-post-merge`), which neither `make signoff` nor the merge queue runs. A failure it finds is
tracked as an open issue labeled `trunk-broken`, or as an open PR labeled
`fixes-trunk` that fixes or reverts it. The required **Trunk Health** check
(`trunk_health.yml`) keeps those from being ignored.

**It blocks merging when either holds:**

- **Overdue:** an open `trunk-broken` issue or `fixes-trunk` PR has carried its
  label for more than 24 hours. The age counts from the most recent time the
  label was added. The 24 hours are for triage: a flake or an infrastructure
  fault should not stop all merging before anyone has looked at it.
- **Untriaged:** the last four completed scheduled `trunk_tests.yml` runs on `trunk`
  failed (cancelled runs are skipped), nothing is labeled, and nobody has
  triaged a trunk failure since the older of those runs started. Triage is
  adding or removing a `trunk-broken` or `fixes-trunk` label, or closing an
  item that carries one. Filing the failure as a `trunk-broken` issue clears
  this and starts that issue's 24 hours; dismissing an item or merging its fix
  clears it until four more runs fail. Four is high on purpose: the labeled
  items are the gate, and this only catches a failure nobody filed.

**A PR may merge anyway when any holds:**

- it is labeled `fixes-trunk`;
- it closes, by a closing keyword such as `Fixes #N`, an issue labeled
  `trunk-broken` (a plain mention does not count, nor does closing an
  unlabeled issue);
- it is a pure revert from a branch of this repository, by the same rule as
  [Reverts are fast-tracked](#reverts-are-fast-tracked)
  (`.github/scripts/pure_revert.mjs`). The rule reads the revert footers and
  does not prove the changes undo the commits, so a fork's revert needs the
  `fixes-trunk` label instead.

The merge queue merges up to three entries together once the last one's checks
pass, so the entries queued ahead of a PR merge on its run as well. In the
merge queue the gate therefore judges every PR the group would merge: its own
and those ahead of it not yet on `trunk`. A fix can't carry an unrelated PR
past the block by being queued behind it.

**Removing the label is the only override.** If an item should not block
merging (a flake, an infrastructure fault, a failure in a test that is being
retired), a maintainer removes its label. That is visible in the issue's
history and needs no admin bypass. It also counts as triage, so the failed runs
before it do not trip the untriaged condition; a failure that keeps happening
trips it again after four more failed runs.

**Where it runs.** It reports on the same branches as the other required checks, and guards only `trunk`: for a PR into a release or feature branch it passes at once, so a broken trunk never blocks a release fix. The merge-queue run is the one that blocks. The run on a
pull request is advisory: it always passes, and when merging is blocked it
posts one comment listing the blocking items and how to unblock. The run
repeats only on the PR's own events (a push, a label, an edit), so the comment
shows trunk's state as of the PR's last event: it can say blocked after the
block cleared, and a PR that sees no events gets no warning when an item
becomes overdue. The merge-queue run always reads the current state. A fork's
token cannot comment, so on a fork PR the report is in the job summary. The
gate reads labels, label events, workflow runs and the PR's closing issues
with the job's token, and runs `.github/scripts/trunk_health.mjs` from the
base commit, never the PR's. The workflow file that runs it still comes from
the PR, as for every check here, so a change to `trunk_health.yml` or to the
gate's script is a change to the gate and gets the same review as any other
`.github/` change (CODEOWNERS). When it cannot read that state in the merge
queue, it fails closed; re-run the check. Only closing links to this
repository's issues count toward the exemption.

Anyone with triage permission can add or remove the labels, so they can block
or unblock merging: the same trust level as approving or enqueueing a PR.

**Rollout.** Once `trunk_health.yml` is on `trunk`, a maintainer creates the
two labels (`gh label create trunk-broken`, `gh label create fixes-trunk`) and
runs `scripts/signoff install --yes`, which adds `Trunk Health` to the required
checks (see [Configure the ruleset](#configure-the-ruleset)). Until then the
check runs but does not block. It is safe to require before
`trunk_tests.yml` exists: with no such workflow, the untriaged condition
stays off.

## For maintainers

### What runs where

| Stage | Trigger | Checks |
| --- | --- | --- |
| Local | `make signoff` | skip Rust if no Rust-affecting files in the branch diff; else targeted `make lint-rust PACKAGES=… FEATURES=…` + `make nextest-packages PACKAGES=… FEATURES=…` (features from the workspace resolve), full `make lint-rust`, `make nextest verify-cli` |
| Remote | `make signoff-remote` | the same checks via the self-hosted `signoff.yml` workflow, without the targeted pre-checks (`run_targeted_prechecks=true` restores them); posts `signoff` |
| Amber | `make signoff-amber` | the same checks in your own Amber box, without the targeted pre-checks (`--targeted` restores them); your machine posts `signoff` |
| Pull request | `pull_request` | **Attestation** (validates the sign-off, or auto-passes a branch with no Rust-affecting files, a pure revert, or a single-commit Dependabot bump) + PR hygiene; merge-queue check names report lightweight skipped/passthrough results |
| Merge queue | `merge_group` | the full required suite (below) |
| Twice a day | `schedule` | checks that are not required (below), on trunk |
| Manual dispatch of `pr.yml` | `workflow_dispatch` | the heavy jobs, and **`Attestation` fails on purpose** — a dispatch carries no pull request payload, so there is no sign-off to read and no verdict it can honestly reach |

`Attestation` failing on a dispatch is deliberate: it is the only gate a pull
request has, so a green one that inspected nothing would satisfy that gate
outright. Do not dispatch `pr.yml` to report a missing `Attestation` on a PR —
it cannot, and the failure it posts lands on that head commit. Push to the
branch, or re-run the `pull_request`-triggered `pr` run, so the event fires with
its payload. To re-run the *sign-off* itself, dispatch `signoff.yml` instead.

Required checks in the merge queue (the `trunk` ruleset):

- `Attestation`
- `enforce-pull-with-spice`
- `Rust Lint`
- `Build and Test`
- `Integration Tests (part 1/2/3)`
- `Check Rust Licenses`
- `E2E Test CI` (a summary "gate" job over the whole E2E matrix, including the
  spicescript shards that carry the ADBC and other embedded connector coverage)
- `Verify Verus proofs` (one context for every crate that carries Verus proofs —
  `crates/hash-index` and `crates/cache` today; a normal `cargo build` erases the
  specifications, so no other check would notice a postcondition that stopped
  holding. Crate-agnostic on purpose: a crate opting in changes the verify loop
  in `verus_verify.yml`, not the required-check name)

`Features Check` (features.yml) is **not** required: that workflow is disabled,
and a required check nothing reports blocks every pull request instead of
passing it. Re-enable the workflow before adding it back to `REQUIRED_CHECKS`.

The merge queue runs only required checks, plus these, which are not in the ruleset:

- `Trunk Health`, whose purpose is to block merges;
- CodeQL (`codeql-analysis.yml`), whose results code scanning reads;
- `verify-lockfile` and `Workflow Environment Check`, which are quick and catch a bad
  action pin, or a job that bypasses the environments' secret protections, before it
  reaches trunk. Both also run on pull requests.

The other checks that are not required run twice a day on trunk, not on pull requests
or in the queue:

- `trunk_tests.yml` calls the WAL suite, the chDB lane, the Cayenne object-native
  set, the Elasticsearch tests, the Helm lint, and the model integration tests. A
  failure counts toward Trunk Health.
- `substrait_compliance.yml` has a schedule of its own, so a failure there does not
  count toward Trunk Health.

Most also run on pushes to trunk. The jobs of `integration.yml` that no required
check covers (AWS SDK, credential bridge, data components, partition table) run on
every push to trunk and in a dispatch twice a day (`integration_nightly.yml`). To check a branch before queueing
it, dispatch the workflow on that branch. Path-filtered script and configuration
checks that never ran in the queue, such as `workflow_yaml_check.yml`, still run on
pull requests.

GitHub uses one required-checks list both before queue entry and on the merge
queue commit. Therefore every required workflow triggers on both `pull_request`
and `merge_group`. On a pull request, `Attestation` is the only *quality* work
(the `enforce-pull-with-spice` hygiene check also runs); the expensive required
jobs report skipped or lightweight passthrough results under their stable check
names. On `merge_group`, those same names run the real suite, so any failure
blocks the merge. `check_changes` still lets docs-only merge groups skip work
and report success.

### Enabling it (one-time rollout)

Because this changes the checks that gate `trunk`, roll it out deliberately:

1. Review and merge the PR that adds `scripts/signoff`. Its pull-request
   workflows still report every currently required check name, allowing it to
   enter the merge queue normally; the queue runs the real suite.
2. Immediately run `scripts/signoff install --yes` so `trunk` requires
   `Attestation` plus the full merge-queue suite.
3. From then on, contributors run `make signoff`, the PR gates on `Attestation`,
   and the queue runs the full suite.

### Configure the ruleset

The required-checks list lives in the `trunk` ruleset and is applied with the
same script developers use:

```bash
scripts/signoff check          # show what trunk currently requires
scripts/signoff install        # dry run: preview the required-checks change
scripts/signoff install --yes  # apply it (needs admin on the repo)
```

`install` reads the current ruleset and swaps only the required-status-checks
list — the merge-queue settings, required approvals, and other rules are left
untouched. The single source of truth for the required list is the
`REQUIRED_CHECKS` array in [`scripts/signoff`](/scripts/signoff); if you add a
required merge-queue check, add its (stable) job name there and re-run `install`.

> **Every required check must be produced under the same stable name on both
> the PR head (`pull_request` or `pull_request_target`) and `merge_group`.** A
> missing PR check blocks queue entry; a missing merge-group check stalls the
> queue. Matrix workflows use a summary
> "gate" job with a stable name so one ruleset entry can require the whole matrix.

### Rollback

Sign-off is enabled by the ruleset, not the workflows, so you can revert the gate
without touching code: edit the `trunk` ruleset's required status checks back to
the previous list (drop `Attestation` and re-add the heavy checks), then restore
the heavy jobs on `pull_request` by removing their PR-only skip conditions.
Because the jobs continue to run on `merge_group`, the queue keeps working
throughout.
