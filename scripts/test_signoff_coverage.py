#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
"""Exercise signoff coverage with real Git, Make, and small Rust test binaries."""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SUBJECT = REPO / "scripts/signoff"


class SignoffCoverageTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="signoff-coverage-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.env = os.environ.copy()
        for name in (
            "MAKEFLAGS", "GNUMAKEFLAGS", "MFLAGS", "MAKEOVERRIDES", "MAKEFILES", "RUSTC_WRAPPER",
            "RUSTC_WORKSPACE_WRAPPER", "CARGO_TARGET_DIR", "NEXTEST_PROFILE",
            "NEXTEST_RETRIES", "NEXTEST_NO_TESTS", "NEXTEST_FLAG", "NEXTEST_FILTER_EXTRA",
            "SIGNOFF_REMOTE_RUN", "SIGNOFF_STEP_BUDGET_MINUTES",
        ):
            self.env.pop(name, None)
        self.env.update(SIGNOFF_ACTOR="audit", SIGNOFF_SKIP_TARGETED_LINT="1",
                        SIGNOFF_SKIP_TARGETED_TESTS="1", SIGNOFF_STATUS_POST_BACKOFF="")
        self.run_ok("git", "init", "-q", "-b", "trunk")
        self.run_ok("git", "config", "user.name", "signoff test")
        self.run_ok("git", "config", "user.email", "signoff@example.invalid")
        self.write(".gitignore", "target/\nstatus\ndescription\nrefresh\nprobe.sh\npulls.json\n")
        self.write("crates/probe/src/expected.snap", "expected\n")
        self.write("crates/probe/src/lib.rs", '''#[test]
fn snapshot_matches() {
    assert_eq!(include_str!("expected.snap").trim(), "expected");
}
''')
        self.write("Makefile", """.PHONY: lint-rust nextest verify-cli
lint-rust:
	@mkdir -p target
	rustc --test crates/probe/src/lib.rs -o target/probe
nextest:
	./target/probe
verify-cli:
	@echo fixture verification completed
""")
        self.commit()
        self.run_ok("git", "checkout", "-q", "-b", "change")

    def write(self, path, text):
        dest = self.root / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(text)

    def run_command(self, *args, env=None, stdin=None):
        return subprocess.run(args, cwd=self.root, env=self.env | (env or {}),
                              input=stdin, text=True, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, timeout=90)

    def run_ok(self, *args, stdin=None):
        result = self.run_command(*args, stdin=stdin)
        self.assertEqual(result.returncode, 0, result.stdout)
        return result.stdout.strip()

    def commit(self):
        # A private fixture has no remote, hook, or signing configuration.
        self.run_ok("git", "add", ".")
        tree = self.run_ok("git", "write-tree")
        parent = self.run_command("git", "rev-parse", "--verify", "HEAD")
        args = ["git", "commit-tree", tree]
        if parent.returncode == 0:
            args += ["-p", parent.stdout.strip()]
        commit = self.run_ok(*args, stdin="fixture\n")
        self.run_ok("git", "update-ref", "HEAD", commit)

    def signoff(self, env=None, args=()):
        # Keep the check runner and Make recipes intact. Replace only GitHub
        # transport and the pushed-branch precondition; nothing leaves this fixture.
        script = '''source "$1"
VCS=git
require_tools() { :; }
ensure_clean_and_pushed() { :; }
repo_slug() { echo audit/fixture; }
gh() {
    # The pull request lookup reads pulls.json, and fails without it.
    if [[ "$1 $2 $3" == "api repos/audit/fixture/commits/$(git rev-parse HEAD)/pulls --jq" ]]; then
        [[ -f pulls.json ]] && jq -r "$4" pulls.json
        return
    fi
    command gh "$@"
}
post_commit_status() { printf '%s\\n' "$3" > status; printf '%s\\n' "$4" > description; }
refresh_attestation_check() { printf '%s\\n' "$*" > refresh; }
cmd_signoff "${@:2}"
'''
        return self.run_command("bash", "-c", script, "test", str(SUBJECT), *args, env=env)

    def assert_rejected(self, result):
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertTrue((self.root / "status").exists(), result.stdout)
        self.assertEqual((self.root / "status").read_text().strip(), "failure", result.stdout)

    def test_snapshot_input_runs_the_failing_test(self):
        initial = self.run_command("make", "lint-rust", "nextest")
        self.assertEqual(initial.returncode, 0, initial.stdout)
        self.write("crates/probe/src/expected.snap", "incorrect\n")
        self.commit()
        result = self.signoff()
        self.assert_rejected(result)
        self.assertIn('left: "incorrect"', result.stdout)
        self.assertIn('right: "expected"', result.stdout)

    def test_root_fixture_input_runs_the_failing_test(self):
        # `crates/runtime-tls` embeds `test/tls/spiced_cert.pem`, outside every
        # workspace tree. A branch changing only that file must still run the
        # test that embeds it, so the trunk side carries the source and fixture.
        self.run_ok("git", "checkout", "-q", "trunk")
        self.write("test/tls/spiced_cert.pem", "expected\n")
        self.write("crates/probe/src/lib.rs", '''#[test]
fn certificate_matches() {
    assert_eq!(include_str!("../../../test/tls/spiced_cert.pem").trim(), "expected");
}
''')
        self.commit()
        self.run_ok("git", "checkout", "-q", "-B", "change")
        self.write("test/tls/spiced_cert.pem", "incorrect\n")
        self.commit()
        self.assertEqual(self.run_ok("git", "diff", "--name-only", "trunk", "HEAD"),
                         "test/tls/spiced_cert.pem")
        result = self.signoff()
        self.assert_rejected(result)
        self.assertIn('left: "incorrect"', result.stdout)
        self.assertIn('right: "expected"', result.stdout)

    def test_rename_out_of_rust_source_runs_checks(self):
        self.run_ok("git", "mv", "crates/probe/src/lib.rs", "removed.txt")
        self.commit()
        self.assertIn("R100", self.run_ok("git", "diff", "--name-status", "trunk", "HEAD"))
        result = self.signoff()
        self.assert_rejected(result)
        self.assertIn("crates/probe/src/lib.rs", result.stdout)

    def test_jj_rename_checks_both_paths(self):
        self.run_ok("git", "mv", "crates/probe/src/lib.rs", "removed.txt")
        self.commit()
        # Both Git and JJ name-only diffs emit the destination of a rename.
        # Use real Git rename detection as the transport so this guard needs no
        # JJ installation. The gate still takes its JJ branch and runs Make.
        self.assertEqual(self.run_ok("git", "diff", "--name-only", "--find-renames",
                                     "trunk", "HEAD"), "removed.txt")
        script = '''source "$1"
VCS=jj
resolve_local_base_ref() { echo trunk; }
jj() {
    local from="" to=""
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --from) from="$2"; shift 2 ;;
            --to) to="$2"; shift 2 ;;
            *) shift ;;
        esac
    done
    git diff --name-only --find-renames "$from" "$to"
}
changed_files_vs_base HEAD
run_checks HEAD
'''
        result = self.run_command("bash", "-c", script, "test", str(SUBJECT))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("crates/probe/src/lib.rs", result.stdout)
        self.assertIn("removed.txt", result.stdout)
        self.assertIn("rustc --test crates/probe/src/lib.rs", result.stdout)

    def test_local_failure_invalidates_previous_success(self):
        self.write("crates/probe/src/lib.rs", "#[test] fn wrong_rows() { assert_eq!(2, 1); }\n")
        self.commit()
        self.write("status", "success\n")
        result = self.signoff()
        self.assert_rejected(result)
        self.assertIn("wrong_rows ... FAILED", result.stdout)
        self.assertTrue((self.root / "refresh").read_text().strip().endswith(" force"))

    def test_make_dry_run_cannot_attest(self):
        self.write("crates/probe/src/lib.rs", "#[test] fn wrong_rows() { assert_eq!(2, 1); }\n")
        self.commit()
        # GNU make 4 also reads its flags from GNUMAKEFLAGS, but macOS ships
        # make 3.81, which ignores it. Passing them on make's command line gives
        # every host the 4.x behavior, so this case fails wherever it runs.
        shim = self.root / "target/gnu-make/make"
        self.write(str(shim.relative_to(self.root)),
                   f'#!/bin/sh\nexec {shlex.quote(shutil.which("make"))} $GNUMAKEFLAGS "$@"\n')
        shim.chmod(0o755)
        gnu_make = {"PATH": f"{shim.parent}{os.pathsep}{self.env['PATH']}"}
        for controls in ({"MAKEFLAGS": "n"}, {"GNUMAKEFLAGS": "-n"} | gnu_make):
            with self.subTest(controls=sorted(controls)):
                (self.root / "status").unlink(missing_ok=True)
                result = self.signoff(controls)
                self.assert_rejected(result)
                self.assertIn("wrong_rows ... FAILED", result.stdout)

    def test_diff_error_cannot_skip_checks(self):
        self.write("crates/probe/src/lib.rs", "#[test] fn wrong_rows() { assert_eq!(2, 1); }\n")
        self.commit()
        self.write("target/broken-index", "")
        result = self.signoff({"GIT_INDEX_FILE": str(self.root / "target/broken-index")})
        self.assert_rejected(result)
        self.assertIn("wrong_rows ... FAILED", result.stdout)

    def test_compare_api_requires_complete_paths(self):
        # Exercise the actual jq expression on API-shaped data. Replace only
        # transport, so count and rename parsing are the shipped implementation.
        script = '''source "$1"
repo_slug() { echo audit/fixture; }
gh() { jq -r "$4" compare.json; }
github_compare_files HEAD
'''
        cases = (
            ({"files": [{"filename": "docs/example.md"}]}, 0, "docs/example.md\n"),
            ({"files": []}, 0, ""),
            ({"files": [{"filename": "docs/moved.txt", "previous_filename": "src/lib.rs"}]},
             0, "docs/moved.txt\nsrc/lib.rs\n"),
            ({"files": [{"filename": "docs/example.md"}] * 300}, 1, ""),
            ({}, 1, None),
        )
        for payload, expected_status, expected_output in cases:
            with self.subTest(count=len(payload.get("files", [])), expected_status=expected_status):
                self.write("compare.json", json.dumps(payload))
                result = self.run_command("bash", "-c", script, "test", str(SUBJECT))
                self.assertEqual(result.returncode, expected_status, result.stdout)
                if expected_output is not None:
                    self.assertEqual(result.stdout, expected_output)

    def test_nextest_filter_cannot_hide_failure(self):
        # Run the repository's actual nextest + verify-cli recipes. Only workspace
        # selection and lint are adapted to this dependency-free external crate.
        makefile = re.sub(r"(?m)^NEXTEST_SELECTION :=[^\n]*(?:\n\t[^\n]*)*",
                          "NEXTEST_SELECTION := --workspace", (REPO / "Makefile").read_text())
        makefile = re.sub(r"(?m)^NEXTEST_FILTER :=.*$", "NEXTEST_FILTER := kind(=lib)", makefile)
        self.write("Makefile", makefile + """
lint-rust:
	@echo fixture lint
""")
        self.write("Cargo.toml", '''[package]
name = "spice"
version = "0.1.0"
edition = "2024"
[profile.lint]
inherits = "dev"
''')
        self.write("src/lib.rs", """#[test] fn harmless_pass() { assert_eq!(1, 1); }
#[test] fn deterministic_failure() { assert_eq!(2, 1); }
""")
        self.write("src/main.rs", 'fn main() { println!("spice 0.1.0"); }\n')
        self.write("tests/cli.rs", "#[test] fn cli() {}\n")
        self.write(".config/nextest.toml", "[profile.default]\nretries = 0\n")
        self.write("version.txt", "0.1.0\n")
        self.write("scripts/verify_cli_build.py", (REPO / "scripts/verify_cli_build.py").read_text())
        self.write("scripts/nextest_build_targets.py", (REPO / "scripts/nextest_build_targets.py").read_text())
        self.run_ok("cargo", "generate-lockfile", "--offline")
        self.commit()
        for controls in (
            {"NEXTEST_FILTER_EXTRA": "test(=harmless_pass)"},
            {"NEXTEST_FLAG": "harmless_pass"},
            {"MAKEFLAGS": "-- NEXTEST_FILTER_EXTRA=test(=harmless_pass)"},
        ):
            with self.subTest(controls=controls):
                result = self.signoff(controls)
                self.assert_rejected(result)
                self.assertIn("deterministic_failure", result.stdout)
                self.assertIn("1 passed, 1 failed", result.stdout)

    def test_docs_only_still_skips_rust(self):
        self.write("docs/example.md", "Documentation only.\n")
        self.commit()
        result = self.signoff()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual((self.root / "status").read_text().strip(), "success")
        # The status names the base it compared against, which Attestation checks
        # against the pull request's base (pr.yml, `Inspect developer sign-off`).
        self.assertRegex(
            (self.root / "description").read_text().strip(),
            r"^Signed off by .+ — no Rust changes vs trunk \(lint/test skipped\) in \d+s$",
        )
        self.assertFalse((self.root / "target").exists())

    def test_release_base_still_runs_rust_checks_changed_against_trunk(self):
        # A docs-only change on a release branch has no Rust change against the
        # release branch, but its pull request still brings the release branch's
        # own Rust changes, which a retarget to trunk would carry there under the
        # same `signoff` status. So the skip also needs a clean diff against trunk.
        self.run_ok("git", "checkout", "-q", "trunk")
        self.run_ok("git", "checkout", "-q", "-b", "release/1.0")
        self.write("crates/probe/src/lib.rs", "#[test] fn release_only() { assert_eq!(2, 1); }\n")
        self.commit()
        self.run_ok("git", "checkout", "-q", "-B", "change")
        self.write("docs/example.md", "Documentation only.\n")
        self.commit()
        head = self.run_ok("git", "rev-parse", "HEAD")
        self.write("pulls.json", json.dumps([{
            "state": "open", "head": {"sha": head},
            "base": {"ref": "release/1.0", "repo": {"full_name": "audit/fixture"}},
        }]))
        result = self.signoff()
        self.assert_rejected(result)
        self.assertIn("The pull request's base branch is 'release/1.0'", result.stdout)
        self.assertIn("release_only ... FAILED", result.stdout)

    def test_release_base_skips_rust_when_trunk_agrees(self):
        self.run_ok("git", "checkout", "-q", "trunk")
        self.run_ok("git", "checkout", "-q", "-b", "release/1.0")
        self.write("docs/release.md", "Release notes.\n")
        self.commit()
        self.run_ok("git", "checkout", "-q", "-B", "change")
        self.write("docs/example.md", "Documentation only.\n")
        self.commit()
        head = self.run_ok("git", "rev-parse", "HEAD")
        self.write("pulls.json", json.dumps([{
            "state": "open", "head": {"sha": head},
            "base": {"ref": "release/1.0", "repo": {"full_name": "audit/fixture"}},
        }]))
        result = self.signoff()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual((self.root / "status").read_text().strip(), "success")
        self.assertIn("No Rust-affecting files changed vs trunk or release/1.0", result.stdout)
        self.assertRegex(
            (self.root / "description").read_text().strip(),
            r"^Signed off by .+ — no Rust changes vs trunk or release/1\.0 \(lint/test skipped\) in \d+s$",
        )
        self.assertFalse((self.root / "target").exists())

    # The skip summary as pr.yml's `Inspect developer sign-off` step reads it,
    # from what GitHub keeps of the description: its first 140 characters.
    ATTESTATION_SKIP = re.compile(r"no Rust changes vs (\S+(?: or \S+)*) \(lint/test skipped\)")

    def pull_request_into(self, base, base_change=("docs/release.md", "Release notes.\n")):
        """A docs-only change on `change`, in an open pull request into `base`."""
        self.run_ok("git", "checkout", "-q", "trunk")
        self.run_ok("git", "checkout", "-q", "-b", base)
        self.write(*base_change)
        self.commit()
        self.run_ok("git", "checkout", "-q", "-B", "change")
        self.write("docs/example.md", "Documentation only.\n")
        self.commit()
        head = self.run_ok("git", "rev-parse", "HEAD")
        self.write("pulls.json", json.dumps([{
            "state": "open", "head": {"sha": head},
            "base": {"ref": base, "repo": {"full_name": "audit/fixture"}},
        }]))
        return head

    def test_base_too_long_to_name_runs_the_rust_checks(self):
        # A skip whose summary alone passes the cap cannot be read by Attestation
        # at all, so the sign-off runs the checks rather than post it.
        base = "release/" + "long-lived-maintenance-" * 4 + "branch"
        self.assertGreater(len(f"no Rust changes vs trunk or {base} (lint/test skipped)"), 140)
        self.pull_request_into(base)
        result = self.signoff()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("would not fit GitHub's 140-character description", result.stdout)
        self.assertRegex((self.root / "description").read_text().strip(),
                         r"^Signed off by audit — lint\+test passed in \d+s$")
        self.assertTrue((self.root / "target/probe").exists(), result.stdout)

    def test_missing_target_on_a_release_base_names_the_backport(self):
        # The gate's targets come from trunk's sign-off script: merging a release
        # branch that lacks one does not bring it in.
        self.pull_request_into("release/1.0")
        self.write("Makefile", (self.root / "Makefile").read_text()
                   .replace(".PHONY: lint-rust nextest verify-cli\n", ".PHONY: lint-rust nextest\n")
                   .replace("verify-cli:\n\t@echo fixture verification completed\n", ""))
        self.write("crates/probe/src/lib.rs", "#[test] fn right_rows() { assert_eq!(1, 1); }\n")
        self.commit()
        head = self.run_ok("git", "rev-parse", "HEAD")
        self.write("pulls.json", json.dumps([{
            "state": "open", "head": {"sha": head},
            "base": {"ref": "release/1.0", "repo": {"full_name": "audit/fixture"}},
        }]))
        result = self.signoff()
        self.assert_rejected(result)
        self.assertIn("This branch's Makefile has no rule for: verify-cli", result.stdout)
        self.assertIn("Merge release/1.0 into the branch to pick the target up, or, if release/1.0 lacks it "
                      "too, backport it there from trunk first, then sign off again.", result.stdout)
        self.assertIn("merge release/1.0 in, or backport the target to it from trunk and sign off again",
                      result.stdout)
        # The status names the merge alone; the backport clause does not fit its
        # 140 characters with the longest login.
        self.assertRegex((self.root / "description").read_text().strip(),
                         r"^Gate make target missing after \d+s — checks did not run, merge release/1\.0 in "
                         r"\(triggered by audit\)$")

    # The base an unverified sign-off was signed for, as pr.yml's `Inspect
    # developer sign-off` step reads it from the first 140 characters: the mark
    # right after the attribution, before any note.
    ATTESTATION_NOT_RUN = re.compile(r"^(?:Signed off by [^—()]+ )?\(checks not run, base (\S+)\)(?: — |$)")

    def test_unverified_sign_off_names_trunk_without_a_pull_request(self):
        result = self.signoff(args=("-f", "--no-verify"))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual((self.root / "status").read_text().strip(), "success")
        self.assertEqual((self.root / "description").read_text().strip(),
                         "Signed off by audit (checks not run, base trunk)")
        self.assertFalse((self.root / "target").exists(), "an unverified sign-off ran the checks")

    def test_unverified_sign_off_names_the_pull_requests_base(self):
        self.pull_request_into("release/1.0")
        result = self.signoff(args=("-f", "--no-verify"))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual((self.root / "status").read_text().strip(), "success")
        self.assertEqual((self.root / "description").read_text().strip(),
                         "Signed off by audit (checks not run, base release/1.0)")

    def test_unverified_sign_off_drops_the_login_before_the_base(self):
        base = "release/" + "long-lived-maintenance-" * 4 + "branch"
        self.pull_request_into(base)
        result = self.signoff(env={"SIGNOFF_ACTOR": "a" * 39}, args=("-f", "--no-verify"))
        self.assertEqual(result.returncode, 0, result.stdout)
        description = (self.root / "description").read_text().rstrip("\n")
        # The mark is never cut: the attribution gives way to it.
        self.assertEqual(description, f"(checks not run, base {base})")
        self.assertLessEqual(len(description), 140, description)

    def test_unverified_sign_off_keeps_marks_out_of_the_signer_name(self):
        # A VCS user name is free text. An em dash in it would end the attribution,
        # and a parenthesis could pass for a mark, so Attestation would read the
        # wrong base.
        result = self.signoff(env={"SIGNOFF_ACTOR": "Pat — Lee (checks not run, base release/1.0)"},
                              args=("-f", "--no-verify"))
        self.assertEqual(result.returncode, 0, result.stdout)
        description = (self.root / "description").read_text().strip()
        self.assertEqual(description,
                         "Signed off by Pat - Lee [checks not run, base release/1.0] "
                         "(checks not run, base trunk)")
        self.assertEqual(self.ATTESTATION_NOT_RUN.search(description[:140]).group(1), "trunk")

    def test_skipped_sign_off_keeps_marks_out_of_the_signer_name(self):
        self.write("docs/example.md", "Documentation only.\n")
        self.commit()
        result = self.signoff(env={"SIGNOFF_ACTOR": "Eve (checks not run, base release/1.0)"})
        self.assertEqual(result.returncode, 0, result.stdout)
        description = (self.root / "description").read_text().strip()
        self.assertRegex(description, r"^Signed off by Eve \[checks not run, base release/1\.0\] — "
                                      r"no Rust changes vs trunk \(lint/test skipped\) in \d+s$")
        self.assertIsNone(self.ATTESTATION_NOT_RUN.search(description[:140]), description)

    def test_unverified_sign_off_refuses_a_base_too_long_to_name(self):
        base = "release/" + "long-lived-maintenance-" * 5 + "branch"
        self.assertGreater(len(f"(checks not run, base {base})"), 140)
        self.pull_request_into(base)
        result = self.signoff(args=("-f", "--no-verify"))
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"the base branch '{base}' is too long to name", result.stdout)
        self.assertFalse((self.root / "status").exists(), result.stdout)

    def test_targeted_steps_diff_against_the_pull_request_base(self):
        # A release branch takes commits trunk never sees (backports), so a pull
        # request into it, diffed against trunk, also names every crate those
        # commits touched. The base comes from the open pull request whose head
        # is the signed-off commit, and counts only when Attestation runs for it.
        self.run_ok("git", "checkout", "-q", "trunk")
        self.write("Cargo.toml",
                   '[workspace]\nresolver = "2"\nmembers = ["crates/alpha", "crates/beta"]\n')
        for name in ("alpha", "beta"):
            self.write(f"crates/{name}/Cargo.toml",
                       f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n')
            self.write(f"crates/{name}/src/lib.rs", "pub fn one() -> u8 { 1 }\n")
        self.commit()
        self.run_ok("git", "checkout", "-q", "-b", "release/1.0")
        self.write("crates/alpha/src/lib.rs", "pub fn one() -> u8 { 2 - 1 }\n")
        self.commit()
        # The other base branches Attestation runs for, at the same commit.
        for name in ("release-1.0", "feature-x"):
            self.run_ok("git", "branch", name)
        self.run_ok("git", "checkout", "-q", "-B", "change")
        self.write("crates/beta/src/lib.rs", "pub fn one() -> u8 { 3 - 2 }\n")
        self.commit()
        head = self.run_ok("git", "rev-parse", "HEAD")
        # Replace only the GitHub transport: the lookup's jq filter is the shipped one.
        script = '''source "$1"
VCS=git
repo_slug() { echo audit/fixture; }
gh() {
    [[ "$1 $2 $3" == "api repos/audit/fixture/commits/$(git rev-parse HEAD)/pulls --jq" ]] || return 1
    [[ -f pulls.json ]] || return 1
    jq -r "$4" pulls.json
}
resolve_lint_base_branch HEAD
packages=$(changed_workspace_packages HEAD)
printf 'base=%s\\npackages=%s\\n' "$LINT_BASE_BRANCH" "$packages"
'''

        def pull(base, sha=head, state="open", repo="audit/fixture"):
            return {"state": state, "head": {"sha": sha},
                    "base": {"ref": base, "repo": {"full_name": repo}}}

        both = ["alpha", "beta"]
        cases = (
            ("release base", [pull("release/1.0")], "release/1.0", ["beta"]),
            ("release- base", [pull("release-1.0")], "release-1.0", ["beta"]),
            ("feature- base", [pull("feature-x")], "feature-x", ["beta"]),
            ("trunk base", [pull("trunk")], "trunk", both),
            ("no pull request", [], "trunk", both),
            ("lookup fails", None, "trunk", both),
            ("stacked base", [pull("feature/parent")], "trunk", both),
            ("bases disagree", [pull("release/1.0"), pull("trunk")], "trunk", both),
            ("older head", [pull("release/1.0", sha="0" * 40)], "trunk", both),
            ("closed pull request", [pull("release/1.0", state="closed")], "trunk", both),
            ("another repository", [pull("release/1.0", repo="other/fork")], "trunk", both),
        )
        for name, pulls, base, packages in cases:
            with self.subTest(name):
                (self.root / "pulls.json").unlink(missing_ok=True)
                if pulls is not None:
                    self.write("pulls.json", json.dumps(pulls))
                result = self.run_command("bash", "-c", script, "test", str(SUBJECT))
                self.assertEqual(result.returncode, 0, result.stdout)
                selected = dict(line.split("=", 1) for line in result.stdout.splitlines()
                                if line.split("=", 1)[0] in ("base", "packages"))
                self.assertEqual(selected.get("base"), base, result.stdout)
                self.assertEqual(selected.get("packages", "").split(), packages, result.stdout)

    def test_gate_features_match(self):
        result = subprocess.run(
            ["make", "--no-print-directory", "-n", "lint-rust", "nextest", "verify-cli"],
            cwd=REPO, env=self.env, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout)
        features = []
        for line in result.stdout.replace("\\\n", " ").splitlines():
            if not any(command in line for command in
                       ("cargo clippy ", "cargo nextest run ", "cargo test --no-run ")):
                continue
            words = shlex.split(line)
            if "cargo" in words and "--features" in words:
                features.append(set(words[words.index("--features") + 1].split(",")))
        self.assertEqual(len(features), 4, result.stdout)
        for selected in features:
            self.assertIn("cayenne/result-correctness-duckdb", selected)
            self.assertIn("rate-control", selected)
            self.assertIn("http-functions", selected)
            self.assertEqual(selected, features[0])


if __name__ == "__main__":
    unittest.main(verbosity=2)
