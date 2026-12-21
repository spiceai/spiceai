#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Tests for the scripts of this skill. Expected values are written by hand from
# the inputs, not taken from a run.
#
#   python3 .agents/skills/write-release-notes/scripts/test_scripts.py

from __future__ import annotations

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import check_ste  # noqa: E402
import dependency_changes  # noqa: E402
import unlisted_merges  # noqa: E402

A, B, C = "a" * 40, "b" * 40, "c" * 40
CRATES_IO = "registry+https://github.com/rust-lang/crates.io-index"


def lock(*packages: tuple[str, str, str | None]) -> tuple:
    text = "version = 4\n"
    for name, version, source in packages:
        text += f'[[package]]\nname = "{name}"\nversion = "{version}"\n'
        text += f'source = "{source}"\n' if source else ""
    return dependency_changes.parse_lock(text, "test")


def findings(text: str, rule: str) -> list[int]:
    with tempfile.TemporaryDirectory() as directory:
        path = os.path.join(directory, "notes.md")
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(text)
        report = check_ste.check_file(path)
    return [f.line for f in report.errors + report.warnings if f.rule == rule]


class DependencyChanges(unittest.TestCase):
    def test_a_dropped_major_and_a_workspace_crate(self) -> None:
        old = lock(("zip", "6.0.0", CRATES_IO), ("zip", "9.1.2", CRATES_IO), ("runtime", "2.4.4", None))
        new = lock(("zip", "9.1.2", CRATES_IO), ("runtime", "2.4.5", None))
        self.assertEqual(
            dependency_changes.report(old, new),
            ["Locked versions that changed", "  zip: 6.0.0 9.1.2 -> 9.1.2", "", "Git revisions that moved", "  none"],
        )

    def test_one_crate_moves_to_a_revision_its_repository_already_uses(self) -> None:
        repo = "git+https://github.com/spiceai/x.git?rev=1#"
        old = lock(("core", "1.0.0", repo + A), ("left", "1.0.0", repo + A), ("right", "1.0.0", repo + B))
        new = lock(("core", "1.0.0", repo + B), ("left", "1.0.0", repo + A), ("right", "1.0.0", repo + B))
        lines = dependency_changes.report(old, new)
        self.assertIn(f"  https://github.com/spiceai/x: {A} -> {B} (1 crates: core)", lines)
        self.assertIn(
            f"    gh api --paginate 'repos/spiceai/x/compare/{A}...{B}?per_page=100' --jq "
            "'\"\\(.status), \\(.total_commits) commits\", (.commits[].commit.message | split(\"\\n\")[0])'",
            lines,
        )

    def test_an_added_revision_still_gets_a_comparison(self) -> None:
        repo = "git+https://github.com/spiceai/x.git?rev=1#"
        kept = dependency_changes.report(lock(("x", "1.0.0", repo + A)), lock(("x", "1.0.0", repo + A), ("x", "1.0.0", repo + B)))
        self.assertTrue(any(f"compare/{A}...{B}" in line for line in kept))
        new = dependency_changes.report(lock(("x", "1.0.0", CRATES_IO)), lock(("x", "1.0.0", repo + B)))
        self.assertIn("    no earlier revision: if a released version is listed above, read the commits after that version", new)

    def test_a_move_is_compared_with_every_old_revision(self) -> None:
        repo = "git+https://github.com/spiceai/x.git?rev=1#"
        old = lock(("x", "1.0.0", repo + A), ("x", "2.0.0", repo + B))
        new = lock(("x", "1.0.0", repo + C), ("x", "2.0.0", repo + B))
        lines = "\n".join(dependency_changes.report(old, new))
        self.assertIn(f"compare/{A}...{C}", lines)
        self.assertIn(f"compare/{B}...{C}", lines)
        converged = lock(("x", "1.0.0", repo + B), ("x", "2.0.0", repo + B))
        self.assertIn(f"compare/{A}...{B}", "\n".join(dependency_changes.report(old, converged)))

    def test_a_source_outside_github_is_reported(self) -> None:
        for url in ("https://gitlab.com/org/repo.git", "ssh://git@github.com/org/repo"):
            lines = dependency_changes.report(lock(("x", "1.0.0", f"git+{url}#{A}")), lock(("x", "1.0.0", f"git+{url}#{C}")))
            self.assertIn(f"  {url.removesuffix('.git')}: {A} -> {C} (1 crates: x)", lines)

    def test_a_registry_switch_at_one_version_is_reported(self) -> None:
        lines = dependency_changes.report(lock(("x", "1.0.0", CRATES_IO)), lock(("x", "1.0.0", "registry+https://r.example")))
        self.assertIn("  x: 1.0.0 -> 1.0.0 (registry+https://r.example)", lines)

    def test_a_lockfile_without_packages_is_an_error(self) -> None:
        with self.assertRaises(SystemExit):
            dependency_changes.parse_lock("version = 4\n", "test")


class UnlistedMerges(unittest.TestCase):
    def test_only_the_merged_number_counts(self) -> None:
        linked = "[#10](https://github.com/spiceai/spiceai/pull/10) [#20](https://github.com/spiceai/spiceai/pull/20)"
        subjects = [
            "Merge pull request #10 from spiceai/a",  # linked
            "[2.4] fix: b (#15) (#20)",  # linked
            "[2.4] fix: c (#20) (#30)",  # only its original is linked
            "Merge pull request #40 from spiceai/fix-#10",
            "fix: no number",
            "fix: linked only in another repository (#50)",
            "fix: linked only on another host (#60)",
            "fix: names an issue (fixes #10)",
        ]
        linked += " [upstream](https://github.com/apache/datafusion/pull/50)"
        linked += " [other](https://notgithub.com/spiceai/spiceai/pull/60)"
        self.assertEqual(unlisted_merges.unlisted(subjects, linked), subjects[2:])


class CheckSte(unittest.TestCase):
    def test_a_fork_is_reported_in_authored_text_but_not_in_a_table(self) -> None:
        text = (
            "# Spice v9\n\n"
            "Spice updates the Arrow fork.\n\n"  # 3
            "## What's New in v9\n\n"
            "### Spice Arrow Fork\n\n"  # 7
            "Spice began forking Arrow.\n\n"  # 9
            "| Dependency | v8 | v9 |\n| --- | --- | --- |\n| Arrow (Spice fork) | v1 | v2 |\n\n"  # 11 to 13, allowed
            "```\ngit fork\n```\n\n"
            "- **Spice Arrow fork**: Arrow reads more files.\n\n"  # 19
            "### Arrow fork\nProjects now load faster.\n\n"  # 21
            "## What's Changed\n\n### Changelog\n\n- pin the fork by [@a](https://github.com/a)\n"
        )
        self.assertEqual(findings(text, "internal-detail"), [3, 7, 9, 19, 21])

    def test_a_project_fork_is_a_product_feature(self) -> None:
        for sentence in ("You can now fork projects.", "The portal lists your project forks.", "You can fork a project.", "You can now fork a\nproject."):
            self.assertEqual(findings(f"# Spice v9\n\n{sentence}\n", "internal-detail"), [], sentence)

    def test_only_the_upgrade_verdict_may_be_passive(self) -> None:
        verdict = "# Spice v9\n\nIf you run these queries, it is recommended to upgrade.\n"
        self.assertEqual(findings(verdict, "passive-voice"), [])
        for sentence in ("The upgrade is recommended by the team.", "It is recommended to upgrade, and the file was downloaded."):
            self.assertEqual(findings(f"# Spice v9\n\n{sentence}\n", "passive-voice"), [3], sentence)


if __name__ == "__main__":
    unittest.main()
