#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Lists the dependency changes between two git refs, read from `Cargo.lock`:
#
#   - each external crate whose set of locked versions changed, for the version
#     table in `### Dependency Updates`
#   - each git dependency whose locked revision moved, with the command that
#     lists the commits in between. Those commits can change behavior even when
#     no version changes.
#
# Crates of this workspace are left out, because they carry the release version.
#
# This is a script and not a snippet in SKILL.md because the skill loader
# replaces `$0`, `$1`, ... in SKILL.md with the words of the user's request.
#
# Usage (Python 3.11 or later, from anywhere in the repository):
#   python3 .agents/skills/write-release-notes/scripts/dependency_changes.py refs/remotes/origin/tags/v2.4.4 origin/release/2.4

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import tomllib
from collections import defaultdict

CRATES_IO = {
    "registry+https://github.com/rust-lang/crates.io-index",
    "sparse+https://index.crates.io/",
}

Versions = dict[str, set[str]]
# The revisions each crate of a git repository is locked to. They are kept per
# crate because two crates can use different revisions of one repository.
Revisions = dict[tuple[str, str], set[str]]


def read_lock(ref: str) -> str:
    # `<ref>:<path>` is relative to the repository root, wherever the script runs.
    result = subprocess.run(["git", "show", f"{ref}:Cargo.lock"], capture_output=True, text=True, check=False)
    if result.returncode != 0:
        sys.exit(f"Failed to read Cargo.lock at '{ref}': {result.stderr.strip()}")
    return result.stdout


def parse_lock(text: str, ref: str) -> tuple[Versions, Revisions]:
    versions: Versions = defaultdict(set)
    revisions: Revisions = defaultdict(set)
    packages = tomllib.loads(text).get("package", [])
    if not packages:
        sys.exit(f"Cargo.lock at '{ref}' lists no packages")
    for package in packages:
        name, version, source = package["name"], package["version"], package.get("source")
        if source is None:
            continue
        if source.startswith("git+"):
            location, _, revision = source.removeprefix("git+").partition("#")
            repository = location.partition("?")[0].removesuffix("/").removesuffix(".git")
            revisions[repository, name].add(revision)
            version += " (git)"
        elif source not in CRATES_IO:
            version += f" ({source})"
        versions[name].add(version)
    return versions, revisions


def show(values: set[str]) -> str:
    def key(value: str) -> tuple[list[tuple[int, str]], str]:
        # The value itself breaks ties, so the order never depends on hashing.
        return [(int(part) if part.isdigit() else -1, part) for part in re.split(r"[.\-+ ]", value)], value

    return " ".join(sorted(values, key=key)) or "-"


def report(old: tuple[Versions, Revisions], new: tuple[Versions, Revisions]) -> list[str]:
    (old_versions, old_revisions), (new_versions, new_revisions) = old, new

    lines = ["Locked versions that changed"]
    for crate in sorted(old_versions.keys() | new_versions.keys()):
        before, after = old_versions.get(crate, set()), new_versions.get(crate, set())
        if before != after:
            lines.append(f"  {crate}: {show(before)} -> {show(after)}")
    if len(lines) == 1:
        lines.append("  none")

    # Crates of one repository usually move together, so print each distinct
    # move once, with the crates that made it.
    moves: dict[tuple[str, frozenset[str], frozenset[str]], list[str]] = defaultdict(list)
    for repository, crate in sorted(old_revisions.keys() | new_revisions.keys()):
        before = frozenset(old_revisions.get((repository, crate), set()))
        after = frozenset(new_revisions.get((repository, crate), set()))
        if before != after:
            moves[repository, before, after].append(crate)

    lines += ["", "Git revisions that moved"]
    for (repository, before, after), crates in moves.items():
        lines.append(f"  {repository}: {show(set(before))} -> {show(set(after))} ({len(crates)} crates: {', '.join(crates[:3])}{', ...' if len(crates) > 3 else ''})")
        slug = repository.removeprefix("https://github.com/")
        if slug == repository:
            continue
        if not before:
            lines.append("    no earlier revision: if a released version is listed above, read the commits after that version")
        # Start from every old revision, also one that stays: with several, only
        # the history tells which one the new revision follows.
        for start in sorted(before):
            for end in sorted((after - before or after) - {start}):
                lines.append(
                    f"    gh api --paginate 'repos/{slug}/compare/{start}...{end}?per_page=100' --jq "
                    "'\"\\(.status), \\(.total_commits) commits\", (.commits[].commit.message | split(\"\\n\")[0])'"
                )
    if not moves:
        lines.append("  none")
    return lines


def main() -> int:
    parser = argparse.ArgumentParser(description="List dependency changes between two git refs.")
    parser.add_argument("old", help="ref of the previous release, as the remote has it")
    parser.add_argument("new", help="ref of the new release")
    args = parser.parse_args()
    print(f"{args.old} -> {args.new}")
    print("\n".join(report(parse_lock(read_lock(args.old), args.old), parse_lock(read_lock(args.new), args.new))))
    return 0


if __name__ == "__main__":
    sys.exit(main())
