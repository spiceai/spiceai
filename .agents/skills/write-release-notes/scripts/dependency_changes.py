#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Lists the dependency changes between two git refs, read from `Cargo.lock`:
#
#   - each crate whose set of locked versions changed, for the version table in
#     `### Dependency Updates`
#   - each git repository whose pinned revision moved, with the command that
#     lists the commits the move brings in. Those commits can change behavior
#     even when no version changes.
#
# It is a script and not a snippet in SKILL.md because the skill loader replaces
# `$0`, `$1`, ... in SKILL.md with the words of the user's request.
#
# Usage (Python 3.11 or later, from anywhere in the repository):
#   python3 .agents/skills/write-release-notes/scripts/dependency_changes.py v2.4.4 origin/release/2.4

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import tomllib
from collections import defaultdict

GIT_SOURCE_RE = re.compile(r"^git\+https://github\.com/(?P<repo>[^?#]+?)(?:\.git)?(?:\?[^#]*)?#(?P<rev>[0-9a-f]{40})$")


def read_lock(ref: str) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    """Return ({crate: versions}, {github repository: revisions}) at `ref`."""
    # `<ref>:<path>` is relative to the repository root, wherever the script runs.
    result = subprocess.run(["git", "show", f"{ref}:Cargo.lock"], capture_output=True, text=True, check=False)
    if result.returncode != 0:
        sys.exit(f"Failed to read Cargo.lock at '{ref}': {result.stderr.strip()}")

    versions: dict[str, set[str]] = defaultdict(set)
    revisions: dict[str, set[str]] = defaultdict(set)
    for package in tomllib.loads(result.stdout).get("package", []):
        source = package.get("source")
        if source is None:  # a workspace crate, versioned with the release
            continue
        version = package["version"]
        if source.startswith("git+"):
            match = GIT_SOURCE_RE.match(source)
            if match is None:
                sys.exit(f"Unrecognized git source for '{package['name']}' at '{ref}': {source}")
            revisions[match["repo"]].add(match["rev"])
            version += " (git)"
        versions[package["name"]].add(version)
    return versions, revisions


def version_key(version: str) -> list[tuple[int, int, str]]:
    return [(0, int(part), "") if part.isdigit() else (1, 0, part) for part in re.split(r"[.\-+ ]", version)]


def show(values: set[str]) -> str:
    return " ".join(sorted(values, key=version_key)) or "-"


def main() -> int:
    parser = argparse.ArgumentParser(description="List dependency changes between two git refs.")
    parser.add_argument("old", help="previous release tag, as the remote has it")
    parser.add_argument("new", help="new release tag or release branch")
    args = parser.parse_args()

    old_versions, old_revisions = read_lock(args.old)
    new_versions, new_revisions = read_lock(args.new)

    print(f"Locked versions that changed, {args.old} -> {args.new}")
    print("(git) = a git dependency: its version can be a placeholder, see SKILL.md")
    changed = [c for c in sorted(old_versions.keys() | new_versions.keys()) if old_versions[c] != new_versions[c]]
    for crate in changed:
        print(f"  {crate}: {show(old_versions[crate])} -> {show(new_versions[crate])}")
    if not changed:
        print("  none")

    print("\nGit revisions that moved")
    moved = [r for r in sorted(old_revisions.keys() | new_revisions.keys()) if old_revisions[r] != new_revisions[r]]
    for repo in moved:
        print(f"  {repo}: {show(old_revisions[repo])} -> {show(new_revisions[repo])}")
        if len(old_revisions[repo]) == 1 and len(new_revisions[repo]) == 1:
            (old,), (new,) = old_revisions[repo], new_revisions[repo]
            print(f"    gh api repos/{repo}/compare/{old}...{new} --jq '.status, (.commits[].commit.message | split(\"\\n\")[0])'")
    if not moved:
        print("  none")
    return 0


if __name__ == "__main__":
    sys.exit(main())
