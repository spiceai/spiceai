#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Lists the merges of a release that its notes do not link, so that a pull
# request that merged between the notes and the tag is not lost. A revert and
# the merge it reverts are both listed: read them together.
#
# Usage (from anywhere in the repository):
#   python3 .agents/skills/write-release-notes/scripts/unlisted_merges.py \
#     refs/remotes/origin/tags/v2.4.3 refs/remotes/origin/tags/v2.4.4 docs/release_notes/v2.4.4.md

from __future__ import annotations

import argparse
import re
import subprocess
import sys

# GitHub's merge subject, or the number a squash merge appends. Other numbers in
# a subject name the original pull request or an issue, so a subject without one
# of these forms is always listed: noise is safer than a lost change.
MERGED_RE = re.compile(r"^Merge pull request #(\d+) |\(#(\d+)\)$")


def unlisted(subjects: list[str], notes: str) -> list[str]:
    linked = set(re.findall(r"https://github\.com/spiceai/spiceai/pull/(\d+)", notes))
    out = []
    for subject in subjects:
        match = MERGED_RE.search(subject)
        if match is None or (match[1] or match[2]) not in linked:
            out.append(subject)
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description="List merges that a release's notes do not link.")
    parser.add_argument("older", help="ref of the release before it")
    parser.add_argument("release", help="ref of the release that the notes describe")
    parser.add_argument("notes", help="the notes of that release")
    args = parser.parse_args()

    log = subprocess.run(
        ["git", "log", f"{args.older}..{args.release}", "--first-parent", "--format=%s"],
        capture_output=True, text=True, check=False,
    )
    if log.returncode != 0:
        sys.exit(f"Failed to list '{args.older}..{args.release}': {log.stderr.strip()}")
    subjects = log.stdout.splitlines()
    if not subjects:
        sys.exit(f"'{args.older}..{args.release}' has no commits")
    with open(args.notes, encoding="utf-8") as handle:
        missing = unlisted(subjects, handle.read())
    print(f"{len(missing)} of {len(subjects)} merges are not linked in {args.notes}")
    for subject in missing:
        print(f"  {subject}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
