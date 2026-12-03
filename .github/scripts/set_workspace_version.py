#!/usr/bin/env python3
"""Set the workspace version in Cargo.toml and Cargo.lock together.

CI builds with `cargo --locked`. Cargo.lock records the version of each
workspace member, so a change to `[workspace.package] version` in Cargo.toml
only must also be made in Cargo.lock, or `--locked` refuses to build.

Usage: set_workspace_version.py NEW_VERSION   (run from the repository root)
"""

import re
import sys
from pathlib import Path

VERSION_LINE = re.compile(r'(?m)^version = "(.*)"$')


def set_version(root: Path, new: str) -> str:
    """Rewrite both files and return the old version."""
    manifest = root / "Cargo.toml"
    text = manifest.read_text()
    match = VERSION_LINE.search(text)
    if match is None:
        raise SystemExit("Cargo.toml has no top-level `version = \"...\"` line")
    old = match.group(1)
    manifest.write_text(VERSION_LINE.sub(f'version = "{new}"', text, count=1))

    # Only workspace members have no `source`; registry and git crates keep
    # their versions even when one is equal to the old workspace version.
    lock = root / "Cargo.lock"
    blocks = lock.read_text().split("[[package]]")
    members = []
    for i, block in enumerate(blocks[1:], start=1):
        old_line = f'\nversion = "{old}"\n'
        if "\nsource = " not in block and old_line in block:
            blocks[i] = block.replace(old_line, f'\nversion = "{new}"\n', 1)
            members.append(re.search(r'\nname = "([^"]+)"', block).group(1))
    text = "[[package]]".join(blocks)
    # A dependency entry names the version too when two packages share a name
    # (for example `"dotenv 2.5.0"`).
    for name in members:
        text = text.replace(f'"{name} {old}"', f'"{name} {new}"')
    lock.write_text(text)
    return old


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    old = set_version(Path.cwd(), sys.argv[1])
    print(f"workspace version: {old} -> {sys.argv[1]}")
