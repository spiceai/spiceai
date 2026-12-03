#!/usr/bin/env python3
"""Check .github/ci-cache/pins.json: well-formed, and pinning the toolchain rust-toolchain.toml names.

Without a pin for the toolchain in rust-toolchain.toml, setup-rust installs Rust from
static.rust-lang.org on every fresh runner instead of from the CI cache. Nothing fails, so
a toolchain bump that forgets the pin would lose the cache silently; this check fails it.
"""

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PINS_PATH = ROOT / ".github" / "ci-cache" / "pins.json"
INSTALL_CARGO_DENY = ROOT / ".github" / "actions" / "install-cargo-deny" / "action.yml"
SHA256 = re.compile(r"[0-9a-f]{64}")
# The arms of install-cargo-deny's `case "$(uname -s)-$(uname -m)"`, such as
# `Darwin-arm64) target=aarch64-apple-darwin ;;`: the targets it can ask pins.json for.
ACTION_TARGET = re.compile(r"^\s*[A-Za-z]+-[A-Za-z0-9_]+\)\s*target=([A-Za-z0-9_.-]+)\s*;;", re.M)
SETUP_PDFIUM = ROOT / ".github" / "actions" / "setup-pdfium" / "action.yml"
# The arms of setup-pdfium's `case "$(uname -s)-$(uname -m)"`, such as
# `Linux-x86_64) asset=pdfium-linux-x64 ;;`: the archives it can ask pins.json for.
ACTION_ASSET = re.compile(r"^\s*[A-Za-z]+-[A-Za-z0-9_]+\)\s*asset=([A-Za-z0-9_.-]+)\s*;;", re.M)


def main() -> int:
    errors = []
    pins = json.loads(PINS_PATH.read_text())

    rust = pins["rust"]
    for toolchain, pin in rust["toolchains"].items():
        if not SHA256.fullmatch(pin.get("manifest_sha256", "")):
            errors.append(f"rust.toolchains.{toolchain}.manifest_sha256 is not a lowercase hex SHA-256.")
    if not rust["components"]:
        errors.append("rust.components must name at least one component.")

    channel = re.search(r'^\s*channel\s*=\s*"([^"]+)"', (ROOT / "rust-toolchain.toml").read_text(), re.M)
    if channel is None:
        errors.append("rust-toolchain.toml names no channel.")
    elif channel.group(1) not in rust["toolchains"]:
        toolchain = channel.group(1)
        errors.append(
            f"rust-toolchain.toml names Rust {toolchain}, which {PINS_PATH.relative_to(ROOT)} does not pin, "
            "so CI would install it from static.rust-lang.org instead of the CI cache. Add "
            f'"{toolchain}": {{"manifest_sha256": "<sha256>"}} under rust.toolchains, with the SHA-256 that '
            f"`curl -fsSL https://static.rust-lang.org/dist/channel-rust-{toolchain}.toml.sha256` prints, "
            "and drop toolchains nothing uses any more."
        )

    deny = pins["cargo-deny"]
    if not re.fullmatch(r"\d+\.\d+\.\d+", deny["version"]):
        errors.append(f"cargo-deny.version '{deny['version']}' is not a release version.")
    if "{version}" not in deny["url"] or "{target}" not in deny["url"]:
        errors.append("cargo-deny.url must contain {version} and {target}.")
    for target, sha256 in deny["sha256"].items():
        if not SHA256.fullmatch(sha256):
            errors.append(f"cargo-deny.sha256.{target} is not a lowercase hex SHA-256.")
    action_targets = ACTION_TARGET.findall(INSTALL_CARGO_DENY.read_text())
    if not action_targets:
        errors.append(
            f"Found no `<os>-<arch>) target=<target> ;;` arm in {INSTALL_CARGO_DENY.relative_to(ROOT)}, "
            "so the cargo-deny targets to require cannot be read; update this check with the action."
        )
    for target in action_targets:
        if target not in deny["sha256"]:
            errors.append(
                f"cargo-deny.sha256 has no pin for {target}, which {INSTALL_CARGO_DENY.relative_to(ROOT)} "
                f"installs on that platform, so cargo-deny would fail to install there. Add the SHA-256 of "
                f"cargo-deny-{deny['version']}-{target}.tar.gz from the release."
            )

    sccache = pins["sccache"]
    if not re.fullmatch(r"v\d+\.\d+\.\d+", sccache["version"]):
        errors.append(f"sccache.version '{sccache['version']}' is not a release tag such as v0.9.1.")
    if "{version}" not in sccache["url"] or "{target}" not in sccache["url"]:
        errors.append("sccache.url must contain {version} and {target}.")
    if not SHA256.fullmatch(sccache["sha256"].get("x86_64-unknown-linux-musl", "")):
        errors.append(
            "sccache.sha256.x86_64-unknown-linux-musl, which setup-sccache installs on Linux, is not a "
            "lowercase hex SHA-256."
        )

    pdfium = pins["pdfium"]
    if not re.fullmatch(r"\d+\.\d+\.\d+", pdfium["crate_version"]):
        errors.append(f"pdfium.crate_version '{pdfium['crate_version']}' is not a release version.")
    if not pdfium["tag"]:
        errors.append("pdfium.tag must name the pdfium-binaries release the crate's build script downloads.")
    if "{tag}" not in pdfium["url"] or "{asset}" not in pdfium["url"]:
        errors.append("pdfium.url must contain {tag} and {asset}.")
    for asset, sha256 in pdfium["sha256"].items():
        if not SHA256.fullmatch(sha256):
            errors.append(f"pdfium.sha256.{asset} is not a lowercase hex SHA-256.")
    action_assets = ACTION_ASSET.findall(SETUP_PDFIUM.read_text())
    if not action_assets:
        errors.append(
            f"Found no `<os>-<arch>) asset=<asset> ;;` arm in {SETUP_PDFIUM.relative_to(ROOT)}, "
            "so the PDFium archives to require cannot be read; update this check with the action."
        )
    for asset in action_assets:
        if asset not in pdfium["sha256"]:
            errors.append(
                f"pdfium.sha256 has no pin for {asset}, which {SETUP_PDFIUM.relative_to(ROOT)} fetches on "
                f"that platform. Add the SHA-256 of {asset}.tgz from the pdfium-binaries release "
                f"{pdfium['tag']} (the asset's digest on the release page)."
            )

    # test/object_store_occ/ci_store.sh reads these on the macOS WAL E2E job.
    stores = pins["wal-e2e-stores"]
    for name in ("go", "rustfs"):
        pin = stores.get(name)
        if pin is None:
            errors.append(f"wal-e2e-stores.{name} is missing; ci_store.sh downloads it on macOS.")
            continue
        if not re.fullmatch(r"\d+\.\d+\.\d+", pin.get("version", "")):
            errors.append(f"wal-e2e-stores.{name}.version '{pin.get('version')}' is not a release version.")
        if "{version}" not in pin.get("url", ""):
            errors.append(f"wal-e2e-stores.{name}.url must contain {{version}}.")
        if not SHA256.fullmatch(pin.get("sha256", "")):
            errors.append(f"wal-e2e-stores.{name}.sha256 is not a lowercase hex SHA-256.")

    for error in errors:
        print(f"::error file={PINS_PATH.relative_to(ROOT)}::{error}")
    if not errors:
        print(
            f"OK: {PINS_PATH.relative_to(ROOT)} pins Rust {', '.join(rust['toolchains'])}, "
            f"cargo-deny {deny['version']}, sccache {sccache['version']} and PDFium {pdfium['tag']}."
        )
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
