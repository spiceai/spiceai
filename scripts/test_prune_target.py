#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
"""Tests for scripts/prune-target, on target directories a real cargo built.

Cargo is the oracle: `cargo build -v` prints Fresh or Compiling for each unit, so
a kept build that lost something it needs shows up as a Compiling line.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
import re
import subprocess
import sys
import tempfile
import time
import unittest
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from pathlib import Path

sys.dont_write_bytecode = True
SUBJECT = Path(__file__).resolve().parent / "prune-target"
TOOLCHAIN = SUBJECT.parent.parent / "rust-toolchain.toml"
# The script has no .py suffix, so name its loader explicitly.
_loader = SourceFileLoader("prune_target", str(SUBJECT))
SCRIPT = module_from_spec(spec_from_loader("prune_target", _loader))
_loader.exec_module(SCRIPT)
ENV = {
    **{k: v for k, v in os.environ.items() if not k.startswith(("CARGO_TARGET", "CARGO_BUILD", "GIT_"))},
    # No wrapper: a rustc cache would hide a rebuild's cost, and kache strips incremental caches.
    "RUSTC_WRAPPER": "",
    "CARGO_BUILD_RUSTC_WRAPPER": "",
    "CARGO_NET_OFFLINE": "true",
    "CARGO_INCREMENTAL": "1",
}

APP = """[package]
name = "app"
version = "0.1.0"
edition = "2021"
[features]
extra = []
[dependencies]
middle = {{ path = "../middle" }}
base = {{ path = "../base", features = [{base}] }}
"""


class PruneTarget(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="prune-target-")
        self.addCleanup(tmp.cleanup)
        self.ws = self.workspace(Path(tmp.name) / "ws")
        self.debug = self.ws / "target/debug"

    def workspace(self, ws):
        def write(path, text):
            (ws / path).parent.mkdir(parents=True, exist_ok=True)
            (ws / path).write_text(text)

        write("Cargo.toml", '[workspace]\nmembers = ["app", "middle", "base"]\nresolver = "2"\n')
        write("base/Cargo.toml", '[package]\nname = "base"\nversion = "0.1.0"\nedition = "2021"\n[features]\none = []\ntwo = []\n')
        write("base/build.rs", 'fn main() { println!("cargo:rerun-if-changed=build.rs"); }\n')
        write("base/src/lib.rs", "pub fn n() -> u32 { if cfg!(feature = \"two\") { 2 } else { 1 } }\n")
        write("middle/Cargo.toml", '[package]\nname = "middle"\nversion = "0.1.0"\nedition = "2021"\n[dependencies]\nbase = { path = "../base" }\n')
        write("middle/src/lib.rs", "pub fn n() -> u32 { base::n() }\n")
        write("app/Cargo.toml", APP.format(base='"one"'))
        write("app/src/main.rs", 'fn main() { println!("{}", middle::n()); }\n')
        # The toolchain Spice builds with, whose target/ layout matters here.
        if TOOLCHAIN.exists():
            write("rust-toolchain.toml", TOOLCHAIN.read_text())
        subprocess.run(["git", "init", "-q", str(ws)], env=ENV, check=True)
        return ws

    def cargo(self, *args):
        """Runs cargo; returns the packages it did not find fresh."""
        run = subprocess.run(["cargo", *args, "-v"], cwd=self.ws, env=ENV, capture_output=True, text=True)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertRegex(run.stderr, r"(Fresh|Compiling|Checking) app ")
        return set(re.findall(r"(?:Compiling|Checking|Dirty) (\w+) ", run.stderr))

    def prune(self, *args, code=0):
        run = subprocess.run([sys.executable, str(SUBJECT), *args], cwd=self.ws, env=ENV, capture_output=True, text=True)
        self.assertEqual(run.returncode, code, run.stdout + run.stderr)
        return run.stdout

    def base_feature(self, feature):
        # Moves base's features, so base, middle and app get new hashes; app's
        # and middle's own configuration stays the same.
        (self.ws / "app/Cargo.toml").write_text(APP.format(base=f'"{feature}"'))

    def files(self):
        return {p.relative_to(self.debug): p.stat().st_atime_ns for p in self.debug.rglob("*") if p.is_file()}

    def test_a_superseded_build_goes_and_the_last_one_stays_fresh(self):
        self.cargo("build")
        first = set(self.files())
        self.base_feature("two")
        self.assertEqual(self.cargo("build"), {"app", "middle", "base"})
        both = set(self.files())
        self.assertIn("Freed", self.prune())
        left = set(self.files())
        # Not the profile root's links, whose names the second build reuses.
        objects = {p for p in first & both if p.suffix in (".rlib", ".rmeta") and len(p.parts) > 1}
        self.assertTrue(objects)
        self.assertFalse(objects & left, "outputs of the superseded build remain")
        self.assertEqual(self.cargo("build"), set())
        out = subprocess.run([self.debug / "app"], capture_output=True, text=True, check=True).stdout
        self.assertEqual(out, "2\n")
        incremental = [d.name.rsplit("-", 1)[0] for d in (self.debug / "incremental").iterdir()]
        self.assertEqual(sorted(incremental), ["app", "base", "build_script_build", "middle"])
        # The control: without the superseded copy, going back rebuilds it.
        self.base_feature("one")
        self.assertEqual(self.cargo("build"), {"app", "middle", "base"})

    def test_every_configuration_in_use_stays_fresh(self):
        commands = [("build",), ("build", "--features", "app/extra"), ("check",), ("test", "--no-run"), ("build", "--release")]
        for c in commands:
            self.cargo(*c)
        self.prune()
        for c in commands:
            self.assertEqual(self.cargo(*c), set(), c)

    def test_a_dependency_rebuilt_in_place_is_kept(self):
        self.cargo("build")
        (self.ws / "base/src/lib.rs").write_text("pub fn n() -> u32 { 7 }\n")
        run = subprocess.run(["cargo", "build", "-p", "base", "--features", "base/one"], cwd=self.ws, env=ENV, capture_output=True, text=True)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.prune()
        self.assertEqual(self.cargo("build"), {"app", "middle"})

    def test_max_size_drops_the_build_used_longest_ago(self):
        self.cargo("build")
        time.sleep(1.1)
        # A read already on record, which keeps APFS from recording the next one
        # (Linux records it once the prune has touched the inode).
        for f in self.debug.rglob("*app*"):
            if f.is_file():
                os.utime(f, ns=(f.stat().st_mtime_ns + 10**8, f.stat().st_mtime_ns))
        self.cargo("build", "--features", "app/extra")
        self.prune()  # resets the access times, so the next use is recorded
        time.sleep(1.1)
        self.assertEqual(self.cargo("build"), set())
        self.assertIn("dropped the 1 builds", self.prune("--max-size", "0"))
        self.assertEqual(self.cargo("build"), set())
        self.assertEqual(self.cargo("build", "--features", "app/extra"), {"app"})

    def test_a_use_is_remembered_across_prunes(self):
        self.cargo("build")
        time.sleep(1.1)
        self.cargo("build", "--features", "app/extra")
        self.prune()
        time.sleep(1.1)
        self.cargo("build")
        self.prune()
        self.prune("--max-size", "0")
        self.assertEqual(self.cargo("build"), set())

    def test_a_dry_run_changes_nothing(self):
        self.cargo("build")
        self.base_feature("two")
        self.cargo("build")
        before = self.files()
        self.assertIn("Would free", self.prune("--dry-run", "--max-size", "0"))
        self.assertEqual(self.files(), before)

    def test_a_profile_in_use_is_skipped(self):
        self.cargo("build")
        self.base_feature("two")
        self.cargo("build")
        before = set(self.files())
        with open(self.debug / ".cargo-lock") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.assertIn("is using debug", self.prune("--max-size", "0"))
        self.assertEqual(set(self.files()), before)

    def test_a_build_that_starts_during_a_prune_waits(self):
        # Cargo creates its locks when missing; so must the prune, or neither sees the other.
        self.cargo("build")
        names = (".cargo-lock", ".cargo-build-lock", ".cargo-artifact-lock")
        for name in names:
            (self.debug / name).unlink(missing_ok=True)
        with contextlib.ExitStack() as held:
            self.assertTrue(SCRIPT.lock(str(self.debug), False, held))
            build = subprocess.Popen(["cargo", "build"], cwd=self.ws, env=ENV, stderr=subprocess.DEVNULL)
            self.addCleanup(build.wait)
            with self.assertRaises(subprocess.TimeoutExpired):
                build.wait(timeout=3)
        self.assertEqual(build.wait(timeout=60), 0)

    def test_symlinks_are_not_followed(self):
        outside = self.ws.parent / "outside"
        (outside / ".fingerprint").mkdir(parents=True)
        (outside / "deps").mkdir()
        notes = outside / "deps/notes-0123456789abcdef.txt"
        notes.write_text("mine")
        self.cargo("build")
        (self.ws / "target/linked").symlink_to(outside)
        (self.debug / ".prune-target.json").symlink_to(notes)
        self.assertIn("linked: skipped", self.prune("--max-size", "0"))
        self.assertEqual(notes.read_text(), "mine")
        self.assertEqual(self.cargo("build"), set())
        (self.ws / "target/linked").unlink()
        (self.debug / "deps").rename(outside / "real-deps") if (self.debug / "deps").exists() else (outside / "real-deps").mkdir()
        (self.debug / "deps").symlink_to(outside / "real-deps")
        self.assertIn("debug: skipped", self.prune("--max-size", "0"))

    def test_only_cargo_outputs_are_deleted(self):
        self.cargo("build")
        mine = [self.debug / "deps/mine-0123456789abcdef.csv", self.debug / "incremental/mine-backup/data"]
        for f in mine:
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_text("mine")
        self.prune("--max-size", "0")
        self.assertEqual([f.read_text() for f in mine], ["mine", "mine"])

    def test_a_symlinked_lock_or_fingerprint_is_not_followed(self):
        self.cargo("build")
        outside = self.ws.parent / "outside"
        lock = self.debug / ".cargo-lock"
        lock.unlink()
        lock.symlink_to(outside)
        self.prune(code=1)
        self.assertFalse(outside.exists())
        lock.unlink()
        fingerprint = next(p for p in [*self.debug.glob("build/app/*/fingerprint"), *self.debug.glob(".fingerprint/app-*")])
        fingerprint.rename(outside)
        fingerprint.symlink_to(outside)
        before = {p: p.stat().st_atime_ns for p in outside.iterdir()}
        self.prune("--max-size", "0")
        self.assertEqual({p: p.stat().st_atime_ns for p in outside.iterdir()}, before)

    def test_an_unknown_fingerprint_format_deletes_nothing(self):
        self.cargo("build")
        (self.debug / ".prune-target.json").write_text("[]")
        self.prune()
        for text in ("[]", "{}"):
            for f in [*self.debug.glob("build/app/*/fingerprint/*.json"), *self.debug.glob(".fingerprint/app-*/*.json")]:
                f.write_text(text)
            before = set(self.files())
            self.prune("--max-size", "0", code=1)
            self.assertEqual(set(self.files()), before)

    def test_a_cross_target_build_keeps_its_host_units(self):
        host = re.search(r"host: (\S+)", subprocess.run(["rustc", "-vV"], env=ENV, capture_output=True, text=True, check=True).stdout)[1]
        # mac runs on the host; the feature changes its dependency's features, and so its hash.
        (self.ws / "mac/src").mkdir(parents=True)
        (self.ws / "mac/Cargo.toml").write_text(
            '[package]\nname = "mac"\nversion = "0.1.0"\nedition = "2021"\n[lib]\nproc-macro = true\n[dependencies]\nbase = { path = "../base" }\n')
        (self.ws / "mac/src/lib.rs").write_text(
            "#[proc_macro]\npub fn n(_: proc_macro::TokenStream) -> proc_macro::TokenStream { base::n().to_string().parse().unwrap() }\n")
        (self.ws / "Cargo.toml").write_text('[workspace]\nmembers = ["app", "mac", "middle", "base"]\nresolver = "2"\n')
        (self.ws / "app/Cargo.toml").write_text(
            '[package]\nname = "app"\nversion = "0.1.0"\nedition = "2021"\n[features]\nextra = ["base/two"]\n'
            '[dependencies]\nmac = { path = "../mac" }\n[build-dependencies]\nbase = { path = "../base" }\n')
        (self.ws / "app/build.rs").write_text('fn main() { base::n(); println!("cargo:rerun-if-changed=build.rs"); }\n')
        (self.ws / "app/src/main.rs").write_text('fn main() { println!("{}", mac::n!()); }\n')
        commands = [("build", "--target", host), ("build", "--target", host, "--features", "app/extra")]
        for c in commands * 2:
            self.cargo(*c)
        self.prune()
        for c in commands:
            self.assertEqual(self.cargo(*c), set(), c)

    def test_sizes_count_the_whole_target_and_only_what_is_freed(self):
        self.cargo("build")
        self.base_feature("two")
        self.cargo("build")
        (self.ws / "target/other").mkdir()
        (self.ws / "target/other/data").write_bytes(os.urandom(8 << 20))
        t = SCRIPT.Target(str(self.ws / "target"), [str(self.debug)])
        keep = t.closure(t.roots())
        doomed = next(p for k in t.units if k not in keep for d in [t.units[k]["dir"], *t.units[k]["outputs"]] if d
                      for p in ([Path(d)] if os.path.isfile(d) else Path(d).rglob("*.rlib")) if p.suffix == ".rlib")
        os.link(doomed, self.ws.parent / "outside.rlib")
        size = doomed.stat().st_blocks * 512
        self.assertGreater(size, 0)

        def du():
            return sum({(s.st_dev, s.st_ino): s.st_blocks * 512 for p in (self.ws / "target").rglob("*")
                        if p.is_file() for s in [p.lstat()]}.values())

        def last_used():
            return sum((self.debug / n).stat().st_blocks * 512 for n in [".prune-target.json"])

        before = du()
        self.assertEqual(t.bytes, before)
        unlinked = t.freed(keep)
        t = SCRIPT.Target(str(self.ws / "target"), [str(self.debug)])
        self.assertEqual(t.freed(keep), unlinked - size, "a file linked from elsewhere is not freed")
        t.delete(keep)
        self.assertEqual(before - (du() - last_used()), unlinked)
        # Files that are no build's still count towards the limit.
        self.assertIn("still over --max-size", self.prune("--max-size", str(4 / 1024)))

    def test_several_worktrees_and_a_missing_one(self):
        first = self.ws
        self.ws = self.workspace(first.parent / "other")
        self.cargo("build")
        self.ws = first
        self.cargo("build")
        out = self.prune(str(first), str(first.parent / "other/target"), str(first.parent / "absent"), code=1)
        self.assertEqual(out.count("keeping"), 2)
        self.assertIn("absent: no target/ directory", out)


if __name__ == "__main__":
    unittest.main()
