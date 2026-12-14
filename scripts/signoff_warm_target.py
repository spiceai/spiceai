#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Keep a Remote Sign-off runner's cargo build output (`target/`) between runs.
#
# Every job on a self-hosted runner starts with `actions/checkout`, whose
# `git clean -ffdx` deletes the checkout's `target/`, so without this each
# remote sign-off compiles the whole workspace from sccache at best. This keeps
# one `target/` per runner instance outside the checkout, under the runner's
# work root, and links the checkout's `target` to it for the length of a
# sign-off.
#
#   <root>/target    the build output cargo reads and writes
#   <root>/state     what the next run needs to reuse it safely (below)
#
# Cargo decides on its own what to rebuild: a path package is stale when one of
# its source files is newer than its last build. That rule is only as good as
# the files' modification times, and other workflows check other commits out
# into the same checkout between two sign-offs. Each of those checkouts writes
# the files it changes with the current time, so after one of them cargo would
# rebuild every package the other commit touched, even where this commit's
# content is the one target/ was built from. So each run records, for every
# tracked file, its blob and its modification time as cargo saw them (the
# manifest), and the next run puts back the recorded time on every file whose
# blob is unchanged. `finish` drops the entries of files the run itself
# rewrote, since target/ then holds units built from their new content. The tree then looks to cargo exactly as it would after a
# direct checkout from the last sign-off's commit to this one, which is the
# case cargo's own rule is built for: a restored time is one at which that
# same content was really there, never an invented one, so nothing built from
# other content can look fresh.
#
# That holds only while sign-offs are the only writers of <root>/target. The
# link exists only during a sign-off and `finish` removes it; a run that never
# reached `finish` (the runner died) leaves the `open` marker behind, and the
# next `prepare` then clears target/ rather than trust it.
#
# The rest is disk, ported from scripts/signoff-amber's box upkeep: target/ is
# cleared when the toolchain, a native build tool, a cargo profile or the cargo
# config changes (every unit would be rebuilt under a new hash beside the old
# one); the units a Cargo.lock change leaves dead are evicted before the build;
# after a passing run the units it did not read are pruned; and target/ is
# cleared whenever keeping it would leave the volume below a floor, because the
# runner is shared with every other workflow's builds.
#
# Usage:
#   signoff_warm_target.py make-room --root R --min-free-gib N
#       Before the work-volume preflight: clear target/ if the volume has less
#       than N GiB free, so a kept target/ never fails a sign-off on disk.
#   signoff_warm_target.py prepare --root R --checkout C --run ID [--min-free-gib N]
#       Before the build (needs the toolchain): validate, evict, restore the
#       recorded times, record this run's manifest, link C/target to R/target.
#       Never fails the job: on any error it clears R and the run builds cold.
#   signoff_warm_target.py finish --root R --checkout C --run ID --outcome pass|fail
#                                 [--keep-free-gib N]
#       After the sign-off, always (cancelled too): unlink, prune after a pass,
#       clear if the volume is below the floor, close the run. Does nothing but
#       unlink when run ID did not open the run, or with --prepared no.
#   signoff_warm_target.py clear --root R [--checkout C]
#
# Requires git, and for `prepare` Python 3.11+ (tomllib), cargo and make; on an
# older Python, prepare fails into a cold build.

import argparse
import collections
import json
import os
import re
import shutil
import subprocess
import sys
import time

G = 1 << 30
HASH = re.compile(r"^(.*)-([0-9a-f]{16})(\..*)?$")
MANIFEST_VERSION = 1


def log(msg):
    print(f"warm target: {msg}", flush=True)


def free_gib(path):
    st = os.statvfs(path)
    return st.f_bavail * st.f_frsize // G


def paths(root):
    root = os.path.abspath(root)
    state = os.path.join(root, "state")
    return root, os.path.join(root, "target"), state


def write_atomic(path, data):
    tmp = f"{path}.tmp.{os.getpid()}"
    mode = "wb" if isinstance(data, bytes) else "w"
    with open(tmp, mode) as f:
        f.write(data)
    os.replace(tmp, path)


def read_text(path):
    try:
        with open(path) as f:
            return f.read()
    except FileNotFoundError:
        return None


# --- the link -------------------------------------------------------------


def unlink_checkout_target(checkout, target):
    """Remove checkout/target when it is the link to target. Anything else at
    that path is the checkout's own and is left alone."""
    if not checkout:
        return
    link = os.path.join(checkout, "target")
    if os.path.islink(link) and os.path.realpath(link) == os.path.realpath(target):
        os.unlink(link)


def link_checkout_target(checkout, target):
    link = os.path.join(checkout, "target")
    if os.path.islink(link):
        os.unlink(link)
    elif os.path.isdir(link):
        # The checkout's own build output (git clean normally removed it).
        shutil.rmtree(link)
    elif os.path.lexists(link):
        os.unlink(link)
    os.makedirs(target, exist_ok=True)
    os.symlink(target, link)


def clear(root, checkout=None, reason=""):
    root, target, state = paths(root)
    unlink_checkout_target(checkout, target)
    if os.path.islink(target):
        os.unlink(target)
    elif os.path.lexists(target):
        shutil.rmtree(target, ignore_errors=True)
    # Every record of what target/ held goes with it; `open` is the caller's.
    for name in ("manifest.json", "Cargo.lock", "features", "build-inputs", "stamp", "last-end"):
        try:
            os.unlink(os.path.join(state, name))
        except FileNotFoundError:
            pass
    # Half removed is not cleared: whatever is left could be trusted later.
    if os.path.lexists(target):
        raise OSError(f"could not remove {target}")
    if reason:
        log(f"cleared target/: {reason}")


# --- the manifest ---------------------------------------------------------


def git(checkout, *args):
    return subprocess.run(["git", "-C", checkout, *args], capture_output=True, check=True).stdout


def tracked(checkout):
    """path -> (mode, blob) for every stage-0 tracked file."""
    out = {}
    for rec in git(checkout, "ls-files", "-s", "-z").split(b"\0"):
        if not rec:
            continue
        meta, _, path = rec.partition(b"\t")
        mode, blob, stage = meta.decode().split(" ")
        if stage != "0" or mode == "160000":  # conflicts and submodules
            continue
        out[os.fsdecode(path)] = (mode, blob)
    return out


def dirty(checkout):
    """Tracked paths whose working copy differs from the index."""
    out = git(checkout, "status", "--porcelain=v1", "-z", "--untracked-files=no", "--ignore-submodules")
    paths_ = set()
    recs = out.split(b"\0")
    i = 0
    while i < len(recs):
        rec = recs[i]
        if len(rec) > 3:
            paths_.add(os.fsdecode(rec[3:]))
            # A rename or copy is followed by its source path, with no status.
            if rec[:1] in (b"R", b"C") and i + 1 < len(recs):
                paths_.add(os.fsdecode(recs[i + 1]))
                i += 1
        i += 1
    return paths_


def restore_mtimes(checkout, manifest_path, files, changed):
    """Put back the recorded modification time on each file whose mode and
    blob match the manifest. Returns (restored, kept_current)."""
    raw = read_text(manifest_path)
    if raw is None:
        return 0, len(files)
    manifest = json.loads(raw)
    if manifest.get("version") != MANIFEST_VERSION:
        return 0, len(files)
    old = manifest["entries"]
    restored = 0
    for path, (mode, blob) in files.items():
        rec = old.get(path)
        if rec is None or rec[0] != mode or rec[1] != blob or path in changed:
            continue
        full = os.path.join(checkout, path)
        try:
            st = os.lstat(full)
            if st.st_mtime_ns != rec[2]:
                os.utime(full, ns=(st.st_atime_ns, rec[2]), follow_symlinks=False)
            restored += 1
        except (FileNotFoundError, NotImplementedError):
            pass
    return restored, len(files) - restored


def record_manifest(checkout, manifest_path, files, changed):
    entries = {}
    for path, (mode, blob) in files.items():
        if path in changed:
            # A dirty file's content is not its blob: never let a later run
            # restore a time to it.
            continue
        try:
            entries[path] = [mode, blob, os.lstat(os.path.join(checkout, path)).st_mtime_ns]
        except FileNotFoundError:
            pass
    write_atomic(manifest_path, json.dumps({"version": MANIFEST_VERSION, "entries": entries}))


def reconcile_manifest(checkout, manifest_path):
    """Drop every entry the run itself changed: a gate step that rewrites a
    tracked file (codegen, a snapshot or schema refresh) leaves target/ holding
    units built from the new content, so the recorded time of the old content
    must never come back. Returns how many entries were dropped."""
    raw = read_text(manifest_path)
    if raw is None:
        return 0
    manifest = json.loads(raw)
    entries = manifest["entries"]
    changed = dirty(checkout)
    files = tracked(checkout)
    keep = {}
    for path, rec in entries.items():
        if path in changed or files.get(path) != (rec[0], rec[1]):
            continue
        try:
            if os.lstat(os.path.join(checkout, path)).st_mtime_ns != rec[2]:
                continue
        except FileNotFoundError:
            continue
        keep[path] = rec
    write_atomic(manifest_path, json.dumps({"version": MANIFEST_VERSION, "entries": keep}))
    return len(entries) - len(keep)


# --- build inputs ---------------------------------------------------------


def command_output(cmd, cwd):
    try:
        r = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=120)
        return f"$ {' '.join(cmd)}\n{r.stdout}{r.stderr}"
    except (OSError, subprocess.TimeoutExpired) as e:
        return f"$ {' '.join(cmd)}\n<{type(e).__name__}>"


def build_inputs(checkout):
    """What re-keys every unit at once, or changes what a build script produces
    without cargo noticing: the toolchain, the native tools build scripts call,
    the platform SDK, the cargo profiles and the cargo config."""
    parts = [
        command_output(["rustc", "-vV"], checkout),
        command_output(["cc", "--version"], checkout),
        command_output(["c++", "--version"], checkout),
        command_output(["protoc", "--version"], checkout),
        command_output(["uname", "-srm"], checkout),
    ]
    if sys.platform == "darwin":
        parts.append(command_output(["xcrun", "--show-sdk-version"], checkout))
    with open(os.path.join(checkout, "Cargo.toml"), "rb") as f:
        parts.append(repr(toml_load(f).get("profile")))
    for name in (".cargo/config.toml", ".cargo/config"):
        text = read_text(os.path.join(checkout, name))
        if text is not None:
            parts.append(text)
    return "\n".join(parts)


def gate_features(checkout):
    """Each package's features as the gate resolves them ('' when unknown)."""
    try:
        feats = subprocess.run(["make", "-s", "print-rust-gate-features"], cwd=checkout,
                               capture_output=True, text=True, check=True, timeout=300).stdout.strip()
        cmd = ["cargo", "metadata", "-q", "--locked", "--format-version", "1"]
        if feats:
            cmd += ["--features", feats]
        meta = json.loads(subprocess.run(cmd, cwd=checkout, capture_output=True, text=True,
                                         check=True, timeout=600).stdout)
    except (OSError, subprocess.SubprocessError, json.JSONDecodeError):
        return ""
    names = {p["id"]: p["name"] for p in meta["packages"]}
    lines = []
    for node in meta["resolve"]["nodes"]:
        # Path packages by name: their id holds the checkout's path.
        ident = node["id"] if not node["id"].startswith("path+") else names[node["id"]]
        lines.append(f"{names[node['id']]}\t{ident}\t{','.join(sorted(node.get('features', [])))}")
    return "\n".join(sorted(lines)) + "\n"


# --- target/ units (from scripts/signoff-amber's box upkeep) ---------------


def blocks(p):
    try:
        return os.lstat(p).st_blocks * 512
    except FileNotFoundError:
        return 0


def tree_bytes(p):
    if os.path.isdir(p) and not os.path.islink(p):
        return sum(blocks(os.path.join(r, f)) for r, _, fs in os.walk(p) for f in fs)
    return blocks(p)


def remove(p, inodes):
    if os.path.isdir(p) and not os.path.islink(p):
        shutil.rmtree(p)
    elif os.path.lexists(p):
        s = os.lstat(p)
        inodes.add((s.st_dev, s.st_ino))
        os.unlink(p)


def profiles(target):
    for prof in sorted(os.listdir(target)):
        pdir = os.path.join(target, prof)
        if os.path.isdir(os.path.join(pdir, ".fingerprint")):
            yield pdir


def units(pdir):
    """hash -> {"name", "fingerprint": path or None, "outputs": [paths]}"""
    out = {}
    fp = os.path.join(pdir, ".fingerprint")
    for e in os.listdir(fp):
        m = HASH.match(e)
        if m:
            out.setdefault(m.group(2), {"name": m.group(1), "fingerprint": None, "outputs": []})["fingerprint"] = os.path.join(fp, e)
    for sub in ("deps", "build"):
        sd = os.path.join(pdir, sub)
        if not os.path.isdir(sd):
            continue
        for e in os.listdir(sd):
            m = HASH.match(e)
            if m:
                out.setdefault(m.group(2), {"name": m.group(1), "fingerprint": None, "outputs": []})["outputs"].append(os.path.join(sd, e))
    return out


def drop(pdir, doomed):
    """Remove the units in doomed (hash -> unit) and their links at the profile root."""
    freed, inodes = 0, set()
    for u in doomed.values():
        for p in ([u["fingerprint"]] if u["fingerprint"] else []) + u["outputs"]:
            freed += tree_bytes(p)
            remove(p, inodes)
    for e in os.listdir(pdir):
        p = os.path.join(pdir, e)
        if os.path.isfile(p) and not os.path.islink(p):
            s = os.lstat(p)
            if (s.st_dev, s.st_ino) in inodes:
                os.unlink(p)
    return freed


def unit_graph(pdir):
    """unit hash -> the unit hashes it was built from, from cargo's fingerprints."""
    fp = os.path.join(pdir, ".fingerprint")
    own, needs, hashless = {}, collections.defaultdict(set), set()
    named = collections.defaultdict(set)
    pkg = {}
    for e in os.listdir(fp):
        m = HASH.match(e)
        d = os.path.join(fp, e)
        if not m or not os.path.isdir(d):
            continue
        hashless.add(m.group(2))
        pkg[m.group(2)] = m.group(1)
        for f in os.listdir(d):
            p = os.path.join(d, f)
            try:
                if f.endswith(".json"):
                    with open(p) as fh:
                        for dep in json.load(fh).get("deps", []):
                            v = int(dep[3]).to_bytes(8, "little").hex()
                            needs[m.group(2)].add(v)
                            named[m.group(2)].add((v, dep[1]))
                elif not f.startswith(("dep-", "output-")) and "." not in f:
                    with open(p) as fh:
                        v = fh.read().strip()
                    if re.fullmatch(r"[0-9a-f]{16}", v):
                        own[v] = m.group(2)
                        hashless.discard(m.group(2))
            except (OSError, ValueError, TypeError, IndexError):
                pass
    graph = {h: {own[v] for v in vs if v in own} for h, vs in needs.items()}
    by_crate = collections.defaultdict(set)
    for e in os.listdir(fp):
        m = HASH.match(e)
        if m:
            by_crate[m.group(1).replace("-", "_")].add(m.group(2))
    for h, deps in named.items():
        for v, crate in deps:
            if v in own:
                continue
            peers = by_crate[pkg[h].replace("-", "_")] if crate == "build_script_build" else by_crate[crate]
            graph.setdefault(h, set()).update(peers - {h})
    return graph, hashless


def toml_load(f):
    # Imported here, not at the top: an interpreter older than 3.11 then fails
    # inside prepare's guard (a cold build) instead of failing the job.
    import tomllib
    return tomllib.load(f)


def lock_keys(path):
    with open(path, "rb") as f:
        return {(p["name"], p.get("version"), p.get("source"), p.get("checksum"), tuple(sorted(p.get("dependencies", []))))
                for p in toml_load(f)["package"]}


def evict(target, new_lock, new_features, old_lock, old_features):
    """Drop the units a Cargo.lock or feature change made dead, and every unit
    built from one. Disk only: cargo would not reuse them either way."""
    new = lock_keys(new_lock)
    changed = {k[0] for k in new ^ lock_keys(old_lock)}
    new_f = {l for l in new_features.splitlines() if l.strip()}
    old_f = {l for l in old_features.splitlines() if l.strip()}
    if new_f and old_f:
        changed |= {l.split("\t", 1)[0] for l in new_f ^ old_f}
    names = changed | {n.replace("-", "_") for n in changed}
    rdeps = collections.defaultdict(set)
    with open(new_lock, "rb") as f:
        for p in toml_load(f)["package"]:
            for d in p.get("dependencies", []):
                rdeps[d.split(" ")[0]].add(p["name"])
    freed = n = 0
    for pdir in profiles(target):
        us = units(pdir)
        graph, hashless = unit_graph(pdir)
        dead = {h for h, u in us.items() if u["fingerprint"] and u["name"] in names} | (hashless & us.keys())
        users = collections.defaultdict(set)
        if any(graph.values()):
            for h, deps in graph.items():
                for d in deps:
                    users[d].add(h)
        else:
            by_name = collections.defaultdict(set)
            for h, u in us.items():
                by_name[u["name"]].add(h)
            for h, u in us.items():
                for r in rdeps[u["name"]]:
                    users[h] |= by_name[r] | by_name[r.replace("-", "_")]
        stack = list(dead)
        while stack:
            for r in users[stack.pop()]:
                if r not in dead:
                    dead.add(r)
                    stack.append(r)
        n += len(dead)
        freed += drop(pdir, {h: us[h] for h in dead})
    log(f"Cargo.lock and features: {len(changed)} changed packages; evicted {n} units ({freed // G} GiB)")
    return freed // G


def reset_fingerprint_atimes(target):
    """Fingerprint access times to the epoch, so `prune` can tell what this run read."""
    for pdir in profiles(target):
        for r, _, fs in os.walk(os.path.join(pdir, ".fingerprint")):
            for f in fs:
                p = os.path.join(r, f)
                try:
                    os.utime(p, ns=(1, os.lstat(p).st_mtime_ns), follow_symlinks=False)
                except OSError:
                    pass


def prune(target, stamp):
    """After a passing run, drop the units it did not read."""
    since = os.stat(stamp).st_mtime
    total = read = freed = 0
    plan = []
    for pdir in profiles(target):
        us = units(pdir)
        doomed = {}
        for h, u in us.items():
            size = sum(tree_bytes(p) for p in ([u["fingerprint"]] if u["fingerprint"] else []) + u["outputs"])
            total += size
            fp = u["fingerprint"]
            used = False
            if fp and os.path.isdir(fp):
                for f in os.listdir(fp):
                    s = os.lstat(os.path.join(fp, f))
                    if s.st_atime > since or s.st_mtime > since:
                        used = True
                        break
            if used:
                read += size
            else:
                doomed[h] = u
        plan.append((pdir, doomed))
    pct = 100 * read // total if total else 0
    # A run that read little of target/ (no Rust changes, or a filesystem that
    # records no reads) says nothing about what the next run needs.
    if pct >= 50:
        for pdir, doomed in plan:
            freed += drop(pdir, doomed)
        log(f"pruned {freed // G} GiB this run did not read (it read {pct}%)")
    else:
        log(f"kept target/ whole: this run read {pct}% of it, too little to tell what the next run needs")


# --- commands -------------------------------------------------------------


def cmd_make_room(args):
    try:
        return make_room(args)
    except Exception as e:  # noqa: BLE001 — never fail the job over the kept output
        print(f"::warning::Could not make room by removing the kept build output ({type(e).__name__}: {e}); the next sign-off will not trust what is left of it", flush=True)
        mark_untrusted(args.root, "make-room")
        return 0


def mark_untrusted(root, why):
    """An `open` marker no run will close: the next prepare clears target/
    (or refuses to link it, if that fails too)."""
    try:
        state = paths(root)[2]
        os.makedirs(state, exist_ok=True)
        write_atomic(os.path.join(state, "open"), f"untrusted:{why}\n")
    except OSError:
        pass


def make_room(args):
    root, target, _ = paths(args.root)
    if not os.path.isdir(target):
        return 0
    os.makedirs(root, exist_ok=True)
    free = free_gib(root)
    if free < args.min_free_gib:
        clear(root, reason=f"{free} GiB free on the work volume, below {args.min_free_gib} GiB")
    return 0


def prepare(args):
    root, target, state = paths(args.root)
    checkout = os.path.abspath(args.checkout)
    os.makedirs(state, exist_ok=True)
    open_marker = os.path.join(state, "open")

    if os.path.exists(open_marker):
        clear(root, checkout, "the last sign-off on this runner ended without closing its run, so another job may have written to it")
    # From here until `finish`, anything this run does to target/ is unaccounted for.
    write_atomic(open_marker, f"{args.run}\n")

    # Cargo compares modification times, so a clock that moved back since the
    # last run (an NTP step) could date a file this checkout writes before a
    # unit built from other content.
    last_end = read_text(os.path.join(state, "last-end"))
    if os.path.isdir(target) and last_end and time.time_ns() < int(last_end):
        clear(root, checkout, "the clock is earlier than when the last sign-off ended")

    inputs = build_inputs(checkout)
    features = gate_features(checkout)
    if os.path.isdir(target):
        old_inputs = read_text(os.path.join(state, "build-inputs"))
        if old_inputs is None:
            clear(root, checkout, "no record of the toolchain it was built with")
        elif old_inputs != inputs:
            clear(root, checkout, "the toolchain, a native build tool, a cargo profile or the cargo config changed")

    freed = 0
    old_lock = os.path.join(state, "Cargo.lock")
    if os.path.isdir(target) and os.path.exists(old_lock):
        freed = evict(target, os.path.join(checkout, "Cargo.lock"), features,
                      old_lock, read_text(os.path.join(state, "features")) or "")

    if os.path.isdir(target):
        need = max(args.min_free_gib, freed + 20)
        free = free_gib(root)
        if free < need:
            clear(root, checkout, f"{free} GiB free, and this build may need {need} GiB")

    files = tracked(checkout)
    changed = dirty(checkout)
    manifest = os.path.join(state, "manifest.json")
    if os.path.isdir(target):
        restored, current = restore_mtimes(checkout, manifest, files, changed)
        log(f"reusing target/ ({free_gib(root)} GiB free); restored the recorded time on {restored} unchanged files, {current} files changed or new")
    else:
        log(f"building cold ({free_gib(root)} GiB free)")
    record_manifest(checkout, manifest, files, changed)
    shutil.copyfile(os.path.join(checkout, "Cargo.lock"), old_lock)
    write_atomic(os.path.join(state, "features"), features)
    write_atomic(os.path.join(state, "build-inputs"), inputs)

    os.makedirs(target, exist_ok=True)
    reset_fingerprint_atimes(target)
    write_atomic(os.path.join(state, "stamp"), "")
    link_checkout_target(checkout, target)
    return 0


def cmd_prepare(args):
    try:
        return prepare(args)
    except Exception as e:  # noqa: BLE001 — any failure means build cold, never fail the job
        print(f"::warning::Could not reuse this runner's build output ({type(e).__name__}: {e}); building cold", flush=True)
        try:
            clear(args.root, args.checkout)
        except Exception as e2:  # noqa: BLE001
            # Nothing is linked, and `open` stays: exit non-zero so the
            # workflow runs finish with --prepared no.
            print(f"::warning::Could not clear the kept build output either ({e2}); building in the checkout", flush=True)
            mark_untrusted(args.root, "prepare")
            try:
                unlink_checkout_target(os.path.abspath(args.checkout), paths(args.root)[1])
            except OSError:
                pass
            return 1
        return 0


def finish(args):
    root, target, state = paths(args.root)
    unlink_checkout_target(os.path.abspath(args.checkout), target)
    if args.prepared != "yes":
        # Prepare did not finish (cancelled or failed inside it): leave `open`,
        # so the next sign-off clears what it may have left half done.
        log("prepare did not finish; left for the next sign-off to clear")
        return 0
    opened = (read_text(os.path.join(state, "open")) or "").strip()
    if opened != args.run:
        # Not this run's: a run that died left it, and the next prepare clears
        # target/ because of it. Removing it here would hide that.
        log(f"this run ({args.run}) did not open the kept build output (open: {opened or 'none'}); left for the next sign-off to clear")
        return 0
    dropped = reconcile_manifest(os.path.abspath(args.checkout), os.path.join(state, "manifest.json"))
    if dropped:
        log(f"{dropped} tracked files changed during the run; the next sign-off rebuilds what depends on them")
    stamp = os.path.join(state, "stamp")
    if args.outcome == "pass" and os.path.isdir(target) and os.path.exists(stamp):
        prune(target, stamp)
    if os.path.isdir(target):
        size = tree_bytes(target) // G
        free = free_gib(root)
        if free < args.keep_free_gib:
            clear(root, reason=f"keeping its {size} GiB would leave {free} GiB free on the work volume, below the {args.keep_free_gib} GiB the runner's other jobs are left")
        else:
            log(f"kept target/ ({size} GiB) for the next sign-off on this runner; {free} GiB free")
    if os.path.isdir(state):
        write_atomic(os.path.join(state, "last-end"), str(time.time_ns()))
    try:
        os.unlink(os.path.join(state, "open"))
    except FileNotFoundError:
        pass
    return 0


def cmd_finish(args):
    try:
        return finish(args)
    except Exception as e:  # noqa: BLE001
        print(f"::warning::Could not tidy this runner's kept build output ({type(e).__name__}: {e}); clearing it", flush=True)
        try:
            clear(args.root, args.checkout)
            if (read_text(os.path.join(paths(args.root)[2], "open")) or "").strip() == args.run:
                os.unlink(os.path.join(paths(args.root)[2], "open"))
        except Exception:  # noqa: BLE001
            pass  # `open` stays: the next prepare clears it
        return 0


def main(argv):
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("make-room")
    s.add_argument("--root", required=True)
    s.add_argument("--min-free-gib", type=int, required=True)
    s = sub.add_parser("prepare")
    s.add_argument("--root", required=True)
    s.add_argument("--checkout", required=True)
    s.add_argument("--min-free-gib", type=int, default=35)
    s.add_argument("--run", required=True, help="this run's identity, e.g. <run id>-<attempt>")
    s = sub.add_parser("finish")
    s.add_argument("--root", required=True)
    s.add_argument("--checkout", required=True)
    s.add_argument("--outcome", choices=("pass", "fail"), required=True)
    s.add_argument("--keep-free-gib", type=int, default=100)
    s.add_argument("--run", required=True)
    s.add_argument("--prepared", choices=("yes", "no"), default="yes",
                   help="whether this run's prepare step finished")
    s = sub.add_parser("clear")
    s.add_argument("--root", required=True)
    s.add_argument("--checkout")
    args = p.parse_args(argv)
    if args.cmd == "make-room":
        return cmd_make_room(args)
    if args.cmd == "prepare":
        return cmd_prepare(args)
    if args.cmd == "finish":
        return cmd_finish(args)
    clear(args.root, args.checkout, "requested")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
