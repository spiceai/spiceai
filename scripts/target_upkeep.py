# Copyright 2024-2026 The Spice.ai OSS Authors
#
# The helper that keeps target/ within the disk, by cargo unit. A unit is a
# package name and a 16-hex-digit hash, in either of cargo's build-directory
# layouts. Through Rust 1.99 it is `<name>-<hash>` in <profile>/.fingerprint,
# with its outputs under deps/ and build/ carrying the same hash. From 1.100 it
# is the directory <profile>/build/<name>/<hash>, with its fingerprint in
# fingerprint/ beside its outputs. Either way the profile root holds hard links
# to some of its outputs. A checkout may hold both, from builds before and after
# a toolchain bump.
#
#   evict TARGET NEW_LOCK NEW_FEATURES [OLD_LOCK OLD_FEATURES]...  Remove the
#     units of every package whose Cargo.lock entry or resolved features differ
#     between an old build and this one (present on either side only counts),
#     and every unit built from one, along cargo's own dependency edges. A
#     unit's hash covers its features and its dependencies' versions, sources
#     and features, so the build would write those units again under new
#     hashes, next to the old ones, and never read the old ones. By name, any
#     version, any profile: a unit evicted that was still good only costs its
#     rebuild. A FEATURES file may be empty (not known): Cargo.lock alone then.
#   resolved-features  Read `cargo metadata` JSON on stdin; print each
#     package's resolved features, one line each, for evict.
#   build-inputs  Print the checkout's cargo profiles and config, which (with
#     the toolchain) re-key every unit when they change.
#   prune TARGET STAMP  Remove the units whose fingerprint files no one read
#     since STAMP. The caller set those files' access times to the epoch before
#     the build, so relatime records the first read even within a day.
#
# Prints `freed_gib=N` (and, for prune, `read_pct=N`) as its last lines. Deletes
# a unit's fingerprint first: a unit cut short with its fingerprint gone is
# rebuilt, never taken as fresh. A file it cannot delete fails the whole call
# (exit status 1), so the caller never counts space that was not freed.
#
# Run in the sign-off boxes by scripts/signoff-amber, and imported by
# scripts/prune-target.
import collections, json, os, re, shutil, sys, tomllib

HASH = re.compile(r"^(.*)-([0-9a-f]{16})(\..*)?$")
UNIT = re.compile(r"[0-9a-f]{16}")
G = 1 << 30


def read(p):
    with open(p, encoding="utf-8") as f:
        return f.read()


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
        # From cargo 1.100 a unit's outputs sit in a directory, and the profile
        # root links to some of them.
        for r, _, fs in os.walk(p):
            for f in fs:
                s = os.lstat(os.path.join(r, f))
                inodes.add((s.st_dev, s.st_ino))
        shutil.rmtree(p)
    elif os.path.lexists(p):
        s = os.lstat(p)
        inodes.add((s.st_dev, s.st_ino))
        os.unlink(p)


def cargo_units(pdir):
    """(name, hash, fingerprint dir or None, unit dir or None) for each unit in a profile.

    Both layouts: <pdir>/.fingerprint/<name>-<hash> (cargo through 1.99, no unit
    directory) and <pdir>/build/<name>/<hash>/, its fingerprint in fingerprint/
    (from 1.100). A unit directory with no fingerprint/ is listed with None:
    cargo rebuilds it, and the upkeep must still see what it holds.
    """
    fp = os.path.join(pdir, ".fingerprint")
    if os.path.isdir(fp):
        for e in os.listdir(fp):
            m = HASH.match(e)
            if m:
                yield m.group(1), m.group(2), os.path.join(fp, e), None
    bd = os.path.join(pdir, "build")
    if os.path.isdir(bd):
        for name in os.listdir(bd):
            nd = os.path.join(bd, name)
            if os.path.islink(nd) or not os.path.isdir(nd):
                continue
            for h in os.listdir(nd):
                ud = os.path.join(nd, h)
                if UNIT.fullmatch(h) and os.path.isdir(ud) and not os.path.islink(ud):
                    fp = os.path.join(ud, "fingerprint")
                    yield name, h, fp if os.path.isdir(fp) else None, ud


def profiles(target):
    for prof in sorted(os.listdir(target)):
        pdir = os.path.join(target, prof)
        if os.path.isdir(os.path.join(pdir, ".fingerprint")) or next(cargo_units(pdir), None) is not None:
            yield pdir


def units(pdir):
    """hash -> {"name", "fingerprint": path or None, "outputs": [paths], "dir": path or None}"""
    out = {}

    def unit(h, name):
        return out.setdefault(h, {"name": name, "fingerprint": None, "outputs": [], "dir": None})

    for name, h, fp, ud in cargo_units(pdir):
        u = unit(h, name)
        u["fingerprint"] = fp
        if ud is not None:
            u["dir"] = ud
            u["outputs"] += [os.path.join(ud, e) for e in sorted(os.listdir(ud)) if e != "fingerprint"]
    # Through cargo 1.99, outputs carry the unit's hash in deps/ and build/. In
    # the later layout build/ holds package directories, which match no hash.
    for sub in ("deps", "build"):
        sd = os.path.join(pdir, sub)
        if not os.path.isdir(sd):
            continue
        for e in os.listdir(sd):
            m = HASH.match(e)
            if m:
                unit(m.group(2), m.group(1))["outputs"].append(os.path.join(sd, e))
    return out


def drop(pdir, doomed):
    """Remove the units in doomed (hash -> unit) and their links at the profile root."""
    freed, inodes = 0, set()
    for u in doomed.values():
        for p in ([u["fingerprint"]] if u["fingerprint"] else []) + u["outputs"]:
            freed += tree_bytes(p)
            remove(p, inodes)
        if u["dir"] is not None:
            # The unit's directory, and anything written there since units()
            # listed it; then its package's directory, once that holds no unit.
            freed += tree_bytes(u["dir"])
            remove(u["dir"], inodes)
            parent = os.path.dirname(u["dir"])
            if not os.listdir(parent):
                os.rmdir(parent)
    for e in os.listdir(pdir):
        p = os.path.join(pdir, e)
        if os.path.isfile(p) and not os.path.islink(p):
            s = os.lstat(p)
            if (s.st_dev, s.st_ino) in inodes:
                os.unlink(p)
    return freed


def unit_graph(pdir):
    """unit hash -> the unit hashes it was built from, from cargo's fingerprints.

    A unit's fingerprint JSON lists each dependency's fingerprint, and that
    dependency's hash file holds the same value (16 hex digits, little-endian),
    so the edges are cargo's own: a build script's compile and run units are
    their own nodes, as are host and target copies of one package.
    """
    found = list(cargo_units(pdir))
    own, needs, hashless = {}, collections.defaultdict(set), set()
    named = collections.defaultdict(set)  # unit -> its dependencies' crate names
    pkg = {}  # unit -> its package's name
    for name, h, d, _ in found:
        if d is None:
            # A unit directory with no fingerprint: cargo rebuilds it, as it
            # does a unit whose hash file is gone.
            hashless.add(h)
            continue
        if not os.path.isdir(d):
            continue
        hashless.add(h)
        pkg[h] = name
        for f in os.listdir(d):
            p = os.path.join(d, f)
            try:
                if f.endswith(".json"):
                    for dep in json.loads(read(p)).get("deps", []):
                        v = int(dep[3]).to_bytes(8, "little").hex()
                        needs[h].add(v)
                        named[h].add((v, dep[1]))
                elif not f.startswith(("dep-", "output-")) and "." not in f:
                    v = read(p).strip()
                    if re.fullmatch(r"[0-9a-f]{16}", v):
                        own[v] = h
                        hashless.discard(h)
            except (OSError, ValueError, TypeError, IndexError):
                pass  # unreadable: the unit stays in hashless, or its edges go by crate name
    graph = {h: {own[v] for v in vs if v in own} for h, vs in needs.items()}
    # An edge whose value no unit holds (the dependency lost its hash file in a
    # build cut short, or was rebuilt in place since): by crate name instead,
    # to every unit of that crate.
    by_crate = collections.defaultdict(set)
    for name, h, _, _ in found:
        by_crate[name.replace("-", "_")].add(h)
    for h, deps in named.items():
        for v, crate in deps:
            if v in own:
                continue
            # A build script is a dependency of its own package's units: link
            # to that package's other units, whose fingerprint dirs share its name.
            peers = by_crate[pkg[h].replace("-", "_")] if crate == "build_script_build" else by_crate[crate]
            graph.setdefault(h, set()).update(peers - {h})
    return graph, hashless


def lock_keys(path):
    # A package whose dependency list changed is re-keyed too (a unit's hash
    # covers its dependencies), even when its own version did not move.
    return {(p["name"], p.get("version"), p.get("source"), p.get("checksum"), tuple(sorted(p.get("dependencies", []))))
            for p in tomllib.loads(read(path))["package"]}


def feature_lines(path):
    with open(path) as f:
        return {l.rstrip("\n") for l in f if l.strip()}


def evict(target, new_lock, new_features, olds):
    new = lock_keys(new_lock)
    new_f = feature_lines(new_features)
    changed = set()
    for old_lock, old_features in zip(olds[::2], olds[1::2]):
        old = lock_keys(old_lock)
        changed |= {k[0] for k in new ^ old}
        old_f = feature_lines(old_features)
        if old_f and new_f:
            changed |= {l.split("\t", 1)[0] for l in new_f ^ old_f}
    names = changed | {n.replace("-", "_") for n in changed}
    # The fallback: the lockfile's package graph, which cannot tell a
    # dev-dependency or a platform's dependency from one a unit was built with.
    rdeps = collections.defaultdict(set)
    for p in tomllib.loads(read(new_lock))["package"]:
        for d in p.get("dependencies", []):
            rdeps[d.split(" ")[0]].add(p["name"])
    freed = n = 0
    if os.path.isdir(target):
        for pdir in profiles(target):
            us = units(pdir)
            graph, hashless = unit_graph(pdir)
            # Seeds: every unit of a changed package (any version, any kind),
            # and every unit with no hash file (a build cut short lost it):
            # cargo rebuilds those anyway, and without their hash the edges
            # through them cannot be followed. Then every unit built from a
            # dead one, along cargo's own edges.
            dead = {h for h, u in us.items() if u["fingerprint"] and u["name"] in names} | (hashless & us.keys())
            users = collections.defaultdict(set)
            if any(graph.values()):
                for h, deps in graph.items():
                    for d in deps:
                        users[d].add(h)
            else:
                # No edges read: cargo's fingerprint format changed. Over-evict
                # (a rebuild) rather than leave dead units on the disk.
                print(f"{os.path.basename(pdir)}: no dependency edges in cargo's fingerprints; evicting by the Cargo.lock graph")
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
    print(f"Cargo.lock and features: {len(changed)} changed packages; evicted {n} units built from them")
    print(f"freed_gib={freed // G}")


def resolved_features():
    meta = json.load(sys.stdin)
    names = {p["id"]: p["name"] for p in meta["packages"]}
    for node in meta["resolve"]["nodes"]:
        # Path packages by name: their id holds the checkout's path.
        ident = node["id"] if not node["id"].startswith("path+") else names[node["id"]]
        print(f"{names[node['id']]}\t{ident}\t{','.join(sorted(node.get('features', [])))}")


def prune(target, stamp):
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
    # A run that read little of target/ (verify found no Rust changes, or the
    # filesystem does not record reads) says nothing about what the next run
    # needs: keep it all.
    if pct >= 50:
        for pdir, doomed in plan:
            freed += drop(pdir, doomed)
    print(f"read_pct={pct}")
    print(f"freed_gib={freed // G}")


def build_inputs():
    """What re-keys every unit at once, beside the toolchain: profiles and cargo config."""
    print(repr(tomllib.loads(read("Cargo.toml")).get("profile")))
    for f in (".cargo/config.toml", ".cargo/config"):
        if os.path.exists(f):
            print(read(f))


if __name__ == "__main__":
    if sys.argv[1] == "build-inputs":
        build_inputs()
    elif sys.argv[1] == "evict":
        evict(sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5:])
    elif sys.argv[1] == "resolved-features":
        resolved_features()
    elif sys.argv[1] == "prune":
        prune(sys.argv[2], sys.argv[3])
    else:
        sys.exit(f"unknown mode {sys.argv[1]}")
