#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
"""Guard: a build that turns a feature on in `runtime` must turn it on in `runtime-http` too.

The HTTP routes for models, MCP, OpenAPI, CDC ingest and the dev
endpoints live in `runtime-http`, gated on its own features, while the machinery
behind them lives in `runtime`, gated on `runtime`'s. A binary feature that turns
on `runtime/models` without `runtime-http/models` compiles cleanly and ships a
`spiced` that silently 404s every model route. Features also arrive indirectly
(`runtime/distributed` implies `runtime/models`), so reading one Cargo.toml line
is not enough: this resolves each build's features through every workspace crate.

For every workspace package with a normal dependency on `runtime-http`, it checks
the default build, the build with no default features, the build with all of the
package's features, and each of its features alone and in every pair. Without weak
dependency features (`dep?/feature`), resolution is a union over the requested
features, so the single-feature builds cover every combination. A weak request
fires only once another feature activates its dependency, which the pairs and the
all-features build cover for one such hop. A skew that needs three or more
features to appear (two weak hops) is beyond this guard.

Resolution is computed here from `cargo metadata --no-deps` (one call, about a
second) rather than by asking `cargo tree` per build, which takes most of a minute
for the single-feature builds alone because cargo serializes those calls on its own
lock. Only workspace crates can turn on `runtime` features, so following path
dependencies is enough. Run with `--cargo-tree` to check this resolver against
`cargo tree` for every build except the pairs.

Deliberately not a compile-time assertion: cargo unifies features across every
package one invocation selects, so an assertion inside `runtime-http` fails any
build that pairs it with an unrelated package enabling `runtime` features
(`cargo clippy -p spicepodschema -p runtime-http`).

Exit codes follow the other guards: 0 clean, 1 a mismatch, 2 a tooling error.
"""

from __future__ import annotations

import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

from rust_guard_common import REPO, cargo_metadata

# The features `runtime-http`'s `src/` reads, each forwarding to the same-named `runtime`
# feature, so a binary that turns one on in `runtime` must turn it on here. The crate's
# other features only gate its integration tests and are deliberately not checked; add one
# here if `src/` starts reading it.
MIRRORED = frozenset(("debezium", "dev", "http-functions", "mcp", "models", "openapi"))


class Resolver:
    """Cargo's feature resolution for normal dependencies, over the workspace's own crates.

    Platform-specific dependencies count as active on every platform, which can only
    add features, so a mismatch it misses on one platform it reports on all.
    """

    def __init__(self, packages: dict[str, dict]):
        self.packages = packages
        self._deps: dict[str, dict[str, dict]] = {}

    def resolve(self, root: str, features: list[str], default: bool) -> dict[str, set[str]]:
        self.enabled: dict[str, set[str]] = {}
        self.active_deps: dict[str, set[str]] = {}
        self.weak: dict[str, dict[str, set[str]]] = {}
        self.visit(root)
        if default:
            self.enable(root, "default")
        for f in features:
            if "/" in f:
                self.item(root, f)
            else:
                self.enable(root, f)
        return self.enabled

    def deps(self, pkg: str) -> dict[str, dict]:
        """`pkg`'s normal dependencies on workspace crates, by the name its features use."""
        if pkg in self._deps:
            return self._deps[pkg]
        out = {}
        for d in self.packages[pkg].get("dependencies", []):
            if d.get("kind") is None and d.get("name") in self.packages and d.get("path"):
                out[d.get("rename") or d["name"]] = d
        self._deps[pkg] = out
        return out

    def visit(self, pkg: str) -> None:
        if pkg in self.enabled:
            return
        self.enabled[pkg] = set()
        self.active_deps[pkg] = set()
        self.weak[pkg] = {}
        for name, d in self.deps(pkg).items():
            if not d.get("optional"):
                self.activate(pkg, name)

    def activate(self, pkg: str, dep: str) -> None:
        d = self.deps(pkg).get(dep)
        if d is None or dep in self.active_deps[pkg]:
            return
        self.active_deps[pkg].add(dep)
        target = d["name"]
        self.visit(target)
        if d.get("uses_default_features", True):
            self.enable(target, "default")
        for f in d.get("features", []):
            self.enable(target, f)
        for f in self.weak[pkg].pop(dep, set()):
            self.enable(target, f)

    def enable(self, pkg: str, feature: str) -> None:
        self.visit(pkg)
        if feature in self.enabled[pkg]:
            return
        table = self.packages[pkg].get("features", {})
        if feature in table:
            self.enabled[pkg].add(feature)
            for item in table[feature]:
                self.item(pkg, item)
        elif feature in self.deps(pkg):
            # An optional dependency's implicit feature.
            self.enabled[pkg].add(feature)
            self.activate(pkg, feature)

    def item(self, pkg: str, item: str) -> None:
        if item.startswith("dep:"):
            self.activate(pkg, item[4:])
            return
        if "/" not in item:
            self.enable(pkg, item)
            return
        dep, feature = item.split("/", 1)
        deps = self.deps(pkg)
        if dep.endswith("?"):
            dep = dep[:-1]
            if dep not in deps:
                return
            if dep in self.active_deps[pkg]:
                self.enable(deps[dep]["name"], feature)
            else:
                self.weak[pkg].setdefault(dep, set()).add(feature)
            return
        if dep not in deps:
            return
        if dep in self.packages[pkg].get("features", {}):
            self.enable(pkg, dep)
        self.activate(pkg, dep)
        self.enable(deps[dep]["name"], feature)


def mirrored(enabled: dict[str, set[str]]) -> tuple[set[str], set[str]] | None:
    if "runtime-http" not in enabled:
        return None
    return enabled.get("runtime", set()) & MIRRORED, enabled["runtime-http"] & MIRRORED


def cargo_tree(package: str, args: list[str]) -> tuple[set[str], set[str]] | None:
    cmd = [
        "cargo", "tree", "--locked", "-p", package, "-e", "normal",
        "--prefix", "none", "--format", "{p}|{f}", *args,
    ]
    try:
        out = subprocess.run(cmd, cwd=REPO, capture_output=True, text=True, check=True)
    except (OSError, UnicodeDecodeError, subprocess.CalledProcessError) as e:
        print(f"error: `{' '.join(cmd)}` failed: {e}", file=sys.stderr)
        if getattr(e, "stderr", None):
            print(e.stderr.strip(), file=sys.stderr)
        raise SystemExit(2)
    found: dict[str, set[str]] = {}
    for line in out.stdout.splitlines():
        head, _, feats = line.partition("|")
        name = head.split(" ", 1)[0]
        if name in ("runtime", "runtime-http"):
            feats = feats.removesuffix(" (*)")
            found.setdefault(name, set()).update(f for f in feats.split(",") if f)
    return mirrored(found)


def builds_for(packages: dict[str, dict]) -> list[tuple[str, str, list[str], bool]]:
    """The builds to check: (package, label, requested features, default features on)."""
    builds: list[tuple[str, str, list[str], bool]] = []
    for name, pkg in sorted(packages.items()):
        if not any(
            d.get("name") == "runtime-http" and d.get("kind") is None
            for d in pkg.get("dependencies", [])
        ):
            continue
        # `default` is a feature like any other here: it can hold a weak request that
        # another feature's activation fires, and `--all-features` includes it.
        features = sorted(pkg.get("features", {}))
        builds.append((name, "default features", [], True))
        builds.append((name, "no default features", [], False))
        builds.append((name, "all features", features, False))
        for i, f in enumerate(features):
            builds.append((name, f"only `{f}`", [f], False))
            for g in features[i + 1 :]:
                builds.append((name, f"only `{f}` and `{g}`", [f, g], False))
    return builds


def mismatches(packages: dict[str, dict], builds) -> list[str] | None:
    """One message per build whose `runtime` has a mirrored feature `runtime-http` lacks.

    `None` when a build never reaches `runtime-http`, which the caller reports as a
    tooling error rather than a clean result.
    """
    resolver = Resolver(packages)
    out = []
    for package, label, feats, default in builds:
        got = mirrored(resolver.resolve(package, feats, default))
        if got is None:
            print(f"error: resolving `{package}` did not reach `runtime-http`.", file=sys.stderr)
            return None
        rt, http = got
        missing = sorted(rt - http)
        if missing:
            forwards = ", ".join(f"`runtime-http/{f}`" for f in missing)
            out.append(
                f"error: `{package}` with {label} turns on `runtime` feature(s) "
                f"{', '.join(f'`{f}`' for f in missing)} but not {forwards}, so it would build "
                f"without the HTTP routes they gate. Add {forwards} to the feature that turns "
                f"them on in `{package}`'s Cargo.toml."
            )
    return out


def main() -> int:
    verify = "--cargo-tree" in sys.argv[1:]
    meta = cargo_metadata()
    members = set(meta["workspace_members"])
    packages = {p["name"]: p for p in meta["packages"] if p.get("id") in members}
    if "runtime" not in packages or "runtime-http" not in packages:
        print("error: the workspace has no `runtime` or `runtime-http` package.", file=sys.stderr)
        return 2
    builds = builds_for(packages)
    if not builds:
        print("error: no workspace package depends on `runtime-http`.", file=sys.stderr)
        return 2

    if verify:
        checked = [b for b in builds if " and " not in b[1]]
        resolver = Resolver(packages)
        ours = [mirrored(resolver.resolve(n, f, d)) for n, _, f, d in checked]

        def tree(build):
            name, _, feats, default = build
            args = ([] if default else ["--no-default-features"]) + (
                ["--features", ",".join(feats)] if feats else []
            )
            return cargo_tree(name, args)

        with ThreadPoolExecutor(max_workers=8) as pool:
            oracle = list(pool.map(tree, checked))
        disagreements = [(b, r, o) for b, r, o in zip(checked, ours, oracle) if r != o]
        for (name, label, _, _), r, o in disagreements:
            print(f"error: resolver disagrees with `cargo tree` for `{name}` with {label}: {r} vs {o}")
        if disagreements:
            return 2
        print(f"resolver agrees with `cargo tree` on all {len(checked)} non-pair builds.")

    found = mismatches(packages, builds)
    if found is None:
        return 2
    for message in found:
        print(message)
    if found:
        return 1
    print(f"runtime-http features match runtime's in all {len(builds)} builds checked.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
