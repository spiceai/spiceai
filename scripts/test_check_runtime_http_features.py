#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Tests for scripts/check_runtime_http_features.py: each case is a small synthetic
# workspace, in the shape `cargo metadata --no-deps` reports, and the expected
# result follows Cargo's feature-resolution rules
# (https://doc.rust-lang.org/cargo/reference/features.html).
#
# Run: python3 scripts/test_check_runtime_http_features.py

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from check_runtime_http_features import Resolver, builds_for, mismatches  # noqa: E402

failures = 0
checks = 0


def check(name: str, got, want) -> None:
    global failures, checks
    checks += 1
    if got == want:
        print(f"  ok: {name}")
    else:
        failures += 1
        print(f"  FAIL: {name}\n    got:  {got!r}\n    want: {want!r}")


def dep(name: str, optional: bool = False, features=(), default: bool = True, rename=None) -> dict:
    return {
        "name": name,
        "kind": None,
        "optional": optional,
        "features": list(features),
        "uses_default_features": default,
        "rename": rename,
        "path": f"/ws/{name}",
    }


def workspace(binary_features: dict, binary_deps: list, extra: dict | None = None) -> dict:
    """`runtime`, `runtime-http` (mirroring `models`) and a binary that depends on both."""
    packages = {
        "runtime": {"name": "runtime", "dependencies": [], "features": {
            "models": [], "distributed": ["models"],
        }},
        "runtime-http": {"name": "runtime-http", "dependencies": [dep("runtime")], "features": {
            "models": ["runtime/models"],
        }},
        "bin": {"name": "bin", "dependencies": binary_deps, "features": binary_features},
    }
    packages.update(extra or {})
    return packages


def failing_builds(packages: dict) -> list[str]:
    found = mismatches(packages, builds_for(packages))
    assert found is not None
    return [m.split(" turns on ")[0] for m in found]


print("forwarded features pass")
ws = workspace(
    {"models": ["runtime/models", "runtime-http/models"]},
    [dep("runtime"), dep("runtime-http")],
)
check("no mismatches", failing_builds(ws), [])

print("a feature that skips runtime-http fails")
ws = workspace({"models": ["runtime/models"]}, [dep("runtime"), dep("runtime-http")])
check("only `models` fails", "error: `bin` with only `models`" in failing_builds(ws), True)

print("a runtime feature that implies a mirrored one fails")
ws = workspace({"distributed": ["runtime/distributed"]}, [dep("runtime"), dep("runtime-http")])
check("only `distributed` fails", "error: `bin` with only `distributed`" in failing_builds(ws), True)

print("a dependency declaration that turns the feature on fails")
ws = workspace({}, [dep("runtime", features=["models"]), dep("runtime-http")])
check("default build fails", "error: `bin` with default features" in failing_builds(ws), True)

print("a renamed dependency is followed")
ws = workspace({"m": ["rt/models"]}, [dep("runtime", rename="rt"), dep("runtime-http")])
check("only `m` fails", "error: `bin` with only `m`" in failing_builds(ws), True)

print("a weak request fires only once another feature activates the dependency")
helper = {"helper": {"name": "helper", "dependencies": [dep("runtime")], "features": {
    "models": ["runtime/models"],
}}}
ws = workspace(
    {"a": ["helper?/models"], "b": ["dep:helper"]},
    [dep("runtime"), dep("runtime-http"), dep("helper", optional=True)],
    helper,
)
r = Resolver(ws)
check("`a` alone leaves runtime without models", "models" in r.resolve("bin", ["a"], False)["runtime"], False)
check("`b` alone leaves runtime without models", "models" in r.resolve("bin", ["b"], False)["runtime"], False)
check("`a` and `b` together turn on runtime/models", "models" in r.resolve("bin", ["a", "b"], False)["runtime"], True)
check("the guard fails the pair", "error: `bin` with only `a` and `b`" in failing_builds(ws), True)

print("a weak request in `default` fires once another feature activates the dependency")
ws = workspace(
    {"default": ["helper?/models"], "activate": ["dep:helper"], "forward": ["runtime-http/models"]},
    [dep("runtime"), dep("runtime-http"), dep("helper", optional=True)],
    helper,
)
check(
    "the guard fails `default` with `activate`",
    "error: `bin` with only `activate` and `default`" in failing_builds(ws),
    True,
)

print("an optional dependency's features apply only when it is active")
ws = workspace(
    {"x": ["dep:helper"]},
    [dep("runtime"), dep("runtime-http"), dep("helper", optional=True, features=["models"])],
    helper,
)
r = Resolver(ws)
check("inactive by default", "models" in r.resolve("bin", [], False)["runtime"], False)
check("active with `x`", "models" in r.resolve("bin", ["x"], False)["runtime"], True)

if failures:
    print(f"\n{failures} of {checks} checks FAILED")
    raise SystemExit(1)
print(f"\nall {checks} checks passed")
