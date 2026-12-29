#!/usr/bin/env python3
"""Check the workspace crate dependencies against crate-graph.toml (ADR 0013).

    python3 scripts/check-crate-graph.py   # exit 1 and name each refused edge

Covers the normal, build, optional and target-specific dependencies of every
workspace crate. Dev-dependencies are exempt, and with them the examples and
integration tests. `python/` and `fuzz/` are separate Cargo workspaces that
only consume the facade; they are not covered.

The check reads the dependencies each manifest declares (`cargo metadata
--no-deps`), not the resolved graph. Resolving leaves out optional
dependencies whose feature is off, and `--locked` refuses a manifest edit that
Cargo.lock does not have yet before the new edge can be named.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import TypedDict

ROOT = Path(__file__).resolve().parent.parent
GRAPH = "crate-graph.toml"
CRATES_IO = "registry+https://github.com/rust-lang/crates.io-index"


class Dependency(TypedDict):
    name: str
    rename: str | None
    kind: str | None  # None is a normal dependency
    source: str | None  # None is a path dependency


class Package(TypedDict):
    name: str
    dependencies: list[Dependency]


def workspace_packages(root: Path) -> list[Package]:
    raw = subprocess.check_output(
        ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"],
        cwd=root,
        text=True,
    )
    packages: list[Package] = json.loads(raw)["packages"]
    return packages


def refusal(dep: Dependency, layer: int, layer_of: dict[str, int], core_dependencies: list[str]) -> str | None:
    """Why a crate in `layer` may not have this dependency, or None if it may."""
    # `name` is the package name even when the manifest renames the dependency.
    name = dep["name"]
    if name in layer_of:
        return None if layer_of[name] < layer else f"{name} is not in a lower layer"
    if layer > 0:
        return None
    if name not in core_dependencies:
        return f"{name} is not in core-dependencies"
    # A path or git package can carry an allowed name; only crates.io vouches for it.
    if dep["source"] != CRATES_IO:
        return f"{name} does not come from crates.io ({dep['source'] or 'path'})"
    return None


def violations(root: Path) -> list[str]:
    graph = tomllib.loads((root / GRAPH).read_text(encoding="utf-8"))
    listed = [(crate, layer) for layer, crates in enumerate(graph["layers"]) for crate in crates]
    layer_of = dict(listed)
    packages = {package["name"]: package for package in workspace_packages(root)}

    found = []
    if len(layer_of) != len(listed):
        found.append("a crate is listed in more than one place")
    found += [f"{crate} is listed but is not a workspace crate" for crate in layer_of if crate not in packages]
    for crate, package in packages.items():
        if crate not in layer_of:
            found.append(f"{crate} is a workspace crate without a layer")
            continue
        for dep in package["dependencies"]:
            if dep["kind"] == "dev":
                continue
            reason = refusal(dep, layer_of[crate], layer_of, graph["core-dependencies"])
            if reason:
                alias = f" (renamed to {dep['rename']})" if dep["rename"] else ""
                found.append(f"{crate} -> {dep['name']}{alias}: {reason}")
    return found


def main() -> None:
    found = violations(ROOT)
    if found:
        sys.exit("\n".join(f"{GRAPH}: {line}" for line in found))
    print(f"{GRAPH}: every workspace dependency is allowed")


if __name__ == "__main__":
    main()
