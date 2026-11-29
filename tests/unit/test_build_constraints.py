"""Every package the build backend needs is pinned in the build constraints.

uv installs the backend from ``[build-system] requires`` and then whatever the backend's
hooks ask for (hatchling's editable hook asks for ``editables``), constrained only by
``[tool.uv] build-constraint-dependencies``. A requirement missing from that list is
resolved freshly on every clean build. The static checks run everywhere; the backend
check needs the pinned backend importable and runs in CI, where the constraint set is
installed for it (``BROKER_CHECK_BUILD_BACKEND=1`` makes a missing backend a failure).
"""

from __future__ import annotations

import importlib.metadata
import os
import tomllib
from pathlib import Path

import pytest
from packaging.markers import default_environment
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name
from packaging.version import Version

ROOT = Path(__file__).resolve().parents[2]


def project() -> dict:
    return tomllib.loads((ROOT / "pyproject.toml").read_text())


def exact_pins(lines: list[str]) -> dict[str, Version]:
    pins: dict[str, Version] = {}
    for line in lines:
        req = Requirement(line)
        specs = list(req.specifier)
        assert len(specs) == 1 and specs[0].operator == "==", f"{line} is not an exact pin"
        assert not req.marker and not req.extras, f"{line}: pins carry no markers or extras"
        pins[canonicalize_name(req.name)] = Version(specs[0].version)
    return pins


def constraints() -> dict[str, Version]:
    return exact_pins(project()["tool"]["uv"]["build-constraint-dependencies"])


def test_the_backend_and_every_build_constraint_are_exact_pins():
    backend = exact_pins(project()["build-system"]["requires"])
    pinned = constraints()
    for name, version in backend.items():
        assert pinned.get(name) == version, f"{name} {version} is not in the build constraints"


def test_the_lock_records_the_same_build_constraints():
    lock = tomllib.loads((ROOT / "uv.lock").read_text())
    recorded = {
        canonicalize_name(entry["name"]): Version(entry["specifier"].removeprefix("=="))
        for entry in lock["manifest"]["build-constraints"]
    }
    assert recorded == constraints(), "run uv lock after changing the build constraints"


def backend_requirements(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """What the pinned backend asks for: its own dependencies and its hooks' extras."""
    try:
        from hatchling import build
    except ImportError:
        if os.environ.get("BROKER_CHECK_BUILD_BACKEND") == "1":
            raise
        pytest.skip("hatchling is not installed; CI runs this with the build constraints")
    pinned = constraints()["hatchling"]
    assert Version(importlib.metadata.version("hatchling")) == pinned
    monkeypatch.chdir(ROOT)  # the hooks read this project's pyproject.toml
    hooks = [
        *build.get_requires_for_build_wheel(),
        *build.get_requires_for_build_sdist(),
        *build.get_requires_for_build_editable(),
    ]
    return ["hatchling", *hooks]


def test_every_requirement_of_the_pinned_backend_is_constrained(monkeypatch):
    pinned = constraints()
    environment = {**default_environment(), "extra": ""}
    pending = backend_requirements(monkeypatch)
    assert any(canonicalize_name(Requirement(r).name) == "editables" for r in pending), (
        "the editable hook no longer asks for editables; check what it asks for instead"
    )
    seen: set[str] = set()
    missing: list[str] = []
    while pending:
        req = Requirement(pending.pop())
        if req.marker is not None and not req.marker.evaluate(environment):
            continue
        name = canonicalize_name(req.name)
        if name not in pinned:
            missing.append(str(req))
            continue
        assert req.specifier.contains(pinned[name], prereleases=True), (
            f"{name}=={pinned[name]} does not satisfy {req}"
        )
        if name in seen:
            continue
        seen.add(name)
        try:
            installed = Version(importlib.metadata.version(name))
        except importlib.metadata.PackageNotFoundError:
            pytest.fail(f"{name} is pinned but not installed, so its requirements cannot be read")
        assert installed == pinned[name], f"{name} {installed} installed, {pinned[name]} pinned"
        pending.extend(importlib.metadata.requires(name) or [])
    assert not missing, f"not in [tool.uv] build-constraint-dependencies: {missing}"
