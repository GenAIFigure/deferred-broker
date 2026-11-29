"""One version everywhere: pyproject.toml, the package, the API schema and the changelog."""

from __future__ import annotations

import re
import tomllib
from importlib.metadata import version
from pathlib import Path

import deferred_broker
from deferred_broker.app import create_app

ROOT = Path(__file__).resolve().parents[2]


def project_version() -> str:
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    return str(data["project"]["version"])


def changelog_versions() -> list[str]:
    text = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    return re.findall(r"^## \[([^\]]+)\]", text, flags=re.MULTILINE)


def test_the_package_version_matches_pyproject():
    assert deferred_broker.__version__ == project_version()


def test_the_installed_metadata_matches_pyproject():
    assert version("deferred-broker") == project_version()


def test_the_api_schema_reports_the_package_version(make_settings):
    app = create_app(make_settings(), background=False, configure_logging=False)
    assert app.version == deferred_broker.__version__


def test_the_changelog_opens_with_unreleased_then_the_current_version():
    headings = changelog_versions()
    assert headings[:2] == ["Unreleased", project_version()]


def test_every_changelog_heading_is_unique():
    headings = changelog_versions()
    assert len(headings) == len(set(headings))
