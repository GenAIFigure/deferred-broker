"""Repository text rules that a reviewer would otherwise check by hand."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SKIP_DIRS = {".venv", ".git", ".mypy_cache", ".pytest_cache", ".ruff_cache", "__pycache__"}
SKIP_FILES = {".env"}  # local configuration, never part of the repository
# Built from code points so this file does not contain what it looks for.
EM_DASH = chr(0x2014)
FORMS = [EM_DASH, "\\" + "u2014", "&" + "mdash;", "&#" + "8212;", "&#x" + "2014;"]


def repository_text_files():
    for path in ROOT.rglob("*"):
        rel = path.relative_to(ROOT)
        if not path.is_file() or SKIP_DIRS & set(rel.parts) or path.name in SKIP_FILES:
            continue
        try:
            yield rel, path.read_text("utf-8")
        except UnicodeDecodeError:
            continue


def test_no_em_dash_in_any_form():
    hits = [
        f"{rel}:{n}"
        for rel, text in repository_text_files()
        for n, line in enumerate(text.splitlines(), start=1)
        if any(form in line.lower() for form in FORMS)
    ]
    assert hits == []
