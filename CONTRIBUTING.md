# Contributing

Issues and pull requests are welcome. Keep changes small and focused.

## Setup

```sh
uv sync
```

## Before opening a pull request

```sh
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest -q
```

All four must pass; CI runs the same commands and a `docker build`.

## Rules

- Vendor behaviour must come from the vendor documentation. Fixtures are copied from documented samples and listed with their source in `tests/fixtures/README.md`. Anything not documented is handled in the most conservative way, kept in one place, marked `# Unverified: <what>` and listed under Limits in the README.
- Prices in `src/deferred_broker/prices.json` carry a source URL and a check date. Never add a price that is not on the vendor's pricing page.
- Every security-relevant change (authentication, secrets, signatures, SSRF) needs a test.
- Never commit keys, tokens or `.env` files. Live tests read keys from the environment and are skipped by default.
