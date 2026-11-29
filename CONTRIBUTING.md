# Contributing

Issues and pull requests are welcome. Keep changes small and focused: one behaviour change per pull request, with its tests and its documentation.

## Setup

You need [uv](https://docs.astral.sh/uv/) 0.13 or later and Python 3.12 or later (uv can install it). Docker is only needed for the container build.

```sh
git clone https://github.com/GenAIFigure/deferred-broker.git
cd deferred-broker
uv sync --locked
```

`uv sync --locked` installs the exact versions in `uv.lock`, including the development tools (pytest, ruff, mypy). Run the broker locally with the fake provider as the [quick start](README.md#quick-start) shows.

## Checks before a pull request

Run all of these from the repository root. CI runs the same commands, the tests on Python 3.12, 3.13 and 3.14, plus a container build with a smoke test, a dependency audit and an image scan.

```sh
uv lock --check
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy src
uv run --locked pytest -q -p no:cacheprovider
```

Format your changes with `uv run --locked ruff format <files>`. When you change dependencies in `pyproject.toml`, run `uv lock` and commit `uv.lock` in the same change. When you change the build backend pin, update `[build-system]` and `[tool.uv] build-constraint-dependencies` together (see the comment in `pyproject.toml`).

## How the tests are organised

- `tests/unit/`: one module or rule at a time (adapters, pricing, ledger, poller, store, SSRF, tool policy, webhooks), without a running server. Also the repository checks: one version everywhere, every setting documented, every relative documentation link resolving.
- `tests/api/`: the HTTP API through the app factory, in process, with the fake provider or stub adapters, a fixed clock and a public DNS stub. A few tests start the server in a subprocess.
- `tests/examples/`: the files in `examples/` run as their READMEs document them.
- `tests/live/`: real vendor calls, skipped unless enabled. They cost money and need keys:

  ```sh
  BROKER_LIVE_OPENAI=1 OPENAI_API_KEY=... uv run --locked pytest -s tests/live/test_openai_live.py
  BROKER_LIVE_GOOGLE=1 GOOGLE_PROJECT_ID=... GOOGLE_ACCESS_TOKEN=... uv run --locked pytest -s tests/live/test_google_live.py
  ```

  The OpenAI live test uses `gpt-6-luna` (the cheapest window model), a one-line prompt, `max_output_tokens: 256` and the `2h` window; the Google test uses the `deferred` tier with `max_output_tokens: 256`. Both print usage and the computed savings, and pass only when the turn completed with exactly the answer "ok" (stripped, in lower case and without trailing punctuation), the expected vendor tier and priced usage. `BROKER_LIVE_TIMEOUT_SECONDS` bounds the wait.
- `tests/fixtures/`: vendor answers copied from the documentation samples; `tests/fixtures/README.md` names the source of each.

All tests except `tests/live/` are offline. They use `tmp_path` for every file, never write into the repository, and never bind port 3000. Name a test file after the behaviour it checks (`test_continue_unknown_outcome.py`), not after an issue number or a review.

## Rules for changes

- Vendor behaviour must come from the vendor documentation. Fixtures are copied from documented samples and listed with their source. Anything not documented is handled in the most conservative way, kept in one place, marked `# Unverified: <what>` and listed in [docs/limits.md](docs/limits.md).
- Prices in `src/deferred_broker/prices.json` carry a source URL and a check date. Never add a price that is not on the vendor's pricing page.
- Money is `Decimal`, never `float`. Every recorded outcome (turn, job state, ledger, webhook row, next poll) is one SQLite transaction through `Store`; never `await` inside `store.transaction()`.
- Every security-relevant change (authentication, secrets, signatures, SSRF, tool credentials, size limits) needs a test.
- The database schema is `SCHEMA` in `src/deferred_broker/store.py` at version 10, pinned by `tests/unit/test_baseline_schema.py`. A schema change needs a new version and a decision on how existing databases are handled; propose it in an issue first.
- Update the documentation in the same pull request: `docs/` for reference material, `CHANGELOG.md` under `## [Unreleased]`, and `.env.example` and `docs/configuration.md` for a new setting (a test checks that every setting is in both).
- Never commit keys, tokens or `.env` files. Live tests read keys from the environment.

## Commit style

- Subject line in the imperative, at most about 72 characters, without a trailing period: "Refuse a continuation after an unknown create outcome".
- A body that says why, when the subject does not. Wrap at 72 characters.
- One logical change per commit; keep formatting changes apart from behaviour changes.

## How to propose a change

1. For a bug, open an issue with the version or commit, what you did, what you expected and what happened. For a security problem, do not open an issue; follow [SECURITY.md](SECURITY.md).
2. For a new feature or a behaviour change, open an issue first and describe the use case, so the design can be agreed before code is written. Check the [roadmap](ROADMAP.md) and the [known gaps](docs/limits.md).
3. Fork, create a branch, make the change with tests and documentation, and run the checks above.
4. Open a pull request against `main` that links the issue, says what changed and how you tested it. CI must be green before review.

By contributing you agree that your contribution is licensed under the [MIT License](LICENSE).
