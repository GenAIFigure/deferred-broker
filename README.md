# deferred-broker

[![CI](https://github.com/GenAIFigure/deferred-broker/actions/workflows/ci.yml/badge.svg)](https://github.com/GenAIFigure/deferred-broker/actions/workflows/ci.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/GenAIFigure/deferred-broker/badge)](https://scorecard.dev/viewer/?uri=github.com/GenAIFigure/deferred-broker)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Python 3.12 | 3.13 | 3.14](https://img.shields.io/badge/python-3.12%20%7C%203.13%20%7C%203.14-blue.svg)](pyproject.toml)

deferred-broker is a small HTTP service that sends LLM work to the discounted deferred tiers of OpenAI (Responses API background requests with a `2h` or `8h` completion window) and Google (Interactions API with `service_tier: "deferred"`). It picks the cheapest tier that still meets your deadline, polls the vendor until each turn is done, sends a signed webhook when a job needs you, and reports list-price savings from the usage the vendor returns. It runs as one container with one SQLite file.

Version 1.3.1. The first public release was 1.3.0. OpenAI completion windows are a public beta; see [Limits](docs/limits.md). The broker opens only an empty database or one it created (schema version 10): databases from pre-release builds are refused, with no upgrade path.

## Why it exists

Deferred tiers cost 30 to 50 percent less than standard processing, for work that can wait hours: evaluations, batch enrichment, nightly reports, agent steps nobody is watching. But each vendor has its own request fields, status names, follow-up rules, time targets and billing rules, and the result comes back hours later, when a request that timed out may or may not have started a billed turn. The broker puts that behind one job API with a fixed state machine, keeps every job and turn in SQLite across restarts, and is explicit about money: it separates usage the vendor confirmed from estimates, and refuses a request that could start a second billed turn unless the caller accepts that risk.

The background, the vendor terms and a small tier planner are in the article [Deferred inference: Google Deferred tier and OpenAI windows](https://www.genaifigure.com/articles/deferred-inference-google-deferred-tier-openai-windows).

## Features

- One job API for OpenAI (`soonest`, `2h`, `8h`) and Google (`standard`, `deferred`), plus a fake provider for trying it without vendor keys.
- Tier choice by deadline and estimated cost, also across vendors (`provider: auto`); best-effort tiers are reported as such.
- Tool calls and follow-up turns through `/continue`, with `after_turn`, an optional `Idempotency-Key` and an explicit `accept_unknown_outcome`, so one caller decision starts at most one vendor turn.
- Polling per turn with backoff, concurrency limits, fetch timeouts and failure limits; inbound OpenAI webhook events trigger an immediate re-fetch.
- A savings ledger that prices every finished turn once, at the price in force when it finished, and keeps confirmed usage apart from unconfirmed estimates. An optional operator price file adds contract prices and model limits.
- Outbound webhooks signed per receiver (Standard Webhooks), with retries, a maximum age and SSRF protection at submit and at connect.
- Limits on request bodies and their read time, vendor answers after decoding, tool declarations, DNS lookups and admission.
- Secrets from the environment only, redacted from logs, never stored; tool declarations that carry credentials are refused.
- Optional retention with secure delete and WAL checkpointing; a health endpoint with poller progress.

## Quick start

From clone to a finished batch of fake jobs and a savings report, without vendor keys. Measured on 29 November 2026 on an Apple silicon Mac from a fresh copy: 24 s with Docker, including a `--no-cache` image build of 7 s that also applies the Debian security updates, and 18 s with `uv run`. The two pinned base images were already in the local image store; on a new machine, pulling them adds to the Docker time.

With Docker:

```sh
git clone https://github.com/GenAIFigure/deferred-broker.git
cd deferred-broker
printf 'BROKER_API_TOKEN=%s\n' "$(openssl rand -hex 32)" > .env
docker compose up -d --build
until curl -fsS http://127.0.0.1:8080/health > /dev/null; do sleep 1; done
export $(grep '^BROKER_API_TOKEN=' .env) && python3 examples/submit_batch.py
```

The fastest local path, with [uv](https://docs.astral.sh/uv/) and no image build:

```sh
git clone https://github.com/GenAIFigure/deferred-broker.git
cd deferred-broker
export BROKER_API_TOKEN="$(openssl rand -hex 32)"
uv run --locked uvicorn deferred_broker.app:create_app --factory --workers 1 --port 8080 &
until curl -fsS http://127.0.0.1:8080/health > /dev/null; do sleep 1; done
python3 examples/submit_batch.py
```

The example submits seven fake jobs with mixed deadlines and models, answers the tool call of `fake-tool`, waits until all are done (about 20 seconds with the default `BROKER_FAKE_SPEED=60`), then prints a job table and the `/savings` report; see [examples/submit_batch.README.md](examples/submit_batch.README.md). It never follows a redirect, because every request carries the token, so point it at the broker itself. The local run keeps its database in `broker.db` in the current directory; stop it with `kill %1`. A first real job:

```sh
curl -s -X POST localhost:8080/jobs \
  -H "Authorization: Bearer $BROKER_API_TOKEN" -H 'content-type: application/json' \
  -d '{"provider": "openai", "model": "gpt-6-luna", "input": "Summarise this log ...",
       "deadline_hours": 10, "max_output_tokens": 800}'
```

This needs `OPENAI_API_KEY` in the broker's environment. For production, set `BROKER_FAKE_ENABLED=false` and follow [Operations](docs/operations.md).

## Architecture

One Python process: a FastAPI app on one uvicorn worker, background tasks for polling, webhook delivery, checkpoints and retention in the same event loop, and one SQLite file. Run exactly one process per database file; the per-job locks are process-local.

```mermaid
flowchart LR
  client["API client"] --> api["Job API"]
  api --> store[("SQLite")]
  api --> vendors["OpenAI, Google"]
  poller["Poller"] --> vendors
  poller --> store
  events["OpenAI events"] --> poller
  poller --> hooks["Webhook queue"] --> receivers["Your receivers"]
```

[docs/architecture.md](docs/architecture.md) has the component, request, polling, state machine, webhook, money and trust boundary diagrams, each with the code it is drawn from.

## Configuration

Environment variables only; an invalid value stops startup without echoing it. The ones most deployments set:

| Variable | Default | Purpose |
|---|---|---|
| `BROKER_API_TOKEN` | required | Bearer token, at least 16 characters |
| `BROKER_DB_PATH` | `broker.db` (`/data/broker.db` in the image) | SQLite file |
| `OPENAI_API_KEY` | unset | Enables OpenAI |
| `GOOGLE_PROJECT_ID` with `GOOGLE_ACCESS_TOKEN` or `BROKER_GOOGLE_ADC=true` | unset | Enables Google |
| `BROKER_FAKE_ENABLED` | `true` | The fake provider; set `false` in production |
| `BROKER_WEBHOOK_ENDPOINTS` | unset | Webhook receivers and their `whsec_` keys |
| `OPENAI_WEBHOOK_SECRET` | unset | Enables `POST /webhooks/openai` |
| `BROKER_RETENTION_DAYS` | unset (keep everything) | Purge finished jobs after this many days |
| `BROKER_PRICE_FILE` | unset | Operator price file |

Every variable, with its default and limit: [docs/configuration.md](docs/configuration.md). [`.env.example`](.env.example) lists them all with comments.

## Documentation

- [Architecture](docs/architecture.md): components, flows, the job and turn state machine, trust boundaries, vendor calls, security controls.
- [API reference](docs/api.md): the routes, their fields and status codes, webhook events and how to verify them.
- [Configuration](docs/configuration.md): every environment variable, the webhook endpoint registry, the operator price file.
- [Tier choice and savings](docs/savings.md): how a tier is chosen and how turns are priced, classified and reported.
- [Operations](docs/operations.md): deploy, health, the database version rule, backup and restore, retention, logs.
- [Limits and known gaps](docs/limits.md): what the broker does not do or could not verify.
- [Examples](examples/README.md), [Roadmap](ROADMAP.md), [Changelog](CHANGELOG.md).

## Security

Report vulnerabilities privately through GitHub private vulnerability reporting, as [SECURITY.md](SECURITY.md) describes; it also lists what the broker enforces. Run the broker behind a TLS reverse proxy (`compose.yaml` binds to `127.0.0.1` only), keep `BROKER_API_TOKEN` to trusted clients (every holder can read all job content), and keep `BROKER_WEBHOOK_ALLOW_PRIVATE` and `BROKER_WEBHOOK_ALLOW_HTTP` off outside local tests.

## Contributing

Issues and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) has the setup, the checks to run before a pull request, the test layout and the commit style.

## License

MIT, see [LICENSE](LICENSE).
