# Changelog

## 1.2.0 (unreleased)

Added

- Operator price file, `BROKER_PRICE_FILE`: a JSON file that adds or overrides model prices (all dated periods of a listed model are replaced), adds models to the `2h`, `8h` and `deferred` model lists (`tier_models`), and limits the models each provider accepts at `POST /jobs` (`allowed_models`). Validated strictly at startup together with the built-in `prices.json`; an invalid file stops the broker and the error names the place and the rule, never a price value. Operator entries for a model must cover every period its built-in entries covered. Tier discounts stay in `prices.json`. Example in `examples/prices.operator.example.json`.
- Retention, off by default: `BROKER_RETENTION_DAYS`, `BROKER_PURGE_INTERVAL_SECONDS` (3600) and `BROKER_PURGE_BATCH` (500, at most 2000). A background purge deletes finished jobs past retention with their turns and webhook records, oldest first within each final state, one transaction per batch, using the `(state, updated_at)` index without a sort. Jobs that are not finished, jobs with a pending delivery, a follow-up in flight or a continue or cancel running, are never purged. The minimum retention is the webhook maximum age plus one day.
- Savings ledger: one row per UTC day, provider, tier and model, written in the same transaction as the turn update that makes a turn billed. Existing billed turns are added on the first start (schema version 4).
- `GET /health` reports poller progress without a token: `last_scan_age_seconds`, `in_flight`, `due`, `overdue`, `oldest_overdue_seconds` and `webhook_queue`. Counts and ages only, from a snapshot at most 5 seconds old.
- `BROKER_POLL_FETCH_TIMEOUT_SECONDS` (default 90, at most 3600): the total limit of one vendor fetch, formerly fixed.
- `/savings` shows `counted_from` and `operator_price_version`.

Changed

- The poller schedules each turn on its own: one fetch task per due turn, oldest due first, up to `BROKER_POLL_CONCURRENCY` at once, without waiting for running fetches. One slow vendor answer no longer delays other jobs. The per-job lock, the backoff clamp, the fetch failure limits and the startup repair are unchanged; shutdown cancels and awaits fetches in flight.
- `/savings` is computed from the ledger. Costs are frozen at the price in force when each turn finished, and `since` counts whole UTC days (the day that contains `since` and later). A job counts in `jobs` on the day of its first billed turn.
- `GET /health` returns `503` also when a count query fails or the poll dispatcher has not completed a scan for longer than max(60 s, 10 x `BROKER_POLL_SCAN_SECONDS`).
- SQLite runs with `secure_delete` on, and a purge that deleted jobs checkpoints and truncates the write-ahead log, so deleted rows are overwritten in the database file and do not remain in the `-wal` file.
- `BROKER_POLL_CONCURRENCY` is bounded to 256.
- `/continue` on a job that a purge removed gives `404` instead of `500`.

## 1.1.0 (unreleased)

Added

- `GET /jobs`: jobs newest first with filters `state` (repeated or comma list), `provider`, `created_after` (inclusive), `created_before` (exclusive), `limit` (default 50, at most 200) and an opaque `cursor`; invalid values get `422`.
- `GET /openapi.json`, behind the bearer token.
- `tools` (at most 128, vendor format) and `vendor_options` (allowlisted per provider) on `POST /jobs`. Both are refused with `provider: auto`, fixed per job, and sent again on every turn, the Google resume included.
- `deadline_missed` on `GET /jobs/{id}`, on `GET /jobs` items and in the webhook `summary`; `tools` and `vendor_options` on `GET /jobs/{id}`; `metadata` in the webhook `summary`.
- `BROKER_POLL_MAX_FETCH_FAILURES` (default 200): after that many consecutive failed fetches the turn and job fail with the count and the last sanitised error, and `job.failed` fires.
- Startup reconciliation: an active job whose newest vendor turn already finished takes that turn's state and its webhook is queued.
- Schema version 3: `tools` and `vendor_options` columns on jobs, and indexes for `GET /jobs`, job deliveries and `/savings`.

Changed

- `max_output_tokens` above `BROKER_MAX_OUTPUT_TOKENS` on submit or continue gets `422` instead of being capped silently.
- A vendor `429` on create that remains after the retries is returned as `429` instead of `502`.
- `/continue` stores the new turn as `submitting` before the vendor call; the job keeps its state. A vendor refusal fails only that turn, the job stays continuable, and the next continue chains on the last turn the vendor accepted.
- The stale-submit sweep runs only at startup and fails every row still in `submitting`, whatever its age. A follow-up turn left in `submitting` fails while its job keeps its state, with `last_error` explaining why.
- Each poll outcome, and each group of writes on submit, continue and cancel, is one SQLite transaction.
- `/savings` reads its turns in one query and prices them in a worker thread.
- Under uvicorn the `uvicorn` and `uvicorn.access` logs are JSON lines with redaction.
- `httpx` bounded to `<0.30` and `httpcore` to `<1.1`, because the SSRF network backend relies on their internals.
- Dockerfile base images (`python:3.12-slim`, Python 3.12.16 on Debian trixie) and the uv image pinned by digest; CI actions pinned by commit SHA (`actions/checkout` v7.0.1, `astral-sh/setup-uv` v10.4.0). Digests and SHAs read on 2026-11-29.

Fixed

- Vendor creates have a total limit of 150 seconds (`502`, outcome unknown); each fetch has one of 90 seconds, and a fetch timeout counts as a failure.
- Vendor cancels have a total limit of 30 seconds (`502`, job unchanged), and the poller no longer waits for a job held by a cancel or continue, so one slow vendor answer cannot stall every other job.
- `deadline_missed` counts only turns the vendor accepted, so a refused follow-up does not mark a waiting job late.
- An inbound OpenAI event for a finished turn is answered at once instead of waiting for the job's lock.
- An unexpected adapter error or an unusable `2xx` create answer (no id, not JSON) gives `502` with outcome unknown and fails the turn at once instead of leaving it in `submitting`.
- A definite vendor refusal (`4xx`, not outcome unknown) releases the `Idempotency-Key`, so a retry with the same key submits again.
- A job whose provider is no longer configured says so in `last_error`.
- Poll and webhook backoff can no longer overflow.
- A webhook delivery that fails for any unexpected reason is counted and backed off, with only the error type recorded.
- A `webhook_url` with control characters, or one that httpx cannot parse, gets `422` at submit instead of failing at every delivery.

Security

- Link-local targets stay refused even with `BROKER_WEBHOOK_ALLOW_PRIVATE=true`, because that range holds the cloud instance metadata service: `169.254.0.0/16`, `fe80::/10`, link-local IPv4 inside IPv4-mapped, IPv4-compatible, IPv4-translated, NAT64, 6to4 and Teredo addresses, and the NAT64 local-use range. The metadata addresses `fd00:ec2::254`, `100.100.100.200` and `168.63.129.16` are refused in every mode. Checked at submit and at connect.
- The broker refuses to start if the webhook connection pool would not use the SSRF vetting backend.
- `BROKER_WEBHOOK_SECRET` and `OPENAI_WEBHOOK_SECRET` with a `whsec_` value that is not valid base64 or holds no bytes stop startup with an error that names the variable, never the value.
- Configuration errors never echo rejected values.
- `BROKER_WEBHOOK_ALLOWED_PORTS` accepts only ports 1 to 65535, `BROKER_LOG_LEVEL` only known level names, and a `whsec_` secret only strict base64.

## 1.0.0 (not published)

First version.

- Job API: submit, get, cancel, continue, savings report, health.
- Tier choice by deadline and estimated cost across OpenAI completion windows (`soonest`, `2h`, `8h`), Google Deferred (`standard`, `deferred`) and a fake provider.
- OpenAI Responses API adapter (background requests, `background_options`, `continuation_id`) and Google Interactions API adapter (global endpoint, `service_tier: "deferred"`, static token or ADC).
- Explicit job state machine with an exhaustive transition test.
- SQLite persistence with versioned migrations; the poller survives restarts.
- Dated price table (2026-11-28) with effective dates and list-price savings from vendor usage.
- Outbound webhooks signed with the Standard Webhooks scheme, persisted retries, SSRF protection with a vetted-IP network backend.
- Inbound OpenAI webhook verification that only schedules a re-fetch.
- Log redaction and vendor error sanitising, with a secret-leak test.
- Container image (non-root, read-only), compose file and CI.
- Auth and request body limits enforced in an ASGI middleware before any body is read (`BROKER_MAX_BODY_BYTES`).
- Per-job serialisation of continue, cancel, polling and inbound pokes; one process per database.
- `submitting` state written before the vendor create, startup recovery of stale submits, optional `Idempotency-Key` on `POST /jobs`.
- Fetch failures shown in `last_error`; repeated vendor `404` answers fail the turn (`BROKER_POLL_MAX_NOT_FOUND`).
- Webhook deliveries bounded by a total time limit and run with bounded concurrency (`BROKER_WEBHOOK_CONCURRENCY`).
