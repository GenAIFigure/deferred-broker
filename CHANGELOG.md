# Changelog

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
