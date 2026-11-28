# Changelog

## 0.1.0 (unreleased)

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
