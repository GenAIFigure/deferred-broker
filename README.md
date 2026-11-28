# deferred-broker

A small HTTP service that sends LLM work to the discounted deferred tiers of OpenAI (Responses API background requests with a `2h` or `8h` completion window) and Google (Interactions API with `service_tier: "deferred"`), picks the cheapest tier that still meets your deadline, polls the vendor until the turn is done, and reports list-price savings from the usage the vendor returns.

Why: deferred tiers cost 30 to 50 percent less than standard processing, but each vendor has its own request fields, status names, follow-up rules and time targets. The broker hides that behind one job API with a fixed state machine, keeps all state in SQLite, and sends a signed webhook when a job needs you.

Version 0.1.0. OpenAI completion windows are a public beta; see [Limits](#limits).

## Quickstart

Against the built-in fake provider, no vendor key needed:

```sh
printf 'BROKER_API_TOKEN=%s\n' "$(openssl rand -hex 32)" > .env
docker compose up -d --build
export $(grep '^BROKER_API_TOKEN=' .env) && python3 examples/submit_batch.py
```

The example submits seven fake jobs with mixed deadlines and models, answers the tool call of `fake-tool`, waits until all are done, then prints a job table and the `/savings` report. With the default `BROKER_FAKE_SPEED=60` it finishes in well under a minute.

Without Docker:

```sh
uv sync
BROKER_API_TOKEN=$(openssl rand -hex 32) uv run uvicorn deferred_broker.app:create_app --factory --workers 1 --port 8080
```

Run exactly one broker process (one uvicorn worker, one container) per database file. SQLite and the per-job locks that serialise continue, cancel and polling are process-local, so a second worker or replica would race on the same jobs.

## API

All bodies are JSON. Every route except `GET /health` and `POST /webhooks/openai` needs `Authorization: Bearer $BROKER_API_TOKEN`. The token is checked from the headers before any body is read, so a request without it gets `401` whatever its body. Bodies above `BROKER_MAX_BODY_BYTES` (1 MiB by default; 64 KiB for `/webhooks/openai`) get `413`, from `Content-Length` before reading or as soon as a chunked body passes the limit. Timestamps are RFC 3339 in UTC. Money values are decimal strings in USD.

### Submit a job: `POST /jobs`

```sh
curl -s -X POST localhost:8080/jobs \
  -H "Authorization: Bearer $BROKER_API_TOKEN" -H 'content-type: application/json' \
  -d '{"provider": "openai", "model": "gpt-6.2-astra", "input": "Summarise this log ...",
       "deadline_hours": 10, "max_output_tokens": 800,
       "webhook_url": "https://hooks.example.com/broker", "metadata": {"ticket": "OPS-12"}}'
```

| Field | Meaning |
|---|---|
| `provider` | `openai`, `google`, `fake` or `auto` |
| `model` | Model id. For `auto`, a map such as `{"openai": "gpt-6.2-sol", "google": "gemini-4-argon"}`; only enabled providers compete |
| `input` | Prompt text |
| `instructions` | Optional system text, sent again on every turn |
| `deadline` or `deadline_hours` | When the whole job must be done; the broker picks the tier |
| `tier` | Explicit tier instead of, or together with, a deadline: openai `soonest`, `2h`, `8h`; google `standard`, `deferred`; fake accepts all five |
| `turns_expected` | Planned number of turns, default 1 |
| `max_output_tokens` | Capped at `BROKER_MAX_OUTPUT_TOKENS`; the cap is sent when omitted |
| `webhook_url` | Optional, `https` only, checked against private networks (see [Security notes](#security-notes)) |
| `metadata` | Up to 16 string pairs |

Optional header `Idempotency-Key` (1 to 255 characters): the key is stored with the job and is unique. A repeat with the same key returns the existing job with `200` instead of submitting again, whatever its state (also `submitting` or `failed`). The body of a repeat is not compared with the first one; use a new key for a new request.

`202` returns the job with `tier`, `decision` (why this tier), `deadline`, `worst_case_finish` (now plus target hours times turns) and `estimated`. For the request above:

```json
{"standard_cost_usd": "0.032048", "tier_cost_usd": "0.019229", "savings_usd": "0.012819",
 "savings_pct": 40.0, "note": null,
 "token_estimate": {"input_tokens_per_turn": 6, "output_tokens_per_turn": 800, "turns": 1,
   "method": "input: characters / 4 (rough heuristic); output: max_output_tokens as an upper bound; one turn is priced, then multiplied by turns_expected; no cache or thinking tokens assumed"}}
```

`422` when the request is invalid or no tier of the requested providers meets the deadline; the message names the fastest option, for example `no tier meets the deadline (4.0h for 1 turn(s)); fastest option is openai/soonest with 0h per turn`. A vendor that rejects the request gives `422` (vendor 400, 404, 422) or `502` (anything else) with the sanitised vendor message. The job is written in state `submitting` before the vendor call, so in that case it stays stored as `failed` with the same message in `last_error`.

### Read a job: `GET /jobs/{id}`

```sh
curl -s localhost:8080/jobs/job_5f0c... -H "Authorization: Bearer $BROKER_API_TOKEN"
```

Returns state, `overdue`, tier, decision, estimate, metadata, `last_error` (sanitised), webhook delivery status, and `turns[]`, each with `vendor_id`, `state`, `vendor_status`, `output_text`, `tool_calls`, `usage`, `cost` (`standard_cost_usd`, `tier_cost_usd`, `savings_usd`, `savings_pct`, or nulls with `note: "price unknown"`), `submitted_at` and `finished_at`. Vendor keys and vendor headers are never returned.

### Cancel: `POST /jobs/{id}/cancel`

```sh
curl -s -X POST localhost:8080/jobs/job_5f0c.../cancel -H "Authorization: Bearer $BROKER_API_TOKEN"
```

Forwarded to the vendor only while the job is `queued` or `in_progress`; `409` otherwise, and `409` with the vendor message when the vendor refuses. If the vendor accepts but has not finished, the job shows `cancelling` until the poller sees the outcome. A cancel can lose the race: the job then ends `completed`.

### Continue: `POST /jobs/{id}/continue`

```sh
curl -s -X POST localhost:8080/jobs/job_5f0c.../continue \
  -H "Authorization: Bearer $BROKER_API_TOKEN" -H 'content-type: application/json' \
  -d '{"tool_results": [{"type": "function_call_output", "call_id": "call_abc123", "output": "{\"price\": 9.99}"}]}'
```

Starts a new turn on the same job, with the same provider, model and tier, back to `queued`. Allowed from `requires_action` (tool results or new input), from `completed` (new `input`), and on Google from `requires_continuation` with an empty body. A resume sends the vendor's continuation token and double the previous turn's `max_output_tokens`, capped at `BROKER_MAX_OUTPUT_TOKENS`, because the vendor asks for a value higher than the tokens generated so far. When the previous turn already used the cap, the resume is refused with `409` and a message naming `BROKER_MAX_OUTPUT_TOKENS`; raise that variable to resume. Submit with a `max_output_tokens` below the cap to leave room for resumes. Each turn shows the `max_output_tokens` it was sent with. Send `input` or `tool_results`, not both. `409` from any other state. Continue and cancel are serialised per job: a second concurrent continue waits for the first and then gets `409`, so only one vendor turn starts.

OpenAI follow-ups send `previous_response_id` and reuse exactly what the first turn sent: model, `service_tier: "default"`, background setting, window, and the `continuation_id` (`broker-<job id>`) only if the first turn had one (`turns_expected > 1`), as the vendor asks for queue priority. Google follow-ups send `previous_interaction_id` with `service_tier: "deferred"`, `background: true` and `store: true`, and send `instructions` again because Google does not carry turn-scoped fields over.

### Savings: `GET /savings?since=<RFC 3339>`

```sh
curl -s 'localhost:8080/savings?since=2026-11-01T00:00:00Z' -H "Authorization: Bearer $BROKER_API_TOKEN"
```

Totals per provider and tier: `jobs`, `turns`, `unpriced_turns`, `tokens` (input, cached input, output, thinking, tool use), `standard_cost_usd`, `actual_cost_usd` and `savings_usd`, plus `price_table_date` and a note that the figures are list-price savings from vendor usage, not invoice figures.

### Health: `GET /health`

`{"status": "ok", "db": "ok"}`, or `503` when the database is unreachable. No auth, no configuration details.

### OpenAI webhook receiver: `POST /webhooks/openai`

Enabled only when `OPENAI_WEBHOOK_SECRET` is set (otherwise `404`). Point an OpenAI project webhook endpoint at `https://<your host>/webhooks/openai`. The broker verifies the signature over the raw body, then only schedules an immediate re-fetch of that response id through the adapter. It never takes state from the event payload. Unknown ids and other event types return `200` with `{"status": "ignored"}`; a bad or stale signature returns `400`. Duplicate deliveries are harmless because they only trigger another fetch.

## Configuration

Environment variables only. Secrets are held as `SecretStr` and never written to the database or logs.

| Variable | Default | Meaning |
|---|---|---|
| `BROKER_API_TOKEN` | required | Bearer token for the API, at least 16 characters (`openssl rand -hex 32`) |
| `BROKER_PORT` | `8080` | Host port in `compose.yaml` only; the container listens on 8080 |
| `BROKER_DB_PATH` | `broker.db` (`/data/broker.db` in the image) | SQLite file |
| `BROKER_LOG_LEVEL` | `INFO` | Log level; logs are JSON lines on stdout |
| `BROKER_MAX_OUTPUT_TOKENS` | `4096` | Cap for `max_output_tokens` per turn |
| `BROKER_MAX_BODY_BYTES` | `1048576` | Largest accepted API request body (at least 1024); larger bodies get `413`. It applies before the field limits, so raise it for inputs near the 1,000,000 character limit or with long instructions |
| `BROKER_FAKE_ENABLED` | `true` | Enable the fake provider |
| `BROKER_FAKE_SPEED` | `60` | Fake simulated seconds per wall second; also scales poll delays for fake jobs |
| `OPENAI_API_KEY` | unset | Enables the OpenAI provider |
| `OPENAI_WEBHOOK_SECRET` | unset | Enables `POST /webhooks/openai` |
| `GOOGLE_PROJECT_ID` | unset | Google project; the Google provider needs this plus a credential route |
| `GOOGLE_ACCESS_TOKEN` | unset | Static OAuth access token (tests, short runs; it is not refreshed) |
| `BROKER_GOOGLE_ADC` | `false` | Use Application Default Credentials with refresh (needs the `google` extra, included in the image) |
| `BROKER_POLL_SCAN_SECONDS` | `1` | How often the poller looks for due turns |
| `BROKER_POLL_START_SECONDS` | `5` | Minimum first poll delay |
| `BROKER_POLL_FACTOR` | `2` | Backoff factor per unchanged poll |
| `BROKER_POLL_CAP_SECONDS` | `900` | Maximum poll delay (raised to the window-based start when that is larger) |
| `BROKER_POLL_WINDOW_FRACTION` | `0.01` | First delay is at least this fraction of the window: 72 s for 2h, 288 s for 8h, 864 s for Google 24h |
| `BROKER_POLL_CONCURRENCY` | `8` | Parallel vendor fetches |
| `BROKER_POLL_MAX_NOT_FOUND` | `5` | Consecutive vendor `404` answers on a fetch after which the turn and job become `failed` |
| `BROKER_OVERDUE_GRACE_SECONDS` | `1800` | A turn still running after its target plus this grace is flagged `overdue` |
| `BROKER_WEBHOOK_SECRET` | unset | Signing secret for outbound webhooks; required when a job sets `webhook_url`. `whsec_<base64>` is decoded, any other value is used as raw bytes |
| `BROKER_WEBHOOK_INCLUDE_OUTPUT` | `false` | Add `output_text` to webhook payloads |
| `BROKER_WEBHOOK_ALLOW_HTTP` | `false` | Allow `http` webhook URLs (local tests only, warns at startup) |
| `BROKER_WEBHOOK_ALLOW_PRIVATE` | `false` | Allow private, loopback and other non-public targets (local tests only, warns at startup) |
| `BROKER_WEBHOOK_ALLOWED_PORTS` | unset | Optional comma-separated port allowlist |
| `BROKER_WEBHOOK_CONCURRENCY` | `4` | Deliveries in flight at once |
| `BROKER_WEBHOOK_TIMEOUT_SECONDS` | `5` | Total time limit for one delivery attempt, DNS lookup and connect included |
| `BROKER_WEBHOOK_MAX_ATTEMPTS` | `8` | Delivery attempts before giving up |
| `BROKER_WEBHOOK_MAX_AGE_SECONDS` | `86400` | Give up on a delivery older than this |
| `BROKER_WEBHOOK_BACKOFF_START_SECONDS` | `5` | Base of the exponential retry backoff |
| `BROKER_WEBHOOK_BACKOFF_CAP_SECONDS` | `3600` | Cap of the retry backoff |

`.env.example` lists every variable with a comment.

## Tier choice

| Provider | Tier | Target per turn | Discount | Models |
|---|---|---|---|---|
| openai | `soonest` | none (0 h) | 0 | any |
| openai | `2h` | 2 h | 30 % | `gpt-6.2-astra`, `gpt-6.2-sol`, `gpt-6.1-terra`, `gpt-6-luna` |
| openai | `8h` | 8 h | 40 % | the same four |
| google | `standard` | none (0 h) | 0 | any |
| google | `deferred` | 24 h | 50 % | the 11 models on the Deferred page |
| fake | all five | mirrors the above | mirrors the above | `fake-*` |

Sources and the check date (2026-11-28) are in `src/deferred_broker/tiers.py` and `src/deferred_broker/prices.json`.

Planning assumption: a job with `turns_expected` turns needs at most `target_hours * turns_expected` hours, because each turn starts after the previous one finished and each vendor target applies per request. Candidate tiers whose planned hours fit before the deadline compete on estimated cost; ties go to the shorter target. With `provider: auto` the candidates come from every enabled provider in the model map. The decision and its reason are stored on the job.

The estimate uses `characters / 4` for input tokens and `max_output_tokens` as the output upper bound. One turn is priced and the cost multiplied by `turns_expected`, so per-turn rules such as the `gemini-3.1-pro-preview` long-context rate apply per turn. It is a planning number, not a forecast.

## Savings method

Cost per turn comes from the vendor `usage` of that turn and the entry of `prices.json` in force at the time the broker saw the turn finish. Entries carry `effective_from` (inclusive) and `effective_until` (exclusive), applied at 00:00 UTC. Savings are standard cost minus tier cost. All maths uses `Decimal`; rounding to six decimals happens only on output. The table is dated 2026-11-28 and holds only prices seen on the vendor pages that day.

| Token class | OpenAI | Google |
|---|---|---|
| Input (minus cached and cache writes) | input rate, discounted | input rate, discounted |
| Cached input | cached rate, not discounted | cached rate, discounted ("on top of the cached rate") |
| Cache writes (30 min, 12 h) | write rate, not discounted | not reported in usage |
| Output | output rate, discounted (reasoning tokens are part of output tokens) | output rate, discounted |
| Thinking | n/a | output rate, discounted |
| Tool use | n/a | input rate, not discounted |

Notes:

- When a model or a needed rate is missing (for example the 12 h cache write rate of `gpt-6.1-terra` and `gpt-6-luna`), cost and savings are `null` with `price unknown`. No number is made up.
- `gemini-3.1-pro-preview` uses its higher rates when a turn's input tokens exceed 200,000.
- `gemini-3.1-flash-lite` is priced at its text rate; its audio input rate is not modelled.
- Price changes on 1 Dec 2026 (`gemini-4-carbon`, `gemini-4-argon`) and 1 Jan 2027 (`gemini-3.8-flash`, `gemini-3.7-flash`, `gemini-3.6-flash`) are separate table entries.
- Google's "50% credits back on net spend" promotion is a credit, not a list price, and is ignored.
- Fake models have their own prices, labelled as fake in the table.

These are list-price savings computed from vendor usage, not invoice figures. Contract discounts, credits, taxes and vendor billing rules (for example, Google does not bill a single-call turn that fails) are not applied; the broker counts whatever usage the vendor reports.

## States

Broker states: `submitting` (broker only), `queued`, `in_progress`, `requires_action`, `requires_continuation` (Google only), `completed`, `incomplete`, `failed`, `cancelling` (broker only) and `cancelled`. There is no `expired` state because neither vendor reports one. A turn past its target plus grace keeps being polled and is flagged `overdue: true`, also while its fetches fail.

`submitting` is written before the vendor create call and left once the vendor answers. A job still in `submitting` 5 minutes after it was created lost its submit to a process stop; at startup, and on every poller scan, it becomes `failed` with `last_error` "submit outcome unknown; check the vendor console", because the vendor may or may not have started it.

A failed fetch is counted per turn and shown at once in the job's `last_error` (sanitised), with the number of consecutive failures; the next successful fetch clears it. After `BROKER_POLL_MAX_NOT_FOUND` consecutive vendor `404` answers (for example a Google interaction past its 7-day retention) the turn and the job become `failed` with an error that says so, and the `job.failed` webhook fires. Other errors (for example a revoked key) keep the turn polled at the capped backoff.

Allowed moves, enforced in `src/deferred_broker/states.py`:

- `submitting` to `queued` (the vendor accepted the create) or `failed` (the vendor refused it, or the outcome is unknown)
- `queued` to `in_progress`, `cancelling`, or any outcome (`requires_action`, `requires_continuation`, `completed`, `incomplete`, `failed`, `cancelled`)
- `in_progress` to `cancelling` or any outcome
- `cancelling` to any outcome (a cancel can lose the race)
- `requires_action`, `requires_continuation` and `completed` to `queued`, through `/continue`
- `incomplete`, `failed` and `cancelled` are final

Vendor mapping, kept in one table per adapter:

| Vendor status | OpenAI | Google |
|---|---|---|
| `queued` | `queued` | `queued` |
| `in_progress` | `in_progress` | `in_progress` |
| `completed` | `completed`, or `requires_action` when `output[]` holds `function_call` items | `completed` |
| `requires_action` | not a vendor status | `requires_action` |
| `requires_continuation` | not a vendor status | `requires_continuation` |
| `incomplete` | `incomplete` | `incomplete` |
| `failed` | `failed` | `failed` (includes turns over the 24 h window) |
| `cancelled` | `cancelled` | `cancelled` |
| anything else | `in_progress`, logged as a warning | `in_progress`, logged as a warning |

Fake models: `fake-ok` completes, `fake-fail` fails, `fake-tool` stops in `requires_action` with one tool call and completes after tool results, `fake-expire` runs past its window and then fails, `fake-incomplete` ends `incomplete`, `fake-slow` finishes at 1.5 times its window (so it goes overdue first), and `fake-cancel-race` completes while a cancel returns `completed`. Usage is fixed (1000 input, 200 cached, 500 output) so savings are testable.

## Webhooks

On every final state and on `requires_action` and `requires_continuation`, the broker queues a delivery in SQLite and posts:

```json
{"type": "job.completed", "job_id": "job_5f0c...", "state": "completed",
 "created_at": "2026-11-28T10:00:00Z",
 "summary": {"provider": "openai", "model": "gpt-6.2-astra", "tier": "8h", "turns": 1,
             "overdue": false, "error": null}}
```

No links, and no output text unless `BROKER_WEBHOOK_INCLUDE_OUTPUT=true`. Headers follow [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks): `webhook-id`, `webhook-timestamp` and `webhook-signature: v1,<base64 HMAC-SHA256 of "{id}.{timestamp}.{body}">`. A `2xx` reply is success; redirects are not followed and count as a failure; the response body is not read. Each attempt, DNS lookup and connect included, must finish within `BROKER_WEBHOOK_TIMEOUT_SECONDS` in total. Up to `BROKER_WEBHOOK_CONCURRENCY` deliveries run at once and the dispatcher never waits for a running one, so a slow receiver holds one slot and delays no other job. Failed deliveries retry with exponential backoff and full jitter until `BROKER_WEBHOOK_MAX_ATTEMPTS` or `BROKER_WEBHOOK_MAX_AGE_SECONDS` is reached. Deduplicate on `webhook-id`.

Verify a delivery:

```python
import base64, hashlib, hmac, time


def verify(secret: str, headers: dict[str, str], body: bytes, tolerance: int = 300) -> bool:
    key = base64.b64decode(secret[6:]) if secret.startswith("whsec_") else secret.encode()
    msg_id, ts = headers["webhook-id"], headers["webhook-timestamp"]
    if abs(time.time() - int(ts)) > tolerance:
        return False
    mac = hmac.new(key, f"{msg_id}.{ts}.".encode() + body, hashlib.sha256).digest()
    expected = "v1," + base64.b64encode(mac).decode()
    return any(hmac.compare_digest(s, expected) for s in headers["webhook-signature"].split())
```

The same scheme verifies inbound OpenAI events. The secret handling (`whsec_` prefix, then base64) and the 300 second tolerance in both directions come from the OpenAI Python SDK (`src/openai/lib/_webhooks.py`) and the Standard Webhooks spec that the OpenAI webhook guide points to; the OpenAI docs text itself does not state them.

## Vendor calls

- OpenAI: `POST /v1/responses` with `background: true`, `store: true` (follow-ups and retrieval need the stored response), `service_tier: "default"` (windows require Standard processing), no `stream`, and for `2h` and `8h` also `background_options: {completion_window, continuation_id}`. The `continuation_id` is set on the first turn only when `turns_expected > 1`; follow-ups send it exactly when the first turn did. `2h` and `8h` are rejected with `422` for models outside the four beta models; `soonest` works with any model. Stored responses fall under OpenAI's application state retention (30 days by default).
- Google: `POST https://aiplatform.googleapis.com/v1/projects/{project}/locations/global/interactions` with `service_tier: "deferred"`, `background: true` and `store: true`. Only the global endpoint supports Deferred. Auth is an OAuth bearer token, static or through ADC with refresh.
- Create calls are retried only when they cannot have reached the vendor (connect errors, pool timeouts) or the vendor answered `429`. A timeout or dropped connection after the request was sent is never retried, because a second create could start a second billed job; the API then returns `502` saying the outcome is unknown. Vendor `5xx` on create is not retried either. Reads are retried by the poller on its normal backoff, and fetch errors never stop the poll loop; they show in the job's `last_error`, and repeated vendor `404` answers fail the turn (see [States](#states)).
- No streaming in v1.

## Limits

- OpenAI `2h` and `8h` completion windows are a public beta (changelog of 17 Nov 2026). Field names and behaviour may change.
- The Google adapter is tested against the documented samples only. No Google key was used and no live Google call was made.
- Savings are estimates from vendor usage and list prices, not invoices.
- No streaming and no `tools` passthrough in v1, and the OpenAI replay path for an expired previous response is not implemented.
- A vendor `404` on a known id (for example a Google interaction past its 7-day retention) fails the turn and the job after `BROKER_POLL_MAX_NOT_FOUND` consecutive answers. Other fetch errors keep being polled at the capped backoff and show in `last_error`.
- One process per database file (one uvicorn worker). SQLite and the per-job locks are process-local; the image starts uvicorn with `--workers 1`.
- `POST /jobs/{id}/continue` still calls the vendor before it stores the new turn; a process stop in between leaves that follow-up unknown to the broker. Submit (`POST /jobs`) does not have this gap.
- The Google Deferred model list follows the Deferred page (11 models, updated 24 Nov 2026); the 16 Nov release note names only nine.
- Unverified points. Each is isolated in one place in the code and marked `# Unverified:`:
  - OpenAI: `instructions` and `max_output_tokens` as create fields (seen on the Response object, not in a copied request sample).
  - OpenAI: which statuses can be cancelled. The broker forwards a cancel only for `queued` and `in_progress` and maps a vendor `4xx` to `409`.
  - OpenAI: whether the window discount applies to cached input and cache writes. The broker does not apply it there, which understates savings.
  - OpenAI: cache writes without a TTL breakdown are priced as 30 minute writes.
  - OpenAI `cached_tokens` (and cache writes) and Google `total_cached_tokens` are treated as subsets of input tokens.
  - Google: thinking tokens are priced at the output rate; tool-use tokens at the input rate, without discount.
  - Google: the `gemini-3.1-pro-preview` 200K threshold is compared with the turn's input tokens.
  - Google: `system_instruction` is sent as a plain string, `max_output_tokens` inside `generation_config`, and the `continuation_token` is read from the top level of a `requires_continuation` interaction.
  - Google: the `standard` tier sends `background: true` without `service_tier`.
  - Google: the ADC scope `https://www.googleapis.com/auth/cloud-platform`.
  - Price change boundaries are applied at 00:00 UTC; the vendor pages give dates without a timezone.

## Security notes

- API access needs the bearer token, compared in constant time. An ASGI middleware checks it from the headers before any body is read, and limits body size (`BROKER_MAX_BODY_BYTES`, 64 KiB for `/webhooks/openai`) by `Content-Length` and while reading, so an unauthenticated client cannot make the broker buffer a large body. Run the broker behind a TLS reverse proxy; `compose.yaml` binds to `127.0.0.1` only.
- Vendor keys, webhook secrets and the API token come from the environment only. They are never stored in SQLite, never returned, and redacted from logs: a filter rewrites every record (`Authorization`, `x-goog-api-key` and `api-key` values, bearer values, key shapes, and every configured secret). Vendor error messages pass through a sanitiser before they are stored or returned. A test runs a full job with sentinel secrets and checks logs, responses, the outbound webhook request and the database file.
- Outbound webhooks (SSRF): `https` only by default, no credentials in the URL, an optional port allowlist, and non-canonical IPv4 forms (`2130706433`, `0x7f.1`, `0177.0.0.1`, `127.1`) are refused. The host is resolved and every address must be public: private, loopback, link-local (including `169.254.169.254`), multicast, reserved, unspecified, CGNAT `100.64.0.0/10`, IPv6 ULA, the IPv4-mapped and IPv4-compatible forms of those, NAT64, 6to4 and Teredo are refused. The check runs at submit and again at every delivery, inside a custom network backend that connects to the vetted IP itself while TLS keeps the original hostname for SNI and certificate checks. That closes the DNS rebinding gap. The delivery client follows no redirects and ignores proxy environment variables. When a hostname resolves to a refused address, the error names the class (private, loopback, link-local and so on) but not the address, so the API cannot be used to map internal DNS names; a literal IP in the URL is echoed.
- Inbound OpenAI events are verified over the raw body with a constant-time compare and a 300 second window, and only trigger a re-fetch.
- The container runs as uid 10001 on a read-only root filesystem with all capabilities dropped; data lives in the `/data` volume.

Report vulnerabilities as described in [SECURITY.md](SECURITY.md).

## Development

```sh
uv sync
uv run ruff check . && uv run ruff format --check . && uv run mypy src && uv run pytest -q
```

Vendor fixtures in `tests/fixtures/` are copied from the documentation samples; `tests/fixtures/README.md` names the source of each. Live tests are skipped unless enabled:

```sh
BROKER_LIVE_OPENAI=1 OPENAI_API_KEY=... uv run pytest -s tests/live/test_openai_live.py
BROKER_LIVE_GOOGLE=1 GOOGLE_PROJECT_ID=... GOOGLE_ACCESS_TOKEN=... uv run pytest -s tests/live/test_google_live.py
```

The OpenAI live test uses `gpt-6-luna` (the cheapest window model), a one-line prompt, `max_output_tokens: 16` and the `2h` window, and prints usage and the computed savings. `BROKER_LIVE_TIMEOUT_SECONDS` bounds the wait.

## License

MIT, see [LICENSE](LICENSE).
